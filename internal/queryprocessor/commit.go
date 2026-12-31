package queryprocessor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/diskfull"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/inflight"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/interactive"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/joblease"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/keyroute"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

type commitAuth struct {
	principal    authz.Principal
	tenant       tenant.Key
	isCatalog    bool
	privileges   []idempotency.PrivilegeEntry
	nonLifecycle bool
	audits       []interactive.AuditEntry
}

// errConflict is the failure of the commit of a transaction that conflicts:
// a transaction that committed after its snapshot wrote a key in a range
// that it read. Its writes are not in an entry.
var errConflict = errors.New("a transaction that committed after the snapshot of the transaction wrote into a range that the transaction read")

// errHistoryLimit is the failure of the commit of a transaction whose
// snapshot is before an entry that the history of the committed writes no
// longer reaches. It is a conflict, so errors.Is reports errConflict for it
// too.
var errHistoryLimit = errors.Join(errConflict, errors.New("the history of the committed writes no longer reaches the snapshot"))

// conflictError is the failure of the commit of a transaction that the
// Adjudicator aborted. It is errConflict.
type conflictError struct {
	// last is the LSN to read from: the LSN of the last entry that the
	// Adjudicator had appended when it found the conflict. The state at last
	// has the writes of each entry that the transaction conflicted with.
	last logentry.LSN
	// reason is the reason of the abort.
	reason commitrequest.Reason
	// read is the first read of the transaction that a commit after its
	// snapshot wrote into, for the reason Conflict. It is the zero
	// Conflicted when the conflict is on no read, as for the reasons of the
	// history.
	read txn.Conflicted
}

// conflictFields returns the fields of the metadata of TX_CONFLICT that name
// the read r: the object of the read, the key that it used, the columns that
// narrow its range, and its path, as the row of EXPLAIN of the read gives
// them, and, when b is not nil, the stepIndex of the statement of the batch
// b that made the read. A batch sends its statements in one request, so the
// index tells the client which statement it is. An interactive transaction
// sends one statement at a time, and its errors have no index: b is nil. The
// read of a definition has the object alone. The read of an event name of a
// Stream has the kind of its key alone, as EXPLAIN shows no row for it.
func conflictFields(r txn.Conflicted, b *batchRun) []dberr.FieldValue {
	var fields []dberr.FieldValue
	if b != nil && r.InStep {
		fields = append(fields, dberr.FieldInt(reasons.MetadataStepIndex, int64(r.Step)))
	}
	if !r.Named {
		return fields
	}
	n := r.Name
	if fv, ok := catalog.ObjectTypeField(n.ObjectType); ok {
		fields = append(fields, fv)
	}
	fields = append(fields, dberr.FieldIdent(reasons.MetadataObjectName, readObjectIdent(n)))
	if n.Definition || n.KeyType == "" {
		return fields
	}
	fields = append(fields, keyTypeField(n.KeyType))
	if n.KeyType == txn.KeyTypeEventName {
		return fields
	}
	if n.KeyName != "" {
		fields = append(fields, dberr.FieldIdent(reasons.MetadataKeyName, n.KeyNameIdent))
	}
	fields = append(fields, dberr.FieldMsg(reasons.MetadataRangeColumns, joinIdentsMsg(n.RangeColumnIdents)))
	if n.Path != "" {
		fields = append(fields, dberr.FieldIdent(reasons.MetadataPath, n.PathIdent))
	}
	return fields
}

func readObjectIdent(n catalog.ReadName) dberr.Ident {
	if n.FullIdent != (dberr.Ident{}) {
		return n.FullIdent
	}
	return dberr.Qualified(n.SchemaIdent, n.ObjectIdent)
}

func joinIdentsMsg(ids []dberr.Ident) dberr.Msg {
	if len(ids) == 0 {
		return dberr.Sprintf("")
	}
	out := dberr.Sprintf("%s", ids[0])
	for _, id := range ids[1:] {
		out = dberr.Sprintf("%s,%s", out, id)
	}
	return out
}

func keyTypeField(keyType string) dberr.FieldValue {
	switch keyType {
	case catalog.KeyTypePrimaryKey:
		return dberr.Field(reasons.MetadataKeyType, catalog.KeyTypePrimaryKey)
	case catalog.KeyTypeUnique:
		return dberr.Field(reasons.MetadataKeyType, catalog.KeyTypeUnique)
	case catalog.KeyTypeIndex:
		return dberr.Field(reasons.MetadataKeyType, catalog.KeyTypeIndex)
	case catalog.KeyTypeEventSeq:
		return dberr.Field(reasons.MetadataKeyType, catalog.KeyTypeEventSeq)
	case catalog.KeyTypeVisibleAt:
		return dberr.Field(reasons.MetadataKeyType, catalog.KeyTypeVisibleAt)
	case catalog.KeyTypeDeadLetteredAt:
		return dberr.Field(reasons.MetadataKeyType, catalog.KeyTypeDeadLetteredAt)
	case catalog.KeyTypeOrderingKey:
		return dberr.Field(reasons.MetadataKeyType, catalog.KeyTypeOrderingKey)
	case catalog.KeyTypeDeliveryState:
		return dberr.Field(reasons.MetadataKeyType, catalog.KeyTypeDeliveryState)
	case txn.KeyTypeEventName:
		return dberr.Field(reasons.MetadataKeyType, txn.KeyTypeEventName)
	default:
		return dberr.Field(reasons.MetadataKeyType, "")
	}
}

// conflictRead returns the words that name the read r in the message of
// TX_CONFLICT, such as "the read of the table public.t by its primary key",
// or "the read of the events of the stream public.s", and false when r has
// no name.
func conflictRead(r txn.Conflicted) (dberr.Msg, bool) {
	if !r.Named {
		return dberr.Msg{}, false
	}
	n := r.Name
	name := readObjectIdent(n)
	switch n.ObjectType {
	case catalog.ObjectNominalType:
		return dberr.Sprintf("the definition of the type %s", name), true
	case catalog.ObjectLink:
		return dberr.Sprintf("the definition of the link %s", name), true
	case catalog.ObjectConsumer:
		if n.Definition {
			return dberr.Sprintf("the definition of the consumer %s", name), true
		}
		return dberr.Sprintf("the read of the dead letters of the consumer %s", name), true
	case catalog.ObjectQueue:
		return dberr.Sprintf("the definition of the queue %s", name), true
	case catalog.ObjectStream:
		stream := dberr.Sprintf("the stream %s", name)
		switch {
		case n.Definition:
			return dberr.Sprintf("the definition of %s", stream), true
		case n.KeyType == txn.KeyTypeEventName:
			return dberr.Sprintf("the read of an event name of %s", stream), true
		case n.KeyType == catalog.KeyTypeVisibleAt:
			return dberr.Sprintf("the read of the scheduled events of %s", stream), true
		}
		return dberr.Sprintf("the read of the events of %s", stream), true
	}
	table := dberr.Sprintf("the table %s", name)
	switch n.KeyType {
	case "":
		return dberr.Sprintf("the definition of %s", table), true
	case catalog.KeyTypePrimaryKey:
		return dberr.Sprintf("the read of %s by its primary key", table), true
	case catalog.KeyTypeUnique:
		return dberr.Sprintf("the read of %s by the unique constraint %s", table, n.KeyNameIdent), true
	case catalog.KeyTypeIndex:
		return dberr.Sprintf("the read of %s by the index %s", table, n.KeyNameIdent), true
	}
	return dberr.Sprintf("the read of %s", table), true
}

func (e conflictError) Error() string { return e.Unwrap().Error() }

// Unwrap returns errHistoryLimit when the history of the committed writes no
// longer reaches the snapshot, and errConflict for the other aborts.
func (e conflictError) Unwrap() error {
	if e.reason == commitrequest.HistoryLimit {
		return errHistoryLimit
	}
	return errConflict
}

// metaCommitError wraps an error returned while acquiring Meta leadership for
// or committing a catalog transaction so runBatch distinguishes Meta failures
// from data shard errors without inferring origin from the reason alone.
type metaCommitError struct {
	err error
}

func (e *metaCommitError) Error() string { return e.err.Error() }
func (e *metaCommitError) Unwrap() error { return e.err }

func wrapMetaCommitErr(isCatalog bool, err error) error {
	if isCatalog && err != nil {
		return &metaCommitError{err: err}
	}
	return err
}

// send sends a commit request to the Adjudicator: at the same time as the
// other runs, or in a run alone.
type send func(context.Context, commitrequest.Request) (commitrequest.Answer, error)

// commitResult summarizes the outcome of commitCatalog.
type commitResult struct {
	catalogVersion logentry.LSN
	commitPos      opt.Val[commitrequest.CommitPos]
	ansLSN         logentry.LSN
	commitTime     time.Time
	writeBytes     uint64
	emitted        uint64
	settled        uint64
	purged         bool
	committed      bool
}

type killedDMLJob struct {
	jobID    ids.JobID
	tableIDs []ids.ObjectID
}

type commitEffects struct {
	events []jobEvent
	killed []killedDMLJob
}

// commitCatalog commits tx, and returns when the State Machine applied its
// entry. It sends the commit request of tx with send. A transaction that wrote
// nothing sends no request, and never conflicts.
//
// The request holds the reads of tx and of the checks of its preconditions
// on its snapshot. commitCatalog fails with conflictError when an entry after
// the snapshot wrote into one of them, or dropped a table that tx used, and
// when the Adjudicator no longer knows what such an entry wrote. When a
// precondition does not hold, the request has no write, and commitCatalog
// fails with the error of the precondition only when the request does not
// conflict. A table that tx used and another transaction dropped makes the
// statement that used it fail in the commit order, also when the statement
// read no key of the table. The batch of tx then runs again.
//
// When the catalog changed after the snapshot, and the request does not
// conflict, the Adjudicator answers BuildAgain. commitCatalog then builds the
// writes of tx again from its rows, with the new catalog, and sends the
// request again. It does not read again. A change of a definition that the
// writes cannot follow without reads, such as the drop of a column that tx
// read, makes the commit fail with conflictError, as a drop of the table does.
//
// When the fence of the tenant of tx moved after the checks of the fence of
// tx, the Adjudicator refuses the request, and commitCatalog fails with
// TENANT_FENCED, or INVALID_STATE for an UNFENCE TENANT of a tenant that is
// no longer fenced.
//
// The entry joins the group of the entries that the Journal makes durable
// together, so the commits that arrive together share one sync.
func (p *Processor) commitCatalog(ctx context.Context, tx *txn.Tx, send send, diskFullPolicy commitrequest.DiskFullPolicy, ca *commitAuth, effects commitEffects) (commitResult, error) {
	cr, _, err := p.commitWithOutcome(ctx, tx, send, diskFullPolicy, ca, effects)
	return cr, err
}

// commitWithOutcome runs the commit path of commitCatalog and also returns a
// CommitOutcome describing the fate of the requested write entry itself, never
// derived from the returned error. An error can accompany OutcomeCommitted
// when the apply wait or post-commit work fails after the Journal committed
// the entry.
func (p *Processor) commitWithOutcome(ctx context.Context, tx *txn.Tx, send send, diskFullPolicy commitrequest.DiskFullPolicy, ca *commitAuth, effects commitEffects) (commitResult, commitrequest.CommitOutcome, error) {
	jobEvents := effects.events
	killed := effects.killed
	if err := tx.CheckLive(); err != nil {
		return commitResult{}, commitrequest.OutcomeAborted{}, abort(tx, err)
	}
	if tx.WroteNothing() {
		return commitResult{}, commitrequest.OutcomeAborted{}, tx.Close()
	}
	start := p.wall.MonoNow()
	req, failure, err := tx.Request()
	if err != nil {
		return commitResult{}, commitrequest.OutcomeAborted{}, abort(tx, err)
	}
	emitted, settled, purged := streamOpStats(req.StreamOps)
	req.Tenant = sharedrefs.RefTenant(tx.Tenant())
	req.DiskFullPolicy = diskFullPolicy
	if p.holdsShared() {
		if err = ComputeSharedDataDelta(&req, tx.PostStepSnapshot().Get, tx.SnapshotCatalog()); err != nil {
			return commitResult{}, commitrequest.OutcomeAborted{}, abort(tx, err)
		}
	}
	if failure == nil {
		pausedEvents, perr := tenantPausedJobEvents(req, tx.PostStepSnapshot().Get)
		if perr != nil {
			return commitResult{}, commitrequest.OutcomeAborted{}, abort(tx, perr)
		}
		if len(pausedEvents) > 0 {
			jobEvents = append(slices.Clone(jobEvents), pausedEvents...)
		}
	}
	if err := tx.Close(); err != nil {
		return commitResult{}, commitrequest.OutcomeAborted{}, err
	}
	var auditRoles []authz.RoleName
	h, hasHandle := inflight.LookupHandle(ctx)
	for {
		if ca != nil {
			roles, verr := p.auth.verifyCommitAuth(ctx, ca.principal, ca.tenant, ca.isCatalog, logentry.LSN(req.BaseCatalogVersion), ca.privileges, ca.nonLifecycle)
			if verr != nil {
				return commitResult{}, commitrequest.OutcomeAborted{}, verr
			}
			auditRoles = roles
		}
		fullAtSend := diskfull.IsFull(p.diskFull)
		sendCtx := ctx
		if hasHandle {
			var eerr error
			sendCtx, eerr = h.EnterCommit()
			if eerr != nil {
				return commitResult{}, commitrequest.OutcomeAborted{}, eerr
			}
		}
		if ca != nil && failure == nil && p.onClientWrite != nil {
			if merr := p.onClientWrite(); merr != nil {
				if hasHandle {
					_ = h.LeaveCommit(inflight.OutcomeRetryableAbort)
				}
				return commitResult{}, commitrequest.OutcomeAborted{}, merr
			}
		}
		ans, err := send(sendCtx, req)
		if hasHandle && testport.Enabled {
			testport.Stall(testport.Disk, testport.CommitApplyHold)
		}
		if err != nil {
			if hasHandle {
				if kerr := h.LeaveCommit(inflight.OutcomeRetryableAbort); kerr != nil {
					return commitResult{}, commitrequest.OutcomeAborted{}, kerr
				}
			}
			return commitResult{}, commitrequest.OutcomeAborted{}, wrapMetaCommitErr(ca != nil && ca.isCatalog, p.fenceError(tx.Tenant(), err))
		}
		switch ans.Kind {
		case commitrequest.Aborted:
			if hasHandle {
				if kerr := h.LeaveCommit(inflight.OutcomeRetryableAbort); kerr != nil {
					return commitResult{}, commitrequest.OutcomeAborted{}, kerr
				}
			}
			c := conflictError{last: ans.LSN, reason: ans.Reason}
			if ans.Reason == commitrequest.Conflict {
				c.read = tx.Conflicted(ans.Read)
			}
			return commitResult{}, commitrequest.OutcomeAborted{}, c
		case commitrequest.BuildAgain:
			if hasHandle {
				if kerr := h.LeaveCommit(inflight.OutcomeRetryableAbort); kerr != nil {
					return commitResult{}, commitrequest.OutcomeAborted{}, kerr
				}
			}
			if req, err = p.buildAgain(ctx, tx, req, ans.Catalog); err != nil {
				return commitResult{}, commitrequest.OutcomeAborted{}, wrapMetaCommitErr(ca != nil && ca.isCatalog, err)
			}
			emitted, settled, purged = streamOpStats(req.StreamOps)
			continue
		case commitrequest.Unknown:
			hasAudits := ca != nil && len(ca.audits) > 0
			hasKilled := len(killed) > 0 && p.leases != nil
			if (hasAudits || len(jobEvents) > 0 || (purged && p.leases != nil) || hasKilled) && !ans.Ticket.IsZero() {
				eventCtx := context.WithoutCancel(ctx)
				roles := slices.Clone(auditRoles)
				var audits []interactive.AuditEntry
				var principal authz.Principal
				if hasAudits {
					audits = ca.audits
					principal = ca.principal
				}
				eventsCopy := slices.Clone(jobEvents)
				killedCopy := slices.Clone(killed)
				logger := p.logger
				leases := p.leases
				p.pendingAudits.Add(ans.Ticket.LSN(), p.adj.StoppedFor(ans.Ticket.Term()), func(applied bool) {
					if !applied {
						return
					}
					if len(audits) > 0 {
						emitAuditLines(eventCtx, logger, principal, roles, audits)
					}
					emitJobEvents(logger, eventsCopy)
					if purged && leases != nil {
						leases.NoteUnsettled()
					}
					if leases != nil {
						for _, kj := range killedCopy {
							leases.NoteJobLeft(kj.jobID, kj.tableIDs)
						}
					}
				})
			}
			if hasHandle {
				_ = h.LeaveCommit(inflight.OutcomeUnknown)
			}
			return commitResult{}, commitrequest.OutcomeUnknownOf(ans.Ticket), wrapMetaCommitErr(ca != nil && ca.isCatalog, commitUnknownErr(ans.Err))
		case commitrequest.Committed:
			if hasHandle {
				_ = h.LeaveCommit(inflight.OutcomeCommitted)
			}
		}
		if failure != nil {
			return commitResult{}, commitrequest.OutcomeAborted{}, failure
		}
		if fullAtSend && req.DiskFullPolicy == commitrequest.DiskFullAdmitClient {
			testport.Scene(testport.DiskFullReclaimAdmitted)
		}
		if ca != nil && req.FenceTransition.Fence != commitrequest.NoFenceStep {
			if _, isBound := ca.principal.Scope().Tenant(); isBound && ca.principal.IssuerID().IsSome() {
				testport.Scene(testport.JWTTenantBoundFenced)
			}
		}
		// Each entry keeps more old versions for the live snapshots, so the
		// snapshots that passed their limit end here.
		p.snapshots.Expire()
		appliedWaitCtx := ctx
		if hasHandle {
			appliedWaitCtx = h.ParentCtx()
		}
		appliedErr := p.applied(appliedWaitCtx, ans.Ticket)
		eventCtx := context.WithoutCancel(ctx)
		if ca != nil && len(ca.audits) > 0 {
			emitAuditLines(eventCtx, p.logger, ca.principal, auditRoles, ca.audits)
		}
		emitJobEvents(p.logger, jobEvents)
		if appliedErr != nil {
			if p.leases != nil {
				if purged {
					p.leases.NoteUnsettled()
				}
				for _, kj := range killed {
					p.leases.NoteJobLeft(kj.jobID, kj.tableIDs)
				}
			}
			return commitResult{}, commitrequest.OutcomeCommitted{}, appliedErr
		}
		p.metrics.TxCommitTook(p.wall.MonoNow().Sub(start))
		if err := afterTenantCommit(appliedWaitCtx, p, req, purged); err != nil {
			return commitResult{}, commitrequest.OutcomeCommitted{}, err
		}
		ver := logentry.LSN(req.BaseCatalogVersion)
		if req.CatalogChange.IsSome() {
			ver = ans.LSN
		}
		return commitResult{
			catalogVersion: ver,
			commitPos:      ans.CommitPos,
			ansLSN:         ans.LSN,
			commitTime:     ans.CommitTime,
			writeBytes:     uint64(max(tx.Account().Writes(), 0)),
			emitted:        emitted,
			settled:        settled,
			purged:         purged,
			committed:      true,
		}, commitrequest.OutcomeCommitted{}, nil
	}
}

func commitUnknownErr(err error) error {
	if e, ok := errors.AsType[*dberr.Error](err); ok {
		return e
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return dberr.New(reasons.CommitResultUnknown, "the log layer did not confirm the commit of the entry of the transaction, so the transaction may have committed or not")
}

// purgeLeaseSyncTimeout bounds eager Meta job lease reconciliation after a
// committed PURGE TENANT so a stalled or unavailable Meta Shard cannot hold
// the purge open for the full request deadline. Meta lazily reconciles stale
// 0x29 leases on the next DROP TABLE or cross-tenant DML slot check.
const purgeLeaseSyncTimeout = 2 * time.Second

func tenantPausedJobEvents(req commitrequest.Request, get func([]byte) ([]byte, bool, error)) ([]jobEvent, error) {
	if req.FenceTransition.Fence != commitrequest.FenceReplace &&
		req.FenceTransition.Fence != commitrequest.FenceForce &&
		req.FenceTransition.Unfence != commitrequest.UnfenceForce {
		return nil, nil
	}
	var evs []jobEvent
	for _, m := range req.Mutations {
		put, ok := m.(logentry.TablePut)
		if !ok || !bytes.HasPrefix(put.Key, keys.ActiveDmlJob.Tag()) {
			continue
		}
		rec, err := jobfmt.DecodeJobRecord(put.Value)
		if err != nil {
			return nil, dberr.Internal(err)
		}
		if rec.State() != jobfmt.JobStatePaused {
			continue
		}
		rawOld, found, err := get(put.Key)
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, dberr.Internal(fmt.Errorf("active_dml_job %s missing from pre-commit snapshot", dberr.IdentOf(rec.ID)))
		}
		oldRec, err := jobfmt.DecodeJobRecord(rawOld)
		if err != nil {
			return nil, dberr.Internal(err)
		}
		if oldRec.State() != jobfmt.JobStateRunning {
			continue
		}
		evs = append(evs, jobStateChangedEvent{id: rec.ID, kind: rec.Spec.Kind(), state: jobfmt.JobStatePaused})
	}
	return evs, nil
}

func shardMsg(id ids.ShardID) dberr.Msg {
	if sn, ok := shardmap.ShardNameOf(id); ok {
		return dberr.Sprintf("%q", dberr.IdentOf(sn))
	}
	return dberr.Sprintf("unknown")
}

func leaseSyncErrMsg(err error) dberr.Msg {
	if de, ok := errors.AsType[*dberr.Error](err); ok {
		return de.Msg()
	}
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return dberr.Const("context deadline exceeded")
	case errors.Is(err, context.Canceled):
		return dberr.Const("context canceled")
	case errors.Is(err, joblease.ErrTrackerReset):
		return dberr.Const("table job lease tracker reset")
	case errors.Is(err, joblease.ErrCorruptRecord):
		return dberr.Const("corrupt active DML job record")
	default:
		return dberr.Const("reconcile failed")
	}
}

// afterTenantCommit runs local chunk-drain barriers and bounded eager Meta job
// lease reconciliation after a tenant fence, UNFENCE FORCE, or PURGE TENANT
// commit has been durably applied on this shard.
func afterTenantCommit(ctx context.Context, p *Processor, req commitrequest.Request, purged bool) error {
	var barrierErr error
	switch {
	case req.FenceTransition.Fence != commitrequest.NoFenceStep || purged:
		barrierErr = p.router.AwaitJobStopBarrier(ctx, StopTenantJobs{Tenant: req.Tenant}, 0)
	case req.FenceTransition.Unfence == commitrequest.UnfenceForce:
		var errs []error
		for _, m := range req.Mutations {
			put, ok := m.(logentry.TablePut)
			if !ok || !bytes.HasPrefix(put.Key, keys.ActiveDmlJob.Tag()) {
				continue
			}
			rec, err := jobfmt.DecodeJobRecord(put.Value)
			if err != nil {
				return dberr.Internal(err)
			}
			if rec.State() == jobfmt.JobStatePaused {
				if err := p.router.AwaitJobStopBarrier(ctx, StopOneJob{JobID: rec.ID, StopSeq: rec.StopSeq}, 0); err != nil {
					errs = append(errs, err)
				}
			}
		}
		barrierErr = errors.Join(errs...)
	}
	if purged && p.leases != nil {
		// Mark unsettled before eager Reconcile so an overlapping older
		// Reconcile cannot leave settledGen clean if it writes a 0x29 key back.
		p.leases.NoteUnsettled()
		// PURGE TENANT is already durable and applied on this shard. A bounded
		// failed eager Meta lease sync must not fail the committed purge, and
		// runs even when the local chunk barrier returned an error; Meta lazily
		// reconciles stale 0x29 leases on the next DROP TABLE or cross-tenant
		// DML slot check.
		leaseCtx, cancelLease := context.WithTimeout(context.WithoutCancel(ctx), purgeLeaseSyncTimeout)
		_, lerr := p.leases.Reconcile(leaseCtx)
		cancelLease()
		if lerr != nil && p.logger != nil {
			p.logger.Debug(ctx, "table job lease sync failed after purge",
				slog.Any("shard_id", shardMsg(p.leases.ShardID())),
				slog.Any("error", leaseSyncErrMsg(lerr)))
		}
	}
	return barrierErr
}

// buildAgain returns req, the request of tx, with the writes of tx built
// again with the catalog at lsn, which the answer BuildAgain gave. It
// confirms the leadership with readLSN, waits until the State Machine
// applied the entry at lsn and the entries that readLSN gave, and reads the
// catalog of the last state that it applied: the catalog of lsn, or of a
// later version. The new request has the version of that catalog. The rows
// that tx wrote give their writes again through the table access, which
// probes the state for the rules that the catalog added and records the
// probes in the request. No statement of tx runs again. A column that the catalog added has its DEFAULT at the
// transaction time of tx in a row that tx inserted. When a change of a
// definition conflicts with tx, buildAgain fails with conflictError, which
// names the definition, and with the LSN to read from at lsn: the batch runs
// again on a state with the change.
func (p *Processor) buildAgain(ctx context.Context, tx *txn.Tx, req commitrequest.Request, lsn logentry.LSN) (commitrequest.Request, error) {
	committed, err := p.readLSN(ctx)
	if err != nil {
		return commitrequest.Request{}, err
	}
	if err := p.waitApplied(ctx, max(lsn, committed)); err != nil {
		return commitrequest.Request{}, err
	}
	view, err := p.storage.View()
	if err != nil {
		return commitrequest.Request{}, snapshots.StateStopped()
	}
	v := p.catalogs.Take(view.CatalogVersion())
	cat := v.Reader(view.Get)
	var newMarks []commitrequest.Mark
	var newRaises []commitrequest.CounterRaise
	compiledDeleteHooks := map[catalog.ObjectID]bind.Table{}
	compileDeleteHooks := func(def *catalog.Table, name string, nameIdent dberr.Ident) (bind.Table, error) {
		if bt, ok := compiledDeleteHooks[def.ID]; ok {
			return bt, nil
		}
		bc := bind.Catalog{Uses: cat, Reads: cat, Snapshot: cat, Scan: view.Scan}
		hooks, herr := bind.CompileDeleteHooks(bc, def, name, false)
		if herr != nil {
			return bind.Table{}, herr
		}
		schema, object := catalog.SplitName(name)
		bt := bind.Table{
			TableRef: catalog.TableRef{
				Def:       def,
				Name:      name,
				NameIdent: nameIdent,
			},
			Schema:      schema,
			Object:      object,
			DeleteHooks: hooks,
		}
		compiledDeleteHooks[def.ID] = bt
		return bt, nil
	}
	b := rowwrite.Builder{
		Default: func(def *catalog.Table, c catalog.Column) (types.Value, error) {
			return bind.ColumnDefault(cat, def, c, tx.Time(), p.lead)
		},
		Generated: func(def *catalog.Table, name string, nameIdent dberr.Ident, c catalog.Column, row []types.Value) (types.Value, error) {
			expr, gerr := bind.CompileGenerated(cat, def, name, c)
			if gerr != nil {
				return types.Value{}, gerr
			}
			return bind.EvalGenerated(nameIdent, c, expr, row, tx.Time(), p.lead)
		},
		GeneratedReads: func(def *catalog.Table, name string, c catalog.Column) ([]int, error) {
			return bind.GeneratedReads(cat, def, name, c)
		},
		AllocAuto: func(def *catalog.Table, nameIdent dberr.Ident, c catalog.Column, row []types.Value) (types.Value, error) {
			ct := codec.Table{TableRef: catalog.TableRef{Def: def, NameIdent: nameIdent}, Tenant: tx.Tenant()}
			m, aerr := rowwrite.Counter(ct, c, row)
			if aerr != nil {
				return types.Value{}, aerr
			}
			limit := rowwrite.CounterLimit(c)
			n, terr := p.txLeader(nil).TakeNumber(ctx, m, limit, 0, view.LSN())
			if d, deleted := errors.AsType[commitrequest.CounterDeleted](terr); deleted {
				return types.Value{}, conflictError{last: d.Deleted, reason: commitrequest.Conflict}
			}
			if terr != nil {
				return types.Value{}, terr
			}
			if n == 0 {
				return types.Value{}, rowwrite.CounterFull(ct, c)
			}
			newMarks = append(newMarks, m)
			newRaises = append(newRaises, commitrequest.CounterRaise{Key: m.Key, Limit: limit, Floor: n})
			return rowwrite.Number(c, n), nil
		},
		Check: func(def *catalog.Table, name string, nameIdent dberr.Ident, ck catalog.Check, row []types.Value) error {
			return bind.CheckRow(cat, def, name, nameIdent, ck, row)
		},
		CheckReads: func(def *catalog.Table, name string, ck catalog.Check) ([]int, error) {
			return bind.CheckReads(cat, def, name, ck)
		},
		DeleteHookReads: func(def *catalog.Table, name string, nameIdent dberr.Ident) ([]int, error) {
			bt, herr := compileDeleteHooks(def, name, nameIdent)
			if herr != nil {
				return nil, herr
			}
			var cols []int
			for _, h := range bt.DeleteHooks {
				if tf, ok := h.TenantFill.Get(); ok {
					cols = append(cols, int(tf.Src))
				}
				for _, cid := range h.SourceReads {
					if pos, ok := def.ColumnIndex(cid); ok {
						cols = append(cols, int(pos))
					}
				}
			}
			return cols, nil
		},
		CheckDeleteHooks: func(ct codec.Table, row codec.Row) error {
			bt, herr := compileDeleteHooks(ct.Def, ct.Name, ct.NameIdent)
			if herr != nil {
				return herr
			}
			hookAcct := tx.Account().Statement().Scope()
			defer hookAcct.Release()
			env := &bind.Env{Now: tx.Time(), IDs: p.lead, Work: hookAcct}
			return exec.ValidateRowDeleteHooks(hookAcct, bt, ct, row, ct.Tenant, env)
		},
		Catalog: cat,
		Scan:    view.Scan,
		AllocRowID: func(tableID catalog.ObjectID, kt keyspace.Tenant) (ids.RowID, error) {
			m, kerr := rowwrite.RowIDCounterMark(tableID, kt)
			if kerr != nil {
				return 0, kerr
			}
			n, terr := p.txLeader(nil).TakeNumber(ctx, m, math.MaxUint64, 0, view.LSN())
			if d, deleted := errors.AsType[commitrequest.CounterDeleted](terr); deleted {
				return 0, conflictError{last: d.Deleted, reason: commitrequest.Conflict}
			}
			if terr != nil {
				return 0, terr
			}
			if n == 0 {
				return 0, dberr.New(reasons.ValueOutOfRange, "the row ID counter of the table reached its maximum value and has no row ID for the row")
			}
			newMarks = append(newMarks, m)
			newRaises = append(newRaises, commitrequest.CounterRaise{Key: m.Key, Limit: math.MaxUint64, Floor: n})
			return ids.RowID(n), nil
		},
	}
	req, err = tx.BuildAgain(req, view, v, b)
	if err == nil {
		req.RebuildReads.Snapshot = view.LSN()
		mergeCounterMarks(&req, newMarks, newRaises)
		if p.holdsShared() {
			err = ComputeSharedDataDelta(&req, view.Get, v.Reader(view.Get))
		}
	}
	p.catalogs.Release(v)
	err = errors.Join(err, view.Close())
	if d, ok := errors.AsType[txn.DefinitionChanged](err); ok {
		return commitrequest.Request{}, conflictError{last: lsn, reason: commitrequest.Conflict, read: d.Read}
	}
	return req, err
}

func mergeCounterMarks(req *commitrequest.Request, marks []commitrequest.Mark, raises []commitrequest.CounterRaise) {
	for _, m := range marks {
		if !slices.ContainsFunc(req.Marks, func(e commitrequest.Mark) bool { return bytes.Equal(e.Key, m.Key) }) {
			req.Marks = append(req.Marks, m)
		}
	}
	for _, r := range raises {
		idx := slices.IndexFunc(req.CounterRaises, func(e commitrequest.CounterRaise) bool { return bytes.Equal(e.Key, r.Key) })
		if idx < 0 {
			req.CounterRaises = append(req.CounterRaises, r)
			continue
		}
		req.CounterRaises[idx].Floor = max(req.CounterRaises[idx].Floor, r.Floor)
	}
}

// applied waits until the State Machine applied the entry of ticket, which
// the Journal committed, and then releases the commit of the entry in the
// Adjudicator. When StopWaiting ends the wait first, applied returns nil:
// the entry is committed, and a later start applies it.
func (p *Processor) applied(ctx context.Context, ticket logentry.Ticket) error {
	defer p.adj.Release(ticket)
	select {
	case <-p.storage.Wait(ticket.LSN()):
	case <-p.adj.Stopped():
	case <-ctx.Done():
		return ctx.Err()
	}
	return nil
}

// abort closes tx, which failed with err, and returns err.
func abort(tx *txn.Tx, err error) error {
	if cerr := tx.Close(); cerr != nil {
		return errors.Join(err, cerr)
	}
	return err
}

// holdsShared reports whether the shard of p holds the data of the SHARED
// tables: the Global Shard, or the one shard of a Query Processor with no
// router.
func (p *Processor) holdsShared() bool {
	return p.sharedRefs.HoldsShared()
}

// ComputeSharedDataDelta sets the SharedDataDelta of req, the change of the
// bytes of the data of the SHARED tables that the mutations of req make on the
// state that get reads, whose catalog cat is, and marks the BitmapEdits of req
// on the SHARED tables as Shared: the Adjudicator adds the change of their
// chunks, which it makes. The change of the mutations is the sizes of the keys
// and the values of the rows, the row ID maps, and the entries of the indexes
// and of the unique constraints of the SHARED tables that they write, less the
// sizes of those that they replace or delete. A deletion of a range counts as
// no change, and a key that an earlier deletion of a range in mutations holds
// counts as absent before. So the change is never less than the change that the
// entry makes. It reads each key that mutations write once.
func ComputeSharedDataDelta(req *commitrequest.Request, get func([]byte) ([]byte, bool, error), cat catalog.Reader) error {
	tables := map[catalog.ObjectID]bool{}
	shared := func(key []byte) (bool, error) {
		id, ok := keyroute.RowDataTable(key)
		if !ok {
			return false, nil
		}
		if is, known := tables[id]; known {
			return is, nil
		}
		d, found, err := cat.Descriptor(id)
		if err != nil {
			return false, err
		}
		t, isTable := d.(*catalog.Table)
		is := found && isTable && t.Shared
		tables[id] = is
		return is, nil
	}
	var delta int64
	sizes := map[string]int64{}
	var deleted []keyspace.Span
	old := func(key []byte) (int64, error) {
		if n, ok := sizes[string(key)]; ok {
			return n, nil
		}
		if slices.ContainsFunc(deleted, func(s keyspace.Span) bool { return s.Contains(key) }) {
			return 0, nil
		}
		v, found, err := get(key)
		if err != nil || !found {
			return 0, err
		}
		return rowvalue.CountedSize(key, v), nil
	}
	for _, m := range req.Mutations {
		var key []byte
		var size int64
		switch m := m.(type) {
		case logentry.TablePut:
			key, size = m.Key, rowvalue.CountedSize(m.Key, m.Value)
		case logentry.TableDelete:
			key = m.Key
		case logentry.TableDeleteRange:
			deleted = append(deleted, keyspace.Span{Start: m.Lower, End: m.Upper})
			continue
		default:
			continue
		}
		is, err := shared(key)
		if err != nil {
			return err
		}
		if !is {
			continue
		}
		n, err := old(key)
		if err != nil {
			return err
		}
		delta += size - n
		sizes[string(key)] = size
	}
	for i := range req.BitmapEdits {
		is, err := shared(req.BitmapEdits[i].Key)
		if err != nil {
			return err
		}
		req.BitmapEdits[i].Shared = is
	}
	req.SharedDataDelta = delta
	return nil
}
