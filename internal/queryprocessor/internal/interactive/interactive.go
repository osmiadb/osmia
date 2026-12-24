// Package interactive owns the per-session lifecycle, mutex guard,
// context-cancellation hook, lazy SHARED-table snapshot pinning, fence
// admission/rechecks, and idempotency record checks/writes for interactive
// transactions.
//
// # Invariants
//
//   - Session.end runs its cleanup (closing tx, storing err, releasing the
//     slotgate slot) at most once under Session.mu; subsequent calls leave
//     Session.err untouched.
//   - Session.expire uses TryLock so it never blocks a concurrent statement or
//     commit holding Session.mu; in-flight operations observe expiration on
//     their own snapshot checks.
//   - lazyShared pins a SHARED-table snapshot at most once, verifies its
//     CatalogVersion matches the local snapshot's CatalogVersion, and checks
//     each accessed table ID at most once against Ref.Check.
//   - FenceAt is the single owner for reading and decoding a tenant fence from
//     any KV lookup function.
//   - Deps.CatchUpShard carries the shard ID needing pre-commit catalog
//     catch-up as opt.Val[ids.ShardID], or None when no pre-commit catch-up
//     is required.
//   - On the first statement of a session with an idempotency key, fence
//     verification runs before recorded-key validation after take-over, which
//     runs before the DISK_FULL idempotency TTL check (fence -> recorded key ->
//     TTL). StepHooks.AdmitDiskFull runs this sequence before statement
//     execution for FenceKnown transitions (and runs recorded key -> TTL after
//     StepHooks.Before for FenceAlreadyChecked). For FenceDeferred transitions,
//     StepHooks.After runs fence (when the statement changes the fence) ->
//     recorded key -> TTL after statement execution evaluates the transition.
package interactive

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/cursor"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/diskfull"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/keyroute"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/slotgate"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// AuditEntry carries one pre-normalized audit event buffered until commit
// confirmation.
type AuditEntry struct {
	Statement  dberr.Msg
	Tenant     tenant.Key
	TenantType opt.Val[dberr.Ident]
	ShardID    opt.Val[ids.ShardID]
	Count      opt.Val[uint64]
	QueryID    opt.Val[ids.QueryID]
}

// ReplayAuthOutcome is the sealed outcome of verifying a caller against a
// valid recorded idempotency entry. I/O, snapshot, and internal errors are
// returned separately as error.
type ReplayAuthOutcome interface{ replayAuthOutcome() }

type replayAuthAllowed struct{}
type replayAuthUnauth struct{ err error }
type replayAuthDenied struct{ err error }

func (replayAuthAllowed) replayAuthOutcome() {}
func (replayAuthUnauth) replayAuthOutcome()  {}
func (replayAuthDenied) replayAuthOutcome()  {}

// ReplayAuthAllowed reports that the caller may replay the recorded entry.
func ReplayAuthAllowed() ReplayAuthOutcome { return replayAuthAllowed{} }

// ReplayAuthUnauth reports that live credential verification failed.
func ReplayAuthUnauth(err error) ReplayAuthOutcome { return replayAuthUnauth{err: err} }

// ReplayAuthDenied reports that the caller lacks permission for the record.
func ReplayAuthDenied(err error) ReplayAuthOutcome { return replayAuthDenied{err: err} }

// ReplayAuthCases handles every ReplayAuthOutcome variant.
//
//exhaustruct:enforce
type ReplayAuthCases[R any] struct {
	Allowed func() R
	Unauth  func(error) R
	Denied  func(error) R
}

// MatchReplayAuth dispatches exhaustively over o.
func MatchReplayAuth[R any](o ReplayAuthOutcome, c ReplayAuthCases[R]) R {
	switch v := o.(type) {
	case replayAuthAllowed:
		return c.Allowed()
	case replayAuthUnauth:
		return c.Unauth(v.err)
	case replayAuthDenied:
		return c.Denied(v.err)
	default:
		panic(fmt.Sprintf("unknown replay auth outcome %T", o))
	}
}

type admissionState interface{ admissionState() }

type admitOwn struct{}
type admitTakeOver struct{}
type admitDenied struct{ err error }

func (admitOwn) admissionState()      {}
func (admitTakeOver) admissionState() {}
func (admitDenied) admissionState()   {}

// CommitAuth carries the accumulated authorization and audit state passed to
// CommitTx for pre-commit verification and post-commit audit emission.
type CommitAuth struct {
	Principal    authz.Principal
	Tenant       tenant.Key
	Privileges   []idempotency.PrivilegeEntry
	NonLifecycle bool
	Audits       []AuditEntry
}

// Key is the idempotency key specification of an interactive transaction.
type Key struct {
	Key      string
	TTL      time.Duration
	Hash     [sha256.Size]byte
	Response func() ([]byte, error)
	Replay   func(response []byte, catalogVersion logentry.LSN) error
}

// End is how the client ends an interactive transaction. The zero End is
// Rollback.
type End bool

const (
	Rollback End = false
	Commit   End = true
)

// NumberSaver persists allocated AUTO_INCREMENT numbers before returning
// statement results to an interactive client.
type NumberSaver interface {
	SaveNumbers(ctx context.Context, saves []commitrequest.Save) error
}

// FenceReader reads the latest tenant fence from the Adjudicator.
type FenceReader interface {
	TenantFence(t keyspace.Tenant) (keyspace.TenantFence, bool, error)
}

// FenceCheck describes whether the fence transition of the current statement
// has already been verified, is statically known and ready to verify, or is
// deferred until statement execution evaluates it.
type FenceCheck interface {
	fenceCheck()
}

type (
	fenceChecked struct{}
	fenceReady   struct{ tr commitrequest.FenceTransition }
	fenceDefer   struct{}
)

func (fenceChecked) fenceCheck() {}
func (fenceReady) fenceCheck()   {}
func (fenceDefer) fenceCheck()   {}

// FenceAlreadyChecked reports that the caller already checked the fence for
// the statement.
func FenceAlreadyChecked() FenceCheck { return fenceChecked{} }

// FenceKnown reports that the statement's fence transition is tr and does not
// depend on runtime expression evaluation.
func FenceKnown(tr commitrequest.FenceTransition) FenceCheck { return fenceReady{tr: tr} }

// FenceDeferred reports that the statement's fence transition cannot be
// checked until statement execution runs.
func FenceDeferred() FenceCheck { return fenceDefer{} }

// StepHooks runs fence and DISK_FULL checks around one interactive statement
// under the session lock.
//
//exhaustruct:enforce
type StepHooks struct {
	Cap            auth.DataTxCap
	Before         func() error
	AdmitDiskFull  func(FenceCheck, func(*diskfull.TxSummary) error) error
	After          func(changesFence bool) error
	RecordStepAuth func(privs []idempotency.PrivilegeEntry, nonLifecycle bool, audit opt.Val[AuditEntry]) error
}

// Deps supplies the narrow roles and callbacks used by Run and Session.
//
//exhaustruct:enforce
type Deps[S any] struct {
	Kind              slotgate.Kind
	CatchUpShard      opt.Val[ids.ShardID]
	Wall              clock.Clock
	Clock             idempotency.ClockSource
	Saver             NumberSaver
	Fences            FenceReader
	Slots             *slotgate.Gate
	Snapshots         *snapshots.Registry
	SharedRefs        *sharedrefs.Coordinator
	Keys              *idempotency.Keys
	Records           *idempotency.Counter
	ConfirmedSnapshot func(ctx context.Context, minLSN logentry.LSN) (*snapshots.Handle, error)
	CatchUpRequested  func(ctx context.Context, shardIDs ...ids.ShardID) error
	CatchUpCatalog    func(ctx context.Context, target logentry.LSN, shardIDs ...ids.ShardID) error
	NewTx             func(s, shared *snapshots.Handle, req *account.Request) *txn.Tx
	NewTxCustomShared func(s *snapshots.Handle, shared txn.Snapshot, req *account.Request) *txn.Tx
	CommitTx          func(ctx context.Context, tx *txn.Tx, policy commitrequest.DiskFullPolicy, ca CommitAuth) error
	PeekReplayAuth    func(ctx context.Context, principal authz.Principal, tn tenant.Key, minCatalog logentry.LSN, rec idempotency.Record) (ReplayAuthOutcome, error)
	VerifyCommitAuth  func(ctx context.Context, principal authz.Principal, tn tenant.Key, minCatalog logentry.LSN, privs []idempotency.PrivilegeEntry, nonLifecycle bool) error
	FenceError        func(tn tenant.Key, err error) error
	DiskFull          func() bool
	RunStep           func(tx *txn.Tx, absStmtNum int, s S, readOnly bool, hooks StepHooks) (exec.Result, error)
	TxCommitted       func()
	// OnIdle runs when the session enters IDLE waiting for the next client
	// message, retaining any previously recorded statement.
	OnIdle func()
	// OnRunning runs when the session resumes active execution (Execute or commit).
	OnRunning func()
	// OnEnd runs once when the session ends with its terminal error (nil for
	// clean commit or rollback).
	OnEnd func(err error)
}

// Begin holds the shard-local inputs needed to start one interactive session.
//
//exhaustruct:enforce
type Begin struct {
	Tenant      tenant.Key
	Key         *Key
	ReadOnly    bool
	Fence       fencetoken.Digest
	Tag         opt.Val[ids.Tag]
	TraceID     ids.TraceID
	TargetShard ids.ShardID
	Cap         auth.DataTxCap
}

var errEnded = errors.New("the interactive transaction ended")

// Run executes one interactive transaction on the owning shard's dependencies.
func Run[S any](ctx context.Context, deps Deps[S], b Begin, run func(*Session[S]) (End, error)) error {
	if err := b.Cap.CheckTenant(b.Tenant); err != nil {
		return err
	}
	if err := deps.Slots.Begin(deps.Kind); err != nil {
		return err
	}
	if err := deps.CatchUpRequested(ctx, b.TargetShard); err != nil {
		deps.Slots.End(deps.Kind)
		return err
	}
	var key *keyOfInteractive
	if b.Key != nil {
		var err error
		if key, err = holdKey(ctx, deps.Wall, deps.Keys, b.Tenant, b.Key); err != nil {
			deps.Slots.End(deps.Kind)
			return err
		}
		key.fence = b.Fence
		defer key.release()
	}
	var floor logentry.LSN
	ta, isTenant := deps.SharedRefs.TenantAccess()
	if isTenant {
		if err := ta.Barrier.WaitRefTickets(ctx, sharedrefs.RefTenant(b.Tenant)); err != nil {
			deps.Slots.End(deps.Kind)
			return err
		}
		floor = ta.Ref().PublishedLSN()
	}
	s, err := deps.ConfirmedSnapshot(ctx, 0)
	if err != nil {
		deps.Slots.End(deps.Kind)
		return err
	}
	var shared *lazyShared
	if isTenant {
		has, err := s.Catalog().HasSharedTables(s.Scan)
		if err != nil {
			deps.Slots.End(deps.Kind)
			return errors.Join(err, s.Close())
		}
		if has {
			shared = &lazyShared{
				ref:    ta.RefAccess,
				snaps:  deps.Snapshots,
				catch:  deps.CatchUpCatalog,
				ctx:    ctx,
				local:  s,
				floor:  floor,
				expire: nil,
			}
		}
	}
	req := account.NewRequest(ctx, b.Tenant, account.User)
	req.Tag = b.Tag
	req.TraceID = b.TraceID
	var tx *txn.Tx
	if shared != nil {
		tx = deps.NewTxCustomShared(s, shared, req)
	} else {
		tx = deps.NewTx(s, nil, req)
	}
	it := &Session[S]{
		deps:      deps,
		ctx:       ctx,
		tx:        tx,
		key:       key,
		readOnly:  b.ReadOnly,
		catalog:   s.Catalog().Version(),
		cap:       b.Cap,
		admission: admitOwn{},
	}
	if shared != nil {
		shared.expire = it.expire
	}
	if b.ReadOnly {
		it.tx.ReadOnly()
	}
	if err := it.admit(s, b.Fence, b.Cap); err != nil {
		return err
	}
	if _, own := it.admission.(admitOwn); key != nil && own {
		if done, err := it.recorded(); done || err != nil {
			return err
		}
	}
	deps.Snapshots.Watch(s.Entry(), snapshots.HolderTransaction, it.expire)
	stop := context.AfterFunc(ctx, func() { it.abort(context.Cause(ctx)) })
	defer stop()
	if deps.OnIdle != nil {
		deps.OnIdle()
	}
	end, err := run(it)
	switch {
	case err != nil:
		return it.fail(err)
	case end == Rollback:
		return it.rollback()
	}
	return it.commit(ctx)
}

type auditKey struct {
	statement     string
	tenant        tenant.Key
	tenantType    string
	hasTenantType bool
	shardID       ids.ShardID
	hasShardID    bool
	count         uint64
	hasCount      bool
}

func auditKeyOf(a AuditEntry) auditKey {
	tt, hasTT := a.TenantType.Get()
	var ttStr string
	if hasTT {
		ttStr = tt.String()
	}
	sid, hasSID := a.ShardID.Get()
	cnt, hasCnt := a.Count.Get()
	return auditKey{
		statement:     a.Statement.String(),
		tenant:        a.Tenant,
		tenantType:    ttStr,
		hasTenantType: hasTT,
		shardID:       sid,
		hasShardID:    hasSID,
		count:         cnt,
		hasCount:      hasCnt,
	}
}

type countedAudit struct {
	entry AuditEntry
	count int
}

// Session holds one interactive transaction over one snapshot from begin until
// end. Its methods are safe for concurrent use.
type Session[S any] struct {
	deps Deps[S]
	ctx  context.Context

	mu           sync.Mutex
	tx           *txn.Tx
	err          error
	steps        int
	key          *keyOfInteractive
	readOnly     bool
	catalog      logentry.LSN
	admission    admissionState
	cap          auth.DataTxCap
	diskFull     diskfull.TxSummary
	privs        []idempotency.PrivilegeEntry
	privKeys     []string
	nonLifecycle bool
	audits       []countedAudit
	auditIdx     map[auditKey]int
}

// CatalogVersion returns the catalog version of the snapshot of the session.
func (it *Session[S]) CatalogVersion() logentry.LSN { return it.catalog }

// Execute runs step s in the session and saves any newly allocated
// AUTO_INCREMENT numbers before returning the result.
func (it *Session[S]) Execute(s S) (exec.Result, error) {
	it.mu.Lock()
	defer it.mu.Unlock()
	if it.tx == nil {
		return exec.Result{}, it.err
	}
	if it.deps.OnRunning != nil {
		it.deps.OnRunning()
	}
	absStmtNum := it.steps
	it.steps++
	res, err := it.deps.RunStep(it.tx, absStmtNum, s, it.readOnly, it.stepHooks(absStmtNum))
	if saves := it.tx.Unsaved(); err == nil && len(saves) > 0 {
		err = it.deps.Saver.SaveNumbers(it.ctx, saves)
	}
	if err != nil {
		err = preserveKillCause(it.ctx, err)
		it.end(err)
		return exec.Result{}, it.err
	}
	if it.deps.OnIdle != nil {
		it.deps.OnIdle()
	}
	return res, nil
}

func (it *Session[S]) stepHooks(absStmtNum int) StepHooks {
	needStmt0TTL := absStmtNum == 0 && it.key != nil
	return StepHooks{
		Cap: it.cap,
		Before: func() error {
			if _, denied := it.admission.(admitDenied); denied {
				return nil
			}
			return it.checkFence()
		},
		AdmitDiskFull: func(fence FenceCheck, fn func(*diskfull.TxSummary) error) error {
			if d, denied := it.admission.(admitDenied); denied {
				it.admission = admitOwn{}
				return d.err
			}
			switch f := fence.(type) {
			case fenceChecked:
				if needStmt0TTL {
					if err := it.admitStmt0Key(); err != nil {
						return err
					}
					needStmt0TTL = false
				}
			case fenceReady:
				if err := it.checkFenceFor(f.tr); err != nil {
					return err
				}
				if needStmt0TTL {
					if err := it.admitStmt0Key(); err != nil {
						return err
					}
					needStmt0TTL = false
				}
			case fenceDefer:
			default:
				return dberr.Internal(errors.New("interactive fence check state is missing"))
			}
			return fn(&it.diskFull)
		},
		After: func(changes bool) error {
			if changes {
				if err := it.checkFence(); err != nil {
					return err
				}
			}
			if _, takeOver := it.admission.(admitTakeOver); takeOver {
				if err := it.recordedAfterTakeOver(); err != nil {
					return err
				}
			}
			if needStmt0TTL {
				needStmt0TTL = false
				if err := diskfull.CheckIdempotencyTTL(diskfull.IsFull(it.deps.DiskFull), true, it.key.TTL); err != nil {
					return err
				}
			}
			return nil
		},
		RecordStepAuth: func(privs []idempotency.PrivilegeEntry, nonLifecycle bool, audit opt.Val[AuditEntry]) error {
			for _, pe := range privs {
				ck, err := pe.CanonicalKey()
				if err != nil {
					return dberr.Internal(err)
				}
				idx, seen := slices.BinarySearch(it.privKeys, ck)
				if seen {
					continue
				}
				it.privKeys = slices.Insert(it.privKeys, idx, ck)
				it.privs = append(it.privs, pe)
			}
			if nonLifecycle {
				it.nonLifecycle = true
			}
			if a, ok := audit.Get(); ok {
				k := auditKeyOf(a)
				if idx, seen := it.auditIdx[k]; seen {
					it.audits[idx].count++
				} else {
					if it.auditIdx == nil {
						it.auditIdx = make(map[auditKey]int)
					}
					it.auditIdx[k] = len(it.audits)
					it.audits = append(it.audits, countedAudit{entry: a, count: 1})
				}
			}
			return nil
		},
	}
}

func (it *Session[S]) expandedAudits() []AuditEntry {
	if len(it.audits) == 0 {
		return nil
	}
	total := 0
	for _, ca := range it.audits {
		total += ca.count
	}
	out := make([]AuditEntry, 0, total)
	for _, ca := range it.audits {
		for range ca.count {
			out = append(out, ca.entry)
		}
	}
	return out
}

func (it *Session[S]) admitStmt0Key() error {
	if _, takeOver := it.admission.(admitTakeOver); takeOver {
		if err := it.recordedAfterTakeOver(); err != nil {
			return err
		}
	}
	return diskfull.CheckIdempotencyTTL(diskfull.IsFull(it.deps.DiskFull), true, it.key.TTL)
}

func (it *Session[S]) commit(ctx context.Context) error {
	it.mu.Lock()
	defer it.mu.Unlock()
	if it.tx == nil {
		return it.err
	}
	if it.deps.OnRunning != nil {
		it.deps.OnRunning()
	}
	if d, denied := it.admission.(admitDenied); denied {
		it.admission = admitOwn{}
		it.end(d.err)
		return it.err
	}
	tx := it.tx
	if err := it.checkFence(); err != nil {
		it.end(err)
		return it.err
	}
	if _, takeOver := it.admission.(admitTakeOver); takeOver {
		if err := it.recordedAfterTakeOver(); err != nil {
			it.end(err)
			return it.err
		}
	}
	if it.deps.VerifyCommitAuth == nil {
		it.end(dberr.Internal(errors.New("interactive VerifyCommitAuth callback is missing")))
		return it.err
	}
	if verr := it.deps.VerifyCommitAuth(ctx, it.cap.Principal(), it.tx.Tenant(), it.catalog, it.privs, it.nonLifecycle); verr != nil {
		it.end(verr)
		return it.err
	}
	privBytes, eerr := idempotency.EncodePrivileges(it.privs)
	if eerr != nil {
		it.end(eerr)
		return it.err
	}
	var hasKey bool
	var keyTTL time.Duration
	if it.key != nil {
		hasKey, keyTTL = true, it.key.TTL
	}
	admit, err := diskfull.AdmitInteractiveCommit(diskfull.IsFull(it.deps.DiskFull), it.diskFull, hasKey, keyTTL)
	if err != nil {
		it.end(err)
		return it.err
	}
	policy := commitrequest.DiskFullRejectClient
	if admit {
		policy = commitrequest.DiskFullAdmitClient
	}
	wroteBeforeRecord := !tx.WroteNothing()
	err = it.writeRecord(privBytes)
	if shardID, ok := it.deps.CatchUpShard.Get(); err == nil && wroteBeforeRecord && ok {
		err = it.deps.CatchUpRequested(ctx, shardID)
	}
	ca := CommitAuth{
		Principal:    it.cap.Principal(),
		Tenant:       tx.Tenant(),
		Privileges:   it.privs,
		NonLifecycle: it.nonLifecycle,
		Audits:       it.expandedAudits(),
	}
	if err == nil {
		err = it.deps.CommitTx(ctx, tx, policy, ca)
	}
	if err != nil {
		err = preserveKillCause(it.ctx, err)
		it.end(err)
		return it.err
	}
	it.deps.TxCommitted()
	it.key.committed(it.deps.Records)
	it.end(errEnded)
	return nil
}

func (it *Session[S]) rollback() error {
	it.mu.Lock()
	defer it.mu.Unlock()
	if it.tx == nil {
		return it.err
	}
	err := it.tx.Close()
	it.end(errEnded)
	return err
}

func (it *Session[S]) fail(err error) error {
	it.mu.Lock()
	defer it.mu.Unlock()
	if it.tx == nil {
		return err
	}
	it.end(preserveKillCause(it.ctx, err))
	return it.err
}

func (it *Session[S]) abort(err error) {
	it.mu.Lock()
	defer it.mu.Unlock()
	it.end(err)
}

func (it *Session[S]) expire(err error) {
	if !it.mu.TryLock() {
		return
	}
	defer it.mu.Unlock()
	it.end(err)
}

func (it *Session[S]) end(err error) {
	if it.tx == nil {
		return
	}
	if cerr := it.tx.Close(); cerr != nil {
		err = errors.Join(err, cerr)
	}
	it.tx, it.err = nil, err
	it.deps.Slots.End(it.deps.Kind)
	if it.deps.OnEnd != nil {
		if errors.Is(err, errEnded) {
			it.deps.OnEnd(nil)
		} else {
			it.deps.OnEnd(err)
		}
	}
}

// preserveKillCause replaces context.Canceled with context.Cause(ctx) when
// cancellation carries a non-Canceled cause (such as QUERY_KILLED).
func preserveKillCause(ctx context.Context, err error) error {
	if err == nil || !errors.Is(err, context.Canceled) {
		return err
	}
	if cause := context.Cause(ctx); cause != nil && !errors.Is(cause, context.Canceled) {
		return cause
	}
	return err
}

type keyOfInteractive struct {
	Key
	record    []byte
	release   func()
	fence     fencetoken.Digest
	privBytes []byte
	replaced  int64
	size      int64
}

func holdKey(ctx context.Context, wall clock.Clock, keys *idempotency.Keys, tn tenant.Key, k *Key) (*keyOfInteractive, error) {
	key, err := idempotency.RecordKey(tn, k.Key)
	if err != nil {
		return nil, err
	}
	limit := clock.NewTimer(wall, snapshots.HoldMax)
	defer limit.Stop()
	release, err := keys.Acquire(ctx, key, limit.C())
	if errors.Is(err, idempotency.ErrWaitLimit) {
		return nil, dberr.New(reasons.TxConflict, fmt.Sprintf("the transaction did not begin, because another transaction with its idempotency key was still in progress after a wait of %s, the limit of the wait of a begin; begin the transaction again", snapshots.HoldMax))
	}
	if err != nil {
		return nil, err
	}
	return &keyOfInteractive{Key: *k, record: key, release: release}, nil
}

func (it *Session[S]) recorded() (bool, error) {
	it.mu.Lock()
	defer it.mu.Unlock()
	k := it.key
	value, found, err := it.tx.Lookup(k.record)
	if err == nil && found {
		var r idempotency.Record
		if r, err = idempotency.DecodeRecord(value); err == nil {
			if !r.Valid(it.deps.Clock.LeaderTime()) {
				k.replaced = int64(len(k.record) + len(value))
			} else if it.deps.PeekReplayAuth == nil {
				err = dberr.Internal(errors.New("interactive PeekReplayAuth callback is missing"))
			} else {
				var out ReplayAuthOutcome
				if out, err = it.deps.PeekReplayAuth(it.ctx, it.cap.Principal(), it.tx.Tenant(), it.catalog, r); err == nil {
					err = MatchReplayAuth(out, ReplayAuthCases[error]{
						Allowed: func() error {
							if r.Kind != idempotency.RecordOfTransaction || r.Hash != k.Hash {
								return idempotency.KeyReused(r, idempotency.RecordOfTransaction)
							}
							if rerr := k.Replay(r.Response, it.catalog); rerr != nil {
								return rerr
							}
							return errEnded
						},
						Unauth: func(aerr error) error { return aerr },
						Denied: func(derr error) error { return derr },
					})
				}
			}
		}
	}
	if err == nil {
		if _, _, gerr := it.tx.Get(nil, k.record); gerr != nil {
			it.end(gerr)
			return true, it.err
		}
		return false, nil
	}
	it.end(err)
	if errors.Is(it.err, errEnded) {
		return true, nil
	}
	return true, it.err
}

func (it *Session[S]) writeRecord(privBytes []byte) error {
	k := it.key
	if k == nil {
		return nil
	}
	if len(privBytes) == 0 {
		privBytes = []byte{0}
	}
	k.privBytes = privBytes
	response, err := k.Response()
	if err != nil {
		return err
	}
	txAcct := it.tx.Account()
	accounted := len(k.privBytes) + len(response)
	completed := func() ([]byte, error) {
		return idempotency.FinalizeResponse(txAcct, k.record, k.fence, k.privBytes, &accounted, &k.size, k.Response)
	}
	if err := it.tx.Record(idempotency.RecordMark(k.record, idempotency.RecordOfTransaction, k.fence, k.Hash, k.TTL, k.privBytes, response), completed); err != nil {
		return err
	}
	k.size = idempotency.RecordSize(k.record, response, k.fence, k.privBytes)
	return nil
}

func (k *keyOfInteractive) committed(c *idempotency.Counter) {
	if k == nil {
		return
	}
	c.Change(1, k.size)
	if k.replaced > 0 {
		c.Change(-1, -k.replaced)
	}
}

// FenceCallerOf converts the principal identity of dc into a validated
// keyspace.FenceCaller. Static token principals record the token name, JWT
// principals record the paired issuer name and subject, and loopback
// principals record the zero FenceCaller.
func FenceCallerOf(dc auth.DataTxCap) (keyspace.FenceCaller, error) {
	cred, ok := dc.Principal().Credential().Get()
	if !ok {
		return keyspace.FenceCaller{}, nil
	}
	return cred.FenceCaller()
}

func (it *Session[S]) admit(s *snapshots.Handle, token fencetoken.Digest, dc auth.DataTxCap) error {
	tn := it.tx.Tenant()
	if _, ok := tn.Get(); !ok {
		return nil
	}
	it.tx.RequireFence(token, func() (keyspace.FenceCaller, error) {
		return FenceCallerOf(dc)
	})
	cur, fenced, err := FenceAt(s.Get, tn)
	if err == nil {
		_, err = commitrequest.DecideFence(cur, fenced, commitrequest.FencePrecondition{Token: token}, commitrequest.FenceTransition{})
	}
	r, refused := errors.AsType[*commitrequest.FenceRejected](err)
	switch {
	case refused && !it.readOnly && r.Fenced:
		var next admissionState
		if next, err = it.peekTakeOver(s, dc); err == nil {
			it.admission = next
			return nil
		}
	case refused && !it.readOnly:
		var next admissionState
		if next, err = it.recordFencedBy(s, token, dc); err == nil {
			it.admission = next
			return nil
		}
	case err == nil:
		it.admission = admitOwn{}
		return nil
	}
	it.mu.Lock()
	defer it.mu.Unlock()
	it.end(it.deps.FenceError(tn, err))
	return it.err
}

// FenceAt returns the fence of the tenant tn in the state that get reads,
// and whether tn is fenced there.
func FenceAt(get func(key []byte) ([]byte, bool, error), tn tenant.Key) (keyspace.TenantFence, bool, error) {
	key, err := keyspace.TenantFenceKey(sharedrefs.RefTenant(tn))
	if err != nil {
		return keyspace.TenantFence{}, false, err
	}
	value, found, err := get(key)
	if err != nil || !found {
		return keyspace.TenantFence{}, false, err
	}
	f, err := keyspace.DecodeTenantFence(value)
	return f, err == nil, err
}

func (it *Session[S]) peekReplay(r idempotency.Record, dc auth.DataTxCap) (ReplayAuthOutcome, error) {
	if it.deps.PeekReplayAuth == nil {
		return nil, dberr.Internal(errors.New("interactive PeekReplayAuth callback is missing"))
	}
	return it.deps.PeekReplayAuth(it.ctx, dc.Principal(), it.tx.Tenant(), it.catalog, r)
}

func (it *Session[S]) peekTakeOver(s *snapshots.Handle, dc auth.DataTxCap) (admissionState, error) {
	k := it.key
	if k == nil {
		return admitTakeOver{}, nil
	}
	value, found, err := s.Get(k.record)
	if err != nil || !found {
		return admitTakeOver{}, err
	}
	r, err := idempotency.DecodeRecord(value)
	if err != nil {
		return nil, err
	}
	if !r.Valid(it.deps.Clock.LeaderTime()) {
		return admitTakeOver{}, nil
	}
	out, err := it.peekReplay(r, dc)
	if err != nil {
		return nil, err
	}
	type res struct {
		state admissionState
		err   error
	}
	got := MatchReplayAuth(out, ReplayAuthCases[res]{
		Allowed: func() res { return res{state: admitTakeOver{}} },
		Unauth:  func(aerr error) res { return res{err: aerr} },
		Denied:  func(derr error) res { return res{state: admitDenied{err: derr}} },
	})
	return got.state, got.err
}

func (it *Session[S]) recordFencedBy(s *snapshots.Handle, token fencetoken.Digest, dc auth.DataTxCap) (admissionState, error) {
	k := it.key
	if k == nil {
		return admitTakeOver{}, nil
	}
	value, found, err := s.Get(k.record)
	if err != nil || !found {
		return admitTakeOver{}, err
	}
	r, err := idempotency.DecodeRecord(value)
	if err != nil {
		return nil, err
	}
	if !r.Valid(it.deps.Clock.LeaderTime()) {
		return admitTakeOver{}, nil
	}
	out, err := it.peekReplay(r, dc)
	if err != nil {
		return nil, err
	}
	matched := r.FencedBy(token)
	type res struct {
		state admissionState
		err   error
	}
	got := MatchReplayAuth(out, ReplayAuthCases[res]{
		Allowed: func() res {
			if matched {
				return res{state: admitOwn{}}
			}
			return res{state: admitTakeOver{}}
		},
		Unauth: func(aerr error) res { return res{err: aerr} },
		Denied: func(derr error) res { return res{state: admitDenied{err: derr}} },
	})
	return got.state, got.err
}

func (it *Session[S]) checkFence() error {
	return it.checkFenceFor(it.tx.FenceTransition())
}

func (it *Session[S]) checkFenceFor(tr commitrequest.FenceTransition) error {
	pre, ok := it.tx.FencePrecondition()
	if !ok {
		return nil
	}
	tn := it.tx.Tenant()
	cur, fenced, err := it.deps.Fences.TenantFence(sharedrefs.RefTenant(tn))
	if err != nil {
		return err
	}
	_, err = commitrequest.DecideFence(cur, fenced, commitrequest.FencePrecondition{Token: pre.Token}, tr)
	return it.deps.FenceError(tn, err)
}

func (it *Session[S]) recordedAfterTakeOver() error {
	it.admission = admitOwn{}
	k := it.key
	if k == nil {
		return nil
	}
	value, found, err := it.tx.Lookup(k.record)
	if err != nil {
		return err
	}
	if !found {
		_, _, err = it.tx.Get(nil, k.record)
		return err
	}
	r, err := idempotency.DecodeRecord(value)
	if err != nil {
		return err
	}
	if !r.Valid(it.deps.Clock.LeaderTime()) {
		k.replaced = int64(len(k.record) + len(value))
		_, _, err = it.tx.Get(nil, k.record)
		return err
	}
	out, err := it.peekReplay(r, it.cap)
	if err != nil {
		return err
	}
	return MatchReplayAuth(out, ReplayAuthCases[error]{
		Allowed: func() error { return idempotency.KeyReused(r, idempotency.RecordOfTransaction) },
		Unauth:  func(aerr error) error { return aerr },
		Denied:  func(derr error) error { return derr },
	})
}

// lazyShared pins the SHARED-table projection snapshot on first SHARED-table
// read inside an interactive transaction.
type lazyShared struct {
	ref      sharedrefs.RefAccess
	snaps    *snapshots.Registry
	catch    func(ctx context.Context, target logentry.LSN, shardIDs ...ids.ShardID) error
	ctx      context.Context
	local    *snapshots.Handle
	floor    logentry.LSN
	pinned   *snapshots.Handle
	verified map[ids.ObjectID]struct{}
	expire   func(error)
}

var _ txn.Snapshot = (*lazyShared)(nil)

func (l *lazyShared) Columnar() (txn.ColumnarReader, bool) { return nil, false }

func errSharedMoved() error {
	return dberr.New(reasons.TxConflict, "the transaction read a SHARED table that a transaction that committed after its begin changed, or whose definition changed; run the transaction again from its begin")
}

func (l *lazyShared) verify(key []byte) error {
	id, ok := keyroute.RowDataTable(key)
	if l.pinned == nil {
		if err := l.ref.Ref().Wait(l.ctx, l.floor); err != nil {
			return err
		}
		pinned, err := l.ref.RefSnapshot()
		if err != nil {
			return err
		}
		if ver := l.local.CatalogVersion(); pinned.CatalogVersion() < ver {
			if err := pinned.Close(); err != nil {
				return err
			}
			if pinned, err = l.catchUp(ver); err != nil {
				return err
			}
		}
		if pinned.CatalogVersion() != l.local.CatalogVersion() {
			return errors.Join(errSharedMoved(), pinned.Close())
		}
		l.pinned = pinned
		if l.expire != nil {
			l.snaps.Watch(pinned.Entry(), snapshots.HolderTransaction, l.expire)
		}
	}
	if !ok {
		return nil
	}
	if _, done := l.verified[id]; done {
		return nil
	}
	spans := []keyspace.Span{tablekey.TableRowGroupSpan(id), tablekey.IndexEntryGroupSpan(id), tablekey.UniqueEntryGroupSpan(id), tablekey.RowIdMapGroupSpan(id)}
	reads := make([]commitrequest.Range, len(spans))
	for i, sp := range spans {
		reads[i] = commitrequest.Range{Lower: sp.Start, Upper: sp.End}
	}
	if _, _, conflict := l.ref.Ref().Check(l.floor, reads); conflict {
		return errSharedMoved()
	}
	if l.verified == nil {
		l.verified = map[ids.ObjectID]struct{}{}
	}
	l.verified[id] = struct{}{}
	return nil
}

func (l *lazyShared) catchUp(ver logentry.LSN) (*snapshots.Handle, error) {
	if err := l.catch(l.ctx, ver, shardmap.GlobalID); err != nil {
		return nil, err
	}
	if _, err := l.ref.Ref().ReadIndex(l.ctx); err != nil {
		return nil, err
	}
	return l.ref.RefSnapshot()
}

func (l *lazyShared) Get(key []byte) ([]byte, bool, error) {
	if err := l.verify(key); err != nil {
		return nil, false, err
	}
	return l.pinned.Get(key)
}

func (l *lazyShared) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	if err := l.verify(lower); err != nil {
		return err
	}
	return l.pinned.Scan(lower, upper, fn)
}

func (l *lazyShared) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	if err := l.verify(lower); err != nil {
		return err
	}
	return l.pinned.ScanReverse(lower, upper, fn)
}

func (l *lazyShared) Cursor() (cursor.RangeCursor, error) { return &lazyCursor{l: l}, nil }

func (l *lazyShared) StreamEvent(id logentry.StreamID, pos uint64) ([]byte, error) {
	return nil, fmt.Errorf("read the event at position %d of the stream %d: the snapshot of the SHARED tables holds no event", pos, id)
}

func (l *lazyShared) LSN() logentry.LSN {
	if l.pinned == nil {
		return l.floor
	}
	return l.pinned.LSN()
}

func (l *lazyShared) Taken() time.Time {
	if l.pinned == nil {
		return l.local.Taken()
	}
	return l.pinned.Taken()
}

func (l *lazyShared) Catalog() *catalog.Version { return l.local.Catalog() }

func (l *lazyShared) Check() error {
	if l.pinned == nil {
		return nil
	}
	return l.pinned.Check()
}

func (l *lazyShared) Close() error {
	if l.pinned == nil {
		return nil
	}
	return l.pinned.Close()
}

type lazyCursor struct {
	l *lazyShared
	c cursor.RangeCursor
}

func (c *lazyCursor) open(lower []byte) error {
	if err := c.l.verify(lower); err != nil {
		return err
	}
	if c.c != nil {
		return nil
	}
	cur, err := c.l.pinned.Cursor()
	if err != nil {
		return err
	}
	c.c = cur
	return nil
}

func (c *lazyCursor) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	if err := c.open(lower); err != nil {
		return err
	}
	return c.c.Scan(lower, upper, fn)
}

func (c *lazyCursor) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	if err := c.open(lower); err != nil {
		return err
	}
	return c.c.ScanReverse(lower, upper, fn)
}

func (c *lazyCursor) Close() error {
	if c.c == nil {
		return nil
	}
	return c.c.Close()
}
