package queryprocessor

import (
	"context"
	"errors"
	"math"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
)

type killedJobEntry struct {
	id   ids.JobID
	kind jobfmt.JobKind
	rec  jobfmt.JobRecord
}

func killJobsOnDrop(
	ctx context.Context,
	az authorizer,
	tx *txn.Tx,
	b *batchRun,
	jobIDs []ids.JobID,
	stmtKind statements.Kind,
	stepPrivs *[]idempotency.PrivilegeEntry,
) error {
	principal := b.auth.principal()
	checkedAdmin := principal.IsLoopback()
	for _, jid := range jobIDs {
		if slices.ContainsFunc(b.killedJobs, func(k killedJobEntry) bool { return k.id == jid }) {
			continue
		}
		rec, found, err := readMetaJobInTx(tx, jid)
		if err != nil {
			return err
		}
		if !found || rec.State().IsTerminal(rec.Spec.Kind()) {
			continue
		}
		if rec.Owner.Kind() == jobfmt.JobOwnerMigration {
			if !checkedAdmin {
				lp, _, verr := az.verify(principal, func() (catalog.AuthSnapshot, error) {
					return az.liveSnapshot(ctx)
				})
				if verr != nil {
					return verr
				}
				if !slices.Contains(lp.ExpandedRoles(), authz.RoleAdmin()) {
					return dberr.NewMsg(reasons.PermissionDenied, dberr.Sprintf("killing migration job %s via %s CASCADE requires the admin role", dberr.IdentOf(jid), dberr.IdentOf(stmtKind)))
				}
				checkedAdmin = true
			}
			*stepPrivs = append(*stepPrivs, idempotency.AdminPrivilege())
		}
		if dmlSpec, isDML := rec.Spec.(jobfmt.DMLJobSpec); isDML {
			if _, cross := dmlSpec.Scope.(jobfmt.DMLCrossTenant); cross {
				if !b.dryRun {
					stopped, alreadyStopped := lookupStoppedCrossJob(b.stoppedCrossJobs, jid)
					stillStopped := alreadyStopped &&
						(rec.State() == jobfmt.JobStatePaused || rec.State() == jobfmt.JobStateFailed) &&
						rec.StopSeq == stopped.stopSeq
					if !stillStopped {
						if !slices.Contains(b.pendingStopCrossJobs, jid) {
							b.pendingStopCrossJobs = append(b.pendingStopCrossJobs, jid)
						}
					} else if stopped.processed > rec.ProcessedRows {
						rec.ProcessedRows = stopped.processed
					}
				}
				slotTables, serr := dmlSpec.SlotTableIDs()
				if serr != nil {
					return dberr.Internal(serr)
				}
				if derr := clearCrossTenantDMLReservationsForJob(tx, slotTables, jid); derr != nil {
					return derr
				}
				payloadKey, perr := keyspace.JobPayloadKey(keyspace.NoTenant(), jid)
				if perr != nil {
					return dberr.Internal(perr)
				}
				if derr := tx.Delete(payloadKey); derr != nil {
					return derr
				}
			}
		}
		if rec.StopSeq < math.MaxUint64 {
			rec.StopSeq++
		}
		rec.Status = jobfmt.StatusKilled{FinishedAt: ids.EpochMicros(math.MaxInt64)}
		encoded, err := jobfmt.EncodeJobRecord(rec)
		if err != nil {
			return dberr.Internal(err)
		}
		if err := tx.Put(keyspace.JobKey(jid), encoded); err != nil {
			return err
		}
		b.killedJobs = append(b.killedJobs, killedJobEntry{id: jid, kind: rec.Spec.Kind(), rec: rec})
	}
	return nil
}

func stampKilledJobs(next send, killed []killedJobEntry) send {
	for _, k := range killed {
		rec := k.rec
		next = stampJobSend(next, keyspace.JobKey(k.id), func(at ids.EpochMicros) (jobfmt.JobRecord, error) {
			r := rec
			r.Status = jobfmt.StatusKilled{FinishedAt: at}
			return r, nil
		})
	}
	return next
}

type jobEvent interface {
	emit(ctx context.Context, logger *logging.Logger)
}

type jobStateChangedEvent struct {
	id    ids.JobID
	kind  jobfmt.JobKind
	state jobfmt.JobState
}

func (e jobStateChangedEvent) emit(ctx context.Context, logger *logging.Logger) {
	emitJobStateChanged(ctx, logger, e.id, e.kind, e.state)
}

type jobFailedEvent struct {
	id   ids.JobID
	kind jobfmt.JobKind
}

func (e jobFailedEvent) emit(ctx context.Context, logger *logging.Logger) {
	emitJobFailed(ctx, logger, e.id, e.kind)
}

func emitJobEvents(ctx context.Context, logger *logging.Logger, evs []jobEvent) {
	if logger == nil {
		return
	}
	for _, ev := range evs {
		ev.emit(ctx, logger)
	}
}

func killedJobEvents(killed []killedJobEntry) []jobEvent {
	if len(killed) == 0 {
		return nil
	}
	evs := make([]jobEvent, len(killed))
	for i, k := range killed {
		evs[i] = jobStateChangedEvent{id: k.id, kind: k.kind, state: jobfmt.JobStateKilled}
	}
	return evs
}

func batchHasDropCascade(parsed []*syntax.Parsed) bool {
	for _, ps := range parsed {
		if ps == nil {
			continue
		}
		switch s := ps.Statement.(type) {
		case *syntax.DropTable:
			if s.Cascade {
				return true
			}
		case *syntax.DropSchema:
			if s.Cascade {
				return true
			}
		}
	}
	return false
}

func finishKilledJobs(ctx context.Context, p *Processor, killed []killedJobEntry, commitLSN logentry.LSN) error {
	var errs []error
	for _, k := range killed {
		if err := p.router.AwaitJobStopBarrier(ctx, StopOneJob{JobID: k.id, StopSeq: math.MaxUint64}, commitLSN); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
