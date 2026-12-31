package queryprocessor

import (
	"context"
	"errors"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/diskfull"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/idempotency"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// setBackgroundPaused runs PAUSE BACKGROUND (when pause is true) or RESUME
// BACKGROUND (when pause is false) on p, the processor of the Meta Shard,
// retrying on conflict, and then catches every Data Shard up with the catalog
// version that holds the state.
func setBackgroundPaused(p *Processor, ctx context.Context, pause bool, class bind.DiskFullClass, cap auth.ControlCap, parsed *syntax.Parsed) (ControlResult, error) {
	if err := p.catchUpCatalog(ctx, shardmap.MetaID); err != nil {
		return ControlResult{}, err
	}
	var seen logentry.LSN
	for {
		res, ver, err := setBackgroundPausedOnce(p, ctx, pause, class, seen, cap, parsed)
		if c, ok := errors.AsType[conflictError](err); ok && ctx.Err() == nil {
			seen = max(seen, c.last)
			continue
		}
		if err != nil {
			return ControlResult{}, err
		}
		if err := p.router.CatchUpCatalog(ctx, ver, p.allDataShards()...); err != nil {
			return ControlResult{}, err
		}
		return res, nil
	}
}

// setBackgroundPausedOnce runs PAUSE BACKGROUND or RESUME BACKGROUND once on a
// snapshot at or after seen. It reads control_state under OCC so concurrent
// changes to outbox or background controls conflict cleanly, and leaves
// unrelated fields unchanged.
func setBackgroundPausedOnce(p *Processor, ctx context.Context, pause bool, class bind.DiskFullClass, seen logentry.LSN, cap auth.ControlCap, parsed *syntax.Parsed) (ControlResult, logentry.LSN, error) {
	s, err := p.sharedRefs.TenantSnapshot(ctx, tenant.Key{}, seen)
	if err != nil {
		return ControlResult{}, 0, err
	}
	snapCatalog := s.Catalog().Version()
	tx := p.newTxWithShared(s, nil, newRequest(ctx, tenant.Key{}))
	if _, err := p.auth.controlAdmin(func() (catalog.AuthSnapshot, error) { return s.Catalog().Auth(s.Scan) }, cap, "BACKGROUND pause and resume require the admin role"); err != nil {
		return ControlResult{}, 0, abort(tx, err)
	}
	state, err := catalog.Get(func(key []byte) ([]byte, bool, error) { return tx.Get(nil, key) }).ControlState()
	if err != nil {
		return ControlResult{}, 0, abort(tx, err)
	}
	if diskfull.IsFull(p.diskFull) && class == bind.DiskFullRejectClient {
		return ControlResult{}, 0, abort(tx, diskfull.Err(dberr.Sprintf("%s BACKGROUND is rejected while disk space is below disk_write_stop_bytes; free disk space before retrying", controlPauseWord(pause))))
	}
	if state.BackgroundPaused == pause {
		return ControlResult{}, snapCatalog, tx.Close()
	}
	if !pause && state.BackgroundPaused {
		// Ensure every Data Shard has applied the pause catalog version (and
		// its pause liquidation) before clearing BackgroundPausedAtMicros.
		if err := p.router.CatchUpCatalog(ctx, snapCatalog, p.allDataShards()...); err != nil {
			return ControlResult{}, 0, abort(tx, err)
		}
	}
	provisional := state
	if pause {
		// EncodeControlState requires BackgroundPausedAtMicros whenever
		// BackgroundPaused is true; stampControlSend overwrites this put with
		// the commit time inside req.Finalize.
		provisional.BackgroundPaused = true
		provisional.BackgroundPausedAtMicros = opt.Some(ids.EpochMicros(0))
	} else {
		provisional.BackgroundPaused = false
		provisional.BackgroundPausedAtMicros = opt.None[ids.EpochMicros]()
		provisional.ScheduleResumeMicros = opt.Some(ids.EpochMicros(0))
	}
	value, err := catalog.EncodeControlState(provisional)
	if err != nil {
		return ControlResult{}, 0, abort(tx, err)
	}
	if err := tx.Put(keyspace.ControlStateKey(), value); err != nil {
		return ControlResult{}, 0, abort(tx, err)
	}
	audits, err := buildBatchAudit(p, []*syntax.Parsed{parsed}, tenant.Key{})
	if err != nil {
		return ControlResult{}, 0, abort(tx, err)
	}
	ca := &commitAuth{
		principal:  cap.Principal(),
		isCatalog:  true,
		privileges: []idempotency.PrivilegeEntry{idempotency.AdminPrivilege()},
		audits:     audits,
	}
	cr, err := p.commitCatalog(ctx, tx, stampControlSend(p.adj.Commit, state, pause), controlDiskFullPolicy(class), ca, commitEffects{})
	if err != nil {
		return ControlResult{}, 0, err
	}
	return ControlResult{Changed: true}, cr.catalogVersion, nil
}

// stampControlSend wraps next so req.Finalize appends a second put of
// control_state stamped with the commit time of the entry.
func stampControlSend(next send, base catalog.ControlState, pause bool) send {
	return func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
		prev := req.Finalize
		req.Finalize = func(f commitrequest.Finalized) ([]logentry.Mutation, error) {
			var more []logentry.Mutation
			if prev != nil {
				var err error
				if more, err = prev(f); err != nil {
					return nil, err
				}
			}
			stamped := base
			at := ids.EpochMicrosOf(f.CommitTime)
			if pause {
				stamped.BackgroundPaused = true
				stamped.BackgroundPausedAtMicros = opt.Some(at)
			} else {
				stamped.BackgroundPaused = false
				stamped.BackgroundPausedAtMicros = opt.None[ids.EpochMicros]()
				stamped.ScheduleResumeMicros = opt.Some(at)
			}
			value, err := catalog.EncodeControlState(stamped)
			if err != nil {
				return nil, err
			}
			return append(more, logentry.TablePut{Key: keyspace.ControlStateKey(), Value: value}), nil
		}
		return next(ctx, req)
	}
}
