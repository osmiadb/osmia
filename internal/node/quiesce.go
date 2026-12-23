package node

import (
	"context"
	"errors"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// ensureQuiesced persists background_paused = true on Meta when it is not
// already set, stamping background_paused_at_micros with the commit time while
// preserving outbox_paused and schedule_resume_micros.
func ensureQuiesced(ctx context.Context, n *Node) error {
	key := keyspace.ControlStateKey()
	for {
		view, err := n.meta.machine.Views().View()
		if err != nil {
			return err
		}
		state, serr := catalog.Get(view.Get).ControlState()
		catVer := view.CatalogVersion()
		lsn := view.LSN()
		cerr := view.Close()
		if err := errors.Join(serr, cerr); err != nil {
			return err
		}
		if state.BackgroundPaused {
			return nil
		}
		provisional := state
		provisional.BackgroundPaused = true
		provisional.BackgroundPausedAtMicros = opt.Some(ids.EpochMicros(0))
		provisionalVal, err := catalog.EncodeControlState(provisional)
		if err != nil {
			return err
		}
		req := commitrequest.Request{
			Snapshot:           lsn,
			Reads:              []commitrequest.Range{commitrequest.Point(key)},
			Writes:             []commitrequest.Range{commitrequest.Point(key)},
			Mutations:          []logentry.Mutation{logentry.TablePut{Key: key, Value: provisionalVal}},
			BaseCatalogVersion: ids.CatalogVersion(catVer),
			CatalogChange:      opt.Some(commitrequest.CatalogChange{}),
			DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
			Finalize: func(f commitrequest.Finalized) ([]logentry.Mutation, error) {
				stamped := state
				stamped.BackgroundPaused = true
				stamped.BackgroundPausedAtMicros = opt.Some(ids.EpochMicrosOf(f.CommitTime))
				value, err := catalog.EncodeControlState(stamped)
				if err != nil {
					return nil, err
				}
				return []logentry.Mutation{logentry.TablePut{Key: key, Value: value}}, nil
			},
		}
		var retry bool
		_, err = (shardcommit.Committer{
			Leading: func() (shardcommit.Leader, error) { return n.meta.leading() },
			Build:   func(context.Context) (commitrequest.Request, error) { return req, nil },
			Committed: func(ctx context.Context, ans commitrequest.Answer) error {
				select {
				case <-n.meta.run.waitPassed(ans.LSN):
					return nil
				case <-n.stopCh:
					return n.failureErr()
				case <-ctx.Done():
					return ctx.Err()
				}
			},
			Unknown:      shardcommit.UnknownErr,
			BeforeCommit: nil,
		}).CommitOnce(ctx, shardcommit.SingleShot{
			OnAborted: func(commitrequest.Answer) error {
				retry = true
				return nil
			},
			OnBuildAgain: func(ctx context.Context, _ commitrequest.Answer) error {
				retry = true
				return n.waitShardCatalogApplied(ctx, n.meta)
			},
		})
		if err != nil {
			return err
		}
		if !retry {
			return nil
		}
	}
}
