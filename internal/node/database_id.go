package node

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/opt"
)

// DatabaseID returns the immutable identity of this database instance once
// Lead has loaded or initialized it on Meta.
func (n *Node) DatabaseID() opt.Val[ids.DatabaseID] {
	n.clockMu.Lock()
	defer n.clockMu.Unlock()
	return n.dbID
}

func initOrLoadDatabaseID(ctx context.Context, n *Node) (ids.DatabaseID, error) {
	view, err := n.meta.machine.Views().View()
	if err != nil {
		return ids.DatabaseID{}, err
	}
	key := keyspace.DatabaseIdKey()
	val, found, gerr := view.Get(key)
	catVer := view.CatalogVersion()
	lsn := view.LSN()
	gerr = errors.Join(gerr, view.Close())
	if gerr != nil {
		return ids.DatabaseID{}, gerr
	}
	if found {
		id, err := ids.DatabaseIDFromBytes(val)
		if err != nil {
			return ids.DatabaseID{}, diskerr.Corrupted(fmt.Errorf("decode database ID from meta: %w", err))
		}
		return id, nil
	}
	id, err := ids.NewDatabaseID(rand.Reader)
	if err != nil {
		return ids.DatabaseID{}, fmt.Errorf("create initial database ID: %w", err)
	}
	raw := id.Bytes()
	unexpected := func(ans commitrequest.Answer) error {
		if ans.Err != nil {
			return ans.Err
		}
		return fmt.Errorf("persist initial database ID got answer %d", ans.Kind)
	}
	if _, err := (shardcommit.Committer{
		Leading: func() (shardcommit.Leader, error) { return n.meta.leading() },
		Build: func(context.Context) (commitrequest.Request, error) {
			return commitrequest.Request{
				Snapshot:           lsn,
				Reads:              []commitrequest.Range{commitrequest.Point(key)},
				Writes:             []commitrequest.Range{commitrequest.Point(key)},
				Mutations:          []logentry.Mutation{logentry.TablePut{Key: key, Value: raw[:]}},
				BaseCatalogVersion: ids.CatalogVersion(catVer),
				DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
			}, nil
		},
		Committed: func(ctx context.Context, ans commitrequest.Answer) error {
			select {
			case <-n.meta.machine.Views().Wait(ans.LSN):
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
		OnAborted:    unexpected,
		OnBuildAgain: func(_ context.Context, ans commitrequest.Answer) error { return unexpected(ans) },
	}); err != nil {
		return ids.DatabaseID{}, err
	}
	return id, nil
}
