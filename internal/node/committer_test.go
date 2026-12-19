package node

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

// A shardCommitter runs its hook on each try, and starts the next try after
// an abort while aborted returns no error. The error of aborted ends the
// commit. A Committed answer runs committed, whose error ends the commit,
// and a build that ends the commit commits nothing.
func TestAShardCommitterFollowsItsPolicy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewVirtual(clock.Real{})
		n := leadNode(t, Options{InMemory: true, Clock: struct{ clock.Clock }{clk}})
		sh := n.global
		request := func() commitrequest.Request {
			return commitrequest.Request{Snapshot: sh.log.CommittedLSN(), BaseCatalogVersion: ids.CatalogVersion(sh.catalogVersion())}
		}
		var builds, hooks, aborts int
		stop := errors.New("the policy ends the commit")
		aborting := shardCommitter{
			sh: sh,
			build: func(context.Context) (commitrequest.Request, bool, error) {
				builds++
				return request(), true, nil
			},
			aborted: func(ans commitrequest.Answer) error {
				aborts++
				if aborts == 3 {
					return stop
				}
				return nil
			},
			buildAgain: waitCatalog(sh),
			committed: func(context.Context, commitrequest.Answer) error {
				t.Error("a request that reads every key from the snapshot 0 committed")
				return nil
			},
			unknown: unknownErr,
			beforeCommit: opt.Some(func(req *commitrequest.Request) {
				hooks++
				req.Snapshot, req.Reads = 0, []commitrequest.Range{{Lower: []byte{0}, Upper: []byte{0xff}}}
			}),
		}
		if _, err := aborting.commit(t.Context()); !errors.Is(err, stop) {
			t.Fatalf("the commit of a request that aborts = %v, want the error of aborted", err)
		}
		if builds != 3 || hooks != 3 || aborts != 3 {
			t.Errorf("the commit built %d requests, ran the hook %d times, and got %d aborts, want 3 of each", builds, hooks, aborts)
		}

		var committed int
		failed := errors.New("the wait after the commit failed")
		c := shardCommitter{
			sh:         sh,
			build:      func(context.Context) (commitrequest.Request, bool, error) { return request(), true, nil },
			aborted:    func(commitrequest.Answer) error { return errors.New("a request that reads nothing aborted") },
			buildAgain: waitCatalog(sh),
			committed: func(_ context.Context, ans commitrequest.Answer) error {
				committed++
				return failed
			},
			unknown: unknownErr,
		}
		if _, err := c.commit(t.Context()); !errors.Is(err, failed) || committed != 1 {
			t.Errorf("the commit = %v after %d runs of committed, want the error of committed after one", err, committed)
		}
		c.committed = committedOnly
		if ans, err := c.commit(t.Context()); err != nil || ans.Kind != commitrequest.Committed {
			t.Errorf("the commit of a request that reads nothing = %+v, %v, want Committed", ans, err)
		}
		c.build = func(context.Context) (commitrequest.Request, bool, error) { return commitrequest.Request{}, false, nil }
		if ans, err := c.commit(t.Context()); err != nil || ans.Kind != 0 {
			t.Errorf("the commit that build ends = %+v, %v, want the zero Answer", ans, err)
		}
	})
}
