//go:build osmiatest

package node

import (
	"errors"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// reopenedNode opens a node on a file system in memory, creates a table on
// it, and closes it. Then it opens the node again with o, and leads, so that
// the term of each shard starts after the entries of the first node.
func reopenedNode(t *testing.T, o Options) *Node {
	t.Helper()
	fs := vfs.NewMem()
	h, _, _ := testHalter()
	first, err := Open(withExecutor(t, Options{FS: fs, Dir: "data", Clock: o.Clock, Stop: h.Stop}))
	if err != nil {
		t.Fatal(err)
	}
	lead, err := first.Lead(t.Context())
	if err == nil {
		err = runSQL(t, lead, "CREATE TABLE before_term (id INT64, PRIMARY KEY (id))")
	}
	if err := errors.Join(err, first.Close(t.Context(), true)); err != nil {
		t.Fatal(err)
	}
	o.FS, o.Dir = fs, "data"
	return leadNode(t, o)
}

// A request of a Consumer reads nothing, so it commits at a snapshot before
// the term of its leader. A request that aborts did not run: the commit
// fails with LEADER_UNAVAILABLE, and the request can be sent again.
func TestARequestOfAConsumerCommitsAtASnapshotBeforeTheTerm(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, hooked := hookedClock()
		ex := background.New(background.Options{Clock: hooked, Stepped: true})
		t.Cleanup(func() {
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
		})
		n := reopenedNode(t, Options{Clock: hooked, Executor: ex})
		stream, id := deliveryConsumer(t, n, consumerDef().AckWait, consumerDef().MaxDeliver, 2)
		var reads []commitrequest.Range
		hook := func(_ *shardUnit, req *commitrequest.Request) { req.Snapshot, req.Reads = 0, reads }
		n.hooks.beforeConsumerCommit.Store(&hook)
		t.Cleanup(func() { n.hooks.beforeConsumerCommit.Store(nil) })
		deliverOne(t, n, stream, id)
		reads = []commitrequest.Range{{Lower: []byte{0}, Upper: []byte{0xff}}}
		_, err := n.consumerCommit(t.Context(), n.global, commitrequest.ConsumerDeliver{Stream: stream, Consumer: ids.ObjectID(id), Max: 1})
		if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.LeaderUnavailable {
			t.Fatalf("a request of a consumer that aborts = %v, want LEADER_UNAVAILABLE", err)
		}
	})
}
