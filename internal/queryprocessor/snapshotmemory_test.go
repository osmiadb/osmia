//go:build osmiatest

package queryprocessor

import (
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// TestASnapshotStaysInTheMemoryOfTheLeader runs a batch that only reads and
// a query, each from its snapshot. While the query holds its snapshot, and
// after both end, the State Machine has made no change and no sync of its
// disk, and the leader has appended no entry to the Journal. The entries
// of the Journal are what the other nodes get.
func TestASnapshotStaysInTheMemoryOfTheLeader(t *testing.T) {
	disk := vfs.NewRecording(vfs.NewMem())
	e := openLife(t, disk, clock.Real{})
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step(createT))
	batch(t, l, step("INSERT INTO t (id, name, ok) VALUES (1, 'a', NULL)"), step("INSERT INTO t (id, name, ok) VALUES (2, 'b', TRUE)"))
	want := [][]types.Value{
		row(i64(1), str("a"), types.Null()),
		row(i64(2), str("b"), types.BoolValue(true)),
	}
	ops, entries := len(disk.Ops()), len(e.log.entries)
	if ops == 0 || entries == 0 {
		t.Fatalf("the state machine made %d changes of the disk of the test, and the leader appended %d entries, want some of each: the test does not watch them", ops, entries)
	}
	unchanged := func(when string) {
		t.Helper()
		if got := disk.Ops()[ops:]; len(got) > 0 {
			t.Errorf("%s, the state machine made %d changes or syncs of its disk, want none: %v", when, len(got), got)
		}
		if got := len(e.log.entries) - entries; got > 0 {
			t.Errorf("%s, the leader appended %d entries to the log layer, want none", when, got)
		}
	}

	res := batch(t, l, step("SELECT * FROM t"))
	checkRows(t, "the SELECT of the batch", res[0], want)
	unchanged("after a batch that only reads")

	q := &queryRows{Result: exec.Result{Rows: [][]types.Value{}}}
	q.wait = func() { unchanged("while a query holds its snapshot") }
	if err := l.Query(t.Context(), tenant.Key{}, "SELECT * FROM t", nil, q); err != nil {
		t.Fatalf("Query: %v", err)
	}
	q.MatchedCount = opt.Some(uint64(len(q.Rows)))
	checkRows(t, "the query", q.Result, want)
	unchanged("after the query")
}
