package checkcore_test

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

// A purge operation with no answer never completed, so a read that ended
// before it is not a read after the purge.
func TestReadBeforeAnUnansweredPurge(t *testing.T) {
	tn := keyspace.ForTenant(1, "a")
	ops := []history.Op{{ID: 0, Invoked: 0, Ended: 1}, {ID: 1, Invoked: 2, Ended: -1}}
	never := func(opt.Val[logentry.LSN]) bool { return false }
	for name, wal := range map[string]map[checkcore.ShardTenant][]logentry.LSN{
		"no WAL purge":        {},
		"committed WAL purge": {{Shard: "s", Tenant: tn}: {5}},
	} {
		t.Run(name, func(t *testing.T) {
			w := checkcore.ResolvePurgeWindows(ops, nil, []checkcore.PurgeRef{{Tenant: tn, ShardID: "s", PurgeOp: opt.Some(1)}}, wal)
			if checkcore.ReadAfterPurge(ops[0], w[tn], never) {
				t.Fatalf("the read counts as after the purge: %+v", w[tn])
			}
		})
	}
}

// Each of two purges of one tenant takes the LSN of its own commit.
func TestEachPurgeOperationTakesItsOwnLSN(t *testing.T) {
	tn := keyspace.ForTenant(1, "a")
	ops := []history.Op{{ID: 0, Invoked: 0, Ended: 1}, {ID: 1, Invoked: 2, Ended: 3}, {ID: 2, Invoked: 4, Ended: 5}, {ID: 3, Invoked: 6, Ended: 7}}
	commitOps := map[checkcore.CommitRef]int{{Shard: "s", LSN: 5}: 0, {Shard: "s", LSN: 7}: 1, {Shard: "s", LSN: 20}: 3}
	refs := []checkcore.PurgeRef{{Tenant: tn, ShardID: "s", PurgeOp: opt.Some(0)}, {Tenant: tn, ShardID: "s", PurgeOp: opt.Some(3)}}
	w := checkcore.ResolvePurgeWindows(ops, commitOps, refs, map[checkcore.ShardTenant][]logentry.LSN{{Shard: "s", Tenant: tn}: {5, 20}})
	after := checkcore.ReadAfterPurge(ops[2], w[tn], func(latest opt.Val[logentry.LSN]) bool {
		lsn, ok := latest.Get()
		return ok && checkcore.HasLSNAfter([]logentry.LSN{7}, lsn)
	})
	if after {
		t.Fatalf("the read between the reuse and the second purge counts as after a purge: %+v", w[tn])
	}
}
