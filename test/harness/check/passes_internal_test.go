package check

import (
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/test/harness/check/idempotency"
	"github.com/osmiadb/osmia/test/harness/check/probecheck"
	"github.com/osmiadb/osmia/test/harness/check/txmodel"
)

// The first pass finishes the attribution of the commits to the operations
// before the second pass runs: the commits of each send and the operation
// of each commit come from the markers alone, with no state of the model
// of the checks.
func TestTheFirstPassAttributesEachCommitBeforeTheState(t *testing.T) {
	ops, commits, shardOf := loadScript(t, "shared_linearize_meta_ddl")
	c, err := TransactionsOnShards(ops, commits, shardOf)
	if err != nil {
		t.Fatal(err)
	}
	fresh := &TxChecker{
		ops:        ops,
		model:      txmodel.NewModel(sqlmodel.DefaultTenantLayout()),
		probes:     probecheck.NewChecker(len(ops)),
		idem:       idempotency.NewTracker(len(ops)),
		shardOf:    shardOf,
		multiShard: true,
	}
	if err := fresh.probes.ReadRequests(fresh.ops, fresh.idem.Index(), &fresh.findings, staticRefusalAll(fresh.probes.Statements)); err != nil {
		t.Fatal(err)
	}
	if err := idempotency.GroupKeys(fresh.ops, fresh.probes.Statements(), fresh.idem.Index()); err != nil {
		t.Fatal(err)
	}
	if err := idempotency.CountRecordCommits(fresh.ops, fresh.idem.Index(), commits); err != nil {
		t.Fatal(err)
	}
	decoded, err := fresh.attribute(commits)
	if err != nil {
		t.Fatal(err)
	}
	if tables := slices.Collect(fresh.model.AllTableIDs()); len(decoded) != len(commits) || len(tables) != 0 {
		t.Fatalf("the first pass decoded %d of %d commits and built %d tables of the model of the second pass, want all and none", len(decoded), len(commits), len(tables))
	}
	for _, lsn := range c.idem.LSNs() {
		if i, ok := c.CommitOp(lsn); ok {
			if got, _ := fresh.CommitOp(lsn); got != i {
				t.Errorf("the first pass gives the commit at LSN %d to operation %d, and the checks to %d", lsn, got, i)
			}
		}
	}
	for i := range c.ops {
		lsns := c.Committed(i)
		if len(fresh.Committed(i)) != len(lsns) {
			t.Errorf("the first pass gives operation %d the commits %v, and the checks %v", i, fresh.Committed(i), lsns)
		}
	}
}
