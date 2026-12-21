package check

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check/idempotency"
	"github.com/osmiadb/osmia/test/harness/check/probecheck"
	"github.com/osmiadb/osmia/test/harness/check/txmodel"
	"github.com/osmiadb/osmia/test/harness/history"
)

// The floor of the reads of the SHARED tables of a commit starts at the send
// that made the commit, which the first pass (attribute) finds from the
// history and the commits before the second pass (apply) reads it: the send
// that the match of the sends of the key to its commits gives the commit,
// the earliest of the sends that it leaves for the commit, and the earliest
// send of the marker only for a key without such a match.
func TestCommitterStartTakesTheSendThatTheFirstPassGaveTheCommit(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	ops := []history.Op{
		{Invoked: 0, Ended: 5, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("k")}}},
		{Invoked: 10, Ended: 15, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("k")}}},
		{Invoked: 20, Ended: 25, Outcome: history.Unknown, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("k")}}},
	}
	c := makeSyntheticChecker(ops,
		map[int][]logentry.LSN{0: {3, 7, 9}, 1: {3, 7, 9}, 2: {3, 7, 9}},
		map[logentry.LSN]int{3: 0, 7: 0, 9: 0},
		[]logentry.LSN{3, 7, 9},
		map[logentry.LSN]time.Time{3: base, 7: base, 9: base},
		nil,
	)
	c.idem.Index().Marker[0], c.idem.Index().Marker[1], c.idem.Index().Marker[2] = 1, 1, 1
	if err := idempotency.GroupKeys(c.ops, c.probes.Statements(), c.idem.Index()); err != nil {
		t.Fatal(err)
	}
	for k := range c.idem.Index().Groups {
		c.idem.Index().Groups[k].RecordCommits = 3
	}
	if got := c.idem.CommitterStart(c.ops, c.probes.Statements(), 7, 0); got != 0 {
		t.Fatalf("committerStart before the attribution = %d, want the earliest send 0", got)
	}
	c.idem.SetCommitOp(7, 1)
	c.idem.SetMultiAssigned(7)
	c.idem.SetSendsOf(9, []int{2, 1})
	if got := c.idem.CommitterStart(c.ops, c.probes.Statements(), 7, 0); got != 10 {
		t.Errorf("committerStart of the commit that the first pass gave send 1 = %d, want its start 10", got)
	}
	if got := c.idem.CommitterStart(c.ops, c.probes.Statements(), 9, 0); got != 10 {
		t.Errorf("committerStart of the commit that the first pass left to sends 1 and 2 = %d, want the start 10 of the earlier", got)
	}
	if got := c.idem.CommitterStart(c.ops, c.probes.Statements(), 3, 0); got != 0 {
		t.Errorf("committerStart of a commit without an attribution = %d, want the earliest send 0", got)
	}
}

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
		model:      txmodel.NewModel(),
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
	if len(decoded) != len(commits) || fresh.model.TableCount() != 0 {
		t.Fatalf("the first pass decoded %d of %d commits and built %d tables of the model of the second pass, want all and none", len(decoded), len(commits), fresh.model.TableCount())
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
