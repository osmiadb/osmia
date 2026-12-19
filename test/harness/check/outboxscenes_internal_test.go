package check

import (
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// The scope of a DROP OUTBOX is its direction, its party, as a tenant of
// the tenant types of the loads or as no tenant for GLOBAL, and the name of
// its target with ON. A tenant that is not a constant text gives no scope.
func TestTheScopeOfADropOutboxComesFromItsStatement(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want dropScope
		ok   bool
	}{
		{"DROP OUTBOX FROM TENANT h_tenant 'a' ON ev_keep", dropScope{tenant: sqlmodel.TenantKeyspace("a"), on: "ev_keep"}, true},
		{"DROP OUTBOX TO TENANT h_org 'o'", dropScope{to: true, tenant: sqlmodel.TenantKeyspace("h_org" + sqlmodel.TenantRefSep + "o")}, true},
		{"DROP OUTBOX FROM GLOBAL ON ev_keep", dropScope{tenant: keyspace.NoTenant(), on: "ev_keep"}, true},
		{"DROP OUTBOX TO GLOBAL", dropScope{to: true, tenant: keyspace.NoTenant()}, true},
		{"DROP OUTBOX FROM TENANT h_tenant $p1", dropScope{}, false},
		{"PAUSE OUTBOX", dropScope{}, false},
	} {
		got, ok := parseDropOutbox(tc.sql)
		if ok != tc.ok || got != tc.want {
			t.Errorf("parseDropOutbox(%q) = %+v, %t, want %+v, %t", tc.sql, got, ok, tc.want, tc.ok)
		}
	}
}

// dropHistory is a history of the outbox with a DROP OUTBOX FROM GLOBAL ON
// the target ev_t of two events that wait, between the commits of two
// batches: the drop discards the two events while it runs.
func dropHistory(t *testing.T, count uint64) *TxChecker {
	t.Helper()
	h := newObHistory(t, "")
	g := outboxkey.OutboxGroup{Src: obG, Dst: obB, Target: 77}
	evs := h.emit(string(shardmap.GlobalID), g, 2)
	before := h.at
	h.discard(string(shardmap.GlobalID), evs...)
	after := h.at + 1
	c := &TxChecker{
		ops:        []history.Op{{Invoked: 0, Ended: 1}, {Invoked: 4, Ended: 5}},
		committed:  map[int][]logentry.LSN{0: {1000}, 1: {1001}},
		leaderTime: map[logentry.LSN]time.Time{1000: time.UnixMicro(before), 1001: time.UnixMicro(after)},
		consumes: []history.ConsumeRecord{{At: 3, Kind: history.ConsumeControl, Control: &history.ControlRecord{
			Action: ActionDropOutbox, Kind: workload.KindOutbox, SQL: "DROP OUTBOX FROM GLOBAL ON ev_t", Invoked: 2, Outcome: history.OK, Count: count, Changed: count > 0,
		}}},
		streams: newStreamChecker(), outbox: h.c,
	}
	c.streams.names[77] = "ev_t"
	return c
}

// A DROP OUTBOX holds the commit times from the last commit of a request
// that ended before it up to the first commit of a request that started
// after its answer, and its count is the number of the events of its scope
// that the senders removed in that window. A count that differs breaks
// EV-11.
func TestTheChecksOfTheOutboxCountTheEventsOfADropOutbox(t *testing.T) {
	c := dropHistory(t, 2)
	drops := c.outboxDrops()
	if len(drops) != 1 || drops[0].target != 77 || drops[0].tenant != keyspace.NoTenant() || drops[0].to {
		t.Fatalf("outboxDrops() = %+v, want one drop FROM GLOBAL of the target 77", drops)
	}
	if lsn := c.leaderTime[1000].UnixMicro(); drops[0].start != lsn || drops[0].end != c.leaderTime[1001].UnixMicro() {
		t.Errorf("the drop holds the times from %d to %d, want from %d to %d", drops[0].start, drops[0].end, lsn, c.leaderTime[1001].UnixMicro())
	}
	c.checkDropCounts()
	if len(c.Violations()) != 0 {
		t.Fatalf("the checks reported %v for the count of the events that the drop discarded, want none", c.Violations())
	}
	c = dropHistory(t, 1)
	c.checkDropCounts()
	if len(c.Violations()) != 1 || c.Violations()[0].Invariant != "EV-11" || !strings.Contains(c.Violations()[0].Message, "discarded 1 events") {
		t.Errorf("the checks reported %v for a count of 1 of a drop of 2 events, want one violation of EV-11", c.Violations())
	}
}

// A DROP OUTBOX whose outcome is unknown holds the times from its start on,
// as the request can still run.
func TestADropOutboxWithAnUnknownOutcomeHasNoEnd(t *testing.T) {
	c := dropHistory(t, 2)
	c.consumes[0].Control.Outcome = history.Unknown
	if drops := c.outboxDrops(); len(drops) != 1 || drops[0].end != 0 {
		t.Errorf("outboxDrops() = %+v, want one drop with no end", drops)
	}
}

// The rows that ON ROW ERROR SKIP skips in an EMIT ASYNC INTO count as their
// own scene, apart from those of an EMIT, and the transaction that skips
// rows of an INSERT, an EMIT, and an INSERT INTO dead_letters() is the
// scene of the three in one transaction also with an EMIT ASYNC INTO.
func TestTheSkipsOfAnEmitAsyncAreTheirOwnScene(t *testing.T) {
	skipped := history.StepResult{RowErrors: []history.RowError{{RowIndex: 1}}, ReturnedRowIndices: []uint32{0}}
	op := func(sqls ...string) history.Op {
		req := &history.Request{Body: history.ExecuteTxRequest{}}
		res := &history.Response{}
		for _, sql := range sqls {
			*req = replaceSteps(*req, append(req.Steps(), history.Step{SQL: sql}))
			res.Results = append(res.Results, skipped)
		}
		return history.Op{Request: req, Response: res, Outcome: history.OK}
	}
	async := "EMIT ASYNC INTO ev_org (g, type, payload) VALUES ('o', 't', X'00') ON ROW ERROR SKIP RETURNING _event_id"
	s := CountSkipScenes([]history.Op{op(async)})
	if s[SceneSkipAsyncEventRows] != 1 || s[SceneSkipEventRows] != 0 {
		t.Errorf("the scenes of an EMIT ASYNC INTO that skipped a row are %v, want %s and not %s", s, SceneSkipAsyncEventRows, SceneSkipEventRows)
	}
	s = CountSkipScenes([]history.Op{op(
		"INSERT INTO t (k) VALUES (1) ON ROW ERROR SKIP RETURNING k",
		"EMIT INTO ev_keep (type, payload) VALUES ('t', X'00') ON ROW ERROR SKIP RETURNING _event_id",
		"INSERT INTO dead_letters(ev_q) (type, payload) VALUES ('t', X'00') ON ROW ERROR SKIP RETURNING type",
		async,
	)})
	if s[SceneSkipCombined] != 1 {
		t.Errorf("the scenes of a transaction that skipped rows of the four kinds are %v, want %s", s, SceneSkipCombined)
	}
}

// A refusal of a PURGE TENANT fails with TENANT_NOT_DRAINED and the
// pendingCategory of the events that the tenant has not finished first. The
// refusal with another category breaks its invariant.
func TestARefusedPurgeNamesTheCategoryOfItsEvents(t *testing.T) {
	for _, got := range []string{"outbox", "pending"} {
		c := &TxChecker{consumers: newConsumerChecker()}
		rec := history.ConsumeRecord{Kind: workload.ConsumeRefusal, Probe: &history.ProbeRecord{
			Step: workload.RefusalPurgeOutbox, Want: reasons.TenantNotDrained.Reason(), WantCategory: "outbox",
			Outcome: history.Fail, Reason: reasons.TenantNotDrained.Reason(), Category: got,
		}}
		c.checkRefusal(rec)
		switch {
		case got == "outbox" && (len(c.Violations()) != 0 || c.consumers.scenes[workload.RefusalPurgeOutbox] != 1):
			t.Errorf("a refusal with its category gave the violations %v and the scenes %v, want none and the scene", c.Violations(), c.consumers.scenes)
		case got != "outbox" && (len(c.Violations()) != 1 || c.Violations()[0].Invariant != "TN-2"):
			t.Errorf("a refusal with the category %q gave the violations %v, want one of TN-2", got, c.Violations())
		}
	}
}

// A Transaction that its client ended with RollbackTx is the scene of a
// rolled back EMIT ASYNC INTO only when it has an EMIT ASYNC INTO: a
// rolled back PURGE TENANT alone is not.
func TestARolledBackPurgeAloneIsNoRolledBackEmitAsync(t *testing.T) {
	c := &TxChecker{}
	for _, sql := range []string{"EMIT ASYNC INTO ev_org (g, type, payload) VALUES ('o', 't', X'00')", "PURGE TENANT"} {
		p, err := syntax.Parse(sql)
		if err != nil {
			t.Fatal(err)
		}
		op := txOpOf(0, 0, 0, 1, history.Fail, "", sql)
		op.Request.Body = history.TransactionRequest{Steps: op.Request.Steps()}
		op.Finish = history.FinishRollback
		c.ops = append(c.ops, op)
		c.statements = append(c.statements, []syntax.Statement{p.Statement})
	}
	s := Scenes{}
	c.countOutboxRequests(s)
	if s[SceneOutboxRolledBack] != 1 {
		t.Errorf("a rolled back EMIT ASYNC INTO and a rolled back PURGE TENANT count %d scenes %s, want 1", s[SceneOutboxRolledBack], SceneOutboxRolledBack)
	}
}
