package outboxcheck

import (
	"iter"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

type fakeEventSchema struct {
	streams map[string]logentry.StreamID
	names   map[logentry.StreamID]string
}

func (f fakeEventSchema) EventsCatalog(*sqlmodel.Catalog, logentry.LSN) (*sqlmodel.Catalog, error) {
	return nil, nil
}
func (f fakeEventSchema) StreamTable(string) (catalog.Table, bool) { return catalog.Table{}, false }
func (f fakeEventSchema) StreamID(name string) (logentry.StreamID, bool) {
	id, ok := f.streams[name]
	return id, ok
}
func (f fakeEventSchema) StreamIDsOf(name string) iter.Seq[logentry.StreamID] {
	return func(yield func(logentry.StreamID) bool) {
		if f.names != nil {
			for id, n := range f.names {
				if n == name && !yield(id) {
					return
				}
			}
			return
		}
		if id, ok := f.streams[name]; ok {
			yield(id)
		}
	}
}
func (f fakeEventSchema) StreamName(id logentry.StreamID) (string, bool) {
	if f.names != nil {
		name, ok := f.names[id]
		return name, ok
	}
	for name, sid := range f.streams {
		if sid == id {
			return name, true
		}
	}
	return "", false
}
func (fakeEventSchema) QueueDef(catalog.ObjectID) (catalog.Queue, bool) {
	return catalog.Queue{}, false
}
func (fakeEventSchema) ConsumerDef(ids.ObjectID) (catalog.Consumer, bool) {
	return catalog.Consumer{}, false
}
func (fakeEventSchema) ScheduleDef(catalog.ObjectID) (catalog.Schedule, bool) {
	return catalog.Schedule{}, false
}
func (fakeEventSchema) EventDefAt(catalog.ObjectID, logentry.LSN) (sqlmodel.EventDef, bool) {
	return sqlmodel.EventDef{}, false
}

func TestTheScopeOfADropOutboxComesFromItsStatement(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want dropScope
		ok   bool
	}{
		{"DROP OUTBOX FROM TENANT h_tenant 'a' ON ev_keep", dropScope{tenant: sqlmodel.DefaultTenantLayout().Keyspace("a"), on: "ev_keep"}, true},
		{"DROP OUTBOX TO TENANT h_org 'o'", dropScope{to: true, tenant: sqlmodel.DefaultTenantLayout().Keyspace("h_org" + sqlmodel.TenantRefSep + "o")}, true},
		{"DROP OUTBOX FROM GLOBAL ON ev_keep", dropScope{tenant: keyspace.NoTenant(), on: "ev_keep"}, true},
		{"DROP OUTBOX TO GLOBAL", dropScope{to: true, tenant: keyspace.NoTenant()}, true},
		{"DROP OUTBOX FROM TENANT h_tenant $p1", dropScope{}, false},
		{"PAUSE OUTBOX", dropScope{}, false},
	} {
		got, ok := parseDropOutbox(sqlmodel.DefaultTenantLayout(), tc.sql)
		if ok != tc.ok || got != tc.want {
			t.Errorf("parseDropOutbox(%q) = %+v, %t, want %+v, %t", tc.sql, got, ok, tc.want, tc.ok)
		}
	}
}

func dropHistory(t *testing.T, count uint64) (*Checker, *checkcore.HistoryIndex, checkcore.EventSchemaView, []history.ConsumeRecord) {
	t.Helper()
	h := newObHistory(t, "")
	g := outboxkey.OutboxGroup{Src: obG, Dst: obB, Target: 77}
	evs := h.emit(string(shardmap.GlobalID), g, 2)
	before := h.at
	h.discard(string(shardmap.GlobalID), evs...)
	after := h.at + 1
	hi := &checkcore.HistoryIndex{
		Ops:        []history.Op{{Invoked: 0, Ended: 1}, {Invoked: 4, Ended: 5}},
		Committed:  map[int][]logentry.LSN{0: {1000}, 1: {1001}},
		LeaderTime: map[logentry.LSN]time.Time{1000: time.UnixMicro(before), 1001: time.UnixMicro(after)},
	}
	consumes := []history.ConsumeRecord{{At: 3, Kind: history.ConsumeControl, Control: &history.ControlRecord{
		Action: ActionDropOutbox, Kind: workload.KindOutbox, SQL: "DROP OUTBOX FROM GLOBAL ON ev_t", Invoked: 2, Outcome: history.OK, Count: count, Changed: count > 0,
	}}}
	schema := fakeEventSchema{streams: map[string]logentry.StreamID{"ev_t": 77}}
	return h.c, hi, schema, consumes
}

func TestTheChecksOfTheOutboxCountTheEventsOfADropOutbox(t *testing.T) {
	o, hi, schema, consumes := dropHistory(t, 2)
	drops := outboxDrops(hi, schema, consumes)
	if len(drops) != 1 || drops[0].target != 77 || drops[0].tenant != keyspace.NoTenant() || drops[0].to {
		t.Fatalf("outboxDrops() = %+v, want one drop FROM GLOBAL of the target 77", drops)
	}
	if lsn := hi.LeaderTime[1000].UnixMicro(); drops[0].start != lsn || drops[0].end != hi.LeaderTime[1001].UnixMicro() {
		t.Errorf("the drop holds the times from %d to %d, want from %d to %d", drops[0].start, drops[0].end, lsn, hi.LeaderTime[1001].UnixMicro())
	}
	var f checkcore.Findings
	o.drops = drops
	o.checkDropCounts(hi, schema, &f, consumes)
	if len(f.Violations()) != 0 {
		t.Fatalf("the checks reported %v for the count of the events that the drop discarded, want none", f.Violations())
	}
	o, hi, schema, consumes = dropHistory(t, 1)
	o.drops = outboxDrops(hi, schema, consumes)
	f = checkcore.Findings{}
	o.checkDropCounts(hi, schema, &f, consumes)
	if len(f.Violations()) != 1 || f.Violations()[0].Invariant != "EV-11" || !strings.Contains(f.Violations()[0].Message, "discarded 1 events") {
		t.Errorf("the checks reported %v for a count of 1 of a drop of 2 events, want one violation of EV-11", f.Violations())
	}
}

func TestADropOutboxWithAnUnknownOutcomeHasNoEnd(t *testing.T) {
	_, hi, schema, consumes := dropHistory(t, 2)
	consumes[0].Control.Outcome = history.Unknown
	if drops := outboxDrops(hi, schema, consumes); len(drops) != 1 || drops[0].end != 0 {
		t.Errorf("outboxDrops() = %+v, want one drop with no end", drops)
	}
}

func TestOutboxDropsIncludesHistoricalStreamIDsAfterDropAndRecreate(t *testing.T) {
	_, hi, _, consumes := dropHistory(t, 2)
	schema := fakeEventSchema{
		streams: map[string]logentry.StreamID{"ev_t": 88},
		names:   map[logentry.StreamID]string{77: "ev_t", 88: "ev_t", 99: "ev_other"},
	}
	drops := outboxDrops(hi, schema, consumes)
	var got []logentry.StreamID
	for _, d := range drops {
		got = append(got, d.target)
	}
	if !slices.Equal(got, []logentry.StreamID{77, 88}) {
		t.Fatalf("outboxDrops() targets = %v, want [77 88]", got)
	}
}

func TestARolledBackPurgeAloneIsNoRolledBackEmitAsync(t *testing.T) {
	o := NewChecker(nil, 0)
	hi := &checkcore.HistoryIndex{}
	for _, sql := range []string{"EMIT ASYNC INTO ev_org (g, type, payload) VALUES ('o', 't', X'00')", "PURGE TENANT"} {
		p, err := syntax.Parse(sql)
		if err != nil {
			t.Fatal(err)
		}
		op := history.Op{
			Outcome: history.Fail,
			Finish:  history.FinishRollback,
			Request: &history.Request{Body: history.TransactionRequest{Steps: []history.Step{{SQL: sql}}}},
		}
		hi.Ops = append(hi.Ops, op)
		hi.Statements = append(hi.Statements, []syntax.Statement{p.Statement})
	}
	s := checkcore.Scenes{}
	o.countOutboxRequests(hi, nil, s)
	if s[SceneOutboxRolledBack] != 1 {
		t.Errorf("a rolled back EMIT ASYNC INTO and a rolled back PURGE TENANT count %d scenes %s, want 1", s[SceneOutboxRolledBack], SceneOutboxRolledBack)
	}
}

func TestSceneOutboxInteractiveSettleGuards(t *testing.T) {
	const (
		emitAsync = "EMIT ASYNC INTO ev_org (g, type, payload) VALUES ('o', 't', X'00')"
		settleAck = "ACK ON c 'r'"
		purge     = "PURGE TENANT"
	)
	parseAll := func(t *testing.T, sqls ...string) ([]history.Step, []syntax.Statement) {
		t.Helper()
		steps := make([]history.Step, len(sqls))
		stmts := make([]syntax.Statement, len(sqls))
		for i, sql := range sqls {
			p, err := syntax.Parse(sql)
			if err != nil {
				t.Fatalf("parse %q: %v", sql, err)
			}
			steps[i] = history.Step{SQL: sql}
			stmts[i] = p.Statement
		}
		return steps, stmts
	}
	for _, tc := range []struct {
		name      string
		tx        bool
		finish    string
		committed bool
		sqls      []string
		want      uint64
	}{
		{"committed transaction with async emit and settle", true, history.FinishCommit, true, []string{emitAsync, settleAck}, 1},
		{"execute tx rejected", false, history.FinishCommit, true, []string{emitAsync, settleAck}, 0},
		{"missing settlement rejected", true, history.FinishCommit, true, []string{emitAsync}, 0},
		{"missing async emit rejected", true, history.FinishCommit, true, []string{purge, settleAck}, 0},
		{"uncommitted rejected", true, history.FinishCommit, false, []string{emitAsync, settleAck}, 0},
		{"rollback rejected", true, history.FinishRollback, true, []string{emitAsync, settleAck}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			steps, stmts := parseAll(t, tc.sqls...)
			var body history.RequestBody = history.ExecuteTxRequest{Steps: steps}
			if tc.tx {
				body = history.TransactionRequest{Steps: steps}
			}
			outcome := history.OK
			if tc.finish == history.FinishRollback {
				outcome = history.Fail
			}
			committed := map[int][]logentry.LSN{}
			if tc.committed {
				committed[0] = []logentry.LSN{1}
			}
			hi := &checkcore.HistoryIndex{
				Ops:        []history.Op{{Outcome: outcome, Finish: tc.finish, Request: &history.Request{Body: body}}},
				Statements: [][]syntax.Statement{stmts},
				Committed:  committed,
			}
			s := checkcore.Scenes{}
			NewChecker(nil, 0).countOutboxRequests(hi, nil, s)
			if s[SceneOutboxInteractiveSettle] != tc.want {
				t.Errorf("%s = %d, want %d", SceneOutboxInteractiveSettle, s[SceneOutboxInteractiveSettle], tc.want)
			}
		})
	}
}
