package checkcore_test

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

func TestFormatHelpers(t *testing.T) {
	var id [16]byte
	id[0], id[15] = 0x01, 0xab
	if got, want := checkcore.EventIDText(id), "01000000-0000-0000-0000-0000000000ab"; got != want {
		t.Errorf("EventIDText = %q, want %q", got, want)
	}
	if got := checkcore.DescribeTenant(false, "t1"); got != "of no tenant" {
		t.Errorf("DescribeTenant(false) = %q", got)
	}
	if got := checkcore.DescribeTenant(true, "t1"); got != "of the tenant t1" {
		t.Errorf("DescribeTenant(true) = %q", got)
	}
	if got := checkcore.TickTag("abc"); got != "<the tick abc>" {
		t.Errorf("TickTag = %q", got)
	}
	if !checkcore.IsCronTick(opt.Some(logentry.TickCron)) || checkcore.IsCronTick(opt.Val[logentry.TickTrigger]{}) || checkcore.IsCronTick(opt.Some(logentry.TickManual)) {
		t.Error("IsCronTick returned unexpected value")
	}
	if got := checkcore.TickTrigger(logentry.TickCron); got != "cron" {
		t.Errorf("TickTrigger(TickCron) = %q, want %q", got, "cron")
	}
	if got := checkcore.TickTrigger(logentry.TickManual); got != "manual" {
		t.Errorf("TickTrigger(TickManual) = %q, want %q", got, "manual")
	}
	if got := checkcore.TickTrigger(logentry.TickTrigger(9)); got != "<the trigger 9>" {
		t.Errorf("TickTrigger(9) = %q, want %q", got, "<the trigger 9>")
	}
	if !checkcore.IsAlterEventsName(checkcore.AltEventsPrefix+"s") || checkcore.IsAlterEventsName("ev_a") {
		t.Error("IsAlterEventsName returned unexpected value")
	}
	p, err := syntax.Parse("SELECT * FROM alt_ev_s")
	if err != nil {
		t.Fatal(err)
	}
	if name, sched, ok := checkcore.StreamRead(p.Statement); !ok || sched || name != "alt_ev_s" {
		t.Errorf("StreamRead = %q, %t, %t; want alt_ev_s, false, true", name, sched, ok)
	}
	p, err = syntax.Parse("SELECT * FROM dead_letters(c_a)")
	if err != nil {
		t.Fatal(err)
	}
	if name, ok := checkcore.ConsumerRead(p.Statement); !ok || name != "c_a" {
		t.Errorf("ConsumerRead = %q, %t; want c_a, true", name, ok)
	}
}

func TestFindingsAndProbeOutcome(t *testing.T) {
	f := checkcore.NewFindings(nil, nil)
	f.EnsureScenes("s0", "s1")
	f.RecordScene("s0", 2)
	f.RecordScene("s1", 0)
	f.AddViolation("TX-1", "bad %d", 7)

	var p checkcore.ProbeOutcome
	if !p.Clean() {
		t.Fatal("empty ProbeOutcome should be clean")
	}
	p.AddScene("s0", 3)
	p.AddScene("s2", 1)
	p.AddViolation("TX-2", "probe %s", "fail")
	if p.Clean() {
		t.Fatal("ProbeOutcome with violation should not be clean")
	}
	f.MergeProbe(p)

	if len(f.Violations()) != 2 {
		t.Fatalf("violations = %d, want 2", len(f.Violations()))
	}
	if got := f.Scenes(); got["s0"] != 5 || got["s1"] != 0 || got["s2"] != 1 {
		t.Errorf("scenes = %v, want s0:5 s1:0 s2:1", got)
	}
	if missing := f.Scenes().Missing([]string{"s0", "s1", "s2"}); len(missing) != 1 || missing[0] != "s1" {
		t.Errorf("Missing = %v, want [s1]", missing)
	}
}

func TestIndexes(t *testing.T) {
	ops := []history.Op{
		{ID: 0, Invoked: 0, Ended: 2, Outcome: history.OK, Request: &history.Request{Tenant: opt.Some("t1"), Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "PURGE TENANT"}}}}},
		{ID: 1, Invoked: 3, Ended: 4, Outcome: history.OK, Request: &history.Request{Tenant: opt.Some("t1"), Body: history.ExecuteTxRequest{}}},
	}
	p0, err := syntax.Parse("PURGE TENANT")
	if err != nil {
		t.Fatal(err)
	}
	h := &checkcore.HistoryIndex{
		Ops:        ops,
		Statements: [][]syntax.Statement{{p0.Statement}, nil},
		Committed:  map[int][]logentry.LSN{0: {10}, 1: {20}},
		CommitOp:   map[logentry.LSN]int{10: 0, 20: 1},
		LSNs:       []logentry.LSN{10, 20},
	}
	pi := checkcore.NewPurgeIndex(h)
	if lsn, ok := pi.PurgeAfter("t1", 5); !ok || lsn != 10 {
		t.Errorf("PurgeAfter(t1, 5) = %d, %t; want 10, true", lsn, ok)
	}
	if _, ok := pi.PurgeAfter("t1", 10); ok {
		t.Error("PurgeAfter(t1, 10) unexpectedly matched")
	}
	if _, ok := pi.PurgeAfter("t2", 0); ok {
		t.Error("PurgeAfter(t2, 0) unexpectedly matched")
	}
}

func TestReadOfHandlesOrderByExpressionOutsideSelectList(t *testing.T) {
	p, perr := syntax.Parse("SELECT k FROM t0 ORDER BY n + 1 DESC, k ASC")
	if perr != nil {
		t.Fatal(perr)
	}
	spec, err := checkcore.ReadOf(p.Statement.(*syntax.Query))
	if err != nil {
		t.Fatalf("ReadOf returned error: %v", err)
	}
	if _, ok := spec.Order.(checkcore.ExprOrder); !ok {
		t.Fatalf("ReadOf.Order = %#v, want ExprOrder{}", spec.Order)
	}
	pPlain, perr := syntax.Parse("SELECT k FROM t0 ORDER BY k ASC")
	if perr != nil {
		t.Fatal(perr)
	}
	plain, err := checkcore.ReadOf(pPlain.Statement.(*syntax.Query))
	if err != nil {
		t.Fatalf("ReadOf plain returned error: %v", err)
	}
	colOrder, ok := plain.Order.(checkcore.ColumnOrder)
	if !ok || len(colOrder.Columns) != 1 || colOrder.Columns[0].Name != "k" {
		t.Fatalf("ReadOf plain.Order = %#v, want ColumnOrder{[k]}", plain.Order)
	}
	pNone, perr := syntax.Parse("SELECT k FROM t0")
	if perr != nil {
		t.Fatal(perr)
	}
	noneSpec, err := checkcore.ReadOf(pNone.Statement.(*syntax.Query))
	if err != nil {
		t.Fatalf("ReadOf none returned error: %v", err)
	}
	if _, ok := noneSpec.Order.(checkcore.NoOrder); !ok {
		t.Fatalf("ReadOf none.Order = %#v, want NoOrder{}", noneSpec.Order)
	}
}
