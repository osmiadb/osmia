package txmodel

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"google.golang.org/protobuf/proto"

	internalv1 "github.com/osmiadb/osmia/internal/gen/internalv1"
)

func newOrderExprTestModel(t *testing.T) (*Model, checkcore.Source) {
	t.Helper()
	m := NewModel(sqlmodel.DefaultTenantLayout())
	tbl := catalog.NewTable(10)
	kCol, err := tbl.AddColumn("k", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddColumn("n", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := tbl.SetPrimaryKey("t_pk", []catalog.ColumnID{kCol}); err != nil {
		t.Fatal(err)
	}
	m.names["t"] = tbl.ID
	m.tables[tbl.ID] = tbl
	if err := m.buildCatalog(); err != nil {
		t.Fatal(err)
	}
	src := func(name string) (*catalog.Table, []sqlmodel.Row, error) {
		if name != "t" {
			return nil, nil, sqlmodel.ErrNoTable
		}
		return tbl, []sqlmodel.Row{
			{Key: "1", Values: []history.Value{history.Int64Value(1), history.Int64Value(30)}},
			{Key: "2", Values: []history.Value{history.Int64Value(2), history.Int64Value(10)}},
			{Key: "3", Values: []history.Value{history.Int64Value(3), history.Int64Value(20)}},
		}, nil
	}
	return m, src
}

func makeOrderObs(t *testing.T, sql, colName string, returnedVals ...int64) checkcore.Observation {
	t.Helper()
	p, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatal(perr)
	}
	q := p.Statement.(*syntax.Query)
	spec, serr := checkcore.ReadOf(q)
	if serr != nil {
		t.Fatal(serr)
	}
	rows := make([][]history.Value, len(returnedVals))
	for i, v := range returnedVals {
		rows[i] = []history.Value{history.Int64Value(v)}
	}
	return checkcore.Observation{
		Step:   history.Step{SQL: sql},
		Parsed: p,
		Spec:   spec,
		Exists: true,
		Rows:   sqlmodel.ResultSet(rows),
		Result: history.StepResult{
			Columns: []history.Column{{Name: colName}},
			Rows:    rows,
		},
	}
}

func TestOrderExprMatchesVerifiesOrderAndLimit(t *testing.T) {
	m, src := newOrderExprTestModel(t)
	view := m.View(nil)
	makeObs := func(sql string, returnedKeys ...int64) checkcore.Observation {
		obs := makeOrderObs(t, sql, "k", returnedKeys...)
		if _, ok := obs.Spec.Order.(checkcore.ExprOrder); !ok {
			t.Fatalf("expected ExprOrder for %q, got %#v", sql, obs.Spec.Order)
		}
		return obs
	}

	okOrd, err := orderExprMatches(view, src, makeObs("SELECT k FROM t ORDER BY n + 1 ASC", 2, 3, 1).Spec, "", makeObs("SELECT k FROM t ORDER BY n + 1 ASC", 2, 3, 1).Result, nil)
	if err != nil || !okOrd {
		t.Fatalf("valid order = %t, %v; want true, nil", okOrd, err)
	}
	badOrd, err := orderExprMatches(view, src, makeObs("SELECT k FROM t ORDER BY n + 1 ASC", 1, 2, 3).Spec, "", makeObs("SELECT k FROM t ORDER BY n + 1 ASC", 1, 2, 3).Result, nil)
	if err != nil || badOrd {
		t.Fatalf("invalid order = %t, %v; want false, nil", badOrd, err)
	}
	okDesc, err := orderExprMatches(view, src, makeObs("SELECT k FROM t ORDER BY n + 1 DESC", 1, 3, 2).Spec, "", makeObs("SELECT k FROM t ORDER BY n + 1 DESC", 1, 3, 2).Result, nil)
	if err != nil || !okDesc {
		t.Fatalf("valid desc order = %t, %v; want true, nil", okDesc, err)
	}
	okLim, err := orderExprMatches(view, src, makeObs("SELECT k FROM t ORDER BY n + 1 ASC LIMIT 2", 2, 3).Spec, "", makeObs("SELECT k FROM t ORDER BY n + 1 ASC LIMIT 2", 2, 3).Result, nil)
	if err != nil || !okLim {
		t.Fatalf("valid limit = %t, %v; want true, nil", okLim, err)
	}
	badLim, err := orderExprMatches(view, src, makeObs("SELECT k FROM t ORDER BY n + 1 ASC LIMIT 2", 3, 1).Spec, "", makeObs("SELECT k FROM t ORDER BY n + 1 ASC LIMIT 2", 3, 1).Result, nil)
	if err != nil || badLim {
		t.Fatalf("invalid limit (skipped smaller row 2) = %t, %v; want false, nil", badLim, err)
	}
}

func TestMatchesWithSourceChecksOrderExprAndResolvedSpec(t *testing.T) {
	m, src := newOrderExprTestModel(t)
	srcOf := func(string) checkcore.Source { return src }

	// Mis-ordered non-projected ORDER BY expression has the same row multiset
	// so only orderExprMatches can reject it through MatchesWithSource.
	okObs := makeOrderObs(t, "SELECT k FROM t ORDER BY n + 1 ASC", "k", 2, 3, 1)
	if ok, err := m.MatchesWithSource([]checkcore.Observation{okObs}, srcOf, 0, nil, nil); err != nil || !ok {
		t.Fatalf("MatchesWithSource valid ExprOrder = %t, %v; want true, nil", ok, err)
	}
	badObs := makeOrderObs(t, "SELECT k FROM t ORDER BY n + 1 ASC", "k", 1, 2, 3)
	if ok, err := m.MatchesWithSource([]checkcore.Observation{badObs}, srcOf, 0, nil, nil); err != nil || ok {
		t.Fatalf("MatchesWithSource mis-ordered ExprOrder = %t, %v; want false, nil", ok, err)
	}

	// step_params-resolved WHERE + OPTIONAL predicate + ORDER BY SWITCH starts
	// with NoOrder on o.Spec and resolves to ExprOrder (ORDER BY n + 1 ASC).
	step0 := makeOrderObs(t, "SELECT k FROM t WHERE k = 1", "k", 1)
	step0.StepIdx = 0
	switchSQL := "SELECT k FROM t WHERE k >= $p1 AND OPTIONAL (n >= $p2) ORDER BY SWITCH $p3 DEFAULT 'n1' WHEN 'n1' THEN n + 1 ASC WHEN 'k' THEN k ASC END"
	buildStep1 := func(optN history.Value, vals ...int64) checkcore.Observation {
		obs := makeOrderObs(t, switchSQL, "k", vals...)
		obs.StepIdx = 1
		obs.Params = []history.Value{history.OmittedValue(), optN, history.StringValue("n1")}
		obs.Step = history.Step{
			SQL:        switchSQL,
			StepParams: map[string]history.StepRef{"p1": history.SingleColumnRef(0, "k")},
		}
		if _, isNone := obs.Spec.Order.(checkcore.NoOrder); !isNone {
			t.Fatalf("expected unresolved ORDER BY SWITCH to have NoOrder, got %#v", obs.Spec.Order)
		}
		return obs
	}
	if ok, err := m.MatchesWithSource([]checkcore.Observation{step0, buildStep1(history.Int64Value(15), 3, 1)}, srcOf, 0, nil, nil); err != nil || !ok {
		t.Fatalf("MatchesWithSource resolved OPTIONAL+SWITCH valid = %t, %v; want true, nil", ok, err)
	}
	if ok, err := m.MatchesWithSource([]checkcore.Observation{step0, buildStep1(history.Int64Value(15), 1, 3)}, srcOf, 0, nil, nil); err != nil || ok {
		t.Fatalf("MatchesWithSource resolved OPTIONAL+SWITCH mis-ordered = %t, %v; want false, nil", ok, err)
	}
	if ok, err := m.MatchesWithSource([]checkcore.Observation{step0, buildStep1(history.OmittedValue(), 2, 3, 1)}, srcOf, 0, nil, nil); err != nil || !ok {
		t.Fatalf("MatchesWithSource resolved omitted OPTIONAL+SWITCH valid = %t, %v; want true, nil", ok, err)
	}
	if ok, err := m.MatchesWithSource([]checkcore.Observation{step0, buildStep1(history.OmittedValue(), 1, 2, 3)}, srcOf, 0, nil, nil); err != nil || ok {
		t.Fatalf("MatchesWithSource resolved omitted OPTIONAL+SWITCH mis-ordered = %t, %v; want false, nil", ok, err)
	}
}

func TestOrderExprMatchesResolvesSelectAliases(t *testing.T) {
	m, src := newOrderExprTestModel(t)
	srcOf := func(string) checkcore.Source { return src }

	cases := []struct {
		sql  string
		col  string
		good []int64
		bad  []int64
	}{
		{
			sql:  "SELECT n AS x FROM t ORDER BY x, n + 1",
			col:  "x",
			good: []int64{10, 20, 30},
			bad:  []int64{30, 10, 20},
		},
		{
			sql:  "SELECT k AS ak FROM t ORDER BY n + 1 DESC, ak ASC",
			col:  "ak",
			good: []int64{1, 3, 2},
			bad:  []int64{2, 3, 1},
		},
		{
			sql:  "SELECT n AS k FROM t ORDER BY k, n + 1",
			col:  "k",
			good: []int64{10, 20, 30},
			bad:  []int64{10, 30, 20},
		},
	}
	for _, tc := range cases {
		goodObs := makeOrderObs(t, tc.sql, tc.col, tc.good...)
		if ok, err := m.MatchesWithSource([]checkcore.Observation{goodObs}, srcOf, 0, nil, nil); err != nil || !ok {
			t.Fatalf("%q valid %v = %t, %v; want true, nil", tc.sql, tc.good, ok, err)
		}
		badObs := makeOrderObs(t, tc.sql, tc.col, tc.bad...)
		if ok, err := m.MatchesWithSource([]checkcore.Observation{badObs}, srcOf, 0, nil, nil); err != nil || ok {
			t.Fatalf("%q invalid %v = %t, %v; want false, nil", tc.sql, tc.bad, ok, err)
		}
	}
}

func TestNoteExplicitAutoRaisesChecksCounterWrites(t *testing.T) {
	tbl := catalog.NewTable(20)
	kCol, err := tbl.AddColumn("k", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddColumn("seq", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	tbl.Columns[1].AutoIncrement = true
	if _, err := tbl.AddColumn("w", types.Of(types.String)); err != nil {
		t.Fatal(err)
	}
	if err := tbl.SetPrimaryKey("upseq_pk", []catalog.ColumnID{kCol}); err != nil {
		t.Fatal(err)
	}
	key, err := checkcore.CounterKey(sqlmodel.DefaultTenantLayout(), tbl, 1, "")
	if err != nil {
		t.Fatal(err)
	}
	encode := func(n uint64) []byte {
		raw, merr := proto.Marshal(&internalv1.AutoIncrementCounter{HighestNumber: n})
		if merr != nil {
			t.Fatal(merr)
		}
		return raw
	}
	parseStmt := func(sql string) syntax.Statement {
		p, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatal(perr)
		}
		return p.Statement
	}
	doUpd := parseStmt("INSERT INTO upseq (k, seq, w) VALUES (0, 5, 'a') ON CONFLICT (k) DO UPDATE SET seq = 500, w = excluded.w")
	changedWrite := []sqlmodel.Write{{
		Table: tbl.ID,
		Def:   tbl,
		Old:   []history.Value{history.Int64Value(0), history.Int64Value(1), history.StringValue("old")},
		New:   []history.Value{history.Int64Value(0), history.Int64Value(500), history.StringValue("a")},
	}}

	newTestBatch := func(m *Model, counters map[string][]byte, ranges []logentry.TableDeleteRange) *BatchRun {
		return NewBatchRun(BatchRunConfig{
			Model: m,
			Changes: &EntryChanges{
				Names:          nil,
				Tables:         nil,
				TypeNames:      nil,
				Types:          nil,
				Counter:        false,
				Puts:           nil,
				RowTables:      nil,
				Stored:         nil,
				Broken:         nil,
				Orphans:        nil,
				Deletes:        nil,
				Other:          nil,
				DeletedRows:    nil,
				Cells:          nil,
				Records:        nil,
				RecordDeletes:  nil,
				Ranges:         ranges,
				System:         false,
				Entries:        nil,
				EntryValues:    nil,
				Counters:       counters,
				RowIDCounters:  nil,
				Streams:        nil,
				StreamNames:    nil,
				Queues:         nil,
				Events:         nil,
				EventLogs:      nil,
				EventLogNames:  nil,
				EventEntries:   nil,
				DroppedObjects: nil,
				Consumers:      nil,
				ConsumerNames:  nil,
				CState:         nil,
				Fences:         nil,
				Schedules:      nil,
				ScheduleNames:  nil,
				SchedState:     nil,
				Outbox:         nil,
				Stats:          nil,
				JobProgress:    nil,
				Jobs:           nil,
				TenantJobs:     nil,
				JobLeases:      nil,
				ActiveDMLJobs:  nil,
				JobData:        nil,
				Auth:           nil,
			},
			EventHist:    nil,
			Tenant:       "",
			SharedTables: nil,
			IDs:          nil,
			Numbers:      nil,
			Recorded:     nil,
			MissingName:  nil,
			EmitFails:    nil,
			EmitResult:   nil,
			DLQFails:     nil,
		})
	}
	bOK := newTestBatch(NewModel(sqlmodel.DefaultTenantLayout()), map[string][]byte{key: encode(500)}, nil)
	if err := bOK.noteExplicitAutoRaises(doUpd, changedWrite); err != nil {
		t.Fatal(err)
	}
	if !bOK.counters[key] || len(bOK.wrong) != 0 {
		t.Fatalf("valid raise: counters=%v wrong=%v", bOK.counters, bOK.wrong)
	}

	bLow := newTestBatch(NewModel(sqlmodel.DefaultTenantLayout()), map[string][]byte{key: encode(499)}, nil)
	if err := bLow.noteExplicitAutoRaises(doUpd, changedWrite); err != nil {
		t.Fatal(err)
	}
	if len(bLow.wrong) == 0 {
		t.Fatal("expected wrong entry when counter 499 is below explicit write 500")
	}

	bMissing := newTestBatch(NewModel(sqlmodel.DefaultTenantLayout()), map[string][]byte{}, nil)
	if err := bMissing.noteExplicitAutoRaises(doUpd, changedWrite); err != nil {
		t.Fatal(err)
	}
	if len(bMissing.wrong) == 0 {
		t.Fatal("expected wrong entry when counter is missing after explicit write 500")
	}

	// A covering TableDeleteRange in the same transaction depends on statement
	// order: an explicit write followed by deleteRanges clears b.counters[key],
	// whereas deleteRanges followed by an explicit write keeps b.counters[key]
	// true so the end-of-batch counter check reports the missing counter.
	spans := catalog.TableSpans(tbl.ID)
	covering := make([]logentry.TableDeleteRange, len(spans))
	for i, sp := range spans {
		covering[i] = logentry.TableDeleteRange{Lower: sp.Start, Upper: sp.End}
	}
	t.Run("explicit_write_then_delete_ranges", func(t *testing.T) {
		bWriteThenDelete := newTestBatch(NewModel(sqlmodel.DefaultTenantLayout()), map[string][]byte{}, covering)
		if err := bWriteThenDelete.noteExplicitAutoRaises(doUpd, changedWrite); err != nil {
			t.Fatal(err)
		}
		if !bWriteThenDelete.counters[key] {
			t.Fatalf("explicit write before deleteRanges must record counter key %x", key)
		}
		bWriteThenDelete.deleteRanges(spans, func(RowRef, []history.Value) bool { return true })
		if bWriteThenDelete.counters[key] || len(bWriteThenDelete.wrong) != 0 {
			t.Fatalf("explicit write then deleteRanges: counters=%v wrong=%v; want cleared and no violation", bWriteThenDelete.counters, bWriteThenDelete.wrong)
		}
	})
	t.Run("delete_ranges_then_explicit_write", func(t *testing.T) {
		bDeleteThenWrite := newTestBatch(NewModel(sqlmodel.DefaultTenantLayout()), map[string][]byte{}, covering)
		bDeleteThenWrite.deleteRanges(spans, func(RowRef, []history.Value) bool { return true })
		if err := bDeleteThenWrite.noteExplicitAutoRaises(doUpd, changedWrite); err != nil {
			t.Fatal(err)
		}
		if !bDeleteThenWrite.counters[key] {
			t.Fatalf("deleteRanges then explicit write must keep counter key %x true for end-of-batch check", key)
		}
		if len(bDeleteThenWrite.wrong) != 0 {
			t.Fatalf("deleteRanges then explicit write unexpected immediate wrong=%v", bDeleteThenWrite.wrong)
		}
	})
	otherSpans := catalog.TableSpans(tbl.ID + 1)
	nonCovering := make([]logentry.TableDeleteRange, len(otherSpans))
	for i, sp := range otherSpans {
		nonCovering[i] = logentry.TableDeleteRange{Lower: sp.Start, Upper: sp.End}
	}
	bUncovered := newTestBatch(NewModel(sqlmodel.DefaultTenantLayout()), map[string][]byte{}, nonCovering)
	if err := bUncovered.noteExplicitAutoRaises(doUpd, changedWrite); err != nil {
		t.Fatal(err)
	}
	if len(bUncovered.wrong) == 0 {
		t.Fatal("expected wrong entry when TableDeleteRange does not cover counter key")
	}

	// deleteRanges must also clear recorded counter keys covered by deleted spans.
	bOK.deleteRanges(spans, func(RowRef, []history.Value) bool { return true })
	if bOK.counters[key] {
		t.Fatalf("deleteRanges left covered counter key %x in b.counters", key)
	}

	bZero := newTestBatch(NewModel(sqlmodel.DefaultTenantLayout()), map[string][]byte{}, nil)
	zeroWrite := []sqlmodel.Write{{
		Table: tbl.ID,
		Def:   tbl,
		Old:   []history.Value{history.Int64Value(0), history.Int64Value(1), history.StringValue("old")},
		New:   []history.Value{history.Int64Value(0), history.Int64Value(0), history.StringValue("a")},
	}}
	if err := bZero.noteExplicitAutoRaises(doUpd, zeroWrite); err != nil {
		t.Fatal(err)
	}
	if bZero.counters[key] || len(bZero.wrong) != 0 {
		t.Fatalf("zero write should not touch counter: counters=%v wrong=%v", bZero.counters, bZero.wrong)
	}

	// Wire-level BatchRun.Run test: execute the statement through Run so
	// deleting the noteExplicitAutoRaises call in runWrite fails this test.
	m := NewModel(sqlmodel.DefaultTenantLayout())
	m.names["upseq"] = tbl.ID
	m.tables[tbl.ID] = tbl
	if err := m.buildCatalog(); err != nil {
		t.Fatal(err)
	}
	initRow := []history.Value{history.Int64Value(0), history.Int64Value(1), history.StringValue("old")}
	rowKey, err := sqlmodel.RowKey(tbl, initRow)
	if err != nil {
		t.Fatal(err)
	}
	m.PutRow(tbl.ID, rowKey, StoredRow{
		Key:    rowKey,
		Values: initRow,
		RowID:  0,
	})
	bRunMissing := newTestBatch(m, map[string][]byte{}, nil)
	if _, err := bRunMissing.Run(doUpd, nil); err != nil {
		t.Fatalf("BatchRun.Run (missing counter) returned error: %v", err)
	}
	if !strings.Contains(strings.Join(bRunMissing.Wrong(), "; "), "AUTO_INCREMENT") {
		t.Fatalf("BatchRun.Run (missing counter) wrong = %v, want AUTO_INCREMENT violation", bRunMissing.Wrong())
	}
	bRunLow := newTestBatch(m, map[string][]byte{key: encode(499)}, nil)
	if _, err := bRunLow.Run(doUpd, nil); err != nil {
		t.Fatalf("BatchRun.Run (low counter) returned error: %v", err)
	}
	if !strings.Contains(strings.Join(bRunLow.Wrong(), "; "), "below the explicit write of 500") {
		t.Fatalf("BatchRun.Run (low counter) wrong = %v, want counter-below-500 violation", bRunLow.Wrong())
	}
	bRunOK := newTestBatch(m, map[string][]byte{key: encode(500)}, nil)
	if _, err := bRunOK.Run(doUpd, nil); err != nil {
		t.Fatalf("BatchRun.Run (valid counter) returned error: %v", err)
	}
	if len(bRunOK.Wrong()) != 0 {
		t.Fatalf("BatchRun.Run (valid counter) wrong = %v, want empty", bRunOK.Wrong())
	}
}
