package txmodel

import (
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"google.golang.org/protobuf/proto"

	internalv1 "github.com/osmiadb/osmia/internal/gen/internalv1"
)

func TestOrderExprMatchesVerifiesOrderAndLimit(t *testing.T) {
	m := NewModel()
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
	view := m.View(nil)
	makeObs := func(sql string, returnedKeys ...int64) checkcore.Observation {
		p, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatal(perr)
		}
		q := p.Statement.(*syntax.Query)
		spec, serr := checkcore.ReadOf(q)
		if serr != nil {
			t.Fatal(serr)
		}
		if !spec.OrderHasExpr {
			t.Fatalf("expected OrderHasExpr for %q", sql)
		}
		rows := make([][]history.Value, len(returnedKeys))
		for i, k := range returnedKeys {
			rows[i] = []history.Value{history.Int64Value(k)}
		}
		return checkcore.Observation{
			Spec:   spec,
			Exists: true,
			Rows:   sqlmodel.ResultSet(rows),
			Result: history.StepResult{
				Columns: []history.Column{{Name: "k"}},
				Rows:    rows,
			},
		}
	}

	okOrd, err := orderExprMatches(view, src, makeObs("SELECT k FROM t ORDER BY n + 1 ASC", 2, 3, 1), nil)
	if err != nil || !okOrd {
		t.Fatalf("valid order = %t, %v; want true, nil", okOrd, err)
	}
	badOrd, err := orderExprMatches(view, src, makeObs("SELECT k FROM t ORDER BY n + 1 ASC", 1, 2, 3), nil)
	if err != nil || badOrd {
		t.Fatalf("invalid order = %t, %v; want false, nil", badOrd, err)
	}
	okDesc, err := orderExprMatches(view, src, makeObs("SELECT k FROM t ORDER BY n + 1 DESC", 1, 3, 2), nil)
	if err != nil || !okDesc {
		t.Fatalf("valid desc order = %t, %v; want true, nil", okDesc, err)
	}
	okLim, err := orderExprMatches(view, src, makeObs("SELECT k FROM t ORDER BY n + 1 ASC LIMIT 2", 2, 3), nil)
	if err != nil || !okLim {
		t.Fatalf("valid limit = %t, %v; want true, nil", okLim, err)
	}
	badLim, err := orderExprMatches(view, src, makeObs("SELECT k FROM t ORDER BY n + 1 ASC LIMIT 2", 3, 1), nil)
	if err != nil || badLim {
		t.Fatalf("invalid limit (skipped smaller row 2) = %t, %v; want false, nil", badLim, err)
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
	key, err := checkcore.CounterKey(tbl, 1, "")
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

	newTestBatch := func(counters map[string][]byte) *BatchRun {
		return NewBatchRun(BatchRunConfig{
			Model: NewModel(),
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
				Records:        nil,
				RecordDeletes:  nil,
				Ranges:         nil,
				System:         false,
				Entries:        nil,
				EntryValues:    nil,
				Counters:       counters,
				RowIDCounters:  nil,
				Streams:        nil,
				StreamNames:    nil,
				Queues:         nil,
				Events:         nil,
				DroppedObjects: nil,
				Consumers:      nil,
				ConsumerNames:  nil,
				CState:         nil,
				Fences:         nil,
				Schedules:      nil,
				ScheduleNames:  nil,
				SchedState:     nil,
				Outbox:         nil,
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
	bOK := newTestBatch(map[string][]byte{key: encode(500)})
	if err := bOK.noteExplicitAutoRaises(doUpd, changedWrite); err != nil {
		t.Fatal(err)
	}
	if !bOK.counters[key] || len(bOK.wrong) != 0 {
		t.Fatalf("valid raise: counters=%v wrong=%v", bOK.counters, bOK.wrong)
	}

	bLow := newTestBatch(map[string][]byte{key: encode(499)})
	if err := bLow.noteExplicitAutoRaises(doUpd, changedWrite); err != nil {
		t.Fatal(err)
	}
	if len(bLow.wrong) == 0 {
		t.Fatal("expected wrong entry when counter 499 is below explicit write 500")
	}

	bMissing := newTestBatch(map[string][]byte{})
	if err := bMissing.noteExplicitAutoRaises(doUpd, changedWrite); err != nil {
		t.Fatal(err)
	}
	if len(bMissing.wrong) == 0 {
		t.Fatal("expected wrong entry when counter is missing after explicit write 500")
	}

	bZero := newTestBatch(map[string][]byte{})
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
}
