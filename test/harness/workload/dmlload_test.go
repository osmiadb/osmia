package workload_test

import (
	"errors"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func dmlTestState(t *testing.T, l workload.TxLoad) *sqlmodel.State {
	t.Helper()
	cat := sqlmodel.NewCatalog()
	tenType := types.NominalOf(
		types.NominalTarget{ID: ids.ObjectID(sqlmodel.TenantType), Schema: catalog.PublicName, Name: sqlmodel.TenantTypeName, IsTenant: true},
		types.Of(types.String),
	)
	nextID := catalog.ObjectID(1)
	addTable := func(name string, build func(*catalog.Table)) *catalog.Table {
		tbl := catalog.NewTable(nextID)
		nextID++
		build(tbl)
		if err := cat.PutTable(name, tbl); err != nil {
			t.Fatal(err)
		}
		return tbl
	}
	mustCol := func(tbl *catalog.Table, name string, typ types.Type) catalog.ColumnID {
		id, err := tbl.AddColumn(name, typ)
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	mustType := func(typ types.Type, err error) types.Type {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return typ
	}
	upseq := addTable(workload.UpseqTable, func(tbl *catalog.Table) {
		k := mustCol(tbl, "k", types.Of(types.Int64))
		mustCol(tbl, "seq", types.Of(types.Int64))
		tbl.Columns[1].AutoIncrement = true
		mustCol(tbl, "w", types.Of(types.String))
		if err := tbl.SetPrimaryKey("upseq_pk", []catalog.ColumnID{k}); err != nil {
			t.Fatal(err)
		}
	})
	np := addTable(workload.NpTable, func(tbl *catalog.Table) {
		id := mustCol(tbl, "id", types.Of(types.Int64))
		u := mustCol(tbl, "u", mustType(types.NullableOf(types.Of(types.Int64))))
		mustCol(tbl, "c", types.Of(types.Int64))
		mustCol(tbl, "w", types.Of(types.String))
		if err := tbl.SetPrimaryKey("np_pk", []catalog.ColumnID{id}); err != nil {
			t.Fatal(err)
		}
		if _, err := tbl.AddUnique("np_u", []catalog.ColumnID{u}); err != nil {
			t.Fatal(err)
		}
	})
	t0 := addTable(l.Tables[0], func(tbl *catalog.Table) {
		k := mustCol(tbl, "k", types.Of(types.Int64))
		mustCol(tbl, "w", types.Of(types.String))
		mustCol(tbl, "b", mustType(types.NullableOf(types.Of(types.Bool))))
		mustCol(tbl, "n", types.Of(types.Int64))
		if err := tbl.SetPrimaryKey("t0_pk", []catalog.ColumnID{k}); err != nil {
			t.Fatal(err)
		}
	})
	tn0 := addTable(l.TenantTables[0], func(tbl *catalog.Table) {
		g := mustCol(tbl, "g", tenType)
		k := mustCol(tbl, "k", types.Of(types.Int64))
		mustCol(tbl, "w", types.Of(types.String))
		mustCol(tbl, "b", mustType(types.NullableOf(types.Of(types.Bool))))
		mustCol(tbl, "n", types.Of(types.Int64))
		tbl.TenantColumn, tbl.TenantType = g, ids.TenantTypeID(sqlmodel.TenantType)
		if err := tbl.SetPrimaryKey("tn0_pk", []catalog.ColumnID{k}); err != nil {
			t.Fatal(err)
		}
	})
	ex := addTable(workload.ExTable, func(tbl *catalog.Table) {
		k := mustCol(tbl, "k", types.Of(types.Int64))
		mustCol(tbl, "a", mustType(types.ArrayOf(types.Of(types.Int64))))
		mustCol(tbl, "m", mustType(types.MapOf(types.Of(types.String), types.Of(types.Int64))))
		if err := tbl.SetPrimaryKey("ex_pk", []catalog.ColumnID{k}); err != nil {
			t.Fatal(err)
		}
	})
	addTable(workload.MarkerTable, func(tbl *catalog.Table) {
		id := mustCol(tbl, "id", types.Of(types.Int64))
		if err := tbl.SetPrimaryKey("m_pk", []catalog.ColumnID{id}); err != nil {
			t.Fatal(err)
		}
	})
	addTable(workload.TenantMarkerTable, func(tbl *catalog.Table) {
		g := mustCol(tbl, "g", tenType)
		id := mustCol(tbl, "id", types.Of(types.Int64))
		tbl.TenantColumn, tbl.TenantType = g, ids.TenantTypeID(sqlmodel.TenantType)
		if err := tbl.SetPrimaryKey("tm_pk", []catalog.ColumnID{id}); err != nil {
			t.Fatal(err)
		}
	})
	st := sqlmodel.NewState(cat)
	mustPut := func(id catalog.ObjectID, row []history.Value) {
		if err := st.Put(id, row); err != nil {
			t.Fatal(err)
		}
	}
	mustPut(upseq.ID, []history.Value{history.Int64Value(0), history.Int64Value(1), history.StringValue("init0")})
	mustPut(upseq.ID, []history.Value{history.Int64Value(1), history.Int64Value(2), history.StringValue("init1")})
	mustPut(np.ID, []history.Value{history.Int64Value(0), history.Int64Value(7), history.Int64Value(1), history.StringValue("np0")})
	mustPut(t0.ID, []history.Value{history.Int64Value(0), history.StringValue("a"), history.BoolValue(true), history.Int64Value(30)})
	mustPut(t0.ID, []history.Value{history.Int64Value(1), history.StringValue("b"), history.NullValue(), history.Int64Value(10)})
	mustPut(t0.ID, []history.Value{history.Int64Value(2), history.StringValue("c"), history.BoolValue(false), history.Int64Value(20)})
	if len(l.Tenants) > 0 {
		mustPut(tn0.ID, []history.Value{history.StringValue(l.Tenants[0]), history.Int64Value(0), history.StringValue("ta"), history.BoolValue(true), history.Int64Value(5)})
		mustPut(tn0.ID, []history.Value{history.StringValue(l.Tenants[0]), history.Int64Value(1), history.StringValue("tb"), history.BoolValue(false), history.Int64Value(15)})
	}
	mustPut(ex.ID, []history.Value{history.Int64Value(0), history.ArrayValue(history.Int64Value(1)), history.MapValue(history.MapEntry{Key: history.StringValue("k"), Value: history.Int64Value(5)})})
	mustPut(ex.ID, []history.Value{history.Int64Value(1), history.ArrayValue(history.Int64Value(2)), history.MapValue()})
	return st
}

func TestDMLBlindspotOpsEvaluateInSQLModel(t *testing.T) {
	l, p := workload.NewTxLoadWithPlanner(7)
	isolated := workload.TxLoad{
		Tables:       l.Tables,
		TenantTables: l.TenantTables,
		Tenants:      l.Tenants,
		Workers:      make([]workload.TxWorker, 5),
	}
	rng := rand.New(rand.NewPCG(7, workload.StreamDMLBlindspots))
	workload.AddDMLBlindspotOps(rng, p, &isolated)

	wantCounts := []int{7, 7, 4, 4, 5}
	for i, want := range wantCounts {
		if got := len(isolated.Workers[i].Ops); got != want {
			t.Fatalf("group %d produced %d ops, want %d", i, got, want)
		}
	}

	st := dmlTestState(t, isolated)
	var sawSwitchRefusal, sawPartialOptRefusal, sawOrderExpr, sawEmptyMap, sawAutoInc, sawOptDoUpd int
	for gi, w := range isolated.Workers {
		for oi, op := range w.Ops {
			tx := sqlmodel.NewTx(st, op.Tenant, sqlmodel.TxOptions{})
			for si, step := range op.Steps() {
				parsed, perr := syntax.Parse(step.SQL)
				if perr != nil {
					t.Fatalf("group %d op %d step %d parse %q: %v", gi, oi, si, step.SQL, perr)
				}
				resolved, rerr := sqlmodel.Resolve(parsed.Statement, step.Params)
				if ref, refused := errors.AsType[*sqlmodel.Refusal](rerr); refused {
					if gi == 1 && oi == 6 && si == 0 && ref.Reason == reasons.InvalidRequest {
						sawPartialOptRefusal++
						continue
					}
					t.Fatalf("group %d op %d step %d unexpected Resolve refusal: %v", gi, oi, si, rerr)
				}
				if rerr != nil {
					t.Fatalf("group %d op %d step %d Resolve %q: %v", gi, oi, si, step.SQL, rerr)
				}
				bound, berr := sqlmodel.Bind(st.Catalog(), resolved, step.Params)
				if ref, refused := errors.AsType[*sqlmodel.Refusal](berr); refused {
					if gi == 2 && si == 0 && ref.Reason == reasons.InvalidRequest && op.IsRefusal() {
						sawSwitchRefusal++
						continue
					}
					t.Fatalf("group %d op %d step %d unexpected Bind refusal: %v", gi, oi, si, berr)
				}
				if berr != nil {
					if sqlmodel.NotRun(berr) {
						t.Fatalf("group %d op %d step %d hit NotRunForm in Bind: %v (sql=%q)", gi, oi, si, berr, step.SQL)
					}
					t.Fatalf("group %d op %d step %d Bind %q: %v", gi, oi, si, step.SQL, berr)
				}
				res, rerr2 := tx.Run(bound)
				if rerr2 != nil {
					if sqlmodel.NotRun(rerr2) {
						t.Fatalf("group %d op %d step %d hit NotRunForm in Run: %v (sql=%q)", gi, oi, si, rerr2, step.SQL)
					}
					t.Fatalf("group %d op %d step %d Run %q: %v", gi, oi, si, step.SQL, rerr2)
				}
				switch gi {
				case 0:
					if si == 0 {
						sawAutoInc++
					}
					if oi == 2 && si == 0 && (res.MatchedCount != opt.Some[uint64](1) || res.ChangedCount != opt.Some[uint64](1)) {
						t.Fatalf("unchanged DO UPDATE + 1 insert counts = (m=%v c=%v), want (Some(1) Some(1))", res.MatchedCount, res.ChangedCount)
					}
				case 1:
					if si == 0 {
						sawOptDoUpd++
					}
					if oi == 0 && si == 0 && (res.MatchedCount != opt.Some[uint64](1) || res.ChangedCount != opt.Some[uint64](0)) {
						t.Fatalf("all-omitted OPTIONAL DO UPDATE counts = (m=%v c=%v), want (Some(1) Some(0))", res.MatchedCount, res.ChangedCount)
					}
					if oi == 1 && si == 0 && (res.MatchedCount != opt.Some[uint64](0) || res.ChangedCount != opt.Some[uint64](0)) {
						t.Fatalf("WHERE FALSE OPTIONAL DO UPDATE counts = (m=%v c=%v), want (Some(0) Some(0))", res.MatchedCount, res.ChangedCount)
					}
				case 3:
					sawOrderExpr++
					if len(res.Rows) == 0 {
						t.Fatalf("group 3 op %d returned no rows", oi)
					}
				case 4:
					if si == 0 {
						sawEmptyMap++
					}
				}
			}
		}
	}
	if sawAutoInc != 7 || sawOptDoUpd != 6 || sawPartialOptRefusal != 1 || sawSwitchRefusal != 4 || sawOrderExpr != 4 || sawEmptyMap != 5 {
		t.Fatalf("coverage mismatch: autoInc=%d optDoUpd=%d partialOpt=%d switchRef=%d orderExpr=%d emptyMap=%d",
			sawAutoInc, sawOptDoUpd, sawPartialOptRefusal, sawSwitchRefusal, sawOrderExpr, sawEmptyMap)
	}

	// Verify ORDER BY SWITCH probes use BatchRefusalProbe and non-refusal probes
	// use sealed ExecuteTx/Query/Transaction variants cleanly.
	for _, op := range isolated.Workers[2].Ops {
		if !op.IsRefusal() {
			t.Fatalf("expected BatchRefusalProbe on ORDER BY SWITCH probe %v", op.Steps())
		}
	}
	if _, ok := isolated.Workers[0].Ops[6].Transaction(); !ok {
		t.Fatalf("expected interactive TransactionBody for upseq explicit op")
	}
	if _, ok := isolated.Workers[1].Ops[2].Transaction(); !ok {
		t.Fatalf("expected interactive TransactionBody for mixed OPTIONAL DO UPDATE op")
	}
	if ex, ok := isolated.Workers[3].Ops[1].ExecuteTx(); !ok || ex.Mode != workload.BatchReadOnly() {
		t.Fatalf("expected ReadOnlyExecuteTxOp for ORDER BY expr read")
	}
	if ex, ok := isolated.Workers[4].Ops[4].ExecuteTx(); !ok || ex.Mode != workload.BatchReadOnly() {
		t.Fatalf("expected ReadOnlyExecuteTxOp for empty MAP[] read")
	}

	// Shape assertions: group 0's mixedRaise must pass a positive INT64
	// DO UPDATE raise value (> 0) for seq, and every query in group 3 must
	// order by at least one non-column expression.
	mixedRaiseStep := isolated.Workers[0].Ops[0].Steps()[0]
	parsedRaise, perr := syntax.Parse(mixedRaiseStep.SQL)
	if perr != nil {
		t.Fatal(perr)
	}
	ins, ok := parsedRaise.Statement.(*syntax.Insert)
	if !ok || ins.OnConflict == nil {
		t.Fatalf("group 0 op 0 is not INSERT ... ON CONFLICT: %q", mixedRaiseStep.SQL)
	}
	sawPositiveSeqRaise := false
	for _, a := range ins.OnConflict.Set {
		if a.Column.Name != "seq" {
			continue
		}
		param, isParam := a.Value.(*syntax.Param)
		if !isParam {
			t.Fatalf("group 0 op 0 seq assignment = %T, want *syntax.Param", a.Value)
		}
		val, given := sqlmodel.ParamOf(mixedRaiseStep.Params, param)
		if !given || val.Int64 == nil || *val.Int64 <= 0 {
			t.Fatalf("group 0 op 0 seq raise param = (given=%t val=%#v), want INT64 > 0", given, val)
		}
		sawPositiveSeqRaise = true
	}
	if !sawPositiveSeqRaise {
		t.Fatalf("group 0 op 0 has no positive seq raise assignment: %q", mixedRaiseStep.SQL)
	}
	for oi, op := range isolated.Workers[3].Ops {
		step := op.Steps()[0]
		pq, qerr := syntax.Parse(step.SQL)
		if qerr != nil {
			t.Fatal(qerr)
		}
		q, isQ := pq.Statement.(*syntax.Query)
		if !isQ || len(q.OrderBy) == 0 {
			t.Fatalf("group 3 op %d has no ORDER BY: %q", oi, step.SQL)
		}
		hasExprOrder := false
		for _, item := range q.OrderBy {
			if _, isCol := item.Expr.(*syntax.ColumnRef); !isCol {
				hasExprOrder = true
				break
			}
		}
		if !hasExprOrder {
			t.Fatalf("group 3 op %d ORDER BY has only column references, want an expression: %q", oi, step.SQL)
		}
	}
}

func TestAddDMLBlindspotOpsAppendsSuffixOnly(t *testing.T) {
	l, p := workload.NewTxLoadWithPlanner(7)
	// Setup must create and seed UpseqTable before workers run.
	var sawCreate, sawSeed bool
	for _, op := range l.Setup {
		for _, step := range op.Steps() {
			if step.SQL == workload.CreateUpseqTable {
				sawCreate = true
			}
			if strings.Contains(step.SQL, "INSERT INTO "+workload.UpseqTable) {
				sawSeed = true
			}
		}
	}
	if !sawCreate || !sawSeed {
		t.Fatalf("Setup missing UpseqTable initialization: create=%t seed=%t", sawCreate, sawSeed)
	}
	// Verify NewTxLoadWithPlanner runs AddDMLBlindspotOps after AddKeys so no
	// planned worker receives UpseqTable ops and no UpseqTable op receives an
	// AddKeys idempotency key.
	for wi, w := range l.Workers {
		isPlanned := slices.ContainsFunc(w.Ops, func(op workload.TxOp) bool { return op.Planned })
		for oi, op := range w.Ops {
			touchesUpseq := slices.ContainsFunc(op.Steps(), func(step history.Step) bool {
				return strings.Contains(step.SQL, workload.UpseqTable)
			})
			if !touchesUpseq {
				continue
			}
			if isPlanned {
				t.Fatalf("planned worker %d op %d unexpectedly touches %s", wi, oi, workload.UpseqTable)
			}
			if ex, ok := op.ExecuteTx(); ok && ex.Idempotency.IsSome() {
				t.Fatalf("worker %d op %d on %s unexpectedly received ExecuteTx idempotency key", wi, oi, workload.UpseqTable)
			}
			if tx, ok := op.Transaction(); ok && tx.Idempotency.IsSome() {
				t.Fatalf("worker %d op %d on %s unexpectedly received Transaction idempotency key", wi, oi, workload.UpseqTable)
			}
		}
	}

	// Capture every worker's ops and planner marker before calling
	// AddDMLBlindspotOps directly, then assert exact prefix parity, untouched
	// planned workers, and strictly newer markers on appended ops.
	beforeOps := make([][]workload.TxOp, len(l.Workers))
	isPlanned := make([]bool, len(l.Workers))
	for wi, w := range l.Workers {
		beforeOps[wi] = slices.Clone(w.Ops)
		isPlanned[wi] = slices.ContainsFunc(w.Ops, func(op workload.TxOp) bool { return op.Planned })
	}
	beforeMarkers := p.Markers
	rng := rand.New(rand.NewPCG(7, workload.StreamDMLBlindspots))
	workload.AddDMLBlindspotOps(rng, p, &l)

	appendedTotal := 0
	for wi, w := range l.Workers {
		prev := beforeOps[wi]
		if len(w.Ops) < len(prev) {
			t.Fatalf("worker %d shrank from %d to %d ops", wi, len(prev), len(w.Ops))
		}
		if !txOpsEqual(w.Ops[:len(prev)], prev) {
			t.Fatalf("worker %d prefix was mutated by AddDMLBlindspotOps", wi)
		}
		if isPlanned[wi] && len(w.Ops) != len(prev) {
			t.Fatalf("planned worker %d had %d ops appended by AddDMLBlindspotOps", wi, len(w.Ops)-len(prev))
		}
		for oi, op := range w.Ops[len(prev):] {
			appendedTotal++
			if m, marked := workload.OpMarker(op); marked && m <= beforeMarkers {
				t.Fatalf("worker %d appended op %d has marker %d <= prior max %d", wi, oi, m, beforeMarkers)
			}
		}
	}
	if appendedTotal != 27 {
		t.Fatalf("appended %d ops, want 27", appendedTotal)
	}
}

func txOpsEqual(a, b []workload.TxOp) bool {
	return equalValue(reflect.ValueOf(a), reflect.ValueOf(b))
}

func equalValue(a, b reflect.Value) bool {
	if !a.IsValid() || !b.IsValid() {
		return a.IsValid() == b.IsValid()
	}
	if a.Type() != b.Type() {
		return false
	}
	switch a.Kind() {
	case reflect.Func:
		return a.IsNil() == b.IsNil() && a.Pointer() == b.Pointer()
	case reflect.Interface, reflect.Pointer:
		if a.IsNil() || b.IsNil() {
			return a.IsNil() == b.IsNil()
		}
		return equalValue(a.Elem(), b.Elem())
	case reflect.Slice:
		if a.IsNil() != b.IsNil() || a.Len() != b.Len() {
			return false
		}
		for i := range a.Len() {
			if !equalValue(a.Index(i), b.Index(i)) {
				return false
			}
		}
		return true
	case reflect.Array:
		for i := range a.Len() {
			if !equalValue(a.Index(i), b.Index(i)) {
				return false
			}
		}
		return true
	case reflect.Struct:
		for i := range a.NumField() {
			if !equalValue(a.Field(i), b.Field(i)) {
				return false
			}
		}
		return true
	case reflect.Map:
		if a.IsNil() != b.IsNil() || a.Len() != b.Len() {
			return false
		}
		iter := a.MapRange()
		for iter.Next() {
			bv := b.MapIndex(iter.Key())
			if !bv.IsValid() || !equalValue(iter.Value(), bv) {
				return false
			}
		}
		return true
	case reflect.Bool:
		return a.Bool() == b.Bool()
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return a.Int() == b.Int()
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return a.Uint() == b.Uint()
	case reflect.Float32, reflect.Float64:
		return a.Float() == b.Float()
	case reflect.Complex64, reflect.Complex128:
		return a.Complex() == b.Complex()
	case reflect.String:
		return a.String() == b.String()
	case reflect.Invalid:
		return false
	case reflect.Chan, reflect.UnsafePointer:
		return a.Equal(b)
	}
	return false
}
