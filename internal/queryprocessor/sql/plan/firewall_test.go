package plan

import (
	"reflect"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func TestExportedPlanStructsCarryNoBoundASTOrNested(t *testing.T) {
	forbidden := []reflect.Type{
		reflect.TypeFor[*bind.Expr](),
		reflect.TypeFor[*bind.Query](),
		reflect.TypeFor[bind.Nested](),
		reflect.TypeFor[*bind.BoundSubquery](),
		reflect.TypeFor[bind.SemiJoin](),
		reflect.TypeFor[bind.OrderSwitch](),
	}
	var walk func(path string, rt reflect.Type, seen map[reflect.Type]bool)
	walk = func(path string, rt reflect.Type, seen map[reflect.Type]bool) {
		for rt.Kind() == reflect.Pointer || rt.Kind() == reflect.Slice || rt.Kind() == reflect.Array || rt.Kind() == reflect.Map {
			rt = rt.Elem()
		}
		if rt.Kind() != reflect.Struct || seen[rt] {
			return
		}
		if rt == reflect.TypeFor[bind.EvalExpr]() || rt == reflect.TypeFor[*bind.Path]() {
			return
		}
		seen[rt] = true
		for i := range rt.NumField() {
			f := rt.Field(i)
			if !f.IsExported() {
				continue
			}
			for _, bad := range forbidden {
				if f.Type == bad {
					t.Errorf("%s.%s has forbidden type %s", path, f.Name, f.Type)
				}
			}
			walk(path+"."+f.Name, f.Type, seen)
		}
	}

	typesToCheck := []reflect.Type{
		// All planned statements formerly embedding bind.Nested or bind.DeadLetterMatch/Returning.
		reflect.TypeFor[Insert](),
		reflect.TypeFor[SetAutoIncrement](),
		reflect.TypeFor[FenceTenant](),
		reflect.TypeFor[Emit](),
		reflect.TypeFor[Cancel](),
		reflect.TypeFor[TriggerSchedule](),
		reflect.TypeFor[Settle](),
		reflect.TypeFor[InsertDeadLetters](),
		reflect.TypeFor[SeekConsumer](),
		reflect.TypeFor[Redrive](),
		reflect.TypeFor[DeleteDeadLetters](),
		// Remaining DML/SELECT and expression-carrying structs.
		reflect.TypeFor[Update](),
		reflect.TypeFor[Delete](),
		reflect.TypeFor[Select](),
		reflect.TypeFor[Subplans](),
		reflect.TypeFor[Returning](),
		reflect.TypeFor[DeadLetterMatch](),
		reflect.TypeFor[DeadLetterKeys](),
		reflect.TypeFor[UnsettledKeys](),
		reflect.TypeFor[Project](),
		reflect.TypeFor[Filter](),
		reflect.TypeFor[Sort](),
		reflect.TypeFor[Limit](),
		reflect.TypeFor[Group](),
		reflect.TypeFor[Aggregate](),
		reflect.TypeFor[Unnest](),
		reflect.TypeFor[Join](),
		reflect.TypeFor[JoinItem](),
		reflect.TypeFor[Scan](),
		reflect.TypeFor[StreamScan](),
		reflect.TypeFor[StreamPage](),
		reflect.TypeFor[TenantFold](),
		reflect.TypeFor[TenantRange](),
		reflect.TypeFor[ArithBound](),
		reflect.TypeFor[OrderKey](),
		reflect.TypeFor[PagePlan](),
		reflect.TypeFor[SwitchPlan](),
		reflect.TypeFor[CorrelatedBatchSpec](),
		reflect.TypeFor[EqConstraint](),
		reflect.TypeFor[QueryConstraint](),
		reflect.TypeFor[TupleEq](),
		reflect.TypeFor[Column](),
		reflect.TypeFor[Range](),
		reflect.TypeFor[EqPred](),
		reflect.TypeFor[RangePred](),
		reflect.TypeFor[TupleInQueryPred](),
		reflect.TypeFor[SemiJoinPred](),
		reflect.TypeFor[NotDistinctPred](),
	}
	for _, rt := range typesToCheck {
		walk(rt.Name(), rt, map[reflect.Type]bool{})
	}
}

func makeFirewallTable(t *testing.T) *catalog.Table {
	t.Helper()
	tbl := catalog.NewTable(1)
	if _, err := tbl.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddColumn("v", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	return tbl
}

func buildTestPlan(t *testing.T, tbl *catalog.Table, sql string, paginated bool) Plan {
	t.Helper()
	parsed, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	c := oneTable{t: tbl}
	b, err := bind.Bind(parsed, bind.Catalog{Uses: c, Reads: c, Snapshot: c}, bind.Request{Paginated: paginated})
	if err != nil {
		t.Fatalf("bind %q: %v", sql, err)
	}
	return Build(b.Statement)
}

func TestCorrelatedSpecsAndTransientFieldsCleared(t *testing.T) {
	tbl := makeFirewallTable(t)

	// EXISTS is not batchable.
	selExists := buildTestPlan(t, tbl, "SELECT EXISTS (SELECT 1 FROM t AS u WHERE u.id = t.id) FROM t", false).(*Select)
	if selExists.subMeta != nil {
		t.Errorf("Select.subMeta retained after Build: len=%d", len(selExists.subMeta))
	}
	projExists := selExists.Root.(*Project)
	if projExists.rawItems != nil {
		t.Errorf("Project.rawItems retained after Build: len=%d", len(projExists.rawItems))
	}
	for i, c := range projExists.Correlated {
		if c.IsSome() {
			t.Errorf("EXISTS item %d got Correlated spec %+v, want None", i, c)
		}
	}

	// Scalar correlated subquery is batchable with CanDedup=true.
	selScalar := buildTestPlan(t, tbl, "SELECT (SELECT u.v FROM t AS u WHERE u.id = t.id) FROM t", false).(*Select)
	projScalar := selScalar.Root.(*Project)
	if projScalar.rawItems != nil {
		t.Errorf("Project.rawItems retained after Build")
	}
	if len(projScalar.Correlated) != 1 {
		t.Fatalf("len(Correlated) = %d, want 1", len(projScalar.Correlated))
	}
	spec, ok := projScalar.Correlated[0].Get()
	if !ok || !spec.CanDedup || !slices.Equal(spec.SeekSlots, []int{0}) {
		t.Fatalf("scalar Correlated[0] = (%+v, %t), want CanDedup=true SeekSlots=[0]", spec, ok)
	}

	// IN (SELECT ...) is batchable with CanDedup=false.
	selIn := buildTestPlan(t, tbl, "SELECT t.v IN (SELECT u.v FROM t AS u WHERE u.id = t.id) FROM t", false).(*Select)
	projIn := selIn.Root.(*Project)
	inSpec, ok := projIn.Correlated[0].Get()
	if !ok || inSpec.CanDedup {
		t.Fatalf("IN Correlated[0] = (%+v, %t), want ok=true CanDedup=false", inSpec, ok)
	}

	// Paginated SELECT populates PagePlan.Correlated.
	selPaged := buildTestPlan(t, tbl, "SELECT (SELECT u.v FROM t AS u WHERE u.id = t.id) FROM t ORDER BY id", true).(*Select)
	if selPaged.Page == nil {
		t.Fatal("expected PagePlan for paginated SELECT")
	}
	if len(selPaged.Page.Correlated) != 1 {
		t.Fatalf("len(Page.Correlated) = %d, want 1", len(selPaged.Page.Correlated))
	}
	pSpec, ok := selPaged.Page.Correlated[0].Get()
	if !ok || !pSpec.CanDedup {
		t.Fatalf("Page.Correlated[0] = (%+v, %t), want ok=true CanDedup=true", pSpec, ok)
	}
}

func TestOuterCorrelationSlotsCollectsSlotsInsideOptionalPred(t *testing.T) {
	s := &Scan{
		Bitmap: &BitmapPlan{
			Where: &AndPred{
				Children: []BitmapPredicate{
					&OptionalPred{
						Item: 0,
						Pred: &EqPred{
							outerSlot: opt.Some(2),
						},
					},
					&OptionalPred{
						Item: 1,
						Pred: &AndPred{
							Children: []BitmapPredicate{
								&EqPred{outerSlot: opt.Some(5)},
								&EqPred{outerSlot: opt.Some(2)},
							},
						},
					},
				},
			},
		},
	}
	want := []int{2, 5}
	if got := outerCorrelationSlots(s); !slices.Equal(got, want) {
		t.Fatalf("outerCorrelationSlots() = %v, want %v", got, want)
	}
}

func TestPrecomputedArithBoundGroupOrderKeyReturningAndFolded(t *testing.T) {
	tbl := makeFirewallTable(t)

	// ArithBound.PlainOperands and HasMoreTerms.
	selSingle := buildTestPlan(t, tbl, "SELECT id FROM t WHERE id + 1 > 5", false).(*Select)
	scanSingle := selSingle.Root.(*Project).Input.(*Filter).Input.(*Scan)
	if len(scanSingle.TermBounds) != 1 {
		t.Fatalf("len(TermBounds) = %d, want 1", len(scanSingle.TermBounds))
	}
	ab := scanSingle.TermBounds[0]
	if !ab.PlainOperands || ab.HasMoreTerms {
		t.Errorf("single ArithBound PlainOperands=%t HasMoreTerms=%t, want true, false", ab.PlainOperands, ab.HasMoreTerms)
	}

	selMulti := buildTestPlan(t, tbl, "SELECT id FROM t WHERE id + 1 > 5 AND v > 0", false).(*Select)
	scanMulti := selMulti.Root.(*Project).Input.(*Filter).Input.(*Scan)
	if len(scanMulti.TermBounds) != 2 || scanMulti.TermBounds[0] == nil || !scanMulti.TermBounds[0].HasMoreTerms || scanMulti.TermBounds[1] != nil {
		t.Errorf("multi-term ArithBound = %+v, want [HasMoreTerms=true, nil]", scanMulti.TermBounds)
	}

	// OrderKey.DirectSlot.
	selOrd := buildTestPlan(t, tbl, "SELECT id, v FROM t ORDER BY v, id + 1", false).(*Select)
	sortNode := selOrd.Root.(*Project).Input.(*Sort)
	if slot, ok := sortNode.Keys[0].DirectSlot.Get(); !ok || slot != 1 {
		t.Errorf("OrderKey[0].DirectSlot = (%d, %t), want (1, true)", slot, ok)
	}
	if sortNode.Keys[1].DirectSlot.IsSome() {
		t.Errorf("OrderKey[1].DirectSlot = %v, want None", sortNode.Keys[1].DirectSlot)
	}

	// Group.InputFoldedPlain is true when WHERE has no query/volatile expr and
	// false when WHERE contains a subquery.
	selGrpPlain := buildTestPlan(t, tbl, "SELECT v, COUNT(*) FROM t WHERE id > 0 GROUP BY v", false).(*Select)
	if !selGrpPlain.Root.(*Project).Input.(*Group).InputFoldedPlain {
		t.Errorf("Group.InputFoldedPlain = false for plain id > 0, want true")
	}
	selGrpSub := buildTestPlan(t, tbl, "SELECT v, COUNT(*) FROM t WHERE EXISTS (SELECT 1 FROM t AS u WHERE u.id = t.id) GROUP BY v", false).(*Select)
	if selGrpSub.Root.(*Project).Input.(*Group).InputFoldedPlain {
		t.Errorf("Group.InputFoldedPlain = true for subquery WHERE, want false")
	}

	// Returning.CommittedSlot.
	ins := buildTestPlan(t, tbl, "INSERT INTO t (id, v) VALUES (1, 2) RETURNING id, v + 1", false).(*Insert)
	if len(ins.CommittedSlot) != 2 {
		t.Fatalf("len(CommittedSlot) = %d, want 2", len(ins.CommittedSlot))
	}
	if slot, ok := ins.CommittedSlot[0].Get(); !ok || slot != 0 {
		t.Errorf("CommittedSlot[0] = (%d, %t), want (0, true)", slot, ok)
	}
	if ins.CommittedSlot[1].IsSome() {
		t.Errorf("CommittedSlot[1] = %v, want None", ins.CommittedSlot[1])
	}

	// Scan.Folded returns false for un-folded expression.
	cond, ok := selSingle.Root.(*Project).Input.(*Filter).Cond.Get()
	if !ok {
		t.Fatal("expected Filter.Cond")
	}
	if scanSingle.Folded(cond) {
		t.Errorf("Scan.Folded returned true for un-folded expression")
	}
}
