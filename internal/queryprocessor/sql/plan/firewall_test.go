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

func findForbiddenTypes(root reflect.Type, forbidden, stopAt []reflect.Type) []string {
	var hits []string
	var walk func(path string, rt reflect.Type, seen map[reflect.Type]bool)
	walk = func(path string, rt reflect.Type, seen map[reflect.Type]bool) {
		if slices.Contains(stopAt, rt) {
			return
		}
		if slices.Contains(forbidden, rt) {
			hits = append(hits, path+" has forbidden type "+rt.String())
			return
		}
		k := rt.Kind()
		if k == reflect.Pointer || k == reflect.Slice || k == reflect.Array {
			walk(path, rt.Elem(), seen)
			return
		}
		if k == reflect.Map {
			walk(path+"<key>", rt.Key(), seen)
			walk(path+"<val>", rt.Elem(), seen)
			return
		}
		if k != reflect.Struct {
			return
		}
		if seen[rt] {
			return
		}
		seen[rt] = true
		for i := range rt.NumField() {
			f := rt.Field(i)
			walk(path+"."+f.Name, f.Type, seen)
		}
	}
	walk(root.String(), root, map[reflect.Type]bool{})
	return hits
}

func TestExportedPlanStructsCarryNoBoundASTOrNested(t *testing.T) {
	forbidden := []reflect.Type{
		reflect.TypeFor[bind.Expr](),
		reflect.TypeFor[bind.Query](),
		reflect.TypeFor[bind.Nested](),
		reflect.TypeFor[bind.BoundSubquery](),
		reflect.TypeFor[bind.SemiJoin](),
		reflect.TypeFor[bind.OrderSwitch](),
	}
	stopAt := []reflect.Type{
		reflect.TypeFor[bind.EvalExpr](),
		reflect.TypeFor[bind.Path](),
	}

	t.Run("negative", func(t *testing.T) {
		type badSlice struct{ Xs []*bind.Expr }
		type badOpt struct{ V opt.Val[bind.Expr] }
		type badMapKey struct{ M map[*bind.Query]int }
		type badMapVal struct{ M map[int]*bind.SemiJoin }
		type okWrapper struct {
			E opt.Val[bind.EvalExpr]
			P *bind.Path
		}
		for _, tc := range []struct {
			name string
			rt   reflect.Type
			want bool
		}{
			{name: "slice_of_expr_ptr", rt: reflect.TypeFor[badSlice](), want: true},
			{name: "opt_of_expr", rt: reflect.TypeFor[badOpt](), want: true},
			{name: "map_key_query_ptr", rt: reflect.TypeFor[badMapKey](), want: true},
			{name: "map_val_semijoin_ptr", rt: reflect.TypeFor[badMapVal](), want: true},
			{name: "allowed_eval_and_path", rt: reflect.TypeFor[okWrapper](), want: false},
		} {
			hits := findForbiddenTypes(tc.rt, forbidden, stopAt)
			if (len(hits) > 0) != tc.want {
				t.Errorf("%s: hits=%v, wantHit=%t", tc.name, hits, tc.want)
			}
		}
	})

	typesToCheck := []reflect.Type{
		// arith_bound.go
		reflect.TypeFor[ArithBound](),
		reflect.TypeFor[Interval](),
		// autoincrement.go
		reflect.TypeFor[SetAutoIncrement](),
		// bitmap_pred.go
		reflect.TypeFor[AndPred](),
		reflect.TypeFor[OrPred](),
		reflect.TypeFor[NotPred](),
		reflect.TypeFor[OptionalPred](),
		reflect.TypeFor[EqPred](),
		reflect.TypeFor[InPred](),
		reflect.TypeFor[InQueryPred](),
		reflect.TypeFor[InArrayPred](),
		reflect.TypeFor[RangePred](),
		reflect.TypeFor[IsNullPred](),
		reflect.TypeFor[HasPred](),
		reflect.TypeFor[HasAnyPred](),
		reflect.TypeFor[HasAllPred](),
		reflect.TypeFor[PKPred](),
		reflect.TypeFor[UniquePred](),
		reflect.TypeFor[LinkPred](),
		reflect.TypeFor[NotDistinctPred](),
		reflect.TypeFor[TupleInCol](),
		reflect.TypeFor[TupleInQueryPred](),
		reflect.TypeFor[SemiJoinPred](),
		// consumer_ddl.go
		reflect.TypeFor[CreateConsumer](),
		reflect.TypeFor[AlterConsumer](),
		reflect.TypeFor[DropConsumer](),
		// consumer_dml.go
		reflect.TypeFor[Settle](),
		// deadletters.go
		reflect.TypeFor[DeadLetterKeys](),
		reflect.TypeFor[DeadLetterScan](),
		reflect.TypeFor[DeadLetterPage](),
		reflect.TypeFor[DeadLetterMatch](),
		reflect.TypeFor[Redrive](),
		reflect.TypeFor[DeleteDeadLetters](),
		reflect.TypeFor[InsertDeadLetters](),
		// distinct.go
		reflect.TypeFor[Distinct](),
		// explain.go
		reflect.TypeFor[Explain](),
		// from.go
		reflect.TypeFor[Join](),
		reflect.TypeFor[JoinItem](),
		reflect.TypeFor[Place](),
		// group.go
		reflect.TypeFor[Aggregate](),
		reflect.TypeFor[Group](),
		// node.go
		reflect.TypeFor[OrderKey](),
		reflect.TypeFor[CorrelatedBatchSpec](),
		reflect.TypeFor[OneRow](),
		reflect.TypeFor[Filter](),
		reflect.TypeFor[Sort](),
		reflect.TypeFor[Limit](),
		reflect.TypeFor[Project](),
		// plan.go
		reflect.TypeFor[Select](),
		reflect.TypeFor[Subplans](),
		reflect.TypeFor[Returning](),
		reflect.TypeFor[Insert](),
		reflect.TypeFor[Update](),
		reflect.TypeFor[Delete](),
		reflect.TypeFor[Written](),
		reflect.TypeFor[TruncateTable](),
		reflect.TypeFor[PurgeTenant](),
		reflect.TypeFor[CreateSchema](),
		reflect.TypeFor[DropSchema](),
		reflect.TypeFor[CreateType](),
		reflect.TypeFor[DropType](),
		reflect.TypeFor[CreateTable](),
		reflect.TypeFor[DropTable](),
		reflect.TypeFor[AlterTable](),
		reflect.TypeFor[DDLJobPlan](),
		reflect.TypeFor[Nothing](),
		reflect.TypeFor[Read](),
		// query.go
		reflect.TypeFor[PagePlan](),
		reflect.TypeFor[SwitchPlan](),
		reflect.TypeFor[SwitchBranchPlan](),
		reflect.TypeFor[Materialize](),
		// scan.go
		reflect.TypeFor[Scan](),
		reflect.TypeFor[ScanRead](),
		reflect.TypeFor[HopReadGroup](),
		reflect.TypeFor[BitmapPlan](),
		reflect.TypeFor[Range](),
		reflect.TypeFor[EqConstraint](),
		reflect.TypeFor[QueryConstraint](),
		reflect.TypeFor[Column](),
		reflect.TypeFor[TupleEq](),
		// scan_link.go
		reflect.TypeFor[PlannedLinkHop](),
		reflect.TypeFor[PlannedUniquePred](),
		reflect.TypeFor[PlannedLinkExpr](),
		reflect.TypeFor[CrossLinkOrderBy](),
		// schedule_ddl.go
		reflect.TypeFor[CreateSchedule](),
		reflect.TypeFor[AlterSchedule](),
		reflect.TypeFor[DropSchedule](),
		// schedule_dml.go
		reflect.TypeFor[TriggerSchedule](),
		// event.go
		reflect.TypeFor[EventScan](),
		reflect.TypeFor[EventPage](),
		// stream.go
		reflect.TypeFor[StreamScan](),
		reflect.TypeFor[StreamPage](),
		reflect.TypeFor[CreateEvent](),
		reflect.TypeFor[AlterEvent](),
		reflect.TypeFor[DropEvent](),
		reflect.TypeFor[TruncateEvent](),
		reflect.TypeFor[EmitEvent](),
		reflect.TypeFor[CreateStream](),
		reflect.TypeFor[CreateQueue](),
		reflect.TypeFor[AlterStream](),
		reflect.TypeFor[DropStream](),
		reflect.TypeFor[TruncateStream](),
		reflect.TypeFor[TruncateQueue](),
		reflect.TypeFor[Emit](),
		reflect.TypeFor[EmitValues](),
		reflect.TypeFor[EmitQuery](),
		reflect.TypeFor[EmitName](),
		reflect.TypeFor[EmitAtCommit](),
		reflect.TypeFor[EmitAt](),
		reflect.TypeFor[EmitAfter](),
		reflect.TypeFor[EmitSync](),
		reflect.TypeFor[EmitAsync](),
		reflect.TypeFor[Cancel](),
		// sysview.go
		reflect.TypeFor[SystemView](),
		// tenant.go
		reflect.TypeFor[FenceTenant](),
		reflect.TypeFor[UnfenceTenant](),
		// tenant_fold.go
		reflect.TypeFor[TenantFold](),
		// tenant_range.go
		reflect.TypeFor[TenantRange](),
		// union.go
		reflect.TypeFor[Union](),
		// unnest.go
		reflect.TypeFor[Unnest](),
		// unsettled.go
		reflect.TypeFor[KeySet](),
		reflect.TypeFor[UnsettledKeys](),
		reflect.TypeFor[UnsettledScan](),
		reflect.TypeFor[UnsettledPage](),
		// with.go
		reflect.TypeFor[WithScan](),
	}
	for _, rt := range typesToCheck {
		for _, hit := range findForbiddenTypes(rt, forbidden, stopAt) {
			t.Error(hit)
		}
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
	projExists := selExists.Root.(*Project)
	for i, c := range projExists.Correlated {
		if c.IsSome() {
			t.Errorf("EXISTS item %d got Correlated spec %+v, want None", i, c)
		}
	}

	// Scalar correlated subquery is batchable with CanDedup=true.
	selScalar := buildTestPlan(t, tbl, "SELECT (SELECT u.v FROM t AS u WHERE u.id = t.id) FROM t", false).(*Select)
	projScalar := selScalar.Root.(*Project)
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

func TestCorrelatedInSingleOuterSlot(t *testing.T) {
	// Range scan path (scan_keys.go).
	tbl := makeFirewallTable(t)
	selRange := buildTestPlan(t, tbl, "SELECT (SELECT u.v FROM t AS u WHERE u.id IN (t.id)) FROM t", false).(*Select)
	rangeSpec, ok := selRange.Root.(*Project).Correlated[0].Get()
	if !ok || !slices.Equal(rangeSpec.SeekSlots, []int{0}) {
		t.Fatalf("range IN Correlated[0] = (%+v, %t), want SeekSlots=[0]", rangeSpec, ok)
	}

	// Bitmap PKPred path (extractInLeaf in scan_bitmap_lower.go).
	bmTbl := catalog.NewTable(1)
	if _, err := bmTbl.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if _, err := bmTbl.AddColumn("v", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if _, err := bmTbl.AddColumn("k", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := bmTbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := bmTbl.AddUnique("uq_k", []catalog.ColumnID{3}); err != nil {
		t.Fatal(err)
	}
	if _, err := bmTbl.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	selBM := buildTestPlan(t, bmTbl, "SELECT (SELECT u.v FROM t AS u WHERE u.id IN (t.id) AND u.v = 1) FROM t", false).(*Select)
	bmSpec, ok := selBM.Root.(*Project).Correlated[0].Get()
	if !ok || !slices.Equal(bmSpec.SeekSlots, []int{0}) {
		t.Fatalf("bitmap PK IN Correlated[0] = (%+v, %t), want SeekSlots=[0]", bmSpec, ok)
	}

	// Bitmap UniquePred path (InForm -> orUnique in scan_bitmap_lower.go).
	selUQ := buildTestPlan(t, bmTbl, "SELECT (SELECT u.v FROM t AS u WHERE u.k IN (t.id) AND u.v = 1) FROM t", false).(*Select)
	uqSpec, ok := selUQ.Root.(*Project).Correlated[0].Get()
	if !ok || !slices.Equal(uqSpec.SeekSlots, []int{0}) {
		t.Fatalf("bitmap Unique IN Correlated[0] = (%+v, %t), want SeekSlots=[0]", uqSpec, ok)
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
