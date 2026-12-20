package sqlmodel

import (
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/history"
)

// ValidateStepParams checks the static shape, slot indices, collisions with
// explicit positional params, step-ordering bounds, and non-omittable OPTIONAL
// groups for stepParams on statement p at 0-based position stepIdxInScope.
func ValidateStepParams(p *syntax.Parsed, params []Value, stepParams map[string]history.StepRef, stepIdxInScope int) error {
	if len(stepParams) == 0 {
		return nil
	}
	sortedKeys := slices.Sorted(maps.Keys(stepParams))
	boundNames := make(map[string]struct{}, len(sortedKeys))
	for i, key := range sortedKeys {
		if err := types.CheckName("parameter", key); err != nil {
			return refused(reasons.InvalidValue, "step_params entry at sorted index %d has an invalid parameter name (%d bytes)", i, len(key))
		}
		if !slices.Contains(p.ParamNames, key) {
			return refused(reasons.InvalidRequest, "step_params entry at sorted index %d names a parameter that the statement does not have", i)
		}
		slot, ok := ParamIndex(key, len(params))
		if !ok {
			return refused(reasons.InvalidRequest, "step_params entry %q does not match a positional parameter slot of length %d", key, len(params))
		}
		if !params[slot].IsOmitted() {
			return refused(reasons.InvalidRequest, "step_params entry %q collides with an explicit value in params", key)
		}
		ref := stepParams[key]
		if int(ref.Step) >= stepIdxInScope {
			return refused(reasons.InvalidRequest, "step_params entry %q references step %d, which is not before step %d", key, ref.Step, stepIdxInScope)
		}
		if err := validateStepRefShape(key, ref); err != nil {
			return err
		}
		boundNames[key] = struct{}{}
	}
	for k, controls := range OptionalControlGroups(p.Statement) {
		if len(controls) == 0 {
			continue
		}
		allBound := true
		for _, name := range controls {
			if _, ok := boundNames[name]; !ok {
				allBound = false
				break
			}
		}
		if allBound {
			return refused(reasons.InvalidRequest, "OPTIONAL part %d has every controlling parameter bound by step_params", k)
		}
	}
	return nil
}

func validateStepRefShape(key string, ref history.StepRef) error {
	if ref.Projection == nil {
		return refused(reasons.InvalidRequest, "step_params entry %q has no projection", key)
	}
	return ref.Match(history.StepProjectionCases[error]{
		SingleColumn: func(p history.SingleColumn) error {
			if p.Name == "" {
				return refused(reasons.InvalidRequest, "step_params entry %q has an empty column name", key)
			}
			return nil
		},
		RowSetColumns: func(p history.RowSetColumns) error {
			if len(p.Names) == 0 {
				return refused(reasons.InvalidRequest, "step_params entry %q has no columns", key)
			}
			seen := make(map[string]struct{}, len(p.Names))
			for pos, name := range p.Names {
				if name == "" {
					return refused(reasons.InvalidRequest, "step_params entry %q has an empty column name at position %d", key, pos+1)
				}
				if _, dup := seen[name]; dup {
					return refused(reasons.InvalidRequest, "step_params entry %q repeats column %q", key, name)
				}
				seen[name] = struct{}{}
			}
			return nil
		},
	})
}

type paramExpect struct {
	typ   types.Type
	known bool
	exact bool
}

func acceptsType(dst paramExpect, src types.Type) bool {
	if !dst.known {
		return true
	}
	return src.NonNull().Equal(dst.typ.NonNull()) && (!dst.exact || !src.Nullable() || dst.typ.Nullable())
}

// ResolveStepParams validates stepParams against p, params, cat, and prior
// step results (relative to the current execution scope) using two passes:
// source/column/deferred/static-type validation runs for every key before any
// runtime cardinality or flat-array NULL check. It returns a private copy of
// params and never mutates the input slice.
func ResolveStepParams(cat *Catalog, p *syntax.Parsed, params []Value, stepParams map[string]history.StepRef, stepIdxInScope int, prior []Result) ([]Value, error) {
	if len(stepParams) == 0 {
		return params, nil
	}
	if err := ValidateStepParams(p, params, stepParams, stepIdxInScope); err != nil {
		return nil, err
	}
	expects := inferParamExpects(cat, p.Statement)
	sortedKeys := slices.Sorted(maps.Keys(stepParams))

	type resolvedPlan struct {
		slot         int
		key          string
		ref          history.StepRef
		src          Result
		single       bool
		exactNonNull bool
		indices      []int
		flatElem     types.Type
		isFlat       bool
	}
	plans := make([]resolvedPlan, len(sortedKeys))

	// Pass 1: validate source availability, column lookup, deferred flags, and
	// static type/shape compatibility before any runtime check.
	for i, key := range sortedKeys {
		slot, _ := ParamIndex(key, len(params))
		ref := stepParams[key]
		if int(ref.Step) >= len(prior) {
			return nil, refused(reasons.InvalidRequest, "step_params entry %q references step %d, whose result is unavailable at step %d", key, ref.Step, stepIdxInScope)
		}
		src := prior[ref.Step]
		if len(src.Columns) == 0 {
			return nil, refused(reasons.InvalidRequest, "step_params entry %q references step %d, which produces no columns", key, ref.Step)
		}
		dst := expects[key]
		plan, err := ref.Match(history.StepProjectionCases[func() (resolvedPlan, error)]{
			SingleColumn: func(sp history.SingleColumn) func() (resolvedPlan, error) {
				return func() (resolvedPlan, error) {
					colIdx, err := lookupResultColumn(key, ref.Step, sp.Name, src)
					if err != nil {
						return resolvedPlan{}, err
					}
					srcType := src.Columns[colIdx].Type
					if dst.known && !acceptsType(dst, srcType.NonNull()) {
						return resolvedPlan{}, refused(reasons.TypeMismatch, "step_params entry %q expects type %s, and column %d of step %d has type %s", key, dst.typ, colIdx+1, ref.Step, srcType)
					}
					return resolvedPlan{slot: slot, key: key, ref: ref, src: src, single: true, exactNonNull: dst.exact && !dst.typ.Nullable(), indices: []int{colIdx}}, nil
				}
			},
			RowSetColumns: func(rp history.RowSetColumns) func() (resolvedPlan, error) {
				return func() (resolvedPlan, error) {
					indices := make([]int, len(rp.Names))
					for pos, name := range rp.Names {
						idx, err := lookupResultColumn(key, ref.Step, name, src)
						if err != nil {
							return resolvedPlan{}, err
						}
						indices[pos] = idx
					}
					if !dst.known {
						if len(indices) == 1 {
							return resolvedPlan{slot: slot, key: key, ref: ref, src: src, indices: indices, isFlat: true, flatElem: src.Columns[indices[0]].Type.NonNull()}, nil
						}
						return resolvedPlan{slot: slot, key: key, ref: ref, src: src, indices: indices}, nil
					}
					dstArr := dst.typ.NonNull()
					if dstArr.Kind() != types.Array {
						return resolvedPlan{}, refused(reasons.TypeMismatch, "step_params entry %q expects type %s, and a columns binding produces an Array", key, dst.typ)
					}
					elem := dstArr.Elem()
					if len(indices) >= 2 {
						if elem.Kind() != types.Struct || len(elem.Fields()) != len(indices) {
							return resolvedPlan{}, refused(reasons.TypeMismatch, "step_params entry %q expects Array element type %s, and binding %d columns requires a Struct with %d fields", key, elem, len(indices), len(indices))
						}
						fields := elem.Fields()
						for j, colIdx := range indices {
							srcType := src.Columns[colIdx].Type
							if !acceptsType(paramExpect{typ: fields[j].Type, known: true, exact: true}, srcType) {
								return resolvedPlan{}, refused(reasons.TypeMismatch, "step_params entry %q field %d expects type %s, and column %d of step %d has type %s", key, j+1, fields[j].Type, colIdx+1, ref.Step, srcType)
							}
						}
						return resolvedPlan{slot: slot, key: key, ref: ref, src: src, indices: indices}, nil
					}
					colIdx := indices[0]
					srcType := src.Columns[colIdx].Type
					if srcType.NonNull().Equal(elem) {
						return resolvedPlan{slot: slot, key: key, ref: ref, src: src, indices: indices, isFlat: true, flatElem: elem}, nil
					}
					if elem.Kind() == types.Struct && len(elem.Fields()) == 1 {
						dstField := elem.Fields()[0].Type
						if acceptsType(paramExpect{typ: dstField, known: true, exact: true}, srcType) {
							return resolvedPlan{slot: slot, key: key, ref: ref, src: src, indices: indices}, nil
						}
						return resolvedPlan{}, refused(reasons.TypeMismatch, "step_params entry %q field 1 expects type %s, and column %d of step %d has type %s", key, dstField, colIdx+1, ref.Step, srcType)
					}
					return resolvedPlan{}, refused(reasons.TypeMismatch, "step_params entry %q expects Array element type %s, and column %d of step %d has type %s", key, elem, colIdx+1, ref.Step, srcType)
				}
			},
		})()
		if err != nil {
			return nil, err
		}
		plans[i] = plan
	}

	// Pass 2: materialize into a private copy of params after all Pass 1
	// checks pass.
	out := slices.Clone(params)
	for _, pl := range plans {
		if pl.single {
			if len(pl.src.Rows) != 1 {
				return nil, refused(reasons.InvalidState, "step_params entry %q requires step %d to return 1 row, got %d", pl.key, pl.ref.Step, len(pl.src.Rows))
			}
			cell := pl.src.Rows[0][pl.indices[0]]
			if cell.IsNull() {
				if pl.exactNonNull {
					return nil, refused(reasons.TypeMismatch, "step_params entry %q binds NULL from step %d into exact non-null slot", pl.key, pl.ref.Step)
				}
				out[pl.slot] = history.NullValue()
			} else {
				out[pl.slot] = cell
			}
			continue
		}
		if pl.isFlat {
			colIdx := pl.indices[0]
			elems := make([]Value, len(pl.src.Rows))
			for rowIdx, row := range pl.src.Rows {
				cell := row[colIdx]
				if cell.IsNull() {
					return nil, refused(reasons.TypeMismatch, "step_params entry %q binds a NULL value from step %d column %d into non-null Array element type %s", pl.key, pl.ref.Step, colIdx+1, pl.flatElem)
				}
				elems[rowIdx] = cell
			}
			out[pl.slot] = history.ArrayValue(elems...)
			continue
		}
		elems := make([]Value, len(pl.src.Rows))
		for rowIdx, row := range pl.src.Rows {
			fields := make([]Value, len(pl.indices))
			for j, colIdx := range pl.indices {
				fields[j] = row[colIdx]
			}
			elems[rowIdx] = history.StructValue(fields...)
		}
		out[pl.slot] = history.ArrayValue(elems...)
	}
	return out, nil
}

func lookupResultColumn(key string, step uint32, name string, src Result) (int, error) {
	found := opt.None[int]()
	for i, col := range src.Columns {
		if col.Name != name {
			continue
		}
		if found.IsSome() {
			return 0, refused(reasons.InvalidRequest, "step_params entry %q references an ambiguous duplicate column %q of step %d", key, name, step)
		}
		found = opt.Some(i)
	}
	idx, ok := found.Get()
	if !ok {
		return 0, refused(reasons.InvalidRequest, "step_params entry %q references an unknown column %q of step %d", key, name, step)
	}
	if src.IsDeferred(idx) {
		return 0, refused(reasons.InvalidRequest, "step_params entry %q cannot bind commit-time deferred column %q of step %d", key, name, step)
	}
	return idx, nil
}

// ResolvedBound holds a validated target count for one assertion axis.
type ResolvedBound struct {
	Op      string
	Target  uint64
	Dynamic bool
}

// ResolvedAssert holds validated assertion bounds for matched_count and
// changed_count.
type ResolvedAssert struct {
	Matched opt.Val[ResolvedBound]
	Changed opt.Val[ResolvedBound]
}

// Check evaluates ra against observed statement counts, checking matched
// before changed and returning an ASSERTION_FAILED *Refusal on mismatch.
func (ra ResolvedAssert) Check(matched, changed opt.Val[uint64]) *Refusal {
	if mb, ok := ra.Matched.Get(); ok {
		actual, present := matched.Get()
		if !present || !history.BoundHolds(mb.Op, actual, mb.Target) {
			return &Refusal{Reason: reasons.AssertionFailed, Msg: fmt.Sprintf("matched_count %d does not satisfy %s %d", actual, mb.Op, mb.Target)}
		}
	}
	if cb, ok := ra.Changed.Get(); ok {
		actual, present := changed.Get()
		if !present || !history.BoundHolds(cb.Op, actual, cb.Target) {
			return &Refusal{Reason: reasons.AssertionFailed, Msg: fmt.Sprintf("changed_count %d does not satisfy %s %d", actual, cb.Op, cb.Target)}
		}
	}
	return nil
}

// ResolveAssert resolves a against p, cat (may be nil when only checking
// succeeded response counts without schema), and resolvedParams. It enforces
// axis applicability (INVALID_REQUEST), param lookup/omission
// (INVALID_REQUEST), static type checks (TYPE_MISMATCH), NULL/negative values
// (INVALID_VALUE), and cross-axis contradictions (INVALID_REQUEST when both
// fixed, INVALID_VALUE when either dynamic).
func ResolveAssert(p *syntax.Parsed, cat *Catalog, a history.Assert, resolvedParams []Value) (ResolvedAssert, error) {
	hasMatched, hasChanged := syntax.CountAxes(p.Statement)
	mb, hasMB := a.Matched.Get()
	cb, hasCB := a.Changed.Get()
	if hasMB && !hasMatched {
		return ResolvedAssert{}, refused(reasons.InvalidRequest, "the statement has a matched condition in assert, and has no matched_count")
	}
	if hasCB && !hasChanged {
		return ResolvedAssert{}, refused(reasons.InvalidRequest, "the statement has a changed condition in assert, and has no changed_count")
	}
	var expects map[string]paramExpect
	if cat != nil {
		expects = inferParamExpects(cat, p.Statement)
	}
	var out ResolvedAssert
	if hasMB {
		rb, err := resolveHistoryBound("matched", mb, p, expects, resolvedParams)
		if err != nil {
			return ResolvedAssert{}, err
		}
		out.Matched = opt.Some(rb)
	}
	if hasCB {
		rb, err := resolveHistoryBound("changed", cb, p, expects, resolvedParams)
		if err != nil {
			return ResolvedAssert{}, err
		}
		out.Changed = opt.Some(rb)
	}
	if rm, okM := out.Matched.Get(); okM && p.Statement.Kind() != statements.Insert {
		if rc, okC := out.Changed.Get(); okC {
			hasMaxM := rm.Op == history.AssertEq || rm.Op == history.AssertMax
			hasMinC := rc.Op == history.AssertEq || rc.Op == history.AssertMin
			if hasMaxM && hasMinC && rc.Target > rm.Target {
				reason := reasons.InvalidValue
				if !rm.Dynamic && !rc.Dynamic {
					reason = reasons.InvalidRequest
				}
				return ResolvedAssert{}, refused(reason, "assert requires changed_count to exceed matched_count, which cannot hold")
			}
		}
	}
	return out, nil
}

func resolveHistoryBound(axis string, b history.CountBound, p *syntax.Parsed, expects map[string]paramExpect, params []Value) (ResolvedBound, error) {
	if b.Target == nil {
		return ResolvedBound{}, refused(reasons.InvalidRequest, "assert %s bound has no target", axis)
	}
	return b.Match(history.BoundTargetCases[func() (ResolvedBound, error)]{
		Count: func(t history.CountTarget) func() (ResolvedBound, error) {
			return func() (ResolvedBound, error) {
				return ResolvedBound{Op: b.Op, Target: t.N}, nil
			}
		},
		Param: func(t history.ParamTarget) func() (ResolvedBound, error) {
			return func() (ResolvedBound, error) {
				n, err := resolveCountParam(axis, t.Name, false, p, expects, params)
				if err != nil {
					return ResolvedBound{}, err
				}
				return ResolvedBound{Op: b.Op, Target: n, Dynamic: true}, nil
			}
		},
		ParamLen: func(t history.ParamLenTarget) func() (ResolvedBound, error) {
			return func() (ResolvedBound, error) {
				n, err := resolveCountParam(axis, t.Name, true, p, expects, params)
				if err != nil {
					return ResolvedBound{}, err
				}
				return ResolvedBound{Op: b.Op, Target: n, Dynamic: true}, nil
			}
		},
	})()
}

func resolveCountParam(axis, name string, lenMode bool, p *syntax.Parsed, expects map[string]paramExpect, params []Value) (uint64, error) {
	if !slices.Contains(p.ParamNames, name) {
		return 0, refused(reasons.InvalidRequest, "the %s bound in assert names a parameter that the statement does not have", axis)
	}
	slot, ok := ParamIndex(name, len(params))
	if !ok || params[slot].IsOmitted() {
		return 0, refused(reasons.InvalidRequest, "the %s bound in assert uses parameter $%s, which the request omits", axis, name)
	}
	if exp, hasExp := expects[name]; hasExp && exp.known {
		k := exp.typ.NonNull().Kind()
		if !lenMode && k != types.Int64 && k != types.Uint64 {
			return 0, refused(reasons.TypeMismatch, "the parameter $%s in the %s bound of assert has type %s; a param target requires INT64 or UINT64", name, axis, exp.typ)
		}
		if lenMode && k != types.Array && k != types.Map {
			return 0, refused(reasons.TypeMismatch, "the parameter $%s in the %s bound of assert has type %s; a param_len target requires Array or Map", name, axis, exp.typ)
		}
	}
	v := params[slot]
	if v.IsNull() {
		return 0, refused(reasons.InvalidValue, "the parameter $%s in the %s bound of assert is NULL", name, axis)
	}
	if !lenMode {
		switch {
		case v.Int64 != nil:
			if *v.Int64 < 0 {
				return 0, refused(reasons.InvalidValue, "the parameter $%s in the %s bound of assert is negative", name, axis)
			}
			return uint64(*v.Int64), nil
		case v.Uint64 != nil:
			return *v.Uint64, nil
		default:
			return 0, refused(reasons.TypeMismatch, "the parameter $%s in the %s bound of assert is %s; a param target requires INT64 or UINT64", name, axis, KindOf(v))
		}
	}
	switch {
	case v.Array != nil:
		return uint64(len(*v.Array)), nil
	case v.Map != nil:
		return uint64(len(*v.Map)), nil
	default:
		return 0, refused(reasons.TypeMismatch, "the parameter $%s in the %s bound of assert is %s; a param_len target requires Array or Map", name, axis, KindOf(v))
	}
}

// inferParamExpects derives expected static parameter types from statement s
// against catalog cat for the SQL shapes used by step_params and CountBound.
func inferParamExpects(cat *Catalog, s syntax.Statement) map[string]paramExpect {
	out := map[string]paramExpect{}
	if cat == nil || s == nil {
		return out
	}
	record := func(e syntax.Expr, typ types.Type, exact bool) {
		prm, ok := e.(*syntax.Param)
		if !ok {
			return
		}
		cur, exists := out[prm.Name]
		if !exists || (exact && !cur.exact) {
			out[prm.Name] = paramExpect{typ: typ, known: true, exact: exact}
		}
	}
	colType := func(tbl *catalog.Table, e syntax.Expr) (types.Type, bool) {
		if tbl == nil {
			return types.Type{}, false
		}
		ref, ok := e.(*syntax.ColumnRef)
		if !ok || len(ref.Parts) == 0 {
			return types.Type{}, false
		}
		name := ref.Parts[len(ref.Parts)-1].Name
		if idx, ok := tbl.ColumnIndexByName(name); ok {
			return tbl.Columns[idx].Type, true
		}
		return types.Type{}, false
	}
	var walkQuery func(q *syntax.Query)
	var walkExpr func(tbl *catalog.Table, e syntax.Expr)
	walkExpr = func(tbl *catalog.Table, e syntax.Expr) {
		if e == nil {
			return
		}
		switch x := e.(type) {
		case *syntax.Optional:
			walkExpr(tbl, x.Cond)
		case *syntax.Chain:
			for _, term := range x.Terms {
				walkExpr(tbl, term)
			}
		case *syntax.Unary:
			walkExpr(tbl, x.X)
		case *syntax.IsNull:
			walkExpr(tbl, x.X)
		case *syntax.Cast:
			if t, ok := resolveSyntaxType(cat, x.Type); ok {
				record(x.X, t, true)
			}
			walkExpr(tbl, x.X)
		case *syntax.Binary:
			if t, ok := colType(tbl, x.L); ok {
				record(x.R, t, false)
			} else if t, ok := colType(tbl, x.R); ok {
				record(x.L, t, false)
			}
			walkExpr(tbl, x.L)
			walkExpr(tbl, x.R)
		case *syntax.Between:
			if t, ok := colType(tbl, x.X); ok {
				record(x.Low, t, false)
				record(x.High, t, false)
			}
			walkExpr(tbl, x.X)
			walkExpr(tbl, x.Low)
			walkExpr(tbl, x.High)
		case *syntax.In:
			if t, ok := colType(tbl, x.X); ok {
				for _, item := range x.List {
					record(item, t, false)
				}
			}
			if x.Query != nil {
				walkQuery(x.Query)
			}
			walkExpr(tbl, x.X)
		case *syntax.Call:
			if x.Name != nil && x.Name.Name == "has" && len(x.Args) == 2 {
				if t, ok := colType(tbl, x.Args[1]); ok {
					if arr, err := types.ArrayOf(t.NonNull()); err == nil {
						record(x.Args[0], arr, false)
					}
				}
			}
			for _, arg := range x.Args {
				walkExpr(tbl, arg)
			}
			walkExpr(tbl, x.Filter)
		case *syntax.Exists:
			walkQuery(x.Query)
		case *syntax.Subquery:
			walkQuery(x.Query)
		case *syntax.ArrayQuery:
			walkQuery(x.Query)
		}
	}
	walkQuery = func(q *syntax.Query) {
		if q == nil {
			return
		}
		for _, cte := range q.With {
			walkQuery(cte.Query)
		}
		for _, sel := range q.Selects {
			var tbl *catalog.Table
			if sel.From != nil {
				if tn, ok := sel.From.First.(*syntax.TableName); ok && tn.Name != nil {
					tbl, _ = cat.Table(tn.Name.Name.Name)
				}
			}
			for _, it := range sel.Items {
				walkExpr(tbl, it.Expr)
			}
			walkExpr(tbl, sel.Where)
			walkExpr(tbl, sel.Having)
		}
		if q.OrderSwitch != nil {
			record(q.OrderSwitch.Param, types.Of(types.String), false)
		}
	}
	switch st := s.(type) {
	case *syntax.Query:
		walkQuery(st)
	case *syntax.Insert:
		if st.Table == nil {
			break
		}
		tbl, ok := cat.Table(st.Table.Name.Name)
		if !ok {
			break
		}
		for _, row := range st.Values {
			for k, expr := range row {
				colIdx := k
				if len(st.Columns) > 0 && k < len(st.Columns) {
					var found bool
					colIdx, found = tbl.ColumnIndexByName(st.Columns[k].Name)
					if !found {
						continue
					}
				}
				if colIdx < len(tbl.Columns) {
					record(expr, tbl.Columns[colIdx].Type, false)
				}
				walkExpr(tbl, expr)
			}
		}
		walkQuery(st.Query)
	case *syntax.Update:
		tbl, _ := cat.Table(st.Table.Name.Name)
		for _, a := range st.Set {
			if tbl != nil && a.Column != nil {
				if colIdx, ok := tbl.ColumnIndexByName(a.Column.Name); ok {
					record(a.Value, tbl.Columns[colIdx].Type, false)
				}
			}
			walkExpr(tbl, a.Value)
		}
		walkExpr(tbl, st.Where)
	case *syntax.Delete:
		if st.Table == nil {
			break
		}
		tbl, _ := cat.Table(st.Table.Name.Name)
		walkExpr(tbl, st.Where)
	}
	return out
}

func resolveSyntaxType(cat *Catalog, t *syntax.Type) (types.Type, bool) {
	if t == nil {
		return types.Type{}, false
	}
	switch t.Kind {
	case syntax.TypeNullable:
		elem, ok := resolveSyntaxType(cat, t.Elem)
		if !ok {
			return types.Type{}, false
		}
		n, err := types.NullableOf(elem)
		return n, err == nil
	case syntax.TypeBool:
		return types.Of(types.Bool), true
	case syntax.TypeInt64:
		return types.Of(types.Int64), true
	case syntax.TypeUint64:
		return types.Of(types.Uint64), true
	case syntax.TypeDecimal:
		d, err := types.DecimalOf(t.Precision, t.Scale)
		return d, err == nil
	case syntax.TypeFloat64:
		return types.Of(types.Float64), true
	case syntax.TypeString:
		return types.Of(types.String), true
	case syntax.TypeBytes:
		return types.Of(types.Bytes), true
	case syntax.TypeUUID:
		return types.Of(types.UUID), true
	case syntax.TypeTimestamp:
		return types.Of(types.Timestamp), true
	case syntax.TypeDate:
		return types.Of(types.Date), true
	case syntax.TypeInterval:
		return types.Of(types.Interval), true
	case syntax.TypeJSON:
		return types.Of(types.JSON), true
	case syntax.TypeArray:
		elem, ok := resolveSyntaxType(cat, t.Elem)
		if !ok {
			return types.Type{}, false
		}
		arr, err := types.ArrayOf(elem)
		return arr, err == nil
	case syntax.TypeMap:
		k, okK := resolveSyntaxType(cat, t.Key)
		v, okV := resolveSyntaxType(cat, t.Elem)
		if !okK || !okV {
			return types.Type{}, false
		}
		mt, err := types.MapOf(k, v)
		return mt, err == nil
	case syntax.TypeStruct:
		fields := make([]types.Field, len(t.Fields))
		for i, f := range t.Fields {
			ft, ok := resolveSyntaxType(cat, f.Type)
			if !ok {
				return types.Type{}, false
			}
			fields[i] = types.Field{Name: f.Name.Name, Type: ft}
		}
		st, err := types.StructOf(fields)
		return st, err == nil
	case syntax.TypeNamed:
		if cat == nil || t.Name == nil {
			return types.Type{}, false
		}
		nt, ok := cat.Type(t.Name.Name.Name)
		if !ok {
			return types.Type{}, false
		}
		return types.NominalOf(types.NominalTarget{
			ID:       uint64(nt.ID),
			Schema:   "public",
			Name:     t.Name.Name.Name,
			IsTenant: nt.IsTenant,
		}, nt.Base), true
	}
	return types.Type{}, false
}
