package bind

import (
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/opkernel"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// An expression runs a subquery through its Env: the expression of a
// subquery holds its Subquery, and its evaluation calls Env.Queries.Run with
// the row and the Env of the evaluation. So a subquery runs where the order
// of the evaluation of its expression reaches it, and reads the row of that
// evaluation as the row of the level that encloses it.
//
// A subquery that reads no row outside itself, and is not Volatile, gives
// the same rows at each run in a statement. Its expression computes what it
// needs from the first run, and the statement keeps that through
// Keep: the answer of EXISTS, the value of a subquery that gives
// one value, and the set of the values of IN. Another subquery runs again at
// each evaluation of its expression, for the row of the evaluation. No
// expression turns a subquery into a join.

// SubqueryMeta holds the planner- and executor-visible metadata of a subquery
// without exposing its bound *Query.
type SubqueryMeta struct {
	// Index is the index of the subquery in the subqueries of its
	// statement.
	Index int
	// Deps is what the query reads outside itself, as the Deps of an
	// expression of the query level that holds the subquery: the columns of
	// that level, and of the levels that enclose it. The expression of the
	// subquery reads them.
	Deps Deps
	// Slots holds the slots of the row of the query level that holds the
	// subquery whose columns the query reads, in increasing order. Opaque
	// is true when the query reads that row in another way too, through a
	// LINK or from the row of a group, so that Slots does not hold each
	// slot whose value its result depends on.
	Slots  []int
	Opaque bool
	// Volatile is true when an expression of the query is Volatile. The
	// expression of the subquery is then Volatile too.
	Volatile bool
	// Holds is true when the expression keeps each row of a run of the
	// subquery until the run ends, as ARRAY(<query>) does: the run then
	// holds each row that it gives in the working memory of the statement.
	Holds bool
	// Optional is true when each place that runs the subquery is inside an
	// OPTIONAL item: a run that omits the items does not run it.
	Optional bool
}

// Fixed reports whether each run of the subquery in a statement gives the same
// rows: it reads no row outside itself and is not Volatile.
func (m SubqueryMeta) Fixed() bool { return m.Deps.None() && !m.Volatile }

// Ref returns the SubqueryRef of m for QueryRunner.Run.
func (m SubqueryMeta) Ref() SubqueryRef { return SubqueryRef{Index: m.Index, Holds: m.Holds} }

// BoundSubquery pairs a subquery's metadata with its bound *Query. Only bind
// and plan.nested consume Query; sql/exec receives SubqueryRef and planned nodes.
type BoundSubquery struct {
	Meta  SubqueryMeta
	Query *Query
}

// gate is a place of a statement that runs a subquery or reads a path. in
// is the subquery whose text has the place, or nil for a place outside
// every subquery. optional is true when the place is inside an OPTIONAL
// item of the text.
type gate struct {
	in       *BoundSubquery
	optional bool
}

// gateOf returns the place that the binder checks.
func gateOf(ec exprCtx) gate { return gate{in: ec.in, optional: ec.optional.IsSome()} }

// prune drops the subqueries and the paths of out that no place of the
// statement runs, and gives the others their Index in the order in which the
// binder met them. A place runs when it is outside every subquery, or in a
// subquery that a place runs. The subquery of a query of WITH that no item of
// FROM names has no gate, so no place runs it, or the subqueries and the
// paths inside it.
func (g *passGates) prune(out *stmtOutput) {
	memo := map[*BoundSubquery]bool{}
	var runs func(gs []gate) bool
	run := func(q *BoundSubquery) bool {
		v, ok := memo[q]
		if !ok {
			v = runs(g.subqueryGates[q])
			memo[q] = v
		}
		return v
	}
	runs = func(gs []gate) bool {
		return slices.ContainsFunc(gs, func(gt gate) bool { return gt.in == nil || run(gt.in) })
	}
	out.subqueries = slices.DeleteFunc(out.subqueries, func(q *BoundSubquery) bool { return !run(q) })
	for i, q := range out.subqueries {
		q.Meta.Index = i
	}
	out.paths = slices.DeleteFunc(out.paths, func(p *Path) bool { return !runs(g.pathGates[p]) })
	for i, p := range out.paths {
		p.Index = i
	}
}

// resolveOptional sets Optional of each subquery and of each path of out,
// after prune: a place runs only under an OPTIONAL item when it is inside
// one, or when its subquery runs only under such items. A place in a subquery
// that prune dropped runs nothing.
func (g *passGates) resolveOptional(out *stmtOutput) {
	live := make(map[*BoundSubquery]bool, len(out.subqueries))
	for _, q := range out.subqueries {
		live[q] = true
	}
	memo := map[*BoundSubquery]bool{}
	var gated func(gs []gate) bool
	optional := func(q *BoundSubquery) bool {
		v, ok := memo[q]
		if !ok {
			v = gated(g.subqueryGates[q])
			memo[q] = v
		}
		return v
	}
	gated = func(gs []gate) bool {
		seen := false
		for _, gt := range gs {
			if gt.in != nil && !live[gt.in] {
				continue
			}
			if !gt.optional && (gt.in == nil || !optional(gt.in)) {
				return false
			}
			seen = true
		}
		return seen
	}
	for _, q := range out.subqueries {
		q.Meta.Optional = optional(q)
	}
	for _, p := range out.paths {
		p.Optional = gated(g.pathGates[p])
	}
}

// UsedType is a nominal type referenced directly by a statement (such as in
// CAST or FROM unnest).
type UsedType struct {
	ID        catalog.ObjectID
	Schema    string
	Name      string
	NameIdent dberr.Ident
}

// UsedLink is a LINK of a table, a Stream, or a Queue traversed by a
// statement. TableID is the object of the LINK.
type UsedLink struct {
	TableID catalog.ObjectID
	LinkID  catalog.LinkID
	// Table is the name of the object of the link, with its namespace.
	Table     string
	LinkName  string
	NameIdent dberr.Ident
}

// Nested holds the subqueries, paths, used nominal types, and used links of a
// statement.
type Nested struct {
	// Subqueries are the subqueries of the statement, at every depth. A
	// subquery comes before the subqueries inside it.
	Subqueries []*BoundSubquery
	// Paths are the paths of the statement, at every depth, by their Index.
	Paths []*Path
	// Types are the nominal types referenced directly by expressions or unnest.
	Types []UsedType
	// Links are the table-level LINKs traversed by expressions in the statement.
	Links []UsedLink
}

// nest keeps the subqueries, paths, used nominal types, and used links
// produced by prepare for statements that accept nested state.
func (n *Nested) nest(prepare func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink)) {
	n.Subqueries, n.Paths, n.Types, n.Links = prepare()
}

// subquery binds the query q inside an expression of the scope sc, and adds
// it to the subqueries of the statement. The query reads the columns of sc
// and of the levels that enclose it by their names, after the columns of
// its own FROM.
func (b queryBinder) subquery(q *syntax.Query, sc *scope) (*BoundSubquery, error) {
	return b.subqueryWithInTarget(q, sc, types.Type{})
}

// subqueryWithInTarget binds the query q of X IN (<query>) as subquery
// does, where target is the static type of X when X was compiled before
// the query, and the zero Type otherwise.
func (b queryBinder) subqueryWithInTarget(q *syntax.Query, sc *scope, target types.Type) (*BoundSubquery, error) {
	sq, err := b.bindSubquery(q, sc, target)
	if err != nil {
		return nil, err
	}
	b.s.pass.runs(sq, b.s.ec)
	return sq, nil
}

// runs records that the place that ec represents runs the subquery sq: the
// place is a gate of sq, and the subquery that holds the place is Volatile
// when sq is.
func (g *passGates) runs(sq *BoundSubquery, ec exprCtx) {
	if g.subqueryGates == nil {
		g.subqueryGates = map[*BoundSubquery][]gate{}
	}
	g.subqueryGates[sq] = append(g.subqueryGates[sq], gateOf(ec))
	if sq.Meta.Volatile && ec.in != nil {
		ec.in.Meta.Volatile = true
	}
}

// bindSubquery binds the query q in the scope sc as a subquery of the
// statement that no place runs yet, as subqueryWithInTarget does.
func (b queryBinder) bindSubquery(q *syntax.Query, sc *scope, target types.Type) (*BoundSubquery, error) {
	if err := b.s.ec.rule.subquery(q.At); err != nil {
		return nil, err
	}
	sq := &BoundSubquery{}
	b.s.out.subqueries = append(b.s.out.subqueries, sq)
	subB := b
	subB.s.ec.in = sq
	inner := newScope(sc)
	if target.NonNull().Complete() {
		subB.s.ec.inTarget = inTarget{at: inner.level, t: target}
	}
	bound, err := subB.bindQuery(q, inner)
	if err != nil {
		return nil, err
	}
	sq.Query, sq.Meta.Deps = bound, inner.level.outer
	sq.Meta.Slots, sq.Meta.Opaque = slices.Sorted(maps.Keys(inner.level.slots)), inner.level.opaque
	return sq, nil
}

// expr returns the expression of the type typ that eval evaluates from the
// subquery q and the operands xs, as newExpr does. It reads the rows that q
// reads outside itself too, and is Volatile when q is. Every expression
// that runs a subquery comes from expr. It has no Operands: its evaluation
// reads the row of its query level through q too, beyond its operands.
func (q *BoundSubquery) expr(typ types.Type, eval evalFunc, xs ...*Expr) *Expr {
	x := newExpr(typ, eval, xs...)
	x.operands = nil
	x.Deps = x.Deps.and(q.Meta.Deps)
	x.Volatile = x.Volatile || q.Meta.Volatile
	x.Queries = true
	return x
}

// Fixed reports whether each run of q in a statement gives the same rows:
// q reads no row outside itself, and is not Volatile.
func (q *BoundSubquery) Fixed() bool { return q.Meta.Fixed() }

// Ref returns the SubqueryRef of q for QueryRunner.Run.
func (q *BoundSubquery) Ref() SubqueryRef { return q.Meta.Ref() }

// keep returns what build gives for the subquery q in the environment env.
// For a fixed q, it is what the statement keeps: build runs at the first
// evaluation, and hold counts the rows that its result holds until the
// statement ends. For another q, build runs at each evaluation, and its
// result holds nothing after it, so hold counts nothing.
func keep[R any](q *BoundSubquery, slot SubquerySlot[R], env *Env, build func(hold func(size int) error) (R, error)) (R, error) {
	if !q.Fixed() {
		return build(func(int) error { return nil })
	}
	return Keep(env.Queries.SubqueryCache(), slot, build)
}

// oneColumn returns the column of the subquery q, which what names, and
// which is at the offset at. A query with another number of columns fails
// with TYPE_MISMATCH: its rows are not values of one type.
func oneColumn(q *BoundSubquery, what dberr.Msg, at int) (Column, error) {
	if n := len(q.Query.Columns); n != 1 {
		return Column{}, typerule.Mismatch(at, dberr.Sprintf("%s has one column, and this subquery has %d", what, n))
	}
	return q.Query.Columns[0], nil
}

// compileExistsTerm checks EXISTS (subquery) in the scope sc and returns the
// expression together with its pure semi-join candidate maker. EXISTS is TRUE
// when the subquery has a row, and FALSE otherwise: it is never NULL. The
// subquery stops at its first row, and can have any number of columns. It has
// ExistsForm, and a semi-join reads its rows when the check of WHERE makes
// one (semijoin.go).
func (b queryBinder) compileExistsTerm(e *syntax.Exists, sc *scope) (*Expr, semiMaker, error) {
	q, err := b.subquery(e.Query, sc)
	if err != nil {
		return nil, nil, err
	}
	if isPositiveIntLiteral(e.Query.Limit) {
		b.s.pass.markExistsPosLitLimit(q)
	}
	var x *Expr
	x = q.expr(types.Of(types.Bool), func(row []types.Value, env *Env) (types.Value, error) {
		if sj, ok := x.Semi().Get(); ok {
			return sj.eval(row, env)
		}
		found, err := keep(q, BoolSlot(q.Ref()), env, func(func(int) error) (bool, error) {
			found := false
			err := env.Queries.Run(q.Ref(), row, env, func([]types.Value, int) (bool, error) {
				found = true
				return false, nil
			})
			return found, err
		})
		if err != nil {
			return types.Value{}, err
		}
		return types.BoolValue(found), nil
	})
	x.form = ExistsForm{}
	cross := b.s.ec.cross
	makeSemi := func() (semiDraft, bool) { return planSemiExists(cross, q, sc) }
	return x, makeSemi, nil
}

// columnsStruct constructs Struct(<col> <T>, ...) from a multi-column query's
// output columns, requiring non-empty unique column names (INVALID_REQUEST)
// and enforcing MaxFields and MaxDepth via types.StructOf (INVALID_VALUE).
func columnsStruct(cols []Column, colIDs []dberr.Ident, what dberr.Msg, at int) (types.Type, error) {
	fields := make([]types.Field, len(cols))
	names := make(map[string]bool, len(cols))
	for i, c := range cols {
		switch {
		case c.Name == "":
			return types.Type{}, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the column %d of the query of %s at the offset %d has no name, and a query of two or more columns builds a Struct whose fields are its columns; give the column a name with AS", i+1, what, at))
		case names[c.Name]:
			return types.Type{}, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("two columns of the query of %s at the offset %d have the name %s, and they are fields of one Struct; give one of them another name with AS", what, at, colIDs[i]))
		}
		names[c.Name] = true
		fields[i] = types.Field{Name: c.Name, Type: c.Type}
	}
	return types.StructOf(fields)
}

// compileScalarQuery checks a subquery that gives one value, in the scope sc.
// A 1-column query of type T returns typerule.OrNone(T) (NULL on 0 rows; the value on
// 1 row). A 2+-column query returns Nullable(Struct(...))
// (NULL on 0 rows; a Struct of all columns on 1 row, charged against
// computed_value and statement_memory). A second row fails with
// VALUE_OUT_OF_RANGE.
func (b queryBinder) compileScalarQuery(e *syntax.Subquery, sc *scope) (*Expr, error) {
	q, err := b.subquery(e.Query, sc)
	if err != nil {
		return nil, err
	}
	cols := q.Query.Columns
	one := len(cols) == 1
	var typ types.Type
	if one {
		typ = typerule.OrNone(cols[0].Type)
	} else {
		st, err := columnsStruct(cols, q.Query.colIDs, dberr.Sprintf("a scalar subquery"), e.At)
		if err != nil {
			return nil, err
		}
		typ, err = types.NullableOf(st)
		if err != nil {
			return nil, err
		}
	}
	if !one {
		q.Meta.Holds = !q.Fixed()
	}
	x := q.expr(typ, func(row []types.Value, env *Env) (types.Value, error) {
		return keep(q, ValueSlot(q.Ref()), env, func(hold func(int) error) (types.Value, error) {
			v, rows := types.Null(), 0
			err := env.Queries.Run(q.Ref(), row, env, func(r []types.Value, _ int) (bool, error) {
				if rows++; rows > 1 {
					return false, dberr.New(reasons.ValueOutOfRange, fmt.Sprintf("the subquery at the offset %d returns more than one row, and a subquery that gives one value returns at most one", e.Query.At))
				}
				if one {
					v = r[0]
					return true, nil
				}
				v = types.StructValue(slices.Clone(r))
				if err := opkernel.CheckComputed(env.Work, account.ValueMemorySize(v), dberr.Sprintf("a scalar subquery"), e.Query.At); err != nil {
					return false, err
				}
				return true, nil
			})
			if err == nil && rows == 1 {
				err = hold(account.ValueMemorySize(v))
			}
			return v, err
		})
	})
	x.form = SubqueryForm{Query: q}
	return x, nil
}

// compileInQueryTerm checks X [NOT] IN (subquery) in the scope sc and returns
// the expression together with its pure semi-join candidate maker (nil for
// NOT IN). The subquery has one column, whose values compare with X as the
// operands of =, and IN follows the rule of IN with a list of those values:
// TRUE when X = a value is TRUE, else UNKNOWN when X = a value is UNKNOWN,
// and FALSE otherwise, also when the subquery has no row. NOT IN is its
// negation. X is checked first unless it is a literal, which takes the type
// of the column. The expression evaluates X, and then runs the subquery.
//
// A fixed subquery gives the set of its values, which the statement keeps,
// and IN looks X up in it. Another subquery runs at each evaluation, and
// stops at the first value that X equals. A semi-join of IN that the
// statement probes lazily runs its Probe instead (semijoin.go).
func (b queryBinder) compileInQueryTerm(e *syntax.In, sc *scope) (*Expr, semiMaker, error) {
	name := inOpName(e.Not)
	eb := exprBinder(b)
	var x *Expr
	var err error
	if typerule.RankOf(e.X) == typerule.OwnType {
		if x, err = eb.compile(e.X, sc); err != nil {
			return nil, nil, err
		}
	}
	var inTarget types.Type
	if x != nil {
		inTarget = x.typ
	}
	q, err := b.subqueryWithInTarget(e.Query, sc, inTarget)
	if err != nil {
		return nil, nil, err
	}
	col, err := oneColumn(q, dberr.Sprintf("the subquery of %s", name), e.Query.At)
	if err != nil {
		return nil, nil, err
	}
	if x == nil {
		if x, err = eb.compileAs(e.X, sc, typerule.Expect{T: col.Type, Compare: true}); err != nil {
			return nil, nil, err
		}
	}
	if !typerule.Alike(x.typ, col.Type) {
		return nil, nil, typerule.Mismatch(e.Query.At, dberr.Sprintf("%s compares values of the types %s and %s", name, dberr.IdentOf(x.typ), dberr.IdentOf(col.Type)))
	}
	var in *Expr
	in = q.expr(typerule.Scalar(types.Bool, typerule.HoldsNull(x.typ) || typerule.HoldsNull(col.Type)), func(row []types.Value, env *Env) (types.Value, error) {
		if lazy, err := in.lazySemi(env); err != nil || lazy {
			if err != nil {
				return types.Value{}, err
			}
			sj, _ := in.Semi().Get()
			return sj.eval(row, env)
		}
		a, err := x.eval(row, env)
		if err != nil {
			return types.Value{}, err
		}
		t, err := q.in(a, row, env)
		if err != nil {
			return types.Value{}, err
		}
		if e.Not {
			t = opkernel.Not(t)
		}
		return opkernel.TruthValue(t), nil
	}, x)
	var makeSemi semiMaker
	if !e.Not {
		in.form = InQueryForm{X: x, Query: q}
		cross := b.s.ec.cross
		makeSemi = func() (semiDraft, bool) { return planSemiIn(cross, []*Expr{x}, q, sc) }
	}
	return in, makeSemi, nil
}

// in returns a IN the values of the rows of the subquery q, which runs for
// the row row in env. A fixed q gives the set of its values, which the
// statement keeps, and in looks a up in it. Another q runs at each call, and
// stops at the first value that a equals.
func (q *BoundSubquery) in(a types.Value, row []types.Value, env *Env) (types.Truth, error) {
	if !q.Fixed() {
		return inRows(q, a, row, env)
	}
	set, err := keep(q, valueSetSlot(q.Ref()), env, func(hold func(int) error) (*valueSet, error) { return collectValues(q, row, env, hold) })
	if err != nil {
		return types.Unknown, err
	}
	return set.in(a, env)
}

// rowValue returns the value of the row r of the subquery q for IN: the
// value of its column, or the tuple of the values of its columns for a
// query of more columns.
func (q *BoundSubquery) rowValue(r []types.Value) types.Value {
	if len(q.Query.Columns) == 1 {
		return r[0]
	}
	return tupleValue(slices.Clone(r))
}

// Values returns the values of the rows of the subquery of x, an expression
// of the form InQueryForm or TupleInQueryForm whose subquery is Fixed, that
// can equal a value, a tuple for TupleInQueryForm:
// the values that are not NULL and hold no NULL. The subquery runs once in
// the statement, as the evaluation of x runs it: the statement keeps the
// set of its values, and Values and x share it. Values fails with the error
// of the run.
func (x *Expr) Values(env *Env) ([]types.Value, error) {
	vs, _, err := x.ValuesWithNull(env)
	return vs, err
}

// ValuesWithNull returns the non-NULL values of the Fixed subquery of x (as
// Values does) and whether the subquery produced a NULL value.
func (x *Expr) ValuesWithNull(env *Env) ([]types.Value, bool, error) {
	q := MatchExprForm(x.Form(), ExprFormCases[*BoundSubquery]{
		InQuery:      func(f InQueryForm) *BoundSubquery { return f.Query },
		TupleInQuery: func(f TupleInQueryForm) *BoundSubquery { return f.Query },
		Subquery:     func(f SubqueryForm) *BoundSubquery { return f.Query },
		Exists:       func(ExistsForm) *BoundSubquery { return nil },
		Other:        func(OtherForm) *BoundSubquery { return nil },
		Compare:      func(CompareForm) *BoundSubquery { return nil },
		And:          func(AndForm) *BoundSubquery { return nil },
		Or:           func(OrForm) *BoundSubquery { return nil },
		Not:          func(NotForm) *BoundSubquery { return nil },
		Between:      func(BetweenForm) *BoundSubquery { return nil },
		In:           func(InForm) *BoundSubquery { return nil },
		IsNull:       func(IsNullForm) *BoundSubquery { return nil },
		Negated:      func(NegatedForm) *BoundSubquery { return nil },
		Has:          func(HasForm) *BoundSubquery { return nil },
		Optional:     func(OptionalForm) *BoundSubquery { return nil },
		TupleIn:      func(TupleInForm) *BoundSubquery { return nil },
		Const:        func(ConstLeaf) *BoundSubquery { return nil },
		Param:        func(ParamLeaf) *BoundSubquery { return nil },
	})
	if q == nil {
		return nil, false, dberr.Internal(fmt.Errorf("bind: ValuesWithNull called on expression form %T without a subquery", x.Form()))
	}
	set, err := keep(q, valueSetSlot(q.Ref()), env, func(hold func(int) error) (*valueSet, error) { return collectValues(q, nil, env, hold) })
	if err != nil {
		return nil, false, err
	}
	vs := make([]types.Value, 0, len(set.values))
	for _, v := range set.values {
		if !holdsNullValue(v) {
			vs = append(vs, v)
		}
	}
	return vs, set.null, nil
}

// compileArrayQuery checks ARRAY(<query>) in the scope sc: the Array of the
// rows of the query, in their order. A query of one column of the type T
// gives Array(T), and T must be a type of an element of an Array: a type
// that is not Nullable, an Array, or JSON fails with TYPE_MISMATCH. A query
// of more columns gives an Array of Structs, whose fields are the columns,
// with their names and types: a column without a name, and two columns of
// one name, fail with INVALID_REQUEST. A query with no row gives the empty
// Array.
//
// The Array is a value that the expression computes, so it fails with
// SIZE_LIMIT_EXCEEDED over the limit of such a value. Its rows count in the
// working memory of the statement while it builds them, by the size of
// their values, as the rows of DISTINCT do: the run of the subquery holds
// them until it ends, and a Fixed subquery, whose Array the statement
// keeps, holds them until the statement ends.
func (b queryBinder) compileArrayQuery(e *syntax.ArrayQuery, sc *scope) (*Expr, error) {
	q, err := b.subquery(e.Query, sc)
	if err != nil {
		return nil, err
	}
	b.s.pass.markArrayQuery(q, e.At)
	cols := q.Query.Columns
	elem := cols[0].Type
	if len(cols) == 1 {
		if err := types.CheckElement(elem); err != nil {
			return nil, typerule.Mismatch(e.Query.At, dberr.Sprintf("ARRAY(<query>) of one column is an Array of the values of the column, and an Array has no element of the type %s", dberr.IdentOf(elem)))
		}
	} else {
		if elem, err = columnsStruct(cols, q.Query.colIDs, dberr.Sprintf("ARRAY(<query>)"), e.At); err != nil {
			return nil, err
		}
	}
	typ, err := types.ArrayOf(elem)
	if err != nil {
		return nil, err
	}
	q.Meta.Holds = !q.Fixed()
	one := len(cols) == 1
	x := q.expr(typ, func(row []types.Value, env *Env) (types.Value, error) {
		return keep(q, ValueSlot(q.Ref()), env, func(hold func(int) error) (types.Value, error) {
			var elems []types.Value
			size := account.ValueSlotBytes
			err := env.Queries.Run(q.Ref(), row, env, func(r []types.Value, _ int) (bool, error) {
				// The run of a subquery that is not fixed counts the row
				// itself, and hold counts nothing.
				if q.Fixed() {
					if err := hold(account.ValuesMemorySize(r)); err != nil {
						return false, err
					}
				}
				v := r[0]
				if !one {
					v = types.StructValue(r)
				}
				size += account.ValueMemorySize(v)
				if err := opkernel.CheckComputed(env.Work, size, dberr.Sprintf("ARRAY(<query>)"), e.At); err != nil {
					return false, err
				}
				elems = append(elems, v)
				return true, nil
			})
			if err != nil {
				return types.Value{}, err
			}
			v := types.ArrayValue(elems)
			return v, opkernel.CheckComputed(env.Work, account.ValueMemorySize(v), dberr.Sprintf("ARRAY(<query>)"), e.At)
		})
	})
	x.form = SubqueryForm{Query: q}
	return x, nil
}

// inRows runs the subquery q for the row row in env, and returns a IN the
// values of its rows, as valueSet.in does. It stops at the first value that
// a equals, and at the first row when a is NULL, as the result is then
// known.
func inRows(q *BoundSubquery, a types.Value, row []types.Value, env *Env) (types.Truth, error) {
	t := types.False
	err := env.Queries.Run(q.Ref(), row, env, func(r []types.Value, _ int) (bool, error) {
		v := q.rowValue(r)
		if err := env.Step(a.Len() + v.Len()); err != nil {
			return false, err
		}
		switch types.Eq(a, v) {
		case types.True:
			t = types.True
			return false, nil
		case types.Unknown:
			t = types.Unknown
			return !a.IsNull(), nil
		case types.False:
		}
		return true, nil
	})
	return t, err
}

// valueSet is the set of the values of the rows of a subquery. It holds
// each value once, as types.Identical finds them equal: a value = such a
// value has the result of a = the other. A value that names a row with its
// tenant ID, and the same key without one, are two values of the set: a
// value of another tenant equals the second alone.
//
// a = v is UNKNOWN, and not FALSE, only for a value v that holds NULL, or
// when a holds NULL. The set keeps each value v that holds NULL apart, so
// that IN compares a without NULL only with them after the lookup of a
// misses: a Struct v, as a tuple is, by the set of its fields that hold
// NULL, and by the hash of its other fields, which hold no NULL, so that IN
// compares a only with the values v whose other fields equal those of a.
// Each such v keeps its own fields: (1, NULL) and (NULL, 2) are two values,
// and (1, 9) = (1, NULL) is UNKNOWN while (5, 9) = (1, NULL) is FALSE.
type valueSet struct {
	// null is true when the set has NULL.
	null bool
	// values holds the values that are not NULL, and byHash the positions
	// of the values of each hash.
	values []types.Value
	byHash map[uint64][]int
	// partial holds the values that hold NULL in an element or a value of
	// a Map, and are not Structs.
	partial []types.Value
	// nullFields holds the Struct values that hold NULL in a field, by the
	// fields that hold NULL.
	nullFields []*nullFields
}

// nullFields holds the Struct values of a valueSet whose fields at the
// places of null hold NULL, and whose other fields hold no NULL: their
// positions in the values of the set, by the hash of their other fields.
type nullFields struct {
	null   []bool
	byHash map[uint64][]int
}

// fieldsHoldingNull returns, for the Struct value v, whether each field of
// v holds NULL.
func fieldsHoldingNull(v types.Value) []bool {
	fs := v.Fields()
	null := make([]bool, len(fs))
	for i, f := range fs {
		null[i] = holdsNullValue(f)
	}
	return null
}

// hashOthers returns the hash of the fields of the Struct value v that are
// not at the places of null.
func hashOthers(v types.Value, null []bool) uint64 {
	fs := v.Fields()
	others := make([]types.Value, 0, len(fs))
	for i, f := range fs {
		if !null[i] {
			others = append(others, f)
		}
	}
	return hashOf(types.StructValue(others))
}

// collectValues runs the subquery q for the row row in env, and returns the
// set of the values of its rows. It counts each unique value that the set
// holds with hold, using HashEntryOverhead + ValueMemorySize.
func collectValues(q *BoundSubquery, row []types.Value, env *Env, hold func(int) error) (*valueSet, error) {
	s := &valueSet{byHash: map[uint64][]int{}}
	err := env.Queries.Run(q.Ref(), row, env, func(r []types.Value, _ int) (bool, error) {
		v := q.rowValue(r)
		var h uint64
		if v.IsNull() {
			if s.null {
				return true, nil
			}
		} else {
			h = hashOf(v)
			if found, err := s.has(v, h, types.Identical, env); err != nil || found {
				return err == nil, err
			}
		}
		if err := hold(account.HashEntryOverhead + account.ValueMemorySize(v)); err != nil {
			return false, err
		}
		s.add(v, h)
		return true, nil
	})
	return s, err
}

// add adds the value v, whose hash is h, to s, which does not have it.
func (s *valueSet) add(v types.Value, h uint64) {
	if v.IsNull() {
		s.null = true
		return
	}
	at := len(s.values)
	s.byHash[h] = append(s.byHash[h], at)
	s.values = append(s.values, v)
	if !holdsNullValue(v) {
		return
	}
	if v.Kind() != types.Struct {
		s.partial = append(s.partial, v)
		return
	}
	null := fieldsHoldingNull(v)
	i := slices.IndexFunc(s.nullFields, func(g *nullFields) bool { return slices.Equal(g.null, null) })
	if i < 0 {
		i = len(s.nullFields)
		s.nullFields = append(s.nullFields, &nullFields{null: null, byHash: map[uint64][]int{}})
	}
	g := s.nullFields[i]
	oh := hashOthers(v, null)
	g.byHash[oh] = append(g.byHash[oh], at)
}

// has reports whether s has a value that equal finds equal to v, whose
// hash is h. It counts each comparison in the account of env, and stops
// with its error.
func (s *valueSet) has(v types.Value, h uint64, equal func(a, b types.Value) bool, env *Env) (bool, error) {
	for _, i := range s.byHash[h] {
		if err := env.Work.Pass(v.Len()); err != nil {
			return false, err
		}
		if equal(s.values[i], v) {
			return true, nil
		}
	}
	return false, nil
}

// in returns a IN the values of s in the three-valued logic. a = v is TRUE
// only when a and v are equal and hold no NULL, so in looks a up by its
// hash. a = v is UNKNOWN only when a or v is NULL or holds NULL, so in
// compares a without NULL only with the values that hold NULL, and with a
// Struct value only when its fields without NULL equal those of a. It
// counts each comparison in the account of env.
func (s *valueSet) in(a types.Value, env *Env) (types.Truth, error) {
	switch {
	case len(s.values) == 0 && !s.null:
		return types.False, nil
	case a.IsNull():
		return types.Unknown, nil
	}
	if err := env.Step(a.Len()); err != nil {
		return types.Unknown, err
	}
	if holdsNullValue(a) {
		if s.null {
			return types.Unknown, nil
		}
		return s.unknownIn(a, s.values, env)
	}
	found, err := s.has(a, hashOf(a), types.Equal, env)
	switch {
	case err != nil:
		return types.Unknown, err
	case found:
		return types.True, nil
	case s.null:
		return types.Unknown, nil
	}
	if a.Kind() == types.Struct {
		for _, g := range s.nullFields {
			// The hash of the other fields of a for each group takes work
			// whether the group has a candidate or not.
			if err := env.Work.Pass(a.Len()); err != nil {
				return types.Unknown, err
			}
			at := g.byHash[hashOthers(a, g.null)]
			if len(at) == 0 {
				continue
			}
			maybe := make([]types.Value, len(at))
			for i, j := range at {
				maybe[i] = s.values[j]
			}
			if t, err := s.unknownIn(a, maybe, env); err != nil || t == types.Unknown {
				return t, err
			}
		}
	}
	return s.unknownIn(a, s.partial, env)
}

// unknownIn returns UNKNOWN when a = v is UNKNOWN for a value v of vs, and
// FALSE otherwise: a = v is TRUE for none of them. It counts each
// comparison in the account of env.
func (s *valueSet) unknownIn(a types.Value, vs []types.Value, env *Env) (types.Truth, error) {
	for _, v := range vs {
		if err := env.Work.Pass(a.Len() + v.Len()); err != nil {
			return types.Unknown, err
		}
		if types.Eq(a, v) == types.Unknown {
			return types.Unknown, nil
		}
	}
	return types.False, nil
}

// holdsNullValue reports whether the value v is NULL, or holds NULL in an
// element, a field, or a value of a Map. v = v is TRUE for every other
// value, as each part of it equals itself, and UNKNOWN for such a value.
func holdsNullValue(v types.Value) bool { return types.Eq(v, v) != types.True }
