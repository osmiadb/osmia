package bind

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/functions"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// Query is a query after bind: the query of the statement SELECT, or a
// subquery.
type Query struct {
	// From holds the items of FROM, in the order of the statement. It is
	// empty when the query has no FROM. The row of the query holds the
	// columns of the items, in this order.
	From []FromItem
	// Where is the condition of WHERE, or nil.
	Where *Expr
	// Grouping is what GROUP BY and HAVING add.
	Grouping
	// Columns are the columns of the result, and Items the expression of
	// each column. colIDs holds each column's dberr.Ident parallel to Columns.
	Columns []Column
	colIDs  []dberr.Ident
	Items   []*Expr
	// Distinct is true when the query gives each row of its result once:
	// SELECT DISTINCT.
	Distinct bool
	// Union is what UNION adds.
	Union
	// Order holds the items of ORDER BY. Their expressions read the row
	// that Items read, or the row of the result when OrderByResult is true:
	// the values of Items, in their order.
	Order         []SortKey
	OrderByResult bool
	// Switch is ORDER BY SWITCH, or nil. A query with Switch has no Order:
	// each branch of Switch holds its own.
	Switch *OrderSwitch
	// Limit is the expression of LIMIT, or nil when the query has no LIMIT.
	// It has the type INT64.
	Limit *Expr
}

// selectPart is a SELECT part of a query after the bind of its clauses, with
// what the clauses of the query after it read.
type selectPart struct {
	query *Query
	// sc is the scope of the expressions of ORDER BY.
	sc *scope
	// aliases holds the items of the SELECT with AS, by the name that AS
	// gives. The first item of a name has it.
	aliases map[string]*Expr
	// deferred holds bare '?' SELECT items pending UNION or parameter resolution.
	deferred []deferredParam
}

// orderByResult makes ORDER BY of the query of sel read the rows of its
// result, and not the rows that the items of the SELECT read: a name in
// ORDER BY is then the name of a column of the result. A step calls it when
// the rows of the result are not one for each row that the items read, as
// with DISTINCT and UNION. The planner then evaluates the items before it
// sorts.
func (sel *selectPart) orderByResult() {
	sel.sc = sel.sc.resultScope(sel.query.Columns, sel.query.colIDs)
	sel.aliases = nil
	sel.query.OrderByResult = true
}

// bindSelect binds the statement SELECT.
func (b queryBinder) bindSelect(q *syntax.Query) (Statement, error) {
	if q.CrossTenant {
		return b.bindCrossTenant(q)
	}
	if b.s.cfg.paginated {
		return b.bindPaginatedSelect(q)
	}
	bound, err := b.bindQueryAt(q, newScope(nil), true)
	if err != nil {
		return nil, err
	}
	return &Select{Query: *bound}, nil
}

// bindCrossTenant binds CROSS TENANT [EXCLUDING FENCED] <query>: a read of
// the rows and the events of every tenant, which only Query sends, without
// a tenant and without pagination. The query reads at least one target
// across tenants: a TENANT KEY table, a Stream, a DLQ, or a view of the
// tenants. It reads no GLOBAL table and no other view, as checkTableAccess
// and systemView check. EXCLUDING FENCED fails with INVALID_REQUEST for a
// query that reads a view, which takes no EXCLUDING FENCED, as systemView
// checks. Each correlated subquery of the query obeys checkCorrelated.
func (b queryBinder) bindCrossTenant(q *syntax.Query) (Statement, error) {
	b.s.out.recordWatchViolation(q.At, dberr.Const("Watch does not allow CROSS TENANT queries"))
	tenanted := b.s.cfg.scope.TenantType.IsSome()
	switch {
	case !b.s.cfg.query:
		return nil, dberr.New(reasons.InvalidRequest, "a transaction cannot run a CROSS TENANT query; send it with Query")
	case tenanted:
		return nil, dberr.New(reasons.InvalidRequest, "a request with a tenant cannot send a CROSS TENANT query, which reads every tenant; send it without a tenant")
	case b.s.cfg.paginated:
		return nil, dberr.New(reasons.InvalidRequest, "a CROSS TENANT query cannot be paginated; send it with page_size 0")
	}
	b.s.ec.cross, b.s.ec.excludingFenced = true, q.ExcludingFenced
	bound, err := b.bindQueryAt(q, newScope(nil), true)
	if err != nil {
		return nil, err
	}
	b.s.pass.prune(b.s.out)
	if b.s.out.crossTargets == 0 {
		return nil, dberr.New(reasons.InvalidRequest, "a CROSS TENANT query reads no TENANT KEY table, Stream, DLQ, or view of the tenants; send a query that reads no tenant without CROSS TENANT")
	}
	for _, sq := range b.s.out.subqueries {
		if err := checkCorrelated(sq); err != nil {
			return nil, err
		}
	}
	return &Select{Query: *bound, ExcludingFenced: q.ExcludingFenced}, nil
}

// checkCorrelated checks a subquery sq of a CROSS TENANT query. When sq is
// correlated, it reads rows of the query that encloses it, and runs again
// for each of them: each TENANT KEY table in the FROM of each of its SELECT
// parts then has a term <tenant column> = <expression> in the outermost AND
// of the WHERE of the part, where the expression reads no item of that FROM,
// and has the tenant type of the table. So a run of sq reads one tenant of
// each table, and never the rows of every tenant for each row outside it.
// A subquery that reads no TENANT KEY table, such as one that reads SHARED
// tables, has no such term. An item of that FROM that names a query of WITH
// runs the query again at each run of sq, and the WHERE of sq does not
// narrow the query: such a query reads a TENANT KEY table only when it pins
// the tenant in its own WHERE, as a correlated subquery that this check
// takes on its own. Any other subquery fails with INVALID_REQUEST.
func checkCorrelated(sq *BoundSubquery) error {
	if sq.Meta.Deps.None() {
		return nil
	}
	for _, part := range sq.Query.selectParts() {
		offset := 0
		for _, item := range part.From {
			switch src := item.Source.(type) {
			case *Table:
				t := src
				if !t.Def.HasTenant() {
					break
				}
				pos, _ := t.Def.ColumnIndex(t.Def.TenantColumn)
				if !pinsTenantColumn(part.Where, offset+int(pos), t.Def.TenantType) {
					return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the correlated subquery of the CROSS TENANT query reads the TENANT KEY table %s.%s at offset %d, and the outermost AND of its WHERE has no term %s = <expression> whose expression reads no item of its FROM and has the tenant type %s; such a subquery would read every tenant for each row of the query", nameIdent("schema", t.Schema), nameIdent("table", t.Object), item.At, dberr.IdentOf(t.Def.Columns[pos]), tenantTypeIdent(t.Def)))
				}
			case *WithRef:
				if t := readsEveryTenant(src.Query); t != nil {
					return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the correlated subquery of the CROSS TENANT query reads at offset %d a query of WITH that reads every tenant of the TENANT KEY table %s.%s, and runs it again for each row of the query; write the query of WITH inside the subquery, and pin the tenant column of the table in its WHERE", item.At, nameIdent("schema", t.Schema), nameIdent("table", t.Object)))
				}
			}
			offset += len(item.Columns)
		}
	}
	return nil
}

// readsEveryTenant returns a TENANT KEY table that each run of the query of
// WITH q reads for every tenant, or nil: a table in the FROM of a SELECT
// part of q, or of a query of WITH that q reads. A query of WITH that reads
// rows outside itself is a correlated subquery, which checkCorrelated takes
// on its own, so it gives no table here.
func readsEveryTenant(q *BoundSubquery) *Table {
	if !q.Meta.Deps.None() {
		return nil
	}
	for _, part := range q.Query.selectParts() {
		for _, item := range part.From {
			switch src := item.Source.(type) {
			case *Table:
				if src.Def.HasTenant() {
					return src
				}
			case *WithRef:
				if t := readsEveryTenant(src.Query); t != nil {
					return t
				}
			}
		}
	}
	return nil
}

// selectParts returns the SELECT parts of q: q, and the parts of its UNION.
func (q *Query) selectParts() []*Query {
	return append([]*Query{q}, q.Parts...)
}

// pinsTenantColumn reports whether a term of the outermost AND of where is
// <column> = <expression>, where the column is the slot slot and the
// expression reads no item of the FROM of its level, is not Volatile, and
// has the tenant type typ.
func pinsTenantColumn(where *Expr, slot int, typ ids.TenantTypeID) bool {
	if where == nil {
		return false
	}
	pinned := func(col, other *Expr) bool {
		cs, ok := col.LocalSlot()
		t := other.typ.NonNull()
		if !ok || cs != slot || other.Deps.Items != 0 || other.Volatile || t.Kind() != types.Nominal {
			return false
		}
		got, isTenant := t.NominalTarget().TenantType()
		return isTenant && got == typ
	}
	for _, x := range andTerms(where) {
		isPinned := MatchExprForm(x.Form(), ExprFormCases[bool]{
			Compare: func(f CompareForm) bool {
				return f.Op == syntax.OpEq && (pinned(f.Left, f.Right) || pinned(f.Right, f.Left))
			},
			Other:        func(OtherForm) bool { return false },
			And:          func(AndForm) bool { return false },
			Or:           func(OrForm) bool { return false },
			Not:          func(NotForm) bool { return false },
			Between:      func(BetweenForm) bool { return false },
			In:           func(InForm) bool { return false },
			IsNull:       func(IsNullForm) bool { return false },
			Negated:      func(NegatedForm) bool { return false },
			Has:          func(HasForm) bool { return false },
			Optional:     func(OptionalForm) bool { return false },
			TupleIn:      func(TupleInForm) bool { return false },
			InQuery:      func(InQueryForm) bool { return false },
			TupleInQuery: func(TupleInQueryForm) bool { return false },
			Exists:       func(ExistsForm) bool { return false },
			Subquery:     func(SubqueryForm) bool { return false },
			Const:        func(ConstLeaf) bool { return false },
			Param:        func(ParamLeaf) bool { return false },
		})
		if isPinned {
			return true
		}
	}
	return false
}

// MaxSwitchBranches is the most WHEN branches that one ORDER BY SWITCH has.
const MaxSwitchBranches = 64

// SwitchSelector selects the active ORDER BY SWITCH branch at runtime without
// carrying branch expressions.
type SwitchSelector struct {
	// Name is the name of the parameter, and Param reads its value.
	Name  string
	Param EvalExpr
	// Item is the 0-based OPTIONAL item that the parameter controls when the
	// switch has DEFAULT, and None otherwise. A run that omits the parameter
	// takes the branch Default.
	Item    opt.Val[OptionalID]
	Default int
	// Labels holds the branch labels in the order of the text.
	Labels []string
}

// Branch returns the index of the branch that the run in env takes: the
// branch whose label is the value of the parameter, or the DEFAULT branch
// when the request omits the parameter. A NULL value and a value that is no
// label fail with INVALID_VALUE. The errors never hold the value, which is
// data of the request. It compares the value with each label in turn: a
// switch has at most MaxSwitchBranches branches, and an index that a map of
// the value gave would make the plan of the run derive from a data value.
func (s SwitchSelector) Branch(env *Env) (int, error) {
	if item, ok := s.Item.Get(); ok && env.Omitted.Omitted(item) {
		return s.Default, nil
	}
	v, err := s.Param.Eval(nil, env)
	if err != nil {
		return 0, err
	}
	if v.IsNull() {
		return 0, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the parameter $%s of ORDER BY SWITCH is NULL; send the label of one of its WHEN branches", nameIdent("parameter", s.Name)))
	}
	label := v.AsString()
	for i, br := range s.Labels {
		if br == label {
			return i, nil
		}
	}
	return 0, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the value of the parameter $%s of ORDER BY SWITCH is not the label of any of its WHEN branches; send one of the labels", nameIdent("parameter", s.Name)))
}

// OrderSwitch is ORDER BY SWITCH $<param> [DEFAULT '<label>'] WHEN
// '<label>' THEN <order_item>, ... END after bind. A run reads the
// parameter and takes the order of one branch.
type OrderSwitch struct {
	SwitchSelector
	// Branches holds the branches in the order of the text.
	Branches []SwitchBranch
}

// SwitchBranch is one WHEN branch of ORDER BY SWITCH: its label, and the
// items of its ORDER BY.
type SwitchBranch struct {
	Label string
	Order []SortKey
}

// switchParam checks the branches of ORDER BY SWITCH sw and binds its
// parameter. The query binds the order of each branch later, with
// switchOrders: the parameter takes its type before the bare parameters of
// the items of the query, which can be the same parameter, and the order of
// a branch reads the items. A switch with more than MaxSwitchBranches
// branches, a label that breaks the rule of the names of objects, and a
// label of two branches fail with INVALID_VALUE. A DEFAULT that names no
// branch fails with INVALID_REQUEST. The errors name a label by its offset:
// a label is a literal of the statement. The parameter takes the type
// STRING. With DEFAULT, the parameter controls an item of the omission mask,
// so a request can omit it unless the statement also requires it elsewhere.
func (b queryBinder) switchParam(sw *syntax.OrderSwitch) (*OrderSwitch, error) {
	if len(sw.Branches) > MaxSwitchBranches {
		return nil, dberr.New(reasons.InvalidValue, fmt.Sprintf("ORDER BY SWITCH has %d WHEN branches, more than the limit of %d", len(sw.Branches), MaxSwitchBranches))
	}
	out := &OrderSwitch{
		SwitchSelector: SwitchSelector{
			Name:   sw.Param.Name,
			Labels: make([]string, len(sw.Branches)),
		},
		Branches: make([]SwitchBranch, len(sw.Branches)),
	}
	// The checks compare the labels one by one: a switch has at most
	// MaxSwitchBranches branches, and an index that a map of the labels gave
	// would make the errors derive from the literals.
	branchOf := func(label string, n int) int {
		for j, w := range sw.Branches[:n] {
			if w.Label.Text.Raw() == label {
				return j
			}
		}
		return -1
	}
	for i, w := range sw.Branches {
		label := w.Label.Text.Raw()
		if types.CheckName("ORDER BY SWITCH label", label) != nil {
			return nil, dberr.New(reasons.InvalidValue, fmt.Sprintf("the label of the WHEN branch at offset %d of ORDER BY SWITCH is not 1 to %d bytes of lowercase letters, digits, and _ that begin with a letter or _", w.Label.At, types.NameMaxBytes))
		}
		if branchOf(label, i) >= 0 {
			return nil, dberr.New(reasons.InvalidValue, fmt.Sprintf("the WHEN branch at offset %d of ORDER BY SWITCH has the label of an earlier branch; give each branch its own label", w.Label.At))
		}
		out.Labels[i] = label
		out.Branches[i].Label = label
	}
	bindParam := func(eb exprBinder) (err error) {
		p, err := eb.compileParam(sw.Param, typerule.Expect{T: types.Of(types.String)})
		if err == nil {
			out.Param = p.AsEval()
			eb.s.out.params[sw.Param.Index].sortSwitch = true
		}
		return err
	}
	if sw.Default == nil {
		return out, bindParam(exprBinder(b))
	}
	d := branchOf(sw.Default.Text.Raw(), len(sw.Branches))
	if d < 0 {
		return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the DEFAULT label at offset %d of ORDER BY SWITCH is the label of no WHEN branch; name one of its labels", sw.Default.At))
	}
	out.Default = d
	item, err := exprBinder(b).inOptional(sw.At, bindParam)
	if err == nil {
		out.Item = opt.Some(item)
	}
	return out, err
}

// switchOrders binds the order of each branch of ORDER BY SWITCH sw into out,
// which switchParam gave, for the top-level query whose ORDER BY reads sel.
// complete, when it is not nil, completes the order of each branch.
func (b queryBinder) switchOrders(out *OrderSwitch, sw *syntax.OrderSwitch, sel selectPart, complete func([]SortKey) ([]SortKey, error)) error {
	for i, w := range sw.Branches {
		order, err := b.orderBy(w.OrderBy, sel)
		if err != nil {
			return err
		}
		if complete != nil {
			order, err = complete(order)
			if err != nil {
				return err
			}
		}
		out.Branches[i].Order = order
	}
	return nil
}

// topOnlySwitch returns the error of ORDER BY SWITCH outside the top-level
// query of a SELECT.
func topOnlySwitch() error {
	return dberr.New(reasons.InvalidRequest, "ORDER BY SWITCH is only allowed in the ORDER BY of the top-level query of a SELECT, and not in a subquery, WITH, INSERT ... SELECT, EMIT, UPDATE, or DELETE")
}

// bindPaginatedSelect validates pagination eligibility on the top-level SELECT,
// binds it, and auto-completes the missing columns of the unique key of its
// target at the end of ORDER BY using the direction of the last explicit ORDER
// BY item.
func (b queryBinder) bindPaginatedSelect(q *syntax.Query) (Statement, error) {
	if len(q.OrderBy) == 0 && q.OrderSwitch == nil {
		return nil, dberr.New(reasons.InvalidRequest, "a paginated SELECT requires ORDER BY")
	}
	if err := CheckPageShape(q); err != nil {
		return nil, err
	}
	sc := newScope(nil)
	sc.level.items = q.Selects[0].From.Items()
	if err := b.bindWith(q, sc); err != nil {
		return nil, err
	}
	sel, err := b.bindSelectPart(q.Selects[0], sc)
	if err != nil {
		return nil, err
	}
	out := sel.query
	if q.OrderSwitch != nil {
		if out.Switch, err = b.switchParam(q.OrderSwitch); err != nil {
			return nil, err
		}
	}
	if err := b.resolveOwnDeferred(sel.deferred, out); err != nil {
		return nil, err
	}
	if len(out.From) != 1 {
		return nil, dberr.New(reasons.InvalidRequest, "a paginated SELECT requires FROM a single table")
	}
	// The unique key of the target: the primary key of a table, seq of the
	// events of a Stream, of its scheduled events, and of the unsettled
	// events of a Consumer or a Queue, and event_id of the events of a DLQ.
	var unique []int
	switch src := out.From[0].Source.(type) {
	case *Table:
		for _, colID := range src.Def.PrimaryKey.Columns {
			pos, _ := src.Def.ColumnIndex(colID)
			unique = append(unique, int(pos))
		}
	case *Stream, *ScheduledEvents, *UnsettledEvents:
		unique = []int{catalog.SeqColumn}
	case *DeadLetters:
		unique = []int{catalog.EventIDColumn}
	case *CompletedEvents:
		unique = []int{catalog.CompletedAtColumn, catalog.EventIDColumn}
	default:
		return nil, dberr.New(reasons.InvalidRequest, "a paginated SELECT requires a standard base table, a stream, scheduled_events(), dead_letters(), unsettled_events(), or completed_events() in FROM")
	}
	baseRel := sel.sc.relations[0]
	complete := func(order []SortKey) ([]SortKey, error) { return completeOrder(order, unique, baseRel) }
	if q.OrderSwitch != nil {
		if err := b.switchOrders(out.Switch, q.OrderSwitch, sel, complete); err != nil {
			return nil, err
		}
		return &Select{Query: *out, Paginated: true}, nil
	}
	if out.Order, err = b.orderBy(q.OrderBy, sel); err != nil {
		return nil, err
	}
	if out.Order, err = complete(out.Order); err != nil {
		return nil, err
	}
	return &Select{Query: *out, Paginated: true}, nil
}

// completeOrder returns order with the columns of the unique key unique of
// the relation rel that order does not have at its end, in the order of the
// key, in the direction of the last item of order: ASC NULLS LAST after an
// ASC item, and DESC NULLS FIRST after a DESC item.
func completeOrder(order []SortKey, unique []int, rel *relation) ([]SortKey, error) {
	lastDesc := order[len(order)-1].Desc
	for _, pos := range unique {
		if slices.ContainsFunc(order, func(k SortKey) bool {
			o, ok := k.Value.Origin.Get()
			if !ok {
				return false
			}
			return MatchColumnOrigin(o, ColumnOriginCases[bool]{
				Local: func(slot int) bool { return slot == pos },
				Outer: func(int) bool { return false },
				Link: func(lc LinkColumn) bool {
					lp, ok := lc.DirectLocalPos(0)
					return ok && int(lp) == pos
				},
			})
		}) {
			continue
		}
		val, err := columnRef{rel: rel, pos: pos}.expr(0, opt.None[OptionalID]())
		if err != nil {
			return nil, err
		}
		order = append(order, SortKey{
			Value:      val,
			Desc:       lastDesc,
			NullsFirst: lastDesc,
		})
	}
	return order, nil
}

// pageShapeTables classifies each table function as eligible for pagination.
// Using functions.TableKernels ensures any new table function in the
// definition file fails compilation until classified here.
type pageShapeTables struct{}

func (pageShapeTables) Unnest(functions.Signature) bool          { return false }
func (pageShapeTables) ScheduledEvents(functions.Signature) bool { return true }
func (pageShapeTables) DeadLetters(functions.Signature) bool     { return true }
func (pageShapeTables) UnsettledEvents(functions.Signature) bool { return true }
func (pageShapeTables) CompletedEvents(functions.Signature) bool { return true }

var pageShapeTableAllowed = functions.TableKernels[bool](pageShapeTables{})

// tableFuncPaginatable reports whether any signature of the table function fn
// produces rows that a paginated SELECT can paginate.
func tableFuncPaginatable(fn functions.Function) bool {
	for _, form := range fn.Forms() {
		for _, sig := range form.Signatures() {
			if pageShapeTableAllowed.Of(sig) {
				return true
			}
		}
	}
	return false
}

// CheckPageShape fails with INVALID_REQUEST when the shape of the query q
// takes no pagination with any ORDER BY: it has LIMIT, UNION, DISTINCT,
// GROUP BY, HAVING, or an item that calls an aggregate function, it has no
// FROM, or it reads unnest, a system view, or a query of its WITH. It reads
// only the syntax of q, so that a client can tell such a query before it
// sends it.
func CheckPageShape(q *syntax.Query) error {
	sel := q.Selects[0]
	switch {
	case q.Limit != nil:
		return dberr.New(reasons.InvalidRequest, "a paginated SELECT cannot have LIMIT")
	case len(q.Unions) > 0:
		return dberr.New(reasons.InvalidRequest, "a paginated SELECT cannot have UNION")
	case sel.Distinct:
		return dberr.New(reasons.InvalidRequest, "a paginated SELECT cannot have DISTINCT")
	case len(sel.GroupBy) > 0 || sel.Having != nil:
		return dberr.New(reasons.InvalidRequest, "a paginated SELECT cannot have GROUP BY or HAVING")
	case slices.ContainsFunc(sel.Items, func(item *syntax.SelectItem) bool { return item.Expr != nil && callsAggregate(item.Expr) }):
		return dberr.New(reasons.InvalidRequest, "a paginated SELECT cannot use aggregate functions")
	case sel.From == nil:
		return dberr.New(reasons.InvalidRequest, "a paginated SELECT requires FROM a single table")
	case sel.From.Unnest != nil:
		return dberr.New(reasons.InvalidRequest, "a paginated SELECT cannot have unnest in FROM")
	}
	switch first := sel.From.First.(type) {
	case *syntax.TableFunc:
		fn, ok := functions.Lookup(typerule.LowerASCII(first.Name.Name))
		if !ok || fn.Kind() != functions.KindTable {
			return nil
		}
		if !tableFuncPaginatable(fn) {
			return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("a paginated SELECT cannot have %s in FROM", dberr.IdentOf(fn)))
		}
		return nil
	case *syntax.TableName:
		if s := first.Name.Schema; s != nil && s.Name == catalog.SystemName {
			return dberr.New(reasons.InvalidRequest, "a paginated SELECT cannot read a system view")
		}
		if first.Name.Schema == nil && slices.ContainsFunc(q.With, func(c *syntax.CTE) bool { return c.Name.Name == first.Name.Name.Name }) {
			return dberr.New(reasons.InvalidRequest, "a paginated SELECT cannot read a query of WITH in FROM")
		}
		return nil
	default:
		return nil
	}
}

// bindQuery binds the query q: [WITH ...] SELECT ... [UNION ...] [ORDER BY
// <expression> [ASC | DESC], ...] [LIMIT <n>]. sc is the scope of the query
// level of q, with no relation: its parent is the scope of the level that
// encloses q.
//
// The clauses bind in this order, each in the step of its area: WITH, the
// first SELECT part, UNION, LIMIT, and ORDER BY. A bare parameter that is an
// item of a single SELECT part takes its type after LIMIT, which can give
// it, and before ORDER BY, which reads the item.
func (b queryBinder) bindQuery(q *syntax.Query, sc *scope) (*Query, error) {
	return b.bindQueryAt(q, sc, false)
}

// bindQueryAt binds the query q as bindQuery does. top is true for the
// top-level query of a SELECT, which alone can have ORDER BY SWITCH.
func (b queryBinder) bindQueryAt(q *syntax.Query, sc *scope, top bool) (*Query, error) {
	if q.OrderSwitch != nil && !top {
		return nil, topOnlySwitch()
	}
	for _, s := range q.Selects {
		if s.From != nil {
			sc.level.items = max(sc.level.items, s.From.Items())
		}
	}
	if err := b.bindWith(q, sc); err != nil {
		return nil, err
	}
	sel, err := b.bindSelectPart(q.Selects[0], sc)
	if err != nil {
		return nil, err
	}
	if err := b.bindUnion(q, sc, &sel); err != nil {
		return nil, err
	}
	out := sel.query
	if out.Limit, err = b.count(q.Limit); err != nil {
		return nil, err
	}
	b.s.pass.recordLimit(out.Limit, q.Limit)
	if q.OrderSwitch != nil {
		if out.Switch, err = b.switchParam(q.OrderSwitch); err != nil {
			return nil, err
		}
	}
	if err := b.resolveOwnDeferred(sel.deferred, out); err != nil {
		return nil, err
	}
	if q.OrderSwitch != nil {
		return out, b.switchOrders(out.Switch, q.OrderSwitch, sel, nil)
	}
	if out.Order, err = b.orderBy(q.OrderBy, sel); err != nil {
		return nil, err
	}
	return out, nil
}

// bindSelectPart binds one SELECT part of a query: SELECT [DISTINCT] <items>
// [FROM <item> [<join> ...]] [WHERE <condition>] [GROUP BY ...] [HAVING ...].
// sc is the scope of the query level, with no relation.
//
// The clauses bind in this order, each in the step of its area: FROM, WHERE,
// GROUP BY and HAVING, the items, and DISTINCT. A step that changes the names
// that the clauses after it read returns their scope.
func (b queryBinder) bindSelectPart(s *syntax.Select, sc *scope) (selectPart, error) {
	out := &Query{}
	var err error
	if out.From, err = b.bindFrom(s.From, sc); err != nil {
		return selectPart{}, err
	}
	if s.Where != nil {
		if out.Where, err = exprBinder(b).where(s.Where, sc); err != nil {
			return selectPart{}, err
		}
	}
	if sc, err = b.bindGroup(s, sc, out); err != nil {
		return selectPart{}, err
	}
	sel := selectPart{query: out, sc: sc}
	res, err := b.selectItems(s.Items, sc)
	if err != nil {
		return selectPart{}, err
	}
	out.Columns, out.colIDs, out.Items, sel.aliases, sel.deferred = res.cols, res.colIDs, res.items, res.aliases, res.deferred
	if err := bindDistinct(s, &sel); err != nil {
		return selectPart{}, err
	}
	return sel, nil
}
