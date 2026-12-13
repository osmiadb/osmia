package bind

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/functions"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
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
	// each column.
	Columns []Column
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
}

// orderByResult makes ORDER BY of the query of sel read the rows of its
// result, and not the rows that the items of the SELECT read: a name in
// ORDER BY is then the name of a column of the result. A step calls it when
// the rows of the result are not one for each row that the items read, as
// with DISTINCT and UNION. The planner then evaluates the items before it
// sorts.
func (sel *selectPart) orderByResult() {
	sel.sc = sel.sc.resultScope(sel.query.Columns)
	sel.aliases = nil
	sel.query.OrderByResult = true
}

// bindSelect binds the statement SELECT.
func (b *binder) bindSelect(q *syntax.Query) (Statement, error) {
	if q.CrossTenant {
		return nil, notBuilt("this server does not build CROSS TENANT queries")
	}
	if b.paginated {
		return b.bindPaginatedSelect(q)
	}
	bound, err := b.bindQueryAt(q, newScope(nil), true)
	if err != nil {
		return nil, err
	}
	return &Select{Query: *bound}, nil
}

// MaxSwitchBranches is the most WHEN branches that one ORDER BY SWITCH has.
const MaxSwitchBranches = 64

// OrderSwitch is ORDER BY SWITCH $<param> [DEFAULT '<label>'] WHEN
// '<label>' THEN <order_item>, ... END after bind. A run reads the
// parameter and takes the order of one branch.
type OrderSwitch struct {
	// Name is the name of the parameter, and Param reads its value.
	Name  string
	Param *Expr
	// Item is 1 + the index of the item of the omission mask that the
	// parameter controls when the switch has DEFAULT, and 0 otherwise. A
	// run that omits the parameter takes the branch Default.
	Item    int
	Default int
	// Branches holds the branches in the order of the text.
	Branches []SwitchBranch
}

// SwitchBranch is one WHEN branch of ORDER BY SWITCH: its label, and the
// items of its ORDER BY.
type SwitchBranch struct {
	Label string
	Order []SortKey
}

// Branch returns the index of the branch that the run in env takes: the
// branch whose label is the value of the parameter, or the DEFAULT branch
// when the request omits the parameter. A NULL value and a value that is no
// label fail with INVALID_VALUE. The errors never hold the value, which is
// data of the request. It compares the value with each label in turn: a
// switch has at most MaxSwitchBranches branches, and an index that a map of
// the value gave would make the plan of the run derive from a data value.
func (s *OrderSwitch) Branch(env *Env) (int, error) {
	if s.Item > 0 && env.Omitted.Omitted(s.Item-1) {
		return s.Default, nil
	}
	v, err := s.Param.Eval(nil, env)
	if err != nil {
		return 0, err
	}
	if v.IsNull() {
		//msgcheck:allow the name of a parameter follows the rule of the names of objects, which an error can hold
		return 0, dberr.New(reasons.InvalidValue, "the parameter $"+s.Name+" of ORDER BY SWITCH is NULL; send the label of one of its WHEN branches")
	}
	label := v.AsString()
	for i, br := range s.Branches {
		if br.Label == label {
			return i, nil
		}
	}
	//msgcheck:allow the name of a parameter follows the rule of the names of objects, which an error can hold
	return 0, dberr.New(reasons.InvalidValue, "the value of the parameter $"+s.Name+" of ORDER BY SWITCH is not the label of any of its WHEN branches; send one of the labels")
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
func (b *binder) switchParam(sw *syntax.OrderSwitch) (*OrderSwitch, error) {
	if len(sw.Branches) > MaxSwitchBranches {
		return nil, dberr.New(reasons.InvalidValue, fmt.Sprintf("ORDER BY SWITCH has %d WHEN branches, more than the limit of %d", len(sw.Branches), MaxSwitchBranches))
	}
	out := &OrderSwitch{Name: sw.Param.Name, Branches: make([]SwitchBranch, len(sw.Branches))}
	// The checks compare the labels one by one: a switch has at most
	// MaxSwitchBranches branches, and an index that a map of the labels gave
	// would make the errors derive from the literals.
	branchOf := func(label string, n int) int {
		for j, w := range sw.Branches[:n] {
			if w.Label.Text == label {
				return j
			}
		}
		return -1
	}
	for i, w := range sw.Branches {
		label := w.Label.Text
		if types.CheckName("ORDER BY SWITCH label", label) != nil {
			return nil, dberr.New(reasons.InvalidValue, fmt.Sprintf("the label of the WHEN branch at offset %d of ORDER BY SWITCH is not 1 to %d bytes of lowercase letters, digits, and _ that begin with a letter or _", w.Label.At, types.NameMaxBytes))
		}
		if branchOf(label, i) >= 0 {
			return nil, dberr.New(reasons.InvalidValue, fmt.Sprintf("the WHEN branch at offset %d of ORDER BY SWITCH has the label of an earlier branch; give each branch its own label", w.Label.At))
		}
		out.Branches[i].Label = label
	}
	bindParam := func() (err error) {
		out.Param, err = b.compileParam(sw.Param, expect{t: types.Of(types.String)})
		if err == nil {
			b.params[sw.Param.Index].sortSwitch = true
		}
		return err
	}
	if sw.Default == nil {
		return out, bindParam()
	}
	d := branchOf(sw.Default.Text, len(sw.Branches))
	if d < 0 {
		return nil, dberr.New(reasons.InvalidRequest, fmt.Sprintf("the DEFAULT label at offset %d of ORDER BY SWITCH is the label of no WHEN branch; name one of its labels", sw.Default.At))
	}
	out.Default = d
	var err error
	out.Item, err = b.inOptional(sw.At, bindParam)
	return out, err
}

// switchOrders binds the order of each branch of ORDER BY SWITCH sw into
// out, which switchParam gave, for the top-level query whose ORDER BY reads
// sel. complete, when it is not nil, completes the order of each branch.
func (b *binder) switchOrders(out *OrderSwitch, sw *syntax.OrderSwitch, sel selectPart, complete func([]SortKey) []SortKey) error {
	for i, w := range sw.Branches {
		order, err := b.orderBy(w.OrderBy, sel)
		if err != nil {
			return err
		}
		if complete != nil {
			order = complete(order)
		}
		out.Branches[i].Order = order
	}
	return nil
}

// topOnlySwitch returns the error of ORDER BY SWITCH outside the top-level
// query of a SELECT.
func topOnlySwitch() error {
	return dberr.New(reasons.InvalidRequest, "ORDER BY SWITCH is only allowed in the ORDER BY of the top-level query of a SELECT, and not in a subquery, WITH, INSERT ... SELECT, or EMIT")
}

// bindPaginatedSelect validates pagination eligibility on the top-level SELECT,
// binds it, and auto-completes the missing columns of the unique key of its
// target at the end of ORDER BY using the direction of the last explicit ORDER
// BY item.
func (b *binder) bindPaginatedSelect(q *syntax.Query) (Statement, error) {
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
	if err := b.resolveOwnDeferred(sc.level, out); err != nil {
		return nil, err
	}
	if len(out.From) != 1 {
		return nil, dberr.New(reasons.InvalidRequest, "a paginated SELECT requires FROM a single table")
	}
	// The unique key of the target: the primary key of a table, seq of the
	// events of a Stream and of its scheduled events, and event_id of the
	// events of a DLQ.
	var unique []int
	switch src := out.From[0].Source.(type) {
	case *Table:
		if src.EveryTenant() {
			return nil, dberr.New(reasons.InvalidRequest, "a paginated SELECT cannot read across tenants; specify a tenant ID on the request")
		}
		for _, colID := range src.Def.PrimaryKey.Columns {
			pos, _ := src.Def.ColumnIndex(colID)
			unique = append(unique, pos)
		}
	case *Stream:
		if src.Every && !pinsTenant(out.Where) {
			return nil, everyTenantPage()
		}
		unique = []int{catalog.SeqColumn}
	case *ScheduledEvents:
		if src.Stream.Every && !pinsTenant(out.Where) {
			return nil, everyTenantPage()
		}
		unique = []int{catalog.SeqColumn}
	case *DeadLetters:
		if src.Every && !pinsTenant(out.Where) {
			return nil, everyTenantPage()
		}
		unique = []int{catalog.EventIDColumn}
	default:
		return nil, dberr.New(reasons.InvalidRequest, "a paginated SELECT requires a standard base table, a stream, scheduled_events(), or dead_letters() in FROM")
	}
	baseRel := sel.sc.relations[0]
	complete := func(order []SortKey) []SortKey { return completeOrder(order, unique, baseRel) }
	if q.OrderSwitch != nil {
		if err := b.switchOrders(out.Switch, q.OrderSwitch, sel, complete); err != nil {
			return nil, err
		}
		return &Select{Query: *out, Paginated: true}, nil
	}
	if out.Order, err = b.orderBy(q.OrderBy, sel); err != nil {
		return nil, err
	}
	out.Order = complete(out.Order)
	return &Select{Query: *out, Paginated: true}, nil
}

// completeOrder returns order with the columns of the unique key unique of
// the relation rel that order does not have at its end, in the order of the
// key, in the direction of the last item of order: ASC NULLS LAST after an
// ASC item, and DESC NULLS FIRST after a DESC item.
func completeOrder(order []SortKey, unique []int, rel *relation) []SortKey {
	lastDesc := order[len(order)-1].Desc
	for _, pos := range unique {
		if slices.ContainsFunc(order, func(k SortKey) bool {
			if k.Value.Slot == pos {
				return true
			}
			lp, ok := k.Value.LinkCol.DirectLocalPos(0)
			return ok && lp == pos
		}) {
			continue
		}
		order = append(order, SortKey{
			Value:      columnRef{rel: rel, pos: pos}.expr(0),
			Desc:       lastDesc,
			NullsFirst: lastDesc,
		})
	}
	return order
}

// pageShapeTables classifies each table function as eligible for pagination.
// Using functions.TableKernels ensures any new table function in the
// definition file fails compilation until classified here.
type pageShapeTables struct{}

func (pageShapeTables) Unnest(functions.Signature) bool          { return false }
func (pageShapeTables) ScheduledEvents(functions.Signature) bool { return true }
func (pageShapeTables) DeadLetters(functions.Signature) bool     { return true }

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
		fn, ok := functions.Lookup(lowerASCII(first.Name.Name))
		if !ok || fn.Kind() != functions.KindTable {
			return nil
		}
		if !tableFuncPaginatable(fn) {
			//msgcheck:allow fn.Name() is a constant function name from the definition file
			return dberr.New(reasons.InvalidRequest, "a paginated SELECT cannot have "+fn.Name()+" in FROM")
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

// everyTenantPage returns the error of a paginated SELECT that reads the
// events of every tenant.
func everyTenantPage() error {
	return dberr.New(reasons.InvalidRequest, "a paginated SELECT cannot read the events of every tenant; specify a tenant ID on the request, or write tenant = <value> or tenant IS NULL in WHERE")
}

// pinsTenant reports whether the condition where of a paginated SELECT,
// which reads the events of a Stream or of a DLQ alone, makes a read of every tenant a
// read of one tenant: a term of its outermost AND is tenant IS NULL, or
// tenant = <value> with a value that reads no event and has one value for
// the statement. The planner narrows the read by the same terms.
func pinsTenant(where *Expr) bool {
	terms := []*Expr{where}
	if where == nil {
		terms = nil
	} else if where.Form == FormAnd {
		terms = where.Args
	}
	fixed := func(x *Expr) bool { return x.Deps.Items == 0 && !x.Volatile }
	for _, x := range terms {
		switch {
		case x.Form == FormIsNull && x.Args[0].Slot == catalog.TenantColumn:
			return true
		case x.Form == FormCompare && x.Op == syntax.OpEq:
			l, r := x.Args[0], x.Args[1]
			if l.Slot == catalog.TenantColumn && fixed(r) || r.Slot == catalog.TenantColumn && fixed(l) {
				return true
			}
		}
	}
	return false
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
func (b *binder) bindQuery(q *syntax.Query, sc *scope) (*Query, error) {
	return b.bindQueryAt(q, sc, false)
}

// bindQueryAt binds the query q as bindQuery does. top is true for the
// top-level query of a SELECT, which alone can have ORDER BY SWITCH.
func (b *binder) bindQueryAt(q *syntax.Query, sc *scope, top bool) (*Query, error) {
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
	if q.OrderSwitch != nil {
		if out.Switch, err = b.switchParam(q.OrderSwitch); err != nil {
			return nil, err
		}
	}
	if err := b.resolveOwnDeferred(sc.level, out); err != nil {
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

// bindSelectPart binds one SELECT part of a query: SELECT [DISTINCT]
// <items> [FROM <item> [<join> ...]] [WHERE <condition>] [GROUP BY ...]
// [HAVING ...]. sc is the scope of the query level, with no relation.
//
// The clauses bind in this order, each in the step of its area: FROM, WHERE,
// GROUP BY and HAVING, the items, and DISTINCT. A step that changes the
// names that the clauses after it read returns their scope.
func (b *binder) bindSelectPart(s *syntax.Select, sc *scope) (selectPart, error) {
	out := &Query{}
	var err error
	if out.From, err = b.bindFrom(s.From, sc); err != nil {
		return selectPart{}, err
	}
	if s.Where != nil {
		if out.Where, err = b.condition(s.Where, sc, "WHERE"); err != nil {
			return selectPart{}, err
		}
	}
	if sc, err = b.bindGroup(s, sc, out); err != nil {
		return selectPart{}, err
	}
	sel := selectPart{query: out, sc: sc}
	if out.Columns, out.Items, sel.aliases, err = b.selectItems(s.Items, sc); err != nil {
		return selectPart{}, err
	}
	if err := b.bindDistinct(s, &sel); err != nil {
		return selectPart{}, err
	}
	return sel, nil
}
