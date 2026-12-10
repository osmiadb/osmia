package bind

import (
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/functions"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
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
	bound, err := b.bindQuery(q, newScope(nil))
	if err != nil {
		return nil, err
	}
	return &Select{Query: *bound}, nil
}

// bindPaginatedSelect validates pagination eligibility on the top-level SELECT,
// binds it, and auto-completes the missing columns of the unique key of its
// target at the end of ORDER BY using the direction of the last explicit ORDER
// BY item.
func (b *binder) bindPaginatedSelect(q *syntax.Query) (Statement, error) {
	if q.OrderSwitch != nil {
		return nil, notBuilt("this server does not build ORDER BY SWITCH")
	}
	if len(q.OrderBy) == 0 {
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
	if len(out.From) != 1 {
		return nil, dberr.New(reasons.InvalidRequest, "a paginated SELECT requires FROM a single table")
	}
	// The unique key of the target: the primary key of a standard table,
	// the sequence number of the rows of an Append-Only table, seq of the
	// events of a Stream and of its scheduled events, and event_id of the
	// events of a DLQ.
	var unique []int
	seqSlot := -1
	switch src := out.From[0].Source.(type) {
	case *Table:
		if src.EveryTenant() {
			return nil, dberr.New(reasons.InvalidRequest, "a paginated SELECT cannot read across tenants; specify a tenant ID on the request")
		}
		if src.Def.AppendOnly {
			seqSlot = len(src.Def.Columns)
		}
		for _, colID := range src.Def.PrimaryKey.Columns {
			pos, _ := src.Def.ColumnIndex(colID)
			unique = append(unique, pos)
		}
	case *Stream:
		if src.Every && !pinsTenant(out.Where) {
			return nil, everyTenantPage()
		}
		unique = []int{access.SeqColumn}
	case *ScheduledEvents:
		if src.Stream.Every && !pinsTenant(out.Where) {
			return nil, everyTenantPage()
		}
		unique = []int{access.SeqColumn}
	case *DeadLetters:
		if src.Every && !pinsTenant(out.Where) {
			return nil, everyTenantPage()
		}
		unique = []int{access.EventIDColumn}
	default:
		return nil, dberr.New(reasons.InvalidRequest, "a paginated SELECT requires a standard base table, a stream, scheduled_events(), or dead_letters() in FROM")
	}
	if out.Order, err = b.orderBy(q.OrderBy, sel); err != nil {
		return nil, err
	}
	// Auto-complete missing unique-key columns in key definition order using
	// the direction of the last explicit ORDER BY item (ASC NULLS LAST when
	// ASC, DESC NULLS FIRST when DESC). The unique key of an Append-Only
	// table is the sequence number of its rows, which no SQL column holds:
	// the scan gives it in the slot seqSlot after the columns.
	lastDesc := out.Order[len(out.Order)-1].Desc
	if seqSlot >= 0 {
		out.Order = append(out.Order, SortKey{
			Value:      column(seqSlot, 0, "", types.Of(types.Uint64)),
			Desc:       lastDesc,
			NullsFirst: lastDesc,
		})
		return &Select{Query: *out, Paginated: true}, nil
	}
	baseRel := sel.sc.relations[0]
	for _, pos := range unique {
		if slices.ContainsFunc(out.Order, func(k SortKey) bool {
			if k.Value.Slot == pos {
				return true
			}
			if lp, ok := k.Value.LinkCol.DirectLocalPos(0); ok && lp == pos {
				return true
			}
			return false
		}) {
			continue
		}
		out.Order = append(out.Order, SortKey{
			Value:      columnRef{rel: baseRel, pos: pos}.expr(0),
			Desc:       lastDesc,
			NullsFirst: lastDesc,
		})
	}
	return &Select{Query: *out, Paginated: true}, nil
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
		case x.Form == FormIsNull && x.Args[0].Slot == access.TenantColumn:
			return true
		case x.Form == FormCompare && x.Op == syntax.OpEq:
			l, r := x.Args[0], x.Args[1]
			if l.Slot == access.TenantColumn && fixed(r) || r.Slot == access.TenantColumn && fixed(l) {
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
// first SELECT part, UNION, ORDER BY, and LIMIT.
func (b *binder) bindQuery(q *syntax.Query, sc *scope) (*Query, error) {
	if q.OrderSwitch != nil {
		return nil, notBuilt("this server does not build ORDER BY SWITCH")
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
	if out.Order, err = b.orderBy(q.OrderBy, sel); err != nil {
		return nil, err
	}
	if out.Limit, err = b.count(q.Limit); err != nil {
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
