package plan

import (
	"slices"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// query returns the node of the rows of the result of the bound query q.
//
// The steps of the clauses run in one of two orders. A query whose ORDER BY
// reads the rows that the items of the SELECT read sorts those rows, takes
// the rows of LIMIT, and evaluates the items last, in sortedSource. A query
// whose ORDER BY reads the rows of its result evaluates the items first, in
// part, then joins the parts of a UNION, and sorts the rows of the result,
// in sortedResult.
func query(q *bind.Query) Node {
	if q.OrderByResult {
		return sortedResult(union(part(q), q), q)
	}
	return sortedSource(grouped(from(q), q), q)
}

// part returns the node of the rows of the result of the SELECT part q,
// before the clauses of its query after the parts: the values of the items
// for each row that they read, after DISTINCT.
func part(q *bind.Query) Node {
	return distinct(&Project{Input: grouped(from(q), q), Items: bind.AsEvalSlice(q.Items), rawItems: q.Items}, q)
}

// sortedResult returns the node of the rows of the result of q, from the
// node rows of the rows of its result before ORDER BY: it sorts them by
// ORDER BY, whose expressions read those rows, and takes the rows of LIMIT.
func sortedResult(rows Node, q *bind.Query) Node {
	n := rows
	if len(q.Order) > 0 {
		n = &Sort{Input: n, Keys: orderKeysOf(q.Order)}
	}
	return limited(n, q)
}

// sortedSource returns the node of the rows of the result of q, from the
// node rows of the rows that the items of the SELECT read: it sorts them by
// ORDER BY, takes the rows of LIMIT, and evaluates the items.
//
// The items are evaluated last, for the rows of the result alone. An item
// that is an item of ORDER BY too takes the value by which the sort placed
// the row, so that it is evaluated once for the row: an item such as
// uuidv7() gives another value at each evaluation.
func sortedSource(rows Node, q *bind.Query) Node {
	items := q.Items
	n := rows
	if len(q.Order) > 0 && !inKeyOrder(q.Order, rows) {
		sort := &Sort{Input: n, Keys: orderKeysOf(q.Order)}
		items = make([]*bind.Expr, len(q.Items))
		width := rows.Width()
		for j, x := range q.Items {
			items[j] = x
			for k, key := range q.Order {
				if key.Value == x {
					items[j], sort.Store = x.Stored(width+k), true
					break
				}
			}
		}
		n = sort
	}
	return &Project{Input: limited(n, q), Items: bind.AsEvalSlice(items), rawItems: items}
}

// limited returns the node of the rows of n that LIMIT of q takes. It is n
// for a query with no LIMIT.
func limited(n Node, q *bind.Query) Node {
	if q.Limit == nil {
		return n
	}
	return &Limit{Input: n, Limit: q.Limit.AsOptEval()}
}

// KeyOrder describes how a Scan's native KV key order relates to ORDER BY.
type KeyOrder uint8

const (
	NoKeyOrder KeyOrder = iota
	ForwardKeyOrder
	ReverseKeyOrder
)

// PagePlan holds the plan of a paginated SELECT: its scan, optional residual
// WHERE filter, completed ORDER BY keys, select-list items, and key-order
// classification.
type PagePlan struct {
	// Scan is the scan of a table, and nil for a read of a Stream, of a
	// DLQ, or of the unsettled events.
	Scan *Scan
	// Stream is the scan of a Stream, DeadLetters the scan of a DLQ, and
	// Unsettled the scan of the unsettled events of a Consumer or a Queue.
	// Each is nil for a read of another source.
	Stream      *StreamPage
	DeadLetters *DeadLetterPage
	Unsettled   *UnsettledPage
	Where       opt.Val[bind.EvalExpr]
	Order       []OrderKey
	Items       []bind.EvalExpr
	Correlated  []opt.Val[CorrelatedBatchSpec]
	StoredItem  []int
	KeyOrder    KeyOrder
	OneCol      []bool
}

// order returns the order of the page of p for the rows of EXPLAIN.
func (p *PagePlan) order() PageOrder {
	if p.KeyOrder == NoKeyOrder {
		return HeapPage
	}
	return KeyOrderedPage
}

// selectRoot returns the node of the rows of the result of the top-level
// query q of a SELECT, and the plan of its page when paginated is true. The
// Project at the root of a SELECT that is not paginated evaluates its items
// in batches: each row that it takes is a row of the result, as its LIMIT,
// and the Sort of its ORDER BY, are below it, and no node above it drops a
// row. So a batch reads the targets of links and runs subqueries for the
// rows of the result alone.
func selectRoot(q *bind.Query, paginated bool) (Node, *PagePlan) {
	if paginated {
		return pagedRoot(q)
	}
	root := columnar(query(q), q)
	if proj, ok := root.(*Project); ok {
		proj.Batch = true
	}
	return root, nil
}

// SwitchPlan is the plan of ORDER BY SWITCH of a SELECT: the plan of each
// branch, in the order of the text. Each branch chooses its reads for its
// own order, so one branch can read in the order of a key while another
// sorts every row.
type SwitchPlan struct {
	Of       bind.SwitchSelector
	Branches []SwitchBranchPlan
}

// SwitchBranchPlan is the plan of one branch of ORDER BY SWITCH: the node
// of the rows of the result in the order of the branch, and the plan of its
// page for a paginated SELECT.
type SwitchBranchPlan struct {
	Label string
	Root  Node
	Page  *PagePlan
}

// switchSelect builds the plan of a SELECT with ORDER BY SWITCH: the plan of
// the query with the order of each branch.
func switchSelect(s *bind.Select) *Select {
	sw := &SwitchPlan{Of: s.Switch.SwitchSelector, Branches: make([]SwitchBranchPlan, len(s.Switch.Branches))}
	for i, br := range s.Switch.Branches {
		q := s.Query
		q.Order, q.Switch = br.Order, nil
		root, page := selectRoot(&q, s.Paginated)
		sw.Branches[i] = SwitchBranchPlan{Label: br.Label, Root: root, Page: page}
	}
	return &Select{Subplans: nested(s.Nested), Columns: s.Columns, Switch: sw, ExcludingFenced: s.ExcludingFenced}
}

// pagedRoot returns the node of the rows of the paginated top-level query q
// of a SELECT, and the plan of its page.
func pagedRoot(q *bind.Query) (Node, *PagePlan) {
	rows := fromOpts(q, true)
	var where *bind.Expr
	scanNode := rows
	if f, ok := rows.(*Filter); ok {
		where = q.Where
		scanNode = f.Input
	}
	stored := make([]int, len(q.Items))
	for j, x := range q.Items {
		stored[j] = -1
		for k, key := range q.Order {
			if key.Value == x {
				stored[j] = k
				break
			}
		}
	}
	page := &PagePlan{
		Where:      where.AsOptEval(),
		Order:      orderKeysOf(q.Order),
		Items:      bind.AsEvalSlice(q.Items),
		StoredItem: stored,
	}
	switch n := scanNode.(type) {
	case *StreamScan:
		page.Stream = streamPage(n, where, q.Order)
		page.KeyOrder = page.Stream.keyOrder(q.Order)
	case *DeadLetterScan:
		page.DeadLetters = deadLetterPage(n, q.Order)
		page.KeyOrder = page.DeadLetters.keyOrder(q.Order)
	case *UnsettledScan:
		page.Unsettled = unsettledPage(n, q.Order)
		page.KeyOrder = page.Unsettled.keyOrder(q.Order)
	default:
		page.Scan = scanNode.(*Scan)
		page.KeyOrder = keyOrderMatch(q.Order, rows, true)
		_, page.OneCol = page.Scan.keyOrder()
	}
	return &Project{Input: rows, Items: bind.AsEvalSlice(q.Items), rawItems: q.Items}, page
}

// inKeyOrder reports whether the scan under the node rows gives its rows in
// the order of order: in the order of its key, or in its reverse, in which
// it then reads (Scan.Reverse).
func inKeyOrder(order []bind.SortKey, rows Node) bool {
	switch keyOrderMatch(order, rows, false) {
	case ForwardKeyOrder:
		return true
	case ReverseKeyOrder:
		orderedScan(rows, false).Reverse = true
		return true
	case NoKeyOrder:
	}
	return false
}

// orderedScan returns the scan whose order gives the order of the rows of
// the node rows, or nil when no scan does.
func orderedScan(rows Node, paginated bool) *Scan {
	if f, ok := rows.(*Filter); ok {
		rows = f.Input
	}
	if !paginated {
		if j, ok := rows.(*Join); ok {
			rows = j.Items[0].Input
		}
	}
	s, _ := rows.(*Scan)
	return s
}

// keyOrderMatch classifies whether the scan under rows produces rows in
// ForwardKeyOrder, ReverseKeyOrder, or NoKeyOrder relative to order.
func keyOrderMatch(order []bind.SortKey, rows Node, paginated bool) KeyOrder {
	s := orderedScan(rows, paginated)
	if s == nil {
		return NoKeyOrder
	}
	if s.Bitmap != nil {
		if s.Bitmap.KeyOrdered {
			if paginated && s.Bitmap.OrderByKey && s.Bitmap.OrderPKDesc {
				return ReverseKeyOrder
			}
			return ForwardKeyOrder
		}
		return NoKeyOrder
	}
	cols, one := s.keyOrder()
	matches := func(reverse bool) bool {
		next := 0
		for _, k := range order {
			pos, ok := directColPos(k.Value, &s.Table, Place{})
			if !ok {
				return false
			}
			if pos < len(one) && one[pos] {
				continue
			}
			for next < len(cols) && one[cols[next].pos] {
				next++
			}
			if next == len(cols) {
				return false
			}
			c := cols[next]
			wantDesc := reverse
			if pos != c.pos || k.Desc != wantDesc || (k.NullsFirst != wantDesc && s.Table.Def.Columns[pos].Type.Nullable()) {
				return false
			}
			next++
		}
		return true
	}
	if matches(false) {
		return ForwardKeyOrder
	}
	if matches(true) {
		return ReverseKeyOrder
	}
	return NoKeyOrder
}

// A table that is not SHARED can have a columnar projection of its sealed
// rows. A scan of every row of a tenant can read them from the projection,
// in the order of their Row IDs, when nothing above it needs the order of
// the keys: the scan of the top-level query of a SELECT that is not
// paginated, whose result has no order or is sorted by a Sort, as the
// order of the rows without ORDER BY, and of the rows whose keys of ORDER
// BY are equal, is not a promise. With LIMIT, the keys of the Sort must
// give an order with no ties, so that the scan gives the rows of the KV
// Store: a Sort whose keys can tie sorts the rows that tie by the primary
// key too (columnar). A Group whose result does not depend on
// the order of its rows reads its scan in any order too, which the run
// decides (colgroup.go).
//
// The projection does not hold the values of BYTES, JSON, and the
// collection types, and of the long STRING values. When the items of the
// SELECT read such a column, and neither WHERE nor ORDER BY reads it, a
// Materialize above the filter, the sort, and LIMIT reads its values for
// the rows of the result alone, also when only an OPTIONAL item of WHERE or
// of ORDER BY that a run omits reads it. The scan keeps the items, the keys
// of ORDER BY, and WHERE in Uses, so that a run reads only the columns that
// they read: not a column that only an OPTIONAL item that the run omits
// reads. So does the scan of the input of a Group, with its keys, the
// arguments and the FILTER of its aggregates, and WHERE.

// Materialize gives the rows of Input, a part of the rows of the table of
// Scan, each with the values of the columns at the positions Late, which a
// columnar scan of Scan can leave out: it reads them from the row in the
// table.
type Materialize struct {
	Input Node
	Scan  *Scan
	Late  []int
}

// Inputs returns the input of the node.
func (n *Materialize) Inputs() []Node { return []Node{n.Input} }

// Width returns the width of the rows of the input.
func (n *Materialize) Width() int { return n.Input.Width() }

// columnar marks the scan of root, the node of the rows of the result of
// the top-level query q of a SELECT, as Unordered when nothing above it
// needs the order of its rows, sets its Uses, and adds the Materialize of
// its late columns. It returns the root.
//
// LIMIT needs the order of the rows of its input, unless a Sort below it
// gives them an order with no ties: LIMIT keeps the first rows of the
// order of the key, and the statement evaluates WHERE and the items of the
// SELECT on those rows alone, so another order could give other rows, or
// an error that the read of the KV Store does not give. A Sort under LIMIT
// whose keys can tie takes the columns of the primary key as its last keys,
// in ascending order, so that its order has no ties whatever order the scan
// gives the rows in. They are not keys of ORDER BY: no item reads them.
func columnar(root Node, q *bind.Query) Node {
	proj, ok := root.(*Project)
	if !ok {
		return root
	}
	n := proj.Input
	lim, _ := n.(*Limit)
	if lim != nil {
		n = lim.Input
	}
	srt, _ := n.(*Sort)
	if srt != nil {
		n = srt.Input
	} else if len(q.Order) > 0 || lim != nil {
		// The scan gives the rows in the order of ORDER BY, or LIMIT keeps
		// the first rows of the order of the key.
		return root
	}
	var where *bind.Expr
	if f, ok := n.(*Filter); ok {
		where, n = q.Where, f.Input
	}
	s, ok := n.(*Scan)
	if !ok {
		return root
	}
	rawSort := q.Order
	if lim != nil && !uniqueOrder(s, rawSort) {
		pkKeys := primaryKeyOrder(s, rawSort)
		rawSort = slices.Concat(rawSort, pkKeys)
		srt.Keys = slices.Concat(srt.Keys, orderKeysOf(pkKeys))
	}
	s.Unordered = true
	var keys []*bind.Expr
	if srt != nil {
		for _, k := range rawSort {
			keys = append(keys, k.Value)
		}
	}
	uses := slices.Concat(proj.rawItems, keys)
	if where != nil {
		uses = append(uses, where)
	}
	if _, ok := readColumns(s, uses, nil); ok {
		s.uses = usesOf(uses)
	}
	if lim == nil && where == nil {
		return root
	}
	early := append(keys, where)
	late := lateColumns(s, proj.rawItems, early)
	if len(late) == 0 {
		return root
	}
	s.Late, s.early = late, early
	m := &Materialize{Input: proj.Input, Scan: s, Late: late}
	proj.Input = m
	return root
}

// attachCorrelated computes CorrelatedBatchSpec for every batched Project node
// in p and clears transient rawItems and subMeta slices before Build returns.
func attachCorrelated(p Plan) {
	var subqueries []Node
	var subMeta []bind.SubqueryMeta
	if sp, ok := p.(interface{ subplans() *Subplans }); ok {
		sub := sp.subplans()
		subqueries = sub.Subqueries
		subMeta = sub.subMeta
		defer func() { sub.subMeta = nil }()
	}
	var roots []Node
	switch p := p.(type) {
	case *Select:
		for _, r := range p.Runs() {
			if r.Page == nil {
				roots = append(roots, r.Root)
				continue
			}
			if proj, ok := r.Root.(*Project); ok {
				r.Page.Correlated = buildCorrelated(proj.rawItems, subqueries, subMeta)
				proj.rawItems = nil
			}
		}
	case *Insert:
		if p.Source != nil {
			roots = append(roots, p.Source)
		}
	case *Emit:
		if p.Source != nil {
			roots = append(roots, p.Source)
		}
	case *InsertDeadLetters:
		if p.Source != nil {
			roots = append(roots, p.Source)
		}
	}
	roots = append(roots, subqueries...)
	seen := map[Node]bool{}
	var visit func(n Node)
	visit = func(n Node) {
		if n == nil || seen[n] {
			return
		}
		seen[n] = true
		if proj, ok := n.(*Project); ok {
			if proj.Batch && len(proj.rawItems) > 0 {
				proj.Correlated = buildCorrelated(proj.rawItems, subqueries, subMeta)
			}
			proj.rawItems = nil
		}
		for _, in := range n.Inputs() {
			visit(in)
		}
	}
	for _, r := range roots {
		visit(r)
	}
}

func buildCorrelated(items []*bind.Expr, subqueries []Node, subMeta []bind.SubqueryMeta) []opt.Val[CorrelatedBatchSpec] {
	var cor []opt.Val[CorrelatedBatchSpec]
	for j, x := range items {
		spec, ok := correlatedBatchSpec(x, subqueries, subMeta)
		if !ok {
			continue
		}
		if cor == nil {
			cor = make([]opt.Val[CorrelatedBatchSpec], len(items))
		}
		cor[j] = opt.Some(spec)
	}
	return cor
}

func correlatedBatchSpec(x *bind.Expr, subqueries []Node, subMeta []bind.SubqueryMeta) (CorrelatedBatchSpec, bool) {
	if x == nil || x.Volatile {
		return CorrelatedBatchSpec{}, false
	}
	type res struct {
		q          *bind.BoundSubquery
		allowDedup bool
		ok         bool
	}
	r := bind.MatchExprForm(x.Form(), bind.ExprFormCases[res]{
		Subquery:     func(f bind.SubqueryForm) res { return res{q: f.Query, allowDedup: true, ok: true} },
		InQuery:      func(f bind.InQueryForm) res { return res{q: f.Query, ok: true} },
		TupleInQuery: func(f bind.TupleInQueryForm) res { return res{q: f.Query, ok: true} },
		Exists:       func(bind.ExistsForm) res { return res{} },
		Other:        func(bind.OtherForm) res { return res{} },
		Compare:      func(bind.CompareForm) res { return res{} },
		And:          func(bind.AndForm) res { return res{} },
		Or:           func(bind.OrForm) res { return res{} },
		Not:          func(bind.NotForm) res { return res{} },
		Between:      func(bind.BetweenForm) res { return res{} },
		In:           func(bind.InForm) res { return res{} },
		IsNull:       func(bind.IsNullForm) res { return res{} },
		Negated:      func(bind.NegatedForm) res { return res{} },
		Has:          func(bind.HasForm) res { return res{} },
		Optional:     func(bind.OptionalForm) res { return res{} },
		TupleIn:      func(bind.TupleInForm) res { return res{} },
		Const:        func(bind.ConstLeaf) res { return res{} },
		Param:        func(bind.ParamLeaf) res { return res{} },
	})
	if !r.ok || r.q.Fixed() {
		return CorrelatedBatchSpec{}, false
	}
	idx := r.q.Meta.Index
	var seek []int
	if idx < len(subqueries) {
		seek = outerCorrelationSlots(firstPlanScan(subqueries[idx]))
	}
	meta := r.q.Meta
	if idx < len(subMeta) {
		meta = subMeta[idx]
	}
	return CorrelatedBatchSpec{
		SubqueryIndex: idx,
		SeekSlots:     seek,
		DedupSlots:    meta.Slots,
		CanDedup:      r.allowDedup && !meta.Volatile && !meta.Opaque,
	}, true
}

func firstPlanScan(n Node) *Scan {
	if n == nil {
		return nil
	}
	if s, ok := n.(*Scan); ok {
		return s
	}
	for _, in := range n.Inputs() {
		if s := firstPlanScan(in); s != nil {
			return s
		}
	}
	return nil
}

func outerCorrelationSlots(s *Scan) []int {
	if s == nil {
		return nil
	}
	var slots []int
	addSlot := func(o opt.Val[int]) {
		if slot, ok := o.Get(); ok && !slices.Contains(slots, slot) {
			slots = append(slots, slot)
		}
	}
	addRange := func(r Range) {
		for _, col := range r.Columns {
			for _, eq := range col.Equal {
				if !eq.IsNull && len(eq.Values) == 1 {
					addSlot(eq.outerSlot)
				}
			}
		}
	}
	addRange(s.Range)
	if s.Bitmap != nil && s.Bitmap.Where != nil {
		var walk func(e BitmapPredicate)
		walk = func(e BitmapPredicate) {
			if e == nil {
				return
			}
			MatchBitmapPredicate(e, BitmapPredicateCases[struct{}]{
				And: func(p *AndPred) struct{} {
					for _, ch := range p.Children {
						walk(ch)
					}
					return struct{}{}
				},
				Eq: func(p *EqPred) struct{} {
					addSlot(p.outerSlot)
					return struct{}{}
				},
				PK: func(p *PKPred) struct{} {
					addRange(p.KeyRange)
					return struct{}{}
				},
				Unique: func(p *UniquePred) struct{} {
					addRange(p.KeyRange)
					return struct{}{}
				},
				Or:  func(*OrPred) struct{} { return struct{}{} },
				Not: func(*NotPred) struct{} { return struct{}{} },
				Optional: func(p *OptionalPred) struct{} {
					walk(p.Pred)
					return struct{}{}
				},
				In:           func(*InPred) struct{} { return struct{}{} },
				InQuery:      func(*InQueryPred) struct{} { return struct{}{} },
				InArray:      func(*InArrayPred) struct{} { return struct{}{} },
				Range:        func(*RangePred) struct{} { return struct{}{} },
				IsNull:       func(*IsNullPred) struct{} { return struct{}{} },
				Has:          func(*HasPred) struct{} { return struct{}{} },
				HasAny:       func(*HasAnyPred) struct{} { return struct{}{} },
				HasAll:       func(*HasAllPred) struct{} { return struct{}{} },
				Link:         func(*LinkPred) struct{} { return struct{}{} },
				NotDistinct:  func(*NotDistinctPred) struct{} { return struct{}{} },
				TupleInQuery: func(*TupleInQueryPred) struct{} { return struct{}{} },
				SemiJoin:     func(*SemiJoinPred) struct{} { return struct{}{} },
			})
		}
		walk(s.Bitmap.Where)
	}
	return slots
}

// primaryKeyOrder returns the keys of the columns of the primary key of the
// table of the scan s that keys do not hold as columns, in ascending order.
// A scan of one tenant needs no key of the tenant column.
func primaryKeyOrder(s *Scan, keys []bind.SortKey) []bind.SortKey {
	def := s.Table.Def
	var out []bind.SortKey
	for _, id := range def.PrimaryKey.Columns {
		if def.HasTenant() && id == def.TenantColumn && !s.Table.EveryTenant() {
			continue
		}
		pos, _ := def.ColumnIndex(id)
		slot := s.at.Offset + pos
		if slices.ContainsFunc(keys, func(k bind.SortKey) bool {
			ks, ok := k.Value.LocalSlot()
			return ok && ks == slot
		}) {
			continue
		}
		col := def.Columns[pos]
		out = append(out, bind.SortKey{Value: bind.ColumnAt(slot, s.at.Item, col.Name, col.Type)})
	}
	return out
}

// uniqueOrder reports whether the keys give the rows of the scan s an order
// with no ties: they hold, as columns, each column of the primary key of
// its table, or of a UNIQUE constraint whose columns do not allow NULL. A
// scan of one tenant needs no key of the tenant column.
func uniqueOrder(s *Scan, keys []bind.SortKey) bool {
	def := s.Table.Def
	sorted := make([]bool, len(def.Columns))
	for _, k := range keys {
		if slot, ok := k.Value.LocalSlot(); ok && slot < len(sorted) {
			sorted[slot] = true
		}
	}
	covers := func(cols []catalog.ColumnID) bool {
		for _, id := range cols {
			if def.HasTenant() && id == def.TenantColumn && !s.Table.EveryTenant() {
				continue
			}
			pos, ok := def.ColumnIndex(id)
			if !ok || !sorted[pos] || def.Columns[pos].Type.Nullable() {
				return false
			}
		}
		return true
	}
	return covers(def.PrimaryKey.Columns) || slices.ContainsFunc(def.Uniques, func(u catalog.Unique) bool { return covers(u.Columns) })
}

// use is an expression that a node above a scan evaluates on its rows: in
// each run when optional is absent, and otherwise in a run that does not omit
// that OPTIONAL item, such as the argument of an aggregate of the item.
type use struct {
	x        *bind.Expr
	optional opt.Val[bind.OptionalID]
}

// usesOf returns the uses of the expressions xs, which each run evaluates.
func usesOf(xs []*bind.Expr) []use {
	uses := make([]use, len(xs))
	for i, x := range xs {
		uses[i] = use{x: x}
	}
	return uses
}

// exprsOf returns the expressions of uses that a run evaluates: not those
// of the OPTIONAL items for which omitted holds. omitted can be nil.
func exprsOf(uses []use, omitted func(item bind.OptionalID) bool) []*bind.Expr {
	xs := make([]*bind.Expr, 0, len(uses))
	for _, u := range uses {
		if id, ok := u.optional.Get(); ok && omitted != nil && omitted(id) {
			continue
		}
		xs = append(xs, u.x)
	}
	return xs
}

// Needed returns the positions of the columns of the table that the
// expressions of uses read in a run in env, in their order: not in the
// OPTIONAL items that the run omits. ok is false when the scan has no uses.
func (s *Scan) Needed(env *bind.Env) (pos []int, ok bool) {
	if s.uses == nil {
		return nil, false
	}
	omitted := func(item bind.OptionalID) bool { return env.Omitted.Omitted(item) }
	return readColumns(s, exprsOf(s.uses, omitted), omitted)
}

// LateIn returns the positions of Late whose values a run in env leaves to
// the Materialize: not those that the expressions of early read in the
// run, as an OPTIONAL item that the run does not omit can.
func (s *Scan) LateIn(env *bind.Env) []int {
	early, ok := readColumns(s, s.early, func(item bind.OptionalID) bool { return env.Omitted.Omitted(item) })
	if !ok {
		return nil
	}
	return slices.DeleteFunc(slices.Clone(s.Late), func(pos int) bool { return slices.Contains(early, pos) })
}

// readColumns returns the positions of the columns of the table of s that
// the expressions xs read, in their order, and false when it cannot tell
// the columns that one of them reads. An OPTIONAL item for which omitted
// holds reads no column.
func readColumns(s *Scan, xs []*bind.Expr, omitted func(item bind.OptionalID) bool) ([]int, bool) {
	width := len(s.Table.Def.Columns)
	read := make([]bool, width)
	for _, x := range xs {
		if x != nil && !readSlots(x, width, read, omitted) {
			return nil, false
		}
	}
	pos := []int{}
	for i, r := range read {
		if r {
			pos = append(pos, i)
		}
	}
	return pos, true
}

// lateColumns returns the positions of the columns of the table of s that
// the expressions items read, and the expressions eager do not, other than
// in their OPTIONAL items, whose values a columnar scan can leave out: the
// columns of a type of variable size. A run leaves out those that eager
// does not read in the run (Scan.LateIn). It returns nil when it cannot
// tell the columns that an expression reads.
func lateColumns(s *Scan, items, eager []*bind.Expr) []int {
	width := len(s.Table.Def.Columns)
	read := make([]bool, width)
	for _, x := range items {
		if !readSlots(x, width, read, nil) {
			return nil
		}
	}
	early := make([]bool, width)
	for _, x := range eager {
		if x != nil && !readSlots(x, width, early, func(bind.OptionalID) bool { return true }) {
			return nil
		}
	}
	var late []int
	for pos, c := range s.Table.Def.Columns {
		if read[pos] && !early[pos] && variableSize(c.Type) {
			late = append(late, pos)
		}
	}
	return late
}

// readSlots sets in read the positions of the columns of the row of width
// columns that x reads, and returns false when x reads the row other than
// through its operands: a subquery or a path. An OPTIONAL item for which
// omitted holds reads no column.
func readSlots(x *bind.Expr, width int, read []bool, omitted func(item bind.OptionalID) bool) bool {
	if omitted != nil {
		isOmitted := bind.MatchExprForm(x.Form(), bind.ExprFormCases[bool]{
			Optional:     func(f bind.OptionalForm) bool { return omitted(f.Item) },
			Other:        func(bind.OtherForm) bool { return false },
			Compare:      func(bind.CompareForm) bool { return false },
			And:          func(bind.AndForm) bool { return false },
			Or:           func(bind.OrForm) bool { return false },
			Not:          func(bind.NotForm) bool { return false },
			Between:      func(bind.BetweenForm) bool { return false },
			In:           func(bind.InForm) bool { return false },
			IsNull:       func(bind.IsNullForm) bool { return false },
			Negated:      func(bind.NegatedForm) bool { return false },
			Has:          func(bind.HasForm) bool { return false },
			TupleIn:      func(bind.TupleInForm) bool { return false },
			InQuery:      func(bind.InQueryForm) bool { return false },
			TupleInQuery: func(bind.TupleInQueryForm) bool { return false },
			Exists:       func(bind.ExistsForm) bool { return false },
			Subquery:     func(bind.SubqueryForm) bool { return false },
			Const:        func(bind.ConstLeaf) bool { return false },
			Param:        func(bind.ParamLeaf) bool { return false },
		})
		if isOmitted {
			return true
		}
	}
	if o, ok := x.Origin.Get(); ok {
		type res struct {
			slot   int
			isLink bool
			local  bool
		}
		r := bind.MatchColumnOrigin(o, bind.ColumnOriginCases[res]{
			Local: func(slot int) res { return res{slot: slot, local: true} },
			Outer: func(int) res { return res{} },
			Link:  func(bind.LinkColumn) res { return res{isLink: true} },
		})
		if r.local {
			if r.slot < width {
				read[r.slot] = true
			}
			return true
		}
		if r.isLink {
			return false
		}
	}
	switch {
	case x.Queries:
		return false
	case x.Deps.Items == 0:
		return true
	}
	ops := x.Operands()
	if len(ops) == 0 {
		return false
	}
	return !slices.ContainsFunc(ops, func(op *bind.Expr) bool { return !readSlots(op, width, read, omitted) })
}

// variableSize reports whether the values of the type t can be too large
// for a columnar projection to hold: each type but the scalar types of a
// fixed size.
func variableSize(t types.Type) bool {
	//exhaustive:ignore
	switch t.ValueType().Kind() {
	case types.Bool, types.Int64, types.Uint64, types.Float64, types.Decimal, types.Timestamp, types.Date, types.Interval, types.UUID:
		return false
	}
	return true
}
