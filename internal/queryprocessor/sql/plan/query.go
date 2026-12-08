package plan

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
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
	return distinct(&Project{Input: grouped(from(q), q), Items: q.Items}, q)
}

// sortedResult returns the node of the rows of the result of q, from the
// node rows of the rows of its result before ORDER BY: it sorts them by
// ORDER BY, whose expressions read those rows, and takes the rows of LIMIT.
func sortedResult(rows Node, q *bind.Query) Node {
	n := rows
	if len(q.Order) > 0 {
		n = &Sort{Input: n, Keys: q.Order}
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
		sort := &Sort{Input: n, Keys: q.Order}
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
	return &Project{Input: limited(n, q), Items: items}
}

// limited returns the node of the rows of n that LIMIT of q takes. It is n
// for a query with no LIMIT.
func limited(n Node, q *bind.Query) Node {
	if q.Limit == nil {
		return n
	}
	return &Limit{Input: n, Limit: q.Limit}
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
	// Scan is the scan of a table, and nil for a read of a Stream or of a
	// DLQ.
	Scan *Scan
	// Stream is the scan of a Stream, and DeadLetters the scan of a DLQ.
	// Each is nil for a read of another source.
	Stream      *StreamPage
	DeadLetters *DeadLetterPage
	Where       *bind.Expr
	Order       []bind.SortKey
	Items       []*bind.Expr
	StoredItem  []int
	KeyOrder    KeyOrder
	OneCol      []bool
}

// paginatedSelect builds the plan of a paginated SELECT statement.
func paginatedSelect(s *bind.Select) *Select {
	rows := fromOpts(&s.Query, true)
	var where *bind.Expr
	scanNode := rows
	if f, ok := rows.(*Filter); ok {
		where = f.Cond
		scanNode = f.Input
	}
	stored := make([]int, len(s.Items))
	for j, x := range s.Items {
		stored[j] = -1
		for k, key := range s.Order {
			if key.Value == x {
				stored[j] = k
				break
			}
		}
	}
	page := &PagePlan{
		Where:      where,
		Order:      s.Order,
		Items:      s.Items,
		StoredItem: stored,
	}
	switch n := scanNode.(type) {
	case *StreamScan:
		page.Stream = streamPage(n, where, s.Order)
		page.KeyOrder = page.Stream.keyOrder(s.Order)
	case *DeadLetterScan:
		page.DeadLetters = deadLetterPage(n, s.Order)
		page.KeyOrder = page.DeadLetters.keyOrder(s.Order)
	default:
		page.Scan = scanNode.(*Scan)
		page.KeyOrder = keyOrderMatch(s.Order, rows, true)
		_, page.OneCol = page.Scan.keyOrder()
	}
	return &Select{
		Subplans: nested(s.Nested),
		Columns:  s.Columns,
		Root:     &Project{Input: rows, Items: s.Items},
		Page:     page,
	}
}

// timeKeyOrder classifies the order of the rows of s, a scan of an
// Append-Only table, relative to order. The rows of one tenant are in the
// order of their time index values, and of their sequence numbers for the
// same value: an order of the column of TIME INDEX alone, or of that column
// and then the hidden sequence number in the same direction. A scan of
// every tenant gives the rows of each tenant apart, so in no such order.
func (s *Scan) timeKeyOrder(order []bind.SortKey) KeyOrder {
	def := s.Table.Def
	if s.Table.EveryTenant() || len(order) == 0 || order[0].Value.Slot != s.Time.Pos {
		return NoKeyOrder
	}
	switch rest := order[1:]; {
	case len(rest) == 0:
	case len(rest) == 1 && rest[0].Value.Slot == len(def.Columns) && s.Time.Seq && rest[0].Desc == order[0].Desc:
	default:
		return NoKeyOrder
	}
	if order[0].Desc != s.Time.Reverse {
		return ReverseKeyOrder
	}
	return ForwardKeyOrder
}

// inKeyOrder reports whether the rows of the node rows are in the forward order
// of order.
func inKeyOrder(order []bind.SortKey, rows Node) bool {
	return keyOrderMatch(order, rows, false) == ForwardKeyOrder
}

// keyOrderMatch classifies whether the scan under rows produces rows in
// ForwardKeyOrder, ReverseKeyOrder, or NoKeyOrder relative to order.
func keyOrderMatch(order []bind.SortKey, rows Node, paginated bool) KeyOrder {
	if f, ok := rows.(*Filter); ok {
		rows = f.Input
	}
	if !paginated {
		if j, ok := rows.(*Join); ok {
			rows = j.Items[0].Input
		}
	}
	s, ok := rows.(*Scan)
	if !ok {
		return NoKeyOrder
	}
	if s.Time != nil {
		return s.timeKeyOrder(order)
	}
	if s.Bitmap != nil {
		if s.Bitmap.KeyOrdered {
			if paginated && s.Bitmap.OrderByPK && s.Bitmap.OrderPKDesc {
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
