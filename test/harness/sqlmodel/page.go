package sqlmodel

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/history"
)

// Paged is every row of a paginated query of one table on a state, in the
// completed order of the pages: the items of ORDER BY, and then each column
// of the primary key that no item names as a whole, in the direction of the
// last item. A page of the query is a run of these rows.
type Paged struct {
	// Rows are the rows of the query in the completed order.
	Rows []PagedRow
	// RangeKeys are the keys, in the completed order, of the rows of the
	// table in the range of the primary key that the condition of the query
	// gives (keyTerms), also of the rows that the rest of the condition
	// does not pass, and HasWhere says that the query has a condition. The
	// server reads such a row to know whether a page has more rows.
	RangeKeys [][]Value
	HasWhere  bool
	// Fails holds the reasons of the errors that the query can end with.
	Fails Failures
	order []sortKey
}

// PagedRow is a row of a paginated query: the values of its completed order
// (Key), the values of its columns, and the text of the values of its
// columns (history.RowText).
type PagedRow struct {
	Key    []Value
	Values []Value
	Text   string
}

// Compare returns the order of the keys a and b of two rows of p.
func (p *Paged) Compare(a, b []Value) (int, error) {
	if len(a) != len(p.order) || len(b) != len(p.order) {
		return 0, fmt.Errorf("the keys of %d and %d values do not match %d columns of the order", len(a), len(b), len(p.order))
	}
	for i, k := range p.order {
		c, err := SortOrder(a[i], b[i], k.desc, k.nullsFirst)
		if err != nil || c != 0 {
			return c, err
		}
	}
	return 0, nil
}

// Page returns every row of the bound paginated query b on the state of tx,
// in the completed order of its pages: a query of one SELECT part without
// WITH, GROUP BY, or DISTINCT, whose FROM item is a table, with ORDER BY. It
// returns a *FailError when the query fails on the state.
func (tx *Tx) Page(b *Bound) (*Paged, error) {
	q, ok := b.stmt.(*syntax.Query)
	if !ok || len(q.Selects) != 1 || len(q.With) > 0 || len(q.OrderBy) == 0 {
		return nil, NotRunForm("a paginated query of a form that the model does not run")
	}
	s := q.Selects[0]
	sb := b.selects[s]
	qb := b.queries[q]
	switch {
	case sb.from == nil || sb.from.table == 0 || sb.from.events != nil || sb.grouped || s.Distinct:
		return nil, NotRunForm("a paginated query of a form that the model does not run")
	case qb.orderErr != nil:
		return nil, qb.orderErr
	}
	qr := newQueryRun(b, tx, tx.tenant, evaluator{params: b.params, ids: tx.opts.Volatile, inserted: tx.lastInserted})
	if err := qr.readTables(); err != nil {
		return nil, err
	}
	it, err := qr.table(sb.from.table)
	if err != nil {
		return nil, err
	}
	t := it.t
	order := slices.Clone(qb.order)
	whole := map[int]bool{}
	for _, k := range order {
		if pos, ok := qr.wholeColumn(k.expr); ok {
			whole[pos] = true
		}
	}
	last := order[len(order)-1]
	var pk []int
	for _, id := range t.PrimaryKey.Columns {
		pos, ok := t.ColumnIndex(id)
		if !ok {
			return nil, fmt.Errorf("the primary key of the table %d has the column ID %d, which the table does not have", t.ID, id)
		}
		if !whole[pos] {
			whole[pos] = true
			pk = append(pk, pos)
			order = append(order, sortKey{desc: last.desc, nullsFirst: last.desc})
		}
	}
	keyOf := func(row, tableRow []Value) []Value {
		key := make([]Value, 0, len(order))
		for _, k := range qb.order {
			key = append(key, row[k.pos])
		}
		for _, pos := range pk {
			key = append(key, ResultValue(tableRow[pos]))
		}
		return key
	}
	out := &Paged{HasWhere: s.Where != nil, order: order}
	base := &frame{}
	rel := newRelation(sb.cols)
	pass, fails, failed, err := qr.evaluator(base).pick(t, s.Where, it.rows, tx.tenant == "")
	if err != nil {
		return nil, err
	}
	rel.fails |= fails
	rel.ok = rel.ok && !failed
	for _, r := range pass {
		n := len(rel.rows)
		if err := qr.project(s, sb, qr.evaluator(base.one(t, r.Values)), &rel); err != nil {
			return nil, err
		}
		row := rel.rows[n]
		cols := row[:len(sb.cols):len(sb.cols)]
		out.Rows = append(out.Rows, PagedRow{Key: keyOf(row, r.Values), Values: cols, Text: history.RowText(cols)})
	}
	out.Fails = rel.fails
	if !rel.ok {
		return nil, &FailError{Fails: rel.fails, What: "the paginated read"}
	}
	var sortErr error
	slices.SortStableFunc(out.Rows, func(a, b PagedRow) int {
		c, err := out.Compare(a.Key, b.Key)
		if err != nil {
			sortErr = err
		}
		return c
	})
	if sortErr != nil {
		return nil, NotRunForm("ORDER BY of values without an order: %v", sortErr)
	}
	if s.Where == nil {
		return out, nil
	}
	ev := qr.evaluator(base)
	terms := ev.keyTerms(t, s.Where)
	for _, r := range it.rows {
		ev.frame = base.one(t, r.Values)
		inside, _, err := ev.keyInside(terms)
		if err != nil {
			return nil, err
		}
		if !inside {
			continue
		}
		probe := newRelation(sb.cols)
		if err := qr.project(s, sb, ev, &probe); err != nil {
			return nil, err
		}
		if probe.ok {
			out.RangeKeys = append(out.RangeKeys, keyOf(probe.rows[0], r.Values))
		}
	}
	slices.SortStableFunc(out.RangeKeys, func(a, b []Value) int {
		c, _ := out.Compare(a, b)
		return c
	})
	return out, nil
}

// wholeColumn returns the position of the column of the FROM item of the
// level that the bound expression e reads as a whole.
func (qr *queryRun) wholeColumn(e syntax.Expr) (int, bool) {
	ref, ok := e.(*syntax.ColumnRef)
	if !ok {
		return 0, false
	}
	cr := qr.b.refs[ref]
	if cr == nil || cr.up != 0 || cr.item != 0 || len(cr.path.hops) > 0 || len(cr.path.fields) > 0 || cr.path.proj != nil {
		return 0, false
	}
	return cr.path.col, true
}
