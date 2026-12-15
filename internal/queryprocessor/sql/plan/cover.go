package plan

import (
	"slices"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
)

// A Sort holds the rows of its input, and counts each row in the working
// memory of the statement by the size of the rows of the tables that it comes
// from, as the tables store them. So does the statement for the rows of a
// subquery whose values it keeps (bind.Subquery.KeepsRows). That size passes
// up from a Scan through the nodes that give the rows of their inputs as they
// are or joined, and from the query of a WITH through each WithScan that reads
// it. A Group gives rows of the values that it computes, with the size of
// those values. So each scan under a Sort or a kept subquery, up to a Group,
// gives whole rows, which it reads from the table. Every other scan of a query
// gives the columns that the statement reads, in Columns: the keys of its read
// can hold them all, and the scan then reads no row. The scan of the table of
// an UPDATE or a DELETE, and the scan of a paginated SELECT, hold their rows
// by that size too, so they are no scan of a query here.
//
// A Project that evaluates its items in batches holds the rows of its input
// too, by their size, until it evaluates them. A scan whose rows reach it
// through no Group and no Sort is SizedColumns: its rows of Columns count
// the size of the row in the table, which a .cpart file does not store.
// So is a scan whose rows reach a Sort or a kept subquery through a node
// that gives them another size from that size, such as the Project of a
// WITH or of a part of a UNION: the node counts the bytes of the row in the
// table, and the file stores the size that a Sort holds the whole row by.

// cover sets the Columns of each scan of the queries of the plan p whose rows
// nothing holds by their size.
func cover(p Plan) {
	var subqueries []Node
	var keepsRows []bool
	if s, ok := p.(interface{ subplans() *Subplans }); ok {
		subqueries, keepsRows = s.subplans().Subqueries, s.subplans().keepsRows
	}
	var roots []Node
	switch p := p.(type) {
	case *Select:
		for _, r := range p.Runs() {
			if r.Page == nil {
				roots = append(roots, r.Root)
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

	// held holds the scans whose rows a node holds by their size, and
	// changed, those whose size a node changes on its way there.
	held, changed := map[*Scan]bool{}, map[*Scan]bool{}
	type step struct {
		n      Node
		change bool
	}
	var hold func(n Node, change bool, seen map[step]bool)
	hold = func(n Node, change bool, seen map[step]bool) {
		if seen[step{n, change}] {
			return
		}
		seen[step{n, change}] = true
		switch n := n.(type) {
		case *Scan:
			held[n] = true
			changed[n] = changed[n] || change
			return
		case *Group:
			return
		case *WithScan:
			hold(subqueries[n.Query], change, seen)
			return
		case *Filter, *Limit, *Union, *Distinct, *Materialize:
		case *Sort:
			// A Sort gives its rows with the size that it holds, which
			// its own hold settles.
			change = false
		default:
			// A Project and a Join change the size of the rows of their
			// inputs.
			change = true
		}
		for _, in := range n.Inputs() {
			hold(in, change, seen)
		}
	}
	for i, n := range subqueries {
		if keepsRows[i] {
			hold(n, false, map[step]bool{})
		}
	}
	sized := map[*Scan]bool{}
	var size func(n Node, seen map[Node]bool)
	size = func(n Node, seen map[Node]bool) {
		if seen[n] {
			return
		}
		seen[n] = true
		switch n := n.(type) {
		case *Scan:
			sized[n] = true
			return
		case *Group, *Sort:
			return
		case *WithScan:
			size(subqueries[n.Query], seen)
			return
		}
		for _, in := range n.Inputs() {
			size(in, seen)
		}
	}
	var scans []*Scan
	seen := map[Node]bool{}
	var visit func(n Node)
	visit = func(n Node) {
		if seen[n] {
			return
		}
		seen[n] = true
		switch n := n.(type) {
		case *Scan:
			scans = append(scans, n)
		case *Sort:
			hold(n.Input, false, map[step]bool{})
		case *Project:
			if n.Batch && slices.ContainsFunc(n.Items, (*bind.Expr).Batched) {
				size(n.Input, map[Node]bool{})
			}
		}
		for _, in := range n.Inputs() {
			visit(in)
		}
	}
	for _, r := range roots {
		visit(r)
	}
	for _, s := range scans {
		if !held[s] {
			s.Columns = s.Table.Reads.Positions()
			s.SizedColumns = sized[s]
		}
		if changed[s] {
			s.SizedColumns = true
		}
	}
}

// ColumnsIn returns the positions of Columns that a run in env reads: not
// those that only the OPTIONAL items that the run omits read. A run reads
// no key and no row for such a column, so a commit that changes it does
// not conflict with the run.
func (s *Scan) ColumnsIn(env *bind.Env) []int {
	omits := func(pos int) bool {
		return s.Table.Reads.Omits(pos, func(item int) bool { return env.Omitted.Omitted(item) })
	}
	if !slices.ContainsFunc(s.Columns, omits) {
		return s.Columns
	}
	return slices.DeleteFunc(slices.Clone(s.Columns), omits)
}
