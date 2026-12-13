package plan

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
		if p.Switch == nil && p.Page == nil {
			roots = append(roots, p.Root)
		}
		for _, br := range p.Switch.branches() {
			if br.Page == nil {
				roots = append(roots, br.Root)
			}
		}
	case *Insert:
		if p.Source != nil {
			roots = append(roots, p.Source)
		}
	case *Emit:
		roots = append(roots, p.Source)
	}
	roots = append(roots, subqueries...)

	held := map[*Scan]bool{}
	var hold func(n Node, seen map[Node]bool)
	hold = func(n Node, seen map[Node]bool) {
		if seen[n] {
			return
		}
		seen[n] = true
		switch n := n.(type) {
		case *Scan:
			held[n] = true
			return
		case *Group:
			return
		case *WithScan:
			hold(subqueries[n.Query], seen)
			return
		}
		for _, in := range n.Inputs() {
			hold(in, seen)
		}
	}
	for i, n := range subqueries {
		if keepsRows[i] {
			hold(n, map[Node]bool{})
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
			hold(n.Input, map[Node]bool{})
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
		}
	}
}
