package plan

import (
	"cmp"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// Explain is the plan of EXPLAIN: the plan of its statement, which does not
// run. Reads of Of gives the rows of EXPLAIN.
type Explain struct {
	Of Plan
}

func (*Explain) planned()           {}
func (*Explain) subplans() Subplans { return Subplans{} }

// topSource returns the base scan of the top-level query of the plan p of a
// SELECT: the first scan under its root, in the order of the inputs of each
// node, depth first. A UNION whose first part reads no table, as a part of
// constants does, takes the scan of a later part. It is nil for the plan of
// another statement, and for a query that has no scan.
func topSource(p Plan) Node {
	s, ok := p.(*Select)
	if !ok || s.Root == nil {
		return nil
	}
	var first func(n Node) Node
	first = func(n Node) Node {
		switch n.(type) {
		case *Scan, *StreamScan, *DeadLetterScan, *UnsettledScan, *CompletedScan:
			return n
		}
		for _, in := range n.Inputs() {
			if f := first(in); f != nil {
				return f
			}
		}
		return nil
	}
	return first(s.Root)
}

// switchReads returns the reads of the SELECT s with ORDER BY SWITCH. The
// top-level reads of each branch come once for each branch, with its label,
// in the order of the branches: the reads of the indexes by whose values the
// branch orders its rows, in the order of its ORDER BY, or the base read of
// the branch when it sorts the rows. The other reads come without a label.
// A read that several branches make comes once: the n-th occurrence of a
// read in a branch is the n-th occurrence of it in each other branch, so two
// subqueries of one branch that read alike give two rows. The other reads
// of the base scan, and the reads before the first top-level read of a
// branch, come before the top-level reads, and the others after them, so
// the reads of the indexes that WHERE narrows stay together. A top-level
// read of an index that WHERE narrows is the filter of WHERE too, which the
// branches share: the read comes before the top-level reads without a label
// too. The reads of one path keep the
// order of the keys of its target: the primary key first, and then the
// indexes in the order of their names, whatever branch reads each.
func switchReads(s *Select) []Read {
	var before, tops, after []Read
	// merged tracks the occurrences and list indices of each read in before
	// and after so optionality and scope merge across branches regardless of
	// branch order.
	type entry struct {
		read Read
		n    int
		idx  int
	}
	var mergedBefore, mergedAfter []*entry
	find := func(list []*entry, r Read) *entry {
		for _, c := range list {
			if c.read.same(r) {
				return c
			}
		}
		return nil
	}
	for i, br := range s.Switch.Branches {
		var ownBefore, ownAfter []*entry
		add := func(list []Read, own *[]*entry, merged *[]*entry, r Read) []Read {
			o := find(*own, r)
			if o == nil {
				o = &entry{read: r}
				*own = append(*own, o)
			}
			o.n++
			m := find(*merged, r)
			if m == nil {
				m = &entry{read: r, idx: len(list)}
				*merged = append(*merged, m)
			}
			if o.n <= m.n {
				if o.n == 1 && m.idx < len(list) {
					list[m.idx].Optional = list[m.idx].Optional && r.Optional
					list[m.idx].Scope = mergeScope(list[m.idx].Scope, r.Scope)
				}
				return list
			}
			m.n++
			m.idx = len(list)
			return append(list, r)
		}
		run := s.Branch(i)
		sorts := sortsRows(run)
		var order PageOrder
		if run.Page != nil {
			order = run.Page.order()
		}
		var branch []Read
		for _, r := range Reads(run) {
			switch {
			case r.top || r.sort > 0:
				if r.KeyType == catalog.KeyTypeIndex && len(r.RangeColumns) > 0 && (sorts || r.sort > 0) {
					filter := r
					filter.top, filter.sort, filter.Order = false, 0, NotPaged
					before = add(before, &ownBefore, &mergedBefore, filter)
				}
				r.SortBranch, r.Order = br.Label, order
				branch = append(branch, r)
			case len(branch) > 0 && !r.base:
				after = add(after, &ownAfter, &mergedAfter, r)
			default:
				before = add(before, &ownBefore, &mergedBefore, r)
			}
		}
		slices.SortStableFunc(branch, func(a, b Read) int { return cmp.Compare(a.sort, b.sort) })
		tops = append(tops, branch...)
	}
	return slices.Concat(keyOrderOfPaths(before), tops, keyOrderOfPaths(after))
}

// sortsRows reports whether the run s of a SELECT sorts the rows of its
// base scan, rather than reading them in the order of a key: its page has no
// key order, or a sort is above the base scan.
func sortsRows(s *Select) bool {
	if s.Page != nil {
		return s.Page.KeyOrder == NoKeyOrder
	}
	top := topSource(s)
	var above func(n Node) (found, sorted bool)
	above = func(n Node) (found, sorted bool) {
		if n == top {
			return true, false
		}
		for _, in := range n.Inputs() {
			if f, sorted := above(in); f {
				_, sort := n.(*Sort)
				return true, sorted || sort
			}
		}
		return false, false
	}
	_, sorted := above(s.Root)
	return top != nil && sorted
}

// keyOrderOfPaths returns reads with the reads of each path together, in the
// order of the keys of the target of the path, at the place of the first
// read of the path. The other reads keep their order.
func keyOrderOfPaths(reads []Read) []Read {
	type placed struct {
		read  Read
		group int
	}
	all := make([]placed, len(reads))
	for i, r := range reads {
		all[i] = placed{read: r, group: i}
		if !r.path {
			continue
		}
		for j := range i {
			if o := reads[j]; o.path && o.ObjectType == r.ObjectType && o.Schema == r.Schema && o.Object == r.Object && o.Path == r.Path && o.Check == r.Check {
				all[i].group = j
				break
			}
		}
	}
	slices.SortStableFunc(all, func(a, b placed) int {
		if c := cmp.Compare(a.group, b.group); c != 0 || !a.read.path {
			return c
		}
		return cmp.Or(cmp.Compare(keyRank(a.read.KeyType), keyRank(b.read.KeyType)), strings.Compare(a.read.KeyName, b.read.KeyName), cmp.Compare(len(a.read.RangeColumns), len(b.read.RangeColumns)))
	})
	out := make([]Read, len(all))
	for i, p := range all {
		out[i] = p.read
	}
	return out
}

// dedupAndSortReads merges rows with the same key type, key name, and range
// columns within one scan occurrence (optional is logical AND, scope takes
// precedence FULL > ADAPTIVE > CANDIDATES) and sorts by key rank, key name,
// and length of range_columns ascending.
func dedupAndSortReads(reads []Read) []Read {
	if len(reads) <= 1 {
		return reads
	}
	out := make([]Read, 0, len(reads))
	for _, r := range reads {
		idx := -1
		for i, existing := range out {
			if existing.KeyType == r.KeyType && existing.KeyName == r.KeyName && slices.Equal(existing.RangeColumns, r.RangeColumns) {
				idx = i
				break
			}
		}
		if idx < 0 {
			out = append(out, r)
			continue
		}
		out[idx].Optional = out[idx].Optional && r.Optional
		out[idx].Scope = mergeScope(out[idx].Scope, r.Scope)
	}
	slices.SortFunc(out, func(a, b Read) int {
		return cmp.Or(
			cmp.Compare(keyRank(a.KeyType), keyRank(b.KeyType)),
			strings.Compare(a.KeyName, b.KeyName),
			cmp.Compare(len(a.RangeColumns), len(b.RangeColumns)),
		)
	})
	return out
}

// keyRank returns the place of a key of the type keyType among the reads of
// one target: the primary key, the unique keys, and then the indexes.
func keyRank(keyType string) int {
	switch keyType {
	case catalog.KeyTypePrimaryKey:
		return 0
	case catalog.KeyTypeIndex:
		return 2
	}
	return 1
}

// same reports whether r and o are one read occurrence, apart from the order
// of a page, optionality, and read_scope.
func (r Read) same(o Read) bool {
	return r.ObjectType == o.ObjectType && r.Schema == o.Schema && r.Object == o.Object &&
		r.KeyType == o.KeyType && r.KeyName == o.KeyName && r.Path == o.Path &&
		slices.Equal(r.RangeColumns, o.RangeColumns) && r.Check == o.Check
}
