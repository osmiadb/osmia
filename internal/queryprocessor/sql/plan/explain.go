package plan

import "slices"

// Explain is the plan of EXPLAIN: the plan of its statement, which does not
// run. Reads of Of gives the rows of EXPLAIN.
type Explain struct {
	Of Plan
}

func (*Explain) planned() {}

// topSource returns the base scan of the top-level query of the plan p of a
// SELECT: the first source under its root, through the first input of each
// node. It is nil for the plan of another statement, and for a query whose
// first source is no scan.
func topSource(p Plan) Node {
	s, ok := p.(*Select)
	if !ok || s.Root == nil {
		return nil
	}
	n := s.Root
	for {
		switch n.(type) {
		case *Scan, *StreamScan, *DeadLetterScan:
			return n
		}
		in := n.Inputs()
		if len(in) == 0 {
			return nil
		}
		n = in[0]
	}
}

// switchReads returns the reads of the SELECT s with ORDER BY SWITCH. The
// reads that the branches share, such as the reads of the indexes of WHERE,
// come once each, without a label. The top-level read of each branch comes
// once for each branch, with its label, in the order of the branches, at the
// place of the top-level read: the read of the index by whose order the
// branch reads, or the base read of the branch when it sorts the rows. The
// shared reads before the top-level reads of the branches come before
// them, and the others after them.
func switchReads(s *Select) []Read {
	var before, tops, after []Read
	add := func(list []Read, r Read) []Read {
		if slices.ContainsFunc(before, r.same) || slices.ContainsFunc(after, r.same) {
			return list
		}
		return append(list, r)
	}
	for i, br := range s.Switch.Branches {
		seen := false
		for _, r := range Reads(s.Branch(i)) {
			switch {
			case r.top:
				r.SortBranch, seen = br.Label, true
				tops = append(tops, r)
			case seen:
				after = add(after, r)
			default:
				before = add(before, r)
			}
		}
	}
	return slices.Concat(before, tops, after)
}

// same reports whether r and o are one read, apart from the order of a page.
func (r Read) same(o Read) bool {
	return r.ObjectType == o.ObjectType && r.Schema == o.Schema && r.Object == o.Object &&
		r.KeyType == o.KeyType && r.KeyName == o.KeyName && r.Path == o.Path &&
		slices.Equal(r.RangeColumns, o.RangeColumns) && r.Check == o.Check && r.Optional == o.Optional
}
