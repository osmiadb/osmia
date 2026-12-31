package scanplan

// NarrowCols is the static count of leading columns of a walked key that a
// predicate narrows (0 when unnarrowed).
type NarrowCols int

// Unnarrowed returns the NarrowCols value for an unnarrowed read (0).
func Unnarrowed() NarrowCols { return 0 }

// NarrowedCols returns a NarrowCols for cols leading key columns. It panics
// when cols is negative.
func NarrowedCols(cols int) NarrowCols {
	if cols < 0 {
		panic("scanplan.NarrowedCols: negative column count")
	}
	return NarrowCols(cols)
}

// Cols returns the count of leading key columns narrowed by n.
func (n NarrowCols) Cols() int { return int(n) }

// IsNarrowed reports whether n narrows at least one leading key column.
func (n NarrowCols) IsNarrowed() bool { return n > 0 }

// And combines two conjuncts on the same key, keeping the wider narrowing.
func (n NarrowCols) And(o NarrowCols) NarrowCols { return max(n, o) }

// Or combines two disjuncts on the same key: unnarrowed if either arm is
// unnarrowed, otherwise the wider narrowing.
func (n NarrowCols) Or(o NarrowCols) NarrowCols {
	if n == 0 || o == 0 {
		return 0
	}
	return max(n, o)
}

// Not returns Unnarrowed because negation does not narrow a key range.
func (NarrowCols) Not() NarrowCols { return 0 }

// Cover returns the narrower of two reads that always both execute.
func (n NarrowCols) Cover(o NarrowCols) NarrowCols { return min(n, o) }
