package plan

import (
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
)

// BitmapPredicate is a sealed sum interface of planned 3-valued bitmap
// predicates holding bound expressions evaluated by the executor at scan
// start. Executor-only forms (IS NOT NULL, all rows, IS TRUE) cannot be
// represented here.
//
//sumtype:decl
type BitmapPredicate interface {
	bitmapPredicate()
}

// AndPred combines Children with 3-valued SQL AND.
type AndPred struct {
	Children []BitmapPredicate
}

// OrPred combines Children with 3-valued SQL OR.
type OrPred struct {
	Children []BitmapPredicate
}

// NotPred negates Child with 3-valued SQL NOT.
type NotPred struct {
	Child BitmapPredicate
}

// OptionalPred wraps the subtree of an OPTIONAL term of WHERE. Item is the
// 0-based bind.OptionalID (matching bind.OptionalForm.Item). A run that omits
// the item skips Pred as TRUE under the top-level AND.
type OptionalPred struct {
	Item bind.OptionalID
	Pred BitmapPredicate
}

// EqPred matches <col> = Value on single-column bitmap index IndexID.
type EqPred struct {
	IndexID   catalog.IndexID
	Pos       catalog.ColPos
	Source    *ScanRead
	Value     bind.EvalExpr
	outerSlot opt.Val[int]
}

// InPred matches <col> IN (Values) on single-column bitmap index IndexID.
type InPred struct {
	IndexID catalog.IndexID
	Pos     catalog.ColPos
	Source  *ScanRead
	Values  []bind.EvalExpr
}

// InQueryPred matches <col> IN (<query>) on single-column bitmap index
// IndexID. The executor lowers it to an InPred of the query values.
type InQueryPred struct {
	IndexID catalog.IndexID
	Pos     catalog.ColPos
	Source  *ScanRead
	Query   bind.EvalExpr
}

// InArrayPred matches has(Array, <col>) on single-column bitmap index
// IndexID. The executor lowers it to an InPred or InEmptyArrayPred.
type InArrayPred struct {
	IndexID catalog.IndexID
	Pos     catalog.ColPos
	Source  *ScanRead
	Array   bind.EvalExpr
}

// RangePred matches Lower, Upper, and Arith bounds on single-column bitmap
// index IndexID.
type RangePred struct {
	IndexID catalog.IndexID
	Pos     catalog.ColPos
	Source  *ScanRead
	Lower   []scanplan.Bound[bind.EvalExpr]
	Upper   []scanplan.Bound[bind.EvalExpr]
	Arith   []*ArithBound
}

// IsNullPred matches <col> IS NULL on single-column bitmap index IndexID.
type IsNullPred struct {
	IndexID catalog.IndexID
	Pos     catalog.ColPos
	Source  *ScanRead
}

// HasPred matches has(<col>, Value) on Array bitmap index IndexID.
type HasPred struct {
	IndexID catalog.IndexID
	Pos     catalog.ColPos
	Source  *ScanRead
	Value   bind.EvalExpr
}

// HasAnyPred matches has_any(<col>, Value) on Array bitmap index IndexID.
type HasAnyPred struct {
	IndexID catalog.IndexID
	Pos     catalog.ColPos
	Source  *ScanRead
	Value   bind.EvalExpr
}

// HasAllPred matches has_all(<col>, Value) on Array bitmap index IndexID.
type HasAllPred struct {
	IndexID catalog.IndexID
	Pos     catalog.ColPos
	Source  *ScanRead
	Value   bind.EvalExpr
}

// PKPred matches KeyRange on the first KeyRangeCols columns of the primary
// key. FoldsIndex is true when folding a key prefix absorbed a single-column
// bitmap index leaf.
type PKPred struct {
	Source       *ScanRead
	KeyRange     Range
	KeyRangeCols int
	FoldsIndex   bool
}

// UniquePred matches KeyRange on the first KeyRangeCols columns of UNIQUE
// constraint Key, whose first column is at Pos. FoldsIndex is true when
// folding a key prefix absorbed a single-column bitmap index leaf.
type UniquePred struct {
	Key          catalog.Key
	Pos          catalog.ColPos
	Source       *ScanRead
	KeyRange     Range
	KeyRangeCols int
	FoldsIndex   bool
}

// LinkPred matches a single- or multi-hop cross-link predicate.
type LinkPred struct {
	Link *PlannedLinkExpr
}

// NotDistinctPred matches <col> IS NOT DISTINCT FROM Value: Eq is the
// equality leaf for a non-NULL value, and Null is the IS NULL leaf for NULL.
// UnderNot is true when this predicate appears under NOT.
type NotDistinctPred struct {
	Value    bind.EvalExpr
	UnderNot bool
	Eq       BitmapPredicate
	Null     BitmapPredicate
}

// IndexID returns the shared single-column bitmap index ID when both Eq and
// Null target the same index, or (0, false) otherwise.
func (p *NotDistinctPred) IndexID() (catalog.IndexID, bool) {
	id, _, ok := sameIndexEqNull(p.Eq, p.Null)
	return id, ok
}

// TupleInCol describes one indexed column of a TupleInQueryPred and the place
// of its value within each tuple returned by the query.
type TupleInCol struct {
	IndexID catalog.IndexID
	Pos     catalog.ColPos
	Source  *ScanRead
	TupleAt int
}

// TupleInQueryPred matches (<col>, ...) IN (<query>) on indexed columns. The
// executor lowers it to an OR over the query tuples of the AND of equality
// predicates on Cols.
type TupleInQueryPred struct {
	Query bind.EvalExpr
	Cols  []TupleInCol
}

// SemiJoinPred is a top-level AND semi-join term. Leaf narrows the scan when
// the run pulls back inner keys, and is omitted when the run probes lazily.
type SemiJoinPred struct {
	Semi bind.SemiJoinRef
	Leaf BitmapPredicate
}

func (*AndPred) bitmapPredicate()          {}
func (*OrPred) bitmapPredicate()           {}
func (*NotPred) bitmapPredicate()          {}
func (*OptionalPred) bitmapPredicate()     {}
func (*EqPred) bitmapPredicate()           {}
func (*InPred) bitmapPredicate()           {}
func (*InQueryPred) bitmapPredicate()      {}
func (*InArrayPred) bitmapPredicate()      {}
func (*RangePred) bitmapPredicate()        {}
func (*IsNullPred) bitmapPredicate()       {}
func (*HasPred) bitmapPredicate()          {}
func (*HasAnyPred) bitmapPredicate()       {}
func (*HasAllPred) bitmapPredicate()       {}
func (*PKPred) bitmapPredicate()           {}
func (*UniquePred) bitmapPredicate()       {}
func (*LinkPred) bitmapPredicate()         {}
func (*NotDistinctPred) bitmapPredicate()  {}
func (*TupleInQueryPred) bitmapPredicate() {}
func (*SemiJoinPred) bitmapPredicate()     {}
