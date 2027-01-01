package access

import (
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/scanplan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// BitmapPredicate is a sealed sum interface of executable 3-valued bitmap
// predicates evaluated by EvalBitmap and bitmap scans. Planner-only forms
// (IN subquery, IS NOT DISTINCT FROM, has(<array>, <col>), tuple IN subquery,
// and semi-joins) cannot be represented here and are lowered before reaching
// access.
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

// IsTruePred evaluates Child IS TRUE: TRUE where Child is TRUE, and FALSE on
// every other live row.
type IsTruePred struct {
	Source catalog.ReadSource
	Child  BitmapPredicate
}

// AllRowsPred matches every live row under Source.
type AllRowsPred struct {
	Source catalog.ReadSource
}

// EqPred matches <col> = Value on scalar or REF bitmap index IndexID.
type EqPred struct {
	IndexID ids.IndexID
	Source  catalog.ReadSource
	Value   types.Value
}

// InPred matches <col> IN (Values) on scalar or REF bitmap index IndexID.
// An empty Values slice is SQL IN (), which is FALSE for every live row
// (including NULL).
type InPred struct {
	IndexID ids.IndexID
	Source  catalog.ReadSource
	Values  []types.Value
}

// InEmptyArrayPred matches has(ARRAY[], <col>) on scalar or REF bitmap index
// IndexID: FALSE for every non-NULL row, and UNKNOWN for NULL rows.
type InEmptyArrayPred struct {
	IndexID ids.IndexID
	Source  catalog.ReadSource
}

// RangePred matches Lower and Upper bounds on scalar or REF bitmap index
// IndexID.
type RangePred struct {
	IndexID ids.IndexID
	Source  catalog.ReadSource
	Lower   []scanplan.Bound[types.Value]
	Upper   []scanplan.Bound[types.Value]
}

// IsNullPred matches <col> IS NULL on bitmap index IndexID.
type IsNullPred struct {
	IndexID ids.IndexID
	Source  catalog.ReadSource
}

// IsNotNullPred matches <col> IS NOT NULL on bitmap index IndexID.
type IsNotNullPred struct {
	IndexID ids.IndexID
	Source  catalog.ReadSource
}

// HasPred matches has(<col>, Value) on Array bitmap index IndexID.
type HasPred struct {
	IndexID ids.IndexID
	Source  catalog.ReadSource
	Value   types.Value
}

// HasAnyPred matches has_any(<col>, Values) on Array bitmap index IndexID.
// A missing Values (opt.None) represents a SQL NULL operand (UNKNOWN on every
// row), distinct from an empty slice (ARRAY[]).
type HasAnyPred struct {
	IndexID ids.IndexID
	Source  catalog.ReadSource
	Values  opt.Val[[]types.Value]
}

// HasAllPred matches has_all(<col>, Values) on Array bitmap index IndexID.
// A missing Values (opt.None) represents a SQL NULL operand (UNKNOWN on every
// row), distinct from an empty slice (ARRAY[]).
type HasAllPred struct {
	IndexID ids.IndexID
	Source  catalog.ReadSource
	Values  opt.Val[[]types.Value]
}

// PKPred matches a primary-key predicate described by Match. Match is always
// non-nil.
type PKPred struct {
	Source catalog.ReadSource
	Match  KeyMatch
}

// UniquePred matches a predicate on UNIQUE constraint Key described by Match.
// Match is always non-nil.
type UniquePred struct {
	Key    catalog.Key
	Source catalog.ReadSource
	Match  KeyMatch
}

// LinkPred matches a single- or multi-hop cross-link predicate.
type LinkPred struct {
	Link BitmapLinkExpr
}

func (AndPred) bitmapPredicate()          {}
func (OrPred) bitmapPredicate()           {}
func (NotPred) bitmapPredicate()          {}
func (IsTruePred) bitmapPredicate()       {}
func (AllRowsPred) bitmapPredicate()      {}
func (EqPred) bitmapPredicate()           {}
func (InPred) bitmapPredicate()           {}
func (InEmptyArrayPred) bitmapPredicate() {}
func (RangePred) bitmapPredicate()        {}
func (IsNullPred) bitmapPredicate()       {}
func (IsNotNullPred) bitmapPredicate()    {}
func (HasPred) bitmapPredicate()          {}
func (HasAnyPred) bitmapPredicate()       {}
func (HasAllPred) bitmapPredicate()       {}
func (PKPred) bitmapPredicate()           {}
func (UniquePred) bitmapPredicate()       {}
func (LinkPred) bitmapPredicate()         {}

// KeyMatch is a sealed sum interface describing the 3-valued result shape of
// a primary-key or UNIQUE-constraint range predicate.
//
//sumtype:decl
type KeyMatch interface {
	keyMatch()
}

// KeyMatchRange matches rows inside Range. When NonMatchUnknown is true
// (an operand was NULL), non-matching rows are UNKNOWN instead of FALSE.
type KeyMatchRange struct {
	Range           Range
	NonMatchUnknown bool
}

// KeyMatchEmptyUnknown matches no rows and evaluates to UNKNOWN on every row,
// including NULL and unset links (e.g. k = NULL or has(NULL, k)).
type KeyMatchEmptyUnknown struct{}

// KeyMatchEmptyFalse matches no rows and evaluates to FALSE on every row,
// including NULL and unset links (e.g. k IN () or k IN (<empty query>)).
type KeyMatchEmptyFalse struct{}

// KeyMatchEmptyNullUnknown matches no rows, evaluates to FALSE on non-NULL
// rows, and evaluates to UNKNOWN on NULL rows and unset links (e.g.
// has(ARRAY[], k)).
type KeyMatchEmptyNullUnknown struct{}

func (KeyMatchRange) keyMatch()            {}
func (KeyMatchEmptyUnknown) keyMatch()     {}
func (KeyMatchEmptyFalse) keyMatch()       {}
func (KeyMatchEmptyNullUnknown) keyMatch() {}

func keyMatchFalseOnNull(m KeyMatch) bool {
	if m == nil {
		return false
	}
	switch m.(type) {
	case KeyMatchEmptyFalse:
		return true
	case KeyMatchRange, KeyMatchEmptyUnknown, KeyMatchEmptyNullUnknown:
		return false
	default:
		return false
	}
}

// falseOnNull reports whether p is FALSE on a row with NULL in each column:
// a condition IN () or IN (<query>) with no value, and an AND that holds one.
func falseOnNull(p BitmapPredicate) bool {
	if p == nil {
		return false
	}
	switch p := p.(type) {
	case AndPred:
		return slices.ContainsFunc(p.Children, falseOnNull)
	case InPred:
		return len(p.Values) == 0
	case PKPred:
		return keyMatchFalseOnNull(p.Match)
	case UniquePred:
		return keyMatchFalseOnNull(p.Match)
	case OrPred, NotPred, IsTruePred, AllRowsPred, EqPred, InEmptyArrayPred,
		RangePred, IsNullPred, IsNotNullPred, HasPred, HasAnyPred, HasAllPred,
		LinkPred:
		return false
	default:
		return false
	}
}

func isAllRows(p BitmapPredicate) bool {
	if p == nil {
		return false
	}
	switch p.(type) {
	case AllRowsPred:
		return true
	case AndPred, OrPred, NotPred, IsTruePred, EqPred, InPred, InEmptyArrayPred,
		RangePred, IsNullPred, IsNotNullPred, HasPred, HasAnyPred, HasAllPred,
		PKPred, UniquePred, LinkPred:
		return false
	default:
		return false
	}
}
