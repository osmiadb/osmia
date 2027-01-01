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
type BitmapPredicate interface {
	bitmapPredicate()
	accept(v bitmapPredicateVisitor)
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

func (p AndPred) accept(v bitmapPredicateVisitor)          { v.and(p) }
func (p OrPred) accept(v bitmapPredicateVisitor)           { v.or(p) }
func (p NotPred) accept(v bitmapPredicateVisitor)          { v.not(p) }
func (p IsTruePred) accept(v bitmapPredicateVisitor)       { v.isTrue(p) }
func (p AllRowsPred) accept(v bitmapPredicateVisitor)      { v.allRows(p) }
func (p EqPred) accept(v bitmapPredicateVisitor)           { v.eq(p) }
func (p InPred) accept(v bitmapPredicateVisitor)           { v.in(p) }
func (p InEmptyArrayPred) accept(v bitmapPredicateVisitor) { v.inEmptyArray(p) }
func (p RangePred) accept(v bitmapPredicateVisitor)        { v.rangePred(p) }
func (p IsNullPred) accept(v bitmapPredicateVisitor)       { v.isNull(p) }
func (p IsNotNullPred) accept(v bitmapPredicateVisitor)    { v.isNotNull(p) }
func (p HasPred) accept(v bitmapPredicateVisitor)          { v.has(p) }
func (p HasAnyPred) accept(v bitmapPredicateVisitor)       { v.hasAny(p) }
func (p HasAllPred) accept(v bitmapPredicateVisitor)       { v.hasAll(p) }
func (p PKPred) accept(v bitmapPredicateVisitor)           { v.pk(p) }
func (p UniquePred) accept(v bitmapPredicateVisitor)       { v.unique(p) }
func (p LinkPred) accept(v bitmapPredicateVisitor)         { v.link(p) }

// BitmapPredicateCases holds one handler for each BitmapPredicate variant.
//
//exhaustruct:enforce
type BitmapPredicateCases[R any] struct {
	And          func(AndPred) R
	Or           func(OrPred) R
	Not          func(NotPred) R
	IsTrue       func(IsTruePred) R
	AllRows      func(AllRowsPred) R
	Eq           func(EqPred) R
	In           func(InPred) R
	InEmptyArray func(InEmptyArrayPred) R
	Range        func(RangePred) R
	IsNull       func(IsNullPred) R
	IsNotNull    func(IsNotNullPred) R
	Has          func(HasPred) R
	HasAny       func(HasAnyPred) R
	HasAll       func(HasAllPred) R
	PK           func(PKPred) R
	Unique       func(UniquePred) R
	Link         func(LinkPred) R
}

// MatchBitmapPredicate runs the handler in c matching the concrete
// BitmapPredicate variant of p.
func MatchBitmapPredicate[R any](p BitmapPredicate, c BitmapPredicateCases[R]) R {
	m := &bitmapPredicateMatcher[R]{cases: c}
	p.accept(m)
	return m.out
}

type bitmapPredicateVisitor interface {
	and(AndPred)
	or(OrPred)
	not(NotPred)
	isTrue(IsTruePred)
	allRows(AllRowsPred)
	eq(EqPred)
	in(InPred)
	inEmptyArray(InEmptyArrayPred)
	rangePred(RangePred)
	isNull(IsNullPred)
	isNotNull(IsNotNullPred)
	has(HasPred)
	hasAny(HasAnyPred)
	hasAll(HasAllPred)
	pk(PKPred)
	unique(UniquePred)
	link(LinkPred)
}

type bitmapPredicateMatcher[R any] struct {
	cases BitmapPredicateCases[R]
	out   R
}

func (m *bitmapPredicateMatcher[R]) and(p AndPred)                   { m.out = m.cases.And(p) }
func (m *bitmapPredicateMatcher[R]) or(p OrPred)                     { m.out = m.cases.Or(p) }
func (m *bitmapPredicateMatcher[R]) not(p NotPred)                   { m.out = m.cases.Not(p) }
func (m *bitmapPredicateMatcher[R]) isTrue(p IsTruePred)             { m.out = m.cases.IsTrue(p) }
func (m *bitmapPredicateMatcher[R]) allRows(p AllRowsPred)           { m.out = m.cases.AllRows(p) }
func (m *bitmapPredicateMatcher[R]) eq(p EqPred)                     { m.out = m.cases.Eq(p) }
func (m *bitmapPredicateMatcher[R]) in(p InPred)                     { m.out = m.cases.In(p) }
func (m *bitmapPredicateMatcher[R]) inEmptyArray(p InEmptyArrayPred) { m.out = m.cases.InEmptyArray(p) }
func (m *bitmapPredicateMatcher[R]) rangePred(p RangePred)           { m.out = m.cases.Range(p) }
func (m *bitmapPredicateMatcher[R]) isNull(p IsNullPred)             { m.out = m.cases.IsNull(p) }
func (m *bitmapPredicateMatcher[R]) isNotNull(p IsNotNullPred)       { m.out = m.cases.IsNotNull(p) }
func (m *bitmapPredicateMatcher[R]) has(p HasPred)                   { m.out = m.cases.Has(p) }
func (m *bitmapPredicateMatcher[R]) hasAny(p HasAnyPred)             { m.out = m.cases.HasAny(p) }
func (m *bitmapPredicateMatcher[R]) hasAll(p HasAllPred)             { m.out = m.cases.HasAll(p) }
func (m *bitmapPredicateMatcher[R]) pk(p PKPred)                     { m.out = m.cases.PK(p) }
func (m *bitmapPredicateMatcher[R]) unique(p UniquePred)             { m.out = m.cases.Unique(p) }
func (m *bitmapPredicateMatcher[R]) link(p LinkPred)                 { m.out = m.cases.Link(p) }

// KeyMatch is a sealed sum interface describing the 3-valued result shape of
// a primary-key or UNIQUE-constraint range predicate.
//
//sumtype:decl
type KeyMatch interface {
	keyMatch()
	acceptKeyMatch(v keyMatchVisitor)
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

func (k KeyMatchRange) acceptKeyMatch(v keyMatchVisitor)            { v.rangeMatch(k) }
func (k KeyMatchEmptyUnknown) acceptKeyMatch(v keyMatchVisitor)     { v.emptyUnknown(k) }
func (k KeyMatchEmptyFalse) acceptKeyMatch(v keyMatchVisitor)       { v.emptyFalse(k) }
func (k KeyMatchEmptyNullUnknown) acceptKeyMatch(v keyMatchVisitor) { v.emptyNullUnknown(k) }

// KeyMatchCases holds one handler for each KeyMatch variant.
//
//exhaustruct:enforce
type KeyMatchCases[R any] struct {
	Range            func(KeyMatchRange) R
	EmptyUnknown     func(KeyMatchEmptyUnknown) R
	EmptyFalse       func(KeyMatchEmptyFalse) R
	EmptyNullUnknown func(KeyMatchEmptyNullUnknown) R
}

// MatchKeyMatch runs the handler in c matching the concrete KeyMatch variant
// of k.
func MatchKeyMatch[R any](k KeyMatch, c KeyMatchCases[R]) R {
	m := &keyMatchMatcher[R]{cases: c}
	k.acceptKeyMatch(m)
	return m.out
}

type keyMatchVisitor interface {
	rangeMatch(KeyMatchRange)
	emptyUnknown(KeyMatchEmptyUnknown)
	emptyFalse(KeyMatchEmptyFalse)
	emptyNullUnknown(KeyMatchEmptyNullUnknown)
}

type keyMatchMatcher[R any] struct {
	cases KeyMatchCases[R]
	out   R
}

func (m *keyMatchMatcher[R]) rangeMatch(k KeyMatchRange) { m.out = m.cases.Range(k) }
func (m *keyMatchMatcher[R]) emptyUnknown(k KeyMatchEmptyUnknown) {
	m.out = m.cases.EmptyUnknown(k)
}
func (m *keyMatchMatcher[R]) emptyFalse(k KeyMatchEmptyFalse) { m.out = m.cases.EmptyFalse(k) }
func (m *keyMatchMatcher[R]) emptyNullUnknown(k KeyMatchEmptyNullUnknown) {
	m.out = m.cases.EmptyNullUnknown(k)
}

func keyMatchFalseOnNull(m KeyMatch) bool {
	return MatchKeyMatch(m, KeyMatchCases[bool]{
		Range:            func(KeyMatchRange) bool { return false },
		EmptyUnknown:     func(KeyMatchEmptyUnknown) bool { return false },
		EmptyFalse:       func(KeyMatchEmptyFalse) bool { return true },
		EmptyNullUnknown: func(KeyMatchEmptyNullUnknown) bool { return false },
	})
}

// falseOnNull reports whether p is FALSE on a row with NULL in each column:
// a condition IN () or IN (<query>) with no value, and an AND that holds one.
func falseOnNull(p BitmapPredicate) bool {
	return MatchBitmapPredicate(p, BitmapPredicateCases[bool]{
		And:          func(p AndPred) bool { return slices.ContainsFunc(p.Children, falseOnNull) },
		Or:           func(OrPred) bool { return false },
		Not:          func(NotPred) bool { return false },
		IsTrue:       func(IsTruePred) bool { return false },
		AllRows:      func(AllRowsPred) bool { return false },
		Eq:           func(EqPred) bool { return false },
		In:           func(p InPred) bool { return len(p.Values) == 0 },
		InEmptyArray: func(InEmptyArrayPred) bool { return false },
		Range:        func(RangePred) bool { return false },
		IsNull:       func(IsNullPred) bool { return false },
		IsNotNull:    func(IsNotNullPred) bool { return false },
		Has:          func(HasPred) bool { return false },
		HasAny:       func(HasAnyPred) bool { return false },
		HasAll:       func(HasAllPred) bool { return false },
		PK:           func(p PKPred) bool { return keyMatchFalseOnNull(p.Match) },
		Unique:       func(p UniquePred) bool { return keyMatchFalseOnNull(p.Match) },
		Link:         func(LinkPred) bool { return false },
	})
}

func isAllRows(p BitmapPredicate) bool {
	if p == nil {
		return false
	}
	return MatchBitmapPredicate(p, BitmapPredicateCases[bool]{
		And:          func(AndPred) bool { return false },
		Or:           func(OrPred) bool { return false },
		Not:          func(NotPred) bool { return false },
		IsTrue:       func(IsTruePred) bool { return false },
		AllRows:      func(AllRowsPred) bool { return true },
		Eq:           func(EqPred) bool { return false },
		In:           func(InPred) bool { return false },
		InEmptyArray: func(InEmptyArrayPred) bool { return false },
		Range:        func(RangePred) bool { return false },
		IsNull:       func(IsNullPred) bool { return false },
		IsNotNull:    func(IsNotNullPred) bool { return false },
		Has:          func(HasPred) bool { return false },
		HasAny:       func(HasAnyPred) bool { return false },
		HasAll:       func(HasAllPred) bool { return false },
		PK:           func(PKPred) bool { return false },
		Unique:       func(UniquePred) bool { return false },
		Link:         func(LinkPred) bool { return false },
	})
}
