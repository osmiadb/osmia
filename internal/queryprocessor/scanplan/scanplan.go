// Package scanplan holds the descriptors of a scan that the planner builds
// and the access layer reads: the hops of a LINK and their columns, the
// columns of an order by a single-column bitmap index, the bounds of a
// range on a key, and canonical sets of KV byte spans within one key space.
//
// A descriptor is parameterized over what differs between the two layers.
// A plan holds the tables of the statement and the reads that EXPLAIN names,
// and the bound expressions that a run evaluates. A scan holds the tables
// that it reads, the sources that a conflict names, and the values of those
// expressions. The executor converts the one into the other at the start of
// a scan, and the planner never depends on the access layer.
//
// KeySet maintains these invariants:
//   - Every non-zero KeySet belongs to one non-empty half-open key space
//     [Start, End) with Start < End. A zero KeySet has no key space.
//   - Stored spans are canonical: non-empty, sorted by Start, strictly
//     disjoint, non-adjacent (each span's End is strictly before the next
//     span's Start), and contained within the key space.
//   - KeySetOf rejects any non-empty span outside the key space without
//     clamping and drops empty spans (Start >= End).
//   - EmptyKeySet panics on an invalid key space (Start >= End); KeySetOf
//     returns an error on an invalid key space.
//   - Union and Intersect fail when either operand is a zero KeySet or when
//     their key spaces differ.
//   - KeySet values are immutable: constructors and ResumeAfter clone caller
//     byte slices that they retain, and Space, Spans, and Each return clones.
//   - ResumeAfter takes O(log(Len)) key comparisons and keeps allocations
//     independent of the number of surviving spans. It shares the clipped
//     immutable tail slice rather than copying it, storing a trimmed first
//     surviving span in head when needed.
//   - Each stops at and returns the first non-nil error from fn.
package scanplan

import "github.com/osmiadb/osmia/internal/queryprocessor/catalog"

// LinkColSource names how one constituent column of a LINK on a table is
// read: from a single-column bitmap index (LinkColIndex), as the sole column
// of a 1-column PRIMARY KEY (LinkColSolePK), as part of the primary-key
// prefix of its hop (LinkColPKPrefix), or not at all because it is the
// tenant column of the table (LinkColTenant). The set is closed;
// MatchLinkColSource handles every shape.
type LinkColSource[S catalog.ReadSource] interface {
	linkColSource()
	acceptLinkColSource(v linkColSourceVisitor[S])
}

// LinkColTenant marks the tenant column of the table, whose value in every
// row of the tenant of the scan is that tenant, so that no key is read for
// it.
type LinkColTenant[S catalog.ReadSource] struct{}

// LinkColPKPrefix marks a column covered by the primary-key prefix of its
// hop, which LinkHop.PKSource reads.
type LinkColPKPrefix[S catalog.ReadSource] struct{}

// LinkColSolePK marks the sole column of a 1-column PRIMARY KEY, which
// Source reads.
type LinkColSolePK[S catalog.ReadSource] struct {
	Source S
}

// LinkColIndex marks a column backed by a single-column bitmap index IndexID,
// which Source reads.
type LinkColIndex[S catalog.ReadSource] struct {
	IndexID catalog.IndexID
	Source  S
}

func (LinkColTenant[S]) linkColSource()   {}
func (LinkColPKPrefix[S]) linkColSource() {}
func (LinkColSolePK[S]) linkColSource()   {}
func (LinkColIndex[S]) linkColSource()    {}

func (c LinkColTenant[S]) acceptLinkColSource(v linkColSourceVisitor[S])   { v.tenant(c) }
func (c LinkColPKPrefix[S]) acceptLinkColSource(v linkColSourceVisitor[S]) { v.pkPrefix(c) }
func (c LinkColSolePK[S]) acceptLinkColSource(v linkColSourceVisitor[S])   { v.solePK(c) }
func (c LinkColIndex[S]) acceptLinkColSource(v linkColSourceVisitor[S])    { v.index(c) }

// LinkColSourceCases holds one handler for each LinkColSource variant.
//
//exhaustruct:enforce
type LinkColSourceCases[S catalog.ReadSource, R any] struct {
	Tenant   func(LinkColTenant[S]) R
	PKPrefix func(LinkColPKPrefix[S]) R
	SolePK   func(LinkColSolePK[S]) R
	Index    func(LinkColIndex[S]) R
}

// MatchLinkColSource runs the handler in c matching the concrete
// LinkColSource variant of a.
func MatchLinkColSource[S catalog.ReadSource, R any](a LinkColSource[S], c LinkColSourceCases[S, R]) R {
	m := &linkColSourceMatcher[S, R]{cases: c}
	a.acceptLinkColSource(m)
	return m.out
}

type linkColSourceVisitor[S catalog.ReadSource] interface {
	tenant(LinkColTenant[S])
	pkPrefix(LinkColPKPrefix[S])
	solePK(LinkColSolePK[S])
	index(LinkColIndex[S])
}

type linkColSourceMatcher[S catalog.ReadSource, R any] struct {
	cases LinkColSourceCases[S, R]
	out   R
}

func (m *linkColSourceMatcher[S, R]) tenant(c LinkColTenant[S])     { m.out = m.cases.Tenant(c) }
func (m *linkColSourceMatcher[S, R]) pkPrefix(c LinkColPKPrefix[S]) { m.out = m.cases.PKPrefix(c) }
func (m *linkColSourceMatcher[S, R]) solePK(c LinkColSolePK[S])     { m.out = m.cases.SolePK(c) }
func (m *linkColSourceMatcher[S, R]) index(c LinkColIndex[S])       { m.out = m.cases.Index(c) }

// LinkCol describes one constituent column of a LINK on a table and how it
// is read.
type LinkCol[S catalog.ReadSource] struct {
	ColPos   catalog.ColPos
	Nullable bool
	Access   LinkColSource[S]
}

// IsTenant reports whether c is the tenant column of its table.
func (c LinkCol[S]) IsTenant() bool {
	return MatchLinkColSource(c.Access, LinkColSourceCases[S, bool]{
		Tenant:   func(LinkColTenant[S]) bool { return true },
		PKPrefix: func(LinkColPKPrefix[S]) bool { return false },
		SolePK:   func(LinkColSolePK[S]) bool { return false },
		Index:    func(LinkColIndex[S]) bool { return false },
	})
}

// IsSolePK reports whether c is the sole column of a 1-column PRIMARY KEY.
func (c LinkCol[S]) IsSolePK() bool {
	return MatchLinkColSource(c.Access, LinkColSourceCases[S, bool]{
		Tenant:   func(LinkColTenant[S]) bool { return false },
		PKPrefix: func(LinkColPKPrefix[S]) bool { return false },
		SolePK:   func(LinkColSolePK[S]) bool { return true },
		Index:    func(LinkColIndex[S]) bool { return false },
	})
}

// ReadSource returns the source that reads c and true, or the zero S and
// false when c needs no read of its own.
func (c LinkCol[S]) ReadSource() (S, bool) {
	var out S
	ok := MatchLinkColSource(c.Access, LinkColSourceCases[S, bool]{
		Tenant:   func(LinkColTenant[S]) bool { return false },
		PKPrefix: func(LinkColPKPrefix[S]) bool { return false },
		SolePK:   func(a LinkColSolePK[S]) bool { out = a.Source; return true },
		Index:    func(a LinkColIndex[S]) bool { out = a.Source; return true },
	})
	return out, ok
}

func mapLinkColSource[S, R catalog.ReadSource](a LinkColSource[S], source func(S) R) LinkColSource[R] {
	return MatchLinkColSource(a, LinkColSourceCases[S, LinkColSource[R]]{
		Tenant:   func(LinkColTenant[S]) LinkColSource[R] { return LinkColTenant[R]{} },
		PKPrefix: func(LinkColPKPrefix[S]) LinkColSource[R] { return LinkColPKPrefix[R]{} },
		SolePK:   func(c LinkColSolePK[S]) LinkColSource[R] { return LinkColSolePK[R]{Source: source(c.Source)} },
		Index: func(c LinkColIndex[S]) LinkColSource[R] {
			return LinkColIndex[R]{IndexID: c.IndexID, Source: source(c.Source)}
		},
	})
}

// LinkHop describes one LINK hop from Origin to Target, for cross-link WHERE
// evaluation, adaptive lazy probing, and key-ordered pagination. PKPrefix is
// true when a prefix of the primary key of Origin holds the columns of the
// link, which PKSource reads. Otherwise Cols reads each column of the link.
// TargetPKSource reads the rows of Target by its primary key, and
// TargetKeySource the key of Target that the link names: the primary key,
// with the source TargetPKSource, or a UNIQUE constraint. FallbackSource
// attributes an unnarrowed lazy-probe origin scan of the link's key when no
// local filter narrows Origin.
type LinkHop[T any, S catalog.ReadSource] struct {
	Link            catalog.Link
	Origin          T
	Target          T
	PKPrefix        bool
	PKSource        S
	Cols            []LinkCol[S]
	TargetPKSource  S
	TargetKeySource S
	Nullable        bool
	FallbackSource  S
}

// MapHop returns h with each table converted by table and each source by
// source.
func MapHop[T, U any, S, R catalog.ReadSource](h LinkHop[T, S], table func(T) U, source func(S) R) LinkHop[U, R] {
	cols := make([]LinkCol[R], len(h.Cols))
	for i, c := range h.Cols {
		cols[i] = LinkCol[R]{
			ColPos:   c.ColPos,
			Nullable: c.Nullable,
			Access:   mapLinkColSource(c.Access, source),
		}
	}
	return LinkHop[U, R]{
		Link:            h.Link,
		Origin:          table(h.Origin),
		Target:          table(h.Target),
		PKPrefix:        h.PKPrefix,
		PKSource:        source(h.PKSource),
		Cols:            cols,
		TargetPKSource:  source(h.TargetPKSource),
		TargetKeySource: source(h.TargetKeySource),
		Nullable:        h.Nullable,
		FallbackSource:  source(h.FallbackSource),
	}
}

// OrderCol is one scalar or REF single-column bitmap index IndexID on the
// column at Pos that orders candidate row IDs through its reverse row_id to
// value entries, which Source reads.
type OrderCol[S catalog.ReadSource] struct {
	IndexID    catalog.IndexID
	Pos        catalog.ColPos
	Desc       bool
	NullsFirst bool
	Source     S
}

// MapOrderCol returns c with its source converted by source.
func MapOrderCol[S, R catalog.ReadSource](c OrderCol[S], source func(S) R) OrderCol[R] {
	return OrderCol[R]{IndexID: c.IndexID, Pos: c.Pos, Desc: c.Desc, NullsFirst: c.NullsFirst, Source: source(c.Source)}
}

// Bound is one end of a range on a column of a key: a bound expression in a
// plan, and its value in a scan. Inclusive is true when the value itself is
// in the range.
type Bound[V any] struct {
	Value     V
	Inclusive bool
}
