// Package scanplan holds the descriptors of a scan that the planner builds
// and the access layer reads: the kinds of the nodes of a bitmap predicate,
// the hops of a LINK and their columns, the columns of an order by a
// single-column bitmap index, and the bounds of a range on a key.
//
// A descriptor is parameterized over what differs between the two layers.
// A plan holds the tables of the statement and the reads that EXPLAIN names,
// and the bound expressions that a run evaluates. A scan holds the tables
// that it reads, the sources that a conflict names, and the values of those
// expressions. The executor converts the one into the other at the start of
// a scan, and the planner never depends on the access layer.
package scanplan

import "github.com/osmiadb/osmia/internal/queryprocessor/catalog"

// BitmapExprKind identifies a node in a 3-valued bitmap predicate tree.
// The planner emits each kind but BitmapIsNotNull, BitmapAllRows, and
// BitmapIsTrue. The access layer evaluates each kind but BitmapInQuery,
// BitmapNotDistinct, BitmapInArray, BitmapTupleInQuery, and
// BitmapSemiJoin, which the executor lowers to the kinds that it evaluates.
type BitmapExprKind uint8

const (
	// BitmapAnd combines the children with 3-valued SQL AND.
	BitmapAnd BitmapExprKind = iota + 1
	// BitmapOr combines the children with 3-valued SQL OR.
	BitmapOr
	// BitmapNot negates its one child with 3-valued SQL NOT.
	BitmapNot
	// BitmapEq matches <col> = value on a scalar or REF indexed column.
	BitmapEq
	// BitmapIn matches <col> IN (values) on a scalar or REF indexed column.
	BitmapIn
	// BitmapInQuery matches <col> IN (<query>) on a scalar or REF indexed
	// column: the executor lowers it to a BitmapIn of the values of the
	// query.
	BitmapInQuery
	// BitmapRange matches lower and upper bounds on a scalar or REF indexed
	// column.
	BitmapRange
	// BitmapIsNull matches <col> IS NULL on any indexed column.
	BitmapIsNull
	// BitmapIsNotNull matches <col> IS NOT NULL on any indexed column.
	BitmapIsNotNull
	// BitmapHas matches has(<col>, value) on an indexed Array(T) column.
	BitmapHas
	// BitmapHasAny matches has_any(<col>, values) on an indexed Array(T)
	// column.
	BitmapHasAny
	// BitmapHasAll matches has_all(<col>, values) on an indexed Array(T)
	// column.
	BitmapHasAll
	// BitmapPK matches an equality, IN, range, or composite prefix condition
	// on the primary key, through the row IDs of the matching rows.
	BitmapPK
	// BitmapUnique matches an equality, IN, range, IS NULL, or composite
	// prefix condition on a UNIQUE constraint, through the row IDs of the
	// rows of the matching entries of the constraint.
	BitmapUnique
	// BitmapLink matches a single- or multi-hop cross-link predicate on the
	// origin table, with 3-valued logic on Nullable links.
	BitmapLink
	// BitmapNotDistinct is <col> IS NOT DISTINCT FROM value: its first child
	// is the equality leaf of the column for a value that is not NULL, and
	// its second child the IS NULL leaf for a NULL value. The executor
	// lowers it to one of them.
	BitmapNotDistinct
	// BitmapInArray is has(<array>, <col>): <col> IN the elements of the
	// Array. A NULL Array is UNKNOWN for each row, and an empty Array is
	// FALSE for each row whose <col> is not NULL. The executor lowers it to
	// a BitmapIn.
	BitmapInArray
	// BitmapAllRows matches every live row. The executor emits it when it
	// fails to evaluate a fixed bound expression of a leaf, and leaves the
	// error to the evaluation of WHERE on each row.
	BitmapAllRows
	// BitmapIsTrue is its one child IS TRUE: TRUE where the child is TRUE,
	// and FALSE on every other live row.
	BitmapIsTrue
	// BitmapTupleInQuery is (<col>, ...) IN (<query>) on columns with
	// indexes: each child is the BitmapEq of a column of the tuple, without
	// its value. The executor lowers it to the BitmapOr, over the tuples of
	// the query, of the BitmapAnd of the children with the values of the
	// tuple, so that a row matches the values of one tuple together.
	BitmapTupleInQuery
	// BitmapSemiJoin is a semi-join, a term of the top-level AND: its child
	// is the leaf that narrows the rows of the scan to the keys of the inner
	// rows, when the scan pulls them back, and it narrows nothing when the
	// scan probes lazily. The executor lowers it to that leaf, or leaves it
	// out.
	BitmapSemiJoin
)

// LinkCol describes one constituent column of a LINK on a table: either a
// single-column bitmap index (Key.ID > 0), the sole column of a 1-column
// PRIMARY KEY (IsSolePK), or the tenant column of the table (IsTenantKey),
// whose value in every row of the tenant of the table is that tenant, so
// that no key is read for it. Source attributes the reads of the column, and
// is the zero S when the column needs no read.
type LinkCol[S catalog.ReadSource] struct {
	ColPos      int
	Key         catalog.Key
	IsSolePK    bool
	IsTenantKey bool
	Nullable    bool
	Source      S
}

// LinkHop describes one LINK hop from Origin to Target, for cross-link WHERE
// evaluation, adaptive lazy probing, and key-ordered pagination. PKPrefix is
// true when a prefix of the primary key of Origin holds the columns of the
// link, which PKSource reads. Otherwise Cols reads each column of the link.
// TargetPKSource reads the rows of Target by its primary key, and
// TargetKeySource the key of Target that the link names: the primary key,
// with the source TargetPKSource, or a UNIQUE constraint.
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
}

// MapHop returns h with each table converted by table and each source by
// source.
func MapHop[T, U any, S, R catalog.ReadSource](h LinkHop[T, S], table func(T) U, source func(S) R) LinkHop[U, R] {
	cols := make([]LinkCol[R], len(h.Cols))
	for i, c := range h.Cols {
		cols[i] = LinkCol[R]{
			ColPos:      c.ColPos,
			Key:         c.Key,
			IsSolePK:    c.IsSolePK,
			IsTenantKey: c.IsTenantKey,
			Nullable:    c.Nullable,
			Source:      source(c.Source),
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
	}
}

// OrderCol is one scalar or REF single-column bitmap index Key on the
// column at Pos that orders candidate row IDs through its reverse row_id to
// value entries, which Source reads.
type OrderCol[S catalog.ReadSource] struct {
	Key        catalog.Key
	Pos        int
	Desc       bool
	NullsFirst bool
	Source     S
}

// MapOrderCol returns c with its source converted by source.
func MapOrderCol[S, R catalog.ReadSource](c OrderCol[S], source func(S) R) OrderCol[R] {
	return OrderCol[R]{Key: c.Key, Pos: c.Pos, Desc: c.Desc, NullsFirst: c.NullsFirst, Source: source(c.Source)}
}

// Bound is one end of a range on a column of a key: a bound expression in a
// plan, and its value in a scan. Inclusive is true when the value itself is
// in the range.
type Bound[V any] struct {
	Value     V
	Inclusive bool
}
