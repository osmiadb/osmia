package querygen

import (
	"maps"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
)

// IndexGen makes two sets of tables with the same columns and the same
// rows, and statements that read and write both sets. The tables of the
// set with indexes have multiple inline single-column INDEX (<column>)
// declarations across all comparable scalar types, nominal scalar types, a
// STORED generated column, and Array columns, unique constraints (including
// typed-column leading composites), and single-column and composite LINKs
// (including PK-prefix links without an index, column-sharing composite links
// with partial-NULL rows, ENFORCED links with the indexes that they need, and
// default links whose rows can name a target row that does not exist). The
// tables of
// the other set have none of those secondary indexes, unique constraints, or
// LINK declarations. A statement has a form for each set, and the two forms
// must give the same rows.
//
// In tenanted mode (NewTenantedIndexGen), every table also declares a
// TENANT KEY (tenant_id) column so callers can exercise tenant-scoped reads,
// writes, and pagination alongside cross-tenant Query reads.
//
// The conditions combine AND, OR, and NOT over equality, IN with values
// and with a query, pk IN (<query>), composite PK-prefix BitmapPK predicates,
// range bounds, BETWEEN, IS NULL / IS NOT NULL, has, has_any, and has_all
// (including empty ARRAY[]), guarded non_null(...), and single-hop/multi-hop/
// composite cross-link paths. A read follows a link with a path (and x.(...)
// multi-field projections) in the set with indexes, and with a subquery that
// reads the target by its primary key in the other set. ORDER BY covers ASC,
// DESC, NULLS FIRST, and NULLS LAST across unpaginated and paginated reads,
// including composite PK ordering and 1-hop cross-link ORDER BY.
type IndexGen struct {
	r        *rand.Rand
	tenanted bool
	tables   []*itable
	// names counts the aliases of the statement being made.
	names int
	// inOuterWhere is true while building the outer WHERE clause of Query or
	// PaginatedQuery; features records structured AST features of the current
	// query.
	inOuterWhere bool
	features     map[string]bool
}

func (g *IndexGen) resetFeatures() {
	g.features = map[string]bool{}
	g.inOuterWhere = false
}

func (g *IndexGen) mark(feat string) {
	if g.features == nil {
		g.features = map[string]bool{}
	}
	g.features[feat] = true
}

func (g *IndexGen) featureList() []string {
	return slices.Sorted(maps.Keys(g.features))
}

// IndexState is a snapshot of the tracked row state of an IndexGen, used to
// restore the generator after a rolled-back transaction.
type IndexState struct {
	tables []tableState
}

type tableState struct {
	next int64
	rows []irow
}

// Twin is a statement with a form for each set of tables.
type Twin struct {
	// Indexed reads and writes the tables with indexes, and Plain the
	// tables without them.
	Indexed, Plain string
	// Ordered is true when the rows of the statement have one order.
	Ordered bool
	// Features lists the structured AST features emitted in Indexed.
	Features []string
	// Params holds the named parameters that the request of Indexed sends,
	// by their names. Plain has no parameter: it holds their values, and
	// leaves out each term whose parameters the request omits.
	Params map[string]Param
}

// ParamKind is the kind of the value of a Param.
type ParamKind int

// The kinds of the values of the parameters.
const (
	// ParamNull is NULL.
	ParamNull ParamKind = iota
	// ParamInt is the INT64 Ints[0].
	ParamInt
	// ParamString is the STRING Strings[0].
	ParamString
	// ParamInts is the Array(INT64) Ints.
	ParamInts
	// ParamStrings is the Array(STRING) Strings.
	ParamStrings
)

// Param is the value of a named parameter of a request.
type Param struct {
	Kind    ParamKind
	Ints    []int64
	Strings []string
}

// pair is a text with a form for each set of tables: the form for the
// tables with indexes first.
type pair [2]string

// both returns the pair whose two forms are s.
func both(s string) pair { return pair{s, s} }

// cat returns the pair of the forms of ps put together.
func cat(ps ...pair) pair {
	var out pair
	for _, p := range ps {
		out[0] += p[0]
		out[1] += p[1]
	}
	return out
}

// joined returns the pair of the forms of ps with sep between them.
func joined(sep string, ps []pair) pair {
	var out pair
	for i, p := range ps {
		if i > 0 {
			out = cat(out, both(sep))
		}
		out = cat(out, p)
	}
	return out
}

// KeyLink is the name of the link that begins the primary key of a table
// with indexes.
const KeyLink = "o"

// valueKind is the kind of a column of the generated tables.
type valueKind int

const (
	intKind valueKind = iota
	stringKind
	decimalKind
	floatKind
	timestampKind
	dateKind
	intervalKind
	uuidKind
	bytesKind
	boolKind
	uint64Kind
	intsKind
	stringsKind
	nomIntKind
	nomStringKind
	nomIntsKind
	nomStructKind
	nomMapKind
)

// isArray reports whether k is an Array column kind.
func (k valueKind) isArray() bool { return k == intsKind || k == stringsKind || k == nomIntsKind }

// isNominalScalar reports whether k is a nominal scalar column kind.
func (k valueKind) isNominalScalar() bool { return k == nomIntKind || k == nomStringKind }

// isOrdered reports whether k supports < / <= / > / >= / BETWEEN / ORDER BY.
func (k valueKind) isOrdered() bool {
	return !k.isArray() && k != nomStructKind && k != nomMapKind
}

// indexNominalTypes lists the CREATE TYPE nominal scalar types used by IndexGen.
var indexNominalTypes = []struct {
	name string
	base string
}{
	{"ig_i64", "INT64"},
	{"ig_str", "STRING"},
}

// IndexTenantType is the tenant type of the column tenant_id of the tables of
// a tenanted IndexGen.
const IndexTenantType = "ig_tenant"

// icol is a column of a generated table besides its links.
type icol struct {
	name string
	kind valueKind
	null bool
	// generated is true for STORED generated columns, which statements read
	// and index but do not write directly.
	generated bool
	// genExpr is the SQL expression of a STORED generated column.
	genExpr string
	// lo and hi bound the INT64 constants that conditions compare it
	// with. The values of the rows are in the bounds.
	lo, hi int64
}

// icols are the columns of each generated table besides its links and optional
// tenant column: id is part of the primary key, u has the values of one row
// each, a and s together have the values of one row each when s is not NULL,
// d/f/ts/dt/iv/uu/by/ok/u64 exercise every comparable scalar SQL type, ni/ns
// exercise nominal scalar types, tags/names/ntags are Array columns, rec and
// nmap are Struct/Map columns over nominal types, and g is a Nullable STORED
// generated column derived from a and b.
var icols = []icol{
	{name: "id", kind: intKind},
	{name: "a", kind: intKind, lo: -2, hi: 4},
	{name: "b", kind: intKind, null: true, lo: -2, hi: 4},
	{name: "s", kind: stringKind, null: true},
	{name: "u", kind: intKind, null: true, lo: 0, hi: 40},
	{name: "d", kind: decimalKind, null: true},
	{name: "f", kind: floatKind, null: true},
	{name: "ts", kind: timestampKind, null: true},
	{name: "dt", kind: dateKind, null: true},
	{name: "iv", kind: intervalKind, null: true},
	{name: "uu", kind: uuidKind, null: true},
	{name: "by", kind: bytesKind, null: true},
	{name: "ok", kind: boolKind, null: true},
	{name: "u64", kind: uint64Kind, null: true},
	{name: "ni", kind: nomIntKind, lo: -2, hi: 4},
	{name: "ns", kind: nomStringKind, null: true},
	{name: "tags", kind: intsKind},
	{name: "names", kind: stringsKind},
	{name: "ntags", kind: nomIntsKind},
	{name: "rec", kind: nomStructKind, null: true},
	{name: "nmap", kind: nomMapKind},
	{name: "g", kind: intKind, null: true, generated: true, genExpr: "CASE WHEN b IS NULL THEN NULL ELSE a * 3 + b END", lo: -8, hi: 16},
}

// columnType returns the type of the column c.
func columnType(c icol) string {
	var t string
	switch c.kind {
	case intKind:
		t = "INT64"
	case stringKind:
		t = "STRING"
	case decimalKind:
		t = "DECIMAL(10, 2)"
	case floatKind:
		t = "FLOAT64"
	case timestampKind:
		t = "TIMESTAMP"
	case dateKind:
		t = "DATE"
	case intervalKind:
		t = "INTERVAL"
	case uuidKind:
		t = "UUID"
	case bytesKind:
		t = "BYTES"
	case boolKind:
		t = "BOOL"
	case uint64Kind:
		t = "UINT64"
	case intsKind:
		return "Array(INT64)"
	case stringsKind:
		return "Array(STRING)"
	case nomIntKind:
		t = "ig_i64"
	case nomStringKind:
		t = "ig_str"
	case nomIntsKind:
		return "Array(ig_i64)"
	case nomStructKind:
		t = "Struct(a ig_i64, b Nullable(ig_str))"
	case nomMapKind:
		return "Map(ig_str, ig_i64)"
	}
	if c.null {
		return "Nullable(" + t + ")"
	}
	return t
}

// The values of the generated rows, and the constants of the conditions.
// Canonicalization pairs appear explicitly: DECIMAL trailing-zero forms (1.0 vs
// 1.00, plus out-of-scale 1.005 and out-of-precision 999999999.00 in queries),
// FLOAT64 -0.0e0 vs 0e0, TIMESTAMP instants across UTC/+09:00/-05:00, INTERVAL
// 1 day vs 24 hours, BYTES with 0x00 and 0x00ff escaping, and UINT64 values
// above math.MaxInt64.
var (
	istrings         = []string{"''", "'a'", "'b'", "'ab'", "'B'"}
	ielems           = []string{"'a'", "'b'", "'c'"}
	idecimalInsert   = []string{"-1.50", "0", "1.0", "1.00", "2.25"}
	idecimalQuery    = []string{"-1.50", "0", "0.00", "1", "1.0", "1.00", "1.000", "1.005", "2.25", "999999999.00"}
	ifloatInsert     = []string{"-1.5e0", "-0.0e0", "0e0", "0.25e0", "2e0"}
	ifloatQuery      = []string{"-1.5e0", "-0.0e0", "0e0", "0.0e0", "0.25e0", "2e0", "9e0"}
	itimestampValues = []string{
		"TIMESTAMP '2025-12-31T23:59:59.500000Z'",
		"TIMESTAMP '2026-01-15T00:00:00Z'",
		"TIMESTAMP '2026-01-15T09:00:00+09:00'",
		"TIMESTAMP '2026-01-14T19:00:00-05:00'",
		"TIMESTAMP '2026-06-15T12:30:00.123456Z'",
	}
	idateValues = []string{
		"DATE '1999-12-31'",
		"DATE '2026-01-15'",
		"DATE '2026-01-16'",
		"DATE '2026-12-31'",
	}
	iintervalValues = []string{
		"INTERVAL '-2 hours'",
		"INTERVAL '0 seconds'",
		"INTERVAL '90 minutes'",
		"INTERVAL '1 day'",
		"INTERVAL '24 hours'",
	}
	iuuidValues = []string{
		"UUID '00000000-0000-4000-8000-000000000000'",
		"UUID '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'",
		"UUID '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8092'",
		"UUID 'ffffffff-ffff-4fff-bfff-ffffffffffff'",
	}
	ibytesValues = []string{"X''", "X'00'", "X'00ff'", "X'01'", "X'ff'"}
	iboolValues  = []string{"FALSE", "TRUE"}
	iuint64Vals  = []string{
		"CAST(0 AS UINT64)",
		"CAST(1 AS UINT64)",
		"CAST('9223372036854775808' AS UINT64)",
		"CAST('18446744073709551615' AS UINT64)",
	}
	// typedIndexCols are the non-INT64/STRING scalar columns distributed across
	// tables so every comparable scalar type is indexed on multiple tables.
	typedIndexCols = []string{"d", "f", "ts", "dt", "iv", "uu", "by", "ok", "u64"}
)

// linkCol is a table column backing one or more LINK declarations.
type linkCol struct {
	name string
	null bool
}

// ilink is a single-column or composite LINK declared on a generated table.
// null is true when a constituent column is Nullable. A default link
// (enforced false) can name a target row that does not exist: the
// generator writes such values, and deletes the rows that only default links
// name.
type ilink struct {
	linkName string
	cols     []string
	target   int
	null     bool
	enforced bool
}

// nullable reports whether a path across l can give NULL: a constituent
// column is Nullable, or l is a default link whose target row can be
// missing.
func (l *ilink) nullable() bool { return l.null || !l.enforced }

// itable is a generated table: its link columns, LINK declarations, primary
// key columns on each representation, indexes/uniques, and tracked rows.
type itable struct {
	name     string
	linkCols []linkCol
	links    []ilink
	pkIdx    []string
	pkPlain  []string
	// uniques and indexes are the unique constraints and inline single-column
	// indexes of the table in the set with indexes.
	uniques, indexes []string
	// keyLink is the link whose column begins the primary key in the set
	// with indexes alone, (keyLink, id), or "".
	keyLink string
	rows    []*irow
	// next is the key of the next row that an INSERT adds.
	next int64
}

// irow is a row of a generated table: the values that a unique constraint
// or a link takes, as constants. The other columns change in writes that
// the generator does not follow.
type irow struct {
	id   int64
	a    string
	s, u string
	// colVals maps each linkCol name of the table to its INT64 value, or 0 for NULL.
	colVals map[string]int64
}

// NewIndexGen returns an IndexGen that takes its choices from r. Its tables
// cover single-column links, self-links, PK-prefix single and composite
// links without an index, composite-PK targets, column-sharing partial-NULL
// composite links with their indexes, and default links that can name a row
// that does not exist.
func NewIndexGen(r *rand.Rand) *IndexGen {
	return newIndexGen(r, false)
}

// NewTenantedIndexGen returns an IndexGen whose tables declare TENANT KEY
// (tenant_id). Use NewTenant to create independent per-tenant state over the
// same generated schema.
func NewTenantedIndexGen(r *rand.Rand) *IndexGen {
	return newIndexGen(r, true)
}

func newIndexGen(r *rand.Rand, tenanted bool) *IndexGen {
	g := &IndexGen{
		r:        r,
		tenanted: tenanted,
		tables: []*itable{
			{
				name:     "t0",
				pkIdx:    []string{"id"},
				pkPlain:  []string{"id"},
				linkCols: []linkCol{{name: "up", null: true}},
				links:    []ilink{{linkName: "up_lnk", cols: []string{"up"}, target: 0, null: true}},
			},
			{
				name:     "t1",
				pkIdx:    []string{"id"},
				pkPlain:  []string{"id"},
				linkCols: []linkCol{{name: "p"}},
				links:    []ilink{{linkName: "p_lnk", cols: []string{"p"}, target: 0, enforced: true}},
			},
			{
				name:     "t2",
				pkIdx:    []string{"id"},
				pkPlain:  []string{"id"},
				linkCols: []linkCol{{name: "q", null: true}, {name: "r"}},
				links: []ilink{
					{linkName: "q_lnk", cols: []string{"q"}, target: 1, null: true, enforced: true},
					{linkName: "r_lnk", cols: []string{"r"}, target: 0},
				},
			},
			{
				name:     "t3",
				pkIdx:    []string{KeyLink, "id"},
				pkPlain:  []string{"id"},
				linkCols: []linkCol{{name: KeyLink}},
				links:    []ilink{{linkName: KeyLink + "_lnk", cols: []string{KeyLink}, target: 1, enforced: true}},
				keyLink:  KeyLink,
			},
			{
				name:     "t4",
				pkIdx:    []string{"k1", "id"},
				pkPlain:  []string{"k1", "id"},
				linkCols: []linkCol{{name: "k1"}},
				links:    []ilink{{linkName: "k1_lnk", cols: []string{"k1"}, target: 0, enforced: true}},
			},
			{
				name:     "t5",
				pkIdx:    []string{"id"},
				pkPlain:  []string{"id"},
				linkCols: []linkCol{{name: "ck1", null: true}, {name: "ck2", null: true}, {name: "ck2_alt", null: true}},
				links: []ilink{
					{linkName: "croot_lnk", cols: []string{"ck1"}, target: 0, null: true},
					{linkName: "cm_lnk", cols: []string{"ck1", "ck2"}, target: 4, null: true, enforced: true},
					{linkName: "cm_alt_lnk", cols: []string{"ck1", "ck2_alt"}, target: 4, null: true, enforced: true},
				},
			},
			{
				name:     "t6",
				pkIdx:    []string{"ck1", "ck2", "id"},
				pkPlain:  []string{"ck1", "ck2", "id"},
				linkCols: []linkCol{{name: "ck1"}, {name: "ck2"}},
				links:    []ilink{{linkName: "cpk_lnk", cols: []string{"ck1", "ck2"}, target: 4, enforced: true}},
			},
		},
	}
	typedPerm := slices.Clone(typedIndexCols)
	r.Shuffle(len(typedPerm), func(i, j int) { typedPerm[i], typedPerm[j] = typedPerm[j], typedPerm[i] })
	typedUniques := []string{"d, u", "ts, u", "f, u", "uu, u", "by, u", "u64, u"}
	r.Shuffle(len(typedUniques), func(i, j int) { typedUniques[i], typedUniques[j] = typedUniques[j], typedUniques[i] })

	for ti, tb := range g.tables {
		tb.next = 1
		scalars := []string{"a", "b", "s", "u"}
		if len(tb.pkIdx) > 1 {
			scalars = append(scalars, "id")
		}
		r.Shuffle(len(scalars), func(i, j int) { scalars[i], scalars[j] = scalars[j], scalars[i] })
		nScalar := 2 + r.IntN(len(scalars)-1)
		tb.indexes = append([]string(nil), scalars[:nScalar]...)
		if tb.keyLink != "" && r.IntN(2) == 0 {
			tb.indexes = append(tb.indexes, "id")
		}
		// Always index the STORED generated column g and nominal scalar columns
		// ni/ns on every table so updates, upserts, cross-link WHERE, and
		// cross-link ORDER BY continuously exercise them.
		tb.indexes = append(tb.indexes, "g", "ni", "ns")
		// An ENFORCED link whose columns are no prefix of the primary key
		// needs an INDEX on each column but the sole primary key column.
		for _, l := range tb.links {
			if !l.enforced || len(l.cols) <= len(tb.pkIdx) && slices.Equal(tb.pkIdx[:len(l.cols)], l.cols) {
				continue
			}
			for _, c := range l.cols {
				if len(tb.pkIdx) != 1 || tb.pkIdx[0] != c {
					tb.indexes = append(tb.indexes, c)
				}
			}
		}
		// Assign 5 typed columns per table in a rotating window so every
		// comparable scalar type is indexed on at least two tables.
		for k := range 5 {
			tb.indexes = append(tb.indexes, typedPerm[(ti*2+k)%len(typedPerm)])
		}
		arrays := []string{"tags", "names", "ntags"}
		r.Shuffle(len(arrays), func(i, j int) { arrays[i], arrays[j] = arrays[j], arrays[i] })
		tb.indexes = append(tb.indexes, arrays[:2+r.IntN(len(arrays)-1)]...)
		slices.Sort(tb.indexes)
		tb.indexes = slices.Compact(tb.indexes)

		uniques := []string{"u", "a, s", "s, a", "u, b"}
		r.Shuffle(len(uniques), func(i, j int) { uniques[i], uniques[j] = uniques[j], uniques[i] })
		tb.uniques = append([]string(nil), uniques[:1+r.IntN(2)]...)
		// A table has one unique constraint on a set of columns, in either
		// order.
		if slices.Contains(tb.uniques, "a, s") {
			tb.uniques = slices.DeleteFunc(tb.uniques, func(u string) bool { return u == "s, a" })
		}
		if ti == 0 && !slices.Contains(tb.uniques, "u") {
			tb.uniques = append(tb.uniques, "u")
		}
		tb.uniques = append(tb.uniques, typedUniques[ti%len(typedUniques)])
		// Keep u unindexed on t0 so single-column UNIQUE (u) direct lookup is
		// reliably selected when a query filters on u alone.
		if ti == 0 {
			tb.indexes = slices.DeleteFunc(tb.indexes, func(col string) bool { return col == "u" })
		}
	}
	return g
}

// NewTenant returns a sibling IndexGen sharing g's table schemas and tenanted
// flag with independent empty row state, for populating another tenant in the
// same TENANT KEY tables.
func (g *IndexGen) NewTenant(r *rand.Rand) *IndexGen {
	cp := &IndexGen{
		r:        r,
		tenanted: g.tenanted,
		tables:   make([]*itable, len(g.tables)),
	}
	for i, tb := range g.tables {
		cp.tables[i] = &itable{
			name:     tb.name,
			linkCols: slices.Clone(tb.linkCols),
			links:    slices.Clone(tb.links),
			pkIdx:    slices.Clone(tb.pkIdx),
			pkPlain:  slices.Clone(tb.pkPlain),
			uniques:  slices.Clone(tb.uniques),
			indexes:  slices.Clone(tb.indexes),
			keyLink:  tb.keyLink,
			next:     1,
		}
	}
	return cp
}

// Snapshot captures the tracked row state of g so it can be restored after a
// rolled-back transaction.
func (g *IndexGen) Snapshot() IndexState {
	st := IndexState{tables: make([]tableState, len(g.tables))}
	for i, tb := range g.tables {
		rows := make([]irow, len(tb.rows))
		for j, r := range tb.rows {
			rows[j] = irow{
				id:      r.id,
				a:       r.a,
				s:       r.s,
				u:       r.u,
				colVals: maps.Clone(r.colVals),
			}
		}
		st.tables[i] = tableState{next: tb.next, rows: rows}
	}
	return st
}

// Restore resets g's tracked row state to a previous Snapshot.
func (g *IndexGen) Restore(st IndexState) {
	for i, ts := range st.tables {
		tb := g.tables[i]
		tb.next = ts.next
		tb.rows = make([]*irow, len(ts.rows))
		for j, r := range ts.rows {
			cp := r
			cp.colVals = maps.Clone(r.colVals)
			tb.rows[j] = &cp
		}
	}
}

// tableName returns the names of the table i in the two sets.
func (g *IndexGen) tableName(i int) pair {
	prefix := ""
	if g.tenanted {
		prefix = "ten_"
	}
	return pair{prefix + "i_" + g.tables[i].name, prefix + "p_" + g.tables[i].name}
}

// Create returns the statements that create the nominal types, tables of both
// sets, and the links/constraints/indexes of the set with indexes.
func (g *IndexGen) Create() []Twin {
	var out []Twin
	for _, nt := range indexNominalTypes {
		out = append(out, Twin{Indexed: "CREATE TYPE IF NOT EXISTS " + nt.name + " AS " + nt.base})
	}
	if g.tenanted {
		out = append(out, Twin{Indexed: "CREATE TENANT TYPE IF NOT EXISTS " + IndexTenantType + " AS STRING"})
	}
	for i, tb := range g.tables {
		name := g.tableName(i)
		letters := []byte("bcdefghjkmnpqrstvwxyz")
		g.r.Shuffle(len(letters), func(i, j int) { letters[i], letters[j] = letters[j], letters[i] })
		keyName := func() string {
			n := string(letters[0]) + "_" + tb.name
			letters = letters[1:]
			return n
		}
		var defs []pair
		if g.tenanted {
			defs = append(defs, both("tenant_id "+IndexTenantType))
		}
		for _, c := range icols {
			def := c.name + " " + columnType(c)
			if c.generated {
				def += " AS (" + c.genExpr + ") STORED"
			}
			defs = append(defs, both(def))
		}
		for _, lc := range tb.linkCols {
			typ := "INT64"
			if lc.null {
				typ = "Nullable(INT64)"
			}
			defs = append(defs, both(lc.name+" "+typ))
		}
		defs = append(defs, pair{
			"PRIMARY KEY (" + strings.Join(tb.pkIdx, ", ") + ")",
			"PRIMARY KEY (" + strings.Join(tb.pkPlain, ", ") + ")",
		})
		for _, l := range tb.links {
			enforced := ""
			if l.enforced {
				enforced = " ENFORCED"
			}
			defs = append(defs, pair{"LINK " + l.linkName + " (" + strings.Join(l.cols, ", ") + ") TO " + g.tableName(l.target)[0] + enforced, ""})
		}
		for _, u := range tb.uniques {
			defs = append(defs, pair{"CONSTRAINT " + keyName() + " UNIQUE (" + u + ")", ""})
		}
		for _, k := range tb.indexes {
			defs = append(defs, pair{"INDEX (" + k + ")", ""})
		}
		scope := ""
		if g.tenanted {
			scope = " TENANT KEY (tenant_id)"
		}
		create := cat(both("CREATE TABLE "), name, both(" ("), joinSkipEmpty(defs), both(")"+scope))
		out = append(out, Twin{Indexed: create[0], Plain: create[1]})
	}
	return out
}

// Drop returns DROP TABLE IF EXISTS statements for all tables of g in reverse
// link dependency order.
func (g *IndexGen) Drop() []string {
	var out []string
	for i := len(g.tables) - 1; i >= 0; i-- {
		name := g.tableName(i)
		out = append(out, "DROP TABLE IF EXISTS "+name[0], "DROP TABLE IF EXISTS "+name[1])
	}
	return out
}

// joinSkipEmpty returns the pair of the forms of ps with ", " between
// them, and leaves out an empty form.
func joinSkipEmpty(ps []pair) pair {
	var out pair
	for side := range out {
		var ss []string
		for _, p := range ps {
			if p[side] != "" {
				ss = append(ss, p[side])
			}
		}
		out[side] = strings.Join(ss, ", ")
	}
	return out
}

// writableColumnNames returns the column names of table i that INSERT writes
// (omitting STORED generated columns and tenant_id).
func (g *IndexGen) writableColumnNames(i int) []string {
	var names []string
	for _, c := range icols {
		if c.generated {
			continue
		}
		names = append(names, c.name)
	}
	for _, lc := range g.tables[i].linkCols {
		names = append(names, lc.name)
	}
	return names
}

// Insert returns the statements that insert n new rows into each table,
// the first table first, so that each link names a row that is there.
func (g *IndexGen) Insert(n int) []Twin {
	var out []Twin
	for i, tb := range g.tables {
		var rows []string
		for range n {
			row := &irow{id: tb.next}
			tb.next += 1 + int64(g.r.IntN(2))
			tb.rows = append(tb.rows, row)
			g.fill(i, row)
			rows = append(rows, "("+strings.Join(g.rowValues(i, row), ", ")+")")
		}
		stmt := " (" + strings.Join(g.writableColumnNames(i), ", ") + ") VALUES " + strings.Join(rows, ", ")
		name := g.tableName(i)
		out = append(out, Twin{Indexed: "INSERT INTO " + name[0] + stmt, Plain: "INSERT INTO " + name[1] + stmt})
	}
	return out
}

// InsertOne returns a statement that inserts n new rows (defaulting to 1 when
// n <= 0) into table i with RETURNING id, a, g.
func (g *IndexGen) InsertOne(i, n int) Twin {
	if n <= 0 {
		n = 1
	}
	tb := g.tables[i]
	var rows []string
	for range n {
		row := &irow{id: tb.next}
		tb.next += 1 + int64(g.r.IntN(2))
		tb.rows = append(tb.rows, row)
		g.fill(i, row)
		rows = append(rows, "("+strings.Join(g.rowValues(i, row), ", ")+")")
	}
	stmt := " (" + strings.Join(g.writableColumnNames(i), ", ") + ") VALUES " + strings.Join(rows, ", ") + " RETURNING id, a, g"
	name := g.tableName(i)
	return Twin{Indexed: "INSERT INTO " + name[0] + stmt, Plain: "INSERT INTO " + name[1] + stmt}
}

// fill sets the values of the row of the table i that a unique constraint
// or a link takes: u and the pair of a and s are new, and each link column
// respects every single-column and composite LINK on table i.
func (g *IndexGen) fill(i int, row *irow) {
	tb := g.tables[i]
	row.u = g.newU(tb, row)
	row.a, row.s = g.newAS(tb, row)
	g.fillLinkCols(i, row)
}

// fillLinkCols assigns consistent values to all linkCols of row on table i,
// including partial-NULL shapes on column-sharing composite links (t5).
func (g *IndexGen) fillLinkCols(i int, row *irow) {
	tb := g.tables[i]
	row.colVals = make(map[string]int64, len(tb.linkCols))
	switch tb.name {
	case "t5":
		// Cycle through full non-NULL, (valid_k1, NULL), (NULL, 999), and
		// (NULL, NULL) for the first 4 rows so partial-NULL rows always exist.
		mode := len(tb.rows) - 1
		if mode < 0 || mode >= 4 {
			mode = g.r.IntN(4)
		}
		switch mode {
		case 0:
			t4 := g.tables[4]
			r4 := pick(g.gen(), t4.rows)
			ck1 := r4.colVals["k1"]
			row.colVals["ck1"] = ck1
			row.colVals["ck2"] = r4.id
			if g.r.IntN(2) == 0 {
				var sameK1 []*irow
				for _, cand := range t4.rows {
					if cand.colVals["k1"] == ck1 {
						sameK1 = append(sameK1, cand)
					}
				}
				row.colVals["ck2_alt"] = pick(g.gen(), sameK1).id
			} else {
				row.colVals["ck2_alt"] = 0
			}
		case 1:
			row.colVals["ck1"] = g.targetSingle(tb.links[0], row, i)
			row.colVals["ck2"] = 0
			row.colVals["ck2_alt"] = 0
		case 2:
			row.colVals["ck1"] = 0
			row.colVals["ck2"] = 999
			row.colVals["ck2_alt"] = 0
		default:
			row.colVals["ck1"] = 0
			row.colVals["ck2"] = 0
			row.colVals["ck2_alt"] = 0
		}
	case "t6":
		r4 := pick(g.gen(), g.tables[4].rows)
		row.colVals["ck1"] = r4.colVals["k1"]
		row.colVals["ck2"] = r4.id
	default:
		for _, l := range tb.links {
			row.colVals[l.cols[0]] = g.targetSingle(l, row, i)
		}
	}
}

// targetSingle returns a target PK value for a single-column link l of row on
// table i, or 0 for NULL. A default link names a row that does not exist
// some of the time.
func (g *IndexGen) targetSingle(l ilink, row *irow, i int) int64 {
	if l.null && g.r.IntN(4) == 0 {
		return 0
	}
	if !l.enforced && g.r.IntN(5) == 0 {
		return danglingKey + g.r.Int64N(8)
	}
	if l.target == i && g.r.IntN(8) == 0 {
		return row.id
	}
	return pick(g.gen(), g.tables[l.target].rows).id
}

// danglingKey is the first key that a default link names with no target
// row: the generator gives no row such a key.
const danglingKey = 9000

// gen returns a Gen that shares the source of random numbers of g.
func (g *IndexGen) gen() *Gen { return &Gen{r: g.r} }

// newU returns a value of u for row: NULL, or a value that no other row of
// tb has.
func (g *IndexGen) newU(tb *itable, row *irow) string {
	if g.r.IntN(3) == 0 {
		return "NULL"
	}
	for {
		v := strconv.Itoa(g.r.IntN(40))
		if !slices.ContainsFunc(tb.rows, func(r *irow) bool { return r != row && r.u == v }) {
			return v
		}
	}
}

// newAS returns values of a and s for row: no other row of tb has both
// when s is not NULL.
func (g *IndexGen) newAS(tb *itable, row *irow) (a, s string) {
	for {
		a = strconv.Itoa(g.r.IntN(5) - 1)
		s = "NULL"
		if g.r.IntN(4) > 0 {
			s = g.gen().of(istrings)
		}
		if s == "NULL" || !slices.ContainsFunc(tb.rows, func(r *irow) bool { return r != row && r.a == a && r.s == s }) {
			return a, s
		}
	}
}

// typedValue returns a value (or NULL 1/4 of the time) for one of the typed
// scalar columns during INSERT/UPDATE.
func (g *IndexGen) typedValue(k valueKind) string {
	if g.r.IntN(4) == 0 {
		return "NULL"
	}
	switch k {
	case decimalKind:
		return g.gen().of(idecimalInsert)
	case floatKind:
		return g.gen().of(ifloatInsert)
	case timestampKind:
		return g.gen().of(itimestampValues)
	case dateKind:
		return g.gen().of(idateValues)
	case intervalKind:
		return g.gen().of(iintervalValues)
	case uuidKind:
		return g.gen().of(iuuidValues)
	case bytesKind:
		return g.gen().of(ibytesValues)
	case boolKind:
		return g.gen().of(iboolValues)
	case uint64Kind:
		return g.gen().of(iuint64Vals)
	case nomStringKind:
		return "CAST(" + g.gen().of(istrings) + " AS ig_str)"
	case intKind, stringKind, intsKind, stringsKind, nomIntKind, nomIntsKind, nomStructKind, nomMapKind:
		panic("querygen: typedValue on non-typed kind")
	default:
		panic("querygen: typedValue on unexpected kind")
	}
}

// nomIntValue returns a non-NULL ig_i64 expression.
func (g *IndexGen) nomIntValue() string {
	return "CAST(" + strconv.Itoa(g.r.IntN(5)-1) + " AS ig_i64)"
}

// nomInts returns an Array(ig_i64) of 0 to 3 small elements.
func (g *IndexGen) nomInts() string {
	n := g.r.IntN(4)
	if n == 0 {
		return "CAST(ARRAY[] AS Array(ig_i64))"
	}
	vs := make([]string, n)
	for i := range vs {
		vs[i] = "CAST(" + strconv.Itoa(g.r.IntN(5)) + " AS ig_i64)"
	}
	return "ARRAY[" + strings.Join(vs, ", ") + "]"
}

// nomStructValue returns a Nullable(Struct(a ig_i64, b Nullable(ig_str))) value.
func (g *IndexGen) nomStructValue() string {
	if g.r.IntN(4) == 0 {
		return "NULL"
	}
	a := strconv.Itoa(g.r.IntN(5) - 1)
	b := "null"
	if g.r.IntN(3) > 0 {
		b = `"` + g.gen().of(jsonKeys) + `"`
	}
	return `CAST(JSON '{"a":` + a + `,"b":` + b + `}' AS Struct(a ig_i64, b Nullable(ig_str)))`
}

// nomMapValue returns a Map(ig_str, ig_i64) value.
func (g *IndexGen) nomMapValue() string {
	var es []string
	for _, k := range jsonKeys {
		if g.r.IntN(2) == 0 {
			es = append(es, "CAST('"+k+"' AS ig_str) => CAST("+strconv.Itoa(g.r.IntN(5)-1)+" AS ig_i64)")
		}
	}
	if len(es) == 0 {
		return "CAST(MAP[] AS Map(ig_str, ig_i64))"
	}
	return "MAP[" + strings.Join(es, ", ") + "]"
}

// rowValues returns the values of the writable columns of row, a row of the
// table i, in the order of writableColumnNames.
func (g *IndexGen) rowValues(i int, row *irow) []string {
	vs := []string{
		strconv.FormatInt(row.id, 10),
		row.a,
		g.bValue(),
		row.s,
		row.u,
		g.typedValue(decimalKind),
		g.typedValue(floatKind),
		g.typedValue(timestampKind),
		g.typedValue(dateKind),
		g.typedValue(intervalKind),
		g.typedValue(uuidKind),
		g.typedValue(bytesKind),
		g.typedValue(boolKind),
		g.typedValue(uint64Kind),
		g.nomIntValue(),
		g.typedValue(nomStringKind),
		g.ints(),
		g.strs(),
		g.nomInts(),
		g.nomStructValue(),
		g.nomMapValue(),
	}
	for _, lc := range g.tables[i].linkCols {
		vs = append(vs, keyText(row.colVals[lc.name]))
	}
	return vs
}

// keyText returns the constant of the key k, or NULL for 0.
func keyText(k int64) string {
	if k == 0 {
		return "NULL"
	}
	return strconv.FormatInt(k, 10)
}

// bValue returns a value of b.
func (g *IndexGen) bValue() string {
	if g.r.IntN(4) == 0 {
		return "NULL"
	}
	return strconv.Itoa(g.r.IntN(5) - 1)
}

// ints returns an Array(INT64) of 0 to 3 small elements, which can repeat.
func (g *IndexGen) ints() string {
	n := g.r.IntN(4)
	if n == 0 {
		return "CAST(ARRAY[] AS Array(INT64))"
	}
	vs := make([]string, n)
	for i := range vs {
		vs[i] = strconv.Itoa(g.r.IntN(5))
	}
	return "ARRAY[" + strings.Join(vs, ", ") + "]"
}

// strs returns an Array(STRING) of 0 to 3 elements, which can repeat.
func (g *IndexGen) strs() string {
	n := g.r.IntN(4)
	if n == 0 {
		return "CAST(ARRAY[] AS Array(STRING))"
	}
	vs := make([]string, n)
	for i := range vs {
		vs[i] = g.gen().of(ielems)
	}
	return "ARRAY[" + strings.Join(vs, ", ") + "]"
}

// rowPKValues returns the primary key column values of row on table i in
// pkPlain order (matching the target PK of any LINK pointing to table i).
func (g *IndexGen) rowPKValues(i int, row *irow) []int64 {
	tb := g.tables[i]
	out := make([]int64, len(tb.pkPlain))
	for j, col := range tb.pkPlain {
		if col == "id" {
			out[j] = row.id
		} else {
			out[j] = row.colVals[col]
		}
	}
	return out
}

// isLinkTarget reports whether any table in g declares a LINK targeting table i.
func (g *IndexGen) isLinkTarget(i int) bool {
	for _, tb := range g.tables {
		for _, l := range tb.links {
			if l.target == i {
				return true
			}
		}
	}
	return false
}

// referenced reports whether a non-NULL ENFORCED link of any row names row
// on table i. A row that only default links name can go: the links then name
// a row that does not exist.
func (g *IndexGen) referenced(i int, row *irow) bool {
	want := g.rowPKValues(i, row)
	for _, tb := range g.tables {
		for _, l := range tb.links {
			if l.target != i || !l.enforced {
				continue
			}
			for _, r := range tb.rows {
				match := true
				for k, col := range l.cols {
					v := r.colVals[col]
					if v == 0 || v != want[k] {
						match = false
						break
					}
				}
				if match {
					return true
				}
			}
		}
	}
	return false
}

// pkWhere returns a WHERE predicate identifying row uniquely by its primary key.
func (g *IndexGen) pkWhere(i int, row *irow) string {
	tb := g.tables[i]
	parts := make([]string, len(tb.pkPlain))
	for j, col := range tb.pkPlain {
		if col == "id" {
			parts[j] = "id = " + strconv.FormatInt(row.id, 10)
		} else {
			parts[j] = col + " = " + strconv.FormatInt(row.colVals[col], 10)
		}
	}
	return " WHERE " + strings.Join(parts, " AND ")
}

// Write returns a statement that changes the rows of both sets: an UPDATE
// of one row that changes the values of its unique keys, typed/nominal
// columns, and links outside its primary key, a DELETE of one row that no link names, an UPSERT, or an UPDATE or
// DELETE whose generated condition chooses its rows.
func (g *IndexGen) Write() Twin {
	g.names = 0
	i := g.r.IntN(len(g.tables))
	tb := g.tables[i]
	name := g.tableName(i)
	switch n := g.r.IntN(10); {
	case n < 3 && len(tb.rows) > 0:
		row := pick(g.gen(), tb.rows)
		where := g.pkWhere(i, row)
		sets := []string{"b = " + g.bValue()}
		if g.r.IntN(2) == 0 {
			row.u = g.newU(tb, row)
			sets = append(sets, "u = "+row.u)
		}
		if g.r.IntN(2) == 0 {
			row.a, row.s = g.newAS(tb, row)
			sets = append(sets, "a = "+row.a, "s = "+row.s)
		}
		if g.r.IntN(2) == 0 {
			sets = append(sets,
				"d = "+g.typedValue(decimalKind),
				"f = "+g.typedValue(floatKind),
				"ts = "+g.typedValue(timestampKind),
				"dt = "+g.typedValue(dateKind),
				"iv = "+g.typedValue(intervalKind),
			)
		}
		if g.r.IntN(2) == 0 {
			sets = append(sets,
				"uu = "+g.typedValue(uuidKind),
				"by = "+g.typedValue(bytesKind),
				"ok = "+g.typedValue(boolKind),
				"u64 = "+g.typedValue(uint64Kind),
				"ni = "+g.nomIntValue(),
				"ns = "+g.typedValue(nomStringKind),
			)
		}
		if g.r.IntN(2) == 0 {
			sets = append(sets, "tags = "+g.ints(), "names = "+g.strs(), "ntags = "+g.nomInts(), "rec = "+g.nomStructValue(), "nmap = "+g.nomMapValue())
		}
		if g.r.IntN(2) == 0 && len(tb.pkIdx) == 1 {
			g.fillLinkCols(i, row)
			for _, lc := range tb.linkCols {
				sets = append(sets, lc.name+" = "+keyText(row.colVals[lc.name]))
			}
		}
		set := " SET " + strings.Join(sets, ", ") + where
		return Twin{Indexed: "UPDATE " + name[0] + set, Plain: "UPDATE " + name[1] + set}
	case n < 5:
		singlePK := []int{0, 1, 2, 5}
		if up, ok := g.upsert(singlePK[g.r.IntN(len(singlePK))]); ok {
			return up
		}
	case n < 6:
		var free []*irow
		for _, r := range tb.rows {
			if !g.referenced(i, r) {
				free = append(free, r)
			}
		}
		if len(free) > 0 {
			row := pick(g.gen(), free)
			where := g.pkWhere(i, row)
			tb.rows = slices.DeleteFunc(tb.rows, func(r *irow) bool { return r == row })
			return Twin{Indexed: "DELETE FROM " + name[0] + where, Plain: "DELETE FROM " + name[1] + where}
		}
	}
	src := source{q: name, table: i}
	where := g.where(src, 1)
	if !g.isLinkTarget(i) && g.r.IntN(2) == 0 {
		// No link names a row of this table. The rows that the statement
		// deletes stay in the rows of the generator: their values of the keys
		// are not taken by new rows, and a later write of one of them changes
		// no row in either set.
		s := cat(both("DELETE FROM "), name, both(" WHERE "), where, both(" RETURNING id, g"))
		return Twin{Indexed: s[0], Plain: s[1]}
	}
	s := cat(both("UPDATE "), name, both(" SET b = "+g.bValue()+", d = "+g.typedValue(decimalKind)+", f = "+g.typedValue(floatKind)+", ni = "+g.nomIntValue()+", ns = "+g.typedValue(nomStringKind)+", tags = "+g.ints()+", ntags = "+g.nomInts()+" WHERE "), where, both(" RETURNING id, b, g"))
	return Twin{Indexed: s[0], Plain: s[1]}
}

// Upsert returns an INSERT ... ON CONFLICT (id) DO UPDATE or DO NOTHING
// statement targeting t0, t1, t2, or t5 (where both sets share PRIMARY KEY (id)),
// combining an existing conflicting row and optionally a new row. On t0, it
// also exercises self-referencing LINK path evaluation across WHERE and
// RETURNING.
func (g *IndexGen) Upsert() Twin {
	cands := []int{0, 1, 2, 5}
	first := cands[g.r.IntN(len(cands))]
	for _, i := range append([]int{first}, cands...) {
		if tw, ok := g.upsert(i); ok {
			return tw
		}
	}
	return g.InsertOne(0, 1)
}

func (g *IndexGen) upsert(i int) (Twin, bool) {
	tb := g.tables[i]
	if len(tb.rows) == 0 {
		return Twin{}, false
	}
	g.names = 0
	name := g.tableName(i)
	existing := pick(g.gen(), tb.rows)

	doNothing := g.r.IntN(4) == 0
	// Build the conflicting excluded row with fresh unique values that do not
	// collide with any other row of tb.
	excl := &irow{id: existing.id}
	g.fill(i, excl)
	// Keep excl.u and (excl.a, excl.s) distinct from existing too so even if
	// DO UPDATE keeps or swaps them, no UNIQUE constraint fails.
	for excl.u != "NULL" && excl.u == existing.u {
		excl.u = g.newU(tb, existing)
	}
	for excl.s != "NULL" && excl.a == existing.a && excl.s == existing.s {
		excl.a, excl.s = g.newAS(tb, existing)
	}

	vals := []string{"(" + strings.Join(g.rowValues(i, excl), ", ") + ")"}
	if g.r.IntN(2) == 0 {
		added := &irow{id: tb.next}
		tb.next += 1 + int64(g.r.IntN(2))
		tb.rows = append(tb.rows, added)
		g.fill(i, added)
		// DO UPDATE gives existing the unique values of excl, so the added
		// row keeps clear of them too.
		for added.u != "NULL" && added.u == excl.u {
			added.u = g.newU(tb, added)
		}
		for added.s != "NULL" && added.a == excl.a && added.s == excl.s {
			added.a, added.s = g.newAS(tb, added)
		}
		vals = append(vals, "("+strings.Join(g.rowValues(i, added), ", ")+")")
	}

	cols := " (" + strings.Join(g.writableColumnNames(i), ", ") + ") VALUES " + strings.Join(vals, ", ")
	if doNothing {
		stmt := cols + " ON CONFLICT (id) DO NOTHING RETURNING id, a, b, g"
		return Twin{Indexed: "INSERT INTO " + name[0] + stmt, Plain: "INSERT INTO " + name[1] + stmt}, true
	}

	// Update existing's tracked unique/link fields to match DO UPDATE SET.
	existing.a, existing.s, existing.u = excl.a, excl.s, excl.u
	existing.colVals = maps.Clone(excl.colVals)

	sets := []string{
		"a = excluded.a",
		"b = excluded.b",
		"s = excluded.s",
		"u = excluded.u",
		"d = excluded.d",
		"f = excluded.f",
		"ts = excluded.ts",
		"dt = excluded.dt",
		"iv = excluded.iv",
		"uu = excluded.uu",
		"by = excluded.by",
		"ok = excluded.ok",
		"u64 = excluded.u64",
		"ni = excluded.ni",
		"ns = excluded.ns",
		"tags = excluded.tags",
		"names = excluded.names",
		"ntags = excluded.ntags",
		"rec = excluded.rec",
		"nmap = excluded.nmap",
	}
	for _, lc := range tb.linkCols {
		sets = append(sets, lc.name+" = excluded."+lc.name)
	}

	if i == 0 {
		// On t0, follow the self-referencing up link in both DO UPDATE WHERE
		// (always true) and RETURNING to verify fresh post-write path reads.
		zW := g.alias()
		zR := g.alias()
		whereIdx := " WHERE " + name[0] + ".up IS NULL OR " + name[0] + ".up_lnk.a >= -100"
		wherePlain := " WHERE " + name[1] + ".up IS NULL OR (SELECT " + zW + ".a FROM " + name[1] + " AS " + zW + " WHERE " + zW + ".id = " + name[1] + ".up) >= -100"
		retIdx := " RETURNING id, a, b, g, up_lnk.a"
		retPlain := " RETURNING id, a, b, g, (SELECT " + zR + ".a FROM " + name[1] + " AS " + zR + " WHERE " + zR + ".id = " + name[1] + ".up)"
		clause := " ON CONFLICT (id) DO UPDATE SET " + strings.Join(sets, ", ")
		return Twin{
			Indexed: "INSERT INTO " + name[0] + cols + clause + whereIdx + retIdx,
			Plain:   "INSERT INTO " + name[1] + cols + clause + wherePlain + retPlain,
		}, true
	}

	clause := " ON CONFLICT (id) DO UPDATE SET " + strings.Join(sets, ", ") + " RETURNING id, a, b, g"
	return Twin{
		Indexed: "INSERT INTO " + name[0] + cols + clause,
		Plain:   "INSERT INTO " + name[1] + cols + clause,
	}, true
}

// DeleteAndReinsert returns a DELETE of an unreferenced row followed by an
// INSERT of the same primary key with fresh indexed values, exercising old
// row_id bit clearing and new row_id bit setting within one transaction.
func (g *IndexGen) DeleteAndReinsert() []Twin {
	order := []int{6, 5, 2, 3, 4, 1, 0}
	g.r.Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })
	for _, i := range order {
		tb := g.tables[i]
		var free []*irow
		for _, r := range tb.rows {
			if !g.referenced(i, r) {
				free = append(free, r)
			}
		}
		if len(free) == 0 {
			continue
		}
		row := pick(g.gen(), free)
		name := g.tableName(i)
		delWhere := g.pkWhere(i, row) + " RETURNING id, a, g"
		del := Twin{Indexed: "DELETE FROM " + name[0] + delWhere, Plain: "DELETE FROM " + name[1] + delWhere}
		g.fill(i, row)
		insStmt := " (" + strings.Join(g.writableColumnNames(i), ", ") + ") VALUES (" + strings.Join(g.rowValues(i, row), ", ") + ") RETURNING id, a, g"
		ins := Twin{Indexed: "INSERT INTO " + name[0] + insStmt, Plain: "INSERT INTO " + name[1] + insStmt}
		return []Twin{del, ins}
	}
	return []Twin{g.InsertOne(2, 1)}
}

// UpdateSameRowChain returns three consecutive UPDATE statements on one row
// that flip indexed scalar, typed, nominal, STORED, and Array columns through
// non-NULL -> NULL / empty ARRAY[] -> non-NULL transitions within a single
// transaction.
func (g *IndexGen) UpdateSameRowChain() []Twin {
	var populated []int
	for i, tb := range g.tables {
		if len(tb.rows) > 0 {
			populated = append(populated, i)
		}
	}
	if len(populated) == 0 {
		return nil
	}
	i := populated[g.r.IntN(len(populated))]
	tb := g.tables[i]
	row := pick(g.gen(), tb.rows)
	name := g.tableName(i)
	where := g.pkWhere(i, row) + " RETURNING id, a, b, g"

	// Step 1: non-NULL values including canonicalization forms (-0.0e0, 1.0, +09:00).
	row.u = g.newU(tb, row)
	row.a, row.s = g.newAS(tb, row)
	step1 := " SET a = " + row.a + ", b = 2, s = " + row.s + ", u = " + row.u +
		", d = 1.0, f = -0.0e0, ts = TIMESTAMP '2026-01-15T09:00:00+09:00', dt = DATE '2026-01-15', iv = INTERVAL '1 day'" +
		", uu = UUID '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091', by = X'00ff', ok = TRUE, u64 = CAST('18446744073709551615' AS UINT64)" +
		", ni = CAST(1 AS ig_i64), ns = CAST('a' AS ig_str)" +
		", tags = ARRAY[1, 2], names = ARRAY['a', 'b'], ntags = ARRAY[CAST(1 AS ig_i64), CAST(2 AS ig_i64)]" +
		`, rec = CAST(JSON '{"a":1,"b":"a"}' AS Struct(a ig_i64, b Nullable(ig_str))), nmap = MAP[CAST('a' AS ig_str) => CAST(1 AS ig_i64)]` + where

	// Step 2: transition nullable columns to NULL (including g via b = NULL) and Arrays to ARRAY[].
	step2 := " SET b = NULL, s = NULL, u = NULL, d = NULL, f = NULL, ts = NULL, dt = NULL, iv = NULL, uu = NULL, by = NULL, ok = NULL, u64 = NULL" +
		", ns = NULL, rec = NULL" +
		", tags = CAST(ARRAY[] AS Array(INT64)), names = CAST(ARRAY[] AS Array(STRING)), ntags = CAST(ARRAY[] AS Array(ig_i64)), nmap = CAST(MAP[] AS Map(ig_str, ig_i64))" + where

	// Step 3: transition back to fresh non-NULL values with alternate canonical forms.
	row.u = g.newU(tb, row)
	row.a, row.s = g.newAS(tb, row)
	step3 := " SET a = " + row.a + ", b = " + g.bValue() + ", s = " + row.s + ", u = " + row.u +
		", d = 1.00, f = 0e0, ts = TIMESTAMP '2026-01-15T00:00:00Z', dt = " + g.typedValue(dateKind) +
		", iv = INTERVAL '24 hours', uu = " + g.typedValue(uuidKind) + ", by = " + g.typedValue(bytesKind) +
		", ok = " + g.typedValue(boolKind) + ", u64 = " + g.typedValue(uint64Kind) +
		", ni = " + g.nomIntValue() + ", ns = " + g.typedValue(nomStringKind) +
		", tags = ARRAY[2], names = ARRAY['b'], ntags = ARRAY[CAST(2 AS ig_i64)]" +
		", rec = " + g.nomStructValue() + ", nmap = " + g.nomMapValue() + where

	return []Twin{
		{Indexed: "UPDATE " + name[0] + step1, Plain: "UPDATE " + name[1] + step1},
		{Indexed: "UPDATE " + name[0] + step2, Plain: "UPDATE " + name[1] + step2},
		{Indexed: "UPDATE " + name[0] + step3, Plain: "UPDATE " + name[1] + step3},
	}
}

// source is a read of a table that expressions read: the name that
// qualifies its columns, and the index of the table.
type source struct {
	q           pair
	table       int
	crossTenant bool
}

// operand is an expression of a column of a read, or of a column at the
// end of a path from it.
type operand struct {
	text pair
	// linkText is the LINK path expression on the Indexed side when link != nil.
	linkText string
	// plainLinkCols holds the Plain-side constituent column expressions for
	// link (length 1 for single-column links, 2 for composite links).
	plainLinkCols []string
	// tenantQual is the alias whose tenant_id scopes links followed from this
	// operand in a cross-tenant query on TENANT KEY tables.
	tenantQual string
	col        icol
	// link is the link that this operand can step through, or nil.
	link *ilink
	// keyOf is the index of the table whose primary key the operand
	// holds, when it is a key or a link column.
	keyOf int
	// nullPath is true when the operand follows a link that can be NULL.
	nullPath bool
	// fromLink is true when this operand traverses a declared LINK path.
	fromLink bool
}

// alias returns a new alias.
func (g *IndexGen) alias() string {
	g.names++
	return "z" + strconv.Itoa(g.names)
}

// own returns the operands of the columns of the read src itself.
func (g *IndexGen) own(src source) []operand {
	tq := ""
	if src.crossTenant {
		tq = src.q[1]
	}
	tb := g.tables[src.table]
	var out []operand
	for _, c := range icols {
		out = append(out, operand{text: cat(src.q, both("."+c.name)), tenantQual: tq, col: c, keyOf: src.table})
	}
	for _, lc := range tb.linkCols {
		keyOf := src.table
		var singleLink *ilink
		for idx := range tb.links {
			l := &tb.links[idx]
			if len(l.cols) == 1 && l.cols[0] == lc.name {
				singleLink = l
				keyOf = l.target
				break
			}
		}
		op := operand{
			text:       cat(src.q, both("."+lc.name)),
			tenantQual: tq,
			col:        icol{name: lc.name, kind: intKind, null: lc.null},
			keyOf:      keyOf,
		}
		if singleLink != nil {
			op.link = singleLink
			op.linkText = src.q[0] + "." + singleLink.linkName
			op.plainLinkCols = []string{src.q[1] + "." + lc.name}
		}
		out = append(out, op)
	}
	return out
}

// linkStart returns a link-stepping operand for link l on src.
func (g *IndexGen) linkStart(src source, l *ilink) operand {
	tq := ""
	if src.crossTenant {
		tq = src.q[1]
	}
	plainCols := make([]string, len(l.cols))
	for i, c := range l.cols {
		plainCols[i] = src.q[1] + "." + c
	}
	return operand{
		linkText:      src.q[0] + "." + l.linkName,
		plainLinkCols: plainCols,
		tenantQual:    tq,
		link:          l,
		keyOf:         l.target,
		nullPath:      l.nullable(),
	}
}

// follow returns the operand of the column c of the row that the link op
// names: a path in the set with indexes, and a subquery that reads the
// target by its primary key (single or composite) in the other set.
func (g *IndexGen) follow(op operand, c icol) operand {
	z := g.alias()
	targetIdx := op.link.target
	target := g.tableName(targetIdx)
	targetPK := g.tables[targetIdx].pkPlain
	conds := make([]string, len(targetPK))
	for i, pkCol := range targetPK {
		conds[i] = z + "." + pkCol + " = " + op.plainLinkCols[i]
	}
	if op.tenantQual != "" {
		conds = append(conds, z+".tenant_id = "+op.tenantQual+".tenant_id")
	}
	out := operand{
		text:       pair{op.linkText + "." + c.name, "(SELECT " + z + "." + c.name + " FROM " + target[1] + " AS " + z + " WHERE " + strings.Join(conds, " AND ") + ")"},
		tenantQual: op.tenantQual,
		col:        c,
		keyOf:      targetIdx,
		nullPath:   op.nullPath || op.link.nullable(),
	}
	if op.link.nullable() {
		out.col.null = true
	}
	return out
}

// stepLink advances a link operand across one hop to a link on its target table.
func (g *IndexGen) stepLink(op operand, next *ilink) operand {
	plainCols := make([]string, len(next.cols))
	for i, col := range next.cols {
		plainCols[i] = g.follow(op, icol{name: col, kind: intKind, null: next.nullable()}).text[1]
	}
	return operand{
		linkText:      op.linkText + "." + next.linkName,
		plainLinkCols: plainCols,
		tenantQual:    op.tenantQual,
		link:          next,
		keyOf:         next.target,
		nullPath:      op.nullPath || op.link.nullable() || next.nullable(),
	}
}

// targetColumns returns the scalar/array columns available on table idx
// (including its PK link columns such as k1 on t4).
func (g *IndexGen) targetColumns(idx int) []icol {
	tb := g.tables[idx]
	cols := make([]icol, 0, len(icols)+len(tb.linkCols))
	for _, c := range icols {
		if c.kind == nomStructKind || c.kind == nomMapKind {
			continue
		}
		cols = append(cols, c)
	}
	for _, lc := range tb.linkCols {
		cols = append(cols, icol{name: lc.name, kind: intKind, null: lc.null})
	}
	return cols
}

// linkOperand follows a declared LINK on src (single-column or composite,
// 1 or 2 hops) to a column on the target table.
func (g *IndexGen) linkOperand(src source) (operand, bool) {
	tb := g.tables[src.table]
	if len(tb.links) == 0 {
		return operand{}, false
	}
	l := &tb.links[g.r.IntN(len(tb.links))]
	op := g.linkStart(src, l)
	// Follow a second hop half the time when the target itself has LINKs.
	targetTB := g.tables[op.link.target]
	if len(targetTB.links) > 0 && g.r.IntN(2) == 0 {
		l2 := &targetTB.links[g.r.IntN(len(targetTB.links))]
		op = g.stepLink(op, l2)
		targetTB = g.tables[op.link.target]
	}
	var cands []icol
	for _, c := range g.targetColumns(op.link.target) {
		if c.kind.isArray() && op.nullPath {
			continue
		}
		cands = append(cands, c)
	}
	// Prefer indexed target columns (including PK columns and nominal ni/ns) so
	// cross-link WHERE exercises bidirectional bitmap execution frequently.
	var indexed []icol
	for _, c := range cands {
		if c.name == targetTB.pkPlain[0] || slices.Contains(targetTB.indexes, c.name) {
			indexed = append(indexed, c)
		}
	}
	var chosen icol
	if len(indexed) > 0 && g.r.IntN(4) < 3 {
		chosen = pick(g.gen(), indexed)
	} else {
		chosen = pick(g.gen(), cands)
	}
	out := g.follow(op, chosen)
	out.fromLink = true
	if len(l.cols) >= 2 {
		g.mark("composite_link")
	}
	return out, true
}

// operand returns an operand of the read src: a column of its own, or a
// column at the end of a single-hop or multi-hop link path from it.
func (g *IndexGen) operand(src source) operand {
	if len(g.tables[src.table].links) > 0 && g.r.IntN(3) == 0 {
		if op, ok := g.linkOperand(src); ok {
			return op
		}
	}
	ops := g.own(src)
	// Balance core/nominal/link columns against the 9 typed scalar columns so
	// every key kind and every comparable type gets frequent coverage.
	var core, typed []operand
	for _, op := range ops {
		if op.col.kind == nomStructKind || op.col.kind == nomMapKind {
			continue
		}
		if op.link != nil || op.col.kind == intKind || op.col.kind == stringKind || op.col.kind == nomIntKind || op.col.kind == nomStringKind || op.col.kind.isArray() {
			core = append(core, op)
		} else {
			typed = append(typed, op)
		}
	}
	if len(typed) > 0 && g.r.IntN(3) == 0 {
		return pick(g.gen(), typed)
	}
	return pick(g.gen(), core)
}

// keyStep returns the key of the row that a single-column ENFORCED link op
// names: the step to the primary key in the set with indexes, which reads no
// row, and the INT64 column itself in the other set. It returns op for a
// default link, whose step to the primary key gives NULL for a missing row.
func keyStep(op operand) operand {
	if op.link == nil || len(op.link.cols) != 1 || !op.link.enforced {
		return op
	}
	op.text[0] = op.linkText + ".id"
	op.col.name = "id"
	op.link = nil
	return op
}

// constant returns a constant to compare with the operand op.
func (g *IndexGen) constant(op operand) string {
	switch op.col.kind {
	case stringKind:
		return g.gen().of(istrings)
	case nomStringKind:
		return "CAST(" + g.gen().of(istrings) + " AS ig_str)"
	case nomIntKind:
		return "CAST(" + strconv.FormatInt(op.col.lo+g.r.Int64N(op.col.hi-op.col.lo+1), 10) + " AS ig_i64)"
	case nomIntsKind:
		return "CAST(" + strconv.Itoa(g.r.IntN(6)-1) + " AS ig_i64)"
	case decimalKind:
		return g.gen().of(idecimalQuery)
	case floatKind:
		return g.gen().of(ifloatQuery)
	case timestampKind:
		return g.gen().of(itimestampValues)
	case dateKind:
		return g.gen().of(idateValues)
	case intervalKind:
		return g.gen().of(iintervalValues)
	case uuidKind:
		return g.gen().of(iuuidValues)
	case bytesKind:
		return g.gen().of(ibytesValues)
	case boolKind:
		return g.gen().of(iboolValues)
	case uint64Kind:
		return g.gen().of(iuint64Vals)
	case intsKind:
		return strconv.Itoa(g.r.IntN(6) - 1)
	case stringsKind:
		return g.gen().of(ielems)
	case intKind:
	case nomStructKind, nomMapKind:
		panic("querygen: constant on non-scalar kind")
	}
	if op.link != nil || op.col.name == "id" || op.col.name == "k1" || op.col.name == "ck1" || op.col.name == "ck2" || op.col.name == "ck2_alt" || op.col.name == KeyLink {
		return strconv.Itoa(g.r.IntN(int(g.tables[op.keyOf].next) + 1))
	}
	return strconv.FormatInt(op.col.lo+g.r.Int64N(op.col.hi-op.col.lo+1), 10)
}

// constants returns 1 to 3 constants to compare with op, occasionally
// including NULL to exercise 3-valued IN and NOT IN semantics.
func (g *IndexGen) constants(op operand) []string {
	vs := make([]string, 1+g.r.IntN(3))
	for i := range vs {
		if g.r.IntN(10) == 0 {
			vs[i] = "NULL"
		} else {
			vs[i] = g.constant(op)
		}
	}
	return vs
}

// arrayConstant returns an Array of 0 to 3 constants of the elements of
// the Array op.
func (g *IndexGen) arrayConstant(op operand) string {
	n := g.r.IntN(4)
	if n == 0 {
		return "CAST(ARRAY[] AS " + columnType(op.col) + ")"
	}
	vs := make([]string, n)
	for i := range vs {
		vs[i] = g.constant(op)
	}
	return "ARRAY[" + strings.Join(vs, ", ") + "]"
}

// where returns the condition of WHERE of a read of src: 1 to 3 terms that
// AND joins, or a compound OR / NOT expression. depth is the depth of the
// subqueries that a term can still have.
func (g *IndexGen) where(src source, depth int) pair {
	if g.r.IntN(6) == 0 {
		return g.boolExpr(src, depth, 2)
	}
	terms := make([]pair, 1+g.r.IntN(3))
	for i := range terms {
		terms[i] = g.boolExpr(src, depth, 2)
	}
	return joined(" AND ", terms)
}

// boolExpr returns a boolean expression over src combining AND, OR, and NOT
// up to boolDepth levels deep.
func (g *IndexGen) boolExpr(src source, subDepth, boolDepth int) pair {
	if boolDepth > 0 {
		switch n := g.r.IntN(22); {
		case n < 3:
			return cat(both("NOT ("), g.boolExpr(src, subDepth, boolDepth-1), both(")"))
		case n < 6:
			return cat(both("("), g.boolExpr(src, subDepth, boolDepth-1), both(" OR "), g.boolExpr(src, subDepth, boolDepth-1), both(")"))
		case n < 8:
			return cat(both("("), g.boolExpr(src, subDepth, boolDepth-1), both(" AND "), g.boolExpr(src, subDepth, boolDepth-1), both(")"))
		case n < 12 && subDepth > 0:
			if t, ok := g.queryTerm(src, subDepth-1); ok {
				return t
			}
		case n < 14:
			// Composite PK-prefix BitmapPK predicate on multi-column PK tables.
			tb := g.tables[src.table]
			if len(tb.pkPlain) >= 2 {
				if g.inOuterWhere {
					g.mark("composite_pk_prefix")
				}
				k0 := strconv.Itoa(1 + g.r.IntN(max(1, int(g.tables[0].next))))
				k1 := strconv.Itoa(1 + g.r.IntN(max(1, int(tb.next))))
				p0 := cat(src.q, both("."+tb.pkPlain[0]+" = "+k0))
				p1 := cat(src.q, both("."+tb.pkPlain[1]+" >= "+k1))
				if g.r.IntN(2) == 0 {
					return cat(both("("), p0, both(" AND "), p1, both(")"))
				}
				return cat(both("("), p0, both(" AND "), g.leafTerm(src), both(")"))
			}
		}
	}
	return g.leafTerm(src)
}

// leafTerm returns a single predicate on an operand of src.
func (g *IndexGen) leafTerm(src source) pair {
	// Occasionally emit short-circuit guarded non_null(...) predicates.
	if g.r.IntN(16) == 0 {
		g.mark("guarded_non_null")
		if g.r.IntN(2) == 0 {
			c := strconv.Itoa(g.r.IntN(5) - 1)
			return cat(both("("), src.q, both(".b IS NOT NULL AND non_null("), src.q, both(".b) >= "+c+")"))
		}
		g.mark("nominal_scalar")
		v := "CAST(" + g.gen().of(istrings) + " AS ig_str)"
		return cat(both("("), src.q, both(".ns IS NULL OR non_null("), src.q, both(".ns) = "+v+")"))
	}
	// Occasionally emit Map(ig_str, ig_i64) lookup predicates on nmap.
	if g.r.IntN(18) == 0 {
		g.mark("nominal_map")
		k := "CAST('" + g.gen().of(jsonKeys) + "' AS ig_str)"
		lookup := cat(src.q, both(".nmap["+k+"]"))
		switch g.r.IntN(3) {
		case 0:
			return cat(lookup, both(" IS NULL"))
		case 1:
			return cat(lookup, both(" IS NOT NULL"))
		default:
			return cat(lookup, both(" = CAST("+strconv.Itoa(g.r.IntN(5)-1)+" AS ig_i64)"))
		}
	}
	op := g.operand(src)
	if op.fromLink && g.inOuterWhere {
		g.mark("cross_link_where")
	}
	if op.col.kind.isNominalScalar() {
		g.mark("nominal_scalar")
	} else if op.col.kind == nomIntsKind {
		g.mark("nominal_array")
	}
	if op.col.kind.isArray() {
		x := op.text
		switch g.r.IntN(5) {
		case 0, 1:
			return cat(both("has("), x, both(", "+g.constant(op)+")"))
		case 2:
			return cat(both("has_any("), x, both(", "+g.arrayConstant(op)+")"))
		case 3:
			return cat(both("has_any("+g.arrayConstant(op)+", "), x, both(")"))
		}
		return cat(both("has_all("), x, both(", "+g.arrayConstant(op)+")"))
	}
	if t, ok := g.nullSafeTerm(op); ok {
		return t
	}
	n := g.r.IntN(14)
	if op.link != nil && len(op.link.cols) == 1 && (n >= 9 || n >= 6 && !op.col.null) {
		// The comparisons and BETWEEN take the key of a single-column link.
		op = keyStep(op)
	}
	x := op.text
	switch {
	case n < 3:
		return cat(x, both(" = "+g.constant(op)))
	case n < 4:
		return cat(both(g.constant(op)+" = "), x)
	case n < 6:
		return cat(x, both(" IN ("+strings.Join(g.constants(op), ", ")+")"))
	case n < 8:
		return cat(x, both(" IS NULL"))
	case n < 9:
		return cat(x, both(" IS NOT NULL"))
	case n < 11:
		return cat(x, both(" "+g.gen().one("<", "<=", ">", ">=")+" "+g.constant(op)))
	case n < 12:
		return cat(both(g.constant(op)+" "+g.gen().one("<", "<=", ">", ">=")+" "), x)
	}
	lo, hi := g.constant(op), g.constant(op)
	return cat(x, both(" BETWEEN "+lo+" AND "+hi))
}

// nullSafeKind reports whether a condition can compare a column of the
// kind k with an Array of its constants and with NULL: the constants of
// the kind all have the type of the column.
func nullSafeKind(k valueKind) bool {
	switch k {
	case intKind, stringKind, uint64Kind, uuidKind, boolKind, dateKind, nomIntKind, nomStringKind:
		return true
	case decimalKind, floatKind, timestampKind, intervalKind, bytesKind, intsKind, stringsKind, nomIntsKind, nomStructKind, nomMapKind:
	}
	return false
}

// nullSafeTerm returns, at times, a condition on the scalar operand op that
// NULL takes part in: op IS NOT DISTINCT FROM a constant or NULL, in either
// order, or has(<array of constants>, op), with an empty Array at times. A
// single-column link compares by its key. It returns false when it gives no
// condition.
func (g *IndexGen) nullSafeTerm(op operand) (pair, bool) {
	if g.r.IntN(7) != 0 {
		return pair{}, false
	}
	if op.link != nil {
		if len(op.link.cols) != 1 {
			return pair{}, false
		}
		op = keyStep(op)
	}
	if !nullSafeKind(op.col.kind) {
		return pair{}, false
	}
	c := g.constant(op)
	if g.r.IntN(3) == 0 {
		c = "NULL"
	}
	switch g.r.IntN(4) {
	case 0:
		g.mark("not_distinct")
		return cat(op.text, both(" IS NOT DISTINCT FROM "+c)), true
	case 1:
		g.mark("not_distinct")
		return cat(both(c+" IS NOT DISTINCT FROM "), op.text), true
	}
	g.mark("reverse_has")
	vs := make([]string, g.r.IntN(4))
	for i := range vs {
		vs[i] = g.constant(op)
	}
	arr := "ARRAY[" + strings.Join(vs, ", ") + "]"
	if len(vs) == 0 {
		arr = "CAST(ARRAY[] AS Array(" + columnType(icol{kind: op.col.kind}) + "))"
	}
	return cat(both("has("+arr+", "), op.text, both(")")), true
}

// subWhere builds a subquery WHERE predicate with inOuterWhere cleared so
// nested predicates do not mark outer-query WHERE features.
func (g *IndexGen) subWhere(sub source, depth int) pair {
	prevOuter := g.inOuterWhere
	g.inOuterWhere = false
	out := g.where(sub, depth)
	g.inOuterWhere = prevOuter
	return out
}

// queryTerm returns a term of src with a subquery: pk IN (<query>), a link
// or column IN (<query>), or EXISTS of child rows whose link names src.
func (g *IndexGen) queryTerm(src source, depth int) (pair, bool) {
	own := g.own(src)
	tb := g.tables[src.table]
	switch g.r.IntN(4) {
	case 0:
		// Explicit pk IN (<query>) (single PK id or leading composite PK k1/ck1).
		if g.inOuterWhere {
			g.mark("pk_in_subquery")
		}
		leadPK := tb.pkPlain[0]
		z := g.alias()
		other := g.r.IntN(len(g.tables))
		sub := source{q: both(z), table: other, crossTenant: src.crossTenant}
		subWhere := g.subWhere(sub, depth)
		if src.crossTenant {
			subWhere = cat(subWhere, pair{" AND " + z + ".tenant_id = " + src.q[0] + ".tenant_id", " AND " + z + ".tenant_id = " + src.q[1] + ".tenant_id"})
		}
		return cat(src.q, both("."+leadPK+" IN (SELECT "+z+".id FROM "), g.tableName(other), both(" AS "+z+" WHERE "), subWhere, both(")")), true
	case 1:
		var links []operand
		for _, op := range own {
			if op.link != nil && len(op.link.cols) == 1 {
				links = append(links, op)
			}
		}
		if len(links) == 0 {
			return pair{}, false
		}
		op := pick(g.gen(), links)
		z := g.alias()
		sub := source{q: both(z), table: op.link.target, crossTenant: src.crossTenant}
		subWhere := g.subWhere(sub, depth)
		if src.crossTenant {
			subWhere = cat(subWhere, pair{" AND " + z + ".tenant_id = " + src.q[0] + ".tenant_id", " AND " + z + ".tenant_id = " + src.q[1] + ".tenant_id"})
		}
		return cat(op.text, both(" IN (SELECT "+z+".id FROM "), g.tableName(op.link.target), both(" AS "+z+" WHERE "), subWhere, both(")")), true
	case 2:
		var cols []operand
		for _, op := range own {
			if op.col.kind.isOrdered() && op.link == nil {
				cols = append(cols, op)
			}
		}
		op := pick(g.gen(), cols)
		z := g.alias()
		other := g.r.IntN(len(g.tables))
		sub := source{q: both(z), table: other, crossTenant: src.crossTenant}
		col := op.col.name
		if op.col.kind == intKind {
			col = g.gen().one("a", "b", "u", "g")
		}
		return cat(op.text, both(" IN (SELECT "+z+"."+col+" FROM "), g.tableName(other), both(" AS "+z+" WHERE "), g.subWhere(sub, depth), both(")")), true
	}
	child, ok := g.child(src)
	if !ok {
		return pair{}, false
	}
	z := g.alias()
	sub := source{q: both(z), table: child.table, crossTenant: src.crossTenant}
	var conds []pair
	targetPK := g.tables[src.table].pkPlain
	for k, col := range child.cols {
		conds = append(conds, cat(both(z+"."+col+" = "), src.q, both("."+targetPK[k])))
	}
	if src.crossTenant {
		conds = append(conds, pair{z + ".tenant_id = " + src.q[0] + ".tenant_id", z + ".tenant_id = " + src.q[1] + ".tenant_id"})
	}
	cond := joined(" AND ", conds)
	if g.r.IntN(2) == 0 {
		cond = cat(cond, both(" AND "), g.subWhere(sub, depth))
	}
	return cat(both("EXISTS (SELECT 1 FROM "), g.tableName(child.table), both(" AS "+z+" WHERE "), cond, both(")")), true
}

// childLink is a link that names a row of a table: the index of its table,
// and its constituent columns.
type childLink struct {
	table int
	cols  []string
}

// child returns a link that names the rows of the table of src. ok is false
// when no link names them.
func (g *IndexGen) child(src source) (childLink, bool) {
	var out []childLink
	for i, tb := range g.tables {
		for _, l := range tb.links {
			if l.target == src.table {
				out = append(out, childLink{table: i, cols: l.cols})
			}
		}
	}
	if len(out) == 0 {
		return childLink{}, false
	}
	return pick(g.gen(), out), true
}

// linkProjectionItem returns a SELECT item pair exercising x.(a, b AS alias,
// sub.(c, d)) on the Indexed side and an equivalent 2+-column scalar subquery
// on the Plain side (covering PK-only, alias, nested sub.(...), and partial-
// NULL / Nullable short-circuit cases).
func (g *IndexGen) linkProjectionItem(src source) (pair, bool) {
	tb := g.tables[src.table]
	if len(tb.links) == 0 {
		return pair{}, false
	}
	l := &tb.links[g.r.IntN(len(tb.links))]
	targetTB := g.tables[l.target]
	z := g.alias()
	var conds []string
	for k, pkCol := range targetTB.pkPlain {
		conds = append(conds, z+"."+pkCol+" = "+src.q[1]+"."+l.cols[k])
	}
	if src.crossTenant {
		conds = append(conds, z+".tenant_id = "+src.q[1]+".tenant_id")
	}
	wherePlain := strings.Join(conds, " AND ")
	wrapPlain := func(subSQL string) string {
		if !l.nullable() {
			return "non_null((" + subSQL + "))"
		}
		return "(" + subSQL + ")"
	}
	choice := g.r.IntN(3)
	if choice == 2 && len(targetTB.links) == 0 {
		choice = 1
	}
	switch choice {
	case 0:
		g.mark("link_proj_pk_only")
		if len(l.cols) >= 2 {
			g.mark("composite_link")
		}
		// PK-only projection (exercises PK-only zero-lookup & partial-NULL short-circuit).
		if len(targetTB.pkPlain) >= 2 {
			idxSQL := src.q[0] + "." + l.linkName + ".(" + strings.Join(targetTB.pkPlain, ", ") + ")"
			var selCols []string
			for _, pkCol := range targetTB.pkPlain {
				selCols = append(selCols, z+"."+pkCol)
			}
			plnSQL := wrapPlain("SELECT " + strings.Join(selCols, ", ") + " FROM " + g.tableName(l.target)[1] + " AS " + z + " WHERE " + wherePlain)
			return pair{idxSQL, plnSQL}, true
		}
		// Single-PK PK-only projection: Struct(id INT64) vs STRUCT(id AS id) inside subquery.
		idxSQL := src.q[0] + "." + l.linkName + ".(id)"
		plnSQL := wrapPlain("SELECT STRUCT(" + z + ".id AS id) FROM " + g.tableName(l.target)[1] + " AS " + z + " WHERE " + wherePlain)
		return pair{idxSQL, plnSQL}, true
	case 1:
		g.mark("link_proj_alias")
		if len(l.cols) >= 2 {
			g.mark("composite_link")
		}
		// Multi-field with alias.
		pk0 := targetTB.pkPlain[0]
		idxSQL := src.q[0] + "." + l.linkName + ".(" + pk0 + ", a AS fa, s AS fs)"
		plnSQL := wrapPlain("SELECT " + z + "." + pk0 + ", " + z + ".a AS fa, " + z + ".s AS fs FROM " + g.tableName(l.target)[1] + " AS " + z + " WHERE " + wherePlain)
		return pair{idxSQL, plnSQL}, true
	default:
		g.mark("link_proj_nested")
		if len(l.cols) >= 2 {
			g.mark("composite_link")
		}
		// Nested multi-field projection x.(pk0, a AS fa, sub.(id, s AS ps)).
		sub := &targetTB.links[0]
		subTarget := g.tables[sub.target]
		z2 := g.alias()
		var subConds []string
		for k, pkCol := range subTarget.pkPlain {
			subConds = append(subConds, z2+"."+pkCol+" = "+z+"."+sub.cols[k])
		}
		if src.crossTenant {
			subConds = append(subConds, z2+".tenant_id = "+z+".tenant_id")
		}
		subSub := "SELECT " + z2 + "." + subTarget.pkPlain[0] + ", " + z2 + ".s AS ps FROM " + g.tableName(sub.target)[1] + " AS " + z2 + " WHERE " + strings.Join(subConds, " AND ")
		subPlainExpr := "(" + subSub + ")"
		if !sub.nullable() {
			subPlainExpr = "non_null((" + subSub + "))"
		}
		pk0 := targetTB.pkPlain[0]
		idxSQL := src.q[0] + "." + l.linkName + ".(" + pk0 + ", a AS fa, " + sub.linkName + ".(" + subTarget.pkPlain[0] + ", s AS ps))"
		plnSQL := wrapPlain("SELECT " + z + "." + pk0 + ", " + z + ".a AS fa, " + subPlainExpr + " AS " + sub.linkName + " FROM " + g.tableName(l.target)[1] + " AS " + z + " WHERE " + wherePlain)
		return pair{idxSQL, plnSQL}, true
	}
}

// item returns an item of the SELECT list of a read of src: an operand,
// a link multi-field projection x.(...), a Struct projection t.rec.(a, b AS bb),
// a 2+-column scalar subquery, a guarded non_null(...), an ARRAY(SELECT ...),
// or a correlated count(*) subquery.
func (g *IndexGen) item(src source) pair {
	switch g.r.IntN(11) {
	case 0, 1:
		if p, ok := g.linkProjectionItem(src); ok {
			return p
		}
	case 2:
		// Struct multi-field projection with Nullable(Struct) short-circuit.
		g.mark("struct_proj")
		return cat(src.q, both(".rec.(a, b AS bb)"))
	case 3:
		// 2+-column scalar subquery (0..1 rows -> Nullable(Struct)).
		g.mark("multi_col_scalar_subquery")
		z := g.alias()
		other := g.r.IntN(len(g.tables))
		sub := source{q: both(z), table: other, crossTenant: src.crossTenant}
		subWhere := g.subWhere(sub, 0)
		if src.crossTenant {
			subWhere = cat(subWhere, pair{" AND " + z + ".tenant_id = " + src.q[0] + ".tenant_id", " AND " + z + ".tenant_id = " + src.q[1] + ".tenant_id"})
		}
		return cat(both("(SELECT "+z+".id, "+z+".a AS fa, "+z+".ns AS fns FROM "), g.tableName(other), both(" AS "+z+" WHERE "), subWhere, both(" ORDER BY "+z+".id LIMIT 1)"))
	case 4:
		// Guarded non_null(...) inside CASE short-circuit.
		g.mark("guarded_non_null")
		if g.r.IntN(2) == 0 {
			return cat(both("CASE WHEN "), src.q, both(".b IS NOT NULL THEN non_null("), src.q, both(".b) ELSE 0 END"))
		}
		g.mark("nominal_scalar")
		return cat(both("CASE WHEN "), src.q, both(".ns IS NOT NULL THEN non_null("), src.q, both(".ns) ELSE CAST('a' AS ig_str) END"))
	case 5:
		// Nominal Map(ig_str, ig_i64) projection or key lookup.
		g.mark("nominal_map")
		if g.r.IntN(2) == 0 {
			return cat(src.q, both(".nmap"))
		}
		return cat(src.q, both(".nmap[CAST('"+g.gen().of(jsonKeys)+"' AS ig_str)]"))
	case 6:
		if child, ok := g.child(src); ok {
			z := g.alias()
			sub := source{q: both(z), table: child.table, crossTenant: src.crossTenant}
			var conds []pair
			targetPK := g.tables[src.table].pkPlain
			for k, col := range child.cols {
				conds = append(conds, cat(both(z+"."+col+" = "), src.q, both("."+targetPK[k])))
			}
			if src.crossTenant {
				conds = append(conds, pair{z + ".tenant_id = " + src.q[0] + ".tenant_id", z + ".tenant_id = " + src.q[1] + ".tenant_id"})
			}
			cond := joined(" AND ", conds)
			if g.r.IntN(2) == 0 {
				return cat(both("ARRAY(SELECT "+z+".id FROM "), g.tableName(child.table), both(" AS "+z+" WHERE "), cond, both(" ORDER BY "+z+".id)"))
			}
			return cat(both("(SELECT count(*) FROM "), g.tableName(child.table), both(" AS "+z+" WHERE "), cond, both(" AND "), g.subWhere(sub, 0), both(")"))
		}
	}
	return g.operand(src).text
}

// Query returns a query of one table, with conditions, subqueries, and
// paths, and at times ORDER BY (covering ASC, DESC, NULLS FIRST, NULLS LAST)
// with or without LIMIT.
func (g *IndexGen) Query() Twin {
	return g.query(false)
}

// CrossTenantQuery returns a CROSS TENANT query of one TENANT KEY table,
// for a Query with no tenant on the request. It includes t.tenant_id in the
// SELECT list and in the ORDER BY tie-breaker so cross-tenant row ordering
// is deterministic when Ordered is true.
func (g *IndexGen) CrossTenantQuery() Twin {
	return g.query(true)
}

func (g *IndexGen) query(crossTenant bool) Twin {
	g.names = 0
	g.resetFeatures()
	i := g.r.IntN(len(g.tables))
	src := source{q: both("t"), table: i, crossTenant: crossTenant}
	items := []pair{both("t.id")}
	if crossTenant {
		items = []pair{both("t.tenant_id"), both("t.id")}
	}
	for range 1 + g.r.IntN(3) {
		items = append(items, g.item(src))
	}
	q := cat(both("SELECT "), joined(", ", items), both(" FROM "), g.tableName(i), both(" AS t"))
	// Occasionally emit a pure UNIQUE (u) equality predicate on t0 with no
	// ORDER BY so UNIQUE direct lookup is exercised consistently across seeds.
	if i == 0 && !crossTenant && g.r.IntN(6) == 0 {
		q = cat(q, both(" WHERE t.u = "+strconv.Itoa(g.r.IntN(40))))
		return Twin{Indexed: q[0], Plain: q[1], Ordered: false, Features: g.featureList()}
	}
	hasWhere := g.r.IntN(6) > 0
	if hasWhere {
		g.inOuterWhere = true
		q = cat(q, both(" WHERE "), g.where(src, 1))
		g.inOuterWhere = false
	}
	var params map[string]Param
	if g.r.IntN(3) == 0 {
		var terms pair
		terms, params = g.optionalTerms(src)
		for k := range 2 {
			switch {
			case terms[k] == "":
			case hasWhere:
				q[k] += " AND " + terms[k]
			default:
				q[k] += " WHERE " + terms[k]
			}
		}
	}
	ordered := false
	if g.r.IntN(5) < 3 {
		numKeys := 1
		if g.r.IntN(3) == 0 {
			numKeys = 2
		}
		var orderParts []pair
		for range numKeys {
			var key pair
			if g.r.IntN(4) < 3 {
				key = both("t." + g.gen().one("a", "b", "s", "u", "g", "id", "d", "f", "ts", "dt", "iv", "uu", "by", "ok", "u64", "ni", "ns"))
			} else {
				for {
					op := g.operand(src)
					if op.link != nil && len(op.link.cols) == 1 {
						op = keyStep(op)
					}
					if op.col.kind.isOrdered() {
						key = op.text
						break
					}
				}
			}
			dir := g.gen().one("", " ASC", " DESC")
			nulls := g.gen().one("", " NULLS FIRST", " NULLS LAST")
			orderParts = append(orderParts, cat(key, both(dir+nulls)))
		}
		if crossTenant {
			orderParts = append(orderParts, both("t.tenant_id ASC"))
		}
		orderParts = append(orderParts, both("t.id"+g.gen().one("", " ASC", " DESC")))
		q = cat(q, both(" ORDER BY "), joined(", ", orderParts))
		if g.r.IntN(2) == 0 {
			q = cat(q, both(" LIMIT "+strconv.Itoa(1+g.r.IntN(5))))
		}
		ordered = true
	}
	if crossTenant {
		q = cat(both("CROSS TENANT "), q)
	}
	return Twin{Indexed: q[0], Plain: q[1], Ordered: ordered, Features: g.featureList(), Params: params}
}

// optionalTerms returns 1 or 2 terms OPTIONAL (<condition>) of src for
// Indexed, each with its own parameters, which the request sends as values,
// as NULL, or not at all, and the parameters that it sends. Plain holds the
// condition of each term whose parameters the request sends, with their
// values in their places, and no other term. The terms of each form are
// joined by AND, and the form of Plain is empty when it has no term.
func (g *IndexGen) optionalTerms(src source) (pair, map[string]Param) {
	params := map[string]Param{}
	var idx, plain []string
	for k := range 1 + g.r.IntN(2) {
		op, ok := g.paramOperand(src)
		if !ok {
			continue
		}
		g.mark("optional")
		name := "o" + strconv.Itoa(k+1)
		value, literal := g.paramValue(op)
		omitted := g.r.IntN(3) == 0
		var cond pair
		switch g.r.IntN(3) {
		case 0:
			cond = pair{op.text[0] + " = $" + name, op.text[1] + " = " + literal}
		case 1:
			cond = pair{op.text[0] + " IS NOT DISTINCT FROM $" + name, op.text[1] + " IS NOT DISTINCT FROM " + literal}
		default:
			value, literal = g.arrayParamValue(op)
			cond = pair{"has($" + name + ", " + op.text[0] + ")", "has(" + literal + ", " + op.text[1] + ")"}
		}
		idx = append(idx, "OPTIONAL ("+cond[0]+")")
		if !omitted {
			params[name] = value
			plain = append(plain, "("+cond[1]+")")
		}
	}
	return pair{strings.Join(idx, " AND "), strings.Join(plain, " AND ")}, params
}

// paramOperand returns an operand of src of the type INT64 or STRING that a
// parameter can take: a column, or the key of a single-column link. It
// returns false when it finds none.
func (g *IndexGen) paramOperand(src source) (operand, bool) {
	for range 8 {
		op := g.operand(src)
		if op.link != nil {
			if len(op.link.cols) != 1 {
				continue
			}
			op = keyStep(op)
		}
		if op.col.kind == intKind || op.col.kind == stringKind {
			return op, true
		}
	}
	return operand{}, false
}

// paramValue returns a value of the type of op, or NULL, for a parameter,
// with its literal.
func (g *IndexGen) paramValue(op operand) (Param, string) {
	if g.r.IntN(4) == 0 {
		return Param{Kind: ParamNull}, "NULL"
	}
	c := g.constant(op)
	if op.col.kind == stringKind {
		return Param{Kind: ParamString, Strings: []string{strings.Trim(c, "'")}}, c
	}
	n, err := strconv.ParseInt(c, 10, 64)
	if err != nil {
		panic("querygen: an INT64 constant is not an integer: " + c)
	}
	return Param{Kind: ParamInt, Ints: []int64{n}}, c
}

// arrayParamValue returns an Array of 0 to 3 values of the type of op for a
// parameter, with its literal.
func (g *IndexGen) arrayParamValue(op operand) (Param, string) {
	p := Param{Kind: ParamInts}
	if op.col.kind == stringKind {
		p.Kind = ParamStrings
	}
	var lits []string
	for range g.r.IntN(4) {
		v, lit := g.paramValue(op)
		switch v.Kind {
		case ParamNull:
			continue
		case ParamInt, ParamInts:
			p.Ints = append(p.Ints, v.Ints...)
		case ParamString, ParamStrings:
			p.Strings = append(p.Strings, v.Strings...)
		}
		lits = append(lits, lit)
	}
	if len(lits) == 0 {
		return p, "CAST(ARRAY[] AS Array(" + columnType(icol{kind: op.col.kind}) + "))"
	}
	return p, "ARRAY[" + strings.Join(lits, ", ") + "]"
}

// PaginatedTwin is a paginated query pair with unpaginated reference forms
// whose explicit ORDER BY matches primary-key auto-completion.
type PaginatedTwin struct {
	// Indexed reads the tables with indexes; Plain reads the tables without them.
	Indexed, Plain string
	// RefIndexed and RefPlain are unpaginated queries with explicit PK tie-breaking.
	RefIndexed, RefPlain string
	// SameOrder is true when Indexed and Plain share the same completed ORDER BY.
	SameOrder bool
	// Features lists the structured AST features emitted in Indexed.
	Features []string
}

// PaginatedQuery returns a single-table SELECT with ORDER BY (and no LIMIT)
// covering ASC/DESC, NULLS FIRST/LAST, single and multi-column keys, composite
// PK ordering, 1-hop cross-link ORDER BY (indexed target columns and leading
// target PK columns across single and composite partial-NULL links), nullable
// and non-nullable columns, comparable built-in and nominal scalar types,
// STORED generated columns, and PK auto-completion.
func (g *IndexGen) PaginatedQuery() PaginatedTwin {
	g.names = 0
	g.resetFeatures()
	i := g.r.IntN(len(g.tables))
	tb := g.tables[i]
	src := source{q: both("t"), table: i}
	items := []pair{both("t.id")}
	for range 1 + g.r.IntN(3) {
		items = append(items, g.item(src))
	}
	base := cat(both("SELECT "), joined(", ", items), both(" FROM "), g.tableName(i), both(" AS t"))
	if g.r.IntN(6) > 0 {
		g.inOuterWhere = true
		base = cat(base, both(" WHERE "), g.where(src, 1))
		g.inOuterWhere = false
	}

	var orderParts []pair
	seenBare := map[string]bool{}
	lastDesc := false
	pickDirNulls := func() (bool, string) {
		desc := g.r.IntN(2) == 1
		dir := ""
		if desc {
			dir = " DESC"
		} else if g.r.IntN(2) == 0 {
			dir = " ASC"
		}
		nulls := ""
		switch g.r.IntN(3) {
		case 1:
			nulls = " NULLS FIRST"
		case 2:
			nulls = " NULLS LAST"
		}
		return desc, dir + nulls
	}

	switch mode := g.r.IntN(10); {
	case mode < 4 && len(tb.links) > 0:
		// 1-hop cross-link ORDER BY s.<link>.<indexed_col or leading_pk_col>.
		g.mark("cross_link_order_by")
		l := &tb.links[g.r.IntN(len(tb.links))]
		if len(l.cols) >= 2 {
			g.mark("composite_link")
		}
		targetTB := g.tables[l.target]
		op := g.linkStart(src, l)
		var col icol
		if g.r.IntN(3) == 0 {
			// Target leading PK column (e.g. id on t0/t1, k1 on t4).
			g.mark("cross_link_order_by_pk")
			col = icol{name: targetTB.pkPlain[0], kind: intKind}
		} else {
			// Indexed ordered scalar/nominal column on target.
			var idxCols []icol
			for _, c := range g.targetColumns(l.target) {
				if c.kind.isOrdered() && slices.Contains(targetTB.indexes, c.name) {
					idxCols = append(idxCols, c)
				}
			}
			col = pick(g.gen(), idxCols)
		}
		followed := g.follow(op, col)
		desc, suf := pickDirNulls()
		lastDesc = desc
		orderParts = append(orderParts, cat(followed.text, both(suf)))
	case mode == 4 && len(tb.pkPlain) >= 2:
		// Composite OrderByKey (leading prefix or full PK in one direction).
		desc, suf := pickDirNulls()
		lastDesc = desc
		nCols := 1
		if g.r.IntN(2) == 0 {
			nCols = len(tb.pkPlain)
		}
		for k := range nCols {
			col := tb.pkPlain[k]
			seenBare[col] = true
			orderParts = append(orderParts, both("t."+col+suf))
		}
	default:
		type orderCol struct {
			text pair
			name string
			bare bool
		}
		candidates := []orderCol{
			{both("t.id"), "id", true},
			{both("t.a"), "a", true},
			{both("t.b"), "b", true},
			{both("t.s"), "s", true},
			{both("t.u"), "u", true},
			{both("t.g"), "g", true},
			{both("t.d"), "d", true},
			{both("t.f"), "f", true},
			{both("t.ts"), "ts", true},
			{both("t.dt"), "dt", true},
			{both("t.iv"), "iv", true},
			{both("t.uu"), "uu", true},
			{both("t.by"), "by", true},
			{both("t.ok"), "ok", true},
			{both("t.u64"), "u64", true},
			{both("t.ni"), "ni", true},
			{both("t.ns"), "ns", true},
		}
		for _, lc := range tb.linkCols {
			candidates = append(candidates, orderCol{both("t." + lc.name), lc.name, true})
		}
		for _, l := range tb.links {
			// The key step of a default link gives NULL for a missing row,
			// where the column itself has its value.
			if len(l.cols) == 1 && l.enforced {
				candidates = append(candidates, orderCol{pair{"t." + l.linkName + ".id", "t." + l.cols[0]}, l.linkName + ".id", false})
			}
		}

		numKeys := 1
		if g.r.IntN(3) == 0 {
			numKeys = 2
		}
		seenKey := map[string]bool{}
		for range numKeys {
			c := pick(g.gen(), candidates)
			if seenKey[c.name] {
				continue
			}
			seenKey[c.name] = true
			if c.bare {
				seenBare[c.name] = true
			}
			desc, suf := pickDirNulls()
			lastDesc = desc
			orderParts = append(orderParts, cat(c.text, both(suf)))
		}
	}

	q := cat(base, both(" ORDER BY "), joined(", ", orderParts))

	// Build unpaginated reference queries with explicit PK completion matching
	// pagination's rule: missing PK columns appended in PK definition order
	// with lastDesc (ASC NULLS LAST when !lastDesc, DESC NULLS FIRST when lastDesc).
	pkDir := " ASC NULLS LAST"
	if lastDesc {
		pkDir = " DESC NULLS FIRST"
	}
	refIdx := q[0]
	for _, pkCol := range tb.pkIdx {
		if !seenBare[pkCol] {
			refIdx += ", t." + pkCol + pkDir
		}
	}
	refPlain := q[1]
	for _, pkCol := range tb.pkPlain {
		if !seenBare[pkCol] {
			refPlain += ", t." + pkCol + pkDir
		}
	}

	return PaginatedTwin{
		Indexed:    q[0],
		Plain:      q[1],
		RefIndexed: refIdx,
		RefPlain:   refPlain,
		SameOrder:  tb.keyLink == "" || seenBare["id"],
		Features:   g.featureList(),
	}
}

// CreateShared returns DDL statements creating a pair of SHARED tables
// (i_sh_plans / p_sh_plans and i_sh_items / p_sh_items) using nominal types
// and a SHARED->SHARED LINK, readable from tenanted queries and transactions.
func (g *IndexGen) CreateShared() []Twin {
	var out []Twin
	for _, nt := range indexNominalTypes {
		out = append(out, Twin{Indexed: "CREATE TYPE IF NOT EXISTS " + nt.name + " AS " + nt.base})
	}
	out = append(out,
		Twin{
			Indexed: "CREATE TABLE i_sh_plans (id ig_i64, tier Nullable(ig_str), code STRING, weight INT64, PRIMARY KEY (id), INDEX (tier), INDEX (code), INDEX (weight)) SHARED",
			Plain:   "CREATE TABLE p_sh_plans (id ig_i64, tier Nullable(ig_str), code STRING, weight INT64, PRIMARY KEY (id)) SHARED",
		},
		Twin{
			Indexed: "CREATE TABLE i_sh_items (id INT64, plan_id Nullable(ig_i64), tag Nullable(STRING), score INT64, PRIMARY KEY (id), LINK plan_lnk (plan_id) TO i_sh_plans, INDEX (tag), INDEX (score)) SHARED",
			Plain:   "CREATE TABLE p_sh_items (id INT64, plan_id Nullable(ig_i64), tag Nullable(STRING), score INT64, PRIMARY KEY (id)) SHARED",
		},
	)
	return out
}

// DropShared returns DROP TABLE IF EXISTS statements for the SHARED twin tables.
func (g *IndexGen) DropShared() []string {
	return []string{
		"DROP TABLE IF EXISTS i_sh_items",
		"DROP TABLE IF EXISTS p_sh_items",
		"DROP TABLE IF EXISTS i_sh_plans",
		"DROP TABLE IF EXISTS p_sh_plans",
	}
}

// InsertShared returns Shard 0 INSERT statements populating i_sh_plans/p_sh_plans
// and i_sh_items/p_sh_items with overlapping nominal keys and NULLs.
func (g *IndexGen) InsertShared(n int) []Twin {
	if n < 4 {
		n = 4
	}
	var planRows []string
	tiers := []string{"CAST('a' AS ig_str)", "CAST('b' AS ig_str)", "CAST('ab' AS ig_str)", "NULL"}
	for idx := range n {
		id := idx - 1
		tier := tiers[idx%len(tiers)]
		code := "'plan_" + strconv.Itoa(idx) + "'"
		weight := strconv.Itoa(idx % 3)
		planRows = append(planRows, "(CAST("+strconv.Itoa(id)+" AS ig_i64), "+tier+", "+code+", "+weight+")")
	}
	planStmt := " (id, tier, code, weight) VALUES " + strings.Join(planRows, ", ")

	var itemRows []string
	for idx := range n * 2 {
		id := idx + 1
		planID := "NULL"
		if idx%4 != 0 {
			pid := (idx % n) - 1
			planID = "CAST(" + strconv.Itoa(pid) + " AS ig_i64)"
		}
		tag := "NULL"
		if idx%3 != 0 {
			tag = g.gen().of(istrings)
		}
		score := strconv.Itoa(idx % 4)
		itemRows = append(itemRows, "("+strconv.Itoa(id)+", "+planID+", "+tag+", "+score+")")
	}
	itemStmt := " (id, plan_id, tag, score) VALUES " + strings.Join(itemRows, ", ")

	return []Twin{
		{Indexed: "INSERT INTO i_sh_plans" + planStmt, Plain: "INSERT INTO p_sh_plans" + planStmt},
		{Indexed: "INSERT INTO i_sh_items" + itemStmt, Plain: "INSERT INTO p_sh_items" + itemStmt},
	}
}

// TenantedSharedQuery returns a tenanted query twin exercising SHARED table
// subqueries from TENANT KEY tables (IN, EXISTS, 2-column scalar subquery,
// ARRAY) as well as direct tenanted queries over SHARED->SHARED LINKs.
func (g *IndexGen) TenantedSharedQuery() Twin {
	g.names = 0
	i := g.r.IntN(len(g.tables))
	tbl := g.tableName(i)
	tier := "CAST(" + g.gen().of([]string{"'a'", "'b'", "'ab'"}) + " AS ig_str)"
	switch g.r.IntN(5) {
	case 0:
		// Tenanted table filtered by SHARED table subquery on nominal type.
		q := cat(
			both("SELECT t.id, t.ni, t.ns FROM "), tbl,
			both(" AS t WHERE t.ni IN (SELECT sp.id FROM "), pair{"i_sh_plans", "p_sh_plans"},
			both(" AS sp WHERE sp.tier = "+tier+" OR sp.weight = 1) ORDER BY t.id"),
		)
		return Twin{Indexed: q[0], Plain: q[1], Ordered: true}
	case 1:
		// Tenanted table with correlated EXISTS against SHARED table + 2-col scalar subquery.
		q := cat(
			both("SELECT t.id, (SELECT sp.id, sp.code FROM "), pair{"i_sh_plans", "p_sh_plans"},
			both(" AS sp WHERE sp.id = t.ni ORDER BY sp.id LIMIT 1) AS plan_info FROM "), tbl,
			both(" AS t WHERE EXISTS (SELECT 1 FROM "), pair{"i_sh_plans", "p_sh_plans"},
			both(" AS sp2 WHERE sp2.id = t.ni AND sp2.weight >= 0) ORDER BY t.id"),
		)
		return Twin{Indexed: q[0], Plain: q[1], Ordered: true}
	case 2:
		// Tenanted table selecting ARRAY(...) from SHARED table + guarded non_null.
		q := cat(
			both("SELECT t.id, ARRAY(SELECT sp.id FROM "), pair{"i_sh_plans", "p_sh_plans"},
			both(" AS sp WHERE sp.weight = 1 ORDER BY sp.id) AS plan_ids, CASE WHEN t.ns IS NOT NULL THEN non_null(t.ns) ELSE CAST('a' AS ig_str) END AS ns_safe FROM "),
			tbl, both(" AS t ORDER BY t.id"),
		)
		return Twin{Indexed: q[0], Plain: q[1], Ordered: true}
	case 3:
		// Direct tenanted query over SHARED->SHARED LINK with x.(...) projection and cross-link WHERE.
		pred := pair{
			"(i.plan_lnk.tier = " + tier + " OR i.plan_lnk.tier IS NULL) AND NOT (i.score = 3)",
			"((SELECT z1.tier FROM p_sh_plans AS z1 WHERE z1.id = i.plan_id) = " + tier + " OR (SELECT z2.tier FROM p_sh_plans AS z2 WHERE z2.id = i.plan_id) IS NULL) AND NOT (i.score = 3)",
		}
		proj := pair{
			"i.plan_lnk.(id, tier AS tr, code AS cd)",
			"(SELECT z3.id, z3.tier AS tr, z3.code AS cd FROM p_sh_plans AS z3 WHERE z3.id = i.plan_id)",
		}
		q := cat(
			both("SELECT i.id, "), proj, both(" FROM "), pair{"i_sh_items", "p_sh_items"},
			both(" AS i WHERE "), pred, both(" ORDER BY i.id"),
		)
		return Twin{Indexed: q[0], Plain: q[1], Ordered: true}
	default:
		// Direct tenanted query over SHARED->SHARED LINK with NOT (cross-link pred) and guarded non_null.
		pred := pair{
			"NOT (i.plan_lnk.tier = " + tier + ") AND (i.tag IS NULL OR non_null(i.tag) != '')",
			"NOT ((SELECT z1.tier FROM p_sh_plans AS z1 WHERE z1.id = i.plan_id) = " + tier + ") AND (i.tag IS NULL OR non_null(i.tag) != '')",
		}
		q := cat(
			both("SELECT i.id, "),
			pair{"i.plan_lnk.(id)", "(SELECT STRUCT(z2.id AS id) FROM p_sh_plans AS z2 WHERE z2.id = i.plan_id)"},
			both(" FROM "), pair{"i_sh_items", "p_sh_items"},
			both(" AS i WHERE "), pred, both(" ORDER BY i.id"),
		)
		return Twin{Indexed: q[0], Plain: q[1], Ordered: true}
	}
}

// TenantedSharedPaginatedQuery returns a tenanted paginated query twin over
// either a TENANT KEY table filtered by a SHARED subquery or the SHARED
// i_sh_items table ordered by a 1-hop cross-link column.
func (g *IndexGen) TenantedSharedPaginatedQuery() PaginatedTwin {
	g.names = 0
	desc := g.r.IntN(2) == 1
	dir := " ASC"
	pkDir := " ASC NULLS LAST"
	if desc {
		dir = " DESC"
		pkDir = " DESC NULLS FIRST"
	}
	nulls := g.gen().one("", " NULLS FIRST", " NULLS LAST")
	if g.r.IntN(2) == 0 {
		i := g.r.IntN(3) // single-PK tables t0, t1, t2
		tbl := g.tableName(i)
		base := cat(
			both("SELECT t.id, t.ni, t.ns FROM "), tbl,
			both(" AS t WHERE t.ni IN (SELECT sp.id FROM "), pair{"i_sh_plans", "p_sh_plans"},
			both(" AS sp WHERE sp.weight >= 0) ORDER BY t.ns"+dir+nulls),
		)
		return PaginatedTwin{
			Indexed:    base[0],
			Plain:      base[1],
			RefIndexed: base[0] + ", t.id" + pkDir,
			RefPlain:   base[1] + ", t.id" + pkDir,
			SameOrder:  true,
		}
	}
	orderCol := g.gen().one("tier", "code", "id")
	orderExpr := pair{
		"i.plan_lnk." + orderCol,
		"(SELECT z1." + orderCol + " FROM p_sh_plans AS z1 WHERE z1.id = i.plan_id)",
	}
	base := cat(
		both("SELECT i.id, "),
		pair{"i.plan_lnk.(id, tier AS tr)", "(SELECT z2.id, z2.tier AS tr FROM p_sh_plans AS z2 WHERE z2.id = i.plan_id)"},
		both(" FROM "), pair{"i_sh_items", "p_sh_items"},
		both(" AS i ORDER BY "), orderExpr, both(dir+nulls),
	)
	return PaginatedTwin{
		Indexed:    base[0],
		Plain:      base[1],
		RefIndexed: base[0] + ", i.id" + pkDir,
		RefPlain:   base[1] + ", i.id" + pkDir,
		SameOrder:  true,
	}
}
