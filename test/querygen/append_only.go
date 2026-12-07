package querygen

import (
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"time"
)

// AppendOnlyGen makes two sets of Append-Only tables with the same columns
// and the same rows, and statements that read and append to both sets. The
// tables of the set with indexes declare INDEX (<column>) on some of their
// comparable columns that are not BOOL, and the tables of the other set
// declare none. An index skips row groups for '=' and IN, and changes
// neither the rows of a read nor its conflicts, so each statement must give
// the same rows and the same conflicts on both sets.
//
// One table of each set has a TENANT KEY, and one is shared. The rows fall
// on a few UTC days, and many rows of a day share their time index value.
// The tables have Nullable columns, a column with a DEFAULT, a STORED
// generated column, and a CHECK constraint. The rows go in by INSERT with
// VALUES, by INSERT ... SELECT, and by structured AppendBatch.
type AppendOnlyGen struct {
	r      *rand.Rand
	tables []*atable
}

// atable is a generated Append-Only table: its name in both sets, and the
// indexed columns of the set with indexes.
type atable struct {
	name    string
	tenant  bool
	indexes []string
}

// acol is a column of the generated Append-Only tables that a statement
// writes: its name, its type, and the constants of its values.
type acol struct {
	name, typ string
	null      bool
	// consts are the values of the rows, as constants.
	consts []string
	// extra are constants that no row has, which conditions also take.
	extra []string
}

// appendStrings and appendExtraStrings exercise short strings alongside strings
// at and past the 64-byte zone-map truncation boundary (63 B, 64 B, 65 B, and
// 96 B sharing a 64-byte prefix with differing suffixes), so columnar min/max
// truncation and Binary Fuse Filter skipping are both covered.
var (
	appendPrefix63 = strings.Repeat("p", 63)
	appendPrefix64 = strings.Repeat("p", 64)
	appendPrefix95 = appendPrefix64 + strings.Repeat("x", 31)
	appendStrings  = []string{
		"''", "'a'", "'b'", "'ab'", "'B'",
		"'" + appendPrefix63 + "'",
		"'" + appendPrefix64 + "'",
		"'" + appendPrefix64 + "a'",
		"'" + appendPrefix64 + "m'",
		"'" + appendPrefix95 + "1'",
		"'" + appendPrefix95 + "9'",
	}
	appendExtraStrings = []string{
		"'zz'",
		"'" + appendPrefix64 + "b'",
		"'" + appendPrefix64 + "z'",
		"'" + appendPrefix95 + "5'",
		"'" + strings.Repeat("q", 70) + "'",
	}
)

// The columns of the generated tables. at is the TIME INDEX. n has a
// DEFAULT, and g is a STORED column of k. Each table also has the tenant
// column tenant_id when it has a TENANT KEY.
var (
	atCol = acol{name: "at", typ: "TIMESTAMP"}
	acols = []acol{
		{name: "k", typ: "INT64", consts: []string{"-2", "-1", "0", "1", "2", "3", "4"}, extra: []string{"-5", "9"}},
		{name: "b", typ: "INT64", null: true, consts: intRange(0, 24), extra: []string{"-1", "30"}},
		{name: "s", typ: "STRING", null: true, consts: appendStrings, extra: appendExtraStrings},
		{name: "f", typ: "FLOAT64", consts: []string{"-1.5e0", "0e0", "2.5e-1", "2e0", "3.75e0"}, extra: []string{"-9e0", "1e1"}},
		{name: "e", typ: "TIMESTAMP", consts: []string{"TIMESTAMP '2025-12-31T23:00:00Z'", "TIMESTAMP '2026-01-01T00:00:00Z'", "TIMESTAMP '2026-06-15T12:30:00Z'"}, extra: []string{"TIMESTAMP '2020-01-01T00:00:00Z'"}},
		{name: "ok", typ: "BOOL", consts: []string{"TRUE", "FALSE"}},
		{name: "n", typ: "INT64", consts: []string{"1", "5", "7"}, extra: []string{"8"}},
	}
	// gCol is the STORED column k * 3 + 1.
	gCol = acol{name: "g", typ: "INT64", consts: []string{"-5", "-2", "1", "4", "7", "10", "13"}, extra: []string{"0"}}
)

// intRange returns the constants from lo to hi.
func intRange(lo, hi int) []string {
	var out []string
	for i := lo; i <= hi; i++ {
		out = append(out, strconv.Itoa(i))
	}
	return out
}

// indexable are the columns that an index of the generated tables can take:
// the comparable scalar columns that are not BOOL and not the TIME INDEX.
var indexable = []string{"b", "e", "f", "g", "k", "n", "s"}

// AppendDay is the first UTC day of the rows of the generated tables. The
// rows fall on it and on the AppendDays-1 days after it.
var AppendDay = time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)

// AppendDays is the number of the UTC days of the rows.
const AppendDays = 4

// atOffsets are the offsets in a day of the time index values of the rows.
// Some repeat, so that many rows share a value.
var atOffsets = []time.Duration{0, time.Second, time.Hour, time.Hour, 6 * time.Hour, 12 * time.Hour, 12 * time.Hour, 24*time.Hour - time.Second}

// AppendTenants are the tenants of the rows of the tables with a TENANT KEY.
var AppendTenants = []string{"t1", "t2", "t3"}

// NewAppendOnlyGen returns an AppendOnlyGen that takes its choices from r.
// Its tables are facts, with a TENANT KEY, and events, which is shared.
func NewAppendOnlyGen(r *rand.Rand) *AppendOnlyGen {
	g := &AppendOnlyGen{r: r, tables: []*atable{{name: "facts", tenant: true}, {name: "events"}}}
	for _, tb := range g.tables {
		cols := slices.Clone(indexable)
		r.Shuffle(len(cols), func(i, j int) { cols[i], cols[j] = cols[j], cols[i] })
		tb.indexes = cols[:2+r.IntN(len(cols)-1)]
		if !slices.Contains(tb.indexes, "s") {
			tb.indexes = append(tb.indexes, "s")
		}
		slices.Sort(tb.indexes)
	}
	return g
}

// names returns the names of the table tb in the two sets.
func (tb *atable) names() pair { return pair{"ai_" + tb.name, "ap_" + tb.name} }

// Create returns the statements that create the tables of both sets.
func (g *AppendOnlyGen) Create() []Twin {
	var out []Twin
	for _, tb := range g.tables {
		var defs []pair
		if tb.tenant {
			defs = append(defs, both("tenant_id STRING"), both("TENANT KEY (tenant_id)"))
		}
		defs = append(defs, both("at TIMESTAMP"), both("TIME INDEX (at)"))
		for _, c := range acols {
			def := c.name + " " + c.typ
			if c.null {
				def = c.name + " Nullable(" + c.typ + ")"
			}
			if c.name == "n" {
				def += " DEFAULT 7"
			}
			defs = append(defs, both(def))
		}
		defs = append(defs, both("g INT64 AS (k * 3 + 1) STORED"), both("CHECK (k >= -2 AND k <= 4)"))
		for _, k := range tb.indexes {
			defs = append(defs, pair{"INDEX (" + k + ")", ""})
		}
		names := tb.names()
		create := cat(both("CREATE APPEND ONLY TABLE "), names, both(" ("), joinSkipEmpty(defs), both(")"))
		out = append(out, Twin{Indexed: create[0], Plain: create[1]})
	}
	return out
}

// AppendWrite is one transaction that appends the same rows to both sets:
// its statements and its structured AppendBatches.
type AppendWrite struct {
	// Tenant is the tenant of the transaction, or "" for the shared table.
	Tenant string
	// Statements are the INSERT statements, each with a form for each set.
	Statements []Twin
	// Appends are the structured AppendBatches.
	Appends []AppendTwin
}

// AppendTwin is a structured AppendBatch with a table of each set.
type AppendTwin struct {
	Indexed, Plain string
	Columns        []string
	// Rows hold the values in the order of Columns: an int64, a float64, a
	// string, a bool, a time.Time, or nil for NULL.
	Rows [][]any
}

// Write returns a transaction that appends to one table of each set. It
// appends 1 to 12 rows with each of 1 to 3 parts: an INSERT with VALUES, an
// INSERT ... SELECT that copies some rows of the first days of the table to
// the next day, or a structured AppendBatch.
func (g *AppendOnlyGen) Write() AppendWrite {
	tb := pick(g.gen(), g.tables)
	var w AppendWrite
	if tb.tenant {
		w.Tenant = pick(g.gen(), AppendTenants)
	}
	for range 1 + g.r.IntN(3) {
		switch g.r.IntN(5) {
		case 0, 1:
			w.Statements = append(w.Statements, g.insertValues(tb))
		case 2:
			w.Statements = append(w.Statements, g.insertSelect(tb))
		default:
			w.Appends = append(w.Appends, g.appendBatch(tb))
		}
	}
	return w
}

// writtenColumns returns the columns that a write names: at, each column
// that has no DEFAULT and is not Nullable, and the others at times. A
// column that a write does not name takes its DEFAULT or NULL.
func (g *AppendOnlyGen) writtenColumns() []acol {
	cols := []acol{atCol}
	for _, c := range acols {
		if !c.null && c.name != "n" || g.r.IntN(3) > 0 {
			cols = append(cols, c)
		}
	}
	return cols
}

// atValue returns a time index value of a row.
func (g *AppendOnlyGen) atValue() time.Time {
	return AppendDay.Add(time.Duration(g.r.IntN(AppendDays))*24*time.Hour + pick(g.gen(), atOffsets))
}

// timeConst returns the constant of the TIMESTAMP t.
func timeConst(t time.Time) string {
	return "TIMESTAMP '" + t.UTC().Format(time.RFC3339Nano) + "'"
}

// rowConst returns the constant of a value of the column c of a row.
func (g *AppendOnlyGen) rowConst(c acol) string {
	if c.name == "at" {
		return timeConst(g.atValue())
	}
	if c.null && g.r.IntN(4) == 0 {
		return "NULL"
	}
	return g.gen().of(c.consts)
}

// insertValues returns an INSERT of 1 to 12 rows with VALUES.
func (g *AppendOnlyGen) insertValues(tb *atable) Twin {
	cols := g.writtenColumns()
	var rows []string
	for range 1 + g.r.IntN(12) {
		vs := make([]string, len(cols))
		for i, c := range cols {
			vs[i] = g.rowConst(c)
		}
		rows = append(rows, "("+strings.Join(vs, ", ")+")")
	}
	stmt := " (" + strings.Join(colNames(cols), ", ") + ") VALUES " + strings.Join(rows, ", ")
	names := tb.names()
	return Twin{Indexed: "INSERT INTO " + names[0] + stmt, Plain: "INSERT INTO " + names[1] + stmt}
}

// insertSelect returns an INSERT ... SELECT that copies the rows of the
// first days of the table whose k has one value, one day later. The copies
// stay in the days of the rows.
func (g *AppendOnlyGen) insertSelect(tb *atable) Twin {
	cols := g.writtenColumns()
	names := colNames(cols)
	exprs := slices.Clone(names)
	exprs[0] = "at + INTERVAL '1 day'"
	k := g.gen().of(acols[0].consts)
	cond := " WHERE k = " + k + " AND at < " + timeConst(AppendDay.Add((AppendDays-2)*24*time.Hour))
	if g.r.IntN(2) == 0 {
		cond += " AND " + pick(g.gen(), []string{"b IS NOT NULL", "s IS NULL", "ok", "f > 0e0"})
	}
	form := func(name string) string {
		return "INSERT INTO " + name + " (" + strings.Join(names, ", ") + ") SELECT " + strings.Join(exprs, ", ") + " FROM " + name + cond
	}
	n := tb.names()
	return Twin{Indexed: form(n[0]), Plain: form(n[1])}
}

// appendBatch returns a structured AppendBatch of 1 to 12 rows.
func (g *AppendOnlyGen) appendBatch(tb *atable) AppendTwin {
	cols := g.writtenColumns()
	n := tb.names()
	a := AppendTwin{Indexed: n[0], Plain: n[1], Columns: colNames(cols)}
	for range 1 + g.r.IntN(12) {
		row := make([]any, len(cols))
		for i, c := range cols {
			row[i] = g.rowValue(c)
		}
		a.Rows = append(a.Rows, row)
	}
	return a
}

// rowValue returns a value of the column c of a row, as AppendTwin holds it.
func (g *AppendOnlyGen) rowValue(c acol) any {
	if c.name == "at" {
		return g.atValue()
	}
	s := g.rowConst(c)
	switch {
	case s == "NULL":
		return nil
	case c.typ == "INT64":
		v, _ := strconv.ParseInt(s, 10, 64)
		return v
	case c.typ == "FLOAT64":
		v, _ := strconv.ParseFloat(s, 64)
		return v
	case c.typ == "STRING":
		return strings.Trim(s, "'")
	case c.typ == "BOOL":
		return s == "TRUE"
	default:
		v, _ := time.Parse(time.RFC3339, strings.TrimSuffix(strings.TrimPrefix(s, "TIMESTAMP '"), "'"))
		return v
	}
}

// colNames returns the names of cols.
func colNames(cols []acol) []string {
	out := make([]string, len(cols))
	for i, c := range cols {
		out[i] = c.name
	}
	return out
}

// AppendQueryKind is the shape of a generated query.
type AppendQueryKind int

const (
	// AppendRows reads rows with no order.
	AppendRows AppendQueryKind = iota
	// AppendTimeOrdered reads rows by ORDER BY at, at times with LIMIT. The
	// first column is at. The order of the rows with one value of at is
	// not given.
	AppendTimeOrdered
	// AppendGroups reads groups of GROUP BY, with no order.
	AppendGroups
)

// AppendQuery is a query with a form for each set.
type AppendQuery struct {
	// Tenant is the tenant of the query, or "" for every tenant.
	Tenant         string
	Indexed, Plain string
	Kind           AppendQueryKind
	// Limit is the LIMIT of a query of AppendTimeOrdered, or 0.
	Limit int
	// Filters are the indexed columns that a conjunct of WHERE compares
	// with '=' or IN, in byte order. EXPLAIN of Indexed shows each of them
	// in filter_indexes.
	Filters []string
	// Indexes are the indexed columns of the table of Indexed, in byte
	// order. filter_indexes of EXPLAIN holds no other column.
	Indexes []string
	// Narrows is true when a conjunct of WHERE bounds at with a comparison,
	// BETWEEN, '=', or IN, so that EXPLAIN shows at in range_columns.
	Narrows bool
	// tenanted is true when the table has a TENANT KEY.
	tenanted bool
}

// readColumns are the columns that a query of rows reads, at first.
const readColumns = "at, k, b, s, f, e, ok, n, g"

// Query returns a query of one table of each set.
func (g *AppendOnlyGen) Query() AppendQuery {
	tb := pick(g.gen(), g.tables)
	q := AppendQuery{Indexes: tb.indexes, tenanted: tb.tenant}
	if tb.tenant && g.r.IntN(4) > 0 {
		q.Tenant = pick(g.gen(), AppendTenants)
	}
	where, filters, narrows := g.where(tb)
	q.Filters, q.Narrows = filters, narrows
	n := tb.names()
	cols := readColumns
	if tb.tenant {
		cols += ", tenant_id"
	}
	var form func(name string) string
	switch g.r.IntN(3) {
	case 0:
		q.Kind = AppendRows
		form = func(name string) string { return "SELECT " + cols + " FROM " + name + where }
	case 1:
		q.Kind = AppendTimeOrdered
		order := " ORDER BY at" + g.one("", " ASC", " DESC")
		if g.r.IntN(3) > 0 {
			q.Limit = 1 + g.r.IntN(12)
			order += " LIMIT " + strconv.Itoa(q.Limit)
		}
		form = func(name string) string { return "SELECT " + cols + " FROM " + name + where + order }
	default:
		q.Kind = AppendGroups
		bucket := g.of(timeBuckets)
		keys := []string{bucket}
		if g.r.IntN(3) == 0 {
			keys = append(keys, g.one("k", "s", "ok"))
		}
		aggs := []string{"count(*) AS c", "sum(k) AS sk", "min(s) AS ms", "max(f) AS mf", "min(e) AS me", "count(b) AS cb",
			"percentile(" + g.one("f", "g", "b") + ", " + g.one("0", "0.25", "0.5", "0.9", "1") + ") AS p"}
		g.r.Shuffle(len(aggs), func(i, j int) { aggs[i], aggs[j] = aggs[j], aggs[i] })
		aggs = aggs[:1+g.r.IntN(len(aggs))]
		form = func(name string) string {
			return "SELECT " + strings.Join(keys, ", ") + ", " + strings.Join(aggs, ", ") + " FROM " + name + where + " GROUP BY " + strings.Join(keys, ", ")
		}
	}
	q.Indexed, q.Plain = form(n[0]), form(n[1])
	return q
}

// timeBuckets are the time series expressions by which a query groups.
var timeBuckets = []string{
	"date_trunc('day', at)",
	"date_trunc('hour', at)",
	"date_trunc('day', at, 'Asia/Tokyo')",
	"date_trunc('month', at, 'America/New_York')",
	"time_bucket(INTERVAL '6 hours', at)",
	"time_bucket(INTERVAL '90 minutes', at)",
	"date_part('hour', at)",
	"date_part('dow', at, 'Asia/Tokyo')",
	"date_part('day', e)",
}

// where returns WHERE with 0 to 3 conjuncts for a read of tb, the indexed
// columns that a conjunct compares with '=' or IN, in byte order, and
// whether a conjunct bounds at.
func (g *AppendOnlyGen) where(tb *atable) (string, []string, bool) {
	n := g.r.IntN(4)
	if n == 0 {
		return "", nil, false
	}
	var conj, filters []string
	narrows := false
	for range n {
		switch g.r.IntN(6) {
		case 0:
			conj = append(conj, g.atBound())
			narrows = true
		case 1, 2:
			c := g.anyCol()
			if c.typ == "BOOL" {
				conj = append(conj, g.atom(c))
				continue
			}
			conj = append(conj, g.equality(c))
			if slices.Contains(tb.indexes, c.name) {
				filters = append(filters, c.name)
			}
		case 3:
			conj = append(conj, "("+g.atom(g.anyCol())+" OR "+g.atom(g.anyCol())+")")
		case 4:
			conj = append(conj, "NOT ("+g.atom(g.anyCol())+")")
		default:
			conj = append(conj, g.atom(g.anyCol()))
		}
	}
	slices.Sort(filters)
	return " WHERE " + strings.Join(conj, " AND "), slices.Compact(filters), narrows
}

// anyCol returns a column of the tables that a condition reads, at among
// them.
func (g *AppendOnlyGen) anyCol() acol {
	if g.r.IntN(5) == 0 {
		return atCol
	}
	if g.r.IntN(8) == 0 {
		return gCol
	}
	return pick(g.gen(), acols)
}

// constOf returns a constant that a condition compares the column c with.
func (g *AppendOnlyGen) constOf(c acol) string {
	if c.name == "at" {
		return timeConst(g.atConst())
	}
	if len(c.extra) > 0 && g.r.IntN(6) == 0 {
		return g.gen().of(c.extra)
	}
	return g.gen().of(c.consts)
}

// atConst returns a time that a condition compares at with: the time
// index value of rows at most times, and before or after the days of the
// rows at times.
func (g *AppendOnlyGen) atConst() time.Time {
	switch g.r.IntN(8) {
	case 0:
		return AppendDay.Add(-time.Hour)
	case 1:
		return AppendDay.Add(AppendDays * 24 * time.Hour)
	case 2:
		return AppendDay.Add(time.Duration(g.r.IntN(AppendDays*24)) * time.Hour).Add(30 * time.Minute)
	default:
		return g.atValue()
	}
}

// equality returns '=' or IN of the column c with constants.
func (g *AppendOnlyGen) equality(c acol) string {
	if g.r.IntN(2) == 0 {
		return c.name + " = " + g.constOf(c)
	}
	vs := make([]string, 1+g.r.IntN(4))
	for i := range vs {
		vs[i] = g.constOf(c)
	}
	return c.name + " IN (" + strings.Join(vs, ", ") + ")"
}

// atBound returns a condition that bounds at.
func (g *AppendOnlyGen) atBound() string {
	switch g.r.IntN(5) {
	case 0:
		return "at BETWEEN " + g.constOf(atCol) + " AND " + g.constOf(atCol)
	case 1:
		return g.equality(atCol)
	default:
		return "at " + g.one("<", "<=", ">", ">=") + " " + g.constOf(atCol)
	}
}

// atom returns a condition on the column c.
func (g *AppendOnlyGen) atom(c acol) string {
	if c.typ == "BOOL" {
		return g.one("ok", "NOT ok", "ok = TRUE", "ok <> FALSE")
	}
	if c.null && g.r.IntN(5) == 0 {
		return c.name + g.one(" IS NULL", " IS NOT NULL")
	}
	switch g.r.IntN(4) {
	case 0:
		return g.equality(c)
	case 1:
		return c.name + " BETWEEN " + g.constOf(c) + " AND " + g.constOf(c)
	default:
		return c.name + " " + g.one("<", "<=", ">", ">=", "<>") + " " + g.constOf(c)
	}
}

// AppendConflict is a read in a transaction and an append of another
// transaction to the same table, with a form for each set. An index does
// not change the conflict of the read, so both forms conflict or neither
// does.
type AppendConflict struct {
	// Tenant is the tenant of both transactions, or "" for the shared table.
	Tenant string
	// Read is the read of the transaction.
	Read Twin
	// Own is an append of the transaction, after its read, at a time that no
	// read takes.
	Own Twin
	// Append is the append of the other transaction, which commits before the
	// first.
	Append Twin
	// Known is true when the read bounds at with conjuncts alone, and then
	// Conflicts is whether the time of Append is in the bounds.
	Known, Conflicts bool
}

// Conflict returns a read and an append for a check of the conflicts. The
// read has a WHERE of random conditions at times, and conjuncts of bounds of
// at, with at times a condition on another column, at other times.
func (g *AppendOnlyGen) Conflict() AppendConflict {
	tb := pick(g.gen(), g.tables)
	var c AppendConflict
	if tb.tenant {
		c.Tenant = pick(g.gen(), AppendTenants)
	}
	n := tb.names()
	var where string
	at := g.atValue()
	if g.r.IntN(3) == 0 {
		where, _, _ = g.where(tb)
	} else {
		c.Known, c.Conflicts = true, true
		var conj []string
		for range g.r.IntN(3) {
			bound := g.atConst()
			op := g.one("<", "<=", ">", ">=", "=")
			conj = append(conj, "at "+op+" "+timeConst(bound))
			if !holds(at, op, bound) {
				c.Conflicts = false
			}
		}
		if g.r.IntN(2) == 0 {
			conj = append(conj, g.atom(pick(g.gen(), acols)))
		}
		g.r.Shuffle(len(conj), func(i, j int) { conj[i], conj[j] = conj[j], conj[i] })
		if len(conj) > 0 {
			where = " WHERE " + strings.Join(conj, " AND ")
		}
	}
	read := func(name string) string { return "SELECT count(*) AS c FROM " + name + where }
	c.Read = Twin{Indexed: read(n[0]), Plain: read(n[1])}
	insert := func(name string, at time.Time) string {
		return "INSERT INTO " + name + " (at, k, f, e, ok) VALUES (" + timeConst(at) + ", " + g.gen().of(acols[0].consts) + ", 0e0, " + acols[4].consts[0] + ", TRUE)"
	}
	own := AppendDay.Add(-30 * 24 * time.Hour)
	c.Own = Twin{Indexed: insert(n[0], own), Plain: insert(n[1], own)}
	c.Append = Twin{Indexed: insert(n[0], at), Plain: insert(n[1], at)}
	return c
}

// holds reports whether at op bound holds.
func holds(at time.Time, op string, bound time.Time) bool {
	c := at.Compare(bound)
	switch op {
	case "<":
		return c < 0
	case "<=":
		return c <= 0
	case ">":
		return c > 0
	case ">=":
		return c >= 0
	default:
		return c == 0
	}
}

// PaginatedAppendQuery returns a query of one table of each set with
// ORDER BY at and no LIMIT, for a walk over its pages. A query of the table
// with a TENANT KEY has a tenant.
func (g *AppendOnlyGen) PaginatedAppendQuery() AppendQuery {
	for {
		q := g.Query()
		if q.Kind == AppendTimeOrdered && q.Limit == 0 && (q.Tenant != "" || !q.tenanted) {
			return q
		}
	}
}

// one returns one of the strings ss.
func (g *AppendOnlyGen) one(ss ...string) string { return ss[g.r.IntN(len(ss))] }

// of returns one of the strings ss.
func (g *AppendOnlyGen) of(ss []string) string { return ss[g.r.IntN(len(ss))] }

// gen returns a Gen that shares the source of random numbers of g.
func (g *AppendOnlyGen) gen() *Gen { return &Gen{r: g.r} }
