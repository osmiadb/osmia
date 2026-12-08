package harness

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// The load of a run on a server changes the definitions of six tables of
// its own with ALTER TABLE, while the other workers read and write them:
//
//   - altA is a standard table, which the setup creates as altNames[0]
//     with an index, a CHECK constraint, and a unique constraint. The
//     workers insert rows, update and delete them, read them, and update a
//     column that ALTER TABLE added, at any time. ALTER TABLE adds columns
//     to it with a constant DEFAULT or none, renames a column and the
//     table, drops the index, the constraints, and the columns.
//   - altTypes is a standard table with a DECIMAL, a Struct, a generated
//     column, a column with a DEFAULT, and a CHECK constraint. The workers
//     insert rows that leave out the generated column and the columns with
//     a DEFAULT, with a Struct of a shape that the changes give it at some
//     time, update rows, which computes the generated column, read the
//     Struct of a row and update the row, and read the table, at any time.
//     ALTER TABLE adds a TIMESTAMP column with the DEFAULT NOW() and drops
//     the DEFAULT in the same batch, so that no insert of a worker takes a
//     time that the checks do not know, adds a column with a DEFAULT, drops
//     the TIMESTAMP column, widens the DECIMAL and a column to Nullable,
//     adds, renames, and drops fields of the Struct, turns the generated
//     column into a column, which the inserts after it leave out, sets and
//     drops the DEFAULT, drops the CHECK constraint and the columns. A
//     write across a change of a part that it used conflicts: a batch runs
//     again on the new definition, and an interactive transaction fails
//     with TX_CONFLICT. An insert of a Struct of another shape than the
//     definition gives it fails with TYPE_MISMATCH.
//   - altChild has two links to altParent. The workers update the first
//     link of a hot row, and insert rows with the first link, each to a
//     row of altParent that no request deletes. ALTER TABLE turns the first
//     link into a column of the type of the key of altParent, and drops
//     the other, so that the definition of altParent no longer lists them,
//     and a delete of a row of altParent that they named succeeds.
//   - altGen is a standard table with a Struct that a generated column
//     reads a field of, and a TIMESTAMP in the time zone Asia/Tokyo. The
//     workers update rows, which computes the generated column, write the
//     TIMESTAMP with a string without an offset, which the zone of the
//     column reads, and insert rows with a Struct of a shape that the
//     changes give it at some time. ALTER TABLE adds a field to the Struct,
//     which changes the type of a column that the generated column reads,
//     and moves the TIMESTAMP to the time zone America/New_York.
//   - altAppend is an Append-Only table. The workers append rows to it,
//     with INSERT and with AppendBatch, and read it. ALTER TABLE adds
//     columns, sets and drops its TTL, drops its index and the columns.
//
// One worker of the load, the worker of the changes, sends the changes in
// an order that the seed decides little: each change follows the changes
// that it needs, one ExecuteTx with a marker for each. It never cuts its
// connection, nor gives up on a request, and sends no idempotency key but
// that of the marker of a DDL. Its other requests carry the catalog version
// of its last change, so that each runs on the definitions that the changes
// before it give. Between the changes of altA, it sends four
// interactive transactions that run across a DROP COLUMN, which the worker
// sends after their first statements and before the others
// (straddleKinds): one that only reads, one that writes another column of
// the row, one that writes the dropped column, and one that reads the
// dropped column and writes another. A fifth runs across the DROP INDEX of
// altA: it reads its row by its key, and writes another column of the row.
// A batch with two ALTER TABLE statements, the second of which names a
// column that the table does not have, fails, and changes nothing.
//
// Across each change of a part of a column of altTypes, two more
// interactive transactions run (partStraddle): one whose statements use the
// part, and write, which fails with TX_CONFLICT, and one whose statements
// use no part that the change changes, and write, which commits. The
// second runs inside the first: the worker sends the statements of the
// first, the statements of the second, the change, and the ends of the
// second and of the first. Across the drop of a column whose DEFAULT
// alone an insert used, such an insert commits.
//
// The writes of the other workers on altA name the columns k, w, and n,
// which no change renames or drops, or a column that a change added, and
// the reads of a transaction that writes name their columns. A transaction
// whose snapshot is before a change then commits as a run in the commit
// order does, with the names of the snapshot (alterexec.go).
//
// A write of a worker to a column, or to a name of a table, that a change
// renamed or dropped before it fails with OBJECT_NOT_FOUND. The workers
// pick a name of altNames, so about half of their requests on altA fail.

// The tables of the changes of the definitions. altNames are the names of
// altA, which RENAME TO gives it in turn.
const (
	altTypes        = "alty"
	altAppend       = "alto"
	altParent       = "altp"
	altChild        = "altr"
	altGen          = "altq"
	altTenantA      = tenantTablePrefix + "_alta"
	altTenantAppend = tenantTablePrefix + "_alto"
	altTenantTypes  = "d_alty"
	altTenantBitmap = tenantTablePrefix + "_altb"
	// altOwnTenant is a dedicated tenant for alterPlan's tenanted straddles
	// and paginated walks so concurrent PURGE TENANT ops on p.tenants never
	// race with planned straddle assertions.
	altOwnTenant = "alt-tenant-0"
)

var altNames = [2]string{"alta", "altb"}

// The statements that create the tables of the changes.
const (
	createAltA       = "CREATE TABLE alta (k INT64, w STRING, n INT64, u Nullable(STRING), PRIMARY KEY (k), INDEX (n), CONSTRAINT alta_ck CHECK (n > -1000000000), CONSTRAINT alta_u UNIQUE (u))"
	createAltB       = "CREATE TABLE " + altTypes + " (k INT64, w STRING, p DECIMAL(10, 2), s Struct(a INT64, b Nullable(STRING)), g Nullable(INT64) AS (k * 10) STORED, v Nullable(STRING) DEFAULT 'x', u Nullable(STRING), PRIMARY KEY (k), CONSTRAINT alty_ck CHECK (k >= 0))"
	createAltC       = "CREATE APPEND ONLY TABLE " + altAppend + " (at TIMESTAMP, w STRING, n INT64, TIME INDEX (at), INDEX (n))"
	createAltP       = "CREATE TABLE " + altParent + " (k INT64, w STRING, PRIMARY KEY (k))"
	createAltR       = "CREATE TABLE " + altChild + " (k INT64, p Nullable(INT64), q Nullable(INT64), PRIMARY KEY (k), LINK pl (p) TO " + altParent + ", LINK ql (q) TO " + altParent + ")"
	createAltQ       = "CREATE TABLE " + altGen + " (k INT64, s Struct(a INT64, b Nullable(STRING)), j Nullable(STRING) AS (s.b) STORED, t Nullable(TIMESTAMP('Asia/Tokyo')), u Nullable(STRING), PRIMARY KEY (k))"
	createAltTenantA      = "CREATE TABLE " + altTenantA + " (g STRING, k INT64, w STRING, n INT64, u Nullable(STRING), TENANT KEY (g), PRIMARY KEY (k), INDEX (n), CONSTRAINT tn_alta_ck CHECK (n > -1000000000), CONSTRAINT tn_alta_u UNIQUE (u))"
	createAltTenantC      = "CREATE APPEND ONLY TABLE " + altTenantAppend + " (g STRING, at TIMESTAMP, w STRING, n INT64, TENANT KEY (g), TIME INDEX (at), INDEX (n))"
	createAltTenantTypes  = "CREATE TABLE " + altTenantTypes + " (g STRING, k INT64, w STRING, p DECIMAL(10, 2), s Struct(a INT64, b Nullable(STRING)), gen Nullable(INT64) AS (k * 10) STORED, v Nullable(STRING) DEFAULT 'x', u Nullable(STRING), TENANT KEY (g), PRIMARY KEY (k), CONSTRAINT d_alty_ck CHECK (k >= 0))"
	createAltTenantBitmap = "CREATE TABLE " + altTenantBitmap + " (g STRING, k INT64, w STRING, u Nullable(STRING), b1 INT64, b2 STRING, b3 INT64, b4 STRING, TENANT KEY (g), PRIMARY KEY (k), INDEX (b1), INDEX (b2), INDEX (b3), INDEX (b4))"
)

// altLocalTime is a time without an offset, which a write of the TIMESTAMP
// t of altGen gives as a string: the time zone of the column at the write
// decides the instant. Its day has no change of the clock in either zone.
const altLocalTime = "'2026-01-15T09:00:00'"

// The columns of altA that a change adds and renames: altAdded, which
// RENAME COLUMN renames to altRenamed, and altDefault, which has a DEFAULT
// and does not allow NULL. altStraddled are the columns that the four
// transactions across a DROP COLUMN read and write.
const (
	altAdded   = "ada"
	altRenamed = "adb"
	altDefault = "ae"
)

var altStraddled = [4]string{"dk0", "dk1", "dk2", "dk3"}

// The kinds of the interactive transactions that run across a DROP COLUMN,
// across a DROP INDEX, and across a change of a part of the definition of a
// column, as Request.Straddle names them.
const (
	StraddleReadOnly         = "read_only"
	StraddleDisjointWrite    = "disjoint_write"
	StraddleWriteDropped     = "write_dropped"
	StraddleReadDroppedWrite = "read_dropped_write"
	// StraddleIndexDisjointWrite reads its row by its key (or scans only
	// unaffected indexes), and writes another column of the row, across the
	// drop of a disjoint index of the table.
	StraddleIndexDisjointWrite = "index_disjoint_write"
	// StraddleIndexScannedWrite scans a bitmap index and writes a column of
	// the table across DROP INDEX of the scanned index, expecting TX_CONFLICT.
	StraddleIndexScannedWrite = "index_scanned_write"
	// StraddleUsedPartWrite uses a part of the definition of a column that
	// the change changes, and writes: the DEFAULT of a column that an
	// INSERT leaves out, the expression of a generated column of a row that
	// it writes, or the type of a column that it reads or writes.
	StraddleUsedPartWrite = "used_part_write"
	// StraddleUnusedPartWrite uses no part that the change changes, and
	// writes. An insert that used the DEFAULT alone of a column that the
	// change drops is one too.
	StraddleUnusedPartWrite = "unused_part_write"
)

// straddleKinds are the kinds of the transactions across a DROP COLUMN, in
// the order of altStraddled.
var straddleKinds = [4]string{StraddleReadOnly, StraddleDisjointWrite, StraddleWriteDropped, StraddleReadDroppedWrite}

// altHot is the number of the hot keys of altA, at which the setup inserts
// a row, and altOwnKeys the first key of the rows that only the worker of
// the changes writes. altPartsHot is the number of the hot keys of
// altTypes and of altChild, the keys of their rows from the setup that the
// workers write. altUsedKey and altUnusedKey are the keys of the rows of
// altTypes and of altChild that the setup inserts for the Transactions
// across the changes of the parts that use a part and that do not, and the
// inserts of those Transactions into altTypes take the keys from
// altTypesInserts on.
const (
	altHot          = 4
	altPartsHot     = 2
	altOwnKeys      = 3 << 20
	altUsedKey      = altOwnKeys
	altUnusedKey    = altOwnKeys + 1
	altTypesInserts = altOwnKeys + 2
)

// altOpOneIn says how often a worker sends a request on the tables of the
// changes: one in altOpOneIn of the requests of the load, after them.
const altOpOneIn = 4

// altDays are the starts of the UTC days of the rows of altAppend: in the year
// 2100, so that no TTL that the changes set passes in a run.
var altDays = []time.Time{
	time.Date(2100, time.February, 1, 0, 0, 0, 0, time.UTC),
	time.Date(2100, time.February, 2, 0, 0, 0, 0, time.UTC),
}

// alterCreateSteps returns the statements of the setup that create the
// tables of the changes.
func alterCreateSteps() []Step {
	return []Step{
		{SQL: createAltA}, {SQL: createAltB}, {SQL: createAltC},
		{SQL: createAltP}, {SQL: createAltR}, {SQL: createAltQ},
		{SQL: createAltTenantA}, {SQL: createAltTenantC}, {SQL: createAltTenantTypes}, {SQL: createAltTenantBitmap},
	}
}

// alterTenantSetupSteps returns the statements of the setup that insert the
// initial rows of the tenanted online-DDL tables (altTenantA, altTenantAppend,
// altTenantTypes, and altTenantBitmap) for one tenant.
func (p *planner) alterTenantSetupSteps(rng *rand.Rand) []Step {
	var tuples []string
	var params []Value
	for k := range altHot {
		tuples = append(tuples, "(?, ?, ?)")
		params = append(params, Int64Value(int64(k)), p.writer(), Int64Value(startAmount))
	}
	return []Step{
		{SQL: "INSERT INTO " + altTenantA + " (k, w, n) VALUES " + strings.Join(tuples, ", "), Params: params},
		p.altCInsertIn(rng, altTenantAppend),
		p.altTenantTypesInsert(rng, []int64{0, 1}, altStructStart),
		p.altTenantBitmapInsert([]int64{0, 1}, 1, "hot", 1, "tag"),
	}
}

// alterSetupSteps returns the statements of the setup that insert the rows
// of the tables of the changes: a row at each hot key of altA, and of
// altTypes and altGen with the rows altUsedKey and altUnusedKey, a row in
// each day of altDays of altAppend, three rows of altParent, and the rows of
// altChild at its hot keys, which name them, and at altUsedKey and
// altUnusedKey.
func (p *planner) alterSetupSteps(rng *rand.Rand) []Step {
	var tuples []string
	var params []Value
	for k := range altHot {
		tuples = append(tuples, "(?, ?, ?)")
		params = append(params, Int64Value(int64(k)), p.writer(), Int64Value(startAmount))
	}
	steps := []Step{{SQL: "INSERT INTO " + altNames[0] + " (k, w, n) VALUES " + strings.Join(tuples, ", "), Params: params}}
	steps = append(steps, p.altTypesInsert(rng, []int64{0, 1, altUsedKey, altUnusedKey}, altStructStart))
	steps = append(steps,
		Step{SQL: "INSERT INTO " + altParent + " (k, w) VALUES (0, ?), (1, ?), (2, ?)", Params: []Value{p.writer(), p.writer(), p.writer()}},
		Step{SQL: "INSERT INTO " + altChild + " (k, p, q) VALUES (0, 0, 1), (1, 1, NULL), (?, 0, NULL), (?, 0, NULL)", Params: []Value{Int64Value(altUsedKey), Int64Value(altUnusedKey)}},
		p.altGenInsert(rng, []int64{0, 1, altUsedKey, altUnusedKey}, altStructStart),
	)
	return append(steps, p.altCInsert(rng))
}

// The shapes of the Struct s of altTypes, as the changes of its fields give
// it: at the start, after ADD FIELD c, and after DROP FIELD a.
// altStructShapes is their number.
const (
	altStructStart = iota
	altStructAdded
	altStructDropped
	altStructShapes
)

// altTypesInsert returns an INSERT of rows at the keys of altTypes, with a
// Struct of the shape shape, and with a value of each of the columns with:
// bt, a TIMESTAMP, which has no DEFAULT then, or v, whose DEFAULT the insert
// then does not use. The insert leaves out g: after DROP EXPRESSION, a row
// that it inserts has NULL there.
func (p *planner) altTypesInsert(rng *rand.Rand, keys []int64, shape int, with ...string) Step {
	cols := append([]string{"k", "w", "p", "s", "u"}, with...)
	var tuples []string
	var params []Value
	for _, k := range keys {
		tuples = append(tuples, "("+strings.TrimSuffix(strings.Repeat("?, ", len(cols)), ", ")+")")
		a, b, c := Int64Value(int64(rng.IntN(100))), StringValue(fmt.Sprintf("s%d", k)), Int64Value(int64(rng.IntN(100)))
		s := StructValue(a, b)
		switch shape {
		case altStructAdded:
			s = StructValue(a, b, c)
		case altStructDropped:
			s = StructValue(b, c)
		}
		params = append(params, Int64Value(k), p.writer(), DecimalValue(fmt.Sprintf("%d.%02d", rng.IntN(1000), rng.IntN(100))), s, StringValue(fmt.Sprintf("u%d", k)))
		for _, col := range with {
			switch col {
			case "bt":
				params = append(params, TimestampValue(clockStart.Unix()+k, 0))
			case "v":
				params = append(params, StringValue(fmt.Sprintf("v%d", k)))
			}
		}
	}
	return Step{SQL: "INSERT INTO " + altTypes + " (" + strings.Join(cols, ", ") + ") VALUES " + strings.Join(tuples, ", "), Params: params}
}

// altTenantTypesInsert returns an INSERT of rows at keys into altTenantTypes
// (d_alty) with Struct shape shape. The insert leaves out g (filled from tenant
// ID), gen (STORED generated), and v unless named in with.
func (p *planner) altTenantTypesInsert(rng *rand.Rand, keys []int64, shape int, with ...string) Step {
	cols := append([]string{"k", "w", "p", "s", "u"}, with...)
	var tuples []string
	var params []Value
	for _, k := range keys {
		tuples = append(tuples, "("+strings.TrimSuffix(strings.Repeat("?, ", len(cols)), ", ")+")")
		a, b, c := Int64Value(int64(rng.IntN(100))), StringValue(fmt.Sprintf("ts%d", k)), Int64Value(int64(rng.IntN(100)))
		s := StructValue(a, b)
		switch shape {
		case altStructAdded:
			s = StructValue(a, b, c)
		case altStructDropped:
			s = StructValue(b, c)
		}
		params = append(params,
			Int64Value(k), p.writer(), DecimalValue(fmt.Sprintf("%d.%02d", rng.IntN(1000), rng.IntN(100))),
			s, StringValue(fmt.Sprintf("tu%d", k)),
		)
		for _, col := range with {
			if col == "v" {
				params = append(params, StringValue(fmt.Sprintf("tv%d", k)))
			}
		}
	}
	return Step{SQL: "INSERT INTO " + altTenantTypes + " (" + strings.Join(cols, ", ") + ") VALUES " + strings.Join(tuples, ", "), Params: params}
}

// altTenantBitmapInsert returns an INSERT of rows at keys into altTenantBitmap
// (tn_altb) with bitmap-indexed values (b1, b2, b3, b4).
func (p *planner) altTenantBitmapInsert(keys []int64, b1 int64, b2 string, b3 int64, b4 string) Step {
	var tuples []string
	var params []Value
	for _, k := range keys {
		tuples = append(tuples, "(?, ?, ?, ?, ?, ?, ?)")
		params = append(params, Int64Value(k), p.writer(), StringValue(fmt.Sprintf("bu%d", k)), Int64Value(b1), StringValue(b2), Int64Value(b3), StringValue(b4))
	}
	return Step{SQL: "INSERT INTO " + altTenantBitmap + " (k, w, u, b1, b2, b3, b4) VALUES " + strings.Join(tuples, ", "), Params: params}
}

// altGenInsert returns an INSERT of rows at the keys of altGen, with a
// Struct of the shape shape, altStructStart or altStructAdded, and with
// altLocalTime as t.
func (p *planner) altGenInsert(rng *rand.Rand, keys []int64, shape int) Step {
	var tuples []string
	var params []Value
	for _, k := range keys {
		tuples = append(tuples, "(?, ?, "+altLocalTime+", ?)")
		a, b := Int64Value(int64(rng.IntN(100))), StringValue(fmt.Sprintf("q%d", k))
		s := StructValue(a, b)
		if shape == altStructAdded {
			s = StructValue(a, b, NullValue())
		}
		params = append(params, Int64Value(k), s, StringValue(fmt.Sprintf("u%d", k)))
	}
	return Step{SQL: "INSERT INTO " + altGen + " (k, s, t, u) VALUES " + strings.Join(tuples, ", "), Params: params}
}

// altCRow returns the values of a row of altAppend for the columns at, w, and n.
func (p *planner) altCRow(rng *rand.Rand) []Value {
	p.altRows++
	day := altDays[rng.IntN(len(altDays))]
	at := uniqueTime(day.Add(time.Duration(rng.Int64N(int64(20*time.Hour)))), p.altRows)
	return []Value{TimestampValue(at.Unix(), int32(at.Nanosecond())), p.writer(), Int64Value(int64(rng.IntN(8)))}
}

// altCInsert returns an INSERT of one or two rows into altAppend.
func (p *planner) altCInsert(rng *rand.Rand) Step {
	return p.altCInsertIn(rng, altAppend)
}

// altCInsertIn returns an INSERT of one or two rows into table (altAppend or
// altTenantAppend).
func (p *planner) altCInsertIn(rng *rand.Rand, table string) Step {
	var tuples []string
	var params []Value
	for range 1 + rng.IntN(2) {
		tuples = append(tuples, "(?, ?, ?)")
		params = append(params, p.altCRow(rng)...)
	}
	return Step{SQL: "INSERT INTO " + table + " (at, w, n) VALUES " + strings.Join(tuples, ", "), Params: params}
}

// altCAppend returns an AppendBatch of one or two rows of altAppend.
func (p *planner) altCAppend(rng *rand.Rand) AppendBatch {
	return p.altCAppendIn(rng, altAppend)
}

// altCAppendIn returns an AppendBatch of one or two rows of table (altAppend
// or altTenantAppend).
func (p *planner) altCAppendIn(rng *rand.Rand, table string) AppendBatch {
	a := AppendBatch{Table: table, Columns: []string{"at", "w", "n"}}
	for range 1 + rng.IntN(2) {
		a.Rows = append(a.Rows, p.altCRow(rng))
	}
	return a
}

// altOp returns a request of a worker on the tables of the changes, which
// reads its random numbers from rng.
func (p *planner) altOp(rng *rand.Rand) txOp {
	switch rng.IntN(altPartsOpOneIn) {
	case 0, 1:
		return p.altTypesOp(rng)
	case 2:
		return p.altChildOp(rng)
	case 3:
		return p.altGenOp(rng)
	case 4, 5:
		return p.altTenantOp(rng)
	}
	name := altNames[rng.IntN(len(altNames))]
	hot := func() Value { return Int64Value(int64(rng.IntN(altHot))) }
	var steps []Step
	switch k := rng.IntN(100); {
	case k < 12:
		steps = []Step{{SQL: "INSERT INTO " + name + " (k, w, n) VALUES (?, ?, ?)", Params: []Value{Int64Value(uniqueKeys + (p.markers+1)*rowsPerBatch), p.writer(), Int64Value(startAmount)}}}
	case k < 24:
		steps = []Step{{SQL: "UPDATE " + name + " SET n = n + ?, w = ? WHERE k = ?", Params: []Value{Int64Value(int64(rng.IntN(11) - 5)), p.writer(), hot()}}}
	case k < 30:
		col := altAdded
		if rng.IntN(2) == 0 {
			col = altRenamed
		}
		steps = []Step{{SQL: "UPDATE " + name + " SET " + col + " = ?, w = ? WHERE k = ?", Params: []Value{Int64Value(int64(rng.IntN(100))), p.writer(), hot()}}}
	case k < 36:
		lo := int64(rng.IntN(altHot))
		steps = []Step{
			{SQL: "SELECT k, w, n FROM " + name + " WHERE k >= ? AND k < ?", Params: []Value{Int64Value(lo), Int64Value(lo + 2)}},
			{SQL: "UPDATE " + name + " SET n = n + 1, w = ? WHERE k = ?", Params: []Value{p.writer(), Int64Value(lo)}},
		}
	case k < 39:
		steps = []Step{{SQL: "DELETE FROM " + name + " WHERE k = ?", Params: []Value{hot()}}}
	case k < 42:
		steps = []Step{{SQL: "INSERT INTO " + name + " (k, w, n, " + altDefault + ") VALUES (?, ?, ?, ?)", Params: []Value{Int64Value(uniqueKeys + (p.markers+1)*rowsPerBatch), p.writer(), Int64Value(startAmount), Int64Value(int64(rng.IntN(100)))}}}
	case k < 66:
		var op txOp
		if rng.IntN(2) == 0 {
			op = txOp{method: MethodExecuteTx, steps: p.marked([]Step{p.altCInsert(rng)})}
		} else {
			app := p.altCAppend(rng)
			op = txOp{method: MethodExecuteTx, steps: p.marked(nil), appends: []AppendBatch{app}}
		}
		return p.altMode(rng, op)
	case k < 74:
		return txOp{method: MethodQuery, steps: []Step{selectAll(name)}}
	case k < 78:
		return txOp{method: MethodQuery, steps: []Step{{SQL: "SELECT k, n FROM " + name + " WHERE n = ?", Params: []Value{Int64Value(startAmount)}}}}
	case k < 84:
		return txOp{method: MethodExecuteTx, steps: []Step{{SQL: "SELECT * FROM " + name + " WHERE k >= ? AND k < ?", Params: []Value{Int64Value(0), Int64Value(altHot)}}}}
	case k < 92:
		return txOp{method: MethodQuery, steps: []Step{selectAll(altTypes)}}
	default:
		return txOp{method: MethodQuery, steps: []Step{{SQL: "SELECT count(*) AS c, sum(n) AS s FROM " + altAppend + " WHERE n = ?", Params: []Value{Int64Value(int64(rng.IntN(8)))}}}}
	}
	return p.altMode(rng, txOp{method: MethodExecuteTx, steps: p.marked(steps)})
}

// altPartsOpOneIn says how often a request of a worker on the tables of
// the changes writes altTypes (2), altChild (1), altGen (1), and tenanted
// alter tables (2), out of altPartsOpOneIn.
const altPartsOpOneIn = 9

// altTenantOp returns a concurrent tenanted write/read or a CROSS TENANT
// scatter-gather Query read on altTenantA and altTenantAppend while online DDL
// runs on them.
func (p *planner) altTenantOp(rng *rand.Rand) txOp {
	tn := p.tenants[rng.IntN(len(p.tenants))]
	hot := func() Value { return Int64Value(int64(rng.IntN(altHot))) }
	switch k := rng.IntN(100); {
	case k < 14:
		steps := []Step{{SQL: "INSERT INTO " + altTenantA + " (k, w, n) VALUES (?, ?, ?)", Params: []Value{Int64Value(uniqueKeys + (p.markers+1)*rowsPerBatch), p.writer(), Int64Value(startAmount)}}}
		return p.altMode(rng, txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, steps)})
	case k < 28:
		steps := []Step{{SQL: "UPDATE " + altTenantA + " SET n = n + ?, w = ? WHERE k = ?", Params: []Value{Int64Value(int64(rng.IntN(11) - 5)), p.writer(), hot()}}}
		return p.altMode(rng, txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, steps)})
	case k < 36:
		col := altAdded
		if rng.IntN(2) == 0 {
			col = altRenamed
		}
		steps := []Step{{SQL: "UPDATE " + altTenantA + " SET " + col + " = ?, w = ? WHERE k = ?", Params: []Value{Int64Value(int64(rng.IntN(100))), p.writer(), hot()}}}
		return p.altMode(rng, txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, steps)})
	case k < 42:
		steps := []Step{{SQL: "DELETE FROM " + altTenantA + " WHERE k = ?", Params: []Value{hot()}}}
		return p.altMode(rng, txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, steps)})
	case k < 64:
		var op txOp
		if rng.IntN(2) == 0 {
			op = txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, []Step{p.altCInsertIn(rng, altTenantAppend)})}
		} else {
			app := p.altCAppendIn(rng, altTenantAppend)
			op = txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, nil), appends: []AppendBatch{app}}
		}
		return p.altMode(rng, op)
	case k < 72:
		return txOp{method: MethodQuery, tenant: tn, steps: []Step{{SQL: "SELECT k, w, n FROM " + altTenantA + " WHERE n >= ? ORDER BY k", Params: []Value{Int64Value(startAmount - 20)}}}}
	case k < 80:
		return txOp{method: MethodQuery, steps: []Step{{SQL: "SELECT g, k, w, n FROM " + altTenantA + " WHERE n >= ? ORDER BY g, k", Params: []Value{Int64Value(startAmount - 20)}}}}
	case k < 88:
		return txOp{method: MethodQuery, steps: []Step{{SQL: "SELECT g, count(*) AS c, sum(n) AS s FROM " + altTenantA + " GROUP BY g ORDER BY g"}}}
	case k < 94:
		return txOp{method: MethodQuery, steps: []Step{{SQL: "SELECT g, count(*) AS c, sum(n) AS s FROM " + altTenantAppend + " WHERE n = ? GROUP BY g ORDER BY g", Params: []Value{Int64Value(int64(rng.IntN(8)))}}}}
	default:
		return txOp{method: MethodQuery, steps: []Step{{SQL: "SELECT g, at, w, n FROM " + altTenantAppend + " ORDER BY g, at"}}}
	}
}

// altTypesOp returns a request of a worker that writes altTypes, which
// reads its random numbers from rng: an insert of a row at a key of the
// batch alone, which leaves out g, v, and the columns that the changes add,
// with a Struct of one of the shapes that the changes give s; an update of
// u and w of a hot row, which computes g while it is a generated column;
// an update of the DECIMAL p of a hot row; or a read of the Struct of a hot
// row, and an update of u of the row.
func (p *planner) altTypesOp(rng *rand.Rand) txOp {
	hot := Int64Value(int64(rng.IntN(altPartsHot)))
	u := StringValue(fmt.Sprintf("u%d", rng.IntN(100)))
	var steps []Step
	switch rng.IntN(4) {
	case 0:
		steps = []Step{p.altTypesInsert(rng, []int64{uniqueKeys + (p.markers+1)*rowsPerBatch}, rng.IntN(altStructShapes))}
	case 1:
		steps = []Step{{SQL: "UPDATE " + altTypes + " SET u = ?, w = ? WHERE k = ?", Params: []Value{u, p.writer(), hot}}}
	case 2:
		steps = []Step{{SQL: "UPDATE " + altTypes + " SET p = p + 1 WHERE k = ?", Params: []Value{hot}}}
	default:
		steps = []Step{
			{SQL: "SELECT k, s FROM " + altTypes + " WHERE k = ?", Params: []Value{hot}},
			{SQL: "UPDATE " + altTypes + " SET u = ? WHERE k = ?", Params: []Value{u, hot}},
		}
	}
	return p.altMode(rng, txOp{method: MethodExecuteTx, steps: p.marked(steps)})
}

// altChildOp returns a request of a worker that writes altChild, which
// reads its random numbers from rng: an update of p of a hot row, or an
// insert of a row at a key of the batch alone that leaves out q. Each names
// a row of altParent that no request deletes.
func (p *planner) altChildOp(rng *rand.Rand) txOp {
	parent := Int64Value(int64(2 * rng.IntN(2)))
	steps := []Step{{SQL: "UPDATE " + altChild + " SET p = ? WHERE k = ?", Params: []Value{parent, Int64Value(int64(rng.IntN(altPartsHot)))}}}
	if rng.IntN(2) == 0 {
		steps = []Step{{SQL: "INSERT INTO " + altChild + " (k, p) VALUES (?, ?)", Params: []Value{Int64Value(uniqueKeys + (p.markers+1)*rowsPerBatch), parent}}}
	}
	return p.altMode(rng, txOp{method: MethodExecuteTx, steps: p.marked(steps)})
}

// altGenOp returns a request of a worker that writes altGen, which reads
// its random numbers from rng: an update of u of a hot row, which computes
// j from s; an update of t of a hot row with altLocalTime; or an insert of
// a row at a key of the batch alone with a Struct of one of the shapes of
// s, and with altLocalTime.
func (p *planner) altGenOp(rng *rand.Rand) txOp {
	hot := Int64Value(int64(rng.IntN(altPartsHot)))
	var steps []Step
	switch rng.IntN(3) {
	case 0:
		steps = []Step{{SQL: "UPDATE " + altGen + " SET u = ? WHERE k = ?", Params: []Value{StringValue(fmt.Sprintf("u%d", rng.IntN(100))), hot}}}
	case 1:
		steps = []Step{{SQL: "UPDATE " + altGen + " SET t = " + altLocalTime + " WHERE k = ?", Params: []Value{hot}}}
	default:
		steps = []Step{p.altGenInsert(rng, []int64{uniqueKeys + (p.markers+1)*rowsPerBatch}, rng.IntN(2))}
	}
	return p.altMode(rng, txOp{method: MethodExecuteTx, steps: p.marked(steps)})
}

// altMode returns op, a batch with a marker and without an AppendBatch, as
// a batch, or, in about one in four, as a Transaction with its statements,
// which ends with RollbackTx in about one in rollbackOneIn.
func (p *planner) altMode(rng *rand.Rand, op txOp) txOp {
	if len(op.appends) == 0 && rng.IntN(4) == 0 {
		op.method, op.rollback = MethodTransaction, rng.IntN(rollbackOneIn) == 0
	}
	return op
}

// alterPlan returns the requests of the worker of the changes, which reads
// its random numbers from rng.
func (p *planner) alterPlan(rng *rand.Rand) []txOp {
	var ops []txOp
	ddl := func(steps ...string) {
		var ss []Step
		for _, s := range steps {
			ss = append(ss, Step{SQL: s})
		}
		op := p.ddlOp(ss)
		op.planned = true
		ops = append(ops, op)
	}
	dml := func(op txOp) {
		op.planned, op.minLatestCatalog = true, true
		ops = append(ops, op)
	}
	// altAppend: the changes of the columns and of the TTL, while the workers
	// append rows.
	ddl("ALTER TABLE " + altAppend + " ADD COLUMN cd Nullable(INT64) DEFAULT 4")
	ddl("ALTER TABLE " + altAppend + " SET TTL at + INTERVAL '36500 days'")
	altCApp := p.altCAppend(rng)
	dml(txOp{method: MethodExecuteTx, steps: p.marked(nil), appends: []AppendBatch{altCApp}})
	ddl("ALTER TABLE " + altAppend + " DROP TTL")
	ddl("ALTER TABLE " + altAppend + " SET TTL at + INTERVAL '36500 days'")
	ddl("ALTER TABLE " + altAppend + " ADD COLUMN ce INT64 DEFAULT 6")
	ddl("ALTER TABLE " + altAppend + " DROP INDEX (n)")
	ddl("ALTER TABLE " + altAppend + " DROP TTL")
	ddl("ALTER TABLE " + altAppend + " DROP COLUMN cd")
	dml(txOp{method: MethodExecuteTx, steps: p.marked([]Step{p.altCInsert(rng)})})
	ddl("ALTER TABLE " + altAppend + " DROP COLUMN ce")
	a := altNames[0]
	// altA: columns that a change adds, and the transactions across a DROP
	// COLUMN.
	addDefault := ""
	if rng.IntN(2) == 0 {
		addDefault = " DEFAULT 3"
	}
	own := Int64Value(altOwnKeys + int64(len(altStraddled)) + 1)
	dml(txOp{method: MethodExecuteTx, steps: p.marked([]Step{{SQL: "INSERT INTO " + a + " (k, w, n) VALUES (?, ?, ?)", Params: []Value{own, p.writer(), Int64Value(startAmount)}}})})
	ddl("ALTER TABLE " + a + " ADD COLUMN " + altAdded + " Nullable(INT64)" + addDefault)
	dml(txOp{method: MethodExecuteTx, steps: p.marked([]Step{{SQL: "UPDATE " + a + " SET " + altAdded + " = ?, w = ? WHERE k = ?", Params: []Value{Int64Value(9), p.writer(), own}}})})
	ddl("ALTER TABLE " + a + " ADD COLUMN " + altDefault + " INT64 DEFAULT 7")
	ddl("ALTER TABLE " + a + " RENAME COLUMN " + altAdded + " TO " + altRenamed)
	order := rng.Perm(len(straddleKinds))
	for _, k := range order {
		ops = append(ops, p.straddle(a, k)...)
	}
	// altTypes: the changes of the types, between the writes of the worker,
	// and the Transactions across the changes of the parts of its columns.
	ddl("ALTER TABLE "+altTypes+" ADD COLUMN bt TIMESTAMP DEFAULT NOW()", "ALTER TABLE "+altTypes+" ALTER COLUMN bt DROP DEFAULT")
	ddl("ALTER TABLE " + altTypes + " ADD COLUMN bn Nullable(INT64) DEFAULT 5")
	dml(txOp{method: MethodExecuteTx, steps: p.marked([]Step{p.altTypesInsert(rng, []int64{2}, altStructStart, "bt")})})
	ddl("ALTER TABLE " + altTypes + " DROP COLUMN bt")
	insertKey := int64(altTypesInserts)
	insert := func(shape int, with ...string) Step {
		st := p.altTypesInsert(rng, []int64{insertKey}, shape, with...)
		insertKey++
		return st
	}
	used, unused := Int64Value(altUsedKey), Int64Value(altUnusedKey)
	setU := Step{SQL: "UPDATE " + altTypes + " SET u = ? WHERE k = ?", Params: []Value{StringValue("su"), unused}}
	readS := Step{SQL: "SELECT k, s FROM " + altTypes + " WHERE k = ?", Params: []Value{used}}
	ops = append(ops, p.partStraddle([]string{"ALTER TABLE " + altTypes + " ALTER COLUMN p SET DATA TYPE DECIMAL(12, 2)", "ALTER TABLE " + altTypes + " ALTER COLUMN w SET DATA TYPE Nullable(STRING)"},
		[]Step{{SQL: "UPDATE " + altTypes + " SET p = p + 1 WHERE k = ?", Params: []Value{used}}}, []Step{setU}))
	ops = append(ops, p.partStraddle([]string{"ALTER TABLE " + altTypes + " ALTER COLUMN s ADD FIELD c Nullable(INT64)"}, []Step{readS}, []Step{setU}))
	dml(txOp{method: MethodExecuteTx, steps: p.marked([]Step{
		p.altTypesInsert(rng, []int64{3}, altStructAdded),
		{SQL: "UPDATE " + altTypes + " SET w = NULL, p = p + 1 WHERE k = ?", Params: []Value{Int64Value(0)}},
	})})
	ops = append(ops, p.partStraddle([]string{"ALTER TABLE " + altTypes + " ALTER COLUMN s RENAME FIELD b TO bb"}, []Step{readS}, []Step{setU}))
	ops = append(ops, p.partStraddle([]string{"ALTER TABLE " + altTypes + " ALTER COLUMN s DROP FIELD a"}, []Step{readS}, []Step{setU}))
	ops = append(ops, p.partStraddle([]string{"ALTER TABLE " + altTypes + " ALTER COLUMN g DROP EXPRESSION"},
		[]Step{{SQL: "UPDATE " + altTypes + " SET u = ? WHERE k = ?", Params: []Value{StringValue("g"), used}}},
		[]Step{{SQL: "SELECT k, g FROM " + altTypes + " WHERE k = ?", Params: []Value{unused}}}))
	ops = append(ops, p.partStraddle([]string{"ALTER TABLE " + altTypes + " ALTER COLUMN v SET DEFAULT 'y'"}, []Step{insert(altStructDropped)}, []Step{insert(altStructDropped, "v")}))
	dml(txOp{method: MethodExecuteTx, steps: p.marked([]Step{p.altTypesInsert(rng, []int64{4}, altStructDropped)})})
	ops = append(ops, p.partStraddle([]string{"ALTER TABLE " + altTypes + " ALTER COLUMN v DROP DEFAULT", "ALTER TABLE " + altTypes + " DROP CONSTRAINT alty_ck"}, []Step{insert(altStructDropped)}, []Step{setU}))
	ops = append(ops, p.partStraddle([]string{"ALTER TABLE " + altTypes + " DROP COLUMN bn"}, nil, []Step{insert(altStructDropped)}))
	dml(txOp{method: MethodExecuteTx, steps: p.marked([]Step{p.altTypesInsert(rng, []int64{5}, altStructDropped)})})
	// altChild: the links that a change takes away.
	ops = append(ops, p.partStraddle([]string{"ALTER TABLE " + altChild + " DROP LINK pl"},
		[]Step{{SQL: "UPDATE " + altChild + " SET p = 2 WHERE k = ?", Params: []Value{used}}},
		[]Step{{SQL: "UPDATE " + altChild + " SET q = 2 WHERE k = ?", Params: []Value{unused}}}))
	dml(txOp{method: MethodExecuteTx, steps: p.marked([]Step{{SQL: "INSERT INTO " + altChild + " (k, p, q) VALUES (2, 99, 2)"}})})
	ddl("ALTER TABLE " + altChild + " DROP LINK ql", "ALTER TABLE " + altChild + " DROP COLUMN q")
	dml(txOp{method: MethodExecuteTx, steps: p.marked([]Step{{SQL: "DELETE FROM " + altParent + " WHERE k = 1"}})})
	// altGen: the type of the Struct that the generated column reads, and the
	// time zone of the TIMESTAMP.
	ops = append(ops, p.partStraddle([]string{"ALTER TABLE " + altGen + " ALTER COLUMN s ADD FIELD c Nullable(INT64)"},
		[]Step{{SQL: "UPDATE " + altGen + " SET u = 'j' WHERE k = ?", Params: []Value{used}}},
		[]Step{{SQL: "SELECT k, u FROM " + altGen + " WHERE k = ?", Params: []Value{unused}}}))
	ops = append(ops, p.partStraddle([]string{"ALTER TABLE " + altGen + " ALTER COLUMN t SET DATA TYPE Nullable(TIMESTAMP('America/New_York'))"},
		[]Step{{SQL: "UPDATE " + altGen + " SET t = " + altLocalTime + " WHERE k = ?", Params: []Value{used}}},
		[]Step{{SQL: "UPDATE " + altGen + " SET u = 'z' WHERE k = ?", Params: []Value{unused}}}))
	dml(txOp{method: MethodExecuteTx, steps: p.marked([]Step{p.altGenInsert(rng, []int64{2}, altStructAdded)})})
	// altA: the renames, and the drops of the index, the constraint, and
	// the columns. The batch of two changes fails at its second.
	b := altNames[1]
	ddl("ALTER TABLE " + a + " RENAME TO " + b)
	ops = append(ops, p.indexStraddle(b)...)
	ddl("ALTER TABLE " + b + " DROP CONSTRAINT alta_ck")
	ddl("ALTER TABLE " + b + " DROP CONSTRAINT alta_u")
	ddl("ALTER TABLE "+b+" ADD COLUMN af Nullable(INT64)", "ALTER TABLE "+b+" DROP COLUMN nosuch")
	ops[len(ops)-1].failsWith = reasons.ObjectNotFound.Reason()
	ddl("ALTER TABLE " + b + " DROP COLUMN " + altDefault)
	ddl("ALTER TABLE " + b + " RENAME TO " + a)
	ddl("ALTER TABLE " + a + " DROP COLUMN " + altRenamed)
	// Shared page_token walk straddling a non-conflicting ALTER TABLE ADD COLUMN.
	ops = append(ops, p.pageStraddle("", "SELECT k, w, n FROM "+a+" ORDER BY k ASC", 2, "ALTER TABLE "+a+" ADD COLUMN apg Nullable(INT64) DEFAULT 1"))
	ddl("ALTER TABLE " + a + " DROP COLUMN apg")
	// Tenanted standard table (altTenantA) and tenanted Append-Only table
	// (altTenantAppend) online DDL, straddling page_token walks, and tenanted
	// DROP COLUMN straddle on a dedicated tenant across a Data Shard.
	tn := altOwnTenant
	var tnTuples []string
	var tnParams []Value
	for k := range altHot {
		tnTuples = append(tnTuples, "(?, ?, ?)")
		tnParams = append(tnParams, Int64Value(int64(k)), p.writer(), Int64Value(startAmount))
	}
	dml(txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, []Step{
		{SQL: "INSERT INTO " + altTenantA + " (k, w, n) VALUES " + strings.Join(tnTuples, ", "), Params: tnParams},
		p.altCInsertIn(rng, altTenantAppend),
		p.altCInsertIn(rng, altTenantAppend),
	})})
	ddl("ALTER TABLE " + altTenantA + " ADD COLUMN " + altAdded + " Nullable(INT64) DEFAULT 3")
	ops = append(ops, p.pageStraddle(tn, "SELECT k, w, n FROM "+altTenantA+" ORDER BY k ASC", 2, "ALTER TABLE "+altTenantA+" ADD COLUMN "+altDefault+" INT64 DEFAULT 7"))
	ddl("ALTER TABLE " + altTenantA + " RENAME COLUMN " + altAdded + " TO " + altRenamed)
	ops = append(ops, p.tenantStraddle(tn)...)
	ddl("ALTER TABLE " + altTenantA + " DROP INDEX (n)")
	ddl("ALTER TABLE " + altTenantA + " DROP CONSTRAINT tn_alta_ck")
	ddl("ALTER TABLE " + altTenantA + " DROP CONSTRAINT tn_alta_u")
	ddl("ALTER TABLE " + altTenantA + " DROP COLUMN " + altDefault)
	ddl("ALTER TABLE " + altTenantA + " DROP COLUMN " + altRenamed)
	ops = append(ops, p.pageStraddle(tn, "SELECT at, w, n FROM "+altTenantAppend+" ORDER BY at ASC", 1, "ALTER TABLE "+altTenantAppend+" ADD COLUMN cd Nullable(INT64) DEFAULT 4"))
	ddl("ALTER TABLE " + altTenantAppend + " SET TTL at + INTERVAL '36500 days'")
	tnAltCApp := p.altCAppendIn(rng, altTenantAppend)
	dml(txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, nil), appends: []AppendBatch{tnAltCApp}})
	ddl("ALTER TABLE " + altTenantAppend + " DROP INDEX (n)")
	ddl("ALTER TABLE " + altTenantAppend + " DROP TTL")
	ddl("ALTER TABLE " + altTenantAppend + " DROP COLUMN cd")
	// Tenanted altTenantBitmap (tn_altb) and altTenantTypes (d_alty): Data-Shard
	// bitmap index pagination DROP INDEX straddles, interactive multi-bitmap Tx
	// straddles (disjoint-index commit via BuildAgain, scanned-index read-only
	// commit, scanned-index write TX_CONFLICT), and async CatalogSyncer
	// tenantPartStraddle.
	dml(txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, []Step{
		p.altTenantBitmapInsert([]int64{0, 1, 2, 3, 4, 5}, 1, "hot", 1, "tag"),
		p.altTenantBitmapInsert([]int64{6, 7}, 2, "cold", 2, "other"),
		p.altTenantBitmapInsert([]int64{altUsedKey, altUnusedKey}, 0, "part", 0, "part"),
		p.altTenantTypesInsert(rng, []int64{0, 1, altUsedKey, altUnusedKey}, altStructStart),
	})})
	ops = append(ops, p.bitmapIndexPageStraddle(tn))
	ops = append(ops, p.bitmapIndexDisjointTxStraddle(tn))
	ops = append(ops, p.bitmapIndexScannedTxStraddle(tn))
	ddl("ALTER TABLE " + altTenantBitmap + " DROP INDEX (b3)")
	ddl("ALTER TABLE " + altTenantTypes + " ADD COLUMN bn Nullable(INT64) DEFAULT 5")
	tnInsertKey := int64(altTypesInserts)
	tnInsert := func(shape int, with ...string) Step {
		st := p.altTenantTypesInsert(rng, []int64{tnInsertKey}, shape, with...)
		tnInsertKey++
		return st
	}
	tnSetU := Step{SQL: "UPDATE " + altTenantTypes + " SET u = ? WHERE k = ?", Params: []Value{StringValue("tsu"), unused}}
	tnReadS := Step{SQL: "SELECT k, s FROM " + altTenantTypes + " WHERE k = ?", Params: []Value{used}}
	ops = append(ops, p.tenantPartStraddle(tn,
		[]string{"ALTER TABLE " + altTenantTypes + " ALTER COLUMN p SET DATA TYPE DECIMAL(12, 2)", "ALTER TABLE " + altTenantTypes + " ALTER COLUMN w SET DATA TYPE Nullable(STRING)"},
		[]Step{{SQL: "UPDATE " + altTenantTypes + " SET p = p + 1 WHERE k = ?", Params: []Value{used}}},
		[]Step{tnSetU},
	))
	ops = append(ops, p.tenantPartStraddle(tn,
		[]string{"ALTER TABLE " + altTenantTypes + " ALTER COLUMN s ADD FIELD c Nullable(INT64)"},
		[]Step{tnReadS},
		[]Step{tnSetU},
	))
	dml(txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, []Step{
		p.altTenantTypesInsert(rng, []int64{8}, altStructAdded),
		{SQL: "UPDATE " + altTenantTypes + " SET w = NULL, p = p + 1 WHERE k = ?", Params: []Value{Int64Value(0)}},
	})})
	ops = append(ops, p.tenantPartStraddle(tn,
		[]string{"ALTER TABLE " + altTenantTypes + " ALTER COLUMN s RENAME FIELD b TO bb"},
		[]Step{tnReadS},
		[]Step{tnSetU},
	))
	ops = append(ops, p.tenantPartStraddle(tn,
		[]string{"ALTER TABLE " + altTenantTypes + " ALTER COLUMN s DROP FIELD a"},
		[]Step{tnReadS},
		[]Step{tnSetU},
	))
	ops = append(ops, p.tenantPartStraddle(tn,
		[]string{"ALTER TABLE " + altTenantTypes + " ALTER COLUMN gen DROP EXPRESSION"},
		[]Step{{SQL: "UPDATE " + altTenantTypes + " SET u = ? WHERE k = ?", Params: []Value{StringValue("tg"), used}}},
		[]Step{{SQL: "SELECT k, gen FROM " + altTenantTypes + " WHERE k = ?", Params: []Value{unused}}},
	))
	ops = append(ops, p.tenantPartStraddle(tn,
		[]string{"ALTER TABLE " + altTenantTypes + " ALTER COLUMN v SET DEFAULT 'y'"},
		[]Step{tnInsert(altStructDropped)},
		[]Step{tnInsert(altStructDropped, "v")},
	))
	dml(txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, []Step{
		p.altTenantTypesInsert(rng, []int64{9}, altStructDropped),
	})})
	ops = append(ops, p.tenantPartStraddle(tn,
		[]string{"ALTER TABLE " + altTenantTypes + " ALTER COLUMN v DROP DEFAULT", "ALTER TABLE " + altTenantTypes + " DROP CONSTRAINT d_alty_ck"},
		[]Step{tnInsert(altStructDropped)},
		[]Step{tnSetU},
	))
	ops = append(ops, p.tenantPartStraddle(tn,
		[]string{"ALTER TABLE " + altTenantTypes + " DROP COLUMN bn"},
		nil,
		[]Step{tnInsert(altStructDropped)},
	))
	dml(txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, []Step{
		p.altTenantTypesInsert(rng, []int64{10}, altStructDropped),
	})})
	// Nominal types: CREATE TYPE, zero-rewrite multi-table LINK SET DATA TYPE
	// migration in one DDL ExecuteTx, DML + x.(...) reads, DEPENDENTS_EXIST on
	// DROP TYPE while referenced, reverse migration back to INT64, and DROP TYPE.
	ddl(
		"CREATE TYPE alt_nom AS INT64",
		"CREATE TABLE alt_nom_p (id INT64, label STRING, PRIMARY KEY (id))",
		"CREATE TABLE alt_nom_c (id INT64, pid Nullable(INT64), note STRING, PRIMARY KEY (id), LINK p (pid) TO alt_nom_p)",
	)
	dml(txOp{method: MethodExecuteTx, steps: p.marked([]Step{
		{SQL: "INSERT INTO alt_nom_p (id, label) VALUES (1, 'one'), (2, 'two')"},
		{SQL: "INSERT INTO alt_nom_c (id, pid, note) VALUES (1, 1, 'a'), (2, NULL, 'b')"},
	})})
	ddl(
		"ALTER TABLE alt_nom_p ALTER COLUMN id SET DATA TYPE alt_nom",
		"ALTER TABLE alt_nom_c ALTER COLUMN pid SET DATA TYPE Nullable(alt_nom)",
	)
	dml(txOp{method: MethodExecuteTx, steps: p.marked([]Step{
		{SQL: "SELECT c.id, c.p.(id, label) FROM alt_nom_c AS c ORDER BY c.id"},
		{SQL: "INSERT INTO alt_nom_p (id, label) VALUES (3, 'three')"},
		{SQL: "INSERT INTO alt_nom_c (id, pid, note) VALUES (3, 3, 'c')"},
	})})
	dropInUse := p.ddlOp([]Step{{SQL: "DROP TYPE alt_nom"}})
	dropInUse.planned, dropInUse.failsWith = true, reasons.DependentsExist.Reason()
	ops = append(ops, dropInUse)
	ddl(
		"ALTER TABLE alt_nom_p ALTER COLUMN id SET DATA TYPE INT64",
		"ALTER TABLE alt_nom_c ALTER COLUMN pid SET DATA TYPE Nullable(INT64)",
	)
	ddl("DROP TYPE alt_nom")
	ddl("DROP TABLE alt_nom_c", "DROP TABLE alt_nom_p")

	// Composite LINK lifecycle: same-DDL-tx CREATE TABLE + ADD LINK, partial-NULL
	// rows, separate-tx immediate ADD LINK rejection, DROP LINK, and parent delete.
	ddl(
		"CREATE TABLE alt_cp_p (a INT64, b INT64, w STRING, PRIMARY KEY (a, b))",
		"CREATE TABLE alt_cp_c (id INT64, a Nullable(INT64), b Nullable(INT64), w STRING, PRIMARY KEY (id))",
		"ALTER TABLE alt_cp_c ADD LINK cl (a, b) TO alt_cp_p",
	)
	dml(txOp{method: MethodExecuteTx, steps: p.marked([]Step{
		{SQL: "INSERT INTO alt_cp_p (a, b, w) VALUES (10, 20, ?)", Params: []Value{p.writer()}},
		{SQL: "INSERT INTO alt_cp_c (id, a, b, w) VALUES (1, 10, NULL, ?), (2, 10, 20, ?)", Params: []Value{p.writer(), p.writer()}},
	})})
	badAddLink := p.ddlOp([]Step{{SQL: "ALTER TABLE alt_cp_c ADD LINK cl2 (a, b) TO alt_cp_p"}})
	badAddLink.planned, badAddLink.probe, badAddLink.failsWith = true, true, reasons.InvalidRequest.Reason()
	ops = append(ops, badAddLink)
	ddl("ALTER TABLE alt_cp_c DROP LINK cl")
	dml(txOp{method: MethodExecuteTx, steps: p.marked([]Step{
		{SQL: "DELETE FROM alt_cp_p WHERE a = 10 AND b = 20"},
	})})
	ddl("DROP TABLE alt_cp_c", "DROP TABLE alt_cp_p")

	// Planned Shard 0 SHARED OCC straddle: tenanted interactive Transaction
	// reads sh_cfg (k = shCfgStraddleKey), Shard 0 updates sh_cfg mid-transaction,
	// tenanted write hits TX_CONFLICT, followed by retry and TX-4 Query check.
	updShared := txOp{
		method:           MethodExecuteTx,
		planned:          true,
		minLatestCatalog: true,
		steps: p.marked([]Step{{
			SQL:    "UPDATE " + shCfgTable + " SET v = v + 1, tag = ?, w = ? WHERE k = ?",
			Params: []Value{StringValue("straddle"), p.writer(), Int64Value(shCfgStraddleKey)},
		}}),
	}
	conflictOutKey := p.newKey(0)
	conflictRest := p.markedIn(tn, []Step{{
		SQL:    "INSERT INTO " + tnShOutTable + " (k, cfg_k, seen_v, w) VALUES (?, ?, ?, ?)",
		Params: []Value{conflictOutKey, Int64Value(shCfgStraddleKey), Int64Value(100), p.writer()},
	}})
	ops = append(ops, txOp{
		method:           MethodTransaction,
		tenant:           tn,
		planned:          true,
		minLatestCatalog: true,
		failsWith:        reasons.TxConflict.Reason(),
		steps:            []Step{{SQL: "SELECT k, v, tag FROM " + shCfgTable + " WHERE k = ?", Params: []Value{Int64Value(shCfgStraddleKey)}}},
		between:          &updShared,
		decide: func(res []StepResult) ([]Step, bool) {
			seenV := Int64Value(100)
			if len(res) > 0 && len(res[0].Rows) > 0 && len(res[0].Rows[0]) >= 2 && res[0].Rows[0][1].Int64 != nil {
				seenV = Int64Value(*res[0].Rows[0][1].Int64)
			}
			steps := append([]Step(nil), conflictRest...)
			steps[0].Params = []Value{conflictOutKey, Int64Value(shCfgStraddleKey), seenV, steps[0].Params[3]}
			return steps, false
		},
	})
	dml(txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, []Step{
		{SQL: "SELECT k, v, tag FROM " + shCfgTable + " WHERE k = ?", Params: []Value{Int64Value(shCfgStraddleKey)}},
		{
			SQL:    "INSERT INTO " + tnShOutTable + " (k, cfg_k, seen_v, w) SELECT ?, k, v, ? FROM " + shCfgTable + " WHERE k = ?",
			Params: []Value{p.newKey(0), p.writer(), Int64Value(shCfgStraddleKey)},
		},
	})})
	ops = append(ops, txOp{
		method:           MethodQuery,
		tenant:           tn,
		planned:          true,
		minLatestCatalog: true,
		steps:            []Step{{SQL: "SELECT k, v, tag FROM " + shCfgTable + " WHERE k = ?", Params: []Value{Int64Value(shCfgStraddleKey)}}},
	})
	return ops
}

// pageStraddle returns a planned Query pagination walk (forward + backward)
// whose ALTER TABLE alterSQL runs after page 0 and before page 1 resumes with
// page_token.
func (p *planner) pageStraddle(tn, sql string, pageSize uint32, alterSQL string) txOp {
	p.pageChains++
	ch := p.ddlOp([]Step{{SQL: alterSQL}})
	ch.planned = true
	return txOp{
		method:           MethodQuery,
		tenant:           tn,
		planned:          true,
		minLatestCatalog: true,
		steps:            []Step{{SQL: sql, PageSize: pageSize}},
		pageWalk: &pageWalk{
			chainID:  p.pageChains,
			backward: true,
			maxPages: 6,
			between:  &ch,
		},
	}
}

// tenantStraddle runs an interactive Transaction (StraddleDisjointWrite) on
// altTenantA for tenant tn across ALTER TABLE altTenantA DROP COLUMN tdk0.
func (p *planner) tenantStraddle(tn string) []txOp {
	const col = "tdk0"
	key := Int64Value(altOwnKeys)
	add := p.ddlOp([]Step{{SQL: "ALTER TABLE " + altTenantA + " ADD COLUMN " + col + " Nullable(INT64)"}})
	add.planned = true
	row := txOp{method: MethodExecuteTx, tenant: tn, planned: true, minLatestCatalog: true, steps: p.markedIn(tn, []Step{
		{SQL: "INSERT INTO " + altTenantA + " (k, w, n, " + col + ") VALUES (?, ?, ?, ?)", Params: []Value{key, p.writer(), Int64Value(startAmount), Int64Value(1)}},
	})}
	drop := p.ddlOp([]Step{{SQL: "ALTER TABLE " + altTenantA + " DROP COLUMN " + col}})
	drop.planned = true
	first := []Step{{SQL: "SELECT k, w FROM " + altTenantA + " WHERE k = ?", Params: []Value{key}}}
	rest := p.markedIn(tn, []Step{{SQL: "UPDATE " + altTenantA + " SET w = ? WHERE k = ?", Params: []Value{p.writer(), key}}})
	tx := txOp{method: MethodTransaction, tenant: tn, planned: true, minLatestCatalog: true, straddle: StraddleDisjointWrite, steps: first, between: &drop, decide: func([]StepResult) ([]Step, bool) { return rest, false }}
	return []txOp{add, row, tx}
}

// crashAlterPlan returns a compact online-DDL worker sequence for crashTxLoad
// covering shared Append-Only DDL, tenanted standard and Append-Only DDL, and
// a DROP COLUMN interactive straddle within a short VFS recording budget.
func (p *planner) crashAlterPlan() []txOp {
	ddl := func(sql string) txOp {
		op := p.ddlOp([]Step{{SQL: sql}})
		op.planned = true
		return op
	}
	ops := []txOp{
		ddl("ALTER TABLE " + altAppend + " ADD COLUMN crash_c Nullable(INT64) DEFAULT 4"),
		ddl("ALTER TABLE " + altTenantA + " ADD COLUMN crash_t Nullable(INT64) DEFAULT 3"),
		ddl("ALTER TABLE " + altTenantAppend + " SET TTL at + INTERVAL '36500 days'"),
	}
	return append(ops, p.straddle(altNames[0], 1)...)
}

// straddle returns the requests of the worker of the changes for the
// transaction of the kind straddleKinds[k] across the DROP COLUMN of
// altStraddled[k] of altA, which has the name a: the change that adds the
// column, the batch that inserts the row of the transaction, and the
// transaction, which sends the change that drops the column after its first
// statements.
func (p *planner) straddle(a string, k int) []txOp {
	col, kind := altStraddled[k], straddleKinds[k]
	key := Int64Value(altOwnKeys + int64(k))
	add := p.ddlOp([]Step{{SQL: "ALTER TABLE " + a + " ADD COLUMN " + col + " Nullable(INT64)"}})
	add.planned = true
	row := txOp{method: MethodExecuteTx, planned: true, minLatestCatalog: true, steps: p.marked([]Step{{SQL: "INSERT INTO " + a + " (k, w, n, " + col + ") VALUES (?, ?, ?, ?)", Params: []Value{key, p.writer(), Int64Value(startAmount), Int64Value(1)}}})}
	drop := p.ddlOp([]Step{{SQL: "ALTER TABLE " + a + " DROP COLUMN " + col}})
	drop.planned = true
	where := " WHERE k = ?"
	readOwn := Step{SQL: "SELECT k, w FROM " + a + where, Params: []Value{key}}
	var first, rest []Step
	switch kind {
	case StraddleReadOnly:
		first = []Step{{SQL: "SELECT k, " + col + " FROM " + a + where, Params: []Value{key}}}
		rest = []Step{readOwn}
	case StraddleDisjointWrite:
		first = []Step{readOwn}
		rest = p.marked([]Step{{SQL: "UPDATE " + a + " SET w = ?" + where, Params: []Value{p.writer(), key}}})
	case StraddleWriteDropped:
		first = []Step{readOwn}
		rest = p.marked([]Step{{SQL: "UPDATE " + a + " SET " + col + " = ?" + where, Params: []Value{Int64Value(2), key}}})
	case StraddleReadDroppedWrite:
		first = []Step{{SQL: "SELECT * FROM " + a + where, Params: []Value{key}}}
		rest = p.marked([]Step{{SQL: "UPDATE " + a + " SET w = ?" + where, Params: []Value{p.writer(), key}}})
	}
	tx := txOp{method: MethodTransaction, planned: true, minLatestCatalog: true, straddle: kind, steps: first, between: &drop, decide: func([]StepResult) ([]Step, bool) { return rest, false }}
	return []txOp{add, row, tx}
}

// partStraddle returns the request of the worker of the changes for the
// change of a part of a column of altTypes, altChild, or altGen by the
// ALTER TABLE statements
// change: a Transaction of the kind StraddleUsedPartWrite with the
// statements used, and inside it a Transaction of the kind
// StraddleUnusedPartWrite with the statements unused. The worker sends the
// statements used, the statements unused, the change, and the inserts of
// the markers of the two, so each statement runs before the change, and
// each Transaction ends after it. Without used, the request is the second
// Transaction alone.
func (p *planner) partStraddle(change []string, used, unused []Step) txOp {
	var steps []Step
	for _, sql := range change {
		steps = append(steps, Step{SQL: sql})
	}
	ch := p.ddlOp(steps)
	ch.planned = true
	tx := func(kind string, steps []Step, between *txOp) txOp {
		rest := p.marked(nil)
		return txOp{method: MethodTransaction, planned: true, minLatestCatalog: true, straddle: kind, steps: steps, between: between, decide: func([]StepResult) ([]Step, bool) { return rest, false }}
	}
	inner := tx(StraddleUnusedPartWrite, unused, &ch)
	if len(used) == 0 {
		return inner
	}
	return tx(StraddleUsedPartWrite, used, &inner)
}

// indexStraddle returns the requests of the worker of the changes for the
// transaction across the DROP INDEX (n) of altA, which has the name b: the
// batch that inserts the row of the transaction, and the transaction, which
// reads the row by its key and writes another column of it, and sends the
// change after its read.
func (p *planner) indexStraddle(b string) []txOp {
	key := Int64Value(altOwnKeys + int64(len(altStraddled)))
	row := txOp{method: MethodExecuteTx, planned: true, minLatestCatalog: true, steps: p.marked([]Step{{SQL: "INSERT INTO " + b + " (k, w, n) VALUES (?, ?, ?)", Params: []Value{key, p.writer(), Int64Value(startAmount)}}})}
	drop := p.ddlOp([]Step{{SQL: "ALTER TABLE " + b + " DROP INDEX (n)"}})
	drop.planned = true
	rest := p.marked([]Step{{SQL: "UPDATE " + b + " SET w = ? WHERE k = ?", Params: []Value{p.writer(), key}}})
	tx := txOp{method: MethodTransaction, planned: true, minLatestCatalog: true, straddle: StraddleIndexDisjointWrite, steps: []Step{{SQL: "SELECT k, w FROM " + b + " WHERE k = ?", Params: []Value{key}}}, between: &drop, decide: func([]StepResult) ([]Step, bool) { return rest, false }}
	return []txOp{row, tx}
}

// altFinalReads returns the Queries that read the tables of the changes
// after the load.
func altFinalReads() []txOp {
	var ops []txOp
	for _, name := range []string{altNames[0], altNames[1], altTypes, altAppend, altParent, altChild, altGen, altTenantA, altTenantAppend, altTenantTypes, altTenantBitmap} {
		ops = append(ops, txOp{method: MethodQuery, steps: []Step{selectAll(name)}})
	}
	return ops
}

// catalogSyncBarrier wraps a Meta DDL op inside a tenanted interactive
// Transaction whose CommitTx forces CatalogSyncer to propagate the committed
// DDL delta to tn's Data Shard before the surrounding straddle resumes.
func (p *planner) catalogSyncBarrier(tn string, ddl *txOp) txOp {
	rest := p.markedIn(tn, nil)
	return txOp{
		method:           MethodTransaction,
		tenant:           tn,
		planned:          true,
		minLatestCatalog: true,
		steps:            []Step{{SQL: "SELECT 1"}},
		between:          ddl,
		decide:           func([]StepResult) ([]Step, bool) { return rest, false },
	}
}

// tenantPartStraddle mirrors partStraddle for tenanted table d_alty on tn's
// Data Shard across asynchronous CatalogSyncer propagation: StraddleUsedPartWrite
// aborts with TX_CONFLICT while StraddleUnusedPartWrite commits cleanly via
// BuildAgain.
func (p *planner) tenantPartStraddle(tn string, change []string, used, unused []Step) txOp {
	var steps []Step
	for _, sql := range change {
		steps = append(steps, Step{SQL: sql})
	}
	ch := p.ddlOp(steps)
	ch.planned = true
	tx := func(kind string, steps []Step, between *txOp) txOp {
		rest := p.markedIn(tn, nil)
		return txOp{
			method:           MethodTransaction,
			tenant:           tn,
			planned:          true,
			minLatestCatalog: true,
			straddle:         kind,
			steps:            steps,
			between:          between,
			decide:           func([]StepResult) ([]Step, bool) { return rest, false },
		}
	}
	inner := tx(StraddleUnusedPartWrite, unused, &ch)
	if len(used) == 0 {
		return inner
	}
	return tx(StraddleUsedPartWrite, used, &inner)
}

// bitmapIndexPageStraddle runs a forward/backward Query pagination walk across
// WHERE b1 = 1 AND b2 = 'hot' ORDER BY k ASC while ALTER TABLE tn_altb DROP
// INDEX (b1) commits mid-walk, verifying fallback to b2 + filter with exact
// row parity.
func (p *planner) bitmapIndexPageStraddle(tn string) txOp {
	return p.pageStraddle(
		tn,
		"SELECT k, w, b1, b2 FROM "+altTenantBitmap+" WHERE b1 = 1 AND b2 = 'hot' ORDER BY k ASC",
		2,
		"ALTER TABLE "+altTenantBitmap+" DROP INDEX (b1)",
	)
}

// bitmapIndexDisjointTxStraddle runs an interactive Transaction on tn's Data
// Shard reading Page 0 via b2 ∩ b3, straddling ALTER TABLE tn_altb DROP INDEX
// (b4) synced to the Data Shard, reading Page 1 on the pinned MVCC snapshot,
// updating u on a disjoint row, and committing cleanly via BuildAgain.
func (p *planner) bitmapIndexDisjointTxStraddle(tn string) txOp {
	q := "SELECT k, w, b2, b3 FROM " + altTenantBitmap + " WHERE b2 = 'hot' AND b3 = 1 ORDER BY k ASC"
	drop := p.ddlOp([]Step{{SQL: "ALTER TABLE " + altTenantBitmap + " DROP INDEX (b4)"}})
	drop.planned = true
	barrier := p.catalogSyncBarrier(tn, &drop)
	mark := p.markedIn(tn, nil)
	return txOp{
		method:           MethodTransaction,
		tenant:           tn,
		planned:          true,
		minLatestCatalog: true,
		straddle:         StraddleIndexDisjointWrite,
		steps:            []Step{{SQL: q, PageSize: 2, PageDir: PageForward}},
		between:          &barrier,
		decide: func(res []StepResult) ([]Step, bool) {
			var more []Step
			if len(res) > 0 && res[0].NextPageToken != "" {
				more = append(more, Step{SQL: q, PageSize: 2, PageToken: res[0].NextPageToken, PageDir: PageForward})
			}
			more = append(more, Step{SQL: "UPDATE " + altTenantBitmap + " SET u = ? WHERE k = ?", Params: []Value{StringValue("bm_disjoint"), Int64Value(altUnusedKey)}})
			more = append(more, mark...)
			return more, false
		},
	}
}

// bitmapIndexScannedTxStraddle opens two interactive Transactions on tn's Data
// Shard that both read Page 0 via b2 ∩ b3, straddle ALTER TABLE tn_altb DROP
// INDEX (b2) synced to the Data Shard, and read Page 1 cleanly on their pinned
// MVCC snapshots: the read-only Transaction commits cleanly (StraddleReadOnly)
// while the writing Transaction aborts with TX_CONFLICT
// (StraddleIndexScannedWrite) because its b2 bitmap read overlaps DROP INDEX
// (b2)'s TableDeleteRange.
func (p *planner) bitmapIndexScannedTxStraddle(tn string) txOp {
	q := "SELECT k, w, b2, b3 FROM " + altTenantBitmap + " WHERE b2 = 'hot' AND b3 = 1 ORDER BY k ASC"
	drop := p.ddlOp([]Step{{SQL: "ALTER TABLE " + altTenantBitmap + " DROP INDEX (b2)"}})
	drop.planned = true
	barrier := p.catalogSyncBarrier(tn, &drop)
	readOnly := txOp{
		method:           MethodTransaction,
		tenant:           tn,
		planned:          true,
		minLatestCatalog: true,
		straddle:         StraddleReadOnly,
		steps:            []Step{{SQL: q, PageSize: 2, PageDir: PageForward}},
		between:          &barrier,
		decide: func(res []StepResult) ([]Step, bool) {
			if len(res) > 0 && res[0].NextPageToken != "" {
				return []Step{{SQL: q, PageSize: 2, PageToken: res[0].NextPageToken, PageDir: PageForward}}, false
			}
			return nil, false
		},
	}
	mark := p.markedIn(tn, nil)
	return txOp{
		method:           MethodTransaction,
		tenant:           tn,
		planned:          true,
		minLatestCatalog: true,
		straddle:         StraddleIndexScannedWrite,
		steps:            []Step{{SQL: q, PageSize: 2, PageDir: PageForward}},
		between:          &readOnly,
		decide: func(res []StepResult) ([]Step, bool) {
			var more []Step
			if len(res) > 0 && res[0].NextPageToken != "" {
				more = append(more, Step{SQL: q, PageSize: 2, PageToken: res[0].NextPageToken, PageDir: PageForward})
			}
			more = append(more, Step{SQL: "UPDATE " + altTenantBitmap + " SET u = ? WHERE k = ?", Params: []Value{StringValue("bm_conflict"), Int64Value(altUsedKey)}})
			more = append(more, mark...)
			return more, false
		},
	}
}
