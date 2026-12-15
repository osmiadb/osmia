package harness

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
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
//     reads a field of, and a TIMESTAMP. The workers update rows, which
//     computes the generated column, write the TIMESTAMP with a string,
//     and insert rows with a Struct of a shape that the changes give it at
//     some time. ALTER TABLE adds a field to the Struct, which changes the
//     type of a column that the generated column reads, and makes the
//     TIMESTAMP allow NULL.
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
	altParent       = "altp"
	altChild        = "altr"
	altGen          = "altq"
	altTenantA      = tenantTablePrefix + "_alta"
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
	createAltA            = "CREATE TABLE alta (k INT64, w STRING, n INT64, u Nullable(STRING), PRIMARY KEY (k), INDEX (n), CONSTRAINT alta_ck CHECK (n > -1000000000), CONSTRAINT alta_u UNIQUE (u))"
	createAltB            = "CREATE TABLE " + altTypes + " (k INT64, w STRING, p DECIMAL(10, 2), s Struct(a INT64, b Nullable(STRING)), g Nullable(INT64) AS (k * 10) STORED, v Nullable(STRING) DEFAULT 'x', u Nullable(STRING), PRIMARY KEY (k), CONSTRAINT alty_ck CHECK (k >= 0))"
	createAltP            = "CREATE TABLE " + altParent + " (k INT64, w STRING, PRIMARY KEY (k))"
	createAltR            = "CREATE TABLE " + altChild + " (k INT64, p Nullable(INT64), q Nullable(INT64), PRIMARY KEY (k), INDEX (p), INDEX (q), LINK pl (p) TO " + altParent + " ENFORCED, LINK ql (q) TO " + altParent + " ENFORCED)"
	createAltQ            = "CREATE TABLE " + altGen + " (k INT64, s Struct(a INT64, b Nullable(STRING)), j Nullable(STRING) AS (s.b) STORED, t TIMESTAMP, u Nullable(STRING), PRIMARY KEY (k))"
	createAltTenantA      = "CREATE TABLE " + altTenantA + " (g h_tenant, k INT64, w STRING, n INT64, u Nullable(STRING), PRIMARY KEY (k), INDEX (n), CONSTRAINT tn_alta_ck CHECK (n > -1000000000), CONSTRAINT tn_alta_u UNIQUE (u)) TENANT KEY (g)"
	createAltTenantTypes  = "CREATE TABLE " + altTenantTypes + " (g h_tenant, k INT64, w STRING, p DECIMAL(10, 2), s Struct(a INT64, b Nullable(STRING)), gen Nullable(INT64) AS (k * 10) STORED, v Nullable(STRING) DEFAULT 'x', u Nullable(STRING), PRIMARY KEY (k), CONSTRAINT d_alty_ck CHECK (k >= 0)) TENANT KEY (g)"
	createAltTenantBitmap = "CREATE TABLE " + altTenantBitmap + " (g h_tenant, k INT64, w STRING, u Nullable(STRING), b1 INT64, b2 STRING, b3 INT64, b4 STRING, PRIMARY KEY (k), INDEX (b1), INDEX (b2), INDEX (b3), INDEX (b4)) TENANT KEY (g)"
)

// altTime is the time that a write of the TIMESTAMP t of altGen gives as a
// string, which takes the type of the column.
const altTime = "'2026-01-15T09:00:00+09:00'"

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
	// StraddleAddColumnWrite reads the events of a Stream, and emits an
	// event without a column that ADD COLUMN added across it.
	StraddleAddColumnWrite = "add_column_write"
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

// alterCreateSteps returns the statements of the setup that create the
// tables of the changes.
func alterCreateSteps() []Step {
	return []Step{
		{SQL: createAltA}, {SQL: createAltB},
		{SQL: createAltP}, {SQL: createAltR}, {SQL: createAltQ},
		{SQL: createTenantType},
		{SQL: createAltTenantA}, {SQL: createAltTenantTypes}, {SQL: createAltTenantBitmap},
		{SQL: createAltEvLink}, {SQL: createAltEvStream}, {SQL: createAltEvTenant},
		{SQL: createAltEvQueue}, {SQL: createAltEvTenantQueue}, {SQL: createAltEvCap}, {SQL: createAltEvCapQueue},
	}
}

// alterTenantSetupSteps returns the statements of the setup that insert the
// initial rows of the tenanted online-DDL tables (altTenantA, altTenantTypes,
// and altTenantBitmap) for one tenant.
func (p *planner) alterTenantSetupSteps(rng *rand.Rand) []Step {
	var tuples []string
	var params []Value
	for k := range altHot {
		tuples = append(tuples, "("+paramMarks(len(params), 3)+")")
		params = append(params, Int64Value(int64(k)), p.writer(), Int64Value(startAmount))
	}
	return []Step{
		{SQL: "INSERT INTO " + altTenantA + " (k, w, n) VALUES " + strings.Join(tuples, ", "), Params: params},
		p.altTenantTypesInsert(rng, []int64{0, 1}, altStructStart),
		p.altTenantBitmapInsert([]int64{0, 1}, 1, "hot", 1, "tag"),
	}
}

// alterSetupSteps returns the statements of the setup that insert the rows
// of the tables of the changes: a row at each hot key of altA, and of
// altTypes and altGen with the rows altUsedKey and altUnusedKey, three rows
// of altParent, and the rows of altChild at its hot keys, which name them,
// and at altUsedKey and altUnusedKey.
func (p *planner) alterSetupSteps(rng *rand.Rand) []Step {
	var tuples []string
	var params []Value
	for k := range altHot {
		tuples = append(tuples, "("+paramMarks(len(params), 3)+")")
		params = append(params, Int64Value(int64(k)), p.writer(), Int64Value(startAmount))
	}
	steps := []Step{{SQL: "INSERT INTO " + altNames[0] + " (k, w, n) VALUES " + strings.Join(tuples, ", "), Params: params}}
	steps = append(steps, p.altTypesInsert(rng, []int64{0, 1, altUsedKey, altUnusedKey}, altStructStart))
	steps = append(steps,
		Step{SQL: "INSERT INTO " + altParent + " (k, w) VALUES (0, $p1), (1, $p2), (2, $p3)", Params: []Value{p.writer(), p.writer(), p.writer()}},
		Step{SQL: "INSERT INTO " + altChild + " (k, p, q) VALUES (0, 0, 1), (1, 1, NULL), ($p1, 0, NULL), ($p2, 0, NULL)", Params: []Value{Int64Value(altUsedKey), Int64Value(altUnusedKey)}},
		p.altGenInsert(rng, []int64{0, 1, altUsedKey, altUnusedKey}, altStructStart),
		Step{SQL: "INSERT INTO " + altEvLink + " (k, w) VALUES (0, $p1), (1, $p2), (2, $p3)", Params: []Value{p.writer(), p.writer(), p.writer()}},
	)
	return steps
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
		tuples = append(tuples, "("+paramMarks(len(params), len(cols))+")")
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
		tuples = append(tuples, "("+paramMarks(len(params), len(cols))+")")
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
		tuples = append(tuples, "("+paramMarks(len(params), 7)+")")
		params = append(params, Int64Value(k), p.writer(), StringValue(fmt.Sprintf("bu%d", k)), Int64Value(b1), StringValue(b2), Int64Value(b3), StringValue(b4))
	}
	return Step{SQL: "INSERT INTO " + altTenantBitmap + " (k, w, u, b1, b2, b3, b4) VALUES " + strings.Join(tuples, ", "), Params: params}
}

// altGenInsert returns an INSERT of rows at the keys of altGen, with a
// Struct of the shape shape, altStructStart or altStructAdded, and with
// altTime as t.
func (p *planner) altGenInsert(rng *rand.Rand, keys []int64, shape int) Step {
	var tuples []string
	var params []Value
	for _, k := range keys {
		tuples = append(tuples, "("+paramMarks(len(params), 2)+", "+altTime+", "+mark(len(params)+2)+")")
		a, b := Int64Value(int64(rng.IntN(100))), StringValue(fmt.Sprintf("q%d", k))
		s := StructValue(a, b)
		if shape == altStructAdded {
			s = StructValue(a, b, NullValue())
		}
		params = append(params, Int64Value(k), s, StringValue(fmt.Sprintf("u%d", k)))
	}
	return Step{SQL: "INSERT INTO " + altGen + " (k, s, t, u) VALUES " + strings.Join(tuples, ", "), Params: params}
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
	case 6:
		return p.altEventsOp(rng)
	}
	name := altNames[rng.IntN(len(altNames))]
	hot := func() Value { return Int64Value(int64(rng.IntN(altHot))) }
	var steps []Step
	switch k := rng.IntN(100); {
	case k < 12:
		steps = []Step{{SQL: "INSERT INTO " + name + " (k, w, n) VALUES ($p1, $p2, $p3)", Params: []Value{Int64Value(uniqueKeys + (p.markers+1)*rowsPerBatch), p.writer(), Int64Value(startAmount)}}}
	case k < 24:
		steps = []Step{{SQL: "UPDATE " + name + " SET n = n + $p1, w = $p2 WHERE k = $p3", Params: []Value{Int64Value(int64(rng.IntN(11) - 5)), p.writer(), hot()}}}
	case k < 30:
		col := altAdded
		if rng.IntN(2) == 0 {
			col = altRenamed
		}
		steps = []Step{{SQL: "UPDATE " + name + " SET " + col + " = $p1, w = $p2 WHERE k = $p3", Params: []Value{Int64Value(int64(rng.IntN(100))), p.writer(), hot()}}}
	case k < 36:
		lo := int64(rng.IntN(altHot))
		steps = []Step{
			{SQL: "SELECT k, w, n FROM " + name + " WHERE k >= $p1 AND k < $p2", Params: []Value{Int64Value(lo), Int64Value(lo + 2)}},
			{SQL: "UPDATE " + name + " SET n = n + 1, w = $p1 WHERE k = $p2", Params: []Value{p.writer(), Int64Value(lo)}},
		}
	case k < 39:
		steps = []Step{{SQL: "DELETE FROM " + name + " WHERE k = $p1", Params: []Value{hot()}}}
	case k < 42:
		steps = []Step{{SQL: "INSERT INTO " + name + " (k, w, n, " + altDefault + ") VALUES ($p1, $p2, $p3, $p4)", Params: []Value{Int64Value(uniqueKeys + (p.markers+1)*rowsPerBatch), p.writer(), Int64Value(startAmount), Int64Value(int64(rng.IntN(100)))}}}
	case k < 74:
		return txOp{method: MethodQuery, steps: []Step{selectAll(name)}}
	case k < 78:
		return txOp{method: MethodQuery, steps: []Step{{SQL: "SELECT k, n FROM " + name + " WHERE n = $p1", Params: []Value{Int64Value(startAmount)}}}}
	case k < 84:
		return txOp{method: MethodExecuteTx, steps: []Step{{SQL: "SELECT * FROM " + name + " WHERE k >= $p1 AND k < $p2", Params: []Value{Int64Value(0), Int64Value(altHot)}}}}
	default:
		return txOp{method: MethodQuery, steps: []Step{selectAll(altTypes)}}
	}
	return p.altMode(rng, txOp{method: MethodExecuteTx, steps: p.marked(steps)})
}

// altPartsOpOneIn says how often a request of a worker on the tables of
// the changes writes altTypes (2), altChild (1), altGen (1), tenanted
// alter tables (2), and the Streams and the Queues of the changes (1), out
// of altPartsOpOneIn.
const altPartsOpOneIn = 10

// altTenantOp returns a concurrent tenanted write/read or a CROSS TENANT
// scatter-gather Query read on altTenantA while online DDL runs on it.
func (p *planner) altTenantOp(rng *rand.Rand) txOp {
	tn := p.tenants[rng.IntN(len(p.tenants))]
	hot := func() Value { return Int64Value(int64(rng.IntN(altHot))) }
	switch k := rng.IntN(100); {
	case k < 14:
		steps := []Step{{SQL: "INSERT INTO " + altTenantA + " (k, w, n) VALUES ($p1, $p2, $p3)", Params: []Value{Int64Value(uniqueKeys + (p.markers+1)*rowsPerBatch), p.writer(), Int64Value(startAmount)}}}
		return p.altMode(rng, txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, steps)})
	case k < 28:
		steps := []Step{{SQL: "UPDATE " + altTenantA + " SET n = n + $p1, w = $p2 WHERE k = $p3", Params: []Value{Int64Value(int64(rng.IntN(11) - 5)), p.writer(), hot()}}}
		return p.altMode(rng, txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, steps)})
	case k < 36:
		col := altAdded
		if rng.IntN(2) == 0 {
			col = altRenamed
		}
		steps := []Step{{SQL: "UPDATE " + altTenantA + " SET " + col + " = $p1, w = $p2 WHERE k = $p3", Params: []Value{Int64Value(int64(rng.IntN(100))), p.writer(), hot()}}}
		return p.altMode(rng, txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, steps)})
	case k < 42:
		steps := []Step{{SQL: "DELETE FROM " + altTenantA + " WHERE k = $p1", Params: []Value{hot()}}}
		return p.altMode(rng, txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, steps)})
	case k < 72:
		return txOp{method: MethodQuery, tenant: tn, steps: []Step{{SQL: "SELECT k, w, n FROM " + altTenantA + " WHERE n >= $p1 ORDER BY k", Params: []Value{Int64Value(startAmount - 20)}}}}
	case k < 80:
		return txOp{method: MethodQuery, steps: []Step{{SQL: "CROSS TENANT SELECT g, k, w, n FROM " + altTenantA + " WHERE n >= $p1 ORDER BY g, k", Params: []Value{Int64Value(startAmount - 20)}}}}
	default:
		return txOp{method: MethodQuery, steps: []Step{{SQL: "CROSS TENANT SELECT g, count(*) AS c, sum(n) AS s FROM " + altTenantA + " GROUP BY g ORDER BY g"}}}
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
		steps = []Step{{SQL: "UPDATE " + altTypes + " SET u = $p1, w = $p2 WHERE k = $p3", Params: []Value{u, p.writer(), hot}}}
	case 2:
		steps = []Step{{SQL: "UPDATE " + altTypes + " SET p = p + 1 WHERE k = $p1", Params: []Value{hot}}}
	default:
		steps = []Step{
			{SQL: "SELECT k, s FROM " + altTypes + " WHERE k = $p1", Params: []Value{hot}},
			{SQL: "UPDATE " + altTypes + " SET u = $p1 WHERE k = $p2", Params: []Value{u, hot}},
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
	steps := []Step{{SQL: "UPDATE " + altChild + " SET p = $p1 WHERE k = $p2", Params: []Value{parent, Int64Value(int64(rng.IntN(altPartsHot)))}}}
	if rng.IntN(2) == 0 {
		steps = []Step{{SQL: "INSERT INTO " + altChild + " (k, p) VALUES ($p1, $p2)", Params: []Value{Int64Value(uniqueKeys + (p.markers+1)*rowsPerBatch), parent}}}
	}
	return p.altMode(rng, txOp{method: MethodExecuteTx, steps: p.marked(steps)})
}

// altGenOp returns a request of a worker that writes altGen, which reads
// its random numbers from rng: an update of u of a hot row, which computes
// j from s; an update of t of a hot row with altTime; or an insert of
// a row at a key of the batch alone with a Struct of one of the shapes of
// s, and with altTime.
func (p *planner) altGenOp(rng *rand.Rand) txOp {
	hot := Int64Value(int64(rng.IntN(altPartsHot)))
	var steps []Step
	switch rng.IntN(3) {
	case 0:
		steps = []Step{{SQL: "UPDATE " + altGen + " SET u = $p1 WHERE k = $p2", Params: []Value{StringValue(fmt.Sprintf("u%d", rng.IntN(100))), hot}}}
	case 1:
		steps = []Step{{SQL: "UPDATE " + altGen + " SET t = " + altTime + " WHERE k = $p1", Params: []Value{hot}}}
	default:
		steps = []Step{p.altGenInsert(rng, []int64{uniqueKeys + (p.markers+1)*rowsPerBatch}, rng.IntN(2))}
	}
	return p.altMode(rng, txOp{method: MethodExecuteTx, steps: p.marked(steps)})
}

// altMode returns op, a batch with a marker, as a batch, or, in about one in
// four, as a Transaction with its statements, which ends with RollbackTx in
// about one in rollbackOneIn.
func (p *planner) altMode(rng *rand.Rand, op txOp) txOp {
	if rng.IntN(4) == 0 {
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
	a := altNames[0]
	// altA: columns that a change adds, and the transactions across a DROP
	// COLUMN.
	addDefault := ""
	if rng.IntN(2) == 0 {
		addDefault = " DEFAULT 3"
	}
	own := Int64Value(altOwnKeys + int64(len(altStraddled)) + 1)
	dml(txOp{method: MethodExecuteTx, steps: p.marked([]Step{{SQL: "INSERT INTO " + a + " (k, w, n) VALUES ($p1, $p2, $p3)", Params: []Value{own, p.writer(), Int64Value(startAmount)}}})})
	ddl("ALTER TABLE " + a + " ADD COLUMN " + altAdded + " Nullable(INT64)" + addDefault)
	dml(txOp{method: MethodExecuteTx, steps: p.marked([]Step{{SQL: "UPDATE " + a + " SET " + altAdded + " = $p1, w = $p2 WHERE k = $p3", Params: []Value{Int64Value(9), p.writer(), own}}})})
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
	setU := Step{SQL: "UPDATE " + altTypes + " SET u = $p1 WHERE k = $p2", Params: []Value{StringValue("su"), unused}}
	readS := Step{SQL: "SELECT k, s FROM " + altTypes + " WHERE k = $p1", Params: []Value{used}}
	ops = append(ops, p.partStraddle([]string{"ALTER TABLE " + altTypes + " ALTER COLUMN p SET DATA TYPE DECIMAL(12, 2)", "ALTER TABLE " + altTypes + " ALTER COLUMN w SET DATA TYPE Nullable(STRING)"},
		[]Step{{SQL: "UPDATE " + altTypes + " SET p = p + 1 WHERE k = $p1", Params: []Value{used}}}, []Step{setU}))
	ops = append(ops, p.partStraddle([]string{"ALTER TABLE " + altTypes + " ALTER COLUMN s ADD FIELD c Nullable(INT64)"}, []Step{readS}, []Step{setU}))
	dml(txOp{method: MethodExecuteTx, steps: p.marked([]Step{
		p.altTypesInsert(rng, []int64{3}, altStructAdded),
		{SQL: "UPDATE " + altTypes + " SET w = NULL, p = p + 1 WHERE k = $p1", Params: []Value{Int64Value(0)}},
	})})
	ops = append(ops, p.partStraddle([]string{"ALTER TABLE " + altTypes + " ALTER COLUMN s RENAME FIELD b TO bb"}, []Step{readS}, []Step{setU}))
	ops = append(ops, p.partStraddle([]string{"ALTER TABLE " + altTypes + " ALTER COLUMN s DROP FIELD a"}, []Step{readS}, []Step{setU}))
	ops = append(ops, p.partStraddle([]string{"ALTER TABLE " + altTypes + " ALTER COLUMN g DROP EXPRESSION"},
		[]Step{{SQL: "UPDATE " + altTypes + " SET u = $p1 WHERE k = $p2", Params: []Value{StringValue("g"), used}}},
		[]Step{{SQL: "SELECT k, g FROM " + altTypes + " WHERE k = $p1", Params: []Value{unused}}}))
	ops = append(ops, p.partStraddle([]string{"ALTER TABLE " + altTypes + " ALTER COLUMN v SET DEFAULT 'y'"}, []Step{insert(altStructDropped)}, []Step{insert(altStructDropped, "v")}))
	dml(txOp{method: MethodExecuteTx, steps: p.marked([]Step{p.altTypesInsert(rng, []int64{4}, altStructDropped)})})
	ops = append(ops, p.partStraddle([]string{"ALTER TABLE " + altTypes + " ALTER COLUMN v DROP DEFAULT", "ALTER TABLE " + altTypes + " DROP CONSTRAINT alty_ck"}, []Step{insert(altStructDropped)}, []Step{setU}))
	ops = append(ops, p.partStraddle([]string{"ALTER TABLE " + altTypes + " DROP COLUMN bn"}, nil, []Step{insert(altStructDropped)}))
	dml(txOp{method: MethodExecuteTx, steps: p.marked([]Step{p.altTypesInsert(rng, []int64{5}, altStructDropped)})})
	// altChild: the links that a change takes away.
	ops = append(ops, p.partStraddle([]string{"ALTER TABLE " + altChild + " DROP LINK pl"},
		[]Step{{SQL: "UPDATE " + altChild + " SET p = 2 WHERE k = $p1", Params: []Value{used}}},
		[]Step{{SQL: "UPDATE " + altChild + " SET q = 2 WHERE k = $p1", Params: []Value{unused}}}))
	dml(txOp{method: MethodExecuteTx, steps: p.marked([]Step{{SQL: "INSERT INTO " + altChild + " (k, p, q) VALUES (2, 99, 2)"}})})
	ddl("ALTER TABLE "+altChild+" DROP LINK ql", "ALTER TABLE "+altChild+" DROP COLUMN q")
	dml(txOp{method: MethodExecuteTx, steps: p.marked([]Step{{SQL: "DELETE FROM " + altParent + " WHERE k = 1"}})})
	// altGen: the type of the Struct that the generated column reads, and the
	// type of the TIMESTAMP.
	ops = append(ops, p.partStraddle([]string{"ALTER TABLE " + altGen + " ALTER COLUMN s ADD FIELD c Nullable(INT64)"},
		[]Step{{SQL: "UPDATE " + altGen + " SET u = 'j' WHERE k = $p1", Params: []Value{used}}},
		[]Step{{SQL: "SELECT k, u FROM " + altGen + " WHERE k = $p1", Params: []Value{unused}}}))
	ops = append(ops, p.partStraddle([]string{"ALTER TABLE " + altGen + " ALTER COLUMN t SET DATA TYPE Nullable(TIMESTAMP)"},
		[]Step{{SQL: "UPDATE " + altGen + " SET t = " + altTime + " WHERE k = $p1", Params: []Value{used}}},
		[]Step{{SQL: "UPDATE " + altGen + " SET u = 'z' WHERE k = $p1", Params: []Value{unused}}}))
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
	// Tenanted standard table (altTenantA) online DDL, straddling page_token
	// walks, and tenanted DROP COLUMN straddle on a dedicated tenant across a
	// Data Shard.
	tn := altOwnTenant
	var tnTuples []string
	var tnParams []Value
	for k := range altHot {
		tnTuples = append(tnTuples, "("+paramMarks(len(tnParams), 3)+")")
		tnParams = append(tnParams, Int64Value(int64(k)), p.writer(), Int64Value(startAmount))
	}
	dml(txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, []Step{
		{SQL: "INSERT INTO " + altTenantA + " (k, w, n) VALUES " + strings.Join(tnTuples, ", "), Params: tnParams},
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
	tnSetU := Step{SQL: "UPDATE " + altTenantTypes + " SET u = $p1 WHERE k = $p2", Params: []Value{StringValue("tsu"), unused}}
	tnReadS := Step{SQL: "SELECT k, s FROM " + altTenantTypes + " WHERE k = $p1", Params: []Value{used}}
	ops = append(ops, p.tenantPartStraddle(tn,
		[]string{"ALTER TABLE " + altTenantTypes + " ALTER COLUMN p SET DATA TYPE DECIMAL(12, 2)", "ALTER TABLE " + altTenantTypes + " ALTER COLUMN w SET DATA TYPE Nullable(STRING)"},
		[]Step{{SQL: "UPDATE " + altTenantTypes + " SET p = p + 1 WHERE k = $p1", Params: []Value{used}}},
		[]Step{tnSetU},
	))
	ops = append(ops, p.tenantPartStraddle(tn,
		[]string{"ALTER TABLE " + altTenantTypes + " ALTER COLUMN s ADD FIELD c Nullable(INT64)"},
		[]Step{tnReadS},
		[]Step{tnSetU},
	))
	dml(txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, []Step{
		p.altTenantTypesInsert(rng, []int64{8}, altStructAdded),
		{SQL: "UPDATE " + altTenantTypes + " SET w = NULL, p = p + 1 WHERE k = $p1", Params: []Value{Int64Value(0)}},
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
		[]Step{{SQL: "UPDATE " + altTenantTypes + " SET u = $p1 WHERE k = $p2", Params: []Value{StringValue("tg"), used}}},
		[]Step{{SQL: "SELECT k, gen FROM " + altTenantTypes + " WHERE k = $p1", Params: []Value{unused}}},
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
		"CREATE TABLE alt_nom_c (id INT64, pid Nullable(INT64), note STRING, PRIMARY KEY (id), INDEX (pid), LINK p (pid) TO alt_nom_p ENFORCED)",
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
		"CREATE TABLE alt_cp_c (id INT64, a Nullable(INT64), b Nullable(INT64), w STRING, PRIMARY KEY (id), INDEX (a), INDEX (b))",
		"ALTER TABLE alt_cp_c ADD LINK cl (a, b) TO alt_cp_p ENFORCED",
	)
	dml(txOp{method: MethodExecuteTx, steps: p.marked([]Step{
		{SQL: "INSERT INTO alt_cp_p (a, b, w) VALUES (10, 20, $p1)", Params: []Value{p.writer()}},
		{SQL: "INSERT INTO alt_cp_c (id, a, b, w) VALUES (1, 10, NULL, $p1), (2, 10, 20, $p2)", Params: []Value{p.writer(), p.writer()}},
	})})
	badAddLink := p.ddlOp([]Step{{SQL: "ALTER TABLE alt_cp_c ADD LINK cl2 (a, b) TO alt_cp_p ENFORCED"}})
	badAddLink.planned, badAddLink.probe, badAddLink.failsWith = true, true, reasons.InvalidRequest.Reason()
	ops = append(ops, badAddLink)
	ddl("ALTER TABLE alt_cp_c DROP LINK cl")
	dml(txOp{method: MethodExecuteTx, steps: p.marked([]Step{
		{SQL: "DELETE FROM alt_cp_p WHERE a = 10 AND b = 20"},
	})})
	ddl("DROP TABLE alt_cp_c", "DROP TABLE alt_cp_p")

	ops = append(ops, p.eventsPlan()...)

	// Planned Shard 0 SHARED OCC straddle: tenanted interactive Transaction
	// reads sh_cfg (k = shCfgStraddleKey), Shard 0 updates sh_cfg mid-transaction,
	// tenanted write hits TX_CONFLICT, followed by retry and TX-4 Query check.
	updShared := txOp{
		method:           MethodExecuteTx,
		planned:          true,
		minLatestCatalog: true,
		steps: p.marked([]Step{{
			SQL:    "UPDATE " + shCfgTable + " SET v = v + 1, tag = $p1, w = $p2 WHERE k = $p3",
			Params: []Value{StringValue("straddle"), p.writer(), Int64Value(shCfgStraddleKey)},
		}}),
	}
	conflictOutKey := p.newKey(0)
	conflictRest := p.markedIn(tn, []Step{{
		SQL:    "INSERT INTO " + tnShOutTable + " (k, cfg_k, seen_v, w) VALUES ($p1, $p2, $p3, $p4)",
		Params: []Value{conflictOutKey, Int64Value(shCfgStraddleKey), Int64Value(100), p.writer()},
	}})
	ops = append(ops, txOp{
		method:           MethodTransaction,
		tenant:           tn,
		planned:          true,
		minLatestCatalog: true,
		failsWith:        reasons.TxConflict.Reason(),
		steps:            []Step{{SQL: "SELECT k, v, tag FROM " + shCfgTable + " WHERE k = $p1", Params: []Value{Int64Value(shCfgStraddleKey)}}},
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
		{SQL: "SELECT k, v, tag FROM " + shCfgTable + " WHERE k = $p1", Params: []Value{Int64Value(shCfgStraddleKey)}},
		{
			SQL:    "INSERT INTO " + tnShOutTable + " (k, cfg_k, seen_v, w) SELECT $p1, k, v, $p2 FROM " + shCfgTable + " WHERE k = $p3",
			Params: []Value{p.newKey(0), p.writer(), Int64Value(shCfgStraddleKey)},
		},
	})})
	ops = append(ops, txOp{
		method:           MethodQuery,
		tenant:           tn,
		planned:          true,
		minLatestCatalog: true,
		steps:            []Step{{SQL: "SELECT k, v, tag FROM " + shCfgTable + " WHERE k = $p1", Params: []Value{Int64Value(shCfgStraddleKey)}}},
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
		{SQL: "INSERT INTO " + altTenantA + " (k, w, n, " + col + ") VALUES ($p1, $p2, $p3, $p4)", Params: []Value{key, p.writer(), Int64Value(startAmount), Int64Value(1)}},
	})}
	drop := p.ddlOp([]Step{{SQL: "ALTER TABLE " + altTenantA + " DROP COLUMN " + col}})
	drop.planned = true
	first := []Step{{SQL: "SELECT k, w FROM " + altTenantA + " WHERE k = $p1", Params: []Value{key}}}
	rest := p.markedIn(tn, []Step{{SQL: "UPDATE " + altTenantA + " SET w = $p1 WHERE k = $p2", Params: []Value{p.writer(), key}}})
	tx := txOp{method: MethodTransaction, tenant: tn, planned: true, minLatestCatalog: true, straddle: StraddleDisjointWrite, steps: first, between: &drop, decide: func([]StepResult) ([]Step, bool) { return rest, false }}
	return []txOp{add, row, tx}
}

// crashAlterPlan returns a compact online-DDL worker sequence for crashTxLoad
// covering tenanted standard DDL and a DROP COLUMN interactive straddle
// within a short VFS recording budget.
func (p *planner) crashAlterPlan() []txOp {
	ddl := func(sql string) txOp {
		op := p.ddlOp([]Step{{SQL: sql}})
		op.planned = true
		return op
	}
	ops := []txOp{
		ddl("ALTER TABLE " + altTenantA + " ADD COLUMN crash_t Nullable(INT64) DEFAULT 3"),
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
	row := txOp{method: MethodExecuteTx, planned: true, minLatestCatalog: true, steps: p.marked([]Step{{SQL: "INSERT INTO " + a + " (k, w, n, " + col + ") VALUES ($p1, $p2, $p3, $p4)", Params: []Value{key, p.writer(), Int64Value(startAmount), Int64Value(1)}}})}
	drop := p.ddlOp([]Step{{SQL: "ALTER TABLE " + a + " DROP COLUMN " + col}})
	drop.planned = true
	// where names the row of the key, which is the parameter at the index
	// i of the Params of its statement.
	where := func(i int) string { return " WHERE k = " + mark(i) }
	readOwn := Step{SQL: "SELECT k, w FROM " + a + where(0), Params: []Value{key}}
	var first, rest []Step
	switch kind {
	case StraddleReadOnly:
		first = []Step{{SQL: "SELECT k, " + col + " FROM " + a + where(0), Params: []Value{key}}}
		rest = []Step{readOwn}
	case StraddleDisjointWrite:
		first = []Step{readOwn}
		rest = p.marked([]Step{{SQL: "UPDATE " + a + " SET w = $p1" + where(1), Params: []Value{p.writer(), key}}})
	case StraddleWriteDropped:
		first = []Step{readOwn}
		rest = p.marked([]Step{{SQL: "UPDATE " + a + " SET " + col + " = $p1" + where(1), Params: []Value{Int64Value(2), key}}})
	case StraddleReadDroppedWrite:
		first = []Step{{SQL: "SELECT * FROM " + a + where(0), Params: []Value{key}}}
		rest = p.marked([]Step{{SQL: "UPDATE " + a + " SET w = $p1" + where(1), Params: []Value{p.writer(), key}}})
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
	row := txOp{method: MethodExecuteTx, planned: true, minLatestCatalog: true, steps: p.marked([]Step{{SQL: "INSERT INTO " + b + " (k, w, n) VALUES ($p1, $p2, $p3)", Params: []Value{key, p.writer(), Int64Value(startAmount)}}})}
	drop := p.ddlOp([]Step{{SQL: "ALTER TABLE " + b + " DROP INDEX (n)"}})
	drop.planned = true
	rest := p.marked([]Step{{SQL: "UPDATE " + b + " SET w = $p1 WHERE k = $p2", Params: []Value{p.writer(), key}}})
	tx := txOp{method: MethodTransaction, planned: true, minLatestCatalog: true, straddle: StraddleIndexDisjointWrite, steps: []Step{{SQL: "SELECT k, w FROM " + b + " WHERE k = $p1", Params: []Value{key}}}, between: &drop, decide: func([]StepResult) ([]Step, bool) { return rest, false }}
	return []txOp{row, tx}
}

// altFinalReads returns the Queries that read the tables of the changes
// after the load, with CROSS TENANT for the tables with a tenant column.
func altFinalReads() []txOp {
	var ops []txOp
	for _, name := range []string{altNames[0], altNames[1], altTypes, altParent, altChild, altGen} {
		ops = append(ops, txOp{method: MethodQuery, steps: []Step{selectAll(name)}})
	}
	for _, name := range []string{altTenantA, altTenantTypes, altTenantBitmap} {
		ops = append(ops, txOp{method: MethodQuery, steps: []Step{{SQL: "CROSS TENANT " + selectAll(name).SQL}}})
	}
	ops = append(ops, txOp{method: MethodQuery, steps: []Step{selectAll(altEvLink)}})
	for _, sql := range altEventsFinalReads {
		ops = append(ops, txOp{method: MethodQuery, steps: []Step{{SQL: sql}}})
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
			more = append(more, Step{SQL: "UPDATE " + altTenantBitmap + " SET u = $p1 WHERE k = $p2", Params: []Value{StringValue("bm_disjoint"), Int64Value(altUnusedKey)}})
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
			more = append(more, Step{SQL: "UPDATE " + altTenantBitmap + " SET u = $p1 WHERE k = $p2", Params: []Value{StringValue("bm_conflict"), Int64Value(altUsedKey)}})
			more = append(more, mark...)
			return more, false
		},
	}
}

// periodValue returns the INTERVAL of the period d, a parameter of VISIBLE
// AFTER.
func periodValue(d time.Duration) Value {
	iv, _ := timeval.IntervalFromMicros(d.Microseconds())
	return IntervalValue(iv)
}

// The Streams and the Queues of the changes, whose definitions ALTER STREAM
// and ALTER QUEUE change while the workers emit to them and read them
// (alterexec.go). Their names begin with altEventsPrefix:
//
//   - altEvStream is a Stream without TENANT KEY with a Struct, a DECIMAL,
//     a generated column, a column with a DEFAULT, a CHECK constraint, and a
//     LINK to altEvLink. The workers emit events of the columns k and w to
//     it, now and VISIBLE AFTER altEventsLater, and read it and its
//     scheduled events. The worker of the changes adds columns with a
//     constant DEFAULT, with none, and with the DEFAULT NOW(), which it
//     drops in the same batch, renames a column and the Stream, changes the
//     fields of the Struct, the type of the DECIMAL, the DEFAULT, and the
//     generated column, adds and drops links, drops the CHECK constraint,
//     adds a column with a CHECK constraint on it in one batch, changes the
//     settings, and sends the changes that the rules forbid, which fail.
//     Interactive transactions run across its changes, as across the
//     changes of the tables.
//   - altEvTenant is a Stream with TENANT KEY, which the workers emit to in
//     the tenants of the load, and whose tenant column the forbidden
//     changes name.
//   - altEvQueue and altEvTenantQueue are a Queue without TENANT KEY and
//     one with it. Their events are scheduled: no event becomes visible in
//     a run, so none waits for a delivery, and scheduled_events() reads
//     them through the changes.
//   - altEvCap and altEvCapQueue are a Stream with TENANT KEY and a Queue
//     whose limits the worker of the changes lowers below the bytes of their
//     events. An EMIT then fails with TENANT_QUOTA_EXCEEDED or BUFFER_FULL
//     while on_full is 'REJECT', and deletes the oldest events after
//     on_full becomes 'DROP_OLDEST'.
const (
	altEvLink        = "alt_lnk"
	altEvStream      = "alt_ev_s"
	altEvStreamR     = "alt_ev_s2"
	altEvTenant      = "alt_ev_t"
	altEvQueue       = "alt_ev_q"
	altEvQueueR      = "alt_ev_q2"
	altEvTenantQueue = "alt_ev_qt"
	altEvCap         = "alt_ev_cap"
	altEvCapQueue    = "alt_ev_capq"
)

// The statements that create the table that the links of the events name,
// and the Streams and the Queues of the changes.
const (
	createAltEvLink        = "CREATE TABLE " + altEvLink + " (k INT64, w STRING, PRIMARY KEY (k))"
	createAltEvStream      = "CREATE STREAM " + altEvStream + " (k INT64, w STRING, s Nullable(Struct(a INT64, b Nullable(STRING))), p Nullable(DECIMAL(10, 2)), gx Nullable(INT64) AS (k * 10) STORED, v Nullable(STRING) DEFAULT 'x', lk Nullable(INT64), CONSTRAINT alt_ev_s_ck CHECK (k >= 0), LINK el (lk) TO " + altEvLink + ") WITH (max_size = '64 MiB')"
	createAltEvTenant      = "CREATE STREAM " + altEvTenant + " (g h_tenant, k INT64, w STRING, v Nullable(STRING) DEFAULT 'x') TENANT KEY (g) WITH (max_size_per_tenant = '16 MiB')"
	createAltEvQueue       = "CREATE QUEUE " + altEvQueue + " (k INT64, w STRING, s Nullable(Struct(a INT64, b Nullable(STRING))), v Nullable(STRING) DEFAULT 'x') WITH (max_size = '64 MiB', max_inflight = 4)"
	createAltEvTenantQueue = "CREATE QUEUE " + altEvTenantQueue + " (g h_tenant, k INT64, w STRING) TENANT KEY (g) WITH (max_inflight_per_tenant = 2)"
	createAltEvCap         = "CREATE STREAM " + altEvCap + " (g h_tenant, k INT64, pad STRING) TENANT KEY (g) WITH (max_size = '8 MiB', max_size_per_tenant = '4 MiB')"
	createAltEvCapQueue    = "CREATE QUEUE " + altEvCapQueue + " (k INT64, pad STRING) WITH (max_size = '4 MiB')"
)

// altEventsLater is the period of VISIBLE AFTER of the scheduled events of
// the objects of the changes: longer than the clock of a run moves, so that
// they stay scheduled.
const altEventsLater = 300 * 24 * time.Hour

// altEventsPad is the length of the column pad of the events of altEvCap
// and altEvCapQueue that fill them: two events hold more than the lowest
// limit, 1 MiB.
const altEventsPad = 520 << 10

// altEvStraddleRead is the WHERE of the reads of the events of altEvStream
// in the Transactions across its changes: the event of the sequence number
// 1 alone. The plan emits events to it before these Transactions, and the
// EMITs of the workers append events after it, so a read of it conflicts
// with none of them.
const altEvStraddleRead = " WHERE _seq = 1"

// altEventsFinalReads are the reads of the objects of the changes after the
// load, in the next life of the server.
var altEventsFinalReads = []string{
	"SELECT * FROM " + altEvStream + " ORDER BY _seq",
	"SELECT * FROM scheduled_events(" + altEvStream + ")",
	"CROSS TENANT SELECT * FROM " + altEvTenant,
	"SELECT * FROM scheduled_events(" + altEvQueue + ")",
	"CROSS TENANT SELECT * FROM scheduled_events(" + altEvTenantQueue + ")",
	"CROSS TENANT SELECT _event_id, _seq, k FROM " + altEvCap,
	"SELECT _event_id, _seq, k FROM scheduled_events(" + altEvCapQueue + ")",
}

// altEventsOp returns a request of a worker on the objects of the changes,
// which reads its random numbers from rng: an EMIT of the columns k and w,
// now or VISIBLE AFTER altEventsLater, under one of the names that the
// renames give the object, or a read of the events or of the scheduled
// events.
func (p *planner) altEventsOp(rng *rand.Rand) txOp {
	stream, queue := altEvStream, altEvQueue
	if rng.IntN(4) == 0 {
		stream, queue = altEvStreamR, altEvQueueR
	}
	tn := p.tenants[rng.IntN(len(p.tenants))]
	kw := []Value{Int64Value(int64(rng.IntN(1000))), p.writer()}
	emit := func(tn, target string, later bool) txOp {
		st := Step{SQL: "EMIT INTO " + target + " (k, w) VALUES ($p1, $p2)", Params: kw}
		if later {
			st.SQL += " VISIBLE AFTER $p3"
			st.Params = append(st.Params, periodValue(altEventsLater))
		}
		return p.altMode(rng, txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, []Step{st})})
	}
	switch rng.IntN(9) {
	case 0, 1:
		return emit("", stream, rng.IntN(4) == 0)
	case 2:
		return emit(tn, altEvTenant, false)
	case 3:
		return emit("", queue, true)
	case 4:
		return emit(tn, altEvTenantQueue, true)
	case 5:
		return txOp{method: MethodQuery, steps: []Step{{SQL: "SELECT * FROM " + stream + " ORDER BY _seq"}}}
	case 6:
		return txOp{method: MethodQuery, steps: []Step{{SQL: "SELECT * FROM scheduled_events(" + stream + ")"}}}
	case 7:
		return txOp{method: MethodQuery, tenant: tn, steps: []Step{{SQL: "SELECT * FROM " + altEvTenant}}}
	}
	return txOp{method: MethodQuery, steps: []Step{{SQL: "SELECT * FROM scheduled_events(" + queue + ")"}}}
}

// eventsPlan returns the requests of the worker of the changes on the
// Streams and the Queues of the changes.
func (p *planner) eventsPlan() []txOp {
	var ops []txOp
	ddl := func(sqls ...string) *txOp {
		var steps []Step
		for _, sql := range sqls {
			steps = append(steps, Step{SQL: sql})
		}
		op := p.ddlOp(steps)
		op.planned = true
		ops = append(ops, op)
		return &ops[len(ops)-1]
	}
	probe := func(reason string, sqls ...string) {
		op := ddl(sqls...)
		op.failsWith, op.probe = reason, reason == reasons.InvalidRequest.Reason()
	}
	tn := altOwnTenant
	key := int64(0)
	// row returns the values of k and w of the next event.
	row := func() []Value {
		key++
		return []Value{Int64Value(key), p.writer()}
	}
	// emitStep returns an EMIT of the rows of the columns cols to target,
	// VISIBLE AFTER altEventsLater when later says so.
	emitStep := func(target string, cols []string, later bool, rows ...[]Value) Step {
		var tuples []string
		var params []Value
		for _, r := range rows {
			tuples = append(tuples, "("+paramMarks(len(params), len(r))+")")
			params = append(params, r...)
		}
		sql := "EMIT INTO " + target + " (" + strings.Join(cols, ", ") + ") VALUES " + strings.Join(tuples, ", ")
		if later {
			sql += " VISIBLE AFTER " + mark(len(params))
			params = append(params, periodValue(altEventsLater))
		}
		return Step{SQL: sql, Params: params}
	}
	emit := func(tn string, sts ...Step) *txOp {
		ops = append(ops, txOp{method: MethodExecuteTx, tenant: tn, planned: true, minLatestCatalog: true, steps: p.markedIn(tn, sts)})
		return &ops[len(ops)-1]
	}
	read := func(tn, sql string) {
		ops = append(ops, txOp{method: MethodQuery, tenant: tn, planned: true, minLatestCatalog: true, steps: []Step{{SQL: sql}}})
	}
	kw := []string{"k", "w"}
	sAB := func(a int64, b string) Value { return StructValue(Int64Value(a), StringValue(b)) }
	g, te, q, tq := altEvStream, altEvTenant, altEvQueue, altEvTenantQueue
	alter := func(kind, name, action string) string { return "ALTER " + kind + " " + name + " " + action }
	stream := func(name, action string) string { return alter("STREAM", name, action) }
	queue := func(name, action string) string { return alter("QUEUE", name, action) }
	straddled := []string{StraddleReadOnly, StraddleDisjointWrite, StraddleWriteDropped, StraddleReadDroppedWrite}

	// Events before the changes, scheduled ones among them. A batch of ALTER
	// statements changes several objects at once, so that the requests after
	// it wait for one change of the catalog.
	emit("", emitStep(g, []string{"k", "w", "s", "p", "lk"}, false,
		append(row(), sAB(1, "b1"), DecimalValue("1.50"), Int64Value(0)),
		append(row(), NullValue(), NullValue(), NullValue())),
		emitStep(g, kw, true, row(), row()),
		emitStep(q, []string{"k", "w", "s"}, true, append(row(), sAB(1, "q1")), append(row(), NullValue())))
	emit(tn, emitStep(te, kw, false, row(), row()), emitStep(tq, kw, true, row()))
	ddl(stream(g, "ADD COLUMN c1 Nullable(INT64) DEFAULT 3"), stream(g, "ADD COLUMN c2 INT64 DEFAULT 7"),
		stream(g, "ADD COLUMN ct Nullable(TIMESTAMP) DEFAULT NOW()"), stream(g, "ALTER COLUMN ct DROP DEFAULT"),
		stream(te, "ADD COLUMN c Nullable(INT64) DEFAULT 4"), queue(q, "ADD COLUMN c Nullable(INT64) DEFAULT 6"),
		queue(tq, "ADD COLUMN c Nullable(STRING) DEFAULT 'qt'"), queue(tq, "SET (max_inflight_per_tenant = 3)"))
	read("", "SELECT * FROM "+g+" ORDER BY _seq")
	read("", "SELECT * FROM scheduled_events("+g+")")
	read(tn, "SELECT * FROM "+te)
	read("", "SELECT * FROM scheduled_events("+q+")")
	read(tn, "SELECT * FROM scheduled_events("+tq+")")
	emit("", emitStep(g, []string{"k", "w", "c1"}, false, append(row(), Int64Value(30))))
	// The columns that the Transactions across a DROP COLUMN drop, which an
	// event has.
	change := []string{stream(g, "RENAME COLUMN c1 TO c1r"), queue(q, "RENAME COLUMN c TO cr"), queue(q, "ALTER COLUMN s ADD FIELD c Nullable(INT64)")}
	dropped := []string{"k", "w"}
	ds := row()
	for n := range straddled {
		col := fmt.Sprintf("d%d", n)
		change = append(change, stream(g, "ADD COLUMN "+col+" Nullable(INT64)"))
		dropped, ds = append(dropped, col), append(ds, Int64Value(int64(n)))
	}
	ddl(change...)
	read("", "SELECT * FROM "+g)
	emit("", emitStep(g, dropped, false, ds), emitStep(q, []string{"k", "w", "s"}, true, append(row(), StructValue(Int64Value(2), StringValue("q2"), Int64Value(3)))))
	// The Transactions across a DROP COLUMN, and across an ADD COLUMN. Each
	// read of the events in a Transaction reads the first event alone
	// (altEvStraddleRead): the workers emit to g while it runs, and a read of
	// every event would conflict with their EMITs.
	readK := Step{SQL: "SELECT _event_id, _seq, k FROM " + g + altEvStraddleRead}
	for n, kind := range straddled {
		col := fmt.Sprintf("d%d", n)
		var first, rest []Step
		switch kind {
		case StraddleReadOnly:
			first, rest = []Step{{SQL: "SELECT _event_id, _seq, " + col + " FROM " + g + altEvStraddleRead}}, []Step{readK}
		case StraddleDisjointWrite:
			first, rest = []Step{readK}, p.marked([]Step{emitStep(g, kw, false, row())})
		case StraddleWriteDropped:
			first, rest = []Step{readK}, p.marked([]Step{emitStep(g, []string{"k", "w", col}, false, append(row(), Int64Value(2)))})
		case StraddleReadDroppedWrite:
			first, rest = []Step{{SQL: "SELECT * FROM " + g + altEvStraddleRead}}, p.marked([]Step{emitStep(g, kw, false, row())})
		}
		ops = append(ops, p.eventStraddle(kind, first, []string{stream(g, "DROP COLUMN "+col)}, rest))
	}
	ops = append(ops, p.eventStraddle(StraddleAddColumnWrite, []Step{readK}, []string{stream(g, "ADD COLUMN ea Nullable(INT64) DEFAULT 11")}, p.marked([]Step{emitStep(g, kw, false, row())})))
	// The Transactions across the changes of the parts of the columns. A
	// read of the column s uses the type of the column in every version: an
	// EMIT of a Struct value names the fields of one version only.
	readS := Step{SQL: "SELECT _event_id, _seq, s FROM " + g + altEvStraddleRead}
	ops = append(ops, p.eventPartStraddle([]string{stream(g, "ALTER COLUMN v SET DEFAULT 'y'")},
		[]Step{emitStep(g, kw, false, row())}, []Step{emitStep(g, []string{"k", "w", "v"}, false, append(row(), StringValue("v1")))}))
	ops = append(ops, p.eventPartStraddle([]string{queue(q, "ALTER COLUMN v SET DEFAULT 'q'")},
		[]Step{emitStep(q, kw, true, row())}, []Step{emitStep(q, []string{"k", "w", "v"}, true, append(row(), StringValue("qv")))}))
	ops = append(ops, p.eventPartStraddle([]string{stream(g, "ALTER COLUMN p SET DATA TYPE Nullable(DECIMAL(12, 2))")},
		[]Step{emitStep(g, []string{"k", "w", "p"}, false, append(row(), DecimalValue("2.25")))}, []Step{emitStep(g, []string{"k", "w", "v"}, false, append(row(), StringValue("v2")))}))
	ops = append(ops, p.eventPartStraddle([]string{stream(g, "ALTER COLUMN s ADD FIELD c Nullable(INT64)")},
		[]Step{emitStep(g, []string{"k", "w", "s"}, false, append(row(), sAB(2, "b2")))}, []Step{emitStep(g, kw, false, row())}))
	emit("", emitStep(g, []string{"k", "w", "s"}, true, append(row(), StructValue(Int64Value(3), StringValue("b3"), Int64Value(4)))))
	ops = append(ops, p.eventPartStraddle([]string{stream(g, "ALTER COLUMN s RENAME FIELD b TO bb")}, []Step{readS}, []Step{emitStep(g, kw, false, row())}))
	ops = append(ops, p.eventPartStraddle([]string{stream(g, "ALTER COLUMN s DROP FIELD a")}, []Step{readS}, []Step{emitStep(g, kw, false, row())}))
	emit("", emitStep(g, []string{"k", "w", "s"}, false, append(row(), StructValue(StringValue("b7"), Int64Value(7)))))
	ddl(stream(g, "ALTER COLUMN s ADD FIELD a Nullable(INT64)"))
	emit("", emitStep(g, []string{"k", "w", "s"}, false, append(row(), StructValue(StringValue("b8"), Int64Value(8), Int64Value(9)))))
	read("", "SELECT * FROM "+g+" ORDER BY _seq")
	// The emits leave out gx: after DROP EXPRESSION, an event that they emit
	// has NULL there. A server that runs an EMIT of gx on the definition
	// before the change rejects it as a write of a generated column.
	ops = append(ops, p.eventPartStraddle([]string{stream(g, "ALTER COLUMN gx DROP EXPRESSION")},
		[]Step{emitStep(g, kw, false, row())}, []Step{{SQL: "SELECT _event_id, _seq, gx FROM " + g + altEvStraddleRead}}))
	// The links, the constraints, and the defaults.
	ddl(stream(g, "ALTER COLUMN v DROP DEFAULT"), stream(g, "ADD LINK el2 (k) TO "+altEvLink), stream(g, "DROP LINK el"),
		stream(g, "DROP CONSTRAINT alt_ev_s_ck"), stream(g, "ADD COLUMN st STRING DEFAULT 'V1'"), stream(g, "ADD CONSTRAINT alt_ev_s_st CHECK (st IN ('V1', 'V2'))"))
	emit("", emitStep(g, []string{"k", "w", "st"}, false, append(row(), StringValue("V2"))))
	// The changes that the rules forbid.
	invalid := reasons.InvalidRequest.Reason()
	probe(reasons.CheckViolation.Reason(), stream(g, "ADD COLUMN sx STRING DEFAULT 'V3'"), stream(g, "ADD CONSTRAINT alt_ev_s_sx CHECK (sx IN ('V1', 'V2'))"))
	probe(reasons.DependentsExist.Reason(), stream(g, "DROP COLUMN k"))
	for _, action := range []string{
		"ADD COLUMN u UUID DEFAULT uuidv7()",
		"ADD COLUMN gy Nullable(INT64) AS (k + 1) STORED",
		"ADD COLUMN nn INT64",
		"ADD INDEX (k)",
		"ADD LINK elx (lk) TO " + altEvLink + " ENFORCED",
		"ADD CONSTRAINT alt_ev_s_k CHECK (k > 0)",
		"ADD CONSTRAINT alt_ev_s_u UNIQUE (k)",
		"ALTER COLUMN k SET DATA TYPE STRING",
		"ALTER COLUMN s ADD FIELD z INT64",
		"SET (max_inflight = 3)",
	} {
		probe(invalid, stream(g, action))
	}
	// The tenant column, which no change takes.
	for _, action := range []string{"DROP COLUMN g", "ALTER COLUMN g SET DATA TYPE STRING", "ALTER COLUMN g SET DEFAULT 'a'"} {
		probe(invalid, stream(te, action))
	}
	for _, action := range []string{"SET (max_size_per_tenant = '1 MiB')", "SET (max_age = '1 hour')", "SET (max_inflight_per_tenant = 2)", "ADD COLUMN gq Nullable(INT64) AS (k + 1) STORED"} {
		probe(invalid, queue(q, action))
	}
	// The settings, the drops of columns, and RENAME TO, while the workers
	// emit to both names.
	ddl(stream(g, "SET (max_age = '720 hours', max_size = '48 MiB')"), stream(g, "SET (max_age = NULL)"), stream(g, "RENAME TO "+altEvStreamR),
		stream(te, "DROP COLUMN v"), stream(te, "SET (max_size_per_tenant = '32 MiB')"),
		queue(q, "DROP COLUMN v"), queue(q, "SET (max_inflight = 8, ack_wait = '10 seconds', max_deliver = 5)"), queue(q, "RENAME TO "+altEvQueueR))
	emit("", emitStep(altEvStreamR, kw, false, row()))
	read("", "SELECT * FROM "+altEvStreamR+" ORDER BY _seq")
	read("", "CROSS TENANT SELECT * FROM "+te)
	read("", "SELECT * FROM scheduled_events("+altEvQueueR+")")
	ddl(stream(altEvStreamR, "RENAME TO "+g), queue(altEvQueueR, "RENAME TO "+q))

	// altEvCap and altEvCapQueue: the limits lowered below their bytes. The
	// events that fill them have a pad of altEventsPad bytes, and the others
	// a pad of one byte.
	full, small := StringValue(strings.Repeat("p", altEventsPad)), StringValue("p")
	c, cq := altEvCap, altEvCapQueue
	capEmit := func(tn, target string, later bool, pad Value, failsWith string) {
		op := emit(tn, emitStep(target, []string{"k", "pad"}, later, []Value{Int64Value(key + 1), pad}))
		key++
		op.failsWith = failsWith
	}
	capEmit(tn, c, false, full, "")
	capEmit(tn, c, false, full, "")
	capEmit("", cq, true, full, "")
	capEmit("", cq, true, full, "")
	ddl(stream(c, "SET (max_size_per_tenant = '1 MiB')"), queue(cq, "SET (max_size = '1 MiB')"))
	capEmit(tn, c, false, small, reasons.TenantQuotaExceeded.Reason())
	capEmit("", cq, true, small, reasons.BufferFull.Reason())
	ddl(stream(c, "SET (max_size_per_tenant = '4 MiB', max_size = '1 MiB')"), queue(cq, "SET (max_size = NULL)"))
	capEmit(tn, c, false, small, reasons.BufferFull.Reason())
	capEmit("", cq, true, small, "")
	ddl(stream(c, "SET (on_full = 'DROP_OLDEST')"))
	capEmit(tn, c, false, small, "")
	ddl(stream(c, "SET (max_size = '4 MiB')"))
	capEmit(tn, c, false, full, "")
	ddl(stream(c, "SET (max_size = '1 MiB')"))
	read(tn, "SELECT _event_id, _seq, k FROM "+c)
	read("", "SELECT _event_id, _seq, k FROM scheduled_events("+cq+")")
	return ops
}

// eventStraddle returns a Transaction of the kind kind of the worker of the
// changes: it sends the statements first, then the batch of the ALTER
// statements change, then the statements rest, and commits.
func (p *planner) eventStraddle(kind string, first []Step, change []string, rest []Step) txOp {
	var steps []Step
	for _, sql := range change {
		steps = append(steps, Step{SQL: sql})
	}
	ch := p.ddlOp(steps)
	ch.planned = true
	return txOp{method: MethodTransaction, planned: true, minLatestCatalog: true, straddle: kind, steps: first, between: &ch, decide: func([]StepResult) ([]Step, bool) { return rest, false }}
}

// eventPartStraddle returns the request of the worker of the changes for a
// change of a part of a column of an object of the changes by the ALTER
// statements change, as partStraddle does for a table: a Transaction of the
// kind StraddleUsedPartWrite with the statements used, and inside it a
// Transaction of the kind StraddleUnusedPartWrite with the statements
// unused. Each ends with the insert of its marker after the change.
func (p *planner) eventPartStraddle(change []string, used, unused []Step) txOp {
	in := p.eventStraddle(StraddleUnusedPartWrite, unused, change, p.marked(nil))
	rest := p.marked(nil)
	return txOp{method: MethodTransaction, planned: true, minLatestCatalog: true, straddle: StraddleUsedPartWrite, steps: used, between: &in, decide: func([]StepResult) ([]Step, bool) { return rest, false }}
}
