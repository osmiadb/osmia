package harness

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// The load of a run on a server changes the definitions of five tables of
// its own with ALTER TABLE, while the other workers read and write them:
//
//   - altA is a standard table, which the setup creates as altNames[0]
//     with an index, a CHECK constraint, and a unique constraint. The
//     workers insert rows, update and delete them, read them, and update a
//     column that ALTER TABLE added, at any time. ALTER TABLE adds columns
//     to it with a constant DEFAULT or none, renames a column and the
//     table, drops the index, the constraints, and the columns.
//   - altTypes is a standard table with a DECIMAL, a Struct, a generated
//     column, a column with a DEFAULT, and a CHECK constraint. Only the
//     worker of the changes writes it, between the changes, and the other
//     workers read it. ALTER TABLE adds a column with the DEFAULT NOW() and
//     drops the DEFAULT, adds a column with a DEFAULT, widens the DECIMAL
//     and a column to Nullable, adds, renames, and drops fields of the
//     Struct, turns the generated column into a column, which the inserts
//     after it leave out, sets and drops the DEFAULT, drops the CHECK
//     constraint and the columns.
//   - altChild has two links to altParent. Only the worker of the changes
//     writes them. ALTER TABLE turns one link into a column of the type of
//     the key of altParent, and drops the other, so that the definition of
//     altParent no longer lists them, and a delete of a row of altParent
//     that they named succeeds.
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
	altTypes  = "alty"
	altAppend = "alto"
	altParent = "altp"
	altChild  = "altr"
)

var altNames = [2]string{"alta", "altb"}

// The statements that create the tables of the changes.
const (
	createAltA = "CREATE TABLE alta (k INT64, w STRING, n INT64, u Nullable(STRING), PRIMARY KEY (k), INDEX (n), CONSTRAINT alta_ck CHECK (n > -1000000000), CONSTRAINT alta_u UNIQUE (u))"
	createAltB = "CREATE TABLE " + altTypes + " (k INT64, w STRING, p DECIMAL(10, 2), s Struct(a INT64, b Nullable(STRING)), g Nullable(INT64) AS (k * 10) STORED, v Nullable(STRING) DEFAULT 'x', u Nullable(STRING), PRIMARY KEY (k), CONSTRAINT alty_ck CHECK (k >= 0))"
	createAltC = "CREATE APPEND ONLY TABLE " + altAppend + " (at TIMESTAMP, w STRING, n INT64, TIME INDEX (at), INDEX (n))"
	createAltP = "CREATE TABLE " + altParent + " (k INT64, w STRING, PRIMARY KEY (k))"
	createAltR = "CREATE TABLE " + altChild + " (k INT64, p Nullable(REF(" + altParent + ")), q Nullable(REF(" + altParent + ")), PRIMARY KEY (k))"
)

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
// and across a DROP INDEX, as Request.Straddle names them.
const (
	StraddleReadOnly         = "read_only"
	StraddleDisjointWrite    = "disjoint_write"
	StraddleWriteDropped     = "write_dropped"
	StraddleReadDroppedWrite = "read_dropped_write"
	// StraddleIndexDisjointWrite reads its row by its key, which scans no
	// index, and writes another column of the row, across the drop of an
	// index of the table.
	StraddleIndexDisjointWrite = "index_disjoint_write"
)

// straddleKinds are the kinds of the transactions across a DROP COLUMN, in
// the order of altStraddled.
var straddleKinds = [4]string{StraddleReadOnly, StraddleDisjointWrite, StraddleWriteDropped, StraddleReadDroppedWrite}

// altHot is the number of the hot keys of altA, at which the setup inserts
// a row, and altOwnKeys the first key of the rows that only the worker of
// the changes writes.
const (
	altHot     = 4
	altOwnKeys = 3 << 20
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
	return []Step{{SQL: createAltA}, {SQL: createAltB}, {SQL: createAltC}, {SQL: createAltP}, {SQL: createAltR}}
}

// alterSetupSteps returns the statements of the setup that insert the rows
// of the tables of the changes: a row at each hot key of altA, two rows of
// altTypes, a row in each day of altDays of altAppend, three rows of altParent, and two
// rows of altChild that name them.
func (p *planner) alterSetupSteps(rng *rand.Rand) []Step {
	var tuples []string
	var params []Value
	for k := range altHot {
		tuples = append(tuples, "(?, ?, ?)")
		params = append(params, Int64Value(int64(k)), p.writer(), Int64Value(startAmount))
	}
	steps := []Step{{SQL: "INSERT INTO " + altNames[0] + " (k, w, n) VALUES " + strings.Join(tuples, ", "), Params: params}}
	steps = append(steps, p.altTypesInsert(rng, []int64{0, 1}, altStructStart))
	steps = append(steps,
		Step{SQL: "INSERT INTO " + altParent + " (k, w) VALUES (0, ?), (1, ?), (2, ?)", Params: []Value{p.writer(), p.writer(), p.writer()}},
		Step{SQL: "INSERT INTO " + altChild + " (k, p, q) VALUES (0, 0, 1), (1, 1, NULL)"},
	)
	return append(steps, p.altCInsert(rng))
}

// The shapes of the Struct s of altTypes, as the changes of its fields give
// it: at the start, after ADD FIELD c, and after DROP FIELD a.
const (
	altStructStart = iota
	altStructAdded
	altStructDropped
)

// altTypesInsert returns an INSERT of rows at the keys of altTypes, with a
// Struct of the shape shape, and with a value of each of the columns with,
// which have no DEFAULT then: bt, a TIMESTAMP. The insert leaves out g: after
// DROP EXPRESSION, a row that it inserts has NULL there.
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
			}
		}
	}
	return Step{SQL: "INSERT INTO " + altTypes + " (" + strings.Join(cols, ", ") + ") VALUES " + strings.Join(tuples, ", "), Params: params}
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
	var tuples []string
	var params []Value
	for range 1 + rng.IntN(2) {
		tuples = append(tuples, "(?, ?, ?)")
		params = append(params, p.altCRow(rng)...)
	}
	return Step{SQL: "INSERT INTO " + altAppend + " (at, w, n) VALUES " + strings.Join(tuples, ", "), Params: params}
}

// altCAppend returns an AppendBatch of one or two rows of altAppend.
func (p *planner) altCAppend(rng *rand.Rand) AppendBatch {
	a := AppendBatch{Table: altAppend, Columns: []string{"at", "w", "n"}}
	for range 1 + rng.IntN(2) {
		a.Rows = append(a.Rows, p.altCRow(rng))
	}
	return a
}

// altOp returns a request of a worker on the tables of the changes, which
// reads its random numbers from rng.
func (p *planner) altOp(rng *rand.Rand) txOp {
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
		op := txOp{method: MethodExecuteTx, steps: p.marked(nil), appends: []AppendBatch{p.altCAppend(rng)}}
		if rng.IntN(2) == 0 {
			op.steps = p.marked([]Step{p.altCInsert(rng)})
			op.appends = nil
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
	dml(txOp{method: MethodExecuteTx, steps: p.marked(nil), appends: []AppendBatch{p.altCAppend(rng)}})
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
	// altTypes: the changes of the types, between the writes of the worker.
	ddl("ALTER TABLE " + altTypes + " ADD COLUMN bt TIMESTAMP DEFAULT NOW()")
	ddl("ALTER TABLE " + altTypes + " ALTER COLUMN bt DROP DEFAULT")
	ddl("ALTER TABLE " + altTypes + " ADD COLUMN bn Nullable(INT64) DEFAULT 5")
	dml(txOp{method: MethodExecuteTx, steps: p.marked([]Step{p.altTypesInsert(rng, []int64{2}, altStructStart, "bt")})})
	ddl("ALTER TABLE "+altTypes+" ALTER COLUMN p SET DATA TYPE DECIMAL(12, 2)", "ALTER TABLE "+altTypes+" ALTER COLUMN w SET DATA TYPE Nullable(STRING)")
	ddl("ALTER TABLE " + altTypes + " ALTER COLUMN s ADD FIELD c Nullable(INT64)")
	dml(txOp{method: MethodExecuteTx, steps: p.marked([]Step{
		p.altTypesInsert(rng, []int64{3}, altStructAdded, "bt"),
		{SQL: "UPDATE " + altTypes + " SET w = NULL, p = p + 1 WHERE k = ?", Params: []Value{Int64Value(0)}},
	})})
	ddl("ALTER TABLE " + altTypes + " ALTER COLUMN s RENAME FIELD b TO bb")
	ddl("ALTER TABLE " + altTypes + " ALTER COLUMN s DROP FIELD a")
	ddl("ALTER TABLE " + altTypes + " ALTER COLUMN g DROP EXPRESSION")
	ddl("ALTER TABLE " + altTypes + " ALTER COLUMN v SET DEFAULT 'y'")
	dml(txOp{method: MethodExecuteTx, steps: p.marked([]Step{p.altTypesInsert(rng, []int64{4}, altStructDropped, "bt")})})
	ddl("ALTER TABLE "+altTypes+" ALTER COLUMN v DROP DEFAULT", "ALTER TABLE "+altTypes+" DROP CONSTRAINT alty_ck")
	ddl("ALTER TABLE " + altTypes + " DROP COLUMN bn")
	dml(txOp{method: MethodExecuteTx, steps: p.marked([]Step{p.altTypesInsert(rng, []int64{5}, altStructDropped, "bt")})})
	ddl("ALTER TABLE " + altTypes + " DROP COLUMN bt")
	// altChild: the links that a change takes away.
	ddl("ALTER TABLE " + altChild + " ALTER COLUMN p SET DATA TYPE Nullable(INT64)")
	dml(txOp{method: MethodExecuteTx, steps: p.marked([]Step{{SQL: "INSERT INTO " + altChild + " (k, p, q) VALUES (2, 99, 2)"}})})
	ddl("ALTER TABLE " + altChild + " DROP COLUMN q")
	dml(txOp{method: MethodExecuteTx, steps: p.marked([]Step{{SQL: "DELETE FROM " + altParent + " WHERE k = 1"}})})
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
	return ops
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
	for _, name := range []string{altNames[0], altNames[1], altTypes, altAppend, altParent, altChild} {
		ops = append(ops, txOp{method: MethodQuery, steps: []Step{selectAll(name)}})
	}
	return ops
}
