package harness

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
)

// The load of the rules of the tables writes and reads five tables, which
// the setup creates and no batch drops:
//
//   - npTable has no tenant column. Its column u has a unique constraint,
//     and an index has its column c.
//   - ncTable has no tenant column, and its link p names a row of npTable.
//     The link has its own key.
//   - apTable has a tenant column. Its key id is AUTO_INCREMENT, so that
//     each tenant numbers its rows from 1, and two tenants have rows with
//     equal keys. Its column d is generated from n, an index has d, and two
//     CHECK constraints bound n and d.
//   - acTable has a tenant column, and its link p names a row of apTable.
//     Its primary key begins with the link, so the primary key is the key of
//     the link.
//   - emTable has a tenant column, and its link m names a row of emTable:
//     the manager of the row.
//
// Between their other requests, the workers send requests on these tables,
// with a tenant ID or without one:
//
//   - inserts into npTable of values of u that the workers contend for,
//     updates of u and of the indexed column c of its hot rows, deletes of
//     its hot rows, sometimes after the deletes of their children, and
//     inserts of children that name its hot rows;
//   - inserts into apTable, whose rows take the numbers of their tenants,
//     updates of n of its rows at small keys, which move d with n, and
//     deletes of such rows, sometimes after the deletes of their children,
//     and inserts of children that name such rows;
//   - inserts into emTable, updates of its link, and a DELETE of a manager
//     and the rows that name it;
//   - reads that follow the links with paths, read the children of a row
//     with ARRAY(<query>) and with a count, narrow a read with IN (<query>),
//     and narrow a read with an index or a unique constraint.
//
// The writes often fail: a value of u that a row has fails with
// UNIQUE_VIOLATION, an amount that takes n or d out of its CHECK fails with
// CHECK_VIOLATION, a link to a row that does not exist fails with
// REFERENCE_VIOLATION, and the delete of a row that a link names fails with
// DEPENDENTS_EXIST. The checks compute each of these errors.
//
// The inserts into apTable never give its key: the server gives the
// numbers, which the checks read from the committed entries.

// The tables of the load of the rules of the tables.
const (
	npTable  = "np"
	ncTable  = "nc"
	apTable  = "ap"
	acTable  = "ac"
	emTable  = "em"
	bmTable  = "bm"
	tbmTable = "tn_bm"
)

// The statements that create the tables of the load of the rules of the
// tables, in the order of the setup: a table comes before the tables whose
// links name it.
var createRuleTables = []string{
	"CREATE TABLE " + npTable + " (id INT64, u Nullable(INT64), c INT64, w STRING, PRIMARY KEY (id), UNIQUE (u), INDEX (c))",
	"CREATE TABLE " + ncTable + " (id INT64, p REF(" + npTable + "), w STRING, PRIMARY KEY (id))",
	"CREATE TABLE " + apTable + " (g STRING, id INT64 AUTO_INCREMENT, n INT64, d INT64 AS (n * 2) STORED, w STRING, " +
		"TENANT KEY (g), PRIMARY KEY (id), CHECK (n >= 0), CHECK (d <= " + fmt.Sprint(2*apMaxAmount) + "), INDEX (d))",
	"CREATE TABLE " + acTable + " (g STRING, p REF(" + apTable + "), k INT64, w STRING, TENANT KEY (g), PRIMARY KEY (p, k))",
	"CREATE TABLE " + emTable + " (g STRING, id INT64, m Nullable(REF(" + emTable + ")), w STRING, TENANT KEY (g), PRIMARY KEY (id))",
	"CREATE TABLE " + bmTable + " (id INT64, cat INT64, flag Nullable(BOOL), tags Array(STRING), p Nullable(REF(" + npTable + ")), w STRING, " +
		"PRIMARY KEY (id), INDEX (cat), INDEX (flag), INDEX (tags))",
	"CREATE TABLE " + tbmTable + " (g STRING, id INT64, cat INT64, flag Nullable(BOOL), tags Array(INT64), p Nullable(REF(" + apTable + ")), w STRING, " +
		"TENANT KEY (g), PRIMARY KEY (id), INDEX (cat), INDEX (flag), INDEX (tags))",
}

// ruleTables are the names of the tables of the load of the rules of the
// tables, and ruleTenantTables those of them with the tenant column g.
var (
	ruleTables       = []string{npTable, ncTable, apTable, acTable, emTable, bmTable, tbmTable}
	ruleTenantTables = []string{apTable, acTable, emTable, tbmTable}
)

// bmSetupRows is the number of hot rows populated in bmTable and per tenant in
// tbmTable during setup. bmTable also holds one permanent sentinel row at id = -1
// that writes never delete so bitmap working-memory probes always hit non-empty
// index bitmaps.
const (
	bmSetupRows   = 6
	bmSentinelKey = -1
)

// apMaxAmount is the largest n of a row of apTable that its CHECK on d
// allows. A new row of apTable has the amount startAmount.
const apMaxAmount = 300

// emRows is the number of the rows of each tenant that the setup inserts
// into emTable, at the keys from 0: the row at 0 has no manager, and the row
// at i has the manager (i-1)/2.
const emRows = 7

// Before each request of a worker, the worker sends a request on the tables
// of the rules in about one in tableOpOneIn.
const tableOpOneIn = 3

// The forms of the reads of the tables of the rules whose scenes the
// harness counts. pathsAndChildren follows a link two steps and reads the
// children of each row with ARRAY(<query>).
const pathsAndChildren = "SELECT e.id, e.m, e.m.w, e.m.m.id, ARRAY(SELECT r.id FROM " + emTable + " AS r WHERE r.m = e.id ORDER BY id) AS rs FROM " + emTable + " AS e"

// ruleLoad holds the shape of the load of the rules of the tables.
type ruleLoad struct {
	// hot is the number of the hot rows of npTable, at the keys from 0, and
	// of each tenant in apTable, at the keys from 1.
	hot int
}

// newRuleLoad returns the shape of the load of the rules that the random
// numbers of r decide. A contended load has the fewest hot rows.
func newRuleLoad(r *rand.Rand, contended bool) *ruleLoad {
	l := &ruleLoad{hot: 2 + r.IntN(3)}
	if contended {
		l.hot = 2
	}
	return l
}

// ruleCreateSteps returns the DDL statements that create the tables and
// indexes of the load of the rules.
func ruleCreateSteps() []Step {
	steps := make([]Step, 0, len(createRuleTables))
	for _, sql := range createRuleTables {
		steps = append(steps, Step{SQL: sql})
	}
	return steps
}

// ruleSharedSetup returns the DML statements that populate the shared tables
// of the load of the rules.
func (p *planner) ruleSharedSetup() []Step {
	l := p.rules
	var np, nc, bm tuples
	for i := range l.hot {
		np.add(Int64Value(int64(i)), Int64Value(int64(i)), Int64Value(int64(i%2)), p.writer())
		if i%2 == 0 {
			nc.add(Int64Value(int64(i)), Int64Value(int64(i)), p.writer())
		}
	}
	bm.add(Int64Value(bmSentinelKey), Int64Value(0), BoolValue(true), ArrayValue(StringValue("a"), StringValue("b")), NullValue(), p.writer())
	initStrTags := []Value{
		ArrayValue(StringValue("a"), StringValue("b")),
		ArrayValue(StringValue("b"), StringValue("c")),
		ArrayValue(),
		ArrayValue(StringValue("a"), StringValue("a"), StringValue("c")),
		ArrayValue(StringValue("b")),
		ArrayValue(StringValue("a"), StringValue("c")),
	}
	for i := range bmSetupRows {
		flag := NullValue()
		switch i % 3 {
		case 0:
			flag = BoolValue(true)
		case 1:
			flag = BoolValue(false)
		}
		ref := NullValue()
		if i%2 == 0 {
			ref = Int64Value(int64(i % l.hot))
		}
		bm.add(Int64Value(int64(i)), Int64Value(int64(i%3)), flag, initStrTags[i], ref, p.writer())
	}
	return []Step{
		np.step("INSERT INTO " + npTable + " (id, u, c, w)"),
		nc.step("INSERT INTO " + ncTable + " (id, p, w)"),
		bm.step("INSERT INTO " + bmTable + " (id, cat, flag, tags, p, w)"),
	}
}

// ruleTenantSetup returns the DML statements that populate the tenant-owned
// rule tables for tn.
func (p *planner) ruleTenantSetup(_ string) []Step {
	l := p.rules
	var ap, ac, em, tbm tuples
	for i := range l.hot {
		ap.add(Int64Value(int64(startAmount-10*(i%2))), p.writer())
		if i%2 == 1 {
			ac.add(Int64Value(int64(i+1)), Int64Value(0), p.writer())
		}
	}
	for i := range emRows {
		m := NullValue()
		if i > 0 {
			m = Int64Value(int64((i - 1) / 2))
		}
		em.add(Int64Value(int64(i)), m, p.writer())
	}
	initIntTags := []Value{
		ArrayValue(Int64Value(1), Int64Value(2)),
		ArrayValue(Int64Value(2), Int64Value(3)),
		ArrayValue(),
		ArrayValue(Int64Value(1), Int64Value(1), Int64Value(3)),
		ArrayValue(Int64Value(2)),
		ArrayValue(Int64Value(1), Int64Value(3)),
	}
	for i := range bmSetupRows {
		flag := NullValue()
		switch i % 3 {
		case 0:
			flag = BoolValue(true)
		case 1:
			flag = BoolValue(false)
		}
		ref := NullValue()
		if i%2 == 0 {
			ref = Int64Value(int64(1 + (i % l.hot)))
		}
		tbm.add(Int64Value(int64(i)), Int64Value(int64(i%3)), flag, initIntTags[i], ref, p.writer())
	}
	return []Step{
		ap.step("INSERT INTO " + apTable + " (n, w)"),
		ac.step("INSERT INTO " + acTable + " (p, k, w)"),
		em.step("INSERT INTO " + emTable + " (id, m, w)"),
		tbm.step("INSERT INTO " + tbmTable + " (id, cat, flag, tags, p, w)"),
	}
}

// tuples are the rows of an INSERT ... VALUES whose values are parameters.
type tuples struct {
	texts  []string
	params []Value
}

// add adds a row with the values vs.
func (ts *tuples) add(vs ...Value) {
	ts.texts = append(ts.texts, "(?"+strings.Repeat(", ?", len(vs)-1)+")")
	ts.params = append(ts.params, vs...)
}

// step returns the statement that begins with head, which names the table
// and the columns, and inserts the rows.
func (ts *tuples) step(head string) Step {
	return Step{SQL: head + " VALUES " + strings.Join(ts.texts, ", "), Params: ts.params}
}

// ruleOp returns the next request of a worker on the tables of the rules,
// with the random numbers of rng: a Query, a batch that reads, or a batch
// that writes, which goes as a Transaction at times.
func (p *planner) ruleOp(rng *rand.Rand) txOp {
	tn := ""
	if rng.IntN(2) == 0 {
		tn = p.tenants[rng.IntN(len(p.tenants))]
	}
	var op txOp
	switch k := rng.IntN(100); {
	case k < 25:
		return txOp{method: MethodQuery, tenant: tn, steps: []Step{p.ruleRead(rng, tn, tn == "")}}
	case k < 35:
		steps := []Step{p.ruleRead(rng, tn, false)}
		if rng.IntN(2) == 0 {
			steps = append(steps, p.ruleRead(rng, tn, false))
		}
		if rng.IntN(3) > 0 {
			steps = p.markedIn(tn, steps)
		}
		op = txOp{method: MethodExecuteTx, tenant: tn, steps: steps}
	default:
		var steps []Step
		row := 0
		for range 1 + rng.IntN(2) {
			ws, n := p.ruleWrite(rng, tn, row)
			steps, row = append(steps, ws...), row+n
		}
		op = txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, steps)}
	}
	if rng.IntN(100) < sameStatementsPercent {
		op.method, op.rollback = MethodTransaction, rng.IntN(rollbackOneIn) == 0
	}
	return op
}

// newKey returns the key of the row number row of the next batch at the
// keys of the batch alone.
func (p *planner) newKey(row int) Value {
	return Int64Value(int64(uniqueKeys) + (p.markers+1)*rowsPerBatch + int64(row))
}

// npHot returns a hot key of npTable, and apHot a key of apTable among the
// small keys of each tenant: the hot rows, and the rows that the first
// inserts add.
func (p *planner) npHot(rng *rand.Rand) Value { return Int64Value(int64(rng.IntN(p.rules.hot))) }
func (p *planner) apHot(rng *rand.Rand) Value {
	return Int64Value(int64(1 + rng.IntN(2*p.rules.hot)))
}

// uniqueValue returns a value of u of npTable: NULL, or one of the values
// that the workers contend for.
func (p *planner) uniqueValue(rng *rand.Rand) Value {
	if rng.IntN(5) == 0 {
		return NullValue()
	}
	return Int64Value(int64(rng.IntN(2 * p.rules.hot)))
}

// emKey returns a key of emTable among the rows of the setup.
func emKey(rng *rand.Rand) Value { return Int64Value(int64(rng.IntN(emRows))) }

// bmKey returns a hot non-sentinel key of bmTable or tbmTable (0..bmSetupRows-1).
func bmKey(rng *rand.Rand) Value { return Int64Value(int64(rng.IntN(bmSetupRows))) }

// bmFlag returns a Nullable(BOOL) value for bmTable or tbmTable.
func bmFlag(rng *rand.Rand) Value {
	switch rng.IntN(3) {
	case 0:
		return BoolValue(true)
	case 1:
		return BoolValue(false)
	default:
		return NullValue()
	}
}

// bmStrTags returns an Array(STRING) tag list (including empty arrays and duplicates).
func bmStrTags(rng *rand.Rand) Value {
	pool := []string{"a", "b", "c", "d"}
	n := rng.IntN(4)
	elems := make([]Value, n)
	for i := range n {
		elems[i] = StringValue(pool[rng.IntN(len(pool))])
	}
	return ArrayValue(elems...)
}

// bmIntTags returns an Array(INT64) tag list (including empty arrays and duplicates).
func bmIntTags(rng *rand.Rand) Value {
	n := rng.IntN(4)
	elems := make([]Value, n)
	for i := range n {
		elems[i] = Int64Value(int64(1 + rng.IntN(4)))
	}
	return ArrayValue(elems...)
}

// ruleWrite returns statements that write the tables of the rules in a batch
// with the tenant ID tn, or with none when tn is "", and the number of the
// rows at the keys of the batch alone that they insert. The rows of the
// batch before them are row. Without a tenant ID, an insert into a table
// with a tenant column gives each row a tenant of the load, and the other
// statements on such a table write the rows of every tenant.
func (p *planner) ruleWrite(rng *rand.Rand, tn string, row int) ([]Step, int) {
	w := p.writer()
	tenant := func() Value { return StringValue(p.tenants[rng.IntN(len(p.tenants))]) }
	// insert returns the insert into name of rows of values that fill
	// gives. Without a tenant ID, the insert into a table with a tenant
	// column gives the tenant column g first.
	insert := func(name, columns string, n int, fill func(j int) []Value) Step {
		withTenant := tn == "" && slices.Contains(ruleTenantTables, name)
		var ts tuples
		for j := range n {
			vs := fill(j)
			if withTenant {
				vs = append([]Value{tenant()}, vs...)
			}
			ts.add(vs...)
		}
		if withTenant {
			columns = "g, " + columns
		}
		return ts.step("INSERT INTO " + name + " (" + columns + ")")
	}
	choice := rng.IntN(72)
	if tn != "" {
		choice = 72 + rng.IntN(82)
	}
	switch k := choice; {
	case k < 14:
		id := p.newKey(row)
		if rng.IntN(4) == 0 {
			id = p.npHot(rng)
		}
		return []Step{insert(npTable, "id, u, c, w", 1, func(int) []Value {
			return []Value{id, p.uniqueValue(rng), Int64Value(int64(rng.IntN(3))), w}
		})}, 1
	case k < 22:
		return []Step{{SQL: "UPDATE " + npTable + " SET c = ?, w = ? WHERE id = ?", Params: []Value{Int64Value(int64(rng.IntN(3))), w, p.npHot(rng)}}}, 0
	case k < 27:
		return []Step{{SQL: "UPDATE " + npTable + " SET u = ?, w = ? WHERE id = ?", Params: []Value{p.uniqueValue(rng), w, p.npHot(rng)}}}, 0
	case k < 36:
		n := 1 + rng.IntN(2)
		return []Step{insert(ncTable, "id, p, w", n, func(j int) []Value { return []Value{p.newKey(row + j), p.npHot(rng), w} })}, n
	case k < 42:
		id := p.npHot(rng)
		del := Step{SQL: "DELETE FROM " + npTable + " WHERE id = ?", Params: []Value{id}}
		if rng.IntN(2) == 0 {
			return []Step{{SQL: "DELETE FROM " + ncTable + " WHERE p = ?", Params: []Value{id}}, del}, 0
		}
		return []Step{del}, 0
	case k < 46:
		return []Step{insert(npTable, "id, u, c, w", 1, func(int) []Value { return []Value{p.npHot(rng), NullValue(), Int64Value(0), w} })}, 0
	case k < 55:
		// INSERT into shared multi-index bitmap table bm.
		n := 1 + rng.IntN(2)
		return []Step{insert(bmTable, "id, cat, flag, tags, p, w", n, func(j int) []Value {
			id := p.newKey(row + j)
			if j == 0 && rng.IntN(3) == 0 {
				id = bmKey(rng)
			}
			ref := NullValue()
			if rng.IntN(3) == 0 {
				ref = p.npHot(rng)
			}
			return []Value{id, Int64Value(int64(rng.IntN(4))), bmFlag(rng), bmStrTags(rng), ref, w}
		})}, n
	case k < 63:
		// UPDATE multiple single-column bitmap indexes on bm.
		return []Step{{
			SQL:    "UPDATE " + bmTable + " SET cat = ?, flag = ?, tags = ?, w = ? WHERE id = ?",
			Params: []Value{Int64Value(int64(rng.IntN(4))), bmFlag(rng), bmStrTags(rng), w, bmKey(rng)},
		}}, 0
	case k < 66:
		// PK-moving UPDATE on bm preserving internal row_id.
		return []Step{{
			SQL:    "UPDATE " + bmTable + " SET id = ?, cat = ?, flag = ?, tags = ?, w = ? WHERE id = ?",
			Params: []Value{p.newKey(row), Int64Value(int64(rng.IntN(4))), bmFlag(rng), bmStrTags(rng), w, bmKey(rng)},
		}}, 1
	case k < 72:
		// DELETE hot non-sentinel row from bm.
		return []Step{{SQL: "DELETE FROM " + bmTable + " WHERE id = ?", Params: []Value{bmKey(rng)}}}, 0
	case k < 83:
		s := insert(apTable, "n, w", 1+rng.IntN(2), func(int) []Value { return []Value{Int64Value(startAmount), w} })
		if rng.IntN(2) == 0 {
			s.SQL += " RETURNING id, n, d"
		}
		return []Step{s}, 0
	case k < 94:
		s := Step{SQL: "UPDATE " + apTable + " SET n = n + ?, w = ? WHERE id = ?", Params: []Value{Int64Value(int64(rng.IntN(121) - 60)), w, p.apHot(rng)}}
		if rng.IntN(3) == 0 {
			s.SQL += " RETURNING id, n, d"
		}
		return []Step{s}, 0
	case k < 103:
		n := 1 + rng.IntN(2)
		return []Step{insert(acTable, "p, k, w", n, func(j int) []Value { return []Value{p.apHot(rng), p.newKey(row + j), w} })}, n
	case k < 108:
		id := p.apHot(rng)
		del := Step{SQL: "DELETE FROM " + apTable + " WHERE id = ?", Params: []Value{id}}
		if rng.IntN(2) == 0 {
			return []Step{{SQL: "DELETE FROM " + acTable + " WHERE p = ?", Params: []Value{id}}, del}, 0
		}
		return []Step{del}, 0
	case k < 114:
		id := emKey(rng)
		return []Step{{SQL: "DELETE FROM " + emTable + " WHERE id = ? OR m = ?", Params: []Value{id, id}}}, 0
	case k < 120:
		id, n := emKey(rng), 0
		if rng.IntN(2) == 0 {
			id, n = p.newKey(row), 1
		}
		m := NullValue()
		if rng.IntN(4) > 0 {
			m = emKey(rng)
		}
		return []Step{insert(emTable, "id, m, w", 1, func(int) []Value { return []Value{id, m, w} })}, n
	case k < 126:
		m := NullValue()
		if rng.IntN(4) > 0 {
			m = emKey(rng)
		}
		return []Step{{SQL: "UPDATE " + emTable + " SET m = ?, w = ? WHERE id = ?", Params: []Value{m, w, emKey(rng)}}}, 0
	case k < 135:
		// INSERT into tenanted multi-index bitmap table tn_bm.
		n := 1 + rng.IntN(2)
		return []Step{insert(tbmTable, "id, cat, flag, tags, p, w", n, func(j int) []Value {
			id := p.newKey(row + j)
			if j == 0 && rng.IntN(3) == 0 {
				id = bmKey(rng)
			}
			ref := NullValue()
			if rng.IntN(3) == 0 {
				ref = p.apHot(rng)
			}
			return []Value{id, Int64Value(int64(rng.IntN(4))), bmFlag(rng), bmIntTags(rng), ref, w}
		})}, n
	case k < 143:
		// UPDATE multiple single-column bitmap indexes on tn_bm.
		return []Step{{
			SQL:    "UPDATE " + tbmTable + " SET cat = ?, flag = ?, tags = ?, w = ? WHERE id = ?",
			Params: []Value{Int64Value(int64(rng.IntN(4))), bmFlag(rng), bmIntTags(rng), w, bmKey(rng)},
		}}, 0
	case k < 146:
		// PK-moving UPDATE on tn_bm preserving internal row_id.
		return []Step{{
			SQL:    "UPDATE " + tbmTable + " SET id = ?, cat = ?, flag = ?, tags = ?, w = ? WHERE id = ?",
			Params: []Value{p.newKey(row), Int64Value(int64(rng.IntN(4))), bmFlag(rng), bmIntTags(rng), w, bmKey(rng)},
		}}, 1
	case k < 152:
		// DELETE hot row from tn_bm.
		return []Step{{SQL: "DELETE FROM " + tbmTable + " WHERE id = ?", Params: []Value{bmKey(rng)}}}, 0
	default:
		// TRUNCATE tn_bm (FOR TENANT or scoped) + re-insert verifying row_id non-reuse.
		trunc := Step{SQL: "TRUNCATE TABLE " + tbmTable}
		if rng.IntN(2) == 0 {
			trunc = Step{SQL: "TRUNCATE TABLE " + tbmTable + " FOR TENANT ?", Params: []Value{StringValue(tn)}}
		}
		ins := insert(tbmTable, "id, cat, flag, tags, p, w", 2, func(j int) []Value {
			return []Value{Int64Value(int64(j)), Int64Value(int64(j % 3)), bmFlag(rng), bmIntTags(rng), NullValue(), w}
		})
		return []Step{trunc, ins}, 0
	}
}

// ruleRead returns a read of the tables of the rules: a read that follows
// links with paths, reads the children of each row with ARRAY(<query>) or
// counts them, narrows its rows with IN (<query>), narrows them with an
// index or a unique constraint, or combines multiple single-column bitmap
// indexes with AND, OR, NOT, and Array(T) predicates.
func (p *planner) ruleRead(rng *rand.Rand, tn string, queryOnly bool) Step {
	g := &queryGen{p: p, r: rng, tn: tn, queryOnly: queryOnly}
	where := func(cond string, v Value) {
		if rng.IntN(2) == 0 {
			g.w(" WHERE ", cond)
			g.v(v)
		}
	}
	choice := rng.IntN(16)
	switch {
	case tn != "":
		choice = 7 + rng.IntN(9)
	case !queryOnly:
		choice = rng.IntN(7)
	}
	switch choice {
	case 0:
		g.w("SELECT c.id, c.p, c.p.u, c.p.c FROM ", ncTable, " AS c")
		where("c.p = ", p.npHot(rng))
	case 1:
		g.w("SELECT x.id, x.c, ARRAY(SELECT c.id FROM ", ncTable, " AS c WHERE c.p = x.id ORDER BY id) AS cs FROM ", npTable, " AS x")
		where("x.c = ", Int64Value(int64(rng.IntN(3))))
	case 2:
		g.w("SELECT c.id, c.w FROM ", ncTable, " AS c WHERE c.p IN (SELECT x.id FROM ", npTable, " AS x WHERE x.c = ")
		g.v(Int64Value(int64(rng.IntN(3))))
		g.w(")")
	case 3:
		g.w("SELECT x.id, x.u, x.c FROM ", npTable, " AS x WHERE ")
		switch rng.IntN(3) {
		case 0:
			g.w("x.u = ")
			g.v(p.uniqueValue(rng))
		case 1:
			g.w("x.c = ")
			g.v(Int64Value(int64(rng.IntN(3))))
		default:
			lo := int64(rng.IntN(3))
			g.w("x.c >= ")
			g.v(Int64Value(lo))
			g.w(" AND x.c < ")
			g.v(Int64Value(lo + 1 + int64(rng.IntN(2))))
		}
	case 4:
		// Shared multi-index AND/OR with Array(STRING) has().
		g.w("SELECT x.id, x.cat, x.flag, x.tags FROM ", bmTable, " AS x WHERE (x.cat = ")
		g.v(Int64Value(int64(rng.IntN(3))))
		g.w(" OR x.cat = ")
		g.v(Int64Value(int64(rng.IntN(3))))
		g.w(") AND (x.flag = true OR has(x.tags, ")
		g.v(StringValue([]string{"a", "b", "c"}[rng.IntN(3)]))
		g.w("))")
	case 5:
		// Shared multi-index NOT + has_any().
		g.w("SELECT x.id, x.cat, x.flag, x.tags FROM ", bmTable, " AS x WHERE NOT (x.flag = false) AND has_any(x.tags, ARRAY[")
		g.v(StringValue([]string{"a", "b"}[rng.IntN(2)]))
		g.w(", ")
		g.v(StringValue([]string{"c", "d"}[rng.IntN(2)]))
		g.w("])")
	case 6:
		// Shared REF + has_all() OR combination.
		g.w("SELECT x.id, x.cat, x.p, x.p.c, x.tags FROM ", bmTable, " AS x WHERE x.p = ")
		g.v(p.npHot(rng))
		g.w(" OR has_all(x.tags, ARRAY[")
		g.v(StringValue("a"))
		g.w(", ")
		g.v(StringValue([]string{"b", "c"}[rng.IntN(2)]))
		g.w("])")
	case 7:
		lo := int64(2 * (startAmount - 60 + rng.IntN(121)))
		g.w("SELECT x.id, x.n, x.d FROM ", apTable, " AS x WHERE x.d >= ")
		g.v(Int64Value(lo))
		g.w(" AND x.d < ")
		g.v(Int64Value(lo + int64(2+rng.IntN(60))))
	case 8:
		g.w("SELECT x.id, x.n, x.d, ARRAY(SELECT c.k FROM ", acTable, " AS c WHERE c.p = x.id ORDER BY k) AS ks, ",
			"(SELECT count(*) FROM ", acTable, " AS c WHERE c.p = x.id) AS cn FROM ", apTable, " AS x")
		where("x.id = ", p.apHot(rng))
	case 9:
		g.w("SELECT c.p, c.k, c.p.n, c.p.d FROM ", acTable, " AS c")
		where("c.p = ", p.apHot(rng))
	case 10:
		g.w(pathsAndChildren)
		where("e.id = ", emKey(rng))
	case 11:
		g.w("SELECT c.k, c.w FROM ", acTable, " AS c WHERE c.p IN (SELECT x.id FROM ", apTable, " AS x WHERE x.d >= ")
		g.v(Int64Value(int64(2 * startAmount)))
		g.w(")")
	case 12:
		// Tenanted multi-index range + IS NULL / has() OR combination.
		lo := int64(rng.IntN(3))
		g.w("SELECT x.g, x.id, x.cat, x.flag, x.tags FROM ", tbmTable, " AS x WHERE x.cat >= ")
		g.v(Int64Value(lo))
		g.w(" AND x.cat < ")
		g.v(Int64Value(lo + 2))
		g.w(" AND (x.flag IS NULL OR has(x.tags, ")
		g.v(Int64Value(int64(1 + rng.IntN(3))))
		g.w("))")
	case 13:
		// Tenanted multi-index NOT + has_any().
		g.w("SELECT x.g, x.id, x.cat, x.flag, x.tags FROM ", tbmTable, " AS x WHERE NOT (x.flag = false) AND has_any(x.tags, ARRAY[")
		g.v(Int64Value(int64(1 + rng.IntN(2))))
		g.w(", ")
		g.v(Int64Value(int64(3 + rng.IntN(2))))
		g.w("])")
	case 14:
		// Tenanted REF + has_all() OR combination.
		g.w("SELECT x.g, x.id, x.cat, x.p, x.p.d, x.tags FROM ", tbmTable, " AS x WHERE x.p = ")
		g.v(p.apHot(rng))
		g.w(" OR has_all(x.tags, ARRAY[")
		g.v(Int64Value(1))
		g.w(", ")
		g.v(Int64Value(int64(2 + rng.IntN(2))))
		g.w("])")
	default:
		g.w("SELECT x.id, x.g, x.n FROM ", apTable, " AS x WHERE x.id = ")
		g.v(p.apHot(rng))
	}
	return g.step()
}

// ruleFinalReads returns the Queries that read every table of the rules
// after the load.
func ruleFinalReads() []txOp {
	ops := make([]txOp, 0, len(ruleTables))
	for _, name := range ruleTables {
		ops = append(ops, txOp{method: MethodQuery, steps: []Step{selectAll(name)}})
	}
	return ops
}
