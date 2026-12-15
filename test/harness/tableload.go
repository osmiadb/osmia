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
// Some writes have ON ROW ERROR SKIP (skipOp): inserts into npTable of rows
// that conflict on their keys, take a contended value of u, or fail in an
// expression, with ON CONFLICT DO NOTHING or DO UPDATE at times, inserts
// into ncTable from unnest of a parameter of rows whose links name no row,
// and inserts into apTable of rows that break its CHECK constraints after
// they took their numbers, followed by an insert into acTable of a child of
// the last row that the insert wrote, through last_insert_value(). Others
// have ON CONFLICT and RETURNING without ON ROW ERROR SKIP, and some go with
// dry_run.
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
	npTable      = "np"
	ncTable      = "nc"
	apTable      = "ap"
	acTable      = "ac"
	emTable      = "em"
	bmTable      = "bm"
	tbmTable     = "tn_bm"
	nomIDType    = "nom_id"
	nomCodeType  = "nom_code"
	nomUIDType   = "nom_uid"
	nomTable     = "nom_t"
	cpTable      = "cp"
	cp2Table     = "cp2"
	ccTable      = "cc"
	ccPKTable    = "cc_pk"
	shCfgTable   = "sh_cfg"
	tnShOutTable = "tn_sh_out"
)

// The statements that create the tables of the load of the rules of the
// tables, in the order of the setup: a table comes before the tables whose
// links name it.
var createRuleTables = []string{
	"CREATE TABLE " + npTable + " (id INT64, u Nullable(INT64), c INT64, w STRING, PRIMARY KEY (id), UNIQUE (u), INDEX (c))",
	"CREATE TABLE " + ncTable + " (id INT64, p INT64, w STRING, PRIMARY KEY (id), INDEX (p), LINK pl (p) TO " + npTable + " ENFORCED)",
	"CREATE TABLE " + apTable + " (g h_tenant, id INT64 AUTO_INCREMENT, n INT64, d INT64 AS (n * 2) STORED, w STRING, " +
		"PRIMARY KEY (id), CHECK (n >= 0), CHECK (d <= " + fmt.Sprint(2*apMaxAmount) + "), INDEX (d)) TENANT KEY (g)",
	"CREATE TABLE " + acTable + " (g h_tenant, p INT64, k INT64, w STRING, PRIMARY KEY (p, k), LINK pl (p) TO " + apTable + " ENFORCED) TENANT KEY (g)",
	"CREATE TABLE " + emTable + " (g h_tenant, id INT64, m Nullable(INT64), w STRING, PRIMARY KEY (id), INDEX (m), LINK ml (m) TO " + emTable + " ENFORCED) TENANT KEY (g)",
	"CREATE TABLE " + bmTable + " (id INT64, cat INT64, flag Nullable(BOOL), tags Array(STRING), p Nullable(INT64), w STRING, " +
		"PRIMARY KEY (id), INDEX (p), INDEX (cat), INDEX (flag), INDEX (tags), LINK pl (p) TO " + npTable + " ENFORCED)",
	"CREATE TABLE " + tbmTable + " (g h_tenant, id INT64, cat INT64, flag Nullable(BOOL), tags Array(INT64), p Nullable(INT64), w STRING, " +
		"PRIMARY KEY (id), INDEX (p), INDEX (cat), INDEX (flag), INDEX (tags), LINK pl (p) TO " + apTable + " ENFORCED) TENANT KEY (g)",
	"CREATE TYPE " + nomIDType + " AS INT64",
	"CREATE TYPE " + nomCodeType + " AS STRING",
	"CREATE TYPE " + nomUIDType + " AS UUID",
	"CREATE TABLE " + nomTable + " (id " + nomIDType + ", code " + nomCodeType + ", uid Nullable(" + nomUIDType + "), w STRING, PRIMARY KEY (id), INDEX (code))",
	"CREATE TABLE " + cpTable + " (g h_tenant, a INT64, b INT64, rank Nullable(INT64), w STRING, PRIMARY KEY (a, b), INDEX (rank)) TENANT KEY (g)",
	"CREATE TABLE " + cp2Table + " (g h_tenant, a INT64, c INT64, label STRING, PRIMARY KEY (a, c)) TENANT KEY (g)",
	"CREATE TABLE " + ccTable + " (g h_tenant, id INT64, a Nullable(INT64), b Nullable(INT64), c Nullable(INT64), w STRING, " +
		"PRIMARY KEY (id), INDEX (a), INDEX (b), INDEX (c), LINK l1 (a, b) TO " + cpTable + " ENFORCED, LINK l2 (a, c) TO " + cp2Table + " ENFORCED) TENANT KEY (g)",
	"CREATE TABLE " + ccPKTable + " (g h_tenant, a INT64, b INT64, seq INT64, w STRING, PRIMARY KEY (a, b, seq), LINK lp (a, b) TO " + cpTable + " ENFORCED) TENANT KEY (g)",
	"CREATE TABLE " + shCfgTable + " (k INT64, v INT64, tag STRING, w STRING, PRIMARY KEY (k), INDEX (v)) SHARED",
	"CREATE TABLE " + tnShOutTable + " (g h_tenant, k INT64, cfg_k INT64, seen_v INT64, w STRING, PRIMARY KEY (k)) TENANT KEY (g)",
}

// ruleTables are the names of the tables of the load of the rules of the
// tables, and ruleTenantTables those of them with the tenant column g.
var (
	ruleTables       = []string{npTable, ncTable, apTable, acTable, emTable, bmTable, tbmTable, nomTable, cpTable, cp2Table, ccTable, ccPKTable, shCfgTable, tnShOutTable}
	ruleTenantTables = []string{apTable, acTable, emTable, tbmTable, cpTable, cp2Table, ccTable, ccPKTable, tnShOutTable}
)

// shCfgHotKeys is the number of hot keys (0..shCfgHotKeys-1) in sh_cfg updated
// concurrently by Shard 0 workers; shCfgStraddleKey is reserved for the planned
// Shard 0 SHARED OCC straddle.
const (
	shCfgHotKeys     = 3
	shCfgStraddleKey = 10
	cpHotDim         = 2
	ccSetupRows      = 6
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
const pathsAndChildren = "SELECT e.id, e.m, e.ml.w, e.ml.ml.id, ARRAY(SELECT r.id FROM " + emTable + " AS r WHERE r.m = e.id AND r.g = e.g ORDER BY id) AS rs FROM " + emTable + " AS e"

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

// ruleCreateSteps returns the DDL statements that create the tenant type and
// the tables and indexes of the load of the rules.
func ruleCreateSteps() []Step {
	steps := make([]Step, 0, 1+len(createRuleTables))
	steps = append(steps, Step{SQL: createTenantType})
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
	var nom, shCfg tuples
	for i := range 3 {
		nom.add(Int64Value(int64(i)), StringValue(fmt.Sprintf("c%d", i)), NullValue(), p.writer())
	}
	for i := range shCfgHotKeys {
		shCfg.add(Int64Value(int64(i)), Int64Value(int64(10*(i+1))), StringValue("init"), p.writer())
	}
	shCfg.add(Int64Value(shCfgStraddleKey), Int64Value(100), StringValue("straddle_init"), p.writer())
	return []Step{
		np.step("INSERT INTO " + npTable + " (id, u, c, w)"),
		nc.step("INSERT INTO " + ncTable + " (id, p, w)"),
		bm.step("INSERT INTO " + bmTable + " (id, cat, flag, tags, p, w)"),
		nom.step("INSERT INTO " + nomTable + " (id, code, uid, w)"),
		shCfg.step("INSERT INTO " + shCfgTable + " (k, v, tag, w)"),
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
	var cp, cp2, cc, ccPK, shOut tuples
	// Four composite parents: duplicate rank 10 on (0,0) and (1,0), rank 20 on (0,1), NULL rank on (1,1).
	cp.add(Int64Value(0), Int64Value(0), Int64Value(10), p.writer())
	cp.add(Int64Value(0), Int64Value(1), Int64Value(20), p.writer())
	cp.add(Int64Value(1), Int64Value(0), Int64Value(10), p.writer())
	cp.add(Int64Value(1), Int64Value(1), NullValue(), p.writer())
	cp2.add(Int64Value(0), Int64Value(0), StringValue("l00"))
	cp2.add(Int64Value(0), Int64Value(1), StringValue("l01"))
	cp2.add(Int64Value(1), Int64Value(0), StringValue("l10"))
	cp2.add(Int64Value(1), Int64Value(1), StringValue("l11"))
	// Six composite-link children covering full links, duplicate parent ranks,
	// target-NULL rank with partial-NULL l2 (a=1, b=1, c=NULL),
	// partial-NULL l1 with valid l2 (a=0, b=NULL, c=0), and all-NULL.
	cc.add(Int64Value(0), Int64Value(0), Int64Value(0), Int64Value(0), p.writer())
	cc.add(Int64Value(1), Int64Value(0), Int64Value(1), Int64Value(1), p.writer())
	cc.add(Int64Value(2), Int64Value(1), Int64Value(0), Int64Value(0), p.writer())
	cc.add(Int64Value(3), Int64Value(1), Int64Value(1), NullValue(), p.writer())
	cc.add(Int64Value(4), Int64Value(0), NullValue(), Int64Value(0), p.writer())
	cc.add(Int64Value(5), NullValue(), NullValue(), NullValue(), p.writer())
	ccPK.add(Int64Value(0), Int64Value(0), Int64Value(0), p.writer())
	ccPK.add(Int64Value(1), Int64Value(0), Int64Value(0), p.writer())
	shOut.add(Int64Value(0), Int64Value(0), Int64Value(10), p.writer())
	return []Step{
		ap.step("INSERT INTO " + apTable + " (n, w)"),
		ac.step("INSERT INTO " + acTable + " (p, k, w)"),
		em.step("INSERT INTO " + emTable + " (id, m, w)"),
		tbm.step("INSERT INTO " + tbmTable + " (id, cat, flag, tags, p, w)"),
		cp.step("INSERT INTO " + cpTable + " (a, b, rank, w)"),
		cp2.step("INSERT INTO " + cp2Table + " (a, c, label)"),
		cc.step("INSERT INTO " + ccTable + " (id, a, b, c, w)"),
		ccPK.step("INSERT INTO " + ccPKTable + " (a, b, seq, w)"),
		shOut.step("INSERT INTO " + tnShOutTable + " (k, cfg_k, seen_v, w)"),
	}
}

// tuples are the rows of an INSERT ... VALUES whose values are parameters.
type tuples struct {
	texts  []string
	params []Value
}

// add adds a row with the values vs.
func (ts *tuples) add(vs ...Value) {
	ts.texts = append(ts.texts, "("+paramMarks(len(ts.params), len(vs))+")")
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
	case k < 24:
		return txOp{method: MethodQuery, tenant: tn, steps: []Step{p.ruleRead(rng, tn, tn == "")}}
	case tn != "" && k < 28:
		// SH-1 negative probe: tenanted write to SHARED table or tenanted read of non-SHARED non-tenant table.
		if rng.IntN(2) == 0 {
			return txOp{
				method: MethodExecuteTx,
				tenant: tn,
				probe:  true,
				steps:  []Step{{SQL: "UPDATE " + shCfgTable + " SET v = $p1, w = $p2 WHERE k = $p3", Params: []Value{Int64Value(99), p.writer(), Int64Value(0)}}},
			}
		}
		return txOp{
			method: MethodQuery,
			tenant: tn,
			probe:  true,
			steps:  []Step{{SQL: "SELECT id, c FROM " + npTable + " WHERE id = $p1", Params: []Value{Int64Value(0)}}},
		}
	case tn != "" && k < 35:
		// Interactive Transaction reading SHARED table on Shard 0 and writing tenanted table on Data Shard.
		cfgK := Int64Value(int64(rng.IntN(shCfgHotKeys)))
		outK := p.newKey(0)
		w := p.writer()
		rest := p.markedIn(tn, []Step{{
			SQL:    "INSERT INTO " + tnShOutTable + " (k, cfg_k, seen_v, w) VALUES ($p1, $p2, $p3, $p4)",
			Params: []Value{outK, cfgK, Int64Value(0), w},
		}})
		return txOp{
			method: MethodTransaction,
			tenant: tn,
			steps:  []Step{{SQL: "SELECT k, v, tag FROM " + shCfgTable + " WHERE k = $p1", Params: []Value{cfgK}}},
			decide: func(res []StepResult) ([]Step, bool) {
				seenV := Int64Value(0)
				if len(res) > 0 && len(res[0].Rows) > 0 && len(res[0].Rows[0]) >= 2 && res[0].Rows[0][1].Int64 != nil {
					seenV = Int64Value(*res[0].Rows[0][1].Int64)
				}
				steps := slices.Clone(rest)
				steps[0].Params = []Value{outK, cfgK, seenV, w}
				return steps, false
			},
		}
	case k < 42:
		steps := []Step{p.ruleRead(rng, tn, false)}
		if rng.IntN(2) == 0 {
			steps = append(steps, p.ruleRead(rng, tn, false))
		}
		if rng.IntN(3) > 0 {
			steps = p.markedIn(tn, steps)
		}
		op = txOp{method: MethodExecuteTx, tenant: tn, steps: steps}
	case k < 48:
		return p.skipOp(rng, tn)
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
	choice := rng.IntN(92)
	if tn != "" {
		choice = 92 + rng.IntN(124)
	}
	cpCoord := func() Value { return Int64Value(int64(rng.IntN(cpHotDim))) }
	cpRank := func() Value {
		switch rng.IntN(4) {
		case 0:
			return Int64Value(10)
		case 1:
			return Int64Value(20)
		case 2:
			return Int64Value(30)
		default:
			return NullValue()
		}
	}
	ccKey := func() Value { return Int64Value(int64(rng.IntN(ccSetupRows))) }
	shCfgKey := func() Value { return Int64Value(int64(rng.IntN(shCfgHotKeys))) }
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
		return []Step{{SQL: "UPDATE " + npTable + " SET c = $p1, w = $p2 WHERE id = $p3", Params: []Value{Int64Value(int64(rng.IntN(3))), w, p.npHot(rng)}}}, 0
	case k < 27:
		return []Step{{SQL: "UPDATE " + npTable + " SET u = $p1, w = $p2 WHERE id = $p3", Params: []Value{p.uniqueValue(rng), w, p.npHot(rng)}}}, 0
	case k < 36:
		n := 1 + rng.IntN(2)
		return []Step{insert(ncTable, "id, p, w", n, func(j int) []Value { return []Value{p.newKey(row + j), p.npHot(rng), w} })}, n
	case k < 42:
		id := p.npHot(rng)
		del := Step{SQL: "DELETE FROM " + npTable + " WHERE id = $p1", Params: []Value{id}}
		if rng.IntN(2) == 0 {
			return []Step{{SQL: "DELETE FROM " + ncTable + " WHERE p = $p1", Params: []Value{id}}, del}, 0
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
			SQL:    "UPDATE " + bmTable + " SET cat = $p1, flag = $p2, tags = $p3, w = $p4 WHERE id = $p5",
			Params: []Value{Int64Value(int64(rng.IntN(4))), bmFlag(rng), bmStrTags(rng), w, bmKey(rng)},
		}}, 0
	case k < 72:
		// DELETE hot non-sentinel row from bm.
		return []Step{{SQL: "DELETE FROM " + bmTable + " WHERE id = $p1", Params: []Value{bmKey(rng)}}}, 0
	case k < 82:
		// UPDATE SHARED table sh_cfg on Shard 0 concurrently with tenanted readers/writers.
		return []Step{{
			SQL:    "UPDATE " + shCfgTable + " SET v = v + 1, tag = $p1, w = $p2 WHERE k = $p3",
			Params: []Value{StringValue(fmt.Sprintf("t%d", rng.IntN(5))), w, shCfgKey()},
		}}, 0
	case k < 87:
		// INSERT into nominal-typed table nom_t using deterministic UUID and typed parameters.
		id := p.newKey(row)
		uid := UUIDValue(fmt.Sprintf("01900000-0000-7000-8000-%012x", uint64(*id.Int64)&0xffffffffffff))
		return []Step{{
			SQL:    "INSERT INTO " + nomTable + " (id, code, uid, w) VALUES ($p1, $p2, $p3, $p4)",
			Params: []Value{id, StringValue(fmt.Sprintf("c%d", rng.IntN(4))), uid, w},
		}}, 1
	case k < 92:
		// UPDATE nominal-typed table nom_t.
		return []Step{{
			SQL:    "UPDATE " + nomTable + " SET code = $p1, w = $p2 WHERE id = $p3",
			Params: []Value{StringValue(fmt.Sprintf("c%d", rng.IntN(4))), w, Int64Value(int64(rng.IntN(3)))},
		}}, 0
	case k < 103:
		s := insert(apTable, "n, w", 1+rng.IntN(2), func(int) []Value { return []Value{Int64Value(startAmount), w} })
		if rng.IntN(2) == 0 {
			s.SQL += " RETURNING id, n, d"
		}
		return []Step{s}, 0
	case k < 114:
		s := Step{SQL: "UPDATE " + apTable + " SET n = n + $p1, w = $p2 WHERE id = $p3", Params: []Value{Int64Value(int64(rng.IntN(121) - 60)), w, p.apHot(rng)}}
		if rng.IntN(3) == 0 {
			s.SQL += " RETURNING id, n, d"
		}
		return []Step{s}, 0
	case k < 123:
		n := 1 + rng.IntN(2)
		return []Step{insert(acTable, "p, k, w", n, func(j int) []Value { return []Value{p.apHot(rng), p.newKey(row + j), w} })}, n
	case k < 128:
		id := p.apHot(rng)
		del := Step{SQL: "DELETE FROM " + apTable + " WHERE id = $p1", Params: []Value{id}}
		if rng.IntN(2) == 0 {
			return []Step{{SQL: "DELETE FROM " + acTable + " WHERE p = $p1", Params: []Value{id}}, del}, 0
		}
		return []Step{del}, 0
	case k < 134:
		id := emKey(rng)
		return []Step{{SQL: "DELETE FROM " + emTable + " WHERE id = $p1 OR m = $p2", Params: []Value{id, id}}}, 0
	case k < 140:
		id, n := emKey(rng), 0
		if rng.IntN(2) == 0 {
			id, n = p.newKey(row), 1
		}
		m := NullValue()
		if rng.IntN(4) > 0 {
			m = emKey(rng)
		}
		return []Step{insert(emTable, "id, m, w", 1, func(int) []Value { return []Value{id, m, w} })}, n
	case k < 146:
		m := NullValue()
		if rng.IntN(4) > 0 {
			m = emKey(rng)
		}
		return []Step{{SQL: "UPDATE " + emTable + " SET m = $p1, w = $p2 WHERE id = $p3", Params: []Value{m, w, emKey(rng)}}}, 0
	case k < 155:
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
	case k < 163:
		// UPDATE multiple single-column bitmap indexes on tn_bm.
		return []Step{{
			SQL:    "UPDATE " + tbmTable + " SET cat = $p1, flag = $p2, tags = $p3, w = $p4 WHERE id = $p5",
			Params: []Value{Int64Value(int64(rng.IntN(4))), bmFlag(rng), bmIntTags(rng), w, bmKey(rng)},
		}}, 0
	case k < 172:
		// DELETE hot row from tn_bm.
		return []Step{{SQL: "DELETE FROM " + tbmTable + " WHERE id = $p1", Params: []Value{bmKey(rng)}}}, 0
	case k < 174:
		// TRUNCATE tn_bm + re-insert verifying row_id non-reuse.
		trunc := Step{SQL: "TRUNCATE TABLE " + tbmTable}
		ins := insert(tbmTable, "id, cat, flag, tags, p, w", 2, func(j int) []Value {
			return []Value{Int64Value(int64(j)), Int64Value(int64(j % 3)), bmFlag(rng), bmIntTags(rng), NullValue(), w}
		})
		return []Step{trunc, ins}, 0
	case k < 182:
		// DELETE composite-LINK parent cp (sometimes clearing children first, sometimes racing directly).
		a, b := cpCoord(), cpCoord()
		del := Step{SQL: "DELETE FROM " + cpTable + " WHERE a = $p1 AND b = $p2", Params: []Value{a, b}}
		if rng.IntN(2) == 0 {
			return []Step{
				{SQL: "DELETE FROM " + ccTable + " WHERE a = $p1 AND b = $p2", Params: []Value{a, b}},
				{SQL: "DELETE FROM " + ccPKTable + " WHERE a = $p1 AND b = $p2", Params: []Value{a, b}},
				del,
			}, 0
		}
		return []Step{del}, 0
	case k < 187:
		// INSERT or UPDATE composite-LINK parent cp (including duplicate ranks and NULL ranks).
		a, b := cpCoord(), cpCoord()
		if rng.IntN(2) == 0 {
			return []Step{insert(cpTable, "a, b, rank, w", 1, func(int) []Value { return []Value{a, b, cpRank(), w} })}, 0
		}
		return []Step{{SQL: "UPDATE " + cpTable + " SET rank = $p1, w = $p2 WHERE a = $p3 AND b = $p4", Params: []Value{cpRank(), w, a, b}}}, 0
	case k < 195:
		// INSERT into composite-LINK child cc (full link, partial-NULL, or all-NULL) racing with DELETE FROM cp.
		n := 1 + rng.IntN(2)
		return []Step{insert(ccTable, "id, a, b, c, w", n, func(j int) []Value {
			id := p.newKey(row + j)
			switch rng.IntN(4) {
			case 0:
				return []Value{id, cpCoord(), NullValue(), cpCoord(), w}
			case 1:
				return []Value{id, NullValue(), cpCoord(), NullValue(), w}
			default:
				return []Value{id, cpCoord(), cpCoord(), cpCoord(), w}
			}
		})}, n
	case k < 201:
		// Standalone FROM unnest(?) AS u(...) batch INSERT into cc (including partial-NULL and empty arrays).
		if rng.IntN(6) == 0 {
			return []Step{{
				SQL:    "INSERT INTO " + ccTable + " (id, a, b, c, w) SELECT u.id, u.a, u.b, u.c, u.w FROM unnest($p1) AS u(id, a, b, c, w)",
				Params: []Value{ArrayValue()},
			}}, 0
		}
		r1 := StructValue(p.newKey(row), cpCoord(), cpCoord(), cpCoord(), w)
		r2 := StructValue(p.newKey(row+1), cpCoord(), NullValue(), cpCoord(), w)
		return []Step{{
			SQL:    "INSERT INTO " + ccTable + " (id, a, b, c, w) SELECT u.id, u.a, u.b, u.c, u.w FROM unnest($p1) AS u(id, a, b, c, w)",
			Params: []Value{ArrayValue(r1, r2)},
		}}, 2
	case k < 206:
		// INSERT into PK-prefix composite-LINK child cc_pk racing with DELETE FROM cp.
		return []Step{insert(ccPKTable, "a, b, seq, w", 1, func(int) []Value {
			return []Value{cpCoord(), cpCoord(), p.newKey(row), w}
		})}, 1
	case k < 210:
		// UPDATE or DELETE composite-LINK child cc (or exercise non_null NOT_NULL_VIOLATION on NULL a).
		switch rng.IntN(3) {
		case 0:
			return []Step{{SQL: "DELETE FROM " + ccTable + " WHERE id = $p1", Params: []Value{ccKey()}}}, 0
		case 1:
			return []Step{{SQL: "UPDATE " + ccTable + " SET a = $p1, b = $p2, w = $p3 WHERE id = $p4", Params: []Value{cpCoord(), cpCoord(), w, ccKey()}}}, 0
		default:
			return []Step{{SQL: "UPDATE " + ccTable + " SET w = $p1 WHERE non_null(a) >= 0", Params: []Value{w}}}, 0
		}
	default:
		// Tenanted ExecuteTx reading SHARED table sh_cfg and writing tenanted table tn_sh_out.
		cfgK := shCfgKey()
		return []Step{
			{SQL: "SELECT k, v, tag FROM " + shCfgTable + " WHERE k = $p1", Params: []Value{cfgK}},
			{
				SQL:    "INSERT INTO " + tnShOutTable + " (k, cfg_k, seen_v, w) SELECT $p1, k, v, $p2 FROM " + shCfgTable + " WHERE k = $p3",
				Params: []Value{p.newKey(row), w, cfgK},
			},
		}, 1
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
	choice := rng.IntN(22)
	switch {
	case tn != "":
		choice = 9 + rng.IntN(13)
	case !queryOnly:
		choice = rng.IntN(9)
	}
	// A Query without a tenant reads the tables with a tenant column of the
	// choices from 9 on, but the SHARED table of 20, across the tenants.
	if tn == "" && choice >= 9 && choice != 20 {
		g.w("CROSS TENANT ")
	}
	switch choice {
	case 0:
		g.w("SELECT c.id, c.p, c.pl.u, c.pl.c FROM ", ncTable, " AS c")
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
		// Shared LINK + has_all() OR combination.
		g.w("SELECT x.id, x.cat, x.p, x.pl.c, x.tags FROM ", bmTable, " AS x WHERE x.p = ")
		g.v(p.npHot(rng))
		g.w(" OR has_all(x.tags, ARRAY[")
		g.v(StringValue("a"))
		g.w(", ")
		g.v(StringValue([]string{"b", "c"}[rng.IntN(2)]))
		g.w("])")
	case 7:
		// Nominal-typed table read with short-circuit non_null().
		g.w("SELECT x.id, x.code, non_null(x.uid) AS uid_nn FROM ", nomTable, " AS x WHERE x.uid IS NOT NULL")
	case 8:
		// SHARED table read on Shard 0.
		g.w("SELECT k, v, tag FROM ", shCfgTable, " WHERE k = ")
		g.v(Int64Value(int64(rng.IntN(shCfgHotKeys))))
	case 9:
		lo := int64(2 * (startAmount - 60 + rng.IntN(121)))
		g.w("SELECT x.id, x.n, x.d FROM ", apTable, " AS x WHERE x.d >= ")
		g.v(Int64Value(lo))
		g.w(" AND x.d < ")
		g.v(Int64Value(lo + int64(2+rng.IntN(60))))
	case 10:
		g.w("SELECT x.id, x.n, x.d, ARRAY(SELECT c.k FROM ", acTable, " AS c WHERE c.p = x.id AND c.g = x.g ORDER BY k) AS ks, ",
			"(SELECT count(*) FROM ", acTable, " AS c WHERE c.p = x.id AND c.g = x.g) AS cn FROM ", apTable, " AS x")
		where("x.id = ", p.apHot(rng))
	case 11:
		g.w("SELECT c.p, c.k, c.pl.n, c.pl.d FROM ", acTable, " AS c")
		where("c.p = ", p.apHot(rng))
	case 12:
		g.w(pathsAndChildren)
		where("e.id = ", emKey(rng))
	case 13:
		g.w("SELECT c.k, c.w FROM ", acTable, " AS c WHERE c.p IN (SELECT x.id FROM ", apTable, " AS x WHERE x.d >= ")
		g.v(Int64Value(int64(2 * startAmount)))
		g.w(")")
	case 14:
		// Tenanted multi-index range + IS NULL / has() OR combination.
		lo := int64(rng.IntN(3))
		g.w("SELECT x.g, x.id, x.cat, x.flag, x.tags FROM ", tbmTable, " AS x WHERE x.cat >= ")
		g.v(Int64Value(lo))
		g.w(" AND x.cat < ")
		g.v(Int64Value(lo + 2))
		g.w(" AND (x.flag IS NULL OR has(x.tags, ")
		g.v(Int64Value(int64(1 + rng.IntN(3))))
		g.w("))")
	case 15:
		// Tenanted multi-index NOT + has_any().
		g.w("SELECT x.g, x.id, x.cat, x.flag, x.tags FROM ", tbmTable, " AS x WHERE NOT (x.flag = false) AND has_any(x.tags, ARRAY[")
		g.v(Int64Value(int64(1 + rng.IntN(2))))
		g.w(", ")
		g.v(Int64Value(int64(3 + rng.IntN(2))))
		g.w("])")
	case 16:
		// Tenanted LINK + has_all() OR combination.
		g.w("SELECT x.g, x.id, x.cat, x.p, x.pl.d, x.tags FROM ", tbmTable, " AS x WHERE x.p = ")
		g.v(p.apHot(rng))
		g.w(" OR has_all(x.tags, ARRAY[")
		g.v(Int64Value(1))
		g.w(", ")
		g.v(Int64Value(int64(2 + rng.IntN(2))))
		g.w("])")
	case 17:
		// Composite LINK multi-field projection x.(...) on column-sharing partial-NULL links.
		g.w("SELECT s.id, s.l1.(a, rank AS r, w), s.l2.(label) FROM ", ccTable, " AS s")
		where("s.a = ", Int64Value(int64(rng.IntN(cpHotDim))))
	case 18:
		// 2-column correlated scalar subquery returning Nullable(Struct(id, w)).
		g.w("SELECT p.a, p.b, (SELECT ch.id, ch.w FROM ", ccTable, " AS ch WHERE ch.a = p.a AND ch.b = p.b AND ch.g = p.g ORDER BY id LIMIT 1) AS first_c FROM ", cpTable, " AS p")
	case 19:
		// Short-circuit guarded non_null() on nullable composite LINK column.
		g.w("SELECT s.id, non_null(s.a) AS a_nn, s.l1.rank FROM ", ccTable, " AS s WHERE s.a IS NOT NULL AND non_null(s.a) >= ")
		g.v(Int64Value(0))
	case 20:
		// Tenanted Query reading SHARED table sh_cfg (verifying TX-4 read-after-write visibility).
		g.w("SELECT k, v, tag FROM ", shCfgTable, " ORDER BY k")
	default:
		g.w("SELECT x.id, x.g, x.n FROM ", apTable, " AS x WHERE x.id = ")
		g.v(p.apHot(rng))
	}
	return g.step()
}

// ruleFinalReads returns the Queries that read every table of the rules
// after the load, with CROSS TENANT for the tables with a tenant column.
func ruleFinalReads() []txOp {
	ops := make([]txOp, 0, len(ruleTables))
	for _, name := range ruleTables {
		step := selectAll(name)
		if slices.Contains(ruleTenantTables, name) {
			step.SQL = "CROSS TENANT " + step.SQL
		}
		ops = append(ops, txOp{method: MethodQuery, steps: []Step{step}})
	}
	return ops
}

// skipOp returns a batch with the tenant ID tn, or with none when tn is "",
// that writes the tables of the rules with ON ROW ERROR SKIP, or with ON
// CONFLICT and RETURNING, with the random numbers of rng. A batch without a
// tenant ID goes with dry_run at times, and then has no marker.
func (p *planner) skipOp(rng *rand.Rand, tn string) txOp {
	var steps []Step
	switch {
	case tn != "":
		steps = p.apSkip(rng)
	case rng.IntN(3) == 0:
		steps = []Step{p.ncSkip(rng)}
	case rng.IntN(3) == 0:
		steps = []Step{p.npUpsert(rng)}
	default:
		steps = []Step{p.npSkip(rng)}
	}
	if tn == "" && rng.IntN(4) == 0 {
		return txOp{method: MethodExecuteTx, steps: steps, dryRun: true}
	}
	op := txOp{method: MethodExecuteTx, tenant: tn, steps: p.markedIn(tn, steps)}
	if rng.IntN(100) < sameStatementsPercent {
		op.method, op.rollback = MethodTransaction, rng.IntN(rollbackOneIn) == 0
	}
	return op
}

// npSkip returns an INSERT into npTable with ON ROW ERROR SKIP of two to four
// rows: at keys of the batch alone, at hot keys, or at the key of the row
// before it, with contended values of u, and a value of c that is a
// parameter, a CAST of a string that is a number or the marker of the names
// of the events, which fails with INVALID_VALUE and which no error may
// hold, a NULLIF that gives NULL, a division by 0, or a count of the rows of
// npTable at the key of the row before it, which reads the state before the
// statement. It has ON CONFLICT DO NOTHING or DO UPDATE at times, and
// RETURNING at times.
func (p *planner) npSkip(rng *rand.Rand) Step {
	w := p.writer()
	n := 2 + rng.IntN(3)
	var params []Value
	add := func(v Value) string {
		params = append(params, v)
		return mark(len(params) - 1)
	}
	var rows []string
	ids := make([]Value, n)
	for j := range n {
		ids[j] = p.newKey(j)
		switch r := rng.IntN(6); {
		case r < 2:
			ids[j] = p.npHot(rng)
		case r == 2 && j > 0:
			ids[j] = ids[j-1]
		}
		var c string
		switch rng.IntN(7) {
		case 0:
			c = "CAST(lower(" + add(StringValue(fmt.Sprint(rng.IntN(3)))) + ") AS INT64)"
		case 1:
			c = "CAST(lower(" + add(StringValue(markerEventName+"-c")) + ") AS INT64)"
		case 2:
			v := Int64Value(int64(rng.IntN(3)))
			c = "NULLIF(CAST(" + add(v) + " AS INT64), CAST(" + add(v) + " AS INT64))"
		case 3:
			c = "CAST(" + add(Int64Value(2)) + " AS INT64) / CAST(" + add(Int64Value(int64(rng.IntN(2)))) + " AS INT64)"
		case 4:
			at := ids[max(j-1, 0)]
			c = "(SELECT count(*) FROM " + npTable + " AS x WHERE x.id = " + add(at) + ")"
		default:
			c = add(Int64Value(int64(rng.IntN(3))))
		}
		rows = append(rows, "("+add(ids[j])+", "+add(p.uniqueValue(rng))+", "+c+", "+add(w)+")")
	}
	sql := "INSERT INTO " + npTable + " (id, u, c, w) VALUES " + strings.Join(rows, ", ")
	switch rng.IntN(4) {
	case 1:
		sql += " ON CONFLICT (id) DO NOTHING"
	case 2:
		sql += " ON CONFLICT (id) DO UPDATE SET c = excluded.c, w = excluded.w"
	case 3:
		sql += " ON CONFLICT (id) DO UPDATE SET c = excluded.c, w = excluded.w WHERE " + npTable + ".c <> excluded.c"
	}
	sql += " ON ROW ERROR SKIP"
	if rng.IntN(2) == 0 {
		sql += " RETURNING id, u, c"
	}
	return Step{SQL: sql, Params: params}
}

// npUpsert returns an INSERT ... ON CONFLICT with RETURNING and without ON
// ROW ERROR SKIP into npTable of two or three rows at distinct keys, of the
// batch alone or hot, with no value of u: DO NOTHING leaves the rows at
// keys that rows hold, and DO UPDATE with WHERE the rows whose c it would
// not change, so the rows that it returns can leave out input rows.
func (p *planner) npUpsert(rng *rand.Rand) Step {
	w := p.writer()
	var ts tuples
	hot := rng.Perm(p.rules.hot)
	for j := range 2 + rng.IntN(2) {
		id := p.newKey(j)
		if j < len(hot) && rng.IntN(2) == 0 {
			id = Int64Value(int64(hot[j]))
		}
		ts.add(id, NullValue(), Int64Value(int64(rng.IntN(3))), w)
	}
	st := ts.step("INSERT INTO " + npTable + " (id, u, c, w)")
	if rng.IntN(2) == 0 {
		st.SQL += " ON CONFLICT (id) DO NOTHING RETURNING id"
	} else {
		st.SQL += " ON CONFLICT (id) DO UPDATE SET c = excluded.c, w = excluded.w WHERE " + npTable + ".c <> excluded.c RETURNING id, c"
	}
	return st
}

// ncSkip returns an INSERT into ncTable with ON ROW ERROR SKIP from unnest
// of a parameter of two to four rows, whose link is a CAST of a string: a
// hot key of npTable, which a row can hold or not, a key that no row holds,
// or the marker of the names of the events, which fails with INVALID_VALUE.
// A row can have the key of the row before it. It has RETURNING at times.
func (p *planner) ncSkip(rng *rand.Rand) Step {
	w := p.writer()
	n := 2 + rng.IntN(3)
	elems := make([]Value, n)
	for j := range n {
		id := p.newKey(j)
		if j > 0 && rng.IntN(5) == 0 {
			id = p.newKey(j - 1)
		}
		ref := StringValue(fmt.Sprint(*p.npHot(rng).Int64))
		switch rng.IntN(5) {
		case 0:
			ref = StringValue(fmt.Sprint(-1 - rng.IntN(3)))
		case 1:
			ref = StringValue(markerEventName + "-p")
		}
		elems[j] = StructValue(id, ref, w)
	}
	sql := "INSERT INTO " + ncTable + " (id, p, w) SELECT u.id, CAST(u.p AS INT64), u.w FROM unnest($p1) AS u(id INT64, p STRING, w STRING) ON ROW ERROR SKIP"
	if rng.IntN(2) == 0 {
		sql += " RETURNING id, p"
	}
	return Step{SQL: sql, Params: []Value{ArrayValue(elems...)}}
}

// apSkip returns the statements of a batch with a tenant ID that insert two
// or three rows into apTable with ON ROW ERROR SKIP: the first with the
// amount startAmount, and the others with startAmount or an amount that
// breaks a CHECK constraint after the row took its number. It has RETURNING
// or an assert at times. Then, at times, an insert into acTable of a child
// of the last row that the insert wrote, which last_insert_value() gives.
func (p *planner) apSkip(rng *rand.Rand) []Step {
	w := p.writer()
	var ts tuples
	n := 2 + rng.IntN(2)
	failing := 0
	for j := range n {
		amount := int64(startAmount)
		if j > 0 {
			switch rng.IntN(3) {
			case 0:
				amount, failing = -1, failing+1
			case 1:
				amount, failing = apMaxAmount+1, failing+1
			}
		}
		ts.add(Int64Value(amount), w)
	}
	st := ts.step("INSERT INTO " + apTable + " (n, w)")
	st.SQL += " ON ROW ERROR SKIP"
	switch rng.IntN(4) {
	case 0:
		st.SQL += " RETURNING id, n, d"
	case 1:
		st.Assert = &Assert{Kind: AssertMax, N: uint64(n - failing)}
	case 2:
		if rng.IntN(2) == 0 {
			st.Assert = &Assert{Kind: AssertEq, N: uint64(n)}
		}
	}
	steps := []Step{st}
	if rng.IntN(2) == 0 {
		steps = append(steps, Step{SQL: "INSERT INTO " + acTable + " (p, k, w) VALUES (last_insert_value(" + apTable + ".id), $p1, $p2)", Params: []Value{p.newKey(0), w}})
	}
	return steps
}
