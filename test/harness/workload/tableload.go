package workload

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"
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
//     sometimes after a SET AUTO_INCREMENT of the counter of the tenant to
//     0, to a small value, or above every number so far (setAutoIncrement),
//     updates of n of its rows at small keys, which move d with n, also of
//     the first rows of ORDER BY among them with LIMIT, in the order of the
//     index of d and in an order that no index gives, and deletes of such
//     rows, sometimes after the deletes of their children or of the last
//     child with ORDER BY and LIMIT, and inserts of children that name such
//     rows;
//   - inserts into emTable, updates of its link, and a DELETE of a manager
//     and the rows that name it;
//   - reads that follow the links with paths, read the children of a row
//     with ARRAY(<query>) and with a count, narrow a read with IN (<query>),
//     and narrow a read with an index or a unique constraint;
//   - reads of the counters of apTable in system.auto_increments in the
//     three modes of a request, and in a read_only batch
//     (autoIncrementsRead).
//
// Some writes have ON ROW ERROR SKIP (skipOp): inserts into npTable of rows
// that conflict on their keys, take a contended value of u, or fail in an
// expression, with ON CONFLICT DO NOTHING or DO UPDATE at times, inserts
// into ncTable from unnest of a parameter of rows whose links name no row,
// and inserts into apTable of rows that break its CHECK constraints after
// they took their numbers, followed by an insert into acTable of one child
// per accepted apTable row, through RETURNING id and step_params. Others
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
	nomIDType  = "nom_id"
	nomUIDType = "nom_uid"
	NomTable   = "nom_t"
)

// The statements that create the tables of the load of the rules of the
// tables, in the order of the setup: a table comes before the tables whose
// links name it.
var CreateRuleTables = []string{
	"CREATE TABLE " + NpTable + " (id INT64, u Nullable(INT64), c INT64, w STRING, PRIMARY KEY (id), UNIQUE (u), INDEX (c))",
	"CREATE TABLE " + NcTable + " (id INT64, p INT64, pu Nullable(INT64), w STRING, PRIMARY KEY (id), INDEX (p), INDEX (pu), " +
		"LINK pl (p) TO " + NpTable + " ENFORCED, LINK ul (pu) TO " + NpTable + " (u) ENFORCED)",
	"CREATE TABLE " + ApTable + " (g h_tenant, id INT64 AUTO_INCREMENT, n INT64, d INT64 AS (n * 2) STORED, w STRING, " +
		"PRIMARY KEY (id), CHECK (n >= 0), CHECK (d <= " + fmt.Sprint(2*apMaxAmount) + "), INDEX (d)) TENANT KEY (g)",
	"CREATE TABLE " + AcTable + " (g h_tenant, p INT64, k INT64, w STRING, PRIMARY KEY (p, k), LINK pl (p) TO " + ApTable + " ENFORCED) TENANT KEY (g)",
	"CREATE TABLE " + EmTable + " (g h_tenant, id INT64, m Nullable(INT64), w STRING, PRIMARY KEY (id), INDEX (m), LINK ml (m) TO " + EmTable + " ENFORCED) TENANT KEY (g)",
	"CREATE TABLE " + BmTable + " (id INT64, cat INT64, flag Nullable(BOOL), tags Array(STRING), p Nullable(INT64), w STRING, " +
		"PRIMARY KEY (id), INDEX (p), INDEX (cat), INDEX (flag), INDEX (tags), LINK pl (p) TO " + NpTable + " ENFORCED, LINK ub (p) TO " + NpTable + " (u))",
	"CREATE TABLE " + TbmTable + " (g h_tenant, id INT64, cat INT64, flag Nullable(BOOL), tags Array(INT64), p Nullable(INT64), w STRING, " +
		"PRIMARY KEY (id), INDEX (p), INDEX (cat), INDEX (flag), INDEX (tags), LINK pl (p) TO " + ApTable + " ENFORCED) TENANT KEY (g)",
	"CREATE TYPE " + nomIDType + " AS INT64",
	"CREATE TYPE " + NomCodeType + " AS STRING",
	"CREATE TYPE " + nomUIDType + " AS UUID",
	"CREATE TABLE " + NomTable + " (id " + nomIDType + ", code " + NomCodeType + ", uid Nullable(" + nomUIDType + "), w STRING, PRIMARY KEY (id), INDEX (code))",
	"CREATE TABLE " + CpTable + " (g h_tenant, a INT64, b INT64, rank Nullable(INT64), w STRING, PRIMARY KEY (a, b), INDEX (rank)) TENANT KEY (g)",
	"CREATE TABLE " + Cp2Table + " (g h_tenant, a INT64, c INT64, label STRING, PRIMARY KEY (a, c)) TENANT KEY (g)",
	"CREATE TABLE " + CcTable + " (g h_tenant, id INT64, a Nullable(INT64), b Nullable(INT64), c Nullable(INT64), w STRING, " +
		"PRIMARY KEY (id), INDEX (a), INDEX (b), INDEX (c), LINK l1 (a, b) TO " + CpTable + " ENFORCED, LINK l2 (a, c) TO " + Cp2Table + " ENFORCED) TENANT KEY (g)",
	"CREATE TABLE " + CcPKTable + " (g h_tenant, a INT64, b INT64, seq INT64, w STRING, PRIMARY KEY (a, b, seq), LINK lp (a, b) TO " + CpTable + " ENFORCED) TENANT KEY (g)",
	"CREATE TABLE " + ShCfgTable + " (k INT64, v INT64, tag STRING, w STRING, PRIMARY KEY (k), INDEX (v)) SHARED",
	"CREATE TABLE " + TnShOutTable + " (g h_tenant, k INT64, cfg_k INT64, seen_v INT64, w STRING, PRIMARY KEY (k)) TENANT KEY (g)",
}

// ruleTables are the names of the tables of the load of the rules of the
// tables, and ruleTenantTables those of them with the tenant column g.
var (
	ruleTables = []string{NpTable, NcTable, ApTable, AcTable, EmTable, BmTable, TbmTable, NomTable, CpTable, Cp2Table, CcTable, CcPKTable, ShCfgTable, TnShOutTable}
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

// apRaiseStep is the least step between two values of SET AUTO_INCREMENT
// above the counters of apTable.
const APRaiseStep = 1000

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

// ruleLoad holds the shape of the load of the rules of the tables.
type ruleLoad struct {
	// hot is the number of the hot rows of npTable, at the keys from 0, and
	// of each tenant in apTable, at the keys from 1.
	hot int
	// raise is the last value above the counters of apTable that a SET
	// AUTO_INCREMENT of the load gave (setAutoIncrement).
	raise int64
}

// NextRaise advances and returns the next SET AUTO_INCREMENT value above the
// counters of ApTable.
func (l *ruleLoad) NextRaise(r *rand.Rand) int64 {
	l.raise += APRaiseStep + int64(r.IntN(APRaiseStep))
	return l.raise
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
func RuleCreateSteps() []history.Step {
	steps := make([]history.Step, 0, 1+len(CreateRuleTables))
	steps = append(steps, history.Step{SQL: CreateTenantType})
	for _, sql := range CreateRuleTables {
		steps = append(steps, history.Step{SQL: sql})
	}
	return steps
}

// ruleSharedSetup returns the DML statements that populate the shared tables
// of the load of the rules.
func (p *Planner) ruleSharedSetup() []history.Step {
	l := p.Rules
	var np, nc, bm tuples
	for i := range l.hot {
		np.add(history.Int64Value(int64(i)), history.Int64Value(int64(i)), history.Int64Value(int64(i%2)), p.Writer())
		if i%2 == 0 {
			nc.add(history.Int64Value(int64(i)), history.Int64Value(int64(i)), p.Writer())
		}
	}
	bm.add(history.Int64Value(bmSentinelKey), history.Int64Value(0), history.BoolValue(true), history.ArrayValue(history.StringValue("a"), history.StringValue("b")), history.NullValue(), p.Writer())
	initStrTags := []history.Value{
		history.ArrayValue(history.StringValue("a"), history.StringValue("b")),
		history.ArrayValue(history.StringValue("b"), history.StringValue("c")),
		history.ArrayValue(),
		history.ArrayValue(history.StringValue("a"), history.StringValue("a"), history.StringValue("c")),
		history.ArrayValue(history.StringValue("b")),
		history.ArrayValue(history.StringValue("a"), history.StringValue("c")),
	}
	for i := range bmSetupRows {
		flag := history.NullValue()
		switch i % 3 {
		case 0:
			flag = history.BoolValue(true)
		case 1:
			flag = history.BoolValue(false)
		}
		ref := history.NullValue()
		if i%2 == 0 {
			ref = history.Int64Value(int64(i % l.hot))
		}
		bm.add(history.Int64Value(int64(i)), history.Int64Value(int64(i%3)), flag, initStrTags[i], ref, p.Writer())
	}
	var nom, shCfg tuples
	for i := range 3 {
		nom.add(history.Int64Value(int64(i)), history.StringValue(fmt.Sprintf("c%d", i)), history.NullValue(), p.Writer())
	}
	for i := range shCfgHotKeys {
		shCfg.add(history.Int64Value(int64(i)), history.Int64Value(int64(10*(i+1))), history.StringValue("init"), p.Writer())
	}
	shCfg.add(history.Int64Value(shCfgStraddleKey), history.Int64Value(100), history.StringValue("straddle_init"), p.Writer())
	return []history.Step{
		np.step("INSERT INTO " + NpTable + " (id, u, c, w)"),
		nc.step("INSERT INTO " + NcTable + " (id, p, w)"),
		bm.step("INSERT INTO " + BmTable + " (id, cat, flag, tags, p, w)"),
		nom.step("INSERT INTO " + NomTable + " (id, code, uid, w)"),
		shCfg.step("INSERT INTO " + ShCfgTable + " (k, v, tag, w)"),
	}
}

// ruleTenantSetup returns the DML statements that populate the tenant-owned
// rule tables for tn.
func (p *Planner) ruleTenantSetup(_ string) []history.Step {
	l := p.Rules
	var ap, ac, em, tbm tuples
	for i := range l.hot {
		ap.add(history.Int64Value(int64(StartAmount-10*(i%2))), p.Writer())
		if i%2 == 1 {
			ac.add(history.Int64Value(int64(i+1)), history.Int64Value(0), p.Writer())
		}
	}
	for i := range emRows {
		m := history.NullValue()
		if i > 0 {
			m = history.Int64Value(int64((i - 1) / 2))
		}
		em.add(history.Int64Value(int64(i)), m, p.Writer())
	}
	initIntTags := []history.Value{
		history.ArrayValue(history.Int64Value(1), history.Int64Value(2)),
		history.ArrayValue(history.Int64Value(2), history.Int64Value(3)),
		history.ArrayValue(),
		history.ArrayValue(history.Int64Value(1), history.Int64Value(1), history.Int64Value(3)),
		history.ArrayValue(history.Int64Value(2)),
		history.ArrayValue(history.Int64Value(1), history.Int64Value(3)),
	}
	for i := range bmSetupRows {
		flag := history.NullValue()
		switch i % 3 {
		case 0:
			flag = history.BoolValue(true)
		case 1:
			flag = history.BoolValue(false)
		}
		ref := history.NullValue()
		if i%2 == 0 {
			ref = history.Int64Value(int64(1 + (i % l.hot)))
		}
		tbm.add(history.Int64Value(int64(i)), history.Int64Value(int64(i%3)), flag, initIntTags[i], ref, p.Writer())
	}
	var cp, cp2, cc, ccPK, shOut tuples
	// Four composite parents: duplicate rank 10 on (0,0) and (1,0), rank 20 on (0,1), NULL rank on (1,1).
	cp.add(history.Int64Value(0), history.Int64Value(0), history.Int64Value(10), p.Writer())
	cp.add(history.Int64Value(0), history.Int64Value(1), history.Int64Value(20), p.Writer())
	cp.add(history.Int64Value(1), history.Int64Value(0), history.Int64Value(10), p.Writer())
	cp.add(history.Int64Value(1), history.Int64Value(1), history.NullValue(), p.Writer())
	cp2.add(history.Int64Value(0), history.Int64Value(0), history.StringValue("l00"))
	cp2.add(history.Int64Value(0), history.Int64Value(1), history.StringValue("l01"))
	cp2.add(history.Int64Value(1), history.Int64Value(0), history.StringValue("l10"))
	cp2.add(history.Int64Value(1), history.Int64Value(1), history.StringValue("l11"))
	// Six composite-link children covering full links, duplicate parent ranks,
	// target-NULL rank with partial-NULL l2 (a=1, b=1, c=NULL),
	// partial-NULL l1 with valid l2 (a=0, b=NULL, c=0), and all-NULL.
	cc.add(history.Int64Value(0), history.Int64Value(0), history.Int64Value(0), history.Int64Value(0), p.Writer())
	cc.add(history.Int64Value(1), history.Int64Value(0), history.Int64Value(1), history.Int64Value(1), p.Writer())
	cc.add(history.Int64Value(2), history.Int64Value(1), history.Int64Value(0), history.Int64Value(0), p.Writer())
	cc.add(history.Int64Value(3), history.Int64Value(1), history.Int64Value(1), history.NullValue(), p.Writer())
	cc.add(history.Int64Value(4), history.Int64Value(0), history.NullValue(), history.Int64Value(0), p.Writer())
	cc.add(history.Int64Value(5), history.NullValue(), history.NullValue(), history.NullValue(), p.Writer())
	ccPK.add(history.Int64Value(0), history.Int64Value(0), history.Int64Value(0), p.Writer())
	ccPK.add(history.Int64Value(1), history.Int64Value(0), history.Int64Value(0), p.Writer())
	shOut.add(history.Int64Value(0), history.Int64Value(0), history.Int64Value(10), p.Writer())
	return []history.Step{
		ap.step("INSERT INTO " + ApTable + " (n, w)"),
		ac.step("INSERT INTO " + AcTable + " (p, k, w)"),
		em.step("INSERT INTO " + EmTable + " (id, m, w)"),
		tbm.step("INSERT INTO " + TbmTable + " (id, cat, flag, tags, p, w)"),
		cp.step("INSERT INTO " + CpTable + " (a, b, rank, w)"),
		cp2.step("INSERT INTO " + Cp2Table + " (a, c, label)"),
		cc.step("INSERT INTO " + CcTable + " (id, a, b, c, w)"),
		ccPK.step("INSERT INTO " + CcPKTable + " (a, b, seq, w)"),
		shOut.step("INSERT INTO " + TnShOutTable + " (k, cfg_k, seen_v, w)"),
	}
}

// tuples are the rows of an INSERT ... VALUES whose values are parameters.
type tuples struct {
	texts  []string
	params []history.Value
}

// add adds a row with the values vs.
func (ts *tuples) add(vs ...history.Value) {
	ts.texts = append(ts.texts, "("+ParamMarks(len(ts.params), len(vs))+")")
	ts.params = append(ts.params, vs...)
}

// step returns the statement that begins with head, which names the table
// and the columns, and inserts the rows.
func (ts *tuples) step(head string) history.Step {
	return history.Step{SQL: head + " VALUES " + strings.Join(ts.texts, ", "), Params: ts.params}
}

// ruleOp returns the next request of a worker on the tables of the rules,
// with the random numbers of rng: a Query, a batch that reads, or a batch
// that writes, which goes as a Transaction at times.
func (p *Planner) RuleOp(rng *rand.Rand) TxOp {
	tn := ""
	if rng.IntN(2) == 0 {
		tn = p.Tenants[rng.IntN(len(p.Tenants))]
	}
	switch k := rng.IntN(100); {
	case k < 3:
		return autoIncrementsRead(rng, tn)
	case k < 24:
		return QueryStepOp(tn, p.ruleRead(rng, tn, tn == ""))
	case tn != "" && k < 28:
		// SH-1 negative probe: tenanted write to SHARED table or tenanted read of non-SHARED non-tenant table.
		if rng.IntN(2) == 0 {
			return ModeExecuteTxOp(tn, BatchBoundaryProbe(), history.Step{SQL: "UPDATE " + ShCfgTable + " SET v = $p1, w = $p2 WHERE k = $p3", Params: []history.Value{history.Int64Value(99), p.Writer(), history.Int64Value(0)}})
		}
		return QueryProbeOp(tn, history.Step{SQL: "SELECT id, c FROM " + NpTable + " WHERE id = $p1", Params: []history.Value{history.Int64Value(0)}}, history.BoundaryQueryProbe())
	case tn != "" && k < 35:
		// Interactive Transaction reading SHARED table on Shard 0 and writing tenanted table on Data Shard.
		cfgK := history.Int64Value(int64(rng.IntN(shCfgHotKeys)))
		outK := p.NewKey(0)
		w := p.Writer()
		rest := p.MarkedIn(tn, []history.Step{{
			SQL:    "INSERT INTO " + TnShOutTable + " (k, cfg_k, seen_v, w) VALUES ($p1, $p2, $p3, $p4)",
			Params: []history.Value{outK, cfgK, history.Int64Value(0), w},
		}})
		return TxOp{
			Tenant: tn,
			Body: TransactionBody{
				Steps: []history.Step{{SQL: "SELECT k, v, tag FROM " + ShCfgTable + " WHERE k = $p1", Params: []history.Value{cfgK}}},
				Decide: func(res []history.StepResult) ([]history.Step, bool) {
					seenV := history.Int64Value(0)
					if len(res) > 0 && len(res[0].Rows) > 0 && len(res[0].Rows[0]) >= 2 && res[0].Rows[0][1].Int64 != nil {
						seenV = history.Int64Value(*res[0].Rows[0][1].Int64)
					}
					steps := slices.Clone(rest)
					steps[0].Params = []history.Value{outK, cfgK, seenV, w}
					return steps, false
				},
				Rollback:    false,
				ReadOnly:    false,
				StepRefusal: false,
				Idempotency: opt.None[TxIdempotency](),
				Commit:      opt.None[TxCommitSteps](),
				Cut:         opt.None[TxStreamCut](),
				Sched:       opt.None[SchedFill](),
				Settlements: nil,
				Between:     opt.None[TxBetween](),
			},
		}
	case k < 42:
		steps := []history.Step{p.ruleRead(rng, tn, false)}
		if rng.IntN(2) == 0 {
			steps = append(steps, p.ruleRead(rng, tn, false))
		}
		if rng.IntN(3) > 0 {
			steps = p.MarkedIn(tn, steps)
		}
		return p.altMode(rng, ExecuteTxOp(tn, steps...))
	case k < 48:
		return p.skipOp(rng, tn)
	default:
		var steps []history.Step
		row := 0
		for range 1 + rng.IntN(2) {
			ws, n := p.ruleWrite(rng, tn, row)
			steps, row = append(steps, ws...), row+n
		}
		return p.altMode(rng, ExecuteTxOp(tn, p.MarkedIn(tn, steps)...))
	}
}

// setAutoIncrement returns a SET AUTO_INCREMENT of the key of apTable for
// the tenant of its batch: to 0, which changes nothing, to a small value,
// which the counter of a tenant soon passes, or to the next of the values
// that grow by apRaiseStep and more, which a counter has not reached.
func (p *Planner) setAutoIncrement(rng *rand.Rand) history.Step {
	var n int64
	switch rng.IntN(4) {
	case 0:
	case 1:
		n = int64(1 + rng.IntN(2*p.Rules.hot))
	default:
		p.Rules.raise += APRaiseStep + int64(rng.IntN(APRaiseStep))
		n = p.Rules.raise
	}
	return history.Step{SQL: "SET AUTO_INCREMENT ON " + ApTable + " (id) = $p1", Params: []history.Value{history.Int64Value(n)}}
}

// autoIncrementsRead returns a read of the counters of apTable in
// system.auto_increments with the tenant tn, or without one for "": in a
// Query, in a read_only batch, or, without a tenant, after CROSS TENANT.
func autoIncrementsRead(rng *rand.Rand, tn string) TxOp {
	sql := AutoIncrementsSQL
	switch {
	case tn != "" && rng.IntN(2) == 0:
		return ReadOnlyExecuteTxOp(tn, history.Step{SQL: sql})
	case tn == "" && rng.IntN(3) > 0:
		sql = "CROSS TENANT " + sql
	}
	return QueryStepOp(tn, history.Step{SQL: sql})
}

// newKey returns the key of the row number row of the next batch at the
// keys of the batch alone.
func (p *Planner) NewKey(row int) history.Value {
	return history.Int64Value(int64(UniqueKeys) + (p.Markers+1)*RowsPerBatch + int64(row))
}

// npHot returns a hot key of npTable, and apHot a key of apTable among the
// small keys of each tenant: the hot rows, and the rows that the first
// inserts add.
func (p *Planner) npHot(rng *rand.Rand) history.Value {
	return history.Int64Value(int64(rng.IntN(p.Rules.hot)))
}
func (p *Planner) apHot(rng *rand.Rand) history.Value {
	return history.Int64Value(int64(1 + rng.IntN(2*p.Rules.hot)))
}

// uniqueValue returns a value of u of npTable: NULL, or one of the values
// that the workers contend for.
func (p *Planner) uniqueValue(rng *rand.Rand) history.Value {
	if rng.IntN(5) == 0 {
		return history.NullValue()
	}
	return history.Int64Value(int64(rng.IntN(2 * p.Rules.hot)))
}

// emKey returns a key of emTable among the rows of the setup.
func EmKey(rng *rand.Rand) history.Value { return history.Int64Value(int64(rng.IntN(emRows))) }

// bmKey returns a hot non-sentinel key of bmTable or tbmTable (0..bmSetupRows-1).
func BmKey(rng *rand.Rand) history.Value { return history.Int64Value(int64(rng.IntN(bmSetupRows))) }

// bmFlag returns a Nullable(BOOL) value for bmTable or tbmTable.
func BmFlag(rng *rand.Rand) history.Value {
	switch rng.IntN(3) {
	case 0:
		return history.BoolValue(true)
	case 1:
		return history.BoolValue(false)
	default:
		return history.NullValue()
	}
}

// bmStrTags returns an Array(STRING) tag list (including empty arrays and duplicates).
func bmStrTags(rng *rand.Rand) history.Value {
	pool := []string{"a", "b", "c", "d"}
	n := rng.IntN(4)
	elems := make([]history.Value, n)
	for i := range n {
		elems[i] = history.StringValue(pool[rng.IntN(len(pool))])
	}
	return history.ArrayValue(elems...)
}

// bmIntTags returns an Array(INT64) tag list (including empty arrays and duplicates).
func bmIntTags(rng *rand.Rand) history.Value {
	n := rng.IntN(4)
	elems := make([]history.Value, n)
	for i := range n {
		elems[i] = history.Int64Value(int64(1 + rng.IntN(4)))
	}
	return history.ArrayValue(elems...)
}

// ruleWrite returns statements that write the tables of the rules in a batch
// with the tenant ID tn, or with none when tn is "", and the number of the
// rows at the keys of the batch alone that they insert. The rows of the
// batch before them are row. Without a tenant ID, an insert into a table
// with a tenant column gives each row a tenant of the load, and the other
// statements on such a table write the rows of every tenant.
func (p *Planner) ruleWrite(rng *rand.Rand, tn string, row int) ([]history.Step, int) {
	w := p.Writer()
	tenant := func() history.Value { return history.StringValue(p.Tenants[rng.IntN(len(p.Tenants))]) }
	// insert returns the insert into name of rows of values that fill
	// gives. Without a tenant ID, the insert into a table with a tenant
	// column gives the tenant column g first.
	insert := func(name, columns string, n int, fill func(j int) []history.Value) history.Step {
		withTenant := tn == "" && slices.Contains(RuleTenantTables, name)
		var ts tuples
		for j := range n {
			vs := fill(j)
			if withTenant {
				vs = append([]history.Value{tenant()}, vs...)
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
	cpCoord := func() history.Value { return history.Int64Value(int64(rng.IntN(cpHotDim))) }
	cpRank := func() history.Value {
		switch rng.IntN(4) {
		case 0:
			return history.Int64Value(10)
		case 1:
			return history.Int64Value(20)
		case 2:
			return history.Int64Value(30)
		default:
			return history.NullValue()
		}
	}
	ccKey := func() history.Value { return history.Int64Value(int64(rng.IntN(ccSetupRows))) }
	shCfgKey := func() history.Value { return history.Int64Value(int64(rng.IntN(shCfgHotKeys))) }
	switch k := choice; {
	case k < 14:
		id := p.NewKey(row)
		if rng.IntN(4) == 0 {
			id = p.npHot(rng)
		}
		return []history.Step{insert(NpTable, "id, u, c, w", 1, func(int) []history.Value {
			return []history.Value{id, p.uniqueValue(rng), history.Int64Value(int64(rng.IntN(3))), w}
		})}, 1
	case k < 22:
		return []history.Step{{SQL: "UPDATE " + NpTable + " SET c = $p1, w = $p2 WHERE id = $p3", Params: []history.Value{history.Int64Value(int64(rng.IntN(3))), w, p.npHot(rng)}}}, 0
	case k < 27:
		return []history.Step{{SQL: "UPDATE " + NpTable + " SET u = $p1, w = $p2 WHERE id = $p3", Params: []history.Value{p.uniqueValue(rng), w, p.npHot(rng)}}}, 0
	case k < 36:
		n := 1 + rng.IntN(2)
		return []history.Step{insert(NcTable, "id, p, pu, w", n, func(j int) []history.Value {
			pu := history.NullValue()
			if rng.IntN(2) == 0 {
				pu = p.uniqueValue(rng)
			}
			return []history.Value{p.NewKey(row + j), p.npHot(rng), pu, w}
		})}, n
	case k < 42:
		id := p.npHot(rng)
		del := history.Step{SQL: "DELETE FROM " + NpTable + " WHERE id = $p1", Params: []history.Value{id}}
		if rng.IntN(2) == 0 {
			return []history.Step{{SQL: "DELETE FROM " + NcTable + " WHERE p = $p1", Params: []history.Value{id}}, del}, 0
		}
		return []history.Step{del}, 0
	case k < 46:
		return []history.Step{insert(NpTable, "id, u, c, w", 1, func(int) []history.Value {
			return []history.Value{p.npHot(rng), history.NullValue(), history.Int64Value(0), w}
		})}, 0
	case k < 55:
		// INSERT into shared multi-index bitmap table bm.
		n := 1 + rng.IntN(2)
		return []history.Step{insert(BmTable, "id, cat, flag, tags, p, w", n, func(j int) []history.Value {
			id := p.NewKey(row + j)
			if j == 0 && rng.IntN(3) == 0 {
				id = BmKey(rng)
			}
			ref := history.NullValue()
			if rng.IntN(3) == 0 {
				ref = p.npHot(rng)
			}
			return []history.Value{id, history.Int64Value(int64(rng.IntN(4))), BmFlag(rng), bmStrTags(rng), ref, w}
		})}, n
	case k < 63:
		// UPDATE multiple single-column bitmap indexes on bm.
		return []history.Step{{
			SQL:    "UPDATE " + BmTable + " SET cat = $p1, flag = $p2, tags = $p3, w = $p4 WHERE id = $p5",
			Params: []history.Value{history.Int64Value(int64(rng.IntN(4))), BmFlag(rng), bmStrTags(rng), w, BmKey(rng)},
		}}, 0
	case k < 72:
		// DELETE hot non-sentinel row from bm.
		return []history.Step{{SQL: "DELETE FROM " + BmTable + " WHERE id = $p1", Params: []history.Value{BmKey(rng)}}}, 0
	case k < 82:
		// UPDATE SHARED table sh_cfg on Shard 0 concurrently with tenanted readers/writers.
		return []history.Step{{
			SQL:    "UPDATE " + ShCfgTable + " SET v = v + 1, tag = $p1, w = $p2 WHERE k = $p3",
			Params: []history.Value{history.StringValue(fmt.Sprintf("t%d", rng.IntN(5))), w, shCfgKey()},
		}}, 0
	case k < 87:
		// INSERT into nominal-typed table nom_t using deterministic UUID and typed parameters.
		id := p.NewKey(row)
		uid := history.UUIDValue(fmt.Sprintf("01900000-0000-7000-8000-%012x", uint64(*id.Int64)&0xffffffffffff))
		return []history.Step{{
			SQL:    "INSERT INTO " + NomTable + " (id, code, uid, w) VALUES ($p1, $p2, $p3, $p4)",
			Params: []history.Value{id, history.StringValue(fmt.Sprintf("c%d", rng.IntN(4))), uid, w},
		}}, 1
	case k < 92:
		// UPDATE nominal-typed table nom_t.
		return []history.Step{{
			SQL:    "UPDATE " + NomTable + " SET code = $p1, w = $p2 WHERE id = $p3",
			Params: []history.Value{history.StringValue(fmt.Sprintf("c%d", rng.IntN(4))), w, history.Int64Value(int64(rng.IntN(3)))},
		}}, 0
	case k < 103:
		s := insert(ApTable, "n, w", 1+rng.IntN(2), func(int) []history.Value { return []history.Value{history.Int64Value(StartAmount), w} })
		if rng.IntN(2) == 0 {
			s.SQL += " RETURNING id, n, d"
		}
		if rng.IntN(3) == 0 {
			return []history.Step{p.setAutoIncrement(rng), s}, 0
		}
		return []history.Step{s}, 0
	case k < 114:
		s := history.Step{SQL: "UPDATE " + ApTable + " SET n = n + $p1, w = $p2 WHERE id = $p3", Params: []history.Value{history.Int64Value(int64(rng.IntN(121) - 60)), w, p.apHot(rng)}}
		switch rng.IntN(4) {
		case 0:
			// The rows at small keys in an order that no index gives: SET and
			// CHECK run on the first row alone.
			s.SQL = "UPDATE " + ApTable + " AS a SET n = a.n + $p1, w = $p2 WHERE a.id <= $p3 ORDER BY a.n DESC, a.id LIMIT 1"
		case 1:
			// The rows at small keys in the order of the index of d.
			s.SQL = "UPDATE " + ApTable + " SET n = n + $p1, w = $p2 WHERE id <= $p3 ORDER BY d DESC, id DESC LIMIT 2"
		}
		if rng.IntN(3) == 0 {
			s.SQL += " RETURNING id, n, d"
		}
		return []history.Step{s}, 0
	case k < 123:
		n := 1 + rng.IntN(2)
		return []history.Step{insert(AcTable, "p, k, w", n, func(j int) []history.Value { return []history.Value{p.apHot(rng), p.NewKey(row + j), w} })}, n
	case k < 128:
		id := p.apHot(rng)
		del := history.Step{SQL: "DELETE FROM " + ApTable + " WHERE id = $p1", Params: []history.Value{id}}
		if rng.IntN(2) == 0 {
			children := history.Step{SQL: "DELETE FROM " + AcTable + " WHERE p = $p1", Params: []history.Value{id}}
			if rng.IntN(2) == 0 {
				// The last child alone, in the reverse order of the key,
				// which can leave children that fail the delete of the row.
				children.SQL += " ORDER BY k DESC LIMIT 1"
			}
			return []history.Step{children, del}, 0
		}
		return []history.Step{del}, 0
	case k < 134:
		id := EmKey(rng)
		return []history.Step{{SQL: "DELETE FROM " + EmTable + " WHERE id = $p1 OR m = $p2", Params: []history.Value{id, id}}}, 0
	case k < 140:
		id, n := EmKey(rng), 0
		if rng.IntN(2) == 0 {
			id, n = p.NewKey(row), 1
		}
		m := history.NullValue()
		if rng.IntN(4) > 0 {
			m = EmKey(rng)
		}
		return []history.Step{insert(EmTable, "id, m, w", 1, func(int) []history.Value { return []history.Value{id, m, w} })}, n
	case k < 146:
		m := history.NullValue()
		if rng.IntN(4) > 0 {
			m = EmKey(rng)
		}
		return []history.Step{{SQL: "UPDATE " + EmTable + " SET m = $p1, w = $p2 WHERE id = $p3", Params: []history.Value{m, w, EmKey(rng)}}}, 0
	case k < 155:
		// INSERT into tenanted multi-index bitmap table tn_bm.
		n := 1 + rng.IntN(2)
		return []history.Step{insert(TbmTable, "id, cat, flag, tags, p, w", n, func(j int) []history.Value {
			id := p.NewKey(row + j)
			if j == 0 && rng.IntN(3) == 0 {
				id = BmKey(rng)
			}
			ref := history.NullValue()
			if rng.IntN(3) == 0 {
				ref = p.apHot(rng)
			}
			return []history.Value{id, history.Int64Value(int64(rng.IntN(4))), BmFlag(rng), bmIntTags(rng), ref, w}
		})}, n
	case k < 163:
		// UPDATE multiple single-column bitmap indexes on tn_bm.
		return []history.Step{{
			SQL:    "UPDATE " + TbmTable + " SET cat = $p1, flag = $p2, tags = $p3, w = $p4 WHERE id = $p5",
			Params: []history.Value{history.Int64Value(int64(rng.IntN(4))), BmFlag(rng), bmIntTags(rng), w, BmKey(rng)},
		}}, 0
	case k < 172:
		// DELETE hot row from tn_bm.
		return []history.Step{{SQL: "DELETE FROM " + TbmTable + " WHERE id = $p1", Params: []history.Value{BmKey(rng)}}}, 0
	case k < 174:
		// TRUNCATE tn_bm + re-insert verifying row_id non-reuse.
		trunc := history.Step{SQL: "TRUNCATE TABLE " + TbmTable}
		ins := insert(TbmTable, "id, cat, flag, tags, p, w", 2, func(j int) []history.Value {
			return []history.Value{history.Int64Value(int64(j)), history.Int64Value(int64(j % 3)), BmFlag(rng), bmIntTags(rng), history.NullValue(), w}
		})
		return []history.Step{trunc, ins}, 0
	case k < 182:
		// DELETE composite-LINK parent cp (sometimes clearing children first, sometimes racing directly).
		a, b := cpCoord(), cpCoord()
		del := history.Step{SQL: "DELETE FROM " + CpTable + " WHERE a = $p1 AND b = $p2", Params: []history.Value{a, b}}
		if rng.IntN(2) == 0 {
			return []history.Step{
				{SQL: "DELETE FROM " + CcTable + " WHERE a = $p1 AND b = $p2", Params: []history.Value{a, b}},
				{SQL: "DELETE FROM " + CcPKTable + " WHERE a = $p1 AND b = $p2", Params: []history.Value{a, b}},
				del,
			}, 0
		}
		return []history.Step{del}, 0
	case k < 187:
		// INSERT or UPDATE composite-LINK parent cp (including duplicate ranks and NULL ranks).
		a, b := cpCoord(), cpCoord()
		if rng.IntN(2) == 0 {
			return []history.Step{insert(CpTable, "a, b, rank, w", 1, func(int) []history.Value { return []history.Value{a, b, cpRank(), w} })}, 0
		}
		return []history.Step{{SQL: "UPDATE " + CpTable + " SET rank = $p1, w = $p2 WHERE a = $p3 AND b = $p4", Params: []history.Value{cpRank(), w, a, b}}}, 0
	case k < 195:
		// INSERT into composite-LINK child cc (full link, partial-NULL, or all-NULL) racing with DELETE FROM cp.
		n := 1 + rng.IntN(2)
		return []history.Step{insert(CcTable, "id, a, b, c, w", n, func(j int) []history.Value {
			id := p.NewKey(row + j)
			switch rng.IntN(4) {
			case 0:
				return []history.Value{id, cpCoord(), history.NullValue(), cpCoord(), w}
			case 1:
				return []history.Value{id, history.NullValue(), cpCoord(), history.NullValue(), w}
			default:
				return []history.Value{id, cpCoord(), cpCoord(), cpCoord(), w}
			}
		})}, n
	case k < 201:
		// Standalone FROM unnest(?) AS u(...) batch INSERT into cc (including partial-NULL and empty arrays).
		if rng.IntN(6) == 0 {
			return []history.Step{{
				SQL:    "INSERT INTO " + CcTable + " (id, a, b, c, w) SELECT u.id, u.a, u.b, u.c, u.w FROM unnest($p1) AS u(id, a, b, c, w)",
				Params: []history.Value{history.ArrayValue()},
			}}, 0
		}
		r1 := history.StructValue(p.NewKey(row), cpCoord(), cpCoord(), cpCoord(), w)
		r2 := history.StructValue(p.NewKey(row+1), cpCoord(), history.NullValue(), cpCoord(), w)
		return []history.Step{{
			SQL:    "INSERT INTO " + CcTable + " (id, a, b, c, w) SELECT u.id, u.a, u.b, u.c, u.w FROM unnest($p1) AS u(id, a, b, c, w)",
			Params: []history.Value{history.ArrayValue(r1, r2)},
		}}, 2
	case k < 206:
		// INSERT into PK-prefix composite-LINK child cc_pk racing with DELETE FROM cp.
		return []history.Step{insert(CcPKTable, "a, b, seq, w", 1, func(int) []history.Value {
			return []history.Value{cpCoord(), cpCoord(), p.NewKey(row), w}
		})}, 1
	case k < 210:
		// UPDATE or DELETE composite-LINK child cc (or exercise non_null NOT_NULL_VIOLATION on NULL a).
		switch rng.IntN(3) {
		case 0:
			return []history.Step{{SQL: "DELETE FROM " + CcTable + " WHERE id = $p1", Params: []history.Value{ccKey()}}}, 0
		case 1:
			return []history.Step{{SQL: "UPDATE " + CcTable + " SET a = $p1, b = $p2, w = $p3 WHERE id = $p4", Params: []history.Value{cpCoord(), cpCoord(), w, ccKey()}}}, 0
		default:
			return []history.Step{{SQL: "UPDATE " + CcTable + " SET w = $p1 WHERE non_null(a) >= 0", Params: []history.Value{w}}}, 0
		}
	default:
		// Tenanted ExecuteTx reading SHARED table sh_cfg and writing tenanted table tn_sh_out.
		cfgK := shCfgKey()
		return []history.Step{
			{SQL: "SELECT k, v, tag FROM " + ShCfgTable + " WHERE k = $p1", Params: []history.Value{cfgK}},
			{
				SQL:    "INSERT INTO " + TnShOutTable + " (k, cfg_k, seen_v, w) SELECT $p1, k, v, $p2 FROM " + ShCfgTable + " WHERE k = $p3",
				Params: []history.Value{p.NewKey(row), w, cfgK},
			},
		}, 1
	}
}

// ruleRead returns a read of the tables of the rules: a read that follows
// links with paths, reads the children of each row with ARRAY(<query>) or
// counts them, narrows its rows with IN (<query>), narrows them with an
// index or a unique constraint, or combines multiple single-column bitmap
// indexes with AND, OR, NOT, and Array(T) predicates.
func (p *Planner) ruleRead(rng *rand.Rand, tn string, queryOnly bool) history.Step {
	g := &queryGen{p: p, r: rng, tn: tn, queryOnly: queryOnly}
	where := func(cond string, v history.Value) {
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
		g.w("SELECT c.id, c.p, c.pl.u, c.pl.c, c.pu, c.ul.id, c.ul.c FROM ", NcTable, " AS c")
		if rng.IntN(2) == 0 {
			where("c.p = ", p.npHot(rng))
		} else {
			where("c.ul.c = ", history.Int64Value(int64(rng.IntN(3))))
		}
	case 1:
		g.w("SELECT x.id, x.c, ARRAY(SELECT c.id FROM ", NcTable, " AS c WHERE c.p = x.id ORDER BY id) AS cs FROM ", NpTable, " AS x")
		where("x.c = ", history.Int64Value(int64(rng.IntN(3))))
	case 2:
		g.w("SELECT c.id, c.w FROM ", NcTable, " AS c WHERE c.p IN (SELECT x.id FROM ", NpTable, " AS x WHERE x.c = ")
		g.v(history.Int64Value(int64(rng.IntN(3))))
		g.w(")")
	case 3:
		g.w("SELECT x.id, x.u, x.c FROM ", NpTable, " AS x WHERE ")
		switch rng.IntN(3) {
		case 0:
			g.w("x.u = ")
			g.v(p.uniqueValue(rng))
		case 1:
			g.w("x.c = ")
			g.v(history.Int64Value(int64(rng.IntN(3))))
		default:
			lo := int64(rng.IntN(3))
			g.w("x.c >= ")
			g.v(history.Int64Value(lo))
			g.w(" AND x.c < ")
			g.v(history.Int64Value(lo + 1 + int64(rng.IntN(2))))
		}
	case 4:
		// Shared multi-index AND/OR with Array(STRING) has().
		g.w("SELECT x.id, x.cat, x.flag, x.tags FROM ", BmTable, " AS x WHERE (x.cat = ")
		g.v(history.Int64Value(int64(rng.IntN(3))))
		g.w(" OR x.cat = ")
		g.v(history.Int64Value(int64(rng.IntN(3))))
		g.w(") AND (x.flag = true OR has(x.tags, ")
		g.v(history.StringValue([]string{"a", "b", "c"}[rng.IntN(3)]))
		g.w("))")
	case 5:
		// Shared multi-index NOT + has_any().
		g.w("SELECT x.id, x.cat, x.flag, x.tags FROM ", BmTable, " AS x WHERE NOT (x.flag = false) AND has_any(x.tags, ARRAY[")
		g.v(history.StringValue([]string{"a", "b"}[rng.IntN(2)]))
		g.w(", ")
		g.v(history.StringValue([]string{"c", "d"}[rng.IntN(2)]))
		g.w("])")
	case 6:
		// Shared LINK + has_all() OR combination.
		g.w("SELECT x.id, x.cat, x.p, x.pl.c, x.ub.id, x.tags FROM ", BmTable, " AS x WHERE x.p = ")
		g.v(p.npHot(rng))
		g.w(" OR has_all(x.tags, ARRAY[")
		g.v(history.StringValue("a"))
		g.w(", ")
		g.v(history.StringValue([]string{"b", "c"}[rng.IntN(2)]))
		g.w("])")
	case 7:
		// Nominal-typed table read with short-circuit non_null().
		g.w("SELECT x.id, x.code, non_null(x.uid) AS uid_nn FROM ", NomTable, " AS x WHERE x.uid IS NOT NULL")
	case 8:
		// SHARED table read on Shard 0.
		g.w("SELECT k, v, tag FROM ", ShCfgTable, " WHERE k = ")
		g.v(history.Int64Value(int64(rng.IntN(shCfgHotKeys))))
	case 9:
		lo := int64(2 * (StartAmount - 60 + rng.IntN(121)))
		g.w("SELECT x.id, x.n, x.d FROM ", ApTable, " AS x WHERE x.d >= ")
		g.v(history.Int64Value(lo))
		g.w(" AND x.d < ")
		g.v(history.Int64Value(lo + int64(2+rng.IntN(60))))
	case 10:
		g.w("SELECT x.id, x.n, x.d, ARRAY(SELECT c.k FROM ", AcTable, " AS c WHERE c.p = x.id AND c.g = x.g ORDER BY k) AS ks, ",
			"(SELECT count(*) FROM ", AcTable, " AS c WHERE c.p = x.id AND c.g = x.g) AS cn FROM ", ApTable, " AS x")
		where("x.id = ", p.apHot(rng))
	case 11:
		g.w("SELECT c.p, c.k, c.pl.n, c.pl.d FROM ", AcTable, " AS c")
		where("c.p = ", p.apHot(rng))
	case 12:
		g.w(PathsAndChildren)
		where("e.id = ", EmKey(rng))
	case 13:
		g.w("SELECT c.k, c.w FROM ", AcTable, " AS c WHERE c.p IN (SELECT x.id FROM ", ApTable, " AS x WHERE x.d >= ")
		g.v(history.Int64Value(int64(2 * StartAmount)))
		g.w(")")
	case 14:
		// Tenanted multi-index range + IS NULL / has() OR combination.
		lo := int64(rng.IntN(3))
		g.w("SELECT x.g, x.id, x.cat, x.flag, x.tags FROM ", TbmTable, " AS x WHERE x.cat >= ")
		g.v(history.Int64Value(lo))
		g.w(" AND x.cat < ")
		g.v(history.Int64Value(lo + 2))
		g.w(" AND (x.flag IS NULL OR has(x.tags, ")
		g.v(history.Int64Value(int64(1 + rng.IntN(3))))
		g.w("))")
	case 15:
		// Tenanted multi-index NOT + has_any().
		g.w("SELECT x.g, x.id, x.cat, x.flag, x.tags FROM ", TbmTable, " AS x WHERE NOT (x.flag = false) AND has_any(x.tags, ARRAY[")
		g.v(history.Int64Value(int64(1 + rng.IntN(2))))
		g.w(", ")
		g.v(history.Int64Value(int64(3 + rng.IntN(2))))
		g.w("])")
	case 16:
		// Tenanted LINK + has_all() OR combination.
		g.w("SELECT x.g, x.id, x.cat, x.p, x.pl.d, x.tags FROM ", TbmTable, " AS x WHERE x.p = ")
		g.v(p.apHot(rng))
		g.w(" OR has_all(x.tags, ARRAY[")
		g.v(history.Int64Value(1))
		g.w(", ")
		g.v(history.Int64Value(int64(2 + rng.IntN(2))))
		g.w("])")
	case 17:
		// Composite LINK multi-field projection x.(...) on column-sharing partial-NULL links.
		g.w("SELECT s.id, s.l1.(a, rank AS r, w), s.l2.(label) FROM ", CcTable, " AS s")
		where("s.a = ", history.Int64Value(int64(rng.IntN(cpHotDim))))
	case 18:
		// 2-column correlated scalar subquery returning Nullable(Struct(id, w)).
		g.w("SELECT p.a, p.b, (SELECT ch.id, ch.w FROM ", CcTable, " AS ch WHERE ch.a = p.a AND ch.b = p.b AND ch.g = p.g ORDER BY id LIMIT 1) AS first_c FROM ", CpTable, " AS p")
	case 19:
		// Short-circuit guarded non_null() on nullable composite LINK column.
		g.w("SELECT s.id, non_null(s.a) AS a_nn, s.l1.rank FROM ", CcTable, " AS s WHERE s.a IS NOT NULL AND non_null(s.a) >= ")
		g.v(history.Int64Value(0))
	case 20:
		// Tenanted Query reading SHARED table sh_cfg (verifying TX-4 read-after-write visibility).
		g.w("SELECT k, v, tag FROM ", ShCfgTable, " ORDER BY k")
	default:
		g.w("SELECT x.id, x.g, x.n FROM ", ApTable, " AS x WHERE x.id = ")
		g.v(p.apHot(rng))
	}
	return g.step()
}

// ruleFinalReads returns the Queries that read every table of the rules
// after the load, with CROSS TENANT for the tables with a tenant column.
func ruleFinalReads() []TxOp {
	ops := make([]TxOp, 0, len(ruleTables))
	for _, name := range ruleTables {
		step := SelectAll(name)
		if slices.Contains(RuleTenantTables, name) {
			step.SQL = "CROSS TENANT " + step.SQL
		}
		ops = append(ops, QueryStepOp("", step))
	}
	return ops
}

// skipOp returns a batch with the tenant ID tn, or with none when tn is "",
// that writes the tables of the rules with ON ROW ERROR SKIP, or with ON
// CONFLICT and RETURNING, with the random numbers of rng. A batch without a
// tenant ID goes with dry_run at times, and then has no marker.
func (p *Planner) skipOp(rng *rand.Rand, tn string) TxOp {
	var steps []history.Step
	switch {
	case tn != "":
		steps = p.apSkip(rng)
	case rng.IntN(3) == 0:
		steps = []history.Step{p.ncSkip(rng)}
	case rng.IntN(3) == 0:
		steps = []history.Step{p.npUpsert(rng)}
	default:
		steps = []history.Step{p.npSkip(rng)}
	}
	if tn == "" && rng.IntN(4) == 0 {
		return DryRunExecuteTxOp("", steps...)
	}
	marked := p.MarkedIn(tn, steps)
	if rng.IntN(100) < SameStatementsPercent {
		rollback := rng.IntN(rollbackOneIn) == 0
		switch {
		case HasStepParams(marked) && rollback:
			// TransactionRequest.execute rejects step_params, so keep this op as ExecuteTx.
		case HasStepParams(marked):
			return TxOp{
				Tenant: tn,
				Body: TransactionBody{
					Steps:       marked,
					Decide:      nil,
					Rollback:    false,
					ReadOnly:    false,
					StepRefusal: false,
					Idempotency: opt.None[TxIdempotency](),
					Commit:      opt.Some(TxCommitSteps{Count: len(marked), Only: true}),
					Cut:         opt.None[TxStreamCut](),
					Sched:       opt.None[SchedFill](),
					Settlements: nil,
					Between:     opt.None[TxBetween](),
				},
			}
		default:
			return TxOp{
				Tenant: tn,
				Body: TransactionBody{
					Steps:       marked,
					Decide:      nil,
					Rollback:    rollback,
					ReadOnly:    false,
					StepRefusal: false,
					Idempotency: opt.None[TxIdempotency](),
					Commit:      opt.None[TxCommitSteps](),
					Cut:         opt.None[TxStreamCut](),
					Sched:       opt.None[SchedFill](),
					Settlements: nil,
					Between:     opt.None[TxBetween](),
				},
			}
		}
	}
	return ExecuteTxOp(tn, marked...)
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
func (p *Planner) npSkip(rng *rand.Rand) history.Step {
	w := p.Writer()
	n := 2 + rng.IntN(3)
	var params []history.Value
	add := func(v history.Value) string {
		params = append(params, v)
		return Mark(len(params) - 1)
	}
	var rows []string
	ids := make([]history.Value, n)
	for j := range n {
		ids[j] = p.NewKey(j)
		switch r := rng.IntN(6); {
		case r < 2:
			ids[j] = p.npHot(rng)
		case r == 2 && j > 0:
			ids[j] = ids[j-1]
		}
		var c string
		switch rng.IntN(7) {
		case 0:
			c = "CAST(lower(" + add(history.StringValue(fmt.Sprint(rng.IntN(3)))) + ") AS INT64)"
		case 1:
			c = "CAST(lower(" + add(history.StringValue(MarkerEventName+"-c")) + ") AS INT64)"
		case 2:
			v := history.Int64Value(int64(rng.IntN(3)))
			c = "NULLIF(CAST(" + add(v) + " AS INT64), CAST(" + add(v) + " AS INT64))"
		case 3:
			c = "CAST(" + add(history.Int64Value(2)) + " AS INT64) / CAST(" + add(history.Int64Value(int64(rng.IntN(2)))) + " AS INT64)"
		case 4:
			at := ids[max(j-1, 0)]
			c = "(SELECT count(*) FROM " + NpTable + " AS x WHERE x.id = " + add(at) + ")"
		default:
			c = add(history.Int64Value(int64(rng.IntN(3))))
		}
		rows = append(rows, "("+add(ids[j])+", "+add(p.uniqueValue(rng))+", "+c+", "+add(w)+")")
	}
	sql := "INSERT INTO " + NpTable + " (id, u, c, w) VALUES " + strings.Join(rows, ", ")
	switch rng.IntN(4) {
	case 1:
		sql += " ON CONFLICT (id) DO NOTHING"
	case 2:
		sql += " ON CONFLICT (id) DO UPDATE SET c = excluded.c, w = excluded.w"
	case 3:
		sql += " ON CONFLICT (id) DO UPDATE SET c = excluded.c, w = excluded.w WHERE " + NpTable + ".c <> excluded.c"
	}
	sql += " ON ROW ERROR SKIP"
	if rng.IntN(2) == 0 {
		sql += " RETURNING id, u, c"
	}
	return history.Step{SQL: sql, Params: params}
}

// npUpsert returns an INSERT ... ON CONFLICT with RETURNING and without ON
// ROW ERROR SKIP into npTable of two or three rows at distinct keys, of the
// batch alone or hot, with no value of u: DO NOTHING leaves the rows at
// keys that rows hold, and DO UPDATE with WHERE the rows whose c it would
// not change, so the rows that it returns can leave out input rows.
func (p *Planner) npUpsert(rng *rand.Rand) history.Step {
	w := p.Writer()
	var ts tuples
	hot := rng.Perm(p.Rules.hot)
	for j := range 2 + rng.IntN(2) {
		id := p.NewKey(j)
		if j < len(hot) && rng.IntN(2) == 0 {
			id = history.Int64Value(int64(hot[j]))
		}
		ts.add(id, history.NullValue(), history.Int64Value(int64(rng.IntN(3))), w)
	}
	st := ts.step("INSERT INTO " + NpTable + " (id, u, c, w)")
	switch rng.IntN(3) {
	case 0:
		st.SQL += " ON CONFLICT (id) DO NOTHING RETURNING id"
	case 1:
		st.SQL += " ON CONFLICT (id) DO UPDATE SET c = excluded.c, w = excluded.w WHERE " + NpTable + ".c <> excluded.c RETURNING id, c"
	default:
		st.SQL += " ON CONFLICT (id) DO UPDATE SET c = " + NpTable + ".c, w = " + NpTable + ".w RETURNING id, c"
	}
	return st
}

// ncSkip returns an INSERT into ncTable with ON ROW ERROR SKIP from unnest
// of a parameter of two to four rows, whose link is a CAST of a string: a
// hot key of npTable, which a row can hold or not, a key that no row holds,
// or the marker of the names of the events, which fails with INVALID_VALUE.
// A row can have the key of the row before it. It has RETURNING at times.
func (p *Planner) ncSkip(rng *rand.Rand) history.Step {
	w := p.Writer()
	n := 2 + rng.IntN(3)
	elems := make([]history.Value, n)
	for j := range n {
		id := p.NewKey(j)
		if j > 0 && rng.IntN(5) == 0 {
			id = p.NewKey(j - 1)
		}
		ref := history.StringValue(fmt.Sprint(*p.npHot(rng).Int64))
		switch rng.IntN(5) {
		case 0:
			ref = history.StringValue(fmt.Sprint(-1 - rng.IntN(3)))
		case 1:
			ref = history.StringValue(MarkerEventName + "-p")
		}
		elems[j] = history.StructValue(id, ref, w)
	}
	sql := "INSERT INTO " + NcTable + " (id, p, w) SELECT u.id, CAST(u.p AS INT64), u.w FROM unnest($p1) AS u(id INT64, p STRING, w STRING) ON ROW ERROR SKIP"
	if rng.IntN(2) == 0 {
		sql += " RETURNING id, p"
	}
	return history.Step{SQL: sql, Params: []history.Value{history.ArrayValue(elems...)}}
}

// apSkip returns the statements of a batch with a tenant ID that insert two
// or three rows into apTable with ON ROW ERROR SKIP: the first with the
// amount startAmount, and the others with startAmount or an amount that
// breaks a CHECK constraint after the row took its number. It has RETURNING
// or an assert at times. Then, at times, an insert into acTable of one child
// per accepted apTable row, through RETURNING id and step_params.
func (p *Planner) apSkip(rng *rand.Rand) []history.Step {
	w := p.Writer()
	var ts tuples
	n := 2 + rng.IntN(2)
	failing := 0
	for j := range n {
		amount := int64(StartAmount)
		if j > 0 {
			switch rng.IntN(3) {
			case 0:
				amount, failing = -1, failing+1
			case 1:
				amount, failing = apMaxAmount+1, failing+1
			}
		}
		ts.add(history.Int64Value(amount), w)
	}
	st := ts.step("INSERT INTO " + ApTable + " (n, w)")
	st.SQL += " ON ROW ERROR SKIP"
	hasReturning := false
	switch rng.IntN(4) {
	case 0:
		st.SQL += " RETURNING id, n, d"
		hasReturning = true
	case 1:
		st.Assert = history.ChangedBound(history.AssertMax, uint64(n-failing))
	case 2:
		if rng.IntN(2) == 0 {
			st.Assert = history.ChangedBound(history.AssertEq, uint64(n))
		}
	}
	steps := []history.Step{st}
	if rng.IntN(2) == 0 {
		if !hasReturning {
			steps[0].SQL += " RETURNING id"
		}
		steps = append(steps, history.Step{
			SQL:        "INSERT INTO " + AcTable + " (p, k, w) SELECT u.id, $p1, $p2 FROM unnest($p3) AS u(id INT64)",
			Params:     []history.Value{p.NewKey(0), w, history.OmittedValue()},
			StepParams: map[string]history.StepRef{"p3": history.RowSetColumnsRef(0, "id")},
		})
	}
	return steps
}
