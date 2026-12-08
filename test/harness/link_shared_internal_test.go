package harness

import (
	"bytes"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// runMultiScript executes reqs on a real server, returning the ops, ordered
// multi-shard commits, shard map, merged state, and per-shard layers/commits.
func runMultiScript(t *testing.T, reqs []txOp, want []Outcome) ([]Op, []Commit, map[logentry.LSN]string, Model, map[string]Model, map[string][]Commit) {
	t.Helper()
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "data")
	rec := &recorder{}
	stop, err := runServerLife(t.Context(), dir, 0, dataDir, func(addr string) error {
		return sendAll(t.Context(), addr, EntryGRPC, 0, 0, reqs, rec)
	})
	if err != nil {
		t.Fatal(err)
	}
	if vs := CheckStop(stop); len(vs) > 0 {
		t.Fatalf("the server stopped by itself: %v", vs)
	}
	ops, err := Ops(rec.history())
	if err != nil {
		t.Fatal(err)
	}
	if len(want) > 0 {
		for i, w := range want {
			if i >= len(ops) {
				t.Fatalf("got %d ops, want at least %d", len(ops), len(want))
			}
			if ops[i].Outcome != w {
				t.Fatalf("operation %d ended with %s (reason=%q err=%q), want %s", i, ops[i].Outcome, ops[i].Reason, ops[i].Error, w)
			}
		}
	}
	mr, err := readMultiCommits(t.Context(), filepath.Join(dataDir, serverWALDir), filepath.Join(dir, removedWALDir), filepath.Join(dir, "readback"))
	if err != nil {
		t.Fatal(err)
	}
	globalCommits, shardOf, _, _, err := buildEpochCommits(mr.frames)
	if err != nil {
		t.Fatal(err)
	}
	_, byShard, err := openStopAll(dataDir, mr.byShard)
	if err != nil {
		t.Fatal(err)
	}
	layers, mergeVs := mergeShardLayers(byShard)
	if len(mergeVs) > 0 {
		t.Fatalf("mergeShardLayers: %v", mergeVs)
	}
	if vs := CheckOnlineChanges(mr.frames, ops); len(vs) > 0 {
		t.Fatalf("CheckOnlineChanges reported: %v", vs)
	}
	commitsByShard := make(map[string][]Commit, len(mr.byShard))
	for sid, sb := range mr.byShard {
		commitsByShard[sid] = sb.commits
	}
	return ops, globalCommits, shardOf, layers, byShard, commitsByShard
}

// TestChecksPassOnNominalCompositeLinkAndSharedScript verifies that the
// reference models and checkers (CheckTransactions, CheckState,
// CheckShardPlacement, CheckOnlineChanges, CheckSerial, and CheckSerialState)
// report zero violations across nominal types, zero-rewrite multi-table LINK
// SET DATA TYPE, composite LINKs (column-sharing, partial-NULL, PK-prefix,
// ADD LINK / DROP LINK), x.(...), 2-column scalar subqueries, non_null,
// standalone FROM unnest(?), cross-link ORDER BY pagination, and SHARED tables
// with SH-1 rejections.
func TestChecksPassOnNominalCompositeLinkAndSharedScript(t *testing.T) {
	i, s, null := Int64Value, StringValue, NullValue()
	step := func(sql string, params ...Value) Step { return Step{SQL: sql, Params: params} }
	batch := func(tn string, steps ...Step) txOp {
		return txOp{method: MethodExecuteTx, tenant: tn, minLatestCatalog: true, steps: steps}
	}
	ddl := func(m int64, sqls ...string) txOp {
		steps := make([]Step, len(sqls))
		for k, sql := range sqls {
			steps[k] = Step{SQL: sql}
		}
		return txOp{method: MethodExecuteTx, key: ddlMarkerKey(m), steps: steps}
	}

	unnestRows := ArrayValue(
		StructValue(i(10), i(0), i(0), i(0), s("u1")),
		StructValue(i(11), i(0), null, i(0), s("u2")),
		StructValue(i(12), null, null, null, s("u3")),
	)

	var reqs []txOp
	var want []Outcome
	add := func(op txOp, out Outcome) {
		reqs = append(reqs, op)
		want = append(want, out)
	}

	// 1. Setup marker tables, nominal types, composite LINK tables, and SHARED table.
	add(ddl(1,
		createMarkerTable,
		createTenantMarkerTable,
		"CREATE TABLE np (id INT64, c INT64, PRIMARY KEY (id))",
		"CREATE TYPE nom_id AS INT64",
		"CREATE TABLE nom_p (id INT64, label STRING, PRIMARY KEY (id))",
		"CREATE TABLE nom_c (id INT64, pid Nullable(INT64), PRIMARY KEY (id), LINK p (pid) TO nom_p)",
		"CREATE TABLE cp (g STRING, a INT64, b INT64, rank Nullable(INT64), w STRING, TENANT KEY (g), PRIMARY KEY (a, b), INDEX (rank))",
		"CREATE TABLE cp2 (g STRING, a INT64, c INT64, label STRING, TENANT KEY (g), PRIMARY KEY (a, c))",
		"CREATE TABLE cc (g STRING, id INT64, a Nullable(INT64), b Nullable(INT64), c Nullable(INT64), w STRING, TENANT KEY (g), PRIMARY KEY (id), INDEX (a), LINK l1 (a, b) TO cp, LINK l2 (a, c) TO cp2)",
		"CREATE TABLE cc_pk (g STRING, a INT64, b INT64, seq INT64, w STRING, TENANT KEY (g), PRIMARY KEY (a, b, seq), LINK lp (a, b) TO cp)",
		"CREATE TABLE sh_cfg (k INT64, v INT64, tag STRING, w STRING, SHARED, PRIMARY KEY (k), INDEX (v))",
		"CREATE TABLE tn_sh_out (g STRING, k INT64, cfg_k INT64, seen_v INT64, w STRING, TENANT KEY (g), PRIMARY KEY (k))",
	), OK)

	// 2. Populate Shard 0 tables + zero-rewrite multi-table LINK SET DATA TYPE migration.
	add(batch("",
		step("INSERT INTO np (id, c) VALUES (1, 10)"),
		step("INSERT INTO nom_p (id, label) VALUES (1, 'one'), (2, 'two')"),
		step("INSERT INTO nom_c (id, pid) VALUES (1, 1), (2, NULL)"),
		step("INSERT INTO sh_cfg (k, v, tag, w) VALUES (0, 10, 'init', 's0')"),
		markerStep(2),
	), OK)
	add(ddl(3,
		"ALTER TABLE nom_p ALTER COLUMN id SET DATA TYPE nom_id",
		"ALTER TABLE nom_c ALTER COLUMN pid SET DATA TYPE Nullable(nom_id)",
	), OK)
	add(txOp{method: MethodQuery, minLatestCatalog: true, steps: []Step{
		step("SELECT c.id, c.p.(id, label) FROM nom_c AS c ORDER BY c.id"),
	}}, OK)
	// DROP TYPE while referenced fails with DEPENDENTS_EXIST.
	add(ddl(4, "DROP TYPE nom_id"), Fail)
	// Migrate back and drop type.
	add(ddl(5,
		"ALTER TABLE nom_p ALTER COLUMN id SET DATA TYPE INT64",
		"ALTER TABLE nom_c ALTER COLUMN pid SET DATA TYPE Nullable(INT64)",
	), OK)
	add(ddl(6, "DROP TYPE nom_id"), OK)

	// 3. Same-DDL-tx CREATE TABLE + ADD LINK, separate-tx ADD LINK rejection, and DROP LINK.
	add(ddl(7,
		"CREATE TABLE cl_p (a INT64, b INT64, PRIMARY KEY (a, b))",
		"CREATE TABLE cl_c (id INT64, a Nullable(INT64), b Nullable(INT64), PRIMARY KEY (id))",
		"ALTER TABLE cl_c ADD LINK cl (a, b) TO cl_p",
	), OK)
	add(batch("",
		step("INSERT INTO cl_p (a, b) VALUES (1, 2)"),
		step("INSERT INTO cl_c (id, a, b) VALUES (1, 1, NULL), (2, 1, 2)"),
		markerStep(8),
	), OK)
	badAdd := ddl(9, "ALTER TABLE cl_c ADD LINK cl2 (a, b) TO cl_p")
	badAdd.probe = true
	add(badAdd, Fail)
	add(ddl(10, "ALTER TABLE cl_c DROP LINK cl"), OK)
	add(batch("", step("DELETE FROM cl_p WHERE a = 1 AND b = 2"), markerStep(11)), OK)

	// 4. Composite LINK data, standalone FROM unnest(?), x.(...), 2-col scalar subquery, non_null.
	add(batch("ta",
		step("INSERT INTO cp (a, b, rank, w) VALUES (0, 0, 10, 'p00'), (0, 1, 20, 'p01'), (1, 0, 10, 'p10'), (1, 1, NULL, 'p11')"),
		step("INSERT INTO cp2 (a, c, label) VALUES (0, 0, 'l00'), (0, 1, 'l01'), (1, 0, 'l10')"),
		step("INSERT INTO cc (id, a, b, c, w) VALUES (1, 0, 0, 0, 'c1'), (2, 1, 0, 0, 'c2'), (3, 1, 1, NULL, 'c3')"),
		step("INSERT INTO cc (id, a, b, c, w) SELECT u.id, u.a, u.b, u.c, u.w FROM unnest(?) AS u(id, a, b, c, w)", ArrayValue()),
		step("INSERT INTO cc (id, a, b, c, w) SELECT u.id, u.a, u.b, u.c, u.w FROM unnest(?) AS u(id, a, b, c, w)", unnestRows),
		step("INSERT INTO cc_pk (a, b, seq, w) VALUES (0, 0, 1, 'pk1')"),
		markerStepIn("ta", 12),
	), OK)
	add(txOp{method: MethodQuery, tenant: "ta", steps: []Step{
		step("SELECT s.id, s.l1.(a, rank AS r, w), s.l2.(label) FROM cc AS s ORDER BY s.id"),
	}}, OK)
	add(txOp{method: MethodQuery, tenant: "ta", steps: []Step{
		step("SELECT p.a, p.b, (SELECT ch.id, ch.w FROM cc AS ch WHERE ch.a = p.a AND ch.b = p.b AND ch.g = p.g ORDER BY id LIMIT 1) AS first_c FROM cp AS p"),
	}}, OK)
	add(txOp{method: MethodQuery, tenant: "ta", steps: []Step{
		step("SELECT s.id, non_null(s.a) AS a_nn, s.l1.rank FROM cc AS s WHERE s.a IS NOT NULL AND non_null(s.a) >= 0"),
	}}, OK)
	// Unguarded non_null on NULL row fails with NOT_NULL_VIOLATION.
	add(batch("ta", step("UPDATE cc SET w = 'x' WHERE non_null(a) >= 0"), markerStepIn("ta", 13)), Fail)

	// 5. SHARED table updates on Shard 0 + tenanted reads/writes + SH-1 rejections.
	add(txOp{method: MethodQuery, tenant: "ta", steps: []Step{
		step("SELECT k, v, tag FROM sh_cfg WHERE k = 0"),
	}}, OK)
	add(batch("", step("UPDATE sh_cfg SET v = 25, tag = 'v2', w = 's0' WHERE k = 0"), markerStep(14)), OK)
	add(txOp{method: MethodQuery, tenant: "ta", steps: []Step{
		step("SELECT k, v, tag FROM sh_cfg WHERE k = 0"),
	}}, OK)
	add(batch("ta",
		step("SELECT k, v FROM sh_cfg WHERE k = 0"),
		step("INSERT INTO tn_sh_out (k, cfg_k, seen_v, w) SELECT 1, k, v, 'out1' FROM sh_cfg WHERE k = 0"),
		markerStepIn("ta", 15),
	), OK)
	add(txOp{method: MethodExecuteTx, tenant: "ta", probe: true, steps: []Step{
		step("UPDATE sh_cfg SET v = 99 WHERE k = 0"),
	}}, Fail)
	add(txOp{method: MethodQuery, tenant: "ta", probe: true, steps: []Step{
		step("SELECT id, c FROM np WHERE id = 1"),
	}}, Fail)

	// 6. Cross-link ORDER BY s.l1.rank pagination (duplicate ranks + dual-NULLs, forward + backward).
	// Placed last because pageWalk emits multiple Query ops in the history.
	reqs = append(reqs, txOp{
		method: MethodQuery,
		tenant: "ta",
		steps:  []Step{{SQL: "SELECT s.id, s.l1.rank, s.w FROM cc AS s ORDER BY s.l1.rank ASC NULLS LAST", PageSize: 2, PageDir: PageForward}},
		pageWalk: &pageWalk{
			chainID:  1,
			backward: true,
			maxPages: 10,
		},
	})

	ops, commits, shardOf, layers, byShard, commitsByShard := runMultiScript(t, reqs, want)
	c, err := checkTransactionsMulti(ops, commits, shardOf)
	if err != nil {
		t.Fatalf("checkTransactionsMulti: %v", err)
	}
	if len(c.violations) > 0 {
		t.Fatalf("checkTransactionsMulti violations: %v", c.violations)
	}
	if vs := CheckState(layers); len(vs) > 0 {
		t.Fatalf("CheckState violations: %v", vs)
	}
	if vs := CheckShardPlacement(byShard, commitsByShard); len(vs) > 0 {
		t.Fatalf("CheckShardPlacement violations: %v", vs)
	}
	serialVs, err := checkSerial(t.Context(), filepath.Join(t.TempDir(), "serial"), c, layers)
	if err != nil {
		t.Fatalf("checkSerial: %v", err)
	}
	if len(serialVs) > 0 {
		t.Fatalf("checkSerial violations: %v", serialVs)
	}
}

// TestCheckTransactionsDetectsStaleSharedRead verifies that CheckTransactions
// reports TX-4 when a tenanted Query after a Shard 0 SHARED table update
// returns the stale pre-update row.
func TestCheckTransactionsDetectsStaleSharedRead(t *testing.T) {
	i, s := Int64Value, StringValue
	step := func(sql string, params ...Value) Step { return Step{SQL: sql, Params: params} }
	reqs := []txOp{
		{method: MethodExecuteTx, key: ddlMarkerKey(1), steps: []Step{
			{SQL: createMarkerTable},
			{SQL: "CREATE TABLE sh_cfg (k INT64, v INT64, SHARED, PRIMARY KEY (k))"},
		}},
		{method: MethodExecuteTx, minLatestCatalog: true, steps: []Step{
			step("INSERT INTO sh_cfg (k, v) VALUES (?, ?)", i(0), i(10)),
			markerStep(2),
		}},
		{method: MethodExecuteTx, minLatestCatalog: true, steps: []Step{
			step("UPDATE sh_cfg SET v = ? WHERE k = ?", i(20), i(0)),
			markerStep(3),
		}},
		{method: MethodQuery, tenant: "ta", minLatestCatalog: true, steps: []Step{
			step("SELECT k, v FROM sh_cfg WHERE k = ?", i(0)),
		}},
	}
	ops, commits, shardOf, _, _, _ := runMultiScript(t, reqs, []Outcome{OK, OK, OK, OK})
	// Corrupt the final Query response to return stale v = 10 instead of v = 20.
	badOps := slices.Clone(ops)
	qOp := badOps[len(badOps)-1]
	qOp.Response = &Response{Results: []StepResult{{
		Columns: qOp.Response.Results[0].Columns,
		Rows:    [][]Value{{i(0), i(10)}},
	}}}
	badOps[len(badOps)-1] = qOp
	c, err := checkTransactionsMulti(badOps, commits, shardOf)
	if err != nil {
		t.Fatalf("checkTransactionsMulti: %v", err)
	}
	if !slices.ContainsFunc(c.violations, func(v Violation) bool { return v.Invariant == "TX-4" }) {
		t.Fatalf("expected TX-4 violation for stale SHARED read, got %v", c.violations)
	}
	_ = s
}

// TestCheckSharedIsolationDetectsAcceptedTenantWriteAndNonSharedRead verifies
// that checkSharedIsolation reports SH-1 if a tenanted write to a SHARED table
// or a tenanted read of a non-SHARED non-tenant table succeeds.
func TestCheckSharedIsolationDetectsAcceptedTenantWriteAndNonSharedRead(t *testing.T) {
	reqs := []txOp{
		{method: MethodExecuteTx, key: ddlMarkerKey(1), steps: []Step{
			{SQL: createMarkerTable},
			{SQL: "CREATE TABLE sh_cfg (k INT64, v INT64, SHARED, PRIMARY KEY (k))"},
			{SQL: "CREATE TABLE priv_t (k INT64, v INT64, PRIMARY KEY (k))"},
		}},
		{method: MethodExecuteTx, tenant: "ta", probe: true, minLatestCatalog: true, steps: []Step{
			{SQL: "UPDATE sh_cfg SET v = 1 WHERE k = 0"},
		}},
		{method: MethodQuery, tenant: "ta", probe: true, minLatestCatalog: true, steps: []Step{
			{SQL: "SELECT k, v FROM priv_t"},
		}},
	}
	ops, commits, shardOf, _, _, _ := runMultiScript(t, reqs, []Outcome{OK, Fail, Fail})

	for _, tc := range []struct {
		name string
		idx  int
		want string
	}{
		{"tenant_write_shared", 1, "wrote non-tenant table sh_cfg"},
		{"tenant_read_non_shared", 2, "read non-SHARED non-tenant table priv_t"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mut := slices.Clone(ops)
			mut[tc.idx].Outcome = OK
			mut[tc.idx].Reason = ""
			mut[tc.idx].Response = &Response{Results: []StepResult{{}}}
			c, err := checkTransactionsMulti(mut, commits, shardOf)
			if err != nil {
				t.Fatalf("checkTransactionsMulti: %v", err)
			}
			if !slices.ContainsFunc(c.violations, func(v Violation) bool {
				return v.Invariant == "SH-1" && strings.Contains(v.Message, tc.want)
			}) {
				t.Fatalf("expected SH-1 violation containing %q, got %v", tc.want, c.violations)
			}
		})
	}
}

// TestCheckStateDetectsNominalTypeAndSharedSchemaViolations verifies that
// CheckState reports TX-5 for missing nominal type descriptors, mismatched
// nominal base types, SHARED+TENANT KEY tables, and dangling composite LINKs.
func TestCheckStateDetectsNominalTypeAndSharedSchemaViolations(t *testing.T) {
	reqs := []txOp{
		{method: MethodExecuteTx, key: ddlMarkerKey(1), steps: []Step{
			{SQL: createMarkerTable},
			{SQL: createTenantMarkerTable},
			{SQL: "CREATE TYPE nom_x AS INT64"},
			{SQL: "CREATE TABLE nom_tbl (id nom_x, PRIMARY KEY (id))"},
			{SQL: "CREATE TABLE cp (g STRING, a INT64, b INT64, TENANT KEY (g), PRIMARY KEY (a, b))"},
			{SQL: "CREATE TABLE cc (g STRING, id INT64, a Nullable(INT64), b Nullable(INT64), TENANT KEY (g), PRIMARY KEY (id), LINK l1 (a, b) TO cp)"},
		}},
		{method: MethodExecuteTx, tenant: "ta", minLatestCatalog: true, steps: []Step{
			{SQL: "INSERT INTO cp (a, b) VALUES (1, 2)"},
			{SQL: "INSERT INTO cc (id, a, b) VALUES (10, 1, 2)"},
			markerStepIn("ta", 2),
		}},
	}
	_, _, _, layers, _, _ := runMultiScript(t, reqs, []Outcome{OK, OK})

	cloneModel := func(m Model) Model {
		out := Model{Tables: make(map[string]string, len(m.Tables))}
		for k, v := range m.Tables {
			out.Tables[k] = v
		}
		return out
	}

	// Find descriptor keys for nom_x and cp.
	var nomTypeKey, cpTableKey string
	var nomTypeID, cpTableID catalog.ObjectID
	for k, v := range layers.Tables {
		if !bytes.HasPrefix([]byte(k), keys.Descriptor.Tag()) {
			continue
		}
		id, err := catalog.DecodeDescriptorKey([]byte(k))
		if err != nil {
			continue
		}
		d, err := catalog.DecodeDescriptor(id, []byte(v))
		if err != nil {
			continue
		}
		switch d := d.(type) {
		case *catalog.NominalType:
			nomTypeKey, nomTypeID = k, id
		case *catalog.Table:
			if len(d.PrimaryKey.Columns) == 2 && d.HasTenant() {
				cpTableKey, cpTableID = k, id
			}
		}
	}
	if nomTypeKey == "" || cpTableKey == "" {
		t.Fatalf("failed to find descriptors (nomTypeKey=%q cpTableKey=%q)", nomTypeKey, cpTableKey)
	}

	t.Run("missing_nominal_descriptor", func(t *testing.T) {
		m := cloneModel(layers)
		delete(m.Tables, nomTypeKey)
		vs := CheckState(m)
		if !slices.ContainsFunc(vs, func(v Violation) bool {
			return v.Invariant == "TX-5" && strings.Contains(v.Message, "has no descriptor")
		}) {
			t.Fatalf("expected TX-5 missing nominal descriptor violation, got %v", vs)
		}
	})

	t.Run("mismatched_nominal_base_type", func(t *testing.T) {
		m := cloneModel(layers)
		badNT := &catalog.NominalType{ID: nomTypeID, Base: types.Of(types.String)}
		enc, err := catalog.EncodeDescriptor(badNT)
		if err != nil {
			t.Fatal(err)
		}
		m.Tables[nomTypeKey] = string(enc)
		vs := CheckState(m)
		if !slices.ContainsFunc(vs, func(v Violation) bool {
			return v.Invariant == "TX-5" && strings.Contains(v.Message, "has base type")
		}) {
			t.Fatalf("expected TX-5 mismatched nominal base type violation, got %v", vs)
		}
	})

	t.Run("dangling_nominal_type_user", func(t *testing.T) {
		m := cloneModel(layers)
		badNT := &catalog.NominalType{
			ID:    nomTypeID,
			Base:  types.Of(types.Int64),
			Users: []catalog.TypeUser{{Table: 99999, Column: 1, TableName: "public.missing"}},
		}
		enc, err := catalog.EncodeDescriptor(badNT)
		if err != nil {
			t.Fatal(err)
		}
		m.Tables[nomTypeKey] = string(enc)
		vs := CheckState(m)
		if !slices.ContainsFunc(vs, func(v Violation) bool {
			return v.Invariant == "TX-5" && strings.Contains(v.Message, "lists user table 99999")
		}) {
			t.Fatalf("expected TX-5 dangling nominal user violation, got %v", vs)
		}
	})

	t.Run("dangling_composite_link", func(t *testing.T) {
		m := cloneModel(layers)
		deleted := 0
		for k := range m.Tables {
			if !bytes.HasPrefix([]byte(k), keys.TableRow.Tag()) {
				continue
			}
			tid, _, _, err := keyspace.DecodeTableRowPrefix([]byte(k), false)
			if err == nil && catalog.ObjectID(tid) == cpTableID {
				delete(m.Tables, k)
				deleted++
			}
		}
		if deleted == 0 {
			t.Fatalf("expected to delete at least one row of cp (table %d)", cpTableID)
		}
		vs := CheckState(m)
		if !slices.ContainsFunc(vs, func(v Violation) bool {
			return v.Invariant == "TX-5" && strings.Contains(v.Message, "names the row")
		}) {
			t.Fatalf("expected TX-5 dangling composite LINK violation, got %v", vs)
		}
	})
}

// TestCountLinkSharedScenes verifies that countTxScenes counts all three
// composite LINK, SHARED OCC conflict, and cross-link ORDER BY pagination scenes.
func TestCountLinkSharedScenes(t *testing.T) {
	ops := []Op{
		// Worker 0 deletes composite LINK parent cp while Worker 1 inserts into cc.
		{
			ID: 1, Worker: 0, Invoked: 1, Ended: 5, Outcome: OK,
			Request: &Request{
				Method: MethodExecuteTx, Tenant: "ta", Life: 0,
				Steps: []Step{{SQL: "DELETE FROM cp WHERE a = 0 AND b = 1"}},
			},
		},
		{
			ID: 2, Worker: 1, Invoked: 2, Ended: 6, Outcome: OK,
			Request: &Request{
				Method: MethodExecuteTx, Tenant: "ta", Life: 0,
				Steps: []Step{{SQL: "INSERT INTO cc (id, a, b, c, w) VALUES (1, 0, 1, 1, 'w')"}},
			},
		},
		// Tenanted Transaction reading sh_cfg and writing tn_sh_out hits TX_CONFLICT
		// overlapping a Shard 0 UPDATE on sh_cfg.
		{
			ID: 3, Worker: 2, Invoked: 10, Ended: 20, Outcome: Fail, Reason: reasons.TxConflict.Reason(),
			Request: &Request{
				Method: MethodTransaction, Tenant: "ta", Life: 0,
				Steps: []Step{
					{SQL: "SELECT k, v FROM sh_cfg WHERE k = 0"},
					{SQL: "INSERT INTO tn_sh_out (k, cfg_k, seen_v, w) VALUES (1, 0, 10, 'w')"},
				},
			},
		},
		{
			ID: 4, Worker: 2, Invoked: 12, Ended: 16, Outcome: OK,
			Request: &Request{
				Method: MethodExecuteTx, Tenant: "", Life: 0,
				Steps: []Step{{SQL: "UPDATE sh_cfg SET v = v + 1, tag = 'x', w = 'w' WHERE k = 0"}},
			},
		},
		// Multi-page cross-link ORDER BY pagination on cc overlapping an UPDATE on cp.
		{
			ID: 5, Worker: 0, Invoked: 30, Ended: 32, Outcome: OK,
			Request: &Request{
				Method: MethodQuery, Tenant: "ta", Life: 0, PageChain: 1,
				Steps: []Step{{SQL: "SELECT s.id, s.l1.rank, s.w FROM cc AS s ORDER BY s.l1.rank ASC NULLS LAST", PageSize: 2}},
			},
		},
		{
			ID: 6, Worker: 1, Invoked: 31, Ended: 35, Outcome: OK,
			Request: &Request{
				Method: MethodExecuteTx, Tenant: "ta", Life: 0,
				Steps: []Step{{SQL: "UPDATE cp SET rank = 99, w = 'w' WHERE a = 0 AND b = 0"}},
			},
		},
		{
			ID: 7, Worker: 0, Invoked: 34, Ended: 38, Outcome: OK,
			Request: &Request{
				Method: MethodQuery, Tenant: "ta", Life: 0, PageChain: 1,
				Steps: []Step{{SQL: "SELECT s.id, s.l1.rank, s.w FROM cc AS s ORDER BY s.l1.rank ASC NULLS LAST", PageSize: 2, PageToken: "tok"}},
			},
		},
	}

	sc := countTxScenes(ops, 40)
	for _, name := range LinkSharedSceneNames {
		if sc[name] == 0 {
			t.Errorf("scene %q count = 0, want > 0 (all=%v)", name, sc)
		}
	}
}
