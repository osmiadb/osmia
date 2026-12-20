package harness

import (
	"bytes"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// runMultiScript executes reqs on a real server, returning the ops, ordered
// multi-shard commits, shard map, merged state, and per-shard layers/commits.
func runMultiScript(t *testing.T, reqs []workload.TxOp, want []history.Outcome) ([]history.Op, []history.Commit, map[logentry.LSN]ids.ShardID, history.Model, map[ids.ShardID]history.Model, map[ids.ShardID][]history.Commit) {
	t.Helper()
	NeedProcesses(t)
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "data")
	rec := &recorder{}
	stop, err := runServerLife(Context(t), dir, 0, dataDir, func(addr string) error {
		return sendAll(Context(t), addr, history.EntryGRPC, 0, 0, reqs, rec)
	})
	if err != nil {
		t.Fatal(err)
	}
	if vs := check.CheckStop(stop); len(vs) > 0 {
		t.Fatalf("the server stopped by itself: %v", vs)
	}
	ops, err := history.Ops(rec.history())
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
	mr, err := readMultiCommits(Context(t), filepath.Join(dataDir, serverWALDir), filepath.Join(dir, removedWALDir), filepath.Join(dir, "readback"))
	if err != nil {
		t.Fatal(err)
	}
	globalCommits, shardOf, _, _, err := check.BuildEpochCommits(mr.frames)
	if err != nil {
		t.Fatal(err)
	}
	_, byShard, err := openStopAll(dataDir, mr.byShard)
	if err != nil {
		t.Fatal(err)
	}
	layers, mergeVs := check.MergeShardLayers(byShard)
	if len(mergeVs) > 0 {
		t.Fatalf("mergeShardLayers: %v", mergeVs)
	}
	if vs := check.CheckOnlineChanges(mr.frames, ops); len(vs) > 0 {
		t.Fatalf("CheckOnlineChanges reported: %v", vs)
	}
	commitsByShard := make(map[ids.ShardID][]history.Commit, len(mr.byShard))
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
	i, s, null := history.Int64Value, history.StringValue, history.NullValue()
	step := func(sql string, params ...history.Value) history.Step { return history.Step{SQL: sql, Params: params} }
	batch := func(tn string, steps ...history.Step) workload.TxOp {
		return workload.TxOp{Method: history.MethodExecuteTx, Tenant: tn, MinLatestCatalog: true, Steps: steps}
	}
	ddl := func(m int64, sqls ...string) workload.TxOp {
		steps := make([]history.Step, len(sqls))
		for k, sql := range sqls {
			steps[k] = history.Step{SQL: sql}
		}
		return workload.TxOp{Method: history.MethodExecuteTx, Key: workload.DDLMarkerKey(m), Steps: steps}
	}

	unnestRows := history.ArrayValue(
		history.StructValue(i(10), i(0), i(0), i(0), s("u1")),
		history.StructValue(i(11), i(0), null, i(0), s("u2")),
		history.StructValue(i(12), null, null, null, s("u3")),
	)

	var reqs []workload.TxOp
	var want []history.Outcome
	var wantReason []string
	add := func(op workload.TxOp, out history.Outcome, reason ...string) {
		reqs = append(reqs, op)
		want = append(want, out)
		r := ""
		if len(reason) > 0 {
			r = reason[0]
		}
		wantReason = append(wantReason, r)
	}

	// 1. Setup marker tables, nominal types, composite LINK tables, and SHARED table.
	add(ddl(1,
		workload.CreateTenantType,
		workload.CreateMarkerTable,
		workload.CreateTenantMarkerTable,
		"CREATE TABLE np (id INT64, c INT64, PRIMARY KEY (id))",
		"CREATE TYPE nom_id AS INT64",
		"CREATE TABLE nom_p (id INT64, label STRING, PRIMARY KEY (id))",
		"CREATE TABLE nom_c (id INT64, pid Nullable(INT64), PRIMARY KEY (id), LINK p (pid) TO nom_p ENFORCED, INDEX (pid))",
		"CREATE TABLE cp (g h_tenant, a INT64, b INT64, rank Nullable(INT64), w STRING, PRIMARY KEY (a, b), INDEX (rank)) TENANT KEY (g)",
		"CREATE TABLE cp2 (g h_tenant, a INT64, c INT64, label STRING, PRIMARY KEY (a, c)) TENANT KEY (g)",
		"CREATE TABLE cc (g h_tenant, id INT64, a Nullable(INT64), b Nullable(INT64), c Nullable(INT64), w STRING, PRIMARY KEY (id), INDEX (a), LINK l1 (a, b) TO cp ENFORCED, LINK l2 (a, c) TO cp2 ENFORCED, INDEX (b), INDEX (c)) TENANT KEY (g)",
		"CREATE TABLE cc_pk (g h_tenant, a INT64, b INT64, seq INT64, w STRING, PRIMARY KEY (a, b, seq), LINK lp (a, b) TO cp ENFORCED) TENANT KEY (g)",
		"CREATE TABLE sh_cfg (k INT64, v INT64, tag STRING, w STRING, PRIMARY KEY (k), INDEX (v)) SHARED",
		"CREATE TABLE tn_sh_out (g h_tenant, k INT64, cfg_k INT64, seen_v INT64, w STRING, PRIMARY KEY (k)) TENANT KEY (g)",
	), history.OK)

	// 2. Populate Shard 0 tables + zero-rewrite multi-table LINK SET DATA TYPE migration.
	add(batch("",
		step("INSERT INTO np (id, c) VALUES (1, 10)"),
		step("INSERT INTO nom_p (id, label) VALUES (1, 'one'), (2, 'two')"),
		step("INSERT INTO nom_c (id, pid) VALUES (1, 1), (2, NULL)"),
		step("INSERT INTO sh_cfg (k, v, tag, w) VALUES (0, 10, 'init', 's0')"),
		workload.MarkerStep(2),
	), history.OK)
	add(ddl(3,
		"ALTER TABLE nom_p ALTER COLUMN id SET DATA TYPE nom_id",
		"ALTER TABLE nom_c ALTER COLUMN pid SET DATA TYPE Nullable(nom_id)",
	), history.OK)
	add(workload.TxOp{Method: history.MethodQuery, MinLatestCatalog: true, Steps: []history.Step{
		step("SELECT c.id, c.p.(id, label) FROM nom_c AS c ORDER BY c.id"),
	}}, history.OK)
	// DROP TYPE while referenced fails with DEPENDENTS_EXIST.
	add(ddl(4, "DROP TYPE nom_id"), history.Fail, reasons.DependentsExist.Reason())
	// Migrate back and drop type.
	add(ddl(5,
		"ALTER TABLE nom_p ALTER COLUMN id SET DATA TYPE INT64",
		"ALTER TABLE nom_c ALTER COLUMN pid SET DATA TYPE Nullable(INT64)",
	), history.OK)
	add(ddl(6, "DROP TYPE nom_id"), history.OK)

	// 3. Same-DDL-tx CREATE TABLE + ADD LINK, separate-tx ADD LINK rejection, and DROP LINK.
	add(ddl(7,
		"CREATE TABLE cl_p (a INT64, b INT64, PRIMARY KEY (a, b))",
		"CREATE TABLE cl_c (id INT64, a Nullable(INT64), b Nullable(INT64), PRIMARY KEY (id), INDEX (a), INDEX (b))",
		"ALTER TABLE cl_c ADD LINK cl (a, b) TO cl_p ENFORCED",
	), history.OK)
	add(batch("",
		step("INSERT INTO cl_p (a, b) VALUES (1, 2)"),
		step("INSERT INTO cl_c (id, a, b) VALUES (1, 1, NULL), (2, 1, 2)"),
		workload.MarkerStep(8),
	), history.OK)
	badAdd := ddl(9, "ALTER TABLE cl_c ADD LINK cl2 (a, b) TO cl_p ENFORCED")
	badAdd.Probe = true
	add(badAdd, history.Fail, reasons.InvalidRequest.Reason())
	add(ddl(10, "ALTER TABLE cl_c DROP LINK cl"), history.OK)
	add(batch("", step("DELETE FROM cl_p WHERE a = 1 AND b = 2"), workload.MarkerStep(11)), history.OK)

	// 4. Composite LINK data, standalone FROM unnest(?), x.(...), 2-col scalar subquery, non_null.
	add(batch("ta",
		step("INSERT INTO cp (a, b, rank, w) VALUES (0, 0, 10, 'p00'), (0, 1, 20, 'p01'), (1, 0, 10, 'p10'), (1, 1, NULL, 'p11')"),
		step("INSERT INTO cp2 (a, c, label) VALUES (0, 0, 'l00'), (0, 1, 'l01'), (1, 0, 'l10')"),
		step("INSERT INTO cc (id, a, b, c, w) VALUES (1, 0, 0, 0, 'c1'), (2, 1, 0, 0, 'c2'), (3, 1, 1, NULL, 'c3')"),
		step("INSERT INTO cc (id, a, b, c, w) SELECT u.id, u.a, u.b, u.c, u.w FROM unnest($p1) AS u(id, a, b, c, w)", history.ArrayValue()),
		step("INSERT INTO cc (id, a, b, c, w) SELECT u.id, u.a, u.b, u.c, u.w FROM unnest($p1) AS u(id, a, b, c, w)", unnestRows),
		step("INSERT INTO cc_pk (a, b, seq, w) VALUES (0, 0, 1, 'pk1')"),
		workload.MarkerStepIn("ta", 12),
	), history.OK)
	add(workload.TxOp{Method: history.MethodQuery, Tenant: "ta", Steps: []history.Step{
		step("SELECT s.id, s.l1.(a, rank AS r, w), s.l2.(label) FROM cc AS s ORDER BY s.id"),
	}}, history.OK)
	add(workload.TxOp{Method: history.MethodQuery, Tenant: "ta", Steps: []history.Step{
		step("SELECT p.a, p.b, (SELECT ch.id, ch.w FROM cc AS ch WHERE ch.a = p.a AND ch.b = p.b AND ch.g = p.g ORDER BY id LIMIT 1) AS first_c FROM cp AS p"),
	}}, history.OK)
	add(workload.TxOp{Method: history.MethodQuery, Tenant: "ta", Steps: []history.Step{
		step("SELECT s.id, non_null(s.a) AS a_nn, s.l1.rank FROM cc AS s WHERE s.a IS NOT NULL AND non_null(s.a) >= 0"),
	}}, history.OK)
	// Unguarded non_null on NULL row fails with NOT_NULL_VIOLATION.
	add(batch("ta", step("UPDATE cc SET w = 'x' WHERE non_null(a) >= 0"), workload.MarkerStepIn("ta", 13)), history.Fail, reasons.NotNullViolation.Reason())

	// 5. SHARED table updates on Shard 0 + tenanted reads/writes + SH-1 rejections.
	add(workload.TxOp{Method: history.MethodQuery, Tenant: "ta", Steps: []history.Step{
		step("SELECT k, v, tag FROM sh_cfg WHERE k = 0"),
	}}, history.OK)
	add(batch("", step("UPDATE sh_cfg SET v = 25, tag = 'v2', w = 's0' WHERE k = 0"), workload.MarkerStep(14)), history.OK)
	add(workload.TxOp{Method: history.MethodQuery, Tenant: "ta", Steps: []history.Step{
		step("SELECT k, v, tag FROM sh_cfg WHERE k = 0"),
	}}, history.OK)
	add(batch("ta",
		step("SELECT k, v FROM sh_cfg WHERE k = 0"),
		step("INSERT INTO tn_sh_out (k, cfg_k, seen_v, w) SELECT 1, k, v, 'out1' FROM sh_cfg WHERE k = 0"),
		workload.MarkerStepIn("ta", 15),
	), history.OK)
	add(workload.TxOp{Method: history.MethodExecuteTx, Tenant: "ta", Probe: true, Steps: []history.Step{
		step("UPDATE sh_cfg SET v = 99 WHERE k = 0"),
	}}, history.Fail, reasons.InvalidRequest.Reason())
	add(workload.TxOp{Method: history.MethodQuery, Tenant: "ta", Probe: true, Steps: []history.Step{
		step("SELECT id, c FROM np WHERE id = 1"),
	}}, history.Fail, reasons.InvalidRequest.Reason())

	// 6. Cross-link ORDER BY s.l1.rank pagination (duplicate ranks + dual-NULLs, forward + backward).
	// Placed last because pageWalk emits multiple Query ops in the history.
	reqs = append(reqs, workload.TxOp{
		Method: history.MethodQuery,
		Tenant: "ta",
		Steps:  []history.Step{{SQL: "SELECT s.id, s.l1.rank, s.w FROM cc AS s ORDER BY s.l1.rank ASC NULLS LAST", PageSize: 2, PageDir: history.PageForward}},
		PageWalk: &workload.PageWalk{
			ChainID:  1,
			Backward: true,
			MaxPages: 10,
		},
	})

	ops, commits, shardOf, layers, byShard, commitsByShard := runMultiScript(t, reqs, want)
	for k, r := range wantReason {
		if r != "" && ops[k].Reason != r {
			t.Fatalf("operation %d failed with reason %q (err=%q), want %q", k, ops[k].Reason, ops[k].Error, r)
		}
	}
	c, err := check.TransactionsOnShards(ops, commits, shardOf)
	if err != nil {
		t.Fatalf("checkTransactionsMulti: %v", err)
	}
	if len(c.Violations()) > 0 {
		t.Fatalf("checkTransactionsMulti violations: %v", c.Violations())
	}
	if vs := check.CheckState(layers); len(vs) > 0 {
		t.Fatalf("CheckState violations: %v", vs)
	}
	if vs := check.CheckShardPlacement(byShard, commitsByShard); len(vs) > 0 {
		t.Fatalf("CheckShardPlacement violations: %v", vs)
	}
	serialVs, err := checkSerial(Context(t), filepath.Join(t.TempDir(), "serial"), c, layers)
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
	i := history.Int64Value
	step := func(sql string, params ...history.Value) history.Step { return history.Step{SQL: sql, Params: params} }
	reqs := []workload.TxOp{
		{Method: history.MethodExecuteTx, Key: workload.DDLMarkerKey(1), Steps: []history.Step{
			{SQL: workload.CreateTenantType},
			{SQL: workload.CreateMarkerTable},
			{SQL: "CREATE TABLE sh_cfg (k INT64, v INT64, PRIMARY KEY (k)) SHARED"},
		}},
		{Method: history.MethodExecuteTx, MinLatestCatalog: true, Steps: []history.Step{
			step("INSERT INTO sh_cfg (k, v) VALUES ($p1, $p2)", i(0), i(10)),
			workload.MarkerStep(2),
		}},
		{Method: history.MethodExecuteTx, MinLatestCatalog: true, Steps: []history.Step{
			step("UPDATE sh_cfg SET v = $p1 WHERE k = $p2", i(20), i(0)),
			workload.MarkerStep(3),
		}},
		{Method: history.MethodQuery, Tenant: "ta", MinLatestCatalog: true, Steps: []history.Step{
			step("SELECT k, v FROM sh_cfg WHERE k = $p1", i(0)),
		}},
	}
	ops, commits, shardOf, _, _, _ := runMultiScript(t, reqs, []history.Outcome{history.OK, history.OK, history.OK, history.OK})
	// Corrupt the final Query response to return stale v = 10 instead of v = 20.
	badOps := slices.Clone(ops)
	qOp := badOps[len(badOps)-1]
	qOp.Response = &history.Response{Results: []history.StepResult{{
		Columns: qOp.Response.Results[0].Columns,
		Rows:    [][]history.Value{{i(0), i(10)}},
	}}}
	badOps[len(badOps)-1] = qOp
	c, err := check.TransactionsOnShards(badOps, commits, shardOf)
	if err != nil {
		t.Fatalf("checkTransactionsMulti: %v", err)
	}
	if !slices.ContainsFunc(c.Violations(), func(v history.Violation) bool { return v.Invariant == "TX-4" }) {
		t.Fatalf("expected TX-4 violation for stale SHARED read, got %v", c.Violations())
	}
}

// TestCheckSharedIsolationDetectsAcceptedTenantWriteAndNonSharedRead verifies
// that checkSharedIsolation reports SH-1 if a tenanted write to a SHARED table
// or a tenanted read of a non-SHARED non-tenant table succeeds.
func TestCheckSharedIsolationDetectsAcceptedTenantWriteAndNonSharedRead(t *testing.T) {
	reqs := []workload.TxOp{
		{Method: history.MethodExecuteTx, Key: workload.DDLMarkerKey(1), Steps: []history.Step{
			{SQL: workload.CreateMarkerTable},
			{SQL: "CREATE TABLE sh_cfg (k INT64, v INT64, PRIMARY KEY (k)) SHARED"},
			{SQL: "CREATE TABLE priv_t (k INT64, v INT64, PRIMARY KEY (k))"},
		}},
		{Method: history.MethodExecuteTx, Tenant: "ta", Probe: true, MinLatestCatalog: true, Steps: []history.Step{
			{SQL: "UPDATE sh_cfg SET v = 1 WHERE k = 0"},
		}},
		{Method: history.MethodQuery, Tenant: "ta", Probe: true, MinLatestCatalog: true, Steps: []history.Step{
			{SQL: "SELECT k, v FROM priv_t"},
		}},
	}
	ops, commits, shardOf, _, _, _ := runMultiScript(t, reqs, []history.Outcome{history.OK, history.Fail, history.Fail})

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
			mut[tc.idx].Outcome = history.OK
			mut[tc.idx].Reason = ""
			mut[tc.idx].Response = &history.Response{Results: []history.StepResult{{}}}
			c, err := check.TransactionsOnShards(mut, commits, shardOf)
			if err != nil {
				t.Fatalf("checkTransactionsMulti: %v", err)
			}
			if !slices.ContainsFunc(c.Violations(), func(v history.Violation) bool {
				return v.Invariant == "SH-1" && strings.Contains(v.Message, tc.want)
			}) {
				t.Fatalf("expected SH-1 violation containing %q, got %v", tc.want, c.Violations())
			}
		})
	}
}

// TestCheckStateDetectsNominalTypeAndSharedSchemaViolations verifies that
// CheckState reports TX-5 for missing nominal type descriptors, mismatched
// nominal base types, missing/stale/dangling nominal Users, SHARED+TENANT KEY,
// and dangling composite LINKs.
func TestCheckStateDetectsNominalTypeAndSharedSchemaViolations(t *testing.T) {
	reqs := []workload.TxOp{
		{Method: history.MethodExecuteTx, Key: workload.DDLMarkerKey(1), Steps: []history.Step{
			{SQL: workload.CreateTenantType},
			{SQL: workload.CreateMarkerTable},
			{SQL: workload.CreateTenantMarkerTable},
			{SQL: "CREATE TYPE nom_x AS INT64"},
			{SQL: "CREATE TABLE nom_tbl (id nom_x, PRIMARY KEY (id))"},
			{SQL: "CREATE TABLE cp (g h_tenant, a INT64, b INT64, PRIMARY KEY (a, b)) TENANT KEY (g)"},
			{SQL: "CREATE TABLE cc (g h_tenant, id INT64, a Nullable(INT64), b Nullable(INT64), PRIMARY KEY (id), LINK l1 (a, b) TO cp ENFORCED, INDEX (a), INDEX (b)) TENANT KEY (g)"},
		}},
		{Method: history.MethodExecuteTx, Tenant: "ta", MinLatestCatalog: true, Steps: []history.Step{
			{SQL: "INSERT INTO cp (a, b) VALUES (1, 2)"},
			{SQL: "INSERT INTO cc (id, a, b) VALUES (10, 1, 2)"},
			workload.MarkerStepIn("ta", 2),
		}},
	}
	_, _, _, layers, _, _ := runMultiScript(t, reqs, []history.Outcome{history.OK, history.OK})

	cloneModel := func(m history.Model) history.Model {
		out := history.Model{Tables: make(map[string]string, len(m.Tables))}
		for k, v := range m.Tables {
			out.Tables[k] = v
		}
		return out
	}

	// Find descriptor keys for nom_x, the only nominal type that is not a
	// tenant type, and cp.
	var nomTypeKey, cpTableKey string
	var nomTypeID, cpTableID catalog.ObjectID
	var origNT *catalog.NominalType
	var cpColID catalog.ColumnID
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
			if !d.IsTenant {
				nomTypeKey, nomTypeID, origNT = k, id, d
			}
		case *catalog.Table:
			if len(d.PrimaryKey.Columns) == 2 && d.HasTenant() {
				cpTableKey, cpTableID, cpColID = k, id, d.Columns[0].ID
			}
		}
	}
	if nomTypeKey == "" || cpTableKey == "" || origNT == nil {
		t.Fatalf("failed to find descriptors (nomTypeKey=%q cpTableKey=%q)", nomTypeKey, cpTableKey)
	}

	t.Run("missing_nominal_descriptor", func(t *testing.T) {
		m := cloneModel(layers)
		delete(m.Tables, nomTypeKey)
		vs := check.CheckState(m)
		if !slices.ContainsFunc(vs, func(v history.Violation) bool {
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
		vs := check.CheckState(m)
		if !slices.ContainsFunc(vs, func(v history.Violation) bool {
			return v.Invariant == "TX-5" && strings.Contains(v.Message, "has base type")
		}) {
			t.Fatalf("expected TX-5 mismatched nominal base type violation, got %v", vs)
		}
	})

	t.Run("missing_nominal_type_user", func(t *testing.T) {
		m := cloneModel(layers)
		badNT := &catalog.NominalType{ID: nomTypeID, Base: types.Of(types.Int64)}
		enc, err := catalog.EncodeDescriptor(badNT)
		if err != nil {
			t.Fatal(err)
		}
		m.Tables[nomTypeKey] = string(enc)
		vs := check.CheckState(m)
		if !slices.ContainsFunc(vs, func(v history.Violation) bool {
			return v.Invariant == "TX-5" && strings.Contains(v.Message, "does not list it in Users")
		}) {
			t.Fatalf("expected TX-5 missing nominal user violation, got %v", vs)
		}
	})

	t.Run("stale_nominal_type_user", func(t *testing.T) {
		m := cloneModel(layers)
		users := slices.Clone(origNT.Users)
		users = append(users, catalog.TypeUser{UserKind: catalog.KindTable, Table: cpTableID, Column: cpColID, TableName: "public.cp"})
		badNT := &catalog.NominalType{ID: nomTypeID, Base: types.Of(types.Int64), Users: users}
		enc, err := catalog.EncodeDescriptor(badNT)
		if err != nil {
			t.Fatal(err)
		}
		m.Tables[nomTypeKey] = string(enc)
		vs := check.CheckState(m)
		if !slices.ContainsFunc(vs, func(v history.Violation) bool {
			return v.Invariant == "TX-5" && strings.Contains(v.Message, "lists stale user column")
		}) {
			t.Fatalf("expected TX-5 stale nominal user violation, got %v", vs)
		}
	})

	t.Run("dangling_nominal_type_user", func(t *testing.T) {
		m := cloneModel(layers)
		badNT := &catalog.NominalType{
			ID:    nomTypeID,
			Base:  types.Of(types.Int64),
			Users: []catalog.TypeUser{{UserKind: catalog.KindTable, Table: 99999, Column: 1, TableName: "public.missing"}},
		}
		enc, err := catalog.EncodeDescriptor(badNT)
		if err != nil {
			t.Fatal(err)
		}
		m.Tables[nomTypeKey] = string(enc)
		vs := check.CheckState(m)
		if !slices.ContainsFunc(vs, func(v history.Violation) bool {
			return v.Invariant == "TX-5" && strings.Contains(v.Message, "lists user table 99999")
		}) {
			t.Fatalf("expected TX-5 dangling nominal user violation, got %v", vs)
		}
	})

	t.Run("shared_with_tenant_key", func(t *testing.T) {
		m := cloneModel(layers)
		var msg internalv1.Descriptor
		if err := proto.Unmarshal([]byte(m.Tables[cpTableKey]), &msg); err != nil {
			t.Fatal(err)
		}
		msg.GetTable().IsShared = true
		enc, err := proto.Marshal(&msg)
		if err != nil {
			t.Fatal(err)
		}
		m.Tables[cpTableKey] = string(enc)
		vs := check.CheckState(m)
		if !slices.ContainsFunc(vs, func(v history.Violation) bool {
			return v.Invariant == "TX-5" && strings.Contains(v.Message, "declares both TENANT KEY and SHARED")
		}) {
			t.Fatalf("expected TX-5 SHARED+TENANT KEY violation, got %v", vs)
		}
	})

	t.Run("dangling_composite_link", func(t *testing.T) {
		m := cloneModel(layers)
		deleted := 0
		for k := range m.Tables {
			if !bytes.HasPrefix([]byte(k), keys.TableRow.Tag()) {
				continue
			}
			tid, _, _, err := tablekey.DecodeTableRowPrefix([]byte(k), 0)
			if err == nil && catalog.ObjectID(tid) == cpTableID {
				delete(m.Tables, k)
				deleted++
			}
		}
		if deleted == 0 {
			t.Fatalf("expected to delete at least one row of cp (table %d)", cpTableID)
		}
		vs := check.CheckState(m)
		if !slices.ContainsFunc(vs, func(v history.Violation) bool {
			return v.Invariant == "TX-5" && strings.Contains(v.Message, "names the row")
		}) {
			t.Fatalf("expected TX-5 dangling composite LINK violation, got %v", vs)
		}
	})
}

// TestMatchTenantSharedInRejectsSkewedEpochAndCausalCycle verifies that
// matchTenantSharedIn rejects cross-shard reads that pair snapshots from
// different catalog epochs or that violate cross-shard causal ordering
// (G1 -> T1 -> Q -> G1).
func TestMatchTenantSharedInRejectsSkewedEpochAndCausalCycle(t *testing.T) {
	i := history.Int64Value
	step := func(sql string, params ...history.Value) history.Step { return history.Step{SQL: sql, Params: params} }

	t.Run("skewed_catalog_epoch", func(t *testing.T) {
		reqs := []workload.TxOp{
			{Method: history.MethodExecuteTx, Key: workload.DDLMarkerKey(1), Steps: []history.Step{
				{SQL: workload.CreateTenantType},
				{SQL: workload.CreateMarkerTable},
				{SQL: workload.CreateTenantMarkerTable},
				{SQL: "CREATE TABLE sh_cfg (k INT64, v INT64, PRIMARY KEY (k)) SHARED"},
				{SQL: "CREATE TABLE tn_sh_out (g h_tenant, k INT64, seen_v INT64, PRIMARY KEY (k)) TENANT KEY (g)"},
			}},
			{Method: history.MethodExecuteTx, MinLatestCatalog: true, Steps: []history.Step{
				step("INSERT INTO sh_cfg (k, v) VALUES ($p1, $p2)", i(0), i(10)),
				workload.MarkerStep(2),
			}},
			{Method: history.MethodExecuteTx, Tenant: "ta", MinLatestCatalog: true, Steps: []history.Step{
				step("INSERT INTO tn_sh_out (k, seen_v) VALUES ($p1, $p2)", i(1), i(10)),
				workload.MarkerStepIn("ta", 3),
			}},
			{Method: history.MethodExecuteTx, Key: workload.DDLMarkerKey(4), Steps: []history.Step{
				{SQL: "CREATE TABLE ep2_marker (id INT64, PRIMARY KEY (id))"},
			}},
			{Method: history.MethodExecuteTx, MinLatestCatalog: true, Steps: []history.Step{
				step("UPDATE sh_cfg SET v = $p1 WHERE k = $p2", i(20), i(0)),
				workload.MarkerStep(5),
			}},
			{Method: history.MethodExecuteTx, Tenant: "ta", MinLatestCatalog: true, Steps: []history.Step{
				step("SELECT k, v FROM sh_cfg WHERE k = $p1", i(0)),
				step("SELECT k, seen_v FROM tn_sh_out WHERE k = $p1", i(1)),
			}},
		}
		ops, commits, shardOf, _, _, _ := runMultiScript(t, reqs, []history.Outcome{history.OK, history.OK, history.OK, history.OK, history.OK, history.OK})
		// Sanity: unmodified history passes.
		c0, err := check.TransactionsOnShards(ops, commits, shardOf)
		if err != nil {
			t.Fatal(err)
		}
		if len(c0.Violations()) > 0 {
			t.Fatalf("clean history violations: %v", c0.Violations())
		}
		// Stretch T1 (op 2, epoch 1) so its end overlaps G2 (op 4, epoch 2),
		// neutralizing timestamp causality between T1 and G2, and widen Q (op 5)
		// to overlap T1, M2, and G2 while returning epoch-2 sh_cfg (v=20)
		// paired with epoch-1 pre-T1 tn_sh_out (empty). Only the same-epoch
		// constraint rejects this skewed-epoch pair.
		badOps := slices.Clone(ops)
		badOps[2].Ended = badOps[4].Ended
		q := badOps[5]
		q.Invoked = badOps[1].Ended
		q.Response = &history.Response{Results: []history.StepResult{
			q.Response.Results[0],
			{Columns: q.Response.Results[1].Columns, Rows: nil},
		}}
		badOps[5] = q
		c, err := check.TransactionsOnShards(badOps, commits, shardOf)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(c.Violations(), func(v history.Violation) bool { return v.Invariant == "TX-4" }) {
			t.Fatalf("expected TX-4 violation for skewed-epoch cross-shard read, got %v", c.Violations())
		}
	})

	t.Run("causal_cycle", func(t *testing.T) {
		reqs := []workload.TxOp{
			{Method: history.MethodExecuteTx, Key: workload.DDLMarkerKey(1), Steps: []history.Step{
				{SQL: workload.CreateTenantType},
				{SQL: workload.CreateMarkerTable},
				{SQL: workload.CreateTenantMarkerTable},
				{SQL: "CREATE TABLE sh_cfg (k INT64, v INT64, PRIMARY KEY (k)) SHARED"},
				{SQL: "CREATE TABLE tn_sh_out (g h_tenant, k INT64, seen_v INT64, PRIMARY KEY (k)) TENANT KEY (g)"},
			}},
			{Method: history.MethodExecuteTx, MinLatestCatalog: true, Steps: []history.Step{
				step("INSERT INTO sh_cfg (k, v) VALUES ($p1, $p2)", i(0), i(10)),
				workload.MarkerStep(2),
			}},
			{Method: history.MethodExecuteTx, MinLatestCatalog: true, Steps: []history.Step{
				step("UPDATE sh_cfg SET v = $p1 WHERE k = $p2", i(20), i(0)),
				workload.MarkerStep(3),
			}},
			{Method: history.MethodExecuteTx, Tenant: "ta", MinLatestCatalog: true, Steps: []history.Step{
				step("INSERT INTO tn_sh_out (k, seen_v) VALUES ($p1, $p2)", i(1), i(20)),
				workload.MarkerStepIn("ta", 4),
			}},
			{Method: history.MethodExecuteTx, Tenant: "ta", MinLatestCatalog: true, Steps: []history.Step{
				step("SELECT k, v FROM sh_cfg WHERE k = $p1", i(0)),
				step("SELECT k, seen_v FROM tn_sh_out WHERE k = $p1", i(1)),
			}},
		}
		ops, commits, shardOf, _, _, _ := runMultiScript(t, reqs, []history.Outcome{history.OK, history.OK, history.OK, history.OK, history.OK})
		// T1 (op 3) started strictly after G1 (op 2) ended: G1 -> T1.
		// Widen Q (op 4) to overlap G1 and T1, and mutate Q to observe T1 (k=1)
		// alongside pre-G1 sh_cfg (v=10), forming cycle G1 -> T1 -> Q -> G1.
		badOps := slices.Clone(ops)
		q := badOps[4]
		q.Invoked = badOps[1].Ended
		q.Response = &history.Response{Results: []history.StepResult{
			{Columns: q.Response.Results[0].Columns, Rows: [][]history.Value{{i(0), i(10)}}},
			q.Response.Results[1],
		}}
		badOps[4] = q
		c, err := check.TransactionsOnShards(badOps, commits, shardOf)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(c.Violations(), func(v history.Violation) bool { return v.Invariant == "TX-4" }) {
			t.Fatalf("expected TX-4 violation for cross-shard causal cycle G1->T1->Q->G1, got %v", c.Violations())
		}
	})
}

// TestExprCheckDetectsSpuriousNotNullFailure verifies that checkErrors catches
// a guarded non_null query that erroneously fails with NOT_NULL_VIOLATION.
func TestExprCheckDetectsSpuriousNotNullFailure(t *testing.T) {
	reqs := []workload.TxOp{
		{Method: history.MethodExecuteTx, Key: workload.DDLMarkerKey(1), Steps: []history.Step{
			{SQL: workload.CreateTenantType},
			{SQL: workload.CreateMarkerTable},
			{SQL: workload.CreateTenantMarkerTable},
			{SQL: "CREATE TABLE cc (g h_tenant, id INT64, a Nullable(INT64), PRIMARY KEY (id)) TENANT KEY (g)"},
		}},
		{Method: history.MethodExecuteTx, Tenant: "ta", MinLatestCatalog: true, Steps: []history.Step{
			{SQL: "INSERT INTO cc (id, a) VALUES (1, 0), (2, NULL)"},
			workload.MarkerStepIn("ta", 2),
		}},
		{Method: history.MethodQuery, Tenant: "ta", MinLatestCatalog: true, Steps: []history.Step{
			{SQL: "SELECT id, non_null(a) FROM cc WHERE a IS NOT NULL AND non_null(a) >= 0"},
		}},
	}
	ops, commits, shardOf, _, _, _ := runMultiScript(t, reqs, []history.Outcome{history.OK, history.OK, history.OK})
	badOps := slices.Clone(ops)
	badOps[2].Outcome = history.Fail
	badOps[2].Reason = reasons.NotNullViolation.Reason()
	badOps[2].Response = nil
	c, err := check.TransactionsOnShards(badOps, commits, shardOf)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(c.Violations(), func(v history.Violation) bool { return v.Invariant == "TX-4" }) {
		t.Fatalf("expected TX-4 violation for spurious NOT_NULL_VIOLATION on guarded non_null, got %v", c.Violations())
	}
}

// TestMatchTenantSharedInAllowsIntermediateUnrelatedShard0Commit verifies that
// matchTenantSharedIn accepts a valid linearizable cross-shard read when an
// unrelated Shard 0 commit (on table np) advances shardCausalFloor[T1] past
// the last sh_cfg write G1, before a subsequent sh_cfg update G3.
func TestMatchTenantSharedInAllowsIntermediateUnrelatedShard0Commit(t *testing.T) {
	i := history.Int64Value
	step := func(sql string, params ...history.Value) history.Step { return history.Step{SQL: sql, Params: params} }
	reqs := []workload.TxOp{
		{Method: history.MethodExecuteTx, Key: workload.DDLMarkerKey(1), Steps: []history.Step{
			{SQL: workload.CreateTenantType},
			{SQL: workload.CreateMarkerTable},
			{SQL: workload.CreateTenantMarkerTable},
			{SQL: "CREATE TABLE sh_cfg (k INT64, v INT64, PRIMARY KEY (k)) SHARED"},
			{SQL: "CREATE TABLE np (id INT64, c INT64, PRIMARY KEY (id))"},
			{SQL: "CREATE TABLE tn_sh_out (g h_tenant, k INT64, seen_v INT64, PRIMARY KEY (k)) TENANT KEY (g)"},
		}},
		{Method: history.MethodExecuteTx, MinLatestCatalog: true, Steps: []history.Step{
			step("INSERT INTO sh_cfg (k, v) VALUES ($p1, $p2)", i(0), i(10)),
			workload.MarkerStep(2),
		}},
		{Method: history.MethodExecuteTx, MinLatestCatalog: true, Steps: []history.Step{
			step("INSERT INTO np (id, c) VALUES ($p1, $p2)", i(1), i(99)),
			workload.MarkerStep(3),
		}},
		{Method: history.MethodExecuteTx, MinLatestCatalog: true, Steps: []history.Step{
			step("UPDATE sh_cfg SET v = $p1 WHERE k = $p2", i(20), i(0)),
			workload.MarkerStep(4),
		}},
		{Method: history.MethodExecuteTx, Tenant: "ta", MinLatestCatalog: true, Steps: []history.Step{
			step("INSERT INTO tn_sh_out (k, seen_v) VALUES ($p1, $p2)", i(1), i(10)),
			workload.MarkerStepIn("ta", 5),
		}},
		{Method: history.MethodExecuteTx, Tenant: "ta", MinLatestCatalog: true, Steps: []history.Step{
			step("SELECT k, v FROM sh_cfg WHERE k = $p1", i(0)),
			step("SELECT k, seen_v FROM tn_sh_out WHERE k = $p1", i(1)),
		}},
	}
	ops, commits, shardOf, _, _, _ := runMultiScript(t, reqs, []history.Outcome{history.OK, history.OK, history.OK, history.OK, history.OK, history.OK})

	// Construct the valid concurrent schedule:
	// G1 (sh_cfg=10) -> G2 (np=99) -> T1 (started after G2 ended, before G3 ended,
	// so shardCausalFloor[T1] = G2) and Q reading sh_cfg=(0,10) at G2 alongside
	// tn_sh_out=(1,10) at T1, overlapping G3 (sh_cfg=20).
	validOps := slices.Clone(ops)
	validOps[4].Invoked = validOps[2].Ended
	q := validOps[5]
	q.Invoked = validOps[1].Ended
	q.Response = &history.Response{Results: []history.StepResult{
		{Columns: q.Response.Results[0].Columns, Rows: [][]history.Value{{i(0), i(10)}}},
		q.Response.Results[1],
	}}
	validOps[5] = q

	c, err := check.TransactionsOnShards(validOps, commits, shardOf)
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Violations()) > 0 {
		t.Fatalf("valid cross-shard read at intermediate unrelated Shard 0 commit falsely rejected: %v", c.Violations())
	}
	g2LSN := c.Committed(2)[0]
	t1LSN := c.Committed(4)[0]
	if got := c.ShardCausalFloor(t1LSN); got != g2LSN {
		t.Fatalf("shardCausalFloor[T1=%d] = %d, want G2=%d", t1LSN, got, g2LSN)
	}
	if shard0, tenant, ok := c.MatchedSharedSnap(5); !ok || shard0 != g2LSN || tenant != t1LSN {
		t.Fatalf("matchedSharedSnap[Q] = (shard0 %d, tenant %d, %t), want shard0=%d tenant=%d", shard0, tenant, ok, g2LSN, t1LSN)
	}
}

// TestNoOpMetaDDLNotTreatedAsEpochBoundary verifies that a no-op conditional
// Meta DDL commit (CREATE TABLE IF NOT EXISTS) is not recorded in c.MetaLSNs()
// as a catalog epoch boundary.
func TestNoOpMetaDDLNotTreatedAsEpochBoundary(t *testing.T) {
	i := history.Int64Value
	step := func(sql string, params ...history.Value) history.Step { return history.Step{SQL: sql, Params: params} }
	reqs := []workload.TxOp{
		{Method: history.MethodExecuteTx, Key: workload.DDLMarkerKey(1), Steps: []history.Step{
			{SQL: workload.CreateTenantType},
			{SQL: workload.CreateMarkerTable},
			{SQL: workload.CreateTenantMarkerTable},
			{SQL: "CREATE TABLE sh_cfg (k INT64, v INT64, PRIMARY KEY (k)) SHARED"},
			{SQL: "CREATE TABLE tn_sh_out (g h_tenant, k INT64, seen_v INT64, PRIMARY KEY (k)) TENANT KEY (g)"},
		}},
		{Method: history.MethodExecuteTx, MinLatestCatalog: true, Steps: []history.Step{
			step("INSERT INTO sh_cfg (k, v) VALUES ($p1, $p2)", i(0), i(10)),
			workload.MarkerStep(2),
		}},
		{Method: history.MethodExecuteTx, Key: workload.DDLMarkerKey(3), Steps: []history.Step{
			{SQL: "CREATE TABLE IF NOT EXISTS sh_cfg (k INT64, v INT64, PRIMARY KEY (k)) SHARED"},
		}},
		{Method: history.MethodExecuteTx, Tenant: "ta", MinLatestCatalog: true, Steps: []history.Step{
			step("INSERT INTO tn_sh_out (k, seen_v) VALUES ($p1, $p2)", i(1), i(10)),
			workload.MarkerStepIn("ta", 4),
		}},
		{Method: history.MethodExecuteTx, Tenant: "ta", MinLatestCatalog: true, Steps: []history.Step{
			step("SELECT k, v FROM sh_cfg WHERE k = $p1", i(0)),
			step("SELECT k, seen_v FROM tn_sh_out WHERE k = $p1", i(1)),
		}},
	}
	ops, commits, shardOf, _, _, _ := runMultiScript(t, reqs, []history.Outcome{history.OK, history.OK, history.OK, history.OK, history.OK})
	c, err := check.TransactionsOnShards(ops, commits, shardOf)
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Violations()) > 0 {
		t.Fatalf("unexpected violations: %v", c.Violations())
	}
	if len(c.MetaLSNs()) != 1 {
		t.Fatalf("len(c.MetaLSNs()) = %d (%v), want 1 (no-op CREATE TABLE IF NOT EXISTS must not start a new epoch)", len(c.MetaLSNs()), c.MetaLSNs())
	}
}

// TestSharedFloorLeavesOutAnUpdateOfARowThatTheCommitDoesNotRead checks the
// lower bound of the Shard 0 state that a commit of a Data Shard gives the
// later commits of its shard. G2 updates the row 1 of sh_cfg while T_a and
// T_b of one tenant run. T_a commits after G2 in the commit order, and T_b
// after T_a, but T_b read the row 1 from before G2. When T_a reads only the
// row 0, which G2 does not change, the order G1, T_a, T_b, G2 gives every
// result, and the check finds no violation. When T_a reads the row 1 from
// after G2, and ends before T_b starts, no order gives the results, and the
// check reports TX-3.
func TestSharedFloorLeavesOutAnUpdateOfARowThatTheCommitDoesNotRead(t *testing.T) {
	i := history.Int64Value
	step := func(sql string, params ...history.Value) history.Step { return history.Step{SQL: sql, Params: params} }
	for _, tc := range []struct {
		name      string
		readByA   int64
		violation bool
	}{
		{"T_a reads a row that G2 does not change", 0, false},
		{"T_a reads the row that G2 changes", 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reqs := []workload.TxOp{
				{Method: history.MethodExecuteTx, Key: workload.DDLMarkerKey(1), Steps: []history.Step{
					{SQL: workload.CreateTenantType},
					{SQL: workload.CreateMarkerTable},
					{SQL: workload.CreateTenantMarkerTable},
					{SQL: "CREATE TABLE sh_cfg (k INT64, v INT64, PRIMARY KEY (k)) SHARED"},
					{SQL: "CREATE TABLE tn_sh_out (g h_tenant, k INT64, seen_v INT64, PRIMARY KEY (k)) TENANT KEY (g)"},
				}},
				{Method: history.MethodExecuteTx, MinLatestCatalog: true, Steps: []history.Step{
					step("INSERT INTO sh_cfg (k, v) VALUES ($p1, $p2), ($p3, $p4)", i(0), i(10), i(1), i(20)),
					workload.MarkerStep(2),
				}},
				{Method: history.MethodExecuteTx, MinLatestCatalog: true, Steps: []history.Step{
					step("UPDATE sh_cfg SET v = $p1 WHERE k = $p2", i(21), i(1)),
					workload.MarkerStep(3),
				}},
				{Method: history.MethodExecuteTx, Tenant: "ta", MinLatestCatalog: true, Steps: []history.Step{
					step("SELECT k, v FROM sh_cfg WHERE k = $p1", i(tc.readByA)),
					step("INSERT INTO tn_sh_out (k, seen_v) VALUES ($p1, $p2)", i(1), i(0)),
					workload.MarkerStepIn("ta", 4),
				}},
				{Method: history.MethodExecuteTx, Tenant: "ta", MinLatestCatalog: true, Steps: []history.Step{
					step("SELECT k, v FROM sh_cfg WHERE k = $p1", i(1)),
					step("INSERT INTO tn_sh_out (k, seen_v) VALUES ($p1, $p2)", i(2), i(20)),
					workload.MarkerStepIn("ta", 5),
				}},
			}
			ops, commits, shardOf, _, _, _ := runMultiScript(t, reqs, []history.Outcome{history.OK, history.OK, history.OK, history.OK, history.OK})
			g1, g2, ta, tb := 1, 2, 3, 4

			// T_a and T_b start after G1 ended and before G2 ended, T_a ends
			// before T_b starts, and T_b read the row 1 of G1.
			hist := slices.Clone(ops)
			hist[g2].Ended = hist[tb].Ended
			hist[ta].Invoked = hist[g1].Ended + 1
			b := hist[tb]
			b.Response = &history.Response{Results: []history.StepResult{
				{Columns: b.Response.Results[0].Columns, MatchedCount: 1, Rows: [][]history.Value{{i(1), i(20)}}},
				b.Response.Results[1], b.Response.Results[2],
			}}
			hist[tb] = b

			c, err := check.TransactionsOnShards(hist, commits, shardOf)
			if err != nil {
				t.Fatal(err)
			}
			lsnG2, lsnTa, lsnTb := c.Committed(g2)[0], c.Committed(ta)[0], c.Committed(tb)[0]
			if shardOf[lsnTa] != shardOf[lsnTb] || lsnG2 >= lsnTa || lsnTa >= lsnTb {
				t.Fatalf("the commits are G2 %d, T_a %d on %s, T_b %d on %s; want G2, T_a, T_b in this order, T_a and T_b on one shard", lsnG2, lsnTa, shardOf[lsnTa], lsnTb, shardOf[lsnTb])
			}
			got := slices.ContainsFunc(c.Violations(), func(v history.Violation) bool { return v.Invariant == "TX-3" })
			if got != tc.violation || !tc.violation && len(c.Violations()) > 0 {
				t.Fatalf("TX-3 reported: %t, want %t; violations: %v", got, tc.violation, c.Violations())
			}
		})
	}
}

// TestSharedFloorFollowsTheSendThatMadeTheCommit checks the lower bound of
// the Shard 0 state of a commit of an idempotency key with two sends. Send
// A starts before G2 ends, and its outcome is unknown. Send B starts after
// G2 ended, and runs the batch D, which reads the row 0 of sh_cfg, which G2
// does not change, or reads no SHARED table. D2 reads the row that D wrote,
// and the row 1 of sh_cfg from before G2. When B succeeded without a
// replay, B made the commit, so D comes after G2 and D2 after D, and no
// order gives the results: the check reports TX-3. When the outcome of B is
// unknown too, A can have made the commit before G2, and the order G1, D,
// D2, G2 gives every result.
func TestSharedFloorFollowsTheSendThatMadeTheCommit(t *testing.T) {
	i := history.Int64Value
	step := func(sql string, params ...history.Value) history.Step { return history.Step{SQL: sql, Params: params} }
	for _, dc := range []struct {
		name  string
		reads []history.Step
	}{
		{"D reads a row of sh_cfg", []history.Step{step("SELECT k, v FROM sh_cfg WHERE k = $p1", i(0))}},
		{"D reads no SHARED table", nil},
	} {
		t.Run(dc.name, func(t *testing.T) {
			reqs := []workload.TxOp{
				{Method: history.MethodExecuteTx, Key: workload.DDLMarkerKey(1), Steps: []history.Step{
					{SQL: workload.CreateTenantType},
					{SQL: workload.CreateMarkerTable},
					{SQL: workload.CreateTenantMarkerTable},
					{SQL: "CREATE TABLE sh_cfg (k INT64, v INT64, PRIMARY KEY (k)) SHARED"},
					{SQL: "CREATE TABLE tn_sh_out (g h_tenant, k INT64, seen_v INT64, PRIMARY KEY (k)) TENANT KEY (g)"},
				}},
				{Method: history.MethodExecuteTx, MinLatestCatalog: true, Steps: []history.Step{
					step("INSERT INTO sh_cfg (k, v) VALUES ($p1, $p2), ($p3, $p4)", i(0), i(10), i(1), i(20)),
					workload.MarkerStep(2),
				}},
				{Method: history.MethodExecuteTx, MinLatestCatalog: true, Steps: []history.Step{
					step("UPDATE sh_cfg SET v = $p1 WHERE k = $p2", i(21), i(1)),
					workload.MarkerStep(3),
				}},
				{Method: history.MethodExecuteTx, Tenant: "ta", Key: "key-d", MinLatestCatalog: true, Steps: append(slices.Clone(dc.reads),
					step("INSERT INTO tn_sh_out (k, seen_v) VALUES ($p1, $p2)", i(1), i(10)),
					workload.MarkerStepIn("ta", 4),
				)},
				{Method: history.MethodExecuteTx, Tenant: "ta", MinLatestCatalog: true, Steps: []history.Step{
					step("SELECT k, seen_v FROM tn_sh_out WHERE k = $p1", i(1)),
					step("SELECT k, v FROM sh_cfg WHERE k = $p1", i(1)),
					step("INSERT INTO tn_sh_out (k, seen_v) VALUES ($p1, $p2)", i(2), i(20)),
					workload.MarkerStepIn("ta", 5),
				}},
			}
			ops, commits, shardOf, _, _, _ := runMultiScript(t, reqs, []history.Outcome{history.OK, history.OK, history.OK, history.OK, history.OK})
			for _, tc := range []struct {
				name      string
				bKnown    bool
				violation bool
			}{
				{"B succeeded without a replay", true, true},
				{"the outcomes of both sends are unknown", false, false},
			} {
				t.Run(tc.name, func(t *testing.T) {
					const g1, g2, a, b, d2 = 1, 2, 3, 4, 5
					// The history: ..., G1, A, G2, B, D2, with A and D2 starting
					// after G1 ended and before G2 ended, and B after G2 ended.
					sendA := ops[b-1]
					sendA.ID = len(ops)
					sendA.Outcome, sendA.Response, sendA.Cut, sendA.Error = history.Unknown, nil, true, "the client cut its connection"
					sendA.Invoked, sendA.Ended = ops[g1].Ended, -1
					hist := slices.Insert(slices.Clone(ops), a, sendA)
					if !tc.bKnown {
						hist[b].Outcome, hist[b].Response, hist[b].Cut, hist[b].Error = history.Unknown, nil, true, "the client cut its connection"
					}
					if hist[b].Invoked <= hist[g2].Ended {
						t.Fatalf("B starts at %d, before G2 ends at %d", hist[b].Invoked, hist[g2].Ended)
					}
					hist[d2].Invoked = hist[g1].Ended
					r := hist[d2].Response.Results
					hist[d2].Response = &history.Response{Results: []history.StepResult{r[0], {Columns: r[1].Columns, MatchedCount: 1, Rows: [][]history.Value{{i(1), i(20)}}}, r[2], r[3]}}

					c, err := check.TransactionsOnShards(hist, commits, shardOf)
					if err != nil {
						t.Fatal(err)
					}
					got := slices.ContainsFunc(c.Violations(), func(v history.Violation) bool { return v.Invariant == "TX-3" })
					if got != tc.violation || !tc.violation && len(c.Violations()) > 0 {
						t.Fatalf("TX-3 reported: %t, want %t; violations: %v", got, tc.violation, c.Violations())
					}
				})
			}
		})
	}
}

// TestSharedFloorOfAKeyThatCommitsTwice checks the lower bound of the Shard
// 0 state of the commits of an idempotency key that commits twice, with a
// PURGE TENANT between the commits. Send A starts before G2 ends, its
// outcome is unknown, and it makes the commit D1, which reads the row 0 of
// sh_cfg, which G2 does not change, or reads no SHARED table. D2 reads the
// row that D1 wrote, and the row 1 of sh_cfg from before G2. The PURGE
// TENANT P removes the record of the key, and send B starts after P ended,
// succeeds without a replay, and makes the second commit D3. The order G1,
// D1, D2, G2 gives every result, so the check reports nothing: B, which
// started after G2 ended, did not make D1.
func TestSharedFloorOfAKeyThatCommitsTwice(t *testing.T) {
	i := history.Int64Value
	step := func(sql string, params ...history.Value) history.Step { return history.Step{SQL: sql, Params: params} }
	for _, dc := range []struct {
		name  string
		reads []history.Step
	}{
		{"D reads a row of sh_cfg", []history.Step{step("SELECT k, v FROM sh_cfg WHERE k = $p1", i(0))}},
		{"D reads no SHARED table", nil},
	} {
		t.Run(dc.name, func(t *testing.T) {
			d := workload.TxOp{Method: history.MethodExecuteTx, Tenant: "ta", Key: "key-d", MinLatestCatalog: true, Steps: append(slices.Clone(dc.reads),
				step("INSERT INTO tn_sh_out (k, seen_v) VALUES ($p1, $p2)", i(1), i(10)),
				workload.MarkerStepIn("ta", 4),
			)}
			reqs := []workload.TxOp{
				{Method: history.MethodExecuteTx, Key: workload.DDLMarkerKey(1), Steps: []history.Step{
					{SQL: workload.CreateTenantType},
					{SQL: workload.CreateMarkerTable},
					{SQL: workload.CreateTenantMarkerTable},
					{SQL: "CREATE TABLE sh_cfg (k INT64, v INT64, PRIMARY KEY (k)) SHARED"},
					{SQL: "CREATE TABLE tn_sh_out (g h_tenant, k INT64, seen_v INT64, PRIMARY KEY (k)) TENANT KEY (g)"},
				}},
				{Method: history.MethodExecuteTx, MinLatestCatalog: true, Steps: []history.Step{
					step("INSERT INTO sh_cfg (k, v) VALUES ($p1, $p2), ($p3, $p4)", i(0), i(10), i(1), i(20)),
					workload.MarkerStep(2),
				}},
				{Method: history.MethodExecuteTx, MinLatestCatalog: true, Steps: []history.Step{
					step("UPDATE sh_cfg SET v = $p1 WHERE k = $p2", i(21), i(1)),
					workload.MarkerStep(3),
				}},
				d,
				{Method: history.MethodExecuteTx, Tenant: "ta", MinLatestCatalog: true, Steps: []history.Step{
					step("SELECT k, seen_v FROM tn_sh_out WHERE k = $p1", i(1)),
					step("SELECT k, v FROM sh_cfg WHERE k = $p1", i(1)),
					step("INSERT INTO tn_sh_out (k, seen_v) VALUES ($p1, $p2)", i(2), i(20)),
					workload.MarkerStepIn("ta", 5),
				}},
				{Method: history.MethodExecuteTx, Tenant: "ta", MinLatestCatalog: true, Steps: []history.Step{
					{SQL: "PURGE TENANT"},
					workload.MarkerStepIn("ta", 6),
				}},
				d,
			}
			ops, commits, shardOf, _, _, _ := runMultiScript(t, reqs, []history.Outcome{history.OK, history.OK, history.OK, history.OK, history.OK, history.OK, history.OK})
			const g1, g2, a, d2, p, b = 1, 2, 3, 4, 5, 6
			// The history: ..., G1, A, D2, G2, P, B, with A and D2 starting
			// after G1 ended and before G2 ended, and B after P ended.
			hist := slices.Clone(ops)
			hist[a].Outcome, hist[a].Response, hist[a].Cut, hist[a].Error = history.Unknown, nil, true, "the client cut its connection"
			hist[a].Invoked, hist[a].Ended = hist[g1].Ended, -1
			if hist[b].Invoked <= hist[p].Ended || hist[p].Invoked <= hist[g2].Ended {
				t.Fatalf("B starts at %d and P at %d, and P ends at %d and G2 at %d", hist[b].Invoked, hist[p].Invoked, hist[p].Ended, hist[g2].Ended)
			}
			hist[d2].Invoked = hist[g1].Ended
			r := hist[d2].Response.Results
			hist[d2].Response = &history.Response{Results: []history.StepResult{r[0], {Columns: r[1].Columns, MatchedCount: 1, Rows: [][]history.Value{{i(1), i(20)}}}, r[2], r[3]}}

			c, err := check.TransactionsOnShards(hist, commits, shardOf)
			if err != nil {
				t.Fatal(err)
			}
			if len(c.Violations()) > 0 {
				t.Fatalf("violations: %v", c.Violations())
			}
			if got := len(c.Committed(b)); got != 2 {
				t.Fatalf("the key committed %d times, want 2", got)
			}
		})
	}
}

// TestSharedFloorGoesDownThroughEachVersion checks that the lower bound of
// the Shard 0 state of a commit goes down through each state on which the
// commit fits, one after another, and stops before the first one on which
// it does not. G1 inserts the rows 0 and 1 of sh_cfg, G2 updates the row 1,
// and nine more commits update the row 0. D reads the row 1 from after G2,
// so its bound is G2, past the nine updates. D2 reads the row that D wrote
// and the row 0 from before the nine updates. With the row 1 from after G2,
// the order G1, G2, D, D2, and the updates gives every result. With the row
// 1 from before G2, D comes after G2 and D2 after D, and no order gives the
// results: the check reports TX-3.
func TestSharedFloorGoesDownThroughEachVersion(t *testing.T) {
	i := history.Int64Value
	step := func(sql string, params ...history.Value) history.Step { return history.Step{SQL: sql, Params: params} }
	const updates = 9
	reqs := []workload.TxOp{
		{Method: history.MethodExecuteTx, Key: workload.DDLMarkerKey(1), Steps: []history.Step{
			{SQL: workload.CreateTenantType},
			{SQL: workload.CreateMarkerTable},
			{SQL: workload.CreateTenantMarkerTable},
			{SQL: "CREATE TABLE sh_cfg (k INT64, v INT64, PRIMARY KEY (k)) SHARED"},
			{SQL: "CREATE TABLE tn_sh_out (g h_tenant, k INT64, seen_v INT64, PRIMARY KEY (k)) TENANT KEY (g)"},
		}},
		{Method: history.MethodExecuteTx, MinLatestCatalog: true, Steps: []history.Step{
			step("INSERT INTO sh_cfg (k, v) VALUES ($p1, $p2), ($p3, $p4)", i(0), i(0), i(1), i(20)),
			workload.MarkerStep(2),
		}},
		{Method: history.MethodExecuteTx, MinLatestCatalog: true, Steps: []history.Step{
			step("UPDATE sh_cfg SET v = $p1 WHERE k = $p2", i(21), i(1)),
			workload.MarkerStep(3),
		}},
	}
	for u := range updates {
		reqs = append(reqs, workload.TxOp{Method: history.MethodExecuteTx, MinLatestCatalog: true, Steps: []history.Step{
			step("UPDATE sh_cfg SET v = $p1 WHERE k = $p2", i(int64(u+1)), i(0)),
			workload.MarkerStep(int64(4 + u)),
		}})
	}
	reqs = append(reqs,
		workload.TxOp{Method: history.MethodExecuteTx, Tenant: "ta", MinLatestCatalog: true, Steps: []history.Step{
			step("SELECT k, v FROM sh_cfg WHERE k = $p1", i(1)),
			step("INSERT INTO tn_sh_out (k, seen_v) VALUES ($p1, $p2)", i(1), i(21)),
			workload.MarkerStepIn("ta", 100),
		}},
		workload.TxOp{Method: history.MethodExecuteTx, Tenant: "ta", MinLatestCatalog: true, Steps: []history.Step{
			step("SELECT k, seen_v FROM tn_sh_out WHERE k = $p1", i(1)),
			step("SELECT k, v FROM sh_cfg WHERE k = $p1", i(0)),
			step("SELECT k, v FROM sh_cfg WHERE k = $p1", i(1)),
			step("INSERT INTO tn_sh_out (k, seen_v) VALUES ($p1, $p2)", i(2), i(0)),
			workload.MarkerStepIn("ta", 101),
		}},
	)
	want := make([]history.Outcome, len(reqs))
	for k := range want {
		want[k] = history.OK
	}
	ops, commits, shardOf, _, _, _ := runMultiScript(t, reqs, want)
	g1, g2, d, d2 := 1, 2, len(ops)-2, len(ops)-1
	for _, tc := range []struct {
		name      string
		row1      int64
		violation bool
	}{
		{"D2 reads the row 1 from after G2", 21, false},
		{"D2 reads the row 1 from before G2", 20, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// D and D2 start after G1 ended and before G2 ended. D2 read the
			// row 0 from before the updates.
			hist := slices.Clone(ops)
			hist[d].Invoked, hist[d2].Invoked = hist[g1].Ended, hist[g1].Ended
			r := hist[d2].Response.Results
			hist[d2].Response = &history.Response{Results: []history.StepResult{
				r[0],
				{Columns: r[1].Columns, MatchedCount: 1, Rows: [][]history.Value{{i(0), i(0)}}},
				{Columns: r[2].Columns, MatchedCount: 1, Rows: [][]history.Value{{i(1), i(tc.row1)}}},
				r[3], r[4],
			}}

			c, err := check.TransactionsOnShards(hist, commits, shardOf)
			if err != nil {
				t.Fatal(err)
			}
			lsnG2, lsnD := c.Committed(g2)[0], c.Committed(d)[0]
			if seen := c.SharedSeen(lsnD); seen != lsnG2 {
				t.Errorf("the lower bound of D at LSN %d is LSN %d, want G2 at LSN %d", lsnD, seen, lsnG2)
			}
			got := slices.ContainsFunc(c.Violations(), func(v history.Violation) bool { return v.Invariant == "TX-3" })
			if got != tc.violation || !tc.violation && len(c.Violations()) > 0 {
				t.Fatalf("TX-3 reported: %t, want %t; violations: %v", got, tc.violation, c.Violations())
			}
		})
	}
}

// TestSharedFloorOfACommitAcrossARename checks the lower bound of the Shard
// 0 state of a commit that read a SHARED table across a RENAME of it. G1
// inserts the rows of sh_cfg and of sh_b, and R renames sh_cfg to sh_cfg2.
// D starts before R, copies the row of sh_cfg under the name before R, and
// commits last but one. Its statements pass only with the name after R.
// In the first history, G updates the rows of sh_cfg2 and of sh_b, and D
// copies the row of sh_cfg2 from after G, so its bound is G. In the second,
// G updates only sh_b, and M2 then adds a column to sh_cfg2, a table that D
// reads, so D commits after M2, and its bound is M2. D2 reads the row that D
// wrote, and the row of sh_b. With the row of sh_b from after G, every
// result has an order. With the row of sh_b from before G, D comes after G
// and D2 after D, and no order gives the results: the check reports TX-3.
// Only the bound of D orders D after G.
func TestSharedFloorOfACommitAcrossARename(t *testing.T) {
	i := history.Int64Value
	step := func(sql string, params ...history.Value) history.Step { return history.Step{SQL: sql, Params: params} }
	for _, h := range []struct {
		name string
		m2   bool
	}{
		{"G updates sh_cfg2", false},
		{"G leaves sh_cfg2, and M2 adds a column to it", true},
	} {
		t.Run(h.name, func(t *testing.T) {
			reqs := []workload.TxOp{
				{Method: history.MethodExecuteTx, Key: workload.DDLMarkerKey(1), Steps: []history.Step{
					{SQL: workload.CreateTenantType},
					{SQL: workload.CreateMarkerTable},
					{SQL: workload.CreateTenantMarkerTable},
					{SQL: "CREATE TABLE sh_cfg (k INT64, v INT64, PRIMARY KEY (k)) SHARED"},
					{SQL: "CREATE TABLE sh_b (k INT64, v INT64, PRIMARY KEY (k)) SHARED"},
					{SQL: "CREATE TABLE tn_sh_out (g h_tenant, k INT64, seen_v INT64, PRIMARY KEY (k)) TENANT KEY (g)"},
				}},
				{Method: history.MethodExecuteTx, MinLatestCatalog: true, Steps: []history.Step{
					step("INSERT INTO sh_cfg (k, v) VALUES ($p1, $p2)", i(1), i(20)),
					step("INSERT INTO sh_b (k, v) VALUES ($p1, $p2)", i(1), i(100)),
					workload.MarkerStep(2),
				}},
				{Method: history.MethodExecuteTx, Key: workload.DDLMarkerKey(3), MinLatestCatalog: true, Steps: []history.Step{
					{SQL: "ALTER TABLE sh_cfg RENAME TO sh_cfg2"},
				}},
			}
			g := []history.Step{step("UPDATE sh_b SET v = $p1 WHERE k = $p2", i(101), i(1)), workload.MarkerStep(4)}
			if !h.m2 {
				g = slices.Insert(g, 0, step("UPDATE sh_cfg2 SET v = $p1 WHERE k = $p2", i(21), i(1)))
			}
			reqs = append(reqs, workload.TxOp{Method: history.MethodExecuteTx, MinLatestCatalog: true, Steps: g})
			if h.m2 {
				reqs = append(reqs, workload.TxOp{Method: history.MethodExecuteTx, Key: workload.DDLMarkerKey(5), MinLatestCatalog: true, Steps: []history.Step{
					{SQL: "ALTER TABLE sh_cfg2 ADD COLUMN x Nullable(INT64)"},
				}})
			}
			reqs = append(reqs,
				workload.TxOp{Method: history.MethodExecuteTx, Tenant: "ta", MinLatestCatalog: true, Steps: []history.Step{
					step("INSERT INTO tn_sh_out (k, seen_v) SELECT $p1, v FROM sh_cfg2 WHERE k = $p2", i(1), i(1)),
					workload.MarkerStepIn("ta", 6),
				}},
				workload.TxOp{Method: history.MethodExecuteTx, Tenant: "ta", MinLatestCatalog: true, Steps: []history.Step{
					step("SELECT k, seen_v FROM tn_sh_out WHERE k = $p1", i(1)),
					step("SELECT k, v FROM sh_b WHERE k = $p1", i(1)),
					step("INSERT INTO tn_sh_out (k, seen_v) VALUES ($p1, $p2)", i(2), i(100)),
					workload.MarkerStepIn("ta", 7),
				}},
			)
			want := make([]history.Outcome, len(reqs))
			for k := range want {
				want[k] = history.OK
			}
			ops, commits, shardOf, _, _, _ := runMultiScript(t, reqs, want)
			g1, d, d2 := 1, len(ops)-2, len(ops)-1
			last := 3 // G, or M2
			if h.m2 {
				last = 4
			}
			for _, tc := range []struct {
				name      string
				b         int64
				violation bool
			}{
				{"D2 reads the row of sh_b from after G", 101, false},
				{"D2 reads the row of sh_b from before G", 100, true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					// D sent its statement under the name before R. D and D2
					// start after G1 ended and before R ended.
					hist := slices.Clone(ops)
					req := *hist[d].Request
					steps := slices.Clone(req.Steps())
					steps[0].SQL = "INSERT INTO tn_sh_out (k, seen_v) SELECT $p1, v FROM sh_cfg WHERE k = $p2"
					req, err := req.WithSteps(steps)
					if err != nil {
						t.Fatal(err)
					}
					hist[d].Request = &req
					hist[d].Invoked, hist[d2].Invoked = hist[g1].Ended, hist[g1].Ended
					res := hist[d2].Response.Results
					hist[d2].Response = &history.Response{Results: []history.StepResult{res[0], {Columns: res[1].Columns, MatchedCount: 1, Rows: [][]history.Value{{i(1), i(tc.b)}}}, res[2], res[3]}}

					c, err := check.TransactionsOnShards(hist, commits, shardOf)
					if err != nil {
						t.Fatal(err)
					}
					lsnLast, lsnD := c.Committed(last)[0], c.Committed(d)[0]
					if _, ok := c.BoundSteps(lsnD); !ok {
						t.Fatalf("D at LSN %d passed without the name after R", lsnD)
					}
					if seen := c.SharedSeen(lsnD); seen != lsnLast {
						t.Errorf("the lower bound of D at LSN %d is LSN %d, want LSN %d", lsnD, seen, lsnLast)
					}
					got := slices.ContainsFunc(c.Violations(), func(v history.Violation) bool { return v.Invariant == "TX-3" })
					if got != tc.violation || !tc.violation && len(c.Violations()) > 0 {
						t.Fatalf("TX-3 reported: %t, want %t; violations: %v", got, tc.violation, c.Violations())
					}
				})
			}
		})
	}
}
