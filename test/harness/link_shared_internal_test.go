package harness

import (
	"bytes"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
	"google.golang.org/protobuf/proto"
)

// runMultiScript executes reqs on a real server, returning the ops, ordered
// multi-shard commits, shard map, merged state, and per-shard layers/commits.
func runMultiScript(t *testing.T, reqs []txOp, want []Outcome) ([]Op, []Commit, map[logentry.LSN]string, Model, map[string]Model, map[string][]Commit) {
	t.Helper()
	NeedProcesses(t)
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "data")
	rec := &recorder{}
	stop, err := runServerLife(Context(t), dir, 0, dataDir, func(addr string) error {
		return sendAll(Context(t), addr, EntryGRPC, 0, 0, reqs, rec)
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
	mr, err := readMultiCommits(Context(t), filepath.Join(dataDir, serverWALDir), filepath.Join(dir, removedWALDir), filepath.Join(dir, "readback"))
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
	var wantReason []string
	add := func(op txOp, out Outcome, reason ...string) {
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
		createTenantType,
		createMarkerTable,
		createTenantMarkerTable,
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
	add(ddl(4, "DROP TYPE nom_id"), Fail, reasons.DependentsExist.Reason())
	// Migrate back and drop type.
	add(ddl(5,
		"ALTER TABLE nom_p ALTER COLUMN id SET DATA TYPE INT64",
		"ALTER TABLE nom_c ALTER COLUMN pid SET DATA TYPE Nullable(INT64)",
	), OK)
	add(ddl(6, "DROP TYPE nom_id"), OK)

	// 3. Same-DDL-tx CREATE TABLE + ADD LINK, separate-tx ADD LINK rejection, and DROP LINK.
	add(ddl(7,
		"CREATE TABLE cl_p (a INT64, b INT64, PRIMARY KEY (a, b))",
		"CREATE TABLE cl_c (id INT64, a Nullable(INT64), b Nullable(INT64), PRIMARY KEY (id), INDEX (a), INDEX (b))",
		"ALTER TABLE cl_c ADD LINK cl (a, b) TO cl_p ENFORCED",
	), OK)
	add(batch("",
		step("INSERT INTO cl_p (a, b) VALUES (1, 2)"),
		step("INSERT INTO cl_c (id, a, b) VALUES (1, 1, NULL), (2, 1, 2)"),
		markerStep(8),
	), OK)
	badAdd := ddl(9, "ALTER TABLE cl_c ADD LINK cl2 (a, b) TO cl_p ENFORCED")
	badAdd.probe = true
	add(badAdd, Fail, reasons.InvalidRequest.Reason())
	add(ddl(10, "ALTER TABLE cl_c DROP LINK cl"), OK)
	add(batch("", step("DELETE FROM cl_p WHERE a = 1 AND b = 2"), markerStep(11)), OK)

	// 4. Composite LINK data, standalone FROM unnest(?), x.(...), 2-col scalar subquery, non_null.
	add(batch("ta",
		step("INSERT INTO cp (a, b, rank, w) VALUES (0, 0, 10, 'p00'), (0, 1, 20, 'p01'), (1, 0, 10, 'p10'), (1, 1, NULL, 'p11')"),
		step("INSERT INTO cp2 (a, c, label) VALUES (0, 0, 'l00'), (0, 1, 'l01'), (1, 0, 'l10')"),
		step("INSERT INTO cc (id, a, b, c, w) VALUES (1, 0, 0, 0, 'c1'), (2, 1, 0, 0, 'c2'), (3, 1, 1, NULL, 'c3')"),
		step("INSERT INTO cc (id, a, b, c, w) SELECT u.id, u.a, u.b, u.c, u.w FROM unnest($p1) AS u(id, a, b, c, w)", ArrayValue()),
		step("INSERT INTO cc (id, a, b, c, w) SELECT u.id, u.a, u.b, u.c, u.w FROM unnest($p1) AS u(id, a, b, c, w)", unnestRows),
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
	add(batch("ta", step("UPDATE cc SET w = 'x' WHERE non_null(a) >= 0"), markerStepIn("ta", 13)), Fail, reasons.NotNullViolation.Reason())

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
	}}, Fail, reasons.InvalidRequest.Reason())
	add(txOp{method: MethodQuery, tenant: "ta", probe: true, steps: []Step{
		step("SELECT id, c FROM np WHERE id = 1"),
	}}, Fail, reasons.InvalidRequest.Reason())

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
	for k, r := range wantReason {
		if r != "" && ops[k].Reason != r {
			t.Fatalf("operation %d failed with reason %q (err=%q), want %q", k, ops[k].Reason, ops[k].Error, r)
		}
	}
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
	i := Int64Value
	step := func(sql string, params ...Value) Step { return Step{SQL: sql, Params: params} }
	reqs := []txOp{
		{method: MethodExecuteTx, key: ddlMarkerKey(1), steps: []Step{
			{SQL: createTenantType},
			{SQL: createMarkerTable},
			{SQL: "CREATE TABLE sh_cfg (k INT64, v INT64, PRIMARY KEY (k)) SHARED"},
		}},
		{method: MethodExecuteTx, minLatestCatalog: true, steps: []Step{
			step("INSERT INTO sh_cfg (k, v) VALUES ($p1, $p2)", i(0), i(10)),
			markerStep(2),
		}},
		{method: MethodExecuteTx, minLatestCatalog: true, steps: []Step{
			step("UPDATE sh_cfg SET v = $p1 WHERE k = $p2", i(20), i(0)),
			markerStep(3),
		}},
		{method: MethodQuery, tenant: "ta", minLatestCatalog: true, steps: []Step{
			step("SELECT k, v FROM sh_cfg WHERE k = $p1", i(0)),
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
}

// TestCheckSharedIsolationDetectsAcceptedTenantWriteAndNonSharedRead verifies
// that checkSharedIsolation reports SH-1 if a tenanted write to a SHARED table
// or a tenanted read of a non-SHARED non-tenant table succeeds.
func TestCheckSharedIsolationDetectsAcceptedTenantWriteAndNonSharedRead(t *testing.T) {
	reqs := []txOp{
		{method: MethodExecuteTx, key: ddlMarkerKey(1), steps: []Step{
			{SQL: createMarkerTable},
			{SQL: "CREATE TABLE sh_cfg (k INT64, v INT64, PRIMARY KEY (k)) SHARED"},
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
// nominal base types, missing/stale/dangling nominal Users, SHARED+TENANT KEY,
// and dangling composite LINKs.
func TestCheckStateDetectsNominalTypeAndSharedSchemaViolations(t *testing.T) {
	reqs := []txOp{
		{method: MethodExecuteTx, key: ddlMarkerKey(1), steps: []Step{
			{SQL: createTenantType},
			{SQL: createMarkerTable},
			{SQL: createTenantMarkerTable},
			{SQL: "CREATE TYPE nom_x AS INT64"},
			{SQL: "CREATE TABLE nom_tbl (id nom_x, PRIMARY KEY (id))"},
			{SQL: "CREATE TABLE cp (g h_tenant, a INT64, b INT64, PRIMARY KEY (a, b)) TENANT KEY (g)"},
			{SQL: "CREATE TABLE cc (g h_tenant, id INT64, a Nullable(INT64), b Nullable(INT64), PRIMARY KEY (id), LINK l1 (a, b) TO cp ENFORCED, INDEX (a), INDEX (b)) TENANT KEY (g)"},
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

	t.Run("missing_nominal_type_user", func(t *testing.T) {
		m := cloneModel(layers)
		badNT := &catalog.NominalType{ID: nomTypeID, Base: types.Of(types.Int64)}
		enc, err := catalog.EncodeDescriptor(badNT)
		if err != nil {
			t.Fatal(err)
		}
		m.Tables[nomTypeKey] = string(enc)
		vs := CheckState(m)
		if !slices.ContainsFunc(vs, func(v Violation) bool {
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
		vs := CheckState(m)
		if !slices.ContainsFunc(vs, func(v Violation) bool {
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
		vs := CheckState(m)
		if !slices.ContainsFunc(vs, func(v Violation) bool {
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
		vs := CheckState(m)
		if !slices.ContainsFunc(vs, func(v Violation) bool {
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
			tid, _, _, err := keyspace.DecodeTableRowPrefix([]byte(k), 0)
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

	// A failed Shard 0 write overlapping a conflicted tenanted Transaction must
	// not trip SceneSharedUpdateVsTenantWriteConflict.
	failedShard0 := slices.Clone(ops)
	failedShard0[3].Outcome = Fail
	failedShard0[3].Reason = reasons.TxConflict.Reason()
	scFailed := countTxScenes(failedShard0, 40)
	if scFailed[SceneSharedUpdateVsTenantWriteConflict] != 0 {
		t.Errorf("failed Shard 0 write tripped %s: count = %d, want 0", SceneSharedUpdateVsTenantWriteConflict, scFailed[SceneSharedUpdateVsTenantWriteConflict])
	}
}

// TestMatchTenantSharedInRejectsSkewedEpochAndCausalCycle verifies that
// matchTenantSharedIn rejects cross-shard reads that pair snapshots from
// different catalog epochs or that violate cross-shard causal ordering
// (G1 -> T1 -> Q -> G1).
func TestMatchTenantSharedInRejectsSkewedEpochAndCausalCycle(t *testing.T) {
	i := Int64Value
	step := func(sql string, params ...Value) Step { return Step{SQL: sql, Params: params} }

	t.Run("skewed_catalog_epoch", func(t *testing.T) {
		reqs := []txOp{
			{method: MethodExecuteTx, key: ddlMarkerKey(1), steps: []Step{
				{SQL: createTenantType},
				{SQL: createMarkerTable},
				{SQL: createTenantMarkerTable},
				{SQL: "CREATE TABLE sh_cfg (k INT64, v INT64, PRIMARY KEY (k)) SHARED"},
				{SQL: "CREATE TABLE tn_sh_out (g h_tenant, k INT64, seen_v INT64, PRIMARY KEY (k)) TENANT KEY (g)"},
			}},
			{method: MethodExecuteTx, minLatestCatalog: true, steps: []Step{
				step("INSERT INTO sh_cfg (k, v) VALUES ($p1, $p2)", i(0), i(10)),
				markerStep(2),
			}},
			{method: MethodExecuteTx, tenant: "ta", minLatestCatalog: true, steps: []Step{
				step("INSERT INTO tn_sh_out (k, seen_v) VALUES ($p1, $p2)", i(1), i(10)),
				markerStepIn("ta", 3),
			}},
			{method: MethodExecuteTx, key: ddlMarkerKey(4), steps: []Step{
				{SQL: "CREATE TABLE ep2_marker (id INT64, PRIMARY KEY (id))"},
			}},
			{method: MethodExecuteTx, minLatestCatalog: true, steps: []Step{
				step("UPDATE sh_cfg SET v = $p1 WHERE k = $p2", i(20), i(0)),
				markerStep(5),
			}},
			{method: MethodExecuteTx, tenant: "ta", minLatestCatalog: true, steps: []Step{
				step("SELECT k, v FROM sh_cfg WHERE k = $p1", i(0)),
				step("SELECT k, seen_v FROM tn_sh_out WHERE k = $p1", i(1)),
			}},
		}
		ops, commits, shardOf, _, _, _ := runMultiScript(t, reqs, []Outcome{OK, OK, OK, OK, OK, OK})
		// Sanity: unmodified history passes.
		c0, err := checkTransactionsMulti(ops, commits, shardOf)
		if err != nil {
			t.Fatal(err)
		}
		if len(c0.violations) > 0 {
			t.Fatalf("clean history violations: %v", c0.violations)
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
		q.Response = &Response{Results: []StepResult{
			q.Response.Results[0],
			{Columns: q.Response.Results[1].Columns, Rows: nil},
		}}
		badOps[5] = q
		c, err := checkTransactionsMulti(badOps, commits, shardOf)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(c.violations, func(v Violation) bool { return v.Invariant == "TX-4" }) {
			t.Fatalf("expected TX-4 violation for skewed-epoch cross-shard read, got %v", c.violations)
		}
	})

	t.Run("causal_cycle", func(t *testing.T) {
		reqs := []txOp{
			{method: MethodExecuteTx, key: ddlMarkerKey(1), steps: []Step{
				{SQL: createTenantType},
				{SQL: createMarkerTable},
				{SQL: createTenantMarkerTable},
				{SQL: "CREATE TABLE sh_cfg (k INT64, v INT64, PRIMARY KEY (k)) SHARED"},
				{SQL: "CREATE TABLE tn_sh_out (g h_tenant, k INT64, seen_v INT64, PRIMARY KEY (k)) TENANT KEY (g)"},
			}},
			{method: MethodExecuteTx, minLatestCatalog: true, steps: []Step{
				step("INSERT INTO sh_cfg (k, v) VALUES ($p1, $p2)", i(0), i(10)),
				markerStep(2),
			}},
			{method: MethodExecuteTx, minLatestCatalog: true, steps: []Step{
				step("UPDATE sh_cfg SET v = $p1 WHERE k = $p2", i(20), i(0)),
				markerStep(3),
			}},
			{method: MethodExecuteTx, tenant: "ta", minLatestCatalog: true, steps: []Step{
				step("INSERT INTO tn_sh_out (k, seen_v) VALUES ($p1, $p2)", i(1), i(20)),
				markerStepIn("ta", 4),
			}},
			{method: MethodExecuteTx, tenant: "ta", minLatestCatalog: true, steps: []Step{
				step("SELECT k, v FROM sh_cfg WHERE k = $p1", i(0)),
				step("SELECT k, seen_v FROM tn_sh_out WHERE k = $p1", i(1)),
			}},
		}
		ops, commits, shardOf, _, _, _ := runMultiScript(t, reqs, []Outcome{OK, OK, OK, OK, OK})
		// T1 (op 3) started strictly after G1 (op 2) ended: G1 -> T1.
		// Widen Q (op 4) to overlap G1 and T1, and mutate Q to observe T1 (k=1)
		// alongside pre-G1 sh_cfg (v=10), forming cycle G1 -> T1 -> Q -> G1.
		badOps := slices.Clone(ops)
		q := badOps[4]
		q.Invoked = badOps[1].Ended
		q.Response = &Response{Results: []StepResult{
			{Columns: q.Response.Results[0].Columns, Rows: [][]Value{{i(0), i(10)}}},
			q.Response.Results[1],
		}}
		badOps[4] = q
		c, err := checkTransactionsMulti(badOps, commits, shardOf)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(c.violations, func(v Violation) bool { return v.Invariant == "TX-4" }) {
			t.Fatalf("expected TX-4 violation for cross-shard causal cycle G1->T1->Q->G1, got %v", c.violations)
		}
	})
}

// TestExprCheckDetectsSpuriousNotNullFailure verifies that checkErrors catches
// a guarded non_null query that erroneously fails with NOT_NULL_VIOLATION.
func TestExprCheckDetectsSpuriousNotNullFailure(t *testing.T) {
	reqs := []txOp{
		{method: MethodExecuteTx, key: ddlMarkerKey(1), steps: []Step{
			{SQL: createTenantType},
			{SQL: createMarkerTable},
			{SQL: createTenantMarkerTable},
			{SQL: "CREATE TABLE cc (g h_tenant, id INT64, a Nullable(INT64), PRIMARY KEY (id)) TENANT KEY (g)"},
		}},
		{method: MethodExecuteTx, tenant: "ta", minLatestCatalog: true, steps: []Step{
			{SQL: "INSERT INTO cc (id, a) VALUES (1, 0), (2, NULL)"},
			markerStepIn("ta", 2),
		}},
		{method: MethodQuery, tenant: "ta", minLatestCatalog: true, steps: []Step{
			{SQL: "SELECT id, non_null(a) FROM cc WHERE a IS NOT NULL AND non_null(a) >= 0"},
		}},
	}
	ops, commits, shardOf, _, _, _ := runMultiScript(t, reqs, []Outcome{OK, OK, OK})
	badOps := slices.Clone(ops)
	badOps[2].Outcome = Fail
	badOps[2].Reason = reasons.NotNullViolation.Reason()
	badOps[2].Response = nil
	c, err := checkTransactionsMulti(badOps, commits, shardOf)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(c.violations, func(v Violation) bool { return v.Invariant == "TX-4" }) {
		t.Fatalf("expected TX-4 violation for spurious NOT_NULL_VIOLATION on guarded non_null, got %v", c.violations)
	}
}

// TestSerialStepsPreservesPreCommitSlotOnSharedReorder verifies that when
// reorderSharedCommits moves a Data Shard commit D1 before an earlier Shard 0
// commit G1, a read-only tenanted batch R starting after G1 ended and ending
// during D1 retains a replay slot before D1.
func TestSerialStepsPreservesPreCommitSlotOnSharedReorder(t *testing.T) {
	parseStmt := func(sql string) syntax.Statement {
		p, err := syntax.Parse(sql)
		if err != nil {
			t.Fatal(err)
		}
		return p.Statement
	}
	sm := shardmap.Default()
	s1 := sm.ShardForTenant(tenantType, "ta")
	const (
		lsnM  logentry.LSN = 1
		lsnG1 logentry.LSN = 2
		lsnD1 logentry.LSN = 3
	)
	m := newTxModel()
	m.versions["sh_cfg"] = []*tableVersion{{lsn: lsnM}, {lsn: lsnG1}}
	m.versions["tn_sh_out"] = []*tableVersion{{lsn: lsnM}, {lsn: lsnD1}}

	ops := []Op{
		{ID: 1, Invoked: 1, Ended: 2, Outcome: OK, Request: &Request{Method: MethodExecuteTx}},
		{ID: 2, Invoked: 3, Ended: 5, Outcome: OK, Request: &Request{Method: MethodExecuteTx}},
		{ID: 3, Invoked: 4, Ended: 10, Outcome: OK, Request: &Request{Method: MethodExecuteTx, Tenant: "ta"}},
		{
			ID: 4, Invoked: 6, Ended: 8, Outcome: OK,
			Request: &Request{
				Method: MethodExecuteTx, Tenant: "ta",
				Steps: []Step{{SQL: "SELECT k FROM tn_sh_out"}},
			},
			Response: &Response{Results: []StepResult{{Rows: nil}}},
		},
	}
	c := &txChecker{
		ops:             ops,
		lsns:            []logentry.LSN{lsnM, lsnG1, lsnD1},
		commitOp:        map[logentry.LSN]int{lsnM: 0, lsnG1: 1, lsnD1: 2},
		committed:       map[int][]logentry.LSN{0: {lsnM}, 1: {lsnG1}, 2: {lsnD1}},
		group:           []int{-1, -1, -1, -1},
		marker:          []int64{1, 2, 3, 0},
		statements:      [][]syntax.Statement{nil, nil, nil, {parseStmt("SELECT k FROM tn_sh_out")}},
		model:           m,
		multiShard:      true,
		metaLSNs:        []logentry.LSN{lsnM},
		shardOf:         map[logentry.LSN]string{lsnM: shardmap.MetaID, lsnG1: shardmap.GlobalID, lsnD1: s1},
		sharedLinearize: map[logentry.LSN]logentry.LSN{lsnD1: lsnM},
		sharedSeen:      map[logentry.LSN]logentry.LSN{lsnD1: lsnM},
		skipSerial:      map[logentry.LSN]bool{},
		sendsOf:         map[logentry.LSN][]int{},
	}

	steps, err := c.serialSteps()
	if err != nil {
		t.Fatalf("serialSteps: %v", err)
	}
	// Commits reorder to [M, D1, G1]. Read-only op 4 must appear both before D1
	// (State == lsnM) and after D1 (State == lsnD1).
	var preD1, postD1 bool
	d1Idx := -1
	for idx, st := range steps {
		if st.Commit == lsnD1 {
			d1Idx = idx
			break
		}
	}
	if d1Idx < 0 {
		t.Fatalf("D1 commit missing from serialSteps: %+v", steps)
	}
	for idx, st := range steps {
		if st.Op != 4 || st.Commit != 0 {
			continue
		}
		if idx < d1Idx && st.State == lsnM {
			preD1 = true
		}
		if idx > d1Idx && st.State == lsnD1 {
			postD1 = true
		}
	}
	if !preD1 || !postD1 {
		t.Fatalf("expected op 4 replay slots both before D1 (State=%d) and after D1 (State=%d), got steps=%+v", lsnM, lsnD1, steps)
	}
}

// TestReorderSharedCommitsDetectsCycle verifies that cyclic cross-shard SHARED
// dependencies fail reorderSharedCommits, return errSharedOrderCycle from
// serialSteps, and report TX-3 from checkSerial.
func TestReorderSharedCommitsDetectsCycle(t *testing.T) {
	sm := shardmap.Default()
	s1 := sm.ShardForTenant(tenantType, "ta")
	const (
		lsnM  logentry.LSN = 1
		lsnG1 logentry.LSN = 2
		lsnG2 logentry.LSN = 3
		lsnD1 logentry.LSN = 4
		lsnD2 logentry.LSN = 5
	)
	// Cycle: D1 -> D2 (same Data Shard s1), D2 -> G2 (sharedLinearize[D2] = G1,
	// so D2 precedes G2), G2 -> D1 (sharedSeen[D1] = G2).
	ops := make([]Op, 5)
	for idx := range ops {
		ops[idx] = Op{ID: idx + 1, Invoked: idx*2 + 1, Ended: idx*2 + 2, Outcome: OK, Request: &Request{Method: MethodExecuteTx}}
	}
	c := &txChecker{
		ops:             ops,
		lsns:            []logentry.LSN{lsnM, lsnG1, lsnG2, lsnD1, lsnD2},
		commitOp:        map[logentry.LSN]int{lsnM: 0, lsnG1: 1, lsnG2: 2, lsnD1: 3, lsnD2: 4},
		committed:       map[int][]logentry.LSN{0: {lsnM}, 1: {lsnG1}, 2: {lsnG2}, 3: {lsnD1}, 4: {lsnD2}},
		group:           []int{-1, -1, -1, -1, -1},
		marker:          []int64{1, 2, 3, 4, 5},
		statements:      make([][]syntax.Statement, 5),
		model:           newTxModel(),
		multiShard:      true,
		metaLSNs:        []logentry.LSN{lsnM},
		shardOf:         map[logentry.LSN]string{lsnM: shardmap.MetaID, lsnG1: shardmap.GlobalID, lsnG2: shardmap.GlobalID, lsnD1: s1, lsnD2: s1},
		sharedSeen:      map[logentry.LSN]logentry.LSN{lsnD1: lsnG2},
		sharedLinearize: map[logentry.LSN]logentry.LSN{lsnD2: lsnG1},
		skipSerial:      map[logentry.LSN]bool{},
		sendsOf:         map[logentry.LSN][]int{},
	}
	if _, ok := c.reorderSharedCommits(c.lsns); ok {
		t.Fatalf("reorderSharedCommits accepted cyclic dependencies")
	}
	if _, err := c.serialSteps(); !errors.Is(err, errSharedOrderCycle) {
		t.Fatalf("serialSteps err = %v, want %v", err, errSharedOrderCycle)
	}
	vs, err := checkSerial(Context(t), filepath.Join(t.TempDir(), "serial"), c, Model{})
	if err != nil {
		t.Fatalf("checkSerial returned unexpected error: %v", err)
	}
	if !slices.ContainsFunc(vs, func(v Violation) bool { return v.Invariant == "TX-3" }) {
		t.Fatalf("expected TX-3 violation from checkSerial on cycle, got %v", vs)
	}
}

// TestMatchTenantSharedInAllowsIntermediateUnrelatedShard0Commit verifies that
// matchTenantSharedIn accepts a valid linearizable cross-shard read when an
// unrelated Shard 0 commit (on table np) advances shardCausalFloor[T1] past
// the last sh_cfg write G1, before a subsequent sh_cfg update G3.
func TestMatchTenantSharedInAllowsIntermediateUnrelatedShard0Commit(t *testing.T) {
	i := Int64Value
	step := func(sql string, params ...Value) Step { return Step{SQL: sql, Params: params} }
	reqs := []txOp{
		{method: MethodExecuteTx, key: ddlMarkerKey(1), steps: []Step{
			{SQL: createTenantType},
			{SQL: createMarkerTable},
			{SQL: createTenantMarkerTable},
			{SQL: "CREATE TABLE sh_cfg (k INT64, v INT64, PRIMARY KEY (k)) SHARED"},
			{SQL: "CREATE TABLE np (id INT64, c INT64, PRIMARY KEY (id))"},
			{SQL: "CREATE TABLE tn_sh_out (g h_tenant, k INT64, seen_v INT64, PRIMARY KEY (k)) TENANT KEY (g)"},
		}},
		{method: MethodExecuteTx, minLatestCatalog: true, steps: []Step{
			step("INSERT INTO sh_cfg (k, v) VALUES ($p1, $p2)", i(0), i(10)),
			markerStep(2),
		}},
		{method: MethodExecuteTx, minLatestCatalog: true, steps: []Step{
			step("INSERT INTO np (id, c) VALUES ($p1, $p2)", i(1), i(99)),
			markerStep(3),
		}},
		{method: MethodExecuteTx, minLatestCatalog: true, steps: []Step{
			step("UPDATE sh_cfg SET v = $p1 WHERE k = $p2", i(20), i(0)),
			markerStep(4),
		}},
		{method: MethodExecuteTx, tenant: "ta", minLatestCatalog: true, steps: []Step{
			step("INSERT INTO tn_sh_out (k, seen_v) VALUES ($p1, $p2)", i(1), i(10)),
			markerStepIn("ta", 5),
		}},
		{method: MethodExecuteTx, tenant: "ta", minLatestCatalog: true, steps: []Step{
			step("SELECT k, v FROM sh_cfg WHERE k = $p1", i(0)),
			step("SELECT k, seen_v FROM tn_sh_out WHERE k = $p1", i(1)),
		}},
	}
	ops, commits, shardOf, _, _, _ := runMultiScript(t, reqs, []Outcome{OK, OK, OK, OK, OK, OK})

	// Construct the valid concurrent schedule:
	// G1 (sh_cfg=10) -> G2 (np=99) -> T1 (started after G2 ended, before G3 ended,
	// so shardCausalFloor[T1] = G2) and Q reading sh_cfg=(0,10) at G2 alongside
	// tn_sh_out=(1,10) at T1, overlapping G3 (sh_cfg=20).
	validOps := slices.Clone(ops)
	validOps[4].Invoked = validOps[2].Ended
	q := validOps[5]
	q.Invoked = validOps[1].Ended
	q.Response = &Response{Results: []StepResult{
		{Columns: q.Response.Results[0].Columns, Rows: [][]Value{{i(0), i(10)}}},
		q.Response.Results[1],
	}}
	validOps[5] = q

	c, err := checkTransactionsMulti(validOps, commits, shardOf)
	if err != nil {
		t.Fatal(err)
	}
	if len(c.violations) > 0 {
		t.Fatalf("valid cross-shard read at intermediate unrelated Shard 0 commit falsely rejected: %v", c.violations)
	}
	g2LSN := c.committed[2][0]
	t1LSN := c.committed[4][0]
	if got := c.shardCausalFloor[t1LSN]; got != g2LSN {
		t.Fatalf("shardCausalFloor[T1=%d] = %d, want G2=%d", t1LSN, got, g2LSN)
	}
	if snap, ok := c.matchedSharedSnap[5]; !ok || snap.shard0 != g2LSN || snap.tenant != t1LSN {
		t.Fatalf("matchedSharedSnap[Q] = (%+v, %t), want shard0=%d tenant=%d", snap, ok, g2LSN, t1LSN)
	}
}

// TestNoOpMetaDDLNotTreatedAsEpochBoundary verifies that a no-op conditional
// Meta DDL commit (CREATE TABLE IF NOT EXISTS) is not recorded in c.metaLSNs
// as a catalog epoch boundary.
func TestNoOpMetaDDLNotTreatedAsEpochBoundary(t *testing.T) {
	i := Int64Value
	step := func(sql string, params ...Value) Step { return Step{SQL: sql, Params: params} }
	reqs := []txOp{
		{method: MethodExecuteTx, key: ddlMarkerKey(1), steps: []Step{
			{SQL: createTenantType},
			{SQL: createMarkerTable},
			{SQL: createTenantMarkerTable},
			{SQL: "CREATE TABLE sh_cfg (k INT64, v INT64, PRIMARY KEY (k)) SHARED"},
			{SQL: "CREATE TABLE tn_sh_out (g h_tenant, k INT64, seen_v INT64, PRIMARY KEY (k)) TENANT KEY (g)"},
		}},
		{method: MethodExecuteTx, minLatestCatalog: true, steps: []Step{
			step("INSERT INTO sh_cfg (k, v) VALUES ($p1, $p2)", i(0), i(10)),
			markerStep(2),
		}},
		{method: MethodExecuteTx, key: ddlMarkerKey(3), steps: []Step{
			{SQL: "CREATE TABLE IF NOT EXISTS sh_cfg (k INT64, v INT64, PRIMARY KEY (k)) SHARED"},
		}},
		{method: MethodExecuteTx, tenant: "ta", minLatestCatalog: true, steps: []Step{
			step("INSERT INTO tn_sh_out (k, seen_v) VALUES ($p1, $p2)", i(1), i(10)),
			markerStepIn("ta", 4),
		}},
		{method: MethodExecuteTx, tenant: "ta", minLatestCatalog: true, steps: []Step{
			step("SELECT k, v FROM sh_cfg WHERE k = $p1", i(0)),
			step("SELECT k, seen_v FROM tn_sh_out WHERE k = $p1", i(1)),
		}},
	}
	ops, commits, shardOf, _, _, _ := runMultiScript(t, reqs, []Outcome{OK, OK, OK, OK, OK})
	c, err := checkTransactionsMulti(ops, commits, shardOf)
	if err != nil {
		t.Fatal(err)
	}
	if len(c.violations) > 0 {
		t.Fatalf("unexpected violations: %v", c.violations)
	}
	if len(c.metaLSNs) != 1 {
		t.Fatalf("len(c.metaLSNs) = %d (%v), want 1 (no-op CREATE TABLE IF NOT EXISTS must not start a new epoch)", len(c.metaLSNs), c.metaLSNs)
	}
}

// TestReorderedReadSlotsDoesNotBreakOnOtherShardCommit verifies that
// reorderedReadSlots does not prematurely cap maxPos when a non-Meta commit on
// another shard with started > op.Ended precedes op's own shard commit, and
// uses c.done() to recognize retried key-group commits.
func TestReorderedReadSlotsDoesNotBreakOnOtherShardCommit(t *testing.T) {
	parseStmt := func(sql string) syntax.Statement {
		p, err := syntax.Parse(sql)
		if err != nil {
			t.Fatal(err)
		}
		return p.Statement
	}
	sm := shardmap.Default()
	s1 := sm.ShardForTenant(tenantType, "ta")
	// Find a tenant on a different Data Shard than s1.
	var otherTn, s2 string
	for k := range 64 {
		cand := "t_" + string(rune('a'+(k%26))) + string(rune('0'+(k/26)))
		if sh := sm.ShardForTenant(tenantType, cand); sh != s1 {
			otherTn, s2 = cand, sh
			break
		}
	}
	if s2 == "" {
		t.Fatalf("failed to find a second distinct Data Shard besides %s", s1)
	}

	const (
		lsnM   logentry.LSN = 1
		lsnDs2 logentry.LSN = 2
		lsnDs1 logentry.LSN = 3
		lsnG1  logentry.LSN = 4
	)
	m := newTxModel()
	m.versions["sh_cfg"] = []*tableVersion{{lsn: lsnM}, {lsn: lsnG1}}
	m.versions["tn_sh_out"] = []*tableVersion{{lsn: lsnM}, {lsn: lsnDs2}, {lsn: lsnDs1}}

	// Op 0 (M) ended Unknown at first send, while retry send Op 1 succeeded OK at
	// Ended=2, sharing commit lsnM via key group 0.
	// Op 2 (D_s2 on shard s2) started at 20 > R.Ended (8).
	// Op 3 (D_s1 on shard s1) overlapped R (Invoked=4, Ended=10), linearized at M.
	// Op 4 (G1 on Shard 0) ran at 3..5.
	// Op 5 (R, read-only on tenant ta) ran at 6..8.
	ops := []Op{
		{ID: 1, Invoked: 1, Ended: -1, Outcome: Unknown, Request: &Request{Method: MethodExecuteTx, Key: "k-meta"}},
		{ID: 2, Invoked: 1, Ended: 2, Outcome: OK, Request: &Request{Method: MethodExecuteTx, Key: "k-meta"}},
		{ID: 3, Invoked: 20, Ended: 22, Outcome: OK, Request: &Request{Method: MethodExecuteTx, Tenant: otherTn}},
		{ID: 4, Invoked: 4, Ended: 10, Outcome: OK, Request: &Request{Method: MethodExecuteTx, Tenant: "ta"}},
		{ID: 5, Invoked: 3, Ended: 5, Outcome: OK, Request: &Request{Method: MethodExecuteTx}},
		{
			ID: 6, Invoked: 6, Ended: 8, Outcome: OK,
			Request: &Request{
				Method: MethodExecuteTx, Tenant: "ta",
				Steps: []Step{{SQL: "SELECT k FROM tn_sh_out"}},
			},
			Response: &Response{Results: []StepResult{{Rows: nil}}},
		},
	}
	c := &txChecker{
		ops:             ops,
		lsns:            []logentry.LSN{lsnM, lsnDs2, lsnDs1, lsnG1},
		commitOp:        map[logentry.LSN]int{lsnM: 0, lsnDs2: 2, lsnDs1: 3, lsnG1: 4},
		committed:       map[int][]logentry.LSN{0: {lsnM}, 1: {lsnM}, 2: {lsnDs2}, 3: {lsnDs1}, 4: {lsnG1}},
		group:           []int{0, 0, -1, -1, -1, -1},
		groups:          []keyGroup{{ops: []int{0, 1}}},
		marker:          []int64{1, 1, 2, 3, 4, 0},
		statements:      [][]syntax.Statement{nil, nil, nil, nil, nil, {parseStmt("SELECT k FROM tn_sh_out")}},
		model:           m,
		multiShard:      true,
		metaLSNs:        []logentry.LSN{lsnM},
		shardOf:         map[logentry.LSN]string{lsnM: shardmap.MetaID, lsnDs2: s2, lsnDs1: s1, lsnG1: shardmap.GlobalID},
		sharedLinearize: map[logentry.LSN]logentry.LSN{lsnDs1: lsnM},
		sharedSeen:      map[logentry.LSN]logentry.LSN{lsnDs1: lsnM},
		skipSerial:      map[logentry.LSN]bool{},
		sendsOf:         map[logentry.LSN][]int{},
	}

	steps, err := c.serialSteps()
	if err != nil {
		t.Fatalf("serialSteps: %v", err)
	}
	// Commits stay [M, D_s2, D_s1, G1]. Op 6 (R) must have minPos after M (via
	// retry send Op 1 in c.done(), so no slot before M), skip D_s2, and retain a
	// replay slot after D_s1 (State == lsnDs1).
	var preM, preDs1, postDs1 bool
	mIdx, ds1Idx := -1, -1
	for idx, st := range steps {
		if st.Commit == lsnM {
			mIdx = idx
		}
		if st.Commit == lsnDs1 {
			ds1Idx = idx
		}
	}
	for idx, st := range steps {
		if st.Op != 6 || st.Commit != 0 {
			continue
		}
		if idx < mIdx {
			preM = true
		}
		if idx > mIdx && idx < ds1Idx && st.State == lsnM {
			preDs1 = true
		}
		if idx > ds1Idx && st.State == lsnDs1 {
			postDs1 = true
		}
	}
	if preM {
		t.Fatalf("op 6 was placed before retried commit M despite retry send finishing before op 6: %+v", steps)
	}
	if !preDs1 || !postDs1 {
		t.Fatalf("expected op 6 replay slots both before D_s1 (State=%d) and after D_s1 (State=%d) despite intervening D_s2, got steps=%+v", lsnM, lsnDs1, steps)
	}
}

// TestSharedLinearizeAcrossUnrelatedMetaDDL verifies that a tenanted
// Transaction reading a SHARED table whose Data Shard synced an unrelated Meta
// DDL before commit while a concurrent Shard 0 update committed in the prior
// epoch linearizes cleanly before the Shard 0 update (and passes checkSerial),
// while rejecting TX-3 if the Meta DDL touched the SHARED table, if the Meta
// DDL finished before the Transaction started, or if the Shard 0 update
// finished before the Transaction started.
func TestSharedLinearizeAcrossUnrelatedMetaDDL(t *testing.T) {
	i, s := Int64Value, StringValue
	step := func(sql string, params ...Value) Step { return Step{SQL: sql, Params: params} }

	reqs := []txOp{
		{method: MethodExecuteTx, key: ddlMarkerKey(1), steps: []Step{
			{SQL: createTenantType},
			{SQL: createMarkerTable},
			{SQL: createTenantMarkerTable},
			{SQL: "CREATE TABLE sh_cfg (k INT64, v INT64, tag STRING, PRIMARY KEY (k)) SHARED"},
			{SQL: "CREATE TABLE tn_sh_out (g h_tenant, k INT64, seen_v INT64, PRIMARY KEY (k)) TENANT KEY (g)"},
			{SQL: "CREATE TABLE alta (k INT64, w STRING, PRIMARY KEY (k))"},
		}},
		{method: MethodExecuteTx, minLatestCatalog: true, steps: []Step{
			step("INSERT INTO sh_cfg (k, v, tag) VALUES ($p1, $p2, $p3)", i(1), i(20), s("init")),
			markerStep(2),
		}},
		{method: MethodExecuteTx, minLatestCatalog: true, steps: []Step{
			step("UPDATE sh_cfg SET v = v + 1, tag = $p1 WHERE k = $p2", s("t4"), i(1)),
			markerStep(3),
		}},
		{method: MethodExecuteTx, key: ddlMarkerKey(4), steps: []Step{
			{SQL: "ALTER TABLE alta ADD COLUMN dk3 Nullable(INT64)"},
		}},
		{method: MethodTransaction, tenant: "tenant-1", minLatestCatalog: true, steps: []Step{
			step("SELECT k, v, tag FROM sh_cfg WHERE k = $p1", i(1)),
			step("INSERT INTO tn_sh_out (k, seen_v) VALUES ($p1, $p2)", i(100), i(20)),
			markerStepIn("tenant-1", 5),
		}},
	}
	ops, commits, shardOf, layers, _, _ := runMultiScript(t, reqs, []Outcome{OK, OK, OK, OK, OK})

	// Build a history with Op 4 returning the pre-G1 sh_cfg row [1, 20, "init"]
	// and configurable [Invoked, Ended] intervals for G1 (op 2), M2 (op 3), D1 (op 4).
	withSchedule := func(g1Inv, g1End, m2Inv, m2End, d1Inv, d1End int) []Op {
		mut := slices.Clone(ops)
		mut[0].Invoked, mut[0].Ended = 0, 2
		mut[1].Invoked, mut[1].Ended = 4, 6
		mut[2].Invoked, mut[2].Ended = g1Inv, g1End
		mut[3].Invoked, mut[3].Ended = m2Inv, m2End
		d1 := mut[4]
		d1.Invoked, d1.Ended = d1Inv, d1End
		res := slices.Clone(d1.Response.Results)
		res[0] = StepResult{
			Count:   res[0].Count,
			Columns: res[0].Columns,
			Rows:    [][]Value{{i(1), i(20), s("init")}},
		}
		d1.Response = &Response{Results: res}
		mut[4] = d1
		return mut
	}

	t.Run("concurrent_unrelated_meta_ddl", func(t *testing.T) {
		// G1 [10..40], D1 [15..35], M2 [20..30]: all three overlap, M2 only
		// alters unrelated table alta. D1 linearizes at G0 before G1.
		validOps := withSchedule(10, 40, 20, 30, 15, 35)
		c, err := checkTransactionsMulti(validOps, commits, shardOf)
		if err != nil {
			t.Fatal(err)
		}
		if len(c.violations) > 0 {
			t.Fatalf("valid cross-unrelated-Meta-DDL SHARED race falsely rejected: %v", c.violations)
		}
		g0LSN := c.committed[1][0]
		d1LSN := c.committed[4][0]
		if got := c.sharedLinearize[d1LSN]; got != g0LSN {
			t.Fatalf("sharedLinearize[D1=%d] = %d, want G0=%d", d1LSN, got, g0LSN)
		}
		serialVs, err := checkSerial(Context(t), filepath.Join(t.TempDir(), "serial"), c, layers)
		if err != nil {
			t.Fatalf("checkSerial: %v", err)
		}
		if len(serialVs) > 0 {
			t.Fatalf("checkSerial violations: %v", serialVs)
		}
	})

	t.Run("unrelated_meta_ddl_finished_before_tx_while_shard0_concurrent", func(t *testing.T) {
		// Run an INSERT ... SELECT FROM sh_cfg batch (no standalone SELECT) so
		// D1 writes seen_v = 20 directly to its WAL entry, then place G1 before
		// unrelated M2 and D1 after M2. With M2 [11..14] finished before
		// D1 [15..35] while G1 [10..40] overlapped both, M2 -> D1 -> G1 is
		// strictly serializable and passes both checkTransactionsMulti and
		// checkSerial; whereas G1 [10..12] -> M2 [13..14] -> D1 [15..35] fails
		// with TX-3.
		isReqs := []txOp{
			reqs[0],
			reqs[1],
			{method: MethodExecuteTx, tenant: "tenant-1", minLatestCatalog: true, steps: []Step{
				step("INSERT INTO tn_sh_out (k, seen_v) SELECT $p1, v FROM sh_cfg WHERE k = $p2", i(100), i(1)),
				markerStepIn("tenant-1", 5),
			}},
			reqs[2],
			reqs[3],
		}
		isOps, isCommits, isShardOf, isLayers, _, _ := runMultiScript(t, isReqs, []Outcome{OK, OK, OK, OK, OK})
		// Re-order commits into [M1, G0, G1, M2, D1] (re-assigning global LSNs)
		// to match buildEpochCommits when G1 commits in V1 and D1 commits in V2.
		c0, err := checkTransactionsMulti(isOps, isCommits, isShardOf)
		if err != nil {
			t.Fatal(err)
		}
		d1OrigLSN := c0.committed[2][0]
		g1OrigLSN := c0.committed[3][0]
		m2OrigLSN := c0.committed[4][0]
		byLSN := make(map[logentry.LSN]Commit, len(isCommits))
		for _, cm := range isCommits {
			byLSN[cm.LSN] = cm
		}
		var rawOrder []logentry.LSN
		for _, cm := range isCommits {
			if cm.LSN == d1OrigLSN || cm.LSN == g1OrigLSN || cm.LSN == m2OrigLSN {
				continue
			}
			rawOrder = append(rawOrder, cm.LSN)
		}
		rawOrder = append(rawOrder, g1OrigLSN, m2OrigLSN, d1OrigLSN)
		reCommits := make([]Commit, len(rawOrder))
		reShardOf := make(map[logentry.LSN]string, len(rawOrder))
		for idx, origLSN := range rawOrder {
			newLSN := logentry.LSN(idx + 1)
			reCommits[idx] = Commit{LSN: newLSN, Data: byLSN[origLSN].Data}
			reShardOf[newLSN] = isShardOf[origLSN]
		}
		setSched := func(g1Inv, g1End, m2Inv, m2End, d1Inv, d1End int) []Op {
			mut := slices.Clone(isOps)
			mut[0].Invoked, mut[0].Ended = 0, 2
			mut[1].Invoked, mut[1].Ended = 4, 6
			mut[2].Invoked, mut[2].Ended = d1Inv, d1End
			mut[3].Invoked, mut[3].Ended = g1Inv, g1End
			mut[4].Invoked, mut[4].Ended = m2Inv, m2End
			return mut
		}
		validOps := setSched(10, 40, 11, 14, 15, 35)
		c, err := checkTransactionsMulti(validOps, reCommits, reShardOf)
		if err != nil {
			t.Fatal(err)
		}
		if len(c.violations) > 0 {
			t.Fatalf("valid M2 -> D1 -> G1 schedule falsely rejected: %v", c.violations)
		}
		serialVs, err := checkSerial(Context(t), filepath.Join(t.TempDir(), "serial"), c, isLayers)
		if err != nil {
			t.Fatalf("checkSerial: %v", err)
		}
		if len(serialVs) > 0 {
			t.Fatalf("checkSerial violations on M2 -> D1 -> G1: %v", serialVs)
		}
		// Real-time chain G1 [10..12] -> M2 [13..14] -> D1 [15..35] must still fail TX-3.
		badOps := setSched(10, 12, 13, 14, 15, 35)
		cBad, err := checkTransactionsMulti(badOps, reCommits, reShardOf)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(cBad.violations, func(v Violation) bool { return v.Invariant == "TX-3" }) {
			t.Fatalf("expected TX-3 for real-time chain G1 -> M2 -> D1, got %v", cBad.violations)
		}
	})

	t.Run("realtime_chain_g1_before_m2_before_d1", func(t *testing.T) {
		// G1 [10..12] finished before M2 [13..14], which finished before D1 [15..35].
		badOps := withSchedule(10, 12, 13, 14, 15, 35)
		c, err := checkTransactionsMulti(badOps, commits, shardOf)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(c.violations, func(v Violation) bool { return v.Invariant == "TX-3" }) {
			t.Fatalf("expected TX-3 for real-time chain G1 -> M2 -> D1, got %v", c.violations)
		}
	})

	t.Run("shard0_update_finished_before_tx_started", func(t *testing.T) {
		// G1 [10..14] finished before D1 [15..35] started.
		badOps := withSchedule(10, 14, 20, 30, 15, 35)
		c, err := checkTransactionsMulti(badOps, commits, shardOf)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(c.violations, func(v Violation) bool { return v.Invariant == "TX-3" }) {
			t.Fatalf("expected TX-3 when Shard 0 update finished before tx started, got %v", c.violations)
		}
	})

	t.Run("meta_ddl_touches_shared_table", func(t *testing.T) {
		touchReqs := []txOp{
			reqs[0],
			reqs[1],
			reqs[2],
			{method: MethodExecuteTx, key: ddlMarkerKey(4), steps: []Step{
				{SQL: "ALTER TABLE sh_cfg ADD COLUMN extra Nullable(INT64)"},
			}},
			reqs[4],
		}
		tOps, tCommits, tShardOf, _, _, _ := runMultiScript(t, touchReqs, []Outcome{OK, OK, OK, OK, OK})
		mut := slices.Clone(tOps)
		mut[0].Invoked, mut[0].Ended = 0, 2
		mut[1].Invoked, mut[1].Ended = 4, 6
		mut[2].Invoked, mut[2].Ended = 10, 40
		mut[3].Invoked, mut[3].Ended = 20, 30
		d1 := mut[4]
		d1.Invoked, d1.Ended = 15, 35
		res := slices.Clone(d1.Response.Results)
		res[0] = StepResult{
			Count:   res[0].Count,
			Columns: res[0].Columns,
			Rows:    [][]Value{{i(1), i(20), s("init")}},
		}
		d1.Response = &Response{Results: res}
		mut[4] = d1
		c, err := checkTransactionsMulti(mut, tCommits, tShardOf)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(c.violations, func(v Violation) bool { return v.Invariant == "TX-3" }) {
			t.Fatalf("expected TX-3 when Meta DDL touches sh_cfg, got %v", c.violations)
		}
	})

	t.Run("meta_schema_cycle_rejected_by_reorder", func(t *testing.T) {
		// G1 touches alta (before M2 alters alta) -> G1 -> M2.
		// D0 on tenant-1 starts after M2 ended -> M2 -> D0 -> D1 (same shard).
		// D1 linearizes before G1 -> D1 -> G1, forming cycle G1 -> M2 -> D0 -> D1 -> G1.
		sm := shardmap.Default()
		s1 := sm.ShardForTenant(tenantType, "tenant-1")
		const (
			lsnM1 logentry.LSN = 1
			lsnG0 logentry.LSN = 2
			lsnG1 logentry.LSN = 3
			lsnM2 logentry.LSN = 4
			lsnD0 logentry.LSN = 5
			lsnD1 logentry.LSN = 6
		)
		synOps := []Op{
			{ID: 1, Invoked: 0, Ended: 2, Outcome: OK, Request: &Request{Method: MethodExecuteTx}},
			{ID: 2, Invoked: 4, Ended: 6, Outcome: OK, Request: &Request{Method: MethodExecuteTx}},
			{ID: 3, Invoked: 10, Ended: 40, Outcome: OK, Request: &Request{Method: MethodExecuteTx}},
			{ID: 4, Invoked: 12, Ended: 18, Outcome: OK, Request: &Request{Method: MethodExecuteTx}},
			{ID: 5, Invoked: 20, Ended: 22, Outcome: OK, Request: &Request{Method: MethodExecuteTx, Tenant: "tenant-1"}},
			{ID: 6, Invoked: 15, Ended: 35, Outcome: OK, Request: &Request{Method: MethodTransaction, Tenant: "tenant-1"}},
		}
		c := &txChecker{
			ops:        synOps,
			lsns:       []logentry.LSN{lsnM1, lsnG0, lsnG1, lsnM2, lsnD0, lsnD1},
			commitOp:   map[logentry.LSN]int{lsnM1: 0, lsnG0: 1, lsnG1: 2, lsnM2: 3, lsnD0: 4, lsnD1: 5},
			committed:  map[int][]logentry.LSN{0: {lsnM1}, 1: {lsnG0}, 2: {lsnG1}, 3: {lsnM2}, 4: {lsnD0}, 5: {lsnD1}},
			group:      []int{-1, -1, -1, -1, -1, -1},
			marker:     []int64{1, 2, 3, 4, 5, 6},
			model:      newTxModel(),
			multiShard: true,
			metaLSNs:   []logentry.LSN{lsnM1, lsnM2},
			shardOf: map[logentry.LSN]string{
				lsnM1: shardmap.MetaID, lsnG0: shardmap.GlobalID, lsnG1: shardmap.GlobalID,
				lsnM2: shardmap.MetaID, lsnD0: s1, lsnD1: s1,
			},
			metaChanged: map[logentry.LSN]*objectScope{
				lsnM1: {tables: map[string]bool{"sh_cfg": true, "tn_sh_out": true, "alta": true}},
				lsnM2: {tables: map[string]bool{"alta": true}},
			},
			commitScope: map[logentry.LSN]*objectScope{
				lsnG0: {tables: map[string]bool{"sh_cfg": true}},
				lsnG1: {tables: map[string]bool{"sh_cfg": true, "alta": true}},
				lsnD0: {tables: map[string]bool{"tn_sh_out": true}},
				lsnD1: {tables: map[string]bool{"sh_cfg": true, "tn_sh_out": true}},
			},
			sharedLinearize: map[logentry.LSN]logentry.LSN{lsnD1: lsnG0},
			sharedSeen:      map[logentry.LSN]logentry.LSN{lsnD1: lsnG0},
			skipSerial:      map[logentry.LSN]bool{},
			sendsOf:         map[logentry.LSN][]int{},
		}
		if _, ok := c.reorderSharedCommits(c.lsns); ok {
			t.Fatalf("reorderSharedCommits accepted cycle G1 -> M2 -> D0 -> D1 -> G1")
		}
		// Removing alta from G1's scope breaks the G1 -> M2 edge so M2 -> D0 -> D1 -> G1 is valid.
		c.commitScope[lsnG1] = &objectScope{tables: map[string]bool{"sh_cfg": true}}
		order, ok := c.reorderSharedCommits(c.lsns)
		if !ok {
			t.Fatalf("reorderSharedCommits rejected valid acyclic order after removing alta from G1")
		}
		if slices.Index(order, lsnD1) >= slices.Index(order, lsnG1) {
			t.Fatalf("expected D1 before G1 in reordered commits, got %v", order)
		}
		if slices.Index(order, lsnM2) >= slices.Index(order, lsnD0) {
			t.Fatalf("expected M2 before D0 in reordered commits, got %v", order)
		}
	})
}

// TestSharedLinearizeNominalTypeScope verifies that CREATE TYPE / DROP TYPE
// are tracked in objectScope.types so commits and read-only ops referencing a
// nominal type via CAST or unnest column annotations do not reorder across its
// DDL.
func TestSharedLinearizeNominalTypeScope(t *testing.T) {
	i, s := Int64Value, StringValue
	step := func(sql string, params ...Value) Step { return Step{SQL: sql, Params: params} }
	parseStmt := func(sql string) syntax.Statement {
		p, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatal(perr)
		}
		return p.Statement
	}

	reqs := []txOp{
		{method: MethodExecuteTx, key: ddlMarkerKey(1), steps: []Step{
			{SQL: createTenantType},
			{SQL: createMarkerTable},
			{SQL: createTenantMarkerTable},
			{SQL: "CREATE TABLE sh_cfg (k INT64, v INT64, tag STRING, PRIMARY KEY (k)) SHARED"},
			{SQL: "CREATE TABLE tn_sh_out (g h_tenant, k INT64, seen_v INT64, PRIMARY KEY (k)) TENANT KEY (g)"},
		}},
		{method: MethodExecuteTx, minLatestCatalog: true, steps: []Step{
			step("INSERT INTO sh_cfg (k, v, tag) VALUES ($p1, $p2, $p3)", i(1), i(20), s("init")),
			markerStep(2),
		}},
		{method: MethodExecuteTx, minLatestCatalog: true, steps: []Step{
			step("UPDATE sh_cfg SET v = v + 1, tag = $p1 WHERE k = $p2", s("t4"), i(1)),
			markerStep(3),
		}},
		{method: MethodExecuteTx, key: ddlMarkerKey(4), steps: []Step{
			{SQL: "CREATE TYPE nom_v AS INT64"},
		}},
		{method: MethodExecuteTx, key: ddlMarkerKey(5), steps: []Step{
			{SQL: "DROP TYPE nom_v"},
		}},
	}
	ops, commits, shardOf, _, _, _ := runMultiScript(t, reqs, []Outcome{OK, OK, OK, OK, OK})

	// Real CREATE TYPE and DROP TYPE commits must both record nom_v in metaChanged.types.
	cClean, err := checkTransactionsMulti(ops, commits, shardOf)
	if err != nil {
		t.Fatal(err)
	}
	if len(cClean.violations) > 0 {
		t.Fatalf("clean nominal type script violations: %v", cClean.violations)
	}
	g0LSN := cClean.committed[1][0]
	createTypeLSN := cClean.committed[3][0]
	dropTypeLSN := cClean.committed[4][0]
	if !cClean.metaChanged[createTypeLSN].types["nom_v"] {
		t.Fatalf("CREATE TYPE metaChanged[%d].types = %v, want nom_v", createTypeLSN, cClean.metaChanged[createTypeLSN].types)
	}
	if !cClean.metaChanged[dropTypeLSN].types["nom_v"] {
		t.Fatalf("DROP TYPE metaChanged[%d].types = %v, want nom_v", dropTypeLSN, cClean.metaChanged[dropTypeLSN].types)
	}

	// Verify CAST and nested unnest column annotations record nom_v in
	// objectScope.types and block sharedCommitCandidates from crossing
	// CREATE TYPE nom_v.
	readCast := parseStmt("SELECT k, CAST(v AS nom_v) FROM sh_cfg WHERE k = 1")
	readUnnest := parseStmt("SELECT u.x FROM unnest($p1) AS u(x Nullable(Array(nom_v)))")
	sm := shardmap.Default()
	s1 := sm.ShardForTenant(tenantType, "tenant-1")
	d1LSN := createTypeLSN + 1
	for _, tc := range []struct {
		name string
		stmt syntax.Statement
	}{
		{"cast", readCast},
		{"unnest_nested_type", readUnnest},
	} {
		t.Run("commit_scope_"+tc.name, func(t *testing.T) {
			probe := &txChecker{
				ops:          []Op{{ID: 1, Request: &Request{Method: MethodTransaction, Tenant: "tenant-1"}}},
				statements:   [][]syntax.Statement{{tc.stmt}},
				model:        cClean.model,
				multiShard:   true,
				metaLSNs:     []logentry.LSN{cClean.committed[0][0], createTypeLSN},
				shard0LSNs:   cClean.shard0LSNs,
				maxSharedLSN: map[string]logentry.LSN{s1: g0LSN},
				metaChanged:  cClean.metaChanged,
				commitScope:  map[logentry.LSN]*objectScope{},
			}
			sc := probe.extractOpScope(0)
			if sc.all || !sc.types["nom_v"] {
				t.Fatalf("extractOpScope(%s) = %+v, want types[nom_v]=true and all=false", tc.name, sc)
			}
			probe.commitScope[d1LSN] = sc
			cands := probe.sharedCommitCandidates(s1, d1LSN)
			for _, cand := range cands {
				if cand < createTypeLSN {
					t.Fatalf("sharedCommitCandidates allowed s0=%d < CREATE TYPE LSN %d for %s (cands=%v)", cand, createTypeLSN, tc.name, cands)
				}
			}
			// Without nom_v in the commit scope, G0 (< createTypeLSN) is allowed.
			probe.commitScope[d1LSN] = &objectScope{tables: map[string]bool{"sh_cfg": true}}
			if !slices.Contains(probe.sharedCommitCandidates(s1, d1LSN), g0LSN) {
				t.Fatalf("expected G0=%d in candidates when commit does not reference nom_v", g0LSN)
			}
		})
	}

	// Verify reorderedReadSlots treats CREATE TYPE / DROP TYPE as relevant for
	// read-only ops referencing nom_v in CAST or nested unnest column types.
	for _, tc := range []struct {
		name string
		stmt syntax.Statement
	}{
		{"cast", readCast},
		{"unnest_nested_type", readUnnest},
	} {
		t.Run("reorderedReadSlots_"+tc.name, func(t *testing.T) {
			const (
				lsnM1     logentry.LSN = 1
				lsnCreate logentry.LSN = 2
				lsnDrop   logentry.LSN = 3
			)
			m := newTxModel()
			m.versions["sh_cfg"] = []*tableVersion{{lsn: lsnM1}}
			roOps := []Op{
				{ID: 1, Invoked: 0, Ended: 2, Outcome: OK, Request: &Request{Method: MethodExecuteTx}},
				{ID: 2, Invoked: 4, Ended: 6, Outcome: OK, Request: &Request{Method: MethodExecuteTx}},
				{ID: 3, Invoked: 20, Ended: 22, Outcome: OK, Request: &Request{Method: MethodExecuteTx}},
				{ID: 4, Invoked: 10, Ended: 12, Outcome: OK, Request: &Request{Method: MethodExecuteTx}},
			}
			rc := &txChecker{
				ops:        roOps,
				lsns:       []logentry.LSN{lsnM1, lsnCreate, lsnDrop},
				commitOp:   map[logentry.LSN]int{lsnM1: 0, lsnCreate: 1, lsnDrop: 2},
				committed:  map[int][]logentry.LSN{0: {lsnM1}, 1: {lsnCreate}, 2: {lsnDrop}},
				group:      []int{-1, -1, -1, -1},
				statements: [][]syntax.Statement{nil, nil, nil, {tc.stmt}},
				model:      m,
				multiShard: true,
				metaLSNs:   []logentry.LSN{lsnM1, lsnCreate, lsnDrop},
				shardOf:    map[logentry.LSN]string{lsnM1: shardmap.MetaID, lsnCreate: shardmap.MetaID, lsnDrop: shardmap.MetaID},
				metaChanged: map[logentry.LSN]*objectScope{
					lsnM1:     {tables: map[string]bool{"sh_cfg": true}},
					lsnCreate: {types: map[string]bool{"nom_v": true}},
					lsnDrop:   {types: map[string]bool{"nom_v": true}},
				},
			}
			slots := rc.reorderedReadSlots(3, []observation{{spec: readSpec{tables: []string{"sh_cfg"}}}}, rc.lsns, []int{0, 1, 2})
			// Must require slot >= 2 (after lsnCreate, which ended at 6 <= 10) and
			// cap before lsnDrop (started at 20 > 12), yielding only slot 2.
			if !slices.Equal(slots, []int{2}) {
				t.Fatalf("reorderedReadSlots = %v, want [2] (bounded by CREATE TYPE and DROP TYPE)", slots)
			}
		})
	}
}

// TestReorderSharedCommitsEnforcesShardCausalFloorCycle verifies that
// reorderSharedCommits enforces c.shardCausalFloor edges so a cross-shard
// real-time cycle G1 -> D_s2 -> M1 -> D0 -> D1 -> G1 is rejected even when
// D_s2 does not read a SHARED table itself.
func TestReorderSharedCommitsEnforcesShardCausalFloorCycle(t *testing.T) {
	sm := shardmap.Default()
	s1 := sm.ShardForTenant(tenantType, "ta")
	var s2 string
	for k := range 64 {
		cand := "t_" + string(rune('a'+(k%26))) + string(rune('0'+(k/26)))
		if sh := sm.ShardForTenant(tenantType, cand); sh != s1 {
			s2 = sh
			break
		}
	}
	if s2 == "" {
		t.Fatalf("failed to find a second distinct Data Shard besides %s", s1)
	}

	const (
		lsnM0  logentry.LSN = 1
		lsnG0  logentry.LSN = 2
		lsnG1  logentry.LSN = 3
		lsnDs2 logentry.LSN = 4
		lsnM1  logentry.LSN = 5
		lsnD0  logentry.LSN = 6
		lsnD1  logentry.LSN = 7
	)
	// G1 [10..20] finished before D_s2 [21..40] started -> shardCausalFloor[D_s2] = G1.
	// D_s2 touches tn2 before M1 alters tn2 and tn1 -> D_s2 -> M1.
	// D0 on s1 touches tn1 after M1 -> M1 -> D0 -> D1 (same shard s1).
	// D1 linearizes at G0 (before G1) -> D1 -> G1, closing cycle
	// G1 -> D_s2 -> M1 -> D0 -> D1 -> G1.
	ops := []Op{
		{ID: 1, Invoked: 0, Ended: 2, Outcome: OK, Request: &Request{Method: MethodExecuteTx}},
		{ID: 2, Invoked: 4, Ended: 6, Outcome: OK, Request: &Request{Method: MethodExecuteTx}},
		{ID: 3, Invoked: 10, Ended: 20, Outcome: OK, Request: &Request{Method: MethodExecuteTx}},
		{ID: 4, Invoked: 21, Ended: 40, Outcome: OK, Request: &Request{Method: MethodExecuteTx}},
		{ID: 5, Invoked: 15, Ended: 45, Outcome: OK, Request: &Request{Method: MethodExecuteTx}},
		{ID: 6, Invoked: 16, Ended: 46, Outcome: OK, Request: &Request{Method: MethodExecuteTx}},
		{ID: 7, Invoked: 12, Ended: 48, Outcome: OK, Request: &Request{Method: MethodTransaction}},
	}
	c := &txChecker{
		ops:        ops,
		lsns:       []logentry.LSN{lsnM0, lsnG0, lsnG1, lsnDs2, lsnM1, lsnD0, lsnD1},
		commitOp:   map[logentry.LSN]int{lsnM0: 0, lsnG0: 1, lsnG1: 2, lsnDs2: 3, lsnM1: 4, lsnD0: 5, lsnD1: 6},
		committed:  map[int][]logentry.LSN{0: {lsnM0}, 1: {lsnG0}, 2: {lsnG1}, 3: {lsnDs2}, 4: {lsnM1}, 5: {lsnD0}, 6: {lsnD1}},
		group:      []int{-1, -1, -1, -1, -1, -1, -1},
		model:      newTxModel(),
		multiShard: true,
		metaLSNs:   []logentry.LSN{lsnM0, lsnM1},
		shardOf: map[logentry.LSN]string{
			lsnM0: shardmap.MetaID, lsnG0: shardmap.GlobalID, lsnG1: shardmap.GlobalID,
			lsnDs2: s2, lsnM1: shardmap.MetaID, lsnD0: s1, lsnD1: s1,
		},
		metaChanged: map[logentry.LSN]*objectScope{
			lsnM0: {tables: map[string]bool{"sh_cfg": true, "tn1": true, "tn2": true}},
			lsnM1: {tables: map[string]bool{"tn1": true, "tn2": true}},
		},
		commitScope: map[logentry.LSN]*objectScope{
			lsnG0:  {tables: map[string]bool{"sh_cfg": true}},
			lsnG1:  {tables: map[string]bool{"sh_cfg": true}},
			lsnDs2: {tables: map[string]bool{"tn2": true}},
			lsnD0:  {tables: map[string]bool{"tn1": true}},
			lsnD1:  {tables: map[string]bool{"sh_cfg": true, "tn1": true}},
		},
		shardCausalFloor: map[logentry.LSN]logentry.LSN{lsnDs2: lsnG1},
		sharedLinearize:  map[logentry.LSN]logentry.LSN{lsnD1: lsnG0},
		sharedSeen:       map[logentry.LSN]logentry.LSN{lsnD1: lsnG0},
	}
	if _, ok := c.reorderSharedCommits(c.lsns); ok {
		t.Fatalf("reorderSharedCommits accepted cycle G1 -> D_s2 -> M1 -> D0 -> D1 -> G1")
	}
	// Dropping the shardCausalFloor edge breaks the cycle, confirming it is the
	// causal floor check that detects it.
	delete(c.shardCausalFloor, lsnDs2)
	if _, ok := c.reorderSharedCommits(c.lsns); !ok {
		t.Fatalf("reorderSharedCommits rejected acyclic order without shardCausalFloor edge")
	}
}

// TestScopeExtractionFailClosed verifies that scope extraction tracks ON
// CONFLICT read tables and consumer mutations, and fails closed (all = true)
// on unhandled query/statement forms and unhandled Meta catalog mutations.
func TestScopeExtractionFailClosed(t *testing.T) {
	parseStmt := func(sql string) syntax.Statement {
		p, err := syntax.Parse(sql)
		if err != nil {
			t.Fatalf("parse %q: %v", sql, err)
		}
		return p.Statement
	}

	c := &txChecker{model: newTxModel()}
	c.ops = []Op{
		{ID: 1, Request: &Request{Method: MethodExecuteTx}},
		{ID: 2, Request: &Request{Method: MethodExecuteTx}},
		{ID: 3, Request: &Request{Method: MethodExecuteTx}},
		{ID: 4, Request: &Request{Method: MethodExecuteTx}},
		{ID: 5, Request: &Request{Method: MethodExecuteTx}},
		{ID: 6, Request: &Request{Method: MethodExecuteTx, Settlements: []Settlement{{Receipt: "r1"}}}},
	}
	c.statements = [][]syntax.Statement{
		{parseStmt("INSERT INTO tn_sh_out (k, seen_v) VALUES (1, 10) ON CONFLICT (k) DO UPDATE SET seen_v = (SELECT v FROM sh_cfg WHERE k = 1) WHERE EXISTS (SELECT 1 FROM extra_t)")},
		{parseStmt("SELECT * FROM tn_sh_out, unnest(tags) AS u")},
		{parseStmt("SELECT k FROM public.sh_cfg")},
		{parseStmt("SELECT * FROM dead_letters(c_work)")},
		{parseStmt("DELETE FROM dead_letters(c_work) LIMIT 1")},
		{parseStmt("INSERT INTO tn_sh_out (k, seen_v) VALUES (2, 20)")},
	}

	sc0 := c.extractOpScope(0)
	if sc0.all || !sc0.tables["tn_sh_out"] || !sc0.tables["sh_cfg"] || !sc0.tables["extra_t"] {
		t.Fatalf("ON CONFLICT scope = %+v, want tables {tn_sh_out, sh_cfg, extra_t} and all=false", sc0)
	}
	for _, tc := range []struct {
		name string
		idx  int
	}{
		{"comma_unnest", 1},
		{"schema_qualified", 2},
		{"from_dead_letters", 3},
	} {
		if sc := c.extractOpScope(tc.idx); !sc.all {
			t.Errorf("%s: expected fail-closed all=true, got %+v", tc.name, sc)
		}
	}
	if sc := c.extractOpScope(4); sc.all || !sc.hasConsumer {
		t.Errorf("DELETE FROM dead_letters scope = %+v, want hasConsumer=true and all=false", sc)
	}
	if sc := c.extractOpScope(5); sc.all || !sc.hasConsumer {
		t.Errorf("Settlements scope = %+v, want hasConsumer=true and all=false", sc)
	}

	// Unhandled catalog keys in Meta ch.other, ch.ranges, or ch.deletes must
	// fail closed to all = true even when ch.tables also has a normal table.
	var catOtherKey []byte
	for _, k := range keys.Kinds() {
		if k.Catalog() && !bytes.Equal(k.Tag(), keys.Name.Tag()) && !bytes.Equal(k.Tag(), keys.Descriptor.Tag()) {
			catOtherKey = append(bytes.Clone(k.Tag()), 0x01)
			break
		}
	}
	if len(catOtherKey) == 0 {
		t.Fatalf("failed to find a non-Name/non-Descriptor catalog key kind")
	}
	for _, tc := range []struct {
		name string
		ch   *entryChanges
	}{
		{"other_catalog_key", &entryChanges{names: map[string]catalog.ObjectID{"alta": 1}, other: [][]byte{catOtherKey}}},
		{"catalog_delete_range", &entryChanges{names: map[string]catalog.ObjectID{"alta": 1}, ranges: []logentry.TableDeleteRange{{Lower: catOtherKey, Upper: append(bytes.Clone(catOtherKey), 0xff)}}}},
		{"delete_other_catalog_key", &entryChanges{names: map[string]catalog.ObjectID{"alta": 1}, deletes: [][]byte{catOtherKey}}},
	} {
		if ms := c.extractMetaScope(tc.ch); !ms.all {
			t.Errorf("extractMetaScope(%s) = %+v, want fail-closed all=true", tc.name, ms)
		}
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
	i := Int64Value
	step := func(sql string, params ...Value) Step { return Step{SQL: sql, Params: params} }
	for _, tc := range []struct {
		name      string
		readByA   int64
		violation bool
	}{
		{"T_a reads a row that G2 does not change", 0, false},
		{"T_a reads the row that G2 changes", 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reqs := []txOp{
				{method: MethodExecuteTx, key: ddlMarkerKey(1), steps: []Step{
					{SQL: createTenantType},
					{SQL: createMarkerTable},
					{SQL: createTenantMarkerTable},
					{SQL: "CREATE TABLE sh_cfg (k INT64, v INT64, PRIMARY KEY (k)) SHARED"},
					{SQL: "CREATE TABLE tn_sh_out (g h_tenant, k INT64, seen_v INT64, PRIMARY KEY (k)) TENANT KEY (g)"},
				}},
				{method: MethodExecuteTx, minLatestCatalog: true, steps: []Step{
					step("INSERT INTO sh_cfg (k, v) VALUES ($p1, $p2), ($p3, $p4)", i(0), i(10), i(1), i(20)),
					markerStep(2),
				}},
				{method: MethodExecuteTx, minLatestCatalog: true, steps: []Step{
					step("UPDATE sh_cfg SET v = $p1 WHERE k = $p2", i(21), i(1)),
					markerStep(3),
				}},
				{method: MethodExecuteTx, tenant: "ta", minLatestCatalog: true, steps: []Step{
					step("SELECT k, v FROM sh_cfg WHERE k = $p1", i(tc.readByA)),
					step("INSERT INTO tn_sh_out (k, seen_v) VALUES ($p1, $p2)", i(1), i(0)),
					markerStepIn("ta", 4),
				}},
				{method: MethodExecuteTx, tenant: "ta", minLatestCatalog: true, steps: []Step{
					step("SELECT k, v FROM sh_cfg WHERE k = $p1", i(1)),
					step("INSERT INTO tn_sh_out (k, seen_v) VALUES ($p1, $p2)", i(2), i(20)),
					markerStepIn("ta", 5),
				}},
			}
			ops, commits, shardOf, _, _, _ := runMultiScript(t, reqs, []Outcome{OK, OK, OK, OK, OK})
			g1, g2, ta, tb := 1, 2, 3, 4

			// T_a and T_b start after G1 ended and before G2 ended, T_a ends
			// before T_b starts, and T_b read the row 1 of G1.
			hist := slices.Clone(ops)
			hist[g2].Ended = hist[tb].Ended
			hist[ta].Invoked = hist[g1].Ended + 1
			b := hist[tb]
			b.Response = &Response{Results: []StepResult{
				{Columns: b.Response.Results[0].Columns, Count: 1, Rows: [][]Value{{i(1), i(20)}}},
				b.Response.Results[1], b.Response.Results[2],
			}}
			hist[tb] = b

			c, err := checkTransactionsMulti(hist, commits, shardOf)
			if err != nil {
				t.Fatal(err)
			}
			lsnG2, lsnTa, lsnTb := c.committed[g2][0], c.committed[ta][0], c.committed[tb][0]
			if shardOf[lsnTa] != shardOf[lsnTb] || lsnG2 >= lsnTa || lsnTa >= lsnTb {
				t.Fatalf("the commits are G2 %d, T_a %d on %s, T_b %d on %s; want G2, T_a, T_b in this order, T_a and T_b on one shard", lsnG2, lsnTa, shardOf[lsnTa], lsnTb, shardOf[lsnTb])
			}
			got := slices.ContainsFunc(c.violations, func(v Violation) bool { return v.Invariant == "TX-3" })
			if got != tc.violation || !tc.violation && len(c.violations) > 0 {
				t.Fatalf("TX-3 reported: %t, want %t; violations: %v", got, tc.violation, c.violations)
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
	i := Int64Value
	step := func(sql string, params ...Value) Step { return Step{SQL: sql, Params: params} }
	for _, dc := range []struct {
		name  string
		reads []Step
	}{
		{"D reads a row of sh_cfg", []Step{step("SELECT k, v FROM sh_cfg WHERE k = $p1", i(0))}},
		{"D reads no SHARED table", nil},
	} {
		t.Run(dc.name, func(t *testing.T) {
			reqs := []txOp{
				{method: MethodExecuteTx, key: ddlMarkerKey(1), steps: []Step{
					{SQL: createTenantType},
					{SQL: createMarkerTable},
					{SQL: createTenantMarkerTable},
					{SQL: "CREATE TABLE sh_cfg (k INT64, v INT64, PRIMARY KEY (k)) SHARED"},
					{SQL: "CREATE TABLE tn_sh_out (g h_tenant, k INT64, seen_v INT64, PRIMARY KEY (k)) TENANT KEY (g)"},
				}},
				{method: MethodExecuteTx, minLatestCatalog: true, steps: []Step{
					step("INSERT INTO sh_cfg (k, v) VALUES ($p1, $p2), ($p3, $p4)", i(0), i(10), i(1), i(20)),
					markerStep(2),
				}},
				{method: MethodExecuteTx, minLatestCatalog: true, steps: []Step{
					step("UPDATE sh_cfg SET v = $p1 WHERE k = $p2", i(21), i(1)),
					markerStep(3),
				}},
				{method: MethodExecuteTx, tenant: "ta", key: "key-d", minLatestCatalog: true, steps: append(slices.Clone(dc.reads),
					step("INSERT INTO tn_sh_out (k, seen_v) VALUES ($p1, $p2)", i(1), i(10)),
					markerStepIn("ta", 4),
				)},
				{method: MethodExecuteTx, tenant: "ta", minLatestCatalog: true, steps: []Step{
					step("SELECT k, seen_v FROM tn_sh_out WHERE k = $p1", i(1)),
					step("SELECT k, v FROM sh_cfg WHERE k = $p1", i(1)),
					step("INSERT INTO tn_sh_out (k, seen_v) VALUES ($p1, $p2)", i(2), i(20)),
					markerStepIn("ta", 5),
				}},
			}
			ops, commits, shardOf, _, _, _ := runMultiScript(t, reqs, []Outcome{OK, OK, OK, OK, OK})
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
					sendA.Outcome, sendA.Response, sendA.Cut, sendA.Error = Unknown, nil, true, "the client cut its connection"
					sendA.Invoked, sendA.Ended = ops[g1].Ended, -1
					hist := slices.Insert(slices.Clone(ops), a, sendA)
					if !tc.bKnown {
						hist[b].Outcome, hist[b].Response, hist[b].Cut, hist[b].Error = Unknown, nil, true, "the client cut its connection"
					}
					if hist[b].Invoked <= hist[g2].Ended {
						t.Fatalf("B starts at %d, before G2 ends at %d", hist[b].Invoked, hist[g2].Ended)
					}
					hist[d2].Invoked = hist[g1].Ended
					r := hist[d2].Response.Results
					hist[d2].Response = &Response{Results: []StepResult{r[0], {Columns: r[1].Columns, Count: 1, Rows: [][]Value{{i(1), i(20)}}}, r[2], r[3]}}

					c, err := checkTransactionsMulti(hist, commits, shardOf)
					if err != nil {
						t.Fatal(err)
					}
					got := slices.ContainsFunc(c.violations, func(v Violation) bool { return v.Invariant == "TX-3" })
					if got != tc.violation || !tc.violation && len(c.violations) > 0 {
						t.Fatalf("TX-3 reported: %t, want %t; violations: %v", got, tc.violation, c.violations)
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
	i := Int64Value
	step := func(sql string, params ...Value) Step { return Step{SQL: sql, Params: params} }
	for _, dc := range []struct {
		name  string
		reads []Step
	}{
		{"D reads a row of sh_cfg", []Step{step("SELECT k, v FROM sh_cfg WHERE k = $p1", i(0))}},
		{"D reads no SHARED table", nil},
	} {
		t.Run(dc.name, func(t *testing.T) {
			d := txOp{method: MethodExecuteTx, tenant: "ta", key: "key-d", minLatestCatalog: true, steps: append(slices.Clone(dc.reads),
				step("INSERT INTO tn_sh_out (k, seen_v) VALUES ($p1, $p2)", i(1), i(10)),
				markerStepIn("ta", 4),
			)}
			reqs := []txOp{
				{method: MethodExecuteTx, key: ddlMarkerKey(1), steps: []Step{
					{SQL: createTenantType},
					{SQL: createMarkerTable},
					{SQL: createTenantMarkerTable},
					{SQL: "CREATE TABLE sh_cfg (k INT64, v INT64, PRIMARY KEY (k)) SHARED"},
					{SQL: "CREATE TABLE tn_sh_out (g h_tenant, k INT64, seen_v INT64, PRIMARY KEY (k)) TENANT KEY (g)"},
				}},
				{method: MethodExecuteTx, minLatestCatalog: true, steps: []Step{
					step("INSERT INTO sh_cfg (k, v) VALUES ($p1, $p2), ($p3, $p4)", i(0), i(10), i(1), i(20)),
					markerStep(2),
				}},
				{method: MethodExecuteTx, minLatestCatalog: true, steps: []Step{
					step("UPDATE sh_cfg SET v = $p1 WHERE k = $p2", i(21), i(1)),
					markerStep(3),
				}},
				d,
				{method: MethodExecuteTx, tenant: "ta", minLatestCatalog: true, steps: []Step{
					step("SELECT k, seen_v FROM tn_sh_out WHERE k = $p1", i(1)),
					step("SELECT k, v FROM sh_cfg WHERE k = $p1", i(1)),
					step("INSERT INTO tn_sh_out (k, seen_v) VALUES ($p1, $p2)", i(2), i(20)),
					markerStepIn("ta", 5),
				}},
				{method: MethodExecuteTx, tenant: "ta", minLatestCatalog: true, steps: []Step{
					{SQL: "PURGE TENANT"},
					markerStepIn("ta", 6),
				}},
				d,
			}
			ops, commits, shardOf, _, _, _ := runMultiScript(t, reqs, []Outcome{OK, OK, OK, OK, OK, OK, OK})
			const g1, g2, a, d2, p, b = 1, 2, 3, 4, 5, 6
			// The history: ..., G1, A, D2, G2, P, B, with A and D2 starting
			// after G1 ended and before G2 ended, and B after P ended.
			hist := slices.Clone(ops)
			hist[a].Outcome, hist[a].Response, hist[a].Cut, hist[a].Error = Unknown, nil, true, "the client cut its connection"
			hist[a].Invoked, hist[a].Ended = hist[g1].Ended, -1
			if hist[b].Invoked <= hist[p].Ended || hist[p].Invoked <= hist[g2].Ended {
				t.Fatalf("B starts at %d and P at %d, and P ends at %d and G2 at %d", hist[b].Invoked, hist[p].Invoked, hist[p].Ended, hist[g2].Ended)
			}
			hist[d2].Invoked = hist[g1].Ended
			r := hist[d2].Response.Results
			hist[d2].Response = &Response{Results: []StepResult{r[0], {Columns: r[1].Columns, Count: 1, Rows: [][]Value{{i(1), i(20)}}}, r[2], r[3]}}

			c, err := checkTransactionsMulti(hist, commits, shardOf)
			if err != nil {
				t.Fatal(err)
			}
			if len(c.violations) > 0 {
				t.Fatalf("violations: %v", c.violations)
			}
			if got := len(c.committed[b]); got != 2 {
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
	i := Int64Value
	step := func(sql string, params ...Value) Step { return Step{SQL: sql, Params: params} }
	const updates = 9
	reqs := []txOp{
		{method: MethodExecuteTx, key: ddlMarkerKey(1), steps: []Step{
			{SQL: createTenantType},
			{SQL: createMarkerTable},
			{SQL: createTenantMarkerTable},
			{SQL: "CREATE TABLE sh_cfg (k INT64, v INT64, PRIMARY KEY (k)) SHARED"},
			{SQL: "CREATE TABLE tn_sh_out (g h_tenant, k INT64, seen_v INT64, PRIMARY KEY (k)) TENANT KEY (g)"},
		}},
		{method: MethodExecuteTx, minLatestCatalog: true, steps: []Step{
			step("INSERT INTO sh_cfg (k, v) VALUES ($p1, $p2), ($p3, $p4)", i(0), i(0), i(1), i(20)),
			markerStep(2),
		}},
		{method: MethodExecuteTx, minLatestCatalog: true, steps: []Step{
			step("UPDATE sh_cfg SET v = $p1 WHERE k = $p2", i(21), i(1)),
			markerStep(3),
		}},
	}
	for u := range updates {
		reqs = append(reqs, txOp{method: MethodExecuteTx, minLatestCatalog: true, steps: []Step{
			step("UPDATE sh_cfg SET v = $p1 WHERE k = $p2", i(int64(u+1)), i(0)),
			markerStep(int64(4 + u)),
		}})
	}
	reqs = append(reqs,
		txOp{method: MethodExecuteTx, tenant: "ta", minLatestCatalog: true, steps: []Step{
			step("SELECT k, v FROM sh_cfg WHERE k = $p1", i(1)),
			step("INSERT INTO tn_sh_out (k, seen_v) VALUES ($p1, $p2)", i(1), i(21)),
			markerStepIn("ta", 100),
		}},
		txOp{method: MethodExecuteTx, tenant: "ta", minLatestCatalog: true, steps: []Step{
			step("SELECT k, seen_v FROM tn_sh_out WHERE k = $p1", i(1)),
			step("SELECT k, v FROM sh_cfg WHERE k = $p1", i(0)),
			step("SELECT k, v FROM sh_cfg WHERE k = $p1", i(1)),
			step("INSERT INTO tn_sh_out (k, seen_v) VALUES ($p1, $p2)", i(2), i(0)),
			markerStepIn("ta", 101),
		}},
	)
	want := make([]Outcome, len(reqs))
	for k := range want {
		want[k] = OK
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
			hist[d2].Response = &Response{Results: []StepResult{
				r[0],
				{Columns: r[1].Columns, Count: 1, Rows: [][]Value{{i(0), i(0)}}},
				{Columns: r[2].Columns, Count: 1, Rows: [][]Value{{i(1), i(tc.row1)}}},
				r[3], r[4],
			}}

			c, err := checkTransactionsMulti(hist, commits, shardOf)
			if err != nil {
				t.Fatal(err)
			}
			lsnG2, lsnD := c.committed[g2][0], c.committed[d][0]
			if seen := c.sharedSeen[lsnD]; seen != lsnG2 {
				t.Errorf("the lower bound of D at LSN %d is LSN %d, want G2 at LSN %d", lsnD, seen, lsnG2)
			}
			got := slices.ContainsFunc(c.violations, func(v Violation) bool { return v.Invariant == "TX-3" })
			if got != tc.violation || !tc.violation && len(c.violations) > 0 {
				t.Fatalf("TX-3 reported: %t, want %t; violations: %v", got, tc.violation, c.violations)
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
	i := Int64Value
	step := func(sql string, params ...Value) Step { return Step{SQL: sql, Params: params} }
	for _, h := range []struct {
		name string
		m2   bool
	}{
		{"G updates sh_cfg2", false},
		{"G leaves sh_cfg2, and M2 adds a column to it", true},
	} {
		t.Run(h.name, func(t *testing.T) {
			reqs := []txOp{
				{method: MethodExecuteTx, key: ddlMarkerKey(1), steps: []Step{
					{SQL: createTenantType},
					{SQL: createMarkerTable},
					{SQL: createTenantMarkerTable},
					{SQL: "CREATE TABLE sh_cfg (k INT64, v INT64, PRIMARY KEY (k)) SHARED"},
					{SQL: "CREATE TABLE sh_b (k INT64, v INT64, PRIMARY KEY (k)) SHARED"},
					{SQL: "CREATE TABLE tn_sh_out (g h_tenant, k INT64, seen_v INT64, PRIMARY KEY (k)) TENANT KEY (g)"},
				}},
				{method: MethodExecuteTx, minLatestCatalog: true, steps: []Step{
					step("INSERT INTO sh_cfg (k, v) VALUES ($p1, $p2)", i(1), i(20)),
					step("INSERT INTO sh_b (k, v) VALUES ($p1, $p2)", i(1), i(100)),
					markerStep(2),
				}},
				{method: MethodExecuteTx, key: ddlMarkerKey(3), minLatestCatalog: true, steps: []Step{
					{SQL: "ALTER TABLE sh_cfg RENAME TO sh_cfg2"},
				}},
			}
			g := []Step{step("UPDATE sh_b SET v = $p1 WHERE k = $p2", i(101), i(1)), markerStep(4)}
			if !h.m2 {
				g = slices.Insert(g, 0, step("UPDATE sh_cfg2 SET v = $p1 WHERE k = $p2", i(21), i(1)))
			}
			reqs = append(reqs, txOp{method: MethodExecuteTx, minLatestCatalog: true, steps: g})
			if h.m2 {
				reqs = append(reqs, txOp{method: MethodExecuteTx, key: ddlMarkerKey(5), minLatestCatalog: true, steps: []Step{
					{SQL: "ALTER TABLE sh_cfg2 ADD COLUMN x Nullable(INT64)"},
				}})
			}
			reqs = append(reqs,
				txOp{method: MethodExecuteTx, tenant: "ta", minLatestCatalog: true, steps: []Step{
					step("INSERT INTO tn_sh_out (k, seen_v) SELECT $p1, v FROM sh_cfg2 WHERE k = $p2", i(1), i(1)),
					markerStepIn("ta", 6),
				}},
				txOp{method: MethodExecuteTx, tenant: "ta", minLatestCatalog: true, steps: []Step{
					step("SELECT k, seen_v FROM tn_sh_out WHERE k = $p1", i(1)),
					step("SELECT k, v FROM sh_b WHERE k = $p1", i(1)),
					step("INSERT INTO tn_sh_out (k, seen_v) VALUES ($p1, $p2)", i(2), i(100)),
					markerStepIn("ta", 7),
				}},
			)
			want := make([]Outcome, len(reqs))
			for k := range want {
				want[k] = OK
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
					req.Steps = slices.Clone(req.Steps)
					req.Steps[0].SQL = "INSERT INTO tn_sh_out (k, seen_v) SELECT $p1, v FROM sh_cfg WHERE k = $p2"
					hist[d].Request = &req
					hist[d].Invoked, hist[d2].Invoked = hist[g1].Ended, hist[g1].Ended
					res := hist[d2].Response.Results
					hist[d2].Response = &Response{Results: []StepResult{res[0], {Columns: res[1].Columns, Count: 1, Rows: [][]Value{{i(1), i(tc.b)}}}, res[2], res[3]}}

					c, err := checkTransactionsMulti(hist, commits, shardOf)
					if err != nil {
						t.Fatal(err)
					}
					lsnLast, lsnD := c.committed[last][0], c.committed[d][0]
					if c.boundSteps[lsnD] == nil {
						t.Fatalf("D at LSN %d passed without the name after R", lsnD)
					}
					if seen := c.sharedSeen[lsnD]; seen != lsnLast {
						t.Errorf("the lower bound of D at LSN %d is LSN %d, want LSN %d", lsnD, seen, lsnLast)
					}
					got := slices.ContainsFunc(c.violations, func(v Violation) bool { return v.Invariant == "TX-3" })
					if got != tc.violation || !tc.violation && len(c.violations) > 0 {
						t.Fatalf("TX-3 reported: %t, want %t; violations: %v", got, tc.violation, c.violations)
					}
				})
			}
		})
	}
}

// ADD COLUMN and SET DATA TYPE of a type that no column can have,
// Nullable(Array) or Nullable(Map) or a Struct with a field of such a type,
// fail with INVALID_REQUEST in the model of the shape of a table.
func TestTableShapeRefusesATypeThatNoColumnCanHave(t *testing.T) {
	for _, sql := range []string{
		"ALTER TABLE t ADD COLUMN c Nullable(Array(INT64))",
		"ALTER TABLE t ADD COLUMN c Nullable(Map(STRING, INT64))",
		"ALTER TABLE t ADD COLUMN c Struct(x Nullable(Array(INT64)))",
		"ALTER TABLE t ALTER COLUMN a SET DATA TYPE Nullable(Array(INT64))",
		"ALTER TABLE t ALTER COLUMN a SET DATA TYPE Nullable(Map(STRING, INT64))",
	} {
		sh := &tableShape{
			columns: []shapeColumn{
				{id: 1, name: "id", typ: sigOf(types.Of(types.Int64))},
				{id: 2, name: "a", typ: sigOf(typestest.Must(types.ArrayOf(types.Of(types.Int64))))},
			},
			pk:        []catalog.ColumnID{1},
			maxColumn: 2,
		}
		p, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatal(perr)
		}
		err := sh.alter(p.Statement.(*syntax.AlterTable), alterOrigin, nil, nil)
		if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.InvalidRequest {
			t.Errorf("%s: the model gives %v, want INVALID_REQUEST", sql, err)
		}
	}
}
