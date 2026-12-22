package queryprocessor

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// crossFenceEnv is a multiEnv with the TENANT KEY table items and the
// Stream tev of the tenant type tk_string, and the table notes of the
// tenant type tk_other, whose column ref names a tenant of tk_string. Each
// of the tenants live, one on each Data Shard, has two rows of items, and a
// visible and a scheduled event of tev. The tenant fenced on shard_3 has them too,
// and is fenced, and so is the tenant empty, which has no row and no
// event. The env and its reference processor hold the same data and the
// same fences, each with a fence ID of its own.
type crossFenceEnv struct {
	*multiEnv
	t             *testing.T
	live          []string
	fenced, empty string
	// noteOf holds the ID of the row of notes whose ref is each tenant.
	noteOf map[string]int64
}

func newCrossFenceEnv(t *testing.T) *crossFenceEnv {
	e := &crossFenceEnv{multiEnv: newMultiEnv(t), t: t, empty: "tn_zzzz", noteOf: map[string]int64{}}
	e.ddl(step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"), step("CREATE TENANT TYPE IF NOT EXISTS tk_other AS STRING"),
		step("CREATE TABLE items (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		step("CREATE TABLE notes (ot tk_other, id INT64, ref tk_string, PRIMARY KEY (id)) TENANT KEY (ot)"),
		step("CREATE STREAM tev (tn tk_string, n INT64) TENANT KEY (tn)"))
	byShard := tenantsAcrossAllDataShards(e.router.placement, tkStringID(t, e.query), 1)
	var all []string
	for _, sid := range shardmap.DefaultDataShardIDs() {
		all = append(all, byShard[sid][0])
	}
	e.fenced = byShard["shard_3"][0]
	for i, tn := range all {
		n := int64(i + 1)
		e.execTenant(tn,
			step("INSERT INTO items (id, v) VALUES ($p1, $p2), ($p3, $p2)", types.Int64Value(10*n), types.Int64Value(n), types.Int64Value(10*n+1)),
			step("EMIT INTO tev (n) VALUES ($p1)", types.Int64Value(n)),
			step("EMIT INTO tev (n) VALUES ($p1) VISIBLE AFTER INTERVAL '1 hour'", types.Int64Value(-n)))
		if tn != e.fenced {
			e.live = append(e.live, tn)
		}
	}
	e.tenantType = "tk_other"
	for i, tn := range append(slices.Clone(all), e.empty) {
		e.noteOf[tn] = int64(i + 1)
		e.execTenant("o", step("INSERT INTO notes (id, ref) VALUES ($p1, $p2)", types.Int64Value(int64(i+1)), types.StringValue(tn)))
	}
	e.tenantType = "tk_string"
	e.fence(e.fenced, testFenceToken(t, 1))
	e.fence(e.empty, testFenceToken(t, 2))
	return e
}

// fence fences the tenant id of tk_string with the token token, on its
// Data Shard and on the reference processor.
func (e *crossFenceEnv) fence(id string, token fencetoken.Digest) {
	e.t.Helper()
	tn, err := tkString(e.query, id)
	if err != nil {
		e.t.Fatal(err)
	}
	sh, err := e.router.ShardForTenant(tn.TypeID(), id)
	if err != nil {
		e.t.Fatal(err)
	}
	for _, p := range []*Processor{sh.(*instrumentedShard).proc, e.ref} {
		if _, _, err := p.ExecuteBatch(e.t.Context(), Batch{Tenant: tn, Steps: []Step{step("FENCE TENANT")}, Fence: token, Auth: DataBatch(internalcap.MintLoopbackDataTx())}); err != nil {
			e.t.Fatalf("FENCE TENANT of %s: %v", id, err)
		}
	}
}

// fenceIDs returns the fence ID of each fenced tenant that p shows in
// system.tenant_fences, by the tenant.
func fenceIDs(t *testing.T, p *Processor) map[string]string {
	t.Helper()
	res, err := runQueryResult(t.Context(), p, tenant.Key{}, "CROSS TENANT SELECT tenant, fence_id FROM system.tenant_fences")
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	for _, r := range res.Rows {
		out[r[0].AsString()] = r[1].AsUUID().String()
	}
	return out
}

// tenantList returns the tenants ids as a list of string literals of SQL.
func tenantList(ids []string) string {
	quoted := make([]string, len(ids))
	for i, id := range ids {
		quoted[i] = "'" + id + "'"
	}
	return strings.Join(quoted, ", ")
}

// wantFencedQuery fails the test unless the query sql fails with
// TENANT_FENCED on the env and on its reference processor, with the
// tenant type public.tk_string, a tenant of want, and the fence ID of that
// tenant on each.
func (e *crossFenceEnv) wantFencedQuery(sql string, want ...string) {
	e.t.Helper()
	for _, p := range []*Processor{e.query, e.ref} {
		_, err := runQueryResult(e.t.Context(), p, tenant.Key{}, sql)
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != reasons.TenantFenced {
			e.t.Fatalf("%s gave %v, want TENANT_FENCED", sql, err)
		}
		m := metadataOf(e.t, de)
		if m["tenantType"] != "public.tk_string" || !slices.Contains(want, m["tenant"]) || m["fenceId"] != fenceIDs(e.t, p)[m["tenant"]] {
			e.t.Fatalf("%s failed with the metadata %v, want the tenant type public.tk_string, a tenant of %v, and its fence ID %v", sql, m, want, fenceIDs(e.t, p))
		}
	}
}

// A default CROSS TENANT query fails with TENANT_FENCED, with the tenant
// type, the tenant, and the fence ID of a fenced tenant, when the tenants
// that its terms on the tenant column leave hold a fenced tenant: the
// rows of a table, the visible events, and the scheduled events, also of a
// tenant without rows or events. Terms that
// leave the fenced tenants out, a query of another tenant type, a view of
// the namespace system, and EXPLAIN read as they do without the fences.
// A correlated subquery fails for a row whose tenant is fenced alone.
func TestACrossTenantQueryFailsWhenItReadsAFencedTenant(t *testing.T) {
	e := newCrossFenceEnv(t)
	sorted := slices.Sorted(slices.Values(append(slices.Clone(e.live), e.fenced)))
	reads := []string{
		"SELECT tn, id, v FROM items",
		"SELECT tn, n FROM tev",
		"SELECT tn, n FROM scheduled_events(tev)",
	}
	both := []string{e.fenced, e.empty}
	for _, r := range reads {
		e.wantFencedQuery("CROSS TENANT "+r, both...)
		e.wantFencedQuery("CROSS TENANT "+r+" WHERE tn = '"+e.live[0]+"' OR TRUE", both...)
		e.wantFencedQuery("CROSS TENANT "+r+" WHERE tn = '"+e.empty+"'", e.empty)
		e.wantFencedQuery("CROSS TENANT "+r+" WHERE tn >= '"+e.empty+"'", e.empty)
		e.wantFencedQuery("CROSS TENANT "+r+" WHERE tn IN ('"+e.fenced+"', '"+e.live[0]+"')", e.fenced)
		e.wantFencedQuery("CROSS TENANT "+r+" WHERE tn BETWEEN '"+e.fenced+"' AND '"+e.fenced+"'", e.fenced)
		for _, where := range []string{
			"tn IN (" + tenantList(e.live) + ")",
			"tn = '" + e.live[0] + "'",
			"tn IS NOT DISTINCT FROM '" + e.live[1] + "'",
			"has(ARRAY['" + e.live[0] + "', '" + e.live[2] + "'], tn)",
			"tn < '" + e.fenced + "'",
			"tn > '" + e.fenced + "' AND tn < '" + e.empty + "'",
			"tn = '" + e.fenced + "' AND tn = '" + e.live[0] + "'",
		} {
			order := " ORDER BY tn, n"
			if strings.Contains(r, "items") {
				order = " ORDER BY tn, id"
			}
			got := assertSameQuery(t, e.multiEnv, "CROSS TENANT "+r+" WHERE "+where+order)
			for _, row := range got.Rows {
				if id := row[0].AsString(); id == e.fenced || id == e.empty {
					t.Fatalf("CROSS TENANT %s WHERE %s gave the row %v of a fenced tenant", r, where, row)
				}
			}
		}
	}
	if got := assertSameQuery(t, e.multiEnv, "CROSS TENANT SELECT tn, count(*) FROM items WHERE tn < $p1 GROUP BY tn ORDER BY tn", types.StringValue(e.fenced)); len(got.Rows) != slices.Index(sorted, e.fenced) {
		t.Errorf("the tenants before the fenced tenant are %v, want %d", got.Rows, slices.Index(sorted, e.fenced))
	}
	for _, sql := range []string{
		"CROSS TENANT SELECT ot, id, ref FROM notes WHERE ref <> $p1 ORDER BY id",
		"CROSS TENANT SELECT tenant FROM system.tenant_fences WHERE tenant <> $p1 ORDER BY tenant",
		"CROSS TENANT SELECT table_name, tenant FROM system.table_tenants WHERE table_name = 'items' AND tenant <> $p1 ORDER BY tenant",
		"CROSS TENANT SELECT nt.id, (SELECT count(*) FROM items AS i WHERE i.tn = nt.ref) FROM notes AS nt WHERE nt.ref = $p1",
	} {
		assertSameQuery(t, e.multiEnv, sql, types.StringValue(e.live[0]))
	}
	for _, sql := range []string{"EXPLAIN CROSS TENANT SELECT * FROM items", "EXPLAIN CROSS TENANT EXCLUDING FENCED SELECT * FROM scheduled_events(tev)"} {
		if got := assertSameQuery(t, e.multiEnv, sql); len(got.Rows) == 0 {
			t.Errorf("%s gave no row", sql)
		}
	}
	e.wantFencedQuery("CROSS TENANT SELECT tn, count(*), sum(v) FROM items GROUP BY tn", e.fenced, e.empty)
	e.wantFencedQuery("CROSS TENANT SELECT count(*) FROM items WHERE v > 0", e.fenced, e.empty)
	e.wantFencedQuery("CROSS TENANT SELECT n.id, (SELECT count(*) FROM items AS i WHERE i.tn = n.ref) FROM notes AS n", e.fenced, e.empty)
	e.wantFencedQuery(fmt.Sprintf("CROSS TENANT SELECT nt.id FROM notes AS nt WHERE nt.id = %d AND EXISTS (SELECT 1 FROM tev AS s WHERE s.tn = nt.ref)", e.noteOf[e.empty]), e.empty)
}

// CROSS TENANT EXCLUDING FENCED gives the result of a CROSS TENANT query
// that reads the tenants that are not fenced alone: in the rows of a table,
// in a GROUP BY that runs on each Data Shard, and in the visible and the
// scheduled events. A correlated subquery reads no row of a fenced tenant,
// so EXISTS is FALSE and count(*) is 0 for it.
func TestCrossTenantExcludingFencedLeavesTheFencedTenantsOut(t *testing.T) {
	e := newCrossFenceEnv(t)
	live := " IN (" + tenantList(e.live) + ")"
	// Each query reads its tenant column as col, and %s is a term of the
	// top-level AND of its WHERE.
	for _, q := range []struct{ sql, col string }{
		{"SELECT tn, id, v FROM items WHERE %s ORDER BY tn, id", "tn"},
		{"SELECT tn, count(*), sum(v) FROM items WHERE %s GROUP BY tn ORDER BY tn", "tn"},
		{"SELECT count(*), sum(v), min(tn), max(tn) FROM items AS i WHERE %s", "i.tn"},
		{"SELECT tn, n FROM tev WHERE %s ORDER BY tn, n", "tn"},
		{"SELECT tn, n FROM scheduled_events(tev) WHERE %s ORDER BY tn, n", "tn"},
		{"SELECT tn, n FROM tev WHERE %s AND tn IN ('" + e.fenced + "', '" + e.live[3] + "') ORDER BY tn, n", "tn"},
	} {
		want, err := runQueryResult(t.Context(), e.ref, tenant.Key{}, "CROSS TENANT "+fmt.Sprintf(q.sql, q.col+live))
		if err != nil {
			t.Fatalf("the oracle of %s: %v", q.sql, err)
		}
		if len(want.Rows) == 0 {
			t.Fatalf("the oracle of %s gave no row", q.sql)
		}
		excluding := "CROSS TENANT EXCLUDING FENCED " + fmt.Sprintf(q.sql, "TRUE")
		got := assertSameQuery(t, e.multiEnv, excluding)
		if fmt.Sprint(got.Rows) != fmt.Sprint(want.Rows) {
			t.Errorf("%s gave %v, want %v", excluding, got.Rows, want.Rows)
		}
	}
	got := assertSameQuery(t, e.multiEnv, "CROSS TENANT EXCLUDING FENCED SELECT nt.ref, EXISTS (SELECT 1 FROM items AS i WHERE i.tn = nt.ref), (SELECT count(*) FROM items AS i WHERE i.tn = nt.ref), (SELECT count(*) FROM tev AS s WHERE s.tn = nt.ref) FROM notes AS nt ORDER BY nt.id")
	for _, row := range got.Rows {
		ref := row[0].AsString()
		fenced := ref == e.fenced || ref == e.empty
		wantRows := int64(2)
		if fenced {
			wantRows = 0
		}
		if row[1].AsBool() == fenced || row[2].AsInt64() != wantRows || row[3].AsInt64() != wantRows/2 {
			t.Errorf("the subqueries of the tenant %s gave %v, want EXISTS %v and the counts %d and %d", ref, row, !fenced, wantRows, wantRows/2)
		}
	}
}
