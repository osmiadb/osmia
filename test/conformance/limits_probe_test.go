package conformance

import (
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// sqlRepeatQuery returns a self-contained SQL query (using WITH CTEs and ||)
// that produces a single-column single-row STRING of n copies of ASCII byte ch
// entirely server-side without shipping large payloads over the wire.
func sqlRepeatQuery(ch byte, n int) string {
	if n <= 0 {
		return "SELECT ''"
	}
	if n <= 256 {
		return "SELECT '" + strings.Repeat(string(ch), n) + "'"
	}
	const (
		oneMiB  = 1 << 20
		fourMiB = 4 << 20
	)
	base := strings.Repeat(string(ch), 256)
	var parts []string
	rem := n
	for rem >= fourMiB {
		parts = append(parts, "s4")
		rem -= fourMiB
	}
	for rem >= oneMiB {
		parts = append(parts, "s1")
		rem -= oneMiB
	}
	if rem > 0 {
		parts = append(parts, fmt.Sprintf("substring(s1, 1, %d)", rem))
	}
	return "WITH " +
		"c0 AS (SELECT '" + base + "' AS s), " +
		"c1 AS (SELECT s||s||s||s||s||s||s||s||s||s||s||s||s||s||s||s AS s FROM c0), " +
		"c2 AS (SELECT s||s||s||s||s||s||s||s||s||s||s||s||s||s||s||s AS s FROM c1), " +
		"c3 AS (SELECT s||s||s||s||s||s||s||s||s||s||s||s||s||s||s||s AS s1 FROM c2), " +
		"c4 AS (SELECT s1, s1||s1||s1||s1 AS s4 FROM c3) " +
		"SELECT " + strings.Join(parts, "||") + " FROM c4"
}

// sqlRepeatInsert returns an INSERT INTO table (idCol, bodyCol) SELECT id, <repeat>
// statement that constructs the body string server-side.
func sqlRepeatInsert(table, idCol, bodyCol string, id int64, ch byte, n int) string {
	q := sqlRepeatQuery(ch, n)
	const sel = "SELECT "
	idx := strings.LastIndex(q, sel)
	return fmt.Sprintf("INSERT INTO %s (%s, %s) %s%d, %s", table, idCol, bodyCol, q[:idx+len(sel)], id, q[idx+len(sel):])
}

// probeMaxSize returns the largest n in [lo, hi] for which ok(n) is true,
// assuming ok is monotonically non-increasing. It fails t if ok(lo) is false
// or ok(hi) is true.
func probeMaxSize(t *testing.T, what string, lo, hi int, ok func(n int) bool) int {
	t.Helper()
	if !ok(lo) {
		t.Fatalf("%s: lower bound %d failed, want accepted", what, lo)
	}
	if ok(hi) {
		t.Fatalf("%s: upper bound %d succeeded, want rejected", what, hi)
	}
	for lo+1 < hi {
		mid := lo + (hi-lo)/2
		if ok(mid) {
			lo = mid
		} else {
			hi = mid
		}
	}
	return lo
}

// queryOKNotRecorded runs sql with params via Query without recording an
// outcome, returning whether the query succeeded.
func (c *client) queryOKNotRecorded(t *testing.T, sql string, params ...*osmiav1.Value) bool {
	t.Helper()
	stream, err := c.db.Query(t.Context(), &osmiav1.QueryRequest{Sql: sql, Params: paramsOf(params...)})
	if err != nil {
		return false
	}
	for {
		_, err := stream.Receive()
		if errors.Is(err, io.EOF) {
			return stream.Close() == nil
		}
		if err != nil {
			_ = stream.Close()
			return false
		}
	}
}

// maxComputedStrBytes probes the exact maximum STRING byte length accepted by
// the 32 MiB computed_value limit using server-side || concatenation.
func maxComputedStrBytes(t *testing.T, cl *client) int {
	t.Helper()
	return probeMaxSize(t, "computed_value string bytes", computedMaxBytes-256, computedMaxBytes, func(n int) bool {
		return cl.queryOKNotRecorded(t, "SELECT byte_length(("+sqlRepeatQuery('a', n)+"))")
	})
}

// tableSizeBytes returns size_bytes for table from system.table_stats without
// recording an outcome.
func tableSizeBytes(t *testing.T, cl *client, table string) int {
	t.Helper()
	rows := cl.queryNotRecorded(t, "", "SELECT size_bytes FROM system.table_stats WHERE table_name = $p1", stringValue(table))
	if len(rows) != 1 || len(rows[0].GetValues()) != 1 {
		t.Fatalf("system.table_stats for %q returned %d rows, want 1", table, len(rows))
	}
	return int(rows[0].GetValues()[0].GetUint64Value())
}

// allShardIDs returns the sorted shard_id labels exposed by osmia_shard_epoch.
func allShardIDs(t *testing.T, s *osmiaServer) []string {
	t.Helper()
	families := endpointsScrape(t, s)
	var ids []string
	for _, m := range families["osmia_shard_epoch"].GetMetric() {
		if id := endpointsLabels(m)["shard_id"]; id != "" {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	if len(ids) == 0 {
		t.Fatal("osmia_shard_epoch exposed no shard_id labels")
	}
	return ids
}

// catalogSyncLags returns osmia_catalog_sync_lag_versions by shard_id.
func catalogSyncLags(t *testing.T, s *osmiaServer) map[string]float64 {
	t.Helper()
	families := endpointsScrape(t, s)
	out := map[string]float64{}
	for _, m := range families["osmia_catalog_sync_lag_versions"].GetMetric() {
		if id := endpointsLabels(m)["shard_id"]; id != "" {
			out[id] = m.GetGauge().GetValue()
		}
	}
	return out
}

// probeDistinctTenants finds want tenant IDs that map to distinct Data Shards
// on server s using only black-box RPCs and /metrics (osmia_catalog_sync_lag_versions).
// It creates and drops a temporary probe table so caller schemas stay clean.
func probeDistinctTenants(t *testing.T, s *osmiaServer, cl *client, want int) []string {
	t.Helper()
	tenants, _ := probeDistinctTenantsWithShards(t, s, cl, want)
	return tenants
}

// probeDistinctTenantsWithShards is like probeDistinctTenants and also returns
// the shard_id observed for each tenant.
func probeDistinctTenantsWithShards(t *testing.T, s *osmiaServer, cl *client, want int) ([]string, []string) {
	t.Helper()
	if _, err := cl.rawTx(t.Context(), sqlBatch("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING", "CREATE TABLE _shard_probe (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)")); err != nil {
		t.Fatalf("create _shard_probe: %v", err)
	}
	defer func() {
		_, _ = cl.rawTx(t.Context(), sqlBatch("DROP TABLE _shard_probe"))
	}()
	lags := catalogSyncLags(t, s)
	seen := map[string]bool{}
	for id, lag := range lags {
		if lag == 0 {
			seen[id] = true
		}
	}
	var out, shards []string
	for i := range 500 {
		cand := fmt.Sprintf("conf-tenant-%03d", i)
		_ = cl.queryNotRecorded(t, cand, "SELECT id FROM _shard_probe")
		after := catalogSyncLags(t, s)
		for id, lag := range after {
			if lag == 0 && !seen[id] {
				seen[id] = true
				out = append(out, cand)
				shards = append(shards, id)
				if len(out) == want {
					return out, shards
				}
				break
			}
		}
	}
	t.Fatalf("could not discover %d tenants on distinct data shards (found %d)", want, len(out))
	return nil, nil
}

// probeSameShardTenants finds want tenant IDs that map to the same Data Shard
// on server s using only black-box RPCs and /metrics.
func probeSameShardTenants(t *testing.T, s *osmiaServer, cl *client, want int) []string {
	t.Helper()
	if _, err := cl.rawTx(t.Context(), sqlBatch("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING", "CREATE TABLE _same_shard_probe (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)")); err != nil {
		t.Fatalf("create _same_shard_probe: %v", err)
	}
	defer func() {
		_, _ = cl.rawTx(t.Context(), sqlBatch("DROP TABLE _same_shard_probe"))
	}()
	byShard := map[string][]string{}
	for i := range 500 {
		if i > 0 {
			// Advance Meta catalog version so every data shard starts with lag > 0.
			ddl := fmt.Sprintf("ALTER TABLE _same_shard_probe ADD COLUMN c%d Nullable(INT64)", i)
			if _, err := cl.rawTx(t.Context(), sqlBatch(ddl)); err != nil {
				t.Fatalf("advance catalog version for shard probe: %v", err)
			}
		}
		cand := fmt.Sprintf("erasure-tenant-%03d", i)
		_ = cl.queryNotRecorded(t, cand, "SELECT id FROM _same_shard_probe")
		var matched string
		for id, lag := range catalogSyncLags(t, s) {
			if lag == 0 && id != "global" {
				matched = id
				break
			}
		}
		if matched == "" {
			t.Fatalf("tenant %q did not sync any data shard", cand)
		}
		byShard[matched] = append(byShard[matched], cand)
		if len(byShard[matched]) == want {
			return byShard[matched]
		}
	}
	t.Fatalf("found no %d tenants on one Data Shard", want)
	return nil
}
