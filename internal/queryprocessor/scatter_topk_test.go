package queryprocessor

import (
	"fmt"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// A CROSS TENANT query of the first rows of an order, whose Sort runs on
// each Data Shard apart, gives the rows that one store of all the rows
// gives: also rows of several tenants with equal keys, which come in the
// order of the keys of their tenants, and a query whose rows do not hold
// the tenant column, which reads the shards one after the other.
func TestCrossTenantTopRowsGiveTheResultOfOneStore(t *testing.T) {
	e := newMultiEnv(t)
	e.ddl(step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE top (tn tk_string, id INT64, v INT64, s STRING, PRIMARY KEY (id)) TENANT KEY (tn)"))
	byShard := tenantsAcrossAllDataShards(e.router.placement, tkStringID(e.t, e.query), 2)
	for _, sid := range shardmap.DefaultDataShardIDs() {
		for i, tn := range byShard[sid] {
			var values []string
			for id := 1; id <= 40; id++ {
				values = append(values, fmt.Sprintf("(%d, %d, 's%d')", id, (id+i)%5, id%3))
			}
			e.execTenant(tn, step("INSERT INTO top (id, v, s) VALUES "+strings.Join(values, ", ")))
		}
	}
	for _, sql := range []string{
		"CROSS TENANT SELECT tn, id, v FROM top ORDER BY v DESC LIMIT 7",
		"CROSS TENANT SELECT tn, id, v FROM top WHERE v < 3 ORDER BY v, id LIMIT 20",
		"CROSS TENANT SELECT tn, id FROM top WHERE s <> 's1' ORDER BY v DESC, id DESC LIMIT 33",
		"CROSS TENANT SELECT tn, id FROM top ORDER BY id LIMIT 100",
		"CROSS TENANT SELECT tn, v FROM top WHERE id = 7 ORDER BY v LIMIT 3",
		"CROSS TENANT SELECT id, v FROM top ORDER BY v LIMIT 5",
	} {
		assertSameQuery(t, e, sql)
	}
}

// The statement memory of a Sort under LIMIT that runs on each Data Shard
// apart counts the largest rows of all the shards, as one store counts
// them: the query fails at the limit at the same bytes on the Data Shards
// and on one store.
func TestCrossTenantTopRowsFailAtTheLimitOfOneStore(t *testing.T) {
	e := newMultiEnv(t)
	e.ddl(step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE top (tn tk_string, id INT64, v INT64, s STRING, PRIMARY KEY (id)) TENANT KEY (tn)"))
	byShard := tenantsAcrossAllDataShards(e.router.placement, tkStringID(e.t, e.query), 1)
	for n, sid := range shardmap.DefaultDataShardIDs() {
		var values []string
		for id := 1; id <= 30; id++ {
			values = append(values, fmt.Sprintf("(%d, %d, '%s')", id, id%7, strings.Repeat("s", 10*n+id)))
		}
		e.execTenant(byShard[sid][0], step("INSERT INTO top (id, v, s) VALUES "+strings.Join(values, ", ")))
	}
	const sql = "CROSS TENANT SELECT tn, id, s FROM top ORDER BY v DESC LIMIT 9"
	// fails reports whether sql fails on p when its statement may hold
	// free bytes.
	fails := func(p *Processor, free int) bool {
		p.held = account.MemoryMax - free
		_, err := runQueryResult(t.Context(), p, tenant.Key{}, sql)
		return err != nil
	}
	lo, hi := 0, 1<<20
	if !fails(e.ref, lo) || fails(e.ref, hi) {
		t.Fatalf("the query on one store fails with no free byte: %v, and with %d free bytes: %v", fails(e.ref, lo), hi, fails(e.ref, hi))
	}
	for hi-lo > 1 {
		if mid := (lo + hi) / 2; fails(e.ref, mid) {
			lo = mid
		} else {
			hi = mid
		}
	}
	if !fails(e.query, lo) || fails(e.query, hi) {
		t.Errorf("on one store the query needs %d free bytes, and on the Data Shards it fails with %d: %v, and with %d: %v", hi, lo, fails(e.query, lo), hi, fails(e.query, hi))
	}
}
