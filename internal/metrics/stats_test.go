package metrics

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
)

func TestObserveStatementStats(t *testing.T) {
	r, err := NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatal(err)
	}
	ObserveStatementStats(r, func() []StatementStats {
		return []StatementStats{
			{ShardID: ids.ShardID("meta"), PeriodPairs: 12, Bytes: 4096},
			{ShardID: ids.ShardID("shard_3"), PeriodPairs: 5000, Bytes: 128 << 20},
		}
	})
	rec := httptest.NewRecorder()
	r.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	body := rec.Body.String()
	for _, want := range []string{
		`osmia_statement_stats_period_pairs{shard_id="meta"} 12`,
		`osmia_statement_stats_period_pairs{shard_id="shard_3"} 5000`,
		`osmia_statement_stats_bytes{shard_id="meta"} 4096`,
		`osmia_statement_stats_bytes{shard_id="shard_3"} 1.34217728e+08`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics output missing %q\nbody:\n%s", want, body)
		}
	}
	if strings.Contains(body, `shard_id="shard_1"`) {
		t.Errorf("metrics output unexpectedly included non-reported shard_1:\n%s", body)
	}
}
