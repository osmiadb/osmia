package harness

import (
	"testing"

	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func TestTTLSkipReasonsMatchMetricsClosedSet(t *testing.T) {
	modeled := sqlmodel.AllTTLSkipReasons()
	if len(modeled) == 0 {
		t.Fatal("AllTTLSkipReasons returned empty slice")
	}
	for _, r := range modeled {
		if !r.Valid() {
			t.Errorf("sqlmodel.TTLSkipReason %q is not Valid()", r)
		}
		if !metrics.TableTTLSkipReason(r).Valid() {
			t.Errorf("sqlmodel.TTLSkipReason %q is not a valid metrics.TableTTLSkipReason", r)
		}
	}
}
