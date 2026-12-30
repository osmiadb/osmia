//go:build osmiatest

package internalcap

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func TestLoopbackMintersWorkAtAnyWallClockTime(t *testing.T) {
	for _, tc := range []struct {
		name string
		at   time.Time
	}{
		{"epoch_1970", time.Date(1970, time.January, 1, 0, 0, 0, 0, time.UTC)},
		{"year_2200", time.Date(2200, time.January, 1, 0, 0, 0, 0, time.UTC)},
		{"year_9999", time.Date(9999, time.December, 31, 23, 59, 59, 0, time.UTC)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer testport.SetOSClock(tc.at)()
			for _, m := range []struct {
				name string
				err  error
			}{
				{"CatalogTx", MintLoopbackCatalogTx().Check()},
				{"DataTx", MintLoopbackDataTx().Check()},
				{"Query", MintLoopbackQuery().Check()},
				{"Consume", MintLoopbackConsume().Check()},
				{"Extend", MintLoopbackExtend().Check()},
				{"Control", MintLoopbackControl().Check()},
				{"Clone", MintLoopbackClone().Check()},
				{"Job", MintLoopbackJob().Check()},
				{"Metrics", MintLoopbackMetrics().Check()},
				{"TestService", MintLoopbackTestService().Check()},
			} {
				if m.err != nil {
					t.Errorf("MintLoopback%s at %s failed Check: %v", m.name, tc.at, m.err)
				}
			}
		})
	}
}
