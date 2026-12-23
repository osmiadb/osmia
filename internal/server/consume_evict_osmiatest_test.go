//go:build osmiatest

package server

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func TestSendEvictBeforeEndSendWithShiftedOSClock(t *testing.T) {
	for _, tc := range []struct {
		name string
		at   time.Time
	}{
		{name: "year_2100", at: time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC)},
		{name: "year_1999", at: time.Date(1999, 1, 1, 0, 0, 0, 0, time.UTC)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			restore := testport.HoldOSClock(tc.at)
			defer restore()
			runSendEvictBeforeEndSendPreservesUnauthenticated(t)
		})
	}
}
