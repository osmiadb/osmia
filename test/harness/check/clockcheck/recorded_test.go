package clockcheck

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// The window of a request that the history does not hold spans an advance of
// the monotonic clock that its events bound, and no shorter time.
func TestCanSnapshotExpireRecorded(t *testing.T) {
	for _, tc := range []struct {
		advance time.Duration
		want    bool
	}{{4 * time.Minute, false}, {MaxSnapshotAge, true}} {
		lives := []workload.LifeClock{{
			MonoElapsed: time.Second,
			Moves:       []workload.ClockMove{{Kind: workload.ClockAdvance{By: tc.advance}, BeforeEvents: 1, AfterEvents: opt.Some(1)}},
		}}
		events := []workload.EventTiming{{Mono: 0}, {Mono: time.Millisecond}}
		if got := CanSnapshotExpireRecorded(lives, events, 0, 1, 1); got != tc.want {
			t.Errorf("a request across an advance of %s: got %t, want %t", tc.advance, got, tc.want)
		}
		if CanSnapshotExpireRecorded(lives, events, 0, 2, 2) {
			t.Errorf("a request sent after an advance of %s can expire", tc.advance)
		}
	}
}
