package adjudicator

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

func TestWorkStreamExpireFlatUnderConcurrentEmits(t *testing.T) {
	sizes := workmeter.Sizes{Small: 500, Large: 1500}
	lim := commitrequest.StreamLimits{MaxAge: opt.Some[ids.DurationMicros](10_000_000)}

	runScenario := func(t *testing.T, warm bool, concurrentEmits int) uint64 {
		t.Helper()
		// Explicit 16 MiB budget keeps windowLog active under osmiatest too.
		e := newStreamEnv(maxStreamCacheBytes)
		for range 200 {
			e.mustCommit(t, e.emit(1, "tenant-a", 16, lim))
			e.clk.add(time.Microsecond)
		}
		if warm {
			// Ensure age and byVisible windows are warm before concurrent emits.
			e.mustCommit(t, commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: 10_000_000})
		} else {
			e.a.streams.cache.Reset(e.j.last)
		}
		// Advance past 1 event's max_age or stay under max_age; warm mode must
		// issue 0 readState scans even while concurrent tail EMITs arrive.
		ir := &interleaveReads{
			cs:        e.cs,
			remaining: concurrentEmits,
			commitFn: func() error {
				for range concurrentEmits {
					if _, err := e.commitOps(t, e.emit(1, "tenant-a", 16, lim)); err != nil {
						return err
					}
				}
				return nil
			},
		}
		if !warm {
			ir.remaining = 1
		} else {
			ir.remaining = 0
			for range concurrentEmits {
				e.mustCommit(t, e.emit(1, "tenant-a", 16, lim))
			}
		}
		orig := e.a.readState
		e.a.readState = ir.readState
		defer func() { e.a.readState = orig }()

		e.clk.add(time.Second)
		ans, err := e.commitOps(t, commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: 10_000_000})
		if err != nil || ans.Kind != commitrequest.Committed {
			t.Fatalf("StreamExpire = (%+v, %v), want Committed", ans, err)
		}
		got := uint64(ir.outer)
		if warm && got != 0 {
			t.Fatalf("warm StreamExpire performed %d readState scans, want 0", got)
		}
		if !warm && got == 0 {
			t.Fatal("cold StreamExpire performed 0 readState scans, want > 0")
		}
		return got
	}

	t.Run("cold", func(t *testing.T) {
		workmeter.Check(t, "cold StreamExpire readState scans", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
			return runScenario(t, false, n)
		})
	})
	t.Run("warm", func(t *testing.T) {
		workmeter.Check(t, "warm StreamExpire readState scans", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
			return runScenario(t, true, n)
		})
	})
}
