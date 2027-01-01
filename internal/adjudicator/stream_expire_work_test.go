package adjudicator

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

func TestWorkStreamExpireFlatUnderConcurrentEmits(t *testing.T) {
	sizes := workmeter.Sizes{Small: 500, Large: 1500}
	const maxAgeMicros ids.DurationMicros = 10_000_000
	lim := commitrequest.StreamLimits{MaxAge: opt.Some(maxAgeMicros)}

	visibleCount := func(t *testing.T, e *streamEnv, streamID ids.ObjectID) uint64 {
		t.Helper()
		view, err := e.cs.readState(t.Context(), e.j.last)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if cerr := view.Close(); cerr != nil {
				t.Error(cerr)
			}
		}()
		val, err := view.Get(streamkey.StreamShardStatsKey(streamID))
		if err != nil {
			t.Fatal(err)
		}
		raw, ok := val.Get()
		if !ok {
			return 0
		}
		st, err := streamkey.DecodeStreamShardStats(raw)
		if err != nil {
			t.Fatal(err)
		}
		return st.VisibleCount
	}

	runScenario := func(t *testing.T, warm bool, concurrentEmits int) uint64 {
		t.Helper()
		// Explicit 16 MiB budget keeps windowLog active under osmiatest too.
		e := newStreamEnv(maxStreamCacheBytes)
		// Space 200 events 1ms apart (t0 .. t0+199ms) so advancing past 10s
		// expires one event per ms while leaving an incomplete 64-entry prefix.
		for range 200 {
			e.mustCommit(t, e.emit(1, "tenant-a", 16, lim))
			e.clk.add(time.Millisecond)
		}
		// Jump to t0 + 10s + 500us so event #0 is expired while #1..#199 stay.
		e.clk.add(10*time.Second + 500*time.Microsecond - 200*time.Millisecond)

		var ir *interleaveReads
		if warm {
			// Warm shard stats, ages, tenant stats, byVisible, and bySeq by
			// expiring event #0.
			e.mustCommit(t, commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: maxAgeMicros})
			if got := visibleCount(t, e, 1); got != 199 {
				t.Fatalf("after warm expire VisibleCount = %d, want 199", got)
			}
			for range concurrentEmits {
				e.mustCommit(t, e.emit(1, "tenant-a", 16, lim))
			}
			// Advance 1ms so the measured StreamExpire expires event #1.
			e.clk.add(time.Millisecond)
			ir = &interleaveReads{cs: e.cs, remaining: 0}
		} else {
			e.a.streams.cache.Reset(e.j.last)
			// Interleave one emit to an unrelated stream (without MaxAge) on
			// every outer readState scan so c.last advances without warming
			// StreamShardAgeSpan(1) or conflicting on StreamShardStatsKey(1).
			ir = &interleaveReads{
				cs:        e.cs,
				remaining: concurrentEmits,
				commitFn: func() error {
					_, err := e.commitOps(t, e.emit(99, "other", 16, commitrequest.StreamLimits{}))
					return err
				},
			}
		}
		before := visibleCount(t, e, 1)
		orig := e.a.readState
		e.a.readState = ir.readState
		defer func() { e.a.readState = orig }()

		ans, err := e.commitOps(t, commitrequest.StreamExpire{Stream: 1, MaxAgeMicros: maxAgeMicros})
		if err != nil || ans.Kind != commitrequest.Committed {
			t.Fatalf("StreamExpire = (%+v, %v), want Committed", ans, err)
		}
		if after := visibleCount(t, e, 1); after != before-1 {
			t.Fatalf("StreamExpire VisibleCount %d -> %d, want %d (must expire 1 event)", before, after, before-1)
		}
		got := uint64(ir.outer)
		if warm && got != 0 {
			t.Fatalf("warm StreamExpire performed %d readState scans, want 0", got)
		}
		if !warm && ir.commits != ir.outer {
			t.Fatalf("cold StreamExpire interleaved %d commits across %d scans, want 1 per scan", ir.commits, ir.outer)
		}
		return got
	}

	t.Run("cold", func(t *testing.T) {
		workmeter.Check(t, "cold StreamExpire readState scans", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
			got := runScenario(t, false, n)
			if got != 4 {
				t.Fatalf("cold StreamExpire performed %d readState scans, want 4", got)
			}
			return got
		})
	})
	t.Run("warm", func(t *testing.T) {
		workmeter.Check(t, "warm StreamExpire readState scans", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
			return runScenario(t, true, n)
		})
	})
}
