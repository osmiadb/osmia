package tablettl

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/node/internal/uptime"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

func TestRunnerWaitsOnWaitForWhenDBehindWWithoutSpin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		sc := &wallShiftClock{base: v}
		base := ids.EpochMicrosOf(sc.Now()).Time()
		tr, err := uptime.Open(nil, "", sc, true)
		if err != nil {
			t.Fatal(err)
		}
		// W jumps 1 day ahead while D stays at base.
		due := base.Add(12 * time.Hour)
		sc.shift(24 * time.Hour)

		ex := backgroundtest.New(t, v)
		var listCalls, execCalls atomic.Int32
		r := New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { t.Errorf("unexpected stop: %v", err) })
		defer func() { _ = r.Close() }()
		r.Start(Config{
			Now:                     sc.Now,
			WaitFor:                 tr.WaitFor,
			ShardLeading:            func(ids.ShardID) bool { return true },
			IsBackgroundPaused:      func(context.Context) (bool, error) { return false, nil },
			IsShardBackgroundPaused: func(context.Context, ids.ShardID) (bool, error) { return false, nil },
			IsDiskFull:              func() bool { return false },
			ListShardTTLTables: func(context.Context, ids.ShardID) ([]queryprocessor.TTLTableTarget, error) {
				listCalls.Add(1)
				return []queryprocessor.TTLTableTarget{makeTestTable(77, "due_on_w_only", false)}, nil
			},
			ListTTLTableTenants: func(context.Context, ids.ShardID, ids.ObjectID, ids.TenantTypeID) ([]keyspace.Tenant, error) {
				return nil, nil
			},
			IsTTLTenantFenced: func(context.Context, ids.ShardID, keyspace.Tenant) (bool, error) { return false, nil },
			ExecuteTTLChunk: func(context.Context, ids.ShardID, queryprocessor.TTLChunkRequest) (queryprocessor.TTLChunkOutcome, error) {
				execCalls.Add(1)
				return queryprocessor.TTLChunkCommitted{
					LeaderNow:          tr.DeletableUpTo().Time(),
					NextFutureDeadline: opt.Some(due),
					ReachedEnd:         true,
				}, nil
			},
			ReportRowSkipped: func(context.Context, ids.ShardID, dberr.Ident, dberr.Ident, metrics.TableTTLSkipReason) {},
			ReportError:      func(_ context.Context, _ ids.ShardID, _ ids.ObjectID, err error) { t.Errorf("err: %v", err) },
		})
		ex.RunUntilQuiet()
		if got := execCalls.Load(); got != 1 {
			t.Fatalf("initial execCalls = %d, want 1", got)
		}

		// Overdue gauge continues reporting against W (12h overdue), not D.
		if ms := r.Metrics(); len(ms) != 1 || ms[0].OldestOverdue < 12*time.Hour {
			t.Fatalf("OldestOverdue = %+v, want >= 12h on W", ms)
		}

		// For 10 minutes with D behind W, wake cadence is at most once per minute
		// (no 100ms retry spin).
		startLists := listCalls.Load()
		startExecs := execCalls.Load()
		for range 10 {
			if _, err := v.Advance(time.Minute); err != nil {
				t.Fatal(err)
			}
			ex.RunUntilQuiet()
		}
		if got := listCalls.Load() - startLists; got > 10 {
			t.Fatalf("listCalls in 10m = %d, want <= 10 (at most once per minute)", got)
		}
		if got := execCalls.Load() - startExecs; got > 10 {
			t.Fatalf("execCalls in 10m = %d, want <= 10", got)
		}
	})
}

type wallShiftClock struct {
	base   *clock.Virtual
	mu     sync.Mutex
	offset time.Duration
}

func (c *wallShiftClock) Now() time.Time {
	c.mu.Lock()
	off := c.offset
	c.mu.Unlock()
	return c.base.Now().Add(off)
}

func (c *wallShiftClock) MonoNow() clock.Mono { return c.base.MonoNow() }

func (c *wallShiftClock) shift(d time.Duration) {
	c.mu.Lock()
	c.offset += d
	c.mu.Unlock()
}
