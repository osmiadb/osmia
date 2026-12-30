package queryprocessor

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type monoStepClock struct {
	mu     sync.Mutex
	wall   time.Time
	mono   time.Duration
	onWall func()
}

func (c *monoStepClock) WallNow() clock.Wall {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.onWall != nil {
		c.onWall()
	}
	return clock.WallOf(c.wall)
}

func (c *monoStepClock) MonoNow() clock.Mono {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.MonoFromElapsed(c.mono)
}

func (c *monoStepClock) step(wallBack, monoFwd time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.wall = c.wall.Add(-wallBack)
	c.mono += monoFwd
}

type hookStatsRecorder struct {
	onStatement func()
}

func (h hookStatsRecorder) RecordStatement(StatementSample) {
	if h.onStatement != nil {
		h.onStatement()
	}
}
func (hookStatsRecorder) RecordTenantQuery(TenantQuerySample)             {}
func (hookStatsRecorder) RecordTenantTx(TenantTxSample)                   {}
func (hookStatsRecorder) RecordWatchPhase1Tenant(WatchPhase1TenantSample) {}

func TestDurationMeasurementsIgnoreBackwardWallJump(t *testing.T) {
	t.Run("stats", func(t *testing.T) {
		clk := &monoStepClock{wall: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)}
		ss := stmtStats{rec: hookStatsRecorder{}, wall: clk}
		start := ss.startTime()
		clk.step(time.Hour, 300*time.Millisecond)
		if got := ss.elapsedSince(start); got != 300*time.Millisecond {
			t.Fatalf("stmtStats.elapsedSince = %s, want 300ms", got)
		}
	})

	t.Run("commit", func(t *testing.T) {
		clk := &monoStepClock{wall: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)}
		e := newEnv(t, true)
		rec := newRecordedMetrics()
		l, err := startOnWithStats(t.Context(), e.log, e.machine.Views(), clk, rec, nil)
		if err != nil {
			t.Fatalf("startOnWithStats: %v", err)
		}
		l.onClientWrite = func() error {
			clk.step(time.Hour, 150*time.Millisecond)
			return nil
		}
		batch(t, l, step("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))
		rec.mu.Lock()
		durs := append([]time.Duration(nil), rec.durations...)
		rec.mu.Unlock()
		if len(durs) == 0 {
			t.Fatal("TxCommitTook was not called")
		}
		if got := durs[len(durs)-1]; got != 150*time.Millisecond {
			t.Fatalf("TxCommitTook = %s, want 150ms", got)
		}
	})

	t.Run("batch", func(t *testing.T) {
		clk := &monoStepClock{wall: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)}
		e := newEnv(t, true)
		armed := false
		sr := hookStatsRecorder{onStatement: func() {
			if armed {
				armed = false
				clk.step(time.Hour, 250*time.Millisecond)
			}
		}}
		l, err := startOnWithStats(t.Context(), e.log, e.machine.Views(), clk, nil, sr)
		if err != nil {
			t.Fatalf("startOnWithStats: %v", err)
		}
		batch(t, l, step("CREATE TABLE tb (id INT64, PRIMARY KEY (id))"))
		raw := "INSERT INTO tb (id) VALUES (1)"
		parsed, perr := syntax.Parse(raw)
		if perr != nil {
			t.Fatal(perr)
		}
		b := &batchRun{
			parsed: []*syntax.Parsed{parsed},
			steps:  []Step{{SQL: raw}},
			plans:  l.plans,
			req:    newRequest(t.Context(), tenant.Key{}),
			auth:   DataBatch(internalcap.MintLoopbackDataTx()),
		}
		armed = true
		if _, err := l.runConcurrent(t.Context(), b, ids.ShardID("shard_1")); err != nil && !errors.Is(err, errConflict) {
			t.Fatalf("runConcurrent: %v", err)
		}
		if b.took != 250*time.Millisecond {
			t.Fatalf("batchRun.took = %s, want 250ms", b.took)
		}
	})
}
