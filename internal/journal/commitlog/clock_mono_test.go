package commitlog

import (
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

type syncMonoClock struct {
	mu   sync.Mutex
	wall time.Time
	mono time.Duration
}

func (c *syncMonoClock) WallNow() clock.Wall {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.WallOf(c.wall)
}

func (c *syncMonoClock) MonoNow() clock.Mono {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.MonoFromElapsed(c.mono)
}

func (c *syncMonoClock) step(wallBack, monoFwd time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.wall = c.wall.Add(-wallBack)
	c.mono += monoFwd
}

func scrapeMetricSum(t *testing.T, reg *metrics.Registry, name string) float64 {
	t.Helper()
	rec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/metrics status = %d, want 200", rec.Code)
	}
	wantPrefix := name + "_sum "
	for line := range strings.SplitSeq(rec.Body.String(), "\n") {
		if val, ok := strings.CutPrefix(line, wantPrefix); ok {
			f, err := strconv.ParseFloat(strings.TrimSpace(val), 64)
			if err != nil {
				t.Fatalf("parse %q: %v", line, err)
			}
			return f
		}
	}
	t.Fatalf("metric %s not found in:\n%s", wantPrefix, rec.Body.String())
	return 0
}

func TestCommitLogSyncDurationIgnoresBackwardWallJump(t *testing.T) {
	clk := &syncMonoClock{wall: time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)}
	reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatal(err)
	}
	var armed bool
	var mu sync.Mutex
	fsys := hookFS(vfs.NewMem(), func(op, path string) error {
		mu.Lock()
		step := armed && op == opSync && isSegment(path)
		if step {
			armed = false
		}
		mu.Unlock()
		if step {
			clk.step(time.Hour, 120*time.Millisecond)
		}
		return nil
	})
	ex := backgroundtest.New(t, clk)
	c := mustOpen(t, fsys, Options{Clock: clk, Metrics: reg, Executor: ex})
	s := mustShard(t, c, "s")
	appendCommitted(t, s, payload("s", 1))
	before := scrapeMetricSum(t, reg, "osmia_commitlog_fsync_duration_seconds")

	mu.Lock()
	armed = true
	mu.Unlock()
	appendCommitted(t, s, payload("s", 2))
	after := scrapeMetricSum(t, reg, "osmia_commitlog_fsync_duration_seconds")
	got := after - before
	if math.Abs(got-0.12) > 1e-9 {
		t.Fatalf("sync duration delta = %s, want 0.12s", fmt.Sprintf("%.9f", got))
	}
}
