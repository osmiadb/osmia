//go:build osmiatest

package node

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func TestJobRetentionWallClockBackgroundPauseAndLeaderMetrics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
		if err != nil {
			t.Fatal(err)
		}
		h, _, codes := testHalter()
		dir := filepath.Join(t.TempDir(), "data")
		n, err := Open(withExecutor(t, Options{
			FS:      vfs.OS{},
			Dir:     dir,
			Clock:   v,
			Metrics: reg,
			Stop:    h.Stop,
		}))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() {
			if len(*codes) != 0 {
				t.Errorf("unexpected halt codes: %v", *codes)
			}
		})
		p, err := n.Lead(t.Context())
		if err != nil {
			_ = n.Close(context.Background(), false)
			t.Fatalf("Lead: %v", err)
		}
		defer func() {
			if cerr := n.Close(context.Background(), true); cerr != nil {
				t.Errorf("Close: %v", cerr)
			}
		}()

		mustRun(t, p, tenant.Key{},
			"CREATE TABLE ret_a (id INT64, k INT64, PRIMARY KEY (id))",
			"INSERT INTO ret_a (id, k) VALUES (1, 10)",
			"CREATE TABLE ret_b (id INT64, k INT64, PRIMARY KEY (id))",
		)

		// Finish job 1 (SUCCEEDED).
		sj1, _, err := p.StartJob(t.Context(), queryprocessor.StartJobRequest{
			SQL: "START JOB ALTER TABLE ret_a ADD INDEX (k)",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		j1, err := ids.ParseJobID(sj1.JobID)
		if err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()

		// Pause job 2 (PAUSED) so it stays unfinished past 14 days.
		sj2, _, err := p.StartJob(t.Context(), queryprocessor.StartJobRequest{
			SQL: "START JOB ALTER TABLE ret_b ADD INDEX (k)",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		j2, err := ids.ParseJobID(sj2.JobID)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := p.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB '"+j2.String()+"'", nil, internalcap.MintLoopbackJob()); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()

		scrape := func() string {
			t.Helper()
			rec := httptest.NewRecorder()
			reg.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
			if rec.Code != http.StatusOK {
				t.Fatalf("GET /metrics = %d, want 200", rec.Code)
			}
			return rec.Body.String()
		}
		m1 := scrape()
		for _, want := range []string{
			`osmia_jobs{shard_id="meta",state="SUCCEEDED"} 1`,
			`osmia_jobs{shard_id="meta",state="PAUSED"} 1`,
			`osmia_jobs{shard_id="global",state="RUNNING"} 0`,
		} {
			if !strings.Contains(m1, want) {
				t.Fatalf("metrics before GC missing %q\n%s", want, m1)
			}
		}

		// Pause background work and advance leader wall clock past 14 days:
		// SUCCEEDED job must NOT be evicted while paused.
		if _, err := p.Control(t.Context(), "PAUSE BACKGROUND", nil, internalcap.MintLoopbackControl()); err != nil {
			t.Fatal(err)
		}
		if _, err := v.Advance(14*24*time.Hour + time.Minute); err != nil {
			t.Fatal(err)
		}
		n.jobs.WakeRetention(shardmap.MetaID)
		n.o.Executor.RunUntilQuiet()

		coord := queryprocessor.NewJobCoordinator(p)
		before, err := coord.ReadShardJobSnapshot(t.Context(), shardmap.MetaID)
		if err != nil {
			t.Fatal(err)
		}
		if before.Counts.Succeeded != 1 || before.Counts.Paused != 1 {
			t.Fatalf("counts while paused = %+v, want Succeeded=1 Paused=1", before.Counts)
		}

		// Resume background work: SUCCEEDED job1 is evicted; PAUSED job2 stays.
		if _, err := p.Control(t.Context(), "RESUME BACKGROUND", nil, internalcap.MintLoopbackControl()); err != nil {
			t.Fatal(err)
		}
		n.o.Executor.RunUntilQuiet()

		after, err := coord.ReadShardJobSnapshot(t.Context(), shardmap.MetaID)
		if err != nil {
			t.Fatal(err)
		}
		if after.Counts.Succeeded != 0 || after.Counts.Paused != 1 {
			t.Fatalf("counts after resume = %+v, want Succeeded=0 Paused=1 (j1=%s j2=%s)", after.Counts, j1, j2)
		}
		if after.Counts.RecordBytes >= before.Counts.RecordBytes {
			t.Fatalf("RecordBytes did not decrease after GC: before=%d after=%d", before.Counts.RecordBytes, after.Counts.RecordBytes)
		}
		m2 := scrape()
		for _, want := range []string{
			`osmia_jobs{shard_id="meta",state="SUCCEEDED"} 0`,
			`osmia_jobs{shard_id="meta",state="PAUSED"} 1`,
		} {
			if !strings.Contains(m2, want) {
				t.Fatalf("metrics after GC missing %q\n%s", want, m2)
			}
		}
	})
}
