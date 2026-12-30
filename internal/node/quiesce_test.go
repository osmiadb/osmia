package node

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func scrapeMetricLine(t *testing.T, reg *metrics.Registry, name string) string {
	t.Helper()
	rec := httptest.NewRecorder()
	reg.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/metrics status = %d", rec.Code)
	}
	body, err := io.ReadAll(rec.Body)
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.SplitSeq(string(body), "\n") {
		if strings.HasPrefix(line, name+" ") {
			return line
		}
	}
	t.Fatalf("metric %s missing from /metrics", name)
	return ""
}

func TestQuiesceFlagPersistsBeforeWorkersAndMetricTracksPauseState(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		v.Freeze()
		reg, err := metrics.NewRegistry(func() uint64 { return 0 }, 0)
		if err != nil {
			t.Fatal(err)
		}
		n := leadNode(t, withExecutor(t, Options{InMemory: true, Clock: v, Metrics: reg, Quiesce: true}))

		// Quiesce is persisted on Meta and replicated to Global before Lead returns.
		if got := scrapeMetricLine(t, reg, "osmia_background_paused"); got != "osmia_background_paused 1" {
			t.Fatalf("metric = %q, want osmia_background_paused 1", got)
		}
		gv, err := n.global.machine.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		ctrl, cerr := catalog.Get(gv.Get).ControlState()
		_ = gv.Close()
		if cerr != nil || !ctrl.BackgroundPaused || !ctrl.BackgroundPausedAtMicros.IsSome() {
			t.Fatalf("global ControlState after --quiesce = (%+v, %v), want paused with timestamp", ctrl, cerr)
		}

		mustSQL(t, n, "CREATE SCHEDULE tick SET cron = '* * * * *'", "CREATE STREAM s (n INT64)")
		next := v.WallNow().Time().Truncate(time.Minute).Add(time.Minute)
		advanceTo(t, n, v, next.Add(2*time.Minute))
		if ticks := mustTicks(t, n.leader, "tick"); len(ticks) != 0 {
			t.Fatalf("schedule fired while quiesced: %+v", ticks)
		}
		if skipped := scheduleStat(t, n.leader, "tick", "skipped_count").AsUint64(); skipped != 0 {
			t.Fatalf("skipped_count during quiesce = %d, want 0", skipped)
		}

		// Drop still syncs and retires while background_paused is true.
		mustSQL(t, n, "DROP STREAM s")
		if err := n.AdvanceTransitions(t.Context(), v.WallNow().Time()); err != nil {
			t.Fatal(err)
		}
		gv2, err := n.global.machine.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		_, found, ferr := catalog.Get(gv2.Get).Name(catalog.PublicID, "s")
		_ = gv2.Close()
		if ferr != nil || found {
			t.Fatalf("dropped stream still present on Global while quiesced: found=%t err=%v", found, ferr)
		}

		// Resume clears background_paused, updates metric to 0, and fires only after resume.
		if _, err := n.leader.Control(t.Context(), "RESUME BACKGROUND", nil, internalcap.MintLoopbackControl()); err != nil {
			t.Fatal(err)
		}
		if got := scrapeMetricLine(t, reg, "osmia_background_paused"); got != "osmia_background_paused 0" {
			t.Fatalf("metric after RESUME = %q, want osmia_background_paused 0", got)
		}
		if err := n.AdvanceTransitions(t.Context(), v.WallNow().Time()); err != nil {
			t.Fatal(err)
		}
		if ticks := mustTicks(t, n.leader, "tick"); len(ticks) != 0 {
			t.Fatalf("schedule fired paused ticks immediately on RESUME: %+v", ticks)
		}
		advanceTo(t, n, v, v.WallNow().Time().Truncate(time.Minute).Add(time.Minute))
		if ticks := mustTicks(t, n.leader, "tick"); len(ticks) != 1 {
			t.Fatalf("schedule ticks one minute after RESUME = %+v, want 1", ticks)
		}
	})
}

func TestBackgroundPausedIgnoredDefectLetsTransitionPassRun(t *testing.T) {
	if !testport.Enabled {
		t.Skip("defect switch requires osmiatest build")
	}
	testport.SetDefect(testport.BackgroundPausedIgnored, true)
	t.Cleanup(func() { testport.SetDefect(testport.BackgroundPausedIgnored, false) })

	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		v.Freeze()
		n := leadNode(t, withExecutor(t, Options{InMemory: true, Clock: v, Quiesce: true}))
		mustSQL(t, n, "CREATE SCHEDULE tick SET cron = '* * * * *'")
		advanceTo(t, n, v, v.WallNow().Time().Truncate(time.Minute).Add(time.Minute))
		var rows collectRows
		if err := n.leader.Query(t.Context(), tenant.Key{}, "SELECT count(*) FROM unsettled_events(tick)", nil, &rows); err != nil {
			t.Fatal(err)
		}
		if len(rows.rows) != 1 || rows.rows[0][0].AsInt64() != 1 {
			t.Fatalf("with defect, expected 1 tick while quiesced, got %+v", rows.rows)
		}
	})
}
