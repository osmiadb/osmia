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

// mustSQL runs the statements on the leader of n, and fails the test on an
// error.
func mustSQL(t *testing.T, n *Node, sql ...string) {
	t.Helper()
	if err := runSQL(t, n.leader, sql...); err != nil {
		t.Fatalf("%s: %v", sql[0], err)
	}
}

// advanceTo moves the frozen virtual clock v to at, and runs the
// transitions of n.
func advanceTo(t *testing.T, n *Node, v *clock.Virtual, at time.Time) {
	t.Helper()
	if d := at.Sub(v.WallNow().Time()); d > 0 {
		if _, err := v.Advance(d); err != nil {
			t.Fatal(err)
		}
	}
	if err := n.AdvanceTransitions(t.Context(), v.WallNow().Time()); err != nil {
		t.Fatal(err)
	}
}

// countScheduled returns the count of not-yet-visible scheduled events in the
// tenantless queue or stream named name.
func countScheduled(t *testing.T, n *Node, name string) int64 {
	t.Helper()
	var rows collectRows
	if err := n.leader.Query(t.Context(), tenant.Key{}, "SELECT count(*) FROM scheduled_events("+name+")", nil, &rows); err != nil {
		t.Fatal(err)
	}
	if len(rows.rows) != 1 {
		t.Fatalf("scheduled_events(%s) returned %d rows, want 1", name, len(rows.rows))
	}
	return rows.rows[0][0].AsInt64()
}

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

		mustSQL(t, n, "CREATE QUEUE q (n INT64)", "CREATE STREAM s (n INT64)")
		mustSQL(t, n, "EMIT INTO q (n) VALUES (1) VISIBLE AFTER 1m")
		advanceTo(t, n, v, v.WallNow().Time().Add(2*time.Minute))
		if got := countScheduled(t, n, "q"); got != 1 {
			t.Fatalf("scheduled event became visible while quiesced: scheduled=%d, want 1", got)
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

		// Resume clears background_paused, updates metric to 0, and promotes due events.
		if _, err := n.leader.Control(t.Context(), "RESUME BACKGROUND", nil, internalcap.MintLoopbackControl()); err != nil {
			t.Fatal(err)
		}
		if got := scrapeMetricLine(t, reg, "osmia_background_paused"); got != "osmia_background_paused 0" {
			t.Fatalf("metric after RESUME = %q, want osmia_background_paused 0", got)
		}
		if err := n.AdvanceTransitions(t.Context(), v.WallNow().Time()); err != nil {
			t.Fatal(err)
		}
		if got := countScheduled(t, n, "q"); got != 0 {
			t.Fatalf("due scheduled event stayed hidden after RESUME: scheduled=%d, want 0", got)
		}
		var rows collectRows
		if err := n.leader.Query(t.Context(), tenant.Key{}, "SELECT count(*) FROM unsettled_events(q)", nil, &rows); err != nil {
			t.Fatal(err)
		}
		if len(rows.rows) != 1 || rows.rows[0][0].AsInt64() != 1 {
			t.Fatalf("after RESUME, expected 1 unsettled event in q, got %+v", rows.rows)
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
		mustSQL(t, n, "CREATE QUEUE q (n INT64)")
		mustSQL(t, n, "EMIT INTO q (n) VALUES (1) VISIBLE AFTER 1m")
		advanceTo(t, n, v, v.WallNow().Time().Add(time.Minute))
		var rows collectRows
		if err := n.leader.Query(t.Context(), tenant.Key{}, "SELECT count(*) FROM unsettled_events(q)", nil, &rows); err != nil {
			t.Fatal(err)
		}
		if len(rows.rows) != 1 || rows.rows[0][0].AsInt64() != 1 {
			t.Fatalf("with defect, expected 1 promoted event while quiesced, got %+v", rows.rows)
		}
	})
}
