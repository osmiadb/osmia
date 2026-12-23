package conformance

import (
	"path/filepath"
	"testing"
	"time"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

func serverPauseFlags(t *testing.T, cl *client) (outbox, bg bool) {
	t.Helper()
	rows := cl.queryNotRecorded(t, "", "SELECT outbox_paused, background_paused FROM system.server")
	if len(rows) != 1 {
		t.Fatalf("system.server returned %d rows, want 1", len(rows))
	}
	vals := rows[0].GetValues()
	return vals[0].GetBoolValue(), vals[1].GetBoolValue()
}

func waitServerBackgroundPaused(t *testing.T, s *osmiaServer, cl *client, want bool) {
	t.Helper()
	wantMetric := float64(0)
	if want {
		wantMetric = 1
	}
	if !procrunner.Until(consumePatience, func() bool {
		_, bg := serverPauseFlags(t, cl)
		m := consumerSeries(endpointsScrape(t, s), "osmia_background_paused", nil)
		return bg == want && m[""] == wantMetric
	}) {
		_, bg := serverPauseFlags(t, cl)
		m := consumerSeries(endpointsScrape(t, s), "osmia_background_paused", nil)
		t.Fatalf("background_paused=%t metric=%v, want %t / %v", bg, m, want, wantMetric)
	}
}

func TestPauseAndResumeBackgroundControlIdempotencyAndOutboxIndependence(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("Control RPC is identical across entry points"),
		config: AllConfigs(),
		send:   BatchOnly("Control RPC is no transaction"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			if o, bg := serverPauseFlags(t, cl); o || bg {
				t.Fatalf("fresh server flags = (outbox=%t, bg=%t), want (false, false)", o, bg)
			}
			waitServerBackgroundPaused(t, s, cl, false)

			// Pause outbox, then pause background: outbox stays paused.
			controlled(t, cl, "PAUSE OUTBOX", true)
			controlled(t, cl, "PAUSE BACKGROUND", true)
			controlled(t, cl, "PAUSE BACKGROUND", false)
			if o, bg := serverPauseFlags(t, cl); !o || !bg {
				t.Fatalf("after PAUSE BACKGROUND flags = (outbox=%t, bg=%t), want (true, true)", o, bg)
			}
			waitServerBackgroundPaused(t, s, cl, true)

			// RESUME OUTBOX keeps background paused.
			controlled(t, cl, "RESUME OUTBOX", true)
			if o, bg := serverPauseFlags(t, cl); o || !bg {
				t.Fatalf("after RESUME OUTBOX flags = (outbox=%t, bg=%t), want (false, true)", o, bg)
			}

			// RESUME BACKGROUND clears background pause and is idempotent.
			controlled(t, cl, "RESUME BACKGROUND", true)
			controlled(t, cl, "RESUME BACKGROUND", false)
			waitServerBackgroundPaused(t, s, cl, false)
		},
	})
}

func TestQuiesceFlagPersistsAcrossRestartAndStopsAutonomousWork(t *testing.T) {
	parallel(t)
	dir := filepath.Join(t.TempDir(), "data")
	s := awaitServer(t, startOsmia(t, []string{"--data-dir", dir, "--listen", listenAnyPort, "--quiesce"}, nil))
	cl := newClient(t, s, entryGRPC)
	waitServerBackgroundPaused(t, s, cl, true)
	if code := s.stop(t); code != 0 {
		t.Fatalf("osmia exited with %d, want 0", code)
	}

	// Restart without --quiesce: background_paused stays true until RESUME BACKGROUND.
	s2 := awaitServer(t, startOsmia(t, []string{"--data-dir", dir, "--listen", listenAnyPort}, nil))
	cl2 := newClient(t, s2, entryGRPC)
	waitServerBackgroundPaused(t, s2, cl2, true)
	controlled(t, cl2, "RESUME BACKGROUND", true)
	waitServerBackgroundPaused(t, s2, cl2, false)
	if code := s2.stop(t); code != 0 {
		t.Fatalf("restarted osmia exited with %d, want 0", code)
	}
}

func TestBackgroundPauseKeepsInflightReceiptsValidAndLiquidatesSchedules(t *testing.T) {
	parallel(t)
	runScenario(t, settleClockScenario(BatchOnly("batch checks receipt and schedule promises"), func(t *testing.T, cl, worker *client, adv func(time.Duration) time.Time) {
		cl.execDDL(t,
			sqlStep("CREATE STREAM jobs (type Nullable(STRING), payload Nullable(BYTES))"),
			sqlStep("CREATE CONSUMER w ON jobs WITH (ack_wait = '10 seconds', max_deliver = 5)"),
			sqlStep("CREATE SCHEDULE s WITH (cron = '* * * * *')"),
		)
		cl.emitIn(t, "", emitStep("first"), emitStep("second"))
		cs := worker.consume(t, "w")
		cs.credit(t, 2)
		got := byType(t, cs.take(t, 2))
		rFirst, rSecond := got["first"].GetReceipt(), got["second"].GetReceipt()

		// Pause background work before advancing the clock so deliveries stay
		// INFLIGHT past ack_wait while schedule boundaries pass.
		controlled(t, cl, "PAUSE BACKGROUND", true)
		// Advance 3 minutes: far past ack_wait (10s) and 3 schedule boundaries.
		adv(3 * time.Minute)
		if got := cl.queryNotRecorded(t, "", "SELECT count(*) FROM unsettled_events(s)")[0].GetValues()[0].GetInt64Value(); got != 0 {
			t.Fatalf("schedule fired %d ticks while paused, want 0", got)
		}
		if skipped := cl.scheduleStat(t, "s", "skipped_count")[0].GetUint64Value(); skipped != 0 {
			t.Fatalf("schedule skipped %d times during pause, want 0", skipped)
		}
		// Extend and ACK on INFLIGHT receipt succeed while paused even past ack_wait.
		if ext := cl.extend(t, &osmiav1.ExtendRequest{Receipt: rFirst, Target: &osmiav1.ExtendRequest_Delivery{Delivery: "w"}}); ext.code != 0 {
			t.Fatalf("Extend while paused past ack_wait = %+v, want OK", ext)
		}
		if r := cl.settleReasons(t, ackAction(rFirst).onLease("w", "")); r[0] != "" {
			t.Fatalf("ACK while paused past ack_wait = %q, want OK", r)
		}
		// Resume background: schedule does not fire paused minutes immediately;
		// rSecond expires once ConsumerExpire commits, then stale ACK fails with RECEIPT_INVALID.
		controlled(t, cl, "RESUME BACKGROUND", true)
		var lastDelivering []*osmiav1.Row
		if !procrunner.Until(consumePatience, func() bool {
			lastDelivering = cl.queryNotRecorded(t, "", "SELECT delivering_count FROM system.consumer_stats WHERE consumer_name = 'w'")
			return len(lastDelivering) == 1 && lastDelivering[0].GetValues()[0].GetUint64Value() == 0
		}) {
			t.Fatalf("delivering_count did not reach 0 after RESUME BACKGROUND: last rows=%v", lastDelivering)
		}
		if r := cl.settleReasons(t, ackAction(rSecond).onLease("w", "")); r[0] != "RECEIPT_INVALID" {
			t.Fatalf("ACK after resume and committed expiry = %q, want RECEIPT_INVALID", r)
		}
		// Confirm schedule still has 0 ticks and 0 skipped immediately after resume, then fires 1 tick next minute.
		if skipped := cl.scheduleStat(t, "s", "skipped_count")[0].GetUint64Value(); skipped != 0 {
			t.Fatalf("schedule skipped %d times after resume, want 0", skipped)
		}
		adv(time.Minute)
		var lastTicks []*osmiav1.Row
		if !procrunner.Until(consumePatience, func() bool {
			lastTicks = cl.queryNotRecorded(t, "", "SELECT count(*) FROM unsettled_events(s)")
			return len(lastTicks) == 1 && lastTicks[0].GetValues()[0].GetInt64Value() == 1
		}) {
			t.Fatalf("unsettled_events(s) did not reach 1 one minute after resume: last rows=%v", lastTicks)
		}
		if n := cl.queryNotRecorded(t, "", "SELECT count(*) FROM unsettled_events(s)")[0].GetValues()[0].GetInt64Value(); n != 1 {
			t.Fatalf("schedule ticks one minute after resume = %d, want 1", n)
		}
	}))
}
