package harness

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"strconv"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// quiesceConsumer takes the events of the Stream of c_fan. Its ack_wait
// passes in real time also while the wall clock stands still, and lives hold
// its deliveries while the server runs its background work, so it has an
// ack_wait far above the time of those steps and below the jumps of the clock
// that make the deliveries overdue.
const quiesceConsumer = workload.CwIdleName

const (
	quiesceTakeTries = 2000
	quiesceTakePoll  = 5 * time.Millisecond
)

type quiesceDrive struct {
	src             string
	dst             string
	defects         []string
	nextMark        int64
	now             time.Time
	tLife1          time.Time
	tLife2          time.Time
	sidecars        map[int]*history.BackupSidecar
	overdueInFlight []*osmiav1.DeliveredMessage
	life2Settled    bool
	life2Resumed    bool
	// hold is how long life 0 waits in real time, at each point where it
	// holds deliveries that the server can end.
	hold time.Duration
}

func (d *quiesceDrive) holdDeliveries() {
	<-clock.NewTimer(clock.Real{}, d.hold).C()
}

func (d *quiesceDrive) marker() int64 {
	m := d.nextMark
	d.nextMark++
	return m
}

func (d *quiesceDrive) sendOps(ctx context.Context, client *serverClient, rec *recorder, w, life int, label string, ops []workload.TxOp) error {
	for i, op := range ops {
		end, _, err := client.sendOpEnd(ctx, life, w, op, "", rec)
		if err != nil {
			return err
		}
		if len(d.defects) == 0 && end.Outcome != history.OK {
			reason, _ := end.Reason.Get()
			errMsg, _ := end.Error.Get()
			return fmt.Errorf("life %d %s op %d failed: outcome=%s reason=%s error=%s", life, label, i, end.Outcome, reason, errMsg)
		}
	}
	return nil
}

func (d *quiesceDrive) controlBG(ctx context.Context, db controlDB, rec *recorder, w, life int, action string, wantChanged bool) error {
	ctrl, err := sendControlSQL(ctx, db, rec, w, life, action, workload.KindBackground, "", action+" "+workload.KindBackground)
	if err != nil {
		return err
	}
	if ctrl.Outcome != history.OK {
		return fmt.Errorf("life %d %s %s failed: outcome=%s reason=%s error=%s", life, action, workload.KindBackground, ctrl.Outcome, ctrl.Reason, ctrl.Error)
	}
	if ctrl.Changed != wantChanged {
		return fmt.Errorf("life %d %s %s changed=%t, want %t", life, action, workload.KindBackground, ctrl.Changed, wantChanged)
	}
	return nil
}

func (d *quiesceDrive) checkBackgroundPaused(ctx context.Context, client *serverClient, rec *recorder, w, life int, want bool) error {
	op := workload.QueryStepOp("", history.Step{SQL: "SELECT background_paused FROM system.server"})
	end, _, err := client.sendOpEnd(ctx, life, w, op, "", rec)
	if err != nil {
		return err
	}
	if end.Outcome != history.OK {
		reason, _ := end.Reason.Get()
		errMsg, _ := end.Error.Get()
		return fmt.Errorf("life %d query system.server failed: outcome=%s reason=%s error=%s", life, end.Outcome, reason, errMsg)
	}
	res, ok := end.Response.Get()
	if !ok || len(res.Results) != 1 || len(res.Results[0].Rows) != 1 || len(res.Results[0].Rows[0]) != 1 || res.Results[0].Rows[0][0].Bool == nil {
		return fmt.Errorf("life %d query system.server returned unexpected response %+v", life, end.Response)
	}
	if got := *res.Results[0].Rows[0][0].Bool; got != want {
		return fmt.Errorf("life %d system.server.background_paused = %t, want %t", life, got, want)
	}
	return nil
}

func (d *quiesceDrive) advance(ctl *control, by time.Duration) error {
	if _, err := ctl.do(controlRequest{Op: "clock", Name: testport.OsClock, Advance: by.String()}); err != nil {
		return err
	}
	d.now = d.now.Add(by)
	return nil
}

func (d *quiesceDrive) takeBatch(cw *consumerWorker, want int) ([]*osmiav1.DeliveredMessage, error) {
	var got []*osmiav1.DeliveredMessage
	for i := 0; len(got) < want; i++ {
		msg, ok, ended := cw.conn.take()
		switch {
		case ok:
			cw.record(msg)
			cw.conn.credit(1)
			got = append(got, msg)
			continue
		case ended:
			return got, fmt.Errorf("consume stream of %s ended after %d of %d deliveries", quiesceConsumer, len(got), want)
		case i == quiesceTakeTries:
			return got, fmt.Errorf("consume stream of %s delivered %d of %d events", quiesceConsumer, len(got), want)
		}
		<-clock.NewTimer(clock.Real{}, quiesceTakePoll).C()
	}
	return got, nil
}

func (d *quiesceDrive) openQuiesceObs(dir string, life, startAt int, viaCLI bool, pausedAt time.Time) error {
	sc := d.sidecars[life]
	if sc == nil {
		sc = &history.BackupSidecar{Life: life}
		d.sidecars[life] = sc
	}
	sc.Observations = append(sc.Observations, history.BackupObservation{
		Kind: history.QuiesceObservation{
			Life:     life,
			StartAt:  startAt,
			ViaCLI:   viaCLI,
			PausedAt: opt.Some(ids.EpochMicrosOf(pausedAt)),
		},
	})
	return writeQuiesceSidecar(dir, *sc)
}

func (d *quiesceDrive) closeQuiesceObs(dir string, life, endAt int) error {
	sc := d.sidecars[life]
	if sc == nil || len(sc.Observations) == 0 {
		return fmt.Errorf("life %d has no open quiesce observation to close", life)
	}
	last := len(sc.Observations) - 1
	q, ok := sc.Observations[last].Kind.(history.QuiesceObservation)
	if !ok {
		return fmt.Errorf("life %d last observation is %T, want QuiesceObservation", life, sc.Observations[last].Kind)
	}
	q.EndAt = opt.Some(endAt)
	sc.Observations[last].Kind = q
	return writeQuiesceSidecar(dir, *sc)
}

// QuiesceFaultRun drives Schedules, delayed/expiring Streams, Consumers
// (ACK/NAK/DEFER/TERM and Extend after ack_wait elapses during pause,
// immediately after RESUME BACKGROUND, and across life-1 SIGKILL into life 2
// while still paused), and cross-shard Outbox across PAUSE BACKGROUND,
// --quiesce restart, SIGKILL, and TRIGGER SCHEDULE. quiescecheck inside
// CheckRunTransactions is the sole observer of OP-4 and quiescecheck.SceneNames.
func QuiesceFaultRun(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
	res, _, _, err := runQuiesceFault(ctx, root, s, defects, 0)
	return res, 0, err
}

func runQuiesceFault(ctx context.Context, root string, s Seed, defects []string, hold time.Duration) (*Result, bool, bool, error) {
	if !testport.Enabled {
		return nil, false, false, errors.New("a quiesce harness run uses the control clock of the test-only build; run the tests with -tags osmiatest")
	}
	layout := sqlmodel.DefaultTenantLayout()
	src, dst, _, _ := workload.BackupTenantPair(layout)
	t0 := time.Date(2026, 6, 1, 11, 0, 0, 0, time.UTC).Add(15 * time.Second)
	// Life 0: client PAUSE BACKGROUND -> settlements/Extend/TRIGGER SCHEDULE/
	// delayed & expiring emits/cross-shard outbox -> RESUME BACKGROUND -> take
	// 5 fresh INFLIGHT deliveries left unsettled across life-1 SIGKILL.
	// Life 1: starts with --quiesce (records background_quiesce_flag), verifies
	// paused state, persists life-1 sidecar before trigger/kill -> SIGKILL.
	// Life 2: restarts still paused, settles the overdue INFLIGHT receipts
	// (ACK/NAK/DEFER/TERM + Extend) while paused, then RESUME BACKGROUND.
	tLife1 := t0.Add(3 * time.Minute)
	tLife2 := t0.Add(5 * time.Minute)
	d := &quiesceDrive{
		src:      src,
		dst:      dst,
		defects:  defects,
		nextMark: workload.BackupMarkerBase,
		now:      t0,
		tLife1:   tLife1,
		tLife2:   tLife2,
		sidecars: map[int]*history.BackupSidecar{},
		hold:     hold,
	}
	ackWait := strconv.FormatInt(int64(workload.BackupConsumerAckWait/time.Second), 10) + "s"
	run := serverRun{
		seed:       s,
		defects:    defects,
		includeTTL: true,
		lives: []serverLife{
			{load: true, bootClock: clockAt{at: t0}},
			{quiesce: true, bootClock: clockAt{at: tLife1}, control: true},
			{bootClock: clockAt{at: tLife2}, control: true},
		},
		script: func(_ workload.TxLoad, p *workload.Planner) []workload.TxOp {
			return append(workload.TTLPlan(p),
				p.DDLOp([]history.Step{{SQL: "CREATE SCHEDULE IF NOT EXISTS " + workload.BackupSchedule + " SET cron = '* * * * *', ack_wait = " + ackWait + ", max_deliver = 2, retry_delay_min = 1s, retry_delay_max = 2s"}}),
			)
		},
		drive: func(ctx context.Context, srv scriptServer) error {
			return d.runLife0(ctx, srv)
		},
		restart: func(ctx context.Context, srv scriptServer, life int) error {
			return d.runRestart(ctx, srv, life)
		},
	}
	res, _, err := runServerFault(ctx, root, run)
	return res, d.life2Settled, d.life2Resumed, err
}

func (d *quiesceDrive) runLife0(ctx context.Context, srv scriptServer) error {
	client, err := newServerClient(srv.addr, history.EntryGRPC, srv.auth)
	if err != nil {
		return err
	}
	defer client.close()

	cw := &consumerWorker{
		w: srv.worker, consumer: quiesceConsumer, oneTenant: d.src,
		rng: rand.New(rand.NewPCG(0, 0)), rec: srv.rec, client: client,
		markers: consumerMarkers, layout: srv.layout, acked: map[string]int{}, termed: map[string]int{},
	}
	defer func() { _ = cw.closeConn() }()

	// Emit 5 events before pause so all five settle actions (ACK, NAK, DEFER,
	// TERM, and Extend after ack_wait elapses) operate on INFLIGHT deliveries.
	preOps := make([]workload.TxOp, 0, 5)
	for i := range 5 {
		preOps = append(preOps, workload.ExecuteTxOp(d.src,
			history.Step{
				SQL:    "EMIT INTO " + workload.CwFanStream + " (type, payload) VALUES ($p1, $p2)",
				Params: []history.Value{history.StringValue(workload.EventTypes[0]), history.BytesValue(fmt.Appendf(nil, "pre-%d", i))},
			},
			workload.MarkerStepIn(d.src, d.marker()),
		))
	}
	if err := d.sendOps(ctx, client, srv.rec, 0, 0, "pre-pause", preOps); err != nil {
		return err
	}
	if err := cw.open(ctx); err != nil {
		return err
	}
	inFlight, err := d.takeBatch(cw, 5)
	if err != nil {
		return err
	}
	d.holdDeliveries()

	pauseStart := srv.rec.position()
	if err := d.controlBG(ctx, client.db, srv.rec, srv.worker, 0, "PAUSE", true); err != nil {
		return err
	}
	if err := d.openQuiesceObs(srv.dir, 0, pauseStart, false, d.now); err != nil {
		return err
	}

	// Insert an already-expired TTL row and emit delayed, expiring, and
	// cross-shard outbox work while paused, and advance past cron minute,
	// delayed visible_at, max_age, and ack_wait.
	ttlPausedSpec := workload.PlanTTLOp(workload.TTLOpRowDelete, "", 301, d.now.Add(-time.Hour).UTC().Format(time.RFC3339), "")
	ttlPausedOp := workload.ExecuteTxOp("", history.Step{SQL: ttlPausedSpec.SQL, Params: ttlPausedSpec.Params}, workload.MarkerStep(d.marker()))
	ttlPausedOp.MinLatestCatalog = true
	pausedOps := []workload.TxOp{
		ttlPausedOp,
		workload.ExecuteTxOp(d.src,
			history.Step{
				SQL:    "EMIT INTO ev_drop (type, payload) VALUES ($p1, $p2) VISIBLE AFTER $p3",
				Params: []history.Value{history.StringValue(workload.EventTypes[0]), history.BytesValue([]byte("delayed-paused")), workload.PeriodValue(5 * time.Second)},
			},
			workload.MarkerStepIn(d.src, d.marker()),
		),
		workload.ExecuteTxOp(d.src,
			history.Step{
				SQL:    "EMIT INTO ev_drop (type, payload) VALUES ($p1, $p2)",
				Params: []history.Value{history.StringValue(workload.EventTypes[0]), history.BytesValue([]byte("expiring-paused"))},
			},
			workload.MarkerStepIn(d.src, d.marker()),
		),
		workload.ExecuteTxOp(d.src,
			history.Step{
				SQL:    "EMIT ASYNC INTO " + workload.KeepStream + " (g, type, payload) VALUES ($p1, $p2, $p3)",
				Params: []history.Value{history.StringValue(d.dst), history.StringValue(workload.EventTypes[0]), history.BytesValue([]byte("ob-paused"))},
			},
			workload.MarkerStepIn(d.src, d.marker()),
		),
		workload.BackupTriggerScheduleOp(d.marker()),
	}
	if err := d.sendOps(ctx, client, srv.rec, 0, 0, "paused", pausedOps); err != nil {
		return err
	}
	if err := d.advance(srv.ctl, 2*time.Minute); err != nil {
		return err
	}
	srv.jumped()

	// Settle the INFLIGHT deliveries while paused after ack_wait elapsed.
	for i, action := range []string{history.SettleAck, history.SettleNak, history.SettleDefer, history.SettleTerm, history.SettleExtend} {
		if err := cw.settle(ctx, inFlight[i], history.Settlement{Receipt: inFlight[i].GetReceipt(), Action: action}); err != nil {
			return err
		}
		if len(d.defects) == 0 && !cw.settled {
			return fmt.Errorf("%s of delivery %d while paused did not take effect", action, i)
		}
	}

	// Allow autonomous background ticks to attempt work if a defect bypasses
	// background_paused before resuming.
	<-clock.NewTimer(clock.Real{}, 250*time.Millisecond).C()

	if err := d.controlBG(ctx, client.db, srv.rec, srv.worker, 0, "RESUME", true); err != nil {
		return err
	}
	if err := d.closeQuiesceObs(srv.dir, 0, srv.rec.position()); err != nil {
		return err
	}

	// Extend the fifth delivery immediately after RESUME BACKGROUND, then ACK
	// it, and take a fresh 5-event batch held INFLIGHT across life-1 SIGKILL.
	d.holdDeliveries()
	if err := cw.settle(ctx, inFlight[4], history.Settlement{Receipt: inFlight[4].GetReceipt(), Action: history.SettleExtend}); err != nil {
		return err
	}
	if len(d.defects) == 0 && !cw.settled {
		return errors.New("EXTEND of delivery 4 immediately after RESUME BACKGROUND did not take effect")
	}
	if err := cw.settle(ctx, inFlight[4], history.Settlement{Receipt: inFlight[4].GetReceipt(), Action: history.SettleAck}); err != nil {
		return err
	}
	preEventIDs := make(map[string]bool, len(inFlight))
	for _, msg := range inFlight {
		preEventIDs[string(msg.GetEventId())] = true
	}
	killPreOps := make([]workload.TxOp, 0, 5)
	for i := range 5 {
		killPreOps = append(killPreOps, workload.ExecuteTxOp(d.src,
			history.Step{
				SQL:    "EMIT INTO " + workload.CwFanStream + " (type, payload) VALUES ($p1, $p2)",
				Params: []history.Value{history.StringValue(workload.EventTypes[0]), history.BytesValue(fmt.Appendf(nil, "kill-pre-%d", i))},
			},
			workload.MarkerStepIn(d.src, d.marker()),
		))
	}
	if err := d.sendOps(ctx, client, srv.rec, 0, 0, "pre-kill-inflight", killPreOps); err != nil {
		return err
	}
	overdue, err := d.takeFreshBatch(ctx, cw, 5, preEventIDs)
	if err != nil {
		return err
	}
	d.overdueInFlight = overdue
	d.holdDeliveries()
	return cw.closeConn()
}

func (d *quiesceDrive) takeFreshBatch(ctx context.Context, cw *consumerWorker, want int, skipEventIDs map[string]bool) ([]*osmiav1.DeliveredMessage, error) {
	var got []*osmiav1.DeliveredMessage
	for i := 0; len(got) < want; i++ {
		msg, ok, ended := cw.conn.take()
		switch {
		case ok:
			cw.record(msg)
			cw.conn.credit(1)
			if skipEventIDs[string(msg.GetEventId())] {
				if err := cw.settle(ctx, msg, history.Settlement{Receipt: msg.GetReceipt(), Action: history.SettleAck}); err != nil {
					return got, err
				}
				continue
			}
			got = append(got, msg)
			continue
		case ended:
			return got, fmt.Errorf("consume stream of %s ended after %d of %d fresh deliveries", quiesceConsumer, len(got), want)
		case i == quiesceTakeTries:
			if len(d.defects) > 0 {
				return got, nil
			}
			return got, fmt.Errorf("consume stream of %s delivered %d of %d fresh events", quiesceConsumer, len(got), want)
		case len(d.defects) > 0 && i >= 50:
			return got, nil
		}
		<-clock.NewTimer(clock.Real{}, quiesceTakePoll).C()
	}
	return got, nil
}

func (d *quiesceDrive) runRestart(ctx context.Context, srv scriptServer, life int) error {
	client, err := newServerClient(srv.addr, history.EntryGRPC, srv.auth)
	if err != nil {
		return err
	}
	defer client.close()

	switch life {
	case 1:
		d.now = d.tLife1
		// Life 1 booted with --quiesce; verify paused state and persist its
		// sidecar before triggering a manual tick, advancing the clock, and
		// killing the process with SIGKILL.
		if err := d.checkBackgroundPaused(ctx, client, srv.rec, srv.worker, life, true); err != nil {
			return err
		}
		if err := d.openQuiesceObs(srv.dir, life, srv.rec.position(), true, d.tLife1); err != nil {
			return err
		}
		op := workload.BackupTriggerScheduleOp(d.marker())
		if err := d.sendOps(ctx, client, srv.rec, 0, life, "quiesce-trigger", []workload.TxOp{op}); err != nil {
			return err
		}
		if err := d.advance(srv.ctl, time.Minute); err != nil {
			return err
		}
		srv.jumped()
		<-clock.NewTimer(clock.Real{}, 100*time.Millisecond).C()
		return srv.kill()
	case 2:
		d.now = d.tLife2
		// Life 2 must recover with background_paused persisted from life 1,
		// settle the overdue INFLIGHT receipts carried across life-1 SIGKILL
		// while still paused, then verify RESUME BACKGROUND clears pause.
		if err := d.checkBackgroundPaused(ctx, client, srv.rec, srv.worker, life, true); err != nil {
			return err
		}
		if err := d.openQuiesceObs(srv.dir, life, srv.rec.position(), true, d.tLife1); err != nil {
			return err
		}
		<-clock.NewTimer(clock.Real{}, 100*time.Millisecond).C()
		if len(d.defects) == 0 && len(d.overdueInFlight) != 5 {
			return fmt.Errorf("life %d carried %d overdue INFLIGHT receipts, want 5", life, len(d.overdueInFlight))
		}
		cw := &consumerWorker{
			w: srv.worker, life: life, consumer: quiesceConsumer, oneTenant: d.src,
			rng: rand.New(rand.NewPCG(0, 0)), rec: srv.rec, client: client,
			markers: consumerMarkers, layout: srv.layout, acked: map[string]int{}, termed: map[string]int{},
		}
		actions := []string{history.SettleAck, history.SettleNak, history.SettleDefer, history.SettleTerm, history.SettleExtend}
		allSettled := len(d.overdueInFlight) == len(actions)
		for i := range min(len(d.overdueInFlight), len(actions)) {
			action := actions[i]
			if err := cw.settle(ctx, d.overdueInFlight[i], history.Settlement{Receipt: d.overdueInFlight[i].GetReceipt(), Action: action}); err != nil {
				return err
			}
			if !cw.settled {
				allSettled = false
				if len(d.defects) == 0 {
					return fmt.Errorf("life %d overdue %s of delivery %d while paused did not take effect", life, action, i)
				}
			}
		}
		d.life2Settled = allSettled
		if err := d.controlBG(ctx, client.db, srv.rec, srv.worker, life, "RESUME", true); err != nil {
			return err
		}
		if err := d.closeQuiesceObs(srv.dir, life, srv.rec.position()); err != nil {
			return err
		}
		if err := d.checkBackgroundPaused(ctx, client, srv.rec, srv.worker, life, false); err != nil {
			return err
		}
		d.life2Resumed = true
		return d.advance(srv.ctl, 2*time.Second)
	default:
		return nil
	}
}

func writeQuiesceSidecar(dir string, sc history.BackupSidecar) error {
	return history.WriteBackupSidecarFile(filepath.Join(dir, fmt.Sprintf("life-%d.quiesce.json", sc.Life)), sc)
}
