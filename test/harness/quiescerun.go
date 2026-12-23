package harness

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"path/filepath"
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

const (
	quiesceTakeTries = 2000
	quiesceTakePoll  = 5 * time.Millisecond
)

type quiesceDrive struct {
	src      string
	dst      string
	nextMark int64
	t0       time.Time
	now      time.Time
	tLife1   time.Time
	tLife2   time.Time
	sidecars map[int]*history.BackupSidecar
}

func (d *quiesceDrive) marker() int64 {
	m := d.nextMark
	d.nextMark++
	return m
}

func (d *quiesceDrive) controlBG(ctx context.Context, db controlDB, rec *recorder, w, life int, action string) (*history.ControlRecord, error) {
	return sendControlSQL(ctx, db, rec, w, life, action, "BACKGROUND", "", action+" BACKGROUND")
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
			return got, fmt.Errorf("consume stream of %s ended after %d of %d deliveries", workload.CwFanName, len(got), want)
		case i == quiesceTakeTries:
			return got, fmt.Errorf("consume stream of %s delivered %d of %d events", workload.CwFanName, len(got), want)
		}
		<-clock.NewTimer(clock.Real{}, quiesceTakePoll).C()
	}
	return got, nil
}

func (d *quiesceDrive) recordQuiesceObs(life, startAt int, endAt opt.Val[int], viaCLI bool, pausedAt time.Time) {
	sc := d.sidecars[life]
	if sc == nil {
		sc = &history.BackupSidecar{Life: life}
		d.sidecars[life] = sc
	}
	sc.Observations = append(sc.Observations, history.BackupObservation{
		Kind: history.QuiesceObservation{
			Life:     life,
			StartAt:  startAt,
			EndAt:    endAt,
			ViaCLI:   viaCLI,
			PausedAt: opt.Some(ids.EpochMicrosOf(pausedAt)),
		},
	})
}

// QuiesceFaultRun drives Schedules, delayed/expiring Streams, Consumers
// (ACK/NAK/DEFER/TERM and Extend after ack_wait elapses during pause and
// immediately after RESUME BACKGROUND), and cross-shard Outbox across PAUSE
// BACKGROUND, --quiesce restart, SIGKILL, and TRIGGER SCHEDULE. quiescecheck
// inside CheckRunTransactions is the sole observer of OP-4 and
// quiescecheck.SceneNames.
func QuiesceFaultRun(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
	if !testport.Enabled {
		return nil, 0, errors.New("a quiesce harness run uses the control clock of the test-only build; run the tests with -tags osmiatest")
	}
	layout := sqlmodel.DefaultTenantLayout()
	src, dst, _, _ := workload.BackupTenantPair(layout)
	t0 := time.Date(2026, 6, 1, 11, 0, 0, 0, time.UTC).Add(15 * time.Second)
	// Life 0: client PAUSE BACKGROUND -> settlements/Extend/TRIGGER SCHEDULE/
	// delayed & expiring emits/cross-shard outbox -> RESUME BACKGROUND.
	// Life 1: starts with --quiesce (records background_quiesce_flag) -> SIGKILL.
	// Life 2: restarts still paused, verifies paused state, then RESUME BACKGROUND.
	tLife1 := t0.Add(3 * time.Minute)
	tLife2 := t0.Add(5 * time.Minute)
	d := &quiesceDrive{
		src:      src,
		dst:      dst,
		nextMark: workload.BackupMarkerBase,
		t0:       t0,
		now:      t0,
		tLife1:   tLife1,
		tLife2:   tLife2,
		sidecars: map[int]*history.BackupSidecar{},
	}
	run := serverRun{
		seed:    s,
		defects: defects,
		lives: []serverLife{
			{load: true, clockAt: t0},
			{quiesce: true, clockAt: tLife1, control: true},
			{clockAt: tLife2, control: true},
		},
		script: func(_ workload.TxLoad, p *workload.Planner) []workload.TxOp {
			return []workload.TxOp{
				p.DDLOp([]history.Step{{SQL: "CREATE SCHEDULE IF NOT EXISTS " + workload.BackupSchedule + " WITH (cron = '* * * * *', ack_wait = '5 seconds', max_deliver = 2, retry_delay_min = '1 second', retry_delay_max = '2 seconds')"}}),
			}
		},
		drive: func(ctx context.Context, srv scriptServer) error {
			return d.runLife0(ctx, srv)
		},
		restart: func(ctx context.Context, srv scriptServer, life int) error {
			return d.runRestart(ctx, srv, life)
		},
	}
	res, injected, err := runServerFault(ctx, root, run)
	if res != nil && res.Kept != "" {
		for _, sc := range d.sidecars {
			if werr := writeQuiesceSidecar(res.Kept, *sc); werr != nil {
				err = errors.Join(err, werr)
			}
		}
	}
	return res, injected, err
}

func (d *quiesceDrive) runLife0(ctx context.Context, srv scriptServer) error {
	client, err := newServerClient(srv.addr, history.EntryGRPC, srv.auth)
	if err != nil {
		return err
	}
	defer client.close()

	cw := &consumerWorker{
		w: srv.worker, consumer: workload.CwFanName, oneTenant: d.src,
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
	if err := sendAll(ctx, srv.addr, history.EntryGRPC, srv.auth, 0, 0, preOps, srv.rec); err != nil {
		return err
	}
	if err := cw.open(ctx); err != nil {
		return err
	}
	inFlight, err := d.takeBatch(cw, 5)
	if err != nil {
		return err
	}

	pauseStart := srv.rec.position()
	if _, err := d.controlBG(ctx, client.db, srv.rec, srv.worker, 0, "PAUSE"); err != nil {
		return err
	}
	pauseAt := d.now

	// Emit delayed, expiring, and cross-shard outbox work while paused, and
	// advance past cron minute, delayed visible_at, max_age, and ack_wait.
	pausedOps := []workload.TxOp{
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
	if err := sendAll(ctx, srv.addr, history.EntryGRPC, srv.auth, 0, 0, pausedOps, srv.rec); err != nil {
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
	}

	// Allow autonomous background ticks to attempt work if a defect bypasses
	// background_paused before resuming.
	<-clock.NewTimer(clock.Real{}, 250*time.Millisecond).C()

	if _, err := d.controlBG(ctx, client.db, srv.rec, srv.worker, 0, "RESUME"); err != nil {
		return err
	}
	d.recordQuiesceObs(0, pauseStart, opt.Some(srv.rec.position()), false, pauseAt)

	// Extend the fifth delivery immediately after RESUME BACKGROUND.
	if err := cw.settle(ctx, inFlight[4], history.Settlement{Receipt: inFlight[4].GetReceipt(), Action: history.SettleExtend}); err != nil {
		return err
	}
	return d.advance(srv.ctl, 5*time.Second)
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
		// Life 1 booted with --quiesce; submit a manual trigger and end with
		// SIGKILL so life 2 must recover with background_paused persisted.
		op := workload.BackupTriggerScheduleOp(d.marker())
		if err := sendAll(ctx, srv.addr, history.EntryGRPC, srv.auth, life, 0, []workload.TxOp{op}, srv.rec); err != nil {
			return err
		}
		if err := d.advance(srv.ctl, time.Minute); err != nil {
			return err
		}
		srv.jumped()
		<-clock.NewTimer(clock.Real{}, 100*time.Millisecond).C()
		d.recordQuiesceObs(life, srv.rec.position(), opt.None[int](), true, d.now)
		return srv.kill()
	case 2:
		d.now = d.tLife2
		// Life 2 verifies RESUME BACKGROUND restores normal processing and
		// writes a sidecar snapshot inside the run directory when kept.
		<-clock.NewTimer(clock.Real{}, 100*time.Millisecond).C()
		if _, err := d.controlBG(ctx, client.db, srv.rec, srv.worker, life, "RESUME"); err != nil {
			return err
		}
		return d.advance(srv.ctl, 2*time.Second)
	default:
		return nil
	}
}

func writeQuiesceSidecar(dir string, sc history.BackupSidecar) error {
	return history.WriteBackupSidecarFile(filepath.Join(dir, fmt.Sprintf("life-%d.quiesce.json", sc.Life)), sc)
}
