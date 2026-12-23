package harness

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// A run of the Schedules is a run on a server, in the test-only build,
// whose clock of the operating system, as the server reads it, stands
// still from the start of each life, and moves only when the drive of the
// run moves it. Its first life runs the setup of the load, which creates
// the Consumers and the Queues of the load, creates the Schedules of
// scheduleCreates, and then runs the drive (scheduleDrive) on one worker:
//
//   - The prologue goes through the paths of the firing once, on sc_run,
//     whose cron expression fires each minute: a firing; a time counted as
//     'STILL_RUNNING' while the cron tick before it waits; a TERM that moves
//     that tick to the DLQ, after which the next time fires; a REDRIVE of
//     the tick and a TRIGGER SCHEDULE, whose ticks wait while the next time
//     fires; three times that pass at once, of which one fires and two are
//     counted as 'MISSED'; a PAUSE SCHEDULE right after the clock passed a
//     time, two times that pass while the Schedule is paused, a TRIGGER
//     SCHEDULE whose tick a worker takes while it is paused, and a RESUME
//     SCHEDULE, after which the next time fires. With fill, the prologue
//     also fills sc_full, whose max_size is the least, with ticks of
//     TRIGGER SCHEDULE, so that its firing waits with 'BUFFER_FULL', takes
//     one tick, after which the firing adds the tick of the latest time, and
//     pauses it while it waits again, which counts the times as 'MISSED'.
//     With a clock fault, it moves the clock back before the leader time,
//     and forward past it.
//   - Then the drive sends scheduleSteps random requests on sc_run and
//     sc_alt, whose rule ALTER SCHEDULE changes: moves of the clock,
//     TRIGGER SCHEDULE with and without AT in batches and Transactions with
//     an EMIT to a Queue and a write of a table, deliveries that a worker
//     settles with ACK, NAK, DEFER, TERM, or Extend, on their own or in a
//     transaction with a write of a table and an EMIT, or keeps,
//     PAUSE and RESUME SCHEDULE, REDRIVE and DELETE of the DLQ, reads of
//     the views and of the ticks, and the refusals of scheduleRefusals.
//   - With a kill, the drive ends with a move of the clock past a time of
//     sc_run, waits until the firing counted it, and ends the server with
//     SIGKILL.
//
// The next life starts the server with the clock some scheduled times
// later, so that several times passed while the server was stopped, and
// reads every table of the load, the views of the Schedules, and the ticks
// and the DLQ of sc_run.
//
// After each move of the clock, the drive reads system.schedule_stats until
// the firing of each Schedule that runs took the times that passed: its
// next_at is after the clock, or it waits with 'BUFFER_FULL'.

// The Schedules of the load.
const (
	schedRun  = "sc_run"
	schedAlt  = "sc_alt"
	schedFull = "sc_full"
)

// scheduleCreates are the CREATE SCHEDULE statements of the load. The setup
// creates sc_run and sc_alt, and the drive sc_full. sc_run
// fires each minute, and moves a tick to its DLQ after two deliveries;
// sc_alt has two in process at once, and ALTER SCHEDULE switches its rule
// among scheduleAltRules; sc_full has the least max_size, which 16,384
// ticks fill.
var scheduleCreates = map[string]string{
	schedRun:  "CREATE SCHEDULE " + schedRun + " WITH (cron = '* * * * *', ack_wait = '30 seconds', max_deliver = 2, retry_delay_min = '1 second', retry_delay_max = '2 seconds')",
	schedAlt:  "CREATE SCHEDULE " + schedAlt + " WITH (cron = '*/2 * * * *', time_zone = 'Asia/Kolkata', max_inflight = 2)",
	schedFull: "CREATE SCHEDULE " + schedFull + " WITH (cron = '* * * * *', max_size = '1 MiB')",
}

// scheduleAltRules are the rules that ALTER SCHEDULE gives sc_alt.
var scheduleAltRules = []string{
	"cron = '*/2 * * * *', time_zone = 'Asia/Kolkata'",
	"cron = '*/3 * * * *'",
	"cron = '1-59/2 * * * *', time_zone = 'Asia/Tokyo'",
}

// fullTicks is the number of the ticks that fill sc_full, and fillBatch
// the TRIGGER SCHEDULE statements of one batch of the fill.
const (
	fullTicks = 1 << 20 / 64
	fillBatch = 1024
)

// The pace and the size of the drive. scheduleSteps is the number of the
// random requests after the prologue. scheduleMaxAdvance bounds the moves
// of the clock of a life, and scheduleStopGap the time that passes while
// the server is stopped, plus a random time up to it. scheduleTakeWait is
// how long a worker waits for a delivery, and scheduleSettleTries the most
// reads of system.schedule_stats after a move of the clock,
// scheduleSettlePoll apart.
const (
	scheduleSteps       = 20
	scheduleMaxAdvance  = 70 * time.Minute
	scheduleStopGap     = 5 * time.Minute
	scheduleTakeWait    = 300 * time.Millisecond
	scheduleSettleTries = 2000
	scheduleSettlePoll  = 2 * time.Millisecond
)

// streamScheduleDrive is the stream of the random numbers of the drive.
const streamScheduleDrive = workload.StreamConsumerWorkers + 2<<16

// scheduleFault is the fault of a run of the Schedules.
type scheduleFault int

const (
	// scheduleKill ends the first life with SIGKILL right after a firing.
	scheduleKill scheduleFault = iota
	// scheduleClock moves the clock of the server back before its leader
	// time in the first life.
	scheduleClock
	// scheduleNone injects no fault.
	scheduleNone
	// scheduleBrief injects no fault, and the drive only fires sc_run once,
	// and runs the firing again at the same minute (brief). A defect that makes the firing add ticks with no end fills
	// the run with them, so its runs keep short.
	scheduleBrief
	// scheduleDiskFull verifies blocked_reason = 'DISK_FULL' across cron steps
	// without filling BUFFER_FULL, then restores free space and verifies one
	// latest tick fires with the earlier due times skipped as 'MISSED'.
	scheduleDiskFull
)

// scheduleFaultRun returns the run of the Schedules with the fault kind.
func scheduleFaultRun(kind scheduleFault) func(context.Context, string, Seed, []string) (*Result, int, error) {
	return func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		if !testport.Enabled {
			return nil, 0, errors.New("a run of the Schedules moves the clock of the server, which needs the test-only build; run the tests with -tags osmiatest")
		}
		return runServerFault(ctx, root, scheduleRun(s, kind, false, scheduleSteps, defects))
	}
}

// ScheduleBufferRun is the run of the Schedules of the seed s, with the
// defect switches defects, that fills sc_full, with no fault. The ticks of
// the fill make each pass of the server over the times of its Consumers
// longer, so the runs of the faults do not fill sc_full: this run alone
// reaches ScheduleBufferSceneNames.
func ScheduleBufferRun(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
	if !testport.Enabled {
		return nil, 0, errors.New("a run of the Schedules moves the clock of the server, which needs the test-only build; run the tests with -tags osmiatest")
	}
	return runServerFault(ctx, root, scheduleRun(s, scheduleNone, true, 0, defects))
}

// scheduleRun returns the run of the Schedules of the seed s with the fault
// kind, which fills sc_full with fill, and sends steps random requests after
// the prologue. A first life that fills sc_full has no small thresholds:
// the fill writes 1 MiB of ticks, and the test-only build reads the whole
// state of a shard at each step of its storage engine, so the many steps of
// the small thresholds make that life take minutes with the race detector.
func scheduleRun(s Seed, kind scheduleFault, fill bool, steps int, defects []string) serverRun {
	rng := s.Rand(streamScheduleDrive)
	start := clock.Real{}.Now().Truncate(time.Minute).Add(10 * time.Second)
	stopped := start.Add(scheduleMaxAdvance + scheduleStopGap + time.Duration(rng.Int64N(int64(scheduleStopGap))))
	d := &scheduleDrive{kind: kind, fill: fill, steps: steps, now: start, start: start, rng: rng, paused: map[string]bool{}}
	return serverRun{
		seed: s, defects: defects,
		lives: []serverLife{{load: true, small: !fill, clockAt: start, control: kind == scheduleDiskFull}, {small: true, clockAt: stopped}},
		script: func(_ workload.TxLoad, p *workload.Planner) []workload.TxOp {
			d.p = p
			var steps []history.Step
			for _, name := range []string{schedRun, schedAlt} {
				steps = append(steps, history.Step{SQL: scheduleCreates[name]})
			}
			return []workload.TxOp{p.DDLOp(steps)}
		},
		drive: d.run,
		reads: scheduleReads,
	}
}

// scheduleReads returns the reads of the Schedules that each life without
// load sends: the views of the Schedules, and the ticks and the DLQ of
// sc_run.
func scheduleReads() []workload.TxOp {
	return []workload.TxOp{scheduleStatsOp(), scheduleDefsOp(), unsettledTicksOp(schedRun), deadTicksOp(schedRun)}
}

func scheduleStatsOp() workload.TxOp {
	return workload.QueryStepOp("", history.Step{SQL: workload.ScheduleStatsSQL})
}

func scheduleDefsOp() workload.TxOp {
	return workload.QueryStepOp("", history.Step{SQL: "SELECT schedule_name, cron, time_zone FROM system.schedules ORDER BY schedule_name"})
}

func unsettledTicksOp(name string) workload.TxOp {
	return workload.QueryStepOp("", history.Step{SQL: workload.UnsettledTicksSQL(name)})
}

func deadTicksOp(name string) workload.TxOp {
	return workload.QueryStepOp("", history.Step{SQL: "SELECT _event_id, _scheduled_at, _trigger FROM dead_letters(" + name + ")"})
}

type scheduleBlockedKind int

const (
	scheduleNotBlocked scheduleBlockedKind = iota
	scheduleBlockedBufferFull
	scheduleBlockedDiskFull
)

// scheduleStat is the state of the firing of a Schedule, as
// system.schedule_stats shows it.
type scheduleStat struct {
	paused  bool
	blocked scheduleBlockedKind
	hasNext bool
	next    time.Time
	last    time.Time
	skipped uint64
}

// scheduleDrive is the drive of a run of the Schedules.
type scheduleDrive struct {
	kind   scheduleFault
	fill   bool
	steps  int
	rng    *rand.Rand
	p      *workload.Planner
	s      scriptServer
	client *serverClient
	// now is the time of the clock of the server, and start its time at
	// the start of the life.
	now, start time.Time
	workers    map[string]*consumerWorker
	paused     map[string]bool
}

// run runs the drive on the server srv.
func (d *scheduleDrive) run(ctx context.Context, srv scriptServer) (err error) {
	d.s = srv
	if d.client, err = newServerClient(srv.addr, history.EntryGRPC, srv.auth); err != nil {
		return err
	}
	defer d.client.close()
	d.workers = map[string]*consumerWorker{}
	for k, name := range []string{schedRun, schedAlt, schedFull} {
		d.workers[name] = &consumerWorker{
			w: srv.worker + 1 + k, consumer: name, layout: srv.layout, rng: rand.New(rand.NewPCG(uint64(k), 0)), rec: srv.rec, client: d.client,
			markers: consumerMarkers + int64(len(consumerWorkerOf)+1+k)*consumerMarkerSpan, acked: map[string]int{}, termed: map[string]int{},
		}
	}
	if d.kind == scheduleBrief {
		return d.brief(ctx)
	}
	if d.kind == scheduleDiskFull {
		return d.diskFullWait(ctx)
	}
	steps := []func(context.Context) error{d.prologue}
	if d.fill {
		steps = append(steps, d.bufferFull)
	}
	if d.kind == scheduleClock {
		steps = append(steps, d.clockBack)
	}
	steps = append(steps, d.random)
	if d.kind == scheduleKill {
		steps = append(steps, d.killAfterTick)
	} else {
		steps = append(steps, d.resumeAll)
	}
	for _, step := range steps {
		if err := step(ctx); err != nil {
			return err
		}
	}
	return nil
}

// send sends op as the worker of the drive, and returns its outcome, the
// reason of its error, and its answer.
func (d *scheduleDrive) send(ctx context.Context, op workload.TxOp) (history.Outcome, string, *history.Response, error) {
	return d.client.sendOp(ctx, 0, d.s.worker, op, "", d.s.rec)
}

// sendAll sends ops one after the other.
func (d *scheduleDrive) sendAll(ctx context.Context, ops ...workload.TxOp) error {
	for _, op := range ops {
		if _, _, _, err := d.send(ctx, op); err != nil {
			return err
		}
	}
	return nil
}

// advance moves the clock of the server forward by by, within
// scheduleMaxAdvance from the start of the life, and waits until the
// firing took the times that passed.
func (d *scheduleDrive) advance(ctx context.Context, by time.Duration) error {
	if err := d.move(by); err != nil {
		return err
	}
	_, err := d.settle(ctx)
	return err
}

// move moves the clock of the server forward by by, within
// scheduleMaxAdvance from the start of the life.
func (d *scheduleDrive) move(by time.Duration) error {
	by = min(by, d.start.Add(scheduleMaxAdvance).Sub(d.now))
	if by <= 0 {
		return nil
	}
	if _, err := d.s.ctl.do(controlRequest{Op: "clock", Name: testport.OsClock, Advance: by.String()}); err != nil {
		return fmt.Errorf("move the clock of the server forward by %s: %w", by, err)
	}
	d.now = d.now.Add(by)
	return nil
}

// stats reads system.schedule_stats, and returns the state of each
// Schedule by its name, or nil when the read did not succeed.
func (d *scheduleDrive) stats(ctx context.Context) (map[string]scheduleStat, error) {
	o, _, res, err := d.send(ctx, scheduleStatsOp())
	if err != nil || o != history.OK || res == nil || len(res.Results) != 1 {
		return nil, err
	}
	out := map[string]scheduleStat{}
	for _, row := range res.Results[0].Rows {
		if len(row) != workload.ScheduleStatsColumns || row[0].String == nil {
			continue
		}
		blocked := scheduleNotBlocked
		if row[4].String != nil {
			switch *row[4].String {
			case "BUFFER_FULL":
				blocked = scheduleBlockedBufferFull
			case "DISK_FULL":
				blocked = scheduleBlockedDiskFull
			}
		}
		st := scheduleStat{
			paused:  row[1].String != nil && *row[1].String == check.StatePaused,
			blocked: blocked,
		}
		if t, ok := workload.ValueTime(row[3]); ok {
			st.hasNext, st.next = true, t
		}
		st.last, _ = workload.ValueTime(row[5])
		if row[6].Uint64 != nil {
			st.skipped = *row[6].Uint64
		}
		out[*row[0].String] = st
	}
	return out, nil
}

// settle reads system.schedule_stats until the firing of each Schedule
// that runs took the times that passed up to the clock: it is paused,
// waits with 'BUFFER_FULL' or 'DISK_FULL', or has its next time after the
// clock. It returns the last state that it read.
func (d *scheduleDrive) settle(ctx context.Context) (map[string]scheduleStat, error) {
	var last map[string]scheduleStat
	for range scheduleSettleTries {
		st, err := d.stats(ctx)
		if err != nil {
			return nil, err
		}
		if st != nil {
			last = st
			if !slices.ContainsFunc(slices.Collect(maps.Values(st)), func(s scheduleStat) bool {
				return !s.paused && s.blocked == scheduleNotBlocked && s.hasNext && !s.next.After(d.now)
			}) {
				return st, nil
			}
		}
		<-clock.NewTimer(clock.Real{}, scheduleSettlePoll).C()
	}
	return last, nil
}

// control sends PAUSE or RESUME SCHEDULE name with Control, with a batch
// that writes a marker to the Global Shard after a PAUSE and before a
// RESUME. The checks of the Schedules place the entries of the firing
// between the PAUSE and the RESUME by these batches, which the Global Shard
// commits in order with them. A PAUSE goes right after the move of the
// clock before it, so that it counts the time that passed.
func (d *scheduleDrive) control(ctx context.Context, action, name string) error {
	if action == workload.ActionResume {
		if err := d.sendAll(ctx, d.globalMarkerOp()); err != nil {
			return err
		}
	}
	r, err := sendControl(ctx, d.client.db, d.s.rec, d.s.worker, 0, action, workload.KindSchedule, name)
	if err != nil {
		return err
	}
	if r.Outcome == history.OK {
		d.paused[name] = action == workload.ActionPause
	}
	if action == workload.ActionPause {
		return d.sendAll(ctx, d.globalMarkerOp())
	}
	return nil
}

// globalMarkerOp returns a batch without a tenant that inserts its marker
// into a global table.
func (d *scheduleDrive) globalMarkerOp() workload.TxOp {
	return workload.ExecuteTxOp("", d.p.Marked(nil)...)
}

// triggerStep returns TRIGGER SCHEDULE name, with AT at when at is not
// zero.
func triggerStep(name string, at time.Time) history.Step {
	if at.IsZero() {
		return history.Step{SQL: "TRIGGER SCHEDULE " + name}
	}
	return history.Step{SQL: "TRIGGER SCHEDULE " + name + " AT $p1", Params: []history.Value{history.TimestampValue(at.Unix(), int32(at.Nanosecond()))}}
}

// triggerOp returns a batch without a tenant that triggers name, emits an
// event to the global Queue ev_gq, and inserts its marker into a global
// table.
func (d *scheduleDrive) triggerOp(name string, at time.Time) workload.TxOp {
	op := d.p.EventsOf("", workload.GqueueName, workload.CwJobType, 1, 8, "")
	ex, _ := op.ExecuteTx()
	ex.Steps = append([]history.Step{triggerStep(name, at)}, ex.Steps...)
	op.Body = ex
	return op
}

// take opens a stream of Consume of the Schedule name with one credit,
// takes up to n deliveries, each within scheduleTakeWait, and settles each
// with settle, which gets a credit for the next one. It ends the stream,
// and returns the number of the deliveries that it took.
func (d *scheduleDrive) take(ctx context.Context, name string, n int, settle func(*consumerWorker, *osmiav1.DeliveredMessage) error) (int, error) {
	cw := d.workers[name]
	if err := cw.openWith(ctx, 1); err != nil {
		return 0, fmt.Errorf("open a stream of Consume of %s: %w", name, err)
	}
	took := 0
	for took < n {
		msg, err := d.next(cw)
		if err != nil || msg == nil {
			return took, errors.Join(err, cw.closeConn())
		}
		cw.record(msg)
		took++
		if err := settle(cw, msg); err != nil {
			return took, errors.Join(err, cw.closeConn())
		}
		if took < n {
			// A credit after the last delivery would let the server deliver
			// one more tick to the stream that ends, which then stays in
			// process until its ack_wait passes.
			cw.conn.credit(1)
		}
	}
	return took, cw.closeConn()
}

// next waits up to scheduleTakeWait for the next delivery of the stream of
// cw, and returns nil when none comes.
func (d *scheduleDrive) next(cw *consumerWorker) (*osmiav1.DeliveredMessage, error) {
	deadline := clock.Real{}.Now().Add(scheduleTakeWait)
	for {
		msg, ok, ended := cw.conn.take()
		switch {
		case ok:
			return msg, nil
		case ended || clock.Real{}.Now().After(deadline):
			return nil, nil
		}
		<-clock.NewTimer(clock.Real{}, consumerPoll).C()
	}
}

// settleWith returns a settle function of take that settles a delivery
// with the action action on its own.
func settleWith(action string) func(*consumerWorker, *osmiav1.DeliveredMessage) error {
	return func(cw *consumerWorker, msg *osmiav1.DeliveredMessage) error {
		return cw.settle(context.Background(), msg, history.Settlement{Receipt: msg.GetReceipt(), Action: action})
	}
}

// drain takes and ACKs the ticks of name that wait, until none comes, up
// to drainLimit ticks.
func (d *scheduleDrive) drain(ctx context.Context, name string) error {
	_, err := d.take(ctx, name, drainLimit, settleWith(history.SettleAck))
	return err
}

// drainLimit is the most ticks of one drain. The drive gives a Schedule
// far fewer ticks; a defect can give it more.
const drainLimit = 64

// brief fires sc_run once, moves the clock three times by 10 seconds
// within the same minute, after each of which the pass of the server over
// the times runs again, and takes the ticks.
func (d *scheduleDrive) brief(ctx context.Context) error {
	if err := d.advance(ctx, time.Minute); err != nil {
		return err
	}
	for range 3 {
		if err := d.advance(ctx, 10*time.Second); err != nil {
			return err
		}
	}
	return d.drain(ctx, schedRun)
}

// prologue goes through the paths of the firing of sc_run, as the comment
// of the runs of the Schedules says.
func (d *scheduleDrive) prologue(ctx context.Context) error {
	// A firing, and a time that passes while its tick waits.
	if err := d.advance(ctx, time.Minute); err != nil {
		return err
	}
	if err := d.advance(ctx, time.Minute); err != nil {
		return err
	}
	// The tick moves to the DLQ, and the next time fires.
	if _, err := d.take(ctx, schedRun, 1, settleWith(history.SettleTerm)); err != nil {
		return err
	}
	if err := d.advance(ctx, time.Minute); err != nil {
		return err
	}
	// A REDRIVE and a manual tick wait while the next time fires.
	if err := d.sendAll(ctx, workload.ExecuteTxOp("", d.p.Marked([]history.Step{{SQL: "REDRIVE FROM dead_letters(" + schedRun + ")"}})...), d.triggerOp(schedRun, time.Time{})); err != nil {
		return err
	}
	if _, err := d.take(ctx, schedRun, 1, settleWith(history.SettleAck)); err != nil {
		return err
	}
	if err := d.advance(ctx, time.Minute); err != nil {
		return err
	}
	if err := d.drain(ctx, schedRun); err != nil {
		return err
	}
	// Three times pass at once: one fires, and two are missed. The ACK of
	// its tick wakes the firing again at the same clock.
	if err := d.advance(ctx, 3*time.Minute); err != nil {
		return err
	}
	if err := d.drain(ctx, schedRun); err != nil {
		return err
	}
	if _, err := d.settle(ctx); err != nil {
		return err
	}
	// A PAUSE right after a time passed, two times while paused, a manual
	// tick while paused, and a RESUME.
	if err := d.move(time.Minute); err != nil {
		return err
	}
	if err := d.control(ctx, workload.ActionPause, schedRun); err != nil {
		return err
	}
	d.s.scenes[check.SceneSchedulePauseRace]++
	if err := d.advance(ctx, 2*time.Minute); err != nil {
		return err
	}
	if err := d.sendAll(ctx, d.triggerOp(schedRun, time.Time{})); err != nil {
		return err
	}
	if err := d.drain(ctx, schedRun); err != nil {
		return err
	}
	if err := d.control(ctx, workload.ActionResume, schedRun); err != nil {
		return err
	}
	if err := d.advance(ctx, time.Minute); err != nil {
		return err
	}
	return d.drain(ctx, schedRun)
}

// bufferFull creates sc_full and fills it until its firing waits with
// 'BUFFER_FULL', as the comment of the runs of the Schedules says, and
// drops it.
func (d *scheduleDrive) bufferFull(ctx context.Context) error {
	if err := d.sendAll(ctx, d.p.DDLOp([]history.Step{{SQL: scheduleCreates[schedFull]}})); err != nil {
		return err
	}
	for range fullTicks / fillBatch {
		steps := make([]history.Step, fillBatch)
		for k := range steps {
			steps[k] = triggerStep(schedFull, time.Time{})
		}
		if err := d.sendAll(ctx, workload.ExecuteTxOp("", d.p.Marked(steps)...)); err != nil {
			return err
		}
	}
	// The ticks fill max_size: one more fails with BUFFER_FULL, and the
	// firing waits. A PAUSE counts the times that wait as 'MISSED', and
	// after the RESUME the firing waits again until a worker takes a tick.
	if err := d.sendAll(ctx, d.triggerOp(schedFull, time.Time{})); err != nil {
		return err
	}
	if err := d.advance(ctx, 2*time.Minute); err != nil {
		return err
	}
	if err := d.control(ctx, workload.ActionPause, schedFull); err != nil {
		return err
	}
	if err := d.control(ctx, workload.ActionResume, schedFull); err != nil {
		return err
	}
	if err := d.advance(ctx, 2*time.Minute); err != nil {
		return err
	}
	if err := d.room(ctx, schedFull); err != nil {
		return err
	}
	if err := d.fired(ctx, schedFull); err != nil {
		return err
	}
	return d.sendAll(ctx, d.p.DDLOp([]history.Step{{SQL: "DROP SCHEDULE " + schedFull}}))
}

// room takes ticks of name one at a time, each with an ACK, until an ACK
// takes effect, in up to scheduleRoomTries streams of Consume. A stream
// can end with no delivery when the server is slow.
func (d *scheduleDrive) room(ctx context.Context, name string) error {
	for range scheduleRoomTries {
		took, err := d.take(ctx, name, 1, settleWith(history.SettleAck))
		if err != nil {
			return err
		}
		if took == 1 && d.workers[name].settled {
			return nil
		}
	}
	return fmt.Errorf("take a tick of %s and ACK it: %d streams of Consume gave no tick that an ACK settled", name, scheduleRoomTries)
}

// scheduleRoomTries is the most streams of Consume of room.
const scheduleRoomTries = 20

// fired reads system.schedule_stats until the firing of name took the
// times that passed up to the clock and does not wait: it has its next
// time after the clock. The firing that ends a wait for room runs after
// the ACK that made the room, so settle, which stops at a firing that
// waits, does not wait for it.
func (d *scheduleDrive) fired(ctx context.Context, name string) error {
	for range scheduleSettleTries {
		st, err := d.stats(ctx)
		if err != nil {
			return err
		}
		if s, ok := st[name]; ok && s.blocked == scheduleNotBlocked && s.hasNext && s.next.After(d.now) {
			return nil
		}
		<-clock.NewTimer(clock.Real{}, scheduleSettlePoll).C()
	}
	return nil
}

// diskFullWait drops free disk space below disk_write_stop_bytes, advances
// os_clock across three cron minutes to verify blocked_reason = 'DISK_FULL'
// without firing or skipping, restores free space to harnessDefaultAvailBytes,
// and waits for one latest tick to fire with the earlier two minutes skipped
// as 'MISSED'.
func (d *scheduleDrive) diskFullWait(ctx context.Context) error {
	stopBytes, err := readDiskWriteStopBytes(ctx, d.s.addr, d.s.auth)
	if err != nil {
		return err
	}
	var sc diskSpaceController
	winIdx, err := sc.setFull(d.s.ctl, d.s.rec, 0, stopBytes/2, stopBytes)
	if err != nil {
		return err
	}
	if err := d.move(3 * time.Minute); err != nil {
		return err
	}
	blocked, err := d.settle(ctx)
	if err != nil {
		return err
	}
	stBlocked, hasBlocked := blocked[schedRun]
	enteredDiskFull := hasBlocked && stBlocked.blocked == scheduleBlockedDiskFull && stBlocked.skipped == 0
	if !enteredDiskFull {
		d.s.violate(history.Violation{
			Check:     history.CheckNameHistory,
			Invariant: "OP-2",
			Message:   fmt.Sprintf("during disk-full window, %s stats = %+v (present=%t), want blocked_reason = 'DISK_FULL' and skipped = 0", schedRun, stBlocked, hasBlocked),
		})
	}
	if err := sc.clearToHigh(d.s.ctl, d.s.rec, winIdx, stopBytes); err != nil {
		return err
	}
	if err := d.fired(ctx, schedRun); err != nil {
		return err
	}
	after, err := d.stats(ctx)
	if err != nil {
		return err
	}
	stAfter, hasAfter := after[schedRun]
	recovered := hasAfter && stAfter.blocked == scheduleNotBlocked && stAfter.hasNext && stAfter.next.After(d.now) && stAfter.skipped == 2 && !stAfter.last.IsZero()
	if enteredDiskFull && recovered {
		return d.drain(ctx, schedRun)
	}
	if !enteredDiskFull {
		// OP-2 violation was already recorded above; return nil so post-run
		// schedulecheck still runs and flags CR-3 under
		// schedule_skips_when_disk_full.
		return nil
	}
	return fmt.Errorf("after disk space recovery, %s stats = %+v (present=%t), want not blocked, last set, next > %s, and skipped = 2", schedRun, stAfter, hasAfter, d.now)
}

// clockBack moves the clock of the server back before its leader time,
// forward by less than it went back, and forward past the next scheduled
// time of sc_run. It counts SceneScheduleClockBack when the firing took a
// time after the clock came back.
func (d *scheduleDrive) clockBack(ctx context.Context) error {
	before, err := d.settle(ctx)
	if err != nil {
		return err
	}
	back := d.now.Add(-3 * time.Minute)
	if _, err := d.s.ctl.do(controlRequest{Op: "clock", Name: testport.OsClock, Set: back.UTC().Format(time.RFC3339Nano)}); err != nil {
		return fmt.Errorf("move the clock of the server back: %w", err)
	}
	high := d.now
	d.now = back
	d.s.jumped()
	if err := d.move(time.Minute); err != nil {
		return err
	}
	if _, err := d.stats(ctx); err != nil {
		return err
	}
	if err := d.move(high.Sub(d.now) + time.Minute); err != nil {
		return err
	}
	after, err := d.settle(ctx)
	if err != nil {
		return err
	}
	if b, a := before[schedRun], after[schedRun]; a.last.After(b.last) && a.last.After(high) {
		d.s.scenes[check.SceneScheduleClockBack]++
	}
	return nil
}

// random sends the refusals and the random requests of the drive.
func (d *scheduleDrive) random(ctx context.Context) error {
	if err := d.refusals(ctx); err != nil {
		return err
	}
	for range d.steps {
		if err := d.step(ctx); err != nil {
			return err
		}
	}
	return nil
}

// step sends one random request of the drive.
func (d *scheduleDrive) step(ctx context.Context) error {
	name := schedRun
	if d.rng.IntN(2) == 0 {
		name = schedAlt
	}
	switch k := d.rng.IntN(100); {
	case k < 20:
		return d.advance(ctx, time.Duration(d.rng.IntN(150))*time.Second)
	case k < 30:
		var at time.Time
		if d.rng.IntN(2) == 0 {
			at = d.now.Add(time.Duration(d.rng.IntN(7200)-3600) * time.Second).Truncate(time.Microsecond)
		}
		return d.sendAll(ctx, d.triggerOp(name, at))
	case k < 35:
		base := d.triggerOp(name, time.Time{})
		op := workload.InteractiveTxOp(base.Tenant, base.Steps()...)
		tx, _ := op.Transaction()
		tx.Mode = workload.TxReadWrite(d.rng.IntN(3) == 0)
		op.Body = tx
		return d.sendAll(ctx, op)
	case k < 60:
		_, err := d.take(ctx, name, 1+d.rng.IntN(2), d.randomSettle)
		return err
	case k < 70:
		action := workload.ActionPause
		if d.paused[name] {
			action = workload.ActionResume
		}
		return d.control(ctx, action, name)
	case k < 75:
		return d.sendAll(ctx, d.p.DDLOp([]history.Step{{SQL: "ALTER SCHEDULE " + schedAlt + " SET (" + scheduleAltRules[d.rng.IntN(len(scheduleAltRules))] + ")"}}))
	case k < 80:
		return d.sendAll(ctx, workload.ExecuteTxOp("", d.p.Marked([]history.Step{{SQL: "REDRIVE FROM dead_letters(" + schedRun + ")"}})...))
	case k < 83:
		return d.sendAll(ctx, workload.ExecuteTxOp("", d.p.Marked([]history.Step{{SQL: "DELETE FROM dead_letters(" + schedRun + ")"}})...))
	default:
		return d.sendAll(ctx, []workload.TxOp{scheduleStatsOp(), scheduleDefsOp(), unsettledTicksOp(name), deadTicksOp(name)}[d.rng.IntN(4)])
	}
}

// randomSettle settles the delivery msg of cw with a random action, on its
// own or in a transaction with a write of a table and an EMIT (settleOp), or
// keeps it.
func (d *scheduleDrive) randomSettle(cw *consumerWorker, msg *osmiav1.DeliveredMessage) error {
	ctx := context.Background()
	s := history.Settlement{Receipt: msg.GetReceipt()}
	actions := []string{history.SettleAck, history.SettleAck, history.SettleAck, history.SettleNak, history.SettleDefer, history.SettleTerm}
	switch k := d.rng.IntN(10); {
	case k < 3:
		method := history.MethodExecuteTx
		if d.rng.IntN(2) == 0 {
			method = history.MethodTransaction
		}
		return cw.settleBatch(ctx, msg, actions[d.rng.IntN(len(actions))], method, method == history.MethodTransaction && d.rng.IntN(4) == 0)
	case k < 5:
		s.Action = history.SettleAck
	case k < 6:
		s.Action = history.SettleNak
	case k < 7:
		delay := int64(d.rng.IntN(90)) * 1_000_000
		s.Action, s.DelayMicros = history.SettleDefer, &delay
	case k < 8:
		s.Action = history.SettleTerm
	case k < 9:
		if err := cw.settle(ctx, msg, history.Settlement{Receipt: msg.GetReceipt(), Action: history.SettleExtend}); err != nil {
			return err
		}
		s.Action = history.SettleAck
	default:
		// The worker keeps the delivery, which stays in process until its
		// ack_wait passes.
		return nil
	}
	return cw.settle(ctx, msg, s)
}

// ScheduleRefusalSceneNames are the refusals of the Schedules.
var ScheduleRefusalSceneNames = []string{
	workload.RefusalScheduleEmit, workload.RefusalScheduleCancel, workload.RefusalScheduleRead, workload.RefusalScheduleTriggerTenant, workload.RefusalScheduleTriggerNull,
}

// refusals sends the requests that a Schedule does not take, each once.
func (d *scheduleDrive) refusals(ctx context.Context) error {
	cw := d.workers[schedRun]
	invalid, value := reasons.InvalidRequest.Reason(), reasons.InvalidValue.Reason()
	for _, r := range []struct {
		step, tn string
		st       history.Step
		want     string
	}{
		{workload.RefusalScheduleEmit, "", history.Step{SQL: "EMIT INTO " + schedRun}, invalid},
		{workload.RefusalScheduleCancel, "", history.Step{SQL: "CANCEL ON " + schedRun + " NAMED 'n'"}, invalid},
		{workload.RefusalScheduleTriggerTenant, workload.FirstTenant, history.Step{SQL: "TRIGGER SCHEDULE " + schedRun}, invalid},
		{workload.RefusalScheduleTriggerNull, "", history.Step{SQL: "TRIGGER SCHEDULE " + schedRun + " AT $p1", Params: []history.Value{history.NullValue()}}, value},
	} {
		if _, err := cw.refuseBatch(ctx, r.step, r.tn, r.st, r.want, "", ""); err != nil {
			return err
		}
	}
	_, err := cw.refuseQuery(ctx, workload.RefusalScheduleRead, "", "SELECT * FROM "+schedRun, "", "")
	return err
}

// resumeAll resumes each Schedule that the drive paused.
func (d *scheduleDrive) resumeAll(ctx context.Context) error {
	for _, name := range []string{schedRun, schedAlt} {
		if d.paused[name] {
			if err := d.control(ctx, workload.ActionResume, name); err != nil {
				return err
			}
		}
	}
	return nil
}

// killDrains is the most rounds of killAfterTick that take the ticks of
// sc_run until it has none that is not settled. A round after the first
// moves the clock by killDrainStep, past the ack_wait of sc_run, first.
const (
	killDrains    = 16
	killDrainStep = 35 * time.Second
)

// drainAll takes the ticks of name until a read of unsettled_events(name)
// returns none, so that no tick holds the firing back. The deliveries that
// the workers kept, deferred, or NAKed come back after their ack_wait or
// their delay, so each round after the first moves the clock past them
// before it takes the ticks. A drain can also end before a tick that waits
// comes, on a busy machine.
func (d *scheduleDrive) drainAll(ctx context.Context, name string) error {
	left := -1
	for round := range killDrains {
		if round > 0 {
			if err := d.advance(ctx, killDrainStep); err != nil {
				return err
			}
		}
		if err := d.drain(ctx, name); err != nil {
			return err
		}
		o, _, res, err := d.send(ctx, unsettledTicksOp(name))
		if err != nil {
			return err
		}
		if o == history.OK && res != nil && len(res.Results) == 1 {
			if left = len(res.Results[0].Rows); left == 0 {
				return nil
			}
		}
	}
	return fmt.Errorf("%s has %d ticks that are not settled after %d rounds of drains", name, left, killDrains)
}

// killAfterTick resumes sc_run, takes its ticks until it has none that is
// not settled, moves the clock past its next time, waits until the firing
// counted it, and ends the server with SIGKILL. It counts
// SceneScheduleKillAfterTick when the firing added a tick before the kill.
func (d *scheduleDrive) killAfterTick(ctx context.Context) error {
	if err := d.resumeAll(ctx); err != nil {
		return err
	}
	if err := d.drainAll(ctx, schedRun); err != nil {
		return err
	}
	before, err := d.settle(ctx)
	if err != nil {
		return err
	}
	if err := d.advance(ctx, time.Minute); err != nil {
		return err
	}
	after, err := d.stats(ctx)
	if err != nil {
		return err
	}
	if err := d.s.kill(); err != nil {
		return err
	}
	if b, a := before[schedRun], after[schedRun]; a.last.After(b.last) && a.skipped == b.skipped {
		d.s.scenes[check.SceneScheduleKillAfterTick]++
	}
	return nil
}
