package harness

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"slices"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"

	"github.com/osmiadb/osmia/internal/environment/clock"
)

// The pauses of the Consumers and the Queues of a run on a server. While
// the workers of the load run, one more worker, the controller, pauses and
// resumes the targets of pauseTargets with Control, one at a time, in up to
// pauseCycles cycles, while the workers of the Consumers take their events:
//
//   - it sends PAUSE, and in about one cycle in three a second PAUSE, which
//     finds the target paused,
//   - it reads the state of the target in its view (pauseStatsOp), emits
//     events of cw.job to the target, which the target holds until the
//     RESUME, and, for a target with dlq, puts an event in its DLQ with
//     INSERT INTO dead_letters() and moves it back with a REDRIVE,
//   - it waits for a few milliseconds, reads the state again, and sends
//     RESUME, in about one cycle in three a second RESUME, and reads the
//     state once more.
//
// The controller also pauses c_idle, which no worker takes, at its start,
// so that it stays paused through a kill of the server in the middle of the
// load and through the recovery of the next life. After the workers of the
// load end, the controller resumes each target of pauseTargets, so that the
// workers of the Consumers take what the targets held, and then c_idle, so
// that a run without a kill ends with the catalog of the serial run. A
// PAUSE or a RESUME that found no server to connect to did not run, so a
// target that a kill left paused stays known as paused. The last life reads
// the state of every Consumer and every Queue.
//
// The controller records each PAUSE and RESUME that it sends in the record
// of the Consumers (ControlRecord). Its batches and Queries go to the
// history as the other requests do.

// pauseTarget is a Consumer or a Queue that the controller pauses: the kind
// and the name of its target, the tenant ref and the Stream of the events
// that it emits to the target while it is paused, and dlq, which says that
// it also puts an event in the DLQ of the target and REDRIVEs it.
type pauseTarget struct {
	kind, name, tenant, stream string
	dlq                        bool
}

// pauseTargets are the targets of the cycles of the controller: c_fan and
// c_work, whose Streams have TENANT KEY, ev_q, which has TENANT KEY and two
// workers, one of them for one tenant, and ev_gq, which has none.
var pauseTargets = []pauseTarget{
	{kind: workload.KindConsumer, name: workload.CwFanName, tenant: workload.FirstTenant, stream: workload.CwFanStream},
	{kind: workload.KindConsumer, name: workload.CwWorkName, tenant: workload.FirstTenant, stream: workload.CwWorkStream},
	{kind: workload.KindQueue, name: workload.QueueName, tenant: workload.FirstTenant, stream: workload.QueueName, dlq: true},
	{kind: workload.KindQueue, name: workload.GqueueName, stream: workload.GqueueName},
}

// idleTarget is c_idle, which the controller pauses for the whole load.
var idleTarget = pauseTarget{kind: workload.KindConsumer, name: workload.CwIdleName}

// The pace of the controller. pauseCycles is the most cycles of a life,
// pauseHold the shortest time for which a cycle holds its target paused
// after its requests, and pauseGap the shortest time between two cycles.
// Each adds a random time up to itself. pauseEvents is the most events that
// a cycle emits to its target.
const (
	pauseCycles = 10
	pauseHold   = 15 * time.Millisecond
	pauseGap    = 25 * time.Millisecond
	pauseEvents = 2
)

// streamPauseControl is the stream of the random numbers of the controller,
// apart from the streams of the workers of the Consumers.
const streamPauseControl = workload.StreamConsumerWorkers + 1<<16

// pauseController is the controller of a life.
type pauseController struct {
	w, life int
	rng     *rand.Rand
	rec     *recorder
	client  *serverClient
	// p gives the markers and the tags of the batches of the controller,
	// from consumerMarkers + len(consumerWorkerOf) times
	// consumerMarkerSpan.
	p *workload.Planner
}

// runPauseController runs the controller of the life life, the worker w of
// the history, against the server at addr, until loadDone is set and it
// resumed every target.
func runPauseController(ctx context.Context, addr string, life, w int, seed Seed, rec *recorder, loadDone *atomic.Bool) error {
	client, err := newServerClient(addr, history.EntryGRPC)
	if err != nil {
		return err
	}
	defer client.close()
	pc := &pauseController{
		w: w, life: life, rng: seed.Rand(streamPauseControl), rec: rec, client: client,
		p: &workload.Planner{Markers: consumerMarkers + int64(len(consumerWorkerOf))*consumerMarkerSpan},
	}
	if _, err := pc.control(ctx, workload.ActionPause, idleTarget); err != nil {
		return err
	}
	for range pauseCycles {
		pc.wait(pauseGap)
		if loadDone.Load() {
			break
		}
		if err := pc.cycle(ctx, pauseTargets[pc.rng.IntN(len(pauseTargets))]); err != nil {
			return err
		}
	}
	for !loadDone.Load() {
		<-clock.NewTimer(clock.Real{}, pauseGap).C()
	}
	for _, t := range append(slices.Clone(pauseTargets), idleTarget) {
		if _, err := pc.control(ctx, workload.ActionResume, t); err != nil {
			return err
		}
	}
	return nil
}

// wait waits for d and a random time up to d.
func (pc *pauseController) wait(d time.Duration) {
	<-clock.NewTimer(clock.Real{}, d+time.Duration(pc.rng.Int64N(int64(d)))).C()
}

// cycle pauses t, sends the requests of a paused target, and resumes it.
func (pc *pauseController) cycle(ctx context.Context, t pauseTarget) error {
	r, err := pc.control(ctx, workload.ActionPause, t)
	if err != nil || r.Outcome != history.OK {
		return err
	}
	if pc.rng.IntN(3) == 0 {
		if _, err := pc.control(ctx, workload.ActionPause, t); err != nil {
			return err
		}
	}
	ops := []workload.TxOp{workload.PauseStatsOp(t.kind, t.name), pc.p.EventsOf(t.tenant, t.stream, workload.CwJobType, 1+pc.rng.IntN(pauseEvents), 8, "")}
	if t.dlq {
		insert := workload.TxOp{Method: history.MethodExecuteTx, Tenant: t.tenant, Steps: pc.p.MarkedIn(t.tenant, []history.Step{pc.p.DLQInsertStep(pc.rng, t.name, 1)})}
		redrive := workload.TxOp{Method: history.MethodExecuteTx, Tenant: t.tenant, Steps: pc.p.MarkedIn(t.tenant, []history.Step{{SQL: "REDRIVE FROM dead_letters(" + t.name + ") WHERE type = '" + workload.CwJobType + "'"}})}
		ops = append(ops, insert, redrive)
	}
	if err := pc.send(ctx, ops...); err != nil {
		return err
	}
	pc.wait(pauseHold)
	if err := pc.send(ctx, workload.PauseStatsOp(t.kind, t.name)); err != nil {
		return err
	}
	if _, err := pc.control(ctx, workload.ActionResume, t); err != nil {
		return err
	}
	if pc.rng.IntN(3) == 0 {
		if _, err := pc.control(ctx, workload.ActionResume, t); err != nil {
			return err
		}
	}
	return pc.send(ctx, workload.PauseStatsOp(t.kind, t.name))
}

// send sends ops one after the other.
func (pc *pauseController) send(ctx context.Context, ops ...workload.TxOp) error {
	for _, op := range ops {
		if _, _, _, err := pc.client.sendOp(ctx, pc.life, pc.w, op, pc.rec); err != nil {
			return err
		}
	}
	return nil
}

// control sends action of t with Control, and records it.
func (pc *pauseController) control(ctx context.Context, action string, t pauseTarget) (*history.ControlRecord, error) {
	return sendControl(ctx, pc.client.db, pc.rec, pc.w, pc.life, action, t.kind, t.name)
}

// controlDB is a client that sends Control.
type controlDB interface {
	Control(context.Context, *osmiav1.ControlRequest) (*osmiav1.ControlResponse, error)
}

// sendControl sends action of the target name of the kind kind with Control
// through db, and records it as the worker w of the life life.
func sendControl(ctx context.Context, db controlDB, rec *recorder, w, life int, action, kind, name string) (*history.ControlRecord, error) {
	return sendControlSQL(ctx, db, rec, w, life, action, kind, name, action+" "+kind+" "+name)
}

// sendControlSQL sends the statement sql of the action action of the kind
// kind with Control through db, and records it as the worker w of the life
// life, with the target name: "" for a statement of the outbox
// (KindOutbox), which names none.
func sendControlSQL(ctx context.Context, db controlDB, rec *recorder, w, life int, action, kind, name, sql string) (*history.ControlRecord, error) {
	r := &history.ControlRecord{Action: action, Kind: kind, SQL: sql, Invoked: rec.position(), Before: rec.consumeCount()}
	res, err := db.Control(ctx, &osmiav1.ControlRequest{Sql: sql})
	o, _, reason, oerr := outcomeOf(err)
	if oerr != nil {
		return nil, fmt.Errorf("worker %d: %s: %w", w, sql, oerr)
	}
	if dial := (*net.OpError)(nil); errors.As(err, &dial) && dial.Op == "dial" {
		o = history.Fail
	}
	r.Outcome, r.Reason = o, reason
	if err != nil {
		r.Error = err.Error()
	} else {
		r.Count, r.Changed = res.GetCount(), res.GetChanged()
	}
	rec.consume(history.ConsumeRecord{Worker: w, Life: life, Kind: history.ConsumeControl, Consumer: name, Control: r})
	return r, nil
}
