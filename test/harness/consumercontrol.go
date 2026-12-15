package harness

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"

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

// ConsumeControl is the kind of the records of the Consumers of a PAUSE or
// a RESUME that the controller sent.
const ConsumeControl = "control"

// The actions and the kinds of the targets of Control.
const (
	actionPause  = "PAUSE"
	actionResume = "RESUME"
	kindConsumer = "CONSUMER"
	kindQueue    = "QUEUE"
)

// ControlRecord is a PAUSE or a RESUME that the controller sent with
// Control: its action, the kind of its target, when it started, and its
// answer. Invoked is the number of the events of the history, and Before the
// number of the records of the Consumers, when the controller sent it. The
// record itself comes after the answer.
type ControlRecord struct {
	Action  string  `json:"action"`
	Kind    string  `json:"kind"`
	Invoked int     `json:"invoked"`
	Before  int     `json:"before"`
	Outcome Outcome `json:"outcome"`
	Count   uint64  `json:"count,omitempty"`
	Changed bool    `json:"changed,omitempty"`
	Reason  string  `json:"reason,omitempty"`
	Error   string  `json:"error,omitempty"`
}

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
	{kind: kindConsumer, name: cwFanName, tenant: firstTenant, stream: cwFanStream},
	{kind: kindConsumer, name: cwWorkName, tenant: firstTenant, stream: cwWorkStream},
	{kind: kindQueue, name: queueName, tenant: firstTenant, stream: queueName, dlq: true},
	{kind: kindQueue, name: gqueueName, stream: gqueueName},
}

// idleTarget is c_idle, which the controller pauses for the whole load.
var idleTarget = pauseTarget{kind: kindConsumer, name: cwIdleName}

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
const streamPauseControl = streamConsumerWorkers + 1<<16

// The SQL of the reads of the state of a Consumer and of a Queue.
const (
	consumerStatsSQL = "SELECT state, paused_at FROM system.consumer_stats WHERE consumer_name = '"
	queueStatsSQL    = "SELECT state, paused_at FROM system.queue_stats WHERE queue_name = '"
)

// pauseStatsOp returns the Query of the state and of paused_at of the
// Consumer or the Queue name of the kind kind.
func pauseStatsOp(kind, name string) txOp {
	sql := consumerStatsSQL
	if kind == kindQueue {
		sql = queueStatsSQL
	}
	return txOp{method: MethodQuery, steps: []Step{{SQL: sql + name + "'"}}}
}

// pauseStatsTarget returns the Consumer or the Queue whose state the
// statement sql of pauseStatsOp reads.
func pauseStatsTarget(sql string) (string, bool) {
	for _, prefix := range []string{consumerStatsSQL, queueStatsSQL} {
		if rest, ok := strings.CutPrefix(sql, prefix); ok {
			return strings.TrimSuffix(rest, "'"), true
		}
	}
	return "", false
}

// pauseStatsReads returns the Queries of the state of each Consumer and
// each Queue of the load, which the last life reads.
func pauseStatsReads() []txOp {
	var ops []txOp
	for _, c := range consumerSpecs {
		ops = append(ops, pauseStatsOp(kindConsumer, c.name))
	}
	for _, q := range loadQueues {
		if q.queue {
			ops = append(ops, pauseStatsOp(kindQueue, q.name))
		}
	}
	return ops
}

// pauseController is the controller of a life.
type pauseController struct {
	w, life int
	rng     *rand.Rand
	rec     *recorder
	client  *serverClient
	// p gives the markers and the tags of the batches of the controller,
	// from consumerMarkers + len(consumerWorkerOf) times
	// consumerMarkerSpan.
	p *planner
}

// runPauseController runs the controller of the life life, the worker w of
// the history, against the server at addr, until loadDone is set and it
// resumed every target.
func runPauseController(ctx context.Context, addr string, life, w int, seed Seed, rec *recorder, loadDone *atomic.Bool) error {
	client, err := newServerClient(addr, EntryGRPC)
	if err != nil {
		return err
	}
	defer client.close()
	pc := &pauseController{
		w: w, life: life, rng: seed.Rand(streamPauseControl), rec: rec, client: client,
		p: &planner{markers: consumerMarkers + int64(len(consumerWorkerOf))*consumerMarkerSpan},
	}
	if _, err := pc.control(ctx, actionPause, idleTarget); err != nil {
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
		if _, err := pc.control(ctx, actionResume, t); err != nil {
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
	r, err := pc.control(ctx, actionPause, t)
	if err != nil || r.Outcome != OK {
		return err
	}
	if pc.rng.IntN(3) == 0 {
		if _, err := pc.control(ctx, actionPause, t); err != nil {
			return err
		}
	}
	ops := []txOp{pauseStatsOp(t.kind, t.name), pc.p.eventsOf(t.tenant, t.stream, cwJobType, 1+pc.rng.IntN(pauseEvents), 8, "")}
	if t.dlq {
		insert := txOp{method: MethodExecuteTx, tenant: t.tenant, steps: pc.p.markedIn(t.tenant, []Step{pc.p.dlqInsertStep(pc.rng, t.name, 1)})}
		redrive := txOp{method: MethodExecuteTx, tenant: t.tenant, steps: pc.p.markedIn(t.tenant, []Step{{SQL: "REDRIVE FROM dead_letters(" + t.name + ") WHERE type = '" + cwJobType + "'"}})}
		ops = append(ops, insert, redrive)
	}
	if err := pc.send(ctx, ops...); err != nil {
		return err
	}
	pc.wait(pauseHold)
	if err := pc.send(ctx, pauseStatsOp(t.kind, t.name)); err != nil {
		return err
	}
	if _, err := pc.control(ctx, actionResume, t); err != nil {
		return err
	}
	if pc.rng.IntN(3) == 0 {
		if _, err := pc.control(ctx, actionResume, t); err != nil {
			return err
		}
	}
	return pc.send(ctx, pauseStatsOp(t.kind, t.name))
}

// send sends ops one after the other.
func (pc *pauseController) send(ctx context.Context, ops ...txOp) error {
	for _, op := range ops {
		if _, _, _, err := pc.client.sendOp(ctx, pc.life, pc.w, op, pc.rec); err != nil {
			return err
		}
	}
	return nil
}

// control sends action of t with Control, and records it.
func (pc *pauseController) control(ctx context.Context, action string, t pauseTarget) (*ControlRecord, error) {
	return sendControl(ctx, pc.client.db, pc.rec, pc.w, pc.life, action, t.kind, t.name)
}

// sendControl sends action of the target name of the kind kind with Control
// through db, and records it as the worker w of the life life.
func sendControl(ctx context.Context, db interface {
	Control(context.Context, *osmiav1.ControlRequest) (*osmiav1.ControlResponse, error)
}, rec *recorder, w, life int, action, kind, name string) (*ControlRecord, error) {
	r := &ControlRecord{Action: action, Kind: kind, Invoked: rec.position(), Before: rec.consumeCount()}
	res, err := db.Control(ctx, &osmiav1.ControlRequest{Sql: action + " " + kind + " " + name})
	o, _, reason, oerr := outcomeOf(err)
	if oerr != nil {
		return nil, fmt.Errorf("worker %d: %s %s %s: %w", w, action, kind, name, oerr)
	}
	if dial := (*net.OpError)(nil); errors.As(err, &dial) && dial.Op == "dial" {
		o = Fail
	}
	r.Outcome, r.Reason = o, reason
	if err != nil {
		r.Error = err.Error()
	} else {
		r.Count, r.Changed = res.GetCount(), res.GetChanged()
	}
	rec.consume(ConsumeRecord{Worker: w, Life: life, Kind: ConsumeControl, Consumer: name, Control: r})
	return r, nil
}
