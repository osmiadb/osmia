package harness

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// A run of the outboxes is a run on a server, in the test-only build, whose
// clock of the operating system, as the server reads it, stands still from
// the start of each life, and moves only when the drive of the run moves it.
// Its first life runs the setup of the load, creates the table and the
// Stream of the run (script), and then runs the drive (outboxDrive) on one
// worker, which sends EMIT ASYNC INTO between tenants
// of h_tenant and of h_org and the Global Shard, and waits after each step
// until the delivery of the outboxes left no group that the step does not
// hold back, as system.outbox shows:
//
//   - The refusals of OutboxRefusalSceneNames that EMIT ASYNC INTO has.
//   - Events from a tenant of h_tenant to a tenant of h_org, the other way,
//     from the Global Shard to tenants of h_tenant with FROM a table, and
//     from a tenant to the global Stream and Queue, with VALUES of several
//     rows, ORDERING KEY, HEADERS, RETURNING, and ON ROW ERROR SKIP, and a
//     Transaction with EMIT ASYNC INTO that rolls back.
//   - A worker takes the events of ev_qo, and settles each in a Transaction
//     whose ACK is pipelined before CommitTx{} and answers its sender with EMIT ASYNC
//     INTO.
//   - PAUSE OUTBOX, twice, events of one group and of others while the
//     outbox is paused, an ALTER STREAM that adds a column to the target of
//     one of them, and RESUME OUTBOX, twice.
//   - A FENCE TENANT of a receiver, events to it and to other receivers,
//     of which the others are stored while its group waits, and the UNFENCE
//     TENANT.
//   - A fill of ev_quota for one receiver, events to it and to another
//     receiver, of which the other is stored while the group of the full
//     one waits, and a TRUNCATE STREAM that makes room.
//   - DROP OUTBOX FROM a tenant ON a Stream, TO a tenant, and FROM GLOBAL
//     ON a Stream while the outbox is paused, and a DROP STREAM of the
//     target of events that wait.
//   - A PURGE TENANT of a tenant with an event of each category that it
//     has not finished, which fails with TENANT_NOT_DRAINED, then PURGE
//     TENANT FORCE, a PURGE TENANT of a receiver that sent events and has
//     no event to finish, and events to it after the purge.
//   - A move of the clock by outboxSweepAdvance, after which the drive
//     waits until the upkeep of the outboxes ended a pass that read the
//     clock after the move with no work before a later time
//     (testport.OutboxUpkeepQuiet), and records that the background work
//     had ended (check.ConsumeOutboxSettled).
//
// Each run starts its second life with the small thresholds, waits until
// the outboxes hold no event, and then reaches the limits of the bytes of
// the outbox (capped): it fences a receiver, fills the group of obA to it
// until an EMIT ASYNC INTO fails with TENANT_QUOTA_EXCEEDED, waits until an
// event of obA to another receiver is stored while the full group waits,
// pauses the outbox, fills groups of obA to other receivers until obA has
// no room left, fills groups of the Global Shard until an EMIT ASYNC INTO
// fails with BUFFER_FULL, and resumes the outbox and unfences the receiver.
//
// The run of the faults runs the drive in two more ways. With a kill
// (outboxKillSteps), the drive then holds the send of an event after the
// receiver stored it and before the sender removes it
// (testport.OutboxAckHold), and ends the server with SIGKILL. With a jump
// of the clock (outboxClockSteps), the drive sends events between the
// tenant types, moves the clock back by outboxClockBack, sends events while
// the clock is behind the leader time, and then moves the clock forward by
// outboxSweepStep at a time up to outboxSweepAdvance past the leader time,
// and waits after each move as after the move of the sweeps. The next life
// starts the server with the clock later, waits until the outboxes hold no
// event, and reads every table of the load.

// The tenants of the run of the outboxes: obA and the first tenant of
// obBase and a number on another shard (obOther) are tenants of h_tenant,
// obOrg is a tenant of h_org, with the tenant ID obOrgID, obFenced the receiver
// that a fence holds, obFull the receiver whose ev_quota is full, obR the
// receiver that a PURGE TENANT purges, obIdle a tenant that sends only
// the batch that wakes the upkeep, obPurged the prefix of the tenants
// of the refused purges, and obCap the prefix of the receivers of the
// groups that fill the limits of the outbox.
const (
	obA      = "ob-a"
	obBase   = "ob-b"
	obOrg    = "h_org" + sqlmodel.TenantRefSep + obOrgID
	obOrgID  = "ob-o"
	obFenced = "ob-f"
	obFull   = "ob-q"
	obR      = "ob-r"
	obIdle   = "ob-x"
	obPurged = "ob-p"
	obCap    = "ob-c"
)

// obOther returns a tenant of h_tenant on another shard than obA under layout.
func obOther(layout sqlmodel.TenantLayout) string {
	sm := shardmap.Default()
	shard := sm.ShardForTenant(layout.Base(), obA)
	for k := 0; ; k++ {
		id := fmt.Sprintf("%s%d", obBase, k)
		if sm.ShardForTenant(layout.Base(), id) != shard {
			return id
		}
	}
}

// The objects of the run: obDst lists the receivers of the events that the
// Global Shard emits with FROM obDst.
const (
	obDst = "ob_dst"
	// obQuotaStream is the Stream of the load of h_tenant with
	// max_bytes_per_tenant and on_full = 'REJECT'.
	obQuotaStream = "ev_quota"
)

// The pace and the bounds of the drive. outboxPollTries is the most reads
// of system.outbox, outboxPoll apart, of a wait, and outboxNudgeEvery the
// reads after which the drive moves the clock by outboxNudge, past the
// backoff of a group whose last try failed. outboxFillEvent is the size of
// the payload of the first events that fill ev_quota, and outboxFillMax the
// most events of one size that fit. outboxSweepAdvance is the move of the
// clock after which the sweeps of the hours of the events have run. The clock
// of the next life starts outboxStopGap after outboxMaxAdvance, which is
// more than the drive moves it. outboxTakeWait is how long the worker of ev_qo
// waits for its events, and outboxPayloadMarker ends the payload of each
// event of the drive.
const (
	outboxPollTries     = 4000
	outboxPoll          = 2 * time.Millisecond
	outboxNudgeEvery    = 50
	outboxNudge         = time.Second
	outboxFillEvent     = 96 << 10
	outboxFillMax       = 24
	outboxSweepAdvance  = 3 * time.Hour
	outboxStopGap       = 5 * time.Minute
	outboxMaxAdvance    = outboxSweepAdvance + 30*time.Minute
	outboxTakeWait      = 2 * time.Second
	outboxPayloadMarker = "ob"
	// outboxOrgEvents is the number of the events that basic emits to
	// ev_qo.
	outboxOrgEvents = 1
)

// streamOutboxDrive is the stream of the random numbers of the drive.
const streamOutboxDrive = workload.StreamConsumerWorkers + 4<<16

// The events that reach the limits of the outbox with the small
// thresholds: payloads of outboxCapEvent bytes, at most outboxCapEvents of
// them in one group, and at most outboxCapGroups groups of one sender, which
// are more than the small thresholds hold.
const (
	outboxCapEvent  = 1000
	outboxCapEvents = 64
	outboxCapGroups = 64
)

// outboxClockBack is the jump back of the clock of the run of the outboxes
// with a jump of the clock, and outboxSweepStep the move of the clock by
// which that run then moves it forward.
const (
	outboxClockBack = 10 * time.Minute
	outboxSweepStep = time.Hour
)

// outboxStep is a step of the drive of a run of the outboxes.
type outboxStep = func(*outboxDrive, context.Context) error

// outboxSteps are the steps of the drive of the run of the outboxes with no
// fault, outboxKillSteps those of the run with a kill, and outboxClockSteps
// those of the run with a jump of the clock.
var (
	outboxSteps = []outboxStep{
		(*outboxDrive).refusals, (*outboxDrive).basic, (*outboxDrive).pipelinedSettle, (*outboxDrive).paused, (*outboxDrive).fenced,
		(*outboxDrive).full, (*outboxDrive).drops, (*outboxDrive).targetDropped, (*outboxDrive).purges, (*outboxDrive).sweeps,
	}
	outboxKillSteps  = append(slices.Clip(outboxSteps), (*outboxDrive).killInDelivery)
	outboxClockSteps = []outboxStep{(*outboxDrive).basic, (*outboxDrive).clockBack, (*outboxDrive).steppedSweeps}
)

// outboxClockScenes are the scenes that each run of the outboxes with a
// jump of the clock reaches.
var outboxClockScenes = []string{check.SceneOutboxClockBack, check.SceneOutboxRetiredSwept, check.SceneOutboxPayloadSwept, check.SceneOutboxSettled}

// OutboxRefusalSceneNames are the refusals of the requests of the outboxes.
var OutboxRefusalSceneNames = []string{
	workload.RefusalEmitAsyncVisible, workload.RefusalEmitAsyncReceipt, workload.RefusalEmitAsyncTenantKey,
	workload.RefusalPurgePending, workload.RefusalPurgeDLQ, workload.RefusalPurgeScheduled, workload.RefusalPurgeOutbox,
}

// OutboxRun is the run of the outboxes of the seed s with no fault, with
// the defect switches defects.
func OutboxRun(ctx context.Context, root string, s Seed, defects []string) (*Result, error) {
	if !testport.Enabled {
		return nil, errors.New("a run of the outboxes moves the clock of the server, which needs the test-only build; run the tests with -tags osmiatest")
	}
	res, _, err := runServerFault(ctx, root, outboxRun(s, outboxSteps, defects))
	return res, err
}

// outboxFaultRun returns the run of the outboxes whose drive runs steps.
func outboxFaultRun(steps []outboxStep) func(context.Context, string, Seed, []string) (*Result, int, error) {
	return func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		if !testport.Enabled {
			return nil, 0, errors.New("a run of the outboxes moves the clock of the server, which needs the test-only build; run the tests with -tags osmiatest")
		}
		return runServerFault(ctx, root, outboxRun(s, steps, defects))
	}
}

// outboxRun returns the run of the outboxes of the seed s whose drive runs
// steps. The clock of the first life starts in the middle of an hour, so
// that no sweep is due within the microseconds between a move of the clock
// and the commits right after it. The first life has no small thresholds,
// so that it makes no checkpoint while the drive moves the clock by hours
// (sweeps).
func outboxRun(s Seed, steps []outboxStep, defects []string) serverRun {
	rng := s.Rand(streamOutboxDrive)
	start := clock.Real{}.WallNow().Time().Truncate(time.Hour).Add(20*time.Minute + time.Duration(rng.IntN(60))*time.Second)
	stopped := start.Add(outboxMaxAdvance + outboxStopGap)
	d := &outboxDrive{steps: steps, rng: rng, other: obOther(sqlmodel.DefaultTenantLayout()), now: start, stopped: stopped}
	return serverRun{
		seed: s, defects: defects,
		lives:   []serverLife{{load: true, bootClock: clockAt{at: start}}, {small: true, bootClock: clockAt{at: stopped}}},
		script:  d.script,
		drive:   d.run,
		restart: d.restart,
	}
}

// outboxDrive is the drive of a run of the outboxes. now is the time of the
// clock of the server, as the drive moved it, high the time of the clock
// before the drive moved it back, and stopped the time of the clock of the
// next life.
type outboxDrive struct {
	steps     []outboxStep
	rng       *rand.Rand
	other     string
	now, high time.Time
	stopped   time.Time
	p         *workload.Planner
	s         scriptServer
	life      int
	client    *serverClient
	cw        *consumerWorker
}

// script returns the requests that create the objects of the run, and
// write the receivers of obDst.
func (d *outboxDrive) script(_ workload.TxLoad, p *workload.Planner) []workload.TxOp {
	d.p = p
	rows := []history.Step{{
		SQL:    "INSERT INTO " + obDst + " (k, d) VALUES (1, $p1), (2, $p2), (3, $p3)",
		Params: []history.Value{history.StringValue(obA), history.StringValue(d.other), history.StringValue(obR)},
	}}
	return []workload.TxOp{
		p.DDLOp([]history.Step{{SQL: "CREATE TABLE " + obDst + " (k INT64, d STRING, PRIMARY KEY (k))"}}),
		p.DDLOp([]history.Step{{SQL: workload.OutboxStreams[0].Create()}}),
		workload.ExecuteTxOp("", p.Marked(rows)...),
	}
}

// run runs the drive on the server srv.
func (d *outboxDrive) run(ctx context.Context, srv scriptServer) (err error) {
	d.s = srv
	if d.client, err = newServerClient(srv.addr, history.EntryGRPC, srv.auth); err != nil {
		return err
	}
	defer d.client.close()
	d.cw = &consumerWorker{
		w: srv.worker + 1, consumer: workload.OrgQueueName, layout: srv.layout, rng: rand.New(rand.NewPCG(d.rng.Uint64(), 0)), rec: srv.rec, client: d.client,
		markers: consumerMarkers + int64(len(consumerWorkerOf)+1)*consumerMarkerSpan, acked: map[string]int{}, termed: map[string]int{},
	}
	for _, step := range d.steps {
		if err := step(d, ctx); err != nil {
			return err
		}
	}
	return nil
}

// restart waits, at the start of a later life on the server srv, until the
// outboxes hold no event: the sender sends again the events that it did not
// remove before a kill. It then reaches the limits of the outbox, which the
// small thresholds of the life make small.
func (d *outboxDrive) restart(ctx context.Context, srv scriptServer, life int) (err error) {
	d.s, d.now, d.life = srv, d.stopped, life
	if d.client, err = newServerClient(srv.addr, history.EntryGRPC, srv.auth); err != nil {
		return err
	}
	defer d.client.close()
	if err := d.drained(ctx); err != nil {
		return err
	}
	return d.capped(ctx)
}

// send sends op as the worker of the drive, and returns its outcome and its
// answer.
func (d *outboxDrive) send(ctx context.Context, op workload.TxOp) (history.Outcome, *history.Response, error) {
	o, _, res, err := d.client.sendOp(ctx, d.life, d.s.worker, op, "", d.s.rec)
	return o, res, err
}

// sendAll sends ops one after the other.
func (d *outboxDrive) sendAll(ctx context.Context, ops ...workload.TxOp) error {
	for _, op := range ops {
		if _, _, err := d.send(ctx, op); err != nil {
			return err
		}
	}
	return nil
}

// payload returns the payload of the event k of the next batch, with the
// tag of its marker.
func (d *outboxDrive) payload(k int) history.Value {
	return history.BytesValue(d.payloadBytes(k))
}

// payloadBytes returns the bytes of payload(k).
func (d *outboxDrive) payloadBytes(k int) []byte {
	return []byte(workload.EventTag(d.p.Markers+1, k) + outboxPayloadMarker)
}

// emitTo returns an EMIT ASYNC INTO of target, of one event to each tenant
// ID of dsts, in that order, or of one event without a tenant column for
// an empty dsts, and the clauses more after VALUES.
func (d *outboxDrive) emitTo(target string, dsts []string, more string) history.Step {
	var params []history.Value
	if len(dsts) == 0 {
		return history.Step{SQL: "EMIT ASYNC INTO " + target + " (type, payload) VALUES ('ob.job', $p1)" + more, Params: []history.Value{d.payload(0)}}
	}
	sql := "EMIT ASYNC INTO " + target + " (g, type, payload) VALUES "
	for k, dst := range dsts {
		if k > 0 {
			sql += ", "
		}
		sql += "(" + workload.Mark(len(params)) + ", 'ob.job', " + workload.Mark(len(params)+1) + ")"
		params = append(params, history.StringValue(dst), d.payload(k))
	}
	return history.Step{SQL: sql + more, Params: params}
}

// batch returns the batch of the tenant ref tn with steps and its marker.
func (d *outboxDrive) batch(tn string, steps ...history.Step) workload.TxOp {
	if tn == "" {
		return workload.ExecuteTxOp("", d.p.Marked(steps)...)
	}
	return workload.ExecuteTxOp(tn, d.p.MarkedIn(tn, steps)...)
}

// control sends the statement sql of the outbox with Control, and records
// it, with the action action.
func (d *outboxDrive) control(ctx context.Context, action, sql string) (*history.ControlRecord, error) {
	return sendControlSQL(ctx, d.client.db, d.s.rec, d.s.worker, d.life, action, workload.KindOutbox, "", sql)
}

// pause sends PAUSE OUTBOX or RESUME OUTBOX twice: the second finds the
// state that it asks for.
func (d *outboxDrive) pause(ctx context.Context, resume bool) error {
	action := check.ActionPauseOutbox
	if resume {
		action = check.ActionResumeOutbox
	}
	for range 2 {
		if _, err := d.control(ctx, action, action+" OUTBOX"); err != nil {
			return err
		}
	}
	return nil
}

// obGroup is a group of an outbox, as system.outbox shows it.
type obGroup struct {
	source, target, receiver string
	pending                  uint64
	lastError                string
}

// groups reads system.outbox, outside the history.
func (d *outboxDrive) groups(ctx context.Context) ([]obGroup, error) {
	_, rows, _, err := queryAll(ctx, d.client.db, &osmiav1.QueryRequest{Sql: "CROSS TENANT SELECT source_tenant, target_name, target_tenant, pending_count, last_error_reason FROM system.outbox"})
	if err != nil {
		return nil, fmt.Errorf("read system.outbox: %w", err)
	}
	out := make([]obGroup, 0, len(rows))
	for _, r := range rows {
		vs := r.GetValues()
		if len(vs) != 5 {
			return nil, fmt.Errorf("a row of system.outbox has %d columns, want 5", len(vs))
		}
		out = append(out, obGroup{source: vs[0].GetStringValue(), target: vs[1].GetStringValue(), receiver: vs[2].GetStringValue(), pending: vs[3].GetUint64Value(), lastError: vs[4].GetStringValue()})
	}
	return out, nil
}

// wait reads system.outbox until done holds for its groups, and moves the
// clock by outboxNudge every outboxNudgeEvery reads, so that a group whose
// last try failed tries again. It fails when done never holds.
func (d *outboxDrive) wait(ctx context.Context, what string, done func([]obGroup) bool) error {
	var last []obGroup
	for k := range outboxPollTries {
		gs, err := d.groups(ctx)
		if err != nil {
			return err
		}
		if done(gs) {
			return nil
		}
		last = gs
		if k > 0 && k%outboxNudgeEvery == 0 {
			if err := d.advance(outboxNudge); err != nil {
				return err
			}
		}
		<-clock.NewTimer(clock.Real{}, outboxPoll).C()
	}
	return fmt.Errorf("the outboxes did not reach %s: system.outbox shows %+v", what, last)
}

// drained waits until the outboxes hold no event.
func (d *outboxDrive) drained(ctx context.Context) error {
	return d.wait(ctx, "no event", func(gs []obGroup) bool { return len(gs) == 0 })
}

// heldAlone waits until the only group of the outboxes is one to the
// receiver dst of the target target that waits after an error with the
// reason reason, or until the outboxes hold no event: the receivers stored
// the events that the group should hold, which the checks of the outbox
// report. held says which.
func (d *outboxDrive) heldAlone(ctx context.Context, target, dst, reason string) (bool, error) {
	held := false
	err := d.wait(ctx, "one group to "+dst+" that waits after "+reason, func(gs []obGroup) bool {
		held = len(gs) == 1 && gs[0].target == target && gs[0].receiver == dst && gs[0].pending > 0 && gs[0].lastError == reason
		return held || len(gs) == 0
	})
	return held, err
}

// advance moves the clock of the server forward by by.
func (d *outboxDrive) advance(by time.Duration) error {
	if _, err := d.s.ctl.do(controlRequest{Op: "clock", Name: testport.OsClock, Advance: by.String()}); err != nil {
		return fmt.Errorf("move the clock of the server forward by %s: %w", by, err)
	}
	d.now = d.now.Add(by)
	return nil
}

// refusals sends the EMIT ASYNC INTO statements that the server refuses,
// each once.
func (d *outboxDrive) refusals(ctx context.Context) error {
	invalid := reasons.InvalidRequest.Reason()
	for _, r := range []struct {
		step string
		st   history.Step
	}{
		{workload.RefusalEmitAsyncVisible, d.later(d.emitTo(workload.OrgStream, []string{obOrgID}, ""))},
		{workload.RefusalEmitAsyncReceipt, d.emitTo(workload.OrgStream, []string{obOrgID}, " RETURNING _receipt")},
		{workload.RefusalEmitAsyncTenantKey, d.emitTo(workload.OrgStream, nil, "")},
	} {
		if _, err := d.cw.refuseBatch(ctx, r.step, obA, r.st, invalid, "", ""); err != nil {
			return err
		}
	}
	return nil
}

// basic sends events between the tenant types and the Global Shard, and
// waits until they are stored.
func (d *outboxDrive) basic(ctx context.Context) error {
	headers := history.Value{Map: &[]history.MapEntry{{Key: history.StringValue("h"), Value: history.StringValue("v")}}}
	toOrg := d.emitTo(workload.OrgStream, []string{obOrgID, obOrgID}, " ORDERING KEY 'ok' HEADERS "+workload.Mark(4)+" RETURNING _event_id, _emitted_at, _caused_by, g")
	toOrg.Params = append(toOrg.Params, headers)
	skip := history.Step{
		SQL:    "EMIT ASYNC INTO " + workload.OrgStream + " (g, type, payload, n) VALUES ($p1, 'ob.job', $p2, 1), ($p1, 'ob.job', $p3, -1) ON ROW ERROR SKIP RETURNING _event_id",
		Params: []history.Value{history.StringValue(obOrgID), d.payload(0), d.payload(1)},
	}
	rbBase := d.batch(obA, d.emitTo(workload.OrgStream, []string{obOrgID}, ""))
	rolledBack := workload.InteractiveTxOp(obA, rbBase.Steps()...)
	rbBody, _ := rolledBack.Transaction()
	rbBody.Mode = workload.TxRollback()
	rolledBack.Body = rbBody
	fanOut := history.Step{SQL: "EMIT ASYNC INTO " + workload.KeepStream + " (g, type, payload) VALUES (CAST(h.d AS h_tenant), 'ob.fan', $p1) FROM " + obDst + " AS h ORDER BY h.k RETURNING _event_id, g", Params: []history.Value{d.payload(0)}}
	ops := []workload.TxOp{
		d.batch(obA, toOrg, d.emitTo(workload.OrgQueueName, []string{obOrgID}, "")),
		d.batch(obA, skip),
		rolledBack,
		d.batch(obOrg, d.emitTo(workload.KeepStream, []string{obA, d.other}, ""), d.emitTo(workload.QueueName, []string{obA}, "")),
		d.batch("", fanOut),
		d.batch(obA, d.emitTo(workload.GlobalKeepStream, nil, ""), d.emitTo(workload.GqueueName, nil, "")),
		d.batch(obR, d.emitTo(workload.GlobalKeepStream, nil, "")),
	}
	if err := d.sendAll(ctx, ops...); err != nil {
		return err
	}
	return d.drained(ctx)
}

// pipelinedSettle takes the events of obOrg in ev_qo, and settles each in a
// Transaction whose ACK is pipelined before CommitTx{} and answers obA with
// EMIT ASYNC INTO, and waits until the answers are stored.
func (d *outboxDrive) pipelinedSettle(ctx context.Context) error {
	cw := d.cw
	if err := cw.openWith(ctx, 1); err != nil {
		return fmt.Errorf("open a stream of Consume of %s: %w", workload.OrgQueueName, err)
	}
	deadline := clock.Real{}.MonoNow().Add(outboxTakeWait)
	took := 0
	for took < outboxOrgEvents {
		msg, ok, ended := cw.conn.take()
		if late := !(clock.Real{}).MonoNow().Before(deadline); ended || !ok && late {
			break
		}
		if !ok {
			<-clock.NewElapsedTimer(consumerPoll).C()
			continue
		}
		cw.record(msg)
		took++
		cw.markers++
		op := d.pipelinedSettleOp(msg)
		var causal []history.CausalSettlement
		if evID := msg.GetEventId(); evID != "" {
			causal = []history.CausalSettlement{{
				EventID: evID,
				Action:  history.SettleAck,
				Target:  workload.OrgQueueName,
			}}
		}
		if _, _, _, err := cw.client.sendOpCausal(ctx, cw.life, cw.w, op, "", cw.rec, causal); err != nil {
			return errors.Join(err, cw.closeConn())
		}
		if took < outboxOrgEvents {
			cw.conn.credit(1)
		}
	}
	if err := cw.closeConn(); err != nil {
		return err
	}
	if took < outboxOrgEvents {
		return fmt.Errorf("the worker took %d events of %s, want %d", took, workload.OrgQueueName, outboxOrgEvents)
	}
	return d.drained(ctx)
}

func (d *outboxDrive) pipelinedSettleOp(msg *osmiav1.DeliveredMessage) workload.TxOp {
	steps := []history.Step{
		d.emitTo(workload.QueueName, []string{obA}, ""),
		workload.MarkerStepIn(obOrg, d.cw.markers),
		{SQL: "ACK ON " + workload.OrgQueueName + " $p1", Params: []history.Value{history.StringValue(msg.GetReceipt())}},
	}
	op := workload.InteractiveTxOp(deliveryTenant(msg), steps...)
	tx, _ := op.Transaction()
	tx.Pipeline = opt.Some(workload.NewTxPipeline(1))
	op.Body = tx
	return op
}

// paused sends events while the outbox is paused: two of one group, and
// one to the target of the changes alt_ev_t, whose ALTER STREAM adds a
// column before RESUME OUTBOX.
func (d *outboxDrive) paused(ctx context.Context) error {
	if err := d.pause(ctx, false); err != nil {
		return err
	}
	alt := history.Step{SQL: "EMIT ASYNC INTO alt_ev_t (g, k, w) VALUES ($p1, 1, 'ob')", Params: []history.Value{history.StringValue(d.other)}}
	if err := d.sendAll(ctx,
		d.batch(obA, d.emitTo(workload.KeepStream, []string{d.other}, "")),
		d.batch(obA, d.emitTo(workload.KeepStream, []string{d.other}, ""), alt),
		d.batch(obOrg, d.emitTo(workload.QueueName, []string{obA}, "")),
	); err != nil {
		return err
	}
	// The receivers can store the events of the outbox while it is paused
	// only with a defect, which the checks of the outbox report.
	if err := d.wait(ctx, "the groups that the pause holds", func(gs []obGroup) bool { return len(gs) >= 3 || len(gs) == 0 }); err != nil {
		return err
	}
	o, _, err := d.send(ctx, d.p.DDLOp([]history.Step{{SQL: "ALTER STREAM alt_ev_t ADD COLUMN ob Nullable(STRING) DEFAULT 'ob'"}}))
	if err != nil {
		return err
	}
	if err := d.pause(ctx, true); err != nil {
		return err
	}
	if err := d.drained(ctx); err != nil {
		return err
	}
	if o != history.OK {
		return nil
	}
	return d.checkOriginDefault(ctx)
}

// checkOriginDefault reads the column that the ALTER STREAM of paused added
// to alt_ev_t, outside the history, from the event that waited across it:
// the store gave it the DEFAULT of the column.
func (d *outboxDrive) checkOriginDefault(ctx context.Context) error {
	_, rows, _, err := queryAll(ctx, d.client.db, &osmiav1.QueryRequest{Sql: "CROSS TENANT SELECT ob FROM alt_ev_t WHERE w = 'ob'"})
	if err != nil {
		return fmt.Errorf("read alt_ev_t: %w", err)
	}
	for _, r := range rows {
		if v := r.GetValues(); len(v) != 1 || v[0].GetStringValue() != "ob" {
			d.s.violate(history.Violation{Check: history.CheckNameHistory, Invariant: "EV-11", Message: fmt.Sprintf("the event of EMIT ASYNC INTO that waited across ALTER STREAM alt_ev_t ADD COLUMN ob DEFAULT 'ob' has %v in ob", v)})
		}
	}
	if len(rows) == 1 {
		d.s.scenes[check.SceneOutboxAlteredWhileWaiting]++
	}
	return nil
}

// fenced fences obFenced, sends events to it and to other receivers, waits
// until the others are stored while the group of obFenced waits, and
// unfences it.
func (d *outboxDrive) fenced(ctx context.Context) error {
	tok, err := newFenceToken(d.rng)
	if err != nil {
		return err
	}
	fence := workload.ExecuteTxOp(obFenced, d.p.MarkedIn(obFenced, []history.Step{{SQL: "FENCE TENANT"}})...)
	fence.FenceToken = tok
	unfence := workload.ExecuteTxOp(obFenced, append(d.p.MarkedIn(obFenced, nil), history.Step{SQL: "UNFENCE TENANT"})...)
	unfence.FenceToken = tok
	if err := d.sendAll(ctx, fence, d.batch(obA, d.emitTo(workload.KeepStream, []string{obFenced, d.other}, ""), d.emitTo(workload.GlobalKeepStream, nil, ""))); err != nil {
		return err
	}
	held, err := d.heldAlone(ctx, workload.KeepStream, obFenced, reasons.TenantFenced.Reason())
	if err != nil {
		return err
	}
	if held {
		d.s.scenes[check.SceneOutboxFenceHeld]++
	}
	if err := d.sendAll(ctx, unfence); err != nil {
		return err
	}
	return d.drained(ctx)
}

// full fills ev_quota for obFull up to max_bytes_per_tenant, sends events
// to it and to another receiver, waits until the other is stored while the
// group of obFull waits, and makes room with TRUNCATE STREAM. The fill
// sends events of a size until one does not fit, and then smaller ones, down
// to events of the size of those of the drive.
func (d *outboxDrive) full(ctx context.Context) error {
	for size := outboxFillEvent; ; size /= 8 {
		fits := 0
		for {
			st := history.Step{SQL: "EMIT INTO " + obQuotaStream + " (type, payload) VALUES ('ob.job', $p1)", Params: []history.Value{history.BytesValue(slices.Concat(d.payloadBytes(0), bytes.Repeat([]byte{'f'}, size)))}}
			o, _, err := d.send(ctx, d.batch(obFull, st))
			if err != nil {
				return err
			}
			if o != history.OK {
				break
			}
			if fits++; fits > outboxFillMax {
				return fmt.Errorf("%d events of %d bytes fit in %s for %s, which has a lower max_bytes_per_tenant", fits, size, obQuotaStream, obFull)
			}
		}
		if size == 0 {
			break
		}
	}
	if err := d.sendAll(ctx, d.batch(obA, d.emitTo(obQuotaStream, []string{obFull, d.other}, ""))); err != nil {
		return err
	}
	held, err := d.heldAlone(ctx, obQuotaStream, obFull, reasons.TenantQuotaExceeded.Reason())
	if err != nil {
		return err
	}
	if held {
		d.s.scenes[check.SceneOutboxFullHeld]++
	}
	if err := d.sendAll(ctx, d.batch(obFull, history.Step{SQL: "TRUNCATE STREAM " + obQuotaStream})); err != nil {
		return err
	}
	return d.drained(ctx)
}

// capped reaches the limits of the bytes of the outbox: of a group whose
// receiver is fenced, while another receiver of its sender stores its
// events, of a sender tenant, and of the Global Shard. It needs the small
// thresholds, with which kilobytes of events reach the limits.
func (d *outboxDrive) capped(ctx context.Context) error {
	tok, err := newFenceToken(d.rng)
	if err != nil {
		return err
	}
	fence := workload.ExecuteTxOp(obFenced, d.p.MarkedIn(obFenced, []history.Step{{SQL: "FENCE TENANT"}})...)
	fence.FenceToken = tok
	unfence := workload.ExecuteTxOp(obFenced, append(d.p.MarkedIn(obFenced, nil), history.Step{SQL: "UNFENCE TENANT"})...)
	unfence.FenceToken = tok
	quota := reasons.TenantQuotaExceeded.Reason()
	if err := d.sendAll(ctx, fence); err != nil {
		return err
	}
	n, reason, err := d.fill(ctx, obA, obFenced)
	if err != nil {
		return err
	}
	if reason != "" && (n == 0 || reason != quota) {
		return fmt.Errorf("the group of %s to the fenced %s took %d events and then failed with %q, want some events and then %s", obA, obFenced, n, reason, quota)
	}
	if err := d.sendAll(ctx, d.batch(obA, d.emitTo(workload.KeepStream, []string{d.other}, ""))); err != nil {
		return err
	}
	held, err := d.heldAlone(ctx, workload.KeepStream, obFenced, reasons.TenantFenced.Reason())
	if err != nil {
		return err
	}
	if held && reason == quota {
		d.s.scenes[check.SceneOutboxGroupCapped]++
	}
	if err := d.pause(ctx, false); err != nil {
		return err
	}
	for _, c := range []struct {
		sender, last, scene string
	}{{obA, quota, check.SceneOutboxSenderCapped}, {"", reasons.BufferFull.Reason(), check.SceneOutboxGlobalCapped}} {
		if err := d.fillGroups(ctx, c.sender, c.last, c.scene); err != nil {
			return err
		}
	}
	if err := d.pause(ctx, true); err != nil {
		return err
	}
	if err := d.sendAll(ctx, unfence); err != nil {
		return err
	}
	return d.drained(ctx)
}

// fillGroups fills groups of the sender tn, each to another receiver, until
// an EMIT ASYNC INTO fails with the reason last at the limit of the sender,
// which the scene scene counts: TENANT_QUOTA_EXCEEDED into a group with no
// event for a sender tenant, and BUFFER_FULL for the Global Shard. It stops
// with no scene when a group takes every event that fill sends, or after
// outboxCapGroups groups, which are more than the small thresholds hold: the
// receivers stored the events that the outbox should hold, which the checks
// of the outbox report.
func (d *outboxDrive) fillGroups(ctx context.Context, tn, last, scene string) error {
	quota := reasons.TenantQuotaExceeded.Reason()
	for k := range outboxCapGroups {
		n, reason, err := d.fill(ctx, tn, fmt.Sprintf("%s%d", obCap, k))
		switch {
		case err != nil:
			return err
		case reason == "":
			return nil
		case reason == last && (n == 0 || last != quota):
			d.s.scenes[scene]++
			return nil
		case n == 0 || reason != quota:
			return fmt.Errorf("the group %d of the sender %q took %d events and then failed with %q, want some events and then %s", k, tn, n, reason, quota)
		}
	}
	return nil
}

// fill sends events of outboxCapEvent bytes from the sender tn to the
// receiver dst of workload.KeepStream, one batch each, until one fails or it
// sent outboxCapEvents. It returns the number of the events before the
// failure, and the reason of its error, or "" when none failed.
func (d *outboxDrive) fill(ctx context.Context, tn, dst string) (int, string, error) {
	for n := range outboxCapEvents {
		payload := slices.Concat(d.payloadBytes(0), bytes.Repeat([]byte{'c'}, outboxCapEvent))
		st := history.Step{
			SQL:    "EMIT ASYNC INTO " + workload.KeepStream + " (g, type, payload) VALUES (" + workload.Mark(0) + ", 'ob.job', " + workload.Mark(1) + ")",
			Params: []history.Value{history.StringValue(dst), history.BytesValue(payload)},
		}
		end, _, err := d.client.sendOpEnd(ctx, d.life, d.s.worker, d.batch(tn, st), "", d.s.rec)
		if err != nil {
			return 0, "", err
		}
		switch end.Outcome {
		case history.OK:
			continue
		case history.Fail:
			return n, valOrZero(end.Reason), nil
		case history.Unknown:
		}
		return 0, "", fmt.Errorf("an EMIT ASYNC INTO from %q to %s ended with %s: %s", tn, dst, end.Outcome, valOrZero(end.Error))
	}
	return outboxCapEvents, "", nil
}

// drops sends events while the outbox is paused, and discards some with
// DROP OUTBOX FROM a tenant ON a Stream, TO a tenant, and FROM GLOBAL ON
// a Stream.
func (d *outboxDrive) drops(ctx context.Context) error {
	if err := d.pause(ctx, false); err != nil {
		return err
	}
	if err := d.sendAll(ctx,
		d.batch(obA, d.emitTo(workload.KeepStream, []string{d.other}, ""), d.emitTo(workload.OrgStream, []string{obOrgID}, "")),
		d.batch("", d.emitTo(workload.KeepStream, []string{obA}, "")),
		d.batch(obOrg, d.emitTo(workload.QueueName, []string{obA}, "")),
	); err != nil {
		return err
	}
	for _, sql := range []string{
		"DROP OUTBOX FROM TENANT " + sqlmodel.TenantTypeName + " '" + obA + "' ON " + workload.KeepStream,
		"DROP OUTBOX TO TENANT h_org '" + obOrgID + "'",
		"DROP OUTBOX FROM GLOBAL ON " + workload.KeepStream,
	} {
		if _, err := d.control(ctx, check.ActionDropOutbox, sql); err != nil {
			return err
		}
	}
	if err := d.pause(ctx, true); err != nil {
		return err
	}
	return d.drained(ctx)
}

// targetDropped drops ev_obdrop while an event to it waits.
func (d *outboxDrive) targetDropped(ctx context.Context) error {
	if err := d.pause(ctx, false); err != nil {
		return err
	}
	if err := d.sendAll(ctx,
		d.batch(obA, d.emitTo(workload.OutboxDropStream, []string{d.other}, "")),
		d.p.DDLOp([]history.Step{{SQL: "DROP STREAM " + workload.OutboxDropStream}}),
	); err != nil {
		return err
	}
	if err := d.pause(ctx, true); err != nil {
		return err
	}
	return d.drained(ctx)
}

// purges sends a PURGE TENANT of a tenant with events of each category
// that it has not finished, which the server refuses, and then PURGE
// TENANT FORCE; a PURGE TENANT of obR, which has none; and events to obR
// after its purge.
func (d *outboxDrive) purges(ctx context.Context) error {
	scheduled := d.later(d.emitSync(workload.QueueName))
	for k, c := range []struct {
		step, category string
		steps          []history.Step
	}{
		{workload.RefusalPurgePending, "pending", []history.Step{d.emitSync(workload.QueueName)}},
		{workload.RefusalPurgeDLQ, "dlq", []history.Step{{SQL: "INSERT INTO dead_letters(" + workload.QueueName + ") (type, payload) VALUES ('ob.job', $p1)", Params: []history.Value{d.payload(0)}}}},
		{workload.RefusalPurgeScheduled, "scheduled", []history.Step{scheduled}},
		{workload.RefusalPurgeOutbox, "outbox", nil},
	} {
		tn := fmt.Sprintf("%s%d", obPurged, k)
		if c.steps == nil {
			if err := d.pause(ctx, false); err != nil {
				return err
			}
			c.steps = []history.Step{d.emitTo(workload.KeepStream, []string{d.other}, "")}
		}
		if err := d.sendAll(ctx, d.batch(tn, c.steps...)); err != nil {
			return err
		}
		if err := d.refusePurge(ctx, c.step, tn, c.category); err != nil {
			return err
		}
		if err := d.sendAll(ctx, d.batch(tn, history.Step{SQL: "PURGE TENANT FORCE"})); err != nil {
			return err
		}
		if c.category == "outbox" {
			if err := d.pause(ctx, true); err != nil {
				return err
			}
		}
	}
	fanOut := history.Step{SQL: "EMIT ASYNC INTO " + workload.KeepStream + " (g, type, payload) VALUES (CAST(h.d AS h_tenant), 'ob.fan', $p1) FROM " + obDst + " AS h ORDER BY h.k", Params: []history.Value{d.payload(0)}}
	if err := d.sendAll(ctx, d.batch(obR, history.Step{SQL: "PURGE TENANT"}), d.batch("", fanOut)); err != nil {
		return err
	}
	return d.drained(ctx)
}

// later returns st with VISIBLE AFTER an hour.
func (d *outboxDrive) later(st history.Step) history.Step {
	iv, _ := timeval.IntervalFromMicros(time.Hour.Microseconds())
	st.SQL += " VISIBLE AFTER " + workload.Mark(len(st.Params))
	st.Params = append(slices.Clone(st.Params), sqlmodel.IntervalValue(iv))
	return st
}

// emitSync returns an EMIT INTO the Queue of h_tenant target of one event
// of the tenant of the batch.
func (d *outboxDrive) emitSync(target string) history.Step {
	return history.Step{SQL: "EMIT INTO " + target + " (type, payload) VALUES ('ob.job', $p1)", Params: []history.Value{d.payload(0)}}
}

// refusePurge sends PURGE TENANT in a batch of the tenant tn, which has
// events of the category category that it has not finished first, and
// records its answer as the step step. The batch is not in the history.
func (d *outboxDrive) refusePurge(ctx context.Context, step, tn, category string) error {
	cw := d.cw
	cw.markers++
	var steps []*osmiav1.SqlStep
	for _, s := range []history.Step{{SQL: "PURGE TENANT"}, workload.MarkerStepIn(tn, cw.markers)} {
		p, err := protoStep(s)
		if err != nil {
			return err
		}
		steps = append(steps, p)
	}
	invoked := cw.rec.position()
	_, err := cw.client.db.ExecuteTx(ctx, &osmiav1.ExecuteTxRequest{Tenant: check.RequestTenant(tn), Steps: steps})
	_, err = cw.recordAnswer(&history.ProbeRecord{Step: step, Want: reasons.TenantNotDrained.Reason(), WantCategory: category}, invoked, err, true)
	return err
}

// sweeps moves the clock by outboxSweepAdvance, and waits as sweepsBy
// says.
func (d *outboxDrive) sweeps(ctx context.Context) error {
	return d.sweepsBy(ctx, outboxSweepAdvance)
}

// steppedSweeps moves the clock forward to outboxSweepStep after the latest
// time that it had, and then by outboxSweepStep at a time, until it is
// outboxSweepAdvance after that time, and waits after each move as sweepsBy
// says.
func (d *outboxDrive) steppedSweeps(ctx context.Context) error {
	base := d.now
	if d.high.After(base) {
		base = d.high
	}
	moves := []time.Duration{base.Add(outboxSweepStep).Sub(d.now)}
	for range outboxSweepAdvance/outboxSweepStep - 1 {
		moves = append(moves, outboxSweepStep)
	}
	return d.sweepsBy(ctx, moves...)
}

// sweepsBy moves the clock forward by each move of moves in turn, waits
// after each until a pass of the upkeep that read the clock after the move
// at its end left no work before a later time, and records that the
// background work had ended at the commit time of the batch that the last
// wait sent.
//
// A pass whose end read the clock after the move is quiet only when it swept
// each hour that the move made due: a shard that it left before the move
// gives it a sweep due at once. A pass whose end read the clock before the
// move can record its quiet pass after the move, though. The steps of the
// upkeep run one at a time, so at most one such pass is in flight at the
// move, and it records before the pass after it ends. The first wait ends
// at a quiet pass, of that one or of a later one, so after it every quiet
// pass read the clock after the move, and the second wait ends at such a
// pass.
func (d *outboxDrive) sweepsBy(ctx context.Context, moves ...time.Duration) error {
	for _, by := range moves {
		if err := d.advance(by); err != nil {
			return err
		}
		for range 2 {
			if err := d.upkeepQuiet(ctx); err != nil {
				return err
			}
		}
	}
	d.s.rec.consume(history.ConsumeRecord{Worker: d.s.worker, Kind: check.ConsumeOutboxSettled})
	return nil
}

// clockBack moves the clock of the server back by outboxClockBack, sends
// events while the clock is behind the leader time, and waits until they
// are stored. It counts check.SceneOutboxClockBack when _emitted_at follows
// the clock back before d.high.
func (d *outboxDrive) clockBack(ctx context.Context) error {
	d.high = d.now
	back := d.now.Add(-outboxClockBack)
	if _, err := d.s.setClock(back); err != nil {
		return fmt.Errorf("move the clock of the server back: %w", err)
	}
	d.now = back
	d.s.jumped()
	o, res, err := d.send(ctx, d.batch(obA,
		d.emitTo(workload.OrgStream, []string{obOrgID}, " RETURNING _emitted_at"),
		d.emitTo(workload.KeepStream, []string{d.other}, ""),
	))
	if err != nil {
		return err
	}
	if o == history.OK && emittedInWindow(res, back, d.high) {
		d.s.scenes[check.SceneOutboxClockBack]++
	}
	return d.drained(ctx)
}

// emittedInWindow reports whether the first row of the first result of res
// holds an _emitted_at in [from, before).
func emittedInWindow(res *history.Response, from, before time.Time) bool {
	if res == nil || len(res.Results) == 0 || len(res.Results[0].Rows) == 0 || len(res.Results[0].Rows[0]) == 0 {
		return false
	}
	text := res.Results[0].Rows[0][0].Timestamp
	if text == nil {
		return false
	}
	at, err := history.ParseTimestamp(*text)
	return err == nil && !at.Before(from.Truncate(time.Microsecond)) && at.Before(before)
}

// killInDelivery holds the sends of the outboxes after the receiver stored
// their events and before the sender removes them, sends an event, waits
// until its send waits there, and ends the server with SIGKILL. The next
// life sends the event again, and the receiver finds that it stored it
// (check.SceneOutboxRedeliveredAfterKill).
func (d *outboxDrive) killInDelivery(ctx context.Context) error {
	hold := testport.OutboxAckHold
	if _, err := d.s.ctl.do(controlRequest{Op: "fault", Kind: string(testport.Disk), Name: hold, On: true}); err != nil {
		return fmt.Errorf("hold the sends of the outboxes before their removals: %w", err)
	}
	if err := d.sendAll(ctx, d.batch(obA, d.emitTo(workload.KeepStream, []string{d.other}, ""))); err != nil {
		return err
	}
	if _, err := d.s.ctl.do(controlRequest{Op: "stalled", Kind: string(testport.Disk), Name: hold, Count: 1}); err != nil {
		return fmt.Errorf("wait for a send of the outboxes that waits before its removal: %w", err)
	}
	return d.s.kill()
}

// upkeepQuiet reads the count of the quiet passes of the upkeep of the
// outboxes, sends a batch whose commit wakes the upkeep, and waits until the
// upkeep records a quiet pass after that read: a pass that ended with no
// work before a later time of the clock.
func (d *outboxDrive) upkeepQuiet(ctx context.Context) error {
	quiet := testport.OutboxUpkeepQuiet
	before, err := d.sceneCount(quiet)
	if err != nil {
		return err
	}
	if err := d.sendAll(ctx, d.batch(obIdle, history.Step{SQL: "TRUNCATE STREAM " + workload.KeepStream})); err != nil {
		return err
	}
	for range outboxPollTries {
		n, err := d.sceneCount(quiet)
		if err != nil {
			return err
		}
		if n > before {
			return nil
		}
		<-clock.NewTimer(clock.Real{}, outboxPoll).C()
	}
	return errors.New("the upkeep of the outboxes ended no quiet pass after a wake")
}

// sceneCount returns the count of the scene name of the server.
func (d *outboxDrive) sceneCount(name string) (uint64, error) {
	res, err := d.s.ctl.do(controlRequest{Op: "scene", Name: name})
	if err != nil {
		return 0, err
	}
	if res.Count == nil {
		return 0, fmt.Errorf("the scene request of %s has no count", name)
	}
	return *res.Count, nil
}
