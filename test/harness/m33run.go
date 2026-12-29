package harness

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

const (
	postDrainProbeTag    = "harness.post_drain_probe"
	m33AgeQueue          = "alt_ev_m33_age"
	m33SizeQueue         = "alt_ev_m33_sz"
	m33LightQueue        = "alt_ev_m33_lq"
	m33KillTable         = "m33_kill_t"
	m33TenantTable       = "m33_tn_t"
	m33OverflowCount     = 20
	m33SizeEvents        = 1000
	m33SizeEmitBatch     = 100
	m33SizeTermBatch     = 40
	m33SlotMaxInProgress = 1000
	m33ScenePollTries    = 1000
	m33ScenePollDelay    = 5 * time.Millisecond
	postDrainWait        = 5 * time.Second
	postDrainPoll        = 10 * time.Millisecond
)

// drainedProbeRef links one recorded post-drain system.queries probe operation
// to its unique request tag so statscheck excludes only the probe's own row.
type drainedProbeRef struct {
	opID    int
	selfTag string
}

// isCleanLife reports whether life runs to a clean stop without a kill, disk
// fault, self-stop, or file-corruption injection.
func (life serverLife) isCleanLife() bool {
	return life.want == "" &&
		life.selfStop == nil &&
		life.engineFlip == nil &&
		life.streamFlip == nil &&
		life.streamReadFlip == nil &&
		life.cpartFlip == nil &&
		(!life.load || (life.kill == nil && len(life.disk) == 0))
}

func (l *serverLives) newScriptServer(lifeIdx int, p *serverProcess) scriptServer {
	return scriptServer{
		dir: l.dir, addr: p.addr, auth: l.auth, layout: l.layout, ctl: p.control, rec: l.rec, worker: l.driver() + 1, scenes: l.scenes,
		kill:     func() error { return l.killProcess(lifeIdx, p) },
		jumped:   func() { l.driveJumps++ },
		setClock: func(at time.Time) (controlResponse, error) { return l.setOsClock(lifeIdx, p.control, at) },
		violate:  func(v history.Violation) { l.driveViolations = append(l.driveViolations, v) },
		lightOps: func(ctx context.Context) error {
			if len(l.run.defects) != 0 || l.run.authSeed.IsSome() || p.addr == "" || l.lifeKilled.Load() || p.hasExited() {
				return nil
			}
			return runM33LightOps(ctx, p.addr, l.auth, l.layout, l.run.seed, lifeIdx, l.driver()+14, l.rec)
		},
		probe: func(ctx context.Context) error {
			if p.addr == "" || l.lifeKilled.Load() || p.hasExited() {
				return nil
			}
			probe, perr := runPostDrainQueriesProbe(ctx, p.addr, l.auth, lifeIdx, l.driver()+15, l.rec)
			if perr != nil {
				return perr
			}
			l.drainProbes = append(l.drainProbes, probe)
			return nil
		},
	}
}

func (l *serverLives) hasFlipComparison() bool {
	return slices.ContainsFunc(l.run.lives, func(lf serverLife) bool {
		return lf.engineFlip != nil || lf.streamFlip != nil || lf.streamReadFlip != nil || lf.cpartFlip != nil
	})
}

func (l *serverLives) maybeRunM33LightOps(ctx context.Context, lifeIdx int, p *serverProcess, life serverLife) error {
	if len(l.run.defects) != 0 || l.run.authSeed.IsSome() || p.addr == "" || l.lifeKilled.Load() || p.hasExited() || !life.isCleanLife() || l.hasFlipComparison() {
		return nil
	}
	return runM33LightOps(ctx, p.addr, l.auth, l.layout, l.run.seed, lifeIdx, l.driver()+14, l.rec)
}

func (l *serverLives) maybeRunPostDrainProbe(ctx context.Context, lifeIdx int, p *serverProcess, life serverLife) error {
	if p.addr == "" || l.lifeKilled.Load() || p.hasExited() || !life.isCleanLife() {
		return nil
	}
	probe, perr := runPostDrainQueriesProbe(ctx, p.addr, l.auth, lifeIdx, l.driver()+15, l.rec)
	if perr != nil {
		return perr
	}
	l.drainProbes = append(l.drainProbes, probe)
	return nil
}

func runPostDrainQueriesProbe(ctx context.Context, addr string, auth authIdentity, life, worker int, rec *recorder) (drainedProbeRef, error) {
	cl, err := newServerClient(addr, history.EntryGRPC, auth)
	if err != nil {
		return drainedProbeRef{}, err
	}
	defer cl.close()
	const probeSQL = "SELECT id, tag, statement FROM system.queries"
	req := history.Request{
		EntryPoint: history.EntryGRPC,
		Life:       life,
		Tag:        opt.Some(postDrainProbeTag),
		Body:       history.QueryRequest{Step: history.Step{SQL: probeSQL}},
	}
	opID, err := rec.request(worker, req)
	if err != nil {
		return drainedProbeRef{}, err
	}
	// After a client cuts its TCP socket directly, the server observes FIN and
	// runs deferred inflight cleanup asynchronously. Poll within a short bound
	// so genuine leaks still remain present and fail OP-3.
	deadline := clock.Monotonic().Add(postDrainWait)
	var (
		res  *history.Response
		qerr error
	)
	for {
		res, qerr = execM33Query(ctx, cl, "", postDrainProbeTag, probeSQL)
		if qerr != nil || queriesOnlySelfTag(res, postDrainProbeTag) || !clock.Monotonic().Before(deadline) {
			break
		}
		<-clock.NewTimer(clock.Real{}, postDrainPoll).C()
	}
	if qerr != nil {
		end := endOfM33Err(qerr)
		rec.answer(opID, worker, end)
		return drainedProbeRef{opID: opID, selfTag: postDrainProbeTag}, nil
	}
	rec.answer(opID, worker, history.EndRequestEvent{
		Outcome:  history.OK,
		Response: opt.Some(*res),
	})
	return drainedProbeRef{opID: opID, selfTag: postDrainProbeTag}, nil
}

func queriesOnlySelfTag(res *history.Response, selfTag string) bool {
	if res == nil || len(res.Results) != 1 {
		return false
	}
	cols := res.Results[0].Columns
	tagIdx := slices.IndexFunc(cols, func(c history.Column) bool { return c.Name == "tag" })
	if tagIdx < 0 {
		return false
	}
	sawSelf := false
	for _, row := range res.Results[0].Rows {
		if tagIdx >= len(row) || row[tagIdx].String == nil || *row[tagIdx].String != selfTag {
			return false
		}
		if sawSelf {
			return false
		}
		sawSelf = true
	}
	return sawSelf
}

func runM33LightOps(ctx context.Context, addr string, auth authIdentity, layout sqlmodel.TenantLayout, seed Seed, life, worker int, rec *recorder) error {
	_, err := runM33LightOpsMarked(ctx, addr, auth, layout, seed, life, worker, rec)
	return err
}

func runM33LightOpsMarked(ctx context.Context, addr string, auth authIdentity, layout sqlmodel.TenantLayout, seed Seed, life, worker int, rec *recorder) ([]consumeMark, error) {
	cl, err := newServerClient(addr, history.EntryGRPC, auth)
	if err != nil {
		return nil, err
	}
	defer cl.close()
	tenants := []string{layout.Ref(layout.Base(), "t0"), layout.Ref(layout.Base(), "t1")}
	for _, step := range workload.NewStatsLoad(workload.StatsLoadConfig{
		Seed:    uint64(seed) ^ uint64(life+1)*0x9e3779b9,
		Tenants: tenants,
		Steps:   5,
	}) {
		if err := sendM33Request(ctx, cl, worker, workload.StatsStepRequest(history.EntryGRPC, life, step), rec); err != nil {
			return nil, err
		}
	}
	marker := consumerMarkers + int64(len(consumerWorkerOf)+20+life)*consumerMarkerSpan
	marker++
	// Give each life its own queue name so repeated lives never collide with
	// txmodel's createEvents check or inherit stale deliveries.
	queueName := fmt.Sprintf("%s_%d", m33LightQueue, life)
	setupKey := workload.DDLMarkerKey(marker)
	setup := []history.Step{
		{SQL: "CREATE QUEUE " + queueName + " (g h_tenant, type STRING, payload BYTES) TENANT KEY (g) WITH (max_size = '4 MiB', max_inflight_per_tenant = 8, ack_wait = '30 seconds', max_deliver = 2, retry_delay_min = '1 second', retry_delay_max = '2 seconds', completed_max_age = '60 seconds', completed_max_size = '1 MiB')"},
	}
	setupTx := history.ExecuteTxRequest{Key: opt.Some(setupKey), Steps: setup}
	if err := sendM33TxRequest(ctx, cl, worker, history.Request{
		EntryPoint: history.EntryGRPC,
		Life:       life,
		Tag:        opt.Some("m33.completed.setup"),
		Body:       setupTx,
	}, setupTx, rec, true); err != nil {
		// When an earlier life was killed before setup created h_tenant, skip
		// completed-event writes on this life while keeping stats checks above.
		if ce, ok := errors.AsType[*connect.Error](err); ok && ce.IsRemote() {
			if reason, rerr := reasonOf(ce); rerr == nil && reason == reasons.ObjectNotFound.Reason() && strings.Contains(err.Error(), "h_tenant") {
				return nil, nil
			}
		}
		return nil, fmt.Errorf("m33 light setup: %w", err)
	}
	// Select a deterministic seed whose ALTER, SettleAndEmit, and Read steps
	// all target queueName so two live deliveries are always supplied without
	// introducing an uncatalogued Consumer or wall-clock-anchored Schedule
	// into consumercheck/serial checks.
	const (
		unusedConsumer = "m33_unused_consumer"
		unusedSchedule = "m33_unused_schedule"
	)
	compSeed := uint64(seed) ^ uint64(life+1)*0x517cc1b7
	var preview []workload.CompletedLoadStep
	for {
		preview = workload.NewCompletedLoad(workload.CompletedLoadConfig{
			Seed:     compSeed,
			Consumer: unusedConsumer,
			Queue:    queueName,
			Schedule: unusedSchedule,
			Stream:   queueName,
			Tenants:  tenants,
			Steps:    3,
		})
		if len(preview) == 3 &&
			strings.HasPrefix(preview[0].Steps[0].SQL, "ALTER QUEUE ") &&
			len(preview[1].CausalSettlements) > 0 && preview[1].CausalSettlements[0].Target == queueName &&
			strings.Contains(preview[2].Steps[0].SQL, "completed_events("+queueName+")") {
			break
		}
		compSeed++
	}
	stepTenant := preview[1].Tenant
	deliveries, cMarks, err := takeM33LightDeliveries(ctx, cl, layout, queueName, stepTenant, worker, life, rec, &marker, 2)
	if err != nil {
		return cMarks, err
	}
	byEvent := make(map[string]workload.CompletedDelivery, len(deliveries))
	for _, d := range deliveries {
		byEvent[d.EventID] = d
	}
	for _, step := range workload.NewCompletedLoad(workload.CompletedLoadConfig{
		Seed:       compSeed,
		Consumer:   unusedConsumer,
		Queue:      queueName,
		Schedule:   unusedSchedule,
		Stream:     queueName,
		Tenants:    tenants,
		Deliveries: deliveries,
		Steps:      3,
	}) {
		req := workload.CompletedStepRequest(history.EntryGRPC, life, step)
		switch step.Kind {
		case workload.CompletedOpAlter:
			txReq := req.Body.(history.ExecuteTxRequest)
			marker++
			txReq.Key = opt.Some(workload.DDLMarkerKey(marker))
			req.Body = txReq
		case workload.CompletedOpSettleAndEmit:
			txReq := req.Body.(history.ExecuteTxRequest)
			for _, cs := range txReq.CausalSettlements {
				d, ok := byEvent[cs.EventID]
				if !ok {
					return cMarks, fmt.Errorf("m33 light settle step referenced unknown event %q", cs.EventID)
				}
				txReq.Settlements = append(txReq.Settlements, history.Settlement{
					Receipt: d.Receipt,
					Action:  cs.Action,
					Target:  cs.Target,
				})
			}
			marker++
			txReq.Steps = append(txReq.Steps, m33MarkerStep(stepTenant, marker))
			req.Body = txReq
		case workload.CompletedOpRead:
		}
		if err := sendM33Request(ctx, cl, worker, req, rec); err != nil {
			return cMarks, err
		}
	}
	return cMarks, nil
}

func takeM33LightDeliveries(
	ctx context.Context,
	cl *serverClient,
	layout sqlmodel.TenantLayout,
	target, tenant string,
	worker, life int,
	rec *recorder,
	marker *int64,
	want int,
) (_ []workload.CompletedDelivery, marks []consumeMark, err error) {
	markNow := func() int {
		if rec.mark == nil {
			return 0
		}
		rec.mu.Lock()
		defer rec.mu.Unlock()
		return rec.mark()
	}
	emitTarget := target
	emitSteps := make([]history.Step, want+1)
	for i := range want {
		emitSteps[i] = history.Step{SQL: fmt.Sprintf("EMIT INTO %s (type, payload) VALUES ('m33', x'%02x')", emitTarget, i+1)}
	}
	*marker++
	emitSteps[want] = m33MarkerStep(tenant, *marker)
	emitTx := history.ExecuteTxRequest{
		Steps:       emitSteps,
		CausalEmits: []history.CausalEmit{{Kind: history.CausalEmitStream, Target: emitTarget, Tenant: tenant}},
	}
	if err := sendM33TxRequest(ctx, cl, worker, history.Request{
		EntryPoint: history.EntryGRPC,
		Life:       life,
		Tenant:     optString(tenant),
		Tag:        opt.Some("m33.completed.emit_seed"),
		Body:       emitTx,
	}, emitTx, rec, true); err != nil {
		return nil, nil, fmt.Errorf("m33 light emit seed: %w", err)
	}
	startConsumes := len(rec.consumeHistory())
	invMark := markNow()
	cw := &consumerWorker{
		w: worker, life: life, consumer: target, layout: layout,
		rng: rand.New(rand.NewPCG(0x33, uint64(life+1))), rec: rec, client: cl,
		markers: *marker,
		acked:   map[string]int{}, termed: map[string]int{},
	}
	if err := cw.openWith(ctx, uint32(want+4)); err != nil {
		return nil, nil, fmt.Errorf("open Consume on %s: %w", target, err)
	}
	defer func() {
		*marker = max(*marker, cw.markers)
		_ = cw.closeConn()
		doneMark := markNow()
		n := len(rec.consumeHistory()) - startConsumes
		for range n {
			marks = append(marks, consumeMark{invoke: invMark, done: doneMark})
		}
	}()
	if err := cw.awaitSubscribed(ctx, subscribeHandshakeWait); err != nil {
		return nil, nil, err
	}
	out := make([]workload.CompletedDelivery, 0, want)
	// Drain at most a few stale NAK/DEFER deliveries from an earlier life on
	// another tenant before failing with a clear timeout.
	for drained := 0; len(out) < want; {
		switch w := cw.awaitDelivery(probeWait).(type) {
		case deliveryCame:
			cw.record(w.msg)
			msgTenant := w.msg.GetTenant().GetId()
			if msgTenant != tenant {
				if err := cw.settle(ctx, w.msg, history.Settlement{Receipt: w.msg.GetReceipt(), Action: history.SettleAck}); err != nil {
					return nil, nil, err
				}
				drained++
				if drained > 16 {
					return nil, nil, fmt.Errorf("m33 light deliveries on %s exceeded stale drain cap for tenant %q", target, tenant)
				}
				cw.conn.credit(1)
				continue
			}
			out = append(out, workload.CompletedDelivery{
				EventID: w.msg.GetEventId(),
				Receipt: w.msg.GetReceipt(),
				Target:  target,
				Tenant:  tenant,
			})
		case deliveryStreamEnded:
			return nil, nil, fmt.Errorf("m33 light Consume stream on %s ended with %d/%d deliveries", target, len(out), want)
		case deliveryWaitPassed:
			return nil, nil, fmt.Errorf("m33 light Consume on %s timed out with %d/%d deliveries for tenant %q", target, len(out), want, tenant)
		}
	}
	return out, nil, nil
}

func m33MarkerStep(tenant string, marker int64) history.Step {
	if tenant != "" {
		return workload.MarkerStepIn(tenant, marker)
	}
	return workload.MarkerStep(marker)
}

func sendM33Request(ctx context.Context, cl *serverClient, worker int, req history.Request, rec *recorder) error {
	if ctrl, isCtrl := req.Control(); isCtrl {
		opID, err := rec.request(worker, req)
		if err != nil {
			return err
		}
		resp, cerr := cl.db.Control(ctx, &osmiav1.ControlRequest{Sql: ctrl.SQL})
		if cerr != nil {
			rec.answer(opID, worker, endOfM33Err(cerr))
			return nil
		}
		rec.answer(opID, worker, history.EndRequestEvent{
			Outcome: history.OK,
			Control: opt.Some(history.ControlResult{
				Changed: opt.Some(resp.GetChanged()),
				Count:   opt.Some(resp.GetCount()),
			}),
		})
		return nil
	}
	if txReq, isTx := req.Body.(history.ExecuteTxRequest); isTx {
		return sendM33TxRequest(ctx, cl, worker, req, txReq, rec, false)
	}
	steps := req.Steps()
	if len(steps) == 0 {
		opID, err := rec.request(worker, req)
		if err != nil {
			return err
		}
		rec.answer(opID, worker, history.EndRequestEvent{Outcome: history.OK})
		return nil
	}
	_, err := execRecordedM33Query(ctx, cl, worker, req, rec)
	return err
}

func sendM33TxRequest(ctx context.Context, cl *serverClient, worker int, req history.Request, txReq history.ExecuteTxRequest, rec *recorder, mustSucceed bool) error {
	opID, err := rec.request(worker, req)
	if err != nil {
		return err
	}
	if len(txReq.Steps) == 0 {
		rec.answer(opID, worker, history.EndRequestEvent{Outcome: history.OK})
		return nil
	}
	protoSteps := make([]*osmiav1.SqlStep, len(txReq.Steps))
	for i, s := range txReq.Steps {
		ps, perr := protoStep(s)
		if perr != nil {
			rec.answer(opID, worker, endOfM33Err(perr))
			return perr
		}
		protoSteps[i] = ps
	}
	isCatalog := false
	if parsed, perr := syntax.Parse(txReq.Steps[0].SQL); perr == nil && parsed.Statement.Kind().Class().Sends(statements.RpcExecuteCatalogTx) {
		isCatalog = true
	}
	tag := valOrZero(req.Tag)
	if isCatalog {
		resp, cerr := cl.db.ExecuteCatalogTx(ctx, &osmiav1.ExecuteCatalogTxRequest{
			IdempotencyKey: valOrZero(txReq.Key),
			Tag:            tag,
			Statements:     protoSteps,
		})
		if cerr != nil {
			rec.answer(opID, worker, endOfM33Err(cerr))
			if mustSucceed {
				return cerr
			}
			return nil
		}
		res, serr := buildM33TxResponse(resp.GetReplayed(), resp.GetResults())
		if serr != nil {
			rec.answer(opID, worker, endOfM33Err(serr))
			return serr
		}
		rec.answer(opID, worker, history.EndRequestEvent{Outcome: history.OK, Response: opt.Some(*res)})
		return nil
	}
	tenant := valOrZero(req.Tenant)
	resp, terr := cl.db.ExecuteTx(ctx, &osmiav1.ExecuteTxRequest{
		Tenant:     check.RequestTenant(tenant),
		FenceToken: valOrZero(req.FenceToken),
		Tag:        tag,
		Steps:      protoSteps,
	})
	if terr != nil {
		rec.answer(opID, worker, endOfM33Err(terr))
		if mustSucceed {
			return terr
		}
		return nil
	}
	res, serr := buildM33TxResponse(resp.GetReplayed(), resp.GetResults())
	if serr != nil {
		rec.answer(opID, worker, endOfM33Err(serr))
		return serr
	}
	rec.answer(opID, worker, history.EndRequestEvent{Outcome: history.OK, Response: opt.Some(*res)})
	return nil
}

func buildM33TxResponse(replayed bool, results []*osmiav1.StepResult) (*history.Response, error) {
	res := &history.Response{Replayed: replayed}
	for _, r := range results {
		sr, err := stepResultOf(r)
		if err != nil {
			return nil, err
		}
		res.Results = append(res.Results, sr)
	}
	return res, nil
}

func execRecordedM33Query(ctx context.Context, cl *serverClient, worker int, req history.Request, rec *recorder) (*history.Response, error) {
	opID, err := rec.request(worker, req)
	if err != nil {
		return nil, err
	}
	steps := req.Steps()
	if len(steps) == 0 {
		rec.answer(opID, worker, history.EndRequestEvent{Outcome: history.OK})
		return &history.Response{}, nil
	}
	res, qerr := execM33Query(ctx, cl, valOrZero(req.Tenant), valOrZero(req.Tag), steps[0].SQL)
	if qerr != nil {
		rec.answer(opID, worker, endOfM33Err(qerr))
		return nil, nil
	}
	rec.answer(opID, worker, history.EndRequestEvent{
		Outcome:  history.OK,
		Response: opt.Some(*res),
	})
	return res, nil
}

func execM33Query(ctx context.Context, cl *serverClient, tenant, tag, sql string) (*history.Response, error) {
	stream, err := cl.db.Query(ctx, &osmiav1.QueryRequest{
		Sql:    sql,
		Tenant: check.RequestTenant(tenant),
		Tag:    tag,
	})
	if err != nil {
		return nil, err
	}
	var cols []*osmiav1.Column
	var rows []*osmiav1.Row
	for first := true; ; first = false {
		part, rerr := stream.Receive()
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return nil, errors.Join(rerr, stream.Close())
		}
		if first {
			cols = part.GetColumns()
		}
		rows = append(rows, part.GetRows()...)
	}
	if err := stream.Close(); err != nil {
		return nil, err
	}
	sr, err := resultOf(uint64(len(rows)), 0, cols, rows)
	if err != nil {
		return nil, err
	}
	return &history.Response{Results: []history.StepResult{sr}}, nil
}

func endOfM33KillTargetErr(err error) (history.EndRequestEvent, string) {
	ce, ok := errors.AsType[*connect.Error](err)
	if ok && ce.IsRemote() {
		if reason, rerr := reasonOf(ce); rerr == nil && reason == reasons.QueryKilled.Reason() {
			return history.EndRequestEvent{
				Outcome: history.Fail,
				Code:    optString(ce.Code().String()),
				Reason:  opt.Some(reason),
				Error:   opt.Some(err.Error()),
			}, reason
		}
	}
	end := endOfM33Err(err)
	reason, _ := end.Reason.Get()
	return end, reason
}

func endOfM33Err(err error) history.EndRequestEvent {
	o, code, reason, oerr := outcomeOf(err)
	if oerr != nil {
		return history.EndRequestEvent{
			Outcome: history.Unknown,
			Error:   opt.Some(errors.Join(err, oerr).Error()),
		}
	}
	return history.EndRequestEvent{
		Outcome: o,
		Code:    optString(code),
		Reason:  optString(reason),
		Error:   opt.Some(err.Error()),
	}
}

func m33SceneCount(ctl *control, name string) (uint64, error) {
	resp, err := ctl.do(controlRequest{Op: "scene", Name: name})
	if err != nil {
		return 0, err
	}
	if resp.Count == nil {
		return 0, fmt.Errorf("scene %q reply omitted count", name)
	}
	return *resp.Count, nil
}

func m33WaitScenePast(ctl *control, name string, before uint64, stepFn func() error) error {
	for i := range m33ScenePollTries {
		got, err := m33SceneCount(ctl, name)
		if err != nil {
			return err
		}
		if got > before {
			return nil
		}
		if stepFn != nil && i > 0 && i%100 == 0 {
			if err := stepFn(); err != nil {
				return err
			}
		}
		<-clock.NewTimer(clock.Real{}, m33ScenePollDelay).C()
	}
	return fmt.Errorf("scene %q did not advance past %d", name, before)
}

func runM33SceneSuite(ctx context.Context, d *scheduleDrive) error {
	if !testport.Enabled {
		return nil
	}
	// Create dedicated M33 queues under alt_ev_ prefix so ddlcheck and
	// txmodel track their schemas and settings without changing workload/load.go.
	setupSteps := []history.Step{
		// Lead with g Nullable(STRING) so type and payload take column IDs 2 and 3,
		// matching workload.EventDecodeColumns used by consumercheck.
		{SQL: "CREATE QUEUE " + m33AgeQueue + " (g Nullable(STRING), type STRING, payload BYTES) WITH (max_size = '4 MiB', max_inflight = 8, ack_wait = '30 seconds', max_deliver = 2, retry_delay_min = '1 second', retry_delay_max = '2 seconds', completed_max_age = '1 second', completed_max_size = '1 MiB')"},
		{SQL: "CREATE QUEUE " + m33SizeQueue + " (g Nullable(STRING), type STRING, payload BYTES) WITH (max_size = '4 MiB', max_inflight = 128, ack_wait = '60 seconds', max_deliver = 2, retry_delay_min = '1 second', retry_delay_max = '2 seconds', dead_letter_max_size = '4 MiB', completed_max_age = '60 seconds', completed_max_size = '1 MiB')"},
		{SQL: "CREATE TABLE " + m33KillTable + " (id INT64, PRIMARY KEY (id))"},
		{SQL: "CREATE TABLE " + m33TenantTable + " (g h_tenant, id INT64, PRIMARY KEY (g, id)) TENANT KEY (g)"},
	}
	if o, r, _, err := d.send(ctx, d.p.DDLOp(setupSteps)); err != nil || o != history.OK {
		return fmt.Errorf("m33 setup DDL failed: outcome=%s reason=%s err=%w", o, r, err)
	}
	if err := runM33CompletedAgeScene(ctx, d); err != nil {
		return err
	}
	if err := runM33CompletedSizeScene(ctx, d); err != nil {
		return err
	}
	if err := runM33StatsOverflowAndFlushScenes(ctx, d); err != nil {
		return err
	}
	if err := runM33KillScene(ctx, d); err != nil {
		return err
	}
	return runM33SlotBypassScene(ctx, d)
}

func runM33CompletedAgeScene(ctx context.Context, d *scheduleDrive) error {
	recBefore, err := m33SceneCount(d.s.ctl, testport.CompletedEventRecorded)
	if err != nil {
		return err
	}
	ageBefore, err := m33SceneCount(d.s.ctl, testport.CompletedEventEvictedAge)
	if err != nil {
		return err
	}
	if o, r, _, err := d.send(ctx, workload.ExecuteTxOp("", d.p.Marked([]history.Step{{SQL: "EMIT INTO " + m33AgeQueue + " (type, payload) VALUES ('m33', x'6d33333b')"}})...)); err != nil || o != history.OK {
		return fmt.Errorf("m33 age emit failed: outcome=%s reason=%s err=%w", o, r, err)
	}
	cw := &consumerWorker{
		w: d.s.worker + 10, consumer: m33AgeQueue, layout: d.s.layout,
		rng: rand.New(rand.NewPCG(0x33, 1)), rec: d.s.rec, client: d.client,
		markers: consumerMarkers + int64(len(consumerWorkerOf)+10)*consumerMarkerSpan,
		acked:   map[string]int{}, termed: map[string]int{},
	}
	msg, err := openAndTakeOneDelivery(ctx, cw, probeWait)
	if err != nil {
		return err
	}
	if err := errors.Join(cw.settle(ctx, msg, history.Settlement{Receipt: msg.GetReceipt(), Action: history.SettleAck}), cw.closeConn()); err != nil {
		return err
	}
	if err := m33WaitScenePast(d.s.ctl, testport.CompletedEventRecorded, recBefore, nil); err != nil {
		return err
	}
	if err := d.move(5 * time.Second); err != nil {
		return err
	}
	return m33WaitScenePast(d.s.ctl, testport.CompletedEventEvictedAge, ageBefore, func() error {
		return d.move(5 * time.Second)
	})
}

func runM33CompletedSizeScene(ctx context.Context, d *scheduleDrive) error {
	sizeBefore, err := m33SceneCount(d.s.ctl, testport.CompletedEventEvictedSize)
	if err != nil {
		return err
	}
	var rowVals strings.Builder
	for i := range m33SizeEmitBatch {
		if i > 0 {
			rowVals.WriteString(", ")
		}
		rowVals.WriteString("('m33', x'6d33333b')")
	}
	emitSQL := "EMIT INTO " + m33SizeQueue + " (type, payload) VALUES " + rowVals.String()
	for range m33SizeEvents / m33SizeEmitBatch {
		if o, r, _, err := d.send(ctx, workload.ExecuteTxOp("", d.p.Marked([]history.Step{{SQL: emitSQL}})...)); err != nil || o != history.OK {
			return fmt.Errorf("m33 size emit failed: outcome=%s reason=%s err=%w", o, r, err)
		}
	}
	cw := &consumerWorker{
		w: d.s.worker + 11, consumer: m33SizeQueue, layout: d.s.layout,
		rng: rand.New(rand.NewPCG(0x33, 2)), rec: d.s.rec, client: d.client,
		markers: consumerMarkers + int64(len(consumerWorkerOf)+11)*consumerMarkerSpan,
		acked:   map[string]int{}, termed: map[string]int{},
	}
	if err := cw.openWith(ctx, 128); err != nil {
		return err
	}
	defer func() { _ = cw.closeConn() }()
	longReason := strings.Repeat("r", commitrequest.MaxReasonBytes)
	taken := make([]*osmiav1.DeliveredMessage, 0, m33SizeTermBatch)
	for done := 0; done < m33SizeEvents; {
		msg, ok, ended := cw.conn.take()
		if ended {
			return fmt.Errorf("m33 size consume stream ended after %d/%d events", done, m33SizeEvents)
		}
		if !ok {
			<-clock.NewTimer(clock.Real{}, 2*time.Millisecond).C()
			continue
		}
		cw.record(msg)
		taken = append(taken, msg)
		if len(taken) < m33SizeTermBatch && done+len(taken) < m33SizeEvents {
			continue
		}
		settlements := make([]history.Settlement, len(taken))
		eventIDs := make([]string, len(taken))
		for i, m := range taken {
			settlements[i] = history.Settlement{
				Receipt: m.GetReceipt(),
				Action:  history.SettleTerm,
				Target:  m33SizeQueue,
			}
			eventIDs[i] = m.GetEventId()
		}
		if err := sendM33TermBatch(ctx, cw, settlements, eventIDs, longReason); err != nil {
			return err
		}
		cw.conn.credit(uint32(len(taken)))
		done += len(taken)
		taken = taken[:0]
	}
	return m33WaitScenePast(d.s.ctl, testport.CompletedEventEvictedSize, sizeBefore, nil)
}

func sendM33TermBatch(ctx context.Context, cw *consumerWorker, settlements []history.Settlement, eventIDs []string, reason string) error {
	cw.markers++
	marker := cw.markers
	steps := []history.Step{workload.MarkerStep(marker)}
	causal := make([]history.CausalSettlement, len(settlements))
	protoSteps := make([]*osmiav1.SqlStep, len(settlements)+1)
	for i, s := range settlements {
		protoSteps[i] = &osmiav1.SqlStep{
			Sql: "TERM ON " + m33SizeQueue + " $p1 REASON $p2",
			Params: map[string]*osmiav1.Value{
				"p1": {Kind: &osmiav1.Value_StringValue{StringValue: s.Receipt}},
				"p2": {Kind: &osmiav1.Value_StringValue{StringValue: reason}},
			},
		}
		causal[i] = history.CausalSettlement{
			EventID: eventIDs[i],
			Action:  history.SettleTerm,
			Target:  m33SizeQueue,
		}
	}
	mp, err := protoStep(steps[0])
	if err != nil {
		return err
	}
	protoSteps[len(settlements)] = mp
	req := history.Request{
		EntryPoint: history.EntryGRPC,
		Body: history.ExecuteTxRequest{
			Steps:             steps,
			Settlements:       settlements,
			CausalSettlements: causal,
		},
	}
	opID, err := cw.rec.request(cw.w, req)
	if err != nil {
		return err
	}
	_, err = cw.client.db.ExecuteTx(ctx, &osmiav1.ExecuteTxRequest{Steps: protoSteps})
	if err != nil {
		cw.rec.answer(opID, cw.w, endOfM33Err(err))
		return fmt.Errorf("m33 size TERM batch failed: %w", err)
	}
	cw.rec.answer(opID, cw.w, history.EndRequestEvent{Outcome: history.OK})
	return nil
}

func runM33StatsOverflowAndFlushScenes(ctx context.Context, d *scheduleDrive) error {
	stmtOvBefore, err := m33SceneCount(d.s.ctl, testport.StatementStatsOverflowOther)
	if err != nil {
		return err
	}
	tenantOvBefore, err := m33SceneCount(d.s.ctl, testport.TenantStatsOverflowOther)
	if err != nil {
		return err
	}
	stmtFlBefore, err := m33SceneCount(d.s.ctl, testport.StatementStatsFlushed)
	if err != nil {
		return err
	}
	tenantFlBefore, err := m33SceneCount(d.s.ctl, testport.TenantStatsFlushed)
	if err != nil {
		return err
	}
	for i := range m33OverflowCount {
		req := history.Request{
			EntryPoint: history.EntryGRPC,
			Tag:        opt.Some(fmt.Sprintf("m33.ov.stmt.%d", i)),
			Body:       history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}},
		}
		if err := sendM33Request(ctx, d.client, d.s.worker, req, d.s.rec); err != nil {
			return err
		}
	}
	sm := shardmap.Default()
	targetShard := sm.ShardForTenant(d.s.layout.Base(), "m33-ov-0")
	sameShard := make([]string, 0, m33OverflowCount)
	for i := 0; len(sameShard) < m33OverflowCount; i++ {
		cand := fmt.Sprintf("m33-ov-%d", i)
		if sm.ShardForTenant(d.s.layout.Base(), cand) == targetShard {
			sameShard = append(sameShard, d.s.layout.Ref(d.s.layout.Base(), cand))
		}
	}
	for _, tn := range sameShard {
		req := history.Request{
			EntryPoint: history.EntryGRPC,
			Tenant:     opt.Some(tn),
			Tag:        opt.Some("m33.ov.tenant"),
			Body:       history.QueryRequest{Step: history.Step{SQL: "SELECT id FROM " + m33TenantTable + " LIMIT 0"}},
		}
		if err := sendM33Request(ctx, d.client, d.s.worker, req, d.s.rec); err != nil {
			return err
		}
	}
	if err := m33WaitScenePast(d.s.ctl, testport.StatementStatsOverflowOther, stmtOvBefore, nil); err != nil {
		return err
	}
	if err := m33WaitScenePast(d.s.ctl, testport.TenantStatsOverflowOther, tenantOvBefore, nil); err != nil {
		return err
	}
	if err := d.move(65 * time.Second); err != nil {
		return err
	}
	adv := func() error { return d.move(30 * time.Second) }
	if err := m33WaitScenePast(d.s.ctl, testport.StatementStatsFlushed, stmtFlBefore, adv); err != nil {
		return err
	}
	return m33WaitScenePast(d.s.ctl, testport.TenantStatsFlushed, tenantFlBefore, adv)
}

func runM33KillScene(ctx context.Context, d *scheduleDrive) error {
	killBefore, err := m33SceneCount(d.s.ctl, testport.QueryKilled)
	if err != nil {
		return err
	}
	const targetTag = "m33.kill.target"
	targetWorker := d.s.worker + 12
	killWorker := d.s.worker + 13
	targetOpID, err := d.s.rec.request(targetWorker, history.Request{
		EntryPoint: history.EntryGRPC,
		Tag:        opt.Some(targetTag),
		Body:       history.TransactionRequest{},
	})
	if err != nil {
		return err
	}
	stream, err := d.client.db.Transaction(ctx)
	if err != nil {
		d.s.rec.answer(targetOpID, targetWorker, endOfM33Err(err))
		return err
	}
	defer func() { _ = stream.Close() }()
	if err := stream.Send(&osmiav1.TransactionRequest{
		Action: &osmiav1.TransactionRequest_Begin{
			Begin: &osmiav1.BeginTx{Tag: targetTag},
		},
	}); err != nil {
		d.s.rec.answer(targetOpID, targetWorker, endOfM33Err(err))
		return err
	}
	begun, err := stream.Receive()
	if err != nil || begun.GetBegun() == nil {
		if err == nil {
			err = fmt.Errorf("expected BeginTx Begun response, got %v", begun)
		}
		d.s.rec.answer(targetOpID, targetWorker, endOfM33Err(err))
		return err
	}
	qRes, err := execRecordedM33Query(ctx, d.client, killWorker, history.Request{
		EntryPoint: history.EntryGRPC,
		Tag:        opt.Some("m33.kill.find"),
		Body:       history.QueryRequest{Step: history.Step{SQL: "SELECT id, tag FROM system.queries"}},
	}, d.s.rec)
	if err != nil {
		d.s.rec.answer(targetOpID, targetWorker, endOfM33Err(err))
		return err
	}
	if qRes == nil {
		err := fmt.Errorf("system.queries lookup failed for idle transaction tag %q", targetTag)
		d.s.rec.answer(targetOpID, targetWorker, endOfM33Err(err))
		return err
	}
	var qid string
	if len(qRes.Results) == 1 {
		cols := qRes.Results[0].Columns
		idIdx := slices.IndexFunc(cols, func(c history.Column) bool { return c.Name == "id" })
		tagIdx := slices.IndexFunc(cols, func(c history.Column) bool { return c.Name == "tag" })
		for _, row := range qRes.Results[0].Rows {
			if idIdx >= 0 && tagIdx >= 0 && idIdx < len(row) && tagIdx < len(row) &&
				row[tagIdx].String != nil && *row[tagIdx].String == targetTag && row[idIdx].UUID != nil {
				qid = *row[idIdx].UUID
				break
			}
		}
	}
	if qid == "" {
		err := fmt.Errorf("system.queries missing idle transaction tag %q", targetTag)
		d.s.rec.answer(targetOpID, targetWorker, endOfM33Err(err))
		return err
	}
	killOpID, err := d.s.rec.request(killWorker, history.Request{
		EntryPoint: history.EntryGRPC,
		Tag:        opt.Some("m33.kill.ctrl"),
		Body: history.ControlRequest{
			SQL:            "KILL QUERY '" + qid + "'",
			KillTargetUUID: opt.Some(qid),
		},
	})
	if err != nil {
		d.s.rec.answer(targetOpID, targetWorker, history.EndRequestEvent{Outcome: history.Unknown, Error: opt.Some(err.Error())})
		return err
	}
	// An idle interactive transaction settles synchronously when killed,
	// avoiding BatchHold deadlocks where KILL QUERY waits for an uncancelable stall.
	killResp, killErr := d.client.db.Control(ctx, &osmiav1.ControlRequest{Sql: "KILL QUERY '" + qid + "'"})
	if killErr != nil {
		d.s.rec.answer(killOpID, killWorker, endOfM33Err(killErr))
	} else {
		d.s.rec.answer(killOpID, killWorker, history.EndRequestEvent{
			Outcome: history.OK,
			Control: opt.Some(history.ControlResult{
				Changed: opt.Some(killResp.GetChanged()),
				Count:   opt.Some(killResp.GetCount()),
			}),
		})
	}
	step := history.Step{SQL: "SELECT 1"}
	if serr := d.s.rec.step(targetOpID, targetWorker, step); serr != nil {
		return errors.Join(killErr, serr)
	}
	execErr := stream.Send(&osmiav1.TransactionRequest{
		Action: &osmiav1.TransactionRequest_Execute{
			Execute: &osmiav1.SqlStep{Sql: step.SQL},
		},
	})
	if execErr == nil {
		_, execErr = stream.Receive()
	}
	var execReason string
	if execErr != nil {
		end, r := endOfM33KillTargetErr(execErr)
		execReason = r
		d.s.rec.answer(targetOpID, targetWorker, end)
	} else {
		d.s.rec.answer(targetOpID, targetWorker, history.EndRequestEvent{Outcome: history.OK})
	}
	if killErr != nil {
		return killErr
	}
	if !killResp.GetChanged() {
		return fmt.Errorf("KILL QUERY %q returned Changed=false for live idle transaction", qid)
	}
	if execErr == nil {
		return fmt.Errorf("killed idle transaction %q accepted SELECT 1 instead of failing with QUERY_KILLED", qid)
	}
	if execReason != reasons.QueryKilled.Reason() {
		return fmt.Errorf("killed idle transaction %q failed with reason %q (err=%w), want %s", qid, execReason, execErr, reasons.QueryKilled.Reason())
	}
	return m33WaitScenePast(d.s.ctl, testport.QueryKilled, killBefore, nil)
}

func runM33SlotBypassScene(ctx context.Context, d *scheduleDrive) error {
	bypassBefore, err := m33SceneCount(d.s.ctl, testport.QuerySlotBypassed)
	if err != nil {
		return err
	}
	if _, err := d.s.ctl.do(controlRequest{Op: "fault", Kind: string(testport.Disk), Name: testport.BatchHoldAll, On: true}); err != nil {
		return err
	}
	releaseHold := func() error {
		_, err := d.s.ctl.do(controlRequest{Op: "fault", Kind: string(testport.Disk), Name: testport.BatchHoldAll, On: false})
		return err
	}
	errs := make([]error, m33SlotMaxInProgress)
	calls := testworkers.Start(m33SlotMaxInProgress, func(i int) error {
		_, errs[i] = d.client.db.ExecuteCatalogTx(ctx, &osmiav1.ExecuteCatalogTxRequest{
			Statements: []*osmiav1.SqlStep{{Sql: "DROP TABLE IF EXISTS m33_no_such_table"}},
		})
		return nil
	})
	_, stallErr := d.s.ctl.do(controlRequest{Op: "stalled", Kind: string(testport.Disk), Name: testport.BatchHoldAll, Count: m33SlotMaxInProgress})
	var qErr error
	if stallErr == nil {
		_, qErr = execM33Query(ctx, d.client, "", "m33.bypass.probe", "SELECT id, tag FROM system.queries")
	}
	relErr := releaseHold()
	waitErr := calls.Wait()
	if err := errors.Join(stallErr, qErr, relErr, waitErr); err != nil {
		return err
	}
	for i, e := range errs {
		if e != nil {
			return fmt.Errorf("m33 slot bypass held batch %d failed: %w", i, e)
		}
	}
	return m33WaitScenePast(d.s.ctl, testport.QuerySlotBypassed, bypassBefore, nil)
}
