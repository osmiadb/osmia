package harness

import (
	"context"
	"errors"
	"fmt"
	"io"
	"runtime"
	"slices"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"

	"connectrpc.com/connect/v2"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// cutLanded reports whether an operation of the history h cut its
// connection in the way of the kind kind.
func cutLanded(h []history.Event, kind int) bool {
	return slices.ContainsFunc(h, func(ev history.Event) bool {
		end, ok := ev.Kind.(history.EndRequestEvent)
		return ok && end.Cut && (valOrZero(end.Finish) == history.FinishCommit) == (kind == workload.CutAfterCommit)
	})
}

// cutFiller returns the Transaction number i that a life sends after the
// workers when no cut of the kind kind landed: it inserts its marker, and
// cuts its connection before the result of the insert, or after CommitTx.
func cutFiller(i, kind int) workload.TxOp {
	op := workload.InteractiveTxOp("", workload.FillerOp(i).Steps()...)
	body, _ := op.Transaction()
	if kind == workload.CutAfterCommit {
		body.Cut = opt.Some(workload.NewCutAfterCommit(0))
	} else {
		body.Cut = opt.Some(workload.NewCutAtStep(1, false))
	}
	op.Body = body
	return op
}

type txRunSpec struct {
	tenant            string
	fenceToken        string
	minCatalogVersion string
	afterStamp        opt.Val[string]
	stepCausal        []history.CausalSettlement
	body              txRunBody
}

type txRunBody interface {
	accept(txRunBodyVisitor)
}

//exhaustruct:enforce
type txDirectRun struct {
	mode        workload.TransactionMode
	steps       []history.Step
	decide      func([]history.StepResult) ([]history.Step, bool)
	idempotency opt.Val[workload.TxIdempotency]
	pipeline    opt.Val[workload.TxPipeline]
	cut         opt.Val[workload.TxStreamCut]
}

//exhaustruct:enforce
type txPageWalkRun struct {
	walk workload.TransactionPageWalkBody
}

//exhaustruct:enforce
type txRunBodyCases[R any] struct {
	direct   func(txDirectRun) R
	pageWalk func(txPageWalkRun) R
}

type txRunBodyVisitor interface {
	direct(txDirectRun)
	pageWalk(txPageWalkRun)
}

type txRunBodyMatcher[R any] struct {
	cases txRunBodyCases[R]
	out   R
}

func (m *txRunBodyMatcher[R]) direct(d txDirectRun)     { m.out = m.cases.direct(d) }
func (m *txRunBodyMatcher[R]) pageWalk(w txPageWalkRun) { m.out = m.cases.pageWalk(w) }

func (d txDirectRun) accept(v txRunBodyVisitor)   { v.direct(d) }
func (w txPageWalkRun) accept(v txRunBodyVisitor) { v.pageWalk(w) }

func (p txRunSpec) match[R any](c txRunBodyCases[R]) R {
	m := &txRunBodyMatcher[R]{cases: c}
	p.body.accept(m)
	return m.out
}

type txWalkState struct {
	base     history.Step
	phase    int // 0=forward, 1=backward, 2=done
	fwdPages int
	bwdPages int
	maxPages int
	backward bool
	yield    bool
	trailing []history.Step
	lastPrev string
}

func txDirectRunOf(p workload.TxOp, minCatalogVersion string, body workload.TransactionBody) txRunSpec {
	var decide func([]history.StepResult) ([]history.Step, bool)
	if cont, ok := body.Continuation.Get(); ok {
		decide = cont.Decide
	}
	return txRunSpec{
		tenant:            p.Tenant,
		fenceToken:        p.FenceToken,
		minCatalogVersion: minCatalogVersion,
		body: txDirectRun{
			mode:        body.Mode,
			steps:       body.Steps,
			decide:      decide,
			idempotency: body.Idempotency,
			pipeline:    body.Pipeline,
			cut:         body.Cut,
		},
	}
}

func txPageWalkRunOf(p workload.TxOp, minCatalogVersion string, body workload.TransactionPageWalkBody) txRunSpec {
	return txRunSpec{
		tenant:            p.Tenant,
		fenceToken:        p.FenceToken,
		minCatalogVersion: minCatalogVersion,
		body:              txPageWalkRun{walk: body},
	}
}

// errClientCut is why a Transaction whose client cut its connection ended.
var errClientCut = errors.New("the client cut its connection, and reads no answer")

// txRun is what the client of a Transaction saw.
type txRun struct {
	// results are the results of the statements that the server answered.
	results []history.StepResult
	// finish is FinishCommit or FinishRollback when the client sent
	// CommitTx or RollbackTx, and "" when it sent neither.
	finish string
	cut    bool
	// replayed says that the server answered BeginTx with the committed
	// answer of the idempotency key, in place of begun.
	replayed bool
	// stamp holds the stamp of CommitTxResult on commit or BeginTx replay.
	stamp opt.Val[string]
	// err is the error that ended the transaction: of the server, of the
	// connection, or errClientCut.
	err error
}

type txAccess int

const (
	txAccessReadWrite txAccess = iota + 1
	txAccessReadOnly
)

type txEnd int

const (
	txEndCommit txEnd = iota + 1
	txEndRollback
)

//exhaustruct:enforce
type txSetup struct {
	tenant      string
	fenceToken  string
	afterStamp  opt.Val[string]
	access      txAccess
	end         txEnd
	steps       []history.Step
	decide      func([]history.StepResult) ([]history.Step, bool)
	idempotency opt.Val[workload.TxIdempotency]
	pipeline    opt.Val[workload.TxPipeline]
	cut         opt.Val[workload.TxStreamCut]
	walk        opt.Val[txWalkState]
}

func resolveTxSetup(p txRunSpec) (txSetup, error) {
	if p.body == nil {
		return txSetup{}, errors.New("transaction run has no body")
	}
	type resolved struct {
		setup txSetup
		err   error
	}
	got := p.match(txRunBodyCases[resolved]{
		direct: func(d txDirectRun) resolved {
			if !d.mode.IsValid() {
				return resolved{err: errors.New("transaction has an uninitialized mode")}
			}
			if pipe, ok := d.pipeline.Get(); ok && pipe.Steps() <= 0 {
				return resolved{err: errors.New("transaction pipeline must have positive steps")}
			}
			if workload.HasStepParams(d.steps) {
				return resolved{err: errors.New("a Transaction cannot send step_params")}
			}
			access := txAccessReadWrite
			if d.mode.IsReadOnly() {
				access = txAccessReadOnly
			}
			end := txEndCommit
			if d.mode.IsRollback() {
				end = txEndRollback
			}
			return resolved{setup: txSetup{
				tenant:      p.tenant,
				fenceToken:  p.fenceToken,
				afterStamp:  p.afterStamp,
				access:      access,
				end:         end,
				steps:       slices.Clone(d.steps),
				decide:      d.decide,
				idempotency: d.idempotency,
				pipeline:    d.pipeline,
				cut:         d.cut,
				walk:        opt.None[txWalkState](),
			}}
		},
		pageWalk: func(w txPageWalkRun) resolved {
			type finishInfo struct {
				access   txAccess
				trailing []history.Step
			}
			fin := w.walk.Finish.Match(workload.PageWalkFinishCases[finishInfo]{
				ReadOnly:  func() finishInfo { return finishInfo{access: txAccessReadOnly, trailing: nil} },
				ReadWrite: func(ts []history.Step) finishInfo { return finishInfo{access: txAccessReadWrite, trailing: ts} },
			})
			if workload.HasStepParams(fin.trailing) {
				return resolved{err: errors.New("a Transaction cannot send step_params")}
			}
			step := w.walk.Step
			if step.PageDir == "" {
				step.PageDir = history.PageForward
			}
			maxPages := w.walk.MaxPages
			if maxPages <= 0 {
				maxPages = 8
			}
			if len(step.StepParams) > 0 {
				return resolved{err: errors.New("a Transaction cannot send step_params")}
			}
			end := txEndCommit
			if w.walk.Rollback {
				end = txEndRollback
			}
			return resolved{setup: txSetup{
				tenant:      p.tenant,
				fenceToken:  p.fenceToken,
				afterStamp:  p.afterStamp,
				access:      fin.access,
				end:         end,
				steps:       []history.Step{step},
				decide:      nil,
				idempotency: opt.None[workload.TxIdempotency](),
				pipeline:    opt.None[workload.TxPipeline](),
				cut:         w.walk.Cut,
				walk: opt.Some(txWalkState{
					base:     step,
					maxPages: maxPages,
					backward: w.walk.Backward,
					yield:    w.walk.Yield,
					trailing: fin.trailing,
				}),
			}}
		},
	})
	if got.err != nil {
		return txSetup{}, got.err
	}
	return got.setup, nil
}

// transact runs the Transaction p on a new stream of the client. Before it
// sends each statement, it calls sent with the statement, when sent is not
// nil. It returns what the client saw. It returns an error only when sent
// fails, when the client cannot cut its connection, when p carries step_params
// or invalid setup, or when the server answers out of the order of
// Transaction: a defect in the harness or in the server.
func (c *serverClient) transact(ctx context.Context, p txRunSpec, sent func(history.Step) error, between func() error) (run txRun, err error) {
	setup, err := resolveTxSetup(p)
	if err != nil {
		return run, err
	}
	if p.minCatalogVersion != "" {
		cctx, info := connect.NewClientContext(ctx)
		info.RequestHeader().Set("x-osmia-min-catalog-version", p.minCatalogVersion)
		ctx = cctx
	}
	stream, err := c.db.Transaction(ctx)
	if err != nil {
		run.err = err
		return run, nil
	}
	// clean says that the stream ended with no error after the last answer,
	// so that its close does not fail.
	clean := false
	defer func() {
		if !clean {
			_ = stream.Close()
			return
		}
		if cerr := stream.Close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("close the stream of a Transaction that ended: %w", cerr))
		}
	}()
	run, clean, err = c.runTxStream(stream, setup, sent, between)
	return run, err
}

func (c *serverClient) runTxStream(
	stream txStreamConn,
	setup txSetup,
	sent func(history.Step) error,
	between func() error,
) (run txRun, clean bool, err error) {
	t := txStream{stream: stream}
	var key, fingerprint string
	var ttl int64
	if id, ok := setup.idempotency.Get(); ok {
		key, ttl, fingerprint = id.Key, id.TTLSeconds, id.Fingerprint
	}
	readOnly := setup.access == txAccessReadOnly
	rollback := setup.end == txEndRollback
	steps := setup.steps
	begin := &osmiav1.BeginTx{Tenant: check.RequestTenant(setup.tenant), FenceToken: setup.fenceToken, IdempotencyKey: key, IdempotencyTtl: protoTTL(ttl), ReadOnly: readOnly, IdempotencyFingerprint: []byte(fingerprint)}
	res, end, err := t.call(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: begin}})
	switch {
	case err != nil:
		run.err = err
		return run, false, nil
	case !end && key != "" && res.GetCommitted().GetReplayed():
		// The key has a valid record: the stream ends after committed with no
		// step results on replay.
		run.replayed = true
		run.stamp = optString(res.GetCommitted().GetStamp())
		res, end, err = t.answer()
		if err == nil && !end {
			return run, false, outOfOrder("BeginTx", "the end of the stream after committed", res)
		}
		return run, err == nil, nil
	case end || res.GetBegun() == nil:
		return run, false, outOfOrder("BeginTx", "begun", res)
	}
	decided := setup.decide == nil
	pw, hasWalk := setup.walk.Get()
	cut, hasCut := setup.cut.Get()
	pipelineAt, placed := opt.None[int](), false
	for i := 0; ; i++ {
		if i == len(steps) && !decided {
			if between != nil {
				if err := between(); err != nil {
					return run, false, err
				}
			}
			more, rb := setup.decide(run.results)
			if workload.HasStepParams(more) {
				return run, false, errors.New("a Transaction cannot send step_params")
			}
			steps, rollback, decided = append(steps, more...), rollback || rb, true
		}
		if !placed && decided {
			placed = true
			if pipe, ok := setup.pipeline.Get(); ok && !rollback && !hasWalk {
				start := max(i, len(steps)-pipe.Steps())
				pipelineAt = opt.Some(start)
				// AtStep cuts must disconnect before CommitTx{} is sent;
				// AfterCommit cuts keep pipelining so disconnect follows the burst.
				if hasCut && cut.Match(workload.TxStreamCutCases[bool]{
					AfterCommit: func(workload.AfterCommitCut) bool { return false },
					AtStep:      func(sc workload.AtStepCut) bool { return sc.Step > start },
				}) {
					pipelineAt = opt.None[int]()
				}
			}
		}
		if i == len(steps) {
			break
		}
		if start, ok := pipelineAt.Get(); ok && i == start {
			break
		}
		if hasWalk && i > 0 && pw.phase < 2 && pw.yield {
			runtime.Gosched()
		}
		if sent != nil {
			if err := sent(steps[i]); err != nil {
				return run, false, err
			}
		}
		stepCut := opt.None[workload.AtStepCut]()
		if hasCut {
			stepCut = cut.Match(workload.TxStreamCutCases[opt.Val[workload.AtStepCut]]{
				AfterCommit: func(workload.AfterCommitCut) opt.Val[workload.AtStepCut] { return opt.None[workload.AtStepCut]() },
				AtStep: func(sc workload.AtStepCut) opt.Val[workload.AtStepCut] {
					if sc.Step == i+1 {
						return opt.Some(sc)
					}
					return opt.None[workload.AtStepCut]()
				},
			})
		}
		sc, at := stepCut.Get()
		step, err := protoStep(steps[i])
		if err != nil {
			return run, false, err
		}
		if err := t.send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Execute{Execute: step}}); err != nil {
			run.err = err
			return run, false, nil
		}
		if at && !sc.Answered {
			run, err = c.cutRun(run)
			return run, false, err
		}
		res, end, err := t.answer()
		switch {
		case err != nil:
			run.err = err
			return run, false, nil
		case end || res.GetStep() == nil:
			return run, false, outOfOrder("a SqlStep", "its result", res)
		}
		st := res.GetStep()
		sr, err := stepResultOf(st)
		if err != nil {
			return run, false, err
		}
		run.results = append(run.results, sr)
		if at {
			run, err = c.cutRun(run)
			return run, false, err
		}
		if hasWalk && pw.phase < 2 {
			switch pw.phase {
			case 0:
				pw.fwdPages++
				pw.lastPrev = sr.PrevPageToken
				if sr.NextPageToken != "" && pw.fwdPages < pw.maxPages {
					next := pw.base
					next.PageToken = sr.NextPageToken
					next.PageDir = history.PageForward
					steps = append(steps, next)
				} else if pw.backward && pw.lastPrev != "" {
					pw.phase = 1
					next := pw.base
					next.PageToken = pw.lastPrev
					next.PageDir = history.PageBackward
					steps = append(steps, next)
				} else {
					pw.phase = 2
					steps = append(steps, pw.trailing...)
				}
			case 1:
				pw.bwdPages++
				if sr.PrevPageToken != "" && pw.bwdPages < pw.maxPages {
					next := pw.base
					next.PageToken = sr.PrevPageToken
					next.PageDir = history.PageBackward
					steps = append(steps, next)
				} else {
					pw.phase = 2
					steps = append(steps, pw.trailing...)
				}
			}
		}
	}
	if rollback {
		run.finish = history.FinishRollback
		res, end, err := t.call(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Rollback{Rollback: &osmiav1.RollbackTx{}}})
		switch {
		case err != nil:
			run.err = err
		case !end:
			return run, false, outOfOrder("RollbackTx", "the end of the stream", res)
		}
		return run, err == nil, nil
	}
	start := len(steps)
	if s, ok := pipelineAt.Get(); ok {
		start = s
	}
	for j := start; j < len(steps); j++ {
		if sent != nil {
			if err := sent(steps[j]); err != nil {
				return run, false, err
			}
		}
		step, err := protoStep(steps[j])
		if err != nil {
			return run, false, err
		}
		if err := t.send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Execute{Execute: step}}); err != nil {
			run.err = err
			return run, false, nil
		}
	}
	run.finish = history.FinishCommit
	if err := t.send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Commit{Commit: &osmiav1.CommitTx{AfterStamp: valOrZero(setup.afterStamp)}}}); err != nil {
		run.err = err
		return run, false, nil
	}
	if hasCut {
		if after, ok := cut.Match(workload.TxStreamCutCases[opt.Val[workload.AfterCommitCut]]{
			AfterCommit: func(ac workload.AfterCommitCut) opt.Val[workload.AfterCommitCut] { return opt.Some(ac) },
			AtStep:      func(workload.AtStepCut) opt.Val[workload.AfterCommitCut] { return opt.None[workload.AfterCommitCut]() },
		}).Get(); ok {
			<-clock.NewTimer(clock.Real{}, after.Delay).C()
			run, err = c.cutRun(run)
			return run, false, err
		}
	}
	for range len(steps) - start {
		res, end, err := t.answer()
		switch {
		case err != nil:
			run.err = err
			return run, false, nil
		case end || res.GetStep() == nil:
			return run, false, outOfOrder("a SqlStep", "its result", res)
		}
		sr, err := stepResultOf(res.GetStep())
		if err != nil {
			return run, false, err
		}
		run.results = append(run.results, sr)
	}
	res, end, err = t.answer()
	switch {
	case err != nil:
		run.err = err
		return run, false, nil
	case end || res.GetCommitted() == nil:
		return run, false, outOfOrder("CommitTx", "committed", res)
	}
	run.stamp = optString(res.GetCommitted().GetStamp())
	// The answer committed says that the transaction committed. An error of
	// the stream after it, as when a kill ends the server, does not change
	// that.
	res, end, err = t.answer()
	if err == nil && !end {
		return run, false, outOfOrder("CommitTx", "the end of the stream after committed", res)
	}
	return run, err == nil, nil
}

// cutRun cuts the connections of the client, and returns run with the cut.
func (c *serverClient) cutRun(run txRun) (txRun, error) {
	run.cut, run.err = true, errClientCut
	return run, c.cut()
}

// txStreamConn is the Send/Receive surface of a Transaction client stream.
type txStreamConn interface {
	Send(*osmiav1.TransactionRequest) error
	Receive() (*osmiav1.TransactionResponse, error)
}

// txStream is the stream of one Transaction of the client.
type txStream struct {
	stream txStreamConn
}

// send sends msg. A stream that the server ended returns io.EOF from Send,
// and the error that ended it from the next Receive, so send returns nil
// then.
func (t txStream) send(msg *osmiav1.TransactionRequest) error {
	if err := t.stream.Send(msg); err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}

// answer returns the next response of the stream, or end when the stream
// ended with no error, or the error that ended the stream.
func (t txStream) answer() (res *osmiav1.TransactionResponse, end bool, err error) {
	res, err = t.stream.Receive()
	if errors.Is(err, io.EOF) {
		return nil, true, nil
	}
	return res, false, err
}

// call sends msg, and returns its answer, as answer does.
func (t txStream) call(msg *osmiav1.TransactionRequest) (*osmiav1.TransactionResponse, bool, error) {
	if err := t.send(msg); err != nil {
		return nil, false, err
	}
	return t.answer()
}

// outOfOrder returns the error of an answer to the message sent that is not
// the answer want: the response res, or the end of the stream when res is
// nil.
func outOfOrder(sent, want string, res *osmiav1.TransactionResponse) error {
	got := "the end of the stream"
	if res != nil {
		got = fmt.Sprintf("the response %v", res)
	}
	return fmt.Errorf("the server answered %s with %s, and Transaction answers it with %s", sent, got, want)
}

// sendTransaction runs the Transaction p as the operation op of worker w,
// records each statement in rec before it sends it, and returns the end of
// the operation.
func (c *serverClient) sendTransaction(ctx context.Context, op, w int, p txRunSpec, rec *recorder, between func() error) (history.EndRequestEvent, error) {
	causalAttached := len(p.stepCausal) == 0
	run, err := c.transact(ctx, p, func(s history.Step) error {
		var causal []history.CausalSettlement
		if !causalAttached {
			causal = slices.Clone(p.stepCausal)
			causalAttached = true
		}
		if err := rec.stepWithCausal(op, w, s, causal); err != nil {
			return fmt.Errorf("record a statement of a Transaction: %w", err)
		}
		return nil
	}, between)
	if err != nil {
		return history.EndRequestEvent{}, err
	}
	tenantPaged := p.match(txRunBodyCases[bool]{
		direct:   func(d txDirectRun) bool { return p.tenant != "" && workload.HasPagedStep(d.steps) },
		pageWalk: func(txPageWalkRun) bool { return p.tenant != "" },
	})
	stepRefusal := p.match(txRunBodyCases[bool]{
		direct:   func(d txDirectRun) bool { return d.mode.IsValid() && d.mode.IsStepRefusal() },
		pageWalk: func(txPageWalkRun) bool { return false },
	})
	o, code, info, err := transactionOutcome(run, tenantPaged, stepRefusal)
	if err != nil {
		return history.EndRequestEvent{}, err
	}
	end := history.EndRequestEvent{
		Outcome:  o,
		Response: optResponse(&history.Response{Results: run.results, Replayed: run.replayed, Stamp: run.stamp}),
		Code:     optString(code),
		Reason:   optString(info.reason),
		Finish:   optString(run.finish),
		Cut:      run.cut,
	}
	applyErrorInfo(&end, info)
	if run.err != nil {
		end.Error = opt.Some(run.err.Error())
	}
	return end, nil
}

// transactionOutcome returns the outcome of a Transaction that ended as run
// says, and the code and structured ErrorInfo metadata of its error. A
// Transaction whose client did not send CommitTx did not commit: its outcome
// is Fail whatever the error, unless the server replayed the first answer of
// its key. It returns an error that wraps errUnexpected for an error that the
// load does not cause.
func transactionOutcome(run txRun, tenantPaged, stepRefusal bool) (o history.Outcome, code string, info errorInfo, _ error) {
	if ce, ok := errors.AsType[*connect.Error](run.err); ok && ce.IsRemote() {
		var ierr error
		if info, ierr = errorInfoOf(ce); ierr != nil {
			return "", "", errorInfo{}, ierr
		}
		if stepRefusal && isStepRefusalReason(info.reason) {
			return history.Fail, ce.Code().String(), info, nil
		}
		if tenantPaged && info.reason == reasons.InvalidRequest.Reason() {
			return history.Fail, ce.Code().String(), info, nil
		}
	}
	o, code, reason, err := outcomeOf(run.err)
	if err != nil {
		return "", "", errorInfo{}, err
	}
	info.reason = reason
	if run.finish != history.FinishCommit && !run.replayed {
		o = history.Fail
	}
	return o, code, info, nil
}
