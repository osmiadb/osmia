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
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"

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

type txWalk struct {
	backward bool
	maxPages int
	yield    bool
	trailing []history.Step
}

type txCall struct {
	tenant            string
	fenceToken        string
	minCatalogVersion string
	steps             []history.Step
	decide            func([]history.StepResult) ([]history.Step, bool)
	rollback          bool
	readOnly          bool
	stepRefusal       bool
	idempotency       opt.Val[workload.TxIdempotency]
	commit            opt.Val[workload.TxCommitSteps]
	cut               opt.Val[workload.TxStreamCut]
	walk              opt.Val[txWalk]
}

func txCallOf(p workload.TxOp, minCatalogVersion string, body workload.TransactionBody) txCall {
	return txCall{
		tenant:            p.Tenant,
		fenceToken:        p.FenceToken,
		minCatalogVersion: minCatalogVersion,
		steps:             body.Steps,
		decide:            body.Decide,
		rollback:          body.Rollback,
		readOnly:          body.ReadOnly,
		stepRefusal:       body.StepRefusal,
		idempotency:       body.Idempotency,
		commit:            body.Commit,
		cut:               body.Cut,
		walk:              opt.None[txWalk](),
	}
}

func txWalkCallOf(p workload.TxOp, minCatalogVersion string, body workload.TransactionPageWalkBody) txCall {
	type finishInfo struct {
		readOnly bool
		trailing []history.Step
	}
	fin := body.Finish.Match(workload.PageWalkFinishCases[finishInfo]{
		ReadOnly:  func() finishInfo { return finishInfo{readOnly: true, trailing: nil} },
		ReadWrite: func(ts []history.Step) finishInfo { return finishInfo{readOnly: false, trailing: ts} },
	})
	return txCall{
		tenant:            p.Tenant,
		fenceToken:        p.FenceToken,
		minCatalogVersion: minCatalogVersion,
		steps:             []history.Step{body.Step},
		decide:            nil,
		rollback:          body.Rollback,
		readOnly:          fin.readOnly,
		stepRefusal:       false,
		idempotency:       opt.None[workload.TxIdempotency](),
		commit:            opt.None[workload.TxCommitSteps](),
		cut:               body.Cut,
		walk: opt.Some(txWalk{
			backward: body.Backward,
			maxPages: body.MaxPages,
			yield:    body.Yield,
			trailing: fin.trailing,
		}),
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
	// answer of the idempotency key, in place of begun. results then holds
	// the results of that answer.
	replayed bool
	// commitSteps is the number of the statements that the client sent in
	// CommitTx.steps.
	commitSteps int
	// err is the error that ended the transaction: of the server, of the
	// connection, or errClientCut.
	err error
}

// transact runs the Transaction p on a new stream of the client. Before it
// sends each statement, it calls sent with the statement and whether it goes
// in CommitTx.steps, when sent is not nil. It returns what the client saw. It
// returns an error only when sent fails, when the client cannot cut its
// connection, or when the server answers out of the order of Transaction: a
// defect in the harness or in the server.
func (c *serverClient) transact(ctx context.Context, p txCall, sent func(history.Step, bool) error, between func() error) (run txRun, err error) {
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
	t := txStream{stream: stream}
	var key, fingerprint string
	var ttl int64
	if id, ok := p.idempotency.Get(); ok {
		key, ttl, fingerprint = id.Key, id.TTLSeconds, id.Fingerprint
	}
	begin := &osmiav1.BeginTx{Tenant: check.RequestTenant(p.tenant), FenceToken: p.fenceToken, IdempotencyKey: key, IdempotencyTtl: protoTTL(ttl), ReadOnly: p.readOnly, IdempotencyFingerprint: []byte(fingerprint)}
	res, end, err := t.call(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: begin}})
	switch {
	case err != nil:
		run.err = err
		return run, nil
	case !end && key != "" && res.GetCommitted().GetReplayed():
		// The key has a valid record: the stream ends after committed,
		// which holds the results of the statements of CommitTx.steps of
		// the send that committed.
		run.replayed = true
		for _, st := range res.GetCommitted().GetResults() {
			sr, err := stepResultOf(st)
			if err != nil {
				return run, err
			}
			run.results = append(run.results, sr)
		}
		res, end, err = t.answer()
		if err == nil && !end {
			return run, outOfOrder("BeginTx", "the end of the stream after committed", res)
		}
		clean = err == nil
		return run, nil
	case end || res.GetBegun() == nil:
		return run, outOfOrder("BeginTx", "begun", res)
	}
	steps, rollback, decided := slices.Clone(p.steps), p.rollback, p.decide == nil
	pw, hasWalk := p.walk.Get()
	var (
		pwBase     history.Step
		pwPhase    int // 0=forward, 1=backward, 2=done
		pwFwdPages int
		pwBwdPages int
		pwMaxPages int
		pwLastPrev string
	)
	if hasWalk && len(steps) > 0 {
		pwBase = steps[0]
		if steps[0].PageDir == "" {
			steps[0].PageDir = history.PageForward
		}
		pwMaxPages = pw.maxPages
		if pwMaxPages <= 0 {
			pwMaxPages = 8
		}
	}
	commitSteps := 0
	if cs, ok := p.commit.Get(); ok {
		commitSteps = cs.Count
	}
	cut, hasCut := p.cut.Get()
	// commitAt is the index of the first statement that goes in
	// CommitTx.steps, or -1 when none does.
	commitAt, placed := -1, false
	for i := 0; ; i++ {
		if i == len(steps) && !decided {
			if between != nil {
				if err := between(); err != nil {
					return run, err
				}
			}
			more, rb := p.decide(run.results)
			steps, rollback, decided = append(steps, more...), rollback || rb, true
		}
		if !placed && decided {
			placed = true
			// A cut in a statement before CommitTx.steps leaves out
			// CommitTx, and a cut after CommitTx keeps its statements.
			if commitSteps > 0 && !rollback && !hasWalk {
				commitAt = max(i, len(steps)-commitSteps)
				if hasCut && cut.Match(workload.TxStreamCutCases[bool]{
					AfterCommit: func(workload.AfterCommitCut) bool { return false },
					AtStep:      func(sc workload.AtStepCut) bool { return sc.Step > commitAt },
				}) {
					commitAt = -1
				}
			}
			if commitAt < 0 && workload.HasStepParams(steps[i:]) {
				return run, errors.New("a Transaction cannot send step_params via TransactionRequest.execute")
			}
		}
		if i == len(steps) || i == commitAt {
			break
		}
		if len(steps[i].StepParams) > 0 {
			return run, fmt.Errorf("statement %d of a Transaction cannot send step_params via TransactionRequest.execute", i)
		}
		if hasWalk && i > 0 && pwPhase < 2 && pw.yield {
			runtime.Gosched()
		}
		if sent != nil {
			if err := sent(steps[i], false); err != nil {
				return run, err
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
			return run, err
		}
		if err := t.send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Execute{Execute: step}}); err != nil {
			run.err = err
			return run, nil
		}
		if at && !sc.Answered {
			return c.cutRun(run)
		}
		res, end, err := t.answer()
		switch {
		case err != nil:
			run.err = err
			return run, nil
		case end || res.GetStep() == nil:
			return run, outOfOrder("a SqlStep", "its result", res)
		}
		st := res.GetStep()
		sr, err := stepResultOf(st)
		if err != nil {
			return run, err
		}
		run.results = append(run.results, sr)
		if at {
			return c.cutRun(run)
		}
		if hasWalk && pwPhase < 2 {
			switch pwPhase {
			case 0:
				pwFwdPages++
				pwLastPrev = sr.PrevPageToken
				if sr.NextPageToken != "" && pwFwdPages < pwMaxPages {
					next := pwBase
					next.PageToken = sr.NextPageToken
					next.PageDir = history.PageForward
					steps = append(steps, next)
				} else if pw.backward && pwLastPrev != "" {
					pwPhase = 1
					next := pwBase
					next.PageToken = pwLastPrev
					next.PageDir = history.PageBackward
					steps = append(steps, next)
				} else {
					pwPhase = 2
					steps = append(steps, pw.trailing...)
				}
			case 1:
				pwBwdPages++
				if sr.PrevPageToken != "" && pwBwdPages < pwMaxPages {
					next := pwBase
					next.PageToken = sr.PrevPageToken
					next.PageDir = history.PageBackward
					steps = append(steps, next)
				} else {
					pwPhase = 2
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
			return run, outOfOrder("RollbackTx", "the end of the stream", res)
		}
		clean = err == nil
		return run, nil
	}
	run.finish = history.FinishCommit
	commit := &osmiav1.CommitTx{}
	var last []history.Step
	if commitAt >= 0 {
		last = steps[commitAt:]
	}
	for _, st := range last {
		if sent != nil {
			if err := sent(st, true); err != nil {
				return run, err
			}
		}
		step, err := protoStep(st)
		if err != nil {
			return run, err
		}
		commit.Steps = append(commit.Steps, step)
	}
	run.commitSteps = len(commit.Steps)
	if err := t.send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Commit{Commit: commit}}); err != nil {
		run.err = err
		return run, nil
	}
	if hasCut {
		if after, ok := cut.Match(workload.TxStreamCutCases[opt.Val[workload.AfterCommitCut]]{
			AfterCommit: func(ac workload.AfterCommitCut) opt.Val[workload.AfterCommitCut] { return opt.Some(ac) },
			AtStep:      func(workload.AtStepCut) opt.Val[workload.AfterCommitCut] { return opt.None[workload.AfterCommitCut]() },
		}).Get(); ok {
			<-clock.NewTimer(clock.Real{}, after.Delay).C()
			return c.cutRun(run)
		}
	}
	res, end, err = t.answer()
	switch {
	case err != nil:
		run.err = err
		return run, nil
	case end || res.GetCommitted() == nil:
		return run, outOfOrder("CommitTx", "committed", res)
	}
	for _, st := range res.GetCommitted().GetResults() {
		sr, err := stepResultOf(st)
		if err != nil {
			return run, err
		}
		run.results = append(run.results, sr)
	}
	// The answer committed says that the transaction committed. An error of
	// the stream after it, as when a kill ends the server, does not change
	// that.
	res, end, err = t.answer()
	if err == nil && !end {
		return run, outOfOrder("CommitTx", "the end of the stream after committed", res)
	}
	clean = err == nil
	return run, nil
}

// cutRun cuts the connections of the client, and returns run with the cut.
func (c *serverClient) cutRun(run txRun) (txRun, error) {
	run.cut, run.err = true, errClientCut
	return run, c.cut()
}

// txStream is the stream of one Transaction of the client.
type txStream struct {
	stream osmiav1connect.DatabaseServiceTransactionClientStream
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
func (c *serverClient) sendTransaction(ctx context.Context, op, w int, p txCall, rec *recorder, between func() error) (history.EndRequestEvent, error) {
	run, err := c.transact(ctx, p, func(s history.Step, commitStep bool) error {
		if err := rec.step(op, w, s, commitStep); err != nil {
			return fmt.Errorf("record a statement of a Transaction: %w", err)
		}
		return nil
	}, between)
	if err != nil {
		return history.EndRequestEvent{}, err
	}
	tenantPaged := p.tenant != "" && (p.walk.IsSome() || workload.HasPagedStep(p.steps))
	o, code, info, err := transactionOutcome(run, tenantPaged, p.stepRefusal)
	if err != nil {
		return history.EndRequestEvent{}, err
	}
	end := history.EndRequestEvent{
		Outcome:     o,
		Response:    optResponse(&history.Response{Results: run.results, Replayed: run.replayed}),
		Code:        optString(code),
		Reason:      optString(info.reason),
		Finish:      optString(run.finish),
		Cut:         run.cut,
		CommitSteps: run.commitSteps,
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
