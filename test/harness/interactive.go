package harness

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"

	"connectrpc.com/connect/v2"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// The interactive transactions of the load. The client sends BeginTx with
// the tenant ID of the transaction, then each statement in a SqlStep, and
// reads the result of each statement before it sends the next. A transaction
// can decide its later statements from the rows that it read. It ends with
// CommitTx or RollbackTx. The history has the start of the transaction, each
// statement before the client sends it, and the end, with the results that
// the client got.
//
// The outcome of a transaction follows from what the client sent:
//
//   - OK: the server answered CommitTx with committed.
//   - Fail: the client never sent CommitTx, so the transaction did not
//     commit: it sent RollbackTx, an error ended the transaction before
//     CommitTx, or the client cut its connection before CommitTx. Or the
//     server answered CommitTx with an error that says that the
//     transaction did not commit.
//   - Unknown: the client sent CommitTx, and has no answer that says
//     whether the transaction committed.

// The shares of the batches of the load that go as an interactive
// transaction, in percent: as a Transaction with the same statements, and as
// a Transaction that decides its writes from its reads. A Transaction of the
// first kind ends with RollbackTx in about one in rollbackOneIn.
// A Transaction of the first kind that commits sends its last statements
// in CommitTx.steps in about one in commitStepsOneIn.
const (
	sameStatementsPercent = 25
	decidesPercent        = 10
	rollbackOneIn         = 6
	commitStepsOneIn      = 2
)

// isDDLOp reports whether op contains any DDL step.
func isDDLOp(op txOp) bool {
	if _, ok := check.ParseDDLMarker(op.key); ok {
		return true
	}
	for _, s := range op.steps {
		if strings.HasPrefix(s.SQL, "CREATE ") || strings.HasPrefix(s.SQL, "DROP ") {
			return true
		}
	}
	return false
}

// sendMode returns the request that the load sends for op, with the random
// numbers of rng. A Query or DDL batch stays as it is. Another batch stays
// as it is, goes as a Transaction with its statements, or gives its place to
// a Transaction that decides its writes from its reads (readThenWrite).
func (p *planner) sendMode(rng *rand.Rand, op txOp) txOp {
	if op.method != history.MethodExecuteTx || isDDLOp(op) || op.probe {
		return op
	}
	switch k := rng.IntN(100); {
	case k < sameStatementsPercent:
		op.method, op.limit, op.rollback = history.MethodTransaction, 0, rng.IntN(rollbackOneIn) == 0
		if !op.rollback && rng.IntN(commitStepsOneIn) == 0 {
			op.commitSteps = 1 + rng.IntN(len(op.steps))
		}
	case k < sameStatementsPercent+decidesPercent:
		tx := p.readThenWrite(rng, op.tenant)
		if rng.IntN(commitStepsOneIn) == 0 {
			tx.commitSteps = 1
		}
		return tx
	}
	return op
}

// ownTable returns a table of the data that no batch drops, scoped to tn:
// a tenant table when tn is non-empty, or a shared table when tn is "".
// In a contended load, it is the first table of that scope.
func (p *planner) ownTable(rng *rand.Rand, tn string) string {
	return p.tableFor(rng, tn)
}

// pointRead returns the statement that reads the row at the key k of the
// table name.
func pointRead(name string, k int64) history.Step {
	return history.Step{SQL: "SELECT * FROM " + name + " WHERE k >= $p1 AND k < $p2", Params: []history.Value{history.Int64Value(k), history.Int64Value(k + 1)}}
}

// readThenWrite returns a Transaction with the tenant ID tn, or with none
// when tn is "", that reads the rows at one or two hot keys of a table, and
// then writes amounts that the client computes from the rows that it read.
// With one key, it adds an amount, which can be negative, to n of the row;
// it inserts the row when the read found none, sets n to the start amount
// when it is NULL, and ends with RollbackTx when n would go below 0. With two
// keys, it moves an amount from the first row to the second, and ends with
// RollbackTx when a row is missing, when a row has a NULL n, or when the
// first row has less than the amount. A transaction that writes then inserts
// its marker, and commits.
func (p *planner) readThenWrite(rng *rand.Rand, tn string) txOp {
	name := p.ownTable(rng, tn)
	p.markers++
	m := p.markers
	keys := []int64{int64(rng.IntN(p.hot))}
	if p.hot > 1 && rng.IntN(2) == 0 {
		keys = append(keys, (keys[0]+1+int64(rng.IntN(p.hot-1)))%int64(p.hot))
	}
	amount := int64(rng.IntN(21) - 10)
	if len(keys) == 2 {
		amount = int64(1 + rng.IntN(10))
	}
	var reads []history.Step
	for _, k := range keys {
		reads = append(reads, pointRead(name, k))
	}
	set := func(k, n int64) history.Step {
		return history.Step{SQL: "UPDATE " + name + " SET n = $p1, w = $p2 WHERE k = $p3", Params: []history.Value{history.Int64Value(n), writerValue(m), history.Int64Value(k)}}
	}
	decide := func(results []history.StepResult) ([]history.Step, bool) {
		var writes []history.Step
		if len(keys) == 1 {
			n, state := amountOf(results[0])
			switch {
			case state == rowMissing:
				writes = []history.Step{{SQL: "INSERT INTO " + name + " " + insertColumns + " VALUES ($p1, $p2, $p3, $p4)", Params: []history.Value{history.Int64Value(keys[0]), writerValue(m), history.NullValue(), history.Int64Value(startAmount)}}}
			case state == rowNullAmount:
				writes = []history.Step{set(keys[0], startAmount)}
			case state == rowAmount && n+amount >= 0:
				writes = []history.Step{set(keys[0], n+amount)}
			default:
				return nil, true
			}
		} else {
			from, fromState := amountOf(results[0])
			to, toState := amountOf(results[1])
			if fromState != rowAmount || toState != rowAmount || from < amount {
				return nil, true
			}
			writes = []history.Step{set(keys[0], from-amount), set(keys[1], to+amount)}
		}
		return append(writes, check.MarkerStepIn(tn, m)), false
	}
	return txOp{method: history.MethodTransaction, tenant: tn, steps: reads, decide: decide}
}

// What a read of one key found.
const (
	rowMissing = iota
	rowNullAmount
	rowAmount
	// rowOther is a result with more than one row, or without the column n.
	rowOther
)

// amountOf returns what the result res of a read of one key found, and the
// amount n of the row.
func amountOf(res history.StepResult) (int64, int) {
	if len(res.Rows) == 0 {
		return 0, rowMissing
	}
	pos := slices.IndexFunc(res.Columns, func(c history.Column) bool { return c.Name == "n" })
	if len(res.Rows) > 1 || pos < 0 {
		return 0, rowOther
	}
	v := res.Rows[0][pos]
	switch {
	case v.Null:
		return 0, rowNullAmount
	case v.Int64 != nil:
		return *v.Int64, rowAmount
	}
	return 0, rowOther
}

// txCut is where the client of a request cuts its connection, as a client
// that goes away does. After the cut, the client reads no answer.
type txCut struct {
	// afterCommit says that a Transaction cuts after it sent CommitTx.
	// Otherwise, a Transaction cuts after it sent its statement number
	// step, from 1: before the result of the statement, or, with answered,
	// after it. A Transaction that sends fewer statements does not cut.
	afterCommit bool
	step        int
	answered    bool
	// delay is the time from the send of CommitTx to the cut, or from the
	// start of a batch to the cut.
	delay time.Duration
}

// The cuts of a run on a server.
const (
	cutNone = iota
	// cutInRequest cuts batches in the middle of their requests, and
	// Transactions after a statement.
	cutInRequest
	// cutAfterCommit cuts Transactions after they sent CommitTx.
	cutAfterCommit
)

// About one request in cutOneIn of a life with cuts, which the seed
// chooses, cuts its connection. The delay of a cut is 0 in about half of
// them, and otherwise a time under cutWindow, in which a commit can end.
const (
	cutOneIn  = 4
	cutWindow = 2 * time.Millisecond
)

// cutDelay returns the delay of a cut.
func cutDelay(rng *rand.Rand) time.Duration {
	if rng.IntN(2) == 0 {
		return 0
	}
	return time.Duration(rng.Int64N(int64(cutWindow)))
}

// withCuts returns the workers of the load l with the cuts of the kind kind
// in their requests, which the seed s chooses: with cutInRequest, of batches
// and of Transactions, and with cutAfterCommit, of Transactions.
func (l txLoad) withCuts(s Seed, kind int) []txWorker {
	rng := s.Rand(streamCuts)
	workers := make([]txWorker, len(l.workers))
	for w, tw := range l.workers {
		ops := slices.Clone(tw.ops)
		for i := range ops {
			if rng.IntN(cutOneIn) != 0 || ops[i].planned {
				continue
			}
			switch {
			case ops[i].method == history.MethodTransaction && kind == cutAfterCommit:
				ops[i].cut = &txCut{afterCommit: true, delay: cutDelay(rng)}
			case ops[i].method == history.MethodTransaction && kind == cutInRequest:
				// A Transaction that decides can cut at its first decided
				// statement too, and one whose last statements go only in
				// CommitTx.steps cuts before them.
				n := len(ops[i].steps)
				switch {
				case ops[i].commitOnly && ops[i].decide == nil:
					n -= ops[i].commitSteps
				case ops[i].decide != nil && !ops[i].commitOnly:
					n++
				}
				if n <= 0 {
					continue
				}
				ops[i].cut = &txCut{step: 1 + rng.IntN(n), answered: rng.IntN(2) == 0}
			case ops[i].method == history.MethodExecuteTx && kind == cutInRequest:
				ops[i].cut = &txCut{delay: cutDelay(rng)}
			}
		}
		workers[w] = txWorker{entry: tw.entry, ops: ops}
	}
	return workers
}

// cutLanded reports whether an operation of the history h cut its
// connection in the way of the kind kind.
func cutLanded(h []history.Event, kind int) bool {
	return slices.ContainsFunc(h, func(ev history.Event) bool {
		return ev.Cut && (ev.Finish == history.FinishCommit) == (kind == cutAfterCommit)
	})
}

// cutFiller returns the Transaction number i that a life sends after the
// workers when no cut of the kind kind landed: it inserts its marker, and
// cuts its connection before the result of the insert, or after CommitTx.
func cutFiller(i, kind int) txOp {
	op := fillerOp(i)
	op.method = history.MethodTransaction
	op.cut = &txCut{afterCommit: kind == cutAfterCommit, step: 1}
	return op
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
// sends each statement, it calls sent with the statement, when sent is not
// nil. It returns what the client saw. It returns an error only when sent
// fails, when the client cannot cut its connection, or when the server
// answers out of the order of Transaction: a defect in the harness or in the
// server.
func (c *serverClient) transact(ctx context.Context, p txOp, sent func(history.Step) error, between func() error) (run txRun, err error) {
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
		if cerr := stream.Close(); err == nil && clean && cerr != nil {
			err = fmt.Errorf("close the stream of a Transaction that ended: %w", cerr)
		}
	}()
	t := txStream{stream: stream}
	begin := &osmiav1.BeginTx{Tenant: check.RequestTenant(p.tenant), FenceToken: p.fenceToken, IdempotencyKey: p.key, IdempotencyTtl: protoTTL(p.ttlSeconds), ReadOnly: p.readOnly, IdempotencyFingerprint: []byte(p.fingerprint)}
	res, end, err := t.call(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: begin}})
	switch {
	case err != nil:
		run.err = err
		return run, nil
	case !end && p.key != "" && res.GetCommitted().GetReplayed():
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
	pw := p.pageWalk
	var (
		pwBase     history.Step
		pwPhase    int // 0=forward, 1=backward, 2=done
		pwFwdPages int
		pwBwdPages int
		pwMaxPages int
		pwLastPrev string
	)
	if pw != nil && len(steps) > 0 {
		pwBase = steps[0]
		if steps[0].PageDir == "" {
			steps[0].PageDir = history.PageForward
		}
		pwMaxPages = pw.maxPages
		if pwMaxPages <= 0 {
			pwMaxPages = 8
		}
	}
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
			if p.commitSteps > 0 && !rollback && pw == nil {
				commitAt = max(i, len(steps)-p.commitSteps)
				if p.cut != nil && !p.cut.afterCommit && p.cut.step > commitAt {
					commitAt = -1
				}
			}
		}
		if i == len(steps) || i == commitAt {
			break
		}
		if pw != nil && i > 0 && pwPhase < 2 && pw.yield {
			runtime.Gosched()
		}
		if sent != nil {
			if err := sent(steps[i]); err != nil {
				return run, err
			}
		}
		at := p.cut != nil && !p.cut.afterCommit && p.cut.step == i+1
		step, err := protoStep(steps[i])
		if err != nil {
			return run, err
		}
		if err := t.send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Execute{Execute: step}}); err != nil {
			run.err = err
			return run, nil
		}
		if at && !p.cut.answered {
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
		if pw != nil && pwPhase < 2 {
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
			if err := sent(st); err != nil {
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
	if p.cut != nil && p.cut.afterCommit {
		<-clock.NewTimer(clock.Real{}, p.cut.delay).C()
		return c.cutRun(run)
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
func (c *serverClient) sendTransaction(ctx context.Context, op, w int, p txOp, rec *recorder, between func() error) (history.Event, error) {
	run, err := c.transact(ctx, p, func(s history.Step) error {
		if err := rec.step(op, w, s); err != nil {
			return fmt.Errorf("record a statement of a Transaction: %w", err)
		}
		return nil
	}, between)
	if err != nil {
		return history.Event{}, err
	}
	tenantPaged := p.tenant != "" && (p.pageWalk != nil || check.HasPagedStep(p.steps))
	o, code, reason, err := transactionOutcome(run, tenantPaged)
	if err != nil {
		return history.Event{}, err
	}
	end := history.Event{Type: string(o), Response: &history.Response{Results: run.results, Replayed: run.replayed}, Code: code, Reason: reason, Finish: run.finish, Cut: run.cut, CommitSteps: run.commitSteps}
	if run.err != nil {
		end.Error = run.err.Error()
	}
	return end, nil
}

// transactionOutcome returns the outcome of a Transaction that ended as run
// says, and the code and the reason of its error. A Transaction whose client
// did not send CommitTx did not commit: its outcome is Fail whatever the
// error, unless the server replayed the first answer of its key. It returns
// an error that wraps errUnexpected for an error that the load does not
// cause.
func transactionOutcome(run txRun, tenantPaged bool) (o history.Outcome, code, reason string, _ error) {
	o, code, reason, err := outcomeOf(run.err)
	if err != nil {
		if tenantPaged {
			if ce, ok := errors.AsType[*connect.Error](run.err); ok && ce.IsRemote() {
				if r, rerr := reasonOf(ce); rerr == nil && r == reasons.InvalidRequest.Reason() {
					return history.Fail, ce.Code().String(), r, nil
				}
			}
		}
		return "", "", "", err
	}
	if run.finish != history.FinishCommit && !run.replayed {
		o = history.Fail
	}
	return o, code, reason, nil
}
