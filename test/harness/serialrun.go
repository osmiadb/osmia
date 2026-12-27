package harness

import (
	"bufio"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"connectrpc.com/connect/v2"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// The files of a serial run, in its directory, next to the data directory
// "data" and the output of its server.
const (
	// fileSerialSteps holds the steps of the serial run with the answers of
	// its server, one on each line.
	fileSerialSteps = "steps.jsonl"
)

// checkSerial runs the serial run of the run whose history and commits c
// checked, and checks it with CheckSerial and CheckSerialState. state is the
// content of the Table / State layer of the run at its last stop. The
// serial run keeps its data directory, its steps, and the output of its
// server in the new directory dir.
//
// checkSerial returns an error when it cannot run the serial run, which is a
// defect in the harness or in its environment.
func checkSerial(ctx context.Context, dir string, c *check.TxChecker, state history.Model, authSeed opt.Val[uint64], auth authIdentity, layout sqlmodel.TenantLayout) ([]history.Violation, error) {
	steps, vs, err := c.SerialPlan()
	if vs != nil {
		return vs, nil
	}
	if err != nil {
		return nil, fmt.Errorf("plan the serial run: %w", err)
	}
	if err := os.Mkdir(dir, 0o755); err != nil {
		return nil, fmt.Errorf("make the directory of the serial run: %w", err)
	}
	dataDir := filepath.Join(dir, "data")
	stop, err := runServerLife(ctx, dir, 0, dataDir, authSeed, func(addr string) error {
		return sendSerial(ctx, addr, auth, c.Ops(), c.SerialRequest, steps)
	})
	if err != nil {
		return nil, fmt.Errorf("the serial run: %w", err)
	}
	if err := writeFile(filepath.Join(dir, fileSerialSteps), func(w *bufio.Writer) error {
		for _, s := range steps {
			b, err := json.Marshal(s)
			if err != nil {
				return fmt.Errorf("encode the step of operation %d: %w", s.Op, err)
			}
			if _, err := w.Write(append(b, '\n')); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}
	vs = check.CheckSerial(c.Ops(), steps)
	if sv := check.CheckStop(stop, nil); len(sv) > 0 {
		// The server stopped by itself, so its state does not hold every
		// step.
		for k := range sv {
			sv[k].Message = "the server of the serial run: " + sv[k].Message
		}
		return append(vs, sv...), nil
	}
	_, serialByShard, err := openStopAll(dataDir, nil)
	if err != nil {
		return append(vs, history.Violation{Check: history.CheckNameSerial, Invariant: "TX-1", Message: fmt.Sprintf("the state that the server of the serial run kept at its stop does not open: %v", err)}), nil
	}
	serial, mergeVs := check.MergeShardLayers(serialByShard)
	vs = append(vs, mergeVs...)
	return append(vs, check.CheckSerialState(state, serial, layout)...), nil
}

// sendSerial sends the request that request returns for each step to the
// server at addr, one after the other, through the entry point of the
// request, and keeps the answer in the step. When a request passes a
// page_token produced by an earlier step of the same request, sendSerial
// substitutes the page_token emitted by the serial server because page tokens
// are bound to the server's database history. It returns an error only when
// it cannot send a request, which is a defect in the harness.
func sendSerial(ctx context.Context, addr string, auth authIdentity, ops []history.Op, request func(check.SerialStep) history.Request, steps []check.SerialStep) error {
	clients := map[string]*serverClient{}
	defer func() {
		for _, c := range clients {
			c.close()
		}
	}()
	for k := range steps {
		// The serial run sends each transaction once, and so with no
		// idempotency key.
		req := request(steps[k])
		req.MinCatalogVersion = opt.None[string]()
		req.Body = req.Match(history.RequestBodyCases[history.RequestBody]{
			ExecuteTx: func(b history.ExecuteTxRequest) history.RequestBody {
				b.Key, b.TTLSeconds = opt.None[string](), opt.None[int64]()
				return b
			},
			Query: func(b history.QueryRequest) history.RequestBody { return b },
			Transaction: func(b history.TransactionRequest) history.RequestBody {
				b.Key, b.TTLSeconds = opt.None[string](), opt.None[int64]()
				return b
			},
			Control: func(b history.ControlRequest) history.RequestBody { return b },
		})
		c, ok := clients[req.EntryPoint]
		if !ok {
			var err error
			if c, err = newServerClient(addr, req.EntryPoint, auth); err != nil {
				return err
			}
			clients[req.EntryPoint] = c
		}
		origOp := ops[steps[k].Op]
		var (
			res *history.Response
			err error
		)
		if b, isTx := req.Transaction(); isTx {
			refs, lastSrc := serialPageTokenRefs(origOp, b.Steps)
			if lastSrc >= 0 {
				var results []history.StepResult
				var fatalErr error
				results, err, fatalErr = runRemappedTx(ctx, c, valOrZero(req.Tenant), valOrZero(req.FenceToken), b.ReadOnly, false, b.Steps, refs)
				if fatalErr != nil {
					return fatalErr
				}
				if err == nil {
					res = &history.Response{Results: results}
				}
			} else {
				res, err = c.send(ctx, &req)
			}
		} else {
			if b, isExec := req.ExecuteTx(); isExec {
				refs, lastSrc := serialPageTokenRefs(origOp, b.Steps)
				if lastSrc >= 0 && !workload.HasStepParams(b.Steps[:lastSrc+1]) {
					remapped, fatalErr := remapExecuteTxPageTokens(ctx, c, valOrZero(req.Tenant), valOrZero(req.FenceToken), b.Steps, refs, lastSrc)
					if fatalErr != nil {
						return fatalErr
					}
					b.Steps = remapped
					req.Body = b
				}
			}
			res, err = c.send(ctx, &req)
		}
		if err == nil {
			steps[k].Response = res
			continue
		}
		steps[k].Error = err.Error()
		if ce, ok := errors.AsType[*connect.Error](err); ok {
			steps[k].Code = ce.Code().String()
			if steps[k].Reason, err = reasonOf(ce); err != nil {
				return err
			}
		}
	}
	return nil
}

// serialPageTokenRef identifies the earlier kept step in the same request
// whose emitted page token feeds a later step's PageToken field.
type serialPageTokenRef struct {
	src  int
	prev bool
}

// serialPageTokenRefs maps each step in keptSteps whose PageToken was issued
// by an earlier kept step of origOp to that producer step. It returns the max
// producer step index, or -1 when no step needs remapping.
func serialPageTokenRefs(origOp history.Op, keptSteps []history.Step) ([]opt.Val[serialPageTokenRef], int) {
	refs := make([]opt.Val[serialPageTokenRef], len(keptSteps))
	lastSrc := -1
	if origOp.Request == nil || origOp.Request.Body == nil || len(keptSteps) < 2 {
		return refs, -1
	}
	if origOp.Response != nil && !origOp.Response.Replayed {
		origSteps := origOp.Request.Steps()
		if len(origOp.Response.Results) != len(origSteps) {
			return refs, -1
		}
		var keep []bool
		if _, isTx := origOp.Request.Transaction(); isTx {
			keep = make([]bool, len(origSteps))
			for i, st := range origSteps {
				keep[i] = !check.SerialLeftOut(st.SQL)
			}
		} else {
			_, keep = checkcore.ProjectSerialSteps(origSteps, check.SerialLeftOut)
		}
		producers := map[string]serialPageTokenRef{}
		keptIdx := 0
		for i, ok := range keep {
			if !ok {
				continue
			}
			r := origOp.Response.Results[i]
			if r.NextPageToken != "" {
				if _, exists := producers[r.NextPageToken]; !exists {
					producers[r.NextPageToken] = serialPageTokenRef{src: keptIdx, prev: false}
				}
			}
			if r.PrevPageToken != "" {
				if _, exists := producers[r.PrevPageToken]; !exists {
					producers[r.PrevPageToken] = serialPageTokenRef{src: keptIdx, prev: true}
				}
			}
			keptIdx++
		}
		if keptIdx != len(keptSteps) {
			return refs, -1
		}
		for j, st := range keptSteps {
			if st.PageToken == "" {
				continue
			}
			if ref, ok := producers[st.PageToken]; ok && ref.src < j {
				refs[j] = opt.Some(ref)
				lastSrc = max(lastSrc, ref.src)
			}
		}
		return refs, lastSrc
	}
	if origOp.Response != nil {
		return refs, -1
	}
	if isStepRefusalProbe(origOp.Request) {
		return refs, -1
	}
	// When the original outcome was unknown, origOp.Response is absent; match
	// each non-marker token to the most recent earlier step with the same
	// SQL, params, and page_size.
	for j, st := range keptSteps {
		if st.PageToken == "" || st.PageToken == workload.PageTokenMarker {
			continue
		}
		wantParams := history.RowText(st.Params)
		for m := j - 1; m >= 0; m-- {
			if keptSteps[m].SQL == st.SQL && keptSteps[m].PageSize == st.PageSize && history.RowText(keptSteps[m].Params) == wantParams {
				refs[j] = opt.Some(serialPageTokenRef{src: m, prev: st.PageDir == history.PageBackward})
				lastSrc = max(lastSrc, m)
				break
			}
		}
	}
	return refs, lastSrc
}

func isStepRefusalProbe(req *history.Request) bool {
	return req.Match(history.RequestBodyCases[bool]{
		ExecuteTx: func(b history.ExecuteTxRequest) bool {
			p, ok := b.Probe.Get()
			if !ok {
				return false
			}
			return p.Match(history.ExecuteTxProbeCases[bool]{
				KeyReuse:    func() bool { return false },
				Redrive:     func() bool { return false },
				FoldPair:    func() bool { return false },
				Boundary:    func() bool { return false },
				Refusal:     func() bool { return true },
				StepRefusal: func() bool { return true },
			})
		},
		Query: func(history.QueryRequest) bool { return false },
		Transaction: func(b history.TransactionRequest) bool {
			p, ok := b.Probe.Get()
			if !ok {
				return false
			}
			return p.Match(history.TransactionProbeCases[bool]{
				KeyReuse:    func() bool { return false },
				StepRefusal: func() bool { return true },
			})
		},
		Control: func(history.ControlRequest) bool { return false },
	})
}

func allSelectSteps(steps []history.Step) bool {
	for _, st := range steps {
		p, err := syntax.Parse(st.SQL)
		if err != nil {
			return false
		}
		if _, ok := p.Statement.(*syntax.Query); !ok {
			return false
		}
	}
	return true
}

// remapExecuteTxPageTokens executes steps[:lastSrc+1] in a rolled-back
// interactive transaction to obtain the serial server's page tokens, then
// returns a cloned step slice with those tokens substituted. If the preflight
// hits an RPC error, it returns steps unchanged so the actual ExecuteTx call
// records the server's error.
func remapExecuteTxPageTokens(
	ctx context.Context,
	c *serverClient,
	tenant, fenceToken string,
	steps []history.Step,
	refs []opt.Val[serialPageTokenRef],
	lastSrc int,
) ([]history.Step, error) {
	readOnly := allSelectSteps(steps[:lastSrc+1])
	results, rpcErr, fatalErr := runRemappedTx(ctx, c, tenant, fenceToken, readOnly, true, steps[:lastSrc+1], refs[:lastSrc+1])
	if fatalErr != nil {
		return nil, fatalErr
	}
	if rpcErr != nil {
		return steps, nil
	}
	out := slices.Clone(steps)
	for j, refVal := range refs {
		ref, ok := refVal.Get()
		if !ok || ref.src >= len(results) {
			continue
		}
		tok := results[ref.src].NextPageToken
		if ref.prev {
			tok = results[ref.src].PrevPageToken
		}
		if tok != "" {
			out[j].PageToken = tok
		}
	}
	return out, nil
}

// runRemappedTx executes steps sequentially in an interactive transaction,
// substituting any step's PageToken referenced by refs from the server's own
// earlier step results.
func runRemappedTx(
	ctx context.Context,
	c *serverClient,
	tenant, fenceToken string,
	readOnly, rollback bool,
	steps []history.Step,
	refs []opt.Val[serialPageTokenRef],
) (results []history.StepResult, rpcErr, fatalErr error) {
	stream, err := c.db.Transaction(ctx)
	if err != nil {
		return nil, err, nil
	}
	clean := false
	defer func() {
		if !clean {
			_ = stream.Close()
			return
		}
		if cerr := stream.Close(); cerr != nil {
			fatalErr = errors.Join(fatalErr, fmt.Errorf("close the stream of a Transaction that ended: %w", cerr))
		}
	}()
	t := txStream{stream: stream}
	begin := &osmiav1.BeginTx{
		Tenant:     check.RequestTenant(tenant),
		FenceToken: fenceToken,
		ReadOnly:   readOnly,
	}
	res, end, err := t.call(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Begin{Begin: begin}})
	switch {
	case err != nil:
		return nil, err, nil
	case end || res.GetBegun() == nil:
		return nil, nil, outOfOrder("BeginTx", "begun", res)
	}
	for i, st := range steps {
		if ref, ok := refs[i].Get(); ok {
			tok := results[ref.src].NextPageToken
			if ref.prev {
				tok = results[ref.src].PrevPageToken
			}
			if tok != "" {
				st.PageToken = tok
			}
		}
		step, err := protoStep(st)
		if err != nil {
			return nil, nil, err
		}
		if err := t.send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Execute{Execute: step}}); err != nil {
			return nil, err, nil
		}
		res, end, err := t.answer()
		switch {
		case err != nil:
			return nil, err, nil
		case end || res.GetStep() == nil:
			return nil, nil, outOfOrder("a SqlStep", "its result", res)
		}
		sr, err := stepResultOf(res.GetStep())
		if err != nil {
			return nil, nil, err
		}
		results = append(results, sr)
	}
	if rollback {
		res, end, err := t.call(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Rollback{Rollback: &osmiav1.RollbackTx{}}})
		switch {
		case err != nil:
			return nil, err, nil
		case !end:
			return nil, nil, outOfOrder("RollbackTx", "the end of the stream", res)
		}
		clean = true
		return results, nil, nil
	}
	if err := t.send(&osmiav1.TransactionRequest{Action: &osmiav1.TransactionRequest_Commit{Commit: &osmiav1.CommitTx{}}}); err != nil {
		return nil, err, nil
	}
	res, end, err = t.answer()
	switch {
	case err != nil:
		return nil, err, nil
	case end || res.GetCommitted() == nil:
		return nil, nil, outOfOrder("CommitTx", "committed", res)
	}
	res, end, err = t.answer()
	if err == nil && !end {
		return nil, nil, outOfOrder("CommitTx", "the end of the stream after committed", res)
	}
	clean = err == nil
	return results, nil, nil
}
