package harness

import (
	"context"
	"errors"
	"fmt"
	"runtime"

	"connectrpc.com/connect/v2"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func execModeRequest(m workload.ExecuteTxMode) (readOnly, dryRun bool, probe opt.Val[history.ExecuteTxProbe]) {
	type out struct {
		ro, dr bool
		pr     opt.Val[history.ExecuteTxProbe]
	}
	g := m.Match(workload.ExecuteTxModeCases[out]{
		ReadWrite:     func() out { return out{} },
		ReadOnly:      func() out { return out{ro: true} },
		DryRun:        func() out { return out{dr: true} },
		FoldPair:      func() out { return out{ro: true, pr: opt.Some(history.FoldPairExecuteTxProbe())} },
		RedriveProbe:  func() out { return out{pr: opt.Some(history.RedriveExecuteTxProbe())} },
		BoundaryProbe: func() out { return out{pr: opt.Some(history.BoundaryExecuteTxProbe())} },
		RefusalProbe:  func() out { return out{pr: opt.Some(history.RefusalExecuteTxProbe())} },
		StepRefusal:   func() out { return out{pr: opt.Some(history.StepRefusalExecuteTxProbe())} },
		KeyReuse:      func() out { return out{pr: opt.Some(history.KeyReuseExecuteTxProbe())} },
	})
	return g.ro, g.dr, g.pr
}

func requestOfTxOp(entry string, life int, p workload.TxOp, minCatalogVersion string) (history.Request, error) {
	req := history.Request{
		EntryPoint:        entry,
		Life:              life,
		Tenant:            optString(p.Tenant),
		FenceToken:        optString(p.FenceToken),
		MinCatalogVersion: optString(minCatalogVersion),
		Planned:           p.Planned,
		FailsWith:         optString(p.FailsWith),
	}
	type built struct {
		body     history.RequestBody
		straddle bool
		err      error
	}
	txReq := func(b workload.TransactionBody) built {
		if !b.Mode.IsValid() {
			return built{err: errors.New("transaction has an uninitialized mode")}
		}
		var key, fp string
		var ttl int64
		if id, ok := b.Idempotency.Get(); ok {
			key, ttl, fp = id.Key, id.TTLSeconds, id.Fingerprint
		}
		var fenceRace, forced, straddle string
		if cont, ok := b.Continuation.Get(); ok {
			if cont.Decide == nil {
				return built{err: errors.New("transaction continuation requires a non-nil Decide callback")}
			}
			if btw, hasBetween := cont.Between.Get(); hasBetween {
				btw.Match(workload.TxBetweenCases[struct{}]{
					FenceRace: func(v workload.BetweenFenceRace) struct{} { fenceRace = v.Kind; return struct{}{} },
					Forced:    func(v workload.BetweenForced) struct{} { forced = v.Kind; return struct{}{} },
					Straddle:  func(v workload.BetweenStraddle) struct{} { straddle = v.Kind; return struct{}{} },
					Plain:     func(workload.BetweenPlain) struct{} { return struct{}{} },
				})
			}
		}
		type modeInfo struct {
			readOnly bool
			probe    opt.Val[history.TransactionProbe]
		}
		mi := b.Mode.Match(workload.TransactionModeCases[modeInfo]{
			ReadWrite: func(workload.TxReadWriteMode) modeInfo {
				return modeInfo{readOnly: false, probe: opt.None[history.TransactionProbe]()}
			},
			ReadOnly: func(workload.TxReadOnlyMode) modeInfo {
				return modeInfo{readOnly: true, probe: opt.None[history.TransactionProbe]()}
			},
			StepRefusal: func(workload.TxStepRefusalMode) modeInfo {
				return modeInfo{readOnly: false, probe: opt.Some(history.StepRefusalTransactionProbe())}
			},
			KeyReuseProbe: func(workload.TxKeyReuseProbeMode) modeInfo {
				return modeInfo{readOnly: false, probe: opt.Some(history.KeyReuseTransactionProbe())}
			},
		})
		return built{
			straddle: straddle != "",
			body: history.TransactionRequest{
				Key:         optString(key),
				TTLSeconds:  optInt64(ttl),
				Fingerprint: optString(fp),
				Probe:       mi.probe,
				ReadOnly:    mi.readOnly,
				FenceRace:   optString(fenceRace),
				Forced:      optString(forced),
				Straddle:    optString(straddle),
			},
		}
	}
	g := p.Match(workload.TxOpBodyCases[built]{
		ExecuteTx: func(b workload.ExecuteTxBody) built {
			var key string
			var ttl int64
			if id, ok := b.Idempotency.Get(); ok {
				key, ttl = id.Key, id.TTLSeconds
			}
			ro, dr, pr := execModeRequest(b.Mode)
			return built{body: history.ExecuteTxRequest{
				Key:         optString(key),
				TTLSeconds:  optInt64(ttl),
				Probe:       pr,
				ReadOnly:    ro,
				DryRun:      dr,
				Steps:       b.Steps,
				Emits:       b.Emits,
				Settlements: b.Settlements,
			}}
		},
		ExecuteTxPageWalk: func(workload.ExecuteTxPageWalkBody) built {
			return built{err: errors.New("ExecuteTxPageWalkBody must be dispatched via trySendPageWalk")}
		},
		Query: func(b workload.QueryBody) built {
			return built{body: history.QueryRequest{Step: b.Step, PageChain: b.PageChain, Probe: b.Probe}}
		},
		QueryPageWalk: func(workload.QueryPageWalkBody) built {
			return built{err: errors.New("QueryPageWalkBody must be dispatched via trySendPageWalk")}
		},
		Transaction: txReq,
		TransactionPageWalk: func(b workload.TransactionPageWalkBody) built {
			ro := b.Finish.Match(workload.PageWalkFinishCases[bool]{
				ReadOnly:  func() bool { return true },
				ReadWrite: func([]history.Step) bool { return false },
			})
			return built{body: history.TransactionRequest{ReadOnly: ro}}
		},
	})
	if g.err != nil {
		return history.Request{}, g.err
	}
	req.Body = g.body
	req.Planned = p.Planned && !g.straddle
	return req, nil
}

// trySendPageWalk executes a QueryPageWalkBody or ExecuteTxPageWalkBody,
// recording each request in rec. It returns handled=false for other variants.
func (c *serverClient) trySendPageWalk(ctx context.Context, life, w int, p workload.TxOp, minCatalogVersion string, rec *recorder) (handled bool, ver string, err error) {
	type walkRes struct {
		handled bool
		ver     string
		err     error
	}
	g := p.Match(workload.TxOpBodyCases[walkRes]{
		ExecuteTx: func(workload.ExecuteTxBody) walkRes { return walkRes{} },
		ExecuteTxPageWalk: func(b workload.ExecuteTxPageWalkBody) walkRes {
			if p.AfterLastStamp {
				return walkRes{handled: true, err: errPageWalkAfterStamp(w)}
			}
			v, e := c.sendExecPageWalk(ctx, life, w, p, b, minCatalogVersion, rec)
			return walkRes{handled: true, ver: v, err: e}
		},
		Query: func(workload.QueryBody) walkRes { return walkRes{} },
		QueryPageWalk: func(b workload.QueryPageWalkBody) walkRes {
			if p.AfterLastStamp {
				return walkRes{handled: true, err: errPageWalkAfterStamp(w)}
			}
			v, e := c.sendQueryPageWalk(ctx, life, w, p, b, minCatalogVersion, rec)
			return walkRes{handled: true, ver: v, err: e}
		},
		Transaction:         func(workload.TransactionBody) walkRes { return walkRes{} },
		TransactionPageWalk: func(workload.TransactionPageWalkBody) walkRes { return walkRes{} },
	})
	return g.handled, g.ver, g.err
}

// errPageWalkAfterStamp is the error of a page walk that asks for the last
// stamp. It is returned before the walk sends or records a request.
func errPageWalkAfterStamp(w int) error {
	return fmt.Errorf("worker %d: AfterLastStamp is not supported on page walks", w)
}

// awaitOpPreconditions waits for p's pre-send delay and live .cpart count
// before the client records or sends p.
func (c *serverClient) awaitOpPreconditions(ctx context.Context, p workload.TxOp) error {
	if p.Wait > 0 {
		<-clock.NewTimer(clock.Real{}, p.Wait).C()
	}
	if p.AwaitParts > 0 {
		if err := awaitColumnarParts(ctx, c.addr, c.auth, p.AwaitParts); err != nil {
			return err
		}
	}
	return nil
}

func (c *serverClient) sendQueryPageWalk(ctx context.Context, life, w int, p workload.TxOp, pw workload.QueryPageWalkBody, latestVer string, rec *recorder) (string, error) {
	if err := c.awaitOpPreconditions(ctx, p); err != nil {
		return latestVer, fmt.Errorf("worker %d: %w", w, err)
	}
	base := pw.Step
	maxPages := pw.MaxPages
	if maxPages <= 0 {
		maxPages = 8
	}
	step := base
	step.PageDir = history.PageForward
	var lastPrev, sampleTok string
	betweenOp, hasBetween := pw.Between.Get()
	betweenRan := false
	runBetween := func() error {
		if !hasBetween || betweenRan {
			return nil
		}
		betweenRan = true
		bm := ""
		if betweenOp.MinLatestCatalog {
			bm = latestVer
		}
		_, bver, _, err := c.sendOp(ctx, life, w, betweenOp, bm, rec)
		if err != nil {
			return err
		}
		if bver != "" {
			latestVer = bver
		}
		return nil
	}
	for page := range maxPages {
		if page > 0 && pw.Yield {
			runtime.Gosched()
		}
		cur := workload.TxOp{
			Tenant:  p.Tenant,
			Planned: p.Planned,
			Body:    workload.QueryBody{Step: step, PageChain: pw.ChainID, Limit: 0, Probe: opt.None[history.QueryProbe]()},
		}
		o, ver, res, err := c.sendOp(ctx, life, w, cur, latestVer, rec)
		if err != nil {
			return latestVer, err
		}
		if ver != "" {
			latestVer = ver
		}
		if o != history.OK || res == nil || len(res.Results) != 1 {
			return latestVer, runBetween()
		}
		sr := res.Results[0]
		if sr.NextPageToken != "" && sampleTok == "" {
			sampleTok = sr.NextPageToken
		}
		lastPrev = sr.PrevPageToken
		if page == 0 && sr.NextPageToken != "" && hasBetween {
			if err := runBetween(); err != nil {
				return latestVer, err
			}
		}
		if sr.NextPageToken == "" {
			break
		}
		step.PageToken = sr.NextPageToken
		step.PageDir = history.PageForward
	}
	if err := runBetween(); err != nil {
		return latestVer, err
	}
	if pw.Backward && lastPrev != "" {
		step := base
		step.PageToken = lastPrev
		step.PageDir = history.PageBackward
		for range maxPages {
			if pw.Yield {
				runtime.Gosched()
			}
			cur := workload.TxOp{
				Tenant:  p.Tenant,
				Planned: p.Planned,
				Body:    workload.QueryBody{Step: step, PageChain: pw.ChainID, Limit: 0, Probe: opt.None[history.QueryProbe]()},
			}
			o, ver, res, err := c.sendOp(ctx, life, w, cur, latestVer, rec)
			if err != nil {
				return latestVer, err
			}
			if ver != "" {
				latestVer = ver
			}
			if o != history.OK || res == nil || len(res.Results) != 1 {
				return latestVer, nil
			}
			sr := res.Results[0]
			if sr.PrevPageToken == "" {
				break
			}
			step.PageToken = sr.PrevPageToken
		}
	}
	if fu, ok := pw.FollowUp.Get(); ok {
		probeStep := fu.Match(workload.QueryPageFollowUpCases[opt.Val[history.Step]]{
			MarkerToken: func() opt.Val[history.Step] {
				st := base
				st.PageToken, st.PageDir = workload.PageTokenMarker, history.PageForward
				return opt.Some(st)
			},
			Label: func(lp workload.LabelProbe) opt.Val[history.Step] {
				return opt.Some(history.Step{SQL: base.SQL, Params: lp.Params, PageSize: base.PageSize, PageDir: history.PageForward})
			},
			InvalidSQL: func(ip workload.InvalidSQLProbe) opt.Val[history.Step] {
				if sampleTok == "" {
					return opt.None[history.Step]()
				}
				return opt.Some(history.Step{SQL: ip.SQL, Params: base.Params, PageSize: base.PageSize, PageToken: sampleTok, PageDir: history.PageForward})
			},
		})
		if ps, hasProbe := probeStep.Get(); hasProbe {
			if _, _, _, err := c.sendOp(ctx, life, w, workload.QueryProbeOp(p.Tenant, ps, history.PageQueryProbe()), "", rec); err != nil {
				return latestVer, err
			}
		}
	}
	return latestVer, nil
}

func (c *serverClient) sendExecPageWalk(ctx context.Context, life, w int, p workload.TxOp, pw workload.ExecuteTxPageWalkBody, latestVer string, rec *recorder) (string, error) {
	if err := c.awaitOpPreconditions(ctx, p); err != nil {
		return latestVer, fmt.Errorf("worker %d: %w", w, err)
	}
	base := pw.Step
	seed1 := base
	seed1.PageDir = history.PageForward
	o, _, res1, err := c.sendOp(ctx, life, w, workload.QueryStepOp(p.Tenant, seed1), "", rec)
	if err != nil {
		return latestVer, err
	}
	steps := []history.Step{seed1}
	if o == history.OK && res1 != nil && len(res1.Results) == 1 && res1.Results[0].NextPageToken != "" {
		step2 := base
		step2.PageToken, step2.PageDir = res1.Results[0].NextPageToken, history.PageForward
		steps = append(steps, step2)
		if pw.Backward {
			o2, _, res2, err := c.sendOp(ctx, life, w, workload.QueryStepOp(p.Tenant, step2), "", rec)
			if err != nil {
				return latestVer, err
			}
			if o2 == history.OK && res2 != nil && len(res2.Results) == 1 && res2.Results[0].PrevPageToken != "" {
				step3 := base
				step3.PageToken, step3.PageDir = res2.Results[0].PrevPageToken, history.PageBackward
				steps = append(steps, step3)
			}
		}
	}
	mode := pw.Finish.Match(workload.PageWalkFinishCases[workload.ExecuteTxMode]{
		ReadOnly: func() workload.ExecuteTxMode { return workload.BatchReadOnly() },
		ReadWrite: func(ts []history.Step) workload.ExecuteTxMode {
			steps = append(steps, ts...)
			return workload.BatchReadWrite()
		},
	})
	op := workload.TxOp{
		Tenant: p.Tenant,
		Body: workload.ExecuteTxBody{
			Mode:        mode,
			Steps:       steps,
			Emits:       nil,
			Settlements: nil,
			Idempotency: opt.None[workload.BatchIdempotency](),
			Limit:       0,
			Cut:         pw.Cut,
			Sched:       opt.None[workload.SchedFill](),
		},
	}
	_, ver, _, err := c.sendOp(ctx, life, w, op, "", rec)
	if ver != "" {
		latestVer = ver
	}
	return latestVer, err
}

// probeAdmitsRemoteFailure reports whether req's sealed probe descriptor
// allows a remote Connect error with info to be recorded as Fail.
func probeAdmitsRemoteFailure(req *history.Request, info errorInfo) bool {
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
				Refusal:     func() bool { return info.reason == reasons.InvalidRequest.Reason() },
				StepRefusal: func() bool { return isStepRefusalReason(info.reason) },
			})
		},
		Query: func(b history.QueryRequest) bool {
			p, ok := b.Probe.Get()
			if !ok {
				return false
			}
			return p.Match(history.QueryProbeCases[bool]{
				Page: func() bool { return false },
				BitmapMem: func() bool {
					return info.reason == reasons.SizeLimitExceeded.Reason() && info.limit == "statement_memory"
				},
				Boundary: func() bool { return false },
				Refusal:  func() bool { return info.reason == reasons.InvalidRequest.Reason() },
				Limit:    func(lim string) bool { return info.reason == reasons.SizeLimitExceeded.Reason() && info.limit == lim },
			})
		},
		Transaction: func(history.TransactionRequest) bool { return false },
		Control:     func(history.ControlRequest) bool { return false },
	})
}

// probeEndAfterOutcome enforces post-outcome expectations for boundary probes
// (accepting non-remote Connect errors carrying INVALID_REQUEST and rejecting
// OK) and page token probes (rejecting OK).
func probeEndAfterOutcome(req *history.Request, sendErr error, o history.Outcome, cut bool) (history.EndRequestEvent, bool, error) {
	boundaryEnd := func() (history.EndRequestEvent, bool, error) {
		if ce, ok := errors.AsType[*connect.Error](sendErr); ok {
			pinfo, ierr := errorInfoOf(ce)
			if ierr != nil {
				return history.EndRequestEvent{}, false, ierr
			}
			if pinfo.reason == reasons.InvalidRequest.Reason() {
				end := history.EndRequestEvent{Outcome: history.Fail, Code: optString(ce.Code().String()), Reason: optString(pinfo.reason), Cut: cut, Error: optString(sendErr.Error())}
				applyErrorInfo(&end, pinfo)
				return end, true, nil
			}
		}
		if o == history.OK {
			return history.EndRequestEvent{}, false, fmt.Errorf("a boundary probe succeeded instead of failing with INVALID_REQUEST")
		}
		return history.EndRequestEvent{}, false, nil
	}
	pageEnd := func() (history.EndRequestEvent, bool, error) {
		if o == history.OK {
			return history.EndRequestEvent{}, false, fmt.Errorf("a page token probe succeeded instead of failing with INVALID_VALUE")
		}
		return history.EndRequestEvent{}, false, nil
	}
	type checkFn func() (history.EndRequestEvent, bool, error)
	noop := func() (history.EndRequestEvent, bool, error) { return history.EndRequestEvent{}, false, nil }
	return req.Match(history.RequestBodyCases[checkFn]{
		ExecuteTx: func(b history.ExecuteTxRequest) checkFn {
			p, ok := b.Probe.Get()
			if !ok {
				return noop
			}
			return p.Match(history.ExecuteTxProbeCases[checkFn]{
				KeyReuse:    func() checkFn { return noop },
				Redrive:     func() checkFn { return noop },
				FoldPair:    func() checkFn { return noop },
				Boundary:    func() checkFn { return boundaryEnd },
				Refusal:     func() checkFn { return noop },
				StepRefusal: func() checkFn { return noop },
			})
		},
		Query: func(b history.QueryRequest) checkFn {
			p, ok := b.Probe.Get()
			if !ok {
				return noop
			}
			return p.Match(history.QueryProbeCases[checkFn]{
				Page:      func() checkFn { return pageEnd },
				BitmapMem: func() checkFn { return noop },
				Boundary:  func() checkFn { return boundaryEnd },
				Refusal:   func() checkFn { return noop },
				Limit:     func(string) checkFn { return noop },
			})
		},
		Transaction: func(history.TransactionRequest) checkFn { return noop },
		Control:     func(history.ControlRequest) checkFn { return noop },
	})()
}
