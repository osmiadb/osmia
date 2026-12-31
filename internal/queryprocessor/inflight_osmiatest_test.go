//go:build osmiatest

package queryprocessor

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"uuid"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/inflight"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/interactive"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

type lockedBuf struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuf) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (b *lockedBuf) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf.Reset()
}

func auditLinesIn(s string) []string {
	var out []string
	for line := range strings.SplitSeq(s, "\n") {
		if strings.Contains(line, `"event":"audit"`) {
			out = append(out, line)
		}
	}
	return out
}

func waitUntil(cond func() bool) {
	for !cond() {
		runtime.Gosched()
	}
}

func singleActiveID(t *testing.T, reg *InFlightRegistry, kind inflight.Kind) ids.QueryID {
	t.Helper()
	var found []ids.QueryID
	for _, sn := range reg.List() {
		if sn.Kind == kind {
			found = append(found, sn.ID)
		}
	}
	if len(found) != 1 {
		t.Fatalf("active %s count = %d, want 1", kind, len(found))
	}
	return found[0]
}

func waitActiveHandle(reg *InFlightRegistry, kind inflight.Kind) inflight.Snapshot {
	for {
		for _, sn := range reg.List() {
			if sn.Kind == kind {
				return sn
			}
		}
		runtime.Gosched()
	}
}

func TestCommitApplyHoldKillOutcomes(t *testing.T) {
	for _, tc := range []struct {
		name        string
		outcome     commitrequest.Kind
		rawErr      error
		wantTxErr   reasons.Error
		wantChanged bool
		wantAudits  int
		wantRow     bool
	}{
		{
			name:        "committed wins over kill",
			outcome:     commitrequest.Committed,
			wantChanged: false,
			wantAudits:  0,
			wantRow:     true,
		},
		{
			name:        "aborted lets kill win without retry",
			outcome:     commitrequest.Aborted,
			wantTxErr:   reasons.QueryKilled,
			wantChanged: true,
			wantAudits:  1,
			wantRow:     false,
		},
		{
			name:        "unknown maps ans.Err and beats kill",
			outcome:     commitrequest.Unknown,
			rawErr:      errors.New("lost answer"),
			wantTxErr:   reasons.CommitResultUnknown,
			wantChanged: false,
			wantAudits:  0,
			wantRow:     false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var full atomic.Bool
			p, hookAdj := startWithDiskFull(t, &full, true)
			var auditBuf lockedBuf
			p.logger = logging.New(&auditBuf, slog.LevelError)
			batch(t, p, step("CREATE TABLE kt (id INT64, PRIMARY KEY (id))"))
			auditBuf.Reset()

			var sendCalls atomic.Int32
			var sendCtxErr atomic.Bool
			var captured atomic.Pointer[inflight.Handle]
			realAdj := p.adj
			override := &overrideCommitAdj{
				Adjudicator: hookAdj,
				commit: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
					if h, ok := inflight.LookupHandle(ctx); ok {
						captured.Store(h)
					}
					n := sendCalls.Add(1)
					if n == 1 && tc.outcome == commitrequest.Aborted {
						return commitrequest.Answer{Kind: commitrequest.Aborted, Reason: commitrequest.Conflict}, nil
					}
					if n == 1 && tc.outcome == commitrequest.Unknown {
						return commitrequest.Answer{Kind: commitrequest.Unknown, Err: tc.rawErr}, nil
					}
					ans, err := realAdj.Commit(ctx, req)
					if ctx.Err() != nil {
						sendCtxErr.Store(true)
					}
					return ans, err
				},
			}
			p.adj = override

			testport.SetFault(testport.Disk, testport.CommitApplyHold, true)
			t.Cleanup(func() { testport.SetFault(testport.Disk, testport.CommitApplyHold, false) })

			scenesBefore := testport.SceneCount(testport.QueryKilled)
			var txErr error
			txDone := make(chan struct{})
			var killRes ControlResult
			var killErr error
			var qid ids.QueryID

			workers := testworkers.Start(2, func(i int) error {
				if i == 0 {
					defer close(txDone)
					_, txErr = p.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO kt (id) VALUES (1)")}, nil, nil)
					return nil
				}
				waitUntil(func() bool {
					return testport.Stalled(testport.Disk, testport.CommitApplyHold) == 1
				})
				qid = singleActiveID(t, p.inFlight, inflight.KindBatchTx)
				// Start KILL QUERY while the commit is held inside CommitApplyHold.
				killCall := testworkers.Start(1, func(int) error {
					killRes, killErr = p.Control(t.Context(), "KILL QUERY $id", ParamMap{
						"id": {State: ParamValue, Value: types.UUIDValue(uuid.UUID(qid.Bytes()))},
					}, internalcap.MintLoopbackControl())
					return nil
				})
				// Wait until KILL QUERY has transitioned the handle to stateCommitKilling.
				waitUntil(func() bool {
					h := captured.Load()
					return h != nil && h.KillErr() != nil
				})
				testport.SetFault(testport.Disk, testport.CommitApplyHold, false)
				return killCall.Wait()
			})
			if err := workers.Wait(); err != nil {
				t.Fatal(err)
			}
			<-txDone

			if sendCtxErr.Load() {
				t.Fatal("send context was canceled by KILL QUERY")
			}
			if killErr != nil {
				t.Fatalf("KILL QUERY error = %v", killErr)
			}
			if killRes != (ControlResult{Count: 0, Changed: tc.wantChanged}) {
				t.Fatalf("KILL QUERY result = %+v, want {Count:0 Changed:%t}", killRes, tc.wantChanged)
			}
			if tc.wantTxErr == (reasons.Error{}) {
				if txErr != nil {
					t.Fatalf("ExecuteTx = %v, want nil", txErr)
				}
			} else {
				wantReason(t, "ExecuteTx", txErr, tc.wantTxErr)
			}
			if tc.outcome == commitrequest.Aborted && sendCalls.Load() != 1 {
				t.Fatalf("aborted+killed batch retried: sendCalls = %d, want 1", sendCalls.Load())
			}
			audits := auditLinesIn(auditBuf.String())
			if len(audits) != tc.wantAudits {
				t.Fatalf("audit lines = %d (%v), want %d", len(audits), audits, tc.wantAudits)
			}
			if tc.wantAudits == 1 && !strings.Contains(audits[0], `"query_id":"`+qid.String()+`"`) {
				t.Fatalf("audit line %s missing query_id %s", audits[0], qid)
			}
			if got := testport.SceneCount(testport.QueryKilled) - scenesBefore; got != uint64(tc.wantAudits) {
				t.Fatalf("QueryKilled scene delta = %d, want %d", got, tc.wantAudits)
			}
			rows := query(t, p, "SELECT id FROM kt").Rows
			if (len(rows) == 1) != tc.wantRow {
				t.Fatalf("kt rows = %v, wantRow = %t", rows, tc.wantRow)
			}
		})
	}
}

type hookRouter struct {
	ShardRouter
	onCatchUp func(context.Context)
}

func (r *hookRouter) CatchUpCatalog(ctx context.Context, minVer logentry.LSN, shardIDs ...ids.ShardID) error {
	if r.onCatchUp != nil {
		r.onCatchUp(ctx)
	}
	return r.ShardRouter.CatchUpCatalog(ctx, minVer, shardIDs...)
}

type overrideCommitAdj struct {
	Adjudicator
	commit func(context.Context, commitrequest.Request) (commitrequest.Answer, error)
}

func (a *overrideCommitAdj) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	return a.commit(ctx, req)
}

func TestBatchConflictRetryWithoutKillDoesNotEmitQueryKilled(t *testing.T) {
	var full atomic.Bool
	p, hookAdj := startWithDiskFull(t, &full, true)
	var auditBuf lockedBuf
	p.logger = logging.New(&auditBuf, slog.LevelError)
	batch(t, p, step("CREATE TABLE rt (id INT64, PRIMARY KEY (id))"))
	auditBuf.Reset()

	var attempts atomic.Int32
	realAdj := p.adj
	p.adj = &overrideCommitAdj{
		Adjudicator: hookAdj,
		commit: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			if attempts.Add(1) == 1 {
				return commitrequest.Answer{Kind: commitrequest.Aborted, Reason: commitrequest.Conflict}, nil
			}
			return realAdj.Commit(ctx, req)
		},
	}

	if _, err := p.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO rt (id) VALUES (7)")}, nil, nil); err != nil {
		t.Fatalf("ExecuteTx with attempt-1 conflict = %v, want nil", err)
	}
	if attempts.Load() != 2 {
		t.Fatalf("attempts = %d, want 2", attempts.Load())
	}
	if got := auditLinesIn(auditBuf.String()); len(got) != 0 {
		t.Fatalf("unexpected audits: %v", got)
	}
	if rows := query(t, p, "SELECT id FROM rt").Rows; len(rows) != 1 || rows[0][0].AsInt64() != 7 {
		t.Fatalf("rt rows = %v, want [[7]]", rows)
	}
}

func TestCommitCatalogSendRunsOnWithoutCancelContext(t *testing.T) {
	var full atomic.Bool
	p, hookAdj := startWithDiskFull(t, &full, true)
	batch(t, p, step("CREATE TABLE wc (id INT64, PRIMARY KEY (id))"))

	tx := beginForTenant(t, p, tenant.Key{})
	if err := tx.Put([]byte("wc-key"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	killCtx, h, err := p.inFlight.Register(t.Context(), inflight.Entry{
		Kind:      inflight.KindBatchTx,
		Principal: internalcap.LoopbackPrincipal(),
		StartedAt: p.now(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()

	enteredSend := make(chan struct{})
	releaseSend := make(chan struct{})
	var sendCanceled atomic.Bool
	send := func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
		close(enteredSend)
		<-releaseSend
		sendCanceled.Store(ctx.Err() != nil)
		return hookAdj.Commit(ctx, req)
	}

	var commitErr error
	var killWon bool
	var killErr error
	workers := testworkers.Start(2, func(i int) error {
		if i == 0 {
			_, commitErr = p.commitCatalog(killCtx, tx, send, commitrequest.DiskFullRejectClient, nil, commitEffects{})
			return nil
		}
		<-enteredSend
		killCall := testworkers.Start(1, func(int) error {
			killWon, killErr = p.inFlight.Kill(t.Context(), h.ID(), nil)
			return nil
		})
		waitUntil(func() bool { return h.KillErr() != nil })
		close(releaseSend)
		return killCall.Wait()
	})
	if err := workers.Wait(); err != nil {
		t.Fatal(err)
	}
	if sendCanceled.Load() {
		t.Fatal("send context was canceled during Commit")
	}
	if commitErr != nil {
		t.Fatalf("commitCatalog error = %v, want nil", commitErr)
	}
	if killErr != nil || killWon {
		t.Fatalf("Kill = (%t, %v), want (false, nil)", killWon, killErr)
	}
}

type blockingRows struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
	rows    int
}

func (b *blockingRows) Columns([]exec.Column) error { return nil }
func (b *blockingRows) Row([]types.Value) error {
	b.rows++
	b.once.Do(func() { close(b.entered) })
	<-b.release
	return nil
}

func TestKillVsFinishOnReadOnlyQuery(t *testing.T) {
	t.Run("kill during scan returns QUERY_KILLED and Changed true", func(t *testing.T) {
		var full atomic.Bool
		p, _ := startWithDiskFull(t, &full, true)
		var auditBuf lockedBuf
		p.logger = logging.New(&auditBuf, slog.LevelError)
		batch(t, p, step("CREATE TABLE qt (id INT64, PRIMARY KEY (id))"))
		for i := range 2000 {
			if i%500 == 0 {
				var steps []Step
				for j := range 500 {
					steps = append(steps, step("INSERT INTO qt (id) VALUES ($p1)"))
					steps[len(steps)-1].Params = paramsOf(types.Int64Value(int64(i + j)))
				}
				batch(t, p, steps...)
			}
		}
		auditBuf.Reset()

		capturedCtx := make(chan context.Context, 1)
		p.router = &hookRouter{
			ShardRouter: p.router,
			onCatchUp: func(ctx context.Context) {
				capturedCtx <- ctx
			},
		}
		out := &blockingRows{entered: make(chan struct{}), release: make(chan struct{})}
		var qErr error
		var killRes ControlResult
		var killErr error
		var qid ids.QueryID
		workers := testworkers.Start(2, func(i int) error {
			if i == 0 {
				qErr = p.Query(WithMinCatalogVersion(t.Context(), 0), tenant.Key{}, "SELECT id FROM qt", nil, out)
				return nil
			}
			<-out.entered
			killCtx := <-capturedCtx
			qid = singleActiveID(t, p.inFlight, inflight.KindQuery)
			killCall := testworkers.Start(1, func(int) error {
				killRes, killErr = p.Control(t.Context(), "KILL QUERY $id", ParamMap{
					"id": {State: ParamValue, Value: types.UUIDValue(uuid.UUID(qid.Bytes()))},
				}, internalcap.MintLoopbackControl())
				return nil
			})
			<-killCtx.Done()
			close(out.release)
			return killCall.Wait()
		})
		if err := workers.Wait(); err != nil {
			t.Fatal(err)
		}
		if killErr != nil {
			t.Fatalf("KILL QUERY = %v", killErr)
		}
		wantReason(t, "killed Query", qErr, reasons.QueryKilled)
		if killRes != (ControlResult{Count: 0, Changed: true}) {
			t.Fatalf("KILL QUERY result = %+v, want Changed=true", killRes)
		}
		audits := auditLinesIn(auditBuf.String())
		if len(audits) != 1 || !strings.Contains(audits[0], `"query_id":"`+qid.String()+`"`) {
			t.Fatalf("audit lines = %v, want 1 line with query_id %s", audits, qid)
		}
	})

	t.Run("kill against already finishing query returns Changed false", func(t *testing.T) {
		var full atomic.Bool
		p, _ := startWithDiskFull(t, &full, true)
		var auditBuf lockedBuf
		p.logger = logging.New(&auditBuf, slog.LevelError)
		batch(t, p, step("CREATE TABLE qt1 (id INT64, PRIMARY KEY (id))"))
		batch(t, p, step("INSERT INTO qt1 (id) VALUES (1)"))
		auditBuf.Reset()

		capturedCtx := make(chan context.Context, 1)
		p.router = &hookRouter{
			ShardRouter: p.router,
			onCatchUp: func(ctx context.Context) {
				capturedCtx <- ctx
			},
		}
		out := &blockingRows{entered: make(chan struct{}), release: make(chan struct{})}
		var qErr error
		var killRes ControlResult
		var killErr error
		workers := testworkers.Start(2, func(i int) error {
			if i == 0 {
				qErr = p.Query(WithMinCatalogVersion(t.Context(), 0), tenant.Key{}, "SELECT id FROM qt1", nil, out)
				return nil
			}
			<-out.entered
			killCtx := <-capturedCtx
			qid := singleActiveID(t, p.inFlight, inflight.KindQuery)
			killCall := testworkers.Start(1, func(int) error {
				killRes, killErr = p.Control(t.Context(), "KILL QUERY $id", ParamMap{
					"id": {State: ParamValue, Value: types.UUIDValue(uuid.UUID(qid.Bytes()))},
				}, internalcap.MintLoopbackControl())
				return nil
			})
			<-killCtx.Done()
			close(out.release)
			return killCall.Wait()
		})
		if err := workers.Wait(); err != nil {
			t.Fatal(err)
		}
		if killErr != nil {
			t.Fatalf("KILL QUERY = %v", killErr)
		}
		if qErr != nil {
			t.Fatalf("Query = %v, want nil", qErr)
		}
		if killRes != (ControlResult{Count: 0, Changed: false}) {
			t.Fatalf("KILL QUERY = %+v, want Changed=false", killRes)
		}
		if got := auditLinesIn(auditBuf.String()); len(got) != 0 {
			t.Fatalf("unexpected audits: %v", got)
		}
	})
}

func TestInteractiveIdleRetainsStatementAndPreservesKillCause(t *testing.T) {
	var full atomic.Bool
	p, _ := startWithDiskFull(t, &full, true)
	var auditBuf lockedBuf
	p.logger = logging.New(&auditBuf, slog.LevelError)
	batch(t, p, step("CREATE TABLE itx (id INT64, PRIMARY KEY (id))"))
	auditBuf.Reset()

	holdStep := make(chan struct{})
	releaseTx := make(chan struct{})
	var txErr, execAfterKillErr error
	var qid ids.QueryID
	var idleSnap inflight.Snapshot
	var killRes ControlResult
	var killErr error

	workers := testworkers.Start(2, func(i int) error {
		if i == 0 {
			txErr = p.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
				if _, err := it.Execute(Step{SQL: "INSERT INTO itx (id) VALUES (42)"}); err != nil {
					return Rollback, err
				}
				close(holdStep)
				<-releaseTx
				_, execAfterKillErr = it.Execute(Step{SQL: "INSERT INTO itx (id) VALUES (43)"})
				return Commit, nil
			})
			return nil
		}
		<-holdStep
		idleSnap = waitActiveHandle(p.inFlight, inflight.KindInteractiveTx)
		qid = idleSnap.ID
		killRes, killErr = p.Control(t.Context(), "KILL QUERY $id", ParamMap{
			"id": {State: ParamValue, Value: types.UUIDValue(uuid.UUID(qid.Bytes()))},
		}, internalcap.MintLoopbackControl())
		close(releaseTx)
		return nil
	})
	if err := workers.Wait(); err != nil {
		t.Fatal(err)
	}
	if idleSnap.State != inflight.ExecIdle {
		t.Fatalf("state while waiting = %v, want IDLE", idleSnap.State)
	}
	if s, ok := idleSnap.Statement.Get(); !ok || s.String() != "INSERT INTO itx (id) VALUES (?)" {
		t.Fatalf("IDLE statement = (%q, %t), want INSERT INTO itx (id) VALUES (?)", s.String(), ok)
	}
	if killErr != nil || killRes != (ControlResult{Count: 0, Changed: true}) {
		t.Fatalf("KILL QUERY = (%+v, %v), want Changed=true", killRes, killErr)
	}
	wantReason(t, "Execute after idle kill", execAfterKillErr, reasons.QueryKilled)
	wantReason(t, "Transaction commit after idle kill", txErr, reasons.QueryKilled)
	if audits := auditLinesIn(auditBuf.String()); len(audits) != 1 || !strings.Contains(audits[0], `"query_id":"`+qid.String()+`"`) {
		t.Fatalf("audit lines = %v, want 1 with query_id %s", audits, qid)
	}

	if p.inFlight.Len() != 0 {
		t.Fatalf("inFlight.Len() after killed interactive tx = %d, want 0", p.inFlight.Len())
	}

	// Verify interactive.Run routes cancellation through Handle.MapErr so an
	// unrelated parent cause such as UNAUTHENTICATED never rewrites
	// context.Canceled, while a state-machine kill returns QUERY_KILLED.
	unauthParent, unauthCancel := context.WithCancelCause(t.Context())
	defer unauthCancel(nil)
	unauthCtx, hUnauth, err := registerInFlight(p, unauthParent, inflight.KindInteractiveTx, internalcap.LoopbackPrincipal(), tenant.Key{}, opt.None[ids.Tag](), p.now(), opt.None[syntax.Shape]())
	if err != nil {
		t.Fatal(err)
	}
	depsUnauth := p.interactiveDeps(hUnauth, ids.ShardID("global"), tenant.Key{}, nil, &tenantTxAccum{})
	depsUnauth.RunStep = func(*txn.Tx, int, Step, bool, interactive.StepHooks) (exec.Result, error) {
		unauthCancel(dberr.New(reasons.Unauthenticated, "evicted"))
		return exec.Result{}, context.Canceled
	}
	unauthErr := interactive.Run(unauthCtx, depsUnauth, interactive.Begin{
		Tenant:       tenant.Key{},
		Key:          nil,
		ReadOnly:     false,
		Fence:        fencetoken.Digest{},
		MinWatermark: "",
		Tag:          opt.None[ids.Tag](),
		TraceID:      "",
		TargetShard:  "",
		Cap:          internalcap.MintLoopbackDataTx(),
	}, func(it *Interactive) (End, error) {
		_, err := it.Execute(Step{SQL: "SELECT 1"})
		return Rollback, err
	})
	hUnauth.Close()
	if !errors.Is(unauthErr, context.Canceled) || inflight.IsKilled(unauthErr) {
		t.Fatalf("interactive.Run with UNAUTHENTICATED parent cause = %v, want context.Canceled", unauthErr)
	}
	if p.inFlight.Len() != 0 {
		t.Fatalf("inFlight.Len() after unauth interactive.Run = %d, want 0", p.inFlight.Len())
	}
}

type holdWaitStorage struct {
	Storage
	holdLSN    atomic.Uint64
	ch         chan struct{}
	waitCalled chan struct{}
	once       sync.Once
}

func (s *holdWaitStorage) Wait(lsn logentry.LSN) <-chan struct{} {
	if target := s.holdLSN.Load(); target != 0 && uint64(lsn) == target {
		s.once.Do(func() { close(s.waitCalled) })
		return s.ch
	}
	return s.Storage.Wait(lsn)
}

type hookLeader struct {
	exec.Leader
	onNewV7 func()
}

func (l hookLeader) NewV7() uuid.UUID {
	if l.onNewV7 != nil {
		l.onNewV7()
	}
	return l.Leader.NewV7()
}

func TestCommitKillWithParentCancelDoesNotReportQueryKilled(t *testing.T) {
	for _, tc := range []struct {
		name        string
		interactive bool
		committed   bool
	}{
		{"batch unknown canceled", false, false},
		{"batch committed applied canceled", false, true},
		{"interactive unknown canceled", true, false},
		{"interactive committed applied canceled", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var full atomic.Bool
			p, hookAdj := startWithDiskFull(t, &full, true)
			batch(t, p, step("CREATE TABLE ckp (id INT64, PRIMARY KEY (id))"))

			origStorage := p.storage
			hs := &holdWaitStorage{
				Storage:    origStorage,
				ch:         make(chan struct{}),
				waitCalled: make(chan struct{}),
			}
			if tc.committed {
				p.storage = hs
			}
			defer func() {
				p.storage = origStorage
				close(hs.ch)
			}()

			var captured atomic.Pointer[inflight.Handle]
			realAdj := p.adj
			p.adj = &overrideCommitAdj{
				Adjudicator: hookAdj,
				commit: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
					if h, ok := inflight.LookupHandle(ctx); ok {
						captured.Store(h)
					}
					if !tc.committed {
						return commitrequest.Answer{Kind: commitrequest.Unknown, Err: context.Canceled}, nil
					}
					ans, err := realAdj.Commit(ctx, req)
					if err == nil && ans.Kind == commitrequest.Committed {
						hs.holdLSN.Store(uint64(ans.Ticket.LSN()))
					}
					return ans, err
				},
			}

			testport.SetFault(testport.Disk, testport.CommitApplyHold, true)
			t.Cleanup(func() { testport.SetFault(testport.Disk, testport.CommitApplyHold, false) })

			parentCtx, parentCancel := context.WithCancelCause(t.Context())
			defer parentCancel(nil)
			var txErr error
			var killRes ControlResult
			var killErr error
			wantKind := inflight.KindBatchTx
			if tc.interactive {
				wantKind = inflight.KindInteractiveTx
			}
			workers := testworkers.Start(1, func(int) error {
				if tc.interactive {
					txErr = p.Transaction(parentCtx, Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
						if _, err := it.Execute(step("INSERT INTO ckp (id) VALUES (1)")); err != nil {
							return Rollback, err
						}
						return Commit, nil
					})
				} else {
					_, txErr = p.ExecuteTx(parentCtx, tenant.Key{}, []Step{step("INSERT INTO ckp (id) VALUES (1)")}, nil, nil)
				}
				return nil
			})
			waitUntil(func() bool {
				return testport.Stalled(testport.Disk, testport.CommitApplyHold) == 1
			})
			qid := singleActiveID(t, p.inFlight, wantKind)
			killCall := testworkers.Start(1, func(int) error {
				killRes, killErr = p.Control(t.Context(), "KILL QUERY $id", ParamMap{
					"id": {State: ParamValue, Value: types.UUIDValue(uuid.UUID(qid.Bytes()))},
				}, internalcap.MintLoopbackControl())
				return nil
			})
			waitUntil(func() bool {
				h := captured.Load()
				return h != nil && h.KillErr() != nil
			})
			if !tc.committed {
				parentCancel(errors.New("client disconnected"))
				testport.SetFault(testport.Disk, testport.CommitApplyHold, false)
			} else {
				testport.SetFault(testport.Disk, testport.CommitApplyHold, false)
				if err := killCall.Wait(); err != nil {
					_ = workers.Wait()
					t.Fatal(err)
				}
				<-hs.waitCalled
				parentCancel(errors.New("client disconnected during applied"))
			}
			if !tc.committed {
				if err := killCall.Wait(); err != nil {
					_ = workers.Wait()
					t.Fatal(err)
				}
			}
			if err := workers.Wait(); err != nil {
				t.Fatal(err)
			}
			p.storage = origStorage
			if killErr != nil || killRes != (ControlResult{Count: 0, Changed: false}) {
				t.Fatalf("KILL QUERY = (%+v, %v), want Changed=false", killRes, killErr)
			}
			if inflight.IsKilled(txErr) {
				t.Fatalf("txErr = %v, must not be QUERY_KILLED", txErr)
			}
			if !errors.Is(txErr, context.Canceled) {
				t.Fatalf("txErr = %v, want context.Canceled", txErr)
			}
			if p.inFlight.Len() != 0 {
				t.Fatalf("inFlight.Len() = %d, want 0", p.inFlight.Len())
			}
			if tc.committed {
				if rows := query(t, p, "SELECT id FROM ckp").Rows; len(rows) != 1 || rows[0][0].AsInt64() != 1 {
					t.Fatalf("ckp rows = %v, want [[1]]", rows)
				}
			}
		})
	}
}

func TestControlKillQueryRespectsCallerContext(t *testing.T) {
	var full atomic.Bool
	p, hookAdj := startWithDiskFull(t, &full, true)
	batch(t, p, step("CREATE TABLE kctx (id INT64, PRIMARY KEY (id))"))

	var captured atomic.Pointer[inflight.Handle]
	realAdj := p.adj
	p.adj = &overrideCommitAdj{
		Adjudicator: hookAdj,
		commit: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			if h, ok := inflight.LookupHandle(ctx); ok {
				captured.Store(h)
			}
			return realAdj.Commit(ctx, req)
		},
	}
	testport.SetFault(testport.Disk, testport.CommitApplyHold, true)
	t.Cleanup(func() { testport.SetFault(testport.Disk, testport.CommitApplyHold, false) })

	var txErr, killErr error
	var killRes ControlResult
	workers := testworkers.Start(1, func(int) error {
		_, txErr = p.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO kctx (id) VALUES (9)")}, nil, nil)
		return nil
	})
	waitUntil(func() bool {
		return testport.Stalled(testport.Disk, testport.CommitApplyHold) == 1
	})
	qid := singleActiveID(t, p.inFlight, inflight.KindBatchTx)
	callerCtx, cancelCaller := context.WithCancel(t.Context())
	killCall := testworkers.Start(1, func(int) error {
		killRes, killErr = p.Control(callerCtx, "KILL QUERY $id", ParamMap{
			"id": {State: ParamValue, Value: types.UUIDValue(uuid.UUID(qid.Bytes()))},
		}, internalcap.MintLoopbackControl())
		return nil
	})
	waitUntil(func() bool {
		h := captured.Load()
		return h != nil && h.KillErr() != nil
	})
	cancelCaller()
	kWaitErr := killCall.Wait()
	testport.SetFault(testport.Disk, testport.CommitApplyHold, false)
	if err := workers.Wait(); err != nil {
		t.Fatal(err)
	}
	if kWaitErr != nil {
		t.Fatal(kWaitErr)
	}
	if !errors.Is(killErr, context.Canceled) || killRes.Changed {
		t.Fatalf("canceled KILL QUERY = (%+v, %v), want (Changed=false, context.Canceled)", killRes, killErr)
	}
	if txErr != nil {
		t.Fatalf("ExecuteTx = %v, want nil", txErr)
	}
	if rows := query(t, p, "SELECT id FROM kctx").Rows; len(rows) != 1 || rows[0][0].AsInt64() != 9 {
		t.Fatalf("kctx rows = %v, want [[9]]", rows)
	}
	if p.inFlight.Len() != 0 {
		t.Fatalf("inFlight.Len() = %d, want 0", p.inFlight.Len())
	}
}

func TestSystemQueriesTenantTypeSurvivesDropType(t *testing.T) {
	var full atomic.Bool
	p, _ := startWithDiskFull(t, &full, true)
	batch(t, p, step("CREATE TENANT TYPE tk_tmp AS STRING"))

	tn, err := p.ResolveTenant(t.Context(), "tk_tmp", "t1", dberr.Const("test tenant"))
	if err != nil {
		t.Fatal(err)
	}
	ready := make(chan struct{})
	release := make(chan struct{})
	var txErr error
	var killRes ControlResult
	var killErr error
	var rowState, rowTT, rowTN string

	workers := testworkers.Start(1, func(int) error {
		txErr = p.Transaction(t.Context(), Begin{Tenant: tn, Cap: internalcap.MintLoopbackDataTx()}, func(*Interactive) (End, error) {
			close(ready)
			<-release
			return Rollback, nil
		})
		return nil
	})
	<-ready
	batch(t, p, step("DROP TYPE tk_tmp"))
	res := query(t, p, "SELECT tenant_type, tenant, state FROM system.queries WHERE kind = 'INTERACTIVE_TX'")
	if len(res.Rows) != 1 {
		close(release)
		_ = workers.Wait()
		t.Fatalf("system.queries interactive rows = %v, want 1", res.Rows)
	}
	rowTT = res.Rows[0][0].AsString()
	rowTN = res.Rows[0][1].AsString()
	rowState = res.Rows[0][2].AsString()
	qid := singleActiveID(t, p.inFlight, inflight.KindInteractiveTx)
	killRes, killErr = p.Control(t.Context(), "KILL QUERY $id", ParamMap{
		"id": {State: ParamValue, Value: types.UUIDValue(uuid.UUID(qid.Bytes()))},
	}, internalcap.MintLoopbackControl())
	close(release)
	if err := workers.Wait(); err != nil {
		t.Fatal(err)
	}
	if rowTT != "public.tk_tmp" || rowTN != "t1" || rowState != "IDLE" {
		t.Fatalf("system.queries row = (%q, %q, %q), want (public.tk_tmp, t1, IDLE)", rowTT, rowTN, rowState)
	}
	if killErr != nil || killRes != (ControlResult{Count: 0, Changed: true}) {
		t.Fatalf("KILL QUERY = (%+v, %v), want Changed=true", killRes, killErr)
	}
	wantReason(t, "killed tx after DROP TYPE", txErr, reasons.QueryKilled)
	if p.inFlight.Len() != 0 {
		t.Fatalf("inFlight.Len() = %d, want 0", p.inFlight.Len())
	}
}

func TestInFlightRegistryLenZeroAcrossAllPaths(t *testing.T) {
	var full atomic.Bool
	p, hookAdj := startWithDiskFull(t, &full, true)
	batch(t, p, step("CREATE TABLE len_t (id INT64, PRIMARY KEY (id))"))
	batch(t, p, step("CREATE QUEUE len_q (id INT64)"), step("CREATE TABLE len_hook (id INT64, PRIMARY KEY (id), ON DELETE EMIT INTO len_q (id) VALUES (id))"))
	for i := range 2000 {
		if i%500 == 0 {
			var steps []Step
			for j := range 500 {
				s := step("INSERT INTO len_t (id) VALUES ($p1)")
				s.Params = paramsOf(types.Int64Value(int64(i + j)))
				steps = append(steps, s)
			}
			batch(t, p, steps...)
		}
	}
	assertZero := func(label string) {
		t.Helper()
		if got := p.inFlight.Len(); got != 0 {
			t.Fatalf("inFlight.Len() after %s = %d, want 0", label, got)
		}
	}

	// Query: success, error, kill.
	query(t, p, "SELECT COUNT(*) FROM len_t")
	assertZero("Query success")
	if err := p.Query(t.Context(), tenant.Key{}, "SELECT * FROM no_such_len_t", nil, discardRows{}); err == nil {
		t.Fatal("Query on missing table succeeded")
	}
	assertZero("Query error")

	origRouter := p.router
	qCtx := make(chan context.Context, 1)
	p.router = &hookRouter{
		ShardRouter: origRouter,
		onCatchUp:   func(ctx context.Context) { qCtx <- ctx },
	}
	qOut := &blockingRows{entered: make(chan struct{}), release: make(chan struct{})}
	var qErr error
	var qKillRes ControlResult
	var qKillErr error
	qWorkers := testworkers.Start(1, func(int) error {
		qErr = p.Query(WithMinCatalogVersion(t.Context(), 0), tenant.Key{}, "SELECT id FROM len_t", nil, qOut)
		return nil
	})
	<-qOut.entered
	kc := <-qCtx
	qid := singleActiveID(t, p.inFlight, inflight.KindQuery)
	killCall := testworkers.Start(1, func(int) error {
		qKillRes, qKillErr = p.Control(t.Context(), "KILL QUERY $id", ParamMap{
			"id": {State: ParamValue, Value: types.UUIDValue(uuid.UUID(qid.Bytes()))},
		}, internalcap.MintLoopbackControl())
		return nil
	})
	<-kc.Done()
	close(qOut.release)
	if err := killCall.Wait(); err != nil {
		_ = qWorkers.Wait()
		t.Fatal(err)
	}
	if err := qWorkers.Wait(); err != nil {
		t.Fatal(err)
	}
	p.router = origRouter
	if qKillErr != nil || !qKillRes.Changed {
		t.Fatalf("Query kill = (%+v, %v), want Changed=true", qKillRes, qKillErr)
	}
	wantReason(t, "Query kill", qErr, reasons.QueryKilled)
	assertZero("Query kill")

	// ExecuteTx: success, error, kill.
	batch(t, p, step("INSERT INTO len_t (id) VALUES (3000)"))
	assertZero("ExecuteTx success")
	if _, err := p.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("SELECT * FROM no_such_len_t")}, nil, nil); err == nil {
		t.Fatal("ExecuteTx on missing table succeeded")
	}
	assertZero("ExecuteTx error")

	// ExecuteCatalogTx: success, error, kill.
	if _, _, err := p.ExecuteCatalogTx(t.Context(), []Step{step("CREATE TABLE len_cat (id INT64, PRIMARY KEY (id))")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	assertZero("ExecuteCatalogTx success")
	if _, _, err := p.ExecuteCatalogTx(t.Context(), []Step{step("CREATE TABLE len_cat (id INT64, PRIMARY KEY (id))")}, nil, nil); err == nil {
		t.Fatal("duplicate CREATE TABLE succeeded")
	}
	assertZero("ExecuteCatalogTx error")

	var captured atomic.Pointer[inflight.Handle]
	realAdj := p.adj
	p.adj = &overrideCommitAdj{
		Adjudicator: hookAdj,
		commit: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			if h, ok := inflight.LookupHandle(ctx); ok {
				captured.Store(h)
			}
			return commitrequest.Answer{Kind: commitrequest.Aborted, Reason: commitrequest.Conflict}, nil
		},
	}
	for _, tc := range []struct {
		name string
		run  func() error
	}{
		{
			name: "ExecuteTx kill",
			run: func() error {
				_, err := p.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO len_t (id) VALUES (3001)")}, nil, nil)
				return err
			},
		},
		{
			name: "ExecuteCatalogTx kill",
			run: func() error {
				_, _, err := p.ExecuteCatalogTx(t.Context(), []Step{step("CREATE TABLE len_cat2 (id INT64, PRIMARY KEY (id))")}, nil, nil)
				return err
			},
		},
	} {
		captured.Store(nil)
		testport.SetFault(testport.Disk, testport.CommitApplyHold, true)
		t.Cleanup(func() { testport.SetFault(testport.Disk, testport.CommitApplyHold, false) })
		var runErr, kErr error
		var kRes ControlResult
		ws := testworkers.Start(1, func(int) error {
			runErr = tc.run()
			return nil
		})
		waitUntil(func() bool { return testport.Stalled(testport.Disk, testport.CommitApplyHold) == 1 })
		qid := singleActiveID(t, p.inFlight, inflight.KindBatchTx)
		killCall := testworkers.Start(1, func(int) error {
			kRes, kErr = p.Control(t.Context(), "KILL QUERY $id", ParamMap{
				"id": {State: ParamValue, Value: types.UUIDValue(uuid.UUID(qid.Bytes()))},
			}, internalcap.MintLoopbackControl())
			return nil
		})
		waitUntil(func() bool {
			h := captured.Load()
			return h != nil && h.KillErr() != nil
		})
		testport.SetFault(testport.Disk, testport.CommitApplyHold, false)
		if err := killCall.Wait(); err != nil {
			_ = ws.Wait()
			t.Fatal(err)
		}
		if err := ws.Wait(); err != nil {
			t.Fatal(err)
		}
		if kErr != nil || !kRes.Changed {
			t.Fatalf("%s control = (%+v, %v), want Changed=true", tc.name, kRes, kErr)
		}
		wantReason(t, tc.name, runErr, reasons.QueryKilled)
		assertZero(tc.name)
	}
	p.adj = realAdj

	// Transaction: commit, rollback, error, kill.
	if err := p.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
		_, err := it.Execute(step("INSERT INTO len_t (id) VALUES (3002)"))
		return Commit, err
	}); err != nil {
		t.Fatal(err)
	}
	assertZero("Transaction commit")
	if err := p.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(*Interactive) (End, error) {
		return Rollback, nil
	}); err != nil {
		t.Fatal(err)
	}
	assertZero("Transaction rollback")
	if err := p.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
		_, err := it.Execute(step("SELECT * FROM no_such_len_t"))
		return Rollback, err
	}); err == nil {
		t.Fatal("Transaction error path succeeded")
	}
	assertZero("Transaction error")

	// StartJob: success and kill.
	_, _, err := p.StartJob(t.Context(), StartJobRequest{Tenant: tenant.Key{}, Fence: fencetoken.Digest{}, SQL: "START JOB DELETE FROM len_hook", Cap: internalcap.MintLoopbackJob()}, nil)
	if err != nil {
		t.Fatalf("StartJob on hooked table failed: %v", err)
	}
	assertZero("StartJob")

	jobCtx := make(chan context.Context, 1)
	jobRelease := make(chan struct{})
	p.router = &hookRouter{
		ShardRouter: origRouter,
		onCatchUp: func(ctx context.Context) {
			jobCtx <- ctx
			<-jobRelease
		},
	}
	var jobErr, jobKillErr error
	var jobKillRes ControlResult
	jobWs := testworkers.Start(1, func(int) error {
		_, _, jobErr = p.StartJob(WithMinCatalogVersion(t.Context(), 0), StartJobRequest{Tenant: tenant.Key{}, Fence: fencetoken.Digest{}, SQL: "START JOB DELETE FROM len_t", Cap: internalcap.MintLoopbackJob()}, nil)
		return nil
	})
	jc := <-jobCtx
	jobQID := singleActiveID(t, p.inFlight, inflight.KindQuery)
	jobKillCall := testworkers.Start(1, func(int) error {
		jobKillRes, jobKillErr = p.Control(t.Context(), "KILL QUERY $id", ParamMap{
			"id": {State: ParamValue, Value: types.UUIDValue(uuid.UUID(jobQID.Bytes()))},
		}, internalcap.MintLoopbackControl())
		return nil
	})
	<-jc.Done()
	close(jobRelease)
	if err := jobKillCall.Wait(); err != nil {
		_ = jobWs.Wait()
		t.Fatal(err)
	}
	if err := jobWs.Wait(); err != nil {
		t.Fatal(err)
	}
	p.router = origRouter
	if jobKillErr != nil || !jobKillRes.Changed {
		t.Fatalf("StartJob kill = (%+v, %v), want Changed=true", jobKillRes, jobKillErr)
	}
	wantReason(t, "StartJob kill", jobErr, reasons.QueryKilled)
	assertZero("StartJob kill")
}

func TestBatchMultiStepAndRetryUpdatesStatement(t *testing.T) {
	var full atomic.Bool
	p, hookAdj := startWithDiskFull(t, &full, true)
	batch(t, p,
		step("CREATE TABLE mt1 (id INT64, u UUID, PRIMARY KEY (id))"),
		step("CREATE TABLE mt2 (id INT64, u UUID, PRIMARY KEY (id))"),
	)

	var mu sync.Mutex
	var seen []string
	origLead := p.lead
	p.lead = hookLeader{
		Leader: origLead,
		onNewV7: func() {
			for _, sn := range p.inFlight.List() {
				if sn.Kind == inflight.KindBatchTx {
					if st, ok := sn.Statement.Get(); ok {
						mu.Lock()
						seen = append(seen, st.String())
						mu.Unlock()
					}
				}
			}
		},
	}
	defer func() { p.lead = origLead }()

	var attempts atomic.Int32
	realAdj := p.adj
	p.adj = &overrideCommitAdj{
		Adjudicator: hookAdj,
		commit: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			if attempts.Add(1) == 1 {
				return commitrequest.Answer{Kind: commitrequest.Aborted, Reason: commitrequest.Conflict}, nil
			}
			return realAdj.Commit(ctx, req)
		},
	}

	if _, err := p.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO mt1 (id, u) VALUES (1, uuidv7())"),
		step("INSERT INTO mt2 (id, u) VALUES (2, uuidv7())"),
	}, nil, nil); err != nil {
		t.Fatalf("ExecuteTx: %v", err)
	}
	want := []string{
		"INSERT INTO mt1 (id, u) VALUES (?, UUIDV7())",
		"INSERT INTO mt2 (id, u) VALUES (?, UUIDV7())",
		"INSERT INTO mt1 (id, u) VALUES (?, UUIDV7())",
		"INSERT INTO mt2 (id, u) VALUES (?, UUIDV7())",
	}
	if !slices.Equal(seen, want) {
		t.Fatalf("observed statements = %q, want %q", seen, want)
	}
	if attempts.Load() != 2 {
		t.Fatalf("attempts = %d, want 2", attempts.Load())
	}
	if p.inFlight.Len() != 0 {
		t.Fatalf("inFlight.Len() = %d, want 0", p.inFlight.Len())
	}
}

func TestInteractiveStateAndStatementTransitions(t *testing.T) {
	var full atomic.Bool
	p, hookAdj := startWithDiskFull(t, &full, true)
	batch(t, p, step("CREATE TABLE itx_s (id INT64, u UUID, PRIMARY KEY (id))"))

	var execState inflight.ExecState
	var execStmt string
	origLead := p.lead
	p.lead = hookLeader{
		Leader: origLead,
		onNewV7: func() {
			for _, sn := range p.inFlight.List() {
				if sn.Kind == inflight.KindInteractiveTx {
					execState = sn.State
					if st, ok := sn.Statement.Get(); ok {
						execStmt = st.String()
					}
				}
			}
		},
	}
	defer func() { p.lead = origLead }()

	var commitState inflight.ExecState
	var commitStmt string
	realAdj := p.adj
	p.adj = &overrideCommitAdj{
		Adjudicator: hookAdj,
		commit: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			for _, sn := range p.inFlight.List() {
				if sn.Kind == inflight.KindInteractiveTx {
					commitState = sn.State
					if st, ok := sn.Statement.Get(); ok {
						commitStmt = st.String()
					}
				}
			}
			return realAdj.Commit(ctx, req)
		},
	}

	var idleAfterExec inflight.Snapshot
	err := p.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
		res := query(t, p, "SELECT state, statement, statement_truncated FROM system.queries WHERE kind = 'INTERACTIVE_TX'")
		if len(res.Rows) != 1 {
			t.Fatalf("initial interactive system.queries rows = %v, want 1", res.Rows)
		}
		if res.Rows[0][0].AsString() != "IDLE" || !res.Rows[0][1].IsNull() || res.Rows[0][2].AsBool() {
			t.Fatalf("initial IDLE row = %v, want (IDLE, NULL, FALSE)", res.Rows[0])
		}
		if _, err := it.Execute(step("INSERT INTO itx_s (id, u) VALUES (1, uuidv7())")); err != nil {
			return Rollback, err
		}
		idleAfterExec = waitActiveHandle(p.inFlight, inflight.KindInteractiveTx)
		return Commit, nil
	})
	if err != nil {
		t.Fatalf("Transaction: %v", err)
	}
	wantStmt := "INSERT INTO itx_s (id, u) VALUES (?, UUIDV7())"
	if execState != inflight.ExecRunning || execStmt != wantStmt {
		t.Fatalf("during Execute = (%v, %q), want (RUNNING, %q)", execState, execStmt, wantStmt)
	}
	if s, ok := idleAfterExec.Statement.Get(); idleAfterExec.State != inflight.ExecIdle || !ok || s.String() != wantStmt {
		t.Fatalf("IDLE after Execute = (%v, %q, %t), want (IDLE, %q, true)", idleAfterExec.State, s.String(), ok, wantStmt)
	}
	if commitState != inflight.ExecRunning || commitStmt != wantStmt {
		t.Fatalf("during Commit = (%v, %q), want (RUNNING, %q)", commitState, commitStmt, wantStmt)
	}
	if p.inFlight.Len() != 0 {
		t.Fatalf("inFlight.Len() = %d, want 0", p.inFlight.Len())
	}
}

func TestKillQueryAuthOrderDiskFullAndStartJobKind(t *testing.T) {
	var full atomic.Bool
	p, _ := startWithDiskFull(t, &full, true)
	batch(t, p,
		step("CREATE TENANT TYPE tk_k AS STRING"),
		step("CREATE TABLE kt2 (tn tk_k, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		step("CREATE ROLE r_mon"),
		step("GRANT monitor TO r_mon"),
		step("CREATE ROLE r_adm"),
		step("GRANT admin TO r_adm"),
	)
	_, monLP := mintNamedToken(t, p, "r_mon", "tok_mon_kq", 91)
	monCap, err := auth.AuthorizeControl(monLP)
	if err != nil {
		t.Fatal(err)
	}
	_, admLP := mintNamedToken(t, p, "r_adm", "tok_adm_kq", 92)
	admCap, err := auth.AuthorizeControl(admLP)
	if err != nil {
		t.Fatal(err)
	}

	// Non-admin receives PERMISSION_DENIED even on malformed expression types.
	_, err = p.Control(t.Context(), "KILL QUERY 123", nil, monCap)
	wantReason(t, "monitor KILL QUERY 123", err, reasons.PermissionDenied)

	// Unbound admin reaches BindKillUUID and receives TYPE_MISMATCH / INVALID_VALUE.
	_, err = p.Control(t.Context(), "KILL QUERY 123", nil, admCap)
	wantReason(t, "admin KILL QUERY 123", err, reasons.TypeMismatch)
	_, err = p.Control(t.Context(), "KILL QUERY NULL", nil, admCap)
	wantReason(t, "admin KILL QUERY NULL", err, reasons.InvalidValue)
	_, err = p.Control(t.Context(), "KILL QUERY $id", ParamMap{"id": {State: ParamNull}}, admCap)
	wantReason(t, "admin KILL QUERY $id=NULL", err, reasons.InvalidValue)
	res, err := p.Control(t.Context(), "KILL QUERY '00000000-0000-0000-0000-000000000000'", nil, admCap)
	if err != nil || res != (ControlResult{}) {
		t.Fatalf("admin KILL QUERY nil UUID = (%+v, %v), want zero result", res, err)
	}

	// KILL QUERY is admitted under DISK_FULL and terminates a live query.
	batch(t, p, step("CREATE TABLE dft (id INT64, PRIMARY KEY (id))"))
	batch(t, p, step("CREATE QUEUE dft_q (id INT64)"), step("CREATE TABLE dft_hook (id INT64, PRIMARY KEY (id), ON DELETE EMIT INTO dft_q (id) VALUES (id))"))
	for i := range 2000 {
		if i%500 == 0 {
			var steps []Step
			for j := range 500 {
				s := step("INSERT INTO dft (id) VALUES ($p1)")
				s.Params = paramsOf(types.Int64Value(int64(i + j)))
				steps = append(steps, s)
			}
			batch(t, p, steps...)
		}
	}
	origRouter := p.router
	qCapturedCtx := make(chan context.Context, 1)
	p.router = &hookRouter{
		ShardRouter: origRouter,
		onCatchUp: func(ctx context.Context) {
			qCapturedCtx <- ctx
		},
	}
	full.Store(true)
	res, err = p.Control(t.Context(), "KILL QUERY '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'", nil, admCap)
	if err != nil || res != (ControlResult{}) {
		t.Fatalf("admin KILL QUERY missing UUID under DISK_FULL = (%+v, %v), want zero result", res, err)
	}
	out := &blockingRows{entered: make(chan struct{}), release: make(chan struct{})}
	var liveQErr error
	var liveKillRes ControlResult
	var liveKillErr error
	workers := testworkers.Start(2, func(i int) error {
		if i == 0 {
			liveQErr = p.Query(WithMinCatalogVersion(t.Context(), 0), tenant.Key{}, "SELECT id FROM dft", nil, out)
			return nil
		}
		<-out.entered
		killCtx := <-qCapturedCtx
		qid := singleActiveID(t, p.inFlight, inflight.KindQuery)
		killCall := testworkers.Start(1, func(int) error {
			liveKillRes, liveKillErr = p.Control(t.Context(), "KILL QUERY $id", ParamMap{
				"id": {State: ParamValue, Value: types.UUIDValue(uuid.UUID(qid.Bytes()))},
			}, admCap)
			return nil
		})
		<-killCtx.Done()
		close(out.release)
		return killCall.Wait()
	})
	if err := workers.Wait(); err != nil {
		t.Fatal(err)
	}
	full.Store(false)
	if liveKillErr != nil || liveKillRes != (ControlResult{Count: 0, Changed: true}) {
		t.Fatalf("admin KILL QUERY live under DISK_FULL = (%+v, %v), want Changed=true", liveKillRes, liveKillErr)
	}
	wantReason(t, "Query killed under DISK_FULL", liveQErr, reasons.QueryKilled)

	// StartJob registers with kind = 'QUERY'.
	jobEntered := make(chan struct{})
	jobRelease := make(chan struct{})
	p.router = &hookRouter{
		ShardRouter: origRouter,
		onCatchUp: func(context.Context) {
			close(jobEntered)
			<-jobRelease
		},
	}
	var jobErr error
	var jobSnap inflight.Snapshot
	jobWorkers := testworkers.Start(2, func(i int) error {
		if i == 0 {
			_, _, jobErr = p.StartJob(WithMinCatalogVersion(t.Context(), 0), StartJobRequest{Tenant: tenant.Key{}, Fence: fencetoken.Digest{}, SQL: "START JOB DELETE FROM dft_hook", Cap: internalcap.MintLoopbackJob()}, nil)
			return nil
		}
		<-jobEntered
		jobSnap = waitActiveHandle(p.inFlight, inflight.KindQuery)
		close(jobRelease)
		return nil
	})
	if err := jobWorkers.Wait(); err != nil {
		t.Fatal(err)
	}
	p.router = origRouter
	if jobSnap.Kind != inflight.KindQuery {
		t.Fatalf("StartJob kind = %v, want QUERY", jobSnap.Kind)
	}
	if jobErr != nil {
		t.Fatalf("StartJob on hooked table failed: %v", jobErr)
	}

	// ExecuteCatalogTx registers with kind = 'BATCH_TX'.
	testport.SetFault(testport.Disk, testport.CommitApplyHold, true)
	t.Cleanup(func() { testport.SetFault(testport.Disk, testport.CommitApplyHold, false) })
	var catErr error
	var catSnap inflight.Snapshot
	catWorkers := testworkers.Start(2, func(i int) error {
		if i == 0 {
			_, _, catErr = p.ExecuteCatalogTx(t.Context(), []Step{step("CREATE TABLE cat_kt (id INT64, PRIMARY KEY (id))")}, nil, nil)
			return nil
		}
		waitUntil(func() bool {
			return testport.Stalled(testport.Disk, testport.CommitApplyHold) == 1
		})
		catSnap = waitActiveHandle(p.inFlight, inflight.KindBatchTx)
		testport.SetFault(testport.Disk, testport.CommitApplyHold, false)
		return nil
	})
	if err := catWorkers.Wait(); err != nil {
		t.Fatal(err)
	}
	if catErr != nil {
		t.Fatalf("ExecuteCatalogTx = %v", catErr)
	}
	if catSnap.Kind != inflight.KindBatchTx {
		t.Fatalf("ExecuteCatalogTx kind = %v, want BATCH_TX", catSnap.Kind)
	}
}

type countingScanView struct {
	View
	scans *atomic.Int64
}

func (v countingScanView) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	v.scans.Add(1)
	return v.View.Scan(lower, upper, fn)
}

type countingScanStorage struct {
	Storage
	scans *atomic.Int64
}

func (s countingScanStorage) View() (View, error) {
	v, err := s.Storage.View()
	if err != nil {
		return nil, err
	}
	return countingScanView{View: v, scans: s.scans}, nil
}

type countingMetaShard struct {
	Shard
	storage Storage
}

func (s countingMetaShard) Storage() Storage { return s.storage }

type countingMetaRouter struct {
	ShardRouter
	meta Shard
}

func (r countingMetaRouter) Meta() Shard { return r.meta }

func TestResolveTenantTypeIdentCachesPerCatalogVersion(t *testing.T) {
	var full atomic.Bool
	p, _ := startWithDiskFull(t, &full, true)
	batch(t, p, step("CREATE TENANT TYPE tk_cache AS STRING"))
	tn, err := p.ResolveTenant(t.Context(), "tk_cache", "t1", dberr.Const("test tenant"))
	if err != nil {
		t.Fatal(err)
	}

	var scans atomic.Int64
	origRouter := p.router
	origMeta := origRouter.Meta()
	p.router = countingMetaRouter{
		ShardRouter: origRouter,
		meta:        countingMetaShard{Shard: origMeta, storage: countingScanStorage{Storage: origMeta.Storage(), scans: &scans}},
	}
	defer func() { p.router = origRouter }()

	_, h1, err := registerInFlight(p, t.Context(), inflight.KindQuery, internalcap.LoopbackPrincipal(), tn, opt.None[ids.Tag](), p.now(), opt.None[syntax.Shape]())
	if err != nil {
		t.Fatalf("first registerInFlight: %v", err)
	}
	h1.Close()
	afterFirst := scans.Load()
	if afterFirst == 0 {
		t.Fatal("first registerInFlight did not scan catalog")
	}

	_, h2, err := registerInFlight(p, t.Context(), inflight.KindQuery, internalcap.LoopbackPrincipal(), tn, opt.None[ids.Tag](), p.now(), opt.None[syntax.Shape]())
	if err != nil {
		t.Fatalf("second registerInFlight: %v", err)
	}
	h2.Close()
	if got := scans.Load(); got != afterFirst {
		t.Fatalf("second registerInFlight scanned %d times, want 0", got-afterFirst)
	}
}

func TestPostDropTypeQueryAndExecuteTxReturnObjectNotFound(t *testing.T) {
	var full atomic.Bool
	p, _ := startWithDiskFull(t, &full, true)
	batch(t, p, step("CREATE TENANT TYPE tk_gone AS STRING"))
	tn, err := p.ResolveTenant(t.Context(), "tk_gone", "t1", dberr.Const("test tenant"))
	if err != nil {
		t.Fatal(err)
	}
	batch(t, p, step("DROP TYPE tk_gone"))

	check := func(name string, err error) {
		t.Helper()
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok {
			t.Fatalf("%s error = %T (%v), want *dberr.Error OBJECT_NOT_FOUND", name, err, err)
		}
		if de.Reason() != reasons.ObjectNotFound {
			t.Fatalf("%s reason = %s, want %s", name, de.Reason().Reason(), reasons.ObjectNotFound.Reason())
		}
		if ot, has := de.Value(reasons.MetadataObjectType); !has || ot != "TYPE" {
			t.Fatalf("%s objectType metadata = (%q, %t), want (TYPE, true)", name, ot, has)
		}
		if p.inFlight.Len() != 0 {
			t.Fatalf("%s left inFlight.Len() = %d, want 0", name, p.inFlight.Len())
		}
	}

	check("Query", p.Query(t.Context(), tn, "SELECT 1", nil, discardRows{}))
	_, txErr := p.ExecuteTx(t.Context(), tn, []Step{step("SELECT 1")}, nil, nil)
	check("ExecuteTx", txErr)
}

func TestKillQueryCanceledCallerAuditFollowsOutcome(t *testing.T) {
	for _, tc := range []struct {
		name       string
		outcome    commitrequest.Kind
		wantTxErr  reasons.Error
		wantAudits int
		wantRow    bool
	}{
		{
			name:       "aborted emits one audit",
			outcome:    commitrequest.Aborted,
			wantTxErr:  reasons.QueryKilled,
			wantAudits: 1,
			wantRow:    false,
		},
		{
			name:       "committed emits zero audits",
			outcome:    commitrequest.Committed,
			wantAudits: 0,
			wantRow:    true,
		},
		{
			name:       "unknown emits zero audits",
			outcome:    commitrequest.Unknown,
			wantTxErr:  reasons.CommitResultUnknown,
			wantAudits: 0,
			wantRow:    false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var full atomic.Bool
			p, hookAdj := startWithDiskFull(t, &full, true)
			var auditBuf lockedBuf
			p.logger = logging.New(&auditBuf, slog.LevelError)
			batch(t, p, step("CREATE TABLE kca (id INT64, PRIMARY KEY (id))"))
			auditBuf.Reset()

			var captured atomic.Pointer[inflight.Handle]
			realAdj := p.adj
			p.adj = &overrideCommitAdj{
				Adjudicator: hookAdj,
				commit: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
					if h, ok := inflight.LookupHandle(ctx); ok {
						captured.Store(h)
					}
					switch tc.outcome {
					case commitrequest.Aborted:
						return commitrequest.Answer{Kind: commitrequest.Aborted, Reason: commitrequest.Conflict}, nil
					case commitrequest.Unknown:
						return commitrequest.Answer{Kind: commitrequest.Unknown, Err: errors.New("lost answer")}, nil
					case commitrequest.Committed:
						return realAdj.Commit(ctx, req)
					case commitrequest.BuildAgain:
						return commitrequest.Answer{}, errors.New("unexpected BuildAgain outcome in test")
					default:
						return commitrequest.Answer{}, errors.New("unexpected commit outcome in test")
					}
				},
			}

			testport.SetFault(testport.Disk, testport.CommitApplyHold, true)
			t.Cleanup(func() { testport.SetFault(testport.Disk, testport.CommitApplyHold, false) })

			scenesBefore := testport.SceneCount(testport.QueryKilled)
			var txErr, killErr error
			var killRes ControlResult
			workers := testworkers.Start(1, func(int) error {
				_, txErr = p.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO kca (id) VALUES (5)")}, nil, nil)
				return nil
			})
			waitUntil(func() bool {
				return testport.Stalled(testport.Disk, testport.CommitApplyHold) == 1
			})
			qid := singleActiveID(t, p.inFlight, inflight.KindBatchTx)
			callerCtx, cancelCaller := context.WithCancel(t.Context())
			killCall := testworkers.Start(1, func(int) error {
				killRes, killErr = p.Control(callerCtx, "KILL QUERY $id", ParamMap{
					"id": {State: ParamValue, Value: types.UUIDValue(uuid.UUID(qid.Bytes()))},
				}, internalcap.MintLoopbackControl())
				return nil
			})
			waitUntil(func() bool {
				h := captured.Load()
				return h != nil && h.KillErr() != nil
			})
			cancelCaller()
			if err := killCall.Wait(); err != nil {
				_ = workers.Wait()
				t.Fatal(err)
			}
			if !errors.Is(killErr, context.Canceled) || killRes.Changed {
				t.Fatalf("canceled KILL QUERY = (%+v, %v), want (Changed=false, context.Canceled)", killRes, killErr)
			}

			testport.SetFault(testport.Disk, testport.CommitApplyHold, false)
			if err := workers.Wait(); err != nil {
				t.Fatal(err)
			}
			if tc.wantTxErr == (reasons.Error{}) {
				if txErr != nil {
					t.Fatalf("ExecuteTx = %v, want nil", txErr)
				}
			} else {
				wantReason(t, "ExecuteTx", txErr, tc.wantTxErr)
			}

			retryRes, retryErr := p.Control(t.Context(), "KILL QUERY $id", ParamMap{
				"id": {State: ParamValue, Value: types.UUIDValue(uuid.UUID(qid.Bytes()))},
			}, internalcap.MintLoopbackControl())
			if retryErr != nil || retryRes != (ControlResult{Count: 0, Changed: false}) {
				t.Fatalf("resent KILL QUERY = (%+v, %v), want (Changed=false, nil)", retryRes, retryErr)
			}

			audits := auditLinesIn(auditBuf.String())
			if len(audits) != tc.wantAudits {
				t.Fatalf("audit lines = %d (%v), want %d", len(audits), audits, tc.wantAudits)
			}
			if tc.wantAudits == 1 && !strings.Contains(audits[0], `"query_id":"`+qid.String()+`"`) {
				t.Fatalf("audit line %s missing query_id %s", audits[0], qid)
			}
			if got := testport.SceneCount(testport.QueryKilled) - scenesBefore; got != uint64(tc.wantAudits) {
				t.Fatalf("QueryKilled scene delta = %d, want %d", got, tc.wantAudits)
			}
			if rows := query(t, p, "SELECT id FROM kca").Rows; (len(rows) == 1) != tc.wantRow {
				t.Fatalf("kca rows = %v, wantRow = %t", rows, tc.wantRow)
			}
			if p.inFlight.Len() != 0 {
				t.Fatalf("inFlight.Len() = %d, want 0", p.inFlight.Len())
			}
		})
	}
}
