//go:build osmiatest

package queryprocessor

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"uuid"

	"github.com/osmiadb/osmia/internal/commitrequest"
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
	workers := testworkers.Start(2, func(i int) error {
		if i == 0 {
			_, _, commitErr = p.commitCatalog(killCtx, tx, send, commitrequest.DiskFullRejectClient, nil)
			return nil
		}
		<-enteredSend
		killCall := testworkers.Start(1, func(int) error {
			killWon = p.inFlight.Kill(h.ID())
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
	if killWon {
		t.Fatal("Kill won against committed transaction")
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

	// Verify interactive.Run preserves QUERY_KILLED from context.Cause(ctx)
	// before codes.Canceled when canceled directly.
	causeCtx, causeCancel := context.WithCancelCause(t.Context())
	var directErr error
	deps := p.interactiveDeps(nil)
	deps.OnIdle = nil
	deps.OnRunning = nil
	deps.OnEnd = nil
	directErr = interactive.Run(causeCtx, deps, interactive.Begin{
		Tenant:      tenant.Key{},
		Key:         nil,
		ReadOnly:    false,
		Fence:       fencetoken.Digest{},
		Tag:         opt.None[ids.Tag](),
		TraceID:     "",
		TargetShard: "",
		Cap:         internalcap.MintLoopbackDataTx(),
	}, func(it *Interactive) (End, error) {
		causeCancel(inflight.KillError())
		_, err := it.Execute(Step{SQL: "SELECT 1"})
		return Rollback, err
	})
	wantReason(t, "interactive.Run context.Cause QUERY_KILLED", directErr, reasons.QueryKilled)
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
			jobErr = p.StartJob(WithMinCatalogVersion(t.Context(), 0), tenant.Key{}, fencetoken.Digest{}, "START JOB DELETE FROM dft", nil, internalcap.MintLoopbackJob())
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
	wantReason(t, "StartJob", jobErr, reasons.Unimplemented)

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
