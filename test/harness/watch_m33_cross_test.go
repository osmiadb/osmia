package harness

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/server/boot"
	"github.com/osmiadb/osmia/internal/testkit/jwkstest"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/test/harness/archive"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/fencecheck"
	"github.com/osmiadb/osmia/test/harness/check/watchcheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func watchM33StartServer(
	ctx context.Context,
	t *testing.T,
	dir, dataDir, keepWAL string,
	life int,
	authSeed opt.Val[uint64],
	backupURL opt.Val[string],
	withCtl bool,
	at opt.Val[time.Time],
) (*serverProcess, *controlSocket, authIdentity, *serverClient) {
	t.Helper()
	if err := os.MkdirAll(keepWAL, 0o755); err != nil {
		t.Fatalf("mkdir keepWAL: %v", err)
	}
	args := serverArgs(dataDir)
	if u, ok := backupURL.Get(); ok {
		args = append(args, "--backup-url", u, "--backup-retention", backupRetention)
	}
	var sock *controlSocket
	var initReqs []controlRequest
	if withCtl && testport.Enabled {
		var err error
		sock, err = listenControl()
		if err != nil {
			t.Fatalf("listenControl: %v", err)
		}
		if ts, ok := at.Get(); ok {
			initReqs = append(initReqs, controlRequest{Op: "clock", Name: testport.OsClock, Set: ts.UTC().Format(time.RFC3339Nano)})
		}
	}
	spec := serverSpec{
		Args:              args,
		KeepWAL:           keepWAL,
		AuthBootstrapSeed: authSeed,
	}
	proc, err := startServer(ctx, dir, fmt.Sprintf("wm33-life-%d.spec.json", life), spec, sock, initReqs...)
	if err != nil {
		if sock != nil {
			_ = sock.close()
		}
		t.Fatalf("startServer life %d: %v", life, err)
	}
	if proc.addr == "" {
		_, _, werr := proc.wait()
		if sock != nil {
			_ = sock.close()
		}
		t.Fatalf("server life %d exited before server_started: err=%v stderr=%s", life, werr, proc.stderr())
	}
	var authID authIdentity
	if seed, hasAuth := authSeed.Get(); hasAuth {
		tok, _, derr := deriveBootstrapAdminToken(seed)
		if derr != nil {
			_ = proc.signal(syscall.SIGKILL)
			_ = proc.waitOnly()
			if sock != nil {
				_ = sock.close()
			}
			t.Fatalf("deriveBootstrapAdminToken: %v", derr)
		}
		authID = authIdentity{token: opt.Some(tok), tokenName: opt.Some("admin"), roleNames: []string{"admin"}}
	}
	cl, err := newServerClient(proc.addr, history.EntryGRPC, authID)
	if err != nil {
		_ = proc.signal(syscall.SIGKILL)
		_ = proc.waitOnly()
		if sock != nil {
			_ = sock.close()
		}
		t.Fatalf("newServerClient: %v", err)
	}
	t.Cleanup(func() {
		cl.close()
		if !proc.hasExited() {
			_ = proc.signal(syscall.SIGKILL)
			_ = proc.waitOnly()
		}
		if sock != nil {
			_ = sock.close()
		}
	})
	return proc, sock, authID, cl
}

func watchM33QueryRowsMap(ctx context.Context, cl *serverClient, tn, tag, sql string) ([]map[string]*osmiav1.Value, error) {
	st, err := cl.db.Query(ctx, &osmiav1.QueryRequest{
		Tenant: check.RequestTenant(tn),
		Tag:    tag,
		Sql:    sql,
	})
	if err != nil {
		return nil, err
	}
	var cols []*osmiav1.Column
	var rows []*osmiav1.Row
	for first := true; ; first = false {
		part, rerr := st.Receive()
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return nil, errors.Join(rerr, st.Close())
		}
		if first {
			cols = part.GetColumns()
		}
		rows = append(rows, part.GetRows()...)
	}
	if err := st.Close(); err != nil {
		return nil, err
	}
	out := make([]map[string]*osmiav1.Value, len(rows))
	for i, r := range rows {
		m := make(map[string]*osmiav1.Value, len(cols))
		for j, c := range cols {
			if j < len(r.GetValues()) {
				m[c.GetName()] = r.GetValues()[j]
			}
		}
		out[i] = m
	}
	return out, nil
}

func watchM33AwaitQueryRow(ctx context.Context, cl *serverClient, probeTag, targetTag, wantKind string) (string, error) {
	var foundID string
	var lastErr error
	ok := procrunner.Until(5*time.Second, func() bool {
		if ctx.Err() != nil {
			return false
		}
		rows, err := watchM33QueryRowsMap(ctx, cl, "", probeTag, "SELECT id, kind, tag FROM system.queries")
		if err != nil {
			lastErr = err
			return false
		}
		for _, r := range rows {
			// Always exclude the inspector's own unique tag.
			if r["tag"].GetStringValue() == probeTag {
				continue
			}
			if r["kind"].GetStringValue() == wantKind && r["tag"].GetStringValue() == targetTag {
				foundID = r["id"].GetUuidValue()
				return foundID != ""
			}
		}
		return false
	})
	if !ok {
		return "", fmt.Errorf("did not observe kind=%s tag=%s in system.queries (lastErr=%w)", wantKind, targetTag, lastErr)
	}
	return foundID, nil
}

func watchM33AwaitWatchRow(ctx context.Context, cl *serverClient, probeTag, targetTag string) (string, error) {
	var foundID string
	var lastErr error
	ok := procrunner.Until(5*time.Second, func() bool {
		if ctx.Err() != nil {
			return false
		}
		rows, err := watchM33QueryRowsMap(ctx, cl, "", probeTag, "SELECT id, tag FROM system.watches")
		if err != nil {
			lastErr = err
		}
		for _, r := range rows {
			if r["tag"].GetStringValue() == targetTag {
				foundID = r["id"].GetUuidValue()
				return foundID != ""
			}
		}
		return false
	})
	if !ok {
		return "", fmt.Errorf("did not observe tag=%s in system.watches (lastErr=%w)", targetTag, lastErr)
	}
	return foundID, nil
}

func watchM33StopClean(t *testing.T, p *serverProcess, cl *serverClient, sock *controlSocket) {
	t.Helper()
	if cl != nil {
		cl.close()
	}
	sigErr := p.signal(syscall.SIGTERM)
	code, killed, werr := p.wait()
	if sock != nil {
		_ = sock.close()
	}
	if err := errors.Join(sigErr, werr); err != nil {
		t.Fatalf("stop server: %v (stderr=%s)", err, p.stderr())
	}
	if killed || code != 0 {
		t.Fatalf("server exited code=%d killed=%t stderr=%s", code, killed, p.stderr())
	}
}

// TestWatchM33KillQueryVsKillWatchUnderDiskFullAndSaturation verifies mutual
// exclusion between Watch Phase 1 (system.queries, kind='WATCH', KILL QUERY)
// and Phase 2 (system.watches, KILL WATCH) under concurrent OLTP commits,
// DISK_FULL, and slotgate.MaxInProgress saturation.
func TestWatchM33KillQueryVsKillWatchUnderDiskFullAndSaturation(t *testing.T) {
	NeedProcesses(t)
	ctx := t.Context()
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "data")
	keepWAL := filepath.Join(dir, removedWALDir)
	proc, sock, authID, cl := watchM33StartServer(ctx, t, dir, dataDir, keepWAL, 0, opt.Some(uint64(22091)), opt.None[string](), true, opt.Some(watchClockStart))
	hc, err := newServerClient(proc.addr, history.EntryHTTPJSON, authID)
	if err != nil {
		watchM33StopClean(t, proc, cl, sock)
		t.Fatal(err)
	}
	defer hc.close()

	rec := &watchRecorder{}
	e := newWatchFaultEnv(dir, dataDir, proc, cl, hc, rec, authID, sqlmodel.AuthTenantLayout())
	const tn = "wm33-kill-t0"
	if err := e.execCatalog(ctx,
		"CREATE TENANT TYPE "+watchTenantType+" AS STRING",
		"CREATE TABLE "+watchTenantTable+" (tn "+watchTenantType+", id INT64, qty INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
	); err != nil {
		watchM33StopClean(t, proc, cl, sock)
		t.Fatalf("setup catalog: %v", err)
	}
	if _, err := e.execTx(ctx, tn, "", "INSERT INTO "+watchTenantTable+" (id, qty) VALUES (1, 10)"); err != nil {
		watchM33StopClean(t, proc, cl, sock)
		t.Fatalf("seed row: %v", err)
	}

	// Concurrent OLTP writer runs while Phase 2 Watch and KILL checks execute.
	var stopOLTP atomic.Bool
	var oltpCount atomic.Int64
	oltp := testworkers.Start(1, func(int) error {
		for id := int64(2); !stopOLTP.Load() && ctx.Err() == nil; id++ {
			if _, err := e.execTx(ctx, tn, "", fmt.Sprintf("INSERT INTO %s (id, qty) VALUES (%d, %d)", watchTenantTable, id, id)); err != nil {
				if stopOLTP.Load() {
					return nil
				}
				return err
			}
			oltpCount.Add(1)
			t := clock.NewTimer(clock.Real{}, 5*time.Millisecond)
			<-t.C()
			t.Stop()
		}
		return nil
	})
	defer func() {
		stopOLTP.Store(true)
		_ = oltp.Wait()
	}()

	sqlText := "SELECT id, qty FROM " + watchTenantTable + " WHERE id = 1"

	// 1. Live Phase 2 Watch: KILL QUERY returns Changed=false; KILL WATCH kills it.
	wsP2, err := e.openWatchStream(ctx, watchOpenReq{Client: cl, Proto: history.WatchProtocolGRPC, Tenant: tn, SQL: sqlText, Tag: "wm33.p2.live"})
	if err != nil {
		t.Fatal(err)
	}
	if fr, ok := <-wsP2.watching; !ok || fr.State != history.WatchFrameWatching {
		wo := wsP2.wait()
		t.Fatalf("wsP2 expected WATCHING, got ok=%t fr=%+v err=%v", ok, fr, wo.err)
	}
	p2ID, err := watchM33AwaitWatchRow(ctx, cl, "wm33.probe.ws.p2", "wm33.p2.live")
	if err != nil {
		wsP2.close()
		t.Fatal(err)
	}
	kqResp, err := cl.db.Control(ctx, &osmiav1.ControlRequest{Sql: fmt.Sprintf("KILL QUERY '%s'", p2ID)})
	if err != nil || kqResp.GetChanged() {
		wsP2.close()
		t.Fatalf("KILL QUERY on Phase 2 watch %s = (%v, %v), want Changed=false", p2ID, kqResp, err)
	}
	// Inspector tag must be excluded when checking system.queries.
	qRows, err := watchM33QueryRowsMap(ctx, cl, "", "wm33.probe.q.p2", "SELECT id, kind, tag FROM system.queries")
	if err != nil {
		wsP2.close()
		t.Fatal(err)
	}
	for _, r := range qRows {
		if r["tag"].GetStringValue() == "wm33.probe.q.p2" {
			continue
		}
		if r["id"].GetUuidValue() == p2ID {
			wsP2.close()
			t.Fatalf("Phase 2 Watch %s leaked into system.queries", p2ID)
		}
	}
	kwResp, err := cl.db.Control(ctx, &osmiav1.ControlRequest{Sql: fmt.Sprintf("KILL WATCH '%s'", p2ID)})
	if err != nil || !kwResp.GetChanged() {
		wsP2.close()
		t.Fatalf("KILL WATCH on Phase 2 watch %s = (%v, %v), want Changed=true", p2ID, kwResp, err)
	}
	p2Res, ok := waitWatchResult(wsP2, watchWaitLimit)
	if !ok {
		wsP2.close()
		t.Fatal("wsP2 did not exit after KILL WATCH")
	}
	if r, has := p2Res.end.Reason.Get(); !has || r != reasons.QueryKilled.Reason() {
		t.Fatalf("wsP2 end reason = (%q, %t), want %s", r, has, reasons.QueryKilled.Reason())
	}

	if !procrunner.Until(5*time.Second, func() bool { return oltpCount.Load() > 0 }) {
		t.Fatal("expected concurrent OLTP commits to advance during Watch checks")
	}
	stopOLTP.Store(true)
	if err := oltp.Wait(); err != nil {
		t.Fatalf("concurrent OLTP writer failed: %v", err)
	}

	if testport.Enabled {
		// 2. Phase 1 Watch held in system.queries (kind='WATCH'): KILL WATCH returns Changed=false; KILL QUERY kills it.
		if _, err := e.ctl.do(controlRequest{Op: "fault", Kind: string(testport.Clock), Name: testport.WatchPhase1Hold, On: true}); err != nil {
			t.Fatal(err)
		}
		defer func() {
			_, _ = e.ctl.do(controlRequest{Op: "fault", Kind: string(testport.Clock), Name: testport.WatchPhase1Hold, On: false})
		}()
		wsP1, err := e.openWatchStream(ctx, watchOpenReq{Client: cl, Proto: history.WatchProtocolGRPC, Tenant: tn, SQL: sqlText, Tag: "wm33.p1.hold"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := e.ctl.do(controlRequest{Op: "stalled", Kind: string(testport.Clock), Name: testport.WatchPhase1Hold, Count: 1}); err != nil {
			wsP1.close()
			t.Fatal(err)
		}
		p1ID, err := watchM33AwaitQueryRow(ctx, cl, "wm33.probe.q.p1", "wm33.p1.hold", "WATCH")
		if err != nil {
			wsP1.close()
			t.Fatal(err)
		}
		kwP1, err := cl.db.Control(ctx, &osmiav1.ControlRequest{Sql: fmt.Sprintf("KILL WATCH '%s'", p1ID)})
		if err != nil || kwP1.GetChanged() {
			wsP1.close()
			t.Fatalf("KILL WATCH on Phase 1 watch %s = (%v, %v), want Changed=false", p1ID, kwP1, err)
		}
		kqP1, err := cl.db.Control(ctx, &osmiav1.ControlRequest{Sql: fmt.Sprintf("KILL QUERY '%s'", p1ID)})
		if err != nil || !kqP1.GetChanged() {
			wsP1.close()
			t.Fatalf("KILL QUERY on Phase 1 watch %s = (%v, %v), want Changed=true", p1ID, kqP1, err)
		}
		p1Res, ok := waitWatchResult(wsP1, watchWaitLimit)
		if !ok {
			wsP1.close()
			t.Fatal("wsP1 did not exit after KILL QUERY")
		}
		if r, has := p1Res.end.Reason.Get(); !has || r != reasons.QueryKilled.Reason() {
			t.Fatalf("wsP1 end reason = (%q, %t), want %s", r, has, reasons.QueryKilled.Reason())
		}
		if _, err := e.ctl.do(controlRequest{Op: "fault", Kind: string(testport.Clock), Name: testport.WatchPhase1Hold, On: false}); err != nil {
			t.Fatal(err)
		}
		// Confirm Phase 1-killed watch never entered system.watches.
		swRows, err := watchM33QueryRowsMap(ctx, cl, "", "wm33.probe.ws.afterp1", "SELECT id, tag FROM system.watches")
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range swRows {
			if r["id"].GetUuidValue() == p1ID {
				t.Fatalf("Phase 1-killed watch %s leaked into system.watches", p1ID)
			}
		}

		// 3. DISK_FULL: KILL WATCH succeeds on Phase 2 and emits KillWatchDiskFullAdmitted; KILL QUERY succeeds on Phase 1.
		wsDF, err := e.openWatchStream(ctx, watchOpenReq{Client: cl, Proto: history.WatchProtocolGRPC, Tenant: tn, SQL: sqlText, Tag: "wm33.df.p2"})
		if err != nil {
			t.Fatal(err)
		}
		if fr, ok := <-wsDF.watching; !ok || fr.State != history.WatchFrameWatching {
			wo := wsDF.wait()
			t.Fatalf("wsDF expected WATCHING, got ok=%t fr=%+v err=%v", ok, fr, wo.err)
		}
		dfID, err := watchM33AwaitWatchRow(ctx, cl, "wm33.probe.ws.df", "wm33.df.p2")
		if err != nil {
			wsDF.close()
			t.Fatal(err)
		}
		stopBytes, err := readDiskWriteStopBytes(ctx, proc.addr, authID)
		if err != nil {
			wsDF.close()
			t.Fatal(err)
		}
		lowAvail := uint64(0)
		if stopBytes > 1024 {
			lowAvail = uint64(stopBytes) - 1024
		}
		kwBefore, err := m33SceneCount(e.ctl, testport.KillWatchDiskFullAdmitted)
		if err != nil {
			wsDF.close()
			t.Fatal(err)
		}
		if _, err := e.ctl.do(controlRequest{Op: "space", Name: testport.DiskSpace, Mode: "avail", AvailBytes: new(lowAvail)}); err != nil {
			wsDF.close()
			t.Fatal(err)
		}
		defer func() {
			_, _ = e.ctl.do(controlRequest{Op: "space", Name: testport.DiskSpace, Mode: "avail", AvailBytes: new(uint64(harnessDefaultAvailBytes))})
		}()
		kwDF, err := cl.db.Control(ctx, &osmiav1.ControlRequest{Sql: fmt.Sprintf("KILL WATCH '%s'", dfID)})
		if err != nil || !kwDF.GetChanged() {
			wsDF.close()
			t.Fatalf("KILL WATCH under DISK_FULL = (%v, %v), want Changed=true", kwDF, err)
		}
		dfRes, ok := waitWatchResult(wsDF, watchWaitLimit)
		if !ok {
			wsDF.close()
			t.Fatal("wsDF did not terminate after KILL WATCH under DISK_FULL")
		}
		if r, has := dfRes.end.Reason.Get(); !has || r != reasons.QueryKilled.Reason() {
			t.Fatalf("wsDF end reason = (%q, %t), want %s", r, has, reasons.QueryKilled.Reason())
		}
		if err := m33WaitScenePast(e.ctl, testport.KillWatchDiskFullAdmitted, kwBefore, nil); err != nil {
			t.Fatal(err)
		}
		// Hold a Phase 1 Watch under DISK_FULL and verify KILL QUERY terminates it with QUERY_KILLED.
		if _, err := e.ctl.do(controlRequest{Op: "fault", Kind: string(testport.Clock), Name: testport.WatchPhase1Hold, On: true}); err != nil {
			t.Fatal(err)
		}
		wsP1DF, err := e.openWatchStream(ctx, watchOpenReq{Client: cl, Proto: history.WatchProtocolGRPC, Tenant: tn, SQL: sqlText, Tag: "wm33.df.p1"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := e.ctl.do(controlRequest{Op: "stalled", Kind: string(testport.Clock), Name: testport.WatchPhase1Hold, Count: 1}); err != nil {
			wsP1DF.close()
			t.Fatal(err)
		}
		p1DFID, err := watchM33AwaitQueryRow(ctx, cl, "wm33.probe.q.p1df", "wm33.df.p1", "WATCH")
		if err != nil {
			wsP1DF.close()
			t.Fatal(err)
		}
		kqP1DF, err := cl.db.Control(ctx, &osmiav1.ControlRequest{Sql: fmt.Sprintf("KILL QUERY '%s'", p1DFID)})
		if err != nil || !kqP1DF.GetChanged() {
			wsP1DF.close()
			t.Fatalf("KILL QUERY on Phase 1 watch %s under DISK_FULL = (%v, %v), want Changed=true", p1DFID, kqP1DF, err)
		}
		p1DFRes, ok := waitWatchResult(wsP1DF, watchWaitLimit)
		if !ok {
			wsP1DF.close()
			t.Fatal("wsP1DF did not exit after KILL QUERY under DISK_FULL")
		}
		if r, has := p1DFRes.end.Reason.Get(); !has || r != reasons.QueryKilled.Reason() {
			t.Fatalf("wsP1DF end reason = (%q, %t), want %s", r, has, reasons.QueryKilled.Reason())
		}
		if _, err := e.ctl.do(controlRequest{Op: "fault", Kind: string(testport.Clock), Name: testport.WatchPhase1Hold, On: false}); err != nil {
			t.Fatal(err)
		}
		if _, err := e.ctl.do(controlRequest{Op: "space", Name: testport.DiskSpace, Mode: "avail", AvailBytes: new(uint64(harnessDefaultAvailBytes))}); err != nil {
			t.Fatal(err)
		}

		// 4. 1,000-slot saturation: system.queries, system.watches, KILL QUERY, and KILL WATCH all bypass slotgate.MaxInProgress.
		wsSat, err := e.openWatchStream(ctx, watchOpenReq{Client: cl, Proto: history.WatchProtocolGRPC, Tenant: tn, SQL: sqlText, Tag: "wm33.sat.p2"})
		if err != nil {
			t.Fatal(err)
		}
		if fr, ok := <-wsSat.watching; !ok || fr.State != history.WatchFrameWatching {
			wo := wsSat.wait()
			t.Fatalf("wsSat expected WATCHING, got ok=%t fr=%+v err=%v", ok, fr, wo.err)
		}
		satID, err := watchM33AwaitWatchRow(ctx, cl, "wm33.probe.ws.sat", "wm33.sat.p2")
		if err != nil {
			wsSat.close()
			t.Fatal(err)
		}
		bypassBefore, err := m33SceneCount(e.ctl, testport.QuerySlotBypassed)
		if err != nil {
			wsSat.close()
			t.Fatal(err)
		}
		if _, err := e.ctl.do(controlRequest{Op: "fault", Kind: string(testport.Disk), Name: testport.BatchHoldAll, On: true}); err != nil {
			wsSat.close()
			t.Fatal(err)
		}
		releaseHold := func() {
			_, _ = e.ctl.do(controlRequest{Op: "fault", Kind: string(testport.Disk), Name: testport.BatchHoldAll, On: false})
		}
		errs := make([]error, m33SlotMaxInProgress)
		holders := testworkers.Start(m33SlotMaxInProgress, func(i int) error {
			_, errs[i] = cl.db.ExecuteCatalogTx(ctx, &osmiav1.ExecuteCatalogTxRequest{
				Statements: []*osmiav1.SqlStep{{Sql: "DROP TABLE IF EXISTS wm33_no_such_table"}},
			})
			return nil
		})
		_, stallErr := e.ctl.do(controlRequest{Op: "stalled", Kind: string(testport.Disk), Name: testport.BatchHoldAll, Count: m33SlotMaxInProgress})
		var satErr error
		if stallErr == nil {
			if _, err := watchM33QueryRowsMap(ctx, cl, "", "wm33.sat.qprobe", "SELECT id, tag FROM system.queries"); err != nil {
				satErr = errors.Join(satErr, fmt.Errorf("system.queries at MaxInProgress: %w", err))
			}
			if _, err := watchM33QueryRowsMap(ctx, cl, "", "wm33.sat.wprobe", "SELECT id, tag FROM system.watches"); err != nil {
				satErr = errors.Join(satErr, fmt.Errorf("system.watches at MaxInProgress: %w", err))
			}
			if resp, err := cl.db.Control(ctx, &osmiav1.ControlRequest{Sql: fmt.Sprintf("KILL QUERY '%s'", satID)}); err != nil || resp.GetChanged() {
				satErr = errors.Join(satErr, fmt.Errorf("KILL QUERY at MaxInProgress = (%v, %w), want Changed=false", resp, err))
			}
			if resp, err := cl.db.Control(ctx, &osmiav1.ControlRequest{Sql: fmt.Sprintf("KILL WATCH '%s'", satID)}); err != nil || !resp.GetChanged() {
				satErr = errors.Join(satErr, fmt.Errorf("KILL WATCH at MaxInProgress = (%v, %w), want Changed=true", resp, err))
			}
		}
		releaseHold()
		waitErr := holders.Wait()
		if err := errors.Join(stallErr, satErr, waitErr); err != nil {
			wsSat.close()
			t.Fatal(err)
		}
		for i, he := range errs {
			if he != nil {
				wsSat.close()
				t.Fatalf("held batch %d failed: %v", i, he)
			}
		}
		satRes, ok := waitWatchResult(wsSat, watchWaitLimit)
		if !ok {
			wsSat.close()
			t.Fatal("wsSat did not terminate after KILL WATCH under saturation")
		}
		if r, has := satRes.end.Reason.Get(); !has || r != reasons.QueryKilled.Reason() {
			t.Fatalf("wsSat end reason = (%q, %t), want %s", r, has, reasons.QueryKilled.Reason())
		}
		if err := m33WaitScenePast(e.ctl, testport.QuerySlotBypassed, bypassBefore, nil); err != nil {
			t.Fatal(err)
		}
	}

	watchM33StopClean(t, proc, cl, sock)
}

func readLocalArchiveRange(bdir string) (int, backupfmt.UnixNanos, bool) {
	objs := map[string][]byte{}
	err := filepath.WalkDir(bdir, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		rel, rerr := filepath.Rel(bdir, p)
		if rerr != nil {
			return nil
		}
		rel = filepath.ToSlash(rel)
		if strings.HasPrefix(rel, ".tmp/") {
			return nil
		}
		b, rerr := os.ReadFile(p)
		if rerr != nil {
			return nil
		}
		objs[rel] = b
		return nil
	})
	if err != nil || len(objs) == 0 {
		return 0, 0, false
	}
	destOpt, findings := archive.Read(objs)
	if len(findings) > 0 {
		return 0, 0, false
	}
	dest, ok := destOpt.Get()
	if !ok {
		return 0, 0, false
	}
	snap, ok := dest.Latest().(archive.Snapshot)
	if !ok {
		return 0, 0, false
	}
	r, has := dest.Restorable().Get()
	if !has {
		return 0, 0, false
	}
	return len(snap.Shards), r.Last, true
}

func waitLocalBackupReady(t *testing.T, ctx context.Context, ctl *control, bdir string, wantShards int, minTime time.Time) {
	t.Helper()
	var (
		lastShards  int
		lastMaxHigh time.Time
		lastOK      bool
	)
	ok := procrunner.Until(15*time.Second, func() bool {
		if ctx.Err() != nil {
			return false
		}
		shards, maxHigh, ok := readLocalArchiveRange(bdir)
		lastShards = shards
		lastOK = ok
		if ok {
			lastMaxHigh = time.Unix(0, int64(maxHigh)).UTC()
			if shards >= wantShards && lastMaxHigh.After(minTime) {
				return true
			}
		}
		if ctl != nil {
			_, _ = ctl.do(controlRequest{Op: "clock", Name: testport.OsClock, Advance: time.Second.String()})
		}
		return false
	})
	if !ok {
		t.Fatalf("backup archive %s did not reach %d shard bases past %s (ok=%t shards=%d maxHigh=%s)", bdir, wantShards, minTime.Format(time.RFC3339Nano), lastOK, lastShards, lastMaxHigh.Format(time.RFC3339Nano))
	}
}

func watchM33FlushStats(t *testing.T, ctl *control) {
	t.Helper()
	stmtBefore, err := m33SceneCount(ctl, testport.StatementStatsFlushed)
	if err != nil {
		t.Fatal(err)
	}
	tenantBefore, err := m33SceneCount(ctl, testport.TenantStatsFlushed)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ctl.do(controlRequest{Op: "clock", Name: testport.OsClock, Advance: (65 * time.Second).String()}); err != nil {
		t.Fatal(err)
	}
	adv := func() error {
		_, err := ctl.do(controlRequest{Op: "clock", Name: testport.OsClock, Advance: (30 * time.Second).String()})
		return err
	}
	if err := m33WaitScenePast(ctl, testport.StatementStatsFlushed, stmtBefore, adv); err != nil {
		t.Fatal(err)
	}
	if err := m33WaitScenePast(ctl, testport.TenantStatsFlushed, tenantBefore, adv); err != nil {
		t.Fatal(err)
	}
}

// TestWatchM33Phase1StatsAcrossCrashRestoreCloneAndPurge verifies Watch Phase 1
// tag, statement_stats, and tenant_stats durability (query_count unchanged,
// execution_time_us and scan_bytes durable) across SIGKILL recovery,
// PURGE TENANT erasure, osmia restore, and osmia clone (including
// WATERMARK_INVALID on old-DBID watermarks and verbatim idempotency replay
// DB-ID re-encoding).
func TestWatchM33Phase1StatsAcrossCrashRestoreCloneAndPurge(t *testing.T) {
	NeedProcesses(t)
	ctx := t.Context()
	root := t.TempDir()
	srcDir := filepath.Join(root, "src")
	bdir := filepath.Join(root, "backup")
	if err := os.MkdirAll(bdir, 0o755); err != nil {
		t.Fatal(err)
	}
	backupURL := opt.Some("file://" + bdir)
	authSeed := opt.Some(uint64(22092))
	keepWAL := filepath.Join(root, removedWALDir)

	p0, sock0, authID, cl0 := watchM33StartServer(ctx, t, root, srcDir, keepWAL, 0, authSeed, backupURL, true, opt.Some(watchClockStart))
	hc0, err := newServerClient(p0.addr, history.EntryHTTPJSON, authID)
	if err != nil {
		watchM33StopClean(t, p0, cl0, sock0)
		t.Fatal(err)
	}
	rec := &watchRecorder{}
	e0 := newWatchFaultEnv(root, srcDir, p0, cl0, hc0, rec, authID, sqlmodel.AuthTenantLayout())

	if err := e0.execCatalog(ctx,
		"CREATE TENANT TYPE "+watchTenantType+" AS STRING",
		"CREATE TABLE "+watchTenantTable+" (tn "+watchTenantType+", id INT64, qty INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
	); err != nil {
		hc0.close()
		watchM33StopClean(t, p0, cl0, sock0)
		t.Fatal(err)
	}

	sm := shardmap.Default()
	keepTn := "wm33-keep-0"
	keepShard := sm.ShardForTenant(sqlmodel.AuthTenantLayout().Base(), keepTn)
	purgeTn := ""
	for i := range 200 {
		cand := fmt.Sprintf("wm33-purge-%d", i)
		if sm.ShardForTenant(sqlmodel.AuthTenantLayout().Base(), cand) == keepShard {
			purgeTn = cand
			break
		}
	}
	if purgeTn == "" {
		hc0.close()
		watchM33StopClean(t, p0, cl0, sock0)
		t.Fatalf("failed to find purge tenant on shard %s", keepShard)
	}

	var idempKeyBytes [16]byte
	if _, err := rand.Read(idempKeyBytes[:]); err != nil {
		hc0.close()
		watchM33StopClean(t, p0, cl0, sock0)
		t.Fatal(err)
	}
	idempKey := fmt.Sprintf("%x-%x-%x-%x-%x", idempKeyBytes[0:4], idempKeyBytes[4:6], idempKeyBytes[6:8], idempKeyBytes[8:10], idempKeyBytes[10:16])
	txReq := &osmiav1.ExecuteTxRequest{
		Tenant:         check.RequestTenant(keepTn),
		IdempotencyKey: idempKey,
		Steps:          []*osmiav1.SqlStep{{Sql: "INSERT INTO " + watchTenantTable + " (id, qty) VALUES (1, 10)"}},
	}
	txResp, err := cl0.db.ExecuteTx(ctx, txReq)
	if err != nil {
		hc0.close()
		watchM33StopClean(t, p0, cl0, sock0)
		t.Fatalf("idempotent insert: %v", err)
	}
	oldWM := txResp.GetWatermark()
	oldDec, err := history.DecodeWatchWatermark(oldWM)
	if err != nil {
		hc0.close()
		watchM33StopClean(t, p0, cl0, sock0)
		t.Fatalf("decode oldWM: %v", err)
	}
	if _, err := e0.execTx(ctx, purgeTn, "", "INSERT INTO "+watchTenantTable+" (id, qty) VALUES (1, 99)"); err != nil {
		hc0.close()
		watchM33StopClean(t, p0, cl0, sock0)
		t.Fatalf("purge tenant insert: %v", err)
	}

	// Open & immediately close Watch Phase 1 for keepTn (with distinctive tag) and purgeTn.
	// Under testport, pause keepTn inside WatchPhase1Hold and advance OsClock so
	// execution_time_us is deterministically > 0 while OsClock is frozen.
	for _, tc := range []struct {
		tn, tag     string
		advanceExec bool
	}{
		{keepTn, "wm33.stats.keep", testport.Enabled},
		{purgeTn, "wm33.stats.purge", false},
	} {
		if tc.advanceExec {
			if _, err := e0.ctl.do(controlRequest{Op: "fault", Kind: string(testport.Clock), Name: testport.WatchPhase1Hold, On: true}); err != nil {
				t.Fatal(err)
			}
		}
		ws, err := e0.openWatchStream(ctx, watchOpenReq{
			Client:   cl0,
			Proto:    history.WatchProtocolGRPC,
			Tenant:   tc.tn,
			SQL:      "SELECT id, qty FROM " + watchTenantTable + " ORDER BY id",
			Tag:      tc.tag,
			PageSize: opt.Some(uint32(1)),
		})
		if err != nil {
			if tc.advanceExec {
				_, _ = e0.ctl.do(controlRequest{Op: "fault", Kind: string(testport.Clock), Name: testport.WatchPhase1Hold, On: false})
			}
			t.Fatal(err)
		}
		if tc.advanceExec {
			_, stallErr := e0.ctl.do(controlRequest{Op: "stalled", Kind: string(testport.Clock), Name: testport.WatchPhase1Hold, Count: 1})
			var advErr error
			if stallErr == nil {
				_, advErr = e0.ctl.do(controlRequest{Op: "clock", Name: testport.OsClock, Advance: (17 * time.Millisecond).String()})
			}
			_, relErr := e0.ctl.do(controlRequest{Op: "fault", Kind: string(testport.Clock), Name: testport.WatchPhase1Hold, On: false})
			if err := errors.Join(stallErr, advErr, relErr); err != nil {
				ws.close()
				t.Fatal(err)
			}
		}
		if fr, ok := <-ws.watching; !ok || fr.State != history.WatchFrameWatching {
			wo := ws.wait()
			t.Fatalf("watch %s expected WATCHING, got ok=%t fr=%+v err=%v", tc.tag, ok, fr, wo.err)
		}
		ws.close()
	}

	var baseScan, baseExecUs uint64
	verifyStats := func(label string, cl *serverClient, wantPurgeAbsent bool) {
		t.Helper()
		ssRows, err := watchM33QueryRowsMap(ctx, cl, "", "wm33.verify.ss", "SELECT tag, execution_count, max_scan_bytes FROM system.statement_stats")
		if err != nil {
			t.Fatalf("%s system.statement_stats: %v", label, err)
		}
		var sawKeepTag bool
		for _, r := range ssRows {
			if r["tag"].GetStringValue() == "wm33.stats.keep" {
				sawKeepTag = r["execution_count"].GetUint64Value() >= 1 && r["max_scan_bytes"].GetUint64Value() > 0
			}
		}
		if !sawKeepTag {
			t.Fatalf("%s missing durable Watch Phase 1 statement_stats row for wm33.stats.keep", label)
		}
		tsRows, err := watchM33QueryRowsMap(ctx, cl, "", "wm33.verify.ts", "CROSS TENANT SELECT tenant, is_other, query_count, scan_bytes, execution_time_us FROM system.tenant_stats")
		if err != nil {
			t.Fatalf("%s system.tenant_stats: %v", label, err)
		}
		var keepQC, keepScan, keepExecUs uint64
		var sawKeep, sawPurge bool
		for _, r := range tsRows {
			if r["is_other"].GetBoolValue() {
				continue
			}
			switch r["tenant"].GetStringValue() {
			case keepTn:
				sawKeep = true
				keepQC += r["query_count"].GetUint64Value()
				keepScan += r["scan_bytes"].GetUint64Value()
				keepExecUs += r["execution_time_us"].GetUint64Value()
			case purgeTn:
				sawPurge = true
			}
		}
		if !sawKeep || keepScan == 0 {
			t.Fatalf("%s missing keepTn tenant_stats scan_bytes (sawKeep=%t keepScan=%d)", label, sawKeep, keepScan)
		}
		if keepExecUs == 0 {
			t.Fatalf("%s missing keepTn tenant_stats execution_time_us (got 0)", label)
		}
		if baseScan == 0 {
			baseScan, baseExecUs = keepScan, keepExecUs
		} else if keepScan < baseScan || keepExecUs < baseExecUs {
			t.Fatalf("%s keepTn tenant_stats regressed: scan=%d exec_us=%d, want >= (%d, %d)", label, keepScan, keepExecUs, baseScan, baseExecUs)
		}
		if keepQC != 0 {
			t.Fatalf("%s Watch Phase 1 incremented keepTn query_count=%d, want 0", label, keepQC)
		}
		if wantPurgeAbsent && sawPurge {
			t.Fatalf("%s purged tenant %s revived in system.tenant_stats", label, purgeTn)
		}
		if !wantPurgeAbsent && !sawPurge {
			t.Fatalf("%s missing pre-purge tenant %s in system.tenant_stats", label, purgeTn)
		}
	}

	if testport.Enabled {
		watchM33FlushStats(t, e0.ctl)
		verifyStats("pre_kill", cl0, false)
	}

	// SIGKILL source server and restart to verify crash recovery of flushed stats.
	hc0.close()
	cl0.close()
	_ = p0.signal(syscall.SIGKILL)
	_, killed, werr := p0.wait()
	if sock0 != nil {
		_ = sock0.close()
	}
	if werr != nil || !killed {
		t.Fatalf("life 0 SIGKILL: killed=%t err=%v", killed, werr)
	}

	p1, sock1, _, cl1 := watchM33StartServer(ctx, t, root, srcDir, keepWAL, 1, authSeed, backupURL, true, opt.Some(watchClockStart.Add(2*time.Minute)))
	if testport.Enabled {
		verifyStats("post_sigkill", cl1, false)
	}
	// Run a Watch Phase 1 on purgeTn immediately before PURGE TENANT FORCE
	// without flushing stats so pending in-memory deltas exist at purge time.
	e1 := newWatchFaultEnv(root, srcDir, p1, cl1, cl1, rec, authID, sqlmodel.AuthTenantLayout())
	wsPurgePending, err := e1.openWatchStream(ctx, watchOpenReq{
		Client:   cl1,
		Proto:    history.WatchProtocolGRPC,
		Tenant:   purgeTn,
		SQL:      "SELECT id, qty FROM " + watchTenantTable + " ORDER BY id",
		Tag:      "wm33.stats.purge.pending",
		PageSize: opt.Some(uint32(1)),
	})
	if err != nil {
		watchM33StopClean(t, p1, cl1, sock1)
		t.Fatal(err)
	}
	if fr, ok := <-wsPurgePending.watching; !ok || fr.State != history.WatchFrameWatching {
		wo := wsPurgePending.wait()
		watchM33StopClean(t, p1, cl1, sock1)
		t.Fatalf("pending purge Watch expected WATCHING, got ok=%t fr=%+v err=%v", ok, fr, wo.err)
	}
	wsPurgePending.close()
	if _, err := cl1.db.ExecuteTx(ctx, &osmiav1.ExecuteTxRequest{
		Tenant: check.RequestTenant(purgeTn),
		Steps:  []*osmiav1.SqlStep{{Sql: "PURGE TENANT FORCE"}},
	}); err != nil {
		watchM33StopClean(t, p1, cl1, sock1)
		t.Fatalf("PURGE TENANT FORCE: %v", err)
	}
	purgeDone := watchClockStart.Add(2 * time.Minute)
	if testport.Enabled {
		watchM33FlushStats(t, p1.control)
		verifyStats("post_purge", cl1, true)
		purgeDone = watchClockStart.Add(4 * time.Minute)
		if _, err := p1.control.do(controlRequest{Op: "clock", Name: testport.OsClock, Advance: (5 * time.Second).String()}); err != nil {
			watchM33StopClean(t, p1, cl1, sock1)
			t.Fatal(err)
		}
	}
	if testport.Enabled {
		waitLocalBackupReady(t, ctx, p1.control, bdir, 10, purgeDone)
	}
	watchM33StopClean(t, p1, cl1, sock1)

	verifyNewDB := func(label string, cl *serverClient) {
		t.Helper()
		if testport.Enabled {
			verifyStats(label, cl, true)
		}
		// Old-DBID watermark must fail with WATERMARK_INVALID on both Query and Watch.
		if _, _, _, err := (&watchEnv{rec: rec, grpcClient: cl, httpClient: cl}).queryWatermarkAndRowsOpts(ctx, watchReadOpts{
			Client: cl,
			Proto:  history.WatchProtocolGRPC,
			Tenant: keepTn,
			SQL:    "SELECT id, qty FROM " + watchTenantTable + " ORDER BY id",
			Tag:    "wm33.oldwm.query",
			MinWM:  oldWM,
		}); err == nil {
			t.Fatalf("%s Query(oldWM) succeeded, want WATERMARK_INVALID", label)
		} else if _, reason := watchRPCReasonAndCode(err); reason != reasons.WatermarkInvalid.Reason() {
			t.Fatalf("%s Query(oldWM) reason=%q (err=%v), want %s", label, reason, err, reasons.WatermarkInvalid.Reason())
		}
		wsOld, err := (&watchEnv{rec: rec, grpcClient: cl, httpClient: cl}).openWatchStream(ctx, watchOpenReq{
			Client:  cl,
			Proto:   history.WatchProtocolGRPC,
			Tenant:  keepTn,
			SQL:     "SELECT id, qty FROM " + watchTenantTable + " ORDER BY id",
			Tag:     "wm33.oldwm.watch",
			AfterWM: oldWM,
		})
		if err != nil {
			t.Fatalf("%s openWatchStream(oldWM): %v", label, err)
		}
		oldRes, ok := waitWatchResult(wsOld, watchWaitLimit)
		if !ok {
			wsOld.close()
			t.Fatalf("%s Watch(oldWM) did not fail", label)
		}
		if r, has := oldRes.end.Reason.Get(); !has || r != reasons.WatermarkInvalid.Reason() {
			t.Fatalf("%s Watch(oldWM) reason=(%q, %t), want %s", label, r, has, reasons.WatermarkInvalid.Reason())
		}
		// Verbatim idempotency replay must succeed and re-encode watermark under the new DatabaseID.
		reResp, err := cl.db.ExecuteTx(ctx, txReq)
		if err != nil {
			t.Fatalf("%s idempotency replay failed: %v", label, err)
		}
		reWM := reResp.GetWatermark()
		reDec, err := history.DecodeWatchWatermark(reWM)
		if err != nil {
			t.Fatalf("%s decode replayed watermark: %v", label, err)
		}
		if reDec.DatabaseID == oldDec.DatabaseID {
			t.Fatalf("%s replayed watermark kept source DatabaseID %x instead of re-encoding", label, oldDec.DatabaseID)
		}
		if reDec.LSN != oldDec.LSN {
			t.Fatalf("%s replayed watermark LSN=%d, want original %d", label, reDec.LSN, oldDec.LSN)
		}
		if _, _, _, err := (&watchEnv{rec: rec, grpcClient: cl, httpClient: cl}).queryWatermarkAndRowsOpts(ctx, watchReadOpts{
			Client: cl,
			Proto:  history.WatchProtocolGRPC,
			Tenant: keepTn,
			SQL:    "SELECT id, qty FROM " + watchTenantTable + " ORDER BY id",
			Tag:    "wm33.rewm.query",
			MinWM:  reWM,
		}); err != nil {
			t.Fatalf("%s follow-up Query(replayedWM) failed: %v", label, err)
		}
	}

	if testport.Enabled {
		// Restore from backup into a new directory.
		restoredDir := filepath.Join(root, "restored")
		if _, err := boot.Restore(ctx, boot.RestoreOptions{
			From:       "file://" + bdir,
			DataDir:    restoredDir,
			IsolateEnv: true,
			LookupEnv:  func(string) (string, bool) { return "", false },
		}); err != nil {
			t.Fatalf("boot.Restore: %v", err)
		}
		restoreKeepWAL := filepath.Join(root, "removed-wal-restored")
		pr, sockR, _, clr := watchM33StartServer(ctx, t, root, restoredDir, restoreKeepWAL, 2, authSeed, opt.None[string](), false, opt.None[time.Time]())
		verifyNewDB("restored", clr)
		watchM33StopClean(t, pr, clr, sockR)
	}

	// Offline clone from untouched srcDir into a new directory (booting with --auth writes a fresh admin-token).
	cloneDir := filepath.Join(root, "clone")
	if _, err := boot.CloneLocal(ctx, boot.CloneLocalOptions{
		FromDir: srcDir,
		DataDir: cloneDir,
	}); err != nil {
		t.Fatalf("boot.CloneLocal: %v", err)
	}
	cloneSpec := serverSpec{Args: append(serverArgs(cloneDir), "--auth")}
	pc, err := startServer(ctx, root, "wm33-clone.spec.json", cloneSpec, nil)
	if err != nil {
		t.Fatalf("startServer clone: %v", err)
	}
	if pc.addr == "" {
		_, _, _ = pc.wait()
		t.Fatalf("clone exited before server_started: stderr=%s", pc.stderr())
	}
	rawTok, err := os.ReadFile(filepath.Join(cloneDir, "admin-token"))
	if err != nil {
		_ = pc.signal(syscall.SIGKILL)
		_ = pc.waitOnly()
		t.Fatalf("read clone admin-token: %v", err)
	}
	cloneTok := fencetoken.NewBearerSecret(strings.TrimSpace(string(rawTok)))
	cloneAuth := authIdentity{token: opt.Some(cloneTok), tokenName: opt.Some("admin"), roleNames: []string{"admin"}}
	clc, err := newServerClient(pc.addr, history.EntryGRPC, cloneAuth)
	if err != nil {
		_ = pc.signal(syscall.SIGKILL)
		_ = pc.waitOnly()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		clc.close()
		if !pc.hasExited() {
			_ = pc.signal(syscall.SIGKILL)
			_ = pc.waitOnly()
		}
	})
	verifyNewDB("clone", clc)
	watchM33StopClean(t, pc, clc, nil)
}

// TestWatchM33JWTIssuerRotationAndStreamInvalidation verifies tenant-bound JWT
// Watch eviction on TOKEN ISSUER rotation with JWKS faults, EMIT ASYNC INTO +
// _caused_by Stream invalidation waking Watch(FROM <stream>) under WT-1/WT-2,
// and Watch(FROM unsettled_events(...)) returning INVALID_REQUEST with
// auth-before-watchability precedence.
func TestWatchM33JWTIssuerRotationAndStreamInvalidation(t *testing.T) {
	NeedProcesses(t)
	ctx := t.Context()
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "data")
	keepWAL := filepath.Join(dir, removedWALDir)

	k1 := jwkstest.P256().WithKID(jwksFaultKid1).WithAlg("ES256")
	srv, err := startJWKSFake(k1.PublicJWK())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = srv.Close() }()

	proc, sock, authID, cl := watchM33StartServer(ctx, t, dir, dataDir, keepWAL, 0, opt.Some(uint64(22093)), opt.None[string](), true, opt.Some(watchClockStart))
	hc, err := newServerClient(proc.addr, history.EntryHTTPJSON, authID)
	if err != nil {
		watchM33StopClean(t, proc, cl, sock)
		t.Fatal(err)
	}
	defer hc.close()

	rec := &watchRecorder{}
	e := newWatchFaultEnv(dir, dataDir, proc, cl, hc, rec, authID, sqlmodel.AuthTenantLayout())
	const (
		tn         = "wm33-jwt-t0"
		trigStream = "w_trig"
		trigCons   = "w_trig_c"
		issName    = "iss_wm34"
		issClaim   = "https://wm34.example/iss"
	)
	if err := e.execCatalog(ctx,
		"CREATE TENANT TYPE "+watchTenantType+" AS STRING",
		"CREATE TABLE "+watchTenantTable+" (tn "+watchTenantType+", id INT64, qty INT64, PRIMARY KEY (id)) TENANT KEY (tn)",
		"CREATE STREAM "+trigStream+" (tn "+watchTenantType+", kind STRING) TENANT KEY (tn)",
		"CREATE CONSUMER "+trigCons+" ON "+trigStream,
		"CREATE STREAM "+watchStreamName+" (tn "+watchTenantType+", type STRING, payload BYTES) TENANT KEY (tn)",
		"CREATE CONSUMER "+watchConsumerName+" ON "+watchStreamName,
		"CREATE ROLE "+jwksFaultRole,
		"GRANT SELECT ON TABLE public."+watchTenantTable+" TO "+jwksFaultRole,
		"CREATE ROLE wm33_no_ce_role",
		"GRANT ANY TENANT ON TENANT TYPE "+watchTenantType+" TO wm33_no_ce_role",
		fmt.Sprintf("CREATE TOKEN ISSUER %s FOR '%s' SET jwks_url = '%s', audience = '%s', roles = ARRAY['%s'], role_claim = '%s', tenant_type = '%s', tenant_claim = '%s'",
			issName, issClaim, srv.URL(), jwksFaultAudV1, jwksFaultRole, jwksFaultRoleClaim, watchTenantType, jwksFaultTenantClm),
	); err != nil {
		watchM33StopClean(t, proc, cl, sock)
		t.Fatalf("setup catalog: %v", err)
	}
	if _, err := e.execTx(ctx, tn, "", "INSERT INTO "+watchTenantTable+" (id, qty) VALUES (1, 10)"); err != nil {
		watchM33StopClean(t, proc, cl, sock)
		t.Fatal(err)
	}
	if err := awaitIssuerFetchStat(ctx, cl, issName, false, true); err != nil {
		watchM33StopClean(t, proc, cl, sock)
		t.Fatal(err)
	}

	// 1. Tenant-bound JWT Watch + JWKS 503 fault + ALTER TOKEN ISSUER rotation.
	rawJWT, err := jwkstest.MintJWT(k1, "ES256", opt.Some(jwksFaultKid1), map[string]any{
		"iss":              issClaim,
		"aud":              jwksFaultAudV1,
		"sub":              "wm33-sub",
		"exp":              watchClockStart.Add(2 * time.Hour).Unix(),
		jwksFaultRoleClaim: []string{jwksFaultRole},
		jwksFaultTenantClm: tn,
	})
	if err != nil {
		watchM33StopClean(t, proc, cl, sock)
		t.Fatal(err)
	}
	jwtClient, err := newServerClient(proc.addr, history.EntryGRPC, authIdentity{
		token: opt.Some(fencetoken.NewBearerSecret(rawJWT)),
	})
	if err != nil {
		watchM33StopClean(t, proc, cl, sock)
		t.Fatal(err)
	}
	defer jwtClient.close()

	wsJWT, err := e.openWatchStream(ctx, watchOpenReq{
		Client: jwtClient,
		Proto:  history.WatchProtocolGRPC,
		Tenant: tn,
		SQL:    "SELECT id, qty FROM " + watchTenantTable + " ORDER BY id",
		Tag:    "wm33.jwt.watch",
	})
	if err != nil {
		watchM33StopClean(t, proc, cl, sock)
		t.Fatal(err)
	}
	if fr, ok := <-wsJWT.watching; !ok || fr.State != history.WatchFrameWatching {
		wo := wsJWT.wait()
		watchM33StopClean(t, proc, cl, sock)
		t.Fatalf("wsJWT expected WATCHING, got ok=%t fr=%+v err=%v", ok, fr, wo.err)
	}
	// Inject JWKS 503; under testport advance past the refresh interval so a
	// failing refresh actually runs and verify cached keys keep verifying.
	srv.SetFault(jwkstest.Status(503))
	var beforeJWKSFaultScene uint64
	if testport.Enabled {
		beforeFaults := srv.WitnessedFaults()
		var serr error
		beforeJWKSFaultScene, serr = m33SceneCount(e.ctl, testport.JWTVerifiedUnderJWKSFailure)
		if serr != nil {
			wsJWT.close()
			t.Fatal(serr)
		}
		if _, err := e.ctl.do(controlRequest{Op: "clock", Name: testport.OsClock, Advance: jwksFaultRefreshGap.String()}); err != nil {
			wsJWT.close()
			t.Fatal(err)
		}
		if err := waitServerCounter(ctx, "wm33 jwks 503 witnessed", srv.WitnessedFaults, beforeFaults); err != nil {
			wsJWT.close()
			t.Fatal(err)
		}
		if err := awaitIssuerFetchStat(ctx, cl, issName, true, true); err != nil {
			wsJWT.close()
			t.Fatal(err)
		}
	}
	wsJWT2, err := e.openWatchStream(ctx, watchOpenReq{
		Client: jwtClient,
		Proto:  history.WatchProtocolGRPC,
		Tenant: tn,
		SQL:    "SELECT id, qty FROM " + watchTenantTable + " ORDER BY id",
		Tag:    "wm33.jwt.cached",
	})
	if err != nil {
		wsJWT.close()
		t.Fatal(err)
	}
	if fr, ok := <-wsJWT2.watching; !ok || fr.State != history.WatchFrameWatching {
		wo := wsJWT2.wait()
		wsJWT.close()
		t.Fatalf("wsJWT2 under cached JWKS 503 expected WATCHING, got ok=%t fr=%+v err=%v", ok, fr, wo.err)
	}
	if testport.Enabled {
		if err := m33WaitScenePast(e.ctl, testport.JWTVerifiedUnderJWKSFailure, beforeJWKSFaultScene, nil); err != nil {
			wsJWT2.close()
			wsJWT.close()
			t.Fatal(err)
		}
	}
	wsJWT2.close()

	// Rotate audience via ALTER TOKEN ISSUER; active Watch must terminate UNAUTHENTICATED with zero CHANGED frames.
	if err := e.execCatalog(ctx, "ALTER TOKEN ISSUER "+issName+" SET audience = '"+jwksFaultAudV2+"'"); err != nil {
		wsJWT.close()
		watchM33StopClean(t, proc, cl, sock)
		t.Fatal(err)
	}
	if _, err := e.execTx(ctx, tn, "", "UPDATE "+watchTenantTable+" SET qty = 77 WHERE id = 1"); err != nil {
		wsJWT.close()
		watchM33StopClean(t, proc, cl, sock)
		t.Fatal(err)
	}
	jwtRes, ok := waitWatchResult(wsJWT, watchWaitLimit)
	if !ok {
		wsJWT.close()
		watchM33StopClean(t, proc, cl, sock)
		t.Fatal("wsJWT did not terminate after ALTER TOKEN ISSUER rotation")
	}
	if c, has := jwtRes.end.Code.Get(); !has || c != "unauthenticated" {
		watchM33StopClean(t, proc, cl, sock)
		t.Fatalf("wsJWT end code = (%q, %t) reason=%+v err=%v, want unauthenticated", c, has, jwtRes.end.Reason, jwtRes.err)
	}
	for _, fr := range jwtRes.frames {
		if fr.State == history.WatchFrameChanged {
			watchM33StopClean(t, proc, cl, sock)
			t.Fatalf("wsJWT delivered CHANGED frame after issuer rotation: %+v", fr)
		}
	}

	// 2. _caused_by / EMIT ASYNC INTO Stream invalidation wakes Watch(FROM w_events) under WT-1/WT-2.
	streamSQL := "SELECT _event_id, _seq, _emitted_at, type, payload FROM " + watchStreamName + " ORDER BY _seq ASC"
	wmS0, _, _, err := e.queryWatermarkAndRows(ctx, history.WatchProtocolGRPC, tn, streamSQL, "wm33.stream.base", "", opt.None[int]())
	if err != nil {
		watchM33StopClean(t, proc, cl, sock)
		t.Fatal(err)
	}
	wsStream, err := e.openWatchStream(ctx, watchOpenReq{
		Client:  cl,
		Proto:   history.WatchProtocolGRPC,
		Tenant:  tn,
		SQL:     streamSQL,
		Tag:     "wm33.stream.watch",
		AfterWM: wmS0,
	})
	if err != nil {
		watchM33StopClean(t, proc, cl, sock)
		t.Fatal(err)
	}
	if fr, ok := <-wsStream.watching; !ok || fr.State != history.WatchFrameWatching {
		wo := wsStream.wait()
		watchM33StopClean(t, proc, cl, sock)
		t.Fatalf("wsStream expected WATCHING, got ok=%t fr=%+v err=%v", ok, fr, wo.err)
	}
	emitResp, err := e.execTx(ctx, tn, "", "EMIT INTO "+trigStream+" (kind) VALUES ('seed') RETURNING _event_id")
	if err != nil {
		wsStream.close()
		watchM33StopClean(t, proc, cl, sock)
		t.Fatal(err)
	}
	seedEventID := emitResp.GetResults()[0].GetRows().GetRows()[0].GetValues()[0].GetUuidValue()
	cst, err := cl.db.Consume(ctx)
	if err != nil {
		wsStream.close()
		watchM33StopClean(t, proc, cl, sock)
		t.Fatal(err)
	}
	if err := cst.Send(&osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Init{Init: &osmiav1.SubscribeInit{Target: trigCons}}}); err != nil {
		_ = cst.Close()
		wsStream.close()
		watchM33StopClean(t, proc, cl, sock)
		t.Fatal(err)
	}
	if err := cst.Send(&osmiav1.ConsumeRequest{Action: &osmiav1.ConsumeRequest_Credit{Credit: &osmiav1.PullCredit{Count: 1}}}); err != nil {
		_ = cst.Close()
		wsStream.close()
		watchM33StopClean(t, proc, cl, sock)
		t.Fatal(err)
	}
	var rcpt string
	for {
		msg, rerr := cst.Receive()
		if rerr != nil {
			_ = cst.Close()
			wsStream.close()
			watchM33StopClean(t, proc, cl, sock)
			t.Fatalf("consume seed event: %v", rerr)
		}
		if dm := msg.GetMessage(); dm != nil {
			rcpt = dm.GetReceipt()
			break
		}
	}
	_ = cst.Close()
	if _, err := cl.db.ExecuteTx(ctx, &osmiav1.ExecuteTxRequest{
		Tenant: check.RequestTenant(tn),
		Steps: []*osmiav1.SqlStep{
			{Sql: "ACK ON " + trigCons + " $p1", Params: map[string]*osmiav1.Value{"p1": {Kind: &osmiav1.Value_StringValue{StringValue: rcpt}}}},
			{Sql: "EMIT ASYNC INTO " + watchStreamName + " (tn, type, payload) VALUES ($tn, 'async_ev', X'01')", Params: map[string]*osmiav1.Value{"tn": {Kind: &osmiav1.Value_StringValue{StringValue: tn}}}},
		},
	}); err != nil {
		wsStream.close()
		watchM33StopClean(t, proc, cl, sock)
		t.Fatalf("ACK + EMIT ASYNC INTO: %v", err)
	}
	streamRes, ok := waitWatchResult(wsStream, 5*time.Second)
	if !ok || streamRes.err != nil || len(streamRes.frames) == 0 || streamRes.frames[len(streamRes.frames)-1].State != history.WatchFrameChanged {
		wsStream.close()
		watchM33StopClean(t, proc, cl, sock)
		t.Fatalf("wsStream did not receive CHANGED from EMIT ASYNC INTO (ok=%t frames=%+v err=%v)", ok, streamRes.frames, streamRes.err)
	}
	streamChangedWM, _ := streamRes.frames[len(streamRes.frames)-1].WatermarkRaw.Get()
	followWM, followRows, rid, err := e.queryWatermarkAndRowsOpts(ctx, watchReadOpts{
		Client:        cl,
		Proto:         history.WatchProtocolGRPC,
		Tenant:        tn,
		SQL:           streamSQL,
		Tag:           "wm33.stream.follow",
		MinWM:         streamChangedWM,
		SourceWatchID: opt.Some(streamRes.watchID),
	})
	if err != nil {
		watchM33StopClean(t, proc, cl, sock)
		t.Fatal(err)
	}
	followDec, err := history.DecodeWatchWatermark(followWM)
	if err != nil {
		watchM33StopClean(t, proc, cl, sock)
		t.Fatal(err)
	}
	cbRows, err := watchM33QueryRowsMap(ctx, cl, tn, "wm33.stream.causedby", "SELECT _caused_by FROM "+watchStreamName+" ORDER BY _seq ASC")
	if err != nil {
		watchM33StopClean(t, proc, cl, sock)
		t.Fatal(err)
	}
	if len(cbRows) == 0 || !strings.Contains(fmt.Sprint(cbRows[0]["_caused_by"]), seedEventID) {
		watchM33StopClean(t, proc, cl, sock)
		t.Fatalf("delivered async event _caused_by = %+v, want to contain %s", cbRows, seedEventID)
	}

	// 3. Watch(FROM unsettled_events(...)) returns INVALID_REQUEST with auth-before-watchability precedence.
	ueSQL := "SELECT _event_id FROM unsettled_events(" + watchConsumerName + ")"
	checkUERefused := func(label string, caller *serverClient, wantCode, wantReason string) {
		t.Helper()
		st, err := caller.db.Watch(ctx, &osmiav1.WatchRequest{
			Tenant: check.RequestTenant(tn),
			Tag:    "wm33.ue." + label,
			Sql:    ueSQL,
		})
		if err == nil {
			_, err = st.Receive()
			_ = st.Close()
		}
		if err == nil {
			t.Fatalf("%s Watch(unsettled_events) succeeded, want code=%s reason=%s", label, wantCode, wantReason)
		}
		gotCode, gotReason := watchRPCReasonAndCode(err)
		if wantReason != "" && gotReason != wantReason {
			t.Fatalf("%s Watch(unsettled_events) reason=%q code=%q (err=%v), want reason=%s", label, gotReason, gotCode, err, wantReason)
		}
		if wantReason == "" && gotCode != wantCode {
			t.Fatalf("%s Watch(unsettled_events) code=%q reason=%q (err=%v), want code=%s", label, gotCode, gotReason, err, wantCode)
		}
	}
	checkUERefused("admin", cl, "invalid_argument", reasons.InvalidRequest.Reason())

	unauthClient, err := newServerClient(proc.addr, history.EntryGRPC, authIdentity{})
	if err != nil {
		watchM33StopClean(t, proc, cl, sock)
		t.Fatal(err)
	}
	defer unauthClient.close()
	checkUERefused("unauth", unauthClient, "unauthenticated", "")

	noPrivTok, noPrivHex, err := newWatchStaticToken()
	if err != nil {
		watchM33StopClean(t, proc, cl, sock)
		t.Fatal(err)
	}
	if err := e.execCatalog(ctx, "CREATE TOKEN wm33_no_ce_tok SET role = 'wm33_no_ce_role', sha256 = '"+noPrivHex+"'"); err != nil {
		watchM33StopClean(t, proc, cl, sock)
		t.Fatal(err)
	}
	noPrivClient, err := newServerClient(proc.addr, history.EntryGRPC, authIdentity{
		token: opt.Some(noPrivTok), tokenName: opt.Some("wm33_no_ce_tok"), roleNames: []string{"wm33_no_ce_role"},
	})
	if err != nil {
		watchM33StopClean(t, proc, cl, sock)
		t.Fatal(err)
	}
	defer noPrivClient.close()
	checkUERefused("nopriv", noPrivClient, "permission_denied", "")

	watchM33StopClean(t, proc, cl, sock)

	mr, err := readMultiCommits(ctx, filepath.Join(dataDir, serverWALDir), keepWAL, filepath.Join(dir, "readback"))
	if err != nil {
		t.Fatal(err)
	}
	vs, scenes, err := check.CheckWatch(watchcheck.Input{
		ShardMap:     e.sm,
		TenantLayout: e.layout,
		RawFrames:    mr.frames,
		WatchRecords: rec.snapshot(),
		CausalStates: []watchcheck.CausalReadState{{
			ReadID:         rid,
			ShardID:        e.sm.ShardForTenant(followDec.TenantTypeID, tn),
			ObservedLSN:    followDec.LSN,
			ObservedRefLSN: followDec.RefLSN,
			ObservedCatVer: followDec.CatalogVersion,
			ObservedEpoch:  followDec.ShardMapEpoch,
			ObservedRows:   followRows,
		}},
	}, opt.None[fencecheck.WatchInput]())
	if err != nil {
		t.Fatalf("check.CheckWatch: %v", err)
	}
	if len(vs) != 0 {
		t.Fatalf("CheckWatch violations = %+v", vs)
	}
	if scenes[watchcheck.SceneCausalReadChecked] == 0 {
		t.Fatalf("expected SceneCausalReadChecked > 0, got %+v", scenes)
	}
}
