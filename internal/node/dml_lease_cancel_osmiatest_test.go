//go:build osmiatest

package node

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

type dmlCancelHarness struct {
	n      *Node
	lead   *queryprocessor.Processor
	gateFS *walSyncGateFS
	logBuf *lockedBuffer
}

func openDMLLeaseCancelNode(t *testing.T) *dmlCancelHarness {
	t.Helper()
	var logBuf lockedBuffer
	gateFS := newWALSyncGateFS()
	h, _, codes := testHalter()
	n, err := Open(withExecutor(t, Options{
		FS:     gateFS,
		Dir:    "/data",
		Clock:  clock.Real{},
		Stop:   h.Stop,
		Logger: logging.New(&logBuf, slog.LevelInfo),
	}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		testport.SetFault(testport.Disk, testport.DMLJobRegisterHold, false)
		n.hooks.beforeApply.Store(nil)
		if cerr := n.Close(context.Background(), true); cerr != nil {
			t.Errorf("close node: %v", cerr)
		}
		if len(*codes) != 0 {
			t.Errorf("unexpected exit codes: %v", *codes)
		}
	})
	lead, err := n.Lead(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lead.Control(t.Context(), "PAUSE BACKGROUND", nil, internalcap.MintLoopbackControl()); err != nil {
		t.Fatal(err)
	}
	if err := n.syncer.SyncAllTo(t.Context(), n.meta.catalogVersion()); err != nil {
		t.Fatal(err)
	}
	synctest.Wait()
	return &dmlCancelHarness{
		n:      n,
		lead:   lead,
		gateFS: gateFS,
		logBuf: &logBuf,
	}
}

func sleepVirtual(d time.Duration) {
	tm := clock.NewTimer(clock.Real{}, d)
	<-tm.C()
	tm.Stop()
}

func waitDMLHoldStalled(t *testing.T) {
	t.Helper()
	for range 1000 {
		synctest.Wait()
		if testport.Stalled(testport.Disk, testport.DMLJobRegisterHold) == 1 {
			return
		}
		sleepVirtual(time.Millisecond)
	}
	t.Fatalf("DMLJobRegisterHold did not stall (got %d)", testport.Stalled(testport.Disk, testport.DMLJobRegisterHold))
}

func countJobLogEvents(logs, jobID string) (audits, running int) {
	for line := range strings.SplitSeq(logs, "\n") {
		if line == "" {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			continue
		}
		if rec["job_id"] != jobID {
			continue
		}
		if rec["event"] == "audit" {
			audits++
		}
		if rec["event"] == "job_state_changed" && rec["state"] == "RUNNING" {
			running++
		}
	}
	return audits, running
}

func assertDropAndCrossRefused(t *testing.T, lead *queryprocessor.Processor, tables []string, checkCross bool) {
	t.Helper()
	for _, tbl := range tables {
		_, _, err := lead.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
			{SQL: "DROP TABLE " + tbl},
		}, nil, nil)
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != reasons.JobInProgress {
			t.Fatalf("DROP TABLE %s without CASCADE = %v, want JOB_IN_PROGRESS", tbl, err)
		}
		if checkCross {
			_, _, cerr := lead.StartJob(t.Context(), queryprocessor.StartJobRequest{
				SQL: "START JOB CROSS TENANT UPDATE " + tbl + " SET v = v + 1",
				Cap: internalcap.MintLoopbackJob(),
			}, nil)
			cde, cok := errors.AsType[*dberr.Error](cerr)
			if !cok || cde.Reason() != reasons.JobInProgress {
				t.Fatalf("START JOB CROSS TENANT on %s = %v, want JOB_IN_PROGRESS", tbl, cerr)
			}
		}
	}
}

func countActiveDMLJobs(t *testing.T, sh *shardUnit) int {
	t.Helper()
	v, err := sh.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	count := 0
	if err := v.Scan(keys.ActiveDmlJob.Tag(), keys.ActiveDmlJob.End(), func(_, _ []byte) error {
		count++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return count
}

type dmlCancelCase struct {
	name       string
	waitStage  string // "commit" or "apply"
	endMode    string // "cancel" or "deadline"
	sql        string
	global     bool
	tableNames []string
	checkCross bool
}

func runDMLLeaseCancelCase(t *testing.T, tc dmlCancelCase) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		e := openDMLLeaseCancelNode(t)
		var tn tenant.Key
		var targetSh *shardUnit
		if tc.global {
			if _, _, err := e.lead.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
				{SQL: "CREATE TABLE g_src (id INT64, v INT64, PRIMARY KEY (id))"},
				{SQL: "CREATE TABLE g_dst (id INT64, v INT64, PRIMARY KEY (id))"},
			}, nil, nil); err != nil {
				t.Fatal(err)
			}
			if err := e.n.syncer.SyncAllTo(t.Context(), e.n.meta.catalogVersion()); err != nil {
				t.Fatal(err)
			}
			targetSh = e.n.global
		} else {
			if _, _, err := e.lead.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
				{SQL: "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"},
				{SQL: "CREATE TABLE t_src (id INT64, tn tk_string, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"},
				{SQL: "CREATE TABLE t_dst (id INT64, tn tk_string, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"},
			}, nil, nil); err != nil {
				t.Fatal(err)
			}
			if err := e.n.syncer.SyncAllTo(t.Context(), e.n.meta.catalogVersion()); err != nil {
				t.Fatal(err)
			}
			typeID := ids.TenantTypeID(seedNodeTableID(t, e.n, "tk_string"))
			var terr error
			tn, terr = tenant.Parse(typeID, "t1", "the tenant ID")
			if terr != nil {
				t.Fatal(terr)
			}
			shRef, err := e.n.router.ShardForTenant(typeID, "t1")
			if err != nil {
				t.Fatal(err)
			}
			targetSh = e.n.byID[shRef.ID()]
		}

		tableIDs := make([]ids.ObjectID, len(tc.tableNames))
		for i, name := range tc.tableNames {
			tableIDs[i] = seedNodeTableID(t, e.n, name)
		}

		synctest.Wait()

		// Arm DMLJobRegisterHold so all slot leases are persisted on Meta before
		// the Data Shard commit begins.
		testport.SetFault(testport.Disk, testport.DMLJobRegisterHold, true)

		var (
			capturedMu sync.Mutex
			origJobID  string
		)
		keyName := "idem-" + tc.name
		keyHash := sha256.Sum256([]byte(tc.sql))
		makeIdem := func(replayFn func([]byte) error) *queryprocessor.Idempotency {
			return &queryprocessor.Idempotency{
				Key:  keyName,
				TTL:  time.Hour,
				Hash: keyHash,
				Response: func() ([]byte, error) {
					capturedMu.Lock()
					defer capturedMu.Unlock()
					return []byte(origJobID), nil
				},
				Replay: replayFn,
			}
		}

		var (
			startCtx context.Context
			cancel   context.CancelFunc
		)
		if tc.endMode == "cancel" {
			startCtx, cancel = context.WithCancel(t.Context())
		} else {
			startCtx, cancel = context.WithTimeout(t.Context(), 500*time.Millisecond)
		}
		defer cancel()

		preLSN := targetSh.log.CommittedLSN()
		startWorker := testworkers.Start(1, func(int) error {
			_, _, err := e.lead.StartJob(startCtx, queryprocessor.StartJobRequest{
				Tenant: tc.tenantOrZero(tn),
				SQL:    tc.sql,
				Key:    makeIdem(nil),
				Cap:    internalcap.MintLoopbackJob(),
				SetResult: func(id string) {
					capturedMu.Lock()
					origJobID = id
					capturedMu.Unlock()
				},
			}, nil)
			return err
		})

		waitDMLHoldStalled(t)

		// Capture non-zero lease epochs on Meta before releasing the hold.
		epochsBefore := make([]ids.LeaseEpoch, len(tableIDs))
		for i, tid := range tableIDs {
			ep := seedNodeStoredLease(t, e.n, tid, targetSh.id)
			if ep == 0 {
				testport.SetFault(testport.Disk, testport.DMLJobRegisterHold, false)
				cancel()
				_ = startWorker.Wait()
				t.Fatalf("table %s (%d) had zero lease epoch under DMLJobRegisterHold", tc.tableNames[i], tid)
			}
			epochsBefore[i] = ep
		}

		var (
			releaseSync  = func() {}
			releaseApply = func() {}
		)
		if tc.waitStage == "commit" {
			var hit <-chan struct{}
			hit, releaseSync = e.gateFS.arm()
			defer releaseSync()
			testport.SetFault(testport.Disk, testport.DMLJobRegisterHold, false)
			<-hit
		} else {
			applyEntered := make(chan struct{})
			applyReleaseCh := make(chan struct{})
			var once atomic.Bool
			var relOnce sync.Once
			releaseApply = func() { relOnce.Do(func() { close(applyReleaseCh) }) }
			defer releaseApply()
			hook := func(sh *shardUnit, lsn logentry.LSN) {
				if sh != targetSh || lsn <= preLSN {
					return
				}
				if once.CompareAndSwap(false, true) {
					close(applyEntered)
					<-applyReleaseCh
				}
			}
			synctest.Wait()
			e.n.hooks.beforeApply.Store(&hook)
			defer e.n.hooks.beforeApply.Store(nil)
			testport.SetFault(testport.Disk, testport.DMLJobRegisterHold, false)
			<-applyEntered
			// Wait until StartJob has entered apply wait; logs are emitted once the
			// apply wait returns (immediately on cancel, still while apply is held).
			synctest.Wait()
		}

		if tc.endMode == "cancel" {
			cancel()
		} else {
			sleepVirtual(time.Second)
		}
		err := startWorker.Wait()
		if tc.endMode == "cancel" {
			if !errors.Is(err, context.Canceled) {
				releaseSync()
				releaseApply()
				t.Fatalf("StartJob(%s/%s) err = %v, want context.Canceled", tc.waitStage, tc.endMode, err)
			}
		} else if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
			releaseSync()
			releaseApply()
			t.Fatalf("StartJob(%s/%s) err = %v, want DeadlineExceeded or Canceled", tc.waitStage, tc.endMode, err)
		}

		// Distinguish committed apply-cancel from Unknown while the entry is still held.
		capturedMu.Lock()
		jidWhileHeld := origJobID
		capturedMu.Unlock()
		audHeld, runHeld := countJobLogEvents(e.logBuf.String(), jidWhileHeld)
		if tc.waitStage == "apply" {
			if audHeld != 1 || runHeld != 1 {
				releaseSync()
				releaseApply()
				t.Fatalf("apply-wait cancel while apply still held: audit=%d running=%d for job %s, want 1/1:\n%s", audHeld, runHeld, jidWhileHeld, e.logBuf.String())
			}
		} else {
			if audHeld != 0 || runHeld != 0 {
				releaseSync()
				releaseApply()
				t.Fatalf("commit-wait cancel while sync still held: audit=%d running=%d for job %s, want 0/0:\n%s", audHeld, runHeld, jidWhileHeld, e.logBuf.String())
			}
		}

		// Verify leases remain intact with the exact same non-zero epochs BEFORE releasing sync/apply.
		for i, tid := range tableIDs {
			if got := seedNodeStoredLease(t, e.n, tid, targetSh.id); got != epochsBefore[i] {
				releaseSync()
				releaseApply()
				t.Fatalf("before release: table %s lease epoch = %d, want unchanged %d", tc.tableNames[i], got, epochsBefore[i])
			}
		}

		releaseSync()
		releaseApply()
		synctest.Wait()
		if err := e.n.waitShardAppliedLSN(t.Context(), targetSh, targetSh.log.CommittedLSN()); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()

		// Verify leases remain intact with the exact same non-zero epochs AFTER sync/apply completes.
		for i, tid := range tableIDs {
			if got := seedNodeStoredLease(t, e.n, tid, targetSh.id); got != epochsBefore[i] {
				t.Fatalf("after release: table %s lease epoch = %d, want unchanged %d", tc.tableNames[i], got, epochsBefore[i])
			}
		}

		// Scenario 6: Idempotency replay BEFORE any foreground repair runs.
		capturedMu.Lock()
		wantJobID := origJobID
		capturedMu.Unlock()
		if wantJobID == "" {
			t.Fatal("SetResult never captured original job_id")
		}
		var replayedBytes []byte
		resReplay, _, rerr := e.lead.StartJob(t.Context(), queryprocessor.StartJobRequest{
			Tenant: tc.tenantOrZero(tn),
			SQL:    tc.sql,
			Key: makeIdem(func(b []byte) error {
				replayedBytes = append([]byte(nil), b...)
				return nil
			}),
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if rerr != nil {
			t.Fatalf("idempotency replay StartJob err = %v", rerr)
		}
		if !resReplay.Replayed || string(replayedBytes) != wantJobID {
			t.Fatalf("idempotency replay = (Replayed=%t bytes=%q), want (true, %q)", resReplay.Replayed, replayedBytes, wantJobID)
		}
		for i, tid := range tableIDs {
			if got := seedNodeStoredLease(t, e.n, tid, targetSh.id); got != epochsBefore[i] {
				t.Fatalf("after replay: table %s lease epoch = %d, want unchanged %d", tc.tableNames[i], got, epochsBefore[i])
			}
		}

		// Scenario 7: Exact 1 audit and 1 job_state_changed(RUNNING) line.
		if aud, run := countJobLogEvents(e.logBuf.String(), wantJobID); aud != 1 || run != 1 {
			t.Fatalf("final logs for job %s: audit=%d running=%d, want 1/1:\n%s", wantJobID, aud, run, e.logBuf.String())
		}

		// Scenarios 1, 2, 4, 5: DROP TABLE without CASCADE and START JOB CROSS TENANT fail with JOB_IN_PROGRESS.
		assertDropAndCrossRefused(t, e.lead, tc.tableNames, tc.checkCross)
	})
}

func (tc dmlCancelCase) tenantOrZero(tn tenant.Key) tenant.Key {
	if tc.global {
		return tenant.Key{}
	}
	return tn
}

func TestStartDMLJobCancelAndDeadlinePreserveTableLease(t *testing.T) {
	cases := []dmlCancelCase{
		// Scenario 1: tenant table, wait for commit
		{
			name:       "tenant_update_commit_cancel",
			waitStage:  "commit",
			endMode:    "cancel",
			sql:        "START JOB UPDATE t_dst SET v = 1",
			tableNames: []string{"t_dst"},
			checkCross: true,
		},
		{
			name:       "tenant_update_commit_deadline",
			waitStage:  "commit",
			endMode:    "deadline",
			sql:        "START JOB UPDATE t_dst SET v = 1",
			tableNames: []string{"t_dst"},
			checkCross: true,
		},
		// Scenario 2: tenant table, wait for apply
		{
			name:       "tenant_update_apply_cancel",
			waitStage:  "apply",
			endMode:    "cancel",
			sql:        "START JOB UPDATE t_dst SET v = 1",
			tableNames: []string{"t_dst"},
			checkCross: true,
		},
		{
			name:       "tenant_update_apply_deadline",
			waitStage:  "apply",
			endMode:    "deadline",
			sql:        "START JOB UPDATE t_dst SET v = 1",
			tableNames: []string{"t_dst"},
			checkCross: true,
		},
		// Scenario 4: INSERT ... SELECT (both source and target protected)
		{
			name:       "insert_select_commit_cancel",
			waitStage:  "commit",
			endMode:    "cancel",
			sql:        "START JOB INSERT INTO t_dst (id, v) SELECT id, v FROM t_src",
			tableNames: []string{"t_src", "t_dst"},
			checkCross: true,
		},
		{
			name:       "insert_select_commit_deadline",
			waitStage:  "commit",
			endMode:    "deadline",
			sql:        "START JOB INSERT INTO t_dst (id, v) SELECT id, v FROM t_src",
			tableNames: []string{"t_src", "t_dst"},
			checkCross: true,
		},
		{
			name:       "insert_select_apply_cancel",
			waitStage:  "apply",
			endMode:    "cancel",
			sql:        "START JOB INSERT INTO t_dst (id, v) SELECT id, v FROM t_src",
			tableNames: []string{"t_src", "t_dst"},
			checkCross: true,
		},
		{
			name:       "insert_select_apply_deadline",
			waitStage:  "apply",
			endMode:    "deadline",
			sql:        "START JOB INSERT INTO t_dst (id, v) SELECT id, v FROM t_src",
			tableNames: []string{"t_src", "t_dst"},
			checkCross: true,
		},
		// Scenario 5: Global Shard job without tenant
		{
			name:       "global_commit_cancel",
			waitStage:  "commit",
			endMode:    "cancel",
			sql:        "START JOB UPDATE g_dst SET v = 1",
			global:     true,
			tableNames: []string{"g_dst"},
			checkCross: false,
		},
		{
			name:       "global_commit_deadline",
			waitStage:  "commit",
			endMode:    "deadline",
			sql:        "START JOB UPDATE g_dst SET v = 1",
			global:     true,
			tableNames: []string{"g_dst"},
			checkCross: false,
		},
		{
			name:       "global_apply_cancel",
			waitStage:  "apply",
			endMode:    "cancel",
			sql:        "START JOB UPDATE g_dst SET v = 1",
			global:     true,
			tableNames: []string{"g_dst"},
			checkCross: false,
		},
		{
			name:       "global_apply_deadline",
			waitStage:  "apply",
			endMode:    "deadline",
			sql:        "START JOB UPDATE g_dst SET v = 1",
			global:     true,
			tableNames: []string{"g_dst"},
			checkCross: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			runDMLLeaseCancelCase(t, tc)
		})
	}
}

// Scenario 3: cancel before the entry is sent releases the lease and creates no job.
func TestStartDMLJobCancelBeforeSendReleasesLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := openDMLLeaseCancelNode(t)
		if _, _, err := e.lead.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
			{SQL: "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"},
			{SQL: "CREATE TABLE cbs_t (id INT64, tn tk_string, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"},
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
		if err := e.n.syncer.SyncAllTo(t.Context(), e.n.meta.catalogVersion()); err != nil {
			t.Fatal(err)
		}
		typeID := ids.TenantTypeID(seedNodeTableID(t, e.n, "tk_string"))
		tblID := seedNodeTableID(t, e.n, "cbs_t")
		shRef, err := e.n.router.ShardForTenant(typeID, "t1")
		if err != nil {
			t.Fatal(err)
		}
		tenantSh := e.n.byID[shRef.ID()]

		testport.SetFault(testport.Disk, testport.DMLJobRegisterHold, true)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		tn, err := tenant.Parse(typeID, "t1", "the tenant ID")
		if err != nil {
			t.Fatal(err)
		}
		var jobStarted atomic.Bool
		w := testworkers.Start(1, func(int) error {
			_, _, serr := e.lead.StartJob(ctx, queryprocessor.StartJobRequest{
				Tenant: tn,
				SQL:    "START JOB UPDATE cbs_t SET v = 1",
				Cap:    internalcap.MintLoopbackJob(),
				SetResult: func(string) {
					jobStarted.Store(true)
				},
			}, nil)
			return serr
		})

		waitDMLHoldStalled(t)
		if got := seedNodeStoredLease(t, e.n, tblID, tenantSh.id); got == 0 {
			testport.SetFault(testport.Disk, testport.DMLJobRegisterHold, false)
			cancel()
			_ = w.Wait()
			t.Fatal("expected non-zero lease epoch under DMLJobRegisterHold")
		}
		cancel()
		testport.SetFault(testport.Disk, testport.DMLJobRegisterHold, false)
		err = w.Wait()
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("StartJob cancel before send err = %v, want context.Canceled", err)
		}
		if got := countActiveDMLJobs(t, tenantSh); got != 0 {
			t.Fatalf("active_dml_job count after pre-send cancel = %d, want 0", got)
		}
		if got := seedNodeStoredLease(t, e.n, tblID, tenantSh.id); got != 0 {
			t.Fatalf("lease survived pre-send cancel: %d", got)
		}
		if _, _, err := e.lead.ExecuteCatalogTx(t.Context(), []queryprocessor.Step{
			{SQL: "DROP TABLE cbs_t"},
		}, nil, nil); err != nil {
			t.Fatalf("DROP TABLE after pre-send cancel failed: %v", err)
		}
		if jobStarted.Load() {
			t.Fatal("pre-send cancel unexpectedly set job result")
		}
	})
}
