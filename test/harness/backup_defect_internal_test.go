//go:build osmiatest

package harness

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/s3fake"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func TestRunFaultsReportsABackupMissingAWALFrame(t *testing.T) {
	checkDefect(
		t,
		testport.BackupSkipsWALFrame,
		ofViolation("OP-2", "WAL"),
		BackupFaultRun(BackupRunOptions{TargetOffset: opt.Some(2 * time.Second)}),
	)
}

func TestRunFaultsReportsARestoreWithStaleGlobalRefLSN(t *testing.T) {
	checkDefect(
		t,
		testport.RestoreSkipsRefLSN,
		ofViolation("OP-2", "global"),
		BackupFaultRun(BackupRunOptions{TargetOffset: opt.Some(2 * time.Second)}),
	)
}

func TestRunFaultsReportsBackupReleasingWALWithoutProof(t *testing.T) {
	checkDefect(
		t,
		testport.BackupReleasesWithoutProof,
		ofViolation("OP-2", "without proof"),
		backupUnprovedReleaseFaultRun,
	)
}

func backupUnprovedReleaseFaultRun(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
	if !testport.Enabled {
		return nil, 0, errors.New("needs -tags osmiatest")
	}
	dir, err := filepath.Abs(root)
	if err != nil {
		return nil, 0, err
	}
	runDir := filepath.Join(dir, fmt.Sprintf("unproved-%s", s))
	bucket := fmt.Sprintf("bk-unproved-%s", s)
	srv := s3fake.New(s3fake.Options{Bucket: bucket, ConditionalMode: s3fake.Conditional412})
	defer srv.Close()

	var (
		blockGets      atomic.Bool
		getsBlocked    atomic.Int64
		commitPutsSeen atomic.Int64
	)
	srv.SetFault(func(r *http.Request) s3fake.FaultAction {
		if blockGets.Load() && r.Method == http.MethodGet {
			getsBlocked.Add(1)
			return s3fake.FaultAction{Status: http.StatusServiceUnavailable, Code: "SlowDown", Message: "look blocked"}
		}
		if blockGets.Load() && r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/main/c/") {
			commitPutsSeen.Add(1)
		}
		return s3fake.FaultAction{}
	})

	env := isolatedS3Env(srv)
	backupURL := "s3://" + bucket + "/" + backupPrefix
	t0 := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	ctl, err := listenControl()
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = ctl.close() }()

	p, err := startBackupServerLife(ctx, runDir, 0, filepath.Join(runDir, "data"), env, opt.Some(backupURL), defects, opt.None[uint64](), ctl, opt.Some(t0), true)
	if err != nil {
		return nil, 0, err
	}
	cl, err := newServerClient(p.addr, history.EntryGRPC, authIdentity{})
	if err != nil {
		_, _, serr := endServer(p, runDir, 0, syscall.SIGTERM)
		return nil, 0, errors.Join(err, serr)
	}
	rec := &recorder{}
	for _, op := range workload.BackupSetupOps() {
		if err := sendCheckedOp(ctx, cl, 0, op, rec, nil); err != nil {
			cl.close()
			_, _, serr := endServer(p, runDir, 0, syscall.SIGTERM)
			return nil, 0, errors.Join(err, serr)
		}
	}
	wantShards := node.AllShardIDs()
	if !waitForArchiveCondition(backupShipTimeout, func() bool {
		dest, _, ok := readArchive(srv, backupPrefix)
		return ok && allShardsHaveBases(dest, wantShards)
	}) {
		cl.close()
		_, _, serr := endServer(p, runDir, 0, syscall.SIGTERM)
		return nil, 0, errors.Join(errors.New("initial backup did not become ready"), serr)
	}

	// Block every GET (so Look can never prove the new commit) while allowing
	// PUT c/N to succeed, then commit a new row and verify pending WAL is not
	// released.
	blockGets.Store(true)
	if err := advanceOSClock(p.control, 2*time.Second); err != nil {
		cl.close()
		_, _, serr := endServer(p, runDir, 0, syscall.SIGTERM)
		return nil, 0, errors.Join(err, serr)
	}
	if err := sendCheckedOp(ctx, cl, 0, workload.ExecuteTxOp("", workload.MarkerStep(workload.BackupMarkerBase+1)), rec, nil); err != nil {
		cl.close()
		_, _, serr := endServer(p, runDir, 0, syscall.SIGTERM)
		return nil, 0, errors.Join(err, serr)
	}
	cl.close()

	if !waitForArchiveCondition(backupShipTimeout, func() bool {
		return commitPutsSeen.Load() >= 1 && getsBlocked.Load() >= 1
	}) {
		_, _, serr := endServer(p, runDir, 0, syscall.SIGTERM)
		return nil, 0, errors.Join(fmt.Errorf("expected commit PUT and blocked GET (puts=%d getsBlocked=%d)", commitPutsSeen.Load(), getsBlocked.Load()), serr)
	}
	// Wait briefly after commit PUT for an unproved release if the defect is
	// active.
	var lastPending float64 = -1
	released := waitForArchiveCondition(2*time.Second, func() bool {
		m, merr := readMetrics(ctx, p.addr, authIdentity{})
		if merr != nil {
			return false
		}
		lastPending = m.sum("osmia_backup_pending_wal_bytes", nil)
		return lastPending == 0
	})
	res := &Result{Seed: s, LogLayer: ServerLogLayer, Scenes: check.Scenes{}}
	if released {
		res.Violations = append(res.Violations, history.Violation{
			Check:     history.CheckNameBackup,
			Invariant: "OP-2",
			Message:   fmt.Sprintf("backup released WAL for an unproved commit without proof from Look (pending=%v puts=%d getsBlocked=%d)", lastPending, commitPutsSeen.Load(), getsBlocked.Load()),
		})
	}
	stop, _, serr := endServer(p, runDir, 0, syscall.SIGTERM)
	res.Stop = stop
	if len(res.Violations) > 0 {
		res.Kept = runDir
		serr = errors.Join(serr, res.Keep(runDir))
	}
	return res, 1, serr
}

func TestRunFaultsReportsAutonomousWorkDuringBackgroundPause(t *testing.T) {
	checkDefect(
		t,
		testport.BackgroundPausedIgnored,
		ofViolation("OP-4", "while background_paused is true"),
		QuiesceFaultRun,
	)
}
