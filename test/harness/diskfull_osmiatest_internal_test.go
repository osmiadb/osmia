//go:build osmiatest

package harness

import (
	"bufio"
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"net"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func TestSnapshotControlScenesBatchTimeoutAndClosed(t *testing.T) {
	t.Run("single_batch_round_trip", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clientConn, serverConn := net.Pipe()
			defer func() { _ = clientConn.Close() }()
			defer func() { _ = serverConn.Close() }()

			reqs := make(chan controlRequest, 1)
			go func() {
				r := bufio.NewReader(serverConn)
				line, err := r.ReadBytes('\n')
				if err != nil {
					return
				}
				var req controlRequest
				if err := json.Unmarshal(line, &req); err != nil {
					return
				}
				reqs <- req
				resp := controlResponse{Scenes: map[string]uint64{
					check.SceneDiskFullResumed:         1,
					check.SceneDiskFullRejected:        3,
					check.SceneDiskFullReclaimAdmitted: 2,
				}}
				b, _ := json.Marshal(resp)
				_, _ = serverConn.Write(append(b, '\n'))
			}()

			snap, ok, err := snapshotControlScenes(newControl(clientConn))
			if err != nil || !ok {
				t.Fatalf("snapshotControlScenes = (%v, %t, %v), want ok", snap, ok, err)
			}
			req := <-reqs
			if req.Op != "scenes" || !slices.Equal(req.Names, serverSceneNames) {
				t.Fatalf("control request = %+v, want op=scenes names=serverSceneNames", req)
			}
			if snap[check.SceneDiskFullResumed] != 1 || snap[check.SceneDiskFullRejected] != 3 || snap[check.SceneDiskFullReclaimAdmitted] != 2 {
				t.Fatalf("snap = %v, want resumed=1 rejected=3 reclaim=2", snap)
			}
		})
	})

	t.Run("hanging_child_times_out_and_clears_deadline", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clientConn, serverConn := net.Pipe()
			defer func() { _ = clientConn.Close() }()
			defer func() { _ = serverConn.Close() }()

			done := make(chan struct{})
			go func() {
				defer close(done)
				r := bufio.NewReader(serverConn)
				// Read the request line, then stay silent past sceneSnapshotTimeout.
				_, _ = r.ReadBytes('\n')
				<-clock.NewTimer(clock.Real{}, sceneSnapshotTimeout+2*time.Second).C()
				// After snapshotControlScenes returns, a subsequent request must
				// succeed without hitting a leftover deadline.
				line, err := r.ReadBytes('\n')
				if err != nil {
					return
				}
				if len(line) > 0 {
					_, _ = serverConn.Write([]byte("{}\n"))
				}
			}()

			ctl := newControl(clientConn)
			snap, ok, err := snapshotControlScenes(ctl)
			if err != nil || ok || snap != nil {
				t.Fatalf("hanging snapshotControlScenes = (%v, %t, %v), want (nil, false, nil)", snap, ok, err)
			}
			<-clock.NewTimer(clock.Real{}, sceneSnapshotTimeout+2*time.Second).C()
			if _, err := ctl.do(controlRequest{Op: "resume"}); err != nil {
				t.Fatalf("subsequent ctl.do failed after timeout (deadline not cleared?): %v", err)
			}
			<-done
		})
	})

	t.Run("closed_child_returns_absent_without_error", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clientConn, serverConn := net.Pipe()
			defer func() { _ = clientConn.Close() }()
			_ = serverConn.Close()

			snap, ok, err := snapshotControlScenes(newControl(clientConn))
			if err != nil || ok || snap != nil {
				t.Fatalf("closed snapshotControlScenes = (%v, %t, %v), want (nil, false, nil)", snap, ok, err)
			}
		})
	})
}

func TestDiskSpaceControllerRequiresAvailBytesAndTransition(t *testing.T) {
	runPipe := func(t *testing.T, reply string, fn func(*control, *recorder) error) (*recorder, error) {
		t.Helper()
		var gotErr error
		rec := &recorder{}
		synctest.Test(t, func(t *testing.T) {
			clientConn, serverConn := net.Pipe()
			defer func() { _ = clientConn.Close() }()
			defer func() { _ = serverConn.Close() }()
			go func() {
				r := bufio.NewReader(serverConn)
				if _, err := r.ReadBytes('\n'); err != nil && !errors.Is(err, io.EOF) {
					return
				}
				_, _ = serverConn.Write([]byte(reply + "\n"))
			}()
			gotErr = fn(newControl(clientConn), rec)
		})
		return rec, gotErr
	}

	const stop history.DiskBytes = 1000
	for _, tc := range []struct {
		name  string
		reply string
		want  bool
	}{
		{"set_missing_avail_bytes", `{"space_gen":1}`, false},
		{"set_wrong_side_avail_eq_stop", `{"space_gen":1,"avail_bytes":1000}`, false},
		{"set_wrong_side_avail_gt_stop", `{"space_gen":1,"avail_bytes":2000}`, false},
		{"set_valid_below_stop", `{"space_gen":1,"avail_bytes":500}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sc diskSpaceController
			rec, err := runPipe(t, tc.reply, func(ctl *control, rec *recorder) error {
				_, err := sc.setFull(ctl, rec, 0, stop/2, stop)
				return err
			})
			if tc.want && err != nil {
				t.Fatalf("setFull unexpected error: %v", err)
			}
			if !tc.want && err == nil {
				t.Fatalf("setFull succeeded for reply %s, want error", tc.reply)
			}
			if got := hasConfirmedFullWindow(rec.diskSpaceWindows()); got != tc.want {
				t.Fatalf("hasConfirmedFullWindow = %t, want %t", got, tc.want)
			}
		})
	}

	for _, tc := range []struct {
		name  string
		reply string
		want  bool
	}{
		{"clear_missing_avail_bytes", `{"space_gen":2}`, false},
		{"clear_wrong_side_avail_lt_stop", `{"space_gen":2,"avail_bytes":999}`, false},
		{"clear_valid_ge_stop", `{"space_gen":2,"avail_bytes":1000}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sc diskSpaceController
			rec, err := runPipe(t, tc.reply, func(ctl *control, rec *recorder) error {
				winIdx := rec.recordSpaceSet(0, history.DiskSpaceMark{SpaceGen: 1, StopBytes: stop, AvailBytes: 500})
				rec.recordSpaceAck(winIdx, history.DiskSpaceMark{SpaceGen: 1, StopBytes: stop, AvailBytes: 500})
				return sc.clearToHigh(ctl, rec, winIdx, stop)
			})
			if tc.want && err != nil {
				t.Fatalf("clearToHigh unexpected error: %v", err)
			}
			if !tc.want && err == nil {
				t.Fatalf("clearToHigh succeeded for reply %s, want error", tc.reply)
			}
			ws := rec.diskSpaceWindows()
			if len(ws) != 1 || ws[0].ClearAckMark.IsSome() != tc.want {
				t.Fatalf("ClearAckMark.IsSome = %t, want %t", ws[0].ClearAckMark.IsSome(), tc.want)
			}
		})
	}
}

func TestRecorderKillRunsWithoutHoldingMutex(t *testing.T) {
	calls := 0
	var r recorder
	r.killAt = 1
	r.kill = func() {
		calls++
		if !r.mu.TryLock() {
			t.Error("recorder mutex was still held while invoking kill callback")
			return
		}
		r.mu.Unlock()
	}
	if _, err := r.request(0, history.Request{Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.request(0, history.Request{Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 2"}}}); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("kill callback ran %d times, want 1", calls)
	}
}

func TestDiskFullRealProcessSceneTransportAndConsumerWindow(t *testing.T) {
	if !*processesFlag {
		t.Skip("needs server child processes; run with -args -processes")
	}

	t.Run("sigkill_preserves_scenes_and_consumer_window", func(t *testing.T) {
		res, _, err := runServerFault(Context(t), t.TempDir(), planDiskFullMidLoad(Seed(1), nil, true))
		if err != nil {
			t.Fatalf("runServerFault: %v", err)
		}
		if len(res.Violations) > 0 {
			t.Fatalf("unexpected violations: %v", res.Violations)
		}
		if res.Killed != 1 {
			t.Fatalf("res.Killed = %d, want 1", res.Killed)
		}
		if got := res.Scenes[check.SceneDiskFullResumed]; got != 1 {
			t.Errorf("res.Scenes[%s] = %d, want 1", check.SceneDiskFullResumed, got)
		}
		if got := res.Scenes[check.SceneDiskFullRejected]; got < 1 {
			t.Errorf("res.Scenes[%s] = %d, want >= 1", check.SceneDiskFullRejected, got)
		}
		if got := res.Scenes[check.SceneDiskFullReclaimAdmitted]; got < 1 {
			t.Errorf("res.Scenes[%s] = %d, want >= 1", check.SceneDiskFullReclaimAdmitted, got)
		}
		if got := res.Scenes[testport.CpartSealed]; got < 1 {
			t.Errorf("res.Scenes[%s] = %d, want >= 1", testport.CpartSealed, got)
		}

		var sawExtend, sawAck, sawPauseOK, sawResumeFull bool
		for _, rc := range res.Consumes {
			if rc.Life != 0 {
				continue
			}
			switch rc.Kind {
			case history.ConsumeSettle:
				if rc.Settle == nil || !history.DefinitelyFull(res.SpaceWindows, 0, rc.Settle.Invoked, rc.At) {
					continue
				}
				for _, act := range rc.Settle.Actions {
					if act.Action == history.SettleExtend && rc.Settle.Outcome == history.OK {
						sawExtend = true
					}
					if act.Action == history.SettleAck && rc.Settle.Outcome == history.OK {
						sawAck = true
					}
				}
			case history.ConsumeControl:
				if rc.Control == nil || !history.DefinitelyFull(res.SpaceWindows, 0, rc.Control.Invoked, rc.At) {
					continue
				}
				if rc.Control.Action == workload.ActionPause && rc.Control.Outcome == history.OK {
					sawPauseOK = true
				}
				if rc.Control.Action == workload.ActionResume && rc.Control.Outcome == history.Fail && rc.Control.Reason == reasons.DiskFull.Reason() {
					sawResumeFull = true
				}
			}
		}
		if !sawExtend || !sawAck || !sawPauseOK || !sawResumeFull {
			t.Errorf("in-window consumer records missing: extend=%t ack=%t pauseOK=%t resumeDiskFull=%t (consumes=%d)",
				sawExtend, sawAck, sawPauseOK, sawResumeFull, len(res.Consumes))
		}
	})

	t.Run("clean_exit_counts_scenes_once", func(t *testing.T) {
		res, _, err := runServerFault(Context(t), t.TempDir(), planDiskFullStats(Seed(1), nil))
		if err != nil {
			t.Fatalf("runServerFault: %v", err)
		}
		if len(res.Violations) > 0 {
			t.Fatalf("unexpected violations: %v", res.Violations)
		}
		if res.Killed != 0 {
			t.Fatalf("res.Killed = %d, want 0", res.Killed)
		}
		if got := res.Scenes[check.SceneDiskFullResumed]; got != 1 {
			t.Errorf("res.Scenes[%s] = %d, want exactly 1", check.SceneDiskFullResumed, got)
		}
		if got := res.Scenes[check.SceneDiskFullRejected]; got < 1 {
			t.Errorf("res.Scenes[%s] = %d, want >= 1", check.SceneDiskFullRejected, got)
		}
		for _, sc := range check.M33SceneNames() {
			if got := res.Scenes[sc]; got < 1 {
				t.Errorf("res.Scenes[%s] = %d, want >= 1", sc, got)
			}
		}
	})

	t.Run("clean_exit_deduplicates_control_snapshot_and_file", func(t *testing.T) {
		dir := t.TempDir()
		run := planDiskFullStats(Seed(1), nil)
		l, err := newServerLives(run, dir)
		if err != nil {
			t.Fatal(err)
		}
		origDrive := l.run.drive
		var snapped bool
		l.run.drive = func(ctx context.Context, srv scriptServer) error {
			if err := origDrive(ctx, srv); err != nil {
				return err
			}
			snap, ok, err := snapshotControlScenes(srv.ctl)
			if err != nil {
				return err
			}
			if !ok {
				return errors.New("expected control snapshot before clean exit")
			}
			if snap[check.SceneDiskFullResumed] != 1 {
				t.Errorf("control snapshot %s = %d, want 1", check.SceneDiskFullResumed, snap[check.SceneDiskFullResumed])
			}
			l.lifeScenes.record(0, snap)
			snapped = true
			return nil
		}
		stop, _, _, err := l.life(Context(t), 0, l.run.lives[0])
		if err != nil {
			t.Fatalf("life 0: %v", err)
		}
		if stop.Killed || !snapped {
			t.Fatalf("life 0 killed=%t snapped=%t, want false and true", stop.Killed, snapped)
		}
		merged := check.Scenes{}
		l.lifeScenes.mergeInto(merged)
		merged.Add(l.scenes)
		if got := merged[check.SceneDiskFullResumed]; got != 1 {
			t.Errorf("merged %s after control snapshot + clean-exit file = %d, want exactly 1", check.SceneDiskFullResumed, got)
		}
		if got := merged[check.SceneDiskFullRejected]; got < 1 {
			t.Errorf("merged %s after control snapshot + clean-exit file = %d, want >= 1", check.SceneDiskFullRejected, got)
		}
	})

	t.Run("defect_preserves_window_and_skips_m33_suite", func(t *testing.T) {
		res, injected, err := diskFullFaultRun(diskFullStatsVariant)(Context(t), t.TempDir(), Seed(1), []string{testport.DiskFullAllowsWrites})
		if err != nil {
			t.Fatalf("diskFullFaultRun(diskFullStatsVariant): %v", err)
		}
		if injected != 1 || !hasConfirmedFullWindow(res.SpaceWindows) {
			t.Fatalf("injected=%d hasConfirmedFullWindow=%t, want 1 and true", injected, hasConfirmedFullWindow(res.SpaceWindows))
		}
		if !slices.ContainsFunc(res.Violations, func(v history.Violation) bool {
			return v.Invariant == "OP-2" && v.Message != ""
		}) {
			t.Fatalf("expected OP-2 violation under %s, got %+v", testport.DiskFullAllowsWrites, res.Violations)
		}
		if got := res.Scenes[check.SceneDiskFullResumed]; got != 1 {
			t.Errorf("res.Scenes[%s] = %d, want 1", check.SceneDiskFullResumed, got)
		}
		for _, sc := range []string{testport.QueryKilled, testport.QuerySlotBypassed} {
			if got := res.Scenes[sc]; got != 0 {
				t.Errorf("res.Scenes[%s] = %d under defect run, want 0", sc, got)
			}
		}
	})
}
