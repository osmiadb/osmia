package harness

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"sync"
	"syscall"
	"time"

	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// harnessDefaultAvailBytes pins SpaceFS free space to 1 TiB in harness child
// server processes so non-disk-full runs and disk-full setup/recovery never
// depend on the host runner's free disk space.
const harnessDefaultAvailBytes uint64 = 1 << 40

// lifeSceneSnapshots records per-life scene snapshots keyed by child life
// index. Because testport.SceneCount is monotonic within a single child life,
// taking the per-key maximum between a pre-SIGKILL snapshot and a clean-exit
// file prevents both lost counts on SIGKILL and double-counting on clean exit.
type lifeSceneSnapshots struct {
	mu     sync.Mutex
	byLife map[int]check.Scenes
}

func (s *lifeSceneSnapshots) record(life int, snap check.Scenes) {
	if len(snap) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.byLife == nil {
		s.byLife = map[int]check.Scenes{}
	}
	dst := s.byLife[life]
	if dst == nil {
		dst = check.Scenes{}
		s.byLife[life] = dst
	}
	for name, count := range snap {
		if count > dst[name] {
			dst[name] = count
		}
	}
}

func (s *lifeSceneSnapshots) mergeInto(dst check.Scenes) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, snap := range s.byLife {
		dst.Add(snap)
	}
}

func isControlClosed(err error) bool {
	return errors.Is(err, io.EOF) ||
		errors.Is(err, net.ErrClosed) ||
		errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.ECONNRESET)
}

// snapshotControlScenes queries every exported server scene over ctl. When the
// child closed the control socket (for example because it exited concurrently),
// it returns (nil, false, nil).
func snapshotControlScenes(ctl *control) (check.Scenes, bool, error) {
	if ctl == nil {
		return nil, false, nil
	}
	snap := make(check.Scenes, len(serverSceneNames))
	for _, name := range serverSceneNames {
		resp, err := ctl.do(controlRequest{Op: "scene", Name: name})
		if err != nil {
			if isControlClosed(err) {
				return nil, false, nil
			}
			return nil, false, fmt.Errorf("snapshot scene %q before SIGKILL: %w", name, err)
		}
		if resp.Count != nil {
			snap[name] = *resp.Count
		}
	}
	return snap, true, nil
}

// killProcess snapshots exported child scenes over the control socket (when
// connected) immediately before sending SIGKILL to p.
func (l *serverLives) killProcess(life int, p *serverProcess) error {
	if p.control != nil && !p.hasExited() {
		snap, ok, err := snapshotControlScenes(p.control)
		if ok {
			l.lifeScenes.record(life, snap)
		}
		if err != nil {
			return errors.Join(err, p.signal(syscall.SIGKILL))
		}
	}
	return p.signal(syscall.SIGKILL)
}

// diskSpaceController records life-scoped DiskSpaceWindow marks with monotonic
// space_gen coordinates across space control requests.
type diskSpaceController struct {
	lastGen uint64
}

func parseSpaceReplyMark(resp controlResponse, stop uint64) (history.DiskSpaceMark, error) {
	var serverTime time.Time
	if resp.Now != "" {
		t, err := time.Parse(time.RFC3339Nano, resp.Now)
		if err != nil {
			return history.DiskSpaceMark{}, fmt.Errorf("parse space reply time %q: %w", resp.Now, err)
		}
		serverTime = t
	}
	if resp.SpaceGen == nil {
		return history.DiskSpaceMark{}, errors.New("space reply omitted space_gen")
	}
	var avail uint64
	if resp.AvailBytes != nil {
		avail = *resp.AvailBytes
	}
	return history.DiskSpaceMark{
		ServerTime: serverTime,
		SpaceGen:   *resp.SpaceGen,
		StopBytes:  history.DiskBytes(stop),
		AvailBytes: history.DiskBytes(avail),
	}, nil
}

// setFull records SetMark, issues the space avail override below stop, and
// records AckMark only after the server confirms the transition.
func (d *diskSpaceController) setFull(ctl *control, rec *recorder, life int, avail, stop uint64) (winIdx int, err error) {
	if ctl == nil {
		return -1, errors.New("space control requires an open control connection")
	}
	winIdx = rec.recordSpaceSet(life, history.DiskSpaceMark{
		SpaceGen:   d.lastGen,
		StopBytes:  history.DiskBytes(stop),
		AvailBytes: history.DiskBytes(avail),
	})
	resp, err := ctl.do(controlRequest{
		Op:         "space",
		Name:       testport.DiskSpace,
		Mode:       "avail",
		AvailBytes: new(avail),
	})
	if err != nil {
		return winIdx, err
	}
	ack, err := parseSpaceReplyMark(resp, stop)
	if err != nil {
		return winIdx, err
	}
	d.lastGen = ack.SpaceGen
	rec.recordSpaceAck(winIdx, ack)
	return winIdx, nil
}

// clearToHigh records ClearMark, restores SpaceFS to harnessDefaultAvailBytes
// (never mode=clear, which falls back to the host disk), and records
// ClearAckMark after confirmation.
func (d *diskSpaceController) clearToHigh(ctl *control, rec *recorder, winIdx int, stop uint64) error {
	if ctl == nil {
		return errors.New("space control requires an open control connection")
	}
	rec.recordSpaceClear(winIdx, history.DiskSpaceMark{
		SpaceGen:   d.lastGen,
		StopBytes:  history.DiskBytes(stop),
		AvailBytes: history.DiskBytes(harnessDefaultAvailBytes),
	})
	resp, err := ctl.do(controlRequest{
		Op:         "space",
		Name:       testport.DiskSpace,
		Mode:       "avail",
		AvailBytes: new(harnessDefaultAvailBytes),
	})
	if err != nil {
		return err
	}
	ack, err := parseSpaceReplyMark(resp, stop)
	if err != nil {
		return err
	}
	d.lastGen = ack.SpaceGen
	rec.recordSpaceClearAck(winIdx, ack)
	return nil
}

// readDiskWriteStopBytes scrapes osmia_disk_write_stop_bytes from /metrics.
func readDiskWriteStopBytes(ctx context.Context, addr string, auth authIdentity) (uint64, error) {
	samples, err := readMetrics(ctx, addr, auth)
	if err != nil {
		return 0, fmt.Errorf("read metrics for disk_write_stop_bytes: %w", err)
	}
	for _, s := range samples {
		if s.name == "osmia_disk_write_stop_bytes" {
			if s.value <= 0 {
				return 0, fmt.Errorf("osmia_disk_write_stop_bytes = %v, want > 0 on durable server", s.value)
			}
			return uint64(s.value), nil
		}
	}
	return 0, errors.New("metrics response omitted osmia_disk_write_stop_bytes")
}

// hasConfirmedFullWindow reports whether windows holds at least one window
// whose set transition returned and recorded AckMark.
func hasConfirmedFullWindow(windows []history.DiskSpaceWindow) bool {
	return slices.ContainsFunc(windows, func(w history.DiskSpaceWindow) bool {
		return w.SetMark.IsSome() && w.AckMark.IsSome()
	})
}

const (
	diskFullMidLoadVariant = iota
	diskFullScheduleVariant
)

func diskFullFaultRun(variant int) func(context.Context, string, Seed, []string) (*Result, int, error) {
	return func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		if !diskFaultsBuilt {
			return nil, 0, errors.New("the disk-full faults need the test-only build; run the tests with -tags osmiatest")
		}
		var run serverRun
		switch variant {
		case diskFullMidLoadVariant:
			run = planDiskFullMidLoad(s, defects, true)
		case diskFullScheduleVariant:
			run = scheduleRun(s, scheduleDiskFull, false, 0, defects)
		default:
			return nil, 0, fmt.Errorf("unknown disk-full variant %d", variant)
		}
		res, _, err := runServerFault(ctx, root, run)
		if err != nil {
			return nil, 0, err
		}
		injected := 0
		if hasConfirmedFullWindow(res.SpaceWindows) {
			injected = 1
		}
		return res, injected, nil
	}
}

// planDiskFullMidLoad builds FaultDiskFull variant 0: setup (including
// AwaitParts on CLGlob) completes with high avail pinned, then avail drops
// below disk_write_stop_bytes across mixed non-exempt and exempt traffic,
// restores to harnessDefaultAvailBytes, sends post-recovery commits, snapshots
// child scenes before SIGKILL, restarts, and runs all checkers.
func planDiskFullMidLoad(s Seed, defects []string, serial bool) serverRun {
	var load workload.TxLoad
	var planner *workload.Planner
	rng := s.Rand(StreamFaults)
	return serverRun{
		seed:    s,
		defects: defects,
		serial:  serial,
		lives: []serverLife{
			{load: true, small: true, control: true},
			{small: true},
		},
		script: func(l workload.TxLoad, p *workload.Planner) []workload.TxOp {
			load, planner = l, p
			return workload.DiskFullSetupOps(l, p, rng)
		},
		drive: func(ctx context.Context, srv scriptServer) error {
			stopBytes, err := readDiskWriteStopBytes(ctx, srv.addr, srv.auth)
			if err != nil {
				return err
			}
			var sc diskSpaceController
			winIdx, err := sc.setFull(srv.ctl, srv.rec, 0, stopBytes/2, stopBytes)
			if err != nil {
				return err
			}
			if err := sendAll(ctx, srv.addr, history.EntryGRPC, srv.auth, 0, srv.worker, workload.DiskFullNonExemptOps(load, planner), srv.rec); err != nil {
				return err
			}
			if err := sendAll(ctx, srv.addr, history.EntryGRPC, srv.auth, 0, srv.worker, workload.DiskFullReclaimOps(load, planner), srv.rec); err != nil {
				return err
			}
			if err := sc.clearToHigh(srv.ctl, srv.rec, winIdx, stopBytes); err != nil {
				return err
			}
			if err := sendAll(ctx, srv.addr, history.EntryGRPC, srv.auth, 0, srv.worker, workload.DiskFullPostRecoveryOps(load, planner), srv.rec); err != nil {
				return err
			}
			return srv.kill()
		},
	}
}
