package harness

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"slices"
	"sync"
	"syscall"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// harnessDefaultAvailBytes pins SpaceFS free space to 1 TiB in harness child
// server processes so non-disk-full runs and disk-full setup/recovery never
// depend on the host runner's free disk space.
const harnessDefaultAvailBytes history.DiskBytes = 1 << 40

// sceneSnapshotTimeout bounds the single pre-SIGKILL batch scenes control RPC
// so a stalled child never delays SIGKILL delivery indefinitely.
const sceneSnapshotTimeout = time.Second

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

func isControlClosedOrTimeout(err error) bool {
	if errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrClosedPipe) ||
		errors.Is(err, net.ErrClosed) ||
		errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.ECONNRESET) {
		return true
	}
	ne, ok := errors.AsType[net.Error](err)
	return ok && ne.Timeout()
}

// snapshotControlScenes fetches every exported server scene in one batch
// control RPC with a bounded deadline. When the child closed the control
// socket or timed out (for example because it exited concurrently or hung), it
// returns (nil, false, nil) so SIGKILL proceeds promptly.
func snapshotControlScenes(ctl *control) (check.Scenes, bool, error) {
	if ctl == nil {
		return nil, false, nil
	}
	resp, err := ctl.doWithTimeout(controlRequest{Op: "scenes", Names: serverSceneNames}, sceneSnapshotTimeout)
	if err != nil {
		if isControlClosedOrTimeout(err) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("snapshot scenes before SIGKILL: %w", err)
	}
	if resp.Scenes == nil {
		return nil, false, errors.New("scenes reply omitted scenes map")
	}
	return check.Scenes(resp.Scenes), true, nil
}

// killProcess snapshots exported child scenes in one batch control RPC before
// sending SIGKILL to p. Lives without a control socket (p.control == nil, such
// as plain FaultKill lives that omit the control socket to avoid startup
// resume RPC overhead across completion runs) skip the snapshot, and l.fill
// fallback kills skip it because the child already failed to exit within
// stopWait.
func (l *serverLives) killProcess(life int, p *serverProcess) error {
	l.lifeKilled.Store(true)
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

func optDiskBytes(p *uint64) opt.Val[history.DiskBytes] {
	if p == nil {
		return opt.None[history.DiskBytes]()
	}
	return opt.Some(history.DiskBytes(*p))
}

func parseSpaceReplyMark(resp controlResponse, stop history.DiskBytes) (history.DiskSpaceMark, error) {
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
	avail, ok := optDiskBytes(resp.AvailBytes).Get()
	if !ok {
		return history.DiskSpaceMark{}, errors.New("space reply omitted avail_bytes")
	}
	return history.DiskSpaceMark{
		ServerTime: serverTime,
		SpaceGen:   *resp.SpaceGen,
		StopBytes:  stop,
		AvailBytes: avail,
	}, nil
}

// setFull records SetMark, issues the space avail override below stop, confirms
// avail_bytes < stop in the reply, and only then records AckMark.
func (d *diskSpaceController) setFull(ctl *control, rec *recorder, life int, avail, stop history.DiskBytes) (int, error) {
	if ctl == nil {
		return 0, errors.New("space control requires an open control connection")
	}
	winIdx := rec.recordSpaceSet(life, history.DiskSpaceMark{
		SpaceGen:   d.lastGen,
		StopBytes:  stop,
		AvailBytes: avail,
	})
	resp, err := ctl.do(controlRequest{
		Op:         "space",
		Name:       testport.DiskSpace,
		Mode:       "avail",
		AvailBytes: new(uint64(avail)),
	})
	if err != nil {
		return 0, err
	}
	ack, err := parseSpaceReplyMark(resp, stop)
	if err != nil {
		return 0, err
	}
	if ack.AvailBytes >= stop {
		return 0, fmt.Errorf("space set reply avail_bytes = %d, want < stop %d", ack.AvailBytes, stop)
	}
	d.lastGen = ack.SpaceGen
	rec.recordSpaceAck(winIdx, ack)
	return winIdx, nil
}

// clearToHigh records ClearMark, restores SpaceFS to harnessDefaultAvailBytes
// (never mode=clear, which falls back to the host disk), confirms
// avail_bytes >= stop in the reply, and only then records ClearAckMark.
func (d *diskSpaceController) clearToHigh(ctl *control, rec *recorder, winIdx int, stop history.DiskBytes) error {
	if ctl == nil {
		return errors.New("space control requires an open control connection")
	}
	rec.recordSpaceClear(winIdx, history.DiskSpaceMark{
		SpaceGen:   d.lastGen,
		StopBytes:  stop,
		AvailBytes: harnessDefaultAvailBytes,
	})
	resp, err := ctl.do(controlRequest{
		Op:         "space",
		Name:       testport.DiskSpace,
		Mode:       "avail",
		AvailBytes: new(uint64(harnessDefaultAvailBytes)),
	})
	if err != nil {
		return err
	}
	ack, err := parseSpaceReplyMark(resp, stop)
	if err != nil {
		return err
	}
	if ack.AvailBytes < stop {
		return fmt.Errorf("space clear reply avail_bytes = %d, want >= stop %d", ack.AvailBytes, stop)
	}
	d.lastGen = ack.SpaceGen
	rec.recordSpaceClearAck(winIdx, ack)
	return nil
}

// readDiskWriteStopBytes scrapes osmia_disk_write_stop_bytes from /metrics.
func readDiskWriteStopBytes(ctx context.Context, addr string, auth authIdentity) (history.DiskBytes, error) {
	samples, err := readMetrics(ctx, addr, auth)
	if err != nil {
		return 0, fmt.Errorf("read metrics for disk_write_stop_bytes: %w", err)
	}
	for _, s := range samples {
		if s.name == "osmia_disk_write_stop_bytes" {
			if s.value <= 0 {
				return 0, fmt.Errorf("osmia_disk_write_stop_bytes = %v, want > 0 on durable server", s.value)
			}
			return history.DiskBytes(uint64(s.value)), nil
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
	diskFullStatsVariant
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
		case diskFullStatsVariant:
			run = planDiskFullStats(s, defects)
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

// planDiskFullStats builds FaultDiskFull variant 2: a frozen-clock life that
// verifies a confirmed disk-full write rejection and post-recovery commit,
// runs runM33SceneSuite via *statsDrive when no defect switches are active,
// and exits cleanly via SIGTERM.
func planDiskFullStats(s Seed, defects []string) serverRun {
	var planner *workload.Planner
	start := clock.Real{}.WallNow().Time().Truncate(time.Minute).Add(10 * time.Second)
	return serverRun{
		seed:    s,
		defects: defects,
		lives: []serverLife{
			{load: true, small: true, bootClock: clockAt{at: start}, control: true},
			{small: true, bootClock: clockAt{at: start.Add(15 * time.Minute)}},
		},
		script: func(_ workload.TxLoad, p *workload.Planner) []workload.TxOp {
			planner = p
			return nil
		},
		drive: func(ctx context.Context, srv scriptServer) error {
			cl, err := newServerClient(srv.addr, history.EntryGRPC, srv.auth)
			if err != nil {
				return err
			}
			defer cl.close()
			stopBytes, err := readDiskWriteStopBytes(ctx, srv.addr, srv.auth)
			if err != nil {
				return err
			}
			var sc diskSpaceController
			winIdx, err := sc.setFull(srv.ctl, srv.rec, 0, stopBytes/2, stopBytes)
			if err != nil {
				return err
			}
			rejEnd, _, rejErr := cl.sendOpEnd(ctx, 0, srv.worker, workload.ExecuteTxOp("", planner.Marked(nil)...), "", srv.rec)
			clearErr := sc.clearToHigh(srv.ctl, srv.rec, winIdx, stopBytes)
			if err := errors.Join(rejErr, clearErr); err != nil {
				return err
			}
			if len(defects) == 0 {
				rejReason, _ := rejEnd.Reason.Get()
				if rejEnd.Outcome != history.Fail || rejReason != reasons.DiskFull.Reason() {
					return fmt.Errorf("write during disk-full window ended with outcome=%s reason=%q, want %s/%s", rejEnd.Outcome, rejReason, history.Fail, reasons.DiskFull.Reason())
				}
			}
			resEnd, _, resErr := cl.sendOpEnd(ctx, 0, srv.worker, workload.ExecuteTxOp("", planner.Marked(nil)...), "", srv.rec)
			if resErr != nil {
				return resErr
			}
			if len(defects) == 0 && resEnd.Outcome != history.OK {
				resReason, _ := resEnd.Reason.Get()
				return fmt.Errorf("post-recovery write ended with outcome=%s reason=%q, want %s", resEnd.Outcome, resReason, history.OK)
			}
			if len(defects) > 0 {
				return nil
			}
			drv := &statsDrive{p: planner, s: srv, client: cl, now: start}
			return runM33SceneSuite(ctx, drv)
		},
	}
}

// planDiskFullMidLoad builds FaultDiskFull variant 0: setup (including
// AwaitParts on CLGlob and two deliverable events on ev_gq) completes with high
// avail pinned, then avail drops below disk_write_stop_bytes across mixed
// non-exempt writes, reclaim operations, and live Consumer Consume/Extend/ACK
// and PAUSE/RESUME traffic, restores to harnessDefaultAvailBytes, resumes
// ev_gq, sends post-recovery commits and Consume/ACK, snapshots child scenes
// before SIGKILL, restarts, and runs all checkers.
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
			cl, err := newServerClient(srv.addr, history.EntryGRPC, srv.auth)
			if err != nil {
				return err
			}
			defer cl.close()
			cw := &consumerWorker{
				w: srv.worker + 1, consumer: workload.GqueueName, layout: srv.layout,
				rng: rand.New(rand.NewPCG(uint64(s), 0)), rec: srv.rec, client: cl,
				markers: consumerMarkers + int64(len(consumerWorkerOf)+1)*consumerMarkerSpan,
				acked:   map[string]int{}, termed: map[string]int{},
			}
			// Receive msg1 before setFull because delivery dispatcher holds new
			// deliveries while DISK_FULL is active; then Extend and ACK msg1
			// and send PAUSE/RESUME inside [AckMark, ClearMark).
			msg, err := openAndTakeOneDelivery(ctx, cw, probeWait)
			if err != nil {
				return err
			}
			var sc diskSpaceController
			winIdx, err := sc.setFull(srv.ctl, srv.rec, 0, stopBytes/2, stopBytes)
			if err != nil {
				return errors.Join(err, cw.closeConn())
			}
			if err := driveDiskFullConsumerInWindow(ctx, cw, msg); err != nil {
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
			if _, err := sendControl(ctx, cl.db, srv.rec, cw.w, 0, workload.ActionResume, workload.KindQueue, workload.GqueueName); err != nil {
				return err
			}
			if err := sendAll(ctx, srv.addr, history.EntryGRPC, srv.auth, 0, srv.worker, workload.DiskFullPostRecoveryOps(load, planner), srv.rec); err != nil {
				return err
			}
			if err := driveDiskFullConsumerAfterRecovery(ctx, cw); err != nil {
				return err
			}
			if srv.lightOps != nil {
				if err := srv.lightOps(ctx); err != nil {
					return err
				}
			}
			if srv.probe != nil {
				if err := srv.probe(ctx); err != nil {
					return err
				}
			}
			return srv.kill()
		},
	}
}

func openAndTakeOneDelivery(ctx context.Context, cw *consumerWorker, wait time.Duration) (*osmiav1.DeliveredMessage, error) {
	if err := cw.openWith(ctx, 1); err != nil {
		return nil, fmt.Errorf("open Consume on %s: %w", cw.consumer, err)
	}
	var failure error
	switch w := cw.awaitDelivery(wait).(type) {
	case deliveryCame:
		cw.record(w.msg)
		return w.msg, nil
	case deliveryStreamEnded:
		failure = fmt.Errorf("the stream of Consume on %s ended before a delivery", cw.consumer)
	case deliveryWaitPassed:
		failure = fmt.Errorf("timed out waiting for delivery on %s", cw.consumer)
	default:
		failure = fmt.Errorf("unknown delivery wait %T", w)
	}
	return nil, errors.Join(failure, cw.closeConn())
}

func driveDiskFullConsumerInWindow(ctx context.Context, cw *consumerWorker, msg *osmiav1.DeliveredMessage) error {
	extErr := cw.settle(ctx, msg, history.Settlement{Receipt: msg.GetReceipt(), Action: history.SettleExtend})
	ackErr := cw.settle(ctx, msg, history.Settlement{Receipt: msg.GetReceipt(), Action: history.SettleAck})
	if err := errors.Join(extErr, ackErr, cw.closeConn()); err != nil {
		return err
	}
	if _, err := sendControl(ctx, cw.client.db, cw.rec, cw.w, 0, workload.ActionPause, workload.KindQueue, cw.consumer); err != nil {
		return err
	}
	if _, err := sendControl(ctx, cw.client.db, cw.rec, cw.w, 0, workload.ActionResume, workload.KindQueue, cw.consumer); err != nil {
		return err
	}
	return nil
}

func driveDiskFullConsumerAfterRecovery(ctx context.Context, cw *consumerWorker) error {
	msg, err := openAndTakeOneDelivery(ctx, cw, probeWait)
	if err != nil {
		return err
	}
	return errors.Join(cw.settle(ctx, msg, history.Settlement{Receipt: msg.GetReceipt(), Action: history.SettleAck}), cw.closeConn())
}
