package harness

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/osmiadb/osmia/internal/backup"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/server/boot"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/s3fake"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/archive"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/backupcheck"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// Parent-observed scene names owned exclusively by the backup destination
// fault drivers. Restore scenes (SceneRestorePITR, SceneRestoreRefLSN)
// belong solely to check/backupcheck, and quiesce scenes belong solely to
// check/quiescecheck.
const (
	SceneBackupUnreachableRecovered = "backup_unreachable_recovered"
	SceneBackupKillInBaseUpload     = "backup_kill_in_base_upload"
	SceneBackupRetentionGC          = "backup_retention_gc"
	SceneBackupTornUploadRetried    = "backup_torn_upload_retried"
	SceneBackupDestinationInUse     = "backup_destination_in_use"
	SceneCloneOnlineQuiesced        = "clone_online_quiesced"
	SceneBackupCopyRefused          = "backup_copy_refused"
	SceneBackupRollbackRefused      = "backup_rollback_refused"
	SceneBackupTakeover             = "backup_takeover"
)

// BackupFaultSceneNames lists the parent-observed scenes guaranteed by
// FaultBackupDestination.
var BackupFaultSceneNames = []string{
	SceneBackupUnreachableRecovered,
	SceneBackupKillInBaseUpload,
	SceneBackupRetentionGC,
	SceneBackupTornUploadRetried,
	SceneBackupDestinationInUse,
	SceneCloneOnlineQuiesced,
	SceneBackupCopyRefused,
	SceneBackupRollbackRefused,
	SceneBackupTakeover,
}

const (
	backupFaultBasePeriodicGap = 156*time.Hour + time.Minute
	backupFaultBaseFenceOffset = 150 * time.Hour
	// backupFaultGCPassWait is how long a run waits for a retention pass before
	// it steps the clock so that the next one is due.
	backupFaultGCPassWait    = 3 * time.Second
	backupFaultMaxPassSteps  = 4
	backupFaultLargeRowBytes = 3 << 20
	backupFaultLargeRows     = 3
	backupFaultTearBytes     = 64
	backupFaultCloneBurstOps = 3
)

type backupFaultDriver func(ctx context.Context, dir string, s Seed, defects []string, res *Result) (int, error)

func runBackupFaultVariant(driver backupFaultDriver) func(context.Context, string, Seed, []string) (*Result, int, error) {
	return func(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
		if !testport.Enabled {
			return nil, 0, errors.New("a backup destination fault run needs the test-only build; run the tests with -tags osmiatest")
		}
		if err := checkDefects(defects); err != nil {
			return nil, 0, err
		}
		if err := os.MkdirAll(root, 0o755); err != nil {
			return nil, 0, fmt.Errorf("create backup destination fault root %s: %w", root, err)
		}
		dir, err := os.MkdirTemp(root, fmt.Sprintf("backup-dest-seed-%s-", s))
		if err != nil {
			return nil, 0, fmt.Errorf("create backup destination fault dir: %w", err)
		}
		res := &Result{Seed: s, LogLayer: ServerLogLayer, Scenes: check.Scenes{}}
		injected, rerr := driver(ctx, dir, s, defects, res)
		if rerr != nil {
			res.Kept = dir
			if kerr := res.Keep(dir); kerr != nil {
				rerr = errors.Join(rerr, kerr)
			}
			return nil, 0, fmt.Errorf("run backup destination fault seed %s kept in %s: %w", s, dir, rerr)
		}
		if len(res.Violations) == 0 {
			if err := os.RemoveAll(dir); err != nil {
				return nil, 0, fmt.Errorf("remove backup destination fault dir %s: %w", dir, err)
			}
			return res, injected, nil
		}
		res.Kept = dir
		if err := res.Keep(dir); err != nil {
			return nil, 0, fmt.Errorf("keep backup destination fault seed %s in %s: %w", s, dir, err)
		}
		return res, injected, nil
	}
}

type archiveBaseDetail struct {
	key     string
	cutTime backupfmt.UnixNanos
	lsn     logentry.LSN
}

func readArchiveBaseDetails(dest archive.Destination, prefix string) (map[ids.ShardID][]archiveBaseDetail, bool) {
	out := map[ids.ShardID][]archiveBaseDetail{}
	seen := map[string]bool{}
	for _, ci := range dest.OpenCommits() {
		nb, ok := ci.Commit.Bases.(backupfmt.NewBases)
		if !ok {
			continue
		}
		for _, sb := range nb.State.Bases {
			fullKey := prefix + sb.Manifest.String()
			if seen[fullKey] {
				continue
			}
			seen[fullKey] = true
			out[sb.ShardID] = append(out[sb.ShardID], archiveBaseDetail{
				key:     fullKey,
				cutTime: sb.CutTime,
				lsn:     sb.CheckpointLSN,
			})
		}
	}
	return out, len(out) > 0
}

func archiveWindow(dest archive.Destination) (tMin, tSafe backupfmt.UnixNanos, ok bool) {
	r, has := dest.Restorable().Get()
	if !has {
		return 0, 0, false
	}
	return r.First, r.Last, r.Last >= r.First
}

func checkArchiveCoversBurst(bases map[ids.ShardID][]archiveBaseDetail, wantShards []ids.ShardID, burstAt time.Time) error {
	if len(wantShards) == 0 {
		return errors.New("archive burst coverage check requires at least one shard")
	}
	burstNanos := backupfmt.UnixNanos(burstAt.UTC().UnixNano())
	for _, sid := range wantShards {
		sb := bases[sid]
		if len(sb) == 0 {
			return fmt.Errorf("archive missing base manifests for shard %q", sid)
		}
		minBase := sb[0]
		for _, b := range sb[1:] {
			if b.cutTime < minBase.cutTime {
				minBase = b
			}
		}
		if minBase.cutTime >= burstNanos {
			return fmt.Errorf("shard %q earliest retained base LSN %d cut at %s (%d) is not before burst start %s (%d)",
				sid, minBase.lsn,
				time.Unix(0, int64(minBase.cutTime)).UTC().Format(time.RFC3339Nano), minBase.cutTime,
				burstAt.UTC().Format(time.RFC3339Nano), burstNanos)
		}
	}
	return nil
}

func restorableAtOrPast(dest archive.Destination, wantShards []ids.ShardID, floor backupfmt.UnixNanos) bool {
	if !allShardsHaveBases(dest, wantShards) {
		return false
	}
	r, ok := dest.Restorable().Get()
	return ok && r.Last >= floor
}

func allShardsHaveBases(dest archive.Destination, wantShards []ids.ShardID) bool {
	snap, ok := dest.Latest().(archive.Snapshot)
	if !ok {
		return false
	}
	have := make(map[ids.ShardID]bool, len(snap.Shards))
	for _, ss := range snap.Shards {
		have[ss.ShardID] = true
	}
	for _, sid := range wantShards {
		if !have[sid] {
			return false
		}
	}
	return true
}

func latestBaseManifestKeys(dest archive.Destination, prefix string) map[ids.ShardID]string {
	out := map[ids.ShardID]string{}
	snap, ok := dest.Latest().(archive.Snapshot)
	if !ok {
		return out
	}
	for _, ss := range snap.Shards {
		out[ss.ShardID] = prefix + ss.Base.Manifest.String()
	}
	return out
}

func allShardsAdvancedManifests(before, after map[ids.ShardID]string, wantShards []ids.ShardID) bool {
	for _, sid := range wantShards {
		prev := before[sid]
		cur, ok := after[sid]
		if !ok || cur <= prev {
			return false
		}
	}
	return true
}

func parseBaseFilePutShard(req s3fake.RecordedRequest, prefix string) (ids.ShardID, string, bool) {
	if req.Method != http.MethodPut || req.Status != http.StatusOK {
		return "", "", false
	}
	if q, err := url.ParseQuery(req.RawQuery); err != nil || q.Has("uploadId") || q.Has("partNumber") {
		return "", "", false
	}
	rel, ok := strings.CutPrefix(req.Key, prefix)
	if !ok {
		return "", "", false
	}
	parsed, ok := parseObjectKeyFromRel(rel)
	if !ok {
		return "", "", false
	}
	fo, ok := parsed.(backupfmt.FileObject)
	if !ok {
		return "", "", false
	}
	return fo.Shard, req.Key, true
}

func parseObjectKeyFromRel(rel string) (backupfmt.HistoryObject, bool) {
	key, err := backupfmt.ParseObjectKey(rel)
	if err != nil {
		return nil, false
	}
	return backupfmt.ParseHistoryObject(key)
}

// postBase3GCPassCompleted reports whether reqs contains a successful base
// file PUT newer than base2Latest for every shard in wantShards followed by a
// complete retention GC listing pass under the destination's h/<dest>/ prefix.
func postBase3GCPassCompleted(reqs []s3fake.RecordedRequest, prefix string, destID backupfmt.DestinationID, hist backupfmt.HistoryRef, wantShards []ids.ShardID, base2Latest map[ids.ShardID]string) bool {
	if len(wantShards) == 0 {
		return false
	}
	wantSet := make(map[ids.ShardID]struct{}, len(wantShards))
	for _, sid := range wantShards {
		if base2Latest[sid] == "" {
			return false
		}
		wantSet[sid] = struct{}{}
	}
	seenBase3 := make(map[ids.ShardID]struct{}, len(wantSet))
	lastBase3Idx := -1
	for i, req := range reqs {
		sid, key, ok := parseBaseFilePutShard(req, prefix)
		if !ok {
			continue
		}
		if _, wanted := wantSet[sid]; !wanted || key <= base2Latest[sid] {
			continue
		}
		if _, already := seenBase3[sid]; !already {
			seenBase3[sid] = struct{}{}
			lastBase3Idx = i
			if len(seenBase3) == len(wantSet) {
				break
			}
		}
	}
	if len(seenBase3) < len(wantSet) {
		return false
	}

	wantFileList := prefix + backupfmt.FilePrefix(destID, hist)
	wantCommitList := prefix + backupfmt.CommitPrefix(destID, hist)
	wantWALList := prefix + backupfmt.WALPrefix(destID, hist)
	wantIncomplete := prefix + backupfmt.DestinationPrefix(destID)
	var listedFiles, listedCommits, listedWAL, listedIncomplete bool
	for _, req := range reqs[lastBase3Idx+1:] {
		if req.Method != http.MethodGet || req.Key != "" || req.Status != http.StatusOK {
			continue
		}
		q, err := url.ParseQuery(req.RawQuery)
		if err != nil {
			continue
		}
		if q.Get("list-type") == "2" && q.Get("continuation-token") == "" {
			switch q.Get("prefix") {
			case wantFileList:
				listedFiles = true
			case wantCommitList:
				listedCommits = true
			case wantWALList:
				listedWAL = true
			}
		}
		if q.Has("uploads") && q.Get("key-marker") == "" && q.Get("prefix") == wantIncomplete {
			listedIncomplete = true
		}
		if listedFiles && listedCommits && listedWAL && listedIncomplete {
			return true
		}
	}
	return false
}

// retentionClock chooses the times to which a run steps the OS clock of the
// server while it waits for retention to delete a base. It never moves the
// clock back.
type retentionClock struct {
	// lastBase is the time at which the newest base became due.
	lastBase backupfmt.UnixNanos
	at       time.Time
	aged     opt.Val[backupfmt.UnixNanos]
	// passSteps counts the steps taken only to make a retention pass due. It is
	// bounded so that the retention floor stays before the burst fence.
	passSteps int
}

func newRetentionClock(lastBase time.Time) *retentionClock {
	return &retentionClock{lastBase: backupfmt.UnixNanos(lastBase.UnixNano()), at: lastBase}
}

// next returns the time to set, once every shard has its newest base.
// passListed says that a retention pass listed the archive after those bases,
// and overdue says that the run waited long enough for the step to matter.
func (c *retentionClock) next(passListed bool, lastClose opt.Val[backupfmt.UnixNanos], overdue bool) opt.Val[time.Time] {
	from := c.at
	if !passListed {
		if !overdue || c.passSteps == backupFaultMaxPassSteps {
			return opt.None[time.Time]()
		}
		c.passSteps++
	} else {
		// A Close must exist before the clock moves past its grace, or the
		// server can stamp it after the step and it never ages.
		closeAt, ok := lastClose.Get()
		if !ok || closeAt < c.lastBase {
			return opt.None[time.Time]()
		}
		if prev, ok := c.aged.Get(); ok && closeAt <= prev {
			return opt.None[time.Time]()
		}
		c.aged = opt.Some(closeAt)
		if t := time.Unix(0, int64(closeAt)).UTC(); t.After(from) {
			from = t
		}
	}
	// Past both the retention pass interval and the grace of a Close.
	c.at = from.Add(time.Hour + time.Minute)
	return opt.Some(c.at)
}

func pickPITRTarget(rng *rand.Rand, tMin, tSafe, minPref, maxPref backupfmt.UnixNanos) (time.Time, error) {
	lo := max(tMin, minPref)
	hi := min(tSafe, maxPref)
	if hi <= lo {
		return time.Time{}, fmt.Errorf("preferred PITR range [%d, %d) does not overlap archive window [%d, %d)", minPref, maxPref, tMin, tSafe)
	}
	span := hi - lo
	if span <= 1 {
		return time.Unix(0, int64(lo)).UTC(), nil
	}
	delta := backupfmt.UnixNanos(rng.Int64N(int64(span)))
	return time.Unix(0, int64(lo+delta)).UTC(), nil
}

type backupSidecarWriter struct {
	path        string
	sidecar     history.BackupSidecar
	nextPreSend int
	nextOp      int
}

func (sw *backupSidecarWriter) record(eventIndex int, plan workload.BackupPreSendPlan, sentAt time.Time) error {
	sw.sidecar.PreSend = append(sw.sidecar.PreSend, history.BackupPreSendRecord{
		Index:      sw.nextPreSend,
		Life:       sw.sidecar.Life,
		Op:         sw.nextOp,
		EventIndex: eventIndex,
		Action:     plan.Action,
		SentAt:     sentAt,
		Marker:     plan.Marker,
	})
	sw.nextPreSend++
	return history.WriteBackupSidecarFile(sw.path, sw.sidecar)
}

func (sw *backupSidecarWriter) recordCausalPair(pair history.BackupCausalPairRecord) error {
	sw.sidecar.CausalPairs = append(sw.sidecar.CausalPairs, pair)
	return history.WriteBackupSidecarFile(sw.path, sw.sidecar)
}

func initExistingBackupDataDir(
	ctx context.Context,
	dir string,
	dataDir string,
	defects []string,
	authSeed opt.Val[uint64],
	at time.Time,
) error {
	initWAL := filepath.Join(dir, fmt.Sprintf("%s-0", removedWALDir))
	if err := os.MkdirAll(initWAL, 0o755); err != nil {
		return fmt.Errorf("create init WAL dir: %w", err)
	}
	ctl, err := listenControl()
	if err != nil {
		return err
	}
	defer func() { _ = ctl.close() }()
	args := serverArgs(dataDir)
	spec := serverSpec{
		Args:              args,
		KeepWAL:           initWAL,
		SmallThresholds:   true,
		Defects:           defects,
		AuthBootstrapSeed: authSeed,
		Scenes:            filepath.Join(dir, "init.scenes"),
	}
	initReq := controlRequest{Op: "clock", Name: testport.OsClock, Set: at.UTC().Format(time.RFC3339Nano)}
	p, err := startServer(ctx, dir, "init.spec.json", spec, ctl, initReq)
	if err != nil {
		return err
	}
	_, sigErr := p.signalRunning(syscall.SIGTERM)
	code, killed, waitErr := p.wait()
	if err := errors.Join(sigErr, waitErr); err != nil {
		return fmt.Errorf("stop init server before unreachable backup boot: %w", err)
	}
	if killed || code != 0 {
		return fmt.Errorf("init server before unreachable backup boot exited code=%d killed=%v stderr=%s", code, killed, p.stderr())
	}
	return nil
}

func startBackupServerLife(
	ctx context.Context,
	dir string,
	life int,
	dataDir string,
	env map[string]string,
	backupURL opt.Val[string],
	defects []string,
	authSeed opt.Val[uint64],
	ctl *controlSocket,
	at opt.Val[time.Time],
	small bool,
) (*serverProcess, error) {
	keepWAL := filepath.Join(dir, fmt.Sprintf("%s-%d", removedWALDir, life))
	if err := os.MkdirAll(keepWAL, 0o755); err != nil {
		return nil, fmt.Errorf("create removed WAL dir: %w", err)
	}
	args := serverArgs(dataDir)
	if u, ok := backupURL.Get(); ok {
		args = append(args, "--backup-url", u, "--backup-retention", backupRetention)
	}
	spec := serverSpec{
		Args:              args,
		KeepWAL:           keepWAL,
		SmallThresholds:   small,
		Defects:           defects,
		Env:               env,
		AuthBootstrapSeed: authSeed,
		Scenes:            filepath.Join(dir, fmt.Sprintf("life-%d.scenes", life)),
	}
	var initReqs []controlRequest
	if ctl != nil {
		if ts, ok := at.Get(); ok {
			initReqs = append(initReqs, controlRequest{Op: "clock", Name: testport.OsClock, Set: ts.UTC().Format(time.RFC3339Nano)})
		}
	}
	return startServer(ctx, dir, fmt.Sprintf("life-%d.spec.json", life), spec, ctl, initReqs...)
}

func setOSClock(ctl *control, at time.Time) (time.Time, error) {
	resp, err := ctl.do(controlRequest{Op: "clock", Name: testport.OsClock, Set: at.UTC().Format(time.RFC3339Nano)})
	if err != nil {
		return time.Time{}, err
	}
	if resp.Now == "" {
		return time.Time{}, errors.New("clock set response omitted now")
	}
	return time.Parse(time.RFC3339Nano, resp.Now)
}

func advanceOSClock(ctl *control, by time.Duration) error {
	_, err := ctl.do(controlRequest{Op: "clock", Name: testport.OsClock, Advance: by.String()})
	return err
}

func sendCheckedOp(ctx context.Context, client *serverClient, life int, op workload.TxOp, rec *recorder, sw *backupSidecarWriter) error {
	end, _, err := client.sendOpEnd(ctx, life, 0, op, "", rec)
	if err != nil {
		return err
	}
	if sw != nil {
		sw.nextOp++
	}
	if end.Outcome != history.OK {
		reason, _ := end.Reason.Get()
		errMsg, _ := end.Error.Get()
		return fmt.Errorf("life %d op %s failed: outcome=%s reason=%s error=%s", life, op.Steps()[0].SQL, end.Outcome, reason, errMsg)
	}
	return nil
}

func sendBackupStep(ctx context.Context, client *serverClient, life int, step workload.BackupStep, sentAt time.Time, rec *recorder, sw *backupSidecarWriter) error {
	if sw != nil {
		if err := sw.record(rec.position(), step.PreSend, sentAt); err != nil {
			return err
		}
	}
	return sendCheckedOp(ctx, client, life, step.Op, rec, sw)
}

func writeArchiveObs(srv *s3fake.Server, prefix, bucket string, life int, at int, sw *backupSidecarWriter) (map[string][]byte, error) {
	dest, objs, ok := readArchive(srv, prefix)
	if !ok {
		return nil, errors.New("archive unavailable or invalid for observation")
	}
	wmLSNs, highTimes, bases, ok := archiveLatestEnds(dest)
	if !ok {
		return nil, errors.New("archive has no restorable commit for observation")
	}
	sw.sidecar.Observations = append(sw.sidecar.Observations, history.BackupObservation{
		Kind: history.ArchiveObservation{
			Life:          life,
			At:            at,
			Bucket:        bucket,
			Prefix:        prefix,
			ObjectCount:   len(objs),
			WatermarkLSNs: wmLSNs,
			HighTimes:     highTimes,
			BaseLSNs:      bases,
		},
	})
	return objs, history.WriteBackupSidecarFile(sw.path, sw.sidecar)
}

func verifyBackupPITRRestore(
	ctx context.Context,
	backupURL string,
	restoredDir string,
	lookupEnv func(string) (string, bool),
	objs map[string][]byte,
	target time.Time,
	expectedCut backupfmt.UnixNanos,
	layout sqlmodel.TenantLayout,
	res *Result,
	sw *backupSidecarWriter,
) error {
	targetNanos := opt.Some(backupfmt.UnixNanos(target.UTC().UnixNano()))
	restoreRes, rerr := boot.Restore(ctx, boot.RestoreOptions{
		From:       backupURL,
		DataDir:    restoredDir,
		ToTime:     opt.Some(target.UTC()),
		LookupEnv:  lookupEnv,
		IsolateEnv: true,
	})
	if rerr != nil {
		obsMode := history.RestoreMode{Kind: history.RestoreModeRestore{PausedAt: opt.None[ids.EpochMicros]()}}
		if gap, ok := errors.AsType[*backup.LSNGapError](rerr); ok {
			sw.sidecar.Observations = append(sw.sidecar.Observations, history.BackupObservation{
				Kind: history.RestoreObservation{
					Life:   sw.sidecar.Life,
					At:     len(res.History),
					Target: targetNanos,
					Mode:   obsMode,
					Outcome: history.RestoreOutcome{Kind: history.RestoreRefusedGap{
						Error: gap.Error(), Shard: gap.ShardID, First: gap.MissingFirst, Last: gap.MissingLast,
					}},
				},
			})
			res.Violations = append(res.Violations, history.Violation{
				Check: history.CheckNameBackup, Invariant: "OP-2", Message: gap.Error(),
			})
			return history.WriteBackupSidecarFile(sw.path, sw.sidecar)
		}
		if archErr, ok := errors.AsType[*backup.ArchiveError](rerr); ok {
			sw.sidecar.Observations = append(sw.sidecar.Observations, history.BackupObservation{
				Kind: history.RestoreObservation{
					Life:   sw.sidecar.Life,
					At:     len(res.History),
					Target: targetNanos,
					Mode:   obsMode,
					Outcome: history.RestoreOutcome{Kind: history.RestoreRefusedArchive{
						Error: archErr.Error(),
					}},
				},
			})
			res.Violations = append(res.Violations, history.Violation{
				Check: history.CheckNameBackup, Invariant: "OP-2", Message: archErr.Error(),
			})
			return history.WriteBackupSidecarFile(sw.path, sw.sidecar)
		}
		return fmt.Errorf("offline boot.Restore failed: %w", rerr)
	}
	sw.sidecar.Observations = append(sw.sidecar.Observations, history.BackupObservation{
		Kind: history.RestoreObservation{
			Life:   sw.sidecar.Life,
			At:     len(res.History),
			Target: targetNanos,
			Mode:   history.RestoreMode{Kind: history.RestoreModeRestore{PausedAt: opt.Some(restoreRes.PausedAt)}},
			Outcome: history.RestoreOutcome{Kind: history.RestorePublished{
				NewDBID: restoreRes.DatabaseHistory.DatabaseID(), RestoredDir: restoredDir,
			}},
		},
	})
	if err := history.WriteBackupSidecarFile(sw.path, sw.sidecar); err != nil {
		return err
	}
	diskSidecar, err := history.ReadBackupSidecarFile(sw.path)
	if err != nil {
		return fmt.Errorf("read backup sidecar: %w", err)
	}
	prefix, err := history.ReconstructBackupPrefix(res.History, diskSidecar)
	if err != nil {
		return fmt.Errorf("reconstruct backup prefix: %w", err)
	}
	findings := checkcore.NewFindings(nil, nil)
	if err := backupcheck.CheckRestore(backupcheck.Input{
		ArchiveObjects: objs,
		RestoredFS:     vfs.OS{},
		RestoredDir:    restoredDir,
		Target:         opt.Some(expectedCut),
		NewHistory:     restoreRes.DatabaseHistory,
		Mode:           backupcheck.ModeRestore{PausedAt: restoreRes.PausedAt},
		Prefix:         opt.Some(prefix),
		Layout:         layout,
		Findings:       findings,
	}); err != nil {
		return fmt.Errorf("backupcheck.CheckRestore: %w", err)
	}
	res.Violations = append(res.Violations, findings.Violations()...)
	res.Scenes.Add(findings.Scenes())
	return nil
}

func makeIncompressibleBytes(seed uint64, size int) []byte {
	out := make([]byte, size)
	x := seed | 1
	for i := range out {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		out[i] = byte(x)
	}
	return out
}

func logHasEvent(stdout, eventName string) bool {
	return strings.Contains(stdout, `"event":"`+eventName+`"`)
}

type archivedWALTime struct {
	lsn  logentry.LSN
	time backupfmt.UnixNanos
	date backupfmt.UnixNanos
}

type markerCommitKey struct {
	table  string
	marker int64
}

type archivedWALLog struct {
	times       map[ids.ShardID][]archivedWALTime
	markerTimes map[markerCommitKey]backupfmt.UnixNanos
}

func (l archivedWALLog) expectedCutStamp(targetDate backupfmt.UnixNanos) (backupfmt.UnixNanos, bool) {
	var best opt.Val[backupfmt.UnixNanos]
	for _, entries := range l.times {
		for _, e := range entries {
			if e.date <= targetDate {
				if cur, ok := best.Get(); !ok || e.time > cur {
					best = opt.Some(e.time)
				}
			}
		}
	}
	return best.Get()
}

type archivedStepRef struct {
	label  string
	table  string
	marker int64
}

func loadArchiveMarkerTables(dest archive.Destination, metaFrames map[logentry.LSN]archive.WALFrame) (map[ids.ObjectID]*catalog.Table, map[ids.ObjectID]string, error) {
	snap, ok := dest.Latest().(archive.Snapshot)
	if !ok {
		return nil, nil, errors.New("archive has no restorable snapshot")
	}
	var metaSnap opt.Val[archive.ShardSnapshot]
	for _, ss := range snap.Shards {
		if ss.ShardID == shardmap.MetaID {
			metaSnap = opt.Some(ss)
			break
		}
	}
	meta, ok := metaSnap.Get()
	if !ok {
		return nil, nil, errors.New("archive missing meta base checkpoint")
	}
	mem := vfs.NewMem()
	const metaDir = "meta"
	if err := vfs.MkdirAll(mem, metaDir); err != nil {
		return nil, nil, err
	}
	for _, f := range meta.Files {
		full := filepath.Join(metaDir, filepath.FromSlash(f.Meta.Path))
		if err := vfs.MkdirAll(mem, filepath.Dir(full)); err != nil {
			return nil, nil, err
		}
		mf, err := mem.Create(full)
		if err != nil {
			return nil, nil, err
		}
		_, werr := mf.Write(f.Data)
		serr := mf.Sync()
		cerr := mf.Close()
		if err := errors.Join(werr, serr, cerr); err != nil {
			return nil, nil, err
		}
	}
	m, err := statemachine.Open(mem, metaDir, statemachine.Options{
		CatalogOnly: true,
		Tables:      kv.Options{Clock: clock.Real{}, Timeline: kv.InspectMode{}},
	})
	if err != nil {
		return nil, nil, fmt.Errorf("open archived meta base checkpoint: %w", err)
	}
	names := map[string]catalog.NameTarget{}
	tablesByID := map[ids.ObjectID]*catalog.Table{}
	putKV := func(k, v []byte) error {
		switch {
		case bytes.HasPrefix(k, keys.Name.Tag()):
			ns, name, err := catalog.DecodeNameKey(k)
			if err != nil || ns != catalog.PublicID {
				return err
			}
			tgt, err := catalog.DecodeNameTarget(v)
			if err != nil {
				return err
			}
			names[name] = tgt
		case bytes.HasPrefix(k, keys.Descriptor.Tag()):
			id, err := catalog.DecodeDescriptorKey(k)
			if err != nil {
				return err
			}
			desc, err := catalog.DecodeDescriptor(id, v)
			if err != nil {
				return err
			}
			if tbl, isTbl := desc.(*catalog.Table); isTbl {
				tablesByID[id] = tbl
			}
		}
		return nil
	}
	metaTables, _ := m.Layers()
	scanErr := metaTables.Scan(nil, nil, putKV)
	closeErr := m.Close()
	if err := errors.Join(scanErr, closeErr); err != nil {
		return nil, nil, fmt.Errorf("scan archived meta catalog: %w", err)
	}
	// Apply meta WAL entries after the base checkpoint so marker tables
	// created after the latest base are resolved too.
	for _, lsn := range slices.Sorted(maps.Keys(metaFrames)) {
		if lsn <= meta.Manifest.CheckpointLSN {
			continue
		}
		fr := metaFrames[lsn]
		entry, err := logentry.DecodeEntry(lsn, fr.Entry)
		if err != nil {
			return nil, nil, fmt.Errorf("decode meta WAL entry LSN %d: %w", lsn, err)
		}
		for _, mut := range entry.Mutations {
			if put, isPut := mut.(logentry.TablePut); isPut {
				if err := putKV(put.Key, put.Value); err != nil {
					return nil, nil, fmt.Errorf("apply meta WAL entry LSN %d: %w", lsn, err)
				}
			}
		}
	}
	wantTables := map[ids.ObjectID]*catalog.Table{}
	wantNames := map[ids.ObjectID]string{}
	for _, name := range []string{workload.MarkerTable, workload.TenantMarkerTable} {
		tgt, has := names[name]
		if !has || tgt.Kind != catalog.KindTable || tablesByID[tgt.ID] == nil {
			return nil, nil, fmt.Errorf("archived meta catalog missing table %q", name)
		}
		wantTables[tgt.ID] = tablesByID[tgt.ID]
		wantNames[tgt.ID] = name
	}
	return wantTables, wantNames, nil
}

func archivedWALCommitTimes(dest archive.Destination) (archivedWALLog, error) {
	byShardLSN := map[ids.ShardID]map[logentry.LSN]archive.WALFrame{}
	for _, ci := range dest.OpenCommits() {
		for _, cf := range ci.Frames {
			if byShardLSN[cf.ShardID] == nil {
				byShardLSN[cf.ShardID] = map[logentry.LSN]archive.WALFrame{}
			}
			byShardLSN[cf.ShardID][cf.Frame.Meta.LSN] = cf.Frame
		}
	}
	markerTables, markerNames, err := loadArchiveMarkerTables(dest, byShardLSN[shardmap.MetaID])
	if err != nil {
		return archivedWALLog{}, err
	}
	times := make(map[ids.ShardID][]archivedWALTime, len(byShardLSN))
	markerTimes := map[markerCommitKey]backupfmt.UnixNanos{}
	for _, sid := range slices.Sorted(maps.Keys(byShardLSN)) {
		m := byShardLSN[sid]
		lsns := slices.Sorted(maps.Keys(m))
		entries := make([]archivedWALTime, 0, len(lsns))
		for _, lsn := range lsns {
			fr := m[lsn]
			entry, err := logentry.DecodeEntry(fr.Meta.LSN, fr.Entry)
			if err != nil {
				return archivedWALLog{}, fmt.Errorf("decode WAL entry shard %q LSN %d: %w", sid, fr.Meta.LSN, err)
			}
			entries = append(entries, archivedWALTime{
				lsn:  lsn,
				time: fr.Meta.Time,
				date: backupfmt.UnixNanos(entry.EntryDate().Time().UnixNano()),
			})
			for _, mut := range entry.Mutations {
				put, isPut := mut.(logentry.TablePut)
				if !isPut || !bytes.HasPrefix(put.Key, keys.TableRow.Tag()) {
					continue
				}
				tid, err := checkcore.RowTable(put.Key)
				if err != nil {
					return archivedWALLog{}, fmt.Errorf("decode table row key shard %q LSN %d: %w", sid, fr.Meta.LSN, err)
				}
				tbl := markerTables[tid]
				if tbl == nil {
					continue
				}
				need := codec.NewNeed(len(tbl.Columns))
				if colIdx := slices.IndexFunc(tbl.Columns, func(c catalog.Column) bool { return c.Name == "id" }); colIdx >= 0 {
					need.Value(colIdx)
				}
				_, row, _, err := checkcore.DecodeRowValues(tbl, put.Key, put.Value, nil, need.Build())
				if err != nil {
					return archivedWALLog{}, fmt.Errorf("decode marker row of %s shard %q LSN %d: %w", markerNames[tid], sid, fr.Meta.LSN, err)
				}
				colIdx := slices.IndexFunc(tbl.Columns, func(c catalog.Column) bool { return c.Name == "id" })
				if colIdx < 0 || colIdx >= len(row) || row[colIdx].Int64 == nil {
					return archivedWALLog{}, fmt.Errorf("marker row of %s shard %q LSN %d missing int64 id column", markerNames[tid], sid, fr.Meta.LSN)
				}
				mk := markerCommitKey{table: markerNames[tid], marker: *row[colIdx].Int64}
				if prev, exists := markerTimes[mk]; exists && prev != fr.Meta.Time {
					return archivedWALLog{}, fmt.Errorf("marker %s/%d committed at distinct times %d and %d", mk.table, mk.marker, prev, fr.Meta.Time)
				}
				markerTimes[mk] = fr.Meta.Time
			}
		}
		times[sid] = entries
	}
	return archivedWALLog{times: times, markerTimes: markerTimes}, nil
}

func checkWALMonotonicAndSplit(log archivedWALLog, early, late archivedStepRef, cut backupfmt.UnixNanos) error {
	for sid, entries := range log.times {
		for i, e := range entries {
			if i > 0 && e.time < entries[i-1].time {
				return fmt.Errorf("shard %q WAL commit time regressed from LSN %d (%d) to LSN %d (%d)", sid, entries[i-1].lsn, entries[i-1].time, e.lsn, e.time)
			}
		}
	}
	earlyTime, ok := log.markerTimes[markerCommitKey{table: early.table, marker: early.marker}]
	if !ok {
		return fmt.Errorf("archived WAL missing early burst step %s (%s marker %d)", early.label, early.table, early.marker)
	}
	lateTime, ok := log.markerTimes[markerCommitKey{table: late.table, marker: late.marker}]
	if !ok {
		return fmt.Errorf("archived WAL missing late burst step %s (%s marker %d)", late.label, late.table, late.marker)
	}
	if cut < earlyTime || cut >= lateTime {
		return fmt.Errorf("PITR cut %d did not fall in [%s=%d, %s=%d)", cut, early.label, earlyTime, late.label, lateTime)
	}
	return nil
}
