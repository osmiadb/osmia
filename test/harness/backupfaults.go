package harness

import (
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/backup"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/server/boot"
	"github.com/osmiadb/osmia/internal/testkit/s3fake"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/backupcheck"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// Parent-observed scene names owned exclusively by the backup destination
// fault drivers. Restore scenes (SceneRestorePITR, SceneRestoreRefLSNAndOutbox)
// belong solely to check/backupcheck, and quiesce scenes belong solely to
// check/quiescecheck.
const (
	SceneBackupUnreachableRecovered = "backup_unreachable_recovered"
	SceneBackupKillInBaseUpload     = "backup_kill_in_base_upload"
	SceneBackupRetentionGC          = "backup_retention_gc"
	SceneBackupTornUploadRetried    = "backup_torn_upload_retried"
	SceneBackupDestinationInUse     = "backup_destination_in_use"
	SceneCloneOnlineQuiesced        = "clone_online_quiesced"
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
}

const (
	backupFaultBasePeriodicGap = 156*time.Hour + time.Minute
	backupFaultLargeRowBytes   = 3 << 20
	backupFaultLargeRows       = 3
	backupFaultTearBytes       = 64
	backupFaultCloneBurstOps   = 3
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

func readArchiveBaseDetails(srv *s3fake.Server, prefix string) (map[ids.ShardID][]archiveBaseDetail, bool) {
	out := map[ids.ShardID][]archiveBaseDetail{}
	for _, k := range srv.Keys() {
		rel, hasPfx := strings.CutPrefix(k, prefix)
		if !hasPfx || !strings.HasPrefix(rel, "shards/") || !strings.Contains(rel, "/bases/") || !strings.HasSuffix(rel, "/manifest.pb") {
			continue
		}
		raw, exists := srv.RawObject(k)
		if !exists {
			continue
		}
		_, payload, err := backupfmt.DecodeEnvelope(raw)
		if err != nil {
			continue
		}
		m, err := backupfmt.DecodeBaseManifest(payload)
		if err != nil {
			continue
		}
		out[m.ShardID] = append(out[m.ShardID], archiveBaseDetail{key: k, cutTime: m.CutTime, lsn: m.CheckpointLSN})
	}
	return out, len(out) > 0
}

func archiveWindow(srv *s3fake.Server, prefix string, wantShards []ids.ShardID) (tMin, tSafe backupfmt.UnixNanos, ok bool) {
	wm, _, wmOK := readArchiveWatermarks(srv, prefix)
	if !wmOK {
		return 0, 0, false
	}
	wmByShard := make(map[ids.ShardID]backupfmt.ShardWatermark, len(wm.Watermarks))
	for _, sw := range wm.Watermarks {
		wmByShard[sw.ShardID] = sw
	}
	bases, baseOK := readArchiveBaseDetails(srv, prefix)
	if !baseOK {
		return 0, 0, false
	}
	for i, sid := range wantShards {
		sb := bases[sid]
		sw, hasWM := wmByShard[sid]
		if len(sb) == 0 || !hasWM {
			return 0, 0, false
		}
		minCut := sb[0].cutTime
		for _, b := range sb[1:] {
			minCut = min(minCut, b.cutTime)
		}
		if i == 0 {
			tMin, tSafe = minCut, sw.HighTime
		} else {
			tMin = max(tMin, minCut)
			tSafe = min(tSafe, sw.HighTime)
		}
	}
	return tMin, tSafe, tSafe > tMin
}

func watermarksAtOrPast(srv *s3fake.Server, prefix string, wantShards []ids.ShardID, floor backupfmt.UnixNanos) bool {
	wm, bases, ok := readArchiveWatermarks(srv, prefix)
	if !ok {
		return false
	}
	wmByShard := make(map[ids.ShardID]backupfmt.ShardWatermark, len(wm.Watermarks))
	for _, sw := range wm.Watermarks {
		wmByShard[sw.ShardID] = sw
	}
	for _, sid := range wantShards {
		sw, exists := wmByShard[sid]
		if !exists || sw.HighTime < floor || len(bases[sid]) == 0 {
			return false
		}
	}
	return true
}

func allShardsHaveBases(srv *s3fake.Server, prefix string, wantShards []ids.ShardID) bool {
	if _, ok := srv.RawObject(prefix + "marker"); !ok {
		return false
	}
	_, bases, ok := readArchiveWatermarks(srv, prefix)
	if !ok {
		return false
	}
	for _, sid := range wantShards {
		if len(bases[sid]) == 0 {
			return false
		}
	}
	return true
}

func latestBaseManifestKeys(srv *s3fake.Server, prefix string) map[ids.ShardID]string {
	out := map[ids.ShardID]string{}
	bases, ok := readArchiveBaseDetails(srv, prefix)
	if !ok {
		return out
	}
	for sid, list := range bases {
		for _, b := range list {
			if b.key > out[sid] {
				out[sid] = b.key
			}
		}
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

func pickPITRTarget(rng *rand.Rand, tMin, tSafe, minPref, maxPref backupfmt.UnixNanos) time.Time {
	lo := max(tMin, minPref)
	hi := min(tSafe, maxPref)
	if hi <= lo {
		lo, hi = tMin, tSafe
	}
	span := hi - lo
	if span <= 1 {
		return time.Unix(0, int64(lo)).UTC()
	}
	delta := backupfmt.UnixNanos(rng.Int64N(int64(span)))
	return time.Unix(0, int64(lo+delta)).UTC()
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
	wm, bases, ok := readArchiveWatermarks(srv, prefix)
	if !ok {
		return nil, errors.New("archive watermarks unavailable for observation")
	}
	wmLSNs := make(map[ids.ShardID]logentry.LSN, len(wm.Watermarks))
	highTimes := make(map[ids.ShardID]backupfmt.UnixNanos, len(wm.Watermarks))
	for _, s := range wm.Watermarks {
		wmLSNs[s.ShardID] = s.ShippedLSN
		highTimes[s.ShardID] = s.HighTime
	}
	objs := collectPrefixedS3Objects(srv, prefix)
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
		obsMode := history.RestoreMode{Kind: history.RestoreModePlain{}}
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
			Mode:   history.RestoreMode{Kind: history.RestoreModePlain{}},
			Outcome: history.RestoreOutcome{Kind: history.RestorePublished{
				NewDBID: restoreRes.DatabaseID, RestoredDir: restoredDir,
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
		Target:         targetNanos,
		NewDBID:        restoreRes.DatabaseID,
		Mode:           backupcheck.ModeRestore{},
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
}

func archivedWALCommitTimes(srv *s3fake.Server, prefix string) (map[ids.ShardID][]archivedWALTime, error) {
	byShardLSN := map[ids.ShardID]map[logentry.LSN]backupfmt.UnixNanos{}
	for _, k := range srv.Keys() {
		rel, ok := strings.CutPrefix(k, prefix)
		if !ok || !strings.HasPrefix(rel, "shards/") || !strings.HasSuffix(rel, ".wal") {
			continue
		}
		rest := strings.TrimPrefix(rel, "shards/")
		shardStr, tail, ok := strings.Cut(rest, "/")
		if !ok || !strings.HasPrefix(tail, "wal/") {
			continue
		}
		raw, exists := srv.RawObject(k)
		if !exists {
			continue
		}
		_, payload, err := backupfmt.DecodeEnvelope(raw)
		if err != nil {
			return nil, fmt.Errorf("decode WAL envelope %s: %w", k, err)
		}
		sid := ids.ShardID(shardStr)
		if byShardLSN[sid] == nil {
			byShardLSN[sid] = map[logentry.LSN]backupfmt.UnixNanos{}
		}
		off := 0
		for off < len(payload) {
			if len(payload)-off < 4 {
				return nil, fmt.Errorf("truncated WAL frame in %s at %d", k, off)
			}
			metaLen := int(binary.LittleEndian.Uint32(payload[off : off+4]))
			off += 4
			if metaLen < 0 || len(payload)-off < metaLen+4 {
				return nil, fmt.Errorf("truncated WAL metadata in %s at %d", k, off)
			}
			meta, err := backupfmt.DecodeWalEntryMeta(payload[off : off+metaLen])
			if err != nil {
				return nil, fmt.Errorf("decode WAL metadata in %s at %d: %w", k, off, err)
			}
			off += metaLen
			entryLen := int(binary.LittleEndian.Uint32(payload[off : off+4]))
			off += 4
			if entryLen < 0 || len(payload)-off < entryLen+4 {
				return nil, fmt.Errorf("truncated WAL entry in %s at %d", k, off)
			}
			off += entryLen + 4
			byShardLSN[sid][meta.LSN] = meta.Time
		}
	}
	out := make(map[ids.ShardID][]archivedWALTime, len(byShardLSN))
	for sid, m := range byShardLSN {
		entries := make([]archivedWALTime, 0, len(m))
		for lsn, ts := range m {
			entries = append(entries, archivedWALTime{lsn: lsn, time: ts})
		}
		slices.SortFunc(entries, func(a, b archivedWALTime) int { return cmp.Compare(a.lsn, b.lsn) })
		out[sid] = entries
	}
	return out, nil
}

func checkWALMonotonicAndSplit(times map[ids.ShardID][]archivedWALTime, cut backupfmt.UnixNanos) error {
	var sawBefore, sawAfter bool
	for sid, entries := range times {
		for i, e := range entries {
			if i > 0 && e.time < entries[i-1].time {
				return fmt.Errorf("shard %q WAL commit time regressed from LSN %d (%d) to LSN %d (%d)", sid, entries[i-1].lsn, entries[i-1].time, e.lsn, e.time)
			}
			if e.time < cut {
				sawBefore = true
			}
			if e.time > cut {
				sawAfter = true
			}
		}
	}
	if !sawBefore || !sawAfter {
		return fmt.Errorf("PITR cut %d did not fall strictly inside archived WAL commits (sawBefore=%t sawAfter=%t)", cut, sawBefore, sawAfter)
	}
	return nil
}

func parseWALSpanFile(name string) (first, last logentry.LSN, ok bool) {
	span, found := strings.CutSuffix(name, ".wal")
	if !found {
		return 0, 0, false
	}
	a, b, found := strings.Cut(span, "-")
	if !found {
		return 0, 0, false
	}
	f, ferr := strconv.ParseUint(a, 10, 64)
	l, lerr := strconv.ParseUint(b, 10, 64)
	if ferr != nil || lerr != nil {
		return 0, 0, false
	}
	return logentry.LSN(f), logentry.LSN(l), f <= l
}
