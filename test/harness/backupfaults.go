package harness

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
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
	backupFaultBaseFenceOffset = 150 * time.Hour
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

func parseBaseManifestPutShard(req s3fake.RecordedRequest, prefix string) (ids.ShardID, string, bool) {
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
	if _, err := backupfmt.ParseObjectKey(rel); err != nil {
		return "", "", false
	}
	rest, ok := strings.CutPrefix(rel, "shards/")
	if !ok {
		return "", "", false
	}
	shardStr, tail, ok := strings.Cut(rest, "/")
	if !ok || !strings.HasPrefix(tail, "bases/") || !strings.HasSuffix(tail, "/manifest.pb") {
		return "", "", false
	}
	return ids.ShardID(shardStr), req.Key, true
}

// postBase3GCPassCompleted reports whether reqs contains a successful base
// manifest PUT newer than base2Latest for every shard in wantShards followed
// by a complete retention GC pass (listing bases for every shard in wantShards
// and then incomplete uploads for shards/, watermarks/single.pb, and marker).
func postBase3GCPassCompleted(reqs []s3fake.RecordedRequest, prefix string, wantShards []ids.ShardID, base2Latest map[ids.ShardID]string) bool {
	if len(wantShards) == 0 {
		return false
	}
	wantSet := make(map[ids.ShardID]struct{}, len(wantShards))
	baseListPrefixes := make(map[string]ids.ShardID, len(wantShards))
	for _, sid := range wantShards {
		if base2Latest[sid] == "" {
			return false
		}
		wantSet[sid] = struct{}{}
		baseListPrefixes[prefix+"shards/"+string(sid)+"/bases/"] = sid
	}
	wantIncomplete := map[string]struct{}{
		prefix + "shards/":              {},
		prefix + "watermarks/single.pb": {},
		prefix + "marker":               {},
	}

	seenBase3 := make(map[ids.ShardID]struct{}, len(wantSet))
	lastBase3Idx := -1
	for i, req := range reqs {
		sid, key, ok := parseBaseManifestPutShard(req, prefix)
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

	listedBases := make(map[ids.ShardID]struct{}, len(wantSet))
	listedIncomplete := make(map[string]struct{}, len(wantIncomplete))
	sawIncomplete := false
	for _, req := range reqs[lastBase3Idx+1:] {
		if req.Method != http.MethodGet || req.Key != "" {
			continue
		}
		q, err := url.ParseQuery(req.RawQuery)
		if err != nil {
			continue
		}
		if q.Get("list-type") == "2" {
			if q.Get("continuation-token") != "" {
				continue
			}
			sid, ok := baseListPrefixes[q.Get("prefix")]
			if !ok {
				continue
			}
			if req.Status != http.StatusOK {
				clear(listedBases)
				clear(listedIncomplete)
				sawIncomplete = false
				continue
			}
			if _, dup := listedBases[sid]; sawIncomplete || dup {
				clear(listedBases)
				clear(listedIncomplete)
				sawIncomplete = false
			}
			listedBases[sid] = struct{}{}
			continue
		}
		if q.Has("uploads") {
			if q.Get("key-marker") != "" {
				continue
			}
			pfx := q.Get("prefix")
			if _, ok := wantIncomplete[pfx]; !ok {
				continue
			}
			if req.Status != http.StatusOK {
				clear(listedBases)
				clear(listedIncomplete)
				sawIncomplete = false
				continue
			}
			sawIncomplete = true
			if len(listedBases) == len(wantSet) {
				listedIncomplete[pfx] = struct{}{}
				if len(listedIncomplete) == len(wantIncomplete) {
					return true
				}
			}
		}
	}
	return false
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
		Target:         targetNanos,
		NewHistory:     restoreRes.DatabaseHistory,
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

type markerCommitKey struct {
	table  string
	marker int64
}

type archivedWALLog struct {
	times       map[ids.ShardID][]archivedWALTime
	markerTimes map[markerCommitKey]backupfmt.UnixNanos
}

type archivedStepRef struct {
	label  string
	table  string
	marker int64
}

func loadArchiveMarkerTables(srv *s3fake.Server, prefix string, metaFrames map[logentry.LSN]backup.DecodedWALFrame) (map[ids.ObjectID]*catalog.Table, map[ids.ObjectID]string, error) {
	bases, ok := readArchiveBaseDetails(srv, prefix)
	if !ok || len(bases[shardmap.MetaID]) == 0 {
		return nil, nil, errors.New("archive missing meta base checkpoint")
	}
	latest := bases[shardmap.MetaID][0]
	for _, b := range bases[shardmap.MetaID][1:] {
		if b.lsn > latest.lsn {
			latest = b
		}
	}
	rawManifest, exists := srv.RawObject(latest.key)
	if !exists {
		return nil, nil, fmt.Errorf("archive missing meta base manifest %s", latest.key)
	}
	_, manifestPayload, err := backupfmt.DecodeEnvelope(rawManifest)
	if err != nil {
		return nil, nil, fmt.Errorf("decode meta base manifest envelope %s: %w", latest.key, err)
	}
	manifest, err := backupfmt.DecodeBaseManifest(manifestPayload)
	if err != nil {
		return nil, nil, fmt.Errorf("decode meta base manifest %s: %w", latest.key, err)
	}
	mem := vfs.NewMem()
	const metaDir = "meta"
	if err := vfs.MkdirAll(mem, metaDir); err != nil {
		return nil, nil, err
	}
	for _, f := range manifest.Files {
		objKey := prefix + "shards/" + string(shardmap.MetaID) + "/objects/" + hex.EncodeToString(f.SHA256[:])
		rawObj, objOK := srv.RawObject(objKey)
		if !objOK {
			return nil, nil, fmt.Errorf("archive missing meta object %s", objKey)
		}
		_, payload, err := backupfmt.DecodeEnvelope(rawObj)
		if err != nil {
			return nil, nil, fmt.Errorf("decode meta object %s: %w", objKey, err)
		}
		full := filepath.Join(metaDir, filepath.FromSlash(f.Path))
		if err := vfs.MkdirAll(mem, filepath.Dir(full)); err != nil {
			return nil, nil, err
		}
		mf, err := mem.Create(full)
		if err != nil {
			return nil, nil, err
		}
		_, werr := mf.Write(payload)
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
		if lsn <= manifest.CheckpointLSN {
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

func archivedWALCommitTimes(srv *s3fake.Server, prefix string) (archivedWALLog, error) {
	byShardLSN := map[ids.ShardID]map[logentry.LSN]backup.DecodedWALFrame{}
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
			return archivedWALLog{}, fmt.Errorf("decode WAL envelope %s: %w", k, err)
		}
		frames, err := backup.DecodeWALFrames(payload)
		if err != nil {
			return archivedWALLog{}, fmt.Errorf("decode WAL frames in %s: %w", k, err)
		}
		sid := ids.ShardID(shardStr)
		if byShardLSN[sid] == nil {
			byShardLSN[sid] = map[logentry.LSN]backup.DecodedWALFrame{}
		}
		for _, fr := range frames {
			byShardLSN[sid][fr.Meta.LSN] = fr
		}
	}
	markerTables, markerNames, err := loadArchiveMarkerTables(srv, prefix, byShardLSN[shardmap.MetaID])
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
			entries = append(entries, archivedWALTime{lsn: lsn, time: fr.Meta.Time})
			entry, err := logentry.DecodeEntry(fr.Meta.LSN, fr.Entry)
			if err != nil {
				return archivedWALLog{}, fmt.Errorf("decode WAL entry shard %q LSN %d: %w", sid, fr.Meta.LSN, err)
			}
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
