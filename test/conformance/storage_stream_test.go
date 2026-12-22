package conformance

import (
	"encoding/json"
	"errors"
	"io/fs"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

const (
	sceneStreamSegmentStarted   = "stream_segment_started"
	sceneStreamSegmentStamped   = "stream_segment_stamped"
	sceneStreamSegmentErased    = "stream_segment_erased"
	sceneStreamMaxAgeExpired    = "stream_max_age_expired"
	defectStreamKeepsPurgedTail = "stream_keeps_purged_tail"
	streamEraseRewriteAge       = 20*time.Hour + time.Second
	streamErasePatience         = 30 * time.Second
	streamCanaryBytes           = 250
	streamKeptBytes             = 20
	streamKeptCount             = 6
)

type streamEraseServer struct {
	s   *osmiaServer
	cl  *client
	ask func(req string) map[string]any
	dir string
}

func startStreamEraseServer(t *testing.T, dir string, defects ...string) *streamEraseServer {
	t.Helper()
	recordServerConfig(t, configSingleNode)
	p, ask := startAsked(t, []string{"--listen", listenAnyPort, "--data-dir", dir})
	ask(`{"op":"threshold","on":true}`)
	for _, d := range defects {
		ask(`{"op":"defect","name":"` + d + `","on":true}`)
	}
	ask(`{"op":"clock","name":"` + faultOSClock + `","set":"` + clockStart + `"}`)
	ask(`{"op":"resume"}`)
	s := awaitServer(t, p)
	return &streamEraseServer{s: s, cl: newClient(t, s, entryGRPC), ask: ask, dir: dir}
}

func (r *streamEraseServer) advance(d time.Duration) {
	r.ask(`{"op":"clock","name":"` + faultOSClock + `","advance":"` + d.String() + `"}`)
}

func (r *streamEraseServer) sceneCount(t *testing.T, name string) float64 {
	t.Helper()
	n, ok := r.ask(`{"op":"scene","name":"` + name + `"}`)["count"].(float64)
	if !ok {
		t.Fatalf("scene %s count is not a number", name)
	}
	return n
}

func (r *streamEraseServer) clearSpace(t *testing.T) (avail, used uint64) {
	t.Helper()
	resp := r.ask(`{"op":"space","name":"disk_space","mode":"clear"}`)
	av, okA := resp["avail_bytes"].(float64)
	us, okU := resp["used_bytes"].(float64)
	if !okA || !okU {
		t.Fatalf("disk_space clear missing byte counts: %+v", resp)
	}
	return uint64(av), uint64(us)
}

func (r *streamEraseServer) setSpaceCap(t *testing.T, capBytes uint64) (avail, used uint64) {
	t.Helper()
	req, err := json.Marshal(map[string]any{
		"op":        "space",
		"name":      "disk_space",
		"mode":      "cap",
		"cap_bytes": capBytes,
		"enospc":    true,
	})
	if err != nil {
		t.Fatal(err)
	}
	resp := r.ask(string(req))
	av, okA := resp["avail_bytes"].(float64)
	us, okU := resp["used_bytes"].(float64)
	if !okA || !okU {
		t.Fatalf("disk_space cap missing byte counts: %+v", resp)
	}
	return uint64(av), uint64(us)
}

func (r *streamEraseServer) stopped(t *testing.T) {
	t.Helper()
	if code := r.s.stop(t); code != 0 {
		t.Fatalf("osmia exited with %d after SIGTERM, want 0", code)
	}
}

func streamAndWALFiles(t *testing.T, dir string) map[string][]byte {
	t.Helper()
	out := map[string][]byte{}
	readDir := func(root string, keep func(rel string) bool) {
		t.Helper()
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if errors.Is(err, fs.ErrNotExist) || (err == nil && d.IsDir()) {
				return nil
			}
			if err != nil {
				return err
			}
			rel, rerr := filepath.Rel(root, path)
			if rerr != nil {
				return rerr
			}
			if !keep(rel) {
				return nil
			}
			b, rerr := os.ReadFile(path)
			if errors.Is(rerr, fs.ErrNotExist) {
				return nil
			}
			if rerr != nil {
				return rerr
			}
			out[path] = b
			return nil
		})
		if err != nil {
			t.Fatalf("walk %s: %v", root, err)
		}
	}
	readDir(filepath.Join(dir, walDir), func(string) bool { return true })
	readDir(filepath.Join(dir, shardsDir), func(rel string) bool {
		parts := strings.Split(rel, string(filepath.Separator))
		return len(parts) >= 2 && parts[1] == "streams"
	})
	return out
}

func streamSpaceBytes(t *testing.T, dir string) uint64 {
	t.Helper()
	var total uint64
	err := filepath.WalkDir(filepath.Join(dir, shardsDir), func(path string, d fs.DirEntry, err error) error {
		if errors.Is(err, fs.ErrNotExist) || (err == nil && d.IsDir()) {
			return nil
		}
		if err != nil {
			return err
		}
		rel, rerr := filepath.Rel(filepath.Join(dir, shardsDir), path)
		if rerr != nil {
			return rerr
		}
		parts := strings.Split(rel, string(filepath.Separator))
		if len(parts) < 2 || parts[1] != "streams" {
			return nil
		}
		info, ierr := d.Info()
		if errors.Is(ierr, fs.ErrNotExist) {
			return nil
		}
		if ierr != nil {
			return ierr
		}
		if info.Size() > 0 {
			total += uint64(info.Size())
		}
		return nil
	})
	if err != nil {
		t.Fatalf("measure stream segment bytes: %v", err)
	}
	return total
}

func emitCanarySQL(t *testing.T, cl *client, tenant, target, body string) {
	t.Helper()
	step := sqlStep("EMIT INTO " + target + " (body) VALUES ('" + body + "')")
	if tenant == "" {
		cl.batch(t, step)
		return
	}
	cl.emitIn(t, tenant, step)
}

// findSameShardTenants emits probe events through a dedicated probe stream and
// discovers three tenant IDs that map to the same shard using only the on-disk
// shard directory layout.
func findSameShardTenants(t *testing.T, r *streamEraseServer, want int) []string {
	t.Helper()
	r.cl.execDDL(t, sqlStep("CREATE STREAM s_probe (ws tk_string, body STRING) TENANT KEY (ws)"))
	byShard := map[string][]string{}
	for i := range 64 {
		tenant := "probe_" + strconv.Itoa(i)
		marker := "PROBE_MARKER_" + strconv.Itoa(i) + "_END"
		emitCanarySQL(t, r.cl, tenant, "s_probe", marker)
		files := streamAndWALFiles(t, r.dir)
		for path, data := range files {
			rel, err := filepath.Rel(filepath.Join(r.dir, shardsDir), path)
			if err != nil || strings.HasPrefix(rel, "..") {
				continue
			}
			shard := strings.Split(rel, string(filepath.Separator))[0]
			if strings.Contains(string(data), marker) {
				byShard[shard] = append(byShard[shard], tenant)
				if len(byShard[shard]) == want {
					r.cl.execDDL(t, sqlStep("DROP STREAM s_probe"))
					return byShard[shard]
				}
				break
			}
		}
	}
	t.Fatalf("could not find %d tenants on the same shard", want)
	return nil
}

func TestStorageStreamErasesPurgedAndDroppedDataWithinLimit(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	r := startStreamEraseServer(t, dir)
	rnd := rand.New(rand.NewPCG(1638, 29))

	r.cl.execDDL(t,
		sqlStep(createTKString),
		sqlStep("CREATE STREAM s_purge (ws tk_string, body STRING) TENANT KEY (ws)"),
		sqlStep("CREATE STREAM s_trunc (ws tk_string, body STRING) TENANT KEY (ws)"),
		sqlStep("CREATE QUEUE q_trunc (ws tk_string, body STRING) TENANT KEY (ws)"),
		sqlStep("CREATE STREAM s_drop (body STRING)"),
		sqlStep("CREATE QUEUE q_drop (body STRING)"),
		sqlStep("CREATE STREAM s_dlq (ws tk_string, body STRING) TENANT KEY (ws) WITH (max_age = '5 seconds')"),
		sqlStep("CREATE CONSUMER c_dlq ON s_dlq"),
	)
	same := findSameShardTenants(t, r, 4)
	purgeTenant, truncTenant, keepTenant, dlqTenant := same[0], same[1], same[2], same[3]

	var gone, kept []string
	newCanary := func(n int) string { return randomLetters(rnd, n) }
	emitMixed := func(target, goneTenant string) {
		g := newCanary(streamCanaryBytes)
		gone = append(gone, g)
		emitCanarySQL(t, r.cl, goneTenant, target, g)
		for range streamKeptCount {
			k := newCanary(streamKeptBytes)
			kept = append(kept, k)
			emitCanarySQL(t, r.cl, keepTenant, target, k)
		}
	}

	// Each mixed stream/queue has 1 purged canary and 6 kept events in the same
	// shard and .seg file (6/7 ≈ 86% live records, above the 50% threshold).
	emitMixed("s_purge", purgeTenant)
	emitMixed("s_trunc", truncTenant)
	emitMixed("q_trunc", truncTenant)

	gDropStream := newCanary(streamCanaryBytes)
	gDropQueue := newCanary(streamCanaryBytes)
	gone = append(gone, gDropStream, gDropQueue)
	emitCanarySQL(t, r.cl, "", "s_drop", gDropStream)
	emitCanarySQL(t, r.cl, "", "q_drop", gDropQueue)

	// Hold a canary event in c_dlq's DLQ, expire it from s_dlq via max_age,
	// and release it only by dropping c_dlq.
	gDLQ := newCanary(streamCanaryBytes)
	gone = append(gone, gDLQ)
	emitCanarySQL(t, r.cl, dlqTenant, "s_dlq", gDLQ)
	cs := r.cl.consume(t, "c_dlq")
	cs.credit(t, 1)
	dlqMsg := cs.next(t)
	r.cl.settleOK(t, termAction(dlqMsg.GetReceipt(), "bad"))
	r.advance(6 * time.Second)
	emitCanarySQL(t, r.cl, dlqTenant, "s_dlq", newCanary(streamKeptBytes))
	if !procrunner.Until(streamErasePatience, func() bool { return r.sceneCount(t, sceneStreamMaxAgeExpired) >= 1 }) {
		t.Fatalf("timed out waiting for max_age expiry of s_dlq before DROP CONSUMER")
	}

	// Issue all logical deletions before advancing past the 12h/20h erasure ages.
	r.cl.batchIn(t, truncTenant,
		sqlStep("TRUNCATE STREAM s_trunc"),
		sqlStep("TRUNCATE QUEUE q_trunc"),
	)
	r.cl.batchIn(t, purgeTenant, sqlStep("PURGE TENANT FORCE"))
	r.cl.execDDL(t,
		sqlStep("DROP STREAM s_drop"),
		sqlStep("DROP QUEUE q_drop"),
		sqlStep("DROP CONSUMER c_dlq"),
	)

	// Wait until retirement stamps all four mixed segments (s_purge, s_trunc,
	// q_trunc, and s_dlq after c_dlq drops in the background) before jumping uptime.
	if !procrunner.Until(streamErasePatience, func() bool { return r.sceneCount(t, sceneStreamSegmentStamped) >= 4 }) {
		t.Fatalf("timed out waiting for erasure stamps before clock jump: stamped=%v", r.sceneCount(t, sceneStreamSegmentStamped))
	}

	fullBytes := streamSpaceBytes(t, dir)
	_, usedBefore := r.clearSpace(t)
	capBytes := usedBefore + 256<<10
	availBefore, _ := r.setSpaceCap(t, capBytes)

	// Advance past 12h tail rotation and 20h rewrite (still well below 24h).
	r.advance(streamEraseRewriteAge)

	var erased float64
	ok := procrunner.Until(streamErasePatience, func() bool {
		erased = r.sceneCount(t, sceneStreamSegmentErased)
		if erased < 3 {
			return false
		}
		return len(holding(streamAndWALFiles(t, dir), gone)) == 0
	})
	afterBytes := streamSpaceBytes(t, dir)
	availAfter, _ := r.setSpaceCap(t, capBytes)
	beforeStop := holding(streamAndWALFiles(t, dir), gone)
	r.stopped(t)

	files := streamAndWALFiles(t, dir)
	if !ok {
		t.Fatalf("timed out waiting for erasure: scene=%v beforeStop=%v remaining=%v all_files=%v", erased, beforeStop, holding(files, gone), slices.Sorted(maps.Keys(files)))
	}
	if paths := holding(files, gone); len(paths) > 0 {
		t.Fatalf("erased canary bytes still present after %s in %v", streamEraseRewriteAge, paths)
	}
	if paths := holding(files, kept); len(paths) == 0 {
		t.Fatal("kept canary bytes missing from all stream files")
	}
	if erased < 3 {
		t.Fatalf("scene %s = %v, want >= 3", sceneStreamSegmentErased, erased)
	}
	goneBytes := uint64(len(gone) * streamCanaryBytes)
	if afterBytes > fullBytes-goneBytes/2 {
		t.Errorf("stream bytes after erase = %d, before = %d (erased payload %d), want <= %d", afterBytes, fullBytes, goneBytes, fullBytes-goneBytes/2)
	}
	t.Logf("erased=%v stream_bytes %d -> %d avail %d -> %d", erased, fullBytes, afterBytes, availBefore, availAfter)
}

func TestStorageStreamDefectKeepsPurgedTailFailsByteScan(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	r := startStreamEraseServer(t, dir, defectStreamKeepsPurgedTail)
	rnd := rand.New(rand.NewPCG(1638, 30))

	r.cl.execDDL(t,
		sqlStep(createTKString),
		sqlStep("CREATE STREAM s_def (ws tk_string, body STRING) TENANT KEY (ws)"),
		sqlStep("CREATE STREAM s_ctrl (ws tk_string, body STRING) TENANT KEY (ws)"),
	)
	same := findSameShardTenants(t, r, 2)
	g := randomLetters(rnd, streamCanaryBytes)
	k := randomLetters(rnd, streamKeptBytes)
	emitCanarySQL(t, r.cl, same[0], "s_def", g)
	emitCanarySQL(t, r.cl, same[1], "s_def", k)

	// Pair s_def with a non-tail mixed segment on the same shard so erasure
	// completion is observable identically whether stream_keeps_purged_tail is ON or OFF.
	c0 := randomLetters(rnd, streamCanaryBytes)
	emitCanarySQL(t, r.cl, same[0], "s_ctrl", c0)
	for range 8 {
		emitCanarySQL(t, r.cl, same[1], "s_ctrl", randomLetters(rnd, 120))
	}
	if got := r.sceneCount(t, sceneStreamSegmentStarted); got < 1 {
		t.Fatalf("expected s_ctrl to roll into a second segment, %s = %v", sceneStreamSegmentStarted, got)
	}

	r.cl.batchIn(t, same[0],
		sqlStep("TRUNCATE STREAM s_def"),
		sqlStep("TRUNCATE STREAM s_ctrl"),
	)
	if !procrunner.Until(streamErasePatience, func() bool { return r.sceneCount(t, sceneStreamSegmentStamped) >= 2 }) {
		t.Fatalf("timed out waiting for erasure stamps before clock jump: stamped=%v", r.sceneCount(t, sceneStreamSegmentStamped))
	}

	r.advance(23*time.Hour + 59*time.Minute)
	ok := procrunner.Until(streamErasePatience, func() bool {
		return r.sceneCount(t, sceneStreamSegmentErased) >= 1 && len(holding(streamAndWALFiles(t, dir), []string{c0})) == 0
	})
	erased := r.sceneCount(t, sceneStreamSegmentErased)
	r.stopped(t)

	files := streamAndWALFiles(t, dir)
	if !ok {
		t.Fatalf("timed out waiting for control non-tail erasure: scene=%v c0_remaining=%v", erased, holding(files, []string{c0}))
	}
	if paths := holding(files, []string{c0}); len(paths) > 0 {
		t.Fatalf("control non-tail canary bytes still present after erasure in %v", paths)
	}
	if paths := holding(files, []string{g}); len(paths) == 0 {
		t.Fatalf("with %s enabled, expected purged tail canary bytes to remain in wal or streams", defectStreamKeepsPurgedTail)
	}
}

func TestStorageStreamLowSpaceRecovers(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	r := startStreamEraseServer(t, dir)
	rnd := rand.New(rand.NewPCG(1638, 31))

	r.cl.execDDL(t,
		sqlStep(createTKString),
		sqlStep("CREATE STREAM s_room (ws tk_string, body STRING) TENANT KEY (ws)"),
	)
	same := findSameShardTenants(t, r, 2)
	g := randomLetters(rnd, streamCanaryBytes)
	gone := []string{g}
	kept := make([]string, 0, streamKeptCount)
	emitCanarySQL(t, r.cl, same[0], "s_room", g)
	for range streamKeptCount {
		k := randomLetters(rnd, streamKeptBytes)
		kept = append(kept, k)
		emitCanarySQL(t, r.cl, same[1], "s_room", k)
	}
	r.cl.batchIn(t, same[0], sqlStep("TRUNCATE STREAM s_room"))
	if !procrunner.Until(streamErasePatience, func() bool { return r.sceneCount(t, sceneStreamSegmentStamped) >= 1 }) {
		t.Fatalf("timed out waiting for erasure stamp before clock jump: stamped=%v", r.sceneCount(t, sceneStreamSegmentStamped))
	}

	fullBytes := streamSpaceBytes(t, dir)
	_, usedBefore := r.clearSpace(t)
	r.setSpaceCap(t, usedBefore+64<<10)

	r.advance(streamEraseRewriteAge)
	ok := procrunner.Until(streamErasePatience, func() bool {
		return r.sceneCount(t, sceneStreamSegmentErased) >= 1 && len(holding(streamAndWALFiles(t, dir), gone)) == 0
	})
	erased := r.sceneCount(t, sceneStreamSegmentErased)
	afterBytes := streamSpaceBytes(t, dir)
	r.stopped(t)
	files := streamAndWALFiles(t, dir)
	if !ok {
		t.Fatalf("timed out waiting for erasure under capped disk space; scene=%v remaining=%v full=%d after=%d files=%v", erased, holding(files, gone), fullBytes, afterBytes, slices.Sorted(maps.Keys(files)))
	}
	if paths := holding(files, kept); len(paths) == 0 {
		t.Fatal("kept canary bytes missing after rewrite under capped disk space")
	}
	if afterBytes >= fullBytes {
		t.Fatalf("stream bytes under capped disk space did not drop: before=%d after=%d", fullBytes, afterBytes)
	}
}
