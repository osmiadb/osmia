package conformance

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

const sceneOutboxUpkeepQuiet = "outbox_upkeep_quiet"

// outboxClock tracks the stopped os_clock of a test-only server so every
// advance keeps the test's virtual timestamp exact.
type outboxClock struct {
	control func(string)
	ask     func(string) map[string]any
	t0      time.Time
	now     time.Time
}

func (c *outboxClock) offset() time.Duration {
	return c.now.Sub(c.t0)
}

func (c *outboxClock) step(d time.Duration) {
	if d <= 0 {
		return
	}
	advanceClock(c.control, d)
	c.now = c.now.Add(d)
}

func (c *outboxClock) stepToward(d time.Duration, limit time.Time) {
	if !c.now.Before(limit) {
		return
	}
	c.step(min(d, limit.Sub(c.now)))
}

func (c *outboxClock) upkeepQuietCount(t *testing.T) float64 {
	t.Helper()
	n, ok := c.ask(`{"op":"scene","name":"` + sceneOutboxUpkeepQuiet + `"}`)["count"].(float64)
	if !ok {
		t.Fatalf("the scene request for %s got no count", sceneOutboxUpkeepQuiet)
	}
	return n
}

func (c *outboxClock) awaitUpkeepAt(t *testing.T, target, maxAt time.Time) {
	t.Helper()
	before := c.upkeepQuietCount(t)
	c.step(target.Sub(c.now))
	if !procrunner.Until(processLimit, func() bool {
		if c.upkeepQuietCount(t) > before {
			return true
		}
		c.stepToward(time.Second, maxAt)
		procrunner.WaitWallClockAdvance(t, 200*time.Millisecond)
		return false
	}) {
		t.Fatalf("outbox upkeep did not reach quiet after %s (offset %s)", target.Sub(c.t0), c.offset())
	}
}

// startOutboxErasureServer starts a durable test-only server with default
// thresholds (so large values > 16 KiB split into .value files) and os_clock
// stopped at clockStart.
func startOutboxErasureServer(t *testing.T, dir string) (*osmiaServer, *outboxClock) {
	t.Helper()
	t0, err := time.Parse(time.RFC3339, clockStart)
	if err != nil {
		t.Fatalf("parse clockStart %q: %v", clockStart, err)
	}
	recordServerConfig(t, configSingleNode)
	p, ask := startAsked(t, []string{"--listen", listenAnyPort, "--data-dir", dir})
	control := func(req string) { ask(req) }
	control(`{"op":"clock","name":"` + faultOSClock + `","set":"` + clockStart + `"}`)
	control(`{"op":"resume"}`)
	return awaitServer(t, p), &outboxClock{control: control, ask: ask, t0: t0, now: t0}
}

// collectOutboxScanFiles reads wal/, ref_kv/, and shards/*/{kv,streams}/,
// ignoring files removed concurrently by background compaction or checkpointing.
func collectOutboxScanFiles(t *testing.T, dir string, exts ...string) map[string][]byte {
	t.Helper()
	out := map[string][]byte{}
	roots := []string{
		filepath.Join(dir, walDir),
		filepath.Join(dir, "ref_kv"),
	}
	shardsPath := filepath.Join(dir, shardsDir)
	entries, err := os.ReadDir(shardsPath)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("read shards dir: %v", err)
	}
	for _, ent := range entries {
		if !ent.IsDir() {
			continue
		}
		roots = append(roots,
			filepath.Join(shardsPath, ent.Name(), "kv"),
			filepath.Join(shardsPath, ent.Name(), "streams"),
		)
	}
	for _, root := range roots {
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			if err != nil || d.IsDir() {
				return err
			}
			if len(exts) > 0 && !slices.ContainsFunc(exts, func(ext string) bool { return strings.HasSuffix(path, ext) }) {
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
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("scan %s: %v", root, err)
		}
	}
	return out
}

func findByteMarkers(files map[string][]byte, markers [][]byte) []string {
	var hits []string
	for path, data := range files {
		for _, m := range markers {
			if bytes.Contains(data, m) {
				hits = append(hits, path)
				break
			}
		}
	}
	slices.Sort(hits)
	return hits
}

func outboxDiskFullCount(t *testing.T, cl *client) int {
	t.Helper()
	rows := cl.queryNotRecorded(t, "", "CROSS TENANT SELECT last_error_reason FROM system.outbox")
	n := 0
	for _, r := range rows {
		if r.GetValues()[0].GetStringValue() == "DISK_FULL" {
			n++
		}
	}
	return n
}

func parseReturnedUUIDBytes(t *testing.T, step *osmiav1.StepResult) []byte {
	t.Helper()
	rows := step.GetRows().GetRows()
	if len(rows) != 1 || len(rows[0].GetValues()) != 1 {
		t.Fatalf("expected 1 returning UUID row, got %v", rows)
	}
	u, err := uuid.Parse(rows[0].GetValues()[0].GetUuidValue())
	if err != nil {
		t.Fatalf("parse returned event UUID %q: %v", rows[0].GetValues()[0].GetUuidValue(), err)
	}
	b := u[:]
	return bytes.Clone(b)
}

// TestOutboxDiskFullHoldRecoveryAndErasureBounds verifies two promises on a
// durable server with default thresholds:
//  1. A DISK_FULL destination shard holds OutboxDeliver with
//     last_error_reason = 'DISK_FULL', and clearing DISK_FULL immediately
//     resumes delivery via WakeAllDiskRecovered with zero loss and zero
//     duplicates.
//  2. Both a >256-gap (300-gap) partial-hour outbox_payload set (covering
//     inline .data and >16 KiB .value files) and retired_dedup canary bytes
//     physically erase from wal/ in < 1h and from wal/, ref_kv/, and
//     shards/*/{kv,streams}/ in < 24h during DISK_FULL with zero later writes.
func TestOutboxDiskFullHoldRecoveryAndErasureBounds(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	s, clk := startOutboxErasureServer(t, dir)
	cl := newClient(t, s, entryGRPC)

	cl.execDDL(t,
		sqlStep(createTKString),
		sqlStep("CREATE STREAM q_gap (ws tk_string, kind STRING, body STRING) TENANT KEY (ws)"),
		sqlStep("CREATE STREAM q_live (ws tk_string, kind STRING, body STRING) TENANT KEY (ws)"),
		sqlStep("CREATE CONSUMER cq ON q_live"),
	)

	const (
		groups         = 300
		batchReceivers = 10
		dataBodyBytes  = 2 << 10
		valBodyBytes   = 32 << 10
	)
	rnd := rand.New(rand.NewPCG(29, 1641))
	controlled(t, cl, "PAUSE OUTBOX", true)

	// Emit one inline (.data) event and one >16 KiB (.value) event per receiver
	// from a single sender tenant in hour 0. Total large values: 300 * 32 KiB
	// = 9.6 MiB > ValueSplitMin (8 MiB), guaranteeing .value file creation.
	var dataMarkers, valueMarkers, retiredMarkers [][]byte
	for start := 0; start < groups; start += batchReceivers {
		end := min(start+batchReceivers, groups)
		var steps []*osmiav1.SqlStep
		for i := start; i < end; i++ {
			dst := fmt.Sprintf("r_%03d", i)
			dTag := fmt.Sprintf("obx-data-%03d-%s", i, randomLetters(rnd, 24))
			vTag := fmt.Sprintf("obx-val-%03d-%s", i, randomLetters(rnd, 24))
			dBody := dTag + randomLetters(rnd, dataBodyBytes-len(dTag))
			vBody := vTag + randomLetters(rnd, valBodyBytes-len(vTag))
			dataMarkers = append(dataMarkers, []byte(dTag))
			valueMarkers = append(valueMarkers, []byte(vTag))
			steps = append(steps,
				sqlStep("EMIT ASYNC INTO q_gap (ws, kind, body) VALUES ($p1, 'd', $p2) RETURNING _event_id", stringValue(dst), stringValue(dBody)),
				sqlStep("EMIT ASYNC INTO q_gap (ws, kind, body) VALUES ($p1, 'v', $p2) RETURNING _event_id", stringValue(dst), stringValue(vBody)),
			)
		}
		res := cl.emitIn(t, "snd", steps...)
		for _, step := range res {
			retiredMarkers = append(retiredMarkers, parseReturnedUUIDBytes(t, step))
		}
	}

	// Flush hour-0 dead events to KV .data and .value files (00:31).
	clk.step(31 * time.Minute)
	if !procrunner.Until(processLimit, func() bool {
		dataHits := findByteMarkers(collectOutboxScanFiles(t, dir, ".data"), dataMarkers)
		valHits := findByteMarkers(collectOutboxScanFiles(t, dir, ".value"), valueMarkers)
		if len(dataHits) > 0 && len(valHits) > 0 {
			return true
		}
		clk.step(time.Second)
		procrunner.WaitWallClockAdvance(t, 200*time.Millisecond)
		return false
	}) {
		t.Fatal("dead outbox_payload canaries were not flushed to both .data and .value files before resume")
	}

	// Deliver, ack, and retire all 600 events in hour 0, then drop q_gap so
	// its delivered stream segments reclaim independently while leaving the 300
	// dead outbox_payload and 600 retired_dedup entries in KV.
	controlled(t, cl, "RESUME OUTBOX", true)
	eventually(t, "all 600 initial events delivered and retired", func() bool {
		return len(outboxRows(t, cl)) == 0
	})
	cl.execDDL(t, sqlStep("DROP STREAM q_gap"))
	deletedAt := clk.now

	// Pause and emit 300 live events to q_live (object ID > q_gap) in the same
	// hour 0. Because OutboxPayloadKey orders by (hour, src, dst, target, pos),
	// dead q_gap and live q_live keys interleave into 300+ disjoint dead gaps
	// (> MaxSweepRanges = 256) in outbox_payload.
	controlled(t, cl, "PAUSE OUTBOX", true)
	wantLive := make(map[string]bool, groups)
	for start := 0; start < groups; start += 30 {
		end := min(start+30, groups)
		var steps []*osmiav1.SqlStep
		for i := start; i < end; i++ {
			dst := fmt.Sprintf("r_%03d", i)
			tag := fmt.Sprintf("live-%03d", i)
			wantLive[dst+":"+tag] = true
			steps = append(steps, sqlStep("EMIT ASYNC INTO q_live (ws, kind, body) VALUES ($p1, 'live', $p2)", stringValue(dst), stringValue(tag)))
		}
		cl.emitIn(t, "snd", steps...)
	}

	// Advance to 01:02 (31m after ack/retire, < 1h from deletion): checkpoint
	// flushes retired_dedup into .data, reclaims the dropped q_gap stream dirs,
	// and truncates old WAL segments.
	walDeadline := deletedAt.Add(time.Hour)
	walTickCap := walDeadline.Add(-time.Second)
	clk.step(31 * time.Minute)
	var lastRet, lastWal []string
	if !procrunner.Until(30*time.Second, func() bool {
		retHits := findByteMarkers(collectOutboxScanFiles(t, dir, ".data"), retiredMarkers)
		var walHits []string
		walFiles := collectOutboxScanFiles(t, dir, ".wal")
		walHits = append(walHits, findByteMarkers(walFiles, dataMarkers)...)
		walHits = append(walHits, findByteMarkers(walFiles, valueMarkers)...)
		walHits = append(walHits, findByteMarkers(walFiles, retiredMarkers)...)
		lastRet, lastWal = retHits, walHits
		if len(retHits) > 0 && len(walHits) == 0 {
			return true
		}
		clk.stepToward(time.Second, walTickCap)
		procrunner.WaitWallClockAdvance(t, 200*time.Millisecond)
		return false
	}) {
		var walNames []string
		for p := range collectOutboxScanFiles(t, dir, ".wal") {
			walNames = append(walNames, filepath.Base(p))
		}
		slices.Sort(walNames)
		t.Fatalf("expected retired_dedup canaries in .data and dead canaries absent from wal/ within < 1h of deletion: offset=%s fromDeletion=%s ret=%d walFiles=%v walHits=%v",
			clk.offset(), clk.now.Sub(deletedAt), len(lastRet), walNames, lastWal)
	}
	if !clk.now.Before(walDeadline) {
		t.Fatalf("dead canaries cleared wal/ at +%s from deletion (offset %s), want < 1h",
			clk.now.Sub(deletedAt), clk.offset())
	}

	// Fence all 300 receivers before RESUME OUTBOX (which is rejected while
	// DISK_FULL) so delivery stalls at TENANT_FENCED until DISK_FULL is active
	// and UNFENCE TENANT (admitted while DISK_FULL) wakes every group straight
	// into the receiver DISK_FULL gate.
	for i := range groups {
		dst := fmt.Sprintf("r_%03d", i)
		if out := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
			Tenant:     tenantKey(dst),
			FenceToken: fenceToken(dst),
			Steps:      []*osmiav1.SqlStep{sqlStep("FENCE TENANT")},
		}); out.code != 0 {
			t.Fatalf("FENCE TENANT %s: %s", dst, out)
		}
	}
	controlled(t, cl, "RESUME OUTBOX", true)
	eventually(t, "all 300 pending groups held with TENANT_FENCED", func() bool {
		rows := cl.queryNotRecorded(t, "", "CROSS TENANT SELECT last_error_reason FROM system.outbox")
		n := 0
		for _, r := range rows {
			if r.GetValues()[0].GetStringValue() == "TENANT_FENCED" {
				n++
			}
		}
		return n == groups
	})

	// Enter DISK_FULL, then unfence all 300 receivers so every pending group
	// immediately hits the receiver DISK_FULL gate.
	stopBytes := uint64(gauge(t, s, "osmia_disk_write_stop_bytes"))
	if stopBytes == 0 {
		t.Fatal("osmia_disk_write_stop_bytes = 0 on durable server")
	}
	fullAvail := stopBytes / 2
	clk.control(fmt.Sprintf(`{"op":"space","name":"disk_space","mode":"avail","avail_bytes":%d}`, fullAvail))
	for i := range groups {
		dst := fmt.Sprintf("r_%03d", i)
		if out := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
			Tenant:     tenantKey(dst),
			FenceToken: fenceToken(dst),
			Steps:      []*osmiav1.SqlStep{sqlStep("UNFENCE TENANT")},
		}); out.code != 0 {
			t.Fatalf("UNFENCE TENANT %s during DISK_FULL: %s", dst, out)
		}
	}

	// Confirm receiver DISK_FULL holds all 300 pending groups with DISK_FULL.
	eventually(t, "all 300 pending groups held with DISK_FULL", func() bool {
		return outboxDiskFullCount(t, cl) == groups
	})

	// Let outbox upkeep finish partial-hour outbox_payload sweep (02:05) and
	// retired_dedup sweep (03:05) before pacing forward so RangeDeleted is
	// anchored early under CPU load.
	clk.awaitUpkeepAt(t, clk.t0.Add(2*time.Hour+5*time.Minute), clk.t0.Add(2*time.Hour+20*time.Minute))
	clk.awaitUpkeepAt(t, clk.t0.Add(3*time.Hour+5*time.Minute), clk.t0.Add(3*time.Hour+20*time.Minute))

	// Pace virtual time in bounded 15m steps up to 23:55 (and 1s ticks up to
	// 23:59, strictly < 24h) so outbox upkeep, KV urgent rewrites, and periodic
	// 30m checkpoints all run across the < 24h window under DISK_FULL with zero
	// later client writes.
	const (
		erasureStep     = 15 * time.Minute
		erasureTick     = time.Second
		erasureWait     = 200 * time.Millisecond
		erasureStepCap  = 23*time.Hour + 55*time.Minute
		erasureHardCap  = 23*time.Hour + 59*time.Minute
		erasureDeadline = 24 * time.Hour
	)
	stepCap := clk.t0.Add(erasureStepCap)
	hardCap := clk.t0.Add(erasureHardCap)
	deadline := clk.t0.Add(erasureDeadline)
	var dataHits, valHits, retHits []string
	if !procrunner.Until(processLimit, func() bool {
		files := collectOutboxScanFiles(t, dir)
		dataHits = findByteMarkers(files, dataMarkers)
		valHits = findByteMarkers(files, valueMarkers)
		retHits = findByteMarkers(files, retiredMarkers)
		if len(dataHits) == 0 && len(valHits) == 0 && len(retHits) == 0 {
			return true
		}
		if clk.now.Before(stepCap) {
			clk.stepToward(erasureStep, stepCap)
		} else {
			clk.stepToward(erasureTick, hardCap)
		}
		procrunner.WaitWallClockAdvance(t, erasureWait)
		return false
	}) {
		t.Fatalf("dead outbox/retired canary bytes remained under DISK_FULL before 24h: offset=%s deletedFiles=%v unverifiedOldestAgeSeconds=%v data=%v val=%v ret=%v",
			clk.offset(),
			gauge(t, s, "osmia_storage_deleted_data_files"),
			gauge(t, s, "osmia_storage_unverified_oldest_age_seconds"),
			dataHits, valHits, retHits,
		)
	}
	if !clk.now.Before(deadline) {
		t.Fatalf("dead outbox/retired canary bytes erased at offset %s, want < 24h", clk.offset())
	}

	// Clear DISK_FULL and confirm WakeAllDiskRecovered delivers all 300 live
	// events immediately with zero loss and zero duplicates.
	clk.control(`{"op":"space","name":"disk_space","mode":"clear"}`)
	eventually(t, "all 300 held groups delivered after recovery", func() bool {
		return len(outboxRows(t, cl)) == 0
	})

	cs := cl.consume(t, "cq")
	cs.credit(t, groups+10)
	got := cs.take(t, groups)
	cs.quiet(t)
	cs.close(t)
	if len(got) != groups {
		t.Fatalf("consumed %d events after recovery, want %d", len(got), groups)
	}
	seen := make(map[string]bool, groups)
	for _, m := range got {
		key := m.GetTenant().GetId() + ":" + deliveredValue(m, "body").GetStringValue()
		if !wantLive[key] {
			t.Fatalf("unexpected or corrupted event after recovery: %q", key)
		}
		if seen[key] {
			t.Fatalf("duplicate event after recovery: %q", key)
		}
		seen[key] = true
	}
	if code := s.stop(t); code != 0 {
		t.Fatalf("server exited with %d, want 0", code)
	}
}
