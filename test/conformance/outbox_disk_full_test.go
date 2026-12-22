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

// startOutboxErasureServer starts a durable test-only server with default
// thresholds (so large values > 16 KiB split into .value files) and os_clock
// stopped at clockStart.
func startOutboxErasureServer(t *testing.T, dir string) (*osmiaServer, func(string)) {
	t.Helper()
	recordServerConfig(t, configSingleNode)
	p, control := startControlled(t, []string{"--listen", listenAnyPort, "--data-dir", dir})
	control(`{"op":"clock","name":"` + faultOSClock + `","set":"` + clockStart + `"}`)
	control(`{"op":"resume"}`)
	return awaitServer(t, p), control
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
	s, control := startOutboxErasureServer(t, dir)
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
	advanceClock(control, 31*time.Minute)
	if !procrunner.Until(processLimit, func() bool {
		advanceClock(control, time.Second)
		dataHits := findByteMarkers(collectOutboxScanFiles(t, dir, ".data"), dataMarkers)
		valHits := findByteMarkers(collectOutboxScanFiles(t, dir, ".value"), valueMarkers)
		if len(dataHits) > 0 && len(valHits) > 0 {
			return true
		}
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

	// Advance to 01:02 (31m after ack/retire, < 1h): checkpoint flushes
	// retired_dedup into .data, reclaims the dropped q_gap stream dirs, and
	// truncates old WAL segments.
	advanceClock(control, 31*time.Minute)
	var lastRet, lastWal []string
	if !procrunner.Until(30*time.Second, func() bool {
		advanceClock(control, time.Second)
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
		procrunner.WaitWallClockAdvance(t, 200*time.Millisecond)
		return false
	}) {
		var walNames []string
		for p := range collectOutboxScanFiles(t, dir, ".wal") {
			walNames = append(walNames, filepath.Base(p))
		}
		slices.Sort(walNames)
		t.Fatalf("expected retired_dedup canaries in .data and dead canaries absent from wal/ within < 1h: ret=%d walFiles=%v walHits=%v", len(lastRet), walNames, lastWal)
	}

	// Enter DISK_FULL first so delivery immediately hits the receiver DISK_FULL
	// gate once resumed.
	stopBytes := uint64(gauge(t, s, "osmia_disk_write_stop_bytes"))
	if stopBytes == 0 {
		t.Fatal("osmia_disk_write_stop_bytes = 0 on durable server")
	}
	fullAvail := stopBytes / 2
	control(fmt.Sprintf(`{"op":"space","name":"disk_space","mode":"avail","avail_bytes":%d}`, fullAvail))
	controlled(t, cl, "RESUME OUTBOX", true)

	// Confirm receiver DISK_FULL holds all 300 pending groups with DISK_FULL.
	eventually(t, "all 300 pending groups held with DISK_FULL", func() bool {
		return outboxDiskFullCount(t, cl) == groups
	})

	// Advance through partial-hour sweep (02:05), retired_dedup sweep (03:05),
	// KV urgent rewrites (20:10, 22:10), checkpoint (22:45), and snapshot hold
	// expiry (23:50 < 24h) while staying in DISK_FULL with zero client writes.
	for _, step := range []time.Duration{
		time.Hour + 3*time.Minute,    // ~02:05
		time.Hour,                    // ~03:05
		17*time.Hour + 5*time.Minute, // ~20:10
		2 * time.Hour,                // ~22:10
		35 * time.Minute,             // ~22:45
		65 * time.Minute,             // ~23:50 (< 24h)
	} {
		advanceClock(control, step)
		procrunner.WaitWallClockAdvance(t, 100*time.Millisecond)
	}

	var dataHits, valHits, retHits []string
	if !procrunner.Until(processLimit, func() bool {
		advanceClock(control, time.Second)
		files := collectOutboxScanFiles(t, dir)
		dataHits = findByteMarkers(files, dataMarkers)
		valHits = findByteMarkers(files, valueMarkers)
		retHits = findByteMarkers(files, retiredMarkers)
		if len(dataHits) == 0 && len(valHits) == 0 && len(retHits) == 0 {
			return true
		}
		procrunner.WaitWallClockAdvance(t, 200*time.Millisecond)
		return false
	}) {
		t.Fatalf("dead outbox/retired canary bytes remained under DISK_FULL before 24h: data=%v val=%v ret=%v",
			dataHits, valHits, retHits,
		)
	}

	// Clear DISK_FULL and confirm WakeAllDiskRecovered delivers all 300 live
	// events immediately with zero loss and zero duplicates.
	control(`{"op":"space","name":"disk_space","mode":"clear"}`)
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
