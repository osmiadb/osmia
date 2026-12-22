package conformance

import (
	"bytes"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

const (
	colSealSmallRows = 64
	colMarkAge       = 72 * time.Hour
	colPurgeLimit    = 24 * time.Hour
	colMarkLimit     = 168 * time.Hour
)

var zstdMagic = []byte{0x28, 0xb5, 0x2f, 0xfd}

// startColumnarStorageServer starts the test-only build with small thresholds
// and os_clock stopped at clockStart, returning its handle and control func.
func startColumnarStorageServer(t *testing.T, dir string) (*osmiaServer, func(string)) {
	t.Helper()
	recordServerConfig(t, configSingleNode)
	p, control := startControlled(t, []string{"--listen", listenAnyPort, "--data-dir", dir})
	control(`{"op":"threshold","on":true}`)
	control(`{"op":"clock","name":"` + faultOSClock + `","set":"` + clockStart + `"}`)
	control(`{"op":"resume"}`)
	s := awaitServer(t, p)
	return s, control
}

func advanceClock(control func(string), d time.Duration) {
	control(`{"op":"clock","name":"` + faultOSClock + `","advance":"` + d.String() + `"}`)
}

// awaitPartsClocked advances os_clock past colbuild's SmallPassInterval (100ms)
// while waiting for osmia_columnar_parts to exceed n.
func awaitPartsClocked(t *testing.T, s *osmiaServer, control func(string), n float64) float64 {
	t.Helper()
	var got float64
	if !procrunner.Until(processLimit, func() bool {
		advanceClock(control, 200*time.Millisecond)
		got = gauge(t, s, "osmia_columnar_parts")
		return got > n
	}) {
		t.Fatalf("osmia_columnar_parts = %v after %s, want more than %v", got, processLimit, n)
	}
	return got
}

func columnarFiles(t *testing.T, dir string) map[string][]byte {
	t.Helper()
	out := map[string][]byte{}
	shardsPath := filepath.Join(dir, shardsDir)
	err := filepath.WalkDir(shardsPath, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, rerr := filepath.Rel(shardsPath, path)
		if rerr != nil {
			return rerr
		}
		parts := strings.Split(rel, string(filepath.Separator))
		if len(parts) < 2 || parts[1] != "columnar" {
			return nil
		}
		b, rerr := os.ReadFile(path)
		if rerr != nil {
			return rerr
		}
		out[path] = b
		return nil
	})
	if err != nil {
		t.Fatalf("read columnar files: %v", err)
	}
	return out
}

func walFiles(t *testing.T, dir string) map[string][]byte {
	t.Helper()
	out := map[string][]byte{}
	walPath := filepath.Join(dir, "wal")
	err := filepath.WalkDir(walPath, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		b, rerr := os.ReadFile(path)
		if rerr != nil {
			return rerr
		}
		out[path] = b
		return nil
	})
	if err != nil {
		t.Fatalf("read wal files: %v", err)
	}
	return out
}

// decodedColumnarBytes returns the concatenation of raw .cpart bytes and every
// valid zstd frame decoded from inside the file so compressed STRING columns
// and STRING PKs can be searched directly.
func decodedColumnarBytes(t *testing.T, data []byte) []byte {
	t.Helper()
	dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderLowmem(true))
	if err != nil {
		t.Fatalf("zstd.NewReader: %v", err)
	}
	defer dec.Close()

	var buf bytes.Buffer
	buf.Write(data)
	for off := 0; off < len(data); {
		idx := bytes.Index(data[off:], zstdMagic)
		if idx < 0 {
			break
		}
		pos := off + idx
		if raw, err := dec.DecodeAll(data[pos:], nil); err == nil {
			buf.Write(raw)
		}
		off = pos + 1
	}
	return buf.Bytes()
}

func findMarkers(t *testing.T, files map[string][]byte, decodeZstd bool, markers []string) []string {
	t.Helper()
	var hits []string
	for path, raw := range files {
		hay := raw
		if decodeZstd {
			hay = decodedColumnarBytes(t, raw)
		}
		for _, m := range markers {
			if bytes.Contains(hay, []byte(m)) {
				hits = append(hits, path)
				break
			}
		}
	}
	slices.Sort(hits)
	return hits
}

func hasEvent(lines []outputLine, name string) bool {
	return slices.ContainsFunc(lines, eventLine(name))
}

func columnarStepBytes(t *testing.T, s *osmiaServer, kind string) float64 {
	t.Helper()
	for _, m := range endpointsScrape(t, s)["osmia_columnar_step_bytes_total"].GetMetric() {
		for _, lp := range m.GetLabel() {
			if lp.GetName() == "kind" && lp.GetValue() == kind {
				return m.GetCounter().GetValue()
			}
		}
	}
	return 0
}

func TestStorageColumnarPurgeTruncateAndDropEraseWithin24h(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	rnd := rand.New(rand.NewPCG(29, 1))
	s, control := startColumnarStorageServer(t, dir)
	cl := newClient(t, s, entryGRPC)

	cl.execDDL(t,
		sqlStep(createTKString),
		sqlStep("CREATE TABLE col_t (tn tk_string, id STRING, body STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
		sqlStep("CREATE TABLE col_trunc (tn tk_string, id STRING, body STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
		sqlStep("CREATE TABLE col_drop (id STRING, body STRING, PRIMARY KEY (id))"),
	)

	makeBatch := func(table, prefix string, count int) ([]*osmiav1.SqlStep, []string) {
		var steps []*osmiav1.SqlStep
		var markers []string
		for i := range count {
			pk := fmt.Sprintf("%s-%04d-%s", prefix, i, randomLetters(rnd, 16))
			body := fmt.Sprintf("%s-%s", prefix, randomLetters(rnd, 48))
			markers = append(markers, pk, body)
			steps = append(steps, sqlStep("INSERT INTO "+table+" (id, body) VALUES ($p1, $p2)", stringValue(pk), stringValue(body)))
		}
		return steps, markers
	}

	// Insert 40 rows each across tenants until two tenants land on the same
	// shard and seal together into one mixed .cpart (40 < colSealSmallRows).
	tenantMarkers := map[string][]string{}
	var sealedTenants []string
	var parts float64
	for i := range 32 {
		tn := fmt.Sprintf("mix-%02d", i)
		steps, markers := makeBatch("col_t", tn, 40)
		tenantMarkers[tn] = markers
		cl.batchIn(t, tn, steps...)
		sealedTenants = append(sealedTenants, tn)
		advanceClock(control, 200*time.Millisecond)
		// Wait briefly for any triggered seal to finish before inserting next tenant.
		if procrunner.Until(500*time.Millisecond, func() bool {
			advanceClock(control, 200*time.Millisecond)
			parts = gauge(t, s, "osmia_columnar_parts")
			return parts > 0
		}) {
			break
		}
	}
	if parts == 0 {
		t.Fatal("failed to produce a mixed .cpart file across tenants")
	}

	// Also seal a dedicated single-tenant .cpart for TRUNCATE TABLE and a
	// global .cpart for DROP TABLE.
	truncSteps, truncMarkers := makeBatch("col_trunc", "tr", colSealSmallRows+8)
	cl.batchIn(t, "trunc-tn", truncSteps...)
	parts = awaitPartsClocked(t, s, control, parts)

	dropSteps, dropMarkers := makeBatch("col_drop", "dr", colSealSmallRows+8)
	cl.batch(t, dropSteps...)
	awaitPartsClocked(t, s, control, parts)

	// Purge the first sealed tenant (guarantees mixed .cpart hits purge rewrite
	// for one tenant), truncate col_trunc, and drop col_drop.
	purgedTenant := sealedTenants[0]
	var purgedMarkers, keptMarkers []string
	purgedMarkers = append(purgedMarkers, tenantMarkers[purgedTenant]...)
	// Keep markers from the last tenant inserted (which triggered the seal and
	// therefore shares the mixed .cpart with whichever earlier tenant collided).
	cl.batchIn(t, purgedTenant, sqlStep("PURGE TENANT"))
	// Also purge every earlier tenant except the last one so the single
	// surviving tenant in the mixed .cpart is deterministically the last one.
	lastTenant := sealedTenants[len(sealedTenants)-1]
	for _, tn := range sealedTenants[1 : len(sealedTenants)-1] {
		cl.batchIn(t, tn, sqlStep("PURGE TENANT"))
		purgedMarkers = append(purgedMarkers, tenantMarkers[tn]...)
	}
	keptMarkers = append(keptMarkers, tenantMarkers[lastTenant]...)
	cl.batchIn(t, "trunc-tn", sqlStep("TRUNCATE TABLE col_trunc"))
	cl.execDDL(t, sqlStep("DROP TABLE col_drop"))

	if code := s.stop(t); code != 0 {
		t.Fatalf("first server exited with %d, want 0", code)
	}

	// Restart with zero client writes and advance < 24h to finish rewrites and
	// checkpoint away retired .cpart files.
	s2, control2 := startColumnarStorageServer(t, dir)
	if !procrunner.Until(processLimit, func() bool {
		advanceClock(control2, time.Minute)
		return gauge(t, s2, "osmia_columnar_deleted_data_parts") == 0
	}) {
		t.Logf("diag: parts=%v deleted=%v rewrite=%v seal=%v free=%v stop=%v low=%v",
			gauge(t, s2, "osmia_columnar_parts"),
			gauge(t, s2, "osmia_columnar_deleted_data_parts"),
			columnarStepBytes(t, s2, "rewrite"),
			columnarStepBytes(t, s2, "seal"),
			gauge(t, s2, "osmia_disk_free_bytes"),
			gauge(t, s2, "osmia_disk_write_stop_bytes"),
			gauge(t, s2, "osmia_disk_space_low"),
		)
		t.Fatalf("osmia_columnar_deleted_data_parts stayed %v after < %s", gauge(t, s2, "osmia_columnar_deleted_data_parts"), colPurgeLimit)
	}
	advanceClock(control2, 31*time.Minute)
	if code := s2.stop(t); code != 0 {
		t.Fatalf("second server exited with %d, want 0", code)
	}

	colFiles := columnarFiles(t, dir)
	if len(colFiles) == 0 {
		t.Fatal("expected kept tenant .cpart file on disk")
	}
	if hits := findMarkers(t, colFiles, true, keptMarkers); len(hits) == 0 {
		t.Fatal("kept tenant markers were not found in columnar files; scan check is ineffective")
	}
	gone := slices.Concat(purgedMarkers, truncMarkers, dropMarkers)
	if hits := findMarkers(t, colFiles, true, gone); len(hits) > 0 {
		t.Fatalf("deleted markers remained in columnar files %v within %s", hits, colPurgeLimit)
	}
	if hits := findMarkers(t, walFiles(t, dir), false, gone); len(hits) > 0 {
		t.Logf("note: deleted markers still present in wal files %v before WAL retention task", hits)
	}
}

func TestStorageColumnarDirtyMarkEraseAcrossRestartAndDiskFull(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	rnd := rand.New(rand.NewPCG(29, 2))
	s, control := startColumnarStorageServer(t, dir)
	cl := newClient(t, s, entryGRPC)

	cl.execDDL(t,
		sqlStep(createTKString),
		sqlStep("CREATE TABLE col_marks (tn tk_string, id STRING, v INT64, body STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
	)

	const totalRows = 80
	type rowData struct {
		pk   string
		body string
	}
	rows := make([]rowData, totalRows)
	var steps []*osmiav1.SqlStep
	for i := range totalRows {
		pk := fmt.Sprintf("mk-%04d-%s", i, randomLetters(rnd, 16))
		body := fmt.Sprintf("orig-%04d-%s", i, randomLetters(rnd, 48))
		rows[i] = rowData{pk: pk, body: body}
		steps = append(steps, sqlStep("INSERT INTO col_marks (id, v, body) VALUES ($p1, $p2, $p3)", stringValue(pk), int64Value(int64(i)), stringValue(body)))
	}
	cl.batchIn(t, "pa", steps...)
	awaitPartsClocked(t, s, control, 0)

	// Same-value UPDATE leaves no dirty rewrite due immediately.
	rewritesBeforeNoop := columnarStepBytes(t, s, "rewrite")
	cl.batchIn(t, "pa", sqlStep("UPDATE col_marks SET v = v WHERE id = $p1", stringValue(rows[0].pk)))

	// Distinct-value UPDATE (4 rows) and DELETE (2 rows) mark 6/80 = 7.5% (< 20%).
	var oldMarkers, newMarkers, keptMarkers []string
	var mutSteps []*osmiav1.SqlStep
	for i := range 4 {
		newBody := fmt.Sprintf("upd-%04d-%s", i, randomLetters(rnd, 48))
		oldMarkers = append(oldMarkers, rows[i].body)
		newMarkers = append(newMarkers, newBody)
		mutSteps = append(mutSteps, sqlStep("UPDATE col_marks SET body = $p1 WHERE id = $p2", stringValue(newBody), stringValue(rows[i].pk)))
	}
	for i := 4; i < 6; i++ {
		oldMarkers = append(oldMarkers, rows[i].pk, rows[i].body)
		mutSteps = append(mutSteps, sqlStep("DELETE FROM col_marks WHERE id = $p1", stringValue(rows[i].pk)))
	}
	for i := 6; i < totalRows; i++ {
		keptMarkers = append(keptMarkers, rows[i].pk, rows[i].body)
	}
	cl.batchIn(t, "pa", mutSteps...)
	// Let colbuild stamp the dirty part at uptime ~0 before restarting.
	advanceClock(control, 15*time.Second)
	if got := columnarStepBytes(t, s, "rewrite"); got != rewritesBeforeNoop {
		t.Fatalf("below-20%% dirty part rewrote early: rewrite bytes %v -> %v", rewritesBeforeNoop, got)
	}
	if code := s.stop(t); code != 0 {
		t.Fatalf("first server exited with %d, want 0", code)
	}

	// Restart; uptime resumes where it left off without counting downtime.
	s2, control2 := startColumnarStorageServer(t, dir)
	cl2 := newClient(t, s2, entryGRPC)
	advanceClock(control2, 15*time.Second)

	stopBytes := uint64(gauge(t, s2, "osmia_disk_write_stop_bytes"))
	if stopBytes == 0 {
		t.Fatal("osmia_disk_write_stop_bytes = 0 on durable server, want > 0")
	}

	// Enter DISK_FULL well below any post-flush stop threshold so background
	// memtable flushes cannot accidentally exit DISK_FULL, while keeping far
	// more than the small .cpart rewrite workspace available.
	fullAvail := stopBytes / 2
	control2(fmt.Sprintf(`{"op":"space","name":"disk_space","mode":"avail","avail_bytes":%d}`, fullAvail))

	// /healthz and /readyz stay 200 during DISK_FULL.
	for _, path := range []string{"/healthz", "/readyz"} {
		if got := endpointsGet(t, s2, path).status; got != http.StatusOK {
			t.Errorf("GET %s during DISK_FULL = %d, want 200", path, got)
		}
	}
	if got := uint64(gauge(t, s2, "osmia_disk_free_bytes")); got != fullAvail {
		t.Errorf("osmia_disk_free_bytes = %d, want %d", got, fullAvail)
	}
	if got := gauge(t, s2, "osmia_disk_space_low"); got != 1 {
		t.Errorf("osmia_disk_space_low = %v, want 1", got)
	}
	stopNow := uint64(gauge(t, s2, "osmia_disk_write_stop_bytes"))
	if stopNow <= fullAvail {
		t.Fatalf("osmia_disk_write_stop_bytes = %d, want > %d", stopNow, fullAvail)
	}
	cl2.checkView(t,
		"SELECT disk_free_bytes, disk_write_stop_bytes, disk_space_low FROM system.server",
		nil,
		viewColumnsSubset("disk_free_bytes", "disk_write_stop_bytes", "disk_space_low"),
		[]*osmiav1.Row{values(uint64Value(fullAvail), uint64Value(stopNow), boolValue(true))},
		false,
	)

	// Advance cumulative uptime past MarkRewriteAge (72h < 168h) while still
	// under DISK_FULL with zero client writes.
	rewritesBefore := columnarStepBytes(t, s2, "rewrite")
	advanceClock(control2, colMarkAge+time.Minute)
	if !procrunner.Until(processLimit, func() bool {
		advanceClock(control2, time.Second)
		return columnarStepBytes(t, s2, "rewrite") > rewritesBefore
	}) {
		t.Fatalf("dirty part did not rewrite during DISK_FULL after %s (< %s)", colMarkAge+time.Minute, colMarkLimit)
	}

	// Recover disk space and verify forecast/recovery events.
	control2(`{"op":"space","name":"disk_space","mode":"clear"}`)
	if got := gauge(t, s2, "osmia_disk_space_low"); got != 0 {
		t.Errorf("after clearing DISK_FULL, osmia_disk_space_low = %v, want 0", got)
	}

	if code := s2.stop(t); code != 0 {
		t.Fatalf("second server exited with %d, want 0", code)
	}

	lines := s2.p.logLines()
	for _, ev := range []string{"writes_rejected", "disk_space_low", "writes_resumed", "disk_space_recovered"} {
		if !hasEvent(lines, ev) {
			t.Errorf("expected log event %q in server output", ev)
		}
	}

	colFiles := columnarFiles(t, dir)
	if hits := findMarkers(t, colFiles, true, keptMarkers); len(hits) == 0 {
		t.Fatal("kept markers were not found in columnar files; scan check is ineffective")
	}
	if hits := findMarkers(t, colFiles, true, newMarkers); len(hits) == 0 {
		t.Fatal("updated new markers were not found in rewritten columnar files")
	}
	if hits := findMarkers(t, colFiles, true, oldMarkers); len(hits) > 0 {
		t.Fatalf("old updated/deleted markers remained in columnar files %v after rewrite within %s", hits, colMarkLimit)
	}
}

func viewColumnsSubset(names ...string) []*osmiav1.Column {
	out := make([]*osmiav1.Column, 0, len(names))
	for _, name := range names {
		switch name {
		case "disk_free_bytes":
			out = append(out, &osmiav1.Column{Name: name, Type: "Nullable(UINT64)"})
		case "disk_write_stop_bytes":
			out = append(out, &osmiav1.Column{Name: name, Type: "UINT64"})
		case "disk_space_low":
			out = append(out, &osmiav1.Column{Name: name, Type: "BOOL"})
		}
	}
	return out
}
