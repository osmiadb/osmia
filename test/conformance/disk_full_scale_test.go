package conformance

import (
	"bytes"
	"encoding/binary"
	"encoding/json/v2"
	"fmt"
	"hash/crc32"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

const (
	sceneDiskFullRejected = "disk_full_rejected"
	sceneDiskFullResumed  = "disk_full_resumed"

	// scaleBlobBytes exceeds the release large_value_threshold (16 KiB) so
	// large KV and Outbox values split into .value files under both default and
	// small thresholds.
	scaleBlobBytes = 20 << 10
	// scaleInlineBytes stays below the small-threshold large_value_threshold
	// (256 B) including row framing so inline values remain in .data files.
	scaleInlineBytes = 80
	// scaleWaitInterval is the wall-clock pause between paced virtual-clock
	// steps inside procrunner.Until loops.
	scaleWaitInterval = 200 * time.Millisecond
	// scaleProbeCapBytes forces SpaceFS to walk the data directory and report
	// exact tracked directory bytes without limiting writes.
	scaleProbeCapBytes uint64 = 1 << 50
)

type scaleCapMode interface {
	isScaleCapMode()
}

type scaleCapNone struct{}

type scaleCapBytes struct {
	capBytes uint64
	enospc   bool
}

func (scaleCapNone) isScaleCapMode()  {}
func (scaleCapBytes) isScaleCapMode() {}

type scaleServer struct {
	s   *osmiaServer
	cl  *client
	clk *outboxClock
	dir string
}

func startScaleServer(t *testing.T, dir string, smallThresholds bool, initialCap scaleCapMode, defects ...string) *scaleServer {
	t.Helper()
	return startScaleServerAt(t, dir, smallThresholds, initialCap, clockT0, defects...)
}

func startScaleServerAt(t *testing.T, dir string, smallThresholds bool, initialCap scaleCapMode, startAt time.Time, defects ...string) *scaleServer {
	t.Helper()
	recordServerConfig(t, configSingleNode)
	p, ask := startAsked(t, []string{"--listen", listenAnyPort, "--data-dir", dir})
	control := func(req string) { ask(req) }
	if smallThresholds {
		control(`{"op":"threshold","on":true}`)
	}
	for _, d := range defects {
		control(`{"op":"defect","name":"` + d + `","on":true}`)
	}
	control(`{"op":"clock","name":"` + faultOSClock + `","set":"` + startAt.UTC().Format(time.RFC3339Nano) + `"}`)
	if capMode, ok := initialCap.(scaleCapBytes); ok {
		req, err := json.Marshal(map[string]any{
			"op":        "space",
			"name":      "disk_space",
			"mode":      "cap",
			"cap_bytes": capMode.capBytes,
			"enospc":    capMode.enospc,
		})
		if err != nil {
			t.Fatalf("marshal initial space cap request: %v", err)
		}
		ask(string(req))
	}
	control(`{"op":"resume"}`)
	s := awaitServer(t, p)
	return &scaleServer{
		s:   s,
		cl:  newClient(t, s, entryGRPC),
		clk: &outboxClock{control: control, ask: ask, t0: startAt, now: startAt},
		dir: dir,
	}
}

func (r *scaleServer) scene(t *testing.T, name string) float64 {
	t.Helper()
	n, ok := r.clk.ask(`{"op":"scene","name":"` + name + `"}`)["count"].(float64)
	if !ok {
		t.Fatalf("scene %s returned no numeric count", name)
	}
	return n
}

func (r *scaleServer) setSpaceCap(t *testing.T, capBytes uint64, enospc bool) (avail, used uint64) {
	t.Helper()
	req, err := json.Marshal(map[string]any{
		"op":        "space",
		"name":      "disk_space",
		"mode":      "cap",
		"cap_bytes": capBytes,
		"enospc":    enospc,
	})
	if err != nil {
		t.Fatalf("marshal space cap request: %v", err)
	}
	resp := r.clk.ask(string(req))
	av, okA := resp["avail_bytes"].(float64)
	us, okU := resp["used_bytes"].(float64)
	if !okA || !okU {
		t.Fatalf("disk_space cap missing byte counts: %+v", resp)
	}
	return uint64(av), uint64(us)
}

func (r *scaleServer) stopped(t *testing.T) {
	t.Helper()
	if code := r.s.stop(t); code != 0 {
		t.Fatalf("osmia exited with %d after SIGTERM, want 0", code)
	}
}

// paceUntil advances os_clock in bounded steps up to stepCap and then 1s ticks
// up to hardCap (strictly before deadline) until cond returns true.
func (c *outboxClock) paceUntil(t *testing.T, what string, step time.Duration, stepCap, hardCap, deadline time.Time, cond func() bool, diag func() string) {
	t.Helper()
	if !procrunner.Until(processLimit, func() bool {
		if cond() {
			return true
		}
		if c.now.Before(stepCap) {
			c.stepToward(step, stepCap)
		} else {
			c.stepToward(time.Second, hardCap)
		}
		procrunner.WaitWallClockAdvance(t, scaleWaitInterval)
		return false
	}) {
		t.Fatalf("timed out waiting for %s at offset %s (%s)", what, c.offset(), diag())
	}
	if !c.now.Before(deadline) {
		t.Fatalf("%s completed at %s, want strictly before %s", what, c.offset(), deadline.Sub(c.t0))
	}
}

func toByteSlices(ss []string) [][]byte {
	out := make([][]byte, len(ss))
	for i, s := range ss {
		out[i] = []byte(s)
	}
	return out
}

// discoverSameShardTenants finds want distinct tenant IDs mapped to the same
// shard by emitting probes in batches and scanning shards/*/streams/ via the
// streaming scanner instead of reading whole files.
func discoverSameShardTenants(t *testing.T, r *scaleServer, want int) []string {
	t.Helper()
	r.cl.execDDL(t, sqlStep("CREATE STREAM s_probe (ws tk_string, body STRING) TENANT KEY (ws)"))
	byShard := map[string][]string{}
	shardsPath := filepath.Join(r.dir, shardsDir)
	const batchProbes = 64
	const maxBatches = 24
	for b := range maxBatches {
		markers := make([][]byte, 0, batchProbes)
		tenants := make([]string, 0, batchProbes)
		for j := range batchProbes {
			id := b*batchProbes + j
			tenant := fmt.Sprintf("sc_p_%04d", id)
			marker := fmt.Sprintf("SC_PROBE_%04d_END", id)
			emitCanarySQL(t, r.cl, tenant, "s_probe", marker)
			tenants = append(tenants, tenant)
			markers = append(markers, []byte(marker))
		}
		for i, marker := range markers {
			scan := scanStorageRoots(t, r.dir, true, [][]byte{marker}, ".seg")
			for _, path := range scan.hitFiles(rootStreams) {
				rel, err := filepath.Rel(shardsPath, path)
				if err != nil || strings.HasPrefix(rel, "..") {
					continue
				}
				shard := strings.Split(rel, string(filepath.Separator))[0]
				byShard[shard] = append(byShard[shard], tenants[i])
				if len(byShard[shard]) >= want {
					r.cl.execDDL(t, sqlStep("DROP STREAM s_probe"))
					return byShard[shard][:want]
				}
				break
			}
		}
	}
	t.Fatalf("could not find %d tenants mapped to the same shard", want)
	return nil
}

func assertDiskFullRefusesClient(t *testing.T, r *scaleServer, insertTable, emitStream string) {
	t.Helper()
	free := gauge(t, r.s, "osmia_disk_free_bytes")
	stop := gauge(t, r.s, "osmia_disk_write_stop_bytes")
	if free >= stop {
		t.Fatalf("expected DISK_FULL active before refusal check: free=%v stop=%v", free, stop)
	}
	insOut := r.cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{sqlStep("INSERT INTO "+insertTable+" (id, body) VALUES ($p1, $p2)", stringValue("refused-pk"), stringValue("refused-body"))},
	})
	if insOut.reason != reasons.DiskFull.Reason() {
		t.Fatalf("INSERT during DISK_FULL = %s, want %s", insOut, reasons.DiskFull.Reason())
	}
	emitOut := r.cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{sqlStep("EMIT INTO " + emitStream + " (body) VALUES ('refused-event')")},
	})
	if emitOut.reason != reasons.DiskFull.Reason() {
		t.Fatalf("EMIT during DISK_FULL = %s, want %s", emitOut, reasons.DiskFull.Reason())
	}
}

// settleKVBaseLevel drains global's level-0 runs to 0 and leaves global's
// memtables empty so a subsequent single-batch update stays in one L0 run
// without triggering an L0 merge ahead of old-version rewrite. Callers stop
// the writer process and reopen into an idle server first so no prior data
// flush or merge runs concurrently with the probe. Each probe inserts a
// 4150 B row (> small checkpoint amount 4 KiB) followed by a 64 B row (total
// << small memtable_size 12 KiB) so Checkpointer.AfterApply synchronously
// freezes both rows as exactly one L0 flush. Because
// osmia_storage_level0_runs takes the max across all shards and ref_kv,
// completion is detected via step_bytes_total{kind="level0_merge"} advancing
// with write_buffer_bytes back at the idle baseline.
func settleKVBaseLevel(t *testing.T, r *scaleServer) {
	t.Helper()
	stepBytes := func(fams map[string]*dto.MetricFamily, kind string) float64 {
		for _, m := range fams["osmia_storage_step_bytes_total"].GetMetric() {
			if endpointsLabels(m)["kind"] == kind {
				return m.GetCounter().GetValue()
			}
		}
		return 0
	}
	nextID := int64(0)
	insertPad := func(size int) {
		id := nextID
		nextID++
		r.cl.batch(t, sqlStep("INSERT INTO kv_pad (id, body) VALUES ($p1, $p2)", int64Value(id), stringValue(strings.Repeat("p", size))))
	}
	if !procrunner.Until(processLimit, func() bool {
		fams := endpointsScrape(t, r.s)
		return endpointsGauge(t, fams, "osmia_storage_level0_runs") < 2 && endpointsGauge(t, fams, "osmia_storage_merge_pending_bytes") == 0
	}) {
		t.Fatal("timed out waiting for initial KV L0 merges to settle")
	}
	// Run one warmup flush to establish steadyBuf (including any lazily
	// allocated initial memtable chunk on ref_kv or global). Each 4150 B
	// insert crosses small checkpoint amount (4 KiB), flushing as exactly
	// one L0 run with no trailing row in global's active memtable.
	warmFlush := stepBytes(endpointsScrape(t, r.s), "flush")
	insertPad(4150)
	if !procrunner.Until(5*time.Second, func() bool {
		fams := endpointsScrape(t, r.s)
		return stepBytes(fams, "flush") > warmFlush &&
			endpointsGauge(t, fams, "osmia_storage_level0_runs") < 2 &&
			endpointsGauge(t, fams, "osmia_storage_merge_pending_bytes") == 0
	}) {
		t.Fatalf("timed out waiting for kv_pad warmup flush to settle (buf=%v l0=%v mergePending=%v)",
			gauge(t, r.s, "osmia_storage_write_buffer_bytes"),
			gauge(t, r.s, "osmia_storage_level0_runs"),
			gauge(t, r.s, "osmia_storage_merge_pending_bytes"),
		)
	}
	steadyBuf := gauge(t, r.s, "osmia_storage_write_buffer_bytes")
	for attempt := range 4 {
		fams0 := endpointsScrape(t, r.s)
		flushBefore := stepBytes(fams0, "flush")
		mergeBefore := stepBytes(fams0, "level0_merge")
		insertPad(4150)
		if !procrunner.Until(5*time.Second, func() bool {
			fams := endpointsScrape(t, r.s)
			return stepBytes(fams, "flush") > flushBefore &&
				endpointsGauge(t, fams, "osmia_storage_write_buffer_bytes") <= steadyBuf &&
				endpointsGauge(t, fams, "osmia_storage_level0_runs") < 2 &&
				endpointsGauge(t, fams, "osmia_storage_merge_pending_bytes") == 0
		}) {
			t.Fatalf("timed out waiting for kv_pad probe %d flush and merge to settle (buf=%v steady=%v l0=%v mergePending=%v)",
				attempt,
				gauge(t, r.s, "osmia_storage_write_buffer_bytes"),
				steadyBuf,
				gauge(t, r.s, "osmia_storage_level0_runs"),
				gauge(t, r.s, "osmia_storage_merge_pending_bytes"),
			)
		}
		if stepBytes(endpointsScrape(t, r.s), "level0_merge") > mergeBefore {
			return
		}
	}
	t.Fatalf("could not trigger global level0_merge to drain level 0 (buf=%v steady=%v level0_runs=%v merge_pending=%v)",
		gauge(t, r.s, "osmia_storage_write_buffer_bytes"),
		steadyBuf,
		gauge(t, r.s, "osmia_storage_level0_runs"),
		gauge(t, r.s, "osmia_storage_merge_pending_bytes"),
	)
}

func assertBatchAxes(t *testing.T, cl *client, tenant string, steps []*osmiav1.SqlStep, wantMatched, wantChanged []uint64) {
	t.Helper()
	req := &osmiav1.ExecuteTxRequest{Steps: steps}
	if tenant != "" {
		req.Tenant = tenantKey(tenant)
	}
	out, res := cl.executeTxResponse(t, req)
	if out.code != 0 || len(res.GetResults()) != len(steps) {
		t.Fatalf("batch of %d steps failed: %s (got %d results)", len(steps), out, len(res.GetResults()))
	}
	for i, got := range res.GetResults() {
		if got.GetMatchedCount() != wantMatched[i] || got.GetChangedCount() != wantChanged[i] {
			t.Fatalf("step %d (%s) counts = (matched=%d, changed=%d), want (%d, %d)",
				i, steps[i].GetSql(), got.GetMatchedCount(), got.GetChangedCount(), wantMatched[i], wantChanged[i])
		}
	}
}

func assertUpdateAxes(t *testing.T, cl *client, tenant string, step *osmiav1.SqlStep, wantMatched, wantChanged uint64) {
	t.Helper()
	req := &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{step}}
	if tenant != "" {
		req.Tenant = tenantKey(tenant)
	}
	out, res := cl.executeTxResponse(t, req)
	if out.code != 0 || len(res.GetResults()) != 1 {
		t.Fatalf("%s failed: %s", step.GetSql(), out)
	}
	got := res.GetResults()[0]
	if got.GetMatchedCount() != wantMatched || got.GetChangedCount() != wantChanged {
		t.Fatalf("%s counts = (matched=%d, changed=%d), want (%d, %d)",
			step.GetSql(), got.GetMatchedCount(), got.GetChangedCount(), wantMatched, wantChanged)
	}
}

func TestDiskFullScaleRangeEraseAndClientRecovery24h(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	rnd := rand.New(rand.NewPCG(1642, 1))
	s1 := startScaleServer(t, dir, true, scaleCapNone{})

	s1.cl.execDDL(t,
		sqlStep(createTKString),
		sqlStep("CREATE TABLE sh_gone (id STRING, body STRING, PRIMARY KEY (id)) SHARED"),
		sqlStep("CREATE TABLE sh_kept (id STRING, body STRING, PRIMARY KEY (id)) SHARED"),
		sqlStep("CREATE TABLE kv_drop (id STRING, body STRING, PRIMARY KEY (id))"),
		sqlStep("CREATE TABLE kv_trunc (id STRING, body STRING, PRIMARY KEY (id))"),
		sqlStep("CREATE TABLE kv_kept (id STRING, body STRING, PRIMARY KEY (id))"),
		sqlStep("CREATE TABLE kv_tn (tn tk_string, id STRING, body STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
		sqlStep("CREATE TABLE col_t (tn tk_string, id STRING, body STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
		sqlStep("CREATE TABLE col_trunc (tn tk_string, id STRING, body STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
		sqlStep("CREATE TABLE col_drop (id STRING, body STRING, PRIMARY KEY (id))"),
		sqlStep("CREATE STREAM s_purge (ws tk_string, body STRING) TENANT KEY (ws)"),
		sqlStep("CREATE STREAM s_trunc (ws tk_string, body STRING) TENANT KEY (ws)"),
		sqlStep("CREATE QUEUE q_trunc (ws tk_string, body STRING) TENANT KEY (ws)"),
		sqlStep("CREATE STREAM s_drop (body STRING)"),
		sqlStep("CREATE QUEUE q_drop (body STRING)"),
		sqlStep("CREATE STREAM s_keep (body STRING)"),
		sqlStep("CREATE STREAM s_dlq (ws tk_string, body STRING) TENANT KEY (ws) WITH (max_age = '10 minutes')"),
		sqlStep("CREATE CONSUMER c_dlq ON s_dlq"),
		sqlStep("CREATE STREAM s_outbox (ws tk_string, body STRING) TENANT KEY (ws)"),
	)
	const mixedPairs = 48
	same := discoverSameShardTenants(t, s1, 4+2*mixedPairs)
	purgeTenant, truncTenant, keepTenant, dlqTenant := same[0], same[1], same[2], same[3]
	pairTenants := slices.Clone(same[4:])
	slices.Sort(pairTenants)

	var (
		batch1Gone        []string
		batch2Gone        []string
		shGonePKs         []string
		shGoneInlineTags  []string
		shGoneTags        []string
		kvDropPKs         []string
		kvDropInlineTags  []string
		kvDropTags        []string
		kvTruncPKs        []string
		kvTruncInlineTags []string
		kvTruncTags       []string
		kvKeptPKs         []string
		kvKeptInlineTags  []string
		kvKeptBlobTags    []string
		refKeptTags       []string
		colPurgeTags      []string
		colTruncTags      []string
		colDropTags       []string
		colKeptTags       []string
		strmKeepTags      []string
		sDropTag          string
		qDropTag          string
		sDLQTag           string
		kvKeptTags        []string
		outboxTags        []string
		batch1PKs         []string
		batch2PKs         []string
		outboxPending     uint64
	)

	type mixedStreamTags struct {
		name      string
		sealedTag string
		tailTag   string
	}
	var mixedStreams []mixedStreamTags

	newPK := func(prefix string) string {
		return fmt.Sprintf("%s-pk-%s", prefix, randomLetters(rnd, 16))
	}
	newBlob := func(prefix string, size int) (tag, body string) {
		tag = fmt.Sprintf("%s-%s", prefix, randomLetters(rnd, 24))
		return tag, tag + randomLetters(rnd, size-len(tag))
	}

	// 1. SHARED tables in ref_kv/ with STRING PKs, inline .data bodies, and >16 KiB .value blobs.
	for range 2 {
		pk := newPK("shg")
		tag, body := newBlob("shg", scaleBlobBytes)
		ipk := newPK("shgi")
		itag, ibody := newBlob("shgi", scaleInlineBytes)
		shGonePKs = append(shGonePKs, pk, ipk)
		shGoneTags = append(shGoneTags, tag)
		shGoneInlineTags = append(shGoneInlineTags, itag)
		batch1Gone = append(batch1Gone, pk, tag, ipk, itag)
		batch1PKs = append(batch1PKs, pk, ipk)
		s1.cl.batch(t,
			sqlStep("INSERT INTO sh_gone (id, body) VALUES ($p1, $p2)", stringValue(pk), stringValue(body)),
			sqlStep("INSERT INTO sh_gone (id, body) VALUES ($p1, $p2)", stringValue(ipk), stringValue(ibody)),
		)
		kpk := newPK("shk")
		ktag, kbody := newBlob("shk", scaleInlineBytes)
		refKeptTags = append(refKeptTags, ktag)
		s1.cl.batch(t, sqlStep("INSERT INTO sh_kept (id, body) VALUES ($p1, $p2)", stringValue(kpk), stringValue(kbody)))
	}

	// 2. Interleaved kv_drop + kv_trunc with STRING PKs, inline .data bodies,
	// and >16 KiB .value blobs so both tables share .data files for the
	// coalesced DeleteRange check. Keep wholly-deleted bytes small so mixed
	// kv_tn .value files below carry the bulk of the reclaimable space across
	// restart into s2.
	for range 2 {
		dpk := newPK("kvd")
		dtag, dbody := newBlob("kvd", scaleBlobBytes)
		dipk := newPK("kvdi")
		ditag, dibody := newBlob("kvdi", scaleInlineBytes)
		tpk := newPK("kvt")
		ttag, tbody := newBlob("kvt", scaleBlobBytes)
		tipk := newPK("kvti")
		titag, tibody := newBlob("kvti", scaleInlineBytes)
		kvDropPKs = append(kvDropPKs, dpk, dipk)
		kvDropTags = append(kvDropTags, dtag)
		kvDropInlineTags = append(kvDropInlineTags, ditag)
		kvTruncPKs = append(kvTruncPKs, tpk, tipk)
		kvTruncTags = append(kvTruncTags, ttag)
		kvTruncInlineTags = append(kvTruncInlineTags, titag)
		batch1Gone = append(batch1Gone, dpk, dtag, dipk, ditag)
		batch2Gone = append(batch2Gone, tpk, ttag, tipk, titag)
		batch1PKs = append(batch1PKs, dpk, dipk)
		batch2PKs = append(batch2PKs, tpk, tipk)
		s1.cl.batch(t,
			sqlStep("INSERT INTO kv_drop (id, body) VALUES ($p1, $p2)", stringValue(dpk), stringValue(dbody)),
			sqlStep("INSERT INTO kv_drop (id, body) VALUES ($p1, $p2)", stringValue(dipk), stringValue(dibody)),
			sqlStep("INSERT INTO kv_trunc (id, body) VALUES ($p1, $p2)", stringValue(tpk), stringValue(tbody)),
			sqlStep("INSERT INTO kv_trunc (id, body) VALUES ($p1, $p2)", stringValue(tipk), stringValue(tibody)),
		)
	}
	// Add extra inline kv_kept rows (> small BaseSize 48 KiB) so global pushes
	// kv_drop and kv_trunc into L6 with t.base = L5, keeping shared L6 .data
	// files untouched by L0 merges across batch 1, batch 2, and s1 -> s2 restart.
	const keptBaseRows = 260
	for start := 0; start < keptBaseRows; start += 40 {
		end := min(start+40, keptBaseRows)
		var steps []*osmiav1.SqlStep
		for i := start; i < end; i++ {
			kpk := newPK("kvkb2")
			_, kbody := newBlob("kvkb2", 200)
			steps = append(steps, sqlStep("INSERT INTO kv_kept (id, body) VALUES ($p1, $p2)", stringValue(kpk), stringValue(kbody)))
		}
		s1.cl.batch(t, steps...)
	}
	for range 2 {
		kpk := newPK("kvk")
		ktag, kbody := newBlob("kvk", scaleInlineBytes)
		kbpk := newPK("kvkb")
		kbtag, kbbody := newBlob("kvkb", scaleBlobBytes)
		kvKeptPKs = append(kvKeptPKs, kpk, kbpk)
		kvKeptInlineTags = append(kvKeptInlineTags, ktag)
		kvKeptBlobTags = append(kvKeptBlobTags, kbtag)
		kvKeptTags = append(kvKeptTags, ktag, kbtag)
		s1.cl.batch(t,
			sqlStep("INSERT INTO kv_kept (id, body) VALUES ($p1, $p2)", stringValue(kpk), stringValue(kbody)),
			sqlStep("INSERT INTO kv_kept (id, body) VALUES ($p1, $p2)", stringValue(kbpk), stringValue(kbbody)),
		)
	}
	// Mixed tenant KV .value files: pair each purged tenant's 1 MiB blob
	// (> release large_value_threshold 16 KiB) with a kept tenant's 320 B
	// blob (> small large_value_threshold 256 B) using sorted tenant IDs on
	// the SAME shard so both flush into the same 64 KiB .value file and stay
	// pinned across restart until the 12h-20h rewrite, keeping ~24 MiB of
	// reclaimable space pinned above any W_KV variation across restart.
	const mixedPurgeBytes = 1 << 20
	mixedPurgeTenants := make([]string, 0, mixedPairs)
	var mixedPurgePKs, mixedPurgeTags, mixedKeepPKs, mixedKeepTags []string
	for i := range mixedPairs {
		ktn := pairTenants[2*i]
		ptn := pairTenants[2*i+1]
		mixedPurgeTenants = append(mixedPurgeTenants, ptn)
		kpk := newPK("kvtk")
		ktag, kbody := newBlob("kvtk", 320)
		kvKeptPKs = append(kvKeptPKs, kpk)
		kvKeptTags = append(kvKeptTags, ktag)
		mixedKeepPKs = append(mixedKeepPKs, kpk)
		mixedKeepTags = append(mixedKeepTags, ktag)
		ppk := newPK("kvp")
		ptag, pbody := newBlob("kvp", mixedPurgeBytes)
		batch2Gone = append(batch2Gone, ppk, ptag)
		batch2PKs = append(batch2PKs, ppk)
		mixedPurgePKs = append(mixedPurgePKs, ppk)
		mixedPurgeTags = append(mixedPurgeTags, ptag)
		// Generate both payloads before sending so ktn and ptn arrive
		// back-to-back and share the same 64 KiB .value file.
		s1.cl.batchIn(t, ktn, sqlStep("INSERT INTO kv_tn (id, body) VALUES ($p1, $p2)", stringValue(kpk), stringValue(kbody)))
		s1.cl.batchIn(t, ptn, sqlStep("INSERT INTO kv_tn (id, body) VALUES ($p1, $p2)", stringValue(ppk), stringValue(pbody)))
	}
	// Also put one purged row (inline + blob) for purgeTenant (which shares the
	// shard with keepTenant in col_t and s_purge).
	var purgeTenantPK, purgeTenantInlinePK, purgeTenantInlineTag, purgeTenantTag string
	{
		ppk := newPK("kvps")
		ptag, pbody := newBlob("kvps", scaleBlobBytes)
		pipk := newPK("kvpsi")
		pitag, pibody := newBlob("kvpsi", scaleInlineBytes)
		purgeTenantPK, purgeTenantTag = ppk, ptag
		purgeTenantInlinePK, purgeTenantInlineTag = pipk, pitag
		batch2Gone = append(batch2Gone, ppk, ptag, pipk, pitag)
		batch2PKs = append(batch2PKs, ppk, pipk)
		s1.cl.batchIn(t, purgeTenant,
			sqlStep("INSERT INTO kv_tn (id, body) VALUES ($p1, $p2)", stringValue(ppk), stringValue(pbody)),
			sqlStep("INSERT INTO kv_tn (id, body) VALUES ($p1, $p2)", stringValue(pipk), stringValue(pibody)),
		)
	}

	// 3. Paused Outbox rows (> small large_value_threshold 256 B, within the
	// 4 KiB small-threshold outbox group quota) to drop under DISK_FULL.
	controlled(t, s1.cl, "PAUSE OUTBOX", true)
	for range 4 {
		tag, body := newBlob("obx", 512)
		outboxTags = append(outboxTags, tag)
		batch2Gone = append(batch2Gone, tag)
		s1.cl.emitIn(t, "snd_obx", sqlStep("EMIT ASYNC INTO s_outbox (ws, body) VALUES ($p1, $p2)", stringValue(keepTenant), stringValue(body)))
		outboxPending++
	}

	// 4. Sealed .cpart files in shards/*/columnar/ (minute-aligned clockT0).
	colBatch := func(table, prefix string, count int) ([]*osmiav1.SqlStep, []string, []string) {
		var (
			steps []*osmiav1.SqlStep
			pks   []string
			tags  []string
		)
		for i := range count {
			pk := fmt.Sprintf("%s-%04d-%s", prefix, i, randomLetters(rnd, 16))
			tag, body := newBlob(prefix, 96)
			pks = append(pks, pk)
			tags = append(tags, tag)
			steps = append(steps, sqlStep("INSERT INTO "+table+" (id, body) VALUES ($p1, $p2)", stringValue(pk), stringValue(body)))
		}
		return steps, pks, tags
	}
	awaitPartsScale := func(n float64) float64 {
		t.Helper()
		var got float64
		if !procrunner.Until(processLimit, func() bool {
			s1.clk.step(200 * time.Millisecond)
			got = gauge(t, s1.s, "osmia_columnar_parts")
			return got > n
		}) {
			t.Fatalf("osmia_columnar_parts = %v after %s, want more than %v", got, processLimit, n)
		}
		return got
	}
	cpSteps, cpPKs, cpTags := colBatch("col_t", "colp", 40)
	ckSteps, _, ckTags := colBatch("col_t", "colk", 40)
	s1.cl.batchIn(t, purgeTenant, cpSteps...)
	s1.cl.batchIn(t, keepTenant, ckSteps...)
	colPurgeTags = append(colPurgeTags, cpTags...)
	colKeptTags = append(colKeptTags, ckTags...)
	batch2Gone = append(batch2Gone, cpPKs...)
	batch2Gone = append(batch2Gone, cpTags...)
	batch2PKs = append(batch2PKs, cpPKs...)
	parts := awaitPartsScale(0)

	ctSteps, ctPKs, ctTags := colBatch("col_trunc", "coltr", colSealSmallRows+8)
	s1.cl.batchIn(t, truncTenant, ctSteps...)
	colTruncTags = append(colTruncTags, ctTags...)
	batch2Gone = append(batch2Gone, ctPKs...)
	batch2Gone = append(batch2Gone, ctTags...)
	batch2PKs = append(batch2PKs, ctPKs...)
	parts = awaitPartsScale(parts)

	cdSteps, cdPKs, cdTags := colBatch("col_drop", "coldr", colSealSmallRows+8)
	s1.cl.batch(t, cdSteps...)
	colDropTags = append(colDropTags, cdTags...)
	batch1Gone = append(batch1Gone, cdPKs...)
	batch1Gone = append(batch1Gone, cdTags...)
	batch1PKs = append(batch1PKs, cdPKs...)
	awaitPartsScale(parts)

	// 5. Multi-tenant Streams / Queues / DLQ with >= 80% kept-tenant events in
	// both sealed and tail .seg files (6/7 = 85.7% kept per segment).
	emitMixedSealedAndTail := func(target, goneTenant string, goneDest *[]string) {
		sealedBefore := s1.scene(t, sceneStreamSegmentStarted)
		sg, sb := newBlob("stms", 200)
		*goneDest = append(*goneDest, sg)
		emitCanarySQL(t, s1.cl, goneTenant, target, sb)
		for range streamKeptCount {
			kt, kb := newBlob("stmk", 180)
			strmKeepTags = append(strmKeepTags, kt)
			emitCanarySQL(t, s1.cl, keepTenant, target, kb)
		}
		if s1.scene(t, sceneStreamSegmentStarted) <= sealedBefore {
			t.Fatalf("expected %s sealed segment to roll (%s stayed %v)", target, sceneStreamSegmentStarted, sealedBefore)
		}
		tg, tb := newBlob("stmt", 200)
		*goneDest = append(*goneDest, tg)
		emitCanarySQL(t, s1.cl, goneTenant, target, tb)
		for range streamKeptCount {
			kt, kb := newBlob("stmk", 32)
			strmKeepTags = append(strmKeepTags, kt)
			emitCanarySQL(t, s1.cl, keepTenant, target, kb)
		}
		mixedStreams = append(mixedStreams, mixedStreamTags{name: target, sealedTag: sg, tailTag: tg})
	}
	emitMixedSealedAndTail("s_purge", purgeTenant, &batch2Gone)
	emitMixedSealedAndTail("s_trunc", truncTenant, &batch2Gone)
	emitMixedSealedAndTail("q_trunc", truncTenant, &batch2Gone)

	sdTag, sdBody := newBlob("sdrop", 250)
	qdTag, qdBody := newBlob("qdrop", 250)
	sDropTag, qDropTag = sdTag, qdTag
	batch1Gone = append(batch1Gone, sdTag, qdTag)
	emitCanarySQL(t, s1.cl, "", "s_drop", sdBody)
	emitCanarySQL(t, s1.cl, "", "q_drop", qdBody)
	skTag, skBody := newBlob("skeep", 32)
	strmKeepTags = append(strmKeepTags, skTag)
	emitCanarySQL(t, s1.cl, "", "s_keep", skBody)

	dlqTag, dlqBody := newBlob("sdlq", 250)
	sDLQTag = dlqTag
	batch1Gone = append(batch1Gone, dlqTag)
	emitCanarySQL(t, s1.cl, dlqTenant, "s_dlq", dlqBody)
	cs := s1.cl.consume(t, "c_dlq")
	cs.credit(t, 1)
	dlqMsg := cs.next(t)
	s1.cl.settleOK(t, termAction(dlqMsg.GetReceipt(), "bad"))
	s1.clk.step(10*time.Minute + time.Second)
	emitCanarySQL(t, s1.cl, dlqTenant, "s_dlq", randomLetters(rnd, streamKeptBytes))
	if !procrunner.Until(streamErasePatience, func() bool { return s1.scene(t, sceneStreamMaxAgeExpired) >= 1 }) {
		t.Fatalf("timed out waiting for max_age expiry on s_dlq")
	}

	// Wait for pending merges and diskmon refreshes (advancing os_clock since
	// diskmon refreshes on os_clock, not wall clock) to settle so all written
	// objects are in their persistent roots and W_KV (StepBytesMax) is stable.
	stepBytesSum := func(r *scaleServer) float64 {
		var sum float64
		for _, m := range endpointsScrape(t, r.s)["osmia_storage_step_bytes_total"].GetMetric() {
			sum += m.GetCounter().GetValue()
		}
		return sum
	}
	waitStableStop := func(r *scaleServer, label string) uint64 {
		t.Helper()
		prevStop := uint64(gauge(t, r.s, "osmia_disk_write_stop_bytes"))
		prevSteps := stepBytesSum(r)
		stableTicks := 0
		if !procrunner.Until(processLimit, func() bool {
			r.clk.step(time.Second)
			procrunner.WaitWallClockAdvance(t, scaleWaitInterval)
			curStop := uint64(gauge(t, r.s, "osmia_disk_write_stop_bytes"))
			curSteps := stepBytesSum(r)
			l0 := gauge(t, r.s, "osmia_storage_level0_runs")
			pending := gauge(t, r.s, "osmia_storage_merge_pending_bytes")
			if pending == 0 && l0 < 2 && curSteps == prevSteps && curStop > 0 && curStop == prevStop {
				stableTicks++
				return stableTicks >= 3
			}
			prevStop = curStop
			prevSteps = curSteps
			stableTicks = 0
			return false
		}) {
			t.Fatalf("timed out waiting for %s steady-state disk_write_stop_bytes (last=%d l0=%v mergePending=%v extraSlices=%v)",
				label, prevStop,
				gauge(t, r.s, "osmia_storage_level0_runs"),
				gauge(t, r.s, "osmia_storage_merge_pending_bytes"),
				gauge(t, r.s, "osmia_storage_extra_slices"),
			)
		}
		return prevStop
	}
	_ = waitStableStop(s1, "s1 pre-restart")
	// Stop and reopen once so all flushed runs (including kv_drop/kv_trunc in
	// L6 with t.base = L5) start from a settled state with zero in-flight
	// write-path background work before engaging cap and executing batch 1.
	s1Stamped := s1.scene(t, sceneStreamSegmentStamped)
	s1MaxAge := s1.scene(t, sceneStreamMaxAgeExpired)
	s1StopAt := s1.clk.now
	s1.stopped(t)
	s1 = startScaleServerAt(t, dir, true, scaleCapNone{}, s1StopAt)
	stopBytes := waitStableStop(s1, "s1 settled")
	t.Logf("s1 restart settled: preRestartStamped=%v preRestartMaxAge=%v postRestartMaxAge=%v postRestartStamped=%v stopBytes=%d",
		s1Stamped, s1MaxAge, s1.scene(t, sceneStreamMaxAgeExpired), s1.scene(t, sceneStreamSegmentStamped), stopBytes)

	// Explicit per-object-kind and per-root positive pre-delete controls.
	assertPositive := func(label string, root storageRoot, markers []string, exts ...string) canaryScanResult {
		t.Helper()
		scan := scanStorageRoots(t, dir, true, toByteSlices(markers), exts...)
		if got := scan.foundMarkerCount(root); got == 0 {
			t.Fatalf("pre-delete positive control %s found 0/%d markers in root %s (exts=%v files=%d bytes=%d)",
				label, len(markers), root, exts, scan.totalFiles, scan.totalBytes)
		}
		return scan
	}
	// ref_kv/ (SHARED tables)
	assertPositive("sh_gone_pks", rootRefKV, shGonePKs, ".data")
	assertPositive("sh_gone_inline", rootRefKV, shGoneInlineTags, ".data")
	assertPositive("sh_gone_value", rootRefKV, shGoneTags, ".value")
	assertPositive("sh_kept_inline", rootRefKV, refKeptTags, ".data")
	// shards/*/kv/ (each table's STRING PKs, inline .data bodies, and >16 KiB .value blobs)
	dropPKScan := assertPositive("kv_drop_pks", rootKV, kvDropPKs, ".data")
	assertPositive("kv_drop_inline", rootKV, kvDropInlineTags, ".data")
	assertPositive("kv_drop_value", rootKV, kvDropTags, ".value")
	truncPKScan := assertPositive("kv_trunc_pks", rootKV, kvTruncPKs, ".data")
	assertPositive("kv_trunc_inline", rootKV, kvTruncInlineTags, ".data")
	assertPositive("kv_trunc_value", rootKV, kvTruncTags, ".value")
	assertPositive("kv_kept_pks", rootKV, kvKeptPKs, ".data")
	assertPositive("kv_kept_inline", rootKV, kvKeptInlineTags, ".data")
	assertPositive("kv_kept_value", rootKV, kvKeptBlobTags, ".value")
	assertPositive("kv_tn_mixed_purge_pks", rootKV, mixedPurgePKs, ".data")
	assertPositive("kv_tn_mixed_keep_pks", rootKV, mixedKeepPKs, ".data")
	mixPurgeFiles := assertPositive("kv_tn_mixed_purge_value", rootKV, mixedPurgeTags, ".value").hitFiles(rootKV)
	mixKeepFiles := assertPositive("kv_tn_mixed_keep_value", rootKV, mixedKeepTags, ".value").hitFiles(rootKV)
	assertPositive("kv_tn_purge_pk", rootKV, []string{purgeTenantPK, purgeTenantInlinePK}, ".data")
	assertPositive("kv_tn_purge_inline", rootKV, []string{purgeTenantInlineTag}, ".data")
	assertPositive("kv_tn_purge_value", rootKV, []string{purgeTenantTag}, ".value")
	assertPositive("outbox_payload", rootKV, outboxTags)
	// shards/*/columnar/ (.cpart)
	assertPositive("col_t_purge", rootColumnar, colPurgeTags, ".cpart")
	assertPositive("col_t_kept", rootColumnar, colKeptTags, ".cpart")
	assertPositive("col_trunc", rootColumnar, colTruncTags, ".cpart")
	assertPositive("col_drop", rootColumnar, colDropTags, ".cpart")
	// shards/*/streams/ (both sealed and tail .seg files per mixed stream, plus drop/queue/keep/DLQ)
	for _, ms := range mixedStreams {
		sealedHits := assertPositive(ms.name+"_sealed", rootStreams, []string{ms.sealedTag}, ".seg").hitFiles(rootStreams)
		tailHits := assertPositive(ms.name+"_tail", rootStreams, []string{ms.tailTag}, ".seg").hitFiles(rootStreams)
		if slices.Equal(sealedHits, tailHits) {
			t.Fatalf("expected %s sealed and tail canaries in distinct .seg files, both hit %v", ms.name, sealedHits)
		}
	}
	assertPositive("s_drop", rootStreams, []string{sDropTag}, ".seg")
	assertPositive("q_drop", rootStreams, []string{qDropTag}, ".seg")
	assertPositive("s_keep", rootStreams, []string{skTag}, ".seg")
	assertPositive("s_dlq", rootStreams, []string{sDLQTag}, ".seg")

	// Shared .data files must contain both kv_drop and kv_trunc STRING PKs
	// (never unioning col_drop or .value-only body tags) so batch 2's
	// TRUNCATE overlaps batch 1's DROP range deletion on the exact same files.
	var sharedDataFiles []string
	truncPKData := truncPKScan.hitFiles(rootKV)
	for _, p := range dropPKScan.hitFiles(rootKV) {
		if slices.Contains(truncPKData, p) {
			sharedDataFiles = append(sharedDataFiles, p)
		}
	}
	if len(sharedDataFiles) == 0 {
		t.Fatalf("expected kv_drop and kv_trunc STRING PKs to share at least one .data file before deletion (dropData=%v truncData=%v)",
			dropPKScan.hitFiles(rootKV), truncPKData)
	}
	// Confirm mixed purged/kept .value files exist so bulk purged bytes stay
	// pinned on disk across restart until the 12h-20h rewrite.
	sharedMixValues := 0
	var sharedMixBytes uint64
	for _, p := range mixPurgeFiles {
		if slices.Contains(mixKeepFiles, p) {
			sharedMixValues++
			fi, err := os.Stat(p)
			if err != nil {
				t.Fatalf("stat shared mixed value file %s: %v", p, err)
			}
			sharedMixBytes += uint64(fi.Size())
		}
	}
	if sharedMixValues < mixedPairs/2 {
		t.Fatalf("expected >= %d shared mixed kv_tn .value files before deletion, got %d (purge=%d keep=%d)",
			mixedPairs/2, sharedMixValues, len(mixPurgeFiles), len(mixKeepFiles))
	}
	const minSharedMixBytes = uint64(24 << 20)
	if sharedMixBytes < minSharedMixBytes {
		t.Fatalf("shared mixed kv_tn .value bytes = %d, want >= %d", sharedMixBytes, minSharedMixBytes)
	}

	// Emit a fresh s_drop canary right before engaging cap and deleting batch 1
	// so wal/ transitions from confirmed positive hits to 0 hits within < 1h.
	var walTag string
	for range 5 {
		wt, wb := newBlob("sdwal", 64)
		emitCanarySQL(t, s1.cl, "", "s_drop", wb)
		if scanStorageRoots(t, dir, true, [][]byte{[]byte(wt)}, ".wal").foundMarkerCount(rootWAL) > 0 {
			walTag = wt
			batch1Gone = append(batch1Gone, wt)
			break
		}
	}
	if walTag == "" {
		t.Fatal("pre-delete streaming scan found zero canary hits in root wal")
	}

	// Re-probe used space and engage SpaceFS cap mode below the settled
	// disk_write_stop_bytes, then verify client refusal.
	_, usedBefore := s1.setSpaceCap(t, scaleProbeCapBytes, false)
	if liveStop := uint64(gauge(t, s1.s, "osmia_disk_write_stop_bytes")); liveStop > 0 {
		stopBytes = liveStop
	}
	// Derive capBytes from the physically pinned sharedMixBytes (rather than
	// usedBefore, which includes unshared files unlinked on s1 -> s2 restart):
	// s2 starts with free ~= stopBytes - sharedMixBytes/2 (< s2 stop even after
	// stop variation) and recovers to free ~= stopBytes + sharedMixBytes/2
	// (> stopAfter once those pinned mixed .value files are rewritten).
	if stopBytes == 0 {
		t.Fatal("osmia_disk_write_stop_bytes = 0 on durable server")
	}
	capDeficit := sharedMixBytes / 2
	if usedBefore <= capDeficit {
		t.Fatalf("usedBefore %d <= capDeficit %d", usedBefore, capDeficit)
	}
	capBytes := stopBytes + capDeficit
	s1.setSpaceCap(t, capBytes, true)
	t.Logf("s1 cap engaged: usedBefore=%d stopBefore=%d capBytes=%d l0=%v extraSlices=%v sharedData=%v sharedMixValues=%d sharedMixBytes=%d",
		usedBefore, stopBytes, capBytes,
		gauge(t, s1.s, "osmia_storage_level0_runs"),
		gauge(t, s1.s, "osmia_storage_extra_slices"),
		sharedDataFiles, sharedMixValues, sharedMixBytes)
	assertDiskFullRefusesClient(t, s1, "kv_kept", "s_keep")

	// Batch 1 deletions while full at t_del1.
	tDel1 := s1.clk.offset()
	s1.cl.execDDL(t,
		sqlStep("DROP TABLE sh_gone"),
		sqlStep("DROP TABLE kv_drop"),
		sqlStep("DROP TABLE col_drop"),
		sqlStep("DROP STREAM s_drop"),
		sqlStep("DROP QUEUE q_drop"),
		sqlStep("DROP CONSUMER c_dlq"),
	)
	if s1Stamped == 0 {
		if !procrunner.Until(streamErasePatience, func() bool { return s1.scene(t, sceneStreamSegmentStamped) >= 1 }) {
			t.Fatalf("timed out waiting for s_dlq erasure stamp after DROP CONSUMER (stamped=%v maxAge=%v erased=%v sdlqHits=%v)",
				s1.scene(t, sceneStreamSegmentStamped),
				s1.scene(t, sceneStreamMaxAgeExpired),
				s1.scene(t, sceneStreamSegmentErased),
				scanStorageRoots(t, dir, true, [][]byte{[]byte(sDLQTag)}, ".seg").hitFiles(rootStreams),
			)
		}
	}

	// Measure the < 1h WAL erasure bound directly on s1 right after confirming
	// positive wal/ hits (walTag > 0 -> 0 hits strictly before t_del1 + 1h).
	batch1WALDeadline := s1.clk.t0.Add(tDel1 + time.Hour)
	walTagBytes := [][]byte{[]byte(walTag)}
	batch1Bytes := toByteSlices(batch1Gone)
	s1.clk.paceUntil(t, "s1 wal/ erasure < 1h from t_del1", 5*time.Minute, batch1WALDeadline.Add(-5*time.Minute), batch1WALDeadline.Add(-time.Second), batch1WALDeadline,
		func() bool {
			return len(scanStorageRoots(t, dir, true, walTagBytes, ".wal").hitFiles(rootWAL)) == 0 &&
				len(scanStorageRoots(t, dir, true, batch1Bytes, ".wal").hitFiles(rootWAL)) == 0
		},
		func() string {
			return fmt.Sprintf("walTagHits=%v batch1WalHits=%v",
				scanStorageRoots(t, dir, true, walTagBytes, ".wal").hitFiles(rootWAL),
				scanStorageRoots(t, dir, true, batch1Bytes, ".wal").hitFiles(rootWAL),
			)
		},
	)

	// Advance to 10h (< RewriteStartAge = 12h) from t_del1 so coalesced
	// DeleteRange on files shared with batch 1 must keep t_del1's original
	// uptime deadline; with a 10h gap, t_del1+20h (urgent rewrite) precedes
	// t_del2+12h (RewriteStartAge).
	targetDel2 := s1.clk.t0.Add(tDel1 + 10*time.Hour)
	for s1.clk.now.Before(targetDel2) {
		s1.clk.stepToward(time.Hour, targetDel2)
		procrunner.WaitWallClockAdvance(t, scaleWaitInterval)
	}

	// Assert kv_drop PKs still exist in the shared .data file(s) right before batch 2.
	kvDropPKBytes := toByteSlices(kvDropPKs)
	kvTruncPKBytes := toByteSlices(kvTruncPKs)
	preB2Drop := scanStorageRoots(t, dir, true, kvDropPKBytes, ".data").hitFiles(rootKV)
	preB2Trunc := scanStorageRoots(t, dir, true, kvTruncPKBytes, ".data").hitFiles(rootKV)
	preB2Shared := false
	for _, p := range sharedDataFiles {
		if slices.Contains(preB2Drop, p) && slices.Contains(preB2Trunc, p) {
			preB2Shared = true
			break
		}
	}
	if !preB2Shared {
		t.Fatalf("expected kv_drop and kv_trunc PKs to still exist in shared .data files %v right before batch 2 (drop=%v trunc=%v)",
			sharedDataFiles, preB2Drop, preB2Trunc)
	}

	// Batch 2 deletions while still full at t_del2.
	tDel2 := s1.clk.offset()
	s1.cl.batch(t, sqlStep("TRUNCATE TABLE kv_trunc"))
	s1.cl.batchIn(t, truncTenant,
		sqlStep("TRUNCATE TABLE col_trunc"),
		sqlStep("TRUNCATE STREAM s_trunc"),
		sqlStep("TRUNCATE QUEUE q_trunc"),
	)
	s1.cl.batchIn(t, purgeTenant, sqlStep("PURGE TENANT FORCE"))
	for _, ptn := range mixedPurgeTenants {
		s1.cl.batchIn(t, ptn, sqlStep("PURGE TENANT FORCE"))
	}
	dropOutbox(t, s1.cl, "DROP OUTBOX FROM TENANT tk_string 'snd_obx' ON s_outbox", nil, outboxPending)
	wantStamped := float64(4) - s1Stamped
	if !procrunner.Until(streamErasePatience, func() bool { return s1.scene(t, sceneStreamSegmentStamped) >= wantStamped }) {
		t.Fatalf("timed out waiting for all mixed stream erasure stamps: stamped=%v want=%v (preRestart=%v)", s1.scene(t, sceneStreamSegmentStamped), wantStamped, s1Stamped)
	}
	s1Uptime := s1.clk.offset()
	t.Logf("s1 pre-stop: free=%v stop=%v l0=%v extraSlices=%v tDel1=%s tDel2=%s uptime=%s",
		gauge(t, s1.s, "osmia_disk_free_bytes"),
		gauge(t, s1.s, "osmia_disk_write_stop_bytes"),
		gauge(t, s1.s, "osmia_storage_level0_runs"),
		gauge(t, s1.s, "osmia_storage_extra_slices"),
		tDel1, tDel2, s1Uptime,
	)
	s1.stopped(t)

	// Confirm kv_drop PKs still exist in the shared .data file(s) right after
	// stop before starting s2.
	postStopDrop := scanStorageRoots(t, dir, false, kvDropPKBytes, ".data").hitFiles(rootKV)
	postStopShared := false
	for _, p := range sharedDataFiles {
		if slices.Contains(postStopDrop, p) {
			postStopShared = true
			break
		}
	}
	if !postStopShared {
		t.Fatalf("expected kv_drop PKs to still exist in shared .data files %v right after restart stop (drop=%v)",
			sharedDataFiles, postStopDrop)
	}

	// Restart with startup SpaceFS cap override active BEFORE diskmon's first sample.
	s2 := startScaleServer(t, dir, true, scaleCapBytes{capBytes: capBytes, enospc: true})
	t.Logf("s2 start: free=%v stop=%v cap=%d l0=%v extraSlices=%v",
		gauge(t, s2.s, "osmia_disk_free_bytes"),
		gauge(t, s2.s, "osmia_disk_write_stop_bytes"),
		capBytes,
		gauge(t, s2.s, "osmia_storage_level0_runs"),
		gauge(t, s2.s, "osmia_storage_extra_slices"),
	)
	if free, stop := gauge(t, s2.s, "osmia_disk_free_bytes"), gauge(t, s2.s, "osmia_disk_write_stop_bytes"); free >= stop {
		t.Fatalf("restarted server did not start under DISK_FULL from t=0: free=%v stop=%v cap=%d", free, stop, capBytes)
	}
	resumedBefore := s2.scene(t, sceneDiskFullResumed)
	erasedBefore := s2.scene(t, sceneStreamSegmentErased)

	// 1. WAL stays clear for all batch 1 and batch 2 markers within < 1h of t_del2.
	allGone := slices.Concat(batch1Gone, batch2Gone)
	allGoneBytes := toByteSlices(allGone)
	walDeadline := s2.clk.t0.Add(time.Hour)
	s2.clk.paceUntil(t, "s2 wal/ erasure < 1h", 5*time.Minute, s2.clk.t0.Add(55*time.Minute), walDeadline.Add(-time.Second), walDeadline,
		func() bool {
			scan := scanStorageRoots(t, dir, true, allGoneBytes, ".wal")
			return len(scan.allHitFiles()) == 0
		},
		func() string {
			scan := scanStorageRoots(t, dir, true, allGoneBytes, ".wal")
			return fmt.Sprintf("walHits=%v", scan.hitFiles(rootWAL))
		},
	)

	// 2. Coalesced DeleteRange check: kv_drop STRING PKs in the shared .data
	// file(s) (sharing .data files with kv_trunc) must clear strictly before
	// t_del2 + RewriteStartAge (12h), proving the original t_del1 timestamp was
	// preserved instead of overwritten with t_del2.
	const rewriteStartAge = 12 * time.Hour
	coalescedRem := (tDel2 + rewriteStartAge) - s1Uptime
	coalescedDeadline := s2.clk.t0.Add(coalescedRem)
	s2.clk.paceUntil(t, "coalesced shared .data erasure < t_del2+RewriteStartAge", 15*time.Minute, coalescedDeadline.Add(-5*time.Minute), coalescedDeadline.Add(-time.Minute), coalescedDeadline,
		func() bool {
			dropHits := scanStorageRoots(t, dir, true, kvDropPKBytes, ".data").hitFiles(rootKV)
			for _, p := range sharedDataFiles {
				if slices.Contains(dropHits, p) {
					return false
				}
			}
			return true
		},
		func() string {
			dropHits := scanStorageRoots(t, dir, true, kvDropPKBytes, ".data").hitFiles(rootKV)
			return fmt.Sprintf("sharedData=%v dropHits=%v deletedFiles=%v",
				sharedDataFiles, dropHits, gauge(t, s2.s, "osmia_storage_deleted_data_files"))
		},
	)

	// 3. Remaining batch 1 markers clear strictly before t_del1 + 24h.
	batch1Rem := (tDel1 + 24*time.Hour) - s1Uptime
	b1Deadline := s2.clk.t0.Add(batch1Rem)
	s2.clk.paceUntil(t, "batch1 5-root erasure < t_del1+24h", 15*time.Minute, b1Deadline.Add(-5*time.Minute), b1Deadline.Add(-time.Minute), b1Deadline,
		func() bool {
			scan := scanStorageRoots(t, dir, true, batch1Bytes)
			return len(scan.allHitFiles()) == 0
		},
		func() string {
			scan := scanStorageRoots(t, dir, true, batch1Bytes)
			return fmt.Sprintf("batch1Hits=%v deletedFiles=%v", scan.allHitFiles(), gauge(t, s2.s, "osmia_storage_deleted_data_files"))
		},
	)

	// 4. Remaining deleted canaries & STRING PKs clear across all 5 roots
	// strictly before t_del2 + 24h, free space rises >= disk_write_stop_bytes,
	// disk_full_resumed fires, and stream_segment_erased fires.
	batch2Rem := (tDel2 + 24*time.Hour) - s1Uptime
	b2Deadline := s2.clk.t0.Add(batch2Rem)
	s2.clk.paceUntil(t, "all-roots erasure and disk_full_resumed < t_del2+24h", 15*time.Minute, b2Deadline.Add(-5*time.Minute), b2Deadline.Add(-time.Minute), b2Deadline,
		func() bool {
			if s2.scene(t, sceneStreamSegmentErased) <= erasedBefore {
				return false
			}
			if s2.scene(t, sceneDiskFullResumed) <= resumedBefore {
				return false
			}
			if gauge(t, s2.s, "osmia_disk_free_bytes") < gauge(t, s2.s, "osmia_disk_write_stop_bytes") {
				return false
			}
			scan := scanStorageRoots(t, dir, true, allGoneBytes)
			return len(scan.allHitFiles()) == 0
		},
		func() string {
			scan := scanStorageRoots(t, dir, true, allGoneBytes)
			return fmt.Sprintf("erasedDelta=%v resumedDelta=%v free=%v stop=%v deletedFiles=%v hits=%v",
				s2.scene(t, sceneStreamSegmentErased)-erasedBefore,
				s2.scene(t, sceneDiskFullResumed)-resumedBefore,
				gauge(t, s2.s, "osmia_disk_free_bytes"),
				gauge(t, s2.s, "osmia_disk_write_stop_bytes"),
				gauge(t, s2.s, "osmia_storage_deleted_data_files"),
				scan.allHitFiles(),
			)
		},
	)

	// Fresh client INSERT and EMIT succeed under the UNCHANGED capBytes.
	if out := s2.cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{sqlStep("INSERT INTO kv_kept (id, body) VALUES ($p1, $p2)", stringValue("recovered-pk"), stringValue("recovered-body"))},
	}); out.code != 0 {
		t.Fatalf("fresh INSERT after automatic erasure recovery failed under unchanged cap %d: %s", capBytes, out)
	}
	if out := s2.cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{sqlStep("EMIT INTO s_keep (body) VALUES ('recovered-event')")},
	}); out.code != 0 {
		t.Fatalf("fresh EMIT after automatic erasure recovery failed under unchanged cap %d: %s", capBytes, out)
	}
	freeAfter := uint64(gauge(t, s2.s, "osmia_disk_free_bytes"))
	stopAfter := uint64(gauge(t, s2.s, "osmia_disk_write_stop_bytes"))
	s2.stopped(t)

	// Stopped-server 5-root streaming scan requires zero errors.
	postGone := scanStorageRoots(t, dir, false, toByteSlices(slices.Concat(allGone, batch1PKs, batch2PKs)))
	if hits := postGone.allHitFiles(); len(hits) > 0 {
		t.Fatalf("deleted canary or STRING PK bytes remained after recovery in %v", hits)
	}
	for _, tc := range []struct {
		root storageRoot
		tags []string
	}{
		{root: rootRefKV, tags: refKeptTags},
		{root: rootKV, tags: kvKeptTags},
		{root: rootColumnar, tags: colKeptTags},
		{root: rootStreams, tags: strmKeepTags},
	} {
		ctrl := scanStorageRoots(t, dir, false, toByteSlices(tc.tags))
		if len(ctrl.hitFiles(tc.root)) == 0 {
			t.Fatalf("kept control canaries missing from root %s after recovery", tc.root)
		}
	}
	t.Logf("usedBefore=%d cap=%d freeAfter=%d stopAfter=%d totalFiles=%d totalBytes=%d",
		usedBefore, capBytes, freeAfter, stopAfter, postGone.totalFiles, postGone.totalBytes)
}

func TestDiskFullScaleOldVersionErase168h(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	rnd := rand.New(rand.NewPCG(1642, 2))

	one := startScaleServer(t, dir, true, scaleCapNone{})
	// Create all tables (including col_ver) before draining global's L0 runs
	// so catsync writes no extra L0 run onto global ahead of two's updates.
	one.cl.execDDL(t,
		sqlStep(createTKString),
		sqlStep("CREATE TABLE kv_inline (id STRING, body STRING, PRIMARY KEY (id))"),
		sqlStep("CREATE TABLE kv_blob (id STRING, body STRING, PRIMARY KEY (id))"),
		sqlStep("CREATE TABLE kv_pad (id INT64, body STRING, PRIMARY KEY (id))"),
		sqlStep("CREATE TABLE col_ver (tn tk_string, id STRING, v INT64, body STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
	)
	const (
		kvRows  = 48
		colRows = 80
		updRows = 4
	)
	inlinePKs := make([]string, kvRows)
	inlineOld := make([]string, kvRows)
	blobPKs := make([]string, kvRows)
	blobOld := make([]string, kvRows)
	for i := range kvRows {
		inlinePKs[i] = fmt.Sprintf("inl-%03d-%s", i, randomLetters(rnd, 12))
		inlineOld[i] = "inlold-" + randomLetters(rnd, scaleInlineBytes-7)
		blobPKs[i] = fmt.Sprintf("blb-%03d-%s", i, randomLetters(rnd, 12))
		tag := fmt.Sprintf("blbold-%03d-%s", i, randomLetters(rnd, 24))
		blobOld[i] = tag
		one.cl.batch(t,
			sqlStep("INSERT INTO kv_inline (id, body) VALUES ($p1, $p2)", stringValue(inlinePKs[i]), stringValue(inlineOld[i])),
			sqlStep("INSERT INTO kv_blob (id, body) VALUES ($p1, $p2)", stringValue(blobPKs[i]), stringValue(tag+randomLetters(rnd, scaleBlobBytes-len(tag)))),
		)
	}
	colPKs := make([]string, colRows)
	colOld := make([]string, colRows)
	var colSteps []*osmiav1.SqlStep
	for i := range colRows {
		colPKs[i] = fmt.Sprintf("cv-%04d-%s", i, randomLetters(rnd, 14))
		colOld[i] = "colold-" + randomLetters(rnd, 48)
		colSteps = append(colSteps, sqlStep("INSERT INTO col_ver (id, v, body) VALUES ($p1, $p2, $p3)", stringValue(colPKs[i]), int64Value(int64(i)), stringValue(colOld[i])))
	}
	one.cl.batchIn(t, "pa", colSteps...)
	awaitPartsClocked(t, one.s, one.clk.control, 0)
	one.stopped(t)

	// Reopen with zero in-flight data flushes so settleKVBaseLevel drains
	// global's L0 cleanly to 0 before two's single-batch updates.
	oneB := startScaleServer(t, dir, true, scaleCapNone{})
	settleKVBaseLevel(t, oneB)
	oneB.stopped(t)

	// Execute same-value no-op UPDATEs and a single batch of distinct-value
	// UPDATEs / DELETEs so global's updates sit in one L0 run without
	// triggering an L0 merge ahead of old-version rewrite.
	two := startScaleServer(t, dir, true, scaleCapNone{})
	assertUpdateAxes(t, two.cl, "", sqlStep("UPDATE kv_inline SET body = body WHERE id = $p1", stringValue(inlinePKs[0])), 1, 0)
	assertUpdateAxes(t, two.cl, "", sqlStep("UPDATE kv_blob SET body = body WHERE id = $p1", stringValue(blobPKs[0])), 1, 0)
	assertUpdateAxes(t, two.cl, "pa", sqlStep("UPDATE col_ver SET v = v WHERE id = $p1", stringValue(colPKs[0])), 1, 0)

	var (
		inlineNew   []string
		blobNew     []string
		colNew      []string
		oldGone     []string
		kvMutSteps  []*osmiav1.SqlStep
		kvWantM     []uint64
		kvWantC     []uint64
		colMutSteps []*osmiav1.SqlStep
		colWantM    []uint64
		colWantC    []uint64
	)
	for i := range updRows {
		in := "inlnew-" + randomLetters(rnd, scaleInlineBytes-7)
		inlineNew = append(inlineNew, in)
		oldGone = append(oldGone, inlineOld[i])
		kvMutSteps = append(kvMutSteps, sqlStep("UPDATE kv_inline SET body = $p1 WHERE id = $p2", stringValue(in), stringValue(inlinePKs[i])))
		kvWantM, kvWantC = append(kvWantM, 1), append(kvWantC, 1)

		bt := fmt.Sprintf("blbnew-%03d-%s", i, randomLetters(rnd, 24))
		blobNew = append(blobNew, bt)
		oldGone = append(oldGone, blobOld[i])
		kvMutSteps = append(kvMutSteps, sqlStep("UPDATE kv_blob SET body = $p1 WHERE id = $p2", stringValue(bt+randomLetters(rnd, scaleBlobBytes-len(bt))), stringValue(blobPKs[i])))
		kvWantM, kvWantC = append(kvWantM, 1), append(kvWantC, 1)

		cn := "colnew-" + randomLetters(rnd, 48)
		colNew = append(colNew, cn)
		oldGone = append(oldGone, colOld[i])
		colMutSteps = append(colMutSteps, sqlStep("UPDATE col_ver SET body = $p1 WHERE id = $p2", stringValue(cn), stringValue(colPKs[i])))
		colWantM, colWantC = append(colWantM, 1), append(colWantC, 1)
	}
	for i := updRows; i < updRows+2; i++ {
		oldGone = append(oldGone, colPKs[i], colOld[i])
		colMutSteps = append(colMutSteps, sqlStep("DELETE FROM col_ver WHERE id = $p1", stringValue(colPKs[i])))
		colWantM, colWantC = append(colWantM, 1), append(colWantC, 1)
	}
	assertBatchAxes(t, two.cl, "", kvMutSteps, kvWantM, kvWantC)
	assertBatchAxes(t, two.cl, "pa", colMutSteps, colWantM, colWantC)
	two.stopped(t)
	if hits := scanStorageRoots(t, dir, false, toByteSlices(inlineOld[:updRows]), ".data").hitFiles(rootKV); len(hits) == 0 {
		anyInl := scanStorageRoots(t, dir, false, toByteSlices(inlineOld[:updRows])).hitFiles(rootKV)
		t.Fatalf("pre-rewrite inline old-version canaries missing from shards/*/kv/*.data (anyKV=%v)", anyInl)
	}
	if hits := scanStorageRoots(t, dir, false, toByteSlices(blobOld[:updRows]), ".value").hitFiles(rootKV); len(hits) == 0 {
		t.Fatal("pre-rewrite large-value old-version canaries missing from shards/*/kv/*.value")
	}
	if hits := scanStorageRoots(t, dir, false, toByteSlices(colOld[:updRows+2]), ".cpart").hitFiles(rootColumnar); len(hits) == 0 {
		t.Fatal("pre-rewrite columnar old-version canaries missing from shards/*/columnar/*.cpart")
	}

	// Advance os_clock strictly < 168h with zero client writes.
	three := startScaleServer(t, dir, true, scaleCapNone{})
	sceneBefore := three.scene(t, sceneKVOldVersionRewritten)
	const (
		stepCap  = 167*time.Hour + 55*time.Minute
		hardCap  = 167*time.Hour + 59*time.Minute
		deadline = 168 * time.Hour
	)
	oldGoneBytes := toByteSlices(oldGone)
	three.clk.paceUntil(t, "old-version 5-root erasure < 168h", 4*time.Hour, three.clk.t0.Add(stepCap), three.clk.t0.Add(hardCap), three.clk.t0.Add(deadline),
		func() bool {
			if three.scene(t, sceneKVOldVersionRewritten) <= sceneBefore {
				return false
			}
			if gauge(t, three.s, "osmia_storage_unverified_oldest_age_seconds") >= oldVersionUrgentAge.Seconds() {
				return false
			}
			return len(scanStorageRoots(t, dir, true, oldGoneBytes).allHitFiles()) == 0
		},
		func() string {
			scan := scanStorageRoots(t, dir, true, oldGoneBytes)
			return fmt.Sprintf("sceneDelta=%v unverifiedAge=%v hits=%v",
				three.scene(t, sceneKVOldVersionRewritten)-sceneBefore,
				gauge(t, three.s, "osmia_storage_unverified_oldest_age_seconds"),
				scan.allHitFiles(),
			)
		},
	)
	three.stopped(t)

	// Stopped-server 5-root verification with zero errors.
	postGone := scanStorageRoots(t, dir, false, oldGoneBytes)
	if hits := postGone.allHitFiles(); len(hits) > 0 {
		t.Fatalf("overwritten old-version canary bytes remained after < 168h in %v", hits)
	}
	if got := scanStorageRoots(t, dir, false, toByteSlices(inlineNew), ".data").foundMarkerCount(rootKV); got != len(inlineNew) {
		t.Fatalf("current inline values found %d/%d in shards/*/kv/*.data after rewrite", got, len(inlineNew))
	}
	if got := scanStorageRoots(t, dir, false, toByteSlices(blobNew), ".value").foundMarkerCount(rootKV); got != len(blobNew) {
		t.Fatalf("current large values found %d/%d in shards/*/kv/*.value after rewrite", got, len(blobNew))
	}
	if got := scanStorageRoots(t, dir, false, toByteSlices(colNew), ".cpart").foundMarkerCount(rootColumnar); got != len(colNew) {
		t.Fatalf("updated columnar values found %d/%d in shards/*/columnar/*.cpart after rewrite", got, len(colNew))
	}
	if got := scanStorageRoots(t, dir, false, toByteSlices(colOld[updRows+2:]), ".cpart").foundMarkerCount(rootColumnar); got != len(colOld[updRows+2:]) {
		t.Fatalf("untouched columnar values found %d/%d in shards/*/columnar/*.cpart after rewrite", got, len(colOld[updRows+2:]))
	}
	t.Logf("old-version 5-root scan ok: files=%d bytes=%d offset=%s", postGone.totalFiles, postGone.totalBytes, three.clk.offset())
}

func TestDiskFullScaleOutboxPartialHourAndRetiredDedup24h(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	s1 := startScaleServer(t, dir, false, scaleCapNone{})

	s1.cl.execDDL(t,
		sqlStep(createTKString),
		sqlStep("CREATE TABLE kv_pad (tn tk_string, id STRING, body STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
		sqlStep("CREATE STREAM q_gap (ws tk_string, kind STRING, body STRING) TENANT KEY (ws)"),
		sqlStep("CREATE STREAM q_live (ws tk_string, kind STRING, body STRING) TENANT KEY (ws)"),
		sqlStep("CREATE STREAM s_refuse (body STRING)"),
		sqlStep("CREATE TABLE kv_refuse (id STRING, body STRING, PRIMARY KEY (id))"),
		sqlStep("CREATE CONSUMER cq ON q_live"),
	)

	const (
		groups         = 300
		batchReceivers = 10
		dataBodyBytes  = 2 << 10
		valBodyBytes   = 32 << 10
	)
	rnd := rand.New(rand.NewPCG(1642, 3))
	controlled(t, s1.cl, "PAUSE OUTBOX", true)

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
		res := s1.cl.emitIn(t, "snd", steps...)
		for _, step := range res {
			retiredMarkers = append(retiredMarkers, parseReturnedUUIDBytes(t, step))
		}
	}

	// Confirm pre-flush presence in wal/, then flush hour-0 q_gap events into
	// L0 run 1 on sender "snd"'s shard (s1 stop), add a tiny L0 run 2 on the
	// same shard (s2 stop), and merge both into the base level at hour 0
	// (L0 = 0 on "snd"). That keeps q_gap's .data and .value files physically
	// on disk alongside flushed retired_dedup in L0 run 1 after delivery
	// instead of dropping q_gap via an immediate L0 merge.
	if got := scanStorageRoots(t, dir, true, slices.Concat(dataMarkers, valueMarkers), ".wal").foundMarkerCount(rootWAL); got == 0 {
		t.Fatal("pre-flush outbox canaries missing from wal/")
	}
	s1.stopped(t)

	s2 := startScaleServer(t, dir, false, scaleCapNone{})
	s2.cl.batchIn(t, "snd", sqlStep("INSERT INTO kv_pad (id, body) VALUES ('pad', 'pad')"))
	s2.stopped(t)

	s := startScaleServer(t, dir, false, scaleCapNone{})
	// The level0_merge of "snd"'s two L0 runs can finish during s2.stopped(t),
	// between n.checkpointer.Checkpoint() and sh.machine.Close(), or right
	// after s3 opens. Either leaves "snd" at L0 = 0 with q_gap in the base
	// level.
	if !procrunner.Until(processLimit, func() bool {
		return gauge(t, s.s, "osmia_storage_level0_runs") < 2 && gauge(t, s.s, "osmia_storage_merge_pending_bytes") == 0
	}) {
		t.Fatalf("timed out waiting for q_gap base-level merge at hour 0 (l0=%v mergePending=%v)",
			gauge(t, s.s, "osmia_storage_level0_runs"),
			gauge(t, s.s, "osmia_storage_merge_pending_bytes"),
		)
	}
	if got := scanStorageRoots(t, dir, true, dataMarkers, ".data").foundMarkerCount(rootKV); got == 0 {
		t.Fatal("q_gap inline outbox_payload canaries missing from .data before delivery")
	}
	if got := scanStorageRoots(t, dir, true, valueMarkers, ".value").foundMarkerCount(rootKV); got == 0 {
		t.Fatal("q_gap large outbox_payload canaries missing from .value before delivery")
	}

	controlled(t, s.cl, "RESUME OUTBOX", true)
	eventually(t, "all 600 initial events delivered and retired", func() bool {
		return len(outboxRows(t, s.cl)) == 0
	})
	s.cl.execDDL(t, sqlStep("DROP STREAM q_gap"))
	deletedAt := s.clk.now

	controlled(t, s.cl, "PAUSE OUTBOX", true)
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
		s.cl.emitIn(t, "snd", steps...)
	}

	// Confirm retired_dedup canaries hit wal/ before the 30m checkpoint
	// flushes them into L0 run 1 and truncates wal/ strictly < 1h from deletion.
	if got := scanStorageRoots(t, dir, true, retiredMarkers, ".wal").foundMarkerCount(rootWAL); got == 0 {
		t.Fatal("pre-checkpoint retired_dedup canaries missing from wal/")
	}
	// Pace virtual time in 5m steps so the 1m statement_stats flush completes
	// before the 30m checkpoint flushes retired_dedup into .data and truncates
	// wal/ strictly < 1h from deletion.
	walDeadline := deletedAt.Add(time.Hour)
	walStepCap := walDeadline.Add(-5 * time.Minute)
	walTickCap := walDeadline.Add(-time.Second)
	allDead := slices.Concat(dataMarkers, valueMarkers, retiredMarkers)
	s.clk.paceUntil(t, "retired_dedup in .data and wal/ clear < 1h", 5*time.Minute, walStepCap, walTickCap, walDeadline,
		func() bool {
			retHits := scanStorageRoots(t, dir, true, retiredMarkers, ".data").hitFiles(rootKV)
			walHits := scanStorageRoots(t, dir, true, allDead, ".wal").hitFiles(rootWAL)
			return len(retHits) > 0 && len(walHits) == 0
		},
		func() string {
			return fmt.Sprintf("fromDeletion=%s ret=%d wal=%v",
				s.clk.now.Sub(deletedAt),
				len(scanStorageRoots(t, dir, true, retiredMarkers, ".data").hitFiles(rootKV)),
				scanStorageRoots(t, dir, true, allDead, ".wal").hitFiles(rootWAL),
			)
		},
	)

	// Fence all 300 receivers, resume outbox, then engage SpaceFS cap mode and
	// unfence so every pending group enters receiver DISK_FULL hold.
	for i := range groups {
		dst := fmt.Sprintf("r_%03d", i)
		if out := s.cl.executeTx(t, &osmiav1.ExecuteTxRequest{
			Tenant:     tenantKey(dst),
			FenceToken: fenceToken(dst),
			Steps:      []*osmiav1.SqlStep{sqlStep("FENCE TENANT")},
		}); out.code != 0 {
			t.Fatalf("FENCE TENANT %s: %s", dst, out)
		}
	}
	controlled(t, s.cl, "RESUME OUTBOX", true)
	eventually(t, "all 300 pending groups held with TENANT_FENCED", func() bool {
		rows := s.cl.queryNotRecorded(t, "", "CROSS TENANT SELECT last_error_reason FROM system.outbox")
		n := 0
		for _, r := range rows {
			if r.GetValues()[0].GetStringValue() == "TENANT_FENCED" {
				n++
			}
		}
		return n == groups
	})

	// Assert all three dead canary kinds are physically present on disk at the
	// exact moment SpaceFS cap mode is engaged.
	preDataScan := scanStorageRoots(t, dir, true, dataMarkers, ".data")
	preValScan := scanStorageRoots(t, dir, true, valueMarkers, ".value")
	preRetScan := scanStorageRoots(t, dir, true, retiredMarkers, ".data")
	if got := preDataScan.foundMarkerCount(rootKV); got == 0 {
		t.Fatalf("pre-cap scan found 0/%d dataMarkers in .data", len(dataMarkers))
	}
	if got := preValScan.foundMarkerCount(rootKV); got == 0 {
		t.Fatalf("pre-cap scan found 0/%d valueMarkers in .value", len(valueMarkers))
	}
	if got := preRetScan.foundMarkerCount(rootKV); got == 0 {
		t.Fatalf("pre-cap scan found 0/%d retiredMarkers in .data", len(retiredMarkers))
	}
	var reclaimableBytes uint64
	for _, p := range preValScan.hitFiles(rootKV) {
		fi, err := os.Stat(p)
		if err != nil {
			t.Fatalf("stat pre-cap value file %s: %v", p, err)
		}
		reclaimableBytes += uint64(fi.Size())
	}
	const minReclaimable = uint64(8 << 20)
	if reclaimableBytes < minReclaimable {
		t.Fatalf("pre-cap reclaimable .value bytes = %d, want >= %d", reclaimableBytes, minReclaimable)
	}

	_, usedBefore := s.setSpaceCap(t, scaleProbeCapBytes, false)
	stopBytes := uint64(gauge(t, s.s, "osmia_disk_write_stop_bytes"))
	if stopBytes == 0 {
		t.Fatal("osmia_disk_write_stop_bytes = 0 on durable server")
	}
	// Place cap strictly below stop by half the physically reclaimable .value
	// bytes so stop drift and 300-delivery growth cannot prevent recovery.
	capDeficit := reclaimableBytes / 2
	if stopBytes <= capDeficit {
		t.Fatalf("stopBytes %d <= capDeficit %d", stopBytes, capDeficit)
	}
	capBytes := usedBefore + stopBytes - capDeficit
	availEngaged, usedEngaged := s.setSpaceCap(t, capBytes, true)
	t.Logf("outbox cap engaged: data=%d/%d value=%d/%d retired=%d/%d reclaimableValueBytes=%d capDeficit=%d usedBefore=%d usedEngaged=%d availEngaged=%d stopBytes=%d capBytes=%d",
		preDataScan.foundMarkerCount(rootKV), len(dataMarkers),
		preValScan.foundMarkerCount(rootKV), len(valueMarkers),
		preRetScan.foundMarkerCount(rootKV), len(retiredMarkers),
		reclaimableBytes, capDeficit, usedBefore, usedEngaged, availEngaged, stopBytes, capBytes,
	)
	resumedBefore := s.scene(t, sceneDiskFullResumed)
	adjRejBefore := s.scene(t, sceneDiskFullRejected)
	assertDiskFullRefusesClient(t, s, "kv_refuse", "s_refuse")

	for i := range groups {
		dst := fmt.Sprintf("r_%03d", i)
		if out := s.cl.executeTx(t, &osmiav1.ExecuteTxRequest{
			Tenant:     tenantKey(dst),
			FenceToken: fenceToken(dst),
			Steps:      []*osmiav1.SqlStep{sqlStep("UNFENCE TENANT")},
		}); out.code != 0 {
			t.Fatalf("UNFENCE TENANT %s during DISK_FULL: %s", dst, out)
		}
	}
	eventually(t, "all 300 pending groups held with DISK_FULL", func() bool {
		return outboxDiskFullCount(t, s.cl) == groups
	})
	if got := s.scene(t, sceneDiskFullRejected) - adjRejBefore; got < 1 {
		t.Fatalf("scene %s delta = %v after 300 outbox receiver DISK_FULL holds, want >= 1", sceneDiskFullRejected, got)
	}

	s.clk.awaitUpkeepAt(t, s.clk.t0.Add(2*time.Hour+5*time.Minute), s.clk.t0.Add(2*time.Hour+20*time.Minute))
	s.clk.awaitUpkeepAt(t, s.clk.t0.Add(3*time.Hour+5*time.Minute), s.clk.t0.Add(3*time.Hour+20*time.Minute))

	const (
		erasureStepCap  = 23*time.Hour + 55*time.Minute
		erasureHardCap  = 23*time.Hour + 59*time.Minute
		erasureDeadline = 24 * time.Hour
	)
	s.clk.paceUntil(t, "outbox/retired 5-root erasure and recovery < 24h", 15*time.Minute, s.clk.t0.Add(erasureStepCap), s.clk.t0.Add(erasureHardCap), s.clk.t0.Add(erasureDeadline),
		func() bool {
			if s.scene(t, sceneDiskFullResumed) <= resumedBefore {
				return false
			}
			if gauge(t, s.s, "osmia_disk_free_bytes") < gauge(t, s.s, "osmia_disk_write_stop_bytes") {
				return false
			}
			return len(scanStorageRoots(t, dir, true, allDead).allHitFiles()) == 0
		},
		func() string {
			scan := scanStorageRoots(t, dir, true, allDead)
			return fmt.Sprintf("resumedDelta=%v free=%v stop=%v realBytes=%d deletedFiles=%v hits=%v",
				s.scene(t, sceneDiskFullResumed)-resumedBefore,
				gauge(t, s.s, "osmia_disk_free_bytes"),
				gauge(t, s.s, "osmia_disk_write_stop_bytes"),
				scan.totalBytes,
				gauge(t, s.s, "osmia_storage_deleted_data_files"),
				scan.allHitFiles(),
			)
		},
	)

	// Confirm automatic WakeAllDiskRecovered delivers all 300 live events
	// under the unchanged cap with zero loss and zero duplicates.
	eventually(t, "all 300 held groups delivered after automatic cap recovery", func() bool {
		return len(outboxRows(t, s.cl)) == 0
	})
	cs := s.cl.consume(t, "cq")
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
	s.stopped(t)

	if hits := scanStorageRoots(t, dir, false, allDead).allHitFiles(); len(hits) > 0 {
		t.Fatalf("dead outbox/retired canary bytes remained after recovery in %v", hits)
	}
}

func TestDiskFullScaleDefectGuards(t *testing.T) {
	parallel(t)

	t.Run("streaming_chunk_boundary", func(t *testing.T) {
		dir := t.TempDir()
		walPath := filepath.Join(dir, walDir)
		colPath := filepath.Join(dir, shardsDir, "global", "columnar")
		for _, p := range []string{walPath, colPath} {
			if err := os.MkdirAll(p, 0o700); err != nil {
				t.Fatal(err)
			}
		}
		rawCanary1 := []byte("BOUNDARY_RAW_CANARY1_012345678")
		rawCanary2 := []byte("BOUNDARY_RAW_CANARY2_987654321")
		cpartCanary1 := []byte("BOUNDARY_ZSTD_CPART_CANARY1_123456789")
		cpartCanary2 := []byte("BOUNDARY_ZSTD_CPART_CANARY2_987654321")
		oneByte := []byte{0xfd}

		overlap := len(cpartCanary1) - 1
		windowBytes := scanChunkBytes + overlap

		// Window 0 spans [0, windowBytes) where windowBytes = scanChunkBytes + overlap;
		// subsequent windows advance by scanChunkBytes, placing the second boundary
		// at windowBytes + scanChunkBytes.
		rawData := bytes.Repeat([]byte{'a'}, 2*windowBytes+64)
		copy(rawData[windowBytes-5:], rawCanary1)
		copy(rawData[windowBytes+scanChunkBytes-5:], rawCanary2)
		rawData[len(rawData)-1] = oneByte[0]
		if err := os.WriteFile(filepath.Join(walPath, "0001.wal"), rawData, 0o600); err != nil {
			t.Fatal(err)
		}

		// Build a >2-window .cpart column chunk where zstd Huffman-compresses
		// the literal stream (using non-repeating biased ASCII bytes so the
		// literal table exceeds zstd's Huffman threshold) and both decoded
		// canaries straddle streaming decode window edges without appearing
		// verbatim in the raw compressed bytes.
		rng := rand.New(rand.NewPCG(1642, 9))
		const alphabet = "________AAAAAAAAAAAAAAAABBBBBBBBCCCCCCCCDDDDDDDDEEEEEEEE0123456789NOPQRSTUVWYZZ"
		framePayload := make([]byte, 2*windowBytes+64)
		for i := range framePayload {
			if i%256 < 16 {
				framePayload[i] = alphabet[rng.IntN(len(alphabet))]
			} else {
				framePayload[i] = 'a' + byte(i%4)
			}
		}
		// Give the encoder diverse skewed literals (around 16 KiB) while
		// keeping the rest highly compressible so decoding is fast.
		for i := 0; i < 16<<10; i += 2 {
			framePayload[i] = alphabet[rng.IntN(len(alphabet))]
		}
		copy(framePayload[windowBytes-5:], cpartCanary1)
		copy(framePayload[windowBytes+scanChunkBytes-5:], cpartCanary2)
		userFrame := writeTestCpart(t, filepath.Join(colPath, "0001.cpart"), framePayload)
		if bytes.Contains(userFrame, cpartCanary1) || bytes.Contains(userFrame, cpartCanary2) {
			t.Fatal("compressed zstd frame unexpectedly contains plaintext cpart canary bytes")
		}

		scan := scanStorageRoots(t, dir, false, [][]byte{rawCanary1, rawCanary2, oneByte, cpartCanary1, cpartCanary2})
		if len(scan.hitFiles(rootWAL)) != 1 {
			t.Fatalf("expected 1 WAL boundary hit, got %v", scan.hitFiles(rootWAL))
		}
		for _, idx := range []int{0, 1, 2} {
			if _, ok := scan.markersByRoot[rootWAL][idx]; !ok {
				t.Fatalf("expected WAL marker index %d hit in %s (got %v)", idx, rootWAL, scan.markersByRoot[rootWAL])
			}
		}
		if len(scan.hitFiles(rootColumnar)) != 1 {
			t.Fatalf("expected 1 .cpart zstd boundary hit, got %v", scan.hitFiles(rootColumnar))
		}
		for _, idx := range []int{3, 4} {
			if _, ok := scan.markersByRoot[rootColumnar][idx]; !ok {
				t.Fatalf("expected decoded .cpart boundary marker index %d hit in %s (got %v)", idx, rootColumnar, scan.markersByRoot[rootColumnar])
			}
		}
	})

	t.Run("cpart_corrupt_fails_closed", func(t *testing.T) {
		marker := []byte("CORRUPT_CPART_CANARY_0123456789")
		payload := append(bytes.Repeat([]byte("corrupt-guard-"), 128), marker...)
		makeDir := func(t *testing.T) (dir, file string) {
			t.Helper()
			dir = t.TempDir()
			colPath := filepath.Join(dir, shardsDir, "global", "columnar")
			if err := os.MkdirAll(colPath, 0o700); err != nil {
				t.Fatal(err)
			}
			file = filepath.Join(colPath, "0001.cpart")
			writeTestCpart(t, file, payload)
			return dir, file
		}

		// 1. Valid baseline succeeds and finds marker.
		baseDir, _ := makeDir(t)
		res, err := scanStorageRootsErr(baseDir, false, [][]byte{marker}, ".cpart")
		if err != nil {
			t.Fatalf("valid .cpart scan returned error: %v", err)
		}
		if res.foundMarkerCount(rootColumnar) != 1 {
			t.Fatalf("valid .cpart scan found %d markers, want 1", res.foundMarkerCount(rootColumnar))
		}

		// 2. Truncated .cpart fails closed.
		truncDir, truncFile := makeDir(t)
		raw, err := os.ReadFile(truncFile)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(truncFile, raw[:len(raw)-16], 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := scanStorageRootsErr(truncDir, false, [][]byte{marker}, ".cpart"); err == nil {
			t.Fatal("truncated .cpart succeeded with allowVanished=false, want error")
		}

		// 3. Bit-flipped frame byte fails CRC check.
		flipDir, flipFile := makeDir(t)
		f, err := os.Open(flipFile)
		if err != nil {
			t.Fatal(err)
		}
		fi, err := f.Stat()
		if err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		refs, err := readCpartChunks(f, fi.Size(), flipFile)
		_ = f.Close()
		if err != nil {
			t.Fatal(err)
		}
		userRef := refs[3]
		data, err := os.ReadFile(flipFile)
		if err != nil {
			t.Fatal(err)
		}
		flipOff := int(userRef.off) + int(userRef.size-4)/2
		data[flipOff] ^= 0x01
		if err := os.WriteFile(flipFile, data, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := scanStorageRootsErr(flipDir, false, [][]byte{marker}, ".cpart"); err == nil {
			t.Fatal("bit-flipped .cpart frame succeeded with allowVanished=false, want CRC error")
		}

		// 4. Corrupted zstd frame header with recomputed chunk CRC fails zstd header/decode check.
		hdrCorrupt := slices.Clone(data)
		frameStart := int(userRef.off)
		frameEnd := int(userRef.off) + int(userRef.size-4)
		hdrCorrupt[frameStart] ^= 0xff
		crc := crc32.Checksum(hdrCorrupt[frameStart:frameEnd], cpartCRCTable)
		binary.LittleEndian.PutUint32(hdrCorrupt[frameEnd:frameEnd+4], crc)
		if err := os.WriteFile(flipFile, hdrCorrupt, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := scanStorageRootsErr(flipDir, false, [][]byte{marker}, ".cpart"); err == nil {
			t.Fatal("corrupt zstd frame header with recomputed CRC succeeded with allowVanished=false, want decode error")
		}

		// 5. Truncated zstd frame inside a valid chunk+directory+footer fails zstd decode check.
		badFrame := data[frameStart : frameEnd-4]
		shortPath := filepath.Join(flipDir, shardsDir, "global", "columnar", "0001.cpart")
		writeBadChunkCpart := func(path string, frame []byte, declaredRaw uint32) {
			t.Helper()
			hdr := slices.Clone(data[:int(refs[0].off)])
			var out bytes.Buffer
			out.Write(hdr)
			var newRefs [4]cpartChunkRef
			for i := range 4 {
				off := uint64(out.Len())
				if i < 3 {
					chunk := data[int(refs[i].off):int(refs[i].off+uint64(refs[i].size))]
					out.Write(chunk)
					newRefs[i] = cpartChunkRef{off: off, size: refs[i].size, raw: refs[i].raw}
				} else {
					out.Write(frame)
					out.Write(binary.LittleEndian.AppendUint32(nil, crc32.Checksum(frame, cpartCRCTable)))
					newRefs[i] = cpartChunkRef{off: off, size: uint32(len(frame) + 4), raw: declaredRaw}
				}
			}
			dirOff := uint64(out.Len())
			var d bytes.Buffer
			d.Write(binary.LittleEndian.AppendUint32(nil, 1))
			d.Write(binary.LittleEndian.AppendUint32(nil, 1))
			d.Write(binary.LittleEndian.AppendUint16(nil, 1))
			d.WriteByte('t')
			d.Write(binary.LittleEndian.AppendUint32(nil, 0))
			d.Write(binary.LittleEndian.AppendUint32(nil, 1))
			d.Write(binary.LittleEndian.AppendUint64(nil, 1))
			d.Write(binary.LittleEndian.AppendUint64(nil, 1))
			for _, nr := range newRefs {
				d.Write(binary.LittleEndian.AppendUint64(nil, nr.off))
				d.Write(binary.LittleEndian.AppendUint32(nil, nr.size))
				d.Write(binary.LittleEndian.AppendUint32(nil, nr.raw))
			}
			d.Write([]byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0})
			d.Write(binary.LittleEndian.AppendUint32(nil, crc32.Checksum(d.Bytes(), cpartCRCTable)))
			dirLen := uint64(d.Len())
			out.Write(d.Bytes())
			var ftr bytes.Buffer
			ftr.Write(binary.LittleEndian.AppendUint64(nil, dirOff))
			ftr.Write(binary.LittleEndian.AppendUint64(nil, dirLen))
			ftr.Write(binary.LittleEndian.AppendUint32(nil, 1))
			ftr.Write(cpartMagic[:])
			ftr.Write(binary.LittleEndian.AppendUint32(nil, crc32.Checksum(ftr.Bytes(), cpartCRCTable)))
			out.Write(ftr.Bytes())
			if err := os.WriteFile(path, out.Bytes(), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		writeBadChunkCpart(shortPath, badFrame, userRef.raw)
		if _, err := scanStorageRootsErr(flipDir, false, [][]byte{marker}, ".cpart"); err == nil {
			t.Fatal("truncated zstd frame inside valid .cpart chunk succeeded with allowVanished=false, want decode error")
		}

		// 6. Valid zstd frame whose decoded length differs from directory raw fails size check.
		writeBadChunkCpart(shortPath, data[frameStart:frameEnd], userRef.raw+1)
		if _, err := scanStorageRootsErr(flipDir, false, [][]byte{marker}, ".cpart"); err == nil {
			t.Fatal("mismatched .cpart raw byte count succeeded with allowVanished=false, want size error")
		}
	})

	t.Run("kv_rewrite_keeps_shadowed_item", func(t *testing.T) {
		dir := t.TempDir()
		rnd := rand.New(rand.NewPCG(1642, 4))
		one := startScaleServer(t, dir, true, scaleCapNone{})
		one.cl.execDDL(t,
			sqlStep("CREATE TABLE items (id INT64, body STRING, PRIMARY KEY (id))"),
			sqlStep("CREATE TABLE kv_pad (id INT64, body STRING, PRIMARY KEY (id))"),
		)
		// Keep total items (~9.6 KiB, > small checkpoint amount 4 KiB) far
		// below small BaseSize (48 KiB) so neither push-down nor base-level
		// compaction drops shadowed rows ahead of the 168h old-version rewrite.
		const guardBatches = 6
		const guardRowsPerBatch = 8
		var oldBodies []string
		for b := range guardBatches {
			var initSteps []*osmiav1.SqlStep
			for i := range guardRowsPerBatch {
				id := int64Value(int64(b*guardRowsPerBatch + i))
				body := randomLetters(rnd, dropBodyBytes)
				oldBodies = append(oldBodies, body)
				initSteps = append(initSteps, sqlStep("INSERT INTO items (id, body) VALUES ($p1, $p2)", id, stringValue(body)))
			}
			one.cl.batch(t, initSteps...)
		}
		one.stopped(t)
		oldTargets := toByteSlices(oldBodies[:4])

		// Reopen with zero in-flight data flushes so settleKVBaseLevel drains
		// global's L0 cleanly to 0 before two's single-batch updates.
		oneB := startScaleServer(t, dir, true, scaleCapNone{})
		settleKVBaseLevel(t, oneB)
		oneB.stopped(t)

		two := startScaleServer(t, dir, true, scaleCapNone{})
		var mutSteps []*osmiav1.SqlStep
		var wantM, wantC []uint64
		for i := range 4 {
			mutSteps = append(mutSteps, sqlStep("UPDATE items SET body = $p1 WHERE id = $p2", stringValue(randomLetters(rnd, dropBodyBytes)), int64Value(int64(i))))
			wantM, wantC = append(wantM, 1), append(wantC, 1)
		}
		assertBatchAxes(t, two.cl, "", mutSteps, wantM, wantC)
		two.stopped(t)

		if len(scanStorageRoots(t, dir, false, oldTargets).hitFiles(rootKV)) == 0 {
			t.Fatal("pre-rewrite shadowed canary bytes missing from shards/*/kv/")
		}

		three := startScaleServer(t, dir, true, scaleCapNone{}, defectKVRewriteKeepsShadowedItem)
		before := three.scene(t, sceneKVOldVersionRewritten)
		l0Start := gauge(t, three.s, "osmia_storage_level0_runs")
		three.clk.paceUntil(t, "kv old-version rewrite with defect", 4*time.Hour, three.clk.t0.Add(167*time.Hour), three.clk.t0.Add(167*time.Hour+59*time.Minute), three.clk.t0.Add(168*time.Hour),
			func() bool {
				return three.scene(t, sceneKVOldVersionRewritten) > before &&
					gauge(t, three.s, "osmia_storage_unverified_oldest_age_seconds") < oldVersionUrgentAge.Seconds()
			},
			func() string {
				return fmt.Sprintf("sceneDelta=%v unverifiedAge=%v",
					three.scene(t, sceneKVOldVersionRewritten)-before,
					gauge(t, three.s, "osmia_storage_unverified_oldest_age_seconds"),
				)
			},
		)
		l0End := gauge(t, three.s, "osmia_storage_level0_runs")
		fams := endpointsScrape(t, three.s)
		stepBytes := func(kind string) float64 {
			for _, m := range fams["osmia_storage_step_bytes_total"].GetMetric() {
				if endpointsLabels(m)["kind"] == kind {
					return m.GetCounter().GetValue()
				}
			}
			return 0
		}
		diag := fmt.Sprintf("l0Start=%v l0End=%v flush=%v l0merge=%v pushdown=%v rewrite=%v valrewrite=%v sceneDelta=%v",
			l0Start, l0End,
			stepBytes("flush"), stepBytes("level0_merge"), stepBytes("push_down"), stepBytes("data_file_rewrite"), stepBytes("value_file_rewrite"),
			three.scene(t, sceneKVOldVersionRewritten)-before,
		)
		three.stopped(t)

		scan := scanStorageRoots(t, dir, false, oldTargets)
		if len(scan.hitFiles(rootKV)) == 0 {
			t.Fatalf("with defect %s enabled, expected 5-root scanner to find surviving shadowed bytes in %s (%s)", defectKVRewriteKeepsShadowedItem, rootKV, diag)
		}
	})

	t.Run("stream_keeps_purged_tail", func(t *testing.T) {
		dir := t.TempDir()
		r := startScaleServer(t, dir, true, scaleCapNone{}, defectStreamKeepsPurgedTail)
		rnd := rand.New(rand.NewPCG(1642, 5))
		r.cl.execDDL(t,
			sqlStep(createTKString),
			sqlStep("CREATE STREAM s_def (ws tk_string, body STRING) TENANT KEY (ws)"),
			sqlStep("CREATE STREAM s_ctrl (ws tk_string, body STRING) TENANT KEY (ws)"),
		)
		same := discoverSameShardTenants(t, r, 2)
		g := randomLetters(rnd, streamCanaryBytes)
		k := randomLetters(rnd, streamKeptBytes)
		emitCanarySQL(t, r.cl, same[0], "s_def", g)
		emitCanarySQL(t, r.cl, same[1], "s_def", k)

		c0 := randomLetters(rnd, streamCanaryBytes)
		emitCanarySQL(t, r.cl, same[0], "s_ctrl", c0)
		for range 8 {
			emitCanarySQL(t, r.cl, same[1], "s_ctrl", randomLetters(rnd, 120))
		}
		if r.scene(t, sceneStreamSegmentStarted) < 1 {
			t.Fatal("expected s_ctrl to roll into a second segment")
		}
		r.cl.batchIn(t, same[0],
			sqlStep("TRUNCATE STREAM s_def"),
			sqlStep("TRUNCATE STREAM s_ctrl"),
		)
		if !procrunner.Until(streamErasePatience, func() bool { return r.scene(t, sceneStreamSegmentStamped) >= 2 }) {
			t.Fatalf("timed out waiting for erasure stamps: stamped=%v", r.scene(t, sceneStreamSegmentStamped))
		}
		ctrlBytes := [][]byte{[]byte(c0)}
		r.clk.paceUntil(t, "control non-tail stream erasure < 24h", 4*time.Hour, r.clk.t0.Add(23*time.Hour+50*time.Minute), r.clk.t0.Add(23*time.Hour+59*time.Minute), r.clk.t0.Add(24*time.Hour),
			func() bool {
				return r.scene(t, sceneStreamSegmentErased) >= 1 &&
					len(scanStorageRoots(t, dir, true, ctrlBytes).allHitFiles()) == 0
			},
			func() string {
				return fmt.Sprintf("erased=%v ctrlHits=%v",
					r.scene(t, sceneStreamSegmentErased),
					scanStorageRoots(t, dir, true, ctrlBytes).allHitFiles(),
				)
			},
		)
		r.stopped(t)

		if hits := scanStorageRoots(t, dir, false, ctrlBytes).allHitFiles(); len(hits) > 0 {
			t.Fatalf("control non-tail canary bytes survived erasure in %v", hits)
		}
		tailScan := scanStorageRoots(t, dir, false, [][]byte{[]byte(g)})
		if len(tailScan.hitFiles(rootStreams)) == 0 {
			t.Fatalf("with defect %s enabled, expected 5-root scanner to find surviving purged tail bytes in %s", defectStreamKeepsPurgedTail, rootStreams)
		}
	})
}
