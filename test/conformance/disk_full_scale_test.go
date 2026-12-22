package conformance

import (
	"bytes"
	"encoding/json/v2"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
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
	recordServerConfig(t, configSingleNode)
	p, ask := startAsked(t, []string{"--listen", listenAnyPort, "--data-dir", dir})
	control := func(req string) { ask(req) }
	if smallThresholds {
		control(`{"op":"threshold","on":true}`)
	}
	for _, d := range defects {
		control(`{"op":"defect","name":"` + d + `","on":true}`)
	}
	control(`{"op":"clock","name":"` + faultOSClock + `","set":"` + clockStart + `"}`)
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
		clk: &outboxClock{control: control, ask: ask, t0: clockT0, now: clockT0},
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
	const maxBatches = 16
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
	// allocated initial memtable chunk on ref_kv or global).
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
		sqlStep("CREATE STREAM s_dlq (ws tk_string, body STRING) TENANT KEY (ws) WITH (max_age = '5 seconds')"),
		sqlStep("CREATE CONSUMER c_dlq ON s_dlq"),
		sqlStep("CREATE STREAM s_outbox (ws tk_string, body STRING) TENANT KEY (ws)"),
	)
	const mixedPairs = 24
	same := discoverSameShardTenants(t, s1, 4+2*mixedPairs)
	purgeTenant, truncTenant, keepTenant, dlqTenant := same[0], same[1], same[2], same[3]
	pairTenants := slices.Clone(same[4:])
	slices.Sort(pairTenants)

	var (
		batch1Gone    []string
		batch2Gone    []string
		kvDropTags    []string
		kvTruncTags   []string
		refGoneTags   []string
		colGoneTags   []string
		strmGoneTags  []string
		refKeptTags   []string
		kvKeptTags    []string
		colKeptTags   []string
		strmKeptTags  []string
		outboxTags    []string
		batch1PKs     []string
		batch2PKs     []string
		outboxPending uint64
	)

	newPK := func(prefix string) string {
		return fmt.Sprintf("%s-pk-%s", prefix, randomLetters(rnd, 16))
	}
	newBlob := func(prefix string, size int) (tag, body string) {
		tag = fmt.Sprintf("%s-%s", prefix, randomLetters(rnd, 24))
		return tag, tag + randomLetters(rnd, size-len(tag))
	}

	// 1. SHARED tables in ref_kv/.
	for range 2 {
		pk := newPK("shg")
		tag, body := newBlob("shg", scaleBlobBytes)
		refGoneTags = append(refGoneTags, tag)
		batch1Gone = append(batch1Gone, pk, tag)
		batch1PKs = append(batch1PKs, pk)
		s1.cl.batch(t, sqlStep("INSERT INTO sh_gone (id, body) VALUES ($p1, $p2)", stringValue(pk), stringValue(body)))
		kpk := newPK("shk")
		ktag, kbody := newBlob("shk", scaleInlineBytes)
		refKeptTags = append(refKeptTags, ktag)
		s1.cl.batch(t, sqlStep("INSERT INTO sh_kept (id, body) VALUES ($p1, $p2)", stringValue(kpk), stringValue(kbody)))
	}

	// 2. Interleaved kv_drop + kv_trunc with STRING PKs and >16 KiB .value blobs
	// so both tables share .data files for the coalesced DeleteRange check.
	// Keep wholly-deleted bytes small so mixed kv_tn .value files below carry
	// the bulk of the reclaimable space across restart into s2.
	for range 2 {
		dpk := newPK("kvd")
		dtag, dbody := newBlob("kvd", scaleBlobBytes)
		tpk := newPK("kvt")
		ttag, tbody := newBlob("kvt", scaleBlobBytes)
		kvDropTags = append(kvDropTags, dtag)
		kvTruncTags = append(kvTruncTags, ttag)
		batch1Gone = append(batch1Gone, dpk, dtag)
		batch2Gone = append(batch2Gone, tpk, ttag)
		batch1PKs = append(batch1PKs, dpk)
		batch2PKs = append(batch2PKs, tpk)
		s1.cl.batch(t,
			sqlStep("INSERT INTO kv_drop (id, body) VALUES ($p1, $p2)", stringValue(dpk), stringValue(dbody)),
			sqlStep("INSERT INTO kv_trunc (id, body) VALUES ($p1, $p2)", stringValue(tpk), stringValue(tbody)),
		)
	}
	for range 4 {
		kpk := newPK("kvk")
		ktag, kbody := newBlob("kvk", scaleInlineBytes)
		kvKeptTags = append(kvKeptTags, ktag)
		s1.cl.batch(t, sqlStep("INSERT INTO kv_kept (id, body) VALUES ($p1, $p2)", stringValue(kpk), stringValue(kbody)))
	}
	// Mixed tenant KV .value files: pair each purged tenant's 1 MiB blob
	// (> release large_value_threshold 16 KiB) with a kept tenant's 320 B
	// blob (> small large_value_threshold 256 B) using sorted tenant IDs on
	// the SAME shard so both flush into the same 64 KiB .value file and stay
	// pinned across restart until the 12h-20h rewrite, keeping ~24 MiB of
	// reclaimable space pinned above any W_KV variation across restart.
	const mixedPurgeBytes = 1 << 20
	mixedPurgeTenants := make([]string, 0, mixedPairs)
	var mixedPurgeTags, mixedKeepTags []string
	for i := range mixedPairs {
		ktn := pairTenants[2*i]
		ptn := pairTenants[2*i+1]
		mixedPurgeTenants = append(mixedPurgeTenants, ptn)
		kpk := newPK("kvtk")
		ktag, kbody := newBlob("kvtk", 320)
		kvKeptTags = append(kvKeptTags, ktag)
		mixedKeepTags = append(mixedKeepTags, ktag)
		ppk := newPK("kvp")
		ptag, pbody := newBlob("kvp", mixedPurgeBytes)
		batch2Gone = append(batch2Gone, ppk, ptag)
		batch2PKs = append(batch2PKs, ppk)
		mixedPurgeTags = append(mixedPurgeTags, ptag)
		// Generate both payloads before sending so ktn and ptn arrive
		// back-to-back and share the same 64 KiB .value file.
		s1.cl.batchIn(t, ktn, sqlStep("INSERT INTO kv_tn (id, body) VALUES ($p1, $p2)", stringValue(kpk), stringValue(kbody)))
		s1.cl.batchIn(t, ptn, sqlStep("INSERT INTO kv_tn (id, body) VALUES ($p1, $p2)", stringValue(ppk), stringValue(pbody)))
	}
	// Also put one purged row for purgeTenant (which shares the shard with
	// keepTenant in col_t and s_purge).
	{
		ppk := newPK("kvps")
		ptag, pbody := newBlob("kvps", scaleBlobBytes)
		batch2Gone = append(batch2Gone, ppk, ptag)
		batch2PKs = append(batch2PKs, ppk)
		s1.cl.batchIn(t, purgeTenant, sqlStep("INSERT INTO kv_tn (id, body) VALUES ($p1, $p2)", stringValue(ppk), stringValue(pbody)))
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
	cpSteps, cpPKs, cpTags := colBatch("col_t", "colp", 40)
	ckSteps, _, ckTags := colBatch("col_t", "colk", 40)
	s1.cl.batchIn(t, purgeTenant, cpSteps...)
	s1.cl.batchIn(t, keepTenant, ckSteps...)
	colGoneTags = append(colGoneTags, cpTags...)
	colKeptTags = append(colKeptTags, ckTags...)
	batch2Gone = append(batch2Gone, cpPKs...)
	batch2Gone = append(batch2Gone, cpTags...)
	batch2PKs = append(batch2PKs, cpPKs...)
	parts := awaitPartsClocked(t, s1.s, s1.clk.control, 0)

	ctSteps, ctPKs, ctTags := colBatch("col_trunc", "coltr", colSealSmallRows+8)
	s1.cl.batchIn(t, truncTenant, ctSteps...)
	colGoneTags = append(colGoneTags, ctTags...)
	batch2Gone = append(batch2Gone, ctPKs...)
	batch2Gone = append(batch2Gone, ctTags...)
	batch2PKs = append(batch2PKs, ctPKs...)
	parts = awaitPartsClocked(t, s1.s, s1.clk.control, parts)

	cdSteps, cdPKs, cdTags := colBatch("col_drop", "coldr", colSealSmallRows+8)
	s1.cl.batch(t, cdSteps...)
	colGoneTags = append(colGoneTags, cdTags...)
	batch1Gone = append(batch1Gone, cdPKs...)
	batch1Gone = append(batch1Gone, cdTags...)
	batch1PKs = append(batch1PKs, cdPKs...)
	awaitPartsClocked(t, s1.s, s1.clk.control, parts)

	// 5. Multi-tenant Streams / Queues / DLQ with >= 80% kept-tenant events in
	// both sealed and tail .seg files (6/7 = 85.7% kept per segment).
	emitMixedSealedAndTail := func(target, goneTenant string, goneDest *[]string) {
		sealedBefore := s1.scene(t, sceneStreamSegmentStarted)
		sg, sb := newBlob("stms", 200)
		strmGoneTags = append(strmGoneTags, sg)
		*goneDest = append(*goneDest, sg)
		emitCanarySQL(t, s1.cl, goneTenant, target, sb)
		for range streamKeptCount {
			kt, kb := newBlob("stmk", 180)
			strmKeptTags = append(strmKeptTags, kt)
			emitCanarySQL(t, s1.cl, keepTenant, target, kb)
		}
		if s1.scene(t, sceneStreamSegmentStarted) <= sealedBefore {
			t.Fatalf("expected %s sealed segment to roll (%s stayed %v)", target, sceneStreamSegmentStarted, sealedBefore)
		}
		tg, tb := newBlob("stmt", 200)
		strmGoneTags = append(strmGoneTags, tg)
		*goneDest = append(*goneDest, tg)
		emitCanarySQL(t, s1.cl, goneTenant, target, tb)
		for range streamKeptCount {
			kt, kb := newBlob("stmk", 32)
			strmKeptTags = append(strmKeptTags, kt)
			emitCanarySQL(t, s1.cl, keepTenant, target, kb)
		}
	}
	emitMixedSealedAndTail("s_purge", purgeTenant, &batch2Gone)
	emitMixedSealedAndTail("s_trunc", truncTenant, &batch2Gone)
	emitMixedSealedAndTail("q_trunc", truncTenant, &batch2Gone)

	sdTag, sdBody := newBlob("sdrop", 250)
	qdTag, qdBody := newBlob("qdrop", 250)
	strmGoneTags = append(strmGoneTags, sdTag, qdTag)
	batch1Gone = append(batch1Gone, sdTag, qdTag)
	emitCanarySQL(t, s1.cl, "", "s_drop", sdBody)
	emitCanarySQL(t, s1.cl, "", "q_drop", qdBody)
	skTag, skBody := newBlob("skeep", 32)
	strmKeptTags = append(strmKeptTags, skTag)
	emitCanarySQL(t, s1.cl, "", "s_keep", skBody)

	dlqTag, dlqBody := newBlob("sdlq", 250)
	strmGoneTags = append(strmGoneTags, dlqTag)
	batch1Gone = append(batch1Gone, dlqTag)
	emitCanarySQL(t, s1.cl, dlqTenant, "s_dlq", dlqBody)
	cs := s1.cl.consume(t, "c_dlq")
	cs.credit(t, 1)
	dlqMsg := cs.next(t)
	s1.cl.settleOK(t, termAction(dlqMsg.GetReceipt(), "bad"))
	s1.clk.step(6 * time.Second)
	emitCanarySQL(t, s1.cl, dlqTenant, "s_dlq", randomLetters(rnd, streamKeptBytes))
	if !procrunner.Until(streamErasePatience, func() bool { return s1.scene(t, sceneStreamMaxAgeExpired) >= 1 }) {
		t.Fatalf("timed out waiting for max_age expiry on s_dlq")
	}

	// Positive pre-delete scan across all four persistent storage roots and
	// wal/. Because small_checkpoint_amount is 4 KiB, retry emitting a fresh
	// s_drop canary if an async checkpoint rotated wal/ ahead of the scan.
	allPreMarkers := slices.Concat(refGoneTags, kvDropTags, kvTruncTags, outboxTags, colGoneTags, strmGoneTags)
	for _, root := range []storageRoot{rootRefKV, rootKV, rootStreams, rootColumnar} {
		preScan := scanStorageRoots(t, dir, true, toByteSlices(allPreMarkers))
		if len(preScan.hitFiles(root)) == 0 {
			t.Fatalf("pre-delete streaming scan found zero canary hits in root %s (files=%d bytes=%d)",
				root, preScan.totalFiles, preScan.totalBytes)
		}
	}
	walSeen := false
	for range 5 {
		walTag, walBody := newBlob("sdwal", 64)
		strmGoneTags = append(strmGoneTags, walTag)
		batch1Gone = append(batch1Gone, walTag)
		emitCanarySQL(t, s1.cl, "", "s_drop", walBody)
		if len(scanStorageRoots(t, dir, true, [][]byte{[]byte(walTag)}, ".wal").hitFiles(rootWAL)) > 0 {
			walSeen = true
			break
		}
	}
	if !walSeen {
		t.Fatal("pre-delete streaming scan found zero canary hits in root wal")
	}
	// Each KV table is its own group for .value files, so kv_drop and kv_trunc
	// share .data files (not .value files). Confirm a shared .data file before
	// deletion so batch 2's TRUNCATE overlaps batch 1's DROP range deletion.
	dropScan := scanStorageRoots(t, dir, true, toByteSlices(kvDropTags))
	truncScan := scanStorageRoots(t, dir, true, toByteSlices(kvTruncTags))
	sharedData := false
	dropKV := dropScan.hitFiles(rootKV)
	truncKV := truncScan.hitFiles(rootKV)
	for _, p := range dropKV {
		if slices.Contains(truncKV, p) && strings.HasSuffix(p, ".data") {
			sharedData = true
			break
		}
	}
	if !sharedData {
		dropPKScan := scanStorageRoots(t, dir, true, toByteSlices(batch1PKs), ".data")
		truncPKScan := scanStorageRoots(t, dir, true, toByteSlices(batch2PKs), ".data")
		dropData := dropPKScan.hitFiles(rootKV)
		truncData := truncPKScan.hitFiles(rootKV)
		for _, p := range dropData {
			if slices.Contains(truncData, p) {
				sharedData = true
				break
			}
		}
		if !sharedData {
			t.Fatalf("expected kv_drop and kv_trunc to share at least one .data file before deletion (dropData=%v truncData=%v)", dropData, truncData)
		}
	}
	// Confirm mixed purged/kept .value files exist so bulk purged bytes stay
	// pinned on disk across restart until the 12h-20h rewrite.
	mixPurgeFiles := scanStorageRoots(t, dir, true, toByteSlices(mixedPurgeTags), ".value").hitFiles(rootKV)
	mixKeepFiles := scanStorageRoots(t, dir, true, toByteSlices(mixedKeepTags), ".value").hitFiles(rootKV)
	sharedMixValues := 0
	for _, p := range mixPurgeFiles {
		if slices.Contains(mixKeepFiles, p) {
			sharedMixValues++
		}
	}
	if sharedMixValues < mixedPairs/2 {
		t.Fatalf("expected >= %d shared mixed kv_tn .value files before deletion, got %d (purge=%d keep=%d)",
			mixedPairs/2, sharedMixValues, len(mixPurgeFiles), len(mixKeepFiles))
	}
	preScan := scanStorageRoots(t, dir, true, toByteSlices(slices.Concat(allPreMarkers, strmGoneTags[len(strmGoneTags)-1:])))
	t.Logf("pre-delete 5-root scan ok: files=%d bytes=%d sharedMixValues=%d wal=%d ref_kv=%d kv=%d streams=%d columnar=%d",
		preScan.totalFiles, preScan.totalBytes, sharedMixValues,
		preScan.foundMarkerCount(rootWAL),
		preScan.foundMarkerCount(rootRefKV),
		preScan.foundMarkerCount(rootKV),
		preScan.foundMarkerCount(rootStreams),
		preScan.foundMarkerCount(rootColumnar),
	)

	// Wait for pending merges to settle so W_KV (StepBytesMax) is stable across
	// s1 -> s2, then engage SpaceFS cap mode below disk_write_stop_bytes and
	// verify client refusal.
	procrunner.Until(5*time.Second, func() bool {
		return gauge(t, s1.s, "osmia_storage_merge_pending_bytes") == 0 && gauge(t, s1.s, "osmia_storage_level0_runs") < 2
	})
	_, usedBefore := s1.setSpaceCap(t, scaleProbeCapBytes, false)
	stopBytes := uint64(gauge(t, s1.s, "osmia_disk_write_stop_bytes"))
	if stopBytes == 0 {
		t.Fatal("osmia_disk_write_stop_bytes = 0 on durable server")
	}
	const capDeficit = uint64(14 << 20)
	if stopBytes <= capDeficit {
		t.Fatalf("stopBytes %d <= capDeficit %d", stopBytes, capDeficit)
	}
	capBytes := usedBefore + stopBytes - capDeficit
	s1.setSpaceCap(t, capBytes, true)
	t.Logf("s1 cap engaged: usedBefore=%d stopBefore=%d capBytes=%d", usedBefore, stopBytes, capBytes)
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
	if !procrunner.Until(streamErasePatience, func() bool { return s1.scene(t, sceneStreamSegmentStamped) >= 1 }) {
		t.Fatalf("timed out waiting for s_dlq erasure stamp after DROP CONSUMER")
	}

	// Advance 5h (< RewriteStartAge) so coalesced DeleteRange on files shared
	// with batch 1 must keep tDel1's original uptime deadline.
	for range 5 {
		s1.clk.step(time.Hour)
		procrunner.WaitWallClockAdvance(t, scaleWaitInterval)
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
	if !procrunner.Until(streamErasePatience, func() bool { return s1.scene(t, sceneStreamSegmentStamped) >= 4 }) {
		t.Fatalf("timed out waiting for all mixed stream erasure stamps: stamped=%v", s1.scene(t, sceneStreamSegmentStamped))
	}
	s1Uptime := s1.clk.offset()
	t.Logf("s1 pre-stop: free=%v stop=%v l0=%v extraSlices=%v",
		gauge(t, s1.s, "osmia_disk_free_bytes"),
		gauge(t, s1.s, "osmia_disk_write_stop_bytes"),
		gauge(t, s1.s, "osmia_storage_level0_runs"),
		gauge(t, s1.s, "osmia_storage_extra_slices"),
	)
	s1.stopped(t)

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

	// 1. WAL clears within < 1h of t_del2 with zero client writes.
	allGone := slices.Concat(batch1Gone, batch2Gone)
	allGoneBytes := toByteSlices(allGone)
	batch1Bytes := toByteSlices(batch1Gone)
	walDeadline := s2.clk.t0.Add(time.Hour)
	s2.clk.paceUntil(t, "wal/ erasure < 1h", 5*time.Minute, s2.clk.t0.Add(55*time.Minute), walDeadline.Add(-time.Second), walDeadline,
		func() bool {
			scan := scanStorageRoots(t, dir, true, allGoneBytes, ".wal")
			return len(scan.allHitFiles()) == 0
		},
		func() string {
			scan := scanStorageRoots(t, dir, true, allGoneBytes, ".wal")
			return fmt.Sprintf("walHits=%v", scan.hitFiles(rootWAL))
		},
	)

	// 2. Batch 1 (including kv_drop sharing .value files with kv_trunc) clears
	// strictly before t_del1 + 24h (only 19h after t_del2), confirming coalesced
	// DeleteRange preserved the original 24h deletion uptime.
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

	// 3. Remaining deleted canaries & STRING PKs clear across all 5 roots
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
		{root: rootStreams, tags: strmKeptTags},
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
	if len(scanStorageRoots(t, dir, false, toByteSlices(inlineNew), ".data").hitFiles(rootKV)) == 0 {
		t.Fatal("current inline values missing from shards/*/kv/*.data after rewrite")
	}
	if len(scanStorageRoots(t, dir, false, toByteSlices(blobNew), ".value").hitFiles(rootKV)) == 0 {
		t.Fatal("current large values missing from shards/*/kv/*.value after rewrite")
	}
	if len(scanStorageRoots(t, dir, false, toByteSlices(slices.Concat(colNew, colOld[updRows+2:])), ".cpart").hitFiles(rootColumnar)) == 0 {
		t.Fatal("current/kept columnar values missing from shards/*/columnar/*.cpart after rewrite")
	}
	t.Logf("old-version 5-root scan ok: files=%d bytes=%d offset=%s", postGone.totalFiles, postGone.totalBytes, three.clk.offset())
}

func TestDiskFullScaleOutboxPartialHourAndRetiredDedup24h(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	s := startScaleServer(t, dir, false, scaleCapNone{})

	s.cl.execDDL(t,
		sqlStep(createTKString),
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
	controlled(t, s.cl, "PAUSE OUTBOX", true)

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
		res := s.cl.emitIn(t, "snd", steps...)
		for _, step := range res {
			retiredMarkers = append(retiredMarkers, parseReturnedUUIDBytes(t, step))
		}
	}

	// Confirm positive pre-checkpoint presence in wal/ before the 30m
	// checkpoint flushes hour-0 dead events into .data and .value files.
	if hits := scanStorageRoots(t, dir, true, slices.Concat(dataMarkers, valueMarkers), ".wal").hitFiles(rootWAL); len(hits) == 0 {
		t.Fatal("pre-delete outbox canaries missing from wal/")
	}

	// Flush hour-0 dead events to KV .data and .value files.
	s.clk.step(31 * time.Minute)
	if !procrunner.Until(processLimit, func() bool {
		dataHits := scanStorageRoots(t, dir, true, dataMarkers, ".data").hitFiles(rootKV)
		valHits := scanStorageRoots(t, dir, true, valueMarkers, ".value").hitFiles(rootKV)
		if len(dataHits) > 0 && len(valHits) > 0 {
			return true
		}
		s.clk.step(time.Second)
		procrunner.WaitWallClockAdvance(t, scaleWaitInterval)
		return false
	}) {
		t.Fatal("dead outbox_payload canaries were not flushed to both .data and .value files")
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

	// Verify retired_dedup canaries hit .data and dead canaries clear wal/ < 1h from deletion.
	walDeadline := deletedAt.Add(time.Hour)
	allDead := slices.Concat(dataMarkers, valueMarkers, retiredMarkers)
	s.clk.step(31 * time.Minute)
	s.clk.paceUntil(t, "retired_dedup in .data and wal/ clear < 1h", time.Second, walDeadline.Add(-time.Second), walDeadline.Add(-time.Second), walDeadline,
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

	preCapScan := scanStorageRoots(t, dir, true, allDead)
	_, usedBefore := s.setSpaceCap(t, scaleProbeCapBytes, false)
	stopBytes := uint64(gauge(t, s.s, "osmia_disk_write_stop_bytes"))
	if stopBytes == 0 {
		t.Fatal("osmia_disk_write_stop_bytes = 0 on durable server")
	}
	const capDeficit = uint64(32 << 10)
	capBytes := usedBefore + stopBytes - capDeficit
	availEngaged, usedEngaged := s.setSpaceCap(t, capBytes, true)
	t.Logf("outbox cap engaged: realBytes=%d deadFiles=%d usedBefore=%d usedEngaged=%d availEngaged=%d stopBytes=%d capBytes=%d", preCapScan.totalBytes, len(preCapScan.allHitFiles()), usedBefore, usedEngaged, availEngaged, stopBytes, capBytes)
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
		rawCanary := []byte("BOUNDARY_RAW_CANARY_0123456789")
		oneByte := []byte{0xfd}
		rawData := bytes.Repeat([]byte{'a'}, scanChunkBytes+64)
		copy(rawData[scanChunkBytes-5:], rawCanary)
		rawData[len(rawData)-1] = oneByte[0]
		if err := os.WriteFile(filepath.Join(walPath, "0001.wal"), rawData, 0o600); err != nil {
			t.Fatal(err)
		}

		enc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithEncoderCRC(false))
		if err != nil {
			t.Fatal(err)
		}
		cpartCanary := []byte("BOUNDARY_ZSTD_CPART_CANARY_9876543210")
		framePayload := append(bytes.Repeat([]byte("compressible-"), 128), cpartCanary...)
		frame := enc.EncodeAll(framePayload, nil)
		if err := enc.Close(); err != nil {
			t.Fatal(err)
		}
		cpartData := make([]byte, scanChunkBytes-2)
		cpartData = append(cpartData, frame...)
		// Trailing 4-byte checksum matching .cpart chunk framing.
		cpartData = append(cpartData, 0xde, 0xad, 0xbe, 0xef)
		if err := os.WriteFile(filepath.Join(colPath, "0001.cpart"), cpartData, 0o600); err != nil {
			t.Fatal(err)
		}

		scan := scanStorageRoots(t, dir, false, [][]byte{rawCanary, cpartCanary, oneByte})
		if len(scan.hitFiles(rootWAL)) != 1 {
			t.Fatalf("expected 1 WAL boundary hit, got %v", scan.hitFiles(rootWAL))
		}
		if scan.foundMarkerCount(rootWAL) < 2 {
			t.Fatalf("expected raw boundary canary and 1-byte marker in WAL, found %d", scan.foundMarkerCount(rootWAL))
		}
		if len(scan.hitFiles(rootColumnar)) != 1 {
			t.Fatalf("expected 1 .cpart zstd boundary hit, got %v", scan.hitFiles(rootColumnar))
		}
		if _, ok := scan.markersByRoot[rootColumnar][1]; !ok {
			t.Fatalf("expected compressed .cpart boundary canary hit in %s", rootColumnar)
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
