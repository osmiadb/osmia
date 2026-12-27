package conformance

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"os"
	"strings"
	"testing"
	"time"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

const (
	purgeJobUptimeLimit = 24 * time.Hour
	purgeJobRowPadBytes = 520 << 10
	purgeJobEvBodyBytes = 360 << 10
	// Nine rows of 520 KiB (~4.5 MiB) ensure chunk 1 stops after row 8 on the
	// 4 MiB read cutoff, leaving row 8's PK canary in 0x2b(0x02) when row 9
	// triggers a deterministic failure.
	purgeJobSingleFailRows = 9
	// Seventeen rows of 520 KiB (~8.6 MiB) advance the cross-tenant 0x2b(0x02)
	// cursor across two 4 MiB read chunks before row 17 fails.
	purgeJobCrossAdvRows = 17
	// Twelve rows of 520 KiB (~6.1 MiB) exceed online DDL's 2 MiB read / 4 MiB
	// write target so chunk 1 commits a mid-tenant 0x2b(0x02) PK cursor.
	purgeJobDDLRows = 12
	// Four rows with 360 KiB emitted payloads into a 1 MiB REJECT stream let
	// chunk 1 commit mid-tenant while subsequent rows retry BUFFER_FULL until
	// PAUSE JOB runs.
	purgeJobCrossPauseRows = 4
	purgeJobDoneRows       = 10
	purgeJobSweptRows      = 10
	purgeBucketCount       = 1024
)

func tenantBucket(typeID uint64, id string) uint16 {
	var buf [1024]byte
	binary.BigEndian.PutUint64(buf[:8], typeID)
	n := copy(buf[8:], id)
	sum := sha256.Sum256(buf[:8+n])
	return binary.BigEndian.Uint16(sum[:2]) & (purgeBucketCount - 1)
}

// findTenantTypeID discovers the numeric tenant type ID assigned to probeTenant
// by locating its encoded tenant_fence key [0x1e][8B typeID][2B bucket][id][0x00]
// inside the stopped KV data files, keeping the test black-box.
func findTenantTypeID(t *testing.T, dir, probeTenant string) uint64 {
	t.Helper()
	suffix := append([]byte(probeTenant), 0x00)
	for _, sf := range storageLayerFiles(t, dir, false) {
		if sf.root != rootKV || !strings.HasSuffix(sf.path, ".data") {
			continue
		}
		raw, err := os.ReadFile(sf.path)
		if err != nil {
			t.Fatal(err)
		}
		off := 0
		for {
			idx := bytes.Index(raw[off:], suffix)
			if idx < 0 {
				break
			}
			pos := off + idx
			if pos >= 11 && raw[pos-11] == 0x1e {
				typeID := binary.BigEndian.Uint64(raw[pos-10 : pos-2])
				bucket := binary.BigEndian.Uint16(raw[pos-2 : pos])
				if typeID > 0 && typeID < 0xfffe_0000_0000_0000 && bucket < purgeBucketCount && tenantBucket(typeID, probeTenant) == bucket {
					return typeID
				}
			}
			off = pos + 1
		}
	}
	t.Fatalf("could not locate encoded tenant_fence key for %q in stopped KV files under %s", probeTenant, dir)
	return 0
}

// findSameBucketNeighbor returns a tenant ID strictly greater than baseID that
// maps to the exact same virtual bucket under typeID.
func findSameBucketNeighbor(typeID uint64, baseID string) string {
	want := tenantBucket(typeID, baseID)
	for i := range 200000 {
		cand := fmt.Sprintf("%s_nbr_%06d", baseID, i)
		if cand > baseID && tenantBucket(typeID, cand) == want {
			return cand
		}
	}
	panic(fmt.Sprintf("no same-bucket neighbor found for typeID=%d baseID=%q bucket=%d", typeID, baseID, want))
}

func tenantKeyPrefix(tag byte, typeID uint64, id string, extra ...byte) []byte {
	out := make([]byte, 0, 1+8+2+len(id)+1+len(extra))
	out = append(out, tag)
	out = binary.BigEndian.AppendUint64(out, typeID)
	out = binary.BigEndian.AppendUint16(out, tenantBucket(typeID, id))
	out = append(out, id...)
	out = append(out, 0x00)
	return append(out, extra...)
}

func seedPurgeTableRows(t *testing.T, cl *client, tn, table, pkPrefix string, count int, failAt int, padByte string) []string {
	t.Helper()
	pad := strings.Repeat(padByte, purgeJobRowPadBytes)
	pks := make([]string, 0, count)
	for start := 1; start <= count; start += 4 {
		end := min(start+3, count)
		steps := make([]*osmiav1.SqlStep, 0, end-start+1)
		for i := start; i <= end; i++ {
			pk := fmt.Sprintf("%s-%03d", pkPrefix, i)
			pks = append(pks, pk)
			flag := int64(1)
			if i == failAt {
				flag = 0
			}
			steps = append(steps, sqlStep(
				fmt.Sprintf("INSERT INTO %s (id, flag, note, pad) VALUES ($p1, $p2, 'init', $p3)", table),
				stringValue(pk), int64Value(flag), stringValue(pad),
			))
		}
		cl.batchIn(t, tn, steps...)
	}
	return pks
}

func TestPurgeTenantJobPhysicalErasure24h(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	rnd := rand.New(rand.NewPCG(2313, 1))
	base := clockT0

	const purgedTenant = "pt2313"

	// Phase 1: Create schema and probe tenant type ID so purgedTenant and
	// neighbor share the exact same virtual bucket (neighbor > purgedTenant).
	s0 := startScaleServerAt(t, dir, true, scaleCapNone{}, base)
	s0.cl.execDDL(t,
		sqlStep(createTKString),
		sqlStep("CREATE STREAM pj_tiny_s (tn tk_string, id STRING, body STRING) TENANT KEY (tn) WITH (max_size = '1 MiB', on_full = 'REJECT')"),
		sqlStep("CREATE TABLE pj_probe (tn tk_string, id STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
		sqlStep("CREATE TABLE pj_st_fail (tn tk_string, id STRING, flag INT64, note STRING, pad STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
		sqlStep("CREATE TABLE pj_st_done (tn tk_string, id STRING, flag INT64, note STRING, pad STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
		sqlStep("CREATE TABLE pj_ct_adv (tn tk_string, id STRING, flag INT64, note STRING, pad STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
		sqlStep("CREATE TABLE pj_ct_pause (tn tk_string, id STRING, flag INT64, note STRING, pad STRING, PRIMARY KEY (id), ON DELETE EMIT INTO pj_tiny_s (id, body) VALUES (id, pad)) TENANT KEY (tn)"),
		sqlStep("CREATE TABLE pj_ct_swept (tn tk_string, id STRING, flag INT64, note STRING, pad STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
		sqlStep("CREATE TABLE pj_ddl (tn tk_string, id STRING, flag INT64, note STRING, pad STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
	)
	probeTok := fenceToken("pj-probe")
	if got := s0.cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:     tenantKey(purgedTenant),
		FenceToken: probeTok,
		Steps:      []*osmiav1.SqlStep{sqlStep("FENCE TENANT"), sqlStep("INSERT INTO pj_probe (id) VALUES ('probe-row')")},
	}); got.code != 0 {
		t.Fatalf("probe FENCE + INSERT: %+v", got)
	}
	uptime := s0.clk.offset()
	s0Stop := s0.clk.now
	s0.stopped(t)

	typeID := findTenantTypeID(t, dir, purgedTenant)
	neighbor := findSameBucketNeighbor(typeID, purgedTenant)
	t.Logf("typeID=%d bucket=%d purged=%q neighbor=%q", typeID, tenantBucket(typeID, purgedTenant), purgedTenant, neighbor)

	// Distinct canary markers across every category.
	pkStFail := "PJPKSTF-" + randomLetters(rnd, 12)
	pkStDone := "PJPKSTD-" + randomLetters(rnd, 12)
	pkCtAdv := "PJPKCTA-" + randomLetters(rnd, 12)
	pkCtPause := "PJPKCTP-" + randomLetters(rnd, 12)
	pkCtSwept := "PJPKCTS-" + randomLetters(rnd, 12)
	pkDDL := "PJPKDDL-" + randomLetters(rnd, 12)

	paramStFail := "PJPARAMSTF-" + randomLetters(rnd, 16)
	paramStDone := "PJPARAMSTD-" + randomLetters(rnd, 16)
	nbrSentinel := "PJNBRKEEP-" + randomLetters(rnd, 16)

	// Phase 2: Seed purged tenant and same-bucket neighbor rows, run jobs that
	// write 0x28, 0x2a, 0x2b(0x01/0x02/0x03), historical SST versions, FAILED
	// job state, swept cross-tenant progress, PAUSED cross-tenant mid-tenant
	// cursor, advanced cross-tenant mid-tenant cursor, and online DDL
	// mid-tenant cursor.
	s1 := startScaleServerAt(t, dir, true, scaleCapNone{}, s0Stop)
	if got := s1.cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:     tenantKey(purgedTenant),
		FenceToken: probeTok,
		Steps:      []*osmiav1.SqlStep{sqlStep("UNFENCE TENANT")},
	}); got.code != 0 {
		t.Fatalf("probe UNFENCE: %+v", got)
	}

	stFailPKs := seedPurgeTableRows(t, s1.cl, purgedTenant, "pj_st_fail", pkStFail, purgeJobSingleFailRows, purgeJobSingleFailRows, "f")
	stDonePKs := seedPurgeTableRows(t, s1.cl, purgedTenant, "pj_st_done", pkStDone, purgeJobDoneRows, 0, "d")
	ctAdvPKs := seedPurgeTableRows(t, s1.cl, purgedTenant, "pj_ct_adv", pkCtAdv, purgeJobCrossAdvRows, purgeJobCrossAdvRows, "c")
	ctSweptPKs := seedPurgeTableRows(t, s1.cl, purgedTenant, "pj_ct_swept", pkCtSwept, purgeJobSweptRows, 0, "w")
	ddlPKs := seedPurgeTableRows(t, s1.cl, purgedTenant, "pj_ddl", pkDDL, purgeJobDDLRows, 0, "l")

	// Cross-tenant PAUSED mid-tenant table: 360 KiB emitted payload per row
	// fills the 1 MiB REJECT stream after 2 rows so chunk 2 retries BUFFER_FULL.
	evBody := strings.Repeat("e", purgeJobEvBodyBytes)
	ctPausePKs := make([]string, 0, purgeJobCrossPauseRows)
	for i := 1; i <= purgeJobCrossPauseRows; i++ {
		pk := fmt.Sprintf("%s-%03d", pkCtPause, i)
		ctPausePKs = append(ctPausePKs, pk)
		s1.cl.batchIn(t, purgedTenant, sqlStep(
			"INSERT INTO pj_ct_pause (id, flag, note, pad) VALUES ($p1, 1, 'p', $p2)",
			stringValue(pk), stringValue(evBody),
		))
	}

	// Neighbor tenant rows (same bucket, sorts after purgedTenant). Keep
	// nbrSentinel in the unmutated pad column so the post-purge positive
	// control verifies neighbor data survived intact on disk.
	nbrPKAdv := "PJNBR-ADV-" + randomLetters(rnd, 8)
	nbrPKPause := "PJNBR-PAU-" + randomLetters(rnd, 8)
	nbrPKSwept := "PJNBR-SWP-" + randomLetters(rnd, 8)
	s1.cl.batchIn(t, neighbor,
		sqlStep("INSERT INTO pj_ct_adv (id, flag, note, pad) VALUES ($p1, 1, 'nbr-init', $p2)", stringValue(nbrPKAdv), stringValue("keep-adv-"+nbrSentinel)),
		sqlStep("INSERT INTO pj_ct_pause (id, flag, note, pad) VALUES ($p1, 1, 'nbr-init', 'keep-pause')", stringValue(nbrPKPause)),
		sqlStep("INSERT INTO pj_ct_swept (id, flag, note, pad) VALUES ($p1, 1, 'nbr-init', $p2)", stringValue(nbrPKSwept), stringValue("keep-swept-"+nbrSentinel)),
	)

	// 1. Single-tenant multi-chunk job that reaches SUCCEEDED (writes 0x28 +
	//    0x2b(0x03) and historical 0x2b(0x02) SST versions).
	out, sjDone, _ := startJobWithHeaders(t, s1.cl, &osmiav1.StartJobRequest{
		Tenant: tenantKey(purgedTenant),
		Sql:    "START JOB UPDATE pj_st_done SET note = $sec",
		Params: map[string]*osmiav1.Value{"sec": stringValue(paramStDone)},
	})
	if out.code != 0 {
		t.Fatalf("start pj_st_done: %+v", out)
	}
	if got, _ := waitTenantJobState(t, s1.cl, purgedTenant, "", sjDone.GetJobId(), "SUCCEEDED"); got != purgeJobDoneRows {
		t.Fatalf("pj_st_done processed = %d, want %d", got, purgeJobDoneRows)
	}

	// 2. Single-tenant multi-chunk job that fails on row 9 after committing
	//    chunk 1 (keeps 0x2a FAILED, 0x2b(0x01) params canary, 0x2b(0x02)
	//    mid-table PK canary, and 0x2b(0x03) normalized statement).
	out, sjStFail, _ := startJobWithHeaders(t, s1.cl, &osmiav1.StartJobRequest{
		Tenant: tenantKey(purgedTenant),
		Sql:    "START JOB UPDATE pj_st_fail SET note = $sec, flag = 10 / flag",
		Params: map[string]*osmiav1.Value{"sec": stringValue(paramStFail)},
	})
	if out.code != 0 {
		t.Fatalf("start pj_st_fail: %+v", out)
	}
	stFailID := sjStFail.GetJobId()
	stFailProcessed, _ := waitTenantJobState(t, s1.cl, purgedTenant, "", stFailID, "FAILED")
	if stFailProcessed == 0 || stFailProcessed >= purgeJobSingleFailRows-1 {
		t.Fatalf("pj_st_fail processed = %d, want 1..%d (mid-table after chunk 1)", stFailProcessed, purgeJobSingleFailRows-2)
	}

	// 3. Cross-tenant job that finishes SUCCEEDED across purgedTenant and
	//    neighbor so its 0x27 and 0x2b(0x02) progress is already swept.
	out, sjSwept, _ := startJobWithHeaders(t, s1.cl, &osmiav1.StartJobRequest{
		Sql: "START JOB CROSS TENANT UPDATE pj_ct_swept SET note = 'swept-done'",
	})
	if out.code != 0 {
		t.Fatalf("start pj_ct_swept: %+v", out)
	}
	if got := waitCrossTenantJobState(t, s1.cl, sjSwept.GetJobId(), "SUCCEEDED")["processed_rows"].GetUint64Value(); got != purgeJobSweptRows+1 {
		t.Fatalf("pj_ct_swept processed = %d, want %d", got, purgeJobSweptRows+1)
	}

	// 4. Cross-tenant job that advances across 2 chunks inside purgedTenant
	//    and fails on row 17 (keeps 0x2b(purgedTenant, 0x02) mid-tenant cursor).
	out, sjCtAdv, _ := startJobWithHeaders(t, s1.cl, &osmiav1.StartJobRequest{
		Sql: "START JOB CROSS TENANT UPDATE pj_ct_adv SET note = 'adv-done', flag = 10 / flag",
	})
	if out.code != 0 {
		t.Fatalf("start pj_ct_adv: %+v", out)
	}
	ctAdvID := sjCtAdv.GetJobId()
	ctAdvProcessed := waitCrossTenantJobState(t, s1.cl, ctAdvID, "FAILED")["processed_rows"].GetUint64Value()
	if ctAdvProcessed < 10 || ctAdvProcessed >= purgeJobCrossAdvRows-1 {
		t.Fatalf("pj_ct_adv processed = %d, want 10..%d (advanced across 2+ chunks inside purgedTenant)", ctAdvProcessed, purgeJobCrossAdvRows-2)
	}

	// 5. Cross-tenant DELETE that commits mid-tenant then stalls on
	//    BUFFER_FULL on pj_tiny_s, where PAUSE JOB pauses it deterministically.
	out, sjCtPause, _ := startJobWithHeaders(t, s1.cl, &osmiav1.StartJobRequest{
		Sql: "START JOB CROSS TENANT DELETE FROM pj_ct_pause",
	})
	if out.code != 0 {
		t.Fatalf("start pj_ct_pause: %+v", out)
	}
	ctPauseID := sjCtPause.GetJobId()
	if !procrunner.Until(consumePatience, func() bool {
		return queryCountInt64(t, s1.cl, purgedTenant, "SELECT count(*) FROM pj_ct_pause") < purgeJobCrossPauseRows
	}) {
		t.Fatalf("pj_ct_pause did not commit mid-tenant before BUFFER_FULL")
	}
	if pRes, pErr := s1.cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{
		Sql: fmt.Sprintf("PAUSE JOB '%s'", ctPauseID),
	}); outcomeOf(t, "PAUSE pj_ct_pause", pRes, pErr).code != 0 || pRes.GetState() != "PAUSED" {
		t.Fatalf("PAUSE pj_ct_pause = (%+v, %v)", pRes, pErr)
	}
	pausedAfter := queryCountInt64(t, s1.cl, purgedTenant, "SELECT count(*) FROM pj_ct_pause")
	if pausedAfter == 0 {
		t.Fatalf("pj_ct_pause finished deleting all purgedTenant rows instead of stopping mid-tenant")
	}

	// 6. Online DDL job held mid-tenant at backfill_chunk_hold and PAUSED so
	//    its 0x2b(purgedTenant, 0x02) PK cursor remains persisted.
	s1.clk.control(`{"op":"fault","kind":"disk","name":"backfill_chunk_hold","on":true}`)
	released := false
	releaseHold := func() {
		if !released {
			released = true
			s1.clk.control(`{"op":"fault","kind":"disk","name":"backfill_chunk_hold","on":false}`)
		}
	}
	t.Cleanup(releaseHold)

	out, sjDDL, _ := startJobWithHeaders(t, s1.cl, &osmiav1.StartJobRequest{
		Sql: "START JOB ALTER TABLE pj_ddl ADD INDEX (flag)",
	})
	if out.code != 0 {
		t.Fatalf("start pj_ddl: %+v", out)
	}
	ddlID := sjDDL.GetJobId()
	s1.clk.ask(`{"op":"stalled","kind":"disk","name":"backfill_chunk_hold","count":1}`)
	// Pause background before releasing the hold so chunk 2 cannot start
	// before PAUSE JOB runs (PAUSE JOB waits for the active worker to drain).
	controlled(t, s1.cl, "PAUSE BACKGROUND", true)
	releaseHold()
	if pRes, pErr := s1.cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{
		Sql: fmt.Sprintf("PAUSE JOB '%s'", ddlID),
	}); outcomeOf(t, "PAUSE pj_ddl", pRes, pErr).code != 0 || pRes.GetState() != "PAUSED" {
		t.Fatalf("PAUSE pj_ddl = (%+v, %v)", pRes, pErr)
	}
	controlled(t, s1.cl, "RESUME BACKGROUND", true)

	// Ensure columnar .cpart files materialize and periodic checkpoint flushes
	// memtables and WAL before restart.
	s1.clk.step(30 * time.Minute)
	procrunner.WaitWallClockAdvance(t, scaleWaitInterval)
	uptime += s1.clk.offset()
	s1Stop := s1.clk.now
	s1.stopped(t)

	// Phase 3: Restart and checkpoint so canaries are genuinely persisted on
	// disk across SST / value / WAL / .cpart files before PURGE TENANT.
	s2 := startScaleServerAt(t, dir, true, scaleCapNone{}, s1Stop)
	s2.clk.step(30 * time.Minute)
	procrunner.WaitWallClockAdvance(t, scaleWaitInterval)
	uptime += s2.clk.offset()
	s2Stop := s2.clk.now
	s2.stopped(t)

	// Pre-purge baseline scan: every canary category MUST appear on disk so
	// the post-purge zero check is strictly non-vacuous.
	stFailCursor := stFailPKs[stFailProcessed-1]
	ctAdvCursor := ctAdvPKs[ctAdvProcessed-1]
	allCanaries := []string{
		pkStFail, pkStDone, pkCtAdv, pkCtPause, pkCtSwept, pkDDL,
		stFailCursor, ctAdvCursor,
		paramStFail,
		paramStDone,
	}
	// Include all individual PKs from every table so no residual PK byte survives anywhere.
	for _, list := range [][]string{stFailPKs, stDonePKs, ctAdvPKs, ctPausePKs, ctSweptPKs, ddlPKs} {
		allCanaries = append(allCanaries, list...)
	}

	preScan := scanAllDataDirFiles(t, dir, false, toByteSlices([]string{
		pkStFail, pkStDone, pkCtAdv, pkCtPause, pkCtSwept, pkDDL,
		paramStFail,
		paramStDone,
	}))
	for _, label := range []string{pkStFail, pkStDone, pkCtAdv, pkCtPause, pkCtSwept, pkDDL, paramStFail, paramStDone} {
		if got := scanAllDataDirFiles(t, dir, false, [][]byte{[]byte(label)}).totalBytes; got == 0 {
			t.Fatalf("pre-purge scan read 0 bytes for %s", label)
		}
		if hits := allScannedHitFiles(scanAllDataDirFiles(t, dir, false, [][]byte{[]byte(label)})); len(hits) == 0 {
			t.Fatalf("pre-purge baseline scan did not find canary %q on disk", label)
		}
	}
	// Assert every tenant job key prefix (0x28, 0x2a, 0x2b/0x01, 0x2b/0x02, 0x2b/0x03)
	// and both live and historical param canaries exist in pre-purge KV files.
	for _, pref := range []struct {
		label string
		bytes []byte
	}{
		{"0x28 tenant_job", tenantKeyPrefix(0x28, typeID, purgedTenant)},
		{"0x2a active_dml_job", tenantKeyPrefix(0x2a, typeID, purgedTenant)},
		{"0x2b(0x01) payload", tenantKeyPrefix(0x2b, typeID, purgedTenant, 0x01)},
		{"0x2b(0x02) cursor", tenantKeyPrefix(0x2b, typeID, purgedTenant, 0x02)},
		{"0x2b(0x03) stmt", tenantKeyPrefix(0x2b, typeID, purgedTenant, 0x03)},
	} {
		if got := scanStorageRoots(t, dir, false, [][]byte{pref.bytes}, ".data").foundMarkerCount(rootKV); got != 1 {
			t.Fatalf("pre-purge KV .data scan missing %s key prefix for %q", pref.label, purgedTenant)
		}
	}
	if got := scanStorageRoots(t, dir, false, toByteSlices([]string{paramStFail}), ".data", ".value").foundMarkerCount(rootKV); got != 1 {
		t.Fatalf("pre-purge KV scan missing FAILED job param canary %q", paramStFail)
	}
	if got := scanStorageRoots(t, dir, false, toByteSlices([]string{paramStDone}), ".data", ".value").foundMarkerCount(rootKV); got != 1 {
		t.Fatalf("pre-purge KV scan missing historical completed job param canary %q", paramStDone)
	}
	if got := scanStorageRoots(t, dir, false, toByteSlices([]string{stFailCursor}), ".data", ".value").foundMarkerCount(rootKV); got != 1 {
		t.Fatalf("pre-purge KV scan missing single-tenant 0x2b cursor canary %q", stFailCursor)
	}
	if got := scanStorageRoots(t, dir, false, toByteSlices([]string{ctAdvCursor}), ".data", ".value").foundMarkerCount(rootKV); got != 1 {
		t.Fatalf("pre-purge KV scan missing cross-tenant 0x2b cursor canary %q", ctAdvCursor)
	}
	t.Logf("pre-purge scan ok: files=%d bytes=%d hitFiles=%d", preScan.totalFiles, preScan.totalBytes, len(allScannedHitFiles(preScan)))

	// Phase 4: PURGE TENANT, resume neighbor cross-tenant and DDL jobs, then
	// advance cumulative uptime to 24h after PURGE TENANT.
	s3 := startScaleServerAt(t, dir, true, scaleCapNone{}, s2Stop)
	purgeAt := s3.clk.now
	s3.cl.batchIn(t, purgedTenant, sqlStep("PURGE TENANT"))

	// Resuming the FAILED and PAUSED cross-tenant jobs skips purgedTenant and
	// finishes the same-bucket neighbor cleanly.
	for _, jid := range []string{ctAdvID, ctPauseID, ddlID} {
		if rRes, rErr := s3.cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{
			Sql: fmt.Sprintf("RESUME JOB '%s'", jid),
		}); outcomeOf(t, "RESUME "+jid, rRes, rErr).code != 0 {
			t.Fatalf("RESUME %s after PURGE TENANT = (%+v, %v)", jid, rRes, rErr)
		}
	}
	if got := waitCrossTenantJobState(t, s3.cl, ctAdvID, "SUCCEEDED")["processed_rows"].GetUint64Value(); got != ctAdvProcessed+1 {
		t.Fatalf("ctAdv resumed processed_rows = %d, want %d", got, ctAdvProcessed+1)
	}
	waitCrossTenantJobState(t, s3.cl, ctPauseID, "SUCCEEDED")
	waitJobState(t, s3.cl, ddlID, "SUCCEEDED")

	// Neighbor rows survived intact and were updated/deleted as expected.
	if got := queryRowsMapReqOrFail(t, s3.cl, neighbor, "SELECT note FROM pj_ct_adv WHERE id = '"+nbrPKAdv+"'"); got != "adv-done" {
		t.Fatalf("neighbor pj_ct_adv note = %q, want adv-done", got)
	}
	if got := queryCountInt64(t, s3.cl, neighbor, "SELECT count(*) FROM pj_ct_pause"); got != 0 {
		t.Fatalf("neighbor pj_ct_pause remaining = %d, want 0", got)
	}
	if got := queryRowsMapReqOrFail(t, s3.cl, neighbor, "SELECT note FROM pj_ct_swept WHERE id = '"+nbrPKSwept+"'"); got != "swept-done" {
		t.Fatalf("neighbor pj_ct_swept note = %q, want swept-done", got)
	}
	// Purged tenant's FAILED single-tenant job is gone.
	if _, rows := queryRowsMapReq(t, s3.cl, &osmiav1.QueryRequest{
		Tenant: tenantKey(purgedTenant),
		Sql:    "SELECT id FROM system.jobs WHERE id = '" + stFailID + "'",
	}); len(rows) != 0 {
		t.Fatalf("FAILED single-tenant job survived PURGE TENANT: %+v", rows)
	}

	allCanaryBytes := toByteSlices(allCanaries)
	stepCap := purgeAt.Add(purgeJobUptimeLimit - 5*time.Minute)
	hardCap := purgeAt.Add(purgeJobUptimeLimit - time.Minute)
	deadline := purgeAt.Add(purgeJobUptimeLimit)
	s3.clk.paceUntil(t, "all-file 24h PURGE TENANT physical erasure", 30*time.Minute, stepCap, hardCap, deadline,
		func() bool {
			return len(allScannedHitFiles(scanAllDataDirFiles(t, dir, true, allCanaryBytes))) == 0
		},
		func() string {
			scan := scanAllDataDirFiles(t, dir, true, allCanaryBytes)
			return fmt.Sprintf("sincePurge=%s uptime=%s delFiles=%v delAge=%v hits=%v",
				s3.clk.now.Sub(purgeAt),
				uptime+s3.clk.offset(),
				gauge(t, s3.s, "osmia_storage_deleted_data_files"),
				gauge(t, s3.s, "osmia_storage_deleted_data_oldest_age_seconds"),
				allScannedHitFiles(scan),
			)
		},
	)
	sincePurge := s3.clk.now.Sub(purgeAt)
	s3.stopped(t)

	// Final stopped recursive scan across EVERY regular file in dir.
	postScan := scanAllDataDirFiles(t, dir, false, allCanaryBytes)
	if hits := allScannedHitFiles(postScan); len(hits) > 0 {
		t.Fatalf("PURGE TENANT canary bytes survived after %s since purge in %v", sincePurge, hits)
	}
	// Also assert zero purged tenant job key prefixes (0x28, 0x2a, 0x2b) survive anywhere.
	jobKeyPrefs := [][]byte{
		tenantKeyPrefix(0x28, typeID, purgedTenant),
		tenantKeyPrefix(0x2a, typeID, purgedTenant),
		tenantKeyPrefix(0x2b, typeID, purgedTenant),
	}
	if hits := allScannedHitFiles(scanAllDataDirFiles(t, dir, false, jobKeyPrefs)); len(hits) > 0 {
		t.Fatalf("PURGE TENANT job key prefixes (0x28/0x2a/0x2b) survived after %s since purge in %v", sincePurge, hits)
	}
	// Positive control: neighbor tenant's sentinel bytes survived on disk.
	if got := scanAllDataDirFiles(t, dir, false, [][]byte{[]byte(nbrSentinel)}).foundMarkerCount(rootKV); got != 1 {
		t.Fatalf("neighbor sentinel %q disappeared from KV files after purge erasure", nbrSentinel)
	}
	t.Logf("24h purge erasure scan ok: sincePurge=%s files=%d bytes=%d", sincePurge, postScan.totalFiles, postScan.totalBytes)
}

func queryRowsMapReqOrFail(t *testing.T, cl *client, tn, sql string) string {
	t.Helper()
	_, rows := queryRowsMapReq(t, cl, &osmiav1.QueryRequest{Tenant: tenantKey(tn), Sql: sql})
	if len(rows) != 1 {
		t.Fatalf("query %q tenant=%q returned %d rows, want 1", sql, tn, len(rows))
	}
	return rows[0]["note"].GetStringValue()
}
