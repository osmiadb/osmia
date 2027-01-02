package conformance

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
	dto "github.com/prometheus/client_model/go"
)

const (
	purgeJobUptimeLimit = 24 * time.Hour
	// Keep table padding rows below the 16 KiB external row_cell and KV large
	// value thresholds so they remain inline in table_row (0x01) without
	// creating 0x2c cells for pj_st, pj_ct, or pj_ct_pause.
	purgeJobInlinePadBytes = 12 << 10
	// 360 rows of 12 KiB (~4.2 MiB) ensure chunk 1 stops on the 4 MiB read
	// cutoff, leaving a mid-table PK canary in 0x2b(0x02) when row 360 fails.
	purgeJobSingleFailRows = 360
	// 720 rows of 12 KiB (~8.4 MiB) advance the cross-tenant 0x2b(0x02) cursor
	// across two 4 MiB read chunks before row 720 fails.
	purgeJobCrossAdvRows = 720
	// 1030 rows exceed BackfillMaxRows (1024) regardless of external cell
	// splitting, guaranteeing chunk 1 inside purgedTenant commits a mid-tenant
	// 0x2b(0x02) PK cursor at row 1024.
	purgeJobDDLRows     = 1030
	purgeJobDDLPadBytes = 32
	// 360 rows of 12 KiB (~4.2 MiB) ensure chunk 1 stops on the 4 MiB read
	// cutoff, committing a mid-table PK cursor in 0x2b(0x02) where
	// dml_chunk_hold lets PAUSE JOB pause it deterministically. Keep all rows
	// below 16 KiB so no 0x2c row_cell keys exist.
	purgeJobCrossPauseRows = 360
	purgeJobDoneRows       = 3
	purgeJobSweptRows      = 3
	purgeJobSmallPadBytes  = 256
	// 5,000 rows in pj_pad_nbr (a TENANT KEY table created last, holding the
	// highest table ID) with 3,600-byte primary keys (< KeyMaxBytes = 4096)
	// write ~18.2 MiB into both table_row (0x01) and row_id_map (0x19),
	// exceeding DataFileSizeTarget (16 MiB) in each range. Level 6 splits inside
	// 0x01 (keeping the first .data file with all baseMarkers at <=
	// DataFileSlicesMax) and again inside 0x19 (sorting after earlier tables'
	// 0x02, 0x18, and 0x19 spans), so the trailing .data file starts in
	// pj_pad_nbr's 0x19 values and spans only 0x19..0x2b (<= DataFileSlicesMax
	// = 8), keeping 0x28, 0x2a, and 0x2b on disk until RewriteStartAge (12h).
	// The level 6 .data file that spans from pj_pad_nbr's 0x01 rows into 0x19
	// also holds purged canaries. It exceeds DataFileSlicesMax after purge, so
	// RowFileSlices rewrites it before RewriteStartAge.
	purgeJobSplitPadRows    = 5000
	purgeJobSplitPadPKBytes = 3600
	purgeJobKeepBatchRows   = 24
	purgeJobRewriteStart    = 12 * time.Hour
	purgeJobPreRewriteHold  = 11 * time.Hour
	purgeBucketCount        = 1024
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

func seedPurgeRows(t *testing.T, cl *client, tn, table, kind, pkPrefix string, count int, failAt int, padByte string, padBytes int) []string {
	t.Helper()
	pad := strings.Repeat(padByte, padBytes)
	batchSize := 32
	if padBytes <= 1024 {
		batchSize = 128
	}
	pks := make([]string, 0, count)
	for start := 1; start <= count; start += batchSize {
		end := min(start+batchSize-1, count)
		steps := make([]*osmiav1.SqlStep, 0, end-start+1)
		for i := start; i <= end; i++ {
			pk := fmt.Sprintf("%s-%04d", pkPrefix, i)
			pks = append(pks, pk)
			flag := int64(1)
			if i == failAt {
				flag = 0
			}
			steps = append(steps, sqlStep(
				fmt.Sprintf("INSERT INTO %s (id, kind, flag, note, pad) VALUES ($p1, $p2, $p3, 'init', $p4)", table),
				stringValue(pk), stringValue(kind), int64Value(flag), stringValue(pad),
			))
		}
		cl.batchIn(t, tn, steps...)
	}
	return pks
}

func seedNeighborKeepRows(t *testing.T, cl *client, tn, prefix, sentinel string, start, count int) {
	t.Helper()
	note := "keep-" + sentinel
	pad := sentinel + strings.Repeat("n", purgeJobSmallPadBytes-len(sentinel))
	for i := start; i < start+count; i += 32 {
		end := min(i+32, start+count)
		steps := make([]*osmiav1.SqlStep, 0, end-i)
		for j := i; j < end; j++ {
			steps = append(steps, sqlStep(
				"INSERT INTO pj_st (id, kind, flag, note, pad) VALUES ($p1, 'keep', 1, $p2, $p3)",
				stringValue(fmt.Sprintf("%s-%04d", prefix, j)), stringValue(note), stringValue(pad),
			))
		}
		cl.batchIn(t, tn, steps...)
	}
}

func seedInlineDataSplitRows(t *testing.T, cl *client, tn, sentinel string) {
	t.Helper()
	// Embed sentinel inside the 3,600-byte primary key (< KeyMaxBytes = 4096)
	// so each row writes it inline into both table_row (0x01) keys and
	// row_id_map (0x19) values, keeping neighbor co-location across both splits.
	tailLen := purgeJobSplitPadPKBytes - len(fmt.Sprintf("Z-PAD-%05d-%s-", 0, sentinel))
	if tailLen <= 0 {
		t.Fatalf("sentinel %q leaves no room in %d-byte PK", sentinel, purgeJobSplitPadPKBytes)
	}
	tail := strings.Repeat("k", tailLen)
	for start := 0; start < purgeJobSplitPadRows; start += 64 {
		end := min(start+64, purgeJobSplitPadRows)
		steps := make([]*osmiav1.SqlStep, 0, end-start)
		for i := start; i < end; i++ {
			pk := fmt.Sprintf("Z-PAD-%05d-%s-%s", i, sentinel, tail)
			steps = append(steps, sqlStep(
				"INSERT INTO pj_pad_nbr (id, note, pad) VALUES ($p1, 'pad', 'p')",
				stringValue(pk),
			))
		}
		cl.batchIn(t, tn, steps...)
	}
}

func assertDataFileCoLocation(t *testing.T, dir string, markers []string, sentinel string) {
	t.Helper()
	all := append(slices.Clone(markers), sentinel)
	matcher, err := newByteMatcher(toByteSlices(all))
	if err != nil {
		t.Fatal(err)
	}
	sentinelIdx := len(markers)
	overlap := max(matcher.maxLen-1, 0)
	readBuf := make([]byte, scanChunkBytes+overlap)
	seenMarkers := make([]bool, len(markers))
	for _, sf := range storageLayerFiles(t, dir, false) {
		if sf.root != rootKV || !strings.HasSuffix(sf.path, ".data") {
			continue
		}
		var fileMarkers []int
		hasSentinel := false
		seen := make(map[int]struct{})
		_, _, ok, serr := scanStorageFileErr(sf.path, false, false, overlap, readBuf, nil, nil, nil, matcher, func(idx int) {
			if _, dup := seen[idx]; dup {
				return
			}
			seen[idx] = struct{}{}
			if idx == sentinelIdx {
				hasSentinel = true
				return
			}
			fileMarkers = append(fileMarkers, idx)
			seenMarkers[idx] = true
		})
		if serr != nil {
			t.Fatal(serr)
		}
		if ok && len(fileMarkers) > 0 && !hasSentinel {
			t.Fatalf(".data file %s holds purged canary markers %v without surviving neighbor sentinel %q",
				sf.path, fileMarkers, sentinel)
		}
	}
	for i, ok := range seenMarkers {
		if !ok {
			t.Fatalf("pre-purge .data co-location scan missing marker %q", markers[i])
		}
	}
}

func TestPurgeTenantJobPhysicalErasure24h(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	rnd := rand.New(rand.NewPCG(2313, 1))
	base := clockT0

	const purgedTenant = "pt2313"

	// Phase 1: Create schema with default storage thresholds. Separate tables
	// hold active single-tenant DML, cross-tenant UPDATE, cross-tenant DELETE,
	// and online DDL jobs. pj_pad_nbr (a TENANT KEY table created last, with
	// INDEX (note)) populates both table_row (0x01) and row_id_map (0x19) with
	// 3,600-byte neighbor primary keys past DataFileSizeTarget (16 MiB),
	// splitting level 6 so the first and trailing .data files, which together
	// hold all baseMarkers and the 0x28, 0x2a, and 0x2b job keys, stay at or
	// below DataFileSlicesMax (8) slices after purge and keep them for the
	// RangeDeleted rewrite at RewriteStartAge (12h). The level 6 file that
	// spans from pj_pad_nbr's 0x01 rows into 0x19 also holds purged canaries,
	// exceeds DataFileSlicesMax, and is rewritten early by RowFileSlices.
	s0 := startScaleServerAt(t, dir, false, scaleCapNone{}, base)
	s0.cl.execDDL(t,
		sqlStep(createTKString),
		sqlStep("CREATE TABLE pj_st (tn tk_string, id STRING, kind STRING, flag INT64, note STRING, pad STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
		sqlStep("CREATE TABLE pj_ct (tn tk_string, id STRING, kind STRING, flag INT64, note STRING, pad STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
		sqlStep("CREATE TABLE pj_ct_pause (tn tk_string, id STRING, kind STRING, flag INT64, note STRING, pad STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
		sqlStep("CREATE TABLE pj_ddl (tn tk_string, id STRING, kind STRING, flag INT64, note STRING, pad STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
		sqlStep("CREATE TABLE pj_pad_nbr (tn tk_string, id STRING, note STRING, pad STRING, PRIMARY KEY (id), INDEX (note)) TENANT KEY (tn)"),
	)
	probeTok := fenceToken("pj-probe")
	if got := s0.cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:     tenantKey(purgedTenant),
		FenceToken: probeTok,
		Steps: []*osmiav1.SqlStep{
			sqlStep("FENCE TENANT"),
			sqlStep("INSERT INTO pj_st (id, kind, flag, note, pad) VALUES ('00-probe', 'probe', 1, 'probe', 'probe')"),
		},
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
	pkStFail := "A-PJPKSTF-" + randomLetters(rnd, 12)
	pkStDone := "B-PJPKSTD-" + randomLetters(rnd, 12)
	pkCtAdv := "A-PJPKCTA-" + randomLetters(rnd, 12)
	pkCtSwept := "C-PJPKCTS-" + randomLetters(rnd, 12)
	pkCtPause := "B-PJPKCTP-" + randomLetters(rnd, 12)
	pkDDL := "C-PJPKDDL-" + randomLetters(rnd, 12)

	paramStFail := "PJPARAMSTF-" + randomLetters(rnd, 16)
	paramStDone := "PJPARAMSTD-" + randomLetters(rnd, 16)
	nbrSentinel := "PJNBRKEEP-" + randomLetters(rnd, 16)

	// Phase 2: Seed purged tenant and same-bucket neighbor rows, run jobs that
	// write 0x28, 0x2a, 0x2b(0x01/0x02/0x03), historical SST versions, FAILED
	// job state, swept cross-tenant progress, PAUSED cross-tenant mid-tenant
	// cursor, advanced cross-tenant mid-tenant cursor, and online DDL
	// mid-tenant cursor.
	s1 := startScaleServerAt(t, dir, false, scaleCapNone{}, s0Stop)
	if got := s1.cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		Tenant:     tenantKey(purgedTenant),
		FenceToken: probeTok,
		Steps:      []*osmiav1.SqlStep{sqlStep("UNFENCE TENANT")},
	}); got.code != 0 {
		t.Fatalf("probe UNFENCE: %+v", got)
	}

	nbrKeepSeq := 0
	seedKeep := func(n int) {
		seedNeighborKeepRows(t, s1.cl, neighbor, "Z-PJNBR-KEEP", nbrSentinel, nbrKeepSeq, n)
		nbrKeepSeq += n
	}

	stFailPKs := seedPurgeRows(t, s1.cl, purgedTenant, "pj_st", "fail", pkStFail, purgeJobSingleFailRows, purgeJobSingleFailRows, "f", purgeJobInlinePadBytes)
	seedKeep(purgeJobKeepBatchRows)
	seedPurgeRows(t, s1.cl, purgedTenant, "pj_st", "done", pkStDone, purgeJobDoneRows, 0, "d", purgeJobSmallPadBytes)
	ctAdvPKs := seedPurgeRows(t, s1.cl, purgedTenant, "pj_ct", "adv", pkCtAdv, purgeJobCrossAdvRows, purgeJobCrossAdvRows, "c", purgeJobInlinePadBytes)
	seedKeep(purgeJobKeepBatchRows)
	seedPurgeRows(t, s1.cl, purgedTenant, "pj_ct", "swept", pkCtSwept, purgeJobSweptRows, 0, "w", purgeJobSmallPadBytes)
	ddlPKs := seedPurgeRows(t, s1.cl, purgedTenant, "pj_ddl", "ddl", pkDDL, purgeJobDDLRows, 0, "l", purgeJobDDLPadBytes)

	// Cross-tenant PAUSED mid-tenant table: 360 rows of 12 KiB inline payload
	// stop chunk 1 on the 4 MiB read cutoff without creating 0x2c cells, where
	// dml_chunk_hold lets PAUSE JOB pause it mid-tenant deterministically.
	evBody := strings.Repeat("e", purgeJobInlinePadBytes)
	ctPausePKs := make([]string, 0, purgeJobCrossPauseRows)
	for start := 1; start <= purgeJobCrossPauseRows; start += 32 {
		end := min(start+31, purgeJobCrossPauseRows)
		steps := make([]*osmiav1.SqlStep, 0, end-start+1)
		for i := start; i <= end; i++ {
			pk := fmt.Sprintf("%s-%04d", pkCtPause, i)
			ctPausePKs = append(ctPausePKs, pk)
			steps = append(steps, sqlStep(
				"INSERT INTO pj_ct_pause (id, kind, flag, note, pad) VALUES ($p1, 'pause', 1, 'p', $p2)",
				stringValue(pk), stringValue(evBody),
			))
		}
		s1.cl.batchIn(t, purgedTenant, steps...)
	}

	// Neighbor tenant rows (same bucket, sorts after purgedTenant). Keep
	// nbrSentinel in the unmutated pad column so the post-purge positive
	// control verifies neighbor data survived intact on disk.
	nbrPKAdv := "Z-PJNBR-ADV-" + randomLetters(rnd, 8)
	nbrPKPause := "Z-PJNBR-PAU-" + randomLetters(rnd, 8)
	nbrPKSwept := "Z-PJNBR-SWP-" + randomLetters(rnd, 8)
	s1.cl.batchIn(t, neighbor,
		sqlStep("INSERT INTO pj_ct (id, kind, flag, note, pad) VALUES ($p1, 'adv', 1, 'nbr-init', $p2)", stringValue(nbrPKAdv), stringValue("keep-adv-"+nbrSentinel)),
		sqlStep("INSERT INTO pj_ct_pause (id, kind, flag, note, pad) VALUES ($p1, 'pause', 1, 'nbr-init', 'keep-pause')", stringValue(nbrPKPause)),
		sqlStep("INSERT INTO pj_ct (id, kind, flag, note, pad) VALUES ($p1, 'swept', 1, 'nbr-init', $p2)", stringValue(nbrPKSwept), stringValue("keep-swept-"+nbrSentinel)),
	)

	// 1. Single-tenant job that reaches SUCCEEDED (writes 0x28 + 0x2b(0x03)).
	out, sjDone, _ := startJobWithHeaders(t, s1.cl, &osmiav1.StartJobRequest{
		Tenant: tenantKey(purgedTenant),
		Sql:    "START JOB UPDATE pj_st SET note = $sec WHERE kind = 'done'",
		Params: map[string]*osmiav1.Value{"sec": stringValue(paramStDone)},
	})
	if out.code != 0 {
		t.Fatalf("start pj_st_done: %+v", out)
	}
	if got, _ := waitTenantJobState(t, s1.cl, purgedTenant, "", sjDone.GetJobId(), "SUCCEEDED"); got != purgeJobDoneRows {
		t.Fatalf("pj_st_done processed = %d, want %d", got, purgeJobDoneRows)
	}

	// 2. Single-tenant multi-chunk job that fails on the last row after
	//    committing chunk 1 (keeps 0x2a FAILED, 0x2b(0x01) params canary,
	//    0x2b(0x02) mid-table PK canary, and 0x2b(0x03) normalized statement).
	out, sjStFail, _ := startJobWithHeaders(t, s1.cl, &osmiav1.StartJobRequest{
		Tenant: tenantKey(purgedTenant),
		Sql:    "START JOB UPDATE pj_st SET note = $sec, flag = 10 / flag WHERE kind = 'fail'",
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
	seedKeep(purgeJobKeepBatchRows)

	// 3. Cross-tenant job that finishes SUCCEEDED across purgedTenant and
	//    neighbor so its 0x27 and 0x2b(0x02) progress is already swept.
	out, sjSwept, _ := startJobWithHeaders(t, s1.cl, &osmiav1.StartJobRequest{
		Sql: "START JOB CROSS TENANT UPDATE pj_ct SET note = 'swept-done' WHERE kind = 'swept'",
	})
	if out.code != 0 {
		t.Fatalf("start pj_ct_swept: %+v", out)
	}
	if got := waitCrossTenantJobState(t, s1.cl, sjSwept.GetJobId(), "SUCCEEDED")["processed_rows"].GetUint64Value(); got != purgeJobSweptRows+1 {
		t.Fatalf("pj_ct_swept processed = %d, want %d", got, purgeJobSweptRows+1)
	}

	// 4. Cross-tenant job that advances across 2 chunks inside purgedTenant
	//    and fails on the last row (keeps 0x2b(purgedTenant, 0x02) mid-tenant
	//    cursor).
	out, sjCtAdv, _ := startJobWithHeaders(t, s1.cl, &osmiav1.StartJobRequest{
		Sql: "START JOB CROSS TENANT UPDATE pj_ct SET note = 'adv-done', flag = 10 / flag WHERE kind = 'adv'",
	})
	if out.code != 0 {
		t.Fatalf("start pj_ct_adv: %+v", out)
	}
	ctAdvID := sjCtAdv.GetJobId()
	ctAdvProcessed := waitCrossTenantJobState(t, s1.cl, ctAdvID, "FAILED")["processed_rows"].GetUint64Value()
	if ctAdvProcessed < purgeJobCrossAdvRows/2 || ctAdvProcessed >= purgeJobCrossAdvRows-1 {
		t.Fatalf("pj_ct_adv processed = %d, want %d..%d (advanced across 2+ chunks inside purgedTenant)", ctAdvProcessed, purgeJobCrossAdvRows/2, purgeJobCrossAdvRows-2)
	}
	seedKeep(purgeJobKeepBatchRows)

	// 5. Cross-tenant DELETE held at dml_chunk_hold immediately after chunk 1
	//    commits mid-tenant, where PAUSE JOB pauses it deterministically.
	s1.clk.control(`{"op":"fault","kind":"disk","name":"dml_chunk_hold","on":true}`)
	releasedDMLHold := false
	releaseDMLHold := func() {
		if !releasedDMLHold {
			releasedDMLHold = true
			s1.clk.control(`{"op":"fault","kind":"disk","name":"dml_chunk_hold","on":false}`)
		}
	}
	t.Cleanup(releaseDMLHold)

	out, sjCtPause, _ := startJobWithHeaders(t, s1.cl, &osmiav1.StartJobRequest{
		Sql: "START JOB CROSS TENANT DELETE FROM pj_ct_pause",
	})
	if out.code != 0 {
		t.Fatalf("start pj_ct_pause: %+v", out)
	}
	ctPauseID := sjCtPause.GetJobId()
	s1.clk.ask(`{"op":"stalled","kind":"disk","name":"dml_chunk_hold","count":1}`)
	// Wait for the coordinator to fold processed_rows into system.jobs before
	// pausing background and releasing the hold.
	if !procrunner.Until(consumePatience, func() bool {
		row := queryJobIDs(t, s1.cl, "", "", "SELECT * FROM system.jobs WHERE id = '"+ctPauseID+"'")[ctPauseID]
		return row["processed_rows"].GetUint64Value() > 0
	}) {
		t.Fatalf("pj_ct_pause processed_rows stayed 0 before PAUSE JOB")
	}
	controlled(t, s1.cl, "PAUSE BACKGROUND", true)
	releaseDMLHold()
	if pRes, pErr := s1.cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{
		Sql: fmt.Sprintf("PAUSE JOB '%s'", ctPauseID),
	}); outcomeOf(t, "PAUSE pj_ct_pause", pRes, pErr).code != 0 || pRes.GetState() != "PAUSED" {
		t.Fatalf("PAUSE pj_ct_pause = (%+v, %v)", pRes, pErr)
	}
	controlled(t, s1.cl, "RESUME BACKGROUND", true)
	pausedAfter := queryCountInt64(t, s1.cl, purgedTenant, "SELECT count(*) FROM pj_ct_pause")
	if pausedAfter == 0 || pausedAfter >= purgeJobCrossPauseRows {
		t.Fatalf("pj_ct_pause remaining purgedTenant rows = %d, want 1..%d", pausedAfter, purgeJobCrossPauseRows-1)
	}
	ctPauseDeleted := purgeJobCrossPauseRows - int(pausedAfter)
	ctPauseProcessed := queryJobIDs(t, s1.cl, "", "", "SELECT * FROM system.jobs WHERE id = '"+ctPauseID+"'")[ctPauseID]["processed_rows"].GetUint64Value()
	if ctPauseProcessed == 0 || ctPauseProcessed >= purgeJobCrossPauseRows {
		t.Fatalf("pj_ct_pause processed_rows = %d, want 1..%d", ctPauseProcessed, purgeJobCrossPauseRows-1)
	}
	if ctPauseProcessed > uint64(ctPauseDeleted) {
		t.Fatalf("pj_ct_pause processed_rows = %d exceeds deleted rows %d", ctPauseProcessed, ctPauseDeleted)
	}

	// 6. Online DDL job held at backfill_chunk_hold. Skip any empty-bucket
	//    span holds so the job pauses strictly mid-tenant on purgedTenant and
	//    persists its 0x2b(purgedTenant, 0x02) PK cursor.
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
	var ddlProcessed uint64
	for attempt := range 8 {
		s1.clk.ask(`{"op":"stalled","kind":"disk","name":"backfill_chunk_hold","count":1}`)
		// Allow Meta's ddl_coord poll (250ms) to fold 0x27 progress into 0x06.
		procrunner.Until(time.Second, func() bool {
			row := queryJobIDs(t, s1.cl, "", "", "SELECT * FROM system.jobs WHERE id = '"+ddlID+"'")[ddlID]
			ddlProcessed = row["processed_rows"].GetUint64Value()
			return ddlProcessed > 0
		})
		t.Logf("pj_ddl hold attempt=%d processed_rows=%d", attempt, ddlProcessed)
		if ddlProcessed > 0 && ddlProcessed < purgeJobDDLRows {
			break
		}
		if attempt == 7 {
			t.Fatalf("pj_ddl did not advance mid-tenant after %d holds: processed_rows=%d", attempt+1, ddlProcessed)
		}
		s1.clk.ask(`{"op":"pass","kind":"disk","name":"backfill_chunk_hold"}`)
	}
	// Pause background before releasing the hold so the next chunk cannot start
	// before PAUSE JOB runs (PAUSE JOB waits for the active worker to drain).
	controlled(t, s1.cl, "PAUSE BACKGROUND", true)
	releaseHold()
	if pRes, pErr := s1.cl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{
		Sql: fmt.Sprintf("PAUSE JOB '%s'", ddlID),
	}); outcomeOf(t, "PAUSE pj_ddl", pRes, pErr).code != 0 || pRes.GetState() != "PAUSED" {
		t.Fatalf("PAUSE pj_ddl = (%+v, %v)", pRes, pErr)
	}
	controlled(t, s1.cl, "RESUME BACKGROUND", true)
	ddlProcessed = queryJobIDs(t, s1.cl, "", "", "SELECT * FROM system.jobs WHERE id = '"+ddlID+"'")[ddlID]["processed_rows"].GetUint64Value()
	if ddlProcessed == 0 || ddlProcessed >= purgeJobDDLRows {
		t.Fatalf("pj_ddl processed_rows after PAUSE = %d, want 1..%d", ddlProcessed, purgeJobDDLRows-1)
	}

	// Populate pj_pad_nbr with 3,600-byte neighbor primary keys so writes push
	// both table_row (0x01) and row_id_map (0x19) past DataFileSizeTarget (16
	// MiB), keeping the first and trailing level 6 .data files (holding
	// baseMarkers and 0x28/0x2a/0x2b) at <= DataFileSlicesMax (8) slices after
	// purge. The level 6 file between them that spans 0x01 into 0x19 also holds
	// purged canaries, exceeds that limit, and RowFileSlices rewrites it early.
	seedInlineDataSplitRows(t, s1.cl, neighbor, nbrSentinel)

	// Periodic checkpoint flushes memtables and WAL before restart.
	s1.clk.step(30 * time.Minute)
	procrunner.WaitWallClockAdvance(t, scaleWaitInterval)
	uptime += s1.clk.offset()
	s1Stop := s1.clk.now
	s1.stopped(t)

	// Phase 3: Restart and flush live neighbor rows until shard_2 settles to
	// zero level 0 runs with all purged entries co-located with nbrSentinel in
	// level 6 before PURGE TENANT. That ensures PURGE TENANT's single flush
	// leaves level 0 below Level0MergeRuns (2), isolating the 12h-24h rewrite.
	s2 := startScaleServerAt(t, dir, false, scaleCapNone{}, s1Stop)
	always := func(map[string]*dto.MetricFamily) bool { return true }
	if _, ok := level0Settled(t, s2.s, processLimit, always); !ok {
		t.Fatalf("s2 initial level 0 did not settle (l0=%v mergePending=%v)",
			gauge(t, s2.s, "osmia_storage_level0_runs"), gauge(t, s2.s, "osmia_storage_merge_pending_bytes"))
	}
	drainLevel0(t, s2.s, "shard_2 purge test", processLimit, func(_ int) {
		cp := s2.scene(t, sceneCheckpointWritten)
		seedNeighborKeepRows(t, s2.cl, neighbor, "Z-PJNBR-SETTLE", nbrSentinel, nbrKeepSeq, 1)
		nbrKeepSeq++
		s2.clk.step(30 * time.Minute)
		if !procrunner.Until(processLimit, func() bool {
			return s2.scene(t, sceneCheckpointWritten) > cp
		}) {
			t.Fatalf("s2 settle checkpoint did not run (scene=%v, start=%v)", s2.scene(t, sceneCheckpointWritten), cp)
		}
		procrunner.WaitWallClockAdvance(t, scaleWaitInterval)
	}, always)
	t.Logf("after s2 checkpoints: osmia_storage_level0_runs=%v", gauge(t, s2.s, "osmia_storage_level0_runs"))
	uptime += s2.clk.offset()
	s2Stop := s2.clk.now
	s2.stopped(t)

	// Pre-purge baseline scan: every canary category MUST appear on disk and
	// every KV .data file holding purged canaries must also hold nbrSentinel so
	// ordinary compaction or whole-file deletion cannot erase them before 12h.
	stFailCursor := stFailPKs[stFailProcessed-1]
	ctAdvCursor := ctAdvPKs[ctAdvProcessed-1]
	// Use ctPauseDeleted (exact rows deleted after PAUSE JOB drains the
	// worker) because system.jobs.processed_rows freezes at PAUSE and can lag
	// a final committed chunk by one coordinator fold.
	ctPauseCursor := ctPausePKs[ctPauseDeleted-1]
	ddlCursor := ddlPKs[ddlProcessed-1]
	allCanaries := []string{
		pkStFail, pkStDone, pkCtAdv, pkCtPause, pkCtSwept, pkDDL,
		stFailCursor, ctAdvCursor, ctPauseCursor, ddlCursor,
		paramStFail,
		paramStDone,
	}

	baseMarkers := []string{
		pkStFail, pkStDone, pkCtAdv, pkCtPause, pkCtSwept, pkDDL,
		paramStFail, paramStDone,
	}
	preScan := scanAllDataDirFiles(t, dir, false, toByteSlices(baseMarkers))
	for _, label := range baseMarkers {
		if got := scanAllDataDirFiles(t, dir, false, [][]byte{[]byte(label)}).totalBytes; got == 0 {
			t.Fatalf("pre-purge scan read 0 bytes for %s", label)
		}
		if hits := allScannedHitFiles(scanAllDataDirFiles(t, dir, false, [][]byte{[]byte(label)})); len(hits) == 0 {
			t.Fatalf("pre-purge baseline scan did not find canary %q on disk", label)
		}
	}
	assertDataFileCoLocation(t, dir, []string{
		pkStFail, pkStDone, pkCtAdv, pkCtPause, pkCtSwept, pkDDL,
		stFailCursor, ctAdvCursor, ctPauseCursor, ddlCursor,
		paramStFail, paramStDone,
	}, nbrSentinel)

	// Assert every tenant job tag prefix (0x28, 0x2a, 0x2b) exists in
	// pre-purge KV .data files. Subkey bytes under 0x2b (0x01, 0x02, 0x03) can
	// be split from the shared tenant prefix by KV block prefix compression, so
	// individual 0x2b(0x01/0x02) presence is verified via the uncompressed value
	// canaries and per-job processed_rows checks below.
	for _, pref := range []struct {
		label string
		bytes []byte
	}{
		{"0x28 tenant_job", tenantKeyPrefix(0x28, typeID, purgedTenant)},
		{"0x2a active_dml_job", tenantKeyPrefix(0x2a, typeID, purgedTenant)},
		{"0x2b job_data", tenantKeyPrefix(0x2b, typeID, purgedTenant)},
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
	// Each PK at a job's cursor position is also the key of a table row, so
	// these scans show only that the PK is on disk, not that a cursor holds it.
	// The per-job processed_rows checks after the restart show the cursors.
	if got := scanStorageRoots(t, dir, false, toByteSlices([]string{stFailCursor}), ".data", ".value").foundMarkerCount(rootKV); got != 1 {
		t.Fatalf("pre-purge KV scan missing single-tenant cursor-position PK %q", stFailCursor)
	}
	if got := scanStorageRoots(t, dir, false, toByteSlices([]string{ctAdvCursor}), ".data", ".value").foundMarkerCount(rootKV); got != 1 {
		t.Fatalf("pre-purge KV scan missing cross-tenant cursor-position PK %q", ctAdvCursor)
	}
	if got := scanStorageRoots(t, dir, false, toByteSlices([]string{ctPauseCursor}), ".data", ".value").foundMarkerCount(rootKV); got != 1 {
		t.Fatalf("pre-purge KV scan missing cross-tenant PAUSED cursor-position PK %q", ctPauseCursor)
	}
	if got := scanStorageRoots(t, dir, false, toByteSlices([]string{ddlCursor}), ".data", ".value").foundMarkerCount(rootKV); got != 1 {
		t.Fatalf("pre-purge KV scan missing online DDL cursor-position PK %q", ddlCursor)
	}
	t.Logf("pre-purge scan ok: files=%d bytes=%d hitFiles=%d processed=(stFail=%d ctAdv=%d ctPause=%d/%d ddl=%d)",
		preScan.totalFiles, preScan.totalBytes, len(allScannedHitFiles(preScan)),
		stFailProcessed, ctAdvProcessed, ctPauseProcessed, ctPauseDeleted, ddlProcessed)

	// Phase 4: Verify per-job intermediate progress on restart before PURGE
	// TENANT, run PURGE TENANT, prove KV canaries stay on disk through ~11h
	// (before RewriteStartAge=12h), then prove complete erasure across all
	// roots within 24h while cross-tenant and DDL jobs remain paused/failed so
	// any PK cursor leaked into 0x27 survives and fails the scan.
	s3 := startScaleServerAt(t, dir, false, scaleCapNone{}, s2Stop)
	for _, jc := range []struct {
		label string
		tn    string
		id    string
		total uint64
	}{
		{"pj_st_fail", purgedTenant, stFailID, purgeJobSingleFailRows},
		{"pj_ct_adv", "", ctAdvID, purgeJobCrossAdvRows},
		{"pj_ct_pause", "", ctPauseID, purgeJobCrossPauseRows},
		{"pj_ddl", "", ddlID, purgeJobDDLRows},
	} {
		row := queryJobIDs(t, s3.cl, jc.tn, "", "SELECT * FROM system.jobs WHERE id = '"+jc.id+"'")[jc.id]
		got := row["processed_rows"].GetUint64Value()
		if got == 0 || got >= jc.total {
			t.Fatalf("pre-purge %s (%s) processed_rows = %d, want 1..%d", jc.label, jc.id, got, jc.total-1)
		}
	}

	cp3 := s3.scene(t, sceneCheckpointWritten)
	purgeAt := s3.clk.now
	s3.cl.batchIn(t, purgedTenant, sqlStep("PURGE TENANT"))

	// Purged tenant's FAILED single-tenant job is gone immediately.
	if _, rows := queryRowsMapReq(t, s3.cl, &osmiav1.QueryRequest{
		Tenant: tenantKey(purgedTenant),
		Sql:    "SELECT id FROM system.jobs WHERE id = '" + stFailID + "'",
	}); len(rows) != 0 {
		t.Fatalf("FAILED single-tenant job survived PURGE TENANT: %+v", rows)
	}

	// Advance to 11h uptime after PURGE TENANT (past checkpoint flush, before
	// RewriteStartAge=12h) and assert KV canaries are still present on disk.
	s3.clk.step(purgeJobPreRewriteHold)
	if !procrunner.Until(processLimit, func() bool {
		return s3.scene(t, sceneCheckpointWritten) > cp3 &&
			gauge(t, s3.s, "osmia_storage_deleted_data_files") > 0
	}) {
		t.Fatalf("expected checkpoint and osmia_storage_deleted_data_files > 0 at %s after PURGE TENANT (scene=%v start=%v delFiles=%v)",
			purgeJobPreRewriteHold, s3.scene(t, sceneCheckpointWritten), cp3, gauge(t, s3.s, "osmia_storage_deleted_data_files"))
	}
	t.Logf("after PURGE TENANT initial check: extraSlices=%v delFiles=%v",
		gauge(t, s3.s, "osmia_storage_extra_slices"), gauge(t, s3.s, "osmia_storage_deleted_data_files"))
	procrunner.WaitWallClockAdvance(t, scaleWaitInterval)
	preRewriteScan := scanStorageRoots(t, dir, true, toByteSlices(baseMarkers), ".data")
	keptBase := preRewriteScan.foundMarkerCount(rootKV)
	if keptBase != len(baseMarkers) {
		t.Fatalf("at %s after PURGE TENANT (< %s), KV .data kept only %d/%d purged canaries (extraSlices=%v); ordinary compaction dropped them early",
			purgeJobPreRewriteHold, purgeJobRewriteStart, keptBase, len(baseMarkers), gauge(t, s3.s, "osmia_storage_extra_slices"))
	}
	jobKeyPrefs := [][]byte{
		tenantKeyPrefix(0x28, typeID, purgedTenant),
		tenantKeyPrefix(0x2a, typeID, purgedTenant),
		tenantKeyPrefix(0x2b, typeID, purgedTenant),
	}
	keptPrefs := scanStorageRoots(t, dir, true, jobKeyPrefs, ".data").foundMarkerCount(rootKV)
	if keptPrefs != len(jobKeyPrefs) {
		t.Fatalf("at %s after PURGE TENANT (< %s), KV .data kept only %d/%d job key prefixes",
			purgeJobPreRewriteHold, purgeJobRewriteStart, keptPrefs, len(jobKeyPrefs))
	}
	t.Logf("11h pre-rewrite retention ok: baseMarkers=%d/%d jobKeyPrefs=%d/%d extraSlices=%v delFiles=%v",
		keptBase, len(baseMarkers), keptPrefs, len(jobKeyPrefs),
		gauge(t, s3.s, "osmia_storage_extra_slices"), gauge(t, s3.s, "osmia_storage_deleted_data_files"))

	allCanaryBytes := toByteSlices(allCanaries)
	stepCap := purgeAt.Add(purgeJobUptimeLimit - 5*time.Minute)
	hardCap := purgeAt.Add(purgeJobUptimeLimit - time.Minute)
	deadline := purgeAt.Add(purgeJobUptimeLimit)
	for s3.clk.now.Before(hardCap) {
		if len(allScannedHitFiles(scanAllDataDirFiles(t, dir, true, allCanaryBytes))) == 0 {
			break
		}
		if s3.clk.now.Before(stepCap) {
			s3.clk.stepToward(time.Hour, stepCap)
		} else {
			s3.clk.stepToward(time.Minute, hardCap)
		}
		procrunner.WaitWallClockAdvance(t, scaleWaitInterval)
	}
	if !procrunner.Until(5*time.Second, func() bool {
		return len(allScannedHitFiles(scanAllDataDirFiles(t, dir, true, allCanaryBytes))) == 0
	}) {
		scan := scanAllDataDirFiles(t, dir, true, allCanaryBytes)
		t.Fatalf("PURGE TENANT canary bytes survived at sincePurge=%s uptime=%s delFiles=%v delAge=%v hits=%v",
			s3.clk.now.Sub(purgeAt),
			uptime+s3.clk.offset(),
			gauge(t, s3.s, "osmia_storage_deleted_data_files"),
			gauge(t, s3.s, "osmia_storage_deleted_data_oldest_age_seconds"),
			allScannedHitFiles(scan),
		)
	}
	sincePurge := s3.clk.now.Sub(purgeAt)
	if !s3.clk.now.Before(deadline) {
		t.Fatalf("erasure finished at sincePurge=%s, want strictly before %s", sincePurge, purgeJobUptimeLimit)
	}
	if sincePurge < purgeJobRewriteStart {
		t.Fatalf("erasure finished at sincePurge=%s, want >= %s (RewriteStartAge)", sincePurge, purgeJobRewriteStart)
	}

	// Assert zero canary bytes and zero purged job key prefixes survive right
	// after 24h erasure and before resuming the paused/failed jobs.
	if hits := allScannedHitFiles(scanAllDataDirFiles(t, dir, true, allCanaryBytes)); len(hits) > 0 {
		t.Fatalf("PURGE TENANT canary bytes survived after %s since purge in %v", sincePurge, hits)
	}
	if hits := allScannedHitFiles(scanAllDataDirFiles(t, dir, true, jobKeyPrefs)); len(hits) > 0 {
		t.Fatalf("PURGE TENANT job key prefixes (0x28/0x2a/0x2b) survived after %s since purge in %v", sincePurge, hits)
	}

	// Resuming the FAILED and PAUSED cross-tenant and DDL jobs skips
	// purgedTenant and finishes the same-bucket neighbor cleanly.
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
	if got := queryRowsMapReqOrFail(t, s3.cl, neighbor, "SELECT note FROM pj_ct WHERE id = '"+nbrPKAdv+"'"); got != "adv-done" {
		t.Fatalf("neighbor pj_ct adv note = %q, want adv-done", got)
	}
	if got := queryCountInt64(t, s3.cl, neighbor, "SELECT count(*) FROM pj_ct_pause"); got != 0 {
		t.Fatalf("neighbor pj_ct_pause remaining = %d, want 0", got)
	}
	if got := queryRowsMapReqOrFail(t, s3.cl, neighbor, "SELECT note FROM pj_ct WHERE id = '"+nbrPKSwept+"'"); got != "swept-done" {
		t.Fatalf("neighbor pj_ct swept note = %q, want swept-done", got)
	}
	s3.stopped(t)

	// Final stopped recursive scan across EVERY regular file in dir.
	postScan := scanAllDataDirFiles(t, dir, false, allCanaryBytes)
	if hits := allScannedHitFiles(postScan); len(hits) > 0 {
		t.Fatalf("PURGE TENANT canary bytes survived after %s since purge in %v", sincePurge, hits)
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
