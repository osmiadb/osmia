package conformance

import (
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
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
	// ttlCellBlobBytes exceeds codec.CellMinimum (16 KiB) so large STRING
	// columns are stored out-of-line as row_cell entries in KV .value files
	// while their leading 64-byte prefix is stored in .cpart ZoneMaps.
	ttlCellBlobBytes = 20 << 10
	// ttlSplitNoteBytes stays within colpart.MaxStringBytes (256 B) so the
	// column is stored verbatim in .cpart files, while combining with pad to
	// exceed small large_value_threshold (256 B) so TableRow splits to .value.
	ttlSplitNoteBytes = 160
	ttlSplitPadBytes  = 140
	ttlInlineBytes    = 90
	// ttlColTableRows keeps 6 expiring rows below colbuild's 20% immediate
	// rewrite ratio (6/80 = 7.5%), exercising MarkRewriteAge (72h) directly.
	ttlColTableRows    = 80
	ttlSharedTableRows = 20
	ttlExpiringPerTbl  = 6
	ttlUptimeLimit     = 168 * time.Hour
	ttlMarkRewriteAge  = 72 * time.Hour
	ttlTinyAvailBytes  = 128
)

type ttlCanarySet struct {
	rowPKs         []string
	rowInline      []string
	rowSplitNotes  []string
	rowSplitPads   []string
	rowBlobTags    []string
	colInline      []string
	colSplitNotes  []string
	colSplitPads   []string
	colBlobTags    []string
	keptInline     []string
	keptSplitPads  []string
	keptBlobTags   []string
	replacedTokens []string
	// Per-scope slices for positive pre-erasure and post-erasure checks.
	tnGone     []string
	glGone     []string
	shGone     []string
	tnKept     []string
	glKept     []string
	shKept     []string
	colGone    []string
	colRowGone []string
	colColGone []string
	colExact   []string
	colBlobs   []string
	colKept    []string
	rowAllGone []string
	colAllGone []string
	allGone    []string
	allKept    []string
	tnReplace  string
	glReplace  string
	shReplace  string
}

// scanAllDataDirFiles streams every regular file anywhere under dir (including
// manifests, uptime, termclock, wal/, ref_kv/, shards/*/kv/, shards/*/streams/,
// and shards/*/columnar/). For .cpart files, every zstd frame is CRC-verified
// and decoded in bounded streaming chunks.
func scanAllDataDirFiles(t *testing.T, dir string, allowVanished bool, markers [][]byte) canaryScanResult {
	t.Helper()
	res, err := scanAllDataDirFilesErr(dir, allowVanished, markers)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func scanAllDataDirFilesErr(dir string, allowVanished bool, markers [][]byte) (canaryScanResult, error) {
	res := canaryScanResult{
		filesByRoot:   make(map[storageRoot][]string),
		markersByRoot: make(map[storageRoot]map[int]struct{}),
	}
	if len(markers) == 0 {
		return res, nil
	}
	matcher, err := newByteMatcher(markers)
	if err != nil {
		return res, err
	}
	overlap := max(matcher.maxLen-1, 0)
	readBuf := make([]byte, scanChunkBytes+overlap)
	var (
		dec    *zstd.Decoder
		decBuf []byte
		crcBuf []byte
	)
	defer func() {
		if dec != nil {
			dec.Close()
		}
	}()

	classify := func(path string) storageRoot {
		rel, rerr := filepath.Rel(dir, path)
		if rerr != nil {
			return storageRoot("other")
		}
		parts := strings.Split(rel, string(filepath.Separator))
		switch {
		case len(parts) >= 1 && parts[0] == walDir:
			return rootWAL
		case len(parts) >= 1 && parts[0] == "ref_kv":
			return rootRefKV
		case len(parts) >= 3 && parts[0] == shardsDir && parts[2] == "kv":
			return rootKV
		case len(parts) >= 3 && parts[0] == shardsDir && parts[2] == "streams":
			return rootStreams
		case len(parts) >= 3 && parts[0] == shardsDir && parts[2] == "columnar":
			return rootColumnar
		default:
			return storageRoot("other")
		}
	}

	var files []storageFile
	err = filepath.WalkDir(dir, func(path string, d fs.DirEntry, werr error) error {
		if werr != nil {
			if allowVanished && errors.Is(werr, fs.ErrNotExist) {
				return nil
			}
			return werr
		}
		if d.IsDir() || !d.Type().IsRegular() {
			return nil
		}
		files = append(files, storageFile{root: classify(path), path: path})
		return nil
	})
	if err != nil {
		return res, fmt.Errorf("walk data dir %s: %w", dir, err)
	}
	slices.SortFunc(files, func(a, b storageFile) int {
		if c := strings.Compare(string(a.root), string(b.root)); c != 0 {
			return c
		}
		return strings.Compare(a.path, b.path)
	})

	for _, sf := range files {
		isCpart := strings.HasSuffix(sf.path, ".cpart")
		if isCpart && dec == nil {
			dec, err = zstd.NewReader(nil,
				zstd.WithDecoderConcurrency(1),
				zstd.WithDecoderLowmem(true),
				zstd.WithDecoderMaxMemory(maxZstdDecodedBytes),
				zstd.WithDecoderMaxWindow(1<<26),
			)
			if err != nil {
				return res, fmt.Errorf("zstd.NewReader: %w", err)
			}
			decBuf = make([]byte, scanChunkBytes+overlap)
			crcBuf = make([]byte, cpartCRCBufBytes)
		}
		matched, size, ok, serr := scanStorageFileErr(sf.path, isCpart, allowVanished, overlap, readBuf, dec, decBuf, crcBuf, matcher, func(idx int) {
			set := res.markersByRoot[sf.root]
			if set == nil {
				set = make(map[int]struct{})
				res.markersByRoot[sf.root] = set
			}
			set[idx] = struct{}{}
		})
		if serr != nil {
			return res, serr
		}
		if !ok {
			continue
		}
		res.totalFiles++
		res.totalBytes += size
		if matched {
			res.filesByRoot[sf.root] = append(res.filesByRoot[sf.root], sf.path)
		}
	}
	return res, nil
}

func makeTTLTag(rnd *rand.Rand, prefix string, size int) (tag, full string) {
	tag = fmt.Sprintf("%s-%s", prefix, randomLetters(rnd, 24))
	if size <= len(tag) {
		return tag, tag
	}
	return tag, tag + randomLetters(rnd, size-len(tag))
}

func seedTTLTableRows(
	t *testing.T,
	cl *client,
	rnd *rand.Rand,
	table, tenant, prefix string,
	totalRows int,
	expireAt, keepAt time.Time,
	isRowTTL bool,
	cs *ttlCanarySet,
	scopeGone *[]string,
	scopeKept *[]string,
	inColumnar bool,
) {
	t.Helper()
	// Rows 0..1: small inline row (stays in KV .data and verbatim in .cpart).
	// Rows 2..3: split TableRow (note <= 256 B verbatim in .cpart, note+pad > 256 B in KV .value).
	// Rows 4..5: external row_cell (20 KiB blob in KV .value, 64-byte prefix in .cpart ZoneMap).
	// Rows 6..totalRows-1: kept rows (with pad on 6..17 so ValueSplitMin = 2 KiB is reached).
	const batchSize = 20
	for start := 0; start < totalRows; start += batchSize {
		end := min(start+batchSize, totalRows)
		steps := make([]*osmiav1.SqlStep, 0, end-start)
		for i := start; i < end; i++ {
			exp := keepAt
			if i < ttlExpiringPerTbl {
				exp = expireAt
			}
			pk := fmt.Sprintf("%s-pk-%03d-%s", prefix, i, randomLetters(rnd, 12))
			var (
				noteTag, noteVal string
				padParam         *osmiav1.Value
				blobParam        *osmiav1.Value
				padTag           string
				blobTag          string
			)
			switch {
			case i == 0 || i == 1:
				noteTag, noteVal = makeTTLTag(rnd, prefix+"in", ttlInlineBytes)
				padParam = nullValue()
				blobParam = nullValue()
			case i == 2 || i == 3:
				noteTag, noteVal = makeTTLTag(rnd, prefix+"sn", ttlSplitNoteBytes)
				var padVal string
				padTag, padVal = makeTTLTag(rnd, prefix+"sp", ttlSplitPadBytes)
				padParam = stringValue(padVal)
				blobParam = nullValue()
			case i == 4 || i == 5:
				noteTag, noteVal = makeTTLTag(rnd, prefix+"bn", ttlInlineBytes)
				padParam = nullValue()
				var blobVal string
				blobTag, blobVal = makeTTLTag(rnd, prefix+"bb", ttlCellBlobBytes)
				blobParam = stringValue(blobVal)
			case i >= 6 && i < 18:
				noteTag, noteVal = makeTTLTag(rnd, prefix+"kn", ttlSplitNoteBytes)
				var padVal string
				padTag, padVal = makeTTLTag(rnd, prefix+"kp", ttlSplitPadBytes)
				padParam = stringValue(padVal)
				blobParam = nullValue()
			default:
				noteTag, noteVal = makeTTLTag(rnd, prefix+"ki", ttlInlineBytes)
				padParam = nullValue()
				blobParam = nullValue()
			}
			if i < ttlExpiringPerTbl {
				if isRowTTL {
					cs.rowPKs = append(cs.rowPKs, pk)
					*scopeGone = append(*scopeGone, pk, noteTag)
					cs.rowAllGone = append(cs.rowAllGone, pk, noteTag)
					if inColumnar {
						cs.colGone = append(cs.colGone, pk, noteTag)
						cs.colRowGone = append(cs.colRowGone, pk, noteTag)
						cs.colExact = append(cs.colExact, pk, noteTag)
					}
					switch i {
					case 0, 1:
						cs.rowInline = append(cs.rowInline, noteTag)
					case 2, 3:
						cs.rowSplitNotes = append(cs.rowSplitNotes, noteTag)
						cs.rowSplitPads = append(cs.rowSplitPads, padTag)
						*scopeGone = append(*scopeGone, padTag)
						cs.rowAllGone = append(cs.rowAllGone, padTag)
						if inColumnar {
							cs.colGone = append(cs.colGone, padTag)
							cs.colRowGone = append(cs.colRowGone, padTag)
							cs.colExact = append(cs.colExact, padTag)
						}
					case 4, 5:
						cs.rowBlobTags = append(cs.rowBlobTags, blobTag)
						*scopeGone = append(*scopeGone, blobTag)
						cs.rowAllGone = append(cs.rowAllGone, blobTag)
						if inColumnar {
							cs.colGone = append(cs.colGone, blobTag)
							cs.colBlobs = append(cs.colBlobs, blobTag)
						}
					}
				} else {
					*scopeGone = append(*scopeGone, noteTag)
					cs.colAllGone = append(cs.colAllGone, noteTag)
					if inColumnar {
						cs.colGone = append(cs.colGone, noteTag)
						cs.colColGone = append(cs.colColGone, noteTag)
						cs.colExact = append(cs.colExact, noteTag)
					}
					switch i {
					case 0, 1:
						cs.colInline = append(cs.colInline, noteTag)
					case 2, 3:
						cs.colSplitNotes = append(cs.colSplitNotes, noteTag)
						cs.colSplitPads = append(cs.colSplitPads, padTag)
						*scopeGone = append(*scopeGone, padTag)
						cs.colAllGone = append(cs.colAllGone, padTag)
						if inColumnar {
							cs.colGone = append(cs.colGone, padTag)
							cs.colColGone = append(cs.colColGone, padTag)
							cs.colExact = append(cs.colExact, padTag)
						}
					case 4, 5:
						cs.colBlobTags = append(cs.colBlobTags, blobTag)
						*scopeGone = append(*scopeGone, blobTag)
						cs.colAllGone = append(cs.colAllGone, blobTag)
						if inColumnar {
							cs.colGone = append(cs.colGone, blobTag)
							cs.colBlobs = append(cs.colBlobs, blobTag)
						}
					}
				}
			} else if i == 6 || i == 7 {
				cs.keptInline = append(cs.keptInline, noteTag)
				cs.keptSplitPads = append(cs.keptSplitPads, padTag)
				*scopeKept = append(*scopeKept, noteTag, padTag)
				if inColumnar {
					cs.colKept = append(cs.colKept, noteTag, padTag)
				}
			}
			// Keep one large kept blob on row 18 so live value-file entries
			// coexist with expired ones where applicable.
			if i == 18 {
				kbt, kbv := makeTTLTag(rnd, prefix+"kb", ttlCellBlobBytes)
				blobParam = stringValue(kbv)
				cs.keptBlobTags = append(cs.keptBlobTags, kbt)
				*scopeKept = append(*scopeKept, kbt)
			}
			sql := fmt.Sprintf(
				"INSERT INTO %s (id, expires_at, note, pad, blob) VALUES ($p1, TIMESTAMP '%s', $p2, $p3, $p4)",
				table, exp.UTC().Format(time.RFC3339),
			)
			steps = append(steps, sqlStep(sql, stringValue(pk), stringValue(noteVal), padParam, blobParam))
		}
		if tenant != "" {
			cl.batchIn(t, tenant, steps...)
		} else {
			cl.batch(t, steps...)
		}
	}
}

func TestTTLPhysicalErasure168h(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	rnd := rand.New(rand.NewPCG(2308, 1))
	base := clockT0
	expireAt := base.Add(time.Hour)
	keepAt := base.Add(365 * 24 * time.Hour)

	cs := &ttlCanarySet{
		tnReplace: "REDACTED_TN_COL_2308",
		glReplace: "REDACTED_GL_COL_2308",
		shReplace: "REDACTED_SH_COL_2308",
	}
	cs.replacedTokens = []string{cs.tnReplace, cs.glReplace, cs.shReplace}

	// Phase 1: Seed TENANT KEY, GLOBAL, and SHARED tables with Row TTL and
	// Column TTL, materialize .cpart files on disk, and verify pre-expiration
	// canary presence across KV .data, KV .value, ref_kv, and .cpart files.
	s1 := startScaleServerAt(t, dir, true, scaleCapNone{}, base)
	s1.cl.execDDL(t,
		sqlStep(createTKString),
		sqlStep(`CREATE TABLE ttl_tn_row (
			tn tk_string,
			id STRING,
			expires_at TIMESTAMP,
			note STRING,
			pad Nullable(STRING),
			blob Nullable(STRING),
			PRIMARY KEY (id),
			INDEX (expires_at),
			TTL (expires_at)
		) TENANT KEY (tn)`),
		sqlStep(fmt.Sprintf(`CREATE TABLE ttl_tn_col (
			tn tk_string,
			id STRING,
			expires_at TIMESTAMP,
			note STRING TTL (expires_at) SET '%s',
			pad Nullable(STRING) TTL (expires_at) SET NULL,
			blob Nullable(STRING) TTL (expires_at) SET NULL,
			PRIMARY KEY (id),
			INDEX (expires_at)
		) TENANT KEY (tn)`, cs.tnReplace)),
		sqlStep(`CREATE TABLE ttl_gl_row (
			id STRING,
			expires_at TIMESTAMP,
			note STRING,
			pad Nullable(STRING),
			blob Nullable(STRING),
			PRIMARY KEY (id),
			INDEX (expires_at),
			TTL (expires_at)
		)`),
		sqlStep(fmt.Sprintf(`CREATE TABLE ttl_gl_col (
			id STRING,
			expires_at TIMESTAMP,
			note STRING TTL (expires_at) SET '%s',
			pad Nullable(STRING) TTL (expires_at) SET NULL,
			blob Nullable(STRING) TTL (expires_at) SET NULL,
			PRIMARY KEY (id),
			INDEX (expires_at)
		)`, cs.glReplace)),
		sqlStep(`CREATE TABLE ttl_sh_row (
			id STRING,
			expires_at TIMESTAMP,
			note STRING,
			pad Nullable(STRING),
			blob Nullable(STRING),
			PRIMARY KEY (id),
			INDEX (expires_at),
			TTL (expires_at)
		) SHARED`),
		sqlStep(fmt.Sprintf(`CREATE TABLE ttl_sh_col (
			id STRING,
			expires_at TIMESTAMP,
			note STRING TTL (expires_at) SET '%s',
			pad Nullable(STRING) TTL (expires_at) SET NULL,
			blob Nullable(STRING) TTL (expires_at) SET NULL,
			PRIMARY KEY (id),
			INDEX (expires_at)
		) SHARED`, cs.shReplace)),
	)

	const tenant = "tn_ttl_2308"
	seedTTLTableRows(t, s1.cl, rnd, "ttl_tn_row", tenant, "tnr", ttlColTableRows, expireAt, keepAt, true, cs, &cs.tnGone, &cs.tnKept, true)
	seedTTLTableRows(t, s1.cl, rnd, "ttl_tn_col", tenant, "tnc", ttlColTableRows, expireAt, keepAt, false, cs, &cs.tnGone, &cs.tnKept, true)
	seedTTLTableRows(t, s1.cl, rnd, "ttl_gl_row", "", "glr", ttlColTableRows, expireAt, keepAt, true, cs, &cs.glGone, &cs.glKept, true)
	seedTTLTableRows(t, s1.cl, rnd, "ttl_gl_col", "", "glc", ttlColTableRows, expireAt, keepAt, false, cs, &cs.glGone, &cs.glKept, true)
	seedTTLTableRows(t, s1.cl, rnd, "ttl_sh_row", "", "shr", ttlSharedTableRows, expireAt, keepAt, true, cs, &cs.shGone, &cs.shKept, false)
	seedTTLTableRows(t, s1.cl, rnd, "ttl_sh_col", "", "shc", ttlSharedTableRows, expireAt, keepAt, false, cs, &cs.shGone, &cs.shKept, false)

	cs.allGone = slices.Concat(cs.tnGone, cs.glGone, cs.shGone)
	cs.allKept = slices.Concat(cs.tnKept, cs.glKept, cs.shKept)

	// Wait until all 4 non-SHARED tables materialize .cpart files on disk.
	var parts float64
	if !procrunner.Until(processLimit, func() bool {
		s1.clk.step(200 * time.Millisecond)
		parts = gauge(t, s1.s, "osmia_columnar_parts")
		return parts >= 4
	}) {
		t.Fatalf("osmia_columnar_parts = %v after %s, want >= 4", parts, processLimit)
	}
	s1StopAt := s1.clk.now
	s1.stopped(t)

	// Stopped pre-expiration positive controls across every storage layer.
	assertPrePresent := func(label string, root storageRoot, markers []string, exts ...string) {
		t.Helper()
		scan := scanStorageRoots(t, dir, false, toByteSlices(markers), exts...)
		if got := scan.foundMarkerCount(root); got != len(markers) {
			t.Fatalf("pre-expiration control %s found %d/%d markers in root %s (exts=%v)", label, got, len(markers), root, exts)
		}
	}
	assertPrePresent("row_inline_kv_data", rootKV, cs.rowInline, ".data")
	assertPrePresent("col_inline_kv_data", rootKV, cs.colInline, ".data")
	assertPrePresent("row_split_kv_value", rootKV, cs.rowSplitPads, ".value")
	assertPrePresent("col_split_kv_value", rootKV, cs.colSplitPads, ".value")
	assertPrePresent("row_blob_kv_value", rootKV, cs.rowBlobTags, ".value")
	assertPrePresent("col_blob_kv_value", rootKV, cs.colBlobTags, ".value")
	assertPrePresent("shared_gone_ref_kv", rootRefKV, cs.shGone)
	assertPrePresent("col_exact_cpart", rootColumnar, cs.colExact, ".cpart")
	if got := scanStorageRoots(t, dir, false, toByteSlices(cs.colBlobs), ".cpart").foundMarkerCount(rootColumnar); got == 0 {
		t.Fatal("pre-expiration control col_blob_prefix_cpart found 0 markers in .cpart ZoneMaps")
	}
	assertPrePresent("col_kept_cpart", rootColumnar, cs.colKept, ".cpart")

	// Track cumulative process uptime across all restarts (excluding downtime).
	uptime := s1StopAt.Sub(base)

	// Phase 2: Exercise PAUSE BACKGROUND -> clock past expireAt -> verify rows
	// remain untouched -> RESUME BACKGROUND -> verify tablettl expires/replaces
	// all Row-TTL and Column-TTL rows, WAL clears, and .cpart still holds
	// pre-expiration canaries (below 20% dirty ratio and before 72h).
	s2 := startScaleServerAt(t, dir, true, scaleCapNone{}, s1StopAt)
	controlled(t, s2.cl, "PAUSE BACKGROUND", true)
	s2.clk.stepToward(2*time.Hour, base.Add(90*time.Minute))
	procrunner.WaitWallClockAdvance(t, scaleWaitInterval)

	countRows := func(cl *client, tn, tbl string) int {
		t.Helper()
		req := &osmiav1.QueryRequest{Sql: "SELECT id FROM " + tbl}
		if tn != "" {
			req.Tenant = tenantKey(tn)
		}
		out, res := cl.query(t, req)
		if out.code != 0 {
			t.Fatalf("query %s (tenant=%q): %s", tbl, tn, out)
		}
		return len(res.GetRows())
	}
	countReplaced := func(cl *client, tn, tbl, token string) int {
		t.Helper()
		req := &osmiav1.QueryRequest{Sql: fmt.Sprintf("SELECT id FROM %s WHERE note = '%s' AND pad IS NULL AND blob IS NULL", tbl, token)}
		if tn != "" {
			req.Tenant = tenantKey(tn)
		}
		out, res := cl.query(t, req)
		if out.code != 0 {
			t.Fatalf("query replaced %s (tenant=%q): %s", tbl, tn, out)
		}
		return len(res.GetRows())
	}

	if got := countRows(s2.cl, tenant, "ttl_tn_row"); got != ttlColTableRows {
		t.Fatalf("ttl_tn_row expired while PAUSE BACKGROUND: rows=%d, want %d", got, ttlColTableRows)
	}
	if got := countRows(s2.cl, "", "ttl_gl_row"); got != ttlColTableRows {
		t.Fatalf("ttl_gl_row expired while PAUSE BACKGROUND: rows=%d, want %d", got, ttlColTableRows)
	}
	if got := countRows(s2.cl, "", "ttl_sh_row"); got != ttlSharedTableRows {
		t.Fatalf("ttl_sh_row expired while PAUSE BACKGROUND: rows=%d, want %d", got, ttlSharedTableRows)
	}
	if got := countReplaced(s2.cl, tenant, "ttl_tn_col", cs.tnReplace); got != 0 {
		t.Fatalf("ttl_tn_col replaced %d rows while PAUSE BACKGROUND, want 0", got)
	}
	if got := countReplaced(s2.cl, "", "ttl_gl_col", cs.glReplace); got != 0 {
		t.Fatalf("ttl_gl_col replaced %d rows while PAUSE BACKGROUND, want 0", got)
	}
	if got := countReplaced(s2.cl, "", "ttl_sh_col", cs.shReplace); got != 0 {
		t.Fatalf("ttl_sh_col replaced %d rows while PAUSE BACKGROUND, want 0", got)
	}

	controlled(t, s2.cl, "RESUME BACKGROUND", true)
	if !procrunner.Until(consumePatience, func() bool {
		return countRows(s2.cl, tenant, "ttl_tn_row") == ttlColTableRows-ttlExpiringPerTbl &&
			countRows(s2.cl, "", "ttl_gl_row") == ttlColTableRows-ttlExpiringPerTbl &&
			countRows(s2.cl, "", "ttl_sh_row") == ttlSharedTableRows-ttlExpiringPerTbl &&
			countReplaced(s2.cl, tenant, "ttl_tn_col", cs.tnReplace) == ttlExpiringPerTbl &&
			countReplaced(s2.cl, "", "ttl_gl_col", cs.glReplace) == ttlExpiringPerTbl &&
			countReplaced(s2.cl, "", "ttl_sh_col", cs.shReplace) == ttlExpiringPerTbl
	}) {
		t.Fatalf("tablettl did not finish expiring/replacing after RESUME BACKGROUND: row=(%d,%d,%d) col=(%d,%d,%d)",
			countRows(s2.cl, tenant, "ttl_tn_row"),
			countRows(s2.cl, "", "ttl_gl_row"),
			countRows(s2.cl, "", "ttl_sh_row"),
			countReplaced(s2.cl, tenant, "ttl_tn_col", cs.tnReplace),
			countReplaced(s2.cl, "", "ttl_gl_col", cs.glReplace),
			countReplaced(s2.cl, "", "ttl_sh_col", cs.shReplace),
		)
	}
	for _, tbl := range []string{"ttl_tn_row", "ttl_gl_row", "ttl_sh_row"} {
		if got := ttlMetricSum(t, s2.s, "osmia_table_ttl_deleted_rows_total", tbl); got != ttlExpiringPerTbl {
			t.Fatalf("%s osmia_table_ttl_deleted_rows_total = %v, want %d", tbl, got, ttlExpiringPerTbl)
		}
	}
	for _, tbl := range []string{"ttl_tn_col", "ttl_gl_col", "ttl_sh_col"} {
		if got := ttlClearedMetric(t, s2.s, tbl, "note"); got != ttlExpiringPerTbl {
			t.Fatalf("%s cleared(note) = %v, want %d", tbl, got, ttlExpiringPerTbl)
		}
		if got := ttlClearedMetric(t, s2.s, tbl, "pad"); got != 2 {
			t.Fatalf("%s cleared(pad) = %v, want 2", tbl, got)
		}
		if got := ttlClearedMetric(t, s2.s, tbl, "blob"); got != 2 {
			t.Fatalf("%s cleared(blob) = %v, want 2", tbl, got)
		}
	}

	// Advance 30m so the periodic checkpoint flushes memtables, truncates WAL,
	// and persists colbuild's MarkedAt stamps before restart.
	s2.clk.step(30 * time.Minute)
	allGoneBytes := toByteSlices(cs.allGone)
	if !procrunner.Until(processLimit, func() bool {
		return len(scanStorageRoots(t, dir, true, allGoneBytes, ".wal").hitFiles(rootWAL)) == 0
	}) {
		t.Fatalf("wal/ still holds expired/replaced canaries after checkpoint: %v", scanStorageRoots(t, dir, true, allGoneBytes, ".wal").hitFiles(rootWAL))
	}
	uptime += s2.clk.offset()
	s2StopAt := s2.clk.now
	s2.stopped(t)

	// Confirm .cpart and KV files still contain pre-expiration canaries at ~2h uptime.
	colGoneBytes := toByteSlices(cs.colGone)
	if got := scanStorageRoots(t, dir, false, colGoneBytes, ".cpart").foundMarkerCount(rootColumnar); got == 0 {
		t.Fatal("expected pre-expiration canaries to still exist in .cpart files at ~2h uptime (below 20% ratio and before 72h)")
	}
	if got := scanStorageRoots(t, dir, false, allGoneBytes, ".data", ".value").foundMarkerCount(rootKV); got == 0 {
		t.Fatal("expected pre-expiration canaries to still exist in shards/*/kv/ at ~2h uptime")
	}
	if got := scanStorageRoots(t, dir, false, toByteSlices(cs.shGone)).foundMarkerCount(rootRefKV); got == 0 {
		t.Logf("note: ref_kv merged away SHARED pre-expiration canaries early at ~2h uptime (checked pre-expiration presence before TTL)")
	}

	// Phase 3: Restart with a +200h wall-clock jump while stopped (> 168h wall
	// clock!). Verify stopped time is NOT counted as cumulative uptime.
	s3Start := s2StopAt.Add(200 * time.Hour)
	s3 := startScaleServerAt(t, dir, true, scaleCapNone{}, s3Start)
	s3.clk.step(10 * time.Minute)
	procrunner.WaitWallClockAdvance(t, scaleWaitInterval)
	if age := gauge(t, s3.s, "osmia_storage_unverified_oldest_age_seconds"); age >= (10 * time.Hour).Seconds() {
		t.Fatalf("stopped downtime counted as uptime: osmia_storage_unverified_oldest_age_seconds = %v", age)
	}
	if got := scanStorageRoots(t, dir, true, colGoneBytes, ".cpart").foundMarkerCount(rootColumnar); got == 0 {
		t.Fatal(".cpart canaries vanished after stopped wall-clock jump (> 168h wall clock, ~2h uptime)")
	}
	// Accumulate 30h more uptime, stop, and jump wall clock forward another +300h.
	s3.clk.step(30 * time.Hour)
	procrunner.WaitWallClockAdvance(t, scaleWaitInterval)
	uptime += s3.clk.offset()
	s3StopAt := s3.clk.now
	s3.stopped(t)

	if got := scanStorageRoots(t, dir, false, colGoneBytes, ".cpart").foundMarkerCount(rootColumnar); got == 0 {
		t.Fatalf(".cpart canaries vanished at cumulative uptime %s (< %s)", uptime, ttlMarkRewriteAge)
	}

	// Phase 4: Restart after +300h downtime, engage temporary DISK_FULL with
	// avail_bytes=128 across the 72h MarkRewriteAge boundary, verify rewrite
	// waits while disk is full, then clear DISK_FULL and verify .cpart erasure.
	s4Start := s3StopAt.Add(300 * time.Hour)
	s4 := startScaleServerAt(t, dir, true, scaleCapNone{}, s4Start)
	s4.clk.control(fmt.Sprintf(`{"op":"space","name":"disk_space","mode":"avail","avail_bytes":%d}`, ttlTinyAvailBytes))
	if !procrunner.Until(processLimit, func() bool {
		return gauge(t, s4.s, "osmia_disk_space_low") == 1
	}) {
		t.Fatal("osmia_disk_space_low did not reach 1 under avail_bytes=128")
	}

	target74h := 74 * time.Hour
	stepTo74 := target74h - uptime
	s4.clk.step(stepTo74)
	procrunner.WaitWallClockAdvance(t, scaleWaitInterval)
	if got := scanStorageRoots(t, dir, true, toByteSlices(cs.colRowGone), ".cpart").foundMarkerCount(rootColumnar); got == 0 {
		t.Fatalf("Row-TTL .cpart canaries vanished despite DISK_FULL avail_bytes=%d", ttlTinyAvailBytes)
	}
	if got := scanStorageRoots(t, dir, true, toByteSlices(cs.colColGone), ".cpart").foundMarkerCount(rootColumnar); got == 0 {
		t.Fatalf("Column-TTL .cpart canaries vanished despite DISK_FULL avail_bytes=%d", ttlTinyAvailBytes)
	}

	// Recover disk space: colbuild rewrites dirty .cpart files promptly after
	// its 1s RoomRetryInterval cooldown elapses.
	rewritesBefore := columnarStepBytes(t, s4.s, "rewrite")
	s4.clk.control(`{"op":"space","name":"disk_space","mode":"clear"}`)
	if !procrunner.Until(processLimit, func() bool {
		s4.clk.step(time.Second)
		return gauge(t, s4.s, "osmia_disk_free_bytes") >= gauge(t, s4.s, "osmia_disk_write_stop_bytes") &&
			gauge(t, s4.s, "osmia_disk_space_low") == 0
	}) {
		t.Fatalf("disk did not recover after clear: free=%v stop=%v low=%v",
			gauge(t, s4.s, "osmia_disk_free_bytes"),
			gauge(t, s4.s, "osmia_disk_write_stop_bytes"),
			gauge(t, s4.s, "osmia_disk_space_low"))
	}
	if !procrunner.Until(processLimit, func() bool {
		s4.clk.step(time.Second)
		return columnarStepBytes(t, s4.s, "rewrite") > rewritesBefore &&
			gauge(t, s4.s, "osmia_columnar_deleted_data_parts") == 0
	}) {
		t.Fatalf("colbuild did not rewrite dirty .cpart files after disk recovery: rewrite=%v (before=%v) parts=%v",
			columnarStepBytes(t, s4.s, "rewrite"), rewritesBefore, gauge(t, s4.s, "osmia_columnar_parts"))
	}
	// Advance 30m after rewrite completes so the periodic checkpoint flushes
	// and unlinks retired .cpart files.
	s4.clk.step(30 * time.Minute)
	if !procrunner.Until(processLimit, func() bool {
		if len(scanStorageRoots(t, dir, true, colGoneBytes, ".cpart").hitFiles(rootColumnar)) == 0 {
			return true
		}
		s4.clk.step(time.Second)
		return false
	}) {
		t.Fatalf(".cpart still holds expired/replaced canaries after disk recovery past 72h: uptime=%s parts=%v rewriteBytes=%v sealBytes=%v unverifiedAge=%v free=%v stop=%v low=%v hits=%v",
			uptime+s4.clk.offset(),
			gauge(t, s4.s, "osmia_columnar_parts"),
			columnarStepBytes(t, s4.s, "rewrite"),
			columnarStepBytes(t, s4.s, "seal"),
			gauge(t, s4.s, "osmia_storage_unverified_oldest_age_seconds"),
			gauge(t, s4.s, "osmia_disk_free_bytes"),
			gauge(t, s4.s, "osmia_disk_write_stop_bytes"),
			gauge(t, s4.s, "osmia_disk_space_low"),
			scanStorageRoots(t, dir, true, colGoneBytes, ".cpart").hitFiles(rootColumnar))
	}

	// Phase 5: Engage temporary DISK_FULL (avail_bytes=128) across KV's
	// 144h-160h old-version rewrite window, verify KV holds rewrites while
	// disk has no room, then recover disk space and finish complete erasure
	// strictly before 168h cumulative uptime.
	s4.clk.control(fmt.Sprintf(`{"op":"space","name":"disk_space","mode":"avail","avail_bytes":%d}`, ttlTinyAvailBytes))
	if !procrunner.Until(processLimit, func() bool {
		return gauge(t, s4.s, "osmia_disk_space_low") == 1
	}) {
		t.Fatal("osmia_disk_space_low did not reach 1 before KV 160h window")
	}
	target162h := 162 * time.Hour
	stepTo162 := target162h - (uptime + s4.clk.offset())
	s4.clk.step(stepTo162)
	procrunner.WaitWallClockAdvance(t, scaleWaitInterval)
	if age := gauge(t, s4.s, "osmia_storage_unverified_oldest_age_seconds"); age < oldVersionUrgentAge.Seconds() {
		t.Fatalf("expected KV urgent rewrite held under avail_bytes=%d, unverified_oldest_age_seconds = %v (< %v)",
			ttlTinyAvailBytes, age, oldVersionUrgentAge.Seconds())
	}
	if got := scanStorageRoots(t, dir, true, toByteSlices(cs.rowAllGone), ".data", ".value").foundMarkerCount(rootKV); got == 0 {
		t.Fatalf("Row-TTL KV canaries vanished before disk recovery at 162h under avail_bytes=%d", ttlTinyAvailBytes)
	}
	if got := scanStorageRoots(t, dir, true, toByteSlices(cs.colAllGone), ".data", ".value").foundMarkerCount(rootKV); got == 0 {
		t.Fatalf("Column-TTL KV canaries vanished before disk recovery at 162h under avail_bytes=%d", ttlTinyAvailBytes)
	}

	// Recover disk space with ~6h of cumulative uptime left before 168h.
	s4.clk.control(`{"op":"space","name":"disk_space","mode":"clear"}`)
	hardCap := s4.clk.t0.Add(ttlUptimeLimit - uptime - time.Minute)
	stepCap := s4.clk.t0.Add(ttlUptimeLimit - uptime - 5*time.Minute)
	deadline := s4.clk.t0.Add(ttlUptimeLimit - uptime)
	s4.clk.paceUntil(t, "all-file TTL physical erasure < 168h cumulative uptime", 15*time.Minute, stepCap, hardCap, deadline,
		func() bool {
			if gauge(t, s4.s, "osmia_disk_free_bytes") < gauge(t, s4.s, "osmia_disk_write_stop_bytes") {
				return false
			}
			if gauge(t, s4.s, "osmia_disk_space_low") != 0 {
				return false
			}
			if gauge(t, s4.s, "osmia_storage_unverified_oldest_age_seconds") >= oldVersionUrgentAge.Seconds() {
				return false
			}
			return len(scanAllDataDirFiles(t, dir, true, allGoneBytes).allHitFiles()) == 0
		},
		func() string {
			scan := scanAllDataDirFiles(t, dir, true, allGoneBytes)
			return fmt.Sprintf("uptime=%s spaceLow=%v unverifiedAge=%v hits=%v",
				uptime+s4.clk.offset(),
				gauge(t, s4.s, "osmia_disk_space_low"),
				gauge(t, s4.s, "osmia_storage_unverified_oldest_age_seconds"),
				scan.allHitFiles(),
			)
		},
	)

	// Confirm logical SQL state stayed exact across restarts and erasures.
	if got := countRows(s4.cl, tenant, "ttl_tn_row"); got != ttlColTableRows-ttlExpiringPerTbl {
		t.Fatalf("final ttl_tn_row count = %d, want %d", got, ttlColTableRows-ttlExpiringPerTbl)
	}
	if got := countRows(s4.cl, "", "ttl_gl_row"); got != ttlColTableRows-ttlExpiringPerTbl {
		t.Fatalf("final ttl_gl_row count = %d, want %d", got, ttlColTableRows-ttlExpiringPerTbl)
	}
	if got := countRows(s4.cl, "", "ttl_sh_row"); got != ttlSharedTableRows-ttlExpiringPerTbl {
		t.Fatalf("final ttl_sh_row count = %d, want %d", got, ttlSharedTableRows-ttlExpiringPerTbl)
	}
	if got := countReplaced(s4.cl, tenant, "ttl_tn_col", cs.tnReplace); got != ttlExpiringPerTbl {
		t.Fatalf("final ttl_tn_col replaced = %d, want %d", got, ttlExpiringPerTbl)
	}
	if got := countReplaced(s4.cl, "", "ttl_gl_col", cs.glReplace); got != ttlExpiringPerTbl {
		t.Fatalf("final ttl_gl_col replaced = %d, want %d", got, ttlExpiringPerTbl)
	}
	if got := countReplaced(s4.cl, "", "ttl_sh_col", cs.shReplace); got != ttlExpiringPerTbl {
		t.Fatalf("final ttl_sh_col replaced = %d, want %d", got, ttlExpiringPerTbl)
	}

	finalUptime := uptime + s4.clk.offset()
	s4.stopped(t)

	// Stopped recursive scan over EVERY file in dir (zero errors allowed).
	postGone := scanAllDataDirFiles(t, dir, false, allGoneBytes)
	if hits := postGone.allHitFiles(); len(hits) > 0 {
		t.Fatalf("Row-TTL or Column-TTL pre-expiration canary bytes survived after cumulative uptime %s in %v", finalUptime, hits)
	}

	// Positive controls on stopped dir confirm kept data and replacement tokens
	// survived intact in every relevant storage root.
	assertPostPresent := func(label string, root storageRoot, markers []string) {
		t.Helper()
		scan := scanAllDataDirFiles(t, dir, false, toByteSlices(markers))
		if got := scan.foundMarkerCount(root); got != len(markers) {
			t.Fatalf("post-erasure positive control %s found %d/%d markers in root %s", label, got, len(markers), root)
		}
	}
	assertPostPresent("kept_cpart", rootColumnar, cs.colKept)
	assertPostPresent("kept_kv", rootKV, cs.allKept)
	assertPostPresent("kept_ref_kv", rootRefKV, cs.shKept)
	assertPostPresent("replaced_cpart", rootColumnar, []string{cs.tnReplace, cs.glReplace})
	assertPostPresent("replaced_kv", rootKV, cs.replacedTokens)
	assertPostPresent("replaced_ref_kv", rootRefKV, []string{cs.shReplace})

	t.Logf("all-file scan ok: uptime=%s wallElapsed=%s files=%d bytes=%d",
		finalUptime, s4.clk.now.Sub(base), postGone.totalFiles, postGone.totalBytes)
}
