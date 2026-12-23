package conformance

import (
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/testkit/procrunner"
	"github.com/osmiadb/osmia/internal/testkit/s3fake"
)

func copyBackupDir(t *testing.T, src, dst string) {
	t.Helper()
	err := filepath.WalkDir(src, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, rerr := filepath.Rel(src, p)
		if rerr != nil {
			return rerr
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		b, rerr := os.ReadFile(p)
		if rerr != nil {
			return rerr
		}
		return os.WriteFile(target, b, 0o600)
	})
	if err != nil {
		t.Fatalf("copy backup dir %s -> %s: %v", src, dst, err)
	}
}

func decodeWatermarkTSafe(t *testing.T, rawEnv []byte) time.Time {
	t.Helper()
	if len(rawEnv) < 36 {
		t.Fatalf("watermark envelope too short: %d", len(rawEnv))
	}
	payload := rawEnv[32 : len(rawEnv)-4]
	var minHigh int64
	hasMin := false
	for len(payload) > 0 {
		tag, n := binary.Uvarint(payload)
		if n <= 0 {
			t.Fatalf("bad watermark varint tag")
		}
		payload = payload[n:]
		fieldNum, wireType := tag>>3, tag&0x7
		switch wireType {
		case 2:
			sz, m := binary.Uvarint(payload)
			if m <= 0 || int(sz) > len(payload)-m {
				t.Fatalf("bad watermark len field")
			}
			val := payload[m : m+int(sz)]
			payload = payload[m+int(sz):]
			if fieldNum != 3 {
				continue
			}
			var high int64
			for len(val) > 0 {
				ft, fn := binary.Uvarint(val)
				if fn <= 0 {
					t.Fatalf("bad shard watermark tag")
				}
				val = val[fn:]
				fnum, fwt := ft>>3, ft&0x7
				switch fwt {
				case 0:
					v, vn := binary.Uvarint(val)
					if vn <= 0 {
						t.Fatalf("bad shard watermark varint")
					}
					val = val[vn:]
					if fnum == 3 {
						high = int64(v)
					}
				case 2:
					l, ln := binary.Uvarint(val)
					if ln <= 0 || int(l) > len(val)-ln {
						t.Fatalf("bad shard watermark bytes")
					}
					val = val[ln+int(l):]
				default:
					t.Fatalf("unexpected wire type %d", fwt)
				}
			}
			if !hasMin || high < minHigh {
				minHigh = high
				hasMin = true
			}
		case 0:
			_, m := binary.Uvarint(payload)
			if m <= 0 {
				t.Fatalf("bad varint")
			}
			payload = payload[m:]
		default:
			t.Fatalf("unexpected watermark wire type %d", wireType)
		}
	}
	if !hasMin {
		t.Fatal("watermark contained no shard watermarks")
	}
	return time.Unix(0, minHigh).UTC()
}

func waitShippedPast(t *testing.T, bdir string, minTS time.Time) time.Time {
	t.Helper()
	var got time.Time
	eventually(t, "backup watermark advances past target", func() bool {
		b, err := os.ReadFile(filepath.Join(bdir, "watermarks", "single.pb"))
		if err != nil {
			return false
		}
		got = decodeWatermarkTSafe(t, b)
		return got.After(minTS)
	})
	return got
}

func encodeShardMap65Proto() []byte {
	const count = 65
	const buckets = 1024
	var out []byte
	// epoch = 1 (field 1, varint)
	out = append(out, 0x08, 0x01)
	var next uint64
	for i := range count {
		width := uint64(buckets / count)
		if i < buckets%count {
			width++
		}
		end := next + width
		shardID := fmt.Sprintf("shard_%d", i+1)
		var r []byte
		if next > 0 {
			r = append(r, 0x08)
			r = binary.AppendUvarint(r, next)
		}
		r = append(r, 0x10)
		r = binary.AppendUvarint(r, end)
		r = append(r, 0x1a)
		r = binary.AppendUvarint(r, uint64(len(shardID)))
		r = append(r, shardID...)
		// field 2 (ranges), length-delimited
		out = append(out, 0x12)
		out = binary.AppendUvarint(out, uint64(len(r)))
		out = append(out, r...)
		next = end
	}
	return out
}

func waitAllBasesPresent(t *testing.T, bdir string, wantShards int) {
	t.Helper()
	eventually(t, "initial base checkpoints for all shards", func() bool {
		files := collectBackupDirFiles(t, bdir)
		return countManifests(files) >= wantShards
	})
}

func querySingleString(t *testing.T, cl *client, sql string) string {
	t.Helper()
	rows := cl.queryNotRecorded(t, "", sql)
	if len(rows) != 1 || len(rows[0].GetValues()) != 1 {
		t.Fatalf("%s returned %+v, want 1 row x 1 col", sql, rows)
	}
	return rows[0].GetValues()[0].GetStringValue()
}

func queryCount(t *testing.T, cl *client, sql string) int64 {
	t.Helper()
	rows := cl.queryNotRecorded(t, "", sql)
	if len(rows) != 1 || len(rows[0].GetValues()) != 1 {
		t.Fatalf("%s returned %+v, want 1 row x 1 col", sql, rows)
	}
	return rows[0].GetValues()[0].GetInt64Value()
}

func TestRestorePointInTimeValidationAndQuiesce(t *testing.T) {
	parallel(t)

	bdir := t.TempDir()
	srcDir := t.TempDir()
	t0, err := time.Parse(time.RFC3339, clockStart)
	if err != nil {
		t.Fatal(err)
	}
	s, ask := startBackupServer(t, srcDir, "file://"+bdir, nil, nil, true)
	clk := &outboxClock{control: func(r string) { ask(r) }, ask: ask, t0: t0, now: t0}
	cl := newClient(t, s, entryGRPC)

	cl.execDDL(t, sqlStep("CREATE TABLE items (id INT64, body STRING, PRIMARY KEY (id))"))
	cl.batch(t, sqlStep("INSERT INTO items (id, body) VALUES (1, 'v1')"))
	waitAllBasesPresent(t, bdir, 10)
	clk.step(2 * time.Second)
	tAfterV1 := waitShippedPast(t, bdir, t0)

	clk.step(10 * time.Second)
	cl.batch(t,
		sqlStep("UPDATE items SET body = 'v2' WHERE id = 1"),
		sqlStep("INSERT INTO items (id, body) VALUES (2, 'v2')"),
	)
	clk.step(2 * time.Second)
	waitShippedPast(t, bdir, tAfterV1.Add(5*time.Second))

	clk.step(10 * time.Second)
	cl.batch(t, sqlStep("INSERT INTO items (id, body) VALUES (3, 'v3')"))
	clk.step(2 * time.Second)
	tSafe := waitShippedPast(t, bdir, tAfterV1.Add(15*time.Second))

	if code := s.stop(t); code != 0 {
		t.Fatalf("source server exit = %d, want 0", code)
	}

	// 1. CLI usage errors (exit code 3).
	for _, tc := range []struct {
		name string
		args []string
	}{
		{"malformed_to_time", []string{"restore", "--from", "file://" + bdir, "--to-time", "bad-time", "--data-dir", t.TempDir()}},
		{"reject_tenant", []string{"restore", "--from", "file://" + bdir, "--tenant", "t1", "--data-dir", t.TempDir()}},
		{"reject_fence_token", []string{"restore", "--from", "file://" + bdir, "--fence-token", "osmia_fence_x", "--data-dir", t.TempDir()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := runCLI(t, tc.args, nil, "")
			if r.code != 3 {
				t.Fatalf("exit = %d, want 3 (stderr=%q)", r.code, r.stderr)
			}
		})
	}

	// 2. Exact --to-time recovers v1 only.
	t.Run("exact_to_time", func(t *testing.T) {
		rdir := filepath.Join(t.TempDir(), "restored")
		r := runCLI(t, []string{"restore", "--from", "file://" + bdir, "--to-time", tAfterV1.Format(time.RFC3339Nano), "--data-dir", rdir}, nil, "")
		if r.code != 0 {
			t.Fatalf("restore exit = %d, stderr = %q", r.code, r.stderr)
		}
		rs, _ := startBackupServer(t, rdir, "file://"+t.TempDir(), nil, nil, false)
		rcl := newClient(t, rs, entryGRPC)
		if got := queryCount(t, rcl, "SELECT count(*) FROM items"); got != 1 {
			t.Fatalf("count = %d, want 1", got)
		}
		if got := querySingleString(t, rcl, "SELECT body FROM items WHERE id = 1"); got != "v1" {
			t.Fatalf("body = %q, want v1", got)
		}
		if code := rs.stop(t); code != 0 {
			t.Fatalf("restored server exit = %d, want 0", code)
		}
	})

	// 3. Omitted --to-time recovers <= T_safe (all 3 rows, row 1 = v2).
	t.Run("omitted_to_time", func(t *testing.T) {
		rdir := filepath.Join(t.TempDir(), "restored")
		r := runCLI(t, []string{"restore", "--from", "file://" + bdir, "--data-dir", rdir}, nil, "")
		if r.code != 0 {
			t.Fatalf("restore exit = %d, stderr = %q", r.code, r.stderr)
		}
		rs, _ := startBackupServer(t, rdir, "file://"+t.TempDir(), nil, nil, false)
		rcl := newClient(t, rs, entryGRPC)
		if got := queryCount(t, rcl, "SELECT count(*) FROM items"); got != 3 {
			t.Fatalf("count = %d, want 3", got)
		}
		if got := querySingleString(t, rcl, "SELECT body FROM items WHERE id = 1"); got != "v2" {
			t.Fatalf("body = %q, want v2", got)
		}
		if code := rs.stop(t); code != 0 {
			t.Fatalf("restored server exit = %d, want 0", code)
		}
	})

	// 4. T == T_safe rejected with exit 1, requested time + [T_min, T_safe), and zero bootable data.
	t.Run("reject_t_safe", func(t *testing.T) {
		parent := t.TempDir()
		rdir := filepath.Join(parent, "restored")
		reqStr := tSafe.UTC().Format(time.RFC3339Nano)
		r := runCLI(t, []string{"restore", "--from", "file://" + bdir, "--to-time", reqStr, "--data-dir", rdir}, nil, "")
		if r.code != 1 {
			t.Fatalf("exit = %d, want 1 (stderr=%q)", r.code, r.stderr)
		}
		rangeRe := regexp.MustCompile(`\[[0-9T:.+-]+Z, ` + regexp.QuoteMeta(reqStr) + `\)`)
		if !strings.Contains(r.stderr, reqStr) || !rangeRe.MatchString(r.stderr) {
			t.Fatalf("stderr = %q, want requested time %s and [T_min, %s) range", r.stderr, reqStr, reqStr)
		}
		if entries, err := os.ReadDir(parent); err != nil || len(entries) != 0 {
			t.Fatalf("parent leftover = %v, err = %v", entries, err)
		}
	})

	// 5. Non-empty --data-dir rejected with exit 1 preserving existing file.
	t.Run("reject_non_empty_datadir", func(t *testing.T) {
		busy := t.TempDir()
		keep := filepath.Join(busy, "keep")
		if err := os.WriteFile(keep, []byte("stay"), 0o600); err != nil {
			t.Fatal(err)
		}
		r := runCLI(t, []string{"restore", "--from", "file://" + bdir, "--data-dir", busy}, nil, "")
		if r.code != 1 {
			t.Fatalf("exit = %d, want 1 (stderr=%q)", r.code, r.stderr)
		}
		if b, err := os.ReadFile(keep); err != nil || string(b) != "stay" {
			t.Fatalf("existing file altered: %q %v", b, err)
		}
	})

	// 6. Mixed DatabaseIDs rejected with exit 1 listing both IDs and window range.
	t.Run("reject_mixed_database_ids", func(t *testing.T) {
		mixed := t.TempDir()
		copyBackupDir(t, bdir, mixed)
		origMarker, err := os.ReadFile(filepath.Join(bdir, "marker"))
		if err != nil || len(origMarker) < 28 {
			t.Fatalf("read source marker: len=%d err=%v", len(origMarker), err)
		}
		mb := origMarker[12:28]
		srcDBID := fmt.Sprintf("%02x%02x%02x%02x-%02x%02x-%02x%02x-%02x%02x-%02x%02x%02x%02x%02x%02x",
			mb[0], mb[1], mb[2], mb[3], mb[4], mb[5], mb[6], mb[7],
			mb[8], mb[9], mb[10], mb[11], mb[12], mb[13], mb[14], mb[15])
		fid := foreignID()
		foreignWM := encodeTestMarkerEnvelope(fid, t0.UnixNano())
		if err := os.WriteFile(filepath.Join(mixed, "marker"), foreignWM, 0o600); err != nil {
			t.Fatal(err)
		}
		r := runCLI(t, []string{"restore", "--from", "file://" + mixed, "--data-dir", filepath.Join(t.TempDir(), "out")}, nil, "")
		if r.code != 1 {
			t.Fatalf("exit = %d, want 1 (stderr=%q)", r.code, r.stderr)
		}
		srcRangeRe := regexp.MustCompile(regexp.QuoteMeta(srcDBID) + ` \[[0-9T:.+-]+Z, ` + regexp.QuoteMeta(tSafe.UTC().Format(time.RFC3339Nano)) + `\)`)
		if !srcRangeRe.MatchString(r.stderr) {
			t.Fatalf("stderr = %q, want source DB ID %s with [T_min, %s)", r.stderr, srcDBID, tSafe.UTC().Format(time.RFC3339Nano))
		}
		if !strings.Contains(r.stderr, "11000000-0000-4000-8000-000000000099") {
			t.Fatalf("stderr missing foreign DB ID: %q", r.stderr)
		}
	})

	// 7. Missing WAL segment (LSN gap) rejected with exit 1.
	t.Run("reject_missing_wal_segment", func(t *testing.T) {
		gapped := t.TempDir()
		copyBackupDir(t, bdir, gapped)
		walFiles, err := filepath.Glob(filepath.Join(gapped, "shards", "global", "wal", "*.wal"))
		if err != nil || len(walFiles) == 0 {
			t.Fatalf("expected global WAL files, got %v (err=%v)", walFiles, err)
		}
		slices.Sort(walFiles)
		if err := os.Remove(walFiles[len(walFiles)-1]); err != nil {
			t.Fatal(err)
		}
		r := runCLI(t, []string{"restore", "--from", "file://" + gapped, "--data-dir", filepath.Join(t.TempDir(), "out")}, nil, "")
		if r.code != 1 || !strings.Contains(r.stderr, "LSN") {
			t.Fatalf("exit = %d stderr = %q, want exit 1 naming LSN gap", r.code, r.stderr)
		}
	})

	// 8. CRC-32C corruption rejected with exit 1 naming file and byte offset.
	t.Run("reject_crc_corruption", func(t *testing.T) {
		corrupt := t.TempDir()
		copyBackupDir(t, bdir, corrupt)
		walFiles, err := filepath.Glob(filepath.Join(corrupt, "shards", "global", "wal", "*.wal"))
		if err != nil || len(walFiles) == 0 {
			t.Fatalf("expected global WAL files, got %v (err=%v)", walFiles, err)
		}
		slices.Sort(walFiles)
		latest := walFiles[len(walFiles)-1]
		data, err := os.ReadFile(latest)
		if err != nil {
			t.Fatal(err)
		}
		data[32] ^= 0x55
		if err := os.WriteFile(latest, data, 0o600); err != nil {
			t.Fatal(err)
		}
		r := runCLI(t, []string{"restore", "--from", "file://" + corrupt, "--data-dir", filepath.Join(t.TempDir(), "out")}, nil, "")
		if r.code != 1 || !strings.Contains(r.stderr, "byte offset") {
			t.Fatalf("exit = %d stderr = %q, want exit 1 naming file and byte offset", r.code, r.stderr)
		}
	})

	// 9. restore --quiesce boots paused and accepts explicit writes (post-fixup commitlog.Seed).
	t.Run("restore_quiesce_boot_and_commit", func(t *testing.T) {
		rdir := filepath.Join(t.TempDir(), "restored")
		r := runCLI(t, []string{"restore", "--from", "file://" + bdir, "--quiesce", "--data-dir", rdir}, nil, "")
		if r.code != 0 {
			t.Fatalf("restore --quiesce exit = %d, stderr = %q", r.code, r.stderr)
		}
		rs, _ := startBackupServer(t, rdir, "file://"+t.TempDir(), nil, nil, false)
		rcl := newClient(t, rs, entryGRPC)
		waitServerBackgroundPaused(t, rs, rcl, true)
		rcl.batch(t, sqlStep("INSERT INTO items (id, body) VALUES (4, 'after-quiesce')"))
		if got := querySingleString(t, rcl, "SELECT body FROM items WHERE id = 4"); got != "after-quiesce" {
			t.Fatalf("post-boot write read = %q, want after-quiesce", got)
		}
		controlled(t, rcl, "RESUME BACKGROUND", true)
		waitServerBackgroundPaused(t, rs, rcl, false)
		if code := rs.stop(t); code != 0 {
			t.Fatalf("quiesced server exit = %d, want 0", code)
		}
	})

	// 10. Original backup destination refuses boot of restored DB (different DB ID, exit 3).
	t.Run("restored_db_refuses_original_backup_url", func(t *testing.T) {
		rdir := filepath.Join(t.TempDir(), "restored")
		r := runCLI(t, []string{"restore", "--from", "file://" + bdir, "--data-dir", rdir}, nil, "")
		if r.code != 0 {
			t.Fatalf("restore exit = %d, stderr = %q", r.code, r.stderr)
		}
		p := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", rdir, "--backup-url", "file://" + bdir}, nil)
		if code := p.wait(t); code != 3 {
			t.Fatalf("exit with reused backup-url = %d, want 3", code)
		}
	})
}

func TestRestore65Shards(t *testing.T) {
	parallel(t)

	bdir := t.TempDir()
	srcDir := t.TempDir()
	t0, err := time.Parse(time.RFC3339, clockStart)
	if err != nil {
		t.Fatal(err)
	}
	smBytes := encodeShardMap65Proto()
	env := []string{"OSMIA_TEST_INITIAL_SHARD_MAP=" + base64.StdEncoding.EncodeToString(smBytes)}
	s, ask := startBackupServer(t, srcDir, "file://"+bdir, nil, env, true)
	clk := &outboxClock{control: func(r string) { ask(r) }, ask: ask, t0: t0, now: t0}
	cl := newClient(t, s, entryGRPC)

	cl.execDDL(t,
		sqlStep(createTKString),
		sqlStep("CREATE TABLE items (id INT64, ws tk_string, body STRING, PRIMARY KEY (id)) TENANT KEY (ws)"),
	)
	// Write across many distinct tenants so multiple shards (including high shard IDs) receive entries.
	const tenantCount = 128
	for i := range tenantCount {
		tn := fmt.Sprintf("tn-%03d", i)
		cl.batchIn(t, tn, sqlStep("INSERT INTO items (id, body) VALUES ($p1, $p2)", int64Value(int64(i)), stringValue("val-"+tn)))
	}
	waitAllBasesPresent(t, bdir, 67)
	clk.step(2 * time.Second)
	tSafe := waitShippedPast(t, bdir, t0.Add(time.Second))
	t.Logf("65-shard backup tSafe=%s", tSafe.Format(time.RFC3339Nano))
	if code := s.stop(t); code != 0 {
		t.Fatalf("65-shard source exit = %d, want 0", code)
	}

	rdir := filepath.Join(t.TempDir(), "restored65")
	r := runCLI(t, []string{"restore", "--from", "file://" + bdir, "--data-dir", rdir}, nil, "")
	if r.code != 0 {
		t.Fatalf("restore 65 shards exit = %d, stderr = %q", r.code, r.stderr)
	}
	if !strings.Contains(r.stdout, "67 shards") {
		t.Fatalf("restore stdout = %q, want 67 shards", r.stdout)
	}

	// Boot restored 65-shard DB with zero special env vars and verify read + write across shards.
	rs, _ := startBackupServer(t, rdir, "file://"+t.TempDir(), nil, nil, false)
	rcl := newClient(t, rs, entryGRPC)
	for i := range tenantCount {
		tn := fmt.Sprintf("tn-%03d", i)
		rows := rcl.queryNotRecorded(t, tn, fmt.Sprintf("SELECT body FROM items WHERE id = %d", i))
		if len(rows) != 1 || rows[0].GetValues()[0].GetStringValue() != "val-"+tn {
			t.Fatalf("tenant %s read = %+v, want val-%s", tn, rows, tn)
		}
		rcl.batchIn(t, tn, sqlStep("INSERT INTO items (id, body) VALUES ($p1, $p2)", int64Value(int64(1000+i)), stringValue("after-"+tn)))
	}
	if code := rs.stop(t); code != 0 {
		t.Fatalf("65-shard restored server exit = %d, want 0", code)
	}
}

func TestRestoreScheduleAndConsumerRecovery(t *testing.T) {
	parallel(t)

	bdir := t.TempDir()
	srcDir := t.TempDir()
	t0, err := time.Parse(time.RFC3339, clockStart)
	if err != nil {
		t.Fatal(err)
	}
	s, ask := startBackupServer(t, srcDir, "file://"+bdir, nil, nil, true)
	clk := &outboxClock{control: func(r string) { ask(r) }, ask: ask, t0: t0, now: t0}
	cl := newClient(t, s, entryGRPC)

	cl.execDDL(t,
		sqlStep("CREATE STREAM ev_s (body STRING)"),
		sqlStep("CREATE CONSUMER c_paused ON ev_s"),
		sqlStep("CREATE SCHEDULE sc_active WITH (cron = '* * * * *')"),
		sqlStep("CREATE SCHEDULE sc_paused WITH (cron = '* * * * *')"),
	)
	controlled(t, cl, "PAUSE CONSUMER c_paused", true)
	controlled(t, cl, "PAUSE SCHEDULE sc_paused", true)
	waitAllBasesPresent(t, bdir, 10)
	clk.step(2 * time.Second)
	waitShippedPast(t, bdir, t0)
	if code := s.stop(t); code != 0 {
		t.Fatalf("source server exit = %d, want 0", code)
	}

	rdir := filepath.Join(t.TempDir(), "restored")
	r := runCLI(t, []string{"restore", "--from", "file://" + bdir, "--data-dir", rdir}, nil, "")
	if r.code != 0 {
		t.Fatalf("restore exit = %d, stderr = %q", r.code, r.stderr)
	}

	checkPaused := func(c *client) {
		t.Helper()
		if got := querySingleString(t, c, "SELECT state FROM system.consumer_stats WHERE consumer_name = 'c_paused'"); got != "PAUSED" {
			t.Fatalf("c_paused state = %q, want PAUSED", got)
		}
		if got := querySingleString(t, c, "SELECT state FROM system.schedule_stats WHERE schedule_name = 'sc_paused'"); got != "PAUSED" {
			t.Fatalf("sc_paused state = %q, want PAUSED", got)
		}
	}

	rs, rask := startBackupServer(t, rdir, "file://"+t.TempDir(), nil, nil, true)
	rclk := &outboxClock{control: func(req string) { rask(req) }, ask: rask, t0: t0, now: t0}
	rcl := newClient(t, rs, entryGRPC)
	checkPaused(rcl)

	// Advance past 1 minute schedule interval: sc_active fires, sc_paused does not.
	rclk.step(90 * time.Second)
	eventually(t, "active schedule fires after restore", func() bool {
		return rcl.scheduleStat(t, "sc_active", "pending_count")[0].GetUint64Value() >= 1
	})
	if got := rcl.scheduleStat(t, "sc_paused", "pending_count")[0].GetUint64Value(); got != 0 {
		t.Fatalf("sc_paused pending_count = %d after restore, want 0", got)
	}
	if code := rs.stop(t); code != 0 {
		t.Fatalf("restored server exit = %d, want 0", code)
	}

	// Restart again and confirm pause states survive restart.
	rs2, _ := startBackupServer(t, rdir, "file://"+t.TempDir(), nil, nil, false)
	rcl2 := newClient(t, rs2, entryGRPC)
	checkPaused(rcl2)
	if code := rs2.stop(t); code != 0 {
		t.Fatalf("restarted restored server exit = %d, want 0", code)
	}
}

func TestBackupErasurePreDeleteRestore(t *testing.T) {
	parallel(t)

	for _, kind := range []string{"file", "s3"} {
		t.Run(kind, func(t *testing.T) {
			var (
				srv            *s3fake.Server
				bdir           string
				backupURL      string
				env            []string
				listAll        func() map[string][]byte
				listAllWithTmp func() map[string][]byte
			)
			if kind == "file" {
				bdir = t.TempDir()
				backupURL = "file://" + bdir
				listAll = func() map[string][]byte { return collectBackupDirFiles(t, bdir) }
				listAllWithTmp = func() map[string][]byte { return collectBackupDirFilesIncludingTmp(t, bdir) }
			} else {
				srv = s3fake.New(s3fake.Options{Bucket: "m30-pre-del", ConditionalMode: s3fake.Conditional412})
				defer srv.Close()
				backupURL = "s3://m30-pre-del/p"
				env = s3Env(srv, false)
				listAll = func() map[string][]byte { return collectS3BackupFiles(srv, "p/") }
				listAllWithTmp = listAll
			}

			t0, err := time.Parse(time.RFC3339, clockStart)
			if err != nil {
				t.Fatal(err)
			}
			s, ask := startBackupServer(t, t.TempDir(), backupURL, []string{"--backup-retention", backupRetentionTest}, env, true)
			clk := &outboxClock{control: func(req string) { ask(req) }, ask: ask, t0: t0, now: t0}
			cl := newClient(t, s, entryGRPC)

			rnd := rand.New(rand.NewPCG(30, 2146))
			rowCanary := "CANARY-PRE-ROW-" + randomLetters(rnd, 24)
			rangeCanary := "CANARY-PRE-RNG-" + randomLetters(rnd, 24)

			cl.execDDL(t,
				sqlStep("CREATE TABLE t_row (id INT64, body STRING, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE t_range (id INT64, body STRING, PRIMARY KEY (id))"),
			)
			cl.batch(t,
				sqlStep("INSERT INTO t_row (id, body) VALUES (1, $p1)", stringValue(rowCanary)),
				sqlStep("INSERT INTO t_range (id, body) VALUES (1, $p1)", stringValue(rangeCanary)),
			)
			eventually(t, "backup captures pre-delete canaries", func() bool {
				files := listAll()
				return countManifests(files) >= 10 &&
					len(findByteMarkers(files, [][]byte{[]byte(rowCanary)})) > 0 &&
					len(findByteMarkers(files, [][]byte{[]byte(rangeCanary)})) > 0
			})
			clk.step(2 * time.Second)
			tPreDelete := clk.now
			clk.step(2 * time.Second)
			if kind == "file" {
				waitShippedPast(t, bdir, tPreDelete)
			} else {
				eventually(t, "s3 watermark advances past pre-delete", func() bool {
					raw, ok := srv.RawObject("p/watermarks/single.pb")
					return ok && decodeWatermarkTSafe(t, raw).After(tPreDelete)
				})
			}

			// Delete single row and drop range table.
			cl.batch(t, sqlStep("DELETE FROM t_row WHERE id = 1"))
			cl.execDDL(t, sqlStep("DROP TABLE t_range"))
			clk.step(2 * time.Second)
			if kind == "file" {
				waitShippedPast(t, bdir, tPreDelete.Add(3*time.Second))
			} else {
				eventually(t, "s3 watermark advances past delete", func() bool {
					raw, ok := srv.RawObject("p/watermarks/single.pb")
					return ok && decodeWatermarkTSafe(t, raw).After(tPreDelete.Add(3*time.Second))
				})
			}

			// While inside retention: restore --to-time <before-delete> recovers both canaries.
			preDir := filepath.Join(t.TempDir(), "pre")
			r := runCLI(t, []string{"restore", "--from", backupURL, "--to-time", tPreDelete.Format(time.RFC3339Nano), "--data-dir", preDir}, env, "")
			if r.code != 0 {
				t.Fatalf("pre-delete restore exit = %d, stderr = %q", r.code, r.stderr)
			}
			rs, _ := startBackupServer(t, preDir, "file://"+t.TempDir(), nil, nil, false)
			rcl := newClient(t, rs, entryGRPC)
			if got := querySingleString(t, rcl, "SELECT body FROM t_row WHERE id = 1"); got != rowCanary {
				t.Fatalf("recovered t_row = %q, want %q", got, rowCanary)
			}
			if got := querySingleString(t, rcl, "SELECT body FROM t_range WHERE id = 1"); got != rangeCanary {
				t.Fatalf("recovered t_range = %q, want %q", got, rangeCanary)
			}
			if code := rs.stop(t); code != 0 {
				t.Fatalf("pre-delete restored server exit = %d, want 0", code)
			}

			// Advance past range erasure (retention + 8d = 216h) and single-row erasure (retention + 14d = 360h).
			target25 := clk.t0.Add(25 * time.Hour)
			if !procrunner.Until(processLimit, func() bool {
				if len(findByteMarkers(collectOutboxScanFiles(t, s.dataDir), [][]byte{[]byte(rangeCanary)})) == 0 {
					return true
				}
				if clk.now.Before(target25) {
					clk.stepToward(15*time.Minute, target25)
				} else {
					clk.step(time.Second)
				}
				procrunner.WaitWallClockAdvance(t, 200*time.Millisecond)
				return false
			}) {
				files := collectOutboxScanFiles(t, s.dataDir)
				families := endpointsScrape(t, s)
				t.Fatalf("range canary still present locally at offset=%s: hits=%v cp_pending=%v backup_lag=%v backup_pending=%v deletedFiles=%v wbRangeDel=%v l0=%v sfiles=%v pinned=%v unverifiedAge=%v",
					clk.offset(),
					findByteMarkers(files, [][]byte{[]byte(rangeCanary)}),
					gauge(t, s, "osmia_checkpoint_pending_wal_bytes"),
					gauge(t, s, "osmia_backup_lag_seconds"),
					gauge(t, s, "osmia_backup_pending_wal_bytes"),
					gauge(t, s, "osmia_storage_deleted_data_files"),
					gauge(t, s, "osmia_storage_write_buffer_range_deletions"),
					consumerSeries(families, "osmia_storage_level0_runs", nil),
					consumerSeries(families, "osmia_storage_files", nil),
					consumerSeries(families, "osmia_storage_pinned_bytes", nil),
					gauge(t, s, "osmia_storage_unverified_oldest_age_seconds"),
				)
			}
			beforeRangeBase := latestShardManifests(listAll())
			clk.step(clk.t0.Add(181 * time.Hour).Sub(clk.now))
			eventually(t, "base cut after range erasure", func() bool {
				return allShardsAdvanced(beforeRangeBase, latestShardManifests(listAll()))
			})
			clk.step(clk.t0.Add(216 * time.Hour).Sub(clk.now))
			eventually(t, "range canary absent within retention + 8d", func() bool {
				return len(findByteMarkers(listAllWithTmp(), [][]byte{[]byte(rangeCanary)})) == 0
			})

			beforeRowBase := latestShardManifests(listAll())
			clk.step(clk.t0.Add(337 * time.Hour).Sub(clk.now))
			eventually(t, "base cut after row erasure", func() bool {
				return allShardsAdvanced(beforeRowBase, latestShardManifests(listAll()))
			})
			clk.step(clk.t0.Add(360 * time.Hour).Sub(clk.now))
			eventually(t, "row canary absent within retention + 14d", func() bool {
				return len(findByteMarkers(listAllWithTmp(), [][]byte{[]byte(rowCanary)})) == 0
			})

			// Post-bound: pre-delete timestamp is outside [T_min, T_safe) and fails exit 1.
			postDir := filepath.Join(t.TempDir(), "post")
			preStr := tPreDelete.UTC().Format(time.RFC3339Nano)
			pr := runCLI(t, []string{"restore", "--from", backupURL, "--to-time", preStr, "--data-dir", postDir}, env, "")
			if pr.code != 1 {
				t.Fatalf("post-bound restore exit = %d, want 1 (stderr=%q)", pr.code, pr.stderr)
			}
			postRangeRe := regexp.MustCompile(`\[[0-9T:.+-]+Z, [0-9T:.+-]+Z\)`)
			if !strings.Contains(pr.stderr, preStr) || !postRangeRe.MatchString(pr.stderr) {
				t.Fatalf("post-bound stderr = %q, want requested time %s and [T_min, T_safe) range", pr.stderr, preStr)
			}
			if _, serr := os.Stat(postDir); serr == nil {
				t.Fatalf("post-bound failed restore created %s", postDir)
			}
			// Post-GC restore without --to-time succeeds and reflects deleted rows.
			postOKDir := filepath.Join(t.TempDir(), "post-ok")
			okr := runCLI(t, []string{"restore", "--from", backupURL, "--data-dir", postOKDir}, env, "")
			if okr.code != 0 {
				t.Fatalf("post-GC restore without --to-time exit = %d, stderr = %q", okr.code, okr.stderr)
			}
			oks, _ := startBackupServer(t, postOKDir, "file://"+t.TempDir(), nil, nil, false)
			okcl := newClient(t, oks, entryGRPC)
			if got := queryCount(t, okcl, "SELECT count(*) FROM t_row"); got != 0 {
				t.Fatalf("post-GC restored t_row count = %d, want 0", got)
			}
			if code := oks.stop(t); code != 0 {
				t.Fatalf("post-GC restored server exit = %d, want 0", code)
			}
			if code := s.stop(t); code != 0 {
				t.Fatalf("source server exit = %d, want 0", code)
			}
		})
	}
}
