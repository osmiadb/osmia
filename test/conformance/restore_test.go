package conformance

import (
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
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
		if d.Name() == "LOCK" && filepath.Dir(rel) == "." {
			return nil
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		b, rerr := os.ReadFile(p)
		if errors.Is(rerr, fs.ErrNotExist) {
			return nil
		}
		if rerr != nil {
			return rerr
		}
		return os.WriteFile(target, b, 0o600)
	})
	if err != nil {
		t.Fatalf("copy backup dir %s -> %s: %v", src, dst, err)
	}
}

func queryNullableTimestamp(t *testing.T, cl *client, col string) (time.Time, bool) {
	t.Helper()
	rows := cl.queryNotRecorded(t, "", "SELECT "+col+" FROM system.server")
	if len(rows) != 1 || len(rows[0].GetValues()) != 1 {
		t.Fatalf("SELECT %s FROM system.server returned %+v, want 1 row x 1 col", col, rows)
	}
	ts := rows[0].GetValues()[0].GetTimestampValue()
	if ts == nil {
		return time.Time{}, false
	}
	return ts.AsTime().UTC(), true
}

func queryNullableString(t *testing.T, cl *client, col string) (string, bool) {
	t.Helper()
	rows := cl.queryNotRecorded(t, "", "SELECT "+col+" FROM system.server")
	if len(rows) != 1 || len(rows[0].GetValues()) != 1 {
		t.Fatalf("SELECT %s FROM system.server returned %+v, want 1 row x 1 col", col, rows)
	}
	v := rows[0].GetValues()[0]
	if _, isNull := v.GetKind().(*osmiav1.Value_Null); isNull {
		return "", false
	}
	return v.GetStringValue(), true
}

func waitBackupReady(t *testing.T, cl *client) (time.Time, time.Time) {
	t.Helper()
	var from, to time.Time
	eventually(t, "backup restorable window becomes non-NULL", func() bool {
		f, fok := queryNullableTimestamp(t, cl, "backup_restorable_from")
		r, rok := queryNullableTimestamp(t, cl, "backup_restorable_to")
		if !fok || !rok {
			return false
		}
		from, to = f, r
		return true
	})
	return from, to
}

func waitRestorablePast(t *testing.T, cl *client, minTS time.Time) time.Time {
	t.Helper()
	var got time.Time
	eventually(t, "backup_restorable_to advances past target", func() bool {
		ts, ok := queryNullableTimestamp(t, cl, "backup_restorable_to")
		if !ok {
			return false
		}
		got = ts
		return got.After(minTS)
	})
	return got
}

// stepUntilErased advances clk until no backup object holds any of canaries,
// and fails t when one still does at deadline. The clock moves only after the
// server has finished the work of the previous step, so that a slow machine
// cannot use up the time to the deadline before the server acts in it.
func stepUntilErased(t *testing.T, cl *client, clk *outboxClock, deadline time.Time, canaries [][]byte, list func() map[string][]byte) {
	t.Helper()
	const fine = 48 * time.Hour
	for {
		waitRestorablePast(t, cl, clk.now.Add(-time.Second))
		var prev []string
		lastChange := clock.Monotonic()
		eventually(t, "backup destination settles", func() bool {
			cur := slices.Sorted(maps.Keys(list()))
			if !slices.Equal(cur, prev) {
				prev, lastChange = cur, clock.Monotonic()
				return false
			}
			return clock.Monotonic().Sub(lastChange) >= 200*time.Millisecond
		})
		hits := findByteMarkers(list(), canaries)
		if len(hits) == 0 {
			return
		}
		if !clk.now.Before(deadline) {
			t.Fatalf("canary still present at offset=%s: %v", clk.offset(), hits)
		}
		if far := deadline.Add(-fine); clk.now.Before(far) {
			clk.stepToward(12*time.Hour, far)
		} else {
			clk.stepToward(4*time.Hour, deadline)
		}
	}
}

var missingWALRange = regexp.MustCompile(`is missing WAL LSN range \[[1-9][0-9]*, [1-9][0-9]*\]`)

func findBackupKeys(root string, match func(rel string) bool) []string {
	var out []string
	_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		rel, rerr := filepath.Rel(root, p)
		if rerr != nil {
			return nil
		}
		rel = filepath.ToSlash(rel)
		if strings.HasPrefix(rel, ".tmp/") {
			return nil
		}
		if match(rel) {
			out = append(out, p)
		}
		return nil
	})
	slices.Sort(out)
	return out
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
	waitBackupReady(t, cl)
	clk.step(2 * time.Second)
	cl.batch(t, sqlStep("INSERT INTO items (id, body) VALUES (1, 'v1')"))
	afterV1 := clk.now
	clk.step(time.Minute + 2*time.Second)
	tAfterV1 := waitRestorablePast(t, cl, afterV1.Add(time.Minute))

	clk.step(10 * time.Second)
	cl.batch(t,
		sqlStep("UPDATE items SET body = 'v2' WHERE id = 1"),
		sqlStep("INSERT INTO items (id, body) VALUES (2, 'v2')"),
	)
	afterV2 := clk.now
	clk.step(time.Minute + 2*time.Second)
	waitRestorablePast(t, cl, afterV2.Add(time.Minute))

	clk.step(10 * time.Second)
	cl.batch(t, sqlStep("INSERT INTO items (id, body) VALUES (3, 'v3')"))
	afterV3 := clk.now
	clk.step(time.Minute + 2*time.Second)
	tSafe := waitRestorablePast(t, cl, afterV3.Add(time.Minute))
	srcDBID := querySingleString(t, cl, "SELECT database_id FROM system.server")

	if code := s.stop(t); code != 0 {
		t.Fatalf("source server exit = %d, want 0", code)
	}

	// 1. CLI usage errors (exit code 3).
	for _, tc := range []struct {
		name string
		args []string
	}{
		{"malformed_to_time", []string{"restore", "--from", "file://" + bdir, "--to-time", "bad-time", "--data-dir", t.TempDir()}},
		{"reject_quiesce", []string{"restore", "--from", "file://" + bdir, "--quiesce", "--data-dir", t.TempDir()}},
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

	// 4. T == T_safe is inclusive and restores cleanly; T_safe + 1us is rejected
	// with exit 1, requested time + [T_min, T_safe], and zero bootable data.
	t.Run("exact_t_safe_inclusive", func(t *testing.T) {
		rdir := filepath.Join(t.TempDir(), "restored")
		r := runCLI(t, []string{"restore", "--from", "file://" + bdir, "--to-time", tSafe.UTC().Format(time.RFC3339Nano), "--data-dir", rdir}, nil, "")
		if r.code != 0 {
			t.Fatalf("restore at exact T_safe exit = %d, stderr = %q", r.code, r.stderr)
		}
		rs, _ := startBackupServer(t, rdir, "file://"+t.TempDir(), nil, nil, false)
		rcl := newClient(t, rs, entryGRPC)
		if got := queryCount(t, rcl, "SELECT count(*) FROM items"); got != 3 {
			t.Fatalf("count = %d, want 3", got)
		}
		if code := rs.stop(t); code != 0 {
			t.Fatalf("restored server exit = %d, want 0", code)
		}
	})

	t.Run("reject_after_t_safe", func(t *testing.T) {
		rangeRe := regexp.MustCompile(`\[[0-9T:.+-]+Z, ([0-9T:.+-]+Z)\]`)

		// Clean SIGTERM shutdown ships a final closed cut whose ReserveClosedTime
		// can advance past tSafe. Probe the archived upper bound first.
		probeParent := t.TempDir()
		probeReq := tSafe.Add(time.Hour).UTC().Format(time.RFC3339Nano)
		probe := runCLI(t, []string{"restore", "--from", "file://" + bdir, "--to-time", probeReq, "--data-dir", filepath.Join(probeParent, "restored")}, nil, "")
		if probe.code != 1 {
			t.Fatalf("probe exit = %d, want 1 (stderr=%q)", probe.code, probe.stderr)
		}
		pm := rangeRe.FindStringSubmatch(probe.stderr)
		if !strings.Contains(probe.stderr, probeReq) || pm == nil {
			t.Fatalf("probe stderr = %q, want requested time %s and [T_min, T_safe] range", probe.stderr, probeReq)
		}
		finalSafe, perr := time.Parse(time.RFC3339Nano, pm[1])
		if perr != nil || finalSafe.Before(tSafe) {
			t.Fatalf("archived upper bound %q (err=%v), want >= %s", pm[1], perr, tSafe.UTC().Format(time.RFC3339Nano))
		}
		if entries, err := os.ReadDir(probeParent); err != nil || len(entries) != 0 {
			t.Fatalf("probe parent leftover = %v, err = %v", entries, err)
		}

		// finalSafe itself is inclusive and restores cleanly.
		exactDir := filepath.Join(t.TempDir(), "restored")
		okRun := runCLI(t, []string{"restore", "--from", "file://" + bdir, "--to-time", finalSafe.UTC().Format(time.RFC3339Nano), "--data-dir", exactDir}, nil, "")
		if okRun.code != 0 {
			t.Fatalf("restore at finalSafe %s exit = %d, stderr = %q", finalSafe.UTC().Format(time.RFC3339Nano), okRun.code, okRun.stderr)
		}
		rs, _ := startBackupServer(t, exactDir, "file://"+t.TempDir(), nil, nil, false)
		rcl := newClient(t, rs, entryGRPC)
		if got := queryCount(t, rcl, "SELECT count(*) FROM items"); got != 3 {
			t.Fatalf("count = %d, want 3", got)
		}
		if code := rs.stop(t); code != 0 {
			t.Fatalf("restored server exit = %d, want 0", code)
		}

		// finalSafe + 1us is rejected with exit 1, [T_min, finalSafe], and no leftover files.
		parent := t.TempDir()
		rdir := filepath.Join(parent, "restored")
		req := finalSafe.Add(time.Microsecond).UTC()
		reqStr := req.Format(time.RFC3339Nano)
		r := runCLI(t, []string{"restore", "--from", "file://" + bdir, "--to-time", reqStr, "--data-dir", rdir}, nil, "")
		if r.code != 1 {
			t.Fatalf("exit = %d, want 1 (stderr=%q)", r.code, r.stderr)
		}
		m := rangeRe.FindStringSubmatch(r.stderr)
		if !strings.Contains(r.stderr, reqStr) || m == nil || m[1] != pm[1] {
			t.Fatalf("stderr = %q, want requested time %s and [T_min, %s]", r.stderr, reqStr, pm[1])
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

	// 5b. Directory with only empty lost+found succeeds and preserves lost+found;
	// a directory with an unfinished restore mark refuses server start (exit 3)
	// and succeeds when osmia restore runs again.
	t.Run("restore_into_empty_lost_found_and_recover_mark", func(t *testing.T) {
		lfDir := t.TempDir()
		if err := os.Mkdir(filepath.Join(lfDir, "lost+found"), 0o700); err != nil {
			t.Fatal(err)
		}
		r := runCLI(t, []string{"restore", "--from", "file://" + bdir, "--data-dir", lfDir}, nil, "")
		if r.code != 0 {
			t.Fatalf("restore into empty lost+found exit = %d, stderr = %q", r.code, r.stderr)
		}
		if info, err := os.Stat(filepath.Join(lfDir, "lost+found")); err != nil || !info.IsDir() {
			t.Fatalf("lost+found lost after restore: info=%v err=%v", info, err)
		}
		rs, _ := startBackupServer(t, lfDir, "file://"+t.TempDir(), nil, nil, false)
		rcl := newClient(t, rs, entryGRPC)
		if got := queryCount(t, rcl, "SELECT count(*) FROM items"); got != 3 {
			t.Fatalf("count = %d, want 3", got)
		}
		if code := rs.stop(t); code != 0 {
			t.Fatalf("restored server exit = %d, want 0", code)
		}

		halfDir := t.TempDir()
		if err := os.Mkdir(filepath.Join(halfDir, "lost+found"), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(halfDir, ".osmia-restore-in-progress"), nil, 0o600); err != nil {
			t.Fatal(err)
		}
		pHalf := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", halfDir}, nil)
		if code := pHalf.wait(t); code != 3 {
			t.Fatalf("server start on marked dir exit = %d, want 3", code)
		}
		r = runCLI(t, []string{"restore", "--from", "file://" + bdir, "--data-dir", halfDir}, nil, "")
		if r.code != 0 {
			t.Fatalf("restore retry on marked dir exit = %d, stderr = %q", r.code, r.stderr)
		}
		rs2, _ := startBackupServer(t, halfDir, "file://"+t.TempDir(), nil, nil, false)
		rcl2 := newClient(t, rs2, entryGRPC)
		if got := queryCount(t, rcl2, "SELECT count(*) FROM items"); got != 3 {
			t.Fatalf("count after retry = %d, want 3", got)
		}
		if code := rs2.stop(t); code != 0 {
			t.Fatalf("retried server exit = %d, want 0", code)
		}
	})

	// 6. Mixed DatabaseIDs rejected with exit 1 listing both IDs.
	t.Run("reject_mixed_database_ids", func(t *testing.T) {
		mixed := t.TempDir()
		copyBackupDir(t, bdir, mixed)
		candidates := findBackupKeys(mixed, func(string) bool { return true })
		if len(candidates) == 0 {
			t.Fatal("no backup objects found in backup copy")
		}
		fid := foreignID()
		var targetPath string
		var bestSize int64 = -1
		for _, p := range candidates {
			info, err := os.Stat(p)
			if err != nil {
				t.Fatal(err)
			}
			if info.Size() > bestSize && info.Size() >= 36 {
				bestSize = info.Size()
				targetPath = p
			}
		}
		raw, err := os.ReadFile(targetPath)
		if err != nil || len(raw) < 36 {
			t.Fatalf("read object %s: len=%d err=%v", targetPath, len(raw), err)
		}
		copy(raw[12:28], fid[:])
		binary.LittleEndian.PutUint32(raw[28:32], crc32.Checksum(raw[0:28], crc32.MakeTable(crc32.Castagnoli)))
		if err := os.WriteFile(targetPath, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		r := runCLI(t, []string{"restore", "--from", "file://" + mixed, "--data-dir", filepath.Join(t.TempDir(), "out")}, nil, "")
		if r.code != 1 {
			t.Fatalf("exit = %d, want 1 (stderr=%q)", r.code, r.stderr)
		}
		if !strings.Contains(r.stderr, "11000000-0000-4000-8000-000000000099") || !strings.Contains(r.stderr, srcDBID) {
			t.Fatalf("stderr = %q, want both %s and foreign DB ID", r.stderr, srcDBID)
		}
	})

	// 7. Missing WAL object (LSN gap) rejected with exit 1 naming the missing LSN range.
	t.Run("reject_missing_wal_segment", func(t *testing.T) {
		walBdir := t.TempDir()
		ws, wask := startBackupServer(t, t.TempDir(), "file://"+walBdir, nil, nil, true)
		wclk := &outboxClock{control: func(r string) { wask(r) }, ask: wask, t0: t0, now: t0}
		wcl := newClient(t, ws, entryGRPC)
		wcl.execDDL(t, sqlStep("CREATE TABLE blobs (id INT64, body STRING, PRIMARY KEY (id))"))
		waitBackupReady(t, wcl)
		canary := "WAL-CANARY-" + strings.Repeat("Z", 300<<10)
		wclk.step(2 * time.Second)
		wcl.batch(t, sqlStep("INSERT INTO blobs (id, body) VALUES (1, $p1)", stringValue(canary)))
		afterCanary := wclk.now
		wclk.step(time.Minute + 2*time.Second)
		waitRestorablePast(t, wcl, afterCanary.Add(time.Minute))
		if code := ws.stop(t); code != 0 {
			t.Fatalf("wal source stop = %d, want 0", code)
		}
		gapped := t.TempDir()
		copyBackupDir(t, walBdir, gapped)
		hits := findByteMarkers(collectBackupDirFiles(t, gapped), [][]byte{[]byte(canary)})
		if len(hits) != 1 {
			t.Fatalf("expected unique WAL canary object, found %v", hits)
		}
		if err := os.Remove(filepath.Join(gapped, filepath.FromSlash(hits[0]))); err != nil {
			t.Fatal(err)
		}
		r := runCLI(t, []string{"restore", "--from", "file://" + gapped, "--data-dir", filepath.Join(t.TempDir(), "out")}, nil, "")
		if r.code != 1 || !missingWALRange.MatchString(r.stderr) {
			t.Fatalf("exit = %d stderr = %q, want exit 1 naming the missing LSN range", r.code, r.stderr)
		}
	})

	// 8. CRC-32C corruption rejected with exit 1 naming file and byte offset.
	t.Run("reject_crc_corruption", func(t *testing.T) {
		corrupt := t.TempDir()
		copyBackupDir(t, bdir, corrupt)
		candidates := findBackupKeys(corrupt, func(string) bool { return true })
		if len(candidates) == 0 {
			t.Fatal("expected backup files")
		}
		var targetPath string
		var bestSize int64 = -1
		for _, p := range candidates {
			info, err := os.Stat(p)
			if err != nil {
				t.Fatal(err)
			}
			if info.Size() > bestSize && info.Size() >= 36 {
				bestSize = info.Size()
				targetPath = p
			}
		}
		data, err := os.ReadFile(targetPath)
		if err != nil {
			t.Fatal(err)
		}
		data[len(data)-1] ^= 0x55
		if err := os.WriteFile(targetPath, data, 0o600); err != nil {
			t.Fatal(err)
		}
		r := runCLI(t, []string{"restore", "--from", "file://" + corrupt, "--data-dir", filepath.Join(t.TempDir(), "out")}, nil, "")
		if r.code != 1 || !strings.Contains(r.stderr, "byte offset") || !strings.Contains(strings.ToLower(r.stderr), "crc") {
			t.Fatalf("exit = %d stderr = %q, want exit 1 naming CRC corruption and byte offset", r.code, r.stderr)
		}
	})

	// 8b. Old-format marker rejected by osmia restore with exit 1.
	t.Run("reject_old_format_marker", func(t *testing.T) {
		oldDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(oldDir, "marker"), encodeTestMarkerEnvelope(foreignID(), t0.UnixNano()), 0o600); err != nil {
			t.Fatal(err)
		}
		r := runCLI(t, []string{"restore", "--from", "file://" + oldDir, "--data-dir", filepath.Join(t.TempDir(), "out")}, nil, "")
		if r.code != 1 || !strings.Contains(strings.ToLower(r.stderr), "incompatible") {
			t.Fatalf("exit = %d stderr = %q, want exit 1 reporting incompatible older format", r.code, r.stderr)
		}
	})

	// 9. default restore boots paused and accepts explicit writes (post-fixup commitlog.Seed).
	t.Run("restore_default_paused_boot_and_commit", func(t *testing.T) {
		rdir := filepath.Join(t.TempDir(), "restored")
		r := runCLI(t, []string{"restore", "--from", "file://" + bdir, "--data-dir", rdir}, nil, "")
		if r.code != 0 {
			t.Fatalf("restore exit = %d, stderr = %q", r.code, r.stderr)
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
			t.Fatalf("restored server exit = %d, want 0", code)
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
	waitBackupReady(t, cl)
	clk.step(time.Minute + time.Second)
	var tSafe time.Time
	if !procrunner.Until(20*time.Second, func() bool {
		ts, ok := queryNullableTimestamp(t, cl, "backup_restorable_to")
		if !ok {
			return false
		}
		tSafe = ts
		return tSafe.After(t0.Add(time.Minute))
	}) {
		f, fok := queryNullableTimestamp(t, cl, "backup_restorable_from")
		to, tok := queryNullableTimestamp(t, cl, "backup_restorable_to")
		halt, hok := queryNullableString(t, cl, "backup_halt_reason")
		t.Fatalf("backup_restorable_to did not advance past %s: from=(%s,%t) to=(%s,%t) halt=(%q,%t) pending=%v lag=%v",
			t0.Add(time.Minute).Format(time.RFC3339Nano), f, fok, to, tok, halt, hok,
			gauge(t, s, "osmia_backup_pending_wal_bytes"), gauge(t, s, "osmia_backup_lag_seconds"))
	}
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
		sqlStep("CREATE CONSUMER c_active ON ev_s"),
		sqlStep("CREATE SCHEDULE sc_active SET cron = '* * * * *', ack_wait = 1h"),
		sqlStep("CREATE SCHEDULE sc_paused SET cron = '* * * * *'"),
	)
	controlled(t, cl, "PAUSE CONSUMER c_paused", true)
	controlled(t, cl, "PAUSE SCHEDULE sc_paused", true)
	cl.batch(t, sqlStep("EMIT INTO ev_s (body) VALUES ('before-cut')"))
	waitBackupReady(t, cl)
	clk.step(time.Minute + time.Second)
	cl.waitSchedule(t, "sc_active", []string{"pending_count"}, func(v []*osmiav1.Value) bool { return v[0].GetUint64Value() == 1 })
	waitRestorablePast(t, cl, t0.Add(time.Minute))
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
	waitServerBackgroundPaused(t, rs, rcl, true)

	// The restored database holds an event that c_active has not received and
	// a tick of sc_active that no worker has received.
	events := rcl.consume(t, "c_active")
	events.awaitSubscribed(t)
	events.credit(t, 1)
	ticks := rcl.consume(t, "sc_active")
	ticks.awaitSubscribed(t)
	ticks.credit(t, 1)
	scheduleUnchanged := func() bool {
		v := rcl.scheduleStat(t, "sc_active", "pending_count", "skipped_count")
		return v[0].GetUint64Value() == 1 && v[1].GetUint64Value() == 0
	}

	// While background_paused = TRUE, the clock passes the 00:02 tick, and
	// nothing is delivered, fired, or skipped.
	rclk.step(150 * time.Second)
	events.quiet(t)
	ticks.quiet(t)
	procrunner.AssertQuietFor(t, time.Second, "sc_active transitioned while restore is paused", scheduleUnchanged)

	controlled(t, rcl, "RESUME BACKGROUND", true)
	waitServerBackgroundPaused(t, rs, rcl, false)
	event := events.next(t)
	if got := event.GetValues()[0].GetStringValue(); got != "before-cut" {
		t.Fatalf("c_active received %q after RESUME BACKGROUND, want before-cut", got)
	}
	tick := ticks.next(t)
	if got := tick.GetScheduledAt().AsTime(); !got.Equal(t0.Add(time.Minute)) {
		t.Fatalf("sc_active delivered the tick of %s after RESUME BACKGROUND, want the tick before the cut", got)
	}
	rcl.settleOK(t, ackAction(event.GetReceipt()))
	procrunner.AssertQuietFor(t, time.Second, "sc_active counted a tick that passed during the pause", func() bool {
		return rcl.scheduleStat(t, "sc_active", "skipped_count")[0].GetUint64Value() == 0
	})

	// The 00:03 tick is the first one after RESUME BACKGROUND. The tick before
	// the cut is unsettled, so overlap = SKIP skips it, and it is the only skip.
	rclk.step(time.Minute)
	v := rcl.waitSchedule(t, "sc_active", []string{"last_scheduled_at", "skipped_count", "last_skip_reason"}, func(v []*osmiav1.Value) bool {
		return atOf(v[0]).Equal(t0.Add(3 * time.Minute))
	})
	if v[1].GetUint64Value() != 1 || v[2].GetStringValue() != "STILL_RUNNING" {
		t.Fatalf("sc_active skipped_count, last_skip_reason = %d, %q at 00:03, want 1, STILL_RUNNING", v[1].GetUint64Value(), v[2].GetStringValue())
	}

	// With that tick settled, the 00:04 tick fires.
	rcl.settleOK(t, ackAction(tick.GetReceipt()))
	ticks.credit(t, 1)
	rclk.step(time.Minute)
	if got := ticks.next(t).GetScheduledAt().AsTime(); !got.Equal(t0.Add(4 * time.Minute)) {
		t.Fatalf("sc_active delivered the tick of %s, want 00:04", got)
	}
	if got := rcl.scheduleStat(t, "sc_active", "skipped_count")[0].GetUint64Value(); got != 1 {
		t.Fatalf("sc_active skipped_count = %d after the 00:04 tick, want 1", got)
	}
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
			waitBackupReady(t, cl)
			eventually(t, "backup captures pre-delete canaries", func() bool {
				files := listAll()
				return len(findByteMarkers(files, [][]byte{[]byte(rowCanary)})) > 0 &&
					len(findByteMarkers(files, [][]byte{[]byte(rangeCanary)})) > 0
			})
			clk.step(2 * time.Second)
			tPreDelete := clk.now
			clk.step(time.Minute + time.Second)
			waitRestorablePast(t, cl, tPreDelete)

			// Delete single row and drop range table.
			cl.batch(t, sqlStep("DELETE FROM t_row WHERE id = 1"))
			cl.execDDL(t, sqlStep("DROP TABLE t_range"))
			clk.step(2 * time.Second)
			waitRestorablePast(t, cl, tPreDelete.Add(time.Minute))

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
			// Advance in small steps past range erasure (retention + 8d = 216h)
			// and single-row erasure (retention + 14d = 360h) so hourly GC
			// closes and sweeps within the bound.
			stepUntilErased(t, cl, clk, clk.t0.Add(216*time.Hour), [][]byte{[]byte(rangeCanary)}, listAllWithTmp)
			stepUntilErased(t, cl, clk, clk.t0.Add(360*time.Hour), [][]byte{[]byte(rowCanary)}, listAllWithTmp)

			// Post-bound: pre-delete timestamp is outside [T_min, T_safe] and fails exit 1.
			postDir := filepath.Join(t.TempDir(), "post")
			preStr := tPreDelete.UTC().Format(time.RFC3339Nano)
			pr := runCLI(t, []string{"restore", "--from", backupURL, "--to-time", preStr, "--data-dir", postDir}, env, "")
			if pr.code != 1 {
				t.Fatalf("post-bound restore exit = %d, want 1 (stderr=%q)", pr.code, pr.stderr)
			}
			postRangeRe := regexp.MustCompile(`\[[0-9T:.+-]+Z, [0-9T:.+-]+Z\]`)
			if !strings.Contains(pr.stderr, preStr) || !postRangeRe.MatchString(pr.stderr) {
				t.Fatalf("post-bound stderr = %q, want requested time %s and [T_min, T_safe] range", pr.stderr, preStr)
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
