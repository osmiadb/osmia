package conformance

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json/v2"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"maps"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
	"github.com/osmiadb/osmia/internal/testkit/s3fake"
)

const (
	faultBackupBaseUploadHold = "backup_base_upload_hold"
	backupRetentionTest       = "1d"
)

func s3Env(srv *s3fake.Server, virtualHosted bool) []string {
	base := []string{
		"AWS_REGION=us-east-1",
		"AWS_ACCESS_KEY_ID=test-ak",
		"AWS_SECRET_ACCESS_KEY=test-sk",
	}
	if virtualHosted {
		_, port, err := net.SplitHostPort(srv.Addr())
		if err != nil {
			panic(err)
		}
		return append(base,
			"AWS_ENDPOINT_URL_S3=http://s3.example.test:"+port,
			"AWS_S3_USE_PATH_STYLE=false",
			"HTTP_PROXY=http://127.0.0.1:"+port,
		)
	}
	return append(base,
		"AWS_ENDPOINT_URL_S3="+srv.URL(),
		"AWS_S3_USE_PATH_STYLE=true",
	)
}

func startAskedEnv(t *testing.T, args, extraEnv []string) (*process, func(req string) map[string]any) {
	t.Helper()
	if slices.Contains(args, "--in-memory") {
		recordServerConfig(t, configInMemory)
	} else if slices.Contains(args, "--data-dir") {
		recordServerConfig(t, configSingleNode)
	}
	ln, path := listenControl(t)
	env := append(slices.Clone(extraEnv), controlEnv+"="+path)
	p := startOsmiaTest(t, args, env)
	conn := acceptFrom(t, ln, p)
	t.Cleanup(func() {
		if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) && !errors.Is(err, syscall.EPIPE) {
			t.Error(err)
		}
	})
	r := bufio.NewScanner(conn)
	control := func(req string) map[string]any {
		t.Helper()
		if _, err := conn.Write([]byte(req + "\n")); err != nil {
			t.Fatalf("send %s: %v", req, err)
		}
		if !r.Scan() {
			t.Fatalf("no response to %s: %v", req, r.Err())
		}
		var resp map[string]any
		if err := json.Unmarshal(r.Bytes(), &resp); err != nil {
			t.Fatalf("decode response to %s: %v", req, err)
		}
		if resp["error"] != nil {
			t.Fatalf("%s failed: %v", req, resp["error"])
		}
		return resp
	}
	return p, control
}

func startBackupServer(t *testing.T, dataDir, backupURL string, extraArgs, extraEnv []string, stopClock bool) (*osmiaServer, func(string) map[string]any) {
	t.Helper()
	args := append([]string{"--listen", listenAnyPort, "--data-dir", dataDir, "--backup-url", backupURL}, extraArgs...)
	p, ask := startAskedEnv(t, args, extraEnv)
	if stopClock {
		ask(`{"op":"clock","name":"` + faultOSClock + `","set":"` + clockStart + `"}`)
	}
	ask(`{"op":"resume"}`)
	s := awaitServer(t, p)
	s.dataDir = dataDir
	return s, ask
}

func encodeTestMarkerEnvelope(dbID [16]byte, createdUnixNano int64) []byte {
	// Marker protobuf: field 1 bytes database_id, field 2 varint created_at_unix_nano.
	var payload []byte
	payload = append(payload, 0x0a, 16)
	payload = append(payload, dbID[:]...)
	payload = append(payload, 0x10)
	payload = binary.AppendUvarint(payload, uint64(createdUnixNano))
	return encodeTestEnvelope(dbID, payload)
}

// encodeTestEnvelope returns payload as an object of the backup of dbID.
func encodeTestEnvelope(dbID [16]byte, payload []byte) []byte {
	table := crc32.MakeTable(crc32.Castagnoli)
	var hdr [32]byte
	copy(hdr[0:8], "OSMIABKP")
	binary.LittleEndian.PutUint32(hdr[8:12], 1)
	copy(hdr[12:28], dbID[:])
	binary.LittleEndian.PutUint32(hdr[28:32], crc32.Checksum(hdr[0:28], table))

	out := make([]byte, 0, len(hdr)+len(payload)+4)
	out = append(out, hdr[:]...)
	out = append(out, payload...)
	out = binary.LittleEndian.AppendUint32(out, crc32.Checksum(payload, table))
	return out
}

func scrapeMetricsText(t *testing.T, s *osmiaServer) string {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+s.addr+"/metrics", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cerr := resp.Body.Close(); cerr != nil {
			t.Errorf("close /metrics body: %v", cerr)
		}
	}()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics = %d, want 200", resp.StatusCode)
	}
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func collectBackupDirFiles(t *testing.T, root string) map[string][]byte {
	t.Helper()
	return collectBackupDirFilesFiltered(t, root, false)
}

func collectBackupDirFilesIncludingTmp(t *testing.T, root string) map[string][]byte {
	t.Helper()
	return collectBackupDirFilesFiltered(t, root, true)
}

func collectBackupDirFilesFiltered(t *testing.T, root string, includeTmp bool) map[string][]byte {
	t.Helper()
	out := map[string][]byte{}
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil || d.IsDir() {
			return err
		}
		rel, rerr := filepath.Rel(root, p)
		if rerr != nil {
			return rerr
		}
		rel = filepath.ToSlash(rel)
		if !includeTmp && strings.HasPrefix(rel, ".tmp/") {
			return nil
		}
		b, rerr := os.ReadFile(p)
		if errors.Is(rerr, fs.ErrNotExist) {
			return nil
		}
		if rerr != nil {
			return rerr
		}
		out[rel] = b
		return nil
	})
	if err != nil {
		t.Fatalf("walk backup dir %s: %v", root, err)
	}
	return out
}

func collectS3BackupFiles(srv *s3fake.Server, prefix string) map[string][]byte {
	out := map[string][]byte{}
	for _, k := range srv.Keys() {
		if !strings.HasPrefix(k, prefix) {
			continue
		}
		if b, ok := srv.RawObject(k); ok {
			out[strings.TrimPrefix(k, prefix)] = b
		}
	}
	return out
}

func foreignID() [16]byte {
	var id [16]byte
	id[0] = 0x11
	id[6] = 0x40
	id[8] = 0x80
	id[15] = 0x99
	return id
}

func TestBackupDestinationOwnership(t *testing.T) {
	parallel(t)

	for _, tc := range []struct {
		name string
		mode s3fake.ConditionalCreateMode
		want int
	}{
		{name: "s3_412", mode: s3fake.Conditional412, want: 0},
		{name: "s3_501", mode: s3fake.Conditional501, want: 3},
		{name: "s3_ignore_if_none_match", mode: s3fake.ConditionalIgnore, want: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := s3fake.New(s3fake.Options{Bucket: "m30-bkt", ConditionalMode: tc.mode})
			defer srv.Close()
			dir := t.TempDir()
			if tc.want == 0 {
				s, _ := startBackupServer(t, dir, "s3://m30-bkt/pref", nil, s3Env(srv, false), false)
				cl := newClient(t, s, entryGRPC)
				waitBackupReady(t, cl)
				if code := s.stop(t); code != 0 {
					t.Fatalf("exit code = %d, want 0", code)
				}
				return
			}
			p := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", dir, "--backup-url", "s3://m30-bkt/pref"}, s3Env(srv, false))
			code := p.wait(t)
			if code != tc.want {
				t.Fatalf("exit code = %d, want %d; stdout=%v stderr=%v", code, tc.want, p.stdoutLines(), p.stderrLines())
			}
			if tc.mode == s3fake.ConditionalIgnore {
				if !hasEvent(p.stdoutLines(), "startup_failed") {
					t.Fatalf("expected startup_failed event on IgnoreIfNoneMatch rejection, got %v", p.stdoutLines())
				}
				if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
					t.Fatalf("data dir not empty after IgnoreIfNoneMatch refusal: entries=%v err=%v", entries, err)
				}
				if slices.Contains(srv.Keys(), "pref/log/00000000000000000001") {
					t.Fatalf("log/1 created on IgnoreIfNoneMatch destination: keys=%v", srv.Keys())
				}
			}
		})
	}

	t.Run("s3_old_format_marker_exits_3", func(t *testing.T) {
		srv := s3fake.New(s3fake.Options{Bucket: "m30-bkt", ConditionalMode: s3fake.Conditional412})
		defer srv.Close()
		seedS3Object(t, srv, "pref/marker", encodeTestMarkerEnvelope(foreignID(), clock.Real{}.WallNow().Time().UnixNano()))
		dir := t.TempDir()
		p := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", dir, "--backup-url", "s3://m30-bkt/pref"}, s3Env(srv, false))
		code := p.wait(t)
		if code != 3 {
			t.Fatalf("exit code = %d, want 3", code)
		}
		joined := fmt.Sprint(p.stdoutLines())
		if !hasEvent(p.stdoutLines(), "backup_destination_in_use") {
			t.Fatalf("expected backup_destination_in_use log event, got %v", p.stdoutLines())
		}
		if !strings.Contains(joined, "--backup-url") || strings.Contains(joined, "osmia restore") {
			t.Fatalf("old-format refusal must name --backup-url and not osmia restore, got %v", p.stdoutLines())
		}
		if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
			t.Fatalf("data dir not empty after old-format refusal: entries=%v err=%v", entries, err)
		}
	})

	t.Run("s3_quiesce_unreachable_then_old_format_C04", func(t *testing.T) {
		dataDir := t.TempDir()
		initS := awaitServer(t, startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", dataDir, "--quiesce"}, nil))
		if code := initS.stop(t); code != 0 {
			t.Fatalf("init server exit = %d, want 0", code)
		}
		srv := s3fake.New(s3fake.Options{Bucket: "m30-bkt", ConditionalMode: s3fake.Conditional412})
		defer srv.Close()
		srv.SetFault(func(r *http.Request) s3fake.FaultAction {
			if r.Header.Get("X-Test-Seed") == "1" {
				return s3fake.FaultAction{}
			}
			return s3fake.FaultAction{Status: http.StatusServiceUnavailable, Code: "SlowDown", Message: "down"}
		})
		s, _ := startBackupServer(t, dataDir, "s3://m30-bkt/c04", []string{"--quiesce"}, s3Env(srv, false), false)
		eventually(t, "backup_failing logged at unreachable boot", func() bool {
			return hasEvent(s.p.logLines(), "backup_failing")
		})
		// Seed the old-format marker while the server still receives 503.
		seedS3Object(t, srv, "c04/marker", encodeTestMarkerEnvelope(foreignID(), clock.Real{}.WallNow().Time().UnixNano()))
		srv.ClearRequests()
		srv.SetFault(nil)
		eventually(t, "backup_destination_in_use logged when old-format marker appears", func() bool {
			return hasEvent(s.p.logLines(), "backup_destination_in_use")
		})
		for _, req := range srv.Requests() {
			if req.Method == http.MethodPut || req.Method == http.MethodDelete || req.Method == http.MethodPost {
				t.Fatalf("unexpected mutating request %s %s to foreign destination", req.Method, req.Key)
			}
		}
		if code := s.stop(t); code != 0 {
			t.Fatalf("exit code = %d, want 0", code)
		}
	})

	t.Run("s3_quiesce_unreachable_then_foreign_log", func(t *testing.T) {
		foreignBdir := t.TempDir()
		fs, _ := startBackupServer(t, t.TempDir(), "file://"+foreignBdir, nil, nil, false)
		waitBackupReady(t, newClient(t, fs, entryGRPC))
		if code := fs.stop(t); code != 0 {
			t.Fatalf("foreign seed server exit = %d, want 0", code)
		}
		foreignFiles := collectBackupDirFiles(t, foreignBdir)
		if len(foreignFiles) == 0 {
			t.Fatal("foreign backup directory is empty")
		}
		dataDir := t.TempDir()
		initS := awaitServer(t, startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", dataDir, "--quiesce"}, nil))
		if code := initS.stop(t); code != 0 {
			t.Fatalf("init server exit = %d, want 0", code)
		}
		srv := s3fake.New(s3fake.Options{Bucket: "m30-bkt", ConditionalMode: s3fake.Conditional412})
		defer srv.Close()
		srv.SetFault(func(r *http.Request) s3fake.FaultAction {
			if r.Header.Get("X-Test-Seed") == "1" {
				return s3fake.FaultAction{}
			}
			return s3fake.FaultAction{Status: http.StatusServiceUnavailable, Code: "SlowDown", Message: "down"}
		})
		s, _ := startBackupServer(t, dataDir, "s3://m30-bkt/flog", []string{"--quiesce"}, s3Env(srv, false), false)
		eventually(t, "backup_failing logged at unreachable boot", func() bool {
			return hasEvent(s.p.logLines(), "backup_failing")
		})
		for rel, data := range foreignFiles {
			seedS3Object(t, srv, "flog/"+rel, data)
		}
		srv.ClearRequests()
		srv.SetFault(nil)
		eventually(t, "backup_destination_in_use logged when foreign log appears", func() bool {
			return hasEvent(s.p.logLines(), "backup_destination_in_use")
		})
		for _, req := range srv.Requests() {
			if req.Method == http.MethodPut || req.Method == http.MethodDelete || req.Method == http.MethodPost {
				t.Fatalf("unexpected mutating request %s %s to foreign destination", req.Method, req.Key)
			}
		}
		if code := s.stop(t); code != 0 {
			t.Fatalf("exit code = %d, want 0", code)
		}
	})

	t.Run("file_empty_and_foreign", func(t *testing.T) {
		bdir := t.TempDir()
		s, _ := startBackupServer(t, t.TempDir(), "file://"+bdir, nil, nil, false)
		waitBackupReady(t, newClient(t, s, entryGRPC))
		if code := s.stop(t); code != 0 {
			t.Fatalf("first server exit = %d, want 0", code)
		}
		dir2 := t.TempDir()
		p2 := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", dir2, "--backup-url", "file://" + bdir}, nil)
		if code := p2.wait(t); code != 3 {
			t.Fatalf("second DB exit = %d, want 3", code)
		}
		if !hasEvent(p2.stdoutLines(), "backup_destination_in_use") {
			t.Fatalf("expected backup_destination_in_use event, got %v", p2.stdoutLines())
		}
		if entries, err := os.ReadDir(dir2); err != nil || len(entries) != 0 {
			t.Fatalf("data dir not empty after foreign refusal: entries=%v err=%v", entries, err)
		}
	})

	t.Run("config_invalid_retention", func(t *testing.T) {
		for _, val := range []string{"0s", "999ms", "2w", "14 days"} {
			p := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", t.TempDir(), "--backup-retention", val}, nil)
			if code := p.wait(t); code != 3 {
				t.Fatalf("retention %q exit = %d, want 3", val, code)
			}
		}
	})
}

func seedS3Object(t *testing.T, srv *s3fake.Server, key string, data []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPut, srv.URL()+"/"+srv.Bucket()+"/"+key, bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Test-Seed", "1")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("seedS3Object %s status = %d, want 200", key, resp.StatusCode)
	}
}

func TestBackupShipping(t *testing.T) {
	parallel(t)

	t.Run("file_shipping_metrics_and_sysview", func(t *testing.T) {
		bdir := t.TempDir()
		s, _ := startBackupServer(t, t.TempDir(), "file://"+bdir, nil, nil, false)
		cl := newClient(t, s, entryGRPC)
		cl.execDDL(t, sqlStep("CREATE TABLE items (id INT64, body STRING, PRIMARY KEY (id))"))
		waitBackupReady(t, cl)
		eventually(t, "metrics expose pending bytes, lag, halted, and unrestorable", func() bool {
			body := scrapeMetricsText(t, s)
			return strings.Contains(body, "osmia_backup_pending_wal_bytes ") &&
				strings.Contains(body, "osmia_backup_lag_seconds ") &&
				strings.Contains(body, "osmia_backup_halted{") &&
				strings.Contains(body, "osmia_backup_unrestorable ")
		})
		rows := cl.queryNotRecorded(t, "", "SELECT backup_lag IS NOT NULL, backup_halt_reason IS NULL, backup_restorable_from IS NOT NULL, backup_restorable_to IS NOT NULL FROM system.server")
		if len(rows) != 1 {
			t.Fatalf("expected 1 row from system.server, got %v", rows)
		}
		for i, v := range rows[0].GetValues() {
			if !v.GetBoolValue() {
				t.Fatalf("system.server col %d = %v, want true", i, v)
			}
		}
		if code := s.stop(t); code != 0 {
			t.Fatalf("exit = %d, want 0", code)
		}
	})

	for _, vh := range []bool{false, true} {
		name := "s3_path_style"
		wantRouting := s3fake.RoutingPathStyle
		if vh {
			name = "s3_virtual_hosted"
			wantRouting = s3fake.RoutingVirtualHosted
		}
		t.Run(name, func(t *testing.T) {
			srv := s3fake.New(s3fake.Options{Bucket: "m30-ship", ConditionalMode: s3fake.Conditional412})
			defer srv.Close()
			s, _ := startBackupServer(t, t.TempDir(), "s3://m30-ship/p", nil, s3Env(srv, vh), false)
			cl := newClient(t, s, entryGRPC)
			cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, v STRING, PRIMARY KEY (id))"))
			_, t0 := waitBackupReady(t, cl)
			cl.batch(t, sqlStep("INSERT INTO t (id, v) VALUES (1, 'ok')"))
			waitRestorablePast(t, cl, t0)
			reqs := srv.Requests()
			if len(reqs) == 0 {
				t.Fatalf("no S3 requests recorded")
			}
			for _, req := range reqs {
				if req.Routing != wantRouting {
					t.Fatalf("request %s %s used routing %q, want %q", req.Method, req.Host, req.Routing, wantRouting)
				}
			}
			if code := s.stop(t); code != 0 {
				t.Fatalf("exit = %d, want 0", code)
			}
		})
	}

	t.Run("periodic_156h_base_and_dedup", func(t *testing.T) {
		srv := s3fake.New(s3fake.Options{Bucket: "m30-156h", ConditionalMode: s3fake.Conditional412})
		defer srv.Close()
		s, ask := startBackupServer(t, t.TempDir(), "s3://m30-156h/p", nil, s3Env(srv, false), true)
		control := func(req string) { ask(req) }
		cl := newClient(t, s, entryGRPC)
		_, tInit := waitBackupReady(t, cl)
		prevInitReqs := -1
		lastInitChange := clock.Monotonic()
		eventually(t, "initial backup activity settles", func() bool {
			cur := len(srv.Requests())
			if cur != prevInitReqs {
				prevInitReqs = cur
				lastInitChange = clock.Monotonic()
				return false
			}
			return clock.Monotonic().Sub(lastInitChange) >= 500*time.Millisecond
		})
		initialFiles := collectS3BackupFiles(srv, "p/")
		srv.ClearRequests()

		// Advance 156h + 1m with zero client writes; periodic bases cut once
		// per shard and reuse unchanged base files (only manifests and commits
		// are uploaded; disabling reuse multiplies PUTs across all shard files).
		advanceClock(control, 156*time.Hour+time.Minute)
		waitRestorablePast(t, cl, tInit.Add(156*time.Hour))
		putCount := func() int {
			n := 0
			for _, req := range srv.Requests() {
				if req.Method == http.MethodPut {
					n++
				}
			}
			return n
		}
		prevPuts := -1
		lastChange := clock.Monotonic()
		eventually(t, "periodic 156h base upload settled", func() bool {
			cur := putCount()
			if cur < 10 {
				return false
			}
			if cur != prevPuts {
				prevPuts = cur
				lastChange = clock.Monotonic()
				return false
			}
			return clock.Monotonic().Sub(lastChange) >= 500*time.Millisecond
		})
		stable := prevPuts
		t.Logf("periodic 156h PUT count = %d (initial objects = %d)", stable, len(initialFiles))
		for range 3 {
			advanceClock(control, time.Second)
			procrunner.AssertQuietFor(t, time.Second, "periodic 156h base cut more than once per shard", func() bool {
				return putCount() == stable
			})
		}
		for _, req := range srv.Requests() {
			if req.Method == http.MethodPut {
				if _, existed := initialFiles[strings.TrimPrefix(req.Key, "p/")]; existed {
					t.Fatalf("unchanged object %s was re-uploaded on periodic base", req.Key)
				}
			}
		}
		if code := s.stop(t); code != 0 {
			t.Fatalf("exit = %d, want 0", code)
		}
	})

	t.Run("base_reuse_skips_unchanged_files", func(t *testing.T) {
		srv := s3fake.New(s3fake.Options{Bucket: "m30-reuse", ConditionalMode: s3fake.Conditional412})
		defer srv.Close()
		s, ask := startBackupServer(t, t.TempDir(), "s3://m30-reuse/p", nil, s3Env(srv, false), true)
		control := func(req string) { ask(req) }
		cl := newClient(t, s, entryGRPC)
		cl.execDDL(t,
			sqlStep("CREATE TABLE t_keep (id INT64, body STRING, PRIMARY KEY (id))"),
			sqlStep("CREATE TABLE t_churn (id INT64, body STRING, PRIMARY KEY (id))"),
		)
		rnd := rand.New(rand.NewPCG(51, 9))
		keepCanary := "CANARY-REUSE-" + randomLetters(rnd, 24)
		cl.batch(t, sqlStep("INSERT INTO t_keep (id, body) VALUES (1, $p1)", stringValue(keepCanary+strings.Repeat("K", 256<<10))))
		// Force base 1 (well before the 144h KV rewrite threshold) so keepCanary
		// lands in a flushed base file object.
		churn := strings.Repeat("C", 5<<20)
		cl.batch(t, sqlStep("INSERT INTO t_churn (id, body) VALUES (1, $p1)", stringValue(churn)))
		advanceClock(control, 6*time.Minute)
		eventually(t, "base 1 captures keepCanary", func() bool {
			return len(findByteMarkers(collectS3BackupFiles(srv, "p/"), [][]byte{[]byte(keepCanary)})) >= 2
		})
		prevReqs := -1
		lastChange := clock.Monotonic()
		eventually(t, "base 1 settles", func() bool {
			cur := len(srv.Requests())
			if cur != prevReqs {
				prevReqs = cur
				lastChange = clock.Monotonic()
				return false
			}
			return clock.Monotonic().Sub(lastChange) >= 500*time.Millisecond
		})
		base1Files := collectS3BackupFiles(srv, "p/")
		srv.ClearRequests()

		// Trigger base 2 on global with fresh churn (> liveBytes + 5m cooldown, still
		// far below 144h): keepCanary's SST is unchanged and must not be re-PUT
		// in any new object.
		churn2Canary := "CANARY-CHURN2-" + randomLetters(rnd, 24)
		churn2 := churn2Canary + strings.Repeat("D", 7<<20)
		cl.batch(t, sqlStep("INSERT INTO t_churn (id, body) VALUES (2, $p1)", stringValue(churn2)))
		advanceClock(control, 6*time.Minute)
		eventually(t, "base 2 uploads churn2", func() bool {
			return len(findByteMarkers(collectS3BackupFiles(srv, "p/"), [][]byte{[]byte(churn2Canary)})) >= 2
		})
		prevReqs = -1
		lastChange = clock.Monotonic()
		eventually(t, "base 2 settles", func() bool {
			cur := len(srv.Requests())
			if cur != prevReqs {
				prevReqs = cur
				lastChange = clock.Monotonic()
				return false
			}
			return clock.Monotonic().Sub(lastChange) >= 500*time.Millisecond
		})
		newFiles := map[string][]byte{}
		for k, v := range collectS3BackupFiles(srv, "p/") {
			if _, existed := base1Files[k]; !existed {
				newFiles[k] = v
			}
		}
		keepDigests := map[[sha256.Size]byte]string{}
		for k, v := range base1Files {
			if bytes.Contains(v, []byte(keepCanary)) {
				keepDigests[sha256.Sum256(v)] = k
			}
		}
		for k, v := range newFiles {
			if orig, dup := keepDigests[sha256.Sum256(v)]; dup {
				t.Fatalf("base 2 re-uploaded unchanged keepCanary object %s under new key %s", orig, k)
			}
		}
		if code := s.stop(t); code != 0 {
			t.Fatalf("exit = %d, want 0", code)
		}
	})

	t.Run("sigkill_during_base_upload_and_cleanup_C20", func(t *testing.T) {
		srv := s3fake.New(s3fake.Options{Bucket: "m30-c20", ConditionalMode: s3fake.Conditional412})
		defer srv.Close()
		dataDir := t.TempDir()
		env := s3Env(srv, false)
		s1, ask1 := startBackupServer(t, dataDir, "s3://m30-c20/p", nil, env, true)
		control1 := func(req string) { ask1(req) }
		cl := newClient(t, s1, entryGRPC)
		waitBackupReady(t, cl)
		cl.execDDL(t, sqlStep("CREATE TABLE big (id INT64, body STRING, PRIMARY KEY (id))"))
		chunk := strings.Repeat("B", 3<<20)
		for i := int64(1); i <= 3; i++ {
			cl.batch(t, sqlStep("INSERT INTO big (id, body) VALUES ($p1, $p2)", int64Value(i), stringValue(chunk)))
		}
		beforeObjects := len(collectS3BackupFiles(srv, "p/"))

		ask1(`{"op":"fault","kind":"network","name":"` + faultBackupBaseUploadHold + `","on":true}`)
		advanceClock(control1, 156*time.Hour+time.Minute)
		ask1(`{"op":"stalled","kind":"network","name":"` + faultBackupBaseUploadHold + `","count":1}`)
		incompleteBeforeKill := srv.IncompleteCount()

		if err := s1.p.proc.Kill(); err != nil {
			t.Fatal(err)
		}
		if code := s1.p.wait(t); code != -1 {
			t.Fatalf("exit after SIGKILL = %d, want -1", code)
		}
		if incompleteBeforeKill < 1 {
			t.Fatalf("incomplete uploads before SIGKILL = %d, want >= 1", incompleteBeforeKill)
		}

		// Restart without hold: retention aborts the dead process's unfinished
		// multipart upload and completes the periodic base cleanly.
		s2, ask2 := startBackupServer(t, dataDir, "s3://m30-c20/p", nil, env, true)
		control2 := func(req string) { ask2(req) }
		eventually(t, "incomplete uploads aborted after restart", func() bool {
			return srv.IncompleteCount() == 0
		})
		advanceClock(control2, 156*time.Hour+time.Minute)
		if !procrunner.Until(20*time.Second, func() bool {
			return len(collectS3BackupFiles(srv, "p/")) > beforeObjects
		}) {
			t.Fatalf("backup objects did not advance after restart; keys=%v", srv.Keys())
		}
		if code := s2.stop(t); code != 0 {
			t.Fatalf("restarted server exit = %d, want 0", code)
		}
	})
}

func TestBackupErasurePostBound(t *testing.T) {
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
				srv = s3fake.New(s3fake.Options{Bucket: "m30-erase", ConditionalMode: s3fake.Conditional412})
				defer srv.Close()
				backupURL = "s3://m30-erase/p"
				env = s3Env(srv, false)
				listAll = func() map[string][]byte { return collectS3BackupFiles(srv, "p/") }
				listAllWithTmp = listAll
			}

			t0, err := time.Parse(time.RFC3339, clockStart)
			if err != nil {
				t.Fatalf("parse clockStart %q: %v", clockStart, err)
			}
			s, ask := startBackupServer(t, t.TempDir(), backupURL, []string{"--backup-retention", backupRetentionTest}, env, true)
			control := func(req string) { ask(req) }
			clk := &outboxClock{control: control, ask: ask, t0: t0, now: t0}
			cl := newClient(t, s, entryGRPC)

			rnd := rand.New(rand.NewPCG(30, 2145))
			rowCanary := "CANARY-ROW-" + randomLetters(rnd, 24)
			rangeCanary := "CANARY-RNG-" + randomLetters(rnd, 24)
			outboxCanary := "CANARY-OBX-" + randomLetters(rnd, 24)

			cl.execDDL(t,
				sqlStep(createTKString),
				sqlStep("CREATE TABLE t_row (id INT64, body STRING, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE t_range (id INT64, body STRING, PRIMARY KEY (id))"),
				sqlStep("CREATE STREAM q_obx (ws tk_string, body STRING) TENANT KEY (ws)"),
			)
			cl.batch(t,
				sqlStep("INSERT INTO t_row (id, body) VALUES (1, $p1)", stringValue(rowCanary)),
				sqlStep("INSERT INTO t_range (id, body) VALUES (1, $p1)", stringValue(rangeCanary)),
			)
			res := cl.emitIn(t, "snd",
				sqlStep("EMIT ASYNC INTO q_obx (ws, body) VALUES ('dst', $p1) RETURNING _event_id", stringValue(outboxCanary)),
			)
			dedupCanary := parseReturnedUUIDBytes(t, res[0])

			// Wait until outbox delivery completes and destination captures at
			// least one canary before deletion (falsifiability).
			eventually(t, "outbox delivered", func() bool {
				return len(outboxRows(t, cl)) == 0
			})
			eventually(t, "backup captures initial canaries", func() bool {
				files := listAll()
				return len(findByteMarkers(files, [][]byte{[]byte(rowCanary)})) > 0 &&
					len(findByteMarkers(files, [][]byte{[]byte(rangeCanary)})) > 0 &&
					len(findByteMarkers(files, [][]byte{[]byte(outboxCanary)})) > 0 &&
					len(findByteMarkers(files, [][]byte{dedupCanary})) > 0
			})

			// Delete single row, drop t_range, and drop q_obx.
			cl.batch(t, sqlStep("DELETE FROM t_row WHERE id = 1"))
			cl.execDDL(t, sqlStep("DROP TABLE t_range"))
			cl.execDDL(t, sqlStep("DROP STREAM q_obx"))

			// 1. Wait for local range erasure (<= 24h), including delivered
			// Outbox payloads and retired dedup records.
			rangeCanaries := [][]byte{[]byte(rangeCanary), []byte(outboxCanary), dedupCanary}
			clk.awaitUpkeepAt(t, clk.t0.Add(2*time.Hour+5*time.Minute), clk.t0.Add(2*time.Hour+20*time.Minute))
			clk.awaitUpkeepAt(t, clk.t0.Add(3*time.Hour+5*time.Minute), clk.t0.Add(3*time.Hour+20*time.Minute))
			target25 := clk.t0.Add(25 * time.Hour)
			if !procrunner.Until(processLimit, func() bool {
				if len(findByteMarkers(collectOutboxScanFiles(t, s.dataDir), rangeCanaries)) == 0 {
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
				t.Fatalf("range/outbox/dedup canaries still present locally at offset=%s: range=%v outbox=%v dedup=%v cp_pending=%v backup_lag=%v backup_pending=%v deletedFiles=%v unverifiedAge=%v wal=%v",
					clk.offset(),
					findByteMarkers(files, [][]byte{[]byte(rangeCanary)}),
					findByteMarkers(files, [][]byte{[]byte(outboxCanary)}),
					findByteMarkers(files, [][]byte{dedupCanary}),
					gauge(t, s, "osmia_checkpoint_pending_wal_bytes"),
					gauge(t, s, "osmia_backup_lag_seconds"),
					gauge(t, s, "osmia_backup_pending_wal_bytes"),
					gauge(t, s, "osmia_storage_deleted_data_files"),
					gauge(t, s, "osmia_storage_unverified_oldest_age_seconds"),
					slices.Sorted(maps.Keys(collectOutboxScanFiles(t, s.dataDir, ".wal"))),
				)
			}

			// 2. Move the clock only after the server finishes each step so the
			// periodic 156h base after range erasure and the hourly Close + 1h
			// grace sweep complete before retention(1d) + 8d (216h total), and
			// likewise for the single-row canary before retention(1d) + 14d
			// (360h total).
			stepUntilErased(t, cl, clk, clk.t0.Add(216*time.Hour), rangeCanaries, listAllWithTmp)

			// 3. Single-row DELETE is erased locally (> 168h) and swept from
			// the destination within retention(1d) + 14d (360h total).
			stepUntilErased(t, cl, clk, clk.t0.Add(360*time.Hour), [][]byte{[]byte(rowCanary)}, listAllWithTmp)
			if code := s.stop(t); code != 0 {
				t.Fatalf("exit = %d, want 0", code)
			}
		})
	}
}
