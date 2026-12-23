package conformance

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/json/v2"
	"errors"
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
	backupRetentionTest       = "1 day"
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

func countManifests(files map[string][]byte) int {
	n := 0
	for k := range files {
		if strings.HasPrefix(k, "shards/") && strings.HasSuffix(k, "/manifest.pb") {
			n++
		}
	}
	return n
}

func countShardManifests(files map[string][]byte, shard string) int {
	prefix := "shards/" + shard + "/bases/"
	n := 0
	for k := range files {
		if strings.HasPrefix(k, prefix) && strings.HasSuffix(k, "/manifest.pb") {
			n++
		}
	}
	return n
}

func latestShardManifests(files map[string][]byte) map[string]string {
	out := map[string]string{}
	for k := range files {
		if !strings.HasPrefix(k, "shards/") || !strings.HasSuffix(k, "/manifest.pb") {
			continue
		}
		rest := strings.TrimPrefix(k, "shards/")
		shard, _, ok := strings.Cut(rest, "/")
		if !ok {
			continue
		}
		if k > out[shard] {
			out[shard] = k
		}
	}
	return out
}

func allShardsAdvanced(before, after map[string]string) bool {
	if len(before) == 0 || len(after) < len(before) {
		return false
	}
	for shard, prev := range before {
		if cur, ok := after[shard]; !ok || cur <= prev {
			return false
		}
	}
	return true
}

func hasKeySuffix(files map[string][]byte, prefix, suffix string) bool {
	for k := range files {
		if strings.HasPrefix(k, prefix) && strings.HasSuffix(k, suffix) {
			return true
		}
	}
	return false
}

func foreignID() [16]byte {
	var id [16]byte
	id[0] = 0x11
	id[6] = 0x40
	id[8] = 0x80
	id[15] = 0x99
	return id
}

func TestBackupMarker(t *testing.T) {
	parallel(t)

	for _, tc := range []struct {
		name string
		mode s3fake.ConditionalCreateMode
		want int
	}{
		{name: "s3_412", mode: s3fake.Conditional412, want: 0},
		{name: "s3_409", mode: s3fake.Conditional409, want: 0},
		{name: "s3_501", mode: s3fake.Conditional501, want: 3},
		{name: "s3_ignore_if_none_match", mode: s3fake.ConditionalIgnore, want: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := s3fake.New(s3fake.Options{Bucket: "m30-bkt", ConditionalMode: tc.mode})
			defer srv.Close()
			dir := t.TempDir()
			if tc.want == 0 {
				s, _ := startBackupServer(t, dir, "s3://m30-bkt/pref", nil, s3Env(srv, false), false)
				if _, ok := srv.RawObject("pref/marker"); !ok {
					t.Fatalf("expected marker created at pref/marker")
				}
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
				if _, ok := srv.RawObject("pref/marker"); ok {
					t.Fatalf("probe marker was not deleted after IgnoreIfNoneMatch rejection")
				}
			}
		})
	}

	t.Run("s3_foreign_marker_exits_3", func(t *testing.T) {
		srv := s3fake.New(s3fake.Options{Bucket: "m30-bkt", ConditionalMode: s3fake.Conditional412})
		defer srv.Close()
		markerBytes := encodeTestMarkerEnvelope(foreignID(), clock.Real{}.Now().UnixNano())
		srv.SetFault(nil)
		// Seed foreign marker via an HTTP PUT to s3fake directly.
		seedS3Object(t, srv, "pref/marker", markerBytes)
		p := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", t.TempDir(), "--backup-url", "s3://m30-bkt/pref"}, s3Env(srv, false))
		code := p.wait(t)
		if code != 3 {
			t.Fatalf("exit code = %d, want 3", code)
		}
		if !hasEvent(p.stdoutLines(), "backup_destination_in_use") {
			t.Fatalf("expected backup_destination_in_use log event, got %v", p.stdoutLines())
		}
	})

	t.Run("s3_quiesce_unreachable_then_foreign_C04", func(t *testing.T) {
		srv := s3fake.New(s3fake.Options{Bucket: "m30-bkt", ConditionalMode: s3fake.Conditional412})
		defer srv.Close()
		srv.SetFault(func(r *http.Request) s3fake.FaultAction {
			if r.Header.Get("X-Test-Seed") == "1" {
				return s3fake.FaultAction{}
			}
			return s3fake.FaultAction{Status: http.StatusServiceUnavailable, Code: "SlowDown", Message: "down"}
		})
		s, _ := startBackupServer(t, t.TempDir(), "s3://m30-bkt/c04", []string{"--quiesce"}, s3Env(srv, false), false)
		eventually(t, "backup_failing logged at unreachable boot", func() bool {
			return hasEvent(s.p.logLines(), "backup_failing")
		})
		// Seed the foreign marker while the server still receives 503 so no
		// concurrent PutExclusive can race ahead of seeding.
		seedS3Object(t, srv, "c04/marker", encodeTestMarkerEnvelope(foreignID(), clock.Real{}.Now().UnixNano()))
		srv.ClearRequests()
		srv.SetFault(nil)
		eventually(t, "backup_destination_in_use logged when foreign marker appears", func() bool {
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
		if _, err := os.Stat(filepath.Join(bdir, "marker")); err != nil {
			t.Fatalf("marker missing: %v", err)
		}
		if code := s.stop(t); code != 0 {
			t.Fatalf("first server exit = %d, want 0", code)
		}
		p2 := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", t.TempDir(), "--backup-url", "file://" + bdir}, nil)
		if code := p2.wait(t); code != 3 {
			t.Fatalf("second DB exit = %d, want 3", code)
		}
		if !hasEvent(p2.stdoutLines(), "backup_destination_in_use") {
			t.Fatalf("expected backup_destination_in_use event, got %v", p2.stdoutLines())
		}
	})

	t.Run("config_invalid_retention", func(t *testing.T) {
		for _, val := range []string{"0 seconds", "999 milliseconds", "2 weeks"} {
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
		eventually(t, "initial base manifests for meta and global", func() bool {
			files := collectBackupDirFiles(t, bdir)
			return countShardManifests(files, "meta") >= 1 && countShardManifests(files, "global") >= 1
		})
		cl.batch(t, sqlStep("INSERT INTO items (id, body) VALUES (1, 'hello-backup')"))

		eventually(t, "file backup ships marker, bases, wal, and watermarks", func() bool {
			files := collectBackupDirFiles(t, bdir)
			_, hasMarker := files["marker"]
			_, hasWM := files["watermarks/single.pb"]
			return hasMarker && hasWM &&
				countShardManifests(files, "meta") >= 1 &&
				countShardManifests(files, "global") >= 1 &&
				hasKeySuffix(files, "shards/global/wal/", ".wal")
		})
		eventually(t, "metrics expose pending bytes and lag", func() bool {
			body := scrapeMetricsText(t, s)
			return strings.Contains(body, "osmia_backup_pending_wal_bytes ") &&
				strings.Contains(body, "osmia_backup_lag_seconds ")
		})
		rows := cl.queryNotRecorded(t, "", "SELECT backup_lag IS NOT NULL FROM system.server")
		if len(rows) != 1 || !rows[0].GetValues()[0].GetBoolValue() {
			t.Fatalf("expected non-NULL system.server.backup_lag, got %v", rows)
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
			eventually(t, "initial global base manifest before wal write", func() bool {
				return countShardManifests(collectS3BackupFiles(srv, "p/"), "global") >= 1
			})
			cl.batch(t, sqlStep("INSERT INTO t (id, v) VALUES (1, 'ok')"))
			if !procrunner.Until(20*time.Second, func() bool {
				files := collectS3BackupFiles(srv, "p/")
				_, hasWM := files["watermarks/single.pb"]
				return hasWM && countShardManifests(files, "global") >= 1 && hasKeySuffix(files, "shards/global/wal/", ".wal")
			}) {
				t.Fatalf("s3 backup ships bases and wal did not happen; keys=%v", srv.Keys())
			}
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
		eventually(t, "initial base manifests for all shards", func() bool {
			files := collectS3BackupFiles(srv, "p/")
			return countManifests(files) >= 10
		})
		initialFiles := collectS3BackupFiles(srv, "p/")
		beforeManifests := latestShardManifests(initialFiles)
		initialObjects := map[string]bool{}
		for k := range initialFiles {
			if strings.Contains(k, "/objects/") {
				initialObjects["p/"+k] = true
			}
		}
		srv.ClearRequests()

		// Advance 156h + 1m with zero client writes; periodic bases cut once
		// per shard across all 10 shards. KV's OldVersionRewriteStartAge (144h)
		// may rewrite an SST during this span, producing a new
		// content-addressed digest, but no existing object in initialObjects
		// may be re-uploaded.
		advanceClock(control, 156*time.Hour+time.Minute)
		eventually(t, "periodic 156h base manifests uploaded", func() bool {
			return allShardsAdvanced(beforeManifests, latestShardManifests(collectS3BackupFiles(srv, "p/")))
		})
		// Count PUT manifest.pb requests per shard across several 1s ticks to
		// catch periodic base storms even when GC deletes superseded gens.
		countManifestPuts := func() map[string]int {
			counts := make(map[string]int, len(beforeManifests))
			for _, req := range srv.Requests() {
				if req.Method != http.MethodPut || !strings.HasSuffix(req.Key, "/manifest.pb") {
					continue
				}
				rest := strings.TrimPrefix(req.Key, "p/shards/")
				shard, _, ok := strings.Cut(rest, "/")
				if ok {
					counts[shard]++
				}
			}
			return counts
		}
		for range 3 {
			advanceClock(control, time.Second)
			procrunner.AssertQuietFor(t, time.Second, "periodic 156h base cut more than once per shard", func() bool {
				counts := countManifestPuts()
				for shard := range beforeManifests {
					if got := counts[shard]; got != 1 {
						t.Logf("shard %s manifest PUT count = %d, want 1", shard, got)
						return false
					}
				}
				return true
			})
		}
		for _, req := range srv.Requests() {
			if req.Method == http.MethodPut && strings.Contains(req.Key, "/objects/") {
				if initialObjects[req.Key] {
					t.Fatalf("unchanged object %s was re-uploaded on periodic base", req.Key)
				}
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
		eventually(t, "initial base manifests", func() bool {
			return countManifests(collectS3BackupFiles(srv, "p/")) >= 10
		})
		cl := newClient(t, s1, entryGRPC)
		cl.execDDL(t, sqlStep("CREATE TABLE big (id INT64, body STRING, PRIMARY KEY (id))"))
		chunk := strings.Repeat("B", 3<<20)
		for i := int64(1); i <= 3; i++ {
			cl.batch(t, sqlStep("INSERT INTO big (id, body) VALUES ($p1, $p2)", int64Value(i), stringValue(chunk)))
		}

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

		// Restart without hold: recovery aborts any unfinished multipart upload
		// and completes the periodic base cleanly.
		s2, ask2 := startBackupServer(t, dataDir, "s3://m30-c20/p", nil, env, true)
		control2 := func(req string) { ask2(req) }
		eventually(t, "incomplete uploads aborted after restart", func() bool {
			return srv.IncompleteCount() == 0
		})
		advanceClock(control2, 156*time.Hour+time.Minute)
		if !procrunner.Until(20*time.Second, func() bool {
			return countShardManifests(collectS3BackupFiles(srv, "p/"), "global") >= 2
		}) {
			t.Fatalf("global manifests did not advance after restart; keys=%v", srv.Keys())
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

			// 2. Trigger periodic base after range erasure (at T0 + 156h past
			// erasure < T0 + 8d), then advance to T0 + retention(1d) + 8d so GC
			// sweeps the pre-erasure bases, WAL, and objects.
			beforeRangeBase := latestShardManifests(listAll())
			clk.step(clk.t0.Add(181 * time.Hour).Sub(clk.now))
			eventually(t, "periodic base cut after range erasure", func() bool {
				return allShardsAdvanced(beforeRangeBase, latestShardManifests(listAll()))
			})
			clk.step(clk.t0.Add(216 * time.Hour).Sub(clk.now)) // total elapsed: 216h = retention(24h) + 8d(192h)
			eventually(t, "range, outbox, and dedup canaries erased within retention + 8d", func() bool {
				return len(findByteMarkers(listAllWithTmp(), rangeCanaries)) == 0
			})

			// 3. Single-row DELETE was already erased locally (> 168h at 216h);
			// cut the next periodic base and advance to retention(1d) + 14d
			// (360h total) to confirm rowCanary is absent from all objects.
			if !procrunner.Until(processLimit, func() bool {
				return len(findByteMarkers(collectOutboxScanFiles(t, s.dataDir), [][]byte{[]byte(rowCanary)})) == 0
			}) {
				t.Fatalf("single-row canary still present locally past 168h")
			}
			beforeRowBase := latestShardManifests(listAll())
			clk.step(clk.t0.Add(337 * time.Hour).Sub(clk.now)) // 156h since last base at 181h
			eventually(t, "periodic base cut after single-row erasure", func() bool {
				return allShardsAdvanced(beforeRowBase, latestShardManifests(listAll()))
			})
			clk.step(clk.t0.Add(360 * time.Hour).Sub(clk.now)) // total: 360h = retention(24h) + 14d(336h)
			eventually(t, "single-row canary erased within retention + 14d", func() bool {
				return len(findByteMarkers(listAllWithTmp(), [][]byte{[]byte(rowCanary)})) == 0
			})
			if code := s.stop(t); code != 0 {
				t.Fatalf("exit = %d, want 0", code)
			}
		})
	}
}
