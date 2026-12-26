package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/testkit/procrunner"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

var fullBundle = flag.Bool("full-bundle", false, "run full 4-target cross-build twice, assert byte equality, and verify 3-way version coherence")

const repoRootRel = "../.."

var (
	tier1BundleOnce   sync.Once
	tier1BundleTmpDir string
	tier1BundlePath   string
	tier1BundleErr    error
)

func cleanupTier1Bundle() {
	if tier1BundleTmpDir != "" {
		if err := os.RemoveAll(tier1BundleTmpDir); err != nil {
			_, _ = fmt.Fprintf(os.Stderr, "sdkbundle test cleanup: %v\n", err)
		}
	}
}

func buildTier1Bundle(t *testing.T) string {
	t.Helper()
	tier1BundleOnce.Do(func() {
		tmp, err := os.MkdirTemp("", "osmia-sdkbundle-tier1-*")
		if err != nil {
			tier1BundleErr = err
			return
		}
		tier1BundleTmpDir = tmp
		prebuiltDir := filepath.Join(tmp, "prebuilt")
		targets, err := parseTargets(defaultTargets)
		if err != nil {
			tier1BundleErr = err
			return
		}
		for _, tgt := range targets {
			for _, bin := range bundleBinNames {
				dst := filepath.Join(prebuiltDir, tgt.dirName(), bin)
				if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
					tier1BundleErr = err
					return
				}
				if err := os.WriteFile(dst, []byte("fixture-"+tgt.dirName()+"-"+bin+"\n"), 0o755); err != nil {
					tier1BundleErr = err
					return
				}
			}
		}
		outDir := filepath.Join(tmp, "out")
		var stderr bytes.Buffer
		cfg := cliConfig{
			outDir:  outDir,
			version: semver("0.1.0"),
			targets: targets,
		}
		if err := setPrebuilt(&cfg, prebuiltDir); err != nil {
			tier1BundleErr = err
			return
		}
		p, err := buildBundle(repoRootRel, cfg, &stderr)
		if err != nil {
			tier1BundleErr = fmt.Errorf("%w\n%s", err, stderr.String())
			return
		}
		tier1BundlePath = p
	})
	if tier1BundleErr != nil {
		t.Fatalf("build tier1 bundle: %v", tier1BundleErr)
	}
	return tier1BundlePath
}

func setPrebuilt(cfg *cliConfig, dir string) error {
	parsed, err := parseArgs([]string{"-out", cfg.outDir, "-version", cfg.version.String(), "-prebuilt-dir", dir}, io.Discard)
	if err != nil {
		return err
	}
	*cfg = parsed
	return nil
}

func TestWriteDeterministicTarGz(t *testing.T) {
	t.Parallel()

	populate := func(t *testing.T, root string, mtime time.Time) {
		t.Helper()
		files := map[string]string{
			"osmia-spec.json":                       `{"schema_version":1,"version":"0.2.0"}` + "\n",
			"proto/osmia/v1/database_service.proto": "syntax = \"proto3\";\n",
			"proto/descriptors/osmia-v1.fds.binpb":  "fds-bytes",
			"spec/sdk-contract/manifest.json":       "{}\n",
			"foo/child.txt":                         "nested\n",
			"foo-bar.txt":                           "sibling-with-hyphen\n",
			"bin/linux_amd64/osmia":                 "bin1",
			"bin/linux_amd64/osmia-sdk-testserver":  "bin2",
			"bin/darwin_arm64/osmia":                "bin3",
			"bin/darwin_arm64/osmia-sdk-testserver": "bin4",
		}
		for rel, body := range files {
			p := filepath.Join(root, filepath.FromSlash(rel))
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				t.Fatalf("mkdir %s: %v", p, err)
			}
			if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
				t.Fatalf("write %s: %v", p, err)
			}
			if err := os.Chtimes(p, mtime, mtime); err != nil {
				t.Fatalf("chtimes %s: %v", p, err)
			}
		}
		if err := os.Chtimes(root, mtime, mtime); err != nil {
			t.Fatalf("chtimes root: %v", err)
		}
	}

	stage1 := t.TempDir()
	stage2 := t.TempDir()
	populate(t, stage1, time.Unix(1_700_000_000, 0).UTC())
	populate(t, stage2, time.Unix(1_750_000_000, 0).UTC())

	out1 := t.TempDir()
	out2 := t.TempDir()
	p1, err := writeDeterministicTarGz(stage1, out1, semver("0.2.0"))
	if err != nil {
		t.Fatalf("write archive 1: %v", err)
	}
	p2, err := writeDeterministicTarGz(stage2, out2, semver("0.2.0"))
	if err != nil {
		t.Fatalf("write archive 2: %v", err)
	}

	if got := filepath.Base(p1); got != "osmia-sdk-spec_0.2.0.tar.gz" {
		t.Fatalf("archive filename = %q, want osmia-sdk-spec_0.2.0.tar.gz", got)
	}

	b1, err := os.ReadFile(p1)
	if err != nil {
		t.Fatalf("read archive 1: %v", err)
	}
	b2, err := os.ReadFile(p2)
	if err != nil {
		t.Fatalf("read archive 2: %v", err)
	}
	if h1, h2 := sha256Hex(b1), sha256Hex(b2); h1 != h2 {
		t.Fatalf("archive bytes differ across distinct dirs/mtimes: sha256 %s != %s", h1, h2)
	}

	gr, err := gzip.NewReader(bytes.NewReader(b1))
	if err != nil {
		t.Fatalf("open gzip: %v", err)
	}
	defer func() {
		if cerr := gr.Close(); cerr != nil {
			t.Errorf("close gzip: %v", cerr)
		}
	}()
	if gr.OS != 255 {
		t.Errorf("gzip Header.OS = %d, want 255", gr.OS)
	}
	if !gr.ModTime.IsZero() {
		t.Errorf("gzip Header.ModTime = %v, want zero", gr.ModTime)
	}
	if gr.Name != "" || gr.Comment != "" {
		t.Errorf("gzip Header Name=%q Comment=%q, want empty", gr.Name, gr.Comment)
	}

	tr := tar.NewReader(gr)
	var names []string
	var rawSortKeys []string
	seenDirs := map[string]bool{}
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("read tar header: %v", err)
		}
		if hdr.Format != tar.FormatUSTAR {
			t.Errorf("entry %q format = %v, want USTAR", hdr.Name, hdr.Format)
		}
		if hdr.Uid != 0 || hdr.Gid != 0 || hdr.Uname != "" || hdr.Gname != "" {
			t.Errorf("entry %q ownership = %d:%d (%q:%q), want 0:0 (\"\":\"\")", hdr.Name, hdr.Uid, hdr.Gid, hdr.Uname, hdr.Gname)
		}
		if !hdr.ModTime.Equal(epochUTC) {
			t.Errorf("entry %q ModTime = %v, want %v", hdr.Name, hdr.ModTime, epochUTC)
		}
		wantMode := int64(0o644)
		if hdr.Typeflag == tar.TypeDir || strings.HasPrefix(hdr.Name, "bin/") {
			wantMode = 0o755
		}
		if hdr.Mode != wantMode {
			t.Errorf("entry %q mode = %#o, want %#o", hdr.Name, hdr.Mode, wantMode)
		}
		key := strings.TrimSuffix(hdr.Name, "/")
		rawSortKeys = append(rawSortKeys, key)
		names = append(names, hdr.Name)
		if hdr.Typeflag == tar.TypeDir {
			seenDirs[key] = true
		} else if parent := path.Dir(key); parent != "." && !seenDirs[parent] {
			t.Errorf("file %q appeared before parent directory %q", hdr.Name, parent)
		}
	}
	if !slices.IsSorted(rawSortKeys) {
		t.Errorf("archive entries are not sorted by relative path: %v", names)
	}
}

func TestWriteDeterministicTarGzRejectsSymlinkAndLeavesNoPartialFile(t *testing.T) {
	t.Parallel()
	stage := t.TempDir()
	target := filepath.Join(t.TempDir(), "target.txt")
	if err := os.WriteFile(target, []byte("secret"), 0o644); err != nil {
		t.Fatalf("write target: %v", err)
	}
	if err := os.Symlink(target, filepath.Join(stage, "link.txt")); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	out := t.TempDir()
	if _, err := writeDeterministicTarGz(stage, out, semver("0.1.0")); err == nil {
		t.Fatal("expected symlink rejection error, got nil")
	}
	entries, err := os.ReadDir(out)
	if err != nil {
		t.Fatalf("readdir out: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected clean output dir on failure, got %v", entries)
	}
}

func TestParseGoogleapisPin(t *testing.T) {
	t.Parallel()
	valid := `# Generated by buf. DO NOT EDIT.
version: v2
deps:
  - name: buf.build/googleapis/googleapis
    commit: 8ac61b9e502343289c8c42b17aa5b245
    digest: b5:0318e73c2dec49c5742f0c119642a5cb
`
	pin, err := parseGoogleapisPin([]byte(valid))
	if err != nil {
		t.Fatalf("valid buf.lock failed: %v", err)
	}
	if pin.commit != "8ac61b9e502343289c8c42b17aa5b245" {
		t.Errorf("commit = %q", pin.commit)
	}
	if pin.digest != "b5:0318e73c2dec49c5742f0c119642a5cb" {
		t.Errorf("digest = %q", pin.digest)
	}

	// Reordered fields, comments, quoted values, and unrelated deps.
	reordered := `version: "v2"
deps:
  - name: buf.build/example/other # comment
    commit: deadbeef
    digest: b5:abcdef
  - digest: 'b5:1234abcd'
    commit: "0123456789abcdef"
    name: "buf.build/googleapis/googleapis"
`
	pin, err = parseGoogleapisPin([]byte(reordered))
	if err != nil {
		t.Fatalf("reordered buf.lock failed: %v", err)
	}
	if pin.commit != "0123456789abcdef" || pin.digest != "b5:1234abcd" {
		t.Errorf("unexpected pin: %+v", pin)
	}

	cases := []struct {
		name    string
		body    string
		wantErr string
	}{
		{"missing googleapis", "version: v2\ndeps:\n  - name: buf.build/other/mod\n    commit: abcdef\n    digest: b5:1234\n", "missing dependency"},
		{"empty commit", "version: v2\ndeps:\n  - name: buf.build/googleapis/googleapis\n    commit: \"\"\n    digest: b5:1234\n", "empty value for commit"},
		{"non-hex commit", "version: v2\ndeps:\n  - name: buf.build/googleapis/googleapis\n    commit: main\n    digest: b5:1234\n", "non-hex commit"},
		{"missing digest", "version: v2\ndeps:\n  - name: buf.build/googleapis/googleapis\n    commit: abcdef\n", "invalid digest"},
		{"invalid digest", "version: v2\ndeps:\n  - name: buf.build/googleapis/googleapis\n    commit: abcdef\n    digest: bad\n", "invalid digest"},
		{"duplicate googleapis", valid + "  - name: buf.build/googleapis/googleapis\n    commit: abcdef\n    digest: b5:1234\n", "more than once"},
		{"wrong version", "version: v1\ndeps:\n", "want v2"},
		{"malformed line", "version: v2\nnot-a-mapping\n", "malformed mapping"},
		{"tab indentation", "version: v2\ndeps:\n\t- name: buf.build/googleapis/googleapis\n", "tab indentation"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := parseGoogleapisPin([]byte(tc.body))
			if err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("%s error = %q, want substring %q", tc.name, err.Error(), tc.wantErr)
			}
		})
	}
}

func TestParseArgsAndPrebuiltValidation(t *testing.T) {
	t.Parallel()

	cfg, err := parseArgs(nil, io.Discard)
	if err != nil {
		t.Fatalf("default parseArgs failed: %v", err)
	}
	if len(cfg.targets) != 4 {
		t.Fatalf("default targets len = %d, want 4", len(cfg.targets))
	}

	invalidArgs := [][]string{
		{"-version", ""},
		{"-version", "v0.1.0"},
		{"-version", "01.0.0"},
		{"-version", "0.1.0-alpha"},
		{"-version", "0.1"},
		{"-targets", ""},
		{"-targets", "linux/amd64,"},
		{"-targets", "linux"},
		{"-targets", "linux/amd64/extra"},
		{"-targets", "linux/amd64,linux/amd64"},
		{"-targets", "../amd64"},
		{"-targets", "linux/amd64_v3"},
		{"-out", ""},
		{"extra-arg"},
	}
	for _, args := range invalidArgs {
		if _, err := parseArgs(args, io.Discard); err == nil {
			t.Errorf("parseArgs(%v) succeeded, want error", args)
		}
	}

	targets, err := parseTargets("linux/amd64")
	if err != nil {
		t.Fatalf("parseTargets: %v", err)
	}
	missing := t.TempDir()
	if err := validatePrebuiltDir(missing, targets); err == nil {
		t.Fatal("validatePrebuiltDir accepted empty dir")
	}
	dir := filepath.Join(missing, "linux_amd64")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "osmia"), []byte("x"), 0o755); err != nil {
		t.Fatalf("write osmia: %v", err)
	}
	if err := validatePrebuiltDir(missing, targets); err == nil {
		t.Fatal("validatePrebuiltDir accepted missing osmia-sdk-testserver")
	}
	realFile := filepath.Join(t.TempDir(), "real")
	if err := os.WriteFile(realFile, []byte("x"), 0o755); err != nil {
		t.Fatalf("write real: %v", err)
	}
	if err := os.Symlink(realFile, filepath.Join(dir, "osmia-sdk-testserver")); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	if err := validatePrebuiltDir(missing, targets); err == nil {
		t.Fatal("validatePrebuiltDir accepted symlinked binary")
	}
}

func TestOfflineBundleConsumerContract(t *testing.T) {
	archivePath := buildTier1Bundle(t)
	extractDir := t.TempDir()
	extractTarGz(t, archivePath, extractDir)

	verifyBundleContents(t, extractDir, "0.1.0", []string{
		"linux_amd64",
		"linux_arm64",
		"darwin_amd64",
		"darwin_arm64",
	})
}

func TestFullBundleDeterminismAndVersionCoherence(t *testing.T) {
	if !*fullBundle {
		t.Skip("pass -full-bundle to execute 4-target cross-build determinism and 3-way version coherence test")
	}

	const wantVersion = "0.1.0"
	repoAbs, err := filepath.Abs(repoRootRel)
	if err != nil {
		t.Fatalf("abs repo root: %v", err)
	}

	runBundle := func(outDir string) (string, []byte) {
		cmd := exec.Command("go", "run", "./tools/sdkbundle", "-out", outDir, "-version", wantVersion)
		cmd.Dir = repoAbs
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			t.Fatalf("sdkbundle failed: %v\nstderr:\n%s", err, stderr.String())
		}
		p := strings.TrimSpace(stdout.String())
		data, err := os.ReadFile(p)
		if err != nil {
			t.Fatalf("read bundle %s: %v", p, err)
		}
		return p, data
	}

	out1 := t.TempDir()
	out2 := t.TempDir()
	p1, b1 := runBundle(out1)
	p2, b2 := runBundle(out2)
	h1, h2 := sha256Hex(b1), sha256Hex(b2)
	t.Logf("archive1=%s sha256=%s size=%d", filepath.Base(p1), h1, len(b1))
	t.Logf("archive2=%s sha256=%s size=%d", filepath.Base(p2), h2, len(b2))
	if h1 != h2 {
		t.Fatalf("twice-generated bundles differ: %s != %s", h1, h2)
	}
	if wantName := "osmia-sdk-spec_" + wantVersion + ".tar.gz"; filepath.Base(p1) != wantName {
		t.Fatalf("archive name = %q, want %q", filepath.Base(p1), wantName)
	}

	extractDir := t.TempDir()
	extractTarGz(t, p1, extractDir)
	verifyBundleContents(t, extractDir, wantVersion, []string{
		"linux_amd64",
		"linux_arm64",
		"darwin_amd64",
		"darwin_arm64",
	})

	hostDir := runtime.GOOS + "_" + runtime.GOARCH
	osmiaBin := filepath.Join(extractDir, "bin", hostDir, "osmia")
	testserverBin := filepath.Join(extractDir, "bin", hostDir, "osmia-sdk-testserver")

	// Start extracted osmia --in-memory and verify GetServerInfoResponse.version
	// using only the descriptor from extracted osmia-v1.fds.binpb.
	serverAddr := startAndAwaitJSONEvent(t, osmiaBin, []string{
		"--in-memory",
		"--data-dir", t.TempDir(),
		"--listen", "127.0.0.1:0",
	}, "server_started", "address")

	v1Files := loadFDS(t, filepath.Join(extractDir, "proto/descriptors/osmia-v1.fds.binpb"))
	respDesc, err := v1Files.FindDescriptorByName("osmia.v1.GetServerInfoResponse")
	if err != nil {
		t.Fatalf("find GetServerInfoResponse descriptor: %v", err)
	}
	respMD, ok := respDesc.(protoreflect.MessageDescriptor)
	if !ok {
		t.Fatalf("GetServerInfoResponse descriptor is %T, want MessageDescriptor", respDesc)
	}

	req, err := http.NewRequestWithContext(
		t.Context(),
		http.MethodPost,
		"http://"+serverAddr+"/osmia.v1.DatabaseService/GetServerInfo",
		bytes.NewReader([]byte("{}")),
	)
	if err != nil {
		t.Fatalf("build GetServerInfo request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	tr := &http.Transport{}
	defer tr.CloseIdleConnections()
	client := &http.Client{Transport: tr}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("call GetServerInfo: %v", err)
	}
	body, readErr := io.ReadAll(resp.Body)
	closeErr := resp.Body.Close()
	if err := errors.Join(readErr, closeErr); err != nil {
		t.Fatalf("read GetServerInfo response: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GetServerInfo HTTP %d: %s", resp.StatusCode, string(body))
	}
	msg := dynamicpb.NewMessage(respMD)
	if err := protojson.Unmarshal(body, msg); err != nil {
		t.Fatalf("unmarshal GetServerInfoResponse via extracted descriptor: %v", err)
	}
	gotVersion := msg.Get(respMD.Fields().ByName("version")).String()
	if gotVersion != wantVersion {
		t.Fatalf("GetServerInfoResponse.version = %q, want %q", gotVersion, wantVersion)
	}

	// Start extracted osmia-sdk-testserver and verify readiness JSON line.
	tsAddr := startAndAwaitJSONEvent(t, testserverBin, []string{"--listen", "127.0.0.1:0"}, "testserver_started", "addr")
	if tsAddr == "" {
		t.Fatal("testserver reported empty addr")
	}
}

func startAndAwaitJSONEvent(t *testing.T, bin string, args []string, wantEvent, addrField string) string {
	t.Helper()
	type eventLine struct {
		raw string
		m   map[string]any
	}
	// Use context.Background so t.Cleanup can stop the process with SIGTERM;
	// t.Context is canceled before t.Cleanup runs, which triggers SIGKILL.
	proc, err := procrunner.Start(context.Background(), procrunner.Command{
		Path:  bin,
		Args:  args,
		Limit: 30 * time.Second,
	}, func(line []byte) eventLine {
		var m map[string]any
		_ = json.Unmarshal(line, &m)
		return eventLine{raw: string(line), m: m}
	})
	if err != nil {
		t.Fatalf("start %s: %v", bin, err)
	}
	t.Cleanup(func() {
		exit, serr := proc.Stop(10 * time.Second)
		if serr != nil {
			t.Errorf("stop %s: %v\nstderr:\n%s", bin, serr, formatLines(proc.Lines(procrunner.Stderr)))
			return
		}
		if exit.Code() != 0 {
			t.Errorf("%s exit code = %d, want 0\nstderr:\n%s", bin, exit.Code(), formatLines(proc.Lines(procrunner.Stderr)))
		}
	})
	lines, outcome := proc.Await(15*time.Second, func(lines []eventLine) bool {
		for _, l := range lines {
			if ev, _ := l.m["event"].(string); ev == wantEvent {
				return true
			}
		}
		return false
	})
	if outcome != procrunner.Done {
		t.Fatalf("%s did not emit %s (outcome=%v)\nstdout:\n%s\nstderr:\n%s",
			bin, wantEvent, outcome, formatLines(lines), formatLines(proc.Lines(procrunner.Stderr)))
	}
	for _, l := range lines {
		if ev, _ := l.m["event"].(string); ev == wantEvent {
			addr, _ := l.m[addrField].(string)
			if addr == "" {
				t.Fatalf("%s %s event missing %s: %s", bin, wantEvent, addrField, l.raw)
			}
			return addr
		}
	}
	t.Fatalf("%s %s event disappeared", bin, wantEvent)
	return ""
}

func formatLines[T any](lines []T) string {
	var b strings.Builder
	for _, l := range lines {
		_, _ = fmt.Fprintf(&b, "%v\n", l)
	}
	return b.String()
}

func verifyBundleContents(t *testing.T, extractDir, wantVersion string, wantTargets []string) {
	t.Helper()

	// 1. Check osmia-spec.json contents and exclusion rules.
	specBytes, err := os.ReadFile(filepath.Join(extractDir, specFileName))
	if err != nil {
		t.Fatalf("read %s: %v", specFileName, err)
	}
	for _, forbidden := range []string{"internal/v1", "osmia/defs/v1", "osmia.sdkcontract.v1"} {
		if bytes.Contains(specBytes, []byte(forbidden)) {
			t.Errorf("%s contains forbidden reference %q", specFileName, forbidden)
		}
	}
	var specDoc struct {
		SchemaVersion uint32 `json:"schema_version"`
		Version       string `json:"version"`
		API           struct {
			Services []struct {
				Name string `json:"name"`
			} `json:"services"`
		} `json:"api"`
	}
	if err := json.Unmarshal(specBytes, &specDoc); err != nil {
		t.Fatalf("unmarshal %s: %v", specFileName, err)
	}
	if specDoc.SchemaVersion != 1 {
		t.Errorf("%s schema_version = %d, want 1", specFileName, specDoc.SchemaVersion)
	}
	if specDoc.Version != wantVersion {
		t.Errorf("%s version = %q, want %q", specFileName, specDoc.Version, wantVersion)
	}
	if len(specDoc.API.Services) != 1 || specDoc.API.Services[0].Name != "DatabaseService" {
		t.Errorf("%s api.services = %+v, want only DatabaseService", specFileName, specDoc.API.Services)
	}
	if _, err := os.Stat(filepath.Join(extractDir, "osmia-sql.tmLanguage.json")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("bundle must not contain osmia-sql.tmLanguage.json")
	}

	// 2. Check target binaries exist and are executable (0755).
	for _, tgt := range wantTargets {
		for _, bin := range bundleBinNames {
			p := filepath.Join(extractDir, "bin", tgt, bin)
			info, err := os.Lstat(p)
			if err != nil {
				t.Errorf("missing binary %s: %v", p, err)
				continue
			}
			if info.Mode().Perm() != 0o755 {
				t.Errorf("binary %s perm = %#o, want 0755", p, info.Mode().Perm())
			}
		}
	}

	// 3. Check exported proto tree.
	protoDir := filepath.Join(extractDir, "proto")
	for _, req := range requiredExportedProtos {
		if _, err := os.Stat(filepath.Join(protoDir, filepath.FromSlash(req))); err != nil {
			t.Errorf("missing exported proto %s: %v", req, err)
		}
	}
	if err := filepath.WalkDir(protoDir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, err := filepath.Rel(protoDir, p)
		if err != nil {
			return err
		}
		slash := filepath.ToSlash(rel)
		for _, prefix := range forbiddenProtoPrefixes {
			if strings.HasPrefix(slash, prefix) {
				t.Errorf("exported proto tree contains forbidden file %s", slash)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("walk proto dir: %v", err)
	}

	// 4. Load all three FileDescriptorSets in strict single-pass topological
	// wire order, then verify with protodesc.NewFiles.
	_ = loadFDS(t, filepath.Join(protoDir, "descriptors/google-rpc.fds.binpb"))
	_ = loadFDS(t, filepath.Join(protoDir, "descriptors/osmia-v1.fds.binpb"))
	sdkFDSPath := filepath.Join(protoDir, "descriptors/osmia-sdk.fds.binpb")
	sdkSet := readFDS(t, sdkFDSPath)
	if err := checkTopologicalOrder(sdkSet); err != nil {
		t.Fatalf("osmia-sdk.fds.binpb topological order: %v", err)
	}
	sdkFiles, err := protodesc.NewFiles(sdkSet)
	if err != nil {
		t.Fatalf("protodesc.NewFiles(osmia-sdk.fds.binpb): %v", err)
	}

	// Falsifiable negative test: reversing file order breaks single-pass
	// topological loading.
	reversed := proto.Clone(sdkSet).(*descriptorpb.FileDescriptorSet)
	slices.Reverse(reversed.File)
	if err := checkTopologicalOrder(reversed); err == nil {
		t.Fatal("checkTopologicalOrder succeeded on reversed osmia-sdk.fds.binpb")
	}

	// Falsifiable negative test: dropping an imported file breaks protodesc.NewFiles.
	dropped := proto.Clone(sdkSet).(*descriptorpb.FileDescriptorSet)
	dropped.File = slices.DeleteFunc(dropped.File, func(fd *descriptorpb.FileDescriptorProto) bool {
		return fd.GetName() == "google/type/date.proto"
	})
	if len(dropped.File) != len(sdkSet.File)-1 {
		t.Fatalf("expected google/type/date.proto in osmia-sdk.fds.binpb")
	}
	if _, err := protodesc.NewFiles(dropped); err == nil {
		t.Fatal("protodesc.NewFiles succeeded after dropping imported google/type/date.proto")
	}

	// 5. Unmarshal manifest.json and every suite JSON via dynamicpb using only
	// descriptors loaded from osmia-sdk.fds.binpb.
	contractDir := filepath.Join(extractDir, filepath.FromSlash(contractSubDir))
	manifestBytes, err := os.ReadFile(filepath.Join(contractDir, manifestFileName))
	if err != nil {
		t.Fatalf("read manifest.json: %v", err)
	}
	manifestDesc := mustMessageDesc(t, sdkFiles, "osmia.sdkcontract.v1.ContractManifest")
	manifestMsg := dynamicpb.NewMessage(manifestDesc)
	unmarshalOpts := protojson.UnmarshalOptions{DiscardUnknown: false}
	if err := unmarshalOpts.Unmarshal(manifestBytes, manifestMsg); err != nil {
		t.Fatalf("dynamicpb unmarshal manifest.json: %v", err)
	}

	suiteDesc := mustMessageDesc(t, sdkFiles, "osmia.sdkcontract.v1.ContractSuite")
	suiteEntries, err := filepath.Glob(filepath.Join(contractDir, "suites", "*.json"))
	if err != nil {
		t.Fatalf("glob suites: %v", err)
	}
	if len(suiteEntries) == 0 {
		t.Fatal("expected at least one suite JSON in spec/sdk-contract/suites/")
	}
	for _, sp := range suiteEntries {
		raw, err := os.ReadFile(sp)
		if err != nil {
			t.Fatalf("read suite %s: %v", sp, err)
		}
		suiteMsg := dynamicpb.NewMessage(suiteDesc)
		if err := unmarshalOpts.Unmarshal(raw, suiteMsg); err != nil {
			t.Fatalf("dynamicpb unmarshal suite %s: %v", filepath.Base(sp), err)
		}
	}
}

func readFDS(t *testing.T, p string) *descriptorpb.FileDescriptorSet {
	t.Helper()
	data, err := os.ReadFile(p)
	if err != nil {
		t.Fatalf("read FDS %s: %v", p, err)
	}
	var set descriptorpb.FileDescriptorSet
	if err := proto.Unmarshal(data, &set); err != nil {
		t.Fatalf("unmarshal FDS %s: %v", p, err)
	}
	return &set
}

func checkTopologicalOrder(set *descriptorpb.FileDescriptorSet) error {
	seen := make(map[string]bool, len(set.GetFile()))
	for _, fd := range set.GetFile() {
		name := fd.GetName()
		for _, dep := range fd.GetDependency() {
			if !seen[dep] {
				return fmt.Errorf("%s imports %s before %s appears in FileDescriptorSet", name, dep, dep)
			}
		}
		seen[name] = true
	}
	return nil
}

func loadFDS(t *testing.T, p string) *protoregistry.Files {
	t.Helper()
	set := readFDS(t, p)
	if err := checkTopologicalOrder(set); err != nil {
		t.Fatalf("%s topological order: %v", filepath.Base(p), err)
	}
	files, err := protodesc.NewFiles(set)
	if err != nil {
		t.Fatalf("protodesc.NewFiles(%s): %v", filepath.Base(p), err)
	}
	return files
}

func mustMessageDesc(t *testing.T, files *protoregistry.Files, fullName protoreflect.FullName) protoreflect.MessageDescriptor {
	t.Helper()
	d, err := files.FindDescriptorByName(fullName)
	if err != nil {
		t.Fatalf("find descriptor %s: %v", fullName, err)
	}
	md, ok := d.(protoreflect.MessageDescriptor)
	if !ok {
		t.Fatalf("descriptor %s is %T, want MessageDescriptor", fullName, d)
	}
	return md
}

func extractTarGz(t *testing.T, archivePath, dstDir string) {
	t.Helper()
	f, err := os.Open(archivePath)
	if err != nil {
		t.Fatalf("open archive %s: %v", archivePath, err)
	}
	defer func() {
		if cerr := f.Close(); cerr != nil {
			t.Errorf("close archive: %v", cerr)
		}
	}()
	gr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatalf("open gzip: %v", err)
	}
	defer func() {
		if cerr := gr.Close(); cerr != nil {
			t.Errorf("close gzip: %v", cerr)
		}
	}()
	tr := tar.NewReader(gr)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return
		}
		if err != nil {
			t.Fatalf("read tar: %v", err)
		}
		clean := strings.TrimSuffix(hdr.Name, "/")
		if !isCleanRelPath(clean) {
			t.Fatalf("unsafe archive path %q", hdr.Name)
		}
		dst := filepath.Join(dstDir, filepath.FromSlash(clean))
		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(dst, fs.FileMode(hdr.Mode)); err != nil {
				t.Fatalf("mkdir %s: %v", dst, err)
			}
		case tar.TypeReg:
			if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
				t.Fatalf("mkdir parent %s: %v", dst, err)
			}
			out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, fs.FileMode(hdr.Mode))
			if err != nil {
				t.Fatalf("create %s: %v", dst, err)
			}
			_, copyErr := io.Copy(out, tr)
			chmodErr := out.Chmod(fs.FileMode(hdr.Mode))
			if err := errors.Join(copyErr, chmodErr, out.Close()); err != nil {
				t.Fatalf("write %s: %v", dst, err)
			}
		default:
			t.Fatalf("unexpected tar type %d for %q", hdr.Typeflag, hdr.Name)
		}
	}
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
