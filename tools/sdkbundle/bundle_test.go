package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"debug/buildinfo"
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
	wantTopLevelEntries = []string{
		"bin",
		"osmia-spec.json",
		"proto",
		"spec",
	}

	wantProtoFiles = []string{
		"descriptors/google-rpc.fds.binpb",
		"descriptors/osmia-sdk.fds.binpb",
		"descriptors/osmia-v1.fds.binpb",
		"google/rpc/code.proto",
		"google/rpc/error_details.proto",
		"google/rpc/status.proto",
		"google/type/date.proto",
		"osmia/sdkcontract/v1/contract.proto",
		"osmia/v1/database_service.proto",
		"osmia/v1/test_service.proto",
	}

	wantGoogleRPCFDSFiles = []string{
		"google/protobuf/any.proto",
		"google/protobuf/duration.proto",
		"google/rpc/error_details.proto",
		"google/rpc/status.proto",
	}

	wantOsmiaV1FDSFiles = []string{
		"google/protobuf/duration.proto",
		"google/protobuf/struct.proto",
		"google/protobuf/timestamp.proto",
		"google/type/date.proto",
		"osmia/v1/database_service.proto",
		"osmia/v1/test_service.proto",
	}

	wantOsmiaSDKFDSFiles = []string{
		"google/protobuf/duration.proto",
		"google/protobuf/struct.proto",
		"google/protobuf/timestamp.proto",
		"google/rpc/code.proto",
		"google/type/date.proto",
		"osmia/sdkcontract/v1/contract.proto",
		"osmia/v1/database_service.proto",
		"osmia/v1/test_service.proto",
	}
)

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
		cfg := cliConfig{
			outDir:  outDir,
			version: semver("0.1.0"),
			targets: targets,
		}
		if err := setPrebuilt(&cfg, prebuiltDir); err != nil {
			tier1BundleErr = err
			return
		}
		p, err := buildBundle(repoRootRel, cfg)
		if err != nil {
			tier1BundleErr = err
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
	for _, p := range []string{p1, p2} {
		info, err := os.Stat(p)
		if err != nil {
			t.Fatalf("stat %s: %v", p, err)
		}
		if perm := info.Mode().Perm(); perm != 0o644 {
			t.Errorf("archive %s perm = %#o, want 0644", filepath.Base(p), perm)
		}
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
		if hdr.Typeflag == tar.TypeDir && !strings.HasSuffix(hdr.Name, "/") {
			t.Errorf("directory entry %q missing trailing /", hdr.Name)
		}
		if hdr.Typeflag == tar.TypeReg && strings.HasSuffix(hdr.Name, "/") {
			t.Errorf("file entry %q has unexpected trailing /", hdr.Name)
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

func TestWriteDeterministicTarGzAtomicCleanupAndPreserveExisting(t *testing.T) {
	t.Parallel()
	out := t.TempDir()
	const archiveName = "osmia-sdk-spec_0.1.0.tar.gz"
	existingPath := filepath.Join(out, archiveName)
	const wantOriginal = "original-bundle-bytes"
	if err := os.WriteFile(existingPath, []byte(wantOriginal), 0o644); err != nil {
		t.Fatalf("write existing archive: %v", err)
	}

	// Build a path exceeding USTAR's 255-byte prefix+name limit so
	// tw.WriteHeader fails after os.CreateTemp has created the temp file.
	stage := t.TempDir()
	tooLongRel := filepath.Join(strings.Repeat("a", 120), strings.Repeat("b", 120), strings.Repeat("c", 50)+".txt")
	fullPath := filepath.Join(stage, tooLongRel)
	if err := os.MkdirAll(filepath.Dir(fullPath), 0o755); err != nil {
		t.Fatalf("mkdir long path: %v", err)
	}
	if err := os.WriteFile(fullPath, []byte("payload"), 0o644); err != nil {
		t.Fatalf("write long file: %v", err)
	}

	if _, err := writeDeterministicTarGz(stage, out, semver("0.1.0")); err == nil {
		t.Fatal("expected USTAR header failure, got nil")
	}

	gotBytes, err := os.ReadFile(existingPath)
	if err != nil {
		t.Fatalf("read existing archive: %v", err)
	}
	if string(gotBytes) != wantOriginal {
		t.Fatalf("existing archive = %q, want %q", string(gotBytes), wantOriginal)
	}

	entries, err := os.ReadDir(out)
	if err != nil {
		t.Fatalf("readdir out: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != archiveName {
		var names []string
		for _, e := range entries {
			names = append(names, e.Name())
		}
		t.Fatalf("unexpected files in out dir after failed write: %v, want only [%s]", names, archiveName)
	}
}

func TestEmptyDirectoriesOmitted(t *testing.T) {
	t.Parallel()

	populate := func(t *testing.T, root string) {
		t.Helper()
		p := filepath.Join(root, "spec", "manifest.json")
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		if err := os.WriteFile(p, []byte("{}\n"), 0o644); err != nil {
			t.Fatalf("write: %v", err)
		}
	}

	stageClean := t.TempDir()
	stageWithEmpty := t.TempDir()
	populate(t, stageClean)
	populate(t, stageWithEmpty)
	for _, emptyDir := range []string{"empty", filepath.Join("spec", "empty", "sub")} {
		if err := os.MkdirAll(filepath.Join(stageWithEmpty, emptyDir), 0o755); err != nil {
			t.Fatalf("mkdir empty %s: %v", emptyDir, err)
		}
	}

	pClean, err := writeDeterministicTarGz(stageClean, t.TempDir(), semver("0.1.0"))
	if err != nil {
		t.Fatalf("archive clean: %v", err)
	}
	pEmpty, err := writeDeterministicTarGz(stageWithEmpty, t.TempDir(), semver("0.1.0"))
	if err != nil {
		t.Fatalf("archive with empty dirs: %v", err)
	}

	bClean, err := os.ReadFile(pClean)
	if err != nil {
		t.Fatalf("read clean archive: %v", err)
	}
	bEmpty, err := os.ReadFile(pEmpty)
	if err != nil {
		t.Fatalf("read empty-dir archive: %v", err)
	}
	if h1, h2 := sha256Hex(bClean), sha256Hex(bEmpty); h1 != h2 {
		t.Fatalf("empty directories changed archive sha256: %s != %s", h1, h2)
	}

	dst := t.TempDir()
	if err := copyTree(stageWithEmpty, dst, 0o644); err != nil {
		t.Fatalf("copyTree: %v", err)
	}
	for _, emptyDir := range []string{"empty", filepath.Join("spec", "empty")} {
		if _, err := os.Lstat(filepath.Join(dst, emptyDir)); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("copyTree created empty directory %s (err=%v)", emptyDir, err)
		}
	}
	if _, err := os.Lstat(filepath.Join(dst, "spec", "manifest.json")); err != nil {
		t.Errorf("copyTree did not copy regular file: %v", err)
	}
}

func TestCopyTreeAndCopyRegularFileRejectSymlink(t *testing.T) {
	t.Parallel()
	target := filepath.Join(t.TempDir(), "target.txt")
	if err := os.WriteFile(target, []byte("secret"), 0o644); err != nil {
		t.Fatalf("write target: %v", err)
	}

	srcDir := t.TempDir()
	linkPath := filepath.Join(srcDir, "link.txt")
	if err := os.Symlink(target, linkPath); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	if err := copyTree(srcDir, t.TempDir(), 0o644); err == nil {
		t.Fatal("copyTree accepted symlink, want error")
	}
	if err := copyRegularFile(linkPath, filepath.Join(t.TempDir(), "out.txt"), 0o644); err == nil {
		t.Fatal("copyRegularFile accepted symlink, want error")
	}
}

func TestVerifyExportedProtos(t *testing.T) {
	t.Parallel()
	makeValid := func(t *testing.T) string {
		t.Helper()
		dir := t.TempDir()
		for _, rel := range requiredExportedProtos {
			p := filepath.Join(dir, filepath.FromSlash(rel))
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				t.Fatalf("mkdir %s: %v", rel, err)
			}
			if err := os.WriteFile(p, []byte("syntax = \"proto3\";\n"), 0o644); err != nil {
				t.Fatalf("write %s: %v", rel, err)
			}
		}
		return dir
	}

	if err := verifyExportedProtos(makeValid(t)); err != nil {
		t.Fatalf("valid export rejected: %v", err)
	}

	missingDir := makeValid(t)
	if err := os.Remove(filepath.Join(missingDir, "google/type/date.proto")); err != nil {
		t.Fatalf("remove required proto: %v", err)
	}
	if err := verifyExportedProtos(missingDir); err == nil || !strings.Contains(err.Error(), "required proto missing") {
		t.Fatalf("missing proto error = %v, want substring 'required proto missing'", err)
	}

	for _, forbidden := range []string{"osmia/defs/v1/reasons.proto", "internal/v1/entry.proto"} {
		t.Run(forbidden, func(t *testing.T) {
			t.Parallel()
			dir := makeValid(t)
			p := filepath.Join(dir, filepath.FromSlash(forbidden))
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				t.Fatalf("mkdir %s: %v", forbidden, err)
			}
			if err := os.WriteFile(p, []byte("syntax = \"proto3\";\n"), 0o644); err != nil {
				t.Fatalf("write %s: %v", forbidden, err)
			}
			if err := verifyExportedProtos(dir); err == nil || !strings.Contains(err.Error(), "forbidden proto exported") {
				t.Fatalf("forbidden proto %s error = %v, want substring 'forbidden proto exported'", forbidden, err)
			}
		})
	}
}

func TestCheckRepoRoot(t *testing.T) {
	t.Parallel()
	required := []string{"go.mod", "buf.yaml", "buf.lock", contractSubDir + "/" + manifestFileName}
	makeValid := func(t *testing.T) string {
		t.Helper()
		root := t.TempDir()
		for _, rel := range required {
			p := filepath.Join(root, filepath.FromSlash(rel))
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				t.Fatalf("mkdir %s: %v", rel, err)
			}
			if err := os.WriteFile(p, []byte("ok\n"), 0o644); err != nil {
				t.Fatalf("write %s: %v", rel, err)
			}
		}
		return root
	}

	if err := checkRepoRoot(makeValid(t)); err != nil {
		t.Fatalf("valid repo root rejected: %v", err)
	}

	for _, rel := range required {
		t.Run("missing_"+rel, func(t *testing.T) {
			t.Parallel()
			root := makeValid(t)
			if err := os.Remove(filepath.Join(root, filepath.FromSlash(rel))); err != nil {
				t.Fatalf("remove %s: %v", rel, err)
			}
			if err := checkRepoRoot(root); err == nil || !strings.Contains(err.Error(), rel) {
				t.Fatalf("missing %s error = %v, want path %q", rel, err, rel)
			}
		})
	}

	dirInstead := makeValid(t)
	lockPath := filepath.Join(dirInstead, "buf.lock")
	if err := os.Remove(lockPath); err != nil {
		t.Fatalf("remove buf.lock: %v", err)
	}
	if err := os.Mkdir(lockPath, 0o755); err != nil {
		t.Fatalf("mkdir buf.lock: %v", err)
	}
	if err := checkRepoRoot(dirInstead); err == nil || !strings.Contains(err.Error(), "expected file") {
		t.Fatalf("directory buf.lock error = %v, want substring 'expected file'", err)
	}
}

func TestBuildBundleRejectsBadPrebuiltDir(t *testing.T) {
	t.Parallel()
	cfg, err := parseArgs([]string{
		"-out", t.TempDir(),
		"-version", "0.1.0",
		"-targets", "linux/amd64",
		"-prebuilt-dir", t.TempDir(),
	}, io.Discard)
	if err != nil {
		t.Fatalf("parseArgs: %v", err)
	}
	if _, err := buildBundle(repoRootRel, cfg); err == nil || !strings.Contains(err.Error(), "prebuilt binary") {
		t.Fatalf("buildBundle with empty prebuilt dir error = %v, want substring 'prebuilt binary'", err)
	}
}

func newFixtureRepo(t *testing.T) string {
	t.Helper()
	repoAbs, err := filepath.Abs(repoRootRel)
	if err != nil {
		t.Fatalf("abs repo root: %v", err)
	}
	tmpRepo := t.TempDir()
	for _, name := range []string{"go.mod", "go.sum", "buf.yaml", "buf.lock", "tools", "internal", "defs", "proto", "spec"} {
		if err := os.Symlink(filepath.Join(repoAbs, name), filepath.Join(tmpRepo, name)); err != nil {
			t.Fatalf("symlink %s: %v", name, err)
		}
	}
	return tmpRepo
}

func newFixturePrebuilt(t *testing.T) string {
	t.Helper()
	prebuiltDir := t.TempDir()
	for _, bin := range bundleBinNames {
		dst := filepath.Join(prebuiltDir, "linux_amd64", bin)
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			t.Fatalf("mkdir prebuilt: %v", err)
		}
		if err := os.WriteFile(dst, []byte("x"), 0o755); err != nil {
			t.Fatalf("write prebuilt: %v", err)
		}
	}
	return prebuiltDir
}

func TestBuildBundleContractCheckFailure(t *testing.T) {
	t.Parallel()
	tmpRepo := newFixtureRepo(t)
	if err := os.Remove(filepath.Join(tmpRepo, "spec")); err != nil {
		t.Fatalf("remove spec symlink: %v", err)
	}
	badManifest := filepath.Join(tmpRepo, filepath.FromSlash(contractSubDir), manifestFileName)
	if err := os.MkdirAll(filepath.Dir(badManifest), 0o755); err != nil {
		t.Fatalf("mkdir bad manifest dir: %v", err)
	}
	if err := os.WriteFile(badManifest, []byte(`{"invalid": true}`+"\n"), 0o644); err != nil {
		t.Fatalf("write bad manifest: %v", err)
	}

	outDir := t.TempDir()
	cfg, err := parseArgs([]string{
		"-out", outDir,
		"-version", "0.1.0",
		"-targets", "linux/amd64",
		"-prebuilt-dir", newFixturePrebuilt(t),
	}, io.Discard)
	if err != nil {
		t.Fatalf("parseArgs: %v", err)
	}

	_, err = buildBundle(tmpRepo, cfg)
	if err == nil {
		t.Fatal("buildBundle succeeded with invalid manifest.json, want error")
	}
	for _, want := range []string{"pre-flight sdkcontractcheck", "stdout:", "manifest.json:"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error missing %q:\n%v", want, err)
		}
	}
	outEntries, rerr := os.ReadDir(outDir)
	if rerr != nil {
		t.Fatalf("readdir out: %v", rerr)
	}
	if len(outEntries) != 0 {
		t.Fatalf("expected empty out dir on failed pre-flight, got %v", outEntries)
	}
}

func TestBuildBundleDefgenFailure(t *testing.T) {
	t.Parallel()
	tmpRepo := newFixtureRepo(t)
	if err := os.Remove(filepath.Join(tmpRepo, "defs")); err != nil {
		t.Fatalf("remove defs symlink: %v", err)
	}
	badDefs := filepath.Join(tmpRepo, "defs", "reasons.txtpb")
	if err := os.MkdirAll(filepath.Dir(badDefs), 0o755); err != nil {
		t.Fatalf("mkdir bad defs dir: %v", err)
	}
	if err := os.WriteFile(badDefs, []byte("not valid textproto\n"), 0o644); err != nil {
		t.Fatalf("write bad reasons.txtpb: %v", err)
	}

	outDir := t.TempDir()
	cfg, err := parseArgs([]string{
		"-out", outDir,
		"-version", "0.1.0",
		"-targets", "linux/amd64",
		"-prebuilt-dir", newFixturePrebuilt(t),
	}, io.Discard)
	if err != nil {
		t.Fatalf("parseArgs: %v", err)
	}

	_, err = buildBundle(tmpRepo, cfg)
	if err == nil {
		t.Fatal("buildBundle succeeded with broken defs/, want defgen error")
	}
	if !strings.Contains(err.Error(), "pre-flight defgen -export") {
		t.Errorf("error missing %q:\n%v", "pre-flight defgen -export", err)
	}
	if strings.Contains(err.Error(), "pre-flight sdkcontractcheck") {
		t.Errorf("expected sdkcontractcheck to pass, got:\n%v", err)
	}
	outEntries, rerr := os.ReadDir(outDir)
	if rerr != nil {
		t.Fatalf("readdir out: %v", rerr)
	}
	if len(outEntries) != 0 {
		t.Fatalf("expected empty out dir on defgen failure, got %v", outEntries)
	}
}

// joinedError is the form of an error that errors.Join returns.
type joinedError interface {
	error
	Unwrap() []error
}

// leafErrors returns the errors that the joins of err hold.
func leafErrors(err error) []error {
	joined, ok := errors.AsType[joinedError](err)
	if !ok {
		return []error{err}
	}
	var leaves []error
	for _, e := range joined.Unwrap() {
		leaves = append(leaves, leafErrors(e)...)
	}
	return leaves
}

func TestBuildBundleBufFailure(t *testing.T) {
	t.Parallel()

	t.Run("corrupt_buf_yaml", func(t *testing.T) {
		t.Parallel()
		tmpRepo := newFixtureRepo(t)
		bufYAML := filepath.Join(tmpRepo, "buf.yaml")
		if err := os.Remove(bufYAML); err != nil {
			t.Fatalf("remove buf.yaml symlink: %v", err)
		}
		if err := os.WriteFile(bufYAML, []byte("version: invalid\n"), 0o644); err != nil {
			t.Fatalf("write corrupt buf.yaml: %v", err)
		}

		outDir := t.TempDir()
		cfg, err := parseArgs([]string{
			"-out", outDir,
			"-version", "0.1.0",
			"-targets", "linux/amd64",
			"-prebuilt-dir", newFixturePrebuilt(t),
		}, io.Discard)
		if err != nil {
			t.Fatalf("parseArgs: %v", err)
		}

		_, err = buildBundle(tmpRepo, cfg)
		if err == nil {
			t.Fatal("buildBundle succeeded with corrupt buf.yaml, want buf error")
		}
		// defgen -export also runs buf build, so the joined text holds
		// "decode buf.yaml" even when no worker reached buf. Check each error
		// by itself.
		leaves := leafErrors(err)
		for _, prefix := range []string{
			"pre-flight defgen -export: ",
			"export repository protos: ",
			"build osmia-v1.fds.binpb: ",
			"build osmia-sdk.fds.binpb: ",
		} {
			i := slices.IndexFunc(leaves, func(e error) bool { return strings.HasPrefix(e.Error(), prefix) })
			if i < 0 {
				t.Errorf("no error with prefix %q:\n%v", prefix, err)
				continue
			}
			if want := "decode buf.yaml"; !strings.Contains(leaves[i].Error(), want) {
				t.Errorf("error with prefix %q missing %q:\n%v", prefix, want, leaves[i])
			}
		}
		if strings.Contains(err.Error(), "pre-flight sdkcontractcheck") {
			t.Errorf("expected sdkcontractcheck to pass, got:\n%v", err)
		}
		outEntries, rerr := os.ReadDir(outDir)
		if rerr != nil {
			t.Fatalf("readdir out: %v", rerr)
		}
		if len(outEntries) != 0 {
			t.Fatalf("expected empty out dir on buf failure, got %v", outEntries)
		}
	})

	t.Run("unresolvable_googleapis_pin", func(t *testing.T) {
		t.Parallel()
		repoAbs, err := filepath.Abs(repoRootRel)
		if err != nil {
			t.Fatalf("abs repo root: %v", err)
		}
		bogusPin := googleapisPin{
			commit: strings.Repeat("0", 32),
			digest: "b5:" + strings.Repeat("0", 32),
		}
		err = exportProtosAndDescriptors(repoAbs, bogusPin, t.TempDir(), t.TempDir(), cleanToolEnv(os.Environ()))
		if err == nil {
			t.Fatal("exportProtosAndDescriptors succeeded with unresolvable pin, want error")
		}
		want := "export pinned " + googleapisModule + " protos"
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error missing %q:\n%v", want, err)
		}
		for _, unwanted := range []string{
			"export repository protos",
			"build osmia-v1.fds.binpb",
			"build osmia-sdk.fds.binpb",
		} {
			if strings.Contains(err.Error(), unwanted) {
				t.Errorf("unexpected error %q:\n%v", unwanted, err)
			}
		}
	})
}

func TestRunCmdIncludesStdoutAndStderrOnFailure(t *testing.T) {
	t.Parallel()
	err := runCmd(".", nil, "sh", "-c", "echo out-marker; echo err-marker >&2; exit 7")
	if err == nil {
		t.Fatal("expected command failure error, got nil")
	}
	exitErr, ok := errors.AsType[*exec.ExitError](err)
	if !ok {
		t.Fatalf("error does not wrap *exec.ExitError: %v", err)
	}
	if exitErr.ExitCode() != 7 {
		t.Errorf("exit code = %d, want 7", exitErr.ExitCode())
	}
	for _, want := range []string{"stdout:\nout-marker", "stderr:\nerr-marker"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error missing %q:\n%v", want, err)
		}
	}
}

func TestBuildEnvPinning(t *testing.T) {
	t.Parallel()
	hostile := []string{
		"PATH=/usr/bin",
		"CGO_ENABLED=1",
		"GOOS=windows",
		"GOARCH=386",
		"GOFLAGS=-tags=osmiatest",
		"GOENV=/nonexistent",
		"GOAMD64=v3",
		"GOARM64=v9.0",
		"GOEXPERIMENT=arenas",
		"GOFIPS140=latest",
	}

	assertEnv := func(t *testing.T, env []string, want map[string]string) {
		t.Helper()
		seen := map[string]int{}
		got := map[string]string{}
		for _, kv := range env {
			k, v, _ := strings.Cut(kv, "=")
			seen[k]++
			got[k] = v
		}
		for k, wantVal := range want {
			if seen[k] != 1 {
				t.Errorf("env %s appeared %d times, want 1", k, seen[k])
			}
			if got[k] != wantVal {
				t.Errorf("env %s = %q, want %q", k, got[k], wantVal)
			}
		}
	}

	assertEnv(t, cleanToolEnv(hostile), map[string]string{
		"PATH":         "/usr/bin",
		"GOFLAGS":      "",
		"GOENV":        "off",
		"GOEXPERIMENT": "",
		"GOFIPS140":    "off",
	})
	assertEnv(t, targetBuildEnv(hostile, buildTarget{goos: "darwin", goarch: "arm64"}), map[string]string{
		"PATH":         "/usr/bin",
		"CGO_ENABLED":  "0",
		"GOOS":         "darwin",
		"GOARCH":       "arm64",
		"GOFLAGS":      "",
		"GOENV":        "off",
		"GOAMD64":      "v1",
		"GOARM64":      "v8.0",
		"GOEXPERIMENT": "",
		"GOFIPS140":    "off",
	})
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

	// Reordered fields, comments, quoted values, CRLF, and unrelated deps.
	reordered := "version: \"v2\"\r\ndeps:\r\n  - name: buf.build/example/other # comment\r\n    commit: deadbeef\r\n    digest: b5:abcdef\r\n    extra:\r\n  - digest: 'b5:1234abcd'\r\n    commit: \"0123456789abcdef\"\r\n    name: \"buf.build/googleapis/googleapis\"\r\n"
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
		{"missing version", "deps:\n  - name: buf.build/googleapis/googleapis\n    commit: abcdef\n    digest: b5:1234\n", "missing version: v2"},
		{"wrong version", "version: v1\ndeps:\n", "want v2"},
		{"inline deps value", "version: v2\ndeps: []\n", "deps must be a YAML sequence"},
		{"indented outside deps", "version: v2\n  foo: bar\n", "unexpected indented entry"},
		{"inconsistent sequence indent", "version: v2\ndeps:\n  - name: buf.build/other/mod\n    commit: abcdef\n    digest: b5:1234\n    - name: buf.build/googleapis/googleapis\n", "inconsistent sequence indentation"},
		{"malformed dep entry", "version: v2\ndeps:\n  - not-a-mapping\n", "malformed dep entry"},
		{"dedented dep field", "version: v2\ndeps:\n  - name: buf.build/googleapis/googleapis\n  commit: abcdef\n", "malformed dep field"},
		{"malformed dep field", "version: v2\ndeps:\n  - name: buf.build/googleapis/googleapis\n    not-a-mapping\n", "malformed dep field"},
		{"missing googleapis", "version: v2\ndeps:\n  - name: buf.build/other/mod\n    commit: abcdef\n    digest: b5:1234\n", "missing dependency"},
		{"empty name", "version: v2\ndeps:\n  - name: \"\"\n", "empty value for name"},
		{"empty commit", "version: v2\ndeps:\n  - name: buf.build/googleapis/googleapis\n    commit: \"\"\n    digest: b5:1234\n", "empty value for commit"},
		{"empty digest", "version: v2\ndeps:\n  - name: buf.build/googleapis/googleapis\n    commit: abcdef\n    digest: \"\"\n", "empty value for digest"},
		{"duplicate name", "version: v2\ndeps:\n  - name: buf.build/googleapis/googleapis\n    name: buf.build/other/mod\n", "duplicate field name"},
		{"duplicate commit", "version: v2\ndeps:\n  - name: buf.build/googleapis/googleapis\n    commit: abcdef\n    commit: deadbeef\n", "duplicate field commit"},
		{"duplicate digest", "version: v2\ndeps:\n  - name: buf.build/googleapis/googleapis\n    commit: abcdef\n    digest: b5:1234\n    digest: b5:5678\n", "duplicate field digest"},
		{"non-hex commit", "version: v2\ndeps:\n  - name: buf.build/googleapis/googleapis\n    commit: main\n    digest: b5:1234\n", "non-hex commit"},
		{"missing digest", "version: v2\ndeps:\n  - name: buf.build/googleapis/googleapis\n    commit: abcdef\n", "invalid digest"},
		{"invalid digest", "version: v2\ndeps:\n  - name: buf.build/googleapis/googleapis\n    commit: abcdef\n    digest: bad\n", "invalid digest"},
		{"duplicate googleapis", valid + "  - name: buf.build/googleapis/googleapis\n    commit: abcdef\n    digest: b5:1234\n", "more than once"},
		{"malformed line", "version: v2\nnot-a-mapping\n", "malformed mapping"},
		{"tab indentation", "version: v2\ndeps:\n\t- name: buf.build/googleapis/googleapis\n", "tab indentation"},
		{"field before dep item", "version: v2\ndeps:\n    foo: bar\n", "malformed dep field"},
		{"empty key", "version: v2\ndeps:\n  - name: buf.build/googleapis/googleapis\n    commit: abcdef\n    digest: b5:1234\n    : x\n", "malformed dep field"},
		{"empty digest algorithm", "version: v2\ndeps:\n  - name: buf.build/googleapis/googleapis\n    commit: abcdef\n    digest: :1234\n", "invalid digest"},
		{"indented entry after deps", "version: v2\ndeps:\n  - name: buf.build/googleapis/googleapis\n    commit: abcdef\n    digest: b5:1234\nother:\n  nested: val\n", "unexpected indented entry"},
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

func TestRenderGoogleapisLock(t *testing.T) {
	t.Parallel()
	multiDep := `version: v2
deps:
  - name: buf.build/example/other
    commit: deadbeef
    digest: b5:abcdef
  - name: buf.build/googleapis/googleapis
    commit: 0123456789abcdef
    digest: b5:1234abcd
`
	pin, err := parseGoogleapisPin([]byte(multiDep))
	if err != nil {
		t.Fatalf("parseGoogleapisPin: %v", err)
	}
	rendered := string(renderGoogleapisLock(pin))
	want := "version: v2\ndeps:\n  - name: buf.build/googleapis/googleapis\n    commit: 0123456789abcdef\n    digest: b5:1234abcd\n"
	if rendered != want {
		t.Fatalf("rendered lock =\n%s\nwant:\n%s", rendered, want)
	}
	roundTrip, err := parseGoogleapisPin([]byte(rendered))
	if err != nil {
		t.Fatalf("round-trip parseGoogleapisPin: %v", err)
	}
	if roundTrip != pin {
		t.Fatalf("round-trip pin = %+v, want %+v", roundTrip, pin)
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
		{"-version", "1..0"},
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
	t.Parallel()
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

	sdkbundleBin := filepath.Join(t.TempDir(), "sdkbundle")
	if err := runCmd(repoAbs, nil, "go", "build", "-o", sdkbundleBin, "./tools/sdkbundle"); err != nil {
		t.Fatalf("build sdkbundle: %v", err)
	}

	runBundle := func(outDir string, extraEnv []string, targets ...string) (string, []byte) {
		args := []string{"-out", outDir, "-version", wantVersion}
		if len(targets) > 0 {
			args = append(args, "-targets", strings.Join(targets, ","))
		}
		cmd := exec.Command(sdkbundleBin, args...)
		cmd.Dir = repoAbs
		if len(extraEnv) > 0 {
			cmd.Env = replaceEnv(os.Environ(), extraEnv...)
		}
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			t.Fatalf("sdkbundle %v failed: %v\nstdout:\n%s\nstderr:\n%s", args, err, stdout.String(), stderr.String())
		}
		p := strings.TrimSpace(stdout.String())
		data, err := os.ReadFile(p)
		if err != nil {
			t.Fatalf("read bundle %s: %v", p, err)
		}
		return p, data
	}

	p1, b1 := runBundle(t.TempDir(), nil)
	p2, b2 := runBundle(t.TempDir(), nil)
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
	allTargets := []string{
		"linux_amd64",
		"linux_arm64",
		"darwin_amd64",
		"darwin_arm64",
	}
	verifyBundleContents(t, extractDir, wantVersion, allTargets)

	for _, tgtDir := range allTargets {
		wantOS, wantArch, _ := strings.Cut(tgtDir, "_")
		for _, bin := range bundleBinNames {
			verifyBinaryBuildInfo(t, filepath.Join(extractDir, "bin", tgtDir, bin), wantOS, wantArch)
		}
	}

	// Hostile ambient Go environment variables must not leak into builds.
	cleanOnePath, cleanOneBytes := runBundle(t.TempDir(), nil, "linux/amd64")
	hostileOnePath, hostileOneBytes := runBundle(t.TempDir(), []string{
		"GOFLAGS=-tags=osmiatest",
		"GOAMD64=v3",
		"GOENV=/nonexistent",
		"GOEXPERIMENT=",
		"GOFIPS140=latest",
	}, "linux/amd64")
	hClean, hHostile := sha256Hex(cleanOneBytes), sha256Hex(hostileOneBytes)
	t.Logf("clean_linux_amd64=%s sha256=%s hostile_linux_amd64=%s sha256=%s",
		filepath.Base(cleanOnePath), hClean, filepath.Base(hostileOnePath), hHostile)
	if hClean != hHostile {
		t.Fatalf("hostile env altered archive bytes: clean=%s hostile=%s", hClean, hHostile)
	}
	hostileExtract := t.TempDir()
	extractTarGz(t, hostileOnePath, hostileExtract)
	for _, bin := range bundleBinNames {
		verifyBinaryBuildInfo(t, filepath.Join(hostileExtract, "bin", "linux_amd64", bin), "linux", "amd64")
	}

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

	_, v1Files := verifyFDSSet(
		t,
		filepath.Join(extractDir, "proto/descriptors/osmia-v1.fds.binpb"),
		wantOsmiaV1FDSFiles,
		[]protoreflect.FullName{"osmia.v1.DatabaseService", "osmia.v1.GetServerInfoResponse", "osmia.v1.TestService"},
	)
	respMD := mustMessageDesc(t, v1Files, "osmia.v1.GetServerInfoResponse")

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

func verifyBinaryBuildInfo(t *testing.T, binPath, wantOS, wantArch string) {
	t.Helper()
	info, err := buildinfo.ReadFile(binPath)
	if err != nil {
		t.Fatalf("buildinfo.ReadFile(%s): %v", binPath, err)
	}
	settings := make(map[string]string, len(info.Settings))
	for _, s := range info.Settings {
		settings[s.Key] = s.Value
	}
	checks := map[string]string{
		"GOOS":        wantOS,
		"GOARCH":      wantArch,
		"CGO_ENABLED": "0",
		"-trimpath":   "true",
	}
	switch wantArch {
	case "amd64":
		checks["GOAMD64"] = "v1"
	case "arm64":
		checks["GOARM64"] = "v8.0"
	default:
		t.Fatalf("unexpected target arch %q for %s", wantArch, binPath)
	}
	for k, want := range checks {
		if got := settings[k]; got != want {
			t.Errorf("%s build setting %s = %q, want %q", binPath, k, got, want)
		}
	}
	if tags, ok := settings["-tags"]; ok {
		t.Errorf("%s unexpectedly built with -tags=%q", binPath, tags)
	}
	for _, k := range []string{"vcs", "vcs.revision", "vcs.time", "vcs.modified"} {
		if v, ok := settings[k]; ok {
			t.Errorf("%s unexpectedly carries %s=%q", binPath, k, v)
		}
	}
	buildIDOut, err := exec.Command("go", "tool", "buildid", binPath).CombinedOutput()
	if err != nil {
		t.Fatalf("go tool buildid %s: %v\n%s", binPath, err, string(buildIDOut))
	}
	if len(bytes.TrimSpace(buildIDOut)) != 0 {
		t.Errorf("%s buildid = %q, want empty", binPath, string(bytes.TrimSpace(buildIDOut)))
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

	// 1. Check exact top-level archive inventory.
	topEntries, err := os.ReadDir(extractDir)
	if err != nil {
		t.Fatalf("readdir extractDir: %v", err)
	}
	var gotTop []string
	for _, e := range topEntries {
		gotTop = append(gotTop, e.Name())
	}
	slices.Sort(gotTop)
	if !slices.Equal(gotTop, wantTopLevelEntries) {
		t.Errorf("top-level archive entries = %v, want %v", gotTop, wantTopLevelEntries)
	}

	// 2. Check osmia-spec.json contents and exclusion rules.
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

	// 3. Check target binaries exist and are executable (0755).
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

	// 4. Check exact proto/ file set (the 7 .proto files + 3 .fds.binpb files).
	protoDir := filepath.Join(extractDir, "proto")
	var gotProtoFiles []string
	if err := filepath.WalkDir(protoDir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, err := filepath.Rel(protoDir, p)
		if err != nil {
			return err
		}
		gotProtoFiles = append(gotProtoFiles, filepath.ToSlash(rel))
		return nil
	}); err != nil {
		t.Fatalf("walk proto dir: %v", err)
	}
	slices.Sort(gotProtoFiles)
	if !slices.Equal(gotProtoFiles, wantProtoFiles) {
		t.Errorf("proto/ files = %v, want %v", gotProtoFiles, wantProtoFiles)
	}

	// 5. Load and verify exact file sets, topological order, and symbols for all
	// three FileDescriptorSets.
	verifyFDSSet(
		t,
		filepath.Join(protoDir, "descriptors/google-rpc.fds.binpb"),
		wantGoogleRPCFDSFiles,
		[]protoreflect.FullName{"google.rpc.Status", "google.rpc.ErrorInfo"},
	)
	verifyFDSSet(
		t,
		filepath.Join(protoDir, "descriptors/osmia-v1.fds.binpb"),
		wantOsmiaV1FDSFiles,
		[]protoreflect.FullName{"osmia.v1.DatabaseService", "osmia.v1.GetServerInfoResponse", "osmia.v1.TestService"},
	)
	sdkSet, sdkFiles := verifyFDSSet(
		t,
		filepath.Join(protoDir, "descriptors/osmia-sdk.fds.binpb"),
		wantOsmiaSDKFDSFiles,
		[]protoreflect.FullName{"osmia.sdkcontract.v1.ContractManifest", "osmia.sdkcontract.v1.ContractSuite"},
	)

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

	// 6. Unmarshal manifest.json and every suite JSON via dynamicpb using only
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

func verifyFDSSet(
	t *testing.T,
	p string,
	wantFiles []string,
	wantSymbols []protoreflect.FullName,
) (*descriptorpb.FileDescriptorSet, *protoregistry.Files) {
	t.Helper()
	base := filepath.Base(p)
	set := readFDS(t, p)
	if err := checkTopologicalOrder(set); err != nil {
		t.Fatalf("%s topological order: %v", base, err)
	}
	gotFiles := make([]string, 0, len(set.GetFile()))
	for _, fd := range set.GetFile() {
		gotFiles = append(gotFiles, fd.GetName())
	}
	slices.Sort(gotFiles)
	if !slices.Equal(gotFiles, wantFiles) {
		t.Errorf("%s files = %v, want %v", base, gotFiles, wantFiles)
	}
	files, err := protodesc.NewFiles(set)
	if err != nil {
		t.Fatalf("protodesc.NewFiles(%s): %v", base, err)
	}
	for _, sym := range wantSymbols {
		if _, err := files.FindDescriptorByName(sym); err != nil {
			t.Errorf("%s missing descriptor %s: %v", base, sym, err)
		}
	}
	return set, files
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
