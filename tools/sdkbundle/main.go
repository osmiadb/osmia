// Command sdkbundle builds the deterministic osmia-sdk-spec_<version>.tar.gz
// specification bundle for official OsmiaDB SDK repositories.
//
// Usage:
//
//	go run ./tools/sdkbundle [-out <dir>] [-version <semver>] [-targets <goos/goarch,...>] [-prebuilt-dir <dir>]
//
// Invariants:
//   - The bundle version is a canonical X.Y.Z SemVer string with ASCII decimal
//     digits, no leading "v", no leading zeros on multi-digit segments, and no
//     pre-release or build metadata.
//   - Pre-flight validation runs sdkcontractcheck and defgen -export before
//     assembling binaries or archiving, and fails fast if either rejects the
//     repository sources.
//   - The bundle includes only osmia-spec.json (without osmia-sql.tmLanguage.json),
//     spec/sdk-contract/, exported public and contract .proto sources (never
//     osmia/defs/v1 or internal/v1), topologically ordered FileDescriptorSets
//     (google-rpc.fds.binpb, osmia-v1.fds.binpb, osmia-sdk.fds.binpb), and
//     bin/<goos>_<goarch>/{osmia,osmia-sdk-testserver}.
//   - googleapis exports and descriptors are resolved strictly through buf.lock
//     after validating the pinned buf.build/googleapis/googleapis commit and
//     digest; no floating BSR reference or hardcoded commit is used.
//   - Cross-built binaries disable cgo, strip VCS metadata and build IDs, use
//     -trimpath, and stamp github.com/osmiadb/osmia/internal/version.version
//     with the bundle version.
//   - Archive output is written atomically via a temporary file in the output
//     directory and normalized for byte-for-byte determinism.
package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/version"
)

const (
	exitOK    = 0
	exitError = 1
	exitUsage = 2

	defaultOutDir  = "."
	defaultTargets = "linux/amd64,linux/arm64,darwin/amd64,darwin/arm64"

	googleapisModule = "buf.build/googleapis/googleapis"
	versionLDFlagVar = "github.com/osmiadb/osmia/internal/version.version"
	contractSubDir   = "spec/sdk-contract"
	manifestFileName = "manifest.json"
	specFileName     = "osmia-spec.json"
)

var (
	bundleBinNames = []string{"osmia", "osmia-sdk-testserver"}

	requiredExportedProtos = []string{
		"google/rpc/code.proto",
		"google/rpc/error_details.proto",
		"google/rpc/status.proto",
		"google/type/date.proto",
		"osmia/sdkcontract/v1/contract.proto",
		"osmia/v1/database_service.proto",
		"osmia/v1/test_service.proto",
	}

	forbiddenProtoPrefixes = []string{
		"osmia/defs/",
		"internal/",
	}
)

type (
	goOS   string
	goArch string
	semver string
)

func (v semver) String() string { return string(v) }

type buildTarget struct {
	goos   goOS
	goarch goArch
}

func (t buildTarget) String() string  { return string(t.goos) + "/" + string(t.goarch) }
func (t buildTarget) dirName() string { return string(t.goos) + "_" + string(t.goarch) }

type googleapisPin struct {
	commit string
	digest string
}

type cliConfig struct {
	outDir      string
	version     semver
	targets     []buildTarget
	prebuiltDir opt.Val[string]
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	cfg, err := parseArgs(args, stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK
		}
		_, _ = fmt.Fprintf(stderr, "sdkbundle: %v\n", err)
		return exitUsage
	}
	outPath, err := buildBundle(".", cfg, stderr)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "sdkbundle: %v\n", err)
		return exitError
	}
	if _, err := fmt.Fprintf(stdout, "%s\n", outPath); err != nil {
		_, _ = fmt.Fprintf(stderr, "sdkbundle: write output path: %v\n", err)
		return exitError
	}
	return exitOK
}

func parseArgs(args []string, stderr io.Writer) (cliConfig, error) {
	fs := flag.NewFlagSet("sdkbundle", flag.ContinueOnError)
	fs.SetOutput(stderr)
	outDir := fs.String("out", defaultOutDir, "directory where osmia-sdk-spec_<version>.tar.gz is written")
	rawVersion := fs.String("version", "", "canonical X.Y.Z SemVer stamped into the archive name, osmia-spec.json, and binaries (defaults to build version)")
	rawTargets := fs.String("targets", defaultTargets, "comma-separated <goos>/<goarch> build targets")
	prebuiltDir := fs.String("prebuilt-dir", "", "optional directory holding pre-built <goos>_<goarch>/{osmia,osmia-sdk-testserver} binaries")
	if err := fs.Parse(args); err != nil {
		return cliConfig{}, err
	}
	if fs.NArg() != 0 {
		return cliConfig{}, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}

	var versionSet, outSet bool
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "version":
			versionSet = true
		case "out":
			outSet = true
		}
	})

	if outSet && *outDir == "" {
		return cliConfig{}, errors.New("-out must not be empty")
	}

	verText := version.String()
	if versionSet {
		verText = *rawVersion
	}
	ver, err := parseSemVer(verText)
	if err != nil {
		return cliConfig{}, fmt.Errorf("invalid -version %q: %w", verText, err)
	}

	targets, err := parseTargets(*rawTargets)
	if err != nil {
		return cliConfig{}, fmt.Errorf("invalid -targets: %w", err)
	}

	prebuilt := opt.None[string]()
	if *prebuiltDir != "" {
		prebuilt = opt.Some(*prebuiltDir)
	}

	return cliConfig{
		outDir:      *outDir,
		version:     ver,
		targets:     targets,
		prebuiltDir: prebuilt,
	}, nil
}

// parseSemVer validates a canonical X.Y.Z SemVer string with ASCII decimal
// segments, no leading "v", no leading zeros on multi-digit segments, and no
// pre-release or build metadata.
func parseSemVer(s string) (semver, error) {
	parts := strings.Split(s, ".")
	if len(parts) != 3 {
		return "", errors.New("must be canonical SemVer X.Y.Z without leading v, leading zeros, or suffixes")
	}
	for _, p := range parts {
		if p == "" || (len(p) > 1 && p[0] == '0') {
			return "", errors.New("must be canonical SemVer X.Y.Z without leading v, leading zeros, or suffixes")
		}
		for i := range len(p) {
			if p[i] < '0' || p[i] > '9' {
				return "", errors.New("must be canonical SemVer X.Y.Z without leading v, leading zeros, or suffixes")
			}
		}
	}
	return semver(s), nil
}

func parseTargets(raw string) ([]buildTarget, error) {
	if raw == "" {
		return nil, errors.New("target list must not be empty")
	}
	seen := map[buildTarget]bool{}
	var targets []buildTarget
	for entry := range strings.SplitSeq(raw, ",") {
		if entry == "" {
			return nil, errors.New("empty target entry")
		}
		osPart, archPart, ok := strings.Cut(entry, "/")
		if !ok || strings.Contains(archPart, "/") {
			return nil, fmt.Errorf("target %q must have form <goos>/<goarch>", entry)
		}
		if !isTargetToken(osPart) || !isTargetToken(archPart) {
			return nil, fmt.Errorf("target %q contains invalid GOOS or GOARCH characters", entry)
		}
		t := buildTarget{goos: goOS(osPart), goarch: goArch(archPart)}
		if seen[t] {
			return nil, fmt.Errorf("duplicate target %q", t)
		}
		seen[t] = true
		targets = append(targets, t)
	}
	return targets, nil
}

func isTargetToken(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') {
			return false
		}
	}
	return true
}

// parseGoogleapisPin reads a buf.lock v2 file and extracts the pinned commit
// and digest for buf.build/googleapis/googleapis.
func parseGoogleapisPin(data []byte) (googleapisPin, error) {
	var (
		hasVersionV2 bool
		inDeps       bool
		itemIndent   = -1
		cur          depEntry
		inItem       bool
		found        bool
		pin          googleapisPin
	)

	flushItem := func() error {
		if !inItem {
			return nil
		}
		inItem = false
		if cur.name != googleapisModule {
			cur = depEntry{}
			return nil
		}
		if found {
			return fmt.Errorf("buf.lock lists %s more than once", googleapisModule)
		}
		if !isLowerHex(cur.commit) {
			return fmt.Errorf("buf.lock entry %s has missing or non-hex commit %q", googleapisModule, cur.commit)
		}
		if !isValidBufDigest(cur.digest) {
			return fmt.Errorf("buf.lock entry %s has missing or invalid digest %q", googleapisModule, cur.digest)
		}
		found = true
		pin = googleapisPin{commit: cur.commit, digest: cur.digest}
		cur = depEntry{}
		return nil
	}

	for lineNum, rawLine := range strings.Split(strings.ReplaceAll(string(data), "\r\n", "\n"), "\n") {
		line := stripYAMLComment(rawLine)
		wsTrimmed := strings.TrimLeft(line, " \t")
		if wsTrimmed == "" {
			continue
		}
		leading := line[:len(line)-len(wsTrimmed)]
		if strings.ContainsRune(leading, '\t') {
			return googleapisPin{}, fmt.Errorf("buf.lock line %d uses tab indentation", lineNum+1)
		}
		indent := len(leading)
		trimmed := strings.TrimRight(wsTrimmed, " \t")

		if indent == 0 && !strings.HasPrefix(trimmed, "- ") {
			if err := flushItem(); err != nil {
				return googleapisPin{}, err
			}
			inDeps = false
			itemIndent = -1
			key, val, ok := parseYAMLKeyValue(trimmed)
			if !ok {
				return googleapisPin{}, fmt.Errorf("buf.lock line %d: malformed mapping entry %q", lineNum+1, trimmed)
			}
			switch key {
			case "version":
				if val != "v2" {
					return googleapisPin{}, fmt.Errorf("buf.lock version = %q, want v2", val)
				}
				hasVersionV2 = true
			case "deps":
				if val != "" {
					return googleapisPin{}, fmt.Errorf("buf.lock line %d: deps must be a YAML sequence", lineNum+1)
				}
				inDeps = true
			}
			continue
		}

		if !inDeps {
			return googleapisPin{}, fmt.Errorf("buf.lock line %d: unexpected indented entry %q", lineNum+1, trimmed)
		}

		if after, ok := strings.CutPrefix(trimmed, "- "); ok {
			if itemIndent == -1 {
				itemIndent = indent
			} else if indent != itemIndent {
				return googleapisPin{}, fmt.Errorf("buf.lock line %d: inconsistent sequence indentation", lineNum+1)
			}
			if err := flushItem(); err != nil {
				return googleapisPin{}, err
			}
			inItem = true
			key, val, ok := parseYAMLKeyValue(strings.TrimSpace(after))
			if !ok {
				return googleapisPin{}, fmt.Errorf("buf.lock line %d: malformed dep entry %q", lineNum+1, trimmed)
			}
			if err := applyDepField(&cur, key, val, lineNum+1); err != nil {
				return googleapisPin{}, err
			}
			continue
		}

		if !inItem || indent <= itemIndent {
			return googleapisPin{}, fmt.Errorf("buf.lock line %d: malformed dep field %q", lineNum+1, trimmed)
		}
		key, val, ok := parseYAMLKeyValue(trimmed)
		if !ok {
			return googleapisPin{}, fmt.Errorf("buf.lock line %d: malformed dep field %q", lineNum+1, trimmed)
		}
		if err := applyDepField(&cur, key, val, lineNum+1); err != nil {
			return googleapisPin{}, err
		}
	}

	if err := flushItem(); err != nil {
		return googleapisPin{}, err
	}
	if !hasVersionV2 {
		return googleapisPin{}, errors.New("buf.lock is missing version: v2")
	}
	if !found {
		return googleapisPin{}, fmt.Errorf("buf.lock is missing dependency %s", googleapisModule)
	}
	return pin, nil
}

type depEntry struct {
	name   string
	commit string
	digest string
}

func applyDepField(d *depEntry, key, val string, lineNum int) error {
	if val == "" {
		return fmt.Errorf("buf.lock line %d: empty value for %s", lineNum, key)
	}
	switch key {
	case "name":
		if d.name != "" {
			return fmt.Errorf("buf.lock line %d: duplicate field name", lineNum)
		}
		d.name = val
	case "commit":
		if d.commit != "" {
			return fmt.Errorf("buf.lock line %d: duplicate field commit", lineNum)
		}
		d.commit = val
	case "digest":
		if d.digest != "" {
			return fmt.Errorf("buf.lock line %d: duplicate field digest", lineNum)
		}
		d.digest = val
	}
	return nil
}

func stripYAMLComment(line string) string {
	var quote byte
	for i := range len(line) {
		c := line[i]
		if quote != 0 {
			if c == quote {
				quote = 0
			}
			continue
		}
		if c == '\'' || c == '"' {
			quote = c
			continue
		}
		if c == '#' && (i == 0 || line[i-1] == ' ' || line[i-1] == '\t') {
			return line[:i]
		}
	}
	return line
}

func parseYAMLKeyValue(s string) (key, val string, ok bool) {
	k, v, found := strings.Cut(s, ":")
	if !found {
		return "", "", false
	}
	k = strings.TrimSpace(k)
	if k == "" {
		return "", "", false
	}
	v = strings.TrimSpace(v)
	if len(v) >= 2 && ((v[0] == '"' && v[len(v)-1] == '"') || (v[0] == '\'' && v[len(v)-1] == '\'')) {
		v = v[1 : len(v)-1]
	}
	return k, v, true
}

func isLowerHex(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func isValidBufDigest(s string) bool {
	algo, sum, ok := strings.Cut(s, ":")
	if !ok || algo == "" || !isLowerHex(sum) {
		return false
	}
	return true
}

func buildBundle(repoDir string, cfg cliConfig, stderr io.Writer) (_ string, err error) {
	absRepo, err := filepath.Abs(repoDir)
	if err != nil {
		return "", fmt.Errorf("resolve repository root: %w", err)
	}
	if err := checkRepoRoot(absRepo); err != nil {
		return "", err
	}

	lockPath := filepath.Join(absRepo, "buf.lock")
	lockBytes, err := os.ReadFile(lockPath)
	if err != nil {
		return "", fmt.Errorf("read buf.lock: %w", err)
	}
	if _, err := parseGoogleapisPin(lockBytes); err != nil {
		return "", err
	}

	if prebuilt, ok := cfg.prebuiltDir.Get(); ok {
		if err := validatePrebuiltDir(prebuilt, cfg.targets); err != nil {
			return "", err
		}
	}

	workDir, err := os.MkdirTemp("", "osmia-sdkbundle-*")
	if err != nil {
		return "", fmt.Errorf("create staging workspace: %w", err)
	}
	defer func() {
		if rerr := os.RemoveAll(workDir); rerr != nil {
			err = errors.Join(err, fmt.Errorf("remove staging workspace: %w", rerr))
		}
	}()

	stageDir := filepath.Join(workDir, "stage")
	if err := os.MkdirAll(stageDir, 0o755); err != nil {
		return "", fmt.Errorf("create stage directory: %w", err)
	}

	// Pre-flight 1: validate spec/sdk-contract/.
	if err := runCmd(absRepo, nil, stderr, "go", "run", "./tools/sdkcontractcheck"); err != nil {
		return "", fmt.Errorf("pre-flight sdkcontractcheck: %w", err)
	}

	// Pre-flight 2: validate definitions and export osmia-spec.json.
	defgenDir := filepath.Join(workDir, "defgen")
	if err := runCmd(absRepo, nil, stderr, "go", "run", "./tools/defgen", "-export", defgenDir, "-version", cfg.version.String()); err != nil {
		return "", fmt.Errorf("pre-flight defgen -export: %w", err)
	}
	if err := copyRegularFile(filepath.Join(defgenDir, specFileName), filepath.Join(stageDir, specFileName), 0o644); err != nil {
		return "", fmt.Errorf("stage %s: %w", specFileName, err)
	}

	// Stage spec/sdk-contract/.
	contractSrc := filepath.Join(absRepo, filepath.FromSlash(contractSubDir))
	contractDst := filepath.Join(stageDir, filepath.FromSlash(contractSubDir))
	if err := copyTree(contractSrc, contractDst, 0o644); err != nil {
		return "", fmt.Errorf("stage %s: %w", contractSubDir, err)
	}

	// Export offline-ready .proto sources and topologically ordered FileDescriptorSets.
	if err := exportProtosAndDescriptors(absRepo, lockBytes, workDir, stageDir, stderr); err != nil {
		return "", err
	}

	// Stage target binaries.
	if err := stageBinaries(absRepo, cfg, stageDir, stderr); err != nil {
		return "", err
	}

	outPath, err := writeDeterministicTarGz(stageDir, cfg.outDir, cfg.version)
	if err != nil {
		return "", err
	}
	return outPath, nil
}

func checkRepoRoot(repoDir string) error {
	for _, rel := range []string{"buf.yaml", "buf.lock", contractSubDir + "/" + manifestFileName} {
		p := filepath.Join(repoDir, filepath.FromSlash(rel))
		info, err := os.Stat(p)
		if err != nil {
			return fmt.Errorf("repository root %s missing %s: %w", repoDir, rel, err)
		}
		if info.IsDir() {
			return fmt.Errorf("repository root %s expected file at %s", repoDir, rel)
		}
	}
	return nil
}

func validatePrebuiltDir(prebuiltDir string, targets []buildTarget) error {
	for _, t := range targets {
		for _, bin := range bundleBinNames {
			p := filepath.Join(prebuiltDir, t.dirName(), bin)
			info, err := os.Lstat(p)
			if err != nil {
				return fmt.Errorf("prebuilt binary %s for target %s: %w", bin, t, err)
			}
			if !info.Mode().IsRegular() {
				return fmt.Errorf("prebuilt binary %s for target %s must be a regular file", bin, t)
			}
		}
	}
	return nil
}

func exportProtosAndDescriptors(repoDir string, lockBytes []byte, workDir, stageDir string, stderr io.Writer) error {
	bufCmd := resolveBufCmd(repoDir)
	runBuf := func(args ...string) error {
		cmdArgs := append(append([]string{}, bufCmd[1:]...), args...)
		return runCmd(repoDir, nil, stderr, bufCmd[0], cmdArgs...)
	}

	stageProto := filepath.Join(stageDir, "proto")
	if err := os.MkdirAll(stageProto, 0o755); err != nil {
		return fmt.Errorf("create staged proto directory: %w", err)
	}

	if err := runBuf("export", ".", "--path", "proto/osmia/v1", "--path", "proto/osmia/sdkcontract/v1", "-o", stageProto); err != nil {
		return fmt.Errorf("export repository protos: %w", err)
	}

	// Build a temporary workspace locked to the repository's buf.lock so buf
	// resolves buf.build/googleapis/googleapis strictly against the pinned
	// commit and digest (including offline from the local buf cache).
	rpcWS := filepath.Join(workDir, "rpc-ws")
	rpcWSProto := filepath.Join(rpcWS, "proto")
	if err := os.MkdirAll(rpcWSProto, 0o755); err != nil {
		return fmt.Errorf("create googleapis export workspace: %w", err)
	}
	bufYAML := "version: v2\ndeps:\n  - " + googleapisModule + "\nmodules:\n  - path: proto\n"
	if err := os.WriteFile(filepath.Join(rpcWS, "buf.yaml"), []byte(bufYAML), 0o644); err != nil {
		return fmt.Errorf("write googleapis export buf.yaml: %w", err)
	}
	if err := os.WriteFile(filepath.Join(rpcWS, "buf.lock"), lockBytes, 0o644); err != nil {
		return fmt.Errorf("write googleapis export buf.lock: %w", err)
	}
	stubProto := "syntax = \"proto3\";\npackage osmia_sdkbundle_stub;\nimport \"google/rpc/status.proto\";\nimport \"google/rpc/error_details.proto\";\n"
	stubPath := filepath.Join(rpcWSProto, "stub.proto")
	if err := os.WriteFile(stubPath, []byte(stubProto), 0o644); err != nil {
		return fmt.Errorf("write googleapis stub proto: %w", err)
	}

	rpcExport := filepath.Join(workDir, "rpc-export")
	if err := runBuf("export", rpcWS, "--path", stubPath, "-o", rpcExport); err != nil {
		return fmt.Errorf("export pinned %s protos: %w", googleapisModule, err)
	}
	if err := os.Remove(filepath.Join(rpcExport, "stub.proto")); err != nil {
		return fmt.Errorf("remove stub proto from export: %w", err)
	}

	if err := copyTree(rpcExport, stageProto, 0o644); err != nil {
		return fmt.Errorf("stage %s protos: %w", googleapisModule, err)
	}
	if err := verifyExportedProtos(stageProto); err != nil {
		return err
	}

	descDir := filepath.Join(stageProto, "descriptors")
	if err := os.MkdirAll(descDir, 0o755); err != nil {
		return fmt.Errorf("create descriptors directory: %w", err)
	}
	if err := runBuf(
		"build", rpcExport,
		"--as-file-descriptor-set",
		"--path", filepath.Join(rpcExport, "google/rpc/status.proto"),
		"--path", filepath.Join(rpcExport, "google/rpc/error_details.proto"),
		"-o", filepath.Join(descDir, "google-rpc.fds.binpb"),
	); err != nil {
		return fmt.Errorf("build google-rpc.fds.binpb: %w", err)
	}
	if err := runBuf(
		"build",
		"--as-file-descriptor-set",
		"--path", "proto/osmia/v1",
		"-o", filepath.Join(descDir, "osmia-v1.fds.binpb"),
	); err != nil {
		return fmt.Errorf("build osmia-v1.fds.binpb: %w", err)
	}
	if err := runBuf(
		"build",
		"--as-file-descriptor-set",
		"--path", "proto/osmia/v1",
		"--path", "proto/osmia/sdkcontract/v1",
		"-o", filepath.Join(descDir, "osmia-sdk.fds.binpb"),
	); err != nil {
		return fmt.Errorf("build osmia-sdk.fds.binpb: %w", err)
	}
	return nil
}

func verifyExportedProtos(protoDir string) error {
	present := map[string]bool{}
	err := filepath.WalkDir(protoDir, func(p string, d fs.DirEntry, err error) error {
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
				return fmt.Errorf("forbidden proto exported: %s", slash)
			}
		}
		present[slash] = true
		return nil
	})
	if err != nil {
		return err
	}
	for _, req := range requiredExportedProtos {
		if !present[req] {
			return fmt.Errorf("required proto missing from export: %s", req)
		}
	}
	return nil
}

func resolveBufCmd(repoDir string) []string {
	cmd := exec.Command("go", "tool", "-n", "buf")
	cmd.Dir = repoDir
	out, err := cmd.Output()
	if err == nil {
		bin := strings.TrimSpace(string(out))
		if bin != "" {
			if info, statErr := os.Stat(bin); statErr == nil && !info.IsDir() {
				return []string{bin}
			}
		}
	}
	return []string{"go", "tool", "buf"}
}

func stageBinaries(repoDir string, cfg cliConfig, stageDir string, stderr io.Writer) error {
	ldflags := "-s -w -buildid= -X " + versionLDFlagVar + "=" + cfg.version.String()
	baseEnv := os.Environ()
	prebuilt, usePrebuilt := cfg.prebuiltDir.Get()
	for _, t := range cfg.targets {
		dstDir := filepath.Join(stageDir, "bin", t.dirName())
		if err := os.MkdirAll(dstDir, 0o755); err != nil {
			return fmt.Errorf("create binary directory for %s: %w", t, err)
		}
		for _, bin := range bundleBinNames {
			dst := filepath.Join(dstDir, bin)
			if usePrebuilt {
				src := filepath.Join(prebuilt, t.dirName(), bin)
				if err := copyRegularFile(src, dst, 0o755); err != nil {
					return fmt.Errorf("stage prebuilt %s for %s: %w", bin, t, err)
				}
				continue
			}
			env := replaceEnv(baseEnv,
				"CGO_ENABLED=0",
				"GOOS="+string(t.goos),
				"GOARCH="+string(t.goarch),
			)
			if err := runCmd(
				repoDir,
				env,
				stderr,
				"go",
				"build",
				"-trimpath",
				"-buildvcs=false",
				"-ldflags="+ldflags,
				"-o", dst,
				"./cmd/"+bin,
			); err != nil {
				return fmt.Errorf("build %s for %s: %w", bin, t, err)
			}
			if err := os.Chmod(dst, 0o755); err != nil {
				return fmt.Errorf("chmod %s for %s: %w", bin, t, err)
			}
		}
	}
	return nil
}

func replaceEnv(base []string, overrides ...string) []string {
	keys := make(map[string]bool, len(overrides))
	for _, kv := range overrides {
		k, _, _ := strings.Cut(kv, "=")
		keys[k] = true
	}
	out := make([]string, 0, len(base)+len(overrides))
	for _, kv := range base {
		k, _, _ := strings.Cut(kv, "=")
		if keys[k] {
			continue
		}
		out = append(out, kv)
	}
	return append(out, overrides...)
}

func runCmd(dir string, env []string, stderr io.Writer, name string, args ...string) error {
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	if env != nil {
		cmd.Env = env
	}
	var errBuf bytes.Buffer
	cmd.Stdout = io.Discard
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		if errBuf.Len() > 0 {
			_, _ = stderr.Write(errBuf.Bytes())
		}
		return fmt.Errorf("%s %s: %w", name, strings.Join(args, " "), err)
	}
	return nil
}
