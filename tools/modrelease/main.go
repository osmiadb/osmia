// Command modrelease manages the workspace Go modules across development and
// release commits.
//
// During development, each workspace go.mod points to its sibling workspace
// dependencies at v0.0.0 with relative replace directives, and go.work has no
// replace directives. For a release commit, modrelease removes all replace
// directives from every go.mod, sets every workspace dependency to the release
// tag vMAJOR.MINOR.PATCH, writes the exact go.sum h1 digests in topological
// order, and places workspace replace directives in go.work (which consumers
// using "go install" or "go get" ignore, while workspace builds before tags are
// pushed resolve sibling modules locally without querying proxy.golang.org).
// It can also write a local file-based Go module proxy directory for offline
// verification and GOWORK=off CI checks.
//
// Usage:
//
//	go run ./tools/modrelease [-dir <root>] -check [<vX.Y.Z>]
//	go run ./tools/modrelease [-dir <root>] -prepare <vX.Y.Z>
//	go run ./tools/modrelease [-dir <root>] -dev
//	go run ./tools/modrelease [-dir <root>] -proxy <proxy-dir> [-version <vX.Y.Z>]
package main

import (
	"archive/zip"
	"bytes"
	"cmp"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"golang.org/x/mod/modfile"
	"golang.org/x/mod/module"
	"golang.org/x/mod/semver"
	"golang.org/x/mod/sumdb/dirhash"
	modzip "golang.org/x/mod/zip"
)

const (
	exitOK        = 0
	exitError     = 1
	exitViolation = 3

	rootModulePath = "github.com/osmiadb/osmia"
	devVersion     = "v0.0.0"
	proxyInfoTime  = "2026-01-01T00:00:00Z"
)

func main() {
	os.Exit(runCLI(os.Args[1:], os.Stdout, os.Stderr))
}

func runCLI(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("modrelease", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dir := fs.String("dir", ".", "repository root directory containing go.work")
	prepareVer := fs.String("prepare", "", "rewrite workspace go.mod and go.sum files for release tag vMAJOR.MINOR.PATCH")
	devMode := fs.Bool("dev", false, "restore local v0.0.0 requirements and relative replace directives for development")
	checkMode := fs.Bool("check", false, "verify workspace go.mod and go.sum consistency (pass -version for release state)")
	proxyDir := fs.String("proxy", "", "verify workspace state and write a file-based GOPROXY directory when in release mode or -version is set")
	versionFlag := fs.String("version", "", "release tag vMAJOR.MINOR.PATCH for -check or -proxy")
	if err := fs.Parse(args); err != nil {
		return exitError
	}
	if fs.NArg() > 0 {
		_, _ = fmt.Fprintf(stderr, "modrelease: unexpected positional arguments: %s\n", strings.Join(fs.Args(), " "))
		return exitError
	}

	modes := 0
	if *prepareVer != "" {
		modes++
	}
	if *devMode {
		modes++
	}
	if *checkMode {
		modes++
	}
	if *proxyDir != "" {
		modes++
	}
	if modes == 0 {
		*checkMode = true
	} else if modes > 1 {
		_, _ = fmt.Fprintln(stderr, "modrelease: specify at most one of -prepare, -dev, -check, or -proxy")
		return exitError
	}
	if (*prepareVer != "" || *devMode) && *versionFlag != "" {
		_, _ = fmt.Fprintln(stderr, "modrelease: -version can only be combined with -check or -proxy")
		return exitError
	}

	var code int
	var err error
	switch {
	case *prepareVer != "":
		err = prepareRelease(*dir, *prepareVer)
	case *devMode:
		err = restoreDev(*dir)
	case *checkMode:
		code, err = checkWorkspace(*dir, *versionFlag, stdout)
	case *proxyDir != "":
		code, err = writeWorkspaceProxy(*dir, *proxyDir, *versionFlag, stdout)
	}
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "modrelease: %v\n", err)
		if code != 0 {
			return code
		}
		return exitError
	}
	return code
}

// checkReleaseTag validates that tag is a canonical OsmiaDB release SemVer tag
// of the form v0.MINOR.PATCH or v1.MINOR.PATCH (excluding v0.0.0).
func checkReleaseTag(tag string) error {
	if !strings.HasPrefix(tag, "v") {
		return fmt.Errorf("release tag %q must start with \"v\" (for example \"v0.1.0\" or \"v1.0.0\")", tag)
	}
	parts := strings.Split(tag[1:], ".")
	if len(parts) != 3 {
		return fmt.Errorf("release tag %q must have three dot-separated numbers vMAJOR.MINOR.PATCH", tag)
	}
	for _, p := range parts {
		if !isCanonicalUint(p) {
			return fmt.Errorf("release tag %q contains invalid numeric segment %q", tag, p)
		}
	}
	if parts[0] != "0" && parts[0] != "1" {
		return fmt.Errorf("release tag %q has major version %s; module paths without /vN allow only v0 or v1", tag, parts[0])
	}
	if tag == devVersion {
		return fmt.Errorf("release tag %q is reserved for unreleased builds", tag)
	}
	return nil
}

func isCanonicalUint(s string) bool {
	if s == "" || (len(s) > 1 && s[0] == '0') {
		return false
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

type workspaceModule struct {
	relDir    string // "." or slash-separated relative path such as "api/go"
	absDir    string
	modPath   string
	goModRaw  []byte
	goSumRaw  []byte
	hasGoSum  bool
	parsedMod *modfile.File
	deps      []string // sorted direct workspace dependency module paths
}

type workspace struct {
	root       string
	goWorkRaw  []byte
	parsedWork *modfile.WorkFile
	byPath     map[string]*workspaceModule
	ordered    []*workspaceModule // topological order: dependencies before dependents
}

func loadWorkspace(root string) (*workspace, error) {
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	workPath := filepath.Join(absRoot, "go.work")
	workBytes, err := os.ReadFile(workPath)
	if err != nil {
		return nil, fmt.Errorf("read go.work: %w", err)
	}
	wf, err := modfile.ParseWork("go.work", workBytes, nil)
	if err != nil {
		return nil, fmt.Errorf("parse go.work: %w", err)
	}
	if len(wf.Use) == 0 {
		return nil, errors.New("go.work lists no modules")
	}

	byPath := make(map[string]*workspaceModule, len(wf.Use))
	seenDirs := make(map[string]bool, len(wf.Use))
	for _, u := range wf.Use {
		rel := path.Clean(strings.TrimPrefix(filepath.ToSlash(u.Path), "./"))
		if rel == "" {
			rel = "."
		}
		if rel != "." && (strings.HasPrefix(rel, "../") || rel == ".." || strings.HasPrefix(rel, "/")) {
			return nil, fmt.Errorf("go.work module path %q leaves the repository root", u.Path)
		}
		if seenDirs[rel] {
			return nil, fmt.Errorf("go.work lists %q more than once", u.Path)
		}
		seenDirs[rel] = true

		absDir := absRoot
		if rel != "." {
			absDir = filepath.Join(absRoot, filepath.FromSlash(rel))
		}
		modBytes, err := os.ReadFile(filepath.Join(absDir, "go.mod"))
		if err != nil {
			return nil, fmt.Errorf("read %s/go.mod: %w", rel, err)
		}
		mf, err := modfile.Parse(path.Join(rel, "go.mod"), modBytes, nil)
		if err != nil {
			return nil, fmt.Errorf("parse %s/go.mod: %w", rel, err)
		}
		if mf.Module == nil || mf.Module.Mod.Path == "" {
			return nil, fmt.Errorf("%s/go.mod has no module directive", rel)
		}
		wantModPath := rootModulePath
		if rel != "." {
			wantModPath = rootModulePath + "/" + rel
		}
		if mf.Module.Mod.Path != wantModPath {
			return nil, fmt.Errorf("%s/go.mod declares module %q, want %q", rel, mf.Module.Mod.Path, wantModPath)
		}

		var sumBytes []byte
		hasSum := false
		if b, err := os.ReadFile(filepath.Join(absDir, "go.sum")); err == nil {
			sumBytes = b
			hasSum = true
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("read %s/go.sum: %w", rel, err)
		}

		byPath[wantModPath] = &workspaceModule{
			relDir:    rel,
			absDir:    absDir,
			modPath:   wantModPath,
			goModRaw:  modBytes,
			goSumRaw:  sumBytes,
			hasGoSum:  hasSum,
			parsedMod: mf,
		}
	}

	if _, ok := byPath[rootModulePath]; !ok {
		return nil, fmt.Errorf("go.work does not include root module %s", rootModulePath)
	}
	for _, r := range wf.Replace {
		if _, ok := byPath[r.Old.Path]; !ok {
			return nil, fmt.Errorf("go.work has non-workspace replace directive for %s", r.Old.Path)
		}
		if r.New.Version != "" {
			return nil, fmt.Errorf("go.work replace for %s must point to a local directory", r.Old.Path)
		}
	}

	for _, m := range byPath {
		for _, r := range m.parsedMod.Replace {
			if _, ok := byPath[r.Old.Path]; !ok {
				return nil, fmt.Errorf("%s/go.mod has non-workspace replace directive for %s", m.relDir, r.Old.Path)
			}
			if r.Old.Version != "" || r.New.Version != "" {
				return nil, fmt.Errorf("%s/go.mod replace for %s must not pin a version", m.relDir, r.Old.Path)
			}
		}
		var deps []string
		for _, req := range m.parsedMod.Require {
			if _, ok := byPath[req.Mod.Path]; ok {
				if req.Mod.Path == m.modPath {
					return nil, fmt.Errorf("%s/go.mod requires itself", m.relDir)
				}
				deps = append(deps, req.Mod.Path)
			}
		}
		slices.Sort(deps)
		m.deps = slices.Compact(deps)
	}

	ordered, err := topoSort(byPath)
	if err != nil {
		return nil, err
	}
	return &workspace{
		root:       absRoot,
		goWorkRaw:  workBytes,
		parsedWork: wf,
		byPath:     byPath,
		ordered:    ordered,
	}, nil
}

func topoSort(byPath map[string]*workspaceModule) ([]*workspaceModule, error) {
	allPaths := make([]string, 0, len(byPath))
	for p := range byPath {
		allPaths = append(allPaths, p)
	}
	slices.Sort(allPaths)

	state := make(map[string]int, len(byPath)) // 0 = unvisited, 1 = visiting, 2 = done
	ordered := make([]*workspaceModule, 0, len(byPath))
	var visit func(string) error
	visit = func(p string) error {
		switch state[p] {
		case 1:
			return fmt.Errorf("workspace module dependency cycle involving %s", p)
		case 2:
			return nil
		}
		state[p] = 1
		m := byPath[p]
		for _, dep := range m.deps {
			if err := visit(dep); err != nil {
				return err
			}
		}
		state[p] = 2
		ordered = append(ordered, m)
		return nil
	}
	for _, p := range allPaths {
		if err := visit(p); err != nil {
			return nil, err
		}
	}
	return ordered, nil
}

func relativeReplacePath(fromRelDir, toRelDir string) (string, error) {
	from := filepath.FromSlash(fromRelDir)
	to := filepath.FromSlash(toRelDir)
	rel, err := filepath.Rel(from, to)
	if err != nil {
		return "", err
	}
	slash := filepath.ToSlash(rel)
	if !strings.HasPrefix(slash, "./") && !strings.HasPrefix(slash, "../") {
		slash = "./" + slash
	}
	return slash, nil
}

type plannedModule struct {
	mod       *workspaceModule
	goMod     []byte
	goSum     []byte
	zipBytes  []byte
	zipSum    string
	goModSum  string
	transDeps []string // sorted transitive workspace dependencies
}

type releasePlan struct {
	goWork  []byte
	modules map[string]*plannedModule
}

func formatGoWork(ws *workspace, releaseVersion string) ([]byte, error) {
	wf, err := modfile.ParseWork("go.work", ws.goWorkRaw, nil)
	if err != nil {
		return nil, fmt.Errorf("parse go.work: %w", err)
	}
	for _, r := range slices.Clone(wf.Replace) {
		if err := wf.DropReplace(r.Old.Path, r.Old.Version); err != nil {
			return nil, fmt.Errorf("go.work drop replace %s: %w", r.Old.Path, err)
		}
	}
	if releaseVersion != "" {
		depSet := make(map[string]bool)
		for _, m := range ws.ordered {
			for _, dep := range m.deps {
				depSet[dep] = true
			}
		}
		deps := make([]string, 0, len(depSet))
		for dep := range depSet {
			deps = append(deps, dep)
		}
		slices.Sort(deps)
		for _, dep := range deps {
			relPath, err := relativeReplacePath(".", ws.byPath[dep].relDir)
			if err != nil {
				return nil, err
			}
			if err := wf.AddReplace(dep, releaseVersion, relPath, ""); err != nil {
				return nil, fmt.Errorf("go.work add replace %s %s => %s: %w", dep, releaseVersion, relPath, err)
			}
		}
	}
	wf.Cleanup()
	return modfile.Format(wf.Syntax), nil
}

func buildReleasePlan(ws *workspace, version string) (*releasePlan, error) {
	if err := checkReleaseTag(version); err != nil {
		return nil, err
	}
	goWorkBytes, err := formatGoWork(ws, version)
	if err != nil {
		return nil, err
	}
	tracked, useGit, err := listRepoTrackedFiles(ws.root)
	if err != nil {
		return nil, err
	}
	submodDirs := make(map[string]bool, len(ws.ordered))
	for _, m := range ws.ordered {
		if m.relDir != "." {
			submodDirs[m.relDir] = true
		}
	}
	var rootLicense []byte
	if b, err := os.ReadFile(filepath.Join(ws.root, "LICENSE")); err == nil {
		rootLicense = b
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("read LICENSE: %w", err)
	}

	planned := make(map[string]*plannedModule, len(ws.ordered))
	for _, m := range ws.ordered {
		mf, err := modfile.Parse(path.Join(m.relDir, "go.mod"), m.goModRaw, nil)
		if err != nil {
			return nil, fmt.Errorf("parse %s/go.mod: %w", m.relDir, err)
		}
		for _, r := range slices.Clone(mf.Replace) {
			if err := mf.DropReplace(r.Old.Path, r.Old.Version); err != nil {
				return nil, fmt.Errorf("%s/go.mod drop replace %s: %w", m.relDir, r.Old.Path, err)
			}
		}
		for _, dep := range m.deps {
			if err := mf.AddRequire(dep, version); err != nil {
				return nil, fmt.Errorf("%s/go.mod set require %s %s: %w", m.relDir, dep, version, err)
			}
		}
		mf.Cleanup()
		goModBytes, err := mf.Format()
		if err != nil {
			return nil, fmt.Errorf("format %s/go.mod: %w", m.relDir, err)
		}

		transSet := make(map[string]bool)
		for _, dep := range m.deps {
			transSet[dep] = true
			for _, td := range planned[dep].transDeps {
				transSet[td] = true
			}
		}
		transDeps := make([]string, 0, len(transSet))
		for dep := range transSet {
			transDeps = append(transDeps, dep)
		}
		slices.Sort(transDeps)

		var extraSumLines []string
		for _, dep := range transDeps {
			pm := planned[dep]
			extraSumLines = append(extraSumLines,
				fmt.Sprintf("%s %s %s", dep, version, pm.zipSum),
				fmt.Sprintf("%s %s/go.mod %s", dep, version, pm.goModSum),
			)
		}
		goSumBytes := rewriteGoSum(m.goSumRaw, ws.byPath, extraSumLines)

		var rootGoWork []byte
		if m.relDir == "." {
			rootGoWork = goWorkBytes
		}
		files, err := collectModuleFiles(ws.root, m, submodDirs, tracked, useGit, goModBytes, goSumBytes, rootGoWork, rootLicense)
		if err != nil {
			return nil, err
		}
		var zipBuf bytes.Buffer
		if err := modzip.Create(&zipBuf, module.Version{Path: m.modPath, Version: version}, files); err != nil {
			return nil, fmt.Errorf("build module zip for %s@%s: %w", m.modPath, version, err)
		}
		zipBytes := zipBuf.Bytes()
		zipSum, err := hashZipBytes(zipBytes)
		if err != nil {
			return nil, fmt.Errorf("hash module zip for %s@%s: %w", m.modPath, version, err)
		}
		modSum, err := hashGoModBytes(goModBytes)
		if err != nil {
			return nil, fmt.Errorf("hash go.mod for %s@%s: %w", m.modPath, version, err)
		}

		planned[m.modPath] = &plannedModule{
			mod:       m,
			goMod:     goModBytes,
			goSum:     goSumBytes,
			zipBytes:  zipBytes,
			zipSum:    zipSum,
			goModSum:  modSum,
			transDeps: transDeps,
		}
	}
	return &releasePlan{
		goWork:  goWorkBytes,
		modules: planned,
	}, nil
}

func rewriteGoSum(raw []byte, workspaceMods map[string]*workspaceModule, extraLines []string) []byte {
	var lines []string
	for line := range strings.SplitSeq(string(raw), "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		modPath, _, _ := strings.Cut(trimmed, " ")
		if _, isWS := workspaceMods[modPath]; isWS {
			continue
		}
		lines = append(lines, trimmed)
	}
	lines = append(lines, extraLines...)
	if len(lines) == 0 {
		return nil
	}
	slices.SortFunc(lines, compareGoSumLines)
	lines = slices.Compact(lines)
	return []byte(strings.Join(lines, "\n") + "\n")
}

// compareGoSumLines matches cmd/go's canonical go.sum sort order: module path
// lexicographically, then semantic version, then zip hash before /go.mod hash.
func compareGoSumLines(a, b string) int {
	modA, verA, goModA, sumA := splitGoSumLine(a)
	modB, verB, goModB, sumB := splitGoSumLine(b)
	if c := cmp.Compare(modA, modB); c != 0 {
		return c
	}
	if c := semver.Compare(verA, verB); c != 0 {
		return c
	}
	if goModA != goModB {
		if !goModA {
			return -1
		}
		return 1
	}
	return cmp.Compare(sumA, sumB)
}

func splitGoSumLine(line string) (modPath, baseVer string, isGoMod bool, sum string) {
	fields := strings.Fields(line)
	if len(fields) < 3 {
		return line, "", false, ""
	}
	baseVer, isGoMod = strings.CutSuffix(fields[1], "/go.mod")
	return fields[0], baseVer, isGoMod, fields[2]
}

func listRepoTrackedFiles(root string) ([]string, bool, error) {
	if _, err := os.Stat(filepath.Join(root, ".git")); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, err
	}
	cmd := exec.Command("git", "-C", root, "-c", "core.quotepath=false", "ls-files", "-z", "--cached")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, false, fmt.Errorf("git ls-files: %w: %s", err, strings.TrimSpace(stderr.String()))
	}
	var files []string
	for entry := range bytes.SplitSeq(out, []byte{0}) {
		if len(entry) == 0 {
			continue
		}
		files = append(files, string(entry))
	}
	slices.Sort(files)
	return files, true, nil
}

func collectModuleFiles(
	root string,
	m *workspaceModule,
	submodDirs map[string]bool,
	tracked []string,
	useGit bool,
	goModBytes []byte,
	goSumBytes []byte,
	rootGoWork []byte,
	rootLicense []byte,
) ([]modzip.File, error) {
	isNestedSubmodule := func(repoSlashPath string) bool {
		for sub := range submodDirs {
			if sub == m.relDir {
				continue
			}
			if m.relDir != "." && !strings.HasPrefix(sub, m.relDir+"/") {
				continue
			}
			if repoSlashPath == sub || strings.HasPrefix(repoSlashPath, sub+"/") {
				return true
			}
		}
		return false
	}

	var relPaths []string
	if useGit {
		prefix := ""
		if m.relDir != "." {
			prefix = m.relDir + "/"
		}
		for _, repoPath := range tracked {
			if isNestedSubmodule(repoPath) {
				continue
			}
			var modRel string
			if prefix == "" {
				modRel = repoPath
			} else {
				var ok bool
				modRel, ok = strings.CutPrefix(repoPath, prefix)
				if !ok || modRel == "" {
					continue
				}
			}
			relPaths = append(relPaths, modRel)
		}
	} else {
		err := filepath.WalkDir(m.absDir, func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if p == m.absDir {
				return nil
			}
			name := d.Name()
			if d.IsDir() {
				if name == ".git" || name == ".hg" || name == ".svn" || name == ".bzr" {
					return filepath.SkipDir
				}
				if _, err := os.Stat(filepath.Join(p, "go.mod")); err == nil {
					return filepath.SkipDir
				}
				return nil
			}
			rel, err := filepath.Rel(m.absDir, p)
			if err != nil {
				return err
			}
			relPaths = append(relPaths, filepath.ToSlash(rel))
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("walk %s: %w", m.relDir, err)
		}
	}

	var files []modzip.File
	haveLicense := false
	for _, rel := range relPaths {
		if rel == "go.mod" || rel == "go.sum" || (len(rootGoWork) > 0 && rel == "go.work") {
			continue
		}
		absPath := filepath.Join(m.absDir, filepath.FromSlash(rel))
		info, err := os.Lstat(absPath)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			continue
		}
		if rel == "LICENSE" {
			haveLicense = true
		}
		files = append(files, diskFile{
			slashPath: rel,
			absPath:   absPath,
			info:      info,
		})
	}

	files = append(files, memFile{name: "go.mod", data: goModBytes})
	if len(goSumBytes) > 0 {
		files = append(files, memFile{name: "go.sum", data: goSumBytes})
	}
	if len(rootGoWork) > 0 {
		files = append(files, memFile{name: "go.work", data: rootGoWork})
	}
	if !haveLicense && m.relDir != "." && len(rootLicense) > 0 {
		files = append(files, memFile{name: "LICENSE", data: rootLicense})
	}
	return files, nil
}

type diskFile struct {
	slashPath string
	absPath   string
	info      os.FileInfo
}

func (f diskFile) Path() string                 { return f.slashPath }
func (f diskFile) Lstat() (os.FileInfo, error)  { return f.info, nil }
func (f diskFile) Open() (io.ReadCloser, error) { return os.Open(f.absPath) }

type memFile struct {
	name string
	data []byte
}

func (f memFile) Path() string                 { return f.name }
func (f memFile) Lstat() (os.FileInfo, error)  { return memFileInfo(f), nil }
func (f memFile) Open() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(f.data)), nil }

type memFileInfo struct {
	name string
	data []byte
}

func (fi memFileInfo) Name() string       { return path.Base(fi.name) }
func (fi memFileInfo) Size() int64        { return int64(len(fi.data)) }
func (fi memFileInfo) Mode() os.FileMode  { return 0o644 }
func (fi memFileInfo) ModTime() time.Time { return time.Time{} }
func (fi memFileInfo) IsDir() bool        { return false }
func (fi memFileInfo) Sys() any           { return nil }

func hashZipBytes(data []byte) (string, error) {
	zr, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return "", err
	}
	names := make([]string, 0, len(zr.File))
	byName := make(map[string]*zip.File, len(zr.File))
	for _, f := range zr.File {
		names = append(names, f.Name)
		byName[f.Name] = f
	}
	return dirhash.DefaultHash(names, func(name string) (io.ReadCloser, error) {
		f := byName[name]
		if f == nil {
			return nil, fmt.Errorf("file %q not found in zip", name)
		}
		return f.Open()
	})
}

func hashGoModBytes(data []byte) (string, error) {
	return dirhash.Hash1([]string{"go.mod"}, func(string) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(data)), nil
	})
}

func prepareRelease(root, version string) error {
	ws, err := loadWorkspace(root)
	if err != nil {
		return err
	}
	plan, err := buildReleasePlan(ws, version)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(ws.root, "go.work"), plan.goWork, 0o644); err != nil {
		return fmt.Errorf("write go.work: %w", err)
	}
	for _, m := range ws.ordered {
		pm := plan.modules[m.modPath]
		if err := os.WriteFile(filepath.Join(m.absDir, "go.mod"), pm.goMod, 0o644); err != nil {
			return fmt.Errorf("write %s/go.mod: %w", m.relDir, err)
		}
		sumPath := filepath.Join(m.absDir, "go.sum")
		if len(pm.goSum) == 0 {
			if err := os.Remove(sumPath); err != nil && !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("remove %s/go.sum: %w", m.relDir, err)
			}
		} else if err := os.WriteFile(sumPath, pm.goSum, 0o644); err != nil {
			return fmt.Errorf("write %s/go.sum: %w", m.relDir, err)
		}
	}
	return nil
}

func restoreDev(root string) error {
	ws, err := loadWorkspace(root)
	if err != nil {
		return err
	}
	goWorkBytes, err := formatGoWork(ws, "")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(ws.root, "go.work"), goWorkBytes, 0o644); err != nil {
		return fmt.Errorf("write go.work: %w", err)
	}
	for _, m := range ws.ordered {
		mf, err := modfile.Parse(path.Join(m.relDir, "go.mod"), m.goModRaw, nil)
		if err != nil {
			return fmt.Errorf("parse %s/go.mod: %w", m.relDir, err)
		}
		for _, r := range slices.Clone(mf.Replace) {
			if err := mf.DropReplace(r.Old.Path, r.Old.Version); err != nil {
				return fmt.Errorf("%s/go.mod drop replace %s: %w", m.relDir, r.Old.Path, err)
			}
		}
		for _, dep := range m.deps {
			if err := mf.AddRequire(dep, devVersion); err != nil {
				return fmt.Errorf("%s/go.mod set require %s %s: %w", m.relDir, dep, devVersion, err)
			}
			relPath, err := relativeReplacePath(m.relDir, ws.byPath[dep].relDir)
			if err != nil {
				return err
			}
			if err := mf.AddReplace(dep, "", relPath, ""); err != nil {
				return fmt.Errorf("%s/go.mod add replace %s => %s: %w", m.relDir, dep, relPath, err)
			}
		}
		mf.Cleanup()
		goModBytes, err := mf.Format()
		if err != nil {
			return fmt.Errorf("format %s/go.mod: %w", m.relDir, err)
		}
		if err := os.WriteFile(filepath.Join(m.absDir, "go.mod"), goModBytes, 0o644); err != nil {
			return fmt.Errorf("write %s/go.mod: %w", m.relDir, err)
		}

		goSumBytes := rewriteGoSum(m.goSumRaw, ws.byPath, nil)
		sumPath := filepath.Join(m.absDir, "go.sum")
		if len(goSumBytes) == 0 {
			if err := os.Remove(sumPath); err != nil && !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("remove %s/go.sum: %w", m.relDir, err)
			}
		} else if err := os.WriteFile(sumPath, goSumBytes, 0o644); err != nil {
			return fmt.Errorf("write %s/go.sum: %w", m.relDir, err)
		}
	}
	return nil
}

// inspectState inspects ws and classifies it as either development mode
// (detectedVersion == "") or release mode (detectedVersion == "vX.Y.Z"),
// returning any policy violations found. When explicitVersion != "", it checks
// strictly against release mode for explicitVersion.
func inspectState(ws *workspace, explicitVersion string) (string, *releasePlan, []string, error) {
	if explicitVersion != "" {
		plan, err := buildReleasePlan(ws, explicitVersion)
		if err != nil {
			return "", nil, nil, err
		}
		findings := checkAgainstPlan(ws, explicitVersion, plan)
		return explicitVersion, plan, findings, nil
	}

	anyModReplace := false
	var releaseVersions []string
	for _, m := range ws.ordered {
		if len(m.parsedMod.Replace) > 0 {
			anyModReplace = true
		}
		for _, req := range m.parsedMod.Require {
			if _, isWS := ws.byPath[req.Mod.Path]; isWS && req.Mod.Version != devVersion {
				releaseVersions = append(releaseVersions, req.Mod.Version)
			}
		}
	}

	if anyModReplace || len(releaseVersions) == 0 {
		return "", nil, checkDevState(ws), nil
	}

	slices.Sort(releaseVersions)
	releaseVersions = slices.Compact(releaseVersions)
	if len(releaseVersions) > 1 {
		return "", nil, []string{fmt.Sprintf("workspace go.mod files require inconsistent sibling versions: %s", strings.Join(releaseVersions, ", "))}, nil
	}
	ver := releaseVersions[0]
	if err := checkReleaseTag(ver); err != nil {
		return "", nil, []string{err.Error()}, nil
	}
	plan, err := buildReleasePlan(ws, ver)
	if err != nil {
		return "", nil, nil, err
	}
	return ver, plan, checkAgainstPlan(ws, ver, plan), nil
}

func checkDevState(ws *workspace) []string {
	var findings []string
	if len(ws.parsedWork.Replace) > 0 {
		findings = append(findings, fmt.Sprintf("go.work: contains %d replace directive(s) in development mode, want 0", len(ws.parsedWork.Replace)))
	}
	for _, m := range ws.ordered {
		replaced := make(map[string]string, len(m.parsedMod.Replace))
		for _, r := range m.parsedMod.Replace {
			replaced[r.Old.Path] = r.New.Path
		}
		required := make(map[string]bool, len(m.deps))
		for _, req := range m.parsedMod.Require {
			dep, isWS := ws.byPath[req.Mod.Path]
			if !isWS {
				continue
			}
			required[dep.modPath] = true
			if req.Mod.Version != devVersion {
				findings = append(findings, fmt.Sprintf("%s/go.mod: require %s has version %s in development mode, want %s", m.relDir, dep.modPath, req.Mod.Version, devVersion))
			}
			wantRel, err := relativeReplacePath(m.relDir, dep.relDir)
			if err != nil {
				findings = append(findings, fmt.Sprintf("%s/go.mod: %v", m.relDir, err))
				continue
			}
			gotRel, ok := replaced[dep.modPath]
			if !ok {
				findings = append(findings, fmt.Sprintf("%s/go.mod: missing replace %s => %s", m.relDir, dep.modPath, wantRel))
			} else if gotRel != wantRel {
				findings = append(findings, fmt.Sprintf("%s/go.mod: replace %s points to %q, want %q", m.relDir, dep.modPath, gotRel, wantRel))
			}
		}
		for oldPath := range replaced {
			if !required[oldPath] {
				findings = append(findings, fmt.Sprintf("%s/go.mod: replace for %s has no matching require", m.relDir, oldPath))
			}
		}
		for line := range strings.SplitSeq(string(m.goSumRaw), "\n") {
			trimmed := strings.TrimSpace(line)
			if trimmed == "" {
				continue
			}
			modPath, _, _ := strings.Cut(trimmed, " ")
			if _, isWS := ws.byPath[modPath]; isWS {
				findings = append(findings, fmt.Sprintf("%s/go.sum: unexpected workspace sum entry %q in development mode", m.relDir, trimmed))
			}
		}
	}
	slices.Sort(findings)
	return slices.Compact(findings)
}

func checkAgainstPlan(ws *workspace, version string, plan *releasePlan) []string {
	var findings []string
	if !bytes.Equal(ws.goWorkRaw, plan.goWork) {
		findings = append(findings, fmt.Sprintf("go.work: differs from canonical release output for %s (run \"go run ./tools/modrelease -prepare %s\")", version, version))
	}
	for _, m := range ws.ordered {
		pm := plan.modules[m.modPath]
		if len(m.parsedMod.Replace) > 0 {
			findings = append(findings, fmt.Sprintf("%s/go.mod: contains %d replace directive(s) in release %s", m.relDir, len(m.parsedMod.Replace), version))
		}
		for _, req := range m.parsedMod.Require {
			if _, isWS := ws.byPath[req.Mod.Path]; isWS && req.Mod.Version != version {
				findings = append(findings, fmt.Sprintf("%s/go.mod: require %s has version %s, want %s", m.relDir, req.Mod.Path, req.Mod.Version, version))
			}
		}
		if !bytes.Equal(m.goModRaw, pm.goMod) {
			findings = append(findings, fmt.Sprintf("%s/go.mod: differs from canonical release output for %s (run \"go run ./tools/modrelease -prepare %s\")", m.relDir, version, version))
		}
		if !bytes.Equal(bytes.TrimSpace(m.goSumRaw), bytes.TrimSpace(pm.goSum)) {
			findings = append(findings, fmt.Sprintf("%s/go.sum: differs from computed workspace module h1 digests for %s (run \"go run ./tools/modrelease -prepare %s\")", m.relDir, version, version))
		}
	}
	slices.Sort(findings)
	return slices.Compact(findings)
}

func checkWorkspace(root, explicitVersion string, out io.Writer) (int, error) {
	ws, err := loadWorkspace(root)
	if err != nil {
		return exitError, err
	}
	_, _, findings, err := inspectState(ws, explicitVersion)
	if err != nil {
		return exitError, err
	}
	for _, f := range findings {
		if _, err := fmt.Fprintln(out, f); err != nil {
			return exitError, err
		}
	}
	if len(findings) > 0 {
		return exitViolation, nil
	}
	return exitOK, nil
}

func writeWorkspaceProxy(root, proxyDir, explicitVersion string, out io.Writer) (int, error) {
	ws, err := loadWorkspace(root)
	if err != nil {
		return exitError, err
	}

	var version string
	var plan *releasePlan
	if explicitVersion != "" {
		// Synthesize a local proxy for explicitVersion without requiring the
		// working tree itself to be mutated out of development state.
		plan, err = buildReleasePlan(ws, explicitVersion)
		if err != nil {
			return exitError, err
		}
		version = explicitVersion
	} else {
		var findings []string
		version, plan, findings, err = inspectState(ws, "")
		if err != nil {
			return exitError, err
		}
		for _, f := range findings {
			if _, err := fmt.Fprintln(out, f); err != nil {
				return exitError, err
			}
		}
		if len(findings) > 0 {
			return exitViolation, nil
		}
	}

	if err := os.MkdirAll(proxyDir, 0o755); err != nil {
		return exitError, fmt.Errorf("create proxy directory: %w", err)
	}
	if version == "" {
		// Development state: local replace directives resolve workspace modules.
		return exitOK, nil
	}

	escVer, err := module.EscapeVersion(version)
	if err != nil {
		return exitError, err
	}
	infoBytes := fmt.Appendf(nil, "{\"Version\":%q,\"Time\":%q}\n", version, proxyInfoTime)
	for _, m := range ws.ordered {
		pm := plan.modules[m.modPath]
		escPath, err := module.EscapePath(m.modPath)
		if err != nil {
			return exitError, err
		}
		vDir := filepath.Join(proxyDir, filepath.FromSlash(escPath), "@v")
		if err := os.MkdirAll(vDir, 0o755); err != nil {
			return exitError, err
		}
		if err := os.WriteFile(filepath.Join(vDir, "list"), []byte(version+"\n"), 0o644); err != nil {
			return exitError, err
		}
		if err := os.WriteFile(filepath.Join(vDir, escVer+".info"), infoBytes, 0o644); err != nil {
			return exitError, err
		}
		if err := os.WriteFile(filepath.Join(vDir, escVer+".mod"), pm.goMod, 0o644); err != nil {
			return exitError, err
		}
		if err := os.WriteFile(filepath.Join(vDir, escVer+".zip"), pm.zipBytes, 0o644); err != nil {
			return exitError, err
		}
	}
	return exitOK, nil
}
