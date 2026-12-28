// Command defgen generates code from the definition files. It runs from the
// root of the repository.
//
// Usage:
//
//	go run ./tools/defgen [-check] [-export <dir> [-version <semver>]]
//
// Without -check or -export, defgen writes every output that differs from a
// fresh generation, and removes the generated Go files that no source
// generates. With -check, defgen writes nothing, and fails when any output
// differs from a fresh generation or when the release export fails. With
// -export, defgen validates every source and writes osmia-sql.tmLanguage.json
// and osmia-spec.json into <dir>. With -export and -version, osmia-spec.json
// records <semver> instead of the build version.
//
// defgen makes these outputs:
//
//   - The Go code of the Protobuf packages, with "buf generate" and
//     buf.gen.yaml.
//   - For each list defs/<list>.txtpb, a Go package in internal/gen/defs/<list>.
//   - For the list of the kinds of keys defs/keys.txtpb, also the functions
//     that build and read the keys, in internal/format/keyspace and the
//     packages of the domains under it.
//
// defgen checks every source before it writes anything. When a source breaks
// a rule, defgen writes nothing.
package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/version"
	"github.com/osmiadb/osmia/tools/defgen/internal/emitgo"
	"github.com/osmiadb/osmia/tools/defgen/internal/emitspec"
	"github.com/osmiadb/osmia/tools/defgen/internal/emittm"
	"github.com/osmiadb/osmia/tools/defgen/internal/model"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
)

const (
	exitFailure = 1
	exitUsage   = 2
	bufModfile  = "tools/buf/go.mod"
)

// generatedDirs are the directories that hold generated Go code. A generated
// Go file in them that no source generates is stale.
var generatedDirs = []string{"internal/gen"}

// generatedRE matches the line that marks a generated Go file.
var generatedRE = regexp.MustCompile(`^// Code generated .* DO NOT EDIT\.$`)

// outputs maps the slash-separated path of each output, from the root, to the
// content that the file must have.
type outputs map[string][]byte

func main() {
	var out strings.Builder
	code := run(os.Args[1:], &out)
	if _, err := io.WriteString(os.Stderr, out.String()); err != nil {
		os.Exit(exitFailure)
	}
	os.Exit(code)
}

func run(args []string, out *strings.Builder) int {
	flags := flag.NewFlagSet("defgen", flag.ContinueOnError)
	flags.SetOutput(out)
	check := flags.Bool("check", false, "write nothing, and fail when any output differs from a fresh generation")
	exportDir := flags.String("export", "", "write osmia-sql.tmLanguage.json and osmia-spec.json into the directory")
	specVersion := flags.String("version", "", "canonical X.Y.Z SemVer stamped into osmia-spec.json (requires -export; defaults to build version)")
	if err := flags.Parse(args); err != nil {
		return exitUsage
	}
	if flags.NArg() != 0 {
		fmt.Fprintf(out, "defgen: unexpected argument %q\n", flags.Arg(0))
		return exitUsage
	}
	if *check && *exportDir != "" {
		fmt.Fprintf(out, "defgen: -check and -export cannot be used together\n")
		return exitUsage
	}
	var versionSet bool
	flags.Visit(func(f *flag.Flag) {
		if f.Name == "version" {
			versionSet = true
		}
	})
	if versionSet && *exportDir == "" {
		fmt.Fprintf(out, "defgen: -version requires -export\n")
		return exitUsage
	}
	ver := version.String()
	if versionSet {
		if !isCanonicalSemVer(*specVersion) {
			fmt.Fprintf(out, "defgen: invalid -version %q: must be canonical SemVer X.Y.Z without leading v, leading zeros, or suffixes\n", *specVersion)
			return exitUsage
		}
		ver = *specVersion
	}
	if *exportDir != "" {
		if err := writeExport(*exportDir, ver, out); err != nil {
			fmt.Fprintf(out, "defgen: %v\n", err)
			return exitFailure
		}
		return 0
	}
	cs, err := generateChanges()
	if err == nil && *check {
		return report(cs, out)
	}
	if err == nil {
		err = apply(cs, out)
	}
	if err != nil {
		fmt.Fprintf(out, "defgen: %v\n", err)
		return exitFailure
	}
	return 0
}

// generateChanges makes every output, and compares the outputs with the files
// on disk.
func generateChanges() ([]change, error) {
	// The Protobuf tools run in the current directory, so it is the root.
	root := os.DirFS(".")
	want, err := generate(root)
	if err != nil {
		return nil, err
	}
	return changes(root, want)
}

// generate makes every output in memory, from the sources in root. It writes
// only to a temporary directory, which it removes.
func generate(root fs.FS) (_ outputs, err error) {
	tmp, err := os.MkdirTemp("", "defgen-")
	if err != nil {
		return nil, err
	}
	defer func() {
		if rerr := os.RemoveAll(tmp); rerr != nil && err == nil {
			err = rerr
		}
	}()

	files, err := buildSchemas(tmp)
	if err != nil {
		return nil, err
	}
	want, _, err := emitBundle(root, files, version.String())
	if err != nil {
		return nil, err
	}
	if err := bufGenerate(tmp, want); err != nil {
		return nil, err
	}
	return want, nil
}

// isCanonicalSemVer reports whether s is a canonical X.Y.Z SemVer string with
// ASCII decimal segments, no leading "v", no leading zeros, and no pre-release
// or build metadata.
func isCanonicalSemVer(s string) bool {
	parts := strings.Split(s, ".")
	if len(parts) != 3 {
		return false
	}
	for _, p := range parts {
		if p == "" || (len(p) > 1 && p[0] == '0') {
			return false
		}
		for i := range len(p) {
			if p[i] < '0' || p[i] > '9' {
				return false
			}
		}
	}
	return true
}

// writeExport validates all sources in the current repository directory and
// writes osmia-sql.tmLanguage.json and osmia-spec.json into dir.
func writeExport(dir, specVersion string, out *strings.Builder) (err error) {
	tmp, err := os.MkdirTemp("", "defgen-export-")
	if err != nil {
		return err
	}
	defer func() {
		if rerr := os.RemoveAll(tmp); rerr != nil && err == nil {
			err = rerr
		}
	}()

	schemas, err := buildSchemas(tmp)
	if err != nil {
		return err
	}
	_, files, err := emitBundle(os.DirFS("."), schemas, specVersion)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	for _, name := range slices.Sorted(maps.Keys(files)) {
		dst := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.WriteFile(dst, files[name], 0o644); err != nil {
			return err
		}
		_, _ = fmt.Fprintf(out, "defgen: wrote %s\n", filepath.ToSlash(dst))
	}
	return nil
}

// emitBundle reads and validates every list and Protobuf schema of root,
// returning the generated Go outputs and the release export JSON files.
func emitBundle(root fs.FS, files *protoregistry.Files, specVersion string) (goOut, exportOut outputs, err error) {
	bundle, err := model.Load(root, files)
	if err != nil {
		return nil, nil, err
	}
	goOut, err = emitgo.Emit(bundle)
	if err != nil {
		return nil, nil, err
	}
	exportOut, err = exportFromBundle(bundle, specVersion)
	if err != nil {
		return nil, nil, err
	}
	return goOut, exportOut, nil
}

func exportFromBundle(bundle *model.Bundle, specVersion string) (outputs, error) {
	tmData, err := emittm.Emit(bundle)
	if err != nil {
		return nil, err
	}
	specData, err := emitspec.Emit(bundle, specVersion)
	if err != nil {
		return nil, err
	}
	return outputs{
		emittm.FileName:   tmData,
		emitspec.FileName: specData,
	}, nil
}

// buildSchemas compiles every Protobuf file of the buf workspace.
func buildSchemas(tmp string) (*protoregistry.Files, error) {
	out := filepath.Join(tmp, "schemas.binpb")
	if err := goTool("-modfile="+bufModfile, "buf", "build", "--as-file-descriptor-set", "--output", out); err != nil {
		return nil, err
	}
	data, err := os.ReadFile(out)
	if err != nil {
		return nil, err
	}
	var set descriptorpb.FileDescriptorSet
	if err := proto.Unmarshal(data, &set); err != nil {
		return nil, fmt.Errorf("read the output of buf build: %w", err)
	}
	return protodesc.NewFiles(&set)
}

// bufGenerate runs "buf generate" into a temporary directory, and adds every
// file that it writes to want.
func bufGenerate(tmp string, want outputs) error {
	dir := filepath.Join(tmp, "buf")
	if err := goTool("-modfile="+bufModfile, "buf", "generate", "--output", dir); err != nil {
		return err
	}
	return filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, err := filepath.Rel(dir, p)
		if err != nil {
			return err
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		want[filepath.ToSlash(rel)] = data
		return nil
	})
}

// goTool runs a go tool command in the current directory. The tool writes
// its messages to the standard error of defgen.
func goTool(args ...string) error {
	cmd := exec.Command("go", append([]string{"tool"}, args...)...)
	cmd.Stdout = os.Stderr
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("go tool %s: %w", strings.Join(args, " "), err)
	}
	return nil
}

// change is a file whose content differs from a fresh generation.
type change struct {
	path  string
	data  []byte
	stale bool
}

// changes compares want with the files of root.
func changes(root fs.FS, want outputs) ([]change, error) {
	var cs []change
	for _, p := range slices.Sorted(maps.Keys(want)) {
		have, err := fs.ReadFile(root, p)
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, err
		}
		if err != nil || !bytes.Equal(have, want[p]) {
			cs = append(cs, change{path: p, data: want[p]})
		}
	}
	for _, dir := range generatedDirs {
		err := fs.WalkDir(root, dir, func(p string, d fs.DirEntry, err error) error {
			if errors.Is(err, fs.ErrNotExist) && p == dir {
				return fs.SkipAll
			}
			if err != nil || d.IsDir() || path.Ext(p) != ".go" {
				return err
			}
			if _, ok := want[p]; ok {
				return nil
			}
			data, err := fs.ReadFile(root, p)
			if err != nil {
				return err
			}
			if isGenerated(data) {
				cs = append(cs, change{path: p, stale: true})
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return cs, nil
}

// isGenerated reports whether a Go file has the line that marks generated
// code before its package clause.
func isGenerated(src []byte) bool {
	for line := range strings.Lines(string(src)) {
		line = strings.TrimRight(line, "\r\n")
		if strings.HasPrefix(line, "package ") {
			return false
		}
		if generatedRE.MatchString(line) {
			return true
		}
	}
	return false
}

// report writes one line for each change, and fails when there is a change.
func report(cs []change, out *strings.Builder) int {
	if len(cs) == 0 {
		return 0
	}
	for _, c := range cs {
		if c.stale {
			fmt.Fprintf(out, "defgen: %s is generated code that no source generates\n", c.path)
		} else {
			fmt.Fprintf(out, "defgen: %s differs from a fresh generation\n", c.path)
		}
	}
	fmt.Fprintf(out, "defgen: run \"go run ./tools/defgen\" to regenerate the outputs\n")
	return exitFailure
}

// apply writes each changed file, and removes each stale file.
func apply(cs []change, out *strings.Builder) error {
	for _, c := range cs {
		p := filepath.FromSlash(c.path)
		if c.stale {
			if err := os.Remove(p); err != nil {
				return err
			}
			fmt.Fprintf(out, "defgen: removed %s\n", c.path)
			continue
		}
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(p, c.data, 0o644); err != nil {
			return err
		}
		fmt.Fprintf(out, "defgen: wrote %s\n", c.path)
	}
	return nil
}
