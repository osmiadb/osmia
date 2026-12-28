package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/bufbuild/protocompile"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
	"github.com/osmiadb/osmia/internal/version"
	"github.com/osmiadb/osmia/tools/defgen/internal/model"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
)

// The tests check defgen in two ways.
//
// Most tests call the code of defgen in the test binary, on a tree: a copy of
// the repository and of the fixture in testdata/tree. The code reads the tree
// through a file system, and gives the outputs and the errors as values.
// These tests do not run the Protobuf tools. setUp runs the tools one time,
// and the tests use what the tools gave.
//
// A few tests run defgen as a program on a tree. They check what the other
// tests do not reach: the run of the tools, the files that defgen writes, the
// exit code, and the output.

// runMainEnv names the environment variable that makes the test binary run
// defgen, and no test. A test that runs defgen as a program runs the test
// binary with this variable.
const runMainEnv = "DEFGEN_TEST_RUN_MAIN"

// protoDir is the directory of the module of the buf workspace. A Protobuf
// file imports another file by its path from this directory.
const protoDir = "proto"

var (
	// repoDir is the root of the repository, from the directory of the tests.
	repoDir = filepath.Join("..", "..")
	// fixtureDir holds the fixture. It adds the list defs/colors.txtpb and its
	// schema to a tree.
	fixtureDir = filepath.Join("testdata", "tree")
)

// setUp sets these variables. The tests only read them.
var (
	// repoSchemas holds the compiled Protobuf files of a tree, as "buf build"
	// gives them.
	repoSchemas *protoregistry.Files
	// repoProtos holds the Protobuf files that repoSchemas is compiled from:
	// the path of each file from protoDir, and its content.
	repoProtos map[string][]byte
	// bufOutputs holds the files that "buf generate" makes from repoProtos.
	bufOutputs outputs
	// freshDir is a tree in which every output is fresh.
	freshDir string
)

func TestMain(m *testing.M) {
	if os.Getenv(runMainEnv) != "" {
		main()
		return
	}
	os.Exit(testMain(m))
}

func testMain(m *testing.M) int {
	dir, err := os.MkdirTemp("", "defgen-test-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	code := setUpAndRun(m, dir)
	if err := os.RemoveAll(dir); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return code
}

func setUpAndRun(m *testing.M, dir string) int {
	if err := setUp(dir); err != nil {
		fmt.Fprintf(os.Stderr, "set up the tests of defgen: %v\n", err)
		return 1
	}
	return leakcheck.Run(m)
}

// setUp makes a tree under dir, and runs the Protobuf tools in it one time.
// It keeps what the tools gave, and it makes every output of the tree fresh.
func setUp(dir string) (err error) {
	freshDir = filepath.Join(dir, "fresh")
	if err := copyTree(freshDir); err != nil {
		return err
	}
	tmp := filepath.Join(dir, "tools")
	if err := os.Mkdir(tmp, 0o755); err != nil {
		return err
	}
	// The Protobuf tools and apply work in the current directory.
	back, err := os.Getwd()
	if err != nil {
		return err
	}
	if err := os.Chdir(freshDir); err != nil {
		return err
	}
	defer func() {
		if cerr := os.Chdir(back); err == nil {
			err = cerr
		}
	}()

	root := os.DirFS(freshDir)
	if repoProtos, err = protoFiles(root); err != nil {
		return err
	}
	if repoSchemas, err = buildSchemas(tmp); err != nil {
		return err
	}
	bufOutputs = outputs{}
	if err := bufGenerate(tmp, bufOutputs); err != nil {
		return err
	}
	want, _, err := emitBundle(root, repoSchemas, version.String())
	if err != nil {
		return err
	}
	maps.Copy(want, bufOutputs)
	cs, err := changes(root, want)
	if err != nil {
		return err
	}
	var out strings.Builder
	return apply(cs, &out)
}

// newTree returns a new tree: a directory that holds a copy of the repository
// and of the fixture. The outputs of the fixture are not in it.
func newTree(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := copyTree(dir); err != nil {
		t.Fatal(err)
	}
	return dir
}

// sourceTree returns a new directory that holds only the sources of a new
// tree: the lists and the Protobuf files. The code of defgen reads no other
// file when it checks the sources.
func sourceTree(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	for _, sub := range []string{model.DefsDir, protoDir} {
		if err := copyDir(filepath.Join(repoDir, sub), filepath.Join(dir, sub)); err != nil {
			t.Fatal(err)
		}
	}
	if err := copyDir(fixtureDir, dir); err != nil {
		t.Fatal(err)
	}
	return dir
}

// generatedTree returns a new tree in which every output is fresh.
func generatedTree(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := copyDir(freshDir, dir); err != nil {
		t.Fatal(err)
	}
	return dir
}

// copyTree copies the repository and the fixture into dst.
func copyTree(dst string) error {
	if err := copyDir(repoDir, dst); err != nil {
		return err
	}
	return copyDir(fixtureDir, dst)
}

func copyDir(src, dst string) error {
	return filepath.WalkDir(src, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, p)
		if err != nil {
			return err
		}
		if d.Name() == ".git" || rel == "bin" {
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		return os.WriteFile(target, data, 0o644)
	})
}

// protoFiles returns the Protobuf files of the tree root: the path of each
// file from protoDir, and its content.
func protoFiles(root fs.FS) (map[string][]byte, error) {
	files := map[string][]byte{}
	err := fs.WalkDir(root, protoDir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || path.Ext(p) != ".proto" {
			return err
		}
		data, err := fs.ReadFile(root, p)
		if err != nil {
			return err
		}
		files[strings.TrimPrefix(p, protoDir+"/")] = data
		return nil
	})
	return files, err
}

// schemasOf returns the compiled Protobuf files of the tree in dir. It also
// reports whether the tree has the Protobuf files that repoSchemas is
// compiled from. When it has, the result is repoSchemas, from "buf build".
// When a test changed a Protobuf file, schemasOf compiles the files of the
// tree with compile.
func schemasOf(t *testing.T, dir string) (_ *protoregistry.Files, ofRepo bool) {
	t.Helper()
	protos, err := protoFiles(os.DirFS(dir))
	if err != nil {
		t.Fatal(err)
	}
	if maps.EqualFunc(protos, repoProtos, bytes.Equal) {
		return repoSchemas, true
	}
	files, err := compile(t.Context(), protos)
	if err != nil {
		t.Fatalf("compile the Protobuf files of the tree: %v", err)
	}
	return files, false
}

// compile compiles Protobuf files in the test binary, so that a test of a
// changed schema does not run "buf build". protos holds the path of each file
// from protoDir, and its content. A file that they import, and that protos
// does not hold, is a file of a dependency of the buf workspace: compile
// takes it from repoSchemas. As the output of "buf build", the result has
// every compiled file with its comments, and every file that they import.
//
// compile is another compiler than the one of "buf build".
// TestCompileGivesWhatBufBuildGives compares the two.
func compile(ctx context.Context, protos map[string][]byte) (*protoregistry.Files, error) {
	compiler := protocompile.Compiler{
		Resolver: protocompile.ResolverFunc(func(p string) (protocompile.SearchResult, error) {
			if src, ok := protos[p]; ok {
				return protocompile.SearchResult{Source: bytes.NewReader(src)}, nil
			}
			fd, err := repoSchemas.FindFileByPath(p)
			if err != nil {
				return protocompile.SearchResult{}, err
			}
			return protocompile.SearchResult{Desc: fd}, nil
		}),
		SourceInfoMode: protocompile.SourceInfoStandard,
	}
	files, err := compiler.Compile(ctx, slices.Sorted(maps.Keys(protos))...)
	if err != nil {
		return nil, err
	}
	var set descriptorpb.FileDescriptorSet
	seen := map[string]bool{}
	var add func(fd protoreflect.FileDescriptor)
	add = func(fd protoreflect.FileDescriptor) {
		if seen[fd.Path()] {
			return
		}
		seen[fd.Path()] = true
		imports := fd.Imports()
		for i := range imports.Len() {
			add(imports.Get(i).FileDescriptor)
		}
		set.File = append(set.File, protodesc.ToFileDescriptorProto(fd))
	}
	for _, fd := range files {
		add(fd)
	}
	// buildSchemas reads the output of "buf build" in the same way.
	return protodesc.NewFiles(&set)
}

// listOutputsOf calls the production emit path on the sources in dir and
// returns its Go outputs or error.
func listOutputsOf(t *testing.T, dir string) (outputs, error) {
	t.Helper()
	files, _ := schemasOf(t, dir)
	want, _, err := emitBundle(os.DirFS(dir), files, version.String())
	return want, err
}

// wantRefused fails the test unless the code of defgen refuses the sources of
// the tree in dir with an error that contains want.
func wantRefused(t *testing.T, dir, want string) {
	t.Helper()
	_, err := listOutputsOf(t, dir)
	if err == nil {
		t.Fatalf("defgen accepted the sources, want an error that contains %q", want)
	}
	if !strings.Contains(err.Error(), want) {
		t.Errorf("the error does not contain %q:\n%v", want, err)
	}
}

// changesOf returns the changes that defgen finds in the tree in dir: the
// outputs that differ from a fresh generation. It takes the outputs of "buf
// generate" in a fresh generation from bufOutputs. So the tree must have the
// Protobuf files that bufOutputs is made from.
func changesOf(t *testing.T, dir string) []change {
	t.Helper()
	if _, ofRepo := schemasOf(t, dir); !ofRepo {
		t.Fatal("the tree has a changed Protobuf file, and only buf generate makes its Go code; run defgen as a program on this tree")
	}
	want, err := listOutputsOf(t, dir)
	if err != nil {
		t.Fatalf("defgen refused the sources: %v", err)
	}
	maps.Copy(want, bufOutputs)
	cs, err := changes(os.DirFS(dir), want)
	if err != nil {
		t.Fatal(err)
	}
	return cs
}

// check returns the exit code and the output that "defgen -check" gives for
// the changes of the tree in dir. See changesOf.
func check(t *testing.T, dir string) (int, string) {
	t.Helper()
	var out strings.Builder
	code := report(changesOf(t, dir), &out)
	return code, out.String()
}

// runDefgen runs defgen as a program in dir, and returns its exit code and
// its output. The program is the test binary: see runMainEnv.
func runDefgen(t *testing.T, dir string, args ...string) (int, string) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("find the test binary: %v", err)
	}
	cmd := exec.Command(exe, args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), runMainEnv+"=1")
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	err = cmd.Run()
	var exitErr *exec.ExitError
	switch {
	case err == nil:
		return 0, out.String()
	case errors.As(err, &exitErr):
		return exitErr.ExitCode(), out.String()
	default:
		t.Fatal(err)
		return 0, ""
	}
}

// snapshot returns the content of every file in dir.
func snapshot(t *testing.T, dir string) map[string]string {
	t.Helper()
	files := map[string]string{}
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		data, err := os.ReadFile(p)
		files[p] = string(data)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func readFile(t *testing.T, name string) string {
	t.Helper()
	data, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func writeFile(t *testing.T, dir, name, content string) {
	t.Helper()
	p := filepath.Join(dir, filepath.FromSlash(name))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// replace replaces old with new in one file of dir. old must be in the file.
func replace(t *testing.T, dir, name, old, new string) {
	t.Helper()
	content := readFile(t, filepath.Join(dir, filepath.FromSlash(name)))
	if !strings.Contains(content, old) {
		t.Fatalf("%s does not contain %q", name, old)
	}
	writeFile(t, dir, name, strings.Replace(content, old, new, 1))
}

func TestGenerateFreshTree(t *testing.T) {
	t.Parallel()
	dir := newTree(t)

	code, out := runDefgen(t, dir)
	if code != 0 {
		t.Fatalf("defgen exited with %d:\n%s", code, out)
	}
	const name = "internal/gen/defs/colors/zz_generated.go"
	if !strings.Contains(out, "defgen: wrote "+name+"\n") {
		t.Errorf("the output does not report that defgen wrote %s:\n%s", name, out)
	}
	got := readFile(t, filepath.Join(dir, filepath.FromSlash(name)))
	if want := readFile(t, filepath.Join("testdata", "want", filepath.FromSlash(name))); got != want {
		t.Errorf("%s:\ngot:\n%s\nwant:\n%s", name, got, want)
	}

	// The program wrote what the Protobuf tools gave in its run. The check
	// compares the tree with what the tools gave in setUp. So a tree that
	// passes has the outputs of two runs that agree, and a second run of
	// defgen has nothing to write.
	if code, out := check(t, dir); code != 0 || out != "" {
		t.Errorf("the check of the tree that defgen generated gave the exit code %d:\n%s", code, out)
	}
}

// TestGeneratedGoCodeOfTheListsPassesVet runs "go vet" on the Go code of
// every list, in the tree in which every output is fresh. The fixture is the
// one list whose Go code is only the items.
func TestGeneratedGoCodeOfTheListsPassesVet(t *testing.T) {
	t.Parallel()
	vet := exec.Command("go", "vet", "./internal/gen/defs/...")
	vet.Dir = freshDir
	if out, err := vet.CombinedOutput(); err != nil {
		t.Errorf("go vet on the generated Go code of the lists: %v\n%s", err, out)
	}
}

func TestCheckFailsWhenAnOutputDiffers(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		edit func(t *testing.T, dir string)
		want []string // the lines that defgen -check writes, in order
	}{
		{
			name: "a hand edit in the generated Go code of the API",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "internal/gen/osmia/v1/test_service.pb.go", "package osmiav1", "package osmiav1 // edited")
			},
			want: []string{"internal/gen/osmia/v1/test_service.pb.go differs from a fresh generation"},
		},
		{
			name: "a hand edit in the generated Go code of a list",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "internal/gen/defs/colors/zz_generated.go", `"red"`, `"blue"`)
			},
			want: []string{"internal/gen/defs/colors/zz_generated.go differs from a fresh generation"},
		},
		{
			name: "a generated Go file that no source generates",
			edit: func(t *testing.T, dir string) {
				writeFile(t, dir, "internal/gen/osmia/v1/removed.pb.go", "// Code generated by protoc-gen-go. DO NOT EDIT.\n\npackage osmiav1\n")
			},
			want: []string{"internal/gen/osmia/v1/removed.pb.go is generated code that no source generates"},
		},
		{
			name: "a change in a list",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "defs/colors.txtpb", "The color of a clear sky", "The color of the sea")
			},
			want: []string{
				"internal/gen/defs/colors/zz_generated.go differs from a fresh generation",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dir := generatedTree(t)
			tt.edit(t, dir)

			code, out := check(t, dir)
			if code != exitFailure {
				t.Errorf("the check gave the exit code %d, want %d", code, exitFailure)
			}
			var want strings.Builder
			for _, w := range tt.want {
				want.WriteString("defgen: " + w + "\n")
			}
			want.WriteString("defgen: run \"go run ./tools/defgen\" to regenerate the outputs\n")
			if out != want.String() {
				t.Errorf("the check wrote:\n%s\nwant:\n%s", out, want.String())
			}
		})
	}
}

// TestApplyMakesTheTreeFresh calls apply on a tree with each kind of change:
// a Go file that differs, and a generated Go file that no source generates.
// apply writes in the current directory. So the test changes the directory,
// and does not run in parallel.
func TestApplyMakesTheTreeFresh(t *testing.T) {
	const stale = "internal/gen/osmia/v1/removed.pb.go"
	dir := generatedTree(t)
	replace(t, dir, "internal/gen/defs/colors/zz_generated.go", `"red"`, `"blue"`)
	writeFile(t, dir, stale, "// Code generated by protoc-gen-go. DO NOT EDIT.\n\npackage osmiav1\n")
	cs := changesOf(t, dir)

	t.Chdir(dir)
	var out strings.Builder
	if err := apply(cs, &out); err != nil {
		t.Fatalf("apply: %v\n%s", err, out.String())
	}
	want := "defgen: wrote internal/gen/defs/colors/zz_generated.go\n" +
		"defgen: removed " + stale + "\n"
	if out.String() != want {
		t.Errorf("apply wrote:\n%s\nwant:\n%s", out.String(), want)
	}
	if code, out := check(t, dir); code != 0 || out != "" {
		t.Errorf("the check after apply gave the exit code %d:\n%s", code, out)
	}
}

// TestCheckFailsWhenAProtoFileChanges runs defgen as a program, because only
// "buf generate" makes the Go code of a changed Protobuf file.
func TestCheckFailsWhenAProtoFileChanges(t *testing.T) {
	t.Parallel()
	dir := generatedTree(t)
	replace(t, dir, "proto/osmia/v1/test_service.proto", "A positive duration.", "A duration that is more than zero.")
	before := snapshot(t, dir)

	code, out := runDefgen(t, dir, "-check")
	want := "defgen: internal/gen/osmia/v1/test_service.pb.go differs from a fresh generation\n" +
		"defgen: run \"go run ./tools/defgen\" to regenerate the outputs\n"
	if code != exitFailure || out != want {
		t.Errorf("defgen -check exited with %d:\n%s\nwant:\n%s", code, out, want)
	}
	if !maps.Equal(before, snapshot(t, dir)) {
		t.Error("defgen -check changed the tree")
	}
}

func TestRejectsABrokenSource(t *testing.T) {
	t.Parallel()
	const (
		colorsList    = "defs/colors.txtpb"
		colorsSchema  = "proto/osmia/defs/v1/colors.proto"
		eventsList    = "defs/events.txtpb"
		eventsSchema  = "proto/osmia/defs/v1/events.proto"
		metricsList   = "defs/metrics.txtpb"
		metricsSchema = "proto/osmia/defs/v1/metrics.proto"
		cliList       = "defs/cli.txtpb"
		cliSchema     = "proto/osmia/defs/v1/cli.proto"
	)
	// cliEdit replaces the first old with new in the list of the CLI.
	cliEdit := func(old, new string) func(t *testing.T, dir string) {
		return func(t *testing.T, dir string) { replace(t, dir, cliList, old, new) }
	}
	// metricEdit replaces the first old with new in the list of metrics.
	metricEdit := func(old, new string) func(t *testing.T, dir string) {
		return func(t *testing.T, dir string) { replace(t, dir, metricsList, old, new) }
	}
	tests := []struct {
		name string
		edit func(t *testing.T, dir string)
		want string
	}{
		{
			name: "a list with no header comments",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, colorsList, "# proto-message: osmia.defs.v1.ColorList\n", "")
			},
			want: `defs/colors.txtpb: the file must begin with the comments "# proto-file: <file>" and "# proto-message: <message>"`,
		},
		{
			name: "a list that names a missing message",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, colorsList, "osmia.defs.v1.ColorList", "osmia.defs.v1.Missing")
			},
			want: "defs/colors.txtpb: the schema file osmia/defs/v1/colors.proto has no message osmia.defs.v1.Missing",
		},
		{
			name: "a list with an unknown field",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, colorsList, `name: "red"`, `name: "red"`+"\n  hue: \"warm\"")
			},
			want: "unknown field: hue",
		},
		{
			name: "a list with a line break in a field",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, colorsList, "The color of a clear sky", `The color of\na clear sky`)
			},
			want: "defs/colors.txtpb: item 2: the field description has a line break, but an item must fit in one row of a table",
		},
		{
			name: "a list with a name that is not valid",
			edit: func(t *testing.T, dir string) { replace(t, dir, colorsList, `name: "red"`, `name: "red-"`) },
			want: `defs/colors.txtpb: item 1: the name "red-" must be letters and digits`,
		},
		{
			name: "a list with a name that begins with one dash",
			edit: func(t *testing.T, dir string) { replace(t, dir, colorsList, `name: "red"`, `name: "-red"`) },
			want: `defs/colors.txtpb: item 1: the name "-red" must be letters and digits`,
		},
		{
			name: "a server flag with no leading dashes",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "defs/serverflags.txtpb", `name: "--config"`, `name: "config"`)
			},
			want: `defs/serverflags.txtpb: item 1: the flag "config" must be "--" and then lowercase words joined by "-"`,
		},
		{
			name: "a server flag with an uppercase letter",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "defs/serverflags.txtpb", `name: "--data-dir"`, `name: "--data-Dir"`)
			},
			want: `defs/serverflags.txtpb: item 2: the flag "--data-Dir" must be "--" and then lowercase words joined by "-"`,
		},
		{
			name: "a server flag with an underscore",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "defs/serverflags.txtpb", `name: "--data-dir"`, `name: "--data_dir"`)
			},
			want: `defs/serverflags.txtpb: item 2: the flag "--data_dir" must be "--" and then lowercase words joined by "-"`,
		},
		{
			name: "a server exit code that is too large",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "defs/serverexitcodes.txtpb", "code: 2\n", "code: 256\n")
			},
			want: "defs/serverexitcodes.txtpb: item 3: the exit code 256 is larger than 255, the largest exit code that a process can report",
		},
		{
			name: "a server exit code that is not unique",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "defs/serverexitcodes.txtpb", "code: 2\n", "code: 1\n")
			},
			want: "defs/serverexitcodes.txtpb: item 3: the exit code 1 is not unique",
		},
		{
			name: "a server exit code with no meaning",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "defs/serverexitcodes.txtpb", "meaning: \"The server did not start", "meaning: \"\"\n  # \"The server did not start")
			},
			want: "defs/serverexitcodes.txtpb: item 4: the exit code 3 has no meaning",
		},
		{
			name: "a schema of exit codes with a code that is a string",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "proto/osmia/defs/v1/serverexitcodes.proto", "uint32 code = 1;", "string code = 1;")
			},
			want: "defs/serverexitcodes.txtpb: the message osmia.defs.v1.ServerExitCode must have exactly these fields, in this order: uint32 code; string meaning; bool go_runtime",
		},
		{
			name: "a fixed value with a name that is not lowercase words",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "defs/storagefixed.txtpb", "name: \"memtable_size\"", "name: \"Memtable_size\"")
			},
			want: "defs/storagefixed.txtpb: item 1: the name \"Memtable_size\" must be lowercase words joined by \"_\"",
		},
		{
			name: "a fixed value with no description",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "defs/storagefixed.txtpb", "description: \"The size of a memtable\"", "description: \"\"")
			},
			want: "defs/storagefixed.txtpb: item 1: the value memtable_size has no description",
		},
		{
			name: "a fixed value with no unit",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "defs/storagefixed.txtpb", "amount: 16\n  unit: UNIT_MIB\n", "amount: 16\n")
			},
			want: "defs/storagefixed.txtpb: item 1: the value memtable_size has no unit; set the field unit",
		},
		{
			name: "a fixed value of 0",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "defs/storagefixed.txtpb", "amount: 16\n  unit: UNIT_MIB\n", "amount: 0\n  unit: UNIT_MIB\n")
			},
			want: "defs/storagefixed.txtpb: item 1: the value memtable_size has the amount 0; a fixed value is larger than 0",
		},
		{
			name: "a fixed value that an int64 does not hold",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "defs/storagefixed.txtpb", "amount: 16\n  unit: UNIT_MIB\n", "amount: 9000000000000\n  unit: UNIT_MIB\n")
			},
			want: "defs/storagefixed.txtpb: item 1: the value memtable_size is 9000000000000 of UNIT_MIB, which is more than a Go int64 holds",
		},
		{
			name: "a share of the memory limit that divides it by 1",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "defs/storagefixed.txtpb", "memory_limit_divisor: 4", "memory_limit_divisor: 1")
			},
			want: "defs/storagefixed.txtpb: item 21: the value block_cache_size divides the memory limit by 1; a share of the memory limit divides it by 2 or more",
		},
		{
			name: "a share of the memory limit that is not a size",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "defs/storagefixed.txtpb", "amount: 1024\n  unit: UNIT_COUNT\n", "amount: 1024\n  unit: UNIT_COUNT\n  memory_limit_divisor: 4\n")
			},
			want: "defs/storagefixed.txtpb: item 2: the value memtable_range_deletions_max is a share of the memory limit, but its unit UNIT_COUNT is not a unit of bytes",
		},
		{
			name: "a fixed value with a link",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "defs/storagefixed.txtpb", "description: \"The size of a memtable\"", "description: \"The size of a [memtable](x.md)\"")
			},
			want: "defs/storagefixed.txtpb: item 1: the field description has a Markdown link",
		},
		{
			name: "a fixed value with a name that is not unique",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "defs/storagefixed.txtpb", "name: \"base_size\"", "name: \"memtable_size\"")
			},
			want: "defs/storagefixed.txtpb: item 5: the name \"memtable_size\" is not unique",
		},
		{
			name: "a fixed value whose name gives the identifier of a share of the memory limit",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "defs/storagefixed.txtpb", "name: \"open_files_max\"", "name: \"block_cache_size_without_memory_limit\"")
			},
			want: "gives the Go identifier BlockCacheSizeWithoutMemoryLimit",
		},
		{
			name: "a schema of fixed values with an amount that is a string",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "proto/osmia/defs/v1/storagefixed.proto", "uint64 amount = 3;", "string amount = 3;")
			},
			want: "defs/storagefixed.txtpb: the message osmia.defs.v1.StorageFixedValue must have exactly these fields, in this order: string name; string description; uint64 amount; Unit unit; uint32 memory_limit_divisor",
		},
		{
			name: "a schema of fixed values with no unit of hours",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "proto/osmia/defs/v1/storagefixed.proto", "UNIT_HOURS = 7;", "UNIT_HOUR = 7;")
			},
			want: "defs/storagefixed.txtpb: the enum osmia.defs.v1.StorageFixedValue.Unit has no value UNIT_HOURS",
		},
		{
			name: "a fixed value with a retired name",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "defs/storagefixed.txtpb", "values {", "retired: \"memtable_size\"\nvalues {")
			},
			want: `defs/storagefixed.txtpb: item 1 of values: the name "memtable_size" is retired`,
		},
		{
			name: "a server flag with no kind",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "defs/serverflags.txtpb", "name: \"--config\"\n  kind: KIND_PATH\n", "name: \"--config\"\n")
			},
			want: "defs/serverflags.txtpb: item 1: the flag \"--config\" has the kind \"KIND_UNSPECIFIED\", but a flag must have one of the kinds of the enum other than KIND_UNSPECIFIED",
		},
		{
			name: "a server flag with no description",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "defs/serverflags.txtpb", "description: \"The data directory\"", "description: \"\"")
			},
			want: "defs/serverflags.txtpb: item 2: the flag \"--data-dir\" has no description; --help shows it",
		},
		{
			name: "a server flag with a link in the description",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "defs/serverflags.txtpb", "The data directory", "The data [directory](operations.ja.md)")
			},
			want: "defs/serverflags.txtpb: item 2: the field description has a Markdown link, but the text of a definition file must not link to the specification",
		},
		{
			name: "a bool default that is not a bool",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "defs/serverflags.txtpb", "default_value: \"false\"\n  description: \"Run only", "default_value: \"no\"\n  description: \"Run only")
			},
			want: "defs/serverflags.txtpb: item 17: the default value \"no\" of the flag \"--in-memory\" is not a value of the kind KIND_BOOL: a bool is \"true\" or \"false\"",
		},
		{
			name: "an address default with no port",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "defs/serverflags.txtpb", "127.0.0.1:7600", "127.0.0.1")
			},
			want: "defs/serverflags.txtpb: item 3: the default value \"127.0.0.1\" of the flag \"--listen\" is not a value of the kind KIND_ADDRESS: ",
		},
		{
			name: "an address default with the port 0",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "defs/serverflags.txtpb", "127.0.0.1:7600", "127.0.0.1:0")
			},
			want: "defs/serverflags.txtpb: item 3: the default value \"127.0.0.1:0\" of the flag \"--listen\" is not a value of the kind KIND_ADDRESS: an address is a host and a port from 1 to 65535",
		},
		{
			name: "a log level default that is not a level",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "defs/serverflags.txtpb", "default_value: \"info\"", "default_value: \"verbose\"")
			},
			want: "defs/serverflags.txtpb: item 9: the default value \"verbose\" of the flag \"--log-level\" is not a value of the kind KIND_LOG_LEVEL: a log level is \"debug\", \"info\", \"warn\", or \"error\"",
		},
		{
			name: "an interval default with an unknown unit",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "defs/serverflags.txtpb", "14 days", "2 weeks")
			},
			want: "defs/serverflags.txtpb: item 11: the default value \"2 weeks\" of the flag \"--backup-retention\" is not a value of the kind KIND_INTERVAL: the term \"2 weeks\" is not a decimal number and one of the units day, hour, minute, second, millisecond, and microsecond",
		},
		{
			name: "a URL default with no scheme",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "defs/serverflags.txtpb", "name: \"--backup-url\"\n  kind: KIND_URL\n", "name: \"--backup-url\"\n  kind: KIND_URL\n  default_value: \"backups\"\n")
			},
			want: "defs/serverflags.txtpb: item 10: the default value \"backups\" of the flag \"--backup-url\" is not a value of the kind KIND_URL: a URL must have a scheme",
		},
		{
			name: "a peers default that is not a peer",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "defs/serverflags.txtpb", "name: \"--raft-peers\"\n  kind: KIND_PEERS\n", "name: \"--raft-peers\"\n  kind: KIND_PEERS\n  default_value: \"n1\"\n")
			},
			want: "defs/serverflags.txtpb: item 15: the default value \"n1\" of the flag \"--raft-peers\" is not a value of the kind KIND_PEERS: the peer \"n1\" is not \"<node-id>=<address>\"",
		},
		{
			name: "a flag with a default value and a default from another flag",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "defs/serverflags.txtpb", "default_same_as: \"--raft-listen\"\n", "default_same_as: \"--raft-listen\"\n  default_value: \"1.2.3.4:5\"\n")
			},
			want: "defs/serverflags.txtpb: item 14: the flag \"--raft-advertise\" has both default_value and default_same_as; give one of them",
		},
		{
			name: "a default from a flag that is not in the list",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "defs/serverflags.txtpb", "default_same_as: \"--raft-listen\"", "default_same_as: \"--raft-address\"")
			},
			want: "defs/serverflags.txtpb: item 14: the default of the flag \"--raft-advertise\" is the value of \"--raft-address\", which is not another flag of the list",
		},
		{
			name: "a default from a flag of another kind",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "defs/serverflags.txtpb", "default_same_as: \"--raft-listen\"", "default_same_as: \"--node-id\"")
			},
			want: "defs/serverflags.txtpb: item 14: the default of the flag \"--raft-advertise\" is the value of \"--node-id\", which has the kind KIND_STRING, but the flag has the kind KIND_ADDRESS",
		},
		{
			name: "a list with a name that is not unique",
			edit: func(t *testing.T, dir string) { replace(t, dir, colorsList, `name: "light_blue"`, `name: "red"`) },
			want: `defs/colors.txtpb: item 2: the name "red" is not unique`,
		},
		{
			name: "a list with two names that give one Go identifier",
			edit: func(t *testing.T, dir string) { replace(t, dir, colorsList, `name: "red"`, `name: "light-blue"`) },
			want: `defs/colors.txtpb: item 2: the name "light_blue" gives the Go identifier LightBlue, which "light-blue" also gives`,
		},
		{
			name: "a list with a name that gives the identifier of the item type",
			edit: func(t *testing.T, dir string) { replace(t, dir, colorsList, `name: "red"`, `name: "item"`) },
			want: `defs/colors.txtpb: item 1: the name "item" gives the Go identifier Item, which the type Item also gives`,
		},
		{
			name: "a list with a name that gives the identifier of the function All",
			edit: func(t *testing.T, dir string) { replace(t, dir, colorsList, `name: "red"`, `name: "all"`) },
			want: `defs/colors.txtpb: item 1: the name "all" gives the Go identifier All, which the function All also gives`,
		},
		{
			name: "a list with a name that is not a Go package name",
			edit: func(t *testing.T, dir string) {
				writeFile(t, dir, "defs/light_colors.txtpb", readFile(t, filepath.Join(dir, colorsList)))
			},
			want: "defs/light_colors.txtpb: the name of a list must be lowercase letters and digits",
		},
		{
			name: "a schema with three fields in the list message",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, colorsSchema, "repeated Color colors = 1;", "repeated Color colors = 1;\n  string title = 3;")
			},
			want: `defs/colors.txtpb: the message osmia.defs.v1.ColorList must have exactly two fields: a repeated message that holds the items, and then "repeated string retired"`,
		},
		{
			name: "a schema with no retired names",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, eventsSchema, "repeated string retired = 2;", "")
			},
			want: `defs/events.txtpb: the message osmia.defs.v1.EventList must have exactly these fields, in this order: repeated Event events; repeated string retired`,
		},
		{
			name: "a list with an item whose name is retired",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, colorsList, "colors {", "retired: \"light_blue\"\ncolors {")
			},
			want: `defs/colors.txtpb: item 2 of colors: the name "light_blue" is retired`,
		},
		{
			name: "a list of errors with a metadata field whose name is retired",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "defs/reasons.txtpb", "errors {", "retired: \"stepIndex\"\nerrors {")
			},
			want: `of metadata_fields: the name "stepIndex" is retired`,
		},
		{
			name: "a list of exit codes with a retired code",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "defs/serverexitcodes.txtpb", "exit_codes {", "retired: \"2\"\nexit_codes {")
			},
			want: `defs/serverexitcodes.txtpb: item 3 of exit_codes: the name "2" is retired`,
		},
		{
			name: "a list of the causes of a failed authentication with a retired name",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "defs/authfailures.txtpb", "causes {", "retired: \"token_malformed\"\ncauses {")
			},
			want: `defs/authfailures.txtpb: item 2 of causes: the name "token_malformed" is retired`,
		},
		{
			name: "a retired name that is not unique",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, colorsList, "colors {", "retired: \"green\"\nretired: \"green\"\ncolors {")
			},
			want: `defs/colors.txtpb: the retired name "green" is not unique`,
		},
		{
			name: "a schema whose item does not begin with the name",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, colorsSchema, "string name = 1;\n  string description = 2;", "string description = 2;\n  string name = 1;")
			},
			want: `defs/colors.txtpb: the first field of the message osmia.defs.v1.Color must be "string name"`,
		},
		{
			name: "a schema with a field that is not a string",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, colorsSchema, "string description = 2;", "int32 description = 2;")
			},
			want: "defs/colors.txtpb: the field osmia.defs.v1.Color.description must be a string, a repeated string, or an enum, because it fills one cell of a table",
		},
		{
			name: "a list with a Markdown link in a field",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, colorsList, "The color of a clear sky", "The color of a [clear sky](sky.md)")
			},
			want: "defs/colors.txtpb: item 2: the field description has a Markdown link, but the text of a definition file must not link to the specification",
		},
		{
			name: "a metrics schema with other fields",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, metricsSchema, "MetricNodes nodes = 5;", "MetricNodes nodes = 5;\n  string unit = 6;")
			},
			want: "defs/metrics.txtpb: an item has the fields name string, type enum, labels repeated string, description string, nodes enum, unit string, but an item of this list must have the fields name string, type enum, labels repeated string, description string, nodes enum",
		},
		{
			name: "a metric whose handle type is the name of another metric",
			edit: metricEdit(`name: "osmia_disk_free_bytes"`, `name: "osmia_build_info_metric"`),
			want: `defs/metrics.txtpb: item 1: the metric "osmia_build_info" gives the Go type OsmiaBuildInfoMetric, which "osmia_build_info_metric" also gives`,
		},
		{
			name: "a metric without the prefix",
			edit: metricEdit(`name: "osmia_build_info"`, `name: "build_info"`),
			want: `defs/metrics.txtpb: item 1: the metric "build_info" must begin with "osmia_"`,
		},
		{
			name: "a standard metric of the process with another type",
			edit: metricEdit(`name: "process_open_fds"`+"\n  type: METRIC_TYPE_GAUGE", `name: "process_open_fds"`+"\n  type: METRIC_TYPE_HISTOGRAM"),
			want: `the metric "process_open_fds" is a standard metric of the process, so it must be a gauge with no labels`,
		},
		{
			name: "a standard metric of the process with a label",
			edit: metricEdit(`name: "process_max_fds"`, `name: "process_max_fds"`+"\n  labels: \"kind\""),
			want: `the metric "process_max_fds" is a standard metric of the process, so it must be a gauge with no labels`,
		},
		{
			name: "a metric of the process that is not a standard one",
			edit: metricEdit(`name: "process_max_fds"`, `name: "process_threads"`),
			want: `the metric "process_threads" must begin with "osmia_"`,
		},
		{
			name: "a metric name with an uppercase letter",
			edit: metricEdit(`name: "osmia_build_info"`, `name: "osmia_buildInfo"`),
			want: `defs/metrics.txtpb: item 1: the metric "osmia_buildInfo" must begin with "osmia_" and be lowercase letters and digits`,
		},
		{
			name: "a counter without _total",
			edit: metricEdit(`name: "osmia_tx_commits_total"`, `name: "osmia_tx_commits"`),
			want: `defs/metrics.txtpb: item 20: the metric "osmia_tx_commits" is a counter, so its name must end with "_total"`,
		},
		{
			name: "a gauge with _total",
			edit: metricEdit(`name: "osmia_queries_active"`, `name: "osmia_queries_total"`),
			want: `defs/metrics.txtpb: item 25: the metric "osmia_queries_total" is a gauge, so its name must not end with "_total"`,
		},
		{
			name: "a metric with another unit",
			edit: metricEdit(`name: "osmia_backup_lag_seconds"`, `name: "osmia_backup_lag_milliseconds"`),
			want: `defs/metrics.txtpb: item 7: the metric "osmia_backup_lag_milliseconds" has the unit "milliseconds" in its name; use seconds or bytes`,
		},
		{
			name: "a metric with the unit before the end",
			edit: metricEdit(`name: "osmia_backup_lag_seconds"`, `name: "osmia_backup_seconds_lag"`),
			want: `defs/metrics.txtpb: item 7: the metric "osmia_backup_seconds_lag" has the unit "seconds" in its name, but the unit must be the last word of the name`,
		},
		{
			name: "a counter with the unit after _total",
			edit: metricEdit(`name: "osmia_tx_commits_total"`, `name: "osmia_tx_commits_total_bytes"`),
			want: `defs/metrics.txtpb: item 20: the metric "osmia_tx_commits_total_bytes" is a counter, so its name must end with "_total"`,
		},
		{
			name: "a metric with a tenant label",
			edit: metricEdit(`labels: "version"`, `labels: "version"`+"\n  labels: \"tenant_id\""),
			want: `defs/metrics.txtpb: item 1: the metric "osmia_build_info" has the label "tenant_id", but a label must not hold a tenant ID`,
		},
		{
			name: "a metric with a label twice",
			edit: metricEdit(`labels: "version"`, `labels: "version"`+"\n  labels: \"version\""),
			want: `defs/metrics.txtpb: item 1: the metric "osmia_build_info" has the label "version" twice`,
		},
		{
			name: "a histogram with the label le",
			edit: metricEdit(`labels: "method"`+"\n  description: \"The time", `labels: "le"`+"\n  description: \"The time"),
			want: `defs/metrics.txtpb: item 19: the metric "osmia_rpc_request_duration_seconds" is a histogram, so it must not have the label "le"`,
		},
		{
			name: "a metric with no description",
			edit: metricEdit(`description: "Always 1. The labels describe the build of the binary"`, `description: ""`),
			want: `defs/metrics.txtpb: item 1: the metric "osmia_build_info" has no description`,
		},
		{
			name: "a metric label that is not a name",
			edit: metricEdit(`labels: "version"`, `labels: "Version"`),
			want: `defs/metrics.txtpb: item 1: the metric "osmia_build_info" has the label "Version", but a label must be lowercase letters and digits`,
		},
		{
			name: "a list with a line break in a repeated string",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, colorsList, `aliases: "scarlet"`, `aliases: "scar\nlet"`)
			},
			want: "defs/colors.txtpb: item 1: the field aliases has a line break, but an item must fit in one row of a table",
		},
		{
			name: "a list with a Markdown link in a repeated string",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, colorsList, `aliases: "scarlet"`, `aliases: "[scarlet](red.md)"`)
			},
			want: "defs/colors.txtpb: item 1: the field aliases has a Markdown link",
		},
		{
			name: "a list with an enum that is not set",
			edit: func(t *testing.T, dir string) { replace(t, dir, colorsList, "  shade: COLOR_SHADE_VERY_LIGHT\n", "") },
			want: "defs/colors.txtpb: item 2: the field shade is not set, or has the zero value of the enum osmia.defs.v1.ColorShade; set one of the other values",
		},
		{
			name: "a list with the zero value of an enum",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, colorsList, "COLOR_SHADE_DARK", "COLOR_SHADE_UNSPECIFIED")
			},
			want: "defs/colors.txtpb: item 1: the field shade is not set, or has the zero value of the enum osmia.defs.v1.ColorShade",
		},
		{
			name: "a list with an enum value that is not in the enum",
			edit: func(t *testing.T, dir string) { replace(t, dir, colorsList, "COLOR_SHADE_DARK", "COLOR_SHADE_PALE") },
			want: "invalid value for enum type: COLOR_SHADE_PALE",
		},
		{
			name: "a list with an enum number that is not in the enum",
			edit: func(t *testing.T, dir string) { replace(t, dir, colorsList, "COLOR_SHADE_DARK", "7") },
			want: "defs/colors.txtpb: item 1: the field shade has the number 7, which is not a value of the enum osmia.defs.v1.ColorShade",
		},
		{
			name: "a schema with an enum value without the prefix",
			edit: func(t *testing.T, dir string) { replace(t, dir, colorsSchema, "COLOR_SHADE_DARK = 1;", "DARK = 1;") },
			want: `defs/colors.txtpb: the value DARK of the enum osmia.defs.v1.ColorShade must begin with "COLOR_SHADE_", because a cell of the table shows the value without it`,
		},
		{
			name: "a schema with a repeated enum",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, colorsSchema, "ColorShade shade = 3;", "repeated ColorShade shade = 3;")
			},
			want: "defs/colors.txtpb: the field osmia.defs.v1.Color.shade must be a string, a repeated string, or an enum",
		},
		{
			name: "a schema whose name is repeated",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, colorsSchema, "string name = 1;", "repeated string name = 1;")
			},
			want: `defs/colors.txtpb: the first field of the message osmia.defs.v1.Color must be "string name"`,
		},
		{
			name: "a list with an enum value that gives the Go identifier of an item",
			edit: func(t *testing.T, dir string) { replace(t, dir, colorsList, `name: "red"`, `name: "color_shade_dark"`) },
			want: `defs/colors.txtpb: item 1: the name "color_shade_dark" gives the Go identifier ColorShadeDark, which the value COLOR_SHADE_DARK of the enum osmia.defs.v1.ColorShade also gives`,
		},
		{
			name: "a schema with an enum that gives the identifier of the item type",
			edit: func(t *testing.T, dir string) {
				for _, n := range []string{"ColorShade shade", "enum ColorShade", "COLOR_SHADE_UNSPECIFIED", "COLOR_SHADE_DARK", "COLOR_SHADE_VERY_LIGHT"} {
					m := strings.NewReplacer("ColorShade", "Item", "COLOR_SHADE", "ITEM").Replace(n)
					content := readFile(t, filepath.Join(dir, colorsSchema))
					writeFile(t, dir, colorsSchema, strings.ReplaceAll(content, n, m))
				}
				content := readFile(t, filepath.Join(dir, colorsList))
				writeFile(t, dir, colorsList, strings.ReplaceAll(content, "COLOR_SHADE_", "ITEM_"))
			},
			want: "defs/colors.txtpb: the enum osmia.defs.v1.Item gives the Go identifier Item, which the type Item also gives",
		},
		{
			name: "an event with no level",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, eventsList, "name: \"in_memory_mode\"\n  level: LEVEL_WARN\n", "name: \"in_memory_mode\"\n")
			},
			want: `defs/events.txtpb: item 5: the event "in_memory_mode" has the level "LEVEL_UNSPECIFIED", but the level of an event must be LEVEL_INFO, LEVEL_WARN, or LEVEL_ERROR`,
		},
		{
			name: "an event with a level that the schema does not have",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, eventsList, "name: \"in_memory_mode\"\n  level: LEVEL_WARN\n", "name: \"in_memory_mode\"\n  level: 7\n")
			},
			want: `defs/events.txtpb: item 5: the event "in_memory_mode" has the level "", but the level of an event must be LEVEL_INFO, LEVEL_WARN, or LEVEL_ERROR`,
		},
		{
			name: "an event with no description",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, eventsList, `description: "The server started with `+"`--in-memory`"+`"`, `description: ""`)
			},
			want: `defs/events.txtpb: item 5: the event "in_memory_mode" has no description`,
		},
		{
			name: "an event with no message",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, eventsList, `message: "server runs in memory and does not persist data"`, `message: ""`)
			},
			want: `defs/events.txtpb: item 5: the event "in_memory_mode" has no message`,
		},
		{
			name: "an event with a message that starts with an uppercase letter",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, eventsList, `message: "server runs in memory`, `message: "Server runs in memory`)
			},
			want: `defs/events.txtpb: item 5: the message "Server runs in memory and does not persist data" of the event "in_memory_mode" must start with a lowercase letter`,
		},
		{
			name: "an event with a message that ends with a period",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, eventsList, `does not persist data"`, `does not persist data."`)
			},
			want: `defs/events.txtpb: item 5: the message "server runs in memory and does not persist data." of the event "in_memory_mode" must not end with a period`,
		},
		{
			name: "an event with a line break in the message",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, eventsList, `message: "server runs in memory `, `message: "server runs in memory\n`)
			},
			want: "defs/events.txtpb: item 5: the field message has a line break, but an item must fit in one row of a table",
		},
		{
			name: "an event with a line break in the description",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, eventsList, "The server started with ", `The server started\nwith `)
			},
			want: "defs/events.txtpb: item 5: the field description has a line break, but an item must fit in one row of a table",
		},
		{
			name: "an event with a line break in the note of a field",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, eventsList, `note: "the new leader"`, `note: "the new\nleader"`)
			},
			want: "defs/events.txtpb: item 30: the field note of the field node_id has a line break, but an item must fit in one row of a table",
		},
		{
			name: "an event with a link in the note of a field",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, eventsList, `note: "the new leader"`, `note: "the new leader ([leader](high-availability.md))"`)
			},
			want: "defs/events.txtpb: item 30: the field note of the field node_id has a Markdown link, but the text of a definition file must not link to the specification",
		},
		{
			name: "an event with a field name that is not valid",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, eventsList, `fields { name: "version" type: TYPE_STRING }`, `fields { name: "serverVersion" type: TYPE_STRING }`)
			},
			want: `defs/events.txtpb: item 1: the field "serverVersion" of the event "server_started" must be lowercase letters, with one "_" between them`,
		},
		{
			name: "an event with a field twice",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, eventsList, `fields { name: "settings" type: TYPE_OBJECT }`, `fields { name: "version" type: TYPE_OBJECT }`)
			},
			want: `defs/events.txtpb: item 1: the event "server_started" has the field "version" twice`,
		},
		{
			name: "an event with two fields that give one Go parameter",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, eventsList, `fields { name: "kind" type: TYPE_STRING }`, `fields { name: "job_i_d" type: TYPE_STRING }`)
			},
			want: `defs/events.txtpb: item 39: the fields "job_id" and "job_i_d" of the event "job_state_changed" give the same Go parameter jobID`,
		},
		{
			name: "an event with a field that has no type",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, eventsList, `fields { name: "version" type: TYPE_STRING }`, `fields { name: "version" }`)
			},
			want: `defs/events.txtpb: item 1: the field "version" of the event "server_started" has the type "TYPE_UNSPECIFIED", but the type of a field must be TYPE_STRING, TYPE_UNSIGNED_INTEGER, TYPE_OBJECT, or TYPE_STRING_ARRAY`,
		},
		{
			name: "an optional field with no note",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, eventsList, `fields { name: "version" type: TYPE_STRING }`, `fields { name: "version" type: TYPE_STRING optional: true }`)
			},
			want: `defs/events.txtpb: item 1: the field "version" of the event "server_started" is optional, but it has no note that says when the line does not have it`,
		},
		{
			name: "an event that is not unique",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, eventsList, `name: "server_stopping"`, `name: "server_started"`)
			},
			want: `defs/events.txtpb: item 2: the name "server_started" is not unique`,
		},
		{
			name: "an event that gives the identifier of the record type",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, eventsList, `name: "server_stopping"`, `name: "record"`)
			},
			want: `defs/events.txtpb: item 2: the name "record" gives the Go identifier Record, which the type Record also gives`,
		},
		{
			name: "an audit event at a level other than info",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, eventsList, "name: \"audit\"\n  level: LEVEL_INFO\n", "name: \"audit\"\n  level: LEVEL_WARN\n")
			},
			want: `defs/events.txtpb: item 42: the event "audit" has the level LEVEL_WARN, but an audit line is at the level LEVEL_INFO`,
		},
		{
			name: "a list of events with no audit event",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, eventsList, `name: "audit"`, `name: "audit_written"`)
			},
			want: `defs/events.txtpb: the list has no event "audit", but an audit line has this event`,
		},
		{
			name: "a schema of events with a field of another type",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, eventsSchema, "Level level = 2;", "string level = 2;")
			},
			want: "defs/events.txtpb: the message osmia.defs.v1.Event must have exactly these fields, in this order: string name; Level level; string message; string description; repeated Field fields",
		},
		{
			name: "a schema of events with another field in the list message",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, eventsSchema, "repeated Event events = 1;", "repeated Event events = 1;\n  string title = 3;")
			},
			want: "defs/events.txtpb: the message osmia.defs.v1.EventList must have exactly these fields, in this order: repeated Event events; repeated string retired",
		},
		{
			name: "a schema of the CLI with a command that has no kind",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, cliSchema, "  Kind kind = 3;\n  // The state", "  string kind = 3;\n  // The state")
			},
			want: "defs/cli.txtpb: the message osmia.defs.v1.CliCommand must have exactly these fields, in this order: string name; repeated string arguments; Kind kind; string server_state; string description",
		},
		{
			name: "a CLI command that is not lowercase words",
			edit: cliEdit(`name: "migrate up"`, `name: "migrate  up"`),
			want: `defs/cli.txtpb: item 2 of commands: the command "migrate  up" must be words of lowercase letters and digits joined by "-", separated by one space`,
		},
		{
			name: "a CLI command that is not unique",
			edit: cliEdit(`name: "migrate status"`, `name: "migrate up"`),
			want: `defs/cli.txtpb: item 3 of commands: the command "migrate up" is not unique`,
		},
		{
			name: "a CLI command that gives the Go identifier of a type",
			edit: cliEdit(`name: "migrate up"`, `name: "kind"`),
			want: `defs/cli.txtpb: the command "kind" gives the Go identifier CommandKind, which the type CommandKind also gives`,
		},
		{
			name: "a CLI command with an argument that is not in angle brackets",
			edit: cliEdit(`arguments: "<id>"`, `arguments: "id"`),
			want: `defs/cli.txtpb: item 6 of commands: the argument "id" of the command "jobs wait" must be "<", lowercase words joined by "-", and ">"`,
		},
		{
			name: "a CLI command with a repeating argument that is not the last",
			edit: cliEdit("arguments: \"<node-id>\"\n  arguments: \"<raft-address>\"", "arguments: \"<node-id>...\"\n  arguments: \"<raft-address>\""),
			want: `defs/cli.txtpb: item 9 of commands: the argument "<node-id>..." of the command "cluster add" repeats, but it is not the last argument`,
		},
		{
			name: "a CLI command with no kind",
			edit: cliEdit("name: \"sql\"\n  kind: KIND_REMOTE\n", "name: \"sql\"\n"),
			want: `defs/cli.txtpb: item 1 of commands: the command "sql" has the kind "KIND_UNSPECIFIED", but a command must have one of the kinds of the enum other than KIND_UNSPECIFIED`,
		},
		{
			name: "a local CLI command with no server state",
			edit: cliEdit(`server_state: "Running or stopped"`, ``),
			want: `defs/cli.txtpb: item 17 of commands: the command "status" of KIND_LOCAL has no server_state`,
		},
		{
			name: "a remote CLI command with a server state",
			edit: cliEdit("kind: KIND_REMOTE\n", "kind: KIND_REMOTE\n  server_state: \"Must be stopped\"\n"),
			want: `defs/cli.txtpb: item 1 of commands: the command "sql" has a server_state, but only a command of KIND_LOCAL has one`,
		},
		{
			name: "a CLI command with no description",
			edit: cliEdit(`description: "List the jobs"`, ``),
			want: `defs/cli.txtpb: item 5 of commands: the command "jobs" has no description`,
		},
		{
			name: "a CLI command with a link",
			edit: cliEdit(`List the jobs`, `List the [jobs](jobs.ja.md)`),
			want: "defs/cli.txtpb: item 5: the field description has a Markdown link, but the text of a definition file must not link to the specification",
		},
		{
			name: "a CLI command with arguments whose words begin another command",
			edit: cliEdit(`name: "jobs"`+"\n", `name: "jobs"`+"\n  arguments: \"<id>\"\n"),
			want: `defs/cli.txtpb: the command "jobs" takes arguments, but its words begin the command "jobs wait", so an argument could be a word of the other command`,
		},
		{
			name: "a CLI option that does not begin with two hyphens",
			edit: cliEdit(`name: "--addr"`, `name: "addr"`),
			want: `defs/cli.txtpb: item 1 of options: the option "addr" must be "--" and then lowercase words joined by "-"`,
		},
		{
			name: "a CLI option that is not unique",
			edit: cliEdit(`name: "--token"`, `name: "--addr"`),
			want: `defs/cli.txtpb: item 2 of options: the option "--addr" is not unique`,
		},
		{
			name: "a CLI option with an environment variable that is not uppercase",
			edit: cliEdit(`env: "OSMIA_ADDR"`, `env: "osmia_addr"`),
			want: `defs/cli.txtpb: item 1 of options: the environment variable "osmia_addr" of the option "--addr" must be "OSMIA_" and then uppercase words joined by "_"`,
		},
		{
			name: "a CLI option with an environment variable that is not unique",
			edit: cliEdit(`env: "OSMIA_TOKEN"`, `env: "OSMIA_ADDR"`),
			want: `defs/cli.txtpb: item 2 of options: the environment variable "OSMIA_ADDR" of the option "--token" is not unique`,
		},
		{
			name: "a CLI option with no scope",
			edit: cliEdit("env: \"OSMIA_ADDR\"\n  scope: SCOPE_REMOTE\n", "env: \"OSMIA_ADDR\"\n"),
			want: `defs/cli.txtpb: item 1 of options: the option "--addr" has the scope "SCOPE_UNSPECIFIED", but an option must have one of the scopes of the enum other than SCOPE_UNSPECIFIED`,
		},
		{
			name: "a CLI option with no kind",
			edit: cliEdit("scope: SCOPE_REMOTE\n  kind: KIND_ADDRESS\n", "scope: SCOPE_REMOTE\n"),
			want: `defs/cli.txtpb: item 1 of options: the option "--addr" has the kind "KIND_UNSPECIFIED", but an option must have one of the kinds of the enum other than KIND_UNSPECIFIED`,
		},
		{
			name: "a CLI option with no description",
			edit: cliEdit(`description: "The tenant ([<type>:]<id>) for the operation; without <type>, the only tenant type of the instance"`, ``),
			want: `defs/cli.txtpb: item 3 of options: the option "--tenant" has no description`,
		},
		{
			name: "a CLI option with both a default value and a default text",
			edit: cliEdit(`default_value: "127.0.0.1:7600"`, `default_value: "127.0.0.1:7600"`+"\n  default_text: \"the local server\""),
			want: `defs/cli.txtpb: item 1 of options: the option "--addr" has both default_value and default_text; give one of them`,
		},
		{
			name: "a CLI option with a default value that is not of its kind",
			edit: cliEdit(`default_value: "false"`, `default_value: "no"`),
			want: `defs/cli.txtpb: item 7 of options: the default value "no" of the option "--insecure" is not a value of the kind KIND_BOOL: a bool is "true" or "false"`,
		},
		{
			name: "a CLI exit code that is too large",
			edit: cliEdit("code: 3\n", "code: 256\n"),
			want: "defs/cli.txtpb: item 4 of exit_codes: the exit code 256 is larger than 255, the largest exit code that a process can report",
		},
		{
			name: "a CLI exit code that is not unique",
			edit: cliEdit("code: 3\n", "code: 1\n"),
			want: "defs/cli.txtpb: item 4 of exit_codes: the exit code 1 is not unique",
		},
		{
			name: "a CLI exit code with no meaning",
			edit: cliEdit(`meaning: "Success"`, `meaning: ""`),
			want: "defs/cli.txtpb: item 1 of exit_codes: the exit code 0 has no meaning",
		},
		{
			name: "a schema of events with another field in a field",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, eventsSchema, "bool optional = 4;", "bool optional = 4;\n  string unit = 5;")
			},
			want: "defs/events.txtpb: the message osmia.defs.v1.Field must have exactly these fields, in this order: string name; string note; Type type; bool optional",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dir := sourceTree(t)
			tt.edit(t, dir)
			wantRefused(t, dir, tt.want)
		})
	}
}

// TestWritesNothingWhenASourceIsBroken runs defgen as a program on a source
// that the code of defgen refuses, and on a schema that "buf build" refuses.
func TestWritesNothingWhenASourceIsBroken(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		edit func(t *testing.T, dir string)
		want string
	}{
		{
			name: "a list with a name that is not valid",
			edit: func(t *testing.T, dir string) { replace(t, dir, "defs/colors.txtpb", `name: "red"`, `name: "red-"`) },
			want: `defgen: defs/colors.txtpb: item 1: the name "red-" must be letters and digits`,
		},
		{
			name: "a schema that does not compile",
			edit: func(t *testing.T, dir string) {
				replace(t, dir, "proto/osmia/defs/v1/colors.proto", "message Color {", "message Color")
			},
			want: "defgen: go tool -modfile=tools/buf/go.mod buf build --as-file-descriptor-set --output",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			dir := newTree(t)
			tt.edit(t, dir)
			before := snapshot(t, dir)

			code, out := runDefgen(t, dir)
			if code != exitFailure {
				t.Errorf("defgen exited with %d, want %d:\n%s", code, exitFailure, out)
			}
			if !strings.Contains(out, tt.want) {
				t.Errorf("the output does not contain %q:\n%s", tt.want, out)
			}
			if !maps.Equal(before, snapshot(t, dir)) {
				t.Error("defgen changed the tree")
			}
		})
	}
}

func TestEventFieldsThatAreGoKeywords(t *testing.T) {
	t.Parallel()
	const name = "internal/gen/defs/events/zz_generated.go"
	dir := newTree(t)
	replace(t, dir, "defs/events.txtpb", `fields { name: "kind" type: TYPE_STRING }`, `fields { name: "type" type: TYPE_STRING }`)
	replace(t, dir, "defs/events.txtpb", `fields { name: "state" type: TYPE_STRING }`, `fields { name: "r" type: TYPE_STRING }`)
	want, err := listOutputsOf(t, dir)
	if err != nil {
		t.Fatalf("defgen refused the sources: %v", err)
	}
	got := string(want[name])
	if want := "func JobStateChanged(jobID, type_, r_ dberr.Msg) Record {"; !strings.Contains(got, want) {
		t.Errorf("the generated Go code does not contain %q:\n%s", want, got)
	}
	writeFile(t, dir, name, got)
	vet := exec.Command("go", "vet", "./internal/gen/defs/events")
	vet.Dir = dir
	if out, err := vet.CombinedOutput(); err != nil {
		t.Errorf("go vet on the generated Go code of the events: %v\n%s", err, out)
	}
}

func TestRejectsAnUnknownArgument(t *testing.T) {
	t.Parallel()
	dir := newTree(t)
	before := snapshot(t, dir)
	code, out := runDefgen(t, dir, "docs")
	if code != exitUsage || out != "defgen: unexpected argument \"docs\"\n" {
		t.Errorf("defgen docs exited with %d:\n%s", code, out)
	}
	if !maps.Equal(before, snapshot(t, dir)) {
		t.Error("defgen changed the tree")
	}
}

func TestAcceptsTheLargestExitCode(t *testing.T) {
	t.Parallel()
	dir := sourceTree(t)
	replace(t, dir, "defs/serverexitcodes.txtpb", "code: 2\n", "code: 255\n")
	want, err := listOutputsOf(t, dir)
	if err != nil {
		t.Fatalf("defgen refused the sources: %v", err)
	}
	src := string(want["internal/gen/defs/serverexitcodes/zz_generated.go"])
	if !strings.Contains(src, "Code255 = Item{f: fields{code: 255, ") {
		t.Errorf("the generated Go code has no item for the exit code 255:\n%s", src)
	}
}

func TestDefaultFromAFlagWhoseDefaultIsFromAnotherFlag(t *testing.T) {
	t.Parallel()
	dir := sourceTree(t)
	replace(t, dir, "defs/serverflags.txtpb", "name: \"--raft-listen\"\n  kind: KIND_ADDRESS\n", "name: \"--raft-listen\"\n  kind: KIND_ADDRESS\n  default_same_as: \"--listen\"\n")
	wantRefused(t, dir, `defs/serverflags.txtpb: item 14: the default of the flag "--raft-advertise" is the value of "--raft-listen", whose default is the value of another flag; name that flag`)
}

// TestCompileGivesWhatBufBuildGives checks compile, with which the tests
// compile a changed schema. compile is another compiler than the one of "buf
// build". For the Protobuf files of the repository, the two must give the
// same descriptors, with the same comments.
//
// The test accepts the two points in which the compilers differ. They put the
// source locations of a file in different orders. And "buf build" leaves out
// the line break at the end of a trailing comment.
func TestCompileGivesWhatBufBuildGives(t *testing.T) {
	t.Parallel()
	if len(repoProtos) == 0 {
		t.Fatal("the tree has no Protobuf file")
	}
	files, err := compile(t.Context(), repoProtos)
	if err != nil {
		t.Fatal(err)
	}
	for name := range repoProtos {
		compiled, err := files.FindFileByPath(name)
		if err != nil {
			t.Errorf("compile: %v", err)
			continue
		}
		built, err := repoSchemas.FindFileByPath(name)
		if err != nil {
			t.Errorf("buf build: %v", err)
			continue
		}
		got, want := protodesc.ToFileDescriptorProto(compiled), protodesc.ToFileDescriptorProto(built)
		gotLocations, wantLocations := takeLocations(got), takeLocations(want)
		if !proto.Equal(got, want) {
			t.Errorf("%s: the descriptor of compile differs from the one of buf build", name)
		}
		if len(gotLocations) != len(wantLocations) {
			t.Errorf("%s: compile gives %d source locations, and buf build gives %d", name, len(gotLocations), len(wantLocations))
			continue
		}
		for i, got := range gotLocations {
			if want := wantLocations[i]; !proto.Equal(got, want) {
				t.Errorf("%s: a source location of compile differs from the one of buf build:\ngot:  %v\nwant: %v", name, got, want)
				break
			}
		}
	}
}

// takeLocations removes the source locations from fd, and returns them in the
// order of their paths and spans. A trailing comment in the result has no
// line break at its end.
func takeLocations(fd *descriptorpb.FileDescriptorProto) []*descriptorpb.SourceCodeInfo_Location {
	locations := fd.GetSourceCodeInfo().GetLocation()
	fd.SourceCodeInfo = nil
	for _, l := range locations {
		if l.TrailingComments != nil {
			l.TrailingComments = proto.String(strings.TrimSuffix(l.GetTrailingComments(), "\n"))
		}
	}
	slices.SortFunc(locations, func(a, b *descriptorpb.SourceCodeInfo_Location) int {
		if c := slices.Compare(a.GetPath(), b.GetPath()); c != 0 {
			return c
		}
		return slices.Compare(a.GetSpan(), b.GetSpan())
	})
	return locations
}

type countingFS struct {
	fsys  fs.FS
	reads map[string]int
}

func (c *countingFS) Open(name string) (fs.File, error) {
	if strings.HasPrefix(name, model.DefsDir+"/") && strings.HasSuffix(name, ".txtpb") {
		c.reads[name]++
	}
	return c.fsys.Open(name)
}

func (c *countingFS) Glob(pattern string) ([]string, error) {
	return fs.Glob(c.fsys, pattern)
}

func TestLoadReadsEachDefFileOnce(t *testing.T) {
	t.Parallel()
	cfs := &countingFS{fsys: os.DirFS(repoDir), reads: map[string]int{}}
	bundle, err := model.Load(cfs, repoSchemas)
	if err != nil {
		t.Fatalf("model.Load: %v", err)
	}
	if len(bundle.Docs()) == 0 {
		t.Fatal("model.Load returned no docs")
	}
	for _, doc := range bundle.Docs() {
		if got := cfs.reads[doc.Path()]; got != 1 {
			t.Errorf("%s was opened %d times during model.Load, want 1", doc.Path(), got)
		}
	}
	if len(cfs.reads) != len(bundle.Docs()) {
		t.Errorf("opened %d distinct def files, bundle has %d docs", len(cfs.reads), len(bundle.Docs()))
	}
}

func TestBundleImmutability(t *testing.T) {
	t.Parallel()
	bundle, err := model.Load(os.DirFS(repoDir), repoSchemas)
	if err != nil {
		t.Fatalf("model.Load: %v", err)
	}

	wantPath := bundle.Docs()[0].Path()
	docsCopy := bundle.Docs()
	docsCopy[0] = model.SourceDoc{}
	if got := bundle.Docs()[0].Path(); got != wantPath {
		t.Errorf("mutating Docs slice changed Bundle: got %q, want %q", got, wantPath)
	}

	// Clearing retired on one cloned message must not disturb another clone or emit.
	var docWithRetired model.SourceDoc
	for _, d := range bundle.Docs() {
		if d.Name() == "keys" {
			docWithRetired = d
			break
		}
	}
	if docWithRetired.Name() == "" {
		t.Fatal("keys doc missing")
	}
	msg1 := docWithRetired.CloneMessage()
	rf := docWithRetired.Descriptor().Fields().ByName(model.RetiredField)
	beforeLen := msg1.Get(rf).List().Len()
	if beforeLen == 0 {
		t.Fatal("keys doc has no retired entries; cannot test CloneMessage isolation")
	}
	msg1.Clear(rf)
	msg2 := docWithRetired.CloneMessage()
	if got := msg2.Get(rf).List().Len(); got != beforeLen {
		t.Errorf("clearing retired on CloneMessage affected another clone: got %d, want %d", got, beforeLen)
	}

	// Mutating KeyKind slices returned by Tag() must not mutate either the
	// KeyKind value itself or Bundle.
	keys, ok := bundle.Keys()
	if !ok {
		t.Fatal("keys list missing from Bundle")
	}
	kind := keys.Kinds()[0]
	wantTag := bytes.Clone(kind.Tag())
	kMut := kind.Tag()
	kMut[0] ^= 0xff
	if got := kind.Tag(); !bytes.Equal(got, wantTag) {
		t.Errorf("mutating KeyKind.Tag changed KeyKind: got %x, want %x", got, wantTag)
	}
	keysAfter, ok := bundle.Keys()
	if !ok {
		t.Fatal("keys list missing from Bundle after mutation")
	}
	if got := keysAfter.Kinds()[0].Tag(); !bytes.Equal(got, wantTag) {
		t.Errorf("mutating KeyKind.Tag changed Bundle: got %x, want %x", got, wantTag)
	}
}
