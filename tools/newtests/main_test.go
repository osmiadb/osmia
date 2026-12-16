package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// writeTree writes the files into a new directory and returns its path. The
// keys are slash-separated paths.
func writeTree(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for name, content := range files {
		p := filepath.Join(root, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func runNewtests(args ...string) (code int, stdout, stderr string) {
	var out, errOut bytes.Buffer
	code = run(args, &out, &errOut)
	return code, out.String(), errOut.String()
}

// testFile returns a test file of the package p with the declarations.
func testFile(p string, decls ...string) string {
	return "package " + p + "\n\nimport \"testing\"\n\n" + strings.Join(decls, "\n\n") + "\n"
}

// added runs newtests on the trees before and after, and returns its
// output. It fails t when newtests does not exit with 0 or writes to its
// standard error.
func added(t *testing.T, before, after map[string]string) string {
	t.Helper()
	code, stdout, stderr := runNewtests(writeTree(t, before), writeTree(t, after))
	if code != 0 || stderr != "" {
		t.Fatalf("newtests exited with %d, and wrote %q to its standard error", code, stderr)
	}
	return stdout
}

func TestATestOfTheHeadThatTheBaseDoesNotHaveIsAdded(t *testing.T) {
	before := map[string]string{
		"a/a_test.go": testFile("a", "func TestOld(t *testing.T) {}", "func FuzzOld(f *testing.F) {}"),
	}
	after := map[string]string{
		"a/a_test.go":      testFile("a", "func TestOld(t *testing.T) {}", "func FuzzOld(f *testing.F) {}", "func TestNew(t *testing.T) {}", "func FuzzNew(f *testing.F) {}"),
		"a/more_test.go":   testFile("a_test", "func TestAnother(t *testing.T) {}"),
		"b/c/c_test.go":    testFile("c", "func TestInANewPackage(t *testing.T) {}"),
		"root_test.go":     testFile("root", "func TestAtTheRoot(t *testing.T) {}"),
		"d/unchanged.go":   "package d\n",
		"d/same_test.go":   testFile("d"),
		"e/e_test.go":      testFile("e", "func TestOld(t *testing.T) {}"),
		"a/a_internal.txt": "func TestNotGo(t *testing.T) {}",
	}
	want := ".\tTestAtTheRoot\n" +
		"./a\tFuzzNew|TestAnother|TestNew\n" +
		"./b/c\tTestInANewPackage\n" +
		"./e\tTestOld\n"
	if got := added(t, before, after); got != want {
		t.Errorf("newtests printed\n%s\nwant\n%s", got, want)
	}
}

func TestNoAddedTestPrintsNothing(t *testing.T) {
	tree := map[string]string{
		"a/a_test.go": testFile("a", "func TestOld(t *testing.T) {}"),
	}
	smaller := map[string]string{
		"a/a_test.go": testFile("a"),
	}
	if got := added(t, tree, tree); got != "" {
		t.Errorf("newtests printed %q for the same trees, want nothing", got)
	}
	if got := added(t, tree, smaller); got != "" {
		t.Errorf("newtests printed %q for a change that removes a test, want nothing", got)
	}
}

func TestARenamedOrMovedTestIsAddedAndAChangedBodyIsNot(t *testing.T) {
	before := map[string]string{
		"a/a_test.go":     testFile("a", "func TestRenamed(t *testing.T) {}", "func TestChanged(t *testing.T) {}"),
		"a/moved_test.go": testFile("a", "func TestMoved(t *testing.T) {}"),
	}
	after := map[string]string{
		"a/a_test.go":  testFile("a", "func TestRenamedNow(t *testing.T) {}", "func TestChanged(t *testing.T) { t.Log(1) }"),
		"b/b_test.go":  testFile("b", "func TestMoved(t *testing.T) {}"),
		"a/to_test.go": testFile("a"),
	}
	want := "./a\tTestRenamedNow\n" +
		"./b\tTestMoved\n"
	if got := added(t, before, after); got != want {
		t.Errorf("newtests printed\n%s\nwant\n%s", got, want)
	}
}

func TestTheFilesOfEitherBuildCount(t *testing.T) {
	after := map[string]string{
		"a/release_test.go":   "//go:build !osmiatest\n\n" + testFile("a", "func TestOfTheRelease(t *testing.T) {}"),
		"a/osmiatest_test.go": "//go:build osmiatest\n\n" + testFile("a", "func TestOfTheTestOnlyBuild(t *testing.T) {}"),
		"a/ignored_test.go":   "//go:build ignore\n\n" + testFile("a", "func TestOfNoBuild(t *testing.T) {}"),
		"a/other_test.go":     "//go:build sometag\n\n" + testFile("a", "func TestOfAnotherTag(t *testing.T) {}"),
		"a/_hidden_test.go":   testFile("a", "func TestOfAHiddenFile(t *testing.T) {}"),
	}
	want := "./a\tTestOfTheRelease|TestOfTheTestOnlyBuild\n"
	if got := added(t, nil, after); got != want {
		t.Errorf("newtests printed\n%s\nwant\n%s", got, want)
	}
}

func TestATestInTheBaseOfTheOtherBuildIsNotAdded(t *testing.T) {
	before := map[string]string{
		"a/a_test.go": "//go:build osmiatest\n\n" + testFile("a", "func TestMovedToTheRelease(t *testing.T) {}"),
	}
	after := map[string]string{
		"a/a_test.go": "//go:build !osmiatest\n\n" + testFile("a", "func TestMovedToTheRelease(t *testing.T) {}"),
	}
	if got := added(t, before, after); got != "" {
		t.Errorf("newtests printed %q, want nothing", got)
	}
}

func TestOnlyTheFunctionsThatGoTestRunsAreTests(t *testing.T) {
	after := map[string]string{
		"a/a_test.go": testFile("a",
			"func Test(t *testing.T) {}",
			"func Test_underscore(t *testing.T) {}",
			"func TestÄ(t *testing.T) {}",
			"func TestMain(t *testing.T) {}",
			"func TestUnnamed(*testing.T) {}",
			"func Testlower(t *testing.T) {}",
			"func TestOfM(m *testing.M) {}",
			"func TestTwo(t *testing.T, u *testing.T) {}",
			"func TestValue(t testing.T) {}",
			"func TestResult(t *testing.T) error { return nil }",
			"func BenchmarkX(b *testing.B) {}",
			"func FuzzX(f *testing.F) {}",
			"func Fuzz(f *testing.F) {}",
			"func Fuzzlower(f *testing.F) {}",
			"func FuzzOfT(t *testing.T) {}",
			"func TestOfF(f *testing.F) {}",
			"func FuzzResult(f *testing.F) error { return nil }",
			"func ExampleX() {}",
			"type s struct{}",
			"func (s) TestMethod(t *testing.T) {}",
			"var TestVar = 1",
		),
		"b/b_test.go": "package b\n\nimport tt \"testing\"\n\nfunc TestOfAnAlias(t *tt.T) {}\n\nfunc FuzzOfAnAlias(f *tt.F) {}\n",
		"c/c_test.go": "package c\n\nimport . \"testing\"\n\nfunc TestOfADotImport(t *T) {}\n",
		"d/d_test.go": "package d\n\nimport \"testing\"\n\nfunc TestMain(m *testing.M) { m.Run() }\n",
	}
	want := "./a\tFuzz|FuzzX|Test|TestMain|TestUnnamed|Test_underscore|TestÄ\n" +
		"./b\tFuzzOfAnAlias|TestOfAnAlias\n" +
		"./c\tTestOfADotImport\n"
	if got := added(t, nil, after); got != want {
		t.Errorf("newtests printed\n%s\nwant\n%s", got, want)
	}
}

func TestTheDirectoriesThatGoSkipsAreSkipped(t *testing.T) {
	after := map[string]string{
		"a/testdata/x/x_test.go": testFile("x", "func TestInTestdata(t *testing.T) {}"),
		"a/.hidden/h_test.go":    testFile("h", "func TestInAHiddenDirectory(t *testing.T) {}"),
		"a/_skip/s_test.go":      testFile("s", "func TestInAnUnderscoreDirectory(t *testing.T) {}"),
		"testdata/t_test.go":     testFile("t", "func TestInTheTopTestdata(t *testing.T) {}"),
	}
	if got := added(t, nil, after); got != "" {
		t.Errorf("newtests printed %q, want nothing", got)
	}
}

func TestATreeThatCannotBeReadIsAnError(t *testing.T) {
	good := writeTree(t, map[string]string{"a/a_test.go": testFile("a", "func TestA(t *testing.T) {}")})
	broken := writeTree(t, map[string]string{"a/a_test.go": "package a\n\nfunc TestA(t *testing.T {}\n"})
	missing := filepath.Join(t.TempDir(), "missing")
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"no arguments", nil, "newtests: usage: newtests <base> [root]\n"},
		{"three arguments", []string{good, good, good}, "newtests: usage: newtests <base> [root]\n"},
		{"a base that does not exist", []string{missing, good}, "newtests: read the base " + missing + ": "},
		{"a root that does not exist", []string{good, missing}, "newtests: read " + missing + ": "},
		{"a base that does not parse", []string{broken, good}, "newtests: read the base " + broken + ": "},
		{"a root that does not parse", []string{good, broken}, "newtests: read " + broken + ": "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, stdout, stderr := runNewtests(tc.args...)
			if code != exitError || stdout != "" || !strings.HasPrefix(stderr, tc.want) {
				t.Errorf("newtests exited with %d, printed %q, and wrote %q to its standard error; want %d, nothing, and a message that starts with %q", code, stdout, stderr, exitError, tc.want)
			}
		})
	}
}

func TestTheRootDefaultsToTheCurrentDirectory(t *testing.T) {
	base := writeTree(t, nil)
	after := writeTree(t, map[string]string{"a/a_test.go": testFile("a", "func TestA(t *testing.T) {}")})
	t.Chdir(after)
	code, stdout, stderr := runNewtests(base)
	if code != 0 || stdout != "./a\tTestA\n" || stderr != "" {
		t.Errorf("newtests exited with %d, printed %q, and wrote %q to its standard error; want 0, %q, and nothing", code, stdout, stderr, "./a\tTestA\n")
	}
}
