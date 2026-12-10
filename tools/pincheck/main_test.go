package main

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

const hash = "11d5960a326750d5838078e36cf38b85af677262"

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

func runPincheck(args ...string) (code int, stdout, stderr string) {
	var out, errOut bytes.Buffer
	code = run(args, &out, &errOut)
	return code, out.String(), errOut.String()
}

func TestPinned(t *testing.T) {
	root := writeTree(t, map[string]string{
		".github/workflows/ci.yml": `permissions:
  contents: read

jobs:
  a:
    steps:
      - uses: actions/checkout@` + hash + ` # v4.4.0
      - uses: ./.github/actions/go
      - name: Lint
        uses: "golangci/golangci-lint-action@` + hash + `" # v8.0.0
      - uses: docker://alpine@sha256:` + strings.Repeat("a", 64) + `
  b:
    uses: octo/repo/.github/workflows/w.yml@` + hash + ` # v1.0.0
`,
		".github/actions/go/action.yml": `runs:
  steps:
    - uses: actions/cache@` + hash + ` # v4.3.0
`,
	})
	code, stdout, stderr := runPincheck(root)
	if code != 0 || stdout != "" || stderr != "" {
		t.Fatalf("code %d, stdout %q, stderr %q; want 0 and no output", code, stdout, stderr)
	}
}

func TestUnpinned(t *testing.T) {
	root := writeTree(t, map[string]string{
		".github/workflows/ci.yml": `permissions:
  contents: read
jobs:
  a:
    steps:
      - uses: actions/checkout@v4
      - uses: actions/checkout@` + hash + `
      - uses: actions/checkout@` + hash[:7] + ` # v4.4.0
      - uses: docker://alpine:3
`,
		".github/workflows/stress.yaml": `permissions: {}
jobs:
  a:
    uses: octo/repo/.github/workflows/w.yml@main
`,
		".github/actions/go/action.yml": `runs:
  steps:
    - uses: actions/cache@v4
`,
	})
	code, stdout, stderr := runPincheck(root)
	if code != exitViolation {
		t.Fatalf("code %d; want %d", code, exitViolation)
	}
	got := slices.Collect(strings.Lines(stdout))
	want := []string{
		".github/actions/go/action.yml:3: the action \"actions/cache@v4\" is not named by a full commit hash; name it as owner/repo@<40 hexadecimal digits> # <tag>\n",
		".github/workflows/ci.yml:6: the action \"actions/checkout@v4\" is not named by a full commit hash; name it as owner/repo@<40 hexadecimal digits> # <tag>\n",
		".github/workflows/ci.yml:7: the action \"actions/checkout@" + hash + "\" has no comment with its tag; add # <tag> after it\n",
		".github/workflows/ci.yml:8: the action \"actions/checkout@" + hash[:7] + "\" is not named by a full commit hash; name it as owner/repo@<40 hexadecimal digits> # <tag>\n",
		".github/workflows/ci.yml:9: the image \"docker://alpine:3\" is not named by a digest; name it as image@sha256:<digest>\n",
		".github/workflows/stress.yaml:4: the action \"octo/repo/.github/workflows/w.yml@main\" is not named by a full commit hash; name it as owner/repo@<40 hexadecimal digits> # <tag>\n",
	}
	if !slices.Equal(got, want) {
		t.Errorf("problems:\n%s\nwant:\n%s", strings.Join(got, ""), strings.Join(want, ""))
	}
	if stderr != "pincheck: workflow problems: 6\n" {
		t.Errorf("stderr %q", stderr)
	}
}

func TestPermissionsValid(t *testing.T) {
	root := writeTree(t, map[string]string{
		".github/workflows/top.yml": `name: top
permissions:
  contents: read
jobs:
  a:
    runs-on: ubuntu-latest
    steps:
      - run: echo ok
  b:
    runs-on: ubuntu-latest
    steps:
      - run: echo ok
`,
		".github/workflows/empty-top.yml": `name: empty-top
permissions: {}
jobs:
  a:
    runs-on: ubuntu-latest
`,
		".github/workflows/per-job.yaml": `name: scorecard
jobs:
  analysis:
    runs-on: ubuntu-latest
    permissions:
      security-events: write
      id-token: write
      contents: read
    steps:
      - uses: actions/checkout@` + hash + ` # v4.4.0
  verify:
    permissions: {}
    runs-on: ubuntu-latest
`,
		// Composite actions do not declare permissions:.
		".github/actions/helper/action.yml": `name: helper
runs:
  using: composite
  steps:
    - shell: bash
      run: echo ok
`,
	})
	code, stdout, stderr := runPincheck(root)
	if code != 0 || stdout != "" || stderr != "" {
		t.Fatalf("code %d, stdout %q, stderr %q; want 0 and no output", code, stdout, stderr)
	}
}

func TestPermissionsMissing(t *testing.T) {
	root := writeTree(t, map[string]string{
		".github/workflows/none.yml": `name: none
jobs:
  build:
    runs-on: ubuntu-latest
    steps:
      - run: echo ok
`,
		".github/workflows/partial.yml": `name: partial
jobs:
  ok-job:
    permissions:
      contents: read
    runs-on: ubuntu-latest
  missing-job:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@` + hash + ` # v4.4.0
        with:
          permissions: read
`,
		".github/workflows/null-perm.yml": `permissions: # no scopes
jobs:
  a:
    runs-on: ubuntu-latest
`,
		".github/workflows/no-jobs.yml": `name: empty
on: workflow_dispatch
`,
	})
	code, stdout, stderr := runPincheck(root)
	if code != exitViolation {
		t.Fatalf("code %d; want %d", code, exitViolation)
	}
	got := slices.Collect(strings.Lines(stdout))
	want := []string{
		".github/workflows/no-jobs.yml:1: workflow does not declare permissions:; declare permissions: at the workflow top level or on every job\n",
		".github/workflows/none.yml:3: job \"build\" does not declare permissions:; declare permissions: at the workflow top level or on every job\n",
		".github/workflows/null-perm.yml:3: job \"a\" does not declare permissions:; declare permissions: at the workflow top level or on every job\n",
		".github/workflows/partial.yml:7: job \"missing-job\" does not declare permissions:; declare permissions: at the workflow top level or on every job\n",
	}
	if !slices.Equal(got, want) {
		t.Errorf("problems:\n%s\nwant:\n%s", strings.Join(got, ""), strings.Join(want, ""))
	}
	if stderr != "pincheck: workflow problems: 4\n" {
		t.Errorf("stderr %q", stderr)
	}
}

func TestRunInjectionSafe(t *testing.T) {
	root := writeTree(t, map[string]string{
		".github/workflows/safe.yml": `name: safe
permissions:
  contents: read
defaults:
  run:
    shell: bash
jobs:
  check:
    runs-on: ubuntu-latest
    steps:
      - name: Pass untrusted fields via env
        env:
          PR_TITLE: ${{ github.event.pull_request.title }}
          PR_BODY: ${{ github.event.pull_request.body }}
          HEAD_REF: ${{ github.head_ref }}
          ISSUE_TITLE: ${{ github.event.issue.title }}
        run: |
          echo "$PR_TITLE"
          echo "$PR_BODY"
          echo "$HEAD_REF"
          echo "$ISSUE_TITLE"
      - run: echo "${{ github.sha }} ${{ github.event.pull_request.base.sha }} ${{ github.event.pull_request.head.sha }} ${{ matrix.part }}"
        env:
          PR_LABEL: ${{ github.event.pull_request.head.label }}
      - name: Safe if condition
        if: ${{ github.event.pull_request.title != '' }}
        run: echo ok
`,
		".github/actions/safe/action.yml": `name: safe
runs:
  using: composite
  steps:
    - shell: bash
      env:
        COMMENT: ${{ github.event.comment.body }}
      run: echo "$COMMENT"
`,
	})
	code, stdout, stderr := runPincheck(root)
	if code != 0 || stdout != "" || stderr != "" {
		t.Fatalf("code %d, stdout %q, stderr %q; want 0 and no output", code, stdout, stderr)
	}
}

func TestRunInjectionRejected(t *testing.T) {
	root := writeTree(t, map[string]string{
		".github/workflows/inject.yml": `permissions:
  contents: read
jobs:
  bad:
    runs-on: ubuntu-latest
    steps:
      - run: echo "${{ github.head_ref }}"
      - name: Multiline block
        run: |
          echo "${{ github.event.issue.title }}"
          echo "${{ github.event.pull_request.title }}"
          echo "${{ github.event.pull_request.body }}"
          echo "${{ github.event.pull_request.head.ref }}"
          echo "${{ github.event.pull_request.head.label }}"
          echo "${{ github.event.comment.body }}"
          echo "${{ github.event.review.body }}"
          echo "${{ github.event.discussion.title }}"
          echo "${{ github.event.commits[0].message }}"
          echo "${{ github.event.commits.*.message }}"
          echo "${{ github.event.pages[0].page_name }}"
          echo "${{ github.event.head_commit.message }}"
          echo "${{ github.event.head_commit.author.name }}"
          # ${{ GitHub.Head_Ref }}
      - name: Folded multiline expression
        run: >-
          echo "${{
            github.event.issue.body
          }}"
`,
		".github/actions/bad/action.yaml": `name: bad
runs:
  using: composite
  steps:
    - shell: bash
      run: echo "${{ github.event.pull_request.title }}"
`,
	})
	code, stdout, stderr := runPincheck(root)
	if code != exitViolation {
		t.Fatalf("code %d; want %d", code, exitViolation)
	}
	got := slices.Collect(strings.Lines(stdout))
	want := []string{
		".github/actions/bad/action.yaml:6: run script interpolates untrusted expression \"github.event.pull_request.title\"; pass it through an env: variable instead\n",
		".github/workflows/inject.yml:7: run script interpolates untrusted expression \"github.head_ref\"; pass it through an env: variable instead\n",
		".github/workflows/inject.yml:10: run script interpolates untrusted expression \"github.event.issue.title\"; pass it through an env: variable instead\n",
		".github/workflows/inject.yml:11: run script interpolates untrusted expression \"github.event.pull_request.title\"; pass it through an env: variable instead\n",
		".github/workflows/inject.yml:12: run script interpolates untrusted expression \"github.event.pull_request.body\"; pass it through an env: variable instead\n",
		".github/workflows/inject.yml:13: run script interpolates untrusted expression \"github.event.pull_request.head.ref\"; pass it through an env: variable instead\n",
		".github/workflows/inject.yml:14: run script interpolates untrusted expression \"github.event.pull_request.head.label\"; pass it through an env: variable instead\n",
		".github/workflows/inject.yml:15: run script interpolates untrusted expression \"github.event.comment.body\"; pass it through an env: variable instead\n",
		".github/workflows/inject.yml:16: run script interpolates untrusted expression \"github.event.review.body\"; pass it through an env: variable instead\n",
		".github/workflows/inject.yml:17: run script interpolates untrusted expression \"github.event.discussion.title\"; pass it through an env: variable instead\n",
		".github/workflows/inject.yml:18: run script interpolates untrusted expression \"github.event.commits[0].message\"; pass it through an env: variable instead\n",
		".github/workflows/inject.yml:19: run script interpolates untrusted expression \"github.event.commits.*.message\"; pass it through an env: variable instead\n",
		".github/workflows/inject.yml:20: run script interpolates untrusted expression \"github.event.pages[0].page_name\"; pass it through an env: variable instead\n",
		".github/workflows/inject.yml:21: run script interpolates untrusted expression \"github.event.head_commit.message\"; pass it through an env: variable instead\n",
		".github/workflows/inject.yml:22: run script interpolates untrusted expression \"github.event.head_commit.author.name\"; pass it through an env: variable instead\n",
		".github/workflows/inject.yml:23: run script interpolates untrusted expression \"GitHub.Head_Ref\"; pass it through an env: variable instead\n",
		".github/workflows/inject.yml:27: run script interpolates untrusted expression \"github.event.issue.body\"; pass it through an env: variable instead\n",
	}
	if !slices.Equal(got, want) {
		t.Errorf("problems:\n%s\nwant:\n%s", strings.Join(got, ""), strings.Join(want, ""))
	}
	if stderr != "pincheck: workflow problems: 17\n" {
		t.Errorf("stderr %q", stderr)
	}
}

func TestNoGithubDirectory(t *testing.T) {
	code, stdout, stderr := runPincheck(t.TempDir())
	if code != 0 || stdout != "" || stderr != "" {
		t.Fatalf("code %d, stdout %q, stderr %q; want 0 and no output", code, stdout, stderr)
	}
}

func TestUsage(t *testing.T) {
	code, _, stderr := runPincheck("a", "b")
	if code != exitError || !strings.Contains(stderr, "usage") {
		t.Fatalf("code %d, stderr %q; want %d and the usage", code, stderr, exitError)
	}
}

func TestUnreadableFile(t *testing.T) {
	root := writeTree(t, map[string]string{".github/workflows/ci.yml": "jobs:\n"})
	if err := os.Chmod(filepath.Join(root, ".github/workflows/ci.yml"), 0); err != nil {
		t.Fatal(err)
	}
	if f, err := os.Open(filepath.Join(root, ".github/workflows/ci.yml")); err == nil {
		_ = f.Close()
		t.Skip("the file can be read without permission, as by root")
	}
	code, _, stderr := runPincheck(root)
	if code != exitError || !strings.Contains(stderr, "ci.yml") {
		t.Fatalf("code %d, stderr %q; want %d and the name of the file", code, stderr, exitError)
	}
}

func TestWorkspaceCoverageValid(t *testing.T) {
	root := writeTree(t, map[string]string{
		"go.work": `go 1.27

use (
	.
	./api/go
	./sdk/go
)
`,
		".github/workflows/ci.yml": `permissions:
  contents: read
jobs:
  static:
    runs-on: ubuntu-latest
    steps:
      - run: go run ./tools/testcheck ./... ./api/go/... ./sdk/go/...
      - run: go run ./tools/msgcheck ./... ./api/go/... ./sdk/go/...
      - uses: golangci/golangci-lint-action@` + hash + ` # v9.3.0
        with:
          args: ./... ./api/go/... ./sdk/go/...
      - uses: golangci/golangci-lint-action@` + hash + ` # v9.3.0
        with:
          args: --build-tags osmiatest ./... ./api/go/... ./sdk/go/...
      - run: |
          for m in $(go list -m -f '{{.Dir}}'); do echo "$m"; done
  test:
    runs-on: ubuntu-latest
    steps:
      - run: |
          packages=$(go list ./... ./api/go/... ./sdk/go/... | grep -v '/test/conformance$')
          go test -count=2 $packages
`,
		".github/workflows/explore.yml": `permissions:
  contents: read
jobs:
  part:
    runs-on: ubuntu-latest
    steps:
      - run: |
          packages=$(go list -tags osmiatest ./... ./api/go/... ./sdk/go/... | grep -v '/test/conformance$')
          go test -race -exec /bin/true $packages
`,
		".github/actions/part/action.yml": `name: part
runs:
  using: composite
  steps:
    - shell: bash
      run: |
        packages=$(go list -tags osmiatest ./... ./api/go/... ./sdk/go/... | grep -v '/test/conformance$')
        go test -count=1 ./test/harness
        while IFS= read -r mod; do
          go test -C "$mod" -tags osmiatest -list '^Fuzz' ./...
        done < <(go list -m -f '{{.Dir}}')
`,
	})
	code, stdout, stderr := runPincheck(root)
	if code != 0 || stdout != "" || stderr != "" {
		t.Fatalf("code %d, stdout %q, stderr %q; want 0 and no output", code, stdout, stderr)
	}
}

func TestWorkspaceCoverageMissingModules(t *testing.T) {
	root := writeTree(t, map[string]string{
		"go.work": `go 1.27

use .
use ./api/go
use ./sdk/go // sdk module
`,
		".github/workflows/ci.yml": `permissions:
  contents: read
jobs:
  static:
    runs-on: ubuntu-latest
    steps:
      - run: go run ./tools/testcheck ./... ./api/go/...
      - run: go run ./tools/msgcheck ./...
      - uses: golangci/golangci-lint-action@` + hash + ` # v9.3.0
        with:
          args: --build-tags osmiatest ./...
      - uses: golangci/golangci-lint-action@` + hash + ` # v9.3.0
        with:
          version: v2.15.0
  test:
    runs-on: ubuntu-latest
    steps:
      - run: |
          packages=$(go list -tags osmiatest ./cmd/... ./internal/... | grep -v '/test/conformance$')
          go test $packages
`,
		".github/workflows/explore.yml": `permissions:
  contents: read
jobs:
  part:
    runs-on: ubuntu-latest
    steps:
      - run: |
          packages=$(go list -tags osmiatest ./... ./api/go/...)
          echo "$packages"
`,
		".github/actions/part/action.yml": `name: part
runs:
  using: composite
  steps:
    - shell: bash
      run: |
        packages=$(go list -tags osmiatest ./... ./api/go/...)
        go test -tags osmiatest -list '^Fuzz' ./internal/...
        go test -count=1 ./... ./api/go/... ./sdk/go/...
`,
	})
	code, stdout, stderr := runPincheck(root)
	if code != exitViolation {
		t.Fatalf("code %d, stdout %q, stderr %q; want %d", code, stdout, stderr, exitViolation)
	}
	got := slices.Collect(strings.Lines(stdout))
	want := []string{
		".github/actions/part/action.yml:7: go list does not cover go.work modules ./sdk/go/...\n",
		".github/actions/part/action.yml:8: the discovery of fuzz targets does not cover go.work modules ./..., ./api/go/..., ./sdk/go/...; discover modules with \"go list -m\" and \"go test -C\"\n",
		".github/workflows/ci.yml:7: testcheck does not cover go.work modules ./sdk/go/...\n",
		".github/workflows/ci.yml:8: msgcheck does not cover go.work modules ./api/go/..., ./sdk/go/...\n",
		".github/workflows/ci.yml:11: golangci-lint args do not cover go.work modules ./api/go/..., ./sdk/go/...\n",
		".github/workflows/ci.yml:12: golangci-lint args do not cover go.work modules ./..., ./api/go/..., ./sdk/go/...\n",
		".github/workflows/ci.yml:19: go list does not cover go.work modules ./..., ./api/go/..., ./sdk/go/...\n",
		".github/workflows/explore.yml:8: go list does not cover go.work modules ./sdk/go/...\n",
	}
	if !slices.Equal(got, want) {
		t.Errorf("problems:\n%s\nwant:\n%s", strings.Join(got, ""), strings.Join(want, ""))
	}
	if stderr != "pincheck: workflow problems: 8\n" {
		t.Errorf("stderr %q", stderr)
	}
}
