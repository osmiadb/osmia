package ghretry

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// fakeGh is a gh that keeps its state in the directory $FAKE_GH:
//
//   - calls has a line for each call, with its arguments.
//   - plan has a line for each failure to come: a prefix of the arguments, a
//     tab, and the kind of the failure. The next call whose arguments start
//     with the prefix of the first line takes that line. The kinds are 502,
//     404, 403 (gh api fails with that status before it acts),
//     secondary-403 (gh api fails on a secondary rate limit before it
//     acts), graphql-502 and graphql-429 (a command of gh fails with that
//     status before it acts), too-quickly (a GraphQL mutation of gh fails
//     on a secondary rate limit before it acts), network (gh cannot
//     connect), 502-after (gh acts, and then fails with 502), and
//     502-after-a-page (gh api pages writes its first page, and then fails
//     with 502).
//   - issues has a line for each issue: its number, a tab, and its title.
//   - comments has a line for each comment: the number of its issue.
//   - dispatches has a line for each run of a workflow that gh started.
//   - api has the output of gh api for each path, in a file named for the
//     path (see apiFile). gh api pages writes two pages.
//   - download has a directory for each run: gh run download writes its
//     files.
const fakeGh = `#!/usr/bin/env bash
set -eu
state=$FAKE_GH
printf '%s\n' "$*" >> "$state/calls"
kind=
if [ -s "$state/plan" ]; then
  IFS=$'\t' read -r prefix next < "$state/plan"
  if [[ "$*" == "$prefix"* ]]; then
    kind=$next
    tail -n +2 "$state/plan" > "$state/plan.next"
    mv "$state/plan.next" "$state/plan"
  fi
fi
fail() {
  case "$1" in
    502) echo "gh: Server Error (HTTP 502)" >&2 ;;
    graphql-502) echo "HTTP 502: Bad Gateway (https://api.github.com/graphql)" >&2 ;;
    404) echo "gh: Not Found (HTTP 404)" >&2 ;;
    403) echo "gh: Resource not accessible by integration (HTTP 403)" >&2 ;;
    secondary-403) echo "gh: You have exceeded a secondary rate limit. Please wait a few minutes before you try again. (HTTP 403)" >&2 ;;
    graphql-429) echo "HTTP 429: Too Many Requests (https://api.github.com/graphql)" >&2 ;;
    too-quickly) echo "GraphQL: was submitted too quickly (createIssue)" >&2 ;;
    network) echo 'Post "https://api.github.com/graphql": dial tcp 140.82.112.6:443: connect: connection refused' >&2 ;;
  esac
  exit 1
}
case "$kind" in
  502 | graphql-502 | 404 | 403 | secondary-403 | graphql-429 | too-quickly | network) fail "$kind" ;;
esac
case "$1 $2" in
  "issue list") cat "$state/issues" ;;
  "issue create")
    title=
    while [ $# -gt 0 ]; do
      if [ "$1" = --title ]; then
        title=$2
      fi
      shift
    done
    n=$(($(wc -l < "$state/issues") + 1))
    printf '%s\t%s\n' "$n" "$title" >> "$state/issues"
    echo "https://github.com/o/r/issues/$n" ;;
  "issue comment") echo "$3" >> "$state/comments" ;;
  "api pages")
    echo "page 1"
    if [ "$kind" = 502-after-a-page ]; then
      fail 502
    fi
    echo "page 2" ;;
  "api "*)
    response="$state/api/$(printf '%s' "$2" | tr -c 'A-Za-z0-9' '_')"
    if [ ! -f "$response" ]; then
      echo "the fake gh has no response for gh api $2" >&2
      exit 2
    fi
    cat "$response" ;;
  "run download")
    id=$3
    while [ $# -gt 0 ]; do
      if [ "$1" = --dir ]; then
        mkdir -p "$2"
        cp -R "$state/download/$id/." "$2/"
      fi
      shift
    done ;;
  "workflow run") printf '%s\n' "$*" >> "$state/dispatches" ;;
  *)
    echo "the fake gh has no command $1 $2" >&2
    exit 2 ;;
esac
if [ "$kind" = 502-after ]; then
  fail graphql-502
fi
`

// fakeSleep is a sleep that adds its argument as a line to the file sleeps
// of $FAKE_GH, and returns at once.
const fakeSleep = `#!/usr/bin/env bash
echo "$1" >> "$FAKE_GH/sleeps"
`

// fake is the state of a fake gh, and the directory of its commands.
type fake struct {
	state, bin string
}

// newFake returns a fake gh with the plan of failures and the open issues.
func newFake(t *testing.T, plan, issues string) *fake {
	t.Helper()
	f := &fake{state: t.TempDir(), bin: t.TempDir()}
	for name, content := range map[string]string{"plan": plan, "issues": issues, "calls": "", "comments": "", "sleeps": "", "dispatches": ""} {
		if err := os.WriteFile(filepath.Join(f.state, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for name, content := range map[string]string{"gh": fakeGh, "sleep": fakeSleep} {
		if err := os.WriteFile(filepath.Join(f.bin, name), []byte(content), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

// apiFile returns the name of the file of the output of gh api path: the
// path with each character other than a letter and a digit replaced by _.
func apiFile(path string) string {
	return strings.Map(func(r rune) rune {
		if 'a' <= r && r <= 'z' || 'A' <= r && r <= 'Z' || '0' <= r && r <= '9' {
			return r
		}
		return '_'
	}, path)
}

// respond makes gh api path write output.
func (f *fake) respond(t *testing.T, path, output string) {
	t.Helper()
	write(t, filepath.Join(f.state, "api", apiFile(path)), output)
}

// write writes content to the file at path, and makes its directory.
func write(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// read returns the lines of the file name of the state of f.
func (f *fake) read(t *testing.T, name string) []string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(f.state, name))
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	for line := range strings.Lines(string(b)) {
		lines = append(lines, strings.TrimSuffix(line, "\n"))
	}
	return lines
}

// bash runs the script with bash as a step of a workflow runs it, with the
// fake gh and the fake sleep, and with the variables env. It returns the exit
// code, the standard output, and the standard error.
func (f *fake) bash(t *testing.T, script string, env ...string) (int, string, string) {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "step.sh")
	if err := os.WriteFile(path, []byte(script), 0o644); err != nil {
		t.Fatal(err)
	}
	// A file of the step holds at most 64 MiB, so that a step that writes
	// without end fails before it fills the disk.
	cmd := exec.Command("bash", "--noprofile", "--norc", "-c", `ulimit -f 65536 && exec bash --noprofile --norc -eo pipefail "$0"`, path)
	cmd.Env = append(os.Environ(), "PATH="+f.bin+string(os.PathListSeparator)+os.Getenv("PATH"), "FAKE_GH="+f.state, "GITHUB_WORKSPACE="+root)
	cmd.Env = append(cmd.Env, env...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err = cmd.Run()
	code := 0
	if exit, ok := errors.AsType[*exec.ExitError](err); ok {
		code = exit.ExitCode()
	} else if err != nil {
		t.Fatal(err)
	}
	return code, stdout.String(), stderr.String()
}

// source is the line with which a step sources ghretry.sh.
const source = `. "$GITHUB_WORKSPACE/tools/ghretry/ghretry.sh"` + "\n"

// gh_retry tries a call again after an error of the server, a rate limit
// that a pause ends, or an error of the network, after the pauses 10, 30, and
// 60 seconds, and writes the output of the try that passed only. It fails at
// once on another error, and after the fourth try that failed.
func TestGhRetryTriesAgainOnlyOnAnErrorOfTheServerARateLimitOrTheNetwork(t *testing.T) {
	cases := []struct {
		name, plan   string
		code         int
		stdout       string
		calls        int
		sleeps       string
		stderrSuffix string
	}{
		{name: "no error", stdout: "page 1\npage 2\n", calls: 1},
		{name: "a 502 after a page", plan: "api pages\t502-after-a-page\n", stdout: "page 1\npage 2\n", calls: 2, sleeps: "10"},
		{name: "an error of the network", plan: "api pages\tnetwork\n", stdout: "page 1\npage 2\n", calls: 2, sleeps: "10"},
		{name: "three 502", plan: "api pages\t502\napi pages\t502\napi pages\t502\n", stdout: "page 1\npage 2\n", calls: 4, sleeps: "10\n30\n60"},
		{name: "four 502", plan: "api pages\t502\napi pages\t502\napi pages\t502\napi pages\t502\n", code: 1, calls: 4, sleeps: "10\n30\n60", stderrSuffix: "gh: Server Error (HTTP 502)\n"},
		{name: "a 404", plan: "api pages\t404\n", code: 1, calls: 1, stderrSuffix: "gh: Not Found (HTTP 404)\n"},
		{name: "a secondary rate limit", plan: "api pages\tsecondary-403\n", stdout: "page 1\npage 2\n", calls: 2, sleeps: "10"},
		{name: "a 429", plan: "api pages\tgraphql-429\napi pages\tgraphql-429\n", stdout: "page 1\npage 2\n", calls: 3, sleeps: "10\n30"},
		{name: "a 403 that is not a rate limit", plan: "api pages\t403\n", code: 1, calls: 1, stderrSuffix: "(HTTP 403)\n"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFake(t, c.plan, "")
			code, stdout, stderr := f.bash(t, source+"gh_retry api pages > \"$FAKE_GH/out\"\n")
			if code != c.code {
				t.Errorf("exit code %d, want %d; stderr:\n%s", code, c.code, stderr)
			}
			if got, err := os.ReadFile(filepath.Join(f.state, "out")); err != nil || c.code == 0 && string(got) != c.stdout {
				t.Errorf("the output of gh_retry %q (%v), want %q", got, err, c.stdout)
			}
			if stdout != "" {
				t.Errorf("the step wrote %q to its standard output, want nothing", stdout)
			}
			if got := len(f.read(t, "calls")); got != c.calls {
				t.Errorf("%d calls of gh, want %d", got, c.calls)
			}
			if got := strings.Join(f.read(t, "sleeps"), "\n"); got != c.sleeps {
				t.Errorf("pauses %q, want %q", got, c.sleeps)
			}
			if !strings.HasSuffix(stderr, c.stderrSuffix) {
				t.Errorf("stderr\n%s\nwant it to end with %q", stderr, c.stderrSuffix)
			}
		})
	}
}

// runBlock returns the script of a step in the file at path: the lines of
// its run block, without their indentation. The step is the one with the
// name step, or the one step of the file when step is "".
func runBlock(t *testing.T, path, step string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.SplitAfter(string(b), "\n")
	start, named := -1, step == ""
	for i, line := range lines {
		trimmed := strings.TrimSpace(line)
		if step != "" && (trimmed == "- name: "+step || trimmed == "name: "+step) {
			if named {
				t.Fatalf("%s has two steps with the name %q, want one", path, step)
			}
			named = true
			continue
		}
		if named && trimmed == "run: |" {
			if start >= 0 && step == "" {
				t.Fatalf("%s has two run blocks, want one", path)
			}
			if start < 0 {
				start = i
			}
		}
	}
	if start < 0 {
		t.Fatalf("%s has no run block of the step %q", path, step)
	}
	// The block ends at the first line that is not blank and is not
	// indented more than the line of run.
	depth := func(line string) int { return len(line) - len(strings.TrimLeft(line, " ")) }
	var script strings.Builder
	indent := -1
	for _, line := range lines[start+1:] {
		if strings.TrimSpace(line) == "" {
			script.WriteString("\n")
			continue
		}
		if depth(line) <= depth(lines[start]) {
			break
		}
		if indent < 0 {
			indent = depth(line)
		}
		script.WriteString(line[min(indent, depth(line)):])
	}
	return script.String()
}

// failureIssues is the path of the action failure-issues.
var failureIssues = filepath.Join("..", "..", ".github", "actions", "failure-issues", "action.yml")

// writeIssue writes the files of the issue key in dir, for the action
// failure-issues: its title, its label, its body, and its comment.
func writeIssue(t *testing.T, dir, key, title, label string) {
	t.Helper()
	for ext, content := range map[string]string{"title": title, "label": label, "body": "the body", "comment": "the comment"} {
		write(t, filepath.Join(dir, key+"."+ext), content+"\n")
	}
}

// fileIssues runs the action failure-issues on the files of the issues in
// dir, with the input milestone, and returns the exit code and the standard
// error.
func (f *fake) fileIssues(t *testing.T, dir, milestone string) (int, string) {
	t.Helper()
	code, _, stderr := f.bash(t, runBlock(t, failureIssues, ""), "DIR="+dir, "MILESTONE="+milestone, "GH_REPO=o/r", "GH_TOKEN=token", "RUNNER_TEMP="+t.TempDir())
	return code, stderr
}

// The action failure-issues files the issue of a failure once, when a try
// of gh fails on an error that a later try can pass: before the issue opens,
// or after it opened.
func TestTheActionFailureIssuesFilesAnIssueOnceAfterATryThatFailed(t *testing.T) {
	const title = "TestA of internal/p fails in some runs on main"
	cases := []struct {
		name, plan, issues string
		code               int
		creates            int
		sleeps             string
		comments           []string
		want               []string
	}{
		{name: "a 502 before the issue opens", plan: "issue create\tgraphql-502\n", creates: 2, sleeps: "10", want: []string{"1\t" + title}},
		{name: "a 502 after the issue opened", plan: "issue create\t502-after\n", creates: 1, sleeps: "10", want: []string{"1\t" + title}},
		{name: "a 502 of the list of the issues", plan: "issue list\tgraphql-502\n", creates: 1, sleeps: "10", want: []string{"1\t" + title}},
		{name: "a 502 of the milestones", plan: "api repos/o/r/milestones\t502\n", creates: 1, sleeps: "10", want: []string{"1\t" + title}},
		{name: "a 502 of a comment", plan: "issue comment\tgraphql-502\n", issues: "7\t" + title + "\n", sleeps: "10", comments: []string{"7"}, want: []string{"7\t" + title}},
		{name: "a secondary rate limit before the issue opens", plan: "issue create\ttoo-quickly\n", creates: 2, sleeps: "10", want: []string{"1\t" + title}},
		{name: "a 429 of a comment", plan: "issue comment\tgraphql-429\n", issues: "7\t" + title + "\n", sleeps: "10", comments: []string{"7"}, want: []string{"7\t" + title}},
		{name: "a 404", plan: "issue create\t404\n", code: 1, creates: 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFake(t, c.plan, c.issues)
			f.respond(t, "repos/o/r/milestones?state=open", "Milestone 1\n")
			dir := t.TempDir()
			writeIssue(t, dir, "bug-1", title, "bug")
			code, stderr := f.fileIssues(t, dir, "")
			if code != c.code {
				t.Errorf("exit code %d, want %d; stderr:\n%s", code, c.code, stderr)
			}
			if got := f.read(t, "issues"); !slices.Equal(got, c.want) {
				t.Errorf("issues %q, want %q", got, c.want)
			}
			creates := 0
			for _, call := range f.read(t, "calls") {
				if strings.HasPrefix(call, "issue create --title "+title+" --body-file ") {
					creates++
				}
			}
			if creates != c.creates {
				t.Errorf("%d calls of gh issue create, want %d; calls:\n%s", creates, c.creates, strings.Join(f.read(t, "calls"), "\n"))
			}
			if got := strings.Join(f.read(t, "sleeps"), "\n"); got != c.sleeps {
				t.Errorf("pauses %q, want %q", got, c.sleeps)
			}
			if got := f.read(t, "comments"); !slices.Equal(got, c.comments) {
				t.Errorf("comments on the issues %q, want %q", got, c.comments)
			}
		})
	}
}

// A new bug issue gets the input milestone when it is set. Without it, the
// issue gets the one open GitHub milestone, and none when more than one is
// open, so that a round does not choose between them.
func TestTheActionFailureIssuesChoosesTheMilestoneOfABug(t *testing.T) {
	cases := []struct {
		name, open, input string
		// want is the milestone of the new issue, or "" for none.
		want string
	}{
		{name: "one open", open: "M1\n", want: "M1"},
		{name: "none open", open: ""},
		{name: "two open", open: "M1\nM2\n"},
		{name: "two open and the input", open: "M1\nM2\n", input: "M2", want: "M2"},
		{name: "one open and another input", open: "M1\n", input: "M2", want: "M2"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFake(t, "", "")
			f.respond(t, "repos/o/r/milestones?state=open", c.open)
			dir := t.TempDir()
			writeIssue(t, dir, "bug-1", "TestA of internal/p fails in some runs on main", "bug")
			writeIssue(t, dir, "regression", "Failures of the runs on main fail in every run again", "regression")
			if code, stderr := f.fileIssues(t, dir, c.input); code != 0 {
				t.Fatalf("exit code %d, want 0; stderr:\n%s", code, stderr)
			}
			var bug, regression string
			for _, call := range f.read(t, "calls") {
				switch {
				case strings.HasPrefix(call, "issue create --title TestA "):
					bug = call
				case strings.HasPrefix(call, "issue create --title Failures "):
					regression = call
				}
			}
			milestone := ""
			if _, after, ok := strings.Cut(bug, " --milestone "); ok {
				milestone = after
			}
			if milestone != c.want {
				t.Errorf("the bug issue has the milestone %q, want %q; call: %s", milestone, c.want, bug)
			}
			if strings.Contains(regression, "--milestone") {
				t.Errorf("the regression issue has a milestone, want none; call: %s", regression)
			}
		})
	}
}
