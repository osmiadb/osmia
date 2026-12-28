package ghretry

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// explore is the path of the workflow explore.yml.
var explore = filepath.Join("..", "..", ".github", "workflows", "explore.yml")

// parts is a table PARTS of explore.yml with one part p of one runner, as
// the variable has it: YAML takes the indentation of its first line away.
const parts = "# part  width  kind       budget  deadline  cache\n" +
	"  p     1      race-rest  1m      2m\n"

// runsOfExplore is the path with which the jobs next and restart list the
// runs of explore.yml.
const runsOfExplore = "repos/o/r/actions/workflows/explore.yml/runs?per_page=50"

// Each job of explore.yml that calls gh passes after one 502 of a call: the
// step tries the call again after a pause of 10 seconds, and does its work
// once.
func TestTheJobsOfExploreTryAgainAfterA502(t *testing.T) {
	cases := []struct {
		name, step, plan string
		// jq says that the step needs jq.
		jq bool
		// setup prepares the fake gh, and returns the variables of the step.
		setup func(t *testing.T, f *fake, temp string) []string
		// check checks the work of the step.
		check func(t *testing.T, f *fake, temp string)
	}{
		{
			name: "plan", step: "Resolve the commit, and list the runners", jq: true,
			plan: "api repos/o/r/commits/main\t502\n",
			setup: func(t *testing.T, f *fake, temp string) []string {
				f.respond(t, "repos/o/r/commits/main", "0123abcd\n")
				return []string{"REF=main", "SELECT=", "RUN=", "STALL=", "FILE_ISSUES=false", "PARTS=" + parts}
			},
			check: func(t *testing.T, _ *fake, temp string) {
				out := readFile(t, filepath.Join(temp, "output"))
				if !strings.Contains(out, "sha=0123abcd\n") || !strings.Contains(out, `"name":"p"`) {
					t.Errorf("the outputs of the step\n%s\nwant the commit 0123abcd and the runner p", out)
				}
			},
		},
		{
			name: "round", step: "List the failures of the round", jq: true,
			plan: "api repos/o/r/actions/runs/1/attempts/1/jobs\t502\n",
			setup: func(t *testing.T, f *fake, temp string) []string {
				f.respond(t, "repos/o/r/actions/runs/1/attempts/1/jobs", "p\t120\n")
				write(t, filepath.Join(temp, "units", "unit-p", "result"), "passed\n")
				write(t, filepath.Join(temp, "units", "unit-p", "passes"), "2\n")
				return []string{"MATRIX={\"include\":[{\"name\":\"p\"}]}", "GITHUB_RUN_ID=1", "GITHUB_RUN_ATTEMPT=1"}
			},
			check: func(t *testing.T, _ *fake, temp string) {
				if got, want := readFile(t, filepath.Join(temp, "round", "runners.tsv")), "p\tpassed\t2\t120\n"; got != want {
					t.Errorf("runners.tsv %q, want %q", got, want)
				}
			},
		},
		{
			name: "next, a 502 of the list of the runs", step: "Start the next round on main, unless a run waits",
			plan:  "api " + runsOfExplore + "\t502\n",
			setup: noRunWaits, check: oneDispatch,
		},
		{
			name: "next, a 502 of the start of the round", step: "Start the next round on main, unless a run waits",
			plan:  "workflow run\tgraphql-502\n",
			setup: noRunWaits, check: oneDispatch,
		},
		{
			name: "restart", step: "Start a round on main when none ran for three hours",
			plan:  "api " + runsOfExplore + "\t502\n",
			setup: noRunWaits, check: oneDispatch,
		},
		{
			name: "daily", step: "Report the passes of the last 24 hours",
			plan: "api repos/o/r/actions/runs/5/artifacts\t502\n",
			setup: func(t *testing.T, f *fake, temp string) []string {
				return dailyRun(t, f, "p\tpassed\t3\t60\n")
			},
			check: func(t *testing.T, f *fake, temp string) {
				if got := readFile(t, filepath.Join(temp, "summary")); !strings.Contains(got, "| p | 3 | 0.3 |") {
					t.Errorf("the summary\n%s\nwant 3 passes of the part p", got)
				}
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if _, err := exec.LookPath("jq"); c.jq && err != nil {
				t.Skip("the step needs jq, and jq is not on the PATH")
			}
			f := newFake(t, c.plan, "")
			temp := t.TempDir()
			env := append(c.setup(t, f, temp), "GH_REPO=o/r", "GH_TOKEN=token", "RUNNER_TEMP="+temp,
				"GITHUB_OUTPUT="+filepath.Join(temp, "output"), "GITHUB_STEP_SUMMARY="+filepath.Join(temp, "summary"))
			code, _, stderr := f.bash(t, runBlock(t, explore, c.step), env...)
			if code != 0 {
				t.Fatalf("exit code %d, want 0; stderr:\n%s", code, stderr)
			}
			if got := strings.Join(f.read(t, "sleeps"), "\n"); got != "10" {
				t.Errorf("pauses %q, want one of 10 seconds; stderr:\n%s", got, stderr)
			}
			c.check(t, f, temp)
		})
	}
}

// noRunWaits makes the list of the runs of explore.yml show no run that
// waits or ran in the last three hours.
func noRunWaits(t *testing.T, f *fake, _ string) []string {
	f.respond(t, runsOfExplore, "0\n")
	return []string{"GITHUB_RUN_ID=1"}
}

// oneDispatch checks that the step started one round on main.
func oneDispatch(t *testing.T, f *fake, _ string) {
	if got, want := f.read(t, "dispatches"), []string{"workflow run explore.yml --ref main"}; !slices.Equal(got, want) {
		t.Errorf("the step started the runs %q, want %q", got, want)
	}
}

// dailyRun makes the list of the runs of explore.yml for the daily report
// show the run 5, whose artifact round has the file runners.tsv with the
// content runners, and returns the variables of the step.
func dailyRun(t *testing.T, f *fake, runners string) []string {
	f.respond(t, "repos/o/r/actions/workflows/explore.yml/runs?branch=main&event=workflow_dispatch&status=completed&per_page=100", "5\n")
	f.respond(t, "repos/o/r/actions/runs/5/artifacts?name=round", "1\n")
	write(t, filepath.Join(f.state, "download", "5", "runners.tsv"), runners)
	return []string{"PARTS=" + parts, "RUN_URL=https://github.com/o/r/actions/runs/9"}
}

// The daily report of explore.yml files the issue of the parts with no pass
// once, when gh fails once with 502: before the issue opens, or after it
// opened. The step then fails, as it does after each day with such a part.
func TestTheDailyReportFilesItsIssueOnceAfterA502(t *testing.T) {
	const title = "Parts of the runs on main had no pass in 24 hours"
	cases := []struct {
		name, plan, issues string
		creates            int
		comments           []string
		want               []string
	}{
		{name: "a 502 before the issue opens", plan: "issue create\tgraphql-502\n", creates: 2, want: []string{"1\t" + title}},
		{name: "a 502 after the issue opened", plan: "issue create\t502-after\n", creates: 1, want: []string{"1\t" + title}},
		{name: "a 502 of the list of the issues", plan: "issue list\tgraphql-502\n", creates: 1, want: []string{"1\t" + title}},
		{name: "a 502 of a comment", plan: "issue comment\tgraphql-502\n", issues: "7\t" + title + "\n", comments: []string{"7"}, want: []string{"7\t" + title}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFake(t, c.plan, c.issues)
			temp := t.TempDir()
			env := append(dailyRun(t, f, "p\tfailed\t0\t60\n"), "GH_REPO=o/r", "GH_TOKEN=token", "RUNNER_TEMP="+temp,
				"GITHUB_STEP_SUMMARY="+filepath.Join(temp, "summary"))
			code, stdout, stderr := f.bash(t, runBlock(t, explore, "Report the passes of the last 24 hours"), env...)
			if code != 1 || !strings.Contains(stdout, "parts with no pass in 24 hours: p") {
				t.Errorf("exit code %d and stdout %q, want 1 after the line of the parts with no pass; stderr:\n%s", code, stdout, stderr)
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
			if got := strings.Join(f.read(t, "sleeps"), "\n"); got != "10" {
				t.Errorf("pauses %q, want one of 10 seconds", got)
			}
			if got := f.read(t, "comments"); !slices.Equal(got, c.comments) {
				t.Errorf("comments on the issues %q, want %q", got, c.comments)
			}
		})
	}
}

// readFile returns the content of the file at path.
func readFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// reportRound runs the step of the job report of explore.yml that writes
// the issues, on a round of main whose rows are rows, and whose runs again
// have no result: each row is a regression. It returns the directory of the
// files of the issues.
func reportRound(t *testing.T, f *fake, rows string) string {
	t.Helper()
	temp := t.TempDir()
	write(t, filepath.Join(temp, "round", "rows.tsv"), rows)
	f.respond(t, "repos/o/r/actions/workflows/explore.yml/runs?branch=main&event=workflow_dispatch&status=completed&per_page=50", "")
	code, _, stderr := f.bash(t, runBlock(t, explore, "Write the failures, and the issues to file"),
		"GH_REPO=o/r", "GH_TOKEN=token", "RUNNER_TEMP="+temp, "GITHUB_RUN_ID=1", "GITHUB_STEP_SUMMARY="+filepath.Join(temp, "summary"),
		"SHA=0123abcd", "REF=main", "ISSUES=true", "RUN_URL=https://github.com/o/r/actions/runs/1")
	if code != 0 {
		t.Fatalf("exit code %d, want 0; stderr:\n%s", code, stderr)
	}
	return filepath.Join(temp, "issues")
}

// The regressions of rounds with other failures, or with more of them, go
// to one open issue: the first round opens it, and each later round adds a
// comment to it.
func TestTheRegressionsOfEachRoundOfExploreGoToOneIssue(t *testing.T) {
	const (
		a = "p\tgithub.com/osmiadb/osmia/internal/a\tTestA\tfailed\t1 of 1\n"
		b = "p\tgithub.com/osmiadb/osmia/internal/b\tTestB\tfailed\t1 of 1\n"
		c = "q\t-\t-\tnone\t1 of 1\n"
	)
	f := newFake(t, "", "")
	f.respond(t, "repos/o/r/milestones?state=open", "")
	var titles []string
	for _, rows := range []string{a, a + b, c + a + b, b} {
		dir := reportRound(t, f, rows)
		titles = append(titles, readFile(t, filepath.Join(dir, "regression.title")))
		if code, stderr := f.fileIssues(t, dir, ""); code != 0 {
			t.Fatalf("exit code %d of failure-issues, want 0; stderr:\n%s", code, stderr)
		}
	}
	if want := []string{"1\tFailures of the runs on main fail in every run again"}; !slices.Equal(f.read(t, "issues"), want) {
		t.Errorf("issues %q, want %q; the titles of the rounds: %q", f.read(t, "issues"), want, titles)
	}
	if got, want := f.read(t, "comments"), []string{"1", "1", "1"}; !slices.Equal(got, want) {
		t.Errorf("comments on the issues %q, want %q", got, want)
	}
}

// When the job report does not pass in a round that files issues, next files a
// bug issue for it once, and adds a comment to it on each later failure.
func TestNextFilesTheIssueOfAFailureOfReport(t *testing.T) {
	// A job that ran out of time has the result cancelled, not failure. So
	// both steps run on each result of report but success and skipped.
	workflow, err := os.ReadFile(explore)
	if err != nil {
		t.Fatal(err)
	}
	const condition = "if: ${{ !cancelled() && needs.report.result != 'success' && needs.report.result != 'skipped' && needs.plan.outputs.issues == 'true' }}"
	var conditions []string
	for line := range strings.Lines(string(workflow)) {
		if strings.Contains(line, "needs.report.result") {
			conditions = append(conditions, strings.TrimPrefix(strings.TrimSpace(line), "- "))
		}
	}
	if want := []string{condition, condition}; !slices.Equal(conditions, want) {
		t.Errorf("conditions on the result of report %q, want %q", conditions, want)
	}

	f := newFake(t, "", "")
	f.respond(t, "repos/o/r/milestones?state=open", "")
	for range 2 {
		temp := t.TempDir()
		code, _, stderr := f.bash(t, runBlock(t, explore, "Write the issue of a failure of the job report"),
			"RUNNER_TEMP="+temp, "REF=main", "SHA=0123abcd", "RUN_URL=https://github.com/o/r/actions/runs/1")
		if code != 0 {
			t.Fatalf("exit code %d, want 0; stderr:\n%s", code, stderr)
		}
		if code, stderr := f.fileIssues(t, filepath.Join(temp, "issues"), ""); code != 0 {
			t.Fatalf("exit code %d of failure-issues, want 0; stderr:\n%s", code, stderr)
		}
	}
	if got, want := f.read(t, "issues"), []string{"1\tThe job report of explore fails on main"}; !slices.Equal(got, want) {
		t.Errorf("issues %q, want %q", got, want)
	}
	if got, want := f.read(t, "comments"), []string{"1"}; !slices.Equal(got, want) {
		t.Errorf("comments on the issues %q, want %q", got, want)
	}
	for _, call := range f.read(t, "calls") {
		if strings.HasPrefix(call, "issue create ") && !strings.Contains(call, "--label bug") {
			t.Errorf("the issue has no label bug; call: %s", call)
		}
	}
}

// reportRoundWith runs the report issue-writing step of explore.yml with
// optional runner temp setup and extra environment variables.
func reportRoundWith(t *testing.T, f *fake, rows string, setup func(temp string), extraEnv ...string) string {
	t.Helper()
	temp := t.TempDir()
	write(t, filepath.Join(temp, "round", "rows.tsv"), rows)
	if setup != nil {
		setup(temp)
	}
	f.respond(t, "repos/o/r/actions/workflows/explore.yml/runs?branch=main&event=workflow_dispatch&status=completed&per_page=50", "")
	env := append([]string{
		"GH_REPO=o/r", "GH_TOKEN=token", "RUNNER_TEMP=" + temp, "GITHUB_RUN_ID=1", "GITHUB_STEP_SUMMARY=" + filepath.Join(temp, "summary"),
		"SHA=0123abcd", "REF=main", "ISSUES=true", "RUN_URL=https://github.com/o/r/actions/runs/1",
	}, extraEnv...)
	code, _, stderr := f.bash(t, runBlock(t, explore, "Write the failures, and the issues to file"), env...)
	if code != 0 {
		t.Fatalf("exit code %d, want 0; stderr:\n%s", code, stderr)
	}
	return filepath.Join(temp, "issues")
}

// markRerunPassed records a passing isolated rerun for the listed test rows
// (or a runner-level row when pkg is "-") on runner name so explore.yml
// classifies them as bug instead of regression.
func markRerunPassed(t *testing.T, temp, name string, tests [][2]string) {
	t.Helper()
	again := filepath.Join(temp, "again", "again-"+name+"-1")
	write(t, filepath.Join(again, "result"), "passed\n")
	var times strings.Builder
	for _, pt := range tests {
		if pt[0] != "-" {
			times.WriteString(pt[0] + "\t" + pt[1] + "\t10\n")
		}
	}
	if times.Len() > 0 {
		write(t, filepath.Join(again, "p.times"), times.String())
	}
}

// issueTitles reads every *.title file in dir keyed by issue stem.
func issueTitles(t *testing.T, dir string) map[string]string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, e := range entries {
		if stem, ok := strings.CutSuffix(e.Name(), ".title"); ok {
			got[stem] = strings.TrimSpace(readFile(t, filepath.Join(dir, e.Name())))
		}
	}
	return got
}

func TestExploreCollapseClassification(t *testing.T) {
	t.Run("normal flake files bug-1 when no collapse triggers", func(t *testing.T) {
		f := newFake(t, "", "")
		rows := "p\tgithub.com/osmiadb/osmia/internal/a\tTestA\tfailed\t1 of 1\n"
		dir := reportRoundWith(t, f, rows, func(temp string) {
			markRerunPassed(t, temp, "p", [][2]string{{"github.com/osmiadb/osmia/internal/a", "TestA"}})
		}, "COLLAPSE_MIN_VICTIMS=3")
		got := issueTitles(t, dir)
		if _, ok := got["collapse"]; ok {
			t.Fatalf("unexpected collapse issue: %v", got)
		}
		if len(got) != 1 || got["bug-1"] != "TestA of internal/a fails in some runs on main" {
			t.Fatalf("issues = %v, want single bug-1 for TestA", got)
		}
	})

	t.Run("victim threshold consolidates bug rows into one collapse issue", func(t *testing.T) {
		f := newFake(t, "", "")
		rows := "p\tgithub.com/osmiadb/osmia/internal/a\tTestA\tfailed\t1 of 1\n" +
			"p\tgithub.com/osmiadb/osmia/internal/b\tTestB\tfailed\t1 of 1\n" +
			"p\tgithub.com/osmiadb/osmia/internal/c\tTestC\tfailed\t1 of 1\n"
		dir := reportRoundWith(t, f, rows, func(temp string) {
			markRerunPassed(t, temp, "p", [][2]string{
				{"github.com/osmiadb/osmia/internal/a", "TestA"},
				{"github.com/osmiadb/osmia/internal/b", "TestB"},
				{"github.com/osmiadb/osmia/internal/c", "TestC"},
			})
		}, "COLLAPSE_MIN_VICTIMS=3")
		got := issueTitles(t, dir)
		if len(got) != 1 || got["collapse"] != "Runner collapses on main" {
			t.Fatalf("issues = %v, want only Runner collapses on main", got)
		}
		body := readFile(t, filepath.Join(dir, "collapse.body"))
		if !strings.Contains(body, "| p | shard-collapse | 3 |") {
			t.Errorf("collapse.body missing shard-collapse summary:\n%s", body)
		}
	})

	t.Run("runner-level kinds consolidate into collapse issue", func(t *testing.T) {
		for _, kind := range []string{"job", "error", "none"} {
			t.Run(kind, func(t *testing.T) {
				f := newFake(t, "", "")
				rows := "p\t-\t-\t" + kind + "\t1 of 1\n"
				dir := reportRoundWith(t, f, rows, func(temp string) {
					markRerunPassed(t, temp, "p", [][2]string{{"-", "-"}})
				})
				got := issueTitles(t, dir)
				if len(got) != 1 || got["collapse"] != "Runner collapses on main" {
					t.Fatalf("kind %s issues = %v, want only Runner collapses on main", kind, got)
				}
				body := readFile(t, filepath.Join(dir, "collapse.body"))
				if !strings.Contains(body, "| p | "+kind+" | 1 |") {
					t.Errorf("collapse.body missing reason %s:\n%s", kind, body)
				}
			})
		}
	})

	t.Run("oom marker with one bug row consolidates into collapse issue", func(t *testing.T) {
		f := newFake(t, "", "")
		rows := "p\tgithub.com/osmiadb/osmia/internal/a\tTestA\tfailed\t1 of 1\n"
		dir := reportRoundWith(t, f, rows, func(temp string) {
			write(t, filepath.Join(temp, "units", "unit-p", "collapse"), "oom\n")
			markRerunPassed(t, temp, "p", [][2]string{{"github.com/osmiadb/osmia/internal/a", "TestA"}})
		})
		got := issueTitles(t, dir)
		if len(got) != 1 || got["collapse"] != "Runner collapses on main" {
			t.Fatalf("issues = %v, want only Runner collapses on main", got)
		}
		body := readFile(t, filepath.Join(dir, "collapse.body"))
		if !strings.Contains(body, "| p | oom | 1 |") {
			t.Errorf("collapse.body missing oom marker:\n%s", body)
		}
	})

	t.Run("regressions remain filed separately beside a collapse", func(t *testing.T) {
		f := newFake(t, "", "")
		rows := "p\tgithub.com/osmiadb/osmia/internal/a\tTestFlake\tfailed\t1 of 1\n" +
			"p\tgithub.com/osmiadb/osmia/internal/r\tTestReg\tfailed\t1 of 1\n"
		dir := reportRoundWith(t, f, rows, func(temp string) {
			write(t, filepath.Join(temp, "units", "unit-p", "collapse"), "oom\n")
			markRerunPassed(t, temp, "p", [][2]string{{"github.com/osmiadb/osmia/internal/a", "TestFlake"}})
			for _, attempt := range []string{"1", "2", "3"} {
				write(t, filepath.Join(temp, "again", "again-p-"+attempt, "result"), "failed\n")
				write(t, filepath.Join(temp, "again", "again-p-"+attempt, "r.failures"), "github.com/osmiadb/osmia/internal/r\tTestReg\tfailed\t1 of 1\n")
			}
		})
		got := issueTitles(t, dir)
		if len(got) != 2 || got["collapse"] != "Runner collapses on main" || got["regression"] != "Failures of the runs on main fail in every run again" {
			t.Fatalf("issues = %v, want collapse and regression issues", got)
		}
		if !strings.Contains(readFile(t, filepath.Join(dir, "regression.body")), "TestReg") {
			t.Errorf("regression.body missing TestReg")
		}
		if strings.Contains(readFile(t, filepath.Join(dir, "collapse.body")), "TestReg") {
			t.Errorf("collapse.body should not swallow TestReg")
		}
	})

	t.Run("same test failing on collapsed and non-collapsed runner still files bug-1", func(t *testing.T) {
		f := newFake(t, "", "")
		rows := "p\tgithub.com/osmiadb/osmia/internal/a\tTestShared\tfailed\t1 of 1\n" +
			"q\tgithub.com/osmiadb/osmia/internal/a\tTestShared\tfailed\t1 of 1\n"
		dir := reportRoundWith(t, f, rows, func(temp string) {
			write(t, filepath.Join(temp, "units", "unit-p", "collapse"), "oom\n")
			markRerunPassed(t, temp, "p", [][2]string{{"github.com/osmiadb/osmia/internal/a", "TestShared"}})
			markRerunPassed(t, temp, "q", [][2]string{{"github.com/osmiadb/osmia/internal/a", "TestShared"}})
		})
		got := issueTitles(t, dir)
		if len(got) != 2 || got["collapse"] != "Runner collapses on main" || got["bug-1"] != "TestShared of internal/a fails in some runs on main" {
			t.Fatalf("issues = %v, want collapse and bug-1 for TestShared", got)
		}
		if body := readFile(t, filepath.Join(dir, "bug-1.body")); !strings.Contains(body, "| q |") || strings.Contains(body, "| p |") {
			t.Errorf("bug-1.body should contain only runner q, got:\n%s", body)
		}
	})
}

func TestPartActionOOMMarkerRegex(t *testing.T) {
	actionPath := filepath.Join("..", "..", ".github", "actions", "part", "action.yml")
	raw, err := os.ReadFile(actionPath)
	if err != nil {
		t.Fatal(err)
	}
	var snippet strings.Builder
	inBlock := false
	for line := range strings.Lines(string(raw)) {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, `if [ "$result" != passed ] && grep -qE `) {
			inBlock = true
		}
		if inBlock {
			snippet.WriteString(trimmed + "\n")
			if trimmed == "fi" {
				break
			}
		}
	}
	if snippet.Len() == 0 {
		t.Fatalf("%s has no collapse OOM marker block", actionPath)
	}

	cases := []struct {
		name, result, output string
		want                 bool
	}{
		{name: "runtime oom", result: "failed", output: "runtime: out of memory: cannot allocate 1024-byte block\n", want: true},
		{name: "fatal runtime oom", result: "failed", output: "fatal error: runtime: out of memory\n", want: true},
		{name: "fatal oom", result: "error", output: "fatal error: out of memory\n", want: true},
		{name: "signal killed", result: "failed", output: "signal: killed\n", want: true},
		{name: "indented runtime oom ignored", result: "failed", output: "    runtime: out of memory: child server\n", want: false},
		{name: "indented fatal oom ignored", result: "failed", output: "    fatal error: out of memory\n", want: false},
		{name: "indented signal killed ignored", result: "failed", output: "    signal: killed\n", want: false},
		{name: "signal killed suffix ignored", result: "failed", output: "signal: killed by test\n", want: false},
		{name: "passed run ignores oom line", result: "passed", output: "fatal error: out of memory\n", want: false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFake(t, "", "")
			outDir := t.TempDir()
			outputPath := filepath.Join(t.TempDir(), "output.log")
			write(t, outputPath, c.output)
			code, _, stderr := f.bash(t, snippet.String(), "result="+c.result, "output="+outputPath, "out="+outDir)
			if code != 0 {
				t.Fatalf("exit code %d, want 0; stderr:\n%s", code, stderr)
			}
			_, err := os.Stat(filepath.Join(outDir, "collapse"))
			got := err == nil
			if got != c.want {
				t.Errorf("collapse marker exists=%v, want %v", got, c.want)
			}
		})
	}
}

func TestExploreDeadlineAndMergeClassification(t *testing.T) {
	t.Run("deadline_only_skips_again_and_files_dedicated_issue", func(t *testing.T) {
		if _, err := exec.LookPath("jq"); err != nil {
			t.Skip("the step needs jq, and jq is not on the PATH")
		}
		f := newFake(t, "", "")
		temp := t.TempDir()
		rows := "c\tgithub.com/osmiadb/osmia/test/conformance\tTestOutputCheckOfEveryTest\tdeadline\t1\n"
		write(t, filepath.Join(temp, "round", "rows.tsv"), rows)
		write(t, filepath.Join(temp, "round", "runners.tsv"), "c\tfailed\t0\t60\n")
		code, _, stderr := f.bash(t, runBlock(t, explore, "List the runners to run again"),
			"RUNNER_TEMP="+temp,
			"GITHUB_OUTPUT="+filepath.Join(temp, "output"),
			"GITHUB_STEP_SUMMARY="+filepath.Join(temp, "summary"),
			`MATRIX={"include":[{"name":"c","part":"conformance-release"}]}`,
		)
		if code != 0 {
			t.Fatalf("again step exit code %d, want 0; stderr:\n%s", code, stderr)
		}
		out := readFile(t, filepath.Join(temp, "output"))
		if !strings.Contains(out, "failed=true\n") || !strings.Contains(out, "has_again=false\n") || !strings.Contains(out, `again={"include":[]}`) {
			t.Fatalf("unexpected again outputs:\n%s", out)
		}

		dir := reportRoundWith(t, f, rows, nil)
		got := issueTitles(t, dir)
		if len(got) != 1 || got["deadline"] != "Runners of the runs on main hit their deadline" {
			t.Fatalf("issues = %v, want only deadline issue", got)
		}
		body := readFile(t, filepath.Join(dir, "deadline.body"))
		if !strings.Contains(body, "hit the deadline") || !strings.Contains(body, "not run again") {
			t.Errorf("deadline.body missing expected phrasing:\n%s", body)
		}
	})

	t.Run("deadline_does_not_swallow_real_flake_or_regression", func(t *testing.T) {
		f := newFake(t, "", "")
		rows := "p\tgithub.com/osmiadb/osmia/test/conformance\tTestOutputCheckOfEveryTest\tdeadline\t1\n" +
			"p\tgithub.com/osmiadb/osmia/test/conformance\tTestFlake\tfailed\t1\n"
		dir := reportRoundWith(t, f, rows, func(temp string) {
			markRerunPassed(t, temp, "p", [][2]string{{"github.com/osmiadb/osmia/test/conformance", "TestFlake"}})
		})
		got := issueTitles(t, dir)
		if len(got) != 2 || got["deadline"] != "Runners of the runs on main hit their deadline" || got["bug-1"] != "TestFlake of test/conformance fails in some runs on main" {
			t.Fatalf("issues = %v, want deadline and bug-1", got)
		}
	})

	t.Run("merge_failure_reports_regression_without_reruns", func(t *testing.T) {
		f := newFake(t, "", "")
		rows := "harness-short-fixed-merge\t-\t-\tmerge\t1\n"
		dir := reportRoundWith(t, f, rows, nil)
		got := issueTitles(t, dir)
		if len(got) != 1 || got["regression"] != "Failures of the runs on main fail in every run again" {
			t.Fatalf("issues = %v, want only regression issue", got)
		}
		body := readFile(t, filepath.Join(dir, "regression.body"))
		if !strings.Contains(body, "the merge of the parts failed") || !strings.Contains(body, "They were not run again.") {
			t.Errorf("regression.body missing expected merge phrasing:\n%s", body)
		}
		if strings.Contains(body, "Each failed again in every one of three runs again.") {
			t.Errorf("regression.body falsely claimed merge row was rerun:\n%s", body)
		}
	})

	t.Run("merge_job_failure_reported_even_when_round_rows_empty_or_nonempty", func(t *testing.T) {
		f := newFake(t, "", "")
		dir := reportRoundWith(t, f, "", nil, "MERGE_SHORT_RESULT=failure", "MERGE_CRASH_RESULT=cancelled")
		body := readFile(t, filepath.Join(dir, "regression.body"))
		if !strings.Contains(body, "harness-short-fixed-merge") || !strings.Contains(body, "harness-crash-merge") {
			t.Errorf("regression.body missing merge job failure rows:\n%s", body)
		}
		if !strings.Contains(body, "They were not run again.") {
			t.Errorf("regression.body missing not-run-again intro:\n%s", body)
		}

		mixedRows := "p\tgithub.com/osmiadb/osmia/internal/r\tTestReg\tfailed\t1\n"
		mixedDir := reportRoundWith(t, f, mixedRows, func(temp string) {
			for _, attempt := range []string{"1", "2", "3"} {
				write(t, filepath.Join(temp, "again", "again-p-"+attempt, "result"), "failed\n")
				write(t, filepath.Join(temp, "again", "again-p-"+attempt, "r.failures"), "github.com/osmiadb/osmia/internal/r\tTestReg\tfailed\t1\n")
			}
		}, "MERGE_SHORT_RESULT=failure")
		mixedBody := readFile(t, filepath.Join(mixedDir, "regression.body"))
		if !strings.Contains(mixedBody, "TestReg") || !strings.Contains(mixedBody, "harness-short-fixed-merge") {
			t.Errorf("mixed regression.body missing rows:\n%s", mixedBody)
		}
		if !strings.Contains(mixedBody, "Each rerun failure failed again in every one of three runs again; merge and recording failures were not run again.") {
			t.Errorf("mixed regression.body missing mixed intro:\n%s", mixedBody)
		}
	})

	t.Run("record_crash_failure_emits_single_row_and_skips_harness_a_reruns", func(t *testing.T) {
		if _, err := exec.LookPath("jq"); err != nil {
			t.Skip("the step needs jq, and jq is not on the PATH")
		}
		f := newFake(t, "", "")
		f.respond(t, "repos/o/r/actions/runs/1/attempts/1/jobs", "")
		temp := t.TempDir()
		write(t, filepath.Join(temp, "units", "unit-harness-b-0", "result"), "passed\n")
		write(t, filepath.Join(temp, "units", "unit-harness-b-0", "passes"), "1\n")
		matrix := `{"include":[{"name":"harness-a-0","part":"harness-a","width":2},{"name":"harness-a-1","part":"harness-a","width":2},{"name":"harness-b-0","part":"harness-b","width":1}]}`
		code, _, stderr := f.bash(t, runBlock(t, explore, "List the failures of the round"),
			"GH_REPO=o/r", "GH_TOKEN=token", "RUNNER_TEMP="+temp,
			"GITHUB_RUN_ID=1", "GITHUB_RUN_ATTEMPT=1",
			"MATRIX="+matrix, "INPUT_RUN=", "RECORD_CRASH_RESULT=failure",
		)
		if code != 0 {
			t.Fatalf("round list exit code %d, want 0; stderr:\n%s", code, stderr)
		}
		rows := readFile(t, filepath.Join(temp, "round", "rows.tsv"))
		if want := "record-crash\t-\t-\trecord\t1\n"; rows != want {
			t.Fatalf("rows.tsv = %q, want %q", rows, want)
		}
		runners := readFile(t, filepath.Join(temp, "round", "runners.tsv"))
		if !strings.Contains(runners, "harness-a-0\tskipped\t0\t0\n") || !strings.Contains(runners, "harness-a-1\tskipped\t0\t0\n") || !strings.Contains(runners, "harness-b-0\tpassed\t1\t0\n") {
			t.Fatalf("unexpected runners.tsv:\n%s", runners)
		}

		code, _, stderr = f.bash(t, runBlock(t, explore, "List the runners to run again"),
			"RUNNER_TEMP="+temp,
			"GITHUB_OUTPUT="+filepath.Join(temp, "output"),
			"GITHUB_STEP_SUMMARY="+filepath.Join(temp, "summary"),
			"MATRIX="+matrix,
		)
		if code != 0 {
			t.Fatalf("again step exit code %d, want 0; stderr:\n%s", code, stderr)
		}
		out := readFile(t, filepath.Join(temp, "output"))
		if !strings.Contains(out, "has_again=false\n") {
			t.Fatalf("expected no reruns when record-crash failed, got:\n%s", out)
		}

		dir := reportRoundWith(t, f, rows, nil)
		body := readFile(t, filepath.Join(dir, "regression.body"))
		if !strings.Contains(body, "record-crash") || !strings.Contains(body, "recording the crash scenario failed") || !strings.Contains(body, "They were not run again.") {
			t.Errorf("regression.body missing record-crash details:\n%s", body)
		}
		if strings.Contains(body, "harness-a") {
			t.Errorf("regression.body falsely blamed harness-a:\n%s", body)
		}
	})
}

func TestExploreMergeSelectionDerivesWidthsFromMatrix(t *testing.T) {
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("the step needs jq, and jq is not on the PATH")
	}
	cases := []struct {
		name              string
		matrix            string
		runners           string
		inputRun          string
		recordCrashResult string
		wantShort         string
		wantShortWidth    string
		wantCrash         string
		wantCrashWidth    string
	}{
		{
			name:           "short_width_2_all_passed",
			matrix:         `{"include":[{"name":"harness-short-fixed-0","part":"harness-short-fixed","width":2},{"name":"harness-short-fixed-1","part":"harness-short-fixed","width":2}]}`,
			runners:        "harness-short-fixed-0\tpassed\t1\t60\nharness-short-fixed-1\tpassed\t1\t60\n",
			wantShort:      "true",
			wantShortWidth: "2",
			wantCrash:      "false",
			wantCrashWidth: "0",
		},
		{
			name:           "short_width_3_missing_shard_in_matrix",
			matrix:         `{"include":[{"name":"harness-short-fixed-0","part":"harness-short-fixed","width":3},{"name":"harness-short-fixed-1","part":"harness-short-fixed","width":3}]}`,
			runners:        "harness-short-fixed-0\tpassed\t1\t60\nharness-short-fixed-1\tpassed\t1\t60\n",
			wantShort:      "false",
			wantShortWidth: "0",
			wantCrash:      "false",
			wantCrashWidth: "0",
		},
		{
			name:           "short_width_3_one_failed",
			matrix:         `{"include":[{"name":"harness-short-fixed-0","part":"harness-short-fixed","width":3},{"name":"harness-short-fixed-1","part":"harness-short-fixed","width":3},{"name":"harness-short-fixed-2","part":"harness-short-fixed","width":3}]}`,
			runners:        "harness-short-fixed-0\tpassed\t1\t60\nharness-short-fixed-1\tpassed\t1\t60\nharness-short-fixed-2\tfailed\t1\t60\n",
			wantShort:      "false",
			wantShortWidth: "0",
			wantCrash:      "false",
			wantCrashWidth: "0",
		},
		{
			name:           "short_inconsistent_widths_rejected",
			matrix:         `{"include":[{"name":"harness-short-fixed-0","part":"harness-short-fixed","width":2},{"name":"harness-short-fixed-1","part":"harness-short-fixed","width":3}]}`,
			runners:        "harness-short-fixed-0\tpassed\t1\t60\nharness-short-fixed-1\tpassed\t1\t60\n",
			wantShort:      "false",
			wantShortWidth: "0",
			wantCrash:      "false",
			wantCrashWidth: "0",
		},
		{
			name:              "crash_width_4_all_passed_with_record_success",
			matrix:            `{"include":[{"name":"harness-a-0","part":"harness-a","width":4},{"name":"harness-a-1","part":"harness-a","width":4},{"name":"harness-a-2","part":"harness-a","width":4},{"name":"harness-a-3","part":"harness-a","width":4}]}`,
			runners:           "harness-a-0\tpassed\t1\t60\nharness-a-1\tpassed\t1\t60\nharness-a-2\tpassed\t1\t60\nharness-a-3\tpassed\t1\t60\n",
			recordCrashResult: "success",
			wantShort:         "false",
			wantShortWidth:    "0",
			wantCrash:         "true",
			wantCrashWidth:    "4",
		},
		{
			name:              "crash_skipped_when_record_failed",
			matrix:            `{"include":[{"name":"harness-a-0","part":"harness-a","width":2},{"name":"harness-a-1","part":"harness-a","width":2}]}`,
			runners:           "harness-a-0\tpassed\t1\t60\nharness-a-1\tpassed\t1\t60\n",
			recordCrashResult: "failure",
			wantShort:         "false",
			wantShortWidth:    "0",
			wantCrash:         "false",
			wantCrashWidth:    "0",
		},
		{
			name:              "width_1_passed_runners",
			matrix:            `{"include":[{"name":"harness-short-fixed","part":"harness-short-fixed","width":1},{"name":"harness-a","part":"harness-a","width":1}]}`,
			runners:           "harness-short-fixed\tpassed\t1\t60\nharness-a\tpassed\t1\t60\n",
			recordCrashResult: "success",
			wantShort:         "true",
			wantShortWidth:    "1",
			wantCrash:         "true",
			wantCrashWidth:    "1",
		},
		{
			name:              "input_run_disables_merges",
			matrix:            `{"include":[{"name":"harness-short-fixed-0","part":"harness-short-fixed","width":1},{"name":"harness-a-0","part":"harness-a","width":1}]}`,
			runners:           "harness-short-fixed-0\tpassed\t1\t60\nharness-a-0\tpassed\t1\t60\n",
			inputRun:          "TestOne",
			recordCrashResult: "success",
			wantShort:         "false",
			wantShortWidth:    "0",
			wantCrash:         "false",
			wantCrashWidth:    "0",
		},
	}
	script := runBlock(t, explore, "Check whether shard merges are needed")
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFake(t, "", "")
			temp := t.TempDir()
			write(t, filepath.Join(temp, "round", "runners.tsv"), c.runners)
			outPath := filepath.Join(temp, "output")
			code, _, stderr := f.bash(t, script,
				"RUNNER_TEMP="+temp,
				"GITHUB_OUTPUT="+outPath,
				"MATRIX="+c.matrix,
				"INPUT_RUN="+c.inputRun,
				"RECORD_CRASH_RESULT="+c.recordCrashResult,
			)
			if code != 0 {
				t.Fatalf("exit code %d, want 0; stderr:\n%s", code, stderr)
			}
			got := readFile(t, outPath)
			want := "need_short_merge=" + c.wantShort + "\n" +
				"short_width=" + c.wantShortWidth + "\n" +
				"need_crash_merge=" + c.wantCrash + "\n" +
				"crash_width=" + c.wantCrashWidth + "\n"
			if got != want {
				t.Fatalf("outputs:\n%s\nwant:\n%s", got, want)
			}
		})
	}

	t.Run("download_patterns_match_width_1_and_sharded_artifacts", func(t *testing.T) {
		workflow := readFile(t, explore)
		for _, tc := range []struct {
			wantPattern string
			match       []string
		}{
			{
				wantPattern: "pattern: unit-harness-short-fixed*",
				match:       []string{"unit-harness-short-fixed", "unit-harness-short-fixed-0"},
			},
			{
				wantPattern: "pattern: unit-harness-a*",
				match:       []string{"unit-harness-a", "unit-harness-a-0"},
			},
		} {
			if !strings.Contains(workflow, tc.wantPattern+"\n") {
				t.Errorf("%s missing %q", explore, tc.wantPattern)
			}
			glob := strings.TrimPrefix(tc.wantPattern, "pattern: ")
			for _, name := range tc.match {
				ok, err := filepath.Match(glob, name)
				if err != nil || !ok {
					t.Errorf("pattern %q failed to match %q (ok=%v err=%v)", glob, name, ok, err)
				}
			}
		}
	})

	t.Run("merge_job_rejects_missing_shard_report", func(t *testing.T) {
		for _, tc := range []struct {
			step, dirName, reportName, prefix string
		}{
			{"Merge the shards of TestShortRun", "unit-harness-short-fixed-", "short-part.json", "harness-short-fixed"},
			{"Merge the shards of TestCrashPointsOfAServer", "unit-harness-a-", "crash-part.json", "harness-a"},
		} {
			t.Run(tc.prefix, func(t *testing.T) {
				f := newFake(t, "", "")
				temp := t.TempDir()
				write(t, filepath.Join(temp, "units", tc.dirName+"0", tc.reportName), "{}\n")
				code, stdout, stderr := f.bash(t, runBlock(t, explore, tc.step), "RUNNER_TEMP="+temp, "WIDTH=2")
				if code == 0 {
					t.Fatalf("expected non-zero exit when shard 1 report is missing; stdout=%q stderr=%q", stdout, stderr)
				}
				if !strings.Contains(stdout, "missing") {
					t.Fatalf("expected missing report diagnostic, got stdout=%q stderr=%q", stdout, stderr)
				}
			})
		}
	})
}

func TestExploreHistoryTracksRecordCrashAndMergeJobs(t *testing.T) {
	f := newFake(t, "", "")
	fakeGit := "#!/usr/bin/env bash\n" +
		"case \"${1:-}\" in\n" +
		"  rev-list) echo 1 ;;\n" +
		"  diff) exit 0 ;;\n" +
		"  *) exit 2 ;;\n" +
		"esac\n"
	if err := os.WriteFile(filepath.Join(f.bin, "git"), []byte(fakeGit), 0o755); err != nil {
		t.Fatal(err)
	}
	f.respond(t, "repos/o/r/actions/workflows/explore.yml/runs?branch=main&event=workflow_dispatch&status=completed&per_page=50", "10\n9\n8\n")
	f.respond(t, "repos/o/r/actions/runs/10/jobs?per_page=100", strings.Join([]string{
		"round (aaaa1111)\tsuccess",
		"record-crash\tfailure",
		"part (harness-a)\tsuccess",
		"part (harness-a-0)\tsuccess",
		"part (harness-a-1)\tsuccess",
		"part (units)\tsuccess",
		"merge-short\tsuccess",
		"merge-crash\tskipped",
	}, "\n")+"\n")
	f.respond(t, "repos/o/r/actions/runs/9/jobs?per_page=100", strings.Join([]string{
		"round (bbbb2222)\tsuccess",
		"record-crash\tsuccess",
		"part (harness-a)\tsuccess",
		"part (harness-a-0)\tsuccess",
		"part (units)\tsuccess",
		"merge-short\tsuccess",
		"merge-crash\tsuccess",
	}, "\n")+"\n")
	f.respond(t, "repos/o/r/actions/runs/8/jobs?per_page=100", strings.Join([]string{
		"round (cccc3333)\tsuccess",
		"part (harness-a-1)\tsuccess",
	}, "\n")+"\n")

	temp := t.TempDir()
	rows := strings.Join([]string{
		"harness-a\t-\t-\tfailed\t1",
		"harness-a-0\t-\t-\tfailed\t1",
		"harness-a-1\t-\t-\tfailed\t1",
		"units\t-\t-\tfailed\t1",
		"harness-short-fixed-merge\t-\t-\tmerge\t1",
		"harness-crash-merge\t-\t-\tmerge\t1",
	}, "\n") + "\n"
	write(t, filepath.Join(temp, "round", "rows.tsv"), rows)
	summaryPath := filepath.Join(temp, "summary")
	code, _, stderr := f.bash(t, runBlock(t, explore, "Write the failures, and the issues to file"),
		"GH_REPO=o/r", "GH_TOKEN=token", "RUNNER_TEMP="+temp, "GITHUB_RUN_ID=1", "GITHUB_STEP_SUMMARY="+summaryPath,
		"SHA=0123abcd", "REF=main", "ISSUES=false", "RUN_URL=https://github.com/o/r/actions/runs/1",
	)
	if code != 0 {
		t.Fatalf("exit code %d, want 0; stderr:\n%s", code, stderr)
	}
	summary := readFile(t, summaryPath)
	got := map[string]string{}
	for line := range strings.Lines(summary) {
		if !strings.HasPrefix(line, "| `-` |") {
			continue
		}
		fields := strings.Split(line, "|")
		if len(fields) >= 9 {
			got[strings.TrimSpace(fields[3])] = strings.TrimSpace(fields[8])
		}
	}
	want := map[string]string{
		"harness-a":                 "bbbb2222",
		"harness-a-0":               "bbbb2222",
		"harness-a-1":               "none found",
		"units":                     "aaaa1111",
		"harness-short-fixed-merge": "aaaa1111",
		"harness-crash-merge":       "bbbb2222",
	}
	for runner, wantSHA := range want {
		if got[runner] != wantSHA {
			t.Errorf("runner %s last pass = %q, want %q\nsummary:\n%s", runner, got[runner], wantSHA, summary)
		}
	}
}

func TestPartActionAgainExcludesDeadlineRows(t *testing.T) {
	actionPath := filepath.Join("..", "..", ".github", "actions", "part", "action.yml")
	raw, err := os.ReadFile(actionPath)
	if err != nil {
		t.Fatal(err)
	}
	var snippet strings.Builder
	inBlock := false
	for line := range strings.Lines(string(raw)) {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, `while IFS= read -r pkg; do`) {
			inBlock = true
		}
		if inBlock {
			snippet.WriteString(trimmed + "\n")
			if strings.HasPrefix(trimmed, `done < <(`) {
				break
			}
		}
	}
	if snippet.Len() == 0 {
		t.Fatalf("%s has no again loop block", actionPath)
	}

	script := "run_stress() { printf '%s\\n' \"$*\"; }\nflags=(-cpu 1)\nbinary=()\nn=1\nm=0\n" + snippet.String()

	cases := []struct {
		name, failures, want string
	}{
		{
			name:     "deadline_only_runs_nothing",
			failures: "pkg/a\tTestOutputCheckOfEveryTest\tdeadline\t1\npkg/b\t-\tdeadline\t1\n",
			want:     "",
		},
		{
			name:     "mixed_reruns_only_failed_test",
			failures: "pkg/a\tTestOutputCheckOfEveryTest\tdeadline\t1\npkg/a\tTestBad\tfailed\t1\npkg/b\t-\tdeadline\t1\n",
			want:     "1-1 1s -cpu 1 -run ^(TestBad)$ pkg/a\n",
		},
		{
			name:     "package_failure_beside_deadline_reruns_package",
			failures: "pkg/a\t-\tpackage\t1\npkg/a\tTestSlow\tdeadline\t1\n",
			want:     "1-1 1s -cpu 1 pkg/a\n",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFake(t, "", "")
			failedPath := filepath.Join(t.TempDir(), "1.failures")
			write(t, failedPath, c.failures)
			code, stdout, stderr := f.bash(t, script, "failed="+failedPath)
			if code != 0 {
				t.Fatalf("exit code %d, want 0; stderr:\n%s", code, stderr)
			}
			if stdout != c.want {
				t.Fatalf("stdout = %q, want %q", stdout, c.want)
			}
		})
	}
}

// The part action gives each unit the time left until the deadline of the
// runner. A unit after that deadline still runs stress, with a budget and a
// deadline of 0s, and only stress writes the file of the failures.
func TestPartActionGivesEachUnitTheTimeLeft(t *testing.T) {
	actionPath := filepath.Join("..", "..", ".github", "actions", "part", "action.yml")
	step := runBlock(t, actionPath, "")
	_, rest, ok := strings.Cut(step, "# to_seconds parses")
	if !ok {
		t.Fatalf("%s has no function to_seconds", actionPath)
	}
	functions, _, ok := strings.Cut(rest, "# unit runs one command line")
	if !ok {
		t.Fatalf("%s has no end of the function run_stress", actionPath)
	}
	functions = "# to_seconds parses" + functions

	t.Run("run_stress", func(t *testing.T) {
		f := newFake(t, "", "")
		temp := t.TempDir()
		out := t.TempDir()
		fakeStress := "#!/usr/bin/env bash\necho \"$*\" >> \"$RUNNER_TEMP/calls\"\n"
		if err := os.WriteFile(filepath.Join(temp, "stress"), []byte(fakeStress), 0o755); err != nil {
			t.Fatal(err)
		}
		// The script replaces now_ms with a clock that it sets. The step
		// reads it first when the runner starts.
		start := "deadline_start_ms=$(now_ms)"
		if strings.Count(functions, start) != 1 {
			t.Fatalf("%s does not read the start of the runner once", actionPath)
		}
		script := "errors=0\nclock_ms=5000\n" +
			strings.Replace(functions, start, "now_ms() { echo \"$clock_ms\"; }\n"+start, 1) +
			"run_stress 1 1m ./a\n" +
			"clock_ms=95000\nrun_stress 2 10m ./b\n" +
			"clock_ms=604001\nrun_stress 3 1m ./c\n" +
			"clock_ms=705000\nrun_stress 4 1m ./d\n" +
			"echo \"errors=$errors\"\n"
		code, stdout, stderr := f.bash(t, script,
			"RUNNER_TEMP="+temp, "DEADLINE=10m", "STALL=2m", "out="+out, "output="+filepath.Join(temp, "output.txt"))
		if code != 0 || stdout != "errors=0\n" {
			t.Fatalf("exit code %d, stdout %q; want 0 and no error of stress; stderr:\n%s", code, stdout, stderr)
		}
		call := func(id, budget, deadline, pkg string) string {
			return fmt.Sprintf("-budget %s -deadline %s -stall 2m -failures %s/%s.failures -times %s/%s.times -- %s\n",
				budget, deadline, out, id, out, id, pkg)
		}
		want := call("1", "1m", "600s", "./a") +
			call("2", "510s", "510s", "./b") +
			call("3", "0s", "0s", "./c") +
			call("4", "0s", "0s", "./d")
		if got := readFile(t, filepath.Join(temp, "calls")); got != want {
			t.Errorf("calls of stress\n%s\nwant\n%s", got, want)
		}
		entries, err := os.ReadDir(out)
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 0 {
			t.Errorf("the step wrote %v, want only stress to write result files", entries)
		}
	})

	t.Run("to_seconds", func(t *testing.T) {
		// An empty want says that to_seconds rejects the duration.
		for _, c := range []struct{ duration, want string }{
			{"35m", "2100"},
			{"1h", "3600"},
			{"1h2m3s", "3723"},
			{"08m", "480"},
			{"0s", ""},
			{"1.5s", ""},
			{"90", ""},
			{"", ""},
		} {
			f := newFake(t, "", "")
			code, stdout, stderr := f.bash(t, functions+"to_seconds \"$D\"\n", "DEADLINE=10m", "D="+c.duration)
			want, wantCode := "", 1
			if c.want != "" {
				want, wantCode = c.want+"\n", 0
			}
			if code != wantCode || stdout != want {
				t.Errorf("to_seconds %q: exit code %d, stdout %q; want %d and %q; stderr:\n%s", c.duration, code, stdout, wantCode, want, stderr)
			}
		}
	})
}
