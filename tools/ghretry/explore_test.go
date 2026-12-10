package ghretry

import (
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
