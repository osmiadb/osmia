package main

import (
	"bytes"
	"errors"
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

func runDoccheck(args ...string) (code int, stdout, stderr string) {
	var out, errOut bytes.Buffer
	code = run(args, &out, &errOut)
	return code, out.String(), errOut.String()
}

func TestValidLinks(t *testing.T) {
	root := writeTree(t, map[string]string{
		"README.md": `# README

* [file](docs/a.md)
* [heading in another file](docs/a.md#milestone-0準備)
* [percent-encoded heading](docs/a.md#milestone-0%E6%BA%96%E5%82%99)
* [query](docs/a.md?plain=1#section-two)
* [path from the repository root](/docs/a.md#section-two)
* [file that is not Markdown](LICENSE)
* [directory](docs/)
* [percent-encoded path](docs/with%20space.md)
* [same file](#readme)
* [https](https://example.com/missing.md)
* [http](http://example.com/missing.md#nope)
* [mailto](mailto:someone@example.com)
* ![image](docs/logo.png)
* [Markdown file in testdata](testdata/fixture.md#fixture)
* [reference][license]

[license]: LICENSE
`,
		"docs/a.md": `# A

## Milestone 0：準備

## Section two

| Link |
| --- |
| [back](../README.md#readme) |
`,
		"docs/with space.md": "# Space\n",
		"docs/logo.png":      "png",
		"LICENSE":            "license",
		// Files in testdata and .git directories are not checked.
		"testdata/fixture.md": "# Fixture\n\n[x](missing.md)\n",
		".git/notes.md":       "[x](missing.md)\n",
	})
	code, stdout, stderr := runDoccheck(root)
	if code != 0 || stdout != "" || stderr != "" {
		t.Errorf("doccheck = %d, stdout %q, stderr %q; want 0 and no output", code, stdout, stderr)
	}
}

func TestBrokenLinks(t *testing.T) {
	cases := []struct {
		name string
		link string
		want string
	}{
		{"missing file", "[x](docs/missing.md)", `link "docs/missing.md": docs/missing.md does not exist`},
		{"path through a file", "[x](LICENSE/a.md)", `link "LICENSE/a.md": LICENSE/a.md does not exist`},
		{"missing image", "![x](missing.png)", `link "missing.png": missing.png does not exist`},
		{"missing heading in another file", "[x](docs/a.md#nope)", `link "docs/a.md#nope": docs/a.md has no heading with the anchor "nope"`},
		{"missing heading in the same file", "[x](#nope)", `link "#nope": README.md has no heading with the anchor "nope"`},
		{"anchor that GitHub does not make", "[x](docs/a.md#milestone-0-準備)", `link "docs/a.md#milestone-0-準備": docs/a.md has no heading with the anchor "milestone-0-準備"`},
		{"fragment in a file that is not Markdown", "[x](LICENSE#L1)", `link "LICENSE#L1": LICENSE is not a Markdown file, so the fragment "L1" cannot point to a heading`},
		{"fragment in a directory", "[x](docs#a)", `link "docs#a": docs is not a Markdown file, so the fragment "a" cannot point to a heading`},
		{"outside the repository", "[x](../outside.md)", `link "../outside.md": the target is outside the repository`},
		{"unsupported scheme", "[x](file:///etc/hosts)", `link "file:///etc/hosts": only http, https, and mailto links may point outside the repository`},
		{"host without a scheme", "[x](//example.com/a.md)", `link "//example.com/a.md": only http, https, and mailto links may point outside the repository`},
		{"invalid URL", "[x](:a)", `link ":a": the destination is not a valid URL: parse ":a": missing protocol scheme`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			root := writeTree(t, map[string]string{
				"README.md": "# README\n\n" + c.link + "\n",
				"docs/a.md": "# A\n\n## Milestone 0：準備\n",
				"LICENSE":   "license",
			})
			code, stdout, stderr := runDoccheck(root)
			if want := "README.md:3: " + c.want + "\n"; code != exitBroken || stdout != want || stderr != "doccheck: broken links: 1\n" {
				t.Errorf("doccheck = %d, stdout %q, stderr %q; want %d, stdout %q", code, stdout, stderr, exitBroken, want)
			}
		})
	}
}

func TestBrokenLinkLines(t *testing.T) {
	root := writeTree(t, map[string]string{
		"README.md": `# [heading](a.md)

* item [list](b.md)

| A | B |
| --- | --- |
| x | [table](c.md) |

> quote
> [quote](d.md)
`,
		"docs/z.md": "[up](../e.md)\n",
	})
	code, stdout, stderr := runDoccheck(root)
	want := `README.md:1: link "a.md": a.md does not exist
README.md:3: link "b.md": b.md does not exist
README.md:7: link "c.md": c.md does not exist
README.md:10: link "d.md": d.md does not exist
docs/z.md:1: link "../e.md": e.md does not exist
`
	if code != exitBroken || stdout != want || stderr != "doccheck: broken links: 5\n" {
		t.Errorf("doccheck = %d, stdout %q, stderr %q; want %d, stdout %q", code, stdout, stderr, exitBroken, want)
	}
}

func TestUsage(t *testing.T) {
	code, stdout, stderr := runDoccheck("a", "b")
	if code != exitError || stdout != "" || stderr != "doccheck: usage: doccheck [-sql] [root]\n" {
		t.Errorf("doccheck = %d, stdout %q, stderr %q; want %d and the usage", code, stdout, stderr, exitError)
	}
}

func TestMissingRoot(t *testing.T) {
	root := filepath.Join(t.TempDir(), "missing")
	code, stdout, stderr := runDoccheck(root)
	if code != exitError || stdout != "" || !strings.HasPrefix(stderr, "doccheck: lstat "+root+": ") {
		t.Errorf("doccheck = %d, stdout %q, stderr %q; want %d and an lstat error", code, stdout, stderr, exitError)
	}
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("write failed") }

func TestOutputFailure(t *testing.T) {
	root := writeTree(t, map[string]string{"README.md": "[x](missing.md)\n"})
	var stderr bytes.Buffer
	code := run([]string{root}, failingWriter{}, &stderr)
	if code != exitError || stderr.String() != "doccheck: write failed\n" {
		t.Errorf("doccheck = %d, stderr %q; want %d and the write error", code, stderr.String(), exitError)
	}
}

func TestSkillFilesForbidHardcodedMilestoneNumbers(t *testing.T) {
	root := writeTree(t, map[string]string{
		".agents/skills/work-task/SKILL.md":   "# Work\nOsmiaDB is pre-release until Milestone 38.\nNo digit in milestone prose.\n```\nMilestone 12\n```\nAvoid milestone 38 and Milestone #38 and milestone#12.\n",
		".agents/skills/plan-milestone/ok.md": "# Plan\nPlan the milestone cleanly.\n",
		"docs/roadmap.md":                     "## Milestone 4\n",
	})
	code, stdout, _ := runDoccheck(root)
	want := `.agents/skills/work-task/SKILL.md:2: skill file must not hardcode "Milestone 38"
.agents/skills/work-task/SKILL.md:5: skill file must not hardcode "Milestone 12"
.agents/skills/work-task/SKILL.md:7: skill file must not hardcode "milestone 38"
`
	if code != exitBroken || stdout != want {
		t.Errorf("doccheck = %d, stdout %q; want %d, %q", code, stdout, exitBroken, want)
	}
	rootHash := writeTree(t, map[string]string{
		".agents/skills/work-task/SKILL.md": "See Milestone #38.\nAlso milestone#12.\n",
	})
	codeHash, stdoutHash, _ := runDoccheck(rootHash)
	wantHash := `.agents/skills/work-task/SKILL.md:1: skill file must not hardcode "Milestone #38"
.agents/skills/work-task/SKILL.md:2: skill file must not hardcode "milestone#12"
`
	if codeHash != exitBroken || stdoutHash != wantHash {
		t.Errorf("doccheck hash = %d, stdout %q; want %d, %q", codeHash, stdoutHash, exitBroken, wantHash)
	}
}
