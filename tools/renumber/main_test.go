package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRenumberMarkdown(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
		c    counts
	}{
		{
			name: "heading",
			in:   "### Milestone 4：テナント\n",
			want: "### Milestone 5：テナント\n",
			c:    counts{kindHeading: 1},
		},
		{
			name: "link with its text and its anchor",
			in:   "* 認証（[Milestone 12](#milestone-12認証と権限)）。\n",
			want: "* 認証（[Milestone 13](#milestone-13認証と権限)）。\n",
			c:    counts{kindText: 1, kindAnchor: 1},
		},
		{
			name: "anchor in another file",
			in:   "[Milestone 28](docs/roadmap.ja.md#milestone-28全体の検証)\n",
			want: "[Milestone 29](docs/roadmap.ja.md#milestone-29全体の検証)\n",
			c:    counts{kindText: 1, kindAnchor: 1},
		},
		{
			name: "numbers below from",
			in:   "### Milestone 3：一括\n[Milestone 2](#milestone-2log-layer)\n",
			want: "### Milestone 3：一括\n[Milestone 2](#milestone-2log-layer)\n",
		},
		{
			name: "a count in Japanese",
			in:   "* Milestone 5 つにつき、Milestone 5つ。\n",
			want: "* Milestone 5 つにつき、Milestone 5つ。\n",
		},
		{
			name: "fenced code block",
			in:   "```\nMilestone 9\n```\nMilestone 9\n",
			want: "```\nMilestone 9\n```\nMilestone 10\n",
			c:    counts{kindText: 1},
		},
		{
			name: "two numbers on a line",
			in:   "[Milestone 0](#milestone-0準備) と [Milestone 29](#milestone-29英語版)\n",
			want: "[Milestone 0](#milestone-0準備) と [Milestone 30](#milestone-30英語版)\n",
			c:    counts{kindText: 1, kindAnchor: 1},
		},
		{
			name: "table of milestones",
			in: "| 段階 | Milestone | 主な設計書 |\n" +
				"| --- | --- | --- |\n" +
				"| 1：核 | [3：一括](#milestone-3一括) | [a](design/a.ja.md) |\n" +
				"| | [4：テナント](#milestone-4テナント) | [b](design/b.ja.md) |\n" +
				"| 8：高可用性 | [26：Raft](#milestone-26raft) | [c](design/c.ja.md) |\n",
			want: "| 段階 | Milestone | 主な設計書 |\n" +
				"| --- | --- | --- |\n" +
				"| 1：核 | [3：一括](#milestone-3一括) | [a](design/a.ja.md) |\n" +
				"| | [5：テナント](#milestone-5テナント) | [b](design/b.ja.md) |\n" +
				"| 8：高可用性 | [27：Raft](#milestone-27raft) | [c](design/c.ja.md) |\n",
			c: counts{kindAnchor: 2, kindCell: 2},
		},
		{
			name: "table with a milestone column at the end",
			in: "| 障害 | 内容 | Milestone |\n" +
				"| --- | --- | --- |\n" +
				"| 切断 | 10,000 回、TX-5 の 4 件 | 5 から |\n" +
				"| 照合 | Milestone 29 から | 0（実行器）、4（テスト） |\n",
			want: "| 障害 | 内容 | Milestone |\n" +
				"| --- | --- | --- |\n" +
				"| 切断 | 10,000 回、TX-5 の 4 件 | 6 から |\n" +
				"| 照合 | Milestone 30 から | 0（実行器）、5（テスト） |\n",
			c: counts{kindText: 1, kindCell: 2},
		},
		{
			name: "milestone column with invariants",
			in: "| 不変条件 | 照合を始める Milestone |\n" +
				"| --- | --- |\n" +
				"| TN-1、TN-2 | 4（行）、15（イベント）、17（配信） |\n",
			want: "| 不変条件 | 照合を始める Milestone |\n" +
				"| --- | --- |\n" +
				"| TN-1、TN-2 | 5（行）、16（イベント）、18（配信） |\n",
			c: counts{kindCell: 3},
		},
		{
			name: "the table ends at a line that is not a row",
			in: "| a | Milestone |\n" +
				"| --- | --- |\n" +
				"| x | 4 |\n" +
				"\n" +
				"| b | c |\n" +
				"| --- | --- |\n" +
				"| y | 4 |\n",
			want: "| a | Milestone |\n" +
				"| --- | --- |\n" +
				"| x | 5 |\n" +
				"\n" +
				"| b | c |\n" +
				"| --- | --- |\n" +
				"| y | 4 |\n",
			c: counts{kindCell: 1},
		},
		{
			name: "English milestone columns excluding GitHub milestone",
			in: "| Task | Prerequisite milestones | GitHub milestone |\n" +
				"| --- | --- | --- |\n" +
				"| wiring | 3, 4 | 4 |\n",
			want: "| Task | Prerequisite milestones | GitHub milestone |\n" +
				"| --- | --- | --- |\n" +
				"| wiring | 3, 5 | 4 |\n",
			c: counts{kindCell: 1},
		},
		{
			name: "a pipe in a code span does not end a cell",
			in: "| `a|b` | Milestone |\n" +
				"| --- | --- |\n" +
				"| `x|4` | 4 |\n",
			want: "| `a|b` | Milestone |\n" +
				"| --- | --- |\n" +
				"| `x|4` | 5 |\n",
			c: counts{kindCell: 1},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, c := renumberMarkdown(tt.in, 4)
			if got != tt.want {
				t.Errorf("renumberMarkdown(%q, 4) =\n%s\nwant\n%s", tt.in, got, tt.want)
			}
			if c != tt.c {
				t.Errorf("renumberMarkdown(%q, 4) counts %s, want %s", tt.in, c, tt.c)
			}
		})
	}
}

// writeFiles writes the files under a new directory and returns it.
func writeFiles(t *testing.T, files map[string]string) string {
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

func TestRunRewritesTheFiles(t *testing.T) {
	root := writeFiles(t, map[string]string{
		".agents/skills/work-task/SKILL.md":  "No milestone number in skills.\n",
		"CONTRIBUTING.md":                    "See [Milestone 28](docs/roadmap.ja.md#milestone-28全体の検証).\n",
		"docs/roadmap.ja.md":                 "### Milestone 3：一括\n\n### Milestone 4：テナント\n",
		"docs/design/a.ja.md":                "No number.\n",
		"tools/doccheck/testdata/roadmap.md": "### Milestone 10：Tenth\n",
	})
	var stdout, stderr bytes.Buffer
	if code := run([]string{"-from", "4", root}, &stdout, &stderr); code != 0 {
		t.Fatalf("run = %d, stderr %q", code, stderr.String())
	}
	want := map[string]string{
		".agents/skills/work-task/SKILL.md":  "No milestone number in skills.\n",
		"CONTRIBUTING.md":                    "See [Milestone 29](docs/roadmap.ja.md#milestone-29全体の検証).\n",
		"docs/roadmap.ja.md":                 "### Milestone 3：一括\n\n### Milestone 5：テナント\n",
		"docs/design/a.ja.md":                "No number.\n",
		"tools/doccheck/testdata/roadmap.md": "### Milestone 10：Tenth\n",
	}
	for name, content := range want {
		b, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(name)))
		if err != nil {
			t.Fatal(err)
		}
		if string(b) != content {
			t.Errorf("%s = %q, want %q", name, b, content)
		}
	}
	wantOut := "CONTRIBUTING.md: texts 1, anchors 1\n" +
		"docs/roadmap.ja.md: headings 1\n" +
		"total: headings 1, texts 1, anchors 1\n"
	if stdout.String() != wantOut {
		t.Errorf("stdout =\n%s\nwant\n%s", stdout.String(), wantOut)
	}
}

func TestRunSkipsAgentSkills(t *testing.T) {
	root := writeFiles(t, map[string]string{
		".agents/skills/work-task/SKILL.md": "Milestone 38.\n",
		"docs/roadmap.ja.md":                "### Milestone 4：テナント\n",
	})
	var stdout, stderr bytes.Buffer
	if code := run([]string{"-from", "4", root}, &stdout, &stderr); code != 0 {
		t.Fatalf("run = %d, stderr %q", code, stderr.String())
	}
	b, err := os.ReadFile(filepath.Join(root, ".agents/skills/work-task/SKILL.md"))
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != "Milestone 38.\n" {
		t.Errorf("skill file changed to %q, want unchanged", b)
	}
}

func TestRunRefusesWrongArguments(t *testing.T) {
	root := writeFiles(t, map[string]string{"docs/roadmap.ja.md": "### Milestone 4：テナント\n"})
	tests := []struct {
		name string
		args []string
		want string
	}{
		{"no -from", []string{root}, "usage: renumber -from N [root]"},
		{"-from 0", []string{"-from", "0", root}, "usage: renumber -from N [root]"},
		{"two roots", []string{"-from", "4", root, root}, "usage: renumber -from N [root]"},
		{"a root that is a file", []string{"-from", "4", filepath.Join(root, "docs", "roadmap.ja.md")}, "list the documents under docs"},
	}
	defer func() {
		b, err := os.ReadFile(filepath.Join(root, "docs", "roadmap.ja.md"))
		if err != nil {
			t.Fatal(err)
		}
		if string(b) != "### Milestone 4：テナント\n" {
			t.Errorf("the roadmap = %q after the runs that failed, want it unchanged", b)
		}
	}()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if code := run(tt.args, &stdout, &stderr); code != exitError {
				t.Errorf("run(%q) = %d, want %d", tt.args, code, exitError)
			}
			if !strings.Contains(stderr.String(), tt.want) {
				t.Errorf("run(%q) stderr = %q, want it to contain %q", tt.args, stderr.String(), tt.want)
			}
		})
	}
}
