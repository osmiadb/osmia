// Command renumber makes room for a new milestone in the plan of the
// implementation. It adds one to each milestone number that is at least the
// value of -from, in each place of the repository that names a milestone by
// its number:
//
//   - "Milestone N" in the Markdown files: in a heading, in the text of a
//     link, and in a sentence,
//   - the anchor of a link to the heading of a milestone, "#milestone-N",
//   - a number in a cell of a table, in a column whose header has the word
//     "milestone" (other than "GitHub milestone"), such as "5 から" or
//     "[4：テナント](#milestone-4テナント)".
//
// The Markdown files are the files *.md in the root of the repository, under
// docs, and under .agents/skills. A line in a fenced code block does not change. "Milestone 1 つ"
// counts milestones in Japanese and names no milestone, so a number followed
// by "つ" does not change.
//
// renumber changes no Go code. It writes the files in place, and prints the
// number of the changes of each kind in each file that changed, and the
// totals.
//
// Usage:
//
//	go run ./tools/renumber -from N [root]
//
// The root is the repository directory. It defaults to the current directory.
// The exit code is 0 when the files were written, and 2 when renumber cannot
// run.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

const exitError = 2

// kind is a kind of place that names a milestone number.
type kind int

const (
	kindHeading kind = iota
	kindText
	kindAnchor
	kindCell
	numKinds
)

var kindNames = [numKinds]string{
	kindHeading: "headings",
	kindText:    "texts",
	kindAnchor:  "anchors",
	kindCell:    "table cells",
}

// counts holds the number of the changes of each kind.
type counts [numKinds]int

func (c *counts) add(o counts) {
	for k := range o {
		c[k] += o[k]
	}
}

func (c counts) String() string {
	var parts []string
	for k, n := range c {
		if n > 0 {
			parts = append(parts, fmt.Sprintf("%s %d", kindNames[k], n))
		}
	}
	if len(parts) == 0 {
		return "no change"
	}
	return strings.Join(parts, ", ")
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("renumber", flag.ContinueOnError)
	flags.SetOutput(stderr)
	from := flags.Int("from", 0, "the first milestone number that moves up by one")
	if err := flags.Parse(args); err != nil {
		return exitError
	}
	if *from < 1 || flags.NArg() > 1 {
		return fail(stderr, errors.New("usage: renumber -from N [root], with N of 1 or more"))
	}
	root := "."
	if flags.NArg() == 1 {
		root = flags.Arg(0)
	}
	if err := renumber(root, *from, stdout); err != nil {
		return fail(stderr, err)
	}
	return 0
}

func fail(stderr io.Writer, err error) int {
	// The exit code reports the failure even when stderr cannot be written.
	_, _ = fmt.Fprintf(stderr, "renumber: %v\n", err)
	return exitError
}

// change is the new content of one file.
type change struct {
	rel     string
	path    string
	mode    fs.FileMode
	content string
	counts  counts
}

// renumber changes the files under root, and prints what it changed. It
// reads every file before it writes one, so a file that it cannot read
// leaves every file as it was.
func renumber(root string, from int, stdout io.Writer) error {
	docs, err := markdownFiles(root)
	if err != nil {
		return err
	}
	var changes []change
	for _, rel := range docs {
		ch, err := read(root, rel, func(s string) (string, counts) { return renumberMarkdown(s, from) })
		if err != nil {
			return err
		}
		changes = append(changes, ch)
	}
	var total counts
	for _, ch := range changes {
		if ch.counts == (counts{}) {
			continue
		}
		if err := os.WriteFile(ch.path, []byte(ch.content), ch.mode); err != nil {
			return err
		}
		total.add(ch.counts)
		if _, err := fmt.Fprintf(stdout, "%s: %s\n", ch.rel, ch.counts); err != nil {
			return err
		}
	}
	_, err = fmt.Fprintf(stdout, "total: %s\n", total)
	return err
}

// markdownFiles returns the slash-separated paths of the Markdown files in the
// root, under docs, and under .agents/skills, in sorted order.
func markdownFiles(root string) ([]string, error) {
	top, err := filepath.Glob(filepath.Join(root, "*.md"))
	if err != nil {
		return nil, err
	}
	var out []string
	for _, p := range top {
		out = append(out, filepath.Base(p))
	}
	walk := func(sub string, optional bool) error {
		dir := filepath.Join(root, filepath.FromSlash(sub))
		if optional {
			if _, err := os.Stat(dir); errors.Is(err, fs.ErrNotExist) {
				return nil
			} else if err != nil {
				return err
			}
		}
		return filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if !d.IsDir() && strings.HasSuffix(p, ".md") {
				rel, err := filepath.Rel(root, p)
				if err != nil {
					return err
				}
				out = append(out, filepath.ToSlash(rel))
			}
			return nil
		})
	}
	if err := walk("docs", false); err != nil {
		return nil, fmt.Errorf("list the documents under docs: %w", err)
	}
	if err := walk(".agents/skills", true); err != nil {
		return nil, fmt.Errorf("list the documents under .agents/skills: %w", err)
	}
	slices.Sort(out)
	return out, nil
}

// read reads the file rel under root, and applies renumber to its content.
func read(root, rel string, renumber func(string) (string, counts)) (change, error) {
	p := filepath.Join(root, filepath.FromSlash(rel))
	info, err := os.Stat(p)
	if err != nil {
		return change{}, err
	}
	b, err := os.ReadFile(p)
	if err != nil {
		return change{}, err
	}
	content, c := renumber(string(b))
	return change{rel: rel, path: p, mode: info.Mode().Perm(), content: content, counts: c}, nil
}

var (
	// textPattern matches "Milestone N". Group 1 is the number.
	textPattern = regexp.MustCompile(`Milestone (\d+)`)
	// anchorPattern matches the anchor of the heading of a milestone. Group 1
	// is the number. The anchor goes on with the name of the milestone, which
	// does not start with a digit.
	anchorPattern = regexp.MustCompile(`#milestone-(\d+)`)
	// numberPattern matches a number in a cell of a table.
	numberPattern = regexp.MustCompile(`\d+`)
	// separatorPattern matches the row under the header of a table.
	separatorPattern = regexp.MustCompile(`^\|(\s*:?-+:?\s*\|)+\s*$`)
)

// span is a number in a line, at line[start:end], of a kind.
type span struct {
	start, end int
	kind       kind
}

// renumberMarkdown returns the Markdown text src with each milestone number
// of at least from moved up by one, and the number of the changes.
func renumberMarkdown(src string, from int) (string, counts) {
	lines := strings.SplitAfter(src, "\n")
	var c counts
	fenced := false
	// columns holds the indexes of the columns of the table of the current
	// line whose header has the word Milestone, or nil outside a table.
	var columns []int
	for i, line := range lines {
		body := strings.TrimRight(line, "\r\n")
		if strings.HasPrefix(strings.TrimSpace(body), "```") {
			fenced = !fenced
			continue
		}
		if fenced {
			continue
		}
		if !strings.HasPrefix(body, "|") {
			columns = nil
		} else if i+1 < len(lines) && separatorPattern.MatchString(strings.TrimRight(lines[i+1], "\r\n")) {
			columns = milestoneColumns(body)
		}
		var spans []span
		for _, m := range anchorPattern.FindAllStringSubmatchIndex(body, -1) {
			spans = append(spans, span{m[2], m[3], kindAnchor})
		}
		textKind := kindText
		if strings.HasPrefix(body, "#") {
			textKind = kindHeading
		}
		for _, m := range textPattern.FindAllStringSubmatchIndex(body, -1) {
			if !counter(body[m[3]:]) {
				spans = append(spans, span{m[2], m[3], textKind})
			}
		}
		if len(columns) > 0 && !separatorPattern.MatchString(body) {
			spans = append(spans, cellNumbers(body, columns, spans)...)
		}
		var lc counts
		lines[i], lc = replace(line, spans, from)
		c.add(lc)
	}
	return strings.Join(lines, ""), c
}

// counter reports whether rest, the text after a number, makes the number a
// count in Japanese: "1 つ" is "one".
func counter(rest string) bool {
	return strings.HasPrefix(strings.TrimLeft(rest, " "), "つ")
}

// milestoneColumns returns the indexes of the cells of the header row whose
// text has the word "milestone" (case-insensitively), excluding "GitHub milestone".
func milestoneColumns(header string) []int {
	var out []int
	for i, cell := range cells(header) {
		lower := strings.ToLower(header[cell[0]:cell[1]])
		if strings.Contains(lower, "milestone") && !strings.Contains(lower, "github milestone") {
			out = append(out, i)
		}
	}
	return out
}

// cells returns the start and the end of the text of each cell of a row of a
// table. A "|" in a code span or after a backslash does not end a cell.
func cells(row string) [][2]int {
	var out [][2]int
	start := -1
	code := false
	for i := 0; i < len(row); i++ {
		switch {
		case row[i] == '\\':
			i++
		case row[i] == '`':
			code = !code
		case row[i] == '|' && !code:
			if start >= 0 {
				out = append(out, [2]int{start, i})
			}
			start = i + 1
		}
	}
	return out
}

// cellNumbers returns the numbers in the milestone columns of a row that no
// span in taken covers. A number that is part of a word, such as the 5 of
// TX-5, an anchor, or 10,000, is not a milestone number.
func cellNumbers(row string, columns []int, taken []span) []span {
	var out []span
	all := cells(row)
	for _, col := range columns {
		if col >= len(all) {
			continue
		}
		cell := all[col]
		for _, m := range numberPattern.FindAllStringIndex(row[cell[0]:cell[1]], -1) {
			start, end := cell[0]+m[0], cell[0]+m[1]
			if partOfWord(row, start, end) || covered(taken, start, end) {
				continue
			}
			out = append(out, span{start, end, kindCell})
		}
	}
	return out
}

func partOfWord(s string, start, end int) bool {
	if start > 0 {
		r, _ := utf8.DecodeLastRuneInString(s[:start])
		if strings.ContainsRune("-#._,", r) || isLatin(r) {
			return true
		}
	}
	if end < len(s) {
		r, _ := utf8.DecodeRuneInString(s[end:])
		if strings.ContainsRune(".,", r) || isLatin(r) {
			return true
		}
	}
	return false
}

func isLatin(r rune) bool {
	return r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z'
}

func covered(spans []span, start, end int) bool {
	return slices.ContainsFunc(spans, func(s span) bool { return s.start < end && start < s.end })
}

// replace returns line with each number of the spans that is at least from
// moved up by one, and the number of the changes of each kind.
func replace(line string, spans []span, from int) (string, counts) {
	var c counts
	slices.SortFunc(spans, func(a, b span) int { return b.start - a.start })
	for _, s := range spans {
		n, err := strconv.Atoi(line[s.start:s.end])
		if err != nil || n < from {
			continue
		}
		line = line[:s.start] + strconv.Itoa(n+1) + line[s.end:]
		c[s.kind]++
	}
	return line, c
}
