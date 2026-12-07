// Command pincheck checks GitHub Actions workflows and composite actions of
// the repository for three security invariants:
//
//  1. Action pinning: each "uses:" of an action from outside the repository
//     names a full commit hash of 40 hexadecimal digits, with the tag of that
//     commit in a comment on the same line:
//
//     uses: actions/checkout@11d5960a326750d5838078e36cf38b85af677262 # v4.4.0
//
//     A "uses:" of a Docker image names the digest of the image. A "uses:" of
//     an action of the repository starts with "./" and needs nothing.
//
//  2. Explicit permissions: every workflow file under .github/workflows/
//     declares permissions: either at the top level of the workflow or on
//     every job under jobs:.
//
//  3. Script injection: no run: block in a workflow or composite action
//     directly interpolates ${{ ... }} containing untrusted GitHub event
//     fields (such as github.head_ref, github.event.issue.*, or
//     github.event.pull_request.title). Pass untrusted values through an env:
//     variable instead.
//
// It reads .github/workflows/*.yml and *.yaml, and every action.yml and
// action.yaml under .github/actions. Each problem is printed to standard
// output as "file:line: message". The exit code is 0 when every check passes,
// 1 when any problem is found, and 2 when the check cannot run.
//
// Usage:
//
//	go run ./tools/pincheck [root]
//
// The root is the repository directory. It defaults to the current directory.
package main

import (
	"bufio"
	"cmp"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"regexp"
	"slices"
	"strings"
)

const (
	exitViolation = 1
	exitError     = 2
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) > 1 {
		return fail(stderr, errors.New("usage: pincheck [root]"))
	}
	root := "."
	if len(args) == 1 {
		root = args[0]
	}
	problems, err := check(os.DirFS(root))
	if err != nil {
		return fail(stderr, err)
	}
	for _, p := range problems {
		if _, err := fmt.Fprintln(stdout, p); err != nil {
			return fail(stderr, err)
		}
	}
	if len(problems) == 0 {
		return 0
	}
	if _, err := fmt.Fprintf(stderr, "pincheck: workflow problems: %d\n", len(problems)); err != nil {
		return exitError
	}
	return exitViolation
}

func fail(stderr io.Writer, err error) int {
	// The exit code reports the failure even when stderr cannot be written.
	_, _ = fmt.Fprintf(stderr, "pincheck: %v\n", err)
	return exitError
}

// files returns the workflows and the actions of the repository, sorted.
func files(fsys fs.FS) ([]string, error) {
	var names []string
	for _, pattern := range []string{".github/workflows/*.yml", ".github/workflows/*.yaml"} {
		m, err := fs.Glob(fsys, pattern)
		if err != nil {
			return nil, err
		}
		names = append(names, m...)
	}
	err := fs.WalkDir(fsys, ".github/actions", func(p string, d fs.DirEntry, err error) error {
		if errors.Is(err, fs.ErrNotExist) && p == ".github/actions" {
			return fs.SkipDir
		}
		if err != nil {
			return err
		}
		if base := path.Base(p); !d.IsDir() && (base == "action.yml" || base == "action.yaml") {
			names = append(names, p)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.Sort(names)
	return names, nil
}

var (
	commit            = regexp.MustCompile(`@[0-9a-f]{40}$`)
	digest            = regexp.MustCompile(`@sha256:[0-9a-f]{64}$`)
	blockScalarHeader = regexp.MustCompile(`^[|>](?:[+-][1-9]?|[1-9][+-]?)?(?:\s+#.*)?$`)
	ghExpr            = regexp.MustCompile(`(?s)\$\{\{(.*?)\}\}`)
	untrustedField    = regexp.MustCompile(`(?i)` + strings.Join([]string{
		`github\.head_ref`,
		`github\.event\.issue(?:\.|\[)[A-Za-z0-9_.\[\]*'-]*`,
		`github\.event\.pull_request\.title`,
		`github\.event\.pull_request\.body`,
		`github\.event\.pull_request\.head\.ref`,
		`github\.event\.pull_request\.head\.label`,
		`github\.event\.comment(?:\.|\[)[A-Za-z0-9_.\[\]*'-]*`,
		`github\.event\.review(?:\.|\[)[A-Za-z0-9_.\[\]*'-]*`,
		`github\.event\.discussion(?:\.|\[)[A-Za-z0-9_.\[\]*'-]*`,
		`github\.event\.commits(?:\.|\[)[A-Za-z0-9_.\[\]*'-]*`,
		`github\.event\.pages(?:\.|\[)[A-Za-z0-9_.\[\]*'-]*`,
		`github\.event\.head_commit\.message`,
		`github\.event\.head_commit\.author(?:\.|\[)[A-Za-z0-9_.\[\]*'-]*`,
	}, "|"))
)

type problem struct {
	line int
	msg  string
}

type runLine struct {
	line int
	text string
}

type jobInfo struct {
	name           string
	line           int
	propIndent     int
	hasPermissions bool
}

func check(fsys fs.FS) ([]string, error) {
	names, err := files(fsys)
	if err != nil {
		return nil, err
	}
	var all []string
	for _, name := range names {
		lines, err := readLines(fsys, name)
		if err != nil {
			return nil, err
		}
		isWorkflow := strings.HasPrefix(name, ".github/workflows/")
		probs := checkFile(lines, isWorkflow)
		slices.SortStableFunc(probs, func(a, b problem) int {
			return cmp.Compare(a.line, b.line)
		})
		for _, p := range probs {
			all = append(all, fmt.Sprintf("%s:%d: %s", name, p.line, p.msg))
		}
	}
	return all, nil
}

func readLines(fsys fs.FS, name string) ([]string, error) {
	f, err := fsys.Open(name)
	if err != nil {
		return nil, err
	}
	var lines []string
	s := bufio.NewScanner(f)
	for s.Scan() {
		lines = append(lines, strings.TrimSuffix(s.Text(), "\r"))
	}
	err = s.Err()
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", name, err)
	}
	return lines, nil
}

func checkFile(lines []string, isWorkflow bool) []problem {
	var probs []problem

	var (
		inBlock           bool
		blockIsRun        bool
		blockParentIndent int
		inPlainRun        bool
		plainRunIndent    int
		pendingRun        []runLine

		inDefaults     bool
		defaultsIndent int

		hasTopPermissions     bool
		pendingTopPermissions bool
		inJobs                bool
		jobIndent             = -1
		pendingJobPermissions bool
		jobs                  []jobInfo
	)

	flushRun := func() {
		if len(pendingRun) == 0 {
			return
		}
		probs = append(probs, checkRunScript(pendingRun)...)
		pendingRun = nil
	}

	for i, raw := range lines {
		lineNum := i + 1
		indent := countLeadingSpaces(raw)
		trimmed := raw[indent:]

		if inBlock {
			if trimmed == "" {
				if blockIsRun {
					pendingRun = append(pendingRun, runLine{line: lineNum, text: ""})
				}
				continue
			}
			if indent > blockParentIndent {
				if blockIsRun {
					pendingRun = append(pendingRun, runLine{line: lineNum, text: raw})
				}
				continue
			}
			inBlock = false
			if blockIsRun {
				flushRun()
				blockIsRun = false
			}
		}

		if inPlainRun {
			if trimmed == "" {
				pendingRun = append(pendingRun, runLine{line: lineNum, text: ""})
				continue
			}
			if indent > plainRunIndent {
				pendingRun = append(pendingRun, runLine{line: lineNum, text: raw})
				continue
			}
			flushRun()
			inPlainRun = false
		}

		if trimmed == "" || trimmed[0] == '#' || trimmed == "---" || trimmed == "..." {
			continue
		}

		if inDefaults && indent <= defaultsIndent {
			inDefaults = false
		}

		if pendingTopPermissions {
			if indent > 0 {
				hasTopPermissions = true
			}
			pendingTopPermissions = false
		}

		if pendingJobPermissions && len(jobs) > 0 {
			cur := &jobs[len(jobs)-1]
			if indent > cur.propIndent {
				cur.hasPermissions = true
			}
			pendingJobPermissions = false
		}

		isSeq, key, rest, keyOffset, ok := parseMappingKey(trimmed)
		if !ok {
			continue
		}
		keyIndent := indent + keyOffset

		if isWorkflow {
			if indent == 0 && !isSeq {
				inJobs = false
				jobIndent = -1
				switch key {
				case "permissions":
					if hasInlineYAMLValue(rest) {
						hasTopPermissions = true
					} else {
						pendingTopPermissions = true
					}
				case "jobs":
					inJobs = true
				case "defaults":
					inDefaults = true
					defaultsIndent = keyIndent
				}
			} else if inJobs && !isSeq {
				switch {
				case jobIndent == -1:
					jobIndent = indent
					jobs = append(jobs, jobInfo{name: key, line: lineNum, propIndent: -1})
				case indent == jobIndent:
					jobs = append(jobs, jobInfo{name: key, line: lineNum, propIndent: -1})
				case indent > jobIndent && len(jobs) > 0:
					cur := &jobs[len(jobs)-1]
					if cur.propIndent == -1 {
						cur.propIndent = indent
					}
					if indent == cur.propIndent {
						switch key {
						case "permissions":
							if hasInlineYAMLValue(rest) {
								cur.hasPermissions = true
							} else {
								pendingJobPermissions = true
							}
						case "defaults":
							inDefaults = true
							defaultsIndent = keyIndent
						}
					}
				}
			}
		}

		trimmedRest := strings.TrimSpace(rest)
		if blockScalarHeader.MatchString(trimmedRest) {
			inBlock = true
			blockParentIndent = keyIndent
			blockIsRun = key == "run" && !inDefaults
			continue
		}

		switch key {
		case "uses":
			if msg := checkUses(rest); msg != "" {
				probs = append(probs, problem{line: lineNum, msg: msg})
			}
		case "run":
			if !inDefaults {
				if trimmedRest != "" {
					pendingRun = append(pendingRun, runLine{line: lineNum, text: rest})
				}
				inPlainRun = true
				plainRunIndent = keyIndent
			}
		}
	}

	flushRun()

	if isWorkflow && !hasTopPermissions {
		if len(jobs) == 0 {
			probs = append(probs, problem{
				line: 1,
				msg:  "workflow does not declare permissions:; declare permissions: at the workflow top level or on every job",
			})
		} else {
			for _, j := range jobs {
				if !j.hasPermissions {
					probs = append(probs, problem{
						line: j.line,
						msg:  fmt.Sprintf("job %q does not declare permissions:; declare permissions: at the workflow top level or on every job", j.name),
					})
				}
			}
		}
	}

	return probs
}

func countLeadingSpaces(s string) int {
	n := 0
	for n < len(s) && s[n] == ' ' {
		n++
	}
	return n
}

// parseMappingKey parses a YAML mapping entry ("key: rest" or "- key: rest")
// from trimmed (which has no leading spaces). keyOffset is the column offset
// of key within trimmed.
func parseMappingKey(trimmed string) (isSeq bool, key, rest string, keyOffset int, ok bool) {
	s := trimmed
	if strings.HasPrefix(s, "-") {
		if len(s) < 2 || (s[1] != ' ' && s[1] != '\t') {
			return false, "", "", 0, false
		}
		isSeq = true
		keyOffset = 1
		for keyOffset < len(s) && (s[keyOffset] == ' ' || s[keyOffset] == '\t') {
			keyOffset++
		}
		s = s[keyOffset:]
	}
	if s == "" {
		return false, "", "", 0, false
	}

	colon := -1
	if s[0] == '"' || s[0] == '\'' {
		quote := s[0]
		for i := 1; i < len(s); i++ {
			if quote == '"' && s[i] == '\\' {
				i++
				continue
			}
			if s[i] == quote {
				if i+1 < len(s) && s[i+1] == ':' && (i+2 == len(s) || s[i+2] == ' ' || s[i+2] == '\t') {
					colon = i + 1
				}
				break
			}
		}
	} else {
		for i := 0; i < len(s); i++ {
			if s[i] == ':' && (i+1 == len(s) || s[i+1] == ' ' || s[i+1] == '\t') {
				colon = i
				break
			}
		}
	}
	if colon <= 0 {
		return false, "", "", 0, false
	}

	key = strings.TrimSpace(s[:colon])
	if len(key) >= 2 && ((key[0] == '"' && key[len(key)-1] == '"') || (key[0] == '\'' && key[len(key)-1] == '\'')) {
		key = key[1 : len(key)-1]
	}
	if key == "" {
		return false, "", "", 0, false
	}
	return isSeq, key, s[colon+1:], keyOffset, true
}

// hasInlineYAMLValue reports whether rest contains a non-null YAML value
// before any trailing comment.
func hasInlineYAMLValue(rest string) bool {
	s := strings.TrimSpace(rest)
	if s == "" || s[0] == '#' {
		return false
	}
	for i := 1; i < len(s); i++ {
		if s[i] == '#' && (s[i-1] == ' ' || s[i-1] == '\t') {
			s = strings.TrimSpace(s[:i])
			break
		}
	}
	return s != "" && s != "null" && s != "~"
}

// checkRunScript checks a collected run: script for untrusted GitHub Actions
// expression interpolations.
func checkRunScript(lines []runLine) []problem {
	var b strings.Builder
	offsets := make([]int, len(lines))
	for i, l := range lines {
		if i > 0 {
			b.WriteByte('\n')
		}
		offsets[i] = b.Len()
		b.WriteString(l.text)
	}
	script := b.String()

	lineAt := func(pos int) int {
		idx, exact := slices.BinarySearch(offsets, pos)
		if !exact && idx > 0 {
			idx--
		}
		return lines[idx].line
	}

	var probs []problem
	for _, em := range ghExpr.FindAllStringSubmatchIndex(script, -1) {
		innerStart, innerEnd := em[2], em[3]
		inner := script[innerStart:innerEnd]
		for _, fm := range untrustedField.FindAllStringIndex(inner, -1) {
			start, end := fm[0], fm[1]
			if start > 0 && isExprIdentOrDot(inner[start-1]) {
				continue
			}
			if end < len(inner) && isExprIdent(inner[end]) {
				continue
			}
			field := inner[start:end]
			probs = append(probs, problem{
				line: lineAt(innerStart + start),
				msg:  fmt.Sprintf("run script interpolates untrusted expression %q; pass it through an env: variable instead", field),
			})
		}
	}
	return probs
}

func isExprIdent(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_'
}

func isExprIdentOrDot(b byte) bool {
	return isExprIdent(b) || b == '.'
}

// checkUses checks the value of one "uses:" key, with the comment after it.
// It returns the problem, or "" when the value is pinned.
func checkUses(rest string) string {
	value, comment, _ := strings.Cut(rest, "#")
	value = strings.Trim(strings.TrimSpace(value), `"'`)
	switch {
	case strings.HasPrefix(value, "./"):
		return ""
	case strings.HasPrefix(value, "docker://"):
		if !digest.MatchString(value) {
			return fmt.Sprintf("the image %q is not named by a digest; name it as image@sha256:<digest>", value)
		}
		return ""
	case !commit.MatchString(value):
		return fmt.Sprintf("the action %q is not named by a full commit hash; name it as owner/repo@<40 hexadecimal digits> # <tag>", value)
	case strings.TrimSpace(comment) == "":
		return fmt.Sprintf("the action %q has no comment with its tag; add # <tag> after it", value)
	}
	return ""
}
