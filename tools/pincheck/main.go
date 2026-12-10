// Command pincheck checks GitHub Actions workflows and composite actions of
// the repository for four invariants:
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
//  4. Workspace module coverage: when go.work exists at the repository root,
//     every module listed in go.work is covered by ci.yml (msgcheck,
//     testcheck, golangci-lint, and unit/race go list commands), explore.yml
//     (its go list commands), and the action .github/actions/part (its go
//     list commands, and the discovery of the fuzz targets via go list -m and
//     go test -C, or explicit module patterns).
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

type lintStep struct {
	usesLine int
	argsLine int
	args     string
}

type workflowInfo struct {
	runs      [][]runLine
	lintSteps []lintStep
}

func check(fsys fs.FS) ([]string, error) {
	names, err := files(fsys)
	if err != nil {
		return nil, err
	}
	mods, err := workspaceModules(fsys)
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
		probs, info := checkFile(lines, isWorkflow)
		if len(mods) > 0 {
			probs = append(probs, checkWorkspaceCoverage(name, info, mods)...)
		}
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

func checkFile(lines []string, isWorkflow bool) ([]problem, workflowInfo) {
	var probs []problem
	var info workflowInfo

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

		curLintIdx     = -1
		curLintIndent  = -1
		inLintWith     bool
		lintWithIndent = -1
	)

	flushRun := func() {
		if len(pendingRun) == 0 {
			return
		}
		copied := slices.Clone(pendingRun)
		info.runs = append(info.runs, copied)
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

		if curLintIdx >= 0 && (isSeq || keyIndent < curLintIndent) {
			curLintIdx = -1
			curLintIndent = -1
			inLintWith = false
			lintWithIndent = -1
		}
		if inLintWith && keyIndent <= lintWithIndent {
			inLintWith = false
			lintWithIndent = -1
		}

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
			val, _, _ := strings.Cut(rest, "#")
			val = strings.Trim(strings.TrimSpace(val), `"'`)
			if strings.HasPrefix(val, "golangci/golangci-lint-action@") {
				info.lintSteps = append(info.lintSteps, lintStep{usesLine: lineNum})
				curLintIdx = len(info.lintSteps) - 1
				curLintIndent = keyIndent
				inLintWith = false
			}
		case "with":
			if curLintIdx >= 0 && keyIndent == curLintIndent {
				inLintWith = true
				lintWithIndent = keyIndent
			}
		case "args":
			if curLintIdx >= 0 && inLintWith && keyIndent > lintWithIndent {
				val, _, _ := strings.Cut(rest, "#")
				info.lintSteps[curLintIdx].argsLine = lineNum
				info.lintSteps[curLintIdx].args = strings.Trim(strings.TrimSpace(val), `"'`)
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

	return probs, info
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

// workspaceModules parses go.work (when present) and returns the sorted
// package patterns covering every module listed in its use directives
// (for example, "." becomes "./..." and "./api/go" becomes "./api/go/...").
func workspaceModules(fsys fs.FS) ([]string, error) {
	lines, err := readLines(fsys, "go.work")
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var patterns []string
	inUseBlock := false
	addDir := func(raw string) {
		dir := strings.Trim(strings.TrimSpace(raw), "\"`")
		if dir == "" {
			return
		}
		clean := path.Clean(dir)
		var pat string
		if clean == "." {
			pat = "./..."
		} else {
			pat = "./" + strings.TrimPrefix(clean, "./") + "/..."
		}
		if !slices.Contains(patterns, pat) {
			patterns = append(patterns, pat)
		}
	}
	for _, raw := range lines {
		line, _, _ := strings.Cut(raw, "//")
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		if inUseBlock {
			if line == ")" {
				inUseBlock = false
				continue
			}
			if before, ok := strings.CutSuffix(line, ")"); ok {
				addDir(before)
				inUseBlock = false
				continue
			}
			addDir(line)
			continue
		}
		rest, ok := strings.CutPrefix(line, "use")
		if !ok || (rest != "" && rest[0] != ' ' && rest[0] != '\t' && rest[0] != '(') {
			continue
		}
		rest = strings.TrimSpace(rest)
		if after, ok := strings.CutPrefix(rest, "("); ok {
			if before, closed := strings.CutSuffix(strings.TrimSpace(after), ")"); closed {
				addDir(before)
				continue
			}
			addDir(after)
			inUseBlock = true
			continue
		}
		addDir(rest)
	}
	slices.Sort(patterns)
	return patterns, nil
}

// checkWorkspaceCoverage checks that ci.yml, explore.yml, and the action
// part cover every module listed in go.work.
func checkWorkspaceCoverage(name string, info workflowInfo, mods []string) []problem {
	var probs []problem
	switch name {
	case ".github/workflows/ci.yml":
		for _, script := range info.runs {
			for _, cmd := range logicalShellLines(script) {
				switch {
				case hasCommandToken(cmd.text, "./tools/msgcheck"):
					if miss := missingModules(cmd.text, mods); len(miss) > 0 {
						probs = append(probs, problem{
							line: cmd.line,
							msg:  fmt.Sprintf("msgcheck does not cover go.work modules %s", strings.Join(miss, ", ")),
						})
					}
				case hasCommandToken(cmd.text, "./tools/testcheck"):
					if miss := missingModules(cmd.text, mods); len(miss) > 0 {
						probs = append(probs, problem{
							line: cmd.line,
							msg:  fmt.Sprintf("testcheck does not cover go.work modules %s", strings.Join(miss, ", ")),
						})
					}
				case isWorkspaceGoList(cmd.text):
					if miss := missingModules(cmd.text, mods); len(miss) > 0 {
						probs = append(probs, problem{
							line: cmd.line,
							msg:  fmt.Sprintf("go list does not cover go.work modules %s", strings.Join(miss, ", ")),
						})
					}
				}
			}
		}
		for _, ls := range info.lintSteps {
			if miss := missingModules(ls.args, mods); len(miss) > 0 {
				line := ls.argsLine
				if line == 0 {
					line = ls.usesLine
				}
				probs = append(probs, problem{
					line: line,
					msg:  fmt.Sprintf("golangci-lint args do not cover go.work modules %s", strings.Join(miss, ", ")),
				})
			}
		}
	case ".github/workflows/explore.yml":
		for _, script := range info.runs {
			for _, cmd := range logicalShellLines(script) {
				if isWorkspaceGoList(cmd.text) {
					if miss := missingModules(cmd.text, mods); len(miss) > 0 {
						probs = append(probs, problem{
							line: cmd.line,
							msg:  fmt.Sprintf("go list does not cover go.work modules %s", strings.Join(miss, ", ")),
						})
					}
				}
			}
		}
	case ".github/actions/part/action.yml":
		hasGoListM := false
		hasGoTestC := false
		firstGoTestLine := 0
		var goCmds strings.Builder
		for _, script := range info.runs {
			for _, cmd := range logicalShellLines(script) {
				if isWorkspaceGoList(cmd.text) {
					if miss := missingModules(cmd.text, mods); len(miss) > 0 {
						probs = append(probs, problem{
							line: cmd.line,
							msg:  fmt.Sprintf("go list does not cover go.work modules %s", strings.Join(miss, ", ")),
						})
					}
				}
				toks := shellTokens(cmd.text)
				if hasSubsequence(toks, "go", "list", "-m") {
					hasGoListM = true
				}
				// The other go test commands of the workflow run the tests
				// of named packages, so only a command that lists or runs
				// fuzz targets counts for the discovery.
				if !slices.ContainsFunc(toks, isFuzzToken) {
					continue
				}
				if hasSubsequence(toks, "go", "test", "-C") {
					hasGoTestC = true
				}
				if hasSubsequence(toks, "go", "test") {
					if firstGoTestLine == 0 {
						firstGoTestLine = cmd.line
					}
					goCmds.WriteByte(' ')
					goCmds.WriteString(cmd.text)
				}
			}
		}
		if !hasGoListM || !hasGoTestC {
			if miss := missingModules(goCmds.String(), mods); len(miss) > 0 {
				line := firstGoTestLine
				if line == 0 {
					line = 1
				}
				probs = append(probs, problem{
					line: line,
					msg:  fmt.Sprintf("the discovery of fuzz targets does not cover go.work modules %s; discover modules with \"go list -m\" and \"go test -C\"", strings.Join(miss, ", ")),
				})
			}
		}
	}
	return probs
}

// isFuzzToken reports whether a token of a go test command names fuzz
// targets: the flag -fuzz, or a pattern of their names.
func isFuzzToken(tok string) bool {
	return tok == "-fuzz" || strings.Contains(tok, "Fuzz")
}

// logicalShellLines strips comment lines and joins backslash-continued lines
// in a run: block, preserving the starting line number of each command.
func logicalShellLines(script []runLine) []runLine {
	var out []runLine
	var cur strings.Builder
	startLine := 0
	for _, rl := range script {
		trimmed := strings.TrimSpace(rl.text)
		if startLine == 0 {
			if trimmed == "" || strings.HasPrefix(trimmed, "#") {
				continue
			}
			startLine = rl.line
		}
		if before, cont := strings.CutSuffix(trimmed, `\`); cont {
			cur.WriteString(strings.TrimSpace(before))
			cur.WriteByte(' ')
			continue
		}
		cur.WriteString(trimmed)
		out = append(out, runLine{line: startLine, text: cur.String()})
		cur.Reset()
		startLine = 0
	}
	if startLine != 0 {
		out = append(out, runLine{line: startLine, text: cur.String()})
	}
	return out
}

func shellTokens(line string) []string {
	raw := strings.Fields(line)
	out := make([]string, 0, len(raw))
	for _, tok := range raw {
		tok = strings.Trim(tok, `"';|&()<>`)
		if after, ok := strings.CutPrefix(tok, "$("); ok {
			tok = after
		}
		if i := strings.Index(tok, "=$("); i >= 0 {
			tok = tok[i+3:]
		}
		tok = strings.TrimLeft(tok, `"';|&()<>`)
		if tok != "" {
			out = append(out, tok)
		}
	}
	return out
}

func hasCommandToken(line, want string) bool {
	return slices.Contains(shellTokens(line), want)
}

func hasSubsequence(toks []string, seq ...string) bool {
	for i := 0; i+len(seq) <= len(toks); i++ {
		if toks[i] != seq[0] {
			continue
		}
		ok := true
		for j := 1; j < len(seq); j++ {
			if toks[i+j] != seq[j] {
				ok = false
				break
			}
		}
		if ok {
			return true
		}
	}
	return false
}

// isWorkspaceGoList reports whether a shell line runs "go list" to enumerate
// workspace packages (as opposed to "go list -m" or "go list -C").
func isWorkspaceGoList(line string) bool {
	toks := shellTokens(line)
	for i := 0; i+1 < len(toks); i++ {
		if toks[i] == "go" && toks[i+1] == "list" {
			rest := toks[i+2:]
			if slices.Contains(rest, "-m") || slices.Contains(rest, "-C") {
				return false
			}
			return true
		}
	}
	return false
}

func missingModules(text string, mods []string) []string {
	toks := shellTokens(text)
	var miss []string
	for _, m := range mods {
		if !slices.Contains(toks, m) {
			miss = append(miss, m)
		}
	}
	return miss
}
