// Command doccheck checks the links in every Markdown file of the repository,
// or, with -sql, the SQL examples in them.
//
// A relative link must point to a file or a directory that exists. A link
// with a fragment must point to a heading of a Markdown file, with the anchor
// that GitHub gives that heading. Links with the http, https, or mailto scheme
// are not fetched. Directories named .git or testdata are not searched.
//
// Markdown files under .agents/skills/ must not hardcode milestone numbers
// (for example "Milestone N", "milestone n", or "Milestone #N").
//
// With -sql, doccheck parses the SQL examples instead of the links. It reads
// each fenced code block with the language sql, splits it at each ';' outside
// quotes and comments, and parses each statement whose kind the parser parses
// in full. A statement that does not parse fails the check. The check leaves
// out a statement of a kind that the parser knows only by its first keywords.
// It leaves out a statement that holds "...", which leaves out a part. It
// also leaves out the syntax of a statement, which holds a placeholder such
// as <table> or a choice such as { A | B }, the notation that only the syntax
// uses.
//
// Each problem is printed to standard output as "file:line: message". The
// exit code is 0 when there is no problem, 1 when there is one, and 2 when
// the check cannot run.
//
// Usage:
//
//	go run ./tools/doccheck [root]
//	go run ./tools/doccheck -sql [root]
//
// The root is the repository directory. It defaults to the current directory.
package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"

	"github.com/yuin/goldmark/ast"
	"github.com/yuin/goldmark/text"
	"github.com/yuin/goldmark/util"
)

const (
	exitBroken = 1
	exitError  = 2
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

var errUsage = errors.New("usage: doccheck [-sql] [root]")

func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("doccheck", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	sql := fs.Bool("sql", false, "check the SQL examples instead of the links")
	if err := fs.Parse(args); err != nil || fs.NArg() > 1 {
		return fail(stderr, errUsage)
	}
	root := "."
	if fs.NArg() == 1 {
		root = fs.Arg(0)
	}
	what := "broken links"
	var problems []problem
	var err error
	if *sql {
		what = "SQL examples that fail"
		problems, err = checkSQL(root)
	} else {
		problems, err = check(root)
	}
	if err != nil {
		return fail(stderr, err)
	}
	for _, p := range problems {
		if _, err := fmt.Fprintf(stdout, "%s:%d: %s\n", p.file, p.line, p.msg); err != nil {
			return fail(stderr, err)
		}
	}
	if len(problems) == 0 {
		return 0
	}
	if _, err := fmt.Fprintf(stderr, "doccheck: %s: %d\n", what, len(problems)); err != nil {
		return exitError
	}
	return exitBroken
}

func fail(stderr io.Writer, err error) int {
	// The exit code reports the failure even when stderr cannot be written.
	_, _ = fmt.Fprintf(stderr, "doccheck: %v\n", err)
	return exitError
}

// problem is one broken link or one SQL example that fails. The file is relative to the root and uses
// slashes.
type problem struct {
	file string
	line int
	msg  string
}

// doc holds what the check needs from one Markdown file.
type doc struct {
	anchors map[string]bool
	links   []link
}

type link struct {
	line int
	// dest is the destination as the Markdown source writes it.
	dest string
}

// checker parses each Markdown file at most once. Files are keyed by their
// slash-separated path relative to root.
type checker struct {
	root string
	docs map[string]*doc
}

var milestoneNumPattern = regexp.MustCompile(`(?i)\bmilestone\s*#?\d+`)

func check(root string) ([]problem, error) {
	files, err := markdownFiles(root)
	if err != nil {
		return nil, err
	}
	c := &checker{root: root, docs: map[string]*doc{}}
	var problems []problem
	for _, file := range files {
		d, err := c.doc(file)
		if err != nil {
			return nil, err
		}
		for _, l := range d.links {
			msg, err := c.checkLink(file, l.dest)
			if err != nil {
				return nil, err
			}
			if msg != "" {
				problems = append(problems, problem{file: file, line: l.line, msg: msg})
			}
		}
		if strings.HasPrefix(file, ".agents/skills/") {
			ms, err := checkSkillMilestoneRefs(root, file)
			if err != nil {
				return nil, err
			}
			problems = append(problems, ms...)
		}
	}
	return problems, nil
}

func checkSkillMilestoneRefs(root, file string) ([]problem, error) {
	src, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(file)))
	if err != nil {
		return nil, err
	}
	var problems []problem
	lineNum := 0
	for line := range strings.SplitSeq(string(src), "\n") {
		lineNum++
		if m := milestoneNumPattern.FindString(line); m != "" {
			problems = append(problems, problem{
				file: file,
				line: lineNum,
				msg:  fmt.Sprintf("skill file must not hardcode %q", m),
			})
		}
	}
	return problems, nil
}

// markdownFiles returns the Markdown files under root in lexical order.
func markdownFiles(root string) ([]string, error) {
	var files []string
	err := filepath.WalkDir(root, func(p string, e fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if e.IsDir() && p != root && (e.Name() == ".git" || e.Name() == "testdata") {
			return filepath.SkipDir
		}
		if e.Type().IsRegular() && strings.HasSuffix(e.Name(), ".md") {
			rel, err := filepath.Rel(root, p)
			if err != nil {
				return err
			}
			files = append(files, filepath.ToSlash(rel))
		}
		return nil
	})
	return files, err
}

func (c *checker) doc(file string) (*doc, error) {
	if d, ok := c.docs[file]; ok {
		return d, nil
	}
	src, err := os.ReadFile(filepath.Join(c.root, filepath.FromSlash(file)))
	if err != nil {
		return nil, err
	}
	d, err := parseDoc(src)
	if err != nil {
		return nil, fmt.Errorf("parse %s: %w", file, err)
	}
	c.docs[file] = d
	return d, nil
}

// checkLink returns why the link in file is broken, or "" when it is valid.
func (c *checker) checkLink(file, dest string) (string, error) {
	// The renderer resolves escapes and entity references in the destination
	// and percent-encodes the rest. A browser decodes the result.
	u, err := url.Parse(string(util.URLEscape([]byte(dest), true)))
	if err != nil {
		return fmt.Sprintf("link %q: the destination is not a valid URL: %v", dest, err), nil
	}
	if u.Scheme != "" || u.Host != "" {
		switch u.Scheme {
		case "http", "https", "mailto":
			return "", nil
		}
		return fmt.Sprintf("link %q: only http, https, and mailto links may point outside the repository", dest), nil
	}
	target := file
	switch {
	case strings.HasPrefix(u.Path, "/"):
		// GitHub resolves an absolute path from the repository root.
		target = path.Clean(strings.TrimPrefix(u.Path, "/"))
	case u.Path != "":
		target = path.Join(path.Dir(file), u.Path)
	}
	if target == ".." || strings.HasPrefix(target, "../") {
		return fmt.Sprintf("link %q: the target is outside the repository", dest), nil
	}
	if _, err := os.Stat(filepath.Join(c.root, filepath.FromSlash(target))); err != nil {
		// ENOTDIR means that a part of the path before the end is a file.
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
			return fmt.Sprintf("link %q: %s does not exist", dest, target), nil
		}
		return "", err
	}
	if u.Fragment == "" {
		return "", nil
	}
	if !strings.HasSuffix(target, ".md") {
		return fmt.Sprintf("link %q: %s is not a Markdown file, so the fragment %q cannot point to a heading", dest, target, u.Fragment), nil
	}
	d, err := c.doc(target)
	if err != nil {
		return "", err
	}
	if !d.anchors[u.Fragment] {
		return fmt.Sprintf("link %q: %s has no heading with the anchor %q", dest, target, u.Fragment), nil
	}
	return "", nil
}

func parseDoc(src []byte) (*doc, error) {
	d := &doc{anchors: map[string]bool{}}
	tree := markdown.Parser().Parse(text.NewReader(src))
	err := ast.Walk(tree, func(n ast.Node, entering bool) (ast.WalkStatus, error) {
		if !entering {
			return ast.WalkContinue, nil
		}
		var dest []byte
		switch n := n.(type) {
		case *ast.Heading:
			t, err := headingText(src, n)
			if err != nil {
				return ast.WalkStop, err
			}
			d.addAnchor(slug(t))
			return ast.WalkContinue, nil
		case *ast.Link:
			dest = n.Destination
		case *ast.Image:
			dest = n.Destination
		default:
			return ast.WalkContinue, nil
		}
		d.links = append(d.links, link{line: bytes.Count(src[:n.Pos()], []byte("\n")) + 1, dest: string(dest)})
		return ast.WalkContinue, nil
	})
	return d, err
}
