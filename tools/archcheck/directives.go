package main

import (
	"fmt"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
)

var (
	directiveRoots       = []string{"cmd", "internal", "tools", "test"}
	bannedDirectiveNames = []string{
		"exhaustive:ignore",
		"sumtype:ignore",
		"nolint",
		"archcheck",
	}
)

// isNolintLineDirective reports whether rest (the text after "//") starts with
// optional '/', ' ', or '\t' followed by "nolint" and then end-of-comment, ':',
// ' ', or '\t', mirroring golangci-lint's directive matching.
func isNolintLineDirective(rest string) bool {
	after, ok := strings.CutPrefix(strings.TrimLeft(rest, "/ \t"), "nolint")
	if !ok {
		return false
	}
	return after == "" || after[0] == ':' || after[0] == ' ' || after[0] == '\t'
}

// matchedBannedDirective returns the banned directive prefix when text is a
// banned directive comment. Line comments match nolint after trimming leading
// '/', ' ', and '\t' when followed by end-of-comment, ':', ' ', or '\t'.
// Other line and block comments match only when the comment opener is
// immediately followed by a name in bannedDirectiveNames.
func matchedBannedDirective(text string) (string, bool) {
	if rest, ok := strings.CutPrefix(text, "//"); ok {
		if isNolintLineDirective(rest) {
			// Split the marker so this file stays clean under directive greps.
			return "/" + "/nolint", true
		}
		for _, name := range bannedDirectiveNames {
			if strings.HasPrefix(rest, name) {
				return "//" + name, true
			}
		}
		return "", false
	}
	if rest, ok := strings.CutPrefix(text, "/*"); ok {
		for _, name := range bannedDirectiveNames {
			if strings.HasPrefix(rest, name) {
				return "/*" + name, true
			}
		}
	}
	return "", false
}

// checkBannedDirectives scans every Go file under each directory in dirs
// relative to rootDir, skipping testdata directories, and returns a finding
// for each comment that matches matchedBannedDirective.
func checkBannedDirectives(rootDir string, dirs []string) ([]string, error) {
	var findings []string
	fset := token.NewFileSet()
	for _, dir := range dirs {
		start := filepath.Join(rootDir, dir)
		err := filepath.WalkDir(start, func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				if d.Name() == "testdata" {
					return filepath.SkipDir
				}
				return nil
			}
			if !strings.HasSuffix(d.Name(), ".go") {
				return nil
			}
			file, err := parser.ParseFile(fset, p, nil, parser.ParseComments)
			if err != nil {
				return err
			}
			rel, err := filepath.Rel(rootDir, p)
			if err != nil {
				return err
			}
			for _, cg := range file.Comments {
				for _, c := range cg.List {
					if directive, ok := matchedBannedDirective(c.Text); ok {
						pos := fset.PositionFor(c.Slash, false)
						findings = append(findings, fmt.Sprintf("%s:%d: forbidden directive %s", filepath.ToSlash(rel), pos.Line, directive))
					}
				}
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	slices.Sort(findings)
	return findings, nil
}
