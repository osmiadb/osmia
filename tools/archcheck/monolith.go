package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

const (
	defaultMaxFileLOC         = 1200
	defaultMaxReceiverMethods = 50
)

// legacyFileLOC holds exact non-increasing LOC ceilings for existing non-test,
// non-generated Go files above defaultMaxFileLOC.
var legacyFileLOC = map[string]int{
	"internal/adjudicator/adjudicator.go":               1936,
	"internal/adjudicator/consumers.go":                 1335,
	"internal/adjudicator/internal/outbox/outbox.go":    1445,
	"internal/adjudicator/streams.go":                   1635,
	"internal/delivery/delivery.go":                     1242,
	"internal/format/keyspace/consumerkey/consumer.go":  1735,
	"internal/journal/commitlog/commitlog.go":           1407,
	"internal/node/node.go":                             1584,
	"internal/outbox/outbox.go":                         1572,
	"internal/queryprocessor/access/bitmap_eval.go":     1437,
	"internal/queryprocessor/access/bitmap_link.go":     1884,
	"internal/queryprocessor/access/colscan.go":         1272,
	"internal/queryprocessor/access/row.go":             1335,
	"internal/queryprocessor/sql/bind/path.go":          1378,
	"internal/queryprocessor/sql/exec/page.go":          1390,
	"internal/queryprocessor/sql/exec/scan.go":          1505,
	"internal/queryprocessor/sql/plan/scan_bitmap.go":   1958,
	"internal/queryprocessor/txn/tx.go":                 1317,
	"test/harness/check/consumercheck/consumercheck.go": 3171,
	"test/harness/check/outboxcheck/outboxcheck.go":     1230,
	"test/harness/check/scenes.go":                      1676,
	"test/harness/check/shardcheck.go":                  1284,
	"test/harness/check/sharedcheck/sharedcheck.go":     1818,
	"test/harness/check/streamcheck/streamcheck.go":     1776,
	"test/harness/check/txcheck.go":                     3732,
	"test/harness/consumerworker.go":                    1398,
	"test/harness/crashpoint_server_osmiatest.go":       1306,
	"test/harness/serverfault.go":                       1387,
	"test/harness/txload.go":                            1241,
	"test/harness/workload/alterload.go":                1442,
	"test/harness/workload/load.go":                     1264,
	"test/harness/workload/txload.go":                   1490,
	"test/harness/workload/typeload.go":                 1351,
	"test/querygen/index.go":                            2701,
	"test/rangegen/plan_shadow.go":                      1841,
	"test/rangegen/shadow_exec.go":                      3057,
	"test/harness/sqlmodel/eval.go":                     1645,
	"test/harness/sqlmodel/modelbind.go":                1349,
	"test/harness/sqlmodel/modeleval.go":                1732,
	"test/harness/sqlmodel/unparse.go":                  1232,
	"tools/detcheck/analyzer.go":                        1328,
}

// legacyReceiverMethods holds exact non-increasing method-count ceilings for
// existing receiver types ("<relPkgPath>.<TypeName>") above
// defaultMaxReceiverMethods.
var legacyReceiverMethods = map[string]int{
	"internal/adjudicator.consumerDecider":       111,
	"internal/adjudicator.streamDecider":         54,
	"internal/node.Node":                         93,
	"internal/queryprocessor.MultiView":          55,
	"internal/queryprocessor.Processor":          81,
	"internal/queryprocessor/sql/bind.binder":    265,
	"internal/queryprocessor/sql/exec.run":       117,
	"internal/queryprocessor/sql/syntax.parser":  134,
	"internal/queryprocessor/txn.Tx":             120,
	"internal/storage/kv/internal/engine.Engine": 101,
	"test/harness/check.TxChecker":               158,
	"test/harness/check/consumercheck.Checker":   83,
	"test/harness/check/streamcheck.Checker":     60,
	"test/harness/workload.Planner":              161,
	"test/querygen.IndexGen":                     69,
}

var generatedHeader = regexp.MustCompile(`^// Code generated .* DO NOT EDIT\.$`)

type listPkgFiles struct {
	ImportPath string
	Dir        string
	GoFiles    []string
}

// checkMonoliths checks every non-test, non-generated Go file and receiver
// type in the module for each build tag in buildTags against default ceilings
// and the legacy non-increasing ratchet tables.
func checkMonoliths(rootDir string, buildTags []string) ([]string, error) {
	seen := map[string]bool{}
	var findings []string
	for _, tag := range buildTags {
		pkgs, err := listGoFiles(rootDir, tag)
		if err != nil {
			return nil, err
		}
		got, err := checkMonolithPackages(rootDir, pkgs, legacyFileLOC, legacyReceiverMethods)
		if err != nil {
			return nil, err
		}
		for _, f := range got {
			if tag != "" {
				f += " (build tag " + tag + ")"
			}
			if !seen[f] {
				seen[f] = true
				findings = append(findings, f)
			}
		}
	}
	slices.Sort(findings)
	return findings, nil
}

func listGoFiles(rootDir, tag string) ([]listPkgFiles, error) {
	cmd := exec.Command("go", "list", "-json=ImportPath,Dir,GoFiles", "-tags", tag, "./...")
	cmd.Dir = rootDir
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("go list -tags %q ./...: %w: %s", tag, err, stderr.String())
	}
	var pkgs []listPkgFiles
	dec := json.NewDecoder(bytes.NewReader(out))
	for {
		var p listPkgFiles
		if err := dec.Decode(&p); errors.Is(err, io.EOF) {
			return pkgs, nil
		} else if err != nil {
			return nil, fmt.Errorf("read go list output: %w", err)
		}
		pkgs = append(pkgs, p)
	}
}

func isGeneratedSource(src []byte) bool {
	lines := bytes.SplitN(src, []byte("\n"), 6)
	for _, line := range lines {
		line = bytes.TrimSuffix(line, []byte("\r"))
		if generatedHeader.Match(line) {
			return true
		}
	}
	return false
}

func countLines(src []byte) int {
	if len(src) == 0 {
		return 0
	}
	n := bytes.Count(src, []byte("\n"))
	if src[len(src)-1] != '\n' {
		n++
	}
	return n
}

func receiverTypeName(expr ast.Expr) string {
	switch e := ast.Unparen(expr).(type) {
	case *ast.StarExpr:
		return receiverTypeName(e.X)
	case *ast.IndexExpr:
		return receiverTypeName(e.X)
	case *ast.IndexListExpr:
		return receiverTypeName(e.X)
	case *ast.Ident:
		return e.Name
	}
	return ""
}

func checkMonolithPackages(rootDir string, pkgs []listPkgFiles, fileCeilings, recvCeilings map[string]int) ([]string, error) {
	absRoot, err := filepath.Abs(rootDir)
	if err != nil {
		return nil, err
	}
	var findings []string
	fset := token.NewFileSet()
	for _, p := range pkgs {
		relPkg := strings.TrimPrefix(p.ImportPath, module+"/")
		if relPkg == module {
			relPkg = "."
		}
		if strings.HasPrefix(relPkg, "internal/gen/") || relPkg == "internal/gen" {
			continue
		}
		recvCounts := map[string]int{}
		for _, name := range p.GoFiles {
			if strings.HasSuffix(name, "_test.go") {
				continue
			}
			full := filepath.Join(p.Dir, name)
			src, err := os.ReadFile(full)
			if err != nil {
				return nil, err
			}
			if isGeneratedSource(src) {
				continue
			}
			relFile, err := filepath.Rel(absRoot, full)
			if err != nil {
				return nil, err
			}
			relFile = filepath.ToSlash(relFile)
			loc := countLines(src)
			ceiling := defaultMaxFileLOC
			if legacy, ok := fileCeilings[relFile]; ok {
				ceiling = legacy
			}
			if loc > ceiling {
				findings = append(findings, fmt.Sprintf("%s has %d lines, exceeding ceiling %d", relFile, loc, ceiling))
			}
			file, err := parser.ParseFile(fset, full, src, parser.SkipObjectResolution)
			if err != nil {
				return nil, err
			}
			for _, decl := range file.Decls {
				fd, ok := decl.(*ast.FuncDecl)
				if !ok || fd.Recv == nil || len(fd.Recv.List) == 0 {
					continue
				}
				recv := receiverTypeName(fd.Recv.List[0].Type)
				if recv != "" {
					recvCounts[recv]++
				}
			}
		}
		for recv, count := range recvCounts {
			key := relPkg + "." + recv
			ceiling := defaultMaxReceiverMethods
			if legacy, ok := recvCeilings[key]; ok {
				ceiling = legacy
			}
			if count > ceiling {
				findings = append(findings, fmt.Sprintf("receiver %s has %d methods, exceeding ceiling %d", key, count, ceiling))
			}
		}
	}
	slices.Sort(findings)
	return findings, nil
}
