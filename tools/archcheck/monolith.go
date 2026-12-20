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
	"maps"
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
	"internal/queryprocessor.Processor":          91,
	"internal/queryprocessor/sql/bind.binder":    265,
	"internal/queryprocessor/sql/exec.run":       120,
	"internal/queryprocessor/sql/exec.writeRun":  156,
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

func isGeneratorOwnedFile(relFile string) bool {
	return strings.HasPrefix(relFile, "internal/gen/")
}

type listPkgFiles struct {
	ImportPath string
	Dir        string
	GoFiles    []string
}

// checkMonoliths checks every non-test, non-generated Go file and receiver
// type in the module across buildTags against default ceilings and the exact
// legacy ratchet tables.
func checkMonoliths(rootDir string, buildTags []string) ([]string, error) {
	maxFileLOC := map[string]int{}
	maxRecvMethods := map[string]int{}
	for _, tag := range buildTags {
		pkgs, err := listGoFiles(rootDir, tag)
		if err != nil {
			return nil, err
		}
		fileLOC, recvMethods, err := measureMonolithPackages(rootDir, pkgs)
		if err != nil {
			return nil, err
		}
		for relFile, loc := range fileLOC {
			maxFileLOC[relFile] = max(maxFileLOC[relFile], loc)
		}
		for key, count := range recvMethods {
			maxRecvMethods[key] = max(maxRecvMethods[key], count)
		}
	}
	return compareMonolithCounts(maxFileLOC, maxRecvMethods, legacyFileLOC, legacyReceiverMethods), nil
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

func aliasTargetName(expr ast.Expr) string {
	switch e := ast.Unparen(expr).(type) {
	case *ast.IndexExpr:
		return aliasTargetName(e.X)
	case *ast.IndexListExpr:
		return aliasTargetName(e.X)
	case *ast.Ident:
		return e.Name
	}
	return ""
}

func resolveTypeAlias(name string, aliases map[string]string) string {
	seen := map[string]bool{}
	for {
		if seen[name] {
			return name
		}
		seen[name] = true
		next, ok := aliases[name]
		if !ok || next == "" {
			return name
		}
		name = next
	}
}

func measureMonolithPackages(rootDir string, pkgs []listPkgFiles) (fileLOC, recvMethods map[string]int, err error) {
	absRoot, err := filepath.Abs(rootDir)
	if err != nil {
		return nil, nil, err
	}
	fileLOC = map[string]int{}
	recvMethods = map[string]int{}
	fset := token.NewFileSet()
	for _, p := range pkgs {
		relPkg := strings.TrimPrefix(p.ImportPath, module+"/")
		if relPkg == module {
			relPkg = "."
		}
		var parsed []*ast.File
		for _, name := range p.GoFiles {
			if strings.HasSuffix(name, "_test.go") {
				continue
			}
			full := filepath.Join(p.Dir, name)
			src, err := os.ReadFile(full)
			if err != nil {
				return nil, nil, err
			}
			relFile, err := filepath.Rel(absRoot, full)
			if err != nil {
				return nil, nil, err
			}
			relFile = filepath.ToSlash(relFile)
			if isGeneratorOwnedFile(relFile) && isGeneratedSource(src) {
				continue
			}
			fileLOC[relFile] = countLines(src)
			file, err := parser.ParseFile(fset, full, src, parser.SkipObjectResolution)
			if err != nil {
				return nil, nil, err
			}
			parsed = append(parsed, file)
		}
		aliases := map[string]string{}
		embeddedTypes := map[string][]string{}
		for _, file := range parsed {
			for _, decl := range file.Decls {
				gd, ok := decl.(*ast.GenDecl)
				if !ok || gd.Tok != token.TYPE {
					continue
				}
				for _, spec := range gd.Specs {
					ts, ok := spec.(*ast.TypeSpec)
					if !ok {
						continue
					}
					if ts.Assign.IsValid() {
						if target := aliasTargetName(ts.Type); target != "" {
							aliases[ts.Name.Name] = target
						}
						continue
					}
					st, ok := ts.Type.(*ast.StructType)
					if !ok || st.Fields == nil {
						continue
					}
					for _, field := range st.Fields.List {
						if len(field.Names) != 0 {
							continue
						}
						if emb := receiverTypeName(field.Type); emb != "" {
							embeddedTypes[ts.Name.Name] = append(embeddedTypes[ts.Name.Name], emb)
						}
					}
				}
			}
		}
		directMethods := map[string]map[string]struct{}{}
		blankMethods := map[string]int{}
		allRecvs := map[string]struct{}{}
		for _, file := range parsed {
			for _, decl := range file.Decls {
				fd, ok := decl.(*ast.FuncDecl)
				if !ok || fd.Recv == nil || len(fd.Recv.List) == 0 {
					continue
				}
				recv := receiverTypeName(fd.Recv.List[0].Type)
				if recv == "" {
					continue
				}
				recv = resolveTypeAlias(recv, aliases)
				allRecvs[recv] = struct{}{}
				if fd.Name.Name == "_" {
					blankMethods[recv]++
					continue
				}
				if directMethods[recv] == nil {
					directMethods[recv] = map[string]struct{}{}
				}
				directMethods[recv][fd.Name.Name] = struct{}{}
			}
		}
		for name := range maps.Keys(embeddedTypes) {
			allRecvs[resolveTypeAlias(name, aliases)] = struct{}{}
		}
		for recv := range maps.Keys(allRecvs) {
			methods := map[string]struct{}{}
			seen := map[string]bool{}
			var collect func(string)
			collect = func(cur string) {
				cur = resolveTypeAlias(cur, aliases)
				if seen[cur] {
					return
				}
				seen[cur] = true
				for m := range maps.Keys(directMethods[cur]) {
					methods[m] = struct{}{}
				}
				for _, emb := range embeddedTypes[cur] {
					collect(emb)
				}
			}
			collect(recv)
			if count := len(methods) + blankMethods[recv]; count > 0 {
				recvMethods[relPkg+"."+recv] = count
			}
		}
	}
	return fileLOC, recvMethods, nil
}

func compareMonolithCounts(fileLOC, recvMethods, fileCeilings, recvCeilings map[string]int) []string {
	var findings []string
	for relFile, loc := range fileLOC {
		if legacy, ok := fileCeilings[relFile]; ok {
			switch {
			case loc > legacy:
				findings = append(findings, fmt.Sprintf("%s has %d lines, exceeding ceiling %d", relFile, loc, legacy))
			case loc < legacy:
				findings = append(findings, fmt.Sprintf("%s has %d lines, below ceiling %d; lower the ceiling to %d", relFile, loc, legacy, loc))
			}
			continue
		}
		if loc > defaultMaxFileLOC {
			findings = append(findings, fmt.Sprintf("%s has %d lines, exceeding ceiling %d", relFile, loc, defaultMaxFileLOC))
		}
	}
	for relFile, legacy := range fileCeilings {
		if legacy <= defaultMaxFileLOC {
			findings = append(findings, fmt.Sprintf("legacyFileLOC entry %s = %d must exceed default ceiling %d", relFile, legacy, defaultMaxFileLOC))
		}
		if _, ok := fileLOC[relFile]; !ok {
			findings = append(findings, fmt.Sprintf("legacyFileLOC contains stale entry %s (ceiling %d)", relFile, legacy))
		}
	}
	for key, count := range recvMethods {
		if legacy, ok := recvCeilings[key]; ok {
			switch {
			case count > legacy:
				findings = append(findings, fmt.Sprintf("receiver %s has %d methods, exceeding ceiling %d", key, count, legacy))
			case count < legacy:
				findings = append(findings, fmt.Sprintf("receiver %s has %d methods, below ceiling %d; lower the ceiling to %d", key, count, legacy, count))
			}
			continue
		}
		if count > defaultMaxReceiverMethods {
			findings = append(findings, fmt.Sprintf("receiver %s has %d methods, exceeding ceiling %d", key, count, defaultMaxReceiverMethods))
		}
	}
	for key, legacy := range recvCeilings {
		if legacy <= defaultMaxReceiverMethods {
			findings = append(findings, fmt.Sprintf("legacyReceiverMethods entry %s = %d must exceed default ceiling %d", key, legacy, defaultMaxReceiverMethods))
		}
		if _, ok := recvMethods[key]; !ok {
			findings = append(findings, fmt.Sprintf("legacyReceiverMethods contains stale entry %s (ceiling %d)", key, legacy))
		}
	}
	slices.Sort(findings)
	return findings
}

func checkMonolithPackages(rootDir string, pkgs []listPkgFiles, fileCeilings, recvCeilings map[string]int) ([]string, error) {
	fileLOC, recvMethods, err := measureMonolithPackages(rootDir, pkgs)
	if err != nil {
		return nil, err
	}
	return compareMonolithCounts(fileLOC, recvMethods, fileCeilings, recvCeilings), nil
}
