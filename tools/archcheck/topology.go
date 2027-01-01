package main

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/opt"
)

const (
	internalCapPkg     = prefix + "queryprocessor/auth/internalcap"
	queryProcessorRoot = prefix + "queryprocessor"
)

var (
	internalCapProdCallers = []string{
		"internal/queryprocessor",
		"internal/server",
	}
	internalCapTestCallers = []string{
		"internal/queryprocessor",
		"internal/server",
		"internal/delivery",
		"internal/node",
		"test/harness",
	}
)

type moduleGraph struct {
	byPath  map[string]Package
	ordered []string
}

func newModuleGraph(pkgs []Package) moduleGraph {
	byPath := make(map[string]Package, len(pkgs))
	ordered := make([]string, 0, len(pkgs))
	for _, p := range pkgs {
		if !strings.HasPrefix(p.ImportPath, module+"/") {
			continue
		}
		if _, exists := byPath[p.ImportPath]; !exists {
			ordered = append(ordered, p.ImportPath)
		}
		byPath[p.ImportPath] = p
	}
	slices.Sort(ordered)
	return moduleGraph{byPath: byPath, ordered: ordered}
}

// reachEdge is the import edge that discovered a package.
type reachEdge struct {
	from string
	test bool
}

// reachFrom performs one breadth-first search starting from all in-module
// packages in sources, following Imports transitively and, when
// includeSourceTests is true, direct TestImports and XTestImports of sources
// only. Each reached import path maps to the edge used to discover it;
// packages in sources map to no edge.
func (g moduleGraph) reachFrom(sources []string, includeSourceTests bool) map[string]opt.Val[reachEdge] {
	reached := make(map[string]opt.Val[reachEdge], len(sources))
	queue := make([]string, 0, len(sources))
	for _, src := range sources {
		if _, seen := reached[src]; seen {
			continue
		}
		reached[src] = opt.None[reachEdge]()
		queue = append(queue, src)
	}
	enqueue := func(from string, imports []string, test bool) {
		for _, imp := range imports {
			if !strings.HasPrefix(imp, module+"/") {
				continue
			}
			if _, seen := reached[imp]; seen {
				continue
			}
			reached[imp] = opt.Some(reachEdge{from: from, test: test})
			queue = append(queue, imp)
		}
	}
	if includeSourceTests {
		// Expand direct production imports before direct test imports so an
		// edge present in both is attributed to production, and never follow
		// TestImports or XTestImports of intermediate packages.
		for _, src := range sources {
			enqueue(src, g.byPath[src].Imports, false)
		}
		for _, src := range sources {
			p := g.byPath[src]
			enqueue(src, p.TestImports, true)
			enqueue(src, p.XTestImports, true)
		}
	}
	for head := 0; head < len(queue); head++ {
		cur := queue[head]
		if includeSourceTests && !reached[cur].IsSome() {
			continue
		}
		p, ok := g.byPath[cur]
		if !ok {
			continue
		}
		enqueue(cur, p.Imports, false)
	}
	return reached
}

func (g moduleGraph) selectSources(match func(importPath string) bool) []string {
	var out []string
	for _, ip := range g.ordered {
		if match(ip) {
			out = append(out, ip)
		}
	}
	return out
}

// checkTopology enforces named direct and transitive boundary prohibitions
// over the live package graph. Each transitive rule runs one breadth-first
// search per source group, scaling in O(V + E).
func checkTopology(pkgs []Package) []string {
	g := newModuleGraph(pkgs)
	var findings []string

	// storage/kv production code treats keys and values as opaque bytes and
	// never transitively reaches internal/format/** except leaf format/ids.
	kvSources := g.selectSources(func(ip string) bool {
		rel, ok := cutInternal(ip)
		return ok && under(rel, []string{"storage/kv"}) && !isTestOnly(rel)
	})
	kvReached := g.reachFrom(kvSources, false)
	for _, ip := range slices.Sorted(maps.Keys(kvReached)) {
		rel, ok := cutInternal(ip)
		if !ok || !under(rel, []string{"format"}) || rel == "format/ids" {
			continue
		}
		findings = append(findings, fmt.Sprintf("storage/kv reaches internal/%s (%s); the KV Store must treat keys and values as opaque bytes", rel, witnessChain(kvReached, ip)))
	}

	// server outside server/boot never transitively reaches internal/storage/**.
	serverNonBootSources := g.selectSources(func(ip string) bool {
		rel, ok := cutInternal(ip)
		return ok && under(rel, []string{"server"}) && !under(rel, []string{"server/boot"})
	})
	serverReached := g.reachFrom(serverNonBootSources, true)
	for _, ip := range slices.Sorted(maps.Keys(serverReached)) {
		rel, ok := cutInternal(ip)
		if !ok || !under(rel, []string{"storage"}) {
			continue
		}
		findings = append(findings, fmt.Sprintf("server reaches internal/%s (%s); server outside server/boot may not depend on internal/storage", rel, witnessChain(serverReached, ip)))
	}

	// All server packages including server/boot never directly import internal/storage/**.
	for _, ip := range g.ordered {
		rel, ok := cutInternal(ip)
		if !ok || !under(rel, []string{"server"}) {
			continue
		}
		p := g.byPath[ip]
		findings = append(findings, checkDirectStorageImports(rel, p)...)
	}

	// Direct imports of internal/queryprocessor/auth/internalcap are restricted
	// by caller package in production and test code.
	for _, ip := range g.ordered {
		findings = append(findings, checkInternalCapCaller(g.byPath[ip])...)
	}

	// Harness oracle suites never reach forbiddenLiveServer, and
	// test/harness/workload never reaches internal/storage/**.
	for _, suite := range oracleSuites {
		sources := g.selectSources(func(ip string) bool { return isUnder(ip, suite) })
		reached := g.reachFrom(sources, true)
		for _, ip := range slices.Sorted(maps.Keys(reached)) {
			rel, ok := cutInternal(ip)
			if !ok {
				continue
			}
			if isForbidden(rel, forbiddenLiveServer) {
				findings = append(findings, fmt.Sprintf("%s reaches forbidden live-server package internal/%s (%s)", suite, rel, witnessChain(reached, ip)))
			}
			if suite == "test/harness/workload" && under(rel, []string{"storage"}) {
				findings = append(findings, fmt.Sprintf("test/harness/workload reaches forbidden storage package internal/%s (%s)", rel, witnessChain(reached, ip)))
			}
		}
	}

	// internal/cli (including subpackages and tests) never transitively reaches
	// the exact root package internal/queryprocessor.
	cliSources := g.selectSources(func(ip string) bool {
		rel, ok := cutInternal(ip)
		return ok && under(rel, []string{"cli"})
	})
	cliReached := g.reachFrom(cliSources, true)
	if _, bad := cliReached[queryProcessorRoot]; bad {
		findings = append(findings, fmt.Sprintf("internal/cli reaches internal/queryprocessor (%s); CLI may use queryprocessor subpackages but not the root package", witnessChain(cliReached, queryProcessorRoot)))
	}

	// Adjudicator, eventlog, and taskledger stay mutually isolated across both
	// production and test imports.
	domainIsolation := []struct {
		from      string
		forbidden []string
		why       string
	}{
		{
			from:      "adjudicator",
			forbidden: []string{"eventlog", "taskledger"},
			why:       "adjudicator coordinates domain extensions through internal/kvstage and may not import eventlog or taskledger",
		},
		{
			from:      "eventlog",
			forbidden: []string{"adjudicator", "taskledger"},
			why:       "eventlog may not import adjudicator or taskledger",
		},
		{
			from:      "taskledger",
			forbidden: []string{"adjudicator", "eventlog"},
			why:       "taskledger may not import adjudicator or eventlog",
		},
	}
	for _, rule := range domainIsolation {
		sources := g.selectSources(func(ip string) bool {
			rel, ok := cutInternal(ip)
			return ok && under(rel, []string{rule.from})
		})
		if len(sources) == 0 {
			continue
		}
		reached := g.reachFrom(sources, true)
		for _, ip := range slices.Sorted(maps.Keys(reached)) {
			rel, ok := cutInternal(ip)
			if !ok || !under(rel, rule.forbidden) {
				continue
			}
			findings = append(findings, fmt.Sprintf("internal/%s reaches internal/%s (%s); %s", rule.from, rel, witnessChain(reached, ip), rule.why))
		}
	}

	return findings
}

func checkDirectStorageImports(rel string, p Package) []string {
	var findings []string
	seen := map[string]bool{}
	for _, imp := range p.Imports {
		to, ok := cutInternal(imp)
		if !ok || !under(to, []string{"storage"}) || seen[to] {
			continue
		}
		seen[to] = true
		findings = append(findings, fmt.Sprintf("internal/%s directly imports internal/%s; server packages including server/boot may not directly import internal/storage", rel, to))
	}
	for _, imp := range slices.Concat(p.TestImports, p.XTestImports) {
		to, ok := cutInternal(imp)
		if !ok || !under(to, []string{"storage"}) || seen[to] {
			continue
		}
		seen[to] = true
		findings = append(findings, fmt.Sprintf("test files of internal/%s directly import internal/%s; server packages including server/boot may not directly import internal/storage", rel, to))
	}
	return findings
}

func checkInternalCapCaller(p Package) []string {
	if p.ImportPath == internalCapPkg {
		return nil
	}
	short := shortModulePath(p.ImportPath)
	rel, inInternal := cutInternal(p.ImportPath)
	testOnlyHelper := inInternal && isTestOnly(rel)

	var findings []string
	if slices.Contains(p.Imports, internalCapPkg) {
		switch {
		case testOnlyHelper:
			if !slices.Contains(internalCapTestCallers, "internal/"+imported(rel)) {
				findings = append(findings, fmt.Sprintf("%s directly imports internal/queryprocessor/auth/internalcap; only internal/queryprocessor, internal/server, internal/delivery, internal/node, and test/harness may import it in test code", short))
			}
		case under(short, []string{"test"}):
			if !slices.Contains(internalCapTestCallers, short) {
				findings = append(findings, fmt.Sprintf("%s directly imports internal/queryprocessor/auth/internalcap; only internal/queryprocessor, internal/server, internal/delivery, internal/node, and test/harness may import it in test code", short))
			}
		default:
			if !slices.Contains(internalCapProdCallers, short) {
				findings = append(findings, fmt.Sprintf("%s directly imports internal/queryprocessor/auth/internalcap; only internal/queryprocessor and internal/server may import it in production code", short))
			}
		}
		return findings
	}
	if slices.Contains(p.TestImports, internalCapPkg) || slices.Contains(p.XTestImports, internalCapPkg) {
		allowed := slices.Contains(internalCapTestCallers, short) || (testOnlyHelper && slices.Contains(internalCapTestCallers, "internal/"+imported(rel)))
		if !allowed {
			findings = append(findings, fmt.Sprintf("test files of %s directly import internal/queryprocessor/auth/internalcap; only internal/queryprocessor, internal/server, internal/delivery, internal/node, and test/harness may import it in test code", short))
		}
	}
	return findings
}

func witnessChain(reached map[string]opt.Val[reachEdge], target string) string {
	var parts []string
	cur := target
	for {
		name := shortModulePath(cur)
		edge, ok := reached[cur].Get()
		if !ok {
			parts = append(parts, name)
			break
		}
		if edge.test {
			name = "(test) " + name
		}
		parts = append(parts, name)
		cur = edge.from
	}
	slices.Reverse(parts)
	return strings.Join(parts, " -> ")
}

func cutInternal(importPath string) (string, bool) {
	return strings.CutPrefix(importPath, prefix)
}

func shortModulePath(importPath string) string {
	return strings.TrimPrefix(importPath, module+"/")
}

// matchesForbidden reports whether comp matches a forbidden live-server
// entry. Every entry matches its subtree via under except the exact root
// "queryprocessor", because passive packages such as queryprocessor/types live
// beneath it.
func matchesForbidden(comp, bad string) bool {
	if bad == "queryprocessor" {
		return comp == bad
	}
	return under(comp, []string{bad})
}

func isForbidden(comp string, forbidden []string) bool {
	for _, bad := range forbidden {
		if matchesForbidden(comp, bad) {
			return true
		}
	}
	return false
}
