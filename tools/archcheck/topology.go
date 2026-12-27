package main

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

// checkRuleInvariants returns findings for architectural invariants across the
// validated rule graph: transitive isolation of storage/kv and test/harness
// packages.
func checkRuleInvariants(r Rules) []string {
	var findings []string
	// The KV Store treats keys and values as opaque bytes and cannot reach
	// format, directly or transitively.
	for _, name := range slices.Sorted(maps.Keys(r.Components)) {
		if root(name) == "format" && reaches(r, "storage/kv", name) {
			findings = append(findings, fmt.Sprintf("storage/kv reaches %s; the KV Store must treat keys and values as opaque bytes", name))
		}
	}
	// No component permitted in test/harness/check, test/harness/sqlmodel, or
	// test/harness/workload may equal or transitively reach a forbidden
	// live-server component through MayUse.
	findings = append(findings, harnessIsolationViolations(r, harnessAllowlists, forbiddenLiveServer)...)
	// No component permitted in test/harness/workload may reach any storage
	// component directly or transitively.
	for _, name := range slices.Sorted(maps.Keys(r.Components)) {
		if !workloadAllowedInternal(name) {
			continue
		}
		for _, target := range slices.Sorted(maps.Keys(r.Components)) {
			if strings.HasPrefix(target, "storage/") && reaches(r, name, target) {
				findings = append(findings, fmt.Sprintf("workload-allowed component %q reaches forbidden storage component %q", name, target))
			}
		}
	}
	return findings
}

// reaches reports whether from equals target or reaches target through
// MayUse edges in r.Components.
func reaches(r Rules, from, target string) bool {
	if from == target {
		return true
	}
	seen := map[string]bool{from: true}
	var dfs func(string) bool
	dfs = func(cur string) bool {
		for _, next := range r.Components[cur].MayUse {
			if next == target {
				return true
			}
			if !seen[next] {
				seen[next] = true
				if dfs(next) {
					return true
				}
			}
		}
		return false
	}
	return dfs(from)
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

// reachable returns every component equal to from or reachable from from
// through MayUse edges in r.Components, sorted. When includeMayTestUse is
// true, direct MayTestUse edges of from are also followed, and then MayUse
// edges transitively.
func reachable(r Rules, from string, includeMayTestUse bool) []string {
	seen := map[string]bool{from: true}
	var visit func(string)
	visit = func(cur string) {
		for _, next := range r.Components[cur].MayUse {
			if !seen[next] {
				seen[next] = true
				visit(next)
			}
		}
	}
	visit(from)
	if includeMayTestUse {
		for _, next := range r.Components[from].MayTestUse {
			if !seen[next] {
				seen[next] = true
				visit(next)
			}
		}
	}
	return slices.Sorted(maps.Keys(seen))
}

func testHelpersOf(paths []string) []string {
	var out []string
	for _, p := range paths {
		if isTestOnly(p) && !strings.HasPrefix(p, "testkit/") {
			out = append(out, p)
		}
	}
	return out
}

// harnessIsolationViolations returns a finding for each component or test-only
// helper permitted by an allowlist in allowlists that equals or transitively
// reaches a component matching forbidden. Production components follow MayUse
// edges; test-only helpers (explicit entries in al.testHelpers, and components
// whose sub-package helper al.allowed permits by prefix) resolve their parent
// via imported and also follow that parent's direct MayTestUse edges.
func harnessIsolationViolations(r Rules, allowlists []harnessAllowlist, forbidden []string) []string {
	var violations []string
	for _, al := range allowlists {
		for _, comp := range slices.Sorted(maps.Keys(r.Components)) {
			var prodReach []string
			if al.allowed(comp) {
				prodReach = reachable(r, comp, false)
				for _, target := range prodReach {
					if isForbidden(target, forbidden) {
						violations = append(violations, fmt.Sprintf("%s-allowed component %q reaches forbidden component %q", al.name, comp, target))
					}
				}
			}
			if !strings.HasPrefix(comp, "testkit/") && al.allowed(comp+"/xtest") {
				for _, target := range reachable(r, comp, true) {
					if slices.Contains(prodReach, target) {
						continue
					}
					if isForbidden(target, forbidden) {
						violations = append(violations, fmt.Sprintf("%s-allowed test helper under %q reaches forbidden component %q", al.name, comp, target))
					}
				}
			}
		}
		helpers := slices.Clone(al.testHelpers)
		slices.Sort(helpers)
		for _, helper := range helpers {
			if !isTestOnly(helper) || strings.HasPrefix(helper, "testkit/") {
				continue
			}
			parent := imported(helper)
			for _, target := range reachable(r, parent, true) {
				if isForbidden(target, forbidden) {
					violations = append(violations, fmt.Sprintf("%s-allowed test helper %q (via %q) reaches forbidden component %q", al.name, helper, parent, target))
				}
			}
		}
	}
	return violations
}
