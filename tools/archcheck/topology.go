package main

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

// nodeExternalEnvelope is the exact set of external MayUse entries across
// internal/node and internal/node/internal/.... Moving a subset of these edges
// into a private sub-package under internal/node/internal/... passes; adding a
// new external edge or leaving a stale entry in this list fails.
var nodeExternalEnvelope = []string{
	"adjudicator",
	"backup",
	"commithistory",
	"commitrequest",
	"delivery",
	"format/colpart",
	"format/jobfmt",
	"format/keyspace",
	"format/keyspace/bitmap",
	"format/keyspace/consumerkey",
	"format/keyspace/outboxkey",
	"format/keyspace/streamkey",
	"format/keyspace/tablekey",
	"format/logentry",
	"format/rowvalue",
	"format/shardmap",
	"journal",
	"journal/commitlog",
	"journal/gate",
	"journal/mem",
	"outbox",
	"process/halt",
	"queryprocessor",
	"queryprocessor/access",
	"queryprocessor/access/codec",
	"queryprocessor/access/colproj",
	"queryprocessor/auth",
	"queryprocessor/auth/jose",
	"queryprocessor/authz",
	"queryprocessor/catalog",
	"queryprocessor/seats",
	"queryprocessor/sql/sysview",
	"queryprocessor/types/tenant",
	"storage/columnar",
	"storage/kv",
	"storage/statemachine",
	"storage/stream",
}

// adjudicatorExternalEnvelope is the allowed set of external MayUse entries
// across internal/adjudicator and internal/adjudicator/internal/....
var adjudicatorExternalEnvelope = []string{
	"commithistory",
	"commitrequest",
	"format/keyspace",
	"format/keyspace/bitmap",
	"format/keyspace/consumerkey",
	"format/keyspace/outboxkey",
	"format/keyspace/streamkey",
	"format/keyspace/tablekey",
	"format/logentry",
	"keyrange",
}

// serverExternalEnvelope is the allowed set of external MayUse entries across
// internal/server and internal/server/internal/....
var serverExternalEnvelope = []string{
	"delivery",
	"process/config",
	"process/halt",
	"queryprocessor",
	"queryprocessor/auth",
	"queryprocessor/auth/internalcap",
	"queryprocessor/authz",
	"queryprocessor/types",
	"queryprocessor/types/tenant",
	"queryprocessor/types/wirevalue",
}

// queryprocessorExternalEnvelope is the allowed set of external MayUse entries
// across root internal/queryprocessor and internal/queryprocessor/internal/....
var queryprocessorExternalEnvelope = []string{
	"commitrequest",
	"format/colpart",
	"format/jobfmt",
	"format/keyspace",
	"format/keyspace/bitmap",
	"format/keyspace/consumerkey",
	"format/keyspace/outboxkey",
	"format/keyspace/streamkey",
	"format/keyspace/tablekey",
	"format/logentry",
	"format/rowvalue",
	"format/shardmap",
	"format/watermark",
	"queryprocessor/access/codec",
	"queryprocessor/access/rowwrite",
	"queryprocessor/account",
	"queryprocessor/auth",
	"queryprocessor/auth/internalcap",
	"queryprocessor/authz",
	"queryprocessor/catalog",
	"queryprocessor/seats",
	"queryprocessor/sql/bind",
	"queryprocessor/sql/exec",
	"queryprocessor/sql/plan",
	"queryprocessor/sql/syntax",
	"queryprocessor/sql/sysview",
	"queryprocessor/txn",
	"queryprocessor/types",
	"queryprocessor/types/tenant",
}

type hubEnvelope struct {
	root     string
	envelope []string
}

// hubExternalEnvelopes bounds the external MayUse union of the four internal/
// hub roots (including each hub's <hub>/internal/... private sub-packages).
// The fifth hub, test/harness/check, is bounded by checkInternal (exact drift
// check in tests and transitive isolation below) and checkAllowedModule.
var hubExternalEnvelopes = []hubEnvelope{
	{root: "node", envelope: nodeExternalEnvelope},
	{root: "adjudicator", envelope: adjudicatorExternalEnvelope},
	{root: "server", envelope: serverExternalEnvelope},
	{root: "queryprocessor", envelope: queryprocessorExternalEnvelope},
}

// checkRuleInvariants returns findings for architectural invariants across the
// validated rule graph: transitive isolation of storage/kv and test/harness
// packages, and the external MayUse envelopes of the four internal/ hub roots.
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
	// None of the four internal/ hub roots nor any private package under
	// <hub>/internal/... may widen its external MayUse envelope silently.
	for _, he := range hubExternalEnvelopes {
		findings = append(findings, externalEnvelopeViolations(r, he.root, he.envelope)...)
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

func inPrivateScope(comp, root string) bool {
	return comp == root || comp == root+"/internal" || strings.HasPrefix(comp, root+"/internal/")
}

// effectiveExternalMayUse returns the sorted, deduplicated union of MayUse
// entries outside root and root/internal/... across r.Components[root] and
// every r.Components entry under root/internal/....
func effectiveExternalMayUse(r Rules, root string) []string {
	seen := map[string]bool{}
	for name, comp := range r.Components {
		if !inPrivateScope(name, root) {
			continue
		}
		for _, target := range comp.MayUse {
			if !inPrivateScope(target, root) {
				seen[target] = true
			}
		}
	}
	return slices.Sorted(maps.Keys(seen))
}

// externalEnvelopeViolations returns a finding for each entry in
// effectiveExternalMayUse(r, root) missing from envelope, and for each
// duplicate or stale entry in envelope.
func externalEnvelopeViolations(r Rules, root string, envelope []string) []string {
	var violations []string
	live := effectiveExternalMayUse(r, root)
	for _, target := range live {
		if !slices.Contains(envelope, target) {
			violations = append(violations, fmt.Sprintf("component %q effective external MayUse includes %q, which is outside the allowed envelope", root, target))
		}
	}
	seen := map[string]bool{}
	for _, target := range envelope {
		if seen[target] {
			violations = append(violations, fmt.Sprintf("component %q envelope lists %q more than once", root, target))
			continue
		}
		seen[target] = true
		if !slices.Contains(live, target) {
			violations = append(violations, fmt.Sprintf("component %q envelope contains stale entry %q; remove it from the envelope", root, target))
		}
	}
	return violations
}
