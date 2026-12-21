// Package probecheck holds request parsing, static/dynamic refusal probes,
// forced-conflict probes, read-only probes, assert and step-result checks,
// dry-run verification, read/order matching, and cross-tenant multi-shard
// snapshot search for the verification harness.
//
// Invariants:
//   - Checker parses every request once, validates step parameters and marker
//     uniqueness, and marks refused requests before Passes 2 and 3 execute.
//   - Failed or speculative candidate probes never mutate Checker; only the
//     winning ProbeOutcome is merged via CommitProbe.
//   - Crash-truncated operations (Ended < 0 or missing Response) are tolerated
//     without panicking or false-failing across every check.
//   - This package imports only checkcore of test/harness/check (never sibling
//     oracles or the root check package).
package probecheck
