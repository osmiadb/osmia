// Package sharedcheck holds the cross-shard SHARED table linearizability,
// catalog scope overlap, SH-1 isolation, and request static refusal sub-oracle
// of the verification harness.
//
// Invariants:
//   - Scope extraction fails closed (All = true) on any unhandled catalog
//     mutation, statement form, or schema-qualified object name.
//   - ReorderSharedCommits preserves per-shard commit order, Meta epoch
//     boundaries required by real-time order or overlapping scopes, causal
//     floors, and SHARED read linearization bounds.
//   - This package imports only checkcore of test/harness/check (never sibling
//     oracles or the root check package).
package sharedcheck
