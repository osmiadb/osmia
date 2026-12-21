// Package stepbind resolves, validates, caches, and accounts step-to-parameter
// projections within one sequential multi-step execution attempt.
//
// Invariants:
//   - A Resolver belongs to a single runSteps or CommitSteps attempt and is not
//     safe for concurrent use; a new Resolver is created for each OCC retry,
//     runAloneBatch fallback, and CommitSteps call so no cached value escapes across
//     attempts or snapshots.
//   - Cached entries hold only immutable projected types.Value objects and their
//     deterministic account.ValueMemorySize byte count, keyed by comparable
//     (step, ProjectionShape, varint-encoded ordered column indices).
//     Destination bind.ParamSpec validation and account.Statement.Hold always
//     run on every consumption, including cache hits.
//   - Remaining references are counted upfront from all step parameter maps in
//     the attempt. Single-use projections bypass the cache, and cached entries
//     for a name key are deleted immediately when its remaining reference count
//     reaches zero.
//   - Error messages never echo untrusted wire parameter names, source column
//     names, or data cell values.
package stepbind
