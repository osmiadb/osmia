// Package checkcore holds the shared immutable Pass-1/2 indexes, append-only
// findings collector, probe outcome accumulator, pure formatters and statement
// classifiers, and narrow read-only live view interfaces shared by the
// verification harness checkers under test/harness/check.
//
// Invariants:
//   - HistoryIndex, IdempotencyIndex, and PurgeIndex are read-only once built
//     by the checker passes and never mutate history or commit state.
//   - Findings and ProbeOutcome only append violations and add non-negative
//     scene counts.
//   - View interfaces expose read-only lookups with no nilable or zero-value
//     sentinels: infallible lookups return (T, bool), and optional values use
//     opt.Val[T].
//   - This package imports no sibling oracle package, no root check package,
//     and no live server, node, Adjudicator, binder, planner, or executor.
package checkcore
