// Package chunkrunner provides non-modal primitives shared by background
// chunk workers under internal/node.
//
// Invariants:
//   - No helper in this package reads Clock.Now or time.Now; all backoff
//     timestamps are monotonic background.Executor.Elapsed readings supplied by
//     the caller.
//   - KeyedBackoff.NextIdle and KeyedBackoff.NextAfter always pass absolute
//     elapsed timestamps to background.Until, never relative durations.
//   - Every KeyedBackoff mutation (RecordExp, RecordFixed, Clear, DeleteFunc)
//     is fenced by generation gen; stale calls from an earlier term apply no
//     change. ResetTerm increments gen and clears all entries.
//   - Per-key KeyedBackoff operations (Gen, Due, RecordExp, RecordFixed, Clear)
//     run in O(1) time and O(1) memory per backed-off key; EarliestAfter,
//     HasDue, NextIdle, NextAfter, DeleteFunc, and ResetTerm iterate
//     only over currently backed-off keys in O(K) time, independent of healthy
//     items that hold no entry.
//   - KeyedBackoff is not safe for concurrent use without external
//     synchronization; callers guard it with their owning mutex.
//   - AdaptiveBudget and ScanCap are pure value types with no hidden locks.
//     ScanCap.ShrinkOnTooLarge returns false whenever the active cap is already
//     at or below 1, regardless of scannedRows, so a single oversized row
//     cannot retry indefinitely.
//   - YieldGate (constructed via NewYieldGate and checked with PauseGate)
//     evaluates leadership, pause backoff and pause state (without holding
//     caller locks during pause checks), and optional disk-full state in a
//     fixed order, returning a closed YieldOutcome sum type.
package chunkrunner
