// Package eventlog owns the EVENT append-only fact log domain extension, its
// commit-point decision logic, and its state encoding over internal/kvstage and
// internal/format/keyspace/eventkey.
//
// Boundary rules:
//   - internal/eventlog never imports internal/adjudicator or
//     internal/taskledger (enforced by tools/archcheck).
//   - internal/adjudicator never imports internal/eventlog, invoking registered
//     extensions solely through kvstage.DomainExtension.
//
// Invariants:
//   - EventEmit is strictly append-only (3 point preloads, zero window scans,
//     zero inline max_age expiry) and assigns 1-based _seq in exact lockstep
//     with 0-based Stream Store positions (uint64(pos) == uint64(seq) - 1) on
//     every shard.
//   - EventTruncate and EventPurgeTenant clear one partition with
//     Stage.ClearRange(EventEntrySpan), preserve shard NextSeq, emit
//     StreamDelete{Ranges: [[0, currentEnd)], Erase: true} only when shard
//     Count reaches 0 and currentEnd > 0, and write NextEventDiffPending via
//     PutConflict when other partitions remain live and the cleared partition
//     held positions.
//   - EventExpire deletes strictly in ascending _seq order per partition gated
//     by min(CommitDate, DeletableUpTo) - max_age, stops at the first event
//     with EmittedAt > cutoff, prefetches up to MaxExpirePrefetchPartitions
//     due partitions per preload round, bounds each commit by
//     MaxEventExpireBatch and MaxEventExpireWriteBytes, and emits sorted,
//     merged StreamDelete{Erase: true} in the same commit entry.
package eventlog
