// Package jobcheck verifies OP-1 and JB-3 over raw per-shard commit streams
// (including catalog-sync entries captured before epoch filtering), explicit
// stop-barrier acknowledgments, and interactive read-vs-backfill observations.
//
// Invariants:
//   - JB-3: After a shard observes a PAUSE stop barrier (catsync PendingDDL
//     Paused=true or StopBarrierAck), no backfill chunk commits inside
//     [stopBarrierLSN, nextResumeLSN), and chunks after RESUME carry at least
//     the resumed stop_seq. KILLED, FAILED, and SUCCEEDED jobs (including
//     DROP CASCADE) are permanently terminal: no resume closes their barrier.
//   - OP-1: Meta never promotes a PendingDDL job to StagePublic (SUCCEEDED)
//     until every owning shard has committed CursorBucketDone through
//     keyspace.BucketCount-1. Concurrent backfill row rewrites never trigger
//     TX_CONFLICT on interactive readers.
//   - This package imports only checkcore of test/harness/check.
package jobcheck
