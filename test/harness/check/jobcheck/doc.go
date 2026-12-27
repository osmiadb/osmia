// Package jobcheck verifies OP-1 and JB-1 through JB-4 over raw per-shard
// commit streams (including catalog-sync entries captured before epoch
// filtering), explicit stop-barrier acknowledgments, and interactive
// read-vs-backfill observations.
//
// Invariants:
//   - JB-1: On SUCCEEDED, a DML job's committed chunk intervals cover its full
//     scope without gaps or overlaps (and all owned virtual buckets 0..1023 for
//     cross-tenant jobs).
//   - JB-2: Each DML chunk advances its cursor strictly, skips no unprocessed
//     tenant or row in cross-tenant scans, mutates only allowed DML chunk key
//     kinds, and matches sqlmodel replay over the exact half-open scanned
//     source interval (C_prev, C_next] at LSN - 1 using FrozenNow (ignoring
//     external row_cell mutations).
//   - JB-3: After a Data Shard observes a stop barrier (catsync PendingDDL
//     Paused=true, catsync DMLReservation Paused=true or cleared, active 0x2a
//     transition, or StopBarrierAck), no chunk commits inside
//     [stopBarrierLSN, nextResumeLSN) or while active 0x2a is not RUNNING.
//     Every cross-tenant chunk also requires a live unpaused DMLReservation
//     for the job with matching StopSeq on every slot table, and
//     CursorAfterTenant deletes any prior 0x2b(0x02) cursor for that tenant.
//     Meta LSNs are never compared against Data Shard LSNs. KILLED, SUCCEEDED,
//     DDL FAILED, and DROP CASCADE are permanently terminal; DML FAILED is
//     resumable via RESUME JOB (and single-partition RESUME keeps StopSeq
//     unchanged). DML control transitions stay valid (including FAILED ->
//     FAILED with unchanged StopSeq when unbinding a fence) with
//     non-decreasing StopSeq, and terminal SUCCEEDED chunks delete 0x2a,
//     0x2b(0x01), and any prior 0x2b(0x02). After a DROP TABLE catalog sync
//     entry, zero active_dml_job (0x2a) records for that table remain on the
//     Data Shard, and zero table_job_lease (0x29) keys remain on Meta.
//   - JB-4: Each DML chunk mutates rows of at most one tenant (matching the
//     single-tenant scope when scoped) and respects tenant_fence (0x1e) unless
//     bound to the active fence token digest.
//   - OP-1: Meta never promotes a PendingDDL job to StagePublic (SUCCEEDED)
//     until every owning shard has committed CursorBucketDone through
//     keyspace.BucketCount-1. Concurrent backfill row rewrites never trigger
//     TX_CONFLICT on interactive readers.
//   - This package imports only checkcore of test/harness/check.
package jobcheck
