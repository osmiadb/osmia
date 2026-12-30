// Package ddlcheck holds the online event-schema evolution (ALTER STREAM and
// ALTER QUEUE) model and verification sub-oracle of the verification harness.
//
// Invariants:
//   - Checker tracks every committed definition and name of evolved Streams
//     and Queues in LSN order along with each appended event's commit-time
//     columns and decoded values.
//   - ALTER STREAM and ALTER QUEUE entries write matching shapes, origin
//     defaults (TX-7 for DEFAULT NOW()), settings, and renames (TX-2).
//   - Appended events stay within max_bytes and max_bytes_per_tenant of the
//     pre-commit definition (EV-9).
//   - Reads return event values matching at least one definition in the read
//     window, respect tenant scoping (TN-1) and visibility windows (EV-5),
//     and transactions straddling event DDL obey straddle rules (TX-3, OP-1).
//   - This package imports only checkcore of test/harness/check (never sibling
//     oracles or the root check package).
package ddlcheck
