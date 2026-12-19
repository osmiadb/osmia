// Package streamcheck holds the EV-1, EV-2, EV-5, EV-9, TN-1, TN-2, and TX-2
// Stream, scheduled-event, retention, and scheduled-scene sub-oracle of the
// verification harness.
//
// Invariants:
//   - Stream sequence numbers advance monotonically per (stream, tenant) scope
//     in commit order, and each committed event ID belongs to at most one
//     appended event.
//   - Scheduled event names remain unique within their (stream, tenant) scope,
//     and held byte counters account for visible and scheduled events only.
//   - This package imports only checkcore of test/harness/check (never sibling
//     oracles or the root check package).
package streamcheck
