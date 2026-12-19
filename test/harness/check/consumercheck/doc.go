// Package consumercheck holds the EV-3, EV-4, EV-6, EV-7, EV-8, EV-10, TN-4,
// and TX-2 Consumer, Queue, pause, unsettled-event, and Consumer-scene
// sub-oracle of the verification harness.
//
// Invariants:
//   - Each delivery transition follows committed consumer-state keys and
//     recorded settlements in commit order, keeping pending, inflight, acked,
//     and dead-letter states mutually consistent with Stream visibility and
//     tenant fences.
//   - Consumer and Queue pause windows are derived purely from control record
//     order without relying on wall clocks.
//   - This package imports only checkcore of test/harness/check (never sibling
//     oracles or the root check package).
package consumercheck
