// Package outboxcheck holds the async outbox delivery, inbox deduplication,
// purge/drop cutoff, control-pause, and outbox-scene sub-oracle of the
// verification harness.
//
// Invariants:
//   - Outbox and inbox-dedup records track committed EMIT ASYNC INTO deliveries
//     against PURGE TENANT, DROP OUTBOX, and tenant-fence transitions in commit
//     order.
//   - Outbox pause windows are derived purely from control record order without
//     relying on wall clocks.
//   - This package imports only checkcore of test/harness/check (never sibling
//     oracles or the root check package).
package outboxcheck
