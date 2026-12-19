// Package schedulecheck holds the CR-1, CR-2, CR-3, CR-4, CR-5, and TX-2
// Schedule firing, pause, manual-tick, and schedule-scene sub-oracle of the
// verification harness.
//
// Invariants:
//   - Schedule firing transitions follow committed schedule-state keys on the
//     Global Shard against the Schedule catalog versions committed by Meta.
//   - Cron ticks advance monotonically and never overlap an unsettled prior
//     cron tick; manual ticks and redriven ticks do not block firing.
//   - This package imports only checkcore of test/harness/check (never sibling
//     oracles or the root check package).
package schedulecheck
