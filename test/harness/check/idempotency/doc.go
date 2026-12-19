// Package idempotency holds the TX-6 idempotency key sub-oracle of the
// verification harness.
//
// Invariants:
//   - Requests of one (tenant, key) that share a marker are sends of one
//     logical transaction; after a TTL expiry or PURGE TENANT, the same
//     (tenant, key) may be reused with a fresh marker in a later commit epoch.
//   - Record validity is evaluated using shard-local causal windows so leader
//     clocks are never mixed across shards.
//   - This package imports only checkcore of test/harness/check (never sibling
//     oracles or the root check package).
package idempotency
