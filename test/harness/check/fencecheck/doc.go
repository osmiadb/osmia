// Package fencecheck holds the TN-4, TX-2, TX-3, TX-4, and EL-1 tenant fence
// sub-oracle of the verification harness.
//
// Invariants:
//   - Fence transitions follow tenant_fence key writes and deletes in commit
//     order; range deletes may never remove an active fence.
//   - Unmarked fence writes are claimed by at most one unmarked, non-failing
//     fence request of the same tenant that passes on the prior fence.
//   - This package imports only checkcore of test/harness/check (never sibling
//     oracles or the root check package).
package fencecheck
