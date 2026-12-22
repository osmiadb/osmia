// Package authcheck holds the TN-3 and SQL/system-view authorization
// sub-oracle of the verification harness.
//
// Invariants:
//   - Only passive authz types are imported; queryprocessor/auth is never
//     imported.
//   - Authenticated operations that succeed with a forbidden system view mode
//     or without monitor/admin on a CROSS TENANT system view violate TN-3.
//   - When grant lookup is provided, authenticated operations that traverse a
//     LINK to a target table without SELECT violate TN-3.
//   - This package imports only checkcore of test/harness/check (never sibling
//     oracles or the root check package).
package authcheck
