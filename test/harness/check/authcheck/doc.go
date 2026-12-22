// Package authcheck holds the TN-3 and SQL/system-view authorization
// sub-oracle of the verification harness.
//
// Invariants:
//   - Only passive authz types are imported; queryprocessor/auth is never
//     imported.
//   - Authenticated operations that succeed with a forbidden system view mode,
//     without monitor/admin on a CROSS TENANT system view, or with read_all
//     alone on a Category 1B, 2, or 4 view in Mode 2 violate TN-3.
//   - When grant lookup is provided via CheckWithGrants, authenticated
//     operations that traverse a LINK (including chained links, multi-field
//     projections .(...), UNNEST arguments, and DML statements) to a target
//     table without SELECT violate TN-3.
//   - Check passes allows=nil to CheckWithGrants because checkcore.ModelView
//     does not carry auth grant state; callers with grant state invoke
//     CheckWithGrants directly.
//   - This package imports only checkcore of test/harness/check (never sibling
//     oracles or the root check package).
package authcheck
