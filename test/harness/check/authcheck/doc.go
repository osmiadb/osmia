// Package authcheck holds the TN-3, AU-1, and SQL/system-view authorization
// sub-oracle of the verification harness.
//
// Invariants:
//   - Only passive authz types are imported; queryprocessor/auth is never
//     imported.
//   - CheckWithOpDenials is the primary entry point used by the harness root
//     (Check and CheckWithGrants delegate through CheckWithDenials to
//     CheckWithOpDenials).
//   - For UNAUTHENTICATED failures, CheckWithOpDenials verifies the observed
//     credential in the operation window was not live, expired, or rotated
//     (request TokenGen differs from observed Generation); otherwise it reports
//     AU-1.
//   - For succeeded authenticated operations, CheckWithOpDenials reports AU-1
//     when the observed credential is not live, expired, or carries a
//     mismatched TokenGen relative to the observed Generation.
//   - For succeeded replayed operations, CheckWithOpDenials reports TN-3 when
//     every live snapshot in the operation window denied the required
//     privilege.
//   - For PERMISSION_DENIED failures, CheckWithOpDenials rejects denials for
//     admin callers with AU-1, records verified denials backed by
//     PrivilegeDenied, and counts unmodelled denials separately via
//     SceneAuthPrivNotModelled without treating them as verified denials.
//   - Authenticated operations that succeed with a forbidden system view mode,
//     without monitor/admin on a CROSS TENANT system view, or with read_all
//     alone on a Category 1B, 2, or 4 view in Mode 2 violate TN-3.
//   - When grant lookup is provided, authenticated operations that traverse a
//     LINK (including chained links, multi-field projections .(...), UNNEST
//     arguments, and DML statements) to a target table without SELECT violate
//     TN-3.
//   - This package imports only checkcore of test/harness/check (never sibling
//     oracles or the root check package).
package authcheck
