// Package authcheck holds the TN-3, AU-1, JWKS-CACHE-1, and SQL/system-view
// authorization sub-oracle of the verification harness.
//
// Invariants:
//   - Only passive authz types are imported; queryprocessor/auth is never
//     imported.
//   - CheckWithOpDenials is the primary entry point used by the harness root
//     (Check and CheckWithGrants delegate through CheckWithDenials to
//     CheckWithOpDenials).
//   - For unary JWT operations and new Consume Subscribe RPCs, live
//     credential validity is resolved strictly by wire claims (iss, aud, sub)
//     against the live issuer record (requiring a unique match across pinned
//     and unpinned issuers), then evaluated against the live issuer's
//     TenantBinding combined with the recorded keyed JWT tenant claim and
//     non-empty expanded intersection with the recorded keyed JWT role claim,
//     with no fallback to mint-time metadata. Catalog IssuerID and
//     IssuerGeneration are never checked on unary JWT requests or new Consume
//     Subscribe RPCs; they are reserved for eviction checks on already-open
//     Consume streams after Subscribe succeeds.
//   - For UNAUTHENTICATED failures, CheckWithOpDenials verifies the observed
//     credential in the operation window was not live, expired, rotated
//     (static TokenGen mismatch or JWT Audience mismatch), or
//     rejected for a JWT whose kid is not proven still published
//     (IssuerKeysFetchedOtherKid, IssuerKeysKidCached, or IssuerKeysNotFetched
//     when the request carries a kid, recorded as DenialBasisKeyUnknown);
//     otherwise it reports JWKS-CACHE-1 when a still-published kid
//     (IssuerKeysKidPublished) fails, or AU-1.
//   - For ISSUER_KEYS_UNAVAILABLE failures, CheckWithOpDenials reports
//     JWKS-CACHE-1 when obs.IssuerKeyCache proves the issuer's JWKS was already
//     fetched in the same (Life, issuer ObjectID, contiguous jwks_url epoch)
//     across the full unambiguous window.
//   - For succeeded or committed authenticated operations (including
//     crash-truncated prefixes with committed entries), CheckWithOpDenials
//     reports AU-1 when the observed credential is not live, expired, or
//     carries a mismatched static TokenGen or JWT Audience, and
//     reports TN-3 when a tenant-bound JWT omits or escapes its BoundTenant,
//     runs CROSS TENANT or unscoped statements (recursing into StartJob and
//     Explain), or executes when every valid snapshot denied the privilege.
//   - For PERMISSION_DENIED failures, CheckWithOpDenials records
//     DenialBasisBoundTenantMismatch for tenant-bound JWTs (including
//     tenant-bound admin callers) targeting an omitted or foreign tenant,
//     rejects denials for unbound admin callers with AU-1, records verified
//     denials backed by PrivilegeDenied, counts unmodelled denials separately
//     via SceneAuthPrivNotModelled without treating them as verified denials,
//     and reports AU-1 when PrivilegeAllowed holds on either a keyless
//     operation or a first-use keyed operation whose idempotency key was not
//     used by any other non-failing operation in the same tenant that started
//     at or before the denial ended. Keyed operations that collide with such
//     an existing operation are exempted so confidentiality responses do not
//     trigger false AU-1 alarms.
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
