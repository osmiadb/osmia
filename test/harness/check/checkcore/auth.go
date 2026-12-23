package checkcore

import (
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// CredentialIncarnation records non-secret identity metadata for an
// authenticated request (static token or external JWT) so authorization and
// TX-6 checks never inspect raw token bytes or digests.
type CredentialIncarnation struct {
	TokenID          opt.Val[ids.ObjectID]
	Generation       opt.Val[authz.TokenGeneration]
	IssuerID         opt.Val[ids.ObjectID]
	IssuerGeneration opt.Val[authz.IssuerGeneration]
	IssuerName       opt.Val[string]
	Subject          opt.Val[string]
	BoundTenant      opt.Val[history.TenantRef]
	ExpiresAt        opt.Val[time.Time]
	RoleNames        []string
}

// IssuerKeyCacheObs records whether a live issuer's JWKS was already fetched
// with unchanged jwks_url and whether the request's key ID was previously
// verified against that cached JWKS.
type IssuerKeyCacheObs struct {
	PreviouslyFetched bool
	JWKSURLUnchanged  bool
	CachedKeyValid    bool
}

// BoundTenantMatches reports whether reqTenant addresses the exact tenant
// identified by bound under layout (normalizing optional "public." prefixes
// and UUID hex case).
func BoundTenantMatches(layout sqlmodel.TenantLayout, bound history.TenantRef, reqTenant opt.Val[string]) bool {
	ref, has := reqTenant.Get()
	if !has || ref == "" || bound.Type == "" || bound.ID == "" {
		return false
	}
	boundType := strings.TrimPrefix(bound.Type, "public.")
	typeID, base, id, err := layout.SplitRef(ref)
	if err != nil {
		reqType, reqID, found := strings.Cut(ref, sqlmodel.TenantRefSep)
		if !found {
			return false
		}
		return strings.TrimPrefix(reqType, "public.") == boundType && reqID == bound.ID
	}
	i := typeID - layout.Base()
	if uint64(i) >= uint64(len(sqlmodel.TenantTypes)) || sqlmodel.TenantTypes[i].Name != boundType {
		return false
	}
	if base == types.UUID {
		return strings.EqualFold(id, bound.ID)
	}
	return id == bound.ID
}

// PrivilegeOutcome classifies the privilege check on an observed snapshot for
// a PERMISSION_DENIED operation.
type PrivilegeOutcome uint8

const (
	PrivilegeAllowed PrivilegeOutcome = iota
	PrivilegeDenied
	PrivilegeNotModelled
)

// AuthObservation captures the non-secret credential incarnation and catalog /
// clock context observed for one operation.
type AuthObservation struct {
	Credential     CredentialIncarnation
	CatalogVersion logentry.LSN
	ObservedAt     time.Time
	TokenLive      bool
	Privilege      PrivilegeOutcome
	IssuerKeyCache opt.Val[IssuerKeyCacheObs]
}

// DenialBasis identifies the observed evidence justifying a pre-execution
// PERMISSION_DENIED or UNAUTHENTICATED outcome. Zero value means unverified.
type DenialBasis uint8

const (
	DenialBasisInvalid DenialBasis = iota
	DenialBasisTokenNotLive
	DenialBasisTokenExpired
	DenialBasisTokenRotated
	DenialBasisInsufficientPrivilege
	DenialBasisBoundTenantMismatch
	DenialBasisNotModelled
)

// AuthDenial records a pre-execution PERMISSION_DENIED or UNAUTHENTICATED
// decision classified by authcheck and shared with idempotency TX-6 checks.
type AuthDenial struct {
	Code   string
	Reason string
	Basis  DenialBasis
}

// IsVerified reports whether d carries concrete observed denial evidence.
// DenialBasisNotModelled is intentionally unverified so callers never mistake
// an unmodelled privilege check for a confirmed denial.
func (d AuthDenial) IsVerified() bool {
	return d.Basis != DenialBasisInvalid && d.Basis != DenialBasisNotModelled
}
