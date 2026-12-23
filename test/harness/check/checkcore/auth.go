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
	Audience         opt.Val[string]
	Subject          opt.Val[string]
	BoundTenant      opt.Val[history.TenantRef]
	ExpiresAt        opt.Val[time.Time]
	RoleNames        []string
}

// IssuerKeyCacheState is a comparable value holding a sealed JWKS cache
// observation for a JWT request's (Life, issuer ObjectID, contiguous
// same-jwks_url epoch, kid). Its zero value carries no observation.
type IssuerKeyCacheState struct {
	v issuerKeyCacheVariant
}

type issuerKeyCacheVariant interface {
	acceptIssuerKeyCache(issuerKeyCacheVisitor)
}

// IssuerKeyCacheCases handles every IssuerKeyCacheState variant.
//
//exhaustruct:enforce
type IssuerKeyCacheCases[R any] struct {
	NotFetched      func() R
	FetchedOtherKid func() R
	KidCached       func() R
	KidPublished    func() R
}

type issuerKeyCacheVisitor interface {
	notFetched()
	fetchedOtherKid()
	kidCached()
	kidPublished()
}

type issuerKeyCacheMatcher[R any] struct {
	cases IssuerKeyCacheCases[R]
	out   R
}

func (m *issuerKeyCacheMatcher[R]) notFetched()      { m.out = m.cases.NotFetched() }
func (m *issuerKeyCacheMatcher[R]) fetchedOtherKid() { m.out = m.cases.FetchedOtherKid() }
func (m *issuerKeyCacheMatcher[R]) kidCached()       { m.out = m.cases.KidCached() }
func (m *issuerKeyCacheMatcher[R]) kidPublished()    { m.out = m.cases.KidPublished() }

// Valid reports whether s holds a constructed IssuerKeyCacheState variant.
func (s IssuerKeyCacheState) Valid() bool { return s.v != nil }

// Match dispatches exhaustively over s.
func (s IssuerKeyCacheState) Match[R any](c IssuerKeyCacheCases[R]) R {
	m := &issuerKeyCacheMatcher[R]{cases: c}
	s.v.acceptIssuerKeyCache(m)
	return m.out
}

type issuerKeysNotFetched struct{}
type issuerKeysFetchedOtherKid struct{}
type issuerKeysKidCached struct{}
type issuerKeysKidPublished struct{}

func (issuerKeysNotFetched) acceptIssuerKeyCache(v issuerKeyCacheVisitor)      { v.notFetched() }
func (issuerKeysFetchedOtherKid) acceptIssuerKeyCache(v issuerKeyCacheVisitor) { v.fetchedOtherKid() }
func (issuerKeysKidCached) acceptIssuerKeyCache(v issuerKeyCacheVisitor)       { v.kidCached() }
func (issuerKeysKidPublished) acceptIssuerKeyCache(v issuerKeyCacheVisitor)    { v.kidPublished() }

// IssuerKeysNotFetched indicates no completed fetch was proven for the
// request's (Life, issuer ObjectID, contiguous same-jwks_url epoch) across
// the full unambiguous snapshot window.
func IssuerKeysNotFetched() IssuerKeyCacheState {
	return IssuerKeyCacheState{v: issuerKeysNotFetched{}}
}

// IssuerKeysFetchedOtherKid indicates the issuer's JWKS was fetched in the
// current epoch, but the request's kid was not previously verified as OK.
func IssuerKeysFetchedOtherKid() IssuerKeyCacheState {
	return IssuerKeyCacheState{v: issuerKeysFetchedOtherKid{}}
}

// IssuerKeysKidCached indicates the request's kid was verified as OK earlier
// in the current epoch, with no later OK proving it remained published.
func IssuerKeysKidCached() IssuerKeyCacheState {
	return IssuerKeyCacheState{v: issuerKeysKidCached{}}
}

// IssuerKeysKidPublished indicates the request's kid was verified as OK both
// before and after the request in the current epoch, proving it was not
// rotated out of the IdP's published JWKS.
func IssuerKeysKidPublished() IssuerKeyCacheState {
	return IssuerKeyCacheState{v: issuerKeysKidPublished{}}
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
	IssuerKeyCache opt.Val[IssuerKeyCacheState]
}

// DenialBasis identifies the observed evidence justifying a pre-execution
// PERMISSION_DENIED or UNAUTHENTICATED outcome. Zero value means unverified.
type DenialBasis uint8

const (
	DenialBasisInvalid DenialBasis = iota
	DenialBasisTokenNotLive
	DenialBasisTokenExpired
	DenialBasisTokenRotated
	DenialBasisKeyUnknown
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
