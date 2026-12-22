// Package authz holds the passive domain types and contracts for
// authentication and authorization. It imports no live-server package so
// catalog and test harness packages may reference these types without reaching
// forbidden live-server components.
//
// # Invariants
//
//   - Zero values of Scope, Credential, Principal, RoleName, TokenName, and
//     IssuerName represent missing or invalid values and fail closed in every
//     authorization check.
//   - RoleName, TokenName, and IssuerName implement dberr.Named. Their s
//     fields are unexported and populated only by ParseRoleName,
//     ParseTokenName, ParseIssuerName, or the built-in role constructors, all
//     satisfying types.CheckName.
//   - TokenDigest holds an unexported [32]byte digest and exposes no String or
//     GoString method.
//   - Principal keeps all fields unexported, clones its role slice on
//     construction and read, and represents static-token vs JWT credentials as
//     a sealed union so the two cannot coexist.
package authz

import (
	"cmp"
	"crypto/sha256"
	"errors"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// TokenGeneration is a monotonic version number bumped whenever a static
// token or token issuer is altered or recreated.
type TokenGeneration uint64

// RoleName is a validated role identifier.
type RoleName struct{ s string }

// ParseRoleName validates s with types.CheckName and returns a RoleName.
func ParseRoleName(s string) (RoleName, error) {
	if err := types.CheckName("role", s); err != nil {
		return RoleName{}, err
	}
	return RoleName{s: s}, nil
}

// String returns the role name.
func (r RoleName) String() string { return r.s }

// IdentName returns the validated role name for errors and logs.
func (r RoleName) IdentName() string { return r.s }

// RoleAdmin returns the built-in admin role name.
func RoleAdmin() RoleName { return RoleName{s: "admin"} }

// RoleReadAll returns the built-in read_all role name.
func RoleReadAll() RoleName { return RoleName{s: "read_all"} }

// RoleMonitor returns the built-in monitor role name.
func RoleMonitor() RoleName { return RoleName{s: "monitor"} }

// IsBuiltin reports whether r names a built-in role.
func (r RoleName) IsBuiltin() bool {
	return r == RoleAdmin() || r == RoleReadAll() || r == RoleMonitor()
}

// TokenName is a validated static token identifier.
type TokenName struct{ s string }

// ParseTokenName validates s with types.CheckName and returns a TokenName.
func ParseTokenName(s string) (TokenName, error) {
	if err := types.CheckName("token", s); err != nil {
		return TokenName{}, err
	}
	return TokenName{s: s}, nil
}

// String returns the token name.
func (t TokenName) String() string { return t.s }

// IdentName returns the validated token name for errors and logs.
func (t TokenName) IdentName() string { return t.s }

// IsReservedAdmin reports whether t is the reserved initial admin token name.
func (t TokenName) IsReservedAdmin() bool { return t.s == "admin" }

// IssuerName is a validated token issuer identifier.
type IssuerName struct{ s string }

// ParseIssuerName validates s with types.CheckName and returns an IssuerName.
func ParseIssuerName(s string) (IssuerName, error) {
	if err := types.CheckName("token issuer", s); err != nil {
		return IssuerName{}, err
	}
	return IssuerName{s: s}, nil
}

// String returns the token issuer name.
func (i IssuerName) String() string { return i.s }

// IdentName returns the validated token issuer name for errors and logs.
func (i IssuerName) IdentName() string { return i.s }

// TokenDigest holds the SHA-256 digest of a static token value. It defines no
// String or GoString method so digest bytes do not leak through formatting.
type TokenDigest struct {
	sum [sha256.Size]byte
}

// NewTokenDigest wraps sum as a TokenDigest.
func NewTokenDigest(sum [sha256.Size]byte) TokenDigest { return TokenDigest{sum: sum} }

// Sum returns a copy of the 32-byte SHA-256 digest.
func (d TokenDigest) Sum() [sha256.Size]byte { return d.sum }

// IsZero reports whether d is the zero digest.
func (d TokenDigest) IsZero() bool { return d == TokenDigest{} }

// Scope is the partition reachability boundary of a principal. The zero Scope
// is invalid and fails closed.
type Scope struct {
	impl scopeKind
}

type scopeKind interface {
	acceptScope(scopeVisitor)
}

type scopeVisitor interface {
	unbound()
	tenant(tenant.Key)
}

type unboundScope struct{}
type tenantScope struct{ key tenant.Key }

func (unboundScope) acceptScope(v scopeVisitor) { v.unbound() }
func (s tenantScope) acceptScope(v scopeVisitor) {
	v.tenant(s.key)
}

// ScopeCases handles every Scope variant.
//
//exhaustruct:enforce
type ScopeCases[R any] struct {
	Unbound func() R
	Tenant  func(tenant.Key) R
}

type scopeMatcher[R any] struct {
	cases ScopeCases[R]
	out   R
}

func (m *scopeMatcher[R]) unbound()            { m.out = m.cases.Unbound() }
func (m *scopeMatcher[R]) tenant(k tenant.Key) { m.out = m.cases.Tenant(k) }

// UnboundScope returns a Scope not restricted to a single tenant.
func UnboundScope() Scope { return Scope{impl: unboundScope{}} }

// TenantScope returns a Scope restricted to the single tenant key k. It
// returns the zero Scope if k carries no tenant ID.
func TenantScope(k tenant.Key) Scope {
	if _, ok := k.Get(); !ok {
		return Scope{}
	}
	return Scope{impl: tenantScope{key: k}}
}

// Valid reports whether s is a constructed Scope.
func (s Scope) Valid() bool { return s.impl != nil }

// IsUnbound reports whether s is UnboundScope.
func (s Scope) IsUnbound() bool {
	if s.impl == nil {
		return false
	}
	_, ok := s.impl.(unboundScope)
	return ok
}

// Tenant returns the bound tenant key, or false when s is unbound or invalid.
func (s Scope) Tenant() (tenant.Key, bool) {
	if s.impl == nil {
		return tenant.Key{}, false
	}
	ts, ok := s.impl.(tenantScope)
	if !ok {
		return tenant.Key{}, false
	}
	return ts.key, true
}

// Match dispatches exhaustively over s. Calling Match on a zero Scope panics.
func (s Scope) Match[R any](cases ScopeCases[R]) R {
	m := &scopeMatcher[R]{cases: cases}
	s.impl.acceptScope(m)
	return m.out
}

// Credential identifies a static token or JWT credential as a sealed value.
// The zero Credential is invalid.
type Credential struct {
	impl credentialKind
}

type credentialKind interface {
	acceptCredential(credentialVisitor)
}

type credentialVisitor interface {
	staticToken(StaticTokenCredential)
	jwt(JWTCredential)
}

// StaticTokenCredential identifies an authenticated static token.
type StaticTokenCredential struct {
	Name       TokenName
	Generation TokenGeneration
}

// JWTCredential identifies an authenticated external JWT.
type JWTCredential struct {
	Issuer  IssuerName
	Subject string
}

func (c StaticTokenCredential) acceptCredential(v credentialVisitor) { v.staticToken(c) }
func (c JWTCredential) acceptCredential(v credentialVisitor)         { v.jwt(c) }

// CredentialCases handles every Credential variant.
//
//exhaustruct:enforce
type CredentialCases[R any] struct {
	StaticToken func(StaticTokenCredential) R
	JWT         func(JWTCredential) R
}

type credentialMatcher[R any] struct {
	cases CredentialCases[R]
	out   R
}

func (m *credentialMatcher[R]) staticToken(c StaticTokenCredential) { m.out = m.cases.StaticToken(c) }
func (m *credentialMatcher[R]) jwt(c JWTCredential)                 { m.out = m.cases.JWT(c) }

// NewStaticTokenCredential builds a Credential for a static token.
func NewStaticTokenCredential(name TokenName, gen TokenGeneration) (Credential, error) {
	if name == (TokenName{}) {
		return Credential{}, errors.New("static token credential requires a token name")
	}
	return Credential{impl: StaticTokenCredential{Name: name, Generation: gen}}, nil
}

// NewJWTCredential builds a Credential for a JWT issuer and subject.
func NewJWTCredential(issuer IssuerName, subject string) (Credential, error) {
	if issuer == (IssuerName{}) || subject == "" {
		return Credential{}, errors.New("JWT credential requires an issuer name and non-empty subject")
	}
	return Credential{impl: JWTCredential{Issuer: issuer, Subject: subject}}, nil
}

// Valid reports whether c holds a constructed credential variant.
func (c Credential) Valid() bool { return c.impl != nil }

// Match dispatches exhaustively over c. Calling Match on a zero Credential panics.
func (c Credential) Match[R any](cases CredentialCases[R]) R {
	m := &credentialMatcher[R]{cases: cases}
	c.impl.acceptCredential(m)
	return m.out
}

// PrincipalSpec carries the validated inputs to construct a Principal.
// Leaving Credential as opt.None constructs an unauthenticated unbound
// principal; TenantScope requires a concrete Credential.
type PrincipalSpec struct {
	Credential opt.Val[Credential]
	Scope      Scope
	Roles      []RoleName
	ExpiresAt  opt.Val[time.Time]
}

// Principal represents an authenticated or unauthenticated caller. Its zero
// value is invalid and fails every authorization check.
type Principal struct {
	valid     bool
	cred      opt.Val[Credential]
	scope     Scope
	roles     []RoleName
	expiresAt opt.Val[time.Time]
}

// NewPrincipal validates spec and constructs an immutable Principal.
func NewPrincipal(spec PrincipalSpec) (Principal, error) {
	if !spec.Scope.Valid() {
		return Principal{}, errors.New("principal requires a valid scope")
	}
	if len(spec.Roles) == 0 {
		return Principal{}, errors.New("principal requires at least one role")
	}
	roles := slices.Clone(spec.Roles)
	for _, r := range roles {
		if r == (RoleName{}) {
			return Principal{}, errors.New("principal role name must not be empty")
		}
	}
	slices.SortFunc(roles, func(a, b RoleName) int { return cmp.Compare(a.s, b.s) })
	roles = slices.Compact(roles)
	if cred, ok := spec.Credential.Get(); ok {
		if !cred.Valid() {
			return Principal{}, errors.New("principal credential is invalid")
		}
	} else if !spec.Scope.IsUnbound() {
		return Principal{}, errors.New("principal without credential must use unbound scope")
	}
	return Principal{
		valid:     true,
		cred:      spec.Credential,
		scope:     spec.Scope,
		roles:     roles,
		expiresAt: spec.ExpiresAt,
	}, nil
}

// Valid reports whether p was constructed by NewPrincipal.
func (p Principal) Valid() bool { return p.valid }

// IsLoopback reports whether p carries no token or JWT credential.
func (p Principal) IsLoopback() bool { return p.valid && !p.cred.IsSome() }

// Scope returns the partition scope of p, or the zero Scope when invalid.
func (p Principal) Scope() Scope { return p.scope }

// Credential returns the credential of p, or None for a loopback/invalid principal.
func (p Principal) Credential() opt.Val[Credential] { return p.cred }

// TokenName returns the static token name when p authenticated with a static token.
func (p Principal) TokenName() opt.Val[TokenName] {
	c, ok := p.cred.Get()
	if !ok {
		return opt.None[TokenName]()
	}
	return c.Match(CredentialCases[opt.Val[TokenName]]{
		StaticToken: func(s StaticTokenCredential) opt.Val[TokenName] { return opt.Some(s.Name) },
		JWT:         func(JWTCredential) opt.Val[TokenName] { return opt.None[TokenName]() },
	})
}

// TokenGeneration returns the static token generation, or 0 for non-static principals.
func (p Principal) TokenGeneration() TokenGeneration {
	c, ok := p.cred.Get()
	if !ok {
		return 0
	}
	return c.Match(CredentialCases[TokenGeneration]{
		StaticToken: func(s StaticTokenCredential) TokenGeneration { return s.Generation },
		JWT:         func(JWTCredential) TokenGeneration { return 0 },
	})
}

// IssuerName returns the token issuer name when p authenticated with a JWT.
func (p Principal) IssuerName() opt.Val[IssuerName] {
	c, ok := p.cred.Get()
	if !ok {
		return opt.None[IssuerName]()
	}
	return c.Match(CredentialCases[opt.Val[IssuerName]]{
		StaticToken: func(StaticTokenCredential) opt.Val[IssuerName] { return opt.None[IssuerName]() },
		JWT:         func(j JWTCredential) opt.Val[IssuerName] { return opt.Some(j.Issuer) },
	})
}

// Subject returns the JWT sub claim when p authenticated with a JWT.
func (p Principal) Subject() opt.Val[string] {
	c, ok := p.cred.Get()
	if !ok {
		return opt.None[string]()
	}
	return c.Match(CredentialCases[opt.Val[string]]{
		StaticToken: func(StaticTokenCredential) opt.Val[string] { return opt.None[string]() },
		JWT:         func(j JWTCredential) opt.Val[string] { return opt.Some(j.Subject) },
	})
}

// Roles returns a clone of the resolved roles held by p.
func (p Principal) Roles() []RoleName { return slices.Clone(p.roles) }

// HasRole reports whether p holds role r.
func (p Principal) HasRole(r RoleName) bool { return p.valid && slices.Contains(p.roles, r) }

// ExpiresAt returns the credential expiration timestamp, if any.
func (p Principal) ExpiresAt() opt.Val[time.Time] { return p.expiresAt }

// Expired reports whether p is past its expiration time at now.
func (p Principal) Expired(now time.Time) bool {
	exp, ok := p.expiresAt.Get()
	return ok && !now.Before(exp)
}

// TokenEntry is the catalog record of a registered static token.
type TokenEntry struct {
	Name       TokenName
	Role       RoleName
	Digest     TokenDigest
	Generation TokenGeneration
	CreatedAt  time.Time
	ExpiresAt  opt.Val[time.Time]
	LastUsedAt opt.Val[time.Time]
}

// TargetKind identifies the object kind of a required privilege.
type TargetKind uint8

const (
	TargetUnspecified TargetKind = iota
	TargetInstance
	TargetSchema
	TargetTenantType
	TargetTable
	TargetStream
	TargetQueue
	TargetConsumer
	TargetSchedule
	TargetSystemView
)

// Privilege identifies one authorization privilege.
type Privilege uint8

const (
	PrivUnspecified Privilege = iota
	PrivCreateSchema
	PrivCreate
	PrivAlter
	PrivDrop
	PrivAll
	PrivAnyTenant
	PrivCrossTenantSelect
	PrivFence
	PrivPurge
	PrivSelect
	PrivInsert
	PrivUpdate
	PrivDelete
	PrivTruncate
	PrivJob
	PrivEmit
	PrivEmitAsync
	PrivSubscribe
	PrivConsume
	PrivSeek
	PrivRedrive
	PrivPause
	PrivTrigger
)

// RequiredPrivilege describes a single privilege check.
type RequiredPrivilege struct {
	Privilege  Privilege
	Target     TargetKind
	Schema     opt.Val[string]
	Object     opt.Val[string]
	TenantType opt.Val[ids.TenantTypeID]
	Tenant     opt.Val[tenant.Key]
}

// SystemViewCategory classifies a system view for authorization.
type SystemViewCategory uint8

const (
	CategoryUnspecified SystemViewCategory = iota
	Category1A
	Category1B
	Category2
	Category3A
	Category3B
	Category4
)

// SysviewMode identifies the execution mode of a system view query.
type SysviewMode uint8

const (
	ModeUnspecified SysviewMode = iota
	ModeTenant
	ModeNoTenant
	ModeCrossTenant
)

// SysviewRequirement describes the access check for reading a system view.
type SysviewRequirement struct {
	View     string
	Category SystemViewCategory
	Mode     SysviewMode
	Tenant   opt.Val[tenant.Key]
}

// Snapshot provides read-only auth catalog lookups at a point in time.
type Snapshot interface {
	AuthEnabled() bool
	LookupTokenByDigest(digest TokenDigest) (TokenEntry, bool)
	LookupTokenByName(name TokenName) (TokenEntry, bool)
	ExpandRoles(direct []RoleName) []RoleName
	HasPrivilege(roles []RoleName, req RequiredPrivilege) bool
}

// CatalogObserver receives notifications when auth-relevant catalog state commits.
type CatalogObserver interface {
	OnAuthCatalogChanged(version ids.CatalogVersion)
}

// UsageRecorder records static token usage timestamps.
type UsageRecorder interface {
	RecordTokenUse(name TokenName, gen TokenGeneration, at time.Time)
}
