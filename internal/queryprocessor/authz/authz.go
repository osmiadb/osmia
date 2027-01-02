// Package authz holds the passive domain types and contracts for
// authentication and authorization. It imports no live-server package so
// catalog and test harness packages may reference these types without reaching
// forbidden live-server components.
//
// # Invariants
//
//   - Zero values of Scope, Credential, Principal, RoleName, TokenName,
//     IssuerName, IssuerClaim, Audience, ClaimKey, JWKSURL, Subject,
//     AuditSubject, PrivilegeTarget, TargetKind, CatalogObjectIdentity, and
//     SysviewMode represent missing or invalid values and fail closed in every
//     authorization check.
//   - RoleName, TokenName, and IssuerName implement dberr.Named. Their s
//     fields are unexported and populated only by ParseRoleName,
//     ParseTokenName, ParseIssuerName, or the built-in role constructors, all
//     satisfying types.CheckName.
//   - TokenDigest holds an unexported [32]byte digest and defines redacted
//     String and GoString methods. Subject holds an unexported
//     unique.Handle[string] for a validated sub string and defines redacted
//     String and GoString methods, so its bytes do not leak even when nested
//     inside formatted values such as opt.Val, IssuerEntry, Credential, or
//     Principal.
//     Subject.ForAudit produces AuditSubject (implementing dberr.Named) solely
//     for audit events and is restricted by msgcheck to internal/queryprocessor.
//   - Static tokens and external JWT issuers are identified by their catalog
//     ids.ObjectID plus their distinct TokenGeneration or IssuerGeneration,
//     never by name alone.
//   - Principal keeps all fields unexported, holds only direct roles (which
//     authorization checks expand against the live Snapshot), clones its role
//     slice on construction and read, and represents static-token vs JWT
//     credentials as a sealed union so the two cannot coexist.
//   - RequiredPrivilege carries a sealed PrivilegeTarget so target-specific
//     fields cannot be omitted or combined across target kinds.
//   - Named-object and system-view PrivilegeTarget constructors accept only
//     non-zero types.ValidName values passing types.CheckName.
//   - LinkPath carries only validated dot-separated identifier segments (never
//     row or parameter data).
package authz

import (
	"cmp"
	"crypto/sha256"
	"errors"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// TokenGeneration counts alterations of one static token ID. A dropped and
// recreated static token receives a new ID starting at generation 1. External
// JWT issuers use IssuerGeneration.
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

// TokenDigest holds the SHA-256 digest of a static token value. Its String
// and GoString methods return a fixed redacted marker so digest bytes do not
// leak through formatting.
type TokenDigest struct {
	sum [sha256.Size]byte
}

// NewTokenDigest wraps sum as a TokenDigest.
func NewTokenDigest(sum [sha256.Size]byte) TokenDigest { return TokenDigest{sum: sum} }

// Sum returns a copy of the 32-byte SHA-256 digest.
func (d TokenDigest) Sum() [sha256.Size]byte { return d.sum }

// IsZero reports whether d is the zero digest.
func (d TokenDigest) IsZero() bool { return d == TokenDigest{} }

const redacted = "[redacted]"

// String returns a fixed redacted text, never the digest bytes.
func (TokenDigest) String() string { return redacted }

// GoString returns a fixed redacted text, never the digest bytes.
func (TokenDigest) GoString() string { return redacted }

// Scope is the partition reachability boundary of a principal. The zero Scope
// is invalid and fails closed.
type Scope struct {
	impl scopeKind
}

//sumtype:decl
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

//sumtype:decl
type credentialKind interface {
	acceptCredential(credentialVisitor)
}

type credentialVisitor interface {
	staticToken(StaticTokenCredential)
	jwt(JWTCredential)
}

// StaticTokenCredential identifies an authenticated static token.
type StaticTokenCredential struct {
	ID         ids.ObjectID
	Name       TokenName
	Generation TokenGeneration
}

// JWTCredential identifies an authenticated external JWT.
type JWTCredential struct {
	IssuerID         ids.ObjectID
	Issuer           IssuerName
	IssuerGeneration IssuerGeneration
	Subject          Subject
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
func NewStaticTokenCredential(id ids.ObjectID, name TokenName, gen TokenGeneration) (Credential, error) {
	if id == 0 || name == (TokenName{}) || gen == 0 {
		return Credential{}, errors.New("static token credential requires a token ID, name, and generation")
	}
	return Credential{impl: StaticTokenCredential{ID: id, Name: name, Generation: gen}}, nil
}

// NewJWTCredential builds a Credential for an external JWT issuer and subject.
func NewJWTCredential(issuerID ids.ObjectID, issuer IssuerName, gen IssuerGeneration, subject Subject) (Credential, error) {
	if issuerID == 0 || issuer == (IssuerName{}) || gen == 0 || subject.IsZero() {
		return Credential{}, errors.New("JWT credential requires an issuer ID, issuer name, issuer generation, and non-empty subject")
	}
	return Credential{impl: JWTCredential{
		IssuerID:         issuerID,
		Issuer:           issuer,
		IssuerGeneration: gen,
		Subject:          subject,
	}}, nil
}

// FenceCaller converts c into a validated keyspace.FenceCaller for tenant
// fence persistence. A zero Credential returns an error.
func (c Credential) FenceCaller() (keyspace.FenceCaller, error) {
	if !c.Valid() {
		return keyspace.FenceCaller{}, errors.New("credential is invalid")
	}
	type callerResult struct {
		caller keyspace.FenceCaller
		err    error
	}
	r := c.Match(CredentialCases[callerResult]{
		StaticToken: func(s StaticTokenCredential) callerResult {
			caller, err := keyspace.NewFenceCaller(opt.Some(s.Name.String()), opt.None[string](), opt.None[string]())
			return callerResult{caller: caller, err: err}
		},
		JWT: func(j JWTCredential) callerResult {
			caller, err := keyspace.NewFenceCaller(opt.None[string](), opt.Some(j.Issuer.String()), opt.Some(j.Subject.CatalogText()))
			return callerResult{caller: caller, err: err}
		},
	})
	return r.caller, r.err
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

// TokenID returns the static token ID when p authenticated with a static token.
func (p Principal) TokenID() opt.Val[ids.ObjectID] {
	c, ok := p.cred.Get()
	if !ok {
		return opt.None[ids.ObjectID]()
	}
	return c.Match(CredentialCases[opt.Val[ids.ObjectID]]{
		StaticToken: func(s StaticTokenCredential) opt.Val[ids.ObjectID] { return opt.Some(s.ID) },
		JWT:         func(JWTCredential) opt.Val[ids.ObjectID] { return opt.None[ids.ObjectID]() },
	})
}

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

// TokenGeneration returns the static token generation when p authenticated with a static token.
func (p Principal) TokenGeneration() opt.Val[TokenGeneration] {
	c, ok := p.cred.Get()
	if !ok {
		return opt.None[TokenGeneration]()
	}
	return c.Match(CredentialCases[opt.Val[TokenGeneration]]{
		StaticToken: func(s StaticTokenCredential) opt.Val[TokenGeneration] { return opt.Some(s.Generation) },
		JWT:         func(JWTCredential) opt.Val[TokenGeneration] { return opt.None[TokenGeneration]() },
	})
}

// IssuerID returns the token issuer catalog ID when p authenticated with a JWT.
func (p Principal) IssuerID() opt.Val[ids.ObjectID] {
	c, ok := p.cred.Get()
	if !ok {
		return opt.None[ids.ObjectID]()
	}
	return c.Match(CredentialCases[opt.Val[ids.ObjectID]]{
		StaticToken: func(StaticTokenCredential) opt.Val[ids.ObjectID] { return opt.None[ids.ObjectID]() },
		JWT:         func(j JWTCredential) opt.Val[ids.ObjectID] { return opt.Some(j.IssuerID) },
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

// IssuerGeneration returns the token issuer generation when p authenticated with a JWT.
func (p Principal) IssuerGeneration() opt.Val[IssuerGeneration] {
	c, ok := p.cred.Get()
	if !ok {
		return opt.None[IssuerGeneration]()
	}
	return c.Match(CredentialCases[opt.Val[IssuerGeneration]]{
		StaticToken: func(StaticTokenCredential) opt.Val[IssuerGeneration] { return opt.None[IssuerGeneration]() },
		JWT:         func(j JWTCredential) opt.Val[IssuerGeneration] { return opt.Some(j.IssuerGeneration) },
	})
}

// Subject returns the validated JWT sub claim when p authenticated with a JWT.
func (p Principal) Subject() opt.Val[Subject] {
	c, ok := p.cred.Get()
	if !ok {
		return opt.None[Subject]()
	}
	return c.Match(CredentialCases[opt.Val[Subject]]{
		StaticToken: func(StaticTokenCredential) opt.Val[Subject] { return opt.None[Subject]() },
		JWT:         func(j JWTCredential) opt.Val[Subject] { return opt.Some(j.Subject) },
	})
}

// Roles returns a clone of the direct roles held by p.
func (p Principal) Roles() []RoleName { return slices.Clone(p.roles) }

// ExpiresAt returns the credential expiration timestamp, if any.
func (p Principal) ExpiresAt() opt.Val[time.Time] { return p.expiresAt }

// Expired reports whether p is past its expiration time at now.
func (p Principal) Expired(now clock.Wall) bool {
	exp, ok := p.expiresAt.Get()
	return ok && !now.Before(clock.WallOf(exp))
}

// TokenEntry is the catalog record of a registered static token.
type TokenEntry struct {
	ID         ids.ObjectID
	Name       TokenName
	Role       RoleName
	Digest     TokenDigest
	Generation TokenGeneration
	CreatedAt  time.Time
	ExpiresAt  opt.Val[time.Time]
	LastUsedAt opt.Val[time.Time]
}

// PrivilegeTarget is the sealed target of a RequiredPrivilege. Its zero value
// is invalid and fails closed.
type PrivilegeTarget struct {
	impl privilegeTargetKind
}

//sumtype:decl
type privilegeTargetKind interface {
	acceptPrivilegeTarget(privilegeTargetVisitor)
}

type privilegeTargetVisitor interface {
	instance()
	schema(types.ValidName)
	tenantType(ids.TenantTypeID)
	table(schema, name types.ValidName)
	stream(schema, name types.ValidName)
	queue(schema, name types.ValidName)
	consumer(schema, name types.ValidName)
	schedule(schema, name types.ValidName)
	event(schema, name types.ValidName)
	systemView(view types.ValidName)
}

type instanceTarget struct{}
type schemaTarget struct{ schema types.ValidName }
type tenantTypeTarget struct{ id ids.TenantTypeID }
type tableTarget struct{ schema, name types.ValidName }
type streamTarget struct{ schema, name types.ValidName }
type queueTarget struct{ schema, name types.ValidName }
type consumerTarget struct{ schema, name types.ValidName }
type scheduleTarget struct{ schema, name types.ValidName }
type eventTarget struct{ schema, name types.ValidName }
type systemViewTarget struct{ view types.ValidName }

func (instanceTarget) acceptPrivilegeTarget(v privilegeTargetVisitor)     { v.instance() }
func (t schemaTarget) acceptPrivilegeTarget(v privilegeTargetVisitor)     { v.schema(t.schema) }
func (t tenantTypeTarget) acceptPrivilegeTarget(v privilegeTargetVisitor) { v.tenantType(t.id) }
func (t tableTarget) acceptPrivilegeTarget(v privilegeTargetVisitor)      { v.table(t.schema, t.name) }
func (t streamTarget) acceptPrivilegeTarget(v privilegeTargetVisitor)     { v.stream(t.schema, t.name) }
func (t queueTarget) acceptPrivilegeTarget(v privilegeTargetVisitor)      { v.queue(t.schema, t.name) }
func (t consumerTarget) acceptPrivilegeTarget(v privilegeTargetVisitor)   { v.consumer(t.schema, t.name) }
func (t scheduleTarget) acceptPrivilegeTarget(v privilegeTargetVisitor)   { v.schedule(t.schema, t.name) }
func (t eventTarget) acceptPrivilegeTarget(v privilegeTargetVisitor)      { v.event(t.schema, t.name) }
func (t systemViewTarget) acceptPrivilegeTarget(v privilegeTargetVisitor) {
	v.systemView(t.view)
}

// PrivilegeTargetCases handles every PrivilegeTarget variant.
//
//exhaustruct:enforce
type PrivilegeTargetCases[R any] struct {
	Instance   func() R
	Schema     func(schema types.ValidName) R
	TenantType func(ids.TenantTypeID) R
	Table      func(schema, name types.ValidName) R
	Stream     func(schema, name types.ValidName) R
	Queue      func(schema, name types.ValidName) R
	Consumer   func(schema, name types.ValidName) R
	Schedule   func(schema, name types.ValidName) R
	Event      func(schema, name types.ValidName) R
	SystemView func(view types.ValidName) R
}

type privilegeTargetMatcher[R any] struct {
	cases PrivilegeTargetCases[R]
	out   R
}

func (m *privilegeTargetMatcher[R]) instance()                      { m.out = m.cases.Instance() }
func (m *privilegeTargetMatcher[R]) schema(s types.ValidName)       { m.out = m.cases.Schema(s) }
func (m *privilegeTargetMatcher[R]) tenantType(id ids.TenantTypeID) { m.out = m.cases.TenantType(id) }
func (m *privilegeTargetMatcher[R]) table(s, n types.ValidName)     { m.out = m.cases.Table(s, n) }
func (m *privilegeTargetMatcher[R]) stream(s, n types.ValidName)    { m.out = m.cases.Stream(s, n) }
func (m *privilegeTargetMatcher[R]) queue(s, n types.ValidName)     { m.out = m.cases.Queue(s, n) }
func (m *privilegeTargetMatcher[R]) consumer(s, n types.ValidName)  { m.out = m.cases.Consumer(s, n) }
func (m *privilegeTargetMatcher[R]) schedule(s, n types.ValidName)  { m.out = m.cases.Schedule(s, n) }
func (m *privilegeTargetMatcher[R]) event(s, n types.ValidName)     { m.out = m.cases.Event(s, n) }
func (m *privilegeTargetMatcher[R]) systemView(v types.ValidName)   { m.out = m.cases.SystemView(v) }

func validObjectName(kind dberr.ConstMsg, name types.ValidName) bool {
	return name != (types.ValidName{}) && types.CheckName(kind, name.String()) == nil
}

func validSchemaObject(schema types.ValidName, kind dberr.ConstMsg, name types.ValidName) bool {
	return validObjectName("schema", schema) && validObjectName(kind, name)
}

// InstanceTarget returns the instance-wide PrivilegeTarget.
func InstanceTarget() PrivilegeTarget { return PrivilegeTarget{impl: instanceTarget{}} }

// SchemaTarget returns a PrivilegeTarget for schema, or the zero value if
// schema is zero or not a valid object name.
func SchemaTarget(schema types.ValidName) PrivilegeTarget {
	if !validObjectName("schema", schema) {
		return PrivilegeTarget{}
	}
	return PrivilegeTarget{impl: schemaTarget{schema: schema}}
}

// TenantTypeTarget returns a PrivilegeTarget for tenant type id, or the zero
// value if id is zero.
func TenantTypeTarget(id ids.TenantTypeID) PrivilegeTarget {
	if id == 0 {
		return PrivilegeTarget{}
	}
	return PrivilegeTarget{impl: tenantTypeTarget{id: id}}
}

// TableTarget returns a PrivilegeTarget for schema.name, or the zero value if
// either name is zero or invalid.
func TableTarget(schema, name types.ValidName) PrivilegeTarget {
	if !validSchemaObject(schema, "table", name) {
		return PrivilegeTarget{}
	}
	return PrivilegeTarget{impl: tableTarget{schema: schema, name: name}}
}

// StreamTarget returns a PrivilegeTarget for schema.name, or the zero value if
// either name is zero or invalid.
func StreamTarget(schema, name types.ValidName) PrivilegeTarget {
	if !validSchemaObject(schema, "stream", name) {
		return PrivilegeTarget{}
	}
	return PrivilegeTarget{impl: streamTarget{schema: schema, name: name}}
}

// QueueTarget returns a PrivilegeTarget for schema.name, or the zero value if
// either name is zero or invalid.
func QueueTarget(schema, name types.ValidName) PrivilegeTarget {
	if !validSchemaObject(schema, "queue", name) {
		return PrivilegeTarget{}
	}
	return PrivilegeTarget{impl: queueTarget{schema: schema, name: name}}
}

// ConsumerTarget returns a PrivilegeTarget for schema.name, or the zero value
// if either name is zero or invalid.
func ConsumerTarget(schema, name types.ValidName) PrivilegeTarget {
	if !validSchemaObject(schema, "consumer", name) {
		return PrivilegeTarget{}
	}
	return PrivilegeTarget{impl: consumerTarget{schema: schema, name: name}}
}

// ScheduleTarget returns a PrivilegeTarget for schema.name, or the zero value
// if either name is zero or invalid.
func ScheduleTarget(schema, name types.ValidName) PrivilegeTarget {
	if !validSchemaObject(schema, "schedule", name) {
		return PrivilegeTarget{}
	}
	return PrivilegeTarget{impl: scheduleTarget{schema: schema, name: name}}
}

// EventTarget returns a PrivilegeTarget for schema.name, or the zero value if
// either name is zero or invalid.
func EventTarget(schema, name types.ValidName) PrivilegeTarget {
	if !validSchemaObject(schema, "event", name) {
		return PrivilegeTarget{}
	}
	return PrivilegeTarget{impl: eventTarget{schema: schema, name: name}}
}

// SystemViewTarget returns a PrivilegeTarget for the system view named view,
// or the zero value if view is zero or not a valid object name.
func SystemViewTarget(view types.ValidName) PrivilegeTarget {
	if !validObjectName("system view", view) {
		return PrivilegeTarget{}
	}
	return PrivilegeTarget{impl: systemViewTarget{view: view}}
}

// Valid reports whether t is a constructed PrivilegeTarget.
func (t PrivilegeTarget) Valid() bool { return t.impl != nil }

// Match dispatches exhaustively over t. Calling Match on a zero PrivilegeTarget panics.
func (t PrivilegeTarget) Match[R any](cases PrivilegeTargetCases[R]) R {
	m := &privilegeTargetMatcher[R]{cases: cases}
	t.impl.acceptPrivilegeTarget(m)
	return m.out
}

// Privilege identifies one authorization privilege.
type Privilege uint8

const (
	PrivUnspecified       Privilege = 0
	PrivCreateSchema      Privilege = 1
	PrivCreate            Privilege = 2
	PrivAlter             Privilege = 3
	PrivDrop              Privilege = 4
	PrivAll               Privilege = 5
	PrivAnyTenant         Privilege = 6
	PrivCrossTenantSelect Privilege = 7
	PrivFence             Privilege = 8
	PrivPurge             Privilege = 9
	PrivSelect            Privilege = 10
	PrivInsert            Privilege = 11
	PrivUpdate            Privilege = 12
	PrivDelete            Privilege = 13
	PrivTruncate          Privilege = 14
	PrivJob               Privilege = 15
	PrivEmit              Privilege = 16
	PrivEmitAsync         Privilege = 17
	PrivSubscribe         Privilege = 18
	PrivConsume           Privilege = 19
	// 20 is unused; persisted records reserve it.
	PrivRedrive Privilege = 21
	PrivPause   Privilege = 22
	PrivTrigger Privilege = 23
)

// Valid reports whether p is a defined privilege constant.
func (p Privilege) Valid() bool {
	switch p {
	case PrivUnspecified:
		return false
	case PrivCreateSchema, PrivCreate, PrivAlter, PrivDrop, PrivAll,
		PrivAnyTenant, PrivCrossTenantSelect, PrivFence, PrivPurge,
		PrivSelect, PrivInsert, PrivUpdate, PrivDelete, PrivTruncate,
		PrivJob, PrivEmit, PrivEmitAsync, PrivSubscribe, PrivConsume,
		PrivRedrive, PrivPause, PrivTrigger:
		return true
	default:
		return false
	}
}

// String returns the canonical SQL name of p, or "" if invalid.
func (p Privilege) String() string {
	if !p.Valid() {
		return ""
	}
	return p.Msg().String()
}

// Msg returns the canonical SQL name of p as a safe dberr.Msg.
func (p Privilege) Msg() dberr.Msg {
	switch p {
	case PrivCreateSchema:
		return dberr.Const("CREATE SCHEMA")
	case PrivCreate:
		return dberr.Const("CREATE")
	case PrivAlter:
		return dberr.Const("ALTER")
	case PrivDrop:
		return dberr.Const("DROP")
	case PrivAll:
		return dberr.Const("ALL")
	case PrivAnyTenant:
		return dberr.Const("ANY TENANT")
	case PrivCrossTenantSelect:
		return dberr.Const("CROSS TENANT SELECT")
	case PrivFence:
		return dberr.Const("FENCE")
	case PrivPurge:
		return dberr.Const("PURGE")
	case PrivSelect:
		return dberr.Const("SELECT")
	case PrivInsert:
		return dberr.Const("INSERT")
	case PrivUpdate:
		return dberr.Const("UPDATE")
	case PrivDelete:
		return dberr.Const("DELETE")
	case PrivTruncate:
		return dberr.Const("TRUNCATE")
	case PrivJob:
		return dberr.Const("JOB")
	case PrivEmit:
		return dberr.Const("EMIT")
	case PrivEmitAsync:
		return dberr.Const("EMIT ASYNC")
	case PrivSubscribe:
		return dberr.Const("SUBSCRIBE")
	case PrivConsume:
		return dberr.Const("CONSUME")
	case PrivRedrive:
		return dberr.Const("REDRIVE")
	case PrivPause:
		return dberr.Const("PAUSE")
	case PrivTrigger:
		return dberr.Const("TRIGGER")
	case PrivUnspecified:
	}
	return dberr.Const("UNKNOWN")
}

// TargetMsg formats t as a client-safe description for permission errors.
func (t PrivilegeTarget) TargetMsg() dberr.Msg {
	if !t.Valid() {
		return dberr.Const("unknown target")
	}
	obj := func(kind dberr.ConstMsg) func(s, n types.ValidName) dberr.Msg {
		return func(s, n types.ValidName) dberr.Msg {
			return dberr.Sprintf("%s %s", dberr.Const(kind), dberr.Qualified(dberr.IdentOf(s), dberr.IdentOf(n)))
		}
	}
	return t.Match(PrivilegeTargetCases[dberr.Msg]{
		Instance: func() dberr.Msg { return dberr.Const("instance") },
		Schema: func(s types.ValidName) dberr.Msg {
			return dberr.Sprintf("schema %s", dberr.IdentOf(s))
		},
		TenantType: func(id ids.TenantTypeID) dberr.Msg {
			return dberr.Sprintf("tenant type %d", id)
		},
		Table:    obj("table"),
		Stream:   obj("stream"),
		Queue:    obj("queue"),
		Consumer: obj("consumer"),
		Schedule: obj("schedule"),
		Event:    obj("event"),
		SystemView: func(v types.ValidName) dberr.Msg {
			return dberr.Sprintf("system view system.%s", dberr.IdentOf(v))
		},
	})
}

// LinkPath is a validated dot-separated LINK traversal path (such as "c.p.g")
// built from audited dberr.Ident segments for PERMISSION_DENIED messages.
type LinkPath struct{ ident dberr.Ident }

// NewLinkPath constructs a LinkPath from validated identifier segments.
func NewLinkPath(parts ...dberr.Ident) (LinkPath, error) {
	if len(parts) == 0 {
		return LinkPath{}, errors.New("link path requires at least one segment")
	}
	if parts[0].String() == "" {
		return LinkPath{}, errors.New("link path segment must not be empty")
	}
	out := parts[0]
	for _, part := range parts[1:] {
		if part.String() == "" {
			return LinkPath{}, errors.New("link path segment must not be empty")
		}
		out = dberr.Qualified(out, part)
	}
	return LinkPath{ident: out}, nil
}

// Valid reports whether p holds a non-empty validated link path.
func (p LinkPath) Valid() bool { return p.ident.String() != "" }

// String returns the dot-separated link path.
func (p LinkPath) String() string { return p.ident.String() }

// Ident returns the validated dberr.Ident for errors and logs.
func (p LinkPath) Ident() dberr.Ident { return p.ident }

// RequiredPrivilege describes a single privilege check. LinkPath carries
// optional error-reporting context for LINK traversals and is ignored during
// Snapshot.HasPrivilege grant matching.
type RequiredPrivilege struct {
	Privilege Privilege
	Target    PrivilegeTarget
	Tenant    opt.Val[tenant.Key]
	LinkPath  opt.Val[LinkPath]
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

// SysviewMode is the sealed execution mode of a system view query.
// The zero SysviewMode is invalid and fails closed.
type SysviewMode struct {
	impl sysviewModeKind
}

//sumtype:decl
type sysviewModeKind interface {
	acceptSysviewMode(sysviewModeVisitor)
}

type sysviewModeVisitor interface {
	tenant(tenant.Key)
	noTenant()
	crossTenant()
}

type sysviewTenantMode struct{ key tenant.Key }
type sysviewNoTenantMode struct{}
type sysviewCrossTenantMode struct{}

func (m sysviewTenantMode) acceptSysviewMode(v sysviewModeVisitor)    { v.tenant(m.key) }
func (sysviewNoTenantMode) acceptSysviewMode(v sysviewModeVisitor)    { v.noTenant() }
func (sysviewCrossTenantMode) acceptSysviewMode(v sysviewModeVisitor) { v.crossTenant() }

// SysviewModeCases handles every SysviewMode variant.
//
//exhaustruct:enforce
type SysviewModeCases[R any] struct {
	Tenant      func(tenant.Key) R
	NoTenant    func() R
	CrossTenant func() R
}

type sysviewModeMatcher[R any] struct {
	cases SysviewModeCases[R]
	out   R
}

func (m *sysviewModeMatcher[R]) tenant(k tenant.Key) { m.out = m.cases.Tenant(k) }
func (m *sysviewModeMatcher[R]) noTenant()           { m.out = m.cases.NoTenant() }
func (m *sysviewModeMatcher[R]) crossTenant()        { m.out = m.cases.CrossTenant() }

// SysviewTenantMode returns a Mode 1 system view mode bound to tenant k.
// It returns the zero SysviewMode if k carries no tenant ID.
func SysviewTenantMode(k tenant.Key) SysviewMode {
	if _, ok := k.Get(); !ok {
		return SysviewMode{}
	}
	return SysviewMode{impl: sysviewTenantMode{key: k}}
}

// SysviewNoTenantMode returns the Mode 2 (no-tenant) system view mode.
func SysviewNoTenantMode() SysviewMode { return SysviewMode{impl: sysviewNoTenantMode{}} }

// SysviewCrossTenantMode returns the Mode 3 (CROSS TENANT) system view mode.
func SysviewCrossTenantMode() SysviewMode { return SysviewMode{impl: sysviewCrossTenantMode{}} }

// Valid reports whether m is a constructed SysviewMode.
func (m SysviewMode) Valid() bool { return m.impl != nil }

// Match dispatches exhaustively over m. Calling Match on a zero SysviewMode panics.
func (m SysviewMode) Match[R any](cases SysviewModeCases[R]) R {
	mt := &sysviewModeMatcher[R]{cases: cases}
	m.impl.acceptSysviewMode(mt)
	return mt.out
}

// SysviewRequirement describes the access check for reading a system view.
type SysviewRequirement struct {
	View     types.ValidName
	Category SystemViewCategory
	Mode     SysviewMode
}

// TargetKind identifies the kind of a schema-scoped catalog object recorded in
// a Snapshot for object-ID privilege lookups.
type TargetKind uint8

const (
	TargetKindUnspecified TargetKind = iota
	TargetKindTable
	TargetKindStream
	TargetKindQueue
	TargetKindConsumer
	TargetKindSchedule
	TargetKindEvent
)

// Valid reports whether k is a defined schema-scoped object target kind.
func (k TargetKind) Valid() bool {
	return k >= TargetKindTable && k <= TargetKindEvent
}

// Target returns the PrivilegeTarget for schema.name with kind k, or the zero
// PrivilegeTarget when k, schema, or name is invalid.
func (k TargetKind) Target(schema, name types.ValidName) PrivilegeTarget {
	switch k {
	case TargetKindTable:
		return TableTarget(schema, name)
	case TargetKindStream:
		return StreamTarget(schema, name)
	case TargetKindQueue:
		return QueueTarget(schema, name)
	case TargetKindConsumer:
		return ConsumerTarget(schema, name)
	case TargetKindSchedule:
		return ScheduleTarget(schema, name)
	case TargetKindEvent:
		return EventTarget(schema, name)
	case TargetKindUnspecified:
	}
	return PrivilegeTarget{}
}

// CatalogObjectIdentity identifies a surviving schema-scoped catalog object
// within an auth Snapshot.
type CatalogObjectIdentity struct {
	SchemaID ids.ObjectID
	Schema   types.ValidName
	Name     types.ValidName
	Kind     TargetKind
}

// PrivilegeTarget converts id into its corresponding PrivilegeTarget, or
// returns the zero PrivilegeTarget when SchemaID, Kind, Schema, or Name is
// invalid.
func (id CatalogObjectIdentity) PrivilegeTarget() PrivilegeTarget {
	if id.SchemaID == 0 {
		return PrivilegeTarget{}
	}
	return id.Kind.Target(id.Schema, id.Name)
}

// Snapshot provides read-only auth catalog lookups at a point in time.
type Snapshot interface {
	AuthEnabled() bool
	LookupTokenByDigest(digest TokenDigest) (TokenEntry, bool)
	TokenByID(id ids.ObjectID) (TokenEntry, bool)
	IssuerByID(id ids.ObjectID) (IssuerEntry, bool)
	IssuersByClaim(iss string) []IssuerEntry
	Issuers() []IssuerEntry
	ExpandRoles(direct []RoleName) []RoleName
	// HasPrivilege reports whether the effective roles hold req.
	// Callers pass the role slice already expanded by ExpandRoles.
	HasPrivilege(roles []RoleName, req RequiredPrivilege) bool
	// SchemaTargetByID returns the PrivilegeTarget for namespace id if it
	// exists in this snapshot.
	SchemaTargetByID(id ids.ObjectID) (PrivilegeTarget, bool)
	// ObjectIdentityByID returns the current schema, name, and kind of catalog
	// object id if it exists in this snapshot.
	ObjectIdentityByID(id ids.ObjectID) (CatalogObjectIdentity, bool)
}

// CatalogObserver receives notifications when auth-relevant catalog state commits.
type CatalogObserver interface {
	OnCatalogApplied(snap Snapshot, ver ids.CatalogVersion, now clock.Wall)
}

// UsageRecorder records static token usage timestamps.
//
// Implementations may enforce a monotonic catalogVersion prune watermark;
// callers must call RecordTokenUse(id, at) only for tokens obtained from a
// snapshot whose version has already passed Prune(ver, ...), such as the
// snapshot delivered to CatalogObserver.OnCatalogApplied.
type UsageRecorder interface {
	RecordTokenUse(id ids.ObjectID, at time.Time)
}
