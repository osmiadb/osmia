package bind

import (
	"cmp"
	"fmt"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/ddlsettings"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// CreateRole is a bound CREATE ROLE statement.
type CreateRole struct {
	Role        authz.RoleName
	IfNotExists bool
}

// DropRole is a bound DROP ROLE statement.
type DropRole struct {
	Role     authz.RoleName
	IfExists bool
}

// GrantRole is a bound GRANT <role> TO <role> statement.
type GrantRole struct {
	Member authz.RoleName
	To     authz.RoleName
}

// RevokeRole is a bound REVOKE <role> FROM <role> statement.
type RevokeRole struct {
	Member authz.RoleName
	From   authz.RoleName
}

// GrantPrivileges is a bound GRANT <priv>, ... [ON ...] TO <role> statement.
type GrantPrivileges struct {
	Grants []catalog.GrantRecord
}

// RevokePrivileges is a bound REVOKE <priv>, ... [ON ...] FROM <role> statement.
type RevokePrivileges struct {
	Grants []catalog.GrantRecord
}

// CreateToken is a bound CREATE TOKEN statement.
type CreateToken struct {
	Name        authz.TokenName
	Role        authz.RoleName
	Digest      authz.TokenDigest
	ExpiresAt   opt.Val[time.Time]
	IfNotExists bool
}

// AlterToken is a bound ALTER TOKEN statement.
type AlterToken struct {
	Name   authz.TokenName
	Role   opt.Val[authz.RoleName]
	Digest opt.Val[authz.TokenDigest]
	Expiry catalog.TokenExpiry
}

// DropToken is a bound DROP TOKEN statement.
type DropToken struct {
	Name     authz.TokenName
	IfExists bool
}

// CreateTokenIssuer is a bound CREATE TOKEN ISSUER statement.
type CreateTokenIssuer struct {
	Name        authz.IssuerName
	Issuer      authz.IssuerClaim
	JWKSURL     authz.JWKSURL
	Audience    authz.Audience
	Subject     opt.Val[authz.Subject]
	Roles       []authz.RoleName
	RoleClaim   opt.Val[authz.ClaimKey]
	Tenant      opt.Val[catalog.IssuerTenantSpec]
	IfNotExists bool
}

// AlterTokenIssuer is a bound ALTER TOKEN ISSUER statement.
type AlterTokenIssuer struct {
	Name        authz.IssuerName
	JWKSURL     opt.Val[authz.JWKSURL]
	Audience    opt.Val[authz.Audience]
	Subject     catalog.IssuerOptionalUpdate[authz.Subject]
	Roles       opt.Val[[]authz.RoleName]
	RoleClaim   catalog.IssuerOptionalUpdate[authz.ClaimKey]
	TenantType  catalog.IssuerOptionalUpdate[catalog.IssuerTenantTypeName]
	TenantClaim catalog.IssuerOptionalUpdate[authz.ClaimKey]
}

// DropTokenIssuer is a bound DROP TOKEN ISSUER statement.
type DropTokenIssuer struct {
	Name     authz.IssuerName
	IfExists bool
}

func (*CreateRole) bound()        {}
func (*DropRole) bound()          {}
func (*GrantRole) bound()         {}
func (*RevokeRole) bound()        {}
func (*GrantPrivileges) bound()   {}
func (*RevokePrivileges) bound()  {}
func (*CreateToken) bound()       {}
func (*AlterToken) bound()        {}
func (*DropToken) bound()         {}
func (*CreateTokenIssuer) bound() {}
func (*AlterTokenIssuer) bound()  {}
func (*DropTokenIssuer) bound()   {}

func (s *CreateRole) accept(v statementVisitors)        { v.auth.createRole(s) }
func (s *DropRole) accept(v statementVisitors)          { v.auth.dropRole(s) }
func (s *GrantRole) accept(v statementVisitors)         { v.auth.grantRole(s) }
func (s *RevokeRole) accept(v statementVisitors)        { v.auth.revokeRole(s) }
func (s *GrantPrivileges) accept(v statementVisitors)   { v.auth.grantPrivileges(s) }
func (s *RevokePrivileges) accept(v statementVisitors)  { v.auth.revokePrivileges(s) }
func (s *CreateToken) accept(v statementVisitors)       { v.auth.createToken(s) }
func (s *AlterToken) accept(v statementVisitors)        { v.auth.alterToken(s) }
func (s *DropToken) accept(v statementVisitors)         { v.auth.dropToken(s) }
func (s *CreateTokenIssuer) accept(v statementVisitors) { v.auth.createTokenIssuer(s) }
func (s *AlterTokenIssuer) accept(v statementVisitors)  { v.auth.alterTokenIssuer(s) }
func (s *DropTokenIssuer) accept(v statementVisitors)   { v.auth.dropTokenIssuer(s) }

func (*CreateRole) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink))        {}
func (*DropRole) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink))          {}
func (*GrantRole) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink))         {}
func (*RevokeRole) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink))        {}
func (*GrantPrivileges) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink))   {}
func (*RevokePrivileges) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink))  {}
func (*CreateToken) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink))       {}
func (*AlterToken) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink))        {}
func (*DropToken) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink))         {}
func (*CreateTokenIssuer) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink)) {}
func (*AlterTokenIssuer) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink))  {}
func (*DropTokenIssuer) nest(func() ([]*BoundSubquery, []*Path, []UsedType, []UsedLink))   {}

func (b ddlBinder) bindCreateRole(s *syntax.CreateRole) (Statement, error) {
	b.s.out.requiresAdmin = true
	role, err := authz.ParseRoleName(s.Name.Name)
	if err != nil {
		return nil, err
	}
	return &CreateRole{Role: role, IfNotExists: s.IfNotExists}, nil
}

func (b ddlBinder) bindDropRole(s *syntax.DropRole) (Statement, error) {
	b.s.out.requiresAdmin = true
	role, err := authz.ParseRoleName(s.Name.Name)
	if err != nil {
		return nil, err
	}
	return &DropRole{Role: role, IfExists: s.IfExists}, nil
}

func (b ddlBinder) bindGrant(s *syntax.Grant) (Statement, error) {
	b.s.out.requiresAdmin = true
	switch spec := s.Spec.(type) {
	case *syntax.RoleGrantSpec:
		member, err := authz.ParseRoleName(spec.Member.Name)
		if err != nil {
			return nil, err
		}
		to, err := authz.ParseRoleName(spec.Role.Name)
		if err != nil {
			return nil, err
		}
		if to.IsBuiltin() {
			return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the built-in role %s cannot be modified", dberr.IdentOf(to)))
		}
		return &GrantRole{Member: member, To: to}, nil
	case *syntax.PrivilegeGrantSpec:
		grants, err := b.bindGrantPrivileges(spec)
		if err != nil {
			return nil, err
		}
		return &GrantPrivileges{Grants: grants}, nil
	default:
		return nil, fmt.Errorf("bind grant: unexpected grant spec %T", spec)
	}
}

func (b ddlBinder) bindRevoke(s *syntax.Revoke) (Statement, error) {
	b.s.out.requiresAdmin = true
	switch spec := s.Spec.(type) {
	case *syntax.RoleGrantSpec:
		member, err := authz.ParseRoleName(spec.Member.Name)
		if err != nil {
			return nil, err
		}
		from, err := authz.ParseRoleName(spec.Role.Name)
		if err != nil {
			return nil, err
		}
		if from.IsBuiltin() {
			return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the built-in role %s cannot be modified", dberr.IdentOf(from)))
		}
		return &RevokeRole{Member: member, From: from}, nil
	case *syntax.PrivilegeGrantSpec:
		grants, err := b.bindGrantPrivileges(spec)
		if err != nil {
			return nil, err
		}
		return &RevokePrivileges{Grants: grants}, nil
	default:
		return nil, fmt.Errorf("bind revoke: unexpected grant spec %T", spec)
	}
}

func (b ddlBinder) bindGrantPrivileges(spec *syntax.PrivilegeGrantSpec) ([]catalog.GrantRecord, error) {
	role, err := authz.ParseRoleName(spec.Role.Name)
	if err != nil {
		return nil, err
	}
	if role.IsBuiltin() {
		return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the built-in role %s cannot be modified", dberr.IdentOf(role)))
	}
	target, isSystemView, err := b.resolveGrantTarget(spec.Target)
	if err != nil {
		return nil, err
	}
	grants := make([]catalog.GrantRecord, 0, len(spec.Privileges))
	for _, rawPriv := range spec.Privileges {
		priv, ok := catalog.ParsePrivilege(rawPriv)
		if !ok {
			return nil, dberr.New(reasons.InvalidRequest, "unknown privilege in GRANT or REVOKE")
		}
		if isSystemView && priv != authz.PrivSelect {
			return nil, dberr.New(reasons.InvalidRequest, "only SELECT privilege may be granted or revoked on a system view")
		}
		if !catalog.PrivilegeAllowedOn(priv, target.Kind()) {
			return nil, dberr.New(reasons.InvalidRequest, "the privilege is not valid for the target object kind")
		}
		grants = append(grants, catalog.GrantRecord{
			Role:      role,
			Privilege: priv,
			Target:    target,
		})
	}
	return grants, nil
}

func (b ddlBinder) resolveGrantTarget(raw syntax.GrantTarget) (target catalog.GrantTarget, isSystemView bool, err error) {
	c := b.s.cfg.catalog.Reads
	switch t := raw.(type) {
	case syntax.InstanceGrantTarget:
		return catalog.InstanceGrantTarget(), false, nil
	case syntax.SchemaGrantTarget:
		if t.Name.Name == catalog.SystemName {
			return catalog.GrantTarget{}, false, dberr.New(reasons.InvalidRequest, "privileges cannot be granted or revoked on the system schema")
		}
		if _, _, err := namespace(t.Name, c); err != nil {
			return catalog.GrantTarget{}, false, err
		}
		sn, err := types.ParseName("schema", t.Name.Name)
		if err != nil {
			return catalog.GrantTarget{}, false, err
		}
		return catalog.SchemaGrantTarget(sn), false, nil
	case syntax.TenantTypeGrantTarget:
		nt, _, nsName, err := nominalTypeDesc(t.Name, c)
		if err != nil {
			return catalog.GrantTarget{}, false, err
		}
		if !nt.IsTenant {
			return catalog.GrantTarget{}, false, dberr.New(reasons.InvalidRequest, "ON TENANT TYPE requires a tenant type")
		}
		sn, on, err := parseGrantNames(nsName, t.Name.Name.Name)
		if err != nil {
			return catalog.GrantTarget{}, false, err
		}
		return catalog.TenantTypeGrantTarget(sn, on), false, nil
	case syntax.TableGrantTarget:
		if t.Name.Schema != nil && t.Name.Schema.Name == catalog.SystemName {
			if _, ok := systemviews.Lookup(t.Name.Name.Name); !ok {
				return catalog.GrantTarget{}, false, catalog.NotFound(catalog.ObjectTable, dberr.Qualified(schemaIdent(t.Name.Schema), dberr.IdentOf(t.Name.Name)))
			}
			sn, on, err := parseGrantNames(catalog.SystemName, t.Name.Name.Name)
			if err != nil {
				return catalog.GrantTarget{}, false, err
			}
			return catalog.TableGrantTarget(sn, on), true, nil
		}
		_, nsName, err := table(t.Name, c)
		if err != nil {
			return catalog.GrantTarget{}, false, err
		}
		sn, on, err := parseGrantNames(nsName, t.Name.Name.Name)
		if err != nil {
			return catalog.GrantTarget{}, false, err
		}
		return catalog.TableGrantTarget(sn, on), false, nil
	case syntax.StreamGrantTarget:
		_, nsName, err := stream(t.Name, c)
		if err != nil {
			return catalog.GrantTarget{}, false, err
		}
		sn, on, err := parseGrantNames(nsName, t.Name.Name.Name)
		if err != nil {
			return catalog.GrantTarget{}, false, err
		}
		return catalog.StreamGrantTarget(sn, on), false, nil
	case syntax.QueueGrantTarget:
		_, nsName, err := queue(t.Name, c)
		if err != nil {
			return catalog.GrantTarget{}, false, err
		}
		sn, on, err := parseGrantNames(nsName, t.Name.Name.Name)
		if err != nil {
			return catalog.GrantTarget{}, false, err
		}
		return catalog.QueueGrantTarget(sn, on), false, nil
	case syntax.ConsumerGrantTarget:
		_, _, nsName, err := consumer(t.Name, c)
		if err != nil {
			return catalog.GrantTarget{}, false, err
		}
		sn, on, err := parseGrantNames(nsName, t.Name.Name.Name)
		if err != nil {
			return catalog.GrantTarget{}, false, err
		}
		return catalog.ConsumerGrantTarget(sn, on), false, nil
	case syntax.ScheduleGrantTarget:
		_, _, nsName, err := schedule(t.Name, c)
		if err != nil {
			return catalog.GrantTarget{}, false, err
		}
		sn, on, err := parseGrantNames(nsName, t.Name.Name.Name)
		if err != nil {
			return catalog.GrantTarget{}, false, err
		}
		return catalog.ScheduleGrantTarget(sn, on), false, nil
	case syntax.EventGrantTarget:
		_, nsName, err := eventDesc(t.Name, c)
		if err != nil {
			return catalog.GrantTarget{}, false, err
		}
		sn, on, err := parseGrantNames(nsName, t.Name.Name.Name)
		if err != nil {
			return catalog.GrantTarget{}, false, err
		}
		return catalog.EventGrantTarget(sn, on), false, nil
	}
	return catalog.GrantTarget{}, false, dberr.New(reasons.InvalidRequest, "unsupported GRANT or REVOKE target kind")
}

func parseGrantNames(schema, object string) (types.ValidName, types.ValidName, error) {
	sn, err := types.ParseName("schema", schema)
	if err != nil {
		return types.ValidName{}, types.ValidName{}, err
	}
	on, err := types.ParseName("object", object)
	if err != nil {
		return types.ValidName{}, types.ValidName{}, err
	}
	return sn, on, nil
}

func (b ddlBinder) bindCreateToken(s *syntax.CreateToken) (Statement, error) {
	b.s.out.requiresAdmin = true
	name, err := authz.ParseTokenName(s.Name.Name)
	if err != nil {
		return nil, err
	}
	if name.IsReservedAdmin() {
		return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the token name %s is reserved for the initial admin token", dberr.IdentOf(name)))
	}
	vals, err := ddlsettings.CheckToken(ddlsettings.Create, s.Settings)
	if err != nil {
		return nil, err
	}
	role, err := authz.ParseRoleName(vals["role"].Text)
	if err != nil {
		return nil, err
	}
	digest, err := ddlsettings.ParseTokenDigest(vals["sha256"].Text)
	if err != nil {
		return nil, err
	}
	var expires opt.Val[time.Time]
	if exp := vals["expires_at"]; !exp.Null {
		expires = opt.Some(ids.EpochMicros(exp.Timestamp.Micros()).Time())
	}
	return &CreateToken{
		Name:        name,
		Role:        role,
		Digest:      digest,
		ExpiresAt:   expires,
		IfNotExists: s.IfNotExists,
	}, nil
}

func (b ddlBinder) bindAlterToken(s *syntax.AlterToken) (Statement, error) {
	b.s.out.requiresAdmin = true
	name, err := authz.ParseTokenName(s.Name.Name)
	if err != nil {
		return nil, err
	}
	if name.IsReservedAdmin() {
		return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the token name %s is reserved and cannot be altered", dberr.IdentOf(name)))
	}
	vals, err := ddlsettings.CheckToken(ddlsettings.Alter, s.Settings)
	if err != nil {
		return nil, err
	}
	out := &AlterToken{Name: name, Expiry: catalog.TokenExpiryKeep{}}
	if v, ok := vals["role"]; ok {
		role, err := authz.ParseRoleName(v.Text)
		if err != nil {
			return nil, err
		}
		out.Role = opt.Some(role)
	}
	if v, ok := vals["sha256"]; ok {
		digest, err := ddlsettings.ParseTokenDigest(v.Text)
		if err != nil {
			return nil, err
		}
		out.Digest = opt.Some(digest)
	}
	if v, ok := vals["expires_at"]; ok {
		if v.Null {
			out.Expiry = catalog.TokenExpiryClear{}
		} else {
			out.Expiry = catalog.TokenExpirySet{At: ids.EpochMicros(v.Timestamp.Micros()).Time()}
		}
	}
	return out, nil
}

func (b ddlBinder) bindDropToken(s *syntax.DropToken) (Statement, error) {
	b.s.out.requiresAdmin = true
	name, err := authz.ParseTokenName(s.Name.Name)
	if err != nil {
		return nil, err
	}
	return &DropToken{Name: name, IfExists: s.IfExists}, nil
}

func parseIssuerRoles(raw []string) ([]authz.RoleName, error) {
	roles := make([]authz.RoleName, 0, len(raw))
	for _, s := range raw {
		rn, err := authz.ParseRoleName(s)
		if err != nil {
			return nil, err
		}
		roles = append(roles, rn)
	}
	slices.SortFunc(roles, func(a, b authz.RoleName) int {
		return cmp.Compare(a.String(), b.String())
	})
	return slices.Compact(roles), nil
}

func bindCreateTokenIssuer(b ddlBinder, s *syntax.CreateTokenIssuer) (Statement, error) {
	b.s.out.requiresAdmin = true
	name, err := authz.ParseIssuerName(s.Name.Name)
	if err != nil {
		return nil, err
	}
	issuer, err := authz.ParseIssuerClaim(s.Issuer)
	if err != nil {
		return nil, dberr.New(reasons.InvalidValue, "the issuer claim of FOR must be a non-empty valid UTF-8 string")
	}
	vals, err := ddlsettings.CheckTokenIssuer(ddlsettings.Create, s.Settings)
	if err != nil {
		return nil, err
	}
	jwksURL, err := authz.ParseJWKSURL(vals["jwks_url"].Text)
	if err != nil {
		return nil, dberr.Internal(err)
	}
	audience, err := authz.ParseAudience(vals["audience"].Text)
	if err != nil {
		return nil, dberr.Internal(err)
	}
	roles, err := parseIssuerRoles(vals["roles"].Strings)
	if err != nil {
		return nil, dberr.Internal(err)
	}
	var subject opt.Val[authz.Subject]
	if v := vals["subject"]; !v.Null {
		sub, err := authz.ParseSubject(v.Text)
		if err != nil {
			return nil, dberr.Internal(err)
		}
		subject = opt.Some(sub)
	}
	var roleClaim opt.Val[authz.ClaimKey]
	if v := vals["role_claim"]; !v.Null {
		rc, err := authz.ParseClaimKey(v.Text)
		if err != nil {
			return nil, dberr.Internal(err)
		}
		roleClaim = opt.Some(rc)
	}
	var (
		tenantType  opt.Val[catalog.IssuerTenantTypeName]
		tenantClaim opt.Val[authz.ClaimKey]
	)
	if v := vals["tenant_type"]; !v.Null {
		tn, err := catalog.ParseIssuerTenantTypeName(v.Text)
		if err != nil {
			return nil, dberr.Internal(err)
		}
		tenantType = opt.Some(tn)
	}
	if v := vals["tenant_claim"]; !v.Null {
		tc, err := authz.ParseClaimKey(v.Text)
		if err != nil {
			return nil, dberr.Internal(err)
		}
		tenantClaim = opt.Some(tc)
	}
	if tenantType.IsSome() != tenantClaim.IsSome() {
		return nil, dberr.New(reasons.InvalidRequest, "tenant_type and tenant_claim must both be set or both be NULL")
	}
	var tenant opt.Val[catalog.IssuerTenantSpec]
	if tn, ok := tenantType.Get(); ok {
		tc, _ := tenantClaim.Get()
		tenant = opt.Some(catalog.IssuerTenantSpec{TypeName: tn, Claim: tc})
	}
	return &CreateTokenIssuer{
		Name:        name,
		Issuer:      issuer,
		JWKSURL:     jwksURL,
		Audience:    audience,
		Subject:     subject,
		Roles:       roles,
		RoleClaim:   roleClaim,
		Tenant:      tenant,
		IfNotExists: s.IfNotExists,
	}, nil
}

func bindAlterTokenIssuer(b ddlBinder, s *syntax.AlterTokenIssuer) (Statement, error) {
	b.s.out.requiresAdmin = true
	name, err := authz.ParseIssuerName(s.Name.Name)
	if err != nil {
		return nil, err
	}
	vals, err := ddlsettings.CheckTokenIssuer(ddlsettings.Alter, s.Settings)
	if err != nil {
		return nil, err
	}
	out := &AlterTokenIssuer{
		Name:        name,
		Subject:     catalog.IssuerKeep[authz.Subject]{},
		RoleClaim:   catalog.IssuerKeep[authz.ClaimKey]{},
		TenantType:  catalog.IssuerKeep[catalog.IssuerTenantTypeName]{},
		TenantClaim: catalog.IssuerKeep[authz.ClaimKey]{},
	}
	if v, ok := vals["jwks_url"]; ok {
		u, err := authz.ParseJWKSURL(v.Text)
		if err != nil {
			return nil, dberr.Internal(err)
		}
		out.JWKSURL = opt.Some(u)
	}
	if v, ok := vals["audience"]; ok {
		aud, err := authz.ParseAudience(v.Text)
		if err != nil {
			return nil, dberr.Internal(err)
		}
		out.Audience = opt.Some(aud)
	}
	if v, ok := vals["subject"]; ok {
		if v.Null {
			out.Subject = catalog.IssuerClear[authz.Subject]{}
		} else {
			sub, err := authz.ParseSubject(v.Text)
			if err != nil {
				return nil, dberr.Internal(err)
			}
			out.Subject = catalog.IssuerSet[authz.Subject]{Value: sub}
		}
	}
	if v, ok := vals["roles"]; ok {
		roles, err := parseIssuerRoles(v.Strings)
		if err != nil {
			return nil, dberr.Internal(err)
		}
		out.Roles = opt.Some(roles)
	}
	if v, ok := vals["role_claim"]; ok {
		if v.Null {
			out.RoleClaim = catalog.IssuerClear[authz.ClaimKey]{}
		} else {
			rc, err := authz.ParseClaimKey(v.Text)
			if err != nil {
				return nil, dberr.Internal(err)
			}
			out.RoleClaim = catalog.IssuerSet[authz.ClaimKey]{Value: rc}
		}
	}
	if v, ok := vals["tenant_type"]; ok {
		if v.Null {
			out.TenantType = catalog.IssuerClear[catalog.IssuerTenantTypeName]{}
		} else {
			tn, err := catalog.ParseIssuerTenantTypeName(v.Text)
			if err != nil {
				return nil, dberr.Internal(err)
			}
			out.TenantType = catalog.IssuerSet[catalog.IssuerTenantTypeName]{Value: tn}
		}
	}
	if v, ok := vals["tenant_claim"]; ok {
		if v.Null {
			out.TenantClaim = catalog.IssuerClear[authz.ClaimKey]{}
		} else {
			tc, err := authz.ParseClaimKey(v.Text)
			if err != nil {
				return nil, dberr.Internal(err)
			}
			out.TenantClaim = catalog.IssuerSet[authz.ClaimKey]{Value: tc}
		}
	}
	return out, nil
}

func bindDropTokenIssuer(b ddlBinder, s *syntax.DropTokenIssuer) (Statement, error) {
	b.s.out.requiresAdmin = true
	name, err := authz.ParseIssuerName(s.Name.Name)
	if err != nil {
		return nil, err
	}
	return &DropTokenIssuer{Name: name, IfExists: s.IfExists}, nil
}
