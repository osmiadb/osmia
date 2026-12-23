package catalog

import (
	"errors"
	"fmt"
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// MaxTokenIssuers is the maximum number of external JWT token issuers in one
// instance.
const MaxTokenIssuers = 64

// CheckTokenIssuers checks the limit of the number of token issuers on a
// change from before to after issuers. A change that exceeds MaxTokenIssuers
// fails with INVALID_VALUE.
func CheckTokenIssuers(before, after int) error {
	if after > MaxTokenIssuers && after > before {
		return dberr.New(reasons.InvalidValue, fmt.Sprintf("the instance would have %d token issuers, more than the limit of %d token issuers of an instance", after, MaxTokenIssuers))
	}
	return nil
}

// IssuerTenantTypeName is a qualified tenant type name (<schema>.<type>).
type IssuerTenantTypeName struct {
	Schema types.ValidName
	Type   types.ValidName
}

// QualifiedName returns "<schema>.<type>".
func (n IssuerTenantTypeName) QualifiedName() string {
	return n.Schema.String() + "." + n.Type.String()
}

// ParseIssuerTenantTypeName parses <type> (defaulting schema to public) or
// <schema>.<type> into an IssuerTenantTypeName.
func ParseIssuerTenantTypeName(raw string) (IssuerTenantTypeName, error) {
	schemaRaw, typeRaw, qualified := strings.Cut(raw, ".")
	if !qualified {
		schemaRaw, typeRaw = PublicName, raw
	} else if strings.Contains(typeRaw, ".") {
		return IssuerTenantTypeName{}, dberr.New(reasons.InvalidValue, "must be written as <type> or <schema>.<type>")
	}
	sn, err := types.ParseName("schema", schemaRaw)
	if err != nil {
		return IssuerTenantTypeName{}, err
	}
	tn, err := types.ParseName("type", typeRaw)
	if err != nil {
		return IssuerTenantTypeName{}, err
	}
	return IssuerTenantTypeName{Schema: sn, Type: tn}, nil
}

// IssuerTenantSpec binds a token issuer to one qualified tenant type name and
// the top-level JWT claim supplying the tenant ID.
type IssuerTenantSpec struct {
	TypeName IssuerTenantTypeName
	Claim    authz.ClaimKey
}

// IssuerOptionalUpdate is a sealed Keep / Clear / Set update for a nullable
// setting in ALTER TOKEN ISSUER.
type IssuerOptionalUpdate[T any] interface {
	issuerOptionalUpdate()
}

// IssuerKeep leaves a nullable issuer setting unchanged.
type IssuerKeep[T any] struct{}

// IssuerClear sets a nullable issuer setting to NULL.
type IssuerClear[T any] struct{}

// IssuerSet sets a nullable issuer setting to Value.
type IssuerSet[T any] struct{ Value T }

func (IssuerKeep[T]) issuerOptionalUpdate()  {}
func (IssuerClear[T]) issuerOptionalUpdate() {}
func (IssuerSet[T]) issuerOptionalUpdate()   {}

// TokenIssuerRecord is the value of an issuer key (0x10).
type TokenIssuerRecord struct {
	Name       authz.IssuerName
	Issuer     authz.IssuerClaim
	JWKSURL    authz.JWKSURL
	Audience   authz.Audience
	Subject    opt.Val[authz.Subject]
	Roles      []authz.RoleName
	RoleClaim  opt.Val[authz.ClaimKey]
	Tenant     opt.Val[IssuerTenantSpec]
	Generation authz.IssuerGeneration
}

func (r TokenIssuerRecord) validate() error {
	if r.Name == (authz.IssuerName{}) {
		return errors.New("token issuer record has an empty name")
	}
	if r.Issuer.IsZero() {
		return errors.New("token issuer record has an empty issuer claim")
	}
	if r.JWKSURL.IsZero() {
		return errors.New("token issuer record has an empty jwks_url")
	}
	if r.Audience.IsZero() {
		return errors.New("token issuer record has an empty audience")
	}
	if sub, ok := r.Subject.Get(); ok && sub.IsZero() {
		return errors.New("token issuer record has an empty subject")
	}
	if len(r.Roles) == 0 {
		return errors.New("token issuer record has no roles")
	}
	for i, role := range r.Roles {
		if role == (authz.RoleName{}) {
			return errors.New("token issuer record has an empty role name")
		}
		if i > 0 && r.Roles[i-1].String() >= role.String() {
			return errors.New("token issuer record roles are not strictly sorted and unique")
		}
	}
	if rc, ok := r.RoleClaim.Get(); ok && rc.IsZero() {
		return errors.New("token issuer record has an empty role_claim")
	}
	if ten, ok := r.Tenant.Get(); ok {
		if ten.TypeName.Schema == (types.ValidName{}) || ten.TypeName.Type == (types.ValidName{}) {
			return errors.New("token issuer record has an empty tenant_type")
		}
		if ten.Claim.IsZero() {
			return errors.New("token issuer record has an empty tenant_claim")
		}
	}
	if r.Generation == 0 {
		return errors.New("token issuer record has generation 0")
	}
	return nil
}

// IssuerKey returns the key (0x10 || id) for an external JWT token issuer.
func IssuerKey(id ids.ObjectID) []byte { return keyspace.IssuerKey(id) }

// DecodeIssuerKey parses an external JWT token issuer key (0x10 || id).
func DecodeIssuerKey(key []byte) (ids.ObjectID, error) { return keyspace.DecodeIssuerKey(key) }

// EncodeTokenIssuerRecord encodes r into a deterministic TokenIssuerRecord
// protobuf value.
func EncodeTokenIssuerRecord(r TokenIssuerRecord) ([]byte, error) {
	if err := r.validate(); err != nil {
		return nil, fmt.Errorf("encode token issuer record: %w", err)
	}
	roles := make([]string, len(r.Roles))
	for i, role := range r.Roles {
		roles[i] = role.String()
	}
	msg := &internalv1.TokenIssuerRecord{
		Name:       r.Name.String(),
		Issuer:     r.Issuer.String(),
		JwksUrl:    r.JWKSURL.String(),
		Audience:   r.Audience.String(),
		Roles:      roles,
		Generation: uint64(r.Generation),
	}
	if sub, ok := r.Subject.Get(); ok {
		msg.HasSubject = true
		msg.Subject = sub.CatalogText()
	}
	if rc, ok := r.RoleClaim.Get(); ok {
		msg.HasRoleClaim = true
		msg.RoleClaim = rc.String()
	}
	if ten, ok := r.Tenant.Get(); ok {
		msg.HasTenantType = true
		msg.TenantType = ten.TypeName.QualifiedName()
		msg.HasTenantClaim = true
		msg.TenantClaim = ten.Claim.String()
	}
	b, err := marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("encode token issuer record: %w", err)
	}
	if len(b) > AuthValueMaxBytes {
		return nil, fmt.Errorf("encode token issuer record: %d bytes exceeds limit %d", len(b), AuthValueMaxBytes)
	}
	return b, nil
}

// DecodeTokenIssuerRecord decodes a TokenIssuerRecord protobuf value with
// DiscardUnknown and an upfront AuthValueMaxBytes guard.
func DecodeTokenIssuerRecord(value []byte) (TokenIssuerRecord, error) {
	if len(value) > AuthValueMaxBytes {
		return TokenIssuerRecord{}, fmt.Errorf("decode token issuer record: %d bytes exceeds limit %d", len(value), AuthValueMaxBytes)
	}
	var msg internalv1.TokenIssuerRecord
	if err := unmarshal(value, &msg); err != nil {
		return TokenIssuerRecord{}, fmt.Errorf("decode token issuer record: %w", err)
	}
	name, err := authz.ParseIssuerName(msg.GetName())
	if err != nil {
		return TokenIssuerRecord{}, fmt.Errorf("decode token issuer record: %w", err)
	}
	issuer, err := authz.ParseIssuerClaim(msg.GetIssuer())
	if err != nil {
		return TokenIssuerRecord{}, fmt.Errorf("decode token issuer record: %w", err)
	}
	jwksURL, err := authz.ParseJWKSURL(msg.GetJwksUrl())
	if err != nil {
		return TokenIssuerRecord{}, fmt.Errorf("decode token issuer record: %w", err)
	}
	audience, err := authz.ParseAudience(msg.GetAudience())
	if err != nil {
		return TokenIssuerRecord{}, fmt.Errorf("decode token issuer record: %w", err)
	}
	var subject opt.Val[authz.Subject]
	if msg.GetHasSubject() {
		sub, err := authz.ParseSubject(msg.GetSubject())
		if err != nil {
			return TokenIssuerRecord{}, fmt.Errorf("decode token issuer record: %w", err)
		}
		subject = opt.Some(sub)
	} else if msg.GetSubject() != "" {
		return TokenIssuerRecord{}, errors.New("decode token issuer record: subject set while has_subject is false")
	}
	rawRoles := msg.GetRoles()
	if len(rawRoles) == 0 {
		return TokenIssuerRecord{}, errors.New("decode token issuer record: roles must not be empty")
	}
	roles := make([]authz.RoleName, 0, len(rawRoles))
	for _, rawRole := range rawRoles {
		rn, err := authz.ParseRoleName(rawRole)
		if err != nil {
			return TokenIssuerRecord{}, fmt.Errorf("decode token issuer record role: %w", err)
		}
		roles = append(roles, rn)
	}
	var roleClaim opt.Val[authz.ClaimKey]
	if msg.GetHasRoleClaim() {
		rc, err := authz.ParseClaimKey(msg.GetRoleClaim())
		if err != nil {
			return TokenIssuerRecord{}, fmt.Errorf("decode token issuer record role_claim: %w", err)
		}
		roleClaim = opt.Some(rc)
	} else if msg.GetRoleClaim() != "" {
		return TokenIssuerRecord{}, errors.New("decode token issuer record: role_claim set while has_role_claim is false")
	}
	if !msg.GetHasTenantType() && msg.GetTenantType() != "" {
		return TokenIssuerRecord{}, errors.New("decode token issuer record: tenant_type set while has_tenant_type is false")
	}
	if !msg.GetHasTenantClaim() && msg.GetTenantClaim() != "" {
		return TokenIssuerRecord{}, errors.New("decode token issuer record: tenant_claim set while has_tenant_claim is false")
	}
	if msg.GetHasTenantType() != msg.GetHasTenantClaim() {
		return TokenIssuerRecord{}, errors.New("decode token issuer record: tenant_type and tenant_claim must both be set or both be unset")
	}
	var tenant opt.Val[IssuerTenantSpec]
	if msg.GetHasTenantType() {
		schemaRaw, typeRaw, ok := strings.Cut(msg.GetTenantType(), ".")
		if !ok || strings.Contains(typeRaw, ".") {
			return TokenIssuerRecord{}, errors.New("decode token issuer record: tenant_type must be qualified as <schema>.<type>")
		}
		sn, err := types.ParseName("schema", schemaRaw)
		if err != nil {
			return TokenIssuerRecord{}, fmt.Errorf("decode token issuer record tenant_type: %w", err)
		}
		tn, err := types.ParseName("type", typeRaw)
		if err != nil {
			return TokenIssuerRecord{}, fmt.Errorf("decode token issuer record tenant_type: %w", err)
		}
		claim, err := authz.ParseClaimKey(msg.GetTenantClaim())
		if err != nil {
			return TokenIssuerRecord{}, fmt.Errorf("decode token issuer record tenant_claim: %w", err)
		}
		tenant = opt.Some(IssuerTenantSpec{
			TypeName: IssuerTenantTypeName{Schema: sn, Type: tn},
			Claim:    claim,
		})
	}
	rec := TokenIssuerRecord{
		Name:       name,
		Issuer:     issuer,
		JWKSURL:    jwksURL,
		Audience:   audience,
		Subject:    subject,
		Roles:      roles,
		RoleClaim:  roleClaim,
		Tenant:     tenant,
		Generation: authz.IssuerGeneration(msg.GetGeneration()),
	}
	if err := rec.validate(); err != nil {
		return TokenIssuerRecord{}, fmt.Errorf("decode token issuer record: %w", err)
	}
	return rec, nil
}
