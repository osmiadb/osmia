package history

import "github.com/osmiadb/osmia/internal/opt"

// TenantRef identifies a tenant by qualified tenant type name (<schema>.<type>)
// and canonical tenant ID string.
type TenantRef struct {
	Type string `json:"type"`
	ID   string `json:"id"`
}

// RoleClaimValue records the literal JWT claim key and raw string role values
// carried by a minted JWT.
type RoleClaimValue struct {
	Key    string   `json:"key"`
	Values []string `json:"values,omitempty"`
}

// TenantClaimValue records the literal JWT claim key and raw string tenant ID
// carried by a minted JWT.
type TenantClaimValue struct {
	Key string `json:"key"`
	ID  string `json:"id"`
}

// JWTCredential records non-secret pre-send metadata for an external JWT
// caller before an RPC or interactive step is sent. Raw JWT bearer strings are
// never stored in Request or written to disk histories.
type JWTCredential struct {
	TokenIssuerID    opt.Val[uint64]           `json:"token_issuer_id,omitzero"`
	IssuerGeneration opt.Val[uint64]           `json:"issuer_generation,omitzero"`
	TokenIssuerName  opt.Val[string]           `json:"token_issuer_name,omitzero"`
	IssuerClaim      opt.Val[string]           `json:"issuer_claim,omitzero"`
	Audience         opt.Val[string]           `json:"audience,omitzero"`
	Subject          opt.Val[string]           `json:"subject,omitzero"`
	BoundTenant      opt.Val[TenantRef]        `json:"bound_tenant,omitzero"`
	TenantClaim      opt.Val[TenantClaimValue] `json:"tenant_claim,omitzero"`
	RoleClaim        opt.Val[RoleClaimValue]   `json:"role_claim,omitzero"`
	ExpiresAtMicros  opt.Val[int64]            `json:"expires_at_micros,omitzero"`
	KeyID            opt.Val[string]           `json:"key_id,omitzero"`
}

// HasJWT reports whether any pre-send JWT credential metadata field is set.
func (c JWTCredential) HasJWT() bool {
	return c.TokenIssuerID.IsSome() ||
		c.IssuerGeneration.IsSome() ||
		c.TokenIssuerName.IsSome() ||
		c.IssuerClaim.IsSome() ||
		c.Audience.IsSome() ||
		c.Subject.IsSome() ||
		c.BoundTenant.IsSome() ||
		c.TenantClaim.IsSome() ||
		c.RoleClaim.IsSome() ||
		c.ExpiresAtMicros.IsSome() ||
		c.KeyID.IsSome()
}
