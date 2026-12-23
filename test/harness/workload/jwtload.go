package workload

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"
)

// Symbolic names for the standalone multi-issuer JWT load. No signing keys or
// raw JWT bearer tokens live in this package; callers supply a JWTMinter from
// outside workload so workload never imports testkit/jwkstest or
// queryprocessor/authz.
const (
	JWTClockStart   = "2100-02-01T00:00:00Z"
	JWTAudienceV1   = "osmia-jwt-v1"
	JWTAudienceV2   = "osmia-jwt-v2"
	JWTKeyID        = "jwt-load-k1"
	JWTMarkerBase   = int64(250000)
	JWTStaticAny    = "t_jwt_any"
	JWTStaticNoAny  = "t_jwt_noany"
	JWTRoleStaticA  = "jwt_r_static_any"
	JWTRoleStaticN  = "jwt_r_static_noany"
	JWTRoleUnbound  = "jwt_r_unbound"
	JWTRoleApp      = "jwt_r_app"
	JWTRoleFence    = "jwt_r_fence"
	JWTRoleConsume  = "jwt_r_cons"
	JWTIssUnbound   = "jwt_iss_unbound"
	JWTIssStr       = "jwt_iss_str"
	JWTIssUUID      = "jwt_iss_uuid"
	JWTIssInt       = "jwt_iss_int"
	JWTIssUint      = "jwt_iss_uint"
	JWTIssDrop      = "jwt_iss_drop"
	JWTTableStr     = "jwt_t_str"
	JWTTableUUID    = "jwt_t_uuid"
	JWTTableInt     = "jwt_t_int"
	JWTTableUint    = "jwt_t_uint"
	JWTStreamStr    = CwWorkStream
	JWTConsumerStr  = CwWorkName
	JWTStrTenant0   = "jwt-ws-0"
	JWTStrTenant1   = "jwt-ws-1"
	JWTUUIDTenant0  = "019512ef-0000-7000-8000-000000000001"
	JWTIntTenant0   = "42"
	JWTUintTenant0  = "7"
	JWTReplayKeyS2J = "jwt-replay-s2j"
	JWTReplayKeyJ2S = "jwt-replay-j2s"
)

// JWTMintRequest describes the non-secret claims to sign into one test JWT.
type JWTMintRequest struct {
	Issuer      string
	Audience    string
	Subject     string
	ExpiresAt   int64
	Roles       []string
	RoleClaim   string
	TenantClaim string
	TenantID    string
	KeyID       string
}

// JWTMinter signs test JWT bearer tokens outside package workload.
type JWTMinter interface {
	Mint(req JWTMintRequest) (string, error)
}

// JWTIssuerSpec describes one external JWT token issuer registered by JWTLoad.
type JWTIssuerSpec struct {
	Name        string
	Issuer      string
	Audience    string
	Roles       []string
	RoleClaim   string
	TenantType  string // empty for UnboundScope
	TenantClaim string // empty for UnboundScope
	InitGen     uint64
}

// JWTCallerSpec pairs a minted bearer token string with the non-secret
// pre-send metadata recorded on history.Request.
type JWTCallerSpec struct {
	Bearer      string
	Credential  history.JWTCredential
	RoleNames   []string
	TargetLabel string
}

// JWTLoadPlan holds the deterministic multi-issuer scenario parameters for one
// seed.
type JWTLoadPlan struct {
	Seed       uint64
	StartTime  time.Time
	ExpiryTime time.Time
	Issuers    []JWTIssuerSpec
}

// NewJWTLoad builds a deterministic multi-issuer JWT workload plan covering
// UnboundScope plus STRING, UUID, INT64, and UINT64 TenantScope issuers.
func NewJWTLoad(seed uint64) JWTLoadPlan {
	rng := rand.New(rand.NewPCG(seed, StreamAuth^0x4a5754))
	tag := rng.Uint64() & 0xffff
	start, err := time.Parse(time.RFC3339, JWTClockStart)
	if err != nil {
		start = time.Unix(4_105_123_200, 0).UTC()
	}
	base := fmt.Sprintf("https://jwt-load-%04x.example", tag)
	return JWTLoadPlan{
		Seed:       seed,
		StartTime:  start,
		ExpiryTime: start.Add(2 * time.Hour),
		Issuers: []JWTIssuerSpec{
			{
				Name:      JWTIssUnbound,
				Issuer:    base + "/unbound",
				Audience:  JWTAudienceV1,
				Roles:     []string{JWTRoleUnbound},
				RoleClaim: "osmia_roles",
				InitGen:   1,
			},
			{
				Name:        JWTIssStr,
				Issuer:      base + "/str",
				Audience:    JWTAudienceV1,
				Roles:       []string{JWTRoleApp, JWTRoleFence, JWTRoleConsume},
				RoleClaim:   "osmia_roles",
				TenantType:  "public.h_tenant",
				TenantClaim: "tid",
				InitGen:     1,
			},
			{
				Name:        JWTIssUUID,
				Issuer:      base + "/uuid",
				Audience:    JWTAudienceV1,
				Roles:       []string{JWTRoleApp},
				TenantType:  "public.h_dev",
				TenantClaim: "tid",
				InitGen:     1,
			},
			{
				Name:        JWTIssInt,
				Issuer:      base + "/int",
				Audience:    JWTAudienceV1,
				Roles:       []string{JWTRoleApp},
				TenantType:  "public.h_acct",
				TenantClaim: "tid",
				InitGen:     1,
			},
			{
				Name:        JWTIssUint,
				Issuer:      base + "/uint",
				Audience:    JWTAudienceV1,
				Roles:       []string{JWTRoleApp},
				TenantType:  "public.h_member",
				TenantClaim: "tid",
				InitGen:     1,
			},
			{
				Name:        JWTIssDrop,
				Issuer:      base + "/drop",
				Audience:    JWTAudienceV1,
				Roles:       []string{JWTRoleConsume},
				TenantType:  "public.h_tenant",
				TenantClaim: "tid",
				InitGen:     1,
			},
		},
	}
}

// Issuer returns the named JWTIssuerSpec from p.
func (p JWTLoadPlan) Issuer(name string) JWTIssuerSpec {
	for _, s := range p.Issuers {
		if s.Name == name {
			return s
		}
	}
	return JWTIssuerSpec{}
}

// SetupOps returns marker-tagged catalog setup batches matching
// sqlmodel.AuthTenantLayout() tenant type order (h_tenant, h_org, h_acct,
// h_member, h_dev) and registering static tokens and all issuers.
func (p JWTLoadPlan) SetupOps(jwksURL, anySHA, noAnySHA string) []TxOp {
	ddl := func(marker int64, sqls ...string) TxOp {
		steps := make([]history.Step, len(sqls))
		for i, s := range sqls {
			steps[i] = history.Step{SQL: s}
		}
		return TxOp{
			Body: ExecuteTxBody{
				Mode:        BatchReadWrite(),
				Steps:       steps,
				Emits:       nil,
				Settlements: nil,
				Idempotency: opt.Some(BatchIdempotency{Key: DDLMarkerKey(marker), TTLSeconds: 0}),
				Limit:       0,
				Cut:         opt.None[BatchCut](),
				Sched:       opt.None[SchedFill](),
			},
		}
	}
	schemaSQL := []string{
		"CREATE TENANT TYPE h_tenant AS STRING",
		"CREATE TENANT TYPE h_org AS STRING",
		"CREATE TENANT TYPE h_acct AS INT64",
		"CREATE TENANT TYPE h_member AS UINT64",
		"CREATE TENANT TYPE h_dev AS UUID",
		CreateTenantMarkerTable,
		"CREATE TABLE kt_m_org (g h_org, id INT64, PRIMARY KEY (id)) TENANT KEY (g)",
		"CREATE TABLE kt_m_acct (g h_acct, id INT64, PRIMARY KEY (id)) TENANT KEY (g)",
		"CREATE TABLE kt_m_member (g h_member, id INT64, PRIMARY KEY (id)) TENANT KEY (g)",
		"CREATE TABLE kt_m_dev (g h_dev, id INT64, PRIMARY KEY (id)) TENANT KEY (g)",
		"CREATE TABLE " + JWTTableStr + " (g h_tenant, id INT64, v STRING, PRIMARY KEY (g, id)) TENANT KEY (g)",
		"CREATE TABLE " + JWTTableUUID + " (g h_dev, id INT64, v STRING, PRIMARY KEY (g, id)) TENANT KEY (g)",
		"CREATE TABLE " + JWTTableInt + " (g h_acct, id INT64, v STRING, PRIMARY KEY (g, id)) TENANT KEY (g)",
		"CREATE TABLE " + JWTTableUint + " (g h_member, id INT64, v STRING, PRIMARY KEY (g, id)) TENANT KEY (g)",
		ConsumerStreams[0].Create(),
		ConsumerSpecs[0].Create(),
	}
	authSQL := []string{
		"CREATE ROLE " + JWTRoleStaticA,
		"CREATE ROLE " + JWTRoleStaticN,
		"CREATE ROLE " + JWTRoleUnbound,
		"CREATE ROLE " + JWTRoleApp,
		"CREATE ROLE " + JWTRoleFence,
		"CREATE ROLE " + JWTRoleConsume,
		"GRANT ANY TENANT ON TENANT TYPE h_tenant TO " + JWTRoleStaticA,
		"GRANT INSERT ON TABLE " + TenantMarkerTable + " TO " + JWTRoleStaticA,
		"GRANT INSERT ON TABLE " + TenantMarkerTable + " TO " + JWTRoleStaticN,
		"GRANT INSERT ON TABLE " + TenantMarkerTable + " TO " + JWTRoleUnbound,
		"GRANT INSERT ON TABLE " + TenantMarkerTable + " TO " + JWTRoleApp,
		"GRANT INSERT ON TABLE " + TenantMarkerTable + " TO " + JWTRoleFence,
		"GRANT INSERT ON TABLE " + TenantMarkerTable + " TO " + JWTRoleConsume,
		"GRANT INSERT ON TABLE kt_m_dev TO " + JWTRoleApp,
		"GRANT INSERT ON TABLE kt_m_acct TO " + JWTRoleApp,
		"GRANT INSERT ON TABLE kt_m_member TO " + JWTRoleApp,
		"GRANT SELECT, INSERT ON TABLE " + JWTTableStr + " TO " + JWTRoleStaticA,
		"GRANT SELECT, INSERT ON TABLE " + JWTTableStr + " TO " + JWTRoleStaticN,
		"GRANT SELECT, INSERT ON TABLE " + JWTTableStr + " TO " + JWTRoleUnbound,
		"GRANT ANY TENANT ON TENANT TYPE h_tenant TO " + JWTRoleUnbound,
		"GRANT SELECT, INSERT ON TABLE " + JWTTableStr + " TO " + JWTRoleApp,
		"GRANT SELECT, INSERT ON TABLE " + JWTTableUUID + " TO " + JWTRoleApp,
		"GRANT SELECT, INSERT ON TABLE " + JWTTableInt + " TO " + JWTRoleApp,
		"GRANT SELECT, INSERT ON TABLE " + JWTTableUint + " TO " + JWTRoleApp,
		"GRANT FENCE ON TENANT TYPE h_tenant TO " + JWTRoleFence,
		"GRANT CONSUME ON CONSUMER " + JWTConsumerStr + " TO " + JWTRoleConsume,
		"GRANT EMIT ON STREAM " + JWTStreamStr + " TO " + JWTRoleConsume,
		"CREATE TOKEN " + JWTStaticAny + " WITH (role = '" + JWTRoleStaticA + "', sha256 = '" + anySHA + "')",
		"CREATE TOKEN " + JWTStaticNoAny + " WITH (role = '" + JWTRoleStaticN + "', sha256 = '" + noAnySHA + "')",
	}
	issSQL := make([]string, 0, len(p.Issuers))
	for _, spec := range p.Issuers {
		quoted := make([]string, len(spec.Roles))
		for i, r := range spec.Roles {
			quoted[i] = "'" + r + "'"
		}
		var opts []string
		opts = append(opts, "jwks_url = '"+jwksURL+"'")
		opts = append(opts, "audience = '"+spec.Audience+"'")
		opts = append(opts, "roles = ARRAY["+strings.Join(quoted, ", ")+"]")
		if spec.RoleClaim != "" {
			opts = append(opts, "role_claim = '"+spec.RoleClaim+"'")
		}
		if spec.TenantType != "" {
			opts = append(opts, "tenant_type = '"+spec.TenantType+"'", "tenant_claim = '"+spec.TenantClaim+"'")
		}
		issSQL = append(issSQL, fmt.Sprintf("CREATE TOKEN ISSUER %s FOR '%s' WITH (%s)", spec.Name, spec.Issuer, strings.Join(opts, ", ")))
	}
	return []TxOp{
		ddl(JWTMarkerBase+1, schemaSQL...),
		ddl(JWTMarkerBase+2, authSQL...),
		ddl(JWTMarkerBase+3, issSQL...),
	}
}

// MintCaller mints a JWTCallerSpec using minter and real issuerID (from the
// committed 0x10 catalog state) without placing signing keys inside workload.
func (p JWTLoadPlan) MintCaller(minter JWTMinter, issName string, issuerID uint64, aud string, gen uint64, sub, tenantID string, claimedRoles, effectiveRoles []string) (JWTCallerSpec, error) {
	spec := p.Issuer(issName)
	if spec.Name == "" {
		return JWTCallerSpec{}, fmt.Errorf("unknown issuer %q", issName)
	}
	if issuerID == 0 {
		return JWTCallerSpec{}, fmt.Errorf("issuer %q requires a non-zero ObjectID", issName)
	}
	if aud == "" {
		aud = spec.Audience
	}
	req := JWTMintRequest{
		Issuer:    spec.Issuer,
		Audience:  aud,
		Subject:   sub,
		ExpiresAt: p.ExpiryTime.Unix(),
		KeyID:     JWTKeyID,
	}
	var roleClaim opt.Val[history.RoleClaimValue]
	if spec.RoleClaim != "" && len(claimedRoles) > 0 {
		req.RoleClaim = spec.RoleClaim
		req.Roles = claimedRoles
		roleClaim = opt.Some(history.RoleClaimValue{
			Key:    spec.RoleClaim,
			Values: slices.Clone(claimedRoles),
		})
	}
	var bound opt.Val[history.TenantRef]
	var tenantClaim opt.Val[history.TenantClaimValue]
	if spec.TenantType != "" && tenantID != "" {
		req.TenantClaim = spec.TenantClaim
		req.TenantID = tenantID
		tenantClaim = opt.Some(history.TenantClaimValue{
			Key: spec.TenantClaim,
			ID:  tenantID,
		})
		bound = opt.Some(history.TenantRef{Type: spec.TenantType, ID: tenantID})
	}
	bearer, err := minter.Mint(req)
	if err != nil {
		return JWTCallerSpec{}, err
	}
	return JWTCallerSpec{
		Bearer:    bearer,
		RoleNames: effectiveRoles,
		Credential: history.JWTCredential{
			TokenIssuerID:    opt.Some(issuerID),
			IssuerGeneration: opt.Some(gen),
			TokenIssuerName:  opt.Some(spec.Name),
			IssuerClaim:      opt.Some(spec.Issuer),
			Audience:         opt.Some(aud),
			Subject:          opt.Some(sub),
			BoundTenant:      bound,
			TenantClaim:      tenantClaim,
			RoleClaim:        roleClaim,
			ExpiresAtMicros:  opt.Some(p.ExpiryTime.UnixMicro()),
			KeyID:            opt.Some(JWTKeyID),
		},
		TargetLabel: issName,
	}, nil
}

// AlterStrIssuerOp updates jwt_iss_str's audience to JWTAudienceV2 with
// unchanged jwks_url so cached JWKS keys remain valid across generation 2.
func AlterStrIssuerOp() TxOp {
	return TxOp{
		Body: ExecuteTxBody{
			Mode:        BatchReadWrite(),
			Steps:       []history.Step{{SQL: "ALTER TOKEN ISSUER " + JWTIssStr + " SET (audience = '" + JWTAudienceV2 + "')"}},
			Emits:       nil,
			Settlements: nil,
			Idempotency: opt.Some(BatchIdempotency{Key: DDLMarkerKey(JWTMarkerBase + 10), TTLSeconds: 0}),
			Limit:       0,
			Cut:         opt.None[BatchCut](),
			Sched:       opt.None[SchedFill](),
		},
	}
}

// DropIssuerOp drops jwt_iss_drop.
func DropIssuerOp() TxOp {
	return TxOp{
		Body: ExecuteTxBody{
			Mode:        BatchReadWrite(),
			Steps:       []history.Step{{SQL: "DROP TOKEN ISSUER " + JWTIssDrop}},
			Emits:       nil,
			Settlements: nil,
			Idempotency: opt.Some(BatchIdempotency{Key: DDLMarkerKey(JWTMarkerBase + 11), TTLSeconds: 0}),
			Limit:       0,
			Cut:         opt.None[BatchCut](),
			Sched:       opt.None[SchedFill](),
		},
	}
}

// RecreateDropIssuerOp recreates jwt_iss_drop under the same name, issuer
// claim, roles, and tenant binding with audience aud so its generation resets
// to 1 while its catalog ObjectID changes.
func (p JWTLoadPlan) RecreateDropIssuerOp(jwksURL, aud string) TxOp {
	spec := p.Issuer(JWTIssDrop)
	if aud == "" {
		aud = spec.Audience
	}
	quoted := make([]string, len(spec.Roles))
	for i, r := range spec.Roles {
		quoted[i] = "'" + r + "'"
	}
	sql := fmt.Sprintf("CREATE TOKEN ISSUER %s FOR '%s' WITH (jwks_url = '%s', audience = '%s', roles = ARRAY[%s], tenant_type = '%s', tenant_claim = '%s')",
		spec.Name, spec.Issuer, jwksURL, aud, strings.Join(quoted, ", "), spec.TenantType, spec.TenantClaim)
	return TxOp{
		Body: ExecuteTxBody{
			Mode:        BatchReadWrite(),
			Steps:       []history.Step{{SQL: sql}},
			Emits:       nil,
			Settlements: nil,
			Idempotency: opt.Some(BatchIdempotency{Key: DDLMarkerKey(JWTMarkerBase + 12), TTLSeconds: 0}),
			Limit:       0,
			Cut:         opt.None[BatchCut](),
			Sched:       opt.None[SchedFill](),
		},
	}
}

// MarkerInsertOp returns a batch inserting a marker row and a row into table
// for tenant ref with an optional idempotency key.
func MarkerInsertOp(tenant, table string, marker int64, rowID int64, val, idemKey string) TxOp {
	var idem opt.Val[BatchIdempotency]
	if idemKey != "" {
		idem = opt.Some(BatchIdempotency{Key: idemKey, TTLSeconds: 0})
	}
	return TxOp{
		Tenant: tenant,
		Body: ExecuteTxBody{
			Mode: BatchReadWrite(),
			Steps: []history.Step{
				MarkerStepIn(tenant, marker),
				{SQL: fmt.Sprintf("INSERT INTO %s (id, v) VALUES (%d, '%s')", table, rowID, val)},
			},
			Emits:       nil,
			Settlements: nil,
			Idempotency: idem,
			Limit:       0,
			Cut:         opt.None[BatchCut](),
			Sched:       opt.None[SchedFill](),
		},
	}
}

// EmitStrOp emits one event into jwt_s_str for JWTStrTenant0.
func EmitStrOp(marker int64) TxOp {
	return TxOp{
		Tenant: JWTStrTenant0,
		Body: ExecuteTxBody{
			Mode: BatchReadWrite(),
			Steps: []history.Step{
				MarkerStepIn(JWTStrTenant0, marker),
				{
					SQL:    "EMIT INTO " + ConsumerStreams[0].Name + " (type, payload) VALUES ($p1, $p2)",
					Params: []history.Value{history.StringValue("jwt-ev"), history.BytesValue([]byte{0x03})},
				},
			},
			Emits:       nil,
			Settlements: nil,
			Idempotency: opt.None[BatchIdempotency](),
			Limit:       0,
			Cut:         opt.None[BatchCut](),
			Sched:       opt.None[SchedFill](),
		},
	}
}
