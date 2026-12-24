package sysview

import (
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func TestAuthSystemViews(t *testing.T) {
	s := newState()
	mustEnc := func(b []byte, err error) []byte {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	parseRole := func(name string) authz.RoleName {
		r, err := authz.ParseRoleName(name)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	parseTok := func(name string) authz.TokenName {
		tn, err := authz.ParseTokenName(name)
		if err != nil {
			t.Fatal(err)
		}
		return tn
	}
	parseVN := func(name string) types.ValidName {
		vn, err := types.ParseName("object", name)
		if err != nil {
			t.Fatal(err)
		}
		return vn
	}

	base := parseRole("base")
	app := parseRole("app")
	s.keys[string(catalog.RoleKey(base))] = mustEnc(catalog.EncodeRoleRecord(catalog.RoleRecord{Name: base, MemberOf: []authz.RoleName{authz.RoleReadAll()}, RoleID: opt.Some(ids.ObjectID(1))}))
	s.keys[string(catalog.RoleKey(app))] = mustEnc(catalog.EncodeRoleRecord(catalog.RoleRecord{Name: app, MemberOf: []authz.RoleName{base}, RoleID: opt.Some(ids.ObjectID(2))}))

	grants := []catalog.GrantRecord{
		{Role: base, Privilege: authz.PrivCreateSchema, Target: catalog.InstanceGrantTarget()},
		{Role: base, Privilege: authz.PrivCreate, Target: catalog.SchemaGrantTarget(parseVN("billing"))},
		{Role: base, Privilege: authz.PrivAnyTenant, Target: catalog.TenantTypeGrantTarget(parseVN("billing"), parseVN("ws_id"))},
		{Role: app, Privilege: authz.PrivSelect, Target: catalog.TableGrantTarget(parseVN("system"), parseVN("tables"))},
	}
	for _, g := range grants {
		gk, err := catalog.GrantKey(g)
		if err != nil {
			t.Fatal(err)
		}
		s.keys[string(gk)] = mustEnc(catalog.EncodeGrantRecord(g))
	}

	sum := sha256.Sum256([]byte("secret-value-never-stored"))
	hexSum := hex.EncodeToString(sum[:])
	now := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	exp := now.Add(2 * time.Hour)
	used := now.Add(30 * time.Minute)
	s.keys[string(catalog.TokenKey(7))] = mustEnc(catalog.EncodeTokenRecord(catalog.TokenRecord{
		Name: parseTok("ci_key"), Role: app, Digest: authz.NewTokenDigest(sum), CreatedAt: now, ExpiresAt: opt.Some(exp), Generation: 1,
	}))

	c := s.context(t, "")
	c.Server.TokenLastUsed = func(id ids.ObjectID) (time.Time, bool) {
		if id == 7 {
			return used, true
		}
		return time.Time{}, false
	}

	wantRoles := []string{
		"'admin' | TRUE | [] | []",
		"'app' | FALSE | ['base'] | ['base', 'read_all']",
		"'base' | FALSE | ['read_all'] | ['read_all']",
		"'monitor' | TRUE | [] | []",
		"'read_all' | TRUE | [] | []",
	}
	if got := read(t, systemviews.Roles, c); !slices.Equal(got, wantRoles) {
		t.Errorf("system.roles =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(wantRoles, "\n"))
	}

	wantGrants := []string{
		"'app' | 'SELECT' | 'TABLE' | 'system' | 'tables'",
		"'base' | 'CREATE SCHEMA' | NULL | NULL | NULL",
		"'base' | 'CREATE' | 'SCHEMA' | 'billing' | NULL",
		"'base' | 'ANY TENANT' | 'TYPE' | 'billing' | 'ws_id'",
	}
	if got := read(t, systemviews.Grants, c); !slices.Equal(got, wantGrants) {
		t.Errorf("system.grants =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(wantGrants, "\n"))
	}

	wantTokens := []string{
		"'ci_key' | 'app' | '" + hexSum + "' | TIMESTAMP " + formatMicros(now) + " µs | TIMESTAMP " + formatMicros(exp) + " µs | TIMESTAMP " + formatMicros(used) + " µs",
	}
	if got := read(t, systemviews.Tokens, c); !slices.Equal(got, wantTokens) {
		t.Errorf("system.tokens =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(wantTokens, "\n"))
	}
	issName1, err := authz.ParseIssuerName("alpha_m2m")
	if err != nil {
		t.Fatal(err)
	}
	issName2, err := authz.ParseIssuerName("zeta_portal")
	if err != nil {
		t.Fatal(err)
	}
	issClaim, err := authz.ParseIssuerClaim("https://auth.example.com")
	if err != nil {
		t.Fatal(err)
	}
	jwksURL, err := authz.ParseJWKSURL("https://auth.example.com/.well-known/jwks.json")
	if err != nil {
		t.Fatal(err)
	}
	aud, err := authz.ParseAudience("osmia-portal")
	if err != nil {
		t.Fatal(err)
	}
	sub, err := authz.ParseSubject("svc-42")
	if err != nil {
		t.Fatal(err)
	}
	rc, err := authz.ParseClaimKey("osmia.roles")
	if err != nil {
		t.Fatal(err)
	}
	tc, err := authz.ParseClaimKey("workspace_id")
	if err != nil {
		t.Fatal(err)
	}
	s.keys[string(catalog.IssuerKey(20))] = mustEnc(catalog.EncodeTokenIssuerRecord(catalog.TokenIssuerRecord{
		Name:       issName2,
		Issuer:     issClaim,
		JWKSURL:    jwksURL,
		Audience:   aud,
		Roles:      []authz.RoleName{app, base},
		RoleClaim:  opt.Some(rc),
		Tenant:     opt.Some(catalog.IssuerTenantSpec{TypeName: catalog.IssuerTenantTypeName{Schema: parseVN("billing"), Type: parseVN("ws_id")}, Claim: tc}),
		Generation: 1,
	}))
	s.keys[string(catalog.IssuerKey(10))] = mustEnc(catalog.EncodeTokenIssuerRecord(catalog.TokenIssuerRecord{
		Name:       issName1,
		Issuer:     issClaim,
		JWKSURL:    jwksURL,
		Audience:   aud,
		Subject:    opt.Some(sub),
		Roles:      []authz.RoleName{app},
		Generation: 2,
	}))

	wantIssuers := []string{
		"'alpha_m2m' | 'https://auth.example.com' | 'https://auth.example.com/.well-known/jwks.json' | 'osmia-portal' | 'svc-42' | ['app'] | NULL | NULL | NULL",
		"'zeta_portal' | 'https://auth.example.com' | 'https://auth.example.com/.well-known/jwks.json' | 'osmia-portal' | NULL | ['app', 'base'] | 'osmia.roles' | 'billing.ws_id' | 'workspace_id'",
	}
	if got := read(t, systemviews.TokenIssuers, c); !slices.Equal(got, wantIssuers) {
		t.Errorf("system.token_issuers =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(wantIssuers, "\n"))
	}
	spec := catalog.SystemViewSpecOf(systemviews.TokenIssuers)
	if !spec.Built || spec.Category != authz.Category1B || spec.Source != catalog.SourceMetaOnly || !spec.AllowMode2 || spec.AllowMode1 || spec.AllowMode3 {
		t.Errorf("unexpected system.token_issuers spec: %+v", spec)
	}
	// system.token_issuer_stats is built and sorted by (name, node_id).
	if !catalog.SystemViewSpecOf(systemviews.TokenIssuerStats).Built {
		t.Error("system.token_issuer_stats must be built")
	}
	if got := read(t, systemviews.TokenIssuerStats, c); len(got) != 0 {
		t.Errorf("system.token_issuer_stats with nil callback = %v, want empty", got)
	}
	fetched := now.Add(45 * time.Minute)
	c.Server.TokenIssuerStats = func() []TokenIssuerStat {
		return []TokenIssuerStat{
			{Name: "zeta", NodeID: "local", JwksFetchFailing: true, JwksFetchedAt: opt.None[time.Time]()},
			{Name: "alpha", NodeID: "n2", JwksFetchFailing: false, JwksFetchedAt: opt.Some(fetched)},
			{Name: "alpha", NodeID: "n1", JwksFetchFailing: true, JwksFetchedAt: opt.Some(now)},
		}
	}
	wantStats := []string{
		"'alpha' | 'n1' | TRUE | TIMESTAMP " + formatMicros(now) + " µs",
		"'alpha' | 'n2' | FALSE | TIMESTAMP " + formatMicros(fetched) + " µs",
		"'zeta' | 'local' | TRUE | NULL",
	}
	if got := read(t, systemviews.TokenIssuerStats, c); !slices.Equal(got, wantStats) {
		t.Errorf("system.token_issuer_stats =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(wantStats, "\n"))
	}
}

func formatMicros(t time.Time) string {
	return string(appendInt(nil, int64(ids.EpochMicrosOf(t))))
}

func appendInt(dst []byte, v int64) []byte {
	if v == 0 {
		return append(dst, '0')
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return append(dst, buf[i:]...)
}
