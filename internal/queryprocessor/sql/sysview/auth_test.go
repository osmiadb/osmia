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
	s.keys[string(catalog.RoleKey(base))] = mustEnc(catalog.EncodeRoleRecord(catalog.RoleRecord{Name: base, MemberOf: []authz.RoleName{authz.RoleReadAll()}}))
	s.keys[string(catalog.RoleKey(app))] = mustEnc(catalog.EncodeRoleRecord(catalog.RoleRecord{Name: app, MemberOf: []authz.RoleName{base}}))

	grants := []catalog.GrantRecord{
		{Role: base, Privilege: authz.PrivCreateSchema, Target: catalog.GrantTarget{Kind: catalog.GrantTargetInstance}},
		{Role: base, Privilege: authz.PrivCreate, Target: catalog.GrantTarget{Kind: catalog.GrantTargetSchema, Schema: parseVN("billing")}},
		{Role: base, Privilege: authz.PrivAnyTenant, Target: catalog.GrantTarget{Kind: catalog.GrantTargetTenantType, Schema: parseVN("billing"), Object: parseVN("ws_id")}},
		{Role: app, Privilege: authz.PrivSelect, Target: catalog.GrantTarget{Kind: catalog.GrantTargetTable, Schema: parseVN("system"), Object: parseVN("tables")}},
	}
	for _, g := range grants {
		s.keys[string(catalog.GrantKey(g))] = mustEnc(catalog.EncodeGrantRecord(g))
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
	// system.token_issuers stays notBuilt.
	if catalog.SystemViewSpecOf(systemviews.TokenIssuers).Built {
		t.Error("system.token_issuers must remain notBuilt")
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
