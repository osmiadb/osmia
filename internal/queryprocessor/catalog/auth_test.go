package catalog

import (
	"crypto/sha256"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func mustRole(t testing.TB, s string) authz.RoleName {
	t.Helper()
	r, err := authz.ParseRoleName(s)
	if err != nil {
		t.Fatalf("ParseRoleName(%q): %v", s, err)
	}
	return r
}

func mustToken(t testing.TB, s string) authz.TokenName {
	t.Helper()
	tn, err := authz.ParseTokenName(s)
	if err != nil {
		t.Fatalf("ParseTokenName(%q): %v", s, err)
	}
	return tn
}

func mustValidName(t testing.TB, s string) types.ValidName {
	t.Helper()
	vn, err := types.ParseName("object", s)
	if err != nil {
		t.Fatalf("ParseName(%q): %v", s, err)
	}
	return vn
}

func TestAuthKeysAndRecordsRoundTrip(t *testing.T) {
	role := mustRole(t, "app_server")
	parent := mustRole(t, "billing_reader")
	rec := RoleRecord{Name: role, MemberOf: []authz.RoleName{parent}}
	rk := RoleKey(role)
	gotRole, err := DecodeRoleKey(rk)
	if err != nil || gotRole != role {
		t.Fatalf("DecodeRoleKey = (%v, %v), want %v", gotRole, err, role)
	}
	rb, err := EncodeRoleRecord(rec)
	if err != nil {
		t.Fatal(err)
	}
	gotRec, err := DecodeRoleRecord(rb)
	if err != nil || gotRec.Name != rec.Name || !slices.Equal(gotRec.MemberOf, rec.MemberOf) {
		t.Fatalf("DecodeRoleRecord = (%+v, %v), want %+v", gotRec, err, rec)
	}

	grants := []GrantRecord{
		{Role: role, Privilege: authz.PrivCreateSchema, Target: GrantTarget{Kind: GrantTargetInstance}},
		{Role: role, Privilege: authz.PrivAll, Target: GrantTarget{Kind: GrantTargetSchema, Schema: mustValidName(t, "billing")}},
		{Role: role, Privilege: authz.PrivCrossTenantSelect, Target: GrantTarget{Kind: GrantTargetTenantType, Schema: mustValidName(t, "billing"), Object: mustValidName(t, "workspace_id")}},
		{Role: role, Privilege: authz.PrivSelect, Target: GrantTarget{Kind: GrantTargetTable, Schema: mustValidName(t, "billing"), Object: mustValidName(t, "invoices")}},
		{Role: role, Privilege: authz.PrivEmitAsync, Target: GrantTarget{Kind: GrantTargetStream, Schema: mustValidName(t, "billing"), Object: mustValidName(t, "events")}},
		{Role: role, Privilege: authz.PrivRedrive, Target: GrantTarget{Kind: GrantTargetQueue, Schema: mustValidName(t, "billing"), Object: mustValidName(t, "jobs")}},
		{Role: role, Privilege: authz.PrivSeek, Target: GrantTarget{Kind: GrantTargetConsumer, Schema: mustValidName(t, "billing"), Object: mustValidName(t, "worker")}},
		{Role: role, Privilege: authz.PrivTrigger, Target: GrantTarget{Kind: GrantTargetSchedule, Schema: mustValidName(t, "billing"), Object: mustValidName(t, "daily")}},
	}
	for _, g := range grants {
		gk := GrantKey(g)
		gotG, err := DecodeGrantKey(gk)
		if err != nil || gotG != g {
			t.Errorf("DecodeGrantKey(%+v) = (%+v, %v)", g, gotG, err)
		}
		gb, err := EncodeGrantRecord(g)
		if err != nil {
			t.Fatalf("EncodeGrantRecord(%+v): %v", g, err)
		}
		gotGR, err := DecodeGrantRecord(gb)
		if err != nil || gotGR != g {
			t.Errorf("DecodeGrantRecord(%+v) = (%+v, %v)", g, gotGR, err)
		}
	}

	digest := authz.NewTokenDigest(sha256.Sum256([]byte("test-token-bytes")))
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	exp := now.Add(24 * time.Hour)
	tok := TokenRecord{
		Name:       mustToken(t, "ci_key"),
		Role:       role,
		Digest:     digest,
		CreatedAt:  now,
		ExpiresAt:  opt.Some(exp),
		Generation: 3,
	}
	tb, err := EncodeTokenRecord(tok)
	if err != nil {
		t.Fatal(err)
	}
	gotTok, err := DecodeTokenRecord(tb)
	if err != nil || gotTok != tok {
		t.Fatalf("DecodeTokenRecord = (%+v, %v), want %+v", gotTok, err, tok)
	}
	if id, err := DecodeTokenKey(TokenKey(42)); err != nil || id != 42 {
		t.Fatalf("DecodeTokenKey = (%d, %v), want 42", id, err)
	}
	gotDigest, err := DecodeTokenHashKey(TokenHashKey(digest))
	if err != nil || gotDigest != digest {
		t.Fatalf("DecodeTokenHashKey = (%v, %v)", gotDigest, err)
	}
	hb, err := EncodeTokenHashRecord(TokenHashRecord{TokenID: 42})
	if err != nil {
		t.Fatal(err)
	}
	gotH, err := DecodeTokenHashRecord(hb)
	if err != nil || gotH.TokenID != 42 {
		t.Fatalf("DecodeTokenHashRecord = (%+v, %v), want 42", gotH, err)
	}
}

func TestAuthSnapshotPrivilegesAndScanBytes(t *testing.T) {
	kv := map[string][]byte{}
	put := func(k, v []byte) { kv[string(k)] = v }
	mustEnc := func(b []byte, err error) []byte {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return b
	}

	nsID := ObjectID(2)
	ttID := ObjectID(10)
	put(NameKey(NoNamespace, "billing"), mustEnc(EncodeNameTarget(NameTarget{Kind: KindNamespace, ID: nsID})))
	put(DescriptorKey(nsID), mustEnc(EncodeDescriptor(&Namespace{ID: nsID})))
	put(NameKey(nsID, "workspace_id"), mustEnc(EncodeNameTarget(NameTarget{Kind: KindType, ID: ttID})))
	put(DescriptorKey(ttID), mustEnc(EncodeDescriptor(&NominalType{ID: ttID, Base: types.Of(types.String), IsTenant: true})))

	parent := mustRole(t, "base")
	child := mustRole(t, "worker")
	put(RoleKey(parent), mustEnc(EncodeRoleRecord(RoleRecord{Name: parent})))
	put(RoleKey(child), mustEnc(EncodeRoleRecord(RoleRecord{Name: child, MemberOf: []authz.RoleName{parent}})))

	billingSchema := mustValidName(t, "billing")
	invoicesTable := mustValidName(t, "invoices")
	wsType := mustValidName(t, "workspace_id")
	sysTables := mustValidName(t, "tables")

	schemaAll := GrantRecord{Role: parent, Privilege: authz.PrivAll, Target: GrantTarget{Kind: GrantTargetSchema, Schema: billingSchema}}
	ttGrant := GrantRecord{Role: parent, Privilege: authz.PrivAnyTenant, Target: GrantTarget{Kind: GrantTargetTenantType, Schema: billingSchema, Object: wsType}}
	sysGrant := GrantRecord{Role: parent, Privilege: authz.PrivSelect, Target: GrantTarget{Kind: GrantTargetTable, Schema: mustValidName(t, SystemName), Object: sysTables}}
	for _, g := range []GrantRecord{schemaAll, ttGrant, sysGrant} {
		put(GrantKey(g), mustEnc(EncodeGrantRecord(g)))
	}

	digest := authz.NewTokenDigest(sha256.Sum256([]byte("tok")))
	now := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	put(TokenKey(55), mustEnc(EncodeTokenRecord(TokenRecord{
		Name: mustToken(t, "app"), Role: child, Digest: digest, CreatedAt: now, Generation: 1,
	})))
	put(TokenHashKey(digest), mustEnc(EncodeTokenHashRecord(TokenHashRecord{TokenID: 55})))

	var wantBytes int64
	for _, v := range kv {
		// Name keys (0x09) are not in SizeSpans.
		_ = v
	}
	for _, sp := range SizeSpans() {
		if err := scanOf(kv)(sp.Start, sp.End, func(_, v []byte) error {
			wantBytes += int64(len(v))
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	gotBytes, err := scanOf(kv).Bytes()
	if err != nil || gotBytes != wantBytes || wantBytes == 0 {
		t.Fatalf("Scan.Bytes = (%d, %v), want %d (>0)", gotBytes, err, wantBytes)
	}

	v := NewVersions().Take(1)
	snap, err := v.Auth(scanOf(kv))
	if err != nil {
		t.Fatal(err)
	}
	entry, ok := snap.LookupTokenByDigest(digest)
	if !ok || entry.ID != 55 || entry.Generation != 1 {
		t.Fatalf("LookupTokenByDigest = (%+v, %v)", entry, ok)
	}
	expanded := snap.ExpandRoles([]authz.RoleName{child})
	if !slices.Equal(expanded, []authz.RoleName{parent, child}) {
		t.Fatalf("ExpandRoles = %v, want [%v %v]", expanded, parent, child)
	}
	// Schema ALL covers table EMIT/SELECT/JOB/etc. in billing, but NOT ON TENANT TYPE.
	if !snap.HasPrivilege(expanded, authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: authz.TableTarget(billingSchema, invoicesTable)}) {
		t.Error("expected schema ALL to grant SELECT on billing.invoices")
	}
	if !snap.HasPrivilege(expanded, authz.RequiredPrivilege{Privilege: authz.PrivAnyTenant, Target: authz.TenantTypeTarget(ids.TenantTypeID(ttID))}) {
		t.Error("expected explicit ANY TENANT on billing.workspace_id")
	}
	if snap.HasPrivilege(expanded, authz.RequiredPrivilege{Privilege: authz.PrivPurge, Target: authz.TenantTypeTarget(ids.TenantTypeID(ttID))}) {
		t.Error("schema ALL must not grant PURGE on TENANT TYPE")
	}
	if !snap.HasPrivilege(expanded, authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: authz.SystemViewTarget(sysTables)}) {
		t.Error("expected explicit GRANT SELECT ON TABLE system.tables to match SystemViewTarget")
	}
	// Built-in read_all covers user SELECT and CROSS TENANT SELECT, not INSERT or ANY TENANT.
	readAll := snap.ExpandRoles([]authz.RoleName{authz.RoleReadAll()})
	if !snap.HasPrivilege(readAll, authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: authz.ScheduleTarget(billingSchema, mustValidName(t, "daily"))}) {
		t.Error("expected read_all to grant SELECT on schedules")
	}
	if !snap.HasPrivilege(readAll, authz.RequiredPrivilege{Privilege: authz.PrivCrossTenantSelect, Target: authz.TenantTypeTarget(ids.TenantTypeID(ttID))}) {
		t.Error("expected read_all to grant CROSS TENANT SELECT")
	}
	if snap.HasPrivilege(readAll, authz.RequiredPrivilege{Privilege: authz.PrivInsert, Target: authz.TableTarget(billingSchema, invoicesTable)}) {
		t.Error("read_all must not grant INSERT")
	}
	if snap.HasPrivilege(readAll, authz.RequiredPrivilege{Privilege: authz.PrivAnyTenant, Target: authz.TenantTypeTarget(ids.TenantTypeID(ttID))}) {
		t.Error("read_all must not grant ANY TENANT")
	}
}

func TestDecodeAuthRejectsOversizedRecords(t *testing.T) {
	big := make([]byte, AuthValueMaxBytes+1)
	if _, err := DecodeRoleRecord(big); err == nil {
		t.Error("expected oversized RoleRecord error")
	}
	if _, err := DecodeGrantRecord(big); err == nil {
		t.Error("expected oversized GrantRecord error")
	}
	if _, err := DecodeTokenRecord(big); err == nil {
		t.Error("expected oversized TokenRecord error")
	}
	if _, err := DecodeTokenHashRecord(big); err == nil {
		t.Error("expected oversized TokenHashRecord error")
	}
}

func TestRoleGraphMaxDepthAndCycles(t *testing.T) {
	a, b, c := mustRole(t, "a"), mustRole(t, "b"), mustRole(t, "c")
	roles := map[authz.RoleName]RoleRecord{
		a: {Name: a},
		b: {Name: b, MemberOf: []authz.RoleName{a}},
		c: {Name: c, MemberOf: []authz.RoleName{b}},
	}
	if d, ok := RoleGraphMaxDepth(roles); !ok || d != 2 {
		t.Fatalf("RoleGraphMaxDepth = (%d, %v), want (2, true)", d, ok)
	}
	roles[a] = RoleRecord{Name: a, MemberOf: []authz.RoleName{c}}
	if _, ok := RoleGraphMaxDepth(roles); ok {
		t.Fatal("expected cycle detection")
	}
}
