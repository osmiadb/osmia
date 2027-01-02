package catalog

import (
	"bytes"
	"crypto/sha256"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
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
	rec := RoleRecord{Name: role, MemberOf: []authz.RoleName{parent}, RoleID: opt.Some(ids.ObjectID(11))}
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
	if err != nil || gotRec.Name != rec.Name || gotRec.RoleID != rec.RoleID || !slices.Equal(gotRec.MemberOf, rec.MemberOf) {
		t.Fatalf("DecodeRoleRecord = (%+v, %v), want %+v", gotRec, err, rec)
	}

	grants := []GrantRecord{
		{Role: role, Privilege: authz.PrivCreateSchema, Target: InstanceGrantTarget()},
		{Role: role, Privilege: authz.PrivAll, Target: SchemaGrantTarget(mustValidName(t, "billing"))},
		{Role: role, Privilege: authz.PrivCrossTenantSelect, Target: TenantTypeGrantTarget(mustValidName(t, "billing"), mustValidName(t, "workspace_id"))},
		{Role: role, Privilege: authz.PrivSelect, Target: TableGrantTarget(mustValidName(t, "billing"), mustValidName(t, "invoices"))},
		{Role: role, Privilege: authz.PrivEmitAsync, Target: StreamGrantTarget(mustValidName(t, "billing"), mustValidName(t, "events"))},
		{Role: role, Privilege: authz.PrivRedrive, Target: QueueGrantTarget(mustValidName(t, "billing"), mustValidName(t, "jobs"))},
		{Role: role, Privilege: authz.PrivConsume, Target: ConsumerGrantTarget(mustValidName(t, "billing"), mustValidName(t, "worker"))},
		{Role: role, Privilege: authz.PrivSelect, Target: EventGrantTarget(mustValidName(t, "billing"), mustValidName(t, "order_paid"))},
		{Role: role, Privilege: authz.PrivEmit, Target: EventGrantTarget(mustValidName(t, "billing"), mustValidName(t, "order_paid"))},
		{Role: role, Privilege: authz.PrivTruncate, Target: EventGrantTarget(mustValidName(t, "billing"), mustValidName(t, "order_paid"))},
	}
	for _, g := range grants {
		gk, err := GrantKey(g)
		if err != nil {
			t.Fatalf("GrantKey(%+v): %v", g, err)
		}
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
	if _, err := GrantKey(GrantRecord{}); err == nil {
		t.Error("expected GrantKey(GrantRecord{}) to return an error")
	}
	if _, err := GrantKey(GrantRecord{Role: role, Privilege: authz.PrivAnyTenant, Target: TableGrantTarget(mustValidName(t, "billing"), mustValidName(t, "invoices"))}); err == nil {
		t.Error("expected GrantKey with mismatched privilege/target to return an error")
	}
	if GrantTargetKind(8).Valid() {
		t.Error("GrantTargetKind(8).Valid() = true, want false (slot 8 reserved)")
	}
	if GrantTargetEvent != 9 {
		t.Fatalf("GrantTargetEvent = %d, want 9", GrantTargetEvent)
	}
	eventGrant := GrantRecord{Role: role, Privilege: authz.PrivSelect, Target: EventGrantTarget(mustValidName(t, "billing"), mustValidName(t, "order_paid"))}
	eventGrantKey, err := GrantKey(eventGrant)
	if err != nil {
		t.Fatalf("GrantKey(event): %v", err)
	}
	kindOffset := len(keys.Grant.Tag()) + len(role.String()) + 1
	if eventGrantKey[kindOffset] != 9 {
		t.Fatalf("event grant key target-kind byte = %d, want 9", eventGrantKey[kindOffset])
	}
	reservedGrantKey := bytes.Clone(eventGrantKey)
	reservedGrantKey[kindOffset] = 8
	if _, err := DecodeGrantKey(reservedGrantKey); err == nil {
		t.Error("DecodeGrantKey accepted reserved target-kind byte 8")
	}
	for _, priv := range []authz.Privilege{authz.PrivSelect, authz.PrivEmit, authz.PrivTruncate} {
		if !PrivilegeAllowedOn(priv, GrantTargetEvent) {
			t.Errorf("PrivilegeAllowedOn(%s, GrantTargetEvent) = false, want true", priv)
		}
	}
	for _, priv := range []authz.Privilege{
		authz.PrivAll,
		authz.PrivSubscribe,
		authz.PrivEmitAsync,
		authz.PrivConsume,
		authz.PrivRedrive,
		authz.PrivPause,
		authz.PrivInsert,
		authz.PrivUpdate,
		authz.PrivDelete,
		authz.PrivJob,
	} {
		if PrivilegeAllowedOn(priv, GrantTargetEvent) {
			t.Errorf("PrivilegeAllowedOn(%s, GrantTargetEvent) = true, want false", priv)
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
	put(RoleKey(parent), mustEnc(EncodeRoleRecord(RoleRecord{Name: parent, RoleID: opt.Some(ids.ObjectID(1))})))
	put(RoleKey(child), mustEnc(EncodeRoleRecord(RoleRecord{Name: child, MemberOf: []authz.RoleName{parent}, RoleID: opt.Some(ids.ObjectID(2))})))

	billingSchema := mustValidName(t, "billing")
	invoicesTable := mustValidName(t, "invoices")
	wsType := mustValidName(t, "workspace_id")
	sysTables := mustValidName(t, "tables")

	schemaAll := GrantRecord{Role: parent, Privilege: authz.PrivAll, Target: SchemaGrantTarget(billingSchema)}
	ttGrant := GrantRecord{Role: parent, Privilege: authz.PrivAnyTenant, Target: TenantTypeGrantTarget(billingSchema, wsType)}
	sysGrant := GrantRecord{Role: parent, Privilege: authz.PrivSelect, Target: TableGrantTarget(mustValidName(t, SystemName), sysTables)}
	for _, g := range []GrantRecord{schemaAll, ttGrant, sysGrant} {
		put(mustEnc(GrantKey(g)), mustEnc(EncodeGrantRecord(g)))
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
	if snap.HasPrivilege(expanded, authz.RequiredPrivilege{Privilege: authz.PrivCreateSchema, Target: authz.SchemaTarget(billingSchema)}) {
		t.Error("schema ALL must not grant CREATE SCHEMA on SchemaTarget")
	}
	if snap.HasPrivilege(expanded, authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: authz.SchemaTarget(billingSchema)}) {
		t.Error("schema ALL must not grant SELECT on SchemaTarget")
	}
	if snap.HasPrivilege(expanded, authz.RequiredPrivilege{Privilege: authz.PrivAnyTenant, Target: authz.TableTarget(billingSchema, invoicesTable)}) {
		t.Error("schema ALL must not grant ANY TENANT on TableTarget")
	}
	if !snap.HasPrivilege(expanded, authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: authz.SystemViewTarget(sysTables)}) {
		t.Error("expected explicit GRANT SELECT ON TABLE system.tables to match SystemViewTarget")
	}
	// Built-in read_all covers user SELECT and CROSS TENANT SELECT, not system tables, INSERT, or ANY TENANT.
	readAll := snap.ExpandRoles([]authz.RoleName{authz.RoleReadAll()})
	if snap.HasPrivilege(readAll, authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: authz.TableTarget(systemSchemaName, sysTables)}) {
		t.Error("read_all must not grant SELECT on TableTarget(system, ...)")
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
	if d, ok := RoleGraphMaxDepth(nil); !ok || d != 0 {
		t.Fatalf("RoleGraphMaxDepth(nil) = (%d, %v), want (0, true)", d, ok)
	}
	a, b, c := mustRole(t, "a"), mustRole(t, "b"), mustRole(t, "c")
	if d, ok := RoleGraphMaxDepth(map[authz.RoleName]RoleRecord{a: {Name: a}}); !ok || d != 1 {
		t.Fatalf("RoleGraphMaxDepth(single) = (%d, %v), want (1, true)", d, ok)
	}
	roles := map[authz.RoleName]RoleRecord{
		a: {Name: a},
		b: {Name: b, MemberOf: []authz.RoleName{a}},
		c: {Name: c, MemberOf: []authz.RoleName{b}},
	}
	if d, ok := RoleGraphMaxDepth(roles); !ok || d != 3 {
		t.Fatalf("RoleGraphMaxDepth = (%d, %v), want (3, true)", d, ok)
	}
	roles[a] = RoleRecord{Name: a, MemberOf: []authz.RoleName{c}}
	if _, ok := RoleGraphMaxDepth(roles); ok {
		t.Fatal("expected cycle detection")
	}
}

func TestRoleRecordRoleIDValidationAndHasRolesPrivilege(t *testing.T) {
	user := mustRole(t, "worker")
	admin := authz.RoleAdmin()
	if _, err := EncodeRoleRecord(RoleRecord{Name: admin, BuiltIn: true, RoleID: opt.Some(ids.ObjectID(5))}); err == nil {
		t.Fatal("EncodeRoleRecord accepted built-in role with RoleID")
	}
	if _, err := EncodeRoleRecord(RoleRecord{Name: user}); err == nil {
		t.Fatal("EncodeRoleRecord accepted user role without RoleID")
	}
	if _, err := EncodeRoleRecord(RoleRecord{Name: user, RoleID: opt.Some(ids.ObjectID(0))}); err == nil {
		t.Fatal("EncodeRoleRecord accepted user role with Some(0)")
	}
	if b, err := marshal(&internalv1.RoleRecord{Name: admin.String(), BuiltIn: true, RoleId: 5}); err != nil {
		t.Fatal(err)
	} else if _, err := DecodeRoleRecord(b); err == nil {
		t.Fatal("DecodeRoleRecord accepted built-in role with RoleID")
	}
	if b, err := marshal(&internalv1.RoleRecord{Name: user.String(), BuiltIn: false, RoleId: 0}); err != nil {
		t.Fatal(err)
	} else if _, err := DecodeRoleRecord(b); err == nil {
		t.Fatal("DecodeRoleRecord accepted user role with role_id=0")
	}
	encodedUser, err := EncodeRoleRecord(RoleRecord{Name: user, RoleID: opt.Some(ids.ObjectID(42))})
	if err != nil {
		t.Fatal(err)
	}
	decodedUser, err := DecodeRoleRecord(encodedUser)
	if err != nil || decodedUser.RoleID != opt.Some(ids.ObjectID(42)) {
		t.Fatalf("DecodeRoleRecord(user) = (%+v, %v), want RoleID Some(42)", decodedUser, err)
	}

	kv := map[string][]byte{}
	mustEnc := func(b []byte, err error) []byte {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	recreated := mustRole(t, "recreated")
	other := mustRole(t, "other")
	kv[string(RoleKey(recreated))] = mustEnc(EncodeRoleRecord(RoleRecord{Name: recreated, RoleID: opt.Some(ids.ObjectID(20))}))
	kv[string(RoleKey(other))] = mustEnc(EncodeRoleRecord(RoleRecord{Name: other, RoleID: opt.Some(ids.ObjectID(30))}))
	pub, tbl := mustValidName(t, "public"), mustValidName(t, "items")
	g := GrantRecord{Role: recreated, Privilege: authz.PrivSelect, Target: TableGrantTarget(pub, tbl)}
	kv[string(mustEnc(GrantKey(g)))] = mustEnc(EncodeGrantRecord(g))
	gOther := GrantRecord{Role: other, Privilege: authz.PrivSelect, Target: TableGrantTarget(pub, tbl)}
	kv[string(mustEnc(GrantKey(gOther)))] = mustEnc(EncodeGrantRecord(gOther))

	snap, err := NewVersions().Take(1).Auth(scanOf(kv))
	if err != nil {
		t.Fatal(err)
	}
	req := authz.RequiredPrivilege{Privilege: authz.PrivSelect, Target: authz.TableTarget(pub, tbl)}
	if !snap.HasRolesPrivilege([]RoleIdentity{{Name: admin}}, req) {
		t.Error("built-in admin with None RoleID should hold SELECT")
	}
	if snap.HasRolesPrivilege([]RoleIdentity{{Name: admin, RoleID: opt.Some(ids.ObjectID(1))}}, req) {
		t.Error("built-in admin with Some RoleID must be rejected")
	}
	if !snap.HasRolesPrivilege([]RoleIdentity{{Name: recreated, RoleID: opt.Some(ids.ObjectID(20))}}, req) {
		t.Error("matching RoleID should hold SELECT")
	}
	if snap.HasRolesPrivilege([]RoleIdentity{{Name: recreated, RoleID: opt.Some(ids.ObjectID(10))}}, req) {
		t.Error("stale RoleID after DROP+CREATE ROLE must be rejected")
	}
	if snap.HasRolesPrivilege([]RoleIdentity{{Name: recreated}}, req) {
		t.Error("missing RoleID for user role must be rejected")
	}
	if snap.HasRolesPrivilege([]RoleIdentity{{Name: recreated, RoleID: opt.Some(ids.ObjectID(0))}}, req) {
		t.Error("zero RoleID for user role must be rejected")
	}
	if !snap.HasRolesPrivilege([]RoleIdentity{
		{Name: recreated, RoleID: opt.Some(ids.ObjectID(10))},
		{Name: other, RoleID: opt.Some(ids.ObjectID(30))},
	}, req) {
		t.Error("valid sibling role should grant SELECT even when another role has stale RoleID")
	}

	// Transitive inheritance: child -> mid -> parent, where parent holds SELECT.
	parent := mustRole(t, "parent")
	mid := mustRole(t, "mid")
	child := mustRole(t, "child")
	kv[string(RoleKey(parent))] = mustEnc(EncodeRoleRecord(RoleRecord{Name: parent, RoleID: opt.Some(ids.ObjectID(40))}))
	kv[string(RoleKey(mid))] = mustEnc(EncodeRoleRecord(RoleRecord{Name: mid, MemberOf: []authz.RoleName{parent}, RoleID: opt.Some(ids.ObjectID(41))}))
	kv[string(RoleKey(child))] = mustEnc(EncodeRoleRecord(RoleRecord{Name: child, MemberOf: []authz.RoleName{mid}, RoleID: opt.Some(ids.ObjectID(42))}))
	gParent := GrantRecord{Role: parent, Privilege: authz.PrivSelect, Target: TableGrantTarget(pub, tbl)}
	kv[string(mustEnc(GrantKey(gParent)))] = mustEnc(EncodeGrantRecord(gParent))

	tSnap, err := NewVersions().Take(2).Auth(scanOf(kv))
	if err != nil {
		t.Fatal(err)
	}
	if !tSnap.HasRolesPrivilege([]RoleIdentity{{Name: child, RoleID: opt.Some(ids.ObjectID(42))}}, req) {
		t.Error("child with matching RoleID should inherit parent SELECT transitively via mid")
	}
	if tSnap.HasRolesPrivilege([]RoleIdentity{{Name: child, RoleID: opt.Some(ids.ObjectID(9))}}, req) {
		t.Error("child with stale RoleID must not inherit parent SELECT transitively")
	}
	// Recreate parent with a strictly newer RoleID; old parent ID must be rejected
	// while new parent ID succeeds, and mid with a stale ID must be rejected.
	kv[string(RoleKey(parent))] = mustEnc(EncodeRoleRecord(RoleRecord{Name: parent, RoleID: opt.Some(ids.ObjectID(50))}))
	rSnap, err := NewVersions().Take(3).Auth(scanOf(kv))
	if err != nil {
		t.Fatal(err)
	}
	if rSnap.HasRolesPrivilege([]RoleIdentity{{Name: parent, RoleID: opt.Some(ids.ObjectID(40))}}, req) {
		t.Error("recreated parent queried with old RoleID must be rejected")
	}
	if !rSnap.HasRolesPrivilege([]RoleIdentity{{Name: parent, RoleID: opt.Some(ids.ObjectID(50))}}, req) {
		t.Error("recreated parent queried with new RoleID should hold SELECT")
	}
	if rSnap.HasRolesPrivilege([]RoleIdentity{{Name: mid, RoleID: opt.Some(ids.ObjectID(11))}}, req) {
		t.Error("mid with stale RoleID must not inherit parent SELECT")
	}
}

func TestAuthSnapshotObjectIdentityAcrossVersionsAndSingleNamespaceScan(t *testing.T) {
	mustEnc := func(b []byte, err error) []byte {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	makeCountingScan := func(kv map[string][]byte) (Scan, *int, *int, *int) {
		var total, rootNames, descScans int
		rootSpan := keyspace.NameGroupSpan(NoNamespace)
		descSpan := keyspace.DescriptorSpan()
		sc := Scan(func(lower, upper []byte, fn func(key, value []byte) error) error {
			total++
			if bytes.Equal(lower, rootSpan.Start) && bytes.Equal(upper, rootSpan.End) {
				rootNames++
			}
			if bytes.Equal(lower, descSpan.Start) && bytes.Equal(upper, descSpan.End) {
				descScans++
			}
			return scanOf(kv)(lower, upper, fn)
		})
		return sc, &total, &rootNames, &descScans
	}

	const (
		nsID       ObjectID = 2
		tableID    ObjectID = 10
		streamID   ObjectID = 11
		queueID    ObjectID = 12
		consumerID ObjectID = 13
		eventID    ObjectID = 17
		plainType  ObjectID = 15
		tenantType ObjectID = 16
	)

	kv1 := map[string][]byte{}
	put := func(kv map[string][]byte, k, v []byte) { kv[string(k)] = v }
	put(kv1, NameKey(NoNamespace, "billing"), mustEnc(EncodeNameTarget(NameTarget{Kind: KindNamespace, ID: nsID})))
	put(kv1, NameKey(nsID, "invoices"), mustEnc(EncodeNameTarget(NameTarget{Kind: KindTable, ID: tableID})))
	put(kv1, NameKey(nsID, "events"), mustEnc(EncodeNameTarget(NameTarget{Kind: KindStream, ID: streamID})))
	put(kv1, NameKey(nsID, "jobs"), mustEnc(EncodeNameTarget(NameTarget{Kind: KindQueue, ID: queueID})))
	put(kv1, NameKey(nsID, "worker"), mustEnc(EncodeNameTarget(NameTarget{Kind: KindConsumer, ID: consumerID})))
	put(kv1, NameKey(nsID, "audit_ev"), mustEnc(EncodeNameTarget(NameTarget{Kind: KindEvent, ID: eventID})))
	put(kv1, NameKey(nsID, "currency"), mustEnc(EncodeNameTarget(NameTarget{Kind: KindType, ID: plainType})))
	put(kv1, NameKey(nsID, "workspace_id"), mustEnc(EncodeNameTarget(NameTarget{Kind: KindType, ID: tenantType})))
	put(kv1, DescriptorKey(tenantType), mustEnc(EncodeDescriptor(&NominalType{ID: tenantType, Base: types.Of(types.String), IsTenant: true})))

	// Without tenant-type grants or issuers, LoadAuthSnapshot still scans
	// Names(NoNamespace) once to populate schemaNames and objectIdentities,
	// without scanning DescriptorSpan.
	versions := NewVersions()
	sc1, total1, rootNames1, descScans1 := makeCountingScan(kv1)
	snap1, err := versions.Take(1).Auth(sc1)
	if err != nil {
		t.Fatalf("v1 Auth: %v", err)
	}
	if *rootNames1 != 1 || *descScans1 != 0 {
		t.Fatalf("v1 scans: rootNames=%d descScans=%d, want (1, 0)", *rootNames1, *descScans1)
	}

	billing := mustValidName(t, "billing")
	if got, ok := snap1.SchemaTargetByID(nsID); !ok || got != authz.SchemaTarget(billing) {
		t.Fatalf("v1 SchemaTargetByID(%d) = (%v, %t), want (%v, true)", nsID, got, ok, authz.SchemaTarget(billing))
	}
	wantV1 := []struct {
		id   ObjectID
		name string
		kind authz.TargetKind
	}{
		{tableID, "invoices", authz.TargetKindTable},
		{streamID, "events", authz.TargetKindStream},
		{queueID, "jobs", authz.TargetKindQueue},
		{consumerID, "worker", authz.TargetKindConsumer},
		{eventID, "audit_ev", authz.TargetKindEvent},
	}
	for _, tc := range wantV1 {
		got, ok := snap1.ObjectIdentityByID(tc.id)
		want := authz.CatalogObjectIdentity{
			SchemaID: nsID,
			Schema:   billing,
			Name:     mustValidName(t, tc.name),
			Kind:     tc.kind,
		}
		if !ok || got != want || !got.PrivilegeTarget().Valid() {
			t.Fatalf("v1 ObjectIdentityByID(%d) = (%+v, %t), want (%+v, true)", tc.id, got, ok, want)
		}
	}
	if _, ok := snap1.ObjectIdentityByID(nsID); ok {
		t.Fatal("v1 ObjectIdentityByID unexpectedly returned namespace")
	}
	if _, ok := snap1.ObjectIdentityByID(plainType); ok {
		t.Fatal("v1 ObjectIdentityByID unexpectedly returned plain type")
	}
	if _, ok := snap1.ObjectIdentityByID(tenantType); ok {
		t.Fatal("v1 ObjectIdentityByID unexpectedly returned tenant type")
	}

	// 10,000 repeated lookups must perform zero additional Scan calls.
	beforeLookups := *total1
	for range 10_000 {
		if _, ok := snap1.ObjectIdentityByID(tableID); !ok {
			t.Fatal("ObjectIdentityByID(tableID) missing")
		}
		if _, ok := snap1.SchemaTargetByID(nsID); !ok {
			t.Fatal("SchemaTargetByID(nsID) missing")
		}
	}
	if *total1 != beforeLookups {
		t.Fatalf("lookups triggered %d storage scans, want 0", *total1-beforeLookups)
	}

	// With both a tenant-type grant and a tenant-type issuer, LoadAuthSnapshot
	// reuses the same single namespace scan.
	kvIssuer := make(map[string][]byte, len(kv1)+2)
	for k, v := range kv1 {
		kvIssuer[k] = v
	}
	ttGrant := GrantRecord{Role: authz.RoleReadAll(), Privilege: authz.PrivCrossTenantSelect, Target: TenantTypeGrantTarget(billing, mustValidName(t, "workspace_id"))}
	put(kvIssuer, mustEnc(GrantKey(ttGrant)), mustEnc(EncodeGrantRecord(ttGrant)))
	issName, err := authz.ParseIssuerName("idp")
	if err != nil {
		t.Fatal(err)
	}
	issClaim, err := authz.ParseIssuerClaim("https://idp.example")
	if err != nil {
		t.Fatal(err)
	}
	jwksURL, err := authz.ParseJWKSURL("https://idp.example/jwks")
	if err != nil {
		t.Fatal(err)
	}
	aud, err := authz.ParseAudience("osmia")
	if err != nil {
		t.Fatal(err)
	}
	claimKey, err := authz.ParseClaimKey("ws")
	if err != nil {
		t.Fatal(err)
	}
	put(kvIssuer, IssuerKey(20), mustEnc(EncodeTokenIssuerRecord(TokenIssuerRecord{
		Name:       issName,
		Issuer:     issClaim,
		JWKSURL:    jwksURL,
		Audience:   aud,
		Roles:      []authz.RoleName{authz.RoleReadAll()},
		Tenant:     opt.Some(IssuerTenantSpec{TypeName: IssuerTenantTypeName{Schema: billing, Type: mustValidName(t, "workspace_id")}, Claim: claimKey}),
		Generation: 1,
	})))
	scIss, _, rootNamesIss, descScansIss := makeCountingScan(kvIssuer)
	snapIss, err := LoadAuthSnapshot(scIss)
	if err != nil {
		t.Fatalf("LoadAuthSnapshot with tenant grant and issuer: %v", err)
	}
	if *rootNamesIss != 1 || *descScansIss != 1 {
		t.Fatalf("tenant grant+issuer scans: rootNames=%d descScans=%d, want (1, 1)", *rootNamesIss, *descScansIss)
	}
	if got, ok := snapIss.ObjectIdentityByID(tableID); !ok || got.Name != mustValidName(t, "invoices") {
		t.Fatalf("snapIss ObjectIdentityByID(%d) = (%+v, %t), want billing.invoices", tableID, got, ok)
	}
	if !snapIss.HasPrivilege([]authz.RoleName{authz.RoleReadAll()}, authz.RequiredPrivilege{Privilege: authz.PrivCrossTenantSelect, Target: authz.TenantTypeTarget(ids.TenantTypeID(tenantType))}) {
		t.Fatal("snapIss missing tenant-type privilege")
	}

	// Version 2: rename namespace billing -> finance and rename all 5 objects.
	kv2 := map[string][]byte{}
	put(kv2, NameKey(NoNamespace, "finance"), mustEnc(EncodeNameTarget(NameTarget{Kind: KindNamespace, ID: nsID})))
	put(kv2, NameKey(nsID, "bills"), mustEnc(EncodeNameTarget(NameTarget{Kind: KindTable, ID: tableID})))
	put(kv2, NameKey(nsID, "stream_v2"), mustEnc(EncodeNameTarget(NameTarget{Kind: KindStream, ID: streamID})))
	put(kv2, NameKey(nsID, "queue_v2"), mustEnc(EncodeNameTarget(NameTarget{Kind: KindQueue, ID: queueID})))
	put(kv2, NameKey(nsID, "consumer_v2"), mustEnc(EncodeNameTarget(NameTarget{Kind: KindConsumer, ID: consumerID})))
	put(kv2, NameKey(nsID, "event_v2"), mustEnc(EncodeNameTarget(NameTarget{Kind: KindEvent, ID: eventID})))
	sc2, _, _, _ := makeCountingScan(kv2)
	snap2, err := versions.Take(2).Auth(sc2)
	if err != nil {
		t.Fatalf("v2 Auth: %v", err)
	}
	finance := mustValidName(t, "finance")
	if got, ok := snap2.SchemaTargetByID(nsID); !ok || got != authz.SchemaTarget(finance) {
		t.Fatalf("v2 SchemaTargetByID(%d) = (%v, %t), want (%v, true)", nsID, got, ok, authz.SchemaTarget(finance))
	}
	for _, tc := range []struct {
		id   ObjectID
		name string
		kind authz.TargetKind
	}{
		{tableID, "bills", authz.TargetKindTable},
		{streamID, "stream_v2", authz.TargetKindStream},
		{queueID, "queue_v2", authz.TargetKindQueue},
		{consumerID, "consumer_v2", authz.TargetKindConsumer},
		{eventID, "event_v2", authz.TargetKindEvent},
	} {
		got, ok := snap2.ObjectIdentityByID(tc.id)
		want := authz.CatalogObjectIdentity{
			SchemaID: nsID,
			Schema:   finance,
			Name:     mustValidName(t, tc.name),
			Kind:     tc.kind,
		}
		if !ok || got != want {
			t.Fatalf("v2 ObjectIdentityByID(%d) = (%+v, %t), want (%+v, true)", tc.id, got, ok, want)
		}
	}
	// Earlier snapshot remains immutable.
	if got, ok := snap1.SchemaTargetByID(nsID); !ok || got != authz.SchemaTarget(billing) {
		t.Fatalf("v1 SchemaTargetByID mutated: (%v, %t)", got, ok)
	}
	if got, ok := snap1.ObjectIdentityByID(tableID); !ok || got.Schema != billing || got.Name != mustValidName(t, "invoices") {
		t.Fatalf("v1 ObjectIdentityByID mutated: (%+v, %t)", got, ok)
	}

	// Version 3: drop objects and namespace.
	kv3 := map[string][]byte{}
	sc3, _, _, _ := makeCountingScan(kv3)
	snap3, err := versions.Take(3).Auth(sc3)
	if err != nil {
		t.Fatalf("v3 Auth: %v", err)
	}
	if _, ok := snap3.SchemaTargetByID(nsID); ok {
		t.Fatal("v3 SchemaTargetByID returned dropped namespace")
	}
	for _, id := range []ObjectID{tableID, streamID, queueID, consumerID, eventID} {
		if _, ok := snap3.ObjectIdentityByID(id); ok {
			t.Fatalf("v3 ObjectIdentityByID(%d) returned dropped object", id)
		}
	}
	if _, ok := snap2.ObjectIdentityByID(tableID); !ok {
		t.Fatal("v2 ObjectIdentityByID mutated after v3 drop")
	}
}

func TestSizeSpansDerivedFromCountsTowardCatalogMaxBytes(t *testing.T) {
	for _, k := range keys.Kinds() {
		if !k.Catalog() && countsTowardCatalogMaxBytes.Get(k) {
			t.Errorf("non-catalog kind %s unexpectedly counts toward CatalogMaxBytes", k.Name())
		}
	}
	want := []keyspace.Span{
		keyspace.DescriptorSpan(),
		RoleSpan(),
		GrantSpan(),
		TokenSpan(),
		IssuerSpan(),
		TokenHashSpan(),
	}
	got := SizeSpans()
	if !slices.EqualFunc(got, want, func(a, b keyspace.Span) bool {
		return bytes.Equal(a.Start, b.Start) && bytes.Equal(a.End, b.End)
	}) {
		t.Fatalf("SizeSpans() =\n got: %x\nwant: %x", got, want)
	}
}
