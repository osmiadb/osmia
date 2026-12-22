package ddl

import (
	"crypto/sha256"
	"fmt"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func newMemTxn() *memTxn { return &memTxn{keys: map[string][]byte{}} }

func mustAuthRole(t *testing.T, s string) authz.RoleName {
	t.Helper()
	r, err := authz.ParseRoleName(s)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func mustAuthToken(t *testing.T, s string) authz.TokenName {
	t.Helper()
	tn, err := authz.ParseTokenName(s)
	if err != nil {
		t.Fatal(err)
	}
	return tn
}

func mustVN(t *testing.T, s string) types.ValidName {
	t.Helper()
	vn, err := types.ParseName("object", s)
	if err != nil {
		t.Fatal(err)
	}
	return vn
}

func TestRoleLifecycleCyclesDepthAndDependents(t *testing.T) {
	m := newMemTxn()
	rA := mustAuthRole(t, "role_a")
	rB := mustAuthRole(t, "role_b")
	if err := CreateRole(m, rA, false); err != nil {
		t.Fatal(err)
	}
	if err := CreateRole(m, rB, false); err != nil {
		t.Fatal(err)
	}
	wantReason(t, "duplicate CreateRole", CreateRole(m, rA, false), reasons.ObjectAlreadyExists)
	if err := CreateRole(m, rA, true); err != nil {
		t.Fatalf("CreateRole IF NOT EXISTS: %v", err)
	}
	// Built-in roles are immutable.
	wantReason(t, "DropRole admin", DropRole(m, authz.RoleAdmin(), true), reasons.InvalidRequest)
	wantReason(t, "GrantRole to read_all", GrantRole(m, rA, authz.RoleReadAll()), reasons.InvalidRequest)
	wantReason(t, "RevokeRole from monitor", RevokeRole(m, rA, authz.RoleMonitor()), reasons.InvalidRequest)
	// Direct grant on role_a.
	g := catalog.GrantRecord{
		Role:      rA,
		Privilege: authz.PrivSelect,
		Target:    catalog.GrantTarget{Kind: catalog.GrantTargetTable, Schema: mustVN(t, "public"), Object: mustVN(t, "t")},
	}
	if err := GrantPrivilege(m, g); err != nil {
		t.Fatal(err)
	}
	// Cycle detection.
	wantReason(t, "self grant", GrantRole(m, rA, rA), reasons.InvalidRequest)
	if err := GrantRole(m, rA, rB); err != nil {
		t.Fatal(err)
	}
	wantReason(t, "cycle grant", GrantRole(m, rB, rA), reasons.InvalidRequest)
	// DROP ROLE blocked while role_b inherits role_a.
	wantReason(t, "DropRole with inheriting role", DropRole(m, rA, false), reasons.DependentsExist)
	if err := RevokeRole(m, rA, rB); err != nil {
		t.Fatal(err)
	}
	// DROP ROLE blocked while a token references role_a.
	digest := authz.NewTokenDigest(sha256.Sum256([]byte("tok-a")))
	now := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	if err := CreateToken(m, 100, catalog.TokenRecord{
		Name: mustAuthToken(t, "tok_a"), Role: rA, Digest: digest, CreatedAt: now,
	}, false); err != nil {
		t.Fatal(err)
	}
	wantReason(t, "DropRole with token", DropRole(m, rA, false), reasons.DependentsExist)
	if err := DropToken(m, mustAuthToken(t, "tok_a"), false); err != nil {
		t.Fatal(err)
	}
	if err := DropRole(m, rA, false); err != nil {
		t.Fatalf("DropRole after removing dependents: %v", err)
	}
	// Recreating role_a starts with zero grants.
	if err := CreateRole(m, rA, false); err != nil {
		t.Fatal(err)
	}
	if _, found, err := m.Lookup(catalog.GrantKey(g)); err != nil || found {
		t.Fatalf("expected direct grant to be removed with DropRole, got (%v, %v)", found, err)
	}

	// Role nesting depth: 32 hops allowed, 33rd fails with INVALID_VALUE.
	dm := newMemTxn()
	chain := make([]authz.RoleName, catalog.RoleNestingMaxDepth+2)
	for i := range chain {
		chain[i] = mustAuthRole(t, fmt.Sprintf("r_%02d", i))
		if err := CreateRole(dm, chain[i], false); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= catalog.RoleNestingMaxDepth; i++ {
		if err := GrantRole(dm, chain[i-1], chain[i]); err != nil {
			t.Fatalf("depth %d rejected unexpectedly: %v", i, err)
		}
	}
	wantReason(t, "depth 33", GrantRole(dm, chain[catalog.RoleNestingMaxDepth], chain[catalog.RoleNestingMaxDepth+1]), reasons.InvalidValue)
}

func TestTokenLifecycleAndReservedAdminName(t *testing.T) {
	m := newMemTxn()
	adminTok := mustAuthToken(t, "admin")
	appTok := mustAuthToken(t, "app_key")
	appTok2 := mustAuthToken(t, "app_key_2")
	d1 := authz.NewTokenDigest(sha256.Sum256([]byte("d1")))
	d2 := authz.NewTokenDigest(sha256.Sum256([]byte("d2")))
	now := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)

	wantReason(t, "CreateToken admin", CreateToken(m, 1, catalog.TokenRecord{Name: adminTok, Role: authz.RoleAdmin(), Digest: d1, CreatedAt: now}, true), reasons.InvalidRequest)
	wantReason(t, "AlterToken admin", AlterToken(m, adminTok, TokenPatch{Role: opt.Some(authz.RoleReadAll())}), reasons.InvalidRequest)
	if err := CreateToken(m, 10, catalog.TokenRecord{Name: appTok, Role: authz.RoleAdmin(), Digest: d1, CreatedAt: now}, false); err != nil {
		t.Fatal(err)
	}
	wantReason(t, "duplicate sha256 CreateToken", CreateToken(m, 11, catalog.TokenRecord{Name: appTok2, Role: authz.RoleAdmin(), Digest: d1, CreatedAt: now}, false), reasons.InvalidRequest)
	if err := AlterToken(m, appTok, TokenPatch{Digest: opt.Some(d2), Expiry: TokenExpirySet{At: now.Add(time.Hour)}}); err != nil {
		t.Fatal(err)
	}
	raw, found, err := m.Lookup(catalog.TokenKey(10))
	if err != nil || !found {
		t.Fatalf("missing token 10: (%v, %v)", found, err)
	}
	rec, err := catalog.DecodeTokenRecord(raw)
	if err != nil || rec.Generation != 2 || rec.Digest != d2 || !rec.ExpiresAt.IsSome() {
		t.Fatalf("unexpected altered token: (%+v, %v)", rec, err)
	}
	if _, dupOld, _ := m.Lookup(catalog.TokenHashKey(d1)); dupOld {
		t.Fatal("old sha256 hash key should have been removed on AlterToken")
	}
	// Clear expiry bumps generation again.
	if err := AlterToken(m, appTok, TokenPatch{Expiry: TokenExpiryClear{}}); err != nil {
		t.Fatal(err)
	}
	raw, _, _ = m.Lookup(catalog.TokenKey(10))
	rec, _ = catalog.DecodeTokenRecord(raw)
	if rec.Generation != 3 || rec.ExpiresAt.IsSome() {
		t.Fatalf("unexpected cleared token: %+v", rec)
	}
	// Drop then reuse sha256 works (rename pattern).
	if err := DropToken(m, appTok, false); err != nil {
		t.Fatal(err)
	}
	if err := CreateToken(m, 12, catalog.TokenRecord{Name: appTok2, Role: authz.RoleAdmin(), Digest: d2, CreatedAt: now}, false); err != nil {
		t.Fatalf("CreateToken reusing dropped sha256: %v", err)
	}
	// Reserved admin token itself may be dropped if present.
	ab, _ := catalog.EncodeTokenRecord(catalog.TokenRecord{Name: adminTok, Role: authz.RoleAdmin(), Digest: d1, CreatedAt: now, Generation: 1})
	hb, _ := catalog.EncodeTokenHashRecord(catalog.TokenHashRecord{TokenID: 1})
	_ = m.Put(catalog.TokenKey(1), ab)
	_ = m.Put(catalog.TokenHashKey(d1), hb)
	if err := DropToken(m, adminTok, false); err != nil {
		t.Fatalf("DropToken admin: %v", err)
	}
}

func TestSevenKindDropCleansUpGrants(t *testing.T) {
	m := newMemTxn()
	acct := statementAccount(t)
	role := mustAuthRole(t, "r")
	if err := CreateRole(m, role, false); err != nil {
		t.Fatal(err)
	}
	ns := catalog.ObjectID(2)
	if err := CreateNamespace(m, "billing", &catalog.Namespace{ID: ns}); err != nil {
		t.Fatal(err)
	}
	tt := &catalog.NominalType{ID: 10, Base: types.Of(types.String), IsTenant: true}
	if err := CreateType(m, ns, "ws_id", "billing.ws_id", tt); err != nil {
		t.Fatal(err)
	}
	tbl := catalog.NewTable(11)
	if _, err := tbl.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if err := CreateTable(m, ns, "invoices", "billing.invoices", tbl); err != nil {
		t.Fatal(err)
	}
	st := catalog.NewStream(12)
	if err := CreateStream(m, ns, "events", "billing.events", st); err != nil {
		t.Fatal(err)
	}
	c := &catalog.Consumer{
		ID: 13, Stream: 12, StreamSchema: "billing", StreamName: "events", Start: catalog.StartLatest{},
		DeliveryPolicy:       catalog.DeliveryPolicy{AckWait: 30_000_000, MaxDeliver: 5, MaxDefer: catalog.ConsumerMaxDeferDefault, RetryDelayMin: 1_000_000, RetryDelayMax: 60_000_000},
		TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](16)},
	}
	if err := CreateConsumer(m, ns, "billing", "worker", c); err != nil {
		t.Fatal(err)
	}
	q := &catalog.Queue{
		ID:             14,
		Schema:         catalog.EventSchema{Columns: []catalog.Column{{ID: 1, Name: "p", Type: types.Of(types.Bytes)}}, MaxColumnID: 1},
		MaxSize:        opt.Some[uint64](catalog.StreamMaxSizeMinBytes),
		DeliveryPolicy: catalog.DeliveryPolicy{MaxInflight: opt.Some[uint64](16), AckWait: 30_000_000, MaxDeliver: 5, MaxDefer: catalog.ConsumerMaxDeferDefault, RetryDelayMin: 1_000_000, RetryDelayMax: 60_000_000},
	}
	if err := CreateQueue(m, ns, "jobs", "billing.jobs", q); err != nil {
		t.Fatal(err)
	}
	sch := &catalog.Schedule{
		ID:             15,
		Cron:           "0 9 * * *",
		TimeZone:       "UTC",
		MaxSizeBytes:   64 << 20,
		Anchor:         catalog.StampAt(ids.EpochMicros(1)),
		DeliveryPolicy: catalog.DeliveryPolicy{MaxInflight: opt.Some[uint64](1), AckWait: 300_000_000, MaxDeliver: 5, MaxDefer: 100, RetryDelayMin: 5_000_000, RetryDelayMax: 300_000_000},
	}
	if err := CreateSchedule(m, ns, "daily", "billing.daily", sch); err != nil {
		t.Fatal(err)
	}

	bVN := mustVN(t, "billing")
	allGrants := []catalog.GrantRecord{
		{Role: role, Privilege: authz.PrivCreate, Target: catalog.GrantTarget{Kind: catalog.GrantTargetSchema, Schema: bVN}},
		{Role: role, Privilege: authz.PrivAnyTenant, Target: catalog.GrantTarget{Kind: catalog.GrantTargetTenantType, Schema: bVN, Object: mustVN(t, "ws_id")}},
		{Role: role, Privilege: authz.PrivSelect, Target: catalog.GrantTarget{Kind: catalog.GrantTargetTable, Schema: bVN, Object: mustVN(t, "invoices")}},
		{Role: role, Privilege: authz.PrivEmit, Target: catalog.GrantTarget{Kind: catalog.GrantTargetStream, Schema: bVN, Object: mustVN(t, "events")}},
		{Role: role, Privilege: authz.PrivConsume, Target: catalog.GrantTarget{Kind: catalog.GrantTargetConsumer, Schema: bVN, Object: mustVN(t, "worker")}},
		{Role: role, Privilege: authz.PrivPause, Target: catalog.GrantTarget{Kind: catalog.GrantTargetQueue, Schema: bVN, Object: mustVN(t, "jobs")}},
		{Role: role, Privilege: authz.PrivTrigger, Target: catalog.GrantTarget{Kind: catalog.GrantTargetSchedule, Schema: bVN, Object: mustVN(t, "daily")}},
	}
	for _, g := range allGrants {
		if err := GrantPrivilege(m, g); err != nil {
			t.Fatal(err)
		}
	}
	// Drop each object individually and confirm its grant disappears while others stay.
	checkGone := func(idx int, label string) {
		t.Helper()
		if _, found, _ := m.Lookup(catalog.GrantKey(allGrants[idx])); found {
			t.Errorf("%s: grant still exists after drop", label)
		}
	}
	if err := DropConsumer(m, ns, "billing", "worker", 13); err != nil {
		t.Fatal(err)
	}
	checkGone(4, "consumer")
	if err := DropStream(m, ns, "events", "billing.events", 12, false); err != nil {
		t.Fatal(err)
	}
	checkGone(3, "stream")
	if err := DropQueue(m, ns, "jobs", "billing.jobs", 14); err != nil {
		t.Fatal(err)
	}
	checkGone(5, "queue")
	if err := DropSchedule(m, ns, "billing", "daily", 15); err != nil {
		t.Fatal(err)
	}
	checkGone(6, "schedule")
	if err := DropTable(m, ns, "invoices", "billing.invoices", 11); err != nil {
		t.Fatal(err)
	}
	checkGone(2, "table")
	if err := DropType(m, ns, "ws_id", "billing.ws_id", 10); err != nil {
		t.Fatal(err)
	}
	checkGone(1, "tenant_type")
	if err := DropNamespace(m, acct, ns, "billing", false); err != nil {
		t.Fatal(err)
	}
	checkGone(0, "schema")

	// Also verify DROP STREAM CASCADE cleans up attached consumer grants.
	st2 := catalog.NewStream(20)
	if err := CreateNamespace(m, "s2", &catalog.Namespace{ID: 3}); err != nil {
		t.Fatal(err)
	}
	if err := CreateStream(m, 3, "ev", "s2.ev", st2); err != nil {
		t.Fatal(err)
	}
	c2 := *c
	c2.ID, c2.Stream, c2.StreamSchema, c2.StreamName = 21, 20, "s2", "ev"
	if err := CreateConsumer(m, 3, "s2", "c2", &c2); err != nil {
		t.Fatal(err)
	}
	cg := catalog.GrantRecord{Role: role, Privilege: authz.PrivConsume, Target: catalog.GrantTarget{Kind: catalog.GrantTargetConsumer, Schema: mustVN(t, "s2"), Object: mustVN(t, "c2")}}
	if err := GrantPrivilege(m, cg); err != nil {
		t.Fatal(err)
	}
	if err := DropStream(m, 3, "ev", "s2.ev", 20, true); err != nil {
		t.Fatal(err)
	}
	if _, found, _ := m.Lookup(catalog.GrantKey(cg)); found {
		t.Fatal("DROP STREAM CASCADE left attached consumer grant behind")
	}
}
