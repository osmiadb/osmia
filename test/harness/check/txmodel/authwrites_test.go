package txmodel

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func authTestModel(t *testing.T) (*Model, *sqlmodel.EventHistory) {
	t.Helper()
	m := NewModel(sqlmodel.AuthTenantLayout())
	seed := NewEntryChanges()
	makeTable := func(id catalog.ObjectID, name string) {
		tbl := catalog.NewTable(id)
		k, err := tbl.AddColumn("k", types.Of(types.Int64))
		if err != nil {
			t.Fatal(err)
		}
		if err := tbl.SetPrimaryKey(name+"_pk", []catalog.ColumnID{k}); err != nil {
			t.Fatal(err)
		}
		seed.Tables[id] = tbl
		seed.Names[name] = id
	}
	makeTable(10, "a")
	makeTable(11, "b")
	seed.Types[100] = &catalog.NominalType{ID: 100, Base: types.Of(types.String), IsTenant: true}
	seed.TypeNames["tt"] = 100
	seed.Types[101] = &catalog.NominalType{ID: 101, Base: types.Of(types.String), IsTenant: false}
	seed.TypeNames["nt"] = 101
	seed.StreamNames["s1"] = 200
	s1 := catalog.NewStream(200)
	s1.Consumers = []catalog.AttachedConsumer{{
		ID:        400,
		Namespace: catalog.PublicID,
		Schema:    catalog.PublicName,
		Name:      "c1",
	}}
	seed.Streams[200] = s1
	seed.StreamNames["s2"] = 202
	s2 := catalog.NewStream(202)
	s2.Consumers = []catalog.AttachedConsumer{{
		ID:        401,
		Namespace: catalog.PublicID,
		Schema:    catalog.PublicName,
		Name:      "c2",
	}}
	seed.Streams[202] = s2
	seed.ScheduleNames["sc1"] = 300
	if err := m.Apply(1, seed, nil); err != nil {
		t.Fatal(err)
	}

	eh := sqlmodel.NewEventHistory()
	eh.Seed("s1", 1, sqlmodel.EventDef{Stream: s1})
	eh.Seed("s2", 1, sqlmodel.EventDef{Stream: s2})
	eh.Seed("q1", 1, sqlmodel.EventDef{Queue: &catalog.Queue{ID: 201}})
	return m, eh
}

func seedAuth(t *testing.T, m *Model, lsn logentry.LSN, writes ...AuthWrite) {
	t.Helper()
	ch := NewEntryChanges()
	ch.Auth = writes
	if err := m.Apply(lsn, ch, nil); err != nil {
		t.Fatal(err)
	}
}

func runAuthCheckWithModel(t *testing.T, modelMut func(*Model), sqls []string, auth []AuthWrite, chMut func(*EntryChanges)) ([]string, *BatchRun) {
	t.Helper()
	m, eh := authTestModel(t)
	if modelMut != nil {
		modelMut(m)
	}
	ch := NewEntryChanges()
	ch.Auth = auth
	if chMut != nil {
		chMut(ch)
	}
	b := NewBatchRun(BatchRunConfig{
		Model:        m,
		Changes:      ch,
		EventHist:    eh,
		Tenant:       "",
		SharedTables: nil,
		IDs:          nil,
		Numbers:      nil,
		Recorded:     nil,
		MissingName:  nil,
		EmitFails:    nil,
		EmitResult:   nil,
		DLQFails:     nil,
	})
	for _, sql := range sqls {
		p, err := syntax.Parse(sql)
		if err != nil {
			t.Fatalf("parse %q: %v", sql, err)
		}
		if _, err := b.Run(p.Statement, nil); err != nil {
			t.Fatalf("Run(%q): %v", sql, err)
		}
	}
	var vs []string
	CheckRowWrites(b, ch, func(inv, format string, args ...any) {
		msg := fmt.Sprintf(format, args...)
		if inv == "TX-2" && strings.Contains(msg, "auth") {
			vs = append(vs, msg)
		}
	})
	return vs, b
}

func digestHexOf(seed string) string {
	sum := sha256.Sum256([]byte(seed))
	return hex.EncodeToString(sum[:])
}

func testRoleKey(t *testing.T, name string) []byte {
	t.Helper()
	rn, err := authz.ParseRoleName(name)
	if err != nil {
		t.Fatal(err)
	}
	return catalog.RoleKey(rn)
}

func testRolePutWithID(t *testing.T, name string, id ids.ObjectID, members ...string) AuthWrite {
	t.Helper()
	rn, err := authz.ParseRoleName(name)
	if err != nil {
		t.Fatal(err)
	}
	var memberOf []authz.RoleName
	for _, mem := range members {
		mn, err := authz.ParseRoleName(mem)
		if err != nil {
			t.Fatal(err)
		}
		memberOf = append(memberOf, mn)
	}
	slices.SortFunc(memberOf, func(a, b authz.RoleName) int {
		return strings.Compare(a.String(), b.String())
	})
	val, err := catalog.EncodeRoleRecord(catalog.RoleRecord{Name: rn, BuiltIn: false, MemberOf: memberOf, RoleID: opt.Some(id)})
	if err != nil {
		t.Fatal(err)
	}
	return AuthWrite{Key: catalog.RoleKey(rn), Value: val, Deleted: false}
}

func testRolePut(t *testing.T, name string, members ...string) AuthWrite {
	t.Helper()
	var h uint64 = 14695981039346656037
	for _, b := range []byte(name) {
		h ^= uint64(b)
		h *= 1099511628211
	}
	if h == 0 {
		h = 1
	}
	return testRolePutWithID(t, name, ids.ObjectID(h), members...)
}

func testRoleDelete(t *testing.T, name string) AuthWrite {
	t.Helper()
	return AuthWrite{Key: testRoleKey(t, name), Value: nil, Deleted: true}
}

func testGrantRecord(t *testing.T, role string, priv authz.Privilege, kind catalog.GrantTargetKind, schema, obj string) catalog.GrantRecord {
	t.Helper()
	rn, err := authz.ParseRoleName(role)
	if err != nil {
		t.Fatal(err)
	}
	sn, err := types.ParseName("schema", schema)
	if err != nil {
		t.Fatal(err)
	}
	var target catalog.GrantTarget
	switch kind {
	case catalog.GrantTargetInstance:
		target = catalog.InstanceGrantTarget()
	case catalog.GrantTargetSchema:
		target = catalog.SchemaGrantTarget(sn)
	case catalog.GrantTargetUnspecified, catalog.GrantTargetTenantType, catalog.GrantTargetTable,
		catalog.GrantTargetStream, catalog.GrantTargetQueue, catalog.GrantTargetConsumer, catalog.GrantTargetSchedule:
		on, err := types.ParseName("object", obj)
		if err != nil {
			t.Fatal(err)
		}
		var ok bool
		target, ok = catalog.ObjectGrantTarget(kind, sn, on)
		if !ok {
			t.Fatalf("invalid grant target kind %v", kind)
		}
	}
	return catalog.GrantRecord{Role: rn, Privilege: priv, Target: target}
}

func testGrantPut(t *testing.T, role string, priv authz.Privilege, kind catalog.GrantTargetKind, schema, obj string) AuthWrite {
	t.Helper()
	g := testGrantRecord(t, role, priv, kind, schema, obj)
	key, err := catalog.GrantKey(g)
	if err != nil {
		t.Fatal(err)
	}
	val, err := catalog.EncodeGrantRecord(g)
	if err != nil {
		t.Fatal(err)
	}
	return AuthWrite{Key: key, Value: val, Deleted: false}
}

func testGrantDelete(t *testing.T, role string, priv authz.Privilege, kind catalog.GrantTargetKind, schema, obj string) AuthWrite {
	t.Helper()
	g := testGrantRecord(t, role, priv, kind, schema, obj)
	key, err := catalog.GrantKey(g)
	if err != nil {
		t.Fatal(err)
	}
	return AuthWrite{Key: key, Value: nil, Deleted: true}
}

func testTokenPutGen(t *testing.T, id ids.ObjectID, name, role, secret string, gen authz.TokenGeneration, expires opt.Val[time.Time]) (tok, hash AuthWrite) {
	t.Helper()
	tn, err := authz.ParseTokenName(name)
	if err != nil {
		t.Fatal(err)
	}
	rn, err := authz.ParseRoleName(role)
	if err != nil {
		t.Fatal(err)
	}
	dg := authz.NewTokenDigest(sha256.Sum256([]byte(secret)))
	tokVal, err := catalog.EncodeTokenRecord(catalog.TokenRecord{
		Name:       tn,
		Role:       rn,
		Digest:     dg,
		CreatedAt:  time.Unix(100, 0).UTC(),
		ExpiresAt:  expires,
		Generation: gen,
	})
	if err != nil {
		t.Fatal(err)
	}
	hashVal, err := catalog.EncodeTokenHashRecord(catalog.TokenHashRecord{TokenID: id})
	if err != nil {
		t.Fatal(err)
	}
	return AuthWrite{Key: catalog.TokenKey(id), Value: tokVal, Deleted: false},
		AuthWrite{Key: catalog.TokenHashKey(dg), Value: hashVal, Deleted: false}
}

func testTokenPut(t *testing.T, id ids.ObjectID, name, role, secret string) (tok, hash AuthWrite) {
	t.Helper()
	return testTokenPutGen(t, id, name, role, secret, 1, opt.None[time.Time]())
}

func testHashDelete(secret string) AuthWrite {
	dg := authz.NewTokenDigest(sha256.Sum256([]byte(secret)))
	return AuthWrite{Key: catalog.TokenHashKey(dg), Value: nil, Deleted: true}
}

func makeTableChanges(t *testing.T, id catalog.ObjectID, name string) func(*EntryChanges) {
	t.Helper()
	return func(ch *EntryChanges) {
		tbl := catalog.NewTable(id)
		k, err := tbl.AddColumn("k", types.Of(types.Int64))
		if err != nil {
			t.Fatal(err)
		}
		if err := tbl.SetPrimaryKey(name+"_pk", []catalog.ColumnID{k}); err != nil {
			t.Fatal(err)
		}
		ch.Names[name] = id
		ch.Tables[id] = tbl
	}
}

func TestCheckRowWritesAuthPositive(t *testing.T) {
	d1 := digestHexOf("secret-1")
	d2 := digestHexOf("secret-2")
	d3 := digestHexOf("secret-3")
	expTime := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
	tokApp, hashApp := testTokenPut(t, 42, "app", "r1", "secret-1")
	tokAppGen2, hashAppGen2 := testTokenPutGen(t, 42, "app", "r1", "secret-2", 2, opt.None[time.Time]())
	tokAppGen3Back, hashAppGen3Back := testTokenPutGen(t, 42, "app", "r1", "secret-1", 3, opt.None[time.Time]())
	tokAppExp, hashAppExp := testTokenPutGen(t, 42, "app", "r1", "secret-1", 1, opt.Some(expTime))
	tokAppExpCleared, _ := testTokenPutGen(t, 42, "app", "r1", "secret-1", 2, opt.None[time.Time]())
	tokFresh, hashFresh := testTokenPut(t, 120, "fresh", "r1", "secret-2")
	tokFreshGen2, hashFreshGen2 := testTokenPutGen(t, 120, "fresh", "r1", "secret-3", 2, opt.None[time.Time]())
	tokEvil, hashEvil := testTokenPut(t, 99, "evil", "r1", "secret-evil")

	seedR1 := func(m *Model) { seedAuth(t, m, 2, testRolePut(t, "r1")) }
	seedR1GrantA := func(m *Model) {
		seedAuth(t, m, 2,
			testRolePut(t, "r1"),
			testGrantPut(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"),
		)
	}
	seedR1GrantAB := func(m *Model) {
		seedAuth(t, m, 2,
			testRolePut(t, "r1"),
			testGrantPut(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"),
			testGrantPut(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "b"),
		)
	}
	seedAppAndEvil := func(m *Model) {
		seedAuth(t, m, 2,
			testRolePut(t, "r1"),
			testRolePut(t, "r2"),
			tokApp, hashApp,
			tokEvil, hashEvil,
		)
	}

	cases := []struct {
		name         string
		modelMut     func(*Model)
		sqls         []string
		auth         []AuthWrite
		chMut        func(*EntryChanges)
		wantTokAlloc bool
	}{
		{
			name:     "drop_granted_table",
			modelMut: seedR1GrantA,
			sqls:     []string{"DROP TABLE a"},
			auth:     []AuthWrite{testGrantDelete(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a")},
		},
		{
			name: "drop_granted_tenant_type",
			modelMut: func(m *Model) {
				seedAuth(t, m, 2,
					testRolePut(t, "r1"),
					testGrantPut(t, "r1", authz.PrivFence, catalog.GrantTargetTenantType, "public", "tt"),
				)
			},
			sqls: []string{"DROP TYPE tt"},
			auth: []AuthWrite{testGrantDelete(t, "r1", authz.PrivFence, catalog.GrantTargetTenantType, "public", "tt")},
		},
		{
			name: "drop_granted_stream",
			modelMut: func(m *Model) {
				seedAuth(t, m, 2,
					testRolePut(t, "r1"),
					testGrantPut(t, "r1", authz.PrivEmit, catalog.GrantTargetStream, "public", "s1"),
				)
			},
			sqls: []string{"DROP STREAM s1"},
			auth: []AuthWrite{testGrantDelete(t, "r1", authz.PrivEmit, catalog.GrantTargetStream, "public", "s1")},
		},
		{
			name: "drop_stream_cascade_deletes_consumer_grant",
			modelMut: func(m *Model) {
				seedAuth(t, m, 2,
					testRolePut(t, "r1"),
					testGrantPut(t, "r1", authz.PrivEmit, catalog.GrantTargetStream, "public", "s1"),
					testGrantPut(t, "r1", authz.PrivConsume, catalog.GrantTargetConsumer, "public", "c1"),
				)
			},
			sqls: []string{"DROP STREAM s1 CASCADE"},
			auth: []AuthWrite{
				testGrantDelete(t, "r1", authz.PrivEmit, catalog.GrantTargetStream, "public", "s1"),
				testGrantDelete(t, "r1", authz.PrivConsume, catalog.GrantTargetConsumer, "public", "c1"),
			},
		},
		{
			name: "drop_granted_schedule",
			modelMut: func(m *Model) {
				seedAuth(t, m, 2,
					testRolePut(t, "r1"),
					testGrantPut(t, "r1", authz.PrivTrigger, catalog.GrantTargetSchedule, "public", "sc1"),
				)
			},
			sqls: []string{"DROP SCHEDULE sc1"},
			auth: []AuthWrite{testGrantDelete(t, "r1", authz.PrivTrigger, catalog.GrantTargetSchedule, "public", "sc1")},
		},
		{
			name:     "rename_granted_table",
			modelMut: seedR1GrantA,
			sqls:     []string{"ALTER TABLE a RENAME TO a2"},
			auth: []AuthWrite{
				testGrantDelete(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"),
				testGrantPut(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a2"),
			},
		},
		{
			name: "rename_granted_stream",
			modelMut: func(m *Model) {
				seedAuth(t, m, 2,
					testRolePut(t, "r1"),
					testGrantPut(t, "r1", authz.PrivEmit, catalog.GrantTargetStream, "public", "s1"),
				)
			},
			sqls: []string{"ALTER STREAM s1 RENAME TO s1_renamed"},
			auth: []AuthWrite{
				testGrantDelete(t, "r1", authz.PrivEmit, catalog.GrantTargetStream, "public", "s1"),
				testGrantPut(t, "r1", authz.PrivEmit, catalog.GrantTargetStream, "public", "s1_renamed"),
			},
		},
		{
			name: "rename_granted_queue",
			modelMut: func(m *Model) {
				seedAuth(t, m, 2,
					testRolePut(t, "r1"),
					testGrantPut(t, "r1", authz.PrivEmit, catalog.GrantTargetQueue, "public", "q1"),
				)
			},
			sqls: []string{"ALTER QUEUE q1 RENAME TO q2"},
			auth: []AuthWrite{
				testGrantDelete(t, "r1", authz.PrivEmit, catalog.GrantTargetQueue, "public", "q1"),
				testGrantPut(t, "r1", authz.PrivEmit, catalog.GrantTargetQueue, "public", "q2"),
			},
		},
		{
			name:     "chained_rename_table",
			modelMut: seedR1GrantA,
			sqls:     []string{"ALTER TABLE a RENAME TO a2", "ALTER TABLE a2 RENAME TO a3"},
			auth: []AuthWrite{
				testGrantDelete(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"),
				testGrantDelete(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a2"),
				testGrantPut(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a3"),
			},
		},
		{
			name:     "rename_then_drop_table",
			modelMut: seedR1GrantA,
			sqls:     []string{"ALTER TABLE a RENAME TO a2", "DROP TABLE a2"},
			auth: []AuthWrite{
				testGrantDelete(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"),
				testGrantDelete(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a2"),
			},
		},
		{
			name:     "rename_away_and_back",
			modelMut: seedR1GrantA,
			sqls:     []string{"ALTER TABLE a RENAME TO a2", "ALTER TABLE a2 RENAME TO a"},
			auth: []AuthWrite{
				testGrantDelete(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a2"),
				testGrantPut(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"),
			},
		},
		{
			name:     "rename_away_create_same_name_and_grant",
			modelMut: seedR1GrantA,
			sqls: []string{
				"ALTER TABLE a RENAME TO x",
				"CREATE TABLE a (k INT64, PRIMARY KEY (k))",
				"GRANT SELECT ON TABLE a TO r1",
			},
			chMut: makeTableChanges(t, 50, "a"),
			auth: []AuthWrite{
				testGrantPut(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"),
				testGrantPut(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "x"),
			},
		},
		{
			name:     "rename_a_to_x_b_to_a_grant_on_a_without_b_grant",
			modelMut: seedR1GrantA,
			sqls: []string{
				"ALTER TABLE a RENAME TO x",
				"ALTER TABLE b RENAME TO a",
				"GRANT SELECT ON TABLE a TO r1",
			},
			auth: []AuthWrite{
				testGrantPut(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"),
				testGrantPut(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "x"),
			},
		},
		{
			name:     "rename_a_to_x_b_to_a_grant_on_a_with_b_grant",
			modelMut: seedR1GrantAB,
			sqls: []string{
				"ALTER TABLE a RENAME TO x",
				"ALTER TABLE b RENAME TO a",
				"GRANT SELECT ON TABLE a TO r1",
			},
			auth: []AuthWrite{
				testGrantDelete(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "b"),
				testGrantPut(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"),
				testGrantPut(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "x"),
			},
		},
		{
			name:     "rename_a_to_x_x_to_a_b_to_x_drop_role_without_b_grant",
			modelMut: seedR1GrantA,
			sqls: []string{
				"ALTER TABLE a RENAME TO x",
				"ALTER TABLE x RENAME TO a",
				"ALTER TABLE b RENAME TO x",
				"DROP ROLE r1",
			},
			auth: []AuthWrite{
				testRoleDelete(t, "r1"),
				testGrantDelete(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"),
				testGrantDelete(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "x"),
			},
		},
		{
			name:     "rename_a_to_x_x_to_a_b_to_x_drop_role_with_b_grant",
			modelMut: seedR1GrantAB,
			sqls: []string{
				"ALTER TABLE a RENAME TO x",
				"ALTER TABLE x RENAME TO a",
				"ALTER TABLE b RENAME TO x",
				"DROP ROLE r1",
			},
			auth: []AuthWrite{
				testRoleDelete(t, "r1"),
				testGrantDelete(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"),
				testGrantDelete(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "b"),
				testGrantDelete(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "x"),
			},
		},
		{
			name:     "grant_then_rename_table",
			modelMut: seedR1,
			sqls:     []string{"GRANT SELECT ON TABLE a TO r1", "ALTER TABLE a RENAME TO a2"},
			auth: []AuthWrite{
				testGrantDelete(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"),
				testGrantPut(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a2"),
			},
		},
		{
			name:     "create_grant_revoke",
			modelMut: seedR1,
			sqls: []string{
				"CREATE TABLE c (k INT64, PRIMARY KEY (k))",
				"GRANT SELECT ON TABLE c TO r1",
				"REVOKE SELECT ON TABLE c FROM r1",
			},
			chMut: makeTableChanges(t, 50, "c"),
			auth:  []AuthWrite{testGrantDelete(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "c")},
		},
		{
			name:     "create_then_grant_table",
			modelMut: seedR1,
			sqls:     []string{"CREATE TABLE c (k INT64, PRIMARY KEY (k))", "GRANT SELECT ON TABLE c TO r1"},
			chMut:    makeTableChanges(t, 50, "c"),
			auth:     []AuthWrite{testGrantPut(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "c")},
		},
		{
			name: "create_role",
			sqls: []string{"CREATE ROLE r1"},
			auth: []AuthWrite{testRolePut(t, "r1")},
		},
		{
			name: "drop_role_then_recreate_role",
			sqls: []string{"CREATE ROLE r1", "DROP ROLE r1", "CREATE ROLE r1"},
			auth: []AuthWrite{testRolePut(t, "r1")},
		},
		{
			name:     "drop_role_and_direct_grant",
			modelMut: seedR1GrantA,
			sqls:     []string{"DROP ROLE r1"},
			auth: []AuthWrite{
				testRoleDelete(t, "r1"),
				testGrantDelete(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"),
			},
		},
		{
			name:     "grant_and_revoke_privilege",
			modelMut: seedR1,
			sqls:     []string{"GRANT SELECT ON TABLE a TO r1", "REVOKE INSERT ON TABLE b FROM r1"},
			auth: []AuthWrite{
				testGrantPut(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"),
				testGrantDelete(t, "r1", authz.PrivInsert, catalog.GrantTargetTable, "public", "b"),
			},
		},
		{
			name: "grant_and_revoke_role_membership",
			modelMut: func(m *Model) {
				seedAuth(t, m, 2,
					testRolePut(t, "base"),
					testRolePut(t, "other"),
					testRolePut(t, "r1"),
					testRolePut(t, "r2", "other"),
				)
			},
			sqls: []string{"GRANT base TO r1", "REVOKE other FROM r2"},
			auth: []AuthWrite{
				testRolePut(t, "r1", "base"),
				testRolePut(t, "r2"),
			},
		},
		{
			name: "grant_and_revoke_role_noop",
			modelMut: func(m *Model) {
				seedAuth(t, m, 2,
					testRolePut(t, "base"),
					testRolePut(t, "other"),
					testRolePut(t, "r1", "base"),
					testRolePut(t, "r2"),
				)
			},
			sqls: []string{"GRANT base TO r1", "REVOKE other FROM r2"},
			auth: nil,
		},
		{
			name:         "create_token",
			modelMut:     seedR1,
			sqls:         []string{"CREATE TOKEN app WITH (role = 'r1', sha256 = '" + d1 + "')"},
			auth:         []AuthWrite{tokApp, hashApp},
			wantTokAlloc: true,
		},
		{
			name:         "create_token_with_expires_at_and_clear",
			modelMut:     seedR1,
			sqls:         []string{"CREATE TOKEN app WITH (role = 'r1', sha256 = '" + d1 + "', expires_at = '2030-01-02T03:04:05Z')"},
			auth:         []AuthWrite{tokAppExp, hashAppExp},
			wantTokAlloc: true,
		},
		{
			name: "alter_token_clear_expires_at",
			modelMut: func(m *Model) {
				seedAuth(t, m, 2, testRolePut(t, "r1"), tokAppExp, hashAppExp)
			},
			sqls: []string{"ALTER TOKEN app SET (expires_at = NULL)"},
			auth: []AuthWrite{tokAppExpCleared},
		},
		{
			name:         "create_token_if_not_exists_noop_marks_alloc",
			modelMut:     seedAppAndEvil,
			sqls:         []string{"CREATE TOKEN IF NOT EXISTS app WITH (role = 'r1', sha256 = '" + d2 + "')"},
			auth:         nil,
			wantTokAlloc: true,
		},
		{
			name:     "create_token_if_not_exists_then_drop_app",
			modelMut: seedAppAndEvil,
			sqls: []string{
				"CREATE TOKEN IF NOT EXISTS app WITH (role = 'r1', sha256 = '" + d2 + "')",
				"DROP TOKEN app",
			},
			auth: []AuthWrite{
				{Key: catalog.TokenKey(42), Value: nil, Deleted: true},
				testHashDelete("secret-1"),
			},
			wantTokAlloc: true,
		},
		{
			name:     "create_drop_create_drop_same_name_distinct_digests",
			modelMut: seedAppAndEvil,
			sqls: []string{
				"CREATE TOKEN tt WITH (role = 'r1', sha256 = '" + d2 + "')",
				"DROP TOKEN tt",
				"CREATE TOKEN tt WITH (role = 'r1', sha256 = '" + d3 + "')",
				"DROP TOKEN tt",
			},
			auth: []AuthWrite{
				{Key: catalog.TokenKey(120), Value: nil, Deleted: true},
				{Key: catalog.TokenKey(121), Value: nil, Deleted: true},
				testHashDelete("secret-2"),
				testHashDelete("secret-3"),
			},
			wantTokAlloc: true,
		},
		{
			name:     "create_drop_create_drop_same_name_same_digest",
			modelMut: seedAppAndEvil,
			sqls: []string{
				"CREATE TOKEN tt WITH (role = 'r1', sha256 = '" + d2 + "')",
				"DROP TOKEN tt",
				"CREATE TOKEN tt WITH (role = 'r1', sha256 = '" + d2 + "')",
				"DROP TOKEN tt",
			},
			auth: []AuthWrite{
				{Key: catalog.TokenKey(120), Value: nil, Deleted: true},
				{Key: catalog.TokenKey(121), Value: nil, Deleted: true},
				testHashDelete("secret-2"),
			},
			wantTokAlloc: true,
		},
		{
			name:     "create_then_alter_fresh_token",
			modelMut: seedAppAndEvil,
			sqls: []string{
				"CREATE TOKEN fresh WITH (role = 'r1', sha256 = '" + d2 + "')",
				"ALTER TOKEN fresh SET (sha256 = '" + d3 + "')",
			},
			auth: []AuthWrite{
				tokFreshGen2,
				hashFreshGen2,
				testHashDelete("secret-2"),
			},
			wantTokAlloc: true,
		},
		{
			name:     "alter_token_rotate_digest",
			modelMut: seedAppAndEvil,
			sqls:     []string{"ALTER TOKEN app SET (sha256 = '" + d2 + "')"},
			auth:     []AuthWrite{tokAppGen2, testHashDelete("secret-1"), hashAppGen2},
		},
		{
			name:     "alter_token_rotate_away_and_back",
			modelMut: seedAppAndEvil,
			sqls: []string{
				"ALTER TOKEN app SET (sha256 = '" + d2 + "')",
				"ALTER TOKEN app SET (sha256 = '" + d1 + "')",
			},
			auth: []AuthWrite{tokAppGen3Back, testHashDelete("secret-2"), hashAppGen3Back},
		},
		{
			name:     "drop_known_token_exact_match",
			modelMut: seedAppAndEvil,
			sqls:     []string{"DROP TOKEN app"},
			auth: []AuthWrite{
				{Key: catalog.TokenKey(42), Value: nil, Deleted: true},
				testHashDelete("secret-1"),
			},
		},
		{
			name:     "alter_rotate_then_drop_known_token",
			modelMut: seedAppAndEvil,
			sqls: []string{
				"ALTER TOKEN app SET (sha256 = '" + d2 + "')",
				"DROP TOKEN app",
			},
			auth: []AuthWrite{
				{Key: catalog.TokenKey(42), Value: nil, Deleted: true},
				testHashDelete("secret-1"),
				testHashDelete("secret-2"),
			},
		},
		{
			name:     "drop_missing_token_if_exists_noop",
			modelMut: seedAppAndEvil,
			sqls:     []string{"DROP TOKEN IF EXISTS missing"},
			auth:     nil,
		},
		{
			name:     "create_drop_recreate_fresh_token_after_drop_committed",
			modelMut: seedAppAndEvil,
			sqls: []string{
				"DROP TOKEN app",
				"CREATE TOKEN fresh WITH (role = 'r1', sha256 = '" + d2 + "')",
			},
			auth: []AuthWrite{
				{Key: catalog.TokenKey(42), Value: nil, Deleted: true},
				testHashDelete("secret-1"),
				tokFresh,
				hashFresh,
			},
			wantTokAlloc: true,
		},
	}
	roles := []struct {
		name      string
		modelMut  func(*Model)
		sqls      []string
		auth      []AuthWrite
		wantAlloc bool
	}{
		{name: "create_role_allocates", sqls: []string{"CREATE ROLE r_new"}, auth: []AuthWrite{testRolePut(t, "r_new")}, wantAlloc: true},
		{name: "create_role_if_not_exists_existing_noop", modelMut: seedR1, sqls: []string{"CREATE ROLE IF NOT EXISTS r1"}, auth: nil, wantAlloc: false},
	}
	for _, tc := range roles {
		t.Run(tc.name, func(t *testing.T) {
			vs, b := runAuthCheckWithModel(t, tc.modelMut, tc.sqls, tc.auth, nil)
			if len(vs) != 0 {
				t.Fatalf("unexpected TX-2 auth violations: %v", vs)
			}
			if b.HasCreatedRole() != tc.wantAlloc {
				t.Fatalf("HasCreatedRole() = %t, want %t", b.HasCreatedRole(), tc.wantAlloc)
			}
		})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			vs, b := runAuthCheckWithModel(t, tc.modelMut, tc.sqls, tc.auth, tc.chMut)
			if len(vs) != 0 {
				t.Fatalf("unexpected TX-2 auth violations: %v", vs)
			}
			if b.HasCreatedToken() != tc.wantTokAlloc {
				t.Fatalf("HasCreatedToken() = %t, want %t", b.HasCreatedToken(), tc.wantTokAlloc)
			}
		})
	}
}

func TestCheckRowWritesAuthNegative(t *testing.T) {
	d1 := digestHexOf("secret-1")
	d2 := digestHexOf("secret-2")
	d3 := digestHexOf("secret-3")
	tokApp, hashApp := testTokenPut(t, 42, "app", "r1", "secret-1")
	tokAppGen2, hashAppGen2 := testTokenPutGen(t, 42, "app", "r1", "secret-2", 2, opt.None[time.Time]())
	tokAppRole2, _ := testTokenPutGen(t, 42, "app", "r2", "secret-1", 2, opt.None[time.Time]())
	tokEvil, hashEvil := testTokenPut(t, 99, "evil", "r1", "secret-evil")
	mismatchedHash := AuthWrite{Key: hashEvil.Key, Value: hashApp.Value, Deleted: false}
	issuerKey := append(keys.Issuer.Tag(), 1)

	seedR1 := func(m *Model) { seedAuth(t, m, 2, testRolePut(t, "r1")) }
	seedR1R2 := func(m *Model) { seedAuth(t, m, 2, testRolePut(t, "r1"), testRolePut(t, "r2")) }
	seedR1GrantA := func(m *Model) {
		seedAuth(t, m, 2,
			testRolePut(t, "r1"),
			testGrantPut(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"),
		)
	}
	seedAppAndEvil := func(m *Model) {
		seedAuth(t, m, 2,
			testRolePut(t, "r1"),
			testRolePut(t, "r2"),
			tokApp, hashApp,
			tokEvil, hashEvil,
		)
	}

	cases := []struct {
		name     string
		modelMut func(*Model)
		sqls     []string
		auth     []AuthWrite
		chMut    func(*EntryChanges)
	}{
		{
			name: "create_role_puts_token",
			sqls: []string{"CREATE ROLE r1"},
			auth: []AuthWrite{testRolePut(t, "r1"), tokApp},
		},
		{
			name: "create_role_puts_other_role",
			sqls: []string{"CREATE ROLE r1"},
			auth: []AuthWrite{testRolePut(t, "r2")},
		},
		{
			name: "create_role_missing_put",
			sqls: []string{"CREATE ROLE r1"},
			auth: nil,
		},
		{
			name: "create_role_puts_grant",
			sqls: []string{"CREATE ROLE r1"},
			auth: []AuthWrite{testRolePut(t, "r1"), testGrantPut(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a")},
		},
		{
			name: "grant_role_wrong_members",
			modelMut: func(m *Model) {
				seedAuth(t, m, 2, testRolePut(t, "base"), testRolePut(t, "other"), testRolePut(t, "r1"))
			},
			sqls: []string{"GRANT base TO r1"},
			auth: []AuthWrite{testRolePut(t, "r1", "other")},
		},
		{
			name: "grant_role_mutates_role_id",
			modelMut: func(m *Model) {
				seedAuth(t, m, 2, testRolePutWithID(t, "rb", 4), testRolePutWithID(t, "ra", 5))
			},
			sqls: []string{"GRANT rb TO ra"},
			auth: []AuthWrite{testRolePutWithID(t, "ra", 999, "rb")},
		},
		{
			name: "revoke_role_mutates_role_id",
			modelMut: func(m *Model) {
				seedAuth(t, m, 2, testRolePutWithID(t, "rb", 4), testRolePutWithID(t, "ra", 5, "rb"))
			},
			sqls: []string{"REVOKE rb FROM ra"},
			auth: []AuthWrite{testRolePutWithID(t, "ra", 999)},
		},
		{
			name: "drop_table_puts_token",
			sqls: []string{"DROP TABLE a"},
			auth: []AuthWrite{tokApp},
		},
		{
			name:     "drop_table_forgets_grant_delete",
			modelMut: seedR1GrantA,
			sqls:     []string{"DROP TABLE a"},
			auth:     nil,
		},
		{
			name:     "drop_table_deletes_ungranted_table_grant",
			modelMut: seedR1,
			sqls:     []string{"DROP TABLE a"},
			auth:     []AuthWrite{testGrantDelete(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a")},
		},
		{
			name:     "drop_table_deletes_other_table_grant",
			modelMut: seedR1GrantA,
			sqls:     []string{"DROP TABLE a"},
			auth:     []AuthWrite{testGrantDelete(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "b")},
		},
		{
			name:     "drop_table_if_exists_noop_deletes_grant",
			modelMut: seedR1,
			sqls:     []string{"DROP TABLE IF EXISTS missing"},
			auth:     []AuthWrite{testGrantDelete(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "missing")},
		},
		{
			name: "drop_non_tenant_type_deletes_grant",
			modelMut: func(m *Model) {
				seedAuth(t, m, 2, testRolePut(t, "r1"), testGrantPut(t, "r1", authz.PrivFence, catalog.GrantTargetTenantType, "public", "nt"))
			},
			sqls: []string{"DROP TYPE nt"},
			auth: []AuthWrite{testGrantDelete(t, "r1", authz.PrivFence, catalog.GrantTargetTenantType, "public", "nt")},
		},
		{
			name: "drop_stream_no_cascade_deletes_consumer_grant",
			modelMut: func(m *Model) {
				seedAuth(t, m, 2, testRolePut(t, "r1"), testGrantPut(t, "r1", authz.PrivConsume, catalog.GrantTargetConsumer, "public", "c1"))
			},
			sqls: []string{"DROP STREAM s1"},
			auth: []AuthWrite{testGrantDelete(t, "r1", authz.PrivConsume, catalog.GrantTargetConsumer, "public", "c1")},
		},
		{
			name: "drop_stream_cascade_deletes_other_stream_consumer_grant",
			modelMut: func(m *Model) {
				seedAuth(t, m, 2, testRolePut(t, "r1"), testGrantPut(t, "r1", authz.PrivConsume, catalog.GrantTargetConsumer, "public", "c2"))
			},
			sqls: []string{"DROP STREAM s1 CASCADE"},
			auth: []AuthWrite{testGrantDelete(t, "r1", authz.PrivConsume, catalog.GrantTargetConsumer, "public", "c2")},
		},
		{
			name: "create_role_then_drop_role_puts_role",
			sqls: []string{"CREATE ROLE r1", "DROP ROLE r1"},
			auth: []AuthWrite{testRolePut(t, "r1")},
		},
		{
			name: "grant_then_drop_role_puts_grant",
			sqls: []string{"CREATE ROLE r1", "GRANT SELECT ON TABLE a TO r1", "DROP ROLE r1"},
			auth: []AuthWrite{
				testRoleDelete(t, "r1"),
				testGrantPut(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"),
			},
		},
		{
			name: "grant_then_drop_role_then_create_role_puts_grant",
			sqls: []string{"CREATE ROLE r1", "GRANT SELECT ON TABLE a TO r1", "DROP ROLE r1", "CREATE ROLE r1"},
			auth: []AuthWrite{
				testRolePut(t, "r1"),
				testGrantPut(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"),
			},
		},
		{
			name: "create_role_then_drop_role_then_create_role_deletes_role",
			sqls: []string{"CREATE ROLE r1", "DROP ROLE r1", "CREATE ROLE r1"},
			auth: []AuthWrite{testRoleDelete(t, "r1")},
		},
		{
			name: "drop_role_deletes_other_role_grant",
			modelMut: func(m *Model) {
				seedAuth(t, m, 2,
					testRolePut(t, "r1"),
					testRolePut(t, "r2"),
					testGrantPut(t, "r2", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"),
				)
			},
			sqls: []string{"DROP ROLE r1"},
			auth: []AuthWrite{
				testRoleDelete(t, "r1"),
				testGrantDelete(t, "r2", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"),
			},
		},
		{
			name:     "grant_select_puts_insert",
			modelMut: seedR1,
			sqls:     []string{"GRANT SELECT ON TABLE a TO r1"},
			auth:     []AuthWrite{testGrantPut(t, "r1", authz.PrivInsert, catalog.GrantTargetTable, "public", "a")},
		},
		{
			name:     "rename_invents_dest_grant_without_source_delete",
			modelMut: seedR1GrantA,
			sqls:     []string{"ALTER TABLE a RENAME TO a2"},
			auth:     []AuthWrite{testGrantPut(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a2")},
		},
		{
			name:     "rename_drops_source_grant_without_dest_put",
			modelMut: seedR1GrantA,
			sqls:     []string{"ALTER TABLE a RENAME TO a2"},
			auth:     []AuthWrite{testGrantDelete(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a")},
		},
		{
			name:     "rename_revoke_rename_back_puts_grant",
			modelMut: seedR1GrantA,
			sqls:     []string{"ALTER TABLE a RENAME TO a2", "REVOKE SELECT ON TABLE a2 FROM r1", "ALTER TABLE a2 RENAME TO a"},
			auth: []AuthWrite{
				testGrantDelete(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a2"),
				testGrantPut(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"),
			},
		},
		{
			name:     "create_grant_revoke_puts_grant",
			modelMut: seedR1,
			sqls: []string{
				"CREATE TABLE c (k INT64, PRIMARY KEY (k))",
				"GRANT SELECT ON TABLE c TO r1",
				"REVOKE SELECT ON TABLE c FROM r1",
			},
			chMut: makeTableChanges(t, 50, "c"),
			auth:  []AuthWrite{testGrantPut(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "c")},
		},
		{
			name:     "create_token_puts_wrong_name",
			modelMut: seedR1,
			sqls:     []string{"CREATE TOKEN app WITH (role = 'r1', sha256 = '" + d1 + "')"},
			auth:     []AuthWrite{tokEvil, hashEvil},
		},
		{
			name:     "create_token_puts_mismatched_hash",
			modelMut: seedR1,
			sqls:     []string{"CREATE TOKEN app WITH (role = 'r1', sha256 = '" + d1 + "')"},
			auth:     []AuthWrite{tokApp, mismatchedHash},
		},
		{
			name:     "alter_token_deletes_evil_hash",
			modelMut: seedAppAndEvil,
			sqls:     []string{"ALTER TOKEN app SET (sha256 = '" + d2 + "')"},
			auth:     []AuthWrite{tokAppGen2, hashAppGen2, testHashDelete("secret-evil")},
		},
		{
			name:     "alter_token_deletes_hash_without_rotation",
			modelMut: seedAppAndEvil,
			sqls:     []string{"ALTER TOKEN app SET (role = 'r2')"},
			auth:     []AuthWrite{tokAppRole2, testHashDelete("secret-1")},
		},
		{
			name:     "alter_token_wrong_generation",
			modelMut: seedAppAndEvil,
			sqls:     []string{"ALTER TOKEN app SET (sha256 = '" + d2 + "')"},
			auth: func() []AuthWrite {
				badTok, badHash := testTokenPutGen(t, 42, "app", "r1", "secret-2", 99, opt.None[time.Time]())
				return []AuthWrite{badTok, badHash, testHashDelete("secret-1")}
			}(),
		},
		{
			name:     "create_drop_fresh_token_deletes_evil",
			modelMut: seedAppAndEvil,
			sqls: []string{
				"CREATE TOKEN t WITH (role = 'r1', sha256 = '" + d2 + "')",
				"DROP TOKEN t",
			},
			auth: []AuthWrite{
				{Key: catalog.TokenKey(99), Value: nil, Deleted: true},
				testHashDelete("secret-evil"),
			},
		},
		{
			name:     "create_drop_fresh_token_deletes_evil_token_with_valid_hash",
			modelMut: seedAppAndEvil,
			sqls: []string{
				"CREATE TOKEN t WITH (role = 'r1', sha256 = '" + d2 + "')",
				"DROP TOKEN t",
			},
			auth: []AuthWrite{
				{Key: catalog.TokenKey(99), Value: nil, Deleted: true},
				testHashDelete("secret-2"),
			},
		},
		{
			name:     "create_token_reuses_committed_id_with_valid_hash",
			modelMut: seedAppAndEvil,
			sqls:     []string{"CREATE TOKEN fresh WITH (role = 'r1', sha256 = '" + d2 + "')"},
			auth: func() []AuthWrite {
				tok, hash := testTokenPut(t, 99, "fresh", "r1", "secret-2")
				return []AuthWrite{tok, hash}
			}(),
		},
		{
			name:     "create_token_hash_points_to_wrong_id",
			modelMut: seedAppAndEvil,
			sqls:     []string{"CREATE TOKEN fresh WITH (role = 'r1', sha256 = '" + d2 + "')"},
			auth: func() []AuthWrite {
				tok, _ := testTokenPut(t, 120, "fresh", "r1", "secret-2")
				_, wrongHash := testTokenPut(t, 99, "fresh", "r1", "secret-2")
				return []AuthWrite{tok, wrongHash}
			}(),
		},
		{
			name:     "create_token_wrong_role",
			modelMut: seedR1R2,
			sqls:     []string{"CREATE TOKEN fresh WITH (role = 'r1', sha256 = '" + d2 + "')"},
			auth: func() []AuthWrite {
				badTok, hash := testTokenPut(t, 120, "fresh", "r2", "secret-2")
				return []AuthWrite{badTok, hash}
			}(),
		},
		{
			name:     "create_token_wrong_digest",
			modelMut: seedR1,
			sqls:     []string{"CREATE TOKEN fresh WITH (role = 'r1', sha256 = '" + d2 + "')"},
			auth: func() []AuthWrite {
				badTok, _ := testTokenPut(t, 120, "fresh", "r1", "secret-3")
				_, hash := testTokenPut(t, 120, "fresh", "r1", "secret-2")
				return []AuthWrite{badTok, hash}
			}(),
		},
		{
			name:     "create_token_wrong_expires_at",
			modelMut: seedR1,
			sqls:     []string{"CREATE TOKEN fresh WITH (role = 'r1', sha256 = '" + d2 + "', expires_at = '2030-01-02T03:04:05Z')"},
			auth: func() []AuthWrite {
				wrongExp := time.Date(2030, 1, 2, 4, 4, 5, 0, time.UTC)
				badTok, hash := testTokenPutGen(t, 120, "fresh", "r1", "secret-2", 1, opt.Some(wrongExp))
				return []AuthWrite{badTok, hash}
			}(),
		},
		{
			name:     "alter_token_mutates_created_at",
			modelMut: seedAppAndEvil,
			sqls:     []string{"ALTER TOKEN app SET (role = 'r2')"},
			auth: func() []AuthWrite {
				tn, err := authz.ParseTokenName("app")
				if err != nil {
					t.Fatal(err)
				}
				rn, err := authz.ParseRoleName("r2")
				if err != nil {
					t.Fatal(err)
				}
				dg := authz.NewTokenDigest(sha256.Sum256([]byte("secret-1")))
				val, err := catalog.EncodeTokenRecord(catalog.TokenRecord{
					Name:       tn,
					Role:       rn,
					Digest:     dg,
					CreatedAt:  time.Unix(200, 0).UTC(),
					ExpiresAt:  opt.None[time.Time](),
					Generation: 2,
				})
				if err != nil {
					t.Fatal(err)
				}
				return []AuthWrite{{Key: catalog.TokenKey(42), Value: val, Deleted: false}}
			}(),
		},
		{
			name:     "create_if_not_exists_drop_app_deletes_evil",
			modelMut: seedAppAndEvil,
			sqls: []string{
				"CREATE TOKEN IF NOT EXISTS app WITH (role = 'r1', sha256 = '" + d2 + "')",
				"DROP TOKEN app",
			},
			auth: []AuthWrite{
				{Key: catalog.TokenKey(99), Value: nil, Deleted: true},
				testHashDelete("secret-evil"),
			},
		},
		{
			name:     "create_drop_twice_swaps_one_for_evil",
			modelMut: seedAppAndEvil,
			sqls: []string{
				"CREATE TOKEN tt WITH (role = 'r1', sha256 = '" + d2 + "')",
				"DROP TOKEN tt",
				"CREATE TOKEN tt WITH (role = 'r1', sha256 = '" + d3 + "')",
				"DROP TOKEN tt",
			},
			auth: []AuthWrite{
				{Key: catalog.TokenKey(99), Value: nil, Deleted: true},
				{Key: catalog.TokenKey(121), Value: nil, Deleted: true},
				testHashDelete("secret-evil"),
				testHashDelete("secret-3"),
			},
		},
		{
			name:     "drop_token_deletes_extra_token_and_hash",
			modelMut: seedAppAndEvil,
			sqls:     []string{"DROP TOKEN app"},
			auth: []AuthWrite{
				{Key: catalog.TokenKey(42), Value: nil, Deleted: true},
				testHashDelete("secret-1"),
				{Key: catalog.TokenKey(99), Value: nil, Deleted: true},
				testHashDelete("secret-evil"),
			},
		},
		{
			name:     "drop_token_deletes_unpaired_token",
			modelMut: seedAppAndEvil,
			sqls:     []string{"DROP TOKEN app"},
			auth:     []AuthWrite{{Key: catalog.TokenKey(42), Value: nil, Deleted: true}},
		},
		{
			name:     "drop_token_deletes_unpaired_hash",
			modelMut: seedAppAndEvil,
			sqls:     []string{"DROP TOKEN app"},
			auth:     []AuthWrite{testHashDelete("secret-1")},
		},
		{
			name:     "drop_missing_token_if_exists_deletes_app",
			modelMut: seedAppAndEvil,
			sqls:     []string{"DROP TOKEN IF EXISTS missing"},
			auth: []AuthWrite{
				{Key: catalog.TokenKey(42), Value: nil, Deleted: true},
				testHashDelete("secret-1"),
			},
		},
		{
			name:     "duplicate_key_put_and_delete",
			modelMut: seedR1R2,
			sqls:     []string{"CREATE ROLE r3"},
			auth:     []AuthWrite{testRolePut(t, "r3"), testRoleDelete(t, "r3")},
		},
		{
			name: "dml_puts_role",
			sqls: []string{"INSERT INTO a (k) VALUES (1)"},
			auth: []AuthWrite{testRolePut(t, "r1")},
		},
		{
			name: "dml_deletes_grant",
			sqls: []string{"INSERT INTO a (k) VALUES (1)"},
			auth: []AuthWrite{testGrantDelete(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a")},
		},
		{
			name: "dml_puts_token_and_hash",
			sqls: []string{"INSERT INTO a (k) VALUES (1)"},
			auth: []AuthWrite{tokApp, hashApp},
		},
		{
			name: "dml_puts_issuer",
			sqls: []string{"INSERT INTO a (k) VALUES (1)"},
			auth: []AuthWrite{{Key: issuerKey, Value: []byte("iss"), Deleted: false}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			vs, _ := runAuthCheckWithModel(t, tc.modelMut, tc.sqls, tc.auth, tc.chMut)
			if len(vs) == 0 {
				t.Fatalf("expected TX-2 auth violation(s), got none")
			}
		})
	}
}

func TestSchemaOfDefaultsToPublic(t *testing.T) {
	p, err := syntax.Parse("DROP TABLE a")
	if err != nil {
		t.Fatal(err)
	}
	if got := schemaOf(p.Statement.(*syntax.DropTable).Name); got != catalog.PublicName {
		t.Fatalf("schemaOf(DROP TABLE a) = %q, want %q", got, catalog.PublicName)
	}
}

type simKVWrite struct {
	value   []byte
	deleted bool
}

type simDDLState struct {
	base   map[string][]byte
	buf    map[string]simKVWrite
	nextID ids.ObjectID
	tables map[string]catalog.ObjectID
	nextT  catalog.ObjectID
}

func newSimDDLState() *simDDLState {
	return &simDDLState{
		base:   map[string][]byte{},
		buf:    map[string]simKVWrite{},
		nextID: 1000,
		tables: map[string]catalog.ObjectID{},
		nextT:  2000,
	}
}

func (s *simDDLState) resetBuf() { s.buf = map[string]simKVWrite{} }

func (s *simDDLState) get(key []byte) ([]byte, bool) {
	if w, ok := s.buf[string(key)]; ok {
		if w.deleted {
			return nil, false
		}
		return w.value, true
	}
	v, ok := s.base[string(key)]
	return v, ok
}

func (s *simDDLState) put(key, val []byte) {
	s.buf[string(key)] = simKVWrite{value: slices.Clone(val), deleted: false}
}

func (s *simDDLState) del(key []byte) {
	s.buf[string(key)] = simKVWrite{value: nil, deleted: true}
}

func (s *simDDLState) scanPrefix(prefix []byte) []struct{ key, val []byte } {
	merged := maps.Clone(s.base)
	for k, w := range s.buf {
		if w.deleted {
			delete(merged, k)
		} else {
			merged[k] = w.value
		}
	}
	var out []struct{ key, val []byte }
	for _, k := range slices.Sorted(maps.Keys(merged)) {
		if strings.HasPrefix(k, string(prefix)) {
			out = append(out, struct{ key, val []byte }{key: []byte(k), val: merged[k]})
		}
	}
	return out
}

func (s *simDDLState) commit() []AuthWrite {
	var out []AuthWrite
	for _, k := range slices.Sorted(maps.Keys(s.buf)) {
		w := s.buf[k]
		if w.deleted {
			delete(s.base, k)
			out = append(out, AuthWrite{Key: []byte(k), Value: nil, Deleted: true})
		} else {
			s.base[k] = slices.Clone(w.value)
			out = append(out, AuthWrite{Key: []byte(k), Value: slices.Clone(w.value), Deleted: false})
		}
	}
	s.resetBuf()
	return out
}

func (s *simDDLState) roleExists(rn authz.RoleName) (catalog.RoleRecord, bool) {
	if rn.IsBuiltin() {
		return catalog.RoleRecord{Name: rn, BuiltIn: true}, true
	}
	raw, ok := s.get(catalog.RoleKey(rn))
	if !ok {
		return catalog.RoleRecord{}, false
	}
	rec, err := catalog.DecodeRoleRecord(raw)
	if err != nil {
		panic(err)
	}
	return rec, true
}

func (s *simDDLState) findToken(name authz.TokenName) (ids.ObjectID, catalog.TokenRecord, bool) {
	for _, kv := range s.scanPrefix(keys.Token.Tag()) {
		id, err := catalog.DecodeTokenKey(kv.key)
		if err != nil {
			panic(err)
		}
		rec, err := catalog.DecodeTokenRecord(kv.val)
		if err != nil {
			panic(err)
		}
		if rec.Name == name {
			return id, rec, true
		}
	}
	return 0, catalog.TokenRecord{}, false
}

func (s *simDDLState) execGrantDeleteTarget(target catalog.GrantTarget) {
	for _, kv := range s.scanPrefix(keys.Grant.Tag()) {
		g, err := catalog.DecodeGrantKey(kv.key)
		if err != nil {
			panic(err)
		}
		if g.Target == target {
			s.del(kv.key)
		}
	}
}

func (s *simDDLState) execGrantRenameTable(from, to string) {
	if from == to {
		return
	}
	sn, _ := types.ParseName("schema", catalog.PublicName)
	fn, _ := types.ParseName("object", from)
	tn, _ := types.ParseName("object", to)
	oldT := catalog.TableGrantTarget(sn, fn)
	newT := catalog.TableGrantTarget(sn, tn)
	type mv struct {
		oldKey []byte
		newKey []byte
		val    []byte
	}
	var moves []mv
	for _, kv := range s.scanPrefix(keys.Grant.Tag()) {
		g, err := catalog.DecodeGrantKey(kv.key)
		if err != nil {
			panic(err)
		}
		if g.Target != oldT {
			continue
		}
		ng := catalog.GrantRecord{Role: g.Role, Privilege: g.Privilege, Target: newT}
		nk, err := catalog.GrantKey(ng)
		if err != nil {
			panic(err)
		}
		nv, err := catalog.EncodeGrantRecord(ng)
		if err != nil {
			panic(err)
		}
		moves = append(moves, mv{oldKey: kv.key, newKey: nk, val: nv})
	}
	for _, m := range moves {
		s.del(m.oldKey)
		s.put(m.newKey, m.val)
	}
}

// simApply mirrors internal/queryprocessor/ddl/auth.go + txn/buffer.go directly
// over byte-level KV state without sharing any logic with authExpect.
func (s *simDDLState) simApply(sql string, ch *EntryChanges) (bool, error) {
	p, err := syntax.Parse(sql)
	if err != nil {
		return false, err
	}
	switch st := p.Statement.(type) {
	case *syntax.CreateRole:
		rn, _ := authz.ParseRoleName(st.Name.Name)
		if _, ok := s.roleExists(rn); ok {
			return st.IfNotExists, nil
		}
		val, err := catalog.EncodeRoleRecord(catalog.RoleRecord{Name: rn, RoleID: opt.Some(ids.ObjectID(len(s.base) + len(s.buf) + 1))})
		if err != nil {
			return false, err
		}
		s.put(catalog.RoleKey(rn), val)
		return true, nil
	case *syntax.DropRole:
		rn, _ := authz.ParseRoleName(st.Name.Name)
		if rn.IsBuiltin() {
			return false, nil
		}
		if _, ok := s.roleExists(rn); !ok {
			return st.IfExists, nil
		}
		for _, kv := range s.scanPrefix(keys.Role.Tag()) {
			rec, _ := catalog.DecodeRoleRecord(kv.val)
			if slices.Contains(rec.MemberOf, rn) {
				return false, nil
			}
		}
		for _, kv := range s.scanPrefix(keys.Token.Tag()) {
			rec, _ := catalog.DecodeTokenRecord(kv.val)
			if rec.Role == rn {
				return false, nil
			}
		}
		for _, kv := range s.scanPrefix(catalog.GrantRoleSpan(rn).Start) {
			s.del(kv.key)
		}
		s.del(catalog.RoleKey(rn))
		return true, nil
	case *syntax.Grant:
		return s.simGrant(st.Spec, false), nil
	case *syntax.Revoke:
		return s.simGrant(st.Spec, true), nil
	case *syntax.CreateToken:
		tn, _ := authz.ParseTokenName(st.Name.Name)
		if _, _, exists := s.findToken(tn); exists {
			return st.IfNotExists, nil
		}
		ps, err := parseTokenSettings(st.Settings, true)
		if err != nil {
			return false, err
		}
		rn, _ := ps.role.Get()
		if _, ok := s.roleExists(rn); !ok {
			return false, nil
		}
		dg, _ := ps.digest.Get()
		if _, dup := s.get(catalog.TokenHashKey(dg)); dup {
			return false, nil
		}
		id := s.nextID
		s.nextID++
		tokVal, _ := catalog.EncodeTokenRecord(catalog.TokenRecord{
			Name:       tn,
			Role:       rn,
			Digest:     dg,
			CreatedAt:  time.Unix(100, 0).UTC(),
			ExpiresAt:  ps.expiresAt,
			Generation: 1,
		})
		hashVal, _ := catalog.EncodeTokenHashRecord(catalog.TokenHashRecord{TokenID: id})
		s.put(catalog.TokenKey(id), tokVal)
		s.put(catalog.TokenHashKey(dg), hashVal)
		return true, nil
	case *syntax.AlterToken:
		tn, _ := authz.ParseTokenName(st.Name.Name)
		id, rec, ok := s.findToken(tn)
		if !ok {
			return false, nil
		}
		ps, err := parseTokenSettings(st.Settings, false)
		if err != nil {
			return false, err
		}
		if rn, has := ps.role.Get(); has {
			if _, ok := s.roleExists(rn); !ok {
				return false, nil
			}
			rec.Role = rn
		}
		if dg, has := ps.digest.Get(); has && dg != rec.Digest {
			if _, dup := s.get(catalog.TokenHashKey(dg)); dup {
				return false, nil
			}
			s.del(catalog.TokenHashKey(rec.Digest))
			hashVal, _ := catalog.EncodeTokenHashRecord(catalog.TokenHashRecord{TokenID: id})
			s.put(catalog.TokenHashKey(dg), hashVal)
			rec.Digest = dg
		}
		if ps.hasExpiry {
			rec.ExpiresAt = ps.expiresAt
		}
		rec.Generation++
		tokVal, _ := catalog.EncodeTokenRecord(rec)
		s.put(catalog.TokenKey(id), tokVal)
		return true, nil
	case *syntax.DropToken:
		tn, _ := authz.ParseTokenName(st.Name.Name)
		id, rec, ok := s.findToken(tn)
		if !ok {
			return st.IfExists, nil
		}
		s.del(catalog.TokenHashKey(rec.Digest))
		s.del(catalog.TokenKey(id))
		return true, nil
	case *syntax.CreateTable:
		name := st.Name.Name.Name
		if _, ok := s.tables[name]; ok {
			return st.IfNotExists, nil
		}
		id := s.nextT
		s.nextT++
		s.tables[name] = id
		tbl := catalog.NewTable(id)
		col, _ := tbl.AddColumn("k", types.Of(types.Int64))
		_ = tbl.SetPrimaryKey(name+"_pk", []catalog.ColumnID{col})
		ch.Names[name] = id
		ch.Tables[id] = tbl
		return true, nil
	case *syntax.DropTable:
		name := st.Name.Name.Name
		if _, ok := s.tables[name]; !ok {
			return st.IfExists, nil
		}
		delete(s.tables, name)
		sn, _ := types.ParseName("schema", catalog.PublicName)
		on, _ := types.ParseName("object", name)
		s.execGrantDeleteTarget(catalog.TableGrantTarget(sn, on))
		return true, nil
	case *syntax.AlterTable:
		from := st.Name.Name.Name
		to := st.NewName.Name
		id, ok := s.tables[from]
		if !ok {
			return false, nil
		}
		if _, taken := s.tables[to]; taken {
			return false, nil
		}
		delete(s.tables, from)
		s.tables[to] = id
		s.execGrantRenameTable(from, to)
		return true, nil
	default:
		return false, fmt.Errorf("unexpected statement %T", st)
	}
}

func (s *simDDLState) simGrant(spec syntax.GrantSpec, revoke bool) bool {
	switch spec := spec.(type) {
	case *syntax.RoleGrantSpec:
		mem, _ := authz.ParseRoleName(spec.Member.Name)
		tgt, _ := authz.ParseRoleName(spec.Role.Name)
		if tgt.IsBuiltin() {
			return false
		}
		if _, ok := s.roleExists(mem); !ok {
			return false
		}
		rec, ok := s.roleExists(tgt)
		if !ok {
			return false
		}
		if revoke {
			i := slices.Index(rec.MemberOf, mem)
			if i < 0 {
				return true
			}
			rec.MemberOf = slices.Delete(slices.Clone(rec.MemberOf), i, i+1)
			val, _ := catalog.EncodeRoleRecord(rec)
			s.put(catalog.RoleKey(tgt), val)
			return true
		}
		if slices.Contains(rec.MemberOf, mem) {
			return true
		}
		rec.MemberOf = append(slices.Clone(rec.MemberOf), mem)
		slices.SortFunc(rec.MemberOf, func(a, b authz.RoleName) int { return strings.Compare(a.String(), b.String()) })
		graph := map[authz.RoleName]catalog.RoleRecord{}
		for _, b := range catalog.BuiltinRoles() {
			graph[b] = catalog.RoleRecord{Name: b, BuiltIn: true}
		}
		for _, kv := range s.scanPrefix(keys.Role.Tag()) {
			r, _ := catalog.DecodeRoleRecord(kv.val)
			graph[r.Name] = r
		}
		graph[tgt] = rec
		if d, ok := catalog.RoleGraphMaxDepth(graph); !ok || d > catalog.RoleNestingMaxDepth {
			return false
		}
		val, _ := catalog.EncodeRoleRecord(rec)
		s.put(catalog.RoleKey(tgt), val)
		return true
	case *syntax.PrivilegeGrantSpec:
		rn, _ := authz.ParseRoleName(spec.Role.Name)
		if rn.IsBuiltin() {
			return false
		}
		if _, ok := s.roleExists(rn); !ok {
			return false
		}
		var target catalog.GrantTarget
		switch t := spec.Target.(type) {
		case syntax.TableGrantTarget:
			sn, _ := types.ParseName("schema", schemaOf(t.Name))
			on, _ := types.ParseName("object", t.Name.Name.Name)
			target = catalog.TableGrantTarget(sn, on)
		case syntax.SchemaGrantTarget:
			sn, _ := types.ParseName("schema", t.Name.Name)
			target = catalog.SchemaGrantTarget(sn)
		default:
			panic(fmt.Sprintf("unsupported target %T", t))
		}
		for _, raw := range spec.Privileges {
			priv, ok := catalog.ParsePrivilege(raw)
			if !ok || !catalog.PrivilegeAllowedOn(priv, target.Kind()) {
				return false
			}
			g := catalog.GrantRecord{Role: rn, Privilege: priv, Target: target}
			gk, _ := catalog.GrantKey(g)
			if revoke {
				s.del(gk)
			} else {
				gv, _ := catalog.EncodeGrantRecord(g)
				s.put(gk, gv)
			}
		}
		return true
	default:
		panic(fmt.Sprintf("unsupported grant spec %T", spec))
	}
}

func TestAuthOverlayMatchesSimulatedDDLAcrossRandomSequences(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x1651_0004, 0x2026_1223))
	roles := []string{"r1", "r2", "r3"}
	tables := []string{"a", "b", "x"}
	privs := []string{"SELECT", "INSERT", "DELETE"}
	tokens := []string{"t1", "t2", "tt"}
	digests := make([]string, 6)
	for i := range digests {
		digests[i] = digestHexOf(fmt.Sprintf("rand-secret-%d", i))
	}

	randomSQL := func() string {
		r := func() string { return roles[rng.IntN(len(roles))] }
		tbl := func() string { return tables[rng.IntN(len(tables))] }
		tk := func() string { return tokens[rng.IntN(len(tokens))] }
		dg := func() string { return digests[rng.IntN(len(digests))] }
		switch rng.IntN(16) {
		case 0:
			return "CREATE ROLE " + r()
		case 1:
			return "CREATE ROLE IF NOT EXISTS " + r()
		case 2:
			return "DROP ROLE " + r()
		case 3:
			return "DROP ROLE IF EXISTS " + r()
		case 4:
			return "GRANT " + r() + " TO " + r()
		case 5:
			return "REVOKE " + r() + " FROM " + r()
		case 6:
			return "GRANT " + privs[rng.IntN(len(privs))] + " ON TABLE " + tbl() + " TO " + r()
		case 7:
			return "REVOKE " + privs[rng.IntN(len(privs))] + " ON TABLE " + tbl() + " FROM " + r()
		case 8:
			return "CREATE TABLE " + tbl() + " (k INT64, PRIMARY KEY (k))"
		case 9:
			return "DROP TABLE IF EXISTS " + tbl()
		case 10:
			return "ALTER TABLE " + tbl() + " RENAME TO " + tbl()
		case 11:
			return fmt.Sprintf("CREATE TOKEN %s WITH (role = '%s', sha256 = '%s')", tk(), r(), dg())
		case 12:
			return fmt.Sprintf("CREATE TOKEN IF NOT EXISTS %s WITH (role = '%s', sha256 = '%s')", tk(), r(), dg())
		case 13:
			if rng.IntN(2) == 0 {
				return fmt.Sprintf("ALTER TOKEN %s SET (sha256 = '%s')", tk(), dg())
			}
			return fmt.Sprintf("ALTER TOKEN %s SET (role = '%s')", tk(), r())
		case 14:
			return "DROP TOKEN " + tk()
		default:
			return "DROP TOKEN IF EXISTS " + tk()
		}
	}

	const batches = 10000
	var accepted, faultChecked int
	var lsn logentry.LSN = 1
	m := NewModel(sqlmodel.AuthTenantLayout())
	sim := newSimDDLState()
	eh := sqlmodel.NewEventHistory()

	for batchIdx := range batches {
		if batchIdx%40 == 0 {
			m = NewModel(sqlmodel.AuthTenantLayout())
			sim = newSimDDLState()
			lsn = 1
			// Seed initial tables a and b, role r1, and a committed token evil.
			seed := NewEntryChanges()
			for _, pair := range []struct {
				id   catalog.ObjectID
				name string
			}{{10, "a"}, {11, "b"}} {
				tbl := catalog.NewTable(pair.id)
				col, err := tbl.AddColumn("k", types.Of(types.Int64))
				if err != nil {
					t.Fatal(err)
				}
				if err := tbl.SetPrimaryKey(pair.name+"_pk", []catalog.ColumnID{col}); err != nil {
					t.Fatal(err)
				}
				seed.Tables[pair.id] = tbl
				seed.Names[pair.name] = pair.id
				sim.tables[pair.name] = pair.id
			}
			rn, _ := authz.ParseRoleName("r1")
			rVal, _ := catalog.EncodeRoleRecord(catalog.RoleRecord{Name: rn, RoleID: opt.Some(ids.ObjectID(1))})
			sim.base[string(catalog.RoleKey(rn))] = rVal
			tokEvil, hashEvil := testTokenPut(t, 999, "evil", "r1", "committed-evil")
			sim.base[string(tokEvil.Key)] = tokEvil.Value
			sim.base[string(hashEvil.Key)] = hashEvil.Value
			seed.Auth = []AuthWrite{{Key: catalog.RoleKey(rn), Value: rVal, Deleted: false}, tokEvil, hashEvil}
			if err := m.Apply(lsn, seed, nil); err != nil {
				t.Fatal(err)
			}
		}

		// Snapshot simulator state so a failing batch rolls back cleanly.
		snapBase := maps.Clone(sim.base)
		snapTables := maps.Clone(sim.tables)
		snapNextID := sim.nextID
		snapNextT := sim.nextT
		sim.resetBuf()

		ch := NewEntryChanges()
		b := NewBatchRun(BatchRunConfig{
			Model:        m,
			Changes:      ch,
			EventHist:    eh,
			Tenant:       "",
			SharedTables: nil,
			IDs:          nil,
			Numbers:      nil,
			Recorded:     nil,
			MissingName:  nil,
			EmitFails:    nil,
			EmitResult:   nil,
			DLQFails:     nil,
		})

		nStmts := 1 + rng.IntN(5)
		seq := make([]string, 0, nStmts)
		allOK := true
		for range nStmts {
			sql := randomSQL()
			seq = append(seq, sql)
			p, err := syntax.Parse(sql)
			if err != nil {
				t.Fatalf("batch %d parse %q: %v", batchIdx, sql, err)
			}
			simOK, serr := sim.simApply(sql, ch)
			if serr != nil {
				t.Fatalf("batch %d simApply %q: %v", batchIdx, sql, serr)
			}
			_, runErr := b.Run(p.Statement, nil)
			if sqlmodel.NotRun(runErr) {
				allOK = false
				break
			}
			if simOK != (runErr == nil) {
				t.Fatalf("batch %d %v: stmt %q simOK=%t runErr=%v", batchIdx, seq, sql, simOK, runErr)
			}
			if !simOK {
				allOK = false
				break
			}
		}
		if !allOK {
			sim.base = snapBase
			sim.tables = snapTables
			sim.nextID = snapNextID
			sim.nextT = snapNextT
			sim.resetBuf()
			continue
		}

		writes := sim.commit()
		ch.Auth = writes
		var vs []string
		CheckRowWrites(b, ch, func(inv, format string, args ...any) {
			msg := fmt.Sprintf(format, args...)
			if inv == "TX-2" && strings.Contains(msg, "auth") {
				vs = append(vs, msg)
			}
		})
		if len(vs) != 0 {
			t.Fatalf("batch %d %v: false positive violations %v (writes=%d)", batchIdx, seq, vs, len(writes))
		}

		accepted++
		// Periodically inject single-mutation faults to verify zero false negatives.
		if len(writes) > 0 && accepted%5 == 0 {
			faultChecked++
			idx := rng.IntN(len(writes))
			// Flip put <-> delete on one key.
			flipped := slices.Clone(writes)
			flipped[idx].Deleted = !flipped[idx].Deleted
			if flipped[idx].Deleted {
				flipped[idx].Value = nil
			}
			var fvs []string
			b.auth.check(flipped, func(inv, format string, args ...any) {
				if inv == "TX-2" {
					fvs = append(fvs, fmt.Sprintf(format, args...))
				}
			})
			if len(fvs) == 0 {
				t.Fatalf("batch %d %v: false negative on flipped auth write[%d] (deleted=%t)", batchIdx, seq, idx, flipped[idx].Deleted)
			}

			// Drop one write.
			dropped := slices.Delete(slices.Clone(writes), idx, idx+1)
			fvs = nil
			b.auth.check(dropped, func(inv, format string, args ...any) {
				if inv == "TX-2" {
					fvs = append(fvs, fmt.Sprintf(format, args...))
				}
			})
			if len(fvs) == 0 {
				t.Fatalf("batch %d %v: false negative on dropped auth write[%d]", batchIdx, seq, idx)
			}

			// Inject an extra delete of committed token evil.
			extra := append(slices.Clone(writes), AuthWrite{Key: catalog.TokenKey(999), Value: nil, Deleted: true})
			fvs = nil
			b.auth.check(extra, func(inv, format string, args ...any) {
				if inv == "TX-2" {
					fvs = append(fvs, fmt.Sprintf(format, args...))
				}
			})
			if len(fvs) == 0 {
				t.Fatalf("batch %d %v: false negative on injected evil token delete", batchIdx, seq)
			}
		}

		// Commit accepted batch into Model (keep tables synced with sim).
		lsn++
		applyCh := NewEntryChanges()
		applyCh.Auth = writes
		liveIDs := map[catalog.ObjectID]bool{}
		for _, name := range slices.Sorted(maps.Keys(sim.tables)) {
			id := sim.tables[name]
			liveIDs[id] = true
			if m.names[name] != id {
				applyCh.Names[name] = id
				if tbl := ch.Tables[id]; tbl != nil {
					applyCh.Tables[id] = tbl
				} else if tbl := m.tables[id]; tbl != nil {
					applyCh.Tables[id] = tbl
				}
			}
		}
		for _, name := range slices.Sorted(maps.Keys(m.names)) {
			if _, ok := sim.tables[name]; !ok {
				applyCh.Deletes = append(applyCh.Deletes, catalog.NameKey(catalog.PublicID, name))
			}
		}
		for _, id := range slices.Sorted(maps.Keys(m.tables)) {
			if !liveIDs[id] {
				applyCh.Deletes = append(applyCh.Deletes, catalog.DescriptorKey(id))
			}
		}
		if err := m.Apply(lsn, applyCh, nil); err != nil {
			t.Fatalf("batch %d m.Apply: %v", batchIdx, err)
		}
	}
	if accepted < 1000 || faultChecked < 100 {
		t.Fatalf("insufficient randomized coverage: accepted=%d faultChecked=%d", accepted, faultChecked)
	}
}
