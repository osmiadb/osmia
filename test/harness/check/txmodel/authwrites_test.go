package txmodel

import (
	"crypto/sha256"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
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

func runAuthCheckWithModel(t *testing.T, modelMut func(*Model), sqls []string, auth []AuthWrite, chMut func(*EntryChanges)) []string {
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
	CheckRowWrites(b, ch, func(inv, format string, _ ...any) {
		if inv == "TX-2" && strings.Contains(format, "auth key") {
			vs = append(vs, format)
		}
	})
	return vs
}

func testRoleKey(t *testing.T, name string) []byte {
	t.Helper()
	rn, err := authz.ParseRoleName(name)
	if err != nil {
		t.Fatal(err)
	}
	return catalog.RoleKey(rn)
}

func testGrantKey(t *testing.T, role string, priv authz.Privilege, kind catalog.GrantTargetKind, schema, obj string) []byte {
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
	if kind == catalog.GrantTargetSchema {
		target = catalog.SchemaGrantTarget(sn)
	} else {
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
	key, err := catalog.GrantKey(catalog.GrantRecord{Role: rn, Privilege: priv, Target: target})
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func testTokenPut(t *testing.T, id ids.ObjectID, name, role, secret string) (tok, hash AuthWrite) {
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
		ExpiresAt:  opt.None[time.Time](),
		Generation: authz.TokenGeneration(1),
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

func testHashDelete(secret string) AuthWrite {
	dg := authz.NewTokenDigest(sha256.Sum256([]byte(secret)))
	return AuthWrite{Key: catalog.TokenHashKey(dg), Value: nil, Deleted: true}
}

func TestCheckRowWritesAuthPositive(t *testing.T) {
	tokApp, hashApp := testTokenPut(t, 42, "app", "r1", "secret-1")
	tokApp2, hashApp2 := testTokenPut(t, 42, "app", "r1", "secret-2")
	cases := []struct {
		name     string
		modelMut func(*Model)
		sqls     []string
		auth     []AuthWrite
		chMut    func(*EntryChanges)
	}{
		{
			name: "drop_granted_table",
			sqls: []string{"DROP TABLE a"},
			auth: []AuthWrite{{Key: testGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"), Value: nil, Deleted: true}},
		},
		{
			name: "drop_granted_tenant_type",
			sqls: []string{"DROP TYPE tt"},
			auth: []AuthWrite{{Key: testGrantKey(t, "r1", authz.PrivFence, catalog.GrantTargetTenantType, "public", "tt"), Value: nil, Deleted: true}},
		},
		{
			name: "drop_granted_stream",
			sqls: []string{"DROP STREAM s1"},
			auth: []AuthWrite{{Key: testGrantKey(t, "r1", authz.PrivEmit, catalog.GrantTargetStream, "public", "s1"), Value: nil, Deleted: true}},
		},
		{
			name: "drop_stream_cascade_deletes_consumer_grant",
			sqls: []string{"DROP STREAM s1 CASCADE"},
			auth: []AuthWrite{
				{Key: testGrantKey(t, "r1", authz.PrivEmit, catalog.GrantTargetStream, "public", "s1"), Value: nil, Deleted: true},
				{Key: testGrantKey(t, "r1", authz.PrivConsume, catalog.GrantTargetConsumer, "public", "c1"), Value: nil, Deleted: true},
			},
		},
		{
			name: "drop_granted_schedule",
			sqls: []string{"DROP SCHEDULE sc1"},
			auth: []AuthWrite{{Key: testGrantKey(t, "r1", authz.PrivTrigger, catalog.GrantTargetSchedule, "public", "sc1"), Value: nil, Deleted: true}},
		},
		{
			name: "rename_granted_table",
			sqls: []string{"ALTER TABLE a RENAME TO a2"},
			auth: []AuthWrite{
				{Key: testGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"), Value: nil, Deleted: true},
				{Key: testGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a2"), Value: []byte("g"), Deleted: false},
			},
		},
		{
			name: "rename_granted_stream",
			sqls: []string{"ALTER STREAM s1 RENAME TO s1_renamed"},
			auth: []AuthWrite{
				{Key: testGrantKey(t, "r1", authz.PrivEmit, catalog.GrantTargetStream, "public", "s1"), Value: nil, Deleted: true},
				{Key: testGrantKey(t, "r1", authz.PrivEmit, catalog.GrantTargetStream, "public", "s1_renamed"), Value: []byte("g"), Deleted: false},
			},
		},
		{
			name: "rename_granted_queue",
			sqls: []string{"ALTER QUEUE q1 RENAME TO q2"},
			auth: []AuthWrite{
				{Key: testGrantKey(t, "r1", authz.PrivEmit, catalog.GrantTargetQueue, "public", "q1"), Value: nil, Deleted: true},
				{Key: testGrantKey(t, "r1", authz.PrivEmit, catalog.GrantTargetQueue, "public", "q2"), Value: []byte("g"), Deleted: false},
			},
		},
		{
			name: "chained_rename_table",
			sqls: []string{"ALTER TABLE a RENAME TO a2", "ALTER TABLE a2 RENAME TO a3"},
			auth: []AuthWrite{
				{Key: testGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"), Value: nil, Deleted: true},
				{Key: testGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a2"), Value: nil, Deleted: true},
				{Key: testGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a3"), Value: []byte("g"), Deleted: false},
			},
		},
		{
			name: "rename_then_drop_table",
			sqls: []string{"ALTER TABLE a RENAME TO a2", "DROP TABLE a2"},
			auth: []AuthWrite{
				{Key: testGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"), Value: nil, Deleted: true},
				{Key: testGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a2"), Value: nil, Deleted: true},
			},
		},
		{
			name: "rename_away_and_back",
			sqls: []string{"ALTER TABLE a RENAME TO a2", "ALTER TABLE a2 RENAME TO a"},
			auth: []AuthWrite{
				{Key: testGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a2"), Value: nil, Deleted: true},
				{Key: testGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"), Value: []byte("g"), Deleted: false},
			},
		},
		{
			name: "rename_away_into_other_and_chain",
			sqls: []string{"ALTER TABLE a RENAME TO a2", "ALTER TABLE b RENAME TO a", "ALTER TABLE a2 RENAME TO a3"},
			auth: []AuthWrite{
				{Key: testGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"), Value: nil, Deleted: true},
				{Key: testGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a2"), Value: nil, Deleted: true},
				{Key: testGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a3"), Value: []byte("g"), Deleted: false},
			},
		},
		{
			name: "grant_then_rename_table",
			sqls: []string{"GRANT SELECT ON TABLE a TO r1", "ALTER TABLE a RENAME TO a2"},
			auth: []AuthWrite{
				{Key: testGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"), Value: nil, Deleted: true},
				{Key: testGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a2"), Value: []byte("g"), Deleted: false},
			},
		},
		{
			name: "create_grant_revoke",
			sqls: []string{
				"CREATE TABLE c (k INT64, PRIMARY KEY (k))",
				"GRANT SELECT ON TABLE c TO r1",
				"REVOKE SELECT ON TABLE c FROM r1",
			},
			chMut: func(ch *EntryChanges) {
				tbl := catalog.NewTable(50)
				k, err := tbl.AddColumn("k", types.Of(types.Int64))
				if err != nil {
					t.Fatal(err)
				}
				if err := tbl.SetPrimaryKey("c_pk", []catalog.ColumnID{k}); err != nil {
					t.Fatal(err)
				}
				ch.Names["c"] = 50
				ch.Tables[50] = tbl
			},
			auth: []AuthWrite{
				{Key: testGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "c"), Value: nil, Deleted: true},
			},
		},
		{
			name: "create_then_grant_table",
			sqls: []string{"CREATE TABLE c (k INT64, PRIMARY KEY (k))", "GRANT SELECT ON TABLE c TO r1"},
			chMut: func(ch *EntryChanges) {
				tbl := catalog.NewTable(50)
				k, err := tbl.AddColumn("k", types.Of(types.Int64))
				if err != nil {
					t.Fatal(err)
				}
				if err := tbl.SetPrimaryKey("c_pk", []catalog.ColumnID{k}); err != nil {
					t.Fatal(err)
				}
				ch.Names["c"] = 50
				ch.Tables[50] = tbl
			},
			auth: []AuthWrite{
				{Key: testGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "c"), Value: []byte("g"), Deleted: false},
			},
		},
		{
			name: "create_role",
			sqls: []string{"CREATE ROLE r1"},
			auth: []AuthWrite{{Key: testRoleKey(t, "r1"), Value: []byte("r"), Deleted: false}},
		},
		{
			name: "drop_role_then_recreate_role",
			sqls: []string{"CREATE ROLE r1", "DROP ROLE r1", "CREATE ROLE r1"},
			auth: []AuthWrite{{Key: testRoleKey(t, "r1"), Value: []byte("r"), Deleted: false}},
		},
		{
			name: "drop_role_and_direct_grant",
			sqls: []string{"DROP ROLE r1"},
			auth: []AuthWrite{
				{Key: testRoleKey(t, "r1"), Value: nil, Deleted: true},
				{Key: testGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"), Value: nil, Deleted: true},
			},
		},
		{
			name: "grant_and_revoke_privilege",
			sqls: []string{"GRANT SELECT ON TABLE a TO r1", "REVOKE INSERT ON TABLE b FROM r1"},
			auth: []AuthWrite{
				{Key: testGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"), Value: []byte("g"), Deleted: false},
				{Key: testGrantKey(t, "r1", authz.PrivInsert, catalog.GrantTargetTable, "public", "b"), Value: nil, Deleted: true},
			},
		},
		{
			name: "grant_and_revoke_role_membership",
			sqls: []string{"GRANT base TO r1", "REVOKE other FROM r2"},
			auth: []AuthWrite{
				{Key: testRoleKey(t, "r1"), Value: []byte("r"), Deleted: false},
				{Key: testRoleKey(t, "r2"), Value: []byte("r"), Deleted: false},
			},
		},
		{
			name: "create_token",
			sqls: []string{"CREATE TOKEN app WITH (role = 'r1', sha256 = '0000000000000000000000000000000000000000000000000000000000000001')"},
			auth: []AuthWrite{tokApp, hashApp},
		},
		{
			name: "alter_token_rotate_digest",
			sqls: []string{"ALTER TOKEN app SET (sha256 = '0000000000000000000000000000000000000000000000000000000000000002')"},
			auth: []AuthWrite{tokApp2, testHashDelete("secret-1"), hashApp2},
		},
		{
			name: "drop_token",
			sqls: []string{"DROP TOKEN app"},
			auth: []AuthWrite{
				{Key: catalog.TokenKey(42), Value: nil, Deleted: true},
				testHashDelete("secret-1"),
			},
		},
		{
			name: "drop_known_token_exact_match",
			modelMut: func(m *Model) {
				ch := NewEntryChanges()
				ch.Auth = []AuthWrite{tokApp, hashApp}
				if err := m.Apply(2, ch, nil); err != nil {
					t.Fatal(err)
				}
			},
			sqls: []string{"DROP TOKEN app"},
			auth: []AuthWrite{
				{Key: catalog.TokenKey(42), Value: nil, Deleted: true},
				testHashDelete("secret-1"),
			},
		},
		{
			name: "alter_rotate_then_drop_known_token",
			modelMut: func(m *Model) {
				ch := NewEntryChanges()
				ch.Auth = []AuthWrite{tokApp, hashApp}
				if err := m.Apply(2, ch, nil); err != nil {
					t.Fatal(err)
				}
			},
			sqls: []string{
				"ALTER TOKEN app SET (sha256 = '0000000000000000000000000000000000000000000000000000000000000002')",
				"DROP TOKEN app",
			},
			auth: []AuthWrite{
				{Key: catalog.TokenKey(42), Value: nil, Deleted: true},
				testHashDelete("secret-1"),
				testHashDelete("secret-2"),
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if vs := runAuthCheckWithModel(t, tc.modelMut, tc.sqls, tc.auth, tc.chMut); len(vs) != 0 {
				t.Fatalf("unexpected TX-2 auth violations: %v", vs)
			}
		})
	}
}

func TestCheckRowWritesAuthNegative(t *testing.T) {
	tokApp, hashApp := testTokenPut(t, 42, "app", "r1", "secret-1")
	tokEvil, hashEvil := testTokenPut(t, 99, "evil", "r1", "secret-evil")
	mismatchedHash := AuthWrite{
		Key:     hashEvil.Key,
		Value:   hashApp.Value,
		Deleted: false,
	}
	issuerKey := append(keys.Issuer.Tag(), 1)
	seedApp := func(m *Model) {
		ch := NewEntryChanges()
		ch.Auth = []AuthWrite{tokApp, hashApp}
		if err := m.Apply(2, ch, nil); err != nil {
			t.Fatal(err)
		}
	}
	cases := []struct {
		name     string
		modelMut func(*Model)
		sqls     []string
		auth     []AuthWrite
		chMut    func(*EntryChanges)
		want     int
	}{
		{
			name: "create_role_puts_token",
			sqls: []string{"CREATE ROLE r1"},
			auth: []AuthWrite{{Key: testRoleKey(t, "r1"), Value: []byte("r"), Deleted: false}, tokApp},
			want: 1,
		},
		{
			name: "create_role_puts_other_role",
			sqls: []string{"CREATE ROLE r1"},
			auth: []AuthWrite{{Key: testRoleKey(t, "r2"), Value: []byte("r"), Deleted: false}},
			want: 1,
		},
		{
			name: "create_role_puts_grant",
			sqls: []string{"CREATE ROLE r1"},
			auth: []AuthWrite{{Key: testGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"), Value: []byte("g"), Deleted: false}},
			want: 1,
		},
		{
			name: "drop_table_puts_token",
			sqls: []string{"DROP TABLE a"},
			auth: []AuthWrite{tokApp},
			want: 1,
		},
		{
			name: "drop_table_deletes_other_table_grant",
			sqls: []string{"DROP TABLE a"},
			auth: []AuthWrite{{Key: testGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "b"), Value: nil, Deleted: true}},
			want: 1,
		},
		{
			name: "drop_table_puts_grant",
			sqls: []string{"DROP TABLE a"},
			auth: []AuthWrite{{Key: testGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"), Value: []byte("g"), Deleted: false}},
			want: 1,
		},
		{
			name: "drop_table_if_exists_noop_deletes_grant",
			sqls: []string{"DROP TABLE IF EXISTS missing"},
			auth: []AuthWrite{{Key: testGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "missing"), Value: nil, Deleted: true}},
			want: 1,
		},
		{
			name: "drop_non_tenant_type_deletes_grant",
			sqls: []string{"DROP TYPE nt"},
			auth: []AuthWrite{{Key: testGrantKey(t, "r1", authz.PrivFence, catalog.GrantTargetTenantType, "public", "nt"), Value: nil, Deleted: true}},
			want: 1,
		},
		{
			name: "drop_stream_no_cascade_deletes_consumer_grant",
			sqls: []string{"DROP STREAM s1"},
			auth: []AuthWrite{{Key: testGrantKey(t, "r1", authz.PrivConsume, catalog.GrantTargetConsumer, "public", "c1"), Value: nil, Deleted: true}},
			want: 1,
		},
		{
			name: "drop_stream_cascade_deletes_other_stream_consumer_grant",
			sqls: []string{"DROP STREAM s1 CASCADE"},
			auth: []AuthWrite{{Key: testGrantKey(t, "r1", authz.PrivConsume, catalog.GrantTargetConsumer, "public", "c2"), Value: nil, Deleted: true}},
			want: 1,
		},
		{
			name: "create_role_then_drop_role_puts_role",
			sqls: []string{"CREATE ROLE r1", "DROP ROLE r1"},
			auth: []AuthWrite{{Key: testRoleKey(t, "r1"), Value: []byte("r"), Deleted: false}},
			want: 1,
		},
		{
			name: "grant_then_drop_role_puts_grant",
			sqls: []string{"GRANT SELECT ON TABLE a TO r1", "DROP ROLE r1"},
			auth: []AuthWrite{{Key: testGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"), Value: []byte("g"), Deleted: false}},
			want: 1,
		},
		{
			name: "grant_then_drop_role_then_create_role_puts_grant",
			sqls: []string{"GRANT SELECT ON TABLE a TO r1", "DROP ROLE r1", "CREATE ROLE r1"},
			auth: []AuthWrite{
				{Key: testRoleKey(t, "r1"), Value: []byte("r"), Deleted: false},
				{Key: testGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"), Value: []byte("g"), Deleted: false},
			},
			want: 1,
		},
		{
			name: "create_role_then_drop_role_then_create_role_deletes_role",
			sqls: []string{"CREATE ROLE r1", "DROP ROLE r1", "CREATE ROLE r1"},
			auth: []AuthWrite{{Key: testRoleKey(t, "r1"), Value: nil, Deleted: true}},
			want: 1,
		},
		{
			name: "drop_role_deletes_other_role_grant",
			sqls: []string{"DROP ROLE r1"},
			auth: []AuthWrite{{Key: testGrantKey(t, "r2", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"), Value: nil, Deleted: true}},
			want: 1,
		},
		{
			name: "grant_select_puts_insert",
			sqls: []string{"GRANT SELECT ON TABLE a TO r1"},
			auth: []AuthWrite{{Key: testGrantKey(t, "r1", authz.PrivInsert, catalog.GrantTargetTable, "public", "a"), Value: []byte("g"), Deleted: false}},
			want: 1,
		},
		{
			name: "rename_invents_dest_grant_without_source_delete",
			sqls: []string{"ALTER TABLE a RENAME TO a2"},
			auth: []AuthWrite{{Key: testGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a2"), Value: []byte("g"), Deleted: false}},
			want: 1,
		},
		{
			name: "rename_drops_source_grant_without_dest_put",
			sqls: []string{"ALTER TABLE a RENAME TO a2"},
			auth: []AuthWrite{{Key: testGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"), Value: nil, Deleted: true}},
			want: 1,
		},
		{
			name: "chained_rename_deletes_intermediate_without_dest_put",
			sqls: []string{"ALTER TABLE a RENAME TO a2", "ALTER TABLE a2 RENAME TO a3"},
			auth: []AuthWrite{{Key: testGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a2"), Value: nil, Deleted: true}},
			want: 1,
		},
		{
			name: "rename_then_drop_puts_intermediate",
			sqls: []string{"ALTER TABLE a RENAME TO a2", "DROP TABLE a2"},
			auth: []AuthWrite{{Key: testGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a2"), Value: []byte("g"), Deleted: false}},
			want: 1,
		},
		{
			name: "rename_away_and_back_drops_without_put",
			sqls: []string{"ALTER TABLE a RENAME TO a2", "ALTER TABLE a2 RENAME TO a"},
			auth: []AuthWrite{{Key: testGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a2"), Value: nil, Deleted: true}},
			want: 1,
		},
		{
			name: "rename_away_and_back_puts_without_delete",
			sqls: []string{"ALTER TABLE a RENAME TO a2", "ALTER TABLE a2 RENAME TO a"},
			auth: []AuthWrite{{Key: testGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"), Value: []byte("g"), Deleted: false}},
			want: 1,
		},
		{
			name: "rename_revoke_rename_back_puts_grant",
			sqls: []string{"ALTER TABLE a RENAME TO a2", "REVOKE SELECT ON TABLE a2 FROM r1", "ALTER TABLE a2 RENAME TO a"},
			auth: []AuthWrite{{Key: testGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"), Value: []byte("g"), Deleted: false}},
			want: 1,
		},
		{
			name: "create_grant_revoke_puts_grant",
			sqls: []string{
				"CREATE TABLE c (k INT64, PRIMARY KEY (k))",
				"GRANT SELECT ON TABLE c TO r1",
				"REVOKE SELECT ON TABLE c FROM r1",
			},
			chMut: func(ch *EntryChanges) {
				tbl := catalog.NewTable(50)
				k, err := tbl.AddColumn("k", types.Of(types.Int64))
				if err != nil {
					t.Fatal(err)
				}
				if err := tbl.SetPrimaryKey("c_pk", []catalog.ColumnID{k}); err != nil {
					t.Fatal(err)
				}
				ch.Names["c"] = 50
				ch.Tables[50] = tbl
			},
			auth: []AuthWrite{{Key: testGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "c"), Value: []byte("g"), Deleted: false}},
			want: 1,
		},
		{
			name: "create_token_puts_wrong_name",
			sqls: []string{"CREATE TOKEN app WITH (role = 'r1', sha256 = '0000000000000000000000000000000000000000000000000000000000000001')"},
			auth: []AuthWrite{tokEvil, hashEvil},
			want: 2,
		},
		{
			name: "create_token_puts_mismatched_hash",
			sqls: []string{"CREATE TOKEN app WITH (role = 'r1', sha256 = '0000000000000000000000000000000000000000000000000000000000000001')"},
			auth: []AuthWrite{tokApp, mismatchedHash},
			want: 1,
		},
		{
			name: "alter_token_deletes_hash_without_replacement",
			sqls: []string{"ALTER TOKEN app SET (role = 'r2')"},
			auth: []AuthWrite{tokApp, testHashDelete("secret-1")},
			want: 1,
		},
		{
			name: "drop_token_puts_token",
			sqls: []string{"DROP TOKEN app"},
			auth: []AuthWrite{tokApp},
			want: 1,
		},
		{
			name: "drop_token_deletes_two_tokens_and_hashes",
			sqls: []string{"DROP TOKEN app"},
			auth: []AuthWrite{
				{Key: catalog.TokenKey(42), Value: nil, Deleted: true},
				testHashDelete("secret-1"),
				{Key: catalog.TokenKey(99), Value: nil, Deleted: true},
				testHashDelete("secret-evil"),
			},
			want: 4,
		},
		{
			name: "drop_token_deletes_unpaired_token",
			sqls: []string{"DROP TOKEN app"},
			auth: []AuthWrite{{Key: catalog.TokenKey(42), Value: nil, Deleted: true}},
			want: 1,
		},
		{
			name: "drop_token_deletes_unpaired_hash",
			sqls: []string{"DROP TOKEN app"},
			auth: []AuthWrite{testHashDelete("secret-1")},
			want: 1,
		},
		{
			name:     "drop_known_token_deletes_wrong_id_and_hash",
			modelMut: seedApp,
			sqls:     []string{"DROP TOKEN app"},
			auth: []AuthWrite{
				{Key: catalog.TokenKey(99), Value: nil, Deleted: true},
				testHashDelete("secret-evil"),
			},
			want: 2,
		},
		{
			name:     "drop_known_token_deletes_extra_token_and_hash",
			modelMut: seedApp,
			sqls:     []string{"DROP TOKEN app"},
			auth: []AuthWrite{
				{Key: catalog.TokenKey(42), Value: nil, Deleted: true},
				testHashDelete("secret-1"),
				{Key: catalog.TokenKey(99), Value: nil, Deleted: true},
				testHashDelete("secret-evil"),
			},
			want: 2,
		},
		{
			name:     "drop_missing_token_if_exists_deletes_token_and_hash",
			modelMut: seedApp,
			sqls:     []string{"DROP TOKEN IF EXISTS missing"},
			auth: []AuthWrite{
				{Key: catalog.TokenKey(42), Value: nil, Deleted: true},
				testHashDelete("secret-1"),
			},
			want: 2,
		},
		{
			name: "dml_puts_role",
			sqls: []string{"INSERT INTO a (k) VALUES (1)"},
			auth: []AuthWrite{{Key: testRoleKey(t, "r1"), Value: []byte("r"), Deleted: false}},
			want: 1,
		},
		{
			name: "dml_deletes_grant",
			sqls: []string{"INSERT INTO a (k) VALUES (1)"},
			auth: []AuthWrite{{Key: testGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "a"), Value: nil, Deleted: true}},
			want: 1,
		},
		{
			name: "dml_puts_token_and_hash",
			sqls: []string{"INSERT INTO a (k) VALUES (1)"},
			auth: []AuthWrite{tokApp, hashApp},
			want: 2,
		},
		{
			name: "dml_puts_issuer",
			sqls: []string{"INSERT INTO a (k) VALUES (1)"},
			auth: []AuthWrite{{Key: issuerKey, Value: []byte("iss"), Deleted: false}},
			want: 1,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			vs := runAuthCheckWithModel(t, tc.modelMut, tc.sqls, tc.auth, tc.chMut)
			if len(vs) != tc.want {
				t.Fatalf("got %d TX-2 auth violations %v, want %d", len(vs), vs, tc.want)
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
