package check

import (
	"crypto/sha256"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/check/authcheck"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/idempotency"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func encodeEntryCommit(t *testing.T, lsn logentry.LSN, at time.Time, muts ...logentry.Mutation) history.Commit {
	t.Helper()
	data, err := logentry.EncodeEntry(logentry.Entry{
		LSN:        lsn,
		LeaderTime: at,
		Mutations:  muts,
	})
	if err != nil {
		t.Fatalf("EncodeEntry LSN %d: %v", lsn, err)
	}
	return history.Commit{LSN: lsn, Data: data}
}

func TestBuildAuthObsLifecycleWindowRevokeAndDecodeErrors(t *testing.T) {
	t0 := time.Unix(1000, 0).UTC()
	appRole, err := authz.ParseRoleName("app")
	if err != nil {
		t.Fatal(err)
	}
	tokName, err := authz.ParseTokenName("tok_app")
	if err != nil {
		t.Fatal(err)
	}
	pubSchema, err := types.ParseName("schema", "public")
	if err != nil {
		t.Fatal(err)
	}
	tblName, err := types.ParseName("table", "t")
	if err != nil {
		t.Fatal(err)
	}
	roleKey := catalog.RoleKey(appRole)
	roleVal, err := catalog.EncodeRoleRecord(catalog.RoleRecord{Name: appRole, RoleID: opt.Some(ids.ObjectID(10))})
	if err != nil {
		t.Fatal(err)
	}
	grantRec := catalog.GrantRecord{
		Role:      appRole,
		Privilege: authz.PrivInsert,
		Target:    catalog.TableGrantTarget(pubSchema, tblName),
	}
	grantKey, err := catalog.GrantKey(grantRec)
	if err != nil {
		t.Fatal(err)
	}
	grantVal, err := catalog.EncodeGrantRecord(grantRec)
	if err != nil {
		t.Fatal(err)
	}
	tokID := ids.ObjectID(10)
	tokKey := catalog.TokenKey(tokID)
	d1 := authz.NewTokenDigest(sha256.Sum256([]byte("d1")))
	d2 := authz.NewTokenDigest(sha256.Sum256([]byte("d2")))
	tokVal1, err := catalog.EncodeTokenRecord(catalog.TokenRecord{
		Name:       tokName,
		Role:       appRole,
		Digest:     d1,
		Generation: 1,
		CreatedAt:  t0,
		ExpiresAt:  opt.Some(t0.Add(time.Hour)),
	})
	if err != nil {
		t.Fatal(err)
	}
	hashKey1 := catalog.TokenHashKey(d1)
	hashVal1, err := catalog.EncodeTokenHashRecord(catalog.TokenHashRecord{TokenID: tokID})
	if err != nil {
		t.Fatal(err)
	}
	// ALTER TOKEN rotates digest and generation.
	tokVal2, err := catalog.EncodeTokenRecord(catalog.TokenRecord{
		Name:       tokName,
		Role:       appRole,
		Digest:     d2,
		Generation: 2,
		CreatedAt:  t0,
		ExpiresAt:  opt.Some(t0.Add(2 * time.Hour)),
	})
	if err != nil {
		t.Fatal(err)
	}
	hashKey2 := catalog.TokenHashKey(d2)

	// Commit 1: CREATE ROLE app + GRANT INSERT ON TABLE public.t TO app.
	// Commit 2: CREATE TOKEN tok_app.
	// Commit 3: ALTER TOKEN tok_app (gen 2).
	// Commit 4: REVOKE INSERT ON TABLE public.t FROM app.
	// Commit 5: DROP TOKEN tok_app.
	commits := []history.Commit{
		encodeEntryCommit(t, 1, t0,
			logentry.TablePut{Key: roleKey, Value: roleVal},
			logentry.TablePut{Key: grantKey, Value: grantVal},
		),
		encodeEntryCommit(t, 2, t0.Add(time.Second),
			logentry.TablePut{Key: tokKey, Value: tokVal1},
			logentry.TablePut{Key: hashKey1, Value: hashVal1},
		),
		encodeEntryCommit(t, 3, t0.Add(2*time.Second),
			logentry.TablePut{Key: tokKey, Value: tokVal2},
			logentry.TableDelete{Key: hashKey1},
			logentry.TablePut{Key: hashKey2, Value: hashVal1},
		),
		encodeEntryCommit(t, 4, t0.Add(3*time.Second),
			logentry.TableDelete{Key: grantKey},
		),
		encodeEntryCommit(t, 5, t0.Add(4*time.Second),
			logentry.TableDelete{Key: tokKey},
			logentry.TableDelete{Key: hashKey2},
		),
	}

	insertSQL := "INSERT INTO public.t (id) VALUES (1)"
	parsedInsert, perr := syntax.Parse(insertSQL)
	if perr != nil {
		t.Fatal(perr)
	}
	step := history.Step{SQL: insertSQL}
	ops := []history.Op{
		// op 0: seed committed at LSN 1 (before token exists).
		{ID: 0, Invoked: 1, Ended: 2, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "CREATE ROLE app"}}}}, Outcome: history.OK},
		// op 1: concurrent with CREATE TOKEN at LSN 2 -> lower=1, upper=2.
		// Must observe TokenLive=false (no false AU-1).
		{ID: 1, Invoked: 3, Ended: 5, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{step}}, TokenName: opt.Some("tok_app"), RoleNames: []string{"app"}}, Outcome: history.Fail, Code: "unauthenticated"},
		// op 2: CREATE TOKEN committed at LSN 2.
		{ID: 2, Invoked: 4, Ended: 6, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "CREATE TOKEN tok_app"}}}}, Outcome: history.OK},
		// op 3: allowed INSERT committed at LSN 3 (before REVOKE at LSN 4).
		{ID: 3, Invoked: 7, Ended: 8, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("k1"), TTLSeconds: opt.Some[int64](3600), Steps: []history.Step{step}}, TokenName: opt.Some("tok_app"), RoleNames: []string{"app"}}, Outcome: history.OK, Response: &history.Response{Results: []history.StepResult{{ChangedCount: 1}}}},
		// op 4: REVOKE committed at LSN 4.
		{ID: 4, Invoked: 9, Ended: 10, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "REVOKE INSERT ON TABLE public.t FROM app"}}}}, Outcome: history.OK},
		// op 5: denied INSERT with same key after REVOKE -> PrivilegeDenied=true -> TX-6 allows it.
		{ID: 5, Invoked: 11, Ended: 12, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("k1"), TTLSeconds: opt.Some[int64](3600), Steps: []history.Step{step}}, TokenName: opt.Some("tok_app"), RoleNames: []string{"app"}}, Outcome: history.Fail, Code: "permission_denied", Reason: "PERMISSION_DENIED"},
		// op 6: DROP TOKEN committed at LSN 5.
		{ID: 6, Invoked: 13, Ended: 14, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "DROP TOKEN tok_app"}}}}, Outcome: history.OK},
		// op 7: unauthenticated after DROP TOKEN -> TokenLive=false.
		{ID: 7, Invoked: 15, Ended: 16, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{step}}, TokenName: opt.Some("tok_app"), RoleNames: []string{"app"}}, Outcome: history.Fail, Code: "unauthenticated"},
	}
	hi := &checkcore.HistoryIndex{
		Ops:        ops,
		Statements: [][]syntax.Statement{nil, {parsedInsert.Statement}, nil, {parsedInsert.Statement}, nil, {parsedInsert.Statement}, nil, {parsedInsert.Statement}},
		Committed:  map[int][]logentry.LSN{0: {1}, 2: {2}, 3: {3}, 4: {4}, 6: {5}},
		CommitOp:   map[logentry.LSN]int{1: 0, 2: 2, 3: 3, 4: 4, 5: 6},
		LSNs:       []logentry.LSN{1, 2, 3, 4, 5},
		LeaderTime: map[logentry.LSN]time.Time{1: t0, 2: t0.Add(time.Second), 3: t0.Add(2 * time.Second), 4: t0.Add(3 * time.Second), 5: t0.Add(4 * time.Second)},
	}
	idem := &checkcore.IdempotencyIndex{
		Marker:   make([]int64, len(ops)),
		ByMarker: map[int64]int{},
	}
	if err := idempotency.GroupKeys(ops, hi.Statements, idem); err != nil {
		t.Fatalf("GroupKeys: %v", err)
	}
	obs, err := buildAuthObs(hi, idem, commits)
	if err != nil {
		t.Fatalf("buildAuthObs: %v", err)
	}
	hi.AuthObs = obs
	if obs[1].TokenLive {
		t.Fatalf("op 1 (concurrent with CREATE TOKEN) observed TokenLive=true, want false: %+v", obs[1])
	}
	if gen, ok := obs[3].Credential.Generation.Get(); !ok || gen != 2 {
		t.Fatalf("op 3 (after ALTER TOKEN) observed generation = (%v, %v), want 2", gen, ok)
	}
	if !obs[5].TokenLive || obs[5].Privilege != checkcore.PrivilegeDenied {
		t.Fatalf("op 5 (after REVOKE) observed %+v, want TokenLive=true Privilege=PrivilegeDenied", obs[5])
	}
	if obs[7].TokenLive {
		t.Fatalf("op 7 (after DROP TOKEN) observed TokenLive=true, want false: %+v", obs[7])
	}

	findings := checkcore.NewFindings(nil, checkcore.Scenes{})
	denials := authcheck.CheckWithDenials(hi, idem, nil, findings, nil)
	if len(findings.Violations()) != 0 {
		t.Fatalf("authcheck reported unexpected violations: %+v", findings.Violations())
	}
	if denials[1].Basis != checkcore.DenialBasisTokenNotLive {
		t.Fatalf("op 1 denial basis = %v, want DenialBasisTokenNotLive", denials[1].Basis)
	}
	if denials[5].Basis != checkcore.DenialBasisInsufficientPrivilege {
		t.Fatalf("op 5 denial basis = %v, want DenialBasisInsufficientPrivilege", denials[5].Basis)
	}
	if denials[7].Basis != checkcore.DenialBasisTokenNotLive {
		t.Fatalf("op 7 denial basis = %v, want DenialBasisTokenNotLive", denials[7].Basis)
	}
	idempotency.CheckKeysWithAuth(hi, idem, checkcore.NewPurgeIndex(hi), findings, hi.Done(), denials)
	if len(findings.Violations()) != 0 {
		t.Fatalf("TX-6 reported unexpected violation on verified post-REVOKE denial: %+v", findings.Violations())
	}

	// Corrupt commit entry must return an error instead of being skipped.
	if _, err := buildAuthObs(hi, idem, []history.Commit{{LSN: 1, Data: []byte("corrupt")}}); err == nil || !strings.Contains(err.Error(), "decode entry") {
		t.Fatalf("corrupt entry err = %v, want decode entry error", err)
	}
	// Corrupt role key must return an error.
	badRoleCommit := encodeEntryCommit(t, 1, t0, logentry.TablePut{Key: []byte{roleKey[0]}, Value: roleVal})
	if _, err := buildAuthObs(hi, idem, []history.Commit{badRoleCommit}); err == nil || !strings.Contains(err.Error(), "decode role key") {
		t.Fatalf("corrupt role key err = %v, want decode role key error", err)
	}
	// Corrupt token record must return an error.
	badTokCommit := encodeEntryCommit(t, 1, t0, logentry.TablePut{Key: tokKey, Value: []byte{0xff, 0xff}})
	if _, err := buildAuthObs(hi, idem, []history.Commit{badTokCommit}); err == nil || !strings.Contains(err.Error(), "decode token record") {
		t.Fatalf("corrupt token record err = %v, want decode token record error", err)
	}
}

func TestBuildAuthObsSchemaTargetsMidWindowExpiryAndThreeWayPrivs(t *testing.T) {
	t0 := time.Unix(2000, 0).UTC()
	appRole, err := authz.ParseRoleName("app")
	if err != nil {
		t.Fatal(err)
	}
	tokName, err := authz.ParseTokenName("tok_app")
	if err != nil {
		t.Fatal(err)
	}
	pubSchema, err := types.ParseName("schema", "public")
	if err != nil {
		t.Fatal(err)
	}
	tblName, err := types.ParseName("table", "t")
	if err != nil {
		t.Fatal(err)
	}
	streamName, err := types.ParseName("stream", "s")
	if err != nil {
		t.Fatal(err)
	}
	roleKey := catalog.RoleKey(appRole)
	roleVal, err := catalog.EncodeRoleRecord(catalog.RoleRecord{Name: appRole, RoleID: opt.Some(ids.ObjectID(10))})
	if err != nil {
		t.Fatal(err)
	}
	mustGrant := func(priv authz.Privilege, tgt catalog.GrantTarget) (key, val []byte) {
		t.Helper()
		rec := catalog.GrantRecord{Role: appRole, Privilege: priv, Target: tgt}
		k, err := catalog.GrantKey(rec)
		if err != nil {
			t.Fatal(err)
		}
		v, err := catalog.EncodeGrantRecord(rec)
		if err != nil {
			t.Fatal(err)
		}
		return k, v
	}
	tokID := ids.ObjectID(20)
	tokKey := catalog.TokenKey(tokID)
	d1 := authz.NewTokenDigest(sha256.Sum256([]byte("exp1")))
	d2 := authz.NewTokenDigest(sha256.Sum256([]byte("exp2")))
	mustTok := func(d authz.TokenDigest, gen authz.TokenGeneration, exp time.Time) []byte {
		t.Helper()
		v, err := catalog.EncodeTokenRecord(catalog.TokenRecord{
			Name:       tokName,
			Role:       appRole,
			Digest:     d,
			Generation: gen,
			CreatedAt:  t0,
			ExpiresAt:  opt.Some(exp),
		})
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	pubDesc, err := catalog.EncodeDescriptor(&catalog.Namespace{ID: catalog.PublicID})
	if err != nil {
		t.Fatal(err)
	}
	pubNameVal, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID})
	if err != nil {
		t.Fatal(err)
	}
	streamID := catalog.ObjectID(30)
	streamDesc, err := catalog.EncodeDescriptor(&catalog.Stream{ID: streamID, OnFull: catalog.OnFullReject})
	if err != nil {
		t.Fatal(err)
	}
	streamNameVal, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindStream, ID: streamID})
	if err != nil {
		t.Fatal(err)
	}
	gAlterSchemaK, gAlterSchemaV := mustGrant(authz.PrivAlter, catalog.SchemaGrantTarget(pubSchema))
	gDropSchemaK, gDropSchemaV := mustGrant(authz.PrivDrop, catalog.SchemaGrantTarget(pubSchema))
	gCreateSchemaK, gCreateSchemaV := mustGrant(authz.PrivCreate, catalog.SchemaGrantTarget(pubSchema))
	gInsertTblK, gInsertTblV := mustGrant(authz.PrivInsert, catalog.TableGrantTarget(pubSchema, tblName))
	gUpdateTblK, gUpdateTblV := mustGrant(authz.PrivUpdate, catalog.TableGrantTarget(pubSchema, tblName))
	gSelectTblK, gSelectTblV := mustGrant(authz.PrivSelect, catalog.TableGrantTarget(pubSchema, tblName))
	gEmitStreamK, gEmitStreamV := mustGrant(authz.PrivEmit, catalog.StreamGrantTarget(pubSchema, streamName))
	gSubStreamK, gSubStreamV := mustGrant(authz.PrivSubscribe, catalog.StreamGrantTarget(pubSchema, streamName))

	// Commit 1 (t0): schema/stream descriptors, role, token expiring at t0+10s,
	// and ALTER/DROP/CREATE ON SCHEMA public + INSERT/UPDATE/SELECT ON t + EMIT/SUBSCRIBE ON s.
	// Commit 2 (t0+20s): ALTER TOKEN extends expiry to t0+1h, and revokes EMIT, UPDATE, SELECT, SUBSCRIBE.
	commits := []history.Commit{
		encodeEntryCommit(t, 1, t0,
			logentry.TablePut{Key: catalog.DescriptorKey(catalog.PublicID), Value: pubDesc},
			logentry.TablePut{Key: catalog.NameKey(catalog.NoNamespace, catalog.PublicName), Value: pubNameVal},
			logentry.TablePut{Key: catalog.DescriptorKey(streamID), Value: streamDesc},
			logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "s"), Value: streamNameVal},
			logentry.TablePut{Key: roleKey, Value: roleVal},
			logentry.TablePut{Key: tokKey, Value: mustTok(d1, 1, t0.Add(10*time.Second))},
			logentry.TablePut{Key: gAlterSchemaK, Value: gAlterSchemaV},
			logentry.TablePut{Key: gDropSchemaK, Value: gDropSchemaV},
			logentry.TablePut{Key: gCreateSchemaK, Value: gCreateSchemaV},
			logentry.TablePut{Key: gInsertTblK, Value: gInsertTblV},
			logentry.TablePut{Key: gUpdateTblK, Value: gUpdateTblV},
			logentry.TablePut{Key: gSelectTblK, Value: gSelectTblV},
			logentry.TablePut{Key: gEmitStreamK, Value: gEmitStreamV},
			logentry.TablePut{Key: gSubStreamK, Value: gSubStreamV},
		),
		encodeEntryCommit(t, 2, t0.Add(20*time.Second),
			logentry.TablePut{Key: tokKey, Value: mustTok(d2, 2, t0.Add(time.Hour))},
			logentry.TableDelete{Key: gEmitStreamK},
			logentry.TableDelete{Key: gUpdateTblK},
			logentry.TableDelete{Key: gSelectTblK},
			logentry.TableDelete{Key: gSubStreamK},
		),
	}

	mustParse := func(sql string) syntax.Statement {
		t.Helper()
		p, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatalf("Parse(%q): %v", sql, perr)
		}
		return p.Statement
	}
	permOp := func(id, inv, end int, sql string) history.Op {
		return history.Op{
			ID:      id,
			Invoked: inv,
			Ended:   end,
			Request: &history.Request{
				Body:      history.ExecuteTxRequest{Key: opt.Some("k"), TTLSeconds: opt.Some[int64](3600), Steps: []history.Step{{SQL: sql}}},
				TokenName: opt.Some("tok_app"),
				RoleNames: []string{"app"},
			},
			Outcome: history.Fail,
			Code:    "permission_denied",
			Reason:  "PERMISSION_DENIED",
		}
	}
	ops := []history.Op{
		// op 0: seed committed at LSN 1 (t0) carrying key "k" so ops 3 and 4
		// model confidentiality denials on an existing key rather than
		// first-use unique keyed denials.
		{ID: 0, Invoked: 1, Ended: 2, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("k"), TTLSeconds: opt.Some[int64](3600), Steps: []history.Step{{SQL: "CREATE ROLE app"}}}}, Outcome: history.OK},
		// op 1: ALTER TOKEN committed at LSN 2 (t0+20s).
		{ID: 1, Invoked: 3, Ended: 10, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "ALTER TOKEN tok_app"}}}}, Outcome: history.OK},
		// op 2: concurrent unauthenticated request spanning [LSN 1 (t0), LSN 2 (t0+20s)]
		// while token expired at t0+10s -> verified DenialBasisTokenExpired!
		{ID: 2, Invoked: 4, Ended: 12, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "SELECT 1"}}}, TokenName: opt.Some("tok_app"), RoleNames: []string{"app"}}, Outcome: history.Fail, Code: "unauthenticated"},
		// op 3..4: role holds ALTER/DROP ON SCHEMA public -> must report PrivilegeAllowed (NOT PrivilegeDenied)!
		permOp(3, 13, 14, "ALTER TABLE public.t ADD COLUMN c INT64"),
		permOp(4, 13, 14, "DROP TABLE public.t"),
		// op 5..8: after commit 2 revoked EMIT, UPDATE, SELECT, SUBSCRIBE -> all must report PrivilegeDenied.
		permOp(5, 13, 14, "EMIT INTO public.s (x) VALUES (1)"),
		permOp(6, 13, 14, "INSERT INTO public.t (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET v = 1"),
		permOp(7, 13, 14, "UPDATE public.t SET v = 1 WHERE id = 1"),
		permOp(8, 13, 14, "CREATE CONSUMER public.c ON public.s"),
		// op 9: unmodelled statement (PURGE TENANT) -> PrivilegeNotModelled, counted in scene, not verified, no TX-6.
		permOp(9, 13, 14, "PURGE TENANT"),
	}
	stmts := [][]syntax.Statement{
		nil,
		nil,
		{mustParse("SELECT 1")},
		{mustParse("ALTER TABLE public.t ADD COLUMN c INT64")},
		{mustParse("DROP TABLE public.t")},
		{mustParse("EMIT INTO public.s (x) VALUES (1)")},
		{mustParse("INSERT INTO public.t (id) VALUES (1) ON CONFLICT (id) DO UPDATE SET v = 1")},
		{mustParse("UPDATE public.t SET v = 1 WHERE id = 1")},
		{mustParse("CREATE CONSUMER public.c ON public.s")},
		{mustParse("PURGE TENANT")},
	}
	hi := &checkcore.HistoryIndex{
		Ops:        ops,
		Statements: stmts,
		Committed:  map[int][]logentry.LSN{0: {1}, 1: {2}},
		CommitOp:   map[logentry.LSN]int{1: 0, 2: 1},
		LSNs:       []logentry.LSN{1, 2},
		LeaderTime: map[logentry.LSN]time.Time{1: t0, 2: t0.Add(20 * time.Second)},
	}
	idem := &checkcore.IdempotencyIndex{Marker: make([]int64, len(ops)), ByMarker: map[int64]int{}}
	obs, err := buildAuthObs(hi, idem, commits)
	if err != nil {
		t.Fatalf("buildAuthObs: %v", err)
	}
	hi.AuthObs = obs

	// Verify schema-target ALTER/DROP checks see PrivilegeAllowed (not PrivilegeDenied)
	// when the role holds ALTER/DROP ON SCHEMA public.
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"alter_table", "ALTER TABLE public.t ADD COLUMN c INT64"},
		{"drop_table", "DROP TABLE public.t"},
		{"alter_stream", "ALTER STREAM public.s SET (max_age = '1h')"},
		{"drop_stream", "DROP STREAM public.s"},
		{"alter_queue", "ALTER QUEUE public.q SET (max_deliver = 3)"},
		{"drop_queue", "DROP QUEUE public.q"},
		{"alter_consumer", "ALTER CONSUMER public.c SET (ack_wait = '10s')"},
		{"drop_consumer", "DROP CONSUMER public.c"},
		{"alter_schedule", "ALTER SCHEDULE public.sc SET (cron = '* * * * *')"},
		{"drop_schedule", "DROP SCHEDULE public.sc"},
	} {
		if obs[3].TokenLive != true {
			t.Fatal("expected op 3 token live")
		}
		sn := authObsSnapshot{
			lsn:  1,
			at:   t0,
			snap: mustLoadSnap(t, commits[:1]),
		}
		roles := []authz.RoleName{appRole}
		got := stmtPriv(sn, roles, false, mustParse(tc.sql))
		if got != checkcore.PrivilegeAllowed {
			t.Errorf("%s with schema grant = %v, want PrivilegeAllowed", tc.name, got)
		}
	}

	// Verify op 5..8 all report PrivilegeDenied (REVOKE EMIT, REVOKE UPDATE upsert, REVOKE SELECT WHERE, CREATE CONSUMER SUBSCRIBE).
	for _, id := range []int{5, 6, 7, 8} {
		if obs[id].Privilege != checkcore.PrivilegeDenied {
			t.Errorf("op %d (%s) Privilege = %v, want PrivilegeDenied", id, stmts[id][0].Kind(), obs[id].Privilege)
		}
	}
	// Verify op 9 reports PrivilegeNotModelled.
	if obs[9].Privilege != checkcore.PrivilegeNotModelled {
		t.Fatalf("op 9 (PURGE TENANT) Privilege = %v, want PrivilegeNotModelled", obs[9].Privilege)
	}

	findings := checkcore.NewFindings(nil, checkcore.Scenes{})
	denials := authcheck.CheckWithDenials(hi, idem, nil, findings, nil)
	if len(findings.Violations()) != 0 {
		t.Fatalf("unexpected AU-1 violations: %+v", findings.Violations())
	}
	if denials[2].Basis != checkcore.DenialBasisTokenExpired {
		t.Fatalf("op 2 (mid-window expiry before ALTER TOKEN) basis = %v, want DenialBasisTokenExpired", denials[2].Basis)
	}
	for _, id := range []int{3, 4} {
		if denials[id].IsVerified() {
			t.Errorf("op %d (schema grant held) must not be verified as denied: %+v", id, denials[id])
		}
	}
	for _, id := range []int{5, 6, 7, 8} {
		if denials[id].Basis != checkcore.DenialBasisInsufficientPrivilege {
			t.Errorf("op %d basis = %v, want DenialBasisInsufficientPrivilege", id, denials[id].Basis)
		}
	}
	if denials[9].Basis != checkcore.DenialBasisNotModelled || denials[9].IsVerified() {
		t.Fatalf("op 9 denial = %+v, want unverified DenialBasisNotModelled", denials[9])
	}
	if got := findings.Scenes()[authcheck.SceneAuthPrivNotModelled]; got != 1 {
		t.Fatalf("scene %s = %d, want 1", authcheck.SceneAuthPrivNotModelled, got)
	}
	idempotency.CheckKeysWithAuth(hi, idem, checkcore.NewPurgeIndex(hi), findings, hi.Done(), denials)
	if len(findings.Violations()) != 0 {
		t.Fatalf("unexpected TX-6 violations: %+v", findings.Violations())
	}
}

func mustLoadSnap(t *testing.T, commits []history.Commit) catalog.AuthSnapshot {
	t.Helper()
	kv := map[string][]byte{}
	live := map[string]authz.TokenEntry{}
	byID := map[string]string{}
	for _, cm := range commits {
		e, err := logentry.DecodeEntry(cm.LSN, cm.Data)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range e.Mutations {
			if put, ok := m.(logentry.TablePut); ok {
				if _, err := applyAuthPut(cm.LSN, put.Key, put.Value, kv, live, byID); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	snap, err := catalog.LoadAuthSnapshot(scanAuthKV(kv))
	if err != nil {
		t.Fatal(err)
	}
	return snap.WithAuthEnabled(true)
}

func TestBuildAuthObsNotModelledSuppressesTX6(t *testing.T) {
	t0 := time.Unix(3000, 0).UTC()
	appRole, err := authz.ParseRoleName("app")
	if err != nil {
		t.Fatal(err)
	}
	tokName, err := authz.ParseTokenName("tok_app")
	if err != nil {
		t.Fatal(err)
	}
	pubSchema, err := types.ParseName("schema", "public")
	if err != nil {
		t.Fatal(err)
	}
	tblName, err := types.ParseName("table", "t")
	if err != nil {
		t.Fatal(err)
	}
	childName, err := types.ParseName("table", "c")
	if err != nil {
		t.Fatal(err)
	}
	evStreamName, err := types.ParseName("stream", "ev")
	if err != nil {
		t.Fatal(err)
	}
	roleKey := catalog.RoleKey(appRole)
	roleVal, err := catalog.EncodeRoleRecord(catalog.RoleRecord{Name: appRole, RoleID: opt.Some(ids.ObjectID(10))})
	if err != nil {
		t.Fatal(err)
	}
	tokID := ids.ObjectID(40)
	tokKey := catalog.TokenKey(tokID)
	d1 := authz.NewTokenDigest(sha256.Sum256([]byte("nm1")))
	tokVal, err := catalog.EncodeTokenRecord(catalog.TokenRecord{
		Name:       tokName,
		Role:       appRole,
		Digest:     d1,
		Generation: 1,
		CreatedAt:  t0,
		ExpiresAt:  opt.Some(t0.Add(time.Hour)),
	})
	if err != nil {
		t.Fatal(err)
	}
	mustGrant := func(priv authz.Privilege, tgt catalog.GrantTarget) logentry.TablePut {
		t.Helper()
		rec := catalog.GrantRecord{Role: appRole, Privilege: priv, Target: tgt}
		k, err := catalog.GrantKey(rec)
		if err != nil {
			t.Fatal(err)
		}
		v, err := catalog.EncodeGrantRecord(rec)
		if err != nil {
			t.Fatal(err)
		}
		return logentry.TablePut{Key: k, Value: v}
	}
	mustEncDesc := func(d catalog.Descriptor) []byte {
		t.Helper()
		b, err := catalog.EncodeDescriptor(d)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	mustEncName := func(k catalog.ObjectKind, id catalog.ObjectID) []byte {
		t.Helper()
		b, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: k, ID: id})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	mustParse := func(sql string) syntax.Statement {
		t.Helper()
		p, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatalf("Parse(%q): %v", sql, perr)
		}
		return p.Statement
	}
	layout := sqlmodel.AuthTenantLayout()
	ttID := catalog.ObjectID(layout.Base())
	evStreamID := catalog.ObjectID(layout.Base() + 1)
	// Role holds all local table/schema/stream privileges, NO ANY TENANT, and NO privilege on link targets.
	commits := []history.Commit{
		encodeEntryCommit(t, 1, t0,
			logentry.TablePut{Key: catalog.DescriptorKey(catalog.PublicID), Value: mustEncDesc(&catalog.Namespace{ID: catalog.PublicID})},
			logentry.TablePut{Key: catalog.NameKey(catalog.NoNamespace, catalog.PublicName), Value: mustEncName(catalog.KindNamespace, catalog.PublicID)},
			logentry.TablePut{Key: catalog.DescriptorKey(ttID), Value: mustEncDesc(&catalog.NominalType{ID: ttID, Base: types.Of(types.String), IsTenant: true})},
			logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, sqlmodel.TenantTypeName), Value: mustEncName(catalog.KindType, ttID)},
			logentry.TablePut{Key: catalog.DescriptorKey(evStreamID), Value: mustEncDesc(&catalog.Stream{ID: evStreamID, OnFull: catalog.OnFullReject})},
			logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "ev"), Value: mustEncName(catalog.KindStream, evStreamID)},
			logentry.TablePut{Key: roleKey, Value: roleVal},
			logentry.TablePut{Key: tokKey, Value: tokVal},
			mustGrant(authz.PrivInsert, catalog.TableGrantTarget(pubSchema, tblName)),
			mustGrant(authz.PrivUpdate, catalog.TableGrantTarget(pubSchema, tblName)),
			mustGrant(authz.PrivDelete, catalog.TableGrantTarget(pubSchema, tblName)),
			mustGrant(authz.PrivSelect, catalog.TableGrantTarget(pubSchema, tblName)),
			mustGrant(authz.PrivSelect, catalog.TableGrantTarget(pubSchema, childName)),
			mustGrant(authz.PrivEmit, catalog.StreamGrantTarget(pubSchema, evStreamName)),
			mustGrant(authz.PrivCreate, catalog.SchemaGrantTarget(pubSchema)),
			mustGrant(authz.PrivAlter, catalog.SchemaGrantTarget(pubSchema)),
		),
	}

	cases := []struct {
		name   string
		tenant opt.Val[string]
		sql    string
		probe  opt.Val[history.ExecuteTxProbe]
	}{
		{name: "any_tenant", tenant: opt.Some("t1"), sql: "INSERT INTO public.t (id) VALUES (1)"},
		{name: "update_link_path", sql: "UPDATE public.t SET v = p.id WHERE id = 1"},
		{name: "delete_link_path", sql: "DELETE FROM public.t WHERE p.id = 1"},
		{name: "delete_returning_link_path", sql: "DELETE FROM public.t WHERE id = 1 RETURNING p.id"},
		{name: "insert_select_link_path", sql: "INSERT INTO public.t (id) SELECT p.id FROM public.c"},
		{name: "insert_returning_link_path", sql: "INSERT INTO public.t (id) VALUES (1) RETURNING p.id"},
		{name: "insert_values_link_path", sql: "INSERT INTO public.t (id) VALUES (p.id)"},
		{name: "insert_values_subquery", sql: "INSERT INTO public.t (id) VALUES ((SELECT max(id) FROM public.c))"},
		{name: "returning_link_path", sql: "UPDATE public.t SET v = 1 WHERE id = 1 RETURNING p.id"},
		{name: "returning_project_fold", sql: "UPDATE public.t SET v = 1 RETURNING p.(id)"},
		{name: "select_field_fold", sql: "SELECT a[0].id FROM public.t"},
		{name: "emit_values_subquery", sql: "EMIT INTO public.ev (payload) VALUES ((SELECT max(note) FROM public.c))"},
		{name: "emit_ordering_key_subquery", sql: "EMIT INTO public.ev (payload) VALUES ('x') ORDERING KEY (SELECT max(note) FROM public.c)"},
		{name: "emit_returning_subquery", sql: "EMIT INTO public.ev (payload) VALUES ('x') RETURNING (SELECT max(note) FROM public.c)"},
		{name: "emit_from", sql: "EMIT INTO public.ev (payload) VALUES (note) FROM public.c"},
		{name: "create_table_ttl", sql: "CREATE TABLE public.t2 (id INT64, expires_at TIMESTAMP, PRIMARY KEY (id), TTL (expires_at))"},
		{name: "create_stream_link", sql: "CREATE STREAM public.s2 (id INT64, pid INT64, LINK p (pid) TO public.parent)"},
		{name: "create_queue_link", sql: "CREATE QUEUE public.q2 (id INT64, pid INT64, LINK p (pid) TO public.parent)"},
		{name: "alter_stream_add_link", sql: "ALTER STREAM public.s ADD LINK p (pid) TO public.parent"},
		{name: "alter_queue_add_link", sql: "ALTER QUEUE public.q ADD LINK p (pid) TO public.parent"},
		{name: "alter_table_set_ttl", sql: "ALTER TABLE public.t SET TTL (p.ttl)"},
		{name: "alter_table_add_column_ttl", sql: "ALTER TABLE public.t ADD COLUMN memo STRING TTL (at + INTERVAL '1 day') SET ''"},
		{name: "reuse_probe_not_modelled", sql: "PURGE TENANT", probe: opt.Some(history.KeyReuseExecuteTxProbe())},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			commitSQL := tc.sql
			if tc.probe.IsSome() {
				commitSQL = "INSERT INTO public.t (id) VALUES (1)"
			}
			ops := []history.Op{
				{ID: 0, Invoked: 1, Ended: 2, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "CREATE ROLE app"}}}}, Outcome: history.OK},
				{
					ID:      1,
					Invoked: 3,
					Ended:   4,
					Request: &history.Request{
						Tenant: tc.tenant,
						Body:   history.ExecuteTxRequest{Key: opt.Some("k1"), TTLSeconds: opt.Some[int64](3600), Steps: []history.Step{{SQL: commitSQL}}},
					},
					Outcome:  history.OK,
					Response: &history.Response{Results: []history.StepResult{{ChangedCount: 1}}},
				},
				{
					ID:      2,
					Invoked: 5,
					Ended:   6,
					Request: &history.Request{
						Tenant:    tc.tenant,
						TokenName: opt.Some("tok_app"),
						RoleNames: []string{"app"},
						Body:      history.ExecuteTxRequest{Key: opt.Some("k1"), TTLSeconds: opt.Some[int64](3600), Probe: tc.probe, Steps: []history.Step{{SQL: tc.sql}}},
					},
					Outcome: history.Fail,
					Code:    "permission_denied",
					Reason:  "PERMISSION_DENIED",
				},
			}
			stmts := [][]syntax.Statement{nil, {mustParse(commitSQL)}, {mustParse(tc.sql)}}
			hi := &checkcore.HistoryIndex{
				Ops:          ops,
				Statements:   stmts,
				Committed:    map[int][]logentry.LSN{0: {1}, 1: {2}},
				CommitOp:     map[logentry.LSN]int{1: 0, 2: 1},
				LSNs:         []logentry.LSN{1, 2},
				LeaderTime:   map[logentry.LSN]time.Time{1: t0, 2: t0.Add(time.Second)},
				TenantLayout: layout,
			}
			idem := &checkcore.IdempotencyIndex{Marker: make([]int64, len(ops)), ByMarker: map[int64]int{}}
			if err := idempotency.GroupKeys(ops, hi.Statements, idem); err != nil {
				t.Fatalf("GroupKeys: %v", err)
			}
			obs, err := buildAuthObs(hi, idem, commits)
			if err != nil {
				t.Fatalf("buildAuthObs: %v", err)
			}
			hi.AuthObs = obs
			if obs[2].Privilege != checkcore.PrivilegeNotModelled {
				t.Fatalf("op 2 (%s) Privilege = %v, want PrivilegeNotModelled", tc.sql, obs[2].Privilege)
			}
			findings := checkcore.NewFindings(nil, checkcore.Scenes{})
			denials := authcheck.CheckWithDenials(hi, idem, nil, findings, nil)
			if len(findings.Violations()) != 0 {
				t.Fatalf("unexpected AU-1 violations: %+v", findings.Violations())
			}
			if denials[2].Basis != checkcore.DenialBasisNotModelled {
				t.Fatalf("op 2 denial basis = %v, want DenialBasisNotModelled", denials[2].Basis)
			}
			if got := findings.Scenes()[authcheck.SceneAuthPrivNotModelled]; got != 1 {
				t.Fatalf("scene %s = %d, want 1", authcheck.SceneAuthPrivNotModelled, got)
			}
			idempotency.CheckKeysWithAuth(hi, idem, checkcore.NewPurgeIndex(hi), findings, hi.Done(), denials)
			if len(findings.Violations()) != 0 {
				t.Fatalf("TX-6 reported unexpected violations on NotModelled denial: %+v", findings.Violations())
			}
		})
	}
}

func TestBuildAuthObsAvoidsFalseDenied(t *testing.T) {
	t0 := time.Unix(4000, 0).UTC()
	appRole, err := authz.ParseRoleName("app")
	if err != nil {
		t.Fatal(err)
	}
	tokName, err := authz.ParseTokenName("tok_app")
	if err != nil {
		t.Fatal(err)
	}
	pubSchema, err := types.ParseName("schema", "public")
	if err != nil {
		t.Fatal(err)
	}
	tblName, err := types.ParseName("table", "t")
	if err != nil {
		t.Fatal(err)
	}
	childName, err := types.ParseName("table", "c")
	if err != nil {
		t.Fatal(err)
	}
	streamName, err := types.ParseName("stream", "s")
	if err != nil {
		t.Fatal(err)
	}
	queueName, err := types.ParseName("queue", "q")
	if err != nil {
		t.Fatal(err)
	}
	ttName, err := types.ParseName("type", sqlmodel.TenantTypeName)
	if err != nil {
		t.Fatal(err)
	}
	roleKey := catalog.RoleKey(appRole)
	roleVal, err := catalog.EncodeRoleRecord(catalog.RoleRecord{Name: appRole, RoleID: opt.Some(ids.ObjectID(10))})
	if err != nil {
		t.Fatal(err)
	}
	tokID := ids.ObjectID(50)
	tokKey := catalog.TokenKey(tokID)
	d1 := authz.NewTokenDigest(sha256.Sum256([]byte("fd1")))
	tokVal, err := catalog.EncodeTokenRecord(catalog.TokenRecord{
		Name:       tokName,
		Role:       appRole,
		Digest:     d1,
		Generation: 1,
		CreatedAt:  t0,
		ExpiresAt:  opt.Some(t0.Add(time.Hour)),
	})
	if err != nil {
		t.Fatal(err)
	}
	mustGrant := func(priv authz.Privilege, tgt catalog.GrantTarget) logentry.TablePut {
		t.Helper()
		rec := catalog.GrantRecord{Role: appRole, Privilege: priv, Target: tgt}
		k, err := catalog.GrantKey(rec)
		if err != nil {
			t.Fatal(err)
		}
		v, err := catalog.EncodeGrantRecord(rec)
		if err != nil {
			t.Fatal(err)
		}
		return logentry.TablePut{Key: k, Value: v}
	}
	mustEncDesc := func(d catalog.Descriptor) []byte {
		t.Helper()
		b, err := catalog.EncodeDescriptor(d)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	mustEncName := func(k catalog.ObjectKind, id catalog.ObjectID) []byte {
		t.Helper()
		b, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: k, ID: id})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	mustParse := func(sql string) syntax.Statement {
		t.Helper()
		p, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatalf("Parse(%q): %v", sql, perr)
		}
		return p.Statement
	}

	layout := sqlmodel.AuthTenantLayout()
	ttID := catalog.ObjectID(layout.Base())
	streamID := catalog.ObjectID(60)
	queueID := catalog.ObjectID(61)
	baseMuts := []logentry.Mutation{
		logentry.TablePut{Key: catalog.DescriptorKey(catalog.PublicID), Value: mustEncDesc(&catalog.Namespace{ID: catalog.PublicID})},
		logentry.TablePut{Key: catalog.NameKey(catalog.NoNamespace, catalog.PublicName), Value: mustEncName(catalog.KindNamespace, catalog.PublicID)},
		logentry.TablePut{Key: catalog.DescriptorKey(ttID), Value: mustEncDesc(&catalog.NominalType{ID: ttID, Base: types.Of(types.String), IsTenant: true})},
		logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, sqlmodel.TenantTypeName), Value: mustEncName(catalog.KindType, ttID)},
		logentry.TablePut{Key: catalog.DescriptorKey(streamID), Value: mustEncDesc(&catalog.Stream{ID: streamID, OnFull: catalog.OnFullReject})},
		logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "s"), Value: mustEncName(catalog.KindStream, streamID)},
		logentry.TablePut{Key: catalog.DescriptorKey(queueID), Value: mustEncDesc(&catalog.Queue{
			ID: queueID,
			DeliveryPolicy: catalog.DeliveryPolicy{
				MaxInflight:   opt.Some[uint64](1),
				AckWait:       catalog.ConsumerAckWaitMinMicros,
				MaxDeliver:    1,
				MaxDefer:      1,
				RetryDelayMin: catalog.ConsumerRetryDelayMinMicros,
				RetryDelayMax: catalog.ConsumerRetryDelayMinMicros,
			},
		})},
		logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "q"), Value: mustEncName(catalog.KindQueue, queueID)},
		logentry.TablePut{Key: roleKey, Value: roleVal},
		logentry.TablePut{Key: tokKey, Value: tokVal},
	}

	cases := []struct {
		name   string
		grants []logentry.TablePut
		tenant opt.Val[string]
		sql    string
		want   checkcore.PrivilegeOutcome
	}{
		{
			name:   "select_stream",
			grants: []logentry.TablePut{mustGrant(authz.PrivSelect, catalog.StreamGrantTarget(pubSchema, streamName))},
			sql:    "SELECT * FROM public.s",
			want:   checkcore.PrivilegeAllowed,
		},
		{
			name:   "select_queue",
			grants: []logentry.TablePut{mustGrant(authz.PrivSelect, catalog.QueueGrantTarget(pubSchema, queueName))},
			sql:    "SELECT * FROM public.q",
			want:   checkcore.PrivilegeAllowed,
		},
		{
			name:   "with_cte",
			grants: []logentry.TablePut{mustGrant(authz.PrivSelect, catalog.TableGrantTarget(pubSchema, tblName))},
			sql:    "WITH cte AS (SELECT id FROM public.t) SELECT id FROM cte",
			want:   checkcore.PrivilegeNotModelled,
		},
		{
			name: "on_conflict_excluded_only",
			grants: []logentry.TablePut{
				mustGrant(authz.PrivInsert, catalog.TableGrantTarget(pubSchema, tblName)),
				mustGrant(authz.PrivUpdate, catalog.TableGrantTarget(pubSchema, tblName)),
			},
			sql:  "INSERT INTO public.t (id, v) VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET v = excluded.v",
			want: checkcore.PrivilegeAllowed,
		},
		{
			name: "on_conflict_table_read_without_select_denied",
			grants: []logentry.TablePut{
				mustGrant(authz.PrivInsert, catalog.TableGrantTarget(pubSchema, tblName)),
				mustGrant(authz.PrivUpdate, catalog.TableGrantTarget(pubSchema, tblName)),
			},
			sql:  "INSERT INTO public.t (id, v) VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET v = t.v + excluded.v",
			want: checkcore.PrivilegeDenied,
		},
		{
			name: "any_tenant_with_insert_allowed",
			grants: []logentry.TablePut{
				mustGrant(authz.PrivAnyTenant, catalog.TenantTypeGrantTarget(pubSchema, ttName)),
				mustGrant(authz.PrivInsert, catalog.TableGrantTarget(pubSchema, tblName)),
			},
			tenant: opt.Some("t1"),
			sql:    "INSERT INTO public.t (id) VALUES (1)",
			want:   checkcore.PrivilegeAllowed,
		},
		{
			name: "any_tenant_without_insert_denied",
			grants: []logentry.TablePut{
				mustGrant(authz.PrivAnyTenant, catalog.TenantTypeGrantTarget(pubSchema, ttName)),
			},
			tenant: opt.Some("t1"),
			sql:    "INSERT INTO public.t (id) VALUES (1)",
			want:   checkcore.PrivilegeDenied,
		},
		{
			name:   "update_returning_literal",
			grants: []logentry.TablePut{mustGrant(authz.PrivUpdate, catalog.TableGrantTarget(pubSchema, tblName))},
			sql:    "UPDATE public.t SET v = 1 RETURNING 1",
			want:   checkcore.PrivilegeAllowed,
		},
		{
			name:   "delete_returning_literal",
			grants: []logentry.TablePut{mustGrant(authz.PrivDelete, catalog.TableGrantTarget(pubSchema, tblName))},
			sql:    "DELETE FROM public.t RETURNING 42",
			want:   checkcore.PrivilegeAllowed,
		},
		{
			name:   "insert_returning_literal",
			grants: []logentry.TablePut{mustGrant(authz.PrivInsert, catalog.TableGrantTarget(pubSchema, tblName))},
			sql:    "INSERT INTO public.t (id) VALUES (1) RETURNING 1",
			want:   checkcore.PrivilegeAllowed,
		},
		{
			name:   "update_returning_column_denied",
			grants: []logentry.TablePut{mustGrant(authz.PrivUpdate, catalog.TableGrantTarget(pubSchema, tblName))},
			sql:    "UPDATE public.t SET v = 1 RETURNING v",
			want:   checkcore.PrivilegeDenied,
		},
		{
			name:   "delete_returning_star_denied",
			grants: []logentry.TablePut{mustGrant(authz.PrivDelete, catalog.TableGrantTarget(pubSchema, tblName))},
			sql:    "DELETE FROM public.t RETURNING *",
			want:   checkcore.PrivilegeDenied,
		},
		{
			name:   "insert_returning_column_allowed",
			grants: []logentry.TablePut{mustGrant(authz.PrivInsert, catalog.TableGrantTarget(pubSchema, tblName))},
			sql:    "INSERT INTO public.t (id) VALUES (1) RETURNING id",
			want:   checkcore.PrivilegeAllowed,
		},
		{
			name: "insert_on_conflict_do_update_returning_column_denied",
			grants: []logentry.TablePut{
				mustGrant(authz.PrivInsert, catalog.TableGrantTarget(pubSchema, tblName)),
				mustGrant(authz.PrivUpdate, catalog.TableGrantTarget(pubSchema, tblName)),
			},
			sql:  "INSERT INTO public.t (id, v) VALUES (1, 1) ON CONFLICT (id) DO UPDATE SET v = 1 RETURNING id",
			want: checkcore.PrivilegeDenied,
		},
		{
			name:   "insert_on_conflict_do_nothing_returning_column_allowed",
			grants: []logentry.TablePut{mustGrant(authz.PrivInsert, catalog.TableGrantTarget(pubSchema, tblName))},
			sql:    "INSERT INTO public.t (id, v) VALUES (1, 1) ON CONFLICT (id) DO NOTHING RETURNING id",
			want:   checkcore.PrivilegeAllowed,
		},
		{
			name:   "insert_values_excluded_not_modelled",
			grants: []logentry.TablePut{mustGrant(authz.PrivInsert, catalog.TableGrantTarget(pubSchema, tblName))},
			sql:    "INSERT INTO public.t (id, v) VALUES (1, excluded.v)",
			want:   checkcore.PrivilegeNotModelled,
		},
		{
			name:   "insert_returning_excluded_not_modelled",
			grants: []logentry.TablePut{mustGrant(authz.PrivInsert, catalog.TableGrantTarget(pubSchema, tblName))},
			sql:    "INSERT INTO public.t (id, v) VALUES (1, 1) RETURNING excluded.v",
			want:   checkcore.PrivilegeNotModelled,
		},
		{
			name:   "union_link_path_not_modelled",
			grants: []logentry.TablePut{mustGrant(authz.PrivSelect, catalog.TableGrantTarget(pubSchema, childName))},
			sql:    "SELECT id FROM public.c UNION ALL SELECT p.id FROM public.c",
			want:   checkcore.PrivilegeNotModelled,
		},
		{
			name:   "union_without_select_denied",
			grants: []logentry.TablePut{mustGrant(authz.PrivSelect, catalog.TableGrantTarget(pubSchema, tblName))},
			sql:    "SELECT id FROM public.t UNION ALL SELECT id FROM public.c",
			want:   checkcore.PrivilegeDenied,
		},
		{
			name:   "union_order_by_subquery_not_modelled",
			grants: []logentry.TablePut{mustGrant(authz.PrivSelect, catalog.TableGrantTarget(pubSchema, tblName))},
			sql:    "SELECT id FROM public.t UNION ALL SELECT id FROM public.t ORDER BY (SELECT max(id) FROM public.c)",
			want:   checkcore.PrivilegeNotModelled,
		},
		{
			name:   "union_limit_subquery_not_modelled",
			grants: []logentry.TablePut{mustGrant(authz.PrivSelect, catalog.TableGrantTarget(pubSchema, tblName))},
			sql:    "SELECT id FROM public.t UNION ALL SELECT id FROM public.t ORDER BY id LIMIT (SELECT max(id) FROM public.c)",
			want:   checkcore.PrivilegeNotModelled,
		},
		{
			name: "select_without_select_denied",
			sql:  "SELECT id FROM public.t",
			want: checkcore.PrivilegeDenied,
		},
		{
			name: "update_set_subquery",
			grants: []logentry.TablePut{
				mustGrant(authz.PrivUpdate, catalog.TableGrantTarget(pubSchema, tblName)),
				mustGrant(authz.PrivSelect, catalog.TableGrantTarget(pubSchema, childName)),
			},
			sql:  "UPDATE public.t SET v = (SELECT max(v) FROM public.c)",
			want: checkcore.PrivilegeNotModelled,
		},
		{
			name: "delete_where_exists_subquery",
			grants: []logentry.TablePut{
				mustGrant(authz.PrivDelete, catalog.TableGrantTarget(pubSchema, tblName)),
				mustGrant(authz.PrivSelect, catalog.TableGrantTarget(pubSchema, childName)),
			},
			sql:  "DELETE FROM public.t WHERE EXISTS (SELECT 1 FROM public.c WHERE v = 1)",
			want: checkcore.PrivilegeNotModelled,
		},
		{
			name: "insert_on_conflict_subquery",
			grants: []logentry.TablePut{
				mustGrant(authz.PrivInsert, catalog.TableGrantTarget(pubSchema, tblName)),
				mustGrant(authz.PrivUpdate, catalog.TableGrantTarget(pubSchema, tblName)),
				mustGrant(authz.PrivSelect, catalog.TableGrantTarget(pubSchema, childName)),
			},
			sql:  "INSERT INTO public.t (id, v) VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET v = (SELECT max(v) FROM public.c)",
			want: checkcore.PrivilegeNotModelled,
		},
	}

	uSub, ok := mustParse("UPDATE public.t SET v = (SELECT max(v) FROM public.c)").(*syntax.Update)
	if !ok {
		t.Fatal("expected *syntax.Update")
	}
	if exprHasTableColumnRef(uSub.Set[0].Value, false) {
		t.Fatal("exprHasTableColumnRef must skip columns inside nested Query")
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			muts := append(make([]logentry.Mutation, 0, len(baseMuts)+len(tc.grants)), baseMuts...)
			for _, g := range tc.grants {
				muts = append(muts, g)
			}
			commits := []history.Commit{encodeEntryCommit(t, 1, t0, muts...)}
			ops := []history.Op{
				{ID: 0, Invoked: 1, Ended: 2, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "CREATE ROLE app"}}}}, Outcome: history.OK},
				{
					ID:      1,
					Invoked: 3,
					Ended:   4,
					Request: &history.Request{
						Tenant:    tc.tenant,
						TokenName: opt.Some("tok_app"),
						RoleNames: []string{"app"},
						Body:      history.ExecuteTxRequest{Steps: []history.Step{{SQL: tc.sql}}},
					},
					Outcome: history.Fail,
					Code:    "permission_denied",
					Reason:  "PERMISSION_DENIED",
				},
			}
			hi := &checkcore.HistoryIndex{
				Ops:          ops,
				Statements:   [][]syntax.Statement{nil, {mustParse(tc.sql)}},
				Committed:    map[int][]logentry.LSN{0: {1}},
				CommitOp:     map[logentry.LSN]int{1: 0},
				LSNs:         []logentry.LSN{1},
				LeaderTime:   map[logentry.LSN]time.Time{1: t0},
				TenantLayout: layout,
			}
			idem := &checkcore.IdempotencyIndex{Marker: make([]int64, len(ops)), ByMarker: map[int64]int{}}
			obs, err := buildAuthObs(hi, idem, commits)
			if err != nil {
				t.Fatalf("buildAuthObs: %v", err)
			}
			if obs[1].Privilege != tc.want {
				t.Fatalf("%s: Privilege = %v, want %v", tc.sql, obs[1].Privilege, tc.want)
			}
		})
	}
}

func TestBuildAuthObsLinkMode3AndInvalidOK(t *testing.T) {
	t0 := time.Unix(5000, 0).UTC()
	pubSchema, err := types.ParseName("schema", "public")
	if err != nil {
		t.Fatal(err)
	}
	custName, err := types.ParseName("table", "cust")
	if err != nil {
		t.Fatal(err)
	}
	ordName, err := types.ParseName("table", "ord")
	if err != nil {
		t.Fatal(err)
	}
	linkName, err := types.ParseName("link", "c")
	if err != nil {
		t.Fatal(err)
	}
	nsKey := catalog.NameKey(catalog.NoNamespace, "public")
	nsVal, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID})
	if err != nil {
		t.Fatal(err)
	}
	custTbl := catalog.NewTable(101)
	custID, _ := custTbl.AddColumn("id", types.Of(types.Int64))
	if err := custTbl.SetPrimaryKey("pk_cust", []catalog.ColumnID{custID}); err != nil {
		t.Fatal(err)
	}
	custDescVal, err := catalog.EncodeDescriptor(custTbl)
	if err != nil {
		t.Fatal(err)
	}
	custNameKey := catalog.NameKey(catalog.PublicID, "cust")
	custNameVal, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindTable, ID: 101})
	if err != nil {
		t.Fatal(err)
	}
	ordTbl := catalog.NewTable(102)
	ordID, _ := ordTbl.AddColumn("id", types.Of(types.Int64))
	if err := ordTbl.SetPrimaryKey("pk_ord", []catalog.ColumnID{ordID}); err != nil {
		t.Fatal(err)
	}
	cidCol, _ := ordTbl.AddColumn("cid", types.Of(types.Int64))
	if _, err := ordTbl.AddIndex(cidCol); err != nil {
		t.Fatal(err)
	}
	if _, err := ordTbl.AddLink(catalog.NewLink(linkName, []catalog.ColumnID{cidCol}, 101, pubSchema, custName, true, 0)); err != nil {
		t.Fatal(err)
	}
	ordDescVal, err := catalog.EncodeDescriptor(ordTbl)
	if err != nil {
		t.Fatal(err)
	}
	ordNameKey := catalog.NameKey(catalog.PublicID, "ord")
	ordNameVal, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindTable, ID: 102})
	if err != nil {
		t.Fatal(err)
	}
	roleOrdOnly, _ := authz.ParseRoleName("r_ord")
	roleBoth, _ := authz.ParseRoleName("r_both")
	tokOrd, _ := authz.ParseTokenName("t_ord")
	tokBoth, _ := authz.ParseTokenName("t_both")
	tokReadAll, _ := authz.ParseTokenName("t_ra")
	tokMon, _ := authz.ParseTokenName("t_mon")
	tokExp, _ := authz.ParseTokenName("t_exp")
	tokRot, _ := authz.ParseTokenName("t_rot")

	mustRole := func(r authz.RoleName) logentry.TablePut {
		v, err := catalog.EncodeRoleRecord(catalog.RoleRecord{Name: r, RoleID: opt.Some(ids.ObjectID(10))})
		if err != nil {
			t.Fatal(err)
		}
		return logentry.TablePut{Key: catalog.RoleKey(r), Value: v}
	}
	mustGrant := func(r authz.RoleName, p authz.Privilege, tgt catalog.GrantTarget) logentry.TablePut {
		gr := catalog.GrantRecord{Role: r, Privilege: p, Target: tgt}
		k, err := catalog.GrantKey(gr)
		if err != nil {
			t.Fatal(err)
		}
		v, err := catalog.EncodeGrantRecord(gr)
		if err != nil {
			t.Fatal(err)
		}
		return logentry.TablePut{Key: k, Value: v}
	}
	mustTok := func(id ids.ObjectID, name authz.TokenName, role authz.RoleName, gen authz.TokenGeneration, exp opt.Val[time.Time]) logentry.TablePut {
		v, err := catalog.EncodeTokenRecord(catalog.TokenRecord{
			Name:       name,
			Role:       role,
			Digest:     authz.NewTokenDigest(sha256.Sum256([]byte(name.String()))),
			Generation: gen,
			CreatedAt:  t0,
			ExpiresAt:  exp,
		})
		if err != nil {
			t.Fatal(err)
		}
		return logentry.TablePut{Key: catalog.TokenKey(id), Value: v}
	}
	mustParse := func(sql string) syntax.Statement {
		p, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", sql, perr)
		}
		return p.Statement
	}

	baseMuts := []logentry.Mutation{
		logentry.TablePut{Key: nsKey, Value: nsVal},
		logentry.TablePut{Key: catalog.DescriptorKey(101), Value: custDescVal},
		logentry.TablePut{Key: custNameKey, Value: custNameVal},
		logentry.TablePut{Key: catalog.DescriptorKey(102), Value: ordDescVal},
		logentry.TablePut{Key: ordNameKey, Value: ordNameVal},
		mustRole(roleOrdOnly),
		mustRole(roleBoth),
		mustGrant(roleOrdOnly, authz.PrivSelect, catalog.TableGrantTarget(pubSchema, ordName)),
		mustGrant(roleBoth, authz.PrivSelect, catalog.TableGrantTarget(pubSchema, ordName)),
		mustGrant(roleBoth, authz.PrivSelect, catalog.TableGrantTarget(pubSchema, custName)),
		mustTok(1, tokOrd, roleOrdOnly, 1, opt.None[time.Time]()),
		mustTok(2, tokBoth, roleBoth, 1, opt.None[time.Time]()),
		mustTok(3, tokReadAll, authz.RoleReadAll(), 1, opt.None[time.Time]()),
		mustTok(4, tokMon, authz.RoleMonitor(), 1, opt.None[time.Time]()),
		mustTok(5, tokExp, roleBoth, 1, opt.Some(t0.Add(time.Second))),
		mustTok(6, tokRot, roleBoth, 2, opt.None[time.Time]()),
	}
	commits := []history.Commit{
		encodeEntryCommit(t, 1, t0, baseMuts...),
		encodeEntryCommit(t, 2, t0.Add(10*time.Second), mustRole(roleBoth)),
	}
	linkSQL := "SELECT o.c.id FROM public.ord AS o"
	mode3SQL := "CROSS TENANT SELECT fence_id FROM system.tenant_fences"
	ops := []history.Op{
		{ID: 0, Invoked: 1, Ended: 2, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "CREATE ROLE r"}}}}, Outcome: history.OK},
		{ID: 1, Invoked: 3, Ended: 4, Request: &history.Request{TokenName: opt.Some("t_ord"), RoleNames: []string{"r_ord"}, Body: history.QueryRequest{Step: history.Step{SQL: linkSQL}}}, Outcome: history.Fail, Code: "permission_denied"},
		{ID: 2, Invoked: 3, Ended: 4, Request: &history.Request{TokenName: opt.Some("t_both"), RoleNames: []string{"r_both"}, Body: history.QueryRequest{Step: history.Step{SQL: linkSQL}}}, Outcome: history.Fail, Code: "permission_denied"},
		{ID: 3, Invoked: 3, Ended: 4, Request: &history.Request{TokenName: opt.Some("t_ra"), RoleNames: []string{"read_all"}, Body: history.QueryRequest{Step: history.Step{SQL: mode3SQL}}}, Outcome: history.Fail, Code: "permission_denied"},
		{ID: 4, Invoked: 3, Ended: 4, Request: &history.Request{TokenName: opt.Some("t_mon"), RoleNames: []string{"monitor"}, Body: history.QueryRequest{Step: history.Step{SQL: mode3SQL}}}, Outcome: history.Fail, Code: "permission_denied"},
		{ID: 5, Invoked: 5, Ended: 6, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "SELECT 1"}}}}, Outcome: history.OK},
		{ID: 6, Invoked: 7, Ended: 8, Request: &history.Request{TokenName: opt.Some("t_exp"), RoleNames: []string{"r_both"}, Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}}}, Outcome: history.OK},
		{ID: 7, Invoked: 7, Ended: 8, Request: &history.Request{TokenName: opt.Some("t_rot"), TokenGen: opt.Some(history.TokenGeneration(1)), RoleNames: []string{"r_both"}, Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}}}, Outcome: history.OK},
		{ID: 8, Invoked: 7, Ended: 8, Request: &history.Request{TokenName: opt.Some("t_missing"), RoleNames: []string{"r_both"}, Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}}}, Outcome: history.OK},
	}
	hi := &checkcore.HistoryIndex{
		Ops:        ops,
		Statements: [][]syntax.Statement{nil, {mustParse(linkSQL)}, {mustParse(linkSQL)}, {mustParse(mode3SQL)}, {mustParse(mode3SQL)}, nil, {mustParse("SELECT 1")}, {mustParse("SELECT 1")}, {mustParse("SELECT 1")}},
		Committed:  map[int][]logentry.LSN{0: {1}, 5: {2}},
		CommitOp:   map[logentry.LSN]int{1: 0, 2: 5},
		LSNs:       []logentry.LSN{1, 2},
		LeaderTime: map[logentry.LSN]time.Time{1: t0, 2: t0.Add(10 * time.Second)},
	}
	idem := &checkcore.IdempotencyIndex{Marker: make([]int64, len(ops)), ByMarker: map[int64]int{}}
	obs, _, err := buildAuthObsWithGrants(hi, idem, commits)
	if err != nil {
		t.Fatalf("buildAuthObsWithGrants: %v", err)
	}
	hi.AuthObs = obs
	if obs[1].Privilege != checkcore.PrivilegeDenied {
		t.Errorf("t_ord LINK privilege = %v, want PrivilegeDenied", obs[1].Privilege)
	}
	if obs[2].Privilege != checkcore.PrivilegeAllowed {
		t.Errorf("t_both LINK privilege = %v, want PrivilegeAllowed", obs[2].Privilege)
	}
	if obs[3].Privilege != checkcore.PrivilegeDenied {
		t.Errorf("t_ra Mode 3 privilege = %v, want PrivilegeDenied", obs[3].Privilege)
	}
	if obs[4].Privilege != checkcore.PrivilegeAllowed {
		t.Errorf("t_mon Mode 3 privilege = %v, want PrivilegeAllowed", obs[4].Privilege)
	}
	findings := checkcore.NewFindings(nil, checkcore.Scenes{})
	authcheck.CheckWithOpDenials(hi, idem, nil, findings, nil)
	if got := len(findings.Violations()); got != 5 {
		t.Fatalf("got %d violations %+v, want 5 AU-1 violations (ops 2, 4, 6, 7, 8)", got, findings.Violations())
	}

	// Non-replayed OK table SELECT without SELECT privilege must yield PrivilegeDenied -> TN-3.
	selectSQL := "SELECT id FROM public.cust"
	okOps := append(slices.Clone(ops), history.Op{
		ID:      9,
		Invoked: 7,
		Ended:   8,
		Request: &history.Request{TokenName: opt.Some("t_ord"), TokenGen: opt.Some(history.TokenGeneration(1)), RoleNames: []string{"r_ord"}, Body: history.QueryRequest{Step: history.Step{SQL: selectSQL}}},
		Outcome: history.OK,
	})
	okHi := &checkcore.HistoryIndex{
		Ops:        okOps,
		Statements: append(slices.Clone(hi.Statements), []syntax.Statement{mustParse(selectSQL)}),
		Committed:  hi.Committed,
		CommitOp:   hi.CommitOp,
		LSNs:       hi.LSNs,
		LeaderTime: hi.LeaderTime,
	}
	okIdem := &checkcore.IdempotencyIndex{Marker: make([]int64, len(okOps)), ByMarker: map[int64]int{}}
	okObs, _, err := buildAuthObsWithGrants(okHi, okIdem, commits)
	if err != nil {
		t.Fatalf("buildAuthObsWithGrants (OK unauthorized SELECT): %v", err)
	}
	okHi.AuthObs = okObs
	if okObs[9].Privilege != checkcore.PrivilegeDenied {
		t.Fatalf("unauthorized OK SELECT Privilege = %v, want PrivilegeDenied", okObs[9].Privilege)
	}
	okFindings := checkcore.NewFindings(nil, checkcore.Scenes{})
	authcheck.CheckWithOpDenials(okHi, okIdem, nil, okFindings, nil)
	sawTN3 := false
	for _, v := range okFindings.Violations() {
		if v.Invariant == "TN-3" && strings.Contains(v.Message, "operation 9") {
			sawTN3 = true
		}
	}
	if !sawTN3 {
		t.Fatalf("expected TN-3 violation for unauthorized OK SELECT op 9, got %+v", okFindings.Violations())
	}
}

func TestCheckConsumeAuthDetectsInternalUnauthorizedAndInvalidSubscriptions(t *testing.T) {
	t0 := time.Unix(6000, 0).UTC()
	layout := sqlmodel.AuthTenantLayout()
	ttID := ids.TenantTypeID(layout.Base())
	pubSchema, _ := types.ParseName("schema", "public")
	consName, _ := types.ParseName("consumer", "c_work")
	ttName, _ := types.ParseName("type", sqlmodel.TenantTypeName)
	streamID := catalog.ObjectID(201)
	consID := catalog.ObjectID(202)
	mustEncDesc := func(d catalog.Descriptor) []byte {
		b, err := catalog.EncodeDescriptor(d)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	mustEncName := func(k catalog.ObjectKind, id catalog.ObjectID) []byte {
		b, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: k, ID: id})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	roleFull, _ := authz.ParseRoleName("r_full")
	roleConsOnly, _ := authz.ParseRoleName("r_cons_only")
	roleEmpty, _ := authz.ParseRoleName("r_empty")
	mustRole := func(r authz.RoleName) logentry.TablePut {
		v, err := catalog.EncodeRoleRecord(catalog.RoleRecord{Name: r, RoleID: opt.Some(ids.ObjectID(10))})
		if err != nil {
			t.Fatal(err)
		}
		return logentry.TablePut{Key: catalog.RoleKey(r), Value: v}
	}
	mustGrant := func(r authz.RoleName, p authz.Privilege, tgt catalog.GrantTarget) logentry.TablePut {
		gr := catalog.GrantRecord{Role: r, Privilege: p, Target: tgt}
		k, err := catalog.GrantKey(gr)
		if err != nil {
			t.Fatal(err)
		}
		v, err := catalog.EncodeGrantRecord(gr)
		if err != nil {
			t.Fatal(err)
		}
		return logentry.TablePut{Key: k, Value: v}
	}
	mustTok := func(id ids.ObjectID, name string, role authz.RoleName, gen authz.TokenGeneration, exp opt.Val[time.Time]) logentry.TablePut {
		tn, _ := authz.ParseTokenName(name)
		v, err := catalog.EncodeTokenRecord(catalog.TokenRecord{
			Name:       tn,
			Role:       role,
			Digest:     authz.NewTokenDigest(sha256.Sum256([]byte(name))),
			Generation: gen,
			CreatedAt:  t0,
			ExpiresAt:  exp,
		})
		if err != nil {
			t.Fatal(err)
		}
		return logentry.TablePut{Key: catalog.TokenKey(id), Value: v}
	}
	commits := []history.Commit{
		encodeEntryCommit(t, 1, t0,
			logentry.TablePut{Key: catalog.DescriptorKey(catalog.PublicID), Value: mustEncDesc(&catalog.Namespace{ID: catalog.PublicID})},
			logentry.TablePut{Key: catalog.NameKey(catalog.NoNamespace, catalog.PublicName), Value: mustEncName(catalog.KindNamespace, catalog.PublicID)},
			logentry.TablePut{Key: catalog.DescriptorKey(catalog.ObjectID(ttID)), Value: mustEncDesc(&catalog.NominalType{ID: catalog.ObjectID(ttID), Base: types.Of(types.String), IsTenant: true})},
			logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, sqlmodel.TenantTypeName), Value: mustEncName(catalog.KindType, catalog.ObjectID(ttID))},
			logentry.TablePut{Key: catalog.DescriptorKey(streamID), Value: mustEncDesc(&catalog.Stream{ID: streamID, OnFull: catalog.OnFullReject, Schema: catalog.EventSchema{ColumnSchema: catalog.ColumnSchema{Columns: []catalog.Column{{ID: 1, Name: "tn", Type: types.NominalOf(types.NominalTarget{ID: catalog.ObjectID(ttID), Schema: "public", Name: sqlmodel.TenantTypeName, IsTenant: true}, types.Of(types.String))}}, MaxColumnID: 1, TenantColumn: 1, TenantType: ttID}}})},
			logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "ev_cw"), Value: mustEncName(catalog.KindStream, streamID)},
			logentry.TablePut{Key: catalog.DescriptorKey(consID), Value: mustEncDesc(&catalog.Consumer{ID: consID, Stream: streamID, StreamSchema: "public", StreamName: "ev_cw", Start: catalog.StartEarliest{}, DeliveryPolicy: catalog.DeliveryPolicy{AckWait: catalog.ConsumerAckWaitMinMicros, MaxDeliver: 1, MaxDefer: 1, RetryDelayMin: catalog.ConsumerRetryDelayMinMicros, RetryDelayMax: catalog.ConsumerRetryDelayMinMicros}, TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](1)}})},
			logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "c_work"), Value: mustEncName(catalog.KindConsumer, consID)},
			mustRole(roleFull),
			mustRole(roleConsOnly),
			mustRole(roleEmpty),
			mustGrant(roleFull, authz.PrivConsume, catalog.ConsumerGrantTarget(pubSchema, consName)),
			mustGrant(roleFull, authz.PrivAnyTenant, catalog.TenantTypeGrantTarget(pubSchema, ttName)),
			mustGrant(roleConsOnly, authz.PrivConsume, catalog.ConsumerGrantTarget(pubSchema, consName)),
			mustTok(1, "t_full", roleFull, 1, opt.None[time.Time]()),
			mustTok(2, "t_cons_only", roleConsOnly, 1, opt.None[time.Time]()),
			mustTok(3, "t_empty", roleEmpty, 1, opt.None[time.Time]()),
			mustTok(4, "t_exp", roleFull, 1, opt.Some(t0)),
		),
	}
	hi := &checkcore.HistoryIndex{
		Ops:          []history.Op{{ID: 0, Invoked: 0, Ended: 1, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "CREATE ROLE r"}}}}, Outcome: history.OK}},
		Committed:    map[int][]logentry.LSN{0: {1}},
		CommitOp:     map[logentry.LSN]int{1: 0},
		LSNs:         []logentry.LSN{1},
		LeaderTime:   map[logentry.LSN]time.Time{1: t0},
		TenantLayout: layout,
	}
	idem := &checkcore.IdempotencyIndex{Marker: []int64{0}, ByMarker: map[int64]int{}}
	_, _, state, err := buildAuthObsState(hi, idem, commits)
	if err != nil {
		t.Fatalf("buildAuthObsState: %v", err)
	}
	consumes := []history.ConsumeRecord{
		// Allowed subscription and expected permission_denied failure -> 0 violations.
		{Index: 0, At: 3, Kind: history.ConsumeSubscribed, Consumer: "c_work", OneTenant: "t1", TokenName: opt.Some("t_full"), TokenGen: opt.Some(history.TokenGeneration(1)), Subscribed: &history.SubscribeRecord{Invoked: 2}},
		{Index: 1, At: 3, Kind: history.ConsumeSubscribeFailed, Consumer: "c_work", OneTenant: "t1", TokenName: opt.Some("t_empty"), TokenGen: opt.Some(history.TokenGeneration(1)), SubscribeFailure: &history.SubscribeFailureRecord{Invoked: 2, Code: "permission_denied"}},
		// Violations:
		{Index: 2, At: 3, Kind: history.ConsumeSubscribeFailed, Consumer: "c_work", OneTenant: "t1", TokenName: opt.Some("t_full"), TokenGen: opt.Some(history.TokenGeneration(1)), SubscribeFailure: &history.SubscribeFailureRecord{Invoked: 2, Code: "internal", Error: "boom"}},
		{Index: 3, At: 3, Kind: history.ConsumeSubscribed, Consumer: "c_work", OneTenant: "t1", TokenName: opt.Some("t_cons_only"), TokenGen: opt.Some(history.TokenGeneration(1)), Subscribed: &history.SubscribeRecord{Invoked: 2}},
		{Index: 4, At: 3, Kind: history.ConsumeSubscribed, Consumer: "c_work", OneTenant: "t1", TokenName: opt.Some("t_exp"), TokenGen: opt.Some(history.TokenGeneration(1)), Subscribed: &history.SubscribeRecord{Invoked: 2}},
		{Index: 5, At: 3, Kind: history.ConsumeSubscribeFailed, Consumer: "c_work", OneTenant: "t1", TokenName: opt.Some("t_full"), TokenGen: opt.Some(history.TokenGeneration(1)), SubscribeFailure: &history.SubscribeFailureRecord{Invoked: 2, Code: "unauthenticated"}},
		{Index: 6, At: 3, Kind: history.ConsumeSubscribeFailed, Consumer: "c_work", OneTenant: "t1", TokenName: opt.Some("t_full"), TokenGen: opt.Some(history.TokenGeneration(1)), SubscribeFailure: &history.SubscribeFailureRecord{Invoked: 2, Code: "permission_denied"}},
	}
	findings := checkcore.NewFindings(nil, checkcore.Scenes{})
	checkConsumeAuth(hi, idem, consumes, state, findings)
	vs := findings.Violations()
	if len(vs) != 5 {
		t.Fatalf("got %d violations %+v, want 5 (consume 2=AU-1, 3=TN-3, 4=AU-1, 5=AU-1, 6=AU-1)", len(vs), vs)
	}
	wantInv := map[string]string{"consume 2": "AU-1", "consume 3": "TN-3", "consume 4": "AU-1", "consume 5": "AU-1", "consume 6": "AU-1"}
	for prefix, inv := range wantInv {
		found := false
		for _, v := range vs {
			if strings.HasPrefix(v.Message, prefix) && v.Invariant == inv {
				found = true
			}
		}
		if !found {
			t.Errorf("missing %s violation for %s in %+v", inv, prefix, vs)
		}
	}
}

func TestCheckConsumeAuthEventWindowBoundaries(t *testing.T) {
	t0 := time.Unix(7000, 0).UTC()
	layout := sqlmodel.AuthTenantLayout()
	ttID := ids.TenantTypeID(layout.Base())
	pubSchema, _ := types.ParseName("schema", "public")
	consName, _ := types.ParseName("consumer", "c_work")
	ttName, _ := types.ParseName("type", sqlmodel.TenantTypeName)
	streamID := catalog.ObjectID(301)
	consID := catalog.ObjectID(302)
	mustEncDesc := func(d catalog.Descriptor) []byte {
		b, err := catalog.EncodeDescriptor(d)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	mustEncName := func(k catalog.ObjectKind, id catalog.ObjectID) []byte {
		b, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: k, ID: id})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	role, _ := authz.ParseRoleName("r_dyn")
	mustRole := func(r authz.RoleName) logentry.TablePut {
		v, err := catalog.EncodeRoleRecord(catalog.RoleRecord{Name: r, RoleID: opt.Some(ids.ObjectID(10))})
		if err != nil {
			t.Fatal(err)
		}
		return logentry.TablePut{Key: catalog.RoleKey(r), Value: v}
	}
	grantConsume := func() (key, val []byte) {
		gr := catalog.GrantRecord{Role: role, Privilege: authz.PrivConsume, Target: catalog.ConsumerGrantTarget(pubSchema, consName)}
		k, err := catalog.GrantKey(gr)
		if err != nil {
			t.Fatal(err)
		}
		v, err := catalog.EncodeGrantRecord(gr)
		if err != nil {
			t.Fatal(err)
		}
		return k, v
	}
	mustGrantAnyTenant := func() logentry.TablePut {
		gr := catalog.GrantRecord{Role: role, Privilege: authz.PrivAnyTenant, Target: catalog.TenantTypeGrantTarget(pubSchema, ttName)}
		k, err := catalog.GrantKey(gr)
		if err != nil {
			t.Fatal(err)
		}
		v, err := catalog.EncodeGrantRecord(gr)
		if err != nil {
			t.Fatal(err)
		}
		return logentry.TablePut{Key: k, Value: v}
	}
	mustTok := func() logentry.TablePut {
		tn, _ := authz.ParseTokenName("t_dyn")
		v, err := catalog.EncodeTokenRecord(catalog.TokenRecord{
			Name:       tn,
			Role:       role,
			Digest:     authz.NewTokenDigest(sha256.Sum256([]byte("t_dyn"))),
			Generation: 1,
			CreatedAt:  t0,
			ExpiresAt:  opt.None[time.Time](),
		})
		if err != nil {
			t.Fatal(err)
		}
		return logentry.TablePut{Key: catalog.TokenKey(1), Value: v}
	}
	baseMuts := func(withConsume bool) []logentry.Mutation {
		muts := []logentry.Mutation{
			logentry.TablePut{Key: catalog.DescriptorKey(catalog.PublicID), Value: mustEncDesc(&catalog.Namespace{ID: catalog.PublicID})},
			logentry.TablePut{Key: catalog.NameKey(catalog.NoNamespace, catalog.PublicName), Value: mustEncName(catalog.KindNamespace, catalog.PublicID)},
			logentry.TablePut{Key: catalog.DescriptorKey(catalog.ObjectID(ttID)), Value: mustEncDesc(&catalog.NominalType{ID: catalog.ObjectID(ttID), Base: types.Of(types.String), IsTenant: true})},
			logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, sqlmodel.TenantTypeName), Value: mustEncName(catalog.KindType, catalog.ObjectID(ttID))},
			logentry.TablePut{Key: catalog.DescriptorKey(streamID), Value: mustEncDesc(&catalog.Stream{ID: streamID, OnFull: catalog.OnFullReject, Schema: catalog.EventSchema{ColumnSchema: catalog.ColumnSchema{Columns: []catalog.Column{{ID: 1, Name: "tn", Type: types.NominalOf(types.NominalTarget{ID: catalog.ObjectID(ttID), Schema: "public", Name: sqlmodel.TenantTypeName, IsTenant: true}, types.Of(types.String))}}, MaxColumnID: 1, TenantColumn: 1, TenantType: ttID}}})},
			logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "ev_cw"), Value: mustEncName(catalog.KindStream, streamID)},
			logentry.TablePut{Key: catalog.DescriptorKey(consID), Value: mustEncDesc(&catalog.Consumer{ID: consID, Stream: streamID, StreamSchema: "public", StreamName: "ev_cw", Start: catalog.StartEarliest{}, DeliveryPolicy: catalog.DeliveryPolicy{AckWait: catalog.ConsumerAckWaitMinMicros, MaxDeliver: 1, MaxDefer: 1, RetryDelayMin: catalog.ConsumerRetryDelayMinMicros, RetryDelayMax: catalog.ConsumerRetryDelayMinMicros}, TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](1)}})},
			logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "c_work"), Value: mustEncName(catalog.KindConsumer, consID)},
			mustRole(role),
			mustGrantAnyTenant(),
			mustTok(),
		}
		if withConsume {
			k, v := grantConsume()
			muts = append(muts, logentry.TablePut{Key: k, Value: v})
		}
		return muts
	}

	// Lower bound: Consume starts at event count invoked=5 and ends at at=10.
	// A REVOKE ending at invoked-1 precedes Consume (TN-3); ending at invoked
	// or invoked+1 overlaps Consume so the pre-REVOKE grant was visible (OK).
	t.Run("lower_bound", func(t *testing.T) {
		const invoked, at = 5, 10
		gk, _ := grantConsume()
		commits := []history.Commit{
			encodeEntryCommit(t, 1, t0, baseMuts(true)...),
			encodeEntryCommit(t, 2, t0.Add(time.Second), logentry.TableDelete{Key: gk}),
		}
		for _, tc := range []struct {
			name        string
			revokeEnded int
			wantTN3     bool
		}{
			{name: "ended_before_invoked", revokeEnded: invoked - 1, wantTN3: true},
			{name: "ended_at_invoked", revokeEnded: invoked, wantTN3: false},
			{name: "ended_after_invoked", revokeEnded: invoked + 1, wantTN3: false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ops := []history.Op{
					{ID: 0, Invoked: 0, Ended: 1, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "GRANT CONSUME"}}}}, Outcome: history.OK},
					{ID: 1, Invoked: 2, Ended: tc.revokeEnded, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "REVOKE CONSUME"}}}}, Outcome: history.OK},
				}
				hi := &checkcore.HistoryIndex{
					Ops:          ops,
					Committed:    map[int][]logentry.LSN{0: {1}, 1: {2}},
					CommitOp:     map[logentry.LSN]int{1: 0, 2: 1},
					LSNs:         []logentry.LSN{1, 2},
					LeaderTime:   map[logentry.LSN]time.Time{1: t0, 2: t0.Add(time.Second)},
					TenantLayout: layout,
				}
				idem := &checkcore.IdempotencyIndex{Marker: make([]int64, len(ops)), ByMarker: map[int64]int{}}
				_, _, state, err := buildAuthObsState(hi, idem, commits)
				if err != nil {
					t.Fatalf("buildAuthObsState: %v", err)
				}
				consumes := []history.ConsumeRecord{{
					Index:      0,
					At:         at,
					Kind:       history.ConsumeSubscribed,
					Consumer:   "c_work",
					OneTenant:  "t1",
					TokenName:  opt.Some("t_dyn"),
					TokenGen:   opt.Some(history.TokenGeneration(1)),
					Subscribed: &history.SubscribeRecord{Invoked: invoked},
				}}
				findings := checkcore.NewFindings(nil, checkcore.Scenes{})
				checkConsumeAuth(hi, idem, consumes, state, findings)
				vs := findings.Violations()
				if tc.wantTN3 && (len(vs) != 1 || vs[0].Invariant != "TN-3") {
					t.Fatalf("got violations %+v, want 1 TN-3", vs)
				}
				if !tc.wantTN3 && len(vs) != 0 {
					t.Fatalf("got unexpected violations %+v, want none", vs)
				}
			})
		}
	})

	// Upper bound: Consume starts at event count invoked=2 and ends at at=5.
	// A GRANT starting at at-1 overlaps Consume (OK); starting at at or at+1
	// begins after Consume ended so only the unprivileged snapshot holds (TN-3).
	t.Run("upper_bound", func(t *testing.T) {
		const invoked, at = 2, 5
		gk, gv := grantConsume()
		commits := []history.Commit{
			encodeEntryCommit(t, 1, t0, baseMuts(false)...),
			encodeEntryCommit(t, 2, t0.Add(time.Second), logentry.TablePut{Key: gk, Value: gv}),
		}
		for _, tc := range []struct {
			name         string
			grantInvoked int
			wantTN3      bool
		}{
			{name: "started_before_at", grantInvoked: at - 1, wantTN3: false},
			{name: "started_at_at", grantInvoked: at, wantTN3: true},
			{name: "started_after_at", grantInvoked: at + 1, wantTN3: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ops := []history.Op{
					{ID: 0, Invoked: 0, Ended: 1, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "CREATE ROLE r_dyn"}}}}, Outcome: history.OK},
					{ID: 1, Invoked: tc.grantInvoked, Ended: 8, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "GRANT CONSUME"}}}}, Outcome: history.OK},
				}
				hi := &checkcore.HistoryIndex{
					Ops:          ops,
					Committed:    map[int][]logentry.LSN{0: {1}, 1: {2}},
					CommitOp:     map[logentry.LSN]int{1: 0, 2: 1},
					LSNs:         []logentry.LSN{1, 2},
					LeaderTime:   map[logentry.LSN]time.Time{1: t0, 2: t0.Add(time.Second)},
					TenantLayout: layout,
				}
				idem := &checkcore.IdempotencyIndex{Marker: make([]int64, len(ops)), ByMarker: map[int64]int{}}
				_, _, state, err := buildAuthObsState(hi, idem, commits)
				if err != nil {
					t.Fatalf("buildAuthObsState: %v", err)
				}
				consumes := []history.ConsumeRecord{{
					Index:      0,
					At:         at,
					Kind:       history.ConsumeSubscribed,
					Consumer:   "c_work",
					OneTenant:  "t1",
					TokenName:  opt.Some("t_dyn"),
					TokenGen:   opt.Some(history.TokenGeneration(1)),
					Subscribed: &history.SubscribeRecord{Invoked: invoked},
				}}
				findings := checkcore.NewFindings(nil, checkcore.Scenes{})
				checkConsumeAuth(hi, idem, consumes, state, findings)
				vs := findings.Violations()
				if tc.wantTN3 && (len(vs) != 1 || vs[0].Invariant != "TN-3") {
					t.Fatalf("got violations %+v, want 1 TN-3", vs)
				}
				if !tc.wantTN3 && len(vs) != 0 {
					t.Fatalf("got unexpected violations %+v, want none", vs)
				}
			})
		}
	})
}

func TestObserveAuthOpMidWindowRotationReportsOnlyTN3(t *testing.T) {
	t0 := time.Unix(8000, 0).UTC()
	nsKey := catalog.NameKey(catalog.NoNamespace, "public")
	nsVal, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID})
	if err != nil {
		t.Fatal(err)
	}
	tbl := catalog.NewTable(401)
	idCol, _ := tbl.AddColumn("id", types.Of(types.Int64))
	if err := tbl.SetPrimaryKey("pk_t", []catalog.ColumnID{idCol}); err != nil {
		t.Fatal(err)
	}
	tblDescVal, err := catalog.EncodeDescriptor(tbl)
	if err != nil {
		t.Fatal(err)
	}
	tblNameKey := catalog.NameKey(catalog.PublicID, "t")
	tblNameVal, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindTable, ID: 401})
	if err != nil {
		t.Fatal(err)
	}
	roleEmpty, _ := authz.ParseRoleName("r_empty")
	roleVal, err := catalog.EncodeRoleRecord(catalog.RoleRecord{Name: roleEmpty, RoleID: opt.Some(ids.ObjectID(11))})
	if err != nil {
		t.Fatal(err)
	}
	tokName, _ := authz.ParseTokenName("t_rot")
	tokPut := func(gen authz.TokenGeneration) logentry.TablePut {
		v, err := catalog.EncodeTokenRecord(catalog.TokenRecord{
			Name:       tokName,
			Role:       roleEmpty,
			Digest:     authz.NewTokenDigest(sha256.Sum256([]byte("t_rot"))),
			Generation: gen,
			CreatedAt:  t0,
			ExpiresAt:  opt.None[time.Time](),
		})
		if err != nil {
			t.Fatal(err)
		}
		return logentry.TablePut{Key: catalog.TokenKey(1), Value: v}
	}
	commits := []history.Commit{
		encodeEntryCommit(t, 1, t0,
			logentry.TablePut{Key: nsKey, Value: nsVal},
			logentry.TablePut{Key: catalog.DescriptorKey(401), Value: tblDescVal},
			logentry.TablePut{Key: tblNameKey, Value: tblNameVal},
			logentry.TablePut{Key: catalog.RoleKey(roleEmpty), Value: roleVal},
			tokPut(1),
		),
		encodeEntryCommit(t, 2, t0.Add(time.Second), tokPut(2)),
	}
	p, perr := syntax.Parse("SELECT id FROM public.t")
	if perr != nil {
		t.Fatal(perr)
	}
	ops := []history.Op{
		{ID: 0, Invoked: 0, Ended: 1, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "CREATE TOKEN t_rot"}}}}, Outcome: history.OK},
		{ID: 1, Invoked: 2, Ended: 5, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "ALTER TOKEN t_rot ROTATE"}}}}, Outcome: history.OK},
		{
			ID:      2,
			Invoked: 3,
			Ended:   6,
			Request: &history.Request{
				TokenName: opt.Some("t_rot"),
				TokenGen:  opt.Some(history.TokenGeneration(1)),
				RoleNames: []string{"r_empty"},
				Body:      history.QueryRequest{Step: history.Step{SQL: "SELECT id FROM public.t"}},
			},
			Outcome: history.OK,
		},
	}
	hi := &checkcore.HistoryIndex{
		Ops:        ops,
		Statements: [][]syntax.Statement{nil, nil, {p.Statement}},
		Committed:  map[int][]logentry.LSN{0: {1}, 1: {2}},
		CommitOp:   map[logentry.LSN]int{1: 0, 2: 1},
		LSNs:       []logentry.LSN{1, 2},
		LeaderTime: map[logentry.LSN]time.Time{1: t0, 2: t0.Add(time.Second)},
	}
	idem := &checkcore.IdempotencyIndex{Marker: make([]int64, len(ops)), ByMarker: map[int64]int{}}
	obs, _, err := buildAuthObsWithGrants(hi, idem, commits)
	if err != nil {
		t.Fatalf("buildAuthObsWithGrants: %v", err)
	}
	hi.AuthObs = obs
	if obs[2].Privilege != checkcore.PrivilegeDenied {
		t.Fatalf("op 2 Privilege = %v, want PrivilegeDenied", obs[2].Privilege)
	}
	gen, hasGen := obs[2].Credential.Generation.Get()
	if !obs[2].TokenLive || !hasGen || gen != 1 {
		t.Fatalf("op 2 observation = %+v, want live credential from generation 1", obs[2])
	}
	findings := checkcore.NewFindings(nil, checkcore.Scenes{})
	authcheck.CheckWithOpDenials(hi, idem, nil, findings, nil)
	vs := findings.Violations()
	if len(vs) != 1 || vs[0].Invariant != "TN-3" {
		t.Fatalf("got violations %+v, want strictly 1 TN-3 violation and no AU-1", vs)
	}
}

func TestObserveAuthOpUnknownCommittedWithConcurrentDropAndPreSnapshot(t *testing.T) {
	t0 := time.Unix(9000, 0).UTC()
	appRole, err := authz.ParseRoleName("app")
	if err != nil {
		t.Fatal(err)
	}
	tokName, err := authz.ParseTokenName("tok_app")
	if err != nil {
		t.Fatal(err)
	}
	roleVal, err := catalog.EncodeRoleRecord(catalog.RoleRecord{Name: appRole, RoleID: opt.Some(ids.ObjectID(10))})
	if err != nil {
		t.Fatal(err)
	}
	tokID := ids.ObjectID(90)
	tokKey := catalog.TokenKey(tokID)
	d1 := authz.NewTokenDigest(sha256.Sum256([]byte("unknown-committed")))
	tokVal, err := catalog.EncodeTokenRecord(catalog.TokenRecord{
		Name:       tokName,
		Role:       appRole,
		Digest:     d1,
		Generation: 1,
		CreatedAt:  t0,
		ExpiresAt:  opt.Some(t0.Add(time.Hour)),
	})
	if err != nil {
		t.Fatal(err)
	}
	p, perr := syntax.Parse("SELECT 1")
	if perr != nil {
		t.Fatal(perr)
	}

	t.Run("concurrent_drop_token_no_false_AU1", func(t *testing.T) {
		commits := []history.Commit{
			encodeEntryCommit(t, 1, t0,
				logentry.TablePut{Key: catalog.RoleKey(appRole), Value: roleVal},
				logentry.TablePut{Key: tokKey, Value: tokVal},
			),
			encodeEntryCommit(t, 2, t0.Add(5*time.Second),
				logentry.TableDelete{Key: tokKey},
			),
		}
		ops := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK},
			{ID: 1, Invoked: 2, Ended: -1, Request: &history.Request{TokenName: opt.Some("tok_app"), TokenGen: opt.Some(history.TokenGeneration(1)), RoleNames: []string{"app"}, Body: history.ExecuteTxRequest{}}, Outcome: history.Unknown},
			{ID: 2, Invoked: 3, Ended: 4, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Outcome: history.OK},
		}
		hi := &checkcore.HistoryIndex{
			Ops:        ops,
			Statements: [][]syntax.Statement{nil, {p.Statement}, nil},
			Committed:  map[int][]logentry.LSN{0: {1}, 1: {3}, 2: {2}},
			CommitOp:   map[logentry.LSN]int{1: 0, 2: 2, 3: 1},
			LSNs:       []logentry.LSN{1, 2, 3},
			LeaderTime: map[logentry.LSN]time.Time{1: t0, 2: t0.Add(5 * time.Second), 3: t0.Add(6 * time.Second)},
		}
		idem := &checkcore.IdempotencyIndex{Group: []int{-1, -1, -1}, Marker: make([]int64, len(ops)), ByMarker: map[int64]int{}}
		obs, err := buildAuthObs(hi, idem, commits)
		if err != nil {
			t.Fatalf("buildAuthObs: %v", err)
		}
		hi.AuthObs = obs
		if !obs[1].TokenLive {
			t.Fatalf("op 1 (Unknown + committed concurrent with DROP TOKEN) TokenLive = false, want true: %+v", obs[1])
		}
		findings := checkcore.NewFindings(nil, checkcore.Scenes{})
		authcheck.CheckWithOpDenials(hi, idem, nil, findings, nil)
		if len(findings.Violations()) != 0 {
			t.Fatalf("unexpected violations: %+v", findings.Violations())
		}
	})

	t.Run("endIdx_negative_unknown_committed_flags_AU1", func(t *testing.T) {
		commits := []history.Commit{
			encodeEntryCommit(t, 1, t0,
				logentry.TablePut{Key: catalog.RoleKey(appRole), Value: roleVal},
				logentry.TablePut{Key: tokKey, Value: tokVal},
			),
		}
		ops := []history.Op{
			{ID: 0, Invoked: 0, Ended: -1, Request: &history.Request{TokenName: opt.Some("tok_app"), TokenGen: opt.Some(history.TokenGeneration(1)), RoleNames: []string{"app"}, Body: history.ExecuteTxRequest{}}, Outcome: history.Unknown},
		}
		hi := &checkcore.HistoryIndex{
			Ops:        ops,
			Statements: [][]syntax.Statement{{p.Statement}},
			Committed:  map[int][]logentry.LSN{0: {1}},
			CommitOp:   map[logentry.LSN]int{1: 0},
			LSNs:       []logentry.LSN{1},
			LeaderTime: map[logentry.LSN]time.Time{1: t0},
		}
		idem := &checkcore.IdempotencyIndex{Group: []int{-1}, Marker: []int64{0}, ByMarker: map[int64]int{}}
		obs, err := buildAuthObs(hi, idem, commits)
		if err != nil {
			t.Fatalf("buildAuthObs: %v", err)
		}
		hi.AuthObs = obs
		o, has := obs[0]
		if !has || o.TokenLive {
			t.Fatalf("obs[0] = (%+v, %v), want present with TokenLive=false", o, has)
		}
		findings := checkcore.NewFindings(nil, checkcore.Scenes{})
		authcheck.CheckWithOpDenials(hi, idem, nil, findings, nil)
		if vs := findings.Violations(); len(vs) != 1 || vs[0].Invariant != "AU-1" {
			t.Fatalf("violations = %+v, want single AU-1", vs)
		}
	})
}

func TestObserveAuthOpSharedMarkerCommitAndRotationWindow(t *testing.T) {
	t0 := time.Unix(10000, 0).UTC()
	appRole, err := authz.ParseRoleName("app")
	if err != nil {
		t.Fatal(err)
	}
	tokName, err := authz.ParseTokenName("tok_app")
	if err != nil {
		t.Fatal(err)
	}
	pubSchema, err := types.ParseName("schema", "public")
	if err != nil {
		t.Fatal(err)
	}
	markerTblName, err := types.ParseName("table", "marker")
	if err != nil {
		t.Fatal(err)
	}
	roleVal, err := catalog.EncodeRoleRecord(catalog.RoleRecord{Name: appRole, RoleID: opt.Some(ids.ObjectID(10))})
	if err != nil {
		t.Fatal(err)
	}
	insertMarkerGrant := catalog.GrantRecord{
		Role:      appRole,
		Privilege: authz.PrivInsert,
		Target:    catalog.TableGrantTarget(pubSchema, markerTblName),
	}
	insertMarkerGrantKey, err := catalog.GrantKey(insertMarkerGrant)
	if err != nil {
		t.Fatal(err)
	}
	insertMarkerGrantVal, err := catalog.EncodeGrantRecord(insertMarkerGrant)
	if err != nil {
		t.Fatal(err)
	}
	tokID := ids.ObjectID(91)
	tokKey := catalog.TokenKey(tokID)
	d1 := authz.NewTokenDigest(sha256.Sum256([]byte("shared-marker-d1")))
	d2 := authz.NewTokenDigest(sha256.Sum256([]byte("shared-marker-d2")))
	encodeTok := func(gen authz.TokenGeneration, d authz.TokenDigest, exp time.Time) []byte {
		t.Helper()
		b, err := catalog.EncodeTokenRecord(catalog.TokenRecord{
			Name:       tokName,
			Role:       appRole,
			Digest:     d,
			Generation: gen,
			CreatedAt:  t0,
			ExpiresAt:  opt.Some(exp),
		})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	authSeedMuts := func(tokVal []byte) []logentry.Mutation {
		return []logentry.Mutation{
			logentry.TablePut{Key: catalog.RoleKey(appRole), Value: roleVal},
			logentry.TablePut{Key: insertMarkerGrantKey, Value: insertMarkerGrantVal},
			logentry.TablePut{Key: tokKey, Value: tokVal},
		}
	}
	markerSQL := "INSERT INTO marker (id) VALUES ($p1)"
	markerStep := history.Step{SQL: markerSQL, Params: []history.Value{{Int64: new(int64(101))}}}
	parsedMarker, perr := syntax.Parse(markerSQL)
	if perr != nil {
		t.Fatal(perr)
	}
	markerReq := func(gen history.TokenGeneration) *history.Request {
		return &history.Request{
			TokenName: opt.Some("tok_app"),
			TokenGen:  opt.Some(gen),
			RoleNames: []string{"app"},
			Body: history.ExecuteTxRequest{
				Key:        opt.Some("k1"),
				TTLSeconds: opt.Some[int64](3600),
				Steps:      []history.Step{markerStep},
			},
		}
	}
	markerReqNoAuth := func() *history.Request {
		return &history.Request{
			Body: history.ExecuteTxRequest{
				Key:        opt.Some("k1"),
				TTLSeconds: opt.Some[int64](3600),
				Steps:      []history.Step{markerStep},
			},
		}
	}
	plainReq := func(sql string) *history.Request {
		return &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: sql}}}}
	}

	cases := []struct {
		name      string
		setup     func(t *testing.T) (*checkcore.HistoryIndex, *checkcore.IdempotencyIndex, []history.Commit, int)
		wantInv   string
		wantBasis checkcore.DenialBasis
		wantNoObs bool
		wantObs   bool
		wantLive  bool
		wantGen   authz.TokenGeneration
	}{
		{
			name: "gen1_unauth_rotation_in_window",
			setup: func(t *testing.T) (*checkcore.HistoryIndex, *checkcore.IdempotencyIndex, []history.Commit, int) {
				commits := []history.Commit{
					encodeEntryCommit(t, 1, t0, authSeedMuts(encodeTok(1, d1, t0.Add(time.Hour)))...),
					encodeEntryCommit(t, 2, t0.Add(500*time.Millisecond)),
					encodeEntryCommit(t, 3, t0.Add(time.Second),
						logentry.TablePut{Key: tokKey, Value: encodeTok(2, d2, t0.Add(2*time.Hour))},
					),
				}
				ops := []history.Op{
					{ID: 0, Invoked: 0, Ended: 1, Request: plainReq("CREATE TOKEN tok_app"), Outcome: history.OK},
					{ID: 1, Invoked: 2, Ended: 3, Request: markerReq(1), Outcome: history.OK},
					{ID: 2, Invoked: 4, Ended: 7, Request: plainReq("ALTER TOKEN tok_app"), Outcome: history.OK},
					{ID: 3, Invoked: 5, Ended: 6, Request: markerReq(1), Outcome: history.Fail, Code: "unauthenticated"},
				}
				hi := &checkcore.HistoryIndex{
					Ops:        ops,
					Statements: [][]syntax.Statement{nil, {parsedMarker.Statement}, nil, {parsedMarker.Statement}},
					Committed:  map[int][]logentry.LSN{0: {1}, 1: {2}, 2: {3}, 3: {2}},
					CommitOp:   map[logentry.LSN]int{1: 0, 2: 1, 3: 2},
					LSNs:       []logentry.LSN{1, 2, 3},
					LeaderTime: map[logentry.LSN]time.Time{1: t0, 2: t0.Add(500 * time.Millisecond), 3: t0.Add(time.Second)},
				}
				idem := &checkcore.IdempotencyIndex{Marker: make([]int64, len(ops)), ByMarker: map[int64]int{}}
				return hi, idem, commits, 3
			},
			wantBasis: checkcore.DenialBasisTokenRotated,
		},
		{
			name: "gen1_unknown_concurrent_with_rotation",
			setup: func(t *testing.T) (*checkcore.HistoryIndex, *checkcore.IdempotencyIndex, []history.Commit, int) {
				commits := []history.Commit{
					encodeEntryCommit(t, 1, t0, authSeedMuts(encodeTok(1, d1, t0.Add(time.Hour)))...),
					encodeEntryCommit(t, 2, t0.Add(500*time.Millisecond)),
					encodeEntryCommit(t, 3, t0.Add(time.Second),
						logentry.TablePut{Key: tokKey, Value: encodeTok(2, d2, t0.Add(2*time.Hour))},
					),
				}
				ops := []history.Op{
					{ID: 0, Invoked: 0, Ended: 1, Request: plainReq("CREATE TOKEN tok_app"), Outcome: history.OK},
					{ID: 1, Invoked: 2, Ended: 3, Request: markerReq(1), Outcome: history.OK},
					{ID: 2, Invoked: 4, Ended: 7, Request: plainReq("ALTER TOKEN tok_app"), Outcome: history.OK},
					{ID: 3, Invoked: 5, Ended: -1, Request: markerReq(1), Outcome: history.Unknown},
				}
				hi := &checkcore.HistoryIndex{
					Ops:        ops,
					Statements: [][]syntax.Statement{nil, {parsedMarker.Statement}, nil, {parsedMarker.Statement}},
					Committed:  map[int][]logentry.LSN{0: {1}, 1: {2}, 2: {3}, 3: {2}},
					CommitOp:   map[logentry.LSN]int{1: 0, 2: 1, 3: 2},
					LSNs:       []logentry.LSN{1, 2, 3},
					LeaderTime: map[logentry.LSN]time.Time{1: t0, 2: t0.Add(500 * time.Millisecond), 3: t0.Add(time.Second)},
				}
				idem := &checkcore.IdempotencyIndex{Marker: make([]int64, len(ops)), ByMarker: map[int64]int{}}
				return hi, idem, commits, 3
			},
			wantObs:  true,
			wantLive: true,
			wantGen:  2,
		},
		{
			name: "gen1_unavailable_after_rotation",
			setup: func(t *testing.T) (*checkcore.HistoryIndex, *checkcore.IdempotencyIndex, []history.Commit, int) {
				commits := []history.Commit{
					encodeEntryCommit(t, 1, t0, authSeedMuts(encodeTok(1, d1, t0.Add(time.Hour)))...),
					encodeEntryCommit(t, 2, t0.Add(500*time.Millisecond)),
					encodeEntryCommit(t, 3, t0.Add(time.Second),
						logentry.TablePut{Key: tokKey, Value: encodeTok(2, d2, t0.Add(2*time.Hour))},
					),
				}
				ops := []history.Op{
					{ID: 0, Invoked: 0, Ended: 1, Request: plainReq("CREATE TOKEN tok_app"), Outcome: history.OK},
					{ID: 1, Invoked: 2, Ended: 3, Request: markerReq(1), Outcome: history.OK},
					{ID: 2, Invoked: 4, Ended: 5, Request: plainReq("ALTER TOKEN tok_app"), Outcome: history.OK},
					{ID: 3, Invoked: 6, Ended: 7, Request: markerReq(1), Outcome: history.Fail, Code: "unavailable"},
				}
				hi := &checkcore.HistoryIndex{
					Ops:        ops,
					Statements: [][]syntax.Statement{nil, {parsedMarker.Statement}, nil, {parsedMarker.Statement}},
					Committed:  map[int][]logentry.LSN{0: {1}, 1: {2}, 2: {3}, 3: {2}},
					CommitOp:   map[logentry.LSN]int{1: 0, 2: 1, 3: 2},
					LSNs:       []logentry.LSN{1, 2, 3},
					LeaderTime: map[logentry.LSN]time.Time{1: t0, 2: t0.Add(500 * time.Millisecond), 3: t0.Add(time.Second)},
				}
				idem := &checkcore.IdempotencyIndex{Marker: make([]int64, len(ops)), ByMarker: map[int64]int{}}
				return hi, idem, commits, 3
			},
		},
		{
			name: "gen2_unauth_rotation_in_window",
			setup: func(t *testing.T) (*checkcore.HistoryIndex, *checkcore.IdempotencyIndex, []history.Commit, int) {
				commits := []history.Commit{
					encodeEntryCommit(t, 1, t0, authSeedMuts(encodeTok(1, d1, t0.Add(time.Hour)))...),
					encodeEntryCommit(t, 2, t0.Add(500*time.Millisecond)),
					encodeEntryCommit(t, 3, t0.Add(time.Second),
						logentry.TablePut{Key: tokKey, Value: encodeTok(2, d2, t0.Add(2*time.Hour))},
					),
				}
				ops := []history.Op{
					{ID: 0, Invoked: 0, Ended: 1, Request: plainReq("CREATE TOKEN tok_app"), Outcome: history.OK},
					{ID: 1, Invoked: 2, Ended: 3, Request: markerReq(1), Outcome: history.OK},
					{ID: 2, Invoked: 4, Ended: 7, Request: plainReq("ALTER TOKEN tok_app"), Outcome: history.OK},
					{ID: 3, Invoked: 5, Ended: 6, Request: markerReq(2), Outcome: history.Fail, Code: "unauthenticated"},
				}
				hi := &checkcore.HistoryIndex{
					Ops:        ops,
					Statements: [][]syntax.Statement{nil, {parsedMarker.Statement}, nil, {parsedMarker.Statement}},
					Committed:  map[int][]logentry.LSN{0: {1}, 1: {2}, 2: {3}, 3: {2}},
					CommitOp:   map[logentry.LSN]int{1: 0, 2: 1, 3: 2},
					LSNs:       []logentry.LSN{1, 2, 3},
					LeaderTime: map[logentry.LSN]time.Time{1: t0, 2: t0.Add(500 * time.Millisecond), 3: t0.Add(time.Second)},
				}
				idem := &checkcore.IdempotencyIndex{Marker: make([]int64, len(ops)), ByMarker: map[int64]int{}}
				return hi, idem, commits, 3
			},
			wantBasis: checkcore.DenialBasisTokenRotated,
		},
		{
			name: "endIdx_negative_shared_marker_unavailable_no_AU1",
			setup: func(t *testing.T) (*checkcore.HistoryIndex, *checkcore.IdempotencyIndex, []history.Commit, int) {
				commits := []history.Commit{
					encodeEntryCommit(t, 1, t0),
					encodeEntryCommit(t, 2, t0.Add(time.Second), authSeedMuts(encodeTok(1, d1, t0.Add(time.Hour)))...),
				}
				ops := []history.Op{
					{ID: 0, Invoked: 0, Ended: 1, Request: markerReqNoAuth(), Outcome: history.OK},
					{ID: 1, Invoked: 2, Ended: 2, Request: markerReq(1), Outcome: history.Fail, Code: "unavailable"},
					{ID: 2, Invoked: 3, Ended: 4, Request: plainReq("CREATE TOKEN tok_app"), Outcome: history.OK},
				}
				hi := &checkcore.HistoryIndex{
					Ops:        ops,
					Statements: [][]syntax.Statement{{parsedMarker.Statement}, {parsedMarker.Statement}, nil},
					Committed:  map[int][]logentry.LSN{0: {1}, 1: {1}, 2: {2}},
					CommitOp:   map[logentry.LSN]int{1: 0, 2: 2},
					LSNs:       []logentry.LSN{1, 2},
					LeaderTime: map[logentry.LSN]time.Time{1: t0, 2: t0.Add(time.Second)},
				}
				idem := &checkcore.IdempotencyIndex{Marker: make([]int64, len(ops)), ByMarker: map[int64]int{}}
				return hi, idem, commits, 1
			},
			wantNoObs: true,
		},
		{
			name: "unauth_no_rotation_shared_marker_reports_AU1",
			setup: func(t *testing.T) (*checkcore.HistoryIndex, *checkcore.IdempotencyIndex, []history.Commit, int) {
				commits := []history.Commit{
					encodeEntryCommit(t, 1, t0, authSeedMuts(encodeTok(1, d1, t0.Add(time.Hour)))...),
					encodeEntryCommit(t, 2, t0.Add(500*time.Millisecond)),
				}
				ops := []history.Op{
					{ID: 0, Invoked: 0, Ended: 1, Request: plainReq("CREATE TOKEN tok_app"), Outcome: history.OK},
					{ID: 1, Invoked: 2, Ended: 3, Request: markerReq(1), Outcome: history.OK},
					{ID: 2, Invoked: 4, Ended: 5, Request: markerReq(1), Outcome: history.Fail, Code: "unauthenticated"},
				}
				hi := &checkcore.HistoryIndex{
					Ops:        ops,
					Statements: [][]syntax.Statement{nil, {parsedMarker.Statement}, {parsedMarker.Statement}},
					Committed:  map[int][]logentry.LSN{0: {1}, 1: {2}, 2: {2}},
					CommitOp:   map[logentry.LSN]int{1: 0, 2: 1},
					LSNs:       []logentry.LSN{1, 2},
					LeaderTime: map[logentry.LSN]time.Time{1: t0, 2: t0.Add(500 * time.Millisecond)},
				}
				idem := &checkcore.IdempotencyIndex{Marker: make([]int64, len(ops)), ByMarker: map[int64]int{}}
				return hi, idem, commits, 2
			},
			wantInv:  "AU-1",
			wantObs:  true,
			wantLive: true,
			wantGen:  1,
		},
		{
			name: "ok_gen1_after_rotation_reports_AU1",
			setup: func(t *testing.T) (*checkcore.HistoryIndex, *checkcore.IdempotencyIndex, []history.Commit, int) {
				commits := []history.Commit{
					encodeEntryCommit(t, 1, t0, authSeedMuts(encodeTok(1, d1, t0.Add(time.Hour)))...),
					encodeEntryCommit(t, 2, t0.Add(500*time.Millisecond)),
					encodeEntryCommit(t, 3, t0.Add(time.Second),
						logentry.TablePut{Key: tokKey, Value: encodeTok(2, d2, t0.Add(2*time.Hour))},
					),
				}
				ops := []history.Op{
					{ID: 0, Invoked: 0, Ended: 1, Request: plainReq("CREATE TOKEN tok_app"), Outcome: history.OK},
					{ID: 1, Invoked: 2, Ended: 3, Request: markerReq(1), Outcome: history.OK},
					{ID: 2, Invoked: 4, Ended: 5, Request: plainReq("ALTER TOKEN tok_app"), Outcome: history.OK},
					{ID: 3, Invoked: 6, Ended: 7, Request: markerReq(1), Outcome: history.OK},
				}
				hi := &checkcore.HistoryIndex{
					Ops:        ops,
					Statements: [][]syntax.Statement{nil, {parsedMarker.Statement}, nil, {parsedMarker.Statement}},
					Committed:  map[int][]logentry.LSN{0: {1}, 1: {2}, 2: {3}, 3: {2}},
					CommitOp:   map[logentry.LSN]int{1: 0, 2: 1, 3: 2},
					LSNs:       []logentry.LSN{1, 2, 3},
					LeaderTime: map[logentry.LSN]time.Time{1: t0, 2: t0.Add(500 * time.Millisecond), 3: t0.Add(time.Second)},
				}
				idem := &checkcore.IdempotencyIndex{Marker: make([]int64, len(ops)), ByMarker: map[int64]int{}}
				return hi, idem, commits, 3
			},
			wantInv: "AU-1",
		},
		{
			name: "lone_unknown_in_group_after_rotation_reports_AU1",
			setup: func(t *testing.T) (*checkcore.HistoryIndex, *checkcore.IdempotencyIndex, []history.Commit, int) {
				commits := []history.Commit{
					encodeEntryCommit(t, 1, t0, authSeedMuts(encodeTok(1, d1, t0.Add(time.Hour)))...),
					encodeEntryCommit(t, 2, t0.Add(time.Second),
						logentry.TablePut{Key: tokKey, Value: encodeTok(2, d2, t0.Add(2*time.Hour))},
					),
					encodeEntryCommit(t, 3, t0.Add(2*time.Second)),
				}
				ops := []history.Op{
					{ID: 0, Invoked: 0, Ended: 1, Request: plainReq("CREATE TOKEN tok_app"), Outcome: history.OK},
					{ID: 1, Invoked: 2, Ended: 3, Request: plainReq("ALTER TOKEN tok_app"), Outcome: history.OK},
					{ID: 2, Invoked: 4, Ended: -1, Request: markerReq(1), Outcome: history.Unknown},
				}
				hi := &checkcore.HistoryIndex{
					Ops:        ops,
					Statements: [][]syntax.Statement{nil, nil, {parsedMarker.Statement}},
					Committed:  map[int][]logentry.LSN{0: {1}, 1: {2}, 2: {3}},
					CommitOp:   map[logentry.LSN]int{1: 0, 2: 1, 3: 2},
					LSNs:       []logentry.LSN{1, 2, 3},
					LeaderTime: map[logentry.LSN]time.Time{1: t0, 2: t0.Add(time.Second), 3: t0.Add(2 * time.Second)},
				}
				idem := &checkcore.IdempotencyIndex{Marker: make([]int64, len(ops)), ByMarker: map[int64]int{}}
				return hi, idem, commits, 2
			},
			wantInv: "AU-1",
		},
		{
			name: "drop_beats_rotation_in_unauth_window",
			setup: func(t *testing.T) (*checkcore.HistoryIndex, *checkcore.IdempotencyIndex, []history.Commit, int) {
				commits := []history.Commit{
					encodeEntryCommit(t, 1, t0, authSeedMuts(encodeTok(1, d1, t0.Add(time.Hour)))...),
					encodeEntryCommit(t, 2, t0.Add(time.Second),
						logentry.TablePut{Key: tokKey, Value: encodeTok(2, d2, t0.Add(2*time.Hour))},
					),
					encodeEntryCommit(t, 3, t0.Add(2*time.Second),
						logentry.TableDelete{Key: tokKey},
					),
				}
				ops := []history.Op{
					{ID: 0, Invoked: 0, Ended: 1, Request: plainReq("CREATE TOKEN tok_app"), Outcome: history.OK},
					{ID: 1, Invoked: 2, Ended: 7, Request: plainReq("ALTER TOKEN tok_app"), Outcome: history.OK},
					{ID: 2, Invoked: 2, Ended: 7, Request: plainReq("DROP TOKEN tok_app"), Outcome: history.OK},
					{ID: 3, Invoked: 3, Ended: 6, Request: markerReq(1), Outcome: history.Fail, Code: "unauthenticated"},
				}
				hi := &checkcore.HistoryIndex{
					Ops:        ops,
					Statements: [][]syntax.Statement{nil, nil, nil, {parsedMarker.Statement}},
					Committed:  map[int][]logentry.LSN{0: {1}, 1: {2}, 2: {3}},
					CommitOp:   map[logentry.LSN]int{1: 0, 2: 1, 3: 2},
					LSNs:       []logentry.LSN{1, 2, 3},
					LeaderTime: map[logentry.LSN]time.Time{1: t0, 2: t0.Add(time.Second), 3: t0.Add(2 * time.Second)},
				}
				idem := &checkcore.IdempotencyIndex{Marker: make([]int64, len(ops)), ByMarker: map[int64]int{}}
				return hi, idem, commits, 3
			},
			wantBasis: checkcore.DenialBasisTokenNotLive,
		},
		{
			name: "expired_beats_rotation_in_unauth_window",
			setup: func(t *testing.T) (*checkcore.HistoryIndex, *checkcore.IdempotencyIndex, []history.Commit, int) {
				commits := []history.Commit{
					encodeEntryCommit(t, 1, t0, authSeedMuts(encodeTok(1, d1, t0.Add(time.Second)))...),
					encodeEntryCommit(t, 2, t0.Add(1500*time.Millisecond)),
					encodeEntryCommit(t, 3, t0.Add(2*time.Second),
						logentry.TablePut{Key: tokKey, Value: encodeTok(2, d2, t0.Add(2*time.Hour))},
					),
				}
				ops := []history.Op{
					{ID: 0, Invoked: 0, Ended: 1, Request: plainReq("CREATE TOKEN tok_app"), Outcome: history.OK},
					{ID: 1, Invoked: 2, Ended: 3, Request: plainReq("noop"), Outcome: history.OK},
					{ID: 2, Invoked: 4, Ended: 7, Request: plainReq("ALTER TOKEN tok_app"), Outcome: history.OK},
					{ID: 3, Invoked: 5, Ended: 6, Request: markerReq(1), Outcome: history.Fail, Code: "unauthenticated"},
				}
				hi := &checkcore.HistoryIndex{
					Ops:        ops,
					Statements: [][]syntax.Statement{nil, nil, nil, {parsedMarker.Statement}},
					Committed:  map[int][]logentry.LSN{0: {1}, 1: {2}, 2: {3}},
					CommitOp:   map[logentry.LSN]int{1: 0, 2: 1, 3: 2},
					LSNs:       []logentry.LSN{1, 2, 3},
					LeaderTime: map[logentry.LSN]time.Time{1: t0, 2: t0.Add(1500 * time.Millisecond), 3: t0.Add(2 * time.Second)},
				}
				idem := &checkcore.IdempotencyIndex{Marker: make([]int64, len(ops)), ByMarker: map[int64]int{}}
				return hi, idem, commits, 3
			},
			wantBasis: checkcore.DenialBasisTokenExpired,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hi, idem, commits, target := tc.setup(t)
			for i, op := range hi.Ops {
				if i >= len(hi.Statements) || op.Request == nil {
					continue
				}
				steps := op.Request.Steps()
				for j, st := range hi.Statements[i] {
					if m, ok, err := checkcore.MarkerOf(st, steps[j].Params); err == nil && ok {
						idem.Marker[i] = m
					}
				}
			}
			if idem.Marker[target] == 0 {
				t.Fatalf("expected non-zero marker on target op %d", target)
			}
			if err := idempotency.GroupKeys(hi.Ops, hi.Statements, idem); err != nil {
				t.Fatalf("GroupKeys: %v", err)
			}
			obs, err := buildAuthObs(hi, idem, commits)
			if err != nil {
				t.Fatalf("buildAuthObs: %v", err)
			}
			hi.AuthObs = obs
			if tc.wantNoObs {
				if o, has := obs[target]; has {
					t.Fatalf("obs[%d] = %+v, want absent", target, o)
				}
			}
			if tc.wantObs {
				o, has := obs[target]
				if !has || o.TokenLive != tc.wantLive {
					t.Fatalf("obs[%d] = (%+v, %v), want present with TokenLive=%v", target, o, has, tc.wantLive)
				}
				gen, hasGen := o.Credential.Generation.Get()
				if !hasGen || gen != tc.wantGen {
					t.Fatalf("obs[%d].Generation = (%v, %v), want %v", target, gen, hasGen, tc.wantGen)
				}
			}
			findings := checkcore.NewFindings(nil, checkcore.Scenes{})
			denials := authcheck.CheckWithOpDenials(hi, idem, nil, findings, nil)
			vs := findings.Violations()
			if tc.wantInv == "" {
				if len(vs) != 0 {
					t.Fatalf("got unexpected violations: %+v", vs)
				}
			} else if len(vs) != 1 || vs[0].Invariant != tc.wantInv {
				t.Fatalf("got violations %+v, want single %s", vs, tc.wantInv)
			}
			if tc.wantBasis != checkcore.DenialBasisInvalid && denials[target].Basis != tc.wantBasis {
				t.Fatalf("denials[%d].Basis = %v, want %v", target, denials[target].Basis, tc.wantBasis)
			}
		})
	}
}
