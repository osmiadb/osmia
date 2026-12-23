package check

import (
	"crypto/sha256"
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
	roleVal, err := catalog.EncodeRoleRecord(catalog.RoleRecord{Name: appRole})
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
	if !obs[5].TokenLive || !obs[5].PrivilegeDenied {
		t.Fatalf("op 5 (after REVOKE) observed %+v, want TokenLive=true PrivilegeDenied=true", obs[5])
	}
	if obs[7].TokenLive {
		t.Fatalf("op 7 (after DROP TOKEN) observed TokenLive=true, want false: %+v", obs[7])
	}

	findings := checkcore.NewFindings(nil, checkcore.Scenes{})
	denials := authcheck.CheckWithDenials(hi, nil, findings, nil)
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
