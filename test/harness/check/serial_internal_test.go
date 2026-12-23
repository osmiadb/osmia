package check

import (
	"crypto/sha256"
	"maps"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/check/idempotency"
	"github.com/osmiadb/osmia/test/harness/check/tablecheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func TestDiffSerialAndResponsesVerifyEmits(t *testing.T) {
	const (
		id1 = "0194f000-0000-7000-8000-000000000001"
		id2 = "0194f000-0000-7000-8000-000000000002"
		v4  = "0194f000-0000-4000-8000-000000000001"
	)
	base := func() *history.Response {
		return &history.Response{
			Emits: []history.EmitResult{
				{EventID: id1, Seq: 1, Receipt: "rcpt-run-1"},
				{Ignored: true},
			},
		}
	}
	serialMatch := func() *history.Response {
		return &history.Response{
			Emits: []history.EmitResult{
				{EventID: id2, Seq: 1, Receipt: "rcpt-serial-1"},
				{Ignored: true},
			},
		}
	}

	if d := DiffResponses(base(), base(), nil); d != "" {
		t.Fatalf("diffResponses on identical response = %q, want empty", d)
	}
	if d := diffSerial(base(), serialMatch(), nil); d != "" {
		t.Fatalf("diffSerial on valid regenerated EventID/Receipt = %q, want empty", d)
	}
	if d := DiffResponses(base(), serialMatch(), nil); !strings.Contains(d, "event_id") {
		t.Fatalf("diffResponses on regenerated EventID = %q, want event_id mismatch", d)
	}
	sameIDDiffRcpt := base()
	sameIDDiffRcpt.Emits[0].Receipt = "rcpt-other"
	if d := DiffResponses(base(), sameIDDiffRcpt, nil); !strings.Contains(d, "receipt") {
		t.Fatalf("diffResponses on different Receipt = %q, want receipt mismatch", d)
	}

	for _, tc := range []struct {
		name   string
		mutate func(*history.Response)
		want   string
	}{
		{"tampered emit count", func(r *history.Response) { r.Emits = r.Emits[:1] }, "emits"},
		{"tampered Seq", func(r *history.Response) { r.Emits[0].Seq = 2 }, "seq"},
		{"tampered Ignored", func(r *history.Response) { r.Emits[1] = history.EmitResult{EventID: id2, Seq: 2} }, "ignored"},
		{"missing Receipt", func(r *history.Response) { r.Emits[0].Receipt = "" }, "receipt"},
		{"spurious Receipt", func(r *history.Response) { r.Emits[1].Receipt = "extra" }, "receipt"},
		{"non-v7 EventID", func(r *history.Response) { r.Emits[0].EventID = v4 }, "UUIDv7"},
		{"empty EventID on non-ignored", func(r *history.Response) { r.Emits[0].EventID = "" }, "UUIDv7"},
		{"non-empty EventID on ignored", func(r *history.Response) { r.Emits[1].EventID = id2 }, "ignored emit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := serialMatch()
			tc.mutate(got)
			if d := diffSerial(base(), got, nil); !strings.Contains(d, tc.want) {
				t.Errorf("diffSerial(%s) = %q, want substring %q", tc.name, d, tc.want)
			}
			gotExact := base()
			tc.mutate(gotExact)
			if d := DiffResponses(base(), gotExact, nil); d == "" {
				t.Errorf("DiffResponses(%s) = empty, want mismatch", tc.name)
			}
		})
	}
}

// pageRow is a row of the paginated query of pageSteps: its key k and its
// text w.
func pageRow(k int64, w string) []history.Value {
	return []history.Value{history.StringValue("tenant-2"), history.Int64Value(k), history.Int64Value(100), history.BoolValue(true), history.StringValue(w)}
}

// pageResult returns a page of rows with the tokens next and prev.
func pageResult(next, prev string, rows ...[]history.Value) history.StepResult {
	return history.StepResult{
		MatchedCount:  uint64(len(rows)),
		Columns:       []history.Column{{Name: "g", Type: "public.h_tenant"}, {Name: "k", Type: "INT64"}, {Name: "n", Type: "INT64"}, {Name: "b", Type: "Nullable(BOOL)"}, {Name: "w", Type: "STRING"}},
		Rows:          rows,
		NextPageToken: next,
		PrevPageToken: prev,
	}
}

// pageStep is the paginated query of a page of 2 rows in the direction dir,
// from the token token.
func pageStep(dir, token string) history.Step {
	return history.Step{SQL: "SELECT g, k, n, b, w FROM tn1 WHERE (b = true OR n >= $p1) AND NOT (b = false) ORDER BY n ASC", Params: []history.Value{history.Int64Value(95)}, PageSize: 2, PageToken: token, PageDir: dir}
}

// The run and the serial run give their rows other row IDs, and the scan of
// a page counts the bytes of the entries of the indexes, whose encoding
// depends on the row IDs. So a page of the run can stop at the limit of its
// scan before a row that the page of the same state in the serial run
// gives. The two pages are the same when the shorter one holds the rows
// nearest its boundary of the longer one and has the token ahead. Any other
// difference is a violation of TX-3.
func TestDiffSerialTakesAPageThatStoppedAtTheLimitOfItsScan(t *testing.T) {
	a, b, c := pageRow(1051141, "m641"), pageRow(1053758, "m1295"), pageRow(1053759, "m1296")
	for _, tc := range []struct {
		name      string
		step      history.Step
		run, ser  history.StepResult
		violation string
	}{
		// The page of the run stopped after a, and the page of the serial
		// run gave a and b and the end.
		{"a forward page that stopped before the end", pageStep(history.PageForward, ""), pageResult("n", "", a), pageResult("", "", a, b), ""},
		{"a forward page of the serial run that stopped", pageStep(history.PageForward, ""), pageResult("", "", a, b), pageResult("n", "", a), ""},
		{"a forward page that stopped with no row", pageStep(history.PageForward, "t"), pageResult("n", "p"), pageResult("", "p", a, b), ""},
		{"a forward page that stopped past its last row", pageStep(history.PageForward, "t"), pageResult("n", "p", a), pageResult("", "p", a), ""},
		{"a backward page that stopped", pageStep(history.PageBackward, "t"), pageResult("n", "p", b), pageResult("n", "", a, b), ""},
		{"a forward page without the token ahead", pageStep(history.PageForward, ""), pageResult("", "", a), pageResult("", "", a, b), "gives 1 rows for paginated statement 0, and 2 in the serial run, and the page with fewer rows did not stop at the limit of its scan"},
		{"a forward page that skips a row", pageStep(history.PageForward, ""), pageResult("n", "", b), pageResult("", "", a, b), "gives row 0 " + history.RowText(b) + " for paginated statement 0, and row 0 " + history.RowText(a) + " in the serial run"},
		{"a backward page with the rows away from its boundary", pageStep(history.PageBackward, "t"), pageResult("n", "p", a), pageResult("n", "", a, b), "gives row 0 " + history.RowText(a) + " for paginated statement 0, and row 1 " + history.RowText(b) + " in the serial run"},
		{"a backward page without the token ahead", pageStep(history.PageBackward, "t"), pageResult("n", "", b), pageResult("n", "", a, b), "gives 1 rows for paginated statement 0, and 2 in the serial run, and the page with fewer rows did not stop at the limit of its scan"},
		{"full forward pages with another token ahead", pageStep(history.PageForward, ""), pageResult("n", "", a, b), pageResult("", "", a, b), "gives next_page_token=true for paginated statement 0, and false in the serial run"},
		{"full backward pages with another token ahead", pageStep(history.PageBackward, "t"), pageResult("n", "", b, c), pageResult("n", "p", b, c), "gives prev_page_token=false for paginated statement 0, and true in the serial run"},
		{"forward pages with another token back", pageStep(history.PageForward, "t"), pageResult("n", "", a), pageResult("", "p", a, b), "gives prev_page_token=false for paginated statement 0, and true in the serial run"},
		{"pages of as many rows with other rows", pageStep(history.PageForward, ""), pageResult("n", "", a), pageResult("", "", b), "gives row 0 " + history.RowText(a) + " for paginated statement 0, and row 0 " + history.RowText(b) + " in the serial run"},
		{"a forward page of the serial run that stopped, and a page of the run past page_size", pageStep(history.PageForward, ""), pageResult("", "", a, b, c), pageResult("n", "", a), "gives 3 rows for paginated statement 0, and 1 in the serial run, and page_size is 2"},
		{"a forward page that stopped, and a page of the serial run past page_size", pageStep(history.PageForward, ""), pageResult("n", "", a), pageResult("", "", a, b, c), "gives 1 rows for paginated statement 0, and 3 in the serial run, and page_size is 2"},
		{"a forward page that stopped with no row, and a page of the serial run past page_size", pageStep(history.PageForward, "t"), pageResult("n", "p"), pageResult("", "p", a, b, c), "gives 0 rows for paginated statement 0, and 3 in the serial run, and page_size is 2"},
		{"a page whose count is not its rows", pageStep(history.PageForward, ""), func() history.StepResult { r := pageResult("n", "", a); r.MatchedCount = 2; return r }(), pageResult("", "", a, b), "gives matched_count 2 for statement 0, and 2 in the serial run"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			steps := []history.Step{tc.step}
			d := diffSerial(&history.Response{Results: []history.StepResult{tc.run}}, &history.Response{Results: []history.StepResult{tc.ser}}, &history.Request{Body: history.ExecuteTxRequest{Steps: steps}})
			if tc.violation == "" && d != "" {
				t.Errorf("diffSerial = %q, want the same results", d)
			}
			if tc.violation != "" && d != tc.violation {
				t.Errorf("diffSerial = %q, want %q", d, tc.violation)
			}
		})
	}
}

func TestSerialValuesClonesStepsAndUpdatesQuery(t *testing.T) {
	const (
		origSQL = "INSERT INTO gen (id, ts) VALUES (uuidv7(), NOW())"
		uuidStr = "0194f000-0000-7000-8000-000000000001"
	)
	tsVal := history.TimestampValue(1767225600, 0)
	wantSQL := "INSERT INTO gen (id, ts) VALUES (UUID '" + uuidStr + "', TIMESTAMP '" + *tsVal.Timestamp + "')"
	rows := []genRow{{I: 0, U: history.UUIDValue(uuidStr), T: tsVal}}
	for _, tc := range []struct {
		name string
		body history.RequestBody
	}{
		{"ExecuteTx", history.ExecuteTxRequest{Steps: []history.Step{{SQL: origSQL}}}},
		{"Transaction", history.TransactionRequest{Steps: []history.Step{{SQL: origSQL}}}},
		{"Query", history.QueryRequest{Step: history.Step{SQL: origSQL}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &TxChecker{
				ops:    []history.Op{{ID: 0, Request: &history.Request{Body: tc.body}}},
				idem:   idempotency.NewTracker(1),
				tables: tablecheck.NewTracker(),
			}
			c.tables.RecordGenRows(1, rows)
			got := c.SerialRequest(SerialStep{Op: 0, Commit: 1})
			if gotSQL := got.Steps()[0].SQL; gotSQL != wantSQL {
				t.Errorf("serialValues SQL = %q, want %q", gotSQL, wantSQL)
			}
			if orig := c.ops[0].Request.Steps()[0].SQL; orig != origSQL {
				t.Errorf("original Request SQL mutated to %q, want %q", orig, origSQL)
			}
		})
	}
	t.Run("QueryWithWrongBoundStepCountPanics", func(t *testing.T) {
		c := &TxChecker{
			ops:    []history.Op{{ID: 0, Request: &history.Request{Body: history.QueryRequest{Step: history.Step{SQL: origSQL}}}}},
			idem:   idempotency.NewTracker(1),
			tables: tablecheck.NewTracker(),
		}
		c.idem.SetBoundSteps(1, []history.Step{{SQL: "SELECT 1"}, {SQL: "SELECT 2"}})
		defer func() {
			if r := recover(); r == nil {
				t.Errorf("serialValues did not panic on a Query with 2 bound steps")
			}
		}()
		_ = c.SerialRequest(SerialStep{Op: 0, Commit: 1})
	})
}

func TestCheckSerialStateForAuthAndFences(t *testing.T) {
	layout := sqlmodel.AuthTenantLayout()
	fenceKeyBytes, err := keyspace.TenantFenceKey(keyspace.ForTenant(layout.Base(), "fenced-0"))
	if err != nil {
		t.Fatal(err)
	}
	fenceKey := string(fenceKeyBytes)
	digest := sha256.Sum256([]byte("fence-secret-1"))
	otherDigest := sha256.Sum256([]byte("fence-secret-2"))
	adminCaller, err := keyspace.NewFenceCaller(opt.Some("admin"), opt.None[string](), opt.None[string]())
	if err != nil {
		t.Fatal(err)
	}
	otherCaller, err := keyspace.NewFenceCaller(opt.Some("ops"), opt.None[string](), opt.None[string]())
	if err != nil {
		t.Fatal(err)
	}
	fenceVal := func(id [16]byte, dg [32]byte, at ids.EpochMicros, c keyspace.FenceCaller) string {
		return string(keyspace.EncodeTenantFence(keyspace.TenantFence{
			FenceID:        id,
			TokenDigest:    dg,
			FencedAtMicros: at,
			Caller:         c,
		}))
	}

	live := authBaseState(t)
	live.Tables[fenceKey] = fenceVal([16]byte{1}, digest, 1000, adminCaller)

	serial := authBaseState(t)
	// Bootstrap admin differs in ObjectID, digest, and CreatedAtMicros;
	// user token differs in ObjectID, CreatedAtMicros, and Generation.
	for k := range serial.Tables {
		if strings.HasPrefix(k, string(keys.Token.Tag())) || strings.HasPrefix(k, string(keys.TokenHash.Tag())) {
			delete(serial.Tables, k)
		}
	}
	serialAdminSum := sha256.Sum256([]byte("serial-admin-seed"))
	serial.Tables[string(keyspace.TokenKey(2))] = authTokenVal(t, "admin", "admin", serialAdminSum, 999, false, 0, 1)
	serial.Tables[authTokenHashKey(serialAdminSum)] = authTokenHashVal(t, 2)
	userSum := sha256.Sum256([]byte("user-seed"))
	serial.Tables[string(keyspace.TokenKey(9))] = authTokenVal(t, "app", "reader", userSum, 888, true, 900, 3)
	serial.Tables[authTokenHashKey(userSum)] = authTokenHashVal(t, 9)
	// Different ObjectID and Generation on issuer are ignored in logical serial comparison.
	delete(serial.Tables, string(catalog.IssuerKey(11)))
	serial.Tables[string(catalog.IssuerKey(19))] = authIssuerVal(t, "portal", "https://idp.example", "http://127.0.0.1:8080/jwks.json", "aud-portal", "", []string{"reader"}, "roles", "public.ws_id", "ws", 4)
	serial.Tables[fenceKey] = fenceVal([16]byte{9}, digest, 2000, adminCaller)

	if vs := CheckSerialState(live, serial, layout); len(vs) > 0 {
		t.Fatalf("CheckSerialState on equivalent auth+fence states reported %v, want none", vs)
	}

	cases := []struct {
		name   string
		mutate func(l, s history.Model)
		substr string
	}{
		{
			name:   "corrupt bootstrap admin in live before strip",
			mutate: func(l, _ history.Model) { l.Tables[string(keyspace.TokenKey(2))] = "bad" },
			substr: "token record for object 2",
		},
		{
			name:   "broken bootstrap admin bijection in serial before strip",
			mutate: func(_, s history.Model) { delete(s.Tables, authTokenHashKey(serialAdminSum)) },
			substr: "no matching token_hash record",
		},
		{
			name:   "undecodable 0x10 issuer key",
			mutate: func(l, _ history.Model) { l.Tables[string(keys.Issuer.Tag())+"bad"] = "v" },
			substr: "issuer key",
		},
		{
			name: "mismatched 0x10 issuer audience",
			mutate: func(_, s history.Model) {
				s.Tables[string(catalog.IssuerKey(19))] = authIssuerVal(t, "portal", "https://idp.example", "http://127.0.0.1:8080/jwks.json", "aud-other", "", []string{"reader"}, "roles", "public.ws_id", "ws", 4)
			},
			substr: "audience",
		},
		{
			name: "mismatched 0x10 issuer subject",
			mutate: func(_, s history.Model) {
				s.Tables[string(catalog.IssuerKey(19))] = authIssuerVal(t, "portal", "https://idp.example", "http://127.0.0.1:8080/jwks.json", "aud-portal", "sub-other", []string{"reader"}, "roles", "public.ws_id", "ws", 4)
			},
			substr: "different subject",
		},
		{
			name: "mismatched 0x10 issuer tenant_claim",
			mutate: func(_, s history.Model) {
				s.Tables[string(catalog.IssuerKey(19))] = authIssuerVal(t, "portal", "https://idp.example", "http://127.0.0.1:8080/jwks.json", "aud-portal", "", []string{"reader"}, "roles", "public.ws_id", "other_claim", 4)
			},
			substr: "tenant_claim",
		},
		{
			name: "missing 0x10 issuer in serial",
			mutate: func(_, s history.Model) {
				delete(s.Tables, string(catalog.IssuerKey(19)))
			},
			substr: "has token issuer",
		},
		{
			name: "mismatched grant",
			mutate: func(_, s history.Model) {
				s.Tables[authGrantKey("reader", byte(catalog.GrantTargetTable), "public.things", "DELETE")] =
					authGrantVal(t, "reader", "DELETE", internalv1.GrantTargetKind_GRANT_TARGET_KIND_TABLE, "public", "things")
			},
			substr: "grants differ",
		},
		{
			name: "mismatched user token role",
			mutate: func(_, s history.Model) {
				s.Tables[string(keyspace.TokenKey(9))] = authTokenVal(t, "app", "admin", userSum, 888, true, 900, 3)
			},
			substr: "role",
		},
		{
			name: "mismatched user token digest",
			mutate: func(_, s history.Model) {
				delete(s.Tables, authTokenHashKey(userSum))
				s.Tables[string(keyspace.TokenKey(9))] = authTokenVal(t, "app", "reader", otherDigest, 888, true, 900, 3)
				s.Tables[authTokenHashKey(otherDigest)] = authTokenHashVal(t, 9)
			},
			substr: "different digest",
		},
		{
			name: "mismatched user token expires_at",
			mutate: func(_, s history.Model) {
				s.Tables[string(keyspace.TokenKey(9))] = authTokenVal(t, "app", "reader", userSum, 888, true, 901, 3)
			},
			substr: "different expires_at",
		},
		{
			name:   "trailing corrupt byte on 0x1e tenant_fence",
			mutate: func(l, _ history.Model) { l.Tables[fenceKey] += "\x00" },
			substr: "trailing bytes",
		},
		{
			name:   "zero FenceID on 0x1e tenant_fence",
			mutate: func(l, _ history.Model) { l.Tables[fenceKey] = fenceVal([16]byte{}, digest, 1000, adminCaller) },
			substr: "zero fence ID",
		},
		{
			name:   "mismatched 0x1e token digest",
			mutate: func(_, s history.Model) { s.Tables[fenceKey] = fenceVal([16]byte{9}, otherDigest, 2000, adminCaller) },
			substr: "different token digest",
		},
		{
			name:   "mismatched 0x1e caller token_name",
			mutate: func(_, s history.Model) { s.Tables[fenceKey] = fenceVal([16]byte{9}, digest, 2000, otherCaller) },
			substr: "token_name",
		},
		{
			name:   "mismatched role",
			mutate: func(_, s history.Model) { s.Tables[authRoleKey("extra_role")] = authRoleVal(t, "extra_role", false) },
			substr: "roles differ",
		},
		{
			name: "user token in run only",
			mutate: func(_, s history.Model) {
				delete(s.Tables, string(keyspace.TokenKey(9)))
				delete(s.Tables, authTokenHashKey(userSum))
			},
			substr: "state of the run has user token",
		},
		{
			name: "user token in serial only",
			mutate: func(l, _ history.Model) {
				delete(l.Tables, string(keyspace.TokenKey(5)))
				delete(l.Tables, authTokenHashKey(userSum))
			},
			substr: "state after the serial run has user token",
		},
		{
			name: "undecodable 0x1e tenant_fence key",
			mutate: func(l, _ history.Model) {
				l.Tables[string(keys.TenantFence.Tag())+"x"] = fenceVal([16]byte{1}, digest, 1000, adminCaller)
			},
			substr: "does not decode",
		},
		{
			name:   "0x1e tenant_fence in run only",
			mutate: func(_, s history.Model) { delete(s.Tables, fenceKey) },
			substr: "state of the run has the tenant_fence key",
		},
		{
			name:   "0x1e tenant_fence in serial only",
			mutate: func(l, _ history.Model) { delete(l.Tables, fenceKey) },
			substr: "state after the serial run has the tenant_fence key",
		},
		{
			name: "mismatched 0x1e caller issuer_name",
			mutate: func(l, s history.Model) {
				issA, cerr := keyspace.NewFenceCaller(opt.None[string](), opt.Some("issuer-a"), opt.Some("subject-a"))
				if cerr != nil {
					panic(cerr)
				}
				issB, cerr := keyspace.NewFenceCaller(opt.None[string](), opt.Some("issuer-b"), opt.Some("subject-a"))
				if cerr != nil {
					panic(cerr)
				}
				l.Tables[fenceKey] = fenceVal([16]byte{1}, digest, 1000, issB)
				s.Tables[fenceKey] = fenceVal([16]byte{9}, digest, 2000, issA)
			},
			substr: "issuer_name",
		},
		{
			name: "mismatched 0x1e caller subject",
			mutate: func(l, s history.Model) {
				subA, cerr := keyspace.NewFenceCaller(opt.None[string](), opt.Some("issuer-a"), opt.Some("subject-a"))
				if cerr != nil {
					panic(cerr)
				}
				subB, cerr := keyspace.NewFenceCaller(opt.None[string](), opt.Some("issuer-a"), opt.Some("subject-b"))
				if cerr != nil {
					panic(cerr)
				}
				l.Tables[fenceKey] = fenceVal([16]byte{1}, digest, 1000, subA)
				s.Tables[fenceKey] = fenceVal([16]byte{9}, digest, 2000, subB)
			},
			substr: "subject",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			l := history.Model{Tables: maps.Clone(live.Tables)}
			s := history.Model{Tables: maps.Clone(serial.Tables)}
			tc.mutate(l, s)
			vs := CheckSerialState(l, s, layout)
			if len(vs) == 0 {
				t.Fatalf("CheckSerialState(%s) reported no violations, want substring %q", tc.name, tc.substr)
			}
			for _, v := range vs {
				if strings.Contains(v.Message, tc.substr) {
					return
				}
			}
			t.Errorf("CheckSerialState(%s) = %v, want message containing %q", tc.name, vs, tc.substr)
		})
	}
}
