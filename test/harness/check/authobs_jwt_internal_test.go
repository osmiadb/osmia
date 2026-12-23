package check

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/check/authcheck"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func encodeCommit(t *testing.T, lsn logentry.LSN, at time.Time, muts ...logentry.Mutation) history.Commit {
	t.Helper()
	b, err := logentry.EncodeEntry(logentry.Entry{LeaderTime: at, Mutations: muts})
	if err != nil {
		t.Fatalf("EncodeEntry: %v", err)
	}
	return history.Commit{LSN: lsn, Data: b}
}

func TestBuildAuthObsJWTTracksIssuerLifecycleCacheAndCrashPrefix(t *testing.T) {
	t0 := time.Unix(2_000_000_000, 0).UTC()
	layout := sqlmodel.AuthTenantLayout()
	nsDesc, _ := catalog.EncodeDescriptor(&catalog.Namespace{ID: catalog.PublicID})
	nsTarget, _ := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID})
	ttID := catalog.ObjectID(layout.Base())
	ttDesc, _ := catalog.EncodeDescriptor(&catalog.NominalType{ID: ttID, Base: types.Of(types.String), IsTenant: true})
	ttTarget, _ := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindType, ID: ttID})
	roleVal := authRoleVal(t, "r_jwt", false)
	issGen1 := authIssuerVal(t, "portal", "https://idp.example", "http://127.0.0.1:8080/jwks.json", "osmia", "", []string{"r_jwt"}, "roles", "public.h_tenant", "tid", 1)
	issGen2 := authIssuerVal(t, "portal", "https://idp.example", "http://127.0.0.1:8080/jwks.json", "osmia", "", []string{"r_jwt"}, "roles", "public.h_tenant", "tid", 2)

	commits := []history.Commit{
		encodeCommit(t, 1, t0,
			logentry.TablePut{Key: catalog.DescriptorKey(catalog.PublicID), Value: nsDesc},
			logentry.TablePut{Key: catalog.NameKey(catalog.NoNamespace, catalog.PublicName), Value: nsTarget},
			logentry.TablePut{Key: catalog.DescriptorKey(ttID), Value: ttDesc},
			logentry.TablePut{Key: catalog.NameKey(catalog.PublicID, "h_tenant"), Value: ttTarget},
			logentry.TablePut{Key: []byte(authRoleKey("r_jwt")), Value: []byte(roleVal)},
			logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(issGen1)},
		),
		encodeCommit(t, 2, t0.Add(10*time.Second),
			logentry.TablePut{Key: catalog.IssuerKey(30), Value: []byte(issGen2)},
		),
	}

	jwtReq := history.Request{
		EntryPoint: history.EntryGRPC,
		Tenant:     opt.Some("t0"),
		RoleNames:  []string{"r_jwt"},
		JWTCredential: history.JWTCredential{
			TokenIssuerID:    opt.Some[uint64](30),
			IssuerGeneration: opt.Some[uint64](1),
			TokenIssuerName:  opt.Some("portal"),
			Subject:          opt.Some("alice"),
			BoundTenant:      opt.Some(history.TenantRef{Type: "public.h_tenant", ID: "t0"}),
			ExpiresAtMicros:  opt.Some(t0.Add(time.Hour).UnixMicro()),
			KeyID:            opt.Some("k1"),
		},
		Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}},
	}
	// Op 0 succeeds with gen 1 & kid k1 (proves JWKS fetched and k1 cached).
	// Op 1 fails with ISSUER_KEYS_UNAVAILABLE while gen 1 and unchanged jwks_url are still live.
	// Op 2 is crash-truncated (no EndRequest) targeting foreign tenant t1 with a committed entry!
	badReq := jwtReq
	badReq.Tenant = opt.Some("t1")
	events := []history.Event{
		{Index: 0, Op: 0, Worker: 0, Kind: history.InvokeRequestEvent{Request: jwtReq}},
		{Index: 1, Op: 0, Worker: 0, Kind: history.EndRequestEvent{Outcome: history.OK}},
		{Index: 2, Op: 1, Worker: 0, Kind: history.InvokeRequestEvent{Request: jwtReq}},
		{Index: 3, Op: 1, Worker: 0, Kind: history.EndRequestEvent{Outcome: history.Fail, Code: opt.Some("unavailable"), Reason: opt.Some("ISSUER_KEYS_UNAVAILABLE")}},
		{Index: 4, Op: 2, Worker: 0, Kind: history.InvokeRequestEvent{Request: badReq}},
	}
	var buf bytes.Buffer
	if err := history.WriteHistory(&buf, events); err != nil {
		t.Fatal(err)
	}
	rtEvents, err := history.ReadHistory(&buf)
	if err != nil {
		t.Fatal(err)
	}
	ops, err := history.Ops(rtEvents)
	if err != nil {
		t.Fatal(err)
	}
	p, perr := syntax.Parse("SELECT 1")
	if perr != nil {
		t.Fatal(perr)
	}
	hi := &checkcore.HistoryIndex{
		TenantLayout: layout,
		Ops:          ops,
		Statements:   [][]syntax.Statement{{p.Statement}, {p.Statement}, {p.Statement}},
		Committed:    map[int][]logentry.LSN{2: {2}},
		CommitOp:     map[logentry.LSN]int{2: 2},
		LSNs:         []logentry.LSN{1, 2},
		LeaderTime:   map[logentry.LSN]time.Time{1: t0, 2: t0.Add(10 * time.Second)},
	}
	idem := &checkcore.IdempotencyIndex{TenantLayout: layout, Group: []int{-1, -1, -1}, Marker: []int64{0, 0, 0}}
	obs, opAllows, snaps, err := buildAuthObsState(hi, idem, commits)
	if err != nil {
		t.Fatalf("buildAuthObsState: %v", err)
	}
	hi.AuthObs = obs
	if len(snaps) != 2 || len(snaps[0].issuers) != 1 || snaps[0].issuers[0].ID != ids.ObjectID(30) {
		t.Fatalf("unexpected issuer snapshots: %+v", snaps)
	}
	var f checkcore.Findings
	authcheck.CheckWithOpDenials(hi, nil, &f, opAllows)
	var sawCache, sawTN3 bool
	for _, v := range f.Violations() {
		if v.Invariant == "JWKS-CACHE-1" && strings.Contains(v.Message, "ISSUER_KEYS_UNAVAILABLE") {
			sawCache = true
		}
		if v.Invariant == "TN-3" && strings.Contains(v.Message, "outside bound tenant") {
			sawTN3 = true
		}
	}
	if !sawCache || !sawTN3 {
		t.Fatalf("violations = %+v; want both JWKS-CACHE-1 and TN-3", f.Violations())
	}

	// Verify checkJWTConsumeAuth catches Consume outside BoundTenant.
	consumes := []history.ConsumeRecord{{
		Index:         0,
		At:            2,
		Kind:          history.ConsumeSubscribed,
		Consumer:      "public.c",
		OneTenant:     "t1",
		RoleNames:     []string{"r_jwt"},
		JWTCredential: jwtReq.JWTCredential,
		Subscribed:    &history.SubscribeRecord{SubscribedTarget: "public.c", Invoked: 0},
	}}
	var cf checkcore.Findings
	checkConsumeAuth(hi, idem, consumes, snaps, &cf)
	if len(cf.Violations()) == 0 || cf.Violations()[0].Invariant != "TN-3" {
		t.Fatalf("checkConsumeAuth = %+v, want TN-3 violation", cf.Violations())
	}
}
