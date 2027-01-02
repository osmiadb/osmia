package history

import (
	"bytes"
	"encoding/json/v2"
	"reflect"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
)

func TestJWTCredentialRequestRoundTripAndCrashPrefix(t *testing.T) {
	req := Request{
		EntryPoint: EntryGRPC,
		Life:       1,
		Tenant:     opt.Some("ws-1"),
		RoleNames:  []string{"portal_member"},
		JWTCredential: JWTCredential{
			TokenIssuerID:    opt.Some[uint64](42),
			IssuerGeneration: opt.Some[uint64](3),
			TokenIssuerName:  opt.Some("portal_auth"),
			IssuerClaim:      opt.Some("https://idp.example"),
			Audience:         opt.Some("osmia-portal"),
			Subject:          opt.Some("user-subject-99"),
			BoundTenant:      opt.Some(TenantRef{Type: "public.workspace_id", ID: "ws-1"}),
			TenantClaim:      opt.Some(TenantClaimValue{Key: "tid", ID: "ws-1"}),
			RoleClaim:        opt.Some(RoleClaimValue{Key: "osmia_roles", Values: []string{"portal_member", "portal_extra"}}),
			ExpiresAtMicros:  opt.Some[int64](4_102_444_800_000_000),
			KeyID:            opt.Some("kid-1"),
		},
		Body: TransactionRequest{
			Key: opt.Some("idem-jwt-1"),
		},
	}
	if !req.HasJWT() {
		t.Fatal("HasJWT() = false, want true")
	}

	// Simulate a crash-truncated history: InvokeRequest + Step exist, EndRequest is absent.
	prefix := []Event{
		{Index: 0, Op: 0, Worker: 2, Kind: InvokeRequestEvent{Request: req}},
		{Index: 1, Op: 0, Worker: 2, Kind: StepEvent{Step: Step{SQL: "FENCE TENANT FORCE"}}},
	}
	var buf bytes.Buffer
	if err := WriteHistory(&buf, prefix); err != nil {
		t.Fatalf("WriteHistory: %v", err)
	}
	wire := buf.String()
	for _, want := range []string{
		`"token_issuer_id":42`,
		`"issuer_generation":3`,
		`"token_issuer_name":"portal_auth"`,
		`"issuer_claim":"https://idp.example"`,
		`"audience":"osmia-portal"`,
		`"subject":"user-subject-99"`,
		`"bound_tenant":{"type":"public.workspace_id","id":"ws-1"}`,
		`"tenant_claim":{"key":"tid","id":"ws-1"}`,
		`"role_claim":{"key":"osmia_roles","values":["portal_member","portal_extra"]}`,
		`"expires_at_micros":4102444800000000`,
		`"key_id":"kid-1"`,
	} {
		if !strings.Contains(wire, want) {
			t.Errorf("wire JSON missing %s:\n%s", want, wire)
		}
	}
	if strings.Contains(wire, "eyJ") {
		t.Errorf("wire JSON unexpectedly contains JWT marker: %s", wire)
	}

	decoded, err := ReadHistory(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatalf("ReadHistory: %v", err)
	}
	ops, err := Ops(decoded)
	if err != nil {
		t.Fatalf("Ops: %v", err)
	}
	if len(ops) != 1 || ops[0].Outcome != Unknown || ops[0].Ended != -1 || ops[0].Error != ErrNoEnd {
		t.Fatalf("unexpected crash-truncated op: %+v", ops)
	}
	wantReq := req
	wantReq.Body = TransactionRequest{Key: opt.Some("idem-jwt-1"), Steps: []Step{{SQL: "FENCE TENANT FORCE"}}}
	if !reflect.DeepEqual(*ops[0].Request, wantReq) {
		t.Fatalf("round-tripped request mismatch:\ngot:  %+v\nwant: %+v", *ops[0].Request, wantReq)
	}
}

func TestJWTCredentialOmittedWhenAbsentAndRejectsUnknownFields(t *testing.T) {
	req := Request{
		EntryPoint: EntryGRPC,
		TokenName:  opt.Some("app"),
		Body:       QueryRequest{Step: Step{SQL: "SELECT 1"}},
	}
	if req.HasJWT() {
		t.Fatal("HasJWT() = true for static-token request, want false")
	}
	b, err := json.Marshal(req, json.Deterministic(true))
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	for _, absent := range []string{"token_issuer_id", "issuer_generation", "token_issuer_name", "issuer_claim", "audience", "subject", "bound_tenant", "tenant_claim", "role_claim", "expires_at_micros", "key_id"} {
		if strings.Contains(string(b), absent) {
			t.Errorf("static-token JSON unexpectedly contains %q: %s", absent, b)
		}
	}
	var bad Request
	rawWithBearer := `{"method":"Query","entry_point":"grpc","life":0,"raw_jwt":"secret","step":{"sql":"SELECT 1"}}`
	if err := json.Unmarshal([]byte(rawWithBearer), &bad); err == nil {
		t.Fatalf("Unmarshal accepted unknown raw_jwt field: %+v", bad)
	}
}

func TestJWTCredentialConsumeRecordRoundTrip(t *testing.T) {
	rc := ConsumeRecord{
		Index:     1,
		At:        2,
		Worker:    3,
		Life:      0,
		Kind:      ConsumeSubscribed,
		Consumer:  "public.c",
		OneTenant: "ws-1",
		RoleNames: []string{"portal_worker"},
		JWTCredential: JWTCredential{
			TokenIssuerID:    opt.Some[uint64](9),
			IssuerGeneration: opt.Some[uint64](2),
			TokenIssuerName:  opt.Some("portal_auth"),
			IssuerClaim:      opt.Some("https://idp.example"),
			Subject:          opt.Some("worker-7"),
			BoundTenant:      opt.Some(TenantRef{Type: "public.workspace_id", ID: "ws-1"}),
			TenantClaim:      opt.Some(TenantClaimValue{Key: "tid", ID: "ws-1"}),
			RoleClaim:        opt.Some(RoleClaimValue{Key: "osmia_roles", Values: []string{"portal_worker"}}),
			ExpiresAtMicros:  opt.Some[int64](4_102_444_800_000_000),
		},
	}
	b, err := json.Marshal(rc, json.Deterministic(true))
	if err != nil {
		t.Fatalf("Marshal ConsumeRecord: %v", err)
	}
	var got ConsumeRecord
	if err := json.Unmarshal(b, &got, json.RejectUnknownMembers(true)); err != nil {
		t.Fatalf("Unmarshal ConsumeRecord: %v", err)
	}
	if !reflect.DeepEqual(got, rc) {
		t.Fatalf("ConsumeRecord round-trip mismatch:\ngot:  %+v\nwant: %+v", got, rc)
	}
	intent := ConsumeRecord{
		Index:           2,
		At:              3,
		Worker:          3,
		Life:            0,
		Kind:            ConsumeSubscribeIntent,
		Consumer:        "public.c",
		Conn:            1,
		OneTenant:       "ws-1",
		RoleNames:       []string{"portal_worker"},
		SubscribeIntent: &SubscribeIntentRecord{Invoked: 2},
		JWTCredential:   rc.JWTCredential,
	}
	ib, err := json.Marshal(intent, json.Deterministic(true))
	if err != nil {
		t.Fatalf("Marshal ConsumeSubscribeIntent: %v", err)
	}
	var gotIntent ConsumeRecord
	if err := json.Unmarshal(ib, &gotIntent, json.RejectUnknownMembers(true)); err != nil {
		t.Fatalf("Unmarshal ConsumeSubscribeIntent: %v", err)
	}
	if !reflect.DeepEqual(gotIntent, intent) {
		t.Fatalf("ConsumeSubscribeIntent round-trip mismatch:\ngot:  %+v\nwant: %+v", gotIntent, intent)
	}
}

func TestAfterStampAndResponseStampRoundTripAndCrashPrefix(t *testing.T) {
	const (
		afterTok = "s1.after-token"
		respTok  = "s1.resp-token"
	)
	execReq := Request{
		EntryPoint: EntryGRPC,
		Life:       0,
		Tenant:     opt.Some("tenant-1"),
		Body: ExecuteTxRequest{
			AfterStamp: opt.Some(afterTok),
			Steps:      []Step{{SQL: "INSERT INTO t VALUES (1)"}},
		},
	}
	txReq := Request{
		EntryPoint: EntryGRPC,
		Life:       0,
		Tenant:     opt.Some("tenant-1"),
		Body: TransactionRequest{
			AfterStamp: opt.Some(afterTok),
		},
	}
	prefix := []Event{
		{Index: 0, Op: 0, Worker: 0, Kind: InvokeRequestEvent{Request: execReq}},
		{Index: 1, Op: 0, Worker: 0, Kind: EndRequestEvent{
			Outcome:  OK,
			Response: opt.Some(Response{Stamp: opt.Some(respTok)}),
		}},
		{Index: 2, Op: 1, Worker: 0, Kind: InvokeRequestEvent{Request: txReq}},
		{Index: 3, Op: 1, Worker: 0, Kind: StepEvent{Step: Step{SQL: "SELECT 1"}}},
	}
	var buf bytes.Buffer
	if err := WriteHistory(&buf, prefix); err != nil {
		t.Fatalf("WriteHistory: %v", err)
	}
	decoded, err := ReadHistory(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatalf("ReadHistory: %v", err)
	}
	ops, err := Ops(decoded)
	if err != nil {
		t.Fatalf("Ops: %v", err)
	}
	if len(ops) != 2 {
		t.Fatalf("len(ops) = %d, want 2", len(ops))
	}
	ex, ok := ops[0].Request.ExecuteTx()
	if !ok || ex.AfterStamp != opt.Some(afterTok) {
		t.Fatalf("exec AfterStamp = (%v, %t), want Some(%q)", ex.AfterStamp, ok, afterTok)
	}
	if ops[0].Response == nil || ops[0].Response.Stamp != opt.Some(respTok) {
		t.Fatalf("exec Response.Stamp = %+v, want Some(%q)", ops[0].Response, respTok)
	}
	tx, ok := ops[1].Request.Transaction()
	if !ok || tx.AfterStamp != opt.Some(afterTok) || ops[1].Outcome != Unknown || ops[1].Ended != -1 {
		t.Fatalf("crash-truncated tx = (after=%v ok=%t outcome=%s ended=%d), want Some(%q), true, unknown, -1", tx.AfterStamp, ok, ops[1].Outcome, ops[1].Ended, afterTok)
	}

	noneBytes, err := json.Marshal(Request{EntryPoint: EntryGRPC, Body: ExecuteTxRequest{}}, json.Deterministic(true))
	if err != nil {
		t.Fatalf("Marshal None AfterStamp: %v", err)
	}
	if strings.Contains(string(noneBytes), "after_stamp") {
		t.Fatalf("None AfterStamp unexpectedly present in JSON: %s", noneBytes)
	}
	noneRespBytes, err := json.Marshal(Response{}, json.Deterministic(true))
	if err != nil {
		t.Fatalf("Marshal None Response.Stamp: %v", err)
	}
	if strings.Contains(string(noneRespBytes), `"stamp"`) {
		t.Fatalf("None Response.Stamp unexpectedly present in JSON: %s", noneRespBytes)
	}
}
