package server

import (
	"encoding/hex"
	"errors"
	"strings"
	"testing"
	"time"

	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// An idempotency key has 1 to 255 printable ASCII characters, and its TTL is
// from 1 second to 7 days, or 1 hour when the request omits it.
func TestTheRulesOfAnIdempotencyKeyAndItsTTL(t *testing.T) {
	for _, tc := range []struct {
		name    string
		key     string
		ttl     *durationpb.Duration
		want    *reasons.Error
		wantTTL time.Duration
	}{
		{"no key and no TTL", "", nil, nil, 0},
		{"a key with no TTL", "order-1", nil, nil, time.Hour},
		{"the shortest TTL", "k", durationpb.New(time.Second), nil, time.Second},
		{"the longest TTL", "k", durationpb.New(7 * 24 * time.Hour), nil, 7 * 24 * time.Hour},
		{"a key of 255 bytes with a space and a tilde", " ~" + strings.Repeat("k", 253), nil, nil, time.Hour},
		{"a TTL with no key", "", durationpb.New(time.Hour), &reasons.InvalidRequest, 0},
		{"a key of 256 bytes", strings.Repeat("k", 256), nil, &reasons.InvalidValue, 0},
		{"a key with a control character", "a\nb", nil, &reasons.InvalidValue, 0},
		{"a key with a byte that is not ASCII", "caf\xc3\xa9", nil, &reasons.InvalidValue, 0},
		{"a TTL under a second", "k", durationpb.New(time.Second - time.Nanosecond), &reasons.InvalidValue, 0},
		{"a TTL over 7 days", "k", durationpb.New(7*24*time.Hour + time.Nanosecond), &reasons.InvalidValue, 0},
		{"a negative TTL", "k", durationpb.New(-time.Hour), &reasons.InvalidValue, 0},
		{"a TTL that is not a valid duration", "k", &durationpb.Duration{Seconds: 1, Nanos: -1}, &reasons.InvalidValue, 0},
	} {
		key, ttl, ok, err := idempotencyKey(tc.key, tc.ttl, "ExecuteTxRequest")
		if tc.want != nil {
			if e, isDB := errors.AsType[*dberr.Error](err); !isDB || e.Reason() != *tc.want {
				t.Errorf("%s: idempotencyKey = %v, want the error %s", tc.name, err, tc.want.Reason())
			}
			continue
		}
		if err != nil || ok != (tc.key != "") || key != tc.key || ttl != tc.wantTTL {
			t.Errorf("%s: idempotencyKey = %q, %s, %v, %v, want %q, %s, %v", tc.name, key, ttl, ok, err, tc.key, tc.wantTTL, tc.key != "")
		}
	}
}

// hashedRequest is a request with each kind of field: strings, a duration,
// repeated messages, a oneof, bytes, a bool, and a map.
func hashedRequest() *osmiav1.ExecuteTxRequest {
	return &osmiav1.ExecuteTxRequest{
		IdempotencyKey: "order-1",
		IdempotencyTtl: durationpb.New(90 * time.Minute),
		Steps: []*osmiav1.SqlStep{{
			Sql: "INSERT INTO t (a, b, c) VALUES ($a, $b, $c)",
			Params: map[string]*osmiav1.Value{
				"b": {Kind: &osmiav1.Value_StringValue{StringValue: "2"}},
				"a": {Kind: &osmiav1.Value_Int64Value{Int64Value: -7}},
				"c": {Kind: &osmiav1.Value_BytesValue{BytesValue: []byte{0, 1, 2}}},
			},
			Assert: &osmiav1.Assertion{Condition: &osmiav1.Assertion_CountEq{CountEq: 1}},
		}},
		Tenant:   tenantKey("acme"),
		Tag:      "checkout",
		ReadOnly: true,
	}
}

// The hash of a request is the SHA-256 hash of its canonical bytes. The bytes
// depend on the fields and on the Protobuf wire format alone, so the hash of
// a request stays the same across versions of the server and of the
// Protobuf library. A change to the canonical bytes changes this hash, and
// a record that an earlier version wrote would then not match its resend.
// The hash below is of the bytes written out by hand from the field numbers
// of the schema: the fields 1, 2, 6, 9, and 10 of the request, each message
// as its canonical bytes, and the entries of the map in the order a, b, c.
func TestTheHashOfARequestIsStable(t *testing.T) {
	const want = "9546c0791ed16c9009be4f4c024115a4fcbdc3be8bea847935ce3f73db62fe74"
	got := requestHash(hashedRequest().ProtoReflect(), "tag")
	if hex.EncodeToString(got[:]) != want {
		t.Fatalf("the hash of the request is %x, want %s", got, want)
	}
}

// Two requests that differ only in their tag, or in the order of the entries
// of a map, have the same hash. Requests that differ in another field have
// different hashes.
func TestTheHashComparesEveryFieldButTheTag(t *testing.T) {
	base := requestHash(hashedRequest().ProtoReflect(), "tag")
	for _, tc := range []struct {
		name   string
		change func(*osmiav1.ExecuteTxRequest)
		same   bool
	}{
		{"another tag", func(r *osmiav1.ExecuteTxRequest) { r.Tag = "other" }, true},
		{"no tag", func(r *osmiav1.ExecuteTxRequest) { r.Tag = "" }, true},
		{"the map built in another order", func(r *osmiav1.ExecuteTxRequest) {
			p := map[string]*osmiav1.Value{}
			for _, k := range []string{"c", "a", "b"} {
				p[k] = r.Steps[0].Params[k]
			}
			r.Steps[0].Params = p
		}, true},
		{"another SQL", func(r *osmiav1.ExecuteTxRequest) { r.Steps[0].Sql += " " }, false},
		{"another parameter", func(r *osmiav1.ExecuteTxRequest) {
			r.Steps[0].Params["a"] = &osmiav1.Value{Kind: &osmiav1.Value_Int64Value{Int64Value: 7}}
		}, false},
		{"a parameter of another name", func(r *osmiav1.ExecuteTxRequest) {
			r.Steps[0].Params["d"] = r.Steps[0].Params["c"]
			delete(r.Steps[0].Params, "c")
		}, false},
		{"a parameter left out", func(r *osmiav1.ExecuteTxRequest) { delete(r.Steps[0].Params, "b") }, false},
		{"a NULL parameter", func(r *osmiav1.ExecuteTxRequest) {
			r.Steps[0].Params["b"] = &osmiav1.Value{Kind: &osmiav1.Value_Null{}}
		}, false},
		{"another tenant ID", func(r *osmiav1.ExecuteTxRequest) { r.Tenant = tenantKey("other") }, false},
		{"another TTL", func(r *osmiav1.ExecuteTxRequest) { r.IdempotencyTtl = durationpb.New(time.Hour) }, false},
		{"no TTL", func(r *osmiav1.ExecuteTxRequest) { r.IdempotencyTtl = nil }, false},
		{"one more statement", func(r *osmiav1.ExecuteTxRequest) {
			r.Steps = append(r.Steps, &osmiav1.SqlStep{Sql: "SELECT 1"})
		}, false},
		{"the default bool", func(r *osmiav1.ExecuteTxRequest) { r.ReadOnly = false }, false},
	} {
		r := proto.CloneOf(hashedRequest())
		tc.change(r)
		if same := requestHash(r.ProtoReflect(), "tag") == base; same != tc.same {
			t.Errorf("%s: the hash is the same: %v, want %v", tc.name, same, tc.same)
		}
	}
}

// The first response of a record comes back with replayed. A first response
// that does not decode fails the request.
func TestTheReplayOfTheFirstResponse(t *testing.T) {
	var res *osmiav1.ExecuteTxResponse
	key, err := batchIdempotency(&osmiav1.ExecuteTxRequest{IdempotencyKey: "k"}, &res)
	if err != nil {
		t.Fatal(err)
	}
	res = &osmiav1.ExecuteTxResponse{Results: []*osmiav1.StepResult{{Count: 3}}}
	first, err := key.Response()
	if err != nil {
		t.Fatal(err)
	}
	res = nil
	if err := key.Replay(first); err != nil {
		t.Fatal(err)
	}
	if !res.GetReplayed() || len(res.GetResults()) != 1 || res.GetResults()[0].GetCount() != 3 {
		t.Fatalf("the replay is %v, want the first response with replayed", res)
	}
	if err := key.Replay([]byte{0xff}); err == nil {
		t.Fatal("the replay of bytes that are not a response succeeded")
	}
}

// A BeginTx with a recorded key gets the first response of the commit,
// with the results of the steps of CommitTx, and replayed. A first response
// of a commit that does not decode fails the begin.
func TestTheReplayOfTheFirstCommit(t *testing.T) {
	var replayed *osmiav1.CommitTxResult
	committed := &osmiav1.CommitTxResult{}
	key, err := interactiveIdempotency(t.Context(), &osmiav1.BeginTx{IdempotencyKey: "k"}, &replayed, &committed)
	if err != nil {
		t.Fatal(err)
	}
	committed = &osmiav1.CommitTxResult{Results: []*osmiav1.StepResult{{Count: 2}}}
	first, err := key.Response()
	if err != nil {
		t.Fatal(err)
	}
	if err := key.Replay(first, 0); err != nil || !replayed.GetReplayed() || len(replayed.GetResults()) != 1 || replayed.GetResults()[0].GetCount() != 2 {
		t.Fatalf("the replay of the first commit = %v, %v, want the CommitTxResult with its result and replayed", replayed, err)
	}
	if err := key.Replay([]byte{0xff}, 0); err == nil {
		t.Error("the replay of bytes that are no response succeeded")
	}
}

// The hash of a BeginTx covers every field but tag: the fingerprint, the
// TTL, and the tenant change it, and the tag does not. A fingerprint over
// 64 bytes fails with INVALID_VALUE, and a fingerprint with no key with
// INVALID_REQUEST.
func TestTheHashOfABeginAndItsFingerprint(t *testing.T) {
	hash := func(b *osmiav1.BeginTx) [32]byte {
		t.Helper()
		var replayed, committed *osmiav1.CommitTxResult
		key, err := interactiveIdempotency(t.Context(), b, &replayed, &committed)
		if err != nil {
			t.Fatal(err)
		}
		return key.Hash
	}
	base := hash(&osmiav1.BeginTx{IdempotencyKey: "k", IdempotencyFingerprint: []byte("a")})
	if hash(&osmiav1.BeginTx{IdempotencyKey: "k", IdempotencyFingerprint: []byte("a"), Tag: "t"}) != base {
		t.Error("the tag changed the hash of the begin")
	}
	for _, b := range []*osmiav1.BeginTx{
		{IdempotencyKey: "k", IdempotencyFingerprint: []byte("b")},
		{IdempotencyKey: "k"},
		{IdempotencyKey: "k", IdempotencyFingerprint: []byte("a"), Tenant: tenantKey("x")},
		{IdempotencyKey: "k", IdempotencyFingerprint: []byte("a"), IdempotencyTtl: durationpb.New(2 * time.Hour)},
	} {
		if hash(b) == base {
			t.Errorf("the begin %v has the hash of another begin", b)
		}
	}
	if hash(&osmiav1.BeginTx{IdempotencyKey: "k", IdempotencyFingerprint: make([]byte, 64)}) == base {
		t.Error("a fingerprint of 64 bytes has the hash of another begin")
	}
	var replayed, committed *osmiav1.CommitTxResult
	_, err := interactiveIdempotency(t.Context(), &osmiav1.BeginTx{IdempotencyKey: "k", IdempotencyFingerprint: make([]byte, 65)}, &replayed, &committed)
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.InvalidValue {
		t.Errorf("a fingerprint of 65 bytes = %v, want INVALID_VALUE", err)
	}
	_, err = interactiveIdempotency(t.Context(), &osmiav1.BeginTx{IdempotencyFingerprint: []byte("a")}, &replayed, &committed)
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.InvalidRequest {
		t.Errorf("a fingerprint with no key = %v, want INVALID_REQUEST", err)
	}
}
