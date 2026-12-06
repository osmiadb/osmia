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
// repeated messages, a oneof, bytes, an enum, and a map.
func hashedRequest() *osmiav1.ExecuteTxRequest {
	return &osmiav1.ExecuteTxRequest{
		IdempotencyKey: "order-1",
		IdempotencyTtl: durationpb.New(90 * time.Minute),
		Statements: []*osmiav1.SqlStep{{
			Sql:    "INSERT INTO t VALUES (?, ?)",
			Params: []*osmiav1.Value{{Kind: &osmiav1.Value_Int64Value{Int64Value: -7}}, {Kind: &osmiav1.Value_StringValue{StringValue: "a"}}},
			Assert: &osmiav1.Assertion{Condition: &osmiav1.Assertion_CountEq{CountEq: 1}},
		}},
		Emits: []*osmiav1.EmitMutation{{
			Stream:     "orders",
			Headers:    map[string]string{"b": "2", "a": "1", "c": "3"},
			Payload:    []byte{0, 1, 2},
			OnConflict: osmiav1.EmitMutation_ON_CONFLICT_IGNORE,
		}},
		Tenant: "acme",
		Tag:    "checkout",
	}
}

// The hash of a request is the SHA-256 hash of its canonical bytes. The bytes
// depend on the fields and on the Protobuf wire format alone, so the hash of
// a request stays the same across versions of the server and of the
// Protobuf library. A change to the canonical bytes changes this hash, and
// a record that an earlier version wrote would then not match its resend.
// The hash below is of the bytes written out by hand from the field numbers
// of the schema: the fields 1, 2, 3, 4, and 6 of the request, each message
// as its canonical bytes, and the entries of the map in the order a, b, c.
func TestTheHashOfARequestIsStable(t *testing.T) {
	const want = "db7273bf789b549a7bbc7241b9eb7c1c0ae2be0605a431476876a852aae90a8e"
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
			h := map[string]string{}
			for _, k := range []string{"c", "a", "b"} {
				h[k] = r.Emits[0].Headers[k]
			}
			r.Emits[0].Headers = h
		}, true},
		{"another SQL", func(r *osmiav1.ExecuteTxRequest) { r.Statements[0].Sql += " " }, false},
		{"another parameter", func(r *osmiav1.ExecuteTxRequest) {
			r.Statements[0].Params[0] = &osmiav1.Value{Kind: &osmiav1.Value_Int64Value{Int64Value: 7}}
		}, false},
		{"another tenant ID", func(r *osmiav1.ExecuteTxRequest) { r.Tenant = "other" }, false},
		{"another TTL", func(r *osmiav1.ExecuteTxRequest) { r.IdempotencyTtl = durationpb.New(time.Hour) }, false},
		{"no TTL", func(r *osmiav1.ExecuteTxRequest) { r.IdempotencyTtl = nil }, false},
		{"another header", func(r *osmiav1.ExecuteTxRequest) { r.Emits[0].Headers["a"] = "x" }, false},
		{"one more statement", func(r *osmiav1.ExecuteTxRequest) {
			r.Statements = append(r.Statements, &osmiav1.SqlStep{Sql: "SELECT 1"})
		}, false},
		{"the default enum", func(r *osmiav1.ExecuteTxRequest) { r.Emits[0].OnConflict = osmiav1.EmitMutation_ON_CONFLICT_REJECT }, false},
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

// A BeginTx with a recorded key gets the first response of the commit, or
// the emits of the batch that recorded the key, with replayed. A first
// response that does not decode fails the begin.
func TestTheReplayOfTheFirstCommit(t *testing.T) {
	var replayed *osmiav1.CommitTxResult
	key, err := interactiveIdempotency(&osmiav1.BeginTx{IdempotencyKey: "k"}, &replayed)
	if err != nil {
		t.Fatal(err)
	}
	first, err := key.Response(nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := key.Replay(false, first); err != nil || !replayed.GetReplayed() || len(replayed.GetEmits()) != 0 {
		t.Fatalf("the replay of the first commit = %v, %v, want an empty CommitTxResult with replayed", replayed, err)
	}
	emits := []*osmiav1.EmitResult{{EventId: "e1"}}
	batch, err := proto.Marshal(&osmiav1.ExecuteTxResponse{Results: []*osmiav1.StepResult{{Count: 1}}, Emits: emits})
	if err != nil {
		t.Fatal(err)
	}
	replayed = nil
	if err := key.Replay(true, batch); err != nil || !replayed.GetReplayed() || !proto.Equal(replayed.GetEmits()[0], emits[0]) {
		t.Fatalf("the replay of a batch = %v, %v, want its emits with replayed", replayed, err)
	}
	for _, fromBatch := range []bool{false, true} {
		if err := key.Replay(fromBatch, []byte{0xff}); err == nil {
			t.Errorf("the replay of bytes that are no response, from a batch %v, succeeded", fromBatch)
		}
	}
}
