package idempotency

import (
	"bytes"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor"
)

func tenantKey(id string) *osmiav1.TenantKey {
	if id == "" {
		return nil
	}
	return &osmiav1.TenantKey{Type: "tk_string", Id: id}
}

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
		parsed, err := ParseKey(tc.key, tc.ttl, "ExecuteTxRequest")
		if tc.want != nil {
			if e, isDB := errors.AsType[*dberr.Error](err); !isDB || e.Reason() != *tc.want {
				t.Errorf("%s: ParseKey = %v, want the error %s", tc.name, err, tc.want.Reason())
			}
			continue
		}
		spec, ok := parsed.Get()
		if err != nil || ok != (tc.key != "") || spec.Key != tc.key || spec.TTL != tc.wantTTL {
			t.Errorf("%s: ParseKey = %+v, %v, %v, want %q, %s, %v", tc.name, spec, ok, err, tc.key, tc.wantTTL, tc.key != "")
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
			Assert: &osmiav1.Assertion{Matched: &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_EQ, Target: &osmiav1.CountBound_Count{Count: 1}}},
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
	const want = "5116dd26029fda192c23e8722e06876292894c9924edb4cfa80c80745eec0083"
	got := requestHash(hashedRequest().ProtoReflect(), fencetoken.Digest{})
	if hex.EncodeToString(got[:]) != want {
		t.Fatalf("the hash of the request is %x, want %s", got, want)
	}
}

// Two requests that differ only in their tag, or in the order of the entries
// of a map, have the same hash. Requests that differ in another field have
// different hashes.
func TestTheHashComparesEveryFieldButTheTag(t *testing.T) {
	base := requestHash(hashedRequest().ProtoReflect(), fencetoken.Digest{})
	for _, tc := range []struct {
		name   string
		change func(*osmiav1.ExecuteTxRequest)
		same   bool
	}{
		{"another tag", func(r *osmiav1.ExecuteTxRequest) { r.Tag = "other" }, true},
		{"no tag", func(r *osmiav1.ExecuteTxRequest) { r.Tag = "" }, true},
		{"another min_watermark", func(r *osmiav1.ExecuteTxRequest) { r.MinWatermark = "wm-other" }, true},
		{"no min_watermark", func(r *osmiav1.ExecuteTxRequest) { r.MinWatermark = "" }, true},
		{"another after_stamp", func(r *osmiav1.ExecuteTxRequest) { r.AfterStamp = "s1.other" }, true},
		{"no after_stamp", func(r *osmiav1.ExecuteTxRequest) { r.AfterStamp = "" }, true},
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
		{"another assert count", func(r *osmiav1.ExecuteTxRequest) {
			r.Steps[0].Assert.Matched = &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_EQ, Target: &osmiav1.CountBound_Count{Count: 2}}
		}, false},
		{"another assert op", func(r *osmiav1.ExecuteTxRequest) {
			r.Steps[0].Assert.Matched.Op = osmiav1.BoundOp_BOUND_OP_MIN
		}, false},
		{"assert count to param", func(r *osmiav1.ExecuteTxRequest) {
			r.Steps[0].Assert.Matched = &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_EQ, Target: &osmiav1.CountBound_Param{Param: "a"}}
		}, false},
		{"assert count to param_len", func(r *osmiav1.ExecuteTxRequest) {
			r.Steps[0].Assert.Matched = &osmiav1.CountBound{Op: osmiav1.BoundOp_BOUND_OP_EQ, Target: &osmiav1.CountBound_ParamLen{ParamLen: "a"}}
		}, false},
		{"assert matched to changed", func(r *osmiav1.ExecuteTxRequest) {
			r.Steps[0].Assert = &osmiav1.Assertion{Changed: r.Steps[0].Assert.Matched}
		}, false},
		{"step_params added", func(r *osmiav1.ExecuteTxRequest) {
			r.Steps = append(r.Steps, &osmiav1.SqlStep{
				Sql: "SELECT $x",
				StepParams: map[string]*osmiav1.StepRef{
					"x": {Step: 0, Projection: &osmiav1.StepRef_Column{Column: "id"}},
				},
			})
		}, false},
	} {
		r := proto.CloneOf(hashedRequest())
		tc.change(r)
		if same := requestHash(r.ProtoReflect(), fencetoken.Digest{}) == base; same != tc.same {
			t.Errorf("%s: the hash is the same: %v, want %v", tc.name, same, tc.same)
		}
	}

	stepBaseReq := func() *osmiav1.ExecuteTxRequest {
		r := proto.CloneOf(hashedRequest())
		r.Steps = append(r.Steps, &osmiav1.SqlStep{
			Sql: "SELECT $a, $b",
			StepParams: map[string]*osmiav1.StepRef{
				"b": {Step: 0, Projection: &osmiav1.StepRef_Columns{Columns: &osmiav1.StepColumns{Names: []string{"x", "y"}}}},
				"a": {Step: 0, Projection: &osmiav1.StepRef_Column{Column: "id"}},
			},
		})
		return r
	}
	stepBase := requestHash(stepBaseReq().ProtoReflect(), fencetoken.Digest{})
	for _, tc := range []struct {
		name   string
		change func(*osmiav1.ExecuteTxRequest)
		same   bool
	}{
		{"step_params map built in another order", func(r *osmiav1.ExecuteTxRequest) {
			sp := map[string]*osmiav1.StepRef{}
			for _, k := range []string{"a", "b"} {
				sp[k] = r.Steps[1].StepParams[k]
			}
			r.Steps[1].StepParams = sp
		}, true},
		{"step_params step index changed", func(r *osmiav1.ExecuteTxRequest) {
			r.Steps[1].StepParams["a"].Step = 1
		}, false},
		{"step_params column name changed", func(r *osmiav1.ExecuteTxRequest) {
			r.Steps[1].StepParams["a"].Projection = &osmiav1.StepRef_Column{Column: "other"}
		}, false},
		{"step_params column vs single-element columns", func(r *osmiav1.ExecuteTxRequest) {
			r.Steps[1].StepParams["a"].Projection = &osmiav1.StepRef_Columns{Columns: &osmiav1.StepColumns{Names: []string{"id"}}}
		}, false},
		{"step_params columns order changed", func(r *osmiav1.ExecuteTxRequest) {
			r.Steps[1].StepParams["b"].Projection = &osmiav1.StepRef_Columns{Columns: &osmiav1.StepColumns{Names: []string{"y", "x"}}}
		}, false},
		{"step_params key renamed", func(r *osmiav1.ExecuteTxRequest) {
			r.Steps[1].StepParams["c"] = r.Steps[1].StepParams["a"]
			delete(r.Steps[1].StepParams, "a")
		}, false},
	} {
		r := stepBaseReq()
		tc.change(r)
		if same := requestHash(r.ProtoReflect(), fencetoken.Digest{}) == stepBase; same != tc.same {
			t.Errorf("%s: the hash is the same: %v, want %v", tc.name, same, tc.same)
		}
	}
}

// The hash of a request with a fence_token has the digest of the token in
// place of the token: two requests with the same token have the same hash,
// the hash of another token differs, and so does the hash of a request
// without a token.
func TestTheHashHasTheDigestOfTheFenceToken(t *testing.T) {
	token := func(b byte) (string, fencetoken.Digest) {
		raw, err := fencetoken.GenerateFenceToken(bytes.NewReader(bytes.Repeat([]byte{b}, 32)))
		if err != nil {
			t.Fatal(err)
		}
		d, err := fencetoken.Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		return raw, d
	}
	rawA, a := token(1)
	_, b := token(2)
	with := func(raw string, d fencetoken.Digest) [32]byte {
		r := proto.CloneOf(hashedRequest())
		r.FenceToken = raw
		return requestHash(r.ProtoReflect(), d)
	}
	none := requestHash(hashedRequest().ProtoReflect(), fencetoken.Digest{})
	if with(rawA, a) != with("", a) {
		t.Error("the hash reads the text of the fence_token")
	}
	if with(rawA, a) == none || with(rawA, a) == with(rawA, b) {
		t.Error("the hash of a request with a fence_token is the hash of another token, or of no token")
	}
}

// The first response of a record comes back with replayed. A first response
// that does not decode fails the request.
func TestTheReplayOfTheFirstResponse(t *testing.T) {
	var res *osmiav1.ExecuteTxResponse
	key, err := Batch(&osmiav1.ExecuteTxRequest{IdempotencyKey: "k"}, fencetoken.Digest{}, &res)
	if err != nil {
		t.Fatal(err)
	}
	res = &osmiav1.ExecuteTxResponse{Results: []*osmiav1.StepResult{{MatchedCount: 3, ChangedCount: 2}}}
	first, err := key.Response()
	if err != nil {
		t.Fatal(err)
	}
	res = nil
	if err := key.Replay(first); err != nil {
		t.Fatal(err)
	}
	if !res.GetReplayed() || len(res.GetResults()) != 1 || res.GetResults()[0].GetMatchedCount() != 3 || res.GetResults()[0].GetChangedCount() != 2 {
		t.Fatalf("the replay is %v, want the first response with replayed", res)
	}
	if err := key.Replay([]byte{0xff}); err == nil {
		t.Fatal("the replay of bytes that are not a response succeeded")
	}
}

// A BeginTx with a recorded key gets an empty CommitTxResult with replayed
// set, and the catalog version passed to onReplay. Unknown fields in the
// recorded response are tolerated, and bytes that do not decode fail the begin.
func TestTheReplayOfTheFirstCommit(t *testing.T) {
	var replayed *osmiav1.CommitTxResult
	var gotVer queryprocessor.LSN
	key, err := Interactive(&osmiav1.BeginTx{IdempotencyKey: "k"}, fencetoken.Digest{}, &replayed, func(ver queryprocessor.LSN) {
		gotVer = ver
	})
	if err != nil {
		t.Fatal(err)
	}
	first, err := key.Response()
	if err != nil || len(first) != 0 {
		t.Fatalf("key.Response() = %x, %v, want empty bytes and nil error", first, err)
	}
	if err := key.Replay(first, 42); err != nil || gotVer != 42 || !replayed.GetReplayed() {
		t.Fatalf("the replay of the first commit = %v, ver=%d, err=%v, want ver=42 and CommitTxResult with replayed", replayed, gotVer, err)
	}
	replayed = nil
	gotVer = 0
	unknown := protowire.AppendVarint(protowire.AppendTag(nil, 99, protowire.VarintType), 1)
	if err := key.Replay(unknown, 7); err != nil || gotVer != 7 || !replayed.GetReplayed() {
		t.Fatalf("the replay with an unknown field = %v, ver=%d, err=%v, want ver=7 and CommitTxResult with replayed", replayed, gotVer, err)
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
	noop := func(queryprocessor.LSN) {}
	hash := func(b *osmiav1.BeginTx) [32]byte {
		t.Helper()
		var replayed *osmiav1.CommitTxResult
		key, err := Interactive(b, fencetoken.Digest{}, &replayed, noop)
		if err != nil {
			t.Fatal(err)
		}
		return key.Hash
	}
	base := hash(&osmiav1.BeginTx{IdempotencyKey: "k", IdempotencyFingerprint: []byte("a")})
	if hash(&osmiav1.BeginTx{IdempotencyKey: "k", IdempotencyFingerprint: []byte("a"), Tag: "t"}) != base {
		t.Error("the tag changed the hash of the begin")
	}
	if hash(&osmiav1.BeginTx{IdempotencyKey: "k", IdempotencyFingerprint: []byte("a"), MinWatermark: "wm-old"}) != base {
		t.Error("min_watermark changed the hash of the begin")
	}
	var catRes *osmiav1.ExecuteCatalogTxResponse
	catKey := func(tag string) [32]byte {
		t.Helper()
		k, err := Catalog(&osmiav1.ExecuteCatalogTxRequest{
			IdempotencyKey: "cat-k",
			Statements:     []*osmiav1.SqlStep{{Sql: "CREATE TABLE t (id INT64, PRIMARY KEY (id))"}},
			Tag:            tag,
		}, &catRes)
		if err != nil {
			t.Fatal(err)
		}
		return k.Hash
	}
	if catKey("ops.a") != catKey("ops.b") || catKey("ops.a") != catKey("") {
		t.Error("the tag changed the hash of ExecuteCatalogTxRequest")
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
	var replayed *osmiav1.CommitTxResult
	_, err := Interactive(&osmiav1.BeginTx{IdempotencyKey: "k", IdempotencyFingerprint: make([]byte, 65)}, fencetoken.Digest{}, &replayed, noop)
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.InvalidValue {
		t.Errorf("a fingerprint of 65 bytes = %v, want INVALID_VALUE", err)
	}
	_, err = Interactive(&osmiav1.BeginTx{IdempotencyFingerprint: []byte("a")}, fencetoken.Digest{}, &replayed, noop)
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.InvalidRequest {
		t.Errorf("a fingerprint with no key = %v, want INVALID_REQUEST", err)
	}
}

// rowErrorResults returns the results of steps whose RowErrors have several
// fields of metadata, and whose rows have the positions of their input rows.
func rowErrorResults() []*osmiav1.StepResult {
	return []*osmiav1.StepResult{{
		ChangedCount: 2,
		RowErrors: []*osmiav1.RowError{
			{RowIndex: 1, Reason: "UNIQUE_VIOLATION", Message: "the row breaks the UNIQUE constraint u", Metadata: map[string]string{"objectType": "TABLE", "objectName": "app.t", "constraint": "u", "column": "email"}},
			{RowIndex: 4, Reason: "SIZE_LIMIT_EXCEEDED", Message: "the row is too large", Metadata: map[string]string{"limit": "row", "objectType": "TABLE", "objectName": "app.t"}},
		},
		ReturnedRowIndices: []uint32{0, 2, 3},
	}}
}

// The record of an idempotency key keeps the same bytes for the same
// response, whatever order a map of the response gives its entries in, and
// its replay gives back the RowErrors and the positions of the returned
// rows of the first response.
func TestTheRecordOfAResponseIsTheSameBytesEachTime(t *testing.T) {
	var batch *osmiav1.ExecuteTxResponse
	batchKey, err := Batch(&osmiav1.ExecuteTxRequest{IdempotencyKey: "k"}, fencetoken.Digest{}, &batch)
	if err != nil {
		t.Fatal(err)
	}
	var catalogRes *osmiav1.ExecuteCatalogTxResponse
	catalogKey, err := Catalog(&osmiav1.ExecuteCatalogTxRequest{IdempotencyKey: "k"}, &catalogRes)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name     string
		set      func()
		response func() ([]byte, error)
		replay   func([]byte) ([]*osmiav1.StepResult, bool, error)
	}{
		{"ExecuteTx", func() { batch = &osmiav1.ExecuteTxResponse{Results: rowErrorResults()} }, batchKey.Response, func(b []byte) ([]*osmiav1.StepResult, bool, error) {
			batch = nil
			err := batchKey.Replay(b)
			return batch.GetResults(), batch.GetReplayed(), err
		}},
		{"ExecuteCatalogTx", func() { catalogRes = &osmiav1.ExecuteCatalogTxResponse{Results: rowErrorResults()} }, catalogKey.Response, func(b []byte) ([]*osmiav1.StepResult, bool, error) {
			catalogRes = nil
			err := catalogKey.Replay(b)
			return catalogRes.GetResults(), catalogRes.GetReplayed(), err
		}},
	} {
		var first []byte
		for i := range 64 {
			c.set()
			b, err := c.response()
			if err != nil {
				t.Fatal(err)
			}
			if i == 0 {
				first = b
			} else if !bytes.Equal(b, first) {
				t.Fatalf("%s: the record of the response %d has other bytes than the first", c.name, i)
			}
		}
		results, isReplay, err := c.replay(first)
		if err != nil || !isReplay {
			t.Fatalf("%s: the replay = replayed %v, %v", c.name, isReplay, err)
		}
		if want := rowErrorResults(); len(results) != 1 || !proto.Equal(results[0], want[0]) {
			t.Errorf("%s: the replay gives %v, want %v", c.name, results, want)
		}
	}
}

func TestBatchResponseOmitsWatermarkAndStamp(t *testing.T) {
	var res *osmiav1.ExecuteTxResponse
	key, err := Batch(&osmiav1.ExecuteTxRequest{IdempotencyKey: "k-strip"}, fencetoken.Digest{}, &res)
	if err != nil {
		t.Fatal(err)
	}
	res = &osmiav1.ExecuteTxResponse{
		Results:   []*osmiav1.StepResult{{MatchedCount: 2, ChangedCount: 1}},
		Watermark: "wm-old-history",
		Stamp:     "s1." + strings.Repeat("a", 160),
	}
	raw, err := key.Response()
	if err != nil {
		t.Fatalf("key.Response(): %v", err)
	}
	if res.GetWatermark() != "wm-old-history" || res.GetStamp() != "s1."+strings.Repeat("a", 160) {
		t.Fatalf("key.Response() mutated *res: wm=%q stamp=%q", res.GetWatermark(), res.GetStamp())
	}
	var stored osmiav1.ExecuteTxResponse
	if err := proto.Unmarshal(raw, &stored); err != nil {
		t.Fatalf("Unmarshal stored bytes: %v", err)
	}
	if stored.GetWatermark() != "" || stored.GetStamp() != "" {
		t.Fatalf("stored 0x05 response kept watermark=%q stamp=%q, want both empty", stored.GetWatermark(), stored.GetStamp())
	}
	if len(stored.GetResults()) != 1 || stored.GetResults()[0].GetMatchedCount() != 2 || stored.GetResults()[0].GetChangedCount() != 1 {
		t.Fatalf("stored results = %v, want matched=2 changed=1", stored.GetResults())
	}
	if bytes.Contains(raw, []byte("wm-old-history")) || bytes.Contains(raw, []byte("s1.")) {
		t.Fatalf("raw stored bytes still contain watermark or stamp text")
	}

	// Nil *res encodes cleanly as an empty ExecuteTxResponse.
	res = nil
	emptyRaw, err := key.Response()
	if err != nil || len(emptyRaw) != 0 {
		t.Fatalf("nil *res Response() = (%x, %v), want empty bytes and nil error", emptyRaw, err)
	}
}
