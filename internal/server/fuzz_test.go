package server

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"connectrpc.com/connect/v2"
	"google.golang.org/genproto/googleapis/type/date"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/dberr/dberrtest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/metrics"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

const fuzzSentinel = "osmia_fuzz_secret_sentinel_921"

func assertNoSentinelInDBErr(t *testing.T, contextLabel string, err error) {
	t.Helper()
	if leak := sentinelLeak(t, err); leak != "" {
		t.Fatalf("%s leaked sentinel into %s", contextLabel, leak)
	}
}

// sentinelLeak returns where err holds fuzzSentinel, in its message or in
// its metadata, or "" when it does not hold it.
func sentinelLeak(t testing.TB, err error) string {
	t.Helper()
	if strings.Contains(err.Error(), fuzzSentinel) {
		return fmt.Sprintf("error message: %q", err.Error())
	}
	for k, v := range dberrtest.Metadata(t, err) {
		if strings.Contains(k, fuzzSentinel) || strings.Contains(v, fuzzSentinel) {
			return fmt.Sprintf("metadata %q=%q", k, v)
		}
	}
	return ""
}

func FuzzParseMinCatalogVersionHeader(f *testing.F) {
	for _, raw := range []string{
		"",
		"0",
		"1",
		"42",
		"007",
		strconv.FormatUint(math.MaxUint64, 10),
		"18446744073709551616",
		"-1",
		"+1",
		" 1",
		"1 ",
		"abc",
		"0x10",
		"1.5",
		"\x00\xff",
		"999999999999999999999999999999",
	} {
		f.Add(raw, "", false)
		f.Add(raw, "2", true)
	}

	f.Fuzz(func(t *testing.T, raw, second string, dup bool) {
		var h connect.Header
		h.Add(minCatalogVersionHeader, raw)
		if dup {
			h.Add(minCatalogVersionHeader, second)
		}
		got, set, err := parseMinCatalogVersionHeader(&h)
		if err != nil {
			e, ok := errors.AsType[*dberr.Error](err)
			if !ok || e.Reason() != reasons.InvalidValue {
				t.Fatalf("parseMinCatalogVersionHeader(%q, dup=%v) = %v, want *dberr.Error(INVALID_VALUE)", raw, dup, err)
			}
			if meta := dberrtest.Metadata(t, err); len(meta) != 0 {
				t.Fatalf("parseMinCatalogVersionHeader(%q, dup=%v) returned metadata %v, want none", raw, dup, meta)
			}
		} else {
			if dup || !set {
				t.Fatalf("parseMinCatalogVersionHeader(%q, dup=%v) = (%d, %v, nil), want set=true and dup=false", raw, dup, got, set)
			}
			want, perr := strconv.ParseUint(raw, 10, 64)
			if perr != nil || got != want {
				t.Fatalf("parseMinCatalogVersionHeader(%q) = %d, ParseUint = (%d, %v)", raw, got, want, perr)
			}
		}

		// Appending the non-digit sentinel forces an error on every input and
		// proves the raw header value is never quoted into message or metadata.
		var tainted connect.Header
		tainted.Add(minCatalogVersionHeader, raw+fuzzSentinel)
		if dup {
			tainted.Add(minCatalogVersionHeader, second+fuzzSentinel)
		}
		_, _, terr := parseMinCatalogVersionHeader(&tainted)
		te, ok := errors.AsType[*dberr.Error](terr)
		if !ok || te.Reason() != reasons.InvalidValue {
			t.Fatalf("parseMinCatalogVersionHeader(tainted, dup=%v) = %v, want *dberr.Error(INVALID_VALUE)", dup, terr)
		}
		assertNoSentinelInDBErr(t, "parseMinCatalogVersionHeader", terr)
	})
}

func nestedArrayValue(depth int, leaf *osmiav1.Value) *osmiav1.Value {
	cur := leaf
	for range depth {
		cur = arrayPV(cur)
	}
	return cur
}

func nestedStructValue(depth int, leaf *osmiav1.Value) *osmiav1.Value {
	cur := leaf
	for range depth {
		cur = structPV(cur)
	}
	return cur
}

// cloneWithSentinel returns a copy of v with fuzzSentinel injected into string,
// bytes, decimal, uuid, and json leaves so any leak in error paths is caught.
func cloneWithSentinel(v *osmiav1.Value, depth int) *osmiav1.Value {
	if v == nil || depth > types.MaxDepth+2 {
		return v
	}
	switch k := v.GetKind().(type) {
	case *osmiav1.Value_StringValue:
		return pv(fuzzSentinel + k.StringValue)
	case *osmiav1.Value_BytesValue:
		b := make([]byte, 0, len(fuzzSentinel)+len(k.BytesValue))
		b = append(b, fuzzSentinel...)
		b = append(b, k.BytesValue...)
		return pv(b)
	case *osmiav1.Value_DecimalValue:
		return decimalPV(fuzzSentinel + k.DecimalValue)
	case *osmiav1.Value_UuidValue:
		return uuidPV(fuzzSentinel + k.UuidValue)
	case *osmiav1.Value_JsonValue:
		return jsonPV(fuzzSentinel + k.JsonValue)
	case *osmiav1.Value_ArrayValue:
		in := k.ArrayValue.GetValues()
		out := make([]*osmiav1.Value, len(in))
		for i, e := range in {
			out[i] = cloneWithSentinel(e, depth+1)
		}
		return arrayPV(out...)
	case *osmiav1.Value_StructValue:
		in := k.StructValue.GetFields()
		out := make([]*osmiav1.Value, len(in))
		for i, fld := range in {
			out[i] = cloneWithSentinel(fld, depth+1)
		}
		return structPV(out...)
	case *osmiav1.Value_MapValue:
		entries := k.MapValue.GetEntries()
		out := make([]*osmiav1.MapEntry, len(entries))
		for i, e := range entries {
			out[i] = &osmiav1.MapEntry{
				Key:   cloneWithSentinel(e.GetKey(), depth+1),
				Value: cloneWithSentinel(e.GetValue(), depth+1),
			}
		}
		return &osmiav1.Value{Kind: &osmiav1.Value_MapValue{MapValue: &osmiav1.MapValue{Entries: out}}}
	default:
		return v
	}
}

func checkDecodedValueErr(t *testing.T, label string, err error) {
	t.Helper()
	if err == nil {
		return
	}
	checkDecodeErr(t, label, err)
	assertNoSentinelInDBErr(t, label, err)
}

// checkDecodeErr fails t unless err is an error of the DB other than
// INTERNAL.
func checkDecodeErr(t *testing.T, label string, err error) {
	t.Helper()
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		t.Fatalf("%s returned non-dberr %T: %v", label, err, err)
	}
	if e.Reason() == reasons.Internal {
		t.Fatalf("%s returned INTERNAL: %v", label, err)
	}
}

// checkParamsErr checks the error err of params for the parameters ps as
// checkDecodedValueErr does, with paramsLeak for the sentinel.
func checkParamsErr(t *testing.T, label string, ps map[string]*osmiav1.Value, err error) {
	t.Helper()
	if err == nil {
		return
	}
	checkDecodeErr(t, label, err)
	if leak := paramsLeak(t, ps, err); leak != "" {
		t.Fatalf("%s leaked sentinel into %s", label, leak)
	}
}

// paramsLeak returns where the error err of params for the parameters ps
// holds fuzzSentinel, or "". The name of a parameter is a name, not a data
// value, and an error may hold it: when a name of ps holds the sentinel, err
// may hold it too. The values under clean names are checked on their own.
func paramsLeak(t testing.TB, ps map[string]*osmiav1.Value, err error) string {
	t.Helper()
	if hasSentinelKey(ps) {
		return ""
	}
	return sentinelLeak(t, err)
}

// hasSentinelKey reports whether a name of the parameters ps holds
// fuzzSentinel.
func hasSentinelKey(ps map[string]*osmiav1.Value) bool {
	for name := range ps {
		if strings.Contains(name, fuzzSentinel) {
			return true
		}
	}
	return false
}

// cleanNames returns the values of the parameters ps under clean names, in
// the order of the sorted names of ps. An error of params for the result may
// not hold fuzzSentinel, so a leak of a value is caught even when a name of
// ps holds the sentinel.
func cleanNames(ps map[string]*osmiav1.Value) map[string]*osmiav1.Value {
	vs := make([]*osmiav1.Value, 0, len(ps))
	for _, name := range slices.Sorted(maps.Keys(ps)) {
		vs = append(vs, ps[name])
	}
	return paramsOf(vs...)
}

func FuzzDecodeParams(f *testing.F) {
	seedValues := [][]*osmiav1.Value{
		{&osmiav1.Value{}},
		{pv(nil), pv(true), pv(int64(math.MinInt64)), pv(uint64(math.MaxUint64))},
		{pv(math.NaN()), pv(math.Inf(1)), pv(math.Inf(-1)), pv(math.Copysign(0, -1))},
		{decimalPV("123.45"), decimalPV("999999999999999999999999999999999999999"), decimalPV(fuzzSentinel)},
		{uuidPV("0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091"), uuidPV(fuzzSentinel)},
		{jsonPV(`{"a":[1,true,null]}`), jsonPV(`{` + fuzzSentinel)},
		{pv(&timestamppb.Timestamp{Seconds: -62135596800, Nanos: 0}), pv(&timestamppb.Timestamp{Seconds: math.MaxInt64, Nanos: 999999999}), pv(&timestamppb.Timestamp{Seconds: 1, Nanos: -1})},
		{pv(&date.Date{Year: 2026, Month: 2, Day: 29}), pv(&date.Date{Year: 0, Month: 1, Day: 1}), pv(&date.Date{Year: 10000, Month: 1, Day: 1})},
		{pv(&durationpb.Duration{Seconds: 315576000001}), pv(&durationpb.Duration{Seconds: 1, Nanos: -1000}), pv(&durationpb.Duration{Nanos: 1})},
		{arrayPV(pv(int64(1)), pv(nil)), nestedArrayValue(types.MaxDepth+1, pv(fuzzSentinel))},
		{structPV(pv(nil), decimalPV(fuzzSentinel)), nestedStructValue(types.MaxDepth+1, pv([]byte(fuzzSentinel)))},
		{mapPV(pv(fuzzSentinel), pv(int64(1)), pv(fuzzSentinel), pv(int64(2)))},
		{mapPV(pv(int64(1)), pv("a"), pv("k"), pv("b"))},
		{mapPV(arrayPV(pv(int64(1))), pv("a"))},
		{mapPV(pv(nil), pv("a"))},
		{mapPV(pv("k"), pv(nil))},
	}

	// Marshal each seed both as an ExecuteTxRequest and as an ArrayValue
	// (repeated Value) so the fuzzer mutates both envelope shapes.
	marshalSeed := func(m proto.Message) []byte {
		b, err := proto.Marshal(m)
		if err != nil {
			f.Fatalf("marshal seed %T: %v", m, err)
		}
		return b
	}
	for _, vs := range seedValues {
		f.Add(marshalSeed(&osmiav1.ExecuteTxRequest{
			Steps: []*osmiav1.SqlStep{{Sql: "SELECT $p1", Params: paramsOf(vs...)}},
		}))
		f.Add(marshalSeed(&osmiav1.ArrayValue{Values: vs}))
	}
	// The sentinel in the names of the parameters, which an error may hold.
	f.Add(marshalSeed(&osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{
			{Sql: "SELECT $p1", Params: map[string]*osmiav1.Value{"00" + fuzzSentinel: pv(int64(1))}},
			{Sql: "SELECT $p1", Params: map[string]*osmiav1.Value{fuzzSentinel: decimalPV("not a decimal")}},
		},
	}))
	f.Add([]byte{})
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 0xff})

	f.Fuzz(func(t *testing.T, data []byte) {
		var tx osmiav1.ExecuteTxRequest
		if proto.Unmarshal(data, &tx) == nil {
			for _, st := range tx.GetSteps() {
				_, err := params(st.GetParams(), "the statement 1")
				checkParamsErr(t, "params(ExecuteTxRequest)", st.GetParams(), err)
				if hasSentinelKey(st.GetParams()) {
					_, err := params(cleanNames(st.GetParams()), "the statement 1")
					checkDecodedValueErr(t, "params(ExecuteTxRequest clean names)", err)
				}
			}
		}

		var arr osmiav1.ArrayValue
		if proto.Unmarshal(data, &arr) == nil {
			vs := arr.GetValues()
			_, err := params(paramsOf(vs...), "the statement 1")
			checkDecodedValueErr(t, "params(ArrayValue)", err)

			tainted := make([]*osmiav1.Value, len(vs))
			for i, v := range vs {
				tainted[i] = cloneWithSentinel(v, 0)
			}
			_, err = params(paramsOf(tainted...), "the statement 1")
			checkDecodedValueErr(t, "params(ArrayValue tainted)", err)
		}

		// Always exercise string/bytes error paths carrying the sentinel.
		raw := fuzzSentinel + string(data)
		rawBytes := append([]byte(fuzzSentinel), data...)
		for _, v := range []*osmiav1.Value{
			decimalPV(raw),
			uuidPV(raw),
			jsonPV(raw),
			mapPV(pv(raw), pv(int64(1)), pv(raw), pv(int64(2))),
			mapPV(pv(rawBytes), pv(int64(1)), pv(rawBytes), pv(int64(2))),
			mapPV(pv(raw), pv(int64(1)), pv(int64(1)), pv(int64(2))),
		} {
			_, err := params(paramsOf(v), "the statement 1")
			checkDecodedValueErr(t, "params(sentinel leaf)", err)
		}
	})
}

// lockedBuffer is a concurrency-safe byte buffer for server log capture during
// fuzz iterations.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) take() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.buf.String()
	b.buf.Reset()
	return s
}

func gzipBytes(f *testing.F, raw []byte) []byte {
	f.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(raw); err != nil {
		f.Fatalf("gzip seed write: %v", err)
	}
	if err := zw.Close(); err != nil {
		f.Fatalf("gzip seed close: %v", err)
	}
	return buf.Bytes()
}

func FuzzConnectHTTPJSON(f *testing.F) {
	var logBuf lockedBuffer
	var haltMu sync.Mutex
	var haltCodes []int
	logger := logging.New(&logBuf, slog.LevelInfo)
	h := halt.New(logger, func(code int) {
		haltMu.Lock()
		haltCodes = append(haltCodes, code)
		haltMu.Unlock()
	})
	d, err := withInMemory(Deps{
		Config: config.Config{Listen: "pipe", InMemory: true},
		Logger: logger,
		Clock:  clock.Real{},
		Halt:   h,
	})
	if err != nil {
		f.Fatalf("withInMemory: %v", err)
	}
	reg, err := metrics.NewRegistry(d.Logger.WriteFailures, d.MemoryLimit)
	if err != nil {
		f.Fatalf("make metrics registry: %v", err)
	}
	fsys := disk(vfs.NewMem(), d.Halt)
	n, err := openNode(context.Background(), d, fsys, reg, backgroundtest.New(f, d.Clock))
	if err != nil {
		f.Fatalf("openNode: %v", err)
	}
	lead, err := n.Lead(context.Background())
	if err != nil {
		f.Fatalf("Lead: %v", err)
	}
	f.Cleanup(func() {
		if cerr := n.Close(context.Background(), false); cerr != nil {
			f.Errorf("close node: %v", cerr)
		}
		fsys.Close()
	})

	st := newState(d)
	db := newDatabaseService(d, st.conns)
	db.leader.Store(lead)
	hs := newHTTPServer(d, reg, st, db, newTestService(d))
	st.serving(context.Background(), "pipe")
	logBuf.take()

	procedures := []string{
		"/osmia.v1.DatabaseService/GetServerInfo",
		"/osmia.v1.DatabaseService/ExecuteTx",
		"/osmia.v1.DatabaseService/Query",
		"/osmia.v1.DatabaseService/Transaction",
		"/osmia.v1.DatabaseService/UnknownMethod",
	}

	f.Add(uint8(0), "application/json", "", []byte(`{}`))
	f.Add(uint8(0), "application/json", "gzip", gzipBytes(f, []byte(`{}`)))
	f.Add(uint8(0), "application/json", "gzip", []byte("not-gzip"))
	f.Add(uint8(0), "application/json", "bogus", []byte(`{}`))
	f.Add(uint8(1), "application/json", "", []byte(`{"statements":[{"sql":"SELECT 1"}]}`))
	f.Add(uint8(1), "application/json", "", []byte(`{"statements":[{"sql":"SELECT $1","params":[{"decimalValue":"bad"}]}]}`))
	f.Add(uint8(1), "application/json", "", []byte(`{`))
	f.Add(uint8(1), "application/json", "", []byte{})
	f.Add(uint8(1), "application/json; charset=utf-8", "", []byte(`{"unknownField":123}`))
	f.Add(uint8(1), "text/plain", "", []byte(`{"statements":[]}`))
	f.Add(uint8(0), "application/grpc", "", []byte{1, 0, 0, 0, 3, 'b', 'a', 'd'})
	f.Add(uint8(0), "application/grpc", "", []byte{0, 0, 1})
	f.Add(uint8(2), "application/connect+json", "", []byte{0, 0, 0, 0, 2, '{', '}'})
	f.Add(uint8(2), "application/connect+json", "", []byte{1, 0, 0, 0, 3, 'b', 'a', 'd'})
	f.Add(uint8(3), "application/connect+json", "", []byte{0, 0, 0, 0, 2, '{', '}'})
	f.Add(uint8(4), "application/json", "", []byte(`{}`))

	f.Fuzz(func(t *testing.T, procIdx uint8, contentType, contentEncoding string, body []byte) {
		proc := procedures[int(procIdx)%len(procedures)]
		req := httptest.NewRequest(http.MethodPost, "http://pipe"+proc, bytes.NewReader(body))
		if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		if contentEncoding != "" {
			req.Header.Set("Content-Encoding", contentEncoding)
		}
		req.Header.Set("Connect-Protocol-Version", "1")

		rec := httptest.NewRecorder()
		hs.Handler.ServeHTTP(rec, req)

		if rec.Code == http.StatusInternalServerError {
			t.Fatalf("POST %s (ct=%q ce=%q) returned HTTP 500: body=%q", proc, contentType, contentEncoding, rec.Body.String())
		}
		res := rec.Result()
		grpcStatus := res.Header.Get("Grpc-Status")
		grpcTrailerStatus := res.Trailer.Get("Grpc-Status")
		if err := res.Body.Close(); err != nil {
			t.Fatalf("close recorded response body: %v", err)
		}
		if grpcStatus == "13" || grpcTrailerStatus == "13" {
			t.Fatalf("POST %s (ct=%q ce=%q) returned gRPC INTERNAL (status 13)", proc, contentType, contentEncoding)
		}
		if rec.Code >= http.StatusBadRequest && strings.Contains(rec.Header().Get("Content-Type"), "json") {
			var errResp struct {
				Code    string `json:"code"`
				Details []struct {
					Value struct {
						Reason string `json:"reason"`
					} `json:"value"`
				} `json:"details"`
			}
			if json.Unmarshal(rec.Body.Bytes(), &errResp) == nil {
				if errResp.Code == "internal" {
					t.Fatalf("POST %s (ct=%q ce=%q) returned Connect code=internal: body=%q", proc, contentType, contentEncoding, rec.Body.String())
				}
				for _, det := range errResp.Details {
					if det.Value.Reason == reasons.Internal.Reason() {
						t.Fatalf("POST %s (ct=%q ce=%q) returned INTERNAL reason: body=%q", proc, contentType, contentEncoding, rec.Body.String())
					}
				}
			}
		}
		if logged := logBuf.take(); strings.Contains(logged, `"internal_error"`) {
			t.Fatalf("POST %s (ct=%q ce=%q) logged internal_error:\n%s", proc, contentType, contentEncoding, logged)
		}
		haltMu.Lock()
		nHalts := len(haltCodes)
		haltMu.Unlock()
		if nHalts != 0 {
			t.Fatalf("POST %s (ct=%q ce=%q) halted server with codes %v", proc, contentType, contentEncoding, haltCodes)
		}
	})
}

// TestParamsLeakAllowsTheSentinelInAName checks the check of the errors of
// params in FuzzDecodeParams. An error may hold the name of a parameter,
// and the sentinel in a name is no leak. The sentinel in an error for clean
// names is a leak.
func TestParamsLeakAllowsTheSentinelInAName(t *testing.T) {
	for _, ps := range []map[string]*osmiav1.Value{
		{"00" + fuzzSentinel: pv(int64(1))},
		{fuzzSentinel: decimalPV("not a decimal")},
	} {
		_, err := params(ps, "the statement 1")
		if err == nil || !strings.Contains(err.Error(), fuzzSentinel) {
			t.Fatalf("params(%v) returned %v, want an error that holds the name", slices.Collect(maps.Keys(ps)), err)
		}
		checkDecodeErr(t, "params", err)
		if leak := paramsLeak(t, ps, err); leak != "" {
			t.Errorf("params(%v): paramsLeak reported %s, want none", slices.Collect(maps.Keys(ps)), leak)
		}
	}
	ps := map[string]*osmiav1.Value{"p1": decimalPV(fuzzSentinel)}
	leaked := dberr.New(reasons.InvalidValue, "the decimal "+fuzzSentinel+" does not parse")
	if paramsLeak(t, ps, leaked) == "" {
		t.Errorf("paramsLeak reported no leak of %q for clean names", leaked.Error())
	}

	// A name with the sentinel hides a leak of the value under a clean name.
	// The values under clean names catch it.
	mixed := map[string]*osmiav1.Value{"a": decimalPV(fuzzSentinel), "z_" + fuzzSentinel: pv(int64(1))}
	if leak := paramsLeak(t, mixed, leaked); leak != "" {
		t.Errorf("paramsLeak reported %s for a name with the sentinel, want none", leak)
	}
	clean := cleanNames(mixed)
	if hasSentinelKey(clean) {
		t.Fatalf("cleanNames returned the names %v, want names without the sentinel", slices.Collect(maps.Keys(clean)))
	}
	if !proto.Equal(clean["p1"], mixed["a"]) || !proto.Equal(clean["p2"], mixed["z_"+fuzzSentinel]) {
		t.Fatalf("cleanNames(%v) = %v, want the values in the order of the sorted names", mixed, clean)
	}
	if paramsLeak(t, clean, leaked) == "" {
		t.Errorf("paramsLeak reported no leak of %q for the values of a under a clean name", leaked.Error())
	}
	_, err := params(clean, "the statement 1")
	checkDecodedValueErr(t, "params(clean names)", err)
}
