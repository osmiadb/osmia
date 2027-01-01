package exec

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"uuid"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

type fuzzPagePlan struct {
	plan  plan.Plan
	order []plan.OrderKey
	fp    [sha256.Size]byte
	tx    *pageTestTxn
}

func buildFuzzOrder(tb testing.TB, ts []types.Type) []plan.OrderKey {
	tb.Helper()
	if len(ts) == 0 {
		return nil
	}
	tbl := catalog.NewTable(9)
	names := make([]string, len(ts))
	for i, typ := range ts {
		name := fmt.Sprintf("c%d", i)
		if _, err := tbl.AddColumn(name, typ); err != nil {
			tb.Fatal(err)
		}
		names[i] = name
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		tb.Fatal(err)
	}
	sql := "SELECT c0 FROM t ORDER BY " + strings.Join(names, ", ")
	parsed, perr := syntax.ParseCanonical(sql)
	if perr != nil {
		tb.Fatal(perr)
	}
	c := oneTable{t: tbl}
	bound, err := bind.Bind(parsed, bind.Catalog{Uses: c, Reads: c}, bind.Request{Paginated: true})
	if err != nil {
		tb.Fatal(err)
	}
	return plan.Build(bound.Statement).(*plan.Select).Page.Order
}

func buildFuzzPagedPlans(tb testing.TB) []fuzzPagePlan {
	tb.Helper()
	// Standard table with PK, indexed column, and nullable string column.
	stdTbl := catalog.NewTable(7)
	nullStr, err := types.NullableOf(types.Of(types.String))
	if err != nil {
		tb.Fatal(err)
	}
	for _, c := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "tag", Type: types.Of(types.String)},
		{Name: "note", Type: nullStr},
	} {
		if _, err := stdTbl.AddColumn(c.Name, c.Type); err != nil {
			tb.Fatal(err)
		}
	}
	if err := stdTbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		tb.Fatal(err)
	}
	if _, err := stdTbl.AddIndex(2); err != nil {
		tb.Fatal(err)
	}

	stdTx := newPageTestTxn(oneTable{t: stdTbl})
	acctSetup := account.NewRequest(tb.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	atbl := codec.Prepare(catalog.TableRef{Def: stdTbl, Name: "public.t"})
	for i := range int64(4) {
		note := types.Null()
		if i%2 == 0 {
			note = types.StringValue(fmt.Sprintf("n%d", i))
		}
		row, err := codec.Encode(atbl, []types.Value{
			types.Int64Value(i + 1),
			types.StringValue(fmt.Sprintf("t%d", i%2)),
			note,
		})
		if err != nil {
			tb.Fatal(err)
		}
		if err := rowwrite.Apply(stdTx, acctSetup, &atbl, "VALUES", rowwrite.Change{New: checkedRow(tb, atbl, row.Values)}); err != nil {
			tb.Fatal(err)
		}
	}

	compile := func(tbl *catalog.Table, tx *pageTestTxn, sql string) fuzzPagePlan {
		parsed, perr := syntax.ParseCanonical(sql)
		if perr != nil {
			tb.Fatalf("parse %q: %v", sql, perr)
		}
		c := oneTable{t: tbl}
		bound, err := bind.Bind(parsed, bind.Catalog{Uses: c, Reads: c}, bind.Request{Paginated: true})
		if err != nil {
			tb.Fatalf("bind %q: %v", sql, err)
		}
		p := plan.Build(bound.Statement)
		sel := p.(*plan.Select)
		return fuzzPagePlan{
			plan:  p,
			order: sel.Page.Order,
			fp:    QueryFingerprint(testDatabaseHistory(), parsed, nil, tenant.Key{}),
			tx:    tx,
		}
	}

	return []fuzzPagePlan{
		compile(stdTbl, stdTx, "SELECT id, tag, note FROM t ORDER BY id"),
		compile(stdTbl, stdTx, "SELECT id, tag, note FROM t ORDER BY tag, id"),
		compile(stdTbl, stdTx, "SELECT id, tag, note FROM t ORDER BY note DESC, id"),
	}
}

func FuzzDecodePageToken(f *testing.F) {
	dec, err := decimal.Parse("12345.67890")
	if err != nil {
		f.Fatal(err)
	}
	decType, err := types.DecimalOf(18, 5)
	if err != nil {
		f.Fatal(err)
	}
	ts, ok := timeval.TimestampFromMicros(1_700_000_000_123_456)
	if !ok {
		f.Fatal("TimestampFromMicros failed")
	}
	dt, err := timeval.DateFromCivil(2026, 6, 15)
	if err != nil {
		f.Fatal(err)
	}
	iv, ok := timeval.IntervalFromMicros(-3_000_000)
	if !ok {
		f.Fatal("IntervalFromMicros failed")
	}
	var uid uuid.UUID
	uid[0] = 0x12
	uid[6] = 0x70
	uid[8] = 0x80
	uid[15] = 0x34

	nullStr, err := types.NullableOf(types.Of(types.String))
	if err != nil {
		f.Fatal(err)
	}
	nullInt, err := types.NullableOf(types.Of(types.Int64))
	if err != nil {
		f.Fatal(err)
	}

	const secretVal = "QZXJ99TOKENBOUNDARY"

	allTypes := []types.Type{
		types.Of(types.Bool),
		types.Of(types.Int64),
		types.Of(types.Uint64),
		types.Of(types.Float64),
		decType,
		types.Of(types.String),
		types.Of(types.Bytes),
		types.Of(types.UUID),
		types.Of(types.Timestamp),
		types.Of(types.Date),
		types.Of(types.Interval),
		nullInt,
		nullStr,
	}
	allVals := []types.Value{
		types.BoolValue(true),
		types.Int64Value(-42),
		types.Uint64Value(1<<63 + 7),
		types.Float64Value(-3.25),
		types.DecimalValue(dec),
		types.StringValue(secretVal),
		types.BytesValue("\x00\xff\x10"),
		types.UUIDValue(uid),
		types.TimestampValue(ts),
		types.DateValue(dt),
		types.IntervalValue(iv),
		types.Null(),
		types.StringValue("non-null"),
	}

	orders := [][]plan.OrderKey{
		buildFuzzOrder(f, allTypes),
		buildFuzzOrder(f, []types.Type{types.Of(types.Int64)}),
		buildFuzzOrder(f, []types.Type{types.Of(types.Uint64)}),
		buildFuzzOrder(f, []types.Type{types.Of(types.Float64)}),
		buildFuzzOrder(f, []types.Type{decType}),
		buildFuzzOrder(f, []types.Type{types.Of(types.String)}),
		buildFuzzOrder(f, []types.Type{types.Of(types.Bytes)}),
		buildFuzzOrder(f, []types.Type{types.Of(types.UUID)}),
		buildFuzzOrder(f, []types.Type{types.Of(types.Timestamp)}),
		buildFuzzOrder(f, []types.Type{types.Of(types.Date)}),
		buildFuzzOrder(f, []types.Type{types.Of(types.Interval)}),
		buildFuzzOrder(f, []types.Type{types.Of(types.Bool)}),
		buildFuzzOrder(f, []types.Type{nullInt, nullStr}),
		buildFuzzOrder(f, []types.Type{types.Of(types.Timestamp), types.Of(types.Uint64)}),
		nil,
	}

	plans := buildFuzzPagedPlans(f)

	var baseFP [sha256.Size]byte
	for i := range baseFP {
		baseFP[i] = byte(i + 1)
	}

	// Seed valid tokens across all ordered types, composite keys, flags, and skip tokens.
	addSeed := func(tok string, idx uint8, mismatch bool) {
		var fl byte
		var pl []byte
		if raw, err := base64.RawURLEncoding.DecodeString(tok); err == nil && len(raw) >= 2+sha256.Size {
			fl = raw[1]
			pl = raw[2+sha256.Size:]
		}
		f.Add(tok, fl, pl, idx, mismatch)
	}

	addSeed(encodePageToken(false, false, baseFP, allVals), 0, false)
	addSeed(encodePageToken(true, false, baseFP, allVals), 0, false)
	addSeed(encodePageToken(false, true, baseFP, allVals), 0, false)
	addSeed(encodePageToken(true, true, baseFP, allVals), 0, false)
	addSeed(encodePageToken(false, false, baseFP, allVals), 0, true)
	addSeed(encodeSkipPageToken(false, false, baseFP, types.BoolValue(false)), 0, false)
	addSeed(encodeSkipPageToken(true, false, baseFP, types.StringValue(secretVal)), 5, false)
	addSeed(encodeSkipPageToken(true, true, baseFP, types.BoolValue(true)), 0, false)
	addSeed(encodeSkipPageToken(false, true, baseFP, types.StringValue(secretVal)), 5, false)
	addSeed(encodePageToken(false, false, baseFP, []types.Value{types.Int64Value(1)}), 1, false)
	addSeed(encodePageToken(false, false, baseFP, []types.Value{types.Uint64Value(math.MaxUint64)}), 2, false)
	addSeed(encodePageToken(false, false, baseFP, []types.Value{types.Float64Value(0)}), 3, false)
	addSeed(encodePageToken(false, false, baseFP, []types.Value{types.DecimalValue(dec)}), 4, false)
	addSeed(encodePageToken(false, false, baseFP, []types.Value{types.StringValue(secretVal)}), 5, false)
	addSeed(encodePageToken(false, false, baseFP, []types.Value{types.BytesValue("\x00\x01")}), 6, false)
	addSeed(encodePageToken(false, false, baseFP, []types.Value{types.UUIDValue(uid)}), 7, false)
	addSeed(encodePageToken(false, false, baseFP, []types.Value{types.TimestampValue(ts)}), 8, false)
	addSeed(encodePageToken(false, false, baseFP, []types.Value{types.DateValue(dt)}), 9, false)
	addSeed(encodePageToken(false, false, baseFP, []types.Value{types.IntervalValue(iv)}), 10, false)
	addSeed(encodePageToken(false, false, baseFP, []types.Value{types.BoolValue(true)}), 11, false)
	addSeed(encodePageToken(false, false, baseFP, []types.Value{types.Null(), types.Null()}), 12, false)
	addSeed(encodePageToken(false, false, baseFP, []types.Value{types.TimestampValue(ts), types.Uint64Value(42)}), 13, false)
	addSeed(encodePageToken(true, true, baseFP, []types.Value{types.TimestampValue(ts), types.Uint64Value(0)}), 13, false)
	addSeed(encodePageToken(false, false, baseFP, nil), 14, false)

	// Seed valid tokens for each compiled paged plan (table PK, bitmap index, heap).
	addSeed(encodePageToken(false, false, plans[0].fp, []types.Value{types.Int64Value(2)}), uint8(len(orders)+0), false)
	addSeed(encodePageToken(false, false, plans[1].fp, []types.Value{types.StringValue("t0"), types.Int64Value(1)}), uint8(len(orders)+1), false)
	addSeed(encodeSkipPageToken(false, false, plans[1].fp, types.StringValue("t0")), uint8(len(orders)+1), false)
	addSeed(encodeSkipPageToken(true, true, plans[1].fp, types.StringValue("t0")), uint8(len(orders)+1), false)
	addSeed(encodePageToken(false, false, plans[2].fp, []types.Value{types.Null(), types.Int64Value(2)}), uint8(len(orders)+2), false)

	// Seed malformed / adversarial tokens.
	validRaw, err := base64.RawURLEncoding.DecodeString(encodePageToken(false, false, baseFP, allVals))
	if err != nil {
		f.Fatal(err)
	}
	badVer := slices.Clone(validRaw)
	badVer[0] = 2
	badFlags := slices.Clone(validRaw)
	badFlags[1] = 0x80
	// A token that skips a value holds one value.
	badSkipCount := slices.Clone(validRaw)
	badSkipCount[1] = flagSkipValue | flagInclusive
	trailing := append(slices.Clone(validRaw), 0x00)
	nanPayload := make([]byte, 0, 2+sha256.Size+10)
	nanPayload = append(nanPayload, pageTokenVersion, 0)
	nanPayload = append(nanPayload, baseFP[:]...)
	nanPayload = binary.AppendUvarint(nanPayload, 1)
	nanPayload = append(nanPayload, valTagFloat64)
	nanPayload = binary.BigEndian.AppendUint64(nanPayload, math.Float64bits(math.NaN()))
	negZeroPayload := make([]byte, 0, 2+sha256.Size+10)
	negZeroPayload = append(negZeroPayload, pageTokenVersion, 0)
	negZeroPayload = append(negZeroPayload, baseFP[:]...)
	negZeroPayload = binary.AppendUvarint(negZeroPayload, 1)
	negZeroPayload = append(negZeroPayload, valTagFloat64)
	negZeroPayload = binary.BigEndian.AppendUint64(negZeroPayload, math.Float64bits(math.Copysign(0, -1)))
	badUTF8Payload := make([]byte, 0, 2+sha256.Size+10)
	badUTF8Payload = append(badUTF8Payload, pageTokenVersion, 0)
	badUTF8Payload = append(badUTF8Payload, baseFP[:]...)
	badUTF8Payload = binary.AppendUvarint(badUTF8Payload, 1)
	badUTF8Payload = append(badUTF8Payload, valTagString, 2, 0xff, 0xfe)

	for _, bad := range []string{
		"",
		"not base64!!!",
		base64.URLEncoding.EncodeToString(validRaw),
		base64.RawURLEncoding.EncodeToString(validRaw[:10]),
		base64.RawURLEncoding.EncodeToString(validRaw[:len(validRaw)-3]),
		base64.RawURLEncoding.EncodeToString(badVer),
		base64.RawURLEncoding.EncodeToString(badFlags),
		base64.RawURLEncoding.EncodeToString(badSkipCount),
		base64.RawURLEncoding.EncodeToString(trailing),
		base64.RawURLEncoding.EncodeToString(nanPayload),
		base64.RawURLEncoding.EncodeToString(negZeroPayload),
		base64.RawURLEncoding.EncodeToString(badUTF8Payload),
	} {
		addSeed(bad, 0, false)
	}

	f.Fuzz(func(t *testing.T, tok string, flagsByte byte, rawPayload []byte, orderIdx uint8, mismatchFP bool) {
		total := len(orders) + len(plans)
		slot := int(orderIdx) % total

		var (
			order  []plan.OrderKey
			wantFP [sha256.Size]byte
			pPlan  *fuzzPagePlan
		)
		if slot < len(orders) {
			order = orders[slot]
			wantFP = baseFP
		} else {
			pPlan = &plans[slot-len(orders)]
			order = pPlan.order
			wantFP = pPlan.fp
		}
		if mismatchFP {
			wantFP[0] ^= 0x01
		}

		// Build a second token with a matching header and fuzzed flags/payload so
		// mutations directly exercise value decoding and paged plan execution.
		synthBuf := make([]byte, 0, 2+sha256.Size+len(rawPayload))
		synthBuf = append(synthBuf, pageTokenVersion, flagsByte)
		synthBuf = append(synthBuf, wantFP[:]...)
		synthBuf = append(synthBuf, rawPayload...)
		synthTok := base64.RawURLEncoding.EncodeToString(synthBuf)

		for _, candidate := range []string{tok, synthTok} {
			decTok, err := decodePageToken(candidate, wantFP, order)
			if err != nil {
				e, ok := errors.AsType[*dberr.Error](err)
				if !ok {
					t.Fatalf("decodePageToken returned non-dberr error %T: %v", err, err)
				}
				if e.Reason() != reasons.InvalidValue {
					t.Fatalf("decodePageToken reason = %s, want %s", e.Reason().Reason(), reasons.InvalidValue.Reason())
				}
				checkNoTokenLeak(t, e, candidate, secretVal)
			} else {
				wantCount := len(order)
				if decTok.skipValue {
					wantCount = 1
				}
				if len(decTok.values) != wantCount {
					t.Fatalf("decoded %d values, want %d", len(decTok.values), wantCount)
				}
				var reencoded string
				if decTok.skipValue {
					reencoded = encodeSkipPageToken(decTok.isPrev, decTok.inclusive, wantFP, decTok.values[0])
				} else {
					reencoded = encodePageToken(decTok.isPrev, decTok.inclusive, wantFP, decTok.values)
				}
				decAgain, err := decodePageToken(reencoded, wantFP, order)
				if err != nil {
					t.Fatalf("re-decode of re-encoded token failed: %v", err)
				}
				if decAgain.isPrev != decTok.isPrev || decAgain.inclusive != decTok.inclusive || decAgain.skipValue != decTok.skipValue {
					t.Fatalf("round-trip flags mismatch: got (%v,%v,%v), want (%v,%v,%v)",
						decAgain.isPrev, decAgain.inclusive, decAgain.skipValue,
						decTok.isPrev, decTok.inclusive, decTok.skipValue)
				}
				if len(decAgain.values) != len(decTok.values) {
					t.Fatalf("round-trip value count mismatch: got %d, want %d", len(decAgain.values), len(decTok.values))
				}
				for i := range decTok.values {
					if !types.Equal(decAgain.values[i], decTok.values[i]) {
						t.Fatalf("round-trip value[%d] mismatch", i)
					}
				}
			}

			if pPlan != nil && candidate != "" {
				acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
				sink := &pageStreamSink{}
				_, serr := StreamPage(Transactional(pPlan.tx), acct, pPlan.plan, nil, &pageTestLeader{}, PageRequest{
					Size:        2,
					Token:       candidate,
					Fingerprint: wantFP,
				}, sink)
				if serr != nil {
					e, ok := errors.AsType[*dberr.Error](serr)
					if !ok {
						t.Fatalf("StreamPage returned non-dberr error %T: %v", serr, serr)
					}
					if e.Reason() != reasons.InvalidValue && e.Reason() != reasons.InvalidRequest {
						t.Fatalf("StreamPage returned unexpected reason %s: %v", e.Reason().Reason(), serr)
					}
					checkNoTokenLeak(t, e, candidate, secretVal)
				}
			}
		}
	})
}

func checkNoTokenLeak(t *testing.T, e *dberr.Error, tok, secret string) {
	t.Helper()
	msg := e.Error()
	wire := e.Wire("").Error()
	if strings.Contains(msg, secret) || strings.Contains(wire, secret) {
		t.Fatalf("error leaked secret value: msg=%q wire=%q", msg, wire)
	}
	if len(tok) >= 16 && (strings.Contains(msg, tok) || strings.Contains(wire, tok)) {
		t.Fatalf("error leaked raw page_token: msg=%q wire=%q", msg, wire)
	}
}

// The fingerprint of a query with named parameters tells apart an omitted
// parameter, NULL, the empty STRING, and other values, and the parameter of
// each name: two parameters of two names never give the fingerprint of other
// values of the two, or of one parameter whose name joins the two names. A
// parameter that the request does not send gives the fingerprint of one
// that it sends as omitted. The order of the map and the order of the names
// in the statement do not count.
func FuzzQueryFingerprintSeparatesEachParameter(f *testing.F) {
	f.Add("a", "b", "")
	f.Add("ab", "a", "x")
	f.Add("a_1", "a", "\x00")
	const sql = "SELECT 1 AS v"
	parsed, perr := syntax.ParseCanonical(sql)
	if perr != nil {
		f.Fatal(perr)
	}
	f.Fuzz(func(t *testing.T, n1, n2, s string) {
		if n1 == "" || n2 == "" || n1 == n2 {
			return
		}
		named := func(names ...string) *syntax.Parsed {
			p := *parsed
			p.ParamNames = names
			return &p
		}
		two, swapped, joined := named(n1, n2), named(n2, n1), named(n1+n2)
		omitted := bind.ParamSlot{State: bind.ParamOmitted}
		slots := []bind.ParamSlot{
			omitted,
			{State: bind.ParamNull},
			{State: bind.ParamValue, Value: types.StringValue(s)},
			{State: bind.ParamValue, Value: types.StringValue(s + "x")},
			{State: bind.ParamValue, Value: types.BytesValue(s)},
		}
		dh := testDatabaseHistory()
		seen := map[[sha256.Size]byte]string{
			QueryFingerprint(dh, joined, map[string]bind.ParamSlot{n1 + n2: slots[2]}, tenant.Key{}): "one parameter of the joined names",
			QueryFingerprint(dh, parsed, nil, tenant.Key{}):                                          "no parameter",
		}
		if len(seen) != 2 {
			t.Fatalf("names %q and %q: the fingerprints of one parameter and of none are the same", n1, n2)
		}
		for i, a := range slots {
			for j, b := range slots {
				fp := QueryFingerprint(dh, two, map[string]bind.ParamSlot{n1: a, n2: b}, tenant.Key{})
				what := fmt.Sprintf("slots %d and %d", i, j)
				if prev, ok := seen[fp]; ok {
					t.Fatalf("names %q and %q: %s give the fingerprint of %s", n1, n2, what, prev)
				}
				seen[fp] = what
				if again := QueryFingerprint(dh, two, map[string]bind.ParamSlot{n2: b, n1: a}, tenant.Key{}); again != fp {
					t.Fatalf("names %q and %q: %s give another fingerprint in another order of the map", n1, n2, what)
				}
				if again := QueryFingerprint(dh, swapped, map[string]bind.ParamSlot{n1: a, n2: b}, tenant.Key{}); again != fp {
					t.Fatalf("names %q and %q: %s give another fingerprint in another order of the parameters", n1, n2, what)
				}
				sent := map[string]bind.ParamSlot{}
				if a.State != bind.ParamOmitted {
					sent[n1] = a
				}
				if b.State != bind.ParamOmitted {
					sent[n2] = b
				}
				if again := QueryFingerprint(dh, two, sent, tenant.Key{}); again != fp {
					t.Fatalf("names %q and %q: %s give another fingerprint when the request leaves out the omitted parameters", n1, n2, what)
				}
			}
		}
	})
}

// A page token of a tenant does not serve the tenant of the same ID in
// another tenant type: the fingerprint holds the tenant type ID.
func TestQueryFingerprintSeparatesTheTenantTypes(t *testing.T) {
	const sql = "SELECT 1 AS v"
	parsed, err := syntax.ParseCanonical(sql)
	if err != nil {
		t.Fatal(err)
	}
	key := func(typeID ids.TenantTypeID) tenant.Key {
		k, err := tenant.Parse(typeID, "acme", "the tenant ID")
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	dh := testDatabaseHistory()
	one, two := QueryFingerprint(dh, parsed, nil, key(1)), QueryFingerprint(dh, parsed, nil, key(2))
	if one == two {
		t.Fatal("the tenant acme of the tenant types 1 and 2 give one fingerprint")
	}
	if again := QueryFingerprint(dh, parsed, nil, key(1)); again != one {
		t.Fatal("the tenant acme of the tenant type 1 gives two fingerprints")
	}
}

func TestQueryFingerprintSeparatesDatabaseHistory(t *testing.T) {
	parsed, err := syntax.ParseCanonical("SELECT 1 AS v")
	if err != nil {
		t.Fatal(err)
	}
	makeHist := func(dbText string, num ids.HistoryNumber, histText string) ids.DatabaseHistory {
		t.Helper()
		dbID, err := ids.ParseDatabaseID(dbText)
		if err != nil {
			t.Fatal(err)
		}
		hid, err := ids.ParseHistoryID(histText)
		if err != nil {
			t.Fatal(err)
		}
		dh, err := ids.NewDatabaseHistory(dbID, num, hid)
		if err != nil {
			t.Fatal(err)
		}
		return dh
	}
	base := makeHist("019512ef-0000-7000-8000-000000000001", 1, "0123456789abcdef0123456789abcdef")
	diffDB := makeHist("019512ef-0000-7000-8000-000000000002", 1, "0123456789abcdef0123456789abcdef")
	diffNum := makeHist("019512ef-0000-7000-8000-000000000001", 2, "0123456789abcdef0123456789abcdef")
	diffHID := makeHist("019512ef-0000-7000-8000-000000000001", 1, "fedcba9876543210fedcba9876543210")

	baseFP := QueryFingerprint(base, parsed, nil, tenant.Key{})
	if again := QueryFingerprint(base, parsed, nil, tenant.Key{}); again != baseFP {
		t.Fatal("same DatabaseHistory gave two fingerprints")
	}
	for name, h := range map[string]ids.DatabaseHistory{
		"different_database_id": diffDB,
		"different_history_num": diffNum,
		"different_history_id":  diffHID,
	} {
		if fp := QueryFingerprint(h, parsed, nil, tenant.Key{}); fp == baseFP {
			t.Errorf("%s gave the same fingerprint as base", name)
		}
	}
}
