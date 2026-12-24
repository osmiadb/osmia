package exec

import (
	"crypto/sha256"
	"encoding/base64"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// keyValues returns n STRING values, each larger in a token than the value
// of any one column of a key can be: a key holds at most codec.KeyMaxBytes
// bytes, and it holds each byte of a STRING value, and the value of another
// type is at most 18 bytes in a token.
func keyValues(n int) []types.Value {
	v := types.StringValue(strings.Repeat("k", codec.KeyMaxBytes))
	out := make([]types.Value, n)
	for i := range out {
		out[i] = v
	}
	return out
}

// primaryKeyValues returns values of a primary key that completes an
// order, at least as large in a token as the largest such key. The token of
// a value of a column has at most 8 bytes more than the value has in the
// key: a UINT64 up to f7 is 1 byte of a key and 9 bytes of a token, the tag
// and 8 bytes. A value of another type has at most 2 bytes more: a DECIMAL
// is 16 bytes of a key and 18 of a token, and a STRING or BYTES of n bytes
// is at least n+2 bytes of a key and at most n+3 of a token. A primary key
// has each column of the table at most once, so it has at most
// catalog.ColumnsMax columns, and its values hold at most codec.KeyMaxBytes
// bytes of the key. So its values give at most codec.KeyMaxBytes + 8 *
// catalog.ColumnsMax bytes of a token. These values give more: a UINT64 of
// 1 for each of catalog.ColumnsMax columns, and a STRING with the rest of
// the bytes of the key.
func primaryKeyValues() []types.Value {
	out := make([]types.Value, catalog.ColumnsMax, catalog.ColumnsMax+1)
	for i := range out {
		out[i] = types.Uint64Value(1)
	}
	rest := codec.KeyMaxBytes - catalog.ColumnsMax - 2
	return append(out, types.StringValue(strings.Repeat("k", rest)))
}

// tenantValues returns n values of the largest tenant ID.
func tenantValues(n int) []types.Value {
	v := types.StringValue(strings.Repeat("t", types.TenantIDMaxBytes))
	out := make([]types.Value, n)
	for i := range out {
		out[i] = v
	}
	return out
}

// largestTokenOf returns the length of the longest token of the values of
// each list of lists.
func largestTokenOf(lists ...[]types.Value) int {
	var fp [sha256.Size]byte
	n := 0
	for _, vs := range lists {
		n = max(n, len(encodePageToken(true, true, fp, vs)))
	}
	return n
}

// rowOfWhere returns the values of the largest ORDER BY key of a row of
// WHERE: the account refuses a key larger than account.PageOrderKeyMax in
// working memory, and the encoding of a value in a token is never larger
// than its size in working memory, so one STRING of the limit is the
// largest.
func rowOfWhere() []types.Value {
	return []types.Value{types.StringValue(strings.Repeat("r", account.PageOrderKeyMax-account.ValueSlotBytes))}
}

// appendAll returns the values of the lists one after the other.
func appendAll(lists ...[]types.Value) []types.Value {
	var out []types.Value
	for _, l := range lists {
		out = append(out, l...)
	}
	return out
}

// largestTokens holds, for each pageKind, the values of its largest tokens.
// Each kind gives a token of a row of WHERE. A kind in the order of a key
// can also stop past ScanLimit right after a row that WHERE excludes, whose
// size the account does not limit: its token holds the values of ORDER BY
// on that row, which are values of the columns of keys, as the plan of the
// kind requires.
var largestTokens = map[pageKind][][]types.Value{
	// A heap page reads every row and stops at no ScanLimit.
	tableHeapPage:      {rowOfWhere()},
	streamHeapPage:     {rowOfWhere()},
	deadLetterHeapPage: {rowOfWhere()},
	unsettledHeapPage:  {rowOfWhere()},
	completedHeapPage:  {rowOfWhere()},
	// The items of ORDER BY are the columns of the key of the range: up to
	// bind.MaxOrderItems of them, as a column that WHERE sets to one value
	// can repeat, and then the primary key.
	tableRangePage: {rowOfWhere(), appendAll(keyValues(bind.MaxOrderItems), primaryKeyValues())},
	// The items of ORDER BY are the columns of the primary key.
	tablePrimaryKeyPage: {rowOfWhere(), primaryKeyValues()},
	// The columns of the constraint, and then up to bind.MaxOrderItems
	// items in all of columns of the constraint or of the primary key, and
	// then the primary key.
	tableUniquePage: {rowOfWhere(), appendAll(keyValues(bind.MaxOrderItems), primaryKeyValues())},
	// Up to bind.MaxOrderItems columns with a bitmap index each, and then
	// the primary key. A token that skips a value holds one value of an
	// index.
	tableIndexOrderPage: {rowOfWhere(), appendAll(keyValues(bind.MaxOrderItems), primaryKeyValues()), keyValues(1)},
	// A column of the target of the link, from its index or its primary
	// key, and then the primary key.
	tableCrossLinkPage: {rowOfWhere(), appendAll(keyValues(1), primaryKeyValues())},
	// The keys of the events, beside items of the column of TENANT KEY,
	// which has one value.
	streamSeqPage:       {rowOfWhere(), appendAll(tenantValues(bind.MaxOrderItems), []types.Value{types.Uint64Value(1)})},
	streamScheduledPage: {rowOfWhere(), appendAll(tenantValues(bind.MaxOrderItems), []types.Value{types.TimestampValue(timeval.Timestamp{}), types.Uint64Value(1)})},
	deadLetterKeyPage:   {rowOfWhere(), appendAll(tenantValues(bind.MaxOrderItems), []types.Value{types.TimestampValue(timeval.Timestamp{}), types.UUIDValue([16]byte{})})},
	unsettledKeyPage:    {rowOfWhere(), appendAll(tenantValues(bind.MaxOrderItems), []types.Value{types.TimestampValue(timeval.Timestamp{}), types.Uint64Value(1)})},
	completedKeyPage:    {rowOfWhere(), appendAll(tenantValues(bind.MaxOrderItems), []types.Value{types.TimestampValue(timeval.Timestamp{}), types.UUIDValue([16]byte{})})},
}

// maxEncodedPageTokenBytes is the length of the largest token of every
// pageKind, with a margin of less than 64 KiB. A pageKind without a case
// fails the test: a new way to read pages must say what its tokens hold.
func TestThePageTokenLimitHoldsTheLargestTokenOfEachKind(t *testing.T) {
	largest := 0
	for kind := range pageKinds {
		lists, ok := largestTokens[kind]
		if !ok {
			t.Errorf("pageKind %d has no largest token", kind)
			continue
		}
		largest = max(largest, largestTokenOf(lists...))
	}
	if largest > maxEncodedPageTokenBytes || maxEncodedPageTokenBytes-largest >= 64<<10 {
		t.Fatalf("the largest token has %d bytes, and the limit is %d bytes, want the limit at most 64 KiB more", largest, maxEncodedPageTokenBytes)
	}
}

// sampleValuesOfEachType returns values of each type that ORDER BY sorts,
// with STRING and BYTES of many lengths.
func sampleValuesOfEachType(t *testing.T) []types.Value {
	t.Helper()
	dec, err := decimal.Parse("-12345.67890")
	if err != nil {
		t.Fatal(err)
	}
	ts, _ := timeval.TimestampFromMicros(1_700_000_000_123_456)
	dt, err := timeval.DateFromCivil(2026, 6, 15)
	if err != nil {
		t.Fatal(err)
	}
	iv, _ := timeval.IntervalFromMicros(-3_000_000)
	vals := []types.Value{
		types.Null(),
		types.BoolValue(true),
		types.Int64Value(-42),
		types.Uint64Value(1<<63 + 7),
		types.Float64Value(-3.25),
		types.DecimalValue(dec),
		types.UUIDValue([16]byte{1}),
		types.TimestampValue(ts),
		types.DateValue(dt),
		types.IntervalValue(iv),
	}
	for _, n := range []int{0, 1, 127, 128, 16383, 16384, account.PageOrderKeyMax, 3 << 20} {
		vals = append(vals, types.StringValue(strings.Repeat("s", n)), types.BytesValue(strings.Repeat("\x00", n)))
	}
	return vals
}

// The encoding of a value in a token is never larger than its size in
// working memory, which the limit of the ORDER BY key of a row of a page
// counts.
func TestATokenEncodesNoValueInMoreBytesThanItsMemorySize(t *testing.T) {
	for _, v := range sampleValuesOfEachType(t) {
		if enc, mem := len(appendTypedValue(nil, v)), account.ValueMemorySize(v); enc > mem {
			t.Errorf("a token encodes the %v value %v in %d bytes, more than its %d bytes of memory", v.Kind(), v, enc, mem)
		}
	}
}

// The token of a page in the order of a UNIQUE constraint with
// bind.MaxOrderItems items, which stops right after a row that WHERE
// excludes, holds the values of the largest keys of that row. It is no
// longer than the largest token of its kind, and the page after it reads.
func TestTheTokenOfTheLargestKeysIsWithinItsKind(t *testing.T) {
	id := strings.Repeat("y", 4000)
	kv := orderKeyTable(t, []orderKeyRow{{id, 1, 0, 0}, {"b", 2, 1, 0}})
	sql := "SELECT u FROM t WHERE p = 1 ORDER BY u" + strings.Repeat(", id", bind.MaxOrderItems-1)
	p, run := runOrderKeyPage(t, kv, sql, PageRequest{Size: 1, ScanLimit: pageScanLimit(t, 1)})
	if kind := kindOfPage(p.(*plan.Select).Page); kind != tableUniquePage {
		t.Fatalf("%s reads pages of the kind %d, want %d", sql, kind, tableUniquePage)
	}
	if run.next == "" || len(run.us) != 0 {
		t.Fatalf("the first page gives %v and the token %q, want no row and a token", run.us, run.next)
	}
	if limit := largestTokenOf(largestTokens[tableUniquePage]...); len(run.next) > limit || len(run.next) < limit/2 {
		t.Fatalf("the token has %d bytes, want at most the %d bytes of the largest token of its kind and more than half", len(run.next), limit)
	}
	_, last := runOrderKeyPage(t, kv, sql, PageRequest{Size: 1, Token: run.next, ScanLimit: pageScanLimit(t, 1)})
	if len(last.us) != 1 || last.us[0] != 2 || last.reason != (reasons.Error{}) {
		t.Fatalf("the page after the token gives %v and fails with %v, want [2]", last.us, last.reason)
	}
}

// A page_token longer than maxEncodedPageTokenBytes is rejected by the length
// check with invalidPageToken before its Base64 is decoded, while a valid
// Base64 token at the exact limit is decoded and reaches the fingerprint check.
func TestALongerPageTokenFailsBeforeItsBase64IsDecoded(t *testing.T) {
	var fp [sha256.Size]byte
	// Valid header with a mismatched fingerprint at the exact encoded limit
	// reaches the fingerprint check. Appending "AAAA" keeps the token strictly
	// valid RawURLEncoding Base64 with the same header, so only the length
	// gate rejects it with invalidPageToken instead of mismatchedPageToken.
	raw := make([]byte, maxEncodedPageTokenBytes*3/4)
	raw[0] = pageTokenVersion
	raw[2] = 0xff
	atLimit := base64.RawURLEncoding.EncodeToString(raw)
	if len(atLimit) != maxEncodedPageTokenBytes {
		t.Fatalf("encoded token length = %d, want %d", len(atLimit), maxEncodedPageTokenBytes)
	}
	if _, err := decodePageToken(atLimit, fp, nil); err == nil || err.Error() != mismatchedPageToken().Error() {
		t.Errorf("token at limit returned %v, want mismatchedPageToken", err)
	}
	overValid := atLimit + "AAAA"
	if _, err := base64.RawURLEncoding.Strict().DecodeString(overValid); err != nil {
		t.Fatalf("over-limit token is not valid strict RawURLEncoding base64: %v", err)
	}
	huge := strings.Repeat("A", 4*maxEncodedPageTokenBytes)
	if _, err := base64.RawURLEncoding.Strict().DecodeString(huge); err != nil {
		t.Fatalf("huge token is not valid strict RawURLEncoding base64: %v", err)
	}
	for _, tok := range []string{
		atLimit + "A",
		overValid,
		huge,
	} {
		if _, err := decodePageToken(tok, fp, nil); err == nil || err.Error() != invalidPageToken().Error() {
			t.Errorf("token of %d bytes returned %v, want invalidPageToken", len(tok), err)
		}
	}
	// Prove the length gate returns before DecodeString allocates the decoded
	// buffer (decoding overValid or huge allocates hundreds of KiB or >1 MiB).
	var err error
	baseAllocs := testing.AllocsPerRun(100, func() {
		err = invalidPageToken()
	})
	if err == nil {
		t.Fatal("invalidPageToken returned nil")
	}
	for _, tok := range []string{overValid, huge} {
		allocs := testing.AllocsPerRun(100, func() {
			_, err = decodePageToken(tok, fp, nil)
		})
		if err == nil || err.Error() != invalidPageToken().Error() {
			t.Fatalf("token of %d bytes returned %v, want invalidPageToken", len(tok), err)
		}
		if allocs > baseAllocs {
			t.Errorf("token of %d bytes allocated %v times, want at most %v (invalidPageToken without Base64 decode)", len(tok), allocs, baseAllocs)
		}
	}
}
