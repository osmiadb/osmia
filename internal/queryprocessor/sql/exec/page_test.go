package exec

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/sysview"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

type pageTestTxn struct {
	keys    map[string][]byte
	cat     catalog.Reader
	tenant  tenant.Key
	now     time.Time
	nextNum uint64
	// points counts the reads of one key, through Get and Lookup, by the
	// kind of the key, when it is not nil. ranged counts the keys that the
	// reads of ranges visit, by their kind, when it is not nil.
	points map[keys.Kind]int
	ranged map[keys.Kind]int
	// sorted holds the keys of keys in their order, or nil before a read of
	// a range builds it. A write of a new key or a delete through the
	// methods drops it, and a read builds it again when keys has another
	// number of keys, as a test that adds a key to keys makes it.
	sorted []string
}

func (*pageTestTxn) Columnar() (txn.Columnar, bool, error) { return nil, false, nil }
func (*pageTestTxn) Written([]byte, opt.Val[[]byte], func([]byte, bool) error) (bool, error) {
	return false, nil
}

func newPageTestTxn(cat catalog.Reader) *pageTestTxn {
	return &pageTestTxn{
		keys: map[string][]byte{},
		cat:  cat,
		now:  time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
	}
}

func (m *pageTestTxn) Get(_ catalog.ReadSource, key []byte) ([]byte, bool, error) {
	return m.Lookup(key)
}
func (m *pageTestTxn) Lookup(key []byte) ([]byte, bool, error) {
	if m.points != nil {
		k, _ := keys.KindOf(key)
		m.points[k]++
	}
	v, ok := m.keys[string(key)]
	return v, ok, nil
}
func (m *pageTestTxn) Put(key, value []byte) error {
	if _, ok := m.keys[string(key)]; !ok {
		m.sorted = nil
	}
	m.keys[string(key)] = bytes.Clone(value)
	return nil
}
func (m *pageTestTxn) PutOnCommit(key []byte, tmpl commitrequest.ValueTemplate) error {
	return m.Put(key, tmpl.Placeholder())
}
func (m *pageTestTxn) Delete(key []byte) error {
	m.sorted = nil
	delete(m.keys, string(key))
	return nil
}
func (m *pageTestTxn) PutRow(key, value []byte, _ txn.Rows) error { return m.Put(key, value) }
func (m *pageTestTxn) DeleteRow(key []byte, _ txn.Rows) error     { return m.Delete(key) }
func (m *pageTestTxn) Wrote(_ []byte) bool                        { return false }
func (m *pageTestTxn) Require(_ txn.Precondition)                 {}
func (m *pageTestTxn) Truncated(*catalog.Table, tenant.Key)       {}
func (m *pageTestTxn) HasTruncated(catalog.ObjectID, tenant.Key) bool {
	return false
}
func (m *pageTestTxn) DeleteRange(lower []byte, upper opt.Val[[]byte]) error {
	m.sorted = nil
	hi, hasHi := upper.Get()
	for k := range m.keys {
		if k >= string(lower) && (!hasHi || k < string(hi)) {
			delete(m.keys, k)
		}
	}
	return nil
}
func (m *pageTestTxn) Scan(_ catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	return m.LookupRange(lower, upper, fn)
}
func (m *pageTestTxn) ScanReverse(_ catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	return m.LookupRangeReverse(lower, upper, fn)
}
func (m *pageTestTxn) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	for _, k := range m.inRange(lower, upper) {
		m.countRanged(k)
		if err := fn([]byte(k), m.keys[k]); err != nil {
			return err
		}
	}
	return nil
}
func (m *pageTestTxn) LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	in := m.inRange(lower, upper)
	for i := len(in) - 1; i >= 0; i-- {
		k := in[i]
		m.countRanged(k)
		if err := fn([]byte(k), m.keys[k]); err != nil {
			return err
		}
	}
	return nil
}

// inRange returns the keys of m from lower up to upper, in their order.
// The caller does not change the slice.
func (m *pageTestTxn) inRange(lower, upper []byte) []string {
	if len(m.sorted) != len(m.keys) {
		m.sorted = slices.Sorted(maps.Keys(m.keys))
	}
	from, _ := slices.BinarySearch(m.sorted, string(lower))
	to := len(m.sorted)
	if upper != nil {
		to, _ = slices.BinarySearch(m.sorted, string(upper))
	}
	return m.sorted[from:max(from, to)]
}

// countRanged counts the key k in ranged, when it is not nil.
func (m *pageTestTxn) countRanged(k string) {
	if m.ranged != nil {
		kind, _ := keys.KindOf([]byte(k))
		m.ranged[kind]++
	}
}
func (m *pageTestTxn) RecordReadRange(_ catalog.ReadSource, _, _ []byte) error   { return nil }
func (m *pageTestTxn) RecordReadKey(_ catalog.ReadSource, _ []byte) error        { return nil }
func (m *pageTestTxn) CatalogBytes() (int64, error)                              { return 0, nil }
func (m *pageTestTxn) TenantTypes() (int, error)                                 { return 0, nil }
func (m *pageTestTxn) UseTable(catalog.ObjectID, string, string, dberr.Ident)    {}
func (m *pageTestTxn) UseType(catalog.ObjectID, string, string, dberr.Ident)     {}
func (m *pageTestTxn) UseStream(catalog.ObjectID, string, string, dberr.Ident)   {}
func (m *pageTestTxn) UseQueue(catalog.ObjectID, string, string, dberr.Ident)    {}
func (m *pageTestTxn) UseSchedule(catalog.ObjectID, string, string, dberr.Ident) {}
func (m *pageTestTxn) UseEvent(catalog.ObjectID, string, string, dberr.Ident)    {}
func (m *pageTestTxn) LookupFirst(lower, upper []byte) (key, value []byte, found bool, err error) {
	err = m.LookupRange(lower, upper, func(k, v []byte) error {
		if found {
			return nil
		}
		key, value, found = append([]byte(nil), k...), append([]byte(nil), v...), true
		return nil
	})
	return key, value, found, err
}
func (m *pageTestTxn) LookupLast(lower, upper []byte) (key, value []byte, found bool, err error) {
	err = m.LookupRangeReverse(lower, upper, func(k, v []byte) error {
		if found {
			return nil
		}
		key, value, found = append([]byte(nil), k...), append([]byte(nil), v...), true
		return nil
	})
	return key, value, found, err
}
func (m *pageTestTxn) StreamEvent([]byte, uint64) ([]byte, error) { return nil, nil }
func (m *pageTestTxn) StreamEventAt(logentry.StreamID, []byte, uint64) ([]byte, error) {
	return nil, nil
}
func (m *pageTestTxn) Emit(catalog.ObjectID, catalog.ObjectKind, string, dberr.Ident, logentry.StreamEvent, commitrequest.Schedule, int) (txn.Emitted, error) {
	return txn.Emitted{}, nil
}
func (m *pageTestTxn) Trigger(catalog.ObjectID, string, dberr.Ident, logentry.StreamEvent, bool, int) (txn.Emitted, error) {
	return txn.Emitted{}, nil
}
func (m *pageTestTxn) EmitAsync(catalog.ObjectID, catalog.ObjectKind, string, dberr.Ident, dberr.Ident, dberr.Ident, keyspace.Tenant, logentry.StreamEvent) (txn.Emitted, error) {
	return txn.Emitted{}, nil
}
func (m *pageTestTxn) NameReceipt(streamkey.Receipt) error                         { return nil }
func (m *pageTestTxn) Cancel(streamkey.Receipt, commitrequest.ReceiptTarget) error { return nil }
func (m *pageTestTxn) CancelNamed(catalog.ObjectID, catalog.ObjectKind, string, dberr.Ident, keyspace.Tenant, string) (bool, error) {
	return false, nil
}
func (m *pageTestTxn) Settle(commitrequest.ConsumerSettle) error { return nil }
func (m *pageTestTxn) TakeDeadLetters(txn.DeadLetterOwner, bool) (*txn.DeadLetterTake, error) {
	return nil, errors.New("the transaction of the test takes no event of a DLQ")
}
func (m *pageTestTxn) InsertDeadLetter(txn.DeadLetterOwner, commitrequest.ConsumerInsertDLQ) (int, error) {
	return 0, errors.New("the transaction of the test puts no event in a DLQ")
}
func (m *pageTestTxn) Emits() int { return 0 }
func (m *pageTestTxn) EmitEvent(catalog.ObjectID, string, dberr.Ident, logentry.StreamEvent, int) (txn.Emitted, error) {
	return txn.Emitted{}, nil
}
func (m *pageTestTxn) TruncateEvent(catalog.ObjectID, string, dberr.Ident, tenant.Key)  {}
func (m *pageTestTxn) TruncateStream(catalog.ObjectID, string, dberr.Ident, tenant.Key) {}
func (m *pageTestTxn) TruncateQueue(catalog.ObjectID, string, dberr.Ident, tenant.Key)  {}
func (m *pageTestTxn) CheckLive() error                                                 { return nil }
func (m *pageTestTxn) UncommittedDrainOps() []txn.DrainOp                               { return nil }
func (m *pageTestTxn) PurgeStreams(tenant.Key, bool)                                    {}
func (m *pageTestTxn) FencePrecondition() (commitrequest.FencePrecondition, bool) {
	return commitrequest.FencePrecondition{}, false
}
func (m *pageTestTxn) FenceTenant(commitrequest.FenceStep, [16]byte) error { return nil }
func (m *pageTestTxn) UnfenceTenant(commitrequest.UnfenceStep) error       { return nil }
func (m *pageTestTxn) NewObjectID() (catalog.ObjectID, error)              { return 100, nil }
func (m *pageTestTxn) TakeNumber(commitrequest.Mark, uint64) (uint64, error) {
	m.nextNum++
	return m.nextNum, nil
}
func (m *pageTestTxn) TakeRowID(catalog.ObjectID, keyspace.Tenant) (uint64, error) {
	m.nextNum++
	return m.nextNum, nil
}
func (m *pageTestTxn) SetBitmapBit(chunkKey []byte, offset uint16) error {
	var ch bitmap.Chunk
	if raw, ok := m.keys[string(chunkKey)]; ok {
		var err error
		if ch, err = bitmap.DecodeChunk(raw); err != nil {
			return err
		}
	}
	ch.Set(offset)
	return m.Put(chunkKey, ch.Encode())
}
func (m *pageTestTxn) ClearBitmapBit(chunkKey []byte, offset uint16) error {
	raw, ok := m.keys[string(chunkKey)]
	if !ok {
		return nil
	}
	ch, err := bitmap.DecodeChunk(raw)
	if err != nil {
		return err
	}
	ch.Clear(offset)
	if ch.IsEmpty() {
		return m.Delete(chunkKey)
	}
	return m.Put(chunkKey, ch.Encode())
}
func (m *pageTestTxn) RaiseOnCommit(commitrequest.Mark, uint64, uint64) error { return nil }
func (m *pageTestTxn) Savepoint() (*txn.Savepoint, error) {
	return nil, errors.New("savepoint not supported in pageTestTxn")
}
func (m *pageTestTxn) UseLink(catalog.ObjectID, catalog.LinkID, string, string, dberr.Ident) {}
func (m *pageTestTxn) DeferDDLCheck(func(catalog.Reader) error)                              {}
func (m *pageTestTxn) UseColumns(*catalog.Table, string, string, dberr.Ident, txn.ColumnUse) {}
func (m *pageTestTxn) UseStreamColumns(catalog.StreamRef, string, string, dberr.Ident, txn.ColumnUse) {
}
func (m *pageTestTxn) UseDeadLettersColumns(catalog.DeadLetters, string, string, dberr.Ident, txn.ColumnUse) {
}
func (m *pageTestTxn) UseEventColumns(catalog.EventRef, string, string, dberr.Ident, txn.ColumnUse) {
}
func (m *pageTestTxn) DeleteRanges(txn.Ranges) error   { return nil }
func (m *pageTestTxn) Tenant() tenant.Key              { return m.tenant }
func (m *pageTestTxn) Time() time.Time                 { return m.now }
func (m *pageTestTxn) Catalog() catalog.Reader         { return m.cat }
func (m *pageTestTxn) Cursor() (txn.ReadCursor, error) { return &pageTestCursor{m: m}, nil }
func (m *pageTestTxn) RemainingReadRecord() int64      { return account.ReadRecordMax }

type pageTestCursor struct {
	m *pageTestTxn
}

func (c *pageTestCursor) Get(src catalog.ReadSource, key []byte) ([]byte, bool, error) {
	return c.m.Get(src, key)
}
func (c *pageTestCursor) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return c.m.LookupRange(lower, upper, fn)
}
func (c *pageTestCursor) LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return c.m.LookupRangeReverse(lower, upper, fn)
}
func (c *pageTestCursor) Lookup(key []byte) ([]byte, bool, error) {
	return c.m.Lookup(key)
}
func (c *pageTestCursor) Close() error { return nil }

type pageTestLeader struct {
	seq byte
}

func (l *pageTestLeader) NewV7() uuid.UUID {
	l.seq++
	var u uuid.UUID
	u[0] = 0x01
	u[6] = 0x70
	u[8] = 0x80
	u[15] = l.seq
	return u
}

func (l *pageTestLeader) NewV4() uuid.UUID {
	l.seq++
	var u uuid.UUID
	u[6] = 0x40
	u[8] = 0x80
	u[15] = l.seq
	return u
}

func (l *pageTestLeader) Server() sysview.Server { return sysview.Server{} }

func (l *pageTestLeader) SystemLookup(context.Context, tenant.Key, catalog.Scan, func()) sysview.LookupFunc {
	return nil
}

func (l *pageTestLeader) SystemShardLookup(context.Context, tenant.Key, catalog.Scan, func()) sysview.ShardLookupFunc {
	return nil
}

func (l *pageTestLeader) SystemJobsLookup(context.Context, tenant.Key, catalog.Scan, func()) sysview.JobsLookupFunc {
	return nil
}

type pageStreamSink struct {
	rows [][]types.Value
	next string
	prev string
}

func (s *pageStreamSink) Columns([]bind.Column) error { return nil }
func (s *pageStreamSink) Row(values []types.Value) error {
	s.rows = append(s.rows, slices.Clone(values))
	return nil
}
func (s *pageStreamSink) PageTokens(next, prev string) {
	s.next = next
	s.prev = prev
}

func makePageTestTable(t *testing.T) *catalog.Table {
	t.Helper()
	tbl := catalog.NewTable(7)
	for _, c := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "v", Type: types.Of(types.Int64)},
		{Name: "pad", Type: types.Of(types.String)},
	} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	return tbl
}

func testDatabaseHistory() ids.DatabaseHistory {
	dbID, err := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000001")
	if err != nil {
		panic(err)
	}
	hid, err := ids.ParseHistoryID("0123456789abcdef0123456789abcdef")
	if err != nil {
		panic(err)
	}
	dh, err := ids.NewDatabaseHistory(dbID, 1, hid)
	if err != nil {
		panic(err)
	}
	return dh
}

func compilePaginated(t *testing.T, tbl *catalog.Table, sql string, params []types.Value) (plan.Plan, [32]byte) {
	t.Helper()
	parsed, perr := syntax.ParseCanonical(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	c := oneTable{t: tbl}
	bound, err := bind.Bind(parsed, bind.Catalog{Uses: c, Reads: c}, bind.Request{Paginated: true})
	if err != nil {
		t.Fatalf("bind %q: %v", sql, err)
	}
	p := plan.Build(bound.Statement)
	fp := QueryFingerprint(testDatabaseHistory(), parsed, paramSlots(params), tenant.Key{})
	return p, fp
}

func makeAllTypesOrder(t *testing.T, ts []types.Type) []plan.OrderKey {
	t.Helper()
	tbl := catalog.NewTable(9)
	var names []string
	for i, typ := range ts {
		name := fmt.Sprintf("c%d", i)
		if _, err := tbl.AddColumn(name, typ); err != nil {
			t.Fatal(err)
		}
		names = append(names, name)
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	sql := "SELECT c0 FROM t ORDER BY " + strings.Join(names, ", ")
	parsed, perr := syntax.ParseCanonical(sql)
	if perr != nil {
		t.Fatal(perr)
	}
	c := oneTable{t: tbl}
	bound, err := bind.Bind(parsed, bind.Catalog{Uses: c, Reads: c}, bind.Request{Paginated: true})
	if err != nil {
		t.Fatal(err)
	}
	return plan.Build(bound.Statement).(*plan.Select).Page.Order
}

func TestPageTokenRoundTripAllOrderedTypes(t *testing.T) {
	dec, err := decimal.Parse("12345.67890")
	if err != nil {
		t.Fatal(err)
	}
	ts, ok := timeval.TimestampFromMicros(1_700_000_000_123_456)
	if !ok {
		t.Fatal("TimestampFromMicros failed")
	}
	dt, err := timeval.DateFromCivil(2026, 6, 15)
	if err != nil {
		t.Fatal(err)
	}
	iv, ok := timeval.IntervalFromMicros(3_000_000)
	if !ok {
		t.Fatal("IntervalFromMicros failed")
	}
	var uid uuid.UUID
	uid[0] = 0x12
	uid[15] = 0x34

	nullStr, err := types.NullableOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	nullInt, err := types.NullableOf(types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}

	secret := "osmia-secret-boundary-value-99"
	vals := []types.Value{
		types.BoolValue(true),
		types.Int64Value(-42),
		types.Uint64Value(1<<63 + 7),
		types.Float64Value(-3.25),
		types.DecimalValue(dec),
		types.StringValue(secret),
		types.BytesValue("\x00\xff\x10"),
		types.UUIDValue(uid),
		types.TimestampValue(ts),
		types.DateValue(dt),
		types.IntervalValue(iv),
		types.Null(),
		types.StringValue("non-null-nullable"),
	}
	decType, err := types.DecimalOf(18, 5)
	if err != nil {
		t.Fatal(err)
	}
	wantTypes := []types.Type{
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

	wantOrder := makeAllTypesOrder(t, wantTypes)

	var fp [32]byte
	for i := range fp {
		fp[i] = byte(i + 1)
	}

	for _, flags := range [][2]bool{{false, false}, {true, false}, {false, true}, {true, true}} {
		tok := encodePageToken(flags[0], flags[1], fp, vals)
		if strings.Contains(tok, "=") {
			t.Fatalf("token contains base64 padding: %q", tok)
		}
		decTok, err := decodePageToken(tok, fp, wantOrder)
		if err != nil {
			t.Fatalf("decodePageToken(%v): %v", flags, err)
		}
		if decTok.isPrev != flags[0] || decTok.inclusive != flags[1] {
			t.Fatalf("flags = (%v, %v), want (%v, %v)", decTok.isPrev, decTok.inclusive, flags[0], flags[1])
		}
		if len(decTok.values) != len(vals) {
			t.Fatalf("len(values) = %d, want %d", len(decTok.values), len(vals))
		}
		for i := range vals {
			if !types.Equal(decTok.values[i], vals[i]) {
				t.Errorf("value[%d] = %v, want %v", i, decTok.values[i], vals[i])
			}
		}
	}

	// Verify malformed / mismatched tokens return INVALID_VALUE without leaking
	// the raw token or decoded secret value.
	validTok := encodePageToken(false, false, fp, vals)
	raw, err := base64.RawURLEncoding.DecodeString(validTok)
	if err != nil {
		t.Fatal(err)
	}
	badFP := fp
	badFP[0] ^= 0x01

	wrongVersion := slices.Clone(raw)
	wrongVersion[0] = 2
	badFlags := slices.Clone(raw)
	badFlags[1] = 0x80
	trailing := append(slices.Clone(raw), 0x00)
	truncated := raw[:len(raw)-3]

	wrongTypeTypes := slices.Clone(wantTypes)
	wrongTypeTypes[0] = types.Of(types.Int64)
	nonNullTypes := slices.Clone(wantTypes)
	nonNullTypes[11] = types.Of(types.Int64)

	cases := []struct {
		name  string
		tok   string
		fp    [32]byte
		order []plan.OrderKey
	}{
		{"invalid_base64", "!!!osmia-secret-tok!!!", fp, wantOrder},
		{"padded_base64", validTok + "=", fp, wantOrder},
		{"empty_payload", base64.RawURLEncoding.EncodeToString(nil), fp, wantOrder},
		{"wrong_version", base64.RawURLEncoding.EncodeToString(wrongVersion), fp, wantOrder},
		{"unknown_flags", base64.RawURLEncoding.EncodeToString(badFlags), fp, wantOrder},
		{"trailing_bytes", base64.RawURLEncoding.EncodeToString(trailing), fp, wantOrder},
		{"truncated", base64.RawURLEncoding.EncodeToString(truncated), fp, wantOrder},
		{"fingerprint_mismatch", validTok, badFP, wantOrder},
		{"wrong_count", validTok, fp, wantOrder[:len(wantOrder)-1]},
		{"wrong_type", validTok, fp, makeAllTypesOrder(t, wrongTypeTypes)},
		{"null_for_non_nullable", validTok, fp, makeAllTypesOrder(t, nonNullTypes)},
	}
	for _, tc := range cases {
		_, derr := decodePageToken(tc.tok, tc.fp, tc.order)
		var e *dberr.Error
		if !errors.As(derr, &e) || e.Reason() != reasons.InvalidValue {
			t.Errorf("%s: err = %v, want INVALID_VALUE", tc.name, derr)
			continue
		}
		if strings.Contains(e.Error(), secret) || (tc.tok != "" && strings.Contains(e.Error(), tc.tok)) {
			t.Errorf("%s: error message leaked token/secret: %q", tc.name, e.Error())
		}
		if wire := e.Wire("").Error(); strings.Contains(wire, secret) || (tc.tok != "" && strings.Contains(wire, tc.tok)) {
			t.Errorf("%s: wire error leaked token/secret: %q", tc.name, wire)
		}
	}
}

func TestQueryFingerprintNormalization(t *testing.T) {
	fpOf := func(sql string, params []types.Value, hasTenant bool, tid string) [32]byte {
		t.Helper()
		parsed, perr := syntax.ParseCanonical(sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", sql, perr)
		}
		var tn tenant.Key
		if hasTenant {
			var err error
			tn, err = tenant.Parse(typestest.TenantTypeID, tid, "the tenant ID")
			if err != nil {
				t.Fatal(err)
			}
		}
		return QueryFingerprint(testDatabaseHistory(), parsed, paramSlots(params), tn)
	}

	base := fpOf("SELECT id FROM t WHERE id > $p1 ORDER BY id ASC NULLS LAST", []types.Value{types.Int64Value(1)}, true, "t1")
	same := []string{
		"/* c */ select id from t where id > $p1 -- trailing\n order by id asc nulls last ;",
		"EXPLAIN SELECT id FROM t WHERE id > $p1 ORDER BY id ASC NULLS LAST",
	}
	for _, s := range same {
		if got := fpOf(s, []types.Value{types.Int64Value(1)}, true, "t1"); got != base {
			t.Errorf("fingerprint mismatch for equivalent SQL %q", s)
		}
	}

	// Parameter value / type, tenant presence / value, and literal type must differ.
	if got := fpOf("SELECT id FROM t WHERE id > $p1 ORDER BY id", []types.Value{types.Int64Value(2)}, true, "t1"); got == base {
		t.Errorf("different param value produced identical fingerprint")
	}
	if got := fpOf("SELECT id FROM t WHERE id > $p1 ORDER BY id", []types.Value{types.Uint64Value(1)}, true, "t1"); got == base {
		t.Errorf("different param type produced identical fingerprint")
	}
	if got := fpOf("SELECT id FROM t WHERE id > $p1 ORDER BY id ASC NULLS LAST", []types.Value{types.Int64Value(1)}, true, "t2"); got == base {
		t.Errorf("different tenant produced identical fingerprint")
	}
	if got := fpOf("SELECT id FROM t WHERE id > $p1 ORDER BY id ASC NULLS LAST", []types.Value{types.Int64Value(1)}, false, ""); got == base {
		t.Errorf("missing tenant produced identical fingerprint")
	}
	lit1 := fpOf("SELECT 1 FROM t ORDER BY id", nil, false, "")
	lit10 := fpOf("SELECT 1.0 FROM t ORDER BY id", nil, false, "")
	lit100 := fpOf("SELECT 1.00 FROM t ORDER BY id", nil, false, "")
	lit1e0 := fpOf("SELECT 1e0 FROM t ORDER BY id", nil, false, "")
	if lit1 == lit10 || lit1 == lit100 || lit10 == lit100 || lit1 == lit1e0 || lit10 == lit1e0 {
		t.Errorf("distinct literal representations produced matching fingerprints")
	}
}

func TestHeapPageReleasesEvictedRowMemory(t *testing.T) {
	tbl := makePageTestTable(t)
	atbl := codec.Prepare(catalog.TableRef{Def: tbl, Name: "public.t"})
	tx := newPageTestTxn(oneTable{t: tbl})
	acctSetup := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()

	// Insert 150 rows x 512 KiB = ~75 MiB (> 64 MiB statement_memory limit).
	// ORDER BY v DESC uses NoKeyOrder (bounded heap of page_size + 1 = 4 rows).
	// Without Statement.ReleaseBytes on eviction, this exceeds 64 MiB and fails.
	pad := strings.Repeat("x", 512<<10)
	for i := int64(1); i <= 150; i++ {
		row, err := codec.Encode(atbl, []types.Value{
			types.Int64Value(i),
			types.Int64Value(i * 10),
			types.StringValue(pad),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(tx, acctSetup, &atbl, "VALUES", rowwrite.Change{New: checkedRow(t, atbl, row.Values)}); err != nil {
			t.Fatal(err)
		}
	}

	sql := "SELECT id, v, pad FROM t ORDER BY v DESC"
	p, fp := compilePaginated(t, tbl, sql, nil)
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	sink := &pageStreamSink{}
	toks, err := StreamPage(Transactional(tx), acct, p, nil, &pageTestLeader{}, PageRequest{Size: 3, Fingerprint: fp}, sink)
	if err != nil {
		t.Fatalf("StreamPage NoKeyOrder over 75 MiB table failed: %v", err)
	}
	if len(sink.rows) != 3 {
		t.Fatalf("got %d rows, want 3", len(sink.rows))
	}
	for i, wantID := range []int64{150, 149, 148} {
		if got := sink.rows[i][0].AsInt64(); got != wantID {
			t.Errorf("row %d id = %d, want %d", i, got, wantID)
		}
	}
	if toks.Next == "" {
		t.Fatalf("expected non-empty next_page_token")
	}
	if acct.Memory() != 0 {
		t.Fatalf("StreamPage page 1 left %d accounted bytes, want 0", acct.Memory())
	}
	// Follow next_page_token and verify next 3 rows also succeed within memory bound.
	acct2 := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	sink2 := &pageStreamSink{}
	if _, err := StreamPage(Transactional(tx), acct2, p, nil, &pageTestLeader{}, PageRequest{Size: 3, Token: toks.Next, Fingerprint: fp}, sink2); err != nil {
		t.Fatalf("StreamPage page 2 failed: %v", err)
	}
	for i, wantID := range []int64{147, 146, 145} {
		if got := sink2.rows[i][0].AsInt64(); got != wantID {
			t.Errorf("page 2 row %d id = %d, want %d", i, got, wantID)
		}
	}
	if acct2.Memory() != 0 {
		t.Fatalf("StreamPage page 2 left %d accounted bytes, want 0", acct2.Memory())
	}
}

func TestDeferredSelectEvaluationSkipsUnreturnedRows(t *testing.T) {
	tbl := makePageTestTable(t)
	atbl := codec.Prepare(catalog.TableRef{Def: tbl, Name: "public.t"})
	tx := newPageTestTxn(oneTable{t: tbl})
	acctSetup := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()

	// Row id=3 has v=0, so 100/v causes DIVISION_BY_ZERO only when id=3 is returned.
	for _, r := range [][2]int64{{1, 10}, {2, 20}, {3, 0}, {4, 40}, {5, 50}} {
		row, err := codec.Encode(atbl, []types.Value{
			types.Int64Value(r[0]),
			types.Int64Value(r[1]),
			types.StringValue(fmt.Sprintf("r%d", r[0])),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(tx, acctSetup, &atbl, "VALUES", rowwrite.Change{New: checkedRow(t, atbl, row.Values)}); err != nil {
			t.Fatal(err)
		}
	}

	// Both key-order (ORDER BY id) and non-key-order (ORDER BY pad) skip 100/v for unreturned rows.
	for _, sql := range []string{
		"SELECT id, 100 / v FROM t ORDER BY id",
		"SELECT id, 100 / v FROM t ORDER BY pad",
	} {
		p, fp := compilePaginated(t, tbl, sql, nil)
		acct1 := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
		res1, err := ExecutePage(tx, acct1, p, nil, &pageTestLeader{}, PageRequest{Size: 2, Fingerprint: fp})
		if err != nil {
			t.Fatalf("%s page 1 failed: %v", sql, err)
		}
		if len(res1.Rows) != 2 || res1.Rows[0][0].AsInt64() != 1 || res1.Rows[1][0].AsInt64() != 2 {
			t.Fatalf("%s page 1 rows = %v, want ids 1, 2", sql, res1.Rows)
		}
		// Page 2 includes id=3 (v=0) and must fail with DIVISION_BY_ZERO.
		acct2 := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
		_, err = ExecutePage(tx, acct2, p, nil, &pageTestLeader{}, PageRequest{Size: 2, Token: res1.NextPageToken, Fingerprint: fp})
		var e *dberr.Error
		if !errors.As(err, &e) || e.Reason() != reasons.DivisionByZero {
			t.Fatalf("%s page 2 err = %v, want DIVISION_BY_ZERO", sql, err)
		}
	}

	// Volatile expression uuidv7() shared between SELECT and ORDER BY evaluates once.
	volSQL := "SELECT id, uuidv7() AS u FROM t ORDER BY u"
	pVol, fpVol := compilePaginated(t, tbl, volSQL, nil)
	acctVol := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	resVol, err := ExecutePage(tx, acctVol, pVol, nil, &pageTestLeader{}, PageRequest{Size: 3, Fingerprint: fpVol})
	if err != nil {
		t.Fatalf("volatile ORDER BY failed: %v", err)
	}
	if len(resVol.Rows) != 3 {
		t.Fatalf("got %d rows, want 3", len(resVol.Rows))
	}
	// Ascending UUIDs should match 1, 2, 3 (since pageTestLeader increments seq from 1..5).
	for i := 0; i < len(resVol.Rows)-1; i++ {
		if types.Compare(resVol.Rows[i][1], resVol.Rows[i+1][1]) >= 0 {
			t.Errorf("volatile UUIDs not strictly ordered: %v >= %v", resVol.Rows[i][1], resVol.Rows[i+1][1])
		}
	}
}

func TestPrevPageReversalAccountingNoDoubleCount(t *testing.T) {
	tbl := makePageTestTable(t)
	atbl := codec.Prepare(catalog.TableRef{Def: tbl, Name: "public.t"})
	tx := newPageTestTxn(oneTable{t: tbl})
	acctSetup := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()

	// Insert 6 rows of 14 MiB each.
	// Going prev from id=4 reverses 3 rows = 42 MiB:
	// - Must SUCCEED in ExecutePage (42 MiB <= 64 MiB; no 84 MiB double-count!).
	// - Going prev from id=6 with size 5 reverses 5 rows = 70 MiB > 64 MiB: must FAIL with SIZE_LIMIT_EXCEEDED.
	big := strings.Repeat("a", 14<<20)
	for i := int64(1); i <= 6; i++ {
		row, err := codec.Encode(atbl, []types.Value{
			types.Int64Value(i),
			types.Int64Value(i),
			types.StringValue(big),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(tx, acctSetup, &atbl, "VALUES", rowwrite.Change{New: checkedRow(t, atbl, row.Values)}); err != nil {
			t.Fatal(err)
		}
	}

	sql := "SELECT id, pad FROM t ORDER BY id"
	p, fp := compilePaginated(t, tbl, sql, nil)

	// Token pointing before id=4 (prev_page_token): reverses rows 3, 2, 1 (42 MiB).
	tok3 := encodePageToken(true, false, fp, []types.Value{types.Int64Value(4)})
	acctOK := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	resOK, err := ExecutePage(tx, acctOK, p, nil, &pageTestLeader{}, PageRequest{Size: 3, Token: tok3, Fingerprint: fp})
	if err != nil {
		t.Fatalf("ExecutePage prev 42 MiB failed (possible double-count): %v", err)
	}
	if len(resOK.Rows) != 3 || resOK.Rows[0][0].AsInt64() != 1 || resOK.Rows[2][0].AsInt64() != 3 {
		t.Fatalf("prev 42 MiB rows = [%d..%d], want [1..3]", resOK.Rows[0][0].AsInt64(), resOK.Rows[len(resOK.Rows)-1][0].AsInt64())
	}

	// Token pointing before id=6 with size 5 on 14 MiB rows hits the 64 MiB scan cutoff at 4 rows (56 MiB).
	tok5 := encodePageToken(true, false, fp, []types.Value{types.Int64Value(6)})
	acctCut := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	resCut, err := ExecutePage(tx, acctCut, p, nil, &pageTestLeader{}, PageRequest{Size: 5, Token: tok5, Fingerprint: fp})
	if err != nil {
		t.Fatalf("ExecutePage prev cutoff failed: %v", err)
	}
	if len(resCut.Rows) != 4 || resCut.PrevPageToken == "" {
		t.Fatalf("prev cutoff returned %d rows and prev=%q, want 4 rows and non-empty prev", len(resCut.Rows), resCut.PrevPageToken)
	}

	// Now test prev_page_token exceeding 64 MiB statement_memory during reversal
	// (35 MiB scanned < 64 MiB scan cutoff, but projected pad || pad is 70 MiB > 64 MiB).
	tbl2 := makePageTestTable(t)
	atbl2 := codec.Prepare(catalog.TableRef{Def: tbl2, Name: "public.t"})
	tx2 := newPageTestTxn(oneTable{t: tbl2})
	half := strings.Repeat("b", 7<<20)
	for i := int64(1); i <= 6; i++ {
		row, err := codec.Encode(atbl2, []types.Value{
			types.Int64Value(i),
			types.Int64Value(i),
			types.StringValue(half),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(tx2, acctSetup, &atbl2, "VALUES", rowwrite.Change{New: checkedRow(t, atbl2, row.Values)}); err != nil {
			t.Fatal(err)
		}
	}
	sqlExpand := "SELECT id, pad || pad FROM t ORDER BY id"
	pExp, fpExp := compilePaginated(t, tbl2, sqlExpand, nil)
	tokExp := encodePageToken(true, false, fpExp, []types.Value{types.Int64Value(6)})

	acctFailExec := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	_, err = ExecutePage(tx2, acctFailExec, pExp, nil, &pageTestLeader{}, PageRequest{Size: 5, Token: tokExp, Fingerprint: fpExp})
	var e *dberr.Error
	if !errors.As(err, &e) || e.Reason() != reasons.SizeLimitExceeded || !strings.Contains(e.Error(), "working memory") {
		t.Fatalf("ExecutePage prev 70 MiB err = %v, want SIZE_LIMIT_EXCEEDED(statement_memory)", err)
	}

	acctFailStream := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	_, err = StreamPage(Transactional(tx2), acctFailStream, pExp, nil, &pageTestLeader{}, PageRequest{Size: 5, Token: tokExp, Fingerprint: fpExp}, &pageStreamSink{})
	if !errors.As(err, &e) || e.Reason() != reasons.SizeLimitExceeded || !strings.Contains(e.Error(), "working memory") {
		t.Fatalf("StreamPage prev 70 MiB err = %v, want SIZE_LIMIT_EXCEEDED(statement_memory)", err)
	}
}

// TestKeyOrderPaginationAdvancesPastStaleIndexEntries verifies that key-order
// pagination over both bitmap indexes and unique constraints advances its
// cursor using the scanned index key position rather than the base row's
// column value, so a stale index entry pointing to a row whose column moved
// behind the cursor cannot cause an infinite pagination loop.
func TestKeyOrderPaginationAdvancesPastStaleIndexEntries(t *testing.T) {
	makeIndexedTable := func(t *testing.T) *catalog.Table {
		t.Helper()
		tbl := catalog.NewTable(11)
		for _, c := range []catalog.Column{
			{Name: "id", Type: types.Of(types.Int64)},
			{Name: "c", Type: types.Of(types.Int64)},
			{Name: "u", Type: types.Of(types.Int64)},
		} {
			if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
				t.Fatal(err)
			}
		}
		if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
			t.Fatal(err)
		}
		if _, err := tbl.AddIndex(2); err != nil {
			t.Fatal(err)
		}
		if _, err := tbl.AddUnique("t_u_key", []catalog.ColumnID{3}); err != nil {
			t.Fatal(err)
		}
		return tbl
	}

	// Build a table where row id=1 initially had c=oldC, u=oldU and was updated
	// to c=newC, u=newU while keeping the old bitmap chunk and unique entry.
	setupStale := func(t *testing.T, oldC, newC, oldU, newU int64) (*catalog.Table, *pageTestTxn) {
		t.Helper()
		tbl := makeIndexedTable(t)
		atbl := codec.Prepare(catalog.TableRef{Def: tbl, Name: "public.t"})
		tx := newPageTestTxn(oneTable{t: tbl})
		acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
		insert := func(id, c, u int64) codec.Row {
			row, err := codec.Encode(atbl, []types.Value{types.Int64Value(id), types.Int64Value(c), types.Int64Value(u)})
			if err != nil {
				t.Fatal(err)
			}
			if err := rowwrite.Apply(tx, acct, &atbl, "VALUES", rowwrite.Change{New: checkedRow(t, atbl, row.Values)}); err != nil {
				t.Fatal(err)
			}
			return row
		}
		insert(0, 0, 0)
		oldRow := insert(1, oldC, oldU)
		insert(2, 30, 30)

		// Snapshot keys written for row 1 before updating it.
		snapshot := make(map[string][]byte, len(tx.keys))
		for k, v := range tx.keys {
			snapshot[k] = bytes.Clone(v)
		}

		// Re-fetch oldRow with its assigned rowID for update.
		var cur codec.KVRow
		var src catalog.ReadSource
		if err := access.ScanKV(source.TransactionalScan(tx, tx), acct, atbl, access.Range{}, codec.Every(), src, func(r codec.KVRow, _ int) (bool, error) {
			if r.Values()[0].AsInt64() == 1 {
				cur = r
				return false, nil
			}
			return true, nil
		}); err != nil {
			t.Fatal(err)
		}
		_ = oldRow
		newRow, err := codec.Encode(atbl, []types.Value{types.Int64Value(1), types.Int64Value(newC), types.Int64Value(newU)})
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(tx, acct, &atbl, "UPDATE", rowwrite.Change{Old: opt.Some(cur), New: checkedRow(t, atbl, newRow.Values)}); err != nil {
			t.Fatal(err)
		}

		// Restore any index/unique keys removed by the update to simulate a stale entry.
		for k, v := range snapshot {
			if _, exists := tx.keys[k]; !exists {
				tx.keys[k] = v
			}
		}
		return tbl, tx
	}

	t.Run("bitmap_forward", func(t *testing.T) {
		tbl, tx := setupStale(t, 20, 5, 20, 5)
		p, fp := compilePaginated(t, tbl, "SELECT id, c FROM t ORDER BY c ASC", nil)
		seen := map[string]bool{}
		tok := ""
		pages := 0
		for {
			pages++
			if pages > 10 {
				t.Fatalf("bitmap forward pagination did not terminate after %d pages (last token %q)", pages, tok)
			}
			acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
			res, err := ExecutePage(tx, acct, p, nil, &pageTestLeader{}, PageRequest{Size: 1, Token: tok, Fingerprint: fp})
			if err != nil {
				t.Fatalf("page %d: %v", pages, err)
			}
			if res.NextPageToken == "" {
				break
			}
			if seen[res.NextPageToken] {
				t.Fatalf("page %d repeated next_page_token %q", pages, res.NextPageToken)
			}
			seen[res.NextPageToken] = true
			tok = res.NextPageToken
		}
	})

	t.Run("bitmap_reverse", func(t *testing.T) {
		tbl, tx := setupStale(t, 5, 20, 5, 20)
		p, fp := compilePaginated(t, tbl, "SELECT id, c FROM t ORDER BY c ASC", nil)
		// Start just past c=30, id=2 and paginate backwards with prev_page_token.
		tok := encodePageToken(true, false, fp, []types.Value{types.Int64Value(31), types.Int64Value(0)})
		seen := map[string]bool{tok: true}
		pages := 0
		for {
			pages++
			if pages > 10 {
				t.Fatalf("bitmap reverse pagination did not terminate after %d pages (last token %q)", pages, tok)
			}
			acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
			res, err := ExecutePage(tx, acct, p, nil, &pageTestLeader{}, PageRequest{Size: 1, Token: tok, Fingerprint: fp})
			if err != nil {
				t.Fatalf("page %d: %v", pages, err)
			}
			if res.PrevPageToken == "" {
				break
			}
			if seen[res.PrevPageToken] {
				t.Fatalf("page %d repeated prev_page_token %q", pages, res.PrevPageToken)
			}
			seen[res.PrevPageToken] = true
			tok = res.PrevPageToken
		}
	})

	t.Run("unique_forward", func(t *testing.T) {
		tbl, tx := setupStale(t, 20, 5, 20, 5)
		p, fp := compilePaginated(t, tbl, "SELECT id, u FROM t WHERE u >= 0 ORDER BY u ASC", nil)
		if p.(*plan.Select).Page.KeyOrder != plan.ForwardKeyOrder || p.(*plan.Select).Page.Scan.Range.Key.Kind() != catalog.UniqueKeyKind {
			t.Fatalf("expected forward UniqueKey key-order page plan, got %+v", p.(*plan.Select).Page)
		}
		seen := map[string]bool{}
		tok := ""
		pages := 0
		for {
			pages++
			if pages > 10 {
				t.Fatalf("unique forward pagination did not terminate after %d pages (last token %q)", pages, tok)
			}
			acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
			res, err := ExecutePage(tx, acct, p, nil, &pageTestLeader{}, PageRequest{Size: 1, Token: tok, Fingerprint: fp})
			if err != nil {
				t.Fatalf("page %d: %v", pages, err)
			}
			if res.NextPageToken == "" {
				break
			}
			if seen[res.NextPageToken] {
				t.Fatalf("page %d repeated next_page_token %q", pages, res.NextPageToken)
			}
			seen[res.NextPageToken] = true
			tok = res.NextPageToken
		}
	})

	t.Run("bitmap_cutoff", func(t *testing.T) {
		tbl, tx := setupStale(t, 20, 5, 20, 5)
		p, fp := compilePaginated(t, tbl, "SELECT id, c FROM t WHERE id != 1 ORDER BY c ASC", nil)
		seen := map[string]bool{}
		tok := ""
		pages := 0
		for {
			pages++
			if pages > 10 {
				t.Fatalf("bitmap cutoff pagination did not terminate after %d pages (last token %q)", pages, tok)
			}
			acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
			res, err := ExecutePage(tx, acct, p, nil, &pageTestLeader{}, PageRequest{Size: 2, Token: tok, Fingerprint: fp, ScanLimit: pageScanLimit(t, 1)})
			if err != nil {
				t.Fatalf("page %d: %v", pages, err)
			}
			if res.NextPageToken == "" {
				break
			}
			if seen[res.NextPageToken] {
				t.Fatalf("page %d repeated next_page_token %q", pages, res.NextPageToken)
			}
			seen[res.NextPageToken] = true
			tok = res.NextPageToken
		}
	})
}

// pageScanLimit returns an access.PageScanLimit for tests, mapping n <= 0 to
// DefaultPageScanLimit and validating positive byte cutoffs.
func pageScanLimit(t testing.TB, n int64) access.PageScanLimit {
	t.Helper()
	if n <= 0 {
		return access.DefaultPageScanLimit()
	}
	limit, err := access.BytesPageScanLimit(n)
	if err != nil {
		t.Fatalf("BytesPageScanLimit(%d): %v", n, err)
	}
	return limit
}

// paramSlots returns the named parameters of a request that sends the
// values vs as $p1, $p2, and so on: NULL for a NULL value.
func paramSlots(vs []types.Value) map[string]bind.ParamSlot {
	m := make(map[string]bind.ParamSlot, len(vs))
	for i, v := range vs {
		slot := bind.ParamSlot{State: bind.ParamValue, Value: v}
		if v.IsNull() {
			slot.State = bind.ParamNull
		}
		m["p"+strconv.Itoa(i+1)] = slot
	}
	return m
}

func (*pageTestTxn) RecordReadReverseBitmap(catalog.ReadSource, ids.ObjectID, ids.IndexID, keyspace.Tenant, *bitmap.RoaringBitmap) error {
	return nil
}

// streamQuery runs the query p without a page, as StreamPage does.
func streamQuery(tx Txn, acct *account.Statement, p plan.Plan, params *bind.ParamValues, lead Leader, out Rows) error {
	_, err := StreamPage(Transactional(tx), acct, p, params, lead, PageRequest{}, out)
	return err
}

func TestPageTokensLastOrderValueOptionality(t *testing.T) {
	tbl := makePageTestTable(t)
	p, fp := compilePaginated(t, tbl, "SELECT id, v FROM t ORDER BY v ASC", nil)
	pp := p.(*plan.Select).Page
	withVal, err := pageTokens(pp, false, opt.None[decodedPageToken](), PageRequest{Size: 1, Fingerprint: fp}, &bind.Env{}, 0, nil, nil, pageEnd{
		more:           true,
		cutOff:         true,
		lastOrderValue: opt.Some(types.Int64Value(42)),
	})
	if err != nil {
		t.Fatal(err)
	}
	if withVal.Next == "" {
		t.Fatal("expected skip token when lastOrderValue is present")
	}
	withoutVal, err := pageTokens(pp, false, opt.None[decodedPageToken](), PageRequest{Size: 1, Fingerprint: fp}, &bind.Env{}, 0, nil, nil, pageEnd{
		more:           true,
		cutOff:         true,
		lastOrderValue: opt.None[types.Value](),
	})
	if err != nil {
		t.Fatal(err)
	}
	if withoutVal.Next != "" {
		t.Fatalf("expected empty token when lastOrderValue is absent, got %q", withoutVal.Next)
	}
}
