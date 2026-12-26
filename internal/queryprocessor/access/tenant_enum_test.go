package access

import (
	"bytes"
	"fmt"
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	internalv1 "github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// tenantEnumTxn simulates a transaction snapshot with uncommitted puts, an
// optional overlapping DeleteRange, OCC read-range recording, and an optional
// shared cursor buffer that is poisoned upon return from LookupRange.
type tenantEnumTxn struct {
	snap           map[string][]byte
	writes         map[string][]byte
	ranged         bool
	poisonOnClose  bool
	recordedRanges [][2][]byte
	nextRowID      uint64
}

func newTenantEnumTxn() *tenantEnumTxn {
	return &tenantEnumTxn{
		snap:   map[string][]byte{},
		writes: map[string][]byte{},
	}
}

func (m *tenantEnumTxn) commitRow(t *testing.T, tbl codec.Table, tn string, id int64) {
	t.Helper()
	row := []types.Value{types.StringValue(tn), types.Int64Value(id), types.Null()}
	key, val, err := tbl.EncodeRow(row)
	if err != nil {
		t.Fatal(err)
	}
	m.nextRowID++
	val = codec.PrependRowID(val, ids.RowID(m.nextRowID))
	m.snap[string(key)] = val
	kt := keyspace.ForTenant(typestest.TenantTypeID, tn)
	ck, err := tablekey.RowIdCounterKey(tbl.Def.ID, kt)
	if err != nil {
		t.Fatal(err)
	}
	cv, err := proto.Marshal(&internalv1.RowIdCounter{HighestRowId: m.nextRowID})
	if err != nil {
		t.Fatal(err)
	}
	m.snap[string(ck)] = cv
}

func (m *tenantEnumTxn) stageRow(t *testing.T, tbl codec.Table, tn string, id int64) {
	t.Helper()
	row := []types.Value{types.StringValue(tn), types.Int64Value(id), types.Null()}
	key, val, err := tbl.EncodeRow(row)
	if err != nil {
		t.Fatal(err)
	}
	m.nextRowID++
	val = codec.PrependRowID(val, ids.RowID(m.nextRowID))
	m.writes[string(key)] = val
}

func (m *tenantEnumTxn) merged() map[string][]byte {
	out := make(map[string][]byte, len(m.snap)+len(m.writes))
	if !m.ranged {
		for k, v := range m.snap {
			out[k] = v
		}
	}
	for k, v := range m.writes {
		out[k] = v
	}
	return out
}

func (m *tenantEnumTxn) covers(key []byte) bool {
	return slices.ContainsFunc(m.recordedRanges, func(r [2][]byte) bool {
		return bytes.Compare(r[0], key) <= 0 && (r[1] == nil || bytes.Compare(key, r[1]) < 0)
	})
}

func (m *tenantEnumTxn) Get(_ catalog.ReadSource, key []byte) ([]byte, bool, error) {
	if err := m.RecordReadKey(nil, key); err != nil {
		return nil, false, err
	}
	return m.Lookup(key)
}

func (m *tenantEnumTxn) Lookup(key []byte) ([]byte, bool, error) {
	v, ok := m.merged()[string(key)]
	return v, ok, nil
}

func (m *tenantEnumTxn) Scan(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	if err := m.RecordReadRange(src, lower, upper); err != nil {
		return err
	}
	return m.LookupRange(lower, upper, fn)
}

func (m *tenantEnumTxn) ScanReverse(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	if err := m.RecordReadRange(src, lower, upper); err != nil {
		return err
	}
	return m.LookupRangeReverse(lower, upper, fn)
}

func (m *tenantEnumTxn) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	all := m.merged()
	var keys []string
	for k := range all {
		if bytes.Compare([]byte(k), lower) >= 0 && (upper == nil || bytes.Compare([]byte(k), upper) < 0) {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	var keyBuf, valBuf []byte
	if m.poisonOnClose {
		defer func() {
			for i := range keyBuf {
				keyBuf[i] = 0xFF
			}
			for i := range valBuf {
				valBuf[i] = 0xFF
			}
		}()
	}
	for _, k := range keys {
		key, val := []byte(k), all[k]
		if m.poisonOnClose {
			keyBuf = append(keyBuf[:0], k...)
			valBuf = append(valBuf[:0], val...)
			key, val = keyBuf, valBuf
		}
		if err := fn(key, val); err != nil {
			return err
		}
	}
	return nil
}

func (m *tenantEnumTxn) LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	all := m.merged()
	var keys []string
	for k := range all {
		if bytes.Compare([]byte(k), lower) >= 0 && (upper == nil || bytes.Compare([]byte(k), upper) < 0) {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	slices.Reverse(keys)
	for _, k := range keys {
		if err := fn([]byte(k), all[k]); err != nil {
			return err
		}
	}
	return nil
}

func (m *tenantEnumTxn) RecordReadRange(_ catalog.ReadSource, lower, upper []byte) error {
	m.recordedRanges = append(m.recordedRanges, [2][]byte{bytes.Clone(lower), bytes.Clone(upper)})
	return nil
}

func (m *tenantEnumTxn) RecordReadKey(catalog.ReadSource, []byte) error { return nil }
func (m *tenantEnumTxn) RecordReadReverseBitmap(catalog.ReadSource, ids.ObjectID, ids.IndexID, keyspace.Tenant, *bitmap.RoaringBitmap) error {
	return nil
}
func (*tenantEnumTxn) RemainingReadRecord() int64            { return 1 << 30 }
func (m *tenantEnumTxn) Cursor() (txn.ReadCursor, error)     { return rangeCursor{m}, nil }
func (*tenantEnumTxn) Columnar() (txn.Columnar, bool, error) { return nil, false, nil }

func (m *tenantEnumTxn) Written(lower []byte, upper opt.Val[[]byte], fn func(key []byte, deleted bool) error) (bool, error) {
	if m.ranged {
		return true, nil
	}
	hi, hasHi := upper.Get()
	var keys []string
	for k := range m.writes {
		if bytes.Compare([]byte(k), lower) >= 0 && (!hasHi || bytes.Compare([]byte(k), hi) < 0) {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	for _, k := range keys {
		if err := fn([]byte(k), false); err != nil {
			return false, err
		}
	}
	return false, nil
}

func sortedTenantIDs(t *testing.T, tbl codec.Table, names ...string) []string {
	t.Helper()
	type item struct {
		name   string
		prefix []byte
	}
	items := make([]item, len(names))
	for i, name := range names {
		p, err := tablekey.TableRowPrefix(tbl.Def.ID, keyspace.ForTenant(typestest.TenantTypeID, name))
		if err != nil {
			t.Fatal(err)
		}
		items[i] = item{name: name, prefix: p}
	}
	slices.SortFunc(items, func(a, b item) int { return bytes.Compare(a.prefix, b.prefix) })
	out := make([]string, len(items))
	for i, it := range items {
		out[i] = it.name
	}
	return out
}

func scanKeptNames(t *testing.T, tx *tenantEnumTxn, tbl codec.Table, keep func(tenant.Key) (bool, error), stopAfter int) []string {
	t.Helper()
	var got []string
	rng := Range{
		Key:     catalog.PKKey(),
		Tenants: Tenants{Keep: keep},
	}
	err := Scan(source.TransactionalScan(tx, tx), account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement(), tbl, rng, nil, codec.Every(), nil, func(row codec.Row, _ int) (bool, error) {
		got = append(got, row.Values[0].AsString())
		if stopAfter > 0 && len(got) == stopAfter {
			return false, nil
		}
		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// Regression 1: intra-transaction new tenants without committed row ID counters
// must be visible in CROSS TENANT EXCLUDING FENCED KV scans (both normal and
// overlapping DeleteRange paths).
func TestTenantEnumeratorIncludesIntraTxNewTenant(t *testing.T) {
	tbl := tenanted(t, 31, types.String, false)
	ordered := sortedTenantIDs(t, tbl, "t0", "t1", "t2", "t3", "t4")
	committedFirst, newMiddle, committedSkipped, newLast := ordered[0], ordered[1], ordered[2], ordered[4]

	m := newTenantEnumTxn()
	m.commitRow(t, tbl, committedFirst, 1)
	m.commitRow(t, tbl, committedSkipped, 1)
	m.stageRow(t, tbl, committedFirst, 2)
	m.stageRow(t, tbl, newMiddle, 1)
	m.stageRow(t, tbl, newLast, 1)

	keep := func(id tenant.Key) (bool, error) {
		raw, _ := id.Get()
		return raw != committedSkipped, nil
	}
	want := []string{committedFirst, committedFirst, newMiddle, newLast}
	if got := scanKeptNames(t, m, tbl, keep, 0); !slices.Equal(got, want) {
		t.Fatalf("got tenants %v, want %v", got, want)
	}

	// Overlapping DeleteRange fallback: committed rows gone, staged new tenant visible.
	m.ranged = true
	m.writes = map[string][]byte{}
	m.stageRow(t, tbl, ordered[3], 1)
	m.recordedRanges = nil
	if got := scanKeptNames(t, m, tbl, keep, 0); !slices.Equal(got, []string{ordered[3]}) {
		t.Fatalf("after DeleteRange got tenants %v, want [%s]", got, ordered[3])
	}
}

// Regression 2: OCC read ranges for CROSS TENANT KV scans must cover TableRow
// gaps (so a concurrent insert of a new tenant conflicts) rather than
// RowIdCounterSpan, leave skipped tenants unrecorded, and omit gaps past an
// early stop.
func TestTenantEnumeratorRecordsTableRowGapOCCSpans(t *testing.T) {
	tbl := tenanted(t, 32, types.String, false)
	ordered := sortedTenantIDs(t, tbl, "a", "b", "c", "d", "e")
	before, kept, between, skipped, after := ordered[0], ordered[1], ordered[2], ordered[3], ordered[4]

	rowKey := func(tn string, id int64) []byte {
		k, _, err := tbl.EncodeRow([]types.Value{types.StringValue(tn), types.Int64Value(id), types.Null()})
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	counters, err := tablekey.RowIdCounterSpan(tbl.Def.ID, keyspace.AllTenants())
	if err != nil {
		t.Fatal(err)
	}

	m := newTenantEnumTxn()
	m.commitRow(t, tbl, kept, 1)
	m.commitRow(t, tbl, kept, 2)
	m.commitRow(t, tbl, skipped, 1)

	keep := func(id tenant.Key) (bool, error) {
		raw, _ := id.Get()
		return raw != skipped, nil
	}
	if got := scanKeptNames(t, m, tbl, keep, 0); !slices.Equal(got, []string{kept, kept}) {
		t.Fatalf("got %v, want [%s %s]", got, kept, kept)
	}
	for _, r := range m.recordedRanges {
		if bytes.Compare(r[0], counters.End) < 0 && (r[1] == nil || bytes.Compare(counters.Start, r[1]) < 0) {
			t.Fatalf("recorded unexpected RowIdCounterSpan overlap: [%x, %x)", r[0], r[1])
		}
	}
	for label, tn := range map[string]string{"before": before, "kept": kept, "between": between, "after": after} {
		if !m.covers(rowKey(tn, 1)) {
			t.Errorf("OCC ranges %x do not cover %s tenant %q", m.recordedRanges, label, tn)
		}
	}
	if m.covers(rowKey(skipped, 99)) {
		t.Errorf("OCC ranges %x must not cover skipped tenant %q", m.recordedRanges, skipped)
	}

	// Early stop inside kept tenant must clip kept's span and omit gaps after it.
	m.recordedRanges = nil
	if got := scanKeptNames(t, m, tbl, keep, 1); !slices.Equal(got, []string{kept}) {
		t.Fatalf("early stop got %v, want [%s]", got, kept)
	}
	if !m.covers(rowKey(before, 1)) || !m.covers(rowKey(kept, 1)) {
		t.Errorf("early stop OCC ranges %x missing prefix before or at stopped row", m.recordedRanges)
	}
	if m.covers(rowKey(kept, 2)) || m.covers(rowKey(between, 1)) || m.covers(rowKey(after, 1)) {
		t.Errorf("early stop OCC ranges %x leaked past stopped row", m.recordedRanges)
	}
}

const tenantBatch = 128

// Regression 3: multi-batch enumeration must clone batch boundary keys before
// LookupRange returns and reuses/poisons its cursor backing buffer.
func TestTenantEnumeratorClonesBatchBoundaryKeysAcrossBufferReuse(t *testing.T) {
	tbl := tenanted(t, 33, types.String, false)
	for _, total := range []int{tenantBatch, 2*tenantBatch + 5} {
		m := newTenantEnumTxn()
		m.poisonOnClose = true
		names := make([]string, total)
		for i := range total {
			names[i] = fmt.Sprintf("t%04d", i)
			m.commitRow(t, tbl, names[i], 1)
		}
		want := sortedTenantIDs(t, tbl, names...)
		keepAll := func(tenant.Key) (bool, error) { return true, nil }
		got := scanKeptNames(t, m, tbl, keepAll, 0)
		if !slices.Equal(got, want) {
			t.Fatalf("total=%d: got %d tenants (first mismatch at %d), want %d", total, len(got), firstDiff(got, want), len(want))
		}
	}
}

func firstDiff(a, b []string) int {
	for i := range min(len(a), len(b)) {
		if a[i] != b[i] {
			return i
		}
	}
	return min(len(a), len(b))
}
