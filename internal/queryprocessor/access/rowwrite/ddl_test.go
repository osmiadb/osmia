package rowwrite

import (
	"bytes"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

func TestTheSpansOfATableBeginWithTheTagOfTheirKindAndTheTableID(t *testing.T) {
	row, err := composite(t, 9).RowKey([]types.Value{types.StringValue("a"), types.BoolValue(true), types.Int64Value(1)})
	if err != nil {
		t.Fatalf("RowKey: %v", err)
	}
	if got, found := keys.KindOf(row); !found || got != keys.TableRow {
		t.Errorf("the key of a row %x is a key of the kind %q, want %q", row, got.Name(), keys.TableRow.Name())
	}
	for i, kind := range []keys.Kind{keys.TableRow, keys.IndexEntry, keys.UniqueEntry, keys.RowIdMap, keys.RowCell, keys.AutoIncrement, keys.RowIdCounter} {
		s := catalog.TableSpans(9)[i]
		if got, id, ok := keyspace.GroupID(s.Start); !ok || got != kind || id != 9 {
			t.Errorf("the span %d of the table 9 starts at %x, of the kind %q and the ID %d, want %q and 9", i, s.Start, got.Name(), id, kind.Name())
		}
	}
}

func TestTheSpansOfATableHoldOnlyTheKeysOfThatTable(t *testing.T) {
	tables := []catalog.ObjectID{catalog.PublicID, 2, 0xf7, 0xf8, 0xff, 0x100, 0x101, 1 << 32, math.MaxUint64}
	for _, b := range tables {
		tbl := composite(t, b)
		// One key of each kind of the spans of a table, in their order. The
		// bytes after the start of the keys of an index, a constraint, or a
		// column stand for the values of an entry.
		var tableKeys [7][][]byte
		for _, pk := range [][]types.Value{
			{types.StringValue(""), types.BoolValue(false), types.Int64Value(math.MinInt64)},
			{types.StringValue("\x00"), types.BoolValue(true), types.Int64Value(0)},
			{types.StringValue("zz"), types.BoolValue(true), types.Int64Value(math.MaxInt64)},
		} {
			key, err := tbl.RowKey(pk)
			if err != nil {
				t.Fatalf("RowKey: %v", err)
			}
			tableKeys[0] = append(tableKeys[0], key)
		}
		for _, sub := range []uint64{1, 0xff} {
			index, err := tablekey.IndexEntryPrefix(b, ids.IndexID(sub), keyspace.NoTenant())
			if err != nil {
				t.Fatalf("IndexEntryPrefix: %v", err)
			}
			unique, err := tablekey.UniqueEntryPrefix(b, ids.ConstraintID(sub), keyspace.NoTenant())
			if err != nil {
				t.Fatalf("UniqueEntryPrefix: %v", err)
			}
			rowIDMap, err := tablekey.RowIdMapKey(b, keyspace.NoTenant(), ids.RowID(sub))
			if err != nil {
				t.Fatalf("RowIdMapKey: %v", err)
			}
			rowCell, err := tablekey.RowCellPrefix(b, keyspace.NoTenant())
			if err != nil {
				t.Fatalf("RowCellPrefix: %v", err)
			}
			counter, err := tablekey.AutoIncrementKey(b, ids.ColumnID(sub), keyspace.NoTenant())
			if err != nil {
				t.Fatalf("AutoIncrementKey: %v", err)
			}
			tableKeys[1] = append(tableKeys[1], append(index, 'v', 0, 1))
			tableKeys[2] = append(tableKeys[2], append(unique, 'v', 0, 1))
			tableKeys[3] = append(tableKeys[3], rowIDMap)
			tableKeys[4] = append(tableKeys[4], append(rowCell, 0, 0, 0, byte(sub)))
			tableKeys[5] = append(tableKeys[5], counter)
		}
		rowIDCounter, err := tablekey.RowIdCounterKey(b, keyspace.NoTenant())
		if err != nil {
			t.Fatalf("RowIdCounterKey: %v", err)
		}
		tableKeys[6] = append(tableKeys[6], rowIDCounter)
		for _, a := range tables {
			spans := catalog.TableSpans(a)
			if len(spans) != 7 {
				t.Fatalf("TableSpans(%d) has %d spans, want 7", a, len(spans))
			}
			if got := catalog.RowSpan(a); !bytes.Equal(got.Start, spans[0].Start) || !bytes.Equal(got.End, spans[0].End) {
				t.Errorf("RowSpan(%d) = [%x, %x), and the span of the rows of TableSpans is [%x, %x)", a, got.Start, got.End, spans[0].Start, spans[0].End)
			}
			for i, s := range spans {
				for j, ks := range tableKeys {
					for _, key := range ks {
						if got, want := s.Contains(key), a == b && i == j; got != want {
							t.Errorf("the span %d of the table %d holds the key %x of the kind %d of the table %d: %v, want %v", i, a, key, j, b, got, want)
						}
					}
				}
				for _, key := range [][]byte{catalog.DescriptorKey(b), catalog.NameKey(b, ""), catalog.IDCounterKey()} {
					if s.Contains(key) {
						t.Errorf("the span %d of the table %d holds the catalog key %x", i, a, key)
					}
				}
			}
		}
	}
}

// PURGE TENANT builds, in a catalog, the span of the idempotency keys of its
// tenant, and the span of the rows of its tenant in each table with a tenant
// column, also with an INT64 tenant column. Each span holds the keys of its
// tenant, and no key of another tenant, also one whose tenant ID begins with
// it, and no key of a table without a tenant column.
func TestPurgeTenantBuildsTheSpansOfItsTenantInEachTableWithATenantColumn(t *testing.T) {
	str := tenanted(t, 9, types.String, false)
	num := tenanted(t, 10, types.Int64, true)
	plain := accounts(t, 11)
	spans, err := PurgeTenant(tenantID(t, "7")).Build([]*catalog.Table{str.Def, num.Def, plain.Def})
	if err != nil {
		t.Fatal(err)
	}
	if len(spans) != 13 {
		t.Fatalf("PURGE TENANT built %d spans, want 13: the idempotency keys, tenant_stats, tenant_job (0x28), active_dml_job (0x2a), job_data (0x2b), plus table_row, row_id_map, row_cell (0x2c), and row_id_counter for each of the two tenanted tables", len(spans))
	}
	scope := keyspace.ForTenant(typestest.TenantTypeID, "7").Scope()
	wantPrefix := []struct {
		name string
		fn   func(keyspace.Scope) (keyspace.Span, error)
	}{
		{"idempotency keys", keyspace.IdempotencyKeySpan},
		{"tenant_stats", keyspace.TenantStatsSpan},
		{"tenant_job (0x28)", keyspace.TenantJobSpan},
		{"active_dml_job (0x2a)", keyspace.ActiveDmlJobSpan},
		{"job_data (0x2b)", keyspace.JobDataSpan},
	}
	for i, wp := range wantPrefix {
		want, err := wp.fn(scope)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(spans[i].Start, want.Start) || !bytes.Equal(spans[i].End, want.End) {
			t.Errorf("span[%d] is [%x, %x), want %s [%x, %x)", i, spans[i].Start, spans[i].End, wp.name, want.Start, want.End)
		}
	}
	holds := func(key []byte) bool {
		return slices.ContainsFunc(spans, func(s keyspace.Span) bool { return s.Contains(key) })
	}
	for _, c := range []struct {
		name string
		tbl  codec.Table
		row  []types.Value
		want bool
	}{
		{"a STRING row of the tenant", str, []types.Value{types.StringValue("7"), types.Int64Value(1), types.Null()}, true},
		{"a STRING row of a tenant that begins with it", str, []types.Value{types.StringValue("70"), types.Int64Value(1), types.Null()}, false},
		{"an INT64 row of the tenant", num, []types.Value{types.Int64Value(7), types.Int64Value(1), types.Null()}, true},
		{"an INT64 row of another tenant", num, []types.Value{types.Int64Value(70), types.Int64Value(1), types.Null()}, false},
		{"a row of a table without a tenant column", plain, []types.Value{types.Int64Value(7), types.StringValue("7"), types.Int64Value(0), types.BoolValue(true), types.Null()}, false},
	} {
		key, _, err := c.tbl.EncodeRow(c.row)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if got := holds(key); got != c.want {
			t.Errorf("the spans of PURGE TENANT hold %s: %v, want %v", c.name, got, c.want)
		}
	}
	if _, err := PurgeTenant(tenantID(t, "7")).Build(nil); err != nil {
		t.Errorf("PURGE TENANT in a catalog with no table: %v", err)
	}
}

type otherRanges struct{}

func (otherRanges) Build([]*catalog.Table) ([]keyspace.Span, error) { return nil, nil }
func (otherRanges) Equal(txn.Ranges) bool                           { return false }

func TestPurgeTenantEqual(t *testing.T) {
	id := tenantID(t, "t1")
	otherID := tenantID(t, "t2")
	otherTypeID, err := tenant.Parse(typestest.TenantTypeID+1, "t1", "the tenant ID")
	if err != nil {
		t.Fatalf("parse the tenant ID %q for another tenant type: %v", "t1", err)
	}
	base := PurgeTenant(id)
	for _, tc := range []struct {
		name  string
		other txn.Ranges
		want  bool
	}{
		{"same tenant", PurgeTenant(id), true},
		{"different tenant ID", PurgeTenant(otherID), false},
		{"different tenant type with same ID", PurgeTenant(otherTypeID), false},
		{"nil Ranges", nil, false},
		{"another Ranges type", otherRanges{}, false},
	} {
		if got := base.Equal(tc.other); got != tc.want {
			t.Errorf("%s: Equal = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// rangeRecorder is a memTxn that records the ranges that it deletes.
type rangeRecorder struct {
	memTxn
	deleted []keyspace.Span
}

func (r *rangeRecorder) DeleteRange(lower []byte, upper opt.Val[[]byte]) error {
	end, _ := upper.Get()
	r.deleted = append(r.deleted, keyspace.Span{Start: lower, End: end})
	return nil
}

// TRUNCATE TABLE ... FOR TENANT and PURGE TENANT remove the entries of the
// indexes and of the unique constraints of the rows of their tenant, and no
// entry of another tenant. PURGE TENANT also removes the counters of the
// AUTO_INCREMENT columns of the tenant, and TRUNCATE keeps them.
func TestTheDeletesOfATenantHoldTheEntriesOfItsRows(t *testing.T) {
	r := rand.New(rand.NewPCG(seed, 9))
	tbl := docs(t, 9, true)
	tbl.Def.Columns[0].AutoIncrement = true
	m := &rangeRecorder{memTxn: memTxn{keys: map[string][]byte{}}}
	rows := map[int64][]types.Value{}
	for id := range int64(16) {
		rows[id] = docRowAmong(r, tbl, id, rows)
		if err := Apply(m, statement(t), &tbl, "the rows", Change{New: checked(t, tbl, rows[id])}); err != nil {
			t.Fatal(err)
		}
	}
	counters := map[string][]byte{}
	rowIDCounters := map[string][]byte{}
	rowIDMaps := map[string][]byte{}
	for _, tn := range []string{"t1", "t2"} {
		key, err := tablekey.AutoIncrementKey(9, 1, keyspace.ForTenant(typestest.TenantTypeID, tn))
		if err != nil {
			t.Fatal(err)
		}
		counters[tn] = key
		rc, err := tablekey.RowIdCounterKey(9, keyspace.ForTenant(typestest.TenantTypeID, tn))
		if err != nil {
			t.Fatal(err)
		}
		rowIDCounters[tn] = rc
		rm, err := tablekey.RowIdMapKey(9, keyspace.ForTenant(typestest.TenantTypeID, tn), 1)
		if err != nil {
			t.Fatal(err)
		}
		rowIDMaps[tn] = rm
	}
	if err := truncateTenant(m, tbl, tenantID(t, "t1")); err != nil {
		t.Fatal(err)
	}
	purge, err := PurgeTenant(tenantID(t, "t1")).Build([]*catalog.Table{tbl.Def})
	if err != nil {
		t.Fatal(err)
	}
	for name, spans := range map[string][]keyspace.Span{"TRUNCATE TABLE ... FOR TENANT": m.deleted, "PURGE TENANT": purge} {
		holds := func(key []byte) bool {
			return slices.ContainsFunc(spans, func(s keyspace.Span) bool { return s.Contains(key) })
		}
		entries := 0
		for _, k := range entryKeysIn(&m.memTxn, tbl) {
			_, _, kt, _, err := tablekey.DecodeIndexEntryPrefix([]byte(k), typestest.TenantTypeID)
			if err != nil {
				_, _, kt, _, err = tablekey.DecodeUniqueEntryPrefix([]byte(k), typestest.TenantTypeID)
			}
			if err != nil {
				t.Fatal(err)
			}
			id, _ := kt.ID()
			if got, want := holds([]byte(k)), id == "t1"; got != want {
				t.Errorf("the ranges of %s hold the entry %x of the tenant %s: %v, want %v", name, k, id, got, want)
			}
			entries++
		}
		if entries == 0 {
			t.Fatal("the rows have no entry")
		}
		if holds(counters["t2"]) {
			t.Errorf("the ranges of %s hold the counter of another tenant", name)
		}
		if got, want := holds(counters["t1"]), name == "PURGE TENANT"; got != want {
			t.Errorf("the ranges of %s hold the counter of the tenant: %v, want %v", name, got, want)
		}
		if holds(rowIDCounters["t2"]) {
			t.Errorf("the ranges of %s hold the row_id_counter of another tenant", name)
		}
		if got, want := holds(rowIDCounters["t1"]), name == "PURGE TENANT"; got != want {
			t.Errorf("the ranges of %s hold the row_id_counter of the tenant: %v, want %v", name, got, want)
		}
		if holds(rowIDMaps["t2"]) {
			t.Errorf("the ranges of %s hold the row_id_map of another tenant", name)
		}
		if !holds(rowIDMaps["t1"]) {
			t.Errorf("the ranges of %s do not hold the row_id_map of the tenant", name)
		}
	}
}
