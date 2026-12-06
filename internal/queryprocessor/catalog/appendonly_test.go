package catalog

import (
	"reflect"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// day is one day in microseconds.
const day = AppendOnlyTTLMinMicros

// orderFacts returns an Append-Only table with the ID id, with a tenant
// column, a TIME INDEX, indexes, a CHECK constraint, a generated column, and
// a TTL of 180 days:
//
//	tenant STRING (1), at TIMESTAMP (2) DEFAULT NOW(), order_id UUID (3),
//	amount Nullable(DECIMAL(12, 2)) (4), plan STRING (5) AS (lower(...)),
//	tags Array(STRING) (6), TENANT KEY (tenant), TIME INDEX (at),
//	INDEX (order_id) (1), INDEX (plan) (2), CHECK (amount >= 0) (1)
func orderFacts(t testing.TB, id ObjectID) *Table {
	t.Helper()
	decimal, err := types.DecimalOf(12, 2)
	if err != nil {
		t.Fatal(err)
	}
	tags, err := types.ArrayOf(stringType)
	if err != nil {
		t.Fatal(err)
	}
	tbl := NewTable(id)
	tbl.AppendOnly = true
	for _, c := range []Column{
		{Name: "tenant", Type: stringType},
		{Name: "at", Type: types.Of(types.Timestamp)},
		{Name: "order_id", Type: types.Of(types.UUID)},
		{Name: "amount", Type: typestest.Nullable(decimal)},
		{Name: "plan", Type: stringType},
		{Name: "tags", Type: tags},
	} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatalf("AddColumn(%q): %v", c.Name, err)
		}
	}
	tbl.Columns[1].Default = &Expression{SQL: "NOW()"}
	tbl.Columns[4].Generated = &Expression{SQL: "lower(tenant)"}
	tbl.TenantColumn, tbl.TimeIndexColumn = 1, 2
	tbl.TTLInterval = interval(t, 180*day)
	mustAdd(t, func() error { _, err := tbl.AddIndex(3); return err })
	mustAdd(t, func() error { _, err := tbl.AddIndex(5); return err })
	mustAdd(t, func() error { _, err := tbl.AddCheck("_amount_check", Expression{SQL: "amount >= 0"}); return err })
	return tbl
}

func interval(t testing.TB, micros int64) timeval.Interval {
	t.Helper()
	i, ok := timeval.IntervalFromMicros(micros)
	if !ok {
		t.Fatalf("IntervalFromMicros(%d) is outside the range of INTERVAL", micros)
	}
	return i
}

// An Append-Only table decodes to its definition: with a tenant column or
// without, with a TTL or without, and with the shortest TTL.
func TestAnAppendOnlyTableDecodesToTheDefinitionThatWasEncoded(t *testing.T) {
	noTenant := orderFacts(t, 11)
	noTenant.TenantColumn = 0
	noTTL := orderFacts(t, 12)
	noTTL.TTLInterval = timeval.Interval{}
	shortest := orderFacts(t, 13)
	shortest.TTLInterval = interval(t, day)
	for _, tbl := range []*Table{orderFacts(t, 10), noTenant, noTTL, shortest} {
		value, err := EncodeDescriptor(tbl)
		if err != nil {
			t.Fatalf("EncodeDescriptor(%+v): %v", tbl, err)
		}
		got, err := DecodeDescriptor(tbl.ID, value)
		if err != nil {
			t.Fatalf("DecodeDescriptor of %+v: %v", tbl, err)
		}
		if !reflect.DeepEqual(got, tbl) {
			t.Errorf("DecodeDescriptor(EncodeDescriptor(%+v)) = %+v", tbl, got)
		}
	}
}

// invalidAppendOnly are changes to the table orderFacts that make a
// definition that a build cannot read and write.
var invalidAppendOnly = []struct {
	name   string
	change func(t testing.TB, tbl *Table)
	want   string
}{
	{"a primary key", func(t testing.TB, tbl *Table) {
		mustAdd(t, func() error { return tbl.SetPrimaryKey("pk", []ColumnID{3}) })
	}, "has a primary key"},
	{"a primary key of no column", func(_ testing.TB, tbl *Table) { tbl.PrimaryKey.Name = "pk" }, "has a primary key"},
	{"a unique constraint", func(t testing.TB, tbl *Table) {
		mustAdd(t, func() error { _, err := tbl.AddUnique("_order_id_key", []ColumnID{3}); return err })
	}, "has 1 unique constraints"},
	{"a link that points to it", func(_ testing.TB, tbl *Table) {
		tbl.IncomingLinks = []IncomingLink{{Table: 20, Column: 2, TableName: "public.other"}}
	}, "1 links that point to it"},
	{"a key of a REF column", func(_ testing.TB, tbl *Table) {
		tbl.MaxIndexID++
		tbl.RefKeys = []RefKey{{ID: tbl.MaxIndexID, Column: 3, KeyVersion: KeyVersion1}}
	}, "has 1 keys of REF columns"},
	{"a REF column", func(t testing.TB, tbl *Table) {
		mustAdd(t, func() error {
			_, err := tbl.AddColumn("customer", types.RefOf(types.RefTarget{ID: 20, Name: "public.customers"}, int64Type))
			return err
		})
	}, `has the REF column "customer"`},
	{"an AUTO_INCREMENT column", func(t testing.TB, tbl *Table) {
		mustAdd(t, func() error { _, err := tbl.AddColumn("n", int64Type); return err })
		tbl.Columns[len(tbl.Columns)-1].AutoIncrement = true
	}, `has the AUTO_INCREMENT column "n"`},
	{"no TIME INDEX", func(_ testing.TB, tbl *Table) { tbl.TimeIndexColumn = 0 }, "the TIME INDEX column ID 0, which is no column"},
	{"a TIME INDEX that is no column", func(_ testing.TB, tbl *Table) { tbl.TimeIndexColumn = 9 }, "the TIME INDEX column ID 9, which is no column"},
	{"a TIME INDEX of a UUID column", func(_ testing.TB, tbl *Table) { tbl.TimeIndexColumn = 3 }, "a TIME INDEX column is TIMESTAMP without NULL"},
	{"a TIME INDEX that allows NULL", func(_ testing.TB, tbl *Table) {
		tbl.Columns[1].Type = typestest.Nullable(tbl.Columns[1].Type)
	}, "a TIME INDEX column is TIMESTAMP without NULL"},
	{"a generated TIME INDEX", func(_ testing.TB, tbl *Table) {
		tbl.Columns[1].Default, tbl.Columns[1].Generated = nil, &Expression{SQL: "NOW()"}
	}, "is generated"},
	{"a TTL shorter than a day", func(t testing.TB, tbl *Table) { tbl.TTLInterval = interval(t, day-1) }, "shorter than the shortest TTL"},
	{"a negative TTL", func(t testing.TB, tbl *Table) { tbl.TTLInterval = interval(t, -day) }, "shorter than the shortest TTL"},
	{"an index with a key version", func(_ testing.TB, tbl *Table) { tbl.Indexes[0].KeyVersion = KeyVersion1 }, "the indexes of the table have the key version 0"},
	{"an index of the TIME INDEX column", func(_ testing.TB, tbl *Table) { tbl.Indexes[1].Column = 2 }, "which it does not take"},
	{"an index of an Array column", func(_ testing.TB, tbl *Table) { tbl.Indexes[1].Column = 6 }, "which it does not take"},
	{"an index of a BOOL column", func(t testing.TB, tbl *Table) {
		mustAdd(t, func() error { _, err := tbl.AddColumn("flag", boolType); return err })
		tbl.Indexes[1].Column = tbl.MaxColumnID
	}, "which it does not take"},
}

func TestTheCatalogRefusesAnAppendOnlyTableThatBreaksTheRules(t *testing.T) {
	for _, c := range invalidAppendOnly {
		tbl := orderFacts(t, 10)
		c.change(t, tbl)
		if _, err := EncodeDescriptor(tbl); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("EncodeDescriptor of %s: the error is %v, want one with %q", c.name, err, c.want)
		}
		value := mustMarshal(t, &internalv1.Descriptor{Kind: &internalv1.Descriptor_Table{Table: tableMessage(tbl)}})
		if _, err := DecodeDescriptor(10, value); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("DecodeDescriptor of %s: the error is %v, want one with %q", c.name, err, c.want)
		}
	}
}

// A table that is not Append-Only has no TIME INDEX and no TTL of an
// Append-Only table.
func TestTheCatalogRefusesATimeIndexOrATTLOnATableThatIsNotAppendOnly(t *testing.T) {
	timeIndex := accounts(t, 5)
	timeIndex.TimeIndexColumn = 2
	ttl := accounts(t, 5)
	ttl.TTLInterval = interval(t, day)
	for name, tbl := range map[string]*Table{"a TIME INDEX": timeIndex, "a TTL": ttl} {
		const want = "is not an Append-Only table, and has a TIME INDEX or a TTL"
		if _, err := EncodeDescriptor(tbl); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("EncodeDescriptor of %s: the error is %v, want one with %q", name, err, want)
		}
	}
}

// A descriptor whose TTL is outside the range of INTERVAL is no definition:
// no statement writes such a TTL.
func TestDecodeDescriptorRefusesATTLOutsideTheRangeOfInterval(t *testing.T) {
	msg := tableMessage(orderFacts(t, 10))
	msg.TtlIntervalMicros = timeval.MaxIntervalMicros + 1
	value := mustMarshal(t, &internalv1.Descriptor{Kind: &internalv1.Descriptor_Table{Table: msg}})
	if _, err := DecodeDescriptor(10, value); err == nil || !strings.Contains(err.Error(), "outside the range of INTERVAL") {
		t.Errorf("DecodeDescriptor: the error is %v, want one about the range of INTERVAL", err)
	}
}

// A clone of an Append-Only table keeps its TIME INDEX and its TTL, and an
// index that the clone adds has the key version 0, while the table keeps
// its own indexes.
func TestACloneOfAnAppendOnlyTableKeepsItsRules(t *testing.T) {
	tbl := orderFacts(t, 10)
	tbl.Indexes = append(make([]Index, 0, 8), tbl.Indexes...)
	c := tbl.Clone()
	if !c.AppendOnly || c.TimeIndexColumn != tbl.TimeIndexColumn || c.TTLInterval != tbl.TTLInterval {
		t.Fatalf("the clone has AppendOnly %v, TIME INDEX %d, and TTL %v, want those of %+v", c.AppendOnly, c.TimeIndexColumn, c.TTLInterval, tbl)
	}
	id, err := c.AddIndex(4)
	if err != nil {
		t.Fatal(err)
	}
	if ix, found := c.IndexOf(4); !found || ix.ID != id || ix.KeyVersion != 0 {
		t.Errorf("the index that the clone added is %+v, %v, want the ID %d and the key version 0", ix, found, id)
	}
	if _, err := EncodeDescriptor(c); err != nil {
		t.Errorf("EncodeDescriptor of the clone: %v", err)
	}
	if before := orderFacts(t, 10); !reflect.DeepEqual(tbl.Indexes, before.Indexes) || tbl.MaxIndexID != before.MaxIndexID {
		t.Errorf("the indexes of the table after an add to its clone are %+v, want %+v", tbl.Indexes, before.Indexes)
	}
}
