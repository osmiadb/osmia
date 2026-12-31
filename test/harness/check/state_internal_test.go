package check

import (
	"crypto/sha256"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/test/harness/check/txmodel"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// stateReports fails the test unless vs has a violation of TX-5 whose
// message has each of words.
func stateReports(t *testing.T, vs []history.Violation, words ...string) {
	t.Helper()
	for _, v := range vs {
		found := v.Invariant == "TX-5" && v.Check == history.CheckNameState
		for _, w := range words {
			found = found && strings.Contains(v.Message, w)
		}
		if found {
			return
		}
	}
	t.Errorf("the check reported %v, want a violation of TX-5 with %q", vs, words)
}

// linkedState returns a state with the table customers, and the table
// invoices, whose link customer names the rows of customers, with the
// customer 1 and the invoice 10 of the customer 1.
func linkedState(t *testing.T) (history.Model, *catalog.Table) {
	t.Helper()
	m := history.Model{Tables: map[string]string{}}
	put := func(name string, def *catalog.Table) {
		value, err := catalog.EncodeDescriptor(def)
		if err != nil {
			t.Fatal(err)
		}
		target, err := catalog.EncodeNameTarget(def.Object())
		if err != nil {
			t.Fatal(err)
		}
		m.Tables[string(catalog.DescriptorKey(def.ID))] = string(value)
		m.Tables[string(catalog.NameKey(catalog.PublicID, name))] = string(target)
	}
	customers := catalog.NewTable(2)
	id, err := customers.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if err := customers.SetPrimaryKey("_pkey", []catalog.ColumnID{id}); err != nil {
		t.Fatal(err)
	}
	customers.AddIncomingTableLink(catalog.IncomingTableLink{ChildKind: catalog.KindTable, Table: 3, Link: 1, TableName: "public.invoices", LinkName: "customer_link", Enforced: true})
	invoices := catalog.NewTable(3)
	if id, err = invoices.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	linkCol, err := invoices.AddColumn("customer", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if err := invoices.SetPrimaryKey("_pkey", []catalog.ColumnID{id}); err != nil {
		t.Fatal(err)
	}
	if _, err := invoices.AddIndex(linkCol); err != nil {
		t.Fatal(err)
	}
	if _, err := invoices.AddLink(catalog.Link{Name: "customer_link", Columns: []catalog.ColumnID{linkCol}, TargetTable: 2, TargetSchema: catalog.PublicName, TargetName: "public.customers", Enforced: true}); err != nil {
		t.Fatal(err)
	}
	put("customers", customers)
	put("invoices", invoices)
	for _, r := range []struct {
		def    *catalog.Table
		values []types.Value
	}{
		{customers, []types.Value{types.Int64Value(1)}},
		{invoices, []types.Value{types.Int64Value(10), types.Int64Value(1)}},
	} {
		putRow(t, m, r.def, r.values...)
	}
	return m, customers
}

// putRow puts the row of def with the values into the state m, with its unique
// entries, and with its row ID entries in a table with row IDs. The row ID
// is the first value.
func putRow(t *testing.T, m history.Model, def *catalog.Table, values ...types.Value) {
	t.Helper()
	var rowID ids.RowID
	if catalog.HasRowIDs(def) {
		rowID = ids.RowID(values[0].AsInt64())
	}
	key, value, err := codec.Table{TableRef: catalog.TableRef{Def: def}}.EncodeRow(values)
	if err != nil {
		t.Fatal(err)
	}
	if rowID != 0 {
		value = codec.PrependRowID(value, rowID)
	}
	m.Tables[string(key)] = string(value)
	ukeys, err := codec.Table{TableRef: catalog.TableRef{Def: def}}.UniqueKeys(values)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range ukeys {
		m.Tables[string(k)] = ""
	}
	if catalog.HasRowIDs(def) {
		be, err := codec.Table{TableRef: catalog.TableRef{Def: def}}.BitmapRowEntries(values, rowID)
		if err != nil {
			t.Fatal(err)
		}
		m.Tables[string(be.RowIDMapKey)] = string(be.PKBytes)
		off := tablekey.BitmapChunkOffset(rowID)
		for _, fk := range be.ForwardKeys {
			var existing []byte
			if raw, ok := m.Tables[string(fk)]; ok {
				existing = []byte(raw)
			}
			next, err := bitmap.ApplyChunk(existing, []uint16{off}, nil)
			if err != nil {
				t.Fatal(err)
			}
			m.Tables[string(fk)] = string(next)
		}
		for _, rv := range be.Reverse {
			m.Tables[string(rv.Key)] = string(rv.Value)
		}
		_, kt, _, err := tablekey.DecodeTableRowPrefix(key, def.TenantTypeID())
		if err != nil {
			t.Fatal(err)
		}
		ctrKey, err := tablekey.RowIdCounterKey(def.ID, kt)
		if err != nil {
			t.Fatal(err)
		}
		highest := uint64(rowID)
		if prevRaw, ok := m.Tables[string(ctrKey)]; ok {
			prev, err := codec.DecodeRowIDCounter([]byte(prevRaw))
			if err != nil {
				t.Fatal(err)
			}
			if prev > highest {
				highest = prev
			}
		}
		ctrVal, err := proto.Marshal(&internalv1.RowIdCounter{HighestRowId: highest})
		if err != nil {
			t.Fatal(err)
		}
		m.Tables[string(ctrKey)] = string(ctrVal)
	}
}

// ruledState returns a state with the table things: a key id, a column u
// with a unique constraint, a column c with an index, and a column n with
// the CHECK constraint n >= 0. It has the rows (1, 1, 0, 5) and (2, 2, 0, 5),
// with their entries.
func ruledState(t *testing.T) (history.Model, *catalog.Table) {
	t.Helper()
	m := history.Model{Tables: map[string]string{}}
	def := catalog.NewTable(2)
	var cols []catalog.ColumnID
	for _, name := range []string{"id", "u", "c", "n"} {
		typ := types.Of(types.Int64)
		if name == "u" {
			nullable, err := types.NullableOf(typ)
			if err != nil {
				t.Fatal(err)
			}
			typ = nullable
		}
		id, err := def.AddColumn(name, typ)
		if err != nil {
			t.Fatal(err)
		}
		cols = append(cols, id)
	}
	if err := def.SetPrimaryKey("_pkey", cols[:1]); err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddUnique("_u_key", cols[1:2]); err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddIndex(cols[2]); err != nil {
		t.Fatal(err)
	}
	if _, err := def.AddCheck("_n_check", catalog.Expression{SQL: "n >= 0"}); err != nil {
		t.Fatal(err)
	}
	value, err := catalog.EncodeDescriptor(def)
	if err != nil {
		t.Fatal(err)
	}
	target, err := catalog.EncodeNameTarget(def.Object())
	if err != nil {
		t.Fatal(err)
	}
	m.Tables[string(catalog.DescriptorKey(def.ID))] = string(value)
	m.Tables[string(catalog.NameKey(catalog.PublicID, "things"))] = string(target)
	for k := range int64(2) {
		putRow(t, m, def, types.Int64Value(k+1), types.Int64Value(k+1), types.Int64Value(0), types.Int64Value(5))
	}
	if vs := CheckState(m, sqlmodel.DefaultTenantLayout()); len(vs) > 0 {
		t.Fatalf("CheckState reported %v on rows that keep the rules, want none", vs)
	}
	return m, def
}

// Two rows with the same value of a unique constraint break TX-5, and two
// rows with NULL in it do not.
func TestCheckStateReportsTwoRowsWithTheValuesOfAUniqueConstraint(t *testing.T) {
	m, def := ruledState(t)
	putRow(t, m, def, types.Int64Value(3), types.Null(), types.Int64Value(0), types.Int64Value(5))
	putRow(t, m, def, types.Int64Value(4), types.Null(), types.Int64Value(0), types.Int64Value(5))
	if vs := CheckState(m, sqlmodel.DefaultTenantLayout()); len(vs) > 0 {
		t.Errorf("CheckState reported %v on two rows with NULL in a unique column, want none", vs)
	}
	putRow(t, m, def, types.Int64Value(5), types.Int64Value(1), types.Int64Value(0), types.Int64Value(5))
	stateReports(t, CheckState(m, sqlmodel.DefaultTenantLayout()), "have the values", "of the unique constraint _u_key")
}

// A row on which the condition of a CHECK constraint is FALSE breaks TX-5.
func TestCheckStateReportsARowThatBreaksACheckConstraint(t *testing.T) {
	m, def := ruledState(t)
	putRow(t, m, def, types.Int64Value(3), types.Int64Value(3), types.Int64Value(0), types.Int64Value(-1))
	stateReports(t, CheckState(m, sqlmodel.DefaultTenantLayout()), "breaks the CHECK constraint _n_check")
}

// A row without one of its entries breaks TX-5, and so does an entry that
// no row gives: an entry of an old value of an indexed column.
func TestCheckStateReportsAMissingEntryAndAnEntryOfNoRow(t *testing.T) {
	m, def := ruledState(t)
	values := []types.Value{types.Int64Value(1), types.Int64Value(1), types.Int64Value(0), types.Int64Value(5)}
	ukeys, err := codec.Table{TableRef: catalog.TableRef{Def: def}}.UniqueKeys(values)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range ukeys {
		delete(m.Tables, string(k))
		stateReports(t, CheckState(m, sqlmodel.DefaultTenantLayout()), "has no entry", "of the row")
		m.Tables[string(k)] = ""
	}
	be, err := codec.Table{TableRef: catalog.TableRef{Def: def}}.BitmapRowEntries(values, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range be.ForwardKeys {
		saved := m.Tables[string(k)]
		delete(m.Tables, string(k))
		stateReports(t, CheckState(m, sqlmodel.DefaultTenantLayout()), "has no entry", "of the row")
		m.Tables[string(k)] = saved
	}
	for _, rv := range be.Reverse {
		saved := m.Tables[string(rv.Key)]
		delete(m.Tables, string(rv.Key))
		stateReports(t, CheckState(m, sqlmodel.DefaultTenantLayout()), "has no entry", "of the row")
		m.Tables[string(rv.Key)] = saved
	}
	savedMap := m.Tables[string(be.RowIDMapKey)]
	delete(m.Tables, string(be.RowIDMapKey))
	stateReports(t, CheckState(m, sqlmodel.DefaultTenantLayout()), "has no row_id_map entry")
	m.Tables[string(be.RowIDMapKey)] = savedMap

	key, value, err := codec.Table{TableRef: catalog.TableRef{Def: def}}.EncodeRow([]types.Value{types.Int64Value(1), types.Int64Value(1), types.Int64Value(2), types.Int64Value(5)})
	if err != nil {
		t.Fatal(err)
	}
	value = codec.PrependRowID(value, 1)
	m.Tables[string(key)] = string(value)
	stateReports(t, CheckState(m, sqlmodel.DefaultTenantLayout()), "has no entry", "of the row")
}

// A value of a link that names a row of its target holds TX-5, and a value
// that names no row breaks it.
func TestCheckStateReportsALinkToNoRow(t *testing.T) {
	m, customers := linkedState(t)
	if vs := CheckState(m, sqlmodel.DefaultTenantLayout()); len(vs) > 0 {
		t.Errorf("CheckState reported %v on a link to a row, want none", vs)
	}
	key, err := codec.Table{TableRef: catalog.TableRef{Def: customers}}.RowKey([]types.Value{types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	delete(m.Tables, string(key))
	stateReports(t, CheckState(m, sqlmodel.DefaultTenantLayout()), "the link customer_link of the row", "of the table 3 names the row", "which does not exist")
}

// bitmapArrayState returns a clean Model containing an unindexed SHARED table
// "plain", which has no row IDs, an unindexed GLOBAL table "notes" holding
// one row with the row ID 1, and a multi-index bitmap table "items" (with
// scalar INDEX (cat) and Array(STRING) INDEX (tags)) holding two rows with
// row IDs 1 and 2.
func bitmapArrayState(t *testing.T) (history.Model, *catalog.Table, *catalog.Table, *catalog.Table) {
	t.Helper()
	m := history.Model{Tables: map[string]string{}}
	putTable := func(name string, def *catalog.Table) {
		val, err := catalog.EncodeDescriptor(def)
		if err != nil {
			t.Fatal(err)
		}
		target, err := catalog.EncodeNameTarget(def.Object())
		if err != nil {
			t.Fatal(err)
		}
		m.Tables[string(catalog.DescriptorKey(def.ID))] = string(val)
		m.Tables[string(catalog.NameKey(catalog.PublicID, name))] = string(target)
	}
	plain := catalog.NewTable(10)
	pid, err := plain.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := plain.AddColumn("v", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := plain.SetPrimaryKey("_pkey", []catalog.ColumnID{pid}); err != nil {
		t.Fatal(err)
	}
	plain.Shared = true
	putTable("plain", plain)
	putRow(t, m, plain, types.Int64Value(1), types.Int64Value(10))

	notes := plain.Clone()
	notes.ID, notes.Shared = 12, false
	putTable("notes", notes)
	putRow(t, m, notes, types.Int64Value(1), types.Int64Value(10))

	items := catalog.NewTable(11)
	iid, err := items.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	catCol, err := items.AddColumn("cat", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	arrType, err := types.ArrayOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	tagsCol, err := items.AddColumn("tags", arrType)
	if err != nil {
		t.Fatal(err)
	}
	if err := items.SetPrimaryKey("_pkey", []catalog.ColumnID{iid}); err != nil {
		t.Fatal(err)
	}
	if _, err := items.AddIndex(catCol); err != nil {
		t.Fatal(err)
	}
	if _, err := items.AddIndex(tagsCol); err != nil {
		t.Fatal(err)
	}
	putTable("items", items)
	putRow(t, m, items, types.Int64Value(1), types.Int64Value(7), types.ArrayValue([]types.Value{types.StringValue("a"), types.StringValue("b")}))
	putRow(t, m, items, types.Int64Value(2), types.Int64Value(7), types.ArrayValue([]types.Value{types.StringValue("b"), types.StringValue("c")}))
	if vs := CheckState(m, sqlmodel.DefaultTenantLayout()); len(vs) > 0 {
		t.Fatalf("CheckState on clean bitmapArrayState reported %v, want none", vs)
	}
	return m, plain, notes, items
}

func TestCheckStateBitmapIndexFalsification(t *testing.T) {
	base, plain, notes, items := bitmapArrayState(t)
	row1 := []types.Value{types.Int64Value(1), types.Int64Value(7), types.ArrayValue([]types.Value{types.StringValue("a"), types.StringValue("b")})}
	be1, err := codec.Table{TableRef: catalog.TableRef{Def: items}}.BitmapRowEntries(row1, 1)
	if err != nil {
		t.Fatal(err)
	}
	ctrKey, err := tablekey.RowIdCounterKey(items.ID, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	clone := func() history.Model {
		return history.Model{Tables: maps.Clone(base.Tables)}
	}

	t.Run("missing 0x00 bit", func(t *testing.T) {
		m := clone()
		fk := string(be1.ForwardKeys[0])
		// Keep only offset 2, dropping offset 1.
		next, err := bitmap.ApplyChunk([]byte(m.Tables[fk]), nil, []uint16{1})
		if err != nil {
			t.Fatal(err)
		}
		m.Tables[fk] = string(next)
		stateReports(t, CheckState(m, sqlmodel.DefaultTenantLayout()), "forward bitmap entry", "has offsets")
	})

	t.Run("extra 0x00 bit", func(t *testing.T) {
		m := clone()
		fk := string(be1.ForwardKeys[0])
		next, err := bitmap.ApplyChunk([]byte(m.Tables[fk]), []uint16{99}, nil)
		if err != nil {
			t.Fatal(err)
		}
		m.Tables[fk] = string(next)
		stateReports(t, CheckState(m, sqlmodel.DefaultTenantLayout()), "forward bitmap entry", "has offsets")
	})

	t.Run("non-canonical 4096-bit chunk", func(t *testing.T) {
		m := clone()
		fk := string(be1.ForwardKeys[0])
		// Encode 2 bits as a 513-byte TagBitmap instead of canonical TagArray.
		nonCanon := make([]byte, bitmap.ChunkBitmapEncodedBytes)
		nonCanon[0] = bitmap.TagBitmap
		nonCanon[1] = (1 << 1) | (1 << 2)
		m.Tables[fk] = string(nonCanon)
		stateReports(t, CheckState(m, sqlmodel.DefaultTenantLayout()), "forward bitmap entry", "does not decode")
	})

	t.Run("stale 0x01 reverse value on scalar and array indexes", func(t *testing.T) {
		for _, rv := range be1.Reverse {
			m := clone()
			m.Tables[string(rv.Key)] = string(append(slices.Clone(rv.Value), 0x00))
			stateReports(t, CheckState(m, sqlmodel.DefaultTenantLayout()), "reverse bitmap entry", "holds")
		}
	})

	t.Run("mismatched row_id_map payload", func(t *testing.T) {
		m := clone()
		m.Tables[string(be1.RowIDMapKey)] = "wrong-pk"
		stateReports(t, CheckState(m, sqlmodel.DefaultTenantLayout()), "row_id_map entry", "holds")
	})

	t.Run("extra dangling row_id_map entry", func(t *testing.T) {
		m := clone()
		extra, err := tablekey.RowIdMapKey(items.ID, keyspace.NoTenant(), 99)
		if err != nil {
			t.Fatal(err)
		}
		m.Tables[string(extra)] = string(be1.PKBytes)
		stateReports(t, CheckState(m, sqlmodel.DefaultTenantLayout()), "has the row_id_map entry", "which no row of the table gives")
	})

	t.Run("lowered row_id_counter below max live row_id", func(t *testing.T) {
		m := clone()
		low, err := proto.Marshal(&internalv1.RowIdCounter{HighestRowId: 1})
		if err != nil {
			t.Fatal(err)
		}
		m.Tables[string(ctrKey)] = string(low)
		stateReports(t, CheckState(m, sqlmodel.DefaultTenantLayout()), "row_id_counter entry", "below max live row_id 2")
	})

	t.Run("missing row_id_counter", func(t *testing.T) {
		m := clone()
		delete(m.Tables, string(ctrKey))
		stateReports(t, CheckState(m, sqlmodel.DefaultTenantLayout()), "no row_id_counter entry")
	})

	t.Run("unindexed SHARED table row carrying non-zero row_id tag", func(t *testing.T) {
		m := clone()
		k, v, err := codec.Table{TableRef: catalog.TableRef{Def: plain}}.EncodeRow([]types.Value{types.Int64Value(1), types.Int64Value(10)})
		if err != nil {
			t.Fatal(err)
		}
		v = codec.PrependRowID(v, 1)
		m.Tables[string(k)] = string(v)
		stateReports(t, CheckState(m, sqlmodel.DefaultTenantLayout()), "table 10, which has no row IDs, has non-zero internal row ID 1")
	})

	t.Run("unindexed SHARED table with stray row_id_counter or row_id_map", func(t *testing.T) {
		m := clone()
		ck, err := tablekey.RowIdCounterKey(plain.ID, keyspace.NoTenant())
		if err != nil {
			t.Fatal(err)
		}
		val, err := proto.Marshal(&internalv1.RowIdCounter{HighestRowId: 1})
		if err != nil {
			t.Fatal(err)
		}
		m.Tables[string(ck)] = string(val)
		stateReports(t, CheckState(m, sqlmodel.DefaultTenantLayout()), "table 10, which has no row IDs, has row_id_counter")

		m2 := clone()
		mk, err := tablekey.RowIdMapKey(plain.ID, keyspace.NoTenant(), 1)
		if err != nil {
			t.Fatal(err)
		}
		m2.Tables[string(mk)] = "pk"
		stateReports(t, CheckState(m2, sqlmodel.DefaultTenantLayout()), "table 10, which has no row IDs, has row_id_map")
	})

	t.Run("unindexed GLOBAL table row without a row_id tag", func(t *testing.T) {
		m := clone()
		k, v, err := codec.Table{TableRef: catalog.TableRef{Def: notes}}.EncodeRow([]types.Value{types.Int64Value(1), types.Int64Value(10)})
		if err != nil {
			t.Fatal(err)
		}
		m.Tables[string(k)] = string(v)
		stateReports(t, CheckState(m, sqlmodel.DefaultTenantLayout()), "of the table 12 has no internal row ID")
	})

	t.Run("unindexed GLOBAL table without its row_id_map entry or row_id_counter", func(t *testing.T) {
		mk, err := tablekey.RowIdMapKey(notes.ID, keyspace.NoTenant(), 1)
		if err != nil {
			t.Fatal(err)
		}
		m := clone()
		delete(m.Tables, string(mk))
		stateReports(t, CheckState(m, sqlmodel.DefaultTenantLayout()), "the table 12 has no row_id_map entry")

		ck, err := tablekey.RowIdCounterKey(notes.ID, keyspace.NoTenant())
		if err != nil {
			t.Fatal(err)
		}
		m2 := clone()
		delete(m2.Tables, string(ck))
		stateReports(t, CheckState(m2, sqlmodel.DefaultTenantLayout()), "the table 12 has live rows up to row_id 1 and no row_id_counter entry")
	})

	t.Run("leftover row_id_counter and row_id_map with no descriptor", func(t *testing.T) {
		m := clone()
		ghostCtr, err := tablekey.RowIdCounterKey(999, keyspace.NoTenant())
		if err != nil {
			t.Fatal(err)
		}
		m.Tables[string(ghostCtr)] = m.Tables[string(ctrKey)]
		stateReports(t, CheckState(m, sqlmodel.DefaultTenantLayout()), "row_id_counter key", "of the table 999, which has no descriptor")

		m2 := clone()
		ghostMap, err := tablekey.RowIdMapKey(999, keyspace.NoTenant(), 1)
		if err != nil {
			t.Fatal(err)
		}
		m2.Tables[string(ghostMap)] = "pk"
		stateReports(t, CheckState(m2, sqlmodel.DefaultTenantLayout()), "row_id_map key", "of the table 999, which has no descriptor")
	})

	t.Run("SHARED table with MaxIndexID > 0 retains row_id_counter", func(t *testing.T) {
		droppedIdx := catalog.NewTable(13)
		droppedIdx.Shared = true
		for _, c := range []struct {
			name string
			typ  types.Type
		}{{"id", types.Of(types.Int64)}, {"val", types.Of(types.Int64)}} {
			if _, err := droppedIdx.AddColumn(c.name, c.typ); err != nil {
				t.Fatal(err)
			}
		}
		if err := droppedIdx.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
			t.Fatal(err)
		}
		droppedIdx.MaxIndexID = 1
		m := clone()
		desc, err := catalog.EncodeDescriptor(droppedIdx)
		if err != nil {
			t.Fatal(err)
		}
		m.Tables[string(catalog.DescriptorKey(droppedIdx.ID))] = string(desc)
		k, v, err := codec.Table{TableRef: catalog.TableRef{Def: droppedIdx}}.EncodeRow([]types.Value{types.Int64Value(1), types.Int64Value(10)})
		if err != nil {
			t.Fatal(err)
		}
		m.Tables[string(k)] = string(codec.PrependRowID(v, 3))
		ck, err := tablekey.RowIdCounterKey(droppedIdx.ID, keyspace.NoTenant())
		if err != nil {
			t.Fatal(err)
		}
		okVal, err := proto.Marshal(&internalv1.RowIdCounter{HighestRowId: 3})
		if err != nil {
			t.Fatal(err)
		}
		m.Tables[string(ck)] = string(okVal)
		if vs := CheckState(m, sqlmodel.DefaultTenantLayout()); len(vs) != 0 {
			t.Fatalf("expected retained row_id_counter on SHARED table with MaxIndexID>0 to pass, got %v", vs)
		}
		lowVal, err := proto.Marshal(&internalv1.RowIdCounter{HighestRowId: 2})
		if err != nil {
			t.Fatal(err)
		}
		m.Tables[string(ck)] = string(lowVal)
		stateReports(t, CheckState(m, sqlmodel.DefaultTenantLayout()), "row_id_counter entry", "below max live row_id 3")
	})

	t.Run("duplicate role_id and serial RoleID normalization", func(t *testing.T) {
		r1, err := authz.ParseRoleName("role_one")
		if err != nil {
			t.Fatal(err)
		}
		r2, err := authz.ParseRoleName("role_two")
		if err != nil {
			t.Fatal(err)
		}
		enc := func(r authz.RoleName, id ids.ObjectID) string {
			b, err := catalog.EncodeRoleRecord(catalog.RoleRecord{Name: r, RoleID: opt.Some(id)})
			if err != nil {
				t.Fatal(err)
			}
			return string(b)
		}
		dupModel := history.Model{Tables: map[string]string{
			string(catalog.RoleKey(r1)): enc(r1, 50),
			string(catalog.RoleKey(r2)): enc(r2, 50),
		}}
		_, vs := decodeAuthState(dupModel, stateViolation)
		if len(vs) == 0 || !strings.Contains(vs[0].Message, "shares role_id 50") {
			t.Fatalf("decodeAuthState duplicate RoleID = %v, want shares role_id 50", vs)
		}

		runModel := history.Model{Tables: map[string]string{
			string(catalog.RoleKey(r1)): enc(r1, 50),
		}}
		serialModel := history.Model{Tables: map[string]string{
			string(catalog.RoleKey(r1)): enc(r1, 99),
		}}
		snapA, vsA := decodeAuthState(runModel, stateViolation)
		snapB, vsB := decodeAuthState(serialModel, stateViolation)
		if len(vsA) != 0 || len(vsB) != 0 {
			t.Fatalf("unexpected decode violations: %v %v", vsA, vsB)
		}
		if diff := compareAuthSnapshots(snapA, snapB); len(diff) != 0 {
			t.Fatalf("compareAuthSnapshots failed to normalize internal RoleID: %v", diff)
		}
	})
}

func authRoleKey(name string) string {
	return string(append(slices.Clone(keys.Role.Tag()), name...))
}

func authRoleVal(t *testing.T, name string, builtIn bool, members ...string) string {
	t.Helper()
	var roleID uint64
	if !builtIn {
		var h uint64 = 14695981039346656037
		for _, ch := range []byte(name) {
			h ^= uint64(ch)
			h *= 1099511628211
		}
		if h == 0 {
			h = 1
		}
		roleID = h
	}
	b, err := proto.Marshal(&internalv1.RoleRecord{Name: name, BuiltIn: builtIn, MemberOf: members, RoleId: roleID})
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func authGrantKey(role string, kind byte, locator, priv string) string {
	k := slices.Clone(keys.Grant.Tag())
	k = append(k, role...)
	k = append(k, 0, kind)
	k = append(k, locator...)
	k = append(k, 0)
	return string(append(k, priv...))
}

func authGrantVal(t *testing.T, role, priv string, kind internalv1.GrantTargetKind, schema, object string) string {
	t.Helper()
	b, err := proto.Marshal(&internalv1.GrantRecord{
		RoleName:   role,
		Privilege:  priv,
		TargetKind: kind,
		SchemaName: schema,
		ObjectName: object,
	})
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func authTokenVal(t *testing.T, name, role string, sum [32]byte, created int64, hasExp bool, exp int64, gen uint64) string {
	t.Helper()
	b, err := proto.Marshal(&internalv1.TokenRecord{
		Name:            name,
		RoleName:        role,
		Sha256:          sum[:],
		CreatedAtMicros: created,
		HasExpiresAt:    hasExp,
		ExpiresAtMicros: exp,
		Generation:      gen,
	})
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func authTokenHashKey(sum [32]byte) string {
	return string(append(slices.Clone(keys.TokenHash.Tag()), sum[:]...))
}

func authTokenHashVal(t *testing.T, id ids.ObjectID) string {
	t.Helper()
	b, err := proto.Marshal(&internalv1.TokenHashRecord{TokenId: uint64(id)})
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func authBaseState(t *testing.T) history.Model {
	t.Helper()
	m := history.Model{Tables: map[string]string{}}
	nsDesc, err := catalog.EncodeDescriptor(&catalog.Namespace{ID: catalog.PublicID})
	if err != nil {
		t.Fatal(err)
	}
	nsName, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID})
	if err != nil {
		t.Fatal(err)
	}
	m.Tables[string(catalog.DescriptorKey(catalog.PublicID))] = string(nsDesc)
	m.Tables[string(catalog.NameKey(catalog.NoNamespace, catalog.PublicName))] = string(nsName)

	tbl := catalog.NewTable(3)
	col, err := tbl.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{col}); err != nil {
		t.Fatal(err)
	}
	tblDesc, err := catalog.EncodeDescriptor(tbl)
	if err != nil {
		t.Fatal(err)
	}
	tblName, err := catalog.EncodeNameTarget(tbl.Object())
	if err != nil {
		t.Fatal(err)
	}
	m.Tables[string(catalog.DescriptorKey(tbl.ID))] = string(tblDesc)
	m.Tables[string(catalog.NameKey(catalog.PublicID, "things"))] = string(tblName)

	plainType := &catalog.NominalType{ID: 4, Base: types.Of(types.Int64), IsTenant: false}
	ptDesc, err := catalog.EncodeDescriptor(plainType)
	if err != nil {
		t.Fatal(err)
	}
	ptName, err := catalog.EncodeNameTarget(plainType.Object())
	if err != nil {
		t.Fatal(err)
	}
	m.Tables[string(catalog.DescriptorKey(plainType.ID))] = string(ptDesc)
	m.Tables[string(catalog.NameKey(catalog.PublicID, "plain_id"))] = string(ptName)

	m.Tables[authRoleKey("reader")] = authRoleVal(t, "reader", false)
	m.Tables[authGrantKey("reader", byte(catalog.GrantTargetTable), "public.things", "SELECT")] =
		authGrantVal(t, "reader", "SELECT", internalv1.GrantTargetKind_GRANT_TARGET_KIND_TABLE, "public", "things")
	m.Tables[authGrantKey("reader", byte(catalog.GrantTargetSchema), "system", "CREATE")] =
		authGrantVal(t, "reader", "CREATE", internalv1.GrantTargetKind_GRANT_TARGET_KIND_SCHEMA, "system", "")

	adminSum := sha256.Sum256([]byte("admin-seed"))
	m.Tables[string(keyspace.TokenKey(2))] = authTokenVal(t, "admin", "admin", adminSum, 100, false, 0, 1)
	m.Tables[authTokenHashKey(adminSum)] = authTokenHashVal(t, 2)

	userSum := sha256.Sum256([]byte("user-seed"))
	m.Tables[string(keyspace.TokenKey(5))] = authTokenVal(t, "app", "reader", userSum, 200, true, 900, 1)
	m.Tables[authTokenHashKey(userSum)] = authTokenHashVal(t, 5)

	tt := &catalog.NominalType{ID: 10, Base: types.Of(types.String), IsTenant: true}
	ttDesc, err := catalog.EncodeDescriptor(tt)
	if err != nil {
		t.Fatal(err)
	}
	ttName, err := catalog.EncodeNameTarget(tt.Object())
	if err != nil {
		t.Fatal(err)
	}
	m.Tables[string(catalog.DescriptorKey(tt.ID))] = string(ttDesc)
	m.Tables[string(catalog.NameKey(catalog.PublicID, "ws_id"))] = string(ttName)

	m.Tables[string(catalog.IssuerKey(11))] = authIssuerVal(t, "portal", "https://idp.example", "http://127.0.0.1:8080/jwks.json", "aud-portal", "", []string{"reader"}, "roles", "public.ws_id", "ws", 1)
	return m
}

func authIssuerVal(t *testing.T, name, iss, jwks, aud, sub string, roles []string, roleClaim, tenantType, tenantClaim string, gen uint64) string {
	t.Helper()
	nm, err := authz.ParseIssuerName(name)
	if err != nil {
		t.Fatal(err)
	}
	ic, err := authz.ParseIssuerClaim(iss)
	if err != nil {
		t.Fatal(err)
	}
	u, err := authz.ParseJWKSURL(jwks)
	if err != nil {
		t.Fatal(err)
	}
	au, err := authz.ParseAudience(aud)
	if err != nil {
		t.Fatal(err)
	}
	var subOpt opt.Val[authz.Subject]
	if sub != "" {
		ps, err := authz.ParseSubject(sub)
		if err != nil {
			t.Fatal(err)
		}
		subOpt = opt.Some(ps)
	}
	rns := make([]authz.RoleName, len(roles))
	for i, r := range roles {
		rn, err := authz.ParseRoleName(r)
		if err != nil {
			t.Fatal(err)
		}
		rns[i] = rn
	}
	var rcOpt opt.Val[authz.ClaimKey]
	if roleClaim != "" {
		pk, err := authz.ParseClaimKey(roleClaim)
		if err != nil {
			t.Fatal(err)
		}
		rcOpt = opt.Some(pk)
	}
	var tenOpt opt.Val[catalog.IssuerTenantSpec]
	if tenantType != "" {
		tn, err := catalog.ParseIssuerTenantTypeName(tenantType)
		if err != nil {
			t.Fatal(err)
		}
		tc, err := authz.ParseClaimKey(tenantClaim)
		if err != nil {
			t.Fatal(err)
		}
		tenOpt = opt.Some(catalog.IssuerTenantSpec{TypeName: tn, Claim: tc})
	}
	b, err := catalog.EncodeTokenIssuerRecord(catalog.TokenIssuerRecord{
		Name:       nm,
		Issuer:     ic,
		JWKSURL:    u,
		Audience:   au,
		Subject:    subOpt,
		Roles:      rns,
		RoleClaim:  rcOpt,
		Tenant:     tenOpt,
		Generation: authz.IssuerGeneration(gen),
	})
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestCheckStateAuthValidation(t *testing.T) {
	base := authBaseState(t)
	if vs := CheckState(base, sqlmodel.DefaultTenantLayout()); len(vs) > 0 {
		t.Fatalf("CheckState on valid auth state reported %v, want none", vs)
	}
	adminSum := sha256.Sum256([]byte("admin-seed"))
	userSum := sha256.Sum256([]byte("user-seed"))
	otherSum := sha256.Sum256([]byte("other-seed"))
	cases := []struct {
		name   string
		mutate func(history.Model)
		words  []string
	}{
		{
			name: "more than MaxTokenIssuers 0x10 records",
			mutate: func(m history.Model) {
				delete(m.Tables, string(catalog.IssuerKey(11)))
				for i := range catalog.MaxTokenIssuers + 1 {
					id := ids.ObjectID(100 + i)
					nm := "iss_" + string(rune('a'+i%26)) + "_" + string(rune('0'+i/26))
					iss := "https://idp-" + string(rune('a'+i%26)) + "-" + string(rune('0'+i/26)) + ".example"
					m.Tables[string(catalog.IssuerKey(id))] = authIssuerVal(t, nm, iss, "http://127.0.0.1:8080/jwks.json", "aud", "", []string{"reader"}, "", "", "", 1)
				}
			},
			words: []string{"more than the limit of"},
		},
		{
			name:   "corrupt 0x0d role value",
			mutate: func(m history.Model) { m.Tables[authRoleKey("reader")] = "not-proto" },
			words:  []string{"role record", "does not decode"},
		},
		{
			name:   "mismatched 0x0d role key and value",
			mutate: func(m history.Model) { m.Tables[authRoleKey("reader")] = authRoleVal(t, "other", false) },
			words:  []string{"role key", "holds a record for role"},
		},
		{
			name: "corrupt 0x0e grant value",
			mutate: func(m history.Model) {
				m.Tables[authGrantKey("reader", byte(catalog.GrantTargetTable), "public.things", "SELECT")] = "bad"
			},
			words: []string{"grant record", "does not decode"},
		},
		{
			name: "mismatched 0x0e grant key and value",
			mutate: func(m history.Model) {
				m.Tables[authGrantKey("reader", byte(catalog.GrantTargetTable), "public.things", "SELECT")] =
					authGrantVal(t, "reader", "INSERT", internalv1.GrantTargetKind_GRANT_TARGET_KIND_TABLE, "public", "things")
			},
			words: []string{"grant key", "does not match its value"},
		},
		{
			name: "dangling 0x0e grant locator",
			mutate: func(m history.Model) {
				m.Tables[authGrantKey("reader", byte(catalog.GrantTargetTable), "public.missing", "SELECT")] =
					authGrantVal(t, "reader", "SELECT", internalv1.GrantTargetKind_GRANT_TARGET_KIND_TABLE, "public", "missing")
			},
			words: []string{"public.missing", "does not resolve"},
		},
		{
			name: "0x0e tenant type grant pointing to non-tenant nominal type",
			mutate: func(m history.Model) {
				m.Tables[authGrantKey("reader", byte(catalog.GrantTargetTenantType), "public.plain_id", "FENCE")] =
					authGrantVal(t, "reader", "FENCE", internalv1.GrantTargetKind_GRANT_TARGET_KIND_TENANT_TYPE, "public", "plain_id")
			},
			words: []string{"not a tenant type"},
		},
		{
			name:   "corrupt 0x0f bootstrap admin record",
			mutate: func(m history.Model) { m.Tables[string(keyspace.TokenKey(2))] = "bad" },
			words:  []string{"token record for object 2", "does not decode"},
		},
		{
			name: "reserved admin with wrong role",
			mutate: func(m history.Model) {
				m.Tables[string(keyspace.TokenKey(2))] = authTokenVal(t, "admin", "reader", adminSum, 100, false, 0, 1)
			},
			words: []string{"reserved admin token", "has role"},
		},
		{
			name: "duplicate reserved admin token",
			mutate: func(m history.Model) {
				m.Tables[string(keyspace.TokenKey(6))] = authTokenVal(t, "admin", "admin", otherSum, 100, false, 0, 1)
				m.Tables[authTokenHashKey(otherSum)] = authTokenHashVal(t, 6)
			},
			words: []string{"token name", "appears on both object 2 and object 6"},
		},
		{
			name:   "undecodable 0x10 issuer key",
			mutate: func(m history.Model) { m.Tables[string(append(slices.Clone(keys.Issuer.Tag()), "iss"...))] = "x" },
			words:  []string{"issuer key", "does not decode"},
		},
		{
			name:   "corrupt 0x10 issuer record",
			mutate: func(m history.Model) { m.Tables[string(catalog.IssuerKey(11))] = "not-proto" },
			words:  []string{"issuer record for object 11", "does not decode"},
		},
		{
			name: "duplicate 0x10 issuer name",
			mutate: func(m history.Model) {
				m.Tables[string(catalog.IssuerKey(12))] = authIssuerVal(t, "portal", "https://idp2.example", "http://127.0.0.1:8080/jwks.json", "aud2", "", []string{"reader"}, "", "", "", 1)
			},
			words: []string{"token issuer name", "appears on both object 11 and object 12"},
		},
		{
			name: "0x10 issuer unpinned and pinned share issuer and audience",
			mutate: func(m history.Model) {
				m.Tables[string(catalog.IssuerKey(12))] = authIssuerVal(t, "portal_pin", "https://idp.example", "http://127.0.0.1:8080/jwks.json", "aud-portal", "svc-1", []string{"reader"}, "", "", "", 1)
			},
			words: []string{"shares (issuer, audience) with unpinned issuer"},
		},
		{
			name: "0x10 issuer duplicate pinned subject",
			mutate: func(m history.Model) {
				delete(m.Tables, string(catalog.IssuerKey(11)))
				m.Tables[string(catalog.IssuerKey(12))] = authIssuerVal(t, "pin_a", "https://idp.example", "http://127.0.0.1:8080/jwks.json", "aud-pin", "svc-1", []string{"reader"}, "", "", "", 1)
				m.Tables[string(catalog.IssuerKey(13))] = authIssuerVal(t, "pin_b", "https://idp.example", "http://127.0.0.1:8080/jwks.json", "aud-pin", "svc-1", []string{"reader"}, "", "", "", 1)
			},
			words: []string{"shares (issuer, audience, subject)"},
		},
		{
			name: "0x10 issuer references missing role",
			mutate: func(m history.Model) {
				m.Tables[string(catalog.IssuerKey(12))] = authIssuerVal(t, "bad_role", "https://idp2.example", "http://127.0.0.1:8080/jwks.json", "aud2", "", []string{"ghost_role"}, "", "", "", 1)
			},
			words: []string{"missing role", "ghost_role"},
		},
		{
			name: "0x10 issuer references missing tenant type",
			mutate: func(m history.Model) {
				m.Tables[string(catalog.IssuerKey(12))] = authIssuerVal(t, "bad_tt", "https://idp2.example", "http://127.0.0.1:8080/jwks.json", "aud2", "", []string{"reader"}, "", "public.no_such_tt", "tid", 1)
			},
			words: []string{"missing tenant type", "public.no_such_tt"},
		},
		{
			name: "0x10 issuer references non-tenant nominal type",
			mutate: func(m history.Model) {
				m.Tables[string(catalog.IssuerKey(12))] = authIssuerVal(t, "plain_tt", "https://idp2.example", "http://127.0.0.1:8080/jwks.json", "aud2", "", []string{"reader"}, "", "public.plain_id", "tid", 1)
			},
			words: []string{"not a tenant type"},
		},
		{
			name:   "corrupt 0x11 token_hash value",
			mutate: func(m history.Model) { m.Tables[authTokenHashKey(userSum)] = "bad" },
			words:  []string{"token_hash record", "does not decode"},
		},
		{
			name:   "missing 0x11 for bootstrap admin",
			mutate: func(m history.Model) { delete(m.Tables, authTokenHashKey(adminSum)) },
			words:  []string{"admin", "no matching token_hash record"},
		},
		{
			name:   "missing 0x11 for user token",
			mutate: func(m history.Model) { delete(m.Tables, authTokenHashKey(userSum)) },
			words:  []string{"app", "no matching token_hash record"},
		},
		{
			name:   "dangling 0x11 record",
			mutate: func(m history.Model) { m.Tables[authTokenHashKey(otherSum)] = authTokenHashVal(t, 99) },
			words:  []string{"missing token object 99"},
		},
		{
			name:   "mismatched 0x11 pointer to different token ID",
			mutate: func(m history.Model) { m.Tables[authTokenHashKey(userSum)] = authTokenHashVal(t, 2) },
			words:  []string{"more than one token_hash record"},
		},
		{
			name:   "undecodable 0x0d role key",
			mutate: func(m history.Model) { m.Tables[string(slices.Clone(keys.Role.Tag()))] = "v" },
			words:  []string{"role key", "does not decode"},
		},
		{
			name:   "undecodable 0x0e grant key",
			mutate: func(m history.Model) { m.Tables[string(append(slices.Clone(keys.Grant.Tag()), "bad"...))] = "v" },
			words:  []string{"grant key", "does not decode"},
		},
		{
			name:   "undecodable 0x0f token key",
			mutate: func(m history.Model) { m.Tables[string(slices.Clone(keys.Token.Tag()))] = "v" },
			words:  []string{"token key", "does not decode"},
		},
		{
			name:   "undecodable 0x11 token_hash key",
			mutate: func(m history.Model) { m.Tables[string(append(slices.Clone(keys.TokenHash.Tag()), 1))] = "v" },
			words:  []string{"token_hash key", "does not decode"},
		},
		{
			name: "shared digest across two tokens",
			mutate: func(m history.Model) {
				m.Tables[string(keyspace.TokenKey(6))] = authTokenVal(t, "dup", "reader", userSum, 300, false, 0, 1)
			},
			words: []string{"shares a digest"},
		},
		{
			name: "swapped 0x11 pointers forward check",
			mutate: func(m history.Model) {
				m.Tables[string(keyspace.TokenKey(6))] = authTokenVal(t, "other", "reader", otherSum, 300, false, 0, 1)
				m.Tables[authTokenHashKey(userSum)] = authTokenHashVal(t, 6)
				m.Tables[authTokenHashKey(otherSum)] = authTokenHashVal(t, 5)
			},
			words: []string{"points to object 6"},
		},
		{
			name: "swapped 0x11 pointers reverse check",
			mutate: func(m history.Model) {
				m.Tables[string(keyspace.TokenKey(6))] = authTokenVal(t, "other", "reader", otherSum, 300, false, 0, 1)
				m.Tables[authTokenHashKey(userSum)] = authTokenHashVal(t, 6)
				m.Tables[authTokenHashKey(otherSum)] = authTokenHashVal(t, 5)
			},
			words: []string{"with a different digest"},
		},
		{
			name: "mismatched 0x0e grant key role clause",
			mutate: func(m history.Model) {
				m.Tables[authGrantKey("reader", byte(catalog.GrantTargetTable), "public.things", "SELECT")] =
					authGrantVal(t, "other", "SELECT", internalv1.GrantTargetKind_GRANT_TARGET_KIND_TABLE, "public", "things")
			},
			words: []string{"grant key", "does not match its value"},
		},
		{
			name: "mismatched 0x0e grant key target kind",
			mutate: func(m history.Model) {
				m.Tables[authGrantKey("reader", byte(catalog.GrantTargetTable), "public.things", "SELECT")] =
					authGrantVal(t, "reader", "SELECT", internalv1.GrantTargetKind_GRANT_TARGET_KIND_STREAM, "public", "things")
			},
			words: []string{"grant key", "does not match its value"},
		},
		{
			name: "unresolved 0x0e schema grant",
			mutate: func(m history.Model) {
				m.Tables[authGrantKey("reader", byte(catalog.GrantTargetSchema), "missing_schema", "CREATE")] =
					authGrantVal(t, "reader", "CREATE", internalv1.GrantTargetKind_GRANT_TARGET_KIND_SCHEMA, "missing_schema", "")
			},
			words: []string{"missing_schema", "does not resolve"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := history.Model{Tables: maps.Clone(base.Tables)}
			tc.mutate(m)
			stateReports(t, CheckState(m, sqlmodel.DefaultTenantLayout()), tc.words...)
		})
	}
}

func TestAuthMutationsDecodedAndChecked(t *testing.T) {
	sum := sha256.Sum256([]byte("tok-secret"))
	tokKey := keyspace.TokenKey(7)
	tokVal := []byte(authTokenVal(t, "app", "reader", sum, 100, false, 0, 1))
	m := txmodel.NewModel(sqlmodel.AuthTenantLayout())

	putCh, err := m.Decode(logentry.Entry{Mutations: []logentry.Mutation{logentry.TablePut{Key: tokKey, Value: tokVal}}})
	if err != nil {
		t.Fatal(err)
	}
	if len(putCh.Auth) != 1 || putCh.Auth[0].Deleted || putCh.NoDataOrCatalogEffects() {
		t.Fatalf("Decode(token put): auth=%+v noEffects=%t, want 1 put and noEffects=false", putCh.Auth, putCh.NoDataOrCatalogEffects())
	}
	delCh, err := m.Decode(logentry.Entry{Mutations: []logentry.Mutation{logentry.TableDelete{Key: tokKey}}})
	if err != nil {
		t.Fatal(err)
	}
	if len(delCh.Auth) != 1 || !delCh.Auth[0].Deleted || delCh.NoDataOrCatalogEffects() {
		t.Fatalf("Decode(token delete): auth=%+v noEffects=%t, want 1 delete and noEffects=false", delCh.Auth, delCh.NoDataOrCatalogEffects())
	}

	// CheckRowWrites reports TX-2 for unexplained auth put and delete.
	b := txmodel.NewBatchRun(txmodel.BatchRunConfig{
		Model:        m,
		Changes:      nil,
		EventHist:    nil,
		Tenant:       "",
		SharedTables: nil,
		IDs:          nil,
		Numbers:      nil,
		Recorded:     nil,
		MissingName:  nil,
		EmitFails:    nil,
		EmitResult:   nil,
		DLQFails:     nil,
	})
	var putVs, delVs []string
	txmodel.CheckRowWrites(b, putCh, func(inv, format string, _ ...any) {
		if inv == "TX-2" && strings.Contains(format, "writes the auth key") {
			putVs = append(putVs, format)
		}
	})
	if len(putVs) != 1 {
		t.Fatalf("CheckRowWrites(token put) = %v, want 1 TX-2 violation", putVs)
	}
	txmodel.CheckRowWrites(b, delCh, func(inv, format string, _ ...any) {
		if inv == "TX-2" && strings.Contains(format, "deletes the auth key") {
			delVs = append(delVs, format)
		}
	})
	if len(delVs) != 1 {
		t.Fatalf("CheckRowWrites(token delete) = %v, want 1 TX-2 violation", delVs)
	}

	// Unmarked entries: accept exactly one bootstrap admin entry on AuthTenantLayout,
	// reject it on DefaultTenantLayout, reject a second one, and reject non-bootstrap writes.
	enc := func(lsn logentry.LSN, muts ...logentry.Mutation) history.Commit {
		data, err := logentry.EncodeEntry(logentry.Entry{Mutations: muts})
		if err != nil {
			t.Fatal(err)
		}
		return history.Commit{LSN: lsn, Data: data}
	}
	adminSum := sha256.Sum256([]byte("boot-admin"))
	bootMuts := []logentry.Mutation{
		logentry.TablePut{Key: keyspace.TokenKey(2), Value: []byte(authTokenVal(t, "admin", "admin", adminSum, 10, false, 0, 1))},
		logentry.TablePut{Key: []byte(authTokenHashKey(adminSum)), Value: []byte(authTokenHashVal(t, 2))},
	}
	c, err := CheckRunTransactions(nil, []history.Commit{enc(1, bootMuts...)}, nil, nil, nil, nil, sqlmodel.AuthTenantLayout(), opt.None[int](), nil, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if vs := c.Violations(); len(vs) != 0 {
		t.Fatalf("single bootstrap entry on AuthTenantLayout reported %v, want none", vs)
	}
	cDef, err := CheckRunTransactions(nil, []history.Commit{enc(1, bootMuts...)}, nil, nil, nil, nil, sqlmodel.DefaultTenantLayout(), opt.None[int](), nil, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if vs := cDef.Violations(); len(vs) != 1 || vs[0].Invariant != "TX-2" {
		t.Fatalf("bootstrap entry on DefaultTenantLayout reported %v, want 1 TX-2", vs)
	}
	cDup, err := CheckRunTransactions(nil, []history.Commit{enc(1, bootMuts...), enc(2, bootMuts...)}, nil, nil, nil, nil, sqlmodel.AuthTenantLayout(), opt.None[int](), nil, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if vs := cDup.Violations(); len(vs) != 1 || vs[0].Invariant != "TX-2" {
		t.Fatalf("duplicate bootstrap entry reported %v, want 1 TX-2", vs)
	}
	cUnexp, err := CheckRunTransactions(nil, []history.Commit{enc(1, logentry.TablePut{Key: tokKey, Value: tokVal})}, nil, nil, nil, nil, sqlmodel.AuthTenantLayout(), opt.None[int](), nil, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if vs := cUnexp.Violations(); len(vs) != 1 || vs[0].Invariant != "TX-2" {
		t.Fatalf("unmarked token put reported %v, want 1 TX-2", vs)
	}
}
