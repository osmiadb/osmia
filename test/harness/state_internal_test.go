package harness

import (
	"maps"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// scriptState runs scriptRequests on a server, and returns the content of
// the Table / State layer that the server kept at its stop, with a copy of
// its map of the tables.
func scriptState(t *testing.T) Model {
	t.Helper()
	_, _, m := runScript(t, scriptRequests(), scriptOutcomes)
	m.Tables = maps.Clone(m.Tables)
	return m
}

// tableOf returns the definition of the table name of the namespace public
// in the state m.
func tableOf(t *testing.T, m Model, name string) *catalog.Table {
	t.Helper()
	target, err := catalog.DecodeNameTarget([]byte(m.Tables[string(catalog.NameKey(catalog.PublicID, name))]))
	if err != nil {
		t.Fatalf("the state has no name %s: %v", name, err)
	}
	d, err := catalog.DecodeDescriptor(target.ID, []byte(m.Tables[string(catalog.DescriptorKey(target.ID))]))
	if err != nil {
		t.Fatal(err)
	}
	return d.(*catalog.Table)
}

// withNull returns the value of the row of tbl with the key and the value,
// with NULL in the column col.
func withNull(t *testing.T, tbl *catalog.Table, key, value []byte, col string) []byte {
	t.Helper()
	row, err := access.Table{TableRef: catalog.TableRef{Def: tbl}}.DecodeRow(key, value)
	if err != nil {
		t.Fatal(err)
	}
	i, ok := tbl.ColumnIndexByName(col)
	if !ok {
		t.Fatalf("the table %d has no column %s", tbl.ID, col)
	}
	row[i] = types.Null()
	_, out, err := access.Table{TableRef: catalog.TableRef{Def: nullable(tbl)}}.EncodeRow(row)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// stateReports fails the test unless vs has a violation of TX-5 whose
// message has each of words.
func stateReports(t *testing.T, vs []Violation, words ...string) {
	t.Helper()
	for _, v := range vs {
		found := v.Invariant == "TX-5" && v.Check == CheckNameState
		for _, w := range words {
			found = found && strings.Contains(v.Message, w)
		}
		if found {
			return
		}
	}
	t.Errorf("the check reported %v, want a violation of TX-5 with %q", vs, words)
}

func TestCheckStateFindsNoViolationInTheScript(t *testing.T) {
	if vs := CheckState(scriptState(t)); len(vs) > 0 {
		t.Errorf("CheckState reported %v on the state of the script, want none", vs)
	}
}

func TestCheckStateReportsANullInAColumnThatDoesNotAllowNull(t *testing.T) {
	m := scriptState(t)
	t0 := tableOf(t, m, "t0")
	key, err := access.Table{TableRef: catalog.TableRef{Def: t0}}.RowKey([]types.Value{types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	m.Tables[string(key)] = string(withNull(t, t0, key, []byte(m.Tables[string(key)]), "n"))
	stateReports(t, CheckState(m), "of the table t0 has NULL in the columns n")
}

func TestCheckStateReportsARowWhoseKeyIsNotAPrimaryKey(t *testing.T) {
	m := scriptState(t)
	t0 := tableOf(t, m, "t0")
	key, err := access.Table{TableRef: catalog.TableRef{Def: t0}}.RowKey([]types.Value{types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	// The key has a byte after the primary key.
	m.Tables[string(key)+"\x00"] = m.Tables[string(key)]
	stateReports(t, CheckState(m), "of the table t0 does not decode", "after the primary key")
}

func TestCheckStateReportsRowsAndANameOfATableWithoutADescriptor(t *testing.T) {
	m := scriptState(t)
	t0 := tableOf(t, m, "t0")
	delete(m.Tables, string(catalog.DescriptorKey(t0.ID)))
	vs := CheckState(m)
	stateReports(t, vs, "the name t0 names the table", "which has no descriptor")
	stateReports(t, vs, "the state has rows of the table", "which has no descriptor:")
}

func TestCheckTransactionsReportsAnEntryThatWritesANullInAColumnThatDoesNotAllowNull(t *testing.T) {
	ops, commits, m := runScript(t, scriptRequests(), scriptOutcomes)
	commits = slices.Clone(commits)
	t0 := tableOf(t, m, "t0")
	a := commitOf(t, commits, 2)
	commits[a] = editEntry(t, commits[a], func(mutations []logentry.Mutation) []logentry.Mutation {
		for i, eff := range mutations {
			if p, ok := eff.(logentry.TablePut); ok && catalog.RowSpan(t0.ID).Contains(p.Key) {
				mutations[i] = logentry.TablePut{Key: p.Key, Value: withNull(t, t0, p.Key, p.Value, "w")}
				break
			}
		}
		return mutations
	})
	vs, err := CheckTransactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	stateReports(t, vs, "the committed entry at LSN", "has NULL in the columns w")
}

// linkedState returns a state with the table customers, and the table
// invoices, whose link customer names the rows of customers, with the
// customer 1 and the invoice 10 of the customer 1.
func linkedState(t *testing.T) (Model, *catalog.Table) {
	t.Helper()
	m := Model{Tables: map[string]string{}}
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
	if _, err := invoices.AddLink("customer_link", []catalog.ColumnID{linkCol}, 2, catalog.PublicName, "public.customers", true); err != nil {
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
func putRow(t *testing.T, m Model, def *catalog.Table, values ...types.Value) {
	t.Helper()
	var rowID uint64
	if catalog.HasRowIDs(def) {
		rowID = uint64(values[0].AsInt64())
	}
	key, value, err := access.Table{TableRef: catalog.TableRef{Def: def}}.EncodeRowWithID(values, rowID)
	if err != nil {
		t.Fatal(err)
	}
	m.Tables[string(key)] = string(value)
	ukeys, err := access.Table{TableRef: catalog.TableRef{Def: def}}.UniqueKeys(values)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range ukeys {
		m.Tables[string(k)] = ""
	}
	if catalog.HasRowIDs(def) {
		be, err := access.Table{TableRef: catalog.TableRef{Def: def}}.BitmapRowEntries(values, rowID)
		if err != nil {
			t.Fatal(err)
		}
		m.Tables[string(be.RowIDMapKey)] = string(be.PKBytes)
		off := keyspace.BitmapChunkOffset(rowID)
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
		_, kt, _, err := keyspace.DecodeTableRowPrefix(key, def.TenantTypeID())
		if err != nil {
			t.Fatal(err)
		}
		ctrKey, err := keyspace.RowIdCounterKey(uint64(def.ID), kt)
		if err != nil {
			t.Fatal(err)
		}
		highest := rowID
		if prevRaw, ok := m.Tables[string(ctrKey)]; ok {
			prev, err := access.DecodeRowIDCounter([]byte(prevRaw))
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
func ruledState(t *testing.T) (Model, *catalog.Table) {
	t.Helper()
	m := Model{Tables: map[string]string{}}
	def := catalog.NewTable(2)
	var cols []catalog.ColumnID
	for _, name := range []string{"id", "u", "c", "n"} {
		typ := types.Of(types.Int64)
		if name == "u" {
			typ = orNull(typ)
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
	if vs := CheckState(m); len(vs) > 0 {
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
	if vs := CheckState(m); len(vs) > 0 {
		t.Errorf("CheckState reported %v on two rows with NULL in a unique column, want none", vs)
	}
	putRow(t, m, def, types.Int64Value(5), types.Int64Value(1), types.Int64Value(0), types.Int64Value(5))
	stateReports(t, CheckState(m), "have the values", "of the unique constraint _u_key")
}

// A row on which the condition of a CHECK constraint is FALSE breaks TX-5.
func TestCheckStateReportsARowThatBreaksACheckConstraint(t *testing.T) {
	m, def := ruledState(t)
	putRow(t, m, def, types.Int64Value(3), types.Int64Value(3), types.Int64Value(0), types.Int64Value(-1))
	stateReports(t, CheckState(m), "breaks the CHECK constraint _n_check")
}

// A row without one of its entries breaks TX-5, and so does an entry that
// no row gives: an entry of an old value of an indexed column.
func TestCheckStateReportsAMissingEntryAndAnEntryOfNoRow(t *testing.T) {
	m, def := ruledState(t)
	values := []types.Value{types.Int64Value(1), types.Int64Value(1), types.Int64Value(0), types.Int64Value(5)}
	ukeys, err := access.Table{TableRef: catalog.TableRef{Def: def}}.UniqueKeys(values)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range ukeys {
		delete(m.Tables, string(k))
		stateReports(t, CheckState(m), "has no entry", "of the row")
		m.Tables[string(k)] = ""
	}
	be, err := access.Table{TableRef: catalog.TableRef{Def: def}}.BitmapRowEntries(values, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range be.ForwardKeys {
		saved := m.Tables[string(k)]
		delete(m.Tables, string(k))
		stateReports(t, CheckState(m), "has no entry", "of the row")
		m.Tables[string(k)] = saved
	}
	for _, rv := range be.Reverse {
		saved := m.Tables[string(rv.Key)]
		delete(m.Tables, string(rv.Key))
		stateReports(t, CheckState(m), "has no entry", "of the row")
		m.Tables[string(rv.Key)] = saved
	}
	savedMap := m.Tables[string(be.RowIDMapKey)]
	delete(m.Tables, string(be.RowIDMapKey))
	stateReports(t, CheckState(m), "has no row_id_map entry")
	m.Tables[string(be.RowIDMapKey)] = savedMap

	key, value, err := access.Table{TableRef: catalog.TableRef{Def: def}}.EncodeRowWithID([]types.Value{types.Int64Value(1), types.Int64Value(1), types.Int64Value(2), types.Int64Value(5)}, 1)
	if err != nil {
		t.Fatal(err)
	}
	m.Tables[string(key)] = string(value)
	stateReports(t, CheckState(m), "has no entry", "of the row")
}

// A value of a link that names a row of its target holds TX-5, and a value
// that names no row breaks it.
func TestCheckStateReportsALinkToNoRow(t *testing.T) {
	m, customers := linkedState(t)
	if vs := CheckState(m); len(vs) > 0 {
		t.Errorf("CheckState reported %v on a link to a row, want none", vs)
	}
	key, err := access.Table{TableRef: catalog.TableRef{Def: customers}}.RowKey([]types.Value{types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	delete(m.Tables, string(key))
	stateReports(t, CheckState(m), "the link customer_link of the row", "of the table 3 names the row", "which does not exist")
}

// bitmapArrayState returns a clean Model containing an unindexed SHARED table
// "plain", which has no row IDs, an unindexed GLOBAL table "notes" holding
// one row with the row ID 1, and a multi-index bitmap table "items" (with
// scalar INDEX (cat) and Array(STRING) INDEX (tags)) holding two rows with
// row IDs 1 and 2.
func bitmapArrayState(t *testing.T) (Model, *catalog.Table, *catalog.Table, *catalog.Table) {
	t.Helper()
	m := Model{Tables: map[string]string{}}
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
	if vs := CheckState(m); len(vs) > 0 {
		t.Fatalf("CheckState on clean bitmapArrayState reported %v, want none", vs)
	}
	return m, plain, notes, items
}

func TestCheckStateBitmapIndexFalsification(t *testing.T) {
	base, plain, notes, items := bitmapArrayState(t)
	row1 := []types.Value{types.Int64Value(1), types.Int64Value(7), types.ArrayValue([]types.Value{types.StringValue("a"), types.StringValue("b")})}
	be1, err := access.Table{TableRef: catalog.TableRef{Def: items}}.BitmapRowEntries(row1, 1)
	if err != nil {
		t.Fatal(err)
	}
	ctrKey, err := keyspace.RowIdCounterKey(uint64(items.ID), keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	clone := func() Model {
		return Model{Tables: maps.Clone(base.Tables)}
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
		stateReports(t, CheckState(m), "forward bitmap entry", "has offsets")
	})

	t.Run("extra 0x00 bit", func(t *testing.T) {
		m := clone()
		fk := string(be1.ForwardKeys[0])
		next, err := bitmap.ApplyChunk([]byte(m.Tables[fk]), []uint16{99}, nil)
		if err != nil {
			t.Fatal(err)
		}
		m.Tables[fk] = string(next)
		stateReports(t, CheckState(m), "forward bitmap entry", "has offsets")
	})

	t.Run("non-canonical 4096-bit chunk", func(t *testing.T) {
		m := clone()
		fk := string(be1.ForwardKeys[0])
		// Encode 2 bits as a 513-byte TagBitmap instead of canonical TagArray.
		nonCanon := make([]byte, bitmap.ChunkBitmapEncodedBytes)
		nonCanon[0] = bitmap.TagBitmap
		nonCanon[1] = (1 << 1) | (1 << 2)
		m.Tables[fk] = string(nonCanon)
		stateReports(t, CheckState(m), "forward bitmap entry", "does not decode")
	})

	t.Run("stale 0x01 reverse value on scalar and array indexes", func(t *testing.T) {
		for _, rv := range be1.Reverse {
			m := clone()
			m.Tables[string(rv.Key)] = string(append(slices.Clone(rv.Value), 0x00))
			stateReports(t, CheckState(m), "reverse bitmap entry", "holds")
		}
	})

	t.Run("mismatched row_id_map payload", func(t *testing.T) {
		m := clone()
		m.Tables[string(be1.RowIDMapKey)] = "wrong-pk"
		stateReports(t, CheckState(m), "row_id_map entry", "holds")
	})

	t.Run("extra dangling row_id_map entry", func(t *testing.T) {
		m := clone()
		extra, err := keyspace.RowIdMapKey(uint64(items.ID), keyspace.NoTenant(), 99)
		if err != nil {
			t.Fatal(err)
		}
		m.Tables[string(extra)] = string(be1.PKBytes)
		stateReports(t, CheckState(m), "has the row_id_map entry", "which no row of the table gives")
	})

	t.Run("lowered row_id_counter below max live row_id", func(t *testing.T) {
		m := clone()
		low, err := proto.Marshal(&internalv1.RowIdCounter{HighestRowId: 1})
		if err != nil {
			t.Fatal(err)
		}
		m.Tables[string(ctrKey)] = string(low)
		stateReports(t, CheckState(m), "row_id_counter entry", "below max live row_id 2")
	})

	t.Run("missing row_id_counter", func(t *testing.T) {
		m := clone()
		delete(m.Tables, string(ctrKey))
		stateReports(t, CheckState(m), "no row_id_counter entry")
	})

	t.Run("unindexed SHARED table row carrying non-zero row_id tag", func(t *testing.T) {
		m := clone()
		k, v, err := access.Table{TableRef: catalog.TableRef{Def: plain}}.EncodeRowWithID([]types.Value{types.Int64Value(1), types.Int64Value(10)}, 1)
		if err != nil {
			t.Fatal(err)
		}
		m.Tables[string(k)] = string(v)
		stateReports(t, CheckState(m), "table 10, which has no row IDs, has non-zero internal row ID 1")
	})

	t.Run("unindexed SHARED table with stray row_id_counter or row_id_map", func(t *testing.T) {
		m := clone()
		ck, err := keyspace.RowIdCounterKey(uint64(plain.ID), keyspace.NoTenant())
		if err != nil {
			t.Fatal(err)
		}
		val, err := proto.Marshal(&internalv1.RowIdCounter{HighestRowId: 1})
		if err != nil {
			t.Fatal(err)
		}
		m.Tables[string(ck)] = string(val)
		stateReports(t, CheckState(m), "table 10, which has no row IDs, has row_id_counter")

		m2 := clone()
		mk, err := keyspace.RowIdMapKey(uint64(plain.ID), keyspace.NoTenant(), 1)
		if err != nil {
			t.Fatal(err)
		}
		m2.Tables[string(mk)] = "pk"
		stateReports(t, CheckState(m2), "table 10, which has no row IDs, has row_id_map")
	})

	t.Run("unindexed GLOBAL table row without a row_id tag", func(t *testing.T) {
		m := clone()
		k, v, err := access.Table{TableRef: catalog.TableRef{Def: notes}}.EncodeRow([]types.Value{types.Int64Value(1), types.Int64Value(10)})
		if err != nil {
			t.Fatal(err)
		}
		m.Tables[string(k)] = string(v)
		stateReports(t, CheckState(m), "of the table 12 has no internal row ID")
	})

	t.Run("unindexed GLOBAL table without its row_id_map entry or row_id_counter", func(t *testing.T) {
		mk, err := keyspace.RowIdMapKey(uint64(notes.ID), keyspace.NoTenant(), 1)
		if err != nil {
			t.Fatal(err)
		}
		m := clone()
		delete(m.Tables, string(mk))
		stateReports(t, CheckState(m), "the table 12 has no row_id_map entry")

		ck, err := keyspace.RowIdCounterKey(uint64(notes.ID), keyspace.NoTenant())
		if err != nil {
			t.Fatal(err)
		}
		m2 := clone()
		delete(m2.Tables, string(ck))
		stateReports(t, CheckState(m2), "the table 12 has live rows up to row_id 1 and no row_id_counter entry")
	})

	t.Run("leftover row_id_counter and row_id_map with no descriptor", func(t *testing.T) {
		m := clone()
		ghostCtr, err := keyspace.RowIdCounterKey(999, keyspace.NoTenant())
		if err != nil {
			t.Fatal(err)
		}
		m.Tables[string(ghostCtr)] = m.Tables[string(ctrKey)]
		stateReports(t, CheckState(m), "row_id_counter key", "of the table 999, which has no descriptor")

		m2 := clone()
		ghostMap, err := keyspace.RowIdMapKey(999, keyspace.NoTenant(), 1)
		if err != nil {
			t.Fatal(err)
		}
		m2.Tables[string(ghostMap)] = "pk"
		stateReports(t, CheckState(m2), "row_id_map key", "of the table 999, which has no descriptor")
	})
}

func TestCheckStateStreamFalsification(t *testing.T) {
	reqs := []txOp{
		{method: MethodExecuteTx, steps: []Step{
			{SQL: createTenantType},
			{SQL: createMarkerTable},
			{SQL: createTenantMarkerTable},
			{SQL: "CREATE TYPE " + nomCodeType + " AS STRING"}, {SQL: createRuleTables[0]},
			{SQL: globalKeepSpec.create()},
		}, key: ddlMarkerKey(1)},
		{method: MethodExecuteTx, steps: []Step{
			{SQL: "EMIT INTO " + globalKeepStream + " (type, payload) VALUES ($p1, $p2)", Params: []Value{StringValue("order.created"), BytesValue([]byte("e1.0;ok"))}},
			{SQL: "INSERT INTO " + markerTable + " (id) VALUES ($p1)", Params: []Value{Int64Value(1)}},
		}},
	}
	_, _, base := runScript(t, reqs, []Outcome{OK, OK})
	if vs := CheckState(base); len(vs) > 0 {
		t.Fatalf("CheckState on a clean state reported %v, want none", vs)
	}
	keepTarget, err := catalog.DecodeNameTarget([]byte(base.Tables[string(catalog.NameKey(catalog.PublicID, globalKeepStream))]))
	if err != nil {
		t.Fatal(err)
	}
	keepID := logentry.StreamID(keepTarget.ID)

	clone := func() Model {
		st := make(map[logentry.StreamID][]StreamEvent, len(base.Streams))
		for k, v := range base.Streams {
			st[k] = slices.Clone(v)
		}
		return Model{Tables: maps.Clone(base.Tables), Streams: st}
	}

	t.Run("orphan stream keys, bad stream event, and missing Stream layer event", func(t *testing.T) {
		m := clone()
		m.Streams[999] = []StreamEvent{{Pos: 0, Data: "x"}}
		stateReports(t, CheckState(m), "stream layer has stream 999, which has no descriptor")

		m2 := clone()
		m2.Tables[string(keyspace.StreamEndKey(999))] = "x"
		stateReports(t, CheckState(m2), "stream_end key", "stream 999, which has no descriptor")

		m3 := clone()
		m3.Streams[keepID] = append(m3.Streams[keepID], StreamEvent{Pos: 99, Data: "not-protobuf"})
		stateReports(t, CheckState(m3), "does not decode")

		m4 := clone()
		m4.Streams[keepID] = nil
		stateReports(t, CheckState(m4), "missing from the Stream layer")
	})
}
