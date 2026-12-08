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
	"github.com/osmiadb/osmia/internal/storage/columnar"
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
	row, err := access.Table{Def: tbl}.DecodeRow(key, value)
	if err != nil {
		t.Fatal(err)
	}
	i, ok := tbl.ColumnIndexByName(col)
	if !ok {
		t.Fatalf("the table %d has no column %s", tbl.ID, col)
	}
	row[i] = types.Null()
	_, out, err := access.Table{Def: nullable(tbl)}.EncodeRow(row)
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
	key, err := access.Table{Def: t0}.RowKey([]types.Value{types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	m.Tables[string(key)] = string(withNull(t, t0, key, []byte(m.Tables[string(key)]), "n"))
	stateReports(t, CheckState(m), "of the table t0 has NULL in the columns n")
}

func TestCheckStateReportsARowWhoseKeyIsNotAPrimaryKey(t *testing.T) {
	m := scriptState(t)
	t0 := tableOf(t, m, "t0")
	key, err := access.Table{Def: t0}.RowKey([]types.Value{types.Int64Value(1)})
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
			if p, ok := eff.(logentry.TablePut); ok && access.RowSpan(t0.ID).Contains(p.Key) {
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
	customers.AddIncomingTableLink(catalog.IncomingTableLink{Table: 3, Link: 1, TableName: "public.invoices", LinkName: "customer_link"})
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
	if _, err := invoices.AddLinkAutoIndex(linkCol); err != nil {
		t.Fatal(err)
	}
	if _, err := invoices.AddLink("customer_link", []catalog.ColumnID{linkCol}, 2, catalog.PublicName, "public.customers"); err != nil {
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
// and single-column bitmap entries.
func putRow(t *testing.T, m Model, def *catalog.Table, values ...types.Value) {
	t.Helper()
	var rowID uint64
	if access.HasBitmapIndexes(def) {
		rowID = uint64(values[0].AsInt64())
	}
	key, value, err := access.Table{Def: def}.EncodeRowWithID(values, rowID)
	if err != nil {
		t.Fatal(err)
	}
	m.Tables[string(key)] = string(value)
	ukeys, err := access.Table{Def: def}.UniqueKeys(values)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range ukeys {
		m.Tables[string(k)] = ""
	}
	if access.HasBitmapIndexes(def) {
		be, err := access.Table{Def: def}.BitmapRowEntries(values, rowID)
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
		_, kt, _, err := keyspace.DecodeTableRowPrefix(key, def.HasTenant())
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
	putRow(t, m, def, types.Int64Value(3), types.NullOf(orNull(types.Of(types.Int64))), types.Int64Value(0), types.Int64Value(5))
	putRow(t, m, def, types.Int64Value(4), types.NullOf(orNull(types.Of(types.Int64))), types.Int64Value(0), types.Int64Value(5))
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
	ukeys, err := access.Table{Def: def}.UniqueKeys(values)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range ukeys {
		delete(m.Tables, string(k))
		stateReports(t, CheckState(m), "has no entry", "of the row")
		m.Tables[string(k)] = ""
	}
	be, err := access.Table{Def: def}.BitmapRowEntries(values, 1)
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

	key, value, err := access.Table{Def: def}.EncodeRowWithID([]types.Value{types.Int64Value(1), types.Int64Value(1), types.Int64Value(2), types.Int64Value(5)}, 1)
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
	key, err := access.Table{Def: customers}.RowKey([]types.Value{types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	delete(m.Tables, string(key))
	stateReports(t, CheckState(m), "the link customer_link of the row", "of the table 3 names the row", "which does not exist")
}

// bitmapArrayState returns a clean Model containing an unindexed table "plain"
// and a multi-index bitmap table "items" (with scalar INDEX (cat) and
// Array(STRING) INDEX (tags)) holding two rows with row IDs 1 and 2.
func bitmapArrayState(t *testing.T) (Model, *catalog.Table, *catalog.Table) {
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
	putTable("plain", plain)
	putRow(t, m, plain, types.Int64Value(1), types.Int64Value(10))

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
	return m, plain, items
}

func TestCheckStateBitmapIndexFalsification(t *testing.T) {
	base, plain, items := bitmapArrayState(t)
	row1 := []types.Value{types.Int64Value(1), types.Int64Value(7), types.ArrayValue([]types.Value{types.StringValue("a"), types.StringValue("b")})}
	be1, err := access.Table{Def: items}.BitmapRowEntries(row1, 1)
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

	t.Run("unindexed table row carrying non-zero row_id tag", func(t *testing.T) {
		m := clone()
		k, v, err := access.Table{Def: plain}.EncodeRowWithID([]types.Value{types.Int64Value(1), types.Int64Value(10)}, 1)
		if err != nil {
			t.Fatal(err)
		}
		m.Tables[string(k)] = string(v)
		stateReports(t, CheckState(m), "unindexed table 10 has non-zero internal row ID 1")
	})

	t.Run("unindexed table with stray row_id_counter or row_id_map", func(t *testing.T) {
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
		stateReports(t, CheckState(m), "unindexed table 10 has row_id_counter")

		m2 := clone()
		mk, err := keyspace.RowIdMapKey(uint64(plain.ID), keyspace.NoTenant(), 1)
		if err != nil {
			t.Fatal(err)
		}
		m2.Tables[string(mk)] = "pk"
		stateReports(t, CheckState(m2), "unindexed table 10 has row_id_map")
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

func TestCheckStateColumnarAndStreamFalsification(t *testing.T) {
	ts := TimestampValue(1_700_000_000, 0)
	aoSteps := createAppendOnlySteps()
	reqs := []txOp{
		{method: MethodExecuteTx, steps: []Step{
			{SQL: createMarkerTable},
			{SQL: createTenantMarkerTable},
			aoSteps[0], // ao
			aoSteps[1], // tnao
			{SQL: "CREATE STREAM " + keepStream + " (" + loadStreams[3].settings + ")"},
		}, key: ddlMarkerKey(1)},
		{method: MethodExecuteTx, steps: []Step{
			{SQL: "INSERT INTO " + aoTable + " (at, k, x, w, note) VALUES (?, ?, ?, ?, ?)", Params: []Value{ts, Int64Value(1), Float64Value(1.5), StringValue("w1"), NullValue()}},
			{SQL: "EMIT INTO " + keepStream + " TYPE ? PAYLOAD ?", Params: []Value{StringValue("order.created"), BytesValue([]byte("e1.0;ok"))}},
			{SQL: "INSERT INTO " + markerTable + " (id) VALUES (?)", Params: []Value{Int64Value(1)}},
		}},
		{method: MethodExecuteTx, tenant: "a", steps: []Step{
			{SQL: "INSERT INTO " + tnaoTable + " (at, k, x, w, note) VALUES (?, ?, ?, ?, ?)", Params: []Value{ts, Int64Value(2), Float64Value(2.5), StringValue("w2"), NullValue()}},
			markerStepIn("a", 2),
		}},
	}
	_, _, base := runScript(t, reqs, []Outcome{OK, OK, OK})
	if vs := CheckState(base); len(vs) > 0 {
		t.Fatalf("CheckState on clean 3-store state reported %v, want none", vs)
	}
	aoTbl := tableOf(t, base, aoTable)
	tnaoTbl := tableOf(t, base, tnaoTable)
	markerTbl := tableOf(t, base, markerTable)
	keepTarget, err := catalog.DecodeNameTarget([]byte(base.Tables[string(catalog.NameKey(catalog.PublicID, keepStream))]))
	if err != nil {
		t.Fatal(err)
	}
	keepID := logentry.StreamID(keepTarget.ID)

	clone := func() Model {
		col := make(map[uint64][]columnar.Row, len(base.Columnar))
		for k, v := range base.Columnar {
			col[k] = slices.Clone(v)
		}
		st := make(map[logentry.StreamID][]StreamEvent, len(base.Streams))
		for k, v := range base.Streams {
			st[k] = slices.Clone(v)
		}
		return Model{Tables: maps.Clone(base.Tables), Columnar: col, Streams: st}
	}

	aoSeqKey, err := keyspace.ColumnarSeqKey(uint64(aoTbl.ID), keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}

	t.Run("orphan columnar_seq and columnar rows", func(t *testing.T) {
		m := clone()
		ghostSeq, err := keyspace.ColumnarSeqKey(999, keyspace.NoTenant())
		if err != nil {
			t.Fatal(err)
		}
		m.Tables[string(ghostSeq)] = "\x08\x01"
		stateReports(t, CheckState(m), "columnar_seq key", "table 999, which has no descriptor")

		m2 := clone()
		stdSeq, err := keyspace.ColumnarSeqKey(uint64(markerTbl.ID), keyspace.NoTenant())
		if err != nil {
			t.Fatal(err)
		}
		m2.Tables[string(stdSeq)] = "\x08\x01"
		stateReports(t, CheckState(m2), "columnar_seq key", "standard table")

		m3 := clone()
		m3.Columnar[999] = []columnar.Row{{Seq: 1, Time: 100}}
		stateReports(t, CheckState(m3), "columnar store has 1 rows of the table 999, which has no descriptor")

		m4 := clone()
		m4.Columnar[uint64(markerTbl.ID)] = []columnar.Row{{Seq: 1, Time: 100}}
		stateReports(t, CheckState(m4), "columnar store has 1 rows of the standard table")
	})

	t.Run("Append-Only table with stray KV table_row", func(t *testing.T) {
		m := clone()
		span := keyspace.TableRowGroupSpan(uint64(aoTbl.ID))
		m.Tables[string(span.Start)+"\x01"] = "bad"
		stateReports(t, CheckState(m), "Append-Only table", "has KV table_row")
	})

	t.Run("missing or lowered columnar_seq", func(t *testing.T) {
		m := clone()
		delete(m.Tables, string(aoSeqKey))
		stateReports(t, CheckState(m), "no columnar_seq entry")

		m2 := clone()
		low, err := proto.Marshal(&internalv1.ColumnarSeqCounter{HighestSeq: 0})
		if err != nil {
			t.Fatal(err)
		}
		m2.Tables[string(aoSeqKey)] = string(low)
		stateReports(t, CheckState(m2), "below max live seq")
	})

	t.Run("duplicate seq and zero seq in columnar row", func(t *testing.T) {
		m := clone()
		r := m.Columnar[uint64(aoTbl.ID)][0]
		m.Columnar[uint64(aoTbl.ID)] = append(m.Columnar[uint64(aoTbl.ID)], r)
		stateReports(t, CheckState(m), "duplicate columnar sequence number")

		m2 := clone()
		m2.Columnar[uint64(aoTbl.ID)][0].Seq = 0
		stateReports(t, CheckState(m2), "has sequence number 0")
	})

	t.Run("columnar TIME INDEX mismatch and TENANT KEY mismatch", func(t *testing.T) {
		m := clone()
		m.Columnar[uint64(aoTbl.ID)][0].Time += 1
		stateReports(t, CheckState(m), "does not match row time")

		m2 := clone()
		m2.Columnar[uint64(tnaoTbl.ID)][0].Tenant = "other"
		stateReports(t, CheckState(m2), "does not match row tenant")
	})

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
