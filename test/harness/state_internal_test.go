package harness

import (
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/logentry"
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
	customers.AddIncomingLink(catalog.IncomingLink{Table: 3, Column: 2, TableName: "public.invoices"})
	invoices := catalog.NewTable(3)
	if id, err = invoices.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	link, err := invoices.AddColumn("customer", types.RefOf(types.RefTarget{ID: 2, Name: "public.customers"}, types.Of(types.Int64)))
	if err != nil {
		t.Fatal(err)
	}
	if err := invoices.SetPrimaryKey("_pkey", []catalog.ColumnID{id}); err != nil {
		t.Fatal(err)
	}
	if err := invoices.AddRefKey(link); err != nil {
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
	stateReports(t, CheckState(m), "the column customer of the row", "of the table 3 names the row", "which does not exist")
}
