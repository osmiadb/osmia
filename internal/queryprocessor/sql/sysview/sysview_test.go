package sysview

import (
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
	"github.com/osmiadb/osmia/internal/tzdata"
	"github.com/osmiadb/osmia/internal/version"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }

// state is a state in memory: the keys of the catalog and of the tables.
// It is the access.Txn through which a test writes rows.
type state struct {
	keys   map[string][]byte
	rowIDs map[string]uint64
}

func newState() *state { return &state{keys: map[string][]byte{}, rowIDs: map[string]uint64{}} }

func (s *state) Append(*catalog.Table, []txn.Appended) error { return nil }
func (s *state) ScanColumnar(*catalog.Table, txn.ColumnarScan, func(txn.ColumnarBatch) error) error {
	return nil
}
func (s *state) TruncateColumnar(*catalog.Table, tenant.ID) error { return nil }
func (s *state) PurgeColumnar(tenant.ID) error                    { return nil }

func (s *state) Get(_ txn.Source, key []byte) ([]byte, bool, error) { return s.get(key) }

func (s *state) Scan(_ txn.Source, lower, upper []byte, fn func(key, value []byte) error) error {
	return s.scan(lower, upper, fn)
}

// get returns the value at key.
func (s *state) get(key []byte) ([]byte, bool, error) {
	v, ok := s.keys[string(key)]
	return v, ok, nil
}

// scan calls fn with each key from lower up to upper and its value.
func (s *state) scan(lower, upper []byte, fn func(key, value []byte) error) error {
	var in []string
	for k := range s.keys {
		if k >= string(lower) && (upper == nil || k < string(upper)) {
			in = append(in, k)
		}
	}
	slices.Sort(in)
	for _, k := range in {
		if err := fn([]byte(k), s.keys[k]); err != nil {
			return err
		}
	}
	return nil
}

func (s *state) Put(key, value []byte)                         { s.keys[string(key)] = value }
func (s *state) Delete(key []byte)                             { delete(s.keys, string(key)) }
func (s *state) PutRow(key, value []byte, _ txn.Rows)          { s.Put(key, value) }
func (s *state) DeleteRow(key []byte, _ txn.Rows)              { s.Delete(key) }
func (s *state) DeleteRange(_, _ []byte)                       {}
func (s *state) Wrote([]byte) bool                             { return false }
func (s *state) CatalogBytes() (int64, error)                  { return catalog.Scan(s.scan).Bytes() }
func (s *state) Lookup(key []byte) ([]byte, bool, error)       { return s.get(key) }
func (s *state) Require(txn.Precondition)                      {}
func (s *state) Truncated(*catalog.Table, tenant.ID)           {}
func (s *state) HasTruncated(catalog.ObjectID, tenant.ID) bool { return false }

func (s *state) ScanReverse(_ txn.Source, lower, upper []byte, fn func(key, value []byte) error) error {
	var in []string
	for k := range s.keys {
		if k >= string(lower) && (upper == nil || k < string(upper)) {
			in = append(in, k)
		}
	}
	slices.Sort(in)
	for i := len(in) - 1; i >= 0; i-- {
		if err := fn([]byte(in[i]), s.keys[in[i]]); err != nil {
			return err
		}
	}
	return nil
}

func (s *state) LookupRange(lower, upper []byte, fn func(key, value []byte) error) error {
	return s.scan(lower, upper, fn)
}

func (s *state) LookupRangeReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return s.ScanReverse(nil, lower, upper, fn)
}

func (s *state) RecordReadRange(txn.Source, []byte, []byte) error { return nil }
func (s *state) RecordReadKey(txn.Source, []byte) error           { return nil }

func (s *state) SetBitmapBit(chunkKey []byte, offset uint16) error {
	var ch bitmap.Chunk
	if raw, ok := s.keys[string(chunkKey)]; ok {
		var err error
		if ch, err = bitmap.DecodeChunk(raw); err != nil {
			return err
		}
	}
	ch.Set(offset)
	s.keys[string(chunkKey)] = ch.Encode()
	return nil
}

func (s *state) ClearBitmapBit(chunkKey []byte, offset uint16) error {
	raw, ok := s.keys[string(chunkKey)]
	if !ok {
		return nil
	}
	ch, err := bitmap.DecodeChunk(raw)
	if err != nil {
		return err
	}
	ch.Clear(offset)
	if ch.IsEmpty() {
		delete(s.keys, string(chunkKey))
	} else {
		s.keys[string(chunkKey)] = ch.Encode()
	}
	return nil
}

func (s *state) TakeRowID(tableID catalog.ObjectID, ten keyspace.Tenant) (uint64, error) {
	k, err := keyspace.RowIdCounterKey(uint64(tableID), ten)
	if err != nil {
		return 0, err
	}
	s.rowIDs[string(k)]++
	return s.rowIDs[string(k)], nil
}

// object writes the descriptor of d, and its name name in the namespace ns.
func (s *state) object(t *testing.T, ns catalog.ObjectID, name string, d catalog.Descriptor) {
	t.Helper()
	value, err := catalog.EncodeDescriptor(d)
	if err != nil {
		t.Fatal(err)
	}
	target, err := catalog.EncodeNameTarget(d.Object())
	if err != nil {
		t.Fatal(err)
	}
	s.Put(catalog.DescriptorKey(d.Object().ID), value)
	s.Put(catalog.NameKey(ns, name), target)
}

// rows writes the rows of the table def.
func (s *state) rows(t *testing.T, def *catalog.Table, rows ...[]types.Value) {
	t.Helper()
	tbl := access.Table{Def: def, Name: "the table of the test"}
	for _, values := range rows {
		row, err := access.Encode(tbl, values)
		if err != nil {
			t.Fatal(err)
		}
		if err := access.Apply(s, statementOf(t, nil), &tbl, "the rows", access.Change{New: &row}); err != nil {
			t.Fatal(err)
		}
	}
}

// statementOf returns the account of a statement of a transaction whose
// check returns expired, or nil when expired is nil.
func statementOf(t *testing.T, expired error) *account.Statement {
	return account.NewRequest(t.Context(), tenant.ID{}, account.User).Transaction(func() error { return expired }).Statement()
}

// context returns the context of a read of s by a transaction with the
// tenant ID tn, or none for "".
func (s *state) context(t *testing.T, tn string) *Context {
	t.Helper()
	var id tenant.ID
	if tn != "" {
		var err error
		if id, err = tenant.Parse(tn, "the tenant ID of the test"); err != nil {
			t.Fatal(err)
		}
	}
	return &Context{Catalog: catalog.Get(s.get), Look: s.scan, Tenant: id, Acct: statementOf(t, nil)}
}

// read returns the rows of the view v in c, each as its values in SQL.
func read(t *testing.T, v systemviews.View, c *Context) []string {
	t.Helper()
	var got []string
	err := Read(v, c, func(row []types.Value) error {
		if len(row) != len(v.Columns()) {
			t.Fatalf("a row of %s has %d values, and the view has %d columns", v, len(row), len(v.Columns()))
		}
		parts := make([]string, len(row))
		for i, x := range row {
			parts[i] = literal(t, x)
		}
		got = append(got, strings.Join(parts, " | "))
		return nil
	})
	if err != nil {
		t.Fatalf("read %s: %v", v, err)
	}
	return got
}

// literal returns the value x as SQL writes it: NULL, TRUE, FALSE, an
// integer, a string in quotes, or an Array. An INTERVAL and a TIMESTAMP are
// their microseconds, and a UUID its text.
func literal(t *testing.T, x types.Value) string {
	t.Helper()
	//exhaustive:ignore
	switch x.Kind() {
	case 0:
		return "NULL"
	case types.Bool:
		if x.AsBool() {
			return "TRUE"
		}
		return "FALSE"
	case types.Uint64:
		return fmt.Sprint(x.AsUint64())
	case types.String:
		return "'" + strings.ReplaceAll(x.AsString(), "'", "''") + "'"
	case types.Interval:
		return fmt.Sprintf("INTERVAL %d µs", x.AsInterval().Micros())
	case types.Timestamp:
		return fmt.Sprintf("TIMESTAMP %d µs", x.AsTimestamp().Micros())
	case types.UUID:
		return "UUID '" + x.AsUUID().String() + "'"
	case types.Array:
		elems := make([]string, len(x.Elems()))
		for i, e := range x.Elems() {
			elems[i] = literal(t, e)
		}
		return "[" + strings.Join(elems, ", ") + "]"
	}
	t.Fatalf("a view has a value of the kind %s", x.Kind())
	return ""
}

// The server reads the views of system.server, of the definitions, of the
// Streams, and of the Consumers, and no other view of the list.
func TestTheServerBuildsTheViewsOfTheServerAndOfTheDefinitions(t *testing.T) {
	built := []systemviews.View{
		systemviews.Server, systemviews.Schemas, systemviews.Types, systemviews.Tables, systemviews.TableTenants, systemviews.Columns, systemviews.Indexes, systemviews.Links, systemviews.Constraints,
		systemviews.Streams, systemviews.StreamTenants, systemviews.Consumers, systemviews.ConsumerTenants, systemviews.Inflight,
	}
	for _, v := range systemviews.All() {
		if got, want := Built(v), slices.Contains(built, v); got != want {
			t.Errorf("Built(%s) = %v, want %v", v, got, want)
		}
	}
	err := Read(systemviews.Jobs, newState().context(t, ""), func([]types.Value) error { return nil })
	if err == nil {
		t.Error("a read of a view that the server does not build succeeded")
	}
}

// testCatalog writes a catalog with the namespaces public and billing, and
// the namespace zeta with no table, and returns the tables:
//
//	public.accounts (tn STRING, id INT64, note Nullable(STRING) DEFAULT 'x',
//	  n INT64 AUTO_INCREMENT, TENANT KEY (tn), PRIMARY KEY (id)), with two rows
//	  of the tenant a and one of b
//	public.empty (id INT64, PRIMARY KEY (id))
//	billing.invoices (id INT64, total Nullable(DECIMAL(12, 2)), tags
//	  Array(STRING), doubled INT64 AS (id * 2) STORED, CONSTRAINT invoices_pk
//	  PRIMARY KEY (id), INDEX by_total (total DESC, id), INDEX by_tags (tags),
//	  UNIQUE (total, id), CONSTRAINT positive CHECK (total > 0)), with one row
func testCatalog(t *testing.T) (*state, []*catalog.Table) {
	t.Helper()
	s := newState()
	for _, ns := range []struct {
		name string
		id   catalog.ObjectID
	}{{catalog.PublicName, catalog.PublicID}, {"billing", 7}, {"zeta", 9}} {
		s.object(t, catalog.NoNamespace, ns.name, &catalog.Namespace{ID: ns.id})
	}
	accounts := catalog.NewTable(3)
	for _, c := range []struct {
		name string
		typ  types.Type
	}{{"tn", types.Of(types.String)}, {"id", types.Of(types.Int64)}, {"note", nullable(t, types.Of(types.String))}, {"n", types.Of(types.Int64)}} {
		if _, err := accounts.AddColumn(c.name, c.typ); err != nil {
			t.Fatal(err)
		}
	}
	accounts.Columns[2].Default = &catalog.Expression{SQL: "'x'"}
	accounts.Columns[3].AutoIncrement = true
	accounts.TenantColumn = 1
	if err := accounts.SetPrimaryKey("_pkey", []catalog.ColumnID{2}); err != nil {
		t.Fatal(err)
	}
	s.object(t, catalog.PublicID, "accounts", accounts)

	empty := catalog.NewTable(4)
	if _, err := empty.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := empty.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	s.object(t, catalog.PublicID, "empty", empty)

	invoices := catalog.NewTable(8)
	dec, err := types.DecimalOf(12, 2)
	if err != nil {
		t.Fatal(err)
	}
	arr, err := types.ArrayOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name string
		typ  types.Type
	}{{"id", types.Of(types.Int64)}, {"total", nullable(t, dec)}, {"tags", arr}, {"doubled", types.Of(types.Int64)}} {
		if _, err := invoices.AddColumn(c.name, c.typ); err != nil {
			t.Fatal(err)
		}
	}
	invoices.Columns[3].Generated = &catalog.Expression{SQL: "id * 2"}
	if err := invoices.SetPrimaryKey("invoices_pk", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := invoices.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	if _, err := invoices.AddIndex(3); err != nil {
		t.Fatal(err)
	}
	if _, err := invoices.AddUnique("_total_key", []catalog.ColumnID{2, 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := invoices.AddCheck("positive", catalog.Expression{SQL: "total > 0"}); err != nil {
		t.Fatal(err)
	}
	s.object(t, 7, "invoices", invoices)

	row := func(tn string, id int64) []types.Value {
		return []types.Value{types.StringValue(tn), types.Int64Value(id), types.Null(), types.Int64Value(id)}
	}
	s.rows(t, accounts, row("b", 1), row("a", 2), row("a", 3))
	s.rows(t, invoices, []types.Value{types.Int64Value(1), types.Null(), types.ArrayValue([]types.Value{types.StringValue("q"), types.StringValue("r")}), types.Int64Value(2)})
	return s, []*catalog.Table{accounts, empty, invoices}
}

// nullable returns the type typ with NULL.
func nullable(t *testing.T, typ types.Type) types.Type {
	t.Helper()
	n, err := types.NullableOf(typ)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// The views of the definitions list each namespace, table, column, index,
// and constraint of the catalog, with the names, the types as a statement
// writes them, the expressions as their SQL text, the columns of the keys
// in their order, and the key versions. system.schemas has the namespace
// system among the others. A namespace with no table has no row in the
// other views.
func TestTheViewsOfTheDefinitionsListTheCatalog(t *testing.T) {
	s, tables := testCatalog(t)
	c := s.context(t, "")
	for _, tc := range []struct {
		view systemviews.View
		want []string
	}{
		{systemviews.Schemas, []string{
			"'billing' | FALSE", "'public' | TRUE", "'system' | TRUE", "'zeta' | FALSE",
		}},
		{systemviews.Columns, []string{
			"'billing' | 'invoices' | 'id' | 1 | 'INT64' | NULL | NULL | FALSE",
			"'billing' | 'invoices' | 'total' | 2 | 'Nullable(DECIMAL(12, 2))' | NULL | NULL | FALSE",
			"'billing' | 'invoices' | 'tags' | 3 | 'Array(STRING)' | NULL | NULL | FALSE",
			"'billing' | 'invoices' | 'doubled' | 4 | 'INT64' | NULL | 'id * 2' | FALSE",
			"'public' | 'accounts' | 'tn' | 1 | 'STRING' | NULL | NULL | FALSE",
			"'public' | 'accounts' | 'id' | 2 | 'INT64' | NULL | NULL | FALSE",
			"'public' | 'accounts' | 'note' | 3 | 'Nullable(STRING)' | '''x''' | NULL | FALSE",
			"'public' | 'accounts' | 'n' | 4 | 'INT64' | NULL | NULL | TRUE",
			"'public' | 'empty' | 'id' | 1 | 'INT64' | NULL | NULL | FALSE",
		}},
		{systemviews.Indexes, []string{
			"'billing' | 'invoices' | 'tags' | TRUE | 1 | TRUE | FALSE",
			"'billing' | 'invoices' | 'total' | FALSE | 1 | TRUE | FALSE",
		}},
		{systemviews.Constraints, []string{
			"'billing' | 'invoices' | 'invoices_pk' | 'PRIMARY_KEY' | 'id' | 1",
			"'billing' | 'invoices' | '_total_key' | 'UNIQUE' | 'total, id' | 1",
			"'billing' | 'invoices' | 'positive' | 'CHECK' | 'total > 0' | NULL",
			"'public' | 'accounts' | '_pkey' | 'PRIMARY_KEY' | 'id' | 1",
			"'public' | 'empty' | '_pkey' | 'PRIMARY_KEY' | 'id' | 1",
		}},
	} {
		if got := read(t, tc.view, c); !slices.Equal(got, tc.want) {
			t.Errorf("%s has the rows\n%s\nwant\n%s", tc.view, strings.Join(got, "\n"), strings.Join(tc.want, "\n"))
		}
	}

	sizes := map[string]access.Size{}
	for i, name := range []string{"accounts", "empty", "invoices"} {
		size, err := access.TableSize(s.scan, statementOf(t, nil), tables[i])
		if err != nil {
			t.Fatal(err)
		}
		sizes[name] = size
	}
	want := []string{
		fmt.Sprintf("'billing' | 'invoices' | NULL | 1 | %d | 'STANDARD' | NULL | NULL | FALSE", sizes["invoices"].Bytes),
		fmt.Sprintf("'public' | 'accounts' | 'tn' | 3 | %d | 'STANDARD' | NULL | NULL | FALSE", sizes["accounts"].Bytes),
		"'public' | 'empty' | NULL | 0 | 0 | 'STANDARD' | NULL | NULL | FALSE",
	}
	if got := read(t, systemviews.Tables, c); !slices.Equal(got, want) || sizes["invoices"].Bytes == 0 {
		t.Errorf("system.tables has the rows\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// system.table_tenants has a row for each tenant with rows in each table
// with a tenant column, and the sizes of the tenants of a table add up to
// the size of the table in system.tables. A transaction with a tenant ID
// sees the row of its tenant alone, and system.tables still shows the
// whole table to it.
func TestTheTenantsOfATableAddUpToTheTable(t *testing.T) {
	s, tables := testCatalog(t)
	var sum uint64
	err := Read(systemviews.TableTenants, s.context(t, ""), func(row []types.Value) error {
		sum += row[4].AsUint64()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	total, err := access.TableSize(s.scan, statementOf(t, nil), tables[0])
	if err != nil {
		t.Fatal(err)
	}
	if sum != total.Bytes {
		t.Errorf("the sizes of the tenants of accounts add up to %d bytes, and the table has %d", sum, total.Bytes)
	}
	got := read(t, systemviews.TableTenants, s.context(t, ""))
	sorted := slices.Clone(got)
	slices.Sort(sorted)
	if len(sorted) != 2 || !strings.HasPrefix(sorted[0], "'public' | 'accounts' | 'a' | 2 | ") || !strings.HasPrefix(sorted[1], "'public' | 'accounts' | 'b' | 1 | ") {
		t.Errorf("system.table_tenants has the rows %q, want the tenant a with 2 rows and b with 1", got)
	}
	if one := read(t, systemviews.TableTenants, s.context(t, "a")); !slices.Equal(one, sorted[:1]) {
		t.Errorf("the tenant a sees the rows %q of system.table_tenants, want %q", one, sorted[:1])
	}
	if none := read(t, systemviews.TableTenants, s.context(t, "c")); len(none) != 0 {
		t.Errorf("a tenant with no row sees the rows %q of system.table_tenants, want none", none)
	}
	if all, tn := read(t, systemviews.Tables, s.context(t, "")), read(t, systemviews.Tables, s.context(t, "a")); !slices.Equal(all, tn) {
		t.Errorf("the tenant a sees the rows %q of system.tables, want the rows of every tenant %q", tn, all)
	}
}

// The rule of a view per tenant drops each row of another tenant, and each
// row with no tenant, for a transaction with a tenant ID, whatever its
// reader passes. A transaction without one, and a view of another rule,
// see each row.
func TestATransactionWithATenantIDSeesTheRowsOfItsTenant(t *testing.T) {
	a, err := tenant.Parse("a", "the tenant ID of the test")
	if err != nil {
		t.Fatal(err)
	}
	rows := [][]types.Value{
		{types.StringValue("s"), types.StringValue("x"), types.StringValue("a")},
		{types.StringValue("s"), types.StringValue("x"), types.StringValue("b")},
		{types.StringValue("s"), types.StringValue("x"), types.Null()},
		{types.StringValue("s"), types.StringValue("y"), types.StringValue("a")},
	}
	pass := func(v systemviews.View, tn tenant.ID) int {
		t.Helper()
		n := 0
		yield, err := visible(v, tn, func([]types.Value) error { n++; return nil })
		if err != nil {
			t.Fatal(err)
		}
		for _, row := range rows {
			if err := yield(row); err != nil {
				t.Fatal(err)
			}
		}
		return n
	}
	// The column tenant of stream_tenants is the third, as in the rows.
	if got := pass(systemviews.StreamTenants, a); got != 2 {
		t.Errorf("the tenant a sees %d rows of a view per tenant, want its 2 rows", got)
	}
	if got := pass(systemviews.StreamTenants, tenant.ID{}); got != len(rows) {
		t.Errorf("a transaction without a tenant ID sees %d rows of a view per tenant, want %d", got, len(rows))
	}
	if got := pass(systemviews.Tables, a); got != len(rows) {
		t.Errorf("the tenant a sees %d rows of a view of totals, want %d", got, len(rows))
	}
}

// system.server has one row, with the versions of the build, and the state
// of the server: the free space that the server measures, NULL in memory,
// whether it runs in memory, and its memory limit, NULL with no limit. A
// failure to measure the free space fails the read.
func TestSystemServerShowsTheBuildAndTheServer(t *testing.T) {
	c := newState().context(t, "")
	c.Server = Server{MemoryLimit: 1 << 30, DiskFree: func() (uint64, error) { return 12345, nil }}
	got := read(t, systemviews.Server, c)
	want := fmt.Sprintf("'%s' | %d | %d | TRUE | '%s' | '%s' | '%s' | 12345 | 0 | FALSE | 0 | NULL | FALSE | %d",
		version.String(), version.FormatVersion(), version.FeatureLevel(), version.String(), tzdata.Version(), version.UnicodeVersion(), 1<<30)
	if !slices.Equal(got, []string{want}) {
		t.Errorf("system.server has the rows %q, want %q", got, want)
	}
	for _, limit := range []int64{0, math.MaxInt64} {
		c.Server = Server{InMemory: true, MemoryLimit: limit}
		got := read(t, systemviews.Server, c)
		if len(got) != 1 || !strings.HasSuffix(got[0], " | NULL | 0 | FALSE | 0 | NULL | TRUE | NULL") {
			t.Errorf("system.server in memory with the limit %d has the rows %q, want no free space, TRUE in memory, and no limit", limit, got)
		}
	}
	broken := errors.New("statfs failed")
	c.Server = Server{DiskFree: func() (uint64, error) { return 0, broken }}
	if err := Read(systemviews.Server, c, func([]types.Value) error { return nil }); !errors.Is(err, broken) {
		t.Errorf("a read of system.server when the free space cannot be measured = %v, want its error", err)
	}
}

// A read passes each key of the catalog and of the tables through the
// account of the statement, so a read over many names or many rows stops
// with the failure of the transaction. An error of the receiver of the rows
// stops the read too.
func TestAReadStopsWhenTheTransactionFails(t *testing.T) {
	expired := dberr.New(reasons.SnapshotExpired, "the transaction held its snapshot past the limit")
	s, _ := testCatalog(t)
	for i := range 1100 {
		s.object(t, catalog.NoNamespace, fmt.Sprintf("ns_%04d", i), &catalog.Namespace{ID: catalog.ObjectID(100 + i)})
	}
	c := s.context(t, "")
	c.Acct = statementOf(t, expired)
	err := Read(systemviews.Schemas, c, func([]types.Value) error { return nil })
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.SnapshotExpired {
		t.Errorf("a read of system.schemas over many names in a transaction that failed = %v, want SNAPSHOT_EXPIRED", err)
	}

	s, tables := testCatalog(t)
	rows := make([][]types.Value, 1100)
	for i := range rows {
		rows[i] = []types.Value{types.Int64Value(int64(i))}
	}
	s.rows(t, tables[1], rows...)
	c = s.context(t, "")
	c.Acct = statementOf(t, expired)
	err = Read(systemviews.Tables, c, func([]types.Value) error { return nil })
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.SnapshotExpired {
		t.Errorf("a read of system.tables over many rows in a transaction that failed = %v, want SNAPSHOT_EXPIRED", err)
	}

	stop := errors.New("stop")
	for _, v := range []systemviews.View{systemviews.Server, systemviews.Schemas, systemviews.Tables, systemviews.TableTenants, systemviews.Columns, systemviews.Indexes, systemviews.Constraints} {
		n := 0
		if err := Read(v, s.context(t, ""), func([]types.Value) error { n++; return stop }); !errors.Is(err, stop) || n != 1 {
			t.Errorf("a read of %s whose receiver fails = %v after %d rows, want the error of the receiver after 1 row", v, err, n)
		}
	}
}

func TestSystemLookupAggregatesTableSizesAcrossShards(t *testing.T) {
	meta, tables := testCatalog(t)
	accounts, invoices := tables[0], tables[2]
	shard0 := newState()
	shard0.rows(t, invoices, []types.Value{types.Int64Value(1), types.Null(), types.ArrayValue([]types.Value{types.StringValue("a")}), types.Int64Value(2)})
	shard1 := newState()
	shard1.rows(t, accounts, []types.Value{types.StringValue("a"), types.Int64Value(10), types.Null(), types.Int64Value(1)})
	shard2 := newState()
	shard2.rows(t, accounts,
		[]types.Value{types.StringValue("b"), types.Int64Value(20), types.Null(), types.Int64Value(1)},
		[]types.Value{types.StringValue("b"), types.Int64Value(21), types.Null(), types.Int64Value(2)},
	)

	// Clear table data from meta so only SystemLookup provides shard data.
	emptyMeta := newState()
	for _, ns := range []struct {
		name string
		id   catalog.ObjectID
	}{{catalog.PublicName, catalog.PublicID}, {"billing", 7}} {
		emptyMeta.object(t, catalog.NoNamespace, ns.name, &catalog.Namespace{ID: ns.id})
	}
	emptyMeta.object(t, catalog.PublicID, "accounts", accounts)
	emptyMeta.object(t, catalog.PublicID, "empty", tables[1])
	emptyMeta.object(t, 7, "invoices", invoices)
	_ = meta

	c := emptyMeta.context(t, "a")
	c.SystemLookup = func(tbl *catalog.Table, lower, upper []byte, fn func(key, value []byte) error) error {
		if !tbl.HasTenant() {
			return shard0.scan(lower, upper, fn)
		}
		if err := shard1.scan(lower, upper, fn); err != nil {
			return err
		}
		return shard2.scan(lower, upper, fn)
	}

	s0, err := access.TableSize(shard0.scan, statementOf(t, nil), invoices)
	if err != nil {
		t.Fatal(err)
	}
	s1, err := access.TableSize(shard1.scan, statementOf(t, nil), accounts)
	if err != nil {
		t.Fatal(err)
	}
	s2, err := access.TableSize(shard2.scan, statementOf(t, nil), accounts)
	if err != nil {
		t.Fatal(err)
	}

	got := read(t, systemviews.Tables, c)
	want := []string{
		fmt.Sprintf("'billing' | 'invoices' | NULL | %d | %d | 'STANDARD' | NULL | NULL | FALSE", s0.Rows, s0.Bytes),
		fmt.Sprintf("'public' | 'accounts' | 'tn' | %d | %d | 'STANDARD' | NULL | NULL | FALSE", s1.Rows+s2.Rows, s1.Bytes+s2.Bytes),
		"'public' | 'empty' | NULL | 0 | 0 | 'STANDARD' | NULL | NULL | FALSE",
	}
	if !slices.Equal(got, want) {
		t.Errorf("system.tables with SystemLookup =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestNominalTypesLinksSharedAndAutoIndexesInSystemViews(t *testing.T) {
	s := newState()
	const billingID catalog.ObjectID = 2
	s.object(t, catalog.NoNamespace, catalog.PublicName, &catalog.Namespace{ID: catalog.PublicID})
	s.object(t, catalog.NoNamespace, "billing", &catalog.Namespace{ID: billingID})

	dec12, err := types.DecimalOf(12, 2)
	if err != nil {
		t.Fatal(err)
	}
	planID := &catalog.NominalType{ID: 10, Base: types.Of(types.String)}
	taskID := &catalog.NominalType{ID: 11, Base: types.Of(types.UUID)}
	amount := &catalog.NominalType{ID: 12, Base: dec12}
	s.object(t, catalog.PublicID, "plan_id", planID)
	s.object(t, catalog.PublicID, "task_id", taskID)
	s.object(t, billingID, "amount", amount)

	planType := types.NominalOf(types.NominalTarget{ID: uint64(planID.ID), Schema: "public", Name: "plan_id"}, planID.Base)
	taskType := types.NominalOf(types.NominalTarget{ID: uint64(taskID.ID), Schema: "public", Name: "task_id"}, taskID.Base)
	amountType := types.NominalOf(types.NominalTarget{ID: uint64(amount.ID), Schema: "billing", Name: "amount"}, amount.Base)

	plans := catalog.NewTable(20)
	plans.Shared = true
	_, _ = plans.AddColumn("id", planType)
	_ = plans.SetPrimaryKey("_pkey", []catalog.ColumnID{1})
	s.object(t, catalog.PublicID, "plans", plans)

	orders := catalog.NewTable(21)
	_, _ = orders.AddColumn("id", taskType)
	_, _ = orders.AddColumn("plan", planType)
	_, _ = orders.AddColumn("backup_plan", planType)
	_, _ = orders.AddColumn("total", amountType)
	_ = orders.SetPrimaryKey("_pkey", []catalog.ColumnID{1})
	// Explicit + link-auto shared index on plan (col 2), auto-only index on backup_plan (col 3), explicit-only index on total (col 4).
	if _, err := orders.AddLink("z_backup", []catalog.ColumnID{3}, plans.ID, "public", "plans"); err != nil {
		t.Fatal(err)
	}
	if _, err := orders.AddLink("a_plan", []catalog.ColumnID{2}, plans.ID, "public", "plans"); err != nil {
		t.Fatal(err)
	}
	if _, err := orders.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	if _, err := orders.AddLinkAutoIndex(3); err != nil {
		t.Fatal(err)
	}
	if _, err := orders.AddIndex(4); err != nil {
		t.Fatal(err)
	}
	s.object(t, billingID, "orders", orders)

	c := s.context(t, "")
	for _, tc := range []struct {
		view systemviews.View
		want []string
	}{
		{systemviews.Types, []string{
			"'billing' | 'amount' | 'DECIMAL(12, 2)'",
			"'public' | 'plan_id' | 'STRING'",
			"'public' | 'task_id' | 'UUID'",
		}},
		{systemviews.Tables, []string{
			"'billing' | 'orders' | NULL | 0 | 0 | 'STANDARD' | NULL | NULL | FALSE",
			"'public' | 'plans' | NULL | 0 | 0 | 'STANDARD' | NULL | NULL | TRUE",
		}},
		{systemviews.Columns, []string{
			"'billing' | 'orders' | 'id' | 1 | 'public.task_id' | NULL | NULL | FALSE",
			"'billing' | 'orders' | 'plan' | 2 | 'public.plan_id' | NULL | NULL | FALSE",
			"'billing' | 'orders' | 'backup_plan' | 3 | 'public.plan_id' | NULL | NULL | FALSE",
			"'billing' | 'orders' | 'total' | 4 | 'billing.amount' | NULL | NULL | FALSE",
			"'public' | 'plans' | 'id' | 1 | 'public.plan_id' | NULL | NULL | FALSE",
		}},
		{systemviews.Indexes, []string{
			"'billing' | 'orders' | 'backup_plan' | FALSE | 1 | FALSE | TRUE",
			"'billing' | 'orders' | 'plan' | FALSE | 1 | TRUE | TRUE",
			"'billing' | 'orders' | 'total' | FALSE | 1 | TRUE | FALSE",
		}},
		{systemviews.Links, []string{
			"'billing' | 'orders' | 'a_plan' | ['plan'] | 'public' | 'plans'",
			"'billing' | 'orders' | 'z_backup' | ['backup_plan'] | 'public' | 'plans'",
		}},
	} {
		if got := read(t, tc.view, c); !slices.Equal(got, tc.want) {
			t.Errorf("%s =\n%s\nwant\n%s", tc.view, strings.Join(got, "\n"), strings.Join(tc.want, "\n"))
		}
	}
}
