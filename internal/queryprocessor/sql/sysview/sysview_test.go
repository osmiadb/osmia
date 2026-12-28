package sysview

import (
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
	"github.com/osmiadb/osmia/internal/tzdata"
	"github.com/osmiadb/osmia/internal/version"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }

// state is a state in memory: the keys of the catalog and of the tables.
// It is the rowwrite.TableWriter through which a test writes rows.
type state struct {
	keys   map[string][]byte
	rowIDs map[string]uint64
}

func newState() *state { return &state{keys: map[string][]byte{}, rowIDs: map[string]uint64{}} }

func (s *state) Get(_ catalog.ReadSource, key []byte) ([]byte, bool, error) { return s.get(key) }

func (s *state) Scan(_ catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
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

func (s *state) Put(key, value []byte) error                    { s.keys[string(key)] = value; return nil }
func (s *state) Delete(key []byte) error                        { delete(s.keys, string(key)); return nil }
func (s *state) PutRow(key, value []byte, _ txn.Rows) error     { return s.Put(key, value) }
func (s *state) DeleteRow(key []byte, _ txn.Rows) error         { return s.Delete(key) }
func (s *state) DeleteRange([]byte, opt.Val[[]byte]) error      { return nil }
func (s *state) Wrote([]byte) bool                              { return false }
func (s *state) Lookup(key []byte) ([]byte, bool, error)        { return s.get(key) }
func (s *state) Require(txn.Precondition)                       {}
func (s *state) Truncated(*catalog.Table, tenant.Key)           {}
func (s *state) HasTruncated(catalog.ObjectID, tenant.Key) bool { return false }
func (s *state) Columnar() (txn.Columnar, bool, error)          { return nil, false, nil }
func (s *state) Written([]byte, opt.Val[[]byte], func([]byte, bool) error) (bool, error) {
	return false, nil
}
func (s *state) Cursor() (txn.ReadCursor, error) { return nil, errors.New("state has no cursor") }
func (s *state) RemainingReadRecord() int64      { return account.ReadRecordMax }

func (s *state) ScanReverse(_ catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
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

func (s *state) RecordReadRange(catalog.ReadSource, []byte, []byte) error { return nil }
func (s *state) RecordReadKey(catalog.ReadSource, []byte) error           { return nil }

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
	k, err := tablekey.RowIdCounterKey(tableID, ten)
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
	if err := s.Put(catalog.DescriptorKey(d.Object().ID), value); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(catalog.NameKey(ns, name), target); err != nil {
		t.Fatal(err)
	}
}

// rows writes the rows of the table def.
func (s *state) rows(t *testing.T, def *catalog.Table, rows ...[]types.Value) {
	t.Helper()
	tbl := codec.Table{TableRef: catalog.TableRef{Def: def, Name: "the table of the test"}}
	for _, values := range rows {
		row, err := codec.Encode(tbl, values)
		if err != nil {
			t.Fatal(err)
		}
		if err := rowwrite.Apply(s, statementOf(t, nil), &tbl, "the rows", rowwrite.Change{New: &row}); err != nil {
			t.Fatal(err)
		}
	}
}

// statementOf returns the account of a statement of a transaction whose
// check returns expired, or nil when expired is nil.
func statementOf(t *testing.T, expired error) *account.Statement {
	return account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return expired }).Statement()
}

// context returns the context of a read of s by a Query with the tenant ID
// tn of the tenant type typestest.TenantTypeID, in the mode 1, or by a Query
// without a tenant, in the mode 2, for "".
func (s *state) context(t *testing.T, tn string) *Context {
	t.Helper()
	var id tenant.Key
	mode := catalog.ModeNoTenant
	if tn != "" {
		var err error
		if id, err = tenant.Parse(typestest.TenantTypeID, tn, "the tenant ID"); err != nil {
			t.Fatal(err)
		}
		mode = catalog.ModeTenant
	}
	return &Context{Catalog: catalog.Get(s.get), Look: s.scan, Mode: mode, Tenant: id, Acct: statementOf(t, nil)}
}

// crossContext returns the context of a read of s by a CROSS TENANT query,
// in the mode 3.
func (s *state) crossContext(t *testing.T) *Context {
	t.Helper()
	c := s.context(t, "")
	c.Mode = catalog.ModeCrossTenant
	return c
}

// tenantType writes the tenant type public.tk_string of the ID
// typestest.TenantTypeID, which the namespace public of s holds.
func (s *state) tenantType(t *testing.T) {
	t.Helper()
	s.object(t, catalog.PublicID, "tk_string", &catalog.NominalType{ID: typestest.TenantTypeID, Base: types.Of(types.String), IsTenant: true})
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

// literal returns the value x as SQL writes it: NULL, TRUE, FALSE, a
// number, a string in quotes, or an Array. An INTERVAL and a TIMESTAMP are
// their microseconds, and a UUID its text.
func literal(t *testing.T, x types.Value) string {
	t.Helper()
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
	case types.Float64:
		return fmt.Sprint(x.AsFloat64())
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
	case types.Int64, types.Decimal, types.Bytes, types.Date, types.JSON, types.Struct, types.Map, types.Nominal:
	}
	t.Fatalf("a view has a value of the kind %s", x.Kind())
	return ""
}

// catalog.SystemViewSpecOf reports a view as built exactly when this
// package has a reader for it.
func TestSystemViewBuiltMatchesTheReaders(t *testing.T) {
	for _, v := range systemviews.All() {
		if got, want := catalog.SystemViewSpecOf(v).Built, views.Of(v) != nil; got != want {
			t.Errorf("catalog.SystemViewSpecOf(%s).Built = %v, want %v", v, got, want)
		}
	}
	err := Read(systemviews.Cluster, newState().context(t, ""), func([]types.Value) error { return nil })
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
	s.tenantType(t)
	accounts := catalog.NewTable(3)
	for _, c := range []struct {
		name string
		typ  types.Type
	}{{"tn", typestest.Tenant(types.Of(types.String))}, {"id", types.Of(types.Int64)}, {"note", nullable(t, types.Of(types.String))}, {"n", types.Of(types.Int64)}} {
		if _, err := accounts.AddColumn(c.name, c.typ); err != nil {
			t.Fatal(err)
		}
	}
	accounts.Columns[2].Default = &catalog.Expression{SQL: "'x'"}
	accounts.Columns[3].AutoIncrement = true
	accounts.TenantColumn, accounts.TenantType = 1, typestest.TenantTypeID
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
		{systemviews.Tables, []string{
			"'billing' | 'invoices' | 'GLOBAL' | NULL | NULL | NULL",
			"'public' | 'accounts' | 'TENANT' | 'public.tk_string' | 'tn' | NULL",
			"'public' | 'empty' | 'GLOBAL' | NULL | NULL | NULL",
		}},
		{systemviews.Columns, []string{
			"'billing' | 'TABLE' | 'invoices' | 'id' | 1 | 'INT64' | FALSE | NULL | NULL | FALSE | NULL | NULL",
			"'billing' | 'TABLE' | 'invoices' | 'total' | 2 | 'Nullable(DECIMAL(12, 2))' | TRUE | NULL | NULL | FALSE | NULL | NULL",
			"'billing' | 'TABLE' | 'invoices' | 'tags' | 3 | 'Array(STRING)' | FALSE | NULL | NULL | FALSE | NULL | NULL",
			"'billing' | 'TABLE' | 'invoices' | 'doubled' | 4 | 'INT64' | FALSE | NULL | 'id * 2' | FALSE | NULL | NULL",
			"'public' | 'TABLE' | 'accounts' | 'tn' | 1 | 'public.tk_string' | FALSE | NULL | NULL | FALSE | NULL | NULL",
			"'public' | 'TABLE' | 'accounts' | 'id' | 2 | 'INT64' | FALSE | NULL | NULL | FALSE | NULL | NULL",
			"'public' | 'TABLE' | 'accounts' | 'note' | 3 | 'Nullable(STRING)' | TRUE | '''x''' | NULL | FALSE | NULL | NULL",
			"'public' | 'TABLE' | 'accounts' | 'n' | 4 | 'INT64' | FALSE | NULL | NULL | TRUE | NULL | NULL",
			"'public' | 'TABLE' | 'empty' | 'id' | 1 | 'INT64' | FALSE | NULL | NULL | FALSE | NULL | NULL",
		}},
		{systemviews.Indexes, []string{
			"'billing' | 'TABLE' | 'invoices' | 'tags' | TRUE | 1",
			"'billing' | 'TABLE' | 'invoices' | 'total' | FALSE | 1",
		}},
		{systemviews.Constraints, []string{
			"'billing' | 'TABLE' | 'invoices' | 'invoices_pk' | 'PRIMARY_KEY' | ['id'] | NULL | 1",
			"'billing' | 'TABLE' | 'invoices' | '_total_key' | 'UNIQUE' | ['total', 'id'] | NULL | 1",
			"'billing' | 'TABLE' | 'invoices' | 'positive' | 'CHECK' | [] | 'total > 0' | NULL",
			"'public' | 'TABLE' | 'accounts' | '_pkey' | 'PRIMARY_KEY' | ['id'] | NULL | 1",
			"'public' | 'TABLE' | 'empty' | '_pkey' | 'PRIMARY_KEY' | ['id'] | NULL | 1",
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
		fmt.Sprintf("'billing' | 'invoices' | 'GLOBAL' | 1 | %d", sizes["invoices"].Bytes),
		fmt.Sprintf("'public' | 'accounts' | 'TENANT' | 3 | %d", sizes["accounts"].Bytes),
		"'public' | 'empty' | 'GLOBAL' | 0 | 0",
	}
	if got := read(t, systemviews.TableStats, c); !slices.Equal(got, want) || sizes["invoices"].Bytes == 0 {
		t.Errorf("system.table_stats has the rows\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// system.table_tenants has a row for each tenant with rows in each table
// with a tenant column in a CROSS TENANT query, and the sizes of the
// tenants of a table add up to the size of the table in system.table_stats.
// A Query with a tenant sees the row of its tenant alone.
func TestTheTenantsOfATableAddUpToTheTable(t *testing.T) {
	s, tables := testCatalog(t)
	var sum uint64
	err := Read(systemviews.TableTenants, s.crossContext(t), func(row []types.Value) error {
		sum += row[5].AsUint64()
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
	got := read(t, systemviews.TableTenants, s.crossContext(t))
	sorted := slices.Clone(got)
	slices.Sort(sorted)
	if len(sorted) != 2 || !strings.HasPrefix(sorted[0], "'public' | 'accounts' | 'public.tk_string' | 'a' | 2 | ") || !strings.HasPrefix(sorted[1], "'public' | 'accounts' | 'public.tk_string' | 'b' | 1 | ") {
		t.Errorf("system.table_tenants has the rows %q, want the tenant a with 2 rows and b with 1", got)
	}
	if one := read(t, systemviews.TableTenants, s.context(t, "a")); !slices.Equal(one, sorted[:1]) {
		t.Errorf("the tenant a sees the rows %q of system.table_tenants, want %q", one, sorted[:1])
	}
	if none := read(t, systemviews.TableTenants, s.context(t, "c")); len(none) != 0 {
		t.Errorf("a tenant with no row sees the rows %q of system.table_tenants, want none", none)
	}
}

// Each tenant view reader restricts Mode 1 reads to objects of the tenant type
// of the Query and to the tenant of the Query, excluding global objects and
// objects of other tenant types with the same tenant ID.
func TestMode1TenantViewsExcludeGlobalAndForeignTenantTypes(t *testing.T) {
	const foreignTypeID = typestest.TenantTypeID + 1
	s := newState()
	s.object(t, catalog.NoNamespace, catalog.PublicName, &catalog.Namespace{ID: catalog.PublicID})
	s.tenantType(t)
	s.object(t, catalog.PublicID, "other_tk", &catalog.NominalType{ID: foreignTypeID, Base: types.Of(types.String), IsTenant: true})

	ownCol := catalog.ColumnSchema{
		Columns:      []catalog.Column{{ID: 1, Name: "tn", Type: typestest.Tenant(types.Of(types.String))}},
		MaxColumnID:  1,
		TenantColumn: 1,
		TenantType:   typestest.TenantTypeID,
	}
	foreignCol := catalog.ColumnSchema{
		Columns:      []catalog.Column{{ID: 1, Name: "tn", Type: types.NominalOf(types.NominalTarget{ID: ids.ObjectID(foreignTypeID), Schema: "public", Name: "other_tk", IsTenant: true}, types.Of(types.String))}},
		MaxColumnID:  1,
		TenantColumn: 1,
		TenantType:   foreignTypeID,
	}

	ownStream := catalog.NewStream(10)
	ownStream.Schema = catalog.EventSchema{ColumnSchema: ownCol}
	globalStream := catalog.NewStream(11)
	foreignStream := catalog.NewStream(12)
	foreignStream.Schema = catalog.EventSchema{ColumnSchema: foreignCol}
	s.object(t, catalog.PublicID, "own_s", ownStream)
	s.object(t, catalog.PublicID, "global_s", globalStream)
	s.object(t, catalog.PublicID, "foreign_s", foreignStream)

	ownPolicy := catalog.DeliveryPolicy{AckWait: 10_000_000, MaxDeliver: 3, MaxDefer: catalog.ConsumerMaxDeferDefault, RetryDelayMin: 1_000_000, RetryDelayMax: 60_000_000}
	globalPolicy := ownPolicy
	globalPolicy.MaxInflight = opt.Some[uint64](4)
	tenantLimits := catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](4)}
	ownQueue := &catalog.Queue{ID: 20, Schema: catalog.EventSchema{ColumnSchema: ownCol}, DeliveryPolicy: ownPolicy, TenantDeliveryLimits: tenantLimits}
	globalQueue := &catalog.Queue{ID: 21, DeliveryPolicy: globalPolicy}
	foreignQueue := &catalog.Queue{ID: 22, Schema: catalog.EventSchema{ColumnSchema: foreignCol}, DeliveryPolicy: ownPolicy, TenantDeliveryLimits: tenantLimits}
	s.object(t, catalog.PublicID, "own_q", ownQueue)
	s.object(t, catalog.PublicID, "global_q", globalQueue)
	s.object(t, catalog.PublicID, "foreign_q", foreignQueue)

	for _, pair := range []struct {
		streamID, consumerID catalog.ObjectID
		name                 string
		policy               catalog.DeliveryPolicy
		limits               catalog.TenantDeliveryLimits
	}{
		{10, 30, "own_c", ownPolicy, tenantLimits},
		{11, 31, "global_c", globalPolicy, catalog.TenantDeliveryLimits{}},
		{12, 32, "foreign_c", ownPolicy, tenantLimits},
	} {
		s.object(t, catalog.PublicID, pair.name, &catalog.Consumer{
			ID: pair.consumerID, Stream: pair.streamID, StreamSchema: "public", StreamName: "s", Start: catalog.StartLatest{},
			DeliveryPolicy: pair.policy, TenantDeliveryLimits: pair.limits,
		})
	}

	ownKT := keyspace.ForTenant(typestest.TenantTypeID, "a")
	foreignKT := keyspace.ForTenant(foreignTypeID, "a")
	putStats := func(objID catalog.ObjectID, kt keyspace.Tenant) {
		if err := putTenant(s, objID, kt, 1, events{visible: 1, visibleBytes: 10, oldest: 1000}); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []catalog.ObjectID{10, 11, 12, 20, 21, 22} {
		putStats(id, ownKT)
	}
	putStats(12, foreignKT)
	putStats(22, foreignKT)
	for _, pair := range []struct {
		streamID, consumerID catalog.ObjectID
	}{{10, 30}, {11, 31}, {12, 32}} {
		for _, kt := range []keyspace.Tenant{ownKT, foreignKT} {
			part, err := streamkey.EncodeStreamTenantPart(kt)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.Put(streamkey.StreamShardMinPosKey(pair.streamID, 1, streamkey.StreamOwnerConsumer(pair.consumerID)), part); err != nil {
				t.Fatal(err)
			}
			key, err := consumerkey.ConsumerTenantStatsKey(pair.consumerID, kt)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.Put(key, consumerkey.EncodeConsumerTenantStats(consumerkey.ConsumerTenantStats{
				InStream: consumerkey.ConsumerBandCounts{PendingCount: 1, OldestPendingAt: 1000},
			})); err != nil {
				t.Fatal(err)
			}
		}
	}

	c := s.context(t, "a")
	c.Now = time.Unix(1, 0)
	for _, tc := range []struct {
		view systemviews.View
		want string
	}{
		{systemviews.StreamTenants, "own_s"},
		{systemviews.QueueTenants, "own_q"},
		{systemviews.ConsumerTenants, "own_c"},
	} {
		rows := read(t, tc.view, c)
		if len(rows) != 1 || !strings.Contains(rows[0], "'"+tc.want+"'") {
			t.Errorf("%s in mode 1 returned %q, want only %q", tc.view, rows, tc.want)
		}
	}
}

// system.server has one row, with the versions of the build, and the state
// of the server: the free space that the server measures, NULL in memory,
// whether it runs in memory, and its memory limit, NULL with no limit. A
// failure to measure the free space fails the read.
func TestSystemServerShowsTheBuildAndTheServer(t *testing.T) {
	dbID, err := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000077")
	if err != nil {
		t.Fatal(err)
	}
	rFrom := time.Date(2026, 12, 1, 1, 0, 0, 0, time.UTC)
	rTo := time.Date(2026, 12, 1, 2, 0, 0, 0, time.UTC)
	histID, err := ids.HistoryIDFromBytes([]byte{0x7f, 0x3c, 0x21, 0xd0, 0x9b, 0x6e, 0x4a, 0x52, 0x8c, 0x11, 0xd2, 0xa0, 0xe4, 0xc5, 0xb6, 0x17})
	if err != nil {
		t.Fatal(err)
	}
	dh, err := ids.NewDatabaseHistory(dbID, 2, histID)
	if err != nil {
		t.Fatal(err)
	}
	c := newState().context(t, "")
	c.Server = Server{
		DatabaseHistory:    func() opt.Val[ids.DatabaseHistory] { return opt.Some(dh) },
		MemoryLimit:        1 << 30,
		DiskFree:           func() (opt.Val[uint64], error) { return opt.Some[uint64](12345), nil },
		DiskWriteStopBytes: func() uint64 { return 4096 },
		DiskSpaceLow:       func() bool { return true },
		BackupStats: func() BackupStats {
			return BackupStats{
				PendingWALBytes: 8192,
				Lag:             opt.Some(3 * time.Second),
				HaltReason:      opt.Some(BackupHaltHistoryConflict),
				RestorableFrom:  opt.Some(rFrom),
				RestorableTo:    opt.Some(rTo),
			}
		},
	}
	got := read(t, systemviews.Server, c)
	want := fmt.Sprintf("'%s' | %d | %d | TRUE | '%s' | '%s' | '%s' | 12345 | 4096 | TRUE | 8192 | INTERVAL 3000000 µs | UUID '%s' | 2 | UUID '7f3c21d0-9b6e-4a52-8c11-d2a0e4c5b617' | 'HISTORY_CONFLICT' | TIMESTAMP %d µs | TIMESTAMP %d µs | FALSE | %d | FALSE | FALSE",
		version.String(), version.FormatVersion(), version.FeatureLevel(), version.String(), tzdata.Version(), version.UnicodeVersion(), dbID.String(), rFrom.UnixMicro(), rTo.UnixMicro(), 1<<30)
	if !slices.Equal(got, []string{want}) {
		t.Errorf("system.server has the rows %q, want %q", got, want)
	}
	c.Server = Server{
		BackupStats: func() BackupStats { return BackupStats{PendingWALBytes: 512} },
	}
	got = read(t, systemviews.Server, c)
	if len(got) != 1 || !strings.Contains(got[0], " | NULL | 0 | FALSE | 512 | NULL | UUID '00000000-0000-0000-0000-000000000000' | 0 | UUID '00000000-0000-0000-0000-000000000000' | NULL | NULL | NULL | FALSE | NULL | FALSE | FALSE") {
		t.Errorf("system.server with no completed backup send has the rows %q, want 512 and NULL lag/halt/range", got)
	}
	c.Server = Server{
		DiskFree: func() (opt.Val[uint64], error) { return opt.None[uint64](), nil },
	}
	got = read(t, systemviews.Server, c)
	if len(got) != 1 || !strings.Contains(got[0], " | NULL | 0 | FALSE | 0 | NULL | UUID '00000000-0000-0000-0000-000000000000' | 0 | UUID '00000000-0000-0000-0000-000000000000' | NULL | NULL | NULL | FALSE | NULL | FALSE | FALSE") {
		t.Errorf("system.server with None free space has the rows %q, want NULL free space", got)
	}
	for _, limit := range []int64{0, math.MaxInt64} {
		c.Server = Server{InMemory: true, MemoryLimit: limit}
		got := read(t, systemviews.Server, c)
		if len(got) != 1 || !strings.HasSuffix(got[0], " | NULL | 0 | FALSE | 0 | NULL | UUID '00000000-0000-0000-0000-000000000000' | 0 | UUID '00000000-0000-0000-0000-000000000000' | NULL | NULL | NULL | TRUE | NULL | FALSE | FALSE") {
			t.Errorf("system.server in memory with the limit %d has the rows %q, want no free space, TRUE in memory, and no limit", limit, got)
		}
	}
	// outbox_paused and background_paused are read from control_state at the
	// snapshot of the statement.
	paused := newState()
	for _, ps := range []bool{true, false} {
		st := catalog.ControlState{OutboxPaused: ps, BackgroundPaused: !ps}
		if st.BackgroundPaused {
			st.BackgroundPausedAtMicros = opt.Some(ids.EpochMicros(1000))
		}
		v, err := catalog.EncodeControlState(st)
		if err != nil {
			t.Fatal(err)
		}
		if err := paused.Put(keyspace.ControlStateKey(), v); err != nil {
			t.Fatal(err)
		}
		c := paused.context(t, "")
		got := read(t, systemviews.Server, c)
		want := fmt.Sprintf(" | %s | %s", strings.ToUpper(strconv.FormatBool(ps)), strings.ToUpper(strconv.FormatBool(!ps)))
		if len(got) != 1 || !strings.HasSuffix(got[0], want) {
			t.Errorf("system.server with outbox_paused=%t background_paused=%t has the rows %q, want suffix %q", ps, !ps, got, want)
		}
	}
	if err := paused.Put(keyspace.ControlStateKey(), []byte{0xff}); err != nil {
		t.Fatal(err)
	}
	if err := Read(systemviews.Server, paused.context(t, ""), func([]types.Value) error { return nil }); err == nil {
		t.Error("a read of system.server with a control_state that does not decode has no error")
	}
	broken := errors.New("statfs failed")
	c.Server = Server{DiskFree: func() (opt.Val[uint64], error) { return opt.None[uint64](), broken }}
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
	err = Read(systemviews.TableStats, c, func([]types.Value) error { return nil })
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.SnapshotExpired {
		t.Errorf("a read of system.table_stats over many rows in a transaction that failed = %v, want SNAPSHOT_EXPIRED", err)
	}

	stop := errors.New("stop")
	for _, v := range []systemviews.View{systemviews.Server, systemviews.Schemas, systemviews.Tables, systemviews.TableStats, systemviews.TableTenants, systemviews.Columns, systemviews.Indexes, systemviews.Constraints} {
		n := 0
		if err := Read(v, s.crossContext(t), func([]types.Value) error { n++; return stop }); !errors.Is(err, stop) || n != 1 {
			t.Errorf("a read of %s whose receiver fails = %v after %d rows, want the error of the receiver after 1 row", v, err, n)
		}
	}
}

// system.table_stats sums the size of a table on each shard that
// SystemLookup reads.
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

	c := emptyMeta.context(t, "")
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

	got := read(t, systemviews.TableStats, c)
	want := []string{
		fmt.Sprintf("'billing' | 'invoices' | 'GLOBAL' | %d | %d", s0.Rows, s0.Bytes),
		fmt.Sprintf("'public' | 'accounts' | 'TENANT' | %d | %d", s1.Rows+s2.Rows, s1.Bytes+s2.Bytes),
		"'public' | 'empty' | 'GLOBAL' | 0 | 0",
	}
	if !slices.Equal(got, want) {
		t.Errorf("system.table_stats with SystemLookup =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestSystemViewsProjectTTLExpressions(t *testing.T) {
	s := newState()
	s.object(t, catalog.NoNamespace, catalog.PublicName, &catalog.Namespace{ID: catalog.PublicID})
	tbl := catalog.NewTable(10)
	id, err := tbl.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	exp, err := tbl.AddColumn("expires_at", types.Of(types.Timestamp))
	if err != nil {
		t.Fatal(err)
	}
	memo, err := tbl.AddColumn("memo", nullable(t, types.Of(types.String)))
	if err != nil {
		t.Fatal(err)
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{id}); err != nil {
		t.Fatal(err)
	}
	tbl.RowTTL = opt.Some(catalog.TableTTLSpec{
		Expr:                catalog.Expression{SQL: "expires_at + INTERVAL '1 day'"},
		ReferencedColumnIDs: []catalog.ColumnID{exp},
	})
	memoPos, _ := tbl.ColumnIndex(memo)
	tbl.Columns[memoPos].TTL = opt.Some(catalog.ColumnTTLSpec{
		Expr:                catalog.Expression{SQL: "expires_at"},
		SetExpr:             catalog.Expression{SQL: "NULL"},
		ReferencedColumnIDs: []catalog.ColumnID{exp},
	})
	s.object(t, catalog.PublicID, "sessions", tbl)

	c := s.context(t, "")
	wantTables := []string{"'public' | 'sessions' | 'GLOBAL' | NULL | NULL | 'expires_at + INTERVAL ''1 day'''"}
	if got := read(t, systemviews.Tables, c); !slices.Equal(got, wantTables) {
		t.Errorf("system.tables =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(wantTables, "\n"))
	}
	wantCols := []string{
		"'public' | 'TABLE' | 'sessions' | 'id' | 1 | 'INT64' | FALSE | NULL | NULL | FALSE | NULL | NULL",
		"'public' | 'TABLE' | 'sessions' | 'expires_at' | 2 | 'TIMESTAMP' | FALSE | NULL | NULL | FALSE | NULL | NULL",
		"'public' | 'TABLE' | 'sessions' | 'memo' | 3 | 'Nullable(STRING)' | TRUE | NULL | NULL | FALSE | 'expires_at' | 'NULL'",
	}
	if got := read(t, systemviews.Columns, c); !slices.Equal(got, wantCols) {
		t.Errorf("system.columns =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(wantCols, "\n"))
	}
}

// The views of the definitions show the nominal types with whether each is
// a tenant type, the scope of a SHARED table, the columns of the nominal
// types, the indexes, and the links with whether each is ENFORCED.
func TestNominalTypesLinksSharedAndIndexesInSystemViews(t *testing.T) {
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
	s.tenantType(t)

	planType := types.NominalOf(types.NominalTarget{ID: planID.ID, Schema: "public", Name: "plan_id"}, planID.Base)
	taskType := types.NominalOf(types.NominalTarget{ID: taskID.ID, Schema: "public", Name: "task_id"}, taskID.Base)
	amountType := types.NominalOf(types.NominalTarget{ID: amount.ID, Schema: "billing", Name: "amount"}, amount.Base)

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
	// An ENFORCED link on plan (col 2) and a link on backup_plan (col 3) with their indexes, and an index on total (col 4).
	if _, err := orders.AddLink(catalog.Link{Name: "z_backup", Columns: []catalog.ColumnID{3}, TargetTable: plans.ID, TargetSchema: "public", TargetName: "plans", Enforced: false}); err != nil {
		t.Fatal(err)
	}
	if _, err := orders.AddLink(catalog.Link{Name: "a_plan", Columns: []catalog.ColumnID{2}, TargetTable: plans.ID, TargetSchema: "public", TargetName: "plans", Enforced: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := orders.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	if _, err := orders.AddIndex(3); err != nil {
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
			"'billing' | 'amount' | 'DECIMAL(12, 2)' | FALSE",
			"'public' | 'plan_id' | 'STRING' | FALSE",
			"'public' | 'task_id' | 'UUID' | FALSE",
			"'public' | 'tk_string' | 'STRING' | TRUE",
		}},
		{systemviews.Tables, []string{
			"'billing' | 'orders' | 'GLOBAL' | NULL | NULL | NULL",
			"'public' | 'plans' | 'SHARED' | NULL | NULL | NULL",
		}},
		{systemviews.Columns, []string{
			"'billing' | 'TABLE' | 'orders' | 'id' | 1 | 'public.task_id' | FALSE | NULL | NULL | FALSE | NULL | NULL",
			"'billing' | 'TABLE' | 'orders' | 'plan' | 2 | 'public.plan_id' | FALSE | NULL | NULL | FALSE | NULL | NULL",
			"'billing' | 'TABLE' | 'orders' | 'backup_plan' | 3 | 'public.plan_id' | FALSE | NULL | NULL | FALSE | NULL | NULL",
			"'billing' | 'TABLE' | 'orders' | 'total' | 4 | 'billing.amount' | FALSE | NULL | NULL | FALSE | NULL | NULL",
			"'public' | 'TABLE' | 'plans' | 'id' | 1 | 'public.plan_id' | FALSE | NULL | NULL | FALSE | NULL | NULL",
		}},
		{systemviews.OnDeleteEmits, nil},
		{systemviews.Indexes, []string{
			"'billing' | 'TABLE' | 'orders' | 'backup_plan' | FALSE | 1",
			"'billing' | 'TABLE' | 'orders' | 'plan' | FALSE | 1",
			"'billing' | 'TABLE' | 'orders' | 'total' | FALSE | 1",
		}},
		{systemviews.Links, []string{
			"'billing' | 'TABLE' | 'orders' | 'a_plan' | ['plan'] | 'public' | 'plans' | TRUE | ['id']",
			"'billing' | 'TABLE' | 'orders' | 'z_backup' | ['backup_plan'] | 'public' | 'plans' | FALSE | ['id']",
		}},
	} {
		if got := read(t, tc.view, c); !slices.Equal(got, tc.want) {
			t.Errorf("%s =\n%s\nwant\n%s", tc.view, strings.Join(got, "\n"), strings.Join(tc.want, "\n"))
		}
	}
}

func (*state) RecordReadReverseBitmap(catalog.ReadSource, ids.ObjectID, ids.IndexID, keyspace.Tenant, *bitmap.RoaringBitmap) error {
	return nil
}

func TestOnDeleteEmitsViewDynamicRenameAndVisibility(t *testing.T) {
	s := newState()
	const auditID catalog.ObjectID = 2
	s.object(t, catalog.NoNamespace, catalog.PublicName, &catalog.Namespace{ID: catalog.PublicID})
	s.object(t, catalog.NoNamespace, "audit", &catalog.Namespace{ID: auditID})

	st := catalog.NewStream(20)
	stColID, _ := st.Schema.AddColumn("orig_col", types.Of(types.Int64))
	s.object(t, auditID, "orig_stream", st)

	q := &catalog.Queue{
		ID: 21,
		DeliveryPolicy: catalog.DeliveryPolicy{
			MaxInflight:      opt.Some[uint64](16),
			AckWait:          30_000_000,
			MaxDeliver:       20,
			MaxDefer:         100,
			RetryDelayMin:    1_000_000,
			RetryDelayMax:    300_000_000,
			CompletedMaxAge:  opt.Some(catalog.ConsumerCompletedMaxAgeDefaultMicros),
			CompletedMaxSize: opt.Some(catalog.CompletedMaxSizeDefaultBytes),
		},
	}
	s.object(t, catalog.PublicID, "orig_queue", q)

	tbl := catalog.NewTable(30)
	idCol, _ := tbl.AddColumn("id", types.Of(types.Int64))
	_ = tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{idCol})
	_, _ = catalog.AddOnDeleteEmit(tbl, catalog.OnDeleteEmit{
		Name:                "h_full",
		Target:              catalog.StreamTarget{ID: st.ID},
		TargetColumnIDs:     []catalog.ColumnID{stColID},
		Values:              []catalog.Expression{{SQL: "id"}},
		OrderingKey:         opt.Some(catalog.Expression{SQL: "CAST(id AS STRING)"}),
		Headers:             opt.Some(catalog.Expression{SQL: "MAP['k' => 'v']"}),
		Where:               opt.Some(catalog.Expression{SQL: "id > 0"}),
		ReferencedColumnIDs: []catalog.ColumnID{idCol},
		Stage:               catalog.StagePublic,
	})
	stagedID, _ := catalog.AddOnDeleteEmit(tbl, catalog.OnDeleteEmit{
		Name:   "h_staged",
		Target: catalog.QueueTarget{ID: q.ID},
		Stage:  catalog.StageWriteOnly,
	})
	jid, err := ids.ParseJobID("019512ef-0000-7000-8000-0000000000bb")
	if err != nil {
		t.Fatal(err)
	}
	tbl.PendingDDL = []catalog.PendingDDL{catalog.PendingAddOnDelete{
		Header: catalog.PendingDDLHeader{JobID: jid, Stage: catalog.StageWriteOnly},
		HookID: stagedID,
	}}
	_, _ = catalog.AddOnDeleteEmit(tbl, catalog.OnDeleteEmit{
		Name:        "_orig_queue_emit",
		SystemNamed: true,
		Target:      catalog.QueueTarget{ID: q.ID},
		Stage:       catalog.StagePublic,
	})
	s.object(t, catalog.PublicID, "items", tbl)

	c := s.context(t, "")
	wantBefore := []string{
		"'public' | 'items' | 'h_full' | 1 | 'STREAM' | 'audit' | 'orig_stream' | ['orig_col'] | ['id'] | 'CAST(id AS STRING)' | 'MAP[''k'' => ''v'']' | 'id > 0'",
		"'public' | 'items' | '_orig_queue_emit' | 2 | 'QUEUE' | 'public' | 'orig_queue' | [] | [] | NULL | NULL | NULL",
	}
	if got := read(t, systemviews.OnDeleteEmits, c); !slices.Equal(got, wantBefore) {
		t.Fatalf("before rename =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(wantBefore, "\n"))
	}

	// Rename target Stream, target column, target Queue, and source Table without modifying hook IDs.
	delete(s.keys, string(catalog.NameKey(auditID, "orig_stream")))
	delete(s.keys, string(catalog.NameKey(catalog.PublicID, "orig_queue")))
	delete(s.keys, string(catalog.NameKey(catalog.PublicID, "items")))
	st2 := st.Clone()
	st2.Schema.Columns[0].Name = "renamed_col"
	s.object(t, auditID, "renamed_stream", st2)
	s.object(t, catalog.PublicID, "renamed_queue", q)
	s.object(t, catalog.PublicID, "renamed_items", tbl)

	c = s.context(t, "")
	wantAfter := []string{
		"'public' | 'renamed_items' | 'h_full' | 1 | 'STREAM' | 'audit' | 'renamed_stream' | ['renamed_col'] | ['id'] | 'CAST(id AS STRING)' | 'MAP[''k'' => ''v'']' | 'id > 0'",
		"'public' | 'renamed_items' | '_orig_queue_emit' | 2 | 'QUEUE' | 'public' | 'renamed_queue' | [] | [] | NULL | NULL | NULL",
	}
	if got := read(t, systemviews.OnDeleteEmits, c); !slices.Equal(got, wantAfter) {
		t.Fatalf("after rename =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(wantAfter, "\n"))
	}
}
