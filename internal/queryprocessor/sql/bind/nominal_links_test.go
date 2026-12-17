package bind

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// memCatalog is an in-memory catalog.Reader holding namespaces, tables, and
// nominal types for bind unit tests.
type memCatalog struct {
	names map[catalog.ObjectID]map[string]catalog.NameTarget
	descs map[catalog.ObjectID]catalog.Descriptor
}

func newMemCatalog() *memCatalog {
	c := &memCatalog{
		names: map[catalog.ObjectID]map[string]catalog.NameTarget{
			catalog.NoNamespace: {
				catalog.PublicName: {Kind: catalog.KindNamespace, ID: catalog.PublicID},
			},
			catalog.PublicID: {},
		},
		descs: map[catalog.ObjectID]catalog.Descriptor{
			catalog.PublicID: &catalog.Namespace{ID: catalog.PublicID},
		},
	}
	return c
}

func (c *memCatalog) addType(ns, id catalog.ObjectID, name string, base types.Type) *catalog.NominalType {
	nt := &catalog.NominalType{ID: id, Base: base}
	c.names[ns][name] = catalog.NameTarget{Kind: catalog.KindType, ID: id}
	c.descs[id] = nt
	return nt
}

func (c *memCatalog) addTenantType(ns, id catalog.ObjectID, name string, base types.Type) *catalog.NominalType {
	nt := c.addType(ns, id, name, base)
	nt.IsTenant = true
	return nt
}

func (c *memCatalog) addTable(ns catalog.ObjectID, name string, def *catalog.Table) {
	c.names[ns][name] = catalog.NameTarget{Kind: catalog.KindTable, ID: def.ID}
	c.descs[def.ID] = def
}

func (c *memCatalog) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	t, ok := c.names[ns][name]
	return t, ok, nil
}

func (c *memCatalog) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	d, ok := c.descs[id]
	return d, ok, nil
}

func TestCreateAndDropTypeBind(t *testing.T) {
	cat := newMemCatalog()
	cat.addType(catalog.PublicID, 100, "existing_id", types.Of(types.Int64))
	cat.addTable(catalog.PublicID, "users", items(t))

	for _, sql := range []string{
		"CREATE TYPE t_bool AS BOOL",
		"CREATE TYPE t_i64 AS INT64",
		"CREATE TYPE t_u64 AS UINT64",
		"CREATE TYPE t_f64 AS FLOAT64",
		"CREATE TYPE t_dec AS DECIMAL(12, 2)",
		"CREATE TYPE t_str AS STRING",
		"CREATE TYPE t_bytes AS BYTES",
		"CREATE TYPE t_ts AS TIMESTAMP",
		"CREATE TYPE t_date AS DATE",
		"CREATE TYPE t_iv AS INTERVAL",
		"CREATE TYPE t_uuid AS UUID",
		"CREATE TYPE IF NOT EXISTS existing_id AS INT64",
		"CREATE TYPE IF NOT EXISTS users AS INT64",
		"DROP TYPE existing_id",
		"DROP TYPE IF EXISTS missing_id",
		"DROP TYPE IF EXISTS users",
	} {
		st, err := bindIn(t, sql, cat, cat)
		if err != nil {
			t.Errorf("%s: unexpected error %v", sql, err)
			continue
		}
		if strings.HasPrefix(sql, "CREATE TYPE IF NOT EXISTS") || strings.HasPrefix(sql, "DROP TYPE IF EXISTS") {
			if _, ok := st.(*Nothing); !ok {
				t.Errorf("%s: got %T, want *Nothing", sql, st)
			}
		}
	}

	for _, tc := range []struct {
		sql  string
		want reasons.Error
	}{
		{"CREATE TYPE existing_id AS INT64", reasons.ObjectAlreadyExists},
		{"CREATE TYPE users AS INT64", reasons.ObjectAlreadyExists},
		{"CREATE TYPE int64 AS INT64", reasons.InvalidRequest},
		{"CREATE TYPE String AS STRING", reasons.InvalidRequest},
		{"CREATE TYPE Nullable AS INT64", reasons.InvalidRequest},
		{"CREATE TYPE t_json AS JSON", reasons.InvalidRequest},
		{"CREATE TYPE t_null AS Nullable(INT64)", reasons.InvalidRequest},
		{"CREATE TYPE t_arr AS Array(INT64)", reasons.InvalidRequest},
		{"CREATE TYPE t_nested AS existing_id", reasons.InvalidRequest},
		{"CREATE TYPE t_map AS Map(STRING, INT64)", reasons.InvalidRequest},
		{"CREATE TYPE t_struct AS Struct(a INT64)", reasons.InvalidRequest},
		{"DROP TYPE missing_id", reasons.ObjectNotFound},
		{"DROP TYPE users", reasons.ObjectNotFound},
	} {
		if _, err := bindIn(t, tc.sql, cat, cat); reasonOf(err) != tc.want {
			t.Errorf("%s: got %v, want %v", tc.sql, err, tc.want)
		}
	}
}

func TestNominalTypesInTableCapabilities(t *testing.T) {
	cat := newMemCatalog()
	cat.addTenantType(catalog.PublicID, 100, "tenant_code", types.Of(types.String))
	cat.addType(catalog.PublicID, 104, "plain_code", types.Of(types.String))
	cat.addType(catalog.PublicID, 101, "seq_id", types.Of(types.Int64))
	cat.addType(catalog.PublicID, 102, "event_at", types.Of(types.Timestamp))
	cat.addType(catalog.PublicID, 103, "bad_tenant", types.Of(types.Bool))

	for _, sql := range []string{
		"CREATE TABLE t (tid tenant_code, id seq_id AUTO_INCREMENT, PRIMARY KEY (id)) TENANT KEY (tid)",
		"CREATE TABLE events (at event_at, id seq_id, INDEX (at), PRIMARY KEY (id))",
	} {
		if _, err := bindIn(t, sql, cat, cat); err != nil {
			t.Errorf("%s: unexpected error %v", sql, err)
		}
	}
	for _, sql := range []string{
		"CREATE TABLE bad (tid bad_tenant, id INT64, PRIMARY KEY (id)) TENANT KEY (tid)",
		"CREATE TABLE bad (tid plain_code, id INT64, PRIMARY KEY (id)) TENANT KEY (tid)",
		"CREATE TABLE bad (tid STRING, id INT64, PRIMARY KEY (id)) TENANT KEY (tid)",
	} {
		if _, err := bindIn(t, sql, cat, cat); reasonOf(err) != reasons.InvalidRequest {
			t.Errorf("%s: got %v, want INVALID_REQUEST", sql, err)
		}
	}
}

func TestCompositeLinkDDLIndexesAndValidation(t *testing.T) {
	cat := newMemCatalog()
	orgID := types.NominalOf(types.NominalTarget{ID: 100, Schema: "public", Name: "org_id"}, types.Of(types.Int64))
	cat.addType(catalog.PublicID, 100, "org_id", types.Of(types.Int64))

	parents := catalog.NewTable(10)
	_, _ = parents.AddColumn("org", orgID)
	_, _ = parents.AddColumn("pid", types.Of(types.Int64))
	_ = parents.SetPrimaryKey("_pk", []catalog.ColumnID{1, 2})
	cat.addTable(catalog.PublicID, "parents", parents)

	tenanted := catalog.NewTable(11)
	cat.addTenantType(catalog.PublicID, 101, "tenant_code", types.Of(types.String))
	_, _ = tenanted.AddColumn("tid", types.NominalOf(types.NominalTarget{ID: 101, Schema: "public", Name: "tenant_code", IsTenant: true}, types.Of(types.String)))
	_, _ = tenanted.AddColumn("id", types.Of(types.Int64))
	tenanted.TenantColumn, tenanted.TenantType = 1, 101
	_ = tenanted.SetPrimaryKey("_pk", []catalog.ColumnID{2})
	cat.addTable(catalog.PublicID, "tenanted", tenanted)

	// A LINK, ENFORCED or not, creates no index.
	for _, sql := range []string{
		"CREATE TABLE child_pk (org org_id, pid INT64, seq INT64, PRIMARY KEY (org, pid, seq), LINK p (org, pid) TO parents ENFORCED)",
		"CREATE TABLE child_plain (id INT64, org org_id, pid INT64, PRIMARY KEY (id), LINK p (org, pid) TO parents)",
		"CREATE TABLE child_idx (id INT64, org org_id, pid INT64, pid2 INT64, PRIMARY KEY (id), INDEX (org), LINK p1 (org, pid) TO parents ENFORCED, LINK p2 (org, pid2) TO parents, INDEX (pid))",
	} {
		st, err := bindIn(t, sql, cat, cat)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		def := st.(*CreateTable).Def
		var cols []string
		for _, ix := range def.Indexes {
			pos, _ := def.ColumnIndex(ix.Column)
			cols = append(cols, def.Columns[pos].Name)
		}
		if strings.Contains(sql, "INDEX (pid)") {
			if !slices.Equal(cols, []string{"org", "pid"}) {
				t.Errorf("%s: indexes on %v, want the declared [org pid]", sql, cols)
			}
		} else if len(cols) != 0 {
			t.Errorf("%s: indexes on %v, want none", sql, cols)
		}
		if l := def.Links[0]; l.Enforced != strings.Contains(sql, ") TO parents ENFORCED") {
			t.Errorf("%s: Enforced = %t", sql, l.Enforced)
		}
	}

	// Validation errors.
	for _, tc := range []struct {
		sql  string
		want reasons.Error
	}{
		{"CREATE TABLE bad (id INT64, org org_id, pid INT64, PRIMARY KEY (id), LINK org (org, pid) TO parents)", reasons.ObjectAlreadyExists},
		{"CREATE TABLE bad (id INT64, org org_id, pid INT64, PRIMARY KEY (id), LINK p (org, pid) TO parents, LINK p (org, pid) TO parents)", reasons.ObjectAlreadyExists},
		{"CREATE TABLE bad (id INT64, org INT64, pid INT64, PRIMARY KEY (id), LINK p (org, pid) TO parents)", reasons.TypeMismatch},
		{"CREATE TABLE bad (id INT64, org org_id, PRIMARY KEY (id), LINK p (org) TO parents)", reasons.InvalidRequest},
		{"CREATE TABLE bad (id INT64, org org_id, PRIMARY KEY (id), LINK p (org, org) TO parents)", reasons.InvalidRequest},
		{"CREATE TABLE bad (id INT64, org org_id, g INT64 AS (id + 1) STORED, PRIMARY KEY (id), LINK p (org, g) TO parents)", reasons.InvalidRequest},
		{"CREATE TABLE bad (id INT64, p INT64, PRIMARY KEY (id), LINK t (p) TO tenanted)", reasons.InvalidRequest},
		{"CREATE TABLE bad (id INT64, p INT64, PRIMARY KEY (id), LINK self (p) TO bad ENFORCED)", reasons.InvalidRequest},
		{"CREATE TABLE bad (id INT64, org org_id, pid INT64, PRIMARY KEY (id), INDEX (org), LINK p (org, pid) TO parents ENFORCED)", reasons.InvalidRequest},
		{"CREATE TABLE bad (id INT64, org org_id, pid INT64, PRIMARY KEY (id), LINK p (org, pid) TO parents ENFORCED, INDEX (pid))", reasons.InvalidRequest},
	} {
		if _, err := bindIn(t, tc.sql, cat, cat); reasonOf(err) != tc.want {
			t.Errorf("%s: got %v, want %v", tc.sql, err, tc.want)
		}
	}

	// A Nullable ENFORCED self-link, and any default self-link, is allowed.
	for _, sql := range []string{
		"CREATE TABLE tree (id INT64, parent Nullable(INT64), PRIMARY KEY (id), INDEX (parent), LINK p (parent) TO tree ENFORCED)",
		"CREATE TABLE tree (id INT64, parent INT64, PRIMARY KEY (id), LINK p (parent) TO tree)",
	} {
		if _, err := bindIn(t, sql, cat, cat); err != nil {
			t.Errorf("%s: unexpected error %v", sql, err)
		}
	}

	// 65 links per table rejected with INVALID_VALUE.
	var b strings.Builder
	b.WriteString("CREATE TABLE many (id INT64, org org_id, pid INT64, PRIMARY KEY (id)")
	for i := range 65 {
		fmt.Fprintf(&b, ", LINK l%d (org, pid) TO parents", i)
	}
	b.WriteString(")")
	if _, err := bindIn(t, b.String(), cat, cat); reasonOf(err) != reasons.InvalidValue {
		t.Errorf("65 links per table: got %v, want INVALID_VALUE", err)
	}
}

func TestAlterTableLinkAndNominalSwitchBind(t *testing.T) {
	cat := newMemCatalog()
	orgID := types.NominalOf(types.NominalTarget{ID: 100, Schema: "public", Name: "org_id"}, types.Of(types.Int64))
	cat.addType(catalog.PublicID, 100, "org_id", types.Of(types.Int64))

	parent := catalog.NewTable(10)
	_, _ = parent.AddColumn("id", orgID)
	_ = parent.SetPrimaryKey("_pk", []catalog.ColumnID{1})

	child := catalog.NewTable(20)
	_, _ = child.AddColumn("id", types.Of(types.Int64))
	_, _ = child.AddColumn("parent_id", orgID)
	_ = child.SetPrimaryKey("_pk", []catalog.ColumnID{1})
	linkID, _ := child.AddLink(catalog.Link{Name: "parent", Columns: []catalog.ColumnID{2}, TargetTable: 10, TargetSchema: "public", TargetName: "parent", Enforced: true})
	_, _ = child.AddIndex(2)
	parent.AddIncomingTableLink(catalog.IncomingTableLink{ChildKind: catalog.KindTable, Table: 20, Link: linkID, TableName: "public.child", LinkName: "parent", Enforced: true})

	cat.addTable(catalog.PublicID, "parent", parent)
	cat.addTable(catalog.PublicID, "child", child)

	// DROP INDEX of a column that the ENFORCED link needs fails with
	// DEPENDENTS_EXIST, naming the link.
	_, err := bindAlter(t, "ALTER TABLE child DROP INDEX (parent_id)", cat, cat, cat)
	wantError(t, "DROP INDEX of an ENFORCED link column", err, reasons.DependentsExist, map[string]string{"objectType": "LINK", "objectName": "public.child.parent"})

	// DROP LINK keeps the index, and DROP INDEX then drops it.
	st, err := bindAlter(t, "ALTER TABLE child DROP LINK parent", cat, cat, cat)
	if err != nil {
		t.Fatalf("DROP LINK: %v", err)
	}
	afterDropLink := st.(*AlterTable).Def
	if len(afterDropLink.Indexes) != 1 {
		t.Errorf("after DROP LINK: indexes = %+v, want the index of parent_id", afterDropLink.Indexes)
	}
	cat.addTable(catalog.PublicID, "child", afterDropLink)
	st, err = bindAlter(t, "ALTER TABLE child DROP INDEX (parent_id)", cat, cat, cat)
	if err != nil {
		t.Fatalf("DROP INDEX after DROP LINK: %v", err)
	}
	if len(st.(*AlterTable).Def.Indexes) != 0 {
		t.Errorf("after DROP INDEX: indexes = %+v, want none", st.(*AlterTable).Def.Indexes)
	}
	cat.addTable(catalog.PublicID, "child", child)

	// Nominal <-> base SET DATA TYPE is immediate and sets CheckLinks=true on linked columns.
	st, err = bindAlter(t, "ALTER TABLE parent ALTER COLUMN id SET DATA TYPE INT64", cat, cat, cat)
	if err != nil {
		t.Fatalf("nominal -> base SET DATA TYPE: %v", err)
	}
	alt := st.(*AlterTable)
	if !alt.CheckLinks {
		t.Errorf("nominal -> base SET DATA TYPE on linked PK: CheckLinks = false, want true")
	}
	if !alt.Def.Columns[0].Type.Identical(types.Of(types.Int64)) {
		t.Errorf("column type = %s, want INT64", alt.Def.Columns[0].Type)
	}

	// Changing Nullable during nominal <-> base switch is rejected with INVALID_REQUEST.
	if _, err := bindAlter(t, "ALTER TABLE child ALTER COLUMN parent_id SET DATA TYPE Nullable(INT64)", cat, cat, cat); reasonOf(err) != reasons.InvalidRequest {
		t.Errorf("nominal -> Nullable(base): got %v, want INVALID_REQUEST", err)
	}

	// ADD LINK ... ENFORCED on an existing table requires START JOB
	// (INVALID_REQUEST without, UNIMPLEMENTED with), while a table of the
	// same DDL transaction takes it at once. A default ADD LINK checks no row
	// and is immediate on any table: START JOB fails with INVALID_REQUEST.
	if _, err := bindAlter(t, "ALTER TABLE child ADD LINK p2 (parent_id) TO parent ENFORCED", cat, cat, cat); reasonOf(err) != reasons.InvalidRequest {
		t.Errorf("ADD LINK ENFORCED on existing table without START JOB: got %v, want INVALID_REQUEST", err)
	}
	if _, err := bindAlter(t, "START JOB ALTER TABLE child ADD LINK p2 (parent_id) TO parent ENFORCED", cat, cat, cat); reasonOf(err) != reasons.Unimplemented {
		t.Errorf("ADD LINK ENFORCED on existing table with START JOB: got %v, want UNIMPLEMENTED", err)
	}
	if _, err := bindAlter(t, "ALTER TABLE child ADD LINK p2 (parent_id) TO parent", cat, cat, cat); err != nil {
		t.Errorf("default ADD LINK on existing table: unexpected error %v", err)
	}
	if _, err := bindAlter(t, "START JOB ALTER TABLE child ADD LINK p2 (parent_id) TO parent", cat, cat, cat); reasonOf(err) != reasons.InvalidRequest {
		t.Errorf("default ADD LINK with START JOB: got %v, want INVALID_REQUEST", err)
	}
	emptySnap := newMemCatalog()
	emptySnap.addTable(catalog.PublicID, "parent", parent)
	if _, err := bindAlter(t, "ALTER TABLE child ADD LINK p2 (parent_id) TO parent ENFORCED", cat, cat, emptySnap); err != nil {
		t.Errorf("ADD LINK ENFORCED on same-tx table: unexpected error %v", err)
	}
	// ADD LINK ... ENFORCED needs the index of a non-PK-prefix column,
	// whatever the order of the statements of the transaction.
	noIndex := child.Clone()
	noIndex.Indexes = nil
	cat.addTable(catalog.PublicID, "child", noIndex)
	if _, err := bindAlter(t, "ALTER TABLE child ADD LINK p2 (parent_id) TO parent ENFORCED", cat, cat, emptySnap); reasonOf(err) != reasons.InvalidRequest {
		t.Errorf("ADD LINK ENFORCED without the index: got %v, want INVALID_REQUEST", err)
	}
	// A mandatory cycle of ENFORCED links via ADD LINK is rejected with
	// INVALID_REQUEST; a default link closes no cycle.
	childSameType := child.Clone()
	childSameType.Columns[0].Type = orgID
	cat.addTable(catalog.PublicID, "child", childSameType)
	emptySnap2 := newMemCatalog()
	if _, err := bindAlter(t, "ALTER TABLE parent ADD LINK back (id) TO child ENFORCED", cat, cat, emptySnap2); reasonOf(err) != reasons.InvalidRequest {
		t.Errorf("mandatory cycle via ADD LINK: got %v, want INVALID_REQUEST", err)
	}
	if _, err := bindAlter(t, "ALTER TABLE parent ADD LINK back (id) TO child", cat, cat, emptySnap2); err != nil {
		t.Errorf("default link back: unexpected error %v", err)
	}
	_ = tenant.Key{}
}
