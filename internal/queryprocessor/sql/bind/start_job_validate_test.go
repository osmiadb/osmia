package bind

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

type validateCatalog struct {
	tables tables
	types  map[string]*catalog.NominalType
}

func (c validateCatalog) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	if ns == catalog.PublicID {
		if nt, ok := c.types[name]; ok {
			return catalog.NameTarget{Kind: catalog.KindType, ID: nt.ID}, true, nil
		}
	}
	return c.tables.Name(ns, name)
}

func (c validateCatalog) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	for _, nt := range c.types {
		if nt.ID == id {
			return nt, true, nil
		}
	}
	return c.tables.Descriptor(id)
}

func TestStartJobBindZeroRewriteValidationOps(t *testing.T) {
	orgTT := &catalog.NominalType{ID: 90, Base: types.Of(types.String), IsTenant: true}
	otherTT := &catalog.NominalType{ID: 91, Base: types.Of(types.String), IsTenant: true}
	plainStr := &catalog.NominalType{ID: 92, Base: types.Of(types.String)}
	uuidTT := &catalog.NominalType{ID: 93, Base: types.Of(types.UUID), IsTenant: true}

	orgType := types.NominalOf(types.NominalTarget{ID: orgTT.ID, Schema: "public", Name: "org_id", IsTenant: true}, types.Of(types.String))
	otherType := types.NominalOf(types.NominalTarget{ID: otherTT.ID, Schema: "public", Name: "other_id", IsTenant: true}, types.Of(types.String))
	plainType := types.NominalOf(types.NominalTarget{ID: plainStr.ID, Schema: "public", Name: "label"}, types.Of(types.String))
	nullStr, err := types.NullableOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	nullInt, err := types.NullableOf(types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	dec52, err := types.DecimalOf(5, 2)
	if err != nil {
		t.Fatal(err)
	}
	nullDec52, err := types.NullableOf(dec52)
	if err != nil {
		t.Fatal(err)
	}

	parent := catalog.NewTable(100)
	for _, c := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "code", Type: types.Of(types.String)},
	} {
		if _, err := parent.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := parent.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	uCodeID, err := parent.AddUnique("u_code", []catalog.ColumnID{2})
	if err != nil {
		t.Fatal(err)
	}
	parent.AddIncomingTableLink(catalog.IncomingTableLink{
		ChildKind: catalog.KindTable, Table: 102, Link: 1, TableName: "public.child", LinkName: "p_link", Enforced: true, TargetUnique: uCodeID,
	})

	tbl := catalog.NewTable(101)
	for _, c := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "tn", Type: orgType},
		{Name: "s", Type: types.Of(types.String)},
		{Name: "ns", Type: nullStr},
		{Name: "ni", Type: nullInt},
		{Name: "nom", Type: plainType},
		{Name: "oth", Type: otherType},
		{Name: "d", Type: nullDec52},
		{Name: "lnk", Type: types.Of(types.String)},
		{Name: "def_bad", Type: types.Of(types.String), Default: &catalog.Expression{SQL: "'bad value'"}},
		{Name: "def_null", Type: nullInt, Default: &catalog.Expression{SQL: "NULL"}},
	} {
		colID, err := tbl.AddColumn(c.Name, c.Type)
		if err != nil {
			t.Fatal(err)
		}
		if c.Default != nil {
			pos, _ := tbl.ColumnIndex(colID)
			tbl.Columns[pos].Default = c.Default
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	tbl.TenantColumn, tbl.TenantType = 2, ids.TenantTypeID(orgTT.ID)
	if _, err := tbl.AddLink(catalog.Link{
		Name: "p_lnk", Columns: []catalog.ColumnID{9}, TargetTable: parent.ID, TargetSchema: "public", TargetName: "parent", TargetUnique: uCodeID,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddCheck("ck_ni", catalog.Expression{SQL: "non_null(ni) > 0"}); err != nil {
		t.Fatal(err)
	}

	cat := validateCatalog{
		tables: tables{"parent": parent, "t": tbl},
		types: map[string]*catalog.NominalType{
			"org_id":   orgTT,
			"other_id": otherTT,
			"label":    plainStr,
			"uuid_tt":  uuidTT,
		},
	}
	bindOne := func(sql string) (Statement, error) {
		return bindAlter(t, sql, cat, cat, cat)
	}

	// Valid ADD CHECK (named and auto-named).
	st, err := bindOne("START JOB ALTER TABLE t ADD CONSTRAINT ck_s CHECK (s <> '')")
	if err != nil {
		t.Fatalf("ADD CONSTRAINT CHECK: %v", err)
	}
	ac, ok := st.(*DDLJobPlan).Op.(AddCheckJobOp)
	if !ok || ac.Name != "ck_s" || ac.Condition.SQL != "s <> ''" {
		t.Fatalf("AddCheckJobOp = %+v, want ck_s", st.(*DDLJobPlan).Op)
	}
	st, err = bindOne("START JOB ALTER TABLE t ADD CHECK (id > 0)")
	if err != nil {
		t.Fatalf("ADD CHECK: %v", err)
	}
	if ac, ok := st.(*DDLJobPlan).Op.(AddCheckJobOp); !ok || ac.Name != "_id_check" {
		t.Fatalf("unnamed AddCheckJobOp = %+v, want _id_check", st.(*DDLJobPlan).Op)
	}

	// Valid SET NOT NULL (via SET DATA TYPE <non-null>).
	st, err = bindOne("START JOB ALTER TABLE t ALTER COLUMN ns SET DATA TYPE STRING")
	if err != nil {
		t.Fatalf("SET NOT NULL: %v", err)
	}
	if snn, ok := st.(*DDLJobPlan).Op.(SetNotNullJobOp); !ok || snn.Column != 4 {
		t.Fatalf("SetNotNullJobOp = %+v, want Column=4", st.(*DDLJobPlan).Op)
	}

	// All 4 (STRING | Nullable(STRING)) -> (org_id | Nullable(org_id)) conversions.
	for _, tc := range []struct {
		sql string
		col catalog.ColumnID
		nc  catalog.TenantNullChange
	}{
		{"START JOB ALTER TABLE t ALTER COLUMN s SET DATA TYPE org_id", 3, catalog.TenantNullKeep},
		{"START JOB ALTER TABLE t ALTER COLUMN ns SET DATA TYPE Nullable(org_id)", 4, catalog.TenantNullKeep},
		{"START JOB ALTER TABLE t ALTER COLUMN ns SET DATA TYPE org_id", 4, catalog.TenantNullForbid},
		{"START JOB ALTER TABLE t ALTER COLUMN s SET DATA TYPE Nullable(org_id)", 3, catalog.TenantNullAllow},
	} {
		st, err := bindOne(tc.sql)
		if err != nil {
			t.Errorf("%s: %v", tc.sql, err)
			continue
		}
		op, ok := st.(*DDLJobPlan).Op.(SetColumnTenantTypeJobOp)
		if !ok || op.Column != tc.col || op.Target.ID != orgTT.ID || op.Target.Schema != "public" || op.Target.Name != "org_id" || op.NullChange != tc.nc {
			t.Errorf("%s: got %+v, want col=%d target=public.org_id(%d) nc=%s", tc.sql, st.(*DDLJobPlan).Op, tc.col, orgTT.ID, tc.nc)
		}
	}

	// Strict rejections: existing nominal/tenant type, TENANT KEY, linked columns,
	// non-tenant nominal, immediate ops, combined DECIMAL widening + NOT NULL,
	// and broken dependents.
	for _, tc := range []struct {
		sql  string
		want reasons.Error
	}{
		{"START JOB ALTER TABLE t ALTER COLUMN nom SET DATA TYPE org_id", reasons.InvalidRequest},
		{"START JOB ALTER TABLE t ALTER COLUMN oth SET DATA TYPE org_id", reasons.InvalidRequest},
		{"START JOB ALTER TABLE t ALTER COLUMN tn SET DATA TYPE other_id", reasons.InvalidRequest},
		{"START JOB ALTER TABLE t ALTER COLUMN tn SET DATA TYPE STRING", reasons.InvalidRequest},
		{"START JOB ALTER TABLE t ALTER COLUMN s SET DATA TYPE label", reasons.InvalidRequest},
		{"START JOB ALTER TABLE t ALTER COLUMN s SET DATA TYPE Nullable(label)", reasons.InvalidRequest},
		{"START JOB ALTER TABLE t ALTER COLUMN d SET DATA TYPE DECIMAL(10, 2)", reasons.InvalidRequest},
		{"START JOB ALTER TABLE t ALTER COLUMN lnk SET DATA TYPE org_id", reasons.DependentsExist},
		{"START JOB ALTER TABLE parent ALTER COLUMN code SET DATA TYPE org_id", reasons.DependentsExist},
		{"START JOB ALTER TABLE t ALTER COLUMN def_bad SET DATA TYPE org_id", reasons.DependentsExist},
		{"START JOB ALTER TABLE t ALTER COLUMN def_null SET DATA TYPE INT64", reasons.DependentsExist},
		{"START JOB ALTER TABLE t ALTER COLUMN ni SET DATA TYPE INT64", reasons.DependentsExist},
		{"ALTER TABLE t ALTER COLUMN s SET DATA TYPE org_id", reasons.InvalidRequest},
		{"ALTER TABLE t ALTER COLUMN ns SET DATA TYPE org_id", reasons.InvalidRequest},
		{"ALTER TABLE t ADD CONSTRAINT ck_s CHECK (s <> '')", reasons.InvalidRequest},
	} {
		if _, err := bindOne(tc.sql); reasonOf(err) != tc.want {
			t.Errorf("%s = %v, want %v", tc.sql, err, tc.want.Reason())
		}
	}

	// Incoming WRITE_ONLY link on parent key returns JOB_IN_PROGRESS before DEPENDENTS_EXIST.
	parentWO := parent.Clone()
	parentWO.IncomingTableLinks[0].Stage = catalog.StageWriteOnly
	catWO := validateCatalog{tables: tables{"parent": parentWO, "t": tbl}, types: cat.types}
	if _, err := bindAlter(t, "START JOB ALTER TABLE parent ALTER COLUMN code SET DATA TYPE org_id", catWO, catWO, catWO); reasonOf(err) != reasons.JobInProgress {
		t.Errorf("SET DATA TYPE on key with WRITE_ONLY incoming link = %v, want JOB_IN_PROGRESS", err)
	}

	// SET DEFAULT is rejected with JOB_IN_PROGRESS when the column has a pending
	// tenant-type conversion or NOT NULL change.
	jid, err := ids.ParseJobID("01947c00-0000-7000-8000-000000000088")
	if err != nil {
		t.Fatal(err)
	}
	tPendingTT, err := catalog.BeginOnlineDDL(tbl, jid, catalog.StartSetColumnTenantType{
		Column: 3, TenantTypeID: ids.TenantTypeID(orgTT.ID), Schema: "public", Name: "org_id",
	})
	if err != nil {
		t.Fatal(err)
	}
	catPendingTT := validateCatalog{tables: tables{"parent": parent, "t": tPendingTT}, types: cat.types}
	if _, err := bindAlter(t, "ALTER TABLE t ALTER COLUMN s SET DEFAULT 'bad value'", catPendingTT, catPendingTT, catPendingTT); reasonOf(err) != reasons.JobInProgress {
		t.Errorf("SET DEFAULT during pending tenant type = %v, want JOB_IN_PROGRESS", err)
	}
	if _, err := bindAlter(t, "ALTER TABLE t ALTER COLUMN ns SET DEFAULT 'ok'", catPendingTT, catPendingTT, catPendingTT); err != nil {
		t.Errorf("SET DEFAULT on unrelated column during pending tenant type = %v, want nil", err)
	}

	tPendingNN, err := catalog.BeginOnlineDDL(tbl, jid, catalog.StartSetNotNull{Column: 4})
	if err != nil {
		t.Fatal(err)
	}
	catPendingNN := validateCatalog{tables: tables{"parent": parent, "t": tPendingNN}, types: cat.types}
	if _, err := bindAlter(t, "ALTER TABLE t ALTER COLUMN ns SET DEFAULT NULL", catPendingNN, catPendingNN, catPendingNN); reasonOf(err) != reasons.JobInProgress {
		t.Errorf("SET DEFAULT NULL during pending SET NOT NULL = %v, want JOB_IN_PROGRESS", err)
	}

	// LINK creation and ADD LINK reject pending SetColumnTenantType on either
	// the link column or the target key column (PK or UNIQUE), including
	// CREATE TABLE ... LINK and Stream/Queue links.
	parentPK := catalog.NewTable(110)
	_, _ = parentPK.AddColumn("code", types.Of(types.String))
	_ = parentPK.SetPrimaryKey("_pkey", []catalog.ColumnID{1})
	parentPKPending, err := catalog.BeginOnlineDDL(parentPK, jid, catalog.StartSetColumnTenantType{
		Column: 1, TenantTypeID: ids.TenantTypeID(orgTT.ID), Schema: "public", Name: "org_id",
	})
	if err != nil {
		t.Fatal(err)
	}
	parentUniquePending, err := catalog.BeginOnlineDDL(parent, jid, catalog.StartSetColumnTenantType{
		Column: 2, TenantTypeID: ids.TenantTypeID(orgTT.ID), Schema: "public", Name: "org_id",
	})
	if err != nil {
		t.Fatal(err)
	}
	child := catalog.NewTable(111)
	_, _ = child.AddColumn("id", types.Of(types.Int64))
	_, _ = child.AddColumn("c", types.Of(types.String))
	_ = child.SetPrimaryKey("_pkey", []catalog.ColumnID{1})
	childPending, err := catalog.BeginOnlineDDL(child, jid, catalog.StartSetColumnTenantType{
		Column: 2, TenantTypeID: ids.TenantTypeID(orgTT.ID), Schema: "public", Name: "org_id",
	})
	if err != nil {
		t.Fatal(err)
	}

	catIncoming := validateCatalog{tables: tables{"parent": parentUniquePending, "parent_pk": parentPKPending, "child": child}, types: cat.types}
	for _, sql := range []string{
		"ALTER TABLE child ADD LINK l_in_u (c) TO parent (code)",
		"ALTER TABLE child ADD LINK l_in_pk (c) TO parent_pk",
	} {
		if _, err := bindAlter(t, sql, catIncoming, catIncoming, catIncoming); reasonOf(err) != reasons.JobInProgress {
			t.Errorf("incoming %s = %v, want JOB_IN_PROGRESS", sql, err)
		}
	}
	for _, sql := range []string{
		"CREATE TABLE c_new_u (id INT64, c STRING, PRIMARY KEY (id), LINK l_u (c) TO parent (code))",
		"CREATE TABLE c_new_pk (id INT64, c STRING, PRIMARY KEY (id), LINK l_pk (c) TO parent_pk)",
		"CREATE STREAM s_new (c STRING, LINK l_s (c) TO parent_pk)",
	} {
		if _, err := bindIn(t, sql, catIncoming, catIncoming); reasonOf(err) != reasons.JobInProgress {
			t.Errorf("%s = %v, want JOB_IN_PROGRESS", sql, err)
		}
	}

	catOutgoing := validateCatalog{tables: tables{"parent": parent, "parent_pk": parentPK, "child": childPending}, types: cat.types}
	for _, sql := range []string{
		"ALTER TABLE child ADD LINK l_out_u (c) TO parent (code)",
		"ALTER TABLE child ADD LINK l_out_pk (c) TO parent_pk",
	} {
		if _, err := bindAlter(t, sql, catOutgoing, catOutgoing, catOutgoing); reasonOf(err) != reasons.JobInProgress {
			t.Errorf("outgoing %s = %v, want JOB_IN_PROGRESS", sql, err)
		}
	}
}

// SET DEFAULT waits only for the jobs that depend on the DEFAULT of the column.
func TestSetDefaultDuringAPendingJob(t *testing.T) {
	orgTT := &catalog.NominalType{ID: 90, Base: types.Of(types.String), IsTenant: true}
	base := catalog.NewTable(101)
	for _, name := range []string{"id", "s"} {
		if _, err := base.AddColumn(name, types.Of(types.String)); err != nil {
			t.Fatal(err)
		}
	}
	nullStr, err := types.NullableOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := base.AddColumn("ns", nullStr); err != nil {
		t.Fatal(err)
	}
	if err := base.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	jid, err := ids.ParseJobID("01947c00-0000-7000-8000-000000000089")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, column string
		spec         catalog.OnlineDDLStart
		want         reasons.Error
	}{
		{"add index", "s", catalog.StartAddIndex{Column: 2}, reasons.Error{}},
		{"add unique", "s", catalog.StartAddUnique{Name: "u_s", Columns: []catalog.ColumnID{2}}, reasons.Error{}},
		{"set not null", "ns", catalog.StartSetNotNull{Column: 3}, reasons.JobInProgress},
		{"set tenant type", "s", catalog.StartSetColumnTenantType{Column: 2, TenantTypeID: ids.TenantTypeID(orgTT.ID), Schema: "public", Name: "org_id"}, reasons.JobInProgress},
		{"add column", "added", catalog.StartBackfillColumn{Column: catalog.Column{Name: "added", Type: nullStr, Default: &catalog.Expression{SQL: "'x'"}}}, reasons.JobInProgress},
	} {
		pending, err := catalog.BeginOnlineDDL(base, jid, tc.spec)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		cat := validateCatalog{tables: tables{"t": pending}, types: map[string]*catalog.NominalType{"org_id": orgTT}}
		_, err = bindAlter(t, "ALTER TABLE t ALTER COLUMN "+tc.column+" SET DEFAULT 'ok'", cat, cat, cat)
		if tc.want == (reasons.Error{}) {
			if err != nil {
				t.Errorf("SET DEFAULT during %s = %v, want nil", tc.name, err)
			}
		} else if reasonOf(err) != tc.want {
			t.Errorf("SET DEFAULT during %s = %v, want %v", tc.name, err, tc.want.Reason())
		}
	}
}
