package bind

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func TestOnlineAddLinkValidationAndCrossSchemaPrivileges(t *testing.T) {
	cat := newMemCatalog()
	otherNS := catalog.ObjectID(2)
	addOther := func(c *memCatalog) {
		c.names[catalog.NoNamespace]["other"] = catalog.NameTarget{Kind: catalog.KindNamespace, ID: otherNS}
		c.names[otherNS] = map[string]catalog.NameTarget{}
		c.descs[otherNS] = &catalog.Namespace{ID: otherNS}
	}
	addOther(cat)

	parent := catalog.NewTable(20)
	if _, err := parent.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	nullStr, err := types.NullableOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := parent.AddColumn("code", nullStr); err != nil {
		t.Fatal(err)
	}
	if err := parent.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	uID, err := parent.AddUnique("u_code", []catalog.ColumnID{2})
	if err != nil {
		t.Fatal(err)
	}
	cat.addTable(otherNS, "parent", parent)

	child := catalog.NewTable(21)
	if _, err := child.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if _, err := child.AddColumn("pid", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if _, err := child.AddColumn("pcode", types.Of(types.String)); err != nil {
		t.Fatal(err)
	}
	if err := child.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	cat.addTable(catalog.PublicID, "child", child)

	// Missing StagePublic covering index on child fails with INVALID_REQUEST.
	if _, err := bindAlter(t, "START JOB ALTER TABLE child ADD LINK lp (pid) TO other.parent ENFORCED", cat, cat, cat); reasonOf(err) != reasons.InvalidRequest {
		t.Fatalf("missing covering index: got %v, want INVALID_REQUEST", err)
	}
	// Non-StagePublic index on child does not satisfy covering index check.
	woIdx := child.Clone()
	ixID, err := woIdx.AddIndex(2)
	if err != nil {
		t.Fatal(err)
	}
	woIdx.Indexes[0].Stage = catalog.StageWriteOnly
	catWO := newMemCatalog()
	addOther(catWO)
	catWO.addTable(otherNS, "parent", parent)
	catWO.addTable(catalog.PublicID, "child", woIdx)
	if _, err := bindAlter(t, "START JOB ALTER TABLE child ADD LINK lp (pid) TO other.parent ENFORCED", catWO, catWO, catWO); reasonOf(err) != reasons.InvalidRequest {
		t.Fatalf("non-public index %d: got %v, want INVALID_REQUEST", ixID, err)
	}

	// StagePublic covering index succeeds and records ALTER on BOTH schemas.
	if _, err := child.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	if _, err := child.AddIndex(3); err != nil {
		t.Fatal(err)
	}
	pc, _ := newPrivCatalog(t)
	pc.add(otherNS, "parent", parent)
	pc.add(catalog.PublicID, "child", child)
	bound, err := bindPriv(t, pc, "START JOB ALTER TABLE child ADD LINK lp (pid) TO other.parent ENFORCED", Request{})
	if err != nil {
		t.Fatalf("cross-schema ADD LINK ENFORCED: %v", err)
	}
	pub := vn(t, "schema", "public")
	oth := vn(t, "schema", "other")
	if !hasPriv(bound, authz.PrivAlter, authz.SchemaTarget(pub)) || !hasPriv(bound, authz.PrivAlter, authz.SchemaTarget(oth)) {
		t.Fatalf("privileges = %+v, want ALTER on both public and other", bound.Privileges)
	}
	jp, ok := bound.Statement.(*DDLJobPlan)
	if !ok {
		t.Fatalf("statement = %T, want *DDLJobPlan", bound.Statement)
	}
	if _, ok := jp.Op.(AddLinkJobOp); !ok {
		t.Fatalf("op = %T, want AddLinkJobOp", jp.Op)
	}

	jid, _ := ids.ParseJobID("01947c00-0000-7000-8000-000000000901")
	// Pending REBUILD CONSTRAINT on target unique blocks ADD LINK with JOB_IN_PROGRESS.
	parentRebuild, err := catalog.BeginOnlineDDL(parent, jid, catalog.StartRebuildKey{Target: catalog.RebuildUniqueTarget{ConstraintID: uID}, KeyVersion: catalog.KeyVersion1})
	if err != nil {
		t.Fatal(err)
	}
	catR := newMemCatalog()
	addOther(catR)
	catR.addTable(otherNS, "parent", parentRebuild)
	catR.addTable(catalog.PublicID, "child", child)
	if _, err := bindAlter(t, "START JOB ALTER TABLE child ADD LINK lc (pcode) TO other.parent (code) ENFORCED", catR, catR, catR); reasonOf(err) != reasons.JobInProgress {
		t.Fatalf("pending target REBUILD CONSTRAINT: got %v, want JOB_IN_PROGRESS", err)
	}

	// Pending SET NOT NULL on target key column blocks ADD LINK with JOB_IN_PROGRESS.
	parentNN, err := catalog.BeginOnlineDDL(parent, jid, catalog.StartSetNotNull{Column: 2})
	if err != nil {
		t.Fatal(err)
	}
	catNN := newMemCatalog()
	addOther(catNN)
	catNN.addTable(otherNS, "parent", parentNN)
	catNN.addTable(catalog.PublicID, "child", child)
	if _, err := bindAlter(t, "START JOB ALTER TABLE child ADD LINK lc (pcode) TO other.parent (code) ENFORCED", catNN, catNN, catNN); reasonOf(err) != reasons.JobInProgress {
		t.Fatalf("pending target SET NOT NULL: got %v, want JOB_IN_PROGRESS", err)
	}

	// Pending SET DATA TYPE (tenant type) on child link column blocks ADD LINK with JOB_IN_PROGRESS.
	childTT, err := catalog.BeginOnlineDDL(child, jid, catalog.StartSetColumnTenantType{Column: 3, TenantTypeID: 55, Schema: "public", Name: "tt"})
	if err != nil {
		t.Fatal(err)
	}
	catTT := newMemCatalog()
	addOther(catTT)
	catTT.addTable(otherNS, "parent", parent)
	catTT.addTable(catalog.PublicID, "child", childTT)
	if _, err := bindAlter(t, "START JOB ALTER TABLE child ADD LINK lc (pcode) TO other.parent (code) ENFORCED", catTT, catTT, catTT); reasonOf(err) != reasons.JobInProgress {
		t.Fatalf("pending child SET DATA TYPE: got %v, want JOB_IN_PROGRESS", err)
	}

	// Pending ADD LINK blocks DROP LINK with JOB_IN_PROGRESS.
	childLnk, err := catalog.BeginOnlineDDL(child, jid, catalog.StartAddLink{Link: catalog.Link{
		Name: "lp", Columns: []catalog.ColumnID{2}, TargetTable: parent.ID, TargetSchema: "other", TargetName: "parent", Enforced: true,
	}})
	if err != nil {
		t.Fatal(err)
	}
	catL := newMemCatalog()
	addOther(catL)
	catL.addTable(otherNS, "parent", parent)
	catL.addTable(catalog.PublicID, "child", childLnk)
	if _, err := bindAlter(t, "ALTER TABLE child DROP LINK lp", catL, catL, catL); reasonOf(err) != reasons.JobInProgress {
		t.Fatalf("DROP LINK during pending ADD LINK: got %v, want JOB_IN_PROGRESS", err)
	}
}

func TestNonPublicColumnsAndLinksAreHiddenFromSQL(t *testing.T) {
	cat := newMemCatalog()
	parent := catalog.NewTable(30)
	if _, err := parent.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if _, err := parent.AddColumn("secret", types.Of(types.String)); err != nil {
		t.Fatal(err)
	}
	parent.Columns[1].Stage = catalog.StageWriteOnly
	if err := parent.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	cat.addTable(catalog.PublicID, "parent", parent)

	child := catalog.NewTable(31)
	if _, err := child.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if _, err := child.AddColumn("pid", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if _, err := child.AddColumn("hid_del", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if _, err := child.AddColumn("hid_wo", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	child.Columns[2].Stage = catalog.StageDeleteOnly
	child.Columns[3].Stage = catalog.StageWriteOnly
	child.Columns[3].AutoIncrement = true
	if err := child.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := child.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	if _, err := child.AddLink(catalog.Link{
		Name: "p_pub", Columns: []catalog.ColumnID{2}, TargetTable: parent.ID, TargetSchema: "public", TargetName: "parent", Enforced: true, Stage: catalog.StagePublic,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := child.AddLink(catalog.Link{
		Name: "p_wo", Columns: []catalog.ColumnID{2}, TargetTable: parent.ID, TargetSchema: "public", TargetName: "parent", Enforced: true, Stage: catalog.StageWriteOnly,
	}); err != nil {
		t.Fatal(err)
	}
	cat.addTable(catalog.PublicID, "child", child)

	// SELECT * returns only StagePublic columns.
	st, err := bindIn(t, "SELECT * FROM child", cat, cat)
	if err != nil {
		t.Fatalf("SELECT *: %v", err)
	}
	sel := st.(*Select)
	var names []string
	for _, c := range sel.Columns {
		names = append(names, c.Name)
	}
	if !slices.Equal(names, []string{"id", "pid"}) {
		t.Fatalf("SELECT * columns = %v, want [id pid]", names)
	}

	for _, sql := range []string{
		"SELECT hid_del FROM child",
		"SELECT hid_wo FROM child",
		"INSERT INTO child (id, pid, hid_wo) VALUES (1, 1, 1)",
		"UPDATE child SET hid_wo = 1 WHERE id = 1",
		"UPDATE child SET pid = 1 WHERE id = 1 RETURNING hid_wo",
		"INSERT INTO child (id, pid) VALUES (1, 1) ON CONFLICT (hid_wo) DO NOTHING",
		"SET AUTO_INCREMENT ON child (hid_wo) = 10",
		"SELECT p_wo.id FROM child",
		"SELECT p_pub.secret FROM child",
		"SELECT p_wo.(id) FROM child",
		"SELECT p_pub.(secret) FROM child",
	} {
		if _, err := bindIn(t, sql, cat, cat); reasonOf(err) != reasons.ObjectNotFound {
			t.Errorf("%s: got %v, want OBJECT_NOT_FOUND", sql, err)
		}
	}
}

func TestAlterRejectsHiddenStagedColumns(t *testing.T) {
	stType, err := types.StructOf([]types.Field{{Name: "a", Type: types.Of(types.Int64)}})
	if err != nil {
		t.Fatal(err)
	}
	nullSt, err := types.NullableOf(stType)
	if err != nil {
		t.Fatal(err)
	}
	nullInt, err := types.NullableOf(types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	base := catalog.NewTable(40)
	if _, err := base.AddColumn("id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if err := base.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	jid, _ := ids.ParseJobID("01947c00-0000-7000-8000-000000000902")
	for _, stage := range []catalog.SchemaStage{catalog.StageDeleteOnly, catalog.StageWriteOnly} {
		for _, tc := range []struct {
			name string
			col  catalog.Column
			sqls []string
		}{
			{
				name: "default",
				col:  catalog.Column{Name: "hid", Type: nullInt, Default: &catalog.Expression{SQL: "1"}, HasOriginDefault: true},
				sqls: []string{
					"ALTER TABLE t ALTER COLUMN hid DROP DEFAULT",
					"ALTER TABLE t ALTER COLUMN hid SET DEFAULT 2",
					"ALTER TABLE t RENAME COLUMN hid TO hid2",
					"ALTER TABLE t DROP COLUMN hid",
					"ALTER TABLE t ALTER COLUMN hid SET DATA TYPE INT64",
				},
			},
			{
				name: "generated",
				col:  catalog.Column{Name: "hid", Type: types.Of(types.Int64), Generated: &catalog.Expression{SQL: "id + 1"}, HasOriginDefault: true},
				sqls: []string{
					"ALTER TABLE t ALTER COLUMN hid DROP EXPRESSION",
					"ALTER TABLE t RENAME COLUMN hid TO hid2",
				},
			},
			{
				name: "struct",
				col:  catalog.Column{Name: "hid", Type: nullSt, Default: &catalog.Expression{SQL: "NULL"}, HasOriginDefault: true},
				sqls: []string{
					"ALTER TABLE t ALTER COLUMN hid ADD FIELD b Nullable(INT64)",
					"ALTER TABLE t ALTER COLUMN hid RENAME FIELD a TO c",
					"ALTER TABLE t ALTER COLUMN hid DROP FIELD a",
				},
			},
		} {
			pending, err := catalog.BeginOnlineDDL(base, jid, catalog.StartBackfillColumn{Column: tc.col})
			if err != nil {
				t.Fatalf("%s/%s: %v", stage, tc.name, err)
			}
			if stage == catalog.StageWriteOnly {
				pending, err = catalog.PromoteToWriteOnly(pending, jid)
				if err != nil {
					t.Fatalf("%s/%s promote: %v", stage, tc.name, err)
				}
			}
			catP := newMemCatalog()
			catP.addTable(catalog.PublicID, "t", pending)
			for _, sql := range tc.sqls {
				if _, err := bindAlter(t, sql, catP, catP, catP); reasonOf(err) != reasons.JobInProgress {
					t.Errorf("%s/%s %s (with pending job): got %v, want JOB_IN_PROGRESS", stage, tc.name, sql, err)
				}
			}
			orphan := pending.Clone()
			orphan.PendingDDL = nil
			catO := newMemCatalog()
			catO.addTable(catalog.PublicID, "t", orphan)
			for _, sql := range tc.sqls {
				if _, err := bindAlter(t, sql, catO, catO, catO); reasonOf(err) != reasons.ObjectNotFound {
					t.Errorf("%s/%s %s (without pending job): got %v, want OBJECT_NOT_FOUND", stage, tc.name, sql, err)
				}
			}
		}
	}
}

func TestMandatoryLinkCycleWithConcurrentJobs(t *testing.T) {
	nullInt, err := types.NullableOf(types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	makePair := func() (a, b *catalog.Table) {
		a = catalog.NewTable(50)
		_, _ = a.AddColumn("id", types.Of(types.Int64))
		_, _ = a.AddColumn("bid", nullInt)
		_ = a.SetPrimaryKey("_pkey", []catalog.ColumnID{1})
		_, _ = a.AddIndex(2)

		b = catalog.NewTable(51)
		_, _ = b.AddColumn("id", types.Of(types.Int64))
		_, _ = b.AddColumn("aid", types.Of(types.Int64))
		_ = b.SetPrimaryKey("_pkey", []catalog.ColumnID{1})
		_, _ = b.AddIndex(2)

		_, _ = a.AddLink(catalog.Link{
			Name: "lb", Columns: []catalog.ColumnID{2}, TargetTable: b.ID, TargetSchema: "public", TargetName: "b", Enforced: true, Stage: catalog.StagePublic,
		})
		b.AddIncomingTableLink(catalog.IncomingTableLink{
			ChildKind: catalog.KindTable, Table: a.ID, Link: 1, TableName: "public.a", LinkName: "lb", Enforced: true, Stage: catalog.StagePublic,
		})
		return a, b
	}
	jid, _ := ids.ParseJobID("01947c00-0000-7000-8000-000000000903")

	// Order 1: a has StageWriteOnly SET NOT NULL on a.bid; starting b -> a ENFORCED must fail.
	a1, b1 := makePair()
	a1, err = catalog.BeginOnlineDDL(a1, jid, catalog.StartSetNotNull{Column: 2})
	if err != nil {
		t.Fatal(err)
	}
	cat1 := newMemCatalog()
	cat1.addTable(catalog.PublicID, "a", a1)
	cat1.addTable(catalog.PublicID, "b", b1)
	if _, err := bindAlter(t, "START JOB ALTER TABLE b ADD LINK la (aid) TO a ENFORCED", cat1, cat1, cat1); reasonOf(err) != reasons.InvalidRequest {
		t.Fatalf("order 1 (pending SET NOT NULL then ADD LINK): got %v, want INVALID_REQUEST", err)
	}

	// Order 2: b has StageWriteOnly ADD LINK b -> a ENFORCED; starting SET NOT NULL on a.bid must fail.
	a2, b2 := makePair()
	b2, err = catalog.BeginOnlineDDL(b2, jid, catalog.StartAddLink{Link: catalog.Link{
		Name: "la", Columns: []catalog.ColumnID{2}, TargetTable: a2.ID, TargetSchema: "public", TargetName: "a", Enforced: true,
	}})
	if err != nil {
		t.Fatal(err)
	}
	a2.AddIncomingTableLink(catalog.IncomingTableLink{
		ChildKind: catalog.KindTable, Table: b2.ID, Link: 1, TableName: "public.b", LinkName: "la", Enforced: true, Stage: catalog.StageWriteOnly,
	})
	cat2 := newMemCatalog()
	cat2.addTable(catalog.PublicID, "a", a2)
	cat2.addTable(catalog.PublicID, "b", b2)
	if _, err := bindAlter(t, "START JOB ALTER TABLE a ALTER COLUMN bid SET DATA TYPE INT64", cat2, cat2, cat2); reasonOf(err) != reasons.InvalidRequest {
		t.Fatalf("order 2 (pending ADD LINK then SET NOT NULL): got %v, want INVALID_REQUEST", err)
	}
}
