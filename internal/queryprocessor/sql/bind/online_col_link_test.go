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
