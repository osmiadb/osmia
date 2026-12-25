package plan

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
)

func TestNonPublicUniquesHiddenFromPlannerKeysAndOrder(t *testing.T) {
	tbl := uniques(t)
	jid1, err := ids.ParseJobID("01947c00-0000-7000-8000-000000000501")
	if err != nil {
		t.Fatal(err)
	}
	// Mark mm_u2 (ID 4, column u2) as StageWriteOnly via PendingAddUnique, and
	// add a StageDeleteOnly shadow rebuild of zz_u1 (ID 2, column u1).
	for i := range tbl.Uniques {
		if tbl.Uniques[i].Name == "mm_u2" {
			tbl.Uniques[i].Stage = catalog.StageWriteOnly
			tbl.PendingDDL = append(tbl.PendingDDL, catalog.PendingAddUnique{
				Header:       catalog.PendingDDLHeader{JobID: jid1, Stage: catalog.StageWriteOnly},
				ConstraintID: tbl.Uniques[i].ID,
			})
		}
	}
	jid2, err := ids.ParseJobID("01947c00-0000-7000-8000-000000000502")
	if err != nil {
		t.Fatal(err)
	}
	oldZZ := tbl.Uniques[0].ID
	tbl.MaxConstraintID++
	shadowZZ := tbl.MaxConstraintID
	tbl.Uniques = append(tbl.Uniques, catalog.Unique{
		ID:         shadowZZ,
		Name:       "zz_u1",
		Columns:    []catalog.ColumnID{2},
		KeyVersion: catalog.KeyVersion1,
		Stage:      catalog.StageDeleteOnly,
	})
	tbl.PendingDDL = append(tbl.PendingDDL, catalog.PendingRebuildKey{
		Header:     catalog.PendingDDLHeader{JobID: jid2, Stage: catalog.StageDeleteOnly},
		Target:     catalog.RebuildUniqueTarget{ConstraintID: shadowZZ},
		KeyVersion: catalog.KeyVersion1,
	})

	keys := pkAndUniqueKeyDefs(tbl)
	for _, k := range keys[1:] {
		cid, _ := k.key.Unique()
		if k.name == "mm_u2" {
			t.Fatalf("pkAndUniqueKeyDefs exposed StageWriteOnly unique mm_u2 (id=%d)", cid)
		}
		if k.name == "zz_u1" && cid != oldZZ {
			t.Fatalf("pkAndUniqueKeyDefs exposed shadow unique zz_u1 id=%d, want public id=%d", cid, oldZZ)
		}
	}

	if got := formatReads(Reads(planOf(t, tbl, "SELECT * FROM t WHERE u2 = 5", nil))); got != "TABLE public.t PRIMARY_KEY ()" {
		t.Fatalf("Reads(u2=5) with StageWriteOnly mm_u2 = %q, want PK full scan", got)
	}
	if got := formatReads(Reads(planOf(t, tbl, "SELECT * FROM t WHERE u1 = 5", nil))); got != "TABLE public.t UNIQUE zz_u1 (u1)" {
		t.Fatalf("Reads(u1=5) during REBUILD CONSTRAINT = %q, want public zz_u1", got)
	}

	// Verify uniqueOrder ignores non-public unique constraints and honors PUBLIC ones.
	tblOnlyU := catalog.NewTable(99)
	if _, err := tblOnlyU.AddColumn("id", tbl.Columns[0].Type); err != nil {
		t.Fatal(err)
	}
	if _, err := tblOnlyU.AddColumn("v", tbl.Columns[2].Type); err != nil {
		t.Fatal(err)
	}
	if err := tblOnlyU.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	uid, err := tblOnlyU.AddUnique("u_v", []catalog.ColumnID{2})
	if err != nil {
		t.Fatal(err)
	}
	sortKeys := []bind.SortKey{{Value: bind.ColumnAt(1, 0, "v", tblOnlyU.Columns[1].Type)}}
	for _, stage := range []catalog.SchemaStage{catalog.StageDeleteOnly, catalog.StageWriteOnly} {
		tblOnlyU.Uniques[0].Stage = stage
		tblOnlyU.PendingDDL = []catalog.PendingDDL{catalog.PendingAddUnique{
			Header:       catalog.PendingDDLHeader{JobID: jid1, Stage: stage},
			ConstraintID: uid,
		}}
		p := planOf(t, tblOnlyU, "SELECT DISTINCT v FROM t", nil)
		s := Scans(p)[0]
		if uniqueOrder(s, sortKeys) {
			t.Fatalf("uniqueOrder returned true for %s unique constraint", stage)
		}
	}
	tblOnlyU.Uniques[0].Stage = catalog.StagePublic
	tblOnlyU.PendingDDL = nil
	p := planOf(t, tblOnlyU, "SELECT DISTINCT v FROM t", nil)
	s := Scans(p)[0]
	if !uniqueOrder(s, sortKeys) {
		t.Fatal("uniqueOrder returned false for PUBLIC unique constraint")
	}
}
