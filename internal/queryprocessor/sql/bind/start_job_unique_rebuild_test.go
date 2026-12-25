package bind

import (
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

func TestStartJobBindUniqueAndRebuildOps(t *testing.T) {
	tbl := catalog.NewTable(70)
	for _, c := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "a", Type: types.Of(types.String)},
		{Name: "b", Type: types.Of(types.Int64)},
	} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	ixID, err := tbl.AddIndex(2)
	if err != nil {
		t.Fatal(err)
	}
	uID, err := tbl.AddUnique("u_b", []catalog.ColumnID{3})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddCheck("ck_b", catalog.Expression{SQL: "b >= 0"}); err != nil {
		t.Fatal(err)
	}

	bindOne := func(sql string) (Statement, error) {
		var u, r, s int
		return bindAlter(t, sql, oneTable{t: tbl, reads: &u}, oneTable{t: tbl, reads: &r}, oneTable{t: tbl, reads: &s})
	}

	// ADD CONSTRAINT UNIQUE binds AddUniqueJobOp.
	st, err := bindOne("START JOB ALTER TABLE t ADD CONSTRAINT u_a UNIQUE (a)")
	if err != nil {
		t.Fatalf("ADD UNIQUE: %v", err)
	}
	plan, ok := st.(*DDLJobPlan)
	if !ok {
		t.Fatalf("plan = %T, want *DDLJobPlan", st)
	}
	au, ok := plan.Op.(AddUniqueJobOp)
	if !ok || au.Name != "u_a" || !slices.Equal(au.Columns, []catalog.ColumnID{2}) {
		t.Fatalf("AddUniqueJobOp = %T (%+v), want u_a on [2]", plan.Op, plan.Op)
	}

	// REBUILD INDEX binds RebuildIndexJobOp.
	st, err = bindOne("START JOB ALTER TABLE t REBUILD INDEX (a)")
	if err != nil {
		t.Fatalf("REBUILD INDEX: %v", err)
	}
	ri, ok := st.(*DDLJobPlan).Op.(RebuildIndexJobOp)
	if !ok || ri.IndexID != ixID {
		t.Fatalf("RebuildIndexJobOp = %+v, want IndexID=%d", st.(*DDLJobPlan).Op, ixID)
	}

	// REBUILD CONSTRAINT binds RebuildUniqueJobOp.
	st, err = bindOne("START JOB ALTER TABLE t REBUILD CONSTRAINT u_b")
	if err != nil {
		t.Fatalf("REBUILD CONSTRAINT: %v", err)
	}
	ru, ok := st.(*DDLJobPlan).Op.(RebuildUniqueJobOp)
	if !ok || ru.ConstraintID != uID {
		t.Fatalf("RebuildUniqueJobOp = %+v, want ConstraintID=%d", st.(*DDLJobPlan).Op, uID)
	}

	// Error cases & unimplemented future DDL ops.
	for _, tc := range []struct {
		sql  string
		want reasons.Error
	}{
		{"START JOB ALTER TABLE t ADD CONSTRAINT u_dup UNIQUE (b)", reasons.InvalidRequest},
		{"START JOB ALTER TABLE t ADD CONSTRAINT u_b UNIQUE (a)", reasons.ObjectAlreadyExists},
		{"START JOB ALTER TABLE t REBUILD INDEX (b)", reasons.ObjectNotFound},
		{"START JOB ALTER TABLE t REBUILD CONSTRAINT missing", reasons.ObjectNotFound},
		{"START JOB ALTER TABLE t REBUILD CONSTRAINT _pkey", reasons.InvalidRequest},
		{"START JOB ALTER TABLE t REBUILD CONSTRAINT ck_b", reasons.InvalidRequest},
		{"START JOB ALTER TABLE t ALTER COLUMN a SET DATA TYPE Nullable(STRING)", reasons.InvalidRequest},
		{"START JOB ALTER TABLE t ADD LINK l (b) TO t ENFORCED", reasons.InvalidRequest},
	} {
		if _, err := bindOne(tc.sql); reasonOf(err) != tc.want {
			t.Errorf("%s = %v, want %v", tc.sql, err, tc.want.Reason())
		}
	}
	st, err = bindOne("START JOB ALTER TABLE t ADD COLUMN c INT64 AS (b + 1) STORED")
	if err != nil {
		t.Fatalf("ADD COLUMN generated = %v, want nil", err)
	}
	if _, ok := st.(*DDLJobPlan).Op.(BackfillColumnJobOp); !ok {
		t.Fatalf("ADD COLUMN generated op = %T, want BackfillColumnJobOp", st.(*DDLJobPlan).Op)
	}

	// Pending ADD CONSTRAINT UNIQUE blocks DROP CONSTRAINT with JOB_IN_PROGRESS.
	jid, _ := ids.ParseJobID("01947c00-0000-7000-8000-000000000601")
	withPending, err := catalog.BeginOnlineDDL(tbl, jid, catalog.StartAddUnique{Name: "u_a", Columns: []catalog.ColumnID{2}, KeyVersion: catalog.KeyVersion1})
	if err != nil {
		t.Fatal(err)
	}
	var u, r, s int
	if _, err := bindAlter(t, "ALTER TABLE t DROP CONSTRAINT u_a", oneTable{t: withPending, reads: &u}, oneTable{t: withPending, reads: &r}, oneTable{t: withPending, reads: &s}); reasonOf(err) != reasons.JobInProgress {
		t.Fatalf("DROP CONSTRAINT during pending ADD UNIQUE = %v, want JOB_IN_PROGRESS", err)
	}
	if _, err := bindAlter(t, "START JOB ALTER TABLE t REBUILD CONSTRAINT u_a", oneTable{t: withPending, reads: &u}, oneTable{t: withPending, reads: &r}, oneTable{t: withPending, reads: &s}); reasonOf(err) != reasons.JobInProgress {
		t.Fatalf("REBUILD CONSTRAINT on pending ADD UNIQUE = %v, want JOB_IN_PROGRESS", err)
	}

	// Pending REBUILD CONSTRAINT blocks DROP CONSTRAINT with JOB_IN_PROGRESS.
	withRebuild, err := catalog.BeginOnlineDDL(tbl, jid, catalog.StartRebuildKey{Target: catalog.RebuildUniqueTarget{ConstraintID: uID}, KeyVersion: catalog.KeyVersion1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := bindAlter(t, "ALTER TABLE t DROP CONSTRAINT u_b", oneTable{t: withRebuild, reads: &u}, oneTable{t: withRebuild, reads: &r}, oneTable{t: withRebuild, reads: &s}); reasonOf(err) != reasons.JobInProgress {
		t.Fatalf("DROP CONSTRAINT during REBUILD CONSTRAINT = %v, want JOB_IN_PROGRESS", err)
	}

	// Non-public uniques are hidden from ON CONFLICT, semiCovered, and WATCH.
	bt := Table{Def: withPending, Name: "public.t", NameIdent: qualifiedIdent("public.t")}
	if _, err := conflictKeys([]*syntax.Ident{{Name: "a"}}, bt); reasonOf(err) != reasons.InvalidRequest {
		t.Fatalf("ON CONFLICT (a) on pending unique = %v, want INVALID_REQUEST", err)
	}
	allKeys, err := conflictKeys(nil, bt)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range allKeys {
		if cid, ok := k.Unique(); ok && cid != uID {
			t.Fatalf("ON CONFLICT bare returned non-public unique id=%d", cid)
		}
	}
	t2 := catalog.NewTable(71)
	_, _ = t2.AddColumn("id", types.Of(types.Int64))
	_, _ = t2.AddColumn("u", types.Of(types.String))
	_ = t2.SetPrimaryKey("_pkey", []catalog.ColumnID{1})
	t2, err = catalog.BeginOnlineDDL(t2, jid, catalog.StartAddUnique{Name: "u_u", Columns: []catalog.ColumnID{2}, KeyVersion: catalog.KeyVersion1})
	if err != nil {
		t.Fatal(err)
	}
	bt2 := Table{Def: t2, Name: "public.t2", NameIdent: qualifiedIdent("public.t2")}
	if semiCovered(&bt2, []int{1}) {
		t.Fatal("semiCovered returned true for StageDeleteOnly unique")
	}
	if _, wKeys := tableUniqueKeys(&bt2); len(wKeys) != 1 {
		t.Fatalf("tableUniqueKeys returned %d keys (want 1 = PK only)", len(wKeys))
	}
}
