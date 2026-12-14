package queryprocessor

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// A default LINK checks nothing at a write or a removal. A path across it
// reads the target row, also for a column of the primary key of the target,
// and gives NULL when the row is missing. An ENFORCED link reads no row for a
// column of the primary key.
func TestADefaultLinkChecksNothingAndReadsNullForAMissingRow(t *testing.T) {
	l := startLeader(t, newEnv(t, true))
	batch(t, l,
		step("CREATE TABLE p (id INT64, v INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE c (id INT64, pid INT64, PRIMARY KEY (id), LINK l (pid) TO p)"),
		step("CREATE TABLE e (id INT64, pid INT64, PRIMARY KEY (id), INDEX (pid), LINK l (pid) TO p ENFORCED)"),
	)
	batch(t, l,
		step("INSERT INTO p (id, v) VALUES (1, 10), (2, 20)"),
		step("INSERT INTO c (id, pid) VALUES (1, 1), (2, 9), (3, 2)"),
		step("INSERT INTO e (id, pid) VALUES (1, 1)"),
	)
	null := types.Null()
	wantRows(t, "the paths of the default link", query(t, l, "SELECT c.id, c.l.id, c.l.v, c.l.(id, v) FROM c ORDER BY c.id"), [][]types.Value{
		row(i64(1), i64(1), i64(10), types.StructValue([]types.Value{i64(1), i64(10)})),
		row(i64(2), null, null, null),
		row(i64(3), i64(2), i64(20), types.StructValue([]types.Value{i64(2), i64(20)})),
	})
	batch(t, l, step("DELETE FROM p WHERE id = 2"))
	wantRows(t, "the paths after the removal of a target row", query(t, l, "SELECT c.id, c.l.id FROM c ORDER BY c.id"), [][]types.Value{
		row(i64(1), i64(1)), row(i64(2), null), row(i64(3), null),
	})

	for _, c := range []struct {
		sql      string
		pathRead bool
	}{
		{"EXPLAIN SELECT c.l.id FROM c", true},
		{"EXPLAIN SELECT c.l.(id) FROM c", true},
		{"EXPLAIN SELECT e.l.id FROM e", false},
		{"EXPLAIN SELECT e.l.(id) FROM e", false},
	} {
		res := query(t, l, c.sql)
		got := slices.ContainsFunc(res.Rows, func(r []types.Value) bool { return types.Equal(r[2], str("p")) })
		if got != c.pathRead {
			t.Errorf("%s = %v; a read of p: %t, want %t", c.sql, res.Rows, got, c.pathRead)
		}
	}

	_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step("DELETE FROM p WHERE id = 1")}, nil, nil)
	if errorReason(err) != reasons.DependentsExist {
		t.Errorf("DELETE of a row that an ENFORCED link names = %v, want DEPENDENTS_EXIST", err)
	}
	_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{step("INSERT INTO e (id, pid) VALUES (2, 9)")}, nil, nil)
	if errorReason(err) != reasons.ReferenceViolation {
		t.Errorf("INSERT of a row whose ENFORCED link names no row = %v, want REFERENCE_VIOLATION", err)
	}
	_, err = executeTx(l, t.Context(), tenant.Key{}, []Step{step("TRUNCATE TABLE p")}, nil, nil)
	if errorReason(err) != reasons.DependentsExist {
		t.Errorf("TRUNCATE TABLE of a table that an ENFORCED link points to = %v, want DEPENDENTS_EXIST", err)
	}
	batch(t, l, step("ALTER TABLE e DROP LINK l"))
	batch(t, l, step("TRUNCATE TABLE p"))
	wantRows(t, "the paths after TRUNCATE TABLE", query(t, l, "SELECT c.id, c.l.v FROM c ORDER BY c.id"), [][]types.Value{
		row(i64(1), null), row(i64(2), null), row(i64(3), null),
	})
}

// A condition across a default LINK selects the rows that a read of each
// row selects: a positive condition through the index of the target, and a
// condition that a missing target row passes, such as IS NULL and NOT, and an
// order by a column of the target, without the rows of the index of the
// target, which has no entry for a missing row.
func TestAConditionAcrossADefaultLinkKeepsTheRowsOfAMissingTarget(t *testing.T) {
	l := startLeader(t, newEnv(t, true))
	batch(t, l,
		step("CREATE TABLE p (id INT64, v Nullable(INT64), PRIMARY KEY (id), INDEX (v))"),
		step("CREATE TABLE c (id INT64, pid Nullable(INT64), w INT64, PRIMARY KEY (id), INDEX (pid), INDEX (w), LINK l (pid) TO p)"),
	)
	batch(t, l,
		step("INSERT INTO p (id, v) VALUES (1, 1), (2, 2), (3, NULL)"),
		step("INSERT INTO c (id, pid, w) VALUES (1, 1, 0), (2, 2, 0), (3, 3, 0), (4, 9, 0), (5, NULL, 0)"),
	)
	ids := func(res exec.Result) []int64 {
		var out []int64
		for _, r := range res.Rows {
			out = append(out, r[0].AsInt64())
		}
		return out
	}
	for _, c := range []struct {
		where string
		want  []int64
	}{
		{"c.l.v = 1", []int64{1}},
		{"c.l.v >= 1", []int64{1, 2}},
		{"c.l.v BETWEEN 2 AND 5", []int64{2}},
		{"c.l.v IN (1, 2)", []int64{1, 2}},
		{"c.l.v IN (SELECT q.v FROM p AS q WHERE q.id = 2)", []int64{2}},
		{"c.l.v IS NULL", []int64{3, 4, 5}},
		{"c.l.id IS NULL", []int64{4, 5}},
		{"c.l.v IS NOT DISTINCT FROM NULL", []int64{3, 4, 5}},
		{"NOT (c.l.v = 1)", []int64{2}},
		{"NOT (c.l.v IS NULL)", []int64{1, 2}},
		{"c.w = 0 AND NOT (c.l.v >= 2)", []int64{1}},
	} {
		sql := "SELECT c.id FROM c WHERE " + c.where + " ORDER BY c.id"
		if got := ids(query(t, l, sql)); !slices.Equal(got, c.want) {
			t.Errorf("%s = %v, want %v", sql, got, c.want)
		}
	}
	for _, c := range []struct {
		sql  string
		want []int64
	}{
		{"SELECT c.id FROM c ORDER BY c.l.v NULLS FIRST, c.id", []int64{3, 4, 5, 1, 2}},
		{"SELECT c.id FROM c ORDER BY c.l.v DESC NULLS LAST, c.id LIMIT 4", []int64{2, 1, 3, 4}},
	} {
		if got := ids(query(t, l, c.sql)); !slices.Equal(got, c.want) {
			t.Errorf("%s = %v, want %v", c.sql, got, c.want)
		}
	}
}

// The check of an ENFORCED link of a TENANT KEY table reads the rows of the
// tenant of the removed row, where the tenant column has one value: with no
// other constituent column, any row of the tenant points to the row, and a
// constituent column that is the tenant column matches only the rows whose
// key there is the tenant.
func TestTheCheckOfAnEnforcedLinkReadsTheTenantOfTheRemovedRow(t *testing.T) {
	l := startLeader(t, newEnv(t, true))
	batch(t, l,
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE codes (tn tk_string, code tk_string, PRIMARY KEY (code)) TENANT KEY (tn)"),
		step("CREATE TABLE uses (tn tk_string, id INT64, PRIMARY KEY (id), LINK c (tn) TO codes ENFORCED) TENANT KEY (tn)"),
		step("CREATE TABLE projects (tn tk_string, id INT64, PRIMARY KEY (tn, id)) TENANT KEY (tn)"),
		step("CREATE TABLE tasks (tn tk_string, pid INT64, id INT64, PRIMARY KEY (tn, pid, id), LINK p (tn, pid) TO projects ENFORCED) TENANT KEY (tn)"),
		step("CREATE TABLE notes (tn tk_string, id INT64, pid INT64, PRIMARY KEY (id), INDEX (pid), LINK p (tn, pid) TO projects ENFORCED) TENANT KEY (tn)"),
	)
	acme, err := tkString(l, "acme")
	if err != nil {
		t.Fatal(err)
	}
	other, err := tkString(l, "other")
	if err != nil {
		t.Fatal(err)
	}
	run := func(tn tenant.Key, sql string) error {
		_, err := executeTx(l, t.Context(), tn, []Step{step(sql)}, nil, nil)
		return err
	}
	must := func(tn tenant.Key, sql string) {
		t.Helper()
		if err := run(tn, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	for _, tn := range []tenant.Key{acme, other} {
		must(tn, "INSERT INTO codes (code) VALUES (CAST('acme' AS tk_string)), (CAST('zzz' AS tk_string))")
		must(tn, "INSERT INTO projects (id) VALUES (1), (2), (3)")
	}
	must(acme, "INSERT INTO uses (id) VALUES (1)")
	must(acme, "INSERT INTO tasks (pid, id) VALUES (1, 1)")
	must(acme, "INSERT INTO notes (id, pid) VALUES (1, 2)")
	if err := run(other, "INSERT INTO uses (id) VALUES (1)"); errorReason(err) != reasons.ReferenceViolation {
		t.Errorf("INSERT INTO uses in the tenant other, which has no code other = %v, want REFERENCE_VIOLATION", err)
	}
	for _, c := range []struct {
		tn   tenant.Key
		sql  string
		want reasons.Error
	}{
		{acme, "DELETE FROM codes WHERE code = CAST('zzz' AS tk_string)", reasons.Error{}},
		{acme, "DELETE FROM codes WHERE code = CAST('acme' AS tk_string)", reasons.DependentsExist},
		{other, "DELETE FROM codes WHERE code = CAST('acme' AS tk_string)", reasons.Error{}},
		{acme, "DELETE FROM projects WHERE id = 1", reasons.DependentsExist},
		{acme, "DELETE FROM projects WHERE id = 2", reasons.DependentsExist},
		{acme, "DELETE FROM projects WHERE id = 3", reasons.Error{}},
		{other, "DELETE FROM projects WHERE id IN (1, 2)", reasons.Error{}},
	} {
		if err := run(c.tn, c.sql); errorReason(err) != c.want {
			t.Errorf("%s: %v, want the reason %v", c.sql, err, c.want)
		}
	}
	must(acme, "DELETE FROM uses")
	must(acme, "DELETE FROM codes WHERE code = CAST('acme' AS tk_string)")
}

// A condition across an ENFORCED link of a TENANT KEY table selects the rows
// that point to the matching target rows, in a read-write transaction and in
// a read-only query. The table reads the INDEX of the other column of the
// link when the condition matches more than 1024 target rows. Across two
// links, a middle table without an INDEX finds its rows by its primary key
// when the condition matches few target rows, and drops a target row whose key has another value than the tenant where
// the TENANT KEY column of the link points.
func TestAConditionAcrossAnEnforcedLinkOfTheTenantKeyColumnSelectsTheRowsOfTheTenant(t *testing.T) {
	l := startLeader(t, newEnv(t, true))
	batch(t, l,
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE projects (tn tk_string, id INT64, value_col INT64, PRIMARY KEY (tn, id), INDEX (value_col)) TENANT KEY (tn)"),
		step("CREATE TABLE jobs (tn tk_string, id INT64, pid INT64, PRIMARY KEY (id), INDEX (pid), LINK project (tn, pid) TO projects ENFORCED) TENANT KEY (tn)"),
		step("CREATE TABLE plain_steps (tn tk_string, pid INT64, id INT64, PRIMARY KEY (pid, id), LINK project (tn, pid) TO projects ENFORCED) TENANT KEY (tn)"),
		step("CREATE TABLE logs (tn tk_string, id INT64, spid INT64, sid INT64, PRIMARY KEY (id), INDEX (spid), INDEX (sid), LINK step (spid, sid) TO plain_steps ENFORCED) TENANT KEY (tn)"),
		step("CREATE TABLE boards (tn tk_string, owner tk_string, id INT64, value_col INT64, PRIMARY KEY (owner, id), INDEX (value_col)) TENANT KEY (tn)"),
		step("CREATE TABLE plain_cards (tn tk_string, bid INT64, id INT64, PRIMARY KEY (bid, id), LINK board (tn, bid) TO boards ENFORCED) TENANT KEY (tn)"),
		step("CREATE TABLE card_logs (tn tk_string, id INT64, cbid INT64, cid INT64, PRIMARY KEY (id), INDEX (cbid), INDEX (cid), LINK card (cbid, cid) TO plain_cards ENFORCED) TENANT KEY (tn)"),
	)
	acme, err := tkString(l, "acme")
	if err != nil {
		t.Fatal(err)
	}
	must := func(sql string) {
		t.Helper()
		if _, err := executeTx(l, t.Context(), acme, []Step{step(sql)}, nil, nil); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	const many = 1100
	for lo := 1; lo <= many; lo += 100 {
		var vals []string
		for id := lo; id < lo+100 && id <= many; id++ {
			vals = append(vals, fmt.Sprintf("(%d, 30)", id))
		}
		must("INSERT INTO projects (id, value_col) VALUES " + strings.Join(vals, ", "))
	}
	must(fmt.Sprintf("INSERT INTO projects (id, value_col) VALUES (%d, 10)", many+1))
	must(fmt.Sprintf("INSERT INTO jobs (id, pid) VALUES (1, 1), (2, 1), (3, %d), (4, %d)", many, many+1))
	must(fmt.Sprintf("INSERT INTO plain_steps (pid, id) VALUES (1, 1), (1, 2), (%d, 3)", many+1))
	must(fmt.Sprintf("INSERT INTO logs (id, spid, sid) VALUES (1, 1, 1), (2, 1, 2), (3, %d, 3)", many+1))
	must("INSERT INTO boards (owner, id, value_col) VALUES (CAST('acme' AS tk_string), 1, 30), (CAST('acme' AS tk_string), 2, 10), (CAST('other' AS tk_string), 2, 30)")
	must("INSERT INTO plain_cards (bid, id) VALUES (1, 1), (2, 2)")
	must("INSERT INTO card_logs (id, cbid, cid) VALUES (1, 1, 1), (2, 2, 2)")

	ids := func(rows [][]types.Value) []int64 {
		var out []int64
		for _, r := range rows {
			out = append(out, r[0].AsInt64())
		}
		slices.Sort(out)
		return out
	}
	for _, c := range []struct {
		sql  string
		want []int64
	}{
		{"SELECT j.id FROM jobs AS j WHERE j.project.value_col = 30", []int64{1, 2, 3}},
		{"SELECT j.id FROM jobs AS j WHERE j.project.value_col = 10", []int64{4}},
		{"SELECT l.id FROM logs AS l WHERE l.step.project.value_col = 30", []int64{1, 2}},
		{"SELECT l.id FROM logs AS l WHERE l.step.project.value_col = 10", []int64{3}},
		{"SELECT l.id FROM card_logs AS l WHERE l.card.board.value_col = 30", []int64{1}},
	} {
		res, err := executeTx(l, t.Context(), acme, []Step{step(c.sql)}, nil, nil)
		if err != nil {
			t.Errorf("%s in a read-write transaction: %v", c.sql, err)
		} else if got := ids(res[0].Rows); !slices.Equal(got, c.want) {
			t.Errorf("%s in a read-write transaction = %v, want %v", c.sql, got, c.want)
		}
		if got := ids(query1(t, l, acme, c.sql).Rows); !slices.Equal(got, c.want) {
			t.Errorf("%s in a query = %v, want %v", c.sql, got, c.want)
		}
	}
}
