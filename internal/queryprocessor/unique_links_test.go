package queryprocessor

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// txFails runs the statements sqls in one transaction of p, and fails the
// test unless the transaction fails with reason.
func txFails(t *testing.T, p *Processor, what string, reason reasons.Error, sqls ...string) {
	t.Helper()
	steps := make([]Step, len(sqls))
	for i, s := range sqls {
		steps[i] = step(s)
	}
	_, err := executeTx(p, t.Context(), tenant.Key{}, steps, nil, nil)
	if got := errorReason(err); got != reason {
		t.Errorf("%s = %v, want %s", what, err, reason.Reason())
	}
}

// An ENFORCED link to a UNIQUE constraint needs a row with the values of the
// tuple, takes away no tuple that a statement moves to another row, and
// keeps a tuple that a row still names.
func TestAnEnforcedLinkToAUniqueConstraintKeepsItsTuples(t *testing.T) {
	l := startLeader(t, newEnv(t, true))
	batch(t, l,
		step("CREATE TABLE p (id INT64, code Nullable(STRING), PRIMARY KEY (id), CONSTRAINT u_code UNIQUE (code))"),
		step("CREATE TABLE c (id INT64, pcode Nullable(STRING), PRIMARY KEY (id), INDEX (pcode), LINK l (pcode) TO p (code) ENFORCED)"),
	)
	batch(t, l,
		step("INSERT INTO p (id, code) VALUES (1, 'A'), (2, 'B'), (3, NULL)"),
		step("INSERT INTO c (id, pcode) VALUES (10, 'A'), (11, 'B'), (12, NULL)"),
	)
	txFails(t, l, "INSERT of a row that names no tuple", reasons.ReferenceViolation, "INSERT INTO c (id, pcode) VALUES (13, 'Z')")
	txFails(t, l, "UPDATE of a tuple that a row names", reasons.DependentsExist, "UPDATE p SET code = 'Z' WHERE id = 1")
	txFails(t, l, "DELETE of a row whose tuple a row names", reasons.DependentsExist, "DELETE FROM p WHERE id = 2")
	batch(t, l, step("UPDATE p SET code = CASE code WHEN 'A' THEN 'B' WHEN 'B' THEN 'A' END WHERE id IN (1, 2)"))
	batch(t, l, step("DELETE FROM p WHERE id = 3"))
	wantRows(t, "the paths of the link", query(t, l, "SELECT c.id, c.l.id FROM c ORDER BY c.id"), [][]types.Value{
		row(i64(10), i64(2)), row(i64(11), i64(1)), row(i64(12), types.Null()),
	})
	txFails(t, l, "DROP CONSTRAINT of a unique constraint that a link names", reasons.DependentsExist, "ALTER TABLE p DROP CONSTRAINT u_code")
}

// A path across a link to a UNIQUE constraint reads the span of the entries
// of the values of the link, which the transaction records also when no
// entry is there, and then the row of the entry, unless the entry holds each
// column that the statement reads through the path: a write of another
// column of the row then does not conflict with it. EXPLAIN gives the read of
// the constraint. The checks of an ENFORCED link read the span of the tuple
// that a row names, and the rows that point to a tuple that a statement
// takes away, so a write of either conflicts with them.
func TestAPathAcrossALinkToAUniqueConstraintReadsItsEntries(t *testing.T) {
	setup := func(t *testing.T) *Processor {
		l := newEnv(t, true).start(t, &fixedClock{t0})
		batch(t, l,
			step("CREATE TABLE p (id INT64, code STRING, v INT64, PRIMARY KEY (id), CONSTRAINT u_code UNIQUE (code))"),
			step("CREATE TABLE c (id INT64, pcode Nullable(STRING), PRIMARY KEY (id), LINK l (pcode) TO p (code))"),
			step("CREATE TABLE e (id INT64, pcode Nullable(STRING), PRIMARY KEY (id), INDEX (pcode), LINK l (pcode) TO p (code) ENFORCED)"),
			step("CREATE TABLE u (id INT64, PRIMARY KEY (id))"),
		)
		batch(t, l, step("INSERT INTO p (id, code, v) VALUES (1, 'A', 10), (2, 'B', 20)"), step("INSERT INTO c (id, pcode) VALUES (1, 'A'), (2, 'Z')"))
		return l
	}
	l := setup(t)
	res := query(t, l, "EXPLAIN SELECT c.l.v FROM c")
	if !slices.ContainsFunc(res.Rows, func(r []types.Value) bool {
		return types.Equal(r[2], str("p")) && types.Equal(r[3], str("UNIQUE")) && types.Equal(r[4], str("u_code"))
	}) {
		t.Errorf("EXPLAIN SELECT c.l.v FROM c = %v, want the read of the constraint u_code of p", res.Rows)
	}
	for _, c := range []struct {
		name     string
		a, b     []Step
		conflict bool
	}{
		{"a covered path, and a write of another column of its row", []Step{step("SELECT c.l.id FROM c WHERE c.id = 1"), step("INSERT INTO u (id) VALUES (1)")}, []Step{step("UPDATE p SET v = 11 WHERE id = 1")}, false},
		{"a path that reads the row, and a write of the row", []Step{step("SELECT c.l.v FROM c WHERE c.id = 1"), step("INSERT INTO u (id) VALUES (1)")}, []Step{step("UPDATE p SET v = 11 WHERE id = 1")}, true},
		{"a path to a missing tuple, and an insert of the tuple", []Step{step("SELECT c.l.id FROM c WHERE c.id = 2"), step("INSERT INTO u (id) VALUES (1)")}, []Step{step("INSERT INTO p (id, code, v) VALUES (3, 'Z', 30)")}, true},
		{"a path to a missing tuple, and an insert of another tuple", []Step{step("SELECT c.l.id FROM c WHERE c.id = 2"), step("INSERT INTO u (id) VALUES (1)")}, []Step{step("INSERT INTO p (id, code, v) VALUES (3, 'Y', 30)")}, false},
		{"a row that names a tuple, and a change of the tuple", []Step{step("INSERT INTO e (id, pcode) VALUES (1, 'B')")}, []Step{step("UPDATE p SET code = 'Q' WHERE id = 2")}, true},
		{"a change of a tuple, and a row that names it", []Step{step("UPDATE p SET code = 'Q' WHERE id = 2")}, []Step{step("INSERT INTO e (id, pcode) VALUES (1, 'B')")}, true},
		{"a change of another column, and a row that names the tuple", []Step{step("UPDATE p SET v = 21 WHERE id = 2")}, []Step{step("INSERT INTO e (id, pcode) VALUES (1, 'B')")}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			l := setup(t)
			a := begin(t, l)
			runIn(t, a, c.a...)
			batch(t, l, c.b...)
			err := commitTx(t.Context(), l, a, l.committer.Commit)
			switch {
			case c.conflict && !errors.Is(err, errConflict):
				t.Errorf("the commit of A = %v, want a conflict", err)
			case !c.conflict && err != nil:
				t.Errorf("the commit of A = %v, want nil", err)
			}
		})
	}
}

// A condition and an order across a link to a UNIQUE constraint select and
// order the rows that a read of each row selects and orders, through the
// indexes of the target and of the child, for an ENFORCED link and for a
// default one, with rows whose link is unset and tuples that no row has: a
// selective condition on the child reads the target of each of its rows, and
// a selective condition on the target pulls its rows back to the child.
func TestAConditionAndAnOrderAcrossALinkToAUniqueConstraintAgreeWithEachRow(t *testing.T) {
	l := startLeader(t, newEnv(t, true))
	batch(t, l,
		step("CREATE TABLE p (id INT64, code Nullable(STRING), v Nullable(INT64), PRIMARY KEY (id), UNIQUE (code), INDEX (v))"),
		step("CREATE TABLE e (id INT64, pcode Nullable(STRING), w INT64, s INT64, PRIMARY KEY (id), INDEX (pcode), INDEX (w), INDEX (s), LINK l (pcode) TO p (code) ENFORCED)"),
		step("CREATE TABLE d (id INT64, pcode Nullable(STRING), w INT64, s INT64, PRIMARY KEY (id), INDEX (pcode), INDEX (w), INDEX (s), LINK l (pcode) TO p (code))"),
	)
	rng := rand.New(rand.NewPCG(1671, 36))
	code := func(n int) string { return fmt.Sprintf("k%d", n) }
	var ps, es, ds []string
	for i := range 40 {
		c, v := "'"+code(i)+"'", fmt.Sprint(rng.IntN(5))
		if i%7 == 0 {
			c = "NULL"
		}
		if i%5 == 0 {
			v = "NULL"
		}
		ps = append(ps, fmt.Sprintf("(%d, %s, %s)", i, c, v))
	}
	for i := range 120 {
		n := rng.IntN(40)
		ec := "'" + code(n) + "'"
		if n%7 == 0 || rng.IntN(6) == 0 {
			ec = "NULL"
		}
		dc := "'" + code(rng.IntN(60)) + "'"
		if rng.IntN(6) == 0 {
			dc = "NULL"
		}
		es = append(es, fmt.Sprintf("(%d, %s, %d, %d)", i, ec, rng.IntN(3), i%30))
		ds = append(ds, fmt.Sprintf("(%d, %s, %d, %d)", i, dc, rng.IntN(3), i%30))
	}
	batch(t, l,
		step("INSERT INTO p (id, code, v) VALUES "+strings.Join(ps, ", ")),
		step("INSERT INTO e (id, pcode, w, s) VALUES "+strings.Join(es, ", ")),
		step("INSERT INTO d (id, pcode, w, s) VALUES "+strings.Join(ds, ", ")),
	)
	ids := func(sql string) []int64 {
		var out []int64
		for _, r := range query(t, l, sql).Rows {
			out = append(out, r[0].AsInt64())
		}
		return out
	}
	for _, tbl := range []string{"e", "d"} {
		for _, c := range []struct{ cond, oracle string }{
			{"x.l.v = 2", "COALESCE(x.l.v = 2, FALSE)"},
			{"x.l.v IN (1, 3) AND x.w = 1", "COALESCE(x.l.v IN (1, 3), FALSE) AND x.w + 0 = 1"},
			{"x.l.v >= 3", "COALESCE(x.l.v >= 3, FALSE)"},
			{"x.l.code = 'k3'", "COALESCE(x.l.code = 'k3', FALSE)"},
			{"x.l.v IS NULL", "COALESCE(x.l.v, -1) = -1"},
			{"NOT (x.l.v = 2)", "COALESCE(NOT (x.l.v = 2), FALSE)"},
			{"x.s = 7 AND x.l.v >= 0", "x.s + 0 = 7 AND COALESCE(x.l.v >= 0, FALSE)"},
			{"x.s = 7 AND NOT (x.l.v = 2)", "x.s + 0 = 7 AND COALESCE(NOT (x.l.v = 2), FALSE)"},
			{"x.s IN (1, 2, 3) AND x.l.v IS NULL", "x.s + 0 IN (1, 2, 3) AND COALESCE(x.l.v, -1) = -1"},
		} {
			got := ids("SELECT x.id FROM " + tbl + " AS x WHERE " + c.cond + " ORDER BY x.id")
			want := ids("SELECT x.id FROM " + tbl + " AS x WHERE " + c.oracle + " ORDER BY x.id")
			if !slices.Equal(got, want) {
				t.Errorf("%s WHERE %s = %v, want %v", tbl, c.cond, got, want)
			}
		}
		for _, c := range []struct{ order, oracle string }{
			{"x.l.v NULLS FIRST, x.id", "COALESCE(x.l.v, -1), x.id"},
			{"x.l.v DESC NULLS LAST, x.id DESC", "COALESCE(x.l.v, -1) DESC, x.id DESC"},
		} {
			got := ids("SELECT x.id FROM " + tbl + " AS x ORDER BY " + c.order)
			want := ids("SELECT x.id FROM " + tbl + " AS x ORDER BY " + c.oracle)
			if !slices.Equal(got, want) {
				t.Errorf("%s ORDER BY %s = %v, want %v", tbl, c.order, got, want)
			}
		}
	}
}

// An ENFORCED link of a table without TENANT KEY can name a UNIQUE
// constraint of a SHARED table: a path, a condition, and an order across it
// read the target through the key of the constraint.
func TestALinkToAUniqueConstraintOfASharedTable(t *testing.T) {
	l := startLeader(t, newEnv(t, true))
	batch(t, l,
		step("CREATE TABLE plans (id INT64, code STRING, tier INT64, PRIMARY KEY (id), UNIQUE (code), INDEX (tier)) SHARED"),
		step("CREATE TABLE subs (id INT64, plan Nullable(STRING), PRIMARY KEY (id), INDEX (plan), LINK p (plan) TO plans (code) ENFORCED)"),
	)
	batch(t, l, step("INSERT INTO plans (id, code, tier) VALUES (1, 'gold', 3), (2, 'free', 1), (3, 'pro', 2)"))
	batch(t, l, step("INSERT INTO subs (id, plan) VALUES (10, 'free'), (11, 'gold'), (12, NULL), (13, 'pro'), (14, 'gold')"))
	null := types.Null()
	wantRows(t, "the paths", query(t, l, "SELECT s.id, s.p.id, s.p.tier FROM subs AS s ORDER BY s.id"), [][]types.Value{
		row(i64(10), i64(2), i64(1)), row(i64(11), i64(1), i64(3)), row(i64(12), null, null), row(i64(13), i64(3), i64(2)), row(i64(14), i64(1), i64(3)),
	})
	wantRows(t, "a condition across the link", query(t, l, "SELECT s.id FROM subs AS s WHERE s.p.tier >= 2 ORDER BY s.id"), [][]types.Value{
		row(i64(11)), row(i64(13)), row(i64(14)),
	})
	wantRows(t, "an order across the link", query(t, l, "SELECT s.id FROM subs AS s ORDER BY s.p.tier DESC NULLS LAST, s.id"), [][]types.Value{
		row(i64(11)), row(i64(14)), row(i64(13)), row(i64(10)), row(i64(12)),
	})
	txFails(t, l, "DELETE of a SHARED row whose tuple a row names", reasons.DependentsExist, "DELETE FROM plans WHERE id = 2")
}

// A path across a link to a UNIQUE constraint reads the target by the
// entries of the constraint. When the statement reads the path outside
// OPTIONAL and a condition across the link only inside it, EXPLAIN gives
// optional FALSE to the read of the constraint, and optional TRUE to the
// reads of the primary key and of the index that only the condition makes.
func TestExplainOfAPathToAUniqueConstraintInsideAndOutsideOptional(t *testing.T) {
	l := startLeader(t, newEnv(t, true))
	batch(t, l,
		step("CREATE TABLE p (id INT64, code STRING, name STRING, v INT64, PRIMARY KEY (id), CONSTRAINT u_code UNIQUE (code), INDEX (v))"),
		step("CREATE TABLE c (id INT64, pcode Nullable(STRING), PRIMARY KEY (id), INDEX (pcode), LINK l (pcode) TO p (code))"),
	)
	for _, sql := range []string{
		"EXPLAIN SELECT c.l.id FROM c WHERE OPTIONAL (c.l.v = $v)",
		"EXPLAIN SELECT c.l.name FROM c WHERE OPTIONAL (c.l.v = $v)",
	} {
		got := map[ids.ShardID]types.Value{}
		for _, r := range query(t, l, sql).Rows {
			if types.Equal(r[6], str("c.l")) {
				got[ids.ShardID(r[3].AsString())] = r[7]
			}
		}
		want := map[string]types.Value{"PRIMARY_KEY": types.BoolValue(true), "UNIQUE": types.BoolValue(false), "INDEX": types.BoolValue(true)}
		if len(got) != len(want) {
			t.Errorf("%s gives the reads of c.l %v, want %v", sql, got, want)
			continue
		}
		for k, v := range want {
			if !types.Equal(got[ids.ShardID(k)], v) {
				t.Errorf("%s gives optional %v to the read %s of c.l, want %v", sql, got[ids.ShardID(k)], k, v)
			}
		}
	}
}
