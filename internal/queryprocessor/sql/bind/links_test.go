package bind

import (
	"fmt"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// A LINK joins tables of one scope, and points from a table without TENANT
// KEY and SHARED to a SHARED table. A default LINK also points from a tenant
// table to a SHARED table. Every other pair fails with INVALID_REQUEST.
func TestTheScopesOfTheTablesDecideWhereALinkCanPoint(t *testing.T) {
	targets := map[string]string{
		"ta": "CREATE TABLE ta (tn tk_string, k INT64, PRIMARY KEY (k)) TENANT KEY (tn)",
		"tb": "CREATE TABLE tb (tn tk_int64, k INT64, PRIMARY KEY (k)) TENANT KEY (tn)",
		"s":  "CREATE TABLE s (k INT64, PRIMARY KEY (k)) SHARED",
		"g":  "CREATE TABLE g (k INT64, PRIMARY KEY (k))",
	}
	c := newDDL(t, targets["ta"], targets["tb"], targets["s"], targets["g"])
	children := map[string]string{
		"ta": "CREATE TABLE c (tn tk_string, id INT64, r INT64, PRIMARY KEY (id), INDEX (r), LINK l (r) TO %s%s) TENANT KEY (tn)",
		"s":  "CREATE TABLE c (id INT64, r INT64, PRIMARY KEY (id), INDEX (r), LINK l (r) TO %s%s) SHARED",
		"g":  "CREATE TABLE c (id INT64, r INT64, PRIMARY KEY (id), INDEX (r), LINK l (r) TO %s%s)",
	}
	for _, tc := range []struct {
		child, target   string
		plain, enforced bool
	}{
		{"ta", "ta", true, true},
		{"ta", "tb", false, false},
		{"ta", "s", true, false},
		{"ta", "g", false, false},
		{"s", "s", true, true},
		{"s", "g", false, false},
		{"s", "ta", false, false},
		{"g", "g", true, true},
		{"g", "s", true, true},
		{"g", "ta", false, false},
	} {
		for _, enforced := range []bool{false, true} {
			suffix, want := "", tc.plain
			if enforced {
				suffix, want = " ENFORCED", tc.enforced
			}
			sql := fmt.Sprintf(children[tc.child], tc.target, suffix)
			_, err := c.bind(t, sql)
			switch {
			case want && err != nil:
				t.Errorf("%s: %v, want no error", sql, err)
			case !want:
				failsWith(t, sql, err, reasons.InvalidRequest, nil)
			}
		}
	}
}

// The index rule of an ENFORCED link leaves out the TENANT KEY column of the
// child table, in CREATE TABLE and in DROP INDEX.
func TestTheIndexRuleOfAnEnforcedLinkLeavesOutTheTenantColumn(t *testing.T) {
	c := newDDL(t,
		"CREATE TABLE workspaces (id tk_string, name STRING, PRIMARY KEY (id)) TENANT KEY (id)",
		"CREATE TABLE projects (tn tk_string, id INT64, PRIMARY KEY (tn, id)) TENANT KEY (tn)")
	for _, tc := range []struct {
		sql string
		ok  bool
	}{
		{"CREATE TABLE docs (ws tk_string, id INT64, PRIMARY KEY (id), LINK w (ws) TO workspaces ENFORCED) TENANT KEY (ws)", true},
		{"CREATE TABLE tasks (tn tk_string, id INT64, pid INT64, PRIMARY KEY (tn, pid, id), LINK p (tn, pid) TO projects ENFORCED) TENANT KEY (tn)", true},
		{"CREATE TABLE tasks (tn tk_string, id INT64, pid INT64, PRIMARY KEY (pid, id), LINK p (tn, pid) TO projects ENFORCED) TENANT KEY (tn)", true},
		{"CREATE TABLE tasks (tn tk_string, id INT64, pid INT64, PRIMARY KEY (id), INDEX (pid), LINK p (tn, pid) TO projects ENFORCED) TENANT KEY (tn)", true},
		{"CREATE TABLE tasks (tn tk_string, id INT64, pid INT64, PRIMARY KEY (id), LINK p (tn, pid) TO projects ENFORCED) TENANT KEY (tn)", false},
		{"CREATE TABLE tasks (tn tk_string, id INT64, pid INT64, PRIMARY KEY (id), INDEX (tn), LINK p (tn, pid) TO projects ENFORCED) TENANT KEY (tn)", false},
		{"CREATE TABLE tasks (tn tk_string, id INT64, pid INT64, PRIMARY KEY (id, pid), LINK p (tn, pid) TO projects ENFORCED) TENANT KEY (tn)", false},
	} {
		st, err := c.bind(t, tc.sql)
		if !tc.ok {
			failsWith(t, tc.sql, err, reasons.InvalidRequest, nil)
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", tc.sql, err)
			continue
		}
		if def := st.(*CreateTable).Def; len(def.Indexes) > 1 {
			t.Errorf("%s: indexes %+v, want only the declared ones", tc.sql, def.Indexes)
		}
	}
	c.create(t, "CREATE TABLE tasks (tn tk_string, id INT64, pid INT64, PRIMARY KEY (id), INDEX (tn), INDEX (pid), LINK p (tn, pid) TO projects ENFORCED) TENANT KEY (tn)")
	if _, err := c.alter(t, "ALTER TABLE tasks DROP INDEX (tn)"); err != nil {
		t.Errorf("DROP INDEX of the TENANT KEY column: %v", err)
	}
	_, err := c.alter(t, "ALTER TABLE tasks DROP INDEX (pid)")
	failsWith(t, "DROP INDEX of a column of the ENFORCED link", err, reasons.DependentsExist, map[string]string{"objectType": "LINK", "objectName": "public.tasks.p"})
}

// A step to the primary key of the target of a default LINK reads the
// target row, so it counts one more level of nesting than the same step of
// an ENFORCED link, which takes the key from the link.
func TestAStepToTheKeyOfADefaultLinkCountsALevel(t *testing.T) {
	c := newDDL(t,
		"CREATE TABLE soft (id INT64, nx Nullable(INT64), PRIMARY KEY (id), LINK l (nx) TO soft)",
		"CREATE TABLE hard (id INT64, nx Nullable(INT64), PRIMARY KEY (id), INDEX (nx), LINK l (nx) TO hard ENFORCED)")
	// deepest returns the most links of a path to the key that binds: a
	// path of lo links binds, and a path of hi links fails.
	deepest := func(table string) int {
		lo, hi := 1, syntax.MaxDepth+1
		for hi-lo > 1 {
			n := (lo + hi) / 2
			sql := "SELECT x" + strings.Repeat(".l", n) + ".id FROM " + table + " AS x"
			if _, err := c.bind(t, sql); err != nil {
				failsWith(t, sql, err, reasons.InvalidValue, nil)
				hi = n
			} else {
				lo = n
			}
		}
		return lo
	}
	soft, hard := deepest("soft"), deepest("hard")
	if soft < syntax.MaxDepth-2 || hard != soft+1 {
		t.Errorf("the deepest path to the key binds with %d default links and %d ENFORCED links, want one more ENFORCED link than default links, near the limit of %d levels", soft, hard, syntax.MaxDepth)
	}
}
