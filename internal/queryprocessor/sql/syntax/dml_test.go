package syntax

import "testing"

// UPDATE and DELETE FROM a table take AS <alias>, ORDER BY, and LIMIT, in
// that place in the statement, before RETURNING. START JOB parses them too:
// the binder rejects ORDER BY, LIMIT, and RETURNING there. ORDER BY SWITCH
// parses, and the binder rejects it. A delete from dead_letters() takes no
// ORDER BY.
func TestUpdateAndDeleteTakeAliasOrderAndLimit(t *testing.T) {
	for _, tt := range []struct{ sql, want string }{
		{"UPDATE t AS u SET a = 1 WHERE u.b = 2", "(update t (as u) (set a = 1) (where (= u.b 2)))"},
		{"UPDATE t SET a = a + 1 ORDER BY b DESC, c NULLS FIRST LIMIT $n RETURNING a", "(update t (set a = (+ a 1)) (order-by b desc, c nulls-first) (limit $n) (returning [a]))"},
		{"UPDATE t SET a = 1 LIMIT 0", "(update t (set a = 1) (limit 0))"},
		{"UPDATE t SET a = 1 ORDER BY SWITCH $s WHEN 'x' THEN b END", "(update t (set a = 1) (order-by-switch $s (when 'x' b)))"},
		{"DELETE FROM t AS d WHERE d.a = 1 ORDER BY d.a LIMIT 1 RETURNING d.a", "(delete t (as d) (where (= d.a 1)) (order-by d.a) (limit 1) (returning [d.a]))"},
		{"DELETE FROM s.t ORDER BY a DESC", "(delete s.t (order-by a desc))"},
		{"DELETE FROM t LIMIT 3", "(delete t (limit 3))"},
		{"START JOB UPDATE t AS u SET a = 1 ORDER BY a LIMIT 1", "(start-job (update t (as u) (set a = 1) (order-by a) (limit 1)))"},
		{"START JOB CROSS TENANT DELETE FROM t AS d LIMIT 1 RETURNING *", "(start-job-cross-tenant (delete t (as d) (limit 1) (returning [*])))"},
	} {
		parsed, err := Parse(tt.sql)
		if err != nil {
			t.Errorf("Parse(%q): %v", tt.sql, err)
			continue
		}
		if got := dump(parsed.Statement); got != tt.want {
			t.Errorf("%s:\n got %s\nwant %s", tt.sql, got, tt.want)
		}
	}
	for _, tt := range []struct {
		sql     string
		offset  int
		message string
	}{
		{"UPDATE t u SET a = 1", 9, "expected SET, found a name"},
		{"UPDATE t SET a = 1 LIMIT 1 ORDER BY a", 27, "expected the end of the statement, found a reserved word"},
		{"DELETE FROM t RETURNING a LIMIT 1", 26, "expected the end of the statement, found a reserved word"},
		{"DELETE FROM dead_letters(w) ORDER BY _event_id", 28, "expected the end of the statement, found a reserved word"},
	} {
		checkError(t, tt.sql, "SQL_SYNTAX", tt.offset, tt.message)
	}
}
