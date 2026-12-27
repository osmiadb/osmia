package bind

import (
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// START JOB binds the DML statement that it registers with the rules of a
// statement of a job, and fails where the statement fails to bind. EXPLAIN
// takes START JOB of a DML statement, and not of ALTER TABLE. An OPTIONAL item
// that a request can never omit fails with INVALID_REQUEST there too, and so
// do ORDER BY, LIMIT, and RETURNING of an UPDATE, DELETE, or INSERT ...
// SELECT, also with CROSS TENANT.
func TestStartJobBindsItsStatement(t *testing.T) {
	cat := paramCatalog(t)
	for _, c := range []struct {
		sql  string
		want reasons.Error
	}{
		{"START JOB UPDATE t SET s = $s WHERE id = $id", reasons.Error{}},
		{"START JOB CROSS TENANT UPDATE t SET s = 'x'", reasons.InvalidRequest},
		{"START JOB DELETE FROM t WHERE id < $id", reasons.Error{}},
		{"START JOB INSERT INTO t (id) SELECT id + 100 FROM t", reasons.InvalidRequest},
		{"START JOB INSERT INTO t (id) VALUES (1)", reasons.InvalidRequest},
		{"START JOB INSERT INTO t (id) SELECT id + 100 FROM t ON ROW ERROR SKIP", reasons.InvalidRequest},
		{"START JOB INSERT INTO t (id) SELECT u.id FROM unnest($ids) AS u(id)", reasons.InvalidRequest},
		{"START JOB INSERT INTO t (id) SELECT id FROM t RETURNING id", reasons.InvalidRequest},
		{"START JOB INSERT INTO t (id) SELECT id FROM t ORDER BY id", reasons.InvalidRequest},
		{"START JOB INSERT INTO t (id) SELECT id FROM t LIMIT 1", reasons.InvalidRequest},
		{"START JOB INSERT INTO t (id) SELECT DISTINCT id FROM t", reasons.InvalidRequest},
		{"START JOB INSERT INTO t (id) SELECT id FROM t GROUP BY id", reasons.InvalidRequest},
		{"START JOB INSERT INTO t (id) SELECT count(*) FROM t", reasons.InvalidRequest},
		{"START JOB INSERT INTO t (id) SELECT id FROM t UNION SELECT id FROM t", reasons.InvalidRequest},
		{"START JOB UPDATE missing SET s = 'x'", reasons.ObjectNotFound},
		{"EXPLAIN START JOB DELETE FROM t WHERE id < $id", reasons.Error{}},
		{"EXPLAIN START JOB ALTER TABLE t ADD INDEX (s)", reasons.InvalidRequest},
		{"START JOB DELETE FROM t WHERE OPTIONAL (id = 1)", reasons.InvalidRequest},
		{"START JOB UPDATE t SET OPTIONAL s = 'x' WHERE id = $id", reasons.InvalidRequest},
		{"EXPLAIN START JOB DELETE FROM t WHERE OPTIONAL (id = 1)", reasons.InvalidRequest},
		{"START JOB DELETE FROM t WHERE OPTIONAL (id = $id)", reasons.Error{}},
		{"START JOB UPDATE t AS x SET s = 'x' WHERE x.id = $id", reasons.Error{}},
		{"START JOB UPDATE t SET s = 'x' ORDER BY id", reasons.InvalidRequest},
		{"START JOB DELETE FROM t LIMIT 1", reasons.InvalidRequest},
		{"START JOB DELETE FROM t RETURNING id", reasons.InvalidRequest},
		{"START JOB CROSS TENANT UPDATE t SET s = 'x' LIMIT 1", reasons.InvalidRequest},
		{"START JOB CROSS TENANT DELETE FROM t ORDER BY SWITCH $s WHEN 'a' THEN id END", reasons.InvalidRequest},
		{"EXPLAIN START JOB DELETE FROM t ORDER BY id LIMIT 1", reasons.InvalidRequest},
	} {
		if _, err := bindInBound(t, c.sql, cat, cat); reasonOf(err) != c.want {
			t.Errorf("bind %q = %v, want %v", c.sql, err, c.want.Reason())
		}
	}
}
