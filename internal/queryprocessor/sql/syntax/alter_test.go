package syntax

import (
	"strings"
	"testing"
)

// Each action of ALTER TABLE parses, with and without IN BACKGROUND, and
// keywords spell in any case.
func TestAlterTable(t *testing.T) {
	tests := []struct {
		sql, want string
	}{
		{"ALTER TABLE t ADD COLUMN c INT64", "(alter-table t (add-column (column c INT64)))"},
		{"alter table s.t add column c Nullable(STRING) default 'x'", "(alter-table s.t (add-column (column c (NULLABLE STRING) (default 'x'))))"},
		{"ALTER TABLE accounts ADD COLUMN balance_sen INT64 AS (balance * 100) STORED IN BACKGROUND", "(alter-table accounts (add-column (column balance_sen INT64 (stored (* balance 100)))) in-background)"},
		{"ALTER TABLE t ADD COLUMN at TIMESTAMP DEFAULT NOW() IN BACKGROUND", "(alter-table t (add-column (column at TIMESTAMP (default (call NOW)))) in-background)"},
		{"ALTER TABLE t ADD COLUMN memo STRING TTL at + INTERVAL '1 day' SET ''", "(alter-table t (add-column (column memo STRING (ttl (+ at (INTERVAL '1 day')) ''))))"},
		{"ALTER TABLE t DROP COLUMN c", "(alter-table t (drop-column c))"},
		{"ALTER TABLE notes_new RENAME TO notes", "(alter-table notes_new (rename-to notes))"},
		{"ALTER TABLE t RENAME COLUMN a TO b", "(alter-table t (rename-column a b))"},
		{"ALTER TABLE t ALTER COLUMN c SET DEFAULT 1 + 2", "(alter-table t (set-default c (+ 1 2)))"},
		{"ALTER TABLE t ALTER COLUMN c SET DEFAULT x IN BACKGROUND", "(alter-table t (set-default c x) in-background)"},
		{"ALTER TABLE t ALTER COLUMN c SET DEFAULT x IN (1)", "(alter-table t (set-default c (in x 1)))"},
		{"ALTER TABLE t ALTER COLUMN c DROP DEFAULT", "(alter-table t (drop-default c))"},
		{"ALTER TABLE t ALTER COLUMN c SET DATA TYPE Nullable(DECIMAL(18, 2))", "(alter-table t (set-data-type c (NULLABLE (DECIMAL 18 2))))"},
		{"ALTER TABLE accounts ALTER COLUMN balance_sen DROP EXPRESSION", "(alter-table accounts (drop-expression balance_sen))"},
		{"ALTER TABLE t ALTER COLUMN c ADD FIELD address.zip Nullable(STRING)", "(alter-table t (add-field c address.zip (NULLABLE STRING)))"},
		{"ALTER TABLE t ALTER COLUMN c RENAME FIELD a.b.c TO d", "(alter-table t (rename-field c a.b.c d))"},
		{"ALTER TABLE t ALTER COLUMN c DROP FIELD city", "(alter-table t (drop-field c city))"},
		{"ALTER TABLE t ALTER COLUMN memo SET TTL at + INTERVAL '30 days' SET ''", "(alter-table t (set-column-ttl memo (+ at (INTERVAL '30 days')) ''))"},
		{"ALTER TABLE t ALTER COLUMN memo DROP TTL", "(alter-table t (drop-column-ttl memo))"},
		{"ALTER TABLE t ADD INDEX (status) IN BACKGROUND", "(alter-table t (add-index status) in-background)"},
		{"ALTER TABLE t DROP INDEX (status)", "(alter-table t (drop-index status))"},
		{"ALTER TABLE t REBUILD INDEX (status) IN BACKGROUND", "(alter-table t (rebuild-index status) in-background)"},
		{"ALTER TABLE t ADD LINK milestone (project_id, milestone_no) TO s.milestones IN BACKGROUND", "(alter-table t (add (link milestone (project_id milestone_no) s.milestones)) in-background)"},
		{"ALTER TABLE t DROP LINK milestone", "(alter-table t (drop-link milestone))"},
		{"ALTER TABLE t ADD CONSTRAINT u UNIQUE (a, b) IN BACKGROUND", "(alter-table t (add (unique u (a b))) in-background)"},
		{"ALTER TABLE t ADD UNIQUE (a)", "(alter-table t (add (unique (a))))"},
		{"ALTER TABLE t ADD CHECK (a > 0)", "(alter-table t (add (check (> a 0))))"},
		{"ALTER TABLE t ADD CONSTRAINT positive CHECK (a > 0) IN BACKGROUND", "(alter-table t (add (check positive (> a 0))) in-background)"},
		{"ALTER TABLE t DROP CONSTRAINT positive", "(alter-table t (drop-constraint positive))"},
		{"ALTER TABLE t REBUILD CONSTRAINT u IN BACKGROUND", "(alter-table t (rebuild-constraint u) in-background)"},
		{"ALTER TABLE t SET (max_age = '180 days')", "(alter-table t (settings max_age = '180 days'))"},
		{"ALTER TRAIL audit_events SET (max_age = '180 days')", "(alter-trail audit_events (settings max_age = '180 days'))"},
		{"ALTER TRAIL s.audit_events ADD COLUMN note Nullable(STRING)", "(alter-trail s.audit_events (add-column (column note (NULLABLE STRING))))"},
		{"ALTER TRAIL audit_events RENAME TO audit_events_v2", "(alter-trail audit_events (rename-to audit_events_v2))"},
		{"ALTER TABLE t SET TTL (at + INTERVAL '30 days')", "(alter-table t (set-ttl (+ at (INTERVAL '30 days'))))"},
		{"ALTER TABLE t SET TTL at + INTERVAL '30 days'", "(alter-table t (set-ttl (+ at (INTERVAL '30 days'))))"},
		{"ALTER TABLE t DROP TTL", "(alter-table t (drop-ttl))"},
		{"ALTER TABLE t DROP COLUMN index", "(alter-table t (drop-column index))"},
		{"ALTER TABLE t ADD COLUMN ttl INT64", "(alter-table t (add-column (column ttl INT64)))"},
		{"EXPLAIN ALTER TABLE t DROP COLUMN a", "(explain (alter-table t (drop-column a)))"},
	}
	for _, tt := range tests {
		parsed, err := Parse(tt.sql)
		if err != nil {
			t.Errorf("Parse(%q): %v", tt.sql, err)
			continue
		}
		if got := dump(parsed.Statement); got != tt.want {
			t.Errorf("%s:\n got %s\nwant %s", tt.sql, got, tt.want)
		}
	}
}

// A statement that breaks the grammar of ALTER TABLE fails at the token
// where the grammar wants another one.
func TestAlterTableErrors(t *testing.T) {
	tests := []struct {
		sql, at, message string
	}{
		{"ALTER TABLE", "", "expected the name of a table, found the end of the statement"},
		{"ALTER TRAIL", "", "expected the name of a trail, found the end of the statement"},
		{"ALTER TABLE t", "", "expected ADD, DROP, RENAME, ALTER, REBUILD, or SET, found the end of the statement"},
		{"ALTER TABLE t MODIFY a INT64", "MODIFY", "expected ADD, DROP, RENAME, ALTER, REBUILD, or SET, found a name"},
		{"ALTER TABLE t ADD c INT64", "c", "expected COLUMN, INDEX, LINK, CONSTRAINT, UNIQUE, or CHECK, found a name"},
		{"ALTER TABLE t ADD PRIMARY KEY (a)", "PRIMARY", "expected COLUMN, INDEX, LINK, CONSTRAINT, UNIQUE, or CHECK, found a reserved word"},
		{"ALTER TABLE t ADD CONSTRAINT pk PRIMARY KEY (a)", "PRIMARY", "expected UNIQUE or CHECK, found a reserved word"},
		{"ALTER TABLE t ADD INDEX (a, b)", ",", "expected ')', found ','"},
		{"ALTER TABLE t DROP c", "c", "expected COLUMN, INDEX, LINK, CONSTRAINT, or TTL, found a name"},
		{"ALTER TABLE t DROP INDEX i", "i", "expected '(', found a name"},
		{"ALTER TABLE t RENAME a TO b", "a", "expected COLUMN, found a name"},
		{"ALTER TABLE t RENAME COLUMN a b", "b", "expected TO, found a name"},
		{"ALTER TABLE t RENAME TO s.u", ".", "expected the end of the statement, found '.'"},
		{"ALTER TABLE t ALTER c SET DEFAULT 1", "c", "expected COLUMN, found a name"},
		{"ALTER TABLE t ALTER COLUMN c TYPE INT64", "TYPE", "expected SET, DROP, ADD FIELD, or RENAME FIELD, found a name"},
		{"ALTER TABLE t ALTER COLUMN c SET NOT NULL", "NOT", "expected DEFAULT, DATA TYPE, or TTL, found a reserved word"},
		{"ALTER TABLE t ALTER COLUMN c SET DATA INT64", "INT64", "expected TYPE, found a name"},
		{"ALTER TABLE t ALTER COLUMN c DROP NOT NULL", "NOT", "expected DEFAULT, EXPRESSION, FIELD, or TTL, found a reserved word"},
		{"ALTER TABLE t ALTER COLUMN c ADD FIELD a", "", "expected a type, found the end of the statement"},
		{"ALTER TABLE t ALTER COLUMN c ADD FIELD .a INT64", ".", "expected the name of a field, found '.'"},
		{"ALTER TABLE t ALTER COLUMN c RENAME FIELD a b", "b", "expected TO, found a name"},
		{"ALTER TABLE t ALTER COLUMN c SET TTL at", "", "expected SET, found the end of the statement"},
		{"ALTER TABLE t REBUILD c", "c", "expected INDEX or CONSTRAINT, found a name"},
		{"ALTER TABLE t SET DEFAULT 1", "DEFAULT", "expected TTL, found a reserved word"},
		{"ALTER TABLE t SET ()", ")", "expected the name of a setting, found ')'"},
		{"ALTER TABLE t SET (max_age = '7 days') IN BACKGROUND", "IN", "expected the end of the statement, found a reserved word"},
		{"ALTER TABLE t DROP COLUMN a, DROP COLUMN b", ",", "expected the end of the statement, found ','"},
		{"ALTER TABLE t DROP COLUMN a IN", "IN", "expected the end of the statement, found a reserved word"},
	}
	for _, tt := range tests {
		_, err := Parse(tt.sql)
		if err == nil {
			t.Errorf("Parse(%q): no error", tt.sql)
			continue
		}
		want := len(tt.sql)
		if i := strings.Index(tt.sql, " "+tt.at); tt.at != "" && i >= 0 {
			want = i + 1
		} else if tt.at != "" {
			want = strings.LastIndex(tt.sql, tt.at)
		}
		if off, _ := err.Offset(); off != want || err.Error() != tt.message {
			t.Errorf("Parse(%q) = %q at %d, want %q at %d", tt.sql, err.Error(), off, tt.message, want)
		}
	}
}
