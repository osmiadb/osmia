package syntax

import (
	"strings"
	"testing"
)

// Each action of ALTER TABLE parses, with and without START JOB, and
// keywords spell in any case.
func TestAlterTable(t *testing.T) {
	tests := []struct {
		sql, want string
	}{
		{"ALTER TABLE t ADD COLUMN c INT64", "(alter-table t (add-column (column c INT64)))"},
		{"alter table s.t add column c Nullable(STRING) default 'x'", "(alter-table s.t (add-column (column c (NULLABLE STRING) (default 'x'))))"},
		{"START JOB ALTER TABLE accounts ADD COLUMN balance_sen INT64 AS (balance * 100) STORED", "(start-job (alter-table accounts (add-column (column balance_sen INT64 (stored (* balance 100))))))"},
		{"START JOB ALTER TABLE t ADD COLUMN at TIMESTAMP DEFAULT NOW()", "(start-job (alter-table t (add-column (column at TIMESTAMP (default (call NOW))))))"},
		{"ALTER TABLE t ADD COLUMN memo STRING TTL (at + INTERVAL '1 day') SET ''", "(alter-table t (add-column (column memo STRING (ttl (+ at (INTERVAL '1 day')) ''))))"},
		{"ALTER TABLE t DROP COLUMN c", "(alter-table t (drop-column c))"},
		{"ALTER TABLE notes_new RENAME TO notes", "(alter-table notes_new (rename-to notes))"},
		{"ALTER TABLE t RENAME COLUMN a TO b", "(alter-table t (rename-column a b))"},
		{"ALTER TABLE t ALTER COLUMN c SET DEFAULT 1 + 2", "(alter-table t (set-default c (+ 1 2)))"},
		{"START JOB ALTER TABLE t ALTER COLUMN c SET DEFAULT x", "(start-job (alter-table t (set-default c x)))"},
		{"ALTER TABLE t ALTER COLUMN c SET DEFAULT x IN (1)", "(alter-table t (set-default c (in x 1)))"},
		{"ALTER TABLE t ALTER COLUMN c DROP DEFAULT", "(alter-table t (drop-default c))"},
		{"ALTER TABLE t ALTER COLUMN c SET DATA TYPE Nullable(DECIMAL(18, 2))", "(alter-table t (set-data-type c (NULLABLE (DECIMAL 18 2))))"},
		{"ALTER TABLE accounts ALTER COLUMN balance_sen DROP EXPRESSION", "(alter-table accounts (drop-expression balance_sen))"},
		{"ALTER TABLE t ALTER COLUMN c ADD FIELD address.zip Nullable(STRING)", "(alter-table t (add-field c address.zip (NULLABLE STRING)))"},
		{"ALTER TABLE t ALTER COLUMN c RENAME FIELD a.b.c TO d", "(alter-table t (rename-field c a.b.c d))"},
		{"ALTER TABLE t ALTER COLUMN c DROP FIELD city", "(alter-table t (drop-field c city))"},
		{"ALTER TABLE t ALTER COLUMN memo SET TTL (at + INTERVAL '30 days') SET ''", "(alter-table t (set-column-ttl memo (+ at (INTERVAL '30 days')) ''))"},
		{"ALTER TABLE t ALTER COLUMN memo DROP TTL", "(alter-table t (drop-column-ttl memo))"},
		{"START JOB ALTER TABLE t ADD INDEX (status)", "(start-job (alter-table t (add-index status)))"},
		{"ALTER TABLE t DROP INDEX (status)", "(alter-table t (drop-index status))"},
		{"START JOB ALTER TABLE t REBUILD INDEX (status)", "(start-job (alter-table t (rebuild-index status)))"},
		{"START JOB ALTER TABLE t ADD LINK milestone (project_id, milestone_no) TO s.milestones", "(start-job (alter-table t (add (link milestone (project_id milestone_no) s.milestones))))"},
		{"ALTER TABLE t DROP LINK milestone", "(alter-table t (drop-link milestone))"},
		{"START JOB ALTER TABLE t ADD CONSTRAINT u UNIQUE (a, b)", "(start-job (alter-table t (add (unique u (a b)))))"},
		{"ALTER TABLE t ADD UNIQUE (a)", "(alter-table t (add (unique (a))))"},
		{"ALTER TABLE t ADD CHECK (a > 0)", "(alter-table t (add (check (> a 0))))"},
		{"START JOB ALTER TABLE t ADD CONSTRAINT positive CHECK (a > 0)", "(start-job (alter-table t (add (check positive (> a 0)))))"},
		{"ALTER TABLE t DROP CONSTRAINT positive", "(alter-table t (drop-constraint positive))"},
		{"START JOB ALTER TABLE t REBUILD CONSTRAINT u", "(start-job (alter-table t (rebuild-constraint u)))"},
		{"ALTER TABLE t SET TTL (at + INTERVAL '30 days')", "(alter-table t (set-ttl (+ at (INTERVAL '30 days'))))"},
		{"ALTER TABLE t SET ttl = at + INTERVAL '30 days'", "(alter-table t (set-ttl (+ at (INTERVAL '30 days'))))"},
		{"ALTER TABLE t SET TTL = at + INTERVAL '30 days'", "(alter-table t (set-ttl (+ at (INTERVAL '30 days'))))"},
		{"ALTER TABLE t SET Ttl = at", "(alter-table t (set-ttl at))"},
		{"ALTER TABLE t SET ttl = NULL", "(alter-table t (drop-ttl))"},
		{"ALTER TABLE t SET TTL = NULL", "(alter-table t (drop-ttl))"},
		{"ALTER TABLE t SET Ttl = NULL", "(alter-table t (drop-ttl))"},
		{"ALTER TABLE t SET \"ttl\" = at", "(alter-table t (set-ttl at))"},
		{"ALTER TABLE t SET \"TTL\" = at", "(alter-table t (settings \"TTL\" = at))"},
		{"ALTER TABLE t SET unknown = 1", "(alter-table t (settings unknown = 1))"},
		{"ALTER TABLE t DROP TTL", "(alter-table t (drop-ttl))"},
		{"ALTER TABLE t ADD ON DELETE h EMIT INTO audit.q (a, b) VALUES (a, b + 1) ORDERING KEY (a) HEADERS (MAP['k' => 'v']) WHERE (b > 0)", "(alter-table t (add (on-delete h (emit-into audit.q) (a b) (values a (+ b 1)) (ordering-key a) (headers (map (=> 'k' 'v'))) (where (> b 0)))))"},
		{"ALTER TABLE t ADD ON DELETE emit EMIT INTO q", "(alter-table t (add (on-delete emit (emit-into q))))"},
		{"START JOB ALTER TABLE t ADD ON DELETE EMIT INTO q", "(start-job (alter-table t (add (on-delete (emit-into q)))))"},
		{"ALTER TABLE t DROP ON DELETE h", "(alter-table t (drop-on-delete h))"},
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
		{"ALTER TABLE t", "", "expected ADD, DROP, RENAME, ALTER, REBUILD, or SET, found the end of the statement"},
		{"ALTER TABLE t SET (max_age = '1 day')", "(", "expected the name of a setting, found '('"},
		{"ALTER TABLE t MODIFY a INT64", "MODIFY", "expected ADD, DROP, RENAME, ALTER, REBUILD, or SET, found a name"},
		{"ALTER TABLE t ADD c INT64", "c", "expected COLUMN, INDEX, LINK, CONSTRAINT, UNIQUE, CHECK, or ON DELETE, found a name"},
		{"ALTER TABLE t ADD PRIMARY KEY (a)", "PRIMARY", "expected COLUMN, INDEX, LINK, CONSTRAINT, UNIQUE, CHECK, or ON DELETE, found a reserved word"},
		{"ALTER TABLE t ADD CONSTRAINT pk PRIMARY KEY (a)", "PRIMARY", "expected UNIQUE or CHECK, found a reserved word"},
		{"ALTER TABLE t ADD INDEX (a, b)", ",", "expected ')', found ','"},
		{"ALTER TABLE t DROP c", "c", "expected COLUMN, INDEX, LINK, CONSTRAINT, TTL, or ON DELETE, found a name"},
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
		{"ALTER TABLE t ALTER COLUMN c SET TTL (at)", "", "expected SET, found the end of the statement"},
		{"ALTER TABLE t ALTER COLUMN c SET TTL at", "at", "expected '(', found a name"},
		{"ALTER TABLE t SET TTL at", "at", "expected '(', found a name"},
		{"ALTER TABLE t ADD COLUMN memo STRING TTL at SET ''", "at", "expected '(', found a name"},
		{"ALTER TABLE t ADD ON DELETE h EMIT INTO q VALUES (a)", "VALUES", "expected the list of the columns that ON DELETE EMIT INTO writes, found a name; a delete hook with VALUES names its columns after the target"},
		{"ALTER TABLE t ADD ON DELETE h EMIT INTO q ORDERING KEY a", "a", "expected '(', found a name"},
		{"ALTER TABLE t ADD ON DELETE h EMIT INTO q HEADERS a", "a", "expected '(', found a name"},
		{"ALTER TABLE t ADD ON DELETE h EMIT INTO q WHERE a > 0", "a", "expected '(', found a name"},
		{"ALTER TABLE t DROP ON h", "h", "expected DELETE, found a name"},
		{"ALTER TABLE t REBUILD c", "c", "expected INDEX or CONSTRAINT, found a name"},
		{"ALTER TABLE t SET DEFAULT 1", "DEFAULT", "expected the name of a setting, found a reserved word"},
		{"ALTER TABLE t SET;", ";", "expected the name of a setting, found ';'"},
		{"ALTER TABLE t SET ,", ",", "expected the name of a setting, found ','"},
		{"ALTER TABLE t SET foo", "", "expected '=', found the end of the statement"},
		{`ALTER TABLE t SET "TTL" at`, "at", "expected '=', found a name"},
		{"ALTER TABLE t SET ttl = DEFAULT", "DEFAULT", "SET requires an explicit value or NULL, not DEFAULT"},
		{"ALTER TABLE t SET ttl = default", "default", "SET requires an explicit value or NULL, not DEFAULT"},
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

func TestTableSetTTLLoweringAndEquivalence(t *testing.T) {
	pNew, err := Parse("CREATE TABLE t (id INT64, at TIMESTAMP, PRIMARY KEY (id)) SET ttl = at + 1d")
	if err != nil {
		t.Fatal(err)
	}
	pOld, err := Parse("CREATE TABLE t (id INT64, at TIMESTAMP, PRIMARY KEY (id), TTL (at + 1d))")
	if err != nil {
		t.Fatal(err)
	}
	ctNew := pNew.Statement.(*CreateTable)
	ctOld := pOld.Statement.(*CreateTable)
	if ctNew.SettingsForm != SettingsClauseSet || ctOld.SettingsForm != SettingsClauseNone {
		t.Fatalf("forms = (%v, %v)", ctNew.SettingsForm, ctOld.SettingsForm)
	}
	if dump(ctNew) != dump(ctOld) || len(ctNew.InTupleTTLs) != 1 || ctNew.InTupleTTLs[0].Text != "at + 1d" {
		t.Fatalf("CREATE TABLE lowering mismatch:\n new=%s (text=%q)\n old=%s", dump(ctNew), ctNew.InTupleTTLs[0].Text, dump(ctOld))
	}

	pAltNew, err := Parse("ALTER TABLE t SET ttl = at + 1d")
	if err != nil {
		t.Fatal(err)
	}
	pAltOld, err := Parse("ALTER TABLE t SET TTL (at + 1d)")
	if err != nil {
		t.Fatal(err)
	}
	atNew := pAltNew.Statement.(*AlterTable)
	atOld := pAltOld.Statement.(*AlterTable)
	if atNew.SettingsForm != SettingsClauseSet || atOld.SettingsForm != SettingsClauseNone {
		t.Fatalf("alter forms = (%v, %v)", atNew.SettingsForm, atOld.SettingsForm)
	}
	if atNew.Action != AlterSetTTL || atNew.TTLText != "at + 1d" || dump(atNew) != dump(atOld) {
		t.Fatalf("ALTER TABLE SET ttl mismatch:\n new=%s (text=%q)\n old=%s", dump(atNew), atNew.TTLText, dump(atOld))
	}

	pDropNew, err := Parse("ALTER TABLE t SET ttl = NULL")
	if err != nil {
		t.Fatal(err)
	}
	pDropOld, err := Parse("ALTER TABLE t DROP TTL")
	if err != nil {
		t.Fatal(err)
	}
	if dump(pDropNew.Statement) != dump(pDropOld.Statement) || pDropNew.Statement.(*AlterTable).Action != AlterDropTTL {
		t.Fatalf("ALTER TABLE SET ttl = NULL mismatch: new=%s old=%s", dump(pDropNew.Statement), dump(pDropOld.Statement))
	}

	// Unquoted uppercase and mixed-case TTL lower identically to lowercase ttl;
	// quoted uppercase "TTL" does not lower.
	for _, kw := range []string{"TTL", "Ttl"} {
		pCreate, err := Parse("CREATE TABLE t (id INT64, at TIMESTAMP, PRIMARY KEY (id)) SET " + kw + " = at + 1d")
		if err != nil {
			t.Fatalf("CREATE SET %s: %v", kw, err)
		}
		ct := pCreate.Statement.(*CreateTable)
		if ct.SettingsForm != SettingsClauseSet || len(ct.InTupleTTLs) != 1 || ct.InTupleTTLs[0].Text != "at + 1d" || dump(ct) != dump(ctOld) {
			t.Fatalf("CREATE SET %s lowering mismatch: dump=%s ttls=%+v", kw, dump(ct), ct.InTupleTTLs)
		}

		pAlter, err := Parse("ALTER TABLE t SET " + kw + " = at + 1d")
		if err != nil {
			t.Fatalf("ALTER SET %s: %v", kw, err)
		}
		at := pAlter.Statement.(*AlterTable)
		if at.SettingsForm != SettingsClauseSet || at.Action != AlterSetTTL || at.TTLText != "at + 1d" || dump(at) != dump(atOld) {
			t.Fatalf("ALTER SET %s lowering mismatch: dump=%s action=%v text=%q", kw, dump(at), at.Action, at.TTLText)
		}

		pDrop, err := Parse("ALTER TABLE t SET " + kw + " = NULL")
		if err != nil {
			t.Fatalf("ALTER SET %s = NULL: %v", kw, err)
		}
		if pDrop.Statement.(*AlterTable).Action != AlterDropTTL || dump(pDrop.Statement) != dump(pDropOld.Statement) {
			t.Fatalf("ALTER SET %s = NULL mismatch: dump=%s", kw, dump(pDrop.Statement))
		}
	}
	pQuoted, err := Parse(`CREATE TABLE t (id INT64, at TIMESTAMP, PRIMARY KEY (id)) SET "TTL" = at`)
	if err != nil {
		t.Fatal(err)
	}
	if len(pQuoted.Statement.(*CreateTable).InTupleTTLs) != 0 {
		t.Fatalf(`CREATE SET "TTL" unexpectedly lowered to InTupleTTLs: %+v`, pQuoted.Statement.(*CreateTable).InTupleTTLs)
	}
}
