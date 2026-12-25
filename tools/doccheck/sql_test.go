package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

func TestSQLExamplesThatParse(t *testing.T) {
	root := writeTree(t, map[string]string{
		"docs/a.md": "# A\n\n" + "```sql\n" + `-- one of each statement; a ';' in a comment does not split
CREATE TABLE invoices (
  id     INT64,
  status STRING DEFAULT 'a;b',
  PRIMARY KEY (id)
);
INSERT INTO invoices (id, status) VALUES (1, '{"x": ";"}');
UPDATE invoices SET status = 'PAID' WHERE id = 7;
SELECT * FROM invoices WHERE id <> 0 AND id < $p1 ORDER BY id;
WITH t AS (SELECT id FROM invoices) SELECT id FROM t;
DELETE FROM invoices WHERE id = 1 /* a ';' here */;
CANCEL ON s RECEIPT $p2;
ACK ON w $p3;
NAK ON w $p4 DELAY INTERVAL '10 minutes' REASON 'timeout';
DEFER ON w $p6 DELAY INTERVAL '30 seconds';
TERM ON w $p5 REASON 'invalid order';
EXTEND ON w DELIVERY 'r';
SEEK CONSUMER w TO TIMESTAMP NOW() - INTERVAL '2 hours';
DROP TABLE invoices
` + "```\n\n" + "```sql\n" + `-- The syntax of a statement is not an example.
SELECT <列> FROM <テーブル> [WHERE <条件>];
DROP { SCHEMA | TABLE } x;
PURGE TENANT [FORCE];
UPDATE x SET a = '<value with spaces>' WHERE;
-- A part left out with "..." is not checked.
CREATE TABLE t ( ... );
-- A fragment that begins with no statement is not checked.
balance INT64 AS (balance * 100) STORED,
` + "```\n\n" + "```sql\n" + `-- A statement that the parser knows only by its first keywords is not
-- checked.
ALTER CLUSTER TO 1;
ALTER CLUSTER ?;
ALTER CLUSTER ? ? @;
` + "```\n\n" + "```go\nSELECT FROM;\n```\n",
	})
	code, stdout, stderr := runDoccheck("-sql", root)
	if code != 0 || stdout != "" || stderr != "" {
		t.Errorf("doccheck = %d, stdout %q, stderr %q; want 0 and no output", code, stdout, stderr)
	}
}

func TestSQLExampleThatDoesNotParse(t *testing.T) {
	root := writeTree(t, map[string]string{
		"README.md": "# README\n\n" + "```sql\n" + `SELECT id
FROM invoices
WHERE AND id = 1;
` + "```\n",
	})
	code, stdout, stderr := runDoccheck("-sql", root)
	want := "README.md:6: the SELECT example does not parse: "
	if code != exitBroken || !strings.HasPrefix(stdout, want) || strings.Count(stdout, "\n") != 1 || stderr != "doccheck: SQL examples that fail: 1\n" {
		t.Errorf("doccheck = %d, stdout %q, stderr %q; want %d and one line that begins with %q", code, stdout, stderr, exitBroken, want)
	}
}

func TestSQLExamplesFailAtTheirLines(t *testing.T) {
	root := writeTree(t, map[string]string{
		"docs/a.md": "# A\n\n" +
			"* item\n\n" +
			"  ```sql\n" +
			"  SELECT 1;\n" +
			"  -- a comment\n" +
			"  INSERT INTO t (a) VALUES;\n" +
			"  ```\n\n" +
			"> ```sql\n" +
			"> CREATE TABLE t (a INT64,\n" +
			">   b);\n" +
			"> SELECT '{' FROM;\n" +
			"> SELECT '[FORCE]' FROM;\n" +
			"> SELECT '...' FROM;\n" +
			"> SELECT 1 FROM /* ... */;\n" +
			"> ```\n",
	})
	code, stdout, _ := runDoccheck("-sql", root)
	var got []string
	for _, l := range strings.Split(strings.TrimSuffix(stdout, "\n"), "\n") {
		file, rest, _ := strings.Cut(l, ": ")
		kind, _, _ := strings.Cut(strings.TrimPrefix(rest, "the "), " example")
		got = append(got, file+" "+kind)
	}
	want := []string{"docs/a.md:8 INSERT", "docs/a.md:13 CREATE TABLE", "docs/a.md:14 SELECT", "docs/a.md:15 SELECT", "docs/a.md:16 SELECT", "docs/a.md:17 SELECT"}
	if code != exitBroken || strings.Join(got, ", ") != strings.Join(want, ", ") {
		t.Errorf("doccheck = %d, stdout %q; want %d and the problems %q", code, stdout, exitBroken, want)
	}
}

func TestSQLExampleInsideAnotherStatement(t *testing.T) {
	root := writeTree(t, map[string]string{
		"a.md": "```sql\nTRUNCATE STREAM invoices;\nEXPLAIN SELECT FROM;\n```\n",
	})
	code, stdout, stderr := runDoccheck("-sql", root)
	want := "a.md:3: the EXPLAIN example does not parse: "
	if code != exitBroken || !strings.HasPrefix(stdout, want) || strings.Count(stdout, "\n") != 1 || stderr != "doccheck: SQL examples that fail: 1\n" {
		t.Errorf("doccheck = %d, stdout %q, stderr %q; want %d and one line that begins with %q", code, stdout, stderr, exitBroken, want)
	}
}

func TestParsedInFull(t *testing.T) {
	full := map[statements.Kind]bool{
		statements.Select:                 true,
		statements.Insert:                 true,
		statements.Update:                 true,
		statements.Delete:                 true,
		statements.DeleteFromDeadLetters:  true,
		statements.TruncateTable:          true,
		statements.PurgeTenant:            true,
		statements.FenceTenant:            true,
		statements.UnfenceTenant:          true,
		statements.SetAutoIncrement:       true,
		statements.CreateSchema:           true,
		statements.DropSchema:             true,
		statements.CreateType:             true,
		statements.DropType:               true,
		statements.CreateTable:            true,
		statements.AlterTable:             true,
		statements.DropTable:              true,
		statements.Explain:                true,
		statements.StartJob:               true,
		statements.PauseJob:               true,
		statements.ResumeJob:              true,
		statements.KillJob:                true,
		statements.Emit:                   true,
		statements.Cancel:                 true,
		statements.Ack:                    true,
		statements.Nak:                    true,
		statements.Defer:                  true,
		statements.Term:                   true,
		statements.ExtendOn:               true,
		statements.RedriveFromDeadLetters: true,
		statements.InsertIntoDeadLetters:  true,
		statements.SeekConsumer:           true,
		statements.TruncateStream:         true,
		statements.TruncateQueue:          true,
		statements.CreateStream:           true,
		statements.AlterStream:            true,
		statements.DropStream:             true,
		statements.CreateQueue:            true,
		statements.AlterQueue:             true,
		statements.DropQueue:              true,
		statements.CreateConsumer:         true,
		statements.AlterConsumer:          true,
		statements.DropConsumer:           true,
		statements.TriggerSchedule:        true,
		statements.CreateSchedule:         true,
		statements.AlterSchedule:          true,
		statements.DropSchedule:           true,
		statements.PauseConsumer:          true,
		statements.ResumeConsumer:         true,
		statements.PauseQueue:             true,
		statements.ResumeQueue:            true,
		statements.PauseSchedule:          true,
		statements.ResumeSchedule:         true,
		statements.PauseOutbox:            true,
		statements.ResumeOutbox:           true,
		statements.PauseBackground:        true,
		statements.ResumeBackground:       true,
		statements.DropOutbox:             true,
		statements.KillQuery:              true,
		statements.KillWatch:              true,
		statements.CreateRole:             true,
		statements.DropRole:               true,
		statements.Grant:                  true,
		statements.Revoke:                 true,
		statements.CreateToken:            true,
		statements.AlterToken:             true,
		statements.DropToken:              true,
		statements.CreateTokenIssuer:      true,
		statements.AlterTokenIssuer:       true,
		statements.DropTokenIssuer:        true,
	}
	for _, k := range statements.All() {
		if got := parsedInFull(k); got != full[k] {
			t.Errorf("parsedInFull(%s) = %t, want %t", k, got, full[k])
		}
	}
}

func TestSQLUsage(t *testing.T) {
	for _, args := range [][]string{
		{"-sql", "a", "b"},
		{"-sql", "-milestone", "3"},
		{"-unknown"},
	} {
		code, stdout, stderr := runDoccheck(args...)
		if code != exitError || stdout != "" || stderr != "doccheck: usage: doccheck [-sql] [root]\n" {
			t.Errorf("doccheck %q = %d, stdout %q, stderr %q; want %d and the usage", args, code, stdout, stderr, exitError)
		}
	}
}

func TestLeadingKind(t *testing.T) {
	for _, c := range []struct {
		code string
		want statements.Kind
	}{
		{"  select 1", statements.Select},
		{"WITH t AS (SELECT 1) SELECT", statements.Select},
		{"(SELECT 1)", statements.Select},
		{"DELETE FROM t", statements.Delete},
		{"DELETE FROM dead_letters(c)", statements.DeleteFromDeadLetters},
		{"REDRIVE FROM dead_letters(c)", statements.RedriveFromDeadLetters},
		{"REDRIVE FROM d", statements.Kind{}},
		{"INSERT INTO dead_letters(c) (a)", statements.InsertIntoDeadLetters},
		{"CREATE TOKEN ISSUER x", statements.CreateTokenIssuer},
		{"CREATE TOKEN x", statements.CreateToken},
		{"CREATE TABLE(", statements.CreateTable},
		{"CREATE", statements.Kind{}},
		{"x INT64,", statements.Kind{}},
		{"", statements.Kind{}},
	} {
		if got := leadingKind(c.code); got != c.want {
			t.Errorf("leadingKind(%q) = %v, want %v", c.code, got, c.want)
		}
	}
}

func TestRepositoryDocumentsHaveValidSQLExamples(t *testing.T) {
	const root = "../.."
	problems, err := checkSQL(root)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range problems {
		t.Errorf("%s:%d: %s", p.file, p.line, p.msg)
	}

	files, err := markdownFiles(root)
	if err != nil {
		t.Fatal(err)
	}
	parsed := map[statements.Kind]int{}
	for _, file := range files {
		if !strings.HasPrefix(file, "docs/") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(file)))
		if err != nil {
			t.Fatal(err)
		}
		for _, b := range sqlBlocks(data) {
			for _, s := range splitStatements(b.text) {
				if unchecked(s) {
					continue
				}
				p, perr := syntax.Parse(s.text)
				if perr != nil {
					continue
				}
				if _, unparsed := p.Statement.(*syntax.Unparsed); !unparsed {
					parsed[p.Statement.Kind()]++
				}
			}
		}
	}
	for _, k := range []statements.Kind{
		statements.Select,
		statements.Insert,
		statements.Update,
		statements.Delete,
		statements.TruncateTable,
		statements.PurgeTenant,
		statements.FenceTenant,
		statements.UnfenceTenant,
		statements.SetAutoIncrement,
		statements.CreateSchema,
		statements.CreateType,
		statements.CreateTable,
		statements.AlterTable,
		statements.DropTable,
		statements.Emit,
		statements.TruncateStream,
		statements.TruncateQueue,
		statements.CreateStream,
		statements.CreateQueue,
		statements.CreateConsumer,
		statements.Ack,
		statements.Nak,
		statements.Term,
		statements.InsertIntoDeadLetters,
		statements.RedriveFromDeadLetters,
		statements.DeleteFromDeadLetters,
	} {
		if parsed[k] == 0 {
			t.Errorf("no repository SQL example of %s parsed; check the doccheck SQL filters", k)
		}
	}
}
