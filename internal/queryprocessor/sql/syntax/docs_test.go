package syntax

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/statements"
)

// docsDir is the directory of the design documents.
const docsDir = "../../../../docs"

var (
	sqlBlock = regexp.MustCompile("(?s)```sql\n(.*?)```")
	// placeholder matches a part that the reader replaces, such as
	// <table>. A block of the syntax of a statement has them.
	placeholder    = regexp.MustCompile(`<[^\s<>=]+>`)
	optionalClause = regexp.MustCompile(`(?:^|\s)\[[A-Z]+(?:\s+[A-Z]+)*\]`)
)

// TestDocumentExamples parses every SQL example in the documents that is
// one of the statements that the parser parses in full.
func TestDocumentExamples(t *testing.T) {
	files, err := filepath.Glob(filepath.Join(docsDir, "*", "*.md"))
	if err != nil {
		t.Fatal(err)
	}
	top, err := filepath.Glob(filepath.Join(docsDir, "*.md"))
	if err != nil {
		t.Fatal(err)
	}
	files = append(files, top...)
	parsed := map[statements.Kind]int{}
	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range sqlBlock.FindAllStringSubmatch(string(data), -1) {
			if strings.Contains(m[1], "...") {
				continue
			}
			for _, stmt := range splitStatements(m[1]) {
				if placeholder.MatchString(stmt) || optionalClause.MatchString(stripComments(stmt)) {
					continue
				}
				p, err := Parse(stmt)
				if err != nil {
					if parsesInFull(stmt) {
						off, _ := err.Offset()
						t.Errorf("%s: %v at %d in:\n%s", file, err, off, stmt)
					}
					continue
				}
				if _, ok := p.Statement.(*Unparsed); !ok {
					parsed[p.Statement.Kind()]++
				}
			}
		}
	}
	t.Logf("parsed examples by kind: %v", parsed)
	for _, k := range []statements.Kind{statements.Select, statements.Insert, statements.Update, statements.Delete, statements.TruncateTable, statements.PurgeTenant, statements.CreateSchema, statements.CreateType, statements.CreateTable, statements.CreateAppendOnlyTable, statements.AlterTable, statements.DropTable, statements.Emit, statements.TruncateStream, statements.CreateStream, statements.CreateConsumer, statements.Ack, statements.Nak, statements.Term} {
		if parsed[k] == 0 {
			t.Errorf("no example of %s parsed", k)
		}
	}
}

// parsesInFull says whether the statement begins with the keywords of a
// statement that the parser parses in full.
func parsesInFull(stmt string) bool {
	f := strings.Fields(strings.ToUpper(stmt))
	if len(f) == 0 {
		return false
	}
	switch f[0] {
	case "SELECT", "WITH", "CROSS", "INSERT", "UPDATE", "DELETE", "EXPLAIN", "EMIT", "CANCEL", "ACK", "NAK", "TERM", "REDRIVE":
		return true
	case "CREATE", "DROP":
		return len(f) > 1 && (f[1] == "TABLE" || f[1] == "SCHEMA" || f[1] == "TYPE" || f[1] == "STREAM" || f[1] == "APPEND" || f[1] == "CONSUMER" || f[1] == "TENANT" && len(f) > 2 && f[2] == "TYPE")
	case "ALTER":
		return len(f) > 1 && (f[1] == "STREAM" || f[1] == "TABLE" || f[1] == "CONSUMER")
	case "TRUNCATE":
		return len(f) > 1 && (f[1] == "TABLE" || f[1] == "STREAM")
	case "PURGE":
		return len(f) > 1 && f[1] == "TENANT"
	}
	return false
}

// splitStatements splits a block of SQL at each ';' outside quotes and
// comments, and drops the parts that hold only white space and comments.
func splitStatements(block string) []string {
	var out []string
	start := 0
	keep := func(end int) {
		s := block[start:end]
		if strings.TrimSpace(stripComments(s)) != "" {
			out = append(out, s)
		}
	}
	for i := 0; i < len(block); i++ {
		switch c := block[i]; {
		case c == '\'' || c == '"':
			if j := strings.IndexByte(block[i+1:], c); j >= 0 {
				i += j + 1
			}
		case strings.HasPrefix(block[i:], "--"):
			if j := strings.IndexByte(block[i:], '\n'); j >= 0 {
				i += j
			} else {
				i = len(block)
			}
		case c == ';':
			keep(i)
			start = i + 1
		}
	}
	keep(len(block))
	return out
}

func stripComments(s string) string {
	var b strings.Builder
	for _, line := range strings.Split(s, "\n") {
		if i := strings.Index(line, "--"); i >= 0 {
			line = line[:i]
		}
		b.WriteString(line)
		b.WriteByte('\n')
	}
	return b.String()
}
