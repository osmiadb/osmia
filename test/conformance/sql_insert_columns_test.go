package conformance

import (
	"strconv"
	"testing"

	"connectrpc.com/connect/v2"
)

// An INSERT names the columns that it writes. INSERT ... VALUES and
// INSERT ... SELECT without the list of the columns fail with SQL_SYNTAX at
// the first token after the name of the table, also when the number of the
// values is the number of the columns. The batch commits none of its
// statements. The same statements with the list write the row.
func TestAnInsertNamesTheColumnsThatItWrites(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE notes (id INT64, body STRING, PRIMARY KEY (id))"))
			cl.batch(t, sqlStep("INSERT INTO notes (id, body) VALUES (1, 'a')"))
			for _, tc := range []struct {
				sql string
				at  int
			}{
				{"INSERT INTO notes VALUES (2, 'b')", len("INSERT INTO notes ")},
				{"INSERT INTO public.notes VALUES (2, 'b')", len("INSERT INTO public.notes ")},
				{"INSERT INTO notes SELECT id + 1, body FROM notes", len("INSERT INTO notes ")},
				{"INSERT INTO notes (SELECT id + 1, body FROM notes)", len("INSERT INTO notes ")},
				{"INSERT INTO notes WITH n AS (SELECT 2 AS id) SELECT id, 'b' FROM n", len("INSERT INTO notes ")},
			} {
				cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "SQL_SYNTAX", metadata: map[string]string{"sqlOffset": strconv.Itoa(tc.at)}},
					sqlStep("INSERT INTO notes (id, body) VALUES (3, 'c')"), sqlStep(tc.sql))
			}
			cl.checkBoth(t, "SELECT id FROM notes", nil, cols("id", "INT64"), int64Rows(1), false)

			cl.batch(t,
				sqlStep("INSERT INTO notes (id, body) VALUES (2, 'b')"),
				sqlStep("INSERT INTO notes (body, id) SELECT body, id + 10 FROM notes WHERE id = 1"))
			cl.checkBoth(t, "SELECT id FROM notes", nil, cols("id", "INT64"), int64Rows(1, 2, 11), false)
		},
	})
}
