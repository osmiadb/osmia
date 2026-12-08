package conformance

import (
	"fmt"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
)

// The tests in this file check the limits of the catalog: the columns of a
// table, the size of one definition, and the size of the whole catalog,
// which osmia_catalog_bytes shows. The size of a definition is the size of
// its encoding, which a client does not see, so the tests measure it with
// osmia_catalog_bytes, which counts in the same way as the limits.

const (
	// tableMaxColumns is the limit of the number of the columns of a table.
	tableMaxColumns = 1000
	// definitionMaxBytes is the limit of the size of one definition.
	definitionMaxBytes = 1 << 20
	// catalogMaxBytes is the limit of the size of the catalog.
	catalogMaxBytes = 64 << 20
	// catalogBytes is the metric of the size of the catalog.
	catalogBytes = "osmia_catalog_bytes"
)

// structFields is the type of each Struct column of the tables of this
// file: a Struct of the 256 fields that a Struct can have at most, each with
// a short name and a short type, so that the definition is larger than the
// SQL that creates it.
var structFields = func() string {
	fields := make([]string, 256)
	for i := range fields {
		fields[i] = fmt.Sprintf("%c%c BOOL", 'a'+i/10, '0'+i%10)
	}
	return "Struct(" + strings.Join(fields, ",") + ")"
}()

// createStructTable returns the CREATE TABLE of the table name with a
// primary key column and columns Struct columns of the type structFields.
// Tables with the same number of columns have definitions of the same size,
// as the name of a table is not in its definition.
func createStructTable(name string, columns int) string {
	var b strings.Builder
	fmt.Fprintf(&b, "CREATE TABLE %s (id INT64", name)
	for i := range columns {
		fmt.Fprintf(&b, ", c%d %s", i, structFields)
	}
	b.WriteString(", PRIMARY KEY (id))")
	return b.String()
}

// createWideTable returns the CREATE TABLE of the table name with a primary
// key column and columns other INT64 columns.
func createWideTable(name string, columns int) string {
	var b strings.Builder
	fmt.Fprintf(&b, "CREATE TABLE %s (id INT64", name)
	for i := range columns {
		fmt.Fprintf(&b, ", c%d INT64", i)
	}
	b.WriteString(", PRIMARY KEY (id))")
	return b.String()
}

// ddl runs the statements steps, whose SQL is long, in one batch, and fails
// the test when the batch fails. what names the batch in the message, in
// place of its SQL.
func (c *client) ddl(t *testing.T, what string, steps ...*osmiav1.SqlStep) {
	t.Helper()
	res, err := c.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{Statements: steps})
	if got := record(t, "ExecuteTx", res, err); got.code != 0 {
		t.Fatalf("%s = %v, want its results", what, got)
	}
}

// ddlFails runs the statements steps, whose SQL is long, in one batch, and
// fails the test when the batch does not fail with want at its last
// statement. what names the batch in the message, in place of its SQL.
func (c *client) ddlFails(t *testing.T, what string, want failure, steps ...*osmiav1.SqlStep) {
	t.Helper()
	res, err := c.db.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{Statements: steps})
	checkFailure(t, what, record(t, "ExecuteTx", res, err), stepFailure(want, len(steps)))
}

// The struct tables of the tests: the definition of a table of
// smallStructColumns columns is under the limit of a definition, and the
// one of largeStructColumns columns is over it, while the SQL of both is
// under the limit of a statement.
const (
	smallStructColumns = 280
	largeStructColumns = 340
)

// A table has at most 1,000 columns: CREATE TABLE with 1,000 columns besides
// the primary key column fails with INVALID_VALUE, and with 999 it creates
// the table of 1,000 columns.
func TestATableHasAtMost1000Columns(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.ddlFails(t, "CREATE TABLE of 1,001 columns", failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}, sqlStep(createWideTable("wide", tableMaxColumns)))
			cl.ddl(t, "CREATE TABLE of 1,000 columns", sqlStep(createWideTable("wide", tableMaxColumns-1)))
			r := cl.batch(t, sqlStep("SELECT count(*) FROM system.columns WHERE table_name = 'wide'"))[0]
			if got := r.GetRows().GetRows(); len(got) != 1 || got[0].GetValues()[0].GetInt64Value() != tableMaxColumns {
				t.Errorf("the columns of the table wide in system.columns = %v, want %d", got, tableMaxColumns)
			}
		},
	})
}

// A definition has at most 1 MiB. CREATE TABLE whose definition is over the
// limit fails with SIZE_LIMIT_EXCEEDED and limit=definition, and creates
// nothing: the catalog keeps its size, and the name stays free. A smaller
// definition is created, and osmia_catalog_bytes grows by its size.
func TestADefinitionHasAtMost1MiB(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("CREATE TABLE DDL statements run in ExecuteTx batches"),
		large:  true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			empty := gauge(t, s, catalogBytes)
			if empty <= 0 {
				t.Fatalf("%s of a new server = %v, want the size of the namespace public", catalogBytes, empty)
			}
			cl.ddlFails(t, "CREATE TABLE of a definition over the limit", failure{code: connect.CodeResourceExhausted, reason: "SIZE_LIMIT_EXCEEDED", metadata: map[string]string{"limit": "definition"}},
				sqlStep(createStructTable("big", largeStructColumns)))
			if got := gauge(t, s, catalogBytes); got != empty {
				t.Errorf("%s after the failed CREATE TABLE = %v, want %v", catalogBytes, got, empty)
			}
			cl.ddl(t, "CREATE TABLE of a definition under the limit", sqlStep(createStructTable("big", smallStructColumns)))
			size := gauge(t, s, catalogBytes) - empty
			if size <= definitionMaxBytes*3/4 || size > definitionMaxBytes {
				t.Fatalf("the definition of %d Struct columns has %v bytes, want a size near the limit of %d bytes", smallStructColumns, size, definitionMaxBytes)
			}
			cl.execDDL(t, sqlStep("DROP TABLE big"))
			if got := gauge(t, s, catalogBytes); got != empty {
				t.Errorf("%s after DROP TABLE = %v, want %v", catalogBytes, got, empty)
			}
		},
	})
}

// The catalog has at most 64 MiB. The test measures the size of one
// definition with osmia_catalog_bytes, and creates as many tables of that
// size as the limit holds. One more fails with SIZE_LIMIT_EXCEEDED and
// limit=catalog. A DROP TABLE, which makes the catalog smaller, runs, and
// then the table fits again.
func TestTheCatalogHasAtMost64MiB(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("the 64 MiB catalog size limit does not depend on entry point"),
		config: AllConfigs(),
		send:   BatchOnly("the tables of the test fill the catalog in batches of many statements, which an interactive transaction counts the same way"),
		large:  true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			empty := gauge(t, s, catalogBytes)
			cl.ddl(t, "CREATE TABLE t0", sqlStep(createStructTable("t0", smallStructColumns)))
			size := gauge(t, s, catalogBytes) - empty
			fit := int((catalogMaxBytes - empty) / size)
			// A batch writes at most 64 MiB, so each batch creates a part
			// of the tables.
			const perBatch = 16
			for first := 1; first < fit; first += perBatch {
				var steps []*osmiav1.SqlStep
				for i := first; i < min(first+perBatch, fit); i++ {
					steps = append(steps, sqlStep(createStructTable(fmt.Sprintf("t%d", i), smallStructColumns)))
				}
				cl.ddl(t, fmt.Sprintf("CREATE TABLE of the tables from t%d", first), steps...)
			}
			full := gauge(t, s, catalogBytes)
			if want := empty + float64(fit)*size; full != want {
				t.Fatalf("%s after %d tables = %v, want %v", catalogBytes, fit, full, want)
			}
			over := sqlStep(createStructTable("over", smallStructColumns))
			tooLarge := failure{code: connect.CodeResourceExhausted, reason: "SIZE_LIMIT_EXCEEDED", metadata: map[string]string{"limit": "catalog"}}
			cl.ddlFails(t, "CREATE TABLE of one table more than the catalog holds", tooLarge, over)
			cl.ddlFails(t, "CREATE TABLE of a small table and one table more than the catalog holds", tooLarge,
				sqlStep("CREATE TABLE small (id INT64, PRIMARY KEY (id))"), over)
			cl.execDDL(t, sqlStep("DROP TABLE t0"))
			if got := gauge(t, s, catalogBytes); got != full-size {
				t.Errorf("%s after DROP TABLE = %v, want %v", catalogBytes, got, full-size)
			}
			cl.ddl(t, "CREATE TABLE after DROP TABLE", over)
			if got := gauge(t, s, catalogBytes); got != full {
				t.Errorf("%s after the table that fits = %v, want %v", catalogBytes, got, full)
			}
		},
	})
}
