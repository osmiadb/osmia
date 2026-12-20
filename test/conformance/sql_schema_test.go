package conformance

import (
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The tests in this file create and drop namespaces, create tables in them,
// and check the errors of the names of namespaces, of the namespaces that
// are not empty, and of the built-in namespaces public and system.

// schemaFailure returns the failure of the reason reason, with the code
// code, of the namespace name.
func schemaFailure(code connect.Code, reason, name string) failure {
	return failure{code: code, reason: reason, metadata: map[string]string{"objectType": "SCHEMA", "objectName": name}}
}

// CREATE SCHEMA makes a namespace, and a table in it has its own name: a
// table of the same name in public is another table. CREATE SCHEMA of a
// name that a namespace has fails with OBJECT_ALREADY_EXISTS, also for
// public and system; with IF NOT EXISTS it does nothing. The namespace and
// its tables stay after a restart.
func TestCreateSchemaMakesANamespace(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			res := cl.execDDL(t,
				sqlStep("CREATE SCHEMA billing"),
				sqlStep("CREATE TABLE billing.notes (id INT64, body STRING, PRIMARY KEY (id))"),
				sqlStep(createNotes),
				sqlStep("CREATE SCHEMA IF NOT EXISTS billing"),
			)
			for _, i := range []int{0, 3} {
				if res[i].GetMatchedCount() != 0 || res[i].GetChangedCount() != 0 || res[i].GetRows() != nil {
					t.Errorf("the result of the CREATE SCHEMA %d is %v, want the count 0 and no rows", i, res[i])
				}
			}
			cl.batch(t,
				sqlStep("INSERT INTO billing.notes (id, body) VALUES (1, 'billing')"),
				sqlStep("INSERT INTO notes (id, body) VALUES (2, 'public')"),
			)
			cl.execDDL(t, sqlStep("CREATE SCHEMA IF NOT EXISTS public"), sqlStep("CREATE SCHEMA IF NOT EXISTS system"))
			for _, name := range []string{"billing", "public", "system"} {
				cl.execDDLFails(t, schemaFailure(connect.CodeAlreadyExists, "OBJECT_ALREADY_EXISTS", name), sqlStep("CREATE SCHEMA "+name))
			}
			cl.execDDLFails(t, schemaFailure(connect.CodeAlreadyExists, "OBJECT_ALREADY_EXISTS", "audit"), sqlStep("CREATE SCHEMA audit"), sqlStep("CREATE SCHEMA audit"))
			cl.execDDLFails(t, failure{code: connect.CodeAlreadyExists, reason: "OBJECT_ALREADY_EXISTS", metadata: map[string]string{"objectType": "TABLE", "objectName": "billing.notes"}}, sqlStep("CREATE TABLE billing.notes (k BOOL, PRIMARY KEY (k))"))
			for _, sql := range []string{"CREATE SCHEMA Billing", "CREATE SCHEMA \"9lives\"", "CREATE SCHEMA \"a-b\""} {
				cl.execDDLFails(t, failure{code: connect.CodeInvalidArgument, reason: "INVALID_VALUE"}, sqlStep(sql))
			}
			check := func(cl *client) {
				cl.checkBoth(t, "SELECT * FROM billing.notes", nil, notesColumns, []*osmiav1.Row{note(1, "billing")}, false)
				cl.checkBoth(t, "SELECT * FROM notes", nil, notesColumns, []*osmiav1.Row{note(2, "public")}, false)
				cl.execDDLFails(t, schemaFailure(connect.CodeNotFound, "OBJECT_NOT_FOUND", "audit"), sqlStep("CREATE TABLE audit.t (id INT64, PRIMARY KEY (id))"))
			}
			check(cl)
			if c.configuration == configSingleNode {
				s = s.restart(t)
				check(newClient(t, s, c.entryPoint))
			}
		},
	})
}

// DROP SCHEMA of a namespace with a table fails with DEPENDENTS_EXIST, with
// the type and the name of the namespace, also when the batch created the
// table. With CASCADE, it drops the tables with their rows. An empty
// namespace drops without CASCADE. After the drop, a statement on a table
// in it fails with OBJECT_NOT_FOUND of the namespace, and a namespace
// created again with the name has none of the old tables.
func TestDropSchemaDropsAnEmptyNamespaceOrUsesCascade(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE SCHEMA billing"),
				sqlStep("CREATE TABLE billing.notes (id INT64, body STRING, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE billing.tags (name STRING, PRIMARY KEY (name))"),
				sqlStep("CREATE SCHEMA empty"),
			)
			cl.batch(t, sqlStep("INSERT INTO billing.notes (id, body) VALUES (1, 'a')"))
			notEmpty := schemaFailure(connect.CodeFailedPrecondition, "DEPENDENTS_EXIST", "billing")
			cl.execDDLFails(t, notEmpty, sqlStep("DROP SCHEMA billing"))
			cl.execDDLFails(t, notEmpty, sqlStep("DROP TABLE billing.tags"), sqlStep("DROP SCHEMA IF EXISTS billing"))
			cl.execDDLFails(t, schemaFailure(connect.CodeFailedPrecondition, "DEPENDENTS_EXIST", "fresh"),
				sqlStep("CREATE SCHEMA fresh"), sqlStep("CREATE TABLE fresh.t (id INT64, PRIMARY KEY (id))"), sqlStep("DROP SCHEMA fresh"))
			cl.checkBoth(t, "SELECT * FROM billing.notes", nil, notesColumns, []*osmiav1.Row{note(1, "a")}, false)

			res := cl.execDDL(t, sqlStep("DROP SCHEMA billing CASCADE"), sqlStep("DROP SCHEMA empty"))
			for i, r := range res {
				if r.GetMatchedCount() != 0 || r.GetChangedCount() != 0 || r.GetRows() != nil {
					t.Errorf("the result of the DROP SCHEMA %d is %v, want the count 0 and no rows", i, r)
				}
			}
			for _, name := range []string{"billing", "empty"} {
				q, _ := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM " + name + ".notes"})
				checkFailure(t, "Query of a table in a dropped namespace", q, schemaFailure(connect.CodeNotFound, "OBJECT_NOT_FOUND", name))
			}
			cl.execDDL(t, sqlStep("CREATE SCHEMA billing"), sqlStep("CREATE TABLE billing.notes (id INT64, body STRING, PRIMARY KEY (id))"))
			cl.checkBoth(t, "SELECT * FROM billing.notes", nil, notesColumns, nil, false)
			cl.fails(t, failure{code: connect.CodeNotFound, reason: "OBJECT_NOT_FOUND", metadata: map[string]string{"objectType": "TABLE", "objectName": "billing.tags"}}, sqlStep("SELECT * FROM billing.tags"))
			if c.configuration == configSingleNode {
				s = s.restart(t)
				cl = newClient(t, s, c.entryPoint)
				cl.checkBoth(t, "SELECT * FROM billing.notes", nil, notesColumns, nil, false)
				cl.fails(t, schemaFailure(connect.CodeNotFound, "OBJECT_NOT_FOUND", "empty"), sqlStep("SELECT * FROM empty.t"))
			}
		},
	})
}

// DROP SCHEMA of a namespace that does not exist fails with
// OBJECT_NOT_FOUND, and with IF EXISTS does nothing. public and system
// cannot be dropped, with IF EXISTS or CASCADE either, and no table is
// created in system: these fail with INVALID_REQUEST.
func TestBuiltInNamespacesStay(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createNotes))
			cl.batch(t, sqlStep("INSERT INTO notes (id, body) VALUES (1, 'a')"))
			cl.execDDLFails(t, schemaFailure(connect.CodeNotFound, "OBJECT_NOT_FOUND", "nope"), sqlStep("DROP SCHEMA nope"))
			res := cl.execDDL(t, sqlStep("DROP SCHEMA IF EXISTS nope"), sqlStep("DROP SCHEMA IF EXISTS nope CASCADE"))
			for i, r := range res {
				if r.GetMatchedCount() != 0 || r.GetChangedCount() != 0 || r.GetRows() != nil {
					t.Errorf("the result of the DROP SCHEMA IF EXISTS %d is %v, want the count 0 and no rows", i, r)
				}
			}
			invalid := failure{code: connect.CodeInvalidArgument, reason: "INVALID_REQUEST"}
			for _, sql := range []string{
				"DROP SCHEMA public",
				"DROP SCHEMA IF EXISTS public CASCADE",
				"DROP SCHEMA system",
				"DROP SCHEMA IF EXISTS system",
				"CREATE TABLE system.t (id INT64, PRIMARY KEY (id))",
				"CREATE TABLE IF NOT EXISTS system.t (id INT64, PRIMARY KEY (id))",
			} {
				cl.execDDLFails(t, invalid, sqlStep(sql))
			}
			cl.checkBoth(t, "SELECT * FROM public.notes", nil, notesColumns, []*osmiav1.Row{note(1, "a")}, false)
		},
	})
}

// A DROP SCHEMA reads every name in the namespace. A batch that drops a
// namespace while another batch creates a table in it conflicts: the server
// runs it again, and it fails with DEPENDENTS_EXIST. A batch that creates a
// table in a namespace that another batch drops meanwhile also runs again,
// and fails with OBJECT_NOT_FOUND of the namespace.
func TestADropOfANamespaceConflictsWithTheTablesCreatedInIt(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("it holds a batch with DDL at the commit hold point"),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE SCHEMA billing"))
			got, _ := heldBatch(t, cl, control, sqlBatch("DROP SCHEMA billing"), func() {
				cl.execDDL(t, sqlStep("CREATE TABLE billing.notes (id INT64, body STRING, PRIMARY KEY (id))"))
			})
			want := schemaFailure(connect.CodeFailedPrecondition, "DEPENDENTS_EXIST", "billing")
			want.metadata["stepIndex"] = "0"
			checkFailure(t, "a drop of a namespace in which another batch created a table", got, want)
			cl.checkBoth(t, "SELECT * FROM billing.notes", nil, notesColumns, nil, false)

			got, _ = heldBatch(t, cl, control, sqlBatch("CREATE TABLE billing.tags (name STRING, PRIMARY KEY (name))"), func() {
				cl.execDDL(t, sqlStep("DROP SCHEMA billing CASCADE"))
			})
			want = schemaFailure(connect.CodeNotFound, "OBJECT_NOT_FOUND", "billing")
			want.metadata["stepIndex"] = "0"
			checkFailure(t, "a table created in a namespace that another batch dropped", got, want)
			cl.fails(t, schemaFailure(connect.CodeNotFound, "OBJECT_NOT_FOUND", "billing"), sqlStep("SELECT * FROM billing.notes"))
		},
	})
}
