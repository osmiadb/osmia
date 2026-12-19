// Package sqlmodel is the reference model of SQL of the harness: it computes
// what a statement gives on a state from the rules of the statements, of the
// expressions, and of the types, and not with the code of the server that
// binds, plans, runs, and stores them. So a defect of that code gives other
// results than the model, which the checks of the harness report.
// tools/archcheck keeps the package away from that code: it imports only the
// syntax tree, the catalog, and the types of SQL, the byte formats, the
// generated definitions, the API, and test/harness/history.
//
// The model runs a statement in two stages, as the server does: Bind
// (modelbind.go) and Tx (modeleval.go).
//
// Bind resolves every name of the statement against one version of the
// catalog (Catalog), before the model reads a row: OPTIONAL and ORDER BY
// SWITCH for the parameters of the request; each table, and each Stream and
// Queue that an EMIT writes or a query reads the events of, to its object
// ID;
// each column, link, and field of a Struct to its position in the definition
// of that catalog, so to its column ID, link ID, and field ID; each '*' to
// the columns that it gives, with the system columns of the events, which
// keep their names; the names and the types of the columns of the result;
// and the target of a write with the rules of its table (GENERATED,
// the primary key, TENANT KEY, AUTO_INCREMENT, CHECK, UNIQUE, and LINK). A
// name that the catalog does not have fails the binding, also in a part of
// the statement that reads no row, such as an UPDATE that no row passes, a
// condition after FALSE AND, or a branch of ORDER BY SWITCH that the
// parameter does not choose (MissingName).
//
// Tx runs bound statements on a state (Tables) by those IDs and positions
// alone: it resolves no name. It reads no events of a Stream or a Queue, and
// runs no EMIT whose FROM reads a table. The state gives the rows of each table in the
// layout of its own definition, and Tx projects them into the layout of the
// binding by the IDs of the columns and of the fields (ProjectRow). So a
// statement bound against the catalog of the snapshot of a transaction
// reads and writes the same columns, and returns the same names of its
// columns, on a state after RENAME TABLE, RENAME COLUMN, or a renamed field;
// and a statement that names a column, a field of a Struct, or a link that
// the state no longer has fails, also when the state has another one of the
// same name.
// Tx gives the rows of a query and of RETURNING, the errors that a statement
// fails with or can fail with (Failures), the writes of the transaction
// (Changes), and for a statement whose input rows have positions, the input
// rows that ON ROW ERROR SKIP skipped and the input row of each row of
// RETURNING (RowOutcomes).
//
// Unparse prints a bound statement as canonical SQL with the names of a later
// catalog of the same objects, by their IDs, and keeps the names of the
// columns of the result of the snapshot with AS. It prints the syntax tree,
// so a string literal, a keyword, an alias, or the name of a query of WITH
// that is equal to a renamed name stays as it is.
//
// The model chooses its rule for a type of SQL, a form of an operator, and
// a function of the list with the tables of the generated definitions
// (sqltypes.Cases, operators.FormKernels, and functions.NewFunctionTable),
// and for a node of the syntax tree with a switch that names every value.
// So a type, a form, or a function that the definitions add does not
// compile until the model gives its rule, or says that it does not run it.
//
// The model holds no state of the server that the rules of SQL do not
// decide: the numbers of AUTO_INCREMENT (TxOptions.Number), the values of
// NOW() and uuidv7() (Volatile), the keys and the entries of the Table /
// State layer, and the value of the rows from before ADD COLUMN that a
// definition encodes (ShapeOf) come from the caller.
//
// DDLBatch (ddl.go) and EventHistory / EventBatch (ddl_events.go) own the
// logical DDL and schema evolution for tables, nominal types, Streams, and
// Queues (CREATE, DROP, ALTER, RENAME, row projection across schema changes,
// incoming link deltas, and type dependency checks). BindPred and
// BindCorrelatedPred (pred.go) bind a syntax.Expr predicate tree once against
// a table (and, for correlated predicates, an enclosing outer table and alias)
// for repeated 3-valued evaluation without re-parsing SQL text.
package sqlmodel
