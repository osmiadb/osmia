package conformance

import (
	"maps"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The tests in this file run ALTER STREAM and ALTER QUEUE while a
// transaction that uses the events of the object is in progress, in a
// chosen order, as alter_concurrent_test.go and alter_used_parts_test.go do
// for ALTER TABLE. Each event that a transaction emits becomes visible an
// hour after the commit, so that scheduled_events() reads it, of a Stream
// and of a Queue alike.

// eventKinds are the kinds of the objects of the events.
var eventKinds = []string{"STREAM", "QUEUE"}

// later makes an event of EMIT visible an hour after the commit.
const later = " VISIBLE AFTER INTERVAL '1 hour'"

// eventsSetUp creates the object ev of the kind kind, the table evp that a
// LINK of ev points to with its row 'p', and the nominal type ev_at over
// TIMESTAMP, which the column at can switch to. A Stream has the Consumer
// evw, whose DLQ dead_letters(evw) reads; the DLQ of a Queue is its own.
// It returns the name of the DLQ.
func eventsSetUp(t *testing.T, cl *client, kind string) string {
	t.Helper()
	cl.execDDL(t,
		sqlStep("CREATE TYPE IF NOT EXISTS ev_at AS TIMESTAMP"),
		sqlStep("CREATE TABLE evp (code STRING, name STRING, PRIMARY KEY (code))"),
		sqlStep("CREATE "+kind+" ev (k INT64, v STRING DEFAULT 'x', d Nullable(INT64), e Nullable(INT64), at Nullable(TIMESTAMP), s Nullable(Struct(a INT64, b Nullable(STRING))), g INT64 AS (k * 10) STORED, code Nullable(STRING), LINK pl (code) TO evp)"),
	)
	cl.batch(t, sqlStep("INSERT INTO evp (code, name) VALUES ('p', 'plan')"))
	if kind == "STREAM" {
		cl.execDDL(t, sqlStep("CREATE CONSUMER evw ON ev"))
		return "evw"
	}
	return "ev"
}

// dlqOwnerOf returns the OBJECT_NOT_FOUND of the owner of the DLQ that
// eventsSetUp gives for the kind kind: the Consumer evw of a Stream, or the
// Queue ev.
func dlqOwnerOf(kind string) failure {
	if kind == "STREAM" {
		return notFoundOf("CONSUMER", "public.evw")
	}
	return notFoundOf("QUEUE", "public.ev")
}

// eventsTearDown drops what eventsSetUp created, but the nominal type.
func eventsTearDown(t *testing.T, cl *client, kind string) {
	t.Helper()
	cl.execDDL(t, sqlStep("DROP "+kind+" ev CASCADE"), sqlStep("DROP TABLE evp"))
}

// eventsConflict is the TX_CONFLICT that names the object ev of the kind
// kind.
func eventsConflict(kind string) failure {
	return failure{code: connect.CodeAborted, reason: "TX_CONFLICT", metadata: map[string]string{"objectType": kind, "objectName": "public.ev"}}
}

// eventsCase is a transaction that uses the events of ev, the changes of ev
// that another client commits while it is in progress, and what its commit
// gives in the order of the commits.
type eventsCase struct {
	name string
	// steps are the statements of the transaction. "$dlq" stands for the
	// name of the DLQ of ev.
	steps   []string
	changes []string
	want    func(kind string) failure
	// stream is true for a case of a Stream alone.
	stream bool
}

// conflicts and droppedD are the outcomes of the cases.
var (
	conflicts = eventsConflict
	droppedD  = func(string) failure { return notFoundOf("COLUMN", "public.ev.d") }
	droppedPl = func(string) failure {
		return failure{code: connect.CodeAborted, reason: "TX_CONFLICT", metadata: map[string]string{"objectType": "LINK", "objectName": "public.ev.pl"}}
	}
)

// eventsCases are the cases of the tests: each change of a part of a column
// that an EMIT used, a drop of a column that a transaction wrote, or read
// and wrote, a drop of a LINK that it followed and wrote, and a CHECK
// constraint that the change added.
var eventsCases = []eventsCase{
	{name: "SET DEFAULT of a column that an EMIT left out", steps: []string{"EMIT INTO ev (k) VALUES (1)" + later},
		changes: []string{"ALTER COLUMN v SET DEFAULT 'y'"}, want: conflicts},
	{name: "DROP DEFAULT of a column that an EMIT left out", steps: []string{"EMIT INTO ev (k) VALUES (1)" + later},
		changes: []string{"ALTER COLUMN v DROP DEFAULT"}, want: conflicts},
	{name: "DROP EXPRESSION of a generated column that an EMIT computed", steps: []string{"EMIT INTO ev (k, v) VALUES (1, 'b')" + later},
		changes: []string{"ALTER COLUMN g DROP EXPRESSION"}, want: conflicts},
	{name: "SET DATA TYPE of a column that an EMIT wrote", steps: []string{"EMIT INTO ev (k, v, at) VALUES (1, 'b', '2026-01-15T10:00:00+09:00')" + later},
		changes: []string{"ALTER COLUMN at SET DATA TYPE Nullable(ev_at)"}, want: conflicts},
	{name: "ADD FIELD of a Struct that an EMIT wrote", steps: []string{"EMIT INTO ev (k, v, s) VALUES (1, 'b', STRUCT(1 AS a, 'b' AS b))" + later},
		changes: []string{"ALTER COLUMN s ADD FIELD c Nullable(STRING)"}, want: conflicts},
	{name: "RENAME FIELD of a Struct that an EMIT wrote", steps: []string{"EMIT INTO ev (k, v, s) VALUES (1, 'b', STRUCT(1 AS a, 'b' AS b))" + later},
		changes: []string{"ALTER COLUMN s RENAME FIELD b TO bb"}, want: conflicts},
	{name: "DROP FIELD of a Struct that an EMIT wrote", steps: []string{"EMIT INTO ev (k, v, s) VALUES (1, 'b', STRUCT(1 AS a, 'b' AS b))" + later},
		changes: []string{"ALTER COLUMN s DROP FIELD b"}, want: conflicts},
	{name: "DROP COLUMN of a column that an EMIT wrote", steps: []string{"EMIT INTO ev (k, v, d) VALUES (1, 'b', 5)" + later},
		changes: []string{"DROP COLUMN d"}, want: droppedD},
	{name: "DROP COLUMN of a column that scheduled_events() read through *", steps: []string{"SELECT * FROM scheduled_events(ev)", "INSERT INTO evp (code, name) VALUES ('q', 'q')"},
		changes: []string{"DROP COLUMN e"}, want: conflicts},
	{name: "DROP COLUMN of a column that dead_letters() read", steps: []string{"SELECT e FROM dead_letters($dlq)", "EMIT INTO ev (k, v) VALUES (1, 'b')" + later},
		changes: []string{"DROP COLUMN e"}, want: conflicts},
	{name: "DROP COLUMN of a column that RETURNING of an EMIT read", steps: []string{"EMIT INTO ev (k, v) VALUES (1, 'b')" + later + " RETURNING k, e"},
		changes: []string{"DROP COLUMN e"}, want: conflicts},
	{name: "DROP COLUMN of a column that FROM the Stream read", steps: []string{"SELECT e FROM ev", "INSERT INTO evp (code, name) VALUES ('q', 'q')"},
		changes: []string{"DROP COLUMN e"}, want: conflicts, stream: true},
	{name: "DROP COLUMN of a column that the WHERE of a REDRIVE read", steps: []string{"REDRIVE FROM dead_letters($dlq) WHERE e IS NULL", "INSERT INTO evp (code, name) VALUES ('q', 'q')"},
		changes: []string{"DROP COLUMN e"}, want: conflicts},
	{name: "SET DEFAULT of a column that an INSERT INTO dead_letters() left out", steps: []string{"INSERT INTO dead_letters($dlq) (k) VALUES (1)"},
		changes: []string{"ALTER COLUMN v SET DEFAULT 'y'"}, want: conflicts},
	{name: "DROP EXPRESSION of a generated column that an INSERT INTO dead_letters() computed", steps: []string{"INSERT INTO dead_letters($dlq) (k, v) VALUES (1, 'b')"},
		changes: []string{"ALTER COLUMN g DROP EXPRESSION"}, want: conflicts},
	{name: "SET DATA TYPE of a column that an INSERT INTO dead_letters() wrote", steps: []string{"INSERT INTO dead_letters($dlq) (k, v, at) VALUES (1, 'b', '2026-01-15T10:00:00+09:00')"},
		changes: []string{"ALTER COLUMN at SET DATA TYPE Nullable(ev_at)"}, want: conflicts},
	{name: "DROP COLUMN of a column that an INSERT INTO dead_letters() wrote", steps: []string{"INSERT INTO dead_letters($dlq) (k, v, d) VALUES (1, 'b', 5)"},
		changes: []string{"DROP COLUMN d"}, want: droppedD},
	{name: "DROP COLUMN of a column that RETURNING of an INSERT INTO dead_letters() read", steps: []string{"INSERT INTO dead_letters($dlq) (k, v) VALUES (1, 'b') RETURNING k, e"},
		changes: []string{"DROP COLUMN e"}, want: conflicts},
	{name: "ADD CHECK on the events of an INSERT INTO dead_letters()", steps: []string{"INSERT INTO dead_letters($dlq) (k, v) VALUES (1, 'b')"},
		changes: []string{"ADD COLUMN c2 STRING DEFAULT 'V1'", "ADD CONSTRAINT c2_ok CHECK (c2 = 'V1')"}, want: conflicts},
	{name: "DROP LINK of a LINK that scheduled_events() followed", steps: []string{"SELECT ev.pl.name FROM scheduled_events(ev)", "EMIT INTO ev (k, v) VALUES (1, 'b')" + later},
		changes: []string{"DROP LINK pl"}, want: droppedPl},
	{name: "ADD CHECK on the events of an EMIT", steps: []string{"EMIT INTO ev (k, v) VALUES (1, 'b')" + later},
		changes: []string{"ADD COLUMN c2 STRING DEFAULT 'V1'", "ADD CONSTRAINT c2_ok CHECK (c2 = 'V1')"}, want: conflicts},
}

// alterEvents returns the steps of the changes of ev of the kind kind.
func alterEvents(kind string, changes ...string) []*osmiav1.SqlStep {
	steps := make([]*osmiav1.SqlStep, len(changes))
	for i, c := range changes {
		steps[i] = sqlStep("ALTER " + kind + " ev " + c)
	}
	return steps
}

// An interactive transaction that wrote, and that used a part of the
// definition of a column of the events of a Stream or a Queue that another
// client changed after its begin, fails its commit with TX_CONFLICT, which
// names the object, and emits nothing, and puts no event in a DLQ: the
// DEFAULT of a column that an EMIT or an INSERT INTO dead_letters() left
// out, the expression of a generated column that it computed, and the type
// of a column that it wrote, with the fields of a Struct. So does one that
// read a column that the change dropped through *, in scheduled_events(),
// dead_letters(), RETURNING, FROM the Stream, and the WHERE of a REDRIVE,
// one that followed a LINK that the change dropped, which names the LINK,
// and one whose events a CHECK constraint that the change added would
// check. One that wrote a column that the change dropped fails with
// OBJECT_NOT_FOUND, which names the column. One that only read, and one
// that used no part that the changes changed, commit.
func TestAChangeOfTheEventsDecidesTheCommitOfAnInteractiveTransaction(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		for _, kind := range eventKinds {
			for _, tc := range eventsCases {
				if tc.stream && kind != "STREAM" {
					continue
				}
				dlq := eventsSetUp(t, cl, kind)
				tx := cl.begin(t, &osmiav1.BeginTx{})
				for _, sql := range tc.steps {
					tx.run(t, sqlStep(strings.ReplaceAll(sql, "$dlq", dlq)))
				}
				cl.execDDL(t, alterEvents(kind, tc.changes...)...)
				checkFailure(t, "the commit of a transaction of the "+kind+" across "+tc.name, tx.commit(t), tc.want(kind))
				cl.checkBoth(t, "SELECT k FROM scheduled_events(ev)", nil, []*osmiav1.Column{{Name: "k", Type: "INT64"}}, nil, false)
				cl.checkBoth(t, "SELECT k FROM dead_letters("+dlq+")", nil, []*osmiav1.Column{{Name: "k", Type: "INT64"}}, nil, false)
				eventsTearDown(t, cl, kind)
			}
			for _, tc := range []struct {
				name  string
				steps []string
			}{
				{"only read", []string{"SELECT * FROM scheduled_events(ev)", "SELECT ev.pl.name FROM scheduled_events(ev)", "SELECT e FROM dead_letters($dlq)"}},
				{"used no changed part", []string{"SELECT k, v FROM scheduled_events(ev)", "EMIT INTO ev (k, v) VALUES (2, 'b')" + later}},
			} {
				dlq := eventsSetUp(t, cl, kind)
				tx := cl.begin(t, &osmiav1.BeginTx{})
				for _, sql := range tc.steps {
					tx.run(t, sqlStep(strings.ReplaceAll(sql, "$dlq", dlq)))
				}
				cl.execDDL(t, alterEvents(kind, "ALTER COLUMN v SET DEFAULT 'y'", "ALTER COLUMN at SET DATA TYPE Nullable(ev_at)", "ALTER COLUMN s DROP FIELD b", "DROP COLUMN e", "DROP LINK pl")...)
				checkFailure(t, "the commit of a transaction of the "+kind+" that "+tc.name, tx.commit(t), failure{})
				eventsTearDown(t, cl, kind)
			}
			eventsSetUp(t, cl, kind)
			tx := cl.begin(t, &osmiav1.BeginTx{})
			tx.run(t, sqlStep("EMIT INTO ev (k, v) VALUES (2, 'b')"+later))
			cl.execDDL(t, alterEvents(kind, "ALTER COLUMN v SET DEFAULT 'y'", "ALTER COLUMN s DROP FIELD b", "DROP COLUMN e")...)
			checkFailure(t, "the commit of an EMIT into the "+kind+" that used no changed part", tx.commit(t), failure{})
			cl.checkBoth(t, "SELECT k, v, g, s FROM scheduled_events(ev)", nil,
				[]*osmiav1.Column{{Name: "k", Type: "INT64"}, {Name: "v", Type: "STRING"}, {Name: "g", Type: "INT64"}, {Name: "s", Type: "Nullable(Struct(a INT64))"}},
				[]*osmiav1.Row{values(int64Value(2), stringValue("b"), int64Value(20), nullValue())}, false)
			eventsTearDown(t, cl, kind)
		}
	}))
}

// An interactive transaction whose begin is before ADD COLUMN, RENAME
// COLUMN, and RENAME TO of a Stream or a Queue commits: an event that it
// emitted gets the DEFAULT of the added column at the commit, as an EMIT
// after the change writes it, and an earlier event the value that ADD
// COLUMN gave the events that were there. The events keep the IDs of the
// object and of the columns, so the renames change nothing that the
// transaction wrote.
func TestAnAddedColumnFillsTheEventsOfAnInteractiveTransaction(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		for _, kind := range eventKinds {
			eventsSetUp(t, cl, kind)
			cl.batch(t, sqlStep("EMIT INTO ev (k, v) VALUES (1, 'a')"+later))
			tx := cl.begin(t, &osmiav1.BeginTx{})
			tx.run(t, sqlStep("EMIT INTO ev (k, v) VALUES (3, 'c')"+later))
			cl.execDDL(t, alterEvents(kind, "ADD COLUMN c3 INT64 DEFAULT 7", "ALTER COLUMN c3 SET DEFAULT 8", "RENAME COLUMN v TO vv")...)
			cl.execDDL(t, sqlStep("ALTER "+kind+" ev RENAME TO ev2"))
			if got := tx.commit(t); got.code != 0 {
				t.Fatalf("CommitTx of an EMIT into the %s across ADD COLUMN = %v, want committed", kind, got)
			}
			cl.checkBoth(t, "SELECT k, vv, c3 FROM scheduled_events(ev2) ORDER BY k", nil,
				[]*osmiav1.Column{{Name: "k", Type: "INT64"}, {Name: "vv", Type: "STRING"}, {Name: "c3", Type: "INT64"}},
				[]*osmiav1.Row{values(int64Value(1), stringValue("a"), int64Value(7)), values(int64Value(3), stringValue("c"), int64Value(8))}, true)
			cl.execDDL(t, sqlStep("DROP "+kind+" ev2 CASCADE"), sqlStep("DROP TABLE evp"))
		}
	}))
}

// A batch that emitted, and used the DEFAULT of a column of the events that
// another batch changed after the snapshot of the first, conflicts with the
// change. The server runs it again from a snapshot after the change, so its
// event takes the new DEFAULT, and the server counts the conflict. A batch
// that wrote a column that another batch dropped fails with
// OBJECT_NOT_FOUND, emits nothing, and the server does not run it again.
func TestAChangeOfTheEventsRunsABatchAgain(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("the hold point is on the path of a batch"),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			for _, kind := range eventKinds {
				eventsSetUp(t, cl, kind)
				before := batchTxCounts(t, s)
				got, _ := heldBatch(t, cl, control, sqlBatch("EMIT INTO ev (k) VALUES (1)"+later), func() {
					cl.execDDL(t, alterEvents(kind, "ALTER COLUMN v SET DEFAULT 'y'")...)
				})
				if got.code != 0 {
					t.Errorf("a batch of the %s across SET DEFAULT = %v, want it to commit", kind, got)
				}
				cl.checkBoth(t, "SELECT k, v FROM scheduled_events(ev)", nil, []*osmiav1.Column{{Name: "k", Type: "INT64"}, {Name: "v", Type: "STRING"}},
					[]*osmiav1.Row{values(int64Value(1), stringValue("y"))}, false)
				if after := batchTxCounts(t, s); after.conflicts != before.conflicts+1 {
					t.Errorf("a batch of the %s across SET DEFAULT: the server counted %v conflicts, want 1", kind, after.conflicts-before.conflicts)
				}
				eventsTearDown(t, cl, kind)

				eventsSetUp(t, cl, kind)
				before = batchTxCounts(t, s)
				got, _ = heldBatch(t, cl, control, sqlBatch("EMIT INTO ev (k, d) VALUES (2, 5)"+later), func() {
					cl.execDDL(t, alterEvents(kind, "DROP COLUMN d")...)
				})
				checkFailure(t, "a batch of the "+kind+" that wrote a column that another batch dropped", got, droppedD(kind))
				cl.checkBoth(t, "SELECT k FROM scheduled_events(ev)", nil, []*osmiav1.Column{{Name: "k", Type: "INT64"}}, nil, false)
				if after := batchTxCounts(t, s); after.conflicts != before.conflicts {
					t.Errorf("a batch of the %s that wrote a dropped column: the server counted %v conflicts, want none", kind, after.conflicts-before.conflicts)
				}
				eventsTearDown(t, cl, kind)
			}
		},
	})
}

// An interactive transaction whose begin is before ADD COLUMN of a Stream
// or a Queue commits as an EMIT after the change. An event that left out a
// column that the change added without NULL and then without a DEFAULT
// fails the commit with NOT_NULL_VIOLATION, which names the column, and
// the transaction emits nothing. An event of INSERT INTO dead_letters()
// follows the same rules: it fails with NOT_NULL_VIOLATION, which names the
// Consumer or the Queue, and puts nothing in the DLQ, or gets the DEFAULT
// of the added column at the commit. An event that left out a column with
// DEFAULT now() gets the transaction time, which now() of the transaction
// gives too. A batch gives the same.
func TestAnAddedColumnFollowsItsDefinitionAtTheCommit(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			for _, kind := range eventKinds {
				eventsSetUp(t, cl, kind)
				got, _ := heldTx(t, cl, control, sqlBatch("EMIT INTO ev (k, v) VALUES (1, 'a')"+later), func() {
					cl.execDDL(t, alterEvents(kind, "ADD COLUMN c4 INT64 DEFAULT 7", "ALTER COLUMN c4 DROP DEFAULT")...)
				})
				want := violation("NOT_NULL_VIOLATION")
				want.metadata = map[string]string{"objectType": kind, "objectName": "public.ev", "column": "c4"}
				checkFailure(t, "an EMIT into the "+kind+" across ADD COLUMN and DROP DEFAULT", got, want)
				cl.checkBoth(t, "SELECT k FROM scheduled_events(ev)", nil, []*osmiav1.Column{{Name: "k", Type: "INT64"}}, nil, false)
				eventsTearDown(t, cl, kind)

				dlq := eventsSetUp(t, cl, kind)
				got, _ = heldTx(t, cl, control, sqlBatch("INSERT INTO dead_letters("+dlq+") (k, v) VALUES (1, 'a')"), func() {
					cl.execDDL(t, alterEvents(kind, "ADD COLUMN c4 INT64 DEFAULT 7", "ALTER COLUMN c4 DROP DEFAULT")...)
				})
				want.metadata = maps.Clone(dlqOwnerOf(kind).metadata)
				want.metadata["column"] = "c4"
				checkFailure(t, "an INSERT INTO dead_letters() of the "+kind+" across ADD COLUMN and DROP DEFAULT", got, want)
				cl.checkBoth(t, "SELECT k FROM dead_letters("+dlq+")", nil, []*osmiav1.Column{{Name: "k", Type: "INT64"}}, nil, false)
				eventsTearDown(t, cl, kind)

				dlq = eventsSetUp(t, cl, kind)
				got, _ = heldTx(t, cl, control, sqlBatch("INSERT INTO dead_letters("+dlq+") (k, v) VALUES (3, 'c')"), func() {
					cl.execDDL(t, alterEvents(kind, "ADD COLUMN c6 INT64 DEFAULT 7", "ALTER COLUMN c6 SET DEFAULT 8")...)
				})
				if got.code != 0 {
					t.Errorf("an INSERT INTO dead_letters() of the %s across ADD COLUMN = %v, want it to commit", kind, got)
				}
				cl.checkBoth(t, "SELECT k, c6 FROM dead_letters("+dlq+")", nil, []*osmiav1.Column{{Name: "k", Type: "INT64"}, {Name: "c6", Type: "INT64"}},
					[]*osmiav1.Row{values(int64Value(3), int64Value(8))}, false)
				eventsTearDown(t, cl, kind)

				eventsSetUp(t, cl, kind)
				got, _ = heldTx(t, cl, control, sqlBatch("EMIT INTO ev (k, v, at) VALUES (2, 'b', now())"+later), func() {
					cl.execDDL(t, alterEvents(kind, "ADD COLUMN c5 TIMESTAMP DEFAULT now()")...)
				})
				if got.code != 0 {
					t.Errorf("an EMIT into the %s across ADD COLUMN with DEFAULT now() = %v, want it to commit", kind, got)
				}
				cl.checkBoth(t, "SELECT k FROM scheduled_events(ev) WHERE c5 = at", nil, []*osmiav1.Column{{Name: "k", Type: "INT64"}},
					[]*osmiav1.Row{values(int64Value(2))}, false)
				eventsTearDown(t, cl, kind)
			}
		},
	})
}

// An interactive transaction whose begin is before DROP STREAM or DROP
// QUEUE commits in the order of the commits. One that emitted into the
// object fails with OBJECT_NOT_FOUND, which names the object, and one that
// inserted into its DLQ with OBJECT_NOT_FOUND, which names the Consumer or
// the Queue. One that read
// its events and wrote another table fails with TX_CONFLICT, and writes
// nothing. One that only read its events commits.
func TestADropOfTheEventsDecidesTheCommitOfAnInteractiveTransaction(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		for _, kind := range eventKinds {
			for _, tc := range []struct {
				name  string
				steps []string
				want  failure
			}{
				{"emitted", []string{"EMIT INTO ev (k, v) VALUES (1, 'a')" + later}, notFoundOf(kind, "public.ev")},
				{"inserted into the DLQ", []string{"INSERT INTO dead_letters($dlq) (k, v) VALUES (1, 'a')"}, dlqOwnerOf(kind)},
				{"read the events and wrote another table", []string{"SELECT * FROM scheduled_events(ev)", "INSERT INTO evp (code, name) VALUES ('q', 'q')"},
					failure{code: connect.CodeAborted, reason: "TX_CONFLICT"}},
				{"only read the events", []string{"SELECT * FROM scheduled_events(ev)", "SELECT k FROM dead_letters($dlq)"}, failure{}},
			} {
				dlq := eventsSetUp(t, cl, kind)
				tx := cl.begin(t, &osmiav1.BeginTx{})
				for _, sql := range tc.steps {
					tx.run(t, sqlStep(strings.ReplaceAll(sql, "$dlq", dlq)))
				}
				cl.execDDL(t, sqlStep("DROP "+kind+" ev CASCADE"))
				got := tx.commit(t)
				if tc.want.reason == "TX_CONFLICT" {
					if got.code != tc.want.code || got.reason != tc.want.reason {
						t.Errorf("the commit of a transaction that %s across DROP %s = %v, want ABORTED with TX_CONFLICT", tc.name, kind, got)
					}
				} else {
					checkFailure(t, "the commit of a transaction that "+tc.name+" across DROP "+kind, got, tc.want)
				}
				cl.checkBoth(t, "SELECT code FROM evp", nil, []*osmiav1.Column{{Name: "code", Type: "STRING"}}, []*osmiav1.Row{values(stringValue("p"))}, false)
				cl.execDDL(t, sqlStep("DROP TABLE evp"))
			}
		}
	}))
}
