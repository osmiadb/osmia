package conformance

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"

	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// The tests in this file check NOW(), uuidv7(), and uuidv4(). The tests of
// NOW() stop the clock of the server, so that the transaction time is
// exact. The values of uuidv7() and uuidv4() differ from run to run, so the
// calls that return them are not recorded: the runner compares the recorded
// outcomes of the entry points and the send modes.

// clockT0 is the time clockStart, at which stopClock stops the clock.
var clockT0 = time.Date(2100, time.January, 1, 0, 0, 0, 0, time.UTC)

// timeValue returns the TIMESTAMP value of t.
func timeValue(t time.Time) *osmiav1.Value { return timestampValue(t.Unix(), int32(t.Nanosecond())) }

// setClock sets the clock of the operating system of the server to the time
// at through the control connection. The time can be before the time of the
// clock.
func setClock(control func(string), at time.Time) {
	control(`{"op":"clock","name":"` + faultOSClock + `","set":"` + at.Format(time.RFC3339Nano) + `"}`)
}

// generate sends steps as one transaction in the send mode of c, and returns
// the results of its statements, or the error of the transaction. It does
// not record the call.
func (c *client) generate(ctx context.Context, steps ...*osmiav1.SqlStep) ([]*osmiav1.StepResult, error) {
	res, err := c.send(ctx, &osmiav1.ExecuteTxRequest{Steps: steps})
	if err != nil {
		return nil, fmt.Errorf("the transaction of %q: %w", steps[0].GetSql(), err)
	}
	if len(res.GetResults()) != len(steps) {
		return nil, fmt.Errorf("the transaction of %q has %d results, want %d", steps[0].GetSql(), len(res.GetResults()), len(steps))
	}
	return res.GetResults(), nil
}

// mustGenerate is generate, which fails the test when the transaction fails.
func (c *client) mustGenerate(t *testing.T, steps ...*osmiav1.SqlStep) []*osmiav1.StepResult {
	t.Helper()
	res, err := c.generate(t.Context(), steps...)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

// queryRows calls Query with sql, and returns the rows of the result. It
// does not record the call. It fails the test when the query fails.
func (c *client) queryRows(t *testing.T, sql string) []*osmiav1.Row {
	t.Helper()
	stream, err := c.db.Query(t.Context(), &osmiav1.QueryRequest{Sql: sql})
	if err != nil {
		t.Fatalf("Query of %s: %v", sql, err)
	}
	var rows []*osmiav1.Row
	for {
		part, err := stream.Receive()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Query of %s: %v", sql, errors.Join(err, stream.Close()))
		}
		rows = append(rows, part.GetRows()...)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("close the stream of Query of %s: %v", sql, err)
	}
	return rows
}

// parseUUID returns the UUID that v holds, and checks that it has the
// version version and the variant of RFC 9562.
func parseUUID(v *osmiav1.Value, version byte) (uuid.UUID, error) {
	u, err := uuid.Parse(v.GetUuidValue())
	if err != nil {
		return uuid.UUID{}, fmt.Errorf("the value %v is not a UUID: %w", v, err)
	}
	if u[6]>>4 != version || u[8]>>6 != 0b10 {
		return uuid.UUID{}, fmt.Errorf("the UUID %s has the version %d and the variant %b, want %d and 10", u, u[6]>>4, u[8]>>6, version)
	}
	return u, nil
}

// mustUUIDs returns the UUIDs of version version that the values vs hold.
// It fails the test when one is not such a UUID.
func mustUUIDs(t *testing.T, version byte, vs ...*osmiav1.Value) []uuid.UUID {
	t.Helper()
	us := make([]uuid.UUID, len(vs))
	for i, v := range vs {
		u, err := parseUUID(v, version)
		if err != nil {
			t.Fatal(err)
		}
		us[i] = u
	}
	return us
}

// less reports whether a is before b, compared as bytes, the order of the
// type UUID.
func less(a, b uuid.UUID) bool { return bytes.Compare(a[:], b[:]) < 0 }

// checkIncreasing fails the test when the UUIDs us do not increase, in the
// order of us. what names them in the message.
func checkIncreasing(t *testing.T, what string, us []uuid.UUID) {
	t.Helper()
	for i := 1; i < len(us); i++ {
		if !less(us[i-1], us[i]) {
			t.Fatalf("%s: the UUID %s is not greater than %s, which was generated before it", what, us[i], us[i-1])
		}
	}
}

// millisOf returns the milliseconds since 1970 that the UUID u of version 7
// holds (RFC 9562).
func millisOf(u uuid.UUID) int64 {
	return int64(u[0])<<40 | int64(u[1])<<32 | int64(u[2])<<24 | int64(u[3])<<16 | int64(u[4])<<8 | int64(u[5])
}

// NOW() returns the time at which the transaction began: every call in a
// statement, and in each statement of the transaction, has the same value.
// NOW() follows the wall clock of the server even when it steps back.
func TestNowIsTheTimeAtWhichTheTransactionBegan(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE at (id INT64, at TIMESTAMP, PRIMARY KEY (id))"))
			advance := stopClock(t, c.configuration, cl, control)

			r := cl.batch(t, sqlStep("SELECT NOW() AS a, now() AS b"), sqlStep("INSERT INTO at (id, at) VALUES (1, NOW())"), sqlStep("SELECT NOW() AS a, NOW() AS b"))
			checkResult(t, "the first SELECT NOW()", r[0], nowColumns, nowRows(clockT0), true)
			checkResult(t, "the second SELECT NOW()", r[2], nowColumns, nowRows(clockT0), true)
			advance(time.Hour)
			cl.checkBoth(t, "SELECT NOW() AS a, Now() AS b", nil, nowColumns, nowRows(clockT0.Add(time.Hour)), true)

			back := clockT0.Add(-24 * time.Hour)
			osBack := back
			if c.configuration == configInMemory {
				osBack = back.Add(-time.Hour)
			}
			setClock(control, osBack)
			cl.batch(t, sqlStep("INSERT INTO at (id, at) VALUES (2, NOW())"))
			cl.checkBoth(t, "SELECT NOW() AS a, NOW() AS b", nil, nowColumns, nowRows(back), true)
			cl.checkBoth(t, "SELECT * FROM at", nil, []*osmiav1.Column{{Name: "id", Type: "INT64"}, {Name: "at", Type: "TIMESTAMP"}},
				[]*osmiav1.Row{values(int64Value(1), timeValue(clockT0)), values(int64Value(2), timeValue(back))}, true)
		},
	})
}

// nowColumns are the columns of SELECT NOW() AS a, NOW() AS b.
var nowColumns = []*osmiav1.Column{{Name: "a", Type: "TIMESTAMP"}, {Name: "b", Type: "TIMESTAMP"}}

// nowRows returns the row of SELECT NOW() AS a, NOW() AS b at the
// transaction time at.
func nowRows(at time.Time) []*osmiav1.Row {
	return []*osmiav1.Row{values(timeValue(at), timeValue(at))}
}

// An interactive transaction keeps the time of its BeginTx: NOW() does not
// move when the clock moves between its statements.
func TestNowStaysInAnInteractiveTransactionWhileTheClockMoves(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s, control := startControlledIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t, sqlStep("CREATE TABLE at (id INT64, at TIMESTAMP, PRIMARY KEY (id))"))
		advance := stopClock(t, c.configuration, cl, control)

		tx := cl.begin(t, &osmiav1.BeginTx{})
		checkResult(t, "SELECT NOW() at the start", tx.run(t, sqlStep("SELECT NOW() AS a, NOW() AS b")), nowColumns, nowRows(clockT0), true)
		advance(time.Minute)
		checkResult(t, "SELECT NOW() after the clock moved", tx.run(t, sqlStep("SELECT NOW() AS a, NOW() AS b")), nowColumns, nowRows(clockT0), true)
		back := clockT0.Add(-time.Hour)
		osBack := back
		if c.configuration == configInMemory {
			osBack = back.Add(-time.Minute)
		}
		setClock(control, osBack)
		checkResult(t, "SELECT NOW() after the clock stepped back", tx.run(t, sqlStep("SELECT NOW() AS a, NOW() AS b")), nowColumns, nowRows(clockT0), true)
		tx.run(t, sqlStep("INSERT INTO at (id, at) VALUES (1, NOW())"))
		if got := tx.commit(t); got.code != 0 {
			t.Fatalf("CommitTx = %v, want committed", got)
		}
		cl.checkBoth(t, "SELECT at FROM at", nil, []*osmiav1.Column{{Name: "at", Type: "TIMESTAMP"}}, []*osmiav1.Row{values(timeValue(clockT0))}, true)
		cl.checkBoth(t, "SELECT NOW() AS a, NOW() AS b", nil, nowColumns, nowRows(back), true)
	}))
}

// A batch that the server runs again has, in its new run, the time at which
// that run began, and new UUIDs. Batch A waits at the hold point while the
// clock moves and batch B commits a write into the row that A read. A then
// conflicts, and runs again.
func TestNowAndUUIDsAreNewInEachRunOfABatch(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("the server runs a batch again after a conflict, and an interactive transaction gets TX_CONFLICT"),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE w (id INT64, n INT64, at TIMESTAMP, u UUID, PRIMARY KEY (id))"))
			cl.batch(t, sqlStep("INSERT INTO w (id, n, at, u) VALUES (1, 0, NOW(), uuidv7())"))
			advance := stopClock(t, c.configuration, cl, control)
			got, res := heldBatch(t, cl, control, sqlBatch("UPDATE w SET n = n + 1, at = NOW(), u = uuidv7() WHERE id = 1"), func() {
				advance(time.Minute)
				if got := cl.executeTx(t, sqlBatch("UPDATE w SET n = n + 10 WHERE id = 1")); got.code != 0 {
					t.Fatalf("batch B = %v, want its results", got)
				}
			})
			wantCount(t, "batch A", got, res)
			rerun := clockT0.Add(time.Minute)
			cl.checkBoth(t, "SELECT n, at FROM w", nil, []*osmiav1.Column{{Name: "n", Type: "INT64"}, {Name: "at", Type: "TIMESTAMP"}},
				[]*osmiav1.Row{values(int64Value(11), timeValue(rerun))}, true)
			u := mustUUIDs(t, 7, cl.queryRows(t, "SELECT u FROM w")[0].GetValues()[0])[0]
			if millisOf(u) != rerun.UnixMilli() {
				t.Errorf("the UUID %s of the batch holds the millisecond %d, want %d, the time at which its second run began", u, millisOf(u), rerun.UnixMilli())
			}
		},
	})
}

// Each call of uuidv7() and uuidv4() gives a new value at each evaluation:
// two calls in one row, each row of VALUES, each row that UPDATE changes,
// and each row that SELECT returns. The values of uuidv7() grow in the
// order of their generation, across the statements of a transaction and
// across transactions. A row that ORDER BY sorts by an item has the value by
// which it is sorted.
func TestUUIDFunctionsGiveANewValueAtEachEvaluation(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE ids (id UUID, n INT64, v UUID, PRIMARY KEY (id))"))

			r := cl.mustGenerate(t,
				sqlStep("SELECT uuidv7() AS a, UUIDV7() AS b, uuidv4() AS c, uuidv4() AS d"),
				sqlStep("INSERT INTO ids (id, n, v) VALUES (uuidv7(), 1, uuidv4()), (uuidv7(), 2, uuidv4()), (uuidv7(), 3, uuidv4())"),
				sqlStep("INSERT INTO ids (id, n, v) VALUES (uuidv7(), 4, uuidv4())"))
			checkRowSet(t, "the columns of the UUID functions", r[0].GetRows().GetColumns(), nil,
				[]*osmiav1.Column{{Name: "a", Type: "UUID"}, {Name: "b", Type: "UUID"}, {Name: "c", Type: "UUID"}, {Name: "d", Type: "UUID"}}, nil, true)
			row := r[0].GetRows().GetRows()[0].GetValues()
			v7 := mustUUIDs(t, 7, row[0], row[1])
			v4 := mustUUIDs(t, 4, row[2], row[3])
			if v4[0] == v4[1] {
				t.Errorf("two calls of uuidv4() in one row gave the same value %s", v4[0])
			}
			if n := r[1].GetChangedCount() + r[2].GetChangedCount(); n != 4 {
				t.Fatalf("the INSERTs of 4 rows with uuidv7() in the primary key have changed_counts %d and %d, want 3 and 1", r[1].GetChangedCount(), r[2].GetChangedCount())
			}
			stored := cl.queryRows(t, "SELECT id, v FROM ids ORDER BY n")
			for _, row := range stored {
				v7 = append(v7, mustUUIDs(t, 7, row.GetValues()[0])...)
				v4 = append(v4, mustUUIDs(t, 4, row.GetValues()[1])...)
			}
			checkIncreasing(t, "uuidv7() in SELECT and in the rows of VALUES of two INSERTs", v7)

			if r := cl.mustGenerate(t, sqlStep("UPDATE ids SET v = uuidv4() WHERE n >= 2")); r[0].GetMatchedCount() != 3 {
				t.Fatalf("UPDATE of 3 rows has matched_count %d", r[0].GetMatchedCount())
			}
			for _, row := range cl.queryRows(t, "SELECT v FROM ids WHERE n >= 2") {
				v4 = append(v4, mustUUIDs(t, 4, row.GetValues()[0])...)
			}
			seen := map[uuid.UUID]bool{}
			for _, u := range v4 {
				if seen[u] {
					t.Errorf("uuidv4() gave the value %s twice", u)
				}
				seen[u] = true
			}

			last := v7[len(v7)-1]
			listed := cl.queryRows(t, "SELECT n, uuidv7() AS u FROM ids ORDER BY u DESC")
			if len(listed) != 4 {
				t.Fatalf("SELECT of uuidv7() for the 4 rows returned %d rows", len(listed))
			}
			var us []uuid.UUID
			for _, row := range listed {
				us = append(us, mustUUIDs(t, 7, row.GetValues()[1])...)
			}
			slices.Reverse(us)
			checkIncreasing(t, "the rows of ORDER BY u DESC, from the last", us)
			if !less(last, us[0]) {
				t.Errorf("uuidv7() of a later transaction gave %s, which is not greater than %s of an earlier one", us[0], last)
			}

			if r := cl.mustGenerate(t, sqlStep("SELECT n FROM ids WHERE id = uuidv7() OR v = uuidv4()")); len(r[0].GetRows().GetRows()) != 0 {
				t.Errorf("a new UUID is equal to a stored one: %v", r[0].GetRows().GetRows())
			}
		},
	})
}

// NOW(), uuidv7(), and uuidv4() take no argument: a call with one fails
// with SQL_SYNTAX at the offset of the name of the function.
func TestATimeOrIDFunctionWithAnArgumentIsASyntaxError(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			for _, q := range []struct {
				sql, offset string
			}{
				{"SELECT NOW(1) AS a", "7"},
				{"SELECT uuidv7(NULL) AS a", "7"},
				{"SELECT 1 AS a WHERE uuidv4('a', 'b') IS NULL", "20"},
			} {
				cl.fails(t, failure{code: connect.CodeInvalidArgument, reason: "SQL_SYNTAX", metadata: map[string]string{"sqlOffset": q.offset}}, sqlStep(q.sql))
			}
		},
	})
}

// idTx is a transaction of the test of the order of uuidv7(): the UUIDs that
// it generated, in their order, and the stamps of its call. begin is the
// number of the calls that had returned when the transaction was sent, and
// end the number of the calls that had returned when it returned, its own
// included. So a transaction x returned before a transaction y was sent
// when x.end <= y.begin.
type idTx struct {
	worker, seq int
	begin, end  int64
	ids         []uuid.UUID
}

// The shape of the test of the order of uuidv7().
const (
	idWorkers = 4
	idTxsEach = 5
)

// idRounds are the times at which the test of the order of uuidv7() sets
// the clock of the operating system before each round of transactions. The
// clock goes back at the start of a round, and again while each round runs.
var idRounds = []time.Time{
	clockT0,
	clockT0.Add(-time.Hour),
	clockT0.Add(time.Millisecond),
	clockT0.Add(-24 * time.Hour),
	clockT0.Add(time.Second),
}

// generateWhileTheClockGoesBack runs the rounds of idRounds. In each round,
// idWorkers clients at once each run idTxsEach transactions, one after the
// other. Each transaction generates two UUIDs in a SELECT, and one in the
// primary key of an INSERT into the table ids. While the round runs, the
// test sets the clock an hour before the time of the round. After the
// rounds, it reads the UUIDs of the INSERTs.
func generateWhileTheClockGoesBack(t *testing.T, cl *client, control func(string)) []*idTx {
	t.Helper()
	cl.execDDL(t, sqlStep("CREATE TABLE ids (id UUID, worker INT64, seq INT64, PRIMARY KEY (id))"))
	var (
		returned atomic.Int64
		mu       sync.Mutex
		txs      []*idTx
	)
	for round, at := range idRounds {
		setClock(control, at)
		calls := testworkers.Start(idWorkers, func(w int) error {
			for i := range idTxsEach {
				tx := &idTx{worker: w, seq: round*idTxsEach + i}
				tx.begin = returned.Load()
				res, err := cl.generate(t.Context(),
					sqlStep("SELECT uuidv7() AS a, uuidv7() AS b"),
					sqlStep("INSERT INTO ids (id, worker, seq) VALUES (uuidv7(), $p1, $p2)", int64Value(int64(tx.worker)), int64Value(int64(tx.seq))))
				tx.end = returned.Add(1)
				if err != nil {
					return err
				}
				for _, v := range res[0].GetRows().GetRows()[0].GetValues() {
					u, err := parseUUID(v, 7)
					if err != nil {
						return err
					}
					tx.ids = append(tx.ids, u)
				}
				mu.Lock()
				txs = append(txs, tx)
				mu.Unlock()
			}
			return nil
		})
		setClock(control, at.Add(-time.Hour))
		if err := calls.Wait(); err != nil {
			t.Fatal(err)
		}
	}
	byKey := map[[2]int64]*idTx{}
	for _, tx := range txs {
		byKey[[2]int64{int64(tx.worker), int64(tx.seq)}] = tx
	}
	for _, row := range cl.queryRows(t, "SELECT id, worker, seq FROM ids") {
		vs := row.GetValues()
		tx := byKey[[2]int64{vs[1].GetInt64Value(), vs[2].GetInt64Value()}]
		u, err := parseUUID(vs[0], 7)
		if tx == nil || err != nil {
			t.Fatalf("the table ids has the row %v, which no transaction of the test wrote: %v", row, err)
		}
		tx.ids = append(tx.ids, u)
	}
	return txs
}

// generationOrder returns an error when the UUIDs of txs do not grow in the
// order of their generation: in the order of each transaction, and from
// each transaction to each transaction that was sent after it returned.
func generationOrder(txs []*idTx) error {
	for _, tx := range txs {
		if len(tx.ids) != 3 {
			return fmt.Errorf("transaction %d of worker %d has %d UUIDs, want 2 of its SELECT and 1 of its INSERT", tx.seq, tx.worker, len(tx.ids))
		}
		for i := 1; i < len(tx.ids); i++ {
			if !less(tx.ids[i-1], tx.ids[i]) {
				return fmt.Errorf("transaction %d of worker %d generated %s after %s, which is not greater", tx.seq, tx.worker, tx.ids[i], tx.ids[i-1])
			}
		}
	}
	for _, y := range txs {
		for _, x := range txs {
			if x.end <= y.begin && !less(x.ids[len(x.ids)-1], y.ids[0]) {
				return fmt.Errorf("transaction %d of worker %d was sent after transaction %d of worker %d returned, and generated %s, which is not greater than %s", y.seq, y.worker, x.seq, x.worker, y.ids[0], x.ids[len(x.ids)-1])
			}
		}
	}
	return nil
}

// The values of uuidv7() grow in the order of their generation across the
// instance, while concurrent transactions generate them and the clock of the
// operating system goes back.
func TestUUIDv7GrowsInTheOrderOfGenerationWhileTheClockGoesBack(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			if err := generationOrder(generateWhileTheClockGoesBack(t, cl, control)); err != nil {
				t.Fatal(err)
			}
		},
	})
}

// The check of the test of the order of uuidv7() finds a server whose
// UUIDs follow the clock of the operating system back: the defect
// uuidv7_goes_back.
func TestTheCheckOfTheUUIDv7OrderFindsUUIDsThatGoBack(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			control(`{"op":"defect","name":"uuidv7_goes_back","on":true}`)
			cl := newClient(t, s, c.entryPoint)
			if err := generationOrder(generateWhileTheClockGoesBack(t, cl, control)); err == nil {
				t.Fatal("the UUIDs go back with the clock, and the check found no UUID out of the order of generation")
			}
		},
	})
}

// After a restart with the clock of the operating system behind the leader
// stamp, each new value of uuidv7() is greater than each value that a
// committed transaction wrote, and NOW() reads the clock of the operating
// system.
func TestUUIDv7AfterARestartIsGreaterThanEachCommittedValue(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: DiskOnly("a server with --in-memory keeps no committed value across a restart"),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			dir := t.TempDir()
			start := func() (*osmiaServer, *client, func(string)) {
				t.Helper()
				p, ask := startAsked(t, []string{"--listen", listenAnyPort, "--data-dir", dir})
				ask(`{"op":"resume"}`)
				s := awaitServer(t, p)
				return s, newClient(t, s, c.entryPoint), func(req string) { ask(req) }
			}
			s, cl, control := start()
			cl.execDDL(t, sqlStep("CREATE TABLE ids (id UUID, life INT64, at TIMESTAMP, PRIMARY KEY (id))"))
			setClock(control, clockT0)
			for range 3 {
				cl.mustGenerate(t, sqlStep("INSERT INTO ids (id, life, at) VALUES (uuidv7(), 1, NOW()), (uuidv7(), 1, NOW())"))
			}
			stopDiskServer(t, s)

			// The new process reads the clock of the operating system,
			// which is before clockT0.
			_, cl, _ = start()
			cl.mustGenerate(t, sqlStep("INSERT INTO ids (id, life, at) VALUES (uuidv7(), 2, NOW())"))
			var before, after []uuid.UUID
			var latest, restarted time.Time
			for _, row := range cl.queryRows(t, "SELECT id, life, at FROM ids") {
				vs := row.GetValues()
				u := mustUUIDs(t, 7, vs[0])[0]
				at := vs[2].GetTimestampValue().AsTime()
				if vs[1].GetInt64Value() == 1 {
					before = append(before, u)
					if at.After(latest) {
						latest = at
					}
					continue
				}
				after = append(after, u)
				restarted = at
			}
			if len(before) != 6 || len(after) != 1 {
				t.Fatalf("the table has %d rows of the first life and %d of the second, want 6 and 1", len(before), len(after))
			}
			for _, u := range before {
				if !less(u, after[0]) {
					t.Errorf("after the restart, uuidv7() gave %s, which is not greater than %s of a committed transaction before it", after[0], u)
				}
			}
			if !restarted.Before(latest) {
				t.Errorf("after the restart, NOW() is %s, which is not before %s of a committed transaction before it", restarted, latest)
			}
		},
	})
}
