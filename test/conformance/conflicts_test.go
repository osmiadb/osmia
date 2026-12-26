package conformance

import (
	"slices"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"

	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// The tests in this file put two batches in a chosen order with the hold
// point of the test-only build. Batch A takes its snapshot and runs its
// statements, and then waits at the hold point. Batch B runs and commits.
// Then A goes on to its commit.

// faultBatchHold is the disk fault that holds one batch between its reads
// and the check of its conflicts.
const faultBatchHold = "batch_hold"

// startControlledIn starts the test-only osmia binary for the configuration
// cf, as startIn starts the release binary. It returns the server, and the
// function that sends a request on the control connection.
func startControlledIn(t *testing.T, cf configuration, env ...string) (*osmiaServer, func(req string)) {
	t.Helper()
	s, ask := startAskedIn(t, cf, env...)
	return s, func(req string) {
		t.Helper()
		ask(req)
	}
}

// startAskedIn starts the test-only osmia binary as startControlledIn does.
// Its function that sends a request on the control connection also returns
// the response.
func startAskedIn(t *testing.T, cf configuration, env ...string) (*osmiaServer, func(req string) map[string]any) {
	t.Helper()
	recordServerConfig(t, cf)
	args := []string{"--listen", listenAnyPort}
	switch cf {
	case configInMemory:
		args = append(args, "--in-memory")
	case configSingleNode:
		args = append(args, "--data-dir", t.TempDir())
	case configHighAvailability:
		t.Fatalf("startControlledIn has no server for the configuration %q", cf)
	}
	p, ask := startAsked(t, args, env...)
	ask(`{"op":"resume"}`)
	return awaitServer(t, p), ask
}

// heldBatch runs batch a, holds it at the hold point, runs the function
// between, and then lets a go on to its commit. It returns the outcome and
// the response of a. It fails if cl.mode is not sendBatch; scenarios that run
// in both batch and interactive modes must use heldTx instead.
func heldBatch(t *testing.T, cl *client, control func(string), a *osmiav1.ExecuteTxRequest, between func()) (outcome, *osmiav1.ExecuteTxResponse) {
	t.Helper()
	if cl.mode != sendBatch {
		t.Fatalf("heldBatch requires sendBatch, got %q; use heldTx or BatchOnly", cl.mode)
	}
	return heldBatchRun(t, cl, control, a, between, true)
}

func heldBatchRun(t *testing.T, cl *client, control func(string), a *osmiav1.ExecuteTxRequest, between func(), recordOutcome bool) (outcome, *osmiav1.ExecuteTxResponse) {
	t.Helper()
	control(`{"op":"fault","kind":"disk","name":"` + faultBatchHold + `","on":true}`)
	var (
		res *osmiav1.ExecuteTxResponse
		err error
	)
	calls := testworkers.Start(1, func(int) error {
		res, err = cl.rawTx(t.Context(), a)
		return nil
	})
	control(`{"op":"stalled","kind":"disk","name":"` + faultBatchHold + `"}`)
	between()
	control(`{"op":"fault","kind":"disk","name":"` + faultBatchHold + `","on":false}`)
	if werr := calls.Wait(); werr != nil {
		t.Fatalf("the call of batch A: %v", werr)
	}
	if recordOutcome {
		return record(t, "ExecuteTx", res, err), res
	}
	return outcomeOf(t, "ExecuteTx", res, err), res
}

// heldTx runs transaction a in cl.mode, holds it after its statements execute
// and before commit, runs between, and then lets a commit. In sendBatch mode
// it uses faultBatchHold; in sendInteractive mode it opens a genuine
// Transaction stream, sends BeginTx and every SqlStep, runs between while the
// interactive transaction holds its snapshot, and then sends CommitTx.
func heldTx(t *testing.T, cl *client, control func(string), a *osmiav1.ExecuteTxRequest, between func()) (outcome, *osmiav1.ExecuteTxResponse) {
	t.Helper()
	return heldTxRun(t, cl, control, a, between, true)
}

// heldTxUnrecorded is like heldTx without recording the outcome in comparison
// (for cases where batch retry and interactive TX_CONFLICT intentionally differ).
func heldTxUnrecorded(t *testing.T, cl *client, control func(string), a *osmiav1.ExecuteTxRequest, between func()) (outcome, *osmiav1.ExecuteTxResponse) {
	t.Helper()
	return heldTxRun(t, cl, control, a, between, false)
}

func heldTxRun(t *testing.T, cl *client, control func(string), a *osmiav1.ExecuteTxRequest, between func(), recordOutcome bool) (outcome, *osmiav1.ExecuteTxResponse) {
	t.Helper()
	if cl.mode == sendBatch {
		return heldBatchRun(t, cl, control, a, between, recordOutcome)
	}
	if cl.mode != sendInteractive {
		t.Fatalf("heldTx requires sendBatch or sendInteractive, got %q", cl.mode)
	}
	res, err := cl.sendInteractiveHeld(t.Context(), a, between)
	if recordOutcome {
		return record(t, "ExecuteTx", res, err), res
	}
	return outcomeOf(t, "ExecuteTx", res, err), res
}

// txCounts are the values of the metrics of the transactions of the kind
// BATCH_TX.
type txCounts struct {
	commits, conflicts, commitTimes float64
}

// batchTxCounts reads the metrics of the transactions of s from /metrics.
// A metric with no series of BATCH_TX counts 0.
func batchTxCounts(t *testing.T, s *osmiaServer) txCounts {
	t.Helper()
	families := endpointsScrape(t, s)
	var c txCounts
	for _, m := range families["osmia_tx_commits_total"].GetMetric() {
		if endpointsLabels(m)["kind"] == "BATCH_TX" {
			c.commits = m.GetCounter().GetValue()
		}
	}
	for _, m := range families["osmia_tx_conflicts_total"].GetMetric() {
		if endpointsLabels(m)["kind"] == "BATCH_TX" {
			c.conflicts = m.GetCounter().GetValue()
		}
	}
	for _, m := range families["osmia_tx_commit_duration_seconds"].GetMetric() {
		c.commitTimes = float64(m.GetHistogram().GetSampleCount())
	}
	return c
}

// sqlBatch returns the request of a batch of the statements sqls, with no
// parameters.
func sqlBatch(sqls ...string) *osmiav1.ExecuteTxRequest {
	req := &osmiav1.ExecuteTxRequest{}
	for _, s := range sqls {
		req.Steps = append(req.Steps, &osmiav1.SqlStep{Sql: s})
	}
	return req
}

// int64Rows returns the rows of one INT64 value each.
func int64Rows(ids ...int64) []*osmiav1.Row {
	rows := make([]*osmiav1.Row, len(ids))
	for i, id := range ids {
		rows[i] = &osmiav1.Row{Values: []*osmiav1.Value{int64Value(id)}}
	}
	return rows
}

// conflictCase is a batch A, a batch B that commits while A waits at the
// hold point, and what A gives.
type conflictCase struct {
	name string
	a, b *osmiav1.ExecuteTxRequest
	// conflict is true when B wrote into a range that A read.
	conflict bool
	// readOnly is true when A only reads, so its commit has no entry.
	readOnly bool
	// check checks the outcome and the response of A.
	check func(t *testing.T, got outcome, res *osmiav1.ExecuteTxResponse)
}

// wantSelect returns the check of a batch A that commits, whose first
// statement is a SELECT that returns the rows of one INT64 column.
func wantSelect(ids ...int64) func(t *testing.T, got outcome, res *osmiav1.ExecuteTxResponse) {
	return func(t *testing.T, got outcome, res *osmiav1.ExecuteTxResponse) {
		t.Helper()
		if got.code != 0 || len(res.GetResults()) == 0 {
			t.Fatalf("batch A = %v, want its results", got)
		}
		if rows, want := res.GetResults()[0].GetRows().GetRows(), int64Rows(ids...); !slices.Equal(rowSet(t, rows), rowSet(t, want)) {
			t.Errorf("the SELECT of batch A returned the rows %v, want %v", rows, want)
		}
	}
}

// wantCommit is the check of a batch A that commits.
func wantCommit(t *testing.T, got outcome, _ *osmiav1.ExecuteTxResponse) {
	t.Helper()
	if got.code != 0 {
		t.Errorf("batch A = %v, want its results", got)
	}
}

// wantReasonOf returns the check of a batch A that fails with the reason.
func wantReasonOf(code connect.Code, reason string) func(t *testing.T, got outcome, res *osmiav1.ExecuteTxResponse) {
	return func(t *testing.T, got outcome, _ *osmiav1.ExecuteTxResponse) {
		t.Helper()
		if got.code != code || got.reason != reason {
			t.Errorf("batch A = %v, want %s with the reason %s", got, code, reason)
		}
	}
}

// Batch A conflicts when batch B commits between the snapshot and the
// commit of A, and writes into a range that A read: the range that SELECT
// scanned, which is the whole table with no condition, the range that the
// WHERE of UPDATE and DELETE scanned, the primary key that INSERT read as
// absent, and the name that CREATE TABLE read as unused. A condition on the
// primary key narrows the range. The rows that TRUNCATE TABLE removes are a
// write into each range that held them. A write elsewhere is no conflict,
// and a batch that only reads never conflicts. TRUNCATE TABLE reads no
// range: it removes the rows at its commit, also the rows that B wrote. The server runs a batch that conflicts again on the state with
// the commit of B, so A returns the results of that run: a SELECT that
// reads the row of B, or the error that the run meets. The metrics count
// each conflict, each commit, and the time of each commit that wrote.
func TestABatchConflictsWhenALaterCommitWroteIntoARangeThatItRead(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("it holds a batch at a point of the path of a batch, and counts the metrics of BATCH_TX"),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE u (id INT64, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE w (id INT64, n INT64, PRIMARY KEY (id))"),
			)
			cl.batch(t,
				sqlStep("INSERT INTO t (id) VALUES (1)"),
				sqlStep("INSERT INTO w (id, n) VALUES (1, 0)"),
			)
			// wantW returns the check of a batch A that commits with the
			// count count in its first result, after which the table w has
			// the rows rows, each an id and its n.
			wantW := func(count uint64, rows ...[2]int64) func(t *testing.T, got outcome, res *osmiav1.ExecuteTxResponse) {
				return func(t *testing.T, got outcome, res *osmiav1.ExecuteTxResponse) {
					t.Helper()
					if got.code != 0 || res.GetResults()[0].GetMatchedCount() != count {
						t.Fatalf("batch A = %v, want the count %d", got, count)
					}
					want := make([]*osmiav1.Row, len(rows))
					for i, r := range rows {
						want[i] = &osmiav1.Row{Values: []*osmiav1.Value{int64Value(r[0]), int64Value(r[1])}}
					}
					q, qres := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM w"})
					if q.code != 0 || !slices.Equal(rowSet(t, qres.GetRows()), rowSet(t, want)) {
						t.Errorf("w has the rows %v after batch A, want %v", qres.GetRows(), want)
					}
				}
			}
			want := txCounts{commits: 2, commitTimes: 2}
			for _, cc := range []conflictCase{
				{
					name:     "a scan, and an insert into its table",
					a:        sqlBatch("SELECT * FROM t", "INSERT INTO u (id) VALUES (1)"),
					b:        sqlBatch("INSERT INTO t (id) VALUES (2)"),
					conflict: true,
					check:    wantSelect(1, 2),
				},
				{
					name:  "a scan, and an insert into another table",
					a:     sqlBatch("SELECT * FROM t", "INSERT INTO u (id) VALUES (2)"),
					b:     sqlBatch("INSERT INTO u (id) VALUES (3)"),
					check: wantSelect(1, 2),
				},
				{
					name:     "an insert, and an insert of its primary key",
					a:        sqlBatch("INSERT INTO t (id) VALUES (5)"),
					b:        sqlBatch("INSERT INTO t (id) VALUES (5)"),
					conflict: true,
					check:    wantReasonOf(connect.CodeAlreadyExists, "UNIQUE_VIOLATION"),
				},
				{
					name:  "an insert, and an insert of another primary key",
					a:     sqlBatch("INSERT INTO t (id) VALUES (6)"),
					b:     sqlBatch("INSERT INTO t (id) VALUES (7)"),
					check: wantCommit,
				},
				{
					name:     "a create, and a create of its name",
					a:        sqlBatch("CREATE TABLE x (id INT64, PRIMARY KEY (id))"),
					b:        sqlBatch("CREATE TABLE x (k STRING, PRIMARY KEY (k))"),
					conflict: true,
					check:    wantReasonOf(connect.CodeAlreadyExists, "OBJECT_ALREADY_EXISTS"),
				},
				{
					name:  "a create, and an insert",
					a:     sqlBatch("CREATE TABLE y (id INT64, PRIMARY KEY (id))"),
					b:     sqlBatch("INSERT INTO t (id) VALUES (8)"),
					check: wantCommit,
				},
				{
					name:  "a scan narrowed by the primary key, and an insert of another key",
					a:     sqlBatch("SELECT * FROM t WHERE id = 1", "INSERT INTO u (id) VALUES (5)"),
					b:     sqlBatch("INSERT INTO t (id) VALUES (30)"),
					check: wantSelect(1),
				},
				{
					name:     "an update narrowed by the primary key, and an update of its row",
					a:        sqlBatch("UPDATE w SET n = n + 1 WHERE id = 1"),
					b:        sqlBatch("UPDATE w SET n = n + 10 WHERE id = 1"),
					conflict: true,
					check:    wantW(1, [2]int64{1, 11}),
				},
				{
					name:  "an update narrowed by the primary key, and an insert of another key",
					a:     sqlBatch("UPDATE w SET n = n + 1 WHERE id = 1"),
					b:     sqlBatch("INSERT INTO w (id, n) VALUES (2, 0)"),
					check: wantW(1, [2]int64{1, 12}, [2]int64{2, 0}),
				},
				{
					name:     "a delete of a range, and an insert into the range",
					a:        sqlBatch("DELETE FROM w WHERE id >= 2"),
					b:        sqlBatch("INSERT INTO w (id, n) VALUES (11, 0)"),
					conflict: true,
					check:    wantW(2, [2]int64{1, 12}),
				},
				{
					name:  "a delete narrowed by the primary key, and an insert of another key",
					a:     sqlBatch("DELETE FROM w WHERE id = 1"),
					b:     sqlBatch("INSERT INTO w (id, n) VALUES (3, 0)"),
					check: wantW(1, [2]int64{3, 0}),
				},
				{
					name:     "a batch that only reads, and an insert into its table",
					a:        sqlBatch("SELECT * FROM u"),
					b:        sqlBatch("INSERT INTO u (id) VALUES (4)"),
					readOnly: true,
					check:    wantSelect(1, 2, 3, 5),
				},
				{
					name:     "a scan narrowed by the primary key, and a truncate of its table",
					a:        sqlBatch("SELECT * FROM t WHERE id = 1", "INSERT INTO w (id, n) VALUES (20, 0)"),
					b:        sqlBatch("TRUNCATE TABLE t"),
					conflict: true,
					check:    wantSelect(),
				},
				{
					name:  "a scan, and a truncate of another table",
					a:     sqlBatch("SELECT * FROM u", "INSERT INTO w (id, n) VALUES (21, 0)"),
					b:     sqlBatch("TRUNCATE TABLE t"),
					check: wantSelect(1, 2, 3, 4, 5),
				},
				{
					name: "a truncate, and an insert into its table",
					a:    sqlBatch("TRUNCATE TABLE u"),
					b:    sqlBatch("INSERT INTO u (id) VALUES (6)"),
					check: func(t *testing.T, got outcome, res *osmiav1.ExecuteTxResponse) {
						t.Helper()
						wantCommit(t, got, res)
						q, qres := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM u"})
						if q.code != 0 || len(qres.GetRows()) != 0 {
							t.Errorf("u has the rows %v after batch A, want none", qres.GetRows())
						}
					},
				},
			} {
				got, res := heldBatch(t, cl, control, cc.a, func() {
					if got := cl.executeTx(t, cc.b); got.code != 0 {
						t.Fatalf("%s: batch B = %v, want its results", cc.name, got)
					}
				})
				t.Run(cc.name, func(t *testing.T) { cc.check(t, got, res) })
				// B commits, and writes.
				want.commits++
				want.commitTimes++
				if got.code == 0 {
					want.commits++
					if !cc.readOnly {
						want.commitTimes++
					}
				}
				if cc.conflict {
					want.conflicts++
				}
				if got := batchTxCounts(t, s); got != want {
					t.Fatalf("%s: the metrics of BATCH_TX are %+v, want %+v", cc.name, got, want)
				}
			}
		},
	})
}

// A Query runs while a batch waits at the hold point, and does not wait for
// the batch. It reads the last committed state: the state before the
// commit of a batch, and then the state with it.
func TestAQueryDoesNotWaitForABatchAndReadsTheLastCommit(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("it holds a batch at a point of the path of a batch, and counts the metrics of BATCH_TX"),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))
			cl.batch(t, sqlStep("INSERT INTO t (id) VALUES (1)"))
			read := func(what string, ids ...int64) {
				t.Helper()
				got, res := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM t"})
				if want := int64Rows(ids...); got.code != 0 || !slices.Equal(rowSet(t, res.GetRows()), rowSet(t, want)) {
					t.Errorf("Query %s = %v with the rows %v, want the rows %v", what, got, res.GetRows(), want)
				}
			}
			got, _ := heldBatch(t, cl, control, sqlBatch("SELECT * FROM t"), func() {
				read("while a batch waits", 1)
				if got := cl.executeTx(t, sqlBatch("INSERT INTO t (id) VALUES (2)")); got.code != 0 {
					t.Fatalf("batch B = %v, want its results", got)
				}
				read("after the commit of B", 1, 2)
			})
			if got.code != 0 {
				t.Errorf("the batch that waited = %v, want its results", got)
			}
			if counts := batchTxCounts(t, s); counts.conflicts != 0 {
				t.Errorf("the metrics count %v conflicts, want none", counts.conflicts)
			}
		},
	})
}

// A SELECT with LIMIT reads the range of the keys that it scanned: from the
// start of its range up to the last row that it took, or from the end of
// its range in the reverse order of the key, by the primary key and by a
// unique constraint. A commit that writes a key past that row does not
// conflict with the transaction, and a commit that writes a key inside the
// rows that it took does. A scan of several ranges that LIMIT stops in its
// first range reads no other range, and LIMIT 0 reads nothing.
func TestALimitReadsTheRangeUpToTheLastRowThatItTook(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t,
			sqlStep("CREATE TABLE lim (id INT64, k INT64, v INT64, PRIMARY KEY (id), CONSTRAINT lim_k UNIQUE (k))"),
			sqlStep("CREATE TABLE marks (id INT64, PRIMARY KEY (id))"),
		)
		for id := int64(10); id <= 100; id += 10 {
			cl.batch(t, sqlStep("INSERT INTO lim (id, k, v) VALUES ($p1, $p1 + 1000, 0)", int64Value(id)))
		}
		mark := int64(0)
		for _, cc := range []struct {
			name, sql string
			rows      []int64
			// write is the batch that commits while the transaction runs,
			// and undo the batch that takes its row away after the case.
			write, undo string
			conflict    bool
		}{
			{"ORDER BY id LIMIT 5, and an insert past the fifth row", "SELECT id FROM lim ORDER BY id LIMIT 5", []int64{10, 20, 30, 40, 50},
				"INSERT INTO lim (id, k, v) VALUES (55, 1055, 0)", "DELETE FROM lim WHERE id = 55", false},
			{"ORDER BY id LIMIT 5, and an insert among its rows", "SELECT id FROM lim ORDER BY id LIMIT 5", []int64{10, 20, 30, 40, 50},
				"INSERT INTO lim (id, k, v) VALUES (45, 1045, 0)", "DELETE FROM lim WHERE id = 45", true},
			{"ORDER BY id LIMIT 5, and an update of a row past the fifth", "SELECT id FROM lim ORDER BY id LIMIT 5", []int64{10, 20, 30, 40, 50},
				"UPDATE lim SET v = v + 1 WHERE id = 60", "", false},
			{"ORDER BY id LIMIT 5, and an update of its fifth row", "SELECT id FROM lim ORDER BY id LIMIT 5", []int64{10, 20, 30, 40, 50},
				"UPDATE lim SET v = v + 1 WHERE id = 50", "", true},
			{"ORDER BY id DESC LIMIT 5, and an insert past the fifth row", "SELECT id FROM lim ORDER BY id DESC LIMIT 5", []int64{100, 90, 80, 70, 60},
				"INSERT INTO lim (id, k, v) VALUES (55, 1055, 0)", "DELETE FROM lim WHERE id = 55", false},
			{"ORDER BY id DESC LIMIT 5, and an insert among its rows", "SELECT id FROM lim ORDER BY id DESC LIMIT 5", []int64{100, 90, 80, 70, 60},
				"INSERT INTO lim (id, k, v) VALUES (65, 1065, 0)", "DELETE FROM lim WHERE id = 65", true},
			{"WHERE id > 20 LIMIT 5, and an insert past the fifth row", "SELECT id FROM lim WHERE id > 20 LIMIT 5", []int64{30, 40, 50, 60, 70},
				"INSERT INTO lim (id, k, v) VALUES (75, 1075, 0)", "DELETE FROM lim WHERE id = 75", false},
			{"WHERE id > 20 LIMIT 5, and an insert among its rows", "SELECT id FROM lim WHERE id > 20 LIMIT 5", []int64{30, 40, 50, 60, 70},
				"INSERT INTO lim (id, k, v) VALUES (35, 1035, 0)", "DELETE FROM lim WHERE id = 35", true},
			{"WHERE k > 1020 ORDER BY k LIMIT 5, and an insert past the fifth row", "SELECT id FROM lim WHERE k > 1020 ORDER BY k LIMIT 5", []int64{30, 40, 50, 60, 70},
				"INSERT INTO lim (id, k, v) VALUES (1, 1075, 0)", "DELETE FROM lim WHERE id = 1", false},
			{"WHERE k > 1020 ORDER BY k LIMIT 5, and an insert among its rows", "SELECT id FROM lim WHERE k > 1020 ORDER BY k LIMIT 5", []int64{30, 40, 50, 60, 70},
				"INSERT INTO lim (id, k, v) VALUES (1, 1035, 0)", "DELETE FROM lim WHERE id = 1", true},
			{"WHERE k > 1020 ORDER BY k DESC LIMIT 5, and an insert past the fifth row", "SELECT id FROM lim WHERE k > 1020 ORDER BY k DESC LIMIT 5", []int64{100, 90, 80, 70, 60},
				"INSERT INTO lim (id, k, v) VALUES (1, 1055, 0)", "DELETE FROM lim WHERE id = 1", false},
			{"WHERE k > 1020 ORDER BY k DESC LIMIT 5, and an insert among its rows", "SELECT id FROM lim WHERE k > 1020 ORDER BY k DESC LIMIT 5", []int64{100, 90, 80, 70, 60},
				"INSERT INTO lim (id, k, v) VALUES (1, 1065, 0)", "DELETE FROM lim WHERE id = 1", true},
			{"IN (10, 50, 90) ORDER BY id LIMIT 1, and an update of a row of another range", "SELECT id FROM lim WHERE id IN (90, 10, 50) ORDER BY id LIMIT 1", []int64{10},
				"UPDATE lim SET v = v + 1 WHERE id = 50", "", false},
			{"IN (10, 50, 90) ORDER BY id LIMIT 1, and an update of its row", "SELECT id FROM lim WHERE id IN (90, 10, 50) ORDER BY id LIMIT 1", []int64{10},
				"UPDATE lim SET v = v + 1 WHERE id = 10", "", true},
			{"LIMIT 0, and an insert", "SELECT id FROM lim LIMIT 0", nil,
				"INSERT INTO lim (id, k, v) VALUES (5, 1005, 0)", "DELETE FROM lim WHERE id = 5", false},
		} {
			t.Run(cc.name, func(t *testing.T) {
				mark++
				tx := cl.begin(t, &osmiav1.BeginTx{})
				r := tx.run(t, sqlStep(cc.sql))
				if got := rowInt64s(r.GetRows().GetRows(), 0); !slices.Equal(got, cc.rows) {
					t.Fatalf("%s = %v, want %v", cc.sql, got, cc.rows)
				}
				tx.run(t, sqlStep("INSERT INTO marks (id) VALUES ($p1)", int64Value(mark)))
				cl.batch(t, sqlStep(cc.write))
				got := tx.commit(t)
				switch {
				case cc.conflict && (got.code != connect.CodeAborted || got.reason != "TX_CONFLICT"):
					t.Errorf("the commit after %q = %v, want TX_CONFLICT", cc.write, got)
				case !cc.conflict && got.code != 0:
					t.Errorf("the commit after %q = %v, want the commit", cc.write, got)
				}
				if cc.undo != "" {
					cl.batch(t, sqlStep(cc.undo))
				}
			})
		}
	}))
}

// An UPDATE or a DELETE with ORDER BY in the order of the primary key and
// LIMIT reads the range of the keys up to the last row that it took, as a
// SELECT with LIMIT does: a DELETE of the head of a queue does not conflict
// with an insert at its tail, and conflicts with an insert before the row
// that it took. In the reverse order, it reads from the end of the range.
// LIMIT 0 reads nothing.
func TestAnOrderedWriteWithLimitReadsUpToTheLastRowThatItTook(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t,
			sqlStep("CREATE TABLE q (id INT64, v INT64, PRIMARY KEY (id))"),
			sqlStep("CREATE TABLE marks (id INT64, PRIMARY KEY (id))"),
		)
		fill := "INSERT INTO q (id, v) VALUES (10, 0), (20, 0), (30, 0), (40, 0), (50, 0) ON CONFLICT (id) DO UPDATE SET v = 0"
		cl.batch(t, sqlStep(fill))
		mark := int64(0)
		for _, cc := range []struct {
			name, sql string
			rows      []int64
			// write is the batch that commits while the transaction runs.
			write    string
			conflict bool
		}{
			{"DELETE ORDER BY id LIMIT 1, and an insert at the tail", "DELETE FROM q ORDER BY id LIMIT 1 RETURNING id", []int64{10},
				"INSERT INTO q (id, v) VALUES (60, 0)", false},
			{"DELETE ORDER BY id LIMIT 1, and an insert before its row", "DELETE FROM q ORDER BY id LIMIT 1 RETURNING id", []int64{10},
				"INSERT INTO q (id, v) VALUES (5, 0)", true},
			{"DELETE ORDER BY id DESC LIMIT 1, and an insert at the head", "DELETE FROM q ORDER BY id DESC LIMIT 1 RETURNING id", []int64{50},
				"INSERT INTO q (id, v) VALUES (5, 0)", false},
			{"DELETE ORDER BY id DESC LIMIT 1, and an insert after its row", "DELETE FROM q ORDER BY id DESC LIMIT 1 RETURNING id", []int64{50},
				"INSERT INTO q (id, v) VALUES (60, 0)", true},
			{"UPDATE ORDER BY id LIMIT 2, and an update of the third row", "UPDATE q SET v = v + 1 ORDER BY id LIMIT 2 RETURNING id", []int64{10, 20},
				"UPDATE q SET v = 7 WHERE id = 30", false},
			{"UPDATE ORDER BY id LIMIT 2, and an update of its second row", "UPDATE q SET v = v + 1 ORDER BY id LIMIT 2 RETURNING id", []int64{10, 20},
				"UPDATE q SET v = 7 WHERE id = 20", true},
			{"UPDATE WHERE id > 15 ORDER BY id LIMIT 1, and an insert past its row", "UPDATE q SET v = v + 1 WHERE id > 15 ORDER BY id LIMIT 1 RETURNING id", []int64{20},
				"INSERT INTO q (id, v) VALUES (25, 0)", false},
			{"DELETE LIMIT 0, and an insert", "DELETE FROM q ORDER BY id LIMIT 0 RETURNING id", nil,
				"INSERT INTO q (id, v) VALUES (5, 0)", false},
		} {
			t.Run(cc.name, func(t *testing.T) {
				mark++
				tx := cl.begin(t, &osmiav1.BeginTx{})
				r := tx.run(t, sqlStep(cc.sql))
				if got := rowInt64s(r.GetRows().GetRows(), 0); !slices.Equal(got, cc.rows) {
					t.Fatalf("%s = %v, want %v", cc.sql, got, cc.rows)
				}
				tx.run(t, sqlStep("INSERT INTO marks (id) VALUES ($p1)", int64Value(mark)))
				cl.batch(t, sqlStep(cc.write))
				got := tx.commit(t)
				switch {
				case cc.conflict && (got.code != connect.CodeAborted || got.reason != "TX_CONFLICT"):
					t.Errorf("the commit after %q = %v, want TX_CONFLICT", cc.write, got)
				case !cc.conflict && got.code != 0:
					t.Errorf("the commit after %q = %v, want the commit", cc.write, got)
				}
				cl.batch(t, sqlStep("DELETE FROM q WHERE id IN (5, 25, 60)"), sqlStep(fill))
			})
		}
	}))
}
