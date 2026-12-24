package queryprocessor

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/plancache"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// The tests in this file put the steps of two transactions in a chosen
// order: transaction A takes its snapshot and runs its statements, then
// transaction B runs and commits, and then A commits.

// begin returns a transaction on the last committed state, as a batch that
// runs at the same time as the others takes it. The test closes it at its
// end, when nothing closed it before.
func begin(t testing.TB, l *Processor) *txn.Tx {
	t.Helper()
	s, err := l.snapshot(t.Context(), mustReadLSN(t, l.journal), false)
	if err != nil {
		t.Fatal(err)
	}
	tx := l.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
	t.Cleanup(func() {
		if err := tx.Close(); err != nil {
			t.Error(err)
		}
	})
	return tx
}

// parseSteps parses the statements of steps for ExecuteTx, or for
// ExecuteCatalogTx when the first one is a statement that ExecuteCatalogTx
// sends, as executeTx sends them.
func parseSteps(t testing.TB, steps []Step) []*syntax.Parsed {
	t.Helper()
	rpc := statements.RpcExecuteTx
	if len(steps) > 0 {
		if p, err := syntax.Parse(steps[0].SQL); err == nil && p.Statement.Kind().Class().Sends(statements.RpcExecuteCatalogTx) {
			rpc = statements.RpcExecuteCatalogTx
		}
	}
	parsed := make([]*syntax.Parsed, len(steps))
	for i, s := range steps {
		p, err := parse(s.SQL, rpc, tenant.Key{}, s.Params, false)
		if err != nil {
			t.Fatalf("parse %q: %v", s.SQL, err)
		}
		parsed[i] = p
	}
	return parsed
}

// runIn runs the steps in tx, and fails the test on an error. Then it
// checks that the account of tx counts the content of its writes and of its
// record of the reads.
func runIn(t testing.TB, tx *txn.Tx, steps ...Step) []exec.Result {
	t.Helper()
	res, err := run(t.Context(), authorizer{}, nil, tx, &batchRun{plans: &plancache.Cache{}, parsed: parseSteps(t, steps), steps: steps, auth: DataBatch(internalcap.MintLoopbackDataTx())}, nil, nil, firstStepAuth{}, false)
	if err != nil {
		t.Fatalf("run %v: %v", steps, err)
	}
	if err := tx.Recount(); err != nil {
		t.Errorf("after %v: %v", steps, err)
	}
	return res
}

// tableOf returns the definition of the table name of the namespace public
// in the last committed state.
func tableOf(t *testing.T, l *Processor, name string) *catalog.Table {
	t.Helper()
	tx := begin(t, l)
	value, found, err := tx.Lookup(catalog.NameKey(catalog.PublicID, name))
	if err != nil || !found {
		t.Fatalf("the name %s: found %t, %v", name, found, err)
	}
	target, err := catalog.DecodeNameTarget(value)
	if err != nil {
		t.Fatal(err)
	}
	value, found, err = tx.Lookup(catalog.DescriptorKey(target.ID))
	if err != nil || !found {
		t.Fatalf("the descriptor of %s: found %t, %v", name, found, err)
	}
	d, err := catalog.DecodeDescriptor(target.ID, value)
	if err != nil {
		t.Fatal(err)
	}
	return d.(*catalog.Table)
}

// rowKey returns the key of the row of the table tab with the primary key
// id.
func rowKey(t *testing.T, tab *catalog.Table, id int64) []byte {
	t.Helper()
	key, err := codec.Table{TableRef: catalog.TableRef{Def: tab}}.RowKey(row(i64(id)))
	if err != nil {
		t.Fatal(err)
	}
	return key
}

// TestTheRecordKeepsEachReadWithItsStatementAndObject checks the reads that
// a transaction records: the keys and the ranges that each statement reads
// through Get and Scan, each with the index of the statement, the kind of
// its keys, and the ID of its object. A definition that a statement only
// uses is not in the record.
func TestTheRecordKeepsEachReadWithItsStatementAndObject(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	create := begin(t, l)
	runIn(t, create, step("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))
	nameKey := catalog.NameKey(catalog.PublicID, "t")
	if got := create.Reads(); len(got) != 1 || got[0].Step != 0 || got[0].Kind != keys.Name || got[0].Object != catalog.PublicID || !bytes.Equal(got[0].Lower, nameKey) || !bytes.Equal(got[0].Upper, append(bytes.Clone(nameKey), 0)) {
		t.Errorf("the reads of CREATE TABLE are %+v, want the read of the name key %x alone", got, nameKey)
	}
	if n := len(create.Writes()); n != 2 {
		t.Errorf("CREATE TABLE wrote %d keys, want 2: the descriptor and the name", n)
	}
	if err := commitTx(t.Context(), l, create, l.adj.Commit); err != nil {
		t.Fatal(err)
	}

	tab := tableOf(t, l, "t")
	tx := begin(t, l)
	runIn(t, tx, step("SELECT * FROM t"), step("INSERT INTO t (id) VALUES (7)"))
	span := catalog.RowSpan(tab.ID)
	key := rowKey(t, tab, 7)
	got := tx.Reads()
	if len(got) != 2 {
		t.Fatalf("the reads of SELECT and INSERT are %+v, want two", got)
	}
	for i, c := range []struct {
		step         int
		lower, upper []byte
	}{
		{0, span.Start, span.End},
		{1, key, append(bytes.Clone(key), 0)},
	} {
		r := got[i]
		if r.Step != c.step || r.Kind != keys.TableRow || r.Object != tab.ID || !bytes.Equal(r.Lower, c.lower) || !bytes.Equal(r.Upper, c.upper) {
			t.Errorf("the read %d is %+v, want the statement %d, the rows of the table %d, and the range %x to %x", i, r, c.step, tab.ID, c.lower, c.upper)
		}
	}
}

// TestAConflictNeedsAWriteIntoARangeThatTheTransactionRead runs each
// transaction A of the cases, commits a transaction B, and then commits A.
// A conflicts when B wrote into a range that A read: the range that SELECT,
// UPDATE, or DELETE scanned, narrowed by a condition on the primary key, the
// key that INSERT read as absent, and the name that CREATE TABLE read as
// unused. The rows that TRUNCATE TABLE removes are such a write. TRUNCATE
// TABLE reads nothing, so it does not conflict with a later write into its
// table. A that only reads never conflicts.
func TestAConflictNeedsAWriteIntoARangeThatTheTransactionRead(t *testing.T) {
	for _, c := range []struct {
		name     string
		a, b     []Step
		conflict bool
	}{
		{"a scan, and an insert into its table", []Step{step("SELECT * FROM t"), step("INSERT INTO u (id) VALUES (1)")}, []Step{step("INSERT INTO t (id, name) VALUES (2, 'b')")}, true},
		{"a scan, and an insert into another table", []Step{step("SELECT * FROM t"), step("INSERT INTO u (id) VALUES (1)")}, []Step{step("INSERT INTO u (id) VALUES (2)")}, false},
		{"an insert, and an insert of its key", []Step{step("INSERT INTO t (id, name) VALUES (5, 'a')")}, []Step{step("INSERT INTO t (id, name) VALUES (5, 'b')")}, true},
		{"an insert, and an insert of another key", []Step{step("INSERT INTO t (id, name) VALUES (5, 'a')")}, []Step{step("INSERT INTO t (id, name) VALUES (6, 'b')")}, false},
		{"a create, and a create of its name", []Step{step("CREATE TABLE x (id INT64, PRIMARY KEY (id))")}, []Step{step("CREATE TABLE x (k STRING, PRIMARY KEY (k))")}, true},
		{"a create, and an insert", []Step{step("CREATE TABLE x (id INT64, PRIMARY KEY (id))")}, []Step{step("INSERT INTO t (id, name) VALUES (2, 'b')")}, false},
		{"a scan by the primary key, and an insert of another key", []Step{step("SELECT * FROM t WHERE id = 1"), step("INSERT INTO u (id) VALUES (1)")}, []Step{step("INSERT INTO t (id, name) VALUES (2, 'b')")}, false},
		{"an update by the primary key, and an update of its row", []Step{step("UPDATE t SET name = 'x' WHERE id = 1")}, []Step{step("UPDATE t SET name = 'y' WHERE id = 1")}, true},
		{"an update by the primary key, and an insert of another key", []Step{step("UPDATE t SET name = 'x' WHERE id = 1")}, []Step{step("INSERT INTO t (id, name) VALUES (2, 'b')")}, false},
		{"a delete of a range, and an insert into the range", []Step{step("DELETE FROM t WHERE id >= 1")}, []Step{step("INSERT INTO t (id, name) VALUES (2, 'b')")}, true},
		{"a delete by the primary key, and an insert of another key", []Step{step("DELETE FROM t WHERE id = 1")}, []Step{step("INSERT INTO t (id, name) VALUES (2, 'b')")}, false},
		{"only reads, and an insert into its table", []Step{step("SELECT * FROM t")}, []Step{step("INSERT INTO t (id, name) VALUES (2, 'b')")}, false},
		{"a scan by the primary key, and a truncate of its table", []Step{step("SELECT * FROM t WHERE id = 1"), step("INSERT INTO u (id) VALUES (1)")}, []Step{step("TRUNCATE TABLE t")}, true},
		{"a scan, and a truncate of another table", []Step{step("SELECT * FROM t"), step("INSERT INTO t (id, name) VALUES (3, 'c')")}, []Step{step("TRUNCATE TABLE u")}, false},
		{"a truncate, and an insert into its table", []Step{step("TRUNCATE TABLE t")}, []Step{step("INSERT INTO t (id, name) VALUES (2, 'b')")}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			l := newEnv(t, true).start(t, &fixedClock{t0})
			batch(t, l, step("CREATE TABLE t (id INT64, name STRING, PRIMARY KEY (id))"), step("CREATE TABLE u (id INT64, PRIMARY KEY (id))"))
			batch(t, l, step("INSERT INTO t (id, name) VALUES (1, 'a')"))
			a := begin(t, l)
			runIn(t, a, c.a...)
			batch(t, l, c.b...)
			err := commitTx(t.Context(), l, a, l.adj.Commit)
			switch {
			case c.conflict && !errors.Is(err, errConflict):
				t.Errorf("the commit of A = %v, want a conflict", err)
			case !c.conflict && err != nil:
				t.Errorf("the commit of A = %v, want nil", err)
			}
			if n := l.Snapshots().Len(); n != 0 {
				t.Errorf("%d snapshots live after the commit of A, want 0", n)
			}
		})
	}
}

// TestAConflictingBatchRunsAgainAlone commits a transaction between the
// snapshot and the commit of a batch that conflicts. The batch then runs
// again alone, on the state with the commit, and commits.
func TestAConflictingBatchRunsAgainAlone(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, l, step(createT), step("CREATE TABLE u (id INT64, PRIMARY KEY (id))"))
	batch(t, l, step("INSERT INTO t (id, name, ok) VALUES (1, 'a', NULL)"))
	steps := []Step{step("SELECT * FROM t"), step("INSERT INTO u (id) VALUES (1)")}
	a := begin(t, l)
	if res := runIn(t, a, steps...); len(res[0].Rows) != 1 {
		t.Fatalf("the first run of A read %d rows, want 1", len(res[0].Rows))
	}
	batch(t, l, step("INSERT INTO t (id, name, ok) VALUES (2, 'b', NULL)"))
	if err := commitTx(t.Context(), l, a, l.adj.Commit); !errors.Is(err, errConflict) {
		t.Fatalf("the commit of A = %v, want a conflict", err)
	}
	res, err := l.runAloneBatch(t.Context(), &batchRun{plans: &plancache.Cache{}, req: newRequest(t.Context(), tenant.Key{}), parsed: parseSteps(t, steps), steps: steps, auth: DataBatch(internalcap.MintLoopbackDataTx())})
	if err != nil {
		t.Fatalf("the run of A alone: %v", err)
	}
	checkRows(t, "the SELECT of the run alone", res[0], [][]types.Value{
		{i64(1), str("a"), types.Null()},
		{i64(2), str("b"), types.Null()},
	})
	if got := query(t, l, "SELECT * FROM u"); len(got.Rows) != 1 {
		t.Errorf("u has %d rows after the run alone, want 1", len(got.Rows))
	}
}

// TestTwoTransactionsThatCreateTablesDoNotGiveOneIDTwice creates two tables
// of different names at the same time. Neither reads the counter of the
// object IDs, so both commit without a conflict, with different IDs. The
// counter holds the highest ID after both commits, also when the table with
// the lower ID commits last, and the next table gets an ID above it.
func TestTwoTransactionsThatCreateTablesDoNotGiveOneIDTwice(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	a := begin(t, l)
	runIn(t, a, step("CREATE TABLE y (id INT64, PRIMARY KEY (id))"))
	batch(t, l, step("CREATE TABLE x (id INT64, PRIMARY KEY (id))"))
	if err := commitTx(t.Context(), l, a, l.adj.Commit); err != nil {
		t.Fatalf("the commit of A = %v, want no conflict", err)
	}
	x, y := tableOf(t, l, "x").ID, tableOf(t, l, "y").ID
	if x == y {
		t.Fatalf("the tables x and y have one ID %d", x)
	}
	if got := highestID(t, lastState(t, e)); got != max(x, y) {
		t.Errorf("the counter of the object IDs holds %d after both commits, want %d", got, max(x, y))
	}
	batch(t, l, step("CREATE TABLE z (id INT64, PRIMARY KEY (id))"))
	if z := tableOf(t, l, "z").ID; z <= max(x, y) {
		t.Errorf("the next table has the ID %d, want more than %d", z, max(x, y))
	}
}

// TestAPreconditionIsCheckedOnTheSnapshotAndItsReadsJoinTheConflicts checks
// a precondition of transaction A on its snapshot. A transaction B that
// writes the key of the check after the snapshot makes A conflict, whether
// the check held or not. Without such a write, A fails with OBJECT_NOT_FOUND
// when the check does not hold.
func TestAPreconditionIsCheckedOnTheSnapshotAndItsReadsJoinTheConflicts(t *testing.T) {
	for _, c := range []struct {
		name   string
		exists bool
		bWrite bool
		err    error
		reason opt.Val[reasons.Error]
	}{
		{"holds, and no write", true, false, nil, opt.None[reasons.Error]()},
		{"does not hold, and no write", false, false, nil, opt.Some(reasons.ObjectNotFound)},
		{"holds, and a write of its key", true, true, errConflict, opt.None[reasons.Error]()},
		{"does not hold, and a write of its key", false, true, errConflict, opt.None[reasons.Error]()},
	} {
		t.Run(c.name, func(t *testing.T) {
			l := newEnv(t, true).start(t, &fixedClock{t0})
			target := catalog.ObjectID(999999)
			if c.exists {
				batch(t, l, step("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))
				target = tableOf(t, l, "t").ID
			}
			key := catalog.DescriptorKey(target)
			a := begin(t, l)
			a.Require(txn.ObjectExists(target, target, catalog.KindTable, dberr.IdentOf(catalog.KindTable)))
			if err := a.Put(catalog.NameKey(catalog.PublicID, "other"), []byte("a")); err != nil {
				t.Fatal(err)
			}
			b := begin(t, l)
			if c.bWrite {
				if err := b.Put(key, []byte("b")); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := b.Put(catalog.NameKey(catalog.PublicID, "elsewhere"), []byte("b")); err != nil {
					t.Fatal(err)
				}
			}
			if err := commitTx(t.Context(), l, b, l.adj.Commit); err != nil {
				t.Fatal(err)
			}
			err := commitTx(t.Context(), l, a, l.adj.Commit)
			if r, hasReason := c.reason.Get(); hasReason {
				wantReason(t, "the commit of A", err, r)
			} else if !errors.Is(err, c.err) || (c.err == nil) != (err == nil) {
				t.Errorf("the commit of A = %v, want %v", err, c.err)
			}
		})
	}
}

// TestTheCommitOfAFailedTransactionAppendsNothing commits a transaction
// whose writes went over their limit. The commit fails with TX_TOO_LARGE,
// and appends no entry.
func TestTheCommitOfAFailedTransactionAppendsNothing(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	before := e.log.CommittedLSN()
	tx := begin(t, l)
	wantReason(t, "the put of writes over the limit", tx.Put(catalog.NameKey(catalog.PublicID, "big"), make([]byte, 64<<20)), reasons.TxTooLarge)
	wantReason(t, "the commit of writes over the limit", commitTx(t.Context(), l, tx, l.adj.Commit), reasons.TxTooLarge)
	if after := e.log.CommittedLSN(); after != before {
		t.Errorf("the failed commit appended the entries up to LSN %d after LSN %d, want none", after, before)
	}
	if n := l.Snapshots().Len(); n != 0 {
		t.Errorf("%d snapshots live after the failed commit, want 0", n)
	}
}

// A transaction that wrote rows of a table, while another transaction
// created a table after its snapshot, gets BuildAgain at its commit: the
// catalog changed. It builds its writes again from its rows with the new
// catalog, sends them, does not read again, and commits. The definition of
// t did not change, so the writes built again are the same bytes. A
// transaction that also read the name of the new table conflicts instead,
// before the check of the catalog.
func TestACommitAfterAChangeOfTheCatalogIsBuiltAgain(t *testing.T) {
	for _, c := range []struct {
		name  string
		steps []Step
		// conflict is true when the commit conflicts.
		conflict bool
	}{
		{"a write of rows", []Step{step("INSERT INTO t (id, name, ok) VALUES (2, 'b', NULL)")}, false},
		{"a create of a table and a read of the name", []Step{step("CREATE TABLE v (id INT64, PRIMARY KEY (id))"), step("DROP TABLE IF EXISTS u")}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			l := newEnv(t, true).start(t, &fixedClock{t0})
			batch(t, l, step(createT))
			batch(t, l, step("INSERT INTO t (id, name, ok) VALUES (1, 'a', NULL)"))
			a := begin(t, l)
			runIn(t, a, c.steps...)
			batch(t, l, step("CREATE TABLE u (id INT64, PRIMARY KEY (id))"))
			catalogAt := mustReadLSN(t, l.journal)
			var answers []commitrequest.Answer
			var catalogs []logentry.LSN
			var mutations [][]logentry.Mutation
			send := func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
				ans, err := l.adj.Commit(ctx, req)
				answers = append(answers, ans)
				catalogs = append(catalogs, logentry.LSN(req.BaseCatalogVersion))
				mutations = append(mutations, req.Mutations)
				return ans, err
			}
			err := commitTx(t.Context(), l, a, send)
			if c.conflict {
				if !errors.Is(err, errConflict) || len(answers) != 1 {
					t.Fatalf("the commit of A = %v after %d requests, want a conflict after one", err, len(answers))
				}
				return
			}
			if err != nil {
				t.Fatalf("the commit of A = %v, want nil", err)
			}
			if len(answers) != 2 || answers[0].Kind != commitrequest.BuildAgain || answers[0].Catalog != catalogAt || answers[1].Kind != commitrequest.Committed || catalogs[1] != catalogAt {
				t.Errorf("the requests of A were built with the catalogs %v, and got %+v; want BuildAgain with the catalog at LSN %d, and then Committed", catalogs, answers, catalogAt)
			}
			if len(mutations) == 2 && !reflect.DeepEqual(mutations[0], mutations[1]) {
				t.Errorf("the mutations built again = %v, want the first ones %v", mutations[1], mutations[0])
			}
			checkRows(t, "t after A", query(t, l, "SELECT * FROM t"), [][]types.Value{
				{i64(1), str("a"), types.Null()},
				{i64(2), str("b"), types.Null()},
			})
		})
	}
}

// A query reads with a reader alone: a snapshot from the State Machine at
// the LSN that the Journal committed. It takes no part of the Adjudicator.
func TestAQueryRunsWithoutTheAdjudicator(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step(createT))
	batch(t, l, step("INSERT INTO t (id, name, ok) VALUES (1, 'a', NULL)"))
	r := newReader(e.log, stateViews{e.machine.Views()}, (&fixedClock{t0}).Now, nil)
	parsed, err := parse("SELECT * FROM t", statements.RpcQuery, tenant.Key{}, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	res := &queryRows{Result: exec.Result{Rows: [][]types.Value{}}}
	if _, err := r.queryPage(t.Context(), newRequest(t.Context(), tenant.Key{}), parsed, nil, exec.PageRequest{}, internalcap.MintLoopbackQuery(), authorizer{}, res); err != nil {
		t.Fatalf("the query of the reader: %v", err)
	}
	res.MatchedCount = opt.Some(uint64(len(res.Rows)))
	checkRows(t, "the query of the reader", res.Result, [][]types.Value{{i64(1), str("a"), types.Null()}})
	if n := r.snapshots.Len(); n != 0 {
		t.Errorf("%d snapshots live after the query, want 0", n)
	}
}

// ddlSyncedAsNode runs the catalog statements steps on the Meta Shard of e,
// and commits the entry on each other shard as the catalog syncer of a node
// does: the put of a definition is no write that decides a conflict, so a
// transaction that used the definition builds its writes again.
func ddlSyncedAsNode(t *testing.T, e *multiEnv, steps ...Step) {
	t.Helper()
	if _, err := executeTx(e.query, t.Context(), tenant.Key{}, steps, nil, nil); err != nil {
		t.Fatalf("meta ExecuteTx DDL: %v", err)
	}
	meta := e.router.meta
	lsn := logentry.LSN(len(meta.log.entries))
	<-meta.machine.Views().Wait(lsn)
	ent, err := logentry.DecodeEntry(lsn, meta.log.entries[lsn-1])
	if err != nil {
		t.Fatal(err)
	}
	var writes []commitrequest.Range
	for _, m := range ent.Mutations {
		switch m := m.(type) {
		case logentry.TablePut:
			if id, err := catalog.DecodeDescriptorKey(m.Key); err == nil {
				if _, err := catalog.DecodeDescriptor(id, m.Value); err == nil {
					continue
				}
			}
			writes = append(writes, commitrequest.Point(m.Key))
		case logentry.TableDelete:
			writes = append(writes, commitrequest.Point(m.Key))
		case logentry.TableDeleteRange:
			writes = append(writes, commitrequest.Range{Lower: m.Lower, Upper: m.Upper})
		}
	}
	for _, s := range e.shards[1:] {
		<-s.machine.Views().Wait(s.log.CommittedLSN())
		ans, err := s.adj.Commit(t.Context(), commitrequest.Request{
			Snapshot:           s.log.CommittedLSN(),
			Writes:             writes,
			Mutations:          ent.Mutations,
			BaseCatalogVersion: ids.CatalogVersion(s.machine.CatalogVersion()),
			CatalogChange:      opt.Some(commitrequest.CatalogChange{Target: opt.Some(ids.CatalogVersion(lsn))}),
		})
		if err != nil || ans.Kind != commitrequest.Committed {
			t.Fatalf("shard %s sync DDL %d = (%+v, %v)", s.id, lsn, ans, err)
		}
		<-s.machine.Views().Wait(ans.LSN)
		s.adj.Release(ans.Ticket)
	}
}

// A default LINK puts no rule on the rows of the table that it points to, so
// a link that a concurrent catalog transaction adds to the global table p
// does not conflict with a transaction that deleted or truncated rows of p
// at an earlier snapshot: its commit builds its writes again. An ENFORCED
// link is a rule that the commit checks only with a read, so the same commit
// conflicts on the definition of p.
func TestANewDefaultLinkDoesNotConflictWithTheRemovalOfTheRowsOfItsTarget(t *testing.T) {
	links := []struct {
		sql      string
		enforced bool
	}{
		{"ALTER TABLE c ADD LINK parent (pid) TO p", false},
		{"CREATE TABLE c2 (id INT64, pid INT64, PRIMARY KEY (id), LINK parent (pid) TO p)", false},
		{"CREATE TABLE c2 (id INT64, pid INT64, PRIMARY KEY (id), INDEX (pid), LINK parent (pid) TO p ENFORCED)", true},
	}
	for _, removal := range []string{"DELETE FROM p WHERE id = 1", "TRUNCATE TABLE p"} {
		for _, link := range links {
			t.Run(removal+" and "+link.sql, func(t *testing.T) {
				e := newMultiEnv(t)
				e.ddl(step("CREATE TABLE p (id INT64, x INT64, PRIMARY KEY (id))"), step("CREATE TABLE c (id INT64, pid INT64, PRIMARY KEY (id))"))
				e.execShared(step("INSERT INTO p (id, x) VALUES (1, 0)"), step("INSERT INTO c (id, pid) VALUES (1, 1)"))
				global := e.router.global.proc
				a := begin(t, global)
				runIn(t, a, step(removal))
				ddlSyncedAsNode(t, e, step(link.sql))
				err := commitTx(t.Context(), global, a, global.adj.Commit)
				if link.enforced {
					c, ok := errors.AsType[conflictError](err)
					if !ok || !c.read.Named || c.read.Name.Object != "p" || !c.read.Name.Definition {
						t.Fatalf("the commit of A after the new ENFORCED link = %v, want a conflict on the definition of p", err)
					}
					return
				}
				if err != nil {
					t.Fatalf("the commit of A after the new default link = %v, want nil", err)
				}
				if got := query(t, global, "SELECT id FROM p"); len(got.Rows) != 0 {
					t.Errorf("p after A has the rows %v, want none", got.Rows)
				}
			})
		}
	}
}

func TestScheduledEventsConflictMetadataReportsAliasPath(t *testing.T) {
	l := newEnv(t, true).start(t, &fixedClock{t0})
	batch(t, l, step("CREATE TABLE t (id INT64, PRIMARY KEY (id))"), step("CREATE STREAM ev (body STRING)"))
	tx := begin(t, l)
	runIn(t, tx, step("SELECT s._seq FROM scheduled_events(ev) AS s"))
	runIn(t, tx, step("INSERT INTO t (id) VALUES (1)"))
	batch(t, l, step("EMIT INTO ev (body) VALUES ('x') VISIBLE AFTER INTERVAL '1 minute'"))
	err := commitTx(t.Context(), l, tx, l.adj.Commit)
	ce, ok := errors.AsType[conflictError](err)
	if !ok {
		t.Fatalf("commit = %v, want conflictError", err)
	}
	de := dberr.NewMsg(reasons.TxConflict, dberr.Sprintf("conflict"), conflictFields(ce.read, nil)...)
	if got, ok := de.Value(reasons.MetadataPath); !ok || got != "s" {
		t.Fatalf("TX_CONFLICT metadata path = (%q, %t), want (\"s\", true)", got, ok)
	}
}
