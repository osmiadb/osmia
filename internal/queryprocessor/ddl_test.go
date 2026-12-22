package queryprocessor

import (
	"bytes"
	"errors"
	"reflect"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	internalv1 "github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/plancache"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// startLeader starts a leader on e.
func startLeader(t *testing.T, e *env) *Processor {
	t.Helper()
	l, err := startOn(t.Context(), e.log, e.machine.Views(), &fixedClock{t0}, nil)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	return l
}

// lastState returns a view of the state after the last committed entry. The
// test closes it at its end.
func lastState(t *testing.T, e *env) *statemachine.View {
	t.Helper()
	v, err := e.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := v.Close(); err != nil {
			t.Errorf("close the view: %v", err)
		}
	})
	return v
}

// definitionIn returns the definition of the table name of the namespace
// public in state.
func definitionIn(t *testing.T, state kv.Reader, name string) *catalog.Table {
	t.Helper()
	value, found, err := state.Get(catalog.NameKey(catalog.PublicID, name))
	if err != nil || !found {
		t.Fatalf("the name key of the table %s: found %v, error %v", name, found, err)
	}
	target, err := catalog.DecodeNameTarget(value)
	if err != nil {
		t.Fatal(err)
	}
	value, found, err = state.Get(catalog.DescriptorKey(target.ID))
	if err != nil || !found {
		t.Fatalf("the descriptor of the table %s: found %v, error %v", name, found, err)
	}
	d, err := catalog.DecodeDescriptor(target.ID, value)
	if err != nil {
		t.Fatal(err)
	}
	return d.(*catalog.Table)
}

// highestID returns the highest object ID that the instance gave, from
// state.
func highestID(t *testing.T, state kv.Reader) catalog.ObjectID {
	t.Helper()
	value, found, err := state.Get(catalog.IDCounterKey())
	if err != nil || !found {
		t.Fatalf("the id_counter key: found %v, error %v", found, err)
	}
	id, err := catalog.DecodeIDCounter(value)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// lastEntry returns the last entry that the leaders of e appended.
func lastEntry(t *testing.T, e *env) logentry.Entry {
	t.Helper()
	n := len(e.log.entries)
	entry, err := logentry.DecodeEntry(logentry.LSN(n), e.log.entries[n-1])
	if err != nil {
		t.Fatal(err)
	}
	return entry
}

// keysIn returns the keys of state from lower up to upper.
func keysIn(t *testing.T, state kv.Reader, lower, upper []byte) []string {
	t.Helper()
	var got []string
	err := state.Scan(lower, upper, func(key, _ []byte) error {
		got = append(got, string(key))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// The entry of DROP TABLE deletes the ranges of every key of the table: its
// rows, its index entries, its unique entries, and its counters. It also
// deletes the name and the definition. After the State Machine applied the
// entry, the state has no key of the table.
func TestTheEntryOfADropDeletesTheRangesOfTheTable(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	batch(t, l, step(createT))
	batch(t, l, step("INSERT INTO t (id, name, ok) VALUES (1, 'a', NULL), (2, 'b', TRUE)"))
	id := definitionIn(t, lastState(t, e), "t").ID
	if got := keysIn(t, lastState(t, e), catalog.RowSpan(id).Start, catalog.RowSpan(id).End); len(got) != 2 {
		t.Fatalf("the table has %d rows before the drop, want 2", len(got))
	}
	batch(t, l, step("DROP TABLE t"))

	var want []logentry.Mutation
	for _, s := range catalog.TableSpans(id) {
		want = append(want, logentry.TableDeleteRange{Lower: s.Start, Upper: s.End})
	}
	want = append(want, logentry.TableDelete{Key: catalog.DescriptorKey(id)}, logentry.TableDelete{Key: catalog.NameKey(catalog.PublicID, "t")})
	if got := lastEntry(t, e).Mutations; !reflect.DeepEqual(got, want) {
		t.Errorf("the entry of DROP TABLE has the mutations %v, want %v", got, want)
	}
	state := lastState(t, e)
	for _, s := range catalog.TableSpans(id) {
		if got := keysIn(t, state, s.Start, s.End); len(got) != 0 {
			t.Errorf("the range [%x, %x) of the dropped table has the keys %x after the drop", s.Start, s.End, got)
		}
	}
	for _, key := range [][]byte{catalog.DescriptorKey(id), catalog.NameKey(catalog.PublicID, "t")} {
		if _, found, err := state.Get(key); err != nil || found {
			t.Errorf("the key %x of the dropped table: found %v, error %v; want no key", key, found, err)
		}
	}
}

// The entry of TRUNCATE TABLE deletes the ranges of the rows, the index
// entries, the unique entries, and the row ID map of the table, and keeps
// the counters of its AUTO_INCREMENT columns and of its row IDs, and its
// definition. A row that the same batch writes after the TRUNCATE stays, and
// takes the row ID after those of the rows before the TRUNCATE.
func TestTheEntryOfATruncateDeletesTheRowsAndKeepsTheCounters(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	batch(t, l, step(createT))
	batch(t, l, step("INSERT INTO t (id, name, ok) VALUES (1, 'a', NULL), (2, 'b', TRUE)"))
	tbl := definitionIn(t, lastState(t, e), "t")
	batch(t, l, step("TRUNCATE TABLE t"), step("INSERT INTO t (id, name, ok) VALUES (3, 'c', NULL)"))

	spans := catalog.TableSpans(tbl.ID)
	key, value, err := codec.Table{TableRef: catalog.TableRef{Def: tbl}}.EncodeRow(row(i64(3), str("c"), types.Null()))
	if err != nil {
		t.Fatal(err)
	}
	value = codec.PrependRowID(value, 3)
	_, _, pk, err := tablekey.DecodeTableRowPrefix(key, tbl.TenantTypeID())
	if err != nil {
		t.Fatal(err)
	}
	mapKey, err := tablekey.RowIdMapKey(tbl.ID, keyspace.NoTenant(), 3)
	if err != nil {
		t.Fatal(err)
	}
	counterKey, err := tablekey.RowIdCounterKey(tbl.ID, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	counter, err := proto.Marshal(&internalv1.RowIdCounter{HighestRowId: 3})
	if err != nil {
		t.Fatal(err)
	}
	var want []logentry.Mutation
	for _, s := range spans[:4] {
		want = append(want, logentry.TableDeleteRange{Lower: s.Start, Upper: s.End})
	}
	want = append(want, logentry.TablePut{Key: key, Value: value}, logentry.TablePut{Key: mapKey, Value: pk}, logentry.TablePut{Key: counterKey, Value: counter})
	if got := lastEntry(t, e).Mutations; !reflect.DeepEqual(got, want) {
		t.Errorf("the entry of TRUNCATE TABLE and INSERT has the mutations %v, want %v", got, want)
	}
	state := lastState(t, e)
	if got := keysIn(t, state, spans[0].Start, spans[0].End); !reflect.DeepEqual(got, []string{string(key)}) {
		t.Errorf("the table has the rows %x after the batch, want only the row 3", got)
	}
	if got := definitionIn(t, state, "t"); got.ID != tbl.ID {
		t.Errorf("the table t has the ID %d after TRUNCATE TABLE, want %d", got.ID, tbl.ID)
	}
}

// A batch that creates a table, writes rows of it, and drops it writes no
// row in its entry: the delete of the ranges removes the earlier writes of
// the batch. The ID of the table is not given again.
func TestABatchThatDropsItsNewTableWritesNoRow(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	before := highestID(t, lastState(t, e))
	batch(t, l, step(createT), step("DROP TABLE t"))
	id := before + 1
	rows := catalog.RowSpan(id)
	for _, eff := range lastEntry(t, e).Mutations {
		if p, ok := eff.(logentry.TablePut); ok && rows.Contains(p.Key) {
			t.Errorf("the entry writes the row %x of the dropped table", p.Key)
		}
	}
	state := lastState(t, e)
	if got := keysIn(t, state, rows.Start, rows.End); len(got) != 0 {
		t.Errorf("the dropped table has the rows %x", got)
	}
	if got := highestID(t, state); got != id {
		t.Errorf("the highest object ID after the batch is %d, want %d", got, id)
	}
	batch(t, l, step(createT))
	if got := definitionIn(t, lastState(t, e), "t").ID; got != id+1 {
		t.Errorf("the next table has the ID %d, want %d", got, id+1)
	}
}

// Each table gets an object ID that the instance never gave: also after a
// drop of the table that had the highest ID, and on a leader that starts
// later on the same state. The counter of the IDs holds the highest ID, and
// only grows. A new table gives its columns and its primary key the IDs from
// 1 up, and keeps the highest of each.
func TestTheIDOfADroppedTableIsNotGivenAgain(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	batch(t, l, step(createT))
	first := definitionIn(t, lastState(t, e), "t")
	if first.MaxColumnID != 3 || first.MaxConstraintID != 1 || first.PrimaryKey.ID != 1 {
		t.Errorf("the table t has the highest column ID %d and constraint ID %d, and the primary key ID %d; want 3, 1, and 1", first.MaxColumnID, first.MaxConstraintID, first.PrimaryKey.ID)
	}
	batch(t, l, step("DROP TABLE t"), step(createT))
	second := definitionIn(t, lastState(t, e), "t").ID
	if second <= first.ID {
		t.Errorf("the table created after the drop has the ID %d, want more than %d", second, first.ID)
	}
	batch(t, l, step("DROP TABLE t"))
	if got := highestID(t, lastState(t, e)); got != second {
		t.Errorf("the highest object ID after the drop is %d, want %d", got, second)
	}
	l = startLeader(t, e)
	batch(t, l, step(createT))
	third := definitionIn(t, lastState(t, e), "t").ID
	if third <= second {
		t.Errorf("the table that a later leader created has the ID %d, want more than %d", third, second)
	}
	if got := highestID(t, lastState(t, e)); got != third {
		t.Errorf("the highest object ID is %d, want %d", got, third)
	}
}

// A read of a transaction after it deleted a range sees, in the range, only
// the keys that it wrote after the delete. The entry deletes the range
// before it writes those keys.
func TestReadsAfterADeleteOfARangeSeeOnlyTheLaterWrites(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	batch(t, l, step(createT))
	batch(t, l, step("INSERT INTO t (id, name, ok) VALUES (1, 'a', NULL), (2, 'b', NULL)"))
	tbl := definitionIn(t, lastState(t, e), "t")
	key := func(id int64) []byte {
		k, _, err := codec.Table{TableRef: catalog.TableRef{Def: tbl}}.EncodeRow(row(i64(id), str("x"), types.Null()))
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	s, err := l.snapshot(t.Context(), mustReadLSN(t, l.journal), false)
	if err != nil {
		t.Fatal(err)
	}
	tx := l.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
	defer func() {
		if err := tx.Close(); err != nil {
			t.Error(err)
		}
	}()
	rows := catalog.RowSpan(tbl.ID)
	if err := tx.Put(key(3), []byte("before")); err != nil {
		t.Fatal(err)
	}
	if err := tx.DeleteRange(rows.Start, opt.Some(rows.End)); err != nil {
		t.Fatal(err)
	}
	if err := tx.Put(key(4), []byte("after")); err != nil {
		t.Fatal(err)
	}
	for id, want := range map[int64]bool{1: false, 3: false, 4: true} {
		if _, found, err := tx.Lookup(key(id)); err != nil || found != want {
			t.Errorf("Lookup of the row %d after the delete of the range: found %v, error %v; want found %v", id, found, err, want)
		}
		if got := tx.Wrote(key(id)); got != (id == 4) {
			t.Errorf("Wrote of the row %d = %v, want %v", id, got, id == 4)
		}
	}
	var got [][]byte
	err = tx.Scan(nil, rows.Start, rows.End, func(k, _ []byte) error {
		got = append(got, bytes.Clone(k))
		return nil
	})
	if err != nil || !reflect.DeepEqual(got, [][]byte{key(4)}) {
		t.Errorf("Scan of the range after its delete = %x, %v; want only the row 4", got, err)
	}
	want := []logentry.Mutation{
		logentry.TableDeleteRange{Lower: rows.Start, Upper: rows.End},
		logentry.TablePut{Key: key(4), Value: []byte("after")},
	}
	if got := tx.Writes(); !reflect.DeepEqual(got, want) {
		t.Errorf("the writes of the transaction are %v, want %v", got, want)
	}
}

// A statement that wrote rows of a table that existed at the snapshot makes
// the commit require that the table still exists. The condition fails with
// OBJECT_NOT_FOUND, with the type and the name of the table, on a state in
// which another transaction dropped the table. A statement that only read
// the table, that wrote no row, or that wrote rows of a table that the
// transaction created adds no condition.
func TestAWriteOfRowsRequiresThatTheTableStillExists(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	batch(t, l, step(createT))
	batch(t, l, step("INSERT INTO t (id, name, ok) VALUES (1, 'a', NULL)"))
	s, err := l.snapshot(t.Context(), mustReadLSN(t, l.journal), false)
	if err != nil {
		t.Fatal(err)
	}
	tx := l.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
	defer func() {
		if err := tx.Close(); err != nil {
			t.Error(err)
		}
	}()
	runIn := func(sql string) {
		t.Helper()
		parsed, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatal(perr)
		}
		acct, err := tx.BeginStatement(0)
		if err != nil {
			t.Fatal(err)
		}
		pr, err := (&plancache.Cache{}).Prepare(tx, parsed, bind.Request{Scope: bind.ScopeOf(tx.Tenant())}, nil, boundParamValues(nil))
		p := pr.Plan
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		if _, err := exec.Execute(tx, acct, p, nil, nil); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	for _, sql := range []string{
		"SELECT * FROM t",
		"UPDATE t SET name = 'b' WHERE id = 9",
		"DELETE FROM t WHERE id = 9",
		"CREATE TABLE u (id INT64, PRIMARY KEY (id))",
		"INSERT INTO u (id) VALUES (1)",
	} {
		runIn(sql)
		if n := len(tx.Preconditions()); n != 0 {
			t.Fatalf("after %s, the transaction has %d conditions, want none", sql, n)
		}
	}
	for _, sql := range []string{"INSERT INTO t (id, name, ok) VALUES (2, 'b', NULL)", "UPDATE t SET name = 'c' WHERE id = 1", "DELETE FROM t WHERE id = 1"} {
		before := len(tx.Preconditions())
		runIn(sql)
		if n := len(tx.Preconditions()); n != before+1 {
			t.Fatalf("after %s, the transaction has %d conditions, want %d", sql, n, before+1)
		}
	}
	for _, p := range tx.Preconditions() {
		if err := p.Check(tx.PostStepSnapshot()); err != nil {
			t.Errorf("the condition on the state at the snapshot = %v, want it to hold", err)
		}
	}
	batch(t, l, step("DROP TABLE t"))
	for _, p := range tx.Preconditions() {
		err := p.Check(lastState(t, e))
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok || de.Reason() != reasons.ObjectNotFound {
			t.Fatalf("the condition on the state after the drop = %v, want OBJECT_NOT_FOUND", err)
		}
		m, err := connectproto.UnmarshalErrorDetail(de.Wire("").Details()[0])
		if err != nil {
			t.Fatal(err)
		}
		want := map[string]string{"objectType": "TABLE", "objectName": "public.t"}
		if got := m.(*errdetails.ErrorInfo).GetMetadata(); !reflect.DeepEqual(got, want) {
			t.Errorf("the condition on the state after the drop has the metadata %v, want %v", got, want)
		}
	}
}

// TRUNCATE STREAM and TRUNCATE QUEUE require that their object exists at
// the commit. An interactive transaction whose object a commit after its
// snapshot dropped fails with OBJECT_NOT_FOUND, not with a conflict. A batch
// whose object another batch dropped and created again conflicts, and its
// run alone fails with OBJECT_NOT_FOUND, so it does not run again on the new
// object.
func TestATruncateOfADroppedStreamOrQueueFailsWithObjectNotFound(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	for _, kind := range []string{"STREAM", "QUEUE"} {
		create, drop := "CREATE "+kind+" x", "DROP "+kind+" x"
		steps := []Step{step("TRUNCATE " + kind + " x")}
		batch(t, l, step(create))
		err := l.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
			if _, err := it.Execute(steps[0]); err != nil {
				return Rollback, err
			}
			if _, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step(drop)}, nil, nil); err != nil {
				return Rollback, err
			}
			return Commit, nil
		})
		wantReason(t, "the interactive TRUNCATE "+kind+" after "+drop, err, reasons.ObjectNotFound)
		batch(t, l, step(create))
		a := begin(t, l)
		runIn(t, a, steps...)
		batch(t, l, step(drop), step(create))
		if err := commitTx(t.Context(), l, a, l.adj.Commit); !errors.Is(err, errConflict) {
			t.Fatalf("the commit of the TRUNCATE %s = %v, want a conflict", kind, err)
		}
		_, err = l.runAloneBatch(t.Context(), &batchRun{plans: &plancache.Cache{}, req: newRequest(t.Context(), tenant.Key{}), parsed: parseSteps(t, steps), steps: steps, conflicted: a.Preconditions(), auth: DataBatch(internalcap.MintLoopbackDataTx())})
		wantReason(t, "the run of the TRUNCATE "+kind+" alone", err, reasons.ObjectNotFound)
		batch(t, l, step(drop))
	}
}

// A batch that wrote rows of a table, which another batch dropped and
// created again after its snapshot, conflicts on the definition of the
// table. The precondition of its write then fails on the last committed
// state, so the batch fails with OBJECT_NOT_FOUND, and does not run again
// into the new table.
func TestAWriterOfADroppedTableFailsAndDoesNotRunAgain(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	batch(t, l, step(createT))
	batch(t, l, step("INSERT INTO t (id, name, ok) VALUES (1, 'a', NULL)"))
	steps := []Step{step("INSERT INTO t (id, name, ok) VALUES (2, 'b', NULL)")}
	a := begin(t, l)
	runIn(t, a, steps...)
	batch(t, l, step("DROP TABLE t"), step(createT))
	if err := commitTx(t.Context(), l, a, l.adj.Commit); !errors.Is(err, errConflict) {
		t.Fatalf("the commit of A = %v, want a conflict", err)
	}
	_, err := l.runAloneBatch(t.Context(), &batchRun{plans: &plancache.Cache{}, req: newRequest(t.Context(), tenant.Key{}), parsed: parseSteps(t, steps), steps: steps, conflicted: a.Preconditions(), auth: DataBatch(internalcap.MintLoopbackDataTx())})
	wantReason(t, "the run of A alone", err, reasons.ObjectNotFound)
	if got := query(t, l, "SELECT * FROM t"); len(got.Rows) != 0 {
		t.Errorf("the table t created again has the rows %v, want none", got.Rows)
	}
}

// A batch that only read a table, which another batch dropped after its
// snapshot, and wrote nothing, commits: the commit of a transaction with no
// writes appends no entry, so the drop does not come before it in the
// commit order.
func TestAReaderOfADroppedTableCommits(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	batch(t, l, step(createT))
	batch(t, l, step("INSERT INTO t (id, name, ok) VALUES (1, 'a', NULL)"))
	a := begin(t, l)
	res := runIn(t, a, step("SELECT * FROM t"), step("UPDATE t SET name = 'b' WHERE id = 9"))
	checkRows(t, "the SELECT of A", res[0], [][]types.Value{{i64(1), str("a"), types.Null()}})
	batch(t, l, step("DROP TABLE t"))
	if err := commitTx(t.Context(), l, a, l.adj.Commit); err != nil {
		t.Fatalf("the commit of A, which wrote nothing, = %v, want no conflict", err)
	}
}

// A batch that read a table, which another batch dropped after its
// snapshot, and wrote another table, conflicts: in the commit order, its
// read of the table comes after the drop. So does a statement that read no
// key of the table, because it names the table. The run alone reads a
// snapshot after the drop, so the statement of the table fails with
// OBJECT_NOT_FOUND at its index, and the other table gets no row. A writer
// of the dropped table fails at the commit instead, with no index.
func TestAReaderOfADroppedTableThatWroteConflicts(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	batch(t, l, step("CREATE TABLE u (id INT64, PRIMARY KEY (id))"))
	for i, c := range []struct {
		read string
		// readsKeys is false for a statement whose range of keys is empty.
		readsKeys bool
	}{
		{"SELECT * FROM t", true},
		{"UPDATE t SET name = 'b' WHERE id = 9", true},
		{"DELETE FROM t WHERE id = 9", true},
		{"SELECT * FROM t WHERE id > 5 AND id < 3", false},
	} {
		batch(t, l, step(createT))
		batch(t, l, step("INSERT INTO t (id, name, ok) VALUES (1, 'a', NULL)"))
		id := tableOf(t, l, "t").ID
		steps := []Step{step(c.read), step("INSERT INTO u (id) VALUES ($p1)", i64(int64(i)))}
		a := begin(t, l)
		runIn(t, a, steps...)
		readKeys := slices.ContainsFunc(a.Reads(), func(r txn.Read) bool { return r.Kind == keys.TableRow && r.Object == id })
		if readKeys != c.readsKeys {
			t.Fatalf("%s: A read keys of t: %v, want %v", c.read, readKeys, c.readsKeys)
		}
		batch(t, l, step("DROP TABLE t"))
		if err := commitTx(t.Context(), l, a, l.adj.Commit); !errors.Is(err, errConflict) {
			t.Fatalf("%s: the commit of A = %v, want a conflict", c.read, err)
		}
		_, err := l.runAloneBatch(t.Context(), &batchRun{plans: &plancache.Cache{}, req: newRequest(t.Context(), tenant.Key{}), parsed: parseSteps(t, steps), steps: steps, conflicted: a.Preconditions(), auth: DataBatch(internalcap.MintLoopbackDataTx())})
		wantReason(t, c.read+": the run of A alone", err, reasons.ObjectNotFound)
		if de, ok := errors.AsType[*dberr.Error](err); ok {
			if got := stepIndex(t, de); got != "0" {
				t.Errorf("%s: the error of the run of A alone has the stepIndex %q, want 0", c.read, got)
			}
		}
		if got := query(t, l, "SELECT * FROM u"); len(got.Rows) != 0 {
			t.Errorf("%s: u has the rows %v after the run of A alone, want none", c.read, got.Rows)
		}
	}
}

// DDL and authentication statements run only in ExecuteTx with no tenant ID
// and cannot mix with query or DML statements. Interactive Transaction
// rejects them with INVALID_REQUEST, and Query/ExecuteTx/Transaction enforce
// single-shard tenant vs shared-table boundaries.
func TestSingleShardAndDDLSeparationBoundaries(t *testing.T) {
	e := newEnv(t, true)
	l := startLeader(t, e)
	batch(t, l,
		step("CREATE TABLE shared (id INT64, name STRING, PRIMARY KEY (id))"),
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE tenanted (tn tk_string, id INT64, name STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
	)
	ta, err := tkString(l, "a")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := executeTx(l, t.Context(), ta, []Step{step("INSERT INTO tenanted (id, name) VALUES (1, 'a1')")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	batch(t, l, step("INSERT INTO shared (id, name) VALUES (1, 's1')"))

	wantInvalid := func(name string, err error, wantStep string) {
		t.Helper()
		wantReason(t, name, err, reasons.InvalidRequest)
		if wantStep != "" {
			if de, ok := errors.AsType[*dberr.Error](err); !ok || stepIndex(t, de) != wantStep {
				t.Errorf("%s: got stepIndex %v, want %q", name, err, wantStep)
			}
		}
	}

	// 1. Interactive Transaction rejects DDL and auth with INVALID_REQUEST.
	for _, sql := range []string{
		"CREATE TABLE x (id INT64, PRIMARY KEY (id))",
		"DROP TABLE shared",
		"CREATE SCHEMA ns",
		"GRANT SELECT ON TABLE shared TO r",
	} {
		err := l.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
			if _, err := it.Execute(step("INSERT INTO shared (id, name) VALUES (2, 's2')")); err != nil {
				return Rollback, err
			}
			_, err := it.Execute(step(sql))
			return Rollback, err
		})
		wantInvalid("interactive "+sql, err, "")
	}
	if got := query(t, l, "SELECT * FROM shared"); len(got.Rows) != 1 {
		t.Errorf("shared has %d rows after aborted interactive DDL, want 1", len(got.Rows))
	}

	// 2. ExecuteTx rejects DDL/auth mixed with query/DML in either order, with exact stepIndex.
	for _, c := range []struct {
		name     string
		steps    []Step
		wantStep string
	}{
		{"DDL then INSERT", []Step{step("CREATE TABLE m1 (id INT64, PRIMARY KEY (id))"), step("INSERT INTO shared (id, name) VALUES (2, 'x')")}, "1"},
		{"INSERT then DDL", []Step{step("INSERT INTO shared (id, name) VALUES (2, 'x')"), step("CREATE TABLE m2 (id INT64, PRIMARY KEY (id))")}, "1"},
		{"DDL then SELECT", []Step{step("CREATE TABLE m3 (id INT64, PRIMARY KEY (id))"), step("SELECT * FROM shared")}, "1"},
		{"SELECT then DROP", []Step{step("SELECT * FROM shared"), step("DROP TABLE shared")}, "1"},
		{"DDL then EXPLAIN", []Step{step("CREATE TABLE m4 (id INT64, PRIMARY KEY (id))"), step("EXPLAIN SELECT * FROM shared")}, "1"},
		{"INSERT then GRANT", []Step{step("INSERT INTO shared (id, name) VALUES (2, 'x')"), step("GRANT SELECT ON TABLE shared TO r")}, "1"},
	} {
		_, err := executeTx(l, t.Context(), tenant.Key{}, c.steps, nil, nil)
		wantInvalid("mix "+c.name, err, c.wantStep)
	}

	// 3. Multi-DDL atomicity: multiple CREATE TABLE statements (with inline INDEX) in one ExecuteTx succeed.
	batch(t, l,
		step("CREATE TABLE indexed (id INT64, v INT64, PRIMARY KEY (id), INDEX (v))"),
		step("CREATE TABLE indexed2 (id INT64, PRIMARY KEY (id))"),
	)
	if def := definitionIn(t, lastState(t, e), "indexed"); len(def.Indexes) != 1 {
		t.Errorf("indexed has %d indexes, want 1", len(def.Indexes))
	}

	// 4. DDL with non-empty tenant is rejected with INVALID_REQUEST.
	_, err = executeTx(l, t.Context(), ta, []Step{step("CREATE TABLE td (id INT64, PRIMARY KEY (id))")}, nil, nil)
	wantInvalid("DDL with tenant", err, "0")

	// 5. Tenant ExecuteTx / Transaction / Query reject shared tables.
	for _, sql := range []string{
		"SELECT * FROM shared",
		"INSERT INTO shared (id, name) VALUES (2, 'x')",
		"UPDATE shared SET name = 'y' WHERE id = 1",
		"DELETE FROM shared WHERE id = 1",
		"TRUNCATE TABLE shared",
		"EXPLAIN SELECT * FROM shared",
	} {
		_, err := executeTx(l, t.Context(), ta, []Step{step(sql)}, nil, nil)
		wantInvalid("tenant ExecuteTx "+sql, err, "0")
	}
	err = l.Query(t.Context(), ta, "SELECT * FROM shared", nil, &queryRows{})
	wantInvalid("tenant Query shared", err, "")

	// 6. No-tenant ExecuteTx / Transaction reject TENANT KEY tables, PURGE TENANT, system.table_tenants.
	for _, sql := range []string{
		"SELECT * FROM tenanted",
		"INSERT INTO tenanted (tn, id, name) VALUES ('a', 2, 'x')",
		"UPDATE tenanted SET name = 'y' WHERE id = 1",
		"DELETE FROM tenanted WHERE id = 1",
		"TRUNCATE TABLE tenanted",
		"PURGE TENANT",
		"SELECT * FROM system.table_tenants",
		"EXPLAIN SELECT * FROM tenanted",
	} {
		_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step(sql)}, nil, nil)
		wantInvalid("no-tenant ExecuteTx "+sql, err, "0")
	}

	// 7. No-tenant Query allows CROSS TENANT SELECT / EXPLAIN SELECT, rejects a SELECT
	// of a TENANT KEY table without CROSS TENANT and EXPLAIN DML on TENANT KEY.
	if got := query(t, l, "CROSS TENANT SELECT * FROM tenanted"); len(got.Rows) != 1 {
		t.Errorf("CROSS TENANT Query returned %d rows, want 1", len(got.Rows))
	}
	if got := query(t, l, "EXPLAIN CROSS TENANT SELECT * FROM tenanted"); len(got.Rows) != 1 {
		t.Errorf("CROSS TENANT EXPLAIN SELECT returned %d rows, want 1", len(got.Rows))
	}
	err = l.Query(t.Context(), tenant.Key{}, "SELECT * FROM tenanted", nil, &queryRows{})
	wantInvalid("no-tenant Query tenanted", err, "")
	err = l.Query(t.Context(), tenant.Key{}, "EXPLAIN INSERT INTO tenanted (tn, id, name) VALUES ('a', 2, 'x')", nil, &queryRows{})
	wantInvalid("no-tenant Query EXPLAIN INSERT tenanted", err, "")
}
