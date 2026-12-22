package queryprocessor

import (
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/plancache"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// receiptIn returns the receipt that the first row of the result of the
// statement step of a batch returns in its first column.
func receiptIn(t *testing.T, l *Processor, sql string) types.Value {
	t.Helper()
	res := batch(t, l, step(sql))
	if len(res[0].Rows) != 1 || res[0].Rows[0][0].IsNull() {
		t.Fatalf("%s returned %v, want a receipt", sql, res[0].Rows)
	}
	return res[0].Rows[0][0]
}

// A batch that runs alone reads the names of the scheduled events on its
// snapshot, before the entry that makes the due events of its Stream
// visible ahead of its own entry. An EMIT that found the name taken there,
// and ignores the conflict, emits nothing, though the name is free when the
// Adjudicator applies the request: the transaction decides, and the request
// has no event for the EMIT.
func TestARunAloneDecidesTheNamesOnItsSnapshot(t *testing.T) {
	e := newEnv(t, true)
	c := &fixedClock{t0}
	l := e.start(t, c)
	batch(t, l, step("CREATE STREAM s (type Nullable(STRING), payload Nullable(BYTES))"))
	batch(t, l, step("EMIT INTO s (type, payload) VALUES ('first', X'') VISIBLE AFTER INTERVAL '1 minute' NAMED 'n'"))
	c.now = t0.Add(time.Hour)
	steps := []Step{
		step("EMIT INTO s (type, payload) VALUES ('second', X'') VISIBLE AFTER INTERVAL '1 minute' NAMED 'n' ON CONFLICT IGNORE"),
		step("EMIT INTO s (type, payload) VALUES ('other', X'')"),
	}
	res, err := l.runAloneBatch(t.Context(), &batchRun{plans: &plancache.Cache{}, req: newRequest(t.Context(), tenant.Key{}), parsed: parseSteps(t, steps), steps: steps, auth: DataBatch(internalcap.MintLoopbackDataTx())})
	if err != nil || res[0].ChangedCount != opt.Some[uint64](0) || res[1].ChangedCount != opt.Some[uint64](1) {
		t.Fatalf("the batch that ran alone = %v, %v, want changed_count 0 and 1", res, err)
	}
	if n := eventCount(t, l, tenant.Key{}, "SELECT * FROM s WHERE type = 'first'"); n != 1 {
		t.Errorf("the stream has %d visible events of the type first, want the 1 that became visible", n)
	}
	if n := eventCount(t, l, tenant.Key{}, "SELECT * FROM s"); n != 2 {
		t.Errorf("the stream has %d visible events, want the 2 of the types first and other", n)
	}
	if res := batch(t, l, steps[0]); res[0].ChangedCount != opt.Some[uint64](1) {
		t.Errorf("the EMIT of the name after the event became visible has changed_count %v, want 1", res[0].ChangedCount)
	}
}

// An EMIT with a name reads the key of the name: a commit after the
// snapshot that adds, cancels, or makes visible a scheduled event with the
// name conflicts with the transaction, whether the EMIT emitted its event or
// ignored it. The commit of the transaction itself makes the due events of
// the Stream visible in an entry before its own, and conflicts with it. A
// commit on another name does not conflict.
func TestANamedEmitConflictsWithTheCommitsOnItsName(t *testing.T) {
	e := newEnv(t, true)
	c := &fixedClock{t0}
	l := e.start(t, c)
	batch(t, l, step("CREATE STREAM s (type Nullable(STRING), payload Nullable(BYTES))"), step("CREATE TABLE w (id INT64, PRIMARY KEY (id))"))
	named := func(name, extra string) Step {
		return step("EMIT INTO s (type, payload) VALUES ('e', X'') VISIBLE AFTER INTERVAL '1 minute' NAMED $p1 "+extra, types.StringValue(name))
	}
	id := 0
	// check runs read in a transaction that also writes a row, then
	// between, and then commits the transaction.
	check := func(name string, read Step, between func(), conflict bool) {
		t.Run(name, func(t *testing.T) {
			tx := begin(t, l)
			id++
			runInTenant(t, l, tx, tenant.Key{}, read, step("INSERT INTO w (id) VALUES ($p1)", types.Int64Value(int64(id))))
			between()
			err := commitTx(t.Context(), l, tx, l.adj.Commit)
			if _, ok := errors.AsType[conflictError](err); ok != conflict || !ok && err != nil {
				t.Errorf("the commit = %v, want a conflict %t", err, conflict)
			}
		})
	}
	check("an EMIT of the name", named("free", ""), func() { batch(t, l, named("free", "")) }, true)
	check("an EMIT of another name", named("mine", ""), func() { batch(t, l, named("yours", "")) }, false)
	receipt := receiptIn(t, l, "EMIT INTO s (type, payload) VALUES ('e', X'') VISIBLE AFTER INTERVAL '1 minute' NAMED 'held' RETURNING _receipt")
	check("a CANCEL of the event with the name", named("held", "ON CONFLICT IGNORE"), func() { batch(t, l, step("CANCEL ON s RECEIPT $p1", receipt)) }, true)
	batch(t, l, named("due", ""))
	check("the commit makes the event with the name visible", named("due", "ON CONFLICT IGNORE"), func() { c.now = c.now.Add(2 * time.Minute) }, true)
}

// A CANCEL uses the definition of its Stream: a drop of the Stream after
// the snapshot is a conflict of the transaction, which fails with
// TX_CONFLICT. An EMIT of a scheduled event to a Stream that a commit after
// the snapshot dropped fails with OBJECT_NOT_FOUND, as any EMIT does.
func TestADropOfTheStreamIsAConflictOfACancel(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step("CREATE STREAM s (type Nullable(STRING), payload Nullable(BYTES))"), step("CREATE STREAM t (type Nullable(STRING), payload Nullable(BYTES))"))
	receipt := receiptIn(t, l, "EMIT INTO s (type, payload) VALUES ('e', X'') VISIBLE AFTER INTERVAL '1 hour' RETURNING _receipt")
	for _, c := range []struct {
		statement Step
		drop      string
		want      reasons.Error
	}{
		{step("CANCEL ON s RECEIPT $p1", receipt), "DROP STREAM s", reasons.TxConflict},
		{step("EMIT INTO t (type, payload) VALUES ('e', X'') VISIBLE AFTER INTERVAL '1 hour' NAMED 'n'"), "DROP STREAM t", reasons.ObjectNotFound},
	} {
		err := l.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
			if _, err := it.Execute(c.statement); err != nil {
				return Rollback, err
			}
			if _, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step(c.drop)}, nil, nil); err != nil {
				return Rollback, err
			}
			return Commit, nil
		})
		wantReason(t, "the commit of "+c.statement.SQL+" after "+c.drop, err, c.want)
	}
}

// A CANCEL by name reads the key of the name, and the key of the event that
// has it: a commit after the snapshot that adds, cancels, or makes visible
// a scheduled event with the name conflicts with the transaction, whether
// the CANCEL found an event or not. A commit on another name does not
// conflict. Each transaction also writes a row, so that one whose CANCEL
// found no event still writes.
func TestACancelByNameConflictsWithTheCommitsOnItsName(t *testing.T) {
	e := newEnv(t, true)
	c := &fixedClock{t0}
	l := e.start(t, c)
	batch(t, l, step("CREATE STREAM s (type Nullable(STRING), payload Nullable(BYTES))"), step("CREATE TABLE w (id INT64, PRIMARY KEY (id))"))
	id := 0
	named := func(name string) Step {
		return step("EMIT INTO s (type) VALUES ('e') VISIBLE AFTER INTERVAL '1 minute' NAMED $p1", types.StringValue(name))
	}
	cancel := func(name string) Step { return step("CANCEL ON s NAMED $p1", types.StringValue(name)) }
	check := func(name string, read Step, count uint64, between func(), conflict bool) {
		t.Run(name, func(t *testing.T) {
			tx := begin(t, l)
			id++
			res := runInTenant(t, l, tx, tenant.Key{}, read, step("INSERT INTO w (id) VALUES ($p1)", types.Int64Value(int64(id))))
			if res[0].MatchedCount != opt.Some(count) || res[0].ChangedCount != opt.Some(count) {
				t.Fatalf("%s has counts (matched=%v changed=%v), want %d", read.SQL, res[0].MatchedCount, res[0].ChangedCount, count)
			}
			between()
			err := commitTx(t.Context(), l, tx, l.adj.Commit)
			if _, ok := errors.AsType[conflictError](err); ok != conflict || !ok && err != nil {
				t.Errorf("the commit = %v, want a conflict %t", err, conflict)
			}
		})
	}
	check("an EMIT of the name", cancel("free"), 0, func() { batch(t, l, named("free")) }, true)
	batch(t, l, named("mine"), named("yours"))
	check("a CANCEL of another _name", cancel("mine"), 1, func() { batch(t, l, cancel("yours")) }, false)
	receipt := receiptIn(t, l, "EMIT INTO s (type) VALUES ('e') VISIBLE AFTER INTERVAL '1 minute' NAMED 'held' RETURNING _receipt")
	check("a CANCEL of the event with the name", cancel("held"), 1, func() { batch(t, l, step("CANCEL ON s RECEIPT $p1", receipt)) }, true)
	batch(t, l, named("due"))
	check("the commit makes the event with the name visible", cancel("due"), 1, func() { c.now = c.now.Add(2 * time.Minute) }, true)
}

// A CANCEL by name takes the names that an EMIT takes: an empty name, a
// name over the limit, and a name with a control character fail with
// INVALID_VALUE, as no event can have them.
func TestACancelByNameChecksTheName(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step("CREATE STREAM s (type Nullable(STRING), payload Nullable(BYTES))"))
	for _, name := range []string{"", strings.Repeat("n", 256), "a\nb"} {
		_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step("CANCEL ON s NAMED $p1", types.StringValue(name))}, nil, nil)
		wantReason(t, "a CANCEL by the name "+strconv.Quote(name), err, reasons.InvalidValue)
	}
}

// EXPLAIN of an EMIT with a visibility and a name, and of a CANCEL, shows no
// read: the read of the key of a name is no read of a table or of a Stream.
// The reads of the FROM of an EMIT show.
func TestExplainOfAScheduledEmitAndOfACancel(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step("CREATE STREAM s (type Nullable(STRING), payload Nullable(BYTES))"), step("CREATE TABLE w (id INT64, PRIMARY KEY (id))"))
	for _, c := range []struct {
		sql  string
		rows int
	}{
		{"EXPLAIN EMIT INTO s (type, payload) VALUES ('e', X'') VISIBLE AFTER INTERVAL '1 hour' NAMED 'n' ON CONFLICT IGNORE RETURNING _receipt", 0},
		{"EXPLAIN CANCEL ON s RECEIPT 'not a receipt'", 0},
		{"EXPLAIN CANCEL ON s NAMED 'n'", 0},
		{"EXPLAIN EMIT INTO s (type, payload) VALUES ('e', X'') VISIBLE AT NOW() NAMED CAST(id AS STRING) FROM w", 1},
	} {
		if res := batch(t, l, step(c.sql)); len(res[0].Rows) != c.rows {
			t.Errorf("%s gave %v, want %d rows", c.sql, res[0].Rows, c.rows)
		}
	}
}

// An event of a transaction that is visible at the commit holds no name:
// VISIBLE AT a time that is not after the transaction time, such as NOW(),
// and VISIBLE AFTER a period of 0 or less. A later EMIT of the transaction
// with the name emits its event, and that event, which stays scheduled,
// holds the name after the commit.
func TestAnEventOfTheTransactionThatIsVisibleAtTheCommitHoldsNoName(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step("CREATE STREAM s (type Nullable(STRING), payload Nullable(BYTES))"))
	scheduled := func(name string) Step {
		return step("EMIT INTO s (type, payload) VALUES ('scheduled', X'') VISIBLE AFTER INTERVAL '1 hour' NAMED $p1", types.StringValue(name))
	}
	var steps []Step
	names := []string{"past", "now", "zero", "negative"}
	for i, visibility := range []string{"VISIBLE AT TIMESTAMP '2000-01-01T00:00:00Z'", "VISIBLE AT NOW()", "VISIBLE AFTER INTERVAL '0 seconds'", "VISIBLE AFTER INTERVAL '-1 hour'"} {
		steps = append(steps, step("EMIT INTO s (type, payload) VALUES ('visible', X'')"+visibility+" NAMED $p1", types.StringValue(names[i])), scheduled(names[i]))
	}
	res, err := executeTx(l, t.Context(), tenant.Key{}, steps, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i, r := range res {
		if r.ChangedCount != opt.Some[uint64](1) {
			t.Errorf("%s has changed_count %v, want 1", steps[i].SQL, r.ChangedCount)
		}
	}
	if n := eventCount(t, l, tenant.Key{}, "SELECT * FROM s WHERE type = 'visible'"); n != len(names) {
		t.Errorf("the stream has %d visible events of the type visible, want %d", n, len(names))
	}
	for _, name := range names {
		_, err := executeTx(l, t.Context(), tenant.Key{}, []Step{scheduled(name)}, nil, nil)
		wantReason(t, "an EMIT of the name "+name+" of the scheduled event", err, reasons.NamedEventExists)
	}
}

// An event of a transaction whose VISIBLE AT is after the transaction time
// holds its name for the later EMITs of the transaction, also when the
// commit comes after that time and makes the event visible at once: the
// transaction cannot know the commit time. The later EMIT fails with
// NAMED_EVENT_EXISTS, or with ON CONFLICT IGNORE emits no event, and the
// commit, where the Adjudicator would find the name free, agrees with the
// results of the statements.
func TestAnEventOfTheTransactionWithALaterTimeHoldsItsName(t *testing.T) {
	e := newEnv(t, true)
	c := &fixedClock{t0}
	l := e.start(t, c)
	batch(t, l, step("CREATE STREAM s (type Nullable(STRING), payload Nullable(BYTES))"))
	first := step("EMIT INTO s (type, payload) VALUES ('first', X'') VISIBLE AT NOW() + INTERVAL '1 minute' NAMED 'p'")
	second := "EMIT INTO s (type, payload) VALUES ('second', X'') VISIBLE AFTER INTERVAL '1 hour' NAMED 'p'"
	err := l.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
		if _, err := it.Execute(first); err != nil {
			return Rollback, err
		}
		_, err := it.Execute(step(second))
		return Commit, err
	})
	wantReason(t, "the second EMIT of the name", err, reasons.NamedEventExists)
	err = l.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(i *Interactive) (End, error) {
		if _, err := i.Execute(first); err != nil {
			return Rollback, err
		}
		res, err := i.Execute(step(second + " ON CONFLICT IGNORE"))
		if err == nil && res.ChangedCount != opt.Some[uint64](0) {
			t.Errorf("the second EMIT of the name with ON CONFLICT IGNORE has changed_count %v, want 0", res.ChangedCount)
		}
		c.now = t0.Add(2 * time.Minute)
		return Commit, err
	})
	if err != nil {
		t.Fatalf("the commit after the time of the first event = %v, want nil", err)
	}
	if n := eventCount(t, l, tenant.Key{}, "SELECT * FROM scheduled_events(s)"); n != 0 {
		t.Errorf("the stream has %d scheduled events, want none: the commit makes the first one visible", n)
	}
	if n := eventCount(t, l, tenant.Key{}, "SELECT * FROM s"); n != 1 {
		t.Errorf("the stream has %d visible events, want the first one", n)
	}
}

// The receipt that an EMIT returns in an interactive transaction is the
// receipt that the commit gives the event: a CANCEL of it after the commit
// cancels the event. An event with no visibility has no receipt.
func TestTheReceiptOfAnInteractiveEmitIsTheReceiptOfTheCommit(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step("CREATE STREAM s (type Nullable(STRING), payload Nullable(BYTES))"))
	var got []types.Value
	err := l.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(i *Interactive) (End, error) {
		for _, sql := range []string{
			"EMIT INTO s (type, payload) VALUES ('e', X'') VISIBLE AFTER INTERVAL '1 hour' RETURNING _receipt",
			"EMIT INTO s (type, payload) VALUES ('e', X'') RETURNING _receipt",
		} {
			res, err := i.Execute(step(sql))
			if err != nil {
				return Rollback, err
			}
			got = append(got, res.Rows[0][0])
		}
		return Commit, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if got[0].IsNull() || !got[1].IsNull() {
		t.Fatalf("the EMITs returned the receipts %v, want one for the scheduled event alone", got)
	}
	if res := batch(t, l, step("CANCEL ON s RECEIPT $p1", got[0])); res[0].MatchedCount != opt.Some[uint64](1) || res[0].ChangedCount != opt.Some[uint64](1) {
		t.Errorf("a CANCEL of the receipt that the EMIT returned gives (matched=%v changed=%v), want 1", res[0].MatchedCount, res[0].ChangedCount)
	}
}
