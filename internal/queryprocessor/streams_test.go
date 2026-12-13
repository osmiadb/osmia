package queryprocessor

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// readRange is the reader of the ranges of the state of s that the
// Adjudicator of the tests reads the state of the Streams with, as the node
// gives it. The Log Layer of the tests applies each committed entry, so the
// wait for the state at from ends.
func readRange(s Storage) commitrequest.ReadRange {
	return func(_ context.Context, lower, upper []byte, limit int, from logentry.LSN) ([]commitrequest.KeyValue, logentry.LSN, error) {
		<-s.Wait(from)
		view, err := s.View()
		if err != nil {
			return nil, 0, stateStopped()
		}
		var out []commitrequest.KeyValue
		err = view.Scan(lower, upper, func(key, value []byte) error {
			if len(out) == limit {
				return errEnoughKeys
			}
			out = append(out, commitrequest.KeyValue{Key: bytes.Clone(key), Value: bytes.Clone(value)})
			return nil
		})
		if errors.Is(err, errEnoughKeys) {
			err = nil
		}
		at := view.LSN()
		return out, at, errors.Join(err, view.Close())
	}
}

// metadataOf returns the metadata of e, as the client gets it.
func metadataOf(t *testing.T, e *dberr.Error) map[string]string {
	t.Helper()
	ce := e.Wire("t")
	if len(ce.Details()) != 1 {
		t.Fatalf("the error %v has %d details, want 1", e, len(ce.Details()))
	}
	m, err := connectproto.UnmarshalErrorDetail(ce.Details()[0])
	if err != nil {
		t.Fatal(err)
	}
	return m.(*errdetails.ErrorInfo).GetMetadata()
}

// errEnoughKeys stops a read of a range that read as many keys as it needs.
var errEnoughKeys = errors.New("the read of the range has enough keys")

// beginIn returns a transaction with the tenant ID tn on the last committed
// state, as begin does.
func beginIn(t testing.TB, l *Processor, tn tenant.ID) *txn.Tx {
	t.Helper()
	s, err := l.snapshot(t.Context(), mustReadLSN(t, l.journal), false)
	if err != nil {
		t.Fatal(err)
	}
	tx := l.newTx(s, newRequest(t.Context(), tn))
	t.Cleanup(func() {
		if err := tx.Close(); err != nil {
			t.Error(err)
		}
	})
	return tx
}

// runInTenant runs the steps in tx, whose tenant ID is tn, with the leader
// of l, and fails the test on an error.
func runInTenant(t testing.TB, l *Processor, tx *txn.Tx, tn tenant.ID, steps ...Step) []exec.Result {
	t.Helper()
	parsed := make([]*syntax.Parsed, len(steps))
	for i, s := range steps {
		p, err := parse(s.SQL, len(s.Params), statements.RpcExecuteTx, tn)
		if err != nil {
			t.Fatalf("parse %q: %v", s.SQL, err)
		}
		parsed[i] = p
	}
	res, err := run(tx, &batchRun{parsed: parsed, steps: steps}, l.lead)
	if err != nil {
		t.Fatalf("run %v: %v", steps, err)
	}
	return res
}

// eventCount returns the number of the rows that the query sql gives with the
// tenant ID tn.
func eventCount(t *testing.T, l *Processor, tn tenant.ID, sql string) int {
	t.Helper()
	var rows countRows
	if err := l.Query(t.Context(), tn, sql, nil, &rows); err != nil {
		t.Fatalf("Query %q: %v", sql, err)
	}
	return int(rows)
}

// countRows counts the rows of a query.
type countRows int

func (*countRows) Columns([]exec.Column) error { return nil }

func (r *countRows) Row([]types.Value) error {
	*r++
	return nil
}

// A read of a Stream reads the keys of one index of the events of its
// tenant, in the range that seq or emitted_at narrows. An EMIT that commits
// after the snapshot of a transaction conflicts with the transaction only
// when its event is in that range, and the conflict names the Stream, the
// columns that narrowed the range, and the path, with an empty rangeColumns
// for a read that nothing narrowed. The drop of a Stream that a transaction
// used conflicts with it, and names the Stream alone.
func TestAReadOfAStreamConflictsOnlyWithTheEventsOfItsRange(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	if _, err := l.ExecuteTx(t.Context(), tenant.ID{}, []Step{step("CREATE STREAM s"), step("CREATE STREAM other"), step("CREATE TABLE w (id INT64, PRIMARY KEY (id))")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	emit := func(stream string) {
		t.Helper()
		if _, err := l.ExecuteTx(t.Context(), tenant.ID{}, []Step{step("EMIT INTO " + stream + " TYPE 'e' PAYLOAD X'00'")}, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	emit("s")
	emit("s")
	id := 0
	for _, c := range []struct {
		name string
		read string
		// emit is the Stream of the EMIT after the snapshot, or empty for a
		// DROP STREAM of s.
		emit string
		// want is the metadata of the conflict, or nil for a commit.
		want map[string]string
	}{
		{"below the new event", "SELECT * FROM s WHERE seq < 3", "s", nil},
		{"at the new event", "SELECT * FROM s AS e WHERE seq >= 3", "s", map[string]string{"objectType": "STREAM", "objectName": "public.s", "keyType": "EVENT_SEQ", "rangeColumns": "seq", "path": "e"}},
		{"before the time of the snapshot", "SELECT * FROM s WHERE emitted_at < NOW()", "s", nil},
		{"after the time of the snapshot", "SELECT * FROM s WHERE emitted_at >= NOW()", "s", map[string]string{"objectType": "STREAM", "objectName": "public.s", "keyType": "EVENT_SEQ", "rangeColumns": "emitted_at", "path": "s"}},
		{"the whole stream", "SELECT * FROM s", "s", map[string]string{"objectType": "STREAM", "objectName": "public.s", "keyType": "EVENT_SEQ", "rangeColumns": "", "path": "s"}},
		{"another stream", "SELECT * FROM s", "other", nil},
		{"a dropped stream", "SELECT * FROM s WHERE seq < 0", "", map[string]string{"objectType": "STREAM", "objectName": "public.s"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			tx := begin(t, l)
			id++
			runInTenant(t, l, tx, tenant.ID{}, step(c.read), step("INSERT INTO w (id) VALUES (?)", types.Int64Value(int64(id))))
			if c.emit == "" {
				if _, err := l.ExecuteTx(t.Context(), tenant.ID{}, []Step{step("DROP STREAM s")}, nil, nil); err != nil {
					t.Fatal(err)
				}
			} else {
				emit(c.emit)
			}
			err := l.commit(t.Context(), tx, l.adj.Commit)
			if c.want == nil {
				if err != nil {
					t.Fatalf("the commit = %v, want no conflict", err)
				}
				return
			}
			conflict, ok := errors.AsType[conflictError](err)
			if !ok {
				t.Fatalf("the commit = %v, want a conflict", err)
			}
			if got := metadataOf(t, dberr.New(reasons.TxConflict, "", conflictFields(conflict.read, nil)...)); !maps.Equal(got, c.want) {
				t.Errorf("the metadata of the conflict = %v, want %v", got, c.want)
			}
		})
	}
}

// The message of TX_CONFLICT names the read of an event name as the read
// of an event name of its Stream, apart from a read of its events, and its
// metadata has the kind of the key and no range columns or path.
func TestTheConflictOfAReadOfAnEventNameNamesTheEventName(t *testing.T) {
	r := txn.Conflicted{Named: true, Name: catalog.ReadName{ObjectType: catalog.ObjectStream, Schema: "public", Object: "s", KeyType: txn.KeyTypeEventName}}
	if got, want := conflictRead(r), "the read of an event name of the stream public.s"; got != want {
		t.Errorf("the read of an event name is named %q, want %q", got, want)
	}
	want := map[string]string{"objectType": "STREAM", "objectName": "public.s", "keyType": "EVENT_NAME"}
	if got := metadataOf(t, dberr.New(reasons.TxConflict, "", conflictFields(r, nil)...)); !maps.Equal(got, want) {
		t.Errorf("the metadata of the conflict = %v, want %v", got, want)
	}
}

// PURGE TENANT deletes the events of its tenant in each Stream of the
// catalog of its commit: a Stream that another transaction created after the
// snapshot, and to which it emitted events of the tenant, loses them too.
// The commit builds the operations again with the catalog of the commit.
func TestPurgeTenantDeletesTheEventsOfAStreamCreatedAfterItsSnapshot(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	tn, err := tenant.Parse("t1", "the tenant of the test")
	if err != nil {
		t.Fatal(err)
	}
	purge := beginIn(t, l, tn)
	runInTenant(t, l, purge, tn, step("PURGE TENANT 't1'"))
	if _, err := l.ExecuteTx(t.Context(), tenant.ID{}, []Step{step("CREATE STREAM s")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := l.ExecuteTx(t.Context(), tn, []Step{step("EMIT INTO s TYPE 'e' PAYLOAD X'00'")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if n := eventCount(t, l, tn, "SELECT * FROM s"); n != 1 {
		t.Fatalf("the stream has %d events of the tenant before PURGE TENANT commits, want 1", n)
	}
	if err := l.commit(t.Context(), purge, l.adj.Commit); err != nil {
		t.Fatalf("the commit of PURGE TENANT = %v, want nil", err)
	}
	if n := eventCount(t, l, tn, "SELECT * FROM s"); n != 0 {
		t.Errorf("the stream has %d events of the tenant after PURGE TENANT, want 0", n)
	}
}

// An EMIT whose transaction commits after another transaction changed the
// catalog, with no change of its Stream, commits with the limits of the
// catalog of the commit, and its event is in the Stream.
func TestAnEmitCommitsAfterAnotherChangeOfTheCatalog(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	if _, err := l.ExecuteTx(t.Context(), tenant.ID{}, []Step{step("CREATE STREAM s (max_size = '1 MiB')")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	tx := begin(t, l)
	runInTenant(t, l, tx, tenant.ID{}, step("EMIT INTO s TYPE 'e' PAYLOAD X'00'"))
	if _, err := l.ExecuteTx(t.Context(), tenant.ID{}, []Step{step("CREATE TABLE x (id INT64, PRIMARY KEY (id))")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := l.commit(t.Context(), tx, l.adj.Commit); err != nil {
		t.Fatalf("the commit of the EMIT = %v, want nil", err)
	}
	if n := eventCount(t, l, tenant.ID{}, "SELECT * FROM s"); n != 1 {
		t.Errorf("the stream has %d events, want 1", n)
	}
}

// The RETURNING of an EMIT in an interactive transaction cannot read seq,
// emitted_at, or visible_at, which the commit gives: the statement fails
// with INVALID_REQUEST. It can read event_id, and the commit gives the
// events with their values.
func TestAnInteractiveEmitReturnsWhatItKnowsBeforeTheCommit(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	if _, err := l.ExecuteTx(t.Context(), tenant.ID{}, []Step{step("CREATE STREAM s")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	err := l.Transaction(t.Context(), Begin{}, func(it *Interactive) (End, error) {
		_, err := it.Execute(step("EMIT INTO s TYPE 'e' PAYLOAD X'00' RETURNING seq + 1"))
		return Rollback, err
	})
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.InvalidRequest {
		t.Fatalf("RETURNING seq + 1 = %v, want INVALID_REQUEST", err)
	}
	var got exec.Result
	var it *Interactive
	err = l.Transaction(t.Context(), Begin{}, func(i *Interactive) (End, error) {
		it = i
		var err error
		got, err = i.Execute(step("EMIT INTO s TYPE 'e' PAYLOAD X'00' RETURNING event_id"))
		return Commit, err
	})
	if err != nil {
		t.Fatal(err)
	}
	emitted := it.Emitted()
	if len(got.Rows) != 1 || len(emitted) != 1 || got.Rows[0][0].AsUUID() != emitted[0].EventID || emitted[0].Seq != 1 {
		t.Fatalf("the EMIT returned %v, and the commit gave %v, want one event with its ID and the seq 1", got.Rows, emitted)
	}
}

// The commit of an interactive transaction checks the answer to the commit
// with its events through the Fit of its begin, before it appends its entry.
// When the answer does not fit, the transaction commits nothing: the Stream
// has none of its events, and its idempotency key has no record, so a
// transaction with the key runs again. An answer that fits commits. The test
// gives Fit a limit of one event.
func TestAnInteractiveTransactionWhoseAnswerDoesNotFitCommitsNothing(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	if _, err := l.ExecuteTx(t.Context(), tenant.ID{}, []Step{step("CREATE STREAM s")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	tooLarge := dberr.New(reasons.SizeLimitExceeded, "the answer to the commit is larger than the limit of the test", dberr.Field(reasons.MetadataLimit, "response"))
	fit := func(emits []EmitResult) error {
		if len(emits) > 1 {
			return tooLarge
		}
		return nil
	}
	emit := func(events int) (*Interactive, *replayed, error) {
		key, r := interactiveKey("k", "first")
		var it *Interactive
		err := l.Transaction(t.Context(), Begin{Key: key, Fit: fit}, func(i *Interactive) (End, error) {
			it = i
			for range events {
				if _, err := i.Execute(step("EMIT INTO s TYPE 'e' PAYLOAD X'00'")); err != nil {
					return Rollback, err
				}
			}
			return Commit, nil
		})
		return it, r, err
	}
	if _, _, err := emit(2); !errors.Is(err, tooLarge) {
		t.Fatalf("the commit of two events = %v, want the error of Fit", err)
	}
	if n := eventCount(t, l, tenant.ID{}, "SELECT * FROM s"); n != 0 {
		t.Fatalf("the stream has %d events after the commit that did not fit, want 0", n)
	}
	it, r, err := emit(1)
	if err != nil || r.got {
		t.Fatalf("the commit of one event with the key = %v, replayed %v, want a commit that runs", err, r.got)
	}
	if n := eventCount(t, l, tenant.ID{}, "SELECT * FROM s"); n != 1 || len(it.Emitted()) != 1 || it.Emitted()[0].Seq != 1 {
		t.Errorf("the stream has %d events, and the commit gave %v, want the one event with the seq 1", n, it.Emitted())
	}
}
