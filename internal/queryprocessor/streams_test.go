package queryprocessor

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"strings"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/plancache"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// stateReader is the reader of the state of s that the Adjudicator of the
// tests reads the state of the Streams with, as the node gives it. The Log
// Layer of the tests applies each committed entry, so the wait for the
// state at from ends.
func stateReader(s Storage) commitrequest.ReadState {
	return func(_ context.Context, from logentry.LSN) (commitrequest.StateRead, error) {
		<-s.Wait(from)
		view, err := s.View()
		if err != nil {
			return nil, snapshots.StateStopped()
		}
		return stateRead{view}, nil
	}
}

// stateRead is a read of a View, as stateReader opens it.
type stateRead struct{ v View }

func (r stateRead) LSN() logentry.LSN { return r.v.LSN() }

func (r stateRead) Get(key []byte) (opt.Val[[]byte], error) {
	value, found, err := r.v.Get(key)
	if err != nil || !found {
		return opt.None[[]byte](), err
	}
	return opt.Some(bytes.Clone(value)), nil
}

func (r stateRead) Scan(lower, upper []byte, limit int) ([]commitrequest.KeyValue, error) {
	var out []commitrequest.KeyValue
	err := r.v.Scan(lower, upper, func(key, value []byte) error {
		if len(out) == limit {
			return errEnoughKeys
		}
		out = append(out, commitrequest.KeyValue{Key: bytes.Clone(key), Value: bytes.Clone(value)})
		return nil
	})
	if errors.Is(err, errEnoughKeys) {
		err = nil
	}
	return out, err
}

func (r stateRead) Close() error { return r.v.Close() }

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
func beginIn(t testing.TB, l *Processor, tn tenant.Key) *txn.Tx {
	t.Helper()
	s, err := l.snapshot(t.Context(), mustReadLSN(t, l.journal), false)
	if err != nil {
		t.Fatal(err)
	}
	tx := l.newTxWithShared(s, nil, newRequest(t.Context(), tn))
	t.Cleanup(func() {
		if err := tx.Close(); err != nil {
			t.Error(err)
		}
	})
	return tx
}

// runInTenant runs the steps in tx, whose tenant ID is tn, with the leader
// of l, and fails the test on an error.
func runInTenant(t testing.TB, l *Processor, tx *txn.Tx, tn tenant.Key, steps ...Step) []exec.Result {
	t.Helper()
	parsed := make([]*syntax.Parsed, len(steps))
	for i, s := range steps {
		p, err := parse(s.SQL, statements.RpcExecuteTx, tn, nil, false)
		if err != nil {
			t.Fatalf("parse %q: %v", s.SQL, err)
		}
		parsed[i] = p
	}
	res, err := run(t.Context(), authorizer{}, l.router, tx, &batchRun{plans: &plancache.Cache{}, parsed: parsed, steps: steps, auth: DataBatch(internalcap.MintLoopbackDataTx())}, l.lead, nil, firstStepAuth{}, false, stmtStats{})
	if err != nil {
		t.Fatalf("run %v: %v", steps, err)
	}
	return res
}

// eventCount returns the number of the rows that the query sql gives with the
// tenant ID tn.
func eventCount(t *testing.T, l *Processor, tn tenant.Key, sql string) int {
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
	if _, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step("CREATE STREAM s (type Nullable(STRING), payload Nullable(BYTES))"), step("CREATE STREAM other (type Nullable(STRING), payload Nullable(BYTES))"), step("CREATE TABLE w (id INT64, PRIMARY KEY (id))")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	emit := func(stream string) {
		t.Helper()
		if _, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step("EMIT INTO " + stream + " (type, payload) VALUES ('e', X'00')")}, nil, nil); err != nil {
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
		{"below the new event", "SELECT * FROM s WHERE _seq < 3", "s", nil},
		{"at the new event", "SELECT * FROM s AS e WHERE _seq >= 3", "s", map[string]string{"objectType": "STREAM", "objectName": "public.s", "keyType": "EVENT_SEQ", "rangeColumns": "_seq", "path": "e"}},
		{"before the time of the snapshot", "SELECT * FROM s WHERE _emitted_at < NOW()", "s", nil},
		{"after the time of the snapshot", "SELECT * FROM s WHERE _emitted_at >= NOW()", "s", map[string]string{"objectType": "STREAM", "objectName": "public.s", "keyType": "EVENT_SEQ", "rangeColumns": "_emitted_at", "path": "s"}},
		{"the whole stream", "SELECT * FROM s", "s", map[string]string{"objectType": "STREAM", "objectName": "public.s", "keyType": "EVENT_SEQ", "rangeColumns": "", "path": "s"}},
		{"another stream", "SELECT * FROM s", "other", nil},
		{"a dropped stream", "SELECT * FROM s WHERE _seq < 0", "", map[string]string{"objectType": "STREAM", "objectName": "public.s"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			tx := begin(t, l)
			id++
			runInTenant(t, l, tx, tenant.Key{}, step(c.read), step("INSERT INTO w (id) VALUES ($p1)", types.Int64Value(int64(id))))
			if c.emit == "" {
				if _, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step("DROP STREAM s")}, nil, nil); err != nil {
					t.Fatal(err)
				}
			} else {
				emit(c.emit)
			}
			err := commitTx(t.Context(), l, tx, l.adj.Commit)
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

// The message of TX_CONFLICT names the use of the definition of a Queue as
// the definition of the queue.
func TestTheConflictOfTheDefinitionOfAQueueNamesTheQueue(t *testing.T) {
	r := txn.Conflicted{Named: true, Name: catalog.ReadName{ObjectType: catalog.ObjectQueue, Definition: true, Schema: "public", Object: "q", FullIdent: testQualified(t, "public.q")}}
	if got, _ := conflictRead(r); got.String() != "the definition of the queue public.q" {
		t.Errorf("the definition of a queue is named %q, want %q", got.String(), "the definition of the queue public.q")
	}
}

// The message of TX_CONFLICT names the use of the definition of an Event as
// the definition of the event.
func TestTheConflictOfTheDefinitionOfAnEventNamesTheEvent(t *testing.T) {
	r := txn.Conflicted{Named: true, Name: catalog.ReadName{ObjectType: catalog.ObjectEvent, Definition: true, Schema: "public", Object: "ev", FullIdent: testQualified(t, "public.ev")}}
	if got, _ := conflictRead(r); got.String() != "the definition of the event public.ev" {
		t.Errorf("the definition of an event is named %q, want %q", got.String(), "the definition of the event public.ev")
	}
}

// The message of TX_CONFLICT names the read of an event name as the read
// of an event name of its Stream, apart from a read of its events, and its
// metadata has the kind of the key and no range columns or path.
func TestTheConflictOfAReadOfAnEventNameNamesTheEventName(t *testing.T) {
	r := txn.Conflicted{Named: true, Name: catalog.ReadName{ObjectType: catalog.ObjectStream, Schema: "public", Object: "s", FullIdent: testQualified(t, "public.s"), KeyType: txn.KeyTypeEventName}}
	if got, _ := conflictRead(r); got.String() != "the read of an event name of the stream public.s" {
		t.Errorf("the read of an event name is named %q, want %q", got.String(), "the read of an event name of the stream public.s")
	}
	want := map[string]string{"objectType": "STREAM", "objectName": "public.s", "keyType": "EVENT_NAME"}
	if got := metadataOf(t, dberr.New(reasons.TxConflict, "", conflictFields(r, nil)...)); !maps.Equal(got, want) {
		t.Errorf("the metadata of the conflict = %v, want %v", got, want)
	}
}

func testQualified(t *testing.T, full string) dberr.Ident {
	t.Helper()
	s, n, ok := strings.Cut(full, ".")
	if !ok {
		t.Fatalf("invalid qualified name %q", full)
	}
	sid, err := types.ParseName("schema", s)
	if err != nil {
		t.Fatal(err)
	}
	nid, err := types.ParseName("object", n)
	if err != nil {
		t.Fatal(err)
	}
	return dberr.Qualified(dberr.IdentOf(sid), dberr.IdentOf(nid))
}

// PURGE TENANT deletes the events of its tenant in each Stream of the
// catalog of its commit: a Stream that another transaction created after the
// snapshot, and to which it emitted events of the tenant, loses them too.
// The commit builds the operations again with the catalog of the commit.
func TestPurgeTenantDeletesTheEventsOfAStreamCreatedAfterItsSnapshot(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	batch(t, l, step(createTenantType))
	tn, err := tkString(l, "t1")
	if err != nil {
		t.Fatal(err)
	}
	purge := beginIn(t, l, tn)
	runInTenant(t, l, purge, tn, step("PURGE TENANT"))
	if _, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step("CREATE STREAM s (tn tk_string, type Nullable(STRING), payload Nullable(BYTES)) TENANT KEY (tn)")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := executeTx(l, t.Context(), tn, []Step{step("EMIT INTO s (type, payload) VALUES ('e', X'00')")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if n := eventCount(t, l, tn, "SELECT * FROM s"); n != 1 {
		t.Fatalf("the stream has %d events of the tenant before PURGE TENANT commits, want 1", n)
	}
	if err := commitTx(t.Context(), l, purge, l.adj.Commit); err != nil {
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
	if _, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step("CREATE STREAM s (type Nullable(STRING), payload Nullable(BYTES)) SET max_bytes = 1MiB")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	tx := begin(t, l)
	runInTenant(t, l, tx, tenant.Key{}, step("EMIT INTO s (type, payload) VALUES ('e', X'00')"))
	if _, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step("CREATE TABLE x (id INT64, PRIMARY KEY (id))")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := commitTx(t.Context(), l, tx, l.adj.Commit); err != nil {
		t.Fatalf("the commit of the EMIT = %v, want nil", err)
	}
	if n := eventCount(t, l, tenant.Key{}, "SELECT * FROM s"); n != 1 {
		t.Errorf("the stream has %d events, want 1", n)
	}
}

// The RETURNING of an EMIT in an interactive transaction cannot read _seq,
// _emitted_at, _visible_at, or _caused_by, which the commit gives: the
// statement fails with INVALID_REQUEST. It can read _event_id, and the
// commit gives the event that ID and its _seq.
func TestAnInteractiveEmitReturnsWhatItKnowsBeforeTheCommit(t *testing.T) {
	e := newEnv(t, true)
	l := e.start(t, &fixedClock{t0})
	if _, err := executeTx(l, t.Context(), tenant.Key{}, []Step{step("CREATE STREAM s (type Nullable(STRING), payload Nullable(BYTES))")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	err := l.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
		_, err := it.Execute(step("EMIT INTO s (type, payload) VALUES ('e', X'00') RETURNING _seq + 1"))
		return Rollback, err
	})
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.InvalidRequest {
		t.Fatalf("RETURNING _seq + 1 = %v, want INVALID_REQUEST", err)
	}
	var got exec.Result
	err = l.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(i *Interactive) (End, error) {
		var err error
		got, err = i.Execute(step("EMIT INTO s (type, payload) VALUES ('e', X'00') RETURNING _event_id"))
		return Commit, err
	})
	if err != nil {
		t.Fatal(err)
	}
	stored := query(t, l, "SELECT _event_id, _seq FROM s")
	if len(got.Rows) != 1 || len(stored.Rows) != 1 || got.Rows[0][0].AsUUID() != stored.Rows[0][0].AsUUID() || stored.Rows[0][1].AsUint64() != 1 {
		t.Fatalf("the EMIT returned %v, and the stream has %v, want one event with its ID and the seq 1", got.Rows, stored.Rows)
	}
}
