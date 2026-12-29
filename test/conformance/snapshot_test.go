package conformance

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// The tests in this file hold a snapshot up to its limit and past it. They
// stop the clock of the server, and then move it by exact amounts: the
// virtual clock of TestService on --in-memory, and the clock of the
// operating system through the control connection on a disk.

// faultOSClock is the clock fault of the test-only build that the clock
// request moves: the clock of the operating system, as the server reads it.
const faultOSClock = "os_clock"

// clockStart is the time at which the tests stop the clock of the server.
// It is after the leader time of every entry that a server of the tests
// wrote before, so the server takes the next snapshot at this time.
const clockStart = "2100-01-01T00:00:00Z"

// snapshotHoldMax is the longest time for which a transaction or a query
// holds its snapshot.
const snapshotHoldMax = 5 * time.Minute

// stopClock stops the clock of the server at clockStart through the
// control connection, and returns the function that moves the clock of the
// server forward by d: the virtual clock on --in-memory, through cl, and the
// clock of the operating system on a disk. On --in-memory, the virtual clock
// still follows later moves of the clock of the operating system.
func stopClock(t *testing.T, cf configuration, cl *client, control func(string)) func(d time.Duration) {
	t.Helper()
	control(`{"op":"clock","name":"` + faultOSClock + `","set":"` + clockStart + `"}`)
	return func(d time.Duration) {
		t.Helper()
		if cf != configInMemory {
			control(`{"op":"clock","name":"` + faultOSClock + `","advance":"` + d.String() + `"}`)
			return
		}
		res, err := cl.test.AdvanceClock(t.Context(), &osmiav1.AdvanceClockRequest{Delta: durationpb.New(d)})
		// The time in the response depends on the time at which the test
		// stopped the clock, so the runner does not compare it.
		if o := outcomeOf(t, "AdvanceClock", res, err); o.code != 0 {
			t.Fatalf("AdvanceClock by %s = %v, want a response", d, o)
		}
	}
}

// stopAndFreezeClock is stopClock for a test that asserts the age of a
// snapshot or the limit of its hold exactly. On --in-memory, it also freezes
// the virtual clock, so the age moves only by the returned function.
func stopAndFreezeClock(t *testing.T, cf configuration, cl *client, control func(string)) func(d time.Duration) {
	t.Helper()
	advance := stopClock(t, cf, cl, control)
	if cf == configInMemory {
		res, err := cl.test.FreezeClock(t.Context(), &osmiav1.FreezeClockRequest{})
		if o := outcomeOf(t, "FreezeClock", res, err); o.code != 0 {
			t.Fatalf("FreezeClock = %v, want a response", o)
		}
	}
	return advance
}

// A batch that holds its snapshot for the limit commits. One that holds it
// 1 ns longer fails with SNAPSHOT_EXPIRED, writes nothing, and does not run
// again. Each batch waits at the hold point while the clock moves.
func TestABatchThatHoldsItsSnapshotPastTheLimitGetsSnapshotExpired(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("it holds a batch at a point of the path of a batch, and counts the metrics of BATCH_TX"),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))
			advance := stopAndFreezeClock(t, c.configuration, cl, control)
			holdAlive := snapshotHoldMax
			if c.configuration != configInMemory {
				holdAlive = 290 * time.Second
			}
			got, _ := heldBatch(t, cl, control, sqlBatch("INSERT INTO t (id) VALUES (1)"), func() { advance(holdAlive) })
			if got.code != 0 {
				t.Fatalf("a batch that held its snapshot for the limit = %v, want its results", got)
			}
			got, _ = heldBatch(t, cl, control, sqlBatch("INSERT INTO t (id) VALUES (2)"), func() { advance(snapshotHoldMax + time.Nanosecond) })
			if got.code != connect.CodeResourceExhausted || got.reason != "SNAPSHOT_EXPIRED" || len(got.metadata) != 0 {
				t.Fatalf("a batch that held its snapshot past the limit = %v, want RESOURCE_EXHAUSTED with SNAPSHOT_EXPIRED and no metadata", got)
			}
			q, res := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM t"})
			if want := int64Rows(1); q.code != 0 || !proto.Equal(&osmiav1.ResultSet{Rows: res.GetRows()}, &osmiav1.ResultSet{Rows: want}) {
				t.Errorf("t has the rows %v after the batches, want %v", res.GetRows(), want)
			}
			if n := batchTxCounts(t, s); n.conflicts != 0 || n.commits != 2 {
				t.Errorf("the metrics count %v commits and %v conflicts, want 2 commits and no conflict", n.commits, n.conflicts)
			}
		},
	})
}

// osmia_snapshot_oldest_age_seconds gives the leader time since the leader
// took the oldest live snapshot. It reaches the limit with the snapshot,
// and is 0 when no snapshot lives. A batch holds its snapshot at the hold
// point while the clock moves.
func TestTheMetricOfTheOldestSnapshotShowsItsAge(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			const name = "osmia_snapshot_oldest_age_seconds"
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))
			if age := gauge(t, s, name); age != 0 {
				t.Fatalf("with no live snapshot, %s = %v, want 0", name, age)
			}
			advance := stopAndFreezeClock(t, c.configuration, cl, control)
			checkAge := func(label string, got float64, adv time.Duration) {
				t.Helper()
				want := adv.Seconds()
				if c.configuration == configInMemory {
					if got != want {
						t.Errorf("%s, %s = %v, want %v", label, name, got, want)
					}
					return
				}
				if got < want || got > want+10 {
					t.Errorf("%s, %s = %v, want in [%v, %v]", label, name, got, want, want+10)
				}
			}
			lastStep := time.Minute
			if c.configuration != configInMemory {
				lastStep = 50 * time.Second
			}
			got, _ := heldTx(t, cl, control, sqlBatch("INSERT INTO t (id) VALUES (1)"), func() {
				advance(4 * time.Minute)
				checkAge("with a snapshot held for 4 minutes", gauge(t, s, name), 4*time.Minute)
				advance(lastStep)
				checkAge("with a snapshot held for the limit", gauge(t, s, name), 4*time.Minute+lastStep)
			})
			if got.code != 0 {
				t.Fatalf("a batch that held its snapshot for the limit = %v, want its results", got)
			}
			if age := gauge(t, s, name); age != 0 {
				t.Errorf("after the commit of the batch, %s = %v, want 0", name, age)
			}
		},
	})
}

// osmia_catalog_versions counts the catalog versions whose decoded catalog
// the leader keeps: the newest one, and each one that a live snapshot holds.
// A batch holds its snapshot of the old catalog at the hold point, while
// another batch changes the catalog and a query reads the new one. The
// leader then keeps both versions. When the held batch ends, it keeps only
// the newest one.
func TestTheMetricOfTheCatalogVersionsCountsTheKeptVersions(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			const name = "osmia_catalog_versions"
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))
			if n := gauge(t, s, name); n != 1 {
				t.Fatalf("after a batch, %s = %v, want 1: the newest version", name, n)
			}
			got, _ := heldTx(t, cl, control, sqlBatch("INSERT INTO t (id) VALUES (1)"), func() {
				cl.execDDL(t, sqlStep("CREATE TABLE u (id INT64, PRIMARY KEY (id))"))
				if q, _ := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM u"}); q.code != 0 {
					t.Fatalf("a query of u = %v, want its rows", q)
				}
				if n := gauge(t, s, name); n != 2 {
					t.Errorf("while a transaction holds a snapshot of the catalog before a change, after a query of the new catalog, %s = %v, want 2", name, n)
				}
			})
			if got.code != 0 {
				t.Fatalf("the held batch = %v, want its results", got)
			}
			if n := gauge(t, s, name); n != 1 {
				t.Errorf("after the end of the held batch, %s = %v, want 1: the newest version", name, n)
			}
		},
	})
}

// The rows of the table of the tests of Query: bigRows rows of bigRowBytes
// bytes each. Their total is over the limit of the size of a response that
// is not a Query, and much more than the client and the network hold while
// the client does not read.
const (
	bigRowBytes  = 1 << 20
	bigRows      = 66
	bigRowsBatch = 16
)

// bigRow returns the string of the row id of the table of the tests.
func bigRow(id int64) string { return strings.Repeat(string(rune('a'+id%26)), bigRowBytes) }

// fillBig creates the table t, and inserts the rows of the tests with the
// ids from 1 up to bigRows.
func fillBig(t *testing.T, cl *client) {
	t.Helper()
	cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, s STRING, PRIMARY KEY (id))"))
	for first := int64(1); first <= bigRows; first += bigRowsBatch {
		var steps []*osmiav1.SqlStep
		for id := first; id < first+bigRowsBatch && id <= bigRows; id++ {
			steps = append(steps, sqlStep("INSERT INTO t (id, s) VALUES ($p1, $p2)", int64Value(id), stringValue(bigRow(id))))
		}
		cl.batch(t, steps...)
	}
}

// newSmallBufferClient returns a client of s through e, as newClient does,
// that buffers little of a response that it does not read: 64 KiB of the
// window of HTTP/2, and 64 KiB of the receive buffer of TCP. So the server
// waits for the client to read after a few of the parts of a large Query.
func newSmallBufferClient(t *testing.T, s *osmiaServer, e entryPoint) *client {
	t.Helper()
	const window = 64 << 10
	var protocols http.Protocols
	opts := []connecthttp.Option{connecthttp.WithReadMaxBytes(clientReadMaxBytes)}
	switch e {
	case entryGRPC:
		protocols.SetUnencryptedHTTP2(true)
		opts = append(opts, connecthttp.WithGRPC())
	case entryHTTPJSON:
		protocols.SetHTTP1(true)
		opts = append(opts, connecthttp.WithProtoJSON())
	default:
		t.Fatalf("no client for the entry point %q", e)
	}
	var d net.Dialer
	tr := &http.Transport{
		Protocols:      &protocols,
		HTTP2:          &http.HTTP2Config{MaxReceiveBufferPerStream: window, MaxReceiveBufferPerConnection: window},
		ReadBufferSize: window,
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, err := d.DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			tcp, ok := conn.(*net.TCPConn)
			if !ok {
				return conn, nil
			}
			if err := tcp.SetReadBuffer(window); err != nil {
				return nil, errors.Join(err, conn.Close())
			}
			return conn, nil
		},
	}
	t.Cleanup(tr.CloseIdleConnections)
	cc := newConnectClientWith(t, connecthttp.NewTransport(&http.Client{Transport: tr}, s.baseURL(), opts...), auditInterceptor(t, e, true))
	return &client{db: osmiav1connect.NewDatabaseServiceClient(cc), test: osmiav1connect.NewTestServiceClient(cc), srv: s, mode: modeOf(t)}
}

// bigQuery is a Query of the rows of the table of the tests, in the order
// of their ids. The test reads its parts one at a time, and checks each row
// as it arrives, so it does not hold the whole result.
type bigQuery struct {
	stream osmiav1connect.DatabaseServiceQueryClientStream
	// columns are the columns of the first part.
	columns []*osmiav1.Column
	// rows is the number of the rows that arrived, parts is the number of
	// the parts, and bytes is the size of the parts in Protobuf.
	rows, parts, bytes int
}

// startBigQuery starts the Query sql through cl, and reads its first part.
func startBigQuery(t *testing.T, cl *client, sql string) *bigQuery {
	t.Helper()
	stream, err := cl.db.Query(t.Context(), &osmiav1.QueryRequest{Sql: sql})
	if err != nil {
		t.Fatalf("Query %q: %v", sql, err)
	}
	q := &bigQuery{stream: stream}
	t.Cleanup(func() {
		if err := stream.Close(); err != nil {
			t.Errorf("close the stream of Query: %v", err)
		}
	})
	if err := q.next(t); err != nil {
		t.Fatalf("the first part of Query %q: %v", sql, err)
	}
	return q
}

// next reads the next part, and checks that its rows are the next rows of
// the table, from the id 1. It returns io.EOF after the last part, and the
// error of the Query.
func (q *bigQuery) next(t *testing.T) error {
	t.Helper()
	part, err := q.stream.Receive()
	if err != nil {
		return err
	}
	if q.parts == 0 {
		q.columns = part.GetColumns()
	}
	q.parts++
	q.bytes += proto.Size(part)
	for _, r := range part.GetRows() {
		q.rows++
		id := int64(q.rows)
		want := &osmiav1.Row{Values: []*osmiav1.Value{int64Value(id), stringValue(bigRow(id))}}
		if !proto.Equal(r, want) {
			t.Fatalf("row %d of the result is not the row with the id %d of the table", q.rows, id)
		}
	}
	return nil
}

// rest reads the parts after the first, and returns the outcome of the
// Query. The outcome of a Query that ends with no error has the columns,
// and not the rows, which the test checked as they arrived.
func (q *bigQuery) rest(t *testing.T) outcome {
	t.Helper()
	for {
		err := q.next(t)
		if errors.Is(err, io.EOF) {
			return record(t, "Query", &osmiav1.QueryResponse{Columns: q.columns}, nil)
		}
		if err != nil {
			return record(t, "Query", nil, err)
		}
	}
}

// A Query reads one snapshot, and sends its result in parts. The result has
// no limit of size: a result over the limit of the other responses arrives
// whole. A Query that holds its snapshot for the limit gets every row of its
// snapshot, without the row that a batch inserted meanwhile. One that holds
// it 1 ns longer gets the first rows of the result, and then
// SNAPSHOT_EXPIRED. The client reads the first part, and then stops while
// the clock moves. By the flow control, the server stops its scan
// meanwhile, so the scan meets the limit when the client reads on. A new
// Query that starts after the last row that arrived reads the rest, on a
// new snapshot that has the rows inserted after the first Query began.
func TestAQueryThatHoldsItsSnapshotPastTheLimitGetsSnapshotExpiredAfterItsRows(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("it checks Query, and its transactions only write the rows that the Query reads"),
		large:  true,
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			fillBig(t, cl)
			advance := stopAndFreezeClock(t, c.configuration, cl, control)
			slow := newSmallBufferClient(t, s, c.entryPoint)

			q := startBigQuery(t, slow, "SELECT * FROM t")
			cl.batch(t, sqlStep("INSERT INTO t (id, s) VALUES ($p1, 'during')", int64Value(bigRows+1)))
			holdAlive := snapshotHoldMax
			if c.configuration != configInMemory {
				holdAlive = 290 * time.Second
			}
			advance(holdAlive)
			if got := q.rest(t); got.code != 0 || q.rows != bigRows {
				t.Fatalf("a Query that held its snapshot for the limit = %v after %d rows, want all %d rows", got, q.rows, bigRows)
			}
			if q.parts < 2 || q.bytes <= responseMaxBytes {
				t.Errorf("the Query sent %d bytes in %d parts, want more than %d bytes in more than one part", q.bytes, q.parts, responseMaxBytes)
			}
			// The result of Query has no limit, so a result of any size
			// arrives, also one over the limit of the other responses.

			q = startBigQuery(t, slow, "SELECT * FROM t")
			first := q.rows
			advance(snapshotHoldMax + time.Nanosecond)
			got := q.rest(t)
			if got.code != connect.CodeResourceExhausted || got.reason != "SNAPSHOT_EXPIRED" || len(got.metadata) != 0 {
				t.Fatalf("a Query that held its snapshot past the limit = %v after %d rows, want RESOURCE_EXHAUSTED with SNAPSHOT_EXPIRED and no metadata", got, q.rows)
			}
			if q.rows < first || q.rows >= bigRows {
				t.Errorf("the Query past the limit sent %d rows before its error, want the first part of %d rows and fewer than all %d", q.rows, first, bigRows)
			}

			cl.batch(t, sqlStep("INSERT INTO t (id, s) VALUES ($p1, 'after')", int64Value(bigRows+2)))
			stream, err := cl.db.Query(t.Context(), &osmiav1.QueryRequest{Sql: "SELECT id FROM t WHERE id > $p1", Params: paramsOf(int64Value(int64(q.rows)))})
			if err != nil {
				t.Fatalf("the Query after the last row that arrived: %v", err)
			}
			var ids []*osmiav1.Row
			for err == nil {
				var part *osmiav1.QueryResponse
				if part, err = stream.Receive(); err == nil {
					ids = append(ids, part.GetRows()...)
				}
			}
			if err := stream.Close(); err != nil {
				t.Errorf("close the stream of Query: %v", err)
			}
			want := make([]int64, 0, bigRows+2-q.rows)
			for id := int64(q.rows + 1); id <= bigRows+2; id++ {
				want = append(want, id)
			}
			if !errors.Is(err, io.EOF) || !proto.Equal(&osmiav1.ResultSet{Rows: ids}, &osmiav1.ResultSet{Rows: int64Rows(want...)}) {
				t.Errorf("the Query after the last row that arrived = %v with %d rows, want the ids from %d up to %d", err, len(ids), q.rows+1, bigRows+2)
			}
		},
	})
}
