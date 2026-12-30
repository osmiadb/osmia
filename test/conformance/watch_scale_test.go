package conformance

import (
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/environment/clock"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func TestWatchScale10000AndStalledZeroWindowOLTPIsolation(t *testing.T) {
	parallel(t)
	if largeOnce() {
		t.Skip("set -args -large-all (without -race) to run the 10,000-watch scale test")
	}
	s := startIn(t, configSingleNode)
	admin := newClient(t, s, entryGRPC)
	admin.execDDL(t,
		sqlStep("CREATE TABLE watched (id INT64, v INT64, PRIMARY KEY (id))"),
		sqlStep("CREATE TABLE oltp (id INT64, v INT64, PRIMARY KEY (id))"),
	)
	var rows []string
	for i := range 20 {
		rows = append(rows, fmt.Sprintf("(%d, 0)", i))
	}
	admin.batch(t, sqlStep("INSERT INTO watched (id, v) VALUES "+strings.Join(rows, ", ")))

	// Dial 42 independent HTTP/2 connections (>= 40, MaxConcurrentStreams=256 per conn).
	const (
		numConns   = 42
		numWatches = 10_000
	)
	clients := make([]osmiav1connect.DatabaseServiceClient, numConns)
	for i := range numConns {
		var h2 http.Protocols
		h2.SetUnencryptedHTTP2(true)
		tr := &http.Transport{
			Protocols: &h2,
			HTTP2:     &http.HTTP2Config{StrictMaxConcurrentRequests: false},
		}
		t.Cleanup(tr.CloseIdleConnections)
		clients[i] = osmiav1connect.NewDatabaseServiceClient(connect.NewClient(connecthttp.NewTransport(
			&http.Client{Transport: tr},
			s.baseURL(),
			connecthttp.WithGRPC(),
		)))
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var (
		watching atomic.Int32
		changed  atomic.Int32
		mu       sync.Mutex
		firstErr error
	)
	recordErr := func(err error) {
		mu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		mu.Unlock()
	}

	w := testworkers.Start(numWatches, func(i int) error {
		cl := clients[i%numConns]
		id := i % 20
		st, err := cl.Watch(ctx, &osmiav1.WatchRequest{
			Sql: fmt.Sprintf("SELECT id, v FROM watched WHERE id = %d", id),
		})
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			recordErr(fmt.Errorf("watch %d open: %w", i, err))
			return err
		}
		defer func() { _ = st.Close() }()
		msg, err := st.Receive()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			recordErr(fmt.Errorf("watch %d initial: %w", i, err))
			return err
		}
		if msg.GetState() != osmiav1.WatchState_WATCH_STATE_WATCHING {
			err := fmt.Errorf("watch %d first frame = %+v, want WATCHING", i, msg)
			recordErr(err)
			return err
		}
		watching.Add(1)
		msg, err = st.Receive()
		if err == nil && msg.GetState() == osmiav1.WatchState_WATCH_STATE_CHANGED {
			changed.Add(1)
		}
		return nil
	})

	ready := procrunner.Until(60*time.Second, func() bool {
		mu.Lock()
		err := firstErr
		mu.Unlock()
		return err != nil || watching.Load() >= numWatches
	})
	mu.Lock()
	openErr := firstErr
	mu.Unlock()
	if !ready || openErr != nil {
		cancel()
		_ = w.Wait()
		t.Fatalf("failed opening 10,000 watches (reached %d, ready=%t): %v", watching.Load(), ready, openErr)
	}

	// Verify osmia_watches_active sums to 10,000 across shards, Phase 2 holds
	// zero QUERY slots and zero snapshots, and 10,001st Watch fails with
	// SERVER_BUSY (limit="watches_in_progress").
	if got := watchActiveTotal(t, s); got != numWatches {
		cancel()
		_ = w.Wait()
		t.Fatalf("osmia_watches_active sum = %v, want %d", got, numWatches)
	}
	if got := queriesActive(t, s, "QUERY"); got != 0 {
		cancel()
		_ = w.Wait()
		t.Fatalf(`osmia_queries_active{kind="QUERY"} with 10,000 parked watches = %v, want 0`, got)
	}
	if got := gauge(t, s, "osmia_snapshot_oldest_age_seconds"); got != 0 {
		cancel()
		_ = w.Wait()
		t.Fatalf("osmia_snapshot_oldest_age_seconds with 10,000 parked watches = %v, want 0", got)
	}
	busyOut := watchOutcome(t, admin, &osmiav1.WatchRequest{Sql: "SELECT id, v FROM watched WHERE id = 0"})
	wantError(t, "10,001st Watch", busyOut, connect.CodeResourceExhausted, "SERVER_BUSY", map[string]string{"limit": "watches_in_progress"})

	// Verify OLTP writes & Query stay responsive while all 10,000 Watches are parked.
	for i := range 20 {
		if out := admin.executeTx(t, &osmiav1.ExecuteTxRequest{
			Steps: []*osmiav1.SqlStep{sqlStep(fmt.Sprintf("INSERT INTO oltp (id, v) VALUES (%d, %d)", i, i))},
		}); out.code != 0 {
			cancel()
			_ = w.Wait()
			t.Fatalf("OLTP write %d while 10,000 watches active: %s", i, out)
		}
	}
	if qGot, qRes := admin.query(t, &osmiav1.QueryRequest{Sql: "SELECT COUNT(*) FROM oltp"}); qGot.code != 0 || len(qRes.GetRows()) != 1 {
		cancel()
		_ = w.Wait()
		t.Fatalf("OLTP query while 10,000 watches active: %s", qGot)
	}

	// Wake only watches on id = 0 (500 watches) via a single UPDATE.
	if out := admin.executeTx(t, &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{sqlStep("UPDATE watched SET v = 1 WHERE id = 0")},
	}); out.code != 0 {
		cancel()
		_ = w.Wait()
		t.Fatalf("wake UPDATE id=0: %s", out)
	}
	if !procrunner.Until(15*time.Second, func() bool { return changed.Load() >= 500 }) {
		cancel()
		_ = w.Wait()
		t.Fatalf("changed watches after UPDATE id=0 = %d, want 500", changed.Load())
	}

	// Cancel remaining 9,500 watches and verify clean release back to 0.
	cancel()
	if err := w.Wait(); err != nil {
		t.Fatalf("watch workers error: %v", err)
	}
	if !procrunner.Until(15*time.Second, func() bool { return watchActiveTotal(t, s) == 0 }) {
		t.Fatalf("osmia_watches_active did not return to 0, got %v", watchActiveTotal(t, s))
	}

	// Verify a stalled zero-window raw HTTP/2 Watch client releases its slot
	// after a post-dequeue CHANGED send stalls without starving OLTP, and a new
	// Watch opens cleanly afterwards.
	stalledConn, err := dialPostDequeueStalledWatch(s.addr, "SELECT id, v FROM watched WHERE id = 1")
	if err != nil {
		t.Fatalf("dialPostDequeueStalledWatch: %v", err)
	}
	defer func() { _ = stalledConn.Close() }()
	if !procrunner.Until(5*time.Second, func() bool { return watchActiveTotal(t, s) >= 1 }) {
		t.Fatalf("stalled zero-window Watch did not register; osmia_watches_active=%v", watchActiveTotal(t, s))
	}
	// Dequeue the stalled Watch via UPDATE so CHANGED blocks inside server Send.
	if out := admin.executeTx(t, &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{sqlStep("UPDATE watched SET v = 2 WHERE id = 1")},
	}); out.code != 0 {
		t.Fatalf("dequeue UPDATE id=1: %s", out)
	}
	if !procrunner.Until(5*time.Second, func() bool { return watchActiveTotal(t, s) == 0 }) {
		t.Fatalf("dequeued zero-window Watch did not leave osmia_watches_active; got=%v", watchActiveTotal(t, s))
	}
	// OLTP write still succeeds immediately while the zero-window client blocks server Send.
	if out := admin.executeTx(t, &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{sqlStep("INSERT INTO oltp (id, v) VALUES (999, 999)")},
	}); out.code != 0 {
		t.Fatalf("OLTP write with zero-window Watch stalled: %s", out)
	}
	// Wait for the server to abort the stalled post-dequeue CHANGED send with DEADLINE_EXCEEDED.
	if !procrunner.Until(15*time.Second, func() bool { return watchRPCCodeCount(t, s, "DEADLINE_EXCEEDED") >= 1 }) {
		_ = stalledConn.SetReadDeadline(clock.Deadline(clock.Monotonic().Add(200 * time.Millisecond)))
		buf := make([]byte, 256)
		extra, _ := stalledConn.Read(buf)
		t.Fatalf("stalled post-dequeue CHANGED Watch did not finish with DEADLINE_EXCEEDED; extra_bytes=%d hex=%x rpc=%v watch_events=%v active=%v",
			extra, buf[:extra],
			endpointsScrape(t, s)["osmia_rpc_requests_total"].GetMetric(),
			endpointsScrape(t, s)["osmia_watch_events_total"].GetMetric(),
			watchActiveTotal(t, s))
	}
	// Timed-out CHANGED must not increment osmia_watch_events_total (still 500).
	if got := watchEventsTotal(t, s); got != 500 {
		t.Fatalf("osmia_watch_events_total after stalled post-dequeue CHANGED timeout = %v, want 500", got)
	}
	// Verify slot recovery: a fresh Watch opens and receives CHANGED cleanly after the stalled client times out.
	wRec, stRec := openWatch(t, t.Context(), admin, &osmiav1.WatchRequest{Sql: "SELECT id, v FROM watched WHERE id = 2"})
	if wRec.GetState() != osmiav1.WatchState_WATCH_STATE_WATCHING {
		t.Fatalf("recovery Watch first frame = %+v, want WATCHING", wRec)
	}
	if out := admin.executeTx(t, &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{sqlStep("UPDATE watched SET v = 3 WHERE id = 2")},
	}); out.code != 0 {
		t.Fatalf("recovery UPDATE id=2: %s", out)
	}
	lastRec, outRec := awaitWatchEnd(t, stRec)
	if outRec.code != 0 || lastRec.GetState() != osmiav1.WatchState_WATCH_STATE_CHANGED {
		t.Fatalf("recovery Watch end = (%+v, %s), want OK CHANGED", lastRec, outRec)
	}
	if got := watchActiveTotal(t, s); got != 0 {
		t.Fatalf("osmia_watches_active after recovery Watch = %v, want 0", got)
	}
}

func queriesActive(t *testing.T, s *osmiaServer, kind string) float64 {
	t.Helper()
	var total float64
	for _, m := range endpointsScrape(t, s)["osmia_queries_active"].GetMetric() {
		for _, lp := range m.GetLabel() {
			if lp.GetName() == "kind" && lp.GetValue() == kind && m.GetGauge() != nil {
				total += m.GetGauge().GetValue()
			}
		}
	}
	return total
}

func watchRPCCodeCount(t *testing.T, s *osmiaServer, code string) float64 {
	t.Helper()
	var total float64
	for _, m := range endpointsScrape(t, s)["osmia_rpc_requests_total"].GetMetric() {
		var isWatch, isCode bool
		for _, lp := range m.GetLabel() {
			if lp.GetName() == "method" && lp.GetValue() == "Watch" {
				isWatch = true
			}
			if lp.GetName() == "grpc_code" && lp.GetValue() == code {
				isCode = true
			}
		}
		if isWatch && isCode && m.GetCounter() != nil {
			total += m.GetCounter().GetValue()
		}
	}
	return total
}

func watchEventsTotal(t *testing.T, s *osmiaServer) float64 {
	t.Helper()
	var sum float64
	for _, m := range endpointsScrape(t, s)["osmia_watch_events_total"].GetMetric() {
		if m.GetCounter() != nil {
			sum += m.GetCounter().GetValue()
		}
	}
	return sum
}

func watchActiveTotal(t *testing.T, s *osmiaServer) float64 {
	t.Helper()
	var sum float64
	for _, m := range endpointsScrape(t, s)["osmia_watches_active"].GetMetric() {
		if m.GetGauge() != nil {
			sum += m.GetGauge().GetValue()
		}
	}
	return sum
}

// dialPostDequeueStalledWatch opens a raw HTTP/2 Watch stream with the default
// window so the initial WATCHING frame arrives, then sets INITIAL_WINDOW_SIZE
// to 0 and waits for the server's SETTINGS ACK so the subsequent CHANGED frame
// blocks inside HTTP/2 flow control on the server.
func dialPostDequeueStalledWatch(addr, sql string) (net.Conn, error) {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return nil, err
	}
	if _, err := conn.Write([]byte("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")); err != nil {
		_ = conn.Close()
		return nil, err
	}
	if err := writeH2Frame(conn, 0x4, 0, 0, nil); err != nil {
		_ = conn.Close()
		return nil, err
	}
	var hpack []byte
	hpack = append(hpack, 0x83) // :method POST (static index 3)
	hpack = append(hpack, 0x86) // :scheme http (static index 6)
	hpack = appendHPACKIndexedLiteral(hpack, 4, "/osmia.v1.DatabaseService/Watch")
	hpack = appendHPACKIndexedLiteral(hpack, 1, addr)
	hpack = appendHPACKLiteral(hpack, "content-type", "application/grpc")
	hpack = appendHPACKLiteral(hpack, "te", "trailers")
	if err := writeH2Frame(conn, 0x1, 0x4, 1, hpack); err != nil { // HEADERS, END_HEADERS
		_ = conn.Close()
		return nil, err
	}
	body, err := proto.Marshal(&osmiav1.WatchRequest{Sql: sql})
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	data := make([]byte, 5+len(body))
	binary.BigEndian.PutUint32(data[1:5], uint32(len(body)))
	copy(data[5:], body)
	if err := writeH2Frame(conn, 0x0, 0x1, 1, data); err != nil { // DATA, END_STREAM
		_ = conn.Close()
		return nil, err
	}
	if err := conn.SetReadDeadline(clock.Deadline(clock.Monotonic().Add(10 * time.Second))); err != nil {
		_ = conn.Close()
		return nil, err
	}
	gotWatching := false
	sentZero := false
	for {
		typ, flags, streamID, payload, rerr := readH2Frame(conn)
		if rerr != nil {
			_ = conn.Close()
			return nil, rerr
		}
		if typ == 0x4 && flags&0x1 == 0 { // server SETTINGS -> ACK
			if err := writeH2Frame(conn, 0x4, 0x1, 0, nil); err != nil {
				_ = conn.Close()
				return nil, err
			}
			continue
		}
		if typ == 0x0 && streamID == 1 && len(payload) > 0 && !gotWatching {
			gotWatching = true
			settingsPayload := make([]byte, 6)
			binary.BigEndian.PutUint16(settingsPayload[0:2], 0x4)
			binary.BigEndian.PutUint32(settingsPayload[2:6], 0)
			if err := writeH2Frame(conn, 0x4, 0, 0, settingsPayload); err != nil {
				_ = conn.Close()
				return nil, err
			}
			sentZero = true
			continue
		}
		if typ == 0x4 && flags&0x1 != 0 && sentZero {
			_ = conn.SetReadDeadline(time.Time{})
			return conn, nil
		}
	}
}

func readH2Frame(conn net.Conn) (typ, flags byte, streamID uint32, payload []byte, err error) {
	var hdr [9]byte
	if _, err := readFull(conn, hdr[:]); err != nil {
		return 0, 0, 0, nil, err
	}
	n := int(hdr[0])<<16 | int(hdr[1])<<8 | int(hdr[2])
	typ = hdr[3]
	flags = hdr[4]
	streamID = binary.BigEndian.Uint32(hdr[5:9]) & 0x7fffffff
	if n > 0 {
		payload = make([]byte, n)
		if _, err := readFull(conn, payload); err != nil {
			return 0, 0, 0, nil, err
		}
	}
	return typ, flags, streamID, payload, nil
}

func readFull(conn net.Conn, buf []byte) (int, error) {
	off := 0
	for off < len(buf) {
		n, err := conn.Read(buf[off:])
		off += n
		if err != nil {
			return off, err
		}
	}
	return off, nil
}

func writeH2Frame(conn net.Conn, typ, flags byte, streamID uint32, payload []byte) error {
	hdr := make([]byte, 9)
	hdr[0] = byte(len(payload) >> 16)
	hdr[1] = byte(len(payload) >> 8)
	hdr[2] = byte(len(payload))
	hdr[3] = typ
	hdr[4] = flags
	binary.BigEndian.PutUint32(hdr[5:9], streamID&0x7fffffff)
	if _, err := conn.Write(hdr); err != nil {
		return err
	}
	if len(payload) > 0 {
		_, err := conn.Write(payload)
		return err
	}
	return nil
}

func appendHPACKIndexedLiteral(dst []byte, idx byte, val string) []byte {
	dst = append(dst, idx) // without indexing, 4-bit prefix static index
	dst = append(dst, byte(len(val)))
	return append(dst, val...)
}

func appendHPACKLiteral(dst []byte, name, val string) []byte {
	dst = append(dst, 0x00)
	dst = append(dst, byte(len(name)))
	dst = append(dst, name...)
	dst = append(dst, byte(len(val)))
	return append(dst, val...)
}
