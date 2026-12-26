package boot

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"runtime"
	"strings"
	"testing"
	"testing/synctest"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"
)

func metricValueOf(body, name string) string {
	prefix := name + " "
	for line := range strings.SplitSeq(body, "\n") {
		if v, ok := strings.CutPrefix(line, prefix); ok {
			return v
		}
	}
	return ""
}

func TestBlockedQueryStreamDoesNotStallHeavyAggregate(t *testing.T) {
	prev := runtime.GOMAXPROCS(2)
	defer runtime.GOMAXPROCS(prev)
	synctest.Test(t, func(t *testing.T) {
		var stallLn *writeStallListener
		env := startAuthBootEnvWith(t, authBootOptions{
			inMemory: true,
			dir:      "memdata",
			noAuth:   true,
			wrapListener: func(ln net.Listener) net.Listener {
				stallLn = &writeStallListener{Listener: ln}
				return stallLn
			},
		})
		defer env.stop()

		var h2 http.Protocols
		h2.SetUnencryptedHTTP2(true)
		newClient := func() (osmiav1connect.DatabaseServiceClient, func()) {
			tr := &http.Transport{
				Protocols: &h2,
				DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
					return env.ln.Dial(ctx)
				},
			}
			cl := osmiav1connect.NewDatabaseServiceClient(connect.NewClient(connecthttp.NewTransport(
				&http.Client{Transport: tr},
				"http://pipe",
				connecthttp.WithGRPC(),
			)))
			return cl, tr.CloseIdleConnections
		}
		adminCl, closeAdmin := newClient()
		streamCl, closeStream := newClient()
		defer func() {
			stallLn.resumeAll()
			closeStream()
			closeAdmin()
		}()

		mustCatalogTx(t, adminCl, "CREATE TABLE big (id INT64, payload STRING, PRIMARY KEY (id))")
		const totalRows = 12000
		const batchSize = 500
		payload := strings.Repeat("p", 150)
		for off := 0; off < totalRows; off += batchSize {
			var b strings.Builder
			b.WriteString("INSERT INTO big (id, payload) VALUES ")
			for i := range batchSize {
				if i > 0 {
					b.WriteString(", ")
				}
				fmt.Fprintf(&b, "(%d, '%s')", off+i+1, payload)
			}
			if _, err := adminCl.ExecuteTx(t.Context(), &osmiav1.ExecuteTxRequest{
				Steps: []*osmiav1.SqlStep{{Sql: b.String()}},
			}); err != nil {
				t.Fatalf("ExecuteTx batch at %d: %v", off, err)
			}
		}

		// Warm up streamCl's HTTP/2 connection so we capture its server-side conn.
		warm, err := streamCl.Query(t.Context(), &osmiav1.QueryRequest{Sql: "SELECT 1"})
		if err != nil {
			t.Fatalf("warmup Query: %v", err)
		}
		for {
			if _, rerr := warm.Receive(); rerr != nil {
				break
			}
		}
		_ = warm.Close()
		stallLn.mu.Lock()
		var streamSrvConn *writeStallConn
		if len(stallLn.conns) > 0 {
			streamSrvConn = stallLn.conns[len(stallLn.conns)-1]
		}
		stallLn.mu.Unlock()
		if streamSrvConn == nil {
			t.Fatal("missing server-side writeStallConn for streamCl")
		}

		// Pause writes on streamCl's server connection so queryParts.send blocks
		// inside stream.Send after crossing queryPartBytes (and HeavyAfter).
		streamSrvConn.PauseWrites()
		q1Ctx, q1Cancel := context.WithCancel(t.Context())
		q1Done := make(chan struct{})
		go func() {
			defer close(q1Done)
			st, err := streamCl.Query(q1Ctx, &osmiav1.QueryRequest{Sql: "SELECT id, payload FROM big"})
			if err != nil {
				return
			}
			for {
				if _, rerr := st.Receive(); rerr != nil {
					break
				}
			}
			_ = st.Close()
		}()

		synctest.Wait()
		m := scrapeWatchMetrics(t, env.reg)
		if got := metricValueOf(m, "osmia_heavy_statement_seats"); got != "1" {
			t.Fatalf("osmia_heavy_statement_seats = %q, want 1", got)
		}
		if got := metricValueOf(m, "osmia_heavy_statements_running"); got != "0" {
			t.Fatalf("osmia_heavy_statements_running while blocked in stream.Send = %q, want 0", got)
		}
		active := false
		sq, serr := adminCl.Query(t.Context(), &osmiav1.QueryRequest{Sql: "SELECT statement FROM system.queries"})
		if serr != nil {
			t.Fatalf("query system.queries: %v", serr)
		}
		var seenStmts []string
		for {
			msg, rerr := sq.Receive()
			if rerr != nil {
				break
			}
			for _, row := range msg.GetRows() {
				if len(row.GetValues()) == 1 {
					s := row.GetValues()[0].GetStringValue()
					seenStmts = append(seenStmts, s)
					if strings.Contains(s, "SELECT id, payload FROM big") {
						active = true
					}
				}
			}
		}
		_ = sq.Close()
		if !active {
			t.Fatalf("client 1 is not active in system.queries while blocked (saw %v)\nmetrics:\n%s", seenStmts, m)
		}

		// Client 2 runs a heavy aggregate on the single seat while client 1 remains blocked.
		q2, err := adminCl.Query(t.Context(), &osmiav1.QueryRequest{Sql: "SELECT count(*) FROM big"})
		if err != nil {
			t.Fatalf("client 2 Query: %v", err)
		}
		var count uint64
		for {
			msg, rerr := q2.Receive()
			if rerr != nil {
				break
			}
			for _, row := range msg.GetRows() {
				if len(row.GetValues()) == 1 {
					count = uint64(row.GetValues()[0].GetInt64Value())
				}
			}
		}
		_ = q2.Close()
		if count != totalRows {
			t.Fatalf("client 2 count = %d, want %d", count, totalRows)
		}

		q1Cancel()
		streamSrvConn.ResumeWrites()
		<-q1Done
		synctest.Wait()

		after := scrapeWatchMetrics(t, env.reg)
		if got := metricValueOf(after, "osmia_heavy_statements_running"); got != "0" {
			t.Errorf("after running = %q, want 0", got)
		}
		if got := metricValueOf(after, "osmia_heavy_statements_waiting"); got != "0" {
			t.Errorf("after waiting = %q, want 0", got)
		}
	})
}
