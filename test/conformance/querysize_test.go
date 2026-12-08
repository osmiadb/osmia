package conformance

import (
	"maps"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"google.golang.org/protobuf/proto"
)

// sizedQuery returns a Query request whose Protobuf encoding has n bytes: a
// query of the table t whose parameter is a string of spaces.
func sizedQuery(t *testing.T, n int) *osmiav1.QueryRequest {
	t.Helper()
	pad := stringValue("")
	req := &osmiav1.QueryRequest{Sql: "SELECT * FROM t WHERE s = ?", Params: []*osmiav1.Value{pad}}
	for size := proto.Size(req); size != n; size = proto.Size(req) {
		grow := len(pad.GetStringValue()) + n - size
		if grow < 0 {
			t.Fatalf("no Query request of %d bytes: the request without a parameter has %d bytes", n, size)
		}
		pad.Kind = &osmiav1.Value_StringValue{StringValue: strings.Repeat(" ", grow)}
	}
	return req
}

// A Query request whose Protobuf encoding has exactly 64 MiB runs. One with
// a byte more fails with SIZE_LIMIT_EXCEEDED and limit=request, on both
// entry points, as a request of ExecuteTx does. The response of Query has no
// such limit: TestAQueryThatHoldsItsSnapshotPastTheLimitGetsSnapshotExpiredAfterItsRows
// gets a result over it.
func TestAQueryRequestOverTheSizeLimitFails(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("it checks Query, and its transactions only write the rows that the Query reads"),
		large:  true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, s STRING, PRIMARY KEY (id))"))
			if got, res := cl.query(t, sizedQuery(t, requestMaxBytes)); got.code != 0 || len(res.GetRows()) != 0 {
				t.Errorf("Query of %d bytes = %v, want a result with no row", requestMaxBytes, got)
			}
			got, _ := cl.query(t, sizedQuery(t, requestMaxBytes+1))
			if got.code != connect.CodeResourceExhausted || got.reason != "SIZE_LIMIT_EXCEEDED" || !maps.Equal(got.metadata, map[string]string{"limit": "request"}) {
				t.Errorf("Query of %d bytes = %v, want RESOURCE_EXHAUSTED with SIZE_LIMIT_EXCEEDED and limit=request", requestMaxBytes+1, got)
			}
		},
	})
}
