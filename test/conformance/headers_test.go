package conformance

import (
	"errors"
	"io"
	"strconv"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

const (
	catalogVersionHeader    = "x-osmia-catalog-version"
	minCatalogVersionHeader = "x-osmia-min-catalog-version"
)

// execTxWithHeaders sends ExecuteTx with optional x-osmia-min-catalog-version
// values and returns the outcome, response, and response header values for
// x-osmia-catalog-version.
func (c *client) execTxWithHeaders(t *testing.T, req *osmiav1.ExecuteTxRequest, minVersions ...string) (outcome, *osmiav1.ExecuteTxResponse, []string) {
	t.Helper()
	ctx, info := connect.NewClientContext(t.Context())
	for _, v := range minVersions {
		info.RequestHeader().Add(minCatalogVersionHeader, v)
	}
	res, err := c.rawTx(ctx, req)
	return record(t, "ExecuteTx", res, err), res, info.ResponseHeader().Values(catalogVersionHeader)
}

// queryWithHeaders sends Query with optional x-osmia-min-catalog-version
// values and returns the outcome and response.
func (c *client) queryWithHeaders(t *testing.T, req *osmiav1.QueryRequest, minVersions ...string) (outcome, *osmiav1.QueryResponse) {
	t.Helper()
	ctx, info := connect.NewClientContext(t.Context())
	for _, v := range minVersions {
		info.RequestHeader().Add(minCatalogVersionHeader, v)
	}
	all := &osmiav1.QueryResponse{}
	stream, err := c.db.Query(ctx, req)
	if err != nil {
		return record(t, "Query", nil, err), all
	}
	for first := true; ; first = false {
		part, err := stream.Receive()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			if cerr := stream.Close(); cerr != nil {
				t.Fatalf("close Query stream: %v", cerr)
			}
			return record(t, "Query", nil, err), all
		}
		if first {
			all.Columns = part.GetColumns()
		}
		all.Rows = append(all.Rows, part.GetRows()...)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("close Query stream: %v", err)
	}
	return record(t, "Query", all, nil), all
}

func parseCatalogVersionHeader(t *testing.T, what string, vals []string) uint64 {
	t.Helper()
	if len(vals) != 1 {
		t.Fatalf("%s: %s header values = %v, want exactly 1", what, catalogVersionHeader, vals)
	}
	v, err := strconv.ParseUint(vals[0], 10, 64)
	if err != nil || v == 0 {
		t.Fatalf("%s: %s header = %q, want positive base-10 uint64 (%v)", what, catalogVersionHeader, vals[0], err)
	}
	return v
}

// TestCatalogVersionHeaderOnDDLAndReplays verifies x-osmia-catalog-version
// emission across gRPC and HTTP/JSON for normal DDL, IF NOT EXISTS / IF EXISTS
// no-op DDL, idempotent DDL replays, and non-DDL batches, and its absence on
// failed DDL.
func TestCatalogVersionHeaderOnDDLAndReplays(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("DDL and response headers are tested on ExecuteTx"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)

			// 1. Normal DDL emits strictly increasing x-osmia-catalog-version.
			got, _, hdrs := cl.execTxWithHeaders(t, sqlBatch("CREATE TABLE h_t1 (id INT64, PRIMARY KEY (id))"))
			if got.code != 0 {
				t.Fatalf("CREATE TABLE h_t1 = %v", got)
			}
			v1 := parseCatalogVersionHeader(t, "CREATE TABLE h_t1", hdrs)

			// 2. Non-DDL ExecuteTx emits the catalog version that it read.
			got, _, hdrs = cl.execTxWithHeaders(t, sqlBatch("INSERT INTO h_t1 (id) VALUES (1)", "SELECT id FROM h_t1"))
			if got.code != 0 {
				t.Fatalf("non-DDL ExecuteTx = %v", got)
			}
			if v := parseCatalogVersionHeader(t, "non-DDL ExecuteTx", hdrs); v != v1 {
				t.Errorf("non-DDL ExecuteTx catalog version = %d, want %d", v, v1)
			}

			// 3. Failed DDL emits no x-osmia-catalog-version header.
			got, _, hdrs = cl.execTxWithHeaders(t, sqlBatch("CREATE TABLE h_t1 (id INT64, PRIMARY KEY (id))"))
			wantError(t, "duplicate CREATE TABLE h_t1", got, connect.CodeAlreadyExists, "OBJECT_ALREADY_EXISTS",
				map[string]string{"objectType": "TABLE", "objectName": "public.h_t1", "stepIndex": "0"})
			if len(hdrs) != 0 {
				t.Errorf("failed DDL emitted %s = %v, want none", catalogVersionHeader, hdrs)
			}

			// 4. IF NOT EXISTS and IF EXISTS no-op DDL emit Meta's current catalog_version.
			got, _, hdrs = cl.execTxWithHeaders(t, sqlBatch("CREATE TABLE IF NOT EXISTS h_t1 (id INT64, PRIMARY KEY (id))"))
			if got.code != 0 {
				t.Fatalf("CREATE TABLE IF NOT EXISTS h_t1 = %v", got)
			}
			if vNoop := parseCatalogVersionHeader(t, "IF NOT EXISTS no-op", hdrs); vNoop != v1 {
				t.Errorf("IF NOT EXISTS no-op catalog version = %d, want current %d", vNoop, v1)
			}

			got, _, hdrs = cl.execTxWithHeaders(t, sqlBatch("DROP TABLE IF EXISTS h_missing"))
			if got.code != 0 {
				t.Fatalf("DROP TABLE IF EXISTS h_missing = %v", got)
			}
			if vNoop := parseCatalogVersionHeader(t, "IF EXISTS no-op", hdrs); vNoop != v1 {
				t.Errorf("IF EXISTS no-op catalog version = %d, want current %d", vNoop, v1)
			}

			// 5. Idempotent DDL commit and replay emit Meta's current catalog_version
			// even after another DDL advances catalog_version.
			idempReq := sqlBatch("CREATE TABLE h_t2 (id INT64, PRIMARY KEY (id))")
			idempReq.IdempotencyKey = "ddl-hdr-k1"
			got, res, hdrs := cl.execTxWithHeaders(t, idempReq)
			if got.code != 0 || res.GetReplayed() {
				t.Fatalf("first idempotent DDL = (%v, replayed=%v)", got, res.GetReplayed())
			}
			v2 := parseCatalogVersionHeader(t, "first idempotent DDL", hdrs)
			if v2 <= v1 {
				t.Errorf("v2 = %d <= v1 = %d, want strictly increasing", v2, v1)
			}

			got, res, hdrs = cl.execTxWithHeaders(t, idempReq)
			if got.code != 0 || !res.GetReplayed() {
				t.Fatalf("immediate DDL replay = (%v, replayed=%v), want replayed=true", got, res.GetReplayed())
			}
			if vReplay := parseCatalogVersionHeader(t, "immediate DDL replay", hdrs); vReplay != v2 {
				t.Errorf("immediate replay catalog version = %d, want %d", vReplay, v2)
			}

			got, _, hdrs = cl.execTxWithHeaders(t, sqlBatch("CREATE TABLE h_t3 (id INT64, PRIMARY KEY (id))"))
			if got.code != 0 {
				t.Fatalf("CREATE TABLE h_t3 = %v", got)
			}
			v3 := parseCatalogVersionHeader(t, "CREATE TABLE h_t3", hdrs)
			if v3 <= v2 {
				t.Errorf("v3 = %d <= v2 = %d, want strictly increasing", v3, v2)
			}

			got, res, hdrs = cl.execTxWithHeaders(t, idempReq)
			if got.code != 0 || !res.GetReplayed() {
				t.Fatalf("later DDL replay = (%v, replayed=%v), want replayed=true", got, res.GetReplayed())
			}
			if vReplay := parseCatalogVersionHeader(t, "later DDL replay", hdrs); vReplay != v3 {
				t.Errorf("later replay catalog version = %d, want Meta's current %d", vReplay, v3)
			}

			// 6. Idempotent IF NOT EXISTS no-op DDL replay also emits current catalog_version.
			noopKeyReq := sqlBatch("CREATE TABLE IF NOT EXISTS h_t1 (id INT64, PRIMARY KEY (id))")
			noopKeyReq.IdempotencyKey = "ddl-hdr-noop"
			got, res, hdrs = cl.execTxWithHeaders(t, noopKeyReq)
			if got.code != 0 || res.GetReplayed() {
				t.Fatalf("first idempotent no-op DDL = (%v, replayed=%v)", got, res.GetReplayed())
			}
			if vNoop := parseCatalogVersionHeader(t, "first idempotent no-op DDL", hdrs); vNoop != v3 {
				t.Errorf("first idempotent no-op catalog version = %d, want %d", vNoop, v3)
			}
			got, res, hdrs = cl.execTxWithHeaders(t, noopKeyReq)
			if got.code != 0 || !res.GetReplayed() {
				t.Fatalf("replayed idempotent no-op DDL = (%v, replayed=%v)", got, res.GetReplayed())
			}
			if vNoop := parseCatalogVersionHeader(t, "replayed idempotent no-op DDL", hdrs); vNoop != v3 {
				t.Errorf("replayed idempotent no-op catalog version = %d, want %d", vNoop, v3)
			}
		},
	})
}

// TestMinCatalogVersionHeaderValidation verifies x-osmia-min-catalog-version
// acceptance and INVALID_VALUE rejections across ExecuteTx and Query on both
// gRPC and HTTP/JSON.
func TestMinCatalogVersionHeaderValidation(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("ExecuteTx and Query header validation"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)

			got, _, hdrs := cl.execTxWithHeaders(t, sqlBatch("CREATE TABLE min_t (id INT64, PRIMARY KEY (id))"))
			if got.code != 0 {
				t.Fatalf("CREATE TABLE min_t = %v", got)
			}
			v := parseCatalogVersionHeader(t, "CREATE TABLE min_t", hdrs)

			// Valid versions: "0", older version v-1, and exact current version v.
			for _, minV := range []string{"0", strconv.FormatUint(v-1, 10), strconv.FormatUint(v, 10)} {
				got, _, _ = cl.execTxWithHeaders(t, sqlBatch("SELECT id FROM min_t"), minV)
				if got.code != 0 {
					t.Errorf("ExecuteTx with valid %s=%q failed: %v", minCatalogVersionHeader, minV, got)
				}
				qgot, _ := cl.queryWithHeaders(t, &osmiav1.QueryRequest{Sql: "SELECT id FROM min_t"}, minV)
				if qgot.code != 0 {
					t.Errorf("Query with valid %s=%q failed: %v", minCatalogVersionHeader, minV, qgot)
				}
			}

			// Linearizable DML right after DDL using the returned catalog_version.
			got, _, _ = cl.execTxWithHeaders(t, sqlBatch("INSERT INTO min_t (id) VALUES (7)"), strconv.FormatUint(v, 10))
			if got.code != 0 {
				t.Fatalf("INSERT with %s=%d failed: %v", minCatalogVersionHeader, v, got)
			}
			qgot, qres := cl.queryWithHeaders(t, &osmiav1.QueryRequest{Sql: "SELECT id FROM min_t"}, strconv.FormatUint(v, 10))
			if qgot.code != 0 || len(qres.GetRows()) != 1 || qres.GetRows()[0].GetValues()[0].GetInt64Value() != 7 {
				t.Fatalf("Query after INSERT = (%v, %v), want [[7]]", qgot, qres.GetRows())
			}

			// Reject malformed, negative, overflow, duplicate, and future versions with INVALID_VALUE.
			invalidCases := [][]string{
				{""},
				{"abc"},
				{"-1"},
				{"+1"},
				{"1 2"},
				{"18446744073709551616"},
				{"1", "2"},
				{strconv.FormatUint(v+1, 10)},
				{strconv.FormatUint(v+1000, 10)},
			}
			for _, vals := range invalidCases {
				got, _, _ = cl.execTxWithHeaders(t, sqlBatch("SELECT id FROM min_t"), vals...)
				wantError(t, "ExecuteTx invalid "+minCatalogVersionHeader, got, connect.CodeInvalidArgument, "INVALID_VALUE", nil)
				qgot, _ = cl.queryWithHeaders(t, &osmiav1.QueryRequest{Sql: "SELECT id FROM min_t"}, vals...)
				wantError(t, "Query invalid "+minCatalogVersionHeader, qgot, connect.CodeInvalidArgument, "INVALID_VALUE", nil)
			}
		},
	})
}

// TestMinCatalogVersionOnInteractiveTransaction verifies x-osmia-min-catalog-version
// on the gRPC Transaction stream.
func TestMinCatalogVersionOnInteractiveTransaction(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("interactive Transaction stream requires bidirectional streaming over gRPC"),
		config: AllConfigs(),
		send:   BatchOnly("the test opens its own Transaction streams and uses ExecuteTx only for DDL setup"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)

			got, _, hdrs := cl.execTxWithHeaders(t, sqlBatch("CREATE TABLE itx_t (id INT64, PRIMARY KEY (id))"))
			if got.code != 0 {
				t.Fatalf("CREATE TABLE itx_t = %v", got)
			}
			v := parseCatalogVersionHeader(t, "CREATE TABLE itx_t", hdrs)

			// Valid min catalog version succeeds.
			ctx, info := connect.NewClientContext(t.Context())
			info.RequestHeader().Set(minCatalogVersionHeader, strconv.FormatUint(v, 10))
			stream, err := cl.db.Transaction(ctx)
			if err != nil {
				t.Fatalf("Transaction: %v", err)
			}
			ts := &txStream{stream: stream}
			if got, res := ts.call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{})); res.GetBegun() == nil {
				t.Fatalf("BeginTx with valid %s = %v, want begun", minCatalogVersionHeader, got)
			}
			ts.run(t, sqlStep("INSERT INTO itx_t (id) VALUES (11)"))
			if got := ts.commit(t); got.code != 0 {
				t.Fatalf("commit = %v", got)
			}
			_ = stream.Close()

			// Invalid and future versions fail with INVALID_VALUE.
			for _, bad := range []string{"-1", "abc", " 1", "1 ", "18446744073709551616", strconv.FormatUint(v+1, 10)} {
				bctx, binfo := connect.NewClientContext(t.Context())
				binfo.RequestHeader().Set(minCatalogVersionHeader, bad)
				bstream, err := cl.db.Transaction(bctx)
				if err != nil {
					t.Fatalf("Transaction(%q): %v", bad, err)
				}
				bts := &txStream{stream: bstream}
				got, _ := bts.call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{}))
				wantError(t, "BeginTx with "+bad, got, connect.CodeInvalidArgument, "INVALID_VALUE", nil)
				_ = bstream.Close()
			}
		},
	})
}

// Query returns the catalog version of its snapshot in
// x-osmia-catalog-version, which a later DDL raises.
func TestCatalogVersionHeaderOnQuery(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   NoTransactions("the test calls Query"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			got, _, hdrs := cl.catalogTxWithHeaders(t, &osmiav1.ExecuteCatalogTxRequest{Statements: sqlSteps("CREATE TABLE q (id INT64, PRIMARY KEY (id))")})
			if got.code != 0 {
				t.Fatalf("CREATE TABLE q = %v", got)
			}
			v1 := parseCatalogVersionHeader(t, "CREATE TABLE q", hdrs)
			query := func(what string) uint64 {
				t.Helper()
				ctx, info := connect.NewClientContext(t.Context())
				stream, err := cl.db.Query(ctx, &osmiav1.QueryRequest{Sql: "SELECT id FROM q"})
				if err != nil {
					t.Fatal(err)
				}
				for {
					if _, err := stream.Receive(); err != nil {
						if !errors.Is(err, io.EOF) {
							t.Fatalf("%s: %v", what, err)
						}
						break
					}
				}
				if err := stream.Close(); err != nil {
					t.Fatal(err)
				}
				return parseCatalogVersionHeader(t, what, info.ResponseHeader().Values(catalogVersionHeader))
			}
			if v := query("Query after CREATE TABLE q"); v != v1 {
				t.Errorf("Query has the catalog version %d, want %d", v, v1)
			}
			got, _, hdrs = cl.catalogTxWithHeaders(t, &osmiav1.ExecuteCatalogTxRequest{Statements: sqlSteps("CREATE TABLE r (id INT64, PRIMARY KEY (id))")})
			if got.code != 0 {
				t.Fatalf("CREATE TABLE r = %v", got)
			}
			v2 := parseCatalogVersionHeader(t, "CREATE TABLE r", hdrs)
			if v := query("Query after CREATE TABLE r"); v != v2 || v2 <= v1 {
				t.Errorf("Query has the catalog version %d, want %d, more than %d", v, v2, v1)
			}
		},
	})
}

// A BeginTx returns the catalog version of its snapshot in
// x-osmia-catalog-version, also when its idempotency key replays the first
// commit.
func TestCatalogVersionHeaderOnAReplayedBeginTx(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		begin := func(what string) (*txStream, *osmiav1.TransactionResponse, uint64) {
			t.Helper()
			ctx, info := connect.NewClientContext(t.Context())
			stream, err := cl.db.Transaction(ctx)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := stream.Close(); err != nil {
					t.Errorf("close the stream of Transaction: %v", err)
				}
			})
			tx := &txStream{stream: stream}
			got, res := tx.call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{IdempotencyKey: "k"}))
			if got.code != 0 {
				t.Fatalf("%s = %v", what, got)
			}
			return tx, res, parseCatalogVersionHeader(t, what, info.ResponseHeader().Values(catalogVersionHeader))
		}
		cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))
		tx, res, v1 := begin("the first BeginTx")
		if res.GetBegun() == nil {
			t.Fatalf("the first BeginTx = %v, want begun", res)
		}
		tx.run(t, sqlStep("INSERT INTO t (id) VALUES (1)"))
		if got := tx.commit(t); got.code != 0 {
			t.Fatalf("the first commit = %v", got)
		}
		got, _, hdrs := cl.catalogTxWithHeaders(t, &osmiav1.ExecuteCatalogTxRequest{Statements: sqlSteps("CREATE TABLE u (id INT64, PRIMARY KEY (id))")})
		if got.code != 0 {
			t.Fatalf("CREATE TABLE u = %v", got)
		}
		v2 := parseCatalogVersionHeader(t, "CREATE TABLE u", hdrs)
		_, res, v := begin("the BeginTx that replays")
		if !res.GetCommitted().GetReplayed() {
			t.Fatalf("the second BeginTx with the key = %v, want the replay of the first commit", res)
		}
		if v != v2 || v2 <= v1 {
			t.Errorf("the replayed BeginTx has the catalog version %d, want %d of its snapshot, more than %d", v, v2, v1)
		}
	}))
}
