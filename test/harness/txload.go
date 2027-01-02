package harness

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/connect/v2/connectproto"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/protobuf/types/known/durationpb"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/gen/osmia/v1/osmiav1connect"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// newCrashTxLoad builds a compact multi-worker load for server VFS crash-point
// sweeps and store-fault runs. It covers regular worker DML, atomic writes of
// the rows of a table and of an event of a Stream, arithmetic-minimal
// stream segment rotation (3 events filling seg 0 + 4th starting
// seg 1 under smallSegmentSize) and a surviving scheduled event, PURGE
// TENANT, CREATE/EMIT/DROP STREAM, and online ALTER TABLE (tenanted and DROP
// COLUMN straddle).
func newCrashTxLoad(seed Seed, layout sqlmodel.TenantLayout) workload.TxLoad {
	l, _ := newCrashTxLoadWithTail(seed, layout)
	return l
}

// newCrashTxLoadWithTail builds the crash load together with sequential tail
// operations (CREATE/EMIT/DROP STREAM followed by a tenant-shard write that
// pushes Meta's checkpoint ahead of shard_0 without syncing shard_0).
func newCrashTxLoadWithTail(seed Seed, layout sqlmodel.TenantLayout) (workload.TxLoad, []workload.TxOp) {
	l, p := workload.NewTxLoadWithPlanner(uint64(seed), layout)
	rng := seed.Rand(workload.StreamAlterPlan + 1)
	modes := seed.Rand(workload.StreamSendModes + 99)

	// keepNonWorkQueue takes up to n regular ops that do not touch cwWorkStream
	// so segment 0 of ev_cw holds exactly the 3 compaction-target events.
	keepNonWorkQueue := func(ops []workload.TxOp, n int) []workload.TxOp {
		var out []workload.TxOp
		for _, op := range ops {
			if len(out) == n {
				break
			}
			touches := false
			for _, st := range op.Steps() {
				if stepTouchesStream(st.SQL, workload.CwWorkStream) {
					touches = true
					break
				}
			}
			if ex, ok := op.ExecuteTx(); ok {
				for _, em := range ex.Emits {
					if em.Stream == workload.CwWorkStream {
						touches = true
						break
					}
				}
			}
			if !touches {
				out = append(out, op)
			}
		}
		return out
	}

	// Regular worker 0: first 2 ops + an atomic table and Stream op + 4
	// events rotating ev_cw seg 0 -> seg 1 (3 in seg 0, 1 in seg 1) + 1
	// scheduled event on ev_sched. The first two events of seg 0 are of
	// compactTruncatedTenant, which streamCompactTruncateOp truncates, and the
	// others, and a fifth event, of compactTenant, on the same shard, so
	// that the drive of the compaction acks two and leaves one in process.
	var w0 workload.TxWorker
	if len(l.Workers) > 0 {
		w0 = l.Workers[0]
		w0.Ops = keepNonWorkQueue(w0.Ops, 2)
	}
	wqMarker := p.Markers + 1
	wqEvents := make([]workload.LoadEvent, 0, 6)
	for k := range 5 {
		tag := workload.EventTag(wqMarker, k)
		pad := max(0, 230-len(tag))
		payload := append([]byte(tag), slices.Repeat([]byte{byte('a' + k)}, pad)...)
		wqEvents = append(wqEvents, workload.LoadEvent{
			Stream:  workload.CwWorkStream,
			Typ:     workload.CwJobType,
			Payload: payload,
		})
	}
	wqEvents = append(wqEvents, workload.LoadEvent{
		Stream:  workload.SchedStream,
		Typ:     workload.EventTypes[0],
		Payload: []byte(workload.EventTag(wqMarker, 5) + "crash-sched"),
		Vis:     workload.Visibility{Kind: workload.VisAfter, After: 5 * time.Second},
	})
	w0Tenant, truncated := compactTenant, compactTruncatedTenant(layout)
	truncatedSteps, _ := p.EmitSteps(truncated, wqEvents[:2])
	wqSteps, _ := p.EmitSteps(w0Tenant, wqEvents[2:])
	crashEmit := workload.ExecuteTxOp("", p.Marked([]history.Step{{
		SQL:    "EMIT INTO " + workload.CrashStream + " (type, payload) VALUES ($p1, $p2)",
		Params: []history.Value{history.StringValue("order.created"), history.BytesValue([]byte(workload.EventTag(p.Markers+1, 0)))},
	}})...)
	crashEmit.MinLatestCatalog = true
	w0.Ops = append(w0.Ops,
		rowsAndEventOp(p, rng, modes, w0Tenant),
		workload.ExecuteTxOp("", p.Marked([]history.Step{
			{SQL: "UPDATE " + workload.ShCfgTable + " SET v = v + 1, tag = $p1, w = $p2 WHERE k = $p3", Params: []history.Value{history.StringValue("crash"), p.Writer(), history.Int64Value(0)}},
			{SQL: "INSERT INTO " + workload.NomTable + " (id, code, uid, w) VALUES ($p1, $p2, $p3, $p4)", Params: []history.Value{p.NewKey(0), history.StringValue("crash"), history.UUIDValue("01900000-0000-7000-8000-00000000c0de"), p.Writer()}},
		})...),
		workload.ExecuteTxOp(truncated, p.MarkedIn(truncated, truncatedSteps)...),
		workload.ExecuteTxOp(w0Tenant, p.MarkedIn(w0Tenant, wqSteps)...),
		p.DDLOp([]history.Step{{SQL: workload.CrashStreamSpec.Create()}}),
		crashEmit,
		p.DDLOp([]history.Step{{SQL: "DROP STREAM " + workload.CrashStream}}),
	)

	// Regular worker 1: first 2 ops + Data Shard atomic table and Stream op +
	// a combined transaction of ON ROW ERROR SKIP, sent twice with its key +
	// PURGE TENANT of a tenant with a row on the same Data Shard.
	var w1 workload.TxWorker
	if len(l.Workers) > 1 {
		w1 = l.Workers[1]
		w1.Ops = keepNonWorkQueue(w1.Ops, 2)
	}
	tn := p.Tenants[0]
	w1.Ops = append(w1.Ops, rowsAndEventOp(p, rng, modes, tn))
	w1.Ops = append(w1.Ops, p.SkipMixOp(rng, workload.SkipMixKeyed)...)
	w1.Ops = append(w1.Ops,
		workload.ExecuteTxOp(tn, p.MarkedIn(tn, []history.Step{
			{SQL: "INSERT INTO " + workload.TnShOutTable + " (k, cfg_k, seen_v, w) SELECT $p1, k, v, $p2 FROM " + workload.ShCfgTable + " WHERE k = $p3", Params: []history.Value{p.NewKey(0), p.Writer(), history.Int64Value(0)}},
			{SQL: "INSERT INTO " + workload.CcTable + " (id, a, b, c, w) VALUES ($p1, 0, NULL, 0, $p2)", Params: []history.Value{p.NewKey(1), p.Writer()}},
		})...),
	)
	purgeTn := workload.TenantOnShardOf(layout, tn, "crash-purge-tenant")
	w1.Ops = append(w1.Ops,
		workload.ExecuteTxOp(purgeTn, p.MarkedIn(purgeTn, []history.Step{p.HotRows(p.TenantTables[0], purgeTn)})...),
		workload.ExecuteTxOp(purgeTn, p.MarkedIn(purgeTn, []history.Step{{SQL: "PURGE TENANT"}})...),
	)
	// Worker 2: compact online ALTER TABLE plan (tenanted standard and DROP
	// COLUMN interactive straddle).
	w2 := workload.TxWorker{Entry: history.EntryGRPC, Ops: p.CrashAlterPlan()}

	// Sequential tail: CREATE/EMIT/DROP STREAM ev_crash on shard_0 followed by
	// a 4.5 KiB write on tn's Data Shard (not shard_0), which starts a
	// background checkpoint where Meta can checkpoint DROP STREAM ev_crash
	// while shard_0 still holds ev_crash's state at an older catalog version,
	// and a follow-up write on the same tenant shard, so the server also has
	// an entry to apply while that checkpoint flushes. SIGTERM runs Close's
	// SyncAllTo and one more checkpoint after it.
	tailTable := p.TenantTables[0]
	tailEmit := workload.ExecuteTxOp("", p.Marked([]history.Step{{
		SQL:    "EMIT INTO " + workload.CrashStream + " (type, payload) VALUES ($p1, $p2)",
		Params: []history.Value{history.StringValue("order.created"), history.BytesValue([]byte(workload.EventTag(p.Markers+1, 0)))},
	}})...)
	tailEmit.MinLatestCatalog = true
	tailOps := []workload.TxOp{
		p.DDLOp([]history.Step{{SQL: workload.CrashStreamSpec.Create()}}),
		tailEmit,
		p.DDLOp([]history.Step{{SQL: "DROP STREAM " + workload.CrashStream}}),
		workload.ExecuteTxOp(tn, p.MarkedIn(tn, []history.Step{{
			SQL:    "INSERT INTO " + tailTable + " " + workload.InsertColumns + " VALUES ($p1, $p2, NULL, $p3)",
			Params: []history.Value{p.NewKey(0), history.StringValue(fmt.Sprintf("m%d.%s", p.Markers+1, strings.Repeat("x", 4500))), history.Int64Value(workload.StartAmount)},
		}})...),
		workload.ExecuteTxOp(tn, p.MarkedIn(tn, []history.Step{{
			SQL:    "INSERT INTO " + tailTable + " " + workload.InsertColumns + " VALUES ($p1, $p2, NULL, $p3)",
			Params: []history.Value{p.NewKey(0), p.Writer(), history.Int64Value(workload.StartAmount)},
		}})...),
	}

	l.Workers = []workload.TxWorker{w0, w1, w2}
	return l, tailOps
}

// serverClient sends the requests of the load to a server through one entry
// point. It keeps each connection that it opens, so that it can cut them.
type serverClient struct {
	entry, addr string
	auth        authIdentity
	db          osmiav1connect.DatabaseServiceClient
	tr          *http.Transport

	mu    sync.Mutex
	conns []net.Conn
}

type bearerRoundTripper struct {
	base http.RoundTripper
	auth authIdentity
}

func (rt bearerRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if header := rt.auth.header(); header != "" {
		clone := req.Clone(req.Context())
		clone.Header.Set("Authorization", header)
		return rt.base.RoundTrip(clone)
	}
	return rt.base.RoundTrip(req)
}

// newServerClient returns a client of addr attaching auth's Bearer credential
// and recording auth's non-secret metadata on history requests.
func newServerClient(addr, entry string, auth authIdentity) (*serverClient, error) {
	c := &serverClient{entry: entry, addr: addr, auth: auth}
	if err := c.connect(); err != nil {
		return nil, err
	}
	return c, nil
}

// connect gives the client a new transport, which has no connection yet.
func (c *serverClient) connect() error {
	var protocols http.Protocols
	var opts []connecthttp.Option
	switch c.entry {
	case history.EntryGRPC:
		protocols.SetUnencryptedHTTP2(true)
		opts = append(opts, connecthttp.WithGRPC())
	case history.EntryHTTPJSON:
		protocols.SetHTTP1(true)
		opts = append(opts, connecthttp.WithProtoJSON())
	default:
		return fmt.Errorf("the harness has no client for the entry point %q", c.entry)
	}
	var d net.Dialer
	tr := &http.Transport{Protocols: &protocols, DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := d.DialContext(ctx, network, addr)
		if err == nil {
			c.mu.Lock()
			c.conns = append(c.conns, conn)
			c.mu.Unlock()
		}
		return conn, err
	}}
	cc := connect.NewClient(connecthttp.NewTransport(&http.Client{Transport: bearerRoundTripper{base: tr, auth: c.auth}}, "http://"+c.addr, opts...))
	c.db, c.tr = osmiav1connect.NewDatabaseServiceClient(cc), tr
	return nil
}

// close closes the connections of the client.
func (c *serverClient) close() { c.tr.CloseIdleConnections() }

// cut closes each connection that the client opened, as a client that goes
// away does: the requests in flight on them end, and the server sees the
// connection end. It is safe to call while a request runs.
func (c *serverClient) cut() error {
	c.mu.Lock()
	conns := c.conns
	c.conns = nil
	c.mu.Unlock()
	var errs []error
	for _, conn := range conns {
		if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			errs = append(errs, fmt.Errorf("cut a connection of the client: %w", err))
		}
	}
	return errors.Join(errs...)
}

// reconnect gives a client that cut its connections a new transport, so that
// its next request opens a new connection, and does not find a cut one.
func (c *serverClient) reconnect() error {
	c.close()
	return c.connect()
}

// executeTx sends in with ExecuteTx, or with ExecuteCatalogTx when it is a
// transaction of the catalog, as catalogRequest says, and returns the
// response as a response of ExecuteTx.
func (c *serverClient) executeTx(ctx context.Context, in *osmiav1.ExecuteTxRequest) (*osmiav1.ExecuteTxResponse, error) {
	if !catalogRequest(in) {
		return c.db.ExecuteTx(ctx, in)
	}
	out, err := c.db.ExecuteCatalogTx(ctx, &osmiav1.ExecuteCatalogTxRequest{
		Statements:     in.GetSteps(),
		IdempotencyKey: in.GetIdempotencyKey(),
		IdempotencyTtl: in.GetIdempotencyTtl(),
		Tag:            in.GetTag(),
	})
	if err != nil {
		return nil, err
	}
	return &osmiav1.ExecuteTxResponse{Results: out.GetResults(), Replayed: out.GetReplayed()}, nil
}

// catalogRequest reports whether in is a transaction of the catalog: one
// with no tenant ID whose first statement begins with CREATE, ALTER, DROP,
// GRANT, or REVOKE, other than ALTER CLUSTER. Each statement that begins
// with these words is DDL or a statement of authentication, but ALTER
// CLUSTER, so the first words decide the RPC, as a client of the server
// decides it with no read of the catalog.
func catalogRequest(in *osmiav1.ExecuteTxRequest) bool {
	if in.GetTenant() != nil || len(in.GetSteps()) == 0 {
		return false
	}
	words := strings.Fields(strings.ToUpper(in.GetSteps()[0].GetSql()))
	if len(words) < 2 || words[0] == "ALTER" && words[1] == "CLUSTER" {
		return false
	}
	switch words[0] {
	case "CREATE", "ALTER", "DROP", "GRANT", "REVOKE":
		return true
	}
	return false
}

// send sends req, and returns the response. It sends a Transaction with the
// statements of req, and commits it.
func (c *serverClient) send(ctx context.Context, req *history.Request) (*history.Response, error) {
	if req.Body == nil {
		return nil, errors.New("request has no body")
	}
	tenant := valOrZero(req.Tenant)
	fenceToken := valOrZero(req.FenceToken)
	minCat := valOrZero(req.MinCatalogVersion)
	type sendResult struct {
		res *history.Response
		err error
	}
	got := req.Match(history.RequestBodyCases[sendResult]{
		Transaction: func(b history.TransactionRequest) sendResult {
			key := valOrZero(b.Key)
			idemp := opt.None[workload.TxIdempotency]()
			if key != "" {
				// A fingerprint without a key is no request of the API: a
				// send without the key, as the serial run makes, has none.
				idemp = opt.Some(workload.TxIdempotency{Key: key, TTLSeconds: valOrZero(b.TTLSeconds), Fingerprint: valOrZero(b.Fingerprint)})
			}
			mode := workload.TxCommit()
			if b.ReadOnly {
				mode = workload.TxReadOnly()
			} else if pr, ok := b.Probe.Get(); ok {
				mode = pr.Match(history.TransactionProbeCases[workload.TransactionMode]{
					KeyReuse:    func() workload.TransactionMode { return workload.TxKeyReuseProbe() },
					StepRefusal: func() workload.TransactionMode { return workload.TxStepRefusal() },
				})
			}
			run, err := c.transact(ctx, txRunSpec{
				tenant:            tenant,
				fenceToken:        fenceToken,
				minCatalogVersion: minCat,
				afterStamp:        b.AfterStamp,
				body: txDirectRun{
					mode:        mode,
					steps:       b.Steps,
					decide:      nil,
					idempotency: idemp,
					pipeline:    opt.None[workload.TxPipeline](),
					cut:         opt.None[workload.TxStreamCut](),
				},
			}, nil, nil)
			if err != nil {
				return sendResult{err: err}
			}
			if run.err != nil {
				return sendResult{err: run.err}
			}
			return sendResult{res: &history.Response{Results: run.results, Replayed: run.replayed, Stamp: run.stamp}}
		},
		ExecuteTx: func(b history.ExecuteTxRequest) sendResult {
			settlements, err := settlementSteps(b.Settlements)
			if err != nil {
				return sendResult{err: err}
			}
			in := &osmiav1.ExecuteTxRequest{
				Tenant:         check.RequestTenant(tenant),
				FenceToken:     fenceToken,
				IdempotencyKey: valOrZero(b.Key),
				IdempotencyTtl: protoTTL(valOrZero(b.TTLSeconds)),
				ReadOnly:       b.ReadOnly,
				DryRun:         b.DryRun,
				AfterStamp:     valOrZero(b.AfterStamp),
			}
			for _, s := range b.Steps {
				step, err := protoStep(s)
				if err != nil {
					return sendResult{err: err}
				}
				in.Steps = append(in.Steps, step)
			}
			in.Steps = append(append(in.Steps, emitSteps(b.Emits)...), settlements...)
			callCtx, info := connect.NewClientContext(ctx)
			if minCat != "" {
				info.RequestHeader().Set("x-osmia-min-catalog-version", minCat)
			}
			out, err := c.executeTx(callCtx, in)
			if err != nil {
				return sendResult{err: err}
			}
			res := &history.Response{Replayed: out.GetReplayed(), Stamp: optString(out.GetStamp())}
			if vals := info.ResponseHeader().Values("x-osmia-catalog-version"); len(vals) > 0 {
				res.CatalogVersion = vals[0]
			}
			results := out.GetResults()
			if !out.GetReplayed() && len(results) != len(in.GetSteps()) {
				return sendResult{err: fmt.Errorf("the batch of %d statements got %d results", len(in.GetSteps()), len(results))}
			}
			if len(results) == len(in.GetSteps()) {
				for _, r := range results[len(b.Steps) : len(b.Steps)+len(b.Emits)] {
					res.Emits = append(res.Emits, emitResultOf(r))
				}
				results = results[:len(b.Steps)]
			}
			for _, r := range results {
				sr, err := stepResultOf(r)
				if err != nil {
					return sendResult{err: err}
				}
				res.Results = append(res.Results, sr)
			}
			return sendResult{res: res}
		},
		Query: func(b history.QueryRequest) sendResult {
			params, err := sqlmodel.ProtoParams(b.Step.Params)
			if err != nil {
				return sendResult{err: err}
			}
			callCtx, info := connect.NewClientContext(ctx)
			if minCat != "" {
				info.RequestHeader().Set("x-osmia-min-catalog-version", minCat)
			}
			stream, err := c.db.Query(callCtx, &osmiav1.QueryRequest{
				Sql:        b.Step.SQL,
				Params:     params,
				Tenant:     check.RequestTenant(tenant),
				FenceToken: fenceToken,
				PageSize:   b.Step.PageSize,
				PageToken:  b.Step.PageToken,
			})
			if err != nil {
				return sendResult{err: err}
			}
			var cols []*osmiav1.Column
			var rows []*osmiav1.Row
			var nextTok, prevTok, stamp string
			for first := true; ; first = false {
				part, err := stream.Receive()
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					return sendResult{err: errors.Join(err, stream.Close())}
				}
				if first {
					cols = part.GetColumns()
				}
				rows = append(rows, part.GetRows()...)
				nextTok = part.GetNextPageToken()
				prevTok = part.GetPrevPageToken()
				stamp = part.GetStamp()
			}
			if err := stream.Close(); err != nil {
				return sendResult{err: err}
			}
			sr, err := resultOf(uint64(len(rows)), 0, cols, rows)
			if err != nil {
				return sendResult{err: err}
			}
			sr.NextPageToken = nextTok
			sr.PrevPageToken = prevTok
			return sendResult{res: &history.Response{Results: []history.StepResult{sr}, Stamp: optString(stamp)}}
		},
		Control: func(b history.ControlRequest) sendResult {
			return sendResult{err: fmt.Errorf("txload does not dispatch Control request %q", b.SQL)}
		},
	})
	return got.res, got.err
}

// protoTTL returns the idempotency_ttl of seconds seconds, or nil for 0.
func protoTTL(seconds int64) *durationpb.Duration {
	if seconds == 0 {
		return nil
	}
	return durationpb.New(time.Duration(seconds) * time.Second)
}

// notRun holds the reasons of the errors that say that a request of the
// load did not run, and so changed nothing.
var notRun = map[string]bool{
	reasons.UniqueViolation.Reason():     true,
	reasons.NotNullViolation.Reason():    true,
	reasons.CheckViolation.Reason():      true,
	reasons.ReferenceViolation.Reason():  true,
	reasons.DependentsExist.Reason():     true,
	reasons.ObjectNotFound.Reason():      true,
	reasons.ObjectAlreadyExists.Reason(): true,
	reasons.TxConflict.Reason():          true,
	reasons.LeaderUnavailable.Reason():   true,
	// An assert of a statement whose count does not pass, which
	// checkAsserts checks.
	reasons.AssertionFailed.Reason(): true,
	// The load never sends another request with a key that it used in a
	// tenant, and the check of TX-6 reports this error.
	reasons.IdempotencyKeyReused.Reason(): true,
	// The limits of the Streams, which reject an EMIT and abort its
	// transaction.
	reasons.BufferFull.Reason():          true,
	reasons.TenantQuotaExceeded.Reason(): true,
	// The scheduled events: a name that a scheduled event holds, and a
	// receipt that names no scheduled event. A CANCEL of a receipt of an
	// event of another tenant than the transaction fails with
	// TENANT_MISMATCH, which only an event of the wrong tenant causes, and
	// the checks of the events report that event (TN-1).
	reasons.NamedEventExists.Reason(): true,
	reasons.ReceiptInvalid.Reason():   true,
	reasons.TenantMismatch.Reason():   true,
	// A request to a fenced tenant without its fence_token, or with a
	// fence_token of a tenant that has no such fence, whose checks of the
	// fences (fencecheck.go) judge the refusal.
	reasons.TenantFenced.Reason(): true,
	// A request whose matching JWT issuer has no cached public keys yet, which
	// JWKS-CACHE-1 verifies against prior fetches in the same epoch.
	reasons.IssuerKeysUnavailable.Reason(): true,
	// DISK_FULL rejects non-exempt writes while free space is below
	// disk_write_stop_bytes; diskfullcheck validates outcomes against
	// life-scoped DiskSpaceWindow marks.
	reasons.DiskFull.Reason(): true,
	// SNAPSHOT_EXPIRED aborts a request whose snapshot stayed open past the
	// 5-minute monotonic limit (for example across a clock advance); clockcheck
	// rejects SNAPSHOT_EXPIRED before 5 minutes of monotonic time and rejects
	// committed transactions exceeding 5 minutes.
	reasons.SnapshotExpired.Reason(): true,
	// The errors of the expressions, whose reasons checkErrors checks.
	reasons.ValueOutOfRange.Reason(): true,
	reasons.DivisionByZero.Reason():  true,
	reasons.InvalidValue.Reason():    true,
	// A Struct of another shape than its column, which a worker writes
	// without knowing what the changes of the fields did so far, and which
	// checkErrors checks on the states that its request can have read. A
	// statement of the worker of the changes or of a Transaction across a
	// change gets it only from a server that runs it on the definition
	// before a change, which the check of the online changes reports.
	reasons.TypeMismatch.Reason(): true,
}

// errUnexpected says that the server answered with an error that the load
// does not cause. It is a defect in the load, or in the server.
var errUnexpected = errors.New("the server answered with an error that the load does not cause")

// outcomeOf returns the outcome of a request that ended with err, and the
// code and the reason of the error. An error with the code INTERNAL has an
// unknown outcome: the checkers report it. outcomeOf returns an error that
// wraps errUnexpected for an error that the load does not cause.
func outcomeOf(err error) (o history.Outcome, code, reason string, _ error) {
	if err == nil {
		return history.OK, "", "", nil
	}
	ce, ok := errors.AsType[*connect.Error](err)
	if !ok || !ce.IsRemote() {
		// The client made the error without an answer of the server: an
		// error of the transport, the limit of the request, or a response
		// that ends in the middle because the server process ended. The
		// request can have run.
		return history.Unknown, "", "", nil
	}
	reason, rerr := reasonOf(ce)
	if rerr != nil {
		return "", "", "", rerr
	}
	code = ce.Code().String()
	switch {
	case notRun[reason]:
		return history.Fail, code, reason, nil
	case reason == "" && (ce.Code() == connect.CodePermissionDenied || ce.Code() == connect.CodeUnauthenticated):
		return history.Fail, code, "", nil
	case reason == reasons.CommitResultUnknown.Reason():
		return history.Unknown, code, reason, nil
	case reason != "" || ce.Code() == connect.CodeUnimplemented || ce.Code() == connect.CodeInvalidArgument:
		return "", "", "", fmt.Errorf("%w: %w", errUnexpected, err)
	}
	// An error with no reason comes from the transport, from the limit of
	// the request, or from a defect of the server. The request can have
	// run.
	return history.Unknown, code, "", nil
}

// errorInfo holds the decoded fields of a google.rpc.ErrorInfo detail.
type errorInfo struct {
	reason       string
	limit        string
	matchedCount opt.Val[uint64]
	changedCount opt.Val[uint64]
	stepIndex    opt.Val[uint32]
	objectType   opt.Val[string]
	objectName   opt.Val[string]
}

func parseCanonicalUint64(raw, key string) (uint64, error) {
	v, err := strconv.ParseUint(raw, 10, 64)
	if err != nil || strconv.FormatUint(v, 10) != raw {
		return 0, fmt.Errorf("malformed ErrorInfo metadata %s value %q", key, raw)
	}
	return v, nil
}

func parseCanonicalUint32(raw, key string) (uint32, error) {
	v, err := strconv.ParseUint(raw, 10, 32)
	if err != nil || strconv.FormatUint(v, 10) != raw {
		return 0, fmt.Errorf("malformed ErrorInfo metadata %s value %q", key, raw)
	}
	return uint32(v), nil
}

// errorInfoOf decodes the single google.rpc.ErrorInfo detail of ce and
// validates its structured metadata fields (limit, objectType, objectName,
// matchedCount, changedCount, stepIndex), keeping absent distinct from "0"
// and "".
func errorInfoOf(ce *connect.Error) (errorInfo, error) {
	var out errorInfo
	seen := false
	for _, d := range ce.Details() {
		m, derr := connectproto.UnmarshalErrorDetail(d)
		if derr != nil {
			return errorInfo{}, fmt.Errorf("decode a detail of the error %w: %w", ce, derr)
		}
		info, ok := m.(*errdetails.ErrorInfo)
		if !ok {
			continue
		}
		if seen {
			return errorInfo{}, fmt.Errorf("error %w contains multiple ErrorInfo details", ce)
		}
		seen = true
		out.reason = info.GetReason()
		md := info.GetMetadata()
		if lim, ok := md[reasons.MetadataLimit.Name()]; ok {
			out.limit = lim
		}
		if v, ok := md[reasons.MetadataObjectType.Name()]; ok {
			out.objectType = opt.Some(v)
		}
		if v, ok := md[reasons.MetadataObjectName.Name()]; ok {
			out.objectName = opt.Some(v)
		}
		if raw, ok := md[reasons.MetadataMatchedCount.Name()]; ok {
			v, err := parseCanonicalUint64(raw, reasons.MetadataMatchedCount.Name())
			if err != nil {
				return errorInfo{}, err
			}
			out.matchedCount = opt.Some(v)
		}
		if raw, ok := md[reasons.MetadataChangedCount.Name()]; ok {
			v, err := parseCanonicalUint64(raw, reasons.MetadataChangedCount.Name())
			if err != nil {
				return errorInfo{}, err
			}
			out.changedCount = opt.Some(v)
		}
		if raw, ok := md[reasons.MetadataStepIndex.Name()]; ok {
			v, err := parseCanonicalUint32(raw, reasons.MetadataStepIndex.Name())
			if err != nil {
				return errorInfo{}, err
			}
			out.stepIndex = opt.Some(v)
		}
	}
	return out, nil
}

func applyErrorInfo(end *history.EndRequestEvent, info errorInfo) {
	if info.limit != "" {
		end.ErrorLimit = opt.Some(info.limit)
	}
	end.ErrorMatchedCount = info.matchedCount
	end.ErrorChangedCount = info.changedCount
	end.ErrorStepIndex = info.stepIndex
}

// isStepRefusalReason reports whether reason is one of the refusal reasons
// admitted for intentional step_params and dynamic CountBound probes.
func isStepRefusalReason(reason string) bool {
	switch reason {
	case reasons.InvalidState.Reason(),
		reasons.InvalidRequest.Reason(),
		reasons.TypeMismatch.Reason(),
		reasons.InvalidValue.Reason(),
		reasons.AssertionFailed.Reason():
		return true
	}
	return false
}

// reasonOf returns the reason of the error ce, or "" when it has none.
func reasonOf(ce *connect.Error) (string, error) {
	info, err := errorInfoOf(ce)
	if err != nil {
		return "", err
	}
	return info.reason, nil
}

// sendAll sends the requests ops to the server at addr through the entry
// point entry, one after the other, as worker w of the life life, and
// records each in rec. A Transaction goes through gRPC, the only entry point
// with streams in both directions. A request with an idempotency key whose
// outcome is unknown goes again with the same key, up to maxResends times,
// as a client that does not know whether it committed does. sendAll returns
// an error only when it cannot send or record a request, which is a defect
// in the harness, or when the server answers with an error that the load
// does not cause.
func sendAll(ctx context.Context, addr, entry string, auth authIdentity, life, w int, ops []workload.TxOp, rec *recorder) (err error) {
	clients := map[string]*serverClient{}
	defer func() {
		for _, c := range clients {
			c.close()
		}
	}()
	var lastCatalogVersion string
	// lastStamp is the stamp of the last request of the worker that was
	// answered OK with one.
	lastStamp := opt.None[string]()
	receipts := receiptKeeper{}
	for _, p := range ops {
		e := entry
		if p.Method() == history.MethodTransaction {
			e = history.EntryGRPC
		}
		c, ok := clients[e]
		if !ok {
			if c, err = newServerClient(addr, e, auth); err != nil {
				return err
			}
			clients[e] = c
		}
		minCat := ""
		if p.MinLatestCatalog {
			minCat = lastCatalogVersion
		}
		afterStamp := opt.None[string]()
		if p.AfterLastStamp {
			afterStamp = lastStamp
		}
		if handled, ver, err := c.trySendPageWalk(ctx, life, w, p, minCat, rec); err != nil {
			return err
		} else if handled {
			if ver != "" {
				lastCatalogVersion = ver
			}
			continue
		}
		p = receipts.fill(p)
		o, ver, res, err := c.sendOpWithStamp(ctx, life, w, p, minCat, afterStamp, rec)
		if err != nil {
			return err
		}
		receipts.keep(p, res)
		if ver != "" {
			lastCatalogVersion = ver
		}
		if o == history.OK && res != nil && res.Stamp.IsSome() {
			lastStamp = res.Stamp
		}
		again := clearOpCutAndWait(p)
		key := p.IdempotencyKey()
		for n := 0; o == history.Unknown && key != "" && n < workload.MaxResends; n++ {
			rm := ""
			if p.MinLatestCatalog {
				rm = lastCatalogVersion
			}
			var rver string
			var rres *history.Response
			if o, rver, rres, err = c.sendOpWithStamp(ctx, life, w, again, rm, afterStamp, rec); err != nil {
				return err
			}
			if rver != "" {
				lastCatalogVersion = rver
			}
			if o == history.OK && rres != nil && rres.Stamp.IsSome() {
				lastStamp = rres.Stamp
			}
		}
	}
	return nil
}

func clearOpCutAndWait(p workload.TxOp) workload.TxOp {
	p.Wait = 0
	p.AwaitParts = 0
	p.Body = p.Match(workload.TxOpBodyCases[workload.TxOpBody]{
		ExecuteTx: func(b workload.ExecuteTxBody) workload.TxOpBody {
			b.Cut = opt.None[workload.BatchCut]()
			return b
		},
		ExecuteTxPageWalk: func(b workload.ExecuteTxPageWalkBody) workload.TxOpBody {
			b.Cut = opt.None[workload.BatchCut]()
			return b
		},
		Query:         func(b workload.QueryBody) workload.TxOpBody { return b },
		QueryPageWalk: func(b workload.QueryPageWalkBody) workload.TxOpBody { return b },
		Transaction: func(b workload.TransactionBody) workload.TxOpBody {
			b.Cut = opt.None[workload.TxStreamCut]()
			return b
		},
		TransactionPageWalk: func(b workload.TransactionPageWalkBody) workload.TxOpBody {
			b.Cut = opt.None[workload.TxStreamCut]()
			return b
		},
	})
	return p
}

// sendOp sends the request p as worker w of the life life, records it in
// rec, as sendAll does, and returns its outcome, catalog version header, and
// response (if any). A Transaction has no catalog version header, and
// returns the last one of the requests of its between-sequence. After a cut of its connections, the client connects again for
// its next request.
func (c *serverClient) sendOp(ctx context.Context, life, w int, p workload.TxOp, minCatalogVersion string, rec *recorder) (history.Outcome, string, *history.Response, error) {
	return c.sendOpCausal(ctx, life, w, p, minCatalogVersion, rec, nil)
}

func (c *serverClient) sendOpWithStamp(ctx context.Context, life, w int, p workload.TxOp, minCatalogVersion string, afterStamp opt.Val[string], rec *recorder) (history.Outcome, string, *history.Response, error) {
	end, ver, err := c.sendOpEndCausal(ctx, life, w, p, minCatalogVersion, afterStamp, rec, nil)
	var res *history.Response
	if r, ok := end.Response.Get(); ok {
		res = &r
	}
	return end.Outcome, ver, res, err
}

// sendOpCausal sends p as sendOp does and records causal as pre-send
// CausalSettlements on the ExecuteTx request or the first recorded step of a
// Transaction.
func (c *serverClient) sendOpCausal(ctx context.Context, life, w int, p workload.TxOp, minCatalogVersion string, rec *recorder, causal []history.CausalSettlement) (history.Outcome, string, *history.Response, error) {
	end, ver, err := c.sendOpEndCausal(ctx, life, w, p, minCatalogVersion, opt.None[string](), rec, causal)
	var res *history.Response
	if r, ok := end.Response.Get(); ok {
		res = &r
	}
	return end.Outcome, ver, res, err
}

// sendOpEnd sends the request p as sendOp does, and returns the end of the
// request that it records, with the reason of its error, and the catalog
// version header.
func (c *serverClient) sendOpEnd(ctx context.Context, life, w int, p workload.TxOp, minCatalogVersion string, rec *recorder) (history.EndRequestEvent, string, error) {
	return c.sendOpEndCausal(ctx, life, w, p, minCatalogVersion, opt.None[string](), rec, nil)
}

// applyAfterStamp sets afterStamp as the after_stamp of req, a batch or a
// Transaction.
func applyAfterStamp(req *history.Request, afterStamp opt.Val[string]) error {
	var err error
	req.Body = req.Match(history.RequestBodyCases[history.RequestBody]{
		ExecuteTx: func(b history.ExecuteTxRequest) history.RequestBody {
			// None means that no earlier request of the worker was answered
			// OK with a stamp, as when each one ended unknown or failed in a
			// fault run. The request then has no token to send, and goes
			// without after_stamp, so no check expects an order of it.
			if afterStamp.IsSome() {
				b.AfterStamp = afterStamp
			}
			return b
		},
		Transaction: func(b history.TransactionRequest) history.RequestBody {
			// None means that no earlier request of the worker was answered
			// OK with a stamp, as when each one ended unknown or failed in a
			// fault run. The request then has no token to send, and goes
			// without after_stamp, so no check expects an order of it.
			if afterStamp.IsSome() {
				b.AfterStamp = afterStamp
			}
			return b
		},
		Query: func(b history.QueryRequest) history.RequestBody {
			err = errors.New("AfterLastStamp cannot be set on a Query request")
			return b
		},
		Control: func(b history.ControlRequest) history.RequestBody {
			err = errors.New("AfterLastStamp cannot be set on a Control request")
			return b
		},
	})
	return err
}

func (c *serverClient) sendOpEndCausal(ctx context.Context, life, w int, p workload.TxOp, minCatalogVersion string, afterStamp opt.Val[string], rec *recorder, causal []history.CausalSettlement) (history.EndRequestEvent, string, error) {
	req, err := requestOfTxOp(c.entry, life, p, minCatalogVersion)
	if err != nil {
		return history.EndRequestEvent{}, "", fmt.Errorf("worker %d: build request: %w", w, err)
	}
	if len(causal) > 0 {
		if ex, ok := req.ExecuteTx(); ok {
			ex.CausalSettlements = slices.Clone(causal)
			req.Body = ex
		}
	}
	if p.AfterLastStamp {
		if err := applyAfterStamp(&req, afterStamp); err != nil {
			return history.EndRequestEvent{}, "", fmt.Errorf("worker %d: %w", w, err)
		}
	}
	c.auth.applyRequest(&req)
	if err := c.awaitOpPreconditions(ctx, p); err != nil {
		return history.EndRequestEvent{}, "", fmt.Errorf("worker %d: %w", w, err)
	}
	op, err := rec.request(w, req)
	if err != nil {
		return history.EndRequestEvent{}, "", fmt.Errorf("worker %d: record the start of a request: %w", w, err)
	}
	type sendOut struct {
		end history.EndRequestEvent
		ver string
		// skipped is the between-sequence of a Transaction that ended before
		// its client sent it.
		skipped opt.Val[workload.TxBetween]
		err     error
	}
	runTx := func(spec txRunSpec, btw opt.Val[workload.TxBetween]) sendOut {
		spec.stepCausal = causal
		if txReq, ok := req.Transaction(); ok {
			spec.afterStamp = txReq.AfterStamp
		}
		var ver string
		skipped := btw
		between := func() error { return nil }
		if b, ok := btw.Get(); ok {
			between = func() error {
				skipped = opt.None[workload.TxBetween]()
				var berr error
				ver, berr = c.sendBetween(ctx, life, w, b, minCatalogVersion, rec)
				return berr
			}
		}
		end, terr := c.sendTransaction(ctx, op, w, spec, rec, between)
		return sendOut{end: end, ver: ver, skipped: skipped, err: terr}
	}
	res := p.Match(workload.TxOpBodyCases[sendOut]{
		ExecuteTx: func(b workload.ExecuteTxBody) sendOut {
			end, rerr := c.sendRequest(ctx, &req, b.Limit, b.Cut)
			return sendOut{end: end, err: rerr}
		},
		ExecuteTxPageWalk: func(workload.ExecuteTxPageWalkBody) sendOut {
			return sendOut{err: errors.New("ExecuteTxPageWalkBody must be dispatched via trySendPageWalk")}
		},
		Query: func(b workload.QueryBody) sendOut {
			end, rerr := c.sendRequest(ctx, &req, b.Limit, opt.None[workload.BatchCut]())
			return sendOut{end: end, err: rerr}
		},
		QueryPageWalk: func(workload.QueryPageWalkBody) sendOut {
			return sendOut{err: errors.New("QueryPageWalkBody must be dispatched via trySendPageWalk")}
		},
		Transaction: func(b workload.TransactionBody) sendOut {
			btw := opt.None[workload.TxBetween]()
			if cont, ok := b.Continuation.Get(); ok {
				btw = cont.Between
			}
			return runTx(txDirectRunOf(p, minCatalogVersion, b), btw)
		},
		TransactionPageWalk: func(b workload.TransactionPageWalkBody) sendOut {
			return runTx(txPageWalkRunOf(p, minCatalogVersion, b), opt.None[workload.TxBetween]())
		},
	})
	if res.err != nil {
		return history.EndRequestEvent{}, "", fmt.Errorf("worker %d, operation %d: %w", w, op, res.err)
	}
	rec.answer(op, w, res.end)
	if res.end.Cut {
		if err := c.reconnect(); err != nil {
			return history.EndRequestEvent{}, "", fmt.Errorf("worker %d, operation %d: %w", w, op, err)
		}
	}
	ver := res.ver
	if resp, ok := res.end.Response.Get(); ok && resp.CatalogVersion != "" {
		ver = resp.CatalogVersion
	}
	// The requests that the worker plans after a Transaction need the changes
	// of its between-sequence, also when the server refused the Transaction
	// before its client sent them. They go after the end of the Transaction is
	// recorded, so that no check takes them to run across it. Only an answer of
	// the server that refused the Transaction sends them. A cut, a lost
	// connection, an error with no reason, and a replayed BeginTx end with no
	// reason, and LEADER_UNAVAILABLE is of a server that stops: NoAnswer holds
	// for each of them.
	reason, _ := res.end.Reason.Get()
	if b, ok := res.skipped.Get(); ok && !workload.NoAnswer(reason) && sentAfterRefusal(b) {
		if ver, err = c.sendBetween(ctx, life, w, b, minCatalogVersion, rec); err != nil {
			return history.EndRequestEvent{}, "", fmt.Errorf("worker %d, operation %d: %w", w, op, err)
		}
	}
	return res.end, ver, nil
}

// sendBetween sends the requests of the between-sequence b, and returns the
// last catalog version that one of them returned, or "" when none did. A
// request that needs the latest catalog asks for that version, or for
// minCatalogVersion before the first one.
func (c *serverClient) sendBetween(ctx context.Context, life, w int, b workload.TxBetween, minCatalogVersion string, rec *recorder) (string, error) {
	latest, ver := minCatalogVersion, ""
	for _, step := range b.Ops() {
		bm := ""
		if step.MinLatestCatalog {
			bm = latest
		}
		_, stepVer, _, err := c.sendOp(ctx, life, w, step, bm, rec)
		if err != nil {
			return "", err
		}
		if stepVer != "" {
			latest, ver = stepVer, stepVer
		}
	}
	return ver, nil
}

// sentAfterRefusal reports whether the client still sends the between-sequence
// b when the server refused its Transaction before the client sent it. The
// changes of a straddle or plain sequence are part of the plan of the worker.
// A forced or fence-race sequence only makes that Transaction fail.
func sentAfterRefusal(b workload.TxBetween) bool {
	return b.Match(workload.TxBetweenCases[bool]{
		FenceRace: func(workload.BetweenFenceRace) bool { return false },
		Forced:    func(workload.BetweenForced) bool { return false },
		Straddle:  func(workload.BetweenStraddle) bool { return true },
		Plain:     func(workload.BetweenPlain) bool { return true },
	})
}

// sendRequest sends the batch or the Query req, and returns the end of its
// operation. With cut present, it cuts the connections of the client after the
// delay of the cut, when the request has not ended then.
func (c *serverClient) sendRequest(ctx context.Context, req *history.Request, limit time.Duration, cutOpt opt.Val[workload.BatchCut]) (history.EndRequestEvent, error) {
	opCtx, cancel := ctx, context.CancelFunc(func() {})
	if limit > 0 {
		//testcheck:allow the client gives up on the request at its limit, as a client of the DB does, so that the outcome is unknown
		opCtx, cancel = context.WithTimeout(ctx, limit)
	}
	defer cancel()
	tenantPaged := req.Tenant.IsSome() && workload.HasPagedStep(req.Steps())
	batchCut, hasCut := cutOpt.Get()
	if !hasCut {
		res, sendErr := c.send(opCtx, req)
		if end, ok, err := expectedFailureEnd(sendErr, false, req); ok || err != nil {
			return end, err
		}
		return requestEnd(res, sendErr, false, req, tenantPaged)
	}
	//testcheck:allow the client cuts its connection at a time in the middle of the request, as a client that goes away does
	at, stopAt := context.WithTimeout(context.Background(), batchCut.Delay)
	defer stopAt()
	cutErr := make(chan error, 1)
	stop := context.AfterFunc(at, func() { cutErr <- c.cut() })
	res, sendErr := c.send(opCtx, req)
	cut := !stop()
	if cut {
		if err := <-cutErr; err != nil {
			return history.EndRequestEvent{}, err
		}
	}
	if end, ok, err := expectedFailureEnd(sendErr, cut, req); ok || err != nil {
		return end, err
	}
	return requestEnd(res, sendErr, cut, req, tenantPaged)
}

// requestEnd returns the end of the operation of a batch or a Query that
// ended with the response res or the error sendErr. cut says that the client
// cut its connection while the request ran.
func requestEnd(res *history.Response, sendErr error, cut bool, req *history.Request, tenantPaged bool) (history.EndRequestEvent, error) {
	var info errorInfo
	if ce, ok := errors.AsType[*connect.Error](sendErr); ok && ce.IsRemote() {
		var ierr error
		if info, ierr = errorInfoOf(ce); ierr != nil {
			return history.EndRequestEvent{}, ierr
		}
		if probeAdmitsRemoteFailure(req, info) || (tenantPaged && info.reason == reasons.InvalidRequest.Reason()) {
			end := history.EndRequestEvent{Outcome: history.Fail, Code: optString(ce.Code().String()), Reason: optString(info.reason), Cut: cut, Error: optString(sendErr.Error())}
			applyErrorInfo(&end, info)
			return end, nil
		}
	}
	o, code, reason, err := outcomeOf(sendErr)
	if end, handled, perr := probeEndAfterOutcome(req, sendErr, o, cut); handled || perr != nil {
		return end, perr
	}
	if err != nil {
		return history.EndRequestEvent{}, err
	}
	end := history.EndRequestEvent{Outcome: o, Response: optResponse(res), Code: optString(code), Reason: optString(reason), Cut: cut}
	applyErrorInfo(&end, info)
	if sendErr != nil {
		end.Error = opt.Some(sendErr.Error())
	}
	return end, nil
}

// rowsAndEventOp returns a single transaction that atomically writes the
// rows of a table and an event of a Stream on one shard, with the tenant ID
// tn, or with none when tn is "". When it has no EmitMutation, it also runs
// as an interactive Transaction (including rollbacks) via sendMode.
func rowsAndEventOp(p *workload.Planner, rng *rand.Rand, modes *rand.Rand, tn string) workload.TxOp {
	steps := p.Writes(rng, tn)
	events := p.Events(rng, tn, 1, false)
	events[0].Stream = workload.KeepStream
	if rng.IntN(2) == 0 {
		events[0].Structured = false
	}
	emitSQL, emits := p.EmitSteps(tn, events)
	steps = append(steps, emitSQL...)
	op := workload.ExecuteTxOp(tn, p.MarkedIn(tn, steps)...)
	ex, _ := op.ExecuteTx()
	ex.Emits = emits
	op.Body = ex
	if len(emits) == 0 {
		return p.SendMode(modes, op)
	}
	return op
}

// expectedFailureEnd returns the end of the operation of a request that
// expects a failure, when it ended with that failure: a batch of a REDRIVE
// near the limit of the writes that failed with TX_TOO_LARGE and
// limit=writes. ok is false for another end, which the checks then compare
// with what the request expects.
func expectedFailureEnd(sendErr error, cut bool, req *history.Request) (end history.EndRequestEvent, ok bool, err error) {
	ex, isEx := req.ExecuteTx()
	if !isEx || ex.Probe != opt.Some(history.RedriveExecuteTxProbe()) {
		return history.EndRequestEvent{}, false, nil
	}
	ce, isConnect := errors.AsType[*connect.Error](sendErr)
	if !isConnect || !ce.IsRemote() {
		return history.EndRequestEvent{}, false, nil
	}
	info, err := errorInfoOf(ce)
	if err != nil || info.reason != reasons.TxTooLarge.Reason() || info.limit != "writes" {
		return history.EndRequestEvent{}, false, err
	}
	end = history.EndRequestEvent{Outcome: history.Fail, Code: optString(ce.Code().String()), Reason: optString(info.reason), Cut: cut, Error: optString(sendErr.Error())}
	applyErrorInfo(&end, info)
	return end, true, nil
}

func stepTouchesStream(sql, name string) bool {
	p, err := syntax.Parse(sql)
	if err != nil {
		return false
	}
	switch s := p.Statement.(type) {
	case *syntax.Emit:
		return s.Stream != nil && s.Stream.Name.Name == name
	case *syntax.CreateStream:
		return s.Name != nil && s.Name.Name.Name == name
	case *syntax.AlterStream:
		return s.Name != nil && s.Name.Name.Name == name
	case *syntax.DropStream:
		return s.Name != nil && s.Name.Name.Name == name
	case *syntax.TruncateStream:
		return s.Stream != nil && s.Stream.Name.Name == name
	case *syntax.CreateEvent:
		return s.Name != nil && s.Name.Name.Name == name
	case *syntax.AlterEvent:
		return s.Name != nil && s.Name.Name.Name == name
	case *syntax.DropEvent:
		return s.Name != nil && s.Name.Name.Name == name
	case *syntax.TruncateEvent:
		return s.Event != nil && s.Event.Name.Name == name
	case *syntax.CreateConsumer:
		return s.Stream != nil && s.Stream.Name.Name == name
	case *syntax.Cancel:
		return s.Target != nil && s.Target.Name.Name == name
	case *syntax.Query:
		for _, sel := range s.Selects {
			if sel.From != nil {
				if tn, ok := sel.From.First.(*syntax.TableName); ok && tn.Name.Name.Name == name {
					return true
				}
			}
		}
	}
	return false
}
