package conformance

import (
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// The tests in this file send batches with an idempotency key: a resend of
// the same request, another request with the same key, two requests with
// one key at the same time, and a resend after the TTL.

// The faults of the test-only build that the tests of idempotency keys use.
const (
	// faultKeyWait holds a request whose key another transaction holds,
	// before it waits for that transaction.
	faultKeyWait = "idempotency_key_wait"
	// faultRemovalTurn holds the removal of the expired records between two
	// removals, until the test lets it go on.
	faultRemovalTurn = "idempotency_removal_turn"
)

// The table of the tests of idempotency keys: one counter, which each batch
// adds 1 to and reads, so that a batch that runs again changes the counter
// and its response.
const (
	createCounter = "CREATE TABLE counter (id INT64, n INT64, PRIMARY KEY (id))"
	addToCounter  = "UPDATE counter SET n = n + 1 WHERE id = 1"
	readCounter   = "SELECT n FROM counter WHERE id = 1"
)

// keyedAdd returns the request of a batch that adds 1 to the counter and
// reads it, with the idempotency key key and the TTL ttl. A zero ttl omits
// the TTL.
func keyedAdd(key string, ttl time.Duration) *osmiav1.ExecuteTxRequest {
	req := sqlBatch(addToCounter, readCounter)
	req.IdempotencyKey = key
	if ttl != 0 {
		req.IdempotencyTtl = durationpb.New(ttl)
	}
	return req
}

// counterIs fails the test unless the response res of a batch of keyedAdd
// read the counter n, with replayed as want.
func counterIs(t *testing.T, what string, got outcome, res *osmiav1.ExecuteTxResponse, n int64, replayed bool) {
	t.Helper()
	if got.code != 0 {
		t.Fatalf("%s = %v, want a response", what, got)
	}
	rows := res.GetResults()[1].GetRows().GetRows()
	if len(rows) != 1 || rows[0].GetValues()[0].GetInt64Value() != n || res.GetReplayed() != replayed {
		t.Fatalf("%s = %v, want the counter %d with replayed %v", what, got, n, replayed)
	}
}

// startCounter starts a server of the configuration cf with the table
// counter at 0, and returns a client of the entry point e.
func startCounter(t *testing.T, s *osmiaServer, e entryPoint) *client {
	t.Helper()
	cl := newClient(t, s, e)
	cl.execDDL(t, sqlStep(createCounter))
	cl.batch(t, sqlStep("INSERT INTO counter (id, n) VALUES (1, 0)"))
	return cl
}

// A resend of a request with a recorded key runs nothing, and gets the first
// response with replayed. Another request with the key fails with
// IDEMPOTENCY_KEY_REUSED, and runs nothing. The key of another tenant ID is
// another key, so the same request with only the tenant ID different runs
// again. A batch that fails records nothing, so its resend runs again.
func TestAResendWithARecordedKeyGetsTheFirstResponse(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("a resend of an interactive transaction gets only the first commit, and the server does not compare its statements"),
		run: func(t *testing.T, c combination) {
			cl := startCounter(t, startIn(t, c.configuration), c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"), sqlStep("CREATE TABLE tenant_counter (tenant_id tk_string, id INT64, n INT64, PRIMARY KEY (id)) TENANT KEY (tenant_id)"))
			cl.batchIn(t, "acme", sqlStep("INSERT INTO tenant_counter (id, n) VALUES (1, 0)"))
			cl.batchIn(t, "beta", sqlStep("INSERT INTO tenant_counter (id, n) VALUES (1, 0)"))
			got, first := cl.executeTxResponse(t, keyedAdd("order-1", 0))
			counterIs(t, "the first batch", got, first, 1, false)
			got, again := cl.executeTxResponse(t, keyedAdd("order-1", 0))
			counterIs(t, "the resend", got, again, 1, true)
			again.Replayed = false
			if !proto.Equal(again, first) {
				t.Errorf("the resend got %v, want the first response %v", again, first)
			}

			other := keyedAdd("order-1", 0)
			other.Steps = append(other.Steps, sqlStep("SELECT 1"))
			wantError(t, "another request with the key", cl.executeTx(t, other), connect.CodeFailedPrecondition, "IDEMPOTENCY_KEY_REUSED", nil)
			longer := keyedAdd("order-1", 2*time.Hour)
			wantError(t, "the request with another TTL", cl.executeTx(t, longer), connect.CodeFailedPrecondition, "IDEMPOTENCY_KEY_REUSED", nil)

			tenantAdd := func(tn string) *osmiav1.ExecuteTxRequest {
				req := sqlBatch("UPDATE tenant_counter SET n = n + 1 WHERE id = 1", "SELECT n FROM tenant_counter WHERE id = 1")
				req.Tenant = tenantKey(tn)
				req.IdempotencyKey = "order-tenant"
				return req
			}
			got, res := cl.executeTxResponse(t, tenantAdd("acme"))
			counterIs(t, "the request of tenant acme", got, res, 1, false)
			got, res = cl.executeTxResponse(t, tenantAdd("beta"))
			counterIs(t, "the request of tenant beta with the same key", got, res, 1, false)

			// A batch that fails records nothing.
			failing := keyedAdd("order-2", 0)
			failing.Steps = append(failing.Steps, sqlStep("INSERT INTO counter (id, n) VALUES (1, 0)"))
			want := failure{code: connect.CodeAlreadyExists, reason: "UNIQUE_VIOLATION", metadata: map[string]string{"objectType": "TABLE", "objectName": "public.counter", "constraint": "_pkey", "stepIndex": "2"}}
			checkFailure(t, "a keyed batch that fails", cl.executeTx(t, failing), want)
			checkFailure(t, "the resend of the batch that failed", cl.executeTx(t, failing), want)
			got, res = cl.executeTxResponse(t, keyedAdd("order-2", 0))
			counterIs(t, "another request with the key of the batch that failed", got, res, 2, false)
		},
	})
}

// The key has 1 to 255 printable ASCII characters, and the TTL is from 1
// second to 7 days. A TTL needs a key.
func TestTheKeyAndTheTTLFollowTheirRules(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			cl := startCounter(t, startIn(t, c.configuration), c.entryPoint)
			for _, tc := range []struct {
				name   string
				key    string
				ttl    *durationpb.Duration
				reason string
			}{
				{"a key of 256 bytes", strings.Repeat("k", 256), nil, "INVALID_VALUE"},
				{"a key with a line feed", "a\nb", nil, "INVALID_VALUE"},
				{"a TTL under 1 second", "k", durationpb.New(999 * time.Millisecond), "INVALID_VALUE"},
				{"a TTL over 7 days", "k", durationpb.New(7*24*time.Hour + time.Second), "INVALID_VALUE"},
				{"a TTL with no key", "", durationpb.New(time.Hour), "INVALID_REQUEST"},
			} {
				req := sqlBatch(addToCounter)
				req.IdempotencyKey, req.IdempotencyTtl = tc.key, tc.ttl
				wantError(t, tc.name, cl.executeTx(t, req), connect.CodeInvalidArgument, tc.reason, nil)
			}
			for _, key := range []string{" ~" + strings.Repeat("k", 253), "k"} {
				req := keyedAdd(key, 7*24*time.Hour)
				if got := cl.executeTx(t, req); got.code != 0 {
					t.Errorf("a batch with a key of %d bytes and a TTL of 7 days = %v, want a response", len(key), got)
				}
			}
			got, res := cl.executeTxResponse(t, keyedAdd("one-second", time.Second))
			counterIs(t, "a batch with a TTL of 1 second", got, res, 3, false)
		},
	})
}

// Two requests with one key at the same time run once. The second comes
// while the first is in progress, waits for it, and gets its response with
// replayed.
func TestTwoRequestsWithOneKeyAtTheSameTimeRunOnce(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s, control := startControlledIn(t, c.configuration)
			cl := startCounter(t, s, c.entryPoint)
			control(`{"op":"fault","kind":"disk","name":"` + faultKeyWait + `","on":true}`)
			var (
				second *osmiav1.ExecuteTxResponse
				err    error
				calls  *testworkers.Calls
			)
			got, first := heldTx(t, cl, control, keyedAdd("k", 0), func() {
				calls = testworkers.Start(1, func(int) error {
					second, err = cl.send(t.Context(), keyedAdd("k", 0))
					return nil
				})
				control(`{"op":"stalled","kind":"disk","name":"` + faultKeyWait + `"}`)
				control(`{"op":"fault","kind":"disk","name":"` + faultKeyWait + `","on":false}`)
			})
			counterIs(t, "the first request", got, first, 1, false)
			if werr := calls.Wait(); werr != nil {
				t.Fatal(werr)
			}
			secondOut := outcomeOf(t, "ExecuteTx", second, err)
			if c.sendMode == sendBatch {
				counterIs(t, "the second request", secondOut, second, 1, true)
			} else if secondOut.code != 0 || !second.GetReplayed() {
				t.Fatalf("the second interactive request = %v (replayed=%v), want committed with replayed", secondOut, second.GetReplayed())
			}
			if got := cl.batch(t, sqlStep(readCounter)); got[0].GetRows().GetRows()[0].GetValues()[0].GetInt64Value() != 1 {
				t.Errorf("the counter is %v, want 1", got[0].GetRows())
			}
		},
	})
}

// A record is valid until its commit time plus its TTL. A resend after that
// runs as a new transaction, and its response is the first response of the
// key from then on.
func TestAResendAfterTheTTLRunsAgain(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("a resend of an interactive transaction gets only the first commit, and the server does not compare its statements"),
		run: func(t *testing.T, c combination) {
			s, _, adv := startClockControlledIn(t, c.configuration)
			cl := startCounter(t, s, c.entryPoint)
			got, res := cl.executeTxResponse(t, keyedAdd("k", time.Second))
			counterIs(t, "the first request", got, res, 1, false)
			got, res = cl.executeTxResponse(t, keyedAdd("k", time.Second))
			counterIs(t, "the resend within the TTL", got, res, 1, true)
			adv(time.Second)
			got, res = cl.executeTxResponse(t, keyedAdd("k", time.Second))
			counterIs(t, "the resend after the TTL", got, res, 2, false)
			got, res = cl.executeTxResponse(t, keyedAdd("k", time.Second))
			counterIs(t, "the resend after the new commit", got, res, 2, true)
		},
	})
}

// The leader removes the expired records, and keeps the valid ones. The
// metrics of the records count the records that remain. The removal changes
// no result: a resend of the removed key runs as a new transaction, as it
// would with the expired record, and a resend of the valid key gets its
// first response.
func TestTheRemovalOfTheExpiredRecordsShowsInTheMetrics(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("a resend of an interactive transaction gets only the first commit, and the server does not compare its statements"),
		run: func(t *testing.T, c combination) {
			recordServerConfig(t, c.configuration)
			args := []string{"--listen", listenAnyPort}
			switch c.configuration {
			case configInMemory:
				args = append(args, "--in-memory")
			case configSingleNode:
				args = append(args, "--data-dir", t.TempDir())
			case configHighAvailability:
				t.Fatalf("unsupported configuration %q", c.configuration)
			}
			p, control := startControlled(t, args)
			control(`{"op":"clock","name":"` + faultOSClock + `","set":"` + clockStart + `"}`)
			control(`{"op":"fault","kind":"clock","name":"` + faultRemovalTurn + `","on":true}`)
			control(`{"op":"resume"}`)
			s := awaitServer(t, p)
			defer control(`{"op":"fault","kind":"clock","name":"` + faultRemovalTurn + `","on":false}`)
			// The first removal ran when the server started.
			control(`{"op":"stalled","kind":"clock","name":"` + faultRemovalTurn + `"}`)
			const records, bytes = "osmia_idempotency_records", "osmia_idempotency_record_bytes"
			cl := startCounter(t, s, c.entryPoint)
			if n := gauge(t, s, records); n != 0 {
				t.Fatalf("before the keyed batches, %s = %v, want 0", records, n)
			}
			got, res := cl.executeTxResponse(t, keyedAdd("short", time.Second))
			counterIs(t, "the batch with a short TTL", got, res, 1, false)
			got, res = cl.executeTxResponse(t, keyedAdd("long", time.Hour))
			counterIs(t, "the batch with a long TTL", got, res, 2, false)
			both := gauge(t, s, bytes)
			if n := gauge(t, s, records); n != 2 || both <= 0 {
				t.Fatalf("after two keyed batches, %s = %v and %s = %v, want 2 records of some bytes", records, n, bytes, both)
			}

			if c.configuration == configInMemory {
				advance(t, cl, time.Second)
			} else {
				control(`{"op":"clock","name":"` + faultOSClock + `","advance":"1s"}`)
			}
			control(`{"op":"pass","kind":"clock","name":"` + faultRemovalTurn + `"}`)
			control(`{"op":"stalled","kind":"clock","name":"` + faultRemovalTurn + `"}`)
			if n, b := gauge(t, s, records), gauge(t, s, bytes); n != 1 || b <= 0 || b >= both {
				t.Fatalf("after the removal, %s = %v and %s = %v, want 1 record of fewer bytes than %v", records, n, bytes, b, both)
			}
			got, res = cl.executeTxResponse(t, keyedAdd("short", time.Second))
			counterIs(t, "the resend of the removed key", got, res, 3, false)
			got, res = cl.executeTxResponse(t, keyedAdd("long", time.Hour))
			counterIs(t, "the resend of the valid key", got, res, 2, true)
		},
	})
}

// The record of the key counts toward the write limit of the transaction. A
// batch that only reads, whose response has 64 MiB, fails with TX_TOO_LARGE
// and limit=writes when it has a key, and commits without one.
func TestTheRecordOfTheKeyCountsTowardTheWriteLimit(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("the record of a key of a batch holds the results of its statements, and the record of an interactive transaction holds only its commit"),
		large:  true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			big := strings.Repeat("b", bigValueBytes)
			cl.execDDL(t, sqlStep(createBig), sqlStep(createSmall))
			cl.batch(t, &osmiav1.SqlStep{Sql: "INSERT INTO big (id, v) VALUES (1, $p1)", Params: paramsOf(stringValue(big))})
			_, sample := cl.executeTxResponse(t, sqlBatch("SELECT 1"))
			sampleWM := sample.GetWatermark()
			checkOpaqueWatermark(t, "ExecuteTx", sampleWM)
			sampleStamp := sample.GetStamp()
			checkOpaqueStamp(t, "ExecuteTx", sampleStamp)
			req, _ := sizedResponse(t, big, responseMaxBytes, sampleWM, sampleStamp)
			req.IdempotencyKey = "k"
			got := cl.executeTx(t, req)
			wantError(t, "a keyed batch with a response of 64 MiB", got, connect.CodeResourceExhausted, "TX_TOO_LARGE", map[string]string{"limit": "writes"})
			req.IdempotencyKey = ""
			if _, err := cl.rawTx(t.Context(), req); err != nil {
				t.Fatalf("the same batch without a key = %v, want the response", err)
			}
		},
	})
}

// keyedBegin returns BeginTx with the idempotency key key.
func keyedBegin(key string) *osmiav1.BeginTx { return &osmiav1.BeginTx{IdempotencyKey: key} }

// replayedCommit sends BeginTx b on a new stream of cl, and fails the test
// unless the answer is committed with replayed, and the stream then ends
// with no error.
func replayedCommit(t *testing.T, what string, cl *client, b *osmiav1.BeginTx) {
	t.Helper()
	tx := cl.transaction(t)
	got, res := tx.call(t, "BeginTx", beginMessage(b))
	if !res.GetCommitted().GetReplayed() {
		t.Fatalf("%s = %v, want committed with replayed", what, got)
	}
	if end, _ := tx.answer(t, "BeginTx"); end.response != endOfStream {
		t.Errorf("%s: after committed, the stream gives %v, want its end with no error", what, end)
	}
}

// counter returns the value of the counter, as Query reads it through cl.
func counter(t *testing.T, cl *client) int64 {
	t.Helper()
	got, res := cl.query(t, &osmiav1.QueryRequest{Sql: readCounter})
	if got.code != 0 || len(res.GetRows()) != 1 {
		t.Fatalf("Query of the counter = %v, want one row", got)
	}
	return res.GetRows()[0].GetValues()[0].GetInt64Value()
}

// A BeginTx with a key that a committed interactive transaction recorded
// ends the stream with committed and replayed, and runs nothing, whatever
// statements the client sends: an interactive transaction compares no
// statement. A batch with that key fails with IDEMPOTENCY_KEY_REUSED, and so
// does a BeginTx with a key that a batch recorded: a record replays only to
// the kind of RPC that wrote it. A transaction that rolls back records
// nothing.
func TestABeginWithARecordedKeyEndsWithTheFirstCommit(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		cl := startCounter(t, startIn(t, c.configuration), c.entryPoint)
		tx := cl.begin(t, keyedBegin("k"))
		tx.run(t, sqlStep(addToCounter))
		if got := tx.commit(t); got.code != 0 {
			t.Fatalf("the commit of the keyed transaction = %v, want committed", got)
		}
		replayedCommit(t, "the BeginTx with the recorded key", cl, keyedBegin("k"))
		if n := counter(t, cl); n != 1 {
			t.Fatalf("after the replay, the counter is %d, want 1", n)
		}
		wantError(t, "a batch with the key of the interactive transaction", cl.executeTx(t, keyedAdd("k", 0)), connect.CodeFailedPrecondition, "IDEMPOTENCY_KEY_REUSED", nil)

		got, res := cl.executeTxResponse(t, keyedAdd("b", 0))
		counterIs(t, "a keyed batch", got, res, 2, false)
		got, _ = cl.transaction(t).call(t, "BeginTx", beginMessage(keyedBegin("b")))
		checkFailure(t, "the BeginTx with the key of the batch", got, failure{connect.CodeFailedPrecondition, "IDEMPOTENCY_KEY_REUSED", map[string]string{}})

		tx = cl.begin(t, keyedBegin("r"))
		tx.run(t, sqlStep(addToCounter))
		if got, _ := tx.call(t, "RollbackTx", rollbackMessage); got.response != endOfStream {
			t.Fatalf("RollbackTx = %v, want the end of the stream", got)
		}
		tx = cl.begin(t, keyedBegin("r"))
		tx.run(t, sqlStep(addToCounter))
		if got := tx.commit(t); got.code != 0 {
			t.Fatalf("the commit after the rollback with the key = %v, want committed", got)
		}
		if n := counter(t, cl); n != 3 {
			t.Fatalf("the counter is %d, want 3", n)
		}

		got, _ = cl.transaction(t).call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{IdempotencyTtl: durationpb.New(time.Hour)}))
		checkFailure(t, "BeginTx with a TTL and no key", got, failure{connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{}})
		got, _ = cl.transaction(t).call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{IdempotencyKey: "k", IdempotencyTtl: durationpb.New(8 * 24 * time.Hour)}))
		checkFailure(t, "BeginTx with a TTL over 7 days", got, failure{connect.CodeInvalidArgument, "INVALID_VALUE", map[string]string{}})
	}))
}

// A BeginTx with a key that a transaction in progress holds waits until
// that transaction ends, and then answers from its commit: committed with
// replayed.
func TestABeginWaitsForATransactionWithItsKeyInProgress(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s, control := startControlledIn(t, c.configuration)
		cl := startCounter(t, s, c.entryPoint)
		first := cl.begin(t, keyedBegin("k"))
		first.run(t, sqlStep(addToCounter))

		control(`{"op":"fault","kind":"disk","name":"` + faultKeyWait + `","on":true}`)
		second := cl.transaction(t)
		var (
			got outcome
			res *osmiav1.TransactionResponse
		)
		calls := testworkers.Start(1, func(int) error {
			got, res = second.call(t, "BeginTx", beginMessage(keyedBegin("k")))
			return nil
		})
		control(`{"op":"stalled","kind":"disk","name":"` + faultKeyWait + `"}`)
		control(`{"op":"fault","kind":"disk","name":"` + faultKeyWait + `","on":false}`)
		if commit := first.commit(t); commit.code != 0 {
			t.Fatalf("the commit of the first transaction = %v, want committed", commit)
		}
		if err := calls.Wait(); err != nil {
			t.Fatal(err)
		}
		if !res.GetCommitted().GetReplayed() {
			t.Fatalf("the BeginTx that waited = %v, want committed with replayed", got)
		}
		if n := counter(t, cl); n != 1 {
			t.Fatalf("the counter is %d, want 1", n)
		}
	}))
}

// A DDL batch with an idempotency key replays its recorded response instead of
// failing with OBJECT_ALREADY_EXISTS, rejects a different DDL statement or TTL
// with IDEMPOTENCY_KEY_REUSED, and keeps its Meta idempotency record isolated
// from Shard-0 DML transactions using the same key.
func TestDDLIdempotencyReplayReuseAndShard0Isolation(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("DDL statements run in ExecuteTx batches"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)

			createReq := func(sql string, ttl time.Duration) *osmiav1.ExecuteTxRequest {
				req := sqlBatch(sql)
				req.IdempotencyKey = "ddl-k1"
				if ttl > 0 {
					req.IdempotencyTtl = durationpb.New(ttl)
				}
				return req
			}

			const createT1 = "CREATE TABLE ddl_t1 (id INT64, PRIMARY KEY (id))"
			got, res := cl.executeTxResponse(t, createReq(createT1, time.Hour))
			if got.code != 0 || res.GetReplayed() {
				t.Fatalf("initial keyed DDL = %v (replayed=%v), want ok and not replayed", got, res.GetReplayed())
			}

			// Exact replay returns the recorded response without OBJECT_ALREADY_EXISTS.
			got, res = cl.executeTxResponse(t, createReq(createT1, time.Hour))
			if got.code != 0 || !res.GetReplayed() {
				t.Fatalf("replayed keyed DDL = %v (replayed=%v), want ok and replayed", got, res.GetReplayed())
			}

			// Reusing the key for a different DDL statement fails with IDEMPOTENCY_KEY_REUSED.
			wantError(t, "different DDL with same key",
				cl.executeTx(t, createReq("CREATE TABLE ddl_t2 (id INT64, PRIMARY KEY (id))", time.Hour)),
				connect.CodeFailedPrecondition, "IDEMPOTENCY_KEY_REUSED", nil)

			// Reusing the key with a different TTL fails with IDEMPOTENCY_KEY_REUSED.
			wantError(t, "same DDL with different TTL",
				cl.executeTx(t, createReq(createT1, 2*time.Hour)),
				connect.CodeFailedPrecondition, "IDEMPOTENCY_KEY_REUSED", nil)

			// A Shard-0 DML batch using the exact same idempotency key is isolated
			// from the Meta DDL record: first run executes, second replays.
			dmlReq := createReq("INSERT INTO ddl_t1 (id) VALUES (1)", time.Hour)
			got, res = cl.executeTxResponse(t, dmlReq)
			if got.code != 0 || res.GetReplayed() {
				t.Fatalf("first Shard-0 DML with DDL key = %v (replayed=%v), want ok and not replayed", got, res.GetReplayed())
			}
			got, res = cl.executeTxResponse(t, dmlReq)
			if got.code != 0 || !res.GetReplayed() {
				t.Fatalf("replayed Shard-0 DML with DDL key = %v (replayed=%v), want ok and replayed", got, res.GetReplayed())
			}
			gotQ, resQ := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT count(*) FROM ddl_t1"})
			if gotQ.code != 0 || len(resQ.GetRows()) != 1 || resQ.GetRows()[0].GetValues()[0].GetInt64Value() != 1 {
				t.Fatalf("row count in ddl_t1 = %v (%v), want 1", gotQ, resQ.GetRows())
			}
		},
	})
}

// The record of a key of a Transaction holds its BeginTx: a BeginTx with
// the same key and fingerprint replays the first commit with replayed, and a
// BeginTx with another fingerprint or TTL fails with IDEMPOTENCY_KEY_REUSED. A
// fingerprint over 64 bytes fails with INVALID_VALUE, and a fingerprint
// with no key with INVALID_REQUEST.
func TestTheFingerprintOfABeginIsPartOfItsRecord(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		cl := startCounter(t, startIn(t, c.configuration), c.entryPoint)
		begin := &osmiav1.BeginTx{IdempotencyKey: "k", IdempotencyFingerprint: []byte("order")}
		tx := cl.begin(t, begin)
		tx.run(t, sqlStep(addToCounter))
		tx.run(t, sqlStep(readCounter))
		if got := tx.commit(t); got.code != 0 {
			t.Fatalf("the first commit = %v, want committed", got)
		}
		replayedCommit(t, "the BeginTx with the recorded key", cl, &osmiav1.BeginTx{IdempotencyKey: "k", IdempotencyFingerprint: []byte("order")})
		if n := counter(t, cl); n != 1 {
			t.Fatalf("after the replay, the counter is %d, want 1", n)
		}
		for _, b := range []*osmiav1.BeginTx{
			{IdempotencyKey: "k", IdempotencyFingerprint: []byte("refund")},
			{IdempotencyKey: "k"},
			{IdempotencyKey: "k", IdempotencyFingerprint: []byte("order"), IdempotencyTtl: durationpb.New(2 * time.Hour)},
		} {
			got, _ := cl.transaction(t).call(t, "BeginTx", beginMessage(b))
			checkFailure(t, "a BeginTx with the key and another begin", got, failure{connect.CodeFailedPrecondition, "IDEMPOTENCY_KEY_REUSED", map[string]string{}})
		}
		got, _ := cl.transaction(t).call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{IdempotencyKey: "f", IdempotencyFingerprint: make([]byte, 65)}))
		checkFailure(t, "a fingerprint of 65 bytes", got, failure{connect.CodeInvalidArgument, "INVALID_VALUE", map[string]string{}})
		got, _ = cl.transaction(t).call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{IdempotencyFingerprint: []byte("order")}))
		checkFailure(t, "a fingerprint with no key", got, failure{connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{}})
		tx = cl.begin(t, &osmiav1.BeginTx{IdempotencyKey: "f", IdempotencyFingerprint: make([]byte, 64)})
		if got := tx.commit(t); got.code != 0 {
			t.Fatalf("the commit with a fingerprint of 64 bytes = %v, want committed", got)
		}
	}))
}

func gaugeWithBearer(t *testing.T, s *osmiaServer, token, name string) float64 {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, s.baseURL()+"/metrics", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(token))
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != http.StatusOK {
		_ = res.Body.Close()
		t.Fatalf("GET /metrics = %d, want 200", res.StatusCode)
	}
	parser := expfmt.NewTextParser(model.LegacyValidation)
	fams, err := parser.TextToMetricFamilies(res.Body)
	if cerr := res.Body.Close(); cerr != nil {
		t.Fatal(cerr)
	}
	if err != nil {
		t.Fatalf("parse /metrics: %v", err)
	}
	ms := fams[name].GetMetric()
	if len(ms) != 1 || ms[0].GetGauge() == nil {
		t.Fatalf("/metrics has %d series of %s, want one gauge", len(ms), name)
	}
	return ms[0].GetGauge().GetValue()
}

func dirSizeBytes(t *testing.T, dir string) int64 {
	t.Helper()
	var total int64
	err := filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		total += info.Size()
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", dir, err)
	}
	return total
}

// A role with only SELECT cannot create idempotency records by sending an
// all-read ExecuteTx with read_only=false and an idempotency key or TTL: every
// such request fails with INVALID_REQUEST before running, leaves zero
// idempotency records, and does not grow the data directory. Batches that
// include a writing step keep their record and replay even when that step
// matches zero rows.
func TestAQueryOnlyExecuteTxRefusesAnIdempotencyKey(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	recordServerConfig(t, configSingleNode)
	p, control := startControlled(t, []string{"--listen", listenAnyPort, "--data-dir", dir, "--auth"})
	control(`{"op":"clock","name":"` + faultOSClock + `","set":"` + clockStart + `"}`)
	control(`{"op":"resume"}`)
	s := awaitServer(t, p)
	defer func() {
		if code := s.stop(t); code != 0 {
			t.Fatalf("server exited with %d, want 0", code)
		}
	}()

	rawAdmin, err := os.ReadFile(filepath.Join(dir, "admin-token"))
	if err != nil {
		t.Fatal(err)
	}
	admin := newBearerClient(t, s, string(rawAdmin))
	readerTok, readerHex := makeBearerToken(t)
	if _, err := admin.db.ExecuteCatalogTx(t.Context(), &osmiav1.ExecuteCatalogTxRequest{
		Statements: []*osmiav1.SqlStep{
			sqlStep("CREATE TABLE docs (id INT64, body STRING, PRIMARY KEY (id))"),
			sqlStep("CREATE ROLE reader"),
			sqlStep("GRANT SELECT ON TABLE public.docs TO reader"),
			sqlStep("CREATE TOKEN reader_tok SET role = 'reader', sha256 = '" + readerHex + "'"),
		},
	}); err != nil {
		t.Fatalf("admin catalog setup: %v", err)
	}
	const rowBytes = 4 << 20
	if got := admin.executeTx(t, &osmiav1.ExecuteTxRequest{
		Steps: []*osmiav1.SqlStep{{
			Sql:    "INSERT INTO docs (id, body) VALUES (1, $body)",
			Params: map[string]*osmiav1.Value{"body": stringValue(strings.Repeat("x", rowBytes))},
		}},
	}); got.code != 0 {
		t.Fatalf("insert 4 MiB row: %v", got)
	}
	reader := newBearerClient(t, s, readerTok)
	if got := reader.executeTx(t, sqlBatch("INSERT INTO docs (id, body) VALUES (2, 'denied')")); got.code != connect.CodePermissionDenied {
		t.Fatalf("reader INSERT = %v, want PERMISSION_DENIED", got)
	}
	if got, res := reader.executeTxResponse(t, sqlBatch("SELECT id, body FROM docs WHERE id = 1")); got.code != 0 {
		t.Fatalf("unkeyed reader SELECT = %v, want ok", got)
	} else if rows := res.GetResults()[0].GetRows().GetRows(); len(rows) != 1 || len(rows[0].GetValues()[1].GetStringValue()) != rowBytes {
		t.Fatalf("unkeyed reader SELECT returned %d rows, want one %d-byte row", len(rows), rowBytes)
	}

	const records, recordBytes = "osmia_idempotency_records", "osmia_idempotency_record_bytes"
	beforeRecords := gaugeWithBearer(t, s, string(rawAdmin), records)
	beforeBytes := dirSizeBytes(t, dir)
	for i := range 10 {
		req := &osmiav1.ExecuteTxRequest{
			IdempotencyKey: fmt.Sprintf("ro-fill-%d", i),
			IdempotencyTtl: durationpb.New(7 * 24 * time.Hour),
			Steps:          sqlSteps("SELECT id, body FROM docs WHERE id = 1"),
		}
		checkFailure(t, fmt.Sprintf("reader keyed SELECT #%d", i), reader.executeTx(t, req), failure{connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{}})
	}
	for _, tc := range []struct {
		name string
		req  *osmiav1.ExecuteTxRequest
	}{
		{"EXPLAIN SELECT with key", &osmiav1.ExecuteTxRequest{IdempotencyKey: "ro-ex-sel", Steps: sqlSteps("EXPLAIN SELECT id FROM docs")}},
		{"EXPLAIN INSERT with key", &osmiav1.ExecuteTxRequest{IdempotencyKey: "ro-ex-ins", Steps: sqlSteps("EXPLAIN INSERT INTO docs (id, body) VALUES (2, 'x')")}},
		{"SELECT and EXPLAIN SELECT with key", &osmiav1.ExecuteTxRequest{IdempotencyKey: "ro-multi", Steps: sqlSteps("SELECT id FROM docs", "EXPLAIN SELECT id FROM docs")}},
		{"SELECT with TTL and no key", &osmiav1.ExecuteTxRequest{IdempotencyTtl: durationpb.New(time.Hour), Steps: sqlSteps("SELECT id FROM docs")}},
	} {
		checkFailure(t, tc.name, reader.executeTx(t, tc.req), failure{connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{}})
	}
	if afterRecords, afterRecBytes := gaugeWithBearer(t, s, string(rawAdmin), records), gaugeWithBearer(t, s, string(rawAdmin), recordBytes); afterRecords != beforeRecords || afterRecBytes != 0 {
		t.Fatalf("after rejected all-read keyed batches: records=%v (want %v), record_bytes=%v (want 0)", afterRecords, beforeRecords, afterRecBytes)
	}
	if afterBytes := dirSizeBytes(t, dir); afterBytes != beforeBytes {
		t.Fatalf("data directory grew from %d to %d bytes after rejected all-read keyed batches", beforeBytes, afterBytes)
	}

	// Zero-row writing steps (and mixed SELECT + zero-row write) keep their
	// record and replay.
	for _, tc := range []struct {
		name  string
		key   string
		steps []string
	}{
		{"UPDATE 0 rows", "wr-upd-0", []string{"UPDATE docs SET body = 'x' WHERE id = 999"}},
		{"DELETE 0 rows", "wr-del-0", []string{"DELETE FROM docs WHERE id = 999"}},
		{"SELECT plus UPDATE 0 rows", "wr-mix-0", []string{"SELECT id FROM docs WHERE id = 1", "UPDATE docs SET body = 'x' WHERE id = 999"}},
	} {
		req := &osmiav1.ExecuteTxRequest{
			IdempotencyKey: tc.key,
			Steps:          sqlSteps(tc.steps...),
		}
		got, first := admin.executeTxResponse(t, req)
		if got.code != 0 || first.GetReplayed() {
			t.Fatalf("%s first = (%v, replayed=%v), want ok and not replayed", tc.name, got, first.GetReplayed())
		}
		got, replay := admin.executeTxResponse(t, req)
		if got.code != 0 || !replay.GetReplayed() {
			t.Fatalf("%s replay = (%v, replayed=%v), want ok and replayed", tc.name, got, replay.GetReplayed())
		}
	}
	if got := gaugeWithBearer(t, s, string(rawAdmin), records); got != 3 {
		t.Fatalf("after 3 zero-row writing keyed batches: records=%v, want 3", got)
	}

	// Interactive Transaction with read_only=false and an idempotency key
	// executing only SELECT commits and replays an empty CommitTxResult.
	tx := admin.begin(t, &osmiav1.BeginTx{IdempotencyKey: "it-ro-1"})
	tx.run(t, sqlStep("SELECT id FROM docs WHERE id = 1"))
	if got := tx.commit(t); got.code != 0 {
		t.Fatalf("interactive read-only commit = %v, want ok", got)
	}
	replayedCommit(t, "interactive read-only replay", admin, &osmiav1.BeginTx{IdempotencyKey: "it-ro-1"})
	if got := gaugeWithBearer(t, s, string(rawAdmin), records); got != 4 {
		t.Fatalf("after interactive read-only keyed commit: records=%v, want 4", got)
	}
}
