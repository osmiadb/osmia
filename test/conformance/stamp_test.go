package conformance

import (
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"google.golang.org/protobuf/types/known/durationpb"
)

const stampPrefixLen = 83

func checkStampFormat(t *testing.T, what, s string) {
	t.Helper()
	if len(s) <= stampPrefixLen {
		t.Fatalf("%s stamp %q has length %d, want > %d", what, s, len(s), stampPrefixLen)
	}
	for i := range len(s) {
		if s[i] < 0x20 || s[i] > 0x7e {
			t.Fatalf("%s stamp %q contains non-printable ASCII byte 0x%02x at %d", what, s, s[i], i)
		}
	}
}

func checkStampPrefix(t *testing.T, what, a, b string) {
	t.Helper()
	checkStampFormat(t, what+" (first)", a)
	checkStampFormat(t, what+" (second)", b)
	if a[:stampPrefixLen] != b[:stampPrefixLen] {
		t.Fatalf("%s history prefix mismatch: %q vs %q", what, a[:stampPrefixLen], b[:stampPrefixLen])
	}
}

func TestStampOrderingAcrossRPCsAndModes(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("compares batch ExecuteTx/Query stamps identically across gRPC and HTTP/JSON; interactive BeginTx/CommitTx stamps are checked in TestStampInteractive"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
				sqlStep("CREATE TABLE items (id INT64, v STRING, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE plans (id INT64, lim INT64, PRIMARY KEY (id)) SHARED"),
				sqlStep("CREATE TABLE t_items (tenant_id tk_string, id INT64, v STRING, PRIMARY KEY (id)) TENANT KEY (tenant_id)"),
			)

			// Sequential committed writes satisfy strict ASCII '<' with matching 83-byte prefix.
			g1, w1Res := cl.executeTxResponse(t, sqlBatch("INSERT INTO items (id, v) VALUES (1, 'one')"))
			if g1.code != 0 {
				t.Fatalf("write 1 failed: %v", g1)
			}
			s1 := w1Res.GetStamp()
			checkStampFormat(t, "write 1", s1)

			g2, w2Res := cl.executeTxResponse(t, sqlBatch("INSERT INTO items (id, v) VALUES (2, 'two')"))
			if g2.code != 0 {
				t.Fatalf("write 2 failed: %v", g2)
			}
			s2 := w2Res.GetStamp()
			checkStampPrefix(t, "write 1 vs write 2", s1, s2)
			if s1 >= s2 {
				t.Fatalf("sequential writes not strictly ordered: %q !< %q", s1, s2)
			}

			// Reads (Query, read_only ExecuteTx, dry_run ExecuteTx, interactive read_only)
			// and a 0-row UPDATE without idempotency_key satisfy '>=' last write stamp.
			qGot, qRes := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT v FROM items WHERE id = 1"})
			if qGot.code != 0 {
				t.Fatalf("Query failed: %v", qGot)
			}
			checkStampPrefix(t, "write 2 vs Query", s2, qRes.GetStamp())
			if qRes.GetStamp() < s2 {
				t.Fatalf("Query stamp %q < write 2 stamp %q", qRes.GetStamp(), s2)
			}

			rawBatch := func(req *osmiav1.ExecuteTxRequest) (outcome, *osmiav1.ExecuteTxResponse) {
				t.Helper()
				res, err := cl.rawTx(t.Context(), req)
				return record(t, "ExecuteTx", res, err), res
			}
			roOut, roRes := rawBatch(&osmiav1.ExecuteTxRequest{Steps: sqlSteps("SELECT v FROM items WHERE id = 1"), ReadOnly: true})
			if roOut.code != 0 {
				t.Fatalf("ExecuteTx read_only failed: %v", roOut)
			}
			checkStampPrefix(t, "write 2 vs read_only", s2, roRes.GetStamp())
			if roRes.GetStamp() < s2 {
				t.Fatalf("read_only stamp %q < write 2 stamp %q", roRes.GetStamp(), s2)
			}

			dryOut, dryRes := rawBatch(&osmiav1.ExecuteTxRequest{Steps: sqlSteps("INSERT INTO items (id, v) VALUES (99, 'dry')"), DryRun: true})
			if dryOut.code != 0 {
				t.Fatalf("ExecuteTx dry_run failed: %v", dryOut)
			}
			checkStampPrefix(t, "write 2 vs dry_run", s2, dryRes.GetStamp())
			if dryRes.GetStamp() < s2 {
				t.Fatalf("dry_run stamp %q < write 2 stamp %q", dryRes.GetStamp(), s2)
			}

			zeroGot, zeroRes := cl.executeTxResponse(t, sqlBatch("UPDATE items SET v = 'x' WHERE id = 999999"))
			if zeroGot.code != 0 {
				t.Fatalf("0-row UPDATE failed: %v", zeroGot)
			}
			checkStampPrefix(t, "write 2 vs 0-row UPDATE", s2, zeroRes.GetStamp())
			if zeroRes.GetStamp() < s2 {
				t.Fatalf("0-row UPDATE stamp %q < write 2 stamp %q", zeroRes.GetStamp(), s2)
			}

			// Multi-frame streaming and paginated Query (including CROSS TENANT and system.*)
			// carry stamp only on the final frame. Each row exceeds half of the 1 MiB
			// queryPartBytes threshold so even a 2-row page spans multiple frames.
			bigVal := strings.Repeat("x", 600<<10)
			cl.batch(t,
				&osmiav1.SqlStep{Sql: "INSERT INTO items (id, v) VALUES (10, $p1), (11, $p2), (12, $p3)", Params: paramsOf(stringValue(bigVal), stringValue(bigVal), stringValue(bigVal))},
			)
			tSeedOut, tSeedRes := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
				Tenant: tenantKey("acme"),
				Steps:  sqlSteps("INSERT INTO t_items (id, v) VALUES (1, 'a')"),
			})
			if tSeedOut.code != 0 {
				t.Fatalf("tenant seed insert failed: %v", tSeedOut)
			}
			tSeedStamp := tSeedRes.GetStamp()
			checkStampFormat(t, "tenant seed insert", tSeedStamp)
			for _, tc := range []struct {
				name          string
				req           *osmiav1.QueryRequest
				wantRows      int
				minFrames     int
				wantNextToken bool
				wantMinStamp  string
			}{
				{"multi_frame_stream", &osmiav1.QueryRequest{Sql: "SELECT id, v FROM items WHERE id >= 10 ORDER BY id"}, 3, 2, false, ""},
				{"paginated_page1", &osmiav1.QueryRequest{Sql: "SELECT id, v FROM items WHERE id >= 10 ORDER BY id", PageSize: 2}, 2, 2, true, ""},
				{"cross_tenant", &osmiav1.QueryRequest{Sql: "CROSS TENANT SELECT id FROM t_items"}, 1, 1, false, tSeedStamp},
				{"system_tables", &osmiav1.QueryRequest{Sql: "SELECT table_name FROM system.tables"}, -1, 1, false, ""},
				{"system_jobs", &osmiav1.QueryRequest{Sql: "SELECT id FROM system.jobs"}, -1, 1, false, ""},
			} {
				stream, serr := cl.db.Query(t.Context(), tc.req)
				if serr != nil {
					t.Fatalf("Query %s start: %v", tc.name, serr)
				}
				var parts []*osmiav1.QueryResponse
				totalRows := 0
				for {
					part, rerr := stream.Receive()
					if errors.Is(rerr, io.EOF) {
						break
					}
					if rerr != nil {
						t.Fatalf("Query %s Receive: %v", tc.name, rerr)
					}
					parts = append(parts, part)
					totalRows += len(part.GetRows())
				}
				if cerr := stream.Close(); cerr != nil {
					t.Fatalf("Query %s Close: %v", tc.name, cerr)
				}
				if len(parts) < tc.minFrames {
					t.Fatalf("Query %s returned %d frame(s), want >= %d", tc.name, len(parts), tc.minFrames)
				}
				if tc.wantRows >= 0 && totalRows != tc.wantRows {
					t.Fatalf("Query %s rows = %d, want %d", tc.name, totalRows, tc.wantRows)
				}
				for i, p := range parts[:len(parts)-1] {
					if p.GetStamp() != "" {
						t.Fatalf("Query %s intermediate frame %d emitted stamp %q", tc.name, i, p.GetStamp())
					}
				}
				last := parts[len(parts)-1]
				if tc.wantNextToken && last.GetNextPageToken() == "" {
					t.Fatalf("Query %s final frame missing next_page_token", tc.name)
				}
				base := s2
				if tc.wantMinStamp != "" {
					base = tc.wantMinStamp
				}
				checkStampPrefix(t, "Query "+tc.name, base, last.GetStamp())
				if tc.wantMinStamp != "" && last.GetStamp() < tc.wantMinStamp {
					t.Fatalf("Query %s stamp %q < tenant write stamp %q", tc.name, last.GetStamp(), tc.wantMinStamp)
				}
			}

			// Seed one row for tenant "idle" before advancing Global so the 0-row
			// UPDATE below evaluates the SHARED subquery in both batch and interactive modes.
			idleSeedOut, _ := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
				Tenant: tenantKey("idle"),
				Steps:  sqlSteps("INSERT INTO t_items (id, v) VALUES (1, 'seed')"),
			})
			if idleSeedOut.code != 0 {
				t.Fatalf("tenant idle seed insert failed: %v", idleSeedOut)
			}

			// Tenant SHARED table read max stamp: advance Global ahead of idle Tenant Shard.
			// Repeat several Global writes so Global's stamp is strictly ahead.
			var globalStamp string
			for i := range 3 {
				gg, gr := rawBatch(&osmiav1.ExecuteTxRequest{
					Steps: []*osmiav1.SqlStep{{Sql: "INSERT INTO plans (id, lim) VALUES ($p1, 100)", Params: paramsOf(int64Value(int64(i + 1)))}},
				})
				if gg.code != 0 {
					t.Fatalf("Global SHARED write %d failed: %v", i, gg)
				}
				globalStamp = gr.GetStamp()
			}
			checkStampFormat(t, "global SHARED write", globalStamp)

			// Tenant Query, read_only tx, 0-row write without key, and 0-row write with key reading SHARED table.
			tqOut, tqRes := cl.query(t, &osmiav1.QueryRequest{Tenant: tenantKey("idle"), Sql: "SELECT lim FROM plans WHERE id = 1"})
			if tqOut.code != 0 {
				t.Fatalf("tenant SHARED Query failed: %v", tqOut)
			}
			checkStampPrefix(t, "global vs tenant SHARED Query", globalStamp, tqRes.GetStamp())
			if tqRes.GetStamp() < globalStamp {
				t.Fatalf("tenant SHARED Query stamp %q < global %q", tqRes.GetStamp(), globalStamp)
			}

			troOut, troRes := rawBatch(&osmiav1.ExecuteTxRequest{
				Tenant:   tenantKey("idle"),
				Steps:    sqlSteps("SELECT lim FROM plans WHERE id = 1"),
				ReadOnly: true,
			})
			if troOut.code != 0 {
				t.Fatalf("tenant SHARED read_only failed: %v", troOut)
			}
			checkStampPrefix(t, "global vs tenant SHARED read_only", globalStamp, troRes.GetStamp())
			if troRes.GetStamp() < globalStamp {
				t.Fatalf("tenant SHARED read_only stamp %q < global %q", troRes.GetStamp(), globalStamp)
			}

			tzOut, tzRes := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
				Tenant: tenantKey("idle"),
				Steps:  sqlSteps("UPDATE t_items SET v = 'z' WHERE id = 1 AND EXISTS (SELECT 1 FROM plans WHERE id = 999)"),
			})
			if tzOut.code != 0 {
				t.Fatalf("tenant SHARED 0-row write failed: %v", tzOut)
			}
			checkStampPrefix(t, "global vs tenant SHARED 0-row write", globalStamp, tzRes.GetStamp())
			if tzRes.GetStamp() < globalStamp {
				t.Fatalf("tenant SHARED 0-row write stamp %q < global %q", tzRes.GetStamp(), globalStamp)
			}

			tkOut, tkRes := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
				Tenant:         tenantKey("idle"),
				IdempotencyKey: "idle-shared-zero-" + string(c.sendMode),
				Steps:          sqlSteps("UPDATE t_items SET v = 'z' WHERE id = 1 AND EXISTS (SELECT 1 FROM plans WHERE id = 999)"),
			})
			if tkOut.code != 0 {
				t.Fatalf("tenant SHARED keyed 0-row write failed: %v", tkOut)
			}
			checkStampPrefix(t, "global vs tenant SHARED keyed 0-row write", globalStamp, tkRes.GetStamp())
			if tkRes.GetStamp() <= globalStamp {
				t.Fatalf("tenant SHARED keyed 0-row write stamp %q <= global %q", tkRes.GetStamp(), globalStamp)
			}

			// Same-history idempotency replay returns the exact original stamp.
			replayOut, replayRes := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
				Tenant:         tenantKey("idle"),
				IdempotencyKey: "idle-shared-zero-" + string(c.sendMode),
				Steps:          sqlSteps("UPDATE t_items SET v = 'z' WHERE id = 1 AND EXISTS (SELECT 1 FROM plans WHERE id = 999)"),
			})
			if replayOut.code != 0 || !replayRes.GetReplayed() || replayRes.GetStamp() != tkRes.GetStamp() {
				t.Fatalf("same-history replay = (%v, replayed=%v, stamp=%q), want %q", replayOut, replayRes.GetReplayed(), replayRes.GetStamp(), tkRes.GetStamp())
			}

			// Tenant read NOT referencing any SHARED table on a fresh idle tenant returns a stamp
			// strictly behind the later Global SHARED write (does not touch Global).
			var gNext string
			for i := range 3 {
				gNextOut, gNextRes := rawBatch(&osmiav1.ExecuteTxRequest{
					Steps: []*osmiav1.SqlStep{{Sql: "INSERT INTO plans (id, lim) VALUES ($p1, 100)", Params: paramsOf(int64Value(int64(90 + i)))}},
				})
				if gNextOut.code != 0 {
					t.Fatalf("Global follow-up write %d failed: %v", i, gNextOut)
				}
				gNext = gNextRes.GetStamp()
			}
			nsOut, nsRes := cl.query(t, &osmiav1.QueryRequest{Tenant: tenantKey("no-shared"), Sql: "SELECT id FROM t_items WHERE id = 1"})
			if nsOut.code != 0 {
				t.Fatalf("tenant non-SHARED Query failed: %v", nsOut)
			}
			checkStampPrefix(t, "global vs non-SHARED tenant Query", gNext, nsRes.GetStamp())
			if nsRes.GetStamp() >= gNext {
				t.Fatalf("non-SHARED tenant Query stamp %q >= later global write %q", nsRes.GetStamp(), gNext)
			}
		},
	})
}

func TestStampInteractive(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t,
			sqlStep("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
			sqlStep("CREATE TABLE items (id INT64, v STRING, PRIMARY KEY (id))"),
			sqlStep("CREATE TABLE plans (id INT64, lim INT64, PRIMARY KEY (id)) SHARED"),
			sqlStep("CREATE TABLE t_items (tenant_id tk_string, id INT64, v STRING, PRIMARY KEY (id)) TENANT KEY (tenant_id)"),
		)

		// Sequential interactive writes satisfy strict ASCII '<' with matching prefix.
		tx1 := cl.begin(t, &osmiav1.BeginTx{IdempotencyKey: "it-s1"})
		tx1.run(t, sqlStep("INSERT INTO items (id, v) VALUES (1, 'one')"))
		g1, r1 := tx1.call(t, "CommitTx", commitMessage)
		if g1.code != 0 {
			t.Fatalf("interactive write 1 failed: %v", g1)
		}
		s1 := r1.GetCommitted().GetStamp()
		checkStampFormat(t, "interactive write 1", s1)

		tx2 := cl.begin(t, &osmiav1.BeginTx{})
		tx2.run(t, sqlStep("INSERT INTO items (id, v) VALUES (2, 'two')"))
		g2, r2 := tx2.call(t, "CommitTx", commitMessage)
		if g2.code != 0 {
			t.Fatalf("interactive write 2 failed: %v", g2)
		}
		s2 := r2.GetCommitted().GetStamp()
		checkStampPrefix(t, "interactive write 1 vs 2", s1, s2)
		if s1 >= s2 {
			t.Fatalf("interactive sequential writes not strictly ordered: %q !< %q", s1, s2)
		}

		// Read-only interactive tx returns >= s2.
		roTx := cl.begin(t, &osmiav1.BeginTx{ReadOnly: true})
		roTx.run(t, sqlStep("SELECT v FROM items WHERE id = 1"))
		rcGot, rcRes := roTx.call(t, "CommitTx", commitMessage)
		if rcGot.code != 0 {
			t.Fatalf("interactive read_only CommitTx failed: %v", rcGot)
		}
		checkStampPrefix(t, "interactive write 2 vs read_only", s2, rcRes.GetCommitted().GetStamp())
		if rcRes.GetCommitted().GetStamp() < s2 {
			t.Fatalf("interactive read_only stamp %q < write 2 stamp %q", rcRes.GetCommitted().GetStamp(), s2)
		}

		// Same-history BeginTx replay returns exact original s1, not s2.
		repTx := cl.transaction(t)
		rpGot, rpRes := repTx.call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{IdempotencyKey: "it-s1"}))
		if rpGot.code != 0 || !rpRes.GetCommitted().GetReplayed() || rpRes.GetCommitted().GetStamp() != s1 {
			t.Fatalf("interactive replay = (%v, %v), want replayed stamp %q", rpGot, rpRes, s1)
		}

		// Tenant SHARED 0-row interactive writes (unkeyed >= global, keyed > global).
		seedTx := cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("idle")})
		seedTx.run(t, sqlStep("INSERT INTO t_items (id, v) VALUES (1, 'seed')"))
		if sg, _ := seedTx.call(t, "CommitTx", commitMessage); sg.code != 0 {
			t.Fatalf("interactive idle seed failed: %v", sg)
		}
		var globalStamp string
		for i := range 3 {
			gTx := cl.begin(t, &osmiav1.BeginTx{})
			gTx.run(t, &osmiav1.SqlStep{Sql: "INSERT INTO plans (id, lim) VALUES ($p1, 100)", Params: paramsOf(int64Value(int64(i + 1)))})
			gg, gr := gTx.call(t, "CommitTx", commitMessage)
			if gg.code != 0 {
				t.Fatalf("global SHARED write %d failed: %v", i, gg)
			}
			globalStamp = gr.GetCommitted().GetStamp()
		}
		tzTx := cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("idle")})
		tzTx.run(t, sqlStep("UPDATE t_items SET v = 'z' WHERE id = 1 AND EXISTS (SELECT 1 FROM plans WHERE id = 999)"))
		tzGot, tzRes := tzTx.call(t, "CommitTx", commitMessage)
		if tzGot.code != 0 {
			t.Fatalf("interactive SHARED 0-row write failed: %v", tzGot)
		}
		checkStampPrefix(t, "global vs interactive SHARED 0-row write", globalStamp, tzRes.GetCommitted().GetStamp())
		if tzRes.GetCommitted().GetStamp() < globalStamp {
			t.Fatalf("interactive SHARED 0-row write stamp %q < global %q", tzRes.GetCommitted().GetStamp(), globalStamp)
		}

		tkTx := cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("idle"), IdempotencyKey: "it-shared-zero"})
		tkTx.run(t, sqlStep("UPDATE t_items SET v = 'z' WHERE id = 1 AND EXISTS (SELECT 1 FROM plans WHERE id = 999)"))
		tkGot, tkRes := tkTx.call(t, "CommitTx", commitMessage)
		if tkGot.code != 0 {
			t.Fatalf("interactive SHARED keyed 0-row write failed: %v", tkGot)
		}
		checkStampPrefix(t, "global vs interactive SHARED keyed 0-row write", globalStamp, tkRes.GetCommitted().GetStamp())
		if tkRes.GetCommitted().GetStamp() <= globalStamp {
			t.Fatalf("interactive SHARED keyed 0-row write stamp %q <= global %q", tkRes.GetCommitted().GetStamp(), globalStamp)
		}
	}))
}

func TestStampReplayAcrossRestoreCloneAndTakeover(t *testing.T) {
	parallel(t)
	admission.AdmitWeight(t, serverWeight(false))

	bdir := t.TempDir()
	srcDir := t.TempDir()
	t0, err := time.Parse(time.RFC3339, clockStart)
	if err != nil {
		t.Fatal(err)
	}
	s, ask := startBackupServer(t, srcDir, "file://"+bdir, nil, nil, true)
	clk := &outboxClock{control: func(r string) { ask(r) }, ask: ask, t0: t0, now: t0}
	cl := newClient(t, s, entryGRPC)

	cl.execDDL(t, sqlStep("CREATE TABLE items (id INT64, v STRING, PRIMARY KEY (id))"))

	batchReq := &osmiav1.ExecuteTxRequest{
		IdempotencyKey: "stamp-batch-key",
		IdempotencyTtl: durationpb.New(time.Hour),
		Steps:          sqlSteps("INSERT INTO items (id, v) VALUES (1, 'one')"),
	}
	bGot, bRes := cl.executeTxResponse(t, batchReq)
	if bGot.code != 0 {
		t.Fatalf("seed batch: %v", bGot)
	}
	oldBatchStamp := bRes.GetStamp()
	checkStampFormat(t, "seed batch", oldBatchStamp)

	tx := cl.begin(t, &osmiav1.BeginTx{
		IdempotencyKey: "stamp-tx-key",
		IdempotencyTtl: durationpb.New(time.Hour),
	})
	tx.run(t, sqlStep("INSERT INTO items (id, v) VALUES (2, 'two')"))
	tcGot, tcRes := tx.call(t, "CommitTx", commitMessage)
	if tcGot.code != 0 {
		t.Fatalf("seed tx: %v", tcGot)
	}
	oldTxStamp := tcRes.GetCommitted().GetStamp()
	checkStampPrefix(t, "seed batch vs tx", oldBatchStamp, oldTxStamp)
	if oldBatchStamp >= oldTxStamp {
		t.Fatalf("seed stamps out of order: %q !< %q", oldBatchStamp, oldTxStamp)
	}

	// Advance a third write before backup cut so snapshot stamp > oldTxStamp.
	clk.step(time.Second)
	w3Got, w3Res := cl.executeTxResponse(t, sqlBatch("INSERT INTO items (id, v) VALUES (3, 'three')"))
	if w3Got.code != 0 || oldTxStamp >= w3Res.GetStamp() {
		t.Fatalf("write 3 = (%v, %q), want > %q", w3Got, w3Res.GetStamp(), oldTxStamp)
	}

	waitBackupReady(t, cl)
	clk.step(time.Minute + time.Second)
	waitRestorablePast(t, cl, t0.Add(time.Second))

	// verifyOldAfterStamp checks that srv, which is on another history than
	// the one that signed oldBatchStamp, refuses it on an unrecorded
	// ExecuteTx with cause, even when the HMAC is also corrupted, and replays
	// the recorded key that carries it.
	verifyOldAfterStamp := func(t *testing.T, srv *osmiaServer, label, cause string) {
		t.Helper()
		ecl := newClient(t, srv, entryGRPC)
		want := map[string]string{"watermarkCause": cause}
		for _, tc := range []struct {
			name string
			tok  string
		}{
			{"after_stamp", oldBatchStamp},
			{"after_stamp_bad_hmac", flipConformanceHex(oldBatchStamp, len(oldBatchStamp)-1)},
		} {
			got, _ := ecl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
				AfterStamp: tc.tok,
				Steps:      sqlSteps("INSERT INTO items (id, v) VALUES (901, 'nope')"),
			})
			wantError(t, label+" old "+tc.name, got, connect.CodeFailedPrecondition, "WATERMARK_INVALID", want)
		}
		got, res := ecl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
			IdempotencyKey: batchReq.GetIdempotencyKey(),
			IdempotencyTtl: batchReq.GetIdempotencyTtl(),
			AfterStamp:     oldBatchStamp,
			Steps:          batchReq.GetSteps(),
		})
		if got.code != 0 || !res.GetReplayed() || res.GetStamp()[:stampPrefixLen] == oldBatchStamp[:stampPrefixLen] {
			t.Fatalf("%s replay with old after_stamp = (%v, replayed=%v, stamp=%q)", label, got, res.GetReplayed(), res.GetStamp())
		}
	}

	verifyReplayed := func(t *testing.T, srv *osmiaServer, label string) {
		t.Helper()
		for _, ep := range entryPoints {
			t.Run(string(ep), func(t *testing.T) {
				ecl := newClient(t, srv, ep)
				rbGot, rbRes := ecl.executeTxResponse(t, batchReq)
				if rbGot.code != 0 || !rbRes.GetReplayed() {
					t.Fatalf("%s batch replay = (%v, replayed=%v)", label, rbGot, rbRes.GetReplayed())
				}
				newBatch := rbRes.GetStamp()
				checkStampFormat(t, label+" batch replay", newBatch)
				if newBatch[:stampPrefixLen] == oldBatchStamp[:stampPrefixLen] {
					t.Fatalf("%s batch replay kept old history prefix %q", label, oldBatchStamp[:stampPrefixLen])
				}
				if ep == entryGRPC {
					rtx := ecl.transaction(t)
					rtGot, rtRes := rtx.call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{
						IdempotencyKey: "stamp-tx-key",
						IdempotencyTtl: durationpb.New(time.Hour),
					}))
					if rtGot.code != 0 || !rtRes.GetCommitted().GetReplayed() {
						t.Fatalf("%s tx replay = (%v, %v)", label, rtGot, rtRes)
					}
					newTx := rtRes.GetCommitted().GetStamp()
					checkStampPrefix(t, label+" batch vs tx replay", newBatch, newTx)
					if newBatch >= newTx {
						t.Fatalf("%s replayed stamps broke order: %q !< %q", label, newBatch, newTx)
					}
				}
			})
		}
	}

	if code := s.stop(t); code != 0 {
		t.Fatalf("source stop exit = %d, want 0", code)
	}

	t.Run("restore", func(t *testing.T) {
		rdir := filepath.Join(t.TempDir(), "restored")
		r := runCLI(t, []string{"restore", "--from", "file://" + bdir, "--data-dir", rdir}, nil, "")
		if r.code != 0 {
			t.Fatalf("restore exit = %d, stderr = %q", r.code, r.stderr)
		}
		// Starts cleanly without RESUME BACKGROUND.
		rs, _ := startBackupServer(t, rdir, "file://"+t.TempDir(), nil, nil, false)
		verifyReplayed(t, rs, "restore")
		verifyOldAfterStamp(t, rs, "restore", "different_database")
		if code := rs.stop(t); code != 0 {
			t.Fatalf("restored stop exit = %d, want 0", code)
		}
	})

	t.Run("clone", func(t *testing.T) {
		cloneDir := filepath.Join(t.TempDir(), "clone")
		r := runCLI(t, []string{"clone", "--from", srcDir, "--data-dir", cloneDir}, nil, "")
		if r.code != 0 {
			t.Fatalf("clone exit = %d, stderr = %q", r.code, r.stderr)
		}
		cs := awaitServer(t, startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", cloneDir}, nil))
		verifyReplayed(t, cs, "clone")
		verifyOldAfterStamp(t, cs, "clone", "different_database")
		if code := cs.stop(t); code != 0 {
			t.Fatalf("clone stop exit = %d, want 0", code)
		}
	})

	t.Run("takeover", func(t *testing.T) {
		tkDir := filepath.Join(t.TempDir(), "takeover")
		r := runCLI(t, []string{"restore", "--from", "file://" + bdir, "--data-dir", tkDir}, nil, "")
		if r.code != 0 {
			t.Fatalf("restore for takeover exit = %d, stderr = %q", r.code, r.stderr)
		}
		tk := runCLI(t, []string{"takeover", "--to", "file://" + bdir, "--data-dir", tkDir, "--expected-history", "1", "--yes"}, nil, "")
		if tk.code != 0 {
			t.Fatalf("takeover exit = %d, stderr = %q", tk.code, tk.stderr)
		}
		ts, _ := startBackupServer(t, tkDir, "file://"+bdir, nil, nil, false)
		verifyReplayed(t, ts, "takeover")
		verifyOldAfterStamp(t, ts, "takeover", "server_newer")
		if code := ts.stop(t); code != 0 {
			t.Fatalf("takeover stop exit = %d, want 0", code)
		}
	})
}

func flipConformanceHex(s string, idx int) string {
	b := []byte(s)
	if b[idx] == '0' {
		b[idx] = '1'
	} else {
		b[idx] = '0'
	}
	return string(b)
}

func bumpConformanceHistoryHex(t *testing.T, s string, delta uint64) string {
	t.Helper()
	// s1. (3) + dbID (32) + historyNumber (16) + historyID (32) + stamp (16) + mac (64)
	n, err := strconv.ParseUint(s[35:51], 16, 64)
	if err != nil {
		t.Fatalf("parse history number in %q: %v", s, err)
	}
	return s[:35] + fmt.Sprintf("%016x", n+delta) + s[51:]
}

func TestAfterStampChainingPrecedenceAndIdempotency(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("tests ExecuteTx after_stamp, precedence, read_only/dry_run, and idempotency identically across gRPC and HTTP/JSON; interactive CommitTx is tested in TestAfterStampInteractive"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
				sqlStep("CREATE TABLE plans (id INT64, lim INT64, PRIMARY KEY (id)) SHARED"),
				sqlStep("CREATE TABLE t_items (tenant_id tk_string, id INT64, v STRING, PRIMARY KEY (id)) TENANT KEY (tenant_id)"),
			)

			// Causal chaining across tenants/shards:
			// Query -> ExecuteTx -> ExecuteTx -> SHARED read -> ExecuteTx.
			gSeedOut, gSeedRes := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
				Steps: sqlSteps("INSERT INTO plans (id, lim) VALUES (1, 100)"),
			})
			if gSeedOut.code != 0 {
				t.Fatalf("seed SHARED plan: %v", gSeedOut)
			}
			checkStampFormat(t, "global plan seed", gSeedRes.GetStamp())

			wAOut, wARes := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
				Tenant: tenantKey("chain-a"),
				Steps:  sqlSteps("INSERT INTO t_items (id, v) VALUES (1, 'a')"),
			})
			if wAOut.code != 0 {
				t.Fatalf("write A: %v", wAOut)
			}
			qAOut, qARes := cl.query(t, &osmiav1.QueryRequest{Tenant: tenantKey("chain-a"), Sql: "SELECT v FROM t_items WHERE id = 1"})
			if qAOut.code != 0 {
				t.Fatalf("query A: %v", qAOut)
			}
			sA := qARes.GetStamp()
			checkStampPrefix(t, "wA vs qA", wARes.GetStamp(), sA)

			wBOut, wBRes := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
				Tenant:     tenantKey("chain-b"),
				AfterStamp: sA,
				Steps:      sqlSteps("INSERT INTO t_items (id, v) VALUES (1, 'b')"),
			})
			if wBOut.code != 0 {
				t.Fatalf("write B after qA: %v", wBOut)
			}
			sB := wBRes.GetStamp()
			checkStampPrefix(t, "sA vs sB", sA, sB)
			if sB <= sA {
				t.Fatalf("sB %q <= sA %q", sB, sA)
			}

			wCOut, wCRes := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
				Tenant:     tenantKey("chain-c"),
				AfterStamp: sB,
				Steps:      sqlSteps("INSERT INTO t_items (id, v) VALUES (1, 'c')"),
			})
			if wCOut.code != 0 {
				t.Fatalf("write C after sB: %v", wCOut)
			}
			sC := wCRes.GetStamp()
			checkStampPrefix(t, "sB vs sC", sB, sC)
			if sC <= sB {
				t.Fatalf("sC %q <= sB %q", sC, sB)
			}

			sqOut, sqRes := cl.query(t, &osmiav1.QueryRequest{Tenant: tenantKey("chain-e"), Sql: "SELECT lim FROM plans WHERE id = 1"})
			if sqOut.code != 0 {
				t.Fatalf("SHARED read: %v", sqOut)
			}
			sharedS := sqRes.GetStamp()
			wEOut, wERes := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
				Tenant:     tenantKey("chain-e"),
				AfterStamp: sharedS,
				Steps:      sqlSteps("INSERT INTO t_items (id, v) VALUES (1, 'e')"),
			})
			if wEOut.code != 0 {
				t.Fatalf("write E after SHARED read: %v", wEOut)
			}
			checkStampPrefix(t, "sharedS vs wE", sharedS, wERes.GetStamp())
			if wERes.GetStamp() <= sharedS {
				t.Fatalf("wE %q <= sharedS %q", wERes.GetStamp(), sharedS)
			}

			// Multi-fault validation precedence matrix:
			wrongDBBadMAC := flipConformanceHex(flipConformanceHex(sC, 5), len(sC)-1)
			newerHistBadMAC := flipConformanceHex(bumpConformanceHistoryHex(t, sC, 1), len(sC)-1)
			badFmtWrongHist := "s2." + wrongDBBadMAC[3:]
			flippedPayload := flipConformanceHex(sC, stampPrefixLen+2)
			flippedMAC := flipConformanceHex(sC, len(sC)-1)

			for _, tc := range []struct {
				name       string
				tok        string
				wantCode   connect.Code
				wantReason string
				wantMeta   map[string]string
			}{
				{"bad_format_and_wrong_history", badFmtWrongHist, connect.CodeInvalidArgument, "INVALID_VALUE", map[string]string{}},
				{"wrong_db_and_bad_hmac", wrongDBBadMAC, connect.CodeFailedPrecondition, "WATERMARK_INVALID", map[string]string{"watermarkCause": "different_database"}},
				{"future_history_and_bad_hmac", newerHistBadMAC, connect.CodeFailedPrecondition, "WATERMARK_INVALID", map[string]string{"watermarkCause": "server_older"}},
				{"current_history_flipped_payload", flippedPayload, connect.CodeInvalidArgument, "INVALID_VALUE", map[string]string{}},
				{"current_history_flipped_mac", flippedMAC, connect.CodeInvalidArgument, "INVALID_VALUE", map[string]string{}},
			} {
				got, _ := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
					Tenant:     tenantKey("chain-b"),
					AfterStamp: tc.tok,
					Steps:      sqlSteps("INSERT INTO t_items (id, v) VALUES (99, 'nope')"),
				})
				wantError(t, tc.name, got, tc.wantCode, tc.wantReason, tc.wantMeta)
			}

			// INVALID_REQUEST on ExecuteTx read_only/dry_run with non-empty after_stamp.
			roGot, _ := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
				Tenant:     tenantKey("chain-b"),
				ReadOnly:   true,
				AfterStamp: sC,
				Steps:      sqlSteps("SELECT v FROM t_items WHERE id = 1"),
			})
			wantError(t, "ExecuteTx read_only with after_stamp", roGot, connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{})

			dryGot, _ := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
				Tenant:     tenantKey("chain-b"),
				DryRun:     true,
				AfterStamp: sC,
				Steps:      sqlSteps("INSERT INTO t_items (id, v) VALUES (99, 'd')"),
			})
			wantError(t, "ExecuteTx dry_run with after_stamp", dryGot, connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{})

			// Idempotency hash exclusion: retrying the same ExecuteTx key with a
			// different (or wrong-history) after_stamp returns replayed=true with
			// the original stamp rather than IDEMPOTENCY_KEY_REUSED or WATERMARK_INVALID.
			idemReq := &osmiav1.ExecuteTxRequest{
				Tenant:         tenantKey("chain-b"),
				IdempotencyKey: "after-stamp-idem",
				AfterStamp:     sA,
				Steps:          sqlSteps("INSERT INTO t_items (id, v) VALUES (20, 'idem')"),
			}
			firstGot, firstRes := cl.executeTxResponse(t, idemReq)
			if firstGot.code != 0 {
				t.Fatalf("idempotent seed: %v", firstGot)
			}
			for _, tc := range []struct {
				name string
				tok  string
			}{
				{"different_valid_after_stamp", sC},
				{"wrong_db_after_stamp", wrongDBBadMAC},
			} {
				retryReq := &osmiav1.ExecuteTxRequest{
					Tenant:         idemReq.GetTenant(),
					IdempotencyKey: idemReq.GetIdempotencyKey(),
					AfterStamp:     tc.tok,
					Steps:          idemReq.GetSteps(),
				}
				rg, rr := cl.executeTxResponse(t, retryReq)
				if rg.code != 0 || !rr.GetReplayed() || rr.GetStamp() != firstRes.GetStamp() {
					t.Fatalf("%s: retry = (%v, replayed=%v, stamp=%q), want %q", tc.name, rg, rr.GetReplayed(), rr.GetStamp(), firstRes.GetStamp())
				}
			}
		},
	})
}

func TestAfterStampInteractive(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t,
			sqlStep("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
			sqlStep("CREATE TABLE plans (id INT64, lim INT64, PRIMARY KEY (id)) SHARED"),
			sqlStep("CREATE TABLE t_items (tenant_id tk_string, id INT64, v STRING, PRIMARY KEY (id)) TENANT KEY (tenant_id)"),
		)

		gSeedOut, gSeedRes := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
			Steps: sqlSteps("INSERT INTO plans (id, lim) VALUES (1, 100)"),
		})
		if gSeedOut.code != 0 {
			t.Fatalf("seed SHARED plan: %v", gSeedOut)
		}
		checkStampFormat(t, "global plan seed", gSeedRes.GetStamp())

		wAOut, wARes := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
			Tenant: tenantKey("it-chain-a"),
			Steps:  sqlSteps("INSERT INTO t_items (id, v) VALUES (1, 'a')"),
		})
		if wAOut.code != 0 {
			t.Fatalf("write A: %v", wAOut)
		}
		sA := wARes.GetStamp()
		checkStampFormat(t, "write A", sA)

		// ExecuteTx -> CommitTx via sendInteractiveHeld.
		wBRes, derr := cl.sendInteractiveHeld(t.Context(), &osmiav1.ExecuteTxRequest{
			Tenant:     tenantKey("it-chain-b"),
			AfterStamp: sA,
			Steps:      sqlSteps("INSERT INTO t_items (id, v) VALUES (1, 'b')"),
		}, nil)
		if derr != nil {
			t.Fatalf("interactive CommitTx after sA: %v", derr)
		}
		sB := wBRes.GetStamp()
		checkStampPrefix(t, "sA vs sB", sA, sB)
		if sB <= sA {
			t.Fatalf("sB %q <= sA %q", sB, sA)
		}

		// BeginTx.read_only = true rejects non-empty CommitTx.after_stamp with INVALID_REQUEST.
		roTx := cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("it-chain-b"), ReadOnly: true})
		roTx.run(t, sqlStep("SELECT v FROM t_items WHERE id = 1"))
		rcGot, _ := roTx.call(t, "CommitTx", &osmiav1.TransactionRequest{
			Action: &osmiav1.TransactionRequest_Commit{Commit: &osmiav1.CommitTx{AfterStamp: sB}},
		})
		checkFailure(t, "interactive read_only CommitTx with after_stamp", rcGot, failure{connect.CodeInvalidArgument, "INVALID_REQUEST", map[string]string{}})

		// A writable transaction with a bad CommitTx.after_stamp fails and
		// commits none of its writes.
		for i, tc := range []struct {
			name   string
			tok    string
			code   connect.Code
			reason string
			meta   map[string]string
		}{
			{"flipped_mac", flipConformanceHex(sB, len(sB)-1), connect.CodeInvalidArgument, "INVALID_VALUE", map[string]string{}},
			{"wrong_database", flipConformanceHex(sB, 5), connect.CodeFailedPrecondition, "WATERMARK_INVALID", map[string]string{"watermarkCause": "different_database"}},
		} {
			id := 10 + i
			tx := cl.begin(t, &osmiav1.BeginTx{Tenant: tenantKey("it-chain-b")})
			tx.run(t, sqlStep(fmt.Sprintf("INSERT INTO t_items (id, v) VALUES (%d, 'bad')", id)))
			got, _ := tx.call(t, "CommitTx", &osmiav1.TransactionRequest{
				Action: &osmiav1.TransactionRequest_Commit{Commit: &osmiav1.CommitTx{AfterStamp: tc.tok}},
			})
			checkFailure(t, "interactive CommitTx with "+tc.name, got, failure{tc.code, tc.reason, tc.meta})
			qGot, qRes := cl.query(t, &osmiav1.QueryRequest{Tenant: tenantKey("it-chain-b"), Sql: fmt.Sprintf("SELECT v FROM t_items WHERE id = %d", id)})
			if qGot.code != 0 || len(qRes.GetRows()) != 0 {
				t.Fatalf("row after rejected %s = (%v, %v), want no row", tc.name, qGot, qRes.GetRows())
			}
		}
	}))
}
