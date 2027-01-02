package conformance

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestWatermarkEmissionAndValidationAcrossRPCs(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   BatchOnly("checks Query, ExecuteTx, and Transaction watermarks directly"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t,
				sqlStep("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
				sqlStep("CREATE TABLE items (id INT64, v STRING, PRIMARY KEY (id))"),
				sqlStep("CREATE TABLE t_items (tenant_id tk_string, id INT64, v STRING, PRIMARY KEY (id)) TENANT KEY (tenant_id)"),
				sqlStep("CREATE TABLE seq_t (id INT64 AUTO_INCREMENT, v STRING, PRIMARY KEY (id))"),
			)

			// Mode 2 ExecuteTx write, read_only, dry_run, and Query.
			got, wRes := cl.executeTxResponse(t, sqlBatch("INSERT INTO items (id, v) VALUES (1, 'one')", "INSERT INTO seq_t (v) VALUES ('a')"))
			if got.code != 0 || wRes.GetWatermark() == "" {
				t.Fatalf("ExecuteTx write = (%v, wm=%q), want ok with watermark", got, wRes.GetWatermark())
			}
			wWrite := wRes.GetWatermark()

			got, roRes := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{Steps: sqlSteps("SELECT v FROM items WHERE id = 1"), ReadOnly: true, MinWatermark: wWrite})
			if got.code != 0 || roRes.GetWatermark() == "" || roRes.GetResults()[0].GetRows().GetRows()[0].GetValues()[0].GetStringValue() != "one" {
				t.Fatalf("ExecuteTx read_only = (%v, %v), want row 'one' and watermark", got, roRes)
			}

			got, dryRes := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{Steps: sqlSteps("INSERT INTO items (id, v) VALUES (2, 'dry')"), DryRun: true, MinWatermark: wWrite})
			if got.code != 0 || dryRes.GetWatermark() == "" {
				t.Fatalf("ExecuteTx dry_run = (%v, wm=%q), want ok with watermark", got, dryRes.GetWatermark())
			}

			// Mode 2 Query: user table, SELECT 1, system.auto_increments, EXPLAIN SELECT.
			for _, tc := range []struct {
				name string
				sql  string
			}{
				{"user_table", "SELECT v FROM items WHERE id = 1"},
				{"literal_select", "SELECT 1"},
				{"auto_increments", "SELECT table_name, last_value FROM system.auto_increments"},
				{"explain_select", "EXPLAIN SELECT v FROM items WHERE id = 1"},
			} {
				qGot, qRes := cl.query(t, &osmiav1.QueryRequest{Sql: tc.sql, MinWatermark: wWrite})
				if qGot.code != 0 || qRes.GetWatermark() == "" {
					t.Errorf("Query %s = (%v, wm=%q), want ok with watermark", tc.name, qGot, qRes.GetWatermark())
				}
			}

			// Multi-frame Query (> 1 MiB) emits watermark on the final frame only.
			bigVal := strings.Repeat("x", 400<<10)
			cl.batch(t,
				&osmiav1.SqlStep{Sql: "INSERT INTO items (id, v) VALUES (10, $p1), (11, $p2), (12, $p3)", Params: paramsOf(stringValue(bigVal), stringValue(bigVal), stringValue(bigVal))},
			)
			mqGot, mqRes := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT id, v FROM items WHERE id >= 10 ORDER BY id", MinWatermark: wWrite})
			if mqGot.code != 0 || len(mqRes.GetRows()) != 3 || mqRes.GetWatermark() == "" {
				t.Fatalf("multi-frame Query = (%v, rows=%d, wm=%q), want 3 rows and final watermark", mqGot, len(mqRes.GetRows()), mqRes.GetWatermark())
			}

			// Mode 2 CROSS TENANT and non-auto_increments system.* (including joins/subqueries with auto_increments) emit "" and reject min_watermark with INVALID_REQUEST.
			for _, tc := range []struct {
				name string
				sql  string
			}{
				{"cross_tenant", "CROSS TENANT SELECT id FROM t_items"},
				{"system_tables", "SELECT table_name FROM system.tables"},
				{"auto_increments_and_tables", "SELECT table_name FROM system.auto_increments WHERE EXISTS (SELECT 1 FROM system.tables)"},
			} {
				qGot, qRes := cl.query(t, &osmiav1.QueryRequest{Sql: tc.sql})
				if qGot.code != 0 || qRes.GetWatermark() != "" {
					t.Errorf("Query %s = (%v, wm=%q), want ok with empty watermark", tc.name, qGot, qRes.GetWatermark())
				}
				badGot, _ := cl.query(t, &osmiav1.QueryRequest{Sql: tc.sql, MinWatermark: wWrite})
				wantError(t, "Query "+tc.name+" with min_watermark", badGot, connect.CodeInvalidArgument, "INVALID_REQUEST", nil)
			}

			// 0-row Query emits exactly one final frame carrying a non-empty watermark.
			zeroStream, err := cl.db.Query(t.Context(), &osmiav1.QueryRequest{Sql: "SELECT v FROM items WHERE id = 999999", MinWatermark: wWrite})
			if err != nil {
				t.Fatalf("0-row Query start: %v", err)
			}
			var zeroFrames []*osmiav1.QueryResponse
			for {
				part, rerr := zeroStream.Receive()
				if errors.Is(rerr, io.EOF) {
					break
				}
				if rerr != nil {
					t.Fatalf("0-row Query Receive: %v", rerr)
				}
				zeroFrames = append(zeroFrames, part)
			}
			if err := zeroStream.Close(); err != nil {
				t.Fatalf("0-row Query Close: %v", err)
			}
			if len(zeroFrames) != 1 {
				t.Fatalf("0-row Query frames = %d, want 1", len(zeroFrames))
			}
			if len(zeroFrames[0].GetRows()) != 0 || zeroFrames[0].GetWatermark() == "" {
				t.Fatalf("0-row Query frame = (rows=%d wm=%q), want 0 rows and non-empty watermark", len(zeroFrames[0].GetRows()), zeroFrames[0].GetWatermark())
			}

			// Paginated multi-frame Query: intermediate frames emit "", final frame emits watermark and next_page_token.
			readPage := func(pageToken string) (rows int, nextToken, wm string) {
				t.Helper()
				stream, serr := cl.db.Query(t.Context(), &osmiav1.QueryRequest{
					Sql:          "SELECT id, v FROM items WHERE id >= 10 ORDER BY id",
					PageSize:     2,
					PageToken:    pageToken,
					MinWatermark: wWrite,
				})
				if serr != nil {
					t.Fatalf("paginated Query start: %v", serr)
				}
				var parts []*osmiav1.QueryResponse
				for {
					part, rerr := stream.Receive()
					if errors.Is(rerr, io.EOF) {
						break
					}
					if rerr != nil {
						t.Fatalf("paginated Query Receive: %v", rerr)
					}
					parts = append(parts, part)
					rows += len(part.GetRows())
				}
				if cerr := stream.Close(); cerr != nil {
					t.Fatalf("paginated Query Close: %v", cerr)
				}
				if len(parts) == 0 {
					t.Fatal("paginated Query returned 0 frames")
				}
				for i, p := range parts[:len(parts)-1] {
					if p.GetWatermark() != "" {
						t.Fatalf("paginated Query frame %d emitted watermark %q before final frame", i, p.GetWatermark())
					}
				}
				last := parts[len(parts)-1]
				return rows, last.GetNextPageToken(), last.GetWatermark()
			}
			p1Rows, p1Next, p1WM := readPage("")
			if p1Rows != 2 || p1Next == "" || p1WM == "" {
				t.Fatalf("page 1 = (rows=%d next=%q wm=%q), want (2, non-empty, non-empty)", p1Rows, p1Next, p1WM)
			}
			p2Rows, p2Next, p2WM := readPage(p1Next)
			if p2Rows != 1 || p2Next != "" || p2WM == "" {
				t.Fatalf("page 2 = (rows=%d next=%q wm=%q), want (1, empty, non-empty)", p2Rows, p2Next, p2WM)
			}

			// Mode 1 tenant watermark and partition mismatch rejection.
			tGot, tRes := cl.executeTxResponse(t, &osmiav1.ExecuteTxRequest{
				Tenant: tenantKey("acme"),
				Steps:  sqlSteps("INSERT INTO t_items (id, v) VALUES (1, 'a-val')"),
			})
			if tGot.code != 0 || tRes.GetWatermark() == "" {
				t.Fatalf("tenant ExecuteTx = (%v, wm=%q), want ok with watermark", tGot, tRes.GetWatermark())
			}
			wAcme := tRes.GetWatermark()

			qGot, qRes := cl.query(t, &osmiav1.QueryRequest{Tenant: tenantKey("acme"), Sql: "SELECT v FROM t_items WHERE id = 1", MinWatermark: wAcme})
			if qGot.code != 0 || qRes.GetWatermark() == "" || len(qRes.GetRows()) != 1 {
				t.Fatalf("tenant Query with own watermark = (%v, rows=%d, wm=%q)", qGot, len(qRes.GetRows()), qRes.GetWatermark())
			}

			// Partition mismatches and malformed tokens return INVALID_VALUE.
			for _, tc := range []struct {
				name string
				tn   *osmiav1.TenantKey
				wm   string
			}{
				{"malformed", nil, "not-a-watermark"},
				{"tenant_a_on_tenant_b", tenantKey("beta"), wAcme},
				{"tenant_a_on_mode2", nil, wAcme},
				{"mode2_on_tenant_a", tenantKey("acme"), wWrite},
			} {
				badQ, _ := cl.query(t, &osmiav1.QueryRequest{Tenant: tc.tn, Sql: "SELECT 1", MinWatermark: tc.wm})
				wantError(t, "Query "+tc.name, badQ, connect.CodeInvalidArgument, "INVALID_VALUE", nil)
				badTx := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Tenant: tc.tn, Steps: sqlSteps("SELECT 1"), MinWatermark: tc.wm})
				wantError(t, "ExecuteTx "+tc.name, badTx, connect.CodeInvalidArgument, "INVALID_VALUE", nil)
			}
		},
	})
}

func TestInteractiveTransactionWatermarkAndValidation(t *testing.T) {
	parallel(t)
	runScenario(t, interactive(AllConfigs(), func(t *testing.T, c combination) {
		s := startIn(t, c.configuration)
		cl := newClient(t, s, c.entryPoint)
		cl.execDDL(t,
			sqlStep("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
			sqlStep("CREATE TABLE items (id INT64, v STRING, PRIMARY KEY (id))"),
			sqlStep("CREATE TABLE t_items (tenant_id tk_string, id INT64, v STRING, PRIMARY KEY (id)) TENANT KEY (tenant_id)"),
		)

		// Write transaction CommitTx emits watermark.
		tx := cl.begin(t, &osmiav1.BeginTx{IdempotencyKey: "tx-k1"})
		tx.run(t, sqlStep("INSERT INTO items (id, v) VALUES (1, 'v1')"))
		cGot, cRes := tx.call(t, "CommitTx", commitMessage)
		if cGot.code != 0 || cRes.GetCommitted().GetWatermark() == "" {
			t.Fatalf("CommitTx = (%v, %v), want committed with watermark", cGot, cRes)
		}
		wCommit := cRes.GetCommitted().GetWatermark()
		if end, _ := tx.answer(t, "CommitTx"); end.response != endOfStream {
			t.Fatalf("after CommitTx, stream gave %v, want EOF", end)
		}

		// BeginTx replay emits watermark.
		rTx := cl.transaction(t)
		rGot, rRes := rTx.call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{IdempotencyKey: "tx-k1"}))
		if rGot.code != 0 || !rRes.GetCommitted().GetReplayed() || rRes.GetCommitted().GetWatermark() != wCommit {
			t.Fatalf("BeginTx replay = (%v, %v), want replayed with watermark %q", rGot, rRes, wCommit)
		}

		// Read-only interactive tx with min_watermark emits watermark.
		roTx := cl.begin(t, &osmiav1.BeginTx{ReadOnly: true, MinWatermark: wCommit})
		rows := roTx.run(t, sqlStep("SELECT v FROM items WHERE id = 1"))
		if rows.GetRows().GetRows()[0].GetValues()[0].GetStringValue() != "v1" {
			t.Fatalf("read_only tx saw %v, want v1", rows)
		}
		roGot, roRes := roTx.call(t, "CommitTx", commitMessage)
		if roGot.code != 0 || roRes.GetCommitted().GetWatermark() == "" {
			t.Fatalf("read_only CommitTx = (%v, %v), want committed with watermark", roGot, roRes)
		}

		// RollbackTx emits no CommitTxResult.
		rbTx := cl.begin(t, &osmiav1.BeginTx{MinWatermark: wCommit})
		rbTx.run(t, sqlStep("INSERT INTO items (id, v) VALUES (2, 'rolled-back')"))
		if rbGot, _ := rbTx.call(t, "RollbackTx", rollbackMessage); rbGot.response != endOfStream {
			t.Fatalf("RollbackTx = %v, want EOF", rbGot)
		}

		// Invalid and mismatched min_watermark on BeginTx fail with INVALID_VALUE.
		badGot, _ := cl.transaction(t).call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{MinWatermark: "bad"}))
		checkFailure(t, "BeginTx malformed min_watermark", badGot, failure{connect.CodeInvalidArgument, "INVALID_VALUE", map[string]string{}})
		misGot, _ := cl.transaction(t).call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{Tenant: tenantKey("acme"), MinWatermark: wCommit}))
		checkFailure(t, "BeginTx partition mismatch", misGot, failure{connect.CodeInvalidArgument, "INVALID_VALUE", map[string]string{}})
	}))
}

func TestWatermarkRestoreAndCloneReplayReencoding(t *testing.T) {
	parallel(t)

	// Shared helper verifying post-diverged-history WATERMARK_INVALID and
	// verbatim idempotency replay DB-ID re-encoding on both entry points.
	verifyDiverged := func(t *testing.T, s *osmiaServer, batchReq *osmiav1.ExecuteTxRequest, wBatchOld string, txKey, wTxOld string, hasTx bool) {
		t.Helper()
		wantCause := map[string]string{"watermarkCause": "different_database"}
		for _, ep := range entryPoints {
			t.Run(string(ep), func(t *testing.T) {
				cl := newClient(t, s, ep)

				// Fresh reads and misses carrying W_old fail with WATERMARK_INVALID.
				qGot, _ := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT v FROM items WHERE id = 1", MinWatermark: wBatchOld})
				wantError(t, "Query with pre-history watermark", qGot, connect.CodeFailedPrecondition, "WATERMARK_INVALID", wantCause)

				missReq := &osmiav1.ExecuteTxRequest{
					Steps:        sqlSteps("SELECT v FROM items WHERE id = 1"),
					MinWatermark: wBatchOld,
				}
				wantError(t, "ExecuteTx miss with pre-history watermark", cl.executeTx(t, missReq), connect.CodeFailedPrecondition, "WATERMARK_INVALID", wantCause)

				// Verbatim retry of the recorded ExecuteTx carrying W_old replays with a live DB-ID watermark.
				rGot, rRes := cl.executeTxResponse(t, batchReq)
				if rGot.code != 0 || !rRes.GetReplayed() || rRes.GetWatermark() == "" {
					t.Fatalf("ExecuteTx verbatim replay = (%v, replayed=%v, wm=%q), want replayed with new watermark", rGot, rRes.GetReplayed(), rRes.GetWatermark())
				}
				if rRes.GetWatermark() == wBatchOld {
					t.Fatalf("ExecuteTx replay kept pre-history watermark %q", wBatchOld)
				}
				wBatchNew := rRes.GetWatermark()
				fqGot, fqRes := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT v FROM items WHERE id = 1", MinWatermark: wBatchNew})
				if fqGot.code != 0 || len(fqRes.GetRows()) != 1 || fqRes.GetRows()[0].GetValues()[0].GetStringValue() != "seeded" {
					t.Fatalf("follow-up Query with re-encoded watermark = (%v, %v)", fqGot, fqRes)
				}

				if ep == entryGRPC && hasTx {
					bMissGot, _ := cl.transaction(t).call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{MinWatermark: wTxOld}))
					checkFailure(t, "BeginTx miss with pre-history watermark", bMissGot, failure{connect.CodeFailedPrecondition, "WATERMARK_INVALID", wantCause})

					// Verbatim retry of BeginTx carrying W_old replays with a new live DB-ID watermark.
					bReplay := cl.transaction(t)
					brGot, brRes := bReplay.call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{
						IdempotencyKey: txKey,
						IdempotencyTtl: durationpb.New(time.Hour),
						MinWatermark:   wTxOld,
					}))
					if brGot.code != 0 || !brRes.GetCommitted().GetReplayed() || brRes.GetCommitted().GetWatermark() == "" {
						t.Fatalf("BeginTx verbatim replay = (%v, %v), want replayed with new watermark", brGot, brRes)
					}
					wTxNew := brRes.GetCommitted().GetWatermark()
					if wTxNew == wTxOld {
						t.Fatalf("BeginTx replay kept pre-history watermark %q", wTxOld)
					}
					tqGot, tqRes := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT v FROM items WHERE id = 2", MinWatermark: wTxNew})
					if tqGot.code != 0 || len(tqRes.GetRows()) != 1 || tqRes.GetRows()[0].GetValues()[0].GetStringValue() != "interactive" {
						t.Fatalf("follow-up Query with re-encoded tx watermark = (%v, %v)", tqGot, tqRes)
					}
				}
			})
		}
	}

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
	_, initRes := cl.executeTxResponse(t, sqlBatch("SELECT 1"))
	wSeed := initRes.GetWatermark()
	if wSeed == "" {
		t.Fatal("initial ExecuteTx returned empty watermark")
	}

	batchReq := &osmiav1.ExecuteTxRequest{
		IdempotencyKey: "wm-batch-key",
		IdempotencyTtl: durationpb.New(time.Hour),
		MinWatermark:   wSeed,
		Steps:          sqlSteps("INSERT INTO items (id, v) VALUES (1, 'seeded')"),
	}
	bGot, bRes := cl.executeTxResponse(t, batchReq)
	if bGot.code != 0 || bRes.GetWatermark() == "" {
		t.Fatalf("source keyed ExecuteTx = (%v, wm=%q)", bGot, bRes.GetWatermark())
	}
	wBatchOld := bRes.GetWatermark()

	tx := cl.begin(t, &osmiav1.BeginTx{
		IdempotencyKey: "wm-tx-key",
		IdempotencyTtl: durationpb.New(time.Hour),
		MinWatermark:   wBatchOld,
	})
	tx.run(t, sqlStep("INSERT INTO items (id, v) VALUES (2, 'interactive')"))
	tcGot, tcRes := tx.call(t, "CommitTx", commitMessage)
	if tcGot.code != 0 || tcRes.GetCommitted().GetWatermark() == "" {
		t.Fatalf("source keyed CommitTx = (%v, %v)", tcGot, tcRes)
	}
	wTxOld := tcRes.GetCommitted().GetWatermark()

	waitBackupReady(t, cl)
	clk.step(time.Minute + time.Second)
	waitRestorablePast(t, cl, t0)

	if code := s.stop(t); code != 0 {
		t.Fatalf("source server exit = %d, want 0", code)
	}

	t.Run("restore", func(t *testing.T) {
		rdir := filepath.Join(t.TempDir(), "restored")
		r := runCLI(t, []string{"restore", "--from", "file://" + bdir, "--data-dir", rdir}, nil, "")
		if r.code != 0 {
			t.Fatalf("restore exit = %d, stderr = %q", r.code, r.stderr)
		}
		rs, _ := startBackupServer(t, rdir, "file://"+t.TempDir(), nil, nil, false)
		verifyDiverged(t, rs, batchReq, wBatchOld, "wm-tx-key", wTxOld, true)
		if code := rs.stop(t); code != 0 {
			t.Fatalf("restored server exit = %d, want 0", code)
		}
	})

	t.Run("clone", func(t *testing.T) {
		// Boot clone without source static tokens or JWT issuers because
		// FixupClone clears auth records.
		cloneDir := filepath.Join(t.TempDir(), "clone")
		r := runCLI(t, []string{"clone", "--from", srcDir, "--data-dir", cloneDir}, nil, "")
		if r.code != 0 {
			t.Fatalf("offline clone exit = %d, stderr = %q", r.code, r.stderr)
		}
		cs := awaitServer(t, startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", cloneDir}, nil))
		verifyDiverged(t, cs, batchReq, wBatchOld, "wm-tx-key", wTxOld, true)
		if code := cs.stop(t); code != 0 {
			t.Fatalf("clone server exit = %d, want 0", code)
		}
	})
}

func TestMode2SysviewMinWatermarkPermissionDeniedWins(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	recordServerConfig(t, configSingleNode)
	s := awaitServer(t, startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", dir, "--auth"}, nil))
	defer func() {
		if code := s.stop(t); code != 0 {
			t.Fatalf("server exited with %d, want 0", code)
		}
	}()
	rawAdmin, err := os.ReadFile(filepath.Join(dir, "admin-token"))
	if err != nil {
		t.Fatal(err)
	}
	adminCL := newBearerClient(t, s, string(rawAdmin))
	readerTok, readerHex := makeBearerToken(t)
	adminCL.execDDL(t,
		sqlStep("CREATE TABLE items (id INT64, PRIMARY KEY (id))"),
		sqlStep("CREATE ROLE r_reader"),
		sqlStep("GRANT SELECT ON TABLE items TO r_reader"),
		sqlStep("CREATE TOKEN reader_tok SET role = 'r_reader', sha256 = '"+readerHex+"'"),
	)
	readerCL := newBearerClient(t, s, readerTok)
	qGot, _ := readerCL.query(t, &osmiav1.QueryRequest{Sql: "SELECT name FROM system.tokens", MinWatermark: "not-a-watermark"})
	if qGot.code != connect.CodePermissionDenied {
		t.Fatalf("unauthorized Mode 2 system.tokens with min_watermark = %v, want code %v", qGot, connect.CodePermissionDenied)
	}
	admGot, _ := adminCL.query(t, &osmiav1.QueryRequest{Sql: "SELECT name FROM system.tokens", MinWatermark: "not-a-watermark"})
	wantError(t, "authorized Mode 2 system.tokens with min_watermark", admGot, connect.CodeInvalidArgument, "INVALID_REQUEST", nil)
}

func TestRestoreBeforeDDLRejectsOldCatalogVersionUntilReached(t *testing.T) {
	parallel(t)
	bdir := t.TempDir()
	srcDir := t.TempDir()
	t0, err := time.Parse(time.RFC3339, clockStart)
	if err != nil {
		t.Fatal(err)
	}
	s, ask := startBackupServer(t, srcDir, "file://"+bdir, nil, nil, true)
	clk := &outboxClock{control: func(r string) { ask(r) }, ask: ask, t0: t0, now: t0}
	cl := newClient(t, s, entryGRPC)

	cl.execDDL(t, sqlStep("CREATE TABLE items (id INT64, PRIMARY KEY (id))"))
	waitBackupReady(t, cl)
	clk.step(2 * time.Second)
	cl.batch(t, sqlStep("INSERT INTO items (id) VALUES (1)"))
	afterInsert := clk.now
	clk.step(time.Minute + 2*time.Second)
	tBeforeDDL := waitRestorablePast(t, cl, afterInsert.Add(time.Minute))

	// Run two DDLs after the restore cut so the second catalog version still
	// exceeds the restored Meta's post-fixup CatalogVersion (+1 for 0x23 control_state).
	clk.step(10 * time.Second)
	if got, _, _ := cl.execTxWithHeaders(t, sqlBatch("CREATE TABLE later_t1 (id INT64, PRIMARY KEY (id))")); got.code != 0 {
		t.Fatalf("first post-cut DDL = %v, want ok", got)
	}
	oldVerGot, _, oldVerHeaders := cl.execTxWithHeaders(t, sqlBatch("CREATE TABLE later_t2 (id INT64, PRIMARY KEY (id))"))
	if oldVerGot.code != 0 {
		t.Fatalf("second post-cut DDL = %v, want ok", oldVerGot)
	}
	oldCatVerNum := parseCatalogVersionHeader(t, "post-cut DDL", oldVerHeaders)
	oldCatVer := oldVerHeaders[0]
	afterDDL := clk.now
	clk.step(time.Minute + 2*time.Second)
	waitRestorablePast(t, cl, afterDDL.Add(time.Minute))
	if code := s.stop(t); code != 0 {
		t.Fatalf("source server exit = %d, want 0", code)
	}

	rdir := filepath.Join(t.TempDir(), "restored")
	r := runCLI(t, []string{"restore", "--from", "file://" + bdir, "--to-time", tBeforeDDL.Format(time.RFC3339Nano), "--data-dir", rdir}, nil, "")
	if r.code != 0 {
		t.Fatalf("restore exit = %d, stderr = %q", r.code, r.stderr)
	}
	rs, _ := startBackupServer(t, rdir, "file://"+t.TempDir(), nil, nil, false)
	defer func() {
		if code := rs.stop(t); code != 0 {
			t.Fatalf("restored server exit = %d, want 0", code)
		}
	}()
	rcl := newClient(t, rs, entryGRPC)

	// Before the new history reaches oldCatVer, requests carrying it fail with INVALID_VALUE.
	qBefore, _ := rcl.queryWithHeaders(t, &osmiav1.QueryRequest{Sql: "SELECT id FROM items"}, oldCatVer)
	if qBefore.code != connect.CodeInvalidArgument || qBefore.reason != "INVALID_VALUE" {
		t.Fatalf("Query with lost catalog version %s = %v, want INVALID_VALUE", oldCatVer, qBefore)
	}

	// Once the new history reaches or passes oldCatVer, the call succeeds.
	var reached uint64
	for i := range 20 {
		newVerGot, _, newVerHeaders := rcl.execTxWithHeaders(t, sqlBatch("CREATE TABLE new_t_"+string(rune('a'+i))+" (id INT64, PRIMARY KEY (id))"))
		if newVerGot.code != 0 {
			t.Fatalf("new history DDL %d = %v, want ok", i, newVerGot)
		}
		reached = parseCatalogVersionHeader(t, "new history DDL", newVerHeaders)
		if reached >= oldCatVerNum {
			break
		}
	}
	if reached < oldCatVerNum {
		t.Fatalf("new history catalog version %d did not reach %d", reached, oldCatVerNum)
	}
	qAfter, qRows := rcl.queryWithHeaders(t, &osmiav1.QueryRequest{Sql: "SELECT id FROM items"}, oldCatVer)
	if qAfter.code != 0 || len(qRows.GetRows()) != 1 {
		t.Fatalf("Query with catalog version %s after new DDL = (%v, rows=%d), want ok with 1 row", oldCatVer, qAfter, len(qRows.GetRows()))
	}
}
