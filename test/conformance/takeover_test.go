package conformance

import (
	"encoding/json/v2"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
	"github.com/osmiadb/osmia/internal/testkit/s3fake"
)

func TestTakeoverFlagsAndEnvIsolation(t *testing.T) {
	parallel(t)
	admission.AdmitWeight(t, serverWeight(false))

	env := []string{
		"OSMIA_DATA_DIR=" + t.TempDir(),
		"OSMIA_BACKUP_URL=file://" + t.TempDir(),
		"OSMIA_FORMAT=json",
	}
	for _, tc := range []struct {
		name string
		args []string
	}{
		{"yes without expected-history", []string{"takeover", "--to", "file://" + t.TempDir(), "--data-dir", t.TempDir(), "--yes"}},
		{"dry-run with yes", []string{"takeover", "--to", "file://" + t.TempDir(), "--data-dir", t.TempDir(), "--dry-run", "--yes", "--expected-history", "1"}},
		{"no to", []string{"takeover", "--data-dir", t.TempDir(), "--dry-run"}},
		{"no data-dir", []string{"takeover", "--to", "file://" + t.TempDir(), "--dry-run"}},
		{"no terminal", []string{"takeover", "--to", "file://" + t.TempDir(), "--data-dir", t.TempDir()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := runCLIProc(t, tc.args, env)
			r.wantExit(t, 3)
		})
	}
	// Wrong URL exits 3.
	r := runCLIProc(t, []string{"takeover", "--to", "ftp://bad", "--data-dir", t.TempDir(), "--dry-run"}, env)
	r.wantExit(t, 3)
}

func TestTakeoverRefusedStartAndTokensEndToEnd(t *testing.T) {
	parallel(t)
	admission.AdmitWeight(t, serverWeight(false))

	t0, err := time.Parse(time.RFC3339, clockStart)
	if err != nil {
		t.Fatal(err)
	}
	bdir := t.TempDir()
	prodDir := t.TempDir()
	s, ask := startBackupServer(t, prodDir, "file://"+bdir, nil, nil, true)
	clk := &outboxClock{control: func(r string) { ask(r) }, ask: ask, t0: t0, now: t0}
	cl := newClient(t, s, entryGRPC)

	cl.execDDL(t,
		sqlStep("CREATE TABLE tk_t (id INT64, v STRING, PRIMARY KEY (id))"),
		sqlStep("CREATE STREAM tk_s (id INT64)"),
		sqlStep("CREATE CONSUMER tk_c ON tk_s SET ack_wait = 1h"),
	)
	cl.batch(t,
		sqlStep("INSERT INTO tk_t (id, v) VALUES (1, 'before'), (2, 'two'), (3, 'three')"),
		sqlStep("EMIT INTO tk_s (id) VALUES (10)"),
	)
	// Record an idempotency key before the cut so replay after takeover returns the committed result.
	idemKey := "tk-idem-before-cut"
	idemOut1 := cl.executeTx(t, &osmiav1.ExecuteTxRequest{
		IdempotencyKey: idemKey,
		Steps:          []*osmiav1.SqlStep{sqlStep("INSERT INTO tk_t (id, v) VALUES (10, 'idem')")},
	})
	if idemOut1.code != 0 {
		t.Fatalf("idempotent seed tx failed: %v", idemOut1)
	}

	// Deliver an event before the cut and keep its receipt in-flight across the takeover.
	csBefore := cl.consume(t, "tk_c")
	csBefore.credit(t, 1)
	preCutMsg := csBefore.next(t)
	preCutReceipt := preCutMsg.GetReceipt()
	if preCutReceipt == "" {
		t.Fatal("expected pre-cut delivery receipt")
	}

	// Capture watermark and page_token before the cut.
	wOut, wRes := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT id, v FROM tk_t ORDER BY id"})
	if wOut.code != 0 {
		t.Fatalf("seed watermark query failed: %v", wOut)
	}
	oldWatermark := wRes.GetWatermark()
	qOut, qRes := queryPage(t, cl, &osmiav1.QueryRequest{Sql: "SELECT id, v FROM tk_t ORDER BY id", PageSize: 1})
	if qOut.code != 0 {
		t.Fatalf("seed query failed: %v", qOut)
	}
	oldPageToken := qRes.GetNextPageToken()
	if oldWatermark == "" || oldPageToken == "" {
		t.Fatalf("expected non-empty watermark (%q) and page_token (%q)", oldWatermark, oldPageToken)
	}

	waitBackupReady(t, cl)
	clk.step(time.Minute + time.Second)
	cutTime := waitRestorablePast(t, cl, t0.Add(time.Second))

	// Write a row and emit+deliver an event strictly after cutTime (both lost by takeover).
	clk.step(time.Minute + time.Second)
	cl.batch(t,
		sqlStep("INSERT INTO tk_t (id, v) VALUES (4, 'after')"),
		sqlStep("EMIT INTO tk_s (id) VALUES (20)"),
	)
	csBefore.credit(t, 1)
	postCutMsg := csBefore.next(t)
	postCutReceipt := postCutMsg.GetReceipt()
	if postCutReceipt == "" {
		t.Fatal("expected post-cut delivery receipt")
	}
	waitRestorablePast(t, cl, cutTime)
	csBefore.close(t)

	// Restore into a new directory.
	restoredDir := filepath.Join(t.TempDir(), "restored")
	res := runCLIProc(t, []string{"restore", "--from", "file://" + bdir, "--to-time", cutTime.UTC().Format(time.RFC3339Nano), "--data-dir", restoredDir}, nil)
	res.wantExit(t, 0)

	// Starting restored directory against source destination must fail with exit 3 and name osmia takeover.
	rp := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", restoredDir, "--backup-url", "file://" + bdir}, nil)
	rc := rp.wait(t)
	var outLines []string
	for _, l := range rp.stdoutLines() {
		outLines = append(outLines, l.text)
	}
	rout := strings.Join(outLines, "\n")
	if rc != 3 {
		t.Fatalf("restored server at source dest exit = %d, want 3 (out=%s err=%v)", rc, rout, rp.stderrLines())
	}
	if !strings.Contains(rout, "osmia takeover --to") {
		t.Fatalf("refused start output missing osmia takeover command: %s", rout)
	}

	// Dry-run takeover on restoredDir shows history 1 and exits 0.
	dry := runCLIProc(t, []string{"takeover", "--to", "file://" + bdir, "--data-dir", restoredDir, "--dry-run", "--format", "json"}, nil)
	dry.wantExit(t, 0)
	var dryJSON map[string]any
	if err := json.Unmarshal([]byte(dry.stdout), &dryJSON); err != nil {
		t.Fatalf("unmarshal dry JSON %q: %v", dry.stdout, err)
	}
	if dryJSON["history_id"] != nil || dryJSON["previous_history_number"] != float64(1) {
		t.Fatalf("dry JSON = %+v", dryJSON)
	}

	// Run real takeover with --expected-history 1 --yes.
	tk := runCLIProc(t, []string{"takeover", "--to", "file://" + bdir, "--data-dir", restoredDir, "--expected-history", "1", "--yes", "--format", "json"}, nil)
	tk.wantExit(t, 0)
	var tkJSON map[string]any
	if err := json.Unmarshal([]byte(tk.stdout), &tkJSON); err != nil {
		t.Fatalf("unmarshal takeover JSON %q: %v", tk.stdout, err)
	}
	if tkJSON["history_number"] != float64(2) || tkJSON["parent_history_number"] != float64(1) {
		t.Fatalf("takeover JSON = %+v", tkJSON)
	}
	histID, ok := tkJSON["history_id"].(string)
	if !ok || !strings.Contains(histID, "-") {
		t.Fatalf("history_id = %v, want hyphenated UUID", tkJSON["history_id"])
	}

	// Capture a timestamp strictly between takeover commit 1 and first start's identity entry.
	betweenTime := clk.now.Add(2 * time.Second)
	if !betweenTime.After(cutTime) {
		betweenTime = cutTime.Add(2 * time.Second)
	}

	// Old production server exits with code 3 when it sees the takeover.
	if code := s.p.wait(t); code != 3 {
		t.Fatalf("old production server exit = %d, want 3 (out=%v err=%v)", code, s.p.stdoutLines(), s.p.stderrLines())
	}

	// Restarting old production server also exits 3.
	sp2 := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", prodDir, "--backup-url", "file://" + bdir}, nil)
	if code := sp2.wait(t); code != 3 {
		t.Fatalf("restarted old production server exit = %d, want 3", code)
	}

	// Start restored directory (first start after takeover) with its OS clock already past
	// betweenTime so commit 2 carries the identity entry at > betweenTime while commit 1 is
	// strictly before betweenTime.
	p2, ask2 := startAskedEnv(t, []string{"--listen", listenAnyPort, "--data-dir", restoredDir, "--backup-url", "file://" + bdir}, nil)
	ask2(`{"op":"clock","name":"` + faultOSClock + `","set":"` + betweenTime.Add(5*time.Second).UTC().Format(time.RFC3339Nano) + `"}`)
	ask2(`{"op":"resume"}`)
	s2 := awaitServer(t, p2)
	s2.dataDir = restoredDir
	cl2 := newClient(t, s2, entryGRPC)

	// system.server reports history_number = 2 and matching history_id, and
	// taking over a restored directory preserves background_paused = TRUE.
	rows := cl2.queryNotRecorded(t, "", "SELECT history_number, history_id FROM system.server")
	if len(rows) != 1 || rows[0].GetValues()[0].GetUint64Value() != 2 {
		t.Fatalf("system.server after takeover = %+v, want history_number=2", rows)
	}
	waitServerBackgroundPaused(t, s2, cl2, true)

	checkTokensRefused := func(label string, cl *client) {
		outQ, _ := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT 1", MinWatermark: oldWatermark})
		if outQ.reason != "WATERMARK_INVALID" || outQ.metadata["watermarkCause"] != "server_newer" {
			t.Errorf("%s Query old watermark = (%s, %v), want WATERMARK_INVALID/server_newer", label, outQ.reason, outQ.metadata)
		}
		outW := watchOutcome(t, cl, &osmiav1.WatchRequest{Sql: "SELECT id FROM tk_t", AfterWatermark: oldWatermark})
		if outW.reason != "WATERMARK_INVALID" || outW.metadata["watermarkCause"] != "server_newer" {
			t.Errorf("%s Watch old watermark = (%s, %v), want WATERMARK_INVALID/server_newer", label, outW.reason, outW.metadata)
		}
		outTx := cl.executeTx(t, &osmiav1.ExecuteTxRequest{MinWatermark: oldWatermark, Steps: []*osmiav1.SqlStep{sqlStep("SELECT 1")}})
		if outTx.reason != "WATERMARK_INVALID" || outTx.metadata["watermarkCause"] != "server_newer" {
			t.Errorf("%s ExecuteTx old watermark = (%s, %v), want WATERMARK_INVALID/server_newer", label, outTx.reason, outTx.metadata)
		}
		txStream := cl.transaction(t)
		outBegin, _ := txStream.call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{MinWatermark: oldWatermark}))
		if outBegin.reason != "WATERMARK_INVALID" || outBegin.metadata["watermarkCause"] != "server_newer" {
			t.Errorf("%s BeginTx old watermark = (%s, %v), want WATERMARK_INVALID/server_newer", label, outBegin.reason, outBegin.metadata)
		}
		outPage, _ := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT id, v FROM tk_t ORDER BY id", PageSize: 1, PageToken: oldPageToken})
		if outPage.code == connect.Code(0) {
			t.Errorf("%s old page_token unexpectedly succeeded after takeover", label)
		}
	}

	checkTokensRefused("first_start", cl2)

	// Replay of recorded idempotency key from before cut succeeds cleanly.
	idemOut2 := cl2.executeTx(t, &osmiav1.ExecuteTxRequest{
		IdempotencyKey: idemKey,
		Steps:          []*osmiav1.SqlStep{sqlStep("INSERT INTO tk_t (id, v) VALUES (10, 'idem')")},
	})
	if idemOut2.code != 0 {
		t.Errorf("idempotency replay after takeover failed: %v", idemOut2)
	}

	// Pre-cut receipt settles delivery; post-cut lost receipt returns RECEIPT_INVALID.
	if got := cl2.settleReasons(t, ackAction(preCutReceipt).onLease("tk_c", "")); got[0] != "" {
		t.Errorf("pre-cut receipt ACK reason = %q, want empty (ok)", got[0])
	}
	if got := cl2.settleReasons(t, ackAction(postCutReceipt).onLease("tk_c", "")); got[0] != "RECEIPT_INVALID" {
		t.Errorf("post-cut lost receipt ACK reason = %q, want RECEIPT_INVALID", got[0])
	}

	// Writes after takeover succeed; ship them so restore at betweenTime selects commit >= 2.
	cl2.batch(t, sqlStep("INSERT INTO tk_t (id, v) VALUES (5, 'new-history')"))
	waitRestorablePast(t, cl2, betweenTime)

	// Restore strictly between takeover commit 1 and first start's identity entry.
	betweenDir := filepath.Join(t.TempDir(), "between")
	betweenRes := runCLIProc(t, []string{"restore", "--from", "file://" + bdir, "--to-time", betweenTime.UTC().Format(time.RFC3339Nano), "--data-dir", betweenDir}, nil)
	betweenRes.wantExit(t, 0)

	// Restart restored directory: background_paused stays TRUE and old tokens stay refused.
	if code := s2.stop(t); code != 0 {
		t.Fatalf("new server stop exit = %d, want 0", code)
	}
	s2r, _ := startBackupServer(t, restoredDir, "file://"+bdir, nil, nil, true)
	cl2r := newClient(t, s2r, entryGRPC)
	waitServerBackgroundPaused(t, s2r, cl2r, true)
	checkTokensRefused("after_restart", cl2r)

	// RESUME BACKGROUND clears background_paused to FALSE and resumes autonomous delivery.
	cl2r.batch(t, sqlStep("EMIT INTO tk_s (id) VALUES (30)"))
	controlled(t, cl2r, "RESUME BACKGROUND", true)
	waitServerBackgroundPaused(t, s2r, cl2r, false)
	csAfter := cl2r.consume(t, "tk_c")
	csAfter.credit(t, 1)
	if got := csAfter.next(t).GetValues()[0].GetInt64Value(); got != 30 {
		t.Fatalf("delivered event after RESUME BACKGROUND = %d, want 30", got)
	}
	csAfter.close(t)

	// Refused takeover (wrong expected history) exits 1.
	bad := runCLIProc(t, append(clidefs.CommandTakeover.Words(), "--to", "file://"+bdir, "--data-dir", prodDir, "--expected-history", "9", "--yes"), nil)
	bad.wantExit(t, 1)

	if code := s2r.stop(t); code != 0 {
		t.Fatalf("restarted server stop exit = %d, want 0", code)
	}
	_ = os.RemoveAll(bdir)
}

func TestTakeoverProdTokensAndAfterCloseParentHistoryNumber(t *testing.T) {
	parallel(t)
	admission.AdmitWeight(t, serverWeight(false))

	srv := s3fake.New(s3fake.Options{Bucket: "m51-takeover-cf", ConditionalMode: s3fake.Conditional412})
	defer srv.Close()
	env := s3Env(srv, false)
	backupURL := "s3://m51-takeover-cf/arch/"

	t0, err := time.Parse(time.RFC3339, clockStart)
	if err != nil {
		t.Fatal(err)
	}
	prodDir := t.TempDir()
	copyDir := filepath.Join(t.TempDir(), "copy")

	s1, ask1 := startBackupServer(t, prodDir, backupURL, []string{"--backup-retention", "1h"}, env, true)
	clk1 := &outboxClock{control: func(r string) { ask1(r) }, ask: ask1, t0: t0, now: t0}
	cl1 := newClient(t, s1, entryGRPC)
	cl1.execDDL(t, sqlStep("CREATE TABLE tp_t (id INT64, v STRING, PRIMARY KEY (id))"))
	cl1.batch(t, sqlStep("INSERT INTO tp_t (id, v) VALUES (1, 'a'), (2, 'b')"))
	wOut, wRes := cl1.query(t, &osmiav1.QueryRequest{Sql: "SELECT id, v FROM tp_t ORDER BY id"})
	if wOut.code != 0 {
		t.Fatalf("query: %v", wOut)
	}
	oldWM := wRes.GetWatermark()
	waitBackupReady(t, cl1)
	clk1.step(time.Minute + time.Second)
	cut1 := waitRestorablePast(t, cl1, t0.Add(time.Second))
	// The first retention round writes the Close item at log index 2. The clock
	// stays within the retention, so the item leaves cut1 open. A server that
	// stops before that round leaves the index to a later server.
	eventually(t, "production writes the Close item at log index 2", func() bool {
		return slices.ContainsFunc(srv.Keys(), func(k string) bool {
			return strings.Contains(k, "/log/00000000000000000002-")
		})
	})
	if code := s1.stop(t); code != 0 {
		t.Fatalf("s1 stop = %d, want 0", code)
	}
	copyBackupDir(t, prodDir, copyDir)

	// The copy moves the destination ahead of production. Its clock stays within
	// gcGrace of that Close item, so it closes nothing more and leaves cut1 open
	// and log index 3 free for the switch.
	sCopy, askCopy := startBackupServer(t, copyDir, backupURL, []string{"--backup-retention", "1h"}, env, true)
	clkCopy := &outboxClock{control: func(r string) { askCopy(r) }, ask: askCopy, t0: t0, now: t0}
	clCopy := newClient(t, sCopy, entryGRPC)
	clkCopy.step(2 * time.Minute)
	clCopy.batch(t, sqlStep("INSERT INTO tp_t (id, v) VALUES (3, 'copy')"))
	waitRestorablePast(t, clCopy, cut1)
	if code := sCopy.stop(t); code != 0 {
		t.Fatalf("sCopy stop = %d, want 0", code)
	}

	// Refused start of prodDir (advanced) offers osmia takeover and osmia restore.
	rp := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", prodDir, "--backup-url", backupURL}, env)
	if rc := rp.wait(t); rc != 3 {
		t.Fatalf("advanced prod exit = %d, want 3", rc)
	}
	var outLines []string
	for _, l := range rp.stdoutLines() {
		outLines = append(outLines, l.text)
	}
	rout := strings.Join(outLines, "\n")
	if !strings.Contains(rout, "osmia takeover --to") || !strings.Contains(rout, "osmia restore --from") {
		t.Fatalf("advanced refused start missing repair commands: %s", rout)
	}

	// Kill a real takeover during commit/base upload to leave prodDir in sending state.
	var sendingProc atomic.Pointer[procrunner.Process[outputLine]]
	var killedSending atomic.Bool
	srv.SetFault(func(r *http.Request) s3fake.FaultAction {
		if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/create-check") && !killedSending.Swap(true) {
			if p := sendingProc.Load(); p != nil {
				_ = p.Signal(syscall.SIGKILL)
			}
			return s3fake.FaultAction{CloseConn: true}
		}
		return s3fake.FaultAction{}
	})
	tpSend := startOsmia(t, []string{"takeover", "--to", backupURL, "--data-dir", prodDir, "--expected-history", "1", "--yes"}, env)
	sendingProc.Store(tpSend.proc)
	_ = tpSend.wait(t)
	srv.SetFault(nil)

	ps := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", prodDir, "--backup-url", backupURL}, env)
	if rc := ps.wait(t); rc != 3 {
		t.Fatalf("sending start exit = %d, want 3", rc)
	}
	var sLines []string
	for _, l := range ps.stdoutLines() {
		sLines = append(sLines, l.text)
	}
	sOut := strings.Join(sLines, "\n")
	if !strings.Contains(sOut, "osmia takeover --to") || !strings.Contains(sOut, "undo") {
		t.Fatalf("sending refused start = %s, want undo + takeover command", sOut)
	}

	// Fail the switch PUT (log/00000000000000000003-) to leave prodDir in real asked state.
	srv.SetFault(func(r *http.Request) s3fake.FaultAction {
		if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/log/00000000000000000003-") {
			return s3fake.FaultAction{Status: http.StatusServiceUnavailable, Code: "SlowDown", Message: "drop switch"}
		}
		return s3fake.FaultAction{}
	})
	ta := runCLIProc(t, []string{"takeover", "--to", backupURL, "--data-dir", prodDir, "--expected-history", "1", "--yes"}, env)
	ta.wantExit(t, 1)
	srv.SetFault(nil)

	pa := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", prodDir, "--backup-url", backupURL}, env)
	if rc := pa.wait(t); rc != 3 {
		t.Fatalf("asked start exit = %d, want 3", rc)
	}
	var aLines []string
	for _, l := range pa.stdoutLines() {
		aLines = append(aLines, l.text)
	}
	aOut := strings.Join(aLines, "\n")
	if !strings.Contains(aOut, "osmia takeover --to") || !strings.Contains(aOut, "cannot be undone") || strings.Contains(aOut, "To undo it") {
		t.Fatalf("asked refused start = %s, want takeover command and NO undo offer", aOut)
	}

	// Resume from asked succeeds after Close at log index 2 and reports parent_history_number == 1 (not log index 2).
	tk := runCLIProc(t, []string{"takeover", "--to", backupURL, "--data-dir", prodDir, "--expected-history", "1", "--yes", "--format", "json"}, env)
	tk.wantExit(t, 0)
	var tkJSON map[string]any
	if err := json.Unmarshal([]byte(tk.stdout), &tkJSON); err != nil {
		t.Fatalf("unmarshal %q: %v", tk.stdout, err)
	}
	if tkJSON["parent_history_number"] != float64(1) {
		t.Fatalf("parent_history_number after Close = %v, want 1 (not log index 2)", tkJSON["parent_history_number"])
	}

	// Production dir first start stays unpaused, refuses old watermark, and keeps refusing after restart.
	s2, _ := startBackupServer(t, prodDir, backupURL, nil, env, true)
	cl2 := newClient(t, s2, entryGRPC)
	waitServerBackgroundPaused(t, s2, cl2, false)
	if out, _ := cl2.query(t, &osmiav1.QueryRequest{Sql: "SELECT 1", MinWatermark: oldWM}); out.reason != "WATERMARK_INVALID" || out.metadata["watermarkCause"] != "server_newer" {
		t.Errorf("prod first start old watermark = (%s, %v), want WATERMARK_INVALID/server_newer", out.reason, out.metadata)
	}
	if code := s2.stop(t); code != 0 {
		t.Fatalf("s2 stop = %d, want 0", code)
	}
	s3, _ := startBackupServer(t, prodDir, backupURL, nil, env, true)
	cl3 := newClient(t, s3, entryGRPC)
	if out, _ := cl3.query(t, &osmiav1.QueryRequest{Sql: "SELECT 1", MinWatermark: oldWM}); out.reason != "WATERMARK_INVALID" || out.metadata["watermarkCause"] != "server_newer" {
		t.Errorf("prod restart old watermark = (%s, %v), want WATERMARK_INVALID/server_newer", out.reason, out.metadata)
	}
	if code := s3.stop(t); code != 0 {
		t.Fatalf("s3 stop = %d, want 0", code)
	}
}

func TestTakeoverLocalChanges(t *testing.T) {
	parallel(t)
	admission.AdmitWeight(t, serverWeight(false))

	t0, err := time.Parse(time.RFC3339, clockStart)
	if err != nil {
		t.Fatal(err)
	}
	bdir := t.TempDir()
	prodDir := t.TempDir()
	backupURL := "file://" + bdir

	s, ask := startBackupServer(t, prodDir, backupURL, nil, nil, true)
	clk := &outboxClock{control: func(r string) { ask(r) }, ask: ask, t0: t0, now: t0}
	cl := newClient(t, s, entryGRPC)
	cl.execDDL(t, sqlStep("CREATE TABLE lc_t (id INT64, v STRING, PRIMARY KEY (id))"))
	cl.batch(t, sqlStep("INSERT INTO lc_t (id, v) VALUES (1, 'prod')"))
	waitBackupReady(t, cl)
	clk.step(time.Minute + time.Second)
	cutTime := waitRestorablePast(t, cl, t0.Add(time.Second))
	if code := s.stop(t); code != 0 {
		t.Fatalf("prod stop = %d, want 0", code)
	}

	// 1. Clean restored directory: SELECT alone does not mark it, takeover succeeds without flag.
	cleanDir := filepath.Join(t.TempDir(), "clean-restored")
	resClean := runCLIProc(t, []string{"restore", "--from", backupURL, "--to-time", cutTime.UTC().Format(time.RFC3339Nano), "--data-dir", cleanDir}, nil)
	resClean.wantExit(t, 0)
	pClean := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", cleanDir}, nil)
	sClean := awaitServer(t, pClean)
	sClean.dataDir = cleanDir
	clClean := newClient(t, sClean, entryGRPC)
	if out, _ := clClean.query(t, &osmiav1.QueryRequest{Sql: "SELECT id, v FROM lc_t"}); out.code != 0 {
		t.Fatalf("SELECT on clean restored dir: %v", out)
	}
	if code := sClean.stop(t); code != 0 {
		t.Fatalf("clean restored stop = %d, want 0", code)
	}
	dryClean := runCLIProc(t, []string{"takeover", "--to", backupURL, "--data-dir", cleanDir, "--dry-run"}, nil)
	dryClean.wantExit(t, 0)
	if !strings.Contains(dryClean.stdout, "no client writes since the restore") {
		t.Fatalf("clean restored dry-run missing expected wording:\n%s", dryClean.stdout)
	}
	if strings.Contains(dryClean.stdout, "changes made in this directory after the restore are not checked") {
		t.Fatalf("clean restored dry-run still contains old NOTE line:\n%s", dryClean.stdout)
	}
	dryCleanJSON := runCLIProc(t, []string{"takeover", "--to", backupURL, "--data-dir", cleanDir, "--dry-run", "--format", "json"}, nil)
	dryCleanJSON.wantExit(t, 0)
	var cleanJSON map[string]any
	if err := json.Unmarshal([]byte(dryCleanJSON.stdout), &cleanJSON); err != nil {
		t.Fatalf("unmarshal clean JSON %q: %v", dryCleanJSON.stdout, err)
	}
	if cleanJSON["local_changes"] != false || cleanJSON["first_local_change"] != nil {
		t.Fatalf("clean JSON local_changes fields = (%v, %v), want (false, nil)", cleanJSON["local_changes"], cleanJSON["first_local_change"])
	}

	// 2. Dirty restored directory: client write sets exact first-change timestamp.
	dirtyDir := filepath.Join(t.TempDir(), "dirty-restored")
	resDirty := runCLIProc(t, []string{"restore", "--from", backupURL, "--to-time", cutTime.UTC().Format(time.RFC3339Nano), "--data-dir", dirtyDir}, nil)
	resDirty.wantExit(t, 0)
	changeAt := time.Date(2026, 12, 28, 15, 2, 11, 480_000_000, time.UTC)
	pDirty, askDirty := startAskedEnv(t, []string{"--listen", listenAnyPort, "--data-dir", dirtyDir}, nil)
	askDirty(`{"op":"clock","name":"` + faultOSClock + `","set":"` + changeAt.Format(time.RFC3339Nano) + `"}`)
	askDirty(`{"op":"resume"}`)
	sDirty := awaitServer(t, pDirty)
	sDirty.dataDir = dirtyDir
	clDirty := newClient(t, sDirty, entryGRPC)
	clDirty.batch(t, sqlStep("INSERT INTO lc_t (id, v) VALUES (2, 'local')"))
	if code := sDirty.stop(t); code != 0 {
		t.Fatalf("dirty restored stop = %d, want 0", code)
	}

	wantTime := "2026-12-28T15:02:11.480Z"
	for _, extra := range [][]string{
		{"--dry-run"},
		{"--expected-history", "1", "--yes"},
	} {
		args := append([]string{"takeover", "--to", backupURL, "--data-dir", dirtyDir}, extra...)
		refused := runCLIProc(t, args, nil)
		refused.wantExit(t, 1)
		for _, want := range []string{
			"osmia: data directory \"" + dirtyDir + "\" was changed by a client after the restore (first change at " + wantTime + ")",
			"--allow-local-changes",
			"To take over without them, restore again into a new directory.",
		} {
			if !strings.Contains(refused.stderr, want) {
				t.Errorf("args=%v stderr missing %q:\n%s", args, want, refused.stderr)
			}
		}
	}

	dryDirty := runCLIProc(t, []string{"takeover", "--to", backupURL, "--data-dir", dirtyDir, "--allow-local-changes", "--dry-run"}, nil)
	dryDirty.wantExit(t, 0)
	if !strings.Contains(dryDirty.stdout, "changed by a client since "+wantTime) {
		t.Fatalf("allowed dirty dry-run missing first-change time:\n%s", dryDirty.stdout)
	}

	tkDirty := runCLIProc(t, []string{"takeover", "--to", backupURL, "--data-dir", dirtyDir, "--allow-local-changes", "--expected-history", "1", "--yes", "--format", "json"}, nil)
	tkDirty.wantExit(t, 0)
	var dirtyJSON map[string]any
	if err := json.Unmarshal([]byte(tkDirty.stdout), &dirtyJSON); err != nil {
		t.Fatalf("unmarshal dirty JSON %q: %v", tkDirty.stdout, err)
	}
	if dirtyJSON["local_changes"] != true || dirtyJSON["first_local_change"] != wantTime {
		t.Fatalf("dirty JSON local_changes fields = (%v, %v), want (true, %q)", dirtyJSON["local_changes"], dirtyJSON["first_local_change"], wantTime)
	}

	// 3. Production directory never needs --allow-local-changes and reports false/null.
	prodDir2 := t.TempDir()
	bdir2 := t.TempDir()
	backupURL2 := "file://" + bdir2
	sProd2, askProd2 := startBackupServer(t, prodDir2, backupURL2, nil, nil, true)
	clkProd2 := &outboxClock{control: func(r string) { askProd2(r) }, ask: askProd2, t0: t0, now: t0}
	clProd2 := newClient(t, sProd2, entryGRPC)
	clProd2.execDDL(t, sqlStep("CREATE TABLE lc_p (id INT64, PRIMARY KEY (id))"))
	clProd2.batch(t, sqlStep("INSERT INTO lc_p (id) VALUES (1)"))
	waitBackupReady(t, clProd2)
	clkProd2.step(time.Minute + time.Second)
	waitRestorablePast(t, clProd2, t0.Add(time.Second))
	if code := sProd2.stop(t); code != 0 {
		t.Fatalf("prod2 stop = %d, want 0", code)
	}
	tkProd := runCLIProc(t, []string{"takeover", "--to", backupURL2, "--data-dir", prodDir2, "--expected-history", "1", "--yes", "--format", "json"}, nil)
	tkProd.wantExit(t, 0)
	var prodJSON map[string]any
	if err := json.Unmarshal([]byte(tkProd.stdout), &prodJSON); err != nil {
		t.Fatalf("unmarshal prod JSON %q: %v", tkProd.stdout, err)
	}
	if prodJSON["local_changes"] != false || prodJSON["first_local_change"] != nil {
		t.Fatalf("prod JSON local_changes fields = (%v, %v), want (false, nil)", prodJSON["local_changes"], prodJSON["first_local_change"])
	}
}
