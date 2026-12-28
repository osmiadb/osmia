package conformance

import (
	"encoding/json/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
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
	)
	cl.batch(t,
		sqlStep("INSERT INTO tk_t (id, v) VALUES (1, 'before'), (2, 'two'), (3, 'three')"),
	)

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

	// Write one more row after cutTime so takeover discards it.
	clk.step(time.Minute + time.Second)
	cl.batch(t, sqlStep("INSERT INTO tk_t (id, v) VALUES (4, 'after')"))
	waitRestorablePast(t, cl, cutTime)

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

	// Old production server exits with code 3 when it sees the takeover.
	if code := s.p.wait(t); code != 3 {
		t.Fatalf("old production server exit = %d, want 3 (out=%v err=%v)", code, s.p.stdoutLines(), s.p.stderrLines())
	}

	// Restarting old production server also exits 3.
	sp2 := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", prodDir, "--backup-url", "file://" + bdir}, nil)
	if code := sp2.wait(t); code != 3 {
		t.Fatalf("restarted old production server exit = %d, want 3", code)
	}

	// Start restored directory (first start after takeover) with the same --backup-url.
	s2, _ := startBackupServer(t, restoredDir, "file://"+bdir, nil, nil, true)
	cl2 := newClient(t, s2, entryGRPC)

	// system.server reports history_number = 2 and matching history_id.
	rows := cl2.queryNotRecorded(t, "", "SELECT history_number, history_id FROM system.server")
	if len(rows) != 1 || rows[0].GetValues()[0].GetUint64Value() != 2 {
		t.Fatalf("system.server after takeover = %+v, want history_number=2", rows)
	}

	// Old watermark gives WATERMARK_INVALID with server_newer on Query, ExecuteTx, and BeginTx.
	outQ, _ := cl2.query(t, &osmiav1.QueryRequest{Sql: "SELECT 1", MinWatermark: oldWatermark})
	if outQ.reason != "WATERMARK_INVALID" || outQ.metadata["watermarkCause"] != "server_newer" {
		t.Errorf("Query old watermark = (%s, %v), want WATERMARK_INVALID/server_newer", outQ.reason, outQ.metadata)
	}
	outTx := cl2.executeTx(t, &osmiav1.ExecuteTxRequest{MinWatermark: oldWatermark, Steps: []*osmiav1.SqlStep{sqlStep("SELECT 1")}})
	if outTx.reason != "WATERMARK_INVALID" || outTx.metadata["watermarkCause"] != "server_newer" {
		t.Errorf("ExecuteTx old watermark = (%s, %v), want WATERMARK_INVALID/server_newer", outTx.reason, outTx.metadata)
	}
	txStream := cl2.transaction(t)
	outBegin, _ := txStream.call(t, "BeginTx", beginMessage(&osmiav1.BeginTx{MinWatermark: oldWatermark}))
	if outBegin.reason != "WATERMARK_INVALID" || outBegin.metadata["watermarkCause"] != "server_newer" {
		t.Errorf("BeginTx old watermark = (%s, %v), want WATERMARK_INVALID/server_newer", outBegin.reason, outBegin.metadata)
	}
	outPage, _ := cl2.query(t, &osmiav1.QueryRequest{Sql: "SELECT id, v FROM tk_t ORDER BY id", PageSize: 1, PageToken: oldPageToken})
	if outPage.code == connect.Code(0) {
		t.Errorf("old page_token unexpectedly succeeded after takeover")
	}

	// Writes after takeover succeed.
	cl2.batch(t, sqlStep("INSERT INTO tk_t (id, v) VALUES (5, 'new-history')"))
	if got := cl2.queryNotRecorded(t, "", "SELECT count(*) FROM tk_t WHERE id = 5"); len(got) != 1 || got[0].GetValues()[0].GetInt64Value() != 1 {
		t.Fatalf("new write missing: %+v", got)
	}

	// Refused takeover (wrong expected history) exits 1.
	bad := runCLIProc(t, append(clidefs.CommandTakeover.Words(), "--to", "file://"+bdir, "--data-dir", prodDir, "--expected-history", "9", "--yes"), nil)
	bad.wantExit(t, 1)

	if code := s2.stop(t); code != 0 {
		t.Fatalf("new server stop exit = %d, want 0", code)
	}
	_ = os.RemoveAll(bdir)
}
