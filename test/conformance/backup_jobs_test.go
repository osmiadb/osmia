package conformance

import (
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

func TestBackupJobsRestoreAndClone(t *testing.T) {
	parallel(t)

	bdir := t.TempDir()
	frozenBdir := t.TempDir()
	srcDir := t.TempDir()
	t0, err := time.Parse(time.RFC3339, clockStart)
	if err != nil {
		t.Fatal(err)
	}
	s, ask := startBackupServer(t, srcDir, "file://"+bdir, nil, nil, true)
	clk := &outboxClock{control: func(r string) { ask(r) }, ask: ask, t0: t0, now: t0}
	cl := newClient(t, s, entryGRPC)

	cl.execDDL(t, sqlStep("CREATE TABLE jobs_t (id INT64, k INT64, pad STRING, PRIMARY KEY (id))"))
	pad := strings.Repeat("p", 1<<20+1024)
	for i := int64(1); i <= 4; i++ {
		cl.batch(t, sqlStep("INSERT INTO jobs_t (id, k, pad) VALUES ($p1, $p2, $p3)", int64Value(i), int64Value(i*10), stringValue(pad)))
	}
	waitAllBasesPresent(t, bdir, 10)

	// Hold chunk 1 immediately after it commits a non-final CursorAfterRow so
	// the DDL job is live in RUNNING state (0x06) with StageWriteOnly PendingDDL (0x08).
	ask(`{"op":"fault","kind":"disk","name":"backfill_chunk_hold","on":true}`)
	clk.step(2 * time.Second)
	out, res, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{
		Sql: "START JOB ALTER TABLE jobs_t ADD INDEX (k)",
	})
	if out.code != 0 || res.GetJobId() == "" {
		t.Fatalf("StartJob ADD INDEX = (%+v, %+v)", out, res)
	}
	jobID := res.GetJobId()
	ask(`{"op":"stalled","kind":"disk","name":"backfill_chunk_hold","count":1}`)

	if _, idxRows := queryUnrecorded(t, cl, &osmiav1.QueryRequest{
		Sql: "SELECT column_name FROM system.indexes WHERE object_name = 'jobs_t' AND column_name = 'k'",
	}); len(idxRows.GetRows()) != 0 {
		t.Fatalf("index published before backup cut: %+v", idxRows.GetRows())
	}

	// Ensure the backup archive contains the StartJob entry and chunk 1 commit.
	clk.step(2 * time.Second)
	waitShippedPast(t, bdir, t0.Add(3*time.Second))

	cloneDir := filepath.Join(t.TempDir(), "clone")
	cr := runCLI(t, []string{"clone", "--from", s.addr, "--data-dir", cloneDir}, nil, "")
	if cr.code != 0 {
		t.Fatalf("osmia clone exit = %d, stderr = %q", cr.code, cr.stderr)
	}

	copyBackupDir(t, bdir, frozenBdir)
	ask(`{"op":"fault","kind":"disk","name":"backfill_chunk_hold","on":false}`)
	if code := s.stop(t); code != 0 {
		t.Fatalf("source server exit = %d, want 0", code)
	}

	restoreDir := filepath.Join(t.TempDir(), "restore")
	if r := runCLI(t, []string{"restore", "--from", "file://" + frozenBdir, "--data-dir", restoreDir}, nil, ""); r.code != 0 {
		t.Fatalf("osmia restore exit = %d, stderr = %q", r.code, r.stderr)
	}
	quiesceDir := filepath.Join(t.TempDir(), "restore-quiesce")
	if r := runCLI(t, []string{"restore", "--from", "file://" + frozenBdir, "--quiesce", "--data-dir", quiesceDir}, nil, ""); r.code != 0 {
		t.Fatalf("osmia restore --quiesce exit = %d, stderr = %q", r.code, r.stderr)
	}

	cases := []struct {
		name     string
		dataDir  string
		quiesced bool
	}{
		{name: "restore", dataDir: restoreDir, quiesced: false},
		{name: "restore_quiesce", dataDir: quiesceDir, quiesced: true},
		{name: "clone", dataDir: cloneDir, quiesced: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rs := awaitServer(t, startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", tc.dataDir}, nil))
			rcl := newClient(t, rs, entryGRPC)
			waitServerBackgroundPaused(t, rs, rcl, tc.quiesced)

			assertIndexAbsent := func(phase string) {
				t.Helper()
				procrunner.AssertQuietFor(t, time.Second, "index published while "+phase, func() bool {
					qout, rows := queryUnrecorded(t, rcl, &osmiav1.QueryRequest{
						Sql: "SELECT column_name FROM system.indexes WHERE object_name = 'jobs_t' AND column_name = 'k'",
					})
					return qout.code == 0 && len(rows.GetRows()) == 0
				})
			}

			// PAUSE JOB must report changed=false, proving both 0x06 and 0x08 booted PAUSED.
			pauseRes, pauseErr := rcl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{
				Sql: "PAUSE JOB '" + jobID + "'",
			})
			if pauseOut := outcomeOf(t, "ControlJob", pauseRes, pauseErr); pauseOut.code != 0 || pauseRes.GetState() != "PAUSED" || pauseRes.GetChanged() {
				t.Fatalf("PAUSE JOB on boot = (%+v, %+v), want state=PAUSED changed=false", pauseRes, pauseOut)
			}
			assertIndexAbsent("paused at boot")

			if tc.quiesced {
				controlled(t, rcl, "RESUME BACKGROUND", true)
				waitServerBackgroundPaused(t, rs, rcl, false)
				// After RESUME BACKGROUND, the job must remain PAUSED until RESUME JOB.
				assertIndexAbsent("background resumed before RESUME JOB")
			}

			resumeRes, resumeErr := rcl.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{
				Sql: "RESUME JOB '" + jobID + "'",
			})
			if resumeOut := outcomeOf(t, "ControlJob", resumeRes, resumeErr); resumeOut.code != 0 || resumeRes.GetState() != "RUNNING" || !resumeRes.GetChanged() {
				t.Fatalf("RESUME JOB = (%+v, %+v), want state=RUNNING changed=true", resumeRes, resumeOut)
			}

			waitPublicIndex(t, rcl, "jobs_t", "k")
			for i := int64(1); i <= 4; i++ {
				_, rows := rcl.query(t, &osmiav1.QueryRequest{
					Sql: "SELECT id FROM jobs_t WHERE k = " + strconv.FormatInt(i*10, 10),
				})
				if len(rows.GetRows()) != 1 || rows.GetRows()[0].GetValues()[0].GetInt64Value() != i {
					t.Fatalf("query WHERE k = %d returned %+v, want id=%d", i*10, rows.GetRows(), i)
				}
			}

			if code := rs.stop(t); code != 0 {
				t.Fatalf("%s server exit = %d, want 0", tc.name, code)
			}
		})
	}
}
