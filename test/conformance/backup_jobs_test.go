package conformance

import (
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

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
	waitBackupReady(t, cl)

	control := func(c *client, sql string) (*osmiav1.ControlJobResponse, outcome) {
		t.Helper()
		res, err := c.db.ControlJob(t.Context(), &osmiav1.ControlJobRequest{Sql: sql})
		return res, outcomeOf(t, "ControlJob", res, err)
	}
	startJob := func(sql string) string {
		t.Helper()
		out, res, _ := startJobWithHeaders(t, cl, &osmiav1.StartJobRequest{Sql: sql})
		if out.code != 0 || res.GetJobId() == "" {
			t.Fatalf("StartJob %q = (%+v, %+v)", sql, out, res)
		}
		return res.GetJobId()
	}

	// The archive also holds one job in each terminal state that a restored
	// server must leave as it is.
	cl.execDDL(t,
		sqlStep("CREATE TABLE done_t (id INT64, k INT64, PRIMARY KEY (id))"),
		sqlStep("CREATE TABLE kill_t (id INT64, k INT64, PRIMARY KEY (id))"),
	)
	succeededID := startJob("START JOB ALTER TABLE done_t ADD INDEX (k)")
	waitPublicIndex(t, cl, "done_t", "k")
	controlled(t, cl, "PAUSE BACKGROUND", true)
	killedID := startJob("START JOB ALTER TABLE kill_t ADD INDEX (k)")
	if res, out := control(cl, "KILL JOB '"+killedID+"'"); out.code != 0 || res.GetState() != "KILLED" || !res.GetChanged() {
		t.Fatalf("KILL JOB = (%+v, %+v), want state=KILLED changed=true", res, out)
	}
	controlled(t, cl, "RESUME BACKGROUND", true)

	// Hold chunk 1 immediately after it commits a non-final CursorAfterRow so
	// the DDL job is live in RUNNING state (0x06) with StageWriteOnly PendingDDL (0x08).
	ask(`{"op":"fault","kind":"disk","name":"backfill_chunk_hold","on":true}`)
	// A failure must not leave the server stop waiting on the held chunk.
	released := false
	release := func() {
		if !released {
			released = true
			ask(`{"op":"fault","kind":"disk","name":"backfill_chunk_hold","on":false}`)
		}
	}
	t.Cleanup(release)
	clk.step(2 * time.Second)
	jobID := startJob("START JOB ALTER TABLE jobs_t ADD INDEX (k)")
	ask(`{"op":"stalled","kind":"disk","name":"backfill_chunk_hold","count":1}`)

	if _, idxRows := queryUnrecorded(t, cl, &osmiav1.QueryRequest{
		Sql: "SELECT column_name FROM system.indexes WHERE object_name = 'jobs_t' AND column_name = 'k'",
	}); len(idxRows.GetRows()) != 0 {
		t.Fatalf("index published before backup cut: %+v", idxRows.GetRows())
	}

	// Ensure the backup archive contains the StartJob entry and chunk 1 commit.
	clk.step(time.Minute + 2*time.Second)
	waitRestorablePast(t, cl, t0.Add(3*time.Second))

	cloneDir := filepath.Join(t.TempDir(), "clone")
	cr := runCLI(t, []string{"clone", "--from", s.addr, "--data-dir", cloneDir}, nil, "")
	if cr.code != 0 {
		t.Fatalf("osmia clone exit = %d, stderr = %q", cr.code, cr.stderr)
	}

	copyBackupDir(t, bdir, frozenBdir)
	release()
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

			assertIndexAbsent("paused at boot")
			// PAUSE JOB reports changed=false only when the 0x06 record booted
			// PAUSED.
			if pauseRes, pauseOut := control(rcl, "PAUSE JOB '"+jobID+"'"); pauseOut.code != 0 || pauseRes.GetState() != "PAUSED" || pauseRes.GetChanged() {
				t.Fatalf("PAUSE JOB on boot = (%+v, %+v), want state=PAUSED changed=false", pauseRes, pauseOut)
			}

			for _, unchanged := range []struct {
				id, verb, state string
				refused         []string
			}{
				{succeededID, "RESUME", "SUCCEEDED", []string{"PAUSE"}},
				{killedID, "KILL", "KILLED", []string{"PAUSE", "RESUME"}},
			} {
				if res, out := control(rcl, unchanged.verb+" JOB '"+unchanged.id+"'"); out.code != 0 || res.GetState() != unchanged.state || res.GetChanged() {
					t.Fatalf("%s JOB of the %s job = (%+v, %+v), want state=%s changed=false", unchanged.verb, unchanged.state, res, out, unchanged.state)
				}
				for _, verb := range unchanged.refused {
					if _, out := control(rcl, verb+" JOB '"+unchanged.id+"'"); out.code != connect.CodeFailedPrecondition || out.reason != "INVALID_STATE" {
						t.Fatalf("%s JOB of the %s job = %+v, want INVALID_STATE", verb, unchanged.state, out)
					}
				}
			}

			if tc.quiesced {
				controlled(t, rcl, "RESUME BACKGROUND", true)
				waitServerBackgroundPaused(t, rs, rcl, false)
				// After RESUME BACKGROUND, the job must remain PAUSED until RESUME JOB.
				assertIndexAbsent("background resumed before RESUME JOB")
			}

			if resumeRes, resumeOut := control(rcl, "RESUME JOB '"+jobID+"'"); resumeOut.code != 0 || resumeRes.GetState() != "RUNNING" || !resumeRes.GetChanged() {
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
