package conformance

import (
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
	"github.com/osmiadb/osmia/internal/testkit/s3fake"
)

func emptyDirContents(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if err := os.RemoveAll(filepath.Join(dir, e.Name())); err != nil {
			t.Fatal(err)
		}
	}
}

func TestBackupDestinationHasOneHistory(t *testing.T) {
	parallel(t)

	t.Run("rolled_back_data_dir_refused_at_start", func(t *testing.T) {
		bdir := t.TempDir()
		srcDir := t.TempDir()
		snapDir := filepath.Join(t.TempDir(), "snap")
		t0, err := time.Parse(time.RFC3339, clockStart)
		if err != nil {
			t.Fatal(err)
		}
		s1, ask1 := startBackupServer(t, srcDir, "file://"+bdir, nil, nil, true)
		clk1 := &outboxClock{control: func(r string) { ask1(r) }, ask: ask1, t0: t0, now: t0}
		cl1 := newClient(t, s1, entryGRPC)
		cl1.execDDL(t, sqlStep("CREATE TABLE t (id INT64, v STRING, PRIMARY KEY (id))"))
		cl1.batch(t, sqlStep("INSERT INTO t (id, v) VALUES (1, 'before')"))
		_, t1 := waitBackupReady(t, cl1)
		if code := s1.stop(t); code != 0 {
			t.Fatalf("s1 stop = %d, want 0", code)
		}
		copyBackupDir(t, srcDir, snapDir)

		s2, ask2 := startBackupServer(t, srcDir, "file://"+bdir, nil, nil, true)
		clk2 := &outboxClock{control: func(r string) { ask2(r) }, ask: ask2, t0: t0, now: t0}
		cl2 := newClient(t, s2, entryGRPC)
		clk2.step(2 * time.Second)
		cl2.batch(t, sqlStep("INSERT INTO t (id, v) VALUES (2, 'after')"))
		waitRestorablePast(t, cl2, t1)
		if code := s2.stop(t); code != 0 {
			t.Fatalf("s2 stop = %d, want 0", code)
		}
		_ = clk1

		p := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", snapDir, "--backup-url", "file://" + bdir}, nil)
		if code := p.wait(t); code != 3 {
			t.Fatalf("rolled-back server exit = %d, want 3 (stdout=%v stderr=%v)", code, p.stdoutLines(), p.stderrLines())
		}
		if !hasEvent(p.stdoutLines(), "backup_history_conflict") {
			t.Fatalf("expected backup_history_conflict event, got %v", p.stdoutLines())
		}
	})

	t.Run("copy_refused_after_idle_keepalive", func(t *testing.T) {
		bdir := t.TempDir()
		srcDir := t.TempDir()
		copyDir := filepath.Join(t.TempDir(), "copy")
		t0, err := time.Parse(time.RFC3339, clockStart)
		if err != nil {
			t.Fatal(err)
		}
		s1, _ := startBackupServer(t, srcDir, "file://"+bdir, nil, nil, true)
		cl1 := newClient(t, s1, entryGRPC)
		cl1.execDDL(t, sqlStep("CREATE TABLE t (id INT64, v STRING, PRIMARY KEY (id))"))
		_, t1 := waitBackupReady(t, cl1)
		if code := s1.stop(t); code != 0 {
			t.Fatalf("s1 stop = %d, want 0", code)
		}
		copyBackupDir(t, srcDir, copyDir)

		s2, ask2 := startBackupServer(t, srcDir, "file://"+bdir, nil, nil, true)
		clk2 := &outboxClock{control: func(r string) { ask2(r) }, ask: ask2, t0: t0, now: t0}
		cl2 := newClient(t, s2, entryGRPC)
		clk2.step(2*time.Minute + 5*time.Second)
		if !procrunner.Until(20*time.Second, func() bool {
			ts, ok := queryNullableTimestamp(t, cl2, "backup_restorable_to")
			return ok && ts.After(t1.Add(time.Minute))
		}) {
			ts, ok := queryNullableTimestamp(t, cl2, "backup_restorable_to")
			from, fok := queryNullableTimestamp(t, cl2, "backup_restorable_from")
			halt, hok := queryNullableString(t, cl2, "backup_halt_reason")
			t.Fatalf("backup_restorable_to did not advance past %s: t1=%s from=(%s,%t) to=(%s,%t) halt=(%q,%t)",
				t1.Add(time.Minute), t1, from, fok, ts, ok, halt, hok)
		}

		pCopy := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", copyDir, "--backup-url", "file://" + bdir}, nil)
		if code := pCopy.wait(t); code != 3 {
			t.Fatalf("idle copy exit = %d, want 3 (stdout=%v stderr=%v)", code, pCopy.stdoutLines(), pCopy.stderrLines())
		}
		if !hasEvent(pCopy.stdoutLines(), "backup_history_conflict") {
			t.Fatalf("expected backup_history_conflict event, got %v", pCopy.stdoutLines())
		}
		// Original server remains healthy and unhalted.
		if reason, has := queryNullableString(t, cl2, "backup_halt_reason"); has {
			t.Fatalf("original server halted with %q, want NULL", reason)
		}
		if code := s2.stop(t); code != 0 {
			t.Fatalf("s2 stop = %d, want 0", code)
		}
	})

	t.Run("conflict_while_running_halts_backup_not_service", func(t *testing.T) {
		bdir := t.TempDir()
		srcDir := t.TempDir()
		copyDir := filepath.Join(t.TempDir(), "copy")
		t0, err := time.Parse(time.RFC3339, clockStart)
		if err != nil {
			t.Fatal(err)
		}
		s1, ask1 := startBackupServer(t, srcDir, "file://"+bdir, nil, nil, true)
		clk1 := &outboxClock{control: func(r string) { ask1(r) }, ask: ask1, t0: t0, now: t0}
		cl1 := newClient(t, s1, entryGRPC)
		cl1.execDDL(t, sqlStep("CREATE TABLE t (id INT64, v STRING, PRIMARY KEY (id))"))
		cl1.batch(t, sqlStep("INSERT INTO t (id, v) VALUES (1, 'orig')"))
		_, t1 := waitBackupReady(t, cl1)
		// Wait for pending WAL bytes to drain so hot copy captures the settled state.
		eventually(t, "pending WAL drains", func() bool {
			return gauge(t, s1, "osmia_backup_pending_wal_bytes") == 0
		})
		copyBackupDir(t, srcDir, copyDir)

		s2, ask2 := startBackupServer(t, copyDir, "file://"+bdir, nil, nil, true)
		clk2 := &outboxClock{control: func(r string) { ask2(r) }, ask: ask2, t0: t0, now: t0}
		cl2 := newClient(t, s2, entryGRPC)
		clk2.step(2 * time.Second)
		cl2.batch(t, sqlStep("INSERT INTO t (id, v) VALUES (2, 'copy')"))
		waitRestorablePast(t, cl2, t1)
		if code := s2.stop(t); code != 0 {
			t.Fatalf("s2 stop = %d, want 0", code)
		}

		// Trigger a write and step s1 past lookInterval so s1 attempts its next
		// commit, detects s2's commit at that position, and halts.
		cl1.batch(t, sqlStep("INSERT INTO t (id, v) VALUES (3, 'triggers-conflict')"))
		clk1.step(6 * time.Second)
		eventually(t, "s1 halts with HISTORY_CONFLICT", func() bool {
			reason, has := queryNullableString(t, cl1, "backup_halt_reason")
			return has && reason == "HISTORY_CONFLICT"
		})
		if !hasEvent(s1.p.logLines(), "backup_history_conflict") {
			t.Fatalf("expected backup_history_conflict event, got %v", s1.p.logLines())
		}
		if got := consumerSeries(endpointsScrape(t, s1), "osmia_backup_halted", map[string]string{"reason": "history_conflict"})[""]; got != 1 {
			t.Fatalf("osmia_backup_halted{reason=history_conflict} = %v, want 1", got)
		}
		// Service stays alive for reads and writes.
		cl1.batch(t, sqlStep("INSERT INTO t (id, v) VALUES (4, 'still-serving')"))
		if got := querySingleString(t, cl1, "SELECT v FROM t WHERE id = 4"); got != "still-serving" {
			t.Fatalf("read after halt = %q, want still-serving", got)
		}
		if code := s1.stop(t); code != 0 {
			t.Fatalf("s1 stop = %d, want 0", code)
		}
		pRestart := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", srcDir, "--backup-url", "file://" + bdir}, nil)
		if code := pRestart.wait(t); code != 3 {
			t.Fatalf("restart after conflict exit = %d, want 3", code)
		}
	})

	t.Run("emptied_destination_while_running_halts_backup_not_service", func(t *testing.T) {
		bdir := t.TempDir()
		srcDir := t.TempDir()
		t0, err := time.Parse(time.RFC3339, clockStart)
		if err != nil {
			t.Fatal(err)
		}
		s, ask := startBackupServer(t, srcDir, "file://"+bdir, nil, nil, true)
		clk := &outboxClock{control: func(r string) { ask(r) }, ask: ask, t0: t0, now: t0}
		cl := newClient(t, s, entryGRPC)
		cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, v STRING, PRIMARY KEY (id))"))
		waitBackupReady(t, cl)

		emptyDirContents(t, bdir)
		clk.step(6 * time.Second)
		eventually(t, "server halts with DESTINATION_MISSING", func() bool {
			reason, has := queryNullableString(t, cl, "backup_halt_reason")
			return has && reason == "DESTINATION_MISSING"
		})
		if !hasEvent(s.p.logLines(), "backup_destination_missing") {
			t.Fatalf("expected backup_destination_missing event, got %v", s.p.logLines())
		}
		if got := consumerSeries(endpointsScrape(t, s), "osmia_backup_halted", map[string]string{"reason": "destination_missing"})[""]; got != 1 {
			t.Fatalf("osmia_backup_halted{reason=destination_missing} = %v, want 1", got)
		}
		cl.batch(t, sqlStep("INSERT INTO t (id, v) VALUES (1, 'alive')"))
		if got := querySingleString(t, cl, "SELECT v FROM t WHERE id = 1"); got != "alive" {
			t.Fatalf("read after missing halt = %q, want alive", got)
		}
		if code := s.stop(t); code != 0 {
			t.Fatalf("stop = %d, want 0", code)
		}
		pRestart := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", srcDir, "--backup-url", "file://" + bdir}, nil)
		if code := pRestart.wait(t); code != 3 {
			t.Fatalf("restart after missing destination exit = %d, want 3", code)
		}
	})
}

func TestABackupWithoutCommitsIsQuiet(t *testing.T) {
	parallel(t)

	srv := s3fake.New(s3fake.Options{Bucket: "m51-quiet", ConditionalMode: s3fake.Conditional412})
	defer srv.Close()
	t0, err := time.Parse(time.RFC3339, clockStart)
	if err != nil {
		t.Fatal(err)
	}
	s, ask := startBackupServer(t, t.TempDir(), "s3://m51-quiet/p", nil, s3Env(srv, false), true)
	clk := &outboxClock{control: func(r string) { ask(r) }, ask: ask, t0: t0, now: t0}
	cl := newClient(t, s, entryGRPC)
	_, t1 := waitBackupReady(t, cl)
	// Wait for the initial boot retention round (log/2) to settle before
	// measuring idle keepalive PUTs.
	prevReqs := -1
	lastChange := clock.Monotonic()
	eventually(t, "initial backup activity settles", func() bool {
		cur := len(srv.Requests())
		if cur != prevReqs {
			prevReqs = cur
			lastChange = clock.Monotonic()
			return false
		}
		return clock.Monotonic().Sub(lastChange) >= 500*time.Millisecond
	})
	srv.ClearRequests()

	// Advance in sub-minute steps first: zero PUTs must occur before 1 minute elapses.
	for range 2 {
		clk.step(20 * time.Second)
		procrunner.AssertQuietFor(t, 500*time.Millisecond, "idle backup wrote PUT before 1-minute keepalive elapsed", func() bool {
			for _, req := range srv.Requests() {
				if req.Method == http.MethodPut {
					t.Logf("unexpected early PUT: %s", req.Key)
					return false
				}
			}
			return true
		})
	}
	// Finish the first minute and two more idle minutes.
	clk.step(25 * time.Second)
	eventually(t, "restorable_to advances on first keepalive", func() bool {
		ts, ok := queryNullableTimestamp(t, cl, "backup_restorable_to")
		return ok && ts.After(t1)
	})
	t1, _ = queryNullableTimestamp(t, cl, "backup_restorable_to")
	for range 2 {
		clk.step(time.Minute)
		eventually(t, "restorable_to advances on keepalive", func() bool {
			ts, ok := queryNullableTimestamp(t, cl, "backup_restorable_to")
			return ok && ts.After(t1)
		})
		t1, _ = queryNullableTimestamp(t, cl, "backup_restorable_to")
	}

	puts := 0
	for _, req := range srv.Requests() {
		if req.Method == http.MethodPut {
			puts++
		}
	}
	if puts < 3 || puts > 6 {
		t.Fatalf("PUT count over 3 idle minutes = %d, want between 3 and 6", puts)
	}
	if lag := gauge(t, s, "osmia_backup_lag_seconds"); lag > 5 {
		t.Fatalf("osmia_backup_lag_seconds = %v, want near 0", lag)
	}
	if code := s.stop(t); code != 0 {
		t.Fatalf("stop = %d, want 0", code)
	}
}
