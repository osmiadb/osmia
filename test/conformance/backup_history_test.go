package conformance

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
	"github.com/osmiadb/osmia/internal/testkit/s3fake"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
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

func hasMutatingS3Request(reqs []s3fake.RecordedRequest) bool {
	for _, req := range reqs {
		if req.Method == http.MethodPut || req.Method == http.MethodDelete || req.Method == http.MethodPost {
			return true
		}
	}
	return false
}

func countBaseShardDirs(files map[string][]byte) int {
	shards := map[string]struct{}{}
	for k := range files {
		_, after, ok := strings.Cut(k, "/f/")
		if !ok {
			continue
		}
		parts := strings.Split(after, "/")
		if len(parts) >= 3 {
			shards[parts[1]] = struct{}{}
		}
	}
	return len(shards)
}

func writeBodyRows(t *testing.T, cl *client, from, to int64, body string) {
	t.Helper()
	for i := from; i <= to; i++ {
		cl.batch(t, sqlStep(fmt.Sprintf("INSERT INTO bodies (id, body) VALUES (%d, '%s')", i, body)))
	}
}

func restoreBodyCounts(t *testing.T, fromURL string, env []string) map[string]int64 {
	t.Helper()
	rdir := filepath.Join(t.TempDir(), "restored")
	res := runCLI(t, []string{"restore", "--from", fromURL, "--data-dir", rdir}, env, "")
	if res.code != 0 {
		t.Fatalf("restore from %s exited %d: %s %s", fromURL, res.code, res.stdout, res.stderr)
	}
	s := awaitServer(t, startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", rdir}, nil))
	defer func() {
		if code := s.stop(t); code != 0 {
			t.Errorf("restored server stop = %d, want 0", code)
		}
	}()
	rows := newClient(t, s, entryGRPC).queryNotRecorded(t, "", "SELECT body, COUNT(*) FROM bodies GROUP BY body")
	counts := map[string]int64{}
	for _, r := range rows {
		vs := r.GetValues()
		counts[vs[0].GetStringValue()] = vs[1].GetInt64Value()
	}
	return counts
}

const (
	faultBackupBaseHold = "backup_base_hold"
	createBodiesSQL     = "CREATE TABLE bodies (id INT64, body STRING, PRIMARY KEY (id))"
)

func TestSIGTERMSendsTheRestOfTheBackup(t *testing.T) {
	parallel(t)

	t.Run("the destination answers", func(t *testing.T) {
		bdir := t.TempDir()
		s, _ := startBackupServer(t, t.TempDir(), "file://"+bdir, nil, nil, false)
		cl := newClient(t, s, entryGRPC)
		cl.execDDL(t, sqlStep(createBodiesSQL))
		writeBodyRows(t, cl, 1, 20, "sent")
		if code := s.stop(t); code != 0 {
			t.Fatalf("exit code = %d, want 0", code)
		}
		if hasEvent(s.p.logLines(), "backup_behind_at_stop") {
			t.Fatalf("unexpected backup_behind_at_stop: %v", s.p.logLines())
		}
		if got, want := restoreBodyCounts(t, "file://"+bdir, nil), (map[string]int64{"sent": 20}); !maps.Equal(got, want) {
			t.Fatalf("restored rows = %v, want %v", got, want)
		}
	})

	t.Run("the first base did not start", func(t *testing.T) {
		bdir := t.TempDir()
		p, ask := startAskedEnv(t, []string{"--listen", listenAnyPort, "--data-dir", t.TempDir(), "--backup-url", "file://" + bdir}, nil)
		ask(`{"op":"fault","kind":"network","name":"` + faultBackupBaseHold + `","on":true}`)
		ask(`{"op":"resume"}`)
		s := awaitServer(t, p)
		cl := newClient(t, s, entryGRPC)
		cl.execDDL(t, sqlStep(createBodiesSQL))
		writeBodyRows(t, cl, 1, 5, "sent")
		if n := countBaseShardDirs(collectBackupDirFiles(t, bdir)); n != 0 {
			t.Fatalf("%d shards have base objects before SIGTERM, want 0", n)
		}
		if err := s.p.proc.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		ask(`{"op":"fault","kind":"network","name":"` + faultBackupBaseHold + `","on":false}`)
		if code := s.p.wait(t); code != 0 {
			t.Fatalf("exit code = %d, want 0", code)
		}
		if hasEvent(s.p.logLines(), "backup_behind_at_stop") {
			t.Fatalf("unexpected backup_behind_at_stop: %v", s.p.logLines())
		}
		if got, want := restoreBodyCounts(t, "file://"+bdir, nil), (map[string]int64{"sent": 5}); !maps.Equal(got, want) {
			t.Fatalf("restored rows = %v, want %v", got, want)
		}
	})

	t.Run("the limit of the stop passed", func(t *testing.T) {
		bdir := t.TempDir()
		s, ask := startBackupServer(t, t.TempDir(), "file://"+bdir, nil, nil, false)
		cl := newClient(t, s, entryGRPC)
		cl.execDDL(t, sqlStep(createBodiesSQL))
		waitBackupReady(t, cl)
		writeBodyRows(t, cl, 1, 5, "sent")
		ask(`{"op":"fault","kind":"clock","name":"stop_wait","on":true}`)
		ask(`{"op":"fault","kind":"disk","name":"` + faultStall + `","on":true}`)
		calls := testworkers.Start(1, func(int) error {
			_, err := cl.send(t.Context(), sqlBatch("INSERT INTO bodies (id, body) VALUES (6, 'unknown')"))
			if err == nil {
				return errors.New("the commit at the limit of the stop returned success")
			}
			return nil
		})
		ask(`{"op":"stalled","kind":"disk","name":"` + faultStall + `"}`)
		if err := s.p.proc.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		if err := calls.Wait(); err != nil {
			t.Error(err)
		}
		ask(`{"op":"fault","kind":"disk","name":"` + faultStall + `","on":false}`)
		if code := s.p.wait(t); code != 0 {
			t.Fatalf("exit code = %d, want 0", code)
		}
		if hasEvent(s.p.logLines(), "backup_behind_at_stop") {
			t.Fatalf("unexpected backup_behind_at_stop: %v", s.p.logLines())
		}
		if got := restoreBodyCounts(t, "file://"+bdir, nil); got["sent"] != 5 {
			t.Fatalf("restored rows = %v, want 5 committed rows", got)
		}
	})

	t.Run("the destination does not answer", func(t *testing.T) {
		srv := s3fake.New(s3fake.Options{Bucket: "stop", ConditionalMode: s3fake.Conditional412})
		defer srv.Close()
		dir := t.TempDir()
		s, _ := startBackupServer(t, dir, "s3://stop/p", nil, s3Env(srv, false), false)
		cl := newClient(t, s, entryGRPC)
		cl.execDDL(t, sqlStep(createBodiesSQL))
		waitBackupReady(t, cl)
		srv.SetFault(func(*http.Request) s3fake.FaultAction {
			return s3fake.FaultAction{Status: http.StatusForbidden, Code: "AccessDenied", Message: "denied"}
		})
		writeBodyRows(t, cl, 1, 3, "kept")
		if code := s.stop(t); code != 0 {
			t.Fatalf("exit code = %d, want 0", code)
		}
		if !hasEvent(s.p.logLines(), "backup_behind_at_stop") {
			t.Fatalf("expected backup_behind_at_stop event: %v", s.p.logLines())
		}
		srv.SetFault(nil)
		s2, _ := startBackupServer(t, dir, "s3://stop/p", nil, s3Env(srv, false), false)
		if code := s2.stop(t); code != 0 {
			t.Fatalf("second stop exit code = %d, want 0", code)
		}
		if got, want := restoreBodyCounts(t, "s3://stop/p", s3Env(srv, false)), (map[string]int64{"kept": 3}); !maps.Equal(got, want) {
			t.Fatalf("restored rows = %v, want %v", got, want)
		}
	})

	t.Run("the destination takes a request and does not answer", func(t *testing.T) {
		srv := s3fake.New(s3fake.Options{Bucket: "stop-hang", ConditionalMode: s3fake.Conditional412})
		defer srv.Close()
		release := make(chan struct{})
		defer close(release)
		s, _ := startBackupServer(t, t.TempDir(), "s3://stop-hang/p", nil, s3Env(srv, false), false)
		cl := newClient(t, s, entryGRPC)
		cl.execDDL(t, sqlStep(createBodiesSQL))
		waitBackupReady(t, cl)
		srv.SetFault(func(*http.Request) s3fake.FaultAction {
			<-release
			return accessDenied
		})
		writeBodyRows(t, cl, 1, 3, "kept")
		began := clock.Monotonic()
		if code := s.stop(t); code != 0 {
			t.Fatalf("exit code = %d, want 0", code)
		}
		// The server has 28 s from SIGTERM for the last send. The margins
		// allow for a loaded machine.
		if took := clock.Monotonic().Sub(began); took < 25*time.Second || took > 45*time.Second {
			t.Errorf("the stop took %s, want about 28s", took)
		}
		if !hasEvent(s.p.logLines(), "backup_behind_at_stop") {
			t.Fatalf("expected backup_behind_at_stop event: %v", s.p.logLines())
		}
	})

	t.Run("SIGTERM during a start that waits for the destination", func(t *testing.T) {
		srv := s3fake.New(s3fake.Options{Bucket: "stop-start", ConditionalMode: s3fake.Conditional412})
		defer srv.Close()
		dir := t.TempDir()
		s, _ := startBackupServer(t, dir, "s3://stop-start/p", nil, s3Env(srv, false), false)
		cl := newClient(t, s, entryGRPC)
		cl.execDDL(t, sqlStep(createBodiesSQL))
		waitBackupReady(t, cl)
		srv.SetFault(func(*http.Request) s3fake.FaultAction { return accessDenied })
		writeBodyRows(t, cl, 1, 3, "kept")
		if err := s.p.proc.Signal(syscall.SIGKILL); err != nil {
			t.Fatal(err)
		}
		s.p.wait(t)

		// The first request of the next start gets no answer, so the start
		// waits. Each later request fails.
		asked, release := make(chan struct{}), make(chan struct{})
		defer close(release)
		var first atomic.Bool
		srv.SetFault(func(*http.Request) s3fake.FaultAction {
			if first.CompareAndSwap(false, true) {
				close(asked)
				<-release
			}
			return accessDenied
		})
		p := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", dir, "--backup-url", "s3://stop-start/p"}, s3Env(srv, false))
		<-asked
		if err := p.proc.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		if code := p.wait(t); code != 0 {
			t.Fatalf("exit code = %d, want 0", code)
		}
		if pending := behindAtStopBytes(t, p.logLines()); pending <= 0 {
			t.Errorf("backup_pending_wal_bytes = %d, want more than 0", pending)
		}
	})
}

var accessDenied = s3fake.FaultAction{Status: http.StatusForbidden, Code: "AccessDenied", Message: "denied"}

// behindAtStopBytes returns backup_pending_wal_bytes of the
// backup_behind_at_stop event of lines.
func behindAtStopBytes(t *testing.T, lines []outputLine) int64 {
	t.Helper()
	i := slices.IndexFunc(lines, eventLine("backup_behind_at_stop"))
	if i < 0 {
		t.Fatalf("no backup_behind_at_stop event: %v", lines)
	}
	pending, ok := lines[i].fields["backup_pending_wal_bytes"].(float64)
	if !ok {
		t.Fatalf("backup_pending_wal_bytes is not a number: %v", lines[i])
	}
	return int64(pending)
}

func TestSIGTERMFindsANewerHistory(t *testing.T) {
	parallel(t)

	srv := s3fake.New(s3fake.Options{Bucket: "stop-newer", ConditionalMode: s3fake.Conditional412})
	defer srv.Close()
	dir := t.TempDir()
	s, _ := startBackupServer(t, dir, "s3://stop-newer/p", nil, s3Env(srv, false), false)
	cl := newClient(t, s, entryGRPC)
	cl.execDDL(t, sqlStep(createBodiesSQL))
	waitBackupReady(t, cl)

	// The first read of the running server gets no answer until the server
	// gives it up, which it does when it stops. So only the last send can read
	// the newer history.
	const fromTest = "X-Test"
	held := make(chan struct{})
	var first atomic.Bool
	srv.SetFault(func(r *http.Request) s3fake.FaultAction {
		if r.Method == http.MethodGet && r.Header.Get(fromTest) == "" && first.CompareAndSwap(false, true) {
			close(held)
			<-r.Context().Done()
			return accessDenied
		}
		return s3fake.FaultAction{}
	})
	<-held
	object := func(method, key string, body []byte) []byte {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, srv.URL()+"/stop-newer/p/"+key, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set(fromTest, "1")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if cerr := resp.Body.Close(); cerr != nil {
				t.Error(cerr)
			}
		}()
		got, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s %s = %d: %s", method, key, resp.StatusCode, got)
		}
		return got
	}
	key, item := newerStart(t, object(http.MethodGet, "log/00000000000000000001", nil))
	object(http.MethodPut, key, item)

	if code := s.stop(t); code != 3 {
		t.Fatalf("exit code = %d, want 3: %v", code, s.p.logLines())
	}
	if !hasEvent(s.p.logLines(), "backup_superseded") {
		t.Fatalf("missing backup_superseded: %v", s.p.logLines())
	}
	if hasEvent(s.p.logLines(), "backup_behind_at_stop") {
		t.Fatalf("unexpected backup_behind_at_stop: %v", s.p.logLines())
	}

	srv.SetFault(func(*http.Request) s3fake.FaultAction { return s3fake.FaultAction{CloseConn: true} })
	p := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", dir, "--backup-url", "s3://stop-newer/p"}, s3Env(srv, false))
	if code := p.wait(t); code != 3 {
		t.Fatalf("restart exit = %d, want 3: %v", code, p.logLines())
	}
	if !hasEvent(p.logLines(), "startup_failed") || hasEvent(p.logLines(), "server_started") {
		t.Fatalf("the restart served requests: %v", p.logLines())
	}
}

// newerStart returns the name and the object of log item 2 that starts history
// 2 of the database of log item 1, which is first.
func newerStart(t *testing.T, first []byte) (string, []byte) {
	t.Helper()
	if len(first) < 36 {
		t.Fatalf("log item 1 has %d bytes", len(first))
	}
	dbID := [16]byte(first[12:28])
	var destID []byte
	for b := first[32 : len(first)-4]; len(b) > 0; {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			t.Fatal(protowire.ParseError(n))
		}
		b = b[n:]
		if num == 3 && typ == protowire.BytesType {
			destID, _ = protowire.ConsumeBytes(b)
		}
		if n = protowire.ConsumeFieldValue(num, typ, b); n < 0 {
			t.Fatal(protowire.ParseError(n))
		}
		b = b[n:]
	}
	if len(destID) != 16 {
		t.Fatalf("log item 1 has the item ID %x", destID)
	}

	varint := func(b []byte, num protowire.Number, v uint64) []byte {
		return protowire.AppendVarint(protowire.AppendTag(b, num, protowire.VarintType), v)
	}
	field := func(b []byte, num protowire.Number, v []byte) []byte {
		return protowire.AppendBytes(protowire.AppendTag(b, num, protowire.BytesType), v)
	}
	id := []byte("a newer history.")
	place := varint(varint(nil, 1, 2), 2, 1)
	floor := varint(field(field(nil, 1, place), 2, place), 3, 1)
	// The fields of LogItem: version, kind START, item_id,
	// written_at_unix_nano, database_id, number, current, and floor.
	item := varint(varint(nil, 1, 1), 2, 1)
	item = field(item, 3, id)
	item = varint(item, 4, 1)
	item = field(item, 5, dbID[:])
	item = varint(item, 6, 2)
	item = field(item, 7, field(varint(nil, 1, 2), 2, id))
	item = field(item, 9, floor)
	return fmt.Sprintf("log/%020d-%x", 2, destID), encodeTestEnvelope(dbID, item)
}

func TestSIGTERMWhenBackupAlreadyHalted(t *testing.T) {
	parallel(t)

	t.Run("HISTORY_CONFLICT", func(t *testing.T) {
		srv := s3fake.New(s3fake.Options{Bucket: "halt-conflict", ConditionalMode: s3fake.Conditional412})
		defer srv.Close()
		srcDir := t.TempDir()
		copyDir := filepath.Join(t.TempDir(), "copy")
		t0, err := time.Parse(time.RFC3339, clockStart)
		if err != nil {
			t.Fatal(err)
		}
		s1, ask1 := startBackupServer(t, srcDir, "s3://halt-conflict/p", nil, s3Env(srv, false), true)
		clk1 := &outboxClock{control: func(r string) { ask1(r) }, ask: ask1, t0: t0, now: t0}
		cl1 := newClient(t, s1, entryGRPC)
		cl1.execDDL(t, sqlStep("CREATE TABLE t (id INT64, v STRING, PRIMARY KEY (id))"))
		cl1.batch(t, sqlStep("INSERT INTO t (id, v) VALUES (1, 'orig')"))
		_, t1 := waitBackupReady(t, cl1)
		eventually(t, "pending WAL drains", func() bool {
			return gauge(t, s1, "osmia_backup_pending_wal_bytes") == 0
		})
		copyBackupDir(t, srcDir, copyDir)

		s2, ask2 := startBackupServer(t, copyDir, "s3://halt-conflict/p", nil, s3Env(srv, false), true)
		clk2 := &outboxClock{control: func(r string) { ask2(r) }, ask: ask2, t0: t0, now: t0}
		cl2 := newClient(t, s2, entryGRPC)
		clk2.step(2 * time.Second)
		cl2.batch(t, sqlStep("INSERT INTO t (id, v) VALUES (2, 'copy')"))
		waitRestorablePast(t, cl2, t1)
		if code := s2.stop(t); code != 0 {
			t.Fatalf("s2 stop = %d, want 0", code)
		}

		cl1.batch(t, sqlStep("INSERT INTO t (id, v) VALUES (3, 'triggers-conflict')"))
		clk1.step(6 * time.Second)
		eventually(t, "s1 halts with HISTORY_CONFLICT", func() bool {
			reason, has := queryNullableString(t, cl1, "backup_halt_reason")
			return has && reason == "HISTORY_CONFLICT"
		})
		cl1.batch(t, sqlStep("INSERT INTO t (id, v) VALUES (4, 'unsent')"))
		srv.ClearRequests()
		if code := s1.stop(t); code != 0 {
			t.Fatalf("s1 stop = %d, want 0", code)
		}
		if hasMutatingS3Request(srv.Requests()) {
			t.Fatalf("unexpected mutating S3 requests after halt + SIGTERM: %v", srv.Requests())
		}
		if hasEvent(s1.p.logLines(), "backup_behind_at_stop") {
			t.Fatalf("unexpected backup_behind_at_stop after HISTORY_CONFLICT: %v", s1.p.logLines())
		}
		if !hasEvent(s1.p.logLines(), "backup_history_conflict") {
			t.Fatalf("missing backup_history_conflict: %v", s1.p.logLines())
		}
		pRestart := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", srcDir, "--backup-url", "s3://halt-conflict/p"}, s3Env(srv, false))
		if code := pRestart.wait(t); code != 3 {
			t.Fatalf("restart exit = %d, want 3", code)
		}
	})

	t.Run("DESTINATION_MISSING", func(t *testing.T) {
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
		// Snapshot after halt so a pre-halt upload or close item that landed
		// before DESTINATION_MISSING was detected does not mask post-halt writes.
		before := collectBackupDirFilesIncludingTmp(t, bdir)
		cl.batch(t, sqlStep("INSERT INTO t (id, v) VALUES (1, 'unsent')"))
		if code := s.stop(t); code != 0 {
			t.Fatalf("stop = %d, want 0", code)
		}
		after := collectBackupDirFilesIncludingTmp(t, bdir)
		if !maps.EqualFunc(before, after, bytes.Equal) {
			t.Fatalf("destination changed after DESTINATION_MISSING + SIGTERM: before=%v after=%v",
				slices.Sorted(maps.Keys(before)), slices.Sorted(maps.Keys(after)))
		}
		if hasEvent(s.p.logLines(), "backup_behind_at_stop") {
			t.Fatalf("unexpected backup_behind_at_stop after DESTINATION_MISSING: %v", s.p.logLines())
		}
		if !hasEvent(s.p.logLines(), "backup_destination_missing") {
			t.Fatalf("missing backup_destination_missing: %v", s.p.logLines())
		}
		pRestart := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", srcDir, "--backup-url", "file://" + bdir}, nil)
		if code := pRestart.wait(t); code != 3 {
			t.Fatalf("restart exit = %d, want 3", code)
		}
	})

	t.Run("DESTINATION_IN_USE", func(t *testing.T) {
		foreignBdir := t.TempDir()
		fs, _ := startBackupServer(t, t.TempDir(), "file://"+foreignBdir, nil, nil, false)
		waitBackupReady(t, newClient(t, fs, entryGRPC))
		if code := fs.stop(t); code != 0 {
			t.Fatalf("foreign seed server exit = %d, want 0", code)
		}
		foreignFiles := collectBackupDirFiles(t, foreignBdir)
		if len(foreignFiles) == 0 {
			t.Fatal("foreign backup directory is empty")
		}
		srv := s3fake.New(s3fake.Options{Bucket: "halt-in-use", ConditionalMode: s3fake.Conditional412})
		defer srv.Close()
		srv.SetFault(func(r *http.Request) s3fake.FaultAction {
			if r.Header.Get("X-Test-Seed") == "1" {
				return s3fake.FaultAction{}
			}
			return s3fake.FaultAction{Status: http.StatusServiceUnavailable, Code: "SlowDown", Message: "down"}
		})
		srcDir := t.TempDir()
		initS := awaitServer(t, startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", srcDir}, nil))
		if code := initS.stop(t); code != 0 {
			t.Fatalf("init server exit = %d, want 0", code)
		}
		s, _ := startBackupServer(t, srcDir, "s3://halt-in-use/p", nil, s3Env(srv, false), false)
		eventually(t, "backup_failing logged at unreachable boot", func() bool {
			return hasEvent(s.p.logLines(), "backup_failing")
		})
		for rel, data := range foreignFiles {
			seedS3Object(t, srv, "p/"+rel, data)
		}
		srv.SetFault(nil)
		cl := newClient(t, s, entryGRPC)
		eventually(t, "server halts with DESTINATION_IN_USE", func() bool {
			reason, has := queryNullableString(t, cl, "backup_halt_reason")
			return has && reason == "DESTINATION_IN_USE"
		})
		cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, v STRING, PRIMARY KEY (id))"))
		cl.batch(t, sqlStep("INSERT INTO t (id, v) VALUES (1, 'unsent')"))
		srv.ClearRequests()
		if code := s.stop(t); code != 0 {
			t.Fatalf("stop = %d, want 0", code)
		}
		if hasMutatingS3Request(srv.Requests()) {
			t.Fatalf("unexpected mutating S3 requests after halt + SIGTERM: %v", srv.Requests())
		}
		if hasEvent(s.p.logLines(), "backup_behind_at_stop") {
			t.Fatalf("unexpected backup_behind_at_stop after DESTINATION_IN_USE: %v", s.p.logLines())
		}
		if !hasEvent(s.p.logLines(), "backup_destination_in_use") {
			t.Fatalf("missing backup_destination_in_use: %v", s.p.logLines())
		}
		pRestart := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", srcDir, "--backup-url", "s3://halt-in-use/p"}, s3Env(srv, false))
		if code := pRestart.wait(t); code != 3 {
			t.Fatalf("restart exit = %d, want 3", code)
		}
	})
}

func TestANewDatabaseNeedsAnAnswerOfTheDestination(t *testing.T) {
	parallel(t)

	t.Run("unreachable_s3_exits_3_and_leaves_dir_empty", func(t *testing.T) {
		srv := s3fake.New(s3fake.Options{Bucket: "m51-unreach", ConditionalMode: s3fake.Conditional412})
		defer srv.Close()
		srv.SetFault(func(*http.Request) s3fake.FaultAction {
			return s3fake.FaultAction{Status: http.StatusServiceUnavailable, Code: "SlowDown", Message: "down"}
		})
		for _, withLostFound := range []bool{false, true} {
			dir := t.TempDir()
			if withLostFound {
				if err := os.Mkdir(filepath.Join(dir, "lost+found"), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			p := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", dir, "--backup-url", "s3://m51-unreach/p"}, s3Env(srv, false))
			if code := p.wait(t); code != 3 {
				t.Fatalf("withLostFound=%v exit = %d, want 3 (logs=%v)", withLostFound, code, p.logLines())
			}
			if !hasEvent(p.logLines(), "startup_failed") || hasEvent(p.logLines(), "server_started") {
				t.Fatalf("withLostFound=%v unexpected logs: %v", withLostFound, p.logLines())
			}
			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			if withLostFound {
				if len(entries) != 1 || entries[0].Name() != "lost+found" {
					t.Fatalf("lost+found dir modified: %v", entries)
				}
			} else if len(entries) != 0 {
				t.Fatalf("empty dir not left empty: %v", entries)
			}
		}
	})

	t.Run("foreign_db_exits_3_names_id_and_osmia_restore_then_restore_works", func(t *testing.T) {
		bdir := t.TempDir()
		s1, _ := startBackupServer(t, t.TempDir(), "file://"+bdir, nil, nil, false)
		cl1 := newClient(t, s1, entryGRPC)
		cl1.execDDL(t, sqlStep("CREATE TABLE t (id INT64, v STRING, PRIMARY KEY (id))"))
		cl1.batch(t, sqlStep("INSERT INTO t (id, v) VALUES (1, 'kept')"))
		waitBackupReady(t, cl1)
		if code := s1.stop(t); code != 0 {
			t.Fatalf("s1 stop = %d, want 0", code)
		}
		firstRaw, err := os.ReadFile(filepath.Join(bdir, "log", "00000000000000000001"))
		if err != nil {
			t.Fatal(err)
		}
		ownerID := fmt.Sprintf("%x", firstRaw[12:28])
		// Match UUID hyphenated form emitted by ids.DatabaseID.String().
		ownerUUID := ownerID[0:8] + "-" + ownerID[8:12] + "-" + ownerID[12:16] + "-" + ownerID[16:20] + "-" + ownerID[20:32]

		dir2 := t.TempDir()
		p2 := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", dir2, "--backup-url", "file://" + bdir}, nil)
		if code := p2.wait(t); code != 3 {
			t.Fatalf("second DB exit = %d, want 3 (logs=%v)", code, p2.logLines())
		}
		joined := fmt.Sprint(p2.logLines())
		if !strings.Contains(joined, ownerUUID) || !strings.Contains(joined, "osmia restore") || !strings.Contains(joined, "--backup-url") {
			t.Fatalf("refusal logs missing owner UUID %s / osmia restore / --backup-url: %v", ownerUUID, p2.logLines())
		}
		if entries, err := os.ReadDir(dir2); err != nil || len(entries) != 0 {
			t.Fatalf("dir2 not empty after refusal: entries=%v err=%v", entries, err)
		}
		res := runCLI(t, []string{"restore", "--from", "file://" + bdir, "--data-dir", dir2}, nil, "")
		if res.code != 0 {
			t.Fatalf("osmia restore into refused empty dir2 failed (%d): %s %s", res.code, res.stdout, res.stderr)
		}
	})

	t.Run("missing_log1_with_log2_exits_3_and_leaves_dir_empty", func(t *testing.T) {
		bdir := t.TempDir()
		s1, _ := startBackupServer(t, t.TempDir(), "file://"+bdir, nil, nil, false)
		waitBackupReady(t, newClient(t, s1, entryGRPC))
		if code := s1.stop(t); code != 0 {
			t.Fatalf("s1 stop = %d, want 0", code)
		}
		firstRaw, err := os.ReadFile(filepath.Join(bdir, "log", "00000000000000000001"))
		if err != nil {
			t.Fatal(err)
		}
		key2, item2 := newerStart(t, firstRaw)
		if err := os.WriteFile(filepath.Join(bdir, filepath.FromSlash(key2)), item2, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(filepath.Join(bdir, "log", "00000000000000000001")); err != nil {
			t.Fatal(err)
		}

		dir := t.TempDir()
		p := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", dir, "--backup-url", "file://" + bdir}, nil)
		if code := p.wait(t); code != 3 {
			t.Fatalf("missing log/1 exit = %d, want 3 (logs=%v)", code, p.logLines())
		}
		joined := fmt.Sprint(p.logLines())
		if !hasEvent(p.logLines(), "startup_failed") || !strings.Contains(joined, "log item 1") || !strings.Contains(joined, "--backup-url") || strings.Contains(joined, "osmia restore") {
			t.Fatalf("expected startup_failed naming log item 1 and --backup-url without osmia restore: %v", p.logLines())
		}
		if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
			t.Fatalf("dir not empty after missing log/1 refusal: entries=%v err=%v", entries, err)
		}
	})

	t.Run("bucket_with_unrelated_files_starts", func(t *testing.T) {
		srv := s3fake.New(s3fake.Options{Bucket: "m51-unrelated", ConditionalMode: s3fake.Conditional412})
		defer srv.Close()
		seedS3Object(t, srv, "p/other/readme.txt", []byte("not a backup"))
		seedS3Object(t, srv, "p/log/notes.txt", []byte("also not a log item"))
		s, _ := startBackupServer(t, t.TempDir(), "s3://m51-unrelated/p", nil, s3Env(srv, false), false)
		waitBackupReady(t, newClient(t, s, entryGRPC))
		if code := s.stop(t); code != 0 {
			t.Fatalf("stop = %d, want 0", code)
		}
	})

	t.Run("concurrent_same_dir_exits_3", func(t *testing.T) {
		bdir := t.TempDir()
		dir := t.TempDir()
		f, err := os.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = f.Close() }()
		if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
			t.Fatal(err)
		}
		p := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", dir, "--backup-url", "file://" + bdir}, nil)
		if code := p.wait(t); code != 3 {
			t.Fatalf("locked dir exit = %d, want 3 (logs=%v)", code, p.logLines())
		}
		if !strings.Contains(fmt.Sprint(p.logLines()), "in use") {
			t.Fatalf("expected in-use error, got %v", p.logLines())
		}
		if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
			t.Fatalf("locked dir modified: entries=%v err=%v", entries, err)
		}
	})

	t.Run("two_empty_servers_one_destination", func(t *testing.T) {
		srv := s3fake.New(s3fake.Options{Bucket: "m51-race", ConditionalMode: s3fake.Conditional412})
		defer srv.Close()
		var puts atomic.Int32
		bothAtPut := make(chan struct{})
		srv.SetFault(func(r *http.Request) s3fake.FaultAction {
			if r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/p/log/00000000000000000001") {
				if puts.Add(1) == 2 {
					close(bothAtPut)
				}
				<-bothAtPut
			}
			return s3fake.FaultAction{}
		})
		dir1, dir2 := t.TempDir(), t.TempDir()
		p1 := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", dir1, "--backup-url", "s3://m51-race/p"}, s3Env(srv, false))
		p2 := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", dir2, "--backup-url", "s3://m51-race/p"}, s3Env(srv, false))
		done := func(lines []outputLine) bool {
			return hasEvent(lines, "server_started") || hasEvent(lines, "startup_failed")
		}
		lines1, ok1 := p1.awaitLines(done)
		lines2, ok2 := p2.awaitLines(done)
		if !ok1 || !ok2 {
			t.Fatalf("servers did not finish startup: ok1=%v lines1=%v ok2=%v lines2=%v", ok1, lines1, ok2, lines2)
		}
		var winner *process
		var loserDir string
		switch {
		case hasEvent(lines1, "server_started") && hasEvent(lines2, "startup_failed"):
			winner, loserDir = p1, dir2
			if code := p2.wait(t); code != 3 {
				t.Fatalf("loser p2 exit = %d, want 3 (logs=%v)", code, p2.logLines())
			}
		case hasEvent(lines2, "server_started") && hasEvent(lines1, "startup_failed"):
			winner, loserDir = p2, dir1
			if code := p1.wait(t); code != 3 {
				t.Fatalf("loser p1 exit = %d, want 3 (logs=%v)", code, p1.logLines())
			}
		default:
			t.Fatalf("want exactly one winner and one refusal: p1=%v p2=%v", lines1, lines2)
		}
		if entries, err := os.ReadDir(loserDir); err != nil || len(entries) != 0 {
			t.Fatalf("loser data dir not empty: entries=%v err=%v", entries, err)
		}
		s := awaitServer(t, winner)
		if code := s.stop(t); code != 0 {
			t.Fatalf("winner stop = %d, want 0", code)
		}
	})

	t.Run("lost_log1_answer_resumes_same_identity", func(t *testing.T) {
		srv := s3fake.New(s3fake.Options{Bucket: "m51-lost", ConditionalMode: s3fake.Conditional412})
		defer srv.Close()
		var dropAfterPut atomic.Bool
		var putOnce atomic.Bool
		srv.SetFault(func(r *http.Request) s3fake.FaultAction {
			if r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/p/log/00000000000000000001") && putOnce.CompareAndSwap(false, true) {
				dropAfterPut.Store(true)
				return s3fake.FaultAction{}
			}
			if dropAfterPut.Load() && r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/p/log/00000000000000000001") {
				return s3fake.FaultAction{Status: http.StatusServiceUnavailable, Code: "SlowDown", Message: "down"}
			}
			return s3fake.FaultAction{}
		})
		dir := t.TempDir()
		p1 := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", dir, "--backup-url", "s3://m51-lost/p"}, s3Env(srv, false))
		if code := p1.wait(t); code != 3 {
			t.Fatalf("first start exit = %d, want 3 (logs=%v)", code, p1.logLines())
		}
		entries, err := os.ReadDir(dir)
		if err != nil || len(entries) != 1 || entries[0].Name() != "backup-state" {
			t.Fatalf("entries after lost log/1 answer = %v (err=%v), want only backup-state", entries, err)
		}
		firstRaw, ok := srv.RawObject("p/log/00000000000000000001")
		if !ok {
			t.Fatal("log/1 missing from s3fake")
		}
		srv.SetFault(nil)
		s2, _ := startBackupServer(t, dir, "s3://m51-lost/p", nil, s3Env(srv, false), false)
		waitBackupReady(t, newClient(t, s2, entryGRPC))
		if code := s2.stop(t); code != 0 {
			t.Fatalf("resumed server stop = %d, want 0", code)
		}
		afterRaw, ok := srv.RawObject("p/log/00000000000000000001")
		if !ok || !bytes.Equal(firstRaw, afterRaw) {
			t.Fatalf("log/1 changed on resume")
		}
	})

	t.Run("existing_db_still_starts_when_unreachable", func(t *testing.T) {
		dir := t.TempDir()
		initS := awaitServer(t, startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", dir}, nil))
		if code := initS.stop(t); code != 0 {
			t.Fatalf("init stop = %d, want 0", code)
		}
		srv := s3fake.New(s3fake.Options{Bucket: "m51-existing", ConditionalMode: s3fake.Conditional412})
		defer srv.Close()
		srv.SetFault(func(*http.Request) s3fake.FaultAction {
			return s3fake.FaultAction{Status: http.StatusServiceUnavailable, Code: "SlowDown", Message: "down"}
		})
		s, _ := startBackupServer(t, dir, "s3://m51-existing/p", nil, s3Env(srv, false), false)
		eventually(t, "backup_failing logged for existing DB", func() bool {
			return hasEvent(s.p.logLines(), "backup_failing")
		})
		if code := s.stop(t); code != 0 {
			t.Fatalf("existing DB stop = %d, want 0", code)
		}
	})
}
