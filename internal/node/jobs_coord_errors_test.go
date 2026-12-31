package node

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/node/internal/jobrunner"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

func commitMetaKV(t *testing.T, n *Node, mut logentry.Mutation) {
	t.Helper()
	adj, err := n.meta.leading()
	if err != nil {
		t.Fatal(err)
	}
	lsn, err := n.meta.machine.Views().Applied()
	if err != nil {
		t.Fatal(err)
	}
	ans, err := adj.Commit(t.Context(), commitrequest.Request{
		Snapshot:           lsn,
		BaseCatalogVersion: ids.CatalogVersion(n.meta.machine.CatalogVersion()),
		Mutations:          []logentry.Mutation{mut},
		DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
	})
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("commitMetaKV = (%+v, %v), want Committed", ans, err)
	}
	adj.Release(ans.Ticket)
	if err := n.waitShardAppliedLSN(t.Context(), n.meta, ans.LSN); err != nil {
		t.Fatal(err)
	}
}

func TestUnreadableRecordAndUntypedJobDefectHaltWithBugDetected(t *testing.T) {
	t.Run("unreadable_0x06_wins_over_timeout_and_internal_cause", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "data")
		h, logBuf, codes := testHalter()
		n, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
		if err != nil {
			t.Fatal(err)
		}
		p, err := n.Lead(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = n.Close(context.Background(), false) }()
		pauseBackgroundTasks(n.o.Executor)

		jid, err := ids.ParseJobID("01950000-0000-7000-8000-000000000099")
		if err != nil {
			t.Fatal(err)
		}
		commitMetaKV(t, n, logentry.TablePut{Key: keyspace.JobKey(jid), Value: []byte{0xff, 0x01}})

		coord := queryprocessor.NewJobCoordinator(p)
		_, listErr := coord.ListActiveMetaDDLJobs(t.Context())
		var ue *queryprocessor.UnreadableJobStateError
		if !errors.As(listErr, &ue) {
			t.Fatalf("ListActiveMetaDDLJobs = %T (%v), want *UnreadableJobStateError", listErr, listErr)
		}
		// Feed errors.Join(timeout, unreadable) in both orders and nested wrappers through jobrunner
		// and verify halt logs the unreadable record rather than timeout or generic "internal error".
		for _, tc := range []struct {
			name string
			err  error
		}{
			{"timeout_then_unreadable", errors.Join(context.DeadlineExceeded, listErr)},
			{"unreadable_then_timeout", errors.Join(listErr, context.DeadlineExceeded)},
			{"wrapped_timeout_then_unreadable", fmt.Errorf("outer: %w", errors.Join(fmt.Errorf("t: %w", context.DeadlineExceeded), fmt.Errorf("u: %w", listErr)))},
			{"wrapped_unreadable_then_timeout", fmt.Errorf("outer: %w", errors.Join(fmt.Errorf("u: %w", listErr), fmt.Errorf("t: %w", context.DeadlineExceeded)))},
		} {
			t.Run(tc.name, func(t *testing.T) {
				hh, hb, hc := testHalter()
				var called bool
				cfg := jobRunnerConfig(n, p)
				cfg.ListActiveMetaDDLJobs = func(context.Context) ([]queryprocessor.MetaDDLJob, error) {
					called = true
					return nil, tc.err
				}
				cfg.ReadShardJobSnapshotChunk = func(_ context.Context, sid ids.ShardID, _ opt.Val[queryprocessor.JobScanCursor], _ int) (queryprocessor.JobShardSnapshotChunk, error) {
					return queryprocessor.JobShardSnapshotChunk{Counts: queryprocessor.JobShardCounts{ShardID: sid}}, nil
				}
				ex := backgroundtest.New(t, clock.Real{})
				r := jobrunner.New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { _ = hh.Stop(context.Background(), err) })
				r.Start(cfg)
				ex.RunUntilQuiet()
				_ = r.Close()

				if !called {
					t.Fatal("ListActiveMetaDDLJobs was not called")
				}
				if len(*hc) != 1 || (*hc)[0] != 1 {
					t.Fatalf("halt codes = %v, want [1]", *hc)
				}
				line := hb.String()
				for _, want := range []string{`"event":"bug_detected"`, jid.String(), "job"} {
					if !strings.Contains(line, want) {
						t.Fatalf("stop line %q missing %q", line, want)
					}
				}
				if strings.Contains(line, "deadline exceeded") {
					t.Fatalf("stop line %q logged timeout instead of unreadable record", line)
				}
			})
		}
		// Feed errors.Join(diskerr.Defect, unreadable) in both orders, wrapped, and nested
		// and verify sevUnreadable wins over diskerr.ErrDefect.
		diskDefect := diskerr.Defect(errors.New("the step changed a read (SE-3)"))
		for _, tc := range []struct {
			name string
			err  error
		}{
			{"defect_then_unreadable", errors.Join(diskDefect, listErr)},
			{"unreadable_then_defect", errors.Join(listErr, diskDefect)},
			{"wrapped_defect_then_unreadable", fmt.Errorf("outer: %w", errors.Join(fmt.Errorf("d: %w", diskDefect), fmt.Errorf("u: %w", listErr)))},
			{"wrapped_unreadable_then_defect", fmt.Errorf("outer: %w", errors.Join(fmt.Errorf("u: %w", listErr), fmt.Errorf("d: %w", diskDefect)))},
			{"defect_wrapping_unreadable", diskerr.Defect(listErr)},
		} {
			t.Run(tc.name, func(t *testing.T) {
				hh, hb, hc := testHalter()
				var called bool
				cfg := jobRunnerConfig(n, p)
				cfg.ListActiveMetaDDLJobs = func(context.Context) ([]queryprocessor.MetaDDLJob, error) {
					called = true
					return nil, tc.err
				}
				cfg.ReadShardJobSnapshotChunk = func(_ context.Context, sid ids.ShardID, _ opt.Val[queryprocessor.JobScanCursor], _ int) (queryprocessor.JobShardSnapshotChunk, error) {
					return queryprocessor.JobShardSnapshotChunk{Counts: queryprocessor.JobShardCounts{ShardID: sid}}, nil
				}
				ex := backgroundtest.New(t, clock.Real{})
				r := jobrunner.New(ex, []ids.ShardID{shardmap.GlobalID}, func(err error) { _ = hh.Stop(context.Background(), err) })
				r.Start(cfg)
				ex.RunUntilQuiet()
				_ = r.Close()

				if !called {
					t.Fatal("ListActiveMetaDDLJobs was not called")
				}
				if len(*hc) != 1 || (*hc)[0] != 1 {
					t.Fatalf("halt codes = %v, want [1]", *hc)
				}
				line := hb.String()
				for _, want := range []string{`"event":"bug_detected"`, jid.String(), "job"} {
					if !strings.Contains(line, want) {
						t.Fatalf("stop line %q missing %q", line, want)
					}
				}
				if strings.Contains(line, "SE-3") {
					t.Fatalf("stop line %q logged diskerr.Defect instead of unreadable record", line)
				}
			})
		}
		if len(*codes) != 0 {
			t.Fatalf("node halted unexpectedly: codes=%v log=%s", *codes, logBuf.String())
		}
	})

	t.Run("untyped_error_outside_chunk_logs_job_id_without_raw_value", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "data")
		h, logBuf, codes := testHalter()
		n, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
		if err != nil {
			t.Fatal(err)
		}
		p, err := n.Lead(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = n.Close(context.Background(), false) }()
		pauseBackgroundTasks(n.o.Executor)

		mustRun(t, p, tenant.Key{}, "CREATE TABLE ut_t (id INT64, k INT64, PRIMARY KEY (id))")
		sj, _, err := p.StartJob(t.Context(), queryprocessor.StartJobRequest{
			SQL: "START JOB ALTER TABLE ut_t ADD INDEX (k)",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		jid, err := ids.ParseJobID(sj.JobID)
		if err != nil {
			t.Fatal(err)
		}

		cfg := jobRunnerConfig(n, p)
		cfg.PromoteDDLJob = func(context.Context, ids.JobID, ids.ObjectID, catalog.SchemaStage) (queryprocessor.StageTransitionResult, error) {
			return queryprocessor.StageTransitionResult{}, errors.New("secret row value xyz")
		}
		ex := backgroundtest.New(t, clock.Real{})
		r := jobrunner.New(ex, []ids.ShardID{shardmap.GlobalID}, n.stopOnFailure)
		r.Start(cfg)
		ex.RunUntilQuiet()
		_ = r.Close()

		if len(*codes) != 1 || (*codes)[0] != 1 {
			t.Fatalf("halt codes = %v, want [1]", *codes)
		}
		line := logBuf.String()
		if !strings.Contains(line, `"event":"bug_detected"`) || !strings.Contains(line, jid.String()) {
			t.Fatalf("stop line %q missing bug_detected or job ID %s", line, jid)
		}
		if strings.Contains(line, "secret row value") {
			t.Fatalf("stop line %q leaked raw untyped error text", line)
		}
	})

	t.Run("internal_error_inside_dml_chunk_fails_job_without_halt", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "data")
		h, logBuf, codes := testHalter()
		n, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
		if err != nil {
			t.Fatal(err)
		}
		p, err := n.Lead(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = n.Close(context.Background(), false) }()
		pauseBackgroundTasks(n.o.Executor)

		mustRun(t, p, tenant.Key{}, "CREATE TABLE dml_int (id INT64, v INT64, PRIMARY KEY (id))")
		mustRun(t, p, tenant.Key{}, "INSERT INTO dml_int (id, v) VALUES (1, 1)")
		sj, _, err := p.StartJob(t.Context(), queryprocessor.StartJobRequest{
			SQL: "START JOB UPDATE dml_int SET v = 2",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		jid, err := ids.ParseJobID(sj.JobID)
		if err != nil {
			t.Fatal(err)
		}
		coord := queryprocessor.NewJobCoordinator(p)
		tasks, err := coord.ListShardActiveDMLJobs(t.Context(), shardmap.GlobalID)
		if err != nil || len(tasks) != 1 {
			t.Fatalf("tasks = (%v, %v), want 1", tasks, err)
		}
		var sawTask bool
		cfg := jobRunnerConfig(n, p)
		cfg.ExecuteDMLChunk = func(context.Context, ids.ShardID, queryprocessor.ActiveDMLTask, int) (queryprocessor.DMLChunkOutcome, error) {
			sawTask = true
			return queryprocessor.DMLChunkFailed{Reason: reasons.Internal}, nil
		}
		ex := backgroundtest.New(t, clock.Real{})
		r := jobrunner.New(ex, []ids.ShardID{shardmap.GlobalID}, n.stopOnFailure)
		r.Start(cfg)
		ex.RunUntilQuiet()
		_ = r.Close()

		if !sawTask {
			t.Fatalf("ExecuteDMLChunk was not invoked for job %s", jid)
		}
		if len(*codes) != 0 {
			t.Fatalf("unexpected halt on chunk INTERNAL: codes=%v log=%s", *codes, logBuf.String())
		}
	})
}

func TestCorruptJobRecordHaltsNormalBootAndQuiesceRecovers(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	jid, err := ids.ParseJobID("01950000-0000-7000-8000-000000000077")
	if err != nil {
		t.Fatal(err)
	}

	// Step 1: initialize data dir with a table and a corrupt 0x06 job record.
	h1, _, codes1 := testHalter()
	n1, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h1.Stop}))
	if err != nil {
		t.Fatal(err)
	}
	p1, err := n1.Lead(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	n1Closed := false
	defer func() {
		if !n1Closed {
			_ = n1.Close(context.Background(), false)
		}
	}()
	pauseBackgroundTasks(n1.o.Executor)
	mustRun(t, p1, tenant.Key{}, "CREATE TABLE rec_t (id INT64, v STRING, PRIMARY KEY (id))")
	mustRun(t, p1, tenant.Key{}, "INSERT INTO rec_t (id, v) VALUES (1, 'before')")
	commitMetaKV(t, n1, logentry.TablePut{Key: keyspace.JobKey(jid), Value: []byte{0xff, 0x01}})
	n1Closed = true
	if err := n1.Close(context.Background(), true); err != nil {
		t.Fatal(err)
	}
	if len(*codes1) != 0 {
		t.Fatalf("setup node halted: %v", *codes1)
	}

	// Step 2: build the real osmia binary and confirm normal boot halts with bug_detected naming jid.
	bin := filepath.Join(t.TempDir(), "osmia")
	build := exec.CommandContext(t.Context(), "go", "build", "-o", bin, "github.com/osmiadb/osmia/cmd/osmia")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build osmia: %v\n%s", err, out)
	}
	normal, err := procrunner.Start(t.Context(), procrunner.Command{
		Path: bin,
		Args: []string{"--data-dir", dir, "--listen", "127.0.0.1:0"},
	}, func(line []byte) string { return string(line) })
	if err != nil {
		t.Fatalf("start normal osmia: %v", err)
	}
	lines, outcome := normal.Await(15*time.Second, func(lines []string) bool {
		for _, line := range lines {
			if strings.Contains(line, `"event":"bug_detected"`) {
				return true
			}
		}
		return false
	})
	if outcome != procrunner.Done {
		_, _ = normal.Stop(2 * time.Second)
		t.Fatalf("normal boot did not halt with bug_detected (outcome=%v); stdout:\n%s\nstderr:\n%s",
			outcome, strings.Join(lines, "\n"), strings.Join(normal.Lines(procrunner.Stderr), "\n"))
	}
	exit, werr := normal.Wait()
	if werr != nil || exit.Code() != 1 {
		t.Fatalf("normal boot exit = (%s, %v), want code 1; stdout:\n%s\nstderr:\n%s",
			exit, werr, strings.Join(normal.Lines(procrunner.Stdout), "\n"), strings.Join(normal.Lines(procrunner.Stderr), "\n"))
	}
	normalOut := strings.Join(normal.Lines(procrunner.Stdout), "\n")
	if !strings.Contains(normalOut, jid.String()) {
		t.Fatalf("normal boot stop output missing job ID %s:\n%s", jid, normalOut)
	}

	// Step 3: restart the exact same data directory with osmia --quiesce; verify clean boot and normal reads/writes.
	quiesced, err := procrunner.Start(t.Context(), procrunner.Command{
		Path: bin,
		Args: []string{"--data-dir", dir, "--listen", "127.0.0.1:0", "--quiesce"},
	}, func(line []byte) string { return string(line) })
	if err != nil {
		t.Fatalf("start quiesced osmia: %v", err)
	}
	defer func() {
		if qexit, qerr := quiesced.Stop(10 * time.Second); qerr != nil || qexit.Code() != 0 {
			t.Errorf("quiesced osmia exit = (%s, %v), want code 0; stdout:\n%s\nstderr:\n%s",
				qexit, qerr, strings.Join(quiesced.Lines(procrunner.Stdout), "\n"), strings.Join(quiesced.Lines(procrunner.Stderr), "\n"))
		}
	}()
	addr := waitServerStartedAddr(t, quiesced)
	httpPostJSON(t, "http://"+addr+"/osmia.v1.DatabaseService/ExecuteTx", map[string]any{
		"steps": []map[string]any{{"sql": "INSERT INTO rec_t (id, v) VALUES (2, 'after')"}},
	})
	resp := httpConnectStreamJSON(t, "http://"+addr+"/osmia.v1.DatabaseService/Query", map[string]any{
		"sql": "SELECT count(*) FROM rec_t",
	})
	if !strings.Contains(resp, `"2"`) && !strings.Contains(resp, `:2`) {
		t.Fatalf("query response after --quiesce write = %s, want count 2", resp)
	}
}

func waitServerStartedAddr(t *testing.T, p *procrunner.Process[string]) string {
	t.Helper()
	var addr string
	lines, outcome := p.Await(15*time.Second, func(lines []string) bool {
		for _, line := range lines {
			if !strings.Contains(line, `"event":"server_started"`) {
				continue
			}
			var rec struct {
				Address string `json:"address"`
			}
			if err := json.Unmarshal([]byte(line), &rec); err == nil && rec.Address != "" {
				addr = rec.Address
				return true
			}
		}
		return false
	})
	if outcome != procrunner.Done {
		t.Fatalf("osmia did not emit server_started (outcome=%v); stdout:\n%s\nstderr:\n%s",
			outcome, strings.Join(lines, "\n"), strings.Join(p.Lines(procrunner.Stderr), "\n"))
	}
	return addr
}

func httpConnectStreamJSON(t *testing.T, url string, payload any) string {
	t.Helper()
	data, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	var env bytes.Buffer
	env.WriteByte(0)
	var lenBuf [4]byte
	binary.BigEndian.PutUint32(lenBuf[:], uint32(len(data)))
	env.Write(lenBuf[:])
	env.Write(data)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, &env)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/connect+json")
	req.Header.Set("Connect-Protocol-Version", "1")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST %s status %d: %s", url, resp.StatusCode, string(body))
	}
	var out strings.Builder
	for off := 0; off < len(body); {
		if off+5 > len(body) {
			t.Fatalf("truncated connect stream frame at %d/%d", off, len(body))
		}
		flags := body[off]
		n := int(binary.BigEndian.Uint32(body[off+1 : off+5]))
		off += 5
		if off+n > len(body) {
			t.Fatalf("truncated connect stream payload at %d+%d/%d", off, n, len(body))
		}
		frame := string(body[off : off+n])
		off += n
		if flags&0x02 != 0 && strings.Contains(frame, `"error"`) {
			t.Fatalf("POST %s end-stream error: %s", url, frame)
		}
		out.WriteString(frame)
	}
	return out.String()
}

func httpPostJSON(t *testing.T, url string, payload any) string {
	t.Helper()
	data, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST %s status %d: %s", url, resp.StatusCode, string(body))
	}
	return string(body)
}

func TestSimClusterJobProgressesAcrossDataShardLeadershipChange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newSimCluster(t, 55, 3, 3)
		defer c.close()
		p1 := c.lead(1)
		ta, tb, shardA, _ := distinctShardTenants(t, p1)
		c.createTables(p1, ta)
		c.mustExec(p1, tb, "INSERT INTO kv (id, v) VALUES (1, 100), (2, 200)")

		// Start a DDL index backfill and a cross-tenant DML UPDATE job.
		ctx, cancel := c.within(time.Minute)
		sjDDL, _, err := p1.StartJob(ctx, queryprocessor.StartJobRequest{
			SQL: "START JOB ALTER TABLE kv ADD INDEX (v)",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		cancel()
		if err != nil {
			t.Fatalf("StartJob DDL: %v", err)
		}
		ddlID, err := ids.ParseJobID(sjDDL.JobID)
		if err != nil {
			t.Fatal(err)
		}

		// Isolate node 1's Data Shard only? Cluster.Isolate isolates node 1 across all groups,
		// so transfer ONLY shardA's leadership to node 2 while Meta remains led by node 1.
		gA := c.groupOf(shardA)
		if err := gA.Transfer(2); err != nil {
			t.Fatalf("Transfer(%s -> 2): %v", shardA, err)
		}
		ctxWait, cancelWait := c.within(time.Minute)
		if err := c.sim.WaitUntil(ctxWait, func() bool {
			cur, ok := gA.ReadyLeader()
			return ok && cur == 2 && c.nodes[1].n.byID[ids.ShardID(shardA)].currentAdj() == nil
		}); err != nil {
			cancelWait()
			t.Fatalf("wait for node 2 leading %s: %v", shardA, err)
		}
		cancelWait()

		// Return shardA leadership back to node 1 so Meta + Data converge with zero client traffic.
		if err := gA.Transfer(1); err != nil {
			t.Fatalf("Transfer(%s -> 1): %v", shardA, err)
		}
		ctxBack, cancelBack := c.within(time.Minute)
		if err := c.sim.WaitUntil(ctxBack, func() bool {
			cur, ok := gA.ReadyLeader()
			return ok && cur == 1 && c.nodes[1].n.byID[ids.ShardID(shardA)].currentAdj() != nil
		}); err != nil {
			cancelBack()
			t.Fatalf("wait for node 1 leading %s again: %v", shardA, err)
		}
		cancelBack()
		ctxDDL, cancelDDL := c.within(2 * time.Minute)
		defer cancelDDL()
		if err := c.sim.WaitUntil(ctxDDL, func() bool {
			return jobStateInSystemJobs(ctxDDL, p1, ddlID) == jobfmt.JobStateSucceeded.String()
		}); err != nil {
			t.Fatalf("DDL job did not reach SUCCEEDED after Data Shard failover: %v", err)
		}

		// Now run a cross-tenant DML job across another Data Shard leader transfer and recovery.
		ctxX, cancelX := c.within(time.Minute)
		sjX, _, err := p1.StartJob(ctxX, queryprocessor.StartJobRequest{
			SQL: "START JOB CROSS TENANT UPDATE kv SET v = v + 1",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		cancelX()
		if err != nil {
			t.Fatalf("StartJob cross-tenant DML: %v", err)
		}
		xID, err := ids.ParseJobID(sjX.JobID)
		if err != nil {
			t.Fatal(err)
		}
		if err := gA.Transfer(2); err != nil {
			t.Fatalf("Transfer(%s -> 2) for DML: %v", shardA, err)
		}
		ctxWait2, cancelWait2 := c.within(time.Minute)
		if err := c.sim.WaitUntil(ctxWait2, func() bool {
			cur, ok := gA.ReadyLeader()
			return ok && cur == 2 && c.nodes[1].n.byID[ids.ShardID(shardA)].currentAdj() == nil
		}); err != nil {
			cancelWait2()
			t.Fatalf("wait for node 2 leading %s (DML): %v", shardA, err)
		}
		cancelWait2()
		if err := gA.Transfer(1); err != nil {
			t.Fatalf("Transfer(%s -> 1) for DML: %v", shardA, err)
		}
		ctxBack2, cancelBack2 := c.within(time.Minute)
		if err := c.sim.WaitUntil(ctxBack2, func() bool {
			cur, ok := gA.ReadyLeader()
			return ok && cur == 1 && c.nodes[1].n.byID[ids.ShardID(shardA)].currentAdj() != nil
		}); err != nil {
			cancelBack2()
			t.Fatalf("wait for node 1 leading %s again (DML): %v", shardA, err)
		}
		cancelBack2()
		ctxDML, cancelDML := c.within(2 * time.Minute)
		defer cancelDML()
		if err := c.sim.WaitUntil(ctxDML, func() bool {
			return jobStateInSystemJobs(ctxDML, p1, xID) == jobfmt.JobStateSucceeded.String()
		}); err != nil {
			t.Fatalf("cross-tenant DML job did not reach SUCCEEDED after Data Shard failover: %v", err)
		}
	})
}

func jobStateInSystemJobs(ctx context.Context, p *queryprocessor.Processor, jid ids.JobID) string {
	var rows collectRows
	if err := p.Query(ctx, tenant.Key{}, "SELECT state FROM system.jobs WHERE id = '"+jid.String()+"'", nil, &rows); err != nil {
		return ""
	}
	if len(rows.rows) != 1 {
		return ""
	}
	return rows.rows[0][0].AsString()
}

func TestNodeProcessorDMLConflictFairness(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		v := clock.NewVirtual(clock.Real{})
		dir := filepath.Join(t.TempDir(), "data")
		n, p := openRefNode(t, dir, 0)
		defer func() { _ = n.Close(context.Background(), false) }()
		pauseBackgroundTasks(n.o.Executor)

		mustRun(t, p, tenant.Key{},
			"CREATE TABLE uf_bad (id INT64, v INT64, PRIMARY KEY (id))",
			"CREATE TABLE uf_good (id INT64, v INT64, PRIMARY KEY (id))",
			"INSERT INTO uf_bad (id, v) VALUES (1, 10)",
			"INSERT INTO uf_good (id, v) VALUES (1, 20)",
		)
		sjBad, _, err := p.StartJob(t.Context(), queryprocessor.StartJobRequest{
			SQL: "START JOB UPDATE uf_bad SET v = 11",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		sjGood, _, err := p.StartJob(t.Context(), queryprocessor.StartJobRequest{
			SQL: "START JOB UPDATE uf_good SET v = 22",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		badID, err := ids.ParseJobID(sjBad.JobID)
		if err != nil {
			t.Fatal(err)
		}
		goodID, err := ids.ParseJobID(sjGood.JobID)
		if err != nil {
			t.Fatal(err)
		}

		// Force a DMLChunkConflict for badID while letting goodID execute against the real Processor.
		var mu sync.Mutex
		var order []ids.JobID
		cfg := jobRunnerConfig(n, p)
		origExec := cfg.ExecuteDMLChunk
		cfg.ExecuteDMLChunk = func(ctx context.Context, sid ids.ShardID, task queryprocessor.ActiveDMLTask, maxRows int) (queryprocessor.DMLChunkOutcome, error) {
			mu.Lock()
			order = append(order, task.JobID)
			mu.Unlock()
			if task.JobID == badID {
				return queryprocessor.DMLChunkConflict{}, nil
			}
			return origExec(ctx, sid, task, maxRows)
		}
		ex := backgroundtest.New(t, v)
		r := jobrunner.New(ex, []ids.ShardID{shardmap.GlobalID}, n.stopOnFailure)
		r.Start(cfg)
		backgroundtest.RunFor(t, ex, v, 50*time.Millisecond)
		_ = r.Close()

		mu.Lock()
		gotOrder := append([]ids.JobID(nil), order...)
		mu.Unlock()
		if len(gotOrder) < 2 || gotOrder[0] != badID || gotOrder[1] != goodID {
			t.Fatalf("execution order = %v, want badID (%s) then goodID (%s) without starvation", gotOrder, badID, goodID)
		}
		var rows collectRows
		if err := p.Query(t.Context(), tenant.Key{}, "SELECT v FROM uf_good WHERE id = 1", nil, &rows); err != nil {
			t.Fatal(err)
		}
		if len(rows.rows) != 1 || rows.rows[0][0].AsInt64() != 22 {
			t.Fatalf("uf_good row = %v, want [[22]]", rows.rows)
		}
	})
}

func TestLeaderTermChangeResetsJobBackoff(t *testing.T) {
	setup := func(t *testing.T) (*Node, *clock.Virtual, *atomic.Bool, *atomic.Int64) {
		t.Helper()
		v := clock.NewVirtual(clock.Real{})
		dir := filepath.Join(t.TempDir(), "data")
		hh, _, codes := testHalter()
		ex := backgroundtest.New(t, v)
		n, err := Open(Options{FS: vfs.OS{}, Dir: dir, Clock: v, Executor: ex, Stop: hh.Stop})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() {
			if len(*codes) != 0 {
				t.Errorf("unexpected halt codes: %v", *codes)
			}
		})
		p, err := n.Lead(t.Context())
		if err != nil {
			_ = n.Close(context.Background(), false)
			t.Fatalf("Lead: %v", err)
		}
		synctest.Wait()
		if err := n.jobs.Close(); err != nil {
			t.Fatal(err)
		}
		var failList atomic.Bool
		failList.Store(true)
		var listCalls atomic.Int64
		cfg := jobRunnerConfig(n, p)
		cfg.ListShardPendingDDL = func(ctx context.Context, sid ids.ShardID) ([]queryprocessor.PendingDDLTask, error) {
			listCalls.Add(1)
			if sid == shardmap.GlobalID && failList.Load() {
				return nil, queryprocessorErrorBusy()
			}
			return nil, nil
		}
		n.jobs = newJobRunnerShell(n)
		n.jobs.Start(cfg)
		// Drive exponential backoff up past 10s (100ms, 200ms, 400ms, 800ms, 1.6s, 3.2s, 6.4s, 12.8s).
		backgroundtest.RunFor(t, ex, v, 20*time.Second)
		failList.Store(false)
		before := listCalls.Load()
		n.jobs.WakeShard(shardmap.GlobalID, false)
		backgroundtest.RunFor(t, ex, v, 100*time.Millisecond)
		if got := listCalls.Load(); got != before {
			t.Fatalf("backoff was not armed before term change: calls before=%d after 100ms=%d", before, got)
		}
		return n, v, &failList, &listCalls
	}

	t.Run("endTerm_resets_backoff", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			n, v, _, listCalls := setup(t)
			defer func() { _ = n.Close(context.Background(), false) }()
			before := listCalls.Load()
			saved := n.global.state.Load()
			n.endTerm(n.global)
			// Restore state directly so only endTerm's ResetTerm is exercised.
			n.global.state.Store(saved)
			n.jobs.WakeShard(shardmap.GlobalID, false)
			backgroundtest.RunFor(t, n.o.Executor, v, 100*time.Millisecond)
			if listCalls.Load() == before {
				t.Fatalf("endTerm did not call n.jobs.ResetTerm: ListShardPendingDDL stayed blocked at %d", before)
			}
		})
	})

	t.Run("startTerm_resets_backoff", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			n, v, _, listCalls := setup(t)
			defer func() { _ = n.Close(context.Background(), false) }()
			before := listCalls.Load()
			st, _ := n.global.log.LeaderState()
			// Clear state directly so only startTerm's ResetTerm is exercised.
			n.global.state.Store(nil)
			if err := n.startTerm(n.global, st); err != nil {
				t.Fatal(err)
			}
			n.jobs.WakeShard(shardmap.GlobalID, false)
			backgroundtest.RunFor(t, n.o.Executor, v, 100*time.Millisecond)
			if listCalls.Load() == before {
				t.Fatalf("startTerm did not call n.jobs.ResetTerm: ListShardPendingDDL stayed blocked at %d", before)
			}
		})
	})
}

func queryprocessorErrorBusy() error {
	return dberr.New(reasons.ServerBusy, "transient busy")
}
