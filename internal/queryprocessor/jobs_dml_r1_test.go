package queryprocessor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/joblease"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type recordingLeaseMeta struct {
	mu          sync.Mutex
	nextEpoch   ids.LeaseEpoch
	acquired    []ids.ObjectID
	released    []ids.ObjectID
	releaseErr  error
	syncErr     error
	syncCalls   int
	lastActive  map[ids.ObjectID]ids.LeaseEpoch
	lastProtect []ids.ObjectID
}

func (m *recordingLeaseMeta) Acquire(_ context.Context, tableID ids.ObjectID, _ ids.ShardID) (ids.LeaseEpoch, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nextEpoch++
	m.acquired = append(m.acquired, tableID)
	return m.nextEpoch, nil
}

func (m *recordingLeaseMeta) Release(_ context.Context, tableID ids.ObjectID, _ ids.ShardID, _ ids.LeaseEpoch) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.releaseErr != nil {
		return m.releaseErr
	}
	m.released = append(m.released, tableID)
	return nil
}

func (m *recordingLeaseMeta) ReadBound(context.Context) (ids.LeaseEpoch, error) {
	return 100, nil
}

func (m *recordingLeaseMeta) Sync(_ context.Context, _ ids.ShardID, _ ids.LeaseEpoch, active map[ids.ObjectID]ids.LeaseEpoch, protected []ids.ObjectID, _ joblease.SyncMode) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.syncCalls++
	if m.syncErr != nil {
		return m.syncErr
	}
	m.lastActive = maps.Clone(active)
	m.lastProtect = slices.Clone(protected)
	return nil
}

func attachRecordingLeaseTracker(l *Processor) *recordingLeaseMeta {
	meta := &recordingLeaseMeta{}
	l.leases = joblease.NewTracker(shardmap.GlobalID, true, meta, openLeaseView(l), nil)
	return meta
}

func querySingleInt64s(t *testing.T, l *Processor, sql string) []int64 {
	t.Helper()
	rows := &queryRows{}
	if err := l.Query(t.Context(), tenant.Key{}, sql, nil, rows); err != nil {
		t.Fatalf("query %q: %v", sql, err)
	}
	out := make([]int64, len(rows.Rows))
	for i, r := range rows.Rows {
		out[i] = r[0].AsInt64()
	}
	return out
}

func TestDMLJobRenameSwapTargetAndSubqueryFailWithoutCorruption(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	batch(t, l,
		step("CREATE TABLE g (id INT64, v INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE ref (id INT64, flag INT64, PRIMARY KEY (id))"),
	)
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO g (id, v) VALUES (1, 10), (2, 20), (3, 30)"),
		step("INSERT INTO ref (id, flag) VALUES (1, 1), (2, 1), (3, 1)"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}

	// 1. Target table rename + recreate swap.
	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB DELETE FROM g",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jobID := parseJobIDTest(t, res.JobID)
	out1 := listAndRunOneDMLChunk(t, l, 1)
	if adv, ok := out1.(DMLChunkAdvanced); !ok || adv.Done || adv.ProcessedRows != 1 {
		t.Fatalf("chunk 1 = %#v, want Advanced{1, false}", out1)
	}
	batch(t, l,
		step("ALTER TABLE g RENAME TO g_old"),
		step("CREATE TABLE g (id INT64, v INT64, PRIMARY KEY (id))"),
	)
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO g (id, v) VALUES (1, 100), (2, 200), (5, 500)"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	out2 := listAndRunOneDMLChunk(t, l, 10)
	if df, ok := out2.(DMLChunkFailed); !ok || df.Reason != reasons.ObjectNotFound {
		t.Fatalf("chunk 2 after target rename+swap = %#v, want DMLChunkFailed{OBJECT_NOT_FOUND}", out2)
	}
	if got := querySingleInt64s(t, l, "SELECT id FROM g ORDER BY id"); len(got) != 3 || got[0] != 1 || got[1] != 2 || got[2] != 5 {
		t.Fatalf("new unrelated table g mutated: %v, want [1 2 5]", got)
	}
	if got := querySingleInt64s(t, l, "SELECT id FROM g_old ORDER BY id"); len(got) != 2 || got[0] != 2 || got[1] != 3 {
		t.Fatalf("original table g_old unexpected rows: %v, want [2 3]", got)
	}
	if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+jobID.String()+"'", nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatal(err)
	}

	// 2. Subquery table rename + recreate swap.
	res2, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB UPDATE g_old SET v = 99 WHERE id IN (SELECT id FROM ref WHERE flag = 1)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	job2ID := parseJobIDTest(t, res2.JobID)
	outS1 := listAndRunOneDMLChunk(t, l, 1)
	if adv, ok := outS1.(DMLChunkAdvanced); !ok || adv.Done || adv.ProcessedRows != 1 {
		t.Fatalf("subquery chunk 1 = %#v, want Advanced{1, false}", outS1)
	}
	batch(t, l,
		step("ALTER TABLE ref RENAME TO ref_old"),
		step("CREATE TABLE ref (id INT64, flag INT64, PRIMARY KEY (id))"),
	)
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO ref (id, flag) VALUES (3, 1)"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	outS2 := listAndRunOneDMLChunk(t, l, 10)
	if df, ok := outS2.(DMLChunkFailed); !ok || df.Reason != reasons.ObjectNotFound {
		t.Fatalf("chunk 2 after subquery rename+swap = %#v, want DMLChunkFailed{OBJECT_NOT_FOUND}", outS2)
	}
	if got := querySingleInt64s(t, l, "SELECT v FROM g_old ORDER BY id"); len(got) != 2 || got[0] != 99 || got[1] != 30 {
		t.Fatalf("g_old mutated using swapped subquery table ref: %v, want [99 30]", got)
	}
	if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+job2ID.String()+"'", nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatal(err)
	}

	// 3. LINK target retargeted via DROP LINK + ADD LINK to another table.
	batch(t, l,
		step("CREATE TABLE ref1 (id INT64, flag INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE ref2 (id INT64, flag INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE lg (id INT64, v INT64, PRIMARY KEY (id), LINK r (id) TO ref1)"),
	)
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO lg (id, v) VALUES (1, 10), (2, 20), (3, 30)"),
		step("INSERT INTO ref1 (id, flag) VALUES (1, 1), (2, 2), (3, 3)"),
		step("INSERT INTO ref2 (id, flag) VALUES (1, 77), (2, 88), (3, 99)"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	res3, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB UPDATE lg SET v = lg.r.flag",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	job3ID := parseJobIDTest(t, res3.JobID)
	outL1 := listAndRunOneDMLChunk(t, l, 1)
	if adv, ok := outL1.(DMLChunkAdvanced); !ok || adv.Done || adv.ProcessedRows != 1 {
		t.Fatalf("LINK chunk 1 = %#v, want Advanced{1, false}", outL1)
	}
	batch(t, l,
		step("ALTER TABLE lg DROP LINK r"),
		step("ALTER TABLE lg ADD LINK r (id) TO ref2"),
	)
	outL2 := listAndRunOneDMLChunk(t, l, 10)
	if df, ok := outL2.(DMLChunkFailed); !ok || df.Reason != reasons.ObjectNotFound {
		t.Fatalf("chunk 2 after LINK retarget = %#v, want DMLChunkFailed{OBJECT_NOT_FOUND}", outL2)
	}
	if got := querySingleInt64s(t, l, "SELECT v FROM lg ORDER BY id"); len(got) != 3 || got[1] != 20 || got[2] != 30 {
		t.Fatalf("lg rows 2..3 mutated using retargeted LINK: %v, want [*, 20, 30]", got)
	}
	if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+job3ID.String()+"'", nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatal(err)
	}
}

func TestDMLJobMidJobRevokeSelectAndDeletePrivileges(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	batch(t, l,
		step("CREATE TABLE target (id INT64, v STRING, PRIMARY KEY (id))"),
		step("CREATE TABLE secret (id INT64, s STRING, PRIMARY KEY (id))"),
		step("CREATE ROLE r_sub"),
		step("GRANT SELECT, UPDATE, DELETE, JOB ON TABLE target TO r_sub"),
		step("GRANT SELECT ON TABLE secret TO r_sub"),
	)
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO target (id, v) VALUES (1, 'a'), (2, 'b')"),
		step("INSERT INTO secret (id, s) VALUES (1, 'TOP1'), (2, 'TOP2')"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	tok := makeTokenJobCap(t, l, "r_sub", "t_sub", 21, tenant.Key{})

	// 1. REVOKE SELECT on subquery table fails chunk with PERMISSION_DENIED.
	res1, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB UPDATE target SET v = (SELECT s FROM secret WHERE secret.id = target.id)",
		Cap: tok,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	j1 := parseJobIDTest(t, res1.JobID)
	batch(t, l, step("REVOKE SELECT ON TABLE secret FROM r_sub"))
	if out := listAndRunOneDMLChunk(t, l, 10); out != (DMLChunkFailed{Reason: reasons.PermissionDenied}) {
		t.Fatalf("chunk after REVOKE SELECT on secret = %#v, want DMLChunkFailed{PERMISSION_DENIED}", out)
	}
	if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+j1.String()+"'", nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatal(err)
	}

	// 2. REVOKE SELECT on target table (read by WHERE) fails chunk with PERMISSION_DENIED.
	res2, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB UPDATE target SET v = 'changed' WHERE id = 1",
		Cap: tok,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	j2 := parseJobIDTest(t, res2.JobID)
	batch(t, l, step("REVOKE SELECT ON TABLE target FROM r_sub"))
	if out := listAndRunOneDMLChunk(t, l, 10); out != (DMLChunkFailed{Reason: reasons.PermissionDenied}) {
		t.Fatalf("chunk after REVOKE SELECT on target = %#v, want DMLChunkFailed{PERMISSION_DENIED}", out)
	}
	if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+j2.String()+"'", nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatal(err)
	}

	// 3. DELETE job requires PrivDelete specifically (UPDATE alone does not suffice).
	batch(t, l, step("GRANT SELECT ON TABLE target TO r_sub"))
	res3, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB DELETE FROM target WHERE id = 2",
		Cap: tok,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	j3 := parseJobIDTest(t, res3.JobID)
	batch(t, l, step("REVOKE DELETE ON TABLE target FROM r_sub"))
	if out := listAndRunOneDMLChunk(t, l, 10); out != (DMLChunkFailed{Reason: reasons.PermissionDenied}) {
		t.Fatalf("DELETE chunk after REVOKE DELETE (UPDATE still held) = %#v, want DMLChunkFailed{PERMISSION_DENIED}", out)
	}
	batch(t, l, step("GRANT DELETE ON TABLE target TO r_sub"), step("REVOKE UPDATE ON TABLE target FROM r_sub"))
	if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "RESUME JOB '"+j3.String()+"'", nil, tok); err != nil {
		t.Fatalf("RESUME DELETE job with DELETE but no UPDATE: %v", err)
	}
	if adv, ok := listAndRunOneDMLChunk(t, l, 10).(DMLChunkAdvanced); !ok || !adv.Done || adv.ProcessedRows != 1 {
		t.Fatalf("DELETE chunk with DELETE and no UPDATE did not succeed: %#v", adv)
	}
}

func TestSingleShardBoundJWTControlJobLifecycle(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	batch(t, l,
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE t (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		step("CREATE ROLE r_jwt"),
		step("GRANT SELECT, UPDATE, JOB ON TABLE t TO r_jwt"),
		step("CREATE TOKEN ISSUER idp FOR 'https://idp.example' SET jwks_url = 'https://idp.example/jwks', audience = 'osmia', roles = ARRAY['r_jwt'], tenant_type = 'tk_string', tenant_claim = 'tn'"),
	)
	tn, err := tkString(l, "t1")
	if err != nil {
		t.Fatal(err)
	}
	jwtCap := makeBoundJWTJobCap(t, l, "https://idp.example", "idp", "sub-1", tn)
	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		Tenant: tn,
		SQL:    "START JOB UPDATE t SET v = 1",
		Cap:    jwtCap,
	}, nil)
	if err != nil {
		t.Fatalf("bound JWT StartJob: %v", err)
	}
	jid := res.JobID
	if got, err := l.ControlJob(t.Context(), tn, fencetoken.Digest{}, "PAUSE JOB '"+jid+"'", nil, jwtCap); err != nil || got.State != "PAUSED" || !got.Changed {
		t.Fatalf("bound JWT PAUSE JOB on single shard = (%+v, %v), want {PAUSED true}", got, err)
	}
	if got, err := l.ControlJob(t.Context(), tn, fencetoken.Digest{}, "RESUME JOB '"+jid+"'", nil, jwtCap); err != nil || got.State != "RUNNING" || !got.Changed {
		t.Fatalf("bound JWT RESUME JOB on single shard = (%+v, %v), want {RUNNING true}", got, err)
	}
	if got, err := l.ControlJob(t.Context(), tn, fencetoken.Digest{}, "KILL JOB '"+jid+"'", nil, jwtCap); err != nil || got.State != "KILLED" || !got.Changed {
		t.Fatalf("bound JWT KILL JOB on single shard = (%+v, %v), want {KILLED true}", got, err)
	}
}

func TestDMLJobWideRowUpdateSplitsAndStatementMemoryTooLarge(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	batch(t, l, step("CREATE TABLE wide (id INT64, body STRING, PRIMARY KEY (id))"))
	const nRows = 40
	blob := strings.Repeat("a", (1<<20)-1024)
	for i := range nRows {
		if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
			{SQL: "INSERT INTO wide (id, body) VALUES ($id, $b)", Params: ParamMap{
				"id": {State: ParamValue, Value: types.Int64Value(int64(i + 1))},
				"b":  {State: ParamValue, Value: types.StringValue("seed")},
			}},
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB UPDATE wide SET body = $b",
		Cap: internalcap.MintLoopbackJob(),
	}, ParamMap{"b": {State: ParamValue, Value: types.StringValue(blob)}}); err != nil {
		t.Fatal(err)
	}
	chunks := 0
	for {
		out := listAndRunOneDMLChunk(t, l, DMLChunkMaxRows)
		adv, ok := out.(DMLChunkAdvanced)
		if !ok {
			t.Fatalf("wide UPDATE chunk %d = %#v, want DMLChunkAdvanced", chunks+1, out)
		}
		chunks++
		if adv.Done {
			if adv.ProcessedRows != nRows {
				t.Fatalf("wide UPDATE ProcessedRows = %d, want %d", adv.ProcessedRows, nRows)
			}
			break
		}
		if chunks > nRows {
			t.Fatal("wide UPDATE did not terminate")
		}
	}
	if chunks < 2 {
		t.Fatalf("wide UPDATE finished in %d chunk(s), want split into >= 2 chunks", chunks)
	}

	// Verify statement_memory maps to DMLChunkTooLarge for maxRows > 1 and FAILED for maxRows == 1.
	memErr := dberr.New(reasons.SizeLimitExceeded, "memory exceeded", dberr.Field(reasons.MetadataLimit, "statement_memory"))
	res2, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB UPDATE wide SET body = 'x'",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	task := ActiveDMLTask{TableID: tableIDOf(t, l, "wide"), JobID: parseJobIDTest(t, res2.JobID), Tenant: opt.None[keyspace.Tenant](), StopSeq: 0}
	coord := NewJobCoordinator(l)
	if out, err := classifyDMLChunkErr(t.Context(), coord, l, shardmap.GlobalID, task, memErr, 4); err != nil || out != (DMLChunkTooLarge{}) {
		t.Fatalf("statement_memory with maxRows=4 = (%#v, %v), want DMLChunkTooLarge", out, err)
	}
	if out, err := classifyDMLChunkErr(t.Context(), coord, l, shardmap.GlobalID, task, memErr, 1); err != nil || out != (DMLChunkFailed{Reason: reasons.SizeLimitExceeded}) {
		t.Fatalf("statement_memory with maxRows=1 = (%#v, %v), want DMLChunkFailed{SIZE_LIMIT_EXCEEDED}", out, err)
	}
}

func TestDMLJobKillBarrierErrorAndReleaseRetry(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	meta := attachRecordingLeaseTracker(l)
	batch(t, l, step("CREATE TABLE kt (id INT64, v INT64, PRIMARY KEY (id))"))
	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB UPDATE kt SET v = 1",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jid := res.JobID
	tblID := tableIDOf(t, l, "kt")

	// First KILL JOB commits KILLED, then fails at AwaitJobStopBarrier before
	// releasing 0x29. NoteJobLeft already clears the local slot, so retrying
	// KILL JOB reconciles via Meta Sync instead of calling Meta Release.
	origRouter := l.router
	br := &barrierRecordingRouter{ShardRouter: origRouter, err: dberr.New(reasons.LeaderUnavailable, "barrier lost")}
	l.router = br
	_, err = l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+jid+"'", nil, internalcap.MintLoopbackJob())
	wantReason(t, "KILL JOB barrier failure", err, reasons.LeaderUnavailable)
	l.router = origRouter

	meta.mu.Lock()
	acqCount, relBefore := len(meta.acquired), len(meta.released)
	meta.mu.Unlock()
	if acqCount != 1 || relBefore != 0 {
		t.Fatalf("after barrier failure: acquired=%d released=%d, want (1, 0)", acqCount, relBefore)
	}

	// Retry KILL JOB while Meta fails Sync: the retry fails via Reconcile
	// rather than returning {KILLED, changed=false}.
	meta.mu.Lock()
	meta.releaseErr = dberr.New(reasons.LeaderUnavailable, "meta release failed")
	meta.syncErr = dberr.New(reasons.LeaderUnavailable, "meta sync failed")
	meta.mu.Unlock()
	_, err = l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+jid+"'", nil, internalcap.MintLoopbackJob())
	wantReason(t, "KILL JOB retry fails via Reconcile while Meta Sync fails", err, reasons.LeaderUnavailable)
	meta.mu.Lock()
	syncWhileDown := meta.syncCalls
	meta.releaseErr = nil
	meta.syncErr = nil
	meta.mu.Unlock()
	if syncWhileDown == 0 {
		t.Fatal("retried KILL JOB did not call Meta Sync after NoteJobLeft cleared the local slot")
	}

	// Retry on the SAME job succeeds once Meta recovers and reconciles 0x29.
	resKillRetry, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+jid+"'", nil, internalcap.MintLoopbackJob())
	if err != nil || resKillRetry.State != "KILLED" || resKillRetry.Changed {
		t.Fatalf("KILL JOB retry after Meta recovery = (%+v, %v), want {KILLED false}", resKillRetry, err)
	}
	meta.mu.Lock()
	syncAfterRecover := meta.syncCalls
	_, stillActive := meta.lastActive[tblID]
	stillProtected := slices.Contains(meta.lastProtect, tblID)
	meta.mu.Unlock()
	if syncAfterRecover != syncWhileDown+1 {
		t.Fatalf("syncCalls after recovery = %d, want %d", syncAfterRecover, syncWhileDown+1)
	}
	if stillActive || stillProtected {
		t.Fatalf("recovered Meta Sync kept killed table %d active=%t protected=%t", tblID, stillActive, stillProtected)
	}

	// Direct Meta Release failure on a barrier-clean KILL JOB surfaces the
	// Release error and subsequent retry reconciles Meta 0x29 via Sync.
	resRelFail, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB UPDATE kt SET v = 4",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	meta.mu.Lock()
	meta.releaseErr = dberr.New(reasons.LeaderUnavailable, "direct meta release failed")
	meta.syncErr = dberr.New(reasons.LeaderUnavailable, "meta sync failed")
	meta.mu.Unlock()
	_, err = l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+resRelFail.JobID+"'", nil, internalcap.MintLoopbackJob())
	wantReason(t, "KILL JOB direct meta.Release failure", err, reasons.LeaderUnavailable)
	meta.mu.Lock()
	syncBeforeRelRetry := meta.syncCalls
	meta.releaseErr = nil
	meta.syncErr = nil
	meta.mu.Unlock()
	resRelRetry, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+resRelFail.JobID+"'", nil, internalcap.MintLoopbackJob())
	if err != nil || resRelRetry.State != "KILLED" || resRelRetry.Changed {
		t.Fatalf("KILL JOB retry after direct meta.Release failure = (%+v, %v), want {KILLED false}", resRelRetry, err)
	}
	meta.mu.Lock()
	syncAfterRelRetry := meta.syncCalls
	meta.mu.Unlock()
	if syncAfterRelRetry != syncBeforeRelRetry+1 {
		t.Fatalf("syncCalls after direct meta.Release retry = %d, want %d", syncAfterRelRetry, syncBeforeRelRetry+1)
	}

	// First-time KILL JOB also releases the 0x29 lease cleanly.
	res2, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB UPDATE kt SET v = 2",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+res2.JobID+"'", nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatalf("KILL JOB releasing lease: %v", err)
	}
	meta.mu.Lock()
	relAfterKill := slices.Clone(meta.released)
	meta.mu.Unlock()
	if len(relAfterKill) != 1 || relAfterKill[0] != tblID {
		t.Fatalf("released tables after KILL = %v, want [%d]", relAfterKill, tblID)
	}

	// SUCCEEDED releases 0x29 as well.
	res3, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB UPDATE kt SET v = 3",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = res3
	if adv, ok := listAndRunOneDMLChunk(t, l, 10).(DMLChunkAdvanced); !ok || !adv.Done {
		t.Fatalf("expected SUCCEEDED chunk, got %#v", adv)
	}
	meta.mu.Lock()
	relCount := len(meta.released)
	meta.mu.Unlock()
	if relCount != 2 {
		t.Fatalf("released count after SUCCEEDED = %d, want 2", relCount)
	}
}

func TestDMLJobLargeSubqueryRunsInOneChunk(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE TABLE tgt (id INT64, v INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE src (id INT64, k STRING, PRIMARY KEY (id))"),
	)
	var vals []string
	for i := 1; i <= 50; i++ {
		vals = append(vals, fmt.Sprintf("(%d, 0)", i))
	}
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO tgt (id, v) VALUES " + strings.Join(vals, ",")),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	blob := strings.Repeat("k", (1<<20)-1024)
	for i := range 40 {
		if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{{
			SQL: "INSERT INTO src (id, k) VALUES ($id, $k)",
			Params: ParamMap{
				"id": {State: ParamValue, Value: types.Int64Value(int64(i))},
				"k":  {State: ParamValue, Value: types.StringValue(fmt.Sprintf("%d%s", i, blob))},
			},
		}}, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB UPDATE tgt SET v = 1 WHERE CAST(id AS STRING) NOT IN (SELECT k FROM src)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil); err != nil {
		t.Fatal(err)
	}
	out := listAndRunOneDMLChunk(t, l, DMLChunkMaxRows)
	adv, ok := out.(DMLChunkAdvanced)
	if !ok || !adv.Done || adv.ProcessedRows != 50 {
		t.Fatalf("40 MiB subquery chunk = %#v, want Advanced{ProcessedRows: 50, Done: true}", out)
	}
}

func TestDMLJobPostCommitResolveErrAndResolveOutcomes(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	meta := attachRecordingLeaseTracker(l)
	batch(t, l, step("CREATE TABLE rt (id INT64, v INT64, PRIMARY KEY (id))"))
	tblID := tableIDOf(t, l, "rt")

	// 1. Committed StartJob must return success even if reg.Resolve returns ErrTrackerReset.
	origAdj := l.adj
	l.adj = &dmlCaptureAdjudicator{
		Adjudicator: origAdj,
		commitFn: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			ans, err := origAdj.Commit(ctx, req)
			if err == nil && ans.Kind == commitrequest.Committed {
				l.leases.Reset()
			}
			return ans, err
		},
	}
	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB UPDATE rt SET v = 1",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	l.adj = origAdj
	if err != nil || res.JobID == "" {
		t.Fatalf("committed StartJob with post-commit Resolve reset = (%+v, %v), want success", res, err)
	}
	if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+res.JobID+"'", nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatal(err)
	}

	// 2. CommitResultUnknown passes OutcomeUnknown with Ticket LSN > 0 (keeping table protected).
	l.leases.Reset()
	meta.mu.Lock()
	meta.released = nil
	meta.lastActive = nil
	beforeEpoch := meta.nextEpoch
	meta.mu.Unlock()
	l.adj = &dmlCaptureAdjudicator{
		Adjudicator: origAdj,
		commitFn: func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
			return commitrequest.Answer{Kind: commitrequest.Unknown, LSN: 999999, Ticket: logentry.NewTicket(1, 999999)}, nil
		},
	}
	_, _, err = l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB UPDATE rt SET v = 2",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	l.adj = origAdj
	wantReason(t, "CommitResultUnknown StartJob", err, reasons.CommitResultUnknown)
	if _, rerr := l.leases.Reconcile(t.Context()); rerr != nil {
		t.Fatal(rerr)
	}
	meta.mu.Lock()
	relUnknown := len(meta.released)
	wantEp := meta.nextEpoch
	gotActiveEp := meta.lastActive[tblID]
	meta.mu.Unlock()
	if relUnknown != 0 {
		t.Fatalf("OutcomeUnknown prematurely released lease (%d releases)", relUnknown)
	}
	if wantEp <= beforeEpoch || gotActiveEp != wantEp {
		t.Fatalf("lastActive[%d] = %d (before=%d want=%d), want protected non-zero epoch", tblID, gotActiveEp, beforeEpoch, wantEp)
	}

	// 3. Aborted non-conflict commit passes OutcomeAborted and releases lease immediately.
	l.leases.Reset()
	l.adj = &dmlCaptureAdjudicator{
		Adjudicator: origAdj,
		commitFn: func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
			return commitrequest.Answer{}, dberr.New(reasons.DiskFull, "disk full")
		},
	}
	_, _, err = l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB UPDATE rt SET v = 3",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	l.adj = origAdj
	wantReason(t, "aborted StartJob", err, reasons.DiskFull)
	meta.mu.Lock()
	relAborted := append([]ids.ObjectID(nil), meta.released...)
	meta.mu.Unlock()
	if len(relAborted) != 1 || relAborted[0] != tblID {
		t.Fatalf("OutcomeAborted releases = %v, want [%d]", relAborted, tblID)
	}
}

func TestDMLChunkTerminalUnknownInternalReturnsErrWithoutFailingJob(t *testing.T) {
	var logBuf bytes.Buffer
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	l.logger = logging.New(&logBuf, slog.LevelInfo)
	meta := attachRecordingLeaseTracker(l)
	var wakes int
	l.leases = joblease.NewTracker(shardmap.GlobalID, true, meta, openLeaseView(l), func() { wakes++ })
	batch(t, l, step("CREATE TABLE r1_chk (id INT64, v INT64, PRIMARY KEY (id))"))
	sj, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB UPDATE r1_chk SET v = 1",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	coord := NewJobCoordinator(l)
	tasks, err := coord.ListShardActiveDMLJobs(t.Context(), shardmap.GlobalID)
	if err != nil || len(tasks) != 1 {
		t.Fatalf("tasks = (%+v, %v), want 1", tasks, err)
	}
	cause := errors.New("the entry got the LSN 9, and its commit position holds the LSN 8")
	origAdj := l.adj
	tk := logentry.NewTicket(1, 9)
	sawFinalize := false
	commitCalls := 0
	stopped := make(chan struct{})
	l.adj = &interceptCommitAdj{
		Adjudicator: origAdj,
		commitFn: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			commitCalls++
			sawFinalize = sawFinalize || req.Finalize != nil
			if commitCalls > 1 {
				return origAdj.Commit(ctx, req)
			}
			return commitrequest.Answer{
				Kind:   commitrequest.Unknown,
				LSN:    9,
				Ticket: tk,
				Err:    dberr.Internal(cause),
			}, nil
		},
		stoppedForFn: func(logentry.Term) <-chan struct{} { return stopped },
	}
	logBuf.Reset()
	out, cerr := coord.ExecuteDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], 10)
	l.adj = origAdj
	if !sawFinalize {
		t.Fatal("terminal DML chunk did not set Finalize")
	}
	if commitCalls != 1 {
		t.Fatalf("ExecuteDMLChunk commitCalls = %d, want 1 (out=%#v err=%v)", commitCalls, out, cerr)
	}
	if out != nil {
		t.Fatalf("ExecuteDMLChunk outcome = %#v, want nil with INTERNAL error", out)
	}
	de, ok := errors.AsType[*dberr.Error](cerr)
	if !ok || de.Reason() != reasons.Internal || !errors.Is(cerr, cause) {
		t.Fatalf("ExecuteDMLChunk err = %v, want INTERNAL wrapping %v", cerr, cause)
	}
	// Job must remain RUNNING (not transitioned via failDMLJob).
	afterTasks, lerr := coord.ListShardActiveDMLJobs(t.Context(), shardmap.GlobalID)
	if lerr != nil || len(afterTasks) != 1 {
		t.Fatalf("active DML tasks after Unknown+INTERNAL = (%+v, %v), want 1 RUNNING", afterTasks, lerr)
	}
	// pendingAudits must still flush post-apply completion event and NoteJobLeft.
	if wakes != 0 || countEventLines(logBuf.String(), "job_state_changed") != 0 {
		t.Fatalf("completion side effects ran before Flush: wakes=%d log=%s", wakes, logBuf.String())
	}
	l.pendingAudits.Flush(tk.LSN())
	if wakes != 1 || countEventLines(logBuf.String(), "job_state_changed") != 1 || !strings.Contains(logBuf.String(), sj.JobID) {
		t.Fatalf("pendingAudits.Flush did not run completion side effects: wakes=%d log=%s", wakes, logBuf.String())
	}
}

func TestDMLJobCommitPanicKeepsLease(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	meta := attachRecordingLeaseTracker(l)
	batch(t, l, step("CREATE TABLE r1_panic (id INT64, v INT64, PRIMARY KEY (id))"))
	tblID := tableIDOf(t, l, "r1_panic")

	origAdj := l.adj
	l.adj = &dmlCaptureAdjudicator{
		Adjudicator: origAdj,
		commitFn: func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
			panic("injected commit panic")
		},
	}
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		_, _, _ = l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB UPDATE r1_panic SET v = 1",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
	}()
	l.adj = origAdj
	if recovered != "injected commit panic" {
		t.Fatalf("recovered = %v, want injected commit panic", recovered)
	}
	if _, rerr := l.leases.Reconcile(t.Context()); rerr != nil {
		t.Fatal(rerr)
	}
	meta.mu.Lock()
	releases := len(meta.released)
	wantEp := meta.nextEpoch
	gotActive := meta.lastActive[tblID]
	meta.mu.Unlock()
	if releases != 0 {
		t.Fatalf("panic during commit released lease (%d releases)", releases)
	}
	if wantEp == 0 || gotActive != wantEp {
		t.Fatalf("lastActive[%d] = %d, want protected epoch %d", tblID, gotActive, wantEp)
	}
}

func TestDMLJobAbortedResolveFailureLogsDebug(t *testing.T) {
	var logBuf bytes.Buffer
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	l.logger = logging.New(&logBuf, slog.LevelDebug)
	meta := attachRecordingLeaseTracker(l)
	meta.releaseErr = errors.New("meta release failed")
	batch(t, l, step("CREATE TABLE r1_dbg (id INT64, v INT64, PRIMARY KEY (id))"))

	origAdj := l.adj
	l.adj = &dmlCaptureAdjudicator{
		Adjudicator: origAdj,
		commitFn: func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
			return commitrequest.Answer{}, dberr.New(reasons.DiskFull, "disk full")
		},
	}
	logBuf.Reset()
	_, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB UPDATE r1_dbg SET v = 1",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	l.adj = origAdj
	wantReason(t, "aborted StartJob with release failure", err, reasons.DiskFull)
	if !strings.Contains(logBuf.String(), "table job lease resolution failed after DML job registration") {
		t.Fatalf("missing debug log line on failed Resolve after aborted commit: %s", logBuf.String())
	}
}

func TestDMLJobPermanentTypeMismatchAndErrorTable(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	batch(t, l,
		step("CREATE TABLE main (id INT64, v STRING, PRIMARY KEY (id))"),
		step("CREATE TABLE sub (id INT64, x INT64, PRIMARY KEY (id))"),
	)
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO main (id, v) VALUES (1, 'a'), (2, 'b')"),
		step("INSERT INTO sub (id, x) VALUES (1, 10), (2, 20)"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB UPDATE main SET v = 'hit' WHERE EXISTS (SELECT 1 FROM sub WHERE sub.id = main.id AND sub.x > 5)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil); err != nil {
		t.Fatal(err)
	}
	if adv, ok := listAndRunOneDMLChunk(t, l, 1).(DMLChunkAdvanced); !ok || adv.Done {
		t.Fatalf("chunk 1 = %#v, want non-terminal Advanced", adv)
	}
	batch(t, l,
		step("ALTER TABLE sub DROP COLUMN x"),
		step("ALTER TABLE sub ADD COLUMN x Nullable(STRING)"),
	)
	if out := listAndRunOneDMLChunk(t, l, 10); out != (DMLChunkFailed{Reason: reasons.TypeMismatch}) {
		t.Fatalf("chunk after referenced column type change = %#v, want DMLChunkFailed{TYPE_MISMATCH}", out)
	}

	// Verify representative transient vs permanent classifications.
	for _, r := range []reasons.Error{
		reasons.TxConflict, reasons.SnapshotExpired, reasons.BufferFull, reasons.TenantQuotaExceeded, reasons.ServerBusy,
	} {
		if dmlChunkErrClasses.Get(r) != dmlChunkErrConflict {
			t.Errorf("reason %s class = %d, want dmlChunkErrConflict", r.Reason(), dmlChunkErrClasses.Get(r))
		}
	}
	for _, r := range []reasons.Error{
		reasons.SqlSyntax, reasons.TypeMismatch, reasons.TenantMismatch, reasons.InvalidState, reasons.AssertionFailed, reasons.DiskFull, reasons.Internal,
	} {
		if dmlChunkErrClasses.Get(r) != dmlChunkErrPermanent {
			t.Errorf("reason %s class = %d, want dmlChunkErrPermanent", r.Reason(), dmlChunkErrClasses.Get(r))
		}
	}

	// Verify classifyDMLChunkErr routes reasons-table conflicts to DMLChunkConflict.
	coord := NewJobCoordinator(l)
	if out, err := classifyDMLChunkErr(t.Context(), coord, l, shardmap.GlobalID, ActiveDMLTask{
		TableID: tableIDOf(t, l, "main"),
		JobID:   ids.JobID{},
		Tenant:  opt.None[keyspace.Tenant](),
		StopSeq: 0,
	}, dberr.New(reasons.SnapshotExpired, "snapshot expired"), 4); err != nil || out != (DMLChunkConflict{}) {
		t.Fatalf("classifyDMLChunkErr(SNAPSHOT_EXPIRED) = (%#v, %v), want DMLChunkConflict{}", out, err)
	}
}

func TestDMLJobDropTypeCrossTenantSystemJobs(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	batch(t, l,
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE items (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
	)
	tn, err := tkString(l, "t1")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := l.StartJob(t.Context(), StartJobRequest{
		Tenant: tn,
		SQL:    "START JOB UPDATE items SET v = 1",
		Cap:    internalcap.MintLoopbackJob(),
	}, nil); err != nil {
		t.Fatal(err)
	}
	if adv, ok := listAndRunOneDMLChunk(t, l, 10).(DMLChunkAdvanced); !ok || !adv.Done {
		t.Fatalf("expected SUCCEEDED chunk, got %#v", adv)
	}
	batch(t, l, step("DROP TABLE items"), step("DROP TYPE tk_string"))
	rows := &queryRows{}
	if err := l.Query(t.Context(), tenant.Key{}, "CROSS TENANT SELECT tenant_type, tenant, state FROM system.jobs", nil, rows); err != nil {
		t.Fatalf("CROSS TENANT SELECT system.jobs after DROP TYPE: %v", err)
	}
	if len(rows.Rows) != 1 || rows.Rows[0][0].AsString() != "public.tk_string" || rows.Rows[0][1].AsString() != "t1" || rows.Rows[0][2].AsString() != "SUCCEEDED" {
		t.Fatalf("system.jobs after DROP TYPE = %v, want [[public.tk_string t1 SUCCEEDED]]", rows.Rows)
	}
}

func TestDMLJobCompact600KiBSQLDoesNotReturnInternal(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	batch(t, l, step("CREATE TABLE bigsql (id INT64, v INT64, PRIMARY KEY (id))"))
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO bigsql (id, v) VALUES (1, 0)")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	// Compact "1+1+..." (~600 KiB) expands well past 1 MiB if canonically reformatted.
	sql := "START JOB UPDATE bigsql SET v = " + strings.Repeat("1+", 300_000) + "1 WHERE id = 1"
	if len(sql) < 600_000 || len(sql) >= 1<<20 {
		t.Fatalf("test SQL length = %d, want [600000, 1048576)", len(sql))
	}
	if _, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: sql,
		Cap: internalcap.MintLoopbackJob(),
	}, nil); err != nil {
		t.Fatalf("StartJob compact 600 KiB SQL failed: %v", err)
	}
}

func TestDMLJobFencePreconditionOCCStopSeqHookSharedAndStats(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	spy := &spyStatsRecorder{}
	l.stats = spy
	batch(t, l,
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE ft (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		step("CREATE TABLE sh (id INT64, v STRING, PRIMARY KEY (id)) SHARED"),
		step("CREATE STREAM hq (p Nullable(BYTES))"),
	)
	tn, err := tkString(l, "t1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.ExecuteTx(t.Context(), tn, []Step{
		step("INSERT INTO ft (id, v) VALUES (1, 10), (2, 20), (3, 30)"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO sh (id, v) VALUES (1, 'aa'), (2, 'bb')"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}

	// 1. Registration req.FencePrecondition + unbound/bound chunk FencePrecondition + FenceRejected.
	tokFence := testFenceToken(t, 7)
	origAdj := l.adj
	var regFence *commitrequest.FencePrecondition
	l.adj = &dmlCaptureAdjudicator{
		Adjudicator: origAdj,
		commitFn: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			regFence = req.FencePrecondition
			return origAdj.Commit(ctx, req)
		},
	}
	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		Tenant: tn,
		SQL:    "START JOB UPDATE ft SET v = v + 1",
		Cap:    internalcap.MintLoopbackJob(),
	}, nil)
	l.adj = origAdj
	if err != nil {
		t.Fatal(err)
	}
	if regFence == nil || regFence.Token.Has() {
		t.Fatalf("registration req.FencePrecondition = %+v, want non-nil unbound", regFence)
	}
	jid := parseJobIDTest(t, res.JobID)
	activeKey, _ := keyspace.ActiveDmlJobKey(keyspaceTenantOf(tn), jid)
	ftID := tableIDOf(t, l, "ft")
	rowSpan, err := tablekey.TableRowSpan(ftID, keyspaceTenantOf(tn).Scope())
	if err != nil {
		t.Fatal(err)
	}

	// Verify chunk records row OCC point reads, FencePrecondition, and tenant_stats.
	var chunkFence *commitrequest.FencePrecondition
	var sawRowRead bool
	l.adj = &dmlCaptureAdjudicator{
		Adjudicator: origAdj,
		commitFn: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			chunkFence = req.FencePrecondition
			for _, r := range req.Reads {
				if bytes.Compare(r.Lower, rowSpan.Start) >= 0 && bytes.Compare(r.Lower, rowSpan.End) < 0 {
					sawRowRead = true
				}
			}
			return origAdj.Commit(ctx, req)
		},
	}
	spy.mu.Lock()
	spy.tenantTxs = nil
	spy.mu.Unlock()
	if adv, ok := listAndRunOneDMLChunk(t, l, 1).(DMLChunkAdvanced); !ok || adv.Done || adv.ProcessedRows != 1 {
		t.Fatalf("chunk 1 = %#v, want Advanced{1, false}", adv)
	}
	l.adj = origAdj
	if chunkFence == nil || chunkFence.Token.Has() {
		t.Fatalf("unbound chunk FencePrecondition = %+v, want non-nil zero token", chunkFence)
	}
	if !sawRowRead {
		t.Fatal("chunk commit req.Reads omitted point read on visited row")
	}
	spy.mu.Lock()
	chunkStats := slices.Clone(spy.tenantTxs)
	spy.mu.Unlock()
	if len(chunkStats) != 1 || chunkStats[0].Outcome != TenantTxCommitted || chunkStats[0].ScanBytes == 0 || chunkStats[0].WriteBytes == 0 {
		t.Fatalf("chunk commit tenant_stats = %+v, want 1 committed entry with non-zero scan/write bytes", chunkStats)
	}

	// Live system.jobs reports processed_rows=1 while RUNNING.
	liveRows := &queryRows{}
	if err := l.Query(t.Context(), tn, "SELECT state, processed_rows FROM system.jobs", nil, liveRows); err != nil {
		t.Fatal(err)
	}
	if len(liveRows.Rows) != 1 || liveRows.Rows[0][0].AsString() != "RUNNING" || liveRows.Rows[0][1].AsUint64() != 1 {
		t.Fatalf("live system.jobs = %v, want [[RUNNING 1]]", liveRows.Rows)
	}

	// OCC conflict (commitrequest.Aborted) returns DMLChunkConflict rather than FAILED.
	abortOnce := true
	l.adj = &dmlCaptureAdjudicator{
		Adjudicator: origAdj,
		commitFn: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			if abortOnce {
				abortOnce = false
				return commitrequest.Answer{Kind: commitrequest.Aborted, LSN: 12}, nil
			}
			return origAdj.Commit(ctx, req)
		},
	}
	spy.mu.Lock()
	spy.tenantTxs = nil
	spy.mu.Unlock()
	if _, ok := listAndRunOneDMLChunk(t, l, 1).(DMLChunkConflict); !ok {
		t.Fatal("commitrequest.Aborted did not return DMLChunkConflict")
	}
	spy.mu.Lock()
	retryStats := slices.Clone(spy.tenantTxs)
	spy.mu.Unlock()
	if len(retryStats) != 1 || retryStats[0].Outcome != TenantTxRetry || retryStats[0].ConflictCount != 1 || retryStats[0].ScanBytes == 0 {
		t.Fatalf("conflict retry tenant_stats = %+v, want 1 TenantTxRetry with ConflictCount=1 and ScanBytes>0", retryStats)
	}
	l.adj = origAdj

	// Stale StopSeq returns DMLChunkStopped without mutating rows.
	coord := NewJobCoordinator(l)
	staleTask := ActiveDMLTask{
		TableID: ftID,
		JobID:   jid,
		Tenant:  opt.Some(keyspaceTenantOf(tn)),
		StopSeq: 99,
	}
	if out, err := coord.ExecuteDMLChunk(t.Context(), shardmap.GlobalID, staleTask, 1); err != nil || out != (DMLChunkStopped{}) {
		t.Fatalf("stale StopSeq chunk = (%#v, %v), want DMLChunkStopped", out, err)
	}
	// Stale StopSeq passed to failDMLJob returns DMLChunkStopped and leaves job RUNNING.
	if out, err := coord.failDMLJob(t.Context(), l, shardmap.GlobalID, staleTask, reasons.InvalidState, "stale failure"); err != nil || out != (DMLChunkStopped{}) {
		t.Fatalf("stale StopSeq failDMLJob = (%#v, %v), want DMLChunkStopped", out, err)
	}
	rawStillRunning, okStillRunning := readKV(t, l, activeKey)
	if !okStillRunning {
		t.Fatal("active job record missing after stale failDMLJob")
	}
	recStillRunning, err := jobfmt.DecodeJobRecord(rawStillRunning)
	if err != nil || recStillRunning.State() != jobfmt.JobStateRunning || recStillRunning.StopSeq != 0 {
		t.Fatalf("job after stale failDMLJob = (state=%s, stopSeq=%d, err=%v), want (RUNNING, 0, nil)", recStillRunning.State(), recStillRunning.StopSeq, err)
	}

	// PAUSE increments StopSeq; RESUME with fence binds SHA-256 on chunk FencePrecondition;
	// *commitrequest.FenceRejected transitions job to FAILED/TENANT_FENCED.
	if _, err := l.ControlJob(t.Context(), tn, fencetoken.Digest{}, "PAUSE JOB '"+jid.String()+"'", nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatal(err)
	}
	rawPaused, _ := readKV(t, l, activeKey)
	recPaused, err := jobfmt.DecodeJobRecord(rawPaused)
	if err != nil || recPaused.StopSeq != 1 {
		t.Fatalf("StopSeq after PAUSE = (%+v, %v), want 1", recPaused.StopSeq, err)
	}
	if _, _, err := l.ExecuteBatch(t.Context(), Batch{Tenant: tn, Fence: tokFence, Steps: []Step{step("FENCE TENANT")}, Auth: DataBatch(internalcap.MintLoopbackDataTx())}); err != nil {
		t.Fatal(err)
	}
	if _, err := l.ControlJob(t.Context(), tn, tokFence, "RESUME JOB '"+jid.String()+"'", nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatal(err)
	}
	var boundFence *commitrequest.FencePrecondition
	rejectOnce := true
	l.adj = &dmlCaptureAdjudicator{
		Adjudicator: origAdj,
		commitFn: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			if rejectOnce {
				rejectOnce = false
				boundFence = req.FencePrecondition
				return commitrequest.Answer{}, &commitrequest.FenceRejected{Fenced: true}
			}
			return origAdj.Commit(ctx, req)
		},
	}
	outFR, err := coord.ExecuteDMLChunk(t.Context(), shardmap.GlobalID, ActiveDMLTask{
		TableID: ftID,
		JobID:   jid,
		Tenant:  opt.Some(keyspaceTenantOf(tn)),
		StopSeq: 1,
	}, 1)
	l.adj = origAdj
	if err != nil || outFR != (DMLChunkFailed{Reason: reasons.TenantFenced}) {
		t.Fatalf("FenceRejected chunk = (%#v, %v), want DMLChunkFailed{TENANT_FENCED}", outFR, err)
	}
	if boundFence == nil || boundFence.Token != tokFence {
		t.Fatalf("bound chunk FencePrecondition = %+v, want %v", boundFence, tokFence)
	}
	rawFailed, _ := readKV(t, l, activeKey)
	recFailed, err := jobfmt.DecodeJobRecord(rawFailed)
	if err != nil || recFailed.StopSeq != 2 {
		t.Fatalf("StopSeq after failDMLJob = (%+v, %v), want 2", recFailed.StopSeq, err)
	}

	// RESUME rejected under DISK_FULL (both FAILED and PAUSED and RUNNING changed=false).
	origDF := l.diskFull
	l.diskFull = func() bool { return true }
	_, err = l.ControlJob(t.Context(), tn, tokFence, "RESUME JOB '"+jid.String()+"'", nil, internalcap.MintLoopbackJob())
	wantReason(t, "RESUME FAILED under DISK_FULL", err, reasons.DiskFull)
	l.diskFull = origDF

	// KILL JOB preserves processed_rows=1 on terminal 0x28 record.
	if _, err := l.ControlJob(t.Context(), tn, tokFence, "KILL JOB '"+jid.String()+"'", nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatal(err)
	}
	termKey, err := keyspace.TenantJobKey(keyspaceTenantOf(tn), jid)
	if err != nil {
		t.Fatal(err)
	}
	rawKilled, found := readKV(t, l, termKey)
	if !found {
		t.Fatal("missing killed 0x28 record")
	}
	recKilled, err := jobfmt.DecodeJobRecord(rawKilled)
	if err != nil || recKilled.ProcessedRows != 1 {
		t.Fatalf("killed record ProcessedRows = (%d, %v), want 1", recKilled.ProcessedRows, err)
	}

	// 2. RESUME on RUNNING (changed=false) rejected under DISK_FULL.
	if _, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB UPDATE sh SET v = 'longer-shared-value'",
		Cap: internalcap.MintLoopbackJob(),
	}, nil); err != nil {
		t.Fatal(err)
	}
	shTasks, err := coord.ListShardActiveDMLJobs(t.Context(), shardmap.GlobalID)
	if err != nil || len(shTasks) != 1 {
		t.Fatalf("ListShardActiveDMLJobs(sh) = (%v, %v), want 1 task", shTasks, err)
	}
	l.diskFull = func() bool { return true }
	_, err = l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "RESUME JOB '"+shTasks[0].JobID.String()+"'", nil, internalcap.MintLoopbackJob())
	l.diskFull = origDF
	wantReason(t, "RESUME RUNNING under DISK_FULL", err, reasons.DiskFull)

	// 3. holdsShared propagates SharedDataDelta on SHARED table DML chunk commit.
	var gotDelta int64
	l.adj = &dmlCaptureAdjudicator{
		Adjudicator: origAdj,
		commitFn: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			gotDelta = req.SharedDataDelta
			return origAdj.Commit(ctx, req)
		},
	}
	if adv, ok := listAndRunOneDMLChunk(t, l, 10).(DMLChunkAdvanced); !ok || !adv.Done {
		t.Fatalf("SHARED chunk = %#v, want Advanced{Done:true}", adv)
	}
	l.adj = origAdj
	if gotDelta == 0 {
		t.Fatal("SHARED DML chunk did not populate req.SharedDataDelta")
	}

	// 4. Hooked table executes DELETE hook emission cleanly at chunk time.
	if _, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB DELETE FROM sh",
		Cap: internalcap.MintLoopbackJob(),
	}, nil); err != nil {
		t.Fatal(err)
	}
	shID := tableIDOf(t, l, "sh")
	v, err := l.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	qTarget, _, _ := catalog.Get(v.Get).Name(catalog.PublicID, "hq")
	descRaw, _, _ := catalog.Get(v.Get).Descriptor(shID)
	_ = v.Close()
	tblClone := descRaw.(*catalog.Table).Clone()
	tblClone.MaxDeleteHookID = 1
	tblClone.OnDeleteEmits = []catalog.OnDeleteEmit{{ID: 1, Name: "h1", Target: catalog.StreamTarget{ID: qTarget.ID}, Stage: catalog.StagePublic}}
	encTbl, err := catalog.EncodeDescriptor(tblClone)
	if err != nil {
		t.Fatal(err)
	}
	commitDirectKV(t, l, logentry.TablePut{Key: keyspace.DescriptorKey(shID), Value: encTbl})
	if out := listAndRunOneDMLChunk(t, l, 10); out != (DMLChunkAdvanced{ProcessedRows: 2, Done: true}) {
		t.Fatalf("chunk on newly hooked table = %#v, want DMLChunkAdvanced{2, true}", out)
	}

	// 5. KILL JOB on a RUNNING job copies processed_rows from 0x2b(0x02) onto 0x06.
	batch(t, l, step("CREATE TABLE kp (id INT64, v INT64, PRIMARY KEY (id))"))
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO kp (id, v) VALUES (1, 10), (2, 20)"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	kpRes, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB UPDATE kp SET v = v + 1",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	kpID := parseJobIDTest(t, kpRes.JobID)
	kpTasks, err := coord.ListShardActiveDMLJobs(t.Context(), shardmap.GlobalID)
	if err != nil {
		t.Fatal(err)
	}
	var kpTask ActiveDMLTask
	for _, tk := range kpTasks {
		if tk.JobID == kpID {
			kpTask = tk
		}
	}
	if kpTask.JobID != kpID {
		t.Fatalf("active task for kp job %s not found", kpID)
	}
	outKP, err := coord.ExecuteDMLChunk(t.Context(), shardmap.GlobalID, kpTask, 1)
	if err != nil {
		t.Fatal(err)
	}
	if adv, ok := outKP.(DMLChunkAdvanced); !ok || adv.Done || adv.ProcessedRows != 1 {
		t.Fatalf("kp chunk 1 = %#v, want Advanced{1, false}", outKP)
	}
	if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+kpID.String()+"'", nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatal(err)
	}
	rawKP, foundKP := readKV(t, l, keyspace.JobKey(kpID))
	if !foundKP {
		t.Fatal("missing killed 0x06 record for kp")
	}
	recKP, err := jobfmt.DecodeJobRecord(rawKP)
	if err != nil || recKP.ProcessedRows != 1 {
		t.Fatalf("killed RUNNING job ProcessedRows = (%d, %v), want 1", recKP.ProcessedRows, err)
	}
}

func TestSingleTenantDMLProcessedRowsMonotonic(t *testing.T) {
	setupJob := func(t *testing.T) (*Processor, *JobCoordinator, ids.JobID, ActiveDMLTask, []byte, []byte) {
		t.Helper()
		clk := clock.NewVirtual(clock.Real{})
		l := newEnv(t, true).start(t, clk)
		batch(t, l, step("CREATE TABLE mono (id INT64, v INT64, PRIMARY KEY (id))"))
		if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
			step("INSERT INTO mono (id, v) VALUES (1, 10), (2, 20)"),
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
		res, _, err := l.StartJob(t.Context(), StartJobRequest{
			SQL: "START JOB UPDATE mono SET v = v + 1",
			Cap: internalcap.MintLoopbackJob(),
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		jid := parseJobIDTest(t, res.JobID)
		coord := NewJobCoordinator(l)
		tasks, err := coord.ListShardActiveDMLJobs(t.Context(), shardmap.GlobalID)
		if err != nil || len(tasks) != 1 {
			t.Fatalf("ListShardActiveDMLJobs = (%v, %v), want 1 task", tasks, err)
		}
		activeKey, err := keyspace.ActiveDmlJobKey(keyspace.NoTenant(), jid)
		if err != nil {
			t.Fatal(err)
		}
		cursorKey, err := keyspace.JobRowCursorKey(keyspace.NoTenant(), jid)
		if err != nil {
			t.Fatal(err)
		}
		rawActive, found := readKV(t, l, activeKey)
		if !found {
			t.Fatal("missing active job record")
		}
		rec, err := jobfmt.DecodeJobRecord(rawActive)
		if err != nil {
			t.Fatal(err)
		}
		rec.ProcessedRows = 10
		encRec, err := jobfmt.EncodeJobRecord(rec)
		if err != nil {
			t.Fatal(err)
		}
		encCur, err := jobfmt.EncodeJobRowCursor(jobfmt.JobRowCursor{
			StopSeq:       rec.StopSeq,
			ProcessedRows: 3,
			PrimaryKey:    []byte{1},
		})
		if err != nil {
			t.Fatal(err)
		}
		commitDirectKV(t, l,
			logentry.TablePut{Key: activeKey, Value: encRec},
			logentry.TablePut{Key: cursorKey, Value: encCur},
		)
		return l, coord, jid, tasks[0], activeKey, cursorKey
	}

	t.Run("failDMLJob_preserves_higher_record_processed_rows", func(t *testing.T) {
		l, coord, _, task, activeKey, _ := setupJob(t)
		out, err := coord.failDMLJob(t.Context(), l, shardmap.GlobalID, task, reasons.InvalidState, "boom")
		if err != nil || out != (DMLChunkFailed{Reason: reasons.InvalidState}) {
			t.Fatalf("failDMLJob = (%#v, %v), want DMLChunkFailed{INVALID_STATE}", out, err)
		}
		rawAfter, found := readKV(t, l, activeKey)
		if !found {
			t.Fatal("missing failed active job record")
		}
		recAfter, err := jobfmt.DecodeJobRecord(rawAfter)
		if err != nil {
			t.Fatal(err)
		}
		if recAfter.State() != jobfmt.JobStateFailed || recAfter.ProcessedRows != 10 {
			t.Fatalf("failed job = (state=%s processedRows=%d), want (FAILED, 10)", recAfter.State(), recAfter.ProcessedRows)
		}
	})

	t.Run("kill_job_preserves_higher_record_processed_rows", func(t *testing.T) {
		l, _, jid, _, _, _ := setupJob(t)
		if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+jid.String()+"'", nil, internalcap.MintLoopbackJob()); err != nil {
			t.Fatalf("KILL JOB = %v, want nil", err)
		}
		rawKilled, found := readKV(t, l, keyspace.JobKey(jid))
		if !found {
			t.Fatal("missing killed job record")
		}
		recKilled, err := jobfmt.DecodeJobRecord(rawKilled)
		if err != nil {
			t.Fatal(err)
		}
		if recKilled.State() != jobfmt.JobStateKilled || recKilled.ProcessedRows != 10 {
			t.Fatalf("killed job = (state=%s processedRows=%d), want (KILLED, 10)", recKilled.State(), recKilled.ProcessedRows)
		}
	})
}
