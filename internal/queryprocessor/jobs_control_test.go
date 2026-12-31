package queryprocessor

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type barrierCall struct {
	target    StopBarrierTarget
	commitLSN logentry.LSN
}

type barrierRecordingRouter struct {
	ShardRouter
	calls []barrierCall
	err   error
}

func (r *barrierRecordingRouter) AwaitJobStopBarrier(_ context.Context, target StopBarrierTarget, commitLSN logentry.LSN) error {
	r.calls = append(r.calls, barrierCall{target: target, commitLSN: commitLSN})
	return r.err
}

func startAddIndexForTest(t *testing.T, l *Processor, table, col string) ids.JobID {
	t.Helper()
	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: fmt.Sprintf("START JOB ALTER TABLE %s ADD INDEX (%s)", table, col),
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatalf("StartJob(%s.%s): %v", table, col, err)
	}
	jid, err := ids.ParseJobID(res.JobID)
	if err != nil {
		t.Fatal(err)
	}
	return jid
}

func putDirectJob(t *testing.T, p *Processor, rec jobfmt.JobRecord) {
	t.Helper()
	enc, err := jobfmt.EncodeJobRecord(rec)
	if err != nil {
		t.Fatal(err)
	}
	s, err := p.confirmedSnapshot(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	tx := p.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
	if err := tx.Put(keyspace.JobKey(rec.ID), enc); err != nil {
		t.Fatal(err)
	}
	if _, err := p.commitCatalog(t.Context(), tx, p.adj.Commit, commitrequest.DiskFullAllowInternal, nil, commitEffects{}); err != nil {
		t.Fatal(err)
	}
}

// jobRecords returns every persisted job record, finished ones included.
func jobRecords(t *testing.T, p *Processor) []jobfmt.JobRecord {
	t.Helper()
	v, err := p.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	var out []jobfmt.JobRecord
	err = v.Scan(keys.Job.Tag(), keys.Job.End(), func(_, value []byte) error {
		rec, derr := jobfmt.DecodeJobRecord(value)
		out = append(out, rec)
		return derr
	})
	if err := errors.Join(err, v.Close()); err != nil {
		t.Fatal(err)
	}
	return out
}

func countEventLines(logs, event string) int {
	n := 0
	for _, line := range strings.Split(logs, "\n") {
		if strings.Contains(line, `"event":"`+event+`"`) {
			n++
		}
	}
	return n
}

func TestControlJobLifecycleConvergenceEventsAuditAndBarrier(t *testing.T) {
	var logBuf bytes.Buffer
	e := newEnv(t, true)
	l := e.start(t, clock.NewVirtual(clock.Real{}))
	l.logger = logging.New(&logBuf, slog.LevelInfo)
	recRouter := &barrierRecordingRouter{ShardRouter: l.router}
	l.router = recRouter

	batch(t, l, step("CREATE TABLE t (id INT64, k INT64, k2 INT64, PRIMARY KEY (id))"))
	coord := NewJobCoordinator(l)

	// StartJob emits job_state_changed(RUNNING) and audit with job_id.
	jid := startAddIndexForTest(t, l, "t", "k")
	if got := countEventLines(logBuf.String(), "job_state_changed"); got != 1 {
		t.Fatalf("job_state_changed after StartJob = %d, want 1: %s", got, logBuf.String())
	}
	if !strings.Contains(logBuf.String(), `"state":"RUNNING"`) || !strings.Contains(logBuf.String(), `"job_id":"`+jid.String()+`"`) {
		t.Fatalf("StartJob log missing RUNNING/job_id: %s", logBuf.String())
	}

	// PAUSE JOB (RUNNING -> PAUSED): Changed=true, barrier, event, audit.job_id.
	logBuf.Reset()
	recRouter.calls = nil
	res, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB $id", ParamMap{"id": {State: ParamValue, Value: types.UUIDValue(uuid.MustParse(jid.String()))}}, internalcap.MintLoopbackJob())
	if err != nil || res.State != "PAUSED" || !res.Changed {
		t.Fatalf("PAUSE JOB = (%+v, %v), want {PAUSED true}", res, err)
	}
	if len(recRouter.calls) != 1 || recRouter.calls[0].target != (StopOneJob{JobID: jid, StopSeq: 1}) || recRouter.calls[0].commitLSN == 0 {
		t.Fatalf("PAUSE barrier calls = %+v, want 1 call with stopSeq=1", recRouter.calls)
	}
	if countEventLines(logBuf.String(), "job_state_changed") != 1 || countEventLines(logBuf.String(), "audit") != 1 {
		t.Fatalf("PAUSE logs unexpected: %s", logBuf.String())
	}
	if !strings.Contains(logBuf.String(), `"job_id":"`+jid.String()+`"`) || !strings.Contains(logBuf.String(), `"state":"PAUSED"`) {
		t.Fatalf("PAUSE log missing job_id/PAUSED: %s", logBuf.String())
	}

	// Convergent PAUSE JOB (PAUSED -> PAUSED): Changed=false, STILL runs barrier, NO event, NO audit.
	logBuf.Reset()
	recRouter.calls = nil
	res, err = l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB '"+jid.String()+"'", nil, internalcap.MintLoopbackJob())
	if err != nil || res.State != "PAUSED" || res.Changed {
		t.Fatalf("convergent PAUSE JOB = (%+v, %v), want {PAUSED false}", res, err)
	}
	if len(recRouter.calls) != 1 || recRouter.calls[0].target != (StopOneJob{JobID: jid, StopSeq: 1}) {
		t.Fatalf("convergent PAUSE barrier calls = %+v, want 1 call with stopSeq=1", recRouter.calls)
	}
	if countEventLines(logBuf.String(), "job_state_changed") != 0 || countEventLines(logBuf.String(), "audit") != 0 {
		t.Fatalf("convergent PAUSE must emit no event or audit: %s", logBuf.String())
	}

	// RESUME JOB (PAUSED -> RUNNING): Changed=true, event, audit.job_id.
	logBuf.Reset()
	res, err = l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "RESUME JOB '"+jid.String()+"'", nil, internalcap.MintLoopbackJob())
	if err != nil || res.State != "RUNNING" || !res.Changed {
		t.Fatalf("RESUME JOB = (%+v, %v), want {RUNNING true}", res, err)
	}
	jobAfterResume := mustSingleDDLJob(t, coord, jid)
	if jobAfterResume.Record.StopSeq != 2 {
		t.Fatalf("StopSeq after RESUME = %d, want 2", jobAfterResume.Record.StopSeq)
	}
	if countEventLines(logBuf.String(), "job_state_changed") != 1 || countEventLines(logBuf.String(), "audit") != 1 {
		t.Fatalf("RESUME logs unexpected: %s", logBuf.String())
	}

	// Convergent RESUME JOB (RUNNING -> RUNNING): Changed=false, NO event, NO audit.
	logBuf.Reset()
	res, err = l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "RESUME JOB '"+jid.String()+"'", nil, internalcap.MintLoopbackJob())
	if err != nil || res.State != "RUNNING" || res.Changed {
		t.Fatalf("convergent RESUME JOB = (%+v, %v), want {RUNNING false}", res, err)
	}
	if countEventLines(logBuf.String(), "job_state_changed") != 0 || countEventLines(logBuf.String(), "audit") != 0 {
		t.Fatalf("convergent RESUME must emit no event or audit: %s", logBuf.String())
	}

	// KILL JOB (RUNNING -> KILLED): Changed=true, terminal barrier MaxUint64, event, audit.job_id.
	logBuf.Reset()
	recRouter.calls = nil
	res, err = l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+jid.String()+"'", nil, internalcap.MintLoopbackJob())
	if err != nil || res.State != "KILLED" || !res.Changed {
		t.Fatalf("KILL JOB = (%+v, %v), want {KILLED true}", res, err)
	}
	if len(recRouter.calls) != 1 || recRouter.calls[0].target != (StopOneJob{JobID: jid, StopSeq: math.MaxUint64}) {
		t.Fatalf("KILL barrier calls = %+v, want 1 call with MaxUint64", recRouter.calls)
	}
	if countEventLines(logBuf.String(), "job_state_changed") != 1 || countEventLines(logBuf.String(), "audit") != 1 {
		t.Fatalf("KILL logs unexpected: %s", logBuf.String())
	}
	if !strings.Contains(logBuf.String(), `"job_id":"`+jid.String()+`"`) || !strings.Contains(logBuf.String(), `"state":"KILLED"`) {
		t.Fatalf("KILL log missing job_id/KILLED: %s", logBuf.String())
	}
	killedJob := mustSingleDDLJob(t, coord, jid)
	if killedJob.Header.IsSome() {
		t.Fatalf("KILL left PendingDDL header on table: %+v", killedJob.Header)
	}
	if killedJob.Record.StopSeq != 3 {
		t.Fatalf("StopSeq after KILL = %d, want 3", killedJob.Record.StopSeq)
	}
	stKilled, ok := killedJob.Record.Status.(jobfmt.StatusKilled)
	if !ok || stKilled.FinishedAt <= 0 || stKilled.FinishedAt == math.MaxInt64 {
		t.Fatalf("KILL FinishedAt = %+v, want real commit time", killedJob.Record.Status)
	}

	// Convergent KILL JOB (KILLED -> KILLED): Changed=false, STILL runs barrier, NO event, NO audit.
	logBuf.Reset()
	recRouter.calls = nil
	res, err = l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+jid.String()+"'", nil, internalcap.MintLoopbackJob())
	if err != nil || res.State != "KILLED" || res.Changed {
		t.Fatalf("convergent KILL JOB = (%+v, %v), want {KILLED false}", res, err)
	}
	if len(recRouter.calls) != 1 || recRouter.calls[0].target != (StopOneJob{JobID: jid, StopSeq: math.MaxUint64}) {
		t.Fatalf("convergent KILL barrier calls = %+v, want 1 call with MaxUint64", recRouter.calls)
	}
	if countEventLines(logBuf.String(), "job_state_changed") != 0 || countEventLines(logBuf.String(), "audit") != 0 {
		t.Fatalf("convergent KILL must emit no event or audit: %s", logBuf.String())
	}

	// Invalid transitions on KILLED.
	for _, verb := range []string{"PAUSE JOB", "RESUME JOB"} {
		_, err = l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, verb+" '"+jid.String()+"'", nil, internalcap.MintLoopbackJob())
		wantReason(t, verb+" on KILLED", err, reasons.InvalidState)
	}

	// Finalize emits job_state_changed(SUCCEEDED); PAUSE/KILL fail INVALID_STATE; RESUME is no-op SUCCEEDED.
	jidOK := startAddIndexForTest(t, l, "t", "k")
	okJob := mustSingleDDLJob(t, coord, jidOK)
	if _, err := coord.PromoteDDLJob(t.Context(), jidOK, okJob.Spec.TableID, catalog.StageDeleteOnly); err != nil {
		t.Fatal(err)
	}
	logBuf.Reset()
	if _, err := coord.FinalizeDDLJob(t.Context(), jidOK, okJob.Spec.TableID, 0); err != nil {
		t.Fatal(err)
	}
	if countEventLines(logBuf.String(), "job_state_changed") != 1 || !strings.Contains(logBuf.String(), `"state":"SUCCEEDED"`) {
		t.Fatalf("FinalizeDDLJob log missing SUCCEEDED event: %s", logBuf.String())
	}
	for _, verb := range []string{"PAUSE JOB", "KILL JOB"} {
		_, err = l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, verb+" '"+jidOK.String()+"'", nil, internalcap.MintLoopbackJob())
		wantReason(t, verb+" on SUCCEEDED", err, reasons.InvalidState)
	}
	logBuf.Reset()
	res, err = l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "RESUME JOB '"+jidOK.String()+"'", nil, internalcap.MintLoopbackJob())
	if err != nil || res.State != "SUCCEEDED" || res.Changed {
		t.Fatalf("RESUME on SUCCEEDED = (%+v, %v), want {SUCCEEDED false}", res, err)
	}
	if countEventLines(logBuf.String(), "job_state_changed") != 0 || countEventLines(logBuf.String(), "audit") != 0 {
		t.Fatalf("RESUME on SUCCEEDED must emit no event or audit: %s", logBuf.String())
	}

	// FailDDLJob emits job_failed (NOT job_state_changed); PAUSE/RESUME/KILL fail INVALID_STATE.
	jidFail := startAddIndexForTest(t, l, "t", "k2")
	failJob := mustSingleDDLJob(t, coord, jidFail)
	logBuf.Reset()
	if _, err := coord.FailDDLJob(t.Context(), jidFail, failJob.Spec.TableID, reasons.InvalidValue, "boom"); err != nil {
		t.Fatal(err)
	}
	if countEventLines(logBuf.String(), "job_failed") != 1 || countEventLines(logBuf.String(), "job_state_changed") != 0 {
		t.Fatalf("FailDDLJob log = %s, want 1 job_failed and 0 job_state_changed", logBuf.String())
	}
	for _, verb := range []string{"PAUSE JOB", "RESUME JOB", "KILL JOB"} {
		_, err = l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, verb+" '"+jidFail.String()+"'", nil, internalcap.MintLoopbackJob())
		wantReason(t, verb+" on DDL FAILED", err, reasons.InvalidState)
	}

	// StatementShape redacts UUID literal.
	parsed, perr := syntax.Parse("PAUSE JOB '" + jid.String() + "'")
	if perr != nil {
		t.Fatal(perr)
	}
	if got := syntax.StatementShape(parsed).String(); got != "PAUSE JOB ?" {
		t.Fatalf("StatementShape = %q, want %q", got, "PAUSE JOB ?")
	}
}

type procShard struct {
	Shard
	proc *Processor
}

func (s procShard) Processor() (*Processor, bool) { return s.proc, s.proc != nil }

type twoJobRouter struct {
	ShardRouter
	meta   Shard
	global Shard
	data   []Shard
}

func (r *twoJobRouter) Meta() Shard         { return r.meta }
func (r *twoJobRouter) Global() Shard       { return r.global }
func (r *twoJobRouter) DataShards() []Shard { return r.data }

func TestControlJobTwoShardMetaAndGlobalLookup(t *testing.T) {
	globalProc := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	tenantProc := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	e := newMultiEnv(t)
	e.ddl(step("CREATE SCHEMA ms"), step("CREATE TABLE ms.t (id INT64, k INT64, PRIMARY KEY (id))"))
	e.query.router = &twoJobRouter{
		ShardRouter: e.router,
		meta:        procShard{Shard: e.router.meta, proc: e.query},
		global:      procShard{Shard: e.router.global, proc: globalProc},
		data:        []Shard{procShard{Shard: e.router.dataShards[0], proc: tenantProc}},
	}
	metaProc := e.query
	defer func() { metaProc.router = e.router }()

	metaJobID := startAddIndexForTest(t, metaProc, "ms.t", "k")
	batch(t, globalProc, step("CREATE TABLE g_tbl (id INT64, k INT64, PRIMARY KEY (id))"))
	globalJobID := startAddIndexForTest(t, globalProc, "g_tbl", "k")
	tenantOnlyID, _ := ids.JobIDFromBytes([]byte{0x01, 0x93, 0xa4, 0xb2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x33})
	putDirectJob(t, tenantProc, jobfmt.JobRecord{
		ID:            tenantOnlyID,
		Statement:     "START JOB ALTER TABLE ms.t ADD INDEX (k)",
		Status:        jobfmt.StatusRunning{},
		StartedAt:     1,
		ProcessedRows: 0,
		StopSeq:       0,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Credential: jobfmt.NoCredential{}, Roles: nil},
		Spec:          jobfmt.DDLJobSpec{NamespaceID: 1, TableID: 1, CatalogVersion: 1},
	})
	missingID, _ := ids.JobIDFromBytes([]byte{0x01, 0x93, 0xa4, 0xb2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x44})

	// Non-tenant lookup never fans out to Tenant Shards.
	_, err := metaProc.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB '"+tenantOnlyID.String()+"'", nil, internalcap.MintLoopbackJob())
	wantReason(t, "tenant job omitted tenant", err, reasons.ObjectNotFound)

	// Found on Global even when Meta is LEADER_UNAVAILABLE.
	origMetaJ := metaProc.journal
	metaProc.journal = &jobHookJournal{
		Journal: origMetaJ,
		readLSNFn: func(context.Context) (logentry.LSN, error) {
			return 0, dberr.New(reasons.LeaderUnavailable, "meta down")
		},
	}
	res, err := metaProc.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB '"+globalJobID.String()+"'", nil, internalcap.MintLoopbackJob())
	metaProc.journal = origMetaJ
	if err != nil || res.State != "PAUSED" || !res.Changed {
		t.Fatalf("Global job with Meta down = (%+v, %v), want {PAUSED true}", res, err)
	}

	// Found on Meta even when Global is LEADER_UNAVAILABLE.
	origGlobalJ := globalProc.journal
	globalProc.journal = &jobHookJournal{
		Journal: origGlobalJ,
		readLSNFn: func(context.Context) (logentry.LSN, error) {
			return 0, dberr.New(reasons.LeaderUnavailable, "global down")
		},
	}
	res, err = metaProc.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB '"+metaJobID.String()+"'", nil, internalcap.MintLoopbackJob())
	if err != nil || res.State != "PAUSED" || !res.Changed {
		t.Fatalf("Meta job with Global down = (%+v, %v), want {PAUSED true}", res, err)
	}

	// Absent on Meta and Global returns LEADER_UNAVAILABLE -> MUST return LEADER_UNAVAILABLE (not OBJECT_NOT_FOUND).
	_, err = metaProc.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB '"+missingID.String()+"'", nil, internalcap.MintLoopbackJob())
	wantReason(t, "absent on Meta with Global down", err, reasons.LeaderUnavailable)
	globalProc.journal = origGlobalJ

	// Absent on BOTH Meta and Global -> OBJECT_NOT_FOUND.
	_, err = metaProc.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB '"+missingID.String()+"'", nil, internalcap.MintLoopbackJob())
	wantReason(t, "absent on both Meta and Global", err, reasons.ObjectNotFound)
}

func TestControlJobAuthVisibilityAndMigrationFallback(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE SCHEMA s1"),
		step("CREATE SCHEMA s2"),
		step("CREATE TABLE s1.t (id INT64, k INT64, PRIMARY KEY (id))"),
		step("CREATE ROLE r_s1"),
		step("GRANT ALTER ON SCHEMA s1 TO r_s1"),
		step("CREATE ROLE r_s2"),
		step("GRANT ALTER ON SCHEMA s2 TO r_s2"),
		step("CREATE ROLE r_jobs_sel"),
		step("GRANT SELECT ON TABLE system.jobs TO r_jobs_sel"),
		step("CREATE ROLE r_s1_vis"),
		step("GRANT ALTER ON SCHEMA s1 TO r_s1_vis"),
		step("GRANT SELECT ON TABLE system.jobs TO r_s1_vis"),
		step("CREATE ROLE r_drop"),
		step("GRANT DROP ON SCHEMA s1 TO r_drop"),
	)
	mintJobCap := func(role, tok string, seed byte) auth.JobCap {
		t.Helper()
		_, lp := mintNamedToken(t, l, role, tok, seed)
		jc, err := auth.AuthorizeJob(lp, tenant.Key{})
		if err != nil {
			t.Fatal(err)
		}
		return jc
	}
	mintCatCap := func(role, tok string, seed byte) auth.CatalogTxCap {
		t.Helper()
		_, lp := mintNamedToken(t, l, role, tok, seed)
		cc, err := auth.AuthorizeCatalogTx(lp)
		if err != nil {
			t.Fatal(err)
		}
		return cc
	}
	capS1 := mintJobCap("r_s1", "tok_s1", 81)
	capS2 := mintJobCap("r_s2", "tok_s2", 82)
	capMon := mintJobCap("monitor", "tok_mon", 83)
	capSel := mintJobCap("r_jobs_sel", "tok_sel", 84)
	capS1Vis := mintJobCap("r_s1_vis", "tok_s1_vis", 85)
	capReadAll := mintJobCap("read_all", "tok_ra", 86)
	capDrop := mintCatCap("r_drop", "tok_drop", 87)

	userJob := startAddIndexForTest(t, l, "s1.t", "k")
	missingID := "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8099"

	// Existence-hiding: callers without control priv and without system.jobs SELECT get OBJECT_NOT_FOUND.
	for _, tc := range []struct {
		name string
		cap  auth.JobCap
	}{
		{"other schema ALTER", capS2},
		{"read_all", capReadAll},
	} {
		_, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB '"+userJob.String()+"'", nil, tc.cap)
		wantReason(t, tc.name+" on existing job", err, reasons.ObjectNotFound)
	}
	// Callers with system.jobs SELECT (monitor or explicit grant) get PERMISSION_DENIED on existing job, OBJECT_NOT_FOUND on missing.
	for _, tc := range []struct {
		name string
		cap  auth.JobCap
	}{
		{"monitor", capMon},
		{"SELECT system.jobs", capSel},
	} {
		_, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB '"+userJob.String()+"'", nil, tc.cap)
		wantReason(t, tc.name+" on existing job", err, reasons.PermissionDenied)
		_, err = l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB '"+missingID+"'", nil, tc.cap)
		wantReason(t, tc.name+" on missing job", err, reasons.ObjectNotFound)
	}
	// Schema ALTER holder without system.jobs SELECT succeeds!
	res, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB '"+userJob.String()+"'", nil, capS1)
	if err != nil || res.State != "PAUSED" || !res.Changed {
		t.Fatalf("ALTER s1 holder PAUSE JOB = (%+v, %v), want {PAUSED true}", res, err)
	}

	// DROP TABLE/SCHEMA without CASCADE fails with JOB_IN_PROGRESS + metadata.jobId.
	_, _, err = l.ExecuteCatalogTx(t.Context(), []Step{step("DROP TABLE s1.t")}, nil, nil)
	wantJobInProgress(t, "DROP TABLE without CASCADE", err, userJob.String())
	_, _, err = l.ExecuteCatalogTx(t.Context(), []Step{step("DROP SCHEMA s1")}, nil, nil)
	wantJobInProgress(t, "DROP SCHEMA without CASCADE", err, userJob.String())

	// Non-empty schema without any active job still fails with DEPENDENTS_EXIST.
	batch(t, l, step("CREATE TABLE s2.plain (id INT64, PRIMARY KEY (id))"))
	_, _, err = l.ExecuteCatalogTx(t.Context(), []Step{step("DROP SCHEMA s2")}, nil, nil)
	wantReason(t, "DROP SCHEMA without job", err, reasons.DependentsExist)

	// Mark userJob as OriginMigration: non-admin cannot control it or DROP CASCADE it!
	coord := NewJobCoordinator(l)
	migMeta := mustSingleDDLJob(t, coord, userJob)
	migRec := migMeta.Record
	migRec.Owner.Origin = jobfmt.OriginMigration{Version: 1}
	putDirectJob(t, l, migRec)

	_, err = l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+userJob.String()+"'", nil, capS1)
	wantReason(t, "ALTER s1 on OriginMigration hidden", err, reasons.ObjectNotFound)
	_, err = l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+userJob.String()+"'", nil, capS1Vis)
	wantReason(t, "ALTER s1 + system.jobs SELECT on OriginMigration", err, reasons.PermissionDenied)

	_, _, err = l.ExecuteBatch(t.Context(), Batch{Steps: []Step{step("DROP TABLE s1.t CASCADE")}, Auth: CatalogBatch(capDrop)})
	wantReason(t, "non-admin DROP TABLE CASCADE on OriginMigration", err, reasons.PermissionDenied)
	_, _, err = l.ExecuteBatch(t.Context(), Batch{Steps: []Step{step("DROP SCHEMA s1 CASCADE")}, Auth: CatalogBatch(capDrop)})
	wantReason(t, "non-admin DROP SCHEMA CASCADE on OriginMigration", err, reasons.PermissionDenied)

	// Admin DROP SCHEMA CASCADE kills the OriginMigration job and drops s1.
	var logBuf bytes.Buffer
	l.logger = logging.New(&logBuf, slog.LevelInfo)
	recRouter := &barrierRecordingRouter{ShardRouter: l.router}
	l.router = recRouter
	batch(t, l, step("DROP SCHEMA s1 CASCADE"))
	if len(recRouter.calls) != 1 || recRouter.calls[0].target != (StopOneJob{JobID: userJob, StopSeq: math.MaxUint64}) {
		t.Fatalf("DROP SCHEMA CASCADE barrier calls = %+v, want 1 call with MaxUint64", recRouter.calls)
	}
	if countEventLines(logBuf.String(), "job_state_changed") != 1 || !strings.Contains(logBuf.String(), `"state":"KILLED"`) {
		t.Fatalf("DROP SCHEMA CASCADE log missing KILLED event: %s", logBuf.String())
	}

	// Dropped schema on finished OriginUser job falls back to admin.
	finishedUser := migRec
	finishedUser.ID, _ = ids.JobIDFromBytes([]byte{0x01, 0x93, 0xa4, 0xb2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x88})
	finishedUser.Owner.Origin = jobfmt.OriginUser{}
	finishedUser.Status = jobfmt.StatusSucceeded{FinishedAt: ids.EpochMicros(l.now().UnixMicro())}
	putDirectJob(t, l, finishedUser)
	_, err = l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "RESUME JOB '"+finishedUser.ID.String()+"'", nil, capS1)
	wantReason(t, "dropped schema falls back to admin (hidden)", err, reasons.ObjectNotFound)
	_, err = l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "RESUME JOB '"+finishedUser.ID.String()+"'", nil, capS1Vis)
	wantReason(t, "dropped schema falls back to admin (visible)", err, reasons.PermissionDenied)
}

func TestControlJobDiskFullRules(t *testing.T) {
	var full atomic.Bool
	l, _ := startWithDiskFull(t, &full, true)
	batch(t, l, step("CREATE TABLE df (id INT64, k INT64, PRIMARY KEY (id))"))
	jid := startAddIndexForTest(t, l, "df", "k")

	// Enter DISK_FULL on both processor and adjudicator.
	full.Store(true)

	// RESUME JOB on RUNNING (no-op) must be rejected with DISK_FULL.
	_, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "RESUME JOB '"+jid.String()+"'", nil, internalcap.MintLoopbackJob())
	wantReason(t, "no-op RESUME JOB during DISK_FULL", err, reasons.DiskFull)

	// PAUSE JOB during DISK_FULL is admitted!
	res, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB '"+jid.String()+"'", nil, internalcap.MintLoopbackJob())
	if err != nil || res.State != "PAUSED" || !res.Changed {
		t.Fatalf("PAUSE JOB during DISK_FULL = (%+v, %v), want {PAUSED true}", res, err)
	}

	// RESUME JOB on PAUSED during DISK_FULL is rejected with DISK_FULL!
	_, err = l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "RESUME JOB '"+jid.String()+"'", nil, internalcap.MintLoopbackJob())
	wantReason(t, "RESUME PAUSED JOB during DISK_FULL", err, reasons.DiskFull)

	// KILL JOB during DISK_FULL (including AbortOnlineDDL Meta commit!) is admitted!
	res, err = l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+jid.String()+"'", nil, internalcap.MintLoopbackJob())
	if err != nil || res.State != "KILLED" || !res.Changed {
		t.Fatalf("KILL JOB during DISK_FULL = (%+v, %v), want {KILLED true}", res, err)
	}
}

type metaVersionHookRouter struct {
	ShardRouter
	onMetaVersion func(call int)
	calls         int
}

func (r *metaVersionHookRouter) MetaCatalogVersion(ctx context.Context) (logentry.LSN, error) {
	r.calls++
	if r.onMetaVersion != nil {
		r.onMetaVersion(r.calls)
	}
	return r.ShardRouter.MetaCatalogVersion(ctx)
}

type conflictThenAloneAdjudicator struct {
	Adjudicator
	conflictsLeft atomic.Int32
	aloneCalls    atomic.Int32
}

func (a *conflictThenAloneAdjudicator) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	if a.conflictsLeft.Add(-1) >= 0 {
		return commitrequest.Answer{
			Kind:   commitrequest.Aborted,
			Reason: commitrequest.Conflict,
			LSN:    logentry.LSN(req.BaseCatalogVersion),
		}, nil
	}
	return a.Adjudicator.Commit(ctx, req)
}

func (a *conflictThenAloneAdjudicator) Alone(ctx context.Context) (Alone, error) {
	a.aloneCalls.Add(1)
	return a.Adjudicator.Alone(ctx)
}

func readJobRecordDirect(t *testing.T, p *Processor, jid ids.JobID) jobfmt.JobRecord {
	t.Helper()
	v, err := p.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	raw, found, err := v.Get(keyspace.JobKey(jid))
	if err != nil || !found {
		t.Fatalf("job %s direct read = (found=%t, err=%v), want found", jid, found, err)
	}
	rec, err := jobfmt.DecodeJobRecord(raw)
	if err != nil {
		t.Fatal(err)
	}
	return rec
}

func TestControlJobNonTenantMinCatalogVersion(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l, step("CREATE TABLE mv (id INT64, k INT64, PRIMARY KEY (id))"))
	jid := startAddIndexForTest(t, l, "mv", "k")
	committed, err := l.router.MetaCatalogVersion(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	futureCtx := WithMinCatalogVersion(t.Context(), uint64(committed)+100)
	for _, verb := range []string{"PAUSE JOB", "KILL JOB"} {
		_, err := l.ControlJob(futureCtx, tenant.Key{}, fencetoken.Digest{}, verb+" '"+jid.String()+"'", nil, internalcap.MintLoopbackJob())
		wantReason(t, "non-tenant "+verb+" with future min catalog version", err, reasons.InvalidValue)
	}
}

func TestControlJobAndDropCascadeEmitEventBeforeBarrierAndRecoverUnknown(t *testing.T) {
	var logBuf bytes.Buffer
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	l.logger = logging.New(&logBuf, slog.LevelInfo)
	errBarrier := errors.New("barrier failed")
	recRouter := &barrierRecordingRouter{ShardRouter: l.router, err: errBarrier}
	l.router = recRouter

	batch(t, l,
		step("CREATE TABLE eb (id INT64, k INT64, PRIMARY KEY (id))"),
		step("CREATE SCHEMA s_eb"),
		step("CREATE TABLE s_eb.t1 (id INT64, k INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE s_eb.t2 (id INT64, k INT64, PRIMARY KEY (id))"),
	)
	jid := startAddIndexForTest(t, l, "eb", "k")

	// PAUSE fails at barrier yet still emits job_state_changed(PAUSED).
	logBuf.Reset()
	recRouter.calls = nil
	_, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB '"+jid.String()+"'", nil, internalcap.MintLoopbackJob())
	if !errors.Is(err, errBarrier) {
		t.Fatalf("PAUSE err = %v, want %v", err, errBarrier)
	}
	if countEventLines(logBuf.String(), "job_state_changed") != 1 || !strings.Contains(logBuf.String(), `"state":"PAUSED"`) {
		t.Fatalf("PAUSE with failing barrier lost event: %s", logBuf.String())
	}

	// KILL fails at barrier yet still emits job_state_changed(KILLED).
	logBuf.Reset()
	recRouter.calls = nil
	_, err = l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+jid.String()+"'", nil, internalcap.MintLoopbackJob())
	if !errors.Is(err, errBarrier) {
		t.Fatalf("KILL err = %v, want %v", err, errBarrier)
	}
	if countEventLines(logBuf.String(), "job_state_changed") != 1 || !strings.Contains(logBuf.String(), `"state":"KILLED"`) {
		t.Fatalf("KILL with failing barrier lost event: %s", logBuf.String())
	}

	// Multi-job DROP SCHEMA CASCADE emits BOTH events and runs BOTH barriers despite errors.
	jid1 := startAddIndexForTest(t, l, "s_eb.t1", "k")
	jid2 := startAddIndexForTest(t, l, "s_eb.t2", "k")
	logBuf.Reset()
	recRouter.calls = nil
	_, _, err = l.ExecuteCatalogTx(t.Context(), []Step{step("DROP SCHEMA s_eb CASCADE")}, nil, nil)
	if !errors.Is(err, errBarrier) {
		t.Fatalf("DROP SCHEMA CASCADE err = %v, want %v", err, errBarrier)
	}
	if got := len(recRouter.calls); got != 2 {
		t.Fatalf("DROP SCHEMA CASCADE barrier calls = %d (%+v), want 2", got, recRouter.calls)
	}
	if !strings.Contains(logBuf.String(), `"job_id":"`+jid1.String()+`"`) || !strings.Contains(logBuf.String(), `"job_id":"`+jid2.String()+`"`) {
		t.Fatalf("DROP SCHEMA CASCADE missing killed job events: %s", logBuf.String())
	}
	if got := countEventLines(logBuf.String(), "job_state_changed"); got != 2 {
		t.Fatalf("DROP SCHEMA CASCADE job_state_changed count = %d, want 2: %s", got, logBuf.String())
	}

	// commitrequest.Unknown buffers job_state_changed in pendingAudits and flushes on apply.
	logBuf.Reset()
	s, err := l.confirmedSnapshot(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	tx := l.newTxWithShared(s, nil, newRequest(t.Context(), tenant.Key{}))
	if err := tx.Put(keyspace.JobKey(jid), []byte("placeholder")); err != nil {
		t.Fatal(err)
	}
	ticket := logentry.NewTicket(1, 999)
	_, err = l.commitCatalog(t.Context(), tx, func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
		return commitrequest.Answer{
			Kind:   commitrequest.Unknown,
			Ticket: ticket,
			Err:    context.Canceled,
		}, nil
	}, commitrequest.DiskFullAllowInternal, nil, commitEffects{events: []jobEvent{jobStateChangedEvent{id: jid, kind: jobfmt.JobKindDDL, state: jobfmt.JobStateKilled}}})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Unknown commitCatalog err = %v, want context.Canceled", err)
	}
	if countEventLines(logBuf.String(), "job_state_changed") != 0 {
		t.Fatalf("job_state_changed emitted before pendingAudits.Flush: %s", logBuf.String())
	}
	l.pendingAudits.Flush(ticket.LSN())
	l.pendingAudits.Flush(ticket.LSN())
	if got := countEventLines(logBuf.String(), "job_state_changed"); got != 1 || !strings.Contains(logBuf.String(), `"state":"KILLED"`) {
		t.Fatalf("job_state_changed after pendingAudits.Flush = %d, want 1: %s", got, logBuf.String())
	}
}

func TestDropTableCascadeIdempotencyReplayEnforcesBarrier(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	errBarrier := errors.New("replay barrier failed")
	recRouter := &barrierRecordingRouter{ShardRouter: l.router, err: errBarrier}
	l.router = recRouter

	batch(t, l, step("CREATE TABLE rep (id INT64, k INT64, PRIMARY KEY (id))"))
	jid := startAddIndexForTest(t, l, "rep", "k")

	var stored []byte
	var replayed bool
	makeKey := func() *Idempotency {
		replayed = false
		return &Idempotency{
			Key:  "drop-cascade-key",
			TTL:  time.Hour,
			Hash: [32]byte{0x42},
			Response: func() ([]byte, error) {
				stored = []byte("ok-drop")
				return stored, nil
			},
			Replay: func(b []byte) error {
				if !bytes.Equal(b, stored) {
					return fmt.Errorf("replay got %q, want %q", b, stored)
				}
				replayed = true
				return nil
			},
		}
	}

	// Attempt 1: commits DROP TABLE CASCADE, then fails at barrier.
	_, _, err := l.ExecuteCatalogTx(t.Context(), []Step{step("DROP TABLE rep CASCADE")}, nil, makeKey())
	if !errors.Is(err, errBarrier) {
		t.Fatalf("attempt 1 err = %v, want %v", err, errBarrier)
	}
	if len(recRouter.calls) != 1 || recRouter.calls[0].target != (StopOneJob{JobID: jid, StopSeq: math.MaxUint64}) {
		t.Fatalf("attempt 1 barrier calls = %+v, want 1 call for %s", recRouter.calls, jid)
	}

	// Attempt 2 (replay while barrier still fails): MUST run barrier and fail (NOT return success).
	recRouter.calls = nil
	_, _, err = l.ExecuteCatalogTx(t.Context(), []Step{step("DROP TABLE rep CASCADE")}, nil, makeKey())
	if !errors.Is(err, errBarrier) {
		t.Fatalf("attempt 2 replay err = %v, want %v", err, errBarrier)
	}
	if replayed {
		t.Fatal("attempt 2 returned replayed success while stop barrier failed")
	}
	if len(recRouter.calls) != 1 || recRouter.calls[0].target != (StopAllJobs{}) || recRouter.calls[0].commitLSN == 0 {
		t.Fatalf("attempt 2 barrier calls = %+v, want 1 call with MaxUint64 and non-zero commitLSN", recRouter.calls)
	}

	// Attempt 3 (barrier healed): runs barrier and returns replayed success.
	recRouter.err = nil
	recRouter.calls = nil
	_, _, err = l.ExecuteCatalogTx(t.Context(), []Step{step("DROP TABLE rep CASCADE")}, nil, makeKey())
	if err != nil {
		t.Fatalf("attempt 3 replay err = %v, want nil", err)
	}
	if !replayed {
		t.Fatal("attempt 3 did not replay response")
	}
	if len(recRouter.calls) != 1 || recRouter.calls[0].target != (StopAllJobs{}) || recRouter.calls[0].commitLSN == 0 {
		t.Fatalf("attempt 3 barrier calls = %+v, want 1 call with MaxUint64 and non-zero commitLSN", recRouter.calls)
	}
}

// replayKey returns the idempotency key of one attempt, and reports whether the
// attempt replayed the stored response.
func replayKey(key string) (*Idempotency, *bool) {
	replayed := new(false)
	return &Idempotency{
		Key:      key,
		TTL:      time.Hour,
		Hash:     [32]byte{0x51},
		Response: func() ([]byte, error) { return []byte(key), nil },
		Replay: func([]byte) error {
			*replayed = true
			return nil
		},
	}, replayed
}

func TestDropIdempotencyReplayBarrierOnlyAfterCascade(t *testing.T) {
	for _, tc := range []struct {
		name string
		sql  string
		want []StopBarrierTarget
	}{
		{"DROP TABLE without CASCADE", "DROP TABLE rs.t", nil},
		{"DROP SCHEMA CASCADE", "DROP SCHEMA rs CASCADE", []StopBarrierTarget{StopAllJobs{}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
			batch(t, l, step("CREATE SCHEMA rs"), step("CREATE TABLE rs.t (id INT64, PRIMARY KEY (id))"))
			recRouter := &barrierRecordingRouter{ShardRouter: l.router}
			l.router = recRouter

			key, _ := replayKey("drop-replay-key")
			if _, _, err := l.ExecuteCatalogTx(t.Context(), []Step{step(tc.sql)}, nil, key); err != nil {
				t.Fatal(err)
			}
			recRouter.calls = nil
			key, replayed := replayKey("drop-replay-key")
			if _, _, err := l.ExecuteCatalogTx(t.Context(), []Step{step(tc.sql)}, nil, key); err != nil || !*replayed {
				t.Fatalf("replay = (replayed=%t, err=%v), want (true, nil)", *replayed, err)
			}
			var got []StopBarrierTarget
			for _, c := range recRouter.calls {
				got = append(got, c.target)
			}
			if !slices.Equal(got, tc.want) {
				t.Fatalf("replay barrier targets = %#v, want %#v", got, tc.want)
			}
		})
	}
}

func TestControlJobTenantScopeRejectsDDLJobSpec(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l, step("CREATE TENANT TYPE tk_string AS STRING"))
	tn, err := tkString(l, "acme")
	if err != nil {
		t.Fatal(err)
	}
	ddlOnTenantID, _ := ids.JobIDFromBytes([]byte{0x01, 0x93, 0xa4, 0xb2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x55})
	putDirectJob(t, l, jobfmt.JobRecord{
		ID:            ddlOnTenantID,
		Statement:     "START JOB ALTER TABLE t ADD INDEX (k)",
		Status:        jobfmt.StatusRunning{},
		StartedAt:     1,
		ProcessedRows: 0,
		StopSeq:       0,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Credential: jobfmt.NoCredential{}, Roles: nil},
		Spec:          jobfmt.DDLJobSpec{NamespaceID: 1, TableID: 1, CatalogVersion: 1},
	})
	_, err = l.ControlJob(t.Context(), tn, fencetoken.Digest{}, "KILL JOB '"+ddlOnTenantID.String()+"'", nil, internalcap.MintLoopbackJob())
	wantReason(t, "tenant-scoped KILL JOB on DDLJobSpec", err, reasons.ObjectNotFound)
}

func TestControlJobGlobalEntryMetaProcessorUnavailable(t *testing.T) {
	globalProc := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	e := newMultiEnv(t)
	e.ddl(step("CREATE SCHEMA gm"), step("CREATE TABLE gm.t (id INT64, k INT64, PRIMARY KEY (id))"))
	metaJobID := startAddIndexForTest(t, e.query, "gm.t", "k")

	origGlobalRouter := globalProc.router
	origGlobalShared := globalProc.sharedRefs
	globalProc.router = &twoJobRouter{
		ShardRouter: e.router,
		meta:        procShard{Shard: e.router.meta, proc: nil},
		global:      procShard{Shard: e.router.global, proc: globalProc},
		data:        []Shard{procShard{Shard: e.router.dataShards[0], proc: globalProc}},
	}
	globalProc.sharedRefs = e.query.sharedRefs
	defer func() {
		globalProc.router = origGlobalRouter
		globalProc.sharedRefs = origGlobalShared
	}()

	_, err := globalProc.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB '"+metaJobID.String()+"'", nil, internalcap.MintLoopbackJob())
	wantReason(t, "Global entry with Meta processor unavailable", err, reasons.LeaderUnavailable)
}

func TestControlJobZeroUUIDReturnsObjectNotFound(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	_, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '00000000-0000-0000-0000-000000000000'", nil, internalcap.MintLoopbackJob())
	wantReason(t, "KILL JOB zero UUID", err, reasons.ObjectNotFound)
}

func TestDropTableCascadeStampsKilledJobAndIncrementsStopSeq(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l, step("CREATE TABLE st (id INT64, k INT64, PRIMARY KEY (id))"))
	jid := startAddIndexForTest(t, l, "st", "k")
	before := readJobRecordDirect(t, l, jid)
	batch(t, l, step("DROP TABLE st CASCADE"))
	after := readJobRecordDirect(t, l, jid)
	stKilled, ok := after.Status.(jobfmt.StatusKilled)
	if !ok {
		t.Fatalf("DROP TABLE CASCADE status = %T, want StatusKilled", after.Status)
	}
	if stKilled.FinishedAt <= 0 || stKilled.FinishedAt == math.MaxInt64 {
		t.Fatalf("DROP TABLE CASCADE FinishedAt = %d, want real commit time in (0, MaxInt64)", stKilled.FinishedAt)
	}
	if after.StopSeq != before.StopSeq+1 {
		t.Fatalf("DROP TABLE CASCADE StopSeq = %d, want %d", after.StopSeq, before.StopSeq+1)
	}
}

func TestDropCascadeMigrationAdminPrivilegeReplay(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE SCHEMA s_mig"),
		step("CREATE TABLE s_mig.t (id INT64, k INT64, PRIMARY KEY (id))"),
		step("CREATE ROLE r_mig_drop"),
		step("GRANT DROP ON SCHEMA s_mig TO r_mig_drop"),
		step("GRANT admin TO r_mig_drop"),
	)
	_, lp := mintNamedToken(t, l, "r_mig_drop", "tok_mig_drop", 91)
	mintNamedToken(t, l, "admin", "tok_mig_keep_admin", 92)
	capMigDrop, err := auth.AuthorizeCatalogTx(lp)
	if err != nil {
		t.Fatal(err)
	}
	jid := startAddIndexForTest(t, l, "s_mig.t", "k")
	coord := NewJobCoordinator(l)
	migRec := mustSingleDDLJob(t, coord, jid).Record
	migRec.Owner.Origin = jobfmt.OriginMigration{Version: 1}
	putDirectJob(t, l, migRec)

	var stored []byte
	var replayed bool
	makeKey := func() *Idempotency {
		replayed = false
		return &Idempotency{
			Key:  "mig-drop-key",
			TTL:  time.Hour,
			Hash: [32]byte{0x77},
			Response: func() ([]byte, error) {
				stored = []byte("ok-mig")
				return stored, nil
			},
			Replay: func(b []byte) error {
				if !bytes.Equal(b, stored) {
					return fmt.Errorf("replay got %q, want %q", b, stored)
				}
				replayed = true
				return nil
			},
		}
	}

	if _, _, err := l.ExecuteBatch(t.Context(), Batch{Steps: []Step{step("DROP TABLE s_mig.t CASCADE")}, Auth: CatalogBatch(capMigDrop), Key: makeKey()}); err != nil {
		t.Fatalf("initial DROP TABLE CASCADE by admin+DROP failed: %v", err)
	}
	if _, _, err := l.ExecuteBatch(t.Context(), Batch{Steps: []Step{step("DROP TABLE s_mig.t CASCADE")}, Auth: CatalogBatch(capMigDrop), Key: makeKey()}); err != nil || !replayed {
		t.Fatalf("replay before revoke = (replayed=%t, err=%v), want (true, nil)", replayed, err)
	}
	batch(t, l, step("REVOKE admin FROM r_mig_drop"))
	_, _, err = l.ExecuteBatch(t.Context(), Batch{Steps: []Step{step("DROP TABLE s_mig.t CASCADE")}, Auth: CatalogBatch(capMigDrop), Key: makeKey()})
	wantReason(t, "replay after revoking admin on OriginMigration DROP CASCADE", err, reasons.PermissionDenied)
}

func TestControlJobRevokeBeforeCommitHidesExistence(t *testing.T) {
	for _, tc := range []struct {
		name     string
		role     string
		token    string
		seed     byte
		grantSel bool
		wantErr  reasons.Error
	}{
		{"hidden without system.jobs SELECT", "r_rev_hide", "tok_rev_hide", 93, false, reasons.ObjectNotFound},
		{"visible with system.jobs SELECT", "r_rev_vis", "tok_rev_vis", 94, true, reasons.PermissionDenied},
	} {
		for _, verb := range []string{"PAUSE JOB", "RESUME JOB", "KILL JOB"} {
			t.Run(verb+" "+tc.name, func(t *testing.T) {
				l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
				steps := []Step{
					step("CREATE SCHEMA rs1"),
					step("CREATE SCHEMA rs2"),
					step("CREATE TABLE rs1.t (id INT64, k INT64, PRIMARY KEY (id))"),
					step("CREATE ROLE " + tc.role),
					step("GRANT ALTER ON SCHEMA rs1 TO " + tc.role),
					step("GRANT ALTER ON SCHEMA rs2 TO " + tc.role),
				}
				if tc.grantSel {
					steps = append(steps, step("GRANT SELECT ON TABLE system.jobs TO "+tc.role))
				}
				batch(t, l, steps...)
				_, lp := mintNamedToken(t, l, tc.role, tc.token, tc.seed)
				jc, err := auth.AuthorizeJob(lp, tenant.Key{})
				if err != nil {
					t.Fatal(err)
				}
				jid := startAddIndexForTest(t, l, "rs1.t", "k")
				if verb == "RESUME JOB" {
					if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB '"+jid.String()+"'", nil, internalcap.MintLoopbackJob()); err != nil {
						t.Fatal(err)
					}
				}
				before := readJobRecordDirect(t, l, jid)

				origRouter := l.router
				origAuthRouter := l.auth.router
				revoked := false
				hook := &metaVersionHookRouter{
					ShardRouter: origRouter,
					onMetaVersion: func(call int) {
						if call == 2 && !revoked {
							revoked = true
							batch(t, l, step("REVOKE ALTER ON SCHEMA rs1 FROM "+tc.role))
						}
					},
				}
				l.router = hook
				l.auth.router = hook
				defer func() {
					l.router = origRouter
					l.auth.router = origAuthRouter
				}()

				_, err = l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, verb+" '"+jid.String()+"'", nil, jc)
				if !revoked {
					t.Fatal("test hook did not revoke privilege before commit")
				}
				wantReason(t, tc.name, err, tc.wantErr)
				if after := readJobRecordDirect(t, l, jid); after.State() != before.State() {
					t.Fatalf("job state after the revoked %s = %s, want %s", verb, after.State(), before.State())
				}
			})
		}
	}
}

func TestDropTableCascadeRunAloneBatch(t *testing.T) {
	var logBuf bytes.Buffer
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	l.logger = logging.New(&logBuf, slog.LevelInfo)
	recRouter := &barrierRecordingRouter{ShardRouter: l.router}
	l.router = recRouter

	batch(t, l, step("CREATE TABLE ab (id INT64, k INT64, PRIMARY KEY (id))"))
	jid := startAddIndexForTest(t, l, "ab", "k")

	origAdj := l.adj
	wrapped := &conflictThenAloneAdjudicator{Adjudicator: origAdj}
	wrapped.conflictsLeft.Store(int32(concurrentRuns))
	l.adj = wrapped
	defer func() { l.adj = origAdj }()

	logBuf.Reset()
	recRouter.calls = nil
	batch(t, l, step("DROP TABLE ab CASCADE"))
	if wrapped.aloneCalls.Load() < 1 {
		t.Fatalf("aloneCalls = %d, want >= 1", wrapped.aloneCalls.Load())
	}
	if len(recRouter.calls) != 1 || recRouter.calls[0].target != (StopOneJob{JobID: jid, StopSeq: math.MaxUint64}) {
		t.Fatalf("runAloneBatch barrier calls = %+v, want 1 call for %s with MaxUint64", recRouter.calls, jid)
	}
	if countEventLines(logBuf.String(), "job_state_changed") != 1 || !strings.Contains(logBuf.String(), `"state":"KILLED"`) {
		t.Fatalf("runAloneBatch missing job_state_changed(KILLED): %s", logBuf.String())
	}
}
