package queryprocessor

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"sync/atomic"
	"testing"
	"uuid"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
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
	jobID     ids.JobID
	stopSeq   uint64
	commitLSN logentry.LSN
}

type barrierRecordingRouter struct {
	ShardRouter
	calls []barrierCall
	err   error
}

func (r *barrierRecordingRouter) AwaitJobStopBarrier(_ context.Context, jobID ids.JobID, stopSeq uint64, commitLSN logentry.LSN) error {
	r.calls = append(r.calls, barrierCall{jobID: jobID, stopSeq: stopSeq, commitLSN: commitLSN})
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
	if _, err := p.commitCatalog(t.Context(), tx, p.adj.Commit, commitrequest.DiskFullAllowInternal, nil); err != nil {
		t.Fatal(err)
	}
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
	if len(recRouter.calls) != 1 || recRouter.calls[0].jobID != jid || recRouter.calls[0].stopSeq != 1 || recRouter.calls[0].commitLSN == 0 {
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
	if len(recRouter.calls) != 1 || recRouter.calls[0].jobID != jid || recRouter.calls[0].stopSeq != 1 {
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
	if len(recRouter.calls) != 1 || recRouter.calls[0].jobID != jid || recRouter.calls[0].stopSeq != math.MaxUint64 {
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
	if len(recRouter.calls) != 1 || recRouter.calls[0].stopSeq != math.MaxUint64 {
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
	if len(recRouter.calls) != 1 || recRouter.calls[0].jobID != userJob || recRouter.calls[0].stopSeq != math.MaxUint64 {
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
