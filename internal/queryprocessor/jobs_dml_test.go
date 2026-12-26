package queryprocessor

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type dmlCaptureAdjudicator struct {
	Adjudicator
	commitFn func(context.Context, commitrequest.Request) (commitrequest.Answer, error)
}

func (a *dmlCaptureAdjudicator) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	return a.commitFn(ctx, req)
}

func parseJobIDTest(t *testing.T, s string) ids.JobID {
	t.Helper()
	id, err := ids.ParseJobID(s)
	if err != nil {
		t.Fatalf("ParseJobID(%q): %v", s, err)
	}
	return id
}

func readKV(t *testing.T, l *Processor, key []byte) ([]byte, bool) {
	t.Helper()
	v, err := l.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	val, found, err := v.Get(key)
	if err != nil {
		t.Fatal(err)
	}
	return bytes.Clone(val), found
}

func listAndRunOneDMLChunk(t *testing.T, l *Processor, maxRows int) DMLChunkOutcome {
	t.Helper()
	coord := NewJobCoordinator(l)
	tasks, err := coord.ListShardActiveDMLJobs(t.Context(), shardmap.GlobalID)
	if err != nil {
		t.Fatalf("ListShardActiveDMLJobs: %v", err)
	}
	if len(tasks) == 0 {
		t.Fatal("ListShardActiveDMLJobs returned no runnable task")
	}
	out, err := coord.ExecuteDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], maxRows)
	if err != nil {
		t.Fatalf("ExecuteDMLChunk: %v", err)
	}
	return out
}

func makeTokenJobCap(t *testing.T, l *Processor, role, tok string, seed byte, tn tenant.Key) auth.JobCap {
	t.Helper()
	_, lp := mintNamedToken(t, l, role, tok, seed)
	jc, err := auth.AuthorizeJob(lp, tn)
	if err != nil {
		t.Fatalf("AuthorizeJob(%s): %v", tok, err)
	}
	return jc
}

func makeBoundJWTJobCap(t *testing.T, l *Processor, claim, issuer, subject string, tn tenant.Key) auth.JobCap {
	t.Helper()
	iss, err := authz.ParseIssuerName(issuer)
	if err != nil {
		t.Fatal(err)
	}
	sub, err := authz.ParseSubject(subject)
	if err != nil {
		t.Fatal(err)
	}
	v, err := l.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	cat := l.catalogs.Take(v.CatalogVersion())
	snap, serr := cat.Auth(v.Scan)
	l.catalogs.Release(cat)
	_ = v.Close()
	if serr != nil {
		t.Fatal(serr)
	}
	list := snap.IssuersByClaim(claim)
	if len(list) != 1 {
		t.Fatalf("expected 1 issuer for %s, got %d", claim, len(list))
	}
	ent := list[0]
	cred, err := authz.NewJWTCredential(ent.ID, iss, ent.Generation, sub)
	if err != nil {
		t.Fatal(err)
	}
	p, err := authz.NewPrincipal(authz.PrincipalSpec{
		Credential: opt.Some(cred),
		Scope:      authz.TenantScope(tn),
		Roles:      ent.Roles,
		ExpiresAt:  opt.Some(l.now().Add(time.Hour)),
	})
	if err != nil {
		t.Fatal(err)
	}
	lp, af := auth.VerifyLiveCredential(p, l.now(), snap.WithAuthEnabled(true))
	if af != nil {
		t.Fatalf("VerifyLiveCredential(%s): %v", issuer, af)
	}
	jc, err := auth.AuthorizeJob(lp, tn)
	if err != nil {
		t.Fatalf("AuthorizeJob(%s): %v", issuer, err)
	}
	return jc
}

func TestDMLJobRegistrationLimitsSlotsAndStatementLeakProtection(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	batch(t, l,
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE items (tn tk_string, id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
		step("CREATE TABLE gitems (id INT64, note STRING, PRIMARY KEY (id))"),
		step("CREATE TABLE other (id INT64, note STRING, PRIMARY KEY (id))"),
		step("CREATE TABLE shared_ref (id INT64, note STRING, PRIMARY KEY (id)) SHARED"),
		step("CREATE TABLE src_hook (id INT64, note STRING, PRIMARY KEY (id))"),
		step("CREATE QUEUE dst_hook (type STRING, payload BYTES)"),
	)
	hookTblID := tableIDOf(t, l, "src_hook")
	hookQID := func() ids.ObjectID {
		v, gerr := l.storage.View()
		if gerr != nil {
			t.Fatal(gerr)
		}
		defer func() { _ = v.Close() }()
		tgt, ok, gerr := catalog.Get(v.Get).Name(catalog.PublicID, "dst_hook")
		if gerr != nil || !ok {
			t.Fatalf("lookup dst_hook: (%+v, %t, %v)", tgt, ok, gerr)
		}
		return tgt.ID
	}()
	func() {
		v, gerr := l.storage.View()
		if gerr != nil {
			t.Fatal(gerr)
		}
		defer func() { _ = v.Close() }()
		d, ok, gerr := catalog.Get(v.Get).Descriptor(hookTblID)
		if gerr != nil || !ok {
			t.Fatalf("load src_hook: (%v, %t, %v)", d, ok, gerr)
		}
		tbl := d.(*catalog.Table).Clone()
		tbl.MaxDeleteHookID = 1
		tbl.OnDeleteEmits = []catalog.OnDeleteEmit{{
			ID:     1,
			Name:   "h1",
			Target: catalog.QueueTarget{ID: hookQID},
			Stage:  catalog.StagePublic,
		}}
		raw, eerr := catalog.EncodeDescriptor(tbl)
		if eerr != nil {
			t.Fatal(eerr)
		}
		commitDirectKV(t, l, logentry.TablePut{Key: keyspace.DescriptorKey(hookTblID), Value: raw})
	}()
	tn, err := tkString(l, "a")
	if err != nil {
		t.Fatal(err)
	}
	ktn := keyspaceTenantOf(tn)

	// Fail-closed gates: CROSS TENANT INSERT SELECT, INSERT SELECT, and ON DELETE EMIT INTO.
	for name, sql := range map[string]string{
		"cross tenant insert": "START JOB CROSS TENANT INSERT INTO items (id) SELECT id FROM items",
		"insert select":       "START JOB INSERT INTO gitems (id, note) SELECT id, note FROM other",
		"on delete emits":     "START JOB DELETE FROM src_hook",
	} {
		_, _, ferr := l.StartJob(t.Context(), StartJobRequest{SQL: sql, Cap: internalcap.MintLoopbackJob()}, nil)
		wantReason(t, "fail-closed "+name, ferr, reasons.Unimplemented)
	}

	// Statement validation rejections.
	for name, sql := range map[string]string{
		"subquery reads target": "START JOB UPDATE gitems SET note = 'x' WHERE EXISTS (SELECT 1 FROM gitems AS g2 WHERE g2.id = gitems.id)",
		"with reads target":     "START JOB DELETE FROM gitems WHERE id IN (WITH c AS (SELECT id FROM gitems) SELECT id FROM c)",
		"order by":              "START JOB DELETE FROM gitems ORDER BY id",
		"limit":                 "START JOB DELETE FROM gitems LIMIT 1",
		"returning":             "START JOB DELETE FROM gitems RETURNING id",
		"pk assign":             "START JOB UPDATE gitems SET id = 2",
		"tenant key assign":     "START JOB UPDATE items SET tn = 'b'",
	} {
		reqTn := tenant.Key{}
		if name == "tenant key assign" {
			reqTn = tn
		}
		_, _, verr := l.StartJob(t.Context(), StartJobRequest{Tenant: reqTn, SQL: sql, Cap: internalcap.MintLoopbackJob()}, nil)
		wantReason(t, "reject "+name, verr, reasons.InvalidRequest)
	}

	// All OPTIONAL SET items omitted -> INVALID_REQUEST.
	_, _, verr := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB UPDATE gitems SET OPTIONAL note = $n",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	wantReason(t, "all optional SET omitted", verr, reasons.InvalidRequest)

	// Allowed: reading another table and a SHARED table from a tenant job.
	if _, _, err := l.StartJob(t.Context(), StartJobRequest{
		Tenant: tn,
		DryRun: true,
		SQL:    "START JOB UPDATE items SET note = 'x' WHERE id IN (SELECT id FROM shared_ref)",
		Cap:    internalcap.MintLoopbackJob(),
	}, nil); err != nil {
		t.Fatalf("dry_run referencing SHARED table = %v, want nil", err)
	}

	// Dry run leaves no 0x2a record behind.
	if _, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL:    "START JOB UPDATE gitems SET note = 'dry'",
		DryRun: true,
		Cap:    internalcap.MintLoopbackJob(),
	}, nil); err != nil {
		t.Fatalf("dry_run global = %v, want nil", err)
	}
	v, err := l.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	activeCount := 0
	_ = v.Scan(keys.ActiveDmlJob.Tag(), keys.ActiveDmlJob.End(), func(_, _ []byte) error {
		activeCount++
		return nil
	})
	_ = v.Close()
	if activeCount != 0 {
		t.Fatalf("dry_run created %d active_dml_job records, want 0", activeCount)
	}

	// 1 MiB job_params cap -> SIZE_LIMIT_EXCEEDED with limit="job_params".
	bigVal := strings.Repeat("x", jobfmt.MaxParamsBytes+10)
	_, _, err = l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB UPDATE gitems SET note = $n",
		Cap: internalcap.MintLoopbackJob(),
	}, ParamMap{"n": ParamSlot{State: ParamValue, Value: types.StringValue(bigVal)}})
	wantLimit(t, "params over 1 MiB", err, reasons.SizeLimitExceeded, "job_params")

	// Register a real single-tenant job with a secret $n param; verify 0x2b(0x03)
	// keeps $n and leaks no parameter value.
	const secret = "super-secret-value-9988"
	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		Tenant: tn,
		SQL:    "START JOB UPDATE items SET note = $n WHERE id = 1",
		Cap:    internalcap.MintLoopbackJob(),
	}, ParamMap{"n": ParamSlot{State: ParamValue, Value: types.StringValue(secret)}})
	if err != nil {
		t.Fatalf("StartJob with $n: %v", err)
	}
	jobID := parseJobIDTest(t, res.JobID)
	stmtKey, err := keyspace.JobStatementKey(ktn, jobID)
	if err != nil {
		t.Fatal(err)
	}
	rawStmt, found := readKV(t, l, stmtKey)
	if !found {
		t.Fatal("missing 0x2b(0x03) statement record")
	}
	js, err := jobfmt.DecodeJobStatement(rawStmt)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(js.Statement, "$n") || strings.Contains(js.Statement, secret) {
		t.Fatalf("0x2b(0x03) statement = %q, want $n preserved and no secret value", js.Statement)
	}

	// Second job on the same (tenant, table_id) fails with JOB_IN_PROGRESS.
	_, _, err = l.StartJob(t.Context(), StartJobRequest{
		Tenant: tn,
		SQL:    "START JOB DELETE FROM items",
		Cap:    internalcap.MintLoopbackJob(),
	}, nil)
	wantReason(t, "second job on same (tenant, table_id)", err, reasons.JobInProgress)

	// DDL slot (PendingDDL) on gitems does NOT block DML job on gitems.
	_ = startAddIndexForTest(t, l, "gitems", "note")
	if _, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL:    "START JOB UPDATE gitems SET note = 'ok'",
		DryRun: true,
		Cap:    internalcap.MintLoopbackJob(),
	}, nil); err != nil {
		t.Fatalf("PendingDDL blocked DML StartJob: %v", err)
	}

	// DMLReservation on gitems blocks DML job with JOB_IN_PROGRESS.
	gTblID := tableIDOf(t, l, "gitems")
	holderID := parseJobIDTest(t, "019512ef-0000-7000-8000-000000009001")
	setTableDMLReservation(t, l, gTblID, catalog.DMLSlotReservation{JobID: holderID})
	_, _, err = l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB DELETE FROM gitems",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	wantReason(t, "DMLReservation blocks DML StartJob", err, reasons.JobInProgress)
	func() {
		v, gerr := l.storage.View()
		if gerr != nil {
			t.Fatal(gerr)
		}
		defer func() { _ = v.Close() }()
		d, ok, gerr := catalog.Get(v.Get).Descriptor(gTblID)
		if gerr != nil || !ok {
			t.Fatalf("load gitems: (%v, %t, %v)", d, ok, gerr)
		}
		tbl := d.(*catalog.Table).Clone()
		tbl.DMLReservation = opt.None[catalog.DMLSlotReservation]()
		raw, eerr := catalog.EncodeDescriptor(tbl)
		if eerr != nil {
			t.Fatal(eerr)
		}
		commitDirectKV(t, l, logentry.TablePut{Key: keyspace.DescriptorKey(gTblID), Value: raw})
	}()

	// 1,000 active 0x2a jobs cap -> SIZE_LIMIT_EXCEEDED with limit="unfinished_jobs".
	var puts []logentry.TablePut
	for i := range MaxDataShardUnfinishedJobs - 1 {
		idHex := fmt.Sprintf("019512ef-0000-7000-8000-%012x", i+1)
		jid := parseJobIDTest(t, idHex)
		ak, err := keyspace.ActiveDmlJobKey(ktn, jid)
		if err != nil {
			t.Fatal(err)
		}
		av, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
			ID:            jid,
			Statement:     "",
			Status:        jobfmt.StatusRunning{},
			ProcessedRows: 0,
			StartedAt:     1,
			StopSeq:       0,
			Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
			Spec: jobfmt.DMLJobSpec{
				Scope:             jobfmt.DMLSingleTenant{Tenant: jobfmt.JobTenantRef{TypeID: tn.TypeID(), ID: "a", TypeName: opt.None[string]()}, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 1, CredentialTenantBound: false},
				Statement:         jobfmt.DMLUpdate{},
				TargetNamespaceID: opt.Some(ids.ObjectID(1)),
				TargetTableID:     ids.ObjectID(90000 + i),
				FrozenNow:         1,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		puts = append(puts, logentry.TablePut{Key: ak, Value: av})
	}
	commitDirectKV(t, l, puts...)
	_, _, err = l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB DELETE FROM other",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	wantLimit(t, "1000 unfinished DML jobs cap", err, reasons.SizeLimitExceeded, "unfinished_jobs")
}

func TestDMLJobChunkFrozenNowProgressCursorAndTerminalCleanup(t *testing.T) {
	t0 := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
	clk := &fixedClock{t0}
	var logBuf bytes.Buffer
	l := newEnv(t, true).start(t, clk)
	l.logger = logging.New(&logBuf, slog.LevelInfo)
	batch(t, l, step("CREATE TABLE g (id INT64, updated TIMESTAMP, note STRING, PRIMARY KEY (id))"))
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO g (id, updated, note) VALUES (1, TIMESTAMP '2020-01-01T00:00:00Z', 'old'), (2, TIMESTAMP '2020-01-01T00:00:00Z', 'old'), (3, TIMESTAMP '2020-01-01T00:00:00Z', 'old')"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB UPDATE g SET updated = NOW(), note = $n",
		Cap: internalcap.MintLoopbackJob(),
	}, ParamMap{"n": ParamSlot{State: ParamValue, Value: types.StringValue("new")}})
	if err != nil {
		t.Fatalf("StartJob: %v", err)
	}
	jobID := parseJobIDTest(t, res.JobID)
	activeKey, _ := keyspace.ActiveDmlJobKey(keyspace.NoTenant(), jobID)
	payloadKey, _ := keyspace.JobPayloadKey(keyspace.NoTenant(), jobID)
	cursorKey, _ := keyspace.JobRowCursorKey(keyspace.NoTenant(), jobID)
	stmtKey, _ := keyspace.JobStatementKey(keyspace.NoTenant(), jobID)
	termKey := keyspace.JobKey(jobID)

	// Advance the clock between chunks; FrozenNow must remain t0 on every row.
	out1 := listAndRunOneDMLChunk(t, l, 1)
	adv1, ok := out1.(DMLChunkAdvanced)
	if !ok || adv1.Done || adv1.ProcessedRows != 1 {
		t.Fatalf("chunk 1 = %#v, want Advanced{1, false}", out1)
	}
	if _, found := readKV(t, l, cursorKey); !found {
		t.Fatal("missing 0x2b(0x02) cursor after non-terminal chunk")
	}
	// Ensure 0x27 is never written for single-partition DML.
	v, _ := l.storage.View()
	has0x27 := false
	_ = v.Scan(keys.JobProgress.Tag(), keys.JobProgress.End(), func(_, _ []byte) error {
		has0x27 = true
		return nil
	})
	_ = v.Close()
	if has0x27 {
		t.Fatal("single-partition DML chunk wrote 0x27 job_progress key")
	}

	clk.now = t0.Add(2 * time.Hour)
	out2 := listAndRunOneDMLChunk(t, l, 1)
	if adv2, ok := out2.(DMLChunkAdvanced); !ok || adv2.Done || adv2.ProcessedRows != 2 {
		t.Fatalf("chunk 2 = %#v, want Advanced{2, false}", out2)
	}
	clk.now = t0.Add(5 * time.Hour)
	out3 := listAndRunOneDMLChunk(t, l, 10)
	if adv3, ok := out3.(DMLChunkAdvanced); !ok || !adv3.Done || adv3.ProcessedRows != 3 {
		t.Fatalf("chunk 3 = %#v, want Advanced{3, true}", out3)
	}

	// Terminal cleanup: 0x2a and 0x2b(0x01,0x02) deleted, 0x2b(0x03) kept, 0x06 written.
	for name, k := range map[string][]byte{"0x2a": activeKey, "0x2b/01": payloadKey, "0x2b/02": cursorKey} {
		if _, found := readKV(t, l, k); found {
			t.Fatalf("%s survived SUCCEEDED transition", name)
		}
	}
	if _, found := readKV(t, l, stmtKey); !found {
		t.Fatal("0x2b(0x03) was deleted on SUCCEEDED")
	}
	rawTerm, found := readKV(t, l, termKey)
	if !found {
		t.Fatal("missing terminal 0x06 summary on Global Shard")
	}
	termRec, err := jobfmt.DecodeJobRecord(rawTerm)
	if err != nil || termRec.State() != jobfmt.JobStateSucceeded || termRec.ProcessedRows != 3 {
		t.Fatalf("terminal record = (%+v, %v), want SUCCEEDED ProcessedRows=3", termRec, err)
	}
	if countEventLines(logBuf.String(), "job_state_changed") < 2 {
		t.Fatalf("expected RUNNING and SUCCEEDED job_state_changed events, got: %s", logBuf.String())
	}

	// Every row must hold the frozen registration timestamp t0.
	rows := &queryRows{}
	if err := l.Query(t.Context(), tenant.Key{}, "SELECT updated FROM g ORDER BY id", nil, rows); err != nil {
		t.Fatal(err)
	}
	if len(rows.Rows) != 3 {
		t.Fatalf("got %d rows, want 3", len(rows.Rows))
	}
	for i, r := range rows.Rows {
		if got := r[0].AsTimestamp(); got.Micros() != t0.UnixMicro() {
			t.Fatalf("row %d updated = %v, want FrozenNow %v", i, got, t0)
		}
	}

	// DISK_FULL transitions an active DML job to FAILED.
	res2, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB DELETE FROM g",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatalf("StartJob delete: %v", err)
	}
	origDiskFull := l.diskFull
	l.diskFull = func() bool { return true }
	defer func() { l.diskFull = origDiskFull }()
	coord := NewJobCoordinator(l)
	j2ID := parseJobIDTest(t, res2.JobID)
	outDF, err := coord.ExecuteDMLChunk(t.Context(), shardmap.GlobalID, ActiveDMLTask{
		TableID: tableIDOf(t, l, "g"),
		JobID:   j2ID,
		Tenant:  opt.None[keyspace.Tenant](),
		StopSeq: 0,
	}, 10)
	if err != nil {
		t.Fatalf("ExecuteDMLChunk under DISK_FULL: %v", err)
	}
	if df, ok := outDF.(DMLChunkFailed); !ok || df.Reason != reasons.DiskFull {
		t.Fatalf("DISK_FULL chunk outcome = %#v, want DMLChunkFailed{DISK_FULL}", outDF)
	}
	// PAUSE from FAILED -> INVALID_STATE.
	_, err = l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB '"+j2ID.String()+"'", nil, internalcap.MintLoopbackJob())
	wantReason(t, "PAUSE JOB from FAILED", err, reasons.InvalidState)
	// KILL under DISK_FULL succeeds and leaves 0x2b(0x03).
	kres, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+j2ID.String()+"'", nil, internalcap.MintLoopbackJob())
	if err != nil || kres.State != "KILLED" || !kres.Changed {
		t.Fatalf("KILL JOB under DISK_FULL = (%+v, %v), want {KILLED true}", kres, err)
	}
}

func TestDMLJobPoint0x2aReadAndTxTooLargeClassification(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	batch(t, l, step("CREATE TABLE g (id INT64, v INT64, PRIMARY KEY (id))"))
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO g (id, v) VALUES (1, 10), (2, 20)"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB UPDATE g SET v = v + 1",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jobID := parseJobIDTest(t, res.JobID)
	activeKey, _ := keyspace.ActiveDmlJobKey(keyspace.NoTenant(), jobID)
	var sawActiveRead bool
	injectTooLarge := true
	origAdj := l.adj
	l.adj = &dmlCaptureAdjudicator{
		Adjudicator: origAdj,
		commitFn: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			if !injectTooLarge {
				return origAdj.Commit(ctx, req)
			}
			injectTooLarge = false
			for _, r := range req.Reads {
				if bytes.Equal(r.Lower, activeKey) {
					sawActiveRead = true
				}
			}
			return commitrequest.Answer{}, dberr.New(reasons.TxTooLarge, "too large")
		},
	}
	defer func() { l.adj = origAdj }()
	out := listAndRunOneDMLChunk(t, l, 4)
	if !sawActiveRead {
		t.Fatal("chunk commit req.Reads omitted Point(0x2a)")
	}
	if _, ok := out.(DMLChunkTooLarge); !ok {
		t.Fatalf("TX_TOO_LARGE with maxRows=4 returned %#v, want DMLChunkTooLarge", out)
	}
	injectTooLarge = true
	out1 := listAndRunOneDMLChunk(t, l, 1)
	if df, ok := out1.(DMLChunkFailed); !ok || df.Reason != reasons.TxTooLarge {
		t.Fatalf("TX_TOO_LARGE with maxRows=1 returned %#v, want DMLChunkFailed{TX_TOO_LARGE}", out1)
	}
	// Verify no row mutated when chunks failed.
	rows := &queryRows{}
	if err := l.Query(t.Context(), tenant.Key{}, "SELECT v FROM g ORDER BY id", nil, rows); err != nil {
		t.Fatal(err)
	}
	if len(rows.Rows) != 2 || rows.Rows[0][0].AsInt64() != 10 || rows.Rows[1][0].AsInt64() != 20 {
		t.Fatalf("rows mutated despite TX_TOO_LARGE: %v", rows.Rows)
	}
}

func TestControlJobDMLTwoShardAndDroppedTableFallback(t *testing.T) {
	globalProc := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	e := newMultiEnv(t)
	e.query.router = &twoJobRouter{
		ShardRouter: e.router,
		meta:        procShard{Shard: e.router.meta, proc: e.query},
		global:      procShard{Shard: e.router.global, proc: globalProc},
	}
	metaProc := e.query
	defer func() { metaProc.router = e.router }()
	batch(t, globalProc, step("CREATE SCHEMA app"), step("CREATE TABLE app.g (id INT64, v INT64, PRIMARY KEY (id))"))
	res, _, err := globalProc.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB UPDATE app.g SET v = 1",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jobID := parseJobIDTest(t, res.JobID)
	// ControlJob without tenant locates the Global Shard DML job via Meta+Global 2-shard lookup.
	paused, err := metaProc.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB '"+jobID.String()+"'", nil, internalcap.MintLoopbackJob())
	if err != nil || paused.State != "PAUSED" || !paused.Changed {
		t.Fatalf("PAUSE global DML job via metaProc = (%+v, %v), want {PAUSED true}", paused, err)
	}
	// If Global is unavailable while Meta confirms absence, return LEADER_UNAVAILABLE.
	origGlobalJ := globalProc.journal
	globalProc.journal = &jobHookJournal{
		Journal: origGlobalJ,
		readLSNFn: func(context.Context) (logentry.LSN, error) {
			return 0, dberr.New(reasons.LeaderUnavailable, "global down")
		},
	}
	_, err = metaProc.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "PAUSE JOB '"+jobID.String()+"'", nil, internalcap.MintLoopbackJob())
	globalProc.journal = origGlobalJ
	wantReason(t, "Meta absent + Global down", err, reasons.LeaderUnavailable)

	// Verify authorizeJobControlRecord dropped-table namespace ALL/DROP fallback and admin fallback.
	batch(t, metaProc,
		step("CREATE SCHEMA ns_drop"),
		step("CREATE ROLE r_drop"),
		step("GRANT DROP ON SCHEMA ns_drop TO r_drop"),
		step("CREATE ROLE r_all"),
		step("GRANT ALL ON SCHEMA ns_drop TO r_all"),
		step("CREATE ROLE r_viewer"),
		step("GRANT SELECT ON TABLE system.jobs TO r_viewer"),
		step("CREATE ROLE r_none"),
	)
	_, lpDrop := mintNamedToken(t, metaProc, "r_drop", "t_drop", 1)
	_, lpAll := mintNamedToken(t, metaProc, "r_all", "t_all", 2)
	_, lpViewer := mintNamedToken(t, metaProc, "r_viewer", "t_viewer", 3)
	_, lpNone := mintNamedToken(t, metaProc, "r_none", "t_none", 4)
	v, err := metaProc.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	cat := metaProc.catalogs.Take(v.CatalogVersion())
	defer metaProc.catalogs.Release(cat)
	nsTarget, found, err := catalog.Get(v.Get).Name(catalog.NoNamespace, "ns_drop")
	if err != nil || !found {
		t.Fatalf("lookup ns_drop: (%+v, %t, %v)", nsTarget, found, err)
	}
	authSnap, err := cat.Auth(v.Scan)
	if err != nil {
		t.Fatal(err)
	}
	authSnap = authSnap.WithAuthEnabled(true)
	droppedRec := jobfmt.JobRecord{
		ID:            jobID,
		Statement:     "",
		Status:        jobfmt.StatusSucceeded{FinishedAt: 10},
		ProcessedRows: 0,
		StartedAt:     1,
		StopSeq:       0,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec: jobfmt.DMLJobSpec{
			Scope:             jobfmt.DMLGlobal{LeaseEpoch: 1},
			Statement:         jobfmt.DMLUpdate{},
			TargetNamespaceID: opt.Some(nsTarget.ID),
			TargetTableID:     ids.ObjectID(999999),
			FrozenNow:         1,
		},
	}
	if ok, _, _, err := authorizeJobControlRecord(lpDrop, authSnap, v.Scan, droppedRec); err != nil || !ok {
		t.Fatalf("DROP on ns_drop fallback = (%t, %v), want true", ok, err)
	}
	if ok, _, _, err := authorizeJobControlRecord(lpAll, authSnap, v.Scan, droppedRec); err != nil || !ok {
		t.Fatalf("ALL on ns_drop fallback = (%t, %v), want true", ok, err)
	}
	if ok, _, canSee, err := authorizeJobControlRecord(lpViewer, authSnap, v.Scan, droppedRec); err != nil || ok || !canSee {
		t.Fatalf("viewer on dropped table = (ok=%t, canSee=%t, err=%v), want (false, true, nil)", ok, canSee, err)
	}
	if ok, _, canSee, err := authorizeJobControlRecord(lpNone, authSnap, v.Scan, droppedRec); err != nil || ok || canSee {
		t.Fatalf("no-priv on dropped table = (ok=%t, canSee=%t, err=%v), want (false, false, nil)", ok, canSee, err)
	}
	// Dropped namespace falls back to admin only.
	droppedNSRec := droppedRec
	sp := droppedNSRec.Spec.(jobfmt.DMLJobSpec)
	sp.TargetNamespaceID = opt.Some(ids.ObjectID(888888))
	droppedNSRec.Spec = sp
	if ok, _, _, err := authorizeJobControlRecord(lpAll, authSnap, v.Scan, droppedNSRec); err != nil || ok {
		t.Fatalf("non-admin on dropped namespace = (%t, %v), want false", ok, err)
	}
}

func TestDMLJobUnboundAnyTenantBoundJWTAndFenceLifecycle(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	batch(t, l,
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE items (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		step("CREATE ROLE r_unbound"),
		step("GRANT UPDATE, JOB ON TABLE items TO r_unbound"),
		step("GRANT ANY TENANT ON TENANT TYPE tk_string TO r_unbound"),
		step("CREATE ROLE r_no_job"),
		step("GRANT UPDATE ON TABLE items TO r_no_job"),
		step("GRANT ANY TENANT ON TENANT TYPE tk_string TO r_no_job"),
		step("CREATE ROLE r_bound"),
		step("GRANT UPDATE, JOB ON TABLE items TO r_bound"),
		step("CREATE TOKEN ISSUER idp FOR 'https://idp.example' WITH (jwks_url = 'https://idp.example/jwks', audience = 'osmia', roles = ARRAY['r_bound'], tenant_type = 'tk_string', tenant_claim = 'tn')"),
	)
	tn, err := tkString(l, "t1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.ExecuteTx(t.Context(), tn, []Step{step("INSERT INTO items (id, v) VALUES (1, 10)")}, nil, nil); err != nil {
		t.Fatal(err)
	}

	// Auth-before-fence: token without JOB fails PERMISSION_DENIED even with wrong fence.
	tokNoJob := makeTokenJobCap(t, l, "r_no_job", "t_no_job", 11, tn)
	_, _, err = l.StartJob(t.Context(), StartJobRequest{
		Tenant: tn,
		Fence:  testFenceToken(t, 99),
		SQL:    "START JOB UPDATE items SET v = 2",
		Cap:    tokNoJob,
	}, nil)
	wantReason(t, "missing JOB checked before fence", err, reasons.PermissionDenied)

	// Unbound job: revoking ANY TENANT fails the next chunk with PERMISSION_DENIED.
	tokUnbound := makeTokenJobCap(t, l, "r_unbound", "t_unbound", 12, tn)
	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		Tenant: tn,
		SQL:    "START JOB UPDATE items SET v = 2",
		Cap:    tokUnbound,
	}, nil)
	if err != nil {
		t.Fatalf("StartJob unbound: %v", err)
	}
	jobID := parseJobIDTest(t, res.JobID)
	batch(t, l, step("REVOKE ANY TENANT ON TENANT TYPE tk_string FROM r_unbound"))
	out := listAndRunOneDMLChunk(t, l, 10)
	if df, ok := out.(DMLChunkFailed); !ok || df.Reason != reasons.PermissionDenied {
		t.Fatalf("chunk after REVOKE ANY TENANT = %#v, want DMLChunkFailed{PERMISSION_DENIED}", out)
	}
	// Restore ANY TENANT and revoke JOB -> ControlJob hides as OBJECT_NOT_FOUND, chunk fails PERMISSION_DENIED.
	batch(t, l,
		step("GRANT ANY TENANT ON TENANT TYPE tk_string TO r_unbound"),
		step("REVOKE JOB ON TABLE items FROM r_unbound"),
	)
	_, err = l.ControlJob(t.Context(), tn, fencetoken.Digest{}, "RESUME JOB '"+jobID.String()+"'", nil, tokUnbound)
	wantReason(t, "ControlJob without JOB", err, reasons.ObjectNotFound)
	batch(t, l, step("GRANT JOB ON TABLE items TO r_unbound"))
	if _, err := l.ControlJob(t.Context(), tn, fencetoken.Digest{}, "RESUME JOB '"+jobID.String()+"'", nil, tokUnbound); err != nil {
		t.Fatalf("RESUME after re-granting JOB: %v", err)
	}
	// Revoke JOB while RUNNING: chunk must fail PERMISSION_DENIED.
	batch(t, l, step("REVOKE JOB ON TABLE items FROM r_unbound"))
	outNoJob := listAndRunOneDMLChunk(t, l, 10)
	if df, ok := outNoJob.(DMLChunkFailed); !ok || df.Reason != reasons.PermissionDenied {
		t.Fatalf("chunk after REVOKE JOB = %#v, want DMLChunkFailed{PERMISSION_DENIED}", outNoJob)
	}
	batch(t, l, step("GRANT JOB ON TABLE items TO r_unbound"))
	if _, err := l.ControlJob(t.Context(), tn, fencetoken.Digest{}, "RESUME JOB '"+jobID.String()+"'", nil, tokUnbound); err != nil {
		t.Fatalf("RESUME after second re-granting JOB: %v", err)
	}
	// Fence tenant while job is unbound: chunk must fail TENANT_FENCED writing no row.
	tokFence := testFenceToken(t, 1)
	if _, _, err := l.ExecuteBatch(t.Context(), Batch{Tenant: tn, Fence: tokFence, Steps: []Step{step("FENCE TENANT")}, Auth: DataBatch(internalcap.MintLoopbackDataTx())}); err != nil {
		t.Fatal(err)
	}
	outF := listAndRunOneDMLChunk(t, l, 10)
	if df, ok := outF.(DMLChunkFailed); !ok || df.Reason != reasons.TenantFenced {
		t.Fatalf("unbound chunk on fenced tenant = %#v, want DMLChunkFailed{TENANT_FENCED}", outF)
	}
	rows := &queryRows{}
	if _, err := l.FencedQueryPage(t.Context(), tn, tokFence, "SELECT v FROM items WHERE id = 1", nil, 0, "", rows, internalcap.MintLoopbackQuery()); err != nil {
		t.Fatal(err)
	}
	if len(rows.Rows) != 1 || rows.Rows[0][0].AsInt64() != 10 {
		t.Fatalf("fenced tenant row changed by unbound chunk: %v", rows.Rows)
	}
	// RESUME with matching fence_token binds SHA-256 and lets the chunk commit while fenced.
	if _, err := l.ControlJob(t.Context(), tn, tokFence, "RESUME JOB '"+jobID.String()+"'", nil, tokUnbound); err != nil {
		t.Fatalf("RESUME with fence token: %v", err)
	}
	outOK := listAndRunOneDMLChunk(t, l, 10)
	if adv, ok := outOK.(DMLChunkAdvanced); !ok || !adv.Done || adv.ProcessedRows != 1 {
		t.Fatalf("bound chunk while fenced = %#v, want Advanced{1, true}", outOK)
	}

	// Bound JWT registers and runs without ANY TENANT even after issuer loses tenant binding.
	if _, _, err := l.ExecuteBatch(t.Context(), Batch{Tenant: tn, Fence: tokFence, Steps: []Step{step("UNFENCE TENANT")}, Auth: DataBatch(internalcap.MintLoopbackDataTx())}); err != nil {
		t.Fatal(err)
	}
	jwtCap := makeBoundJWTJobCap(t, l, "https://idp.example", "idp", "sub-1", tn)
	jRes, _, err := l.StartJob(t.Context(), StartJobRequest{
		Tenant: tn,
		SQL:    "START JOB UPDATE items SET v = 99",
		Cap:    jwtCap,
	}, nil)
	if err != nil {
		t.Fatalf("bound JWT StartJob without ANY TENANT: %v", err)
	}
	jID := parseJobIDTest(t, jRes.JobID)
	activeKey, _ := keyspace.ActiveDmlJobKey(keyspaceTenantOf(tn), jID)
	rawAct, found := readKV(t, l, activeKey)
	if !found {
		t.Fatal("missing bound JWT 0x2a record")
	}
	actRec, err := jobfmt.DecodeJobRecord(rawAct)
	if err != nil {
		t.Fatal(err)
	}
	if sc := actRec.Spec.(jobfmt.DMLJobSpec).Scope.(jobfmt.DMLSingleTenant); !sc.CredentialTenantBound {
		t.Fatal("bound JWT job did not set CredentialTenantBound=true")
	}
	// Chunk succeeds without ANY TENANT.
	outJWT := listAndRunOneDMLChunk(t, l, 10)
	if adv, ok := outJWT.(DMLChunkAdvanced); !ok || !adv.Done || adv.ProcessedRows != 1 {
		t.Fatalf("bound JWT chunk without ANY TENANT = %#v, want Advanced{1, true}", outJWT)
	}
}
