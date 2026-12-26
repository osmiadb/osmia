package queryprocessor

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/joblease"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"time"
)

type captureSingleInt64 struct{ v int64 }

func (*captureSingleInt64) Columns([]exec.Column) error { return nil }
func (c *captureSingleInt64) Row(vals []types.Value) error {
	if len(vals) == 1 && !vals[0].IsNull() {
		c.v = vals[0].AsInt64()
	}
	return nil
}

func runCrossJobToCompletion(t *testing.T, coord *JobCoordinator, shardID ids.ShardID, jobID ids.JobID, maxRows int) uint64 {
	t.Helper()
	var total uint64
	for range 2000 {
		tasks, err := coord.ListShardCrossTenantDMLJobs(t.Context(), shardID)
		if err != nil {
			t.Fatalf("ListShardCrossTenantDMLJobs: %v", err)
		}
		var task CrossTenantDMLTask
		found := false
		for _, cand := range tasks {
			if cand.JobID == jobID {
				task, found = cand, true
				break
			}
		}
		if !found {
			break
		}
		out, err := coord.ExecuteCrossTenantDMLChunk(t.Context(), shardID, task, maxRows, CrossTenantChunkHooks{})
		if err != nil {
			t.Fatalf("ExecuteCrossTenantDMLChunk: %v", err)
		}
		adv, ok := out.(DMLChunkAdvanced)
		if !ok {
			t.Fatalf("chunk outcome = %#v, want DMLChunkAdvanced", out)
		}
		if adv.Done {
			total = adv.ProcessedRows
			break
		}
	}
	return total
}

func TestCrossTenantDMLRegistrationAuthSlotsAndPayload(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	batch(t, l,
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TENANT TYPE IF NOT EXISTS tk_other AS STRING"),
		step("CREATE TABLE items (tn tk_string, id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
		step("CREATE TABLE ref (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		step("CREATE TABLE other_t (tn tk_other, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		step("CREATE TABLE g_t (id INT64, note STRING, PRIMARY KEY (id))"),
		step("CREATE TABLE sh_t (id INT64, note STRING, PRIMARY KEY (id)) SHARED"),
		step("CREATE QUEUE del_s (tn tk_string, id INT64) TENANT KEY (tn)"),
		step("CREATE TABLE hook_t (tn tk_string, id INT64, note STRING, PRIMARY KEY (id), ON DELETE EMIT INTO del_s (id) VALUES (id)) TENANT KEY (tn)"),
		step("CREATE ROLE r_no_any"),
		step("GRANT SELECT, UPDATE, DELETE, JOB ON TABLE items TO r_no_any"),
		step("GRANT SELECT ON TABLE ref TO r_no_any"),
		step("CREATE ROLE r_full"),
		step("GRANT SELECT, UPDATE, DELETE, JOB ON TABLE items TO r_full"),
		step("GRANT SELECT ON TABLE ref TO r_full"),
		step("GRANT ANY TENANT ON TENANT TYPE tk_string TO r_full"),
		step("CREATE ROLE r_no_sel"),
		step("GRANT UPDATE, JOB ON TABLE items TO r_no_sel"),
		step("GRANT ANY TENANT ON TENANT TYPE tk_string TO r_no_sel"),
	)
	tnA, err := tkString(l, "a")
	if err != nil {
		t.Fatal(err)
	}

	// Fail-closed gates (C-C1): INSERT SELECT and ON DELETE EMIT INTO.
	for name, sql := range map[string]string{
		"cross insert select":  "START JOB CROSS TENANT INSERT INTO items (id, note) SELECT id, 'x' FROM ref",
		"single insert select": "START JOB INSERT INTO g_t (id, note) SELECT id, 'x' FROM sh_t",
		"cross hook delete":    "START JOB CROSS TENANT DELETE FROM hook_t",
		"cross hook update":    "START JOB CROSS TENANT UPDATE hook_t SET note = 'x'",
	} {
		_, _, ferr := l.StartJob(t.Context(), StartJobRequest{SQL: sql, Cap: internalcap.MintLoopbackJob()}, nil)
		wantReason(t, name, ferr, reasons.Unimplemented)
	}

	// Reject non-tenant target and cross-type / global subqueries.
	for name, sql := range map[string]string{
		"global target":     "START JOB CROSS TENANT DELETE FROM g_t",
		"shared target":     "START JOB CROSS TENANT DELETE FROM sh_t",
		"global subquery":   "START JOB CROSS TENANT DELETE FROM items WHERE id IN (SELECT id FROM g_t)",
		"other tenant type": "START JOB CROSS TENANT DELETE FROM items WHERE id IN (SELECT id FROM other_t)",
	} {
		_, _, verr := l.StartJob(t.Context(), StartJobRequest{SQL: sql, Cap: internalcap.MintLoopbackJob()}, nil)
		wantReason(t, name, verr, reasons.InvalidRequest)
	}
	// Reject tenant and fence on cross-tenant StartJob.
	_, _, verr := l.StartJob(t.Context(), StartJobRequest{
		Tenant: tnA,
		SQL:    "START JOB CROSS TENANT DELETE FROM items",
		Cap:    internalcap.MintLoopbackJob(),
	}, nil)
	wantReason(t, "tenant set", verr, reasons.InvalidRequest)
	_, _, verr = l.StartJob(t.Context(), StartJobRequest{
		Fence: testFenceToken(t, 1),
		SQL:   "START JOB CROSS TENANT DELETE FROM items",
		Cap:   internalcap.MintLoopbackJob(),
	}, nil)
	wantReason(t, "fence set", verr, reasons.InvalidRequest)

	// Auth: bound JWT, missing ANY TENANT, and missing subquery SELECT all fail PERMISSION_DENIED.
	batch(t, l, step("CREATE TOKEN ISSUER idp FOR 'https://idp.example' WITH (jwks_url = 'https://idp.example/jwks', audience = 'osmia', roles = ARRAY['r_full'], tenant_type = 'tk_string', tenant_claim = 'tn')"))
	vAuth, err := l.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	catAuth := l.catalogs.Take(vAuth.CatalogVersion())
	authSnap, err := catAuth.Auth(vAuth.Scan)
	l.catalogs.Release(catAuth)
	_ = vAuth.Close()
	if err != nil {
		t.Fatal(err)
	}
	ent := authSnap.IssuersByClaim("https://idp.example")[0]
	iss, _ := authz.ParseIssuerName("idp")
	sub, _ := authz.ParseSubject("sub-1")
	cred, _ := authz.NewJWTCredential(ent.ID, iss, ent.Generation, sub)
	boundP, err := authz.NewPrincipal(authz.PrincipalSpec{
		Credential: opt.Some(cred),
		Scope:      authz.TenantScope(tnA),
		Roles:      ent.Roles,
		ExpiresAt:  opt.Some(l.now().Add(time.Hour)),
	})
	if err != nil {
		t.Fatal(err)
	}
	boundLP, af := auth.VerifyLiveCredential(boundP, l.now(), authSnap.WithAuthEnabled(true))
	if af != nil {
		t.Fatal(af)
	}
	_, perr := auth.AuthorizeJob(boundLP, tenant.Key{})
	wantReason(t, "bound JWT", perr, reasons.PermissionDenied)

	noAnyCap := makeTokenJobCap(t, l, "r_no_any", "t_no_any", 12, tenant.Key{})
	_, _, perr = l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB CROSS TENANT UPDATE items SET note = 'x' WHERE id IN (SELECT id FROM ref)",
		Cap: noAnyCap,
	}, nil)
	wantReason(t, "missing ANY TENANT", perr, reasons.PermissionDenied)

	noSelCap := makeTokenJobCap(t, l, "r_no_sel", "t_no_sel", 13, tenant.Key{})
	_, _, perr = l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB CROSS TENANT UPDATE items SET note = 'x' WHERE id IN (SELECT id FROM ref)",
		Cap: noSelCap,
	}, nil)
	wantReason(t, "missing subquery SELECT", perr, reasons.PermissionDenied)

	itemsID := tableIDOf(t, l, "items")
	fullCap := makeTokenJobCap(t, l, "r_full", "t_full", 14, tenant.Key{})
	const secret = "cross-secret-param-4451"
	var storedResp []byte
	var replayed bool
	makeRegKey := func() *Idempotency {
		replayed = false
		return &Idempotency{
			Key:  "ct-reg-1",
			TTL:  time.Hour,
			Hash: [32]byte{0x11},
			Response: func() ([]byte, error) {
				storedResp = []byte("ok-reg")
				return storedResp, nil
			},
			Replay: func(b []byte) error {
				if string(b) != string(storedResp) {
					return fmt.Errorf("replay got %q, want %q", b, storedResp)
				}
				replayed = true
				return nil
			},
		}
	}
	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB CROSS TENANT UPDATE items SET note = $n WHERE id IN (SELECT id FROM ref)",
		Key: makeRegKey(),
		Cap: fullCap,
	}, ParamMap{"n": {State: 1, Value: types.StringValue(secret)}})
	if err != nil {
		t.Fatalf("cross-tenant StartJob = %v, want nil", err)
	}
	jobID := parseJobIDTest(t, res.JobID)
	// Idempotency replay returns same jobID.
	rep, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB CROSS TENANT UPDATE items SET note = $n WHERE id IN (SELECT id FROM ref)",
		Key: makeRegKey(),
		Cap: fullCap,
	}, ParamMap{"n": {State: 1, Value: types.StringValue(secret)}})
	if err != nil || !rep.Replayed || !replayed {
		t.Fatalf("replay = (%+v, replayed=%v, %v), want replayed", rep, replayed, err)
	}

	// Verify Meta 0x06, 0x2b(NoTenant, 0x01/0x03), and 0x08 DMLReservation.
	v, err := l.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	rawRec, found, err := v.Get(keyspace.JobKey(jobID))
	if err != nil || !found {
		t.Fatalf("Meta 0x06 missing: (%v, %v)", found, err)
	}
	rec, err := jobfmt.DecodeJobRecord(rawRec)
	if err != nil {
		t.Fatal(err)
	}
	if rec.Statement != "" {
		t.Fatalf("0x06 Statement = %q, want empty for DML job", rec.Statement)
	}
	payloadKey, _ := keyspace.JobPayloadKey(keyspace.NoTenant(), jobID)
	rawPayload, found, err := v.Get(payloadKey)
	if err != nil || !found {
		t.Fatalf("0x2b(0x01) missing: (%v, %v)", found, err)
	}
	payload, err := jobfmt.DecodeDMLExecPayload(rawPayload)
	if err != nil {
		t.Fatal(err)
	}
	refID := tableIDOf(t, l, "ref")
	if len(payload.ReferencedTableIDs) != 1 || payload.ReferencedTableIDs[0] != refID {
		t.Fatalf("ReferencedTableIDs = %v, want [%d]", payload.ReferencedTableIDs, refID)
	}
	stmtKey, _ := keyspace.JobStatementKey(keyspace.NoTenant(), jobID)
	rawStmt, found, err := v.Get(stmtKey)
	if err != nil || !found {
		t.Fatalf("0x2b(0x03) missing: (%v, %v)", found, err)
	}
	js, err := jobfmt.DecodeJobStatement(rawStmt)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(js.Statement, "$n") || strings.Contains(js.Statement, secret) {
		t.Fatalf("0x2b(0x03) statement = %q, want $n preserved and secret hidden", js.Statement)
	}
	tbl := mustTable(t, l, "items")
	dmlRes, hasRes := tbl.DMLReservation.Get()
	if !hasRes || dmlRes.JobID != jobID || dmlRes.Paused || dmlRes.StopSeq != 0 {
		t.Fatalf("DMLReservation = (%+v, %v), want active %s stopSeq=0", dmlRes, hasRes, jobID)
	}

	// Second cross-tenant DML job fails JOB_IN_PROGRESS; DDL job succeeds.
	_, _, err = l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB CROSS TENANT DELETE FROM items",
		Cap: fullCap,
	}, nil)
	wantReason(t, "duplicate cross-tenant slot", err, reasons.JobInProgress)
	if _, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE items ADD INDEX (note)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil); err != nil {
		t.Fatalf("DDL job alongside DMLReservation = %v, want nil", err)
	}

	// 64-job cap shared on Meta (unfinished_jobs).
	for i := range MaxMetaUnfinishedJobs - 2 {
		jid, _ := ids.JobIDFromBytes([]byte{0x01, 0x99, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, byte(i >> 8), byte(i + 1)})
		enc, _ := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
			ID:            jid,
			Statement:     "START JOB ALTER TABLE items ADD INDEX (note)",
			Status:        jobfmt.StatusRunning{},
			ProcessedRows: 0,
			StartedAt:     1,
			StopSeq:       0,
			Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
			Spec:          jobfmt.DDLJobSpec{NamespaceID: 1, TableID: itemsID, CatalogVersion: 1},
		})
		commitDirectKV(t, l, logentry.TablePut{Key: keyspace.JobKey(jid), Value: enc})
	}
	_, _, err = l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB CROSS TENANT DELETE FROM ref",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	de, ok := errors.AsType[*dberr.Error](err)
	lim, _ := de.Value(reasons.MetadataLimit)
	if !ok || de.Reason() != reasons.SizeLimitExceeded || lim != "unfinished_jobs" {
		t.Fatalf("65th Meta job = %v, want SIZE_LIMIT_EXCEEDED limit=unfinished_jobs", err)
	}
}

func TestCrossTenantDMLUnified0x27And0x2bLegacyPurgedAndFenced(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	batch(t, l,
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE t (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
	)
	tt := ids.TenantTypeID(tkStringID(t, l))
	tn1, _ := tkString(l, "t1")
	tn2, _ := tkString(l, "t2")
	for _, tn := range []tenant.Key{tn1, tn2} {
		if _, err := l.ExecuteTx(t.Context(), tn, []Step{
			step("INSERT INTO t (id, v) VALUES (1, 1), (2, 1), (3, 1)"),
		}, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	coord := NewJobCoordinator(l)
	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB CROSS TENANT UPDATE t SET v = 2",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jobID := parseJobIDTest(t, res.JobID)

	// Step with maxRows=1 until we observe a mid-tenant CursorAfterRow with empty PK in 0x27 and non-empty PK in 0x2b.
	sawEmptyPK0x27 := false
	sawCursor0x2b := false
	for range 2000 {
		tasks, err := coord.ListShardCrossTenantDMLJobs(t.Context(), shardmap.GlobalID)
		if err != nil {
			t.Fatal(err)
		}
		if len(tasks) == 0 {
			break
		}
		out, err := coord.ExecuteCrossTenantDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], 1, CrossTenantChunkHooks{})
		if err != nil {
			t.Fatal(err)
		}
		adv := out.(DMLChunkAdvanced)
		v, err := l.storage.View()
		if err != nil {
			t.Fatal(err)
		}
		_ = v.Scan(keys.JobProgress.Tag(), keys.JobProgress.End(), func(key, value []byte) error {
			ktt, b, kjid, derr := keyspace.DecodeJobProgressKey(key)
			if derr != nil || kjid != jobID || ktt != tt {
				return derr
			}
			prog, perr := jobfmt.DecodeJobProgress(value)
			if perr != nil {
				return perr
			}
			if cur, ok := prog.Cursor.(jobfmt.CursorAfterRow); ok {
				tid, hasTID := cur.TenantID.Get()
				if !hasTID || len(cur.PrimaryKey) != 0 {
					t.Fatalf("0x27 CursorAfterRow leaked PK bytes or missing tenant: %+v", cur)
				}
				if gotB := keyspace.BucketOf(tt, tid); b != gotB {
					t.Fatalf("0x27 bucket = %d, want %d for tenant %s", b, gotB, tid)
				}
				sawEmptyPK0x27 = true
				ck, _ := keyspace.JobRowCursorKey(keyspace.ForTenant(tt, tid), jobID)
				if _, found, _ := v.Get(ck); found {
					sawCursor0x2b = true
				}
			}
			return nil
		})
		_ = v.Close()
		if sawEmptyPK0x27 && sawCursor0x2b {
			break
		}
		if adv.Done {
			break
		}
	}
	if !sawEmptyPK0x27 || !sawCursor0x2b {
		t.Fatalf("did not observe unified cursor split: 0x27=%v 0x2b=%v", sawEmptyPK0x27, sawCursor0x2b)
	}

	// Find which tenant is currently mid-job, then FENCE + PURGE FORCE that tenant and insert a post-purge row!
	var midTID string
	v, _ := l.storage.View()
	_ = v.Scan(keys.JobProgress.Tag(), keys.JobProgress.End(), func(key, value []byte) error {
		_, _, kjid, derr := keyspace.DecodeJobProgressKey(key)
		if derr != nil || kjid != jobID {
			return derr
		}
		prog, _ := jobfmt.DecodeJobProgress(value)
		if cur, ok := prog.Cursor.(jobfmt.CursorAfterRow); ok {
			midTID, _ = cur.TenantID.Get()
		}
		return nil
	})
	_ = v.Close()
	if midTID == "" {
		t.Fatal("missing mid-job tenant")
	}
	midTn, _ := tkString(l, midTID)
	tok := testFenceToken(t, 2)
	if _, _, berr := l.ExecuteBatch(t.Context(), Batch{
		Tenant: midTn,
		Fence:  tok,
		Steps:  []Step{step("FENCE TENANT")},
		Auth:   DataBatch(internalcap.MintLoopbackDataTx()),
	}); berr != nil {
		t.Fatal(berr)
	}
	if _, _, err := l.ExecuteBatch(t.Context(), Batch{
		Tenant: midTn,
		Fence:  tok,
		Steps:  []Step{step("PURGE TENANT FORCE")},
		Auth:   DataBatch(internalcap.MintLoopbackDataTx()),
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := l.ExecuteBatch(t.Context(), Batch{
		Tenant: midTn,
		Fence:  tok,
		Steps:  []Step{step("INSERT INTO t (id, v) VALUES (99, 1)")},
		Auth:   DataBatch(internalcap.MintLoopbackDataTx()),
	}); err != nil {
		t.Fatal(err)
	}

	// Next chunk MUST skip the purged tenant even while fenced!
	total := runCrossJobToCompletion(t, coord, shardmap.GlobalID, jobID, 1)
	if total == 0 {
		t.Fatal("expected non-zero processed rows completing cross-tenant job")
	}
	// Unfence and confirm post-purge row of midTn remained v=1 (skipped!).
	if _, _, err := l.ExecuteBatch(t.Context(), Batch{
		Tenant: midTn,
		Fence:  tok,
		Steps:  []Step{step("UNFENCE TENANT")},
		Auth:   DataBatch(internalcap.MintLoopbackDataTx()),
	}); err != nil {
		t.Fatal(err)
	}
	var sink captureSingleInt64
	if err := l.Query(t.Context(), midTn, "SELECT v FROM t WHERE id = 99", nil, &sink); err != nil {
		t.Fatal(err)
	}
	if sink.v != 1 {
		t.Fatalf("purged+fenced tenant post-purge row v = %d, want 1 (must be skipped)", sink.v)
	}
	if _, err := coord.FinalizeCrossTenantDMLJob(t.Context(), jobID, tableIDOf(t, l, "t"), total); err != nil {
		t.Fatal(err)
	}

	// Legacy CursorAfterRow in 0x27 with non-empty PK and NO 0x2b must continue
	// from that PK (leaving id=1 untouched at v=2) and write the new PK-free form.
	res2, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB CROSS TENANT UPDATE t SET v = 3",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	job2 := parseJobIDTest(t, res2.JobID)
	otherTn := tn2
	otherID := "t2"
	if midTID == "t2" {
		otherTn = tn1
		otherID = "t1"
	}
	tblT := mustTable(t, l, "t")
	rowKey1, _, err := (codec.Table{Def: tblT}).EncodeRow([]types.Value{types.StringValue(otherID), types.Int64Value(1), types.Int64Value(2)})
	if err != nil {
		t.Fatal(err)
	}
	_, _, pk1, err := tablekey.DecodeTableRowPrefix(rowKey1, tt)
	if err != nil {
		t.Fatal(err)
	}
	legKey := keyspace.JobProgressKey(tt, keyspace.BucketOf(tt, otherID), job2)
	legVal, err := jobfmt.EncodeJobProgress(jobfmt.JobProgress{
		JobID:         job2,
		StopSeq:       0,
		ProcessedRows: 1,
		Cursor:        jobfmt.CursorAfterRow{TenantID: opt.Some(otherID), PrimaryKey: pk1},
	})
	if err != nil {
		t.Fatal(err)
	}
	commitDirectKV(t, l, logentry.TablePut{Key: legKey, Value: legVal})
	// Fast-forward any buckets before otherID and step one row chunk (id=2).
	sawNewForm := false
	for range 2000 {
		tasks, terr := coord.ListShardCrossTenantDMLJobs(t.Context(), shardmap.GlobalID)
		if terr != nil {
			t.Fatal(terr)
		}
		if len(tasks) == 0 {
			break
		}
		out, cerr := coord.ExecuteCrossTenantDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], 1, CrossTenantChunkHooks{})
		if cerr != nil {
			t.Fatal(cerr)
		}
		if out.(DMLChunkAdvanced).Done {
			break
		}
		lv, _ := l.storage.View()
		rawLeg, foundLeg, _ := lv.Get(legKey)
		if foundLeg {
			prog, _ := jobfmt.DecodeJobProgress(rawLeg)
			if cur, ok := prog.Cursor.(jobfmt.CursorAfterRow); ok && len(cur.PrimaryKey) == 0 {
				ck, _ := keyspace.JobRowCursorKey(keyspace.ForTenant(tt, otherID), job2)
				if _, hasCur, _ := lv.Get(ck); hasCur {
					sawNewForm = true
				}
			}
		}
		_ = lv.Close()
		if sawNewForm {
			break
		}
	}
	if !sawNewForm {
		t.Fatal("resuming legacy CursorAfterRow did not write PK-free 0x27 + 0x2b cursor")
	}
	var id1Sink captureSingleInt64
	if err := l.Query(t.Context(), otherTn, "SELECT v FROM t WHERE id = 1", nil, &id1Sink); err != nil {
		t.Fatal(err)
	}
	if id1Sink.v != 2 {
		t.Fatalf("row id=1 before legacy cursor changed to v=%d, want 2", id1Sink.v)
	}
	var id2Sink captureSingleInt64
	if err := l.Query(t.Context(), otherTn, "SELECT v FROM t WHERE id = 2", nil, &id2Sink); err != nil {
		t.Fatal(err)
	}
	if id2Sink.v != 3 {
		t.Fatalf("row id=2 after legacy cursor v=%d, want 3", id2Sink.v)
	}
}

func TestCrossTenantDMLPhaseScopedFailedTenantStaleStopSeqAndRenameSwap(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	batch(t, l,
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE t (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		step("CREATE TABLE ref (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		step("CREATE ROLE r_ct"),
		step("GRANT SELECT, UPDATE, JOB ON TABLE t TO r_ct"),
		step("GRANT SELECT ON TABLE ref TO r_ct"),
		step("GRANT ANY TENANT ON TENANT TYPE tk_string TO r_ct"),
	)
	tn1, _ := tkString(l, "t1")
	if _, err := l.ExecuteTx(t.Context(), tn1, []Step{
		step("INSERT INTO t (id, v) VALUES (1, 10)"),
		step("INSERT INTO ref (id) VALUES (1)"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	coord := NewJobCoordinator(l)
	recRouter := &recordingBarrierRouter{ShardRouter: l.router}
	l.router = recRouter

	// 1. Mid-job REVOKE ANY TENANT fails with PERMISSION_DENIED and FailedTenant = None (A36-M1), runs barrier (A36-H2).
	ctCap := makeTokenJobCap(t, l, "r_ct", "t_ct", 31, tenant.Key{})
	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB CROSS TENANT UPDATE t SET v = 20 WHERE id IN (SELECT id FROM ref)",
		Cap: ctCap,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	j1 := parseJobIDTest(t, res.JobID)
	batch(t, l, step("REVOKE ANY TENANT ON TENANT TYPE tk_string FROM r_ct"))
	tasks, _ := coord.ListShardCrossTenantDMLJobs(t.Context(), shardmap.GlobalID)
	out, err := coord.ExecuteCrossTenantDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], 10, CrossTenantChunkHooks{})
	if err != nil || out != (DMLChunkFailed{Reason: reasons.PermissionDenied}) {
		t.Fatalf("after REVOKE ANY TENANT = (%#v, %v), want DMLChunkFailed{PERMISSION_DENIED}", out, err)
	}
	v, _ := l.storage.View()
	raw1, _, _ := v.Get(keyspace.JobKey(j1))
	_ = v.Close()
	rec1, _ := jobfmt.DecodeJobRecord(raw1)
	st1 := rec1.Status.(jobfmt.StatusFailed)
	if st1.FailedTenant.IsSome() {
		t.Fatalf("auth failure must leave FailedTenant None, got %+v", st1.FailedTenant)
	}
	barrierCalls := recRouter.take()
	if len(barrierCalls) == 0 {
		t.Fatalf("FAILED did not invoke AwaitJobStopBarrier")
	}
	lastBarrier, ok := barrierCalls[len(barrierCalls)-1].target.(StopOneJob)
	if !ok || lastBarrier.JobID != j1 || lastBarrier.StopSeq != rec1.StopSeq {
		t.Fatalf("FAILED barrier calls = %+v, want StopOneJob{%s, %d}", barrierCalls, j1, rec1.StopSeq)
	}

	// 2. Stale chunkStopSeq is ignored even while the job is RUNNING (after RESUME advances StopSeq).
	batch(t, l, step("GRANT ANY TENANT ON TENANT TYPE tk_string TO r_ct"))
	if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, fmt.Sprintf("RESUME JOB '%s'", j1), nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatal(err)
	}
	outStale, err := coord.failCrossTenantDMLJob(t.Context(), j1, 0, reasons.Internal, "stale", opt.None[jobfmt.JobTenantRef]())
	if err != nil || outStale != (DMLChunkStopped{}) {
		t.Fatalf("stale fail on RUNNING job with StopSeq>0 = (%#v, %v), want DMLChunkStopped", outStale, err)
	}
	if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, fmt.Sprintf("KILL JOB '%s'", j1), nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatal(err)
	}

	// 3. RENAME + recreate of referenced table fails OBJECT_NOT_FOUND with FailedTenant = None.
	res2, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB CROSS TENANT UPDATE t SET v = 30 WHERE id IN (SELECT id FROM ref)",
		Cap: ctCap,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	j2 := parseJobIDTest(t, res2.JobID)
	batch(t, l,
		step("ALTER TABLE ref RENAME TO ref_old"),
		step("CREATE TABLE ref (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
	)
	tasks, _ = coord.ListShardCrossTenantDMLJobs(t.Context(), shardmap.GlobalID)
	out2, err := coord.ExecuteCrossTenantDMLChunk(t.Context(), shardmap.GlobalID, tasks[0], 10, CrossTenantChunkHooks{})
	if err != nil || out2 != (DMLChunkFailed{Reason: reasons.ObjectNotFound}) {
		t.Fatalf("after ref rename+recreate = (%#v, %v), want DMLChunkFailed{OBJECT_NOT_FOUND}", out2, err)
	}
	v, _ = l.storage.View()
	raw2, _, _ := v.Get(keyspace.JobKey(j2))
	_ = v.Close()
	rec2, _ := jobfmt.DecodeJobRecord(raw2)
	if rec2.Status.(jobfmt.StatusFailed).FailedTenant.IsSome() {
		t.Fatalf("ref identity failure must leave FailedTenant None")
	}
	if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, fmt.Sprintf("KILL JOB '%s'", j2), nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatal(err)
	}
}

func TestSweepOrphanProgressCleansStale0x2bAndPreservesLive0x2a(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	batch(t, l,
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE t (tn tk_string, id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
	)
	tn, _ := tkString(l, "t1")
	ktn := keyspaceTenantOf(tn)
	tt := ids.TenantTypeID(tkStringID(t, l))
	// Start a real single-tenant DML job and put a 0x2b cursor for it.
	resLive, _, err := l.StartJob(t.Context(), StartJobRequest{
		Tenant: tn,
		SQL:    "START JOB UPDATE t SET note = 'live'",
		Cap:    internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	liveID := parseJobIDTest(t, resLive.JobID)
	orphanID, _ := ids.JobIDFromBytes([]byte{0x01, 0x97, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x77})
	liveCurKey, _ := keyspace.JobRowCursorKey(ktn, liveID)
	orphanCurKey, _ := keyspace.JobRowCursorKey(ktn, orphanID)
	orphanProgKey := keyspace.JobProgressKey(tt, keyspace.BucketOf(tt, "t1"), orphanID)
	curVal, _ := jobfmt.EncodeJobRowCursor(jobfmt.JobRowCursor{StopSeq: 0, ProcessedRows: 1, PrimaryKey: []byte{1}})
	progVal, _ := jobfmt.EncodeJobProgress(jobfmt.JobProgress{JobID: orphanID, StopSeq: 0, ProcessedRows: 1, Cursor: jobfmt.CursorAfterRow{TenantID: opt.Some("t1"), PrimaryKey: nil}})
	commitDirectKV(t, l,
		logentry.TablePut{Key: liveCurKey, Value: curVal},
		logentry.TablePut{Key: orphanCurKey, Value: curVal},
		logentry.TablePut{Key: orphanProgKey, Value: progVal},
	)
	coord := NewJobCoordinator(l)
	swept, err := coord.SweepOrphanProgress(t.Context(), shardmap.GlobalID)
	if err != nil {
		t.Fatal(err)
	}
	if n, ok := swept.Get(); !ok || n != 2 {
		t.Fatalf("SweepOrphanProgress deleted = %+v, want Some(2) (orphan 0x27 + orphan 0x2b)", swept)
	}
	v, _ := l.storage.View()
	defer func() { _ = v.Close() }()
	if _, found, _ := v.Get(liveCurKey); !found {
		t.Fatal("SweepOrphanProgress deleted live single-tenant 0x2b cursor")
	}
	if _, found, _ := v.Get(orphanCurKey); found {
		t.Fatal("SweepOrphanProgress left orphan 0x2b cursor behind")
	}
	if _, found, _ := v.Get(orphanProgKey); found {
		t.Fatal("SweepOrphanProgress left orphan 0x27 progress behind")
	}
}

func TestCrossTenantDMLDropCascadeStopsBeforeFoldAndSweep(t *testing.T) {
	clk := clock.NewVirtual(clock.Real{})
	l := newEnv(t, true).start(t, clk)
	batch(t, l,
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE t (tn tk_string, id INT64, v INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
	)
	tn1, _ := tkString(l, "t1")
	if _, err := l.ExecuteTx(t.Context(), tn1, []Step{
		step("INSERT INTO t (id, v) VALUES (1, 1), (2, 1), (3, 1)"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB CROSS TENANT UPDATE t SET v = 2",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jobID := parseJobIDTest(t, res.JobID)
	coord := NewJobCoordinator(l)
	// Commit partial rows on 0x27 while Meta 0x06 still holds ProcessedRows=0.
	total := runCrossJobToCompletion(t, coord, shardmap.GlobalID, jobID, 1)
	if total != 3 {
		t.Fatalf("shard processed = %d, want 3", total)
	}
	recRouter := &recordingBarrierRouter{ShardRouter: l.router}
	l.router = recRouter
	batch(t, l, step("DROP TABLE t CASCADE"))
	var seqs []uint64
	for _, call := range recRouter.take() {
		if so, ok := call.target.(StopOneJob); ok && so.JobID == jobID {
			seqs = append(seqs, so.StopSeq)
		}
	}
	if len(seqs) < 2 || seqs[0] == math.MaxUint64 || seqs[len(seqs)-1] != math.MaxUint64 {
		t.Fatalf("DROP CASCADE stop barrier StopSeqs = %v, want [<MaxUint64 ..., MaxUint64]", seqs)
	}
	v, _ := l.storage.View()
	defer func() { _ = v.Close() }()
	raw, found, _ := v.Get(keyspace.JobKey(jobID))
	if !found {
		t.Fatal("Meta 0x06 missing after DROP CASCADE")
	}
	rec, _ := jobfmt.DecodeJobRecord(raw)
	if rec.State() != jobfmt.JobStateKilled || rec.ProcessedRows != 3 {
		t.Fatalf("after DROP CASCADE: state=%s processed=%d, want KILLED processed=3", rec.State(), rec.ProcessedRows)
	}
	payloadKey, _ := keyspace.JobPayloadKey(keyspace.NoTenant(), jobID)
	if _, hasP, _ := v.Get(payloadKey); hasP {
		t.Fatal("0x2b(NoTenant, 0x01) survived DROP CASCADE")
	}
}

func TestCrossTenantDMLReconcilesOrphan0x29AndRejectsLive0x29(t *testing.T) {
	e := newMultiEnv(t)
	e.ddl(
		step("CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING"),
		step("CREATE TABLE lease_ct (tn tk_string, id INT64, note STRING, PRIMARY KEY (id)) TENANT KEY (tn)"),
	)
	metaProc := e.query
	tenantProc := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	shardID := e.router.dataShards[0].ID()
	wired := &twoJobRouter{
		ShardRouter: e.router,
		meta:        procShard{Shard: e.router.meta, proc: e.query},
		global:      procShard{Shard: e.router.global, proc: e.query},
		data:        []Shard{procShard{Shard: e.router.dataShards[0], proc: tenantProc}},
	}
	tenantProc.leases = joblease.NewTracker(shardID, false, metaLeaseClient{router: wired}, openLeaseView(tenantProc))
	e.query.router = wired
	defer func() { e.query.router = e.router }()
	tblID := tableIDOf(t, metaProc, "lease_ct")
	coord := NewJobCoordinator(metaProc)

	// Orphan 0x29 lease: cross-tenant registration reconciles once and succeeds.
	if _, err := coord.AcquireTableJobLease(t.Context(), tblID, shardID); err != nil {
		t.Fatal(err)
	}
	res, _, err := metaProc.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB CROSS TENANT DELETE FROM lease_ct",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatalf("cross-tenant StartJob on orphan 0x29 = %v, want nil", err)
	}
	if got := readStoredLease(t, metaProc, tblID, shardID); got != 0 {
		t.Fatalf("orphan 0x29 lease survived cross-tenant StartJob: %d", got)
	}
	if _, err := metaProc.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, fmt.Sprintf("KILL JOB '%s'", res.JobID), nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatal(err)
	}

	// Live single-tenant DML job holds 0x29: cross-tenant registration fails JOB_IN_PROGRESS.
	tnStr := tenantsAcrossAllDataShards(e.router.placement, tkStringID(t, metaProc), 1)[shardID][0]
	tn, err := tkString(metaProc, tnStr)
	if err != nil {
		t.Fatal(err)
	}
	ep, err := coord.AcquireTableJobLease(t.Context(), tblID, shardID)
	if err != nil {
		t.Fatal(err)
	}
	liveJobID, err := ids.JobIDFromBytes([]byte{0x01, 0x96, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x07})
	if err != nil {
		t.Fatal(err)
	}
	ktn := keyspace.ForTenant(tn.TypeID(), tnStr)
	activeKey, err := keyspace.ActiveDmlJobKey(ktn, liveJobID)
	if err != nil {
		t.Fatal(err)
	}
	activeVal, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
		ID:            liveJobID,
		Statement:     "",
		Status:        jobfmt.StatusRunning{},
		ProcessedRows: 0,
		StartedAt:     1,
		StopSeq:       0,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec: jobfmt.DMLJobSpec{
			Scope: jobfmt.DMLSingleTenant{
				Tenant:                jobfmt.JobTenantRef{TypeID: tn.TypeID(), ID: tnStr, TypeName: opt.None[string]()},
				Registration:          jobfmt.DMLRegistrationUnbound{},
				LeaseEpoch:            ep,
				CredentialTenantBound: false,
			},
			Statement:         jobfmt.DMLDelete{},
			TargetNamespaceID: opt.None[ids.ObjectID](),
			TargetTableID:     tblID,
			FrozenNow:         1,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	commitDirectKV(t, tenantProc, logentry.TablePut{Key: activeKey, Value: activeVal})
	_, _, err = metaProc.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB CROSS TENANT DELETE FROM lease_ct",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	de, ok := errors.AsType[*dberr.Error](err)
	gotJobID, _ := de.Value(reasons.MetadataJobId)
	if !ok || de.Reason() != reasons.JobInProgress || gotJobID != liveJobID.String() {
		t.Fatalf("cross-tenant StartJob with live 0x29 = %v, want JOB_IN_PROGRESS jobId=%s", err, liveJobID)
	}
}
