package queryprocessor

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type recordingAdjudicator struct {
	Adjudicator
	reqs *[]commitrequest.Request
}

func (r recordingAdjudicator) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	*r.reqs = append(*r.reqs, req)
	return r.Adjudicator.Commit(ctx, req)
}

func (r recordingAdjudicator) Alone(ctx context.Context) (Alone, error) {
	inner, err := r.Adjudicator.Alone(ctx)
	if err != nil {
		return nil, err
	}
	return recordingAlone{Alone: inner, reqs: r.reqs}, nil
}

type recordingAlone struct {
	Alone
	reqs *[]commitrequest.Request
}

func (r recordingAlone) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	*r.reqs = append(*r.reqs, req)
	return r.Alone.Commit(ctx, req)
}

func captureValidationChunkCommits(t *testing.T, l *Processor, fn func()) []commitrequest.Request {
	t.Helper()
	var reqs []commitrequest.Request
	orig := l.adj
	l.adj = recordingAdjudicator{Adjudicator: orig, reqs: &reqs}
	defer func() { l.adj = orig }()
	fn()
	return reqs
}

func assertOnlyJobProgressCommit(t *testing.T, what string, reqs []commitrequest.Request) {
	t.Helper()
	if len(reqs) != 1 {
		t.Fatalf("%s: captured %d commits, want 1", what, len(reqs))
	}
	req := reqs[0]
	if len(req.BackfillWrites) != 0 {
		t.Fatalf("%s: BackfillWrites = %v, want empty", what, req.BackfillWrites)
	}
	if len(req.BitmapEdits) != 0 {
		t.Fatalf("%s: BitmapEdits = %v, want empty", what, req.BitmapEdits)
	}
	if req.SharedDataDelta != 0 {
		t.Fatalf("%s: SharedDataDelta = %d, want 0", what, req.SharedDataDelta)
	}
	if len(req.Mutations) != 1 {
		t.Fatalf("%s: Mutations len = %d (%+v), want 1 (only keys.JobProgress)", what, len(req.Mutations), req.Mutations)
	}
	put, ok := req.Mutations[0].(logentry.TablePut)
	if !ok {
		t.Fatalf("%s: Mutation[0] = %T, want logentry.TablePut", what, req.Mutations[0])
	}
	if !bytes.HasPrefix(put.Key, keys.JobProgress.Tag()) {
		t.Fatalf("%s: Mutation[0] key = %x, want prefix %x (keys.JobProgress)", what, put.Key, keys.JobProgress.Tag())
	}
}

func TestOnlineValidationWriteOnlyGatingBuildAgainAndRollback(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE TENANT TYPE org_id AS STRING"),
		step("CREATE SCHEMA other"),
		step("CREATE TABLE other.items (id INT64, s STRING, ns Nullable(STRING), n Nullable(INT64), PRIMARY KEY (id))"),
		step("CREATE TABLE sh_val (id INT64, s STRING, n Nullable(INT64), PRIMARY KEY (id)) SHARED"),
	)
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO other.items (id, s, ns, n) VALUES (1, 'ok_1', 'ok_2', 10), (2, 'bad value', NULL, NULL)"),
		step("INSERT INTO sh_val (id, s, n) VALUES (1, 'good', 5)"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	coord := NewJobCoordinator(l)

	// 1. ADD CHECK starts directly at StageWriteOnly (no StageDeleteOnly).
	resCk, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE other.items ADD CONSTRAINT ck_n CHECK (n > 0)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidCk, _ := ids.ParseJobID(resCk.JobID)
	jobCk := mustSingleDDLJob(t, coord, jidCk)
	hdrCk, ok := jobCk.Header.Get()
	if !ok || hdrCk.Stage != catalog.StageWriteOnly {
		t.Fatalf("ADD CHECK initial stage = (%+v, %v), want WRITE_ONLY", hdrCk, ok)
	}
	// Foreground write violating StageWriteOnly CHECK fails CHECK_VIOLATION.
	_, err = l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO other.items (id, s, ns, n) VALUES (3, 'ok', 'ok', -1)"),
	}, nil, nil)
	wantReason(t, "foreground CHECK write gate", err, reasons.CheckViolation)

	// Validation chunk scans row 2 (n=NULL passes CHECK), row 1 (10>0 passes CHECK),
	// and writes zero 0x01 rows and zero ColumnarMark keys.
	tasksCk, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	if err != nil || len(tasksCk) != 1 {
		t.Fatalf("tasksCk = (%+v, %v), want 1", tasksCk, err)
	}
	if _, ok := tasksCk[0].Target.(ValidateCheckTarget); !ok {
		t.Fatalf("target = %T, want ValidateCheckTarget", tasksCk[0].Target)
	}
	rowSpan := catalog.RowSpan(jobCk.Spec.TableID)
	beforeRows := countKeysInSpan(t, l, rowSpan)
	var outCk ChunkOutcome
	reqsCk := captureValidationChunkCommits(t, l, func() {
		var cerr error
		outCk, cerr = coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasksCk[0], jobCk.Record.Owner, 1024, false)
		if cerr != nil {
			t.Fatal(cerr)
		}
	})
	assertOnlyJobProgressCommit(t, "ADD CHECK", reqsCk)
	advCk, ok := outCk.(ChunkAdvanced)
	if !ok || !advCk.Done || advCk.ProcessedRows != 2 {
		t.Fatalf("ADD CHECK chunk = %T (%+v), want Done ProcessedRows=2", outCk, outCk)
	}
	if got := countKeysInSpan(t, l, rowSpan); got != beforeRows {
		t.Fatalf("row count changed %d -> %d", beforeRows, got)
	}
	markSpan, err := tablekey.ColumnarMarkSpan(jobCk.Spec.TableID, keyspace.AllTenants())
	if err != nil {
		t.Fatal(err)
	}
	if marks := countKeysInSpan(t, l, markSpan); marks != 0 {
		t.Fatalf("ColumnarMark count = %d, want 0", marks)
	}
	if _, err := coord.FinalizeDDLJob(t.Context(), jidCk, jobCk.Spec.TableID, advCk.ProcessedRows); err != nil {
		t.Fatal(err)
	}

	// 2. SET NOT NULL fails on live NULL row and rolls back cleanly.
	resNN, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE other.items ALTER COLUMN n SET DATA TYPE INT64",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidNN, _ := ids.ParseJobID(resNN.JobID)
	jobNN := mustSingleDDLJob(t, coord, jidNN)
	// Foreground NULL write blocked during StageWriteOnly.
	_, err = l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO other.items (id, s, ns, n) VALUES (4, 'ok', 'ok', NULL)"),
	}, nil, nil)
	wantReason(t, "foreground NOT NULL write gate", err, reasons.NotNullViolation)

	tasksNN, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	if err != nil || len(tasksNN) != 1 {
		t.Fatalf("tasksNN = (%+v, %v), want 1", tasksNN, err)
	}
	outNN, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasksNN[0], jobNN.Record.Owner, 1024, false)
	if err != nil {
		t.Fatal(err)
	}
	failNN, ok := outNN.(ChunkFailed)
	if !ok || failNN.Reason != reasons.NotNullViolation {
		t.Fatalf("SET NOT NULL chunk = %T (%+v), want ChunkFailed NOT_NULL_VIOLATION", outNN, outNN)
	}
	if _, err := coord.FailDDLJob(t.Context(), jidNN, jobNN.Spec.TableID, failNN.Reason, failNN.Message); err != nil {
		t.Fatal(err)
	}
	if pos, _ := mustTable(t, l, "items").ColumnIndexByName("n"); !mustTable(t, l, "items").Columns[pos].Type.Nullable() {
		t.Fatal("column n lost Nullable after rolled-back SET NOT NULL")
	}

	// Succeeding SET NOT NULL validation chunk on sh_val commits only keys.JobProgress.
	resNNOK, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE sh_val ALTER COLUMN n SET DATA TYPE INT64",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidNNOK, _ := ids.ParseJobID(resNNOK.JobID)
	jobNNOK := mustSingleDDLJob(t, coord, jidNNOK)
	tasksNNOK, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	if err != nil || len(tasksNNOK) != 1 {
		t.Fatalf("tasksNNOK = (%+v, %v), want 1", tasksNNOK, err)
	}
	var outNNOK ChunkOutcome
	reqsNNOK := captureValidationChunkCommits(t, l, func() {
		var cerr error
		outNNOK, cerr = coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasksNNOK[0], jobNNOK.Record.Owner, 1024, false)
		if cerr != nil {
			t.Fatal(cerr)
		}
	})
	assertOnlyJobProgressCommit(t, "SET NOT NULL", reqsNNOK)
	advNNOK, ok := outNNOK.(ChunkAdvanced)
	if !ok || !advNNOK.Done || advNNOK.ProcessedRows != 1 {
		t.Fatalf("SET NOT NULL chunk = %T (%+v), want Done ProcessedRows=1", outNNOK, outNNOK)
	}
	if _, err := coord.FinalizeDDLJob(t.Context(), jidNNOK, jobNNOK.Spec.TableID, advNNOK.ProcessedRows); err != nil {
		t.Fatal(err)
	}

	// 3. SET DATA TYPE <as_string_tenant_type> blocks DROP TYPE while pending,
	// enforces BuildAgain with stepIndex, and releases TypeUser on abort.
	resTT, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE other.items ALTER COLUMN s SET DATA TYPE org_id",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidTT, _ := ids.ParseJobID(resTT.JobID)
	jobTT := mustSingleDDLJob(t, coord, jidTT)
	_, _, err = l.ExecuteCatalogTx(t.Context(), []Step{step("DROP TYPE org_id")}, nil, nil)
	wantReason(t, "DROP TYPE while pending", err, reasons.DependentsExist)

	// Foreground invalid string write blocked during StageWriteOnly.
	_, err = l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO other.items (id, s, ns, n) VALUES (5, 'has space', 'ok', 1)"),
	}, nil, nil)
	wantReason(t, "foreground tenant type write gate", err, reasons.InvalidValue)

	// Validation chunk catches 'bad value' row 2 and fails with INVALID_VALUE.
	tasksTT, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	if err != nil || len(tasksTT) != 1 {
		t.Fatalf("tasksTT = (%+v, %v), want 1", tasksTT, err)
	}
	outTT, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasksTT[0], jobTT.Record.Owner, 1024, false)
	if err != nil {
		t.Fatal(err)
	}
	failTT, ok := outTT.(ChunkFailed)
	if !ok || failTT.Reason != reasons.InvalidValue {
		t.Fatalf("SET DATA TYPE tenant chunk = %T (%+v), want ChunkFailed INVALID_VALUE", outTT, outTT)
	}
	if _, err := coord.FailDDLJob(t.Context(), jidTT, jobTT.Spec.TableID, failTT.Reason, failTT.Message); err != nil {
		t.Fatal(err)
	}
	if pos, _ := mustTable(t, l, "items").ColumnIndexByName("s"); mustTable(t, l, "items").Columns[pos].Type.Kind() != types.String {
		t.Fatal("column s changed type after rollback")
	}

	// 4. BuildAgain enforces newly staged PendingSetColumnTenantType with exact
	// stepIndex ("1") when rebuilt against the post-StartJob catalog version.
	shDef := mustTable(t, l, "sh_val")
	shTbl := codec.Prepare(catalog.TableRef{Def: shDef, Name: "public.sh_val", NameIdent: qpIdent("public", "sh_val")})
	validRow := qpMustRow(t, shTbl, types.Int64Value(2), types.StringValue("ok_2"), types.Int64Value(2))
	badRow := qpMustRow(t, shTbl, types.Int64Value(3), types.StringValue("bad space"), types.Int64Value(3))
	tx, closeTx := qpOpenTx(t, l)
	tx.UseTable(shDef.ID, "public", "sh_val", qpIdent("public", "sh_val"))
	stmt0, _ := tx.BeginStatement(0)
	if err := rowwrite.Apply(tx, stmt0, &shTbl, "INSERT", rowwrite.Change{New: qpCheckedOf(t, shTbl, validRow)}); err != nil {
		t.Fatal(err)
	}
	stmt1, _ := tx.BeginStatement(1)
	if err := rowwrite.Apply(tx, stmt1, &shTbl, "INSERT", rowwrite.Change{New: qpCheckedOf(t, shTbl, badRow)}); err != nil {
		t.Fatal(err)
	}
	req, _, err := tx.Request()
	if err != nil {
		t.Fatal(err)
	}
	closeTx()
	_, meta, serr := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE sh_val ALTER COLUMN s SET DATA TYPE org_id",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if serr != nil {
		t.Fatal(serr)
	}
	if err := l.waitApplied(t.Context(), meta.CatalogVersion); err != nil {
		t.Fatal(err)
	}
	_, txErr := l.buildAgain(t.Context(), tx, req, meta.CatalogVersion)
	var de *dberr.Error
	if !errors.As(txErr, &de) || de.Reason() != reasons.InvalidValue {
		t.Fatalf("BuildAgain with newly staged PendingSetColumnTenantType = %v, want INVALID_VALUE", txErr)
	}
	if stepIdx, has := de.Value(reasons.MetadataStepIndex); !has || stepIdx != "1" {
		t.Fatalf("BuildAgain stepIndex = (%q, %v), want 1", stepIdx, has)
	}
	// Dropping table with CASCADE clears pending TypeUser so DROP TYPE org_id succeeds!
	batch(t, l, step("DROP TABLE sh_val CASCADE"), step("DROP TYPE org_id"))
}

func TestOnlineValidationBuildAgainPendingSetNotNullAndRenameKeepsTypeUser(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE TENANT TYPE tag_id AS STRING"),
		step("CREATE TABLE t (id INT64, s STRING, n Nullable(INT64), PRIMARY KEY (id))"),
		step("CREATE TABLE ck_tbl (id INT64, n INT64, PRIMARY KEY (id))"),
	)
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO t (id, s, n) VALUES (1, 'ok', 1)"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	// BuildAgain rejects NULL inserted at step 1 before StageWriteOnly PendingSetNotNull.
	tDef := mustTable(t, l, "t")
	tTbl := codec.Prepare(catalog.TableRef{Def: tDef, Name: "public.t", NameIdent: qpIdent("public", "t")})
	tValid := qpMustRow(t, tTbl, types.Int64Value(2), types.StringValue("ok"), types.Int64Value(2))
	tNull := qpMustRow(t, tTbl, types.Int64Value(3), types.StringValue("ok"), types.Null())
	txNN, closeNN := qpOpenTx(t, l)
	txNN.UseTable(tDef.ID, "public", "t", qpIdent("public", "t"))
	stmt0, _ := txNN.BeginStatement(0)
	if err := rowwrite.Apply(txNN, stmt0, &tTbl, "INSERT", rowwrite.Change{New: qpCheckedOf(t, tTbl, tValid)}); err != nil {
		t.Fatal(err)
	}
	stmt1, _ := txNN.BeginStatement(1)
	if err := rowwrite.Apply(txNN, stmt1, &tTbl, "INSERT", rowwrite.Change{New: qpCheckedOf(t, tTbl, tNull)}); err != nil {
		t.Fatal(err)
	}
	reqNN, _, err := txNN.Request()
	if err != nil {
		t.Fatal(err)
	}
	closeNN()
	_, metaNN, serr := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE t ALTER COLUMN n SET DATA TYPE INT64",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if serr != nil {
		t.Fatal(serr)
	}
	if err := l.waitApplied(t.Context(), metaNN.CatalogVersion); err != nil {
		t.Fatal(err)
	}
	_, txErr := l.buildAgain(t.Context(), txNN, reqNN, metaNN.CatalogVersion)
	var deNN *dberr.Error
	if !errors.As(txErr, &deNN) || deNN.Reason() != reasons.NotNullViolation {
		t.Fatalf("BuildAgain PendingSetNotNull = %v, want NOT_NULL_VIOLATION", txErr)
	}
	if stepIdx, has := deNN.Value(reasons.MetadataStepIndex); !has || stepIdx != "1" {
		t.Fatalf("BuildAgain PendingSetNotNull stepIndex = (%q, %v), want 1", stepIdx, has)
	}

	// BuildAgain rejects CHECK violation inserted at step 1 before StageWriteOnly PendingAddCheck.
	ckDef := mustTable(t, l, "ck_tbl")
	ckTbl := codec.Prepare(catalog.TableRef{Def: ckDef, Name: "public.ck_tbl", NameIdent: qpIdent("public", "ck_tbl")})
	ckValid := qpMustRow(t, ckTbl, types.Int64Value(1), types.Int64Value(5))
	ckBad := qpMustRow(t, ckTbl, types.Int64Value(2), types.Int64Value(-1))
	txCk, closeCk := qpOpenTx(t, l)
	txCk.UseTable(ckDef.ID, "public", "ck_tbl", qpIdent("public", "ck_tbl"))
	ckStmt0, _ := txCk.BeginStatement(0)
	if err := rowwrite.Apply(txCk, ckStmt0, &ckTbl, "INSERT", rowwrite.Change{New: qpCheckedOf(t, ckTbl, ckValid)}); err != nil {
		t.Fatal(err)
	}
	ckStmt1, _ := txCk.BeginStatement(1)
	if err := rowwrite.Apply(txCk, ckStmt1, &ckTbl, "INSERT", rowwrite.Change{New: qpCheckedOf(t, ckTbl, ckBad)}); err != nil {
		t.Fatal(err)
	}
	reqCk, _, err := txCk.Request()
	if err != nil {
		t.Fatal(err)
	}
	closeCk()
	resCk, metaCk, serr := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE ck_tbl ADD CONSTRAINT ck_pos CHECK (n > 0)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if serr != nil {
		t.Fatal(serr)
	}
	if err := l.waitApplied(t.Context(), metaCk.CatalogVersion); err != nil {
		t.Fatal(err)
	}
	_, ckErr := l.buildAgain(t.Context(), txCk, reqCk, metaCk.CatalogVersion)
	var deCk *dberr.Error
	if !errors.As(ckErr, &deCk) || deCk.Reason() != reasons.CheckViolation {
		t.Fatalf("BuildAgain PendingAddCheck = %v, want CHECK_VIOLATION", ckErr)
	}
	if stepIdx, has := deCk.Value(reasons.MetadataStepIndex); !has || stepIdx != "1" {
		t.Fatalf("BuildAgain PendingAddCheck stepIndex = (%q, %v), want 1", stepIdx, has)
	}
	coord := NewJobCoordinator(l)
	jidCk, _ := ids.ParseJobID(resCk.JobID)
	if _, err := coord.FailDDLJob(t.Context(), jidCk, ckDef.ID, reasons.CheckViolation, "cancel"); err != nil {
		t.Fatal(err)
	}

	// Kill the NOT NULL job and start tenant type conversion, then RENAME TABLE
	// and verify DROP TYPE still reports the renamed table name.
	jobs, err := coord.ListActiveMetaDDLJobs(t.Context())
	if err != nil || len(jobs) != 1 {
		t.Fatalf("jobs = (%d, %v), want 1", len(jobs), err)
	}
	if _, err := coord.FailDDLJob(t.Context(), jobs[0].Record.ID, jobs[0].Spec.TableID, reasons.InvalidValue, "cancel"); err != nil {
		t.Fatal(err)
	}
	resTT, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE t ALTER COLUMN s SET DATA TYPE tag_id",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	batch(t, l, step("ALTER TABLE t RENAME TO t_renamed"))
	_, _, dropErr := l.ExecuteCatalogTx(t.Context(), []Step{step("DROP TYPE tag_id")}, nil, nil)
	var de *dberr.Error
	if !errors.As(dropErr, &de) || de.Reason() != reasons.DependentsExist {
		t.Fatalf("DROP TYPE after rename = %v, want DEPENDENTS_EXIST", dropErr)
	}
	objName, _ := de.Value(reasons.MetadataObjectName)
	if objName != "public.t_renamed.s" {
		t.Fatalf("DROP TYPE metadata.objectName = %q, want public.t_renamed.s", objName)
	}

	// Ensure finalizing completes cleanly without rewriting row bytes.
	jidTT, _ := ids.ParseJobID(resTT.JobID)
	jobTT := mustSingleDDLJob(t, coord, jidTT)
	tasks, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	if err != nil || len(tasks) != 1 {
		t.Fatalf("tasks = (%+v, %v), want 1", tasks, err)
	}
	sBefore, err := l.confirmedSnapshot(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	rowSpan := catalog.RowSpan(jobTT.Spec.TableID)
	var rawBefore [][]byte
	_ = sBefore.Scan(rowSpan.Start, rowSpan.End, func(k, v []byte) error {
		rawBefore = append(rawBefore, bytes.Clone(k), bytes.Clone(v))
		return nil
	})
	_ = sBefore.Close()
	var out ChunkOutcome
	reqsTT := captureValidationChunkCommits(t, l, func() {
		var cerr error
		out, cerr = coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasks[0], jobTT.Record.Owner, 1024, true)
		if cerr != nil {
			t.Fatal(cerr)
		}
	})
	assertOnlyJobProgressCommit(t, "SET DATA TYPE tenant type", reqsTT)
	adv, ok := out.(ChunkAdvanced)
	if !ok || !adv.Done || adv.ProcessedRows != 1 {
		t.Fatalf("chunk = %T (%+v), want Done ProcessedRows=1", out, out)
	}
	if _, err := coord.FinalizeDDLJob(t.Context(), jidTT, jobTT.Spec.TableID, adv.ProcessedRows); err != nil {
		t.Fatal(err)
	}
	sAfter, err := l.confirmedSnapshot(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	var rawAfter [][]byte
	_ = sAfter.Scan(rowSpan.Start, rowSpan.End, func(k, v []byte) error {
		rawAfter = append(rawAfter, bytes.Clone(k), bytes.Clone(v))
		return nil
	})
	_ = sAfter.Close()
	if len(rawBefore) != len(rawAfter) {
		t.Fatalf("row KV slice len %d -> %d", len(rawBefore), len(rawAfter))
	}
	for i := range rawBefore {
		if !bytes.Equal(rawBefore[i], rawAfter[i]) {
			t.Fatalf("row KV bytes changed at %d during zero-rewrite validation", i)
		}
	}
}

func TestOnlineValidationCheckFailuresRollbackAndDivisionByZero(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE TABLE ck_fail (id INT64, n INT64, PRIMARY KEY (id))"),
	)
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO ck_fail (id, n) VALUES (1, 0)"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	coord := NewJobCoordinator(l)

	// CHECK_VIOLATION fails the chunk and FailDDLJob removes the StageWriteOnly check.
	resV, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE ck_fail ADD CONSTRAINT ck_pos CHECK (n > 0)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidV, _ := ids.ParseJobID(resV.JobID)
	jobV := mustSingleDDLJob(t, coord, jidV)
	tasksV, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	if err != nil || len(tasksV) != 1 {
		t.Fatalf("tasksV = (%+v, %v), want 1", tasksV, err)
	}
	if _, ok := tasksV[0].Target.(ValidateCheckTarget); !ok {
		t.Fatalf("target = %T, want ValidateCheckTarget", tasksV[0].Target)
	}
	outV, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasksV[0], jobV.Record.Owner, 1024, false)
	if err != nil {
		t.Fatal(err)
	}
	failV, ok := outV.(ChunkFailed)
	if !ok || failV.Reason != reasons.CheckViolation {
		t.Fatalf("CHECK violation chunk = %T (%+v), want ChunkFailed CHECK_VIOLATION", outV, outV)
	}
	if _, err := coord.FailDDLJob(t.Context(), jidV, jobV.Spec.TableID, failV.Reason, failV.Message); err != nil {
		t.Fatal(err)
	}
	tblAfter := mustTable(t, l, "ck_fail")
	if len(tblAfter.PendingDDL) != 0 || len(tblAfter.Checks) != 0 {
		t.Fatalf("ck_fail after rollback = (pending=%d, checks=%d), want (0, 0)", len(tblAfter.PendingDDL), len(tblAfter.Checks))
	}

	// DIVISION_BY_ZERO fails the chunk with ChunkFailed{Reason: reasons.DivisionByZero}.
	resD, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE ck_fail ADD CONSTRAINT ck_div CHECK (10 / n > 0)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidD, _ := ids.ParseJobID(resD.JobID)
	jobD := mustSingleDDLJob(t, coord, jidD)
	tasksD, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	if err != nil || len(tasksD) != 1 {
		t.Fatalf("tasksD = (%+v, %v), want 1", tasksD, err)
	}
	outD, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasksD[0], jobD.Record.Owner, 1024, false)
	if err != nil {
		t.Fatal(err)
	}
	failD, ok := outD.(ChunkFailed)
	if !ok || failD.Reason != reasons.DivisionByZero {
		t.Fatalf("CHECK div-by-zero chunk = %T (%+v), want ChunkFailed DIVISION_BY_ZERO", outD, outD)
	}
	if _, err := coord.FailDDLJob(t.Context(), jidD, jobD.Spec.TableID, failD.Reason, failD.Message); err != nil {
		t.Fatal(err)
	}
}
