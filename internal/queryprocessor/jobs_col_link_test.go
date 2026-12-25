package queryprocessor

import (
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

func qpQueryInt64Pairs(t *testing.T, l *Processor, tn tenant.Key, sql string) [][2]int64 {
	t.Helper()
	var qr queryRows
	if err := l.Query(t.Context(), tn, sql, nil, &qr); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	out := make([][2]int64, len(qr.Rows))
	for i, r := range qr.Rows {
		out[i] = [2]int64{r[0].AsInt64(), r[1].AsInt64()}
	}
	return out
}

func qpRawRow(t *testing.T, l *Processor, tableName string, pk []types.Value) ([]byte, []byte, bool) {
	t.Helper()
	def := mustTable(t, l, tableName)
	ct := codec.Prepare(catalog.TableRef{Def: def, Name: "public." + tableName})
	key, err := ct.RowKey(pk)
	if err != nil {
		t.Fatal(err)
	}
	s, err := l.confirmedSnapshot(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	val, ok, err := s.Get(key)
	if err != nil {
		t.Fatal(err)
	}
	return key, val, ok
}

func TestOnlineAddColumnAllModesScopesAndPKOrder(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE TENANT TYPE tk AS STRING"),
		step("CREATE TABLE g_col (id INT64, x INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE t_ai (tn tk, id INT64, x INT64, PRIMARY KEY (id)) TENANT KEY (tn)"),
		step("CREATE TABLE sh_col (id INT64, k INT64, PRIMARY KEY (id), INDEX (k)) SHARED"),
	)
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO g_col (id, x) VALUES (1, 10), (2, 20), (5, 50), (10, 100)"),
		step("INSERT INTO sh_col (id, k) VALUES (1, 7), (2, 9)"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	ttID := mustTable(t, l, "t_ai").TenantType
	alpha, err := tenant.Parse(ttID, "alpha", "tenant")
	if err != nil {
		t.Fatal(err)
	}
	beta, err := tenant.Parse(ttID, "beta", "tenant")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.ExecuteTx(t.Context(), alpha, []Step{step("INSERT INTO t_ai (id, x) VALUES (20, 1), (3, 2)")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := l.ExecuteTx(t.Context(), beta, []Step{step("INSERT INTO t_ai (id, x) VALUES (9, 1), (1, 2)")}, nil, nil); err != nil {
		t.Fatal(err)
	}
	coord := NewJobCoordinator(l)

	// 1. Volatile DEFAULT uuidv7(): StageDeleteOnly omits field; StageWriteOnly INSERT populates,
	// UPDATE populates missing row 2 while preserving explicit NULL on row 5.
	resDef, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE g_col ADD COLUMN u Nullable(UUID) DEFAULT uuidv7()",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidDef, _ := ids.ParseJobID(resDef.JobID)
	jobDef := mustSingleDDLJob(t, coord, jidDef)
	uColID := mustTable(t, l, "g_col").MaxColumnID

	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO g_col (id, x) VALUES (3, 30)"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	_, raw3Del, ok := qpRawRow(t, l, "g_col", []types.Value{types.Int64Value(3)})
	if !ok {
		t.Fatal("row 3 missing")
	}
	fids3, err := codec.RowFieldIDs(jobDef.Spec.TableID, raw3Del)
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(fids3, uColID) {
		t.Fatalf("StageDeleteOnly INSERT wrote column ID %d: %v", uColID, fids3)
	}

	if _, err := coord.PromoteDDLJob(t.Context(), jidDef, jobDef.Spec.TableID, catalog.StageDeleteOnly); err != nil {
		t.Fatal(err)
	}
	// Seed explicit NULL (header == 0) in row 5 during StageWriteOnly, preserving its RowID.
	defWO := mustTable(t, l, "g_col")
	ctWO := codec.Prepare(catalog.TableRef{Def: defWO, Name: "public.g_col"})
	k5Old, raw5Old, found5 := qpRawRow(t, l, "g_col", []types.Value{types.Int64Value(5)})
	if !found5 {
		t.Fatal("row 5 missing before explicit NULL seed")
	}
	_, row5ID, err := ctWO.DecodeRowWithID(k5Old, raw5Old)
	if err != nil {
		t.Fatal(err)
	}
	r5, err := codec.Encode(ctWO, []types.Value{types.Int64Value(5), types.Int64Value(50), types.Null()})
	if err != nil {
		t.Fatal(err)
	}
	qpCommitRaw(t, l, commitrequest.Request{
		Snapshot:  currentCommittedLSN(t, l),
		Writes:    []commitrequest.Range{commitrequest.Point(r5.Key())},
		Mutations: []logentry.Mutation{logentry.TablePut{Key: r5.Key(), Value: codec.PrependRowID(r5.Value(), row5ID)}},
	})
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO g_col (id, x) VALUES (4, 40)"),
		step("UPDATE g_col SET x = 21 WHERE id = 2"),
		step("UPDATE g_col SET x = 51 WHERE id = 5"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	// Row 4 (INSERT) and row 2 (UPDATE on missing) must now have non-NULL u; row 5 must stay explicit NULL.
	for _, id := range []int64{2, 4, 5} {
		k, raw, found := qpRawRow(t, l, "g_col", []types.Value{types.Int64Value(id)})
		if !found {
			t.Fatalf("row %d missing", id)
		}
		vals, _, missing, derr := ctWO.DecodeRowWithMissing(k, raw)
		if derr != nil {
			t.Fatal(derr)
		}
		if slices.Contains(missing, uColID) {
			t.Errorf("row %d missing u after StageWriteOnly write", id)
		}
		if id == 5 && !vals[2].IsNull() {
			t.Errorf("row 5 explicit NULL overwritten: %v", vals[2])
		}
		if id != 5 && vals[2].IsNull() {
			t.Errorf("row %d u stayed NULL, want uuidv7()", id)
		}
	}
	tasksDef, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	if err != nil || len(tasksDef) != 1 {
		t.Fatalf("tasksDef = (%d, %v), want 1", len(tasksDef), err)
	}
	outDef, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasksDef[0], jobDef.Record.Owner, 1024, false)
	if err != nil {
		t.Fatal(err)
	}
	advDef, ok := outDef.(ChunkAdvanced)
	if !ok || !advDef.Done {
		t.Fatalf("outDef = %#v, want Done ChunkAdvanced", outDef)
	}
	if _, err := coord.FinalizeDDLJob(t.Context(), jidDef, jobDef.Spec.TableID, advDef.ProcessedRows); err != nil {
		t.Fatal(err)
	}
	// Verify row 5 kept its explicit NULL even after backfill + finalize.
	var qrNull queryRows
	if err := l.Query(t.Context(), tenant.Key{}, "SELECT id, u IS NULL FROM g_col WHERE id IN (1, 2, 3, 4, 5, 10) ORDER BY id", nil, &qrNull); err != nil {
		t.Fatal(err)
	}
	for _, r := range qrNull.Rows {
		id := r[0].AsInt64()
		isNull := r[1].AsBool()
		wantNull := id == 5
		if isNull != wantNull {
			t.Errorf("id=%d u IS NULL = %v, want %v", id, isNull, wantNull)
		}
	}

	// 2. AUTO_INCREMENT strict ascending PK order even after foreground UPDATE touches higher PK
	// and with useAlone=true (Alone.TakeNumber) on a 1-row chunk.
	resAI, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE g_col ADD COLUMN seq INT64 AUTO_INCREMENT",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidAI, _ := ids.ParseJobID(resAI.JobID)
	jobAI := mustSingleDDLJob(t, coord, jidAI)
	seqColID := mustTable(t, l, "g_col").MaxColumnID
	if _, err := coord.PromoteDDLJob(t.Context(), jidAI, jobAI.Spec.TableID, catalog.StageDeleteOnly); err != nil {
		t.Fatal(err)
	}
	// Foreground UPDATE on row 5 must keep seq missing so PK-order backfill assigns it in order.
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("UPDATE g_col SET x = 55 WHERE id = 5"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	_, raw5, _ := qpRawRow(t, l, "g_col", []types.Value{types.Int64Value(5)})
	fids5, err := codec.RowFieldIDs(jobAI.Spec.TableID, raw5)
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(fids5, seqColID) {
		t.Fatalf("StageWriteOnly UPDATE populated AUTO_INCREMENT column %d on row 5: %v", seqColID, fids5)
	}
	// Execute chunks with maxRows=1 and useAlone=true to exercise Alone.TakeNumber.
	for stepNum := 0; stepNum < 10; stepNum++ {
		tasksAI, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
		if err != nil || len(tasksAI) != 1 {
			t.Fatalf("tasksAI = (%d, %v), want 1", len(tasksAI), err)
		}
		outAI, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasksAI[0], jobAI.Record.Owner, 1, stepNum == 3)
		if err != nil {
			t.Fatal(err)
		}
		advAI, ok := outAI.(ChunkAdvanced)
		if !ok {
			t.Fatalf("outAI = %#v, want ChunkAdvanced", outAI)
		}
		if advAI.Done {
			if _, err := coord.FinalizeDDLJob(t.Context(), jidAI, jobAI.Spec.TableID, advAI.ProcessedRows); err != nil {
				t.Fatal(err)
			}
			break
		}
	}
	wantSeq := [][2]int64{{1, 1}, {2, 2}, {3, 3}, {4, 4}, {5, 5}, {10, 6}}
	if got := qpQueryInt64Pairs(t, l, tenant.Key{}, "SELECT id, seq FROM g_col ORDER BY id"); !slices.Equal(got, wantSeq) {
		t.Fatalf("g_col (id, seq) = %v, want %v", got, wantSeq)
	}

	// 3. TENANT KEY AUTO_INCREMENT numbers independently per (tenant, PK).
	resTAI, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE t_ai ADD COLUMN seq INT64 AUTO_INCREMENT",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidTAI, _ := ids.ParseJobID(resTAI.JobID)
	jobTAI := mustSingleDDLJob(t, coord, jidTAI)
	if _, err := coord.PromoteDDLJob(t.Context(), jidTAI, jobTAI.Spec.TableID, catalog.StageDeleteOnly); err != nil {
		t.Fatal(err)
	}
	tAIDef := mustTable(t, l, "t_ai")
	hdrTAI, ok := tAIDef.PendingHeader(jidTAI)
	if !ok {
		t.Fatalf("t_ai missing PendingHeader for %s", jidTAI)
	}
	taskTAI := PendingDDLTask{
		TableID:      jobTAI.Spec.TableID,
		TenantTypeID: ttID,
		JobID:        jidTAI,
		Target:       BackfillColumnTarget{ColumnID: tAIDef.MaxColumnID},
		Expected:     hdrTAI,
	}
	outTAI, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, taskTAI, jobTAI.Record.Owner, 1024, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coord.FinalizeDDLJob(t.Context(), jidTAI, jobTAI.Spec.TableID, outTAI.(ChunkAdvanced).ProcessedRows); err != nil {
		t.Fatal(err)
	}
	if got := qpQueryInt64Pairs(t, l, alpha, "SELECT id, seq FROM t_ai ORDER BY id"); !slices.Equal(got, [][2]int64{{3, 1}, {20, 2}}) {
		t.Fatalf("alpha (id, seq) = %v, want [{3 1} {20 2}]", got)
	}
	if got := qpQueryInt64Pairs(t, l, beta, "SELECT id, seq FROM t_ai ORDER BY id"); !slices.Equal(got, [][2]int64{{1, 1}, {9, 2}}) {
		t.Fatalf("beta (id, seq) = %v, want [{1 1} {9 2}]", got)
	}

	// 4. SHARED table with index (HasRowIDs == true): GENERATED preserves RowID and emits SharedDataDelta.
	resSh, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE sh_col ADD COLUMN g INT64 AS (k * 3) STORED",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidSh, _ := ids.ParseJobID(resSh.JobID)
	jobSh := mustSingleDDLJob(t, coord, jidSh)
	if _, err := coord.PromoteDDLJob(t.Context(), jidSh, jobSh.Spec.TableID, catalog.StageDeleteOnly); err != nil {
		t.Fatal(err)
	}
	tasksSh, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	if err != nil || len(tasksSh) != 1 {
		t.Fatalf("tasksSh = (%d, %v), want 1", len(tasksSh), err)
	}
	var outSh ChunkOutcome
	reqsSh := captureValidationChunkCommits(t, l, func() {
		outSh, err = coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasksSh[0], jobSh.Record.Owner, 1024, false)
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(reqsSh) != 1 || reqsSh[0].SharedDataDelta <= 0 {
		t.Fatalf("SHARED backfill commits = %+v, want positive SharedDataDelta", reqsSh)
	}
	if _, err := coord.FinalizeDDLJob(t.Context(), jidSh, jobSh.Spec.TableID, outSh.(ChunkAdvanced).ProcessedRows); err != nil {
		t.Fatal(err)
	}
	if got := qpQueryInt64Pairs(t, l, tenant.Key{}, "SELECT id, g FROM sh_col ORDER BY id"); !slices.Equal(got, [][2]int64{{1, 21}, {2, 27}}) {
		t.Fatalf("sh_col (id, g) = %v, want [{1 21} {2 27}]", got)
	}
}

func TestOnlineAddColumnErrorsAndKillMaxColumnIDSafety(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE TABLE err_t (id INT64, x INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE big_t (id INT64, pad STRING, PRIMARY KEY (id))"),
		step("CREATE TABLE kill_t (id INT64, x INT64, PRIMARY KEY (id))"),
	)
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO err_t (id, x) VALUES (1, 2), (2, 0)"),
		step("INSERT INTO kill_t (id, x) VALUES (1, 1), (2, 2), (3, 3)"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	// Seed a row at exact 32 MiB encoded value size so adding any column triggers SIZE_LIMIT_EXCEEDED limit="row".
	const rowMaxBytes = 32 << 20
	bigDef := mustTable(t, l, "big_t")
	bigCT := codec.Prepare(catalog.TableRef{Def: bigDef, Name: "public.big_t"})
	emptyRow, err := codec.Encode(bigCT, []types.Value{types.Int64Value(1), types.StringValue("")})
	if err != nil {
		t.Fatal(err)
	}
	padLen := rowMaxBytes - len(emptyRow.Value()) - 3
	maxRow, err := codec.Encode(bigCT, []types.Value{types.Int64Value(1), types.StringValue(strings.Repeat("a", padLen))})
	if err != nil || len(maxRow.Value()) != rowMaxBytes {
		t.Fatalf("maxRow = (len=%d, err=%v), want %d", len(maxRow.Value()), err, rowMaxBytes)
	}
	qpCommitRaw(t, l, commitrequest.Request{
		Snapshot:  currentCommittedLSN(t, l),
		Writes:    []commitrequest.Range{commitrequest.Point(maxRow.Key())},
		Mutations: []logentry.Mutation{logentry.TablePut{Key: maxRow.Key(), Value: maxRow.Value()}},
	})
	coord := NewJobCoordinator(l)

	// 1. GENERATED eval error fails foreground UPDATE in StageWriteOnly and fails backfill with DIVISION_BY_ZERO.
	resDiv, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE err_t ADD COLUMN inv INT64 AS (10 / x) STORED",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidDiv, _ := ids.ParseJobID(resDiv.JobID)
	jobDiv := mustSingleDDLJob(t, coord, jidDiv)
	if _, err := coord.PromoteDDLJob(t.Context(), jidDiv, jobDiv.Spec.TableID, catalog.StageDeleteOnly); err != nil {
		t.Fatal(err)
	}
	_, err = l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("UPDATE err_t SET x = 0 WHERE id = 2"),
	}, nil, nil)
	wantReason(t, "foreground UPDATE hitting StageWriteOnly generated DIVISION_BY_ZERO", err, reasons.DivisionByZero)
	tasksDiv, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	if err != nil || len(tasksDiv) != 1 {
		t.Fatalf("tasksDiv = (%d, %v), want 1", len(tasksDiv), err)
	}
	outDiv, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasksDiv[0], jobDiv.Record.Owner, 1024, false)
	if err != nil {
		t.Fatal(err)
	}
	cfDiv, ok := outDiv.(ChunkFailed)
	if !ok || cfDiv.Reason != reasons.DivisionByZero {
		t.Fatalf("outDiv = %#v, want ChunkFailed(DIVISION_BY_ZERO)", outDiv)
	}
	if _, err := coord.FailDDLJob(t.Context(), jidDiv, jobDiv.Spec.TableID, cfDiv.Reason, cfDiv.Message); err != nil {
		t.Fatal(err)
	}

	// 2. SIZE_LIMIT_EXCEEDED on >32 MiB row during backfill.
	resBig, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE big_t ADD COLUMN extra INT64 AS (id) STORED",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidBig, _ := ids.ParseJobID(resBig.JobID)
	jobBig := mustSingleDDLJob(t, coord, jidBig)
	if _, err := coord.PromoteDDLJob(t.Context(), jidBig, jobBig.Spec.TableID, catalog.StageDeleteOnly); err != nil {
		t.Fatal(err)
	}
	tasksBig, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	if err != nil || len(tasksBig) != 1 {
		t.Fatalf("tasksBig = (%d, %v), want 1", len(tasksBig), err)
	}
	outBig, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasksBig[0], jobBig.Record.Owner, 1024, false)
	if err != nil {
		t.Fatal(err)
	}
	cfBig, ok := outBig.(ChunkFailed)
	if !ok || cfBig.Reason != reasons.SizeLimitExceeded || !strings.Contains(cfBig.Message, "bytes") {
		t.Fatalf("outBig = %#v, want ChunkFailed(SIZE_LIMIT_EXCEEDED)", outBig)
	}
	if _, err := coord.FailDDLJob(t.Context(), jidBig, jobBig.Spec.TableID, cfBig.Reason, cfBig.Message); err != nil {
		t.Fatal(err)
	}

	// 3. Partial backfill -> KILL -> read/update -> ADD COLUMN never exposes residual values.
	resK1, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE kill_t ADD COLUMN v INT64 AS (x * 100) STORED",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidK1, _ := ids.ParseJobID(resK1.JobID)
	jobK1 := mustSingleDDLJob(t, coord, jidK1)
	colID1 := mustTable(t, l, "kill_t").MaxColumnID
	if _, err := coord.PromoteDDLJob(t.Context(), jidK1, jobK1.Spec.TableID, catalog.StageDeleteOnly); err != nil {
		t.Fatal(err)
	}
	tasksK1, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	if err != nil || len(tasksK1) != 1 {
		t.Fatalf("tasksK1 = (%d, %v), want 1", len(tasksK1), err)
	}
	// Backfill only row 1.
	if _, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasksK1[0], jobK1.Record.Owner, 1, false); err != nil {
		t.Fatal(err)
	}
	if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+jidK1.String()+"'", nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatal(err)
	}
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("UPDATE kill_t SET x = 10 WHERE id = 1"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	resK2, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE kill_t ADD COLUMN w INT64 AS (x * 200) STORED",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidK2, _ := ids.ParseJobID(resK2.JobID)
	jobK2 := mustSingleDDLJob(t, coord, jidK2)
	colID2 := mustTable(t, l, "kill_t").MaxColumnID
	if colID2 <= colID1 {
		t.Fatalf("re-ADD COLUMN reused column ID %d <= killed %d", colID2, colID1)
	}
	if _, err := coord.PromoteDDLJob(t.Context(), jidK2, jobK2.Spec.TableID, catalog.StageDeleteOnly); err != nil {
		t.Fatal(err)
	}
	tasksK2, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	if err != nil || len(tasksK2) != 1 {
		t.Fatalf("tasksK2 = (%d, %v), want 1", len(tasksK2), err)
	}
	outK2, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasksK2[0], jobK2.Record.Owner, 1024, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coord.FinalizeDDLJob(t.Context(), jidK2, jobK2.Spec.TableID, outK2.(ChunkAdvanced).ProcessedRows); err != nil {
		t.Fatal(err)
	}
	wantK2 := [][2]int64{{1, 2000}, {2, 400}, {3, 600}}
	if got := qpQueryInt64Pairs(t, l, tenant.Key{}, "SELECT id, w FROM kill_t ORDER BY id"); !slices.Equal(got, wantK2) {
		t.Fatalf("kill_t (id, w) = %v, want %v (residual colID %d value must never leak)", got, wantK2, colID1)
	}
}

func TestOnlineAddLinkEnforcedLifecycleIntegrityAndCrossSchemaPriv(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE SCHEMA s_parent"),
		step("CREATE SCHEMA s_child"),
		step("CREATE TABLE s_parent.parents (id INT64, code STRING, PRIMARY KEY (id), UNIQUE (code))"),
		step("CREATE TABLE s_parent.shared_p (id INT64, PRIMARY KEY (id)) SHARED"),
		step("CREATE TABLE s_child.children (id INT64, pid Nullable(INT64), pcode Nullable(STRING), spid Nullable(INT64), PRIMARY KEY (id), INDEX (pid), INDEX (pcode), INDEX (spid))"),
		step("CREATE TABLE s_child.self_t (id INT64, p Nullable(INT64), PRIMARY KEY (id), INDEX (p))"),
		step("CREATE ROLE mgr"),
		step("GRANT ALTER ON SCHEMA s_parent TO mgr"),
		step("GRANT ALTER ON SCHEMA s_child TO mgr"),
	)
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO s_parent.parents (id, code) VALUES (1, 'a'), (2, 'b')"),
		step("INSERT INTO s_parent.shared_p (id) VALUES (10)"),
		step("INSERT INTO s_child.children (id, pid, pcode, spid) VALUES (1, 1, 'a', 10), (2, NULL, NULL, NULL)"),
		step("INSERT INTO s_child.self_t (id, p) VALUES (1, NULL), (2, 1)"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	_, lp := mintNamedToken(t, l, "mgr", "tok_mgr", 42)
	jobCap, err := auth.AuthorizeJob(lp, tenant.Key{})
	if err != nil {
		t.Fatal(err)
	}
	coord := NewJobCoordinator(l)

	// 1. Cross-schema ADD LINK ... ENFORCED targeting UNIQUE(code): StageWriteOnly staged on parent too.
	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE s_child.children ADD LINK uq_p (pcode) TO s_parent.parents (code) ENFORCED",
		Cap: jobCap,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jid, _ := ids.ParseJobID(res.JobID)
	job := mustSingleDDLJob(t, coord, jid)
	if len(mustTable(t, l, "parents").IncomingTableLinks) != 1 {
		t.Fatalf("expected StageWriteOnly IncomingTableLink on s_parent.parents")
	}
	// StageWriteOnly outgoing/incoming enforcement & link visibility.
	_, err = l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO s_child.children (id, pid, pcode, spid) VALUES (9, 1, 'missing', 10)"),
	}, nil, nil)
	wantReason(t, "StageWriteOnly outgoing REFERENCE_VIOLATION", err, reasons.ReferenceViolation)
	_, err = l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("DELETE FROM s_parent.parents WHERE id = 1"),
	}, nil, nil)
	wantReason(t, "StageWriteOnly incoming DEPENDENTS_EXIST on DELETE", err, reasons.DependentsExist)
	_, err = l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("UPDATE s_parent.parents SET code = 'z' WHERE id = 1"),
	}, nil, nil)
	wantReason(t, "StageWriteOnly incoming DEPENDENTS_EXIST on UPDATE", err, reasons.DependentsExist)
	_, err = l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("TRUNCATE TABLE s_parent.parents"),
	}, nil, nil)
	wantReason(t, "StageWriteOnly incoming DEPENDENTS_EXIST on TRUNCATE", err, reasons.DependentsExist)
	_, _, err = l.ExecuteCatalogTx(t.Context(), []Step{step("DROP TABLE s_parent.parents")}, nil, nil)
	wantReason(t, "StageWriteOnly incoming DEPENDENTS_EXIST on DROP", err, reasons.DependentsExist)
	_, _, err = l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE s_parent.parents REBUILD CONSTRAINT " + mustTable(t, l, "parents").Uniques[0].Name,
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	wantReason(t, "parent REBUILD CONSTRAINT blocked during StageWriteOnly incoming link", err, reasons.JobInProgress)
	err = l.Query(t.Context(), tenant.Key{}, "SELECT uq_p.id FROM s_child.children", nil, discardRows{})
	wantReason(t, "StageWriteOnly link hidden from SELECT", err, reasons.ObjectNotFound)

	// Revoking ALTER on target schema mid-job causes CheckDDLJobPrivilege to return false.
	batch(t, l, step("REVOKE ALTER ON SCHEMA s_parent FROM mgr"))
	allowed, err := coord.CheckDDLJobPrivilege(t.Context(), jid, job.Spec, job.Record.Owner)
	if err != nil || allowed {
		t.Fatalf("CheckDDLJobPrivilege after target schema revoke = (%v, %v), want (false, nil)", allowed, err)
	}
	batch(t, l, step("GRANT ALTER ON SCHEMA s_parent TO mgr"))

	// Zero-rewrite validation chunk commits only JobProgress (0x27).
	tasks, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	if err != nil || len(tasks) != 1 {
		t.Fatalf("tasks = (%d, %v), want 1", len(tasks), err)
	}
	var out ChunkOutcome
	reqs := captureValidationChunkCommits(t, l, func() {
		out, err = coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasks[0], job.Record.Owner, 1024, false)
	})
	if err != nil {
		t.Fatal(err)
	}
	assertOnlyJobProgressCommit(t, "ADD LINK UNIQUE validation", reqs)
	adv := out.(ChunkAdvanced)
	if !adv.Done {
		t.Fatalf("adv = %+v, want Done", adv)
	}
	if _, err := coord.FinalizeDDLJob(t.Context(), jid, job.Spec.TableID, adv.ProcessedRows); err != nil {
		t.Fatal(err)
	}
	if got := qpQueryInt64Pairs(t, l, tenant.Key{}, "SELECT id, uq_p.id FROM s_child.children WHERE id = 1"); !slices.Equal(got, [][2]int64{{1, 1}}) {
		t.Fatalf("link query after finalize = %v, want [{1 1}]", got)
	}
	if mustTable(t, l, "parents").IncomingTableLinks[0].Stage != catalog.StagePublic {
		t.Fatalf("parent IncomingTableLink stage = %v, want StagePublic", mustTable(t, l, "parents").IncomingTableLinks[0].Stage)
	}

	// 2. Self-link and GLOBAL -> SHARED link validate with zero rewrites and finalize cleanly.
	for _, sql := range []string{
		"START JOB ALTER TABLE s_child.self_t ADD LINK sl (p) TO s_child.self_t ENFORCED",
		"START JOB ALTER TABLE s_child.children ADD LINK sh_l (spid) TO s_parent.shared_p ENFORCED",
	} {
		r, _, err := l.StartJob(t.Context(), StartJobRequest{SQL: sql, Cap: internalcap.MintLoopbackJob()}, nil)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		j, _ := ids.ParseJobID(r.JobID)
		jb := mustSingleDDLJob(t, coord, j)
		ts, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
		if err != nil || len(ts) != 1 {
			t.Fatalf("%s tasks = (%d, %v), want 1", sql, len(ts), err)
		}
		var o ChunkOutcome
		cr := captureValidationChunkCommits(t, l, func() {
			o, err = coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, ts[0], jb.Record.Owner, 1024, false)
		})
		if err != nil {
			t.Fatalf("%s chunk: %v", sql, err)
		}
		assertOnlyJobProgressCommit(t, sql, cr)
		if _, err := coord.FinalizeDDLJob(t.Context(), j, jb.Spec.TableID, o.(ChunkAdvanced).ProcessedRows); err != nil {
			t.Fatalf("%s finalize: %v", sql, err)
		}
	}

	// 3. Orphan row fails validation with REFERENCE_VIOLATION and AbortOnlineDDL cleans both sides.
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO s_child.children (id, pid, pcode, spid) VALUES (5, 999, NULL, NULL)"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	resBad, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE s_child.children ADD LINK pk_bad (pid) TO s_parent.parents ENFORCED",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidBad, _ := ids.ParseJobID(resBad.JobID)
	jobBad := mustSingleDDLJob(t, coord, jidBad)
	tsBad, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	if err != nil || len(tsBad) != 1 {
		t.Fatalf("tsBad = (%d, %v), want 1", len(tsBad), err)
	}
	outBad, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tsBad[0], jobBad.Record.Owner, 1024, false)
	if err != nil {
		t.Fatal(err)
	}
	cfBad, ok := outBad.(ChunkFailed)
	if !ok || cfBad.Reason != reasons.ReferenceViolation {
		t.Fatalf("outBad = %#v, want ChunkFailed(REFERENCE_VIOLATION)", outBad)
	}
	if _, err := coord.FailDDLJob(t.Context(), jidBad, jobBad.Spec.TableID, cfBad.Reason, cfBad.Message); err != nil {
		t.Fatal(err)
	}
	if got := len(mustTable(t, l, "parents").IncomingTableLinks); got != 1 {
		t.Fatalf("parent IncomingTableLinks after rollback = %d, want 1 (only finalized uq_p)", got)
	}
	if got := len(mustTable(t, l, "children").Links); got != 2 {
		t.Fatalf("child Links after rollback = %d, want 2 (only finalized uq_p, sh_l)", got)
	}
}
