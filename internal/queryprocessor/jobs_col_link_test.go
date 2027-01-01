package queryprocessor

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/fencetoken"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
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
	st5, err := ctWO.DecodeStored(k5Old, raw5Old)
	if err != nil {
		t.Fatal(err)
	}
	row5ID := st5.RowID()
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
		st, derr := ctWO.DecodeStored(k, raw)
		if derr != nil {
			t.Fatal(derr)
		}
		kvRow, derr := st.Row(nil, codec.Every())
		if derr != nil {
			t.Fatal(derr)
		}
		vals, missing := kvRow.Values(), kvRow.Missing()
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
	// Finalized backfilled column clears HasOriginDefault; immediate ADD COLUMN keeps it.
	if pos, ok := mustTable(t, l, "g_col").ColumnIndex(uColID); !ok || mustTable(t, l, "g_col").Columns[pos].HasOriginDefault {
		t.Fatalf("finalized backfilled column u HasOriginDefault = true, want false")
	}
	batch(t, l, step("ALTER TABLE g_col ADD COLUMN imm_d INT64 DEFAULT 42"))
	if pos, ok := mustTable(t, l, "g_col").ColumnIndexByName("imm_d"); !ok || !mustTable(t, l, "g_col").Columns[pos].HasOriginDefault {
		t.Fatalf("immediate ADD COLUMN imm_d HasOriginDefault = false, want true")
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
		var outAI ChunkOutcome
		reqsAI := captureValidationChunkCommits(t, l, func() {
			outAI, err = coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasksAI[0], jobAI.Record.Owner, 1, stepNum == 3)
		})
		if err != nil {
			t.Fatal(err)
		}
		advAI, ok := outAI.(ChunkAdvanced)
		if !ok {
			t.Fatalf("outAI = %#v, want ChunkAdvanced", outAI)
		}
		if !advAI.Done && (len(reqsAI) != 1 || len(reqsAI[0].Marks) == 0) {
			t.Fatalf("AUTO_INCREMENT backfill step %d commits = %+v, want non-empty Marks", stepNum, reqsAI)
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
	var processedTAI uint64
	for {
		outTAI, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, taskTAI, jobTAI.Record.Owner, 1024, false)
		if err != nil {
			t.Fatal(err)
		}
		advTAI := outTAI.(ChunkAdvanced)
		processedTAI = advTAI.ProcessedRows
		if advTAI.Done {
			break
		}
	}
	if _, err := coord.FinalizeDDLJob(t.Context(), jidTAI, jobTAI.Spec.TableID, processedTAI); err != nil {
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
	if err != nil || rowvalue.CountedValueSize(maxRow.Value()) != rowMaxBytes {
		t.Fatalf("maxRow = (counted=%d, err=%v), want %d", rowvalue.CountedValueSize(maxRow.Value()), err, rowMaxBytes)
	}
	writes := []commitrequest.Range{commitrequest.Point(maxRow.Key())}
	muts := []logentry.Mutation{logentry.TablePut{Key: maxRow.Key(), Value: maxRow.Value()}}
	for _, cell := range maxRow.Cells() {
		ck, cerr := rowvalue.CellKey(maxRow.Key(), uint32(cell.ColumnID))
		if cerr != nil {
			t.Fatal(cerr)
		}
		writes = append(writes, commitrequest.Point(ck))
		muts = append(muts, logentry.TablePut{Key: ck, Value: cell.Payload})
	}
	qpCommitRaw(t, l, commitrequest.Request{
		Snapshot:  currentCommittedLSN(t, l),
		Writes:    writes,
		Mutations: muts,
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

func TestOnlineAddColumnNominalTypesTypeUsersAndBuildAgain(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE TYPE uid AS UUID"),
		step("CREATE TYPE gen_uid AS UUID"),
		step("CREATE TYPE seq_id AS INT64"),
		step("CREATE TYPE arr_uid AS UUID"),
		step("CREATE TYPE kill_uid AS UUID"),
		step("CREATE TYPE fail_uid AS UUID"),
		step("CREATE TYPE ba_uid AS UUID"),
		step("CREATE TABLE nt_t (id INT64, x INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE nt_kill (id INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE nt_fail (id INT64, x INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE ba_t (id INT64, x INT64, PRIMARY KEY (id))"),
	)
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO nt_t (id, x) VALUES (1, 10), (2, 20)"),
		step("INSERT INTO nt_kill (id) VALUES (1)"),
		step("INSERT INTO nt_fail (id, x) VALUES (1, 0)"),
		step("INSERT INTO ba_t (id, x) VALUES (1, 10)"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	coord := NewJobCoordinator(l)

	runColJob := func(tblName, sql, typeName string) {
		t.Helper()
		res, _, err := l.StartJob(t.Context(), StartJobRequest{SQL: sql, Cap: internalcap.MintLoopbackJob()}, nil)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		jid, _ := ids.ParseJobID(res.JobID)
		job := mustSingleDDLJob(t, coord, jid)
		// Mid-job DROP TYPE must fail DEPENDENTS_EXIST (StageDeleteOnly).
		_, _, err = l.ExecuteCatalogTx(t.Context(), []Step{step("DROP TYPE " + typeName)}, nil, nil)
		wantReason(t, "mid-job DELETE_ONLY DROP TYPE "+typeName, err, reasons.DependentsExist)
		if _, err := coord.PromoteDDLJob(t.Context(), jid, job.Spec.TableID, catalog.StageDeleteOnly); err != nil {
			t.Fatal(err)
		}
		_, _, err = l.ExecuteCatalogTx(t.Context(), []Step{step("DROP TYPE " + typeName)}, nil, nil)
		wantReason(t, "mid-job WRITE_ONLY DROP TYPE "+typeName, err, reasons.DependentsExist)
		tasks, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
		if err != nil || len(tasks) != 1 {
			t.Fatalf("%s tasks = (%d, %v), want 1", tblName, len(tasks), err)
		}
		out, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasks[0], job.Record.Owner, 1024, false)
		if err != nil {
			t.Fatal(err)
		}
		adv, ok := out.(ChunkAdvanced)
		if !ok || !adv.Done {
			t.Fatalf("%s chunk = %#v, want Done ChunkAdvanced", tblName, out)
		}
		if _, err := coord.FinalizeDDLJob(t.Context(), jid, job.Spec.TableID, adv.ProcessedRows); err != nil {
			t.Fatal(err)
		}
		// Post-finalize DROP TYPE must still fail DEPENDENTS_EXIST.
		_, _, err = l.ExecuteCatalogTx(t.Context(), []Step{step("DROP TYPE " + typeName)}, nil, nil)
		wantReason(t, "post-finalize DROP TYPE "+typeName, err, reasons.DependentsExist)
	}

	// F2 (backfill) + F3 (mid-job and post-finalize DEPENDENTS_EXIST) across default, generated, AUTO_INCREMENT, and container types.
	runColJob("nt_t", "START JOB ALTER TABLE nt_t ADD COLUMN u uid DEFAULT CAST(uuidv7() AS uid)", "uid")
	var qrU queryRows
	if err := l.Query(t.Context(), tenant.Key{}, "SELECT count(*) FROM nt_t WHERE u IS NOT NULL", nil, &qrU); err != nil || qrU.Rows[0][0].AsInt64() != 2 {
		t.Fatalf("nt_t non-NULL uid count = (%+v, %v), want 2", qrU.Rows, err)
	}
	runColJob("nt_t", "START JOB ALTER TABLE nt_t ADD COLUMN gu gen_uid AS (CAST(CAST(u AS UUID) AS gen_uid)) STORED", "gen_uid")
	runColJob("nt_t", "START JOB ALTER TABLE nt_t ADD COLUMN seq seq_id AUTO_INCREMENT", "seq_id")
	runColJob("nt_t", "START JOB ALTER TABLE nt_t ADD COLUMN au Array(arr_uid) AS (ARRAY[CAST(CAST(u AS UUID) AS arr_uid)]) STORED", "arr_uid")

	// F3: KILL JOB releases pending TypeUser so DROP TYPE succeeds.
	resKill, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE nt_kill ADD COLUMN ku Nullable(kill_uid) DEFAULT CAST(uuidv7() AS kill_uid)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = l.ExecuteCatalogTx(t.Context(), []Step{step("DROP TYPE kill_uid")}, nil, nil)
	wantReason(t, "mid-job DROP TYPE kill_uid", err, reasons.DependentsExist)
	if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+resKill.JobID+"'", nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatal(err)
	}
	batch(t, l, step("DROP TYPE kill_uid"))

	// F3: FailDDLJob / AbortOnline releases pending TypeUser so DROP TYPE succeeds.
	resFail, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE nt_fail ADD COLUMN fu fail_uid DEFAULT CAST(uuidv7() AS fail_uid)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidFail, _ := ids.ParseJobID(resFail.JobID)
	jobFail := mustSingleDDLJob(t, coord, jidFail)
	_, _, err = l.ExecuteCatalogTx(t.Context(), []Step{step("DROP TYPE fail_uid")}, nil, nil)
	wantReason(t, "mid-job DROP TYPE fail_uid", err, reasons.DependentsExist)
	if _, err := coord.FailDDLJob(t.Context(), jidFail, jobFail.Spec.TableID, reasons.InvalidRequest, "abort"); err != nil {
		t.Fatal(err)
	}
	batch(t, l, step("DROP TYPE fail_uid"))

	// F2 (BuildAgain) + F9c (Processor.buildAgain firing Generated and AllocAuto with counter persistence).
	stageInsertReq := func(pk, x int64) (*txn.Tx, commitrequest.Request) {
		t.Helper()
		def := mustTable(t, l, "ba_t")
		ct := codec.Prepare(catalog.TableRef{Def: def, Name: "public.ba_t", NameIdent: qpIdent("public", "ba_t")})
		tx, closeTx := qpOpenTx(t, l)
		vals := make([]types.Value, len(def.Columns))
		vals[0], vals[1] = types.Int64Value(pk), types.Int64Value(x)
		// Populate already-public columns added by previous subcases so the row encodes under old def.
		for i := 2; i < len(def.Columns); i++ {
			c := def.Columns[i]
			switch {
			case c.Generated != nil:
				vals[i] = types.Int64Value(x * 10)
			case c.AutoIncrement:
				vals[i] = types.Int64Value(100 + pk)
			}
		}
		row := qpMustRow(t, ct, vals...)
		stmt, _ := tx.BeginStatement(0)
		if err := rowwrite.Apply(tx, stmt, &ct, "INSERT", rowwrite.Change{New: qpCheckedOf(t, ct, row)}); err != nil {
			closeTx()
			t.Fatal(err)
		}
		req, _, err := tx.Request()
		if err != nil {
			closeTx()
			t.Fatal(err)
		}
		closeTx()
		return tx, req
	}

	// Subcase 1: Generated callback in buildAgain.
	txGen, reqGen := stageInsertReq(2, 10)
	resGen, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE ba_t ADD COLUMN g INT64 AS (x * 10) STORED",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidGen, _ := ids.ParseJobID(resGen.JobID)
	prGen, err := coord.PromoteDDLJob(t.Context(), jidGen, mustTable(t, l, "ba_t").ID, catalog.StageDeleteOnly)
	if err != nil {
		t.Fatal(err)
	}
	rebuiltGen, err := l.buildAgain(t.Context(), txGen, reqGen, prGen.CatalogVersion)
	if err != nil {
		t.Fatalf("buildAgain Generated: %v", err)
	}
	ansGen, err := l.adj.Commit(t.Context(), rebuiltGen)
	if err != nil || ansGen.Kind != commitrequest.Committed {
		t.Fatalf("commit rebuiltGen = (%+v, %v), want Committed", ansGen, err)
	}
	l.adj.Release(ansGen.Ticket)
	if err := l.applied(t.Context(), ansGen.Ticket); err != nil {
		t.Fatal(err)
	}
	defGen := mustTable(t, l, "ba_t")
	ctGen := codec.Prepare(catalog.TableRef{Def: defGen, Name: "public.ba_t"})
	k2, raw2, found2 := qpRawRow(t, l, "ba_t", []types.Value{types.Int64Value(2)})
	if !found2 {
		t.Fatal("row 2 missing after buildAgain Generated")
	}
	st2, err := ctGen.DecodeStored(k2, raw2)
	if err != nil {
		t.Fatal(err)
	}
	kv2, err := st2.Row(nil, codec.Every())
	if err != nil {
		t.Fatal(err)
	}
	vals2, missing2 := kv2.Values(), kv2.Missing()
	if len(missing2) != 0 || vals2[2].AsInt64() != 100 {
		t.Fatalf("row 2 after buildAgain Generated = (vals=%v missing=%v), want g=100", vals2, missing2)
	}
	// Finish Generated job before next column job.
	tasksGen, _ := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	outGen, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasksGen[0], mustSingleDDLJob(t, coord, jidGen).Record.Owner, 1024, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coord.FinalizeDDLJob(t.Context(), jidGen, defGen.ID, outGen.(ChunkAdvanced).ProcessedRows); err != nil {
		t.Fatal(err)
	}

	// Subcase 2: AllocAuto callback in buildAgain + 0x04 counter persistence.
	txAuto, reqAuto := stageInsertReq(3, 30)
	resAuto, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE ba_t ADD COLUMN seq INT64 AUTO_INCREMENT",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidAuto, _ := ids.ParseJobID(resAuto.JobID)
	prAuto, err := coord.PromoteDDLJob(t.Context(), jidAuto, mustTable(t, l, "ba_t").ID, catalog.StageDeleteOnly)
	if err != nil {
		t.Fatal(err)
	}
	rebuiltAuto, err := l.buildAgain(t.Context(), txAuto, reqAuto, prAuto.CatalogVersion)
	if err != nil {
		t.Fatalf("buildAgain AllocAuto: %v", err)
	}
	if len(rebuiltAuto.Marks) == 0 {
		t.Fatalf("buildAgain AllocAuto produced no Marks (0x04 counter not persisted)")
	}
	ansAuto, err := l.adj.Commit(t.Context(), rebuiltAuto)
	if err != nil || ansAuto.Kind != commitrequest.Committed {
		t.Fatalf("commit rebuiltAuto = (%+v, %v), want Committed", ansAuto, err)
	}
	l.adj.Release(ansAuto.Ticket)
	if err := l.applied(t.Context(), ansAuto.Ticket); err != nil {
		t.Fatal(err)
	}
	defAuto := mustTable(t, l, "ba_t")
	ctAuto := codec.Prepare(catalog.TableRef{Def: defAuto, Name: "public.ba_t"})
	k3, raw3, found3 := qpRawRow(t, l, "ba_t", []types.Value{types.Int64Value(3)})
	if !found3 {
		t.Fatal("row 3 missing after buildAgain AllocAuto")
	}
	st3, err := ctAuto.DecodeStored(k3, raw3)
	if err != nil {
		t.Fatal(err)
	}
	kv3, err := st3.Row(nil, codec.Every())
	if err != nil {
		t.Fatal(err)
	}
	vals3, missing3 := kv3.Values(), kv3.Missing()
	if len(missing3) != 0 || vals3[3].AsInt64() != 1 {
		t.Fatalf("row 3 after buildAgain AllocAuto = (vals=%v missing=%v), want seq=1", vals3, missing3)
	}
	// Verify persisted 0x04 AutoIncrementKey counter in storage view.
	mk, err := rowwrite.Counter(ctAuto, defAuto.Columns[3], vals3)
	if err != nil {
		t.Fatal(err)
	}
	snapAuto, err := l.confirmedSnapshot(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	counterRaw, counterFound, err := snapAuto.Get(mk.Key)
	_ = snapAuto.Close()
	if err != nil || !counterFound || len(counterRaw) == 0 {
		t.Fatalf("persisted 0x04 AutoIncrementKey missing after buildAgain AllocAuto: found=%v len=%d err=%v", counterFound, len(counterRaw), err)
	}
	tasksAuto, _ := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
	outAuto, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasksAuto[0], mustSingleDDLJob(t, coord, jidAuto).Record.Owner, 1024, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coord.FinalizeDDLJob(t.Context(), jidAuto, defAuto.ID, outAuto.(ChunkAdvanced).ProcessedRows); err != nil {
		t.Fatal(err)
	}
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO ba_t (id, x) VALUES (4, 40)"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if got := qpQueryInt64Pairs(t, l, tenant.Key{}, "SELECT id, seq FROM ba_t WHERE id IN (3, 4) ORDER BY id"); !slices.Equal(got, [][2]int64{{3, 1}, {4, 4}}) {
		t.Fatalf("ba_t (id, seq) after finalize + insert = %v, want [{3 1} {4 4}]", got)
	}

	// Subcase 3: Nominal DEFAULT callback in buildAgain (F2: bind.ColumnDefault receives catalog.Reader).
	txDef, reqDef := stageInsertReq(5, 50)
	resDef, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE ba_t ADD COLUMN u ba_uid DEFAULT CAST(uuidv7() AS ba_uid)",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidDef, _ := ids.ParseJobID(resDef.JobID)
	prDef, err := coord.PromoteDDLJob(t.Context(), jidDef, mustTable(t, l, "ba_t").ID, catalog.StageDeleteOnly)
	if err != nil {
		t.Fatal(err)
	}
	rebuiltDef, err := l.buildAgain(t.Context(), txDef, reqDef, prDef.CatalogVersion)
	if err != nil {
		t.Fatalf("buildAgain nominal DEFAULT: %v", err)
	}
	ansDef, err := l.adj.Commit(t.Context(), rebuiltDef)
	if err != nil || ansDef.Kind != commitrequest.Committed {
		t.Fatalf("commit rebuiltDef = (%+v, %v), want Committed", ansDef, err)
	}
	l.adj.Release(ansDef.Ticket)
	if err := l.applied(t.Context(), ansDef.Ticket); err != nil {
		t.Fatal(err)
	}
	defFinal := mustTable(t, l, "ba_t")
	ctFinal := codec.Prepare(catalog.TableRef{Def: defFinal, Name: "public.ba_t"})
	k5, raw5, found5 := qpRawRow(t, l, "ba_t", []types.Value{types.Int64Value(5)})
	if !found5 {
		t.Fatal("row 5 missing after buildAgain nominal DEFAULT")
	}
	st5f, err := ctFinal.DecodeStored(k5, raw5)
	if err != nil {
		t.Fatal(err)
	}
	kv5f, err := st5f.Row(nil, codec.Every())
	if err != nil {
		t.Fatal(err)
	}
	vals5, missing5 := kv5f.Values(), kv5f.Missing()
	if len(missing5) != 0 || vals5[4].IsNull() {
		t.Fatalf("row 5 after buildAgain nominal DEFAULT = (vals=%v missing=%v), want non-NULL u", vals5, missing5)
	}
}

func TestWriteOnlyNoopUpdateAndUpsertChangedCount(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE TABLE noop_d (id INT64, x INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE noop_g (id INT64, x INT64, PRIMARY KEY (id))"),
	)
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO noop_d (id, x) VALUES (1, 2), (2, 2), (3, 2)"),
		step("INSERT INTO noop_g (id, x) VALUES (1, 2), (2, 2)"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	coord := NewJobCoordinator(l)

	// 1. StageWriteOnly volatile DEFAULT: no-op UPDATE and DO UPDATE report changed_count == 0
	// while still filling the hidden column in KV Store.
	resD, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE noop_d ADD COLUMN u UUID DEFAULT uuidv7()",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidD, _ := ids.ParseJobID(resD.JobID)
	uColID := mustTable(t, l, "noop_d").MaxColumnID
	if _, err := coord.PromoteDDLJob(t.Context(), jidD, mustTable(t, l, "noop_d").ID, catalog.StageDeleteOnly); err != nil {
		t.Fatal(err)
	}
	rsU, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("UPDATE noop_d SET x = 2 WHERE id = 1"),
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if m, _ := rsU[0].MatchedCount.Get(); m != 1 {
		t.Fatalf("no-op UPDATE MatchedCount = %d, want 1", m)
	}
	if c, _ := rsU[0].ChangedCount.Get(); c != 0 {
		t.Fatalf("no-op UPDATE ChangedCount = %d, want 0", c)
	}
	rsUp, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO noop_d (id, x) VALUES (2, 2) ON CONFLICT (id) DO UPDATE SET x = excluded.x"),
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if m, _ := rsUp[0].MatchedCount.Get(); m != 1 {
		t.Fatalf("no-op DO UPDATE MatchedCount = %d, want 1", m)
	}
	if c, _ := rsUp[0].ChangedCount.Get(); c != 0 {
		t.Fatalf("no-op DO UPDATE ChangedCount = %d, want 0", c)
	}
	defD := mustTable(t, l, "noop_d")
	ctD := codec.Prepare(catalog.TableRef{Def: defD, Name: "public.noop_d"})
	for _, id := range []int64{1, 2} {
		k, raw, ok := qpRawRow(t, l, "noop_d", []types.Value{types.Int64Value(id)})
		if !ok {
			t.Fatalf("noop_d row %d missing", id)
		}
		st, derr := ctD.DecodeStored(k, raw)
		if derr != nil {
			t.Fatal(derr)
		}
		kvRow, derr := st.Row(nil, codec.Every())
		if derr != nil {
			t.Fatal(derr)
		}
		vals, missing := kvRow.Values(), kvRow.Missing()
		if slices.Contains(missing, uColID) || vals[2].IsNull() {
			t.Fatalf("noop_d row %d hidden DEFAULT not filled: vals=%v missing=%v", id, vals, missing)
		}
	}
	rsChg, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("UPDATE noop_d SET x = 9 WHERE id = 3"),
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if c, _ := rsChg[0].ChangedCount.Get(); c != 1 {
		t.Fatalf("changing UPDATE ChangedCount = %d, want 1", c)
	}
	if _, err := l.ControlJob(t.Context(), tenant.Key{}, fencetoken.Digest{}, "KILL JOB '"+resD.JobID+"'", nil, internalcap.MintLoopbackJob()); err != nil {
		t.Fatal(err)
	}

	// 2. StageWriteOnly GENERATED STORED: no-op UPDATE and DO UPDATE report changed_count == 0
	// while still filling the hidden generated column in KV Store.
	resG, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE noop_g ADD COLUMN g INT64 AS (x * 10) STORED",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidG, _ := ids.ParseJobID(resG.JobID)
	gColID := mustTable(t, l, "noop_g").MaxColumnID
	if _, err := coord.PromoteDDLJob(t.Context(), jidG, mustTable(t, l, "noop_g").ID, catalog.StageDeleteOnly); err != nil {
		t.Fatal(err)
	}
	rsUG, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("UPDATE noop_g SET x = 2 WHERE id = 1"),
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if c, _ := rsUG[0].ChangedCount.Get(); c != 0 {
		t.Fatalf("no-op UPDATE (generated) ChangedCount = %d, want 0", c)
	}
	rsUpG, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO noop_g (id, x) VALUES (2, 2) ON CONFLICT (id) DO UPDATE SET x = excluded.x"),
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if c, _ := rsUpG[0].ChangedCount.Get(); c != 0 {
		t.Fatalf("no-op DO UPDATE (generated) ChangedCount = %d, want 0", c)
	}
	defG := mustTable(t, l, "noop_g")
	ctG := codec.Prepare(catalog.TableRef{Def: defG, Name: "public.noop_g"})
	for _, id := range []int64{1, 2} {
		k, raw, ok := qpRawRow(t, l, "noop_g", []types.Value{types.Int64Value(id)})
		if !ok {
			t.Fatalf("noop_g row %d missing", id)
		}
		st, derr := ctG.DecodeStored(k, raw)
		if derr != nil {
			t.Fatal(derr)
		}
		kvRow, derr := st.Row(nil, codec.Every())
		if derr != nil {
			t.Fatal(derr)
		}
		vals, missing := kvRow.Values(), kvRow.Missing()
		if slices.Contains(missing, gColID) || vals[2].AsInt64() != 20 {
			t.Fatalf("noop_g row %d hidden GENERATED not filled: vals=%v missing=%v", id, vals, missing)
		}
	}
}

func TestOnlineAddLinkEnforcedTenantCompositeAndRevokeAbort(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE TENANT TYPE tk AS STRING"),
		step("CREATE SCHEMA sp"),
		step("CREATE SCHEMA sc"),
		step("CREATE TABLE sp.tp (tn tk, a INT64, b INT64, code STRING, PRIMARY KEY (a, b), UNIQUE (b, code)) TENANT KEY (tn)"),
		step("CREATE TABLE sc.tc (tn tk, id INT64, pa Nullable(INT64), pb Nullable(INT64), pcode Nullable(STRING), PRIMARY KEY (id), INDEX (pa), INDEX (pb), INDEX (pcode)) TENANT KEY (tn)"),
		step("CREATE ROLE mgr2"),
		step("GRANT ALTER ON SCHEMA sp TO mgr2"),
		step("GRANT ALTER ON SCHEMA sc TO mgr2"),
	)
	ttID := mustTable(t, l, "tp").TenantType
	alpha, err := tenant.Parse(ttID, "alpha", "tenant")
	if err != nil {
		t.Fatal(err)
	}
	beta, err := tenant.Parse(ttID, "beta", "tenant")
	if err != nil {
		t.Fatal(err)
	}
	// Seed matching parent keys ONLY in tenant beta.
	if _, err := l.ExecuteTx(t.Context(), beta, []Step{
		step("INSERT INTO sp.tp (a, b, code) VALUES (2, 1, 'uq')"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	// Child in tenant alpha references (pa=1, pb=2, pcode='uq') matching (b=1, a=2) and (code='uq', b=1)
	// ONLY in tenant beta, plus partial-NULL rows (id=2, id=3) skipped under MATCH SIMPLE.
	if _, err := l.ExecuteTx(t.Context(), alpha, []Step{
		step("INSERT INTO sc.tc (id, pa, pb, pcode) VALUES (1, 1, 2, 'uq'), (2, 999, NULL, NULL), (3, NULL, 999, 'missing')"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	_, lp := mintNamedToken(t, l, "mgr2", "tok_mgr2", 77)
	jobCap, err := auth.AuthorizeJob(lp, tenant.Key{})
	if err != nil {
		t.Fatal(err)
	}
	coord := NewJobCoordinator(l)
	runChunk := func(jid ids.JobID) (ChunkOutcome, PendingDDLTask, MetaDDLJob) {
		t.Helper()
		job := mustSingleDDLJob(t, coord, jid)
		def := mustTable(t, l, "tc")
		hdr, ok := def.PendingHeader(jid)
		if !ok {
			t.Fatalf("missing PendingHeader on sc.tc for %s", jid)
		}
		task := PendingDDLTask{
			TableID:      def.ID,
			TenantTypeID: ttID,
			JobID:        jid,
			Target:       ValidateLinkTarget{LinkID: def.MaxLinkID},
			Expected:     hdr,
		}
		var out ChunkOutcome
		for {
			var err error
			out, err = coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, task, job.Record.Owner, 1024, false)
			if err != nil {
				t.Fatalf("ExecuteDDLChunk(%s): %v", jid, err)
			}
			if adv, ok := out.(ChunkAdvanced); ok && !adv.Done {
				continue
			}
			break
		}
		return out, task, job
	}

	// 1. Cross-tenant PK link with reordered target columns (b, a) must fail REFERENCE_VIOLATION.
	resPKBad, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE sc.tc ADD LINK lp (pa, pb) TO sp.tp (b, a) ENFORCED",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidPKBad, _ := ids.ParseJobID(resPKBad.JobID)
	outPKBad, _, jobPKBad := runChunk(jidPKBad)
	cfPKBad, ok := outPKBad.(ChunkFailed)
	if !ok || cfPKBad.Reason != reasons.ReferenceViolation {
		t.Fatalf("cross-tenant PK link = %#v, want ChunkFailed(REFERENCE_VIOLATION)", outPKBad)
	}
	if _, err := coord.FailDDLJob(t.Context(), jidPKBad, jobPKBad.Spec.TableID, cfPKBad.Reason, cfPKBad.Message); err != nil {
		t.Fatal(err)
	}
	if len(mustTable(t, l, "tp").IncomingTableLinks) != 0 || len(mustTable(t, l, "tc").Links) != 0 {
		t.Fatalf("abort did not clean both sides after cross-tenant PK failure")
	}

	// 2. Cross-tenant composite UNIQUE link with reordered target columns (code, b) must fail REFERENCE_VIOLATION.
	resUQBad, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE sc.tc ADD LINK luq (pcode, pa) TO sp.tp (code, b) ENFORCED",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidUQBad, _ := ids.ParseJobID(resUQBad.JobID)
	outUQBad, _, jobUQBad := runChunk(jidUQBad)
	cfUQBad, ok := outUQBad.(ChunkFailed)
	if !ok || cfUQBad.Reason != reasons.ReferenceViolation {
		t.Fatalf("cross-tenant UNIQUE link = %#v, want ChunkFailed(REFERENCE_VIOLATION)", outUQBad)
	}
	if _, err := coord.FailDDLJob(t.Context(), jidUQBad, jobUQBad.Spec.TableID, cfUQBad.Reason, cfUQBad.Message); err != nil {
		t.Fatal(err)
	}
	if len(mustTable(t, l, "tp").IncomingTableLinks) != 0 || len(mustTable(t, l, "tc").Links) != 0 {
		t.Fatalf("abort did not clean both sides after cross-tenant UNIQUE failure")
	}

	// 3. Seed matching parent in tenant alpha; both reordered PK and UNIQUE links succeed,
	// skipping partial-NULL row 2 under MATCH SIMPLE.
	if _, err := l.ExecuteTx(t.Context(), alpha, []Step{
		step("INSERT INTO sp.tp (a, b, code) VALUES (2, 1, 'uq')"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"START JOB ALTER TABLE sc.tc ADD LINK lp (pa, pb) TO sp.tp (b, a) ENFORCED",
		"START JOB ALTER TABLE sc.tc ADD LINK luq (pcode, pa) TO sp.tp (code, b) ENFORCED",
	} {
		res, _, err := l.StartJob(t.Context(), StartJobRequest{SQL: sql, Cap: internalcap.MintLoopbackJob()}, nil)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		jid, _ := ids.ParseJobID(res.JobID)
		out, _, job := runChunk(jid)
		adv, ok := out.(ChunkAdvanced)
		if !ok || !adv.Done {
			t.Fatalf("%s chunk = %#v, want Done ChunkAdvanced", sql, out)
		}
		if _, err := coord.FinalizeDDLJob(t.Context(), jid, job.Spec.TableID, adv.ProcessedRows); err != nil {
			t.Fatalf("%s finalize: %v", sql, err)
		}
	}

	// 4. Mid-job cross-schema ALTER revocation exercised through ExecuteDDLChunk -> ChunkFailed(PERMISSION_DENIED) -> FailDDLJob.
	resPriv, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE sc.tc ADD LINK lp2 (pa, pb) TO sp.tp (b, a) ENFORCED",
		Cap: jobCap,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jidPriv, _ := ids.ParseJobID(resPriv.JobID)
	batch(t, l, step("REVOKE ALTER ON SCHEMA sp FROM mgr2"))
	outPriv, _, jobPriv := runChunk(jidPriv)
	cfPriv, ok := outPriv.(ChunkFailed)
	if !ok || cfPriv.Reason != reasons.PermissionDenied {
		t.Fatalf("revoked target schema ExecuteDDLChunk = %#v, want ChunkFailed(PERMISSION_DENIED)", outPriv)
	}
	if _, err := coord.FailDDLJob(t.Context(), jidPriv, jobPriv.Spec.TableID, cfPriv.Reason, cfPriv.Message); err != nil {
		t.Fatal(err)
	}
	if got := len(mustTable(t, l, "tp").IncomingTableLinks); got != 2 {
		t.Fatalf("sp.tp IncomingTableLinks after revoke abort = %d, want 2", got)
	}
	if got := len(mustTable(t, l, "tc").Links); got != 2 {
		t.Fatalf("sc.tc Links after revoke abort = %d, want 2", got)
	}
}

// The chunk that backfills the row of an UPDATE makes its commit answer
// BuildAgain, and the job finalizes the column before buildAgain takes its view.
func TestOnlineAddColumnFinalizedBeforeBuildAgainConflicts(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l, step("CREATE TABLE fin_ai (id INT64, x INT64, PRIMARY KEY (id))"))
	if _, err := l.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("INSERT INTO fin_ai (id, x) VALUES (1, 10), (2, 20)"),
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	coord := NewJobCoordinator(l)
	res, _, err := l.StartJob(t.Context(), StartJobRequest{
		SQL: "START JOB ALTER TABLE fin_ai ADD COLUMN n INT64 AUTO_INCREMENT",
		Cap: internalcap.MintLoopbackJob(),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	jid, _ := ids.ParseJobID(res.JobID)
	job := mustSingleDDLJob(t, coord, jid)
	if _, err := coord.PromoteDDLJob(t.Context(), jid, job.Spec.TableID, catalog.StageDeleteOnly); err != nil {
		t.Fatal(err)
	}

	origAdj := l.adj
	defer func() { l.adj = origAdj }()
	var rows uint64
	finalized := false
	l.adj = &jobHookAdj{
		Adjudicator: origAdj,
		commitFn: func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			ans, err := origAdj.Commit(ctx, req)
			if err == nil && ans.Kind == commitrequest.BuildAgain && !finalized {
				finalized = true
				if _, ferr := coord.FinalizeDDLJob(t.Context(), jid, job.Spec.TableID, rows); ferr != nil {
					return commitrequest.Answer{}, ferr
				}
			}
			return ans, err
		},
	}
	err = l.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
		if _, err := it.Execute(step("UPDATE fin_ai SET x = 11 WHERE id = 1")); err != nil {
			return Rollback, err
		}
		tasks, err := coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
		if err != nil {
			return Rollback, err
		}
		out, err := coord.ExecuteDDLChunk(t.Context(), shardmap.GlobalID, tasks[0], job.Record.Owner, 1024, false)
		if err != nil {
			return Rollback, err
		}
		adv, ok := out.(ChunkAdvanced)
		if !ok || !adv.Done {
			t.Fatalf("chunk outcome = %#v, want Done ChunkAdvanced", out)
		}
		rows = adv.ProcessedRows
		return Commit, nil
	})
	if !finalized {
		t.Fatal("the commit did not answer BuildAgain")
	}
	wantReason(t, "commit after the finalize of the column", err, reasons.TxConflict)
}
