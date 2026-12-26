package check

import (
	"maps"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
	"github.com/osmiadb/osmia/test/harness/check/jobcheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func TestStatePendingDDLPartialExceptionsAndDanglingRejection(t *testing.T) {
	const tableID ids.ObjectID = 10
	jid, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000501")
	base := &catalog.Table{
		ID:              tableID,
		Shared:          true,
		KeyVersion:      catalog.KeyVersion1,
		MaxColumnID:     2,
		MaxConstraintID: 1,
		Columns: []catalog.Column{
			{ID: 1, Name: "id", Type: types.Of(types.Int64)},
			{ID: 2, Name: "k", Type: types.Of(types.Int64)},
		},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
	}
	delOnly, err := catalog.BeginOnlineDDL(base, jid, catalog.StartAddIndex{Column: 2, KeyVersion: catalog.NewEntryKeyVersion})
	if err != nil {
		t.Fatal(err)
	}
	wo, err := catalog.PromoteToWriteOnly(delOnly, jid)
	if err != nil {
		t.Fatal(err)
	}
	woRaw, err := catalog.EncodeDescriptor(wo)
	if err != nil {
		t.Fatal(err)
	}
	recRaw, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
		ID:            jid,
		Statement:     "START JOB ALTER TABLE t ADD INDEX (k)",
		Status:        jobfmt.StatusRunning{},
		ProcessedRows: 0,
		StartedAt:     1,
		StopSeq:       0,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec:          jobfmt.DDLJobSpec{NamespaceID: catalog.PublicID, TableID: tableID, CatalogVersion: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	ct := codec.Table{Def: base}
	rk1, rv1, err := ct.EncodeRow([]types.Value{types.Int64Value(1), types.Int64Value(10)})
	if err != nil {
		t.Fatal(err)
	}
	rk2, rv2, err := ct.EncodeRow([]types.Value{types.Int64Value(2), types.Int64Value(20)})
	if err != nil {
		t.Fatal(err)
	}
	// Row 1 backfilled with RowID 1; row 2 still un-backfilled (RowID 0).
	ix := wo.Indexes[0]
	spec, err := codec.BitmapIndexByID(wo, ix.ID)
	if err != nil {
		t.Fatal(err)
	}
	enc1, _ := spec.Encode([]types.Value{types.Int64Value(1), types.Int64Value(10)})
	_, kt1, pk1, _ := tablekey.DecodeTableRowPrefix(rk1, 0)
	mapKey1, _ := tablekey.RowIdMapKey(tableID, kt1, 1)
	fwdKey1, _ := tablekey.BitmapForwardKeyEncoded(tableID, ix.ID, kt1, enc1.FwdVals[0], tablekey.BitmapChunkID(1))
	revKey1, _ := tablekey.BitmapReverseKey(tableID, ix.ID, kt1, 1)
	var bm bitmap.Chunk
	bm.Set(tablekey.BitmapChunkOffset(1))
	ctrKey, _ := tablekey.RowIdCounterKey(tableID, keyspace.NoTenant())
	ctrVal, err := proto.Marshal(&internalv1.RowIdCounter{HighestRowId: 1})
	if err != nil {
		t.Fatal(err)
	}
	progRaw1, err := jobfmt.EncodeJobProgress(jobfmt.JobProgress{
		JobID: jid, StopSeq: 0, ProcessedRows: 1,
		Cursor: jobfmt.CursorAfterRow{TenantID: opt.None[string](), PrimaryKey: pk1},
	})
	if err != nil {
		t.Fatal(err)
	}
	clean := history.Model{
		Tables: map[string]string{
			string(catalog.DescriptorKey(tableID)): string(woRaw),
			string(keyspace.JobKey(jid)):           string(recRaw),
			string(rk1):                            string(codec.PrependRowID(rv1, 1)),
			string(rk2):                            string(rv2),
			string(ctrKey):                         string(ctrVal),
			string(mapKey1):                        string(pk1),
			string(fwdKey1):                        string(bm.Encode()),
			string(revKey1):                        string(enc1.RevVal),
			// The cursor is at row 1, so row 1 is backfilled.
			string(keyspace.JobProgressKey(0, 0, jid)): string(progRaw1),
		},
	}
	if vs := RuleViolations(clean); len(vs) != 0 {
		t.Fatalf("clean partial-backfill state violations = %+v, want none", vs)
	}

	// F4(a): Removing 0x02 of row 1, which the cursor passed, MUST fail RuleViolations!
	missingBackfilled := history.Model{Tables: maps.Clone(clean.Tables)}
	delete(missingBackfilled.Tables, string(fwdKey1))
	if vs := RuleViolations(missingBackfilled); len(vs) == 0 {
		t.Fatal("removing 0x02 of already-backfilled row 1 passed RuleViolations, want TX-5 violation")
	}

	// Dangling 0x02 entry under unfinished PendingDDL must be rejected.
	dangling := history.Model{Tables: maps.Clone(clean.Tables)}
	ghostFwd, _ := tablekey.BitmapForwardKeyEncoded(tableID, ix.ID, kt1, enc1.FwdVals[0], 9)
	dangling.Tables[string(ghostFwd)] = string(bm.Encode())
	if vs := RuleViolations(dangling); len(vs) == 0 || !strings.Contains(vs[0].Message, "no row of the table gives") {
		t.Fatalf("dangling 0x02 violations = %+v, want dangling rejection", vs)
	}

	// Dangling 0x19 row_id_map entry under unfinished PendingDDL must be rejected.
	danglingMap := history.Model{Tables: maps.Clone(clean.Tables)}
	ghostMap, _ := tablekey.RowIdMapKey(tableID, kt1, 99)
	danglingMap.Tables[string(ghostMap)] = string(pk1)
	if vs := RuleViolations(danglingMap); len(vs) == 0 || !strings.Contains(vs[0].Message, "no row of the table gives") {
		t.Fatalf("dangling 0x19 violations = %+v, want dangling rejection", vs)
	}

	// Premature StagePublic with row 2 still un-backfilled must fail TX-5!
	pub, _, err := catalog.FinalizeOnlineDDL(wo, jid, nil)
	if err != nil {
		t.Fatal(err)
	}
	pubRaw, _ := catalog.EncodeDescriptor(pub)
	premature := history.Model{Tables: maps.Clone(clean.Tables)}
	premature.Tables[string(catalog.DescriptorKey(tableID))] = string(pubRaw)
	if vs := RuleViolations(premature); len(vs) == 0 {
		t.Fatal("premature StagePublic with un-backfilled row passed RuleViolations, want TX-5 violation")
	}

	// Verify ExtractJobFrames preserves raw catsync, localLSN, RefLSN, and DroppedSpans.
	pubEntryRaw, err := logentry.EncodeEntry(logentry.Entry{
		LSN:            1,
		CatalogVersion: 1,
		Mutations:      []logentry.Mutation{logentry.TablePut{Key: catalog.DescriptorKey(tableID), Value: woRaw}},
	})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := ExtractJobFrames([]commitlog.FrameEntry{
		{ShardID: shardmap.GlobalID, LSN: 7, Data: pubEntryRaw},
	})
	if err != nil || len(raw) != 1 || !raw[0].IsSync || raw[0].LSN != 7 {
		t.Fatalf("ExtractJobFrames = (%+v, %v), want 1 sync frame at local LSN 7", raw, err)
	}

	// F5: ExtractJobFrames must return an error on undecodable descriptor bytes.
	badDescRaw, err := logentry.EncodeEntry(logentry.Entry{
		LSN:            2,
		CatalogVersion: 2,
		Mutations:      []logentry.Mutation{logentry.TablePut{Key: catalog.DescriptorKey(tableID), Value: []byte("corrupt")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ExtractJobFrames([]commitlog.FrameEntry{{ShardID: shardmap.GlobalID, LSN: 8, Data: badDescRaw}}); err == nil {
		t.Fatal("ExtractJobFrames swallowed undecodable descriptor error")
	}
}

func TestStateAddColumnPausedHalfwayAndCursorEnforcement(t *testing.T) {
	const tableID ids.ObjectID = 25
	jid, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000555")
	base := &catalog.Table{
		ID:              tableID,
		Shared:          true,
		KeyVersion:      catalog.KeyVersion1,
		MaxColumnID:     2,
		MaxConstraintID: 1,
		Columns: []catalog.Column{
			{ID: 1, Name: "id", Type: types.Of(types.Int64)},
			{ID: 2, Name: "v", Type: types.Of(types.Int64)},
		},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
	}
	u1, err := uuidvalue.Parse("019512ef-0000-7000-8000-000000000001")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		col  catalog.Column
		val  types.Value
	}{
		{
			name: "auto_increment",
			col: catalog.Column{
				Name:             "n",
				Type:             types.Of(types.Int64),
				AutoIncrement:    true,
				HasOriginDefault: true,
			},
			val: types.Int64Value(1),
		},
		{
			name: "default_uuidv7",
			col: catalog.Column{
				Name:             "u",
				Type:             types.Of(types.UUID),
				Default:          &catalog.Expression{SQL: "uuidv7()"},
				HasOriginDefault: true,
			},
			val: types.UUIDValue(u1),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			delOnly, err := catalog.BeginOnlineDDL(base, jid, catalog.StartBackfillColumn{Column: tc.col})
			if err != nil {
				t.Fatal(err)
			}
			wo, err := catalog.PromoteToWriteOnly(delOnly, jid)
			if err != nil {
				t.Fatal(err)
			}
			paused, err := catalog.SetPendingDDLPaused(wo, jid, true)
			if err != nil {
				t.Fatal(err)
			}
			pausedRaw, _ := catalog.EncodeDescriptor(paused)
			recRaw, _ := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
				ID:            jid,
				Statement:     "START JOB ALTER TABLE t ADD COLUMN " + tc.col.Name,
				Status:        jobfmt.StatusPaused{},
				ProcessedRows: 1,
				StartedAt:     1,
				StopSeq:       1,
				Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
				Spec:          jobfmt.DDLJobSpec{NamespaceID: catalog.PublicID, TableID: tableID, CatalogVersion: 1},
			})
			ctBase := codec.Table{Def: base}
			ctWO := codec.Table{Def: paused}
			rk1, rv1, err := ctWO.EncodeRow([]types.Value{types.Int64Value(1), types.Int64Value(10), tc.val})
			if err != nil {
				t.Fatal(err)
			}
			rk2, rv2Missing, err := ctBase.EncodeRow([]types.Value{types.Int64Value(2), types.Int64Value(20)})
			if err != nil {
				t.Fatal(err)
			}
			_, _, pk1, _ := tablekey.DecodeTableRowPrefix(rk1, 0)
			prog := jobfmt.JobProgress{
				JobID: jid, StopSeq: 1, ProcessedRows: 1,
				Cursor: jobfmt.CursorAfterRow{TenantID: opt.None[string](), PrimaryKey: pk1},
			}
			progRaw, _ := jobfmt.EncodeJobProgress(prog)
			progByShard := map[ids.ShardID]map[ids.JobID]jobcheck.ShardJobProgress{
				shardmap.GlobalID: {
					jid: {Buckets: []jobcheck.BucketProgress{{Bucket: 0, Progress: prog}}},
				},
			}
			nameRaw, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindTable, ID: tableID})
			if err != nil {
				t.Fatal(err)
			}
			// F4(b): Row 1 (<= cursor) has field; row 2 (> cursor) lacks field -> 0 TX-5 violations!
			m := history.Model{
				Tables: map[string]string{
					string(catalog.DescriptorKey(tableID)):         string(pausedRaw),
					string(catalog.NameKey(catalog.PublicID, "t")): string(nameRaw),
					string(keyspace.JobKey(jid)):                   string(recRaw),
					string(keyspace.JobProgressKey(0, 0, jid)):     string(progRaw),
					string(rk1): string(rv1),
					string(rk2): string(rv2Missing),
				},
			}
			if vs := CheckStateWithProgress(m, sqlmodel.DefaultTenantLayout(), progByShard); len(vs) != 0 {
				t.Fatalf("paused halfway ADD COLUMN %s violations = %+v, want none", tc.name, vs)
			}

			// Row 1 (<= cursor) missing field MUST fail TX-5!
			_, rv1Missing, _ := ctBase.EncodeRow([]types.Value{types.Int64Value(1), types.Int64Value(10)})
			badBefore := history.Model{Tables: maps.Clone(m.Tables)}
			badBefore.Tables[string(rk1)] = string(rv1Missing)
			if vs := CheckStateWithProgress(badBefore, sqlmodel.DefaultTenantLayout(), progByShard); len(vs) == 0 {
				t.Fatalf("missing column field on already-backfilled row (%s) passed CheckStateWithProgress, want TX-5 violation", tc.name)
			}
		})
	}
}

func TestTxCheckCatchesDuplicateAutoIncAndRowIDInBackfillChunks(t *testing.T) {
	jid, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000599")
	const tblID ids.ObjectID = 30
	base := &catalog.Table{
		ID: tblID, Shared: true, KeyVersion: catalog.KeyVersion1, MaxColumnID: 2, MaxConstraintID: 1,
		Columns: []catalog.Column{
			{ID: 1, Name: "id", Type: types.Of(types.Int64)},
			{ID: 2, Name: "k", Type: types.Of(types.Int64)},
		},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
	}
	ct := codec.Table{Def: base}
	rk1, rv1, _ := ct.EncodeRow([]types.Value{types.Int64Value(1), types.Int64Value(10)})
	rk2, rv2, _ := ct.EncodeRow([]types.Value{types.Int64Value(2), types.Int64Value(20)})
	del, _ := catalog.BeginOnlineDDL(base, jid, catalog.StartAddIndex{Column: 2, KeyVersion: catalog.NewEntryKeyVersion})
	wo, _ := catalog.PromoteToWriteOnly(del, jid)
	baseRaw, _ := catalog.EncodeDescriptor(base)
	woRaw, _ := catalog.EncodeDescriptor(wo)
	recRaw, _ := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
		ID: jid, Statement: "START JOB ALTER TABLE t ADD INDEX (k)", Status: jobfmt.StatusRunning{},
		ProcessedRows: 0, StartedAt: 1, StopSeq: 0,
		Owner: jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec:  jobfmt.DDLJobSpec{NamespaceID: catalog.PublicID, TableID: tblID, CatalogVersion: 1},
	})
	progRaw, _ := jobfmt.EncodeJobProgress(jobfmt.JobProgress{
		JobID: jid, StopSeq: 0, ProcessedRows: 2,
		Cursor: jobfmt.CursorBucketDone{ThroughBucket: keyspace.BucketCount - 1},
	})
	mkCommit := func(lsn logentry.LSN, muts ...logentry.Mutation) history.Commit {
		data, err := logentry.EncodeEntry(logentry.Entry{LSN: lsn, CatalogVersion: lsn, Mutations: muts})
		if err != nil {
			t.Fatal(err)
		}
		return history.Commit{LSN: lsn, Data: data}
	}
	commits := []history.Commit{
		mkCommit(1,
			logentry.TablePut{Key: catalog.DescriptorKey(tblID), Value: baseRaw},
			logentry.TablePut{Key: rk1, Value: rv1},
			logentry.TablePut{Key: rk2, Value: rv2},
		),
		mkCommit(2,
			logentry.TablePut{Key: catalog.DescriptorKey(tblID), Value: woRaw},
			logentry.TablePut{Key: keyspace.JobKey(jid), Value: recRaw},
		),
		// Backfill chunk assigning duplicate row_id 9 to BOTH rows with no counter/map/index!
		mkCommit(3,
			logentry.TablePut{Key: rk1, Value: codec.PrependRowID(rv1, 9)},
			logentry.TablePut{Key: rk2, Value: codec.PrependRowID(rv2, 9)},
			logentry.TablePut{Key: keyspace.JobProgressKey(0, 0, jid), Value: progRaw},
		),
	}
	shardOf := map[logentry.LSN]ids.ShardID{1: shardmap.GlobalID, 2: shardmap.MetaID, 3: shardmap.GlobalID}
	tc, err := TransactionsOnShards(nil, commits, shardOf)
	if err != nil {
		t.Fatalf("TransactionsOnShards: %v", err)
	}
	foundDup := false
	for _, v := range tc.Violations() {
		if strings.Contains(v.Message, "duplicate row_id 9") || strings.Contains(v.Message, "exceeding row_id_counter") {
			foundDup = true
		}
	}
	if !foundDup {
		t.Fatalf("expected duplicate row_id 9 / missing counter violation, got %+v", tc.Violations())
	}

	// Duplicate AUTO_INCREMENT number 7 with no counter in BackfillColumn chunk.
	jidAI, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000598")
	delAI, err := catalog.BeginOnlineDDL(base, jidAI, catalog.StartBackfillColumn{Column: catalog.Column{
		Name: "n", Type: types.Of(types.Int64), AutoIncrement: true,
	}})
	if err != nil {
		t.Fatal(err)
	}
	woAI, err := catalog.PromoteToWriteOnly(delAI, jidAI)
	if err != nil {
		t.Fatal(err)
	}
	woAIRaw, _ := catalog.EncodeDescriptor(woAI)
	recAIRaw, _ := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
		ID: jidAI, Statement: "START JOB ALTER TABLE t ADD COLUMN n INT64 AUTO_INCREMENT", Status: jobfmt.StatusRunning{},
		ProcessedRows: 0, StartedAt: 1, StopSeq: 0,
		Owner: jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec:  jobfmt.DDLJobSpec{NamespaceID: catalog.PublicID, TableID: tblID, CatalogVersion: 1},
	})
	progAIRaw, _ := jobfmt.EncodeJobProgress(jobfmt.JobProgress{
		JobID: jidAI, StopSeq: 0, ProcessedRows: 2,
		Cursor: jobfmt.CursorBucketDone{ThroughBucket: keyspace.BucketCount - 1},
	})
	ctAI := codec.Table{Def: woAI}
	_, rv1AI, _ := ctAI.EncodeRow([]types.Value{types.Int64Value(1), types.Int64Value(10), types.Int64Value(7)})
	_, rv2AI, _ := ctAI.EncodeRow([]types.Value{types.Int64Value(2), types.Int64Value(20), types.Int64Value(7)})
	commitsAI := []history.Commit{
		mkCommit(1,
			logentry.TablePut{Key: catalog.DescriptorKey(tblID), Value: baseRaw},
			logentry.TablePut{Key: rk1, Value: rv1},
			logentry.TablePut{Key: rk2, Value: rv2},
		),
		mkCommit(2,
			logentry.TablePut{Key: catalog.DescriptorKey(tblID), Value: woAIRaw},
			logentry.TablePut{Key: keyspace.JobKey(jidAI), Value: recAIRaw},
		),
		mkCommit(3,
			logentry.TablePut{Key: rk1, Value: rv1AI},
			logentry.TablePut{Key: rk2, Value: rv2AI},
			logentry.TablePut{Key: keyspace.JobProgressKey(0, 0, jidAI), Value: progAIRaw},
		),
	}
	tcAI, err := TransactionsOnShards(nil, commitsAI, shardOf)
	if err != nil {
		t.Fatalf("TransactionsOnShards AI: %v", err)
	}
	foundAI := false
	for _, v := range tcAI.Violations() {
		if strings.Contains(v.Message, "gives the number 7 twice") || strings.Contains(v.Message, "AUTO_INCREMENT number 7 exceeding counter") {
			foundAI = true
		}
	}
	if !foundAI {
		t.Fatalf("expected duplicate AUTO_INCREMENT 7 / missing counter violation, got %+v", tcAI.Violations())
	}
}

func TestStateSecondIndexBackfillOfSharedTableWithAnIndex(t *testing.T) {
	const tableID ids.ObjectID = 11
	first, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000502")
	jid, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000503")
	def := &catalog.Table{
		ID: tableID, Shared: true, KeyVersion: catalog.KeyVersion1, MaxColumnID: 3, MaxConstraintID: 1,
		Columns: []catalog.Column{
			{ID: 1, Name: "id", Type: types.Of(types.Int64)},
			{ID: 2, Name: "v", Type: types.Of(types.Int64)},
			{ID: 3, Name: "w", Type: types.Of(types.Int64)},
		},
		PrimaryKey: catalog.PrimaryKey{ID: 1, Name: "pk", Columns: []catalog.ColumnID{1}},
	}
	base := def
	// INDEX (v) is public, so every row has a row ID.
	for _, step := range []struct {
		jid    ids.JobID
		column catalog.ColumnID
	}{{first, 2}, {jid, 3}} {
		del, err := catalog.BeginOnlineDDL(def, step.jid, catalog.StartAddIndex{Column: step.column, KeyVersion: catalog.NewEntryKeyVersion})
		if err != nil {
			t.Fatal(err)
		}
		if def, err = catalog.PromoteToWriteOnly(del, step.jid); err != nil {
			t.Fatal(err)
		}
		if step.jid == first {
			if def, _, err = catalog.FinalizeOnlineDDL(def, step.jid, nil); err != nil {
				t.Fatal(err)
			}
		}
	}
	paused, err := catalog.SetPendingDDLPaused(def, jid, true)
	if err != nil {
		t.Fatal(err)
	}
	pausedRaw, err := catalog.EncodeDescriptor(paused)
	if err != nil {
		t.Fatal(err)
	}
	recRaw, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
		ID: jid, Statement: "START JOB ALTER TABLE t ADD INDEX (w)", Status: jobfmt.StatusPaused{},
		ProcessedRows: 1, StartedAt: 1, StopSeq: 1,
		Owner: jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec:  jobfmt.DDLJobSpec{NamespaceID: catalog.PublicID, TableID: tableID, CatalogVersion: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctrKey, err := tablekey.RowIdCounterKey(tableID, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	ctrVal, err := proto.Marshal(&internalv1.RowIdCounter{HighestRowId: 3})
	if err != nil {
		t.Fatal(err)
	}
	m := history.Model{Tables: map[string]string{
		string(catalog.DescriptorKey(tableID)): string(pausedRaw),
		string(keyspace.JobKey(jid)):           string(recRaw),
		string(ctrKey):                         string(ctrVal),
	}}
	pending := paused.Indexes[1].ID
	chunks := map[string]*bitmap.Chunk{}
	var backfilled []byte
	for i := int64(1); i <= 3; i++ {
		values := []types.Value{types.Int64Value(i), types.Int64Value(10 * i), types.Int64Value(100 * i)}
		key, val, err := (codec.Table{Def: base}).EncodeRow(values)
		if err != nil {
			t.Fatal(err)
		}
		rowID := ids.RowID(i)
		m.Tables[string(key)] = string(codec.PrependRowID(val, rowID))
		be, err := (codec.Table{Def: paused}).BitmapRowEntries(values, rowID)
		if err != nil {
			t.Fatal(err)
		}
		m.Tables[string(be.RowIDMapKey)] = string(be.PKBytes)
		// The first chunk of the second index backfilled row 1 only.
		keep := func(entry []byte) bool {
			_, ix, _, _, err := tablekey.DecodeIndexEntryPrefix(entry, 0)
			if err != nil {
				t.Fatal(err)
			}
			return ix != pending || i == 1
		}
		for _, fk := range be.ForwardKeys {
			if !keep(fk) {
				continue
			}
			if chunks[string(fk)] == nil {
				chunks[string(fk)] = &bitmap.Chunk{}
			}
			chunks[string(fk)].Set(tablekey.BitmapChunkOffset(rowID))
			if _, ix, _, _, _ := tablekey.DecodeIndexEntryPrefix(fk, 0); ix == pending {
				backfilled = fk
			}
		}
		for _, rv := range be.Reverse {
			if keep(rv.Key) {
				m.Tables[string(rv.Key)] = string(rv.Value)
			}
		}
		if i == 1 {
			_, _, pk, err := tablekey.DecodeTableRowPrefix(key, 0)
			if err != nil {
				t.Fatal(err)
			}
			progRaw, err := jobfmt.EncodeJobProgress(jobfmt.JobProgress{
				JobID: jid, StopSeq: 1, ProcessedRows: 1,
				Cursor: jobfmt.CursorAfterRow{TenantID: opt.None[string](), PrimaryKey: pk},
			})
			if err != nil {
				t.Fatal(err)
			}
			m.Tables[string(keyspace.JobProgressKey(0, 0, jid))] = string(progRaw)
		}
	}
	for key, chunk := range maps.All(chunks) {
		m.Tables[key] = string(chunk.Encode())
	}
	if vs := RuleViolations(m); len(vs) != 0 {
		t.Fatalf("paused second index backfill violations = %+v, want none", vs)
	}

	// The cursor passed row 1, so row 1 must have its entry.
	missing := history.Model{Tables: maps.Clone(m.Tables)}
	delete(missing.Tables, string(backfilled))
	if vs := RuleViolations(missing); len(vs) == 0 {
		t.Fatal("removing the entry of a backfilled row passed, want a TX-5 violation")
	}
}
