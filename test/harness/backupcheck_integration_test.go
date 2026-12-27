package harness_test

import (
	"crypto/sha256"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/backup"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/test/harness/check/backupcheck"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
)

type integWALEntry struct {
	meta  backupfmt.WalEntryMeta
	entry logentry.Entry
}

func integShardMap(tenants int, epoch ids.ShardMapEpoch) shardmap.Map {
	ranges := make([]shardmap.BucketRange, tenants)
	var start uint16
	base := keyspace.BucketCount / tenants
	rem := keyspace.BucketCount % tenants
	for i := range tenants {
		w := base
		if i < rem {
			w++
		}
		ranges[i] = shardmap.BucketRange{
			Start:   start,
			End:     start + uint16(w),
			ShardID: shardmap.DataShardID(i + 1),
		}
		start += uint16(w)
	}
	return shardmap.Map{Epoch: epoch, Ranges: ranges}
}

func testHistoryFromDBID(t testing.TB, dbID ids.DatabaseID, num ids.HistoryNumber) ids.DatabaseHistory {
	t.Helper()
	b := dbID.Bytes()
	for i := range b {
		b[i] ^= 0xa5
	}
	if b == ([ids.HistoryIDSize]byte{}) {
		b[0] = 1
	}
	hid, err := ids.HistoryIDFromBytes(b[:])
	if err != nil {
		t.Fatal(err)
	}
	dh, err := ids.NewDatabaseHistory(dbID, num, hid)
	if err != nil {
		t.Fatal(err)
	}
	return dh
}

func buildIntegArchive(
	t *testing.T,
	dbID ids.DatabaseID,
	sm shardmap.Map,
	baseMut map[ids.ShardID][]logentry.Mutation,
	walByShard map[ids.ShardID][]integWALEntry,
	tBase, tSafe backupfmt.UnixNanos,
) (*objstore.Mem, map[string][]byte) {
	t.Helper()
	ctx := t.Context()
	store := objstore.NewMem()
	objs := map[string][]byte{}
	put := func(key backupfmt.ObjectKey, data []byte) {
		if err := store.Put(ctx, key, data); err != nil {
			t.Fatal(err)
		}
		objs[key.String()] = data
	}

	clk := clock.Real{}
	ex := background.New(background.Options{Clock: clk, Stepped: true})
	defer func() {
		if err := ex.Close(); err != nil {
			t.Fatal(err)
		}
	}()
	rawSM, err := shardmap.Marshal(sm)
	if err != nil {
		t.Fatal(err)
	}
	rawID := testHistoryFromDBID(t, dbID, 1).Bytes()
	crcTbl := crc32.MakeTable(crc32.Castagnoli)
	shards := append([]ids.ShardID{shardmap.MetaID, shardmap.GlobalID}, sm.ActiveTenantShards()...)
	var wms []backupfmt.ShardWatermark

	for _, sid := range shards {
		mem := vfs.NewMem()
		m, err := statemachine.Open(mem, string(sid), statemachine.Options{
			CatalogOnly: sid == shardmap.MetaID,
			Tables:      kv.Options{Clock: clk, Executor: ex, Timeline: kv.InspectMode{}},
			Streams:     stream.Options{Timeline: stream.InspectMode{}},
		})
		if err != nil {
			t.Fatal(err)
		}
		var muts []logentry.Mutation
		if sid == shardmap.MetaID {
			muts = append(muts,
				logentry.TablePut{Key: keyspace.ShardMapKey(), Value: rawSM},
				logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: rawID[:]},
			)
		}
		muts = append(muts, baseMut[sid]...)
		if len(muts) > 0 {
			enc, err := logentry.EncodeEntry(logentry.Entry{
				LSN: 1, LeaderTime: time.Unix(0, int64(tBase)).UTC(), Mutations: muts,
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Apply(1, enc); err != nil {
				t.Fatal(err)
			}
		}
		snap, err := m.TakeSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		var bfiles []backupfmt.BaseFile
		for _, f := range snap.Files() {
			sr, err := snap.Open(f.Path)
			if err != nil {
				t.Fatal(err)
			}
			data, err := io.ReadAll(sr)
			if err != nil {
				t.Fatal(err)
			}
			sum := sha256.Sum256(data)
			objKey, err := backupfmt.ObjectBlobKey(sid, sum)
			if err != nil {
				t.Fatal(err)
			}
			env, err := backupfmt.EncodeEnvelope(dbID, data)
			if err != nil {
				t.Fatal(err)
			}
			put(objKey, env)
			bfiles = append(bfiles, backupfmt.BaseFile{
				Path: f.Path, SHA256: sum, Size: uint64(len(data)), CRC32C: crc32.Checksum(data, crcTbl),
			})
		}
		if err := snap.Close(); err != nil {
			t.Fatal(err)
		}
		baseLSN := m.AppliedLSN()
		baseCat := m.CatalogVersion()
		if err := m.Close(); err != nil {
			t.Fatal(err)
		}
		mPayload, err := backupfmt.EncodeBaseManifest(backupfmt.BaseManifest{
			Version:        backupfmt.ManifestVersion,
			DatabaseID:     dbID,
			ShardID:        sid,
			CheckpointLSN:  baseLSN,
			CutTime:        tBase,
			CatalogVersion: ids.CatalogVersion(baseCat),
			ShardMapEpoch:  sm.Epoch,
			Files:          bfiles,
		})
		if err != nil {
			t.Fatal(err)
		}
		mKey, err := backupfmt.BaseManifestKey(sid, baseLSN, 0)
		if err != nil {
			t.Fatal(err)
		}
		mEnv, err := backupfmt.EncodeEnvelope(dbID, mPayload)
		if err != nil {
			t.Fatal(err)
		}
		put(mKey, mEnv)

		shipped := baseLSN
		for _, we := range walByShard[sid] {
			enc, err := logentry.EncodeEntry(we.entry)
			if err != nil {
				t.Fatal(err)
			}
			frame, err := backup.EncodeWALFrame(nil, we.meta, enc)
			if err != nil {
				t.Fatal(err)
			}
			wKey, err := backupfmt.WalSegmentKey(sid, we.meta.LSN, we.meta.LSN)
			if err != nil {
				t.Fatal(err)
			}
			wEnv, err := backupfmt.EncodeEnvelope(dbID, frame)
			if err != nil {
				t.Fatal(err)
			}
			put(wKey, wEnv)
			shipped = max(shipped, we.meta.LSN)
		}
		wms = append(wms, backupfmt.ShardWatermark{ShardID: sid, ShippedLSN: shipped, HighTime: tSafe})
	}
	writer, err := backupfmt.ParseWriterID("single")
	if err != nil {
		t.Fatal(err)
	}
	wmPayload, err := backupfmt.EncodeNodeWatermarks(backupfmt.NodeWatermarks{
		DatabaseID: dbID, WriterID: writer, Watermarks: wms,
	})
	if err != nil {
		t.Fatal(err)
	}
	wmKey, err := backupfmt.WatermarksKey(writer)
	if err != nil {
		t.Fatal(err)
	}
	wmEnv, err := backupfmt.EncodeEnvelope(dbID, wmPayload)
	if err != nil {
		t.Fatal(err)
	}
	put(wmKey, wmEnv)
	mPayload, err := backupfmt.EncodeMarker(backupfmt.Marker{DatabaseID: dbID, CreatedAt: tBase})
	if err != nil {
		t.Fatal(err)
	}
	mEnv, err := backupfmt.EncodeEnvelope(dbID, mPayload)
	if err != nil {
		t.Fatal(err)
	}
	put(backupfmt.MarkerKey(), mEnv)
	return store, objs
}

// stageArchiveForClone stages the raw archive contents without applying
// FixupRestore so ApplyPreStartFixup(FixupClone) runs once from the archive
// baseline, matching backupcheck's single-fixup model.
func stageArchiveForClone(t *testing.T, store objstore.Store, fsys vfs.FS, dir string) ([]ids.ShardID, ids.DatabaseID) {
	t.Helper()
	ctx := t.Context()
	reader, err := backup.OpenSnapshotReader(ctx, store)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cerr := reader.Close(); cerr != nil {
			t.Fatal(cerr)
		}
	}()
	shards := reader.Shards()
	for _, sid := range shards {
		bases := reader.BaseManifests(sid)
		if len(bases) == 0 {
			t.Fatalf("shard %q has no base manifest", sid)
		}
		base := bases[len(bases)-1]
		sdir := filepath.Join(dir, "shards", string(sid))
		if err := vfs.MkdirAll(fsys, sdir); err != nil {
			t.Fatal(err)
		}
		for _, f := range base.Files {
			data, err := reader.ReadBaseObject(ctx, sid, f)
			if err != nil {
				t.Fatal(err)
			}
			full := filepath.Join(sdir, filepath.FromSlash(f.Path))
			if err := vfs.MkdirAll(fsys, filepath.Dir(full)); err != nil {
				t.Fatal(err)
			}
			fh, err := fsys.Create(full)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := fh.Write(data); err != nil {
				t.Fatal(err)
			}
			if err := fh.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
	return shards, reader.DatabaseID()
}

// integPendingTable returns the descriptor of a table with one pending ADD INDEX
// of jobID.
func integPendingTable(t *testing.T, tableID ids.ObjectID, jobID ids.JobID, stopSeq uint64, paused bool) []byte {
	t.Helper()
	int64Type := &internalv1.ColumnType{Kind: internalv1.TypeKind_TYPE_KIND_INT64}
	jb := jobID.Bytes()
	raw, err := proto.Marshal(&internalv1.Descriptor{
		Kind: &internalv1.Descriptor_Table{Table: &internalv1.TableDescriptor{
			Columns: []*internalv1.ColumnDescriptor{
				{Id: 1, Name: "id", Type: int64Type},
				{Id: 2, Name: "k", Type: int64Type},
			},
			PrimaryKey:      &internalv1.PrimaryKeyDescriptor{ConstraintId: 1, Name: "pk", ColumnIds: []uint32{1}},
			KeyVersion:      uint32(catalog.KeyVersion1),
			MaxColumnId:     2,
			MaxConstraintId: 1,
			MaxIndexId:      1,
			Indexes: []*internalv1.IndexDescriptor{{
				IndexId: 1, ColumnId: 2, KeyVersion: uint32(catalog.KeyVersion1),
				Stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY,
			}},
			PendingDdl: []*internalv1.PendingDdl{{
				JobId:   jb[:],
				Stage:   internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY,
				StopSeq: stopSeq,
				Paused:  paused,
				Op:      &internalv1.PendingDdl_AddIndex{AddIndex: &internalv1.PendingAddIndex{IndexId: 1}},
			}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	desc, err := catalog.DecodeDescriptor(tableID, raw)
	if err != nil {
		t.Fatal(err)
	}
	enc, err := catalog.EncodeDescriptor(desc)
	if err != nil {
		t.Fatal(err)
	}
	return enc
}

// integJobMutations returns a RUNNING and a PAUSED DDL job with their pending
// DDL, and one job in each terminal state.
func integJobMutations(t *testing.T) []logentry.Mutation {
	t.Helper()
	var muts []logentry.Mutation
	for i, job := range []struct {
		status  jobfmt.JobStatus
		pending opt.Val[bool] // the paused flag of the pending DDL
	}{
		{status: jobfmt.StatusRunning{}, pending: opt.Some(false)},
		{status: jobfmt.StatusPaused{}, pending: opt.Some(true)},
		{status: jobfmt.StatusSucceeded{FinishedAt: 1}},
		{status: jobfmt.StatusKilled{FinishedAt: 1}},
		{status: jobfmt.StatusFailed{
			FinishedAt:   opt.Some(ids.EpochMicros(1)),
			Failure:      jobfmt.JobFailure{Reason: reasons.InvalidState, Message: "failed"},
			FailedTenant: opt.None[jobfmt.JobTenantRef](),
		}},
	} {
		jobID, err := ids.ParseJobID(fmt.Sprintf("019512ef-0000-7000-8000-%012d", 600+i))
		if err != nil {
			t.Fatal(err)
		}
		tableID := ids.ObjectID(20 + i)
		const stopSeq = 2
		raw, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
			ID:            jobID,
			Statement:     "START JOB ALTER TABLE t ADD INDEX (k)",
			Status:        job.status,
			ProcessedRows: 3,
			StartedAt:     1,
			StopSeq:       stopSeq,
			Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
			Spec:          jobfmt.DDLJobSpec{NamespaceID: catalog.PublicID, TableID: tableID, CatalogVersion: 1},
		})
		if err != nil {
			t.Fatal(err)
		}
		muts = append(muts, logentry.TablePut{Key: keyspace.JobKey(jobID), Value: raw})
		if paused, ok := job.pending.Get(); ok {
			muts = append(muts, logentry.TablePut{
				Key:   keyspace.DescriptorKey(tableID),
				Value: integPendingTable(t, tableID, jobID, stopSeq, paused),
			})
		}
	}
	return muts
}

func TestBackupCheckAgainstRealBackupRestore(t *testing.T) {
	ctx := t.Context()
	oldID, err := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000501")
	if err != nil {
		t.Fatal(err)
	}
	newID, err := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000502")
	if err != nil {
		t.Fatal(err)
	}
	tBase := backupfmt.UnixNanos(time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC).UnixNano())
	tCut := tBase + backupfmt.UnixNanos(10*time.Second)
	tDeliver := tBase + backupfmt.UnixNanos(12*time.Second)
	tSafe := tBase + backupfmt.UnixNanos(30*time.Second)

	roleKey := append(append([]byte(nil), catalog.RoleSpan().Start...), 'r')
	grantKey := append(append([]byte(nil), catalog.GrantSpan().Start...), 'g')
	tokKey := append(append([]byte(nil), catalog.TokenSpan().Start...), 't')
	issKey := append(append([]byte(nil), catalog.IssuerSpan().Start...), 'i')
	hashKey := append(append([]byte(nil), catalog.TokenHashSpan().Start...), 'h')
	authMuts := []logentry.Mutation{
		logentry.TablePut{Key: roleKey, Value: []byte("role")},
		logentry.TablePut{Key: grantKey, Value: []byte("grant")},
		logentry.TablePut{Key: tokKey, Value: []byte("tok")},
		logentry.TablePut{Key: issKey, Value: []byte("iss")},
		logentry.TablePut{Key: hashKey, Value: []byte("hash")},
	}

	sm65 := integShardMap(65, 1)
	srcTenant := keyspace.ForTenant(1, "snd")
	dstTenant := keyspace.ForTenant(1, "dst")
	evID := [16]byte{1, 3, 5, 7, 9, 11, 13, 15, 2, 4, 6, 8, 10, 12, 14, 16}
	grp := outboxkey.OutboxGroup{Src: srcTenant, Dst: dstTenant, Target: 1}
	pos := outboxkey.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: 1, EmitOrdinal: 0}
	emitHour, ok := outboxkey.OutboxHour(ids.EpochMicros(tCut / 1000))
	if !ok {
		t.Fatal("OutboxHour failed")
	}
	metaKey, err := outboxkey.OutboxEntryKey(grp, pos)
	if err != nil {
		t.Fatal(err)
	}
	metaVal := outboxkey.EncodeOutboxEntry(outboxkey.OutboxEntry{
		EventID: evID, EmittedAtMicros: ids.EpochMicros(tCut / 1000), EmitHour: emitHour,
	})
	payloadKey, err := outboxkey.OutboxPayloadKey(emitHour, grp, pos)
	if err != nil {
		t.Fatal(err)
	}
	payloadVal, err := outboxkey.EncodeOutboxPayload(outboxkey.OutboxPayload{
		EventID: evID, EmittedAtMicros: ids.EpochMicros(tCut / 1000), OriginShardID: shardmap.DataShardID(1), Columns: []byte("msg"),
	})
	if err != nil {
		t.Fatal(err)
	}
	inboxKey, err := outboxkey.InboxDedupEventKey(dstTenant, evID)
	if err != nil {
		t.Fatal(err)
	}

	metaMuts := slices.Concat(authMuts, integJobMutations(t))
	baseMut := map[ids.ShardID][]logentry.Mutation{
		shardmap.MetaID:          metaMuts,
		shardmap.GlobalID:        authMuts,
		shardmap.DataShardID(65): authMuts,
	}
	wal := map[ids.ShardID][]integWALEntry{
		shardmap.DataShardID(1): {{
			meta: backupfmt.WalEntryMeta{LSN: 1, Time: tCut, ShardMapEpoch: 1},
			entry: logentry.Entry{
				LSN: 1, LeaderTime: time.Unix(0, int64(tCut)).UTC(), ShardMapEpoch: 1,
				Mutations: []logentry.Mutation{
					logentry.TablePut{Key: metaKey, Value: metaVal},
					logentry.TablePut{Key: payloadKey, Value: payloadVal},
					logentry.StreamAppend{Stream: 3, Position: 0, Events: [][]byte{[]byte("stream-ev")}},
				},
			},
		}},
		shardmap.DataShardID(2): {{
			meta: backupfmt.WalEntryMeta{LSN: 1, Time: tDeliver, ShardMapEpoch: 1},
			entry: logentry.Entry{
				LSN: 1, LeaderTime: time.Unix(0, int64(tDeliver)).UTC(), ShardMapEpoch: 1,
				Mutations: []logentry.Mutation{logentry.TablePut{Key: inboxKey, Value: []byte{1}}},
			},
		}},
	}
	store, objs := buildIntegArchive(t, oldID, sm65, baseMut, wal, tBase, tSafe)

	t.Run("exact_cut_65_shards_and_outbox", func(t *testing.T) {
		mem := vfs.NewMem()
		rdir := "/restored/exact"
		res, err := backup.Restore(ctx, backup.RestoreOptions{
			FS: mem, Store: store, DataDir: rdir,
			ToTime:  opt.Some(time.Unix(0, int64(tCut)).UTC()),
			NewDBID: opt.Some(newID),
		})
		if err != nil {
			t.Fatalf("backup.Restore: %v", err)
		}
		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs, RestoredFS: mem, RestoredDir: rdir,
			Target: opt.Some(tCut), NewHistory: res.DatabaseHistory, Mode: backupcheck.ModeRestore{}, Findings: f,
		}); err != nil {
			t.Fatal(err)
		}
		if vs := f.Violations(); len(vs) != 0 {
			t.Fatalf("unexpected violations: %+v", vs)
		}
		scenes := f.Scenes()
		for _, want := range []string{
			backupcheck.SceneRestoreExactCut,
			backupcheck.SceneRestoreOver64Shards,
			backupcheck.SceneRestoreOutboxCausal,
		} {
			if scenes[want] == 0 {
				t.Errorf("scene %q not recorded: %+v", want, scenes)
			}
		}
	})

	t.Run("quiesced", func(t *testing.T) {
		mem := vfs.NewMem()
		rdir := "/restored/quiesced"
		res, err := backup.Restore(ctx, backup.RestoreOptions{
			FS: mem, Store: store, DataDir: rdir,
			ToTime:  opt.Some(time.Unix(0, int64(tCut)).UTC()),
			Quiesce: true,
			NewDBID: opt.Some(newID),
		})
		if err != nil {
			t.Fatalf("backup.Restore --quiesce: %v", err)
		}
		pausedAt := ids.EpochMicrosOf(time.Unix(0, int64(tCut)).UTC())
		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs, RestoredFS: mem, RestoredDir: rdir,
			Target: opt.Some(tCut), NewHistory: res.DatabaseHistory, Mode: backupcheck.ModeRestoreQuiesced{PausedAt: pausedAt}, Findings: f,
		}); err != nil {
			t.Fatal(err)
		}
		if vs := f.Violations(); len(vs) != 0 {
			t.Fatalf("unexpected violations: %+v", vs)
		}
		if f.Scenes()[backupcheck.SceneRestoreQuiesced] == 0 {
			t.Fatalf("expected %s recorded", backupcheck.SceneRestoreQuiesced)
		}
	})

	t.Run("clone", func(t *testing.T) {
		cloneStore, cloneObjs := buildIntegArchive(t, oldID, integShardMap(2, 1), map[ids.ShardID][]logentry.Mutation{
			shardmap.MetaID:         metaMuts,
			shardmap.GlobalID:       authMuts,
			shardmap.DataShardID(1): authMuts,
		}, nil, tBase, tSafe)
		mem := vfs.NewMem()
		cdir := "/restored/clone"
		shards, _ := stageArchiveForClone(t, cloneStore, mem, cdir)
		pausedAt := ids.EpochMicrosOf(time.Unix(0, int64(tSafe)).UTC())
		newHist := testHistoryFromDBID(t, newID, 1)
		if _, err := backup.ApplyPreStartFixup(mem, cdir, shards, newHist, backup.FixupClone{PausedAt: pausedAt}, clock.Real{}); err != nil {
			t.Fatalf("ApplyPreStartFixup(FixupClone): %v", err)
		}
		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: cloneObjs, RestoredFS: mem, RestoredDir: cdir,
			NewHistory: newHist, Mode: backupcheck.ModeClone{PausedAt: pausedAt}, Findings: f,
		}); err != nil {
			t.Fatal(err)
		}
		if vs := f.Violations(); len(vs) != 0 {
			t.Fatalf("unexpected violations: %+v", vs)
		}
		if f.Scenes()[backupcheck.SceneRestoreClone] == 0 {
			t.Fatalf("expected %s recorded", backupcheck.SceneRestoreClone)
		}
	})
}

func TestDMLJobFixupMatchesBackupCheck(t *testing.T) {
	oldID, _ := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000901")
	newID, _ := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000902")
	sm := integShardMap(2, 1)
	tBase := backupfmt.UnixNanos(time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC).UnixNano())
	tSafe := backupfmt.UnixNanos(time.Date(2026, 5, 1, 0, 5, 0, 0, time.UTC).UnixNano())
	pausedAt := ids.EpochMicros(tSafe / 1000)

	const (
		tblLiveA            = ids.ObjectID(50)
		tblLiveB            = ids.ObjectID(51)
		tblPendingDDL       = ids.ObjectID(52)
		tblReserved         = ids.ObjectID(53)
		tblCrossKillPartner = ids.ObjectID(54)
		tblCrossSelf        = ids.ObjectID(55)
		tblOrphanPartner    = ids.ObjectID(56)
		tblDropped          = ids.ObjectID(999)
	)
	tn1Ref := jobfmt.JobTenantRef{TypeID: 1, ID: "t1", TypeName: opt.None[string]()}
	tn2Ref := jobfmt.JobTenantRef{TypeID: 1, ID: "t2", TypeName: opt.None[string]()}
	tn1 := keyspace.ForTenant(1, "t1")
	tn2 := keyspace.ForTenant(1, "t2")
	noTn := keyspace.NoTenant()
	s1 := shardmap.DataShardID(1)
	s2 := shardmap.DataShardID(2)

	makeTable := func(id ids.ObjectID, pending []*internalv1.PendingDdl, indexes []*internalv1.IndexDescriptor, res opt.Val[catalog.DMLSlotReservation]) []byte {
		int64Type := func() *internalv1.ColumnType {
			return &internalv1.ColumnType{Kind: internalv1.TypeKind_TYPE_KIND_INT64}
		}
		raw, err := proto.Marshal(&internalv1.Descriptor{
			Kind: &internalv1.Descriptor_Table{
				Table: &internalv1.TableDescriptor{
					Columns: []*internalv1.ColumnDescriptor{
						{Id: 1, Name: "id", Type: int64Type()},
						{Id: 2, Name: "k1", Type: int64Type()},
					},
					PrimaryKey:      &internalv1.PrimaryKeyDescriptor{ConstraintId: 1, Name: "pk", ColumnIds: []uint32{1}},
					KeyVersion:      uint32(catalog.KeyVersion1),
					MaxColumnId:     2,
					MaxConstraintId: 1,
					MaxIndexId:      uint32(len(indexes)),
					Indexes:         indexes,
					PendingDdl:      pending,
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		dec, err := catalog.DecodeDescriptor(id, raw)
		if err != nil {
			t.Fatal(err)
		}
		tbl := dec.(*catalog.Table).Clone()
		tbl.DMLReservation = res
		out, err := catalog.EncodeDescriptor(tbl)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	makeDML := func(idHex string, scope jobfmt.DMLScope, stmt jobfmt.DMLStatement, target ids.ObjectID, status jobfmt.JobStatus, rows uint64, stopSeq uint64) (jobfmt.JobRecord, []byte) {
		jid, err := ids.ParseJobID(idHex)
		if err != nil {
			t.Fatal(err)
		}
		rec := jobfmt.JobRecord{
			ID:            jid,
			Statement:     "",
			Status:        status,
			ProcessedRows: rows,
			StartedAt:     ids.EpochMicros(tBase / 1000),
			StopSeq:       stopSeq,
			Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
			Spec:          jobfmt.DMLJobSpec{Scope: scope, Statement: stmt, TargetNamespaceID: opt.None[ids.ObjectID](), TargetTableID: target, FrozenNow: ids.EpochMicros(tBase / 1000)},
		}
		enc, err := jobfmt.EncodeJobRecord(rec)
		if err != nil {
			t.Fatal(err)
		}
		return rec, enc
	}
	mustBytes := func(fn func() ([]byte, error)) []byte {
		b, err := fn()
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	mustLease := func(ep ids.LeaseEpoch) []byte {
		b, err := keyspace.EncodeTableJobLeaseEpoch(ep)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}

	ddlID, err := ids.ParseJobID("019512ef-0000-7000-8000-000000007001")
	if err != nil {
		t.Fatal(err)
	}
	ddlIDBytes := ddlID.Bytes()
	rawDDL, err := jobfmt.EncodeJobRecord(jobfmt.JobRecord{
		ID:            ddlID,
		Statement:     "START JOB ALTER TABLE t ADD INDEX (k1)",
		Status:        jobfmt.StatusRunning{},
		ProcessedRows: 3,
		StartedAt:     ids.EpochMicros(tBase / 1000),
		StopSeq:       1,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec:          jobfmt.DDLJobSpec{NamespaceID: catalog.PublicID, TableID: tblPendingDDL, CatalogVersion: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	crossFail, rawCrossFail := makeDML("019512ef-0000-7000-8000-000000007002", jobfmt.DMLCrossTenant{}, jobfmt.DMLUpdate{}, tblReserved, jobfmt.StatusFailed{
		FinishedAt:   opt.None[ids.EpochMicros](),
		Failure:      jobfmt.JobFailure{Reason: reasons.TenantFenced, Message: "fenced"},
		FailedTenant: opt.Some(tn1Ref),
	}, 10, 2)
	crossKill, rawCrossKill := makeDML("019512ef-0000-7000-8000-000000007003", jobfmt.DMLCrossTenant{}, jobfmt.DMLInsertSelect{Source: tblDropped, SourceNamespaceID: opt.None[ids.ObjectID](), HasConflictUpdate: false}, tblCrossKillPartner, jobfmt.StatusRunning{}, 12, 3)
	crossSelf, rawCrossSelf := makeDML("019512ef-0000-7000-8000-000000007004", jobfmt.DMLCrossTenant{}, jobfmt.DMLInsertSelect{Source: tblCrossSelf, SourceNamespaceID: opt.None[ids.ObjectID](), HasConflictUpdate: false}, tblCrossSelf, jobfmt.StatusRunning{}, 14, 1)

	crossKillOrphanPartner, rawCrossKillOrphanPartner := makeDML("019512ef-0000-7000-8000-000000007006", jobfmt.DMLCrossTenant{}, jobfmt.DMLInsertSelect{Source: tblDropped, SourceNamespaceID: opt.None[ids.ObjectID](), HasConflictUpdate: false}, tblOrphanPartner, jobfmt.StatusRunning{}, 16, 1)
	// orphanID holds a reservation on a partner of a doomed job, and has no job record.
	orphanID, err := ids.ParseJobID("019512ef-0000-7000-8000-00000000700f")
	if err != nil {
		t.Fatal(err)
	}
	orphanRes := opt.Some(catalog.DMLSlotReservation{JobID: orphanID, StopSeq: 9, Paused: false})
	gRunDDL, rawGRunDDL := makeDML("019512ef-0000-7000-8000-000000007101", jobfmt.DMLGlobal{LeaseEpoch: 6}, jobfmt.DMLUpdate{}, tblPendingDDL, jobfmt.StatusRunning{}, 1, 0)
	t1Run, rawT1Run := makeDML("019512ef-0000-7000-8000-000000007201", jobfmt.DMLSingleTenant{Tenant: tn1Ref, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 5, CredentialTenantBound: false}, jobfmt.DMLUpdate{}, tblLiveA, jobfmt.StatusRunning{}, 2, 0)
	t1FailDual, rawT1FailDual := makeDML("019512ef-0000-7000-8000-000000007202", jobfmt.DMLSingleTenant{Tenant: tn1Ref, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 7, CredentialTenantBound: false}, jobfmt.DMLInsertSelect{Source: tblLiveB, SourceNamespaceID: opt.None[ids.ObjectID](), HasConflictUpdate: false}, tblLiveA, jobfmt.StatusFailed{
		FinishedAt:   opt.None[ids.EpochMicros](),
		Failure:      jobfmt.JobFailure{Reason: reasons.InvalidState, Message: "failed"},
		FailedTenant: opt.None[jobfmt.JobTenantRef](),
	}, 3, 1)
	t2Paused, rawT2Paused := makeDML("019512ef-0000-7000-8000-000000007203", jobfmt.DMLSingleTenant{Tenant: tn2Ref, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 3, CredentialTenantBound: false}, jobfmt.DMLDelete{}, tblLiveA, jobfmt.StatusPaused{}, 4, 2)
	t2KillDropped, rawT2KillDropped := makeDML("019512ef-0000-7000-8000-000000007204", jobfmt.DMLSingleTenant{Tenant: tn2Ref, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 99, CredentialTenantBound: false}, jobfmt.DMLInsertSelect{Source: tblDropped, SourceNamespaceID: opt.None[ids.ObjectID](), HasConflictUpdate: false}, tblLiveA, jobfmt.StatusRunning{}, 5, 1)
	t1KillReserved, rawT1KillReserved := makeDML("019512ef-0000-7000-8000-000000007205", jobfmt.DMLSingleTenant{Tenant: tn1Ref, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 88, CredentialTenantBound: false}, jobfmt.DMLUpdate{}, tblReserved, jobfmt.StatusRunning{}, 6, 4)
	t1RunCrossKillPartner, rawT1RunCrossKillPartner := makeDML("019512ef-0000-7000-8000-000000007206", jobfmt.DMLSingleTenant{Tenant: tn1Ref, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 11, CredentialTenantBound: false}, jobfmt.DMLUpdate{}, tblCrossKillPartner, jobfmt.StatusRunning{}, 8, 1)
	// Same tenant as t1FailDual (7202, epoch 7) with a higher job ID so epoch 7 is scanned before epoch 3.
	t1PausedLowEpoch, rawT1PausedLowEpoch := makeDML("019512ef-0000-7000-8000-000000007207", jobfmt.DMLSingleTenant{Tenant: tn1Ref, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 3, CredentialTenantBound: false}, jobfmt.DMLUpdate{}, tblLiveA, jobfmt.StatusPaused{}, 9, 2)
	t1KillOrphanRes, rawT1KillOrphanRes := makeDML("019512ef-0000-7000-8000-000000007208", jobfmt.DMLSingleTenant{Tenant: tn1Ref, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 66, CredentialTenantBound: false}, jobfmt.DMLUpdate{}, tblOrphanPartner, jobfmt.StatusRunning{}, 10, 1)
	s2Paused, rawS2Paused := makeDML("019512ef-0000-7000-8000-000000007301", jobfmt.DMLSingleTenant{Tenant: tn1Ref, Registration: jobfmt.DMLRegistrationUnbound{}, LeaseEpoch: 4, CredentialTenantBound: false}, jobfmt.DMLUpdate{}, tblLiveA, jobfmt.StatusPaused{}, 7, 1)

	payload, err := jobfmt.EncodeDMLExecPayload(jobfmt.DMLExecPayload{RawSQL: "UPDATE t SET k1 = 1", Params: nil, ReferencedTableIDs: nil})
	if err != nil {
		t.Fatal(err)
	}
	cursor, err := jobfmt.EncodeJobRowCursor(jobfmt.JobRowCursor{StopSeq: 1, ProcessedRows: 77, PrimaryKey: []byte{0x01}})
	if err != nil {
		t.Fatal(err)
	}
	stmt, err := jobfmt.EncodeJobStatement(jobfmt.JobStatement{Statement: "UPDATE t SET k1 = 1"})
	if err != nil {
		t.Fatal(err)
	}

	store, objs := buildIntegArchive(t, oldID, sm, map[ids.ShardID][]logentry.Mutation{
		shardmap.MetaID: {
			logentry.TablePut{Key: keyspace.DescriptorKey(tblLiveA), Value: makeTable(tblLiveA, nil, nil, opt.None[catalog.DMLSlotReservation]())},
			logentry.TablePut{Key: keyspace.DescriptorKey(tblLiveB), Value: makeTable(tblLiveB, nil, nil, opt.None[catalog.DMLSlotReservation]())},
			logentry.TablePut{Key: keyspace.DescriptorKey(tblPendingDDL), Value: makeTable(tblPendingDDL,
				[]*internalv1.PendingDdl{{JobId: ddlIDBytes[:], Stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY, StopSeq: 1, Paused: false, Op: &internalv1.PendingDdl_AddIndex{AddIndex: &internalv1.PendingAddIndex{IndexId: 1}}}},
				[]*internalv1.IndexDescriptor{{IndexId: 1, ColumnId: 2, KeyVersion: uint32(catalog.KeyVersion1), Stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY}},
				opt.None[catalog.DMLSlotReservation](),
			)},
			logentry.TablePut{Key: keyspace.DescriptorKey(tblReserved), Value: makeTable(tblReserved, nil, nil, opt.Some(catalog.DMLSlotReservation{JobID: crossFail.ID, StopSeq: 2, Paused: false}))},
			logentry.TablePut{Key: keyspace.DescriptorKey(tblCrossKillPartner), Value: makeTable(tblCrossKillPartner, nil, nil, opt.Some(catalog.DMLSlotReservation{JobID: crossKill.ID, StopSeq: 3, Paused: false}))},
			logentry.TablePut{Key: keyspace.DescriptorKey(tblCrossSelf), Value: makeTable(tblCrossSelf, nil, nil, opt.Some(catalog.DMLSlotReservation{JobID: crossSelf.ID, StopSeq: 1, Paused: false}))},
			logentry.TablePut{Key: keyspace.JobKey(ddlID), Value: rawDDL},
			logentry.TablePut{Key: keyspace.JobKey(crossFail.ID), Value: rawCrossFail},
			logentry.TablePut{Key: keyspace.JobKey(crossKill.ID), Value: rawCrossKill},
			logentry.TablePut{Key: keyspace.JobKey(crossSelf.ID), Value: rawCrossSelf},
			logentry.TablePut{Key: keyspace.DescriptorKey(tblOrphanPartner), Value: makeTable(tblOrphanPartner, nil, nil, orphanRes)},
			logentry.TablePut{Key: keyspace.JobKey(crossKillOrphanPartner.ID), Value: rawCrossKillOrphanPartner},
			logentry.TablePut{Key: mustBytes(func() ([]byte, error) { return keyspace.JobPayloadKey(noTn, crossKill.ID) }), Value: payload},
			logentry.TablePut{Key: mustBytes(func() ([]byte, error) { return keyspace.JobStatementKey(noTn, crossKill.ID) }), Value: stmt},
			logentry.TablePut{Key: keyspace.TableJobLeaseKey(tblLiveA, s1), Value: mustLease(1)},
			logentry.TablePut{Key: keyspace.TableJobLeaseKey(tblCrossKillPartner, s1), Value: mustLease(11)},
			logentry.TablePut{Key: keyspace.TableJobLeaseKey(tblReserved, s1), Value: mustLease(88)},
			logentry.TablePut{Key: keyspace.TableJobLeaseKey(tblLiveA, s2), Value: mustLease(4)},
			logentry.TablePut{Key: keyspace.TableJobLeaseKey(tblDropped, s1), Value: mustLease(99)},
		},
		shardmap.GlobalID: {
			logentry.TablePut{Key: mustBytes(func() ([]byte, error) { return keyspace.ActiveDmlJobKey(noTn, gRunDDL.ID) }), Value: rawGRunDDL},
			logentry.TablePut{Key: mustBytes(func() ([]byte, error) { return keyspace.JobPayloadKey(noTn, gRunDDL.ID) }), Value: payload},
			logentry.TablePut{Key: mustBytes(func() ([]byte, error) { return keyspace.JobStatementKey(noTn, gRunDDL.ID) }), Value: stmt},
		},
		s1: {
			logentry.TablePut{Key: mustBytes(func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, t1Run.ID) }), Value: rawT1Run},
			logentry.TablePut{Key: mustBytes(func() ([]byte, error) { return keyspace.JobPayloadKey(tn1, t1Run.ID) }), Value: payload},
			logentry.TablePut{Key: mustBytes(func() ([]byte, error) { return keyspace.JobStatementKey(tn1, t1Run.ID) }), Value: stmt},
			logentry.TablePut{Key: mustBytes(func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, t1FailDual.ID) }), Value: rawT1FailDual},
			logentry.TablePut{Key: mustBytes(func() ([]byte, error) { return keyspace.JobPayloadKey(tn1, t1FailDual.ID) }), Value: payload},
			logentry.TablePut{Key: mustBytes(func() ([]byte, error) { return keyspace.JobStatementKey(tn1, t1FailDual.ID) }), Value: stmt},
			logentry.TablePut{Key: mustBytes(func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn2, t2Paused.ID) }), Value: rawT2Paused},
			logentry.TablePut{Key: mustBytes(func() ([]byte, error) { return keyspace.JobPayloadKey(tn2, t2Paused.ID) }), Value: payload},
			logentry.TablePut{Key: mustBytes(func() ([]byte, error) { return keyspace.JobStatementKey(tn2, t2Paused.ID) }), Value: stmt},
			logentry.TablePut{Key: mustBytes(func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn2, t2KillDropped.ID) }), Value: rawT2KillDropped},
			logentry.TablePut{Key: mustBytes(func() ([]byte, error) { return keyspace.JobPayloadKey(tn2, t2KillDropped.ID) }), Value: payload},
			logentry.TablePut{Key: mustBytes(func() ([]byte, error) { return keyspace.JobRowCursorKey(tn2, t2KillDropped.ID) }), Value: cursor},
			logentry.TablePut{Key: mustBytes(func() ([]byte, error) { return keyspace.JobStatementKey(tn2, t2KillDropped.ID) }), Value: stmt},
			logentry.TablePut{Key: mustBytes(func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, t1KillReserved.ID) }), Value: rawT1KillReserved},
			logentry.TablePut{Key: mustBytes(func() ([]byte, error) { return keyspace.JobPayloadKey(tn1, t1KillReserved.ID) }), Value: payload},
			logentry.TablePut{Key: mustBytes(func() ([]byte, error) { return keyspace.JobStatementKey(tn1, t1KillReserved.ID) }), Value: stmt},
			logentry.TablePut{Key: mustBytes(func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, t1RunCrossKillPartner.ID) }), Value: rawT1RunCrossKillPartner},
			logentry.TablePut{Key: mustBytes(func() ([]byte, error) { return keyspace.JobPayloadKey(tn1, t1RunCrossKillPartner.ID) }), Value: payload},
			logentry.TablePut{Key: mustBytes(func() ([]byte, error) { return keyspace.JobStatementKey(tn1, t1RunCrossKillPartner.ID) }), Value: stmt},
			logentry.TablePut{Key: mustBytes(func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, t1PausedLowEpoch.ID) }), Value: rawT1PausedLowEpoch},
			logentry.TablePut{Key: mustBytes(func() ([]byte, error) { return keyspace.JobPayloadKey(tn1, t1PausedLowEpoch.ID) }), Value: payload},
			logentry.TablePut{Key: mustBytes(func() ([]byte, error) { return keyspace.JobStatementKey(tn1, t1PausedLowEpoch.ID) }), Value: stmt},
			logentry.TablePut{Key: mustBytes(func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, t1KillOrphanRes.ID) }), Value: rawT1KillOrphanRes},
		},
		s2: {
			logentry.TablePut{Key: mustBytes(func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, s2Paused.ID) }), Value: rawS2Paused},
			logentry.TablePut{Key: mustBytes(func() ([]byte, error) { return keyspace.JobPayloadKey(tn1, s2Paused.ID) }), Value: payload},
			logentry.TablePut{Key: mustBytes(func() ([]byte, error) { return keyspace.JobStatementKey(tn1, s2Paused.ID) }), Value: stmt},
		},
	}, nil, tBase, tSafe)

	for _, tc := range []struct {
		name      string
		fixupMode backup.FixupMode
		checkMode backupcheck.FixupMode
	}{
		{"restore", backup.FixupRestore{}, backupcheck.ModeRestore{}},
		{"restore_quiesced", backup.FixupRestoreQuiesced{PausedAt: pausedAt}, backupcheck.ModeRestoreQuiesced{PausedAt: pausedAt}},
		{"clone", backup.FixupClone{PausedAt: pausedAt}, backupcheck.ModeClone{PausedAt: pausedAt}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := vfs.NewMem()
			dir := "/stage/" + tc.name
			shards, _ := stageArchiveForClone(t, store, mem, dir)
			newHist := testHistoryFromDBID(t, newID, 1)
			if _, err := backup.ApplyPreStartFixup(mem, dir, shards, newHist, tc.fixupMode, clock.Real{}); err != nil {
				t.Fatalf("ApplyPreStartFixup: %v", err)
			}
			f := checkcore.NewFindings(nil, nil)
			if err := backupcheck.CheckRestore(backupcheck.Input{
				ArchiveObjects: objs, RestoredFS: mem, RestoredDir: dir, NewHistory: newHist, Mode: tc.checkMode, Findings: f,
			}); err != nil {
				t.Fatal(err)
			}
			if vs := f.Violations(); len(vs) != 0 {
				t.Fatalf("backupcheck violations = %+v", vs)
			}

			// Directly assert key survival, max-epoch lease, and self-INSERT...SELECT pause
			// so matching regressions in both code and oracle still fail.
			ex := background.New(background.Options{Clock: clock.Real{}, Stepped: true})
			defer func() {
				if err := ex.Close(); err != nil {
					t.Fatal(err)
				}
			}()
			openView := func(sid ids.ShardID) (*statemachine.Machine, *statemachine.View) {
				m, oerr := statemachine.Open(mem, filepath.Join(dir, "shards", string(sid)), statemachine.Options{
					CatalogOnly: sid == shardmap.MetaID,
					Tables:      kv.Options{Clock: clock.Real{}, Executor: ex},
				})
				if oerr != nil {
					t.Fatal(oerr)
				}
				v, verr := m.Views().View()
				if verr != nil {
					t.Fatal(verr)
				}
				return m, v
			}
			mm, mv := openView(shardmap.MetaID)
			for _, ltc := range []struct {
				tbl  ids.ObjectID
				want ids.LeaseEpoch
			}{
				{tblCrossKillPartner, 11},
				{tblLiveA, 7},
			} {
				rawLease, found, gerr := mv.Get(keyspace.TableJobLeaseKey(ltc.tbl, s1))
				if gerr != nil || !found {
					t.Fatalf("lease (%d, %s) missing: found=%v err=%v", ltc.tbl, s1, found, gerr)
				}
				if got, derr := keyspace.DecodeTableJobLeaseEpoch(rawLease); derr != nil || got != ltc.want {
					t.Fatalf("lease (%d, %s) = (%d, %v), want %d", ltc.tbl, s1, got, derr, ltc.want)
				}
			}
			rawSelfJob, found, gerr := mv.Get(keyspace.JobKey(crossSelf.ID))
			if gerr != nil || !found {
				t.Fatalf("crossSelf job missing: found=%v err=%v", found, gerr)
			}
			selfRec, derr := jobfmt.DecodeJobRecord(rawSelfJob)
			if derr != nil || selfRec.State() != jobfmt.JobStatePaused || selfRec.StopSeq != 2 {
				t.Fatalf("crossSelf = (%s, stop_seq=%d, err=%v), want (PAUSED, 2)", selfRec.State(), selfRec.StopSeq, derr)
			}
			selfDesc, found, derr := catalog.Get(mv.Get).Descriptor(tblCrossSelf)
			if derr != nil || !found {
				t.Fatalf("tblCrossSelf missing: found=%v err=%v", found, derr)
			}
			wantSelfRes := opt.Some(catalog.DMLSlotReservation{JobID: crossSelf.ID, StopSeq: 2, Paused: true})
			if got := selfDesc.(*catalog.Table).DMLReservation; got != wantSelfRes {
				t.Fatalf("tblCrossSelf DMLReservation = %+v, want %+v", got, wantSelfRes)
			}
			orphanDesc, found, derr := catalog.Get(mv.Get).Descriptor(tblOrphanPartner)
			if derr != nil || !found {
				t.Fatalf("tblOrphanPartner missing: found=%v err=%v", found, derr)
			}
			if got := orphanDesc.(*catalog.Table).DMLReservation; got != orphanRes {
				t.Fatalf("tblOrphanPartner DMLReservation = %+v, want %+v", got, orphanRes)
			}
			rawDoomed, found, gerr := mv.Get(keyspace.JobKey(crossKillOrphanPartner.ID))
			if gerr != nil || !found {
				t.Fatalf("crossKillOrphanPartner job missing: found=%v err=%v", found, gerr)
			}
			if doomed, derr := jobfmt.DecodeJobRecord(rawDoomed); derr != nil || doomed.State() != jobfmt.JobStateKilled {
				t.Fatalf("crossKillOrphanPartner = (%+v, %v), want KILLED", doomed, derr)
			}
			if _, found, gerr := mv.Get(keyspace.TableJobLeaseKey(tblOrphanPartner, s1)); gerr != nil || found {
				t.Fatalf("lease (%d, %s): found=%v err=%v, want absent", tblOrphanPartner, s1, found, gerr)
			}
			if err := mv.Close(); err != nil {
				t.Fatal(err)
			}
			if err := mm.Close(); err != nil {
				t.Fatal(err)
			}

			m1, v1 := openView(s1)
			rawPartner, found, gerr := v1.Get(mustBytes(func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, t1RunCrossKillPartner.ID) }))
			if gerr != nil || !found {
				t.Fatalf("t1RunCrossKillPartner 0x2a missing: found=%v err=%v", found, gerr)
			}
			partnerRec, derr := jobfmt.DecodeJobRecord(rawPartner)
			if derr != nil || partnerRec.State() != jobfmt.JobStatePaused || partnerRec.StopSeq != 2 {
				t.Fatalf("t1RunCrossKillPartner = (%s, stop_seq=%d, err=%v), want (PAUSED, 2)", partnerRec.State(), partnerRec.StopSeq, derr)
			}
			if _, found, gerr := v1.Get(mustBytes(func() ([]byte, error) { return keyspace.ActiveDmlJobKey(tn1, t1KillOrphanRes.ID) })); gerr != nil || found {
				t.Fatalf("t1KillOrphanRes 0x2a: found=%v err=%v, want absent", found, gerr)
			}
			rawOrphanSummary, found, gerr := v1.Get(mustBytes(func() ([]byte, error) { return keyspace.TenantJobKey(tn1, t1KillOrphanRes.ID) }))
			if gerr != nil || !found {
				t.Fatalf("t1KillOrphanRes summary missing: found=%v err=%v", found, gerr)
			}
			if rec, derr := jobfmt.DecodeJobRecord(rawOrphanSummary); derr != nil || rec.State() != jobfmt.JobStateKilled {
				t.Fatalf("t1KillOrphanRes = (%+v, %v), want KILLED", rec, derr)
			}
			if err := v1.Close(); err != nil {
				t.Fatal(err)
			}
			if err := m1.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}

	t.Run("meta_dml_stop_seq_exhausted", func(t *testing.T) {
		exhausted, rawExhausted := makeDML("019512ef-0000-7000-8000-000000007005", jobfmt.DMLCrossTenant{}, jobfmt.DMLUpdate{}, tblLiveA, jobfmt.StatusRunning{}, 0, math.MaxUint64)
		exStore, exObjs := buildIntegArchive(t, oldID, sm, map[ids.ShardID][]logentry.Mutation{
			shardmap.MetaID: {
				logentry.TablePut{Key: keyspace.DescriptorKey(tblLiveA), Value: makeTable(tblLiveA, nil, nil, opt.Some(catalog.DMLSlotReservation{JobID: exhausted.ID, StopSeq: math.MaxUint64, Paused: false}))},
				logentry.TablePut{Key: keyspace.JobKey(exhausted.ID), Value: rawExhausted},
			},
		}, nil, tBase, tSafe)
		mem := vfs.NewMem()
		dir := "/stage/meta_dml_stop_seq_exhausted"
		shards, _ := stageArchiveForClone(t, exStore, mem, dir)
		newHist := testHistoryFromDBID(t, newID, 1)
		if _, err := backup.ApplyPreStartFixup(mem, dir, shards, newHist, backup.FixupRestore{}, clock.Real{}); err == nil || !strings.Contains(err.Error(), "stop_seq exhausted") {
			t.Fatalf("ApplyPreStartFixup err = %v, want substring %q", err, "stop_seq exhausted")
		}
		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: exObjs, RestoredFS: mem, RestoredDir: dir, NewHistory: newHist, Mode: backupcheck.ModeRestore{}, Findings: f,
		}); err != nil {
			t.Fatal(err)
		}
		var msgs []string
		for _, v := range f.Violations() {
			msgs = append(msgs, v.Message)
		}
		if got := strings.Join(msgs, "\n"); !strings.Contains(got, "stop_seq exhausted") {
			t.Fatalf("violations = %q, want substring %q", got, "stop_seq exhausted")
		}
	})
}
