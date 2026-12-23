package backup

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"hash/crc32"
	"io"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

type synthWALEntry struct {
	meta  backupfmt.WalEntryMeta
	entry logentry.Entry
}

func makeShardMap(tenants int, epoch ids.ShardMapEpoch) shardmap.Map {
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

func populateArchive(
	t *testing.T,
	store objstore.Store,
	dbID ids.DatabaseID,
	sm shardmap.Map,
	baseMut map[ids.ShardID][]logentry.Mutation,
	walByShard map[ids.ShardID][]synthWALEntry,
	tBase, tSafe backupfmt.UnixNanos,
) {
	t.Helper()
	ctx := t.Context()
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
	rawID := dbID.Bytes()
	shards := append([]ids.ShardID{shardmap.MetaID, shardmap.GlobalID}, sm.ActiveTenantShards()...)
	var wms []backupfmt.ShardWatermark

	for _, sid := range shards {
		mem := vfs.NewMem()
		m, err := statemachine.Open(mem, string(sid), statemachine.Options{
			CatalogOnly: sid == shardmap.MetaID,
			Tables:      kv.Options{Clock: clk, Executor: ex},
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
			if err := store.Put(ctx, objKey, env); err != nil {
				t.Fatal(err)
			}
			bfiles = append(bfiles, backupfmt.BaseFile{
				Path: f.Path, SHA256: sum, Size: uint64(len(data)), CRC32C: crc32.Checksum(data, crc32cTable),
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
		if err := store.Put(ctx, mKey, mEnv); err != nil {
			t.Fatal(err)
		}

		shipped := baseLSN
		for _, we := range walByShard[sid] {
			enc, err := logentry.EncodeEntry(we.entry)
			if err != nil {
				t.Fatal(err)
			}
			frame, err := EncodeWALFrame(nil, we.meta, enc)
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
			if err := store.Put(ctx, wKey, wEnv); err != nil {
				t.Fatal(err)
			}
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
	wmEnv, err := backupfmt.EncodeEnvelope(dbID, wmPayload)
	if err != nil {
		t.Fatal(err)
	}
	wmKey, err := backupfmt.WatermarksKey(writer)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(ctx, wmKey, wmEnv); err != nil {
		t.Fatal(err)
	}
	mPayload, err := backupfmt.EncodeMarker(backupfmt.Marker{DatabaseID: dbID, CreatedAt: tBase})
	if err != nil {
		t.Fatal(err)
	}
	mEnv, err := backupfmt.EncodeEnvelope(dbID, mPayload)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.PutExclusive(ctx, backupfmt.MarkerKey(), mEnv); err != nil && !errors.Is(err, objstore.ErrAlreadyExists) {
		t.Fatal(err)
	}
}

func TestOpenSnapshotReaderAndValidationErrors(t *testing.T) {
	ctx := t.Context()
	db1, err := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000001")
	if err != nil {
		t.Fatal(err)
	}
	db2, err := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000002")
	if err != nil {
		t.Fatal(err)
	}
	sm := makeShardMap(2, 1)
	tBase := backupfmt.UnixNanos(time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC).UnixNano())
	t1 := tBase + backupfmt.UnixNanos(10*time.Second)
	t2 := tBase + backupfmt.UnixNanos(20*time.Second)
	tSafe := tBase + backupfmt.UnixNanos(30*time.Second)

	t.Run("mixed_database_ids_lists_all_windows", func(t *testing.T) {
		store := objstore.NewMem()
		populateArchive(t, store, db1, sm, nil, nil, tBase, tSafe)
		// Add a second DB's watermark and base manifest.
		sm2 := makeShardMap(1, 1)
		s2 := objstore.NewMem()
		populateArchive(t, s2, db2, sm2, nil, nil, t1, t2)
		objs, err := s2.List(ctx, "")
		if err != nil {
			t.Fatal(err)
		}
		for _, o := range objs {
			if o.Key == backupfmt.MarkerKey() {
				continue
			}
			b, err := s2.Get(ctx, o.Key)
			if err != nil {
				t.Fatal(err)
			}
			if strings.HasPrefix(o.Key.String(), "watermarks/") {
				w2, _ := backupfmt.ParseWriterID("other")
				k2, _ := backupfmt.WatermarksKey(w2)
				if err := store.Put(ctx, k2, b); err != nil {
					t.Fatal(err)
				}
				continue
			}
			if err := store.Put(ctx, o.Key, b); err != nil {
				t.Fatal(err)
			}
		}
		_, err = OpenSnapshotReader(ctx, store)
		mixed, ok := errors.AsType[*MixedDatabaseIDsError](err)
		if !ok {
			t.Fatalf("err = %v, want *MixedDatabaseIDsError", err)
		}
		if len(mixed.Databases) != 2 || !strings.Contains(err.Error(), db1.String()) || !strings.Contains(err.Error(), db2.String()) {
			t.Fatalf("MixedDatabaseIDsError = %q, want both IDs", err.Error())
		}
	})

	t.Run("lsn_gap_and_adjacent_timestamps", func(t *testing.T) {
		store := objstore.NewMem()
		wal := map[ids.ShardID][]synthWALEntry{
			shardmap.GlobalID: {
				{
					meta:  backupfmt.WalEntryMeta{LSN: 1, Time: t1, ShardMapEpoch: 1},
					entry: logentry.Entry{LSN: 1, LeaderTime: time.Unix(0, int64(t1)).UTC(), ShardMapEpoch: 1},
				},
				{
					meta:  backupfmt.WalEntryMeta{LSN: 3, Time: t2, ShardMapEpoch: 1},
					entry: logentry.Entry{LSN: 3, LeaderTime: time.Unix(0, int64(t2)).UTC(), ShardMapEpoch: 1},
				},
			},
		}
		populateArchive(t, store, db1, sm, nil, wal, tBase, tSafe)
		_, err := Restore(ctx, RestoreOptions{FS: vfs.NewMem(), Store: store, DataDir: "/out"})
		gap, ok := errors.AsType[*LSNGapError](err)
		if !ok {
			t.Fatalf("err = %v, want *LSNGapError", err)
		}
		if gap.MissingFirst != 2 || gap.MissingLast != 2 || !gap.PrevTime.IsSome() || !gap.NextTime.IsSome() {
			t.Fatalf("unexpected gap error: %+v (%v)", gap, err)
		}
	})

	t.Run("crc_flip_names_file_and_offset", func(t *testing.T) {
		store := objstore.NewMem()
		wal := map[ids.ShardID][]synthWALEntry{
			shardmap.GlobalID: {{
				meta:  backupfmt.WalEntryMeta{LSN: 1, Time: t1, ShardMapEpoch: 1},
				entry: logentry.Entry{LSN: 1, LeaderTime: time.Unix(0, int64(t1)).UTC(), ShardMapEpoch: 1},
			}},
		}
		populateArchive(t, store, db1, sm, nil, wal, tBase, tSafe)
		wKey, err := backupfmt.WalSegmentKey(shardmap.GlobalID, 1, 1)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := store.Get(ctx, wKey)
		if err != nil {
			t.Fatal(err)
		}
		raw[backupfmt.EnvelopeHeaderSize] ^= 0xff
		if err := store.Put(ctx, wKey, raw); err != nil {
			t.Fatal(err)
		}
		_, err = Restore(ctx, RestoreOptions{FS: vfs.NewMem(), Store: store, DataDir: "/out"})
		aerr, ok := errors.AsType[*ArchiveError](err)
		if !ok || !aerr.Offset.IsSome() || !strings.Contains(err.Error(), wKey.String()) {
			t.Fatalf("err = %v, want *ArchiveError naming %s and offset", err, wKey)
		}
	})

	t.Run("unknown_envelope_version_before_touching_datadir", func(t *testing.T) {
		store := objstore.NewMem()
		populateArchive(t, store, db1, sm, nil, nil, tBase, tSafe)
		raw, err := store.Get(ctx, backupfmt.MarkerKey())
		if err != nil {
			t.Fatal(err)
		}
		raw[8] = 99
		// Recompute header CRC so version check triggers specifically.
		crc := crc32.Checksum(raw[0:28], crc32cTable)
		raw[28], raw[29], raw[30], raw[31] = byte(crc), byte(crc>>8), byte(crc>>16), byte(crc>>24)
		if err := store.Put(ctx, backupfmt.MarkerKey(), raw); err != nil {
			t.Fatal(err)
		}
		mem := vfs.NewMem()
		_, err = Restore(ctx, RestoreOptions{FS: mem, Store: store, DataDir: "/never/created"})
		if err == nil || !strings.Contains(err.Error(), "unsupported version") {
			t.Fatalf("err = %v, want unsupported version", err)
		}
		if _, serr := mem.Stat("/never"); serr == nil {
			t.Fatal("Restore created parent directory despite unsupported version")
		}
	})

	t.Run("range_rejects_t_safe_and_non_empty_datadir", func(t *testing.T) {
		store := objstore.NewMem()
		populateArchive(t, store, db1, sm, nil, nil, tBase, tSafe)
		mem := vfs.NewMem()
		_, err := Restore(ctx, RestoreOptions{
			FS: mem, Store: store, DataDir: "/out",
			ToTime: opt.Some(time.Unix(0, int64(tSafe)).UTC()),
		})
		if _, ok := errors.AsType[*RangeError](err); !ok {
			t.Fatalf("err at T == T_safe = %v, want *RangeError", err)
		}
		if err := vfs.MkdirAll(mem, "/busy"); err != nil {
			t.Fatal(err)
		}
		fh, err := mem.Create("/busy/keep")
		if err != nil {
			t.Fatal(err)
		}
		if err := fh.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := Restore(ctx, RestoreOptions{FS: mem, Store: store, DataDir: "/busy"}); err == nil || !strings.Contains(err.Error(), "not empty") {
			t.Fatalf("non-empty dataDir err = %v, want not empty", err)
		}
	})
}

func TestRestoreCrossShardFloorsAndFixupModes(t *testing.T) {
	ctx := t.Context()
	oldID, _ := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000021")
	newID, _ := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000022")
	sm := makeShardMap(65, 1)
	tBase := backupfmt.UnixNanos(time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC).UnixNano())
	t1 := tBase + backupfmt.UnixNanos(5*time.Second)
	t2 := tBase + backupfmt.UnixNanos(8*time.Second)
	tSafe := tBase + backupfmt.UnixNanos(20*time.Second)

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
	baseMut := map[ids.ShardID][]logentry.Mutation{
		shardmap.MetaID:          authMuts,
		shardmap.GlobalID:        authMuts,
		shardmap.DataShardID(65): authMuts,
	}
	// Shard 65 at t1 references Global RefLSN=1 committed at t2 > t1.
	wal := map[ids.ShardID][]synthWALEntry{
		shardmap.DataShardID(65): {{
			meta:  backupfmt.WalEntryMeta{LSN: 2, Time: t1, ShardMapEpoch: 1, RefLSN: opt.Some(logentry.LSN(1))},
			entry: logentry.Entry{LSN: 2, LeaderTime: time.Unix(0, int64(t1)).UTC(), ShardMapEpoch: 1, RefLSN: opt.Some(logentry.LSN(1))},
		}},
		shardmap.GlobalID: {{
			meta:  backupfmt.WalEntryMeta{LSN: 1, Time: t2, ShardMapEpoch: 1},
			entry: logentry.Entry{LSN: 1, LeaderTime: time.Unix(0, int64(t2)).UTC(), ShardMapEpoch: 1},
		}},
	}
	store := objstore.NewMem()
	populateArchive(t, store, oldID, sm, baseMut, wal, tBase, tSafe)

	mem := vfs.NewMem()
	res, err := Restore(ctx, RestoreOptions{
		FS: mem, Store: store, DataDir: "/parent/restored",
		ToTime: opt.Some(time.Unix(0, int64(t1)).UTC()), Quiesce: true, NewDBID: opt.Some(newID),
	})
	if err != nil {
		t.Fatalf("Restore: %v", err)
	}
	if len(res.Shards) != 67 {
		t.Fatalf("restored shard count = %d, want 67", len(res.Shards))
	}
	// Ensure no leftover staging directory or forbidden aux files.
	entries, err := mem.List("/parent")
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0] != "restored" {
		t.Fatalf("parent entries = %v, want [restored]", entries)
	}
	for _, name := range []string{"ref_kv", "uptime", "token-usage"} {
		if _, err := mem.Stat(filepath.Join("/parent/restored", name)); err == nil {
			t.Fatalf("forbidden aux file %s present", name)
		}
	}
	// Verify post-fixup CommitLog seed matches Meta LSN=2, Global LSN=1, shard_65 LSN=2.
	cl, err := commitlog.Open(mem, "/parent/restored/wal", commitlog.Options{Clock: clock.Real{}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cerr := cl.Close(); cerr != nil {
			t.Fatal(cerr)
		}
	}()
	for sid, want := range map[ids.ShardID]logentry.LSN{
		shardmap.MetaID:          2,
		shardmap.GlobalID:        1,
		shardmap.DataShardID(65): 2,
	} {
		sl, err := cl.Shard(sid)
		if err != nil {
			t.Fatal(err)
		}
		if got := sl.CommittedLSN(); got != want {
			t.Errorf("seeded shard %q CommittedLSN = %d, want %d", sid, got, want)
		}
		if cerr := sl.Close(); cerr != nil {
			t.Fatal(cerr)
		}
	}

	// Verify FixupClone clears 0x0f/0x10/0x11 across Meta, Global, and shard_65 while keeping 0x0d/0x0e.
	cloneID, _ := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000023")
	if err := mem.Mkdir("/clone"); err != nil {
		t.Fatal(err)
	}
	cloneStore := objstore.NewMem()
	populateArchive(t, cloneStore, oldID, sm, baseMut, nil, tBase, tSafe)
	if _, err := Restore(ctx, RestoreOptions{FS: mem, Store: cloneStore, DataDir: "/clone/db", NewDBID: opt.Some(newID)}); err != nil {
		t.Fatal(err)
	}
	if err := mem.Remove(filepath.Join("/clone/db/wal/00000000000000000001.wal")); err != nil {
		t.Fatal(err)
	}
	allShards := append([]ids.ShardID{shardmap.MetaID, shardmap.GlobalID}, sm.ActiveTenantShards()...)
	if _, err := ApplyPreStartFixup(mem, "/clone/db", allShards, cloneID, FixupClone{PausedAt: ids.EpochMicros(t1 / 1000)}, clock.Real{}); err != nil {
		t.Fatalf("ApplyPreStartFixup(FixupClone): %v", err)
	}
	ex := background.New(background.Options{Clock: clock.Real{}, Stepped: true})
	defer func() {
		if cerr := ex.Close(); cerr != nil {
			t.Fatal(cerr)
		}
	}()
	for _, sid := range []ids.ShardID{shardmap.MetaID, shardmap.GlobalID, shardmap.DataShardID(65)} {
		m, err := statemachine.Open(mem, filepath.Join("/clone/db/shards", string(sid)), statemachine.Options{
			CatalogOnly: sid == shardmap.MetaID,
			Tables:      kv.Options{Clock: clock.Real{}, Executor: ex},
		})
		if err != nil {
			t.Fatal(err)
		}
		v, err := m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		for _, kept := range [][]byte{roleKey, grantKey} {
			if _, ok, gerr := v.Get(kept); gerr != nil || !ok {
				t.Errorf("shard %q FixupClone dropped kept key %x (ok=%v err=%v)", sid, kept, ok, gerr)
			}
		}
		for _, cleared := range [][]byte{tokKey, issKey, hashKey} {
			if _, ok, gerr := v.Get(cleared); gerr != nil || ok {
				t.Errorf("shard %q FixupClone retained cleared key %x (ok=%v err=%v)", sid, cleared, ok, gerr)
			}
		}
		if sid == shardmap.MetaID {
			rawDB, ok, gerr := v.Get(keyspace.DatabaseIdKey())
			want := cloneID.Bytes()
			if gerr != nil || !ok || !bytes.Equal(rawDB, want[:]) {
				t.Errorf("meta database_id = (%x, %v, %v), want %x", rawDB, ok, gerr, want)
			}
			ctrl, cerr := catalog.Get(v.Get).ControlState()
			if cerr != nil || !ctrl.BackgroundPaused {
				t.Errorf("meta control_state = (%+v, %v), want paused", ctrl, cerr)
			}
		}
		if err := v.Close(); err != nil {
			t.Fatal(err)
		}
		if err := m.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
