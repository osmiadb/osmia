package backup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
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
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/gate"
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
	t testing.TB,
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
	rawID := testHistoryFromDBID(t, dbID, 1).Bytes()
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
		// Add a second DB's watermark and base manifests using non-overlapping
		// base LSNs (gen 1 / base@1) so both databases retain complete windows.
		sm2 := makeShardMap(1, 1)
		s2 := objstore.NewMem()
		populateArchive(t, s2, db2, sm2, map[ids.ShardID][]logentry.Mutation{
			shardmap.GlobalID:       {logentry.TablePut{Key: []byte{0x01, 'g'}, Value: []byte("2")}},
			shardmap.DataShardID(1): {logentry.TablePut{Key: []byte{0x01, 'd'}, Value: []byte("2")}},
		}, nil, t1, t2)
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
			dstKey := o.Key
			if strings.HasPrefix(o.Key.String(), "watermarks/") {
				w2, _ := backupfmt.ParseWriterID("other")
				dstKey, _ = backupfmt.WatermarksKey(w2)
			} else if strings.HasSuffix(o.Key.String(), "/bases/00000000000000000001-0000000000/manifest.pb") {
				// Avoid overwriting db1's meta manifest at gen 0.
				sid := ids.ShardID(strings.Split(o.Key.String(), "/")[1])
				rawHdr, payload, derr := backupfmt.DecodeEnvelope(b)
				if derr != nil {
					t.Fatal(derr)
				}
				bm, derr := backupfmt.DecodeBaseManifest(payload)
				if derr != nil {
					t.Fatal(derr)
				}
				bm.Generation = 1
				mp, derr := backupfmt.EncodeBaseManifest(bm)
				if derr != nil {
					t.Fatal(derr)
				}
				b, derr = backupfmt.EncodeEnvelope(rawHdr.DatabaseID, mp)
				if derr != nil {
					t.Fatal(derr)
				}
				dstKey, err = backupfmt.BaseManifestKey(sid, bm.CheckpointLSN, 1)
				if err != nil {
					t.Fatal(err)
				}
			}
			if err := store.Put(ctx, dstKey, b); err != nil {
				t.Fatal(err)
			}
		}
		_, err = OpenSnapshotReader(ctx, store)
		mixed, ok := errors.AsType[*MixedDatabaseIDsError](err)
		if !ok {
			t.Fatalf("err = %v, want *MixedDatabaseIDsError", err)
		}
		wantW1 := RestoreWindow{TMin: tBase, TSafe: tSafe}.String()
		wantW2 := RestoreWindow{TMin: t1, TSafe: t2}.String()
		msg := err.Error()
		if len(mixed.Databases) != 2 ||
			!strings.Contains(msg, db1.String()) || !strings.Contains(msg, wantW1) ||
			!strings.Contains(msg, db2.String()) || !strings.Contains(msg, wantW2) {
			t.Fatalf("MixedDatabaseIDsError = %q, want %s %s and %s %s", msg, db1, wantW1, db2, wantW2)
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
		aerr, ok := errors.AsType[*ArchiveError](err)
		if !ok || aerr.Offset != opt.Some(int64(8)) {
			t.Fatalf("ArchiveError offset = %+v, want Some(8)", aerr)
		}
		if _, ok := errors.AsType[*backupfmt.HeaderError](err); !ok {
			t.Fatalf("err = %v, want wrapped *backupfmt.HeaderError", err)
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

	t.Run("existing_empty_mem_datadir_succeeds", func(t *testing.T) {
		store := objstore.NewMem()
		populateArchive(t, store, db1, sm, nil, nil, tBase, tSafe)
		mem := vfs.NewMem()
		if err := vfs.MkdirAll(mem, "/parent/empty"); err != nil {
			t.Fatal(err)
		}
		res, err := Restore(ctx, RestoreOptions{FS: mem, Store: store, DataDir: "/parent/empty"})
		if err != nil {
			t.Fatalf("Restore into existing empty vfs.Mem dir: %v", err)
		}
		if len(res.Shards) != 4 {
			t.Fatalf("shard count = %d, want 4", len(res.Shards))
		}
		if _, err := mem.Stat("/parent/empty/wal"); err != nil {
			t.Fatalf("restored wal missing: %v", err)
		}
	})

	t.Run("watermark_first_live_shipping", func(t *testing.T) {
		base := objstore.NewMem()
		wal1 := map[ids.ShardID][]synthWALEntry{
			shardmap.GlobalID: {{
				meta:  backupfmt.WalEntryMeta{LSN: 1, Time: t1, ShardMapEpoch: 1},
				entry: logentry.Entry{LSN: 1, LeaderTime: time.Unix(0, int64(t1)).UTC(), ShardMapEpoch: 1},
			}},
		}
		populateArchive(t, base, db1, sm, nil, wal1, tBase, t1+1000)

		// Publish WAL LSN 2 and advance watermark right after shards/ is listed.
		ls := &liveShipStore{
			Mem: base,
			onAfterShardsList: func() {
				enc, err := logentry.EncodeEntry(logentry.Entry{
					LSN: 2, LeaderTime: time.Unix(0, int64(t2)).UTC(), ShardMapEpoch: 1,
				})
				if err != nil {
					t.Fatal(err)
				}
				fr, err := EncodeWALFrame(nil, backupfmt.WalEntryMeta{LSN: 2, Time: t2, ShardMapEpoch: 1}, enc)
				if err != nil {
					t.Fatal(err)
				}
				wKey, err := backupfmt.WalSegmentKey(shardmap.GlobalID, 2, 2)
				if err != nil {
					t.Fatal(err)
				}
				wEnv, err := backupfmt.EncodeEnvelope(db1, fr)
				if err != nil {
					t.Fatal(err)
				}
				if err := base.Put(ctx, wKey, wEnv); err != nil {
					t.Fatal(err)
				}
				writer, err := backupfmt.ParseWriterID("single")
				if err != nil {
					t.Fatal(err)
				}
				wmKey, err := backupfmt.WatermarksKey(writer)
				if err != nil {
					t.Fatal(err)
				}
				wms := []backupfmt.ShardWatermark{
					{ShardID: shardmap.MetaID, ShippedLSN: 1, HighTime: tSafe},
					{ShardID: shardmap.GlobalID, ShippedLSN: 2, HighTime: tSafe},
					{ShardID: shardmap.DataShardID(1), ShippedLSN: 0, HighTime: tSafe},
					{ShardID: shardmap.DataShardID(2), ShippedLSN: 0, HighTime: tSafe},
				}
				wmPayload, err := backupfmt.EncodeNodeWatermarks(backupfmt.NodeWatermarks{
					DatabaseID: db1, WriterID: writer, Watermarks: wms,
				})
				if err != nil {
					t.Fatal(err)
				}
				wmEnv, err := backupfmt.EncodeEnvelope(db1, wmPayload)
				if err != nil {
					t.Fatal(err)
				}
				if err := base.Put(ctx, wmKey, wmEnv); err != nil {
					t.Fatal(err)
				}
			},
		}

		res, err := Restore(ctx, RestoreOptions{FS: vfs.NewMem(), Store: ls, DataDir: "/out"})
		if err != nil {
			t.Fatalf("Restore with live concurrent shipping failed: %v", err)
		}
		if !ls.fired {
			t.Fatal("live shipping hook never fired")
		}
		for _, s := range res.SeedLSNs {
			if s.ShardID == shardmap.GlobalID && s.AppliedLSN != 1 {
				t.Fatalf("global AppliedLSN = %d, want 1 (bounded by initial watermark)", s.AppliedLSN)
			}
		}
	})

	t.Run("concurrent_gc_not_found_rescan", func(t *testing.T) {
		store := objstore.NewMem()
		populateArchive(t, store, db1, sm, nil, nil, tBase, tSafe)
		// Seed 4 transient shard objects (more than maxArchiveScanRetries) that
		// concurrent GC removes between ListPage and GetRange.
		var staleKeys []backupfmt.ObjectKey
		for i := range 4 {
			sum := sha256.Sum256([]byte{byte('s'), byte(i)})
			k, err := backupfmt.ObjectBlobKey(shardmap.GlobalID, sum)
			if err != nil {
				t.Fatal(err)
			}
			env, err := backupfmt.EncodeEnvelope(db1, []byte{byte(i)})
			if err != nil {
				t.Fatal(err)
			}
			if err := store.Put(ctx, k, env); err != nil {
				t.Fatal(err)
			}
			staleKeys = append(staleKeys, k)
		}
		gcStore := &gcDisappearStore{Mem: store, vanishKeys: staleKeys, vanished: map[backupfmt.ObjectKey]bool{}}
		r, err := OpenSnapshotReader(ctx, gcStore)
		if err != nil {
			t.Fatalf("OpenSnapshotReader failed under concurrent GC deletions: %v", err)
		}
		if len(gcStore.vanished) != len(staleKeys) {
			t.Fatalf("vanished %d/%d transient keys", len(gcStore.vanished), len(staleKeys))
		}
		if err := r.Close(); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("vanished_manifest_triggers_rescan", func(t *testing.T) {
		store := objstore.NewMem()
		populateArchive(t, store, db1, sm, nil, nil, tBase, tSafe)
		gen0Key, err := backupfmt.BaseManifestKey(shardmap.MetaID, 1, 0)
		if err != nil {
			t.Fatal(err)
		}
		gen1Key, err := backupfmt.BaseManifestKey(shardmap.MetaID, 1, 1)
		if err != nil {
			t.Fatal(err)
		}
		ls := &liveShipStore{
			Mem: store,
			onAfterShardsList: func() {
				env, gerr := store.Get(ctx, gen0Key)
				if gerr != nil {
					t.Fatal(gerr)
				}
				hdr, payload, derr := backupfmt.DecodeEnvelope(env)
				if derr != nil {
					t.Fatal(derr)
				}
				bm, derr := backupfmt.DecodeBaseManifest(payload)
				if derr != nil {
					t.Fatal(derr)
				}
				bm.Generation = 1
				mp, merr := backupfmt.EncodeBaseManifest(bm)
				if merr != nil {
					t.Fatal(merr)
				}
				env1, eerr := backupfmt.EncodeEnvelope(hdr.DatabaseID, mp)
				if eerr != nil {
					t.Fatal(eerr)
				}
				if perr := store.Put(ctx, gen1Key, env1); perr != nil {
					t.Fatal(perr)
				}
				if derr := store.Delete(ctx, gen0Key); derr != nil {
					t.Fatal(derr)
				}
			},
		}
		r, err := OpenSnapshotReader(ctx, ls)
		if err != nil {
			t.Fatalf("OpenSnapshotReader failed after vanished meta manifest: %v", err)
		}
		defer func() {
			if cerr := r.Close(); cerr != nil {
				t.Fatal(cerr)
			}
		}()
		if !ls.fired {
			t.Fatal("vanished manifest hook never fired")
		}
		metaBases := r.BaseManifests(shardmap.MetaID)
		if len(metaBases) != 1 || metaBases[0].Generation != 1 {
			t.Fatalf("meta bases = %+v, want single manifest at generation 1", metaBases)
		}
	})

	t.Run("consecutive_vanished_manifests_keep_rescanning", func(t *testing.T) {
		store := objstore.NewMem()
		populateArchive(t, store, db1, sm, nil, nil, tBase, tSafe)
		gen0Key, err := backupfmt.BaseManifestKey(shardmap.MetaID, 1, 0)
		if err != nil {
			t.Fatal(err)
		}
		env, err := store.Get(ctx, gen0Key)
		if err != nil {
			t.Fatal(err)
		}
		var obsolete []backupfmt.ObjectKey
		for gen := range backupfmt.BaseGen(4) {
			k, err := backupfmt.BaseManifestKey(shardmap.MetaID, 1, gen+1)
			if err != nil {
				t.Fatal(err)
			}
			if err := store.Put(ctx, k, env); err != nil {
				t.Fatal(err)
			}
			obsolete = append(obsolete, k)
		}
		gc := &gcSweepStore{Mem: store, obsolete: obsolete}
		r, err := OpenSnapshotReader(ctx, gc)
		if err != nil {
			t.Fatalf("OpenSnapshotReader failed during a multi-step GC sweep: %v", err)
		}
		if gc.scans != 5 {
			t.Fatalf("scans = %d, want 5", gc.scans)
		}
		if err := r.Close(); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("vanished_wal_triggers_rescan", func(t *testing.T) {
		roleKey := append(append([]byte(nil), catalog.RoleSpan().Start...), 'r')
		roleMuts := []logentry.Mutation{logentry.TablePut{Key: roleKey, Value: []byte("role")}}
		wal := map[ids.ShardID][]synthWALEntry{
			shardmap.GlobalID: {{
				meta:  backupfmt.WalEntryMeta{LSN: 1, Time: t1, ShardMapEpoch: 1},
				entry: logentry.Entry{LSN: 1, LeaderTime: time.Unix(0, int64(t1)).UTC(), ShardMapEpoch: 1, Mutations: roleMuts},
			}},
		}
		// Meta's base holds the same catalog mutation, so the restored Meta
		// covers the catalog_version of the Global base at LSN 1.
		store := objstore.NewMem()
		populateArchive(t, store, db1, sm, map[ids.ShardID][]logentry.Mutation{shardmap.MetaID: roleMuts}, wal, tBase, tSafe)
		newer := objstore.NewMem()
		populateArchive(t, newer, db1, sm, map[ids.ShardID][]logentry.Mutation{
			shardmap.MetaID:   roleMuts,
			shardmap.GlobalID: roleMuts,
		}, nil, tBase, tSafe)
		walKey, err := backupfmt.WalSegmentKey(shardmap.GlobalID, 1, 1)
		if err != nil {
			t.Fatal(err)
		}
		ls := &liveShipStore{
			Mem: store,
			onAfterShardsList: func() {
				page, lerr := newer.ListPage(ctx, "shards/"+string(shardmap.GlobalID)+"/", opt.None[objstore.PageCursor](), objstore.MaxListPageSize)
				if lerr != nil {
					t.Fatal(lerr)
				}
				if page.NextCursor.IsSome() {
					t.Fatal("Global base does not fit in one list page")
				}
				for _, obj := range page.Objects {
					data, gerr := newer.Get(ctx, obj.Key)
					if gerr != nil {
						t.Fatal(gerr)
					}
					if perr := store.Put(ctx, obj.Key, data); perr != nil {
						t.Fatal(perr)
					}
				}
				if derr := store.Delete(ctx, walKey); derr != nil {
					t.Fatal(derr)
				}
			},
		}
		res, err := Restore(ctx, RestoreOptions{FS: vfs.NewMem(), Store: ls, DataDir: "/out"})
		if err != nil {
			t.Fatalf("Restore after vanished WAL segment failed: %v", err)
		}
		if !ls.fired {
			t.Fatal("vanished WAL hook never fired")
		}
		var global []logentry.LSN
		for _, s := range res.SeedLSNs {
			if s.ShardID == shardmap.GlobalID {
				global = append(global, s.AppliedLSN)
			}
		}
		if !slices.Equal(global, []logentry.LSN{1}) {
			t.Fatalf("global AppliedLSNs = %v, want [1]", global)
		}
	})

	t.Run("meta_reclaimed_gap_before_newer_base", func(t *testing.T) {
		store := objstore.NewMem()
		populateArchive(t, store, db1, sm, nil, nil, tBase, tSafe)
		// Build Meta base@4 with CutTime = tBase+2s, leaving gap 2..3 (and 4)
		// with no WAL segments before base@4, plus WAL 5 at tBase+3s.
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
		rawID := testHistoryFromDBID(t, db1, 1).Bytes()
		mMem := vfs.NewMem()
		m, err := statemachine.Open(mMem, "meta", statemachine.Options{
			CatalogOnly: true,
			Tables:      kv.Options{Clock: clk, Executor: ex},
		})
		if err != nil {
			t.Fatal(err)
		}
		for lsn := logentry.LSN(1); lsn <= 4; lsn++ {
			ts := tBase + backupfmt.UnixNanos(time.Duration(lsn-1)*time.Second)
			var muts []logentry.Mutation
			if lsn == 1 {
				muts = []logentry.Mutation{
					logentry.TablePut{Key: keyspace.ShardMapKey(), Value: rawSM},
					logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: rawID[:]},
				}
			} else {
				smN := makeShardMap(2, ids.ShardMapEpoch(lsn))
				rawN, err := shardmap.Marshal(smN)
				if err != nil {
					t.Fatal(err)
				}
				muts = []logentry.Mutation{logentry.TablePut{Key: keyspace.ShardMapKey(), Value: rawN}}
			}
			enc, err := logentry.EncodeEntry(logentry.Entry{LSN: lsn, LeaderTime: time.Unix(0, int64(ts)).UTC(), Mutations: muts})
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Apply(lsn, enc); err != nil {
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
			objKey, _ := backupfmt.ObjectBlobKey(shardmap.MetaID, sum)
			env, _ := backupfmt.EncodeEnvelope(db1, data)
			if err := store.Put(ctx, objKey, env); err != nil {
				t.Fatal(err)
			}
			bfiles = append(bfiles, backupfmt.BaseFile{Path: f.Path, SHA256: sum, Size: uint64(len(data)), CRC32C: crc32.Checksum(data, crc32cTable)})
		}
		if err := snap.Close(); err != nil {
			t.Fatal(err)
		}
		if err := m.Close(); err != nil {
			t.Fatal(err)
		}
		tBase4 := tBase + backupfmt.UnixNanos(2*time.Second)
		mPayload, err := backupfmt.EncodeBaseManifest(backupfmt.BaseManifest{
			Version: backupfmt.ManifestVersion, DatabaseID: db1, ShardID: shardmap.MetaID,
			CheckpointLSN: 4, CutTime: tBase4, CatalogVersion: 4, ShardMapEpoch: 4, Files: bfiles,
		})
		if err != nil {
			t.Fatal(err)
		}
		mKey, _ := backupfmt.BaseManifestKey(shardmap.MetaID, 4, 0)
		mEnv, _ := backupfmt.EncodeEnvelope(db1, mPayload)
		if err := store.Put(ctx, mKey, mEnv); err != nil {
			t.Fatal(err)
		}
		t5 := tBase + backupfmt.UnixNanos(3*time.Second)
		sm5 := makeShardMap(2, 5)
		raw5, _ := shardmap.Marshal(sm5)
		enc5, _ := logentry.EncodeEntry(logentry.Entry{
			LSN: 5, LeaderTime: time.Unix(0, int64(t5)).UTC(),
			Mutations: []logentry.Mutation{logentry.TablePut{Key: keyspace.ShardMapKey(), Value: raw5}},
		})
		fr5, _ := EncodeWALFrame(nil, backupfmt.WalEntryMeta{LSN: 5, Time: t5, ShardMapEpoch: 5}, enc5)
		wKey5, _ := backupfmt.WalSegmentKey(shardmap.MetaID, 5, 5)
		wEnv5, _ := backupfmt.EncodeEnvelope(db1, fr5)
		if err := store.Put(ctx, wKey5, wEnv5); err != nil {
			t.Fatal(err)
		}
		writer, _ := backupfmt.ParseWriterID("single")
		wmKey, _ := backupfmt.WatermarksKey(writer)
		wms := []backupfmt.ShardWatermark{
			{ShardID: shardmap.MetaID, ShippedLSN: 5, HighTime: tSafe},
			{ShardID: shardmap.GlobalID, ShippedLSN: 0, HighTime: tSafe},
			{ShardID: shardmap.DataShardID(1), ShippedLSN: 0, HighTime: tSafe},
			{ShardID: shardmap.DataShardID(2), ShippedLSN: 0, HighTime: tSafe},
		}
		wmPayload, _ := backupfmt.EncodeNodeWatermarks(backupfmt.NodeWatermarks{DatabaseID: db1, WriterID: writer, Watermarks: wms})
		wmEnv, _ := backupfmt.EncodeEnvelope(db1, wmPayload)
		if err := store.Put(ctx, wmKey, wmEnv); err != nil {
			t.Fatal(err)
		}
		mem := vfs.NewMem()
		res, err := Restore(ctx, RestoreOptions{FS: mem, Store: store, DataDir: "/out"})
		if err != nil {
			t.Fatalf("Restore with reclaimed Meta WAL gap before newer base failed: %v", err)
		}
		for _, s := range res.SeedLSNs {
			if s.ShardID == shardmap.MetaID && s.AppliedLSN != 6 {
				t.Fatalf("meta AppliedLSN = %d, want 6 (base@4 + WAL 5 + fixup)", s.AppliedLSN)
			}
		}
	})

	t.Run("global_gap_past_requested_cut_time", func(t *testing.T) {
		store := objstore.NewMem()
		tW1 := tBase + backupfmt.UnixNanos(time.Second)
		tCut := tBase + backupfmt.UnixNanos(2*time.Second)
		tW2 := tBase + backupfmt.UnixNanos(3*time.Second)
		tW4 := tBase + backupfmt.UnixNanos(8*time.Second)
		wal := map[ids.ShardID][]synthWALEntry{
			shardmap.GlobalID: {
				{
					meta:  backupfmt.WalEntryMeta{LSN: 1, Time: tW1, ShardMapEpoch: 1},
					entry: logentry.Entry{LSN: 1, LeaderTime: time.Unix(0, int64(tW1)).UTC(), ShardMapEpoch: 1},
				},
				{
					meta:  backupfmt.WalEntryMeta{LSN: 2, Time: tW2, ShardMapEpoch: 1},
					entry: logentry.Entry{LSN: 2, LeaderTime: time.Unix(0, int64(tW2)).UTC(), ShardMapEpoch: 1},
				},
				{
					meta:  backupfmt.WalEntryMeta{LSN: 4, Time: tW4, ShardMapEpoch: 1},
					entry: logentry.Entry{LSN: 4, LeaderTime: time.Unix(0, int64(tW4)).UTC(), ShardMapEpoch: 1},
				},
			},
		}
		populateArchive(t, store, db1, sm, nil, wal, tBase, tSafe)
		res, err := Restore(ctx, RestoreOptions{
			FS: vfs.NewMem(), Store: store, DataDir: "/out",
			ToTime: opt.Some(time.Unix(0, int64(tCut)).UTC()),
		})
		if err != nil {
			t.Fatalf("Restore with gap past --to-time failed: %v", err)
		}
		for _, s := range res.SeedLSNs {
			if s.ShardID == shardmap.GlobalID && s.AppliedLSN != 1 {
				t.Fatalf("global AppliedLSN = %d, want 1", s.AppliedLSN)
			}
		}
	})

	for _, sid := range []ids.ShardID{shardmap.DataShardID(1), shardmap.GlobalID} {
		t.Run("straddling_gap_fails_"+string(sid), func(t *testing.T) {
			store := objstore.NewMem()
			tW1 := tBase + backupfmt.UnixNanos(time.Second)
			tCut := tBase + backupfmt.UnixNanos(2*time.Second)
			tW3 := tBase + backupfmt.UnixNanos(8*time.Second)
			wal := map[ids.ShardID][]synthWALEntry{
				sid: {
					{
						meta:  backupfmt.WalEntryMeta{LSN: 1, Time: tW1, ShardMapEpoch: 1},
						entry: logentry.Entry{LSN: 1, LeaderTime: time.Unix(0, int64(tW1)).UTC(), ShardMapEpoch: 1},
					},
					{
						meta:  backupfmt.WalEntryMeta{LSN: 3, Time: tW3, ShardMapEpoch: 1},
						entry: logentry.Entry{LSN: 3, LeaderTime: time.Unix(0, int64(tW3)).UTC(), ShardMapEpoch: 1},
					},
				},
			}
			populateArchive(t, store, db1, sm, nil, wal, tBase, tSafe)
			_, err := Restore(ctx, RestoreOptions{
				FS: vfs.NewMem(), Store: store, DataDir: "/out",
				ToTime: opt.Some(time.Unix(0, int64(tCut)).UTC()),
			})
			gap, ok := errors.AsType[*LSNGapError](err)
			if !ok {
				t.Fatalf("err = %v, want *LSNGapError for straddling gap on %q", err, sid)
			}
			if gap.ShardID != sid || gap.MissingFirst != 2 || gap.MissingLast != 2 || gap.PrevTime != opt.Some(tW1) || gap.NextTime != opt.Some(tW3) {
				t.Fatalf("unexpected gap error: %+v (%v)", gap, err)
			}
		})
	}

	t.Run("truncated_wal_frame_lsn_vs_key_range", func(t *testing.T) {
		store := objstore.NewMem()
		populateArchive(t, store, db1, sm, nil, nil, tBase, tSafe)
		enc, err := logentry.EncodeEntry(logentry.Entry{
			LSN: 1, LeaderTime: time.Unix(0, int64(t1)).UTC(), ShardMapEpoch: 1,
		})
		if err != nil {
			t.Fatal(err)
		}
		fr, err := EncodeWALFrame(nil, backupfmt.WalEntryMeta{LSN: 1, Time: t1, ShardMapEpoch: 1}, enc)
		if err != nil {
			t.Fatal(err)
		}
		wKey, err := backupfmt.WalSegmentKey(shardmap.GlobalID, 1, 3)
		if err != nil {
			t.Fatal(err)
		}
		wEnv, err := backupfmt.EncodeEnvelope(db1, fr)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Put(ctx, wKey, wEnv); err != nil {
			t.Fatal(err)
		}
		writer, _ := backupfmt.ParseWriterID("single")
		wmKey, _ := backupfmt.WatermarksKey(writer)
		wms := []backupfmt.ShardWatermark{
			{ShardID: shardmap.MetaID, ShippedLSN: 1, HighTime: tSafe},
			{ShardID: shardmap.GlobalID, ShippedLSN: 3, HighTime: tSafe},
			{ShardID: shardmap.DataShardID(1), ShippedLSN: 0, HighTime: tSafe},
			{ShardID: shardmap.DataShardID(2), ShippedLSN: 0, HighTime: tSafe},
		}
		wmPayload, _ := backupfmt.EncodeNodeWatermarks(backupfmt.NodeWatermarks{DatabaseID: db1, WriterID: writer, Watermarks: wms})
		wmEnv, _ := backupfmt.EncodeEnvelope(db1, wmPayload)
		if err := store.Put(ctx, wmKey, wmEnv); err != nil {
			t.Fatal(err)
		}
		_, err = Restore(ctx, RestoreOptions{FS: vfs.NewMem(), Store: store, DataDir: "/out"})
		if _, ok := errors.AsType[*ArchiveError](err); !ok {
			t.Fatalf("err = %v, want *ArchiveError for truncated WAL segment [1, 3] containing only LSN 1", err)
		}
		if !strings.Contains(err.Error(), "last frame LSN 1") {
			t.Fatalf("err = %q, want last frame LSN 1 mismatch", err.Error())
		}
	})

	putGlobalWALSegment := func(t *testing.T, store objstore.Store, first, last logentry.LSN, frameLSNs []logentry.LSN) backupfmt.ObjectKey {
		t.Helper()
		var buf []byte
		for _, lsn := range frameLSNs {
			ts := tBase + backupfmt.UnixNanos(time.Duration(lsn)*time.Second)
			enc, err := logentry.EncodeEntry(logentry.Entry{
				LSN: lsn, LeaderTime: time.Unix(0, int64(ts)).UTC(), ShardMapEpoch: 1,
			})
			if err != nil {
				t.Fatal(err)
			}
			fr, err := EncodeWALFrame(nil, backupfmt.WalEntryMeta{LSN: lsn, Time: ts, ShardMapEpoch: 1}, enc)
			if err != nil {
				t.Fatal(err)
			}
			buf = append(buf, fr...)
		}
		wKey, err := backupfmt.WalSegmentKey(shardmap.GlobalID, first, last)
		if err != nil {
			t.Fatal(err)
		}
		wEnv, err := backupfmt.EncodeEnvelope(db1, buf)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Put(ctx, wKey, wEnv); err != nil {
			t.Fatal(err)
		}
		writer, _ := backupfmt.ParseWriterID("single")
		wmKey, _ := backupfmt.WatermarksKey(writer)
		wms := []backupfmt.ShardWatermark{
			{ShardID: shardmap.MetaID, ShippedLSN: 1, HighTime: tSafe},
			{ShardID: shardmap.GlobalID, ShippedLSN: last, HighTime: tSafe},
			{ShardID: shardmap.DataShardID(1), ShippedLSN: 0, HighTime: tSafe},
			{ShardID: shardmap.DataShardID(2), ShippedLSN: 0, HighTime: tSafe},
		}
		wmPayload, _ := backupfmt.EncodeNodeWatermarks(backupfmt.NodeWatermarks{DatabaseID: db1, WriterID: writer, Watermarks: wms})
		wmEnv, _ := backupfmt.EncodeEnvelope(db1, wmPayload)
		if err := store.Put(ctx, wmKey, wmEnv); err != nil {
			t.Fatal(err)
		}
		return wKey
	}

	t.Run("wal_first_frame_lsn_mismatch", func(t *testing.T) {
		store := objstore.NewMem()
		populateArchive(t, store, db1, sm, nil, nil, tBase, tSafe)
		wKey := putGlobalWALSegment(t, store, 1, 3, []logentry.LSN{2, 3})
		_, err := Restore(ctx, RestoreOptions{FS: vfs.NewMem(), Store: store, DataDir: "/out"})
		if _, ok := errors.AsType[*ArchiveError](err); !ok {
			t.Fatalf("err = %v, want *ArchiveError for first frame LSN mismatch in %s", err, wKey)
		}
		if !strings.Contains(err.Error(), "first frame LSN 2") {
			t.Fatalf("err = %q, want first frame LSN 2 mismatch", err.Error())
		}
	})

	t.Run("wal_non_consecutive_frame_lsn", func(t *testing.T) {
		store := objstore.NewMem()
		populateArchive(t, store, db1, sm, nil, nil, tBase, tSafe)
		wKey := putGlobalWALSegment(t, store, 1, 3, []logentry.LSN{1, 3})
		_, err := Restore(ctx, RestoreOptions{FS: vfs.NewMem(), Store: store, DataDir: "/out"})
		if _, ok := errors.AsType[*ArchiveError](err); !ok {
			t.Fatalf("err = %v, want *ArchiveError for non-consecutive frame LSN in %s", err, wKey)
		}
		if !strings.Contains(err.Error(), "frame LSN 3 is not consecutive after 1") {
			t.Fatalf("err = %q, want non-consecutive frame LSN mismatch", err.Error())
		}
	})
}

type liveShipStore struct {
	*objstore.Mem
	onAfterShardsList func()
	fired             bool
}

func (s *liveShipStore) ListPage(ctx context.Context, pfx string, cursor opt.Val[objstore.PageCursor], maxKeys int) (objstore.ListPageResult, error) {
	res, err := s.Mem.ListPage(ctx, pfx, cursor, maxKeys)
	if err == nil && pfx == "shards/" && !res.NextCursor.IsSome() && !s.fired {
		s.fired = true
		s.onAfterShardsList()
	}
	return res, err
}

// gcSweepStore deletes one obsolete key after each listing of the shards, so
// every scan that listed the key fails to read it.
type gcSweepStore struct {
	*objstore.Mem
	obsolete []backupfmt.ObjectKey
	scans    int
}

func (s *gcSweepStore) ListPage(ctx context.Context, pfx string, cursor opt.Val[objstore.PageCursor], maxKeys int) (objstore.ListPageResult, error) {
	res, err := s.Mem.ListPage(ctx, pfx, cursor, maxKeys)
	if err != nil || pfx != "shards/" || res.NextCursor.IsSome() {
		return res, err
	}
	s.scans++
	if s.scans <= len(s.obsolete) {
		if err := s.Delete(ctx, s.obsolete[s.scans-1]); err != nil {
			return objstore.ListPageResult{}, err
		}
	}
	return res, nil
}

type gcDisappearStore struct {
	*objstore.Mem
	vanishKeys []backupfmt.ObjectKey
	vanished   map[backupfmt.ObjectKey]bool
}

func (s *gcDisappearStore) GetRange(ctx context.Context, key backupfmt.ObjectKey, off, n int64) ([]byte, error) {
	for _, vk := range s.vanishKeys {
		if key == vk && !s.vanished[vk] {
			s.vanished[vk] = true
			_ = s.Delete(ctx, key)
			return nil, &objstore.StoreError{Op: objstore.OpGetRange, Key: opt.Some(key), Cause: objstore.ErrNotFound}
		}
	}
	return s.Mem.GetRange(ctx, key, off, n)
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
	// Leave Global base at LSN 0 so WAL LSN 1 is required to satisfy
	// shard_65's RefLSN=1 across cutTime.
	restoreBaseMut := map[ids.ShardID][]logentry.Mutation{
		shardmap.MetaID:          authMuts,
		shardmap.DataShardID(65): authMuts,
	}
	cloneBaseMut := map[ids.ShardID][]logentry.Mutation{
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
	populateArchive(t, store, oldID, sm, restoreBaseMut, wal, tBase, tSafe)

	mem := vfs.NewMem()
	oldHist := testHistoryFromDBID(t, oldID, 1)
	res, err := Restore(ctx, RestoreOptions{
		FS: mem, Store: store, DataDir: "/parent/restored",
		ToTime: opt.Some(time.Unix(0, int64(t1)).UTC()), Quiesce: true, NewDBID: opt.Some(newID),
	})
	if err != nil {
		t.Fatalf("Restore: %v", err)
	}
	if err := res.DatabaseHistory.Validate(); err != nil {
		t.Fatalf("Restore DatabaseHistory invalid: %v", err)
	}
	if res.DatabaseHistory.Number() != 1 || res.DatabaseHistory.DatabaseID() != newID || res.DatabaseHistory.HistoryID() == oldHist.HistoryID() {
		t.Fatalf("Restore DatabaseHistory = %s, want DBID %s, number 1, history ID != %s", res.DatabaseHistory, newID, oldHist.HistoryID())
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
	cl, err := commitlog.Open(mem, "/parent/restored/wal", commitlog.Options{Clock: clock.Real{}, Gate: gate.New(gate.Config{})})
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

	// Verify quiesced PausedAt == cutTime on /parent/restored.
	qEx := background.New(background.Options{Clock: clock.Real{}, Stepped: true})
	qm, err := statemachine.Open(mem, "/parent/restored/shards/meta", statemachine.Options{
		CatalogOnly: true,
		Tables:      kv.Options{Clock: clock.Real{}, Executor: qEx},
	})
	if err != nil {
		_ = qEx.Close()
		t.Fatal(err)
	}
	qv, err := qm.Views().View()
	if err != nil {
		_ = qm.Close()
		_ = qEx.Close()
		t.Fatal(err)
	}
	qCtrl, qerr := catalog.Get(qv.Get).ControlState()
	if cerr := errors.Join(qv.Close(), qm.Close(), qEx.Close()); cerr != nil {
		t.Fatal(cerr)
	}
	wantCutPausedAt := opt.Some(ids.EpochMicrosOf(time.Unix(0, int64(t1)).UTC()))
	if qerr != nil || !qCtrl.BackgroundPaused || qCtrl.BackgroundPausedAtMicros != wantCutPausedAt {
		t.Fatalf("restored quiesced control_state = (%+v, %v), want paused at %+v", qCtrl, qerr, wantCutPausedAt)
	}

	// Verify FixupClone clears 0x0f/0x10/0x11 across Meta, Global, and shard_65 while keeping 0x0d/0x0e.
	cloneID, _ := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000023")
	cloneHist := testHistoryFromDBID(t, cloneID, 1)
	if err := mem.Mkdir("/clone"); err != nil {
		t.Fatal(err)
	}
	cloneStore := objstore.NewMem()
	populateArchive(t, cloneStore, oldID, sm, cloneBaseMut, nil, tBase, tSafe)
	resNoOverride, err := Restore(ctx, RestoreOptions{FS: mem, Store: cloneStore, DataDir: "/clone/db"})
	if err != nil {
		t.Fatal(err)
	}
	if err := resNoOverride.DatabaseHistory.Validate(); err != nil {
		t.Fatalf("Restore without NewDBID invalid history: %v", err)
	}
	if resNoOverride.DatabaseHistory.Number() != 1 || resNoOverride.DatabaseHistory.DatabaseID() == oldID || resNoOverride.DatabaseHistory.HistoryID() == oldHist.HistoryID() {
		t.Fatalf("Restore without NewDBID = %s, want number 1 and fresh DB/history IDs != %s", resNoOverride.DatabaseHistory, oldHist)
	}
	if err := mem.Remove(filepath.Join("/clone/db/wal/00000000000000000001.wal")); err != nil {
		t.Fatal(err)
	}
	allShards := append([]ids.ShardID{shardmap.MetaID, shardmap.GlobalID}, sm.ActiveTenantShards()...)
	if _, err := ApplyPreStartFixup(mem, "/clone/db", allShards, cloneHist, FixupClone{PausedAt: ids.EpochMicros(t1 / 1000)}, clock.Real{}); err != nil {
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
			want := cloneHist.Bytes()
			if gerr != nil || !ok || !bytes.Equal(rawDB, want[:]) {
				t.Errorf("meta database_id = (%x, %v, %v), want %x", rawDB, ok, gerr, want)
			}
			ctrl, cerr := catalog.Get(v.Get).ControlState()
			if cerr != nil || !ctrl.BackgroundPaused {
				t.Errorf("meta control_state = (%+v, %v), want paused", ctrl, cerr)
			}
			wantPausedAt := opt.Some(ids.EpochMicros(t1 / 1000))
			if ctrl.BackgroundPausedAtMicros != wantPausedAt {
				t.Errorf("meta BackgroundPausedAtMicros = %+v, want %+v", ctrl.BackgroundPausedAtMicros, wantPausedAt)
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

func TestRestoreCrossShardFloorGuards(t *testing.T) {
	ctx := t.Context()
	oldID, _ := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000031")
	newID, _ := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000032")
	sm := makeShardMap(2, 1)
	sm2 := makeShardMap(2, 2)
	rawSM2, err := shardmap.Marshal(sm2)
	if err != nil {
		t.Fatal(err)
	}
	tBase := backupfmt.UnixNanos(time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC).UnixNano())
	t1 := tBase + backupfmt.UnixNanos(5*time.Second)
	t2 := tBase + backupfmt.UnixNanos(8*time.Second)
	tSafe := tBase + backupfmt.UnixNanos(20*time.Second)

	t.Run("legacy_16_byte_meta_database_id_rejected", func(t *testing.T) {
		// Overwrite Meta's 40-byte database_id with legacy 16 bytes via a WAL entry.
		raw16 := oldID.Bytes()
		metaWAL := []synthWALEntry{{
			meta:  backupfmt.WalEntryMeta{LSN: 2, Time: t1},
			entry: logentry.Entry{LSN: 2, LeaderTime: time.Unix(0, int64(t1)).UTC(), Mutations: []logentry.Mutation{logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: raw16[:]}}},
		}}
		legacyStore := objstore.NewMem()
		populateArchive(t, legacyStore, oldID, sm, nil, map[ids.ShardID][]synthWALEntry{shardmap.MetaID: metaWAL}, tBase, tSafe)
		mem := vfs.NewMem()
		if _, err := Restore(ctx, RestoreOptions{FS: mem, Store: legacyStore, DataDir: "/legacy/out"}); !errors.Is(err, diskerr.ErrDataCorrupted) {
			t.Fatalf("Restore with 16-byte meta database_id = %v, want ErrDataCorrupted", err)
		}
	})

	t.Run("missing_meta_database_id_rejected", func(t *testing.T) {
		metaWAL := []synthWALEntry{{
			meta:  backupfmt.WalEntryMeta{LSN: 2, Time: t1},
			entry: logentry.Entry{LSN: 2, LeaderTime: time.Unix(0, int64(t1)).UTC(), Mutations: []logentry.Mutation{logentry.TableDelete{Key: keyspace.DatabaseIdKey()}}},
		}}
		store := objstore.NewMem()
		populateArchive(t, store, oldID, sm, nil, map[ids.ShardID][]synthWALEntry{shardmap.MetaID: metaWAL}, tBase, tSafe)
		mem := vfs.NewMem()
		_, err := Restore(ctx, RestoreOptions{FS: mem, Store: store, DataDir: "/missing/out"})
		if _, ok := errors.AsType[*ArchiveError](err); !ok || !errors.Is(err, diskerr.ErrDataCorrupted) {
			t.Fatalf("Restore without meta database_id = %v, want a corrupted *ArchiveError", err)
		}
	})

	t.Run("override_equal_to_source_database_id_rejected", func(t *testing.T) {
		store := objstore.NewMem()
		populateArchive(t, store, oldID, sm, nil, nil, tBase, tSafe)
		mem := vfs.NewMem()
		_, err := Restore(ctx, RestoreOptions{FS: mem, Store: store, DataDir: "/same/out", NewDBID: opt.Some(oldID)})
		if err == nil || !strings.Contains(err.Error(), "is the source database ID") {
			t.Fatalf("Restore with NewDBID equal to the source = %v, want a rejection", err)
		}
	})

	t.Run("mismatched_meta_database_id_rejected", func(t *testing.T) {
		otherHist := testHistoryFromDBID(t, newID, 1).Bytes()
		metaWAL := []synthWALEntry{{
			meta:  backupfmt.WalEntryMeta{LSN: 2, Time: t1},
			entry: logentry.Entry{LSN: 2, LeaderTime: time.Unix(0, int64(t1)).UTC(), Mutations: []logentry.Mutation{logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: otherHist[:]}}},
		}}
		mmStore := objstore.NewMem()
		populateArchive(t, mmStore, oldID, sm, nil, map[ids.ShardID][]synthWALEntry{shardmap.MetaID: metaWAL}, tBase, tSafe)
		mem := vfs.NewMem()
		if _, err := Restore(ctx, RestoreOptions{FS: mem, Store: mmStore, DataDir: "/mismatch/out"}); err == nil {
			t.Fatal("Restore with mismatched meta database_id succeeded, want ArchiveError")
		} else if _, ok := errors.AsType[*ArchiveError](err); !ok {
			t.Fatalf("err = %v, want *ArchiveError", err)
		}
	})

	t.Run("skewed_meta_replay_floor", func(t *testing.T) {
		roleKey := append(append([]byte(nil), catalog.RoleSpan().Start...), 'r')
		wal := map[ids.ShardID][]synthWALEntry{
			shardmap.DataShardID(1): {{
				meta:  backupfmt.WalEntryMeta{LSN: 1, Time: t1, CatalogVersion: 2, ShardMapEpoch: 2},
				entry: logentry.Entry{LSN: 1, LeaderTime: time.Unix(0, int64(t1)).UTC(), CatalogVersion: 2, ShardMapEpoch: 2},
			}},
			shardmap.MetaID: {{
				meta: backupfmt.WalEntryMeta{LSN: 2, Time: t2, ShardMapEpoch: 2},
				entry: logentry.Entry{
					LSN: 2, LeaderTime: time.Unix(0, int64(t2)).UTC(),
					Mutations: []logentry.Mutation{
						logentry.TablePut{Key: keyspace.ShardMapKey(), Value: rawSM2},
						logentry.TablePut{Key: roleKey, Value: []byte("r")},
					},
				},
			}},
		}
		store := objstore.NewMem()
		populateArchive(t, store, oldID, sm, nil, wal, tBase, tSafe)
		mem := vfs.NewMem()
		if _, err := Restore(ctx, RestoreOptions{
			FS: mem, Store: store, DataDir: "/skew/out",
			ToTime: opt.Some(time.Unix(0, int64(t1)).UTC()), NewDBID: opt.Some(newID),
		}); err != nil {
			t.Fatalf("Restore with skewed Meta replay floor failed: %v", err)
		}
		ex := background.New(background.Options{Clock: clock.Real{}, Stepped: true})
		defer func() {
			if cerr := ex.Close(); cerr != nil {
				t.Fatal(cerr)
			}
		}()
		mm, err := statemachine.Open(mem, "/skew/out/shards/meta", statemachine.Options{
			CatalogOnly: true,
			Tables:      kv.Options{Clock: clock.Real{}, Executor: ex},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if cerr := mm.Close(); cerr != nil {
				t.Fatal(cerr)
			}
		}()
		if got := mm.CatalogVersion(); got < 2 {
			t.Fatalf("restored meta CatalogVersion = %d, want >= 2", got)
		}
		smVal, err := metaEpochOf(mm)
		if err != nil {
			t.Fatal(err)
		}
		gotSM, ok := smVal.Get()
		if !ok || gotSM.Epoch < 2 {
			t.Fatalf("restored meta shard_map = (%+v, %v), want epoch >= 2", gotSM, ok)
		}
	})

	t.Run("global_ref_lsn_assertion", func(t *testing.T) {
		wal := map[ids.ShardID][]synthWALEntry{
			shardmap.DataShardID(1): {{
				meta:  backupfmt.WalEntryMeta{LSN: 1, Time: t1, ShardMapEpoch: 1, RefLSN: opt.Some(logentry.LSN(5))},
				entry: logentry.Entry{LSN: 1, LeaderTime: time.Unix(0, int64(t1)).UTC(), ShardMapEpoch: 1, RefLSN: opt.Some(logentry.LSN(5))},
			}},
			shardmap.GlobalID: {{
				meta:  backupfmt.WalEntryMeta{LSN: 1, Time: t2, ShardMapEpoch: 1},
				entry: logentry.Entry{LSN: 1, LeaderTime: time.Unix(0, int64(t2)).UTC(), ShardMapEpoch: 1},
			}},
		}
		store := objstore.NewMem()
		populateArchive(t, store, oldID, sm, nil, wal, tBase, tSafe)
		_, err := Restore(ctx, RestoreOptions{
			FS: vfs.NewMem(), Store: store, DataDir: "/out",
			ToTime: opt.Some(time.Unix(0, int64(t1)).UTC()),
		})
		if err == nil || !strings.Contains(err.Error(), "ref_lsn") {
			t.Fatalf("err = %v, want ref_lsn floor violation", err)
		}
	})

	t.Run("meta_catalog_version_assertion", func(t *testing.T) {
		wal := map[ids.ShardID][]synthWALEntry{
			shardmap.DataShardID(1): {{
				meta:  backupfmt.WalEntryMeta{LSN: 1, Time: t1, CatalogVersion: 5, ShardMapEpoch: 1},
				entry: logentry.Entry{LSN: 1, LeaderTime: time.Unix(0, int64(t1)).UTC(), CatalogVersion: 5, ShardMapEpoch: 1},
			}},
			shardmap.MetaID: {{
				meta:  backupfmt.WalEntryMeta{LSN: 2, Time: t2, ShardMapEpoch: 1},
				entry: logentry.Entry{LSN: 2, LeaderTime: time.Unix(0, int64(t2)).UTC()},
			}},
		}
		store := objstore.NewMem()
		populateArchive(t, store, oldID, sm, nil, wal, tBase, tSafe)
		_, err := Restore(ctx, RestoreOptions{
			FS: vfs.NewMem(), Store: store, DataDir: "/out",
			ToTime: opt.Some(time.Unix(0, int64(t1)).UTC()),
		})
		if err == nil || !strings.Contains(err.Error(), "catalog_version") {
			t.Fatalf("err = %v, want catalog_version floor violation", err)
		}
	})

	t.Run("meta_shard_map_epoch_assertion", func(t *testing.T) {
		wal := map[ids.ShardID][]synthWALEntry{
			shardmap.DataShardID(1): {{
				meta:  backupfmt.WalEntryMeta{LSN: 1, Time: t1, CatalogVersion: 0, ShardMapEpoch: 5},
				entry: logentry.Entry{LSN: 1, LeaderTime: time.Unix(0, int64(t1)).UTC(), CatalogVersion: 0, ShardMapEpoch: 5},
			}},
			shardmap.MetaID: {{
				meta:  backupfmt.WalEntryMeta{LSN: 2, Time: t2, ShardMapEpoch: 1},
				entry: logentry.Entry{LSN: 2, LeaderTime: time.Unix(0, int64(t2)).UTC()},
			}},
		}
		store := objstore.NewMem()
		populateArchive(t, store, oldID, sm, nil, wal, tBase, tSafe)
		_, err := Restore(ctx, RestoreOptions{
			FS: vfs.NewMem(), Store: store, DataDir: "/out",
			ToTime: opt.Some(time.Unix(0, int64(t1)).UTC()),
		})
		if err == nil || !strings.Contains(err.Error(), "shard_map_epoch") {
			t.Fatalf("err = %v, want shard_map_epoch floor violation", err)
		}
	})
}

type fixupFixedClock struct{ now time.Time }

func (c fixupFixedClock) Now() time.Time { return c.now }

type pendingIdxSpec struct {
	jobID   ids.JobID
	indexID uint32
	colID   uint32
	stage   internalv1.SchemaStage
	stopSeq uint64
	paused  bool
}

func encodeTestPendingTableDesc(t *testing.T, tableID ids.ObjectID, pending []pendingIdxSpec) []byte {
	t.Helper()
	var indexes []*internalv1.IndexDescriptor
	var pd []*internalv1.PendingDdl
	for _, p := range pending {
		jb := p.jobID.Bytes()
		indexes = append(indexes, &internalv1.IndexDescriptor{
			IndexId:    p.indexID,
			ColumnId:   p.colID,
			KeyVersion: uint32(catalog.KeyVersion1),
			Stage:      p.stage,
		})
		pd = append(pd, &internalv1.PendingDdl{
			JobId:   jb[:],
			Stage:   p.stage,
			StopSeq: p.stopSeq,
			Paused:  p.paused,
			Op: &internalv1.PendingDdl_AddIndex{
				AddIndex: &internalv1.PendingAddIndex{IndexId: p.indexID},
			},
		})
	}
	int64Type := func() *internalv1.ColumnType {
		return &internalv1.ColumnType{Kind: internalv1.TypeKind_TYPE_KIND_INT64}
	}
	raw, err := proto.Marshal(&internalv1.Descriptor{
		Kind: &internalv1.Descriptor_Table{
			Table: &internalv1.TableDescriptor{
				Columns: []*internalv1.ColumnDescriptor{
					{Id: 1, Name: "id", Type: int64Type()},
					{Id: 2, Name: "k1", Type: int64Type()},
					{Id: 3, Name: "k2", Type: int64Type()},
				},
				PrimaryKey:      &internalv1.PrimaryKeyDescriptor{ConstraintId: 1, Name: "pk", ColumnIds: []uint32{1}},
				KeyVersion:      uint32(catalog.KeyVersion1),
				MaxColumnId:     3,
				MaxConstraintId: 1,
				MaxIndexId:      uint32(len(pending)),
				Indexes:         indexes,
				PendingDdl:      pd,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	dec, err := catalog.DecodeDescriptor(tableID, raw)
	if err != nil {
		t.Fatalf("DecodeDescriptor(%d): %v", tableID, err)
	}
	out, err := catalog.EncodeDescriptor(dec)
	if err != nil {
		t.Fatalf("EncodeDescriptor(%d): %v", tableID, err)
	}
	return out
}

func makeTestDDLJobRecord(t *testing.T, idHex string, tableID ids.ObjectID, status jobfmt.JobStatus, startedAt ids.EpochMicros, stopSeq uint64) (jobfmt.JobRecord, []byte) {
	t.Helper()
	jid, err := ids.ParseJobID(idHex)
	if err != nil {
		t.Fatal(err)
	}
	rec := jobfmt.JobRecord{
		ID:            jid,
		Statement:     "START JOB ALTER TABLE t ADD INDEX (k)",
		Status:        status,
		ProcessedRows: 7,
		StartedAt:     startedAt,
		StopSeq:       stopSeq,
		Owner: jobfmt.JobOwner{
			Origin:     jobfmt.OriginUser{},
			Roles:      nil,
			Credential: jobfmt.NoCredential{},
		},
		Spec: jobfmt.DDLJobSpec{
			NamespaceID:    catalog.PublicID,
			TableID:        tableID,
			CatalogVersion: 1,
		},
	}
	enc, err := jobfmt.EncodeJobRecord(rec)
	if err != nil {
		t.Fatal(err)
	}
	return rec, enc
}

func TestApplyPreStartFixupPausesRunningJobs(t *testing.T) {
	oldID, _ := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000041")
	newID, _ := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000042")
	sm := makeShardMap(1, 1)
	rawSM, err := shardmap.Marshal(sm)
	if err != nil {
		t.Fatal(err)
	}
	tBase := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	farFuture := fixupFixedClock{now: time.Date(2035, 6, 1, 0, 0, 0, 0, time.UTC)}
	pausedAt := ids.EpochMicrosOf(tBase.Add(time.Minute))

	const (
		tblSharedID    = ids.ObjectID(10)
		tblPausedID    = ids.ObjectID(11)
		tblNoPendingID = ids.ObjectID(12)
		tblSecondID    = ids.ObjectID(13)
		tblMissingID   = ids.ObjectID(999)
	)
	runA, rawRunA := makeTestDDLJobRecord(t, "019512ef-0000-7000-8000-000000000101", tblSharedID, jobfmt.StatusRunning{}, 1111, 0)
	runB, rawRunB := makeTestDDLJobRecord(t, "019512ef-0000-7000-8000-000000000102", tblSharedID, jobfmt.StatusRunning{}, 2222, 2)
	runMiss, rawRunMiss := makeTestDDLJobRecord(t, "019512ef-0000-7000-8000-000000000103", tblMissingID, jobfmt.StatusRunning{}, 3333, 1)
	runNoPend, rawRunNoPend := makeTestDDLJobRecord(t, "019512ef-0000-7000-8000-000000000104", tblNoPendingID, jobfmt.StatusRunning{}, 4444, 0)
	runSecond, rawRunSecond := makeTestDDLJobRecord(t, "019512ef-0000-7000-8000-000000000109", tblSecondID, jobfmt.StatusRunning{}, 9999, 8)
	alreadyPaused, rawPaused := makeTestDDLJobRecord(t, "019512ef-0000-7000-8000-000000000105", tblPausedID, jobfmt.StatusPaused{}, 5555, 4)
	succeeded, rawSucceeded := makeTestDDLJobRecord(t, "019512ef-0000-7000-8000-000000000106", tblNoPendingID, jobfmt.StatusSucceeded{FinishedAt: 6666}, 6000, 3)
	killed, rawKilled := makeTestDDLJobRecord(t, "019512ef-0000-7000-8000-000000000107", tblNoPendingID, jobfmt.StatusKilled{FinishedAt: 7777}, 7000, 5)
	failed, rawFailed := makeTestDDLJobRecord(t, "019512ef-0000-7000-8000-000000000108", tblNoPendingID, jobfmt.StatusFailed{
		FinishedAt:   opt.Some(ids.EpochMicros(8888)),
		Failure:      jobfmt.JobFailure{Reason: reasons.InvalidState, Message: "boom"},
		FailedTenant: opt.None[jobfmt.JobTenantRef](),
	}, 8000, 6)

	descShared := encodeTestPendingTableDesc(t, tblSharedID, []pendingIdxSpec{
		{jobID: runA.ID, indexID: 1, colID: 2, stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY, stopSeq: 0, paused: false},
		{jobID: runB.ID, indexID: 2, colID: 3, stage: internalv1.SchemaStage_SCHEMA_STAGE_DELETE_ONLY, stopSeq: 2, paused: false},
	})
	descSecond := encodeTestPendingTableDesc(t, tblSecondID, []pendingIdxSpec{
		{jobID: runSecond.ID, indexID: 1, colID: 2, stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY, stopSeq: 8, paused: false},
	})
	descPaused := encodeTestPendingTableDesc(t, tblPausedID, []pendingIdxSpec{
		{jobID: alreadyPaused.ID, indexID: 1, colID: 2, stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY, stopSeq: 4, paused: true},
	})
	descNoPending := encodeTestPendingTableDesc(t, tblNoPendingID, nil)

	stageDB := func(t *testing.T, metaMuts []logentry.Mutation) (*vfs.Mem, []ids.ShardID) {
		t.Helper()
		mem := vfs.NewMem()
		allShards := []ids.ShardID{shardmap.MetaID, shardmap.GlobalID, shardmap.DataShardID(1)}
		ex := background.New(background.Options{Clock: clock.Real{}, Stepped: true})
		defer func() {
			if err := ex.Close(); err != nil {
				t.Fatal(err)
			}
		}()
		rawOld := testHistoryFromDBID(t, oldID, 1).Bytes()
		for _, sid := range allShards {
			isMeta := sid == shardmap.MetaID
			m, err := statemachine.Open(mem, filepath.Join("/stage/shards", string(sid)), statemachine.Options{
				CatalogOnly: isMeta,
				Tables:      kv.Options{Clock: clock.Real{}, Executor: ex},
			})
			if err != nil {
				t.Fatal(err)
			}
			var muts []logentry.Mutation
			var catVer logentry.LSN
			if isMeta {
				muts = append(muts,
					logentry.TablePut{Key: keyspace.ShardMapKey(), Value: rawSM},
					logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: rawOld[:]},
				)
				muts = append(muts, metaMuts...)
			} else {
				catVer = 1
				muts = append(muts, logentry.TablePut{Key: []byte{0x01, 'd'}, Value: []byte("v")})
			}
			enc, err := logentry.EncodeEntry(logentry.Entry{LSN: 1, LeaderTime: tBase, CatalogVersion: catVer, Mutations: muts})
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Apply(1, enc); err != nil {
				t.Fatal(err)
			}
			if err := m.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			if err := m.Close(); err != nil {
				t.Fatal(err)
			}
		}
		return mem, allShards
	}

	baseMetaMuts := []logentry.Mutation{
		logentry.TablePut{Key: keyspace.DescriptorKey(tblSharedID), Value: descShared},
		logentry.TablePut{Key: keyspace.DescriptorKey(tblPausedID), Value: descPaused},
		logentry.TablePut{Key: keyspace.DescriptorKey(tblNoPendingID), Value: descNoPending},
		logentry.TablePut{Key: keyspace.DescriptorKey(tblSecondID), Value: descSecond},
		logentry.TablePut{Key: keyspace.JobKey(runSecond.ID), Value: rawRunSecond},
		logentry.TablePut{Key: keyspace.JobKey(runA.ID), Value: rawRunA},
		logentry.TablePut{Key: keyspace.JobKey(runB.ID), Value: rawRunB},
		logentry.TablePut{Key: keyspace.JobKey(runMiss.ID), Value: rawRunMiss},
		logentry.TablePut{Key: keyspace.JobKey(runNoPend.ID), Value: rawRunNoPend},
		logentry.TablePut{Key: keyspace.JobKey(alreadyPaused.ID), Value: rawPaused},
		logentry.TablePut{Key: keyspace.JobKey(succeeded.ID), Value: rawSucceeded},
		logentry.TablePut{Key: keyspace.JobKey(killed.ID), Value: rawKilled},
		logentry.TablePut{Key: keyspace.JobKey(failed.ID), Value: rawFailed},
	}

	modes := []struct {
		name           string
		mode           FixupMode
		wantDataLSN    logentry.LSN
		wantDataCatVer logentry.LSN
	}{
		{name: "restore", mode: FixupRestore{}, wantDataLSN: 1, wantDataCatVer: 1},
		{name: "restore_quiesced", mode: FixupRestoreQuiesced{PausedAt: pausedAt}, wantDataLSN: 1, wantDataCatVer: 1},
		{name: "clone", mode: FixupClone{PausedAt: pausedAt}, wantDataLSN: 2, wantDataCatVer: 1},
	}
	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			mem, allShards := stageDB(t, baseMetaMuts)
			seeds, err := ApplyPreStartFixup(mem, "/stage", allShards, testHistoryFromDBID(t, newID, 1), tc.mode, farFuture)
			if err != nil {
				t.Fatalf("ApplyPreStartFixup: %v", err)
			}
			for _, s := range seeds {
				want := tc.wantDataLSN
				if s.ShardID == shardmap.MetaID {
					want = 2
				}
				if s.AppliedLSN != want {
					t.Errorf("seed %q AppliedLSN = %d, want %d", s.ShardID, s.AppliedLSN, want)
				}
			}

			ex := background.New(background.Options{Clock: clock.Real{}, Stepped: true})
			defer func() {
				if err := ex.Close(); err != nil {
					t.Fatal(err)
				}
			}()
			for _, sid := range []ids.ShardID{shardmap.GlobalID, shardmap.DataShardID(1)} {
				dm, err := statemachine.Open(mem, filepath.Join("/stage/shards", string(sid)), statemachine.Options{
					Tables: kv.Options{Clock: clock.Real{}, Executor: ex},
				})
				if err != nil {
					t.Fatal(err)
				}
				if dm.AppliedLSN() != tc.wantDataLSN || dm.CatalogVersion() != tc.wantDataCatVer {
					t.Errorf("data shard %q = (LSN=%d, CatVer=%d), want (%d, %d)", sid, dm.AppliedLSN(), dm.CatalogVersion(), tc.wantDataLSN, tc.wantDataCatVer)
				}
				if err := dm.Close(); err != nil {
					t.Fatal(err)
				}
			}

			mm, err := statemachine.Open(mem, "/stage/shards/meta", statemachine.Options{
				CatalogOnly: true,
				Tables:      kv.Options{Clock: clock.Real{}, Executor: ex},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := mm.Close(); err != nil {
					t.Fatal(err)
				}
			}()
			if mm.AppliedLSN() != 2 || mm.CatalogVersion() != 2 {
				t.Fatalf("meta = (LSN=%d, CatVer=%d), want (2, 2)", mm.AppliedLSN(), mm.CatalogVersion())
			}
			v, err := mm.Views().View()
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := v.Close(); err != nil {
					t.Fatal(err)
				}
			}()

			// Every RUNNING record changes only in Status and StopSeq.
			for _, rec := range []jobfmt.JobRecord{runA, runB, runMiss, runNoPend, runSecond} {
				rec.Status = jobfmt.StatusPaused{}
				rec.StopSeq++
				want, eerr := jobfmt.EncodeJobRecord(rec)
				if eerr != nil {
					t.Fatal(eerr)
				}
				got, found, gerr := v.Get(keyspace.JobKey(rec.ID))
				if gerr != nil || !found || !bytes.Equal(got, want) {
					t.Fatalf("job %s = %x (found=%v err=%v), want %x", rec.ID, got, found, gerr, want)
				}
			}
			// Verify the PendingDDL entries of both tables are paused with synced StopSeq.
			for _, table := range []struct {
				id       ids.ObjectID
				wantStop map[ids.JobID]uint64
			}{
				{tblSharedID, map[ids.JobID]uint64{runA.ID: 1, runB.ID: 3}},
				{tblSecondID, map[ids.JobID]uint64{runSecond.ID: 9}},
			} {
				desc, found, derr := catalog.Get(v.Get).Descriptor(table.id)
				if derr != nil || !found {
					t.Fatalf("table %d descriptor missing: found=%v err=%v", table.id, found, derr)
				}
				for _, p := range desc.(*catalog.Table).PendingDDL {
					h := p.DDLHeader()
					stopSeq, ok := table.wantStop[h.JobID]
					if !ok || !h.Paused || h.StopSeq != stopSeq {
						t.Fatalf("table %d pending DDL %+v, want paused stop_seq %d", table.id, h, stopSeq)
					}
					delete(table.wantStop, h.JobID)
				}
				if len(table.wantStop) != 0 {
					t.Fatalf("table %d missing pending DDL headers: %v", table.id, table.wantStop)
				}
			}
			// Verify PAUSED, SUCCEEDED, KILLED, DDL FAILED records and tblPausedID descriptor are byte-identical.
			for _, unchanged := range []struct {
				name string
				key  []byte
				want []byte
			}{
				{"paused_job", keyspace.JobKey(alreadyPaused.ID), rawPaused},
				{"succeeded_job", keyspace.JobKey(succeeded.ID), rawSucceeded},
				{"killed_job", keyspace.JobKey(killed.ID), rawKilled},
				{"failed_ddl_job", keyspace.JobKey(failed.ID), rawFailed},
				{"paused_table_desc", keyspace.DescriptorKey(tblPausedID), descPaused},
				{"no_pending_table_desc", keyspace.DescriptorKey(tblNoPendingID), descNoPending},
			} {
				got, found, gerr := v.Get(unchanged.key)
				if gerr != nil || !found || !bytes.Equal(got, unchanged.want) {
					t.Errorf("%s bytes changed (found=%v err=%v)", unchanged.name, found, gerr)
				}
			}
		})
	}

	t.Run("error_stop_seq_exhausted", func(t *testing.T) {
		exh, rawExh := makeTestDDLJobRecord(t, "019512ef-0000-7000-8000-000000000201", tblMissingID, jobfmt.StatusRunning{}, 1, math.MaxUint64)
		mem, allShards := stageDB(t, []logentry.Mutation{
			logentry.TablePut{Key: keyspace.JobKey(exh.ID), Value: rawExh},
		})
		if _, err := ApplyPreStartFixup(mem, "/stage", allShards, testHistoryFromDBID(t, newID, 1), FixupRestore{}, farFuture); err == nil || !strings.Contains(err.Error(), "stop_seq exhausted") {
			t.Fatalf("err = %v, want stop_seq exhausted", err)
		}
	})

	t.Run("error_stop_seq_mismatch", func(t *testing.T) {
		mis, rawMis := makeTestDDLJobRecord(t, "019512ef-0000-7000-8000-000000000202", tblSharedID, jobfmt.StatusRunning{}, 1, 5)
		descMis := encodeTestPendingTableDesc(t, tblSharedID, []pendingIdxSpec{
			{jobID: mis.ID, indexID: 1, colID: 2, stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY, stopSeq: 2, paused: false},
		})
		mem, allShards := stageDB(t, []logentry.Mutation{
			logentry.TablePut{Key: keyspace.DescriptorKey(tblSharedID), Value: descMis},
			logentry.TablePut{Key: keyspace.JobKey(mis.ID), Value: rawMis},
		})
		if _, err := ApplyPreStartFixup(mem, "/stage", allShards, testHistoryFromDBID(t, newID, 1), FixupRestore{}, farFuture); err == nil || !strings.Contains(err.Error(), "disagrees") {
			t.Fatalf("err = %v, want stop_seq mismatch error", err)
		}
	})

	t.Run("error_non_table_descriptor", func(t *testing.T) {
		nsBytes, err := catalog.EncodeDescriptor(&catalog.Namespace{ID: tblSharedID})
		if err != nil {
			t.Fatal(err)
		}
		bad, rawBad := makeTestDDLJobRecord(t, "019512ef-0000-7000-8000-000000000203", tblSharedID, jobfmt.StatusRunning{}, 1, 0)
		mem, allShards := stageDB(t, []logentry.Mutation{
			logentry.TablePut{Key: keyspace.DescriptorKey(tblSharedID), Value: nsBytes},
			logentry.TablePut{Key: keyspace.JobKey(bad.ID), Value: rawBad},
		})
		if _, err := ApplyPreStartFixup(mem, "/stage", allShards, testHistoryFromDBID(t, newID, 1), FixupRestore{}, farFuture); err == nil || !strings.Contains(err.Error(), "want *catalog.Table") {
			t.Fatalf("err = %v, want non-table descriptor error", err)
		}
	})

	t.Run("error_corrupt_job_record", func(t *testing.T) {
		jid, err := ids.ParseJobID("019512ef-0000-7000-8000-000000000205")
		if err != nil {
			t.Fatal(err)
		}
		mem, allShards := stageDB(t, []logentry.Mutation{
			logentry.TablePut{Key: keyspace.JobKey(jid), Value: []byte{0xff}},
		})
		if _, err := ApplyPreStartFixup(mem, "/stage", allShards, testHistoryFromDBID(t, newID, 1), FixupRestore{}, farFuture); err == nil || !strings.Contains(err.Error(), "decode job "+jid.String()) {
			t.Fatalf("err = %v, want job decode error", err)
		}
	})

	t.Run("error_job_key_id_mismatch", func(t *testing.T) {
		otherID, _ := ids.ParseJobID("019512ef-0000-7000-8000-000000000299")
		_, raw := makeTestDDLJobRecord(t, "019512ef-0000-7000-8000-000000000204", tblMissingID, jobfmt.StatusRunning{}, 1, 0)
		mem, allShards := stageDB(t, []logentry.Mutation{
			logentry.TablePut{Key: keyspace.JobKey(otherID), Value: raw},
		})
		if _, err := ApplyPreStartFixup(mem, "/stage", allShards, testHistoryFromDBID(t, newID, 1), FixupRestore{}, farFuture); err == nil || !strings.Contains(err.Error(), "does not match record ID") {
			t.Fatalf("err = %v, want key/record ID mismatch", err)
		}
	})
}
