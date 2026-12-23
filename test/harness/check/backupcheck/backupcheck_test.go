package backupcheck_test

import (
	"crypto/sha256"
	"encoding/binary"
	"hash/crc32"
	"io"
	"path/filepath"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/test/harness/check/backupcheck"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
)

func testDBID(t *testing.T, s string) ids.DatabaseID {
	t.Helper()
	id, err := ids.ParseDatabaseID(s)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func makeMapWithTenants(n int) shardmap.Map {
	ranges := make([]shardmap.BucketRange, n)
	var start uint16
	base := keyspace.BucketCount / n
	rem := keyspace.BucketCount % n
	for i := range n {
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
	return shardmap.Map{Epoch: 1, Ranges: ranges}
}

func appendFrame(t *testing.T, dst []byte, meta backupfmt.WalEntryMeta, entry []byte) []byte {
	t.Helper()
	mb, err := backupfmt.EncodeWalEntryMeta(meta)
	if err != nil {
		t.Fatal(err)
	}
	start := len(dst)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(mb)))
	dst = append(dst, mb...)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(entry)))
	dst = append(dst, entry...)
	crc := crc32.Checksum(dst[start:], crc32.MakeTable(crc32.Castagnoli))
	return binary.LittleEndian.AppendUint32(dst, crc)
}

func buildSynthArchive(t *testing.T, dbID ids.DatabaseID, sm shardmap.Map, extraWAL map[ids.ShardID][]struct {
	meta  backupfmt.WalEntryMeta
	entry logentry.Entry
}, tBase, tSafe backupfmt.UnixNanos) map[string][]byte {
	t.Helper()
	objs := map[string][]byte{}
	rawSM, err := shardmap.Marshal(sm)
	if err != nil {
		t.Fatal(err)
	}
	shards := append([]ids.ShardID{shardmap.MetaID, shardmap.GlobalID}, sm.ActiveTenantShards()...)
	var wms []backupfmt.ShardWatermark
	crcTbl := crc32.MakeTable(crc32.Castagnoli)

	for _, sid := range shards {
		mem := vfs.NewMem()
		sdir := string(sid)
		m, err := statemachine.Open(mem, sdir, statemachine.Options{
			CatalogOnly: sid == shardmap.MetaID,
			Tables:      kv.Options{Clock: clock.Real{}, Timeline: kv.InspectMode{}},
			Streams:     stream.Options{Timeline: stream.InspectMode{}},
		})
		if err != nil {
			t.Fatal(err)
		}
		if sid == shardmap.MetaID {
			rawID := dbID.Bytes()
			enc, err := logentry.EncodeEntry(logentry.Entry{
				LSN:        1,
				LeaderTime: time.Unix(0, int64(tBase)).UTC(),
				Mutations: []logentry.Mutation{
					logentry.TablePut{Key: keyspace.ShardMapKey(), Value: rawSM},
					logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: rawID[:]},
				},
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
			objs[objKey.String()] = env
			bfiles = append(bfiles, backupfmt.BaseFile{
				Path:   f.Path,
				SHA256: sum,
				Size:   uint64(len(data)),
				CRC32C: crc32.Checksum(data, crcTbl),
			})
		}
		if err := snap.Close(); err != nil {
			t.Fatal(err)
		}
		baseLSN := m.AppliedLSN()
		if err := m.Close(); err != nil {
			t.Fatal(err)
		}
		mPayload, err := backupfmt.EncodeBaseManifest(backupfmt.BaseManifest{
			Version:       backupfmt.ManifestVersion,
			DatabaseID:    dbID,
			ShardID:       sid,
			CheckpointLSN: baseLSN,
			CutTime:       tBase,
			ShardMapEpoch: sm.Epoch,
			Files:         bfiles,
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
		objs[mKey.String()] = mEnv

		shippedLSN := baseLSN
		if frames := extraWAL[sid]; len(frames) > 0 {
			var walBuf []byte
			firstLSN := frames[0].meta.LSN
			for _, fr := range frames {
				enc, err := logentry.EncodeEntry(fr.entry)
				if err != nil {
					t.Fatal(err)
				}
				walBuf = appendFrame(t, walBuf, fr.meta, enc)
				shippedLSN = fr.meta.LSN
			}
			wKey, err := backupfmt.WalSegmentKey(sid, firstLSN, shippedLSN)
			if err != nil {
				t.Fatal(err)
			}
			wEnv, err := backupfmt.EncodeEnvelope(dbID, walBuf)
			if err != nil {
				t.Fatal(err)
			}
			objs[wKey.String()] = wEnv
		}
		wms = append(wms, backupfmt.ShardWatermark{ShardID: sid, ShippedLSN: shippedLSN, HighTime: tSafe})
	}

	writer, err := backupfmt.ParseWriterID("single")
	if err != nil {
		t.Fatal(err)
	}
	wmPayload, err := backupfmt.EncodeNodeWatermarks(backupfmt.NodeWatermarks{
		DatabaseID: dbID,
		WriterID:   writer,
		Watermarks: wms,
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
	objs[wmKey.String()] = wmEnv
	return objs
}

func materializeRestored(t *testing.T, objs map[string][]byte, sm shardmap.Map, newDBID ids.DatabaseID, mode backupcheck.FixupMode, mutate func(vfs.FS, string, ids.ShardID, *statemachine.Machine), seedOffset logentry.LSN) (vfs.FS, string) {
	t.Helper()
	fsys := vfs.NewMem()
	dir := "/restored"
	if err := vfs.MkdirAll(fsys, filepath.Join(dir, "shards")); err != nil {
		t.Fatal(err)
	}
	shards := append([]ids.ShardID{shardmap.MetaID, shardmap.GlobalID}, sm.ActiveTenantShards()...)
	var seeds []commitlog.SeedShard
	for _, sid := range shards {
		sdir := filepath.Join(dir, "shards", string(sid))
		if err := vfs.MkdirAll(fsys, sdir); err != nil {
			t.Fatal(err)
		}
		var baseM backupfmt.BaseManifest
		for k, env := range objs {
			if len(k) > len("shards/"+string(sid)+"/bases/") && k[:len("shards/"+string(sid)+"/bases/")] == "shards/"+string(sid)+"/bases/" {
				_, payload, err := backupfmt.DecodeEnvelope(env)
				if err != nil {
					t.Fatal(err)
				}
				baseM, err = backupfmt.DecodeBaseManifest(payload)
				if err != nil {
					t.Fatal(err)
				}
			}
		}
		for _, f := range baseM.Files {
			objKey, _ := backupfmt.ObjectBlobKey(sid, f.SHA256)
			_, payload, err := backupfmt.DecodeEnvelope(objs[objKey.String()])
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
			if _, err := fh.Write(payload); err != nil {
				t.Fatal(err)
			}
			if err := fh.Close(); err != nil {
				t.Fatal(err)
			}
		}
		m, err := statemachine.Open(fsys, sdir, statemachine.Options{
			CatalogOnly: sid == shardmap.MetaID,
			Tables:      kv.Options{Clock: clock.Real{}, Timeline: kv.InspectMode{}},
			Streams:     stream.Options{Timeline: stream.InspectMode{}},
		})
		if err != nil {
			t.Fatal(err)
		}
		var muts []logentry.Mutation
		var catVer logentry.LSN
		if sid == shardmap.MetaID {
			raw := newDBID.Bytes()
			muts = append(muts, logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: raw[:]})
			if q, ok := mode.(backupcheck.ModeRestoreQuiesced); ok {
				enc, err := catalog.EncodeControlState(catalog.ControlState{
					BackgroundPaused:         true,
					BackgroundPausedAtMicros: opt.Some(q.PausedAt),
				})
				if err != nil {
					t.Fatal(err)
				}
				muts = append(muts, logentry.TablePut{Key: keyspace.ControlStateKey(), Value: enc})
			}
		} else {
			catVer = m.CatalogVersion()
		}
		if len(muts) > 0 {
			next := m.AppliedLSN() + 1
			enc, err := logentry.EncodeEntry(logentry.Entry{LSN: next, LeaderTime: m.LeaderTime(), CatalogVersion: catVer, Mutations: muts})
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Apply(next, enc); err != nil {
				t.Fatal(err)
			}
		}
		if mutate != nil {
			mutate(fsys, dir, sid, m)
		}
		if err := m.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		applied := m.AppliedLSN()
		if err := m.Close(); err != nil {
			t.Fatal(err)
		}
		if sid == shardmap.MetaID && seedOffset > 0 && applied >= seedOffset {
			applied -= seedOffset
		}
		seeds = append(seeds, commitlog.SeedShard{ShardID: sid, AppliedLSN: applied})
	}
	if err := commitlog.Seed(fsys, filepath.Join(dir, "wal"), seeds); err != nil {
		t.Fatal(err)
	}
	return fsys, dir
}

func TestCheckRestoreAndFalsifiability(t *testing.T) {
	oldID := testDBID(t, "019512ef-0000-7000-8000-000000000001")
	newID := testDBID(t, "019512ef-0000-7000-8000-000000000002")
	sm := makeMapWithTenants(2)
	tBase := backupfmt.UnixNanos(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano())
	tSafe := backupfmt.UnixNanos(time.Date(2026, 1, 1, 0, 1, 0, 0, time.UTC).UnixNano())
	objs := buildSynthArchive(t, oldID, sm, nil, tBase, tSafe)

	t.Run("valid_restore", func(t *testing.T) {
		fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{}, nil, 0)
		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, NewDBID: newID, Mode: backupcheck.ModeRestore{}, Findings: f,
		}); err != nil {
			t.Fatal(err)
		}
		if vs := f.Violations(); len(vs) != 0 {
			t.Fatalf("unexpected violations: %+v", vs)
		}
	})

	t.Run("unexpected_extra_key_fails_OP2", func(t *testing.T) {
		fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{}, func(_ vfs.FS, _ string, sid ids.ShardID, m *statemachine.Machine) {
			if sid != shardmap.GlobalID {
				return
			}
			enc, err := logentry.EncodeEntry(logentry.Entry{
				LSN: 1, LeaderTime: time.Unix(0, int64(tBase)).UTC(),
				Mutations: []logentry.Mutation{logentry.TablePut{Key: []byte{0x01, 'x'}, Value: []byte("extra")}},
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Apply(1, enc); err != nil {
				t.Fatal(err)
			}
		}, 0)
		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, NewDBID: newID, Mode: backupcheck.ModeRestore{}, Findings: f,
		}); err != nil {
			t.Fatal(err)
		}
		if len(f.Violations()) == 0 {
			t.Fatal("expected OP-2 violation for extra key, got none")
		}
	})

	t.Run("pre_fixup_seed_lsn_fails_OP2", func(t *testing.T) {
		fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{}, nil, 1)
		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, NewDBID: newID, Mode: backupcheck.ModeRestore{}, Findings: f,
		}); err != nil {
			t.Fatal(err)
		}
		if len(f.Violations()) == 0 {
			t.Fatal("expected OP-2 violation for pre-fixup seed LSN, got none")
		}
	})

	t.Run("forbidden_aux_file_fails_OP2", func(t *testing.T) {
		fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{}, nil, 0)
		fh, err := fsys.Create(filepath.Join(dir, "uptime"))
		if err != nil {
			t.Fatal(err)
		}
		if err := fh.Close(); err != nil {
			t.Fatal(err)
		}
		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, NewDBID: newID, Mode: backupcheck.ModeRestore{}, Findings: f,
		}); err != nil {
			t.Fatal(err)
		}
		if len(f.Violations()) == 0 {
			t.Fatal("expected OP-2 violation for uptime file, got none")
		}
	})
}

func TestCheckRestoreOutboxCausalAndOver64Shards(t *testing.T) {
	oldID := testDBID(t, "019512ef-0000-7000-8000-000000000011")
	newID := testDBID(t, "019512ef-0000-7000-8000-000000000012")
	sm := makeMapWithTenants(65)
	tBase := backupfmt.UnixNanos(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano())
	t1 := tBase + backupfmt.UnixNanos(10*time.Second)
	t3 := tBase + backupfmt.UnixNanos(12*time.Second)
	tSafe := tBase + backupfmt.UnixNanos(30*time.Second)
	tCut := t1 // equal timestamp T == T1

	srcTenant := keyspace.ForTenant(1, "snd")
	dstTenant := keyspace.ForTenant(1, "dst")
	evID := [16]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	grp := outboxkey.OutboxGroup{Src: srcTenant, Dst: dstTenant, Target: 1}
	metaKey, err := outboxkey.OutboxEntryKey(grp, outboxkey.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: 1, EmitOrdinal: 0})
	if err != nil {
		t.Fatal(err)
	}
	emitHour, ok := outboxkey.OutboxHour(ids.EpochMicros(t1 / 1000))
	if !ok {
		t.Fatal("OutboxHour failed")
	}
	metaVal := outboxkey.EncodeOutboxEntry(outboxkey.OutboxEntry{
		EventID:         evID,
		EmittedAtMicros: ids.EpochMicros(t1 / 1000),
		EmitHour:        emitHour,
	})
	inboxKey, err := outboxkey.InboxDedupEventKey(dstTenant, evID)
	if err != nil {
		t.Fatal(err)
	}

	extra := map[ids.ShardID][]struct {
		meta  backupfmt.WalEntryMeta
		entry logentry.Entry
	}{
		shardmap.DataShardID(1): {{
			meta: backupfmt.WalEntryMeta{LSN: 1, Time: t1, ShardMapEpoch: 1},
			entry: logentry.Entry{
				LSN: 1, LeaderTime: time.Unix(0, int64(t1)).UTC(), ShardMapEpoch: 1,
				Mutations: []logentry.Mutation{logentry.TablePut{Key: metaKey, Value: metaVal}},
			},
		}},
		shardmap.DataShardID(2): {{
			meta: backupfmt.WalEntryMeta{LSN: 1, Time: t3, ShardMapEpoch: 1},
			entry: logentry.Entry{
				LSN: 1, LeaderTime: time.Unix(0, int64(t3)).UTC(), ShardMapEpoch: 1,
				Mutations: []logentry.Mutation{logentry.TablePut{Key: inboxKey, Value: []byte{1}}},
			},
		}},
	}
	objs := buildSynthArchive(t, oldID, sm, extra, tBase, tSafe)
	fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{}, func(_ vfs.FS, _ string, sid ids.ShardID, m *statemachine.Machine) {
		if sid == shardmap.DataShardID(1) {
			enc, err := logentry.EncodeEntry(extra[sid][0].entry)
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Apply(1, enc); err != nil {
				t.Fatal(err)
			}
		}
	}, 0)

	f := checkcore.NewFindings(nil, nil)
	if err := backupcheck.CheckRestore(backupcheck.Input{
		ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, Target: opt.Some(tCut), NewDBID: newID, Mode: backupcheck.ModeRestore{}, Findings: f,
	}); err != nil {
		t.Fatal(err)
	}
	if vs := f.Violations(); len(vs) != 0 {
		t.Fatalf("unexpected violations: %+v", vs)
	}
	scenes := f.Scenes()
	for _, want := range []string{backupcheck.SceneRestoreExactCut, backupcheck.SceneRestoreOver64Shards, backupcheck.SceneRestoreOutboxCausal} {
		if scenes[want] == 0 {
			t.Errorf("expected scene %q recorded, got %+v", want, scenes)
		}
	}

	t.Run("orphan_inbox_after_cut_fails_EV11", func(t *testing.T) {
		// Emit at t3 > tCut while inbox entry is placed on shard_2 at t1 <= tCut.
		badExtra := map[ids.ShardID][]struct {
			meta  backupfmt.WalEntryMeta
			entry logentry.Entry
		}{
			shardmap.DataShardID(1): {{
				meta: backupfmt.WalEntryMeta{LSN: 1, Time: t3, ShardMapEpoch: 1},
				entry: logentry.Entry{
					LSN: 1, LeaderTime: time.Unix(0, int64(t3)).UTC(), ShardMapEpoch: 1,
					Mutations: []logentry.Mutation{logentry.TablePut{Key: metaKey, Value: metaVal}},
				},
			}},
			shardmap.DataShardID(2): {{
				meta: backupfmt.WalEntryMeta{LSN: 1, Time: t1, ShardMapEpoch: 1},
				entry: logentry.Entry{
					LSN: 1, LeaderTime: time.Unix(0, int64(t1)).UTC(), ShardMapEpoch: 1,
					Mutations: []logentry.Mutation{logentry.TablePut{Key: inboxKey, Value: []byte{1}}},
				},
			}},
		}
		badObjs := buildSynthArchive(t, oldID, sm, badExtra, tBase, tSafe)
		badFS, badDir := materializeRestored(t, badObjs, sm, newID, backupcheck.ModeRestore{}, func(_ vfs.FS, _ string, sid ids.ShardID, m *statemachine.Machine) {
			if sid == shardmap.DataShardID(2) {
				enc, err := logentry.EncodeEntry(badExtra[sid][0].entry)
				if err != nil {
					t.Fatal(err)
				}
				if err := m.Apply(1, enc); err != nil {
					t.Fatal(err)
				}
			}
		}, 0)
		bf := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: badObjs, RestoredFS: badFS, RestoredDir: badDir, Target: opt.Some(tCut), NewDBID: newID, Mode: backupcheck.ModeRestore{}, Findings: bf,
		}); err != nil {
			t.Fatal(err)
		}
		if len(bf.Violations()) == 0 {
			t.Fatal("expected EV-11 violation for orphan inbox_dedup and HLC skew, got none")
		}
	})
}
