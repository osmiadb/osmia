package backupcheck_test

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash/crc32"
	"io"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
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
	return buildSynthArchiveWith(t, dbID, sm, nil, nil, extraWAL, tBase, tSafe)
}

func buildSynthArchiveWith(
	t *testing.T,
	dbID ids.DatabaseID,
	sm shardmap.Map,
	baseMut map[ids.ShardID][]logentry.Mutation,
	prepBase func(ids.ShardID, *statemachine.Machine),
	extraWAL map[ids.ShardID][]struct {
		meta  backupfmt.WalEntryMeta
		entry logentry.Entry
	},
	tBase, tSafe backupfmt.UnixNanos,
) map[string][]byte {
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
		var muts []logentry.Mutation
		if sid == shardmap.MetaID {
			rawID := dbID.Bytes()
			muts = append(muts,
				logentry.TablePut{Key: keyspace.ShardMapKey(), Value: rawSM},
				logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: rawID[:]},
			)
		}
		muts = append(muts, baseMut[sid]...)
		if len(muts) > 0 {
			enc, err := logentry.EncodeEntry(logentry.Entry{
				LSN:        1,
				LeaderTime: time.Unix(0, int64(tBase)).UTC(),
				Mutations:  muts,
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Apply(1, enc); err != nil {
				t.Fatal(err)
			}
		}
		if prepBase != nil {
			prepBase(sid, m)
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
			switch md := mode.(type) {
			case backupcheck.ModeRestoreQuiesced:
				enc, err := catalog.EncodeControlState(catalog.ControlState{
					BackgroundPaused:         true,
					BackgroundPausedAtMicros: opt.Some(md.PausedAt),
				})
				if err != nil {
					t.Fatal(err)
				}
				muts = append(muts, logentry.TablePut{Key: keyspace.ControlStateKey(), Value: enc})
			case backupcheck.ModeClone:
				enc, err := catalog.EncodeControlState(catalog.ControlState{
					BackgroundPaused:         true,
					BackgroundPausedAtMicros: opt.Some(md.PausedAt),
				})
				if err != nil {
					t.Fatal(err)
				}
				muts = append(muts,
					logentry.TablePut{Key: keyspace.ControlStateKey(), Value: enc},
					logentry.TableDeleteRange{Lower: catalog.TokenSpan().Start, Upper: catalog.TokenSpan().End},
					logentry.TableDeleteRange{Lower: catalog.IssuerSpan().Start, Upper: catalog.IssuerSpan().End},
					logentry.TableDeleteRange{Lower: catalog.TokenHashSpan().Start, Upper: catalog.TokenHashSpan().End},
				)
			}
		} else {
			catVer = m.CatalogVersion()
			if _, ok := mode.(backupcheck.ModeClone); ok {
				muts = append(muts,
					logentry.TableDeleteRange{Lower: catalog.TokenSpan().Start, Upper: catalog.TokenSpan().End},
					logentry.TableDeleteRange{Lower: catalog.IssuerSpan().Start, Upper: catalog.IssuerSpan().End},
					logentry.TableDeleteRange{Lower: catalog.TokenHashSpan().Start, Upper: catalog.TokenHashSpan().End},
				)
			}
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
	pos := outboxkey.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: 1, EmitOrdinal: 0}
	metaKey, err := outboxkey.OutboxEntryKey(grp, pos)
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
	payloadKey, err := outboxkey.OutboxPayloadKey(emitHour, grp, pos)
	if err != nil {
		t.Fatal(err)
	}
	payloadVal, err := outboxkey.EncodeOutboxPayload(outboxkey.OutboxPayload{
		EventID:         evID,
		EmittedAtMicros: ids.EpochMicros(t1 / 1000),
		OriginShardID:   shardmap.DataShardID(1),
		Columns:         []byte("body"),
	})
	if err != nil {
		t.Fatal(err)
	}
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
				Mutations: []logentry.Mutation{
					logentry.TablePut{Key: metaKey, Value: metaVal},
					logentry.TablePut{Key: payloadKey, Value: payloadVal},
				},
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
	for _, want := range []string{backupcheck.SceneRestoreExactCut, backupcheck.SceneRestoreOver64Shards, backupcheck.SceneRestoreOutboxCausal, backupcheck.SceneRestorePITR} {
		if scenes[want] == 0 {
			t.Errorf("expected scene %q recorded, got %+v", want, scenes)
		}
	}

	t.Run("completion_scenes_require_clean_verify_and_ref_lsn", func(t *testing.T) {
		refExtra := map[ids.ShardID][]struct {
			meta  backupfmt.WalEntryMeta
			entry logentry.Entry
		}{
			shardmap.GlobalID: {{
				meta: backupfmt.WalEntryMeta{LSN: 1, Time: t1, ShardMapEpoch: 1},
				entry: logentry.Entry{
					LSN: 1, LeaderTime: time.Unix(0, int64(t1)).UTC(), ShardMapEpoch: 1,
					Mutations: []logentry.Mutation{logentry.TablePut{Key: []byte("g"), Value: []byte("v")}},
				},
			}},
			shardmap.DataShardID(1): {{
				meta: backupfmt.WalEntryMeta{LSN: 1, Time: t1, ShardMapEpoch: 1, RefLSN: opt.Some(logentry.LSN(1))},
				entry: logentry.Entry{
					LSN: 1, LeaderTime: time.Unix(0, int64(t1)).UTC(), ShardMapEpoch: 1, RefLSN: opt.Some(logentry.LSN(1)),
					Mutations: []logentry.Mutation{
						logentry.TablePut{Key: metaKey, Value: metaVal},
						logentry.TablePut{Key: payloadKey, Value: payloadVal},
					},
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
		refObjs := buildSynthArchive(t, oldID, sm, refExtra, tBase, tSafe)
		refFS, refDir := materializeRestored(t, refObjs, sm, newID, backupcheck.ModeRestore{}, func(_ vfs.FS, _ string, sid ids.ShardID, m *statemachine.Machine) {
			if sid == shardmap.GlobalID || sid == shardmap.DataShardID(1) {
				enc, err := logentry.EncodeEntry(refExtra[sid][0].entry)
				if err != nil {
					t.Fatal(err)
				}
				if err := m.Apply(1, enc); err != nil {
					t.Fatal(err)
				}
			}
		}, 0)
		cf := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: refObjs, RestoredFS: refFS, RestoredDir: refDir, Target: opt.Some(tCut), NewDBID: newID, Mode: backupcheck.ModeRestore{}, Findings: cf,
		}); err != nil {
			t.Fatal(err)
		}
		if vs := cf.Violations(); len(vs) != 0 {
			t.Fatalf("unexpected violations: %+v", vs)
		}
		for _, want := range backupcheck.CompletionSceneNames {
			if cf.Scenes()[want] == 0 {
				t.Errorf("expected completion scene %q recorded, got %+v", want, cf.Scenes())
			}
		}

		// A corrupted restored shard must not record SceneRestorePITR or SceneRestoreRefLSNAndOutbox.
		badFS, badDir := materializeRestored(t, refObjs, sm, newID, backupcheck.ModeRestore{}, nil, 0)
		bf := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: refObjs, RestoredFS: badFS, RestoredDir: badDir, Target: opt.Some(tCut), NewDBID: newID, Mode: backupcheck.ModeRestore{}, Findings: bf,
		}); err != nil {
			t.Fatal(err)
		}
		if len(bf.Violations()) == 0 {
			t.Fatal("expected violation for missing replayed entries")
		}
		for _, forbidden := range backupcheck.CompletionSceneNames {
			if bf.Scenes()[forbidden] != 0 {
				t.Errorf("scene %q recorded despite OP-2 violation: %+v", forbidden, bf.Scenes())
			}
		}
	})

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

func joinedViolations(f *checkcore.Findings) string {
	var b strings.Builder
	for i, v := range f.Violations() {
		if i > 0 {
			b.WriteByte('\n')
		}
		b.WriteString(v.Invariant)
		b.WriteString(": ")
		b.WriteString(v.Message)
	}
	return b.String()
}

func TestCheckRestoreModesAndMediaDigests(t *testing.T) {
	oldID := testDBID(t, "019512ef-0000-7000-8000-000000000031")
	newID := testDBID(t, "019512ef-0000-7000-8000-000000000032")
	sm := makeMapWithTenants(2)
	tBase := backupfmt.UnixNanos(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano())
	tSafe := backupfmt.UnixNanos(time.Date(2026, 1, 1, 0, 1, 0, 0, time.UTC).UnixNano())
	pausedAt := ids.EpochMicros(tBase / 1000)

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
		shardmap.MetaID:         authMuts,
		shardmap.GlobalID:       authMuts,
		shardmap.DataShardID(1): authMuts,
	}
	objs := buildSynthArchiveWith(t, oldID, sm, baseMut, nil, nil, tBase, tSafe)

	t.Run("mode_restore_quiesced_valid_and_falsify", func(t *testing.T) {
		mode := backupcheck.ModeRestoreQuiesced{PausedAt: pausedAt}
		fsys, dir := materializeRestored(t, objs, sm, newID, mode, nil, 0)
		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, NewDBID: newID, Mode: mode, Findings: f,
		}); err != nil {
			t.Fatal(err)
		}
		if vs := f.Violations(); len(vs) != 0 {
			t.Fatalf("unexpected violations: %+v", vs)
		}
		if f.Scenes()[backupcheck.SceneRestoreQuiesced] == 0 {
			t.Fatalf("expected %s recorded", backupcheck.SceneRestoreQuiesced)
		}

		badFS, badDir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{}, nil, 0)
		bf := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs, RestoredFS: badFS, RestoredDir: badDir, NewDBID: newID, Mode: mode, Findings: bf,
		}); err != nil {
			t.Fatal(err)
		}
		if len(bf.Violations()) == 0 {
			t.Fatal("expected OP-2 violation when ModeRestoreQuiesced sees unpaused Meta")
		}
	})

	t.Run("mode_clone_valid_and_falsify", func(t *testing.T) {
		mode := backupcheck.ModeClone{PausedAt: pausedAt}
		fsys, dir := materializeRestored(t, objs, sm, newID, mode, nil, 0)
		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, NewDBID: newID, Mode: mode, Findings: f,
		}); err != nil {
			t.Fatal(err)
		}
		if vs := f.Violations(); len(vs) != 0 {
			t.Fatalf("unexpected violations: %+v", vs)
		}
		if f.Scenes()[backupcheck.SceneRestoreClone] == 0 {
			t.Fatalf("expected %s recorded", backupcheck.SceneRestoreClone)
		}

		// Retain a forbidden token key on shard_1.
		badFS, badDir := materializeRestored(t, objs, sm, newID, mode, func(_ vfs.FS, _ string, sid ids.ShardID, m *statemachine.Machine) {
			if sid != shardmap.DataShardID(1) {
				return
			}
			next := m.AppliedLSN() + 1
			enc, err := logentry.EncodeEntry(logentry.Entry{
				LSN: next, LeaderTime: m.LeaderTime(), CatalogVersion: m.CatalogVersion(),
				Mutations: []logentry.Mutation{logentry.TablePut{Key: tokKey, Value: []byte("leaked")}},
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Apply(next, enc); err != nil {
				t.Fatal(err)
			}
		}, 0)
		bf := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs, RestoredFS: badFS, RestoredDir: badDir, NewDBID: newID, Mode: mode, Findings: bf,
		}); err != nil {
			t.Fatal(err)
		}
		if len(bf.Violations()) == 0 {
			t.Fatal("expected OP-2 violation when ModeClone retains token key")
		}
	})

	t.Run("stream_lthash_mismatch", func(t *testing.T) {
		badFS, badDir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{}, func(_ vfs.FS, _ string, sid ids.ShardID, m *statemachine.Machine) {
			if sid != shardmap.DataShardID(1) {
				return
			}
			next := m.AppliedLSN() + 1
			enc, err := logentry.EncodeEntry(logentry.Entry{
				LSN: next, LeaderTime: m.LeaderTime(), CatalogVersion: m.CatalogVersion(),
				Mutations: []logentry.Mutation{logentry.StreamAppend{Stream: 7, Position: 0, Events: [][]byte{[]byte("extra-ev")}}},
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Apply(next, enc); err != nil {
				t.Fatal(err)
			}
		}, 0)
		bf := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs, RestoredFS: badFS, RestoredDir: badDir, NewDBID: newID, Mode: backupcheck.ModeRestore{}, Findings: bf,
		}); err != nil {
			t.Fatal(err)
		}
		if got := joinedViolations(bf); !strings.Contains(got, "stream LtHash mismatch") {
			t.Fatalf("violations = %q, want stream LtHash mismatch", got)
		}
	})

	t.Run("columnar_parts_lthash_and_cpart_sha256_mismatch", func(t *testing.T) {
		const tblID = ids.ObjectID(99)
		const tType = ids.TenantTypeID(1)
		tenant := keyspace.ForTenant(tType, "c")
		rowPrefix, err := tablekey.TableRowPrefix(tblID, tenant)
		if err != nil {
			t.Fatal(err)
		}
		mapKey, err := tablekey.RowIdMapKey(tblID, tenant, 1)
		if err != nil {
			t.Fatal(err)
		}
		desc, err := proto.Marshal(&internalv1.Descriptor{Kind: &internalv1.Descriptor_Table{Table: &internalv1.TableDescriptor{TenantTypeId: uint64(tType)}}})
		if err != nil {
			t.Fatal(err)
		}
		rowVal := binary.BigEndian.AppendUint64(binary.AppendUvarint([]byte{0}, 1), 42)
		var partHash [sha256.Size]byte
		colObjs := buildSynthArchiveWith(t, oldID, sm, nil, func(sid ids.ShardID, m *statemachine.Machine) {
			if sid != shardmap.DataShardID(1) {
				return
			}
			enc, err := logentry.EncodeEntry(logentry.Entry{
				LSN: 1, LeaderTime: time.Unix(0, int64(tBase)).UTC(),
				Mutations: []logentry.Mutation{
					logentry.TablePut{Key: keyspace.DescriptorKey(tblID), Value: desc},
					logentry.TablePut{Key: mapKey, Value: []byte("k1")},
					logentry.TablePut{Key: append(rowPrefix, "k1"...), Value: rowVal},
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Apply(1, enc); err != nil {
				t.Fatal(err)
			}
			if ok, err := m.TrackProjection(tblID, tType); err != nil || !ok {
				t.Fatalf("TrackProjection = (%v, %v)", ok, err)
			}
			v, err := m.Views().View()
			if err != nil {
				t.Fatal(err)
			}
			b, err := v.BuildSeal(tblID, tType, []statemachine.SealTarget{{Tenant: tenant, RowID: 1}}, []colpart.Column{{ID: 1, Kind: colpart.KindInt64}}, func(r *colpart.Row, _, value []byte) (bool, error) {
				r.KVBytes = uint32(len(value))
				r.Values = append(r.Values[:0], colpart.Value{Int64: int64(binary.BigEndian.Uint64(value[len(value)-8:]))})
				return true, nil
			})
			if err == nil {
				_, err = m.InstallProjection(b)
			}
			if err := errors.Join(err, v.Close()); err != nil {
				t.Fatal(err)
			}
			parts := m.ColumnarParts()
			if len(parts) != 1 {
				t.Fatalf("ColumnarParts len = %d, want 1", len(parts))
			}
			partHash = parts[0].Hash
		}, nil, tBase, tSafe)

		// Corrupt .cpart bytes -> sha256 mismatch.
		badFS, badDir := materializeRestored(t, colObjs, sm, newID, backupcheck.ModeRestore{}, nil, 0)
		cpartPath := filepath.Join(badDir, "shards", string(shardmap.DataShardID(1)), "columnar", hex.EncodeToString(partHash[:])+".cpart")
		fh, err := badFS.OpenReadWrite(cpartPath)
		if err != nil {
			t.Fatal(err)
		}
		// Flip a byte inside the first chunk payload (after the 37-byte header).
		const off = int64(8 + 4 + 8 + 4 + 9 + 4)
		var one [1]byte
		if _, err := fh.ReadAt(one[:], off); err != nil {
			t.Fatal(err)
		}
		one[0] ^= 0xff
		if _, err := fh.WriteAt(one[:], off); err != nil {
			t.Fatal(err)
		}
		if err := fh.Close(); err != nil {
			t.Fatal(err)
		}
		bf := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: colObjs, RestoredFS: badFS, RestoredDir: badDir, NewDBID: newID, Mode: backupcheck.ModeRestore{}, Findings: bf,
		}); err != nil {
			t.Fatal(err)
		}
		if got := joinedViolations(bf); !strings.Contains(got, "sha256 mismatch") {
			t.Fatalf("violations = %q, want sha256 mismatch", got)
		}

		// Delete ColumnarPart metadata key in restored shard -> columnar parts LtHash mismatch.
		badFS2, badDir2 := materializeRestored(t, colObjs, sm, newID, backupcheck.ModeRestore{}, func(_ vfs.FS, _ string, sid ids.ShardID, m *statemachine.Machine) {
			if sid != shardmap.DataShardID(1) {
				return
			}
			next := m.AppliedLSN() + 1
			enc, err := logentry.EncodeEntry(logentry.Entry{
				LSN: next, LeaderTime: m.LeaderTime(), CatalogVersion: m.CatalogVersion(),
				Mutations: []logentry.Mutation{logentry.TableDelete{Key: tablekey.ColumnarPartKey(tblID, partHash)}},
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Apply(next, enc); err != nil {
				t.Fatal(err)
			}
		}, 0)
		bf2 := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: colObjs, RestoredFS: badFS2, RestoredDir: badDir2, NewDBID: newID, Mode: backupcheck.ModeRestore{}, Findings: bf2,
		}); err != nil {
			t.Fatal(err)
		}
		if got := joinedViolations(bf2); !strings.Contains(got, "columnar parts LtHash mismatch") {
			t.Fatalf("violations = %q, want columnar parts LtHash mismatch", got)
		}
	})
}

func TestCheckRestoreOutboxFalsifiability(t *testing.T) {
	oldID := testDBID(t, "019512ef-0000-7000-8000-000000000041")
	newID := testDBID(t, "019512ef-0000-7000-8000-000000000042")
	sm := makeMapWithTenants(2)
	tBase := backupfmt.UnixNanos(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano())
	tCut := tBase + backupfmt.UnixNanos(10*time.Second)
	tAfter1 := tBase + backupfmt.UnixNanos(12*time.Second)
	tAfter2 := tBase + backupfmt.UnixNanos(14*time.Second)
	tSafe := tBase + backupfmt.UnixNanos(30*time.Second)

	srcTenant := keyspace.ForTenant(1, "snd")
	dstTenant := keyspace.ForTenant(1, "dst")
	evID := [16]byte{9, 8, 7, 6, 5, 4, 3, 2, 1, 10, 11, 12, 13, 14, 15, 16}
	grp := outboxkey.OutboxGroup{Src: srcTenant, Dst: dstTenant, Target: 1}
	pos := outboxkey.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: 1, EmitOrdinal: 0}
	metaKey, err := outboxkey.OutboxEntryKey(grp, pos)
	if err != nil {
		t.Fatal(err)
	}
	makeEntry := func(ts backupfmt.UnixNanos) (outboxkey.HourBucket, []byte, []byte, []byte) {
		h, ok := outboxkey.OutboxHour(ids.EpochMicros(ts / 1000))
		if !ok {
			t.Fatal("OutboxHour failed")
		}
		mv := outboxkey.EncodeOutboxEntry(outboxkey.OutboxEntry{
			EventID: evID, EmittedAtMicros: ids.EpochMicros(ts / 1000), EmitHour: h,
		})
		pk, err := outboxkey.OutboxPayloadKey(h, grp, pos)
		if err != nil {
			t.Fatal(err)
		}
		pv, err := outboxkey.EncodeOutboxPayload(outboxkey.OutboxPayload{
			EventID: evID, EmittedAtMicros: ids.EpochMicros(ts / 1000), OriginShardID: shardmap.DataShardID(1), Columns: []byte("p"),
		})
		if err != nil {
			t.Fatal(err)
		}
		return h, mv, pk, pv
	}
	inboxKey, err := outboxkey.InboxDedupEventKey(dstTenant, evID)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("t3_ge_t4_fails_EV11", func(t *testing.T) {
		_, mv, pk, pv := makeEntry(tBase + backupfmt.UnixNanos(5*time.Second))
		t1 := tBase + backupfmt.UnixNanos(5*time.Second)
		extra := map[ids.ShardID][]struct {
			meta  backupfmt.WalEntryMeta
			entry logentry.Entry
		}{
			shardmap.DataShardID(1): {
				{
					meta: backupfmt.WalEntryMeta{LSN: 1, Time: t1, ShardMapEpoch: 1},
					entry: logentry.Entry{
						LSN: 1, LeaderTime: time.Unix(0, int64(t1)).UTC(), ShardMapEpoch: 1,
						Mutations: []logentry.Mutation{
							logentry.TablePut{Key: metaKey, Value: mv},
							logentry.TablePut{Key: pk, Value: pv},
						},
					},
				},
				{
					meta: backupfmt.WalEntryMeta{LSN: 2, Time: tAfter1, ShardMapEpoch: 1},
					entry: logentry.Entry{
						LSN: 2, LeaderTime: time.Unix(0, int64(tAfter1)).UTC(), ShardMapEpoch: 1,
						Mutations: []logentry.Mutation{logentry.TableDelete{Key: metaKey}},
					},
				},
			},
			shardmap.DataShardID(2): {{
				meta: backupfmt.WalEntryMeta{LSN: 1, Time: tAfter1, ShardMapEpoch: 1},
				entry: logentry.Entry{
					LSN: 1, LeaderTime: time.Unix(0, int64(tAfter1)).UTC(), ShardMapEpoch: 1,
					Mutations: []logentry.Mutation{logentry.TablePut{Key: inboxKey, Value: []byte{1}}},
				},
			}},
		}
		objs := buildSynthArchive(t, oldID, sm, extra, tBase, tSafe)
		fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{}, nil, 0)
		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, Target: opt.Some(tCut), NewDBID: newID, Mode: backupcheck.ModeRestore{}, Findings: f,
		}); err != nil {
			t.Fatal(err)
		}
		if got := joinedViolations(f); !strings.Contains(got, "T3 < T4") {
			t.Fatalf("violations = %q, want T3 < T4 violation", got)
		}
	})

	t.Run("dropped_unacked_outbox_event_fails_EV11", func(t *testing.T) {
		_, mv, pk, pv := makeEntry(tCut)
		extra := map[ids.ShardID][]struct {
			meta  backupfmt.WalEntryMeta
			entry logentry.Entry
		}{
			shardmap.DataShardID(1): {{
				meta: backupfmt.WalEntryMeta{LSN: 1, Time: tCut, ShardMapEpoch: 1},
				entry: logentry.Entry{
					LSN: 1, LeaderTime: time.Unix(0, int64(tCut)).UTC(), ShardMapEpoch: 1,
					Mutations: []logentry.Mutation{
						logentry.TablePut{Key: metaKey, Value: mv},
						logentry.TablePut{Key: pk, Value: pv},
					},
				},
			}},
		}
		objs := buildSynthArchive(t, oldID, sm, extra, tBase, tSafe)
		// Omit shard_1's outbox entry from restored state.
		fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{}, nil, 0)
		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, Target: opt.Some(tCut), NewDBID: newID, Mode: backupcheck.ModeRestore{}, Findings: f,
		}); err != nil {
			t.Fatal(err)
		}
		if got := joinedViolations(f); !strings.Contains(got, "missing from restored outbox") {
			t.Fatalf("violations = %q, want missing from restored outbox", got)
		}
	})

	t.Run("base_seeded_dropped_unacked_outbox_event_fails_EV11", func(t *testing.T) {
		_, mv, pk, pv := makeEntry(tBase)
		baseMut := map[ids.ShardID][]logentry.Mutation{
			shardmap.DataShardID(1): {
				logentry.TablePut{Key: metaKey, Value: mv},
				logentry.TablePut{Key: pk, Value: pv},
			},
		}
		objs := buildSynthArchiveWith(t, oldID, sm, baseMut, nil, nil, tBase, tSafe)
		fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{}, func(_ vfs.FS, _ string, sid ids.ShardID, m *statemachine.Machine) {
			if sid != shardmap.DataShardID(1) {
				return
			}
			next := m.AppliedLSN() + 1
			enc, err := logentry.EncodeEntry(logentry.Entry{
				LSN: next, LeaderTime: m.LeaderTime(), CatalogVersion: m.CatalogVersion(),
				Mutations: []logentry.Mutation{logentry.TableDelete{Key: metaKey}},
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Apply(next, enc); err != nil {
				t.Fatal(err)
			}
		}, 0)
		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, Target: opt.Some(tCut), NewDBID: newID, Mode: backupcheck.ModeRestore{}, Findings: f,
		}); err != nil {
			t.Fatal(err)
		}
		if got := joinedViolations(f); !strings.Contains(got, "missing from restored outbox") {
			t.Fatalf("violations = %q, want missing from restored outbox", got)
		}
	})

	t.Run("orphan_inbox_after_cut_with_valid_t1_lt_t3_fails_EV11", func(t *testing.T) {
		_, mv, pk, pv := makeEntry(tAfter1)
		extra := map[ids.ShardID][]struct {
			meta  backupfmt.WalEntryMeta
			entry logentry.Entry
		}{
			shardmap.DataShardID(1): {{
				meta: backupfmt.WalEntryMeta{LSN: 1, Time: tAfter1, ShardMapEpoch: 1},
				entry: logentry.Entry{
					LSN: 1, LeaderTime: time.Unix(0, int64(tAfter1)).UTC(), ShardMapEpoch: 1,
					Mutations: []logentry.Mutation{
						logentry.TablePut{Key: metaKey, Value: mv},
						logentry.TablePut{Key: pk, Value: pv},
					},
				},
			}},
			shardmap.DataShardID(2): {{
				meta: backupfmt.WalEntryMeta{LSN: 1, Time: tAfter2, ShardMapEpoch: 1},
				entry: logentry.Entry{
					LSN: 1, LeaderTime: time.Unix(0, int64(tAfter2)).UTC(), ShardMapEpoch: 1,
					Mutations: []logentry.Mutation{logentry.TablePut{Key: inboxKey, Value: []byte{1}}},
				},
			}},
		}
		objs := buildSynthArchive(t, oldID, sm, extra, tBase, tSafe)
		fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{}, func(_ vfs.FS, _ string, sid ids.ShardID, m *statemachine.Machine) {
			if sid != shardmap.DataShardID(2) {
				return
			}
			enc, err := logentry.EncodeEntry(extra[sid][0].entry)
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Apply(1, enc); err != nil {
				t.Fatal(err)
			}
		}, 0)
		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, Target: opt.Some(tCut), NewDBID: newID, Mode: backupcheck.ModeRestore{}, Findings: f,
		}); err != nil {
			t.Fatal(err)
		}
		got := joinedViolations(f)
		if !strings.Contains(got, "inbox_dedup contains orphan event") {
			t.Fatalf("violations = %q, want orphan inbox_dedup violation", got)
		}
		if strings.Contains(got, "T1 < T3") {
			t.Fatalf("unexpected T1 < T3 violation when T1 < T3 is valid: %q", got)
		}
	})

	t.Run("missing_outbox_payload_0x20_fails_EV11", func(t *testing.T) {
		_, mv, pk, pv := makeEntry(tCut)
		extra := map[ids.ShardID][]struct {
			meta  backupfmt.WalEntryMeta
			entry logentry.Entry
		}{
			shardmap.DataShardID(1): {{
				meta: backupfmt.WalEntryMeta{LSN: 1, Time: tCut, ShardMapEpoch: 1},
				entry: logentry.Entry{
					LSN: 1, LeaderTime: time.Unix(0, int64(tCut)).UTC(), ShardMapEpoch: 1,
					Mutations: []logentry.Mutation{
						logentry.TablePut{Key: metaKey, Value: mv},
						logentry.TablePut{Key: pk, Value: pv},
					},
				},
			}},
		}
		objs := buildSynthArchive(t, oldID, sm, extra, tBase, tSafe)
		// Restore only 0x1f without its paired 0x20 payload.
		fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{}, func(_ vfs.FS, _ string, sid ids.ShardID, m *statemachine.Machine) {
			if sid != shardmap.DataShardID(1) {
				return
			}
			enc, err := logentry.EncodeEntry(logentry.Entry{
				LSN: 1, LeaderTime: time.Unix(0, int64(tCut)).UTC(), ShardMapEpoch: 1,
				Mutations: []logentry.Mutation{logentry.TablePut{Key: metaKey, Value: mv}},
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
			ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, Target: opt.Some(tCut), NewDBID: newID, Mode: backupcheck.ModeRestore{}, Findings: f,
		}); err != nil {
			t.Fatal(err)
		}
		if got := joinedViolations(f); !strings.Contains(got, "missing paired outbox_payload") {
			t.Fatalf("violations = %q, want missing paired outbox_payload", got)
		}
	})

	t.Run("orphan_retired_dedup_0x22_fails_EV11", func(t *testing.T) {
		h, mv, pk, pv := makeEntry(tAfter1)
		retiredKey, err := outboxkey.RetiredDedupKey(h, dstTenant, evID)
		if err != nil {
			t.Fatal(err)
		}
		extra := map[ids.ShardID][]struct {
			meta  backupfmt.WalEntryMeta
			entry logentry.Entry
		}{
			shardmap.DataShardID(1): {{
				meta: backupfmt.WalEntryMeta{LSN: 1, Time: tAfter1, ShardMapEpoch: 1},
				entry: logentry.Entry{
					LSN: 1, LeaderTime: time.Unix(0, int64(tAfter1)).UTC(), ShardMapEpoch: 1,
					Mutations: []logentry.Mutation{
						logentry.TablePut{Key: metaKey, Value: mv},
						logentry.TablePut{Key: pk, Value: pv},
					},
				},
			}},
			shardmap.DataShardID(2): {{
				meta: backupfmt.WalEntryMeta{LSN: 1, Time: tAfter2, ShardMapEpoch: 1},
				entry: logentry.Entry{
					LSN: 1, LeaderTime: time.Unix(0, int64(tAfter2)).UTC(), ShardMapEpoch: 1,
					Mutations: []logentry.Mutation{logentry.TablePut{Key: inboxKey, Value: []byte{1}}},
				},
			}},
		}
		objs := buildSynthArchive(t, oldID, sm, extra, tBase, tSafe)
		fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{}, func(_ vfs.FS, _ string, sid ids.ShardID, m *statemachine.Machine) {
			if sid != shardmap.DataShardID(2) {
				return
			}
			enc, err := logentry.EncodeEntry(logentry.Entry{
				LSN: 1, LeaderTime: time.Unix(0, int64(tAfter2)).UTC(), ShardMapEpoch: 1,
				Mutations: []logentry.Mutation{logentry.TablePut{Key: retiredKey, Value: []byte{1}}},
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
			ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, Target: opt.Some(tCut), NewDBID: newID, Mode: backupcheck.ModeRestore{}, Findings: f,
		}); err != nil {
			t.Fatal(err)
		}
		if got := joinedViolations(f); !strings.Contains(got, "retired_dedup contains orphan event") {
			t.Fatalf("violations = %q, want orphan retired_dedup violation", got)
		}
	})

	t.Run("base_compacted_t3_ge_t4_fails_EV11", func(t *testing.T) {
		tBase10 := tBase + backupfmt.UnixNanos(10*time.Second)
		tDeliver7 := tBase + backupfmt.UnixNanos(7*time.Second)
		tAck6 := tBase + backupfmt.UnixNanos(6*time.Second)
		retKey, err := outboxkey.OutboxPendingRetireKey(dstTenant, 1)
		if err != nil {
			t.Fatal(err)
		}
		retVal, err := outboxkey.EncodeOutboxRetire(outboxkey.OutboxRetire{
			AckTimeMicros: ids.EpochMicros(tAck6 / 1000),
			EventIDs:      [][16]byte{evID},
		})
		if err != nil {
			t.Fatal(err)
		}
		inboxVal := binary.BigEndian.AppendUint64(nil, uint64(ids.EpochMicros(tDeliver7/1000)))
		baseMut := map[ids.ShardID][]logentry.Mutation{
			shardmap.DataShardID(1): {logentry.TablePut{Key: retKey, Value: retVal}},
			shardmap.DataShardID(2): {logentry.TablePut{Key: inboxKey, Value: inboxVal}},
		}
		objs := buildSynthArchiveWith(t, oldID, sm, baseMut, nil, nil, tBase10, tSafe)
		fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{}, nil, 0)
		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, Target: opt.Some(tBase10 + backupfmt.UnixNanos(2*time.Second)), NewDBID: newID, Mode: backupcheck.ModeRestore{}, Findings: f,
		}); err != nil {
			t.Fatal(err)
		}
		if got := joinedViolations(f); !strings.Contains(got, "T3 < T4") {
			t.Fatalf("violations = %q, want T3 < T4 violation for base-compacted OutboxPendingRetire", got)
		}
	})

	t.Run("multi_base_submicrosecond_wal_emit_beats_base_truncation", func(t *testing.T) {
		tEmit := tBase + backupfmt.UnixNanos(10*time.Second+500*time.Nanosecond)
		tCutSub := tBase + backupfmt.UnixNanos(10*time.Second+200*time.Nanosecond)
		tBase1 := tBase + backupfmt.UnixNanos(20*time.Second)
		_, mv, pk, pv := makeEntry(tEmit)
		emitEntry := logentry.Entry{
			LSN: 1, LeaderTime: time.Unix(0, int64(tEmit)).UTC(), ShardMapEpoch: 1,
			Mutations: []logentry.Mutation{
				logentry.TablePut{Key: metaKey, Value: mv},
				logentry.TablePut{Key: pk, Value: pv},
			},
		}
		extra := map[ids.ShardID][]struct {
			meta  backupfmt.WalEntryMeta
			entry logentry.Entry
		}{
			shardmap.DataShardID(1): {{
				meta:  backupfmt.WalEntryMeta{LSN: 1, Time: tEmit, ShardMapEpoch: 1},
				entry: emitEntry,
			}},
		}
		objs := buildSynthArchive(t, oldID, sm, extra, tBase, tSafe)
		// Materialize the valid restored state from base0 before adding base1.
		fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{}, nil, 0)

		// Publish base1 at 20s on shard_1 containing the microsecond-truncated
		// EmittedAtMicros (10s) of the event emitted at 10s+500ns.
		crcTbl := crc32.MakeTable(crc32.Castagnoli)
		b1Mem := vfs.NewMem()
		sid := shardmap.DataShardID(1)
		m, err := statemachine.Open(b1Mem, string(sid), statemachine.Options{
			Tables:  kv.Options{Clock: clock.Real{}, Timeline: kv.InspectMode{}},
			Streams: stream.Options{Timeline: stream.InspectMode{}},
		})
		if err != nil {
			t.Fatal(err)
		}
		enc, err := logentry.EncodeEntry(emitEntry)
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Apply(1, enc); err != nil {
			t.Fatal(err)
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
			env, err := backupfmt.EncodeEnvelope(oldID, data)
			if err != nil {
				t.Fatal(err)
			}
			objs[objKey.String()] = env
			bfiles = append(bfiles, backupfmt.BaseFile{
				Path: f.Path, SHA256: sum, Size: uint64(len(data)), CRC32C: crc32.Checksum(data, crcTbl),
			})
		}
		if err := errors.Join(snap.Close(), m.Close()); err != nil {
			t.Fatal(err)
		}
		mPayload, err := backupfmt.EncodeBaseManifest(backupfmt.BaseManifest{
			Version: backupfmt.ManifestVersion, DatabaseID: oldID, ShardID: sid,
			CheckpointLSN: 1, CutTime: tBase1, ShardMapEpoch: sm.Epoch, Files: bfiles,
		})
		if err != nil {
			t.Fatal(err)
		}
		mKey, err := backupfmt.BaseManifestKey(sid, 1, 0)
		if err != nil {
			t.Fatal(err)
		}
		mEnv, err := backupfmt.EncodeEnvelope(oldID, mPayload)
		if err != nil {
			t.Fatal(err)
		}
		objs[mKey.String()] = mEnv

		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, Target: opt.Some(tCutSub), NewDBID: newID, Mode: backupcheck.ModeRestore{}, Findings: f,
		}); err != nil {
			t.Fatal(err)
		}
		if vs := f.Violations(); len(vs) != 0 {
			t.Fatalf("unexpected violations: %+v", vs)
		}
	})

	t.Run("outbox_payload_field_mismatch_fails_EV11", func(t *testing.T) {
		_, mv, pk, pv := makeEntry(tCut)
		otherEvID := evID
		otherEvID[0] ^= 0xff
		mismatchCases := []struct {
			name    string
			payload outboxkey.OutboxPayload
		}{
			{
				name: "event_id",
				payload: outboxkey.OutboxPayload{
					EventID: otherEvID, EmittedAtMicros: ids.EpochMicros(tCut / 1000), OriginShardID: shardmap.DataShardID(1), Columns: []byte("p"),
				},
			},
			{
				name: "emitted_at_micros",
				payload: outboxkey.OutboxPayload{
					EventID: evID, EmittedAtMicros: ids.EpochMicros(tAfter1 / 1000), OriginShardID: shardmap.DataShardID(1), Columns: []byte("p"),
				},
			},
		}
		extra := map[ids.ShardID][]struct {
			meta  backupfmt.WalEntryMeta
			entry logentry.Entry
		}{
			shardmap.DataShardID(1): {{
				meta: backupfmt.WalEntryMeta{LSN: 1, Time: tCut, ShardMapEpoch: 1},
				entry: logentry.Entry{
					LSN: 1, LeaderTime: time.Unix(0, int64(tCut)).UTC(), ShardMapEpoch: 1,
					Mutations: []logentry.Mutation{
						logentry.TablePut{Key: metaKey, Value: mv},
						logentry.TablePut{Key: pk, Value: pv},
					},
				},
			}},
		}
		objs := buildSynthArchive(t, oldID, sm, extra, tBase, tSafe)
		for _, tc := range mismatchCases {
			t.Run(tc.name, func(t *testing.T) {
				badPV, err := outboxkey.EncodeOutboxPayload(tc.payload)
				if err != nil {
					t.Fatal(err)
				}
				fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{}, func(_ vfs.FS, _ string, sid ids.ShardID, m *statemachine.Machine) {
					if sid != shardmap.DataShardID(1) {
						return
					}
					enc, err := logentry.EncodeEntry(logentry.Entry{
						LSN: 1, LeaderTime: time.Unix(0, int64(tCut)).UTC(), ShardMapEpoch: 1,
						Mutations: []logentry.Mutation{
							logentry.TablePut{Key: metaKey, Value: mv},
							logentry.TablePut{Key: pk, Value: badPV},
						},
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
					ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, Target: opt.Some(tCut), NewDBID: newID, Mode: backupcheck.ModeRestore{}, Findings: f,
				}); err != nil {
					t.Fatal(err)
				}
				if got := joinedViolations(f); !strings.Contains(got, "does not match outbox_meta entry") {
					t.Fatalf("violations = %q, want outbox_payload mismatch", got)
				}
			})
		}
	})

	t.Run("orphan_outbox_payload_0x20_fails_EV11", func(t *testing.T) {
		_, mv, pk, pv := makeEntry(tAfter1)
		extra := map[ids.ShardID][]struct {
			meta  backupfmt.WalEntryMeta
			entry logentry.Entry
		}{
			shardmap.DataShardID(1): {{
				meta: backupfmt.WalEntryMeta{LSN: 1, Time: tAfter1, ShardMapEpoch: 1},
				entry: logentry.Entry{
					LSN: 1, LeaderTime: time.Unix(0, int64(tAfter1)).UTC(), ShardMapEpoch: 1,
					Mutations: []logentry.Mutation{
						logentry.TablePut{Key: metaKey, Value: mv},
						logentry.TablePut{Key: pk, Value: pv},
					},
				},
			}},
		}
		objs := buildSynthArchive(t, oldID, sm, extra, tBase, tSafe)
		// Restore only 0x20 without its live 0x1f entry.
		fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{}, func(_ vfs.FS, _ string, sid ids.ShardID, m *statemachine.Machine) {
			if sid != shardmap.DataShardID(1) {
				return
			}
			enc, err := logentry.EncodeEntry(logentry.Entry{
				LSN: 1, LeaderTime: time.Unix(0, int64(tAfter1)).UTC(), ShardMapEpoch: 1,
				Mutations: []logentry.Mutation{logentry.TablePut{Key: pk, Value: pv}},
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
			ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, Target: opt.Some(tCut), NewDBID: newID, Mode: backupcheck.ModeRestore{}, Findings: f,
		}); err != nil {
			t.Fatal(err)
		}
		if got := joinedViolations(f); !strings.Contains(got, "outbox_payload contains orphan event") {
			t.Fatalf("violations = %q, want orphan outbox_payload violation", got)
		}
	})
}
