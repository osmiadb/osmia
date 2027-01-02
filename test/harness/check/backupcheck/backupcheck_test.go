package backupcheck_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/colpart"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/format/stamp"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/test/harness/archive"
	"github.com/osmiadb/osmia/test/harness/archive/archivetest"
	"github.com/osmiadb/osmia/test/harness/check/backupcheck"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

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
	b, _, _, _ := buildSynthArchiveBuilder(t, dbID, sm, baseMut, prepBase, extraWAL, tBase, tSafe)
	return b.Objects()
}

func buildSynthArchiveBuilder(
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
) (*archivetest.Builder, backupfmt.HistoryRef, backupfmt.CommitID, backupfmt.BaseState) {
	t.Helper()
	b := archivetest.New(dbID)
	histID, err := archivetest.MakeHistoryID(1)
	if err != nil {
		t.Fatal(err)
	}
	hist, err := b.StartHistory(1, 1, histID, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), tBase)
	if err != nil {
		t.Fatal(err)
	}
	rawSM, err := shardmap.Marshal(sm)
	if err != nil {
		t.Fatal(err)
	}
	shards := append([]ids.ShardID{shardmap.MetaID, shardmap.GlobalID}, sm.ActiveTenantShards()...)
	var (
		baseStates []backupfmt.ShardBase
		commitWAL  []backupfmt.CommitWAL
		ends       []backupfmt.ShardEnd
	)
	commitCut := tSafe
	for _, sid := range shards {
		for _, fr := range extraWAL[sid] {
			commitCut = max(commitCut, fr.meta.Time)
		}
	}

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
			rawID := testHistoryFromDBID(t, dbID, 1).Bytes()
			rawKey := testStampKeyBytes(0x11)
			muts = append(muts,
				logentry.TablePut{Key: keyspace.ShardMapKey(), Value: rawSM},
				logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: rawID[:]},
				logentry.TablePut{Key: keyspace.StampSigningKeyKey(), Value: rawKey[:]},
			)
		}
		muts = append(muts, baseMut[sid]...)
		if len(muts) > 0 {
			enc, err := logentry.EncodeEntry(logentry.Entry{
				LSN:        1,
				LeaderTime: ids.StampOf(time.Unix(0, int64(tBase)).UTC()),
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
		var specs []archivetest.FileSpec
		for _, f := range snap.Files() {
			sr, err := snap.Open(f.Path)
			if err != nil {
				t.Fatal(err)
			}
			data, err := io.ReadAll(sr)
			if err != nil {
				t.Fatal(err)
			}
			specs = append(specs, archivetest.FileSpec{Path: f.Path, Data: data})
		}
		if err := snap.Close(); err != nil {
			t.Fatal(err)
		}
		baseLSN := m.AppliedLSN()
		if err := m.Close(); err != nil {
			t.Fatal(err)
		}
		sb, err := b.PutBase(hist, 1, sid, baseLSN, tBase, backupfmt.Place{History: 1, Seq: 1}, specs, tBase)
		if err != nil {
			t.Fatal(err)
		}
		baseStates = append(baseStates, sb)

		shippedLSN := baseLSN
		if frames := extraWAL[sid]; len(frames) > 0 {
			var frameSpecs []archivetest.WALFrameSpec
			for _, fr := range frames {
				enc, err := logentry.EncodeEntry(fr.entry)
				if err != nil {
					t.Fatal(err)
				}
				frameSpecs = append(frameSpecs, archivetest.WALFrameSpec{Meta: fr.meta, Entry: enc})
				shippedLSN = fr.meta.LSN
			}
			walBuf, err := archivetest.EncodeWALFrames(frameSpecs)
			if err != nil {
				t.Fatal(err)
			}
			commitWAL = append(commitWAL, backupfmt.CommitWAL{
				ShardID:  sid,
				FirstLSN: frames[0].meta.LSN,
				LastLSN:  frames[len(frames)-1].meta.LSN,
				Payload:  backupfmt.InlineWAL{Frames: walBuf},
			})
		}
		ends = append(ends, backupfmt.ShardEnd{ShardID: sid, LSN: shippedLSN})
	}
	state := backupfmt.BaseState{Bases: baseStates}
	_, cid, err := b.PutCommit(hist, backupfmt.Commit{
		Place:      backupfmt.Place{History: 1, Seq: 1},
		BootSeq:    1,
		CutTime:    commitCut,
		Restorable: true,
		Ends:       ends,
		WAL:        commitWAL,
		Bases:      backupfmt.NewBases{State: state},
	})
	if err != nil {
		t.Fatal(err)
	}
	return b, hist, cid, state
}

func materializeRestored(t *testing.T, objs map[string][]byte, sm shardmap.Map, newDBID ids.DatabaseID, mode backupcheck.FixupMode, mutate func(vfs.FS, string, ids.ShardID, *statemachine.Machine), seedOffset logentry.LSN) (vfs.FS, string) {
	t.Helper()
	destOpt, findings := archive.Read(objs)
	if len(findings) > 0 {
		t.Fatalf("archive findings: %v", findings)
	}
	dest, ok := destOpt.Get()
	if !ok {
		t.Fatal("archive unreadable")
	}
	snap, ok := dest.Latest().(archive.Snapshot)
	if !ok {
		t.Fatalf("Latest() = %T, want Snapshot", dest.Latest())
	}
	snapByShard := map[ids.ShardID]archive.ShardSnapshot{}
	for _, ss := range snap.Shards {
		snapByShard[ss.ShardID] = ss
	}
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
		for _, f := range snapByShard[sid].Files {
			full := filepath.Join(sdir, filepath.FromSlash(f.Meta.Path))
			if err := vfs.MkdirAll(fsys, filepath.Dir(full)); err != nil {
				t.Fatal(err)
			}
			fh, err := fsys.Create(full)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := fh.Write(f.Data); err != nil {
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
			raw := testHistoryFromDBID(t, newDBID, 1).Bytes()
			rawKey := testStampKeyBytes(0x22)
			muts = append(muts,
				logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: raw[:]},
				logentry.TablePut{Key: keyspace.StampSigningKeyKey(), Value: rawKey[:]},
			)
			switch md := mode.(type) {
			case backupcheck.ModeRestore:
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
			stamp := ids.Stamp(0)
			if last, ok := m.LeaderTime().Get(); ok {
				stamp = last.Next()
			}
			enc, err := logentry.EncodeEntry(logentry.Entry{LSN: next, LeaderTime: stamp, CatalogVersion: catVer, Mutations: muts})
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

const testRestorePausedAt ids.EpochMicros = 1700000000000000

func TestCheckRestoreAndFalsifiability(t *testing.T) {
	oldID := testDBID(t, "019512ef-0000-7000-8000-000000000001")
	newID := testDBID(t, "019512ef-0000-7000-8000-000000000002")
	sm := makeMapWithTenants(2)
	tBase := backupfmt.UnixNanos(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano())
	tSafe := backupfmt.UnixNanos(time.Date(2026, 1, 1, 0, 1, 0, 0, time.UTC).UnixNano())
	objs := buildSynthArchive(t, oldID, sm, nil, tBase, tSafe)

	t.Run("valid_restore", func(t *testing.T) {
		fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, nil, 0)
		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, NewHistory: testHistoryFromDBID(t, newID, 1), Mode: backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, Findings: f,
		}); err != nil {
			t.Fatal(err)
		}
		if vs := f.Violations(); len(vs) != 0 {
			t.Fatalf("unexpected violations: %+v", vs)
		}
	})

	t.Run("unexpected_extra_key_fails_OP2", func(t *testing.T) {
		fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, func(_ vfs.FS, _ string, sid ids.ShardID, m *statemachine.Machine) {
			if sid != shardmap.GlobalID {
				return
			}
			enc, err := logentry.EncodeEntry(logentry.Entry{
				LSN: 1, LeaderTime: ids.StampOf(time.Unix(0, int64(tBase)).UTC()),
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
			ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, NewHistory: testHistoryFromDBID(t, newID, 1), Mode: backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, Findings: f,
		}); err != nil {
			t.Fatal(err)
		}
		if len(f.Violations()) == 0 {
			t.Fatal("expected OP-2 violation for extra key, got none")
		}
	})

	t.Run("pre_fixup_seed_lsn_fails_OP2", func(t *testing.T) {
		fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, nil, 1)
		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, NewHistory: testHistoryFromDBID(t, newID, 1), Mode: backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, Findings: f,
		}); err != nil {
			t.Fatal(err)
		}
		if len(f.Violations()) == 0 {
			t.Fatal("expected OP-2 violation for pre-fixup seed LSN, got none")
		}
	})

	t.Run("forbidden_aux_file_fails_OP2", func(t *testing.T) {
		fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, nil, 0)
		fh, err := fsys.Create(filepath.Join(dir, "uptime"))
		if err != nil {
			t.Fatal(err)
		}
		if err := fh.Close(); err != nil {
			t.Fatal(err)
		}
		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, NewHistory: testHistoryFromDBID(t, newID, 1), Mode: backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, Findings: f,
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
	emitHour, ok := outboxkey.OutboxHour(ids.Stamp(t1 / 1000))
	if !ok {
		t.Fatal("OutboxHour failed")
	}
	metaVal := outboxkey.EncodeOutboxEntry(outboxkey.OutboxEntry{
		EventID:         evID,
		EmittedAtMicros: ids.Stamp(t1 / 1000),
		EmitHour:        emitHour,
	})
	payloadKey, err := outboxkey.OutboxPayloadKey(emitHour, grp, pos)
	if err != nil {
		t.Fatal(err)
	}
	payloadVal, err := outboxkey.EncodeOutboxPayload(outboxkey.OutboxPayload{
		EventID:         evID,
		EmittedAtMicros: ids.Stamp(t1 / 1000),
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
				LSN: 1, LeaderTime: ids.StampOf(time.Unix(0, int64(t1)).UTC()), ShardMapEpoch: 1,
				Mutations: []logentry.Mutation{
					logentry.TablePut{Key: metaKey, Value: metaVal},
					logentry.TablePut{Key: payloadKey, Value: payloadVal},
				},
			},
		}},
		shardmap.DataShardID(2): {{
			meta: backupfmt.WalEntryMeta{LSN: 1, Time: t3, ShardMapEpoch: 1},
			entry: logentry.Entry{
				LSN: 1, LeaderTime: ids.StampOf(time.Unix(0, int64(t3)).UTC()), ShardMapEpoch: 1,
				Mutations: []logentry.Mutation{logentry.TablePut{Key: inboxKey, Value: []byte{1}}},
			},
		}},
	}
	objs := buildSynthArchive(t, oldID, sm, extra, tBase, tSafe)
	fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, func(_ vfs.FS, _ string, sid ids.ShardID, m *statemachine.Machine) {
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
		ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, Target: opt.Some(tCut), NewHistory: testHistoryFromDBID(t, newID, 1), Mode: backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, Findings: f,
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
					LSN: 1, LeaderTime: ids.StampOf(time.Unix(0, int64(t1)).UTC()), ShardMapEpoch: 1,
					Mutations: []logentry.Mutation{logentry.TablePut{Key: []byte("g"), Value: []byte("v")}},
				},
			}},
			shardmap.DataShardID(1): {{
				meta: backupfmt.WalEntryMeta{LSN: 1, Time: t1, ShardMapEpoch: 1, RefLSN: opt.Some(logentry.LSN(1))},
				entry: logentry.Entry{
					LSN: 1, LeaderTime: ids.StampOf(time.Unix(0, int64(t1)).UTC()), ShardMapEpoch: 1, RefLSN: opt.Some(logentry.LSN(1)),
					Mutations: []logentry.Mutation{
						logentry.TablePut{Key: metaKey, Value: metaVal},
						logentry.TablePut{Key: payloadKey, Value: payloadVal},
					},
				},
			}},
			shardmap.DataShardID(2): {{
				meta: backupfmt.WalEntryMeta{LSN: 1, Time: t3, ShardMapEpoch: 1},
				entry: logentry.Entry{
					LSN: 1, LeaderTime: ids.StampOf(time.Unix(0, int64(t3)).UTC()), ShardMapEpoch: 1,
					Mutations: []logentry.Mutation{logentry.TablePut{Key: inboxKey, Value: []byte{1}}},
				},
			}},
		}
		refObjs := buildSynthArchive(t, oldID, sm, refExtra, tBase, tSafe)
		refFS, refDir := materializeRestored(t, refObjs, sm, newID, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, func(_ vfs.FS, _ string, sid ids.ShardID, m *statemachine.Machine) {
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
			ArchiveObjects: refObjs, RestoredFS: refFS, RestoredDir: refDir, Target: opt.Some(tCut), NewHistory: testHistoryFromDBID(t, newID, 1), Mode: backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, Findings: cf,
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

		// A corrupted restored shard must not record SceneRestorePITR or SceneRestoreRefLSN.
		badFS, badDir := materializeRestored(t, refObjs, sm, newID, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, nil, 0)
		bf := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: refObjs, RestoredFS: badFS, RestoredDir: badDir, Target: opt.Some(tCut), NewHistory: testHistoryFromDBID(t, newID, 1), Mode: backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, Findings: bf,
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

	t.Run("ref_lsn_without_outbox_records_restore_ref_lsn", func(t *testing.T) {
		refOnlyExtra := map[ids.ShardID][]struct {
			meta  backupfmt.WalEntryMeta
			entry logentry.Entry
		}{
			shardmap.GlobalID: {{
				meta: backupfmt.WalEntryMeta{LSN: 1, Time: t1, ShardMapEpoch: 1},
				entry: logentry.Entry{
					LSN: 1, LeaderTime: ids.StampOf(time.Unix(0, int64(t1)).UTC()), ShardMapEpoch: 1,
					Mutations: []logentry.Mutation{logentry.TablePut{Key: []byte("g"), Value: []byte("v")}},
				},
			}},
			shardmap.DataShardID(1): {{
				meta: backupfmt.WalEntryMeta{LSN: 1, Time: t1, ShardMapEpoch: 1, RefLSN: opt.Some(logentry.LSN(1))},
				entry: logentry.Entry{
					LSN: 1, LeaderTime: ids.StampOf(time.Unix(0, int64(t1)).UTC()), ShardMapEpoch: 1, RefLSN: opt.Some(logentry.LSN(1)),
					Mutations: []logentry.Mutation{logentry.TablePut{Key: []byte("d"), Value: []byte("v")}},
				},
			}},
		}
		refObjs := buildSynthArchive(t, oldID, sm, refOnlyExtra, tBase, tSafe)
		refFS, refDir := materializeRestored(t, refObjs, sm, newID, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, func(_ vfs.FS, _ string, sid ids.ShardID, m *statemachine.Machine) {
			if sid == shardmap.GlobalID || sid == shardmap.DataShardID(1) {
				enc, err := logentry.EncodeEntry(refOnlyExtra[sid][0].entry)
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
			ArchiveObjects: refObjs, RestoredFS: refFS, RestoredDir: refDir, Target: opt.Some(tCut), NewHistory: testHistoryFromDBID(t, newID, 1), Mode: backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, Findings: cf,
		}); err != nil {
			t.Fatal(err)
		}
		if vs := cf.Violations(); len(vs) != 0 {
			t.Fatalf("unexpected violations: %+v", vs)
		}
		if cf.Scenes()[backupcheck.SceneRestoreRefLSN] == 0 {
			t.Fatalf("expected %s recorded without outbox, got %+v", backupcheck.SceneRestoreRefLSN, cf.Scenes())
		}
		if cf.Scenes()[backupcheck.SceneRestoreOutboxCausal] != 0 {
			t.Fatalf("unexpected %s recorded without outbox, got %+v", backupcheck.SceneRestoreOutboxCausal, cf.Scenes())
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
					LSN: 1, LeaderTime: ids.StampOf(time.Unix(0, int64(t3)).UTC()), ShardMapEpoch: 1,
					Mutations: []logentry.Mutation{logentry.TablePut{Key: metaKey, Value: metaVal}},
				},
			}},
			shardmap.DataShardID(2): {{
				meta: backupfmt.WalEntryMeta{LSN: 1, Time: t1, ShardMapEpoch: 1},
				entry: logentry.Entry{
					LSN: 1, LeaderTime: ids.StampOf(time.Unix(0, int64(t1)).UTC()), ShardMapEpoch: 1,
					Mutations: []logentry.Mutation{logentry.TablePut{Key: inboxKey, Value: []byte{1}}},
				},
			}},
		}
		badObjs := buildSynthArchive(t, oldID, sm, badExtra, tBase, tSafe)
		badFS, badDir := materializeRestored(t, badObjs, sm, newID, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, func(_ vfs.FS, _ string, sid ids.ShardID, m *statemachine.Machine) {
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
			ArchiveObjects: badObjs, RestoredFS: badFS, RestoredDir: badDir, Target: opt.Some(tCut), NewHistory: testHistoryFromDBID(t, newID, 1), Mode: backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, Findings: bf,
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

func mutateMetaKey(t *testing.T, mut logentry.Mutation) func(vfs.FS, string, ids.ShardID, *statemachine.Machine) {
	t.Helper()
	return func(_ vfs.FS, _ string, sid ids.ShardID, m *statemachine.Machine) {
		if sid != shardmap.MetaID {
			return
		}
		next := m.AppliedLSN() + 1
		last, _ := m.LeaderTime().Get()
		enc, eerr := logentry.EncodeEntry(logentry.Entry{
			LSN:        next,
			LeaderTime: last.Add(ids.DurationMicrosOf(time.Second)),
			Mutations:  []logentry.Mutation{mut},
		})
		if eerr != nil {
			t.Fatal(eerr)
		}
		if eerr := m.Apply(next, enc); eerr != nil {
			t.Fatal(eerr)
		}
	}
}

func TestCheckRestoreCausalPairs(t *testing.T) {
	fx := newPreSendFixture(t)
	sm := shardmap.Default()
	oldID := testDBID(t, "019512ef-0000-7000-8000-000000000201")
	newID := testDBID(t, "019512ef-0000-7000-8000-000000000202")
	tBase := backupfmt.UnixNanos(fx.t0.UnixNano())
	tSafe := backupfmt.UnixNanos(fx.t0.Add(time.Minute).UnixNano())

	pair0 := history.BackupCausalPairRecord{
		First: history.BackupTableWrite{
			Tenant: opt.Some(fx.src), Table: workload.BackupTenantOutTable, Key: 11, Value: "cp-t0",
		},
		FirstMarker: 6001,
		Second: history.BackupTableWrite{
			Table: workload.BackupSharedTable, Key: 11, Value: "cp-g0",
		},
		SecondMarker: 6002,
	}
	pair1 := history.BackupCausalPairRecord{
		First: history.BackupTableWrite{
			Tenant: opt.Some(fx.src), Table: workload.BackupTenantOutTable, Key: 12, Value: "cp-t1",
		},
		FirstMarker: 6003,
		Second: history.BackupTableWrite{
			Table: workload.BackupSharedTable, Key: 12, Value: "cp-g1",
		},
		SecondMarker: 6004,
	}
	prefix := history.BackupPrefix{CausalPairs: []history.BackupCausalPairRecord{pair0, pair1}}

	// written selects which halves of one causal-pair write reach the archive.
	type written struct{ row, marker bool }
	var (
		absent     = written{}
		both       = written{row: true, marker: true}
		rowOnly    = written{row: true}
		markerOnly = written{marker: true}
	)

	runCase := func(t *testing.T, prefix history.BackupPrefix, p0First, p0Second, p1First, p1Second written) *checkcore.Findings {
		t.Helper()
		var globalMuts, srcMuts []logentry.Mutation
		addPair := func(p history.BackupCausalPairRecord, first, second written, v int64) {
			if first.row {
				srcMuts = append(srcMuts, mustRowPut(t, fx.outTbl, []types.Value{types.StringValue(fx.src), types.Int64Value(p.First.Key), types.Int64Value(0), types.Int64Value(0), types.StringValue(p.First.Value)}))
			}
			if first.marker {
				srcMuts = append(srcMuts, mustRowPut(t, fx.tnMarkerTbl, []types.Value{types.StringValue(fx.src), types.Int64Value(p.FirstMarker)}))
			}
			if second.row {
				globalMuts = append(globalMuts, mustRowPut(t, fx.cfgTbl, []types.Value{types.Int64Value(p.Second.Key), types.Int64Value(v), types.StringValue(p.Second.Value)}))
			}
			if second.marker {
				globalMuts = append(globalMuts, mustRowPut(t, fx.markerTbl, []types.Value{types.Int64Value(p.SecondMarker)}))
			}
		}
		addPair(pair0, p0First, p0Second, 100)
		addPair(pair1, p1First, p1Second, 101)
		baseMut := map[ids.ShardID][]logentry.Mutation{
			shardmap.MetaID:   fx.catalogMuts,
			shardmap.GlobalID: globalMuts,
			fx.srcShard:       srcMuts,
		}
		objs := buildSynthArchiveWith(t, oldID, sm, baseMut, nil, nil, tBase, tSafe)
		fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, nil, 0)
		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs,
			RestoredFS:     fsys,
			RestoredDir:    dir,
			NewHistory:     testHistoryFromDBID(t, newID, 1),
			Mode:           backupcheck.ModeRestore{PausedAt: testRestorePausedAt},
			Prefix:         opt.Some(prefix),
			Layout:         fx.layout,
			Findings:       f,
		}); err != nil {
			t.Fatal(err)
		}
		return f
	}

	t.Run("complete_pairs_clean_no_split_scene", func(t *testing.T) {
		f := runCase(t, prefix, both, both, both, both)
		if vs := f.Violations(); len(vs) != 0 {
			t.Fatalf("unexpected violations: %+v", vs)
		}
		if f.Scenes()[backupcheck.SceneRestoreCausalPairSplit] != 0 {
			t.Fatalf("unexpected %s on complete pairs: %+v", backupcheck.SceneRestoreCausalPairSplit, f.Scenes())
		}
	})

	t.Run("split_pair_records_scene", func(t *testing.T) {
		f := runCase(t, prefix, both, both, both, absent)
		if vs := f.Violations(); len(vs) != 0 {
			t.Fatalf("unexpected violations: %+v", vs)
		}
		if f.Scenes()[backupcheck.SceneRestoreCausalPairSplit] == 0 {
			t.Fatalf("expected %s recorded on split pair, got %+v", backupcheck.SceneRestoreCausalPairSplit, f.Scenes())
		}
	})

	t.Run("second_without_first_reports_OP2", func(t *testing.T) {
		f := runCase(t, prefix, absent, both, absent, absent)
		if !slices.ContainsFunc(f.Violations(), func(v history.Violation) bool {
			return v.Invariant == "OP-2" && strings.Contains(v.Message, "restored database") && strings.Contains(v.Message, "second write")
		}) {
			t.Fatalf("violations = %+v, want OP-2 for second write without first in restored database", f.Violations())
		}
		if f.Scenes()[backupcheck.SceneRestoreCausalPairSplit] != 0 {
			t.Fatalf("unexpected %s on violated restore: %+v", backupcheck.SceneRestoreCausalPairSplit, f.Scenes())
		}
	})

	t.Run("later_pair_while_earlier_incomplete_reports_OP2", func(t *testing.T) {
		f := runCase(t, prefix, both, absent, both, both)
		if !slices.ContainsFunc(f.Violations(), func(v history.Violation) bool {
			return v.Invariant == "OP-2" && strings.Contains(v.Message, "restored database") && strings.Contains(v.Message, "earlier pair")
		}) {
			t.Fatalf("violations = %+v, want OP-2 for later pair while earlier pair incomplete in restored database", f.Violations())
		}
		if f.Scenes()[backupcheck.SceneRestoreCausalPairSplit] != 0 {
			t.Fatalf("unexpected %s on violated restore: %+v", backupcheck.SceneRestoreCausalPairSplit, f.Scenes())
		}
	})

	wantOP2 := func(t *testing.T, f *checkcore.Findings, parts ...string) {
		t.Helper()
		if !slices.ContainsFunc(f.Violations(), func(v history.Violation) bool {
			return v.Invariant == "OP-2" && !slices.ContainsFunc(parts, func(p string) bool {
				return !strings.Contains(v.Message, p)
			})
		}) {
			t.Fatalf("violations = %+v, want OP-2 containing %q", f.Violations(), parts)
		}
		if f.Scenes()[backupcheck.SceneRestoreCausalPairSplit] != 0 {
			t.Fatalf("unexpected %s on violated restore: %+v", backupcheck.SceneRestoreCausalPairSplit, f.Scenes())
		}
	}

	for _, tc := range []struct {
		name          string
		first, second written
		write         string
	}{
		{"first_row_without_marker_reports_OP2", rowOnly, absent, "first write"},
		{"first_marker_without_row_reports_OP2", markerOnly, absent, "first write"},
		{"second_row_without_marker_reports_OP2", both, rowOnly, "second write"},
		{"second_marker_without_row_reports_OP2", both, markerOnly, "second write"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := runCase(t, prefix, tc.first, tc.second, absent, absent)
			wantOP2(t, f, tc.write, "disagree in restored database")
		})
	}

	t.Run("violation_in_backup_archive_reports_OP2", func(t *testing.T) {
		f := runCase(t, prefix, absent, both, absent, absent)
		wantOP2(t, f, "second write", "in backup archive")
	})

	t.Run("unknown_table_reports_OP2", func(t *testing.T) {
		unknown := pair0
		unknown.First.Table = "bk.no_such_table"
		f := runCase(t, history.BackupPrefix{CausalPairs: []history.BackupCausalPairRecord{unknown}}, both, both, absent, absent)
		wantOP2(t, f, "unknown table", "bk.no_such_table")
	})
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

	t.Run("mode_restore_paused_valid_and_falsify", func(t *testing.T) {
		mode := backupcheck.ModeRestore{PausedAt: pausedAt}
		fsys, dir := materializeRestored(t, objs, sm, newID, mode, nil, 0)
		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, NewHistory: testHistoryFromDBID(t, newID, 1), Mode: mode, Findings: f,
		}); err != nil {
			t.Fatal(err)
		}
		if vs := f.Violations(); len(vs) != 0 {
			t.Fatalf("unexpected violations: %+v", vs)
		}
		if f.Scenes()[backupcheck.SceneRestoreQuiesced] == 0 {
			t.Fatalf("expected %s recorded", backupcheck.SceneRestoreQuiesced)
		}

		// Falsify OP-2 when restored Meta is unpaused.
		unpausedCtrl, err := catalog.EncodeControlState(catalog.ControlState{BackgroundPaused: false})
		if err != nil {
			t.Fatal(err)
		}
		badFS, badDir := materializeRestored(t, objs, sm, newID, mode, mutateMetaKey(t, logentry.TablePut{Key: keyspace.ControlStateKey(), Value: unpausedCtrl}), 0)
		bf := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs, RestoredFS: badFS, RestoredDir: badDir, NewHistory: testHistoryFromDBID(t, newID, 1), Mode: mode, Findings: bf,
		}); err != nil {
			t.Fatal(err)
		}
		if len(bf.Violations()) == 0 {
			t.Fatal("expected OP-2 violation when ModeRestore sees unpaused Meta")
		}

		// Falsify OP-2 when restored Meta has a mismatched BackgroundPausedAtMicros.
		wrongFS, wrongDir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{PausedAt: pausedAt + 1}, nil, 0)
		wf := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs, RestoredFS: wrongFS, RestoredDir: wrongDir, NewHistory: testHistoryFromDBID(t, newID, 1), Mode: mode, Findings: wf,
		}); err != nil {
			t.Fatal(err)
		}
		if len(wf.Violations()) == 0 {
			t.Fatal("expected OP-2 violation when ModeRestore sees wrong paused_at")
		}

		// Preserve an already-paused archive's BackgroundPausedAtMicros.
		earlier := pausedAt - 500
		prePausedCtrl, err := catalog.EncodeControlState(catalog.ControlState{
			BackgroundPaused:         true,
			BackgroundPausedAtMicros: opt.Some(earlier),
		})
		if err != nil {
			t.Fatal(err)
		}
		preObjs := buildSynthArchiveWith(t, oldID, sm, map[ids.ShardID][]logentry.Mutation{
			shardmap.MetaID: {logentry.TablePut{Key: keyspace.ControlStateKey(), Value: prePausedCtrl}},
		}, nil, nil, tBase, tSafe)
		preFS, preDir := materializeRestored(t, preObjs, sm, newID, backupcheck.ModeRestore{PausedAt: earlier}, nil, 0)
		pf := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: preObjs, RestoredFS: preFS, RestoredDir: preDir, NewHistory: testHistoryFromDBID(t, newID, 1), Mode: mode, Findings: pf,
		}); err != nil {
			t.Fatal(err)
		}
		if vs := pf.Violations(); len(vs) != 0 {
			t.Fatalf("unexpected violations preserving archived paused_at: %+v", vs)
		}

		// Typed-nil FixupMode values fail closed.
		for _, badMode := range []backupcheck.FixupMode{
			(*backupcheck.ModeRestore)(nil),
			(*backupcheck.ModeClone)(nil),
		} {
			tf := checkcore.NewFindings(nil, nil)
			if err := backupcheck.CheckRestore(backupcheck.Input{
				ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, NewHistory: testHistoryFromDBID(t, newID, 1), Mode: badMode, Findings: tf,
			}); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(joinedViolations(tf), "unknown fixup mode") {
				t.Fatalf("typed-nil %T violations = %q, want unknown fixup mode", badMode, joinedViolations(tf))
			}
		}
	})

	t.Run("mode_clone_valid_and_falsify", func(t *testing.T) {
		mode := backupcheck.ModeClone{PausedAt: pausedAt}
		fsys, dir := materializeRestored(t, objs, sm, newID, mode, nil, 0)
		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, NewHistory: testHistoryFromDBID(t, newID, 1), Mode: mode, Findings: f,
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
			last, _ := m.LeaderTime().Get()
			enc, err := logentry.EncodeEntry(logentry.Entry{
				LSN: next, LeaderTime: last.Next(), CatalogVersion: m.CatalogVersion(),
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
			ArchiveObjects: objs, RestoredFS: badFS, RestoredDir: badDir, NewHistory: testHistoryFromDBID(t, newID, 1), Mode: mode, Findings: bf,
		}); err != nil {
			t.Fatal(err)
		}
		if len(bf.Violations()) == 0 {
			t.Fatal("expected OP-2 violation when ModeClone retains token key")
		}
	})

	t.Run("stream_lthash_mismatch", func(t *testing.T) {
		badFS, badDir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, func(_ vfs.FS, _ string, sid ids.ShardID, m *statemachine.Machine) {
			if sid != shardmap.DataShardID(1) {
				return
			}
			next := m.AppliedLSN() + 1
			last, _ := m.LeaderTime().Get()
			enc, err := logentry.EncodeEntry(logentry.Entry{
				LSN: next, LeaderTime: last.Next(), CatalogVersion: m.CatalogVersion(),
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
			ArchiveObjects: objs, RestoredFS: badFS, RestoredDir: badDir, NewHistory: testHistoryFromDBID(t, newID, 1), Mode: backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, Findings: bf,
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
				LSN: 1, LeaderTime: ids.StampOf(time.Unix(0, int64(tBase)).UTC()),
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
		badFS, badDir := materializeRestored(t, colObjs, sm, newID, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, nil, 0)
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
			ArchiveObjects: colObjs, RestoredFS: badFS, RestoredDir: badDir, NewHistory: testHistoryFromDBID(t, newID, 1), Mode: backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, Findings: bf,
		}); err != nil {
			t.Fatal(err)
		}
		if got := joinedViolations(bf); !strings.Contains(got, "sha256 mismatch") {
			t.Fatalf("violations = %q, want sha256 mismatch", got)
		}

		// Delete ColumnarPart metadata key in restored shard -> columnar parts LtHash mismatch.
		badFS2, badDir2 := materializeRestored(t, colObjs, sm, newID, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, func(_ vfs.FS, _ string, sid ids.ShardID, m *statemachine.Machine) {
			if sid != shardmap.DataShardID(1) {
				return
			}
			next := m.AppliedLSN() + 1
			last, _ := m.LeaderTime().Get()
			enc, err := logentry.EncodeEntry(logentry.Entry{
				LSN: next, LeaderTime: last.Next(), CatalogVersion: m.CatalogVersion(),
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
			ArchiveObjects: colObjs, RestoredFS: badFS2, RestoredDir: badDir2, NewHistory: testHistoryFromDBID(t, newID, 1), Mode: backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, Findings: bf2,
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
		h, ok := outboxkey.OutboxHour(ids.Stamp(ts / 1000))
		if !ok {
			t.Fatal("OutboxHour failed")
		}
		mv := outboxkey.EncodeOutboxEntry(outboxkey.OutboxEntry{
			EventID: evID, EmittedAtMicros: ids.Stamp(ts / 1000), EmitHour: h,
		})
		pk, err := outboxkey.OutboxPayloadKey(h, grp, pos)
		if err != nil {
			t.Fatal(err)
		}
		pv, err := outboxkey.EncodeOutboxPayload(outboxkey.OutboxPayload{
			EventID: evID, EmittedAtMicros: ids.Stamp(ts / 1000), OriginShardID: shardmap.DataShardID(1), Columns: []byte("p"),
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
						LSN: 1, LeaderTime: ids.StampOf(time.Unix(0, int64(t1)).UTC()), ShardMapEpoch: 1,
						Mutations: []logentry.Mutation{
							logentry.TablePut{Key: metaKey, Value: mv},
							logentry.TablePut{Key: pk, Value: pv},
						},
					},
				},
				{
					meta: backupfmt.WalEntryMeta{LSN: 2, Time: tAfter1, ShardMapEpoch: 1},
					entry: logentry.Entry{
						LSN: 2, LeaderTime: ids.StampOf(time.Unix(0, int64(tAfter1)).UTC()), ShardMapEpoch: 1,
						Mutations: []logentry.Mutation{logentry.TableDelete{Key: metaKey}},
					},
				},
			},
			shardmap.DataShardID(2): {{
				meta: backupfmt.WalEntryMeta{LSN: 1, Time: tAfter1, ShardMapEpoch: 1},
				entry: logentry.Entry{
					LSN: 1, LeaderTime: ids.StampOf(time.Unix(0, int64(tAfter1)).UTC()), ShardMapEpoch: 1,
					Mutations: []logentry.Mutation{logentry.TablePut{Key: inboxKey, Value: []byte{1}}},
				},
			}},
		}
		objs := buildSynthArchive(t, oldID, sm, extra, tBase, tSafe)
		fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, nil, 0)
		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, Target: opt.Some(tCut), NewHistory: testHistoryFromDBID(t, newID, 1), Mode: backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, Findings: f,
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
					LSN: 1, LeaderTime: ids.StampOf(time.Unix(0, int64(tCut)).UTC()), ShardMapEpoch: 1,
					Mutations: []logentry.Mutation{
						logentry.TablePut{Key: metaKey, Value: mv},
						logentry.TablePut{Key: pk, Value: pv},
					},
				},
			}},
		}
		objs := buildSynthArchive(t, oldID, sm, extra, tBase, tSafe)
		// Omit shard_1's outbox entry from restored state.
		fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, nil, 0)
		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, Target: opt.Some(tCut), NewHistory: testHistoryFromDBID(t, newID, 1), Mode: backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, Findings: f,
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
		fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, func(_ vfs.FS, _ string, sid ids.ShardID, m *statemachine.Machine) {
			if sid != shardmap.DataShardID(1) {
				return
			}
			next := m.AppliedLSN() + 1
			last, _ := m.LeaderTime().Get()
			enc, err := logentry.EncodeEntry(logentry.Entry{
				LSN: next, LeaderTime: last.Next(), CatalogVersion: m.CatalogVersion(),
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
			ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, Target: opt.Some(tCut), NewHistory: testHistoryFromDBID(t, newID, 1), Mode: backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, Findings: f,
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
					LSN: 1, LeaderTime: ids.StampOf(time.Unix(0, int64(tAfter1)).UTC()), ShardMapEpoch: 1,
					Mutations: []logentry.Mutation{
						logentry.TablePut{Key: metaKey, Value: mv},
						logentry.TablePut{Key: pk, Value: pv},
					},
				},
			}},
			shardmap.DataShardID(2): {{
				meta: backupfmt.WalEntryMeta{LSN: 1, Time: tAfter2, ShardMapEpoch: 1},
				entry: logentry.Entry{
					LSN: 1, LeaderTime: ids.StampOf(time.Unix(0, int64(tAfter2)).UTC()), ShardMapEpoch: 1,
					Mutations: []logentry.Mutation{logentry.TablePut{Key: inboxKey, Value: []byte{1}}},
				},
			}},
		}
		objs := buildSynthArchive(t, oldID, sm, extra, tBase, tSafe)
		fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, func(_ vfs.FS, _ string, sid ids.ShardID, m *statemachine.Machine) {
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
			ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, Target: opt.Some(tCut), NewHistory: testHistoryFromDBID(t, newID, 1), Mode: backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, Findings: f,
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
					LSN: 1, LeaderTime: ids.StampOf(time.Unix(0, int64(tCut)).UTC()), ShardMapEpoch: 1,
					Mutations: []logentry.Mutation{
						logentry.TablePut{Key: metaKey, Value: mv},
						logentry.TablePut{Key: pk, Value: pv},
					},
				},
			}},
		}
		objs := buildSynthArchive(t, oldID, sm, extra, tBase, tSafe)
		// Restore only 0x1f without its paired 0x20 payload.
		fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, func(_ vfs.FS, _ string, sid ids.ShardID, m *statemachine.Machine) {
			if sid != shardmap.DataShardID(1) {
				return
			}
			enc, err := logentry.EncodeEntry(logentry.Entry{
				LSN: 1, LeaderTime: ids.StampOf(time.Unix(0, int64(tCut)).UTC()), ShardMapEpoch: 1,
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
			ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, Target: opt.Some(tCut), NewHistory: testHistoryFromDBID(t, newID, 1), Mode: backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, Findings: f,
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
					LSN: 1, LeaderTime: ids.StampOf(time.Unix(0, int64(tAfter1)).UTC()), ShardMapEpoch: 1,
					Mutations: []logentry.Mutation{
						logentry.TablePut{Key: metaKey, Value: mv},
						logentry.TablePut{Key: pk, Value: pv},
					},
				},
			}},
			shardmap.DataShardID(2): {{
				meta: backupfmt.WalEntryMeta{LSN: 1, Time: tAfter2, ShardMapEpoch: 1},
				entry: logentry.Entry{
					LSN: 1, LeaderTime: ids.StampOf(time.Unix(0, int64(tAfter2)).UTC()), ShardMapEpoch: 1,
					Mutations: []logentry.Mutation{logentry.TablePut{Key: inboxKey, Value: []byte{1}}},
				},
			}},
		}
		objs := buildSynthArchive(t, oldID, sm, extra, tBase, tSafe)
		fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, func(_ vfs.FS, _ string, sid ids.ShardID, m *statemachine.Machine) {
			if sid != shardmap.DataShardID(2) {
				return
			}
			enc, err := logentry.EncodeEntry(logentry.Entry{
				LSN: 1, LeaderTime: ids.StampOf(time.Unix(0, int64(tAfter2)).UTC()), ShardMapEpoch: 1,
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
			ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, Target: opt.Some(tCut), NewHistory: testHistoryFromDBID(t, newID, 1), Mode: backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, Findings: f,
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
			AckTimeMicros: ids.Stamp(tAck6 / 1000),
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
		fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, nil, 0)
		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, Target: opt.Some(tBase10 + backupfmt.UnixNanos(2*time.Second)), NewHistory: testHistoryFromDBID(t, newID, 1), Mode: backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, Findings: f,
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
		tBase1 := tSafe + backupfmt.UnixNanos(10*time.Second)
		_, mv, pk, pv := makeEntry(tEmit)
		emitEntry := logentry.Entry{
			LSN: 1, LeaderTime: ids.StampOf(time.Unix(0, int64(tEmit)).UTC()), ShardMapEpoch: 1,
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
		b, hist, cid1, state := buildSynthArchiveBuilder(t, oldID, sm, nil, nil, extra, tBase, tSafe)
		objs := b.Objects()
		// Materialize the valid restored state from base0 before adding base1.
		fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, nil, 0)

		// Publish base1 at 20s on shard_1 containing the microsecond-truncated
		// EmittedAtMicros (10s) of the event emitted at 10s+500ns.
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
		var specs []archivetest.FileSpec
		for _, f := range snap.Files() {
			sr, err := snap.Open(f.Path)
			if err != nil {
				t.Fatal(err)
			}
			data, err := io.ReadAll(sr)
			if err != nil {
				t.Fatal(err)
			}
			specs = append(specs, archivetest.FileSpec{Path: f.Path, Data: data})
		}
		if err := errors.Join(snap.Close(), m.Close()); err != nil {
			t.Fatal(err)
		}
		sb1, err := b.PutBase(hist, 2, sid, 1, tBase1, backupfmt.Place{History: 1, Seq: 2}, specs, tBase1)
		if err != nil {
			t.Fatal(err)
		}
		nextBases := slices.Clone(state.Bases)
		for i := range nextBases {
			if nextBases[i].ShardID == sid {
				nextBases[i] = sb1
			}
		}
		ends2 := make([]backupfmt.ShardEnd, 0, len(nextBases))
		for _, sb := range nextBases {
			ends2 = append(ends2, backupfmt.ShardEnd{ShardID: sb.ShardID, LSN: sb.CheckpointLSN})
		}
		// Rule 2: advance cut time to tBase1 before introducing sb1 at tBase1.
		_, cid2, err := b.PutCommit(hist, backupfmt.Commit{
			Place:            backupfmt.Place{History: 1, Seq: 2},
			BootSeq:          2,
			PreviousCommitID: opt.Some(cid1),
			CutTime:          tBase1,
			Restorable:       true,
			Ends:             ends2,
			Bases:            backupfmt.BasesAt{Seq: 1},
			LastRestorable:   opt.Some(backupfmt.Place{History: 1, Seq: 1}),
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := b.PutCommit(hist, backupfmt.Commit{
			Place:            backupfmt.Place{History: 1, Seq: 3},
			BootSeq:          2,
			PreviousCommitID: opt.Some(cid2),
			CutTime:          tBase1,
			Restorable:       true,
			Ends:             ends2,
			Bases:            backupfmt.NewBases{State: backupfmt.BaseState{Bases: nextBases}},
			LastRestorable:   opt.Some(backupfmt.Place{History: 1, Seq: 2}),
		}); err != nil {
			t.Fatal(err)
		}
		objs = b.Objects()

		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, Target: opt.Some(tCutSub), NewHistory: testHistoryFromDBID(t, newID, 1), Mode: backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, Findings: f,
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
					EventID: otherEvID, EmittedAtMicros: ids.Stamp(tCut / 1000), OriginShardID: shardmap.DataShardID(1), Columns: []byte("p"),
				},
			},
			{
				name: "emitted_at_micros",
				payload: outboxkey.OutboxPayload{
					EventID: evID, EmittedAtMicros: ids.Stamp(tAfter1 / 1000), OriginShardID: shardmap.DataShardID(1), Columns: []byte("p"),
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
					LSN: 1, LeaderTime: ids.StampOf(time.Unix(0, int64(tCut)).UTC()), ShardMapEpoch: 1,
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
				fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, func(_ vfs.FS, _ string, sid ids.ShardID, m *statemachine.Machine) {
					if sid != shardmap.DataShardID(1) {
						return
					}
					enc, err := logentry.EncodeEntry(logentry.Entry{
						LSN: 1, LeaderTime: ids.StampOf(time.Unix(0, int64(tCut)).UTC()), ShardMapEpoch: 1,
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
					ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, Target: opt.Some(tCut), NewHistory: testHistoryFromDBID(t, newID, 1), Mode: backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, Findings: f,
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
					LSN: 1, LeaderTime: ids.StampOf(time.Unix(0, int64(tAfter1)).UTC()), ShardMapEpoch: 1,
					Mutations: []logentry.Mutation{
						logentry.TablePut{Key: metaKey, Value: mv},
						logentry.TablePut{Key: pk, Value: pv},
					},
				},
			}},
		}
		objs := buildSynthArchive(t, oldID, sm, extra, tBase, tSafe)
		// Restore only 0x20 without its live 0x1f entry.
		fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, func(_ vfs.FS, _ string, sid ids.ShardID, m *statemachine.Machine) {
			if sid != shardmap.DataShardID(1) {
				return
			}
			enc, err := logentry.EncodeEntry(logentry.Entry{
				LSN: 1, LeaderTime: ids.StampOf(time.Unix(0, int64(tAfter1)).UTC()), ShardMapEpoch: 1,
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
			ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, Target: opt.Some(tCut), NewHistory: testHistoryFromDBID(t, newID, 1), Mode: backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, Findings: f,
		}); err != nil {
			t.Fatal(err)
		}
		if got := joinedViolations(f); !strings.Contains(got, "outbox_payload contains orphan event") {
			t.Fatalf("violations = %q, want orphan outbox_payload violation", got)
		}
	})
}

type modelPendingIdx struct {
	jobID   ids.JobID
	indexID uint32
	colID   uint32
	stage   internalv1.SchemaStage
	stopSeq uint64
	paused  bool
}

func encodeModelPendingTable(t *testing.T, tableID ids.ObjectID, pending []modelPendingIdx) []byte {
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

func makeModelDDLJob(t *testing.T, idHex string, tableID ids.ObjectID, status jobfmt.JobStatus, startedAt ids.EpochMicros, stopSeq uint64) (jobfmt.JobRecord, []byte) {
	t.Helper()
	jid, err := ids.ParseJobID(idHex)
	if err != nil {
		t.Fatal(err)
	}
	rec := jobfmt.JobRecord{
		ID:            jid,
		Statement:     "START JOB ALTER TABLE t ADD INDEX (k)",
		Status:        status,
		ProcessedRows: 3,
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

func TestCheckRestoreJobsAndFalsifiability(t *testing.T) {
	oldID := testDBID(t, "019512ef-0000-7000-8000-000000000051")
	newID := testDBID(t, "019512ef-0000-7000-8000-000000000052")
	sm := makeMapWithTenants(2)
	tBase := backupfmt.UnixNanos(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano())
	tSafe := backupfmt.UnixNanos(time.Date(2026, 1, 1, 0, 1, 0, 0, time.UTC).UnixNano())
	pausedAt := ids.EpochMicros(tBase / 1000)

	const (
		tblSharedID  = ids.ObjectID(20)
		tblPausedID  = ids.ObjectID(21)
		tblSecondID  = ids.ObjectID(22)
		tblMissingID = ids.ObjectID(888)
	)
	runA, rawRunA := makeModelDDLJob(t, "019512ef-0000-7000-8000-000000000301", tblSharedID, jobfmt.StatusRunning{}, 101, 0)
	runB, rawRunB := makeModelDDLJob(t, "019512ef-0000-7000-8000-000000000302", tblSharedID, jobfmt.StatusRunning{}, 202, 2)
	runMiss, rawRunMiss := makeModelDDLJob(t, "019512ef-0000-7000-8000-000000000303", tblMissingID, jobfmt.StatusRunning{}, 303, 1)
	runSecond, rawRunSecond := makeModelDDLJob(t, "019512ef-0000-7000-8000-000000000308", tblSecondID, jobfmt.StatusRunning{}, 808, 8)
	alreadyPaused, rawPaused := makeModelDDLJob(t, "019512ef-0000-7000-8000-000000000304", tblPausedID, jobfmt.StatusPaused{}, 404, 4)
	succeeded, rawSucceeded := makeModelDDLJob(t, "019512ef-0000-7000-8000-000000000305", tblPausedID, jobfmt.StatusSucceeded{FinishedAt: 505}, 500, 3)
	killed, rawKilled := makeModelDDLJob(t, "019512ef-0000-7000-8000-000000000306", tblPausedID, jobfmt.StatusKilled{FinishedAt: 606}, 600, 5)
	failed, rawFailed := makeModelDDLJob(t, "019512ef-0000-7000-8000-000000000307", tblPausedID, jobfmt.StatusFailed{
		FinishedAt:   opt.Some(ids.EpochMicros(707)),
		Failure:      jobfmt.JobFailure{Reason: reasons.InvalidState, Message: "failed"},
		FailedTenant: opt.None[jobfmt.JobTenantRef](),
	}, 700, 6)

	descSharedBefore := encodeModelPendingTable(t, tblSharedID, []modelPendingIdx{
		{jobID: runA.ID, indexID: 1, colID: 2, stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY, stopSeq: 0, paused: false},
		{jobID: runB.ID, indexID: 2, colID: 3, stage: internalv1.SchemaStage_SCHEMA_STAGE_DELETE_ONLY, stopSeq: 2, paused: false},
	})
	descSharedAfter := encodeModelPendingTable(t, tblSharedID, []modelPendingIdx{
		{jobID: runA.ID, indexID: 1, colID: 2, stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY, stopSeq: 1, paused: true},
		{jobID: runB.ID, indexID: 2, colID: 3, stage: internalv1.SchemaStage_SCHEMA_STAGE_DELETE_ONLY, stopSeq: 3, paused: true},
	})
	descSecondBefore := encodeModelPendingTable(t, tblSecondID, []modelPendingIdx{
		{jobID: runSecond.ID, indexID: 1, colID: 2, stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY, stopSeq: 8, paused: false},
	})
	descSecondAfter := encodeModelPendingTable(t, tblSecondID, []modelPendingIdx{
		{jobID: runSecond.ID, indexID: 1, colID: 2, stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY, stopSeq: 9, paused: true},
	})
	descPaused := encodeModelPendingTable(t, tblPausedID, []modelPendingIdx{
		{jobID: alreadyPaused.ID, indexID: 1, colID: 2, stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY, stopSeq: 4, paused: true},
	})

	baseMut := map[ids.ShardID][]logentry.Mutation{
		shardmap.MetaID: {
			logentry.TablePut{Key: keyspace.DescriptorKey(tblSharedID), Value: descSharedBefore},
			logentry.TablePut{Key: keyspace.DescriptorKey(tblPausedID), Value: descPaused},
			logentry.TablePut{Key: keyspace.DescriptorKey(tblSecondID), Value: descSecondBefore},
			logentry.TablePut{Key: keyspace.JobKey(runSecond.ID), Value: rawRunSecond},
			logentry.TablePut{Key: keyspace.JobKey(runA.ID), Value: rawRunA},
			logentry.TablePut{Key: keyspace.JobKey(runB.ID), Value: rawRunB},
			logentry.TablePut{Key: keyspace.JobKey(runMiss.ID), Value: rawRunMiss},
			logentry.TablePut{Key: keyspace.JobKey(alreadyPaused.ID), Value: rawPaused},
			logentry.TablePut{Key: keyspace.JobKey(succeeded.ID), Value: rawSucceeded},
			logentry.TablePut{Key: keyspace.JobKey(killed.ID), Value: rawKilled},
			logentry.TablePut{Key: keyspace.JobKey(failed.ID), Value: rawFailed},
		},
	}
	objs := buildSynthArchiveWith(t, oldID, sm, baseMut, nil, nil, tBase, tSafe)

	pausedJob := func(rec jobfmt.JobRecord, stopSeq uint64, startedAt ids.EpochMicros) []byte {
		t.Helper()
		rec.Status = jobfmt.StatusPaused{}
		rec.StopSeq = stopSeq
		rec.StartedAt = startedAt
		b, err := jobfmt.EncodeJobRecord(rec)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}

	buildRestored := func(t *testing.T, mode backupcheck.FixupMode, extraMeta func() []logentry.Mutation, extraData func(ids.ShardID) []logentry.Mutation, splitMeta bool) (vfs.FS, string) {
		t.Helper()
		fsys := vfs.NewMem()
		dir := "/restored"
		if err := vfs.MkdirAll(fsys, filepath.Join(dir, "shards")); err != nil {
			t.Fatal(err)
		}
		shards := append([]ids.ShardID{shardmap.MetaID, shardmap.GlobalID}, sm.ActiveTenantShards()...)
		var seeds []commitlog.SeedShard
		destOpt, findings := archive.Read(objs)
		if len(findings) > 0 {
			t.Fatalf("archive findings: %v", findings)
		}
		dest, ok := destOpt.Get()
		if !ok {
			t.Fatal("archive unreadable")
		}
		snap, ok := dest.Latest().(archive.Snapshot)
		if !ok {
			t.Fatalf("Latest() = %T, want Snapshot", dest.Latest())
		}
		snapByShard := map[ids.ShardID]archive.ShardSnapshot{}
		for _, ss := range snap.Shards {
			snapByShard[ss.ShardID] = ss
		}
		for _, sid := range shards {
			sdir := filepath.Join(dir, "shards", string(sid))
			if err := vfs.MkdirAll(fsys, sdir); err != nil {
				t.Fatal(err)
			}
			for _, f := range snapByShard[sid].Files {
				full := filepath.Join(sdir, filepath.FromSlash(f.Meta.Path))
				if err := vfs.MkdirAll(fsys, filepath.Dir(full)); err != nil {
					t.Fatal(err)
				}
				fh, err := fsys.Create(full)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := fh.Write(f.Data); err != nil {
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
			var jobMuts []logentry.Mutation
			if sid == shardmap.MetaID {
				raw := testHistoryFromDBID(t, newID, 1).Bytes()
				rawKey := testStampKeyBytes(0x22)
				muts = append(muts,
					logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: raw[:]},
					logentry.TablePut{Key: keyspace.StampSigningKeyKey(), Value: rawKey[:]},
				)
				switch md := mode.(type) {
				case backupcheck.ModeRestore:
					enc, err := catalog.EncodeControlState(catalog.ControlState{BackgroundPaused: true, BackgroundPausedAtMicros: opt.Some(md.PausedAt)})
					if err != nil {
						t.Fatal(err)
					}
					muts = append(muts, logentry.TablePut{Key: keyspace.ControlStateKey(), Value: enc})
				case backupcheck.ModeClone:
					enc, err := catalog.EncodeControlState(catalog.ControlState{BackgroundPaused: true, BackgroundPausedAtMicros: opt.Some(md.PausedAt)})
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
				jobMuts = extraMeta()
				if !splitMeta {
					muts = append(muts, jobMuts...)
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
				if extraData != nil {
					muts = append(muts, extraData(sid)...)
				}
			}
			apply := func(ms []logentry.Mutation) {
				next := m.AppliedLSN() + 1
				stamp := ids.Stamp(0)
				if last, ok := m.LeaderTime().Get(); ok {
					stamp = last.Next()
				}
				enc, err := logentry.EncodeEntry(logentry.Entry{LSN: next, LeaderTime: stamp, CatalogVersion: catVer, Mutations: ms})
				if err != nil {
					t.Fatal(err)
				}
				if err := m.Apply(next, enc); err != nil {
					t.Fatal(err)
				}
			}
			if len(muts) > 0 {
				apply(muts)
			}
			if splitMeta && len(jobMuts) > 0 {
				apply(jobMuts)
			}
			if err := m.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			seeds = append(seeds, commitlog.SeedShard{ShardID: sid, AppliedLSN: m.AppliedLSN()})
			if err := m.Close(); err != nil {
				t.Fatal(err)
			}
		}
		if err := commitlog.Seed(fsys, filepath.Join(dir, "wal"), seeds); err != nil {
			t.Fatal(err)
		}
		return fsys, dir
	}

	validJobMuts := func() []logentry.Mutation {
		return []logentry.Mutation{
			logentry.TablePut{Key: keyspace.JobKey(runA.ID), Value: pausedJob(runA, 1, runA.StartedAt)},
			logentry.TablePut{Key: keyspace.JobKey(runB.ID), Value: pausedJob(runB, 3, runB.StartedAt)},
			logentry.TablePut{Key: keyspace.JobKey(runMiss.ID), Value: pausedJob(runMiss, 2, runMiss.StartedAt)},
			logentry.TablePut{Key: keyspace.JobKey(runSecond.ID), Value: pausedJob(runSecond, 9, runSecond.StartedAt)},
			logentry.TablePut{Key: keyspace.DescriptorKey(tblSharedID), Value: descSharedAfter},
			logentry.TablePut{Key: keyspace.DescriptorKey(tblSecondID), Value: descSecondAfter},
		}
	}
	// without returns validJobMuts except the puts of the keys.
	without := func(removed ...[]byte) []logentry.Mutation {
		return slices.DeleteFunc(validJobMuts(), func(m logentry.Mutation) bool {
			put, ok := m.(logentry.TablePut)
			return ok && slices.ContainsFunc(removed, func(k []byte) bool { return bytes.Equal(k, put.Key) })
		})
	}
	// with returns validJobMuts followed by the put of value at key.
	with := func(key, value []byte) []logentry.Mutation {
		return append(validJobMuts(), logentry.TablePut{Key: key, Value: value})
	}
	mismatch := func(key []byte) string {
		return fmt.Sprintf("shard %q KV key %x value mismatch", shardmap.MetaID, key)
	}
	extraKey := func(sid ids.ShardID, key []byte) string {
		return fmt.Sprintf("shard %q has unexpected extra KV key %x", sid, key)
	}

	for _, tc := range []struct {
		name string
		mode backupcheck.FixupMode
	}{
		{"mode_restore", backupcheck.ModeRestore{PausedAt: pausedAt}},
		{"mode_clone", backupcheck.ModeClone{PausedAt: pausedAt}},
	} {
		t.Run("valid_"+tc.name, func(t *testing.T) {
			fsys, dir := buildRestored(t, tc.mode, validJobMuts, nil, false)
			f := checkcore.NewFindings(nil, nil)
			if err := backupcheck.CheckRestore(backupcheck.Input{
				ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, NewHistory: testHistoryFromDBID(t, newID, 1), Mode: tc.mode, Findings: f,
			}); err != nil {
				t.Fatal(err)
			}
			if vs := f.Violations(); len(vs) != 0 {
				t.Fatalf("unexpected violations: %+v", vs)
			}
		})
	}

	descSharedOnlyA := encodeModelPendingTable(t, tblSharedID, []modelPendingIdx{
		{jobID: runA.ID, indexID: 1, colID: 2, stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY, stopSeq: 1, paused: true},
		{jobID: runB.ID, indexID: 2, colID: 3, stage: internalv1.SchemaStage_SCHEMA_STAGE_DELETE_ONLY, stopSeq: 2, paused: false},
	})
	strayJob, rawStray := makeModelDDLJob(t, "019512ef-0000-7000-8000-000000000399", tblMissingID, jobfmt.StatusPaused{}, 900, 1)

	descSharedStaleStop := encodeModelPendingTable(t, tblSharedID, []modelPendingIdx{
		{jobID: runA.ID, indexID: 1, colID: 2, stage: internalv1.SchemaStage_SCHEMA_STAGE_WRITE_ONLY, stopSeq: 0, paused: true},
		{jobID: runB.ID, indexID: 2, colID: 3, stage: internalv1.SchemaStage_SCHEMA_STAGE_DELETE_ONLY, stopSeq: 3, paused: true},
	})

	badCases := []struct {
		name      string
		extraMeta func() []logentry.Mutation
		extraData func(ids.ShardID) []logentry.Mutation
		splitMeta bool
		want      []string
	}{
		{
			name:      "missing_0x06_pause",
			extraMeta: func() []logentry.Mutation { return without(keyspace.JobKey(runA.ID)) },
			want:      []string{mismatch(keyspace.JobKey(runA.ID))},
		},
		{
			name: "missing_0x08_second_pending_sync",
			extraMeta: func() []logentry.Mutation {
				return with(keyspace.DescriptorKey(tblSharedID), descSharedOnlyA)
			},
			want: []string{mismatch(keyspace.DescriptorKey(tblSharedID))},
		},
		{
			name: "omitted_0x08_descriptor_update",
			extraMeta: func() []logentry.Mutation {
				return without(keyspace.DescriptorKey(tblSharedID), keyspace.DescriptorKey(tblSecondID))
			},
			want: []string{
				mismatch(keyspace.DescriptorKey(tblSharedID)),
				mismatch(keyspace.DescriptorKey(tblSecondID)),
			},
		},
		{
			name:      "omitted_second_table_0x08_update",
			extraMeta: func() []logentry.Mutation { return without(keyspace.DescriptorKey(tblSecondID)) },
			want:      []string{mismatch(keyspace.DescriptorKey(tblSecondID))},
		},
		{
			name: "wrong_0x08_stop_seq_while_paused",
			extraMeta: func() []logentry.Mutation {
				return with(keyspace.DescriptorKey(tblSharedID), descSharedStaleStop)
			},
			want: []string{mismatch(keyspace.DescriptorKey(tblSharedID))},
		},
		{
			name: "wrong_0x06_stop_seq_while_paused",
			extraMeta: func() []logentry.Mutation {
				return with(keyspace.JobKey(runA.ID), pausedJob(runA, 0, runA.StartedAt))
			},
			want: []string{mismatch(keyspace.JobKey(runA.ID))},
		},
		{
			name: "mutated_already_paused_job",
			extraMeta: func() []logentry.Mutation {
				return with(keyspace.JobKey(alreadyPaused.ID), pausedJob(alreadyPaused, 5, alreadyPaused.StartedAt))
			},
			want: []string{mismatch(keyspace.JobKey(alreadyPaused.ID))},
		},
		{
			name: "mutated_succeeded_job",
			extraMeta: func() []logentry.Mutation {
				return with(keyspace.JobKey(succeeded.ID), pausedJob(succeeded, 4, succeeded.StartedAt))
			},
			want: []string{mismatch(keyspace.JobKey(succeeded.ID))},
		},
		{
			name: "mutated_killed_job",
			extraMeta: func() []logentry.Mutation {
				return with(keyspace.JobKey(killed.ID), pausedJob(killed, 6, killed.StartedAt))
			},
			want: []string{mismatch(keyspace.JobKey(killed.ID))},
		},
		{
			name: "mutated_failed_job",
			extraMeta: func() []logentry.Mutation {
				return with(keyspace.JobKey(failed.ID), pausedJob(failed, 7, failed.StartedAt))
			},
			want: []string{mismatch(keyspace.JobKey(failed.ID))},
		},
		{
			name: "mutated_started_at",
			extraMeta: func() []logentry.Mutation {
				return with(keyspace.JobKey(runA.ID), pausedJob(runA, 1, runA.StartedAt+999))
			},
			want: []string{mismatch(keyspace.JobKey(runA.ID))},
		},
		{
			name: "stray_0x06_on_meta",
			extraMeta: func() []logentry.Mutation {
				return with(keyspace.JobKey(strayJob.ID), rawStray)
			},
			want: []string{extraKey(shardmap.MetaID, keyspace.JobKey(strayJob.ID))},
		},
		{
			name:      "stray_0x06_on_data_shard",
			extraMeta: validJobMuts,
			extraData: func(sid ids.ShardID) []logentry.Mutation {
				if sid != shardmap.DataShardID(1) {
					return nil
				}
				return []logentry.Mutation{logentry.TablePut{Key: keyspace.JobKey(strayJob.ID), Value: rawStray}}
			},
			want: []string{extraKey(shardmap.DataShardID(1), keyspace.JobKey(strayJob.ID))},
		},
		{
			name:      "stray_0x08_on_global_shard",
			extraMeta: validJobMuts,
			extraData: func(sid ids.ShardID) []logentry.Mutation {
				if sid != shardmap.GlobalID {
					return nil
				}
				return []logentry.Mutation{logentry.TablePut{Key: keyspace.DescriptorKey(tblSharedID), Value: descSharedAfter}}
			},
			want: []string{extraKey(shardmap.GlobalID, keyspace.DescriptorKey(tblSharedID))},
		},
		{
			name:      "split_meta_entry_wrong_applied_lsn",
			extraMeta: validJobMuts,
			splitMeta: true,
			want: []string{
				fmt.Sprintf("shard %q AppliedLSN=3, want 2", shardmap.MetaID),
				fmt.Sprintf("shard %q CatalogVersion=3, want 2", shardmap.MetaID),
			},
		},
	}
	for _, tc := range badCases {
		t.Run("falsify_"+tc.name, func(t *testing.T) {
			fsys, dir := buildRestored(t, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, tc.extraMeta, tc.extraData, tc.splitMeta)
			f := checkcore.NewFindings(nil, nil)
			if err := backupcheck.CheckRestore(backupcheck.Input{
				ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, NewHistory: testHistoryFromDBID(t, newID, 1), Mode: backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, Findings: f,
			}); err != nil {
				t.Fatal(err)
			}
			got := joinedViolations(f)
			for _, want := range tc.want {
				if !strings.Contains(got, want) {
					t.Errorf("violations = %q, want %q", got, want)
				}
			}
		})
	}

	t.Run("falsify_corrupt_0x06_record", func(t *testing.T) {
		corruptMut := map[ids.ShardID][]logentry.Mutation{
			shardmap.MetaID: append(slices.Clone(baseMut[shardmap.MetaID]),
				logentry.TablePut{Key: keyspace.JobKey(strayJob.ID), Value: []byte{0xff}}),
		}
		corruptObjs := buildSynthArchiveWith(t, oldID, sm, corruptMut, nil, nil, tBase, tSafe)
		fsys, dir := buildRestored(t, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, validJobMuts, nil, false)
		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: corruptObjs, RestoredFS: fsys, RestoredDir: dir, NewHistory: testHistoryFromDBID(t, newID, 1), Mode: backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, Findings: f,
		}); err != nil {
			t.Fatal(err)
		}
		want := fmt.Sprintf("apply independent fixup model: decode job %s", strayJob.ID)
		if got := joinedViolations(f); !strings.Contains(got, want) {
			t.Errorf("violations = %q, want %q", got, want)
		}
	})
}

func TestCheckRestoreDatabaseHistoryChecks(t *testing.T) {
	sm := shardmap.Default()
	oldID := testDBID(t, "019512ef-0000-7000-8000-000000000801")
	newID := testDBID(t, "019512ef-0000-7000-8000-000000000802")
	oldHist := testHistoryFromDBID(t, oldID, 1)
	newHist := testHistoryFromDBID(t, newID, 1)
	sameDBHist, err := ids.NewDatabaseHistory(oldID, 1, newHist.HistoryID())
	if err != nil {
		t.Fatal(err)
	}
	sameHistID, err := ids.NewDatabaseHistory(newID, 1, oldHist.HistoryID())
	if err != nil {
		t.Fatal(err)
	}
	badNumHist := testHistoryFromDBID(t, newID, 2)
	otherHistID, err := ids.ParseHistoryID("fedcba9876543210fedcba9876543210")
	if err != nil {
		t.Fatal(err)
	}
	wrongMetaHist, err := ids.NewDatabaseHistory(newID, 1, otherHistID)
	if err != nil {
		t.Fatal(err)
	}
	tBase := backupfmt.UnixNanos(time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC).UnixNano())
	tSafe := tBase + backupfmt.UnixNanos(10*time.Second)
	objs := buildSynthArchiveWith(t, oldID, sm, nil, nil, nil, tBase, tSafe)
	// archiveWith returns an archive whose Meta WAL changes database_id.
	archiveWith := func(mut logentry.Mutation) map[string][]byte {
		at := tBase + backupfmt.UnixNanos(time.Second)
		return buildSynthArchiveWith(t, oldID, sm, nil, nil, map[ids.ShardID][]struct {
			meta  backupfmt.WalEntryMeta
			entry logentry.Entry
		}{
			shardmap.MetaID: {{
				meta:  backupfmt.WalEntryMeta{LSN: 2, Time: at},
				entry: logentry.Entry{LSN: 2, LeaderTime: ids.StampOf(time.Unix(0, int64(at)).UTC()), Mutations: []logentry.Mutation{mut}},
			}},
		}, tBase, tSafe)
	}
	otherDBHist := testHistoryFromDBID(t, testDBID(t, "019512ef-0000-7000-8000-000000000803"), 1).Bytes()
	legacyID := oldID.Bytes()

	putMetaDBID := func(val []byte) func(vfs.FS, string, ids.ShardID, *statemachine.Machine) {
		return func(_ vfs.FS, _ string, sid ids.ShardID, m *statemachine.Machine) {
			if sid != shardmap.MetaID {
				return
			}
			next := m.AppliedLSN() + 1
			last, _ := m.LeaderTime().Get()
			enc, eerr := logentry.EncodeEntry(logentry.Entry{
				LSN:        next,
				LeaderTime: last.Add(ids.DurationMicrosOf(time.Second)),
				Mutations:  []logentry.Mutation{logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: val}},
			})
			if eerr != nil {
				t.Fatal(eerr)
			}
			if eerr := m.Apply(next, enc); eerr != nil {
				t.Fatal(eerr)
			}
		}
	}

	for _, tc := range []struct {
		name       string
		archObjs   map[string][]byte
		inHist     ids.DatabaseHistory
		metaBytes  []byte
		wantSubstr string
	}{
		{
			name:      "valid",
			archObjs:  objs,
			inHist:    newHist,
			metaBytes: nil,
		},
		{
			name:       "same_database_id_as_source",
			archObjs:   objs,
			inHist:     sameDBHist,
			metaBytes:  func() []byte { b := sameDBHist.Bytes(); return b[:] }(),
			wantSubstr: "matches source database ID",
		},
		{
			name:       "same_history_id_as_source",
			archObjs:   objs,
			inHist:     sameHistID,
			metaBytes:  func() []byte { b := sameHistID.Bytes(); return b[:] }(),
			wantSubstr: "matches source history ID",
		},
		{
			name:       "history_number_not_one",
			archObjs:   objs,
			inHist:     badNumHist,
			metaBytes:  func() []byte { b := badNumHist.Bytes(); return b[:] }(),
			wantSubstr: "restored history number = 2, want 1",
		},
		{
			name:       "meta_history_id_mismatch",
			archObjs:   objs,
			inHist:     newHist,
			metaBytes:  func() []byte { b := wrongMetaHist.Bytes(); return b[:] }(),
			wantSubstr: "value mismatch",
		},
		{
			name:       "meta_legacy_16_bytes",
			archObjs:   objs,
			inHist:     newHist,
			metaBytes:  func() []byte { b := newID.Bytes(); return b[:] }(),
			wantSubstr: "value mismatch",
		},
		{
			name:       "archive_meta_legacy_16_bytes",
			archObjs:   archiveWith(logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: legacyID[:]}),
			inHist:     newHist,
			wantSubstr: "decode source database_id from archive meta",
		},
		{
			name:       "archive_meta_missing_database_id",
			archObjs:   archiveWith(logentry.TableDelete{Key: keyspace.DatabaseIdKey()}),
			inHist:     newHist,
			wantSubstr: "archive meta missing database_id",
		},
		{
			name:       "archive_meta_database_id_differs_from_envelope",
			archObjs:   archiveWith(logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: otherDBHist[:]}),
			inHist:     newHist,
			wantSubstr: "does not match envelope database ID",
		},
		{
			name:       "invalid_new_history",
			archObjs:   objs,
			inHist:     ids.DatabaseHistory{},
			wantSubstr: "invalid restored database history",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mut func(vfs.FS, string, ids.ShardID, *statemachine.Machine)
			if tc.metaBytes != nil {
				mut = putMetaDBID(tc.metaBytes)
			}
			fsys, dir := materializeRestored(t, tc.archObjs, sm, newID, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, mut, 0)
			f := checkcore.NewFindings(nil, nil)
			if err := backupcheck.CheckRestore(backupcheck.Input{
				ArchiveObjects: tc.archObjs,
				RestoredFS:     fsys,
				RestoredDir:    dir,
				NewHistory:     tc.inHist,
				Mode:           backupcheck.ModeRestore{PausedAt: testRestorePausedAt},
				Findings:       f,
			}); err != nil {
				t.Fatal(err)
			}
			got := joinedViolations(f)
			if tc.wantSubstr == "" {
				if got != "" {
					t.Fatalf("unexpected violations: %s", got)
				}
				return
			}
			if !strings.Contains(got, tc.wantSubstr) {
				t.Fatalf("violations = %q, want substring %q", got, tc.wantSubstr)
			}
		})
	}
}

func TestCheckRestoreValidatesSigningKeyRotation(t *testing.T) {
	sm := shardmap.Default()
	oldID := testDBID(t, "019512ef-0000-7000-8000-000000000811")
	newID := testDBID(t, "019512ef-0000-7000-8000-000000000812")
	newHist := testHistoryFromDBID(t, newID, 1)
	tBase := backupfmt.UnixNanos(time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC).UnixNano())
	tSafe := tBase + backupfmt.UnixNanos(10*time.Second)
	objs := buildSynthArchiveWith(t, oldID, sm, nil, nil, nil, tBase, tSafe)
	srcKey := testStampKeyBytes(0x11)
	var zeroKey [stamp.SigningKeySize]byte

	archiveWith := func(mut logentry.Mutation) map[string][]byte {
		at := tBase + backupfmt.UnixNanos(time.Second)
		return buildSynthArchiveWith(t, oldID, sm, nil, nil, map[ids.ShardID][]struct {
			meta  backupfmt.WalEntryMeta
			entry logentry.Entry
		}{
			shardmap.MetaID: {{
				meta:  backupfmt.WalEntryMeta{LSN: 2, Time: at},
				entry: logentry.Entry{LSN: 2, LeaderTime: ids.StampOf(time.Unix(0, int64(at)).UTC()), Mutations: []logentry.Mutation{mut}},
			}},
		}, tBase, tSafe)
	}
	for _, tc := range []struct {
		name       string
		archObjs   map[string][]byte
		restMut    logentry.Mutation
		wantSubstr string
	}{
		{
			name:     "valid_rotated",
			archObjs: objs,
		},
		{
			name:       "restored_matches_source",
			archObjs:   objs,
			restMut:    logentry.TablePut{Key: keyspace.StampSigningKeyKey(), Value: srcKey[:]},
			wantSubstr: "restored stamp_signing_key matches source stamp_signing_key",
		},
		{
			name:       "restored_missing",
			archObjs:   objs,
			restMut:    logentry.TableDelete{Key: keyspace.StampSigningKeyKey()},
			wantSubstr: "restored meta missing stamp_signing_key",
		},
		{
			name:       "restored_all_zeros",
			archObjs:   objs,
			restMut:    logentry.TablePut{Key: keyspace.StampSigningKeyKey(), Value: zeroKey[:]},
			wantSubstr: "decode restored stamp_signing_key from meta",
		},
		{
			name:       "restored_short",
			archObjs:   objs,
			restMut:    logentry.TablePut{Key: keyspace.StampSigningKeyKey(), Value: srcKey[:31]},
			wantSubstr: "decode restored stamp_signing_key from meta",
		},
		{
			name:       "source_missing",
			archObjs:   archiveWith(logentry.TableDelete{Key: keyspace.StampSigningKeyKey()}),
			wantSubstr: "archive meta missing stamp_signing_key",
		},
		{
			name:       "source_all_zeros",
			archObjs:   archiveWith(logentry.TablePut{Key: keyspace.StampSigningKeyKey(), Value: zeroKey[:]}),
			wantSubstr: "decode source stamp_signing_key from archive meta",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mut func(vfs.FS, string, ids.ShardID, *statemachine.Machine)
			if tc.restMut != nil {
				mut = mutateMetaKey(t, tc.restMut)
			}
			fsys, dir := materializeRestored(t, tc.archObjs, sm, newID, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, mut, 0)
			f := checkcore.NewFindings(nil, nil)
			if err := backupcheck.CheckRestore(backupcheck.Input{
				ArchiveObjects: tc.archObjs,
				RestoredFS:     fsys,
				RestoredDir:    dir,
				NewHistory:     newHist,
				Mode:           backupcheck.ModeRestore{PausedAt: testRestorePausedAt},
				Findings:       f,
			}); err != nil {
				t.Fatal(err)
			}
			got := joinedViolations(f)
			if tc.wantSubstr == "" {
				if got != "" {
					t.Fatalf("unexpected violations: %s", got)
				}
				return
			}
			if !strings.Contains(got, tc.wantSubstr) {
				t.Fatalf("violations = %q, want substring %q", got, tc.wantSubstr)
			}
		})
	}
}

func testStampKeyBytes(seed byte) [stamp.SigningKeySize]byte {
	var raw [stamp.SigningKeySize]byte
	for i := range raw {
		v := seed + byte(i*13+5)
		if v == 0 {
			v = 1
		}
		raw[i] = v
	}
	return raw
}

func TestCheckRestoreR1Guards(t *testing.T) {
	sm := shardmap.Default()
	oldID := testDBID(t, "019512ef-0000-7000-8000-000000000901")
	newID := testDBID(t, "019512ef-0000-7000-8000-000000000902")
	newHist := testHistoryFromDBID(t, newID, 1)
	tBase := backupfmt.UnixNanos(time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC).UnixNano())
	t1 := tBase + backupfmt.UnixNanos(time.Second)
	t2 := tBase + backupfmt.UnixNanos(2*time.Second)
	tSafe := tBase + backupfmt.UnixNanos(10*time.Second)
	tenants := sm.ActiveTenantShards()
	if len(tenants) == 0 {
		t.Fatal("default shard map has no tenant shards")
	}
	tenant := tenants[0]

	t.Run("archive_read_finding_propagates_C4", func(t *testing.T) {
		objs := buildSynthArchive(t, oldID, sm, nil, tBase, tSafe)
		// Corrupt one commit object so archive.Read reports a finding.
		for k, v := range objs {
			if strings.Contains(k, "/main/c/") {
				bad := append([]byte(nil), v...)
				bad[len(bad)-1] ^= 0xff
				objs[k] = bad
				break
			}
		}
		fsys, dir := materializeRestored(t, buildSynthArchive(t, oldID, sm, nil, tBase, tSafe), sm, newID, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, nil, 0)
		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, NewHistory: newHist, Mode: backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, Findings: f,
		}); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(joinedViolations(f), "archive finding") {
			t.Fatalf("violations = %q, want archive finding (C4)", joinedViolations(f))
		}
	})

	t.Run("out_of_range_target_rejected_C5", func(t *testing.T) {
		objs := buildSynthArchive(t, oldID, sm, nil, tBase, tSafe)
		fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, nil, 0)
		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, Target: opt.Some(tSafe + 1), NewHistory: newHist, Mode: backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, Findings: f,
		}); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(joinedViolations(f), "outside [") {
			t.Fatalf("violations = %q, want outside [TMin, TSafe] range error (C5)", joinedViolations(f))
		}
	})

	// The tenant entry refers to Global LSN 3, which lies past a hole in a
	// later commit that is not restorable. Only the replay of the checker can
	// see that the floor crosses the hole.
	t.Run("wal_lsn_gap_detected_C1", func(t *testing.T) {
		g1 := logentry.Entry{LSN: 1, LeaderTime: ids.StampOf(time.Unix(0, int64(t1)).UTC()), Mutations: []logentry.Mutation{logentry.TablePut{Key: []byte{0x01, 'a'}, Value: []byte("1")}}}
		te1 := logentry.Entry{LSN: 1, LeaderTime: ids.StampOf(time.Unix(0, int64(t1)).UTC()), RefLSN: opt.Some(logentry.LSN(3)), Mutations: []logentry.Mutation{logentry.TablePut{Key: []byte{0x01, 't'}, Value: []byte("x")}}}
		b, hist, cid, state := buildSynthArchiveBuilder(t, oldID, sm, nil, nil, map[ids.ShardID][]struct {
			meta  backupfmt.WalEntryMeta
			entry logentry.Entry
		}{
			shardmap.GlobalID: {{meta: backupfmt.WalEntryMeta{LSN: 1, Time: t1}, entry: g1}},
			tenant:            {{meta: backupfmt.WalEntryMeta{LSN: 1, Time: t1, RefLSN: opt.Some(logentry.LSN(3))}, entry: te1}},
		}, tBase, tSafe)
		late := tSafe + 1
		g3 := logentry.Entry{LSN: 3, LeaderTime: ids.StampOf(time.Unix(0, int64(late)).UTC()), Mutations: []logentry.Mutation{logentry.TablePut{Key: []byte{0x01, 'c'}, Value: []byte("3")}}}
		enc, err := logentry.EncodeEntry(g3)
		if err != nil {
			t.Fatal(err)
		}
		frames, err := archivetest.EncodeWALFrames([]archivetest.WALFrameSpec{{Meta: backupfmt.WalEntryMeta{LSN: 3, Time: late}, Entry: enc}})
		if err != nil {
			t.Fatal(err)
		}
		ends := make([]backupfmt.ShardEnd, 0, len(state.Bases))
		for _, sb := range state.Bases {
			end := sb.CheckpointLSN
			switch sb.ShardID {
			case shardmap.GlobalID:
				end = 3
			case tenant:
				end = 1
			}
			ends = append(ends, backupfmt.ShardEnd{ShardID: sb.ShardID, LSN: end})
		}
		if _, _, err := b.PutCommit(hist, backupfmt.Commit{
			Place:            backupfmt.Place{History: 1, Seq: 2},
			PreviousCommitID: opt.Some(cid),
			BootSeq:          1,
			CutTime:          late,
			Ends:             ends,
			WAL:              []backupfmt.CommitWAL{{ShardID: shardmap.GlobalID, FirstLSN: 3, LastLSN: 3, Payload: backupfmt.InlineWAL{Frames: frames}}},
			Bases:            backupfmt.BasesAt{Seq: 1},
		}); err != nil {
			t.Fatal(err)
		}
		objs := b.Objects()
		fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, nil, 0)
		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, NewHistory: newHist, Mode: backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, Findings: f,
		}); err != nil {
			t.Fatal(err)
		}
		if want := `shard "global" WAL gap: got LSN 3, want 2`; !strings.Contains(joinedViolations(f), want) {
			t.Fatalf("violations = %q, want %q (C1)", joinedViolations(f), want)
		}
	})

	t.Run("ref_lsn_floor_enforced_C2", func(t *testing.T) {
		g1 := logentry.Entry{LSN: 1, LeaderTime: ids.StampOf(time.Unix(0, int64(t1)).UTC()), Mutations: []logentry.Mutation{logentry.TablePut{Key: []byte{0x01, 'a'}, Value: []byte("1")}}}
		g2 := logentry.Entry{LSN: 2, LeaderTime: ids.StampOf(time.Unix(0, int64(tSafe)).UTC()), Mutations: []logentry.Mutation{logentry.TablePut{Key: []byte{0x01, 'b'}, Value: []byte("2")}}}
		te1 := logentry.Entry{LSN: 1, LeaderTime: ids.StampOf(time.Unix(0, int64(t1)).UTC()), RefLSN: opt.Some(logentry.LSN(2)), Mutations: []logentry.Mutation{logentry.TablePut{Key: []byte{0x01, 't'}, Value: []byte("x")}}}
		objs := buildSynthArchiveWith(t, oldID, sm, nil, nil, map[ids.ShardID][]struct {
			meta  backupfmt.WalEntryMeta
			entry logentry.Entry
		}{
			shardmap.GlobalID: {
				{meta: backupfmt.WalEntryMeta{LSN: 1, Time: t1}, entry: g1},
				{meta: backupfmt.WalEntryMeta{LSN: 2, Time: tSafe}, entry: g2},
			},
			tenant: {{meta: backupfmt.WalEntryMeta{LSN: 1, Time: t1, RefLSN: opt.Some(logentry.LSN(2))}, entry: te1}},
		}, tBase, tSafe)
		applyEntries := func(_ vfs.FS, _ string, sid ids.ShardID, m *statemachine.Machine) {
			var list []logentry.Entry
			switch sid {
			case shardmap.GlobalID:
				list = []logentry.Entry{g1, g2}
			case tenant:
				list = []logentry.Entry{te1}
			}
			for _, e := range list {
				raw, err := logentry.EncodeEntry(e)
				if err != nil {
					t.Fatal(err)
				}
				if err := m.Apply(e.LSN, raw); err != nil {
					t.Fatal(err)
				}
			}
		}
		fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, applyEntries, 0)
		// Force target t2 (between t1 and tSafe): Global LSN 2 is after t2 yet required by tenant RefLSN=2,
		// so enforcing the ref_lsn floor produces zero violations (and dropping it fails OP-2).
		f := checkcore.NewFindings(nil, nil)
		if err := backupcheck.CheckRestore(backupcheck.Input{
			ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, Target: opt.Some(t2), NewHistory: newHist, Mode: backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, Findings: f,
		}); err != nil {
			t.Fatal(err)
		}
		if vs := f.Violations(); len(vs) != 0 {
			t.Fatalf("unexpected OP-2 violations when ref_lsn floor requires Global LSN 2 at t2: %+v", vs)
		}
	})

	// A takeover cut the first history at t1, so a later target before the
	// first commit of the successor restores only what was written by t1,
	// although the parent commit holds an entry at tSafe.
	t.Run("target_clamped_to_takeover_cut_C8", func(t *testing.T) {
		g1 := logentry.Entry{LSN: 1, LeaderTime: ids.StampOf(time.Unix(0, int64(t1)).UTC()), Mutations: []logentry.Mutation{logentry.TablePut{Key: []byte{0x01, 'a'}, Value: []byte("early")}}}
		g2 := logentry.Entry{LSN: 2, LeaderTime: ids.StampOf(time.Unix(0, int64(tSafe)).UTC()), Mutations: []logentry.Mutation{logentry.TablePut{Key: []byte{0x01, 'b'}, Value: []byte("late")}}}
		b, hist, cid, state := buildSynthArchiveBuilder(t, oldID, sm, nil, nil, map[ids.ShardID][]struct {
			meta  backupfmt.WalEntryMeta
			entry logentry.Entry
		}{
			shardmap.GlobalID: {
				{meta: backupfmt.WalEntryMeta{LSN: 1, Time: t1}, entry: g1},
				{meta: backupfmt.WalEntryMeta{LSN: 2, Time: tSafe}, entry: g2},
			},
		}, tBase, tSafe)
		target, childCut := tSafe+1, tSafe+2
		histID, err := archivetest.MakeHistoryID(2)
		if err != nil {
			t.Fatal(err)
		}
		child, err := b.StartHistory(2, 2, histID, opt.Some(backupfmt.Cut{History: hist, Seq: 1, CommitID: cid, ToTime: t1}), opt.None[backupfmt.Floor](), childCut)
		if err != nil {
			t.Fatal(err)
		}
		ends := make([]backupfmt.ShardEnd, 0, len(state.Bases))
		for _, sb := range state.Bases {
			ends = append(ends, backupfmt.ShardEnd{ShardID: sb.ShardID, LSN: sb.CheckpointLSN})
		}
		if _, _, err := b.PutCommit(child, backupfmt.Commit{
			Place:      backupfmt.Place{History: 2, Seq: 1},
			BootSeq:    1,
			CutTime:    childCut,
			Restorable: true,
			Ends:       ends,
			Bases:      backupfmt.NewBases{State: state},
		}); err != nil {
			t.Fatal(err)
		}
		objs := b.Objects()

		check := func(applied ...logentry.Entry) []string {
			apply := func(_ vfs.FS, _ string, sid ids.ShardID, m *statemachine.Machine) {
				if sid != shardmap.GlobalID {
					return
				}
				for _, e := range applied {
					raw, err := logentry.EncodeEntry(e)
					if err != nil {
						t.Fatal(err)
					}
					if err := m.Apply(e.LSN, raw); err != nil {
						t.Fatal(err)
					}
				}
			}
			fsys, dir := materializeRestored(t, objs, sm, newID, backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, apply, 0)
			f := checkcore.NewFindings(nil, nil)
			if err := backupcheck.CheckRestore(backupcheck.Input{
				ArchiveObjects: objs, RestoredFS: fsys, RestoredDir: dir, Target: opt.Some(target), NewHistory: newHist, Mode: backupcheck.ModeRestore{PausedAt: testRestorePausedAt}, Findings: f,
			}); err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, v := range f.Violations() {
				got = append(got, fmt.Sprint(v))
			}
			return got
		}
		if vs := check(g1); len(vs) != 0 {
			t.Fatalf("violations for the state at the takeover cut = %q, want none (C8)", vs)
		}
		if vs := check(g1, g2); len(vs) == 0 {
			t.Fatal("CheckRestore accepted an entry past the takeover cut (C8)")
		}
	})
}
