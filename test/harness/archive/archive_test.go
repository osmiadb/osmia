package archive_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/archive"
	"github.com/osmiadb/osmia/test/harness/archive/archivetest"
)

var (
	metaShard   = ids.ShardID("meta")
	globalShard = ids.ShardID("global")
	crcTable    = crc32.MakeTable(crc32.Castagnoli)
)

func mustDBID(t *testing.T, seed byte) ids.DatabaseID {
	t.Helper()
	id, err := archivetest.MakeDatabaseID(seed)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func mustHistID(t *testing.T, seed byte) ids.HistoryID {
	t.Helper()
	id, err := archivetest.MakeHistoryID(seed)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func mustDestID(t *testing.T, seed byte) backupfmt.DestinationID {
	t.Helper()
	id, err := archivetest.MakeDestinationID(seed)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func mustBuilderDest(t *testing.T, b *archivetest.Builder) backupfmt.DestinationID {
	t.Helper()
	id, ok := b.DestinationID()
	if !ok {
		t.Fatal("builder has no DestinationID")
	}
	return id
}

func mustStart(
	t *testing.T,
	b *archivetest.Builder,
	idx backupfmt.LogIndex,
	num ids.HistoryNumber,
	hSeed byte,
	cut opt.Val[backupfmt.Cut],
	fl opt.Val[backupfmt.Floor],
	at backupfmt.UnixNanos,
) backupfmt.HistoryRef {
	t.Helper()
	ref, err := b.StartHistory(idx, num, mustHistID(t, hSeed), cut, fl, at)
	if err != nil {
		t.Fatal(err)
	}
	return ref
}

func mustClose(
	t *testing.T,
	b *archivetest.Builder,
	idx backupfmt.LogIndex,
	num ids.HistoryNumber,
	cur backupfmt.HistoryRef,
	fl backupfmt.Floor,
	at backupfmt.UnixNanos,
) {
	t.Helper()
	if err := b.CloseHistory(idx, num, cur, fl, 3600_000_000_000, at); err != nil {
		t.Fatal(err)
	}
}

func mustBase(
	t *testing.T,
	b *archivetest.Builder,
	h backupfmt.HistoryRef,
	boot backupfmt.CommitSeq,
	shard ids.ShardID,
	lsn logentry.LSN,
	cutTime backupfmt.UnixNanos,
	walFrom backupfmt.Place,
	tag string,
) backupfmt.ShardBase {
	t.Helper()
	sb, err := b.PutBase(h, boot, shard, lsn, cutTime, walFrom, []archivetest.FileSpec{
		{Path: "state.sst", Data: []byte("base-" + string(shard) + "-" + tag)},
	}, cutTime)
	if err != nil {
		t.Fatal(err)
	}
	return sb
}

func mustInlineWAL(t *testing.T, shard ids.ShardID, frames ...archivetest.WALFrameSpec) backupfmt.CommitWAL {
	t.Helper()
	enc, err := archivetest.EncodeWALFrames(frames)
	if err != nil {
		t.Fatal(err)
	}
	return backupfmt.CommitWAL{
		ShardID:  shard,
		FirstLSN: frames[0].Meta.LSN,
		LastLSN:  frames[len(frames)-1].Meta.LSN,
		Payload:  backupfmt.InlineWAL{Frames: enc},
	}
}

func mustWALObj(
	t *testing.T,
	b *archivetest.Builder,
	h backupfmt.HistoryRef,
	seq, boot backupfmt.CommitSeq,
	shard ids.ShardID,
	frames ...archivetest.WALFrameSpec,
) (backupfmt.CommitWAL, backupfmt.ObjectKey) {
	t.Helper()
	key, err := b.PutWALObject(h, seq, boot, frames)
	if err != nil {
		t.Fatal(err)
	}
	return backupfmt.CommitWAL{
		ShardID:  shard,
		FirstLSN: frames[0].Meta.LSN,
		LastLSN:  frames[len(frames)-1].Meta.LSN,
		Payload:  backupfmt.ObjectWAL{Key: key},
	}, key
}

func mustCommit(t *testing.T, b *archivetest.Builder, h backupfmt.HistoryRef, c backupfmt.Commit) (backupfmt.ObjectKey, backupfmt.CommitID) {
	t.Helper()
	key, cid, err := b.PutCommit(h, c)
	if err != nil {
		t.Fatal(err)
	}
	return key, cid
}

func walFrame(lsn logentry.LSN, at backupfmt.UnixNanos, body string) archivetest.WALFrameSpec {
	return archivetest.WALFrameSpec{
		Meta:  backupfmt.WalEntryMeta{LSN: lsn, Time: at},
		Entry: []byte(body),
	}
}

func mustReadClean(t *testing.T, objs map[string][]byte) archive.Destination {
	t.Helper()
	d, findings := archive.Read(objs)
	if len(findings) != 0 {
		t.Fatalf("unexpected findings: %v", findings)
	}
	dest, ok := d.Get()
	if !ok {
		t.Fatal("Read returned None with no findings")
	}
	return dest
}

func assertHasFinding(t *testing.T, findings []archive.Finding, want archive.FindingKind) {
	t.Helper()
	for _, f := range findings {
		if f.Kind == want {
			return
		}
	}
	t.Fatalf("expected finding %q, got %v", want, findings)
}

func assertHasFindingMessage(t *testing.T, findings []archive.Finding, want archive.FindingKind, substr string) {
	t.Helper()
	for _, f := range findings {
		if f.Kind == want && bytes.Contains([]byte(f.Message), []byte(substr)) {
			return
		}
	}
	t.Fatalf("expected finding %q containing %q, got %v", want, substr, findings)
}

func parseFileKey(t *testing.T, k string) (backupfmt.FileObject, bool) {
	t.Helper()
	okKey, err := backupfmt.ParseObjectKey(k)
	if err != nil {
		return backupfmt.FileObject{}, false
	}
	parsed, ok := backupfmt.ParseHistoryObject(okKey)
	if !ok {
		return backupfmt.FileObject{}, false
	}
	fo, isFile := parsed.(backupfmt.FileObject)
	return fo, isFile
}

func mustSnapshot(t *testing.T, res archive.LookupResult) archive.Snapshot {
	t.Helper()
	snap, ok := res.(archive.Snapshot)
	if !ok {
		t.Fatalf("expected Snapshot, got %T (%#v)", res, res)
	}
	return snap
}

func shardByID(t *testing.T, snap archive.Snapshot, id ids.ShardID) archive.ShardSnapshot {
	t.Helper()
	for _, s := range snap.Shards {
		if s.ShardID == id {
			return s
		}
	}
	t.Fatalf("snapshot missing shard %q", id)
	return archive.ShardSnapshot{}
}

func TestDifferentShardBaseTimesAcrossCommits(t *testing.T) {
	b := archivetest.New(mustDBID(t, 1))
	h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
	p1 := backupfmt.Place{History: 1, Seq: 1}

	meta1 := mustBase(t, b, h1, 1, metaShard, 1, 100, p1, "m1")
	glob1 := mustBase(t, b, h1, 1, globalShard, 1, 90, p1, "g1")
	_, cid1 := mustCommit(t, b, h1, backupfmt.Commit{
		Place:      p1,
		BootSeq:    1,
		CutTime:    100,
		Restorable: true,
		Ends: []backupfmt.ShardEnd{
			{ShardID: metaShard, LSN: 1},
			{ShardID: globalShard, LSN: 1},
		},
		Bases: backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{meta1, glob1}}},
	})

	_, cid2 := mustCommit(t, b, h1, backupfmt.Commit{
		Place:            backupfmt.Place{History: 1, Seq: 2},
		PreviousCommitID: opt.Some(cid1),
		BootSeq:          1,
		CutTime:          200,
		Restorable:       true,
		LastRestorable:   opt.Some(p1),
		Ends: []backupfmt.ShardEnd{
			{ShardID: metaShard, LSN: 2},
			{ShardID: globalShard, LSN: 2},
		},
		WAL: []backupfmt.CommitWAL{
			mustInlineWAL(t, metaShard, walFrame(2, 150, "m-150")),
			mustInlineWAL(t, globalShard, walFrame(2, 180, "g-180")),
		},
		Bases: backupfmt.BasesAt{Seq: 1},
	})

	meta2 := mustBase(t, b, h1, 1, metaShard, 2, 150, backupfmt.Place{History: 1, Seq: 2}, "m2")
	_, cid3 := mustCommit(t, b, h1, backupfmt.Commit{
		Place:            backupfmt.Place{History: 1, Seq: 3},
		PreviousCommitID: opt.Some(cid2),
		BootSeq:          1,
		CutTime:          300,
		Restorable:       true,
		LastRestorable:   opt.Some(backupfmt.Place{History: 1, Seq: 2}),
		Ends: []backupfmt.ShardEnd{
			{ShardID: metaShard, LSN: 3},
			{ShardID: globalShard, LSN: 3},
		},
		WAL: []backupfmt.CommitWAL{
			mustInlineWAL(t, metaShard, walFrame(3, 260, "m-260")),
			mustInlineWAL(t, globalShard, walFrame(3, 280, "g-280")),
		},
		Bases: backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{meta2, glob1}}},
	})

	glob2 := mustBase(t, b, h1, 1, globalShard, 3, 280, backupfmt.Place{History: 1, Seq: 3}, "g2")
	mustCommit(t, b, h1, backupfmt.Commit{
		Place:            backupfmt.Place{History: 1, Seq: 4},
		PreviousCommitID: opt.Some(cid3),
		BootSeq:          1,
		CutTime:          400,
		Restorable:       true,
		LastRestorable:   opt.Some(backupfmt.Place{History: 1, Seq: 3}),
		Ends: []backupfmt.ShardEnd{
			{ShardID: metaShard, LSN: 3},
			{ShardID: globalShard, LSN: 4},
		},
		WAL: []backupfmt.CommitWAL{
			mustInlineWAL(t, globalShard, walFrame(4, 350, "g-350")),
		},
		Bases: backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{meta2, glob2}}},
	})

	d := mustReadClean(t, b.Objects())
	if len(d.Unused()) != 0 {
		t.Fatalf("expected no unused objects, got %v", d.Unused())
	}

	s150 := mustSnapshot(t, d.At(150))
	if s150.Commit.Commit.Place.Seq != 2 {
		t.Fatalf("At(150) chose seq %d, want 2", s150.Commit.Commit.Place.Seq)
	}
	if m := shardByID(t, s150, metaShard); m.Base.Manifest != meta1.Manifest || len(m.WAL) != 1 || m.WAL[0].Meta.LSN != 2 {
		t.Fatalf("At(150) meta = manifest %s wal %v, want meta1 and LSN 2", m.Base.Manifest, m.WAL)
	}
	if g := shardByID(t, s150, globalShard); g.Base.Manifest != glob1.Manifest || len(g.WAL) != 0 {
		t.Fatalf("At(150) global = manifest %s wal %v, want glob1 and no WAL (180 > 150)", g.Base.Manifest, g.WAL)
	}

	s300 := mustSnapshot(t, d.At(300))
	if m := shardByID(t, s300, metaShard); m.Base.Manifest != meta2.Manifest || len(m.WAL) != 1 || m.WAL[0].Meta.LSN != 3 {
		t.Fatalf("At(300) meta = manifest %s wal %v, want meta2 and LSN 3", m.Base.Manifest, m.WAL)
	}
	if g := shardByID(t, s300, globalShard); g.Base.Manifest != glob1.Manifest || len(g.WAL) != 2 {
		t.Fatalf("At(300) global = manifest %s wal len %d, want glob1 and 2 frames", g.Base.Manifest, len(g.WAL))
	}

	sLatest := mustSnapshot(t, d.Latest())
	if sLatest.Commit.Commit.Place.Seq != 4 {
		t.Fatalf("Latest() chose seq %d, want 4", sLatest.Commit.Commit.Place.Seq)
	}
	if g := shardByID(t, sLatest, globalShard); g.Base.Manifest != glob2.Manifest || len(g.WAL) != 1 || g.WAL[0].Meta.LSN != 4 {
		t.Fatalf("Latest() global = manifest %s wal %v, want glob2 and LSN 4", g.Base.Manifest, g.WAL)
	}

	// Mutate a fifth commit to point BasesAt(1) instead of seq 4 (stale base).
	badObjs := b.Objects()
	lastCommitKey, err := backupfmt.CommitKey(mustBuilderDest(t, b), h1, 4)
	if err != nil {
		t.Fatal(err)
	}
	_, payload4, err := backupfmt.DecodeEnvelope(badObjs[lastCommitKey.String()])
	if err != nil {
		t.Fatal(err)
	}
	mustCommit(t, b, h1, backupfmt.Commit{
		Place:            backupfmt.Place{History: 1, Seq: 5},
		PreviousCommitID: opt.Some(backupfmt.CommitIDOf(payload4)),
		BootSeq:          1,
		CutTime:          500,
		Restorable:       true,
		LastRestorable:   opt.Some(backupfmt.Place{History: 1, Seq: 4}),
		Ends: []backupfmt.ShardEnd{
			{ShardID: metaShard, LSN: 3},
			{ShardID: globalShard, LSN: 4},
		},
		Bases: backupfmt.BasesAt{Seq: 1},
	})
	_, findings := archive.Read(b.Objects())
	assertHasFinding(t, findings, archive.FindingBasesMismatch)

	// BasesAt pointing at a commit without NewBases (seq 2 holds BasesAt(1)).
	b2 := archivetest.New(mustDBID(t, 2))
	h := mustStart(t, b2, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
	bm := mustBase(t, b2, h, 1, metaShard, 1, 100, backupfmt.Place{History: 1, Seq: 1}, "m1")
	_, c1 := mustCommit(t, b2, h, backupfmt.Commit{
		Place:      backupfmt.Place{History: 1, Seq: 1},
		BootSeq:    1,
		CutTime:    100,
		Restorable: true,
		Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
		Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{bm}}},
	})
	_, c2 := mustCommit(t, b2, h, backupfmt.Commit{
		Place:            backupfmt.Place{History: 1, Seq: 2},
		PreviousCommitID: opt.Some(c1),
		BootSeq:          1,
		CutTime:          200,
		Restorable:       true,
		Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
		Bases:            backupfmt.BasesAt{Seq: 1},
	})
	mustCommit(t, b2, h, backupfmt.Commit{
		Place:            backupfmt.Place{History: 1, Seq: 3},
		PreviousCommitID: opt.Some(c2),
		BootSeq:          1,
		CutTime:          300,
		Restorable:       true,
		Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
		Bases:            backupfmt.BasesAt{Seq: 2},
	})
	_, findings = archive.Read(b2.Objects())
	assertHasFinding(t, findings, archive.FindingInvalidCommit)
}

func TestBaseCutAfterCommitCutIsFinding(t *testing.T) {
	t.Run("selectable_commit", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 1))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		p1 := backupfmt.Place{History: 1, Seq: 1}
		futureBase := mustBase(t, b, h1, 1, metaShard, 1, 150, p1, "future")
		mustCommit(t, b, h1, backupfmt.Commit{
			Place:      p1,
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{futureBase}}},
		})
		_, findings := archive.Read(b.Objects())
		assertHasFinding(t, findings, archive.FindingBaseAfterCut)
	})

	t.Run("wal_only_commit_before_oldest", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 2))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		p1 := backupfmt.Place{History: 1, Seq: 1}
		p2 := backupfmt.Place{History: 1, Seq: 2}
		futureBase := mustBase(t, b, h1, 1, metaShard, 1, 150, p1, "future")
		_, cid1 := mustCommit(t, b, h1, backupfmt.Commit{
			Place:      p1,
			BootSeq:    1,
			CutTime:    100,
			Restorable: false,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{futureBase}}},
		})
		okBase := mustBase(t, b, h1, 1, metaShard, 1, 100, p1, "ok")
		mustCommit(t, b, h1, backupfmt.Commit{
			Place:            p2,
			PreviousCommitID: opt.Some(cid1),
			BootSeq:          1,
			CutTime:          200,
			Restorable:       true,
			Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:            backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{okBase}}},
		})
		mustClose(t, b, 2, 1, h1, backupfmt.Floor{Closed: p1, Oldest: p2, OldestTime: 101}, 200)
		_, findings := archive.Read(b.Objects())
		assertHasFinding(t, findings, archive.FindingBaseAfterCut)
	})

	t.Run("wal_from_before_closed_floor", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 3))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		p1 := backupfmt.Place{History: 1, Seq: 1}
		p2 := backupfmt.Place{History: 1, Seq: 2}
		bm := mustBase(t, b, h1, 1, metaShard, 1, 100, p1, "m1")
		mustCommit(t, b, h1, backupfmt.Commit{
			Place:            p2,
			BootSeq:          1,
			PreviousCommitID: opt.Some(backupfmt.CommitIDOf([]byte("closed-prev"))),
			CutTime:          200,
			Restorable:       true,
			Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:            backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{bm}}},
		})
		mustClose(t, b, 2, 1, h1, backupfmt.Floor{Closed: p2, Oldest: p2, OldestTime: 101}, 200)
		_, findings := archive.Read(b.Objects())
		assertHasFinding(t, findings, archive.FindingClosedBaseRef)
	})

	t.Run("wal_from_after_commit_place", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 4))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		p1 := backupfmt.Place{History: 1, Seq: 1}
		p2 := backupfmt.Place{History: 1, Seq: 2}
		bm := mustBase(t, b, h1, 1, metaShard, 1, 100, p2, "m1")
		mustCommit(t, b, h1, backupfmt.Commit{
			Place:      p1,
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{bm}}},
		})
		_, findings := archive.Read(b.Objects())
		assertHasFinding(t, findings, archive.FindingInvalidCommit)
	})
}

func TestClosedPartIgnoredAndUnusedEvenWhenObjectsReappear(t *testing.T) {
	b := archivetest.New(mustDBID(t, 1))
	h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
	p1 := backupfmt.Place{History: 1, Seq: 1}
	p2 := backupfmt.Place{History: 1, Seq: 2}
	p3 := backupfmt.Place{History: 1, Seq: 3}

	mOld := mustBase(t, b, h1, 1, metaShard, 1, 100, p1, "old")
	c1Key, cid1 := mustCommit(t, b, h1, backupfmt.Commit{
		Place:      p1,
		BootSeq:    1,
		CutTime:    100,
		Restorable: true,
		Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
		Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{mOld}}},
	})
	w2, w2Key := mustWALObj(t, b, h1, 2, 1, metaShard, walFrame(2, 150, "closed-wal"))
	c2Key, cid2 := mustCommit(t, b, h1, backupfmt.Commit{
		Place:            p2,
		PreviousCommitID: opt.Some(cid1),
		BootSeq:          1,
		CutTime:          200,
		Restorable:       true,
		Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 2}},
		WAL:              []backupfmt.CommitWAL{w2},
		Bases:            backupfmt.BasesAt{Seq: 1},
	})
	mNew := mustBase(t, b, h1, 1, metaShard, 2, 200, p3, "new")
	mustCommit(t, b, h1, backupfmt.Commit{
		Place:            p3,
		PreviousCommitID: opt.Some(cid2),
		BootSeq:          1,
		CutTime:          300,
		Restorable:       true,
		Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 3}},
		WAL:              []backupfmt.CommitWAL{mustInlineWAL(t, metaShard, walFrame(3, 250, "open-wal"))},
		Bases:            backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{mNew}}},
	})
	mustClose(t, b, 2, 1, h1, backupfmt.Floor{Closed: p3, Oldest: p3, OldestTime: 201}, 300)

	// Corrupt closed commit 1 and closed commit 2: reader must never read them.
	objs := b.Objects()
	objs[c1Key.String()][0] ^= 0xff
	objs[c2Key.String()][0] ^= 0xff

	d := mustReadClean(t, objs)
	if got := d.OpenCommits(); len(got) != 1 || got[0].Commit.Place != p3 {
		t.Fatalf("OpenCommits = %v, want only %v", got, p3)
	}
	unused := d.Unused()
	for _, want := range []string{c1Key.String(), c2Key.String(), w2Key.String(), mOld.Manifest.String()} {
		if !slices.Contains(unused, want) {
			t.Errorf("Unused missing %q; got %v", want, unused)
		}
	}
	out, ok := d.At(150).(archive.OutsideRetention)
	if !ok || out.Reason != archive.OutsideBeforeOldest {
		t.Fatalf("At(150) = %#v, want OutsideBeforeOldest", d.At(150))
	}
}

func TestTimeBetweenClosedAndOldestIsOutsideNotBroken(t *testing.T) {
	b := archivetest.New(mustDBID(t, 1))
	h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
	p1 := backupfmt.Place{History: 1, Seq: 1}
	p2 := backupfmt.Place{History: 1, Seq: 2}
	p3 := backupfmt.Place{History: 1, Seq: 3}
	p4 := backupfmt.Place{History: 1, Seq: 4}

	// Commit 2 sits in [Closed, Oldest): its own base manifest was deleted,
	// while its WAL frame LSN 2 is still required by commit 3's base at LSN 1.
	m2Deleted := mustBase(t, b, h1, 1, metaShard, 1, 100, p1, "m2-deleted")
	_, cid2 := mustCommit(t, b, h1, backupfmt.Commit{
		Place:            p2,
		PreviousCommitID: opt.Some(backupfmt.CommitIDOf([]byte("closed-1"))),
		BootSeq:          1,
		CutTime:          200,
		Restorable:       false,
		Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 2}},
		WAL:              []backupfmt.CommitWAL{mustInlineWAL(t, metaShard, walFrame(2, 180, "needed-wal-2"))},
		Bases:            backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m2Deleted}}},
	})
	b.Delete(m2Deleted.Manifest.String())

	m3 := mustBase(t, b, h1, 1, metaShard, 1, 100, p2, "m3")
	_, cid3 := mustCommit(t, b, h1, backupfmt.Commit{
		Place:            p3,
		PreviousCommitID: opt.Some(cid2),
		BootSeq:          1,
		CutTime:          300,
		Restorable:       true,
		Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 3}},
		WAL:              []backupfmt.CommitWAL{mustInlineWAL(t, metaShard, walFrame(3, 280, "wal-3"))},
		Bases:            backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m3}}},
	})
	mustCommit(t, b, h1, backupfmt.Commit{
		Place:            p4,
		PreviousCommitID: opt.Some(cid3),
		BootSeq:          1,
		CutTime:          400,
		Restorable:       true,
		Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 4}},
		WAL:              []backupfmt.CommitWAL{mustInlineWAL(t, metaShard, walFrame(4, 380, "wal-4"))},
		Bases:            backupfmt.BasesAt{Seq: 3},
	})
	mustClose(t, b, 2, 1, h1, backupfmt.Floor{Closed: p2, Oldest: p3, OldestTime: 201}, 400)

	d := mustReadClean(t, b.Objects())
	open := d.OpenCommits()
	if len(open) != 3 || open[0].Selectable || !open[1].Selectable || !open[2].Selectable {
		t.Fatalf("unexpected open/selectable flags: %+v", open)
	}
	for _, ts := range []backupfmt.UnixNanos{150, 200} {
		out, ok := d.At(ts).(archive.OutsideRetention)
		if !ok || out.Reason != archive.OutsideBeforeOldest {
			t.Fatalf("At(%d) = %#v, want OutsideBeforeOldest", ts, d.At(ts))
		}
	}
	outAfter, ok := d.At(401).(archive.OutsideRetention)
	if !ok || outAfter.Reason != archive.OutsideAfterLast {
		t.Fatalf("At(401) = %#v, want OutsideAfterLast", d.At(401))
	}
	s201 := mustSnapshot(t, d.At(201))
	if m := shardByID(t, s201, metaShard); len(m.WAL) != 1 || m.WAL[0].Meta.LSN != 2 {
		t.Fatalf("At(201) meta WAL = %v, want LSN [2]", m.WAL)
	}
	s300 := mustSnapshot(t, d.At(300))
	if m := shardByID(t, s300, metaShard); len(m.WAL) != 2 || m.WAL[0].Meta.LSN != 2 || m.WAL[1].Meta.LSN != 3 {
		t.Fatalf("At(300) meta WAL = %v, want LSNs [2, 3]", m.WAL)
	}

	// BasesAt pointing at closed seq 1 from a selectable commit is a finding.
	bClosedRef := archivetest.New(mustDBID(t, 2))
	h := mustStart(t, bClosedRef, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
	_, c2 := mustCommit(t, bClosedRef, h, backupfmt.Commit{
		Place:            p2,
		PreviousCommitID: opt.Some(backupfmt.CommitIDOf([]byte("closed-1"))),
		BootSeq:          1,
		CutTime:          200,
		Restorable:       false,
		Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 2}},
		Bases:            backupfmt.BasesAt{Seq: 1},
	})
	mustCommit(t, bClosedRef, h, backupfmt.Commit{
		Place:            p3,
		PreviousCommitID: opt.Some(c2),
		BootSeq:          1,
		CutTime:          300,
		Restorable:       true,
		Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 2}},
		Bases:            backupfmt.BasesAt{Seq: 1},
	})
	mustClose(t, bClosedRef, 2, 1, h, backupfmt.Floor{Closed: p2, Oldest: p3, OldestTime: 201}, 300)
	_, findings := archive.Read(bClosedRef.Objects())
	assertHasFinding(t, findings, archive.FindingClosedBaseRef)
}

func TestGapInOneShardEndingWithLaterBase(t *testing.T) {
	build := func(markC2, markC3, markC4 bool) map[string][]byte {
		b := archivetest.New(mustDBID(t, 1))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		p1 := backupfmt.Place{History: 1, Seq: 1}
		m1 := mustBase(t, b, h1, 1, metaShard, 1, 100, p1, "m1")
		g1 := mustBase(t, b, h1, 1, globalShard, 1, 100, p1, "g1")
		_, cid1 := mustCommit(t, b, h1, backupfmt.Commit{
			Place:      p1,
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}, {ShardID: globalShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1, g1}}},
		})
		// Commit 2 has a gap on global: LSN 2 is missing while LSN 3 is shipped.
		_, cid2 := mustCommit(t, b, h1, backupfmt.Commit{
			Place:            backupfmt.Place{History: 1, Seq: 2},
			PreviousCommitID: opt.Some(cid1),
			BootSeq:          1,
			CutTime:          200,
			Restorable:       markC2,
			Ends: []backupfmt.ShardEnd{
				{ShardID: metaShard, LSN: 2},
				{ShardID: globalShard, LSN: 3, HoleLSN: opt.Some(logentry.LSN(2))},
			},
			WAL: []backupfmt.CommitWAL{
				mustInlineWAL(t, metaShard, walFrame(2, 150, "m2")),
				mustInlineWAL(t, globalShard, walFrame(3, 180, "g3")),
			},
			Bases: backupfmt.BasesAt{Seq: 1},
		})
		// Commit 3 introduces global base at LSN 3 (cut 250 > prevCut 200).
		g2 := mustBase(t, b, h1, 1, globalShard, 3, 250, backupfmt.Place{History: 1, Seq: 3}, "g2")
		_, cid3 := mustCommit(t, b, h1, backupfmt.Commit{
			Place:            backupfmt.Place{History: 1, Seq: 3},
			PreviousCommitID: opt.Some(cid2),
			BootSeq:          1,
			CutTime:          300,
			Restorable:       markC3,
			Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 3}, {ShardID: globalShard, LSN: 4}},
			WAL: []backupfmt.CommitWAL{
				mustInlineWAL(t, metaShard, walFrame(3, 260, "m3")),
				mustInlineWAL(t, globalShard, walFrame(4, 290, "g4")),
			},
			Bases: backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1, g2}}},
		})
		// Commit 4 has prevCut 300 >= 250 and all frames present; product may
		// still conservatively mark Restorable=false.
		_, cid4 := mustCommit(t, b, h1, backupfmt.Commit{
			Place:            backupfmt.Place{History: 1, Seq: 4},
			PreviousCommitID: opt.Some(cid3),
			BootSeq:          1,
			CutTime:          350,
			Restorable:       markC4,
			Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 4}, {ShardID: globalShard, LSN: 5}},
			WAL: []backupfmt.CommitWAL{
				mustInlineWAL(t, metaShard, walFrame(4, 320, "m4")),
				mustInlineWAL(t, globalShard, walFrame(5, 330, "g5")),
			},
			Bases: backupfmt.BasesAt{Seq: 3},
		})
		mustCommit(t, b, h1, backupfmt.Commit{
			Place:            backupfmt.Place{History: 1, Seq: 5},
			PreviousCommitID: opt.Some(cid4),
			BootSeq:          1,
			CutTime:          400,
			Restorable:       true,
			Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 4}, {ShardID: globalShard, LSN: 5}},
			Bases:            backupfmt.BasesAt{Seq: 3},
		})
		return b.Objects()
	}

	d := mustReadClean(t, build(false, false, false))
	open := d.OpenCommits()
	if open[3].MarkedRestorable || !open[3].ComputedRestorable {
		t.Fatalf("commit 4 expected Marked=false Computed=true, got Marked=%t Computed=%t", open[3].MarkedRestorable, open[3].ComputedRestorable)
	}
	rng, ok := d.Restorable().Get()
	if !ok || rng.First != 100 || rng.Last != 400 {
		t.Fatalf("Restorable = %+v, want [100, 400]", rng)
	}
	if want := []archive.TimeGap{{After: 100, Through: 300}}; !slices.Equal(rng.Gaps, want) {
		t.Fatalf("Gaps = %+v, want %+v", rng.Gaps, want)
	}
	if _, isNR := d.At(150).(archive.NotRestorable); !isNR {
		t.Fatalf("At(150) = %#v, want NotRestorable", d.At(150))
	}
	if s := mustSnapshot(t, d.At(350)); s.Commit.Commit.Place.Seq != 4 {
		t.Fatalf("At(350) seq = %d, want 4", s.Commit.Commit.Place.Seq)
	}

	// False Restorable=true on gap commit 2 must be reported.
	_, findings := archive.Read(build(true, false, true))
	assertHasFinding(t, findings, archive.FindingFalseRestorable)

	// False Restorable=true on commit 3 whose new base cut (250) > prevCut (200).
	_, findings = archive.Read(build(false, true, true))
	assertHasFinding(t, findings, archive.FindingFalseRestorable)

	// Destination with no restorable commits returns None and NoRestorable.
	bNone := archivetest.New(mustDBID(t, 2))
	h := mustStart(t, bNone, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
	mustCommit(t, bNone, h, backupfmt.Commit{
		Place:      backupfmt.Place{History: 1, Seq: 1},
		BootSeq:    1,
		CutTime:    100,
		Restorable: false,
		Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
		Bases:      backupfmt.NoBases{},
	})
	dNone := mustReadClean(t, bNone.Objects())
	if dNone.Restorable().IsSome() {
		t.Fatalf("expected no restorable range, got %+v", dNone.Restorable())
	}
	if _, ok := dNone.Latest().(archive.NoRestorable); !ok {
		t.Fatalf("Latest() = %#v, want NoRestorable", dNone.Latest())
	}
}

func TestTakeoverTimeClampingAndSeparateHistories(t *testing.T) {
	b := archivetest.New(mustDBID(t, 1))
	h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
	m1 := mustBase(t, b, h1, 1, metaShard, 1, 100, backupfmt.Place{History: 1, Seq: 1}, "m1")
	_, h1c1 := mustCommit(t, b, h1, backupfmt.Commit{
		Place:      backupfmt.Place{History: 1, Seq: 1},
		BootSeq:    1,
		CutTime:    100,
		Restorable: true,
		Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
		Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
	})
	_, h1c2 := mustCommit(t, b, h1, backupfmt.Commit{
		Place:            backupfmt.Place{History: 1, Seq: 2},
		PreviousCommitID: opt.Some(h1c1),
		BootSeq:          1,
		CutTime:          200,
		Restorable:       true,
		Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 3}},
		WAL: []backupfmt.CommitWAL{
			mustInlineWAL(t, metaShard, walFrame(2, 150, "h1-lsn2-150"), walFrame(3, 200, "h1-lsn3-200")),
		},
		Bases: backupfmt.BasesAt{Seq: 1},
	})
	// Parent commit 3 exists past the takeover cut and must stay unused.
	h1c3Key, _ := mustCommit(t, b, h1, backupfmt.Commit{
		Place:            backupfmt.Place{History: 1, Seq: 3},
		PreviousCommitID: opt.Some(h1c2),
		BootSeq:          1,
		CutTime:          300,
		Restorable:       true,
		Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 4}},
		WAL:              []backupfmt.CommitWAL{mustInlineWAL(t, metaShard, walFrame(4, 280, "h1-truncated"))},
		Bases:            backupfmt.BasesAt{Seq: 1},
	})

	// Takeover H2 cuts H1 at seq 2, time 180 (inside h1c2 before LSN 3 at 200).
	h2 := mustStart(t, b, 2, 2, 2, opt.Some(backupfmt.Cut{
		History:  h1,
		Seq:      2,
		CommitID: h1c2,
		ToTime:   180,
	}), opt.None[backupfmt.Floor](), 220)
	// Reuse a blob from H1's base to verify borrowed blobs stay marked used.
	borrowedFile, err := b.PutBaseFile(h1, 1, metaShard, archivetest.FileSpec{Path: "shared.sst", Data: []byte("shared-blob")})
	if err != nil {
		t.Fatal(err)
	}
	m2, err := b.PutBaseWithFiles(h2, 1, metaShard, 2, 180, backupfmt.Place{History: 2, Seq: 1}, []backupfmt.BaseFile{borrowedFile}, 220)
	if err != nil {
		t.Fatal(err)
	}
	// H2 writes its own LSN 3 at 220 with different bytes than H1's LSN 3.
	_, h2c1 := mustCommit(t, b, h2, backupfmt.Commit{
		Place:      backupfmt.Place{History: 2, Seq: 1},
		BootSeq:    1,
		CutTime:    250,
		Restorable: true,
		Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 3}},
		WAL:        []backupfmt.CommitWAL{mustInlineWAL(t, metaShard, walFrame(3, 220, "h2-lsn3-220"))},
		Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m2}}},
	})
	mustCommit(t, b, h2, backupfmt.Commit{
		Place:            backupfmt.Place{History: 2, Seq: 2},
		PreviousCommitID: opt.Some(h2c1),
		BootSeq:          1,
		CutTime:          350,
		Restorable:       true,
		Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 4}},
		WAL:              []backupfmt.CommitWAL{mustInlineWAL(t, metaShard, walFrame(4, 300, "h2-lsn4-300"))},
		Bases:            backupfmt.BasesAt{Seq: 1},
	})

	d := mustReadClean(t, b.Objects())
	unused := d.Unused()
	if !slices.Equal(unused, []string{h1c3Key.String()}) {
		t.Fatalf("Unused = %v, want [%s]", unused, h1c3Key.String())
	}

	// Before the cut (150).
	sBefore := mustSnapshot(t, d.At(150))
	if sBefore.EffectiveTime != 150 || sBefore.Commit.History != h1 || sBefore.Commit.Commit.Place.Seq != 2 {
		t.Fatalf("At(150) = %v eff=%d, want h1/2 eff=150", sBefore.Commit.Commit.Place, sBefore.EffectiveTime)
	}
	if m := shardByID(t, sBefore, metaShard); len(m.WAL) != 1 || string(m.WAL[0].Entry) != "h1-lsn2-150" {
		t.Fatalf("At(150) WAL = %v, want only h1-lsn2-150", m.WAL)
	}

	// Between cut (180) and first post-takeover commit (250): must clamp to 180.
	sMid := mustSnapshot(t, d.At(200))
	if sMid.EffectiveTime != 180 || sMid.Commit.History != h1 || sMid.Commit.Commit.Place.Seq != 2 {
		t.Fatalf("At(200) = %v eff=%d, want h1/2 eff=180", sMid.Commit.Commit.Place, sMid.EffectiveTime)
	}
	if m := shardByID(t, sMid, metaShard); len(m.WAL) != 1 || string(m.WAL[0].Entry) != "h1-lsn2-150" {
		t.Fatalf("At(200) WAL = %v, want only h1-lsn2-150 (must exclude h1-lsn3-200)", m.WAL)
	}

	// At and after the first post-takeover commit (250, 300).
	sAt := mustSnapshot(t, d.At(250))
	if sAt.EffectiveTime != 250 || sAt.Commit.History != h2 || sAt.Commit.Commit.Place.Seq != 1 {
		t.Fatalf("At(250) = %v eff=%d, want h2/1 eff=250", sAt.Commit.Commit.Place, sAt.EffectiveTime)
	}
	if m := shardByID(t, sAt, metaShard); len(m.WAL) != 1 || string(m.WAL[0].Entry) != "h2-lsn3-220" {
		t.Fatalf("At(250) WAL = %v, want h2-lsn3-220", m.WAL)
	}
	sAfter := mustSnapshot(t, d.At(300))
	if m := shardByID(t, sAfter, metaShard); len(m.WAL) != 2 || string(m.WAL[1].Entry) != "h2-lsn4-300" {
		t.Fatalf("At(300) WAL = %v, want 2 frames ending in h2-lsn4-300", m.WAL)
	}

	// Gap in the parent's cut commit extends through 249 (just before H2/1 at 250).
	bGap := archivetest.New(mustDBID(t, 2))
	gh1 := mustStart(t, bGap, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
	gm1 := mustBase(t, bGap, gh1, 1, metaShard, 1, 100, backupfmt.Place{History: 1, Seq: 1}, "m1")
	_, gc1 := mustCommit(t, bGap, gh1, backupfmt.Commit{
		Place:      backupfmt.Place{History: 1, Seq: 1},
		BootSeq:    1,
		CutTime:    100,
		Restorable: true,
		Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
		Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{gm1}}},
	})
	_, gc2 := mustCommit(t, bGap, gh1, backupfmt.Commit{
		Place:            backupfmt.Place{History: 1, Seq: 2},
		PreviousCommitID: opt.Some(gc1),
		BootSeq:          1,
		CutTime:          200,
		Restorable:       false,
		Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 3}},
		WAL:              []backupfmt.CommitWAL{mustInlineWAL(t, metaShard, walFrame(3, 190, "gap"))},
		Bases:            backupfmt.BasesAt{Seq: 1},
	})
	gh2 := mustStart(t, bGap, 2, 2, 2, opt.Some(backupfmt.Cut{History: gh1, Seq: 2, CommitID: gc2, ToTime: 180}), opt.None[backupfmt.Floor](), 220)
	gm2 := mustBase(t, bGap, gh2, 1, metaShard, 3, 250, backupfmt.Place{History: 2, Seq: 1}, "m2")
	mustCommit(t, bGap, gh2, backupfmt.Commit{
		Place:      backupfmt.Place{History: 2, Seq: 1},
		BootSeq:    1,
		CutTime:    250,
		Restorable: true,
		Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 3}},
		Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{gm2}}},
	})
	dGap := mustReadClean(t, bGap.Objects())
	rng, ok := dGap.Restorable().Get()
	if !ok || !slices.Equal(rng.Gaps, []archive.TimeGap{{After: 100, Through: 249}}) {
		t.Fatalf("takeover gap = %+v, want [{After:100 Through:249}]", rng)
	}
	if _, isNR := dGap.At(200).(archive.NotRestorable); !isNR {
		t.Fatalf("At(200) = %#v, want NotRestorable", dGap.At(200))
	}
}

func TestSecondTakeoverClosedCutAndLostDraft(t *testing.T) {
	t.Run("second_takeover_before_first", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 1))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		m1 := mustBase(t, b, h1, 1, metaShard, 1, 100, backupfmt.Place{History: 1, Seq: 1}, "m1")
		_, h1c1 := mustCommit(t, b, h1, backupfmt.Commit{
			Place:      backupfmt.Place{History: 1, Seq: 1},
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
		})
		h1c2Key, h1c2 := mustCommit(t, b, h1, backupfmt.Commit{
			Place:            backupfmt.Place{History: 1, Seq: 2},
			PreviousCommitID: opt.Some(h1c1),
			BootSeq:          1,
			CutTime:          200,
			Restorable:       true,
			Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:            backupfmt.BasesAt{Seq: 1},
		})
		h1c3Key, h1c3 := mustCommit(t, b, h1, backupfmt.Commit{
			Place:            backupfmt.Place{History: 1, Seq: 3},
			PreviousCommitID: opt.Some(h1c2),
			BootSeq:          1,
			CutTime:          300,
			Restorable:       true,
			Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:            backupfmt.BasesAt{Seq: 1},
		})

		// First takeover H2 cuts H1 at seq 3 (time 280).
		h2 := mustStart(t, b, 2, 2, 2, opt.Some(backupfmt.Cut{History: h1, Seq: 3, CommitID: h1c3, ToTime: 280}), opt.None[backupfmt.Floor](), 310)
		m2 := mustBase(t, b, h2, 1, metaShard, 1, 280, backupfmt.Place{History: 2, Seq: 1}, "m2")
		h2c1Key, _ := mustCommit(t, b, h2, backupfmt.Commit{
			Place:      backupfmt.Place{History: 2, Seq: 1},
			BootSeq:    1,
			CutTime:    350,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m2}}},
		})

		// Second takeover H3 cuts H1 at seq 1 (time 100), before H2's cut.
		h3 := mustStart(t, b, 3, 3, 3, opt.Some(backupfmt.Cut{History: h1, Seq: 1, CommitID: h1c1, ToTime: 100}), opt.None[backupfmt.Floor](), 360)
		m3 := mustBase(t, b, h3, 1, metaShard, 1, 100, backupfmt.Place{History: 3, Seq: 1}, "m3")
		_, h3c1 := mustCommit(t, b, h3, backupfmt.Commit{
			Place:      backupfmt.Place{History: 3, Seq: 1},
			BootSeq:    1,
			CutTime:    150,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m3}}},
		})
		mustCommit(t, b, h3, backupfmt.Commit{
			Place:            backupfmt.Place{History: 3, Seq: 2},
			PreviousCommitID: opt.Some(h3c1),
			BootSeq:          1,
			CutTime:          220,
			Restorable:       true,
			Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:            backupfmt.BasesAt{Seq: 1},
		})

		d := mustReadClean(t, b.Objects())
		hists := d.Histories()
		if len(hists) != 3 || !hists[0].InLineage || hists[1].InLineage || !hists[2].InLineage {
			t.Fatalf("unexpected histories lineage flags: %+v", hists)
		}
		if s := mustSnapshot(t, d.At(120)); s.Commit.History != h1 || s.EffectiveTime != 100 {
			t.Fatalf("At(120) = %v eff=%d, want h1 eff=100", s.Commit.History, s.EffectiveTime)
		}
		if s := mustSnapshot(t, d.At(200)); s.Commit.History != h3 || s.Commit.Commit.Place.Seq != 2 {
			t.Fatalf("At(200) = %v/%d, want h3/2", s.Commit.History, s.Commit.Commit.Place.Seq)
		}
		unused := d.Unused()
		for _, want := range []string{h1c2Key.String(), h1c3Key.String(), h2c1Key.String(), m2.Manifest.String()} {
			if !slices.Contains(unused, want) {
				t.Errorf("Unused missing %q; got %v", want, unused)
			}
		}
	})

	t.Run("takeover_whose_cut_is_closed", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 2))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		m1 := mustBase(t, b, h1, 1, metaShard, 1, 100, backupfmt.Place{History: 1, Seq: 1}, "m1")
		c1Key, h1c1 := mustCommit(t, b, h1, backupfmt.Commit{
			Place:      backupfmt.Place{History: 1, Seq: 1},
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
		})
		mustClose(t, b, 2, 1, h1, backupfmt.Floor{
			Closed:     backupfmt.Place{History: 1, Seq: 1},
			Oldest:     backupfmt.Place{History: 1, Seq: 1},
			OldestTime: 100,
		}, 150)
		h2 := mustStart(t, b, 3, 2, 2,
			opt.Some(backupfmt.Cut{History: h1, Seq: 1, CommitID: h1c1, ToTime: 100}),
			opt.Some(backupfmt.Floor{Closed: backupfmt.Place{History: 3, Seq: 1}, Oldest: backupfmt.Place{History: 3, Seq: 1}, OldestTime: 400}),
			400,
		)
		m2 := mustBase(t, b, h2, 1, metaShard, 1, 400, backupfmt.Place{History: 3, Seq: 1}, "m2")
		mustCommit(t, b, h2, backupfmt.Commit{
			Place:      backupfmt.Place{History: 3, Seq: 1},
			BootSeq:    1,
			CutTime:    400,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m2}}},
		})
		objs := b.Objects()
		// Closed parent cut object is corrupted; reader must not inspect it.
		objs[c1Key.String()][0] ^= 0xff

		d := mustReadClean(t, objs)
		if !slices.Contains(d.Unused(), c1Key.String()) {
			t.Fatalf("closed parent cut %q not in Unused: %v", c1Key.String(), d.Unused())
		}
		if out, ok := d.At(100).(archive.OutsideRetention); !ok || out.Reason != archive.OutsideBeforeOldest {
			t.Fatalf("At(100) = %#v, want OutsideBeforeOldest", d.At(100))
		}
		if s := mustSnapshot(t, d.At(400)); s.Commit.History != h2 {
			t.Fatalf("At(400) history = %v, want h2", s.Commit.History)
		}
	})

	t.Run("takeover_without_cut_and_floor_at_first", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 6))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		m1 := mustBase(t, b, h1, 1, metaShard, 1, 100, backupfmt.Place{History: 1, Seq: 1}, "m1")
		mustCommit(t, b, h1, backupfmt.Commit{
			Place:      backupfmt.Place{History: 1, Seq: 1},
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
		})
		h2 := mustStart(t, b, 2, 2, 2,
			opt.None[backupfmt.Cut](),
			opt.Some(backupfmt.Floor{
				Closed:     backupfmt.Place{History: 2, Seq: 1},
				Oldest:     backupfmt.Place{History: 2, Seq: 1},
				OldestTime: 300,
			}),
			300,
		)
		m2 := mustBase(t, b, h2, 1, metaShard, 1, 300, backupfmt.Place{History: 2, Seq: 1}, "m2")
		mustCommit(t, b, h2, backupfmt.Commit{
			Place:      backupfmt.Place{History: 2, Seq: 1},
			BootSeq:    1,
			CutTime:    310,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m2}}},
		})
		d := mustReadClean(t, b.Objects())
		assertRestorableMatchesAt(t, d, 290, 320)
		if out, ok := d.At(299).(archive.OutsideRetention); !ok || out.Reason != archive.OutsideBeforeOldest {
			t.Fatalf("At(299) = %#v, want OutsideBeforeOldest", d.At(299))
		}
		if s := mustSnapshot(t, d.At(300)); s.Commit.History != h2 {
			t.Fatalf("At(300) history = %v, want h2", s.Commit.History)
		}
	})

	t.Run("takeover_without_cut_rejected_without_exact_floor", func(t *testing.T) {
		cases := []struct {
			name  string
			floor opt.Val[backupfmt.Floor]
		}{
			{
				name:  "missing_floor",
				floor: opt.None[backupfmt.Floor](),
			},
			{
				name: "oldest_past_first",
				floor: opt.Some(backupfmt.Floor{
					Closed:     backupfmt.Place{History: 2, Seq: 1},
					Oldest:     backupfmt.Place{History: 2, Seq: 2},
					OldestTime: 300,
				}),
			},
			{
				name: "closed_before_new_history",
				floor: opt.Some(backupfmt.Floor{
					Closed:     backupfmt.Place{History: 1, Seq: 1},
					Oldest:     backupfmt.Place{History: 2, Seq: 1},
					OldestTime: 300,
				}),
			},
		}
		for i, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				b := archivetest.New(mustDBID(t, byte(10+i)))
				mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
				if _, err := b.StartHistory(2, 2, mustHistID(t, 2), opt.None[backupfmt.Cut](), tc.floor, 300); err == nil {
					t.Fatalf("expected error encoding cutless takeover %s", tc.name)
				}
			})
		}
	})

	t.Run("lost_draft_next_to_winner", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 3))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		m1 := mustBase(t, b, h1, 1, metaShard, 1, 100, backupfmt.Place{History: 1, Seq: 1}, "m1")
		_, h1c1 := mustCommit(t, b, h1, backupfmt.Commit{
			Place:      backupfmt.Place{History: 1, Seq: 1},
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
		})
		h2 := mustStart(t, b, 2, 2, 2, opt.Some(backupfmt.Cut{History: h1, Seq: 1, CommitID: h1c1, ToTime: 100}), opt.None[backupfmt.Floor](), 200)
		m2 := mustBase(t, b, h2, 1, metaShard, 1, 200, backupfmt.Place{History: 2, Seq: 1}, "m2")
		mustCommit(t, b, h2, backupfmt.Commit{
			Place:      backupfmt.Place{History: 2, Seq: 1},
			BootSeq:    1,
			CutTime:    200,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m2}}},
		})

		// Losing draft shares log index 2 with a different history ID.
		loser := backupfmt.HistoryRef{Index: 2, ID: mustHistID(t, 0x99)}
		loserBase := mustBase(t, b, loser, 1, metaShard, 1, 200, backupfmt.Place{History: 2, Seq: 1}, "loser")
		loserWAL, loserWALKey := mustWALObj(t, b, loser, 1, 1, metaShard, walFrame(2, 200, "loser-wal"))
		loserCommitKey, _ := mustCommit(t, b, loser, backupfmt.Commit{
			Place:      backupfmt.Place{History: 2, Seq: 1},
			BootSeq:    1,
			CutTime:    200,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 2}},
			WAL:        []backupfmt.CommitWAL{loserWAL},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{loserBase}}},
		})

		d := mustReadClean(t, b.Objects())
		unused := d.Unused()
		for _, want := range []string{loserCommitKey.String(), loserWALKey.String(), loserBase.Manifest.String()} {
			if !slices.Contains(unused, want) {
				t.Errorf("Unused missing lost draft object %q; got %v", want, unused)
			}
		}

		// A winner commit pointing into a lost draft WAL object is rejected.
		bBadWAL := archivetest.New(mustDBID(t, 4))
		bh1 := mustStart(t, bBadWAL, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		bm1 := mustBase(t, bBadWAL, bh1, 1, metaShard, 1, 100, backupfmt.Place{History: 1, Seq: 1}, "m1")
		bLoser := backupfmt.HistoryRef{Index: 1, ID: mustHistID(t, 0x88)}
		badWAL, _ := mustWALObj(t, bBadWAL, bLoser, 1, 1, metaShard, walFrame(2, 100, "bad"))
		mustCommit(t, bBadWAL, bh1, backupfmt.Commit{
			Place:      backupfmt.Place{History: 1, Seq: 1},
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 2}},
			WAL:        []backupfmt.CommitWAL{badWAL},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{bm1}}},
		})
		_, findings := archive.Read(bBadWAL.Objects())
		assertHasFinding(t, findings, archive.FindingInvalidWAL)

		// A winner manifest pointing into a lost draft base file is rejected.
		bBadFile := archivetest.New(mustDBID(t, 5))
		fh1 := mustStart(t, bBadFile, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		fLoser := backupfmt.HistoryRef{Index: 1, ID: mustHistID(t, 0x77)}
		loserFile, err := bBadFile.PutBaseFile(fLoser, 1, metaShard, archivetest.FileSpec{Path: "state.sst", Data: []byte("bad")})
		if err != nil {
			t.Fatal(err)
		}
		fm1, err := bBadFile.PutBaseWithFiles(fh1, 1, metaShard, 1, 100, backupfmt.Place{History: 1, Seq: 1}, []backupfmt.BaseFile{loserFile}, 100)
		if err != nil {
			t.Fatal(err)
		}
		mustCommit(t, bBadFile, fh1, backupfmt.Commit{
			Place:      backupfmt.Place{History: 1, Seq: 1},
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{fm1}}},
		})
		_, findings = archive.Read(bBadFile.Objects())
		assertHasFinding(t, findings, archive.FindingBaseFile)
	})
}

type fixtureKeys struct {
	dbID      ids.DatabaseID
	h1        backupfmt.HistoryRef
	h2        backupfmt.HistoryRef
	c1Key     string
	c2Key     string
	walKey    string
	manifest  string
	fileKey   string
	baseFile  backupfmt.BaseFile
	shardBase backupfmt.ShardBase
	objs      map[string][]byte
}

func makeIntegrityFixture(t *testing.T) fixtureKeys {
	t.Helper()
	dbID := mustDBID(t, 42)
	b := archivetest.New(dbID)
	h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
	bf, err := b.PutBaseFile(h1, 1, metaShard, archivetest.FileSpec{Path: "state.sst", Data: []byte("clean-file-bytes")})
	if err != nil {
		t.Fatal(err)
	}
	sb, err := b.PutBaseWithFiles(h1, 1, metaShard, 1, 100, backupfmt.Place{History: 1, Seq: 1}, []backupfmt.BaseFile{bf}, 100)
	if err != nil {
		t.Fatal(err)
	}
	c1Key, cid1 := mustCommit(t, b, h1, backupfmt.Commit{
		Place:      backupfmt.Place{History: 1, Seq: 1},
		BootSeq:    1,
		CutTime:    100,
		Restorable: true,
		Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
		Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{sb}}},
	})
	w2, wKey := mustWALObj(t, b, h1, 2, 1, metaShard, walFrame(2, 150, "wal-payload-2"))
	c2Key, cid2 := mustCommit(t, b, h1, backupfmt.Commit{
		Place:            backupfmt.Place{History: 1, Seq: 2},
		PreviousCommitID: opt.Some(cid1),
		BootSeq:          1,
		CutTime:          200,
		Restorable:       true,
		Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 2}},
		WAL:              []backupfmt.CommitWAL{w2},
		Bases:            backupfmt.BasesAt{Seq: 1},
	})
	h2 := mustStart(t, b, 2, 2, 2, opt.Some(backupfmt.Cut{History: h1, Seq: 2, CommitID: cid2, ToTime: 180}), opt.None[backupfmt.Floor](), 250)
	m2 := mustBase(t, b, h2, 1, metaShard, 2, 180, backupfmt.Place{History: 2, Seq: 1}, "m2")
	mustCommit(t, b, h2, backupfmt.Commit{
		Place:      backupfmt.Place{History: 2, Seq: 1},
		BootSeq:    1,
		CutTime:    250,
		Restorable: true,
		Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 2}},
		Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m2}}},
	})
	fileObj, ok := bf.Object.Get()
	if !ok {
		t.Fatal("base file missing object key")
	}
	return fixtureKeys{
		dbID:      dbID,
		h1:        h1,
		h2:        h2,
		c1Key:     c1Key.String(),
		c2Key:     c2Key.String(),
		walKey:    wKey.String(),
		manifest:  sb.Manifest.String(),
		fileKey:   fileObj.String(),
		baseFile:  bf,
		shardBase: sb,
		objs:      b.Objects(),
	}
}

func cloneObjs(src map[string][]byte) map[string][]byte {
	dst := make(map[string][]byte, len(src))
	for k, v := range src {
		dst[k] = bytes.Clone(v)
	}
	return dst
}

func rewrap(t *testing.T, dbID ids.DatabaseID, payload []byte) []byte {
	t.Helper()
	env, err := backupfmt.EncodeEnvelope(dbID, payload)
	if err != nil {
		t.Fatal(err)
	}
	return env
}

func TestCorruptedBytesAndHashes(t *testing.T) {
	fx := makeIntegrityFixture(t)
	mustReadClean(t, fx.objs)

	t.Run("commit_raw_byte", func(t *testing.T) {
		objs := cloneObjs(fx.objs)
		objs[fx.c1Key][len(objs[fx.c1Key])-6] ^= 0x01
		_, findings := archive.Read(objs)
		assertHasFinding(t, findings, archive.FindingEnvelope)
	})

	t.Run("commit_chain_reenveloped", func(t *testing.T) {
		objs := cloneObjs(fx.objs)
		_, payload, err := backupfmt.DecodeEnvelope(objs[fx.c1Key])
		if err != nil {
			t.Fatal(err)
		}
		c, _, err := backupfmt.DecodeCommit(payload)
		if err != nil {
			t.Fatal(err)
		}
		c.CutTime = 101
		mod, err := backupfmt.EncodeCommit(c)
		if err != nil {
			t.Fatal(err)
		}
		objs[fx.c1Key] = rewrap(t, fx.dbID, mod)
		_, findings := archive.Read(objs)
		assertHasFinding(t, findings, archive.FindingCommitIDChain)
	})

	t.Run("cut_commit_id_reenveloped", func(t *testing.T) {
		objs := cloneObjs(fx.objs)
		_, payload, err := backupfmt.DecodeEnvelope(objs[fx.c2Key])
		if err != nil {
			t.Fatal(err)
		}
		c, _, err := backupfmt.DecodeCommit(payload)
		if err != nil {
			t.Fatal(err)
		}
		c.CutTime = 201
		mod, err := backupfmt.EncodeCommit(c)
		if err != nil {
			t.Fatal(err)
		}
		objs[fx.c2Key] = rewrap(t, fx.dbID, mod)
		_, findings := archive.Read(objs)
		assertHasFinding(t, findings, archive.FindingCutMismatch)
	})

	t.Run("wal_raw_byte", func(t *testing.T) {
		objs := cloneObjs(fx.objs)
		objs[fx.walKey][len(objs[fx.walKey])-6] ^= 0x01
		_, findings := archive.Read(objs)
		assertHasFinding(t, findings, archive.FindingEnvelope)
	})

	t.Run("wal_name_hash_reenveloped", func(t *testing.T) {
		objs := cloneObjs(fx.objs)
		mod, err := archivetest.EncodeWALFrames([]archivetest.WALFrameSpec{walFrame(2, 150, "wal-payload-X")})
		if err != nil {
			t.Fatal(err)
		}
		objs[fx.walKey] = rewrap(t, fx.dbID, mod)
		_, findings := archive.Read(objs)
		assertHasFinding(t, findings, archive.FindingHashMismatch)
	})

	t.Run("wal_frame_crc_mismatch", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 43))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		m1 := mustBase(t, b, h1, 1, metaShard, 1, 100, backupfmt.Place{History: 1, Seq: 1}, "m1")
		raw, err := archivetest.EncodeWALFrames([]archivetest.WALFrameSpec{walFrame(2, 100, "abc")})
		if err != nil {
			t.Fatal(err)
		}
		// Flip the frame CRC trailer byte so envelope and object hash match.
		raw[len(raw)-1] ^= 0x01
		sum := sha256.Sum256(raw)
		wKey, err := backupfmt.WALKey(mustBuilderDest(t, b), h1, 1, 1, 1, sum)
		if err != nil {
			t.Fatal(err)
		}
		if err := b.PutEnvelope(wKey.String(), raw); err != nil {
			t.Fatal(err)
		}
		mustCommit(t, b, h1, backupfmt.Commit{
			Place:      backupfmt.Place{History: 1, Seq: 1},
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 2}},
			WAL: []backupfmt.CommitWAL{{
				ShardID:  metaShard,
				FirstLSN: 2,
				LastLSN:  2,
				Payload:  backupfmt.ObjectWAL{Key: wKey},
			}},
			Bases: backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
		})
		_, findings := archive.Read(b.Objects())
		assertHasFinding(t, findings, archive.FindingInvalidWAL)
	})

	t.Run("manifest_raw_byte", func(t *testing.T) {
		objs := cloneObjs(fx.objs)
		objs[fx.manifest][len(objs[fx.manifest])-6] ^= 0x01
		_, findings := archive.Read(objs)
		assertHasFinding(t, findings, archive.FindingEnvelope)
	})

	t.Run("manifest_name_hash_reenveloped", func(t *testing.T) {
		objs := cloneObjs(fx.objs)
		_, payload, err := backupfmt.DecodeEnvelope(objs[fx.manifest])
		if err != nil {
			t.Fatal(err)
		}
		m, err := backupfmt.DecodeBaseManifest(payload)
		if err != nil {
			t.Fatal(err)
		}
		m.CheckpointLSN = 99
		mod, err := backupfmt.EncodeBaseManifest(m)
		if err != nil {
			t.Fatal(err)
		}
		objs[fx.manifest] = rewrap(t, fx.dbID, mod)
		_, findings := archive.Read(objs)
		assertHasFinding(t, findings, archive.FindingHashMismatch)
	})

	t.Run("manifest_metadata_mismatch", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 44))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		sb := mustBase(t, b, h1, 1, metaShard, 1, 100, backupfmt.Place{History: 1, Seq: 1}, "m1")
		sb.CheckpointLSN = 2
		mustCommit(t, b, h1, backupfmt.Commit{
			Place:      backupfmt.Place{History: 1, Seq: 1},
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 2}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{sb}}},
		})
		_, findings := archive.Read(b.Objects())
		assertHasFinding(t, findings, archive.FindingInvalidManifest)
	})

	t.Run("file_raw_byte", func(t *testing.T) {
		objs := cloneObjs(fx.objs)
		objs[fx.fileKey][len(objs[fx.fileKey])-6] ^= 0x01
		_, findings := archive.Read(objs)
		assertHasFinding(t, findings, archive.FindingEnvelope)
	})

	// Isolate each individual base-file integrity check for mutation kills.
	buildCustomFile := func(t *testing.T, modBF func(*backupfmt.BaseFile), data []byte) map[string][]byte {
		t.Helper()
		b := archivetest.New(mustDBID(t, 45))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		sum := sha256.Sum256(data)
		fKey, err := backupfmt.FileKey(mustBuilderDest(t, b), h1, 1, metaShard, 1, sum)
		if err != nil {
			t.Fatal(err)
		}
		if err := b.PutEnvelope(fKey.String(), data); err != nil {
			t.Fatal(err)
		}
		bf := backupfmt.BaseFile{
			Path:   "state.sst",
			SHA256: sum,
			Size:   uint64(len(data)),
			CRC32C: crc32.Checksum(data, crcTable),
			Object: opt.Some(fKey),
		}
		if modBF != nil {
			modBF(&bf)
		}
		sb, err := b.PutBaseWithFiles(h1, 1, metaShard, 1, 100, backupfmt.Place{History: 1, Seq: 1}, []backupfmt.BaseFile{bf}, 100)
		if err != nil {
			t.Fatal(err)
		}
		mustCommit(t, b, h1, backupfmt.Commit{
			Place:      backupfmt.Place{History: 1, Seq: 1},
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{sb}}},
		})
		return b.Objects()
	}

	t.Run("file_name_hash_only", func(t *testing.T) {
		data := []byte("file-payload")
		objs := buildCustomFile(t, nil, data)
		// Replace the enveloped bytes while keeping the object key and manifest
		// matching data, so only the object-name hash check and manifest hash
		// checks see the tampered content.
		tampered := []byte("other-paylod")
		var targetKey string
		for k := range objs {
			if fo, ok := parseFileKey(t, k); ok && fo.Shard == metaShard && bytes.Contains(objs[k], data) {
				targetKey = k
				break
			}
		}
		if targetKey == "" {
			t.Fatal("base file object not found")
		}
		objs[targetKey] = rewrap(t, mustDBID(t, 45), tampered)
		_, findings := archive.Read(objs)
		assertHasFindingMessage(t, findings, archive.FindingHashMismatch, "object name hash")
	})

	t.Run("file_manifest_sha256_only", func(t *testing.T) {
		// Flip a byte beyond the 16-byte object-name prefix so backupfmt
		// accepts the manifest and only archive's full SHA-256 check fails.
		objs := buildCustomFile(t, func(bf *backupfmt.BaseFile) { bf.SHA256[16] ^= 0x01 }, []byte("file-payload"))
		_, findings := archive.Read(objs)
		assertHasFindingMessage(t, findings, archive.FindingHashMismatch, "SHA-256")
	})

	t.Run("file_manifest_crc32c_only", func(t *testing.T) {
		objs := buildCustomFile(t, func(bf *backupfmt.BaseFile) { bf.CRC32C ^= 0x01 }, []byte("file-payload"))
		_, findings := archive.Read(objs)
		assertHasFinding(t, findings, archive.FindingHashMismatch)
	})

	t.Run("file_manifest_size_only", func(t *testing.T) {
		objs := buildCustomFile(t, func(bf *backupfmt.BaseFile) { bf.Size++ }, []byte("file-payload"))
		_, findings := archive.Read(objs)
		assertHasFinding(t, findings, archive.FindingBaseFile)
	})
}

func TestLogAndWALEdgeCases(t *testing.T) {
	t.Run("empty_destination", func(t *testing.T) {
		d, findings := archive.Read(map[string][]byte{})
		if d.IsSome() {
			t.Fatal("expected None for empty destination")
		}
		assertHasFinding(t, findings, archive.FindingInvalidLog)
	})

	t.Run("log_gap", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 1))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		mustClose(t, b, 3, 1, h1, backupfmt.Floor{
			Closed:     backupfmt.Place{History: 1, Seq: 1},
			Oldest:     backupfmt.Place{History: 1, Seq: 1},
			OldestTime: 100,
		}, 200)
		_, findings := archive.Read(b.Objects())
		assertHasFinding(t, findings, archive.FindingInvalidLog)
	})

	t.Run("floor_regression", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 2))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		mustClose(t, b, 2, 1, h1, backupfmt.Floor{
			Closed:     backupfmt.Place{History: 1, Seq: 2},
			Oldest:     backupfmt.Place{History: 1, Seq: 3},
			OldestTime: 300,
		}, 300)
		mustClose(t, b, 3, 1, h1, backupfmt.Floor{
			Closed:     backupfmt.Place{History: 1, Seq: 1},
			Oldest:     backupfmt.Place{History: 1, Seq: 3},
			OldestTime: 300,
		}, 310)
		_, findings := archive.Read(b.Objects())
		assertHasFinding(t, findings, archive.FindingInvalidLog)
	})

	t.Run("wal_frame_past_commit_cut", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 3))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		m1 := mustBase(t, b, h1, 1, metaShard, 1, 100, backupfmt.Place{History: 1, Seq: 1}, "m1")
		mustCommit(t, b, h1, backupfmt.Commit{
			Place:      backupfmt.Place{History: 1, Seq: 1},
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 2}},
			WAL:        []backupfmt.CommitWAL{mustInlineWAL(t, metaShard, walFrame(2, 101, "too-late"))},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
		})
		_, findings := archive.Read(b.Objects())
		assertHasFinding(t, findings, archive.FindingInvalidWAL)
	})

	t.Run("duplicate_conflicting_lsn", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 4))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		m1 := mustBase(t, b, h1, 1, metaShard, 1, 100, backupfmt.Place{History: 1, Seq: 1}, "m1")
		_, cid1 := mustCommit(t, b, h1, backupfmt.Commit{
			Place:      backupfmt.Place{History: 1, Seq: 1},
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 2}},
			WAL:        []backupfmt.CommitWAL{mustInlineWAL(t, metaShard, walFrame(2, 100, "v1"))},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
		})
		mustCommit(t, b, h1, backupfmt.Commit{
			Place:            backupfmt.Place{History: 1, Seq: 2},
			PreviousCommitID: opt.Some(cid1),
			BootSeq:          1,
			CutTime:          200,
			Restorable:       true,
			Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 2}},
			WAL:              []backupfmt.CommitWAL{mustInlineWAL(t, metaShard, walFrame(2, 100, "v2"))},
			Bases:            backupfmt.BasesAt{Seq: 1},
		})
		_, findings := archive.Read(b.Objects())
		assertHasFinding(t, findings, archive.FindingDuplicateLSN)
	})

	t.Run("commit_time_regression", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 5))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		m1 := mustBase(t, b, h1, 1, metaShard, 1, 100, backupfmt.Place{History: 1, Seq: 1}, "m1")
		_, cid1 := mustCommit(t, b, h1, backupfmt.Commit{
			Place:      backupfmt.Place{History: 1, Seq: 1},
			BootSeq:    1,
			CutTime:    200,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
		})
		mustCommit(t, b, h1, backupfmt.Commit{
			Place:            backupfmt.Place{History: 1, Seq: 2},
			PreviousCommitID: opt.Some(cid1),
			BootSeq:          1,
			CutTime:          150,
			Restorable:       true,
			Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:            backupfmt.BasesAt{Seq: 1},
		})
		_, findings := archive.Read(b.Objects())
		assertHasFinding(t, findings, archive.FindingInvalidCommit)
	})

	t.Run("commit_seq_gap", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 6))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		m1 := mustBase(t, b, h1, 1, metaShard, 1, 100, backupfmt.Place{History: 1, Seq: 1}, "m1")
		_, cid1 := mustCommit(t, b, h1, backupfmt.Commit{
			Place:      backupfmt.Place{History: 1, Seq: 1},
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
		})
		mustCommit(t, b, h1, backupfmt.Commit{
			Place:            backupfmt.Place{History: 1, Seq: 3},
			PreviousCommitID: opt.Some(cid1),
			BootSeq:          1,
			CutTime:          300,
			Restorable:       true,
			Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:            backupfmt.BasesAt{Seq: 1},
		})
		_, findings := archive.Read(b.Objects())
		assertHasFinding(t, findings, archive.FindingMissingObject)
	})

	t.Run("decode_wal_frames_truncated", func(t *testing.T) {
		raw, err := archivetest.EncodeWALFrames([]archivetest.WALFrameSpec{walFrame(1, 10, "hello")})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := archive.DecodeWALFrames(raw[:len(raw)-2]); err == nil {
			t.Fatal("expected error for truncated WAL frame")
		}
		var badLen [4]byte
		binary.LittleEndian.PutUint32(badLen[:], 9999)
		if _, err := archive.DecodeWALFrames(badLen[:]); err == nil {
			t.Fatal("expected error for overflowing metadata length")
		}
	})

	t.Run("mixed_database_id_in_log", func(t *testing.T) {
		b1 := archivetest.New(mustDBID(t, 7))
		h1 := mustStart(t, b1, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		dest1 := mustBuilderDest(t, b1)
		b2 := archivetest.New(mustDBID(t, 8))
		itemID, err := b2.NextItemID()
		if err != nil {
			t.Fatal(err)
		}
		ident, err := ids.NewDatabaseHistory(b2.DBID(), 1, h1.ID)
		if err != nil {
			t.Fatal(err)
		}
		k2, err := b2.PutLogItemFor(dest1, 2, backupfmt.CloseItem{
			Version:   backupfmt.LogItemVersion,
			ID:        itemID,
			WrittenAt: 200,
			Identity:  ident,
			Current:   h1,
			Floor: backupfmt.Floor{
				Closed:     backupfmt.Place{History: 1, Seq: 1},
				Oldest:     backupfmt.Place{History: 1, Seq: 1},
				OldestTime: 100,
			},
			Retention: 3600,
		})
		if err != nil {
			t.Fatal(err)
		}
		objs := b1.Objects()
		objs[k2.String()] = b2.Objects()[k2.String()]
		_, findings := archive.Read(objs)
		assertHasFinding(t, findings, archive.FindingEnvelope)
	})

	t.Run("accessors_return_copies", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 9))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		m1 := mustBase(t, b, h1, 1, metaShard, 1, 100, backupfmt.Place{History: 1, Seq: 1}, "m1")
		_, cid1 := mustCommit(t, b, h1, backupfmt.Commit{
			Place:      backupfmt.Place{History: 1, Seq: 1},
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
		})
		mustCommit(t, b, h1, backupfmt.Commit{
			Place:            backupfmt.Place{History: 1, Seq: 2},
			PreviousCommitID: opt.Some(cid1),
			BootSeq:          1,
			CutTime:          200,
			Restorable:       true,
			Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 2}},
			WAL:              []backupfmt.CommitWAL{mustInlineWAL(t, metaShard, walFrame(2, 150, "x"))},
			Bases:            backupfmt.BasesAt{Seq: 1},
		})
		d := mustReadClean(t, b.Objects())
		open := d.OpenCommits()
		open[0].Commit.Ends[0].LSN = 999
		open[0].Commit.Bases.(backupfmt.NewBases).State.Bases[0].CheckpointLSN = 999
		open[1].Frames[0].Frame.Entry[0] = 'Z'
		open[1].Commit.WAL[0].Payload.(backupfmt.InlineWAL).Frames[0] ^= 0xff

		s1 := mustSnapshot(t, d.At(200))
		s1.Shards[0].Files[0].Data[0] ^= 0xff
		s1.Shards[0].Manifest.Files[0].Path = "mutated.sst"
		s1.Commit.Frames[0].Frame.Entry[0] = 'Q'

		open2 := d.OpenCommits()
		if open2[0].Commit.Ends[0].LSN != 1 {
			t.Fatalf("mutating OpenCommits Ends mutated Destination: got %d", open2[0].Commit.Ends[0].LSN)
		}
		if open2[0].Commit.Bases.(backupfmt.NewBases).State.Bases[0].CheckpointLSN != 1 {
			t.Fatalf("mutating OpenCommits Bases mutated Destination")
		}
		if open2[1].Commit.WAL[0].Payload.(backupfmt.InlineWAL).Frames[0] == open[1].Commit.WAL[0].Payload.(backupfmt.InlineWAL).Frames[0] {
			t.Fatal("mutating OpenCommits InlineWAL mutated Destination")
		}
		if got := string(open2[1].Frames[0].Frame.Entry); got != "x" {
			t.Fatalf("mutating Snapshot.Commit Frames mutated Destination: got %q", got)
		}
		s2 := mustSnapshot(t, d.At(200))
		if s2.Shards[0].Files[0].Data[0] == s1.Shards[0].Files[0].Data[0] {
			t.Fatal("mutating returned Snapshot file bytes mutated Destination cache")
		}
		if s2.Shards[0].Manifest.Files[0].Path != "state.sst" {
			t.Fatalf("mutating returned Snapshot manifest Files mutated Destination cache: got %q", s2.Shards[0].Manifest.Files[0].Path)
		}
		if got := string(s2.Shards[0].WAL[0].Entry); got != "x" {
			t.Fatalf("mutating returned OpenCommits frame entry mutated At(): got %q", got)
		}
		if d.LogLen() != 1 || d.CurrentHistory() != h1 || d.Identity().DatabaseID() != b.DBID() || d.DestinationID() != mustBuilderDest(t, b) {
			t.Fatalf("unexpected identity/logLen/current/destID: %v %v %v %v", d.Identity(), d.LogLen(), d.CurrentHistory(), d.DestinationID())
		}
	})

	t.Run("close_item_first_rejected", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 10))
		h1 := backupfmt.HistoryRef{Index: 1, ID: mustHistID(t, 1)}
		mustClose(t, b, 1, 1, h1, backupfmt.Floor{
			Closed:     backupfmt.Place{History: 1, Seq: 1},
			Oldest:     backupfmt.Place{History: 1, Seq: 1},
			OldestTime: 100,
		}, 100)
		_, findings := archive.Read(b.Objects())
		assertHasFinding(t, findings, archive.FindingInvalidLog)
	})
}

func TestFloorOldestTimeMatchesReaderSearch(t *testing.T) {
	t.Run("commit_after_prev", func(t *testing.T) {
		build := func(oldestTime backupfmt.UnixNanos) map[string][]byte {
			b := archivetest.New(mustDBID(t, 50))
			h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
			p1 := backupfmt.Place{History: 1, Seq: 1}
			p2 := backupfmt.Place{History: 1, Seq: 2}
			m1 := mustBase(t, b, h1, 1, metaShard, 1, 100, p1, "m1")
			_, cid1 := mustCommit(t, b, h1, backupfmt.Commit{
				Place:      p1,
				BootSeq:    1,
				CutTime:    100,
				Restorable: true,
				Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
				Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
			})
			mustCommit(t, b, h1, backupfmt.Commit{
				Place:            p2,
				PreviousCommitID: opt.Some(cid1),
				BootSeq:          1,
				CutTime:          200,
				Restorable:       true,
				Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
				Bases:            backupfmt.BasesAt{Seq: 1},
			})
			mustClose(t, b, 2, 1, h1, backupfmt.Floor{Closed: p1, Oldest: p2, OldestTime: oldestTime}, 200)
			return b.Objects()
		}

		d := mustReadClean(t, build(101))
		if out, ok := d.At(100).(archive.OutsideRetention); !ok || out.Reason != archive.OutsideBeforeOldest {
			t.Fatalf("At(100) = %#v, want OutsideBeforeOldest", d.At(100))
		}
		if s := mustSnapshot(t, d.At(101)); s.Commit.Commit.Place.Seq != 2 {
			t.Fatalf("At(101) seq = %d, want 2", s.Commit.Commit.Place.Seq)
		}

		// Wrong log OldestTime (100 and 200) is a finding, and lookups still
		// use the reader's computed oldest time (101) rather than the log's.
		for _, bad := range []backupfmt.UnixNanos{100, 200} {
			got, findings := archive.Read(build(bad))
			assertHasFinding(t, findings, archive.FindingOldestTimeMismatch)
			dest, ok := got.Get()
			if !ok {
				t.Fatalf("bad=%d: expected Destination with finding", bad)
			}
			if out, isOut := dest.At(100).(archive.OutsideRetention); !isOut || out.Reason != archive.OutsideBeforeOldest {
				t.Fatalf("bad=%d: At(100) = %#v, want OutsideBeforeOldest", bad, dest.At(100))
			}
			if s := mustSnapshot(t, dest.At(101)); s.Commit.Commit.Place.Seq != 2 {
				t.Fatalf("bad=%d: At(101) seq = %d, want 2", bad, s.Commit.Commit.Place.Seq)
			}
		}
	})

	t.Run("oldest_shares_cut_with_prev", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 51))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		p1 := backupfmt.Place{History: 1, Seq: 1}
		p2 := backupfmt.Place{History: 1, Seq: 2}
		p3 := backupfmt.Place{History: 1, Seq: 3}
		m1 := mustBase(t, b, h1, 1, metaShard, 1, 100, p1, "m1")
		_, cid1 := mustCommit(t, b, h1, backupfmt.Commit{
			Place:      p1,
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
		})
		_, cid2 := mustCommit(t, b, h1, backupfmt.Commit{
			Place:            p2,
			PreviousCommitID: opt.Some(cid1),
			BootSeq:          1,
			CutTime:          200,
			Restorable:       true,
			Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:            backupfmt.BasesAt{Seq: 1},
		})
		mustCommit(t, b, h1, backupfmt.Commit{
			Place:            p3,
			PreviousCommitID: opt.Some(cid2),
			BootSeq:          1,
			CutTime:          200,
			Restorable:       true,
			Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:            backupfmt.BasesAt{Seq: 1},
		})
		mustClose(t, b, 2, 1, h1, backupfmt.Floor{Closed: p1, Oldest: p3, OldestTime: 201}, 200)
		_, findings := archive.Read(b.Objects())
		assertHasFinding(t, findings, archive.FindingOldestTimeMismatch)
	})

	t.Run("first_commit_seq1_no_open_parent", func(t *testing.T) {
		build := func(oldestTime backupfmt.UnixNanos) map[string][]byte {
			b := archivetest.New(mustDBID(t, 52))
			h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
			p1 := backupfmt.Place{History: 1, Seq: 1}
			m := mustBase(t, b, h1, 1, metaShard, 1, 150, p1, "m")
			g := mustBase(t, b, h1, 1, globalShard, 1, 120, p1, "g")
			mustCommit(t, b, h1, backupfmt.Commit{
				Place:      p1,
				BootSeq:    1,
				CutTime:    200,
				Restorable: true,
				Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}, {ShardID: globalShard, LSN: 1}},
				Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m, g}}},
			})
			mustClose(t, b, 2, 1, h1, backupfmt.Floor{Closed: p1, Oldest: p1, OldestTime: oldestTime}, 200)
			return b.Objects()
		}

		d := mustReadClean(t, build(150))
		if out, ok := d.At(149).(archive.OutsideRetention); !ok || out.Reason != archive.OutsideBeforeOldest {
			t.Fatalf("At(149) = %#v, want OutsideBeforeOldest", d.At(149))
		}
		if s := mustSnapshot(t, d.At(150)); s.Commit.Commit.Place.Seq != 1 {
			t.Fatalf("At(150) seq = %d, want 1", s.Commit.Commit.Place.Seq)
		}
		for _, bad := range []backupfmt.UnixNanos{120, 149, 151, 200} {
			_, findings := archive.Read(build(bad))
			assertHasFinding(t, findings, archive.FindingOldestTimeMismatch)
		}

		// seq 1 with no bases is a finding.
		bEmpty := archivetest.New(mustDBID(t, 55))
		h := mustStart(t, bEmpty, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		p1 := backupfmt.Place{History: 1, Seq: 1}
		mustCommit(t, bEmpty, h, backupfmt.Commit{
			Place:      p1,
			BootSeq:    1,
			CutTime:    200,
			Restorable: false,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NoBases{},
		})
		mustClose(t, bEmpty, 2, 1, h, backupfmt.Floor{Closed: p1, Oldest: p1, OldestTime: 200}, 200)
		_, findings := archive.Read(bEmpty.Objects())
		assertHasFinding(t, findings, archive.FindingOldestTimeMismatch)
	})

	t.Run("first_open_seq_gt1_closed_predecessor", func(t *testing.T) {
		build := func(oldestTime backupfmt.UnixNanos) map[string][]byte {
			b := archivetest.New(mustDBID(t, 56))
			h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
			p2 := backupfmt.Place{History: 1, Seq: 2}
			m := mustBase(t, b, h1, 1, metaShard, 1, 150, p2, "m")
			g := mustBase(t, b, h1, 1, globalShard, 1, 120, p2, "g")
			mustCommit(t, b, h1, backupfmt.Commit{
				Place:            p2,
				PreviousCommitID: opt.Some(backupfmt.CommitIDOf([]byte("closed-1"))),
				BootSeq:          1,
				CutTime:          200,
				Restorable:       true,
				Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}, {ShardID: globalShard, LSN: 1}},
				Bases:            backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m, g}}},
			})
			mustClose(t, b, 2, 1, h1, backupfmt.Floor{Closed: p2, Oldest: p2, OldestTime: oldestTime}, 200)
			return b.Objects()
		}

		for _, okTime := range []backupfmt.UnixNanos{151, 180, 200} {
			d := mustReadClean(t, build(okTime))
			if out, ok := d.At(okTime - 1).(archive.OutsideRetention); !ok || out.Reason != archive.OutsideBeforeOldest {
				t.Fatalf("okTime=%d: At(%d) = %#v, want OutsideBeforeOldest", okTime, okTime-1, d.At(okTime-1))
			}
			if s := mustSnapshot(t, d.At(okTime)); s.Commit.Commit.Place.Seq != 2 {
				t.Fatalf("okTime=%d: At(%d) seq = %d, want 2", okTime, okTime, s.Commit.Commit.Place.Seq)
			}
		}
		for _, bad := range []backupfmt.UnixNanos{120, 149, 150, 201} {
			_, findings := archive.Read(build(bad))
			assertHasFinding(t, findings, archive.FindingOldestTimeMismatch)
		}
	})

	t.Run("first_open_seq_gt1_closed_predecessor_parent_cut", func(t *testing.T) {
		build := func(oldestTime backupfmt.UnixNanos) map[string][]byte {
			b := archivetest.New(mustDBID(t, 57))
			h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
			p2 := backupfmt.Place{History: 1, Seq: 2}
			m1 := mustBase(t, b, h1, 1, metaShard, 1, 150, p2, "m1")
			_, h1c2 := mustCommit(t, b, h1, backupfmt.Commit{
				Place:            p2,
				PreviousCommitID: opt.Some(backupfmt.CommitIDOf([]byte("closed-1"))),
				BootSeq:          1,
				CutTime:          200,
				Restorable:       true,
				Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
				Bases:            backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
			})
			h2 := mustStart(t, b, 2, 2, 2,
				opt.Some(backupfmt.Cut{History: h1, Seq: 2, CommitID: h1c2, ToTime: 180}),
				opt.Some(backupfmt.Floor{Closed: p2, Oldest: p2, OldestTime: oldestTime}),
				250,
			)
			m2 := mustBase(t, b, h2, 1, metaShard, 1, 180, backupfmt.Place{History: 2, Seq: 1}, "m2")
			mustCommit(t, b, h2, backupfmt.Commit{
				Place:      backupfmt.Place{History: 2, Seq: 1},
				BootSeq:    1,
				CutTime:    250,
				Restorable: true,
				Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
				Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m2}}},
			})
			return b.Objects()
		}

		d := mustReadClean(t, build(180))
		assertRestorableMatchesAt(t, d, 170, 260)
		for _, bad := range []backupfmt.UnixNanos{150, 181, 190, 200} {
			_, findings := archive.Read(build(bad))
			assertHasFinding(t, findings, archive.FindingOldestTimeMismatch)
		}
	})

	t.Run("first_commit_with_open_parent", func(t *testing.T) {
		build := func(oldestTime backupfmt.UnixNanos) map[string][]byte {
			b := archivetest.New(mustDBID(t, 53))
			h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
			p1 := backupfmt.Place{History: 1, Seq: 1}
			p2 := backupfmt.Place{History: 1, Seq: 2}
			m1 := mustBase(t, b, h1, 1, metaShard, 1, 100, p1, "m1")
			_, h1c1 := mustCommit(t, b, h1, backupfmt.Commit{
				Place:      p1,
				BootSeq:    1,
				CutTime:    100,
				Restorable: true,
				Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
				Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
			})
			_, h1c2 := mustCommit(t, b, h1, backupfmt.Commit{
				Place:            p2,
				PreviousCommitID: opt.Some(h1c1),
				BootSeq:          1,
				CutTime:          200,
				Restorable:       true,
				Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
				Bases:            backupfmt.BasesAt{Seq: 1},
			})
			h2 := mustStart(t, b, 2, 2, 2, opt.Some(backupfmt.Cut{History: h1, Seq: 2, CommitID: h1c2, ToTime: 180}), opt.None[backupfmt.Floor](), 250)
			h2p1 := backupfmt.Place{History: 2, Seq: 1}
			m2 := mustBase(t, b, h2, 1, metaShard, 1, 180, h2p1, "m2")
			mustCommit(t, b, h2, backupfmt.Commit{
				Place:      h2p1,
				BootSeq:    1,
				CutTime:    250,
				Restorable: true,
				Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
				Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m2}}},
			})
			mustClose(t, b, 3, 2, h2, backupfmt.Floor{Closed: p2, Oldest: h2p1, OldestTime: oldestTime}, 250)
			return b.Objects()
		}

		d := mustReadClean(t, build(250))
		if out, ok := d.At(249).(archive.OutsideRetention); !ok || out.Reason != archive.OutsideBeforeOldest {
			t.Fatalf("At(249) = %#v, want OutsideBeforeOldest", d.At(249))
		}
		if s := mustSnapshot(t, d.At(250)); s.Commit.Commit.Place != (backupfmt.Place{History: 2, Seq: 1}) {
			t.Fatalf("At(250) place = %v, want {2 1}", s.Commit.Commit.Place)
		}
		for _, bad := range []backupfmt.UnixNanos{181, 201, 249, 251} {
			_, findings := archive.Read(build(bad))
			assertHasFinding(t, findings, archive.FindingOldestTimeMismatch)
		}
	})

	t.Run("oldest_not_on_lineage", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 54))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		p1 := backupfmt.Place{History: 1, Seq: 1}
		p2 := backupfmt.Place{History: 1, Seq: 2}
		m1 := mustBase(t, b, h1, 1, metaShard, 1, 100, p1, "m1")
		_, h1c1 := mustCommit(t, b, h1, backupfmt.Commit{
			Place:      p1,
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
		})
		mustCommit(t, b, h1, backupfmt.Commit{
			Place:            p2,
			PreviousCommitID: opt.Some(h1c1),
			BootSeq:          1,
			CutTime:          200,
			Restorable:       true,
			Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:            backupfmt.BasesAt{Seq: 1},
		})
		mustClose(t, b, 2, 1, h1, backupfmt.Floor{Closed: p1, Oldest: p2, OldestTime: 101}, 200)
		h2 := mustStart(t, b, 3, 2, 2, opt.Some(backupfmt.Cut{History: h1, Seq: 1, CommitID: h1c1, ToTime: 100}), opt.None[backupfmt.Floor](), 250)
		m2 := mustBase(t, b, h2, 1, metaShard, 1, 100, backupfmt.Place{History: 3, Seq: 1}, "m2")
		mustCommit(t, b, h2, backupfmt.Commit{
			Place:      backupfmt.Place{History: 3, Seq: 1},
			BootSeq:    1,
			CutTime:    250,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m2}}},
		})
		_, findings := archive.Read(b.Objects())
		assertHasFinding(t, findings, archive.FindingOldestTimeMismatch)
	})
}

func assertRestorableMatchesAt(t *testing.T, d archive.Destination, lo, hi backupfmt.UnixNanos) {
	t.Helper()
	rng, has := d.Restorable().Get()
	covered := func(x backupfmt.UnixNanos) bool {
		if !has || x < rng.First || x > rng.Last {
			return false
		}
		for _, g := range rng.Gaps {
			if x > g.After && x <= g.Through {
				return false
			}
		}
		return true
	}
	// The break precedes the increment so that hi == MaxInt64 terminates.
	for x := lo; ; x++ {
		res := d.At(x)
		_, isSnap := res.(archive.Snapshot)
		if isSnap != covered(x) {
			t.Fatalf("t=%d: At()=%T (%#v), Restorable(%+v, has=%t) covers=%t", x, res, res, rng, has, covered(x))
		}
		if x == hi {
			break
		}
	}
}

func TestRestorableMatchesAtAcrossBoundaries(t *testing.T) {
	t.Run("initial_nobases_then_restorable", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 60))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		p1 := backupfmt.Place{History: 1, Seq: 1}
		p2 := backupfmt.Place{History: 1, Seq: 2}
		_, cid1 := mustCommit(t, b, h1, backupfmt.Commit{
			Place:      p1,
			BootSeq:    1,
			CutTime:    100,
			Restorable: false,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NoBases{},
		})
		m2 := mustBase(t, b, h1, 1, metaShard, 1, 100, p2, "m2")
		mustCommit(t, b, h1, backupfmt.Commit{
			Place:            p2,
			PreviousCommitID: opt.Some(cid1),
			BootSeq:          1,
			CutTime:          200,
			Restorable:       true,
			Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:            backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m2}}},
		})
		d := mustReadClean(t, b.Objects())
		rng, ok := d.Restorable().Get()
		if !ok || rng.First != 101 || rng.Last != 200 || len(rng.Gaps) != 0 {
			t.Fatalf("Restorable = %+v (ok=%t), want [101, 200] with no gaps", rng, ok)
		}
		assertRestorableMatchesAt(t, d, 90, 210)
	})

	t.Run("same_cut_time_nonrestorable_middle_commit", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 61))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		p1 := backupfmt.Place{History: 1, Seq: 1}
		p2 := backupfmt.Place{History: 1, Seq: 2}
		p3 := backupfmt.Place{History: 1, Seq: 3}
		m1 := mustBase(t, b, h1, 1, metaShard, 1, 100, p1, "m1")
		_, cid1 := mustCommit(t, b, h1, backupfmt.Commit{
			Place:      p1,
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
		})
		_, cid2 := mustCommit(t, b, h1, backupfmt.Commit{
			Place:            p2,
			PreviousCommitID: opt.Some(cid1),
			BootSeq:          1,
			CutTime:          100,
			Restorable:       false,
			Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 2}},
			Bases:            backupfmt.BasesAt{Seq: 1},
		})
		m3 := mustBase(t, b, h1, 1, metaShard, 2, 100, p3, "m3")
		mustCommit(t, b, h1, backupfmt.Commit{
			Place:            p3,
			PreviousCommitID: opt.Some(cid2),
			BootSeq:          1,
			CutTime:          200,
			Restorable:       true,
			Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 2}},
			Bases:            backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m3}}},
		})
		d := mustReadClean(t, b.Objects())
		rng, ok := d.Restorable().Get()
		if !ok || rng.First != 100 || rng.Last != 200 || len(rng.Gaps) != 0 {
			t.Fatalf("Restorable = %+v (ok=%t), want [100, 200] with no gaps", rng, ok)
		}
		assertRestorableMatchesAt(t, d, 90, 210)
	})

	t.Run("same_cut_time_initial_nobases_hides_second", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 62))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		p1 := backupfmt.Place{History: 1, Seq: 1}
		p2 := backupfmt.Place{History: 1, Seq: 2}
		_, cid1 := mustCommit(t, b, h1, backupfmt.Commit{
			Place:      p1,
			BootSeq:    1,
			CutTime:    100,
			Restorable: false,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NoBases{},
		})
		m2 := mustBase(t, b, h1, 1, metaShard, 1, 100, p2, "m2")
		mustCommit(t, b, h1, backupfmt.Commit{
			Place:            p2,
			PreviousCommitID: opt.Some(cid1),
			BootSeq:          1,
			CutTime:          100,
			Restorable:       true,
			Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:            backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m2}}},
		})
		d := mustReadClean(t, b.Objects())
		if d.Restorable().IsSome() {
			t.Fatalf("expected no restorable range, got %+v", d.Restorable())
		}
		assertRestorableMatchesAt(t, d, 90, 110)
	})

	t.Run("takeover_first_commit_nonrestorable_gap", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 63))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		m1 := mustBase(t, b, h1, 1, metaShard, 1, 100, backupfmt.Place{History: 1, Seq: 1}, "m1")
		_, h1c1 := mustCommit(t, b, h1, backupfmt.Commit{
			Place:      backupfmt.Place{History: 1, Seq: 1},
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
		})
		h2 := mustStart(t, b, 2, 2, 2, opt.Some(backupfmt.Cut{History: h1, Seq: 1, CommitID: h1c1, ToTime: 100}), opt.None[backupfmt.Floor](), 250)
		m2 := mustBase(t, b, h2, 1, metaShard, 1, 100, backupfmt.Place{History: 2, Seq: 1}, "m2")
		_, h2c1 := mustCommit(t, b, h2, backupfmt.Commit{
			Place:      backupfmt.Place{History: 2, Seq: 1},
			BootSeq:    1,
			CutTime:    250,
			Restorable: false,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 2}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m2}}},
		})
		m3 := mustBase(t, b, h2, 1, metaShard, 2, 250, backupfmt.Place{History: 2, Seq: 2}, "m3")
		mustCommit(t, b, h2, backupfmt.Commit{
			Place:            backupfmt.Place{History: 2, Seq: 2},
			PreviousCommitID: opt.Some(h2c1),
			BootSeq:          1,
			CutTime:          300,
			Restorable:       true,
			Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 2}},
			Bases:            backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m3}}},
		})
		d := mustReadClean(t, b.Objects())
		rng, ok := d.Restorable().Get()
		if !ok || !slices.Equal(rng.Gaps, []archive.TimeGap{{After: 249, Through: 250}}) {
			t.Fatalf("Restorable = %+v (ok=%t), want gap [{After:249 Through:250}]", rng, ok)
		}
		assertRestorableMatchesAt(t, d, 90, 310)
	})
}

func TestOldestBaseAfterOpenPredecessorCut(t *testing.T) {
	b := archivetest.New(mustDBID(t, 64))
	h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
	p1 := backupfmt.Place{History: 1, Seq: 1}
	p2 := backupfmt.Place{History: 1, Seq: 2}
	b1 := mustBase(t, b, h1, 1, metaShard, 1, 90, p1, "b1")
	_, cid1 := mustCommit(t, b, h1, backupfmt.Commit{
		Place:      p1,
		BootSeq:    1,
		CutTime:    100,
		Restorable: false,
		Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
		Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{b1}}},
	})
	b2 := mustBase(t, b, h1, 1, metaShard, 2, 150, p1, "b2-late")
	mustCommit(t, b, h1, backupfmt.Commit{
		Place:            p2,
		PreviousCommitID: opt.Some(cid1),
		BootSeq:          1,
		CutTime:          200,
		Restorable:       true,
		Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 2}},
		WAL:              []backupfmt.CommitWAL{mustInlineWAL(t, metaShard, walFrame(2, 150, "x"))},
		Bases:            backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{b2}}},
	})
	mustClose(t, b, 2, 1, h1, backupfmt.Floor{Closed: p1, Oldest: p2, OldestTime: 101}, 250)
	dOpt, findings := archive.Read(b.Objects())
	assertHasFinding(t, findings, archive.FindingFalseRestorable)
	d, ok := dOpt.Get()
	if !ok {
		t.Fatal("expected Destination with findings")
	}
	assertRestorableMatchesAt(t, d, 95, 205)
}

func TestWalFromAndLateAndOutOfRangeWAL(t *testing.T) {
	t.Run("wal_from_skips_open_commit_with_wal_after_checkpoint", func(t *testing.T) {
		build := func(walFrom backupfmt.Place) map[string][]byte {
			b := archivetest.New(mustDBID(t, 65))
			h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
			_, cid1 := mustCommit(t, b, h1, backupfmt.Commit{
				Place:      backupfmt.Place{History: 1, Seq: 1},
				BootSeq:    1,
				CutTime:    100,
				Restorable: false,
				Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
				Bases:      backupfmt.NoBases{},
			})
			_, cid2 := mustCommit(t, b, h1, backupfmt.Commit{
				Place:            backupfmt.Place{History: 1, Seq: 2},
				PreviousCommitID: opt.Some(cid1),
				BootSeq:          1,
				CutTime:          200,
				Restorable:       false,
				Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 2}},
				WAL:              []backupfmt.CommitWAL{mustInlineWAL(t, metaShard, walFrame(2, 150, "needed"))},
				Bases:            backupfmt.NoBases{},
			})
			m3 := mustBase(t, b, h1, 1, metaShard, 1, 90, walFrom, "m3")
			mustCommit(t, b, h1, backupfmt.Commit{
				Place:            backupfmt.Place{History: 1, Seq: 3},
				PreviousCommitID: opt.Some(cid2),
				BootSeq:          1,
				CutTime:          300,
				Restorable:       true,
				Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 3}},
				WAL:              []backupfmt.CommitWAL{mustInlineWAL(t, metaShard, walFrame(3, 250, "next"))},
				Bases:            backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m3}}},
			})
			return b.Objects()
		}
		mustReadClean(t, build(backupfmt.Place{History: 1, Seq: 2}))
		_, findings := archive.Read(build(backupfmt.Place{History: 1, Seq: 3}))
		assertHasFinding(t, findings, archive.FindingInvalidCommit)
	})

	t.Run("late_wal_entry_at_or_before_prev_cut", func(t *testing.T) {
		for _, entryTime := range []backupfmt.UnixNanos{150, 200} {
			b := archivetest.New(mustDBID(t, 66))
			h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
			m1 := mustBase(t, b, h1, 1, metaShard, 1, 100, backupfmt.Place{History: 1, Seq: 1}, "m1")
			_, cid1 := mustCommit(t, b, h1, backupfmt.Commit{
				Place:      backupfmt.Place{History: 1, Seq: 1},
				BootSeq:    1,
				CutTime:    100,
				Restorable: true,
				Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
				Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
			})
			_, cid2 := mustCommit(t, b, h1, backupfmt.Commit{
				Place:            backupfmt.Place{History: 1, Seq: 2},
				PreviousCommitID: opt.Some(cid1),
				BootSeq:          1,
				CutTime:          200,
				Restorable:       true,
				Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
				Bases:            backupfmt.BasesAt{Seq: 1},
			})
			mustCommit(t, b, h1, backupfmt.Commit{
				Place:            backupfmt.Place{History: 1, Seq: 3},
				PreviousCommitID: opt.Some(cid2),
				BootSeq:          1,
				CutTime:          300,
				Restorable:       true,
				Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 2}},
				WAL:              []backupfmt.CommitWAL{mustInlineWAL(t, metaShard, walFrame(2, entryTime, "late"))},
				Bases:            backupfmt.BasesAt{Seq: 1},
			})
			_, findings := archive.Read(b.Objects())
			assertHasFinding(t, findings, archive.FindingInvalidWAL)
		}
	})

	t.Run("wal_entry_past_commit_end", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 67))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		m1 := mustBase(t, b, h1, 1, metaShard, 1, 100, backupfmt.Place{History: 1, Seq: 1}, "m1")
		_, cid1 := mustCommit(t, b, h1, backupfmt.Commit{
			Place:      backupfmt.Place{History: 1, Seq: 1},
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
		})
		mustCommit(t, b, h1, backupfmt.Commit{
			Place:            backupfmt.Place{History: 1, Seq: 2},
			PreviousCommitID: opt.Some(cid1),
			BootSeq:          1,
			CutTime:          200,
			Restorable:       true,
			Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			WAL:              []backupfmt.CommitWAL{mustInlineWAL(t, metaShard, walFrame(3, 150, "past-end"))},
			Bases:            backupfmt.BasesAt{Seq: 1},
		})
		dOpt, findings := archive.Read(b.Objects())
		assertHasFinding(t, findings, archive.FindingInvalidWAL)
		d, ok := dOpt.Get()
		if !ok {
			t.Fatal("expected Destination with findings")
		}
		snap := mustSnapshot(t, d.Latest())
		if len(shardByID(t, snap, metaShard).WAL) != 0 {
			t.Fatalf("out-of-range WAL leaked into snapshot: %+v", shardByID(t, snap, metaShard).WAL)
		}
	})

	t.Run("wal_entry_for_shard_missing_from_ends", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 68))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		m1 := mustBase(t, b, h1, 1, metaShard, 1, 100, backupfmt.Place{History: 1, Seq: 1}, "m1")
		mustCommit(t, b, h1, backupfmt.Commit{
			Place:      backupfmt.Place{History: 1, Seq: 1},
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			WAL:        []backupfmt.CommitWAL{mustInlineWAL(t, globalShard, walFrame(2, 100, "no-end"))},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
		})
		_, findings := archive.Read(b.Objects())
		assertHasFinding(t, findings, archive.FindingInvalidWAL)
	})
}

func TestTakeoverCutTimeBounds(t *testing.T) {
	build := func(toTime, childCut backupfmt.UnixNanos) map[string][]byte {
		b := archivetest.New(mustDBID(t, 69))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		m1 := mustBase(t, b, h1, 1, metaShard, 1, 100, backupfmt.Place{History: 1, Seq: 1}, "m1")
		_, c1 := mustCommit(t, b, h1, backupfmt.Commit{
			Place:      backupfmt.Place{History: 1, Seq: 1},
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
		})
		_, c2 := mustCommit(t, b, h1, backupfmt.Commit{
			Place:            backupfmt.Place{History: 1, Seq: 2},
			PreviousCommitID: opt.Some(c1),
			BootSeq:          1,
			CutTime:          200,
			Restorable:       true,
			Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:            backupfmt.BasesAt{Seq: 1},
		})
		h2 := mustStart(t, b, 2, 2, 2, opt.Some(backupfmt.Cut{History: h1, Seq: 2, CommitID: c2, ToTime: toTime}), opt.None[backupfmt.Floor](), 300)
		m2 := mustBase(t, b, h2, 1, metaShard, 1, min(toTime, childCut), backupfmt.Place{History: 2, Seq: 1}, "m2")
		mustCommit(t, b, h2, backupfmt.Commit{
			Place:      backupfmt.Place{History: 2, Seq: 1},
			BootSeq:    1,
			CutTime:    childCut,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m2}}},
		})
		return b.Objects()
	}

	t.Run("cut_to_time_after_cut_commit", func(t *testing.T) {
		_, findings := archive.Read(build(250, 400))
		assertHasFinding(t, findings, archive.FindingCutMismatch)
	})

	t.Run("child_first_commit_before_to_time", func(t *testing.T) {
		_, findings := archive.Read(build(200, 150))
		assertHasFinding(t, findings, archive.FindingCutMismatch)
	})
}

func TestBaseReuseShardAndLineageBoundaries(t *testing.T) {
	t.Run("cross_shard_base_file_cache_bypass", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 70))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		p1 := backupfmt.Place{History: 1, Seq: 1}
		metaFile, err := b.PutBaseFile(h1, 1, metaShard, archivetest.FileSpec{Path: "state.sst", Data: []byte("meta-only")})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := b.PutBaseWithFiles(h1, 1, metaShard, 1, 100, p1, []backupfmt.BaseFile{metaFile}, 100); err != nil {
			t.Fatal(err)
		}
		if _, err := b.PutBaseWithFiles(h1, 1, globalShard, 1, 100, p1, []backupfmt.BaseFile{metaFile}, 100); err == nil {
			t.Fatal("expected backupfmt to reject cross-shard base file in manifest")
		}
	})

	t.Run("cross_shard_manifest_cache_bypass", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 71))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		p1 := backupfmt.Place{History: 1, Seq: 1}
		mBase := mustBase(t, b, h1, 1, metaShard, 1, 100, p1, "m1")
		gBad := mBase
		gBad.ShardID = globalShard
		if _, _, err := b.PutCommit(h1, backupfmt.Commit{
			Place:      p1,
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}, {ShardID: globalShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{mBase, gBad}}},
		}); err == nil {
			t.Fatal("expected backupfmt to reject cross-shard manifest key in commit")
		}
	})

	t.Run("dead_branch_base_file_and_manifest_reuse", func(t *testing.T) {
		build := func(reuseManifest bool) (map[string][]byte, string) {
			b := archivetest.New(mustDBID(t, 72))
			h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
			m1 := mustBase(t, b, h1, 1, metaShard, 1, 100, backupfmt.Place{History: 1, Seq: 1}, "m1")
			_, h1c1 := mustCommit(t, b, h1, backupfmt.Commit{
				Place:      backupfmt.Place{History: 1, Seq: 1},
				BootSeq:    1,
				CutTime:    100,
				Restorable: true,
				Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
				Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
			})
			h2 := mustStart(t, b, 2, 2, 2, opt.Some(backupfmt.Cut{History: h1, Seq: 1, CommitID: h1c1, ToTime: 100}), opt.None[backupfmt.Floor](), 200)
			deadFile, err := b.PutBaseFile(h2, 1, metaShard, archivetest.FileSpec{Path: "state.sst", Data: []byte("from-dead-h2")})
			if err != nil {
				t.Fatal(err)
			}
			m2, err := b.PutBaseWithFiles(h2, 1, metaShard, 1, 100, backupfmt.Place{History: 2, Seq: 1}, []backupfmt.BaseFile{deadFile}, 200)
			if err != nil {
				t.Fatal(err)
			}
			mustCommit(t, b, h2, backupfmt.Commit{
				Place:      backupfmt.Place{History: 2, Seq: 1},
				BootSeq:    1,
				CutTime:    200,
				Restorable: true,
				Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
				Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m2}}},
			})
			h3 := mustStart(t, b, 3, 3, 3, opt.Some(backupfmt.Cut{History: h1, Seq: 1, CommitID: h1c1, ToTime: 100}), opt.None[backupfmt.Floor](), 300)
			var m3 backupfmt.ShardBase
			var deadKey string
			if reuseManifest {
				m3 = m2
				deadKey = m2.Manifest.String()
			} else {
				m3, err = b.PutBaseWithFiles(h3, 1, metaShard, 1, 100, backupfmt.Place{History: 3, Seq: 1}, []backupfmt.BaseFile{deadFile}, 300)
				if err != nil {
					t.Fatal(err)
				}
				obj, ok := deadFile.Object.Get()
				if !ok {
					t.Fatal("dead file missing object key")
				}
				deadKey = obj.String()
			}
			mustCommit(t, b, h3, backupfmt.Commit{
				Place:      backupfmt.Place{History: 3, Seq: 1},
				BootSeq:    1,
				CutTime:    300,
				Restorable: true,
				Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
				Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m3}}},
			})
			return b.Objects(), deadKey
		}

		objsFile, deadFileKey := build(false)
		dOpt, findings := archive.Read(objsFile)
		assertHasFinding(t, findings, archive.FindingBaseFile)
		d, ok := dOpt.Get()
		if !ok || !slices.Contains(d.Unused(), deadFileKey) {
			t.Fatalf("dead file %q must stay in Unused, got ok=%t unused=%v", deadFileKey, ok, d.Unused())
		}

		objsMan, deadManKey := build(true)
		dOpt, findings = archive.Read(objsMan)
		assertHasFinding(t, findings, archive.FindingInvalidManifest)
		d, ok = dOpt.Get()
		if !ok || !slices.Contains(d.Unused(), deadManKey) {
			t.Fatalf("dead manifest %q must stay in Unused, got ok=%t unused=%v", deadManKey, ok, d.Unused())
		}
	})

	t.Run("closed_parent_base_file_remains_legal", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 73))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		parentFile, err := b.PutBaseFile(h1, 1, metaShard, archivetest.FileSpec{Path: "state.sst", Data: []byte("closed-parent-blob")})
		if err != nil {
			t.Fatal(err)
		}
		m1, err := b.PutBaseWithFiles(h1, 1, metaShard, 1, 100, backupfmt.Place{History: 1, Seq: 1}, []backupfmt.BaseFile{parentFile}, 100)
		if err != nil {
			t.Fatal(err)
		}
		_, h1c1 := mustCommit(t, b, h1, backupfmt.Commit{
			Place:      backupfmt.Place{History: 1, Seq: 1},
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
		})
		h2 := mustStart(t, b, 2, 2, 2,
			opt.Some(backupfmt.Cut{History: h1, Seq: 1, CommitID: h1c1, ToTime: 100}),
			opt.Some(backupfmt.Floor{Closed: backupfmt.Place{History: 2, Seq: 1}, Oldest: backupfmt.Place{History: 2, Seq: 1}, OldestTime: 300}),
			300,
		)
		m2, err := b.PutBaseWithFiles(h2, 1, metaShard, 1, 300, backupfmt.Place{History: 2, Seq: 1}, []backupfmt.BaseFile{parentFile}, 300)
		if err != nil {
			t.Fatal(err)
		}
		mustCommit(t, b, h2, backupfmt.Commit{
			Place:      backupfmt.Place{History: 2, Seq: 1},
			BootSeq:    1,
			CutTime:    300,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m2}}},
		})
		d := mustReadClean(t, b.Objects())
		parentObj, _ := parentFile.Object.Get()
		if slices.Contains(d.Unused(), parentObj.String()) {
			t.Fatalf("closed parent blob %q reused by h2 must not be in Unused", parentObj.String())
		}
	})
}

func TestNoBasesAfterBasesIsFinding(t *testing.T) {
	b := archivetest.New(mustDBID(t, 74))
	h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
	m1 := mustBase(t, b, h1, 1, metaShard, 1, 100, backupfmt.Place{History: 1, Seq: 1}, "m1")
	_, cid1 := mustCommit(t, b, h1, backupfmt.Commit{
		Place:      backupfmt.Place{History: 1, Seq: 1},
		BootSeq:    1,
		CutTime:    100,
		Restorable: true,
		Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
		Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
	})
	_, cid2 := mustCommit(t, b, h1, backupfmt.Commit{
		Place:            backupfmt.Place{History: 1, Seq: 2},
		PreviousCommitID: opt.Some(cid1),
		BootSeq:          1,
		CutTime:          200,
		Restorable:       false,
		Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
		Bases:            backupfmt.NoBases{},
	})
	mustCommit(t, b, h1, backupfmt.Commit{
		Place:            backupfmt.Place{History: 1, Seq: 3},
		PreviousCommitID: opt.Some(cid2),
		BootSeq:          1,
		CutTime:          300,
		Restorable:       false,
		Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
		Bases:            backupfmt.NoBases{},
	})
	_, findings := archive.Read(b.Objects())
	count := 0
	for _, f := range findings {
		if f.Kind == archive.FindingInvalidCommit {
			count++
		}
	}
	if count != 2 {
		t.Fatalf("expected 2 FindingInvalidCommit findings for NoBases after NewBases, got %d: %v", count, findings)
	}
}

func TestFloorOldestMustBeRestorable(t *testing.T) {
	b := archivetest.New(mustDBID(t, 75))
	h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
	p1 := backupfmt.Place{History: 1, Seq: 1}
	p2 := backupfmt.Place{History: 1, Seq: 2}
	m1 := mustBase(t, b, h1, 1, metaShard, 1, 100, p1, "m1")
	_, cid1 := mustCommit(t, b, h1, backupfmt.Commit{
		Place:      p1,
		BootSeq:    1,
		CutTime:    100,
		Restorable: true,
		Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
		Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
	})
	mustCommit(t, b, h1, backupfmt.Commit{
		Place:            p2,
		PreviousCommitID: opt.Some(cid1),
		BootSeq:          1,
		CutTime:          200,
		Restorable:       false,
		Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 3}},
		Bases:            backupfmt.BasesAt{Seq: 1},
	})
	mustClose(t, b, 2, 1, h1, backupfmt.Floor{Closed: p1, Oldest: p2, OldestTime: 101}, 250)
	_, findings := archive.Read(b.Objects())
	assertHasFinding(t, findings, archive.FindingInvalidLog)
}

func TestUntestedGuards(t *testing.T) {
	t.Run("missing_wal_object", func(t *testing.T) {
		fx := makeIntegrityFixture(t)
		objs := cloneObjs(fx.objs)
		delete(objs, fx.walKey)
		_, findings := archive.Read(objs)
		assertHasFinding(t, findings, archive.FindingMissingObject)
	})

	t.Run("missing_manifest", func(t *testing.T) {
		fx := makeIntegrityFixture(t)
		objs := cloneObjs(fx.objs)
		delete(objs, fx.manifest)
		_, findings := archive.Read(objs)
		assertHasFinding(t, findings, archive.FindingMissingObject)
	})

	t.Run("missing_base_file", func(t *testing.T) {
		fx := makeIntegrityFixture(t)
		objs := cloneObjs(fx.objs)
		delete(objs, fx.fileKey)
		_, findings := archive.Read(objs)
		assertHasFinding(t, findings, archive.FindingMissingObject)
	})

	t.Run("missing_first_open_commit", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 80))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		p2 := backupfmt.Place{History: 1, Seq: 2}
		p3 := backupfmt.Place{History: 1, Seq: 3}
		m3 := mustBase(t, b, h1, 1, metaShard, 1, 100, p3, "m3")
		mustCommit(t, b, h1, backupfmt.Commit{
			Place:            p3,
			PreviousCommitID: opt.Some(backupfmt.CommitIDOf([]byte("missing-2"))),
			BootSeq:          1,
			CutTime:          300,
			Restorable:       true,
			Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:            backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m3}}},
		})
		mustClose(t, b, 2, 1, h1, backupfmt.Floor{Closed: p2, Oldest: p3, OldestTime: 201}, 300)
		_, findings := archive.Read(b.Objects())
		assertHasFinding(t, findings, archive.FindingMissingObject)
	})

	t.Run("missing_commit_up_to_cut", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 81))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		m1 := mustBase(t, b, h1, 1, metaShard, 1, 100, backupfmt.Place{History: 1, Seq: 1}, "m1")
		mustCommit(t, b, h1, backupfmt.Commit{
			Place:      backupfmt.Place{History: 1, Seq: 1},
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
		})
		h2 := mustStart(t, b, 2, 2, 2, opt.Some(backupfmt.Cut{
			History:  h1,
			Seq:      2,
			CommitID: backupfmt.CommitIDOf([]byte("missing-cut-2")),
			ToTime:   150,
		}), opt.None[backupfmt.Floor](), 200)
		m2 := mustBase(t, b, h2, 1, metaShard, 1, 150, backupfmt.Place{History: 2, Seq: 1}, "m2")
		mustCommit(t, b, h2, backupfmt.Commit{
			Place:      backupfmt.Place{History: 2, Seq: 1},
			BootSeq:    1,
			CutTime:    200,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m2}}},
		})
		_, findings := archive.Read(b.Objects())
		assertHasFinding(t, findings, archive.FindingMissingObject)
	})

	t.Run("segment_without_commits_closed_floor", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 82))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		p1 := backupfmt.Place{History: 1, Seq: 1}
		mustClose(t, b, 2, 1, h1, backupfmt.Floor{Closed: p1, Oldest: p1, OldestTime: 100}, 100)
		_, findings := archive.Read(b.Objects())
		assertHasFinding(t, findings, archive.FindingMissingObject)
	})

	t.Run("segment_without_commits_ancestor_cut", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 83))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		h2 := mustStart(t, b, 2, 2, 2, opt.Some(backupfmt.Cut{
			History:  h1,
			Seq:      1,
			CommitID: backupfmt.CommitIDOf([]byte("missing-h1-1")),
			ToTime:   100,
		}), opt.None[backupfmt.Floor](), 200)
		m2 := mustBase(t, b, h2, 1, metaShard, 1, 100, backupfmt.Place{History: 2, Seq: 1}, "m2")
		mustCommit(t, b, h2, backupfmt.Commit{
			Place:      backupfmt.Place{History: 2, Seq: 1},
			BootSeq:    1,
			CutTime:    200,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m2}}},
		})
		_, findings := archive.Read(b.Objects())
		assertHasFinding(t, findings, archive.FindingMissingObject)
	})

	t.Run("segment_without_commits_takeover", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 84))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		m1 := mustBase(t, b, h1, 1, metaShard, 1, 100, backupfmt.Place{History: 1, Seq: 1}, "m1")
		_, cid1 := mustCommit(t, b, h1, backupfmt.Commit{
			Place:      backupfmt.Place{History: 1, Seq: 1},
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
		})
		mustStart(t, b, 2, 2, 2, opt.Some(backupfmt.Cut{History: h1, Seq: 1, CommitID: cid1, ToTime: 100}), opt.None[backupfmt.Floor](), 200)
		_, findings := archive.Read(b.Objects())
		assertHasFinding(t, findings, archive.FindingMissingObject)
	})

	t.Run("wrong_database_id_on_objects", func(t *testing.T) {
		fx := makeIntegrityFixture(t)
		otherDB := mustDBID(t, 99)
		for _, tc := range []struct {
			name string
			key  string
		}{
			{name: "commit", key: fx.c1Key},
			{name: "wal", key: fx.walKey},
			{name: "manifest", key: fx.manifest},
			{name: "base_file", key: fx.fileKey},
		} {
			t.Run(tc.name, func(t *testing.T) {
				objs := cloneObjs(fx.objs)
				_, payload, err := backupfmt.DecodeEnvelope(objs[tc.key])
				if err != nil {
					t.Fatal(err)
				}
				objs[tc.key] = rewrap(t, otherDB, payload)
				_, findings := archive.Read(objs)
				assertHasFinding(t, findings, archive.FindingEnvelope)
			})
		}
	})

	t.Run("wrong_shard_on_manifest_and_base_file", func(t *testing.T) {
		bMan := archivetest.New(mustDBID(t, 85))
		h1 := mustStart(t, bMan, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		p1 := backupfmt.Place{History: 1, Seq: 1}
		gPayload, err := backupfmt.EncodeBaseManifest(backupfmt.BaseManifest{
			Version:       backupfmt.ManifestVersion,
			DatabaseID:    bMan.DBID(),
			ShardID:       globalShard,
			CheckpointLSN: 1,
			CutTime:       100,
		})
		if err != nil {
			t.Fatal(err)
		}
		metaManKey, err := backupfmt.FileKey(mustBuilderDest(t, bMan), h1, 1, metaShard, 1, sha256.Sum256(gPayload))
		if err != nil {
			t.Fatal(err)
		}
		if err := bMan.PutEnvelope(metaManKey.String(), gPayload); err != nil {
			t.Fatal(err)
		}
		gBad := backupfmt.ShardBase{
			ShardID:       globalShard,
			CheckpointLSN: 1,
			CutTime:       100,
			Manifest:      metaManKey,
			WalFrom:       p1,
			TakenAt:       100,
		}
		if _, _, err := bMan.PutCommit(h1, backupfmt.Commit{
			Place:      p1,
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: globalShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{gBad}}},
		}); err == nil {
			t.Fatal("expected backupfmt to reject manifest key shard mismatch in commit")
		}

		// Manifest stored under globalShard key whose decoded ShardID is metaShard
		// passes backupfmt and must be rejected by archive.Read.
		bMetaPayload := archivetest.New(mustDBID(t, 91))
		mh1 := mustStart(t, bMetaPayload, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		mPayload, err := backupfmt.EncodeBaseManifest(backupfmt.BaseManifest{
			Version:       backupfmt.ManifestVersion,
			DatabaseID:    bMetaPayload.DBID(),
			ShardID:       metaShard,
			CheckpointLSN: 1,
			CutTime:       100,
		})
		if err != nil {
			t.Fatal(err)
		}
		globalManKey, err := backupfmt.FileKey(mustBuilderDest(t, bMetaPayload), mh1, 1, globalShard, 1, sha256.Sum256(mPayload))
		if err != nil {
			t.Fatal(err)
		}
		if err := bMetaPayload.PutEnvelope(globalManKey.String(), mPayload); err != nil {
			t.Fatal(err)
		}
		mustCommit(t, bMetaPayload, mh1, backupfmt.Commit{
			Place:      p1,
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: globalShard, LSN: 1}},
			Bases: backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{{
				ShardID:       globalShard,
				CheckpointLSN: 1,
				CutTime:       100,
				Manifest:      globalManKey,
				WalFrom:       p1,
				TakenAt:       100,
			}}}},
		})
		_, findings := archive.Read(bMetaPayload.Objects())
		assertHasFinding(t, findings, archive.FindingInvalidManifest)

		bFile := archivetest.New(mustDBID(t, 86))
		fh1 := mustStart(t, bFile, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		metaFile, err := bFile.PutBaseFile(fh1, 1, metaShard, archivetest.FileSpec{Path: "state.sst", Data: []byte("meta")})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := bFile.PutBaseWithFiles(fh1, 1, globalShard, 1, 100, p1, []backupfmt.BaseFile{metaFile}, 100); err == nil {
			t.Fatal("expected backupfmt to reject base file key shard mismatch in manifest")
		}
	})

	t.Run("wrong_owner_history_on_manifest", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 87))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		loser := backupfmt.HistoryRef{Index: 1, ID: mustHistID(t, 0x77)}
		p1 := backupfmt.Place{History: 1, Seq: 1}
		badMan := mustBase(t, b, loser, 1, metaShard, 1, 100, p1, "loser")
		mustCommit(t, b, h1, backupfmt.Commit{
			Place:      p1,
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{badMan}}},
		})
		_, findings := archive.Read(b.Objects())
		assertHasFinding(t, findings, archive.FindingInvalidManifest)
	})

	t.Run("commit_place_mismatch_against_key", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 88))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		m1 := mustBase(t, b, h1, 1, metaShard, 1, 100, backupfmt.Place{History: 1, Seq: 1}, "m1")
		cPayload, err := backupfmt.EncodeCommit(backupfmt.Commit{
			Version:          backupfmt.CommitVersion,
			Place:            backupfmt.Place{History: 1, Seq: 2},
			PreviousCommitID: opt.Some(backupfmt.CommitIDOf([]byte("prev"))),
			BootSeq:          1,
			BootID:           mustProcessID(t, b),
			Nonce:            mustNonce(t, b),
			CutTime:          100,
			Restorable:       true,
			Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:            backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
		})
		if err != nil {
			t.Fatal(err)
		}
		k1, err := backupfmt.CommitKey(mustBuilderDest(t, b), h1, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := b.PutEnvelope(k1.String(), cPayload); err != nil {
			t.Fatal(err)
		}
		_, findings := archive.Read(b.Objects())
		assertHasFinding(t, findings, archive.FindingInvalidCommit)
	})

	t.Run("wal_lsn_bounds_and_missing_tail", func(t *testing.T) {
		bBounds := archivetest.New(mustDBID(t, 89))
		h1 := mustStart(t, bBounds, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		m1 := mustBase(t, bBounds, h1, 1, metaShard, 1, 100, backupfmt.Place{History: 1, Seq: 1}, "m1")
		encBounds, err := archivetest.EncodeWALFrames([]archivetest.WALFrameSpec{walFrame(3, 100, "wrong-lsn")})
		if err != nil {
			t.Fatal(err)
		}
		mustCommit(t, bBounds, h1, backupfmt.Commit{
			Place:      backupfmt.Place{History: 1, Seq: 1},
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 3}},
			WAL: []backupfmt.CommitWAL{{
				ShardID:  metaShard,
				FirstLSN: 2,
				LastLSN:  2,
				Payload:  backupfmt.InlineWAL{Frames: encBounds},
			}},
			Bases: backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
		})
		_, findings := archive.Read(bBounds.Objects())
		assertHasFinding(t, findings, archive.FindingInvalidWAL)

		bTail := archivetest.New(mustDBID(t, 90))
		th1 := mustStart(t, bTail, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		tm1 := mustBase(t, bTail, th1, 1, metaShard, 1, 100, backupfmt.Place{History: 1, Seq: 1}, "m1")
		encTail, err := archivetest.EncodeWALFrames([]archivetest.WALFrameSpec{walFrame(2, 100, "only-2")})
		if err != nil {
			t.Fatal(err)
		}
		mustCommit(t, bTail, th1, backupfmt.Commit{
			Place:      backupfmt.Place{History: 1, Seq: 1},
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 3}},
			WAL: []backupfmt.CommitWAL{{
				ShardID:  metaShard,
				FirstLSN: 2,
				LastLSN:  3,
				Payload:  backupfmt.InlineWAL{Frames: encTail},
			}},
			Bases: backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{tm1}}},
		})
		_, findings = archive.Read(bTail.Objects())
		assertHasFinding(t, findings, archive.FindingInvalidWAL)
	})

	t.Run("history_number_mismatch", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 91))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		mustStart(t, b, 2, 3, 2, opt.Some(backupfmt.Cut{
			History:  h1,
			Seq:      1,
			CommitID: backupfmt.CommitIDOf([]byte("c1")),
			ToTime:   100,
		}), opt.None[backupfmt.Floor](), 200)
		d, findings := archive.Read(b.Objects())
		if d.IsSome() {
			t.Fatal("expected None for mismatched history number")
		}
		assertHasFinding(t, findings, archive.FindingInvalidLog)
	})

	t.Run("unknown_parent_of_cut", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 92))
		mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		wrongParent := backupfmt.HistoryRef{Index: 1, ID: mustHistID(t, 0x55)}
		mustStart(t, b, 2, 2, 2, opt.Some(backupfmt.Cut{
			History:  wrongParent,
			Seq:      1,
			CommitID: backupfmt.CommitIDOf([]byte("c1")),
			ToTime:   100,
		}), opt.None[backupfmt.Floor](), 200)
		d, findings := archive.Read(b.Objects())
		if d.IsSome() {
			t.Fatal("expected None for unknown parent history in cut")
		}
		assertHasFinding(t, findings, archive.FindingInvalidLog)
	})

	t.Run("close_item_wrong_identity", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 93))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		mustClose(t, b, 2, 2, h1, backupfmt.Floor{
			Closed:     backupfmt.Place{History: 1, Seq: 1},
			Oldest:     backupfmt.Place{History: 1, Seq: 1},
			OldestTime: 100,
		}, 200)
		d, findings := archive.Read(b.Objects())
		if d.IsSome() {
			t.Fatal("expected None for close item with wrong identity")
		}
		assertHasFinding(t, findings, archive.FindingInvalidLog)
	})

	t.Run("multi_shard_max_base_time_not_first_shard", func(t *testing.T) {
		build := func(withFloor bool, oldestTime backupfmt.UnixNanos) map[string][]byte {
			b := archivetest.New(mustDBID(t, 94))
			h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
			p1 := backupfmt.Place{History: 1, Seq: 1}
			m := mustBase(t, b, h1, 1, metaShard, 1, 120, p1, "m")
			g := mustBase(t, b, h1, 1, globalShard, 1, 150, p1, "g")
			mustCommit(t, b, h1, backupfmt.Commit{
				Place:      p1,
				BootSeq:    1,
				CutTime:    200,
				Restorable: true,
				Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}, {ShardID: globalShard, LSN: 1}},
				Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m, g}}},
			})
			if withFloor {
				mustClose(t, b, 2, 1, h1, backupfmt.Floor{Closed: p1, Oldest: p1, OldestTime: oldestTime}, 200)
			}
			return b.Objects()
		}

		dNoFloor := mustReadClean(t, build(false, 0))
		rng, ok := dNoFloor.Restorable().Get()
		if !ok || rng.First != 150 || rng.Last != 200 {
			t.Fatalf("no-floor Restorable = %+v (ok=%t), want [150, 200]", rng, ok)
		}
		assertRestorableMatchesAt(t, dNoFloor, 110, 210)

		dFloor := mustReadClean(t, build(true, 150))
		assertRestorableMatchesAt(t, dFloor, 110, 210)
		_, findings := archive.Read(build(true, 120))
		assertHasFinding(t, findings, archive.FindingOldestTimeMismatch)
	})
}

func mustProcessID(t *testing.T, b *archivetest.Builder) backupfmt.ProcessID {
	t.Helper()
	pid, err := b.NextProcessID()
	if err != nil {
		t.Fatal(err)
	}
	return pid
}

func mustNonce(t *testing.T, b *archivetest.Builder) backupfmt.CommitNonce {
	t.Helper()
	n, err := b.NextNonce()
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// endFor returns a shard end that the reader computes as restorable or not over
// a base at LSN 1: an end past the base needs WAL that no commit holds.
func endFor(restorable bool) []backupfmt.ShardEnd {
	lsn := logentry.LSN(1)
	if !restorable {
		lsn = 2
	}
	return []backupfmt.ShardEnd{{ShardID: metaShard, LSN: lsn}}
}

// sameCutTakeovers builds a history at cutTime and one takeover per further
// verdict, each cutting its parent at cutTime and committing at cutTime.
func sameCutTakeovers(t *testing.T, cutTime backupfmt.UnixNanos, verdicts ...bool) archive.Destination {
	t.Helper()
	b := archivetest.New(mustDBID(t, 95))
	var parent opt.Val[backupfmt.Cut]
	for i, restorable := range verdicts {
		n := byte(i + 1)
		h := mustStart(t, b, backupfmt.LogIndex(n), ids.HistoryNumber(n), n, parent, opt.None[backupfmt.Floor](), cutTime)
		place := backupfmt.Place{History: backupfmt.LogIndex(n), Seq: 1}
		m := mustBase(t, b, h, 1, metaShard, 1, cutTime, place, "m")
		_, cid := mustCommit(t, b, h, backupfmt.Commit{
			Place:      place,
			BootSeq:    1,
			CutTime:    cutTime,
			Restorable: restorable,
			Ends:       endFor(restorable),
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m}}},
		})
		parent = opt.Some(backupfmt.Cut{History: h, Seq: 1, CommitID: cid, ToTime: cutTime})
	}
	return mustReadClean(t, b.Objects())
}

func TestRestorableTakeoverCommitOwnsItsCutTime(t *testing.T) {
	cases := []struct {
		name     string
		verdicts []bool
	}{
		{"child_restorable", []bool{false, true}},
		{"parent_restorable", []bool{true, false}},
		{"chain_last_restorable", []bool{false, false, true}},
		{"chain_middle_restorable", []bool{false, true, false}},
		{"chain_first_restorable", []bool{true, false, false}},
	}
	for _, tc := range cases {
		for _, cutTime := range []backupfmt.UnixNanos{math.MinInt64, 200} {
			t.Run(fmt.Sprintf("%s_at_%d", tc.name, cutTime), func(t *testing.T) {
				d := sameCutTakeovers(t, cutTime, tc.verdicts...)
				lo := cutTime
				if lo > math.MinInt64 {
					lo--
				}
				assertRestorableMatchesAt(t, d, lo, cutTime+1)
				if got := d.Restorable().IsSome(); got != tc.verdicts[len(tc.verdicts)-1] {
					t.Fatalf("Restorable = %+v, want the newest history's verdict", d.Restorable())
				}
			})
		}
	}
}

// A parent whose first interval the takeover empties must not lend its later
// commits a range.
func TestRestorableShadowedParentCommits(t *testing.T) {
	b := archivetest.New(mustDBID(t, 96))
	h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
	p1 := backupfmt.Place{History: 1, Seq: 1}
	m1 := mustBase(t, b, h1, 1, metaShard, 1, 100, p1, "m1")
	_, c1 := mustCommit(t, b, h1, backupfmt.Commit{
		Place:      p1,
		BootSeq:    1,
		CutTime:    100,
		Restorable: true,
		Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
		Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
	})
	_, c2 := mustCommit(t, b, h1, backupfmt.Commit{
		Place:            backupfmt.Place{History: 1, Seq: 2},
		PreviousCommitID: opt.Some(c1),
		BootSeq:          1,
		CutTime:          100,
		Restorable:       true,
		Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
		Bases:            backupfmt.BasesAt{Seq: 1},
	})
	h2 := mustStart(t, b, 2, 2, 2, opt.Some(backupfmt.Cut{History: h1, Seq: 2, CommitID: c2, ToTime: 100}), opt.None[backupfmt.Floor](), 200)
	p2 := backupfmt.Place{History: 2, Seq: 1}
	m2 := mustBase(t, b, h2, 1, metaShard, 1, 100, p2, "m2")
	mustCommit(t, b, h2, backupfmt.Commit{
		Place:      p2,
		BootSeq:    1,
		CutTime:    100,
		Restorable: true,
		Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
		Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m2}}},
	})
	d := mustReadClean(t, b.Objects())
	assertRestorableMatchesAt(t, d, 0, 101)
}

func TestRestorableCommitsAtMaxCutTime(t *testing.T) {
	for _, first := range []bool{true, false} {
		b := archivetest.New(mustDBID(t, 97))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		p1 := backupfmt.Place{History: 1, Seq: 1}
		m1 := mustBase(t, b, h1, 1, metaShard, 1, 100, p1, "m1")
		_, c1 := mustCommit(t, b, h1, backupfmt.Commit{
			Place:      p1,
			BootSeq:    1,
			CutTime:    math.MaxInt64,
			Restorable: first,
			Ends:       endFor(first),
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
		})
		// Both ends of the second commit are LSN 2: a base at LSN 2 makes it
		// restorable, and the base at LSN 1 does not.
		var bases backupfmt.CommitBases = backupfmt.BasesAt{Seq: 1}
		if !first {
			m2 := mustBase(t, b, h1, 1, metaShard, 2, 100, p1, "m2")
			bases = backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m2}}}
		}
		mustCommit(t, b, h1, backupfmt.Commit{
			Place:            backupfmt.Place{History: 1, Seq: 2},
			PreviousCommitID: opt.Some(c1),
			BootSeq:          1,
			CutTime:          math.MaxInt64,
			Restorable:       !first,
			Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 2}},
			Bases:            bases,
		})
		d := mustReadClean(t, b.Objects())
		assertRestorableMatchesAt(t, d, math.MaxInt64-2, math.MaxInt64)
		rng, ok := d.Restorable().Get()
		if ok != first || (ok && (rng.First != 100 || rng.Last != math.MaxInt64 || len(rng.Gaps) != 0)) {
			t.Fatalf("first=%t: Restorable = %+v (ok=%t)", first, rng, ok)
		}
	}
}

// Each case breaks one bound of a WAL chunk. The frames read show where the
// reader stopped, because a short chunk also reports a finding on its own.
func TestWALFrameOutsideDeclaredRange(t *testing.T) {
	cases := []struct {
		name    string
		frames  []logentry.LSN
		lastLSN logentry.LSN
		want    []logentry.LSN
	}{
		{"inner_gap", []logentry.LSN{2, 4}, 4, []logentry.LSN{2}},
		{"past_last_lsn", []logentry.LSN{2, 3, 4}, 3, []logentry.LSN{2, 3}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := archivetest.New(mustDBID(t, 98))
			h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
			p1 := backupfmt.Place{History: 1, Seq: 1}
			m1 := mustBase(t, b, h1, 1, metaShard, 1, 100, p1, "m1")
			specs := make([]archivetest.WALFrameSpec, 0, len(tc.frames))
			for _, lsn := range tc.frames {
				specs = append(specs, walFrame(lsn, 100, "e"))
			}
			wal := mustInlineWAL(t, metaShard, specs...)
			wal.LastLSN = tc.lastLSN
			mustCommit(t, b, h1, backupfmt.Commit{
				Place:      p1,
				BootSeq:    1,
				CutTime:    100,
				Restorable: true,
				Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 4}},
				WAL:        []backupfmt.CommitWAL{wal},
				Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
			})
			dOpt, findings := archive.Read(b.Objects())
			assertHasFinding(t, findings, archive.FindingInvalidWAL)
			d, ok := dOpt.Get()
			if !ok {
				t.Fatal("expected Destination with findings")
			}
			res, ok := d.At(100).(archive.NotRestorable)
			if !ok {
				t.Fatalf("At(100) = %#v, want NotRestorable", d.At(100))
			}
			var got []logentry.LSN
			for _, f := range res.Commit.Frames {
				got = append(got, f.Frame.Meta.LSN)
			}
			if !slices.Equal(got, tc.want) {
				t.Fatalf("read LSNs = %v, want %v (findings %v)", got, tc.want, findings)
			}
		})
	}
}

// The second takeover commits before the first commit of its parent, so it owns
// those times in the root history too.
func TestRestorableLaterTakeoverOwnsAllOlderHistories(t *testing.T) {
	b := archivetest.New(mustDBID(t, 99))
	var parent opt.Val[backupfmt.Cut]
	for i, step := range []struct {
		cutTime, toTime backupfmt.UnixNanos
		restorable      bool
	}{
		{cutTime: 180, toTime: 180, restorable: true},
		{cutTime: 200, toTime: 150, restorable: true},
		{cutTime: 150, toTime: 150, restorable: false},
	} {
		n := byte(i + 1)
		h := mustStart(t, b, backupfmt.LogIndex(n), ids.HistoryNumber(n), n, parent, opt.None[backupfmt.Floor](), 300)
		place := backupfmt.Place{History: backupfmt.LogIndex(n), Seq: 1}
		m := mustBase(t, b, h, 1, metaShard, 1, 100, place, "m")
		_, cid := mustCommit(t, b, h, backupfmt.Commit{
			Place:      place,
			BootSeq:    1,
			CutTime:    step.cutTime,
			Restorable: step.restorable,
			Ends:       endFor(step.restorable),
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m}}},
		})
		parent = opt.Some(backupfmt.Cut{History: h, Seq: 1, CommitID: cid, ToTime: step.toTime})
	}
	d := mustReadClean(t, b.Objects())
	assertRestorableMatchesAt(t, d, 90, 210)
}

func makeForeignLogItem(t *testing.T, b *archivetest.Builder, dest backupfmt.DestinationID, idx backupfmt.LogIndex, num ids.HistoryNumber, cur backupfmt.HistoryRef, at backupfmt.UnixNanos) backupfmt.ObjectKey {
	t.Helper()
	itemID, err := b.NextItemID()
	if err != nil {
		t.Fatal(err)
	}
	ident, err := ids.NewDatabaseHistory(b.DBID(), num, cur.ID)
	if err != nil {
		t.Fatal(err)
	}
	k, err := b.PutLogItemFor(dest, idx, backupfmt.CloseItem{
		Version:   backupfmt.LogItemVersion,
		ID:        itemID,
		WrittenAt: at,
		Identity:  ident,
		Current:   cur,
		Floor: backupfmt.Floor{
			Closed:     backupfmt.Place{History: 1, Seq: 1},
			Oldest:     backupfmt.Place{History: 1, Seq: 1},
			OldestTime: 100,
		},
		Retention: 3600,
	})
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func assertSameRestorable(t *testing.T, got, want opt.Val[archive.RestorableRange]) {
	t.Helper()
	g, gOK := got.Get()
	w, wOK := want.Get()
	if gOK != wOK || g.First != w.First || g.Last != w.Last || !slices.Equal(g.Gaps, w.Gaps) {
		t.Fatalf("Restorable changed: got %+v (ok=%t), want %+v (ok=%t)", g, gOK, w, wOK)
	}
}

func TestForeignDestinationObjectsAndCrossReferences(t *testing.T) {
	t.Run("foreign_log_items_middle_and_next_free", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 100))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		p1 := backupfmt.Place{History: 1, Seq: 1}
		m1 := mustBase(t, b, h1, 1, metaShard, 1, 100, p1, "m1")
		_, cid1 := mustCommit(t, b, h1, backupfmt.Commit{
			Place:      p1,
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
		})
		mustClose(t, b, 2, 1, h1, backupfmt.Floor{Closed: p1, Oldest: p1, OldestTime: 100}, 150)
		h2 := mustStart(t, b, 3, 2, 2,
			opt.Some(backupfmt.Cut{History: h1, Seq: 1, CommitID: cid1, ToTime: 100}),
			opt.Some(backupfmt.Floor{Closed: backupfmt.Place{History: 3, Seq: 1}, Oldest: backupfmt.Place{History: 3, Seq: 1}, OldestTime: 200}),
			200,
		)
		m2 := mustBase(t, b, h2, 1, metaShard, 1, 200, backupfmt.Place{History: 3, Seq: 1}, "m2")
		mustCommit(t, b, h2, backupfmt.Commit{
			Place:      backupfmt.Place{History: 3, Seq: 1},
			BootSeq:    1,
			CutTime:    200,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m2}}},
		})
		baseDest := mustReadClean(t, b.Objects())

		otherDest := mustDestID(t, 0x55)
		midKey := makeForeignLogItem(t, b, otherDest, 2, 1, h1, 160)
		nextKey := makeForeignLogItem(t, b, otherDest, 4, 2, h2, 250)

		d := mustReadClean(t, b.Objects())
		if d.DestinationID() != mustBuilderDest(t, b) {
			t.Fatalf("DestinationID = %s, want %s", d.DestinationID(), mustBuilderDest(t, b))
		}
		if d.LogLen() != baseDest.LogLen() || d.CurrentHistory() != baseDest.CurrentHistory() || d.Identity() != baseDest.Identity() {
			t.Fatalf("log state changed: got len=%d cur=%v id=%v, want len=%d cur=%v id=%v",
				d.LogLen(), d.CurrentHistory(), d.Identity(),
				baseDest.LogLen(), baseDest.CurrentHistory(), baseDest.Identity())
		}
		if !slices.Equal(d.Histories(), baseDest.Histories()) {
			t.Fatalf("histories changed: got %+v, want %+v", d.Histories(), baseDest.Histories())
		}
		if len(d.OpenCommits()) != len(baseDest.OpenCommits()) {
			t.Fatalf("commits changed: got %d, want %d", len(d.OpenCommits()), len(baseDest.OpenCommits()))
		}
		assertSameRestorable(t, d.Restorable(), baseDest.Restorable())
		unused := d.Unused()
		for _, want := range []string{midKey.String(), nextKey.String()} {
			if !slices.Contains(unused, want) {
				t.Errorf("Unused missing foreign log item %q; got %v", want, unused)
			}
		}
	})

	t.Run("foreign_log_item_missing_local_entry_is_gap", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 101))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		otherDest := mustDestID(t, 0x56)
		makeForeignLogItem(t, b, otherDest, 2, 1, h1, 150)
		mustClose(t, b, 3, 1, h1, backupfmt.Floor{
			Closed:     backupfmt.Place{History: 1, Seq: 1},
			Oldest:     backupfmt.Place{History: 1, Seq: 1},
			OldestTime: 100,
		}, 200)
		d, findings := archive.Read(b.Objects())
		if d.IsSome() {
			t.Fatal("expected None when only foreign log item fills index 2")
		}
		assertHasFinding(t, findings, archive.FindingInvalidLog)
	})

	t.Run("foreign_history_objects_same_db_and_history_id", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 102))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		p1 := backupfmt.Place{History: 1, Seq: 1}
		m1 := mustBase(t, b, h1, 1, metaShard, 1, 100, p1, "m1")
		_, cid1 := mustCommit(t, b, h1, backupfmt.Commit{
			Place:      p1,
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
		})
		baseDest := mustReadClean(t, b.Objects())

		otherDest := mustDestID(t, 0x66)
		fFile, err := b.PutBaseFileFor(otherDest, h1, 1, metaShard, archivetest.FileSpec{Path: "state.sst", Data: []byte("foreign-file")})
		if err != nil {
			t.Fatal(err)
		}
		fFileKey, ok := fFile.Object.Get()
		if !ok {
			t.Fatal("foreign base file missing object key")
		}
		fBase, err := b.PutBaseWithFilesFor(otherDest, h1, 1, metaShard, 1, 100, p1, []backupfmt.BaseFile{fFile}, 100)
		if err != nil {
			t.Fatal(err)
		}
		fWALKey, err := b.PutWALObjectFor(otherDest, h1, 2, 1, []archivetest.WALFrameSpec{walFrame(2, 150, "foreign-wal")})
		if err != nil {
			t.Fatal(err)
		}
		fCommitKey, _, err := b.PutCommitFor(otherDest, h1, backupfmt.Commit{
			Place:            backupfmt.Place{History: 1, Seq: 2},
			PreviousCommitID: opt.Some(cid1),
			BootSeq:          1,
			CutTime:          200,
			Restorable:       true,
			Ends:             []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 2}},
			WAL:              []backupfmt.CommitWAL{{ShardID: metaShard, FirstLSN: 2, LastLSN: 2, Payload: backupfmt.ObjectWAL{Key: fWALKey}}},
			Bases:            backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{fBase}}},
		})
		if err != nil {
			t.Fatal(err)
		}
		fCommit1Key, _, err := b.PutCommitFor(otherDest, h1, backupfmt.Commit{
			Place:      p1,
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{fBase}}},
		})
		if err != nil {
			t.Fatal(err)
		}

		d := mustReadClean(t, b.Objects())
		if len(d.OpenCommits()) != 1 || d.OpenCommits()[0].ID != cid1 {
			t.Fatalf("OpenCommits changed: got %+v, want only %s", d.OpenCommits(), cid1)
		}
		assertSameRestorable(t, d.Restorable(), baseDest.Restorable())
		unused := d.Unused()
		for _, want := range []string{fFileKey.String(), fBase.Manifest.String(), fWALKey.String(), fCommitKey.String(), fCommit1Key.String()} {
			if !slices.Contains(unused, want) {
				t.Errorf("Unused missing foreign h/ object %q; got %v", want, unused)
			}
		}
	})

	t.Run("commit_referencing_foreign_wal", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 103))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		otherDest := mustDestID(t, 0x77)
		fWALKey, err := b.PutWALObjectFor(otherDest, h1, 1, 1, []archivetest.WALFrameSpec{walFrame(2, 100, "foreign-wal")})
		if err != nil {
			t.Fatal(err)
		}
		mustCommit(t, b, h1, backupfmt.Commit{
			Place:      backupfmt.Place{History: 1, Seq: 1},
			BootSeq:    1,
			CutTime:    100,
			Restorable: false,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 2}},
			WAL: []backupfmt.CommitWAL{{
				ShardID:  metaShard,
				FirstLSN: 2,
				LastLSN:  2,
				Payload:  backupfmt.ObjectWAL{Key: fWALKey},
			}},
			Bases: backupfmt.NoBases{},
		})
		dOpt, findings := archive.Read(b.Objects())
		assertHasFinding(t, findings, archive.FindingInvalidWAL)
		d, ok := dOpt.Get()
		if !ok || !slices.Contains(d.Unused(), fWALKey.String()) {
			t.Fatalf("foreign WAL %q must stay in Unused, got ok=%t unused=%v", fWALKey.String(), ok, d.Unused())
		}
	})

	t.Run("commit_referencing_foreign_manifest", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 104))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		p1 := backupfmt.Place{History: 1, Seq: 1}
		otherDest := mustDestID(t, 0x88)
		fBase, err := b.PutBaseFor(otherDest, h1, 1, metaShard, 1, 100, p1, []archivetest.FileSpec{{Path: "state.sst", Data: []byte("foreign")}}, 100)
		if err != nil {
			t.Fatal(err)
		}
		mustCommit(t, b, h1, backupfmt.Commit{
			Place:      p1,
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{fBase}}},
		})
		dOpt, findings := archive.Read(b.Objects())
		assertHasFinding(t, findings, archive.FindingInvalidManifest)
		d, ok := dOpt.Get()
		if !ok || !slices.Contains(d.Unused(), fBase.Manifest.String()) {
			t.Fatalf("foreign manifest %q must stay in Unused, got ok=%t unused=%v", fBase.Manifest.String(), ok, d.Unused())
		}
	})

	t.Run("manifest_referencing_foreign_base_file", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 105))
		h1 := mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		p1 := backupfmt.Place{History: 1, Seq: 1}
		otherDest := mustDestID(t, 0x99)
		fFile, err := b.PutBaseFileFor(otherDest, h1, 1, metaShard, archivetest.FileSpec{Path: "state.sst", Data: []byte("foreign-blob")})
		if err != nil {
			t.Fatal(err)
		}
		fFileKey, ok := fFile.Object.Get()
		if !ok {
			t.Fatal("foreign base file missing object key")
		}
		m1, err := b.PutBaseWithFiles(h1, 1, metaShard, 1, 100, p1, []backupfmt.BaseFile{fFile}, 100)
		if err != nil {
			t.Fatal(err)
		}
		mustCommit(t, b, h1, backupfmt.Commit{
			Place:      p1,
			BootSeq:    1,
			CutTime:    100,
			Restorable: true,
			Ends:       []backupfmt.ShardEnd{{ShardID: metaShard, LSN: 1}},
			Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{m1}}},
		})
		dOpt, findings := archive.Read(b.Objects())
		assertHasFinding(t, findings, archive.FindingBaseFile)
		d, ok := dOpt.Get()
		if !ok || !slices.Contains(d.Unused(), fFileKey.String()) {
			t.Fatalf("foreign base file %q must stay in Unused, got ok=%t unused=%v", fFileKey.String(), ok, d.Unused())
		}
	})

	t.Run("corrupt_log_item_payload", func(t *testing.T) {
		b := archivetest.New(mustDBID(t, 106))
		mustStart(t, b, 1, 1, 1, opt.None[backupfmt.Cut](), opt.None[backupfmt.Floor](), 100)
		k2, err := backupfmt.ItemKey(2, mustBuilderDest(t, b))
		if err != nil {
			t.Fatal(err)
		}
		if err := b.PutEnvelope(k2.String(), []byte("not-a-log-item")); err != nil {
			t.Fatal(err)
		}
		d, findings := archive.Read(b.Objects())
		if d.IsSome() {
			t.Fatal("expected None for corrupt log item payload")
		}
		assertHasFinding(t, findings, archive.FindingInvalidLog)
	})
}
