package backup

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"hash/crc32"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/backup/internal/ledger"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/opt"
)

// plantedHistory holds a hand-constructed history (draft or published start)
// built with backupfmt codecs for testing takeover and multi-history retention.
type plantedHistory struct {
	dest     backupfmt.DestinationID
	identity ids.DatabaseHistory
	hist     backupfmt.HistoryRef
	host     *fakeHost
	commit1  ledger.Commit
	start    opt.Val[backupfmt.KnownItem]
	objects  []backupfmt.ObjectKey
}

// truncatedHost returns a copy of src whose WAL entries stop at cutTime and
// whose held checkpoints match those entries.
func truncatedHost(t *testing.T, src *fakeHost, newDH ids.DatabaseHistory, cutTime time.Time) *fakeHost {
	t.Helper()
	cp := src.dataDirCopy()
	cp.history = newDH
	cp.kept = opt.None[[]byte]()
	for shard, list := range cp.entries {
		cp.entries[shard] = slices.DeleteFunc(list, func(e walEntry) bool {
			entry, err := logentry.DecodeEntry(e.lsn, e.data)
			if err != nil {
				t.Fatal(err)
			}
			return entry.LeaderTime.Time().After(cutTime)
		})
		cp.heldTime[shard] = time.Time{}
		if rem := cp.entries[shard]; len(rem) > 0 {
			entry, err := logentry.DecodeEntry(rem[len(rem)-1].lsn, rem[len(rem)-1].data)
			if err != nil {
				t.Fatal(err)
			}
			cp.heldTime[shard] = entry.LeaderTime.Time()
		}
	}
	cp.checkpoint(t, cp.shards...)
	cp.clk = newFakeClock(cutTime)
	return cp
}

func makeHistoryID(t *testing.T, tag byte) ids.HistoryID {
	t.Helper()
	var b [ids.HistoryIDSize]byte
	b[0] = tag
	id, err := ids.HistoryIDFromBytes(b[:])
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func makeItemID(t *testing.T, tag byte) backupfmt.ItemID {
	t.Helper()
	var b [backupfmt.ItemIDSize]byte
	b[0] = tag
	id, err := backupfmt.ItemIDFromBytes(b[:])
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func wrapPayload(t *testing.T, dbID ids.DatabaseID, payload []byte) []byte {
	t.Helper()
	env, err := backupfmt.EncodeEnvelope(dbID, payload)
	if err != nil {
		t.Fatal(err)
	}
	return env
}

func putObject(t *testing.T, store objstore.Store, key backupfmt.ObjectKey, data []byte) {
	t.Helper()
	if err := store.PutExclusive(t.Context(), key, data); err != nil {
		t.Fatalf("put %s: %v", key, err)
	}
}

func writeLogItem(t *testing.T, store objstore.Store, dest backupfmt.DestinationID, index backupfmt.LogIndex, item backupfmt.Item) backupfmt.KnownItem {
	t.Helper()
	payload, err := backupfmt.EncodeLogItem(item)
	if err != nil {
		t.Fatal(err)
	}
	key, err := backupfmt.ItemKey(index, dest)
	if err != nil {
		t.Fatal(err)
	}
	putObject(t, store, key, wrapPayload(t, item.ItemIdentity().DatabaseID(), payload))
	return backupfmt.KnownItem{Index: index, Item: item}
}

func encodeTestRecord(t *testing.T, rec backupfmt.BackupRecord) []byte {
	t.Helper()
	var dbID ids.DatabaseID
	switch {
	case len(rec.Histories) > 0:
		switch st := rec.Histories[0].State.(type) {
		case backupfmt.KnownLog:
			dbID = st.LastItem.Item.ItemIdentity().DatabaseID()
		case backupfmt.OpenStart:
			dbID = st.Identity.DatabaseID()
		}
	case rec.Source.IsSome():
		src, _ := rec.Source.Get()
		dbID = src.DatabaseID
	case rec.Superseded.IsSome():
		sup, _ := rec.Superseded.Get()
		dbID = sup.Identity.DatabaseID()
	}
	payload, err := backupfmt.EncodeBackupRecord(rec)
	if err != nil {
		t.Fatal(err)
	}
	return wrapPayload(t, dbID, payload)
}

func loadTestRecord(t *testing.T, h *fakeHost) backupfmt.BackupRecord {
	t.Helper()
	raw, ok := h.kept.Get()
	if !ok {
		return backupfmt.BackupRecord{Version: backupfmt.BackupRecordVersion, Takeover: backupfmt.TakeoverNone{}}
	}
	_, payload, err := backupfmt.DecodeEnvelope(raw)
	if err != nil {
		t.Fatal(err)
	}
	rec, err := backupfmt.DecodeBackupRecord(payload)
	if err != nil {
		t.Fatal(err)
	}
	return rec
}

// plantHistory writes a draft (bases + commit 1) under h/<dest>/<index>-<histID>/
// using backupfmt codecs. When publish is true, it also writes the StartItem at
// log/<index>-<dest> and stores the matching KnownLog record into srcHost.
// When reuseFrom is present, manifests reuse matching file objects by SHA-256
// from that parent BaseState.
func plantHistory(
	t *testing.T,
	store objstore.Store,
	dest backupfmt.DestinationID,
	index backupfmt.LogIndex,
	newDH ids.DatabaseHistory,
	cut opt.Val[backupfmt.Cut],
	srcHost *fakeHost,
	bootSeq backupfmt.CommitSeq,
	writtenAt time.Time,
	itemTag byte,
	publish bool,
	reuseFrom opt.Val[backupfmt.BaseState],
	prevFloor opt.Val[backupfmt.Floor],
) plantedHistory {
	t.Helper()
	hist := backupfmt.HistoryRef{Index: index, ID: newDH.HistoryID()}
	reusable := map[ids.ShardID]map[[32]byte]backupfmt.ObjectKey{}
	if baseState, ok := reuseFrom.Get(); ok {
		for _, b := range baseState.Bases {
			m, err := readManifest(t.Context(), store, dest, b.Manifest)
			if err != nil {
				t.Fatal(err)
			}
			bySHA := map[[32]byte]backupfmt.ObjectKey{}
			for _, f := range m.Files {
				if key, has := f.Object.Get(); has {
					bySHA[f.SHA256] = key
				}
			}
			reusable[b.ShardID] = bySHA
		}
	}
	var objSeq backupfmt.ObjectSeq
	var written []backupfmt.ObjectKey
	bases := make([]backupfmt.ShardBase, 0, len(srcHost.shards))
	ends := make([]backupfmt.ShardEnd, 0, len(srcHost.shards))
	var cutTime backupfmt.UnixNanos
	var latestBaseCut backupfmt.UnixNanos
	for i, shard := range srcHost.shards {
		filesMap := srcHost.heldFiles[shard]
		paths := make([]string, 0, len(filesMap))
		for p := range filesMap {
			paths = append(paths, p)
		}
		slices.Sort(paths)
		mFiles := make([]backupfmt.BaseFile, 0, len(paths))
		var liveBytes uint64
		for _, p := range paths {
			data := filesMap[p]
			sum := sha256.Sum256(data)
			crc := crc32.Checksum(data, crc32cTable)
			liveBytes += uint64(len(data))
			var objKey backupfmt.ObjectKey
			if existing, ok := reusable[shard][sum]; ok {
				objKey = existing
			} else {
				objSeq++
				var err error
				objKey, err = backupfmt.FileKey(dest, hist, bootSeq, shard, objSeq, sum)
				if err != nil {
					t.Fatal(err)
				}
				putObject(t, store, objKey, wrapPayload(t, newDH.DatabaseID(), data))
				written = append(written, objKey)
			}
			mFiles = append(mFiles, backupfmt.BaseFile{
				Path:   p,
				SHA256: sum,
				Size:   uint64(len(data)),
				CRC32C: crc,
				Object: opt.Some(objKey),
			})
		}
		lsn := srcHost.heldLSN[shard]
		ct := backupfmt.UnixNanos(srcHost.heldTime[shard].UTC().UnixNano())
		if i == 0 || ct > latestBaseCut {
			latestBaseCut = ct
		}
		if ct > cutTime {
			cutTime = ct
		}
		manifest := backupfmt.BaseManifest{
			Version:        backupfmt.ManifestVersion,
			DatabaseID:     newDH.DatabaseID(),
			ShardID:        shard,
			CheckpointLSN:  lsn,
			Generation:     backupfmt.BaseGen(index),
			CutTime:        ct,
			CatalogVersion: ids.CatalogVersion(srcHost.heldCat[shard]),
			ShardMapEpoch:  srcHost.epoch,
			Files:          mFiles,
		}
		mBytes, err := backupfmt.EncodeBaseManifest(manifest)
		if err != nil {
			t.Fatal(err)
		}
		mSum := sha256.Sum256(mBytes)
		objSeq++
		mKey, err := backupfmt.FileKey(dest, hist, bootSeq, shard, objSeq, mSum)
		if err != nil {
			t.Fatal(err)
		}
		putObject(t, store, mKey, wrapPayload(t, newDH.DatabaseID(), mBytes))
		written = append(written, mKey)
		bases = append(bases, backupfmt.ShardBase{
			ShardID:       shard,
			CheckpointLSN: lsn,
			CutTime:       ct,
			Manifest:      mKey,
			LiveBytes:     liveBytes,
			WalFrom:       backupfmt.Place{History: index, Seq: 1},
			TakenAt:       backupfmt.UnixNanos(writtenAt.UTC().UnixNano()),
		})
		ends = append(ends, backupfmt.ShardEnd{ShardID: shard, LSN: lsn})
	}
	if c, hasCut := cut.Get(); hasCut && c.ToTime > cutTime {
		cutTime = c.ToTime
	}
	pid, err := backupfmt.NewProcessID(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	nonce, err := backupfmt.NewCommitNonce(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	commit := backupfmt.Commit{
		Version:    backupfmt.CommitVersion,
		Place:      backupfmt.Place{History: index, Seq: 1},
		BootSeq:    bootSeq,
		BootID:     pid,
		CutTime:    cutTime,
		Restorable: true,
		Ends:       ends,
		Bases:      backupfmt.NewBases{State: backupfmt.BaseState{Bases: bases}},
		Nonce:      nonce,
	}
	cPayload, err := backupfmt.EncodeCommit(commit)
	if err != nil {
		t.Fatal(err)
	}
	cID := backupfmt.CommitIDOf(cPayload)
	cKey, err := backupfmt.CommitKey(dest, hist, 1)
	if err != nil {
		t.Fatal(err)
	}
	putObject(t, store, cKey, wrapPayload(t, newDH.DatabaseID(), cPayload))
	written = append(written, cKey)

	out := plantedHistory{
		dest:     dest,
		identity: newDH,
		hist:     hist,
		host:     srcHost,
		commit1:  ledger.Commit{Commit: commit, ID: cID},
		objects:  written,
	}
	if publish {
		fl := prevFloor
		if !cut.IsSome() {
			first := backupfmt.Place{History: index, Seq: 1}
			fl = opt.Some(backupfmt.Floor{Closed: first, Oldest: first, OldestTime: latestBaseCut})
		}
		start := backupfmt.StartItem{
			Version:   backupfmt.LogItemVersion,
			ID:        makeItemID(t, itemTag),
			WrittenAt: backupfmt.UnixNanos(writtenAt.UTC().UnixNano()),
			Identity:  newDH,
			Current:   hist,
			Cut:       cut,
			Floor:     fl,
		}
		known := writeLogItem(t, store, dest, index, start)
		out.start = opt.Some(known)
		rec := backupfmt.BackupRecord{
			Version:  backupfmt.BackupRecordVersion,
			Takeover: backupfmt.TakeoverNone{},
			Histories: []backupfmt.LocalHistory{{
				URL: urlOf(store),
				State: backupfmt.KnownLog{
					DestinationID: dest,
					LastItem:      known,
					LastCommit:    opt.Some(backupfmt.CommitRef{Seq: 1, ID: cID}),
				},
			}},
		}
		srcHost.kept = opt.Some(encodeTestRecord(t, rec))
	}
	return out
}

func currentDest(t *testing.T, store objstore.Reader) (*ledger.History, backupfmt.DestinationID) {
	t.Helper()
	h, err := ledger.ReadHistory(t.Context(), store)
	if err != nil {
		t.Fatal(err)
	}
	return h, h.Destination
}

func cutAtHead(t *testing.T, store objstore.Reader, toTime time.Time) (backupfmt.Cut, backupfmt.BaseState, opt.Val[backupfmt.Floor]) {
	t.Helper()
	h, _ := currentDest(t, store)
	at, ok, err := h.Search(t.Context(), backupfmt.UnixNanos(toTime.UTC().UnixNano()))
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		at, err = h.Head(t.Context())
		if err != nil {
			t.Fatal(err)
		}
	}
	if !at.Commit.Commit.Restorable {
		rest, found, rerr := h.Restorable(t.Context(), at)
		if rerr != nil {
			t.Fatal(rerr)
		}
		if found {
			at = rest
		} else {
			at, err = h.Head(t.Context())
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	st, err := h.State(t.Context(), at)
	if err != nil {
		t.Fatal(err)
	}
	return backupfmt.Cut{
		History:  h.Segments[at.Segment].History,
		Seq:      at.Commit.Commit.Place.Seq,
		CommitID: at.Commit.ID,
		ToTime:   backupfmt.UnixNanos(toTime.UTC().UnixNano()),
	}, st, h.Item.ItemFloor()
}

func makeDH(t *testing.T, dbID ids.DatabaseID, num ids.HistoryNumber, tag byte) ids.DatabaseHistory {
	t.Helper()
	dh, err := ids.NewDatabaseHistory(dbID, num, makeHistoryID(t, tag))
	if err != nil {
		t.Fatal(err)
	}
	return dh
}

func writeFakeClose(t *testing.T, store objstore.Store, dest backupfmt.DestinationID, index backupfmt.LogIndex, own ids.DatabaseHistory, cur backupfmt.HistoryRef, fl backupfmt.Floor, writtenAt time.Time, tag byte) backupfmt.KnownItem {
	t.Helper()
	return writeLogItem(t, store, dest, index, backupfmt.CloseItem{
		Version:   backupfmt.LogItemVersion,
		ID:        makeItemID(t, tag),
		WrittenAt: backupfmt.UnixNanos(writtenAt.UTC().UnixNano()),
		Identity:  own,
		Current:   cur,
		Floor:     fl,
		Retention: backupfmt.DurationNanos(time.Hour),
	})
}

func copyStore(t *testing.T, from *objstore.Mem) *objstore.Mem {
	t.Helper()
	list, err := from.List(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	to := objstore.NewMem()
	for _, o := range list {
		data, err := from.Get(t.Context(), o.Key)
		if err != nil {
			t.Fatal(err)
		}
		putObject(t, to, o.Key, data)
	}
	return to
}

func runGC(t *testing.T, l life) {
	t.Helper()
	l.nextGC = clock.Mono{}
	l.gc = &gcPass{}
	for l.gc != nil {
		if err := l.stepGC(t.Context(), l.now()); err != nil {
			t.Fatalf("stepGC: %v", err)
		}
		l.pass(t)
	}
}

func assertRestoreWindowWorks(t *testing.T, store objstore.Reader) {
	t.Helper()
	r, err := OpenSnapshotReader(t.Context(), store)
	if err != nil {
		t.Fatalf("OpenSnapshotReader: %v", err)
	}
	w := r.Window()
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := restoredAt(t, store, time.Unix(0, int64(w.TMin)).UTC()); err != nil {
		t.Errorf("restore to oldest time %d failed: %v", w.TMin, err)
	}
	if _, err := restoredAt(t, store, time.Unix(0, int64(w.TSafe)).UTC()); err != nil {
		t.Errorf("restore to last time %d failed: %v", w.TSafe, err)
	}
}

func assertExit3ViaHalt(t *testing.T, err error, wantOwn, wantNew uint64) {
	t.Helper()
	var taken *TakenOverError
	if !errors.As(err, &taken) {
		t.Fatalf("err = %T (%v), want *TakenOverError", err, err)
	}
	if uint64(taken.OwnHistory) != wantOwn || uint64(taken.NewHistory) != wantNew {
		t.Fatalf("TakenOverError histories = (%d -> %d), want (%d -> %d)", taken.OwnHistory, taken.NewHistory, wantOwn, wantNew)
	}
	rec := taken.StopRecord()
	if rec.Event() != "backup_superseded" {
		t.Fatalf("stop event = %q, want backup_superseded", rec.Event())
	}
	var gotOwn, gotNew uint64
	for _, f := range rec.Fields() {
		switch f.Key {
		case "history_number":
			gotOwn = f.Value.Uint64()
		case "superseded_by_history":
			gotNew = f.Value.Uint64()
		}
	}
	if gotOwn != wantOwn || gotNew != wantNew {
		t.Fatalf("stop record fields = (%d -> %d), want (%d -> %d)", gotOwn, gotNew, wantOwn, wantNew)
	}
}

func assertSupersededMark(t *testing.T, h *fakeHost, wantID ids.DatabaseHistory, wantBy ids.HistoryNumber) {
	t.Helper()
	rec := loadTestRecord(t, h)
	m, ok := rec.Superseded.Get()
	if !ok {
		t.Fatalf("record has no superseded mark: %+v", rec)
	}
	if m.Identity != wantID || m.ByHistory != wantBy {
		t.Fatalf("superseded mark = %+v, want identity=%v by=%d", m, wantID, wantBy)
	}
}

func assertUnreachableRefused(t *testing.T, h *fakeHost, wantBy ids.HistoryNumber) {
	t.Helper()
	down := objstore.NewMem()
	rec := newRecordingStore(down)
	rec.onAction = func(objstore.Op, opt.Val[backupfmt.ObjectKey]) error { return objstore.ErrUnreachable }
	var logs bytes.Buffer
	s, err := New(Config{Store: rec, URL: "test://down", Retention: time.Hour, Records: NewRecordStore(h), Host: h, Clock: h.clk, Logger: logging.New(&logs, slog.LevelInfo)})
	if err != nil {
		t.Fatal(err)
	}
	err = s.VerifyDestinationAtBoot(t.Context())
	var destErr *DestinationError
	if !errors.As(err, &destErr) {
		t.Fatalf("unreachable boot with mark = %T (%v), want *DestinationError", err, err)
	}
	if !strings.Contains(destErr.Msg, "moved on to history") || !strings.Contains(destErr.Msg, "did not answer") {
		t.Errorf("DestinationError msg = %q, want mention of moved on to history and unanswered destination", destErr.Msg)
	}
	if countEvent(logs.String(), "backup_failing") != 0 {
		t.Errorf("expected no backup_failing when refused for superseded mark: %s", logs.String())
	}
	assertSupersededMark(t, h, h.history, wantBy)
}

func TestOldServerStopsAtLookAfterConflictFirstContactAndGC(t *testing.T) {
	t.Run("at look", func(t *testing.T) {
		store, h := objstore.NewMem(), realHost(t)
		old := startLife(t, store, h)
		h.put(t, tenant, "x", "1")
		old.pass(t)
		cut, st, fl := cutAtHead(t, store, h.clk.WallNow().Time())
		_, dest := currentDest(t, store)
		newDH := makeDH(t, h.history.DatabaseID(), 2, 0x22)
		plantHistory(t, store, dest, 2, newDH, opt.Some(cut), truncatedHost(t, h, newDH, h.clk.WallNow().Time()), 1, h.clk.WallNow().Time(), 0x22, true, opt.Some(st), fl)

		old.nextLook = clock.Mono{}
		_, err := old.Step(t.Context())
		assertExit3ViaHalt(t, err, 1, 2)
		assertSupersededMark(t, h, h.history, 2)
	})

	t.Run("two newer histories reports last number", func(t *testing.T) {
		store, h := objstore.NewMem(), realHost(t)
		old := startLife(t, store, h)
		h.put(t, tenant, "x", "1")
		old.pass(t)
		cut, st, fl := cutAtHead(t, store, h.clk.WallNow().Time())
		_, dest := currentDest(t, store)
		dh2 := makeDH(t, h.history.DatabaseID(), 2, 0x22)
		dh3 := makeDH(t, h.history.DatabaseID(), 3, 0x33)
		plantHistory(t, store, dest, 2, dh2, opt.Some(cut), truncatedHost(t, h, dh2, h.clk.WallNow().Time()), 1, h.clk.WallNow().Time(), 0x22, true, opt.Some(st), fl)
		plantHistory(t, store, dest, 3, dh3, opt.None[backupfmt.Cut](), truncatedHost(t, h, dh3, h.clk.WallNow().Time()), 1, h.clk.WallNow().Time(), 0x33, true, opt.None[backupfmt.BaseState](), fl)

		old.nextLook = clock.Mono{}
		_, err := old.Step(t.Context())
		assertExit3ViaHalt(t, err, 1, 3)
		assertSupersededMark(t, h, h.history, 3)
	})

	t.Run("after backup_history_conflict", func(t *testing.T) {
		s2, h2 := objstore.NewMem(), realHost(t)
		orig := startLife(t, s2, h2)
		other := h2.dataDirCopy()
		otherLife := startLife(t, s2, other)
		h2.put(t, tenant, "x", "orig")
		orig.pass(t)
		if orig.haltedWith() != opt.Some(HaltHistoryConflict) {
			t.Fatalf("expected orig HaltHistoryConflict, got %v (other=%v)", orig.haltedWith(), otherLife.haltedWith())
		}
		cut, st, fl := cutAtHead(t, s2, other.clk.WallNow().Time())
		_, dest := currentDest(t, s2)
		newDH := makeDH(t, h2.history.DatabaseID(), 2, 0x44)
		plantHistory(t, s2, dest, 2, newDH, opt.Some(cut), truncatedHost(t, other, newDH, other.clk.WallNow().Time()), 1, other.clk.WallNow().Time(), 0x44, true, opt.Some(st), fl)

		_, err := orig.Step(t.Context())
		assertExit3ViaHalt(t, err, 1, 2)
		assertSupersededMark(t, h2, h2.history, 2)
	})

	t.Run("at first contact", func(t *testing.T) {
		store, h := objstore.NewMem(), realHost(t)
		startLife(t, store, h)
		cut, st, fl := cutAtHead(t, store, h.clk.WallNow().Time())
		_, dest := currentDest(t, store)
		newDH := makeDH(t, h.history.DatabaseID(), 2, 0x55)
		plantHistory(t, store, dest, 2, newDH, opt.Some(cut), truncatedHost(t, h, newDH, h.clk.WallNow().Time()), 1, h.clk.WallNow().Time(), 0x55, true, opt.Some(st), fl)

		var down atomic.Bool
		down.Store(true)
		rec := newRecordingStore(store)
		rec.onAction = func(objstore.Op, opt.Val[backupfmt.ObjectKey]) error {
			if down.Load() {
				return objstore.ErrUnreachable
			}
			return nil
		}
		var logs bytes.Buffer
		s, err := New(Config{Store: rec, URL: urlOf(store), Retention: time.Hour, Records: NewRecordStore(h), Host: h, Clock: h.clk, Logger: logging.New(&logs, slog.LevelInfo)})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.VerifyDestinationAtBoot(t.Context()); err != nil {
			t.Fatalf("first unreachable boot refused: %v", err)
		}
		down.Store(false)
		_, err = s.Step(t.Context())
		assertExit3ViaHalt(t, err, 1, 2)
		assertSupersededMark(t, h, h.history, 2)
	})

	t.Run("at GC check when first open commit is gone", func(t *testing.T) {
		store, h := objstore.NewMem(), realHost(t)
		old := startLife(t, store, h)
		lh, dest := currentDest(t, store)
		c1Key, err := backupfmt.CommitKey(dest, lh.Segments[0].History, 1)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Delete(t.Context(), c1Key); err != nil {
			t.Fatal(err)
		}
		newDH := makeDH(t, h.history.DatabaseID(), 2, 0x66)
		plantHistory(t, store, dest, 2, newDH, opt.None[backupfmt.Cut](), truncatedHost(t, h, newDH, h.clk.WallNow().Time()), 1, h.clk.WallNow().Time(), 0x66, true, opt.None[backupfmt.BaseState](), opt.None[backupfmt.Floor]())

		err = old.stepGC(t.Context(), old.now())
		var sup *ledger.SupersededError
		if !errors.As(err, &sup) || sup.Found.Number() != 2 {
			t.Fatalf("stepGC = %T (%v), want *ledger.SupersededError(2)", err, err)
		}
		assertSupersededMark(t, h, h.history, 2)
	})
}

func TestRefusedStartExits3AndWritesNothing(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	startLife(t, store, h)
	cut, st, fl := cutAtHead(t, store, h.clk.WallNow().Time())
	_, dest := currentDest(t, store)
	newDH := makeDH(t, h.history.DatabaseID(), 2, 0x22)
	plantHistory(t, store, dest, 2, newDH, opt.Some(cut), truncatedHost(t, h, newDH, h.clk.WallNow().Time()), 1, h.clk.WallNow().Time(), 0x22, true, opt.Some(st), fl)
	if err := store.Delete(t.Context(), backupfmt.CreateCheckKey()); err != nil {
		t.Fatal(err)
	}
	before := allObjects(t, store)
	l := newLife(t, store, h)
	err := l.VerifyDestinationAtBoot(t.Context())
	var destErr *DestinationError
	if !errors.As(err, &destErr) {
		t.Fatalf("VerifyDestinationAtBoot = %T (%v), want *DestinationError", err, err)
	}
	if !strings.Contains(destErr.Msg, "history 1") || !strings.Contains(destErr.Msg, "history 2") {
		t.Errorf("msg = %q, want both history 1 and history 2", destErr.Msg)
	}
	if countEvent(l.logs.String(), "backup_superseded") != 1 {
		t.Errorf("expected backup_superseded event, logs:\n%s", l.logs.String())
	}
	if after := allObjects(t, store); !maps.Equal(after, before) {
		t.Errorf("refused start changed destination objects: before=%d after=%d", len(before), len(after))
	}
	assertSupersededMark(t, h, h.history, 2)
}

func TestUnreachableAfterSupersededRefusesRestart(t *testing.T) {
	for _, how := range []string{"look", "first_contact", "start", "after_conflict"} {
		t.Run(how, func(t *testing.T) {
			store, h := objstore.NewMem(), realHost(t)
			old := startLife(t, store, h)
			target := h
			var haltedLife life
			writer := h
			if how == "after_conflict" {
				other := h.dataDirCopy()
				_ = startLife(t, store, other)
				h.put(t, tenant, "x", "orig")
				old.pass(t)
				if old.haltedWith() != opt.Some(HaltHistoryConflict) {
					t.Fatalf("expected HaltHistoryConflict, got %v", old.haltedWith())
				}
				haltedLife = old
				writer = other
			}
			cut, st, fl := cutAtHead(t, store, writer.clk.WallNow().Time())
			_, dest := currentDest(t, store)
			newDH := makeDH(t, h.history.DatabaseID(), 2, 0x22)
			plantHistory(t, store, dest, 2, newDH, opt.Some(cut), truncatedHost(t, writer, newDH, writer.clk.WallNow().Time()), 1, writer.clk.WallNow().Time(), 0x22, true, opt.Some(st), fl)

			switch how {
			case "look":
				old.nextLook = clock.Mono{}
				_, err := old.Step(t.Context())
				assertExit3ViaHalt(t, err, 1, 2)
			case "after_conflict":
				_, err := haltedLife.Step(t.Context())
				assertExit3ViaHalt(t, err, 1, 2)
			case "start":
				err := newLife(t, store, target).VerifyDestinationAtBoot(t.Context())
				if _, ok := errors.AsType[*DestinationError](err); !ok {
					t.Fatalf("start = %T (%v), want *DestinationError", err, err)
				}
			case "first_contact":
				var down atomic.Bool
				down.Store(true)
				rec := newRecordingStore(store)
				rec.onAction = func(objstore.Op, opt.Val[backupfmt.ObjectKey]) error {
					if down.Load() {
						return objstore.ErrUnreachable
					}
					return nil
				}
				s, err := New(Config{Store: rec, URL: urlOf(store), Retention: time.Hour, Records: NewRecordStore(target), Host: target, Clock: target.clk})
				if err != nil {
					t.Fatal(err)
				}
				if err := s.VerifyDestinationAtBoot(t.Context()); err != nil {
					t.Fatal(err)
				}
				down.Store(false)
				_, err = s.Step(t.Context())
				assertExit3ViaHalt(t, err, 1, 2)
			}
			assertUnreachableRefused(t, target, 2)
		})
	}
}

func TestSupersededMarkClearsOnlyAfterFullBootAtNewDestination(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	startLife(t, store, h)
	cut, st, fl := cutAtHead(t, store, h.clk.WallNow().Time())
	_, dest := currentDest(t, store)
	newDH := makeDH(t, h.history.DatabaseID(), 2, 0x22)
	plantHistory(t, store, dest, 2, newDH, opt.Some(cut), truncatedHost(t, h, newDH, h.clk.WallNow().Time()), 1, h.clk.WallNow().Time(), 0x22, true, opt.Some(st), fl)
	if err := newLife(t, store, h).VerifyDestinationAtBoot(t.Context()); err == nil {
		t.Fatal("expected start refused")
	}
	assertSupersededMark(t, h, h.history, 2)

	// 1. New empty destination answers nothing.
	assertUnreachableRefused(t, h, 2)

	// 2. Answers reads and create-check, fails create of log/1.
	z := objstore.NewMem()
	rec := newRecordingStore(z)
	rec.onAction = func(op objstore.Op, key opt.Val[backupfmt.ObjectKey]) error {
		k, ok := key.Get()
		if op == objstore.OpPutExclusive && ok && k == backupfmt.FirstItemKey() {
			return objstore.ErrUnreachable
		}
		return nil
	}
	s, err := New(Config{Store: rec, URL: urlOf(z), Retention: time.Hour, Records: NewRecordStore(h), Host: h, Clock: h.clk})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.VerifyDestinationAtBoot(t.Context()); err == nil {
		t.Fatal("expected refusal when log/1 create fails")
	}
	assertSupersededMark(t, h, h.history, 2)
	assertUnreachableRefused(t, h, 2)

	// 3. Stops answering between log/1 and the first commit.
	rec2 := newRecordingStore(z)
	var afterLog1 atomic.Bool
	rec2.onAction = func(op objstore.Op, key opt.Val[backupfmt.ObjectKey]) error {
		if afterLog1.Load() {
			return objstore.ErrUnreachable
		}
		k, ok := key.Get()
		if op == objstore.OpPutExclusive && ok && isCommit(k) {
			afterLog1.Store(true)
			return objstore.ErrUnreachable
		}
		return nil
	}
	s2, err := New(Config{Store: rec2, URL: urlOf(z), Retention: time.Hour, Records: NewRecordStore(h), Host: h, Clock: h.clk})
	if err != nil {
		t.Fatal(err)
	}
	if err := s2.VerifyDestinationAtBoot(t.Context()); err == nil {
		t.Fatal("expected refusal when boot commit fails")
	}
	assertSupersededMark(t, h, h.history, 2)
	assertUnreachableRefused(t, h, 2)

	// 4. Full boot succeeds at Z: mark clears, and a later unreachable start serves.
	if err := newLife(t, z, h).VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatalf("boot at healthy Z failed: %v", err)
	}
	if loadTestRecord(t, h).Superseded.IsSome() {
		t.Fatal("superseded mark was not cleared after successful Boot")
	}
	down := newRecordingStore(z)
	down.onAction = func(objstore.Op, opt.Val[backupfmt.ObjectKey]) error { return objstore.ErrUnreachable }
	sDown, err := New(Config{Store: down, URL: urlOf(z), Retention: time.Hour, Records: NewRecordStore(h), Host: h, Clock: h.clk})
	if err != nil {
		t.Fatal(err)
	}
	if err := sDown.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatalf("later unreachable start after mark cleared refused: %v", err)
	}
}

func TestHealthyServerRefusedAtCopyReturnsToOwnDestination(t *testing.T) {
	t.Run("distinct destination Y", func(t *testing.T) {
		x, h := objstore.NewMem(), realHost(t)
		startLife(t, x, h)
		y := objstore.NewMem()
		yh := h.dataDirCopy()
		yh.kept = opt.None[[]byte]()
		startLife(t, y, yh)
		cut, st, fl := cutAtHead(t, y, yh.clk.WallNow().Time())
		_, yDest := currentDest(t, y)
		newDH := makeDH(t, h.history.DatabaseID(), 2, 0x22)
		plantHistory(t, y, yDest, 2, newDH, opt.Some(cut), truncatedHost(t, yh, newDH, yh.clk.WallNow().Time()), 1, yh.clk.WallNow().Time(), 0x22, true, opt.Some(st), fl)

		if err := newLife(t, y, h).VerifyDestinationAtBoot(t.Context()); err == nil {
			t.Fatal("expected refusal at Y")
		}
		assertSupersededMark(t, h, h.history, 2)
		if err := newLife(t, x, h).VerifyDestinationAtBoot(t.Context()); err != nil {
			t.Fatalf("return to X failed: %v", err)
		}
		if loadTestRecord(t, h).Superseded.IsSome() {
			t.Fatal("mark stayed after returning to X")
		}
		down := newRecordingStore(x)
		down.onAction = func(objstore.Op, opt.Val[backupfmt.ObjectKey]) error { return objstore.ErrUnreachable }
		sDown, err := New(Config{Store: down, URL: urlOf(x), Retention: time.Hour, Records: NewRecordStore(h), Host: h, Clock: h.clk})
		if err != nil {
			t.Fatal(err)
		}
		if err := sDown.VerifyDestinationAtBoot(t.Context()); err != nil {
			t.Fatalf("unreachable start at X after clearing mark refused: %v", err)
		}
	})

	t.Run("copy of X with Close and newer history", func(t *testing.T) {
		x, h := objstore.NewMem(), realHost(t)
		startLife(t, x, h)
		copyX := copyStore(t, x)
		before := loadTestRecord(t, h)
		klBefore := before.Histories[0].State.(backupfmt.KnownLog)

		_, dest := currentDest(t, copyX)
		p := backupfmt.Place{History: 1, Seq: 1}
		writeFakeClose(t, copyX, dest, 2, h.history, backupfmt.HistoryRef{Index: 1, ID: h.history.HistoryID()},
			backupfmt.Floor{Closed: p, Oldest: p, OldestTime: backupfmt.UnixNanos(h.clk.WallNow().Time().UnixNano())}, h.clk.WallNow().Time(), 0x33)
		cut, st, fl := cutAtHead(t, copyX, h.clk.WallNow().Time())
		newDH := makeDH(t, h.history.DatabaseID(), 2, 0x22)
		plantHistory(t, copyX, dest, 3, newDH, opt.Some(cut), truncatedHost(t, h, newDH, h.clk.WallNow().Time()), 1, h.clk.WallNow().Time(), 0x22, true, opt.Some(st), fl)

		if err := newLife(t, copyX, h).VerifyDestinationAtBoot(t.Context()); err == nil {
			t.Fatal("expected refusal at copyX")
		}
		after := loadTestRecord(t, h)
		klAfter := after.Histories[0].State.(backupfmt.KnownLog)
		if klAfter.LastItem.Index != klBefore.LastItem.Index {
			t.Fatalf("refused start saved copyX Close: LastItem.Index = %d, want %d", klAfter.LastItem.Index, klBefore.LastItem.Index)
		}
		assertSupersededMark(t, h, h.history, 2)
		if err := newLife(t, x, h).VerifyDestinationAtBoot(t.Context()); err != nil {
			t.Fatalf("return to X after copyX refusal failed: %v", err)
		}
		if loadTestRecord(t, h).Superseded.IsSome() {
			t.Fatal("mark stayed after returning to X")
		}
	})

	t.Run("read failure between Close and newer history leaves record unchanged", func(t *testing.T) {
		x, h := objstore.NewMem(), realHost(t)
		startLife(t, x, h)
		copyX := copyStore(t, x)
		beforeBytes, _ := h.kept.Get()
		_, dest := currentDest(t, copyX)
		p := backupfmt.Place{History: 1, Seq: 1}
		writeFakeClose(t, copyX, dest, 2, h.history, backupfmt.HistoryRef{Index: 1, ID: h.history.HistoryID()},
			backupfmt.Floor{Closed: p, Oldest: p, OldestTime: backupfmt.UnixNanos(h.clk.WallNow().Time().UnixNano())}, h.clk.WallNow().Time(), 0x33)
		cut, st, fl := cutAtHead(t, copyX, h.clk.WallNow().Time())
		newDH := makeDH(t, h.history.DatabaseID(), 2, 0x22)
		plantHistory(t, copyX, dest, 3, newDH, opt.Some(cut), truncatedHost(t, h, newDH, h.clk.WallNow().Time()), 1, h.clk.WallNow().Time(), 0x22, true, opt.Some(st), fl)

		key3, err := backupfmt.ItemKey(3, dest)
		if err != nil {
			t.Fatal(err)
		}
		rec := newRecordingStore(copyX)
		rec.onAction = func(op objstore.Op, key opt.Val[backupfmt.ObjectKey]) error {
			if k, ok := key.Get(); ok && k == key3 {
				return objstore.ErrUnreachable
			}
			return nil
		}
		s, err := New(Config{Store: rec, URL: urlOf(copyX), Retention: time.Hour, Records: NewRecordStore(h), Host: h, Clock: h.clk})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.VerifyDestinationAtBoot(t.Context()); err != nil {
			t.Fatalf("transient read failure before newer start should not refuse boot: %v", err)
		}
		afterBytes, _ := h.kept.Get()
		if !bytes.Equal(afterBytes, beforeBytes) {
			t.Fatal("record changed when read failed between Close and newer start")
		}
		if err := newLife(t, x, h).VerifyDestinationAtBoot(t.Context()); err != nil {
			t.Fatalf("return to X failed: %v", err)
		}
	})
}

func TestNewerStartFollowedByReadErrorStillMarksAndExits3(t *testing.T) {
	setup := func(t *testing.T) (*objstore.Mem, *fakeHost, life, backupfmt.ObjectKey) {
		store, h := objstore.NewMem(), realHost(t)
		old := startLife(t, store, h)
		cut, st, fl := cutAtHead(t, store, h.clk.WallNow().Time())
		_, dest := currentDest(t, store)
		dh2 := makeDH(t, h.history.DatabaseID(), 2, 0x22)
		dh3 := makeDH(t, h.history.DatabaseID(), 3, 0x33)
		plantHistory(t, store, dest, 2, dh2, opt.Some(cut), truncatedHost(t, h, dh2, h.clk.WallNow().Time()), 1, h.clk.WallNow().Time(), 0x22, true, opt.Some(st), fl)
		plantHistory(t, store, dest, 3, dh3, opt.None[backupfmt.Cut](), truncatedHost(t, h, dh3, h.clk.WallNow().Time()), 1, h.clk.WallNow().Time(), 0x33, true, opt.None[backupfmt.BaseState](), fl)
		key4, err := backupfmt.ItemKey(4, dest)
		if err != nil {
			t.Fatal(err)
		}
		return store, h, old, key4
	}
	t.Run("at start", func(t *testing.T) {
		store, h, _, key4 := setup(t)
		rec := newRecordingStore(store)
		rec.onAction = func(_ objstore.Op, key opt.Val[backupfmt.ObjectKey]) error {
			if k, ok := key.Get(); ok && k == key4 {
				return objstore.ErrUnreachable
			}
			return nil
		}
		s, err := New(Config{Store: rec, URL: urlOf(store), Retention: time.Hour, Records: NewRecordStore(h), Host: h, Clock: h.clk})
		if err != nil {
			t.Fatal(err)
		}
		err = s.VerifyDestinationAtBoot(t.Context())
		var sup *ledger.SupersededError
		if !errors.As(err, &sup) || sup.Found.Number() != 3 {
			t.Fatalf("start = %T (%v), want *DestinationError wrapping SupersededError(3)", err, err)
		}
		assertSupersededMark(t, h, h.history, 3)
	})
	t.Run("at look", func(t *testing.T) {
		store, h := objstore.NewMem(), realHost(t)
		rec := newRecordingStore(store)
		old := startLife(t, rec, h)
		cut, st, fl := cutAtHead(t, store, h.clk.WallNow().Time())
		_, dest := currentDest(t, store)
		dh2 := makeDH(t, h.history.DatabaseID(), 2, 0x22)
		dh3 := makeDH(t, h.history.DatabaseID(), 3, 0x33)
		plantHistory(t, store, dest, 2, dh2, opt.Some(cut), truncatedHost(t, h, dh2, h.clk.WallNow().Time()), 1, h.clk.WallNow().Time(), 0x22, true, opt.Some(st), fl)
		plantHistory(t, store, dest, 3, dh3, opt.None[backupfmt.Cut](), truncatedHost(t, h, dh3, h.clk.WallNow().Time()), 1, h.clk.WallNow().Time(), 0x33, true, opt.None[backupfmt.BaseState](), fl)
		key4, err := backupfmt.ItemKey(4, dest)
		if err != nil {
			t.Fatal(err)
		}
		rec.onAction = func(_ objstore.Op, key opt.Val[backupfmt.ObjectKey]) error {
			if k, ok := key.Get(); ok && k == key4 {
				return objstore.ErrUnreachable
			}
			return nil
		}
		err = old.led.Look(t.Context())
		var sup *ledger.SupersededError
		if !errors.As(err, &sup) || sup.Found.Number() != 3 {
			t.Fatalf("look = %T (%v), want *ledger.SupersededError(3)", err, err)
		}
		assertSupersededMark(t, h, h.history, 3)
	})
	t.Run("unknown directory with log/1 newer start then read error on log/2", func(t *testing.T) {
		store, h := objstore.NewMem(), realHost(t)
		newer := h.dataDirCopy()
		newer.kept = opt.None[[]byte]()
		newer.history = makeDH(t, h.history.DatabaseID(), 2, 0x22)
		startLife(t, store, newer)
		_, dest := currentDest(t, store)
		key2, err := backupfmt.ItemKey(2, dest)
		if err != nil {
			t.Fatal(err)
		}
		rec := newRecordingStore(store)
		rec.onAction = func(_ objstore.Op, key opt.Val[backupfmt.ObjectKey]) error {
			if k, ok := key.Get(); ok && k == key2 {
				return objstore.ErrUnreachable
			}
			return nil
		}
		s, err := New(Config{Store: rec, URL: "test://elsewhere", Retention: time.Hour, Records: NewRecordStore(h), Host: h, Clock: h.clk})
		if err != nil {
			t.Fatal(err)
		}
		err = s.VerifyDestinationAtBoot(t.Context())
		if sup, ok := errors.AsType[*ledger.SupersededError](err); !ok || sup.Found.Number() != 2 {
			t.Fatalf("start = %T (%v), want *DestinationError wrapping SupersededError(2)", err, err)
		}
		assertSupersededMark(t, h, h.history, 2)
	})
	t.Run("unknown directory with log/2 newer start then read error on log/4", func(t *testing.T) {
		store, h := objstore.NewMem(), realHost(t)
		startLife(t, store, h)
		cut, st, fl := cutAtHead(t, store, h.clk.WallNow().Time())
		_, dest := currentDest(t, store)
		dh2 := makeDH(t, h.history.DatabaseID(), 2, 0x22)
		plantHistory(t, store, dest, 2, dh2, opt.Some(cut), truncatedHost(t, h, dh2, h.clk.WallNow().Time()), 1, h.clk.WallNow().Time(), 0x22, true, opt.Some(st), fl)
		h.kept = opt.None[[]byte]()
		key4, err := backupfmt.ItemKey(4, dest)
		if err != nil {
			t.Fatal(err)
		}
		rec := newRecordingStore(store)
		rec.onAction = func(_ objstore.Op, key opt.Val[backupfmt.ObjectKey]) error {
			if k, ok := key.Get(); ok && k == key4 {
				return objstore.ErrUnreachable
			}
			return nil
		}
		s, err := New(Config{Store: rec, URL: "test://elsewhere", Retention: time.Hour, Records: NewRecordStore(h), Host: h, Clock: h.clk})
		if err != nil {
			t.Fatal(err)
		}
		err = s.VerifyDestinationAtBoot(t.Context())
		if sup, ok := errors.AsType[*ledger.SupersededError](err); !ok || sup.Found.Number() != 2 {
			t.Fatalf("start = %T (%v), want *DestinationError wrapping SupersededError(2)", err, err)
		}
		assertSupersededMark(t, h, h.history, 2)
	})
}

func TestHaltedServerDetectsSuperseded(t *testing.T) {
	t.Run("halted with DESTINATION_IN_USE without known item then newer history", func(t *testing.T) {
		store := objstore.NewMem()
		h1 := realHost(t)
		h1.history = makeDH(t, h1.history.DatabaseID(), 2, 0x11)
		startLife(t, store, h1)
		h2 := h1.dataDirCopy()
		h2.kept = opt.None[[]byte]()
		h2.history = makeDH(t, h1.history.DatabaseID(), 2, 0x22)
		var down atomic.Bool
		down.Store(true)
		rec := newRecordingStore(store)
		rec.onAction = func(objstore.Op, opt.Val[backupfmt.ObjectKey]) error {
			if down.Load() {
				return objstore.ErrUnreachable
			}
			return nil
		}
		s, err := New(Config{Store: rec, URL: urlOf(store), Retention: time.Hour, Records: NewRecordStore(h2), Host: h2, Clock: h2.clk})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.VerifyDestinationAtBoot(t.Context()); err != nil {
			t.Fatalf("unreachable boot failed: %v", err)
		}
		down.Store(false)
		if _, err := s.Step(t.Context()); err != nil || s.Stats().HaltReason != opt.Some(HaltDestinationInUse) {
			t.Fatalf("first contact: %v %v", err, s.Stats().HaltReason)
		}
		cut, st, fl := cutAtHead(t, store, h1.clk.WallNow().Time())
		_, dest := currentDest(t, store)
		dh3 := makeDH(t, h1.history.DatabaseID(), 3, 0x33)
		plantHistory(t, store, dest, 2, dh3, opt.Some(cut), truncatedHost(t, h1, dh3, h1.clk.WallNow().Time()), 1, h1.clk.WallNow().Time(), 0x33, true, opt.Some(st), fl)

		_, err = s.Step(t.Context())
		assertExit3ViaHalt(t, err, 2, 3)
		assertSupersededMark(t, h2, h2.history, 3)
	})

	t.Run("halted with DESTINATION_MISSING on URL B while record head is URL A then B gets newer history", func(t *testing.T) {
		storeB, storeA, h := objstore.NewMem(), objstore.NewMem(), realHost(t)
		startLife(t, storeB, h)
		startLife(t, storeA, h)
		savedB := copyStore(t, storeB)
		objs, err := storeB.List(t.Context(), "")
		if err != nil {
			t.Fatal(err)
		}
		for _, o := range objs {
			if err := storeB.Delete(t.Context(), o.Key); err != nil {
				t.Fatal(err)
			}
		}
		var down atomic.Bool
		down.Store(true)
		rec := newRecordingStore(storeB)
		rec.onAction = func(objstore.Op, opt.Val[backupfmt.ObjectKey]) error {
			if down.Load() {
				return objstore.ErrUnreachable
			}
			return nil
		}
		s, err := New(Config{Store: rec, URL: urlOf(storeB), Retention: time.Hour, Records: NewRecordStore(h), Host: h, Clock: h.clk})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.VerifyDestinationAtBoot(t.Context()); err != nil {
			t.Fatalf("unreachable boot failed: %v", err)
		}
		down.Store(false)
		if _, err := s.Step(t.Context()); err != nil || s.Stats().HaltReason != opt.Some(HaltDestinationMissing) {
			t.Fatalf("first contact: %v %v", err, s.Stats().HaltReason)
		}
		savedObjs, err := savedB.List(t.Context(), "")
		if err != nil {
			t.Fatal(err)
		}
		for _, o := range savedObjs {
			data, err := savedB.Get(t.Context(), o.Key)
			if err != nil {
				t.Fatal(err)
			}
			putObject(t, storeB, o.Key, data)
		}
		cut, st, fl := cutAtHead(t, storeB, h.clk.WallNow().Time())
		_, destB := currentDest(t, storeB)
		dh2 := makeDH(t, h.history.DatabaseID(), 2, 0x22)
		plantHistory(t, storeB, destB, 2, dh2, opt.Some(cut), truncatedHost(t, h, dh2, h.clk.WallNow().Time()), 1, h.clk.WallNow().Time(), 0x22, true, opt.Some(st), fl)

		beforeRec := loadTestRecord(t, h)
		_, err = s.Step(t.Context())
		assertExit3ViaHalt(t, err, 1, 2)
		assertSupersededMark(t, h, h.history, 2)
		afterRec := loadTestRecord(t, h)
		if len(afterRec.Histories) != len(beforeRec.Histories) || afterRec.Histories[0].URL != beforeRec.Histories[0].URL {
			t.Fatalf("CheckSuperseded mutated Histories: before=%+v after=%+v", beforeRec.Histories, afterRec.Histories)
		}
	})

	t.Run("look detects destination log replaced by newer history of same DB", func(t *testing.T) {
		store, h := objstore.NewMem(), realHost(t)
		old := startLife(t, store, h)
		objs, err := store.List(t.Context(), "")
		if err != nil {
			t.Fatal(err)
		}
		for _, o := range objs {
			if err := store.Delete(t.Context(), o.Key); err != nil {
				t.Fatal(err)
			}
		}
		h2 := h.dataDirCopy()
		h2.kept = opt.None[[]byte]()
		h2.history = makeDH(t, h.history.DatabaseID(), 2, 0x22)
		startLife(t, store, h2)

		old.nextLook = clock.Mono{}
		_, err = old.Step(t.Context())
		assertExit3ViaHalt(t, err, 1, 2)
		assertSupersededMark(t, h, h.history, 2)
	})
}

// The known log item is gone and log item 1 cannot be decoded. The loss is
// certain, so the failed question for a newer history must not replace it.
func TestLostItemWithUnreadableFirstItemHalts(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	l := startLife(t, store, h)
	_, dest := currentDest(t, store)
	p := backupfmt.Place{History: 1, Seq: 1}
	if err := l.led.Close(t.Context(), h.clk.WallNow().Time(), backupfmt.Floor{Closed: p, Oldest: p, OldestTime: 1}, 10); err != nil {
		t.Fatal(err)
	}
	key, err := backupfmt.ItemKey(2, dest)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Delete(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	if err := store.Put(t.Context(), backupfmt.FirstItemKey(), []byte("damaged")); err != nil {
		t.Fatal(err)
	}

	l.nextLook = clock.Mono{}
	if _, err := l.Step(t.Context()); err != nil {
		t.Fatal(err)
	}
	err = l.led.Look(t.Context())
	if _, lost := errors.AsType[*ledger.LostError](err); !lost || l.haltedWith() != opt.Some(HaltDestinationMissing) {
		t.Fatalf("halt = %v, Look = %T (%v), want DESTINATION_MISSING and *ledger.LostError", l.haltedWith(), err, err)
	}
}

func TestHaltedMarkWriteFailureStopsWithWriteFailed(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	orig := startLife(t, store, h)
	other := h.dataDirCopy()
	startLife(t, store, other)
	h.put(t, tenant, "x", "orig")
	orig.pass(t)
	if orig.haltedWith() != opt.Some(HaltHistoryConflict) {
		t.Fatalf("halt reason = %v, want HaltHistoryConflict", orig.haltedWith())
	}
	cut, st, fl := cutAtHead(t, store, other.clk.WallNow().Time())
	_, dest := currentDest(t, store)
	dh := makeDH(t, h.history.DatabaseID(), 2, 0x44)
	plantHistory(t, store, dest, 2, dh, opt.Some(cut), truncatedHost(t, other, dh, other.clk.WallNow().Time()), 1, other.clk.WallNow().Time(), 0x44, true, opt.Some(st), fl)
	h.keepErr = diskerr.WriteFailed(errors.New("disk"))
	_, err := orig.Step(t.Context())
	if !errors.Is(err, diskerr.ErrWriteFailed) {
		t.Fatalf("err = %T (%v), want ErrWriteFailed", err, err)
	}
	if _, ok := errors.AsType[*TakenOverError](err); ok {
		t.Fatalf("must not return TakenOverError when mark write fails: %v", err)
	}
}

func TestFloorInParentWithCut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store, h := objstore.NewMem(), realHost(t)
		s := &story{life: startLife(t, store, h), store: store}
		// Keep automatic retention idle during setup so closed WAL and commits
		// remain in history 1 for l2's ancestor sweep to delete.
		s.nextGC = s.now().mono.Add(1000 * time.Hour)
		for i := range 7 {
			if i > 0 {
				h.clk.Advance(20 * time.Minute)
			}
			s.put(t)
			h.put(t, tenant, "big", strings.Repeat(strconv.Itoa(i), 3*inlineWALBytes))
			for _, shard := range h.shards {
				s.base(t, shard)
			}
			s.pass(t)
		}
		runGC(t, s.life)
		at := h.clk.WallNow().Time()
		cut, st, fl := cutAtHead(t, store, at)
		f, ok := fl.Get()
		if !ok || f.Closed.Seq <= 1 {
			t.Fatalf("floor = %+v, want closed commits in history 1", fl)
		}
		lh, dest := currentDest(t, store)
		h1 := lh.Segments[0].History
		for i := range 3 {
			h.clk.Advance(time.Minute)
			s.put(t)
			h.put(t, tenant, "big", strings.Repeat(strconv.Itoa(i+10), 3*inlineWALBytes))
			s.pass(t)
		}

		oldestAt, err := lh.Find(t.Context(), f.Oldest)
		if err != nil {
			t.Fatal(err)
		}
		oldestState, err := lh.State(t.Context(), oldestAt)
		if err != nil {
			t.Fatal(err)
		}
		oldestManifests := map[ids.ShardID]backupfmt.FileObject{}
		oldestKeys := map[string]bool{}
		for _, b := range oldestState.Bases {
			parsed, ok := backupfmt.ParseHistoryObject(b.Manifest)
			if !ok {
				t.Fatalf("parse manifest key %s", b.Manifest)
			}
			manObj := parsed.(backupfmt.FileObject)
			oldestManifests[b.ShardID] = manObj
			oldestKeys[b.Manifest.String()] = true
			m, err := readManifest(t.Context(), store, dest, b.Manifest)
			if err != nil {
				t.Fatal(err)
			}
			for _, file := range m.Files {
				if obj, has := file.Object.Get(); has {
					oldestKeys[obj.String()] = true
				}
			}
		}

		dh2 := makeDH(t, h.history.DatabaseID(), 2, 0x22)
		h2Host := truncatedHost(t, h, dh2, at)
		plantHistory(t, store, dest, lh.Index+1, dh2, opt.Some(cut), h2Host, 1, at, 0x22, true, opt.Some(st), fl)
		l2 := startLife(t, store, h2Host)
		l2.retention = 1000 * time.Hour
		<-clock.NewTimer(clock.Real{}, time.Hour).C()
		h2Host.clk.Advance(time.Hour)

		type counts struct {
			cBefore, cAfter, cKept int
			wBefore, wAfter, wKept int
			unused, oldestFiles    int
		}
		measure := func() counts {
			var c counts
			list, err := store.List(t.Context(), backupfmt.HistoryPrefix(dest, h1))
			if err != nil {
				t.Fatal(err)
			}
			for _, o := range list {
				parsed, ok := backupfmt.ParseHistoryObject(o.Key)
				if !ok {
					continue
				}
				switch obj := parsed.(type) {
				case backupfmt.CommitObject:
					switch {
					case obj.Seq < f.Closed.Seq:
						c.cBefore++
					case obj.Seq > cut.Seq:
						c.cAfter++
					default:
						c.cKept++
					}
				case backupfmt.WALObject:
					switch {
					case obj.Seq < f.Closed.Seq:
						c.wBefore++
					case obj.Seq > cut.Seq:
						c.wAfter++
					default:
						c.wKept++
					}
				case backupfmt.FileObject:
					if oldestKeys[o.Key.String()] {
						c.oldestFiles++
					} else if man, has := oldestManifests[obj.Shard]; has && sentBefore(obj, man) {
						c.unused++
					}
				}
			}
			return c
		}

		before := measure()
		if before.cBefore == 0 || before.cAfter == 0 || before.wBefore == 0 || before.wAfter == 0 || before.unused == 0 || before.oldestFiles == 0 {
			t.Fatalf("setup missing objects to exercise ancestor sweep: %+v (closed=%d cut=%d)", before, f.Closed.Seq, cut.Seq)
		}
		runGC(t, l2)
		after := measure()
		if after.cBefore != 0 || after.cAfter != 0 || after.wBefore != 0 || after.wAfter != 0 || after.unused != 0 {
			t.Errorf("ancestor sweep left stale objects: before=%+v after=%+v", before, after)
		}
		if after.cKept != before.cKept || after.wKept != before.wKept || after.oldestFiles != before.oldestFiles {
			t.Errorf("ancestor sweep deleted retained objects: before=%+v after=%+v", before, after)
		}
		assertRestoreWindowWorks(t, store)
	})
}

func TestNeverBackedUpDirectoryRefusedAtSupersededDestination(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	startLife(t, store, h)
	cut, st, fl := cutAtHead(t, store, h.clk.WallNow().Time())
	_, dest := currentDest(t, store)
	newDH := makeDH(t, h.history.DatabaseID(), 2, 0x22)
	plantHistory(t, store, dest, 2, newDH, opt.Some(cut), truncatedHost(t, h, newDH, h.clk.WallNow().Time()), 1, h.clk.WallNow().Time(), 0x22, true, opt.Some(st), fl)

	fresh := h.dataDirCopy()
	fresh.kept = opt.None[[]byte]()
	l := newLife(t, store, fresh)
	err := l.VerifyDestinationAtBoot(t.Context())
	var destErr *DestinationError
	if !errors.As(err, &destErr) || !strings.Contains(destErr.Msg, "history 2") {
		t.Fatalf("fresh start = %T (%v), want *DestinationError naming history 2", err, err)
	}
	rec := loadTestRecord(t, fresh)
	if len(rec.Histories) != 0 || rec.Source.IsSome() {
		t.Fatalf("expected mark-only record, got %+v", rec)
	}
	assertSupersededMark(t, fresh, fresh.history, 2)
	assertUnreachableRefused(t, fresh, 2)
}

func TestChangedMetaIdentityIgnoresSupersededMark(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	startLife(t, store, h)
	cut, st, fl := cutAtHead(t, store, h.clk.WallNow().Time())
	_, dest := currentDest(t, store)
	newDH := makeDH(t, h.history.DatabaseID(), 2, 0x22)
	plantHistory(t, store, dest, 2, newDH, opt.Some(cut), truncatedHost(t, h, newDH, h.clk.WallNow().Time()), 1, h.clk.WallNow().Time(), 0x22, true, opt.Some(st), fl)
	if err := newLife(t, store, h).VerifyDestinationAtBoot(t.Context()); err == nil {
		t.Fatal("expected refusal")
	}
	assertSupersededMark(t, h, h.history, 2)

	h.history = newDH
	down := newRecordingStore(store)
	down.onAction = func(objstore.Op, opt.Val[backupfmt.ObjectKey]) error { return objstore.ErrUnreachable }
	s, err := New(Config{Store: down, URL: urlOf(store), Retention: time.Hour, Records: NewRecordStore(h), Host: h, Clock: h.clk})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatalf("start with changed Meta identity and unreachable destination refused: %v", err)
	}
}

func TestMarkWriteFailureHaltsWithWriteFailed(t *testing.T) {
	store, h := objstore.NewMem(), realHost(t)
	old := startLife(t, store, h)
	cut, st, fl := cutAtHead(t, store, h.clk.WallNow().Time())
	_, dest := currentDest(t, store)
	newDH := makeDH(t, h.history.DatabaseID(), 2, 0x22)
	plantHistory(t, store, dest, 2, newDH, opt.Some(cut), truncatedHost(t, h, newDH, h.clk.WallNow().Time()), 1, h.clk.WallNow().Time(), 0x22, true, opt.Some(st), fl)

	h.keepErr = diskerr.WriteFailed(errors.New("disk full"))
	old.nextLook = clock.Mono{}
	_, err := old.Step(t.Context())
	if !errors.Is(err, diskerr.ErrWriteFailed) {
		t.Fatalf("look with mark write error = %T (%v), want ErrWriteFailed", err, err)
	}
	var taken *TakenOverError
	if errors.As(err, &taken) {
		t.Fatalf("must not return TakenOverError when mark write fails: %v", err)
	}

	err = newLife(t, store, h).VerifyDestinationAtBoot(t.Context())
	if !errors.Is(err, diskerr.ErrWriteFailed) {
		t.Fatalf("start with mark write error = %T (%v), want ErrWriteFailed", err, err)
	}
	var destErr *DestinationError
	if errors.As(err, &destErr) {
		t.Fatalf("must not return DestinationError when mark write fails: %v", err)
	}
}

func TestSameNumberOtherHistoryIDStaysDestinationInUse(t *testing.T) {
	store := objstore.NewMem()
	h1 := realHost(t)
	h1.history = makeDH(t, h1.history.DatabaseID(), 2, 0x11)
	startLife(t, store, h1)

	h2 := h1.dataDirCopy()
	h2.kept = opt.None[[]byte]()
	h2.history = makeDH(t, h1.history.DatabaseID(), 2, 0x22)
	l := newLife(t, store, h2)
	err := l.VerifyDestinationAtBoot(t.Context())
	var other *ledger.OtherBranchError
	if !errors.As(err, &other) {
		t.Fatalf("same number different history ID = %T (%v), want *DestinationError wrapping *OtherBranchError", err, err)
	}
	if countEvent(l.logs.String(), "backup_destination_in_use") != 1 || countEvent(l.logs.String(), "backup_superseded") != 0 {
		t.Fatalf("unexpected events:\n%s", l.logs.String())
	}
	if loadTestRecord(t, h2).Superseded.IsSome() {
		t.Fatal("other branch wrote a superseded mark")
	}

	// Post-boot first contact keeps serving with HaltDestinationInUse.
	var down atomic.Bool
	down.Store(true)
	rec := newRecordingStore(store)
	rec.onAction = func(objstore.Op, opt.Val[backupfmt.ObjectKey]) error {
		if down.Load() {
			return objstore.ErrUnreachable
		}
		return nil
	}
	var logs bytes.Buffer
	s, err := New(Config{Store: rec, URL: urlOf(store), Retention: time.Hour, Records: NewRecordStore(h2), Host: h2, Clock: h2.clk, Logger: logging.New(&logs, slog.LevelInfo)})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.VerifyDestinationAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	down.Store(false)
	if _, err := s.Step(t.Context()); err != nil {
		t.Fatalf("post-boot other branch must keep serving: %v", err)
	}
	if s.Stats().HaltReason != opt.Some(HaltDestinationInUse) {
		t.Fatalf("haltReason = %v, want HaltDestinationInUse", s.Stats().HaltReason)
	}
}

func TestWhatATakeoverThrowsAwayGoes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store, h := objstore.NewMem(), realHost(t)
		s := &story{life: startLife(t, store, h), store: store}
		s.retention = 1000 * time.Hour
		s.put(t)
		for _, shard := range h.shards {
			s.base(t, shard)
		}
		s.pass(t)
		s.pass(t)
		at := h.clk.WallNow().Time()
		h1Ref := func() backupfmt.HistoryRef {
			lh, _ := currentDest(t, store)
			return lh.Segments[0].History
		}()
		cut, st, fl := cutAtHead(t, store, at)
		_, dest := currentDest(t, store)
		before := allObjects(t, store)

		h.clk.Advance(time.Minute)
		s.put(t)
		s.base(t, tenant)
		s.pass(t)
		s.pass(t)
		afterCut := allObjects(t, store)

		newDH := makeDH(t, h.history.DatabaseID(), 2, 0x22)
		rHost := truncatedHost(t, h, newDH, at)
		// Simulate a start item created 2 hours earlier (bases took 2h / start arrived late).
		startWritten := at.Add(-2 * time.Hour)
		plantHistory(t, store, dest, 2, newDH, opt.Some(cut), rHost, 1, startWritten, 0x22, true, opt.Some(st), fl)

		rHost.clk = newFakeClock(at.Add(2 * time.Hour))
		l := newLifeWithRetention(t, store, rHost, 1000*time.Hour)
		if err := l.VerifyDestinationAtBoot(t.Context()); err != nil {
			t.Fatal(err)
		}
		l.pass(t)

		// Even though wall clock is 4 hours past StartItem.WrittenAt, nothing goes during the first monotonic hour.
		runGC(t, l)
		afterEarly := allObjects(t, store)
		for name := range afterCut {
			if _, exists := afterEarly[name]; !exists {
				t.Errorf("object %s deleted at monotonic t=0 (startWritten 4h ago)", name)
			}
		}
		<-clock.NewTimer(clock.Real{}, 59*time.Minute).C()
		rHost.clk.Advance(59 * time.Minute)
		runGC(t, l)
		after59 := allObjects(t, store)
		for name := range afterCut {
			if _, exists := after59[name]; !exists {
				t.Errorf("object %s deleted at monotonic t=59m", name)
			}
		}

		// After 1 full monotonic hour, everything after the cut in history 1 goes.
		<-clock.NewTimer(clock.Real{}, time.Minute).C()
		rHost.clk.Advance(time.Minute)
		runGC(t, l)
		finalObjs := allObjects(t, store)
		removed := 0
		for name := range afterCut {
			if _, kept := before[name]; kept {
				continue
			}
			key, err := backupfmt.ParseObjectKey(name)
			if err != nil {
				continue
			}
			parsed, ok := backupfmt.ParseHistoryObject(key)
			if !ok {
				continue
			}
			hist := parsed.ObjectHistory()
			if hist != h1Ref {
				continue
			}
			if _, exists := finalObjs[name]; exists {
				t.Errorf("object %s sent after cut stayed after retention", name)
			} else {
				removed++
			}
		}
		if removed == 0 {
			t.Fatal("expected at least one post-cut object in history 1 to be removed")
		}
		if got, err := restoredAt(t, store, at); err != nil || got["x"] != "1" {
			t.Errorf("restore at cut = %v, %v; want x=1", got, err)
		}
		assertRestoreWindowWorks(t, store)
	})
}

func TestDraftNextToWinnerWithSameNumberGoes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store, h := objstore.NewMem(), realHost(t)
		s := &story{life: startLife(t, store, h), store: store}
		s.retention = 1000 * time.Hour
		s.put(t)
		for _, shard := range h.shards {
			s.base(t, shard)
		}
		s.pass(t)
		at := h.clk.WallNow().Time()
		cut, st, fl := cutAtHead(t, store, at)
		_, dest := currentDest(t, store)

		loserDH := makeDH(t, h.history.DatabaseID(), 2, 0xaa)
		winnerDH := makeDH(t, h.history.DatabaseID(), 2, 0xbb)
		loser := plantHistory(t, store, dest, 2, loserDH, opt.Some(cut), truncatedHost(t, h, loserDH, at), 1, at, 0xaa, false, opt.None[backupfmt.BaseState](), fl)
		upKey, err := backupfmt.FileKey(dest, loser.hist, 500, tenant, 99, sha256.Sum256([]byte("draft-up")))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.StartMultipart(t.Context(), upKey, objstore.MinMultipartPartSize+1); err != nil {
			t.Fatal(err)
		}
		wHost := truncatedHost(t, h, winnerDH, at)
		winner := plantHistory(t, store, dest, 2, winnerDH, opt.Some(cut), wHost, 1, at, 0xbb, true, opt.Some(st), fl)

		l := startLife(t, store, wHost)
		l.retention = 1000 * time.Hour
		<-clock.NewTimer(clock.Real{}, time.Hour).C()
		wHost.clk.Advance(time.Hour)
		runGC(t, l)

		left, err := store.List(t.Context(), backupfmt.HistoryPrefix(dest, loser.hist))
		if err != nil {
			t.Fatal(err)
		}
		if len(left) != 0 {
			t.Errorf("losing draft left %d objects: %+v", len(left), left)
		}
		incomp, err := store.ListIncomplete(t.Context(), backupfmt.HistoryPrefix(dest, loser.hist))
		if err != nil {
			t.Fatal(err)
		}
		if len(incomp) != 0 {
			t.Errorf("losing draft left incomplete uploads: %+v", incomp)
		}
		if wObjs, err := store.List(t.Context(), backupfmt.HistoryPrefix(dest, winner.hist)); err != nil || len(wObjs) == 0 {
			t.Fatalf("winner objects = %d, %v", len(wObjs), err)
		}

		// 9 late objects arriving under the losing draft are deleted on the next pass.
		for i := range 9 {
			k, err := backupfmt.FileKey(dest, loser.hist, 501, tenant, backupfmt.ObjectSeq(i+1), sha256.Sum256([]byte{byte(i)}))
			if err != nil {
				t.Fatal(err)
			}
			putObject(t, store, k, wrapPayload(t, loserDH.DatabaseID(), []byte("late")))
		}
		wHost.clk.Advance(2 * time.Hour)
		runGC(t, l)
		if left, err := store.List(t.Context(), backupfmt.HistoryPrefix(dest, loser.hist)); err != nil || len(left) != 0 {
			t.Errorf("late losing draft objects left: %d (%v)", len(left), err)
		}
		assertRestoreWindowWorks(t, store)
	})
}

func TestSecondTakeoverGoesBackBehindAbandonedHistory(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store, h := objstore.NewMem(), realHost(t)
		s := &story{life: startLife(t, store, h), store: store}
		s.retention = 1000 * time.Hour
		s.put(t)
		for _, shard := range h.shards {
			s.base(t, shard)
		}
		s.pass(t)
		early := h.clk.WallNow().Time()
		earlyCut, earlySt, earlyFl := cutAtHead(t, store, early)

		h.clk.Advance(time.Minute)
		s.put(t)
		for _, shard := range h.shards {
			s.base(t, shard)
		}
		s.pass(t)
		late := h.clk.WallNow().Time()
		lateCut, lateSt, lateFl := cutAtHead(t, store, late)
		_, dest := currentDest(t, store)

		dh2 := makeDH(t, h.history.DatabaseID(), 2, 0x22)
		h2Host := truncatedHost(t, h, dh2, late)
		h2 := plantHistory(t, store, dest, 2, dh2, opt.Some(lateCut), h2Host, 1, late, 0x22, true, opt.Some(lateSt), lateFl)
		l2 := startLife(t, store, h2Host)
		h2Host.put(t, tenant, "y", "between")
		l2.pass(t)

		dh3 := makeDH(t, h.history.DatabaseID(), 3, 0x33)
		h3Host := truncatedHost(t, h, dh3, early)
		plantHistory(t, store, dest, 3, dh3, opt.Some(earlyCut), h3Host, 1, late.Add(time.Minute), 0x33, true, opt.Some(earlySt), earlyFl)
		l3 := startLife(t, store, h3Host)
		l3.retention = 1000 * time.Hour

		<-clock.NewTimer(clock.Real{}, time.Hour).C()
		h3Host.clk.Advance(time.Hour)
		runGC(t, l3)

		left, err := store.List(t.Context(), backupfmt.HistoryPrefix(dest, h2.hist))
		if err != nil {
			t.Fatal(err)
		}
		if len(left) != 0 {
			t.Errorf("abandoned history between left %d objects: %+v", len(left), left)
		}
		if got, err := restoredAt(t, store, early); err != nil || got["x"] != "1" || got["y"] != "" {
			t.Errorf("restore at early = %v, %v", got, err)
		}
		assertRestoreWindowWorks(t, store)
	})
}

func TestRetentionAdvancesClosedPlaceIntoNewHistory(t *testing.T) {
	for _, withCut := range []bool{true, false} {
		name := "without_cut"
		if withCut {
			name = "with_cut"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				store, h := objstore.NewMem(), realHost(t)
				s := &story{life: startLife(t, store, h), store: store}
				s.put(t)
				for _, shard := range h.shards {
					s.base(t, shard)
				}
				s.pass(t)
				h1Ref := func() backupfmt.HistoryRef {
					lh, _ := currentDest(t, store)
					return lh.Segments[0].History
				}()
				at := h.clk.WallNow().Time()
				cut, st, fl := cutAtHead(t, store, at)
				_, dest := currentDest(t, store)

				// Write extra commits and WAL objects in history 1 so multiple
				// commits and WAL objects exist before advancing floor into h2.
				for range 7 {
					h.clk.Advance(time.Second)
					s.put(t)
					s.pass(t)
				}

				dh2 := makeDH(t, h.history.DatabaseID(), 2, 0x22)
				h2Host := truncatedHost(t, h, dh2, at)
				var cutOpt opt.Val[backupfmt.Cut]
				var reuse opt.Val[backupfmt.BaseState]
				if withCut {
					cutOpt = opt.Some(cut)
					reuse = opt.Some(st)
				}
				h2 := plantHistory(t, store, dest, 2, dh2, cutOpt, h2Host, 1, at, 0x22, true, reuse, fl)
				l2 := startLife(t, store, h2Host)
				l2.retention = time.Hour

				h2Host.clk.Advance(2 * time.Hour)
				h2Host.put(t, tenant, "x", "h2")
				for _, shard := range h2Host.shards {
					h2Host.checkpoint(t, shard)
					l2.enqueueBase(shard)
				}
				l2.pass(t)
				l2.pass(t)

				<-clock.NewTimer(clock.Real{}, time.Hour).C()
				runGC(t, l2)
				h2Host.clk.Advance(2 * time.Hour)
				runGC(t, l2)

				known, ok := l2.led.Item()
				if !ok {
					t.Fatal("missing known item")
				}
				floor, hasFloor := known.Item.ItemFloor().Get()
				if !hasFloor || floor.Closed.History != 2 {
					t.Fatalf("closed place did not advance into history 2: %+v", floor)
				}
				// Collect files named by h2's oldest retained bases.
				lh, _ := currentDest(t, store)
				oldestAt, err := lh.Find(t.Context(), floor.Oldest)
				if err != nil {
					t.Fatal(err)
				}
				oldestState, err := lh.State(t.Context(), oldestAt)
				if err != nil {
					t.Fatal(err)
				}
				named := map[string]bool{}
				for _, b := range oldestState.Bases {
					m, err := readManifest(t.Context(), store, dest, b.Manifest)
					if err != nil {
						t.Fatal(err)
					}
					named[b.Manifest.String()] = true
					for _, f := range m.Files {
						if k, has := f.Object.Get(); has {
							named[k.String()] = true
						}
					}
				}
				left, err := store.List(t.Context(), backupfmt.HistoryPrefix(dest, h1Ref))
				if err != nil {
					t.Fatal(err)
				}
				for _, o := range left {
					parsed, ok := backupfmt.ParseHistoryObject(o.Key)
					if !ok {
						continue
					}
					switch parsed.(type) {
					case backupfmt.CommitObject, backupfmt.WALObject:
						t.Errorf("history 1 left commit/WAL %s after closed moved to history 2", o.Key)
					case backupfmt.FileObject:
						if !withCut {
							t.Errorf("without cut, history 1 left file %s", o.Key)
						} else if !named[o.Key.String()] {
							t.Errorf("with cut, history 1 left unreferenced file %s", o.Key)
						}
					}
				}
				if h2Objs, err := store.List(t.Context(), backupfmt.HistoryPrefix(dest, h2.hist)); err != nil || len(h2Objs) == 0 {
					t.Fatalf("history 2 objects = %d, %v", len(h2Objs), err)
				}
				assertRestoreWindowWorks(t, store)
			})
		})
	}
}

func TestRetentionLeavesADraftThatCanStillWin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store, h := objstore.NewMem(), realHost(t)
		s := &story{life: startLife(t, store, h), store: store}
		s.retention = 1000 * time.Hour
		s.put(t)
		for _, shard := range h.shards {
			s.base(t, shard)
		}
		s.pass(t)
		// Write an initial Close at log/2 with floor at 1/1.
		h.clk.Advance(2 * time.Hour)
		runGC(t, s.life)
		lh, dest := currentDest(t, store)
		if lh.Index != 2 {
			t.Fatalf("log index after initial Close = %d, want 2", lh.Index)
		}
		at := h.clk.WallNow().Time()
		cut, st, fl := cutAtHead(t, store, at)

		// Restart so bootSeq exceeds 1; an incomplete upload of boot 1 proves
		// runGC executes the real listUploads, planSweep, proof commit, and abort.
		l2 := newLifeWithRetention(t, store, h, 1000*time.Hour)
		if err := l2.VerifyDestinationAtBoot(t.Context()); err != nil {
			t.Fatal(err)
		}
		bootSeq, ok := l2.led.BootSeq()
		if !ok || bootSeq <= 1 {
			t.Fatalf("restarted bootSeq = (%d, %t), want > 1", bootSeq, ok)
		}
		oldUpKey, err := backupfmt.FileKey(dest, lh.Segments[0].History, 1, tenant, 98, sha256.Sum256([]byte("old-mp")))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.StartMultipart(t.Context(), oldUpKey, objstore.MinMultipartPartSize+1); err != nil {
			t.Fatal(err)
		}

		// Plant a draft at the next free log index without publishing StartItem.
		draftIdx := lh.Index + 1
		draftDH := makeDH(t, h.history.DatabaseID(), 2, 0x77)
		draft := plantHistory(t, store, dest, draftIdx, draftDH, opt.Some(cut), truncatedHost(t, h, draftDH, at), 1, at, 0x77, false, opt.Some(st), fl)
		upKey, err := backupfmt.FileKey(dest, draft.hist, 1, tenant, 99, sha256.Sum256([]byte("draft-mp")))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.StartMultipart(t.Context(), upKey, objstore.MinMultipartPartSize+1); err != nil {
			t.Fatal(err)
		}
		draftBefore, err := store.List(t.Context(), backupfmt.HistoryPrefix(dest, draft.hist))
		if err != nil || len(draftBefore) == 0 {
			t.Fatalf("draft objects = %d, %v", len(draftBefore), err)
		}

		// Age log/2 past gcGrace while keeping retention long so closeOld does
		// not write a new Close that takes draftIdx.
		h.clk.Advance(2 * time.Hour)
		runGC(t, l2)

		lhAfter, _ := currentDest(t, store)
		if lhAfter.Index != lh.Index {
			t.Fatalf("log index advanced from %d to %d during sweep", lh.Index, lhAfter.Index)
		}
		oldIncomp, err := store.ListIncomplete(t.Context(), backupfmt.HistoryPrefix(dest, lh.Segments[0].History))
		if err != nil || len(oldIncomp) != 0 {
			t.Fatalf("runGC did not abort old incomplete upload: %+v err=%v", oldIncomp, err)
		}
		draftAfter, err := store.List(t.Context(), backupfmt.HistoryPrefix(dest, draft.hist))
		if err != nil || len(draftAfter) != len(draftBefore) {
			t.Fatalf("retention touched future draft: before=%d after=%d err=%v", len(draftBefore), len(draftAfter), err)
		}
		incomp, err := store.ListIncomplete(t.Context(), backupfmt.HistoryPrefix(dest, draft.hist))
		if err != nil || len(incomp) != 1 {
			t.Fatalf("retention aborted future draft upload: %+v err=%v", incomp, err)
		}

		// Now the draft's start arrives; restore succeeds!
		writeLogItem(t, store, dest, draftIdx, backupfmt.StartItem{
			Version:   backupfmt.LogItemVersion,
			ID:        makeItemID(t, 0x77),
			WrittenAt: backupfmt.UnixNanos(at.UTC().UnixNano()),
			Identity:  draftDH,
			Current:   draft.hist,
			Cut:       opt.Some(cut),
			Floor:     fl,
		})
		assertRestoreWindowWorks(t, store)
	})
}

func TestOldServerHigherBootIncompleteUploadSwept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store, h := objstore.NewMem(), realHost(t)
		s := &story{life: startLife(t, store, h), store: store}
		s.retention = 1000 * time.Hour
		s.put(t)
		for _, shard := range h.shards {
			s.base(t, shard)
		}
		s.pass(t)
		at := h.clk.WallNow().Time()
		lh, dest := currentDest(t, store)
		h1Hist := lh.Segments[0].History
		cut, st, fl := cutAtHead(t, store, at)

		upKey, err := backupfmt.FileKey(dest, h1Hist, 500, tenant, 1, sha256.Sum256([]byte("old-boot-500")))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.StartMultipart(t.Context(), upKey, objstore.MinMultipartPartSize+1); err != nil {
			t.Fatal(err)
		}
		newDH := makeDH(t, h.history.DatabaseID(), 2, 0x22)
		h2Host := truncatedHost(t, h, newDH, at)
		plantHistory(t, store, dest, 2, newDH, opt.Some(cut), h2Host, 1, at, 0x22, true, opt.Some(st), fl)
		l2 := startLife(t, store, h2Host)
		l2.retention = 1000 * time.Hour
		if bootSeq, ok := l2.led.BootSeq(); !ok || bootSeq >= 500 {
			t.Fatalf("new server bootSeq = (%d, %t), want < 500", bootSeq, ok)
		}

		<-clock.NewTimer(clock.Real{}, time.Hour).C()
		h2Host.clk.Advance(time.Hour)
		runGC(t, l2)

		incomp, err := store.ListIncomplete(t.Context(), backupfmt.HistoryPrefix(dest, h1Hist))
		if err != nil {
			t.Fatal(err)
		}
		if len(incomp) != 0 {
			t.Errorf("old server boot=500 incomplete upload stayed: %+v", incomp)
		}
		assertRestoreWindowWorks(t, store)
	})
}

func TestRetentionListCountIndependentOfCloseItems(t *testing.T) {
	run := func(closes int) int {
		var lists int
		var mu sync.Mutex
		mem := objstore.NewMem()
		rec := newRecordingStore(mem)
		h := realHost(t)
		s := &story{life: startLife(t, rec, h), store: rec}
		s.retention = 1000 * time.Hour
		s.put(t)
		for _, shard := range h.shards {
			s.base(t, shard)
		}
		s.pass(t)
		lh, dest := currentDest(t, mem)
		fl := backupfmt.Floor{
			Closed:     backupfmt.Place{History: 1, Seq: 1},
			Oldest:     backupfmt.Place{History: 1, Seq: 1},
			OldestTime: backupfmt.UnixNanos(h.clk.WallNow().Time().UnixNano()),
		}
		for i := range closes {
			writeFakeClose(t, mem, dest, backupfmt.LogIndex(i+2), h.history, lh.Segments[0].History, fl, h.clk.WallNow().Time(), byte((i%200)+1))
		}
		h.clk.Advance(2 * time.Hour)
		l := newLifeWithRetention(t, rec, h, 1000*time.Hour)
		l.nextGC = l.now().mono.Add(1000 * time.Hour)
		if err := l.VerifyDestinationAtBoot(t.Context()); err != nil {
			t.Fatal(err)
		}
		l.pass(t)
		rec.onAction = func(op objstore.Op, _ opt.Val[backupfmt.ObjectKey]) error {
			if op == objstore.OpList {
				mu.Lock()
				lists++
				mu.Unlock()
			}
			return nil
		}
		runGC(t, l)
		assertRestoreWindowWorks(t, mem)
		return lists
	}
	l5, l400 := run(5), run(400)
	t.Logf("lists with 5 Close items=%d, 400 Close items=%d", l5, l400)
	if l5 != l400 {
		t.Errorf("list count grew with Close items: 5->%d, 400->%d", l5, l400)
	}
}

func TestRetentionIgnoresOtherDestinationID(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := objstore.NewMem()
		rec := newRecordingStore(mem)
		h := realHost(t)
		s := &story{life: startLife(t, rec, h), store: rec}
		s.retention = 1000 * time.Hour
		s.put(t)
		for _, shard := range h.shards {
			s.base(t, shard)
		}
		s.pass(t)
		_, dest := currentDest(t, mem)
		otherDest := backupfmt.DestinationIDOf(makeItemID(t, 0xee))
		if otherDest == dest {
			t.Fatal("destination IDs collided")
		}
		otherHist := backupfmt.HistoryRef{Index: 1, ID: makeHistoryID(t, 0xee)}
		otherKey, err := backupfmt.FileKey(otherDest, otherHist, 1, tenant, 1, sha256.Sum256([]byte("foreign")))
		if err != nil {
			t.Fatal(err)
		}
		putObject(t, mem, otherKey, wrapPayload(t, h.history.DatabaseID(), []byte("foreign")))
		otherUp, err := backupfmt.FileKey(otherDest, otherHist, 1, tenant, 2, sha256.Sum256([]byte("foreign-up")))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := mem.StartMultipart(t.Context(), otherUp, objstore.MinMultipartPartSize+1); err != nil {
			t.Fatal(err)
		}

		// Close and age past grace so sweep runs.
		h.clk.Advance(2 * time.Hour)
		runGC(t, s.life)
		h.clk.Advance(2 * time.Hour)
		rec.mu.Lock()
		rec.listPrefixes = nil
		rec.mu.Unlock()
		runGC(t, s.life)

		rec.mu.Lock()
		prefixes := slices.Clone(rec.listPrefixes)
		rec.mu.Unlock()
		for _, prefix := range prefixes {
			if prefix == "" || prefix == backupfmt.HistoriesPrefix || !strings.HasPrefix(prefix, backupfmt.DestinationPrefix(dest)) {
				t.Errorf("retention listed outside DestinationPrefix %s: %q", backupfmt.DestinationPrefix(dest), prefix)
			}
		}
		if _, err := mem.Get(t.Context(), otherKey); err != nil {
			t.Errorf("foreign destination object was deleted: %v", err)
		}
		incomp, err := mem.ListIncomplete(t.Context(), backupfmt.DestinationPrefix(otherDest))
		if err != nil || len(incomp) != 1 {
			t.Errorf("foreign destination incomplete upload altered: %+v err=%v", incomp, err)
		}
		assertRestoreWindowWorks(t, mem)
	})
}
