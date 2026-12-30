package backupfmt_test

import (
	"crypto/sha256"
	"reflect"
	"testing"

	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

func FuzzParseHistoryObject(f *testing.F) {
	dest := backupfmt.DestinationIDOf(testItemID(f, 1))
	h := backupfmt.HistoryRef{Index: 1, ID: testHistoryID(f, 0x11)}
	sum := sha256.Sum256([]byte("obj"))
	seed := func(k backupfmt.ObjectKey, err error) {
		if err != nil {
			f.Fatal(err)
		}
		f.Add(k.String())
	}
	seed(backupfmt.FirstItemKey(), nil)
	seed(backupfmt.ItemKey(2, dest))
	seed(backupfmt.CommitKey(dest, h, 42))
	seed(backupfmt.WALKey(dest, h, 9, 3, 11, sum))
	seed(backupfmt.FileKey(dest, h, 3, "meta", 12, sum))
	f.Add("")
	f.Add("h/00000000000000000001-01000000000000000000000000000000/main/c/00000000000000000001")
	f.Add("h/00000000000000000000000000000000/00000000000000000001-01000000000000000000000000000000/main/c/00000000000000000001")
	f.Add("h/" + dest.String() + "/00000000000000000000-01000000000000000000000000000000/main/c/00000000000000000001")
	f.Fuzz(func(t *testing.T, s string) {
		var key backupfmt.ObjectKey
		var err error
		fuzzcheck.AllocPerByte(t, len(s), 128, func() {
			key, err = backupfmt.ParseObjectKey(s)
		})
		if err != nil {
			return
		}
		fuzzcheck.SameBytes(t, "object key", []byte(s), []byte(key.String()))
		obj, ok := backupfmt.ParseHistoryObject(key)
		if !ok {
			return
		}
		var rebuilt backupfmt.ObjectKey
		switch o := obj.(type) {
		case backupfmt.CommitObject:
			rebuilt, err = backupfmt.CommitKey(o.Destination, o.History, o.Seq)
		case backupfmt.WALObject:
			var full [32]byte
			copy(full[:16], o.Hash[:])
			rebuilt, err = backupfmt.WALKey(o.Destination, o.History, o.Seq, o.Boot, o.N, full)
		case backupfmt.FileObject:
			var full [32]byte
			copy(full[:16], o.Hash[:])
			rebuilt, err = backupfmt.FileKey(o.Destination, o.History, o.Boot, o.Shard, o.N, full)
		}
		if err != nil {
			t.Fatalf("rebuild key: %v", err)
		}
		fuzzcheck.SameBytes(t, "history object key", []byte(s), []byte(rebuilt.String()))
	})
}

func FuzzDecodeLogItem(f *testing.F) {
	dbID := seedDBID(f)
	h1 := backupfmt.HistoryRef{Index: 1, ID: testHistoryID(f, 1)}
	h2 := backupfmt.HistoryRef{Index: 2, ID: testHistoryID(f, 2)}
	id1 := testIdentity(f, dbID, 1, 1)
	id2 := testIdentity(f, dbID, 2, 2)
	fl := backupfmt.Floor{Closed: backupfmt.Place{History: 1, Seq: 1}, Oldest: backupfmt.Place{History: 1, Seq: 2}, OldestTime: 5}
	for _, it := range []backupfmt.Item{
		backupfmt.StartItem{Version: backupfmt.LogItemVersion, ID: testItemID(f, 1), WrittenAt: 1, Identity: id1, Current: h1},
		backupfmt.StartItem{
			Version: backupfmt.LogItemVersion, ID: testItemID(f, 2), WrittenAt: 2, Identity: id2, Current: h2,
			Cut: opt.Some(backupfmt.Cut{History: h1, Seq: 2, CommitID: testCommitID(f, "c1"), ToTime: 3}), Floor: opt.Some(fl),
		},
		backupfmt.CloseItem{Version: backupfmt.LogItemVersion, ID: testItemID(f, 3), WrittenAt: 3, Identity: id2, Current: h2, Floor: fl, Retention: 100},
	} {
		b, err := backupfmt.EncodeLogItem(it)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	f.Add([]byte(nil))
	f.Add([]byte{0xff})
	f.Fuzz(func(t *testing.T, data []byte) {
		var it backupfmt.Item
		var err error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			it, err = backupfmt.DecodeLogItem(data)
		})
		if err != nil {
			return
		}
		enc, err := backupfmt.EncodeLogItem(it)
		if err != nil {
			t.Fatalf("EncodeLogItem: %v", err)
		}
		rt, err := backupfmt.DecodeLogItem(enc)
		if err != nil || !reflect.DeepEqual(rt, it) {
			t.Fatalf("LogItem round-trip = %#v, %v; want %#v", rt, err, it)
		}
	})
}

func FuzzDecodeCommit(f *testing.F) {
	dest := backupfmt.DestinationIDOf(testItemID(f, 1))
	h1 := backupfmt.HistoryRef{Index: 1, ID: testHistoryID(f, 1)}
	sum := sha256.Sum256([]byte("obj"))
	fileKey, err := backupfmt.FileKey(dest, h1, 1, "meta", 1, sum)
	if err != nil {
		f.Fatal(err)
	}
	walKey, err := backupfmt.WALKey(dest, h1, 2, 1, 2, sum)
	if err != nil {
		f.Fatal(err)
	}
	for _, c := range []backupfmt.Commit{
		{Version: backupfmt.CommitVersion, Place: backupfmt.Place{History: 1, Seq: 1}, BootSeq: 1, BootID: testProcessID(f, 1), CutTime: 1, Bases: backupfmt.NoBases{}, Nonce: testNonce(f, 1)},
		{
			Version: backupfmt.CommitVersion,
			Place:   backupfmt.Place{History: 1, Seq: 2}, PreviousCommitID: opt.Some(testCommitID(f, "c1")),
			BootSeq: 1, BootID: testProcessID(f, 1), CutTime: 2, Restorable: true,
			WAL:   []backupfmt.CommitWAL{{ShardID: "meta", FirstLSN: 1, LastLSN: 2, Payload: backupfmt.ObjectWAL{Key: walKey}}},
			Bases: backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{{ShardID: "meta", Manifest: fileKey, WalFrom: backupfmt.Place{History: 1, Seq: 1}}}}},
			Nonce: testNonce(f, 2),
		},
		{
			Version: backupfmt.CommitVersion,
			Place:   backupfmt.Place{History: 1, Seq: 3}, PreviousCommitID: opt.Some(testCommitID(f, "c2")),
			BootSeq: 1, BootID: testProcessID(f, 1), CutTime: 3, Restorable: true,
			Bases: backupfmt.BasesAt{Seq: 2},
			Nonce: testNonce(f, 3),
		},
		{
			Version: backupfmt.CommitVersion,
			Place:   backupfmt.Place{History: 1, Seq: 4}, PreviousCommitID: opt.Some(testCommitID(f, "c3")),
			BootSeq: 1, BootID: testProcessID(f, 1), CutTime: 10,
			CutDate: opt.Some(backupfmt.UnixNanos(4)), LastDated: opt.Some(backupfmt.Place{History: 1, Seq: 2}),
			Restorable: true,
			Bases:      backupfmt.BasesAt{Seq: 2},
			Nonce:      testNonce(f, 4),
		},
	} {
		b, err := backupfmt.EncodeCommit(c)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	f.Add([]byte(nil))
	f.Add([]byte{0xff})
	f.Fuzz(func(t *testing.T, data []byte) {
		var c backupfmt.Commit
		var id backupfmt.CommitID
		var err error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			c, id, err = backupfmt.DecodeCommit(data)
		})
		if err != nil {
			return
		}
		if id != backupfmt.CommitIDOf(data) {
			t.Fatalf("DecodeCommit ID mismatch")
		}
		enc, err := backupfmt.EncodeCommit(c)
		if err != nil {
			t.Fatalf("EncodeCommit: %v", err)
		}
		rt, _, err := backupfmt.DecodeCommit(enc)
		if err != nil || !reflect.DeepEqual(rt, c) {
			t.Fatalf("Commit round-trip = %#v, %v; want %#v", rt, err, c)
		}
	})
}

func FuzzDecodeBackupRecord(f *testing.F) {
	dbID := seedDBID(f)
	h1 := backupfmt.HistoryRef{Index: 1, ID: testHistoryID(f, 1)}
	dh, err := ids.NewDatabaseHistory(dbID, 1, h1.ID)
	if err != nil {
		f.Fatal(err)
	}
	st := backupfmt.StartItem{Version: backupfmt.LogItemVersion, ID: testItemID(f, 1), WrittenAt: 1, Identity: dh, Current: h1}
	destID := backupfmt.DestinationIDOf(st.ID)
	b, err := backupfmt.EncodeBackupRecord(backupfmt.BackupRecord{
		Version: backupfmt.BackupRecordVersion,
		Histories: []backupfmt.LocalHistory{{
			URL: "file:///b",
			State: backupfmt.KnownLog{
				DestinationID: destID,
				LastItem:      backupfmt.KnownItem{Index: 1, Item: st},
				LastCommit:    opt.Some(backupfmt.CommitRef{Seq: 1, ID: testCommitID(f, "c1")}),
			},
		}, {
			URL: "file:///c",
			State: backupfmt.OpenStart{
				Identity:    dh,
				SentItemIDs: []backupfmt.ItemID{st.ID, testItemID(f, 2)},
			},
		}},
		Source: opt.Some(backupfmt.BackupSource{
			DestinationID:    destID,
			DatabaseID:       dbID,
			Current:          h1,
			Cut:              backupfmt.Cut{History: h1, Seq: 1, CommitID: testCommitID(f, "c1"), ToTime: 1},
			FirstLocalChange: opt.Some(backupfmt.UnixNanos(1798470131480000000)),
		}),
		Superseded: opt.Some(backupfmt.SupersededMark{Identity: dh, ByHistory: 2}),
		Takeover:   backupfmt.TakeoverNone{},
	})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(b)
	markOnly, err := backupfmt.EncodeBackupRecord(backupfmt.BackupRecord{
		Version:    backupfmt.BackupRecordVersion,
		Superseded: opt.Some(backupfmt.SupersededMark{Identity: dh, ByHistory: 3}),
		Takeover:   backupfmt.TakeoverNone{},
	})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(markOnly)
	h2ID := testHistoryID(f, 2)
	dh2, err := ids.NewDatabaseHistory(dbID, 2, h2ID)
	if err != nil {
		f.Fatal(err)
	}
	start2Payload, err := backupfmt.EncodeLogItem(backupfmt.StartItem{
		Version:   backupfmt.LogItemVersion,
		ID:        testItemID(f, 2),
		WrittenAt: 2,
		Identity:  dh2,
		Current:   backupfmt.HistoryRef{Index: 2, ID: h2ID},
		Cut:       opt.Some(backupfmt.Cut{History: h1, Seq: 1, CommitID: testCommitID(f, "c1"), ToTime: 1}),
	})
	if err != nil {
		f.Fatal(err)
	}
	start2Env, err := backupfmt.EncodeEnvelope(dbID, start2Payload)
	if err != nil {
		f.Fatal(err)
	}
	draft := backupfmt.TakeoverDraft{
		URL:           `file dir="/b"`,
		DestinationID: destID,
		LastItemIndex: 1,
		LastItemID:    st.ID,
		HistoryID:     h2ID,
		Summary: backupfmt.TakeoverSummary{
			DatabaseID:            dbID,
			PreviousHistoryNumber: 1,
			HistoryNumber:         2,
			HistoryID:             h2ID,
			Parent:                backupfmt.TakeoverParentCut{HistoryNumber: 1, CutTime: 1, Restorable: true},
			SourceKind:            backupfmt.TakeoverSourceRestored,
			ShardCount:            10,
			DiscardedFrom:         opt.Some(backupfmt.UnixNanos(1)),
			DiscardedTo:           opt.Some(backupfmt.UnixNanos(2)),
			UploadedBytes:         128,
			ReusedBytes:           256,
		},
	}
	for _, ts := range []backupfmt.TakeoverState{
		backupfmt.TakeoverSending{Draft: draft},
		backupfmt.TakeoverAsked{Draft: draft, Commit1ID: testCommitID(f, "c2"), StartBytes: start2Env},
		backupfmt.TakeoverWon{Draft: draft, Commit1ID: testCommitID(f, "c2"), StartBytes: start2Env, Identity: dh2, Restored: true},
	} {
		tb, err := backupfmt.EncodeBackupRecord(backupfmt.BackupRecord{Version: backupfmt.BackupRecordVersion, Takeover: ts})
		if err != nil {
			f.Fatal(err)
		}
		f.Add(tb)
	}
	f.Add([]byte(nil))
	f.Add([]byte{0xff})
	f.Fuzz(func(t *testing.T, data []byte) {
		var rec backupfmt.BackupRecord
		var err error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			rec, err = backupfmt.DecodeBackupRecord(data)
		})
		if err != nil {
			return
		}
		enc, err := backupfmt.EncodeBackupRecord(rec)
		if err != nil {
			t.Fatalf("EncodeBackupRecord: %v", err)
		}
		rt, err := backupfmt.DecodeBackupRecord(enc)
		if err != nil || !reflect.DeepEqual(rt, rec) {
			t.Fatalf("BackupRecord round-trip = %#v, %v; want %#v", rt, err, rec)
		}
	})
}

func FuzzParseDestinationID(f *testing.F) {
	f.Add(backupfmt.DestinationIDOf(testItemID(f, 0xab)).String())
	f.Add("")
	f.Add("00000000000000000000000000000000")
	f.Add("AB000000000000000000000000000000")
	f.Fuzz(func(t *testing.T, s string) {
		var id backupfmt.DestinationID
		var err error
		fuzzcheck.AllocPerByte(t, len(s), 128, func() {
			id, err = backupfmt.ParseDestinationID(s)
		})
		if err != nil {
			return
		}
		fuzzcheck.SameBytes(t, "destination ID", []byte(s), []byte(id.String()))
	})
}

func FuzzParseLogItemKey(f *testing.F) {
	dest := backupfmt.DestinationIDOf(testItemID(f, 0xcd))
	f.Add(backupfmt.FirstItemKey().String())
	k2, err := backupfmt.ItemKey(2, dest)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(k2.String())
	f.Add("")
	f.Add("log/00000000000000000002")
	f.Add("log/00000000000000000001-" + dest.String())
	f.Fuzz(func(t *testing.T, s string) {
		var key backupfmt.ObjectKey
		var err error
		fuzzcheck.AllocPerByte(t, len(s), 128, func() {
			key, err = backupfmt.ParseObjectKey(s)
		})
		if err != nil {
			return
		}
		parsed, ok := backupfmt.ParseLogItemKey(key)
		if !ok {
			return
		}
		var rebuilt backupfmt.ObjectKey
		if destID, hasDest := parsed.Destination.Get(); hasDest {
			rebuilt, err = backupfmt.ItemKey(parsed.Index, destID)
		} else {
			if parsed.Index != 1 {
				t.Fatalf("ParseLogItemKey(%q) omitted destination for index %d", s, parsed.Index)
			}
			rebuilt = backupfmt.FirstItemKey()
		}
		if err != nil {
			t.Fatalf("rebuild log item key: %v", err)
		}
		fuzzcheck.SameBytes(t, "log item key", []byte(s), []byte(rebuilt.String()))
	})
}
