package backupfmt_test

import (
	"bytes"
	"crypto/sha256"
	"reflect"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
)

func testHistoryID(t testing.TB, b byte) ids.HistoryID {
	t.Helper()
	raw := make([]byte, ids.HistoryIDSize)
	raw[0] = b
	id, err := ids.HistoryIDFromBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func testItemID(t testing.TB, b byte) backupfmt.ItemID {
	t.Helper()
	raw := make([]byte, backupfmt.ItemIDSize)
	raw[0] = b
	id, err := backupfmt.ItemIDFromBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func testProcessID(t testing.TB, b byte) backupfmt.ProcessID {
	t.Helper()
	raw := make([]byte, backupfmt.ProcessIDSize)
	raw[0] = b
	id, err := backupfmt.ProcessIDFromBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func testNonce(t testing.TB, b byte) backupfmt.CommitNonce {
	t.Helper()
	raw := make([]byte, backupfmt.CommitNonceSize)
	raw[0] = b
	n, err := backupfmt.CommitNonceFromBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func testCommitID(t testing.TB, tag string) backupfmt.CommitID {
	t.Helper()
	return backupfmt.CommitIDOf([]byte(tag))
}

func testIdentity(t testing.TB, db ids.DatabaseID, num ids.HistoryNumber, h byte) ids.DatabaseHistory {
	t.Helper()
	dh, err := ids.NewDatabaseHistory(db, num, testHistoryID(t, h))
	if err != nil {
		t.Fatal(err)
	}
	return dh
}

func testDestinationID(t testing.TB, b byte) backupfmt.DestinationID {
	t.Helper()
	return backupfmt.DestinationIDOf(testItemID(t, b))
}

func TestLedgerKeyConstructorsAndParsing(t *testing.T) {
	h1 := backupfmt.HistoryRef{Index: 1, ID: testHistoryID(t, 0x01)}
	h2 := backupfmt.HistoryRef{Index: 1, ID: testHistoryID(t, 0x02)}
	h3 := backupfmt.HistoryRef{Index: 2, ID: testHistoryID(t, 0x01)}
	dest := testDestinationID(t, 0xab)
	otherDest := testDestinationID(t, 0xcd)
	sum := sha256.Sum256([]byte("payload"))
	var wantHash [16]byte
	copy(wantHash[:], sum[:16])

	firstKey := backupfmt.FirstItemKey()
	if firstKey.String() != "log/00000000000000000001" {
		t.Fatalf("FirstItemKey() = %q, want log/00000000000000000001", firstKey.String())
	}
	if parsed, ok := backupfmt.ParseLogItemKey(firstKey); !ok || parsed.Index != 1 || parsed.Destination.IsSome() {
		t.Fatalf("ParseLogItemKey(first) = %+v, %t; want index 1 with no destination", parsed, ok)
	}
	if k1, err := backupfmt.ItemKey(1, dest); err != nil || k1 != firstKey {
		t.Fatalf("ItemKey(1, dest) = %q, %v; want %q", k1.String(), err, firstKey.String())
	}
	if rt, err := backupfmt.ParseObjectKey(firstKey.String()); err != nil || rt != firstKey {
		t.Fatalf("ParseObjectKey(%q) = %q, %v", firstKey.String(), rt.String(), err)
	}

	itemKey, err := backupfmt.ItemKey(7, dest)
	if err != nil {
		t.Fatal(err)
	}
	wantItemKey := "log/00000000000000000007-" + dest.String()
	if itemKey.String() != wantItemKey {
		t.Fatalf("ItemKey(7, dest) = %q, want %q", itemKey.String(), wantItemKey)
	}
	if parsed, ok := backupfmt.ParseLogItemKey(itemKey); !ok || parsed.Index != 7 || !reflect.DeepEqual(parsed.Destination, opt.Some(dest)) {
		t.Fatalf("ParseLogItemKey(%q) = %+v, %t; want index 7 dest %s", itemKey.String(), parsed, ok, dest.String())
	}
	if rt, err := backupfmt.ParseObjectKey(itemKey.String()); err != nil || rt != itemKey {
		t.Fatalf("ParseObjectKey(%q) = %q, %v", itemKey.String(), rt.String(), err)
	}
	if parsedDest, err := backupfmt.ParseDestinationID(dest.String()); err != nil || parsedDest != dest {
		t.Fatalf("ParseDestinationID(%q) = %v, %v; want %v", dest.String(), parsedDest, err, dest)
	}

	commitKey, err := backupfmt.CommitKey(dest, h1, 42)
	if err != nil {
		t.Fatal(err)
	}
	if rt, err := backupfmt.ParseObjectKey(commitKey.String()); err != nil || rt != commitKey {
		t.Fatalf("ParseObjectKey(%q) = %q, %v", commitKey.String(), rt.String(), err)
	}
	parsedCommit, ok := backupfmt.ParseHistoryObject(commitKey)
	if !ok {
		t.Fatalf("ParseHistoryObject(%q) failed", commitKey.String())
	}
	if want := (backupfmt.CommitObject{Destination: dest, History: h1, Seq: 42}); parsedCommit != want {
		t.Fatalf("ParseHistoryObject(commit) = %+v, want %+v", parsedCommit, want)
	}

	walKey, err := backupfmt.WALKey(dest, h1, 9, 3, 11, sum)
	if err != nil {
		t.Fatal(err)
	}
	if rt, err := backupfmt.ParseObjectKey(walKey.String()); err != nil || rt != walKey {
		t.Fatalf("ParseObjectKey(%q) = %q, %v", walKey.String(), rt.String(), err)
	}
	parsedWAL, ok := backupfmt.ParseHistoryObject(walKey)
	if !ok {
		t.Fatalf("ParseHistoryObject(%q) failed", walKey.String())
	}
	if want := (backupfmt.WALObject{Destination: dest, History: h1, Seq: 9, Boot: 3, N: 11, Hash: wantHash}); parsedWAL != want {
		t.Fatalf("ParseHistoryObject(wal) = %+v, want %+v", parsedWAL, want)
	}

	fileKey, err := backupfmt.FileKey(dest, h1, 3, "shard_2", 12, sum)
	if err != nil {
		t.Fatal(err)
	}
	if rt, err := backupfmt.ParseObjectKey(fileKey.String()); err != nil || rt != fileKey {
		t.Fatalf("ParseObjectKey(%q) = %q, %v", fileKey.String(), rt.String(), err)
	}
	parsedFile, ok := backupfmt.ParseHistoryObject(fileKey)
	if !ok {
		t.Fatalf("ParseHistoryObject(%q) failed", fileKey.String())
	}
	if want := (backupfmt.FileObject{Destination: dest, History: h1, Boot: 3, Shard: "shard_2", N: 12, Hash: wantHash}); parsedFile != want {
		t.Fatalf("ParseHistoryObject(file) = %+v, want %+v", parsedFile, want)
	}

	// DestinationPrefix and HistoryPrefix scope objects cleanly per destination and history.
	destPfx := backupfmt.DestinationPrefix(dest)
	if destPfx != "h/"+dest.String()+"/" {
		t.Fatalf("DestinationPrefix = %q, want %q", destPfx, "h/"+dest.String()+"/")
	}
	histPfx := backupfmt.HistoryPrefix(dest, h1)
	if histPfx != destPfx+"00000000000000000001-"+h1.ID.String()+"/" {
		t.Fatalf("HistoryPrefix = %q", histPfx)
	}
	for _, k := range []backupfmt.ObjectKey{commitKey, walKey, fileKey} {
		if !strings.HasPrefix(k.String(), destPfx) || !strings.HasPrefix(k.String(), histPfx) {
			t.Errorf("key %q missing prefix %q or %q", k.String(), destPfx, histPfx)
		}
		if strings.HasPrefix(k.String(), backupfmt.DestinationPrefix(otherDest)) {
			t.Errorf("key %q matched other destination prefix", k.String())
		}
	}

	// AfterHistory orders strictly after h1's objects and before h2 and h3.
	after := backupfmt.AfterHistory(dest, h1)
	for _, k := range []backupfmt.ObjectKey{commitKey, walKey, fileKey} {
		if k.String() >= after {
			t.Errorf("key %q is not before AfterHistory %q", k.String(), after)
		}
	}
	for _, next := range []backupfmt.HistoryRef{h2, h3} {
		k, err := backupfmt.CommitKey(dest, next, 1)
		if err != nil {
			t.Fatal(err)
		}
		if after >= k.String() {
			t.Errorf("AfterHistory %q is not before later key %q", after, k.String())
		}
	}

	// Invalid constructors.
	if _, err := backupfmt.ItemKey(0, dest); err == nil {
		t.Error("ItemKey(0, dest) succeeded")
	}
	if _, err := backupfmt.ItemKey(1, backupfmt.DestinationID{}); err == nil {
		t.Error("ItemKey(1, zero) succeeded")
	}
	if _, err := backupfmt.ItemKey(2, backupfmt.DestinationID{}); err == nil {
		t.Error("ItemKey(2, zero) succeeded")
	}
	if _, err := backupfmt.CommitKey(backupfmt.DestinationID{}, h1, 1); err == nil {
		t.Error("CommitKey accepted zero DestinationID")
	}
	if _, err := backupfmt.CommitKey(dest, backupfmt.HistoryRef{}, 1); err == nil {
		t.Error("CommitKey accepted zero HistoryRef")
	}
	if _, err := backupfmt.CommitKey(dest, h1, 0); err == nil {
		t.Error("CommitKey accepted seq 0")
	}
	if _, err := backupfmt.WALKey(backupfmt.DestinationID{}, h1, 1, 1, 1, sum); err == nil {
		t.Error("WALKey accepted zero DestinationID")
	}
	if _, err := backupfmt.WALKey(dest, h1, 0, 1, 1, sum); err == nil {
		t.Error("WALKey accepted seq 0")
	}
	if _, err := backupfmt.WALKey(dest, h1, 1, 0, 1, sum); err == nil {
		t.Error("WALKey accepted boot 0")
	}
	if _, err := backupfmt.WALKey(dest, h1, 1, 1, 0, sum); err == nil {
		t.Error("WALKey accepted object seq 0")
	}
	if _, err := backupfmt.FileKey(backupfmt.DestinationID{}, h1, 1, "meta", 1, sum); err == nil {
		t.Error("FileKey accepted zero DestinationID")
	}
	if _, err := backupfmt.FileKey(dest, h1, 0, "meta", 1, sum); err == nil {
		t.Error("FileKey accepted boot 0")
	}
	if _, err := backupfmt.FileKey(dest, h1, 1, "bad", 1, sum); err == nil {
		t.Error("FileKey accepted bad shard")
	}
	if _, err := backupfmt.FileKey(dest, h1, 1, "meta", 0, sum); err == nil {
		t.Error("FileKey accepted object seq 0")
	}

	h1Prefix := backupfmt.HistoryIndexPrefix(dest, 1) + h1.ID.String()
	zeroHash := strings.Repeat("0", 32)
	hHex := backupfmt.HistoryRef{Index: 1, ID: testHistoryID(t, 0xab)}
	invalid := []string{
		"log/00000000000000000000",
		"log/1",
		"log/00000000000000000001x",
		"log/00000000000000000001-" + dest.String(),
		"log/00000000000000000001-",
		"log/00000000000000000002",
		"log/00000000000000000002-",
		"log/00000000000000000002-" + zeroHash,
		"log/00000000000000000002-" + strings.ToUpper(dest.String()),
		"log/00000000000000000002-" + dest.String()[:31],
		"log/00000000000000000002-" + dest.String() + "0",
		"log/00000000000000000002-" + dest.String() + "x",
		"log/00000000000000000002-" + dest.String() + "-extra",
		"log/2-" + dest.String(),
		"log/00000000000000000000-" + dest.String(),
		"h/00000000000000000001-" + h1.ID.String() + "/main/c/00000000000000000001",
		"h/" + zeroHash + "/00000000000000000001-" + h1.ID.String() + "/main/c/00000000000000000001",
		"h/" + strings.ToUpper(dest.String()) + "/00000000000000000001-" + h1.ID.String() + "/main/c/00000000000000000001",
		"h/" + dest.String()[:31] + "/00000000000000000001-" + h1.ID.String() + "/main/c/00000000000000000001",
		"h/" + dest.String() + "/00000000000000000000-" + h1.ID.String() + "/main/c/00000000000000000001",
		"h/" + dest.String() + "/00000000000000000001-" + zeroHash + "/main/c/00000000000000000001",
		"h/" + dest.String() + "/00000000000000000001-" + strings.ToUpper(hHex.ID.String()) + "/main/c/00000000000000000001",
		h1Prefix + "/main/c/00000000000000000000",
		h1Prefix + "/main/w/00000000000000000000-00000000000000000001-00000000000000000001-" + zeroHash,
		h1Prefix + "/main/w/00000000000000000001-00000000000000000000-00000000000000000001-" + zeroHash,
		h1Prefix + "/main/w/00000000000000000001-00000000000000000001-00000000000000000000-" + zeroHash,
		h1Prefix + "/main/w/00000000000000000001-00000000000000000001-00000000000000000001-" + strings.Repeat("A", 32),
		h1Prefix + "/f/00000000000000000000/meta/00000000000000000001-" + zeroHash,
		h1Prefix + "/f/00000000000000000001/meta/00000000000000000000-" + zeroHash,
		h1Prefix + "/f/00000000000000000001/bad/00000000000000000001-" + zeroHash,
		h1Prefix + "/unknown/foo",
		"h/no-slash",
		"h/" + dest.String(),
		"h/" + dest.String() + "/no-slash",
		"h/" + dest.String() + "/nosdash/main/c/00000000000000000001",
	}
	for _, bad := range invalid {
		if got, err := backupfmt.ParseObjectKey(bad); err == nil {
			t.Errorf("ParseObjectKey(%q) succeeded with %q, want error", bad, got.String())
		}
	}

	// Ensure formatting helpers stay non-empty.
	if testItemID(t, 1).String() == "" || testProcessID(t, 1).String() == "" || testNonce(t, 1).String() == "" || testCommitID(t, "c1").String() == "" {
		t.Fatal("empty formatted ID")
	}
}

func TestLedgerIDConstructorsRejectZeroAndBadLength(t *testing.T) {
	zeros16 := make([]byte, 16)
	zeros32 := make([]byte, 32)
	if _, err := backupfmt.NewItemID(nil); err == nil {
		t.Error("NewItemID(nil) succeeded")
	}
	if _, err := backupfmt.NewItemID(bytes.NewReader(zeros16)); err == nil {
		t.Error("NewItemID(zeros) succeeded")
	}
	if _, err := backupfmt.ItemIDFromBytes(zeros16[:15]); err == nil {
		t.Error("ItemIDFromBytes(15) succeeded")
	}
	if _, err := backupfmt.DestinationIDFromBytes(zeros16); err == nil {
		t.Error("DestinationIDFromBytes(zeros) succeeded")
	}
	if _, err := backupfmt.DestinationIDFromBytes(zeros16[:15]); err == nil {
		t.Error("DestinationIDFromBytes(15) succeeded")
	}
	for _, bad := range []string{
		"",
		strings.Repeat("0", 32),
		strings.Repeat("A", 32),
		strings.Repeat("a", 31),
		strings.Repeat("a", 33),
		strings.Repeat("a", 31) + "z",
	} {
		if _, err := backupfmt.ParseDestinationID(bad); err == nil {
			t.Errorf("ParseDestinationID(%q) succeeded", bad)
		}
	}
	if _, err := backupfmt.ProcessIDFromBytes(zeros16); err == nil {
		t.Error("ProcessIDFromBytes(zeros) succeeded")
	}
	if _, err := backupfmt.CommitNonceFromBytes(zeros16); err == nil {
		t.Error("CommitNonceFromBytes(zeros) succeeded")
	}
	if _, err := backupfmt.CommitIDFromBytes(zeros32); err == nil {
		t.Error("CommitIDFromBytes(zeros) succeeded")
	}
	if _, err := backupfmt.CommitIDFromBytes(zeros32[:31]); err == nil {
		t.Error("CommitIDFromBytes(31) succeeded")
	}
}

func TestBaseFileObjectRoundTripAndValidation(t *testing.T) {
	dbID := testDBID(t)
	dest := testDestinationID(t, 1)
	otherDest := testDestinationID(t, 2)
	h := backupfmt.HistoryRef{Index: 1, ID: testHistoryID(t, 1)}
	sum := sha256.Sum256([]byte("kv"))
	fileKey, err := backupfmt.FileKey(dest, h, 1, "meta", 1, sum)
	if err != nil {
		t.Fatal(err)
	}
	walKey, err := backupfmt.WALKey(dest, h, 1, 1, 1, sum)
	if err != nil {
		t.Fatal(err)
	}
	bm := backupfmt.BaseManifest{
		Version:       backupfmt.ManifestVersion,
		DatabaseID:    dbID,
		ShardID:       "meta",
		CheckpointLSN: 5,
		Files:         []backupfmt.BaseFile{{Path: "kv/MANIFEST", SHA256: sum, Size: 2, Object: opt.Some(fileKey)}},
	}
	raw, err := backupfmt.EncodeBaseManifest(bm)
	if err != nil {
		t.Fatalf("EncodeBaseManifest: %v", err)
	}
	got, err := backupfmt.DecodeBaseManifest(raw)
	if err != nil || !reflect.DeepEqual(got, bm) {
		t.Fatalf("DecodeBaseManifest = %+v, %v; want %+v", got, err, bm)
	}
	bad := bm
	bad.Files = []backupfmt.BaseFile{{Path: "kv/MANIFEST", SHA256: sum, Size: 2, Object: opt.Some(walKey)}}
	if _, err := backupfmt.EncodeBaseManifest(bad); err == nil {
		t.Error("EncodeBaseManifest accepted WAL key in BaseFile.Object")
	}
	bad.Files = []backupfmt.BaseFile{{Path: "kv/MANIFEST", SHA256: sum, Size: 2, Object: opt.Some(backupfmt.MarkerKey())}}
	if _, err := backupfmt.EncodeBaseManifest(bad); err == nil {
		t.Error("EncodeBaseManifest accepted marker key in BaseFile.Object")
	}
	otherShardKey, err := backupfmt.FileKey(dest, h, 1, "global", 1, sum)
	if err != nil {
		t.Fatal(err)
	}
	bad.Files = []backupfmt.BaseFile{{Path: "kv/MANIFEST", SHA256: sum, Size: 2, Object: opt.Some(otherShardKey)}}
	if _, err := backupfmt.EncodeBaseManifest(bad); err == nil {
		t.Error("EncodeBaseManifest accepted file key of another shard")
	}
	otherSum := sha256.Sum256([]byte("other"))
	otherHashKey, err := backupfmt.FileKey(dest, h, 1, "meta", 1, otherSum)
	if err != nil {
		t.Fatal(err)
	}
	bad.Files = []backupfmt.BaseFile{{Path: "kv/MANIFEST", SHA256: sum, Size: 2, Object: opt.Some(otherHashKey)}}
	if _, err := backupfmt.EncodeBaseManifest(bad); err == nil {
		t.Error("EncodeBaseManifest accepted file key with mismatched hash")
	}
	otherDestKey, err := backupfmt.FileKey(otherDest, h, 1, "meta", 2, sum)
	if err != nil {
		t.Fatal(err)
	}
	bad.Files = []backupfmt.BaseFile{
		{Path: "kv/000001.sst", SHA256: sum, Size: 2, Object: opt.Some(fileKey)},
		{Path: "kv/MANIFEST", SHA256: sum, Size: 2, Object: opt.Some(otherDestKey)},
	}
	if _, err := backupfmt.EncodeBaseManifest(bad); err == nil {
		t.Error("EncodeBaseManifest accepted files from different destinations")
	}
	rawBad, err := proto.Marshal(&internalv1.BaseManifest{
		ManifestVersion: backupfmt.ManifestVersion,
		DatabaseId:      dbIDBytes(dbID),
		ShardId:         "meta",
		CheckpointLsn:   5,
		Files:           []*internalv1.BaseFile{{Path: "kv/MANIFEST", Sha256: sum[:], Size: 2, Object: otherShardKey.String()}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := backupfmt.DecodeBaseManifest(rawBad); err == nil {
		t.Error("DecodeBaseManifest accepted file key of another shard")
	}
	rawBadHash, err := proto.Marshal(&internalv1.BaseManifest{
		ManifestVersion: backupfmt.ManifestVersion,
		DatabaseId:      dbIDBytes(dbID),
		ShardId:         "meta",
		CheckpointLsn:   5,
		Files:           []*internalv1.BaseFile{{Path: "kv/MANIFEST", Sha256: sum[:], Size: 2, Object: otherHashKey.String()}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := backupfmt.DecodeBaseManifest(rawBadHash); err == nil {
		t.Error("DecodeBaseManifest accepted file key with mismatched hash")
	}
	rawBadDest, err := proto.Marshal(&internalv1.BaseManifest{
		ManifestVersion: backupfmt.ManifestVersion,
		DatabaseId:      dbIDBytes(dbID),
		ShardId:         "meta",
		CheckpointLsn:   5,
		Files: []*internalv1.BaseFile{
			{Path: "kv/000001.sst", Sha256: sum[:], Size: 2, Object: fileKey.String()},
			{Path: "kv/MANIFEST", Sha256: sum[:], Size: 2, Object: otherDestKey.String()},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := backupfmt.DecodeBaseManifest(rawBadDest); err == nil {
		t.Error("DecodeBaseManifest accepted files from different destinations")
	}
}

func dbIDBytes(id ids.DatabaseID) []byte {
	b := id.Bytes()
	return b[:]
}

func TestLedgerCodecsRoundTrip(t *testing.T) {
	dbID := testDBID(t)
	dest := testDestinationID(t, 1)
	h1 := backupfmt.HistoryRef{Index: 1, ID: testHistoryID(t, 1)}
	h2 := backupfmt.HistoryRef{Index: 2, ID: testHistoryID(t, 2)}
	id1 := testIdentity(t, dbID, 1, 1)
	id2 := testIdentity(t, dbID, 2, 2)
	sum := sha256.Sum256([]byte("obj"))
	fileKey, err := backupfmt.FileKey(dest, h1, 1, "meta", 1, sum)
	if err != nil {
		t.Fatal(err)
	}
	walKey, err := backupfmt.WALKey(dest, h1, 2, 1, 2, sum)
	if err != nil {
		t.Fatal(err)
	}
	cid1 := testCommitID(t, "c1")
	fl := backupfmt.Floor{
		Closed:     backupfmt.Place{History: 1, Seq: 1},
		Oldest:     backupfmt.Place{History: 1, Seq: 2},
		OldestTime: 0,
	}
	cut := backupfmt.Cut{History: h1, Seq: 3, CommitID: cid1, ToTime: 0}

	items := []backupfmt.Item{
		backupfmt.StartItem{
			Version: backupfmt.LogItemVersion, ID: testItemID(t, 1), WrittenAt: 0,
			Identity: id1, Current: h1,
		},
		backupfmt.StartItem{
			Version: backupfmt.LogItemVersion, ID: testItemID(t, 2), WrittenAt: 100,
			Identity: id2, Current: h2, Cut: opt.Some(cut), Floor: opt.Some(fl),
		},
		backupfmt.CloseItem{
			Version: backupfmt.LogItemVersion, ID: testItemID(t, 3), WrittenAt: 200,
			Identity: id2, Current: h2, Floor: fl, Retention: 0,
		},
		backupfmt.CloseItem{
			Version: backupfmt.LogItemVersion, ID: testItemID(t, 4), WrittenAt: 300,
			Identity: id2, Current: h2, Floor: fl, Retention: 3600_000_000_000,
		},
	}
	for i, it := range items {
		b, err := backupfmt.EncodeLogItem(it)
		if err != nil {
			t.Fatalf("EncodeLogItem[%d]: %v", i, err)
		}
		got, err := backupfmt.DecodeLogItem(b)
		if err != nil || !reflect.DeepEqual(got, it) {
			t.Fatalf("DecodeLogItem[%d] = %#v, %v; want %#v", i, got, err, it)
		}
	}

	commits := []backupfmt.Commit{
		{
			Version: backupfmt.CommitVersion,
			Place:   backupfmt.Place{History: 1, Seq: 1}, BootSeq: 1, BootID: testProcessID(t, 1),
			CutTime: 0, Restorable: false, Bases: backupfmt.NoBases{}, Nonce: testNonce(t, 1),
		},
		{
			Version: backupfmt.CommitVersion,
			Place:   backupfmt.Place{History: 1, Seq: 2}, PreviousCommitID: opt.Some(cid1),
			BootSeq: 1, BootID: testProcessID(t, 1), CutTime: -5, Restorable: true,
			Ends: []backupfmt.ShardEnd{{ShardID: "meta", LSN: 0, WalBytesSinceBase: 0, HoleLSN: opt.Some(logentry.LSN(0))}},
			WAL: []backupfmt.CommitWAL{
				{ShardID: "meta", FirstLSN: 1, LastLSN: 1, Payload: backupfmt.InlineWAL{Frames: []byte{}}},
				{ShardID: "global", FirstLSN: 2, LastLSN: 4, Payload: backupfmt.InlineWAL{Frames: []byte("frames")}},
				{ShardID: "shard_1", FirstLSN: 1, LastLSN: 3, Payload: backupfmt.ObjectWAL{Key: walKey}},
			},
			Bases: backupfmt.NewBases{State: backupfmt.BaseState{Bases: []backupfmt.ShardBase{{
				ShardID: "meta", CheckpointLSN: 0, CutTime: 0, Manifest: fileKey,
				LiveBytes: 0, WalFrom: backupfmt.Place{History: 1, Seq: 1}, TakenAt: 0,
			}}}},
			Nonce: testNonce(t, 2),
		},
		{
			Version: backupfmt.CommitVersion,
			Place:   backupfmt.Place{History: 1, Seq: 3}, PreviousCommitID: opt.Some(cid1),
			BootSeq: 1, BootID: testProcessID(t, 1), CutTime: 50, Restorable: false,
			LastRestorable: opt.Some(backupfmt.Place{History: 1, Seq: 2}),
			Bases:          backupfmt.BasesAt{Seq: 2},
			Nonce:          testNonce(t, 3),
		},
	}
	for i, c := range commits {
		b, err := backupfmt.EncodeCommit(c)
		if err != nil {
			t.Fatalf("EncodeCommit[%d]: %v", i, err)
		}
		got, id, err := backupfmt.DecodeCommit(b)
		if err != nil || !reflect.DeepEqual(got, c) || id != backupfmt.CommitIDOf(b) {
			t.Fatalf("DecodeCommit[%d] = %#v, %v, %v; want %#v", i, got, id, err, c)
		}
	}

	rec := backupfmt.BackupRecord{
		Version: backupfmt.BackupRecordVersion,
		Histories: []backupfmt.LocalHistory{{
			URL: "file:///backup",
			State: backupfmt.KnownLog{
				DestinationID: backupfmt.DestinationIDOf(items[0].ItemID()),
				LastItem:      backupfmt.KnownItem{Index: 1, Item: items[0]},
				LastCommit:    opt.Some(backupfmt.CommitRef{Seq: 2, ID: cid1}),
				SentCommitIDs: []backupfmt.CommitID{cid1},
			},
		}, {
			URL: "file:///sent",
			State: backupfmt.OpenStart{
				Identity:    items[1].ItemIdentity(),
				SentItemIDs: []backupfmt.ItemID{items[1].ItemID(), items[0].ItemID()},
			},
		}},
		Source:   opt.Some(backupfmt.BackupSource{DestinationID: dest, DatabaseID: dbID, Current: h2, Cut: cut}),
		Takeover: backupfmt.TakeoverNone{},
	}
	recBytes, err := backupfmt.EncodeBackupRecord(rec)
	if err != nil {
		t.Fatalf("EncodeBackupRecord: %v", err)
	}
	gotRec, err := backupfmt.DecodeBackupRecord(recBytes)
	if err != nil || !reflect.DeepEqual(gotRec, rec) {
		t.Fatalf("DecodeBackupRecord = %#v, %v; want %#v", gotRec, err, rec)
	}
}

func TestLedgerDecodeRejectsMissingAndInvalidFields(t *testing.T) {
	dbID := testDBID(t)
	dbBytes := dbID.Bytes()
	dest := testDestinationID(t, 1)
	otherDest := testDestinationID(t, 2)
	h1 := backupfmt.HistoryRef{Index: 1, ID: testHistoryID(t, 1)}
	h1Bytes := h1.ID.Bytes()
	idBytes := testItemID(t, 1).Bytes()
	bootBytes := testProcessID(t, 1).Bytes()
	nonceBytes := testNonce(t, 1).Bytes()
	cid := testCommitID(t, "c1").Bytes()
	sum := sha256.Sum256([]byte("obj"))
	fileKey, err := backupfmt.FileKey(dest, h1, 1, "meta", 1, sum)
	if err != nil {
		t.Fatal(err)
	}
	walKey, err := backupfmt.WALKey(dest, h1, 2, 1, 2, sum)
	if err != nil {
		t.Fatal(err)
	}
	otherDestFileKey, err := backupfmt.FileKey(otherDest, h1, 1, "global", 1, sum)
	if err != nil {
		t.Fatal(err)
	}
	otherDestWALKey, err := backupfmt.WALKey(otherDest, h1, 2, 1, 3, sum)
	if err != nil {
		t.Fatal(err)
	}
	marshal := func(m proto.Message) []byte {
		t.Helper()
		b, err := proto.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}

	validStart := func() *internalv1.LogItem {
		return &internalv1.LogItem{
			Version: 1, Kind: internalv1.LogKind_LOG_KIND_START, ItemId: idBytes[:],
			WrittenAtUnixNano: new(int64(10)), DatabaseId: dbBytes[:], Number: 1,
			Current: &internalv1.LogHistory{Index: 1, Id: h1Bytes[:]},
		}
	}
	validClose := func() *internalv1.LogItem {
		return &internalv1.LogItem{
			Version: 1, Kind: internalv1.LogKind_LOG_KIND_CLOSE, ItemId: idBytes[:],
			WrittenAtUnixNano: new(int64(10)), DatabaseId: dbBytes[:], Number: 1,
			Current: &internalv1.LogHistory{Index: 1, Id: h1Bytes[:]},
			Floor: &internalv1.LogFloor{
				Closed: &internalv1.LogPlace{History: 1, Seq: 1}, Oldest: &internalv1.LogPlace{History: 1, Seq: 2},
				OldestTimeUnixNano: new(int64(5)),
			},
			RetentionNanos: new(int64(100)),
		}
	}
	validOpenStart := func() *internalv1.OpenStart {
		return &internalv1.OpenStart{DatabaseId: dbBytes[:], Number: 1, HistoryId: h1Bytes[:], SentItemIds: [][]byte{idBytes[:]}}
	}
	sentItemIDs := func(n int) [][]byte {
		out := make([][]byte, n)
		for i := range out {
			b := testItemID(t, byte(i+1)).Bytes()
			out[i] = b[:]
		}
		return out
	}
	for name, tc := range map[string]struct {
		mut     func(*internalv1.LocalHistory)
		wantErr bool
	}{
		"valid":                {mut: func(*internalv1.LocalHistory) {}},
		"nothing sent":         {mut: func(m *internalv1.LocalHistory) { m.OpenStart.SentItemIds = nil }, wantErr: true},
		"64 sent IDs":          {mut: func(m *internalv1.LocalHistory) { m.OpenStart.SentItemIds = sentItemIDs(64) }},
		"65 sent IDs":          {mut: func(m *internalv1.LocalHistory) { m.OpenStart.SentItemIds = sentItemIDs(65) }, wantErr: true},
		"the same ID twice":    {mut: func(m *internalv1.LocalHistory) { m.OpenStart.SentItemIds = [][]byte{idBytes[:], idBytes[:]} }, wantErr: true},
		"short sent ID":        {mut: func(m *internalv1.LocalHistory) { m.OpenStart.SentItemIds = [][]byte{idBytes[:15]} }, wantErr: true},
		"zero sent ID":         {mut: func(m *internalv1.LocalHistory) { m.OpenStart.SentItemIds = [][]byte{make([]byte, 16)} }, wantErr: true},
		"missing database_id":  {mut: func(m *internalv1.LocalHistory) { m.OpenStart.DatabaseId = nil }, wantErr: true},
		"missing number":       {mut: func(m *internalv1.LocalHistory) { m.OpenStart.Number = 0 }, wantErr: true},
		"missing history_id":   {mut: func(m *internalv1.LocalHistory) { m.OpenStart.HistoryId = nil }, wantErr: true},
		"no start and no item": {mut: func(m *internalv1.LocalHistory) { m.OpenStart = nil }, wantErr: true},
		"beside a last item": {mut: func(m *internalv1.LocalHistory) {
			m.DestinationId, m.LastItem = idBytes[:], &internalv1.KnownItem{Index: 1, Item: validStart()}
		}, wantErr: true},
		"with a destination_id": {mut: func(m *internalv1.LocalHistory) { m.DestinationId = idBytes[:] }, wantErr: true},
		"with a last commit":    {mut: func(m *internalv1.LocalHistory) { m.LastCommit = &internalv1.CommitRef{Seq: 1, Id: cid[:]} }, wantErr: true},
		"with a sent commit ID": {mut: func(m *internalv1.LocalHistory) { m.SentCommitIds = [][]byte{cid[:]} }, wantErr: true},
	} {
		t.Run("open_start/"+name, func(t *testing.T) {
			m := &internalv1.LocalHistory{Url: "file:///a", OpenStart: validOpenStart()}
			tc.mut(m)
			_, err := backupfmt.DecodeBackupRecord(marshal(&internalv1.BackupRecord{Version: 1, Histories: []*internalv1.LocalHistory{m}}))
			if (err != nil) != tc.wantErr {
				t.Errorf("DecodeBackupRecord = %v, want an error: %t", err, tc.wantErr)
			}
		})
	}
	for name, mut := range map[string]func(*internalv1.LogItem){
		"missing version":      func(m *internalv1.LogItem) { m.Version = 0 },
		"missing kind":         func(m *internalv1.LogItem) { m.Kind = internalv1.LogKind_LOG_KIND_UNSPECIFIED },
		"missing item_id":      func(m *internalv1.LogItem) { m.ItemId = nil },
		"missing written_at":   func(m *internalv1.LogItem) { m.WrittenAtUnixNano = nil },
		"missing database_id":  func(m *internalv1.LogItem) { m.DatabaseId = nil },
		"missing number":       func(m *internalv1.LogItem) { m.Number = 0 },
		"missing current":      func(m *internalv1.LogItem) { m.Current = nil },
		"start with retention": func(m *internalv1.LogItem) { m.RetentionNanos = new(int64(1)) },
		"zero current ID":      func(m *internalv1.LogItem) { m.Current.Id = make([]byte, ids.HistoryIDSize) },
		"cut before number 2": func(m *internalv1.LogItem) {
			m.Current.Index = 2
			m.Cut = &internalv1.LogCut{History: &internalv1.LogHistory{Index: 1, Id: h1Bytes[:]}, Seq: 1, CommitId: cid[:], ToTimeUnixNano: new(int64(1))}
		},
		"cut missing to_time": func(m *internalv1.LogItem) {
			m.Number = 2
			m.Current.Index = 2
			m.Cut = &internalv1.LogCut{History: &internalv1.LogHistory{Index: 1, Id: h1Bytes[:]}, Seq: 1, CommitId: cid[:]}
		},
		"floor oldest < closed": func(m *internalv1.LogItem) {
			m.Floor = &internalv1.LogFloor{Closed: &internalv1.LogPlace{History: 1, Seq: 3}, Oldest: &internalv1.LogPlace{History: 1, Seq: 2}, OldestTimeUnixNano: new(int64(1))}
		},
		"floor missing oldest_time": func(m *internalv1.LogItem) {
			m.Floor = &internalv1.LogFloor{Closed: &internalv1.LogPlace{History: 1, Seq: 1}, Oldest: &internalv1.LogPlace{History: 1, Seq: 1}}
		},
		"floor ahead of current": func(m *internalv1.LogItem) {
			m.Floor = &internalv1.LogFloor{Closed: &internalv1.LogPlace{History: 2, Seq: 1}, Oldest: &internalv1.LogPlace{History: 2, Seq: 1}, OldestTimeUnixNano: new(int64(1))}
		},
	} {
		t.Run("start/"+name, func(t *testing.T) {
			m := validStart()
			mut(m)
			if _, err := backupfmt.DecodeLogItem(marshal(m)); err == nil {
				t.Errorf("DecodeLogItem accepted invalid start (%s)", name)
			}
		})
	}
	for name, mut := range map[string]func(*internalv1.LogItem){
		"close missing floor":     func(m *internalv1.LogItem) { m.Floor = nil },
		"close missing retention": func(m *internalv1.LogItem) { m.RetentionNanos = nil },
		"close negative ret":      func(m *internalv1.LogItem) { m.RetentionNanos = new(int64(-1)) },
		"close with cut": func(m *internalv1.LogItem) {
			m.Cut = &internalv1.LogCut{History: &internalv1.LogHistory{Index: 1, Id: h1Bytes[:]}, Seq: 1, CommitId: cid[:], ToTimeUnixNano: new(int64(1))}
		},
	} {
		t.Run("close/"+name, func(t *testing.T) {
			m := validClose()
			mut(m)
			if _, err := backupfmt.DecodeLogItem(marshal(m)); err == nil {
				t.Errorf("DecodeLogItem accepted invalid close (%s)", name)
			}
		})
	}

	otherShardFileKey, err := backupfmt.FileKey(dest, h1, 1, "global", 1, sum)
	if err != nil {
		t.Fatal(err)
	}
	validCommit := func() *internalv1.LedgerCommit {
		return &internalv1.LedgerCommit{
			Version: 1,
			Place:   &internalv1.LogPlace{History: 1, Seq: 2}, PreviousCommitId: cid[:],
			BootSeq: 1, BootId: bootBytes[:], CutTimeUnixNano: new(int64(10)),
			Restorable: new(true),
			Ends:       []*internalv1.ShardEnd{{ShardId: "meta", Lsn: new(uint64(1)), WalBytesSinceBase: new(uint64(0))}},
			Wal:        []*internalv1.CommitWal{{ShardId: "meta", FirstLsn: 1, LastLsn: 1, Payload: &internalv1.CommitWal_Object{Object: walKey.String()}}},
			Bases: &internalv1.LedgerCommit_NewState{NewState: &internalv1.BaseState{Bases: []*internalv1.ShardBase{{
				ShardId: "meta", CheckpointLsn: new(uint64(1)), CutTimeUnixNano: new(int64(5)),
				Manifest: fileKey.String(), LiveBytes: new(uint64(10)),
				WalFrom: &internalv1.LogPlace{History: 1, Seq: 1}, TakenAtUnixNano: new(int64(6)),
			}}}},
			Nonce: nonceBytes[:],
		}
	}
	for name, mut := range map[string]func(*internalv1.LedgerCommit){
		"missing version":            func(m *internalv1.LedgerCommit) { m.Version = 0 },
		"wrong version":              func(m *internalv1.LedgerCommit) { m.Version = 2 },
		"missing place":              func(m *internalv1.LedgerCommit) { m.Place = nil },
		"missing prev commit ID":     func(m *internalv1.LedgerCommit) { m.PreviousCommitId = nil },
		"seq 1 with prev ID":         func(m *internalv1.LedgerCommit) { m.Place.Seq = 1 },
		"missing boot_seq":           func(m *internalv1.LedgerCommit) { m.BootSeq = 0 },
		"boot_seq > seq":             func(m *internalv1.LedgerCommit) { m.BootSeq = 3 },
		"missing boot_id":            func(m *internalv1.LedgerCommit) { m.BootId = nil },
		"missing cut_time":           func(m *internalv1.LedgerCommit) { m.CutTimeUnixNano = nil },
		"missing restorable":         func(m *internalv1.LedgerCommit) { m.Restorable = nil },
		"missing nonce":              func(m *internalv1.LedgerCommit) { m.Nonce = nil },
		"unset bases":                func(m *internalv1.LedgerCommit) { m.Bases = nil },
		"unset bases non-restorable": func(m *internalv1.LedgerCommit) { m.Restorable = new(false); m.Bases = nil },
		"nil no_bases":               func(m *internalv1.LedgerCommit) { m.Bases = &internalv1.LedgerCommit_NoBases{} },
		"restorable with no_bases": func(m *internalv1.LedgerCommit) {
			m.Bases = &internalv1.LedgerCommit_NoBases{NoBases: &internalv1.NoBases{}}
		},
		"restorable with empty new_state": func(m *internalv1.LedgerCommit) {
			m.Bases = &internalv1.LedgerCommit_NewState{NewState: &internalv1.BaseState{}}
		},
		"non-restorable with empty new_state": func(m *internalv1.LedgerCommit) {
			m.Restorable = new(false)
			m.Bases = &internalv1.LedgerCommit_NewState{NewState: &internalv1.BaseState{}}
		},
		"base wrong shard": func(m *internalv1.LedgerCommit) { m.GetNewState().Bases[0].Manifest = otherShardFileKey.String() },
		"base mismatched destination": func(m *internalv1.LedgerCommit) {
			ns := m.GetNewState()
			ns.Bases = append(ns.Bases, &internalv1.ShardBase{
				ShardId: "global", CheckpointLsn: new(uint64(1)), CutTimeUnixNano: new(int64(5)),
				Manifest: otherDestFileKey.String(), LiveBytes: new(uint64(10)),
				WalFrom: &internalv1.LogPlace{History: 1, Seq: 1}, TakenAtUnixNano: new(int64(6)),
			})
		},
		"base mismatched destination without wal": func(m *internalv1.LedgerCommit) {
			m.Wal = nil
			ns := m.GetNewState()
			ns.Bases = append(ns.Bases, &internalv1.ShardBase{
				ShardId: "global", CheckpointLsn: new(uint64(1)), CutTimeUnixNano: new(int64(5)),
				Manifest: otherDestFileKey.String(), LiveBytes: new(uint64(10)),
				WalFrom: &internalv1.LogPlace{History: 1, Seq: 1}, TakenAtUnixNano: new(int64(6)),
			})
		},
		"wal and base different destinations": func(m *internalv1.LedgerCommit) {
			k, err := backupfmt.FileKey(otherDest, h1, 1, "meta", 1, sum)
			if err != nil {
				t.Fatal(err)
			}
			m.GetNewState().Bases[0].Manifest = k.String()
		},
		"wal mismatched destination": func(m *internalv1.LedgerCommit) {
			m.Wal = append(m.Wal, &internalv1.CommitWal{ShardId: "global", FirstLsn: 1, LastLsn: 1, Payload: &internalv1.CommitWal_Object{Object: otherDestWALKey.String()}})
		},
		"wal mismatched destination without bases": func(m *internalv1.LedgerCommit) {
			m.Restorable = new(false)
			m.Bases = &internalv1.LedgerCommit_NoBases{NoBases: &internalv1.NoBases{}}
			m.Wal = append(m.Wal, &internalv1.CommitWal{ShardId: "global", FirstLsn: 1, LastLsn: 1, Payload: &internalv1.CommitWal_Object{Object: otherDestWALKey.String()}})
		},
		"last_restorable >= self": func(m *internalv1.LedgerCommit) { m.LastRestorable = &internalv1.LogPlace{History: 1, Seq: 2} },
		"cut_date == cut_time":    func(m *internalv1.LedgerCommit) { m.CutDateUnixNano = new(int64(10)) },
		"cut_date > cut_time":     func(m *internalv1.LedgerCommit) { m.CutDateUnixNano = new(int64(11)) },
		"last_dated >= self":      func(m *internalv1.LedgerCommit) { m.LastDated = &internalv1.LogPlace{History: 1, Seq: 2} },
		"last_dated invalid":      func(m *internalv1.LedgerCommit) { m.LastDated = &internalv1.LogPlace{History: 0, Seq: 1} },
		"end missing lsn":         func(m *internalv1.LedgerCommit) { m.Ends[0].Lsn = nil },
		"end missing wal_bytes":   func(m *internalv1.LedgerCommit) { m.Ends[0].WalBytesSinceBase = nil },
		"duplicate end shard":     func(m *internalv1.LedgerCommit) { m.Ends = append(m.Ends, m.Ends[0]) },
		"wal missing payload":     func(m *internalv1.LedgerCommit) { m.Wal[0].Payload = nil },
		"wal wrong key kind": func(m *internalv1.LedgerCommit) {
			m.Wal[0].Payload = &internalv1.CommitWal_Object{Object: fileKey.String()}
		},
		"wal wrong history index": func(m *internalv1.LedgerCommit) {
			wrongHist := backupfmt.HistoryRef{Index: 2, ID: testHistoryID(t, 2)}
			k, err := backupfmt.WALKey(dest, wrongHist, 2, 1, 2, sum)
			if err != nil {
				t.Fatal(err)
			}
			m.Wal[0].Payload = &internalv1.CommitWal_Object{Object: k.String()}
		},
		"wal wrong seq": func(m *internalv1.LedgerCommit) {
			k, err := backupfmt.WALKey(dest, h1, 3, 1, 2, sum)
			if err != nil {
				t.Fatal(err)
			}
			m.Wal[0].Payload = &internalv1.CommitWal_Object{Object: k.String()}
		},
		"wal first_lsn 0":         func(m *internalv1.LedgerCommit) { m.Wal[0].FirstLsn = 0 },
		"wal last < first":        func(m *internalv1.LedgerCommit) { m.Wal[0].FirstLsn = 5; m.Wal[0].LastLsn = 4 },
		"base missing checkpoint": func(m *internalv1.LedgerCommit) { m.GetNewState().Bases[0].CheckpointLsn = nil },
		"base missing cut_time":   func(m *internalv1.LedgerCommit) { m.GetNewState().Bases[0].CutTimeUnixNano = nil },
		"base missing live_bytes": func(m *internalv1.LedgerCommit) { m.GetNewState().Bases[0].LiveBytes = nil },
		"base missing wal_from":   func(m *internalv1.LedgerCommit) { m.GetNewState().Bases[0].WalFrom = nil },
		"base missing taken_at":   func(m *internalv1.LedgerCommit) { m.GetNewState().Bases[0].TakenAtUnixNano = nil },
		"base wrong key kind":     func(m *internalv1.LedgerCommit) { m.GetNewState().Bases[0].Manifest = walKey.String() },
		"duplicate base shard": func(m *internalv1.LedgerCommit) {
			ns := m.GetNewState()
			ns.Bases = append(ns.Bases, ns.Bases[0])
		},
		"state_seq 0":     func(m *internalv1.LedgerCommit) { m.Bases = &internalv1.LedgerCommit_StateSeq{StateSeq: 0} },
		"state_seq >= sq": func(m *internalv1.LedgerCommit) { m.Bases = &internalv1.LedgerCommit_StateSeq{StateSeq: 2} },
	} {
		t.Run("commit/"+name, func(t *testing.T) {
			m := validCommit()
			mut(m)
			if _, _, err := backupfmt.DecodeCommit(marshal(m)); err == nil {
				t.Errorf("DecodeCommit accepted invalid commit (%s)", name)
			}
		})
	}
	if _, err := backupfmt.EncodeCommit(backupfmt.Commit{
		Version: backupfmt.CommitVersion,
		Place:   backupfmt.Place{History: 1, Seq: 1}, BootSeq: 1, BootID: testProcessID(t, 1), Nonce: testNonce(t, 1),
	}); err == nil {
		t.Error("EncodeCommit accepted nil Bases")
	}
	encodable := backupfmt.Commit{
		Version: backupfmt.CommitVersion,
		Place:   backupfmt.Place{History: 1, Seq: 1}, BootSeq: 1, BootID: testProcessID(t, 1), Nonce: testNonce(t, 1),
		Bases: backupfmt.NoBases{},
	}
	if _, err := backupfmt.EncodeCommit(encodable); err != nil {
		t.Fatalf("EncodeCommit: %v", err)
	}
	unversioned := encodable
	unversioned.Version = 0
	if _, err := backupfmt.EncodeCommit(unversioned); err == nil {
		t.Error("EncodeCommit accepted version 0")
	}
	emptyBases := encodable
	emptyBases.Bases = backupfmt.NewBases{}
	if _, err := backupfmt.EncodeCommit(emptyBases); err == nil {
		t.Error("EncodeCommit accepted empty NewBases")
	}
	if _, err := backupfmt.EncodeBackupRecord(backupfmt.BackupRecord{}); err == nil {
		t.Error("EncodeBackupRecord accepted version 0")
	}

	// StartItem floor consistency checks.
	h2Bytes := testHistoryID(t, 2).Bytes()
	startFloorCases := map[string]struct {
		index   uint64
		num     uint64
		hid     []byte
		cutSeq  uint64
		closed  *internalv1.LogPlace
		oldest  *internalv1.LogPlace
		wantErr bool
	}{
		"index1_no_cut_first":     {index: 1, num: 1, hid: h1Bytes[:], closed: &internalv1.LogPlace{History: 1, Seq: 1}, oldest: &internalv1.LogPlace{History: 1, Seq: 1}, wantErr: false},
		"index1_no_cut_past1":     {index: 1, num: 1, hid: h1Bytes[:], closed: &internalv1.LogPlace{History: 1, Seq: 1}, oldest: &internalv1.LogPlace{History: 1, Seq: 2}, wantErr: true},
		"index2_no_cut_first":     {index: 2, num: 2, hid: h2Bytes[:], closed: &internalv1.LogPlace{History: 2, Seq: 1}, oldest: &internalv1.LogPlace{History: 2, Seq: 1}, wantErr: false},
		"index2_no_cut_parent":    {index: 2, num: 2, hid: h2Bytes[:], closed: &internalv1.LogPlace{History: 1, Seq: 1}, oldest: &internalv1.LogPlace{History: 1, Seq: 1}, wantErr: true},
		"index2_no_cut_past1":     {index: 2, num: 2, hid: h2Bytes[:], closed: &internalv1.LogPlace{History: 2, Seq: 1}, oldest: &internalv1.LogPlace{History: 2, Seq: 2}, wantErr: true},
		"index2_cut_at_oldest":    {index: 2, num: 2, hid: h2Bytes[:], cutSeq: 3, closed: &internalv1.LogPlace{History: 1, Seq: 1}, oldest: &internalv1.LogPlace{History: 1, Seq: 3}, wantErr: false},
		"index2_cut_before_old":   {index: 2, num: 2, hid: h2Bytes[:], cutSeq: 3, closed: &internalv1.LogPlace{History: 1, Seq: 1}, oldest: &internalv1.LogPlace{History: 1, Seq: 4}, wantErr: true},
		"index2_cut_new_first":    {index: 2, num: 2, hid: h2Bytes[:], cutSeq: 3, closed: &internalv1.LogPlace{History: 2, Seq: 1}, oldest: &internalv1.LogPlace{History: 2, Seq: 1}, wantErr: false},
		"index2_cut_new_past1":    {index: 2, num: 2, hid: h2Bytes[:], cutSeq: 3, closed: &internalv1.LogPlace{History: 2, Seq: 1}, oldest: &internalv1.LogPlace{History: 2, Seq: 2}, wantErr: true},
		"index2_cut_mixed_parent": {index: 2, num: 2, hid: h2Bytes[:], cutSeq: 3, closed: &internalv1.LogPlace{History: 1, Seq: 1}, oldest: &internalv1.LogPlace{History: 2, Seq: 1}, wantErr: true},
	}
	for name, tc := range startFloorCases {
		t.Run("start_floor/"+name, func(t *testing.T) {
			m := validStart()
			m.Number = tc.num
			m.Current = &internalv1.LogHistory{Index: tc.index, Id: tc.hid}
			if tc.cutSeq > 0 {
				m.Cut = &internalv1.LogCut{
					History: &internalv1.LogHistory{Index: 1, Id: h1Bytes[:]}, Seq: tc.cutSeq,
					CommitId: cid[:], ToTimeUnixNano: new(int64(1)),
				}
			}
			m.Floor = &internalv1.LogFloor{Closed: tc.closed, Oldest: tc.oldest, OldestTimeUnixNano: new(int64(1))}
			_, err := backupfmt.DecodeLogItem(marshal(m))
			if tc.wantErr && err == nil {
				t.Errorf("DecodeLogItem accepted invalid start floor (%s)", name)
			}
			if !tc.wantErr && err != nil {
				t.Errorf("DecodeLogItem rejected valid start floor (%s): %v", name, err)
			}
		})
	}

	// StartItem at index >= 2 must have cut or floor; cut without floor is valid.
	t.Run("start_index2_without_cut_or_floor", func(t *testing.T) {
		own := testIdentity(t, dbID, 2, 2)
		st := backupfmt.StartItem{
			Version: backupfmt.LogItemVersion, ID: testItemID(t, 2), WrittenAt: 10,
			Identity: own, Current: backupfmt.HistoryRef{Index: 2, ID: own.HistoryID()},
		}
		if _, err := backupfmt.EncodeLogItem(st); err == nil {
			t.Error("EncodeLogItem accepted index 2 start with neither cut nor floor")
		}
		raw := validStart()
		raw.Number = 2
		raw.Current = &internalv1.LogHistory{Index: 2, Id: h2Bytes[:]}
		if _, err := backupfmt.DecodeLogItem(marshal(raw)); err == nil {
			t.Error("DecodeLogItem accepted index 2 start with neither cut nor floor")
		}
		// With cut and without floor: valid in both encode and decode.
		st.Cut = opt.Some(backupfmt.Cut{History: h1, Seq: 1, CommitID: testCommitID(t, "c1"), ToTime: 10})
		data, err := backupfmt.EncodeLogItem(st)
		if err != nil {
			t.Fatalf("EncodeLogItem rejected index 2 start with cut and no floor: %v", err)
		}
		if _, err := backupfmt.DecodeLogItem(data); err != nil {
			t.Fatalf("DecodeLogItem rejected index 2 start with cut and no floor: %v", err)
		}
	})

	// BackupRecord validation: version required; empty URL rejected.
	if _, err := backupfmt.DecodeBackupRecord(marshal(&internalv1.BackupRecord{})); err == nil {
		t.Error("DecodeBackupRecord accepted missing version")
	}
	if _, err := backupfmt.DecodeBackupRecord(marshal(&internalv1.BackupRecord{Version: 2})); err == nil {
		t.Error("DecodeBackupRecord accepted unsupported version")
	}
	if _, err := backupfmt.DecodeBackupRecord(marshal(&internalv1.BackupRecord{
		Version:   1,
		Histories: []*internalv1.LocalHistory{{Url: "", OpenStart: validOpenStart()}},
	})); err == nil {
		t.Error("DecodeBackupRecord accepted empty URL")
	}
	if _, err := backupfmt.DecodeBackupRecord(marshal(&internalv1.BackupRecord{
		Version:   1,
		Histories: []*internalv1.LocalHistory{{Url: "file:///a", DestinationId: idBytes[:], LastItem: &internalv1.KnownItem{Index: 0, Item: validStart()}}},
	})); err == nil {
		t.Error("DecodeBackupRecord accepted last item index 0")
	}
	if _, err := backupfmt.DecodeBackupRecord(marshal(&internalv1.BackupRecord{
		Version:   1,
		Histories: []*internalv1.LocalHistory{{Url: "file:///a", LastItem: &internalv1.KnownItem{Index: 1, Item: validStart()}}},
	})); err == nil {
		t.Error("DecodeBackupRecord accepted last item without destination_id")
	}
	otherIDBytes := testItemID(t, 2).Bytes()
	if _, err := backupfmt.DecodeBackupRecord(marshal(&internalv1.BackupRecord{
		Version:   1,
		Histories: []*internalv1.LocalHistory{{Url: "file:///a", DestinationId: otherIDBytes[:], LastItem: &internalv1.KnownItem{Index: 1, Item: validStart()}}},
	})); err == nil {
		t.Error("DecodeBackupRecord accepted mismatched destination_id for item 1")
	}
	if _, err := backupfmt.DecodeBackupRecord(marshal(&internalv1.BackupRecord{
		Version:   1,
		Histories: []*internalv1.LocalHistory{{Url: "file:///a", DestinationId: make([]byte, backupfmt.DestinationIDSize), LastItem: &internalv1.KnownItem{Index: 2, Item: validClose()}}},
	})); err == nil {
		t.Error("DecodeBackupRecord accepted zero destination_id")
	}
	if _, err := backupfmt.DecodeBackupRecord(marshal(&internalv1.BackupRecord{
		Version:   1,
		Histories: []*internalv1.LocalHistory{{Url: "file:///a", DestinationId: idBytes[:15], LastItem: &internalv1.KnownItem{Index: 2, Item: validClose()}}},
	})); err == nil {
		t.Error("DecodeBackupRecord accepted short destination_id")
	}
	later, err := backupfmt.DecodeBackupRecord(marshal(&internalv1.BackupRecord{
		Version:   1,
		Histories: []*internalv1.LocalHistory{{Url: "file:///a", DestinationId: otherIDBytes[:], LastItem: &internalv1.KnownItem{Index: 2, Item: validClose()}}},
	}))
	if err != nil {
		t.Fatalf("DecodeBackupRecord rejected distinct destination_id for item 2: %v", err)
	}
	// Item 1 also has the ID check, so only a later item shows that the record
	// needs a destination_id at all.
	if _, err := backupfmt.DecodeBackupRecord(marshal(&internalv1.BackupRecord{
		Version:   1,
		Histories: []*internalv1.LocalHistory{{Url: "file:///a", LastItem: &internalv1.KnownItem{Index: 2, Item: validClose()}}},
	})); err == nil {
		t.Error("DecodeBackupRecord accepted item 2 without destination_id")
	}
	laterKL := later.Histories[0].State.(backupfmt.KnownLog)
	laterKL.DestinationID = backupfmt.DestinationID{}
	later.Histories[0].State = laterKL
	if _, err := backupfmt.EncodeBackupRecord(later); err == nil {
		t.Error("EncodeBackupRecord accepted item 2 without destination_id")
	}
	if _, err := backupfmt.EncodeBackupRecord(backupfmt.BackupRecord{
		Version:   backupfmt.BackupRecordVersion,
		Histories: []backupfmt.LocalHistory{{URL: "file:///a"}},
	}); err == nil {
		t.Error("EncodeBackupRecord accepted nil local history state")
	}
	if _, err := backupfmt.DecodeBackupRecord(marshal(&internalv1.BackupRecord{
		Version:   1,
		Histories: []*internalv1.LocalHistory{{Url: "file:///a", DestinationId: otherIDBytes[:], LastItem: &internalv1.KnownItem{Index: 2, Item: validClose()}, LastCommit: &internalv1.CommitRef{Seq: 0, Id: cid[:]}}},
	})); err == nil {
		t.Error("DecodeBackupRecord accepted last commit seq 0")
	}
	full := backupfmt.OpenStart{Identity: testIdentity(t, dbID, 1, 1)}
	for i := range backupfmt.MaxSentItemIDs + 1 {
		full.SentItemIDs = append(full.SentItemIDs, testItemID(t, byte(i+1)))
	}
	if _, err := backupfmt.EncodeBackupRecord(backupfmt.BackupRecord{
		Version:   backupfmt.BackupRecordVersion,
		Histories: []backupfmt.LocalHistory{{URL: "file:///a", State: full}},
	}); err == nil {
		t.Error("EncodeBackupRecord accepted 65 sent item IDs")
	}
	for name, open := range map[string]backupfmt.OpenStart{
		"no sent item ID":     {Identity: testIdentity(t, dbID, 1, 1)},
		"a zero sent item ID": {Identity: testIdentity(t, dbID, 1, 1), SentItemIDs: []backupfmt.ItemID{{}}},
		"a zero identity":     {SentItemIDs: []backupfmt.ItemID{testItemID(t, 1)}},
	} {
		if _, err := backupfmt.EncodeBackupRecord(backupfmt.BackupRecord{
			Version:   backupfmt.BackupRecordVersion,
			Histories: []backupfmt.LocalHistory{{URL: "file:///a", State: open}},
		}); err == nil {
			t.Errorf("EncodeBackupRecord accepted an open start with %s", name)
		}
	}
	if _, err := backupfmt.EncodeLogItem(nil); err == nil {
		t.Error("EncodeLogItem(nil) succeeded")
	}
	if _, err := backupfmt.EncodeLogItem(backupfmt.StartItem{
		Version: backupfmt.LogItemVersion, ID: testItemID(t, 1), WrittenAt: 1,
		Identity: testIdentity(t, dbID, 1, 1),
		Current:  backupfmt.HistoryRef{Index: 1, ID: testHistoryID(t, 2)},
	}); err == nil {
		t.Error("EncodeLogItem accepted mismatched Identity and Current history ID")
	}
	markOnly := backupfmt.BackupRecord{
		Version:    backupfmt.BackupRecordVersion,
		Superseded: opt.Some(backupfmt.SupersededMark{Identity: testIdentity(t, dbID, 2, 1), ByHistory: 2}),
		Takeover:   backupfmt.TakeoverNone{},
	}
	encMark, err := backupfmt.EncodeBackupRecord(markOnly)
	if err != nil {
		t.Fatalf("EncodeBackupRecord(markOnly): %v", err)
	}
	decMark, err := backupfmt.DecodeBackupRecord(encMark)
	if err != nil || !reflect.DeepEqual(decMark, markOnly) {
		t.Fatalf("DecodeBackupRecord(markOnly) = %#v, %v; want %#v", decMark, err, markOnly)
	}
	for name, bad := range map[string]backupfmt.SupersededMark{
		"zero by_history": {Identity: testIdentity(t, dbID, 1, 1)},
		"zero identity":   {ByHistory: 2},
	} {
		if _, err := backupfmt.EncodeBackupRecord(backupfmt.BackupRecord{
			Version:    backupfmt.BackupRecordVersion,
			Superseded: opt.Some(bad),
			Takeover:   backupfmt.TakeoverNone{},
		}); err == nil {
			t.Errorf("EncodeBackupRecord accepted superseded mark with %s", name)
		}
	}
	// BackupRecord takeover state validation and round-trip.
	tStart := testIdentity(t, dbID, 2, 2)
	tDraft := backupfmt.TakeoverDraft{
		URL:           `file dir="/backup"`,
		DestinationID: dest,
		LastItemIndex: 1,
		LastItemID:    testItemID(t, 1),
		HistoryID:     tStart.HistoryID(),
		Summary: backupfmt.TakeoverSummary{
			DatabaseID:            dbID,
			PreviousHistoryNumber: 1,
			HistoryNumber:         2,
			HistoryID:             tStart.HistoryID(),
			Parent:                backupfmt.TakeoverParentCut{HistoryNumber: 1, CutTime: 10, Restorable: true},
			SourceKind:            backupfmt.TakeoverSourceRestored,
			ShardCount:            10,
			UploadedBytes:         128,
			ReusedBytes:           1024,
		},
	}
	tStartPayload, err := backupfmt.EncodeLogItem(backupfmt.StartItem{
		Version:   backupfmt.LogItemVersion,
		ID:        testItemID(t, 2),
		WrittenAt: 10,
		Identity:  tStart,
		Current:   backupfmt.HistoryRef{Index: 2, ID: tStart.HistoryID()},
		Cut:       opt.Some(backupfmt.Cut{History: h1, Seq: 1, CommitID: testCommitID(t, "c1"), ToTime: 10}),
	})
	if err != nil {
		t.Fatal(err)
	}
	tStartEnv, err := backupfmt.EncodeEnvelope(dbID, tStartPayload)
	if err != nil {
		t.Fatal(err)
	}
	for name, st := range map[string]backupfmt.TakeoverState{
		"sending": backupfmt.TakeoverSending{Draft: tDraft},
		"asked":   backupfmt.TakeoverAsked{Draft: tDraft, Commit1ID: testCommitID(t, "c2"), StartBytes: tStartEnv},
		"won":     backupfmt.TakeoverWon{Draft: tDraft, Commit1ID: testCommitID(t, "c2"), StartBytes: tStartEnv, Identity: tStart, Restored: true},
	} {
		rec := backupfmt.BackupRecord{Version: backupfmt.BackupRecordVersion, Takeover: st}
		enc, err := backupfmt.EncodeBackupRecord(rec)
		if err != nil {
			t.Fatalf("EncodeBackupRecord(%s): %v", name, err)
		}
		got, err := backupfmt.DecodeBackupRecord(enc)
		if err != nil || !reflect.DeepEqual(got, rec) {
			t.Fatalf("DecodeBackupRecord(%s) = %#v, %v; want %#v", name, got, err, rec)
		}
	}
	if _, err := backupfmt.EncodeBackupRecord(backupfmt.BackupRecord{Version: backupfmt.BackupRecordVersion}); err == nil {
		t.Error("EncodeBackupRecord accepted nil Takeover")
	}
	if _, err := backupfmt.EncodeBackupRecord(backupfmt.BackupRecord{
		Version:  backupfmt.BackupRecordVersion,
		Takeover: backupfmt.TakeoverWon{Draft: tDraft, Commit1ID: testCommitID(t, "c2"), StartBytes: tStartEnv, Identity: tStart, Restored: false},
	}); err == nil {
		t.Error("EncodeBackupRecord accepted won restored mismatch")
	}
	if _, err := backupfmt.DecodeBackupRecord(marshal(&internalv1.BackupRecord{
		Version:       1,
		TakeoverState: &internalv1.TakeoverState{},
	})); err == nil {
		t.Error("DecodeBackupRecord accepted empty TakeoverState")
	}
	if _, err := backupfmt.DecodeBackupRecord(marshal(&internalv1.BackupRecord{
		Version: 1,
		Source: &internalv1.BackupSource{
			DatabaseId: dbBytes[:],
			Current:    &internalv1.LogHistory{Index: 1, Id: h1Bytes[:]},
			Cut:        &internalv1.LogCut{History: &internalv1.LogHistory{Index: 1, Id: h1Bytes[:]}, Seq: 1, CommitId: cid[:], ToTimeUnixNano: new(int64(1))},
		},
	})); err == nil {
		t.Error("DecodeBackupRecord accepted BackupSource without destination_id")
	}
}

func TestBackupSourceFirstLocalChangeRoundTrip(t *testing.T) {
	dbID := testDBID(t)
	dest := testDestinationID(t, 1)
	h1 := backupfmt.HistoryRef{Index: 1, ID: testHistoryID(t, 1)}
	cut := backupfmt.Cut{History: h1, Seq: 1, CommitID: testCommitID(t, "c1"), ToTime: 100}
	for _, tc := range []struct {
		name string
		mark opt.Val[backupfmt.UnixNanos]
	}{
		{"unset", opt.None[backupfmt.UnixNanos]()},
		{"epoch_zero", opt.Some(backupfmt.UnixNanos(0))},
		{"positive", opt.Some(backupfmt.UnixNanos(1798470131480000000))},
		{"negative", opt.Some(backupfmt.UnixNanos(-42))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := backupfmt.BackupRecord{
				Version: backupfmt.BackupRecordVersion,
				Source: opt.Some(backupfmt.BackupSource{
					DestinationID:    dest,
					DatabaseID:       dbID,
					Current:          h1,
					Cut:              cut,
					FirstLocalChange: tc.mark,
				}),
				Takeover: backupfmt.TakeoverNone{},
			}
			enc, err := backupfmt.EncodeBackupRecord(rec)
			if err != nil {
				t.Fatalf("EncodeBackupRecord: %v", err)
			}
			got, err := backupfmt.DecodeBackupRecord(enc)
			if err != nil {
				t.Fatalf("DecodeBackupRecord: %v", err)
			}
			if !reflect.DeepEqual(got, rec) {
				t.Fatalf("round-trip = %#v, want %#v", got, rec)
			}
		})
	}
}
