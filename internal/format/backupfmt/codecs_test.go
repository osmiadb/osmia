package backupfmt_test

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash/crc32"
	"reflect"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
)

func testDBID(t *testing.T) ids.DatabaseID {
	t.Helper()
	id, err := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000001")
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func testWriterID(t *testing.T, s string) backupfmt.WriterID {
	t.Helper()
	id, err := backupfmt.ParseWriterID(s)
	if err != nil {
		t.Fatalf("ParseWriterID(%q): %v", s, err)
	}
	return id
}

func recomputeHeaderCRC(hdr *[backupfmt.EnvelopeHeaderSize]byte) {
	binary.LittleEndian.PutUint32(hdr[28:32], crc32.Checksum(hdr[0:28], crc32.MakeTable(crc32.Castagnoli)))
}

func TestEnvelopeRoundTripAndCorruption(t *testing.T) {
	dbID := testDBID(t)
	payload := []byte("backup payload bytes")
	env, err := backupfmt.EncodeEnvelope(dbID, payload)
	if err != nil {
		t.Fatalf("EncodeEnvelope: %v", err)
	}
	if got := len(env); got != backupfmt.EnvelopeHeaderSize+len(payload)+backupfmt.EnvelopeTrailerSize {
		t.Fatalf("envelope length = %d, want %d", got, backupfmt.EnvelopeHeaderSize+len(payload)+backupfmt.EnvelopeTrailerSize)
	}
	hdr, gotPayload, err := backupfmt.DecodeEnvelope(env)
	if err != nil {
		t.Fatalf("DecodeEnvelope: %v", err)
	}
	if hdr.Version != backupfmt.EnvelopeVersion || hdr.DatabaseID != dbID || string(gotPayload) != string(payload) {
		t.Fatalf("DecodeEnvelope = (%+v, %q), want (v%d %v, %q)", hdr, gotPayload, backupfmt.EnvelopeVersion, dbID, payload)
	}
	// Corrupt magic, version, header CRC, payload, and trailer.
	for _, tc := range []struct {
		name    string
		flip    int
		wantOff opt.Val[int64]
	}{
		{"magic", 0, opt.Some(int64(0))},
		{"version", 8, opt.Some(int64(28))},
		{"database_id", 12, opt.Some(int64(28))},
		{"header_crc", 31, opt.Some(int64(28))},
		{"payload", backupfmt.EnvelopeHeaderSize, opt.None[int64]()},
		{"payload_crc", len(env) - 1, opt.None[int64]()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := append([]byte(nil), env...)
			bad[tc.flip] ^= 0x01
			_, _, err := backupfmt.DecodeEnvelope(bad)
			if err == nil {
				t.Fatalf("DecodeEnvelope accepted corrupted %s", tc.name)
			}
			if wantOff, ok := tc.wantOff.Get(); ok {
				herr, matched := errors.AsType[*backupfmt.HeaderError](err)
				if !matched || herr.Offset != wantOff {
					t.Fatalf("HeaderError = (%+v, %v), want offset %d", herr, matched, wantOff)
				}
			}
		})
	}
	// Valid header CRC with unsupported version or all-zero DatabaseID must still fail.
	t.Run("unsupported_version_valid_crc", func(t *testing.T) {
		badHdr, err := backupfmt.EncodeEnvelopeHeader(dbID)
		if err != nil {
			t.Fatal(err)
		}
		binary.LittleEndian.PutUint32(badHdr[8:12], 2)
		recomputeHeaderCRC(&badHdr)
		_, err = backupfmt.DecodeEnvelopeHeader(badHdr[:])
		herr, ok := errors.AsType[*backupfmt.HeaderError](err)
		if !ok || herr.Offset != 8 {
			t.Fatalf("DecodeEnvelopeHeader err = %v, want *HeaderError at offset 8", err)
		}
	})
	t.Run("bad_magic_valid_crc", func(t *testing.T) {
		badHdr, err := backupfmt.EncodeEnvelopeHeader(dbID)
		if err != nil {
			t.Fatal(err)
		}
		badHdr[0] ^= 0x01
		recomputeHeaderCRC(&badHdr)
		_, err = backupfmt.DecodeEnvelopeHeader(badHdr[:])
		herr, ok := errors.AsType[*backupfmt.HeaderError](err)
		if !ok || herr.Offset != 0 {
			t.Fatalf("DecodeEnvelopeHeader err = %v, want *HeaderError at offset 0", err)
		}
	})
	t.Run("zero_database_id_valid_crc", func(t *testing.T) {
		badHdr, err := backupfmt.EncodeEnvelopeHeader(dbID)
		if err != nil {
			t.Fatal(err)
		}
		clear(badHdr[12:28])
		recomputeHeaderCRC(&badHdr)
		_, err = backupfmt.DecodeEnvelopeHeader(badHdr[:])
		herr, ok := errors.AsType[*backupfmt.HeaderError](err)
		if !ok || herr.Offset != 12 {
			t.Fatalf("DecodeEnvelopeHeader err = %v, want *HeaderError at offset 12", err)
		}
	})
	if _, err := backupfmt.EncodeEnvelopeHeader(ids.DatabaseID{}); err == nil {
		t.Error("EncodeEnvelopeHeader accepted zero DatabaseID")
	}
	if _, err := backupfmt.EncodeEnvelope(ids.DatabaseID{}, payload); err == nil {
		t.Error("EncodeEnvelope accepted zero DatabaseID")
	}
	if _, err := backupfmt.DecodeEnvelopeHeader(env[:31]); err == nil {
		t.Error("DecodeEnvelopeHeader accepted short header")
	}
	if _, _, err := backupfmt.DecodeEnvelope(env[:backupfmt.EnvelopeHeaderSize+backupfmt.EnvelopeTrailerSize-1]); err == nil {
		t.Error("DecodeEnvelope accepted truncated envelope")
	}
}

var invalidShardIDs = []ids.ShardID{
	"",
	"meta/x",
	"META",
	"a..b",
	"shard_0",
	"shard_01",
	"foo",
	"-",
	"shard_",
	ids.ShardID(strings.Repeat("a", 65)),
}

var invalidWriterIDs = []string{
	"",
	strings.Repeat("a", 129),
	".",
	"..",
	"a/b",
	`a\b`,
	"a..b",
	"bad writer",
}

var invalidBasePaths = []string{
	"",
	"/abs",
	"a//b",
	"a/./b",
	"../escape",
	"a/b/",
	`a\b`,
	"a\x00b",
}

func TestObjectKeyConstructors(t *testing.T) {
	if got := backupfmt.MarkerKey().String(); got != "marker" {
		t.Fatalf("MarkerKey = %q, want marker", got)
	}
	var _ dberr.Named = backupfmt.MarkerKey()
	if got := backupfmt.MarkerKey().IdentName(); got != "marker" {
		t.Fatalf("MarkerKey.IdentName = %q, want marker", got)
	}
	wID := testWriterID(t, "node-1")
	var _ dberr.Named = wID
	if got := wID.String(); got != "node-1" {
		t.Fatalf("WriterID.String = %q, want node-1", got)
	}
	if got := wID.IdentName(); got != "node-1" {
		t.Fatalf("WriterID.IdentName = %q, want node-1", got)
	}
	if got := testWriterID(t, "writer_A.1").String(); got != "writer_A.1" {
		t.Fatalf("WriterID.String = %q, want writer_A.1", got)
	}
	wm, err := backupfmt.WatermarksKey(wID)
	if err != nil || wm.String() != "watermarks/node-1.pb" {
		t.Fatalf("WatermarksKey = %q, %v", wm, err)
	}
	if _, err := backupfmt.WatermarksKey(backupfmt.WriterID{}); err == nil {
		t.Error("WatermarksKey accepted zero WriterID")
	}
	sum := sha256.Sum256([]byte("payload"))
	obj, err := backupfmt.ObjectBlobKey("shard_1", sum)
	if err != nil || obj.String() != "shards/shard_1/objects/"+hex.EncodeToString(sum[:]) {
		t.Fatalf("ObjectBlobKey = %q, %v", obj, err)
	}
	man, err := backupfmt.BaseManifestKey("meta", 42, 7)
	if err != nil || man.String() != "shards/meta/bases/00000000000000000042-0000000007/manifest.pb" {
		t.Fatalf("BaseManifestKey = %q, %v", man, err)
	}
	wal, err := backupfmt.WalSegmentKey("global", 1, 99)
	if err != nil || wal.String() != "shards/global/wal/00000000000000000001-00000000000000000099.wal" {
		t.Fatalf("WalSegmentKey = %q, %v", wal, err)
	}

	for _, bad := range invalidWriterIDs {
		if _, err := backupfmt.ParseWriterID(bad); err == nil {
			t.Errorf("ParseWriterID(%q) succeeded, want error", bad)
		}
	}
	for _, bad := range invalidShardIDs {
		if _, err := backupfmt.ObjectBlobKey(bad, sum); err == nil {
			t.Errorf("ObjectBlobKey(%q) succeeded, want error", bad)
		}
		if _, err := backupfmt.BaseManifestKey(bad, 1, 0); err == nil {
			t.Errorf("BaseManifestKey(%q) succeeded, want error", bad)
		}
		if _, err := backupfmt.WalSegmentKey(bad, 1, 1); err == nil {
			t.Errorf("WalSegmentKey(%q) succeeded, want error", bad)
		}
	}
	if _, err := backupfmt.BaseManifestKey("meta", 1, backupfmt.MaxBaseGen+1); err == nil {
		t.Error("BaseManifestKey accepted generation above MaxBaseGen")
	}
	if _, err := backupfmt.WalSegmentKey("meta", 0, 1); err == nil {
		t.Error("WalSegmentKey accepted firstLSN 0")
	}
	if _, err := backupfmt.WalSegmentKey("meta", 5, 4); err == nil {
		t.Error("WalSegmentKey accepted lastLSN < firstLSN")
	}
}

func TestCodecsRoundTripAndRejectInvalid(t *testing.T) {
	dbID := testDBID(t)
	mk := backupfmt.Marker{DatabaseID: dbID, CreatedAt: backupfmt.UnixNanos(123456)}
	mkBytes, err := backupfmt.EncodeMarker(mk)
	if err != nil {
		t.Fatalf("EncodeMarker: %v", err)
	}
	gotMK, err := backupfmt.DecodeMarker(mkBytes)
	if err != nil || gotMK != mk {
		t.Fatalf("DecodeMarker = %+v, %v, want %+v", gotMK, err, mk)
	}
	if _, err := backupfmt.EncodeMarker(backupfmt.Marker{}); err == nil {
		t.Error("EncodeMarker accepted zero DatabaseID")
	}

	sum := sha256.Sum256([]byte("kv"))
	bm := backupfmt.BaseManifest{
		Version:        backupfmt.ManifestVersion,
		DatabaseID:     dbID,
		ShardID:        "shard_1",
		CheckpointLSN:  42,
		Generation:     3,
		CutTime:        backupfmt.UnixNanos(999),
		CatalogVersion: 11,
		ShardMapEpoch:  2,
		Files: []backupfmt.BaseFile{
			{Path: "kv/MANIFEST", SHA256: sum, Size: 100, CRC32C: 0x12345678},
			{Path: "stream/000001.seg", SHA256: sum, Size: 200, CRC32C: 0x87654321},
		},
	}
	bmBytes, err := backupfmt.EncodeBaseManifest(bm)
	if err != nil {
		t.Fatalf("EncodeBaseManifest: %v", err)
	}
	gotBM, err := backupfmt.DecodeBaseManifest(bmBytes)
	if err != nil || !reflect.DeepEqual(gotBM, bm) {
		t.Fatalf("DecodeBaseManifest = %+v, %v, want %+v", gotBM, err, bm)
	}
	badVersion := bm
	badVersion.Version = backupfmt.ManifestVersion + 1
	if _, err := backupfmt.EncodeBaseManifest(badVersion); err == nil {
		t.Error("EncodeBaseManifest accepted unsupported version")
	}
	zeroBM := bm
	zeroBM.DatabaseID = ids.DatabaseID{}
	if _, err := backupfmt.EncodeBaseManifest(zeroBM); err == nil {
		t.Error("EncodeBaseManifest accepted zero DatabaseID")
	}
	for _, badShard := range invalidShardIDs {
		bad := bm
		bad.ShardID = badShard
		if _, err := backupfmt.EncodeBaseManifest(bad); err == nil {
			t.Errorf("EncodeBaseManifest accepted bad shard ID %q", badShard)
		}
	}
	for _, badPath := range invalidBasePaths {
		bad := bm
		bad.Files = []backupfmt.BaseFile{{Path: badPath, SHA256: sum}}
		if _, err := backupfmt.EncodeBaseManifest(bad); err == nil {
			t.Errorf("EncodeBaseManifest accepted bad path %q", badPath)
		}
	}
	dup := bm
	dup.Files = []backupfmt.BaseFile{{Path: "kv/a", SHA256: sum}, {Path: "kv/a", SHA256: sum}}
	if _, err := backupfmt.EncodeBaseManifest(dup); err == nil {
		t.Error("EncodeBaseManifest accepted duplicate file path")
	}
	manyDistinct := bm
	manyDistinct.Files = make([]backupfmt.BaseFile, 20)
	for i := range manyDistinct.Files {
		manyDistinct.Files[i] = backupfmt.BaseFile{Path: "f/" + strings.Repeat("x", i+1), SHA256: sum}
	}
	manyBytes, err := backupfmt.EncodeBaseManifest(manyDistinct)
	if err != nil {
		t.Fatalf("EncodeBaseManifest(20 distinct files): %v", err)
	}
	gotMany, err := backupfmt.DecodeBaseManifest(manyBytes)
	if err != nil || !reflect.DeepEqual(gotMany, manyDistinct) {
		t.Fatalf("DecodeBaseManifest(20 distinct files) = %v, want round-trip match", err)
	}
	manyDup := manyDistinct
	manyDup.Files = append([]backupfmt.BaseFile(nil), manyDistinct.Files...)
	manyDup.Files[19].Path = manyDup.Files[3].Path
	if _, err := backupfmt.EncodeBaseManifest(manyDup); err == nil {
		t.Error("EncodeBaseManifest accepted duplicate file path in large manifest")
	}

	for _, ref := range []opt.Val[logentry.LSN]{opt.None[logentry.LSN](), opt.Some(logentry.LSN(0)), opt.Some(logentry.LSN(77))} {
		wm := backupfmt.WalEntryMeta{LSN: 5, Time: backupfmt.UnixNanos(88), CatalogVersion: 3, ShardMapEpoch: 1, RefLSN: ref}
		b, err := backupfmt.EncodeWalEntryMeta(wm)
		if err != nil {
			t.Fatalf("EncodeWalEntryMeta: %v", err)
		}
		got, err := backupfmt.DecodeWalEntryMeta(b)
		if err != nil || got != wm {
			t.Fatalf("DecodeWalEntryMeta = %+v, %v, want %+v", got, err, wm)
		}
	}

	wID := testWriterID(t, "node-1")
	nw := backupfmt.NodeWatermarks{
		DatabaseID: dbID,
		WriterID:   wID,
		Watermarks: []backupfmt.ShardWatermark{
			{ShardID: "meta", ShippedLSN: 10, HighTime: backupfmt.UnixNanos(100)},
			{ShardID: "shard_1", ShippedLSN: 20, HighTime: backupfmt.UnixNanos(200)},
		},
	}
	nwBytes, err := backupfmt.EncodeNodeWatermarks(nw)
	if err != nil {
		t.Fatalf("EncodeNodeWatermarks: %v", err)
	}
	gotNW, err := backupfmt.DecodeNodeWatermarks(nwBytes)
	if err != nil || !reflect.DeepEqual(gotNW, nw) {
		t.Fatalf("DecodeNodeWatermarks = %+v, %v, want %+v", gotNW, err, nw)
	}
	zeroNW := nw
	zeroNW.DatabaseID = ids.DatabaseID{}
	if _, err := backupfmt.EncodeNodeWatermarks(zeroNW); err == nil {
		t.Error("EncodeNodeWatermarks accepted zero DatabaseID")
	}
	zeroWriter := nw
	zeroWriter.WriterID = backupfmt.WriterID{}
	if _, err := backupfmt.EncodeNodeWatermarks(zeroWriter); err == nil {
		t.Error("EncodeNodeWatermarks accepted zero WriterID")
	}
	for _, badShard := range invalidShardIDs {
		bad := nw
		bad.Watermarks = []backupfmt.ShardWatermark{{ShardID: badShard}}
		if _, err := backupfmt.EncodeNodeWatermarks(bad); err == nil {
			t.Errorf("EncodeNodeWatermarks accepted bad shard ID %q", badShard)
		}
	}
	dupNW := nw
	dupNW.Watermarks = []backupfmt.ShardWatermark{{ShardID: "meta"}, {ShardID: "meta"}}
	if _, err := backupfmt.EncodeNodeWatermarks(dupNW); err == nil {
		t.Error("EncodeNodeWatermarks accepted duplicate shard ID")
	}
	manyNW := nw
	manyNW.Watermarks = make([]backupfmt.ShardWatermark, 20)
	for i := range manyNW.Watermarks {
		manyNW.Watermarks[i] = backupfmt.ShardWatermark{ShardID: ids.ShardID("shard_" + strings.Repeat("1", i+1))}
	}
	manyNWBytes, err := backupfmt.EncodeNodeWatermarks(manyNW)
	if err != nil {
		t.Fatalf("EncodeNodeWatermarks(20 distinct shards): %v", err)
	}
	gotManyNW, err := backupfmt.DecodeNodeWatermarks(manyNWBytes)
	if err != nil || !reflect.DeepEqual(gotManyNW, manyNW) {
		t.Fatalf("DecodeNodeWatermarks(20 distinct shards) = %v, want round-trip match", err)
	}
}

func TestDecodeRejectsInvalidProtos(t *testing.T) {
	dbID := testDBID(t)
	idBytes := dbID.Bytes()
	zeroID := make([]byte, ids.DatabaseIDSize)
	sum := sha256.Sum256([]byte("kv"))

	marshal := func(msg proto.Message) []byte {
		t.Helper()
		b, err := proto.Marshal(msg)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}

	if _, err := backupfmt.DecodeMarker(marshal(&internalv1.Marker{DatabaseId: zeroID})); err == nil {
		t.Error("DecodeMarker accepted zero DatabaseID")
	}

	validBase := func() *internalv1.BaseManifest {
		return &internalv1.BaseManifest{
			ManifestVersion: backupfmt.ManifestVersion,
			DatabaseId:      idBytes[:],
			ShardId:         "shard_1",
			CheckpointLsn:   42,
			Generation:      1,
			Files: []*internalv1.BaseFile{
				{Path: "kv/MANIFEST", Sha256: sum[:], Size: 10},
			},
		}
	}

	for _, badVer := range []uint32{0, 2} {
		m := validBase()
		m.ManifestVersion = badVer
		if _, err := backupfmt.DecodeBaseManifest(marshal(m)); err == nil {
			t.Errorf("DecodeBaseManifest accepted manifest_version %d", badVer)
		}
	}
	for _, tc := range []struct {
		name string
		id   []byte
	}{
		{"empty", nil},
		{"zero", zeroID},
	} {
		m := validBase()
		m.DatabaseId = tc.id
		if _, err := backupfmt.DecodeBaseManifest(marshal(m)); err == nil {
			t.Errorf("DecodeBaseManifest accepted %s DatabaseID", tc.name)
		}
	}
	for _, badShard := range invalidShardIDs {
		m := validBase()
		m.ShardId = string(badShard)
		if _, err := backupfmt.DecodeBaseManifest(marshal(m)); err == nil {
			t.Errorf("DecodeBaseManifest accepted bad shard ID %q", badShard)
		}
	}
	overGen := validBase()
	overGen.Generation = uint64(backupfmt.MaxBaseGen) + 1
	if _, err := backupfmt.DecodeBaseManifest(marshal(overGen)); err == nil {
		t.Error("DecodeBaseManifest accepted generation above MaxBaseGen")
	}
	for _, badLen := range []int{0, 31} {
		m := validBase()
		m.Files = []*internalv1.BaseFile{{Path: "kv/MANIFEST", Sha256: make([]byte, badLen)}}
		if _, err := backupfmt.DecodeBaseManifest(marshal(m)); err == nil {
			t.Errorf("DecodeBaseManifest accepted sha256 length %d", badLen)
		}
	}
	for _, badPath := range invalidBasePaths {
		m := validBase()
		m.Files = []*internalv1.BaseFile{{Path: badPath, Sha256: sum[:]}}
		if _, err := backupfmt.DecodeBaseManifest(marshal(m)); err == nil {
			t.Errorf("DecodeBaseManifest accepted bad file path %q", badPath)
		}
	}
	dupSmall := validBase()
	dupSmall.Files = []*internalv1.BaseFile{
		{Path: "kv/a", Sha256: sum[:]},
		{Path: "kv/a", Sha256: sum[:]},
	}
	if _, err := backupfmt.DecodeBaseManifest(marshal(dupSmall)); err == nil {
		t.Error("DecodeBaseManifest accepted duplicate file path (<= 16)")
	}
	dupLarge := validBase()
	dupLarge.Files = make([]*internalv1.BaseFile, 20)
	for i := range dupLarge.Files {
		dupLarge.Files[i] = &internalv1.BaseFile{Path: "f/" + strings.Repeat("x", i+1), Sha256: sum[:]}
	}
	dupLarge.Files[19].Path = dupLarge.Files[3].Path
	if _, err := backupfmt.DecodeBaseManifest(marshal(dupLarge)); err == nil {
		t.Error("DecodeBaseManifest accepted duplicate file path (> 16)")
	}

	validWM := func() *internalv1.NodeWatermarks {
		return &internalv1.NodeWatermarks{
			DatabaseId: idBytes[:],
			WriterId:   "node-1",
			Watermarks: []*internalv1.ShardWatermark{
				{ShardId: "meta", ShippedLsn: 10, HighTimeUnixNano: 100},
			},
		}
	}
	zeroWMD := validWM()
	zeroWMD.DatabaseId = zeroID
	if _, err := backupfmt.DecodeNodeWatermarks(marshal(zeroWMD)); err == nil {
		t.Error("DecodeNodeWatermarks accepted zero DatabaseID")
	}
	for _, badWriter := range invalidWriterIDs {
		m := validWM()
		m.WriterId = badWriter
		if _, err := backupfmt.DecodeNodeWatermarks(marshal(m)); err == nil {
			t.Errorf("DecodeNodeWatermarks accepted bad writer ID %q", badWriter)
		}
	}
	for _, badShard := range invalidShardIDs {
		m := validWM()
		m.Watermarks = []*internalv1.ShardWatermark{{ShardId: string(badShard)}}
		if _, err := backupfmt.DecodeNodeWatermarks(marshal(m)); err == nil {
			t.Errorf("DecodeNodeWatermarks accepted bad shard ID %q", badShard)
		}
	}
	dupWMSmall := validWM()
	dupWMSmall.Watermarks = []*internalv1.ShardWatermark{{ShardId: "meta"}, {ShardId: "meta"}}
	if _, err := backupfmt.DecodeNodeWatermarks(marshal(dupWMSmall)); err == nil {
		t.Error("DecodeNodeWatermarks accepted duplicate shard ID (<= 16)")
	}
	dupWMLarge := validWM()
	dupWMLarge.Watermarks = make([]*internalv1.ShardWatermark, 20)
	for i := range dupWMLarge.Watermarks {
		dupWMLarge.Watermarks[i] = &internalv1.ShardWatermark{ShardId: "shard_" + strings.Repeat("1", i+1)}
	}
	dupWMLarge.Watermarks[19].ShardId = dupWMLarge.Watermarks[4].ShardId
	if _, err := backupfmt.DecodeNodeWatermarks(marshal(dupWMLarge)); err == nil {
		t.Error("DecodeNodeWatermarks accepted duplicate shard ID (> 16)")
	}
}

func TestParseObjectKeyRoundTripAndRejection(t *testing.T) {
	sum := sha256.Sum256([]byte("payload"))
	writer := testWriterID(t, "node-1.local_2")
	valid := []backupfmt.ObjectKey{
		backupfmt.MarkerKey(),
		backupfmt.CreateCheckKey(),
		mustKey(t, func() (backupfmt.ObjectKey, error) { return backupfmt.WatermarksKey(writer) }),
		mustKey(t, func() (backupfmt.ObjectKey, error) { return backupfmt.ObjectBlobKey("meta", sum) }),
		mustKey(t, func() (backupfmt.ObjectKey, error) { return backupfmt.ObjectBlobKey("global", sum) }),
		mustKey(t, func() (backupfmt.ObjectKey, error) { return backupfmt.ObjectBlobKey("shard_42", sum) }),
		mustKey(t, func() (backupfmt.ObjectKey, error) { return backupfmt.BaseManifestKey("meta", 0, 0) }),
		mustKey(t, func() (backupfmt.ObjectKey, error) {
			return backupfmt.BaseManifestKey("shard_7", 12345, backupfmt.MaxBaseGen)
		}),
		mustKey(t, func() (backupfmt.ObjectKey, error) { return backupfmt.WalSegmentKey("meta", 1, 1) }),
		mustKey(t, func() (backupfmt.ObjectKey, error) { return backupfmt.WalSegmentKey("shard_1", 10, 200) }),
	}
	for _, want := range valid {
		got, err := backupfmt.ParseObjectKey(want.String())
		if err != nil {
			t.Errorf("ParseObjectKey(%q) unexpected error: %v", want.String(), err)
			continue
		}
		if got != want {
			t.Errorf("ParseObjectKey(%q) = %q, want %q", want.String(), got.String(), want.String())
		}
	}
	hexSum := hex.EncodeToString(sum[:])
	invalid := []string{
		"",
		"/marker",
		"marker/",
		"create-check/",
		"probe",
		"unknown",
		"watermarks/../x.pb",
		"watermarks/node-1.txt",
		"shards/meta/objects/" + strings.ToUpper(hexSum),
		"shards/meta/objects/" + hexSum[:63],
		"shards/meta/objects/" + hexSum + "0",
		"shards/shard_0/objects/" + hexSum,
		"shards/bad/objects/" + hexSum,
		"shards/meta/bases/1-0/manifest.pb",
		"shards/meta/bases/00000000000000000001-0000000000/other.pb",
		"shards/meta/bases/00000000000000000001-9999999999x/manifest.pb",
		"shards/meta/bases/00000000000000000001-0000000000/manifest.pb/extra",
		"shards/meta/wal/00000000000000000000-00000000000000000001.wal",
		"shards/meta/wal/00000000000000000005-00000000000000000004.wal",
		"shards/meta/wal/5-6.wal",
		"shards/meta/wal/00000000000000000005-00000000000000000006.bin",
		"shards/meta/other/foo",
	}
	for _, bad := range invalid {
		if got, err := backupfmt.ParseObjectKey(bad); err == nil {
			t.Errorf("ParseObjectKey(%q) succeeded with %q, want error", bad, got.String())
		}
	}
}

func mustKey(t *testing.T, fn func() (backupfmt.ObjectKey, error)) backupfmt.ObjectKey {
	t.Helper()
	k, err := fn()
	if err != nil {
		t.Fatal(err)
	}
	return k
}
