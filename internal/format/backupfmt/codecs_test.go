package backupfmt_test

import (
	"crypto/sha256"
	"encoding/binary"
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
}

func TestCodecsRoundTripAndRejectInvalid(t *testing.T) {
	dbID := testDBID(t)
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
}

func TestParseObjectKeyRoundTripAndRejection(t *testing.T) {
	for _, want := range []backupfmt.ObjectKey{backupfmt.MarkerKey(), backupfmt.CreateCheckKey()} {
		if got, err := backupfmt.ParseObjectKey(want.String()); err != nil || got != want {
			t.Fatalf("ParseObjectKey(%q) = %q, %v", want.String(), got.String(), err)
		}
	}
	invalid := []string{
		"",
		"/marker",
		"marker/",
		"create-check/",
		"probe",
		"unknown",
		"watermarks/node-1.pb",
		"shards/meta/objects/" + strings.Repeat("a", 64),
		"shards/meta/bases/00000000000000000001-0000000000/manifest.pb",
		"shards/meta/wal/00000000000000000001-00000000000000000002.wal",
	}
	for _, bad := range invalid {
		if got, err := backupfmt.ParseObjectKey(bad); err == nil {
			t.Errorf("ParseObjectKey(%q) succeeded with %q, want error", bad, got.String())
		}
	}
}
