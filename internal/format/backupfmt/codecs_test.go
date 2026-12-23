package backupfmt_test

import (
	"crypto/sha256"
	"encoding/hex"
	"reflect"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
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
		name string
		flip int
	}{
		{"magic", 0},
		{"version", 8},
		{"database_id", 12},
		{"header_crc", 31},
		{"payload", backupfmt.EnvelopeHeaderSize},
		{"payload_crc", len(env) - 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := append([]byte(nil), env...)
			bad[tc.flip] ^= 0x01
			if _, _, err := backupfmt.DecodeEnvelope(bad); err == nil {
				t.Fatalf("DecodeEnvelope accepted corrupted %s", tc.name)
			}
		})
	}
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

func TestObjectKeyConstructors(t *testing.T) {
	if got := backupfmt.MarkerKey().String(); got != "marker" {
		t.Fatalf("MarkerKey = %q, want marker", got)
	}
	var _ dberr.Named = backupfmt.MarkerKey()
	if got := backupfmt.MarkerKey().IdentName(); got != "marker" {
		t.Fatalf("MarkerKey.IdentName = %q, want marker", got)
	}
	wm, err := backupfmt.WatermarksKey("node-1")
	if err != nil || wm.String() != "watermarks/node-1.pb" {
		t.Fatalf("WatermarksKey = %q, %v", wm, err)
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

	for _, bad := range []string{"", ".", "..", "a/b", `a\b`, "a..b", "bad writer"} {
		if _, err := backupfmt.WatermarksKey(bad); err == nil {
			t.Errorf("WatermarksKey(%q) succeeded, want error", bad)
		}
	}
	for _, bad := range []ids.ShardID{"", "meta/x", "META", "a..b", ids.ShardID(strings.Repeat("a", 65))} {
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
	mk := backupfmt.Marker{DatabaseID: dbID, CreatedAtUnixNano: 123456}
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
		Version:         backupfmt.ManifestVersion,
		DatabaseID:      dbID,
		ShardID:         "shard_1",
		CheckpointLSN:   42,
		Generation:      3,
		CutTimeUnixNano: 999,
		CatalogVersion:  11,
		ShardMapEpoch:   2,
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
	for _, badPath := range []string{"", "/abs", "a//b", "a/./b", "../escape", "a/b/", `a\b`, "a\x00b"} {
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
	manyDup := bm
	manyDup.Files = make([]backupfmt.BaseFile, 20)
	for i := range manyDup.Files {
		manyDup.Files[i] = backupfmt.BaseFile{Path: "f/" + strings.Repeat("x", i+1), SHA256: sum}
	}
	manyDup.Files[19].Path = manyDup.Files[3].Path
	if _, err := backupfmt.EncodeBaseManifest(manyDup); err == nil {
		t.Error("EncodeBaseManifest accepted duplicate file path in large manifest")
	}

	for _, ref := range []opt.Val[logentry.LSN]{opt.None[logentry.LSN](), opt.Some(logentry.LSN(0)), opt.Some(logentry.LSN(77))} {
		wm := backupfmt.WalEntryMeta{LSN: 5, TimeUnixNano: 88, CatalogVersion: 3, ShardMapEpoch: 1, RefLSN: ref}
		b, err := backupfmt.EncodeWalEntryMeta(wm)
		if err != nil {
			t.Fatalf("EncodeWalEntryMeta: %v", err)
		}
		got, err := backupfmt.DecodeWalEntryMeta(b)
		if err != nil || got != wm {
			t.Fatalf("DecodeWalEntryMeta = %+v, %v, want %+v", got, err, wm)
		}
	}

	nw := backupfmt.NodeWatermarks{
		DatabaseID: dbID,
		WriterID:   "node-1",
		Watermarks: []backupfmt.ShardWatermark{
			{ShardID: "meta", ShippedLSN: 10, HighTimeUnixNano: 100},
			{ShardID: "shard_1", ShippedLSN: 20, HighTimeUnixNano: 200},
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
	dupNW := nw
	dupNW.Watermarks = []backupfmt.ShardWatermark{{ShardID: "meta"}, {ShardID: "meta"}}
	if _, err := backupfmt.EncodeNodeWatermarks(dupNW); err == nil {
		t.Error("EncodeNodeWatermarks accepted duplicate shard ID")
	}
}
