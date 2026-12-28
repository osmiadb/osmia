package backupfmt_test

import (
	"crypto/sha256"
	"encoding/binary"
	"hash/crc32"
	"reflect"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

func seedDBID(f *testing.F) ids.DatabaseID {
	f.Helper()
	id, err := ids.ParseDatabaseID("019512ef-0000-7000-8000-000000000001")
	if err != nil {
		f.Fatal(err)
	}
	return id
}

func FuzzDecodeEnvelopeHeader(f *testing.F) {
	hdr, err := backupfmt.EncodeEnvelopeHeader(seedDBID(f))
	if err != nil {
		f.Fatal(err)
	}
	f.Add(hdr[:])
	f.Add([]byte(nil))
	f.Add(make([]byte, backupfmt.EnvelopeHeaderSize))
	f.Fuzz(func(t *testing.T, data []byte) {
		var got backupfmt.EnvelopeHeader
		var err error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			got, err = backupfmt.DecodeEnvelopeHeader(data)
		})
		if err != nil {
			return
		}
		again, err := backupfmt.EncodeEnvelopeHeader(got.DatabaseID)
		if err != nil {
			t.Fatalf("EncodeEnvelopeHeader: %v", err)
		}
		fuzzcheck.SameBytes(t, "envelope header", data, again[:])
	})
}

func FuzzDecodeEnvelope(f *testing.F) {
	env, err := backupfmt.EncodeEnvelope(seedDBID(f), []byte("hello"))
	if err != nil {
		f.Fatal(err)
	}
	f.Add(env)
	f.Add([]byte(nil))
	f.Add(make([]byte, backupfmt.EnvelopeHeaderSize+backupfmt.EnvelopeTrailerSize))
	f.Fuzz(func(t *testing.T, data []byte) {
		var hdr backupfmt.EnvelopeHeader
		var payload []byte
		var err error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			hdr, payload, err = backupfmt.DecodeEnvelope(data)
		})
		if err != nil {
			return
		}
		again, err := backupfmt.EncodeEnvelope(hdr.DatabaseID, payload)
		if err != nil {
			t.Fatalf("EncodeEnvelope: %v", err)
		}
		fuzzcheck.SameBytes(t, "envelope", data, again)
	})
}

func FuzzDecodeMarker(f *testing.F) {
	data, err := backupfmt.EncodeMarker(backupfmt.Marker{DatabaseID: seedDBID(f), CreatedAt: 10})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(data)
	f.Add([]byte(nil))
	f.Add([]byte{0xff})
	f.Fuzz(func(t *testing.T, data []byte) {
		var m backupfmt.Marker
		var err error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			m, err = backupfmt.DecodeMarker(data)
		})
		if err != nil {
			return
		}
		enc, err := backupfmt.EncodeMarker(m)
		if err != nil {
			t.Fatalf("EncodeMarker: %v", err)
		}
		rt, err := backupfmt.DecodeMarker(enc)
		if err != nil || rt != m {
			t.Fatalf("Marker round-trip = %+v, %v, want %+v", rt, err, m)
		}
	})
}

func FuzzDecodeBaseManifest(f *testing.F) {
	sum := sha256.Sum256([]byte("obj"))
	data, err := backupfmt.EncodeBaseManifest(backupfmt.BaseManifest{
		Version:        backupfmt.ManifestVersion,
		DatabaseID:     seedDBID(f),
		ShardID:        "shard_1",
		CheckpointLSN:  10,
		Generation:     2,
		CutTime:        500,
		CatalogVersion: 3,
		ShardMapEpoch:  1,
		Files:          []backupfmt.BaseFile{{Path: "kv/MANIFEST", SHA256: sum, Size: 3, CRC32C: crc32.Checksum([]byte("obj"), crc32.MakeTable(crc32.Castagnoli))}},
	})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(data)
	f.Add([]byte(nil))
	f.Add([]byte{0xff})
	badVer, err := proto.Marshal(&internalv1.BaseManifest{ManifestVersion: 2})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(badVer)
	f.Fuzz(func(t *testing.T, data []byte) {
		var m backupfmt.BaseManifest
		var err error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			m, err = backupfmt.DecodeBaseManifest(data)
		})
		if err != nil {
			return
		}
		enc, err := backupfmt.EncodeBaseManifest(m)
		if err != nil {
			t.Fatalf("EncodeBaseManifest: %v", err)
		}
		rt, err := backupfmt.DecodeBaseManifest(enc)
		if err != nil || !reflect.DeepEqual(rt, m) {
			t.Fatalf("BaseManifest round-trip = %+v, %v, want %+v", rt, err, m)
		}
	})
}

func FuzzDecodeWalEntryMeta(f *testing.F) {
	for _, ref := range []opt.Val[logentry.LSN]{opt.None[logentry.LSN](), opt.Some(logentry.LSN(0)), opt.Some(logentry.LSN(42))} {
		data, err := backupfmt.EncodeWalEntryMeta(backupfmt.WalEntryMeta{
			LSN: 7, Time: 100, CatalogVersion: 2, ShardMapEpoch: 1, RefLSN: ref,
		})
		if err != nil {
			f.Fatal(err)
		}
		f.Add(data)
	}
	f.Add([]byte(nil))
	f.Add([]byte{0xff})
	f.Fuzz(func(t *testing.T, data []byte) {
		var m backupfmt.WalEntryMeta
		var err error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			m, err = backupfmt.DecodeWalEntryMeta(data)
		})
		if err != nil {
			return
		}
		enc, err := backupfmt.EncodeWalEntryMeta(m)
		if err != nil {
			t.Fatalf("EncodeWalEntryMeta: %v", err)
		}
		rt, err := backupfmt.DecodeWalEntryMeta(enc)
		if err != nil || rt != m {
			t.Fatalf("WalEntryMeta round-trip = %+v, %v, want %+v", rt, err, m)
		}
	})
}

func FuzzDecodeNodeWatermarks(f *testing.F) {
	writerID, err := backupfmt.ParseWriterID("node-1")
	if err != nil {
		f.Fatal(err)
	}
	data, err := backupfmt.EncodeNodeWatermarks(backupfmt.NodeWatermarks{
		DatabaseID: seedDBID(f),
		WriterID:   writerID,
		Watermarks: []backupfmt.ShardWatermark{{ShardID: "meta", ShippedLSN: 4, HighTime: 50}},
	})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(data)
	f.Add([]byte(nil))
	f.Add([]byte{0xff})
	var bad [4]byte
	binary.LittleEndian.PutUint32(bad[:], 0xffffffff)
	f.Add(bad[:])
	f.Fuzz(func(t *testing.T, data []byte) {
		var w backupfmt.NodeWatermarks
		var err error
		fuzzcheck.AllocPerByte(t, len(data), 128, func() {
			w, err = backupfmt.DecodeNodeWatermarks(data)
		})
		if err != nil {
			return
		}
		enc, err := backupfmt.EncodeNodeWatermarks(w)
		if err != nil {
			t.Fatalf("EncodeNodeWatermarks: %v", err)
		}
		rt, err := backupfmt.DecodeNodeWatermarks(enc)
		if err != nil || !reflect.DeepEqual(rt, w) {
			t.Fatalf("NodeWatermarks round-trip = %+v, %v, want %+v", rt, err, w)
		}
	})
}

func FuzzParseObjectKey(f *testing.F) {
	writerID, err := backupfmt.ParseWriterID("node-1")
	if err != nil {
		f.Fatal(err)
	}
	seed := func(key backupfmt.ObjectKey, err error) {
		if err != nil {
			f.Fatal(err)
		}
		f.Add(key.String())
	}
	seed(backupfmt.MarkerKey(), nil)
	seed(backupfmt.CreateCheckKey(), nil)
	seed(backupfmt.WatermarksKey(writerID))
	seed(backupfmt.ObjectBlobKey("meta", sha256.Sum256([]byte("obj"))))
	seed(backupfmt.BaseManifestKey("shard_1", 10, backupfmt.MaxBaseGen))
	seed(backupfmt.WalSegmentKey("global", 1, 200))
	f.Add("")
	f.Add("shards/meta/bases/99999999999999999999-0000000000/manifest.pb")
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
	})
}
