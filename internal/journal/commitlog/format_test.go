package commitlog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/commitlog/internal/logstate"
	"github.com/osmiadb/osmia/internal/journal/commitlog/internal/walformat"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

func buildSegment(seq uint64, shards []shardRecord, groups ...[]walformat.FrameEntry) []byte {
	data := encodeSegmentHeader(seq, shards)
	for _, g := range groups {
		if len(g) == 0 {
			continue
		}
		buf := make([]byte, walformat.FrameHeaderSize)
		for _, e := range g {
			buf = walformat.AppendEntry(buf, e.ShardNum, e.LSN, e.Data)
		}
		walformat.SealFrame(buf, len(g))
		data = append(data, buf...)
	}
	return data
}

func FuzzDecodeSegment(f *testing.F) {
	shards := []shardRecord{
		{shardNum: 1, shardID: "meta", committed: 2, checkpointed: 1},
		{shardNum: 2, shardID: "shard_0", committed: 0, checkpointed: 0},
	}
	valid := buildSegment(5, shards, []walformat.FrameEntry{
		{ShardNum: 1, LSN: 3, Data: []byte("a")},
		{ShardNum: 2, LSN: 1, Data: []byte("bc")},
	})
	f.Add(valid)
	f.Add(valid[:len(valid)-3])
	f.Add(append(bytes.Clone(valid), make([]byte, 40)...))
	f.Add(encodeSegmentHeader(5, shards))
	f.Add([]byte{})

	// A frame with valid checksums whose count exceeds what the payload can hold.
	badFrame := walformat.AppendEntry(make([]byte, walformat.FrameHeaderSize), 1, 3, nil)
	walformat.SealFrame(badFrame, 1<<20)
	f.Add(append(encodeSegmentHeader(5, shards), badFrame...))

	f.Fuzz(func(t *testing.T, data []byte) {
		var start int64
		var recs []shardRecord
		var err error
		fuzzcheck.Alloc(t, len(data), func() {
			start, recs, err = decodeSegmentHeader(data, 5)
		})
		if err != nil {
			return
		}
		if start < segmentHeaderSize || start > int64(len(data)) {
			t.Fatalf("decodeSegmentHeader returned invalid start offset %d for %d bytes", start, len(data))
		}
		fuzzcheck.SameBytes(t, "segment header", data[:start], encodeSegmentHeader(5, recs))
		off := start
		for off < int64(len(data)) {
			var h walformat.FrameHeader
			var entries []walformat.FrameEntry
			fuzzcheck.Alloc(t, len(data[off:]), func() {
				h, entries, err = walformat.DecodeFrame(data[off:])
			})
			if err != nil {
				break
			}
			if h.Ext == 0 {
				buf := make([]byte, walformat.FrameHeaderSize)
				for _, e := range entries {
					buf = walformat.AppendEntry(buf, e.ShardNum, e.LSN, e.Data)
				}
				walformat.SealFrame(buf, len(entries))
				fuzzcheck.SameBytes(t, "commitlog frame", data[off:off+h.Size()], buf)
			}
			off += h.Size()
		}
	})
}

// withValidSegmentHeader stamps the fixed header fields and recomputes the
// header CRC-32C so fuzz mutations bypass the 32-bit checksum wall and explore
// shard-table extension decoding.
func withValidSegmentHeader(mode byte, raw []byte, expectedSeq uint64) []byte {
	if len(raw) < segmentHeaderSize {
		return nil
	}
	buf := bytes.Clone(raw)
	copy(buf[:8], segmentMagic[:])
	binary.LittleEndian.PutUint64(buf[8:], formatVersion)
	binary.LittleEndian.PutUint64(buf[16:], expectedSeq)
	maxExt := uint32(len(buf) - segmentHeaderSize)
	extSize := maxExt
	if mode&1 != 0 {
		extSize = binary.LittleEndian.Uint32(buf[24:])
		if mode&2 != 0 && maxExt > 0 {
			extSize %= maxExt + 1
		}
	}
	binary.LittleEndian.PutUint32(buf[24:], extSize)
	if int64(segmentHeaderSize)+int64(extSize) <= int64(len(buf)) {
		binary.LittleEndian.PutUint32(buf[28:], walformat.Checksum(buf[:28], buf[segmentHeaderSize:segmentHeaderSize+int(extSize)]))
	}
	return buf
}

func FuzzDecodeSegmentHeader(f *testing.F) {
	shards := []shardRecord{
		{shardNum: 1, shardID: "meta", committed: 10, checkpointed: 5},
		{shardNum: 2, shardID: "shard_0", committed: 2, checkpointed: 2},
	}
	f.Add(byte(0), encodeSegmentHeader(5, nil))
	f.Add(byte(0), encodeSegmentHeader(5, shards))
	f.Add(byte(1), encodeSegmentHeader(5, shards))
	f.Add(byte(0), make([]byte, segmentHeaderSize+4))
	f.Add(byte(0), []byte{})

	f.Fuzz(func(t *testing.T, mode byte, raw []byte) {
		check := func(b []byte) {
			var start int64
			var recs []shardRecord
			var err error
			fuzzcheck.Alloc(t, len(b), func() {
				start, recs, err = decodeSegmentHeader(b, 5)
			})
			if err != nil {
				return
			}
			if start < segmentHeaderSize || start > int64(len(b)) {
				t.Fatalf("decodeSegmentHeader returned invalid start offset %d for %d bytes", start, len(b))
			}
			fuzzcheck.SameBytes(t, "segment header", b[:start], encodeSegmentHeader(5, recs))
		}
		check(raw)
		if patched := withValidSegmentHeader(mode, raw, 5); patched != nil {
			check(patched)
		}
	})
}

// withValidFrameCRCs recomputes both the payload CRC-32C and the header
// CRC-32C so fuzz mutations bypass both 32-bit checksum walls and explore
// frame extensions and multi-entry payload decoding.
func withValidFrameCRCs(mode byte, raw []byte) []byte {
	if len(raw) < walformat.FrameHeaderSize {
		return nil
	}
	buf := bytes.Clone(raw)
	avail := uint32(len(buf) - walformat.FrameHeaderSize)
	var ext, payload uint32
	if mode&1 == 0 {
		ext = 0
		payload = avail
	} else {
		if avail > 0 {
			ext = binary.LittleEndian.Uint32(buf[0:]) % (avail + 1)
		}
		payload = avail - ext
	}
	binary.LittleEndian.PutUint32(buf[0:], ext)
	binary.LittleEndian.PutUint32(buf[4:], payload)
	if mode&2 != 0 {
		// Bias count into a small valid range so multi-entry frames are hit frequently.
		binary.LittleEndian.PutUint32(buf[8:], uint32(mode>>2)%5+1)
	}
	body := buf[walformat.FrameHeaderSize : walformat.FrameHeaderSize+int(ext)+int(payload)]
	binary.LittleEndian.PutUint32(buf[12:], walformat.Checksum(body))
	binary.LittleEndian.PutUint32(buf[16:], walformat.Checksum(buf[:16]))
	return buf
}

func FuzzDecodeFrame(f *testing.F) {
	single := make([]byte, walformat.FrameHeaderSize)
	single = walformat.AppendEntry(single, 1, 1, []byte("a"))
	walformat.SealFrame(single, 1)
	f.Add(byte(0), single)

	multi := make([]byte, walformat.FrameHeaderSize)
	multi = walformat.AppendEntry(multi, 1, 7, []byte("a"))
	multi = walformat.AppendEntry(multi, 2, 1, nil)
	multi = walformat.AppendEntry(multi, 1, 8, []byte("bc"))
	walformat.SealFrame(multi, 3)
	f.Add(byte(0), multi)
	f.Add(byte(1), multi)
	f.Add(byte(2), multi)
	f.Add(byte(0), []byte{})

	f.Fuzz(func(t *testing.T, mode byte, raw []byte) {
		check := func(b []byte) {
			var h walformat.FrameHeader
			var entries []walformat.FrameEntry
			var err error
			fuzzcheck.Alloc(t, len(b), func() {
				h, entries, err = walformat.DecodeFrame(b)
			})
			var hdr walformat.FrameHeader
			var hdrErr error
			fuzzcheck.Alloc(t, len(b), func() {
				hdr, hdrErr = walformat.DecodeFrameHeader(b)
			})
			_, _ = FrameEntries(b)
			_, _, _ = FrameFirstLSN(b)
			if err != nil {
				return
			}
			if hdrErr != nil || hdr != h {
				t.Fatalf("DecodeFrame succeeded with header %+v, but DecodeFrameHeader gave %+v, %v", h, hdr, hdrErr)
			}
			if h.Size() > int64(len(b)) {
				t.Fatalf("DecodeFrame size %d exceeds input %d", h.Size(), len(b))
			}
			if len(entries) != int(h.Count) {
				t.Fatalf("DecodeFrame returned %d entries, header count %d", len(entries), h.Count)
			}
			firstLSN, firstCount, firstErr := FrameFirstLSN(b)
			if firstErr != nil || firstLSN != entries[0].LSN || firstCount != len(entries) {
				t.Fatalf("FrameFirstLSN = (%d, %d, %v), want (%d, %d, nil)", firstLSN, firstCount, firstErr, entries[0].LSN, len(entries))
			}
			if h.Ext == 0 {
				buf := make([]byte, walformat.FrameHeaderSize)
				for _, e := range entries {
					buf = walformat.AppendEntry(buf, e.ShardNum, e.LSN, e.Data)
				}
				walformat.SealFrame(buf, len(entries))
				fuzzcheck.SameBytes(t, "commitlog frame", b[:h.Size()], buf)
			}
		}
		check(raw)
		if patched := withValidFrameCRCs(mode, raw); patched != nil {
			check(patched)
		}
	})
}

func FuzzParseSegmentName(f *testing.F) {
	f.Add(segmentName(1))
	f.Add(segmentName(42))
	f.Add("00000000000000000000.wal")
	f.Add("LOCK")
	f.Add("")

	f.Fuzz(func(t *testing.T, name string) {
		var seq uint64
		var ok bool
		fuzzcheck.Alloc(t, len(name), func() {
			seq, ok = parseSegmentName(name)
		})
		if !ok {
			return
		}
		fuzzcheck.SameBytes(t, "segment name", []byte(name), []byte(segmentName(seq)))
	})
}

func TestSegmentHasFrames(t *testing.T) {
	if (logstate.SegmentMeta{Start: 64, End: 64}).HasFrames() {
		t.Fatal("empty segment reported HasFrames() = true")
	}
	if !(logstate.SegmentMeta{Start: 64, End: 84}).HasFrames() {
		t.Fatal("non-empty segment reported HasFrames() = false")
	}
	if (logstate.SegmentMeta{Start: 64, End: 60}).HasFrames() {
		t.Fatal("segment with end < start reported HasFrames() = true")
	}
}

func FuzzTornTail(f *testing.F) {
	f.Add([]byte("a\xfeb\xffcd"), uint16(50))
	f.Add([]byte("abc"), uint16(0))
	f.Add([]byte("\xff\xff\x00\x00\xfe"), uint16(70))
	f.Fuzz(func(t *testing.T, input []byte, cut uint16) {
		shards := []shardRecord{{shardNum: 1, shardID: "shard_0"}}
		var groups [][]walformat.FrameEntry
		var lsn logentry.LSN = 1
		for g := range bytes.SplitSeq(input, []byte{0xff}) {
			var frame []walformat.FrameEntry
			for e := range bytes.SplitSeq(g, []byte{0xfe}) {
				frame = append(frame, walformat.FrameEntry{ShardNum: 1, LSN: lsn, Data: e})
				lsn++
			}
			groups = append(groups, frame)
		}
		data := buildSegment(1, shards, groups...)
		hdrLen := len(encodeSegmentHeader(1, shards))
		if len(data) == hdrLen {
			return
		}
		at := hdrLen + int(cut)%(len(data)-hdrLen+1)
		off := int64(hdrLen)
		var kept []walformat.FrameEntry
		for off < int64(at) {
			h, entries, err := walformat.DecodeFrame(data[off:at])
			if err != nil {
				if !tornTail(data[off:at], off) {
					t.Fatalf("cut at %d of %d bytes was not recognized as tornTail (off=%d)", at, len(data), off)
				}
				break
			}
			kept = append(kept, entries...)
			off += h.Size()
		}
		if off == int64(at) && len(kept) == 0 && at > hdrLen {
			t.Fatalf("cut at %d kept no entries without error", at)
		}
	})
}

func TestFrameEntries(t *testing.T) {
	frame := make([]byte, walformat.FrameHeaderSize)
	frame = walformat.AppendEntry(frame, 1, 7, []byte("a"))
	frame = walformat.AppendEntry(frame, 2, 1, nil)
	frame = walformat.AppendEntry(frame, 1, 8, []byte("bc"))
	walformat.SealFrame(frame, 3)

	if count, err := FrameEntries(frame); err != nil || count != 3 {
		t.Errorf("FrameEntries = %d, %v, want 3, nil", count, err)
	}
	if _, err := FrameEntries(frame[:walformat.FrameHeaderSize-1]); err == nil {
		t.Error("FrameEntries of short header returned nil error")
	}
	changed := bytes.Clone(frame)
	changed[8] ^= 1
	if _, err := FrameEntries(changed); err == nil {
		t.Error("FrameEntries of corrupted header returned nil error")
	}
}

func TestFrameFirstLSN(t *testing.T) {
	single := make([]byte, walformat.FrameHeaderSize)
	single = walformat.AppendEntry(single, 1, 1, []byte("a"))
	walformat.SealFrame(single, 1)
	if first, count, err := FrameFirstLSN(single); err != nil || first != 1 || count != 1 {
		t.Errorf("FrameFirstLSN(single) = %d, %d, %v, want 1, 1, nil", first, count, err)
	}

	multi := make([]byte, walformat.FrameHeaderSize)
	multi = walformat.AppendEntry(multi, 1, 7, []byte("a"))
	multi = walformat.AppendEntry(multi, 2, 1, nil)
	multi = walformat.AppendEntry(multi, 1, 8, []byte("bc"))
	walformat.SealFrame(multi, 3)
	if first, count, err := FrameFirstLSN(multi); err != nil || first != 7 || count != 3 {
		t.Errorf("FrameFirstLSN(multi) = %d, %d, %v, want 7, 3, nil", first, count, err)
	}

	if _, _, err := FrameFirstLSN(multi[:walformat.FrameHeaderSize+walformat.EntryHeaderSize-1]); err == nil {
		t.Error("FrameFirstLSN of truncated first entry returned nil error")
	}
	changed := bytes.Clone(multi)
	changed[8] ^= 1
	if _, _, err := FrameFirstLSN(changed); err == nil {
		t.Error("FrameFirstLSN of corrupted header returned nil error")
	}
}

func TestSegmentHeaderValidation(t *testing.T) {
	shards := []shardRecord{
		{shardNum: 2, shardID: "shard_0", committed: 4, checkpointed: 2},
		{shardNum: 1, shardID: "meta", committed: 10, checkpointed: 5},
	}
	hdr := encodeSegmentHeader(3, shards)
	end, recs, err := decodeSegmentHeader(hdr, 3)
	if err != nil {
		t.Fatalf("decodeSegmentHeader: %v", err)
	}
	if int(end) != len(hdr) {
		t.Fatalf("end = %d, want %d", end, len(hdr))
	}
	if len(recs) != 2 || recs[0].shardNum != 1 || recs[1].shardNum != 2 {
		t.Fatalf("decoded shard records not sorted by shardNum: %+v", recs)
	}
	if _, _, err := decodeSegmentHeader(hdr, 4); err == nil {
		t.Fatal("expected mismatch on seq")
	}
	// Duplicate shard ID in crafted header extension must fail.
	bad := make([]byte, segmentHeaderSize+4+2*(4+4+1+16))
	copy(bad, segmentMagic[:])
	binary.LittleEndian.PutUint64(bad[8:], formatVersion)
	binary.LittleEndian.PutUint64(bad[16:], 1)
	binary.LittleEndian.PutUint32(bad[24:], uint32(len(bad)-segmentHeaderSize))
	ext := bad[segmentHeaderSize:]
	binary.LittleEndian.PutUint32(ext[0:], 2)
	off := 4
	for i := uint32(1); i <= 2; i++ {
		binary.LittleEndian.PutUint32(ext[off:], i)
		binary.LittleEndian.PutUint32(ext[off+4:], 1)
		ext[off+8] = 'a'
		off += 9 + 16
	}
	binary.LittleEndian.PutUint32(bad[28:], walformat.Checksum(bad[:28], ext))
	if _, _, err := decodeSegmentHeader(bad, 1); err == nil || errors.Is(err, journal.ErrClosed) {
		t.Fatalf("expected error on duplicate shard ID, got %v", err)
	}
}
