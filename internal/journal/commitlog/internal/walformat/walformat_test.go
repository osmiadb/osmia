package walformat

import (
	"bytes"
	"encoding/binary"
	"os"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }

func buildFrameWithExt(ext, payload []byte, count uint32) []byte {
	buf := make([]byte, FrameHeaderSize, FrameHeaderSize+len(ext)+len(payload))
	buf = append(buf, ext...)
	buf = append(buf, payload...)
	binary.LittleEndian.PutUint32(buf[0:], uint32(len(ext)))
	binary.LittleEndian.PutUint32(buf[4:], uint32(len(payload)))
	binary.LittleEndian.PutUint32(buf[8:], count)
	binary.LittleEndian.PutUint32(buf[12:], Checksum(buf[FrameHeaderSize:]))
	binary.LittleEndian.PutUint32(buf[16:], Checksum(buf[:16]))
	return buf
}

func TestAppendSealAndDecodeFrame(t *testing.T) {
	want := []FrameEntry{
		{ShardNum: 1, LSN: 7, Data: []byte("alpha")},
		{ShardNum: 2, LSN: 1, Data: []byte{}},
		{ShardNum: 1, LSN: 8, Data: []byte("bc")},
	}
	frame := make([]byte, FrameHeaderSize)
	for _, e := range want {
		frame = AppendEntry(frame, e.ShardNum, e.LSN, e.Data)
	}
	SealFrame(frame, len(want))

	h, got, err := DecodeFrame(frame)
	if err != nil {
		t.Fatalf("DecodeFrame: %v", err)
	}
	if h.Ext != 0 || h.Count != uint32(len(want)) || h.Size() != int64(len(frame)) {
		t.Fatalf("header = %+v (size %d), want ext=0 count=%d size=%d", h, h.Size(), len(want), len(frame))
	}
	if !slices.EqualFunc(got, want, func(a, b FrameEntry) bool {
		return a.ShardNum == b.ShardNum && a.LSN == b.LSN && bytes.Equal(a.Data, b.Data)
	}) {
		t.Fatalf("entries = %+v, want %+v", got, want)
	}

	var emptyPayload []byte
	badCases := []struct {
		name  string
		frame []byte
	}{
		{name: "short header", frame: frame[:FrameHeaderSize-1]},
		{name: "bad header CRC", frame: func() []byte {
			b := bytes.Clone(frame)
			b[8] ^= 1
			return b
		}()},
		{name: "zero count", frame: buildFrameWithExt(nil, emptyPayload, 0)},
		{name: "truncated body", frame: frame[:len(frame)-1]},
		{name: "bad payload CRC", frame: func() []byte {
			b := bytes.Clone(frame)
			b[len(b)-1] ^= 1
			return b
		}()},
		{name: "count exceeds payload capacity", frame: buildFrameWithExt(nil, AppendEntry(nil, 1, 1, nil), 2)},
		{name: "shard zero", frame: buildFrameWithExt(nil, AppendEntry(nil, 0, 1, nil), 1)},
		{name: "LSN zero", frame: buildFrameWithExt(nil, AppendEntry(nil, 1, 0, nil), 1)},
		{name: "entry length exceeds payload", frame: func() []byte {
			p := AppendEntry(nil, 1, 1, []byte("ab"))
			binary.LittleEndian.PutUint32(p[12:], 3)
			return buildFrameWithExt(nil, p, 1)
		}()},
		{name: "trailing payload bytes", frame: buildFrameWithExt(nil, append(AppendEntry(nil, 1, 1, nil), 0xaa), 1)},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := DecodeFrame(tc.frame); err == nil {
				t.Fatalf("DecodeFrame(%s) returned nil error", tc.name)
			}
		})
	}
}

func TestFrameFirstLSN(t *testing.T) {
	frame := make([]byte, FrameHeaderSize)
	frame = AppendEntry(frame, 1, 7, []byte("a"))
	frame = AppendEntry(frame, 2, 1, nil)
	frame = AppendEntry(frame, 1, 8, []byte("bc"))
	SealFrame(frame, 3)

	if first, count, err := FrameFirstLSN(frame); err != nil || first != 7 || count != 3 {
		t.Errorf("FrameFirstLSN(sealed) = (%d, %d, %v), want (7, 3, nil)", first, count, err)
	}

	extFrame := buildFrameWithExt([]byte("ext!"), AppendEntry(nil, 3, 42, []byte("z")), 1)
	if first, count, err := FrameFirstLSN(extFrame); err != nil || first != 42 || count != 1 {
		t.Errorf("FrameFirstLSN(with ext) = (%d, %d, %v), want (42, 1, nil)", first, count, err)
	}

	badCases := []struct {
		name  string
		frame []byte
	}{
		{name: "short header", frame: frame[:FrameHeaderSize-1]},
		{name: "bad header CRC", frame: func() []byte {
			b := bytes.Clone(frame)
			b[0] ^= 1
			return b
		}()},
		{name: "zero count", frame: buildFrameWithExt(nil, nil, 0)},
		{name: "truncated first entry header", frame: frame[:FrameHeaderSize+EntryHeaderSize-1]},
		{name: "truncated after extension", frame: extFrame[:FrameHeaderSize+4+EntryHeaderSize-1]},
		{name: "LSN zero", frame: buildFrameWithExt(nil, AppendEntry(nil, 1, 0, []byte("x")), 1)},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := FrameFirstLSN(tc.frame); err == nil {
				t.Fatalf("FrameFirstLSN(%s) returned nil error", tc.name)
			}
		})
	}
}

func TestFrameHeaderValidPayload(t *testing.T) {
	frame := make([]byte, FrameHeaderSize)
	frame = AppendEntry(frame, 1, 9, []byte("payload"))
	SealFrame(frame, 1)

	h, err := DecodeFrameHeader(frame)
	if err != nil {
		t.Fatalf("DecodeFrameHeader: %v", err)
	}
	if !h.ValidPayload(frame) {
		t.Error("ValidPayload(sealed) = false, want true")
	}
	withTrailing := append(bytes.Clone(frame), 0x01, 0x02)
	if !h.ValidPayload(withTrailing) {
		t.Error("ValidPayload(with trailing bytes) = false, want true")
	}
	if h.ValidPayload(frame[:len(frame)-1]) {
		t.Error("ValidPayload(truncated) = true, want false")
	}
	flipped := bytes.Clone(frame)
	flipped[FrameHeaderSize] ^= 1
	if h.ValidPayload(flipped) {
		t.Error("ValidPayload(flipped payload) = true, want false")
	}
	badHeader := h
	badHeader.DataCRC ^= 1
	if badHeader.ValidPayload(frame) {
		t.Error("ValidPayload(mismatched DataCRC) = true, want false")
	}

	extFrame := buildFrameWithExt([]byte("abcd"), AppendEntry(nil, 1, 2, []byte("y")), 1)
	extH, err := DecodeFrameHeader(extFrame)
	if err != nil {
		t.Fatalf("DecodeFrameHeader(ext): %v", err)
	}
	if !extH.ValidPayload(extFrame) {
		t.Error("ValidPayload(ext) = false, want true")
	}
	extFlipped := bytes.Clone(extFrame)
	extFlipped[FrameHeaderSize] ^= 1
	if extH.ValidPayload(extFlipped) {
		t.Error("ValidPayload(ext flipped) = true, want false")
	}
}

// withValidFrameCRCs recomputes both the payload CRC-32C and the header
// CRC-32C so fuzz mutations bypass both 32-bit checksum walls and explore
// frame extensions and multi-entry payload decoding.
func withValidFrameCRCs(mode byte, raw []byte) []byte {
	if len(raw) < FrameHeaderSize {
		return nil
	}
	buf := bytes.Clone(raw)
	avail := uint32(len(buf) - FrameHeaderSize)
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
	body := buf[FrameHeaderSize : FrameHeaderSize+int(ext)+int(payload)]
	binary.LittleEndian.PutUint32(buf[12:], Checksum(body))
	binary.LittleEndian.PutUint32(buf[16:], Checksum(buf[:16]))
	return buf
}

func FuzzDecodeFrame(f *testing.F) {
	single := make([]byte, FrameHeaderSize)
	single = AppendEntry(single, 1, 1, []byte("a"))
	SealFrame(single, 1)
	f.Add(byte(0), single)

	multi := make([]byte, FrameHeaderSize)
	multi = AppendEntry(multi, 1, 7, []byte("a"))
	multi = AppendEntry(multi, 2, 1, nil)
	multi = AppendEntry(multi, 1, 8, []byte("bc"))
	SealFrame(multi, 3)
	f.Add(byte(0), multi)
	f.Add(byte(1), multi)
	f.Add(byte(2), multi)
	f.Add(byte(0), []byte{})

	f.Fuzz(func(t *testing.T, mode byte, raw []byte) {
		check := func(b []byte) {
			var h FrameHeader
			var entries []FrameEntry
			var err error
			fuzzcheck.Alloc(t, len(b), func() {
				h, entries, err = DecodeFrame(b)
			})
			var hdr FrameHeader
			var hdrErr error
			fuzzcheck.Alloc(t, len(b), func() {
				hdr, hdrErr = DecodeFrameHeader(b)
			})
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
				buf := make([]byte, FrameHeaderSize)
				for _, e := range entries {
					buf = AppendEntry(buf, e.ShardNum, e.LSN, e.Data)
				}
				SealFrame(buf, len(entries))
				fuzzcheck.SameBytes(t, "commitlog frame", b[:h.Size()], buf)
			}
		}
		check(raw)
		if patched := withValidFrameCRCs(mode, raw); patched != nil {
			check(patched)
		}
	})
}
