package stream_test

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"path/filepath"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// segmentFile returns the bytes of a segment file whose header names end and
// compacted, with a record of each event at the position of the same index
// in positions.
func segmentFile(end, compacted uint64, positions []uint64, evs ...string) []byte {
	b := []byte("OSMIASEG")
	b = binary.BigEndian.AppendUint32(b, 1)
	b = binary.BigEndian.AppendUint64(b, end)
	b = binary.BigEndian.AppendUint64(b, compacted)
	b = binary.BigEndian.AppendUint32(b, crc32.Checksum(b, castagnoli))
	for i, ev := range evs {
		start := len(b)
		b = binary.BigEndian.AppendUint64(b, positions[i])
		b = binary.BigEndian.AppendUint32(b, uint32(len(ev)))
		b = append(b, ev...)
		b = binary.BigEndian.AppendUint32(b, crc32.Checksum(b[start:], castagnoli))
	}
	return b
}

// FuzzStreamSegment writes arbitrary bytes as the segment files of a
// stream: two files of generation 0, and a file of generation 1 of the
// first segment. It cuts the store back to a root at an LSN, and opens it.
// Cut and Open either fail with the mark of corrupted data, or hold the
// events of the root: then Scan and ReadPosition agree on each event that
// is not deleted, and a changed byte of a record never reads as an event.
func FuzzStreamSegment(f *testing.F) {
	f.Add(segmentFile(0, 0, []uint64{0, 1}, "e0", "e1"), segmentFile(0, 0, []uint64{2}, "e2"), []byte{}, uint64(3), uint64(0), uint64(0), uint64(0))
	f.Add(segmentFile(0, 0, []uint64{0, 1}, "e0", "e1"), segmentFile(0, 0, []uint64{2, 3}, "e2", "e3"), []byte{}, uint64(3), uint64(0), uint64(2), uint64(0))
	f.Add(segmentFile(0, 0, []uint64{0}, "e0"), []byte{0, 0, 0}, []byte{}, uint64(2), uint64(1), uint64(2), uint64(0))
	f.Add(segmentFile(0, 0, []uint64{0, 1}, "e0", "e1"), segmentFile(0, 0, []uint64{2}, "e2"), segmentFile(2, 4, []uint64{1}, "e1"), uint64(3), uint64(0), uint64(1), uint64(4))
	f.Add(segmentFile(0, 0, []uint64{0, 1}, "e0", "e1"), segmentFile(0, 0, []uint64{2}, "e2"), segmentFile(2, 4, []uint64{1}, "e1"), uint64(3), uint64(0), uint64(1), uint64(3))
	f.Fuzz(func(t *testing.T, first, second, compacted []byte, end, delStart, delEnd, lsn uint64) {
		end %= 64
		if end == 0 {
			return
		}
		fsys := vfs.NewMem()
		dir := filepath.Join("streams", "00000000000000000001")
		if err := vfs.MkdirAll(fsys, dir); err != nil {
			t.Fatal(err)
		}
		write := func(name string, data []byte) {
			w, err := fsys.Create(filepath.Join(dir, name))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := w.Write(data); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
		}
		write(segmentName(0), first)
		write(segmentName(2), second)
		if len(compacted) > 0 {
			write(genName(0, 1), compacted)
		}
		root := stream.StreamRoot{End: logentry.StreamPos(end)}
		if delStart %= end; delEnd%(end+1) > delStart {
			root.Deleted.AddRange(delStart, delEnd%(end+1))
		}
		roots := map[logentry.StreamID]stream.StreamRoot{1: root}
		totalBytes := len(first) + len(second) + len(compacted)
		// Build three identical VFS copies outside fuzzcheck.Alloc so only
		// Cut and Open allocations are measured against totalBytes.
		var copies [3]*vfs.Mem
		for i := range copies {
			dup := vfs.NewMem()
			if err := vfs.MkdirAll(dup, dir); err != nil {
				t.Fatal(err)
			}
			writeCopy := func(name string, data []byte) {
				w, err := dup.Create(filepath.Join(dir, name))
				if err != nil {
					t.Fatal(err)
				}
				if _, err := w.Write(data); err != nil {
					t.Fatal(err)
				}
				if err := w.Close(); err != nil {
					t.Fatal(err)
				}
			}
			writeCopy(segmentName(0), first)
			writeCopy(segmentName(2), second)
			if len(compacted) > 0 {
				writeCopy(genName(0, 1), compacted)
			}
			copies[i] = dup
		}
		run := 0
		fuzzcheck.Alloc(t, totalBytes, func() {
			dup := copies[run%len(copies)]
			run++
			_ = stream.Cut(dup, "streams", roots, logentry.LSN(lsn))
		})
		if err := stream.Cut(fsys, "streams", roots, logentry.LSN(lsn)); err != nil {
			if !errors.Is(err, diskerr.ErrDataCorrupted) {
				t.Fatalf("Cut returned %v, want nil or corrupted data", err)
			}
			return
		}
		// Open allocates the Store and per-segment erasure-tracking metadata
		// alongside decoded segment records, so allow a 16-byte linear factor.
		fuzzcheck.AllocPerByte(t, totalBytes, 16, func() {
			if opened, err := stream.Open(fsys, "streams", roots, small); err == nil {
				_ = opened.Close()
			}
		})
		s, err := stream.Open(fsys, "streams", roots, small)
		if err != nil {
			if !errors.Is(err, diskerr.ErrDataCorrupted) {
				t.Fatalf("Open returned %v, want nil or corrupted data", err)
			}
			return
		}
		defer func() {
			if err := s.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		}()
		scanned := map[uint64]string{}
		if err := s.Scan(1, func(pos logentry.StreamPos, ev []byte) error {
			scanned[uint64(pos)] = string(ev)
			return nil
		}); err != nil {
			t.Fatalf("Scan after Open: %v", err)
		}
		for pos := range end {
			if root.Deleted.Contains(pos) {
				continue
			}
			ev, ok := scanned[pos]
			if !ok {
				t.Fatalf("Scan gave no event at position %d, which is not deleted", pos)
			}
			got, err := s.ReadPosition(1, now, logentry.StreamPos(pos))
			if err != nil || string(got) != ev {
				t.Fatalf("ReadPosition(1, %d) = %q, %v, and Scan gave %q", pos, got, err, ev)
			}
		}
	})
}

// structuredSegment builds a segment file with valid header and record CRCs
// from fuzzed bytes: each record consumes 1 byte for position delta/value and
// 1 byte for payload length, optionally followed by a partial trailing tail.
func structuredSegment(hdrEnd, hdrCompacted uint64, body []byte, tailLen uint8) []byte {
	var positions []uint64
	var evs []string
	rest := body
	for len(rest) >= 2 && len(positions) < 32 {
		pos := uint64(rest[0] % 32)
		l := int(rest[1] % 16)
		rest = rest[2:]
		if l > len(rest) {
			l = len(rest)
		}
		positions = append(positions, pos)
		evs = append(evs, string(rest[:l]))
		rest = rest[l:]
	}
	b := segmentFile(hdrEnd, hdrCompacted, positions, evs...)
	if n := int(tailLen % 16); n > 0 && len(rest) > 0 {
		if n > len(rest) {
			n = len(rest)
		}
		b = append(b, rest[:n]...)
	}
	return b
}

// FuzzStreamSegmentStructured bypasses the CRC-32C wall by synthesizing
// checksum-valid multi-generation segment files (gen 0, gen 1, gen 2) and
// exercising Cut, Open, Scan, ReadPosition, and allocation bounds across
// arbitrary header ends, compacted LSNs, record positions, partial tails,
// and deleted bitmaps.
func FuzzStreamSegmentStructured(f *testing.F) {
	f.Add(uint64(0), uint64(0), []byte{0, 2, 'e', '0', 1, 2, 'e', '1'}, uint8(0),
		[]byte{2, 2, 'e', '2', 3, 2, 'e', '3'}, uint8(0),
		uint64(2), uint64(4), []byte{1, 2, 'e', '1'}, uint8(0),
		uint64(2), uint64(6), []byte{1, 2, 'e', '1'}, uint8(0),
		uint64(4), uint64(0), uint64(1), uint64(5))
	f.Fuzz(func(t *testing.T,
		g0End, g0Comp uint64, g0Body []byte, g0Tail uint8,
		s2Body []byte, s2Tail uint8,
		g1End, g1Comp uint64, g1Body []byte, g1Tail uint8,
		g2End, g2Comp uint64, g2Body []byte, g2Tail uint8,
		end, delStart, delEnd, lsn uint64,
	) {
		end %= 32
		if end == 0 {
			return
		}
		seg0Gen0 := structuredSegment(g0End%32, g0Comp%16, g0Body, g0Tail)
		seg2Gen0 := structuredSegment(0, 0, s2Body, s2Tail)
		seg0Gen1 := structuredSegment(g1End%32, g1Comp%16, g1Body, g1Tail)
		seg0Gen2 := structuredSegment(g2End%32, g2Comp%16, g2Body, g2Tail)

		fsys := vfs.NewMem()
		dir := filepath.Join("streams", "00000000000000000001")
		if err := vfs.MkdirAll(fsys, dir); err != nil {
			t.Fatal(err)
		}
		write := func(name string, data []byte) {
			w, err := fsys.Create(filepath.Join(dir, name))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := w.Write(data); err != nil {
				t.Fatal(err)
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
		}
		write(segmentName(0), seg0Gen0)
		if len(s2Body) > 0 {
			write(segmentName(2), seg2Gen0)
		}
		if len(g1Body) > 0 {
			write(genName(0, 1), seg0Gen1)
		}
		if len(g2Body) > 0 {
			write(genName(0, 2), seg0Gen2)
		}
		root := stream.StreamRoot{End: logentry.StreamPos(end)}
		if delStart %= end; delEnd%(end+1) > delStart {
			root.Deleted.AddRange(delStart, delEnd%(end+1))
		}
		roots := map[logentry.StreamID]stream.StreamRoot{1: root}
		if err := stream.Cut(fsys, "streams", roots, logentry.LSN(lsn%16)); err != nil {
			if !errors.Is(err, diskerr.ErrDataCorrupted) {
				t.Fatalf("Cut returned %v, want nil or corrupted data", err)
			}
			return
		}
		s, err := stream.Open(fsys, "streams", roots, small)
		if err != nil {
			if !errors.Is(err, diskerr.ErrDataCorrupted) {
				t.Fatalf("Open returned %v, want nil or corrupted data", err)
			}
			return
		}
		defer func() {
			if err := s.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		}()
		scanned := map[uint64]string{}
		if err := s.Scan(1, func(pos logentry.StreamPos, ev []byte) error {
			scanned[uint64(pos)] = string(ev)
			return nil
		}); err != nil {
			t.Fatalf("Scan after Open: %v", err)
		}
		for pos := range end {
			if root.Deleted.Contains(pos) {
				continue
			}
			ev, ok := scanned[pos]
			if !ok {
				t.Fatalf("Scan gave no event at position %d, which is not deleted", pos)
			}
			got, err := s.ReadPosition(1, now, logentry.StreamPos(pos))
			if err != nil || string(got) != ev {
				t.Fatalf("ReadPosition(1, %d) = %q, %v, and Scan gave %q", pos, got, err, ev)
			}
		}
	})
}
