package bitmap

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"
)

// The encoding of a RoaringBitmap is no bytes for the empty set. Otherwise
// it is the number of entries, and then, for each entry in the order of the
// chunks, the number of chunks between the end of the entry before it (or
// chunk 0) and its first chunk, a tag, and the body of the tag:
//
//   - roaringTagSpan: the number of its chunks less 1.
//   - roaringTagArray: the number of its offsets less 1, and each offset as 2
//     bytes, little endian, in increasing order.
//   - roaringTagBitmap: the 65,536 bits as 1,024 words of 8 bytes, little
//     endian.
//   - roaringTagRun: the number of its runs less 1, and each run as its first
//     offset and its length less 1, 2 bytes each, little endian, in
//     increasing order, with a gap between two runs.
//
// Each number is an unsigned varint of the fewest bytes. A container has the
// kind of the fewest bytes, as a disk chunk has: 2 for each offset of an
// array of at most 4,096 offsets, 8,192 for a bitmap, and 4 for each run,
// with ties that prefer an array to a run or a bitmap, and a bitmap to a
// run. No container is full, and no two spans touch, so each set has one
// encoding.
const (
	roaringTagArray  byte = 0x01
	roaringTagBitmap byte = 0x02
	roaringTagRun    byte = 0x03
	roaringTagSpan   byte = 0x04
)

// roaringTag returns the kind of the encoding of a container with card
// offsets in runs runs.
func roaringTag(card, runs int) byte {
	tag, size := roaringTagBitmap, roaringBitsetWords*8
	if card <= roaringMaxArrayCard {
		tag, size = roaringTagArray, 2*card
	}
	if 4*runs < size {
		return roaringTagRun
	}
	return tag
}

// Encode returns the canonical encoding of b, or nil for the empty set.
func (b *RoaringBitmap) Encode() []byte {
	if len(b.entries) == 0 {
		return nil
	}
	out := binary.AppendUvarint(nil, uint64(len(b.entries)))
	var prev uint64
	for _, e := range b.entries {
		out = binary.AppendUvarint(out, e.high-prev)
		prev = e.end()
		if e.c == nil {
			out = binary.AppendUvarint(append(out, roaringTagSpan), e.n-1)
			continue
		}
		card := e.c.cardinality()
		runs := e.c.runCount()
		switch roaringTag(card, runs) {
		case roaringTagArray:
			out = binary.AppendUvarint(append(out, roaringTagArray), uint64(card-1))
			e.c.forEach(func(v uint16) bool {
				out = binary.LittleEndian.AppendUint16(out, v)
				return true
			})
		case roaringTagBitmap:
			out = append(out, roaringTagBitmap)
			for _, w := range e.c.toBitset().words {
				out = binary.LittleEndian.AppendUint64(out, w)
			}
		default:
			out = binary.AppendUvarint(append(out, roaringTagRun), uint64(runs-1))
			e.c.forEachRun(func(start, lenMinus1 uint16) bool {
				out = binary.LittleEndian.AppendUint16(binary.LittleEndian.AppendUint16(out, start), lenMinus1)
				return true
			})
		}
	}
	return out
}

// EncodedLen returns the number of bytes of the canonical encoding of b, as
// len(b.Encode()) gives it, without building the encoding.
func (b *RoaringBitmap) EncodedLen() int {
	if len(b.entries) == 0 {
		return 0
	}
	n := uvarintLen(uint64(len(b.entries)))
	var prev uint64
	for _, e := range b.entries {
		n += uvarintLen(e.high-prev) + 1
		prev = e.end()
		if e.c == nil {
			n += uvarintLen(e.n - 1)
			continue
		}
		card := e.c.cardinality()
		runs := e.c.runCount()
		switch roaringTag(card, runs) {
		case roaringTagArray:
			n += uvarintLen(uint64(card-1)) + 2*card
		case roaringTagBitmap:
			n += roaringBitsetWords * 8
		default:
			n += uvarintLen(uint64(runs-1)) + 4*runs
		}
	}
	return n
}

// uvarintLen returns the number of bytes of the unsigned varint of v.
func uvarintLen(v uint64) int { return (bits.Len64(v|1) + 6) / 7 }

// errNotCanonical is in the chain of each error of DecodeRoaring.
var errNotCanonical = errors.New("the bytes are not the canonical encoding of a roaring bitmap")

// roaringReader reads the parts of an encoding. It keeps the first error.
type roaringReader struct {
	rest []byte
	err  error
}

func (r *roaringReader) fail(format string, args ...any) {
	if r.err == nil {
		r.err = fmt.Errorf("%w: "+format, append([]any{errNotCanonical}, args...)...)
	}
}

// uvarint reads an unsigned varint of the fewest bytes.
func (r *roaringReader) uvarint(what string) uint64 {
	if r.err != nil {
		return 0
	}
	v, n := binary.Uvarint(r.rest)
	if n <= 0 || n != len(binary.AppendUvarint(nil, v)) {
		r.fail("%s is not an unsigned varint of the fewest bytes", what)
		return 0
	}
	r.rest = r.rest[n:]
	return v
}

// bytes reads n bytes. n is at most the length of the rest, or the read
// fails, so a count in the bytes never makes a larger allocation.
func (r *roaringReader) bytes(n uint64, what string) []byte {
	if r.err != nil {
		return nil
	}
	if n > uint64(len(r.rest)) {
		r.fail("%s needs %d bytes, and %d remain", what, n, len(r.rest))
		return nil
	}
	b := r.rest[:n]
	r.rest = r.rest[n:]
	return b
}

// DecodeRoaring reads bytes that Encode made. It fails, with no allocation
// larger than data, when data is not the canonical encoding of a set: a
// varint that is not complete or not minimal, a tag that has no meaning, an
// entry that passes the last chunk, two spans that touch, a container that
// is empty, full, or not of its smallest kind, offsets or runs out of order,
// or bytes after the last entry.
func DecodeRoaring(data []byte) (*RoaringBitmap, error) {
	b := &RoaringBitmap{}
	if len(data) == 0 {
		return b, nil
	}
	r := roaringReader{rest: data}
	count := r.uvarint("the number of entries")
	// Each entry has at least 3 bytes.
	if r.err == nil && (count == 0 || count > uint64(len(r.rest))/3) {
		r.fail("the number of entries %d does not fit in %d bytes", count, len(r.rest))
	}
	if r.err != nil {
		return nil, r.err
	}
	b.entries = make([]containerEntry, 0, count)
	var prev uint64
	for i := range count {
		gap := r.uvarint("the gap before an entry")
		tag := r.bytes(1, "the tag of an entry")
		if r.err != nil {
			return nil, fmt.Errorf("entry %d: %w", i, r.err)
		}
		if gap >= maxChunks-prev {
			return nil, fmt.Errorf("%w: entry %d starts after the last chunk", errNotCanonical, i)
		}
		e := containerEntry{high: prev + gap}
		switch tag[0] {
		case roaringTagSpan:
			n := r.uvarint("the length of a span")
			switch {
			case r.err != nil:
			case n >= maxChunks-e.high:
				r.fail("the span passes the last chunk")
			case i > 0 && gap == 0 && b.entries[i-1].c == nil:
				r.fail("the span touches the span before it")
			}
			e.n = n + 1
		case roaringTagArray, roaringTagBitmap, roaringTagRun:
			e.c = decodeContainer(&r, tag[0])
		default:
			r.fail("the tag %#02x has no meaning", tag[0])
		}
		if r.err != nil {
			return nil, fmt.Errorf("entry %d: %w", i, r.err)
		}
		b.entries = append(b.entries, e)
		prev = e.end()
	}
	if len(r.rest) > 0 {
		return nil, fmt.Errorf("%w: %d bytes follow the last entry", errNotCanonical, len(r.rest))
	}
	b.recomputeBytes()
	return b, nil
}

// decodeContainer reads the body of a container of the kind tag.
func decodeContainer(r *roaringReader, tag byte) container {
	var c container
	switch tag {
	case roaringTagArray:
		cardMinus1 := r.uvarint("the number of offsets of an array")
		if r.err == nil && cardMinus1 >= roaringMaxArrayCard {
			r.fail("an array has too many offsets, more than %d", roaringMaxArrayCard)
		}
		card := cardMinus1 + 1
		raw := r.bytes(2*card, "an array")
		if r.err != nil {
			return nil
		}
		values := make([]uint16, card)
		for k := range values {
			values[k] = binary.LittleEndian.Uint16(raw[2*k:])
			if k > 0 && values[k] <= values[k-1] {
				r.fail("the offsets of an array are not in increasing order")
				return nil
			}
		}
		c = &arrayContainer{values: values}
	case roaringTagBitmap:
		raw := r.bytes(roaringBitsetWords*8, "a bitmap")
		if r.err != nil {
			return nil
		}
		bs := &bitsetContainer{}
		for k := range bs.words {
			bs.words[k] = binary.LittleEndian.Uint64(raw[8*k:])
			bs.card += bits.OnesCount64(bs.words[k])
		}
		c = bs
	default:
		runsMinus1 := r.uvarint("the number of runs")
		// A run container of the smallest kind has fewer than 2,048 runs.
		if r.err == nil && runsMinus1 >= roaringBitsetWords*2-1 {
			r.fail("a run container has too many runs")
		}
		runs := runsMinus1 + 1
		raw := r.bytes(4*runs, "the runs")
		if r.err != nil {
			return nil
		}
		rc := &runContainer{runs: make([]run16, runs)}
		for k := range rc.runs {
			rc.runs[k] = run16{start: binary.LittleEndian.Uint16(raw[4*k:]), lenMinus1: binary.LittleEndian.Uint16(raw[4*k+2:])}
			switch {
			case rc.runs[k].end() > math.MaxUint16:
				r.fail("run %d passes the last offset", k)
			case k > 0 && uint32(rc.runs[k].start) <= rc.runs[k-1].end()+1:
				r.fail("run %d is not after a gap after the run before it", k)
			}
			if r.err != nil {
				return nil
			}
		}
		c = rc
	}
	card := c.cardinality()
	switch {
	case card == 0:
		r.fail("a container is empty")
	case isFull(c):
		r.fail("a full chunk is a container, and not a span")
	case roaringTag(card, c.runCount()) != tag:
		r.fail("a container of %d offsets in %d runs has the tag %#02x, which is not its smallest kind", card, c.runCount(), tag)
	}
	return c
}
