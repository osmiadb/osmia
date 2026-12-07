// Package bitmap provides the canonical 4,096-bit disk chunk codec and the
// in-memory 65,536-bit RoaringBitmap algebra used by single-column bitmap
// indexes.
//
// Disk chunks cover 4,096 row IDs each (chunk_id = row_id >> 12, offset =
// uint16(row_id & 4095)). Encode always selects the smallest canonical
// representation among empty (nil, meaning the KV entry is deleted), Run (0x03,
// sorted non-adjacent [start, length-1] uint16 LE pairs), Array (0x01, up to
// 256 sorted uint16 LE offsets), and Bitmap (0x02, fixed 512-byte bitset, 513
// bytes total). Ties between Run and Array prefer Array, ties between Array and
// Bitmap (cardinality 256) prefer Array, and ties between Run and Bitmap (128
// runs) prefer Bitmap, giving every 4,096-bit set a unique canonical encoding.
//
// RoaringBitmap partitions 64-bit row IDs by their upper 48 bits
// (high = row_id >> 16) into sorted 65,536-bit containers (array, bitset, or
// run), and keeps each run of consecutive full containers as one span. Sixteen
// 4,096-bit disk chunks map directly onto one 65,536-bit container. ByteSize
// tracks the exact heap memory owned by a RoaringBitmap so query execution can
// charge statement memory accurately. Encode gives each set one canonical
// encoding, which DecodeRoaring reads back.
package bitmap

import (
	"encoding/binary"
	"fmt"
	"math/bits"
)

const (
	// ChunkShift is the bit shift from row ID to 4,096-bit disk chunk ID.
	ChunkShift = 12
	// ChunkBits is the number of bit positions in one disk chunk (0..4095).
	ChunkBits = 1 << ChunkShift
	// ChunkMask masks the 12-bit offset within a disk chunk.
	ChunkMask = ChunkBits - 1
	// ChunkWords is the number of 64-bit words in a 4,096-bit disk chunk.
	ChunkWords = ChunkBits / 64
	// ChunkBitmapBytes is the payload size of a Bitmap-encoded disk chunk.
	ChunkBitmapBytes = ChunkWords * 8
	// ChunkBitmapEncodedBytes is the total byte size of a Bitmap disk chunk.
	ChunkBitmapEncodedBytes = 1 + ChunkBitmapBytes
	// MaxArrayCount is the maximum number of elements in a canonical Array chunk.
	MaxArrayCount = 256
	// MaxRunCount is the maximum number of runs in a canonical Run chunk
	// (1 + 4*127 = 509 < 513; 128 runs ties Bitmap at 513 and uses Bitmap).
	MaxRunCount = 127

	// TagArray marks a sorted uint16 LE offset list (1 + 2*N bytes, 1 <= N <= 256).
	TagArray byte = 0x01
	// TagBitmap marks a fixed 512-byte little-endian bitset (513 bytes total).
	TagBitmap byte = 0x02
	// TagRun marks sorted non-adjacent [start, length-1] uint16 LE pairs (1 + 4*R bytes).
	TagRun byte = 0x03
)

// Chunk is a decoded 4,096-bit disk bitmap chunk covering offsets 0..4095.
type Chunk struct {
	words [ChunkWords]uint64
}

// ValidateOffsets checks that every offset is within 0..4095.
func ValidateOffsets(offsets []uint16) error {
	for i, off := range offsets {
		if off >= ChunkBits {
			return fmt.Errorf("bitmap chunk offset %d at index %d is out of range 0..%d", off, i, ChunkBits-1)
		}
	}
	return nil
}

// Set sets the bit at offset (must be < ChunkBits).
func (c *Chunk) Set(offset uint16) {
	c.words[offset>>6] |= 1 << (offset & 63)
}

// Clear clears the bit at offset (must be < ChunkBits).
func (c *Chunk) Clear(offset uint16) {
	c.words[offset>>6] &^= 1 << (offset & 63)
}

// Contains reports whether offset is set in c.
func (c *Chunk) Contains(offset uint16) bool {
	if offset >= ChunkBits {
		return false
	}
	return (c.words[offset>>6] & (1 << (offset & 63))) != 0
}

// Cardinality returns the number of set bits in c.
func (c *Chunk) Cardinality() int {
	n := 0
	for _, w := range c.words {
		n += bits.OnesCount64(w)
	}
	return n
}

// IsEmpty reports whether c has no set bits.
func (c *Chunk) IsEmpty() bool {
	for _, w := range c.words {
		if w != 0 {
			return false
		}
	}
	return true
}

// Apply validates all offsets in set and clear, then clears every offset in
// clear and sets every offset in set.
func (c *Chunk) Apply(set, clear []uint16) error {
	if err := ValidateOffsets(clear); err != nil {
		return err
	}
	if err := ValidateOffsets(set); err != nil {
		return err
	}
	for _, off := range clear {
		c.words[off>>6] &^= 1 << (off & 63)
	}
	for _, off := range set {
		c.words[off>>6] |= 1 << (off & 63)
	}
	return nil
}

// ForEach calls fn for every set offset in ascending order until fn returns false.
func (c *Chunk) ForEach(fn func(offset uint16) bool) {
	for wi, w := range c.words {
		base := uint16(wi << 6)
		for w != 0 {
			tz := uint16(bits.TrailingZeros64(w))
			if !fn(base + tz) {
				return
			}
			w &= w - 1
		}
	}
}

// stats returns the cardinality and number of maximal contiguous runs of c.
func (c *Chunk) stats() (card, runs int) {
	var prev uint64
	for _, w := range c.words {
		if w != 0 {
			card += bits.OnesCount64(w)
			starts := w &^ ((w << 1) | prev)
			runs += bits.OnesCount64(starts)
		}
		prev = w >> 63
	}
	return card, runs
}

// canonicalTag chooses the unique canonical disk tag for a non-empty chunk
// with cardinality card and maximal run count runs.
func canonicalTag(card, runs int) byte {
	bestTag := TagBitmap
	bestSize := ChunkBitmapEncodedBytes
	if card <= MaxArrayCount {
		bestTag = TagArray
		bestSize = 1 + 2*card
	}
	if 1+4*runs < bestSize {
		return TagRun
	}
	return bestTag
}

// Encode encodes c into its canonical disk representation, returning nil when
// c is empty (signaling that the KV key should be deleted).
func (c *Chunk) Encode() []byte {
	card, runs := c.stats()
	if card == 0 {
		return nil
	}
	switch canonicalTag(card, runs) {
	case TagRun:
		return c.encodeRun(runs)
	case TagArray:
		return c.encodeArray(card)
	default:
		return c.encodeBitmap()
	}
}

func (c *Chunk) encodeArray(card int) []byte {
	buf := make([]byte, 1+2*card)
	buf[0] = TagArray
	pos := 1
	for wi, w := range c.words {
		base := uint16(wi << 6)
		for w != 0 {
			tz := uint16(bits.TrailingZeros64(w))
			binary.LittleEndian.PutUint16(buf[pos:], base+tz)
			pos += 2
			w &= w - 1
		}
	}
	return buf
}

func (c *Chunk) encodeBitmap() []byte {
	buf := make([]byte, ChunkBitmapEncodedBytes)
	buf[0] = TagBitmap
	for wi, w := range c.words {
		binary.LittleEndian.PutUint64(buf[1+wi*8:], w)
	}
	return buf
}

func (c *Chunk) encodeRun(runs int) []byte {
	buf := make([]byte, 1+4*runs)
	buf[0] = TagRun
	pos := 1
	inRun := false
	var start uint16
	for wi, w := range c.words {
		base := uint16(wi << 6)
		if w == 0 {
			if inRun {
				end := base - 1
				binary.LittleEndian.PutUint16(buf[pos:], start)
				binary.LittleEndian.PutUint16(buf[pos+2:], end-start)
				pos += 4
				inRun = false
			}
			continue
		}
		if w == ^uint64(0) {
			if !inRun {
				start = base
				inRun = true
			}
			continue
		}
		// Partial word: step through alternating 1-runs and 0-gaps.
		rem := w
		bit := uint16(0)
		for bit < 64 {
			if !inRun {
				tz := uint16(bits.TrailingZeros64(rem))
				if bit+tz >= 64 {
					break
				}
				bit += tz
				rem >>= tz
				start = base + bit
				inRun = true
			} else {
				ones := uint16(bits.TrailingZeros64(^rem))
				if bit+ones >= 64 {
					break
				}
				end := base + bit + ones - 1
				binary.LittleEndian.PutUint16(buf[pos:], start)
				binary.LittleEndian.PutUint16(buf[pos+2:], end-start)
				pos += 4
				inRun = false
				bit += ones
				rem >>= ones
			}
		}
	}
	if inRun {
		end := uint16(ChunkBits - 1)
		binary.LittleEndian.PutUint16(buf[pos:], start)
		binary.LittleEndian.PutUint16(buf[pos+2:], end-start)
	}
	return buf
}

// DecodeChunk decodes and validates a canonical 4,096-bit disk chunk. An empty
// slice decodes to an empty Chunk. Any malformed, out-of-bounds, unsorted,
// adjacent-run, or non-canonical encoding returns an error.
func DecodeChunk(data []byte) (Chunk, error) {
	var c Chunk
	if len(data) == 0 {
		return c, nil
	}
	switch data[0] {
	case TagArray:
		payload := data[1:]
		if len(payload) == 0 || len(payload)%2 != 0 {
			return Chunk{}, fmt.Errorf("decode bitmap array chunk: invalid payload length %d", len(payload))
		}
		count := len(payload) / 2
		if count > MaxArrayCount {
			return Chunk{}, fmt.Errorf("decode bitmap array chunk: element count %d exceeds %d", count, MaxArrayCount)
		}
		var prev uint16
		runs := 0
		for i := range count {
			v := binary.LittleEndian.Uint16(payload[i*2:])
			if v >= ChunkBits {
				return Chunk{}, fmt.Errorf("decode bitmap array chunk: offset %d at index %d exceeds %d", v, i, ChunkBits-1)
			}
			if i == 0 {
				runs = 1
			} else {
				if v <= prev {
					return Chunk{}, fmt.Errorf("decode bitmap array chunk: offset %d at index %d is not strictly greater than %d", v, i, prev)
				}
				if v > prev+1 {
					runs++
				}
			}
			prev = v
			c.words[v>>6] |= 1 << (v & 63)
		}
		if canonicalTag(count, runs) != TagArray {
			return Chunk{}, fmt.Errorf("decode bitmap array chunk: non-canonical array encoding for %d bits and %d runs", count, runs)
		}
		return c, nil

	case TagBitmap:
		if len(data) != ChunkBitmapEncodedBytes {
			return Chunk{}, fmt.Errorf("decode bitmap chunk: length %d, want %d", len(data), ChunkBitmapEncodedBytes)
		}
		for wi := range ChunkWords {
			c.words[wi] = binary.LittleEndian.Uint64(data[1+wi*8:])
		}
		card, runs := c.stats()
		if card == 0 || canonicalTag(card, runs) != TagBitmap {
			return Chunk{}, fmt.Errorf("decode bitmap chunk: non-canonical bitmap encoding for %d bits and %d runs", card, runs)
		}
		return c, nil

	case TagRun:
		payload := data[1:]
		if len(payload) == 0 || len(payload)%4 != 0 {
			return Chunk{}, fmt.Errorf("decode bitmap run chunk: invalid payload length %d", len(payload))
		}
		runs := len(payload) / 4
		if runs > MaxRunCount {
			return Chunk{}, fmt.Errorf("decode bitmap run chunk: run count %d exceeds %d", runs, MaxRunCount)
		}
		var prevEnd uint32
		card := 0
		for i := range runs {
			start := binary.LittleEndian.Uint16(payload[i*4:])
			lenMinus1 := binary.LittleEndian.Uint16(payload[i*4+2:])
			end := uint32(start) + uint32(lenMinus1)
			if end >= ChunkBits {
				return Chunk{}, fmt.Errorf("decode bitmap run chunk: run %d [%d..%d] exceeds %d", i, start, end, ChunkBits-1)
			}
			if i > 0 && uint32(start) <= prevEnd+1 {
				return Chunk{}, fmt.Errorf("decode bitmap run chunk: run %d start %d is unsorted or adjacent to previous end %d", i, start, prevEnd)
			}
			prevEnd = end
			card += int(lenMinus1) + 1
			setBitRange(c.words[:], start, uint16(end))
		}
		if canonicalTag(card, runs) != TagRun {
			return Chunk{}, fmt.Errorf("decode bitmap run chunk: non-canonical run encoding for %d bits and %d runs", card, runs)
		}
		return c, nil

	default:
		return Chunk{}, fmt.Errorf("decode bitmap chunk: unknown tag 0x%02x", data[0])
	}
}

// ApplyChunk decodes raw (treating nil/empty as an empty chunk), clears clear,
// sets set, and returns the canonical encoded bytes (or nil if empty).
func ApplyChunk(raw []byte, set, clear []uint16) ([]byte, error) {
	c, err := DecodeChunk(raw)
	if err != nil {
		return nil, err
	}
	if err := c.Apply(set, clear); err != nil {
		return nil, err
	}
	return c.Encode(), nil
}

// setBitRange sets all bits in the inclusive range [start, end] in words.
func setBitRange(words []uint64, start, end uint16) {
	wStart := start >> 6
	wEnd := end >> 6
	loMask := ^uint64(0) << (start & 63)
	hiMask := ^uint64(0) >> (63 - (end & 63))
	if wStart == wEnd {
		words[wStart] |= loMask & hiMask
		return
	}
	words[wStart] |= loMask
	for w := wStart + 1; w < wEnd; w++ {
		words[w] = ^uint64(0)
	}
	words[wEnd] |= hiMask
}
