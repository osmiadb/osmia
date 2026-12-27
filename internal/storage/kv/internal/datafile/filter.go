package datafile

import (
	"encoding/binary"
	"fmt"

	"github.com/osmiadb/osmia/internal/storage/internal/binaryfuse"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
)

// filter is the decoded combined filter of a data file: an 8-bit Binary Fuse
// Filter for point lookups and a depth-bounded SuRF for range queries.
type filter struct {
	bf  binaryfuse.Filter
	sf  surf
	ext []byte
}

// filterBuilder accumulates key hashes and deduplicated key prefixes in one
// pass as a Writer adds sorted items, then builds the combined filter payload.
type filterBuilder struct {
	hashes []uint64
	sb     surfBuilder
}

func (b *filterBuilder) add(key []byte) {
	b.hashes = append(b.hashes, binaryfuse.HashKey(key))
	b.sb.add(key)
}

func (b *filterBuilder) build() []byte {
	f := filter{
		bf: binaryfuse.Build(b.hashes),
		sf: b.sb.build(),
	}
	return appendFilter(nil, f)
}

func (f *filter) mayContain(key []byte) bool {
	return f.bf.MayContain(key)
}

func (f *filter) mayOverlap(rng base.Range) bool {
	return f.sf.mayOverlap(rng)
}

func (f *filter) byteSize() int64 {
	return int64(f.bf.ByteSize()) + f.sf.byteSize() + int64(len(f.ext))
}

// appendFilter appends the canonical body of a FuseAndSuRF filter block to
// dst: [bfLen uint32][BinaryFuse8][SuRF][extLen uint32][ext].
func appendFilter(dst []byte, f filter) []byte {
	lenPos := len(dst)
	dst = binary.LittleEndian.AppendUint32(dst, 0)
	bfStart := len(dst)
	dst = binaryfuse.Append(dst, f.bf)
	binary.LittleEndian.PutUint32(dst[lenPos:], uint32(len(dst)-bfStart))
	dst = appendSuRF(dst, f.sf)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(f.ext)))
	return append(dst, f.ext...)
}

// decodeFilter decodes the body of a FuseAndSuRF filter block.
func decodeFilter(body []byte) (filter, error) {
	r := reader{b: body}
	bfBytes := r.take(uint64(r.u32()))
	if r.err != nil {
		return filter{}, fmt.Errorf("the filter of a data file: %w", r.err)
	}
	bf, err := binaryfuse.Decode(bfBytes)
	if err != nil {
		return filter{}, fmt.Errorf("the Binary Fuse filter of a data file: %w", err)
	}
	if bf.Empty() {
		return filter{}, corrupted("the Binary Fuse filter of a data file is empty")
	}
	sf, consumed, err := decodeSuRF(body[r.off:])
	if err != nil {
		return filter{}, err
	}
	r.off += consumed
	ext := r.take(uint64(r.u32()))
	if r.err != nil {
		return filter{}, fmt.Errorf("the extension of the filter of a data file: %w", r.err)
	}
	if r.off != uint64(len(body)) {
		return filter{}, corrupted("the filter of a data file has %d bytes, and its parts end at %d", len(body), r.off)
	}
	return filter{bf: bf, sf: sf, ext: ext}, nil
}
