package watchreg

import (
	"bytes"
	"encoding/binary"

	"github.com/osmiadb/osmia/internal/format/keyspace/bitmap"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
)

// reverseMaxExpandedChunks bounds how many 65,536-row chunks are expanded into
// per-chunk hash buckets for a single full-chunk RoaringBitmap span or range
// write. Larger full-chunk spans live in fullSpans, and wider range writes
// (such as TRUNCATE, PURGE, or DROP TABLE) scan the prefix's allRefs set.
const reverseMaxExpandedChunks = 64

type reverseIndex struct {
	prefixes       intervalTree
	byPrefix       map[string]*reversePrefixState
	bucketToPrefix map[*intervalBucket]*reversePrefixState
}

type reversePrefixState struct {
	prefix      []byte
	key         string
	bucket      *intervalBucket
	allRefs     map[*reverseRef]struct{}
	byContainer map[uint64]map[*reverseRef]struct{}
	fullSpans   intervalTree
	spanRefs    map[*intervalBucket]map[*reverseRef]struct{}
}

type reverseRef struct {
	idx       *reverseIndex
	entry     *watchEntry
	ps        *reversePrefixState
	rows      *bitmap.RoaringBitmap
	chunks    []uint64
	spanBucks []*intervalBucket
}

func (idx *reverseIndex) insert(entry *watchEntry, prefix []byte, rows *bitmap.RoaringBitmap) *reverseRef {
	if len(prefix) == 0 || rows == nil || rows.IsEmpty() {
		return nil
	}
	if idx.byPrefix == nil {
		idx.byPrefix = make(map[string]*reversePrefixState)
		idx.bucketToPrefix = make(map[*intervalBucket]*reversePrefixState)
	}
	ps := idx.byPrefix[string(prefix)]
	if ps == nil {
		owned := bytes.Clone(prefix)
		b := idx.prefixes.upsertBucket(prefixKeyRange(owned))
		ps = &reversePrefixState{
			prefix:      owned,
			key:         string(owned),
			bucket:      b,
			allRefs:     make(map[*reverseRef]struct{}),
			byContainer: make(map[uint64]map[*reverseRef]struct{}),
		}
		idx.byPrefix[ps.key] = ps
		idx.bucketToPrefix[b] = ps
	}
	ref := &reverseRef{
		idx:   idx,
		entry: entry,
		ps:    ps,
		rows:  rows.Clone(),
	}
	ps.allRefs[ref] = struct{}{}
	ref.rows.ForEachChunkSpan(func(startHigh, endHigh uint64) bool {
		if endHigh-startHigh <= reverseMaxExpandedChunks {
			for h := startHigh; h < endHigh; h++ {
				set := ps.byContainer[h]
				if set == nil {
					set = make(map[*reverseRef]struct{})
					ps.byContainer[h] = set
				}
				set[ref] = struct{}{}
				ref.chunks = append(ref.chunks, h)
			}
			return true
		}
		if ps.spanRefs == nil {
			ps.spanRefs = make(map[*intervalBucket]map[*reverseRef]struct{})
		}
		sb := ps.fullSpans.upsertBucket(chunkSpanRange(startHigh, endHigh))
		set := ps.spanRefs[sb]
		if set == nil {
			set = make(map[*reverseRef]struct{})
			ps.spanRefs[sb] = set
		}
		set[ref] = struct{}{}
		ref.spanBucks = append(ref.spanBucks, sb)
		return true
	})
	return ref
}

func (idx *reverseIndex) remove(ref *reverseRef) {
	ps := ref.ps
	if ps == nil {
		return
	}
	delete(ps.allRefs, ref)
	for _, h := range ref.chunks {
		if set := ps.byContainer[h]; set != nil {
			delete(set, ref)
			if len(set) == 0 {
				delete(ps.byContainer, h)
			}
		}
	}
	for _, sb := range ref.spanBucks {
		if set := ps.spanRefs[sb]; set != nil {
			delete(set, ref)
			if len(set) == 0 {
				delete(ps.spanRefs, sb)
				ps.fullSpans.deleteBucket(sb)
			}
		}
	}
	if len(ps.allRefs) == 0 {
		delete(idx.bucketToPrefix, ps.bucket)
		idx.prefixes.deleteBucket(ps.bucket)
		delete(idx.byPrefix, ps.key)
	}
	ref.idx = nil
	ref.entry = nil
	ref.ps = nil
	ref.rows = nil
	ref.chunks = nil
	ref.spanBucks = nil
}

func (idx *reverseIndex) match(kr keyRange, pt bool, visits *int, onHit func(*watchEntry)) {
	if idx.prefixes.root == nil {
		return
	}
	idx.prefixes.collectOverlapping(kr, visits, func(b *intervalBucket) {
		ps := idx.bucketToPrefix[b]
		if ps == nil {
			return
		}
		if pt {
			matchReversePoint(ps, kr.Lower, visits, onHit)
			return
		}
		matchReverseRange(ps, kr, visits, onHit)
	})
}

func matchReversePoint(ps *reversePrefixState, key []byte, visits *int, onHit func(*watchEntry)) {
	if len(key) < len(ps.prefix) || !bytes.HasPrefix(key, ps.prefix) {
		return
	}
	rowID, ok := tablekey.DecodeBitmapReverseSuffix(key[len(ps.prefix):])
	if !ok {
		return
	}
	high := uint64(rowID) >> 16
	if set := ps.byContainer[high]; len(set) > 0 {
		for ref := range set {
			if visits != nil {
				*visits++
			}
			if !ref.entry.queued && ref.rows.Contains(uint64(rowID)) {
				onHit(ref.entry)
			}
		}
	}
	if ps.fullSpans.root != nil {
		ps.fullSpans.collectOverlapping(chunkSpanRange(high, high+1), visits, func(sb *intervalBucket) {
			for ref := range ps.spanRefs[sb] {
				if visits != nil {
					*visits++
				}
				if !ref.entry.queued && ref.rows.Contains(uint64(rowID)) {
					onHit(ref.entry)
				}
			}
		})
	}
}

func matchReverseRange(ps *reversePrefixState, kr keyRange, visits *int, onHit func(*watchEntry)) {
	lo, hi, ok := tablekey.BitmapReverseRowRange(ps.prefix, kr.Lower, kr.Upper)
	if !ok {
		return
	}
	hlo, hhi := uint64(lo)>>16, uint64(hi)>>16
	if hhi-hlo <= reverseMaxExpandedChunks {
		for h := hlo; h <= hhi; h++ {
			for ref := range ps.byContainer[h] {
				if visits != nil {
					*visits++
				}
				if !ref.entry.queued && ref.rows.HasAnyInRange(uint64(lo), uint64(hi)) {
					onHit(ref.entry)
				}
			}
		}
		if ps.fullSpans.root != nil {
			ps.fullSpans.collectOverlapping(chunkSpanRange(hlo, hhi+1), visits, func(sb *intervalBucket) {
				for ref := range ps.spanRefs[sb] {
					if visits != nil {
						*visits++
					}
					if !ref.entry.queued && ref.rows.HasAnyInRange(uint64(lo), uint64(hi)) {
						onHit(ref.entry)
					}
				}
			})
		}
		return
	}
	for ref := range ps.allRefs {
		if visits != nil {
			*visits++
		}
		if !ref.entry.queued && ref.rows.HasAnyInRange(uint64(lo), uint64(hi)) {
			onHit(ref.entry)
		}
	}
}

func prefixKeyRange(prefix []byte) keyRange {
	lower := bytes.Clone(prefix)
	var upper []byte
	for i := len(lower) - 1; i >= 0; i-- {
		if lower[i] < 0xff {
			upper = bytes.Clone(lower[:i+1])
			upper[i]++
			break
		}
	}
	return keyRange{Lower: lower, Upper: upper}
}

func chunkSpanRange(startHigh, endHigh uint64) keyRange {
	lower := make([]byte, 8)
	upper := make([]byte, 8)
	binary.BigEndian.PutUint64(lower, startHigh)
	binary.BigEndian.PutUint64(upper, endHigh)
	return keyRange{Lower: lower, Upper: upper}
}
