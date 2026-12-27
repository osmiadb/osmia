package datafile

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/bits"
	"sort"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
)

// maxTrieDepth is the maximum number of key bytes encoded as trie edges in
// SuRF. Keys sharing a 64-byte prefix collapse into one leaf at depth 64 with
// its suffix cleared, bounding worst-case SuRF size per item.
const maxTrieDepth = 64

// surfHeaderSize is the fixed header of an encoded SuRF payload:
// denseLevels (1 byte) + numDenseNodes (4 bytes) + numSparseEdges (4 bytes).
const surfHeaderSize = 1 + 4 + 4

// surfRec is one deduplicated key prefix in a surfBuilder. When multiple keys
// share the same maxTrieDepth-byte prefix, n is clamped to maxTrieDepth so
// that a leaf at depth maxTrieDepth has no suffix byte.
type surfRec struct {
	off uint32
	n   uint8
}

// surfBuilder collects sorted keys in one pass and builds a SuRF trie.
type surfBuilder struct {
	keys []byte
	recs []surfRec
}

// add records key, which must be strictly greater than every previous key.
func (b *surfBuilder) add(key []byte) {
	if len(b.recs) > 0 && len(key) >= maxTrieDepth {
		last := &b.recs[len(b.recs)-1]
		if last.n >= maxTrieDepth && bytes.Equal(b.keys[last.off:last.off+maxTrieDepth], key[:maxTrieDepth]) {
			last.n = maxTrieDepth
			return
		}
	}
	n := min(len(key), maxTrieDepth+1)
	off := uint32(len(b.keys))
	b.keys = append(b.keys, key[:n]...)
	b.recs = append(b.recs, surfRec{off: off, n: uint8(n)})
}

func (b *surfBuilder) key(i int) []byte {
	r := b.recs[i]
	end := r.off + uint32(r.n)
	return b.keys[r.off:end:end]
}

// bitvec is a bitvector backed by raw little-endian bytes, with optional
// 64-bit block cumulative popcount headers for O(1) rank1 and O(log W) select1.
type bitvec struct {
	raw   []byte
	nbits uint32
	rank  []uint32
}

func newBitvec(raw []byte, nbits uint32, withRank bool, what string) (bitvec, error) {
	wantBytes := (uint64(nbits) + 7) / 8
	if uint64(len(raw)) != wantBytes {
		return bitvec{}, corrupted("the %s bitvector of a SuRF filter has %d bytes, want %d", what, len(raw), wantBytes)
	}
	if rem := nbits % 8; rem != 0 && raw[len(raw)-1]&(byte(0xff)<<rem) != 0 {
		return bitvec{}, corrupted("the %s bitvector of a SuRF filter has non-zero trailing bits", what)
	}
	bv := bitvec{raw: raw, nbits: nbits}
	if withRank {
		words := (nbits + 63) / 64
		bv.rank = make([]uint32, words+1)
		var total uint32
		for w := range words {
			bv.rank[w] = total
			total += uint32(bits.OnesCount64(bv.word(w)))
		}
		bv.rank[words] = total
	}
	return bv, nil
}

// word returns the w-th 64-bit little-endian word of b, zero-padded past the
// end of raw.
func (b *bitvec) word(w uint32) uint64 {
	off := int(w) * 8
	if off >= len(b.raw) {
		return 0
	}
	rem := b.raw[off:]
	if len(rem) >= 8 {
		return binary.LittleEndian.Uint64(rem)
	}
	var v uint64
	for i, c := range rem {
		v |= uint64(c) << (8 * i)
	}
	return v
}

func (b *bitvec) get(pos uint32) bool {
	return (b.raw[pos>>3]>>(pos&7))&1 != 0
}

func (b *bitvec) ones() uint32 {
	if len(b.rank) == 0 {
		return 0
	}
	return b.rank[len(b.rank)-1]
}

// rank1 returns the count of 1-bits in [0, pos] (inclusive).
func (b *bitvec) rank1(pos uint32) uint32 {
	w := pos >> 6
	mask := ^uint64(0) >> (63 - (pos & 63))
	return b.rank[w] + uint32(bits.OnesCount64(b.word(w)&mask))
}

// select1 returns the 0-based bit position of the k-th 1-bit (1-based).
func (b *bitvec) select1(k uint32) uint32 {
	lo, hi := 0, len(b.rank)-1
	for lo+1 < hi {
		mid := lo + (hi-lo)/2
		if b.rank[mid] < k {
			lo = mid
		} else {
			hi = mid
		}
	}
	w := uint32(lo)
	rem := k - b.rank[w]
	word := b.word(w)
	for rem > 1 {
		word &= word - 1
		rem--
	}
	return w*64 + uint32(bits.TrailingZeros64(word))
}

// denseNext1 returns the smallest byte c >= fromByte in dense node nodeID
// whose bit is set, or false if none exists.
func (b *bitvec) denseNext1(nodeID uint32, fromByte int) (int, bool) {
	if fromByte >= 256 {
		return 0, false
	}
	baseWord := nodeID * 4
	startW := uint32(fromByte) >> 6
	startBit := uint32(fromByte) & 63
	for w := startW; w < 4; w++ {
		word := b.word(baseWord + w)
		if w == startW {
			word &= ^uint64(0) << startBit
		}
		if word != 0 {
			return int(w*64) + bits.TrailingZeros64(word), true
		}
	}
	return 0, false
}

// bitWriter appends bits into a byte slice in little-endian bit order.
type bitWriter struct {
	buf   []byte
	nbits uint32
}

func (w *bitWriter) push(bit bool) {
	if w.nbits%8 == 0 {
		w.buf = append(w.buf, 0)
	}
	if bit {
		w.buf[w.nbits>>3] |= 1 << (w.nbits & 7)
	}
	w.nbits++
}

func (w *bitWriter) setAt(pos uint32) {
	w.buf[pos>>3] |= 1 << (pos & 7)
}

// surf is a decoded Succinct Range Filter (LOUDS-Dense + LOUDS-Sparse +
// 8-bit real suffix). Its raw slices point into the decoded filter block body.
type surf struct {
	denseLevels      uint8
	numDenseNodes    uint32
	numSparseEdges   uint32
	numSparseNodes   uint32
	startSparseNodes uint32
	numDenseLeaves   uint32

	dLabels      bitvec
	dHasChild    bitvec
	dIsPrefixKey bitvec

	sLabels      []byte
	sHasChild    bitvec
	sLouds       bitvec
	sIsPrefixKey bitvec

	hasSuffix bitvec
	suffixes  []byte
}

type levelEdge struct {
	nodeIdx  uint32
	label    byte
	hasChild bool
	suffix   opt.Val[byte]
}

type surfLevel struct {
	isPrefixKey []bool
	edges       []levelEdge
}

// build builds a SuRF filter from the sorted keys added to b.
func (b *surfBuilder) build() surf {
	type span struct{ lo, hi int }
	cur := []span{{0, len(b.recs)}}
	var levels []surfLevel

	for depth := 0; len(cur) > 0; depth++ {
		lvl := surfLevel{isPrefixKey: make([]bool, len(cur))}
		var next []span
		for ni, sp := range cur {
			pos := sp.lo
			if len(b.key(pos)) == depth {
				lvl.isPrefixKey[ni] = true
				pos++
			}
			for pos < sp.hi {
				c := b.key(pos)[depth]
				gEnd := pos + 1
				for gEnd < sp.hi && b.key(gEnd)[depth] == c {
					gEnd++
				}
				e := levelEdge{nodeIdx: uint32(ni), label: c}
				if gEnd-pos == 1 {
					k := b.key(pos)
					if len(k) > depth+1 {
						e.suffix = opt.Some(k[depth+1])
					}
				} else {
					e.hasChild = true
					next = append(next, span{pos, gEnd})
				}
				lvl.edges = append(lvl.edges, e)
				pos = gEnd
			}
		}
		levels = append(levels, lvl)
		cur = next
	}

	// Choose denseLevels so LOUDS-Dense is used whenever it is smaller than
	// LOUDS-Sparse or negligible (<= 1/128) compared to the sparse tail. When
	// the entire file holds only the empty key "", root has 0 edges and must
	// live in LOUDS-Dense so every LOUDS-Sparse node has at least one edge.
	denseLevels := 0
	if len(levels) == 1 && len(levels[0].edges) == 0 {
		denseLevels = 1
	} else {
		var totalSparse uint64
		for _, lvl := range levels {
			nodes := uint64(len(lvl.isPrefixKey))
			edges := uint64(len(lvl.edges))
			totalSparse += edges + 2*((edges+7)/8) + (nodes+7)/8
		}
		var denseSum, sparseSum uint64
		for d, lvl := range levels {
			nodes := uint64(len(lvl.isPrefixKey))
			edges := uint64(len(lvl.edges))
			denseSum += 64*nodes + (nodes+7)/8
			sparseSum += edges + 2*((edges+7)/8) + (nodes+7)/8
			sparseTail := totalSparse - sparseSum
			if denseSum <= sparseSum || denseSum*128 <= sparseTail {
				denseLevels = d + 1
			} else {
				break
			}
		}
	}

	var numDenseNodes uint32
	for d := range denseLevels {
		numDenseNodes += uint32(len(levels[d].isPrefixKey))
	}

	var dLabelsRaw, dHasChildRaw []byte
	var dIsPrefixW bitWriter
	var hasSuffixW bitWriter
	var suffixes []byte

	if numDenseNodes > 0 {
		dLabelsRaw = make([]byte, uint64(numDenseNodes)*32)
		dHasChildRaw = make([]byte, uint64(numDenseNodes)*32)
		dLabelsW := bitWriter{buf: dLabelsRaw}
		dHasChildW := bitWriter{buf: dHasChildRaw}
		var nodeOff uint32
		for d := range denseLevels {
			lvl := levels[d]
			for _, pk := range lvl.isPrefixKey {
				dIsPrefixW.push(pk)
			}
			for _, e := range lvl.edges {
				bitPos := (nodeOff+e.nodeIdx)*256 + uint32(e.label)
				dLabelsW.setAt(bitPos)
				if e.hasChild {
					dHasChildW.setAt(bitPos)
				} else {
					suf, has := e.suffix.Get()
					hasSuffixW.push(has)
					if has {
						suffixes = append(suffixes, suf)
					}
				}
			}
			nodeOff += uint32(len(lvl.isPrefixKey))
		}
	}

	var sLabels []byte
	var sHasChildW, sLoudsW, sIsPrefixW bitWriter
	for d := denseLevels; d < len(levels); d++ {
		lvl := levels[d]
		for _, pk := range lvl.isPrefixKey {
			sIsPrefixW.push(pk)
		}
		prevNode := ^uint32(0)
		for _, e := range lvl.edges {
			sLabels = append(sLabels, e.label)
			sHasChildW.push(e.hasChild)
			sLoudsW.push(e.nodeIdx != prevNode)
			prevNode = e.nodeIdx
			if !e.hasChild {
				suf, has := e.suffix.Get()
				hasSuffixW.push(has)
				if has {
					suffixes = append(suffixes, suf)
				}
			}
		}
	}

	return surf{
		denseLevels:    uint8(denseLevels),
		numDenseNodes:  numDenseNodes,
		numSparseEdges: uint32(len(sLabels)),
		dLabels:        bitvec{raw: dLabelsRaw},
		dHasChild:      bitvec{raw: dHasChildRaw},
		dIsPrefixKey:   bitvec{raw: dIsPrefixW.buf},
		sLabels:        sLabels,
		sHasChild:      bitvec{raw: sHasChildW.buf},
		sLouds:         bitvec{raw: sLoudsW.buf},
		sIsPrefixKey:   bitvec{raw: sIsPrefixW.buf},
		hasSuffix:      bitvec{raw: hasSuffixW.buf},
		suffixes:       suffixes,
	}
}

func appendSuRFParts(dst []byte, denseLevels uint8, numDenseNodes, numSparseEdges uint32,
	dLabels, dHasChild, dIsPrefixKey,
	sLabels, sHasChild, sLouds, sIsPrefixKey,
	hasSuffix, suffixes []byte) []byte {
	le := binary.LittleEndian
	dst = append(dst, denseLevels)
	dst = le.AppendUint32(dst, numDenseNodes)
	dst = le.AppendUint32(dst, numSparseEdges)
	dst = append(dst, dLabels...)
	dst = append(dst, dHasChild...)
	dst = append(dst, dIsPrefixKey...)
	dst = append(dst, sLabels...)
	dst = append(dst, sHasChild...)
	dst = append(dst, sLouds...)
	dst = append(dst, sIsPrefixKey...)
	dst = append(dst, hasSuffix...)
	return append(dst, suffixes...)
}

// appendSuRF appends the canonical encoding of sf to dst.
func appendSuRF(dst []byte, sf surf) []byte {
	return appendSuRFParts(dst, sf.denseLevels, sf.numDenseNodes, sf.numSparseEdges,
		sf.dLabels.raw, sf.dHasChild.raw, sf.dIsPrefixKey.raw,
		sf.sLabels, sf.sHasChild.raw, sf.sLouds.raw, sf.sIsPrefixKey.raw,
		sf.hasSuffix.raw, sf.suffixes)
}

// decodeSuRF decodes a canonical SuRF payload from the prefix of b and returns
// the decoded filter and the number of bytes consumed.
func decodeSuRF(b []byte) (surf, uint64, error) {
	if len(b) < surfHeaderSize {
		return surf{}, 0, corrupted("the SuRF filter of a data file has %d bytes, fewer than the %d-byte header", len(b), surfHeaderSize)
	}
	r := reader{b: b}
	denseLevels := b[0]
	r.off = 1
	numDenseNodes := r.u32()
	numSparseEdges := r.u32()

	if denseLevels > maxTrieDepth {
		return surf{}, 0, corrupted("the SuRF filter of a data file has %d dense levels, more than %d", denseLevels, maxTrieDepth)
	}
	if (denseLevels == 0) != (numDenseNodes == 0) {
		return surf{}, 0, corrupted("the SuRF filter of a data file has %d dense levels and %d dense nodes", denseLevels, numDenseNodes)
	}
	if numDenseNodes == 0 && numSparseEdges == 0 {
		return surf{}, 0, corrupted("the SuRF filter of a data file is empty")
	}

	sf := surf{
		denseLevels:    denseLevels,
		numDenseNodes:  numDenseNodes,
		numSparseEdges: numSparseEdges,
	}

	var err error
	if numDenseNodes > 0 {
		denseMapBytes := uint64(numDenseNodes) * 32
		denseBits := uint64(numDenseNodes) * 256
		if denseBits > uint64(^uint32(0)) {
			return surf{}, 0, corrupted("the SuRF filter of a data file has too many dense nodes (%d)", numDenseNodes)
		}
		dLabelsRaw := r.take(denseMapBytes)
		dHasChildRaw := r.take(denseMapBytes)
		dIsPrefixRaw := r.take((uint64(numDenseNodes) + 7) / 8)
		if r.err != nil {
			return surf{}, 0, fmt.Errorf("the dense part of the SuRF filter of a data file: %w", r.err)
		}
		for i := range dHasChildRaw {
			if dHasChildRaw[i]&^dLabelsRaw[i] != 0 {
				return surf{}, 0, corrupted("the SuRF filter of a data file has a dense child bit without a label bit")
			}
		}
		if sf.dLabels, err = newBitvec(dLabelsRaw, uint32(denseBits), true, "dense labels"); err != nil {
			return surf{}, 0, err
		}
		if sf.dHasChild, err = newBitvec(dHasChildRaw, uint32(denseBits), true, "dense hasChild"); err != nil {
			return surf{}, 0, err
		}
		if sf.dIsPrefixKey, err = newBitvec(dIsPrefixRaw, numDenseNodes, false, "dense isPrefixKey"); err != nil {
			return surf{}, 0, err
		}
		dChildOnes := sf.dHasChild.ones()
		if dChildOnes < numDenseNodes-1 {
			return surf{}, 0, corrupted("the SuRF filter of a data file has %d dense child edges for %d dense nodes", dChildOnes, numDenseNodes)
		}
		sf.startSparseNodes = dChildOnes - (numDenseNodes - 1)
		sf.numDenseLeaves = sf.dLabels.ones() - dChildOnes
		if numSparseEdges == 0 && sf.startSparseNodes != 0 {
			return surf{}, 0, corrupted("the SuRF filter of a data file has %d dangling dense child edges with no sparse level", sf.startSparseNodes)
		}
		if numSparseEdges > 0 && sf.startSparseNodes == 0 {
			return surf{}, 0, corrupted("the SuRF filter of a data file has sparse edges with no parent edge from the dense levels")
		}
	}

	var numSparseLeaves uint32
	if numSparseEdges > 0 {
		sf.sLabels = r.take(uint64(numSparseEdges))
		edgeBitBytes := (uint64(numSparseEdges) + 7) / 8
		sHasChildRaw := r.take(edgeBitBytes)
		sLoudsRaw := r.take(edgeBitBytes)
		if r.err != nil {
			return surf{}, 0, fmt.Errorf("the sparse part of the SuRF filter of a data file: %w", r.err)
		}
		if sf.sHasChild, err = newBitvec(sHasChildRaw, numSparseEdges, true, "sparse hasChild"); err != nil {
			return surf{}, 0, err
		}
		if sf.sLouds, err = newBitvec(sLoudsRaw, numSparseEdges, true, "sparse louds"); err != nil {
			return surf{}, 0, err
		}
		if !sf.sLouds.get(0) {
			return surf{}, 0, corrupted("the sparse louds bitvector of a SuRF filter does not start with 1")
		}
		sf.numSparseNodes = sf.sLouds.ones()
		if numDenseNodes == 0 {
			sf.startSparseNodes = 1
		}
		sChildOnes := sf.sHasChild.ones()
		if uint64(sf.startSparseNodes)+uint64(sChildOnes) != uint64(sf.numSparseNodes) {
			return surf{}, 0, corrupted("the SuRF filter of a data file has %d sparse nodes, want %d from parent edges", sf.numSparseNodes, uint64(sf.startSparseNodes)+uint64(sChildOnes))
		}
		sIsPrefixRaw := r.take((uint64(sf.numSparseNodes) + 7) / 8)
		if r.err != nil {
			return surf{}, 0, fmt.Errorf("the sparse prefix keys of the SuRF filter of a data file: %w", r.err)
		}
		if sf.sIsPrefixKey, err = newBitvec(sIsPrefixRaw, sf.numSparseNodes, false, "sparse isPrefixKey"); err != nil {
			return surf{}, 0, err
		}
		numSparseLeaves = numSparseEdges - sChildOnes
	}

	numLeaves := uint64(sf.numDenseLeaves) + uint64(numSparseLeaves)
	if numLeaves > uint64(^uint32(0)) {
		return surf{}, 0, corrupted("the SuRF filter of a data file has too many leaves (%d)", numLeaves)
	}
	hasSuffixRaw := r.take((numLeaves + 7) / 8)
	if r.err != nil {
		return surf{}, 0, fmt.Errorf("the suffix flags of the SuRF filter of a data file: %w", r.err)
	}
	if sf.hasSuffix, err = newBitvec(hasSuffixRaw, uint32(numLeaves), true, "hasSuffix"); err != nil {
		return surf{}, 0, err
	}
	sf.suffixes = r.take(uint64(sf.hasSuffix.ones()))
	if r.err != nil {
		return surf{}, 0, fmt.Errorf("the suffixes of the SuRF filter of a data file: %w", r.err)
	}

	// Verify the BFS tree shape: strictly forward parent->child edges,
	// non-decreasing BFS depths within [0, maxTrieDepth-1], exact denseLevels
	// boundary, strictly sorted sparse node labels, and non-empty nodes.
	totalNodes := uint64(sf.numDenseNodes) + uint64(sf.numSparseNodes)
	depths := make([]uint8, totalNodes)
	if sf.numDenseNodes > 0 {
		var nextChild uint32 = 1
		for u := range sf.numDenseNodes {
			du := depths[u]
			if u > 0 && du < depths[u-1] {
				return surf{}, 0, corrupted("the dense nodes of a SuRF filter are not in level order")
			}
			if du >= sf.denseLevels {
				return surf{}, 0, corrupted("dense node %d of a SuRF filter has depth %d, not below denseLevels %d", u, du, sf.denseLevels)
			}
			var hasLabel bool
			baseW := u * 4
			for w := range uint32(4) {
				if sf.dLabels.word(baseW+w) != 0 {
					hasLabel = true
				}
				cw := sf.dHasChild.word(baseW + w)
				for cw != 0 {
					cw &= cw - 1
					if nextChild <= u || uint64(nextChild) >= totalNodes {
						return surf{}, 0, corrupted("dense node %d of a SuRF filter has invalid child %d", u, nextChild)
					}
					cd := du + 1
					if cd >= maxTrieDepth {
						return surf{}, 0, corrupted("the SuRF filter of a data file exceeds maximum trie depth %d", maxTrieDepth)
					}
					if nextChild < sf.numDenseNodes {
						if cd >= sf.denseLevels {
							return surf{}, 0, corrupted("dense child %d of a SuRF filter has depth %d at denseLevels %d", nextChild, cd, sf.denseLevels)
						}
					} else if cd != sf.denseLevels {
						return surf{}, 0, corrupted("sparse entry node %d of a SuRF filter has depth %d, want %d", nextChild, cd, sf.denseLevels)
					}
					depths[nextChild] = cd
					nextChild++
				}
			}
			if !hasLabel && (u > 0 || !sf.dIsPrefixKey.get(0)) {
				return surf{}, 0, corrupted("dense node %d of a SuRF filter has no edges", u)
			}
		}
		if depths[sf.numDenseNodes-1] != sf.denseLevels-1 {
			return surf{}, 0, corrupted("the SuRF filter of a data file has denseLevels %d but deepest dense node is at depth %d", sf.denseLevels, depths[sf.numDenseNodes-1])
		}
	}

	if sf.numSparseNodes > 0 {
		nextSparseChild := sf.startSparseNodes
		var edgePos uint32
		for s := range sf.numSparseNodes {
			g := sf.numDenseNodes + s
			ds := depths[g]
			if s > 0 && ds < depths[g-1] {
				return surf{}, 0, corrupted("the sparse nodes of a SuRF filter are not in level order")
			}
			if ds < sf.denseLevels || ds >= maxTrieDepth {
				return surf{}, 0, corrupted("sparse node %d of a SuRF filter has invalid depth %d", s, ds)
			}
			start := edgePos
			edgePos++
			for edgePos < sf.numSparseEdges && !sf.sLouds.get(edgePos) {
				if sf.sLabels[edgePos] <= sf.sLabels[edgePos-1] {
					return surf{}, 0, corrupted("sparse node %d of a SuRF filter has unsorted labels", s)
				}
				edgePos++
			}
			for p := start; p < edgePos; p++ {
				if !sf.sHasChild.get(p) {
					continue
				}
				if nextSparseChild <= s || nextSparseChild >= sf.numSparseNodes {
					return surf{}, 0, corrupted("sparse node %d of a SuRF filter has invalid child %d", s, nextSparseChild)
				}
				cd := ds + 1
				if cd >= maxTrieDepth {
					return surf{}, 0, corrupted("the SuRF filter of a data file exceeds maximum trie depth %d", maxTrieDepth)
				}
				depths[sf.numDenseNodes+nextSparseChild] = cd
				nextSparseChild++
			}
		}
	}

	return sf, r.off, nil
}

// surfFrame tracks a node on the active descent path during MayOverlap.
type surfFrame struct {
	dense   bool
	nodeID  uint32
	edgeIdx int
	endIdx  int
}

// mayOverlap reports whether any key represented by sf may lie in rng.
// When it returns false, no key that built sf lies in rng.
func (s *surf) mayOverlap(rng base.Range) bool {
	if rng.IsEmpty() {
		return false
	}
	var path [maxTrieDepth + 1]byte
	aLen, ok := s.seekFirstAfter(rng.Lower, &path)
	if !ok {
		return false
	}
	upper, hasUpper := rng.Upper.Key()
	if !hasUpper {
		return true
	}
	return bytes.Compare(path[:aLen], upper) < 0
}

// seekFirstAfter finds the first terminal in trie order whose represented
// interval extends past lower, writing the interval's start key A(v) into path
// and returning its length.
func (s *surf) seekFirstAfter(lower []byte, path *[maxTrieDepth + 1]byte) (int, bool) {
	var stack [maxTrieDepth]surfFrame
	dense := s.numDenseNodes > 0
	var nodeID uint32
	d := 0

	for {
		if d == len(lower) {
			return s.firstTerminalInSubtree(dense, nodeID, d, path)
		}
		target := lower[d]
		if dense {
			c, found := s.dLabels.denseNext1(nodeID, int(target))
			if !found {
				return s.advanceFromStack(&stack, d-1, path)
			}
			path[d] = byte(c)
			pos := nodeID*256 + uint32(c)
			if byte(c) > target {
				return s.finishDenseEdge(pos, d, path)
			}
			// Exact byte match at depth d.
			stack[d] = surfFrame{dense: true, nodeID: nodeID, edgeIdx: c, endIdx: 256}
			if s.dHasChild.get(pos) {
				dense, nodeID = s.denseChild(pos)
				d++
				continue
			}
			leafIdx := s.dLabels.rank1(pos) - s.dHasChild.rank1(pos) - 1
			return s.checkMatchedLeaf(leafIdx, d, lower, &stack, path)
		}

		// Sparse node.
		start, end := s.sparseNodeRange(nodeID)
		labels := s.sLabels[start:end]
		rel := sort.Search(len(labels), func(i int) bool { return labels[i] >= target })
		if rel == len(labels) {
			return s.advanceFromStack(&stack, d-1, path)
		}
		pos := start + uint32(rel)
		c := s.sLabels[pos]
		path[d] = c
		if c > target {
			return s.finishSparseEdge(pos, d, path)
		}
		// Exact byte match at depth d.
		stack[d] = surfFrame{dense: false, nodeID: nodeID, edgeIdx: int(pos), endIdx: int(end)}
		if s.sHasChild.get(pos) {
			nodeID = s.sparseChild(pos)
			d++
			continue
		}
		leafIdx := s.numDenseLeaves + (pos - s.sHasChild.rank1(pos))
		return s.checkMatchedLeaf(leafIdx, d, lower, &stack, path)
	}
}

func (s *surf) checkMatchedLeaf(leafIdx uint32, d int, lower []byte, stack *[maxTrieDepth]surfFrame, path *[maxTrieDepth + 1]byte) (int, bool) {
	leafDepth := d + 1
	if s.hasSuffix.get(leafIdx) {
		suf := s.suffixes[s.hasSuffix.rank1(leafIdx)-1]
		if len(lower) > leafDepth && suf < lower[leafDepth] {
			return s.advanceFromStack(stack, d, path)
		}
		path[leafDepth] = suf
		return leafDepth + 1, true
	}
	if leafDepth == maxTrieDepth {
		return maxTrieDepth, true
	}
	if len(lower) > leafDepth {
		return s.advanceFromStack(stack, d, path)
	}
	return leafDepth, true
}

func (s *surf) advanceFromStack(stack *[maxTrieDepth]surfFrame, top int, path *[maxTrieDepth + 1]byte) (int, bool) {
	for d := top; d >= 0; d-- {
		fr := stack[d]
		if fr.dense {
			c, found := s.dLabels.denseNext1(fr.nodeID, fr.edgeIdx+1)
			if !found {
				continue
			}
			path[d] = byte(c)
			return s.finishDenseEdge(fr.nodeID*256+uint32(c), d, path)
		}
		nextPos := fr.edgeIdx + 1
		if nextPos >= fr.endIdx {
			continue
		}
		pos := uint32(nextPos)
		path[d] = s.sLabels[pos]
		return s.finishSparseEdge(pos, d, path)
	}
	return 0, false
}

func (s *surf) finishDenseEdge(pos uint32, d int, path *[maxTrieDepth + 1]byte) (int, bool) {
	if s.dHasChild.get(pos) {
		childDense, childID := s.denseChild(pos)
		return s.firstTerminalInSubtree(childDense, childID, d+1, path)
	}
	leafIdx := s.dLabels.rank1(pos) - s.dHasChild.rank1(pos) - 1
	return s.appendLeafSuffix(leafIdx, d+1, path), true
}

func (s *surf) finishSparseEdge(pos uint32, d int, path *[maxTrieDepth + 1]byte) (int, bool) {
	if s.sHasChild.get(pos) {
		return s.firstTerminalInSubtree(false, s.sparseChild(pos), d+1, path)
	}
	leafIdx := s.numDenseLeaves + (pos - s.sHasChild.rank1(pos))
	return s.appendLeafSuffix(leafIdx, d+1, path), true
}

func (s *surf) firstTerminalInSubtree(dense bool, nodeID uint32, d int, path *[maxTrieDepth + 1]byte) (int, bool) {
	for {
		if dense {
			if s.dIsPrefixKey.get(nodeID) {
				return d, true
			}
			c, found := s.dLabels.denseNext1(nodeID, 0)
			if !found {
				return 0, false
			}
			path[d] = byte(c)
			pos := nodeID*256 + uint32(c)
			if s.dHasChild.get(pos) {
				dense, nodeID = s.denseChild(pos)
				d++
				continue
			}
			leafIdx := s.dLabels.rank1(pos) - s.dHasChild.rank1(pos) - 1
			return s.appendLeafSuffix(leafIdx, d+1, path), true
		}

		if s.sIsPrefixKey.get(nodeID) {
			return d, true
		}
		pos := s.sLouds.select1(nodeID + 1)
		path[d] = s.sLabels[pos]
		if s.sHasChild.get(pos) {
			nodeID = s.sparseChild(pos)
			d++
			continue
		}
		leafIdx := s.numDenseLeaves + (pos - s.sHasChild.rank1(pos))
		return s.appendLeafSuffix(leafIdx, d+1, path), true
	}
}

func (s *surf) appendLeafSuffix(leafIdx uint32, leafDepth int, path *[maxTrieDepth + 1]byte) int {
	if s.hasSuffix.get(leafIdx) {
		path[leafDepth] = s.suffixes[s.hasSuffix.rank1(leafIdx)-1]
		return leafDepth + 1
	}
	return leafDepth
}

func (s *surf) denseChild(pos uint32) (dense bool, id uint32) {
	childID := s.dHasChild.rank1(pos)
	if childID < s.numDenseNodes {
		return true, childID
	}
	return false, childID - s.numDenseNodes
}

func (s *surf) sparseChild(pos uint32) uint32 {
	return s.startSparseNodes + s.sHasChild.rank1(pos) - 1
}

func (s *surf) sparseNodeRange(nodeID uint32) (start, end uint32) {
	start = s.sLouds.select1(nodeID + 1)
	if nodeID+1 < s.numSparseNodes {
		end = s.sLouds.select1(nodeID + 2)
	} else {
		end = s.numSparseEdges
	}
	return start, end
}

func (b *bitvec) byteSize() int64 {
	return int64(len(b.raw)) + int64(len(b.rank))*4
}

func (s *surf) byteSize() int64 {
	return s.dLabels.byteSize() + s.dHasChild.byteSize() + s.dIsPrefixKey.byteSize() +
		int64(len(s.sLabels)) + s.sHasChild.byteSize() + s.sLouds.byteSize() + s.sIsPrefixKey.byteSize() +
		s.hasSuffix.byteSize() + int64(len(s.suffixes))
}
