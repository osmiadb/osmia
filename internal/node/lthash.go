package node

import (
	"crypto/sha256"
	"crypto/sha3"
	"encoding/binary"
)

// ltLanes is the number of the 16-bit lanes of an LtHash: 2 KiB.
const ltLanes = 1024

// LtHash is a lattice hash of a multiset of items: the sum, lane by lane
// modulo 2^16, of the SHAKE128 output of 2 KiB of each item. The sum does
// not depend on the order of the items, two sums add to the sum of the
// union of their multisets, and a sum less the sum of a sub-multiset is the
// sum of the rest. The zero value is the sum of no item.
type LtHash [ltLanes]uint16

// ltItem returns the lattice hash of the one item b.
func ltItem(b []byte) LtHash {
	out := sha3.SumSHAKE128(b, 2*ltLanes)
	var h LtHash
	for i := range h {
		h[i] = binary.LittleEndian.Uint16(out[2*i:])
	}
	return h
}

// AddItem adds the item b to h.
func (h *LtHash) AddItem(b []byte) {
	h.Add(ltItem(b))
}

// Add adds the items of o to h.
func (h *LtHash) Add(o LtHash) {
	for i := range h {
		h[i] += o[i]
	}
}

// Sub takes the items of o out of h.
func (h *LtHash) Sub(o LtHash) {
	for i := range h {
		h[i] -= o[i]
	}
}

// Sum returns the SHA-256 of the lanes of h, a short name of h for a report.
func (h LtHash) Sum() [sha256.Size]byte {
	var b [2 * ltLanes]byte
	for i, l := range h {
		binary.LittleEndian.PutUint16(b[2*i:], l)
	}
	return sha256.Sum256(b[:])
}
