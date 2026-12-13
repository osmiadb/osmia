package sim

import (
	"crypto/sha256"
	"encoding/binary"
	"math/bits"
	"math/rand/v2"
)

// Stream returns the random stream of label for seed: a PCG generator whose
// seed is seed and whose stream number is StreamID(label).
func Stream(seed uint64, label string) *rand.Rand {
	return rand.New(rand.NewPCG(seed, StreamID(label)))
}

// StreamID returns the stream number of label: the first 64 bits of the
// SHA-256 of "osmia-sim:" and label, as a big-endian number, with bit 63
// set. Tests that pick a stream number by hand pick a small one, below
// 1<<53, so they never share a stream with the simulation.
func StreamID(label string) uint64 {
	h := sha256.Sum256([]byte("osmia-sim:" + label))
	return binary.BigEndian.Uint64(h[:8]) | 1<<63
}

// mulDiv returns a*b/c, rounded down, computed on 128 bits. The quotient
// must fit in 64 bits.
func mulDiv(a, b, c uint64) uint64 {
	hi, lo := bits.Mul64(a, b)
	q, _ := bits.Div64(hi, lo, c)
	return q
}

// ppm is one million, the parts of a rate in parts per million.
const ppm = 1_000_000

// hit draws one number from r, and reports whether it falls below rate parts
// per million. It draws one number also when rate is 0.
func hit(r *rand.Rand, rate uint32) bool {
	return r.Uint32N(ppm) < rate
}
