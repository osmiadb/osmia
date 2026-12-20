// Package sketch holds the deterministic sketches of the approximate
// aggregate functions: HLL, the HyperLogLog of approx_count_distinct, and
// Percentile, the histogram of approx_percentile.
//
// A sketch of a set of values does not depend on the order in which it took
// them, nor on how they were split into parts whose sketches Merge
// combines: Merge is commutative and associative, and keeps the state that
// one sketch of all the values has, bit for bit. So the result and KeptBytes
// of a sketch are the same for each order of the rows, each batch, and each
// split of a CROSS TENANT query over the shards.
//
// HLL hashes a canonical encoding of each value, AppendCanonicalValue, with
// xxHash64 and the seed 0, so two values that = finds equal have the same
// hash, in every process. It has 2^14 registers. It keeps the registers that
// a value hit as sorted tokens of 4 bytes, the sparse form, while they are
// MaxSparseTokens or fewer, and an array of all the registers, the dense
// form, from then on. The form depends only on the set of the registers
// that the values hit.
//
// Percentile maps each value to a fixed bucket of its FLOAT64: the sign,
// the 11 bits of the exponent, and the 6 high bits of the mantissa. It
// counts the values of each bucket, and keeps the exact minimum and maximum.
// The buckets do not depend on the values, so counts merge exactly.
package sketch

import (
	"encoding/binary"
	"math"
	"math/bits"
	"slices"

	"github.com/cespare/xxhash/v2"

	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/jsonvalue"
)

const (
	// Precision is the number of the bits of the hash that choose a
	// register.
	Precision = 14
	// Registers is the number of the registers of an HLL.
	Registers = 1 << Precision
	// MaxSparseTokens is the most registers that an HLL keeps in the sparse
	// form. A sketch that hits one more register takes the dense form.
	MaxSparseTokens = 2048
	// rhoMax is the largest rank of a register: 1 plus the number of the
	// leading zeros of the 64 - Precision bits of the hash after the
	// register, all zero.
	rhoMax = 64 - Precision + 1
	// sketchBaseBytes is the size that the working memory counts for an
	// HLL besides its registers.
	sketchBaseBytes = 64
	// tokenBytes is the size of a token of the sparse form.
	tokenBytes = 4
	// DenseBytes is the size that the working memory counts for an HLL in
	// the dense form.
	DenseBytes = sketchBaseBytes + Registers
)

// HLL is a HyperLogLog sketch of a set of values. The zero HLL is empty.
type HLL struct {
	// tokens holds, in the sparse form, the token of each register that a
	// value hit, in the order of the registers: the register in the high
	// bits, and its rank in the 6 low bits.
	tokens []uint32
	// dense holds the rank of each register in the dense form, and is nil
	// in the sparse form.
	dense []uint8
}

// token returns the token of the register reg with the rank rho.
func token(reg uint32, rho uint8) uint32 { return reg<<6 | uint32(rho) }

// Add adds the value v, which is not NULL, to h. The encoding of v is
// garbage after the hash, so h keeps no buffer of it.
func (h *HLL) Add(v types.Value) {
	var small [64]byte
	h.AddHash(xxhash.Sum64(AppendCanonicalValue(small[:0], v)))
}

// AddHash adds the value whose hash is x to h.
func (h *HLL) AddHash(x uint64) {
	reg := uint32(x >> (64 - Precision))
	rho := uint8(bits.LeadingZeros64(x<<Precision|1<<(Precision-1))) + 1
	h.set(reg, rho)
}

// set raises the rank of the register reg to rho.
func (h *HLL) set(reg uint32, rho uint8) {
	if h.dense != nil {
		h.dense[reg] = max(h.dense[reg], rho)
		return
	}
	i, found := slices.BinarySearchFunc(h.tokens, reg, func(t, reg uint32) int {
		return int(t>>6) - int(reg)
	})
	if found {
		if uint8(h.tokens[i]&0x3f) < rho {
			h.tokens[i] = token(reg, rho)
		}
		return
	}
	if len(h.tokens) == MaxSparseTokens {
		h.toDense()
		h.dense[reg] = rho
		return
	}
	h.tokens = slices.Insert(h.tokens, i, token(reg, rho))
}

// toDense moves h to the dense form.
func (h *HLL) toDense() {
	h.dense = make([]uint8, Registers)
	for _, t := range h.tokens {
		h.dense[t>>6] = uint8(t & 0x3f)
	}
	h.tokens = nil
}

// Merge adds the values of o to h. h then is the sketch of the values of
// both: in the dense form when they hit more than MaxSparseTokens registers
// together.
func (h *HLL) Merge(o *HLL) {
	switch {
	case o.dense != nil:
		if h.dense == nil {
			h.toDense()
		}
		for reg, rho := range o.dense {
			h.dense[reg] = max(h.dense[reg], rho)
		}
	case h.dense != nil:
		for _, t := range o.tokens {
			h.dense[t>>6] = max(h.dense[t>>6], uint8(t&0x3f))
		}
	default:
		h.mergeSparse(o.tokens)
	}
}

// mergeSparse merges the tokens of a sketch in the sparse form into h, in
// the sparse form.
func (h *HLL) mergeSparse(tokens []uint32) {
	merged := make([]uint32, 0, len(h.tokens)+len(tokens))
	a, b := h.tokens, tokens
	for len(a) > 0 && len(b) > 0 {
		ra, rb := a[0]>>6, b[0]>>6
		switch {
		case ra < rb:
			merged, a = append(merged, a[0]), a[1:]
		case rb < ra:
			merged, b = append(merged, b[0]), b[1:]
		default:
			merged, a, b = append(merged, max(a[0], b[0])), a[1:], b[1:]
		}
	}
	merged = append(append(merged, a...), b...)
	h.tokens = merged
	if len(merged) > MaxSparseTokens {
		h.toDense()
	}
}

// KeptBytes returns the size that the working memory counts for h: 64 bytes
// and 4 bytes for each token in the sparse form, and DenseBytes in the
// dense form.
func (h *HLL) KeptBytes() int {
	if h.dense != nil {
		return DenseBytes
	}
	return sketchBaseBytes + tokenBytes*len(h.tokens)
}

// Sparse reports whether h is in the sparse form.
func (h *HLL) Sparse() bool { return h.dense == nil }

// Estimate returns the estimate of the number of the distinct values that h
// took: 0 for none. It uses the counts of the registers of each rank, which
// do not depend on the form of h, and adds their terms in a fixed order, so
// the estimate is the same bit for bit for each order and split of the
// values. Below 2.5 times the number of the registers, while a register is
// still zero, it is the estimate of linear counting. An estimate over
// math.MaxInt64 is math.MaxInt64.
func (h *HLL) Estimate() int64 {
	var counts [rhoMax + 1]int
	if h.dense != nil {
		for _, rho := range h.dense {
			counts[rho]++
		}
	} else {
		counts[0] = Registers - len(h.tokens)
		for _, t := range h.tokens {
			counts[t&0x3f]++
		}
	}
	if counts[0] == Registers {
		return 0
	}
	var sum float64
	for rho := rhoMax; rho >= 0; rho-- {
		sum += float64(counts[rho]) * math.Ldexp(1, -rho)
	}
	const m = float64(Registers)
	alpha := 0.7213 / (1 + 1.079/m)
	e := alpha * m * m / sum
	if e <= 2.5*m && counts[0] > 0 {
		e = m * math.Log(m/float64(counts[0]))
	}
	// float64(math.MaxInt64) is 2^63, which int64 does not hold.
	if e = math.Round(e); e >= math.Ldexp(1, 63) {
		return math.MaxInt64
	}
	return int64(e)
}

// AppendCanonicalValue appends to dst the canonical encoding of v, and
// returns the extended slice. Two values that = finds equal have one
// encoding, and two values that it finds different have different
// encodings: a FLOAT64 0.0 and -0.0, a DECIMAL with any number of zeros at
// the end of its fraction, and two JSON documents with equal content. The
// value of a nominal type is the value of its base type. A Map has its
// entries in the order of their keys, and a JSON object its members in the
// order of their keys. NULL, as the field of a Struct, has an encoding of
// its own.
func AppendCanonicalValue(dst []byte, v types.Value) []byte {
	dst = append(dst, byte(v.Kind()))
	switch v.Kind() {
	case 0:
		return dst
	case types.Bool:
		if v.AsBool() {
			return append(dst, 1)
		}
		return append(dst, 0)
	case types.Int64:
		return binary.BigEndian.AppendUint64(dst, uint64(v.AsInt64()))
	case types.Uint64:
		return binary.BigEndian.AppendUint64(dst, v.AsUint64())
	case types.Float64:
		f := v.AsFloat64()
		if f == 0 {
			f = 0
		}
		return binary.BigEndian.AppendUint64(dst, math.Float64bits(f))
	case types.Decimal:
		d := v.AsDecimal()
		hi, lo, _ := d.Unscaled(d.Scale())
		dst = append(dst, byte(d.Scale()))
		dst = binary.BigEndian.AppendUint64(dst, uint64(hi))
		return binary.BigEndian.AppendUint64(dst, lo)
	case types.String:
		return appendText(dst, v.AsString())
	case types.Bytes:
		return appendText(dst, v.AsBytes())
	case types.UUID:
		u := v.AsUUID()
		return append(dst, u[:]...)
	case types.Timestamp:
		return binary.BigEndian.AppendUint64(dst, uint64(v.AsTimestamp().Micros()))
	case types.Date:
		return binary.BigEndian.AppendUint64(dst, uint64(int64(v.AsDate().Days())))
	case types.Interval:
		return binary.BigEndian.AppendUint64(dst, uint64(v.AsInterval().Micros()))
	case types.JSON:
		return jsonvalue.AppendCanonical(dst, v.AsJSON())
	case types.Array:
		elems := v.Elems()
		dst = binary.AppendUvarint(dst, uint64(len(elems)))
		for _, e := range elems {
			dst = AppendCanonicalValue(dst, e)
		}
		return dst
	case types.Struct:
		fields := v.Fields()
		dst = binary.AppendUvarint(dst, uint64(len(fields)))
		for _, f := range fields {
			dst = AppendCanonicalValue(dst, f)
		}
		return dst
	case types.Map:
		n := v.Entries()
		dst = binary.AppendUvarint(dst, uint64(n))
		for i := range n {
			key, value := v.Entry(i)
			dst = AppendCanonicalValue(dst, key)
			dst = AppendCanonicalValue(dst, value)
		}
		return dst
	case types.Nominal:
	}
	// Precondition: types.Value never holds types.Nominal (nominal values
	// carry their base scalar kind) or an invalid Kind.
	panic("sketch: a value of the kind " + v.Kind().String())
}

// appendText appends the length of s, and then s.
func appendText(dst []byte, s string) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(s)))
	return append(dst, s...)
}
