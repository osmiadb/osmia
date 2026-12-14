package sketch

import (
	"math"
	"slices"
)

const (
	// MaxBucket is the largest magnitude of the ID of a bucket of a
	// Percentile.
	MaxBucket = 131071
	// percentileBaseBytes is the size that the working memory counts for a
	// Percentile besides its buckets.
	percentileBaseBytes = 96
	// bucketBytes is the size that the working memory counts for each bucket
	// of a Percentile that holds a value.
	bucketBytes = 12
)

// bucket is a bucket of a Percentile that holds values: its ID, and the
// number of its values.
type bucket struct {
	id    int32
	count uint64
}

// Percentile is a histogram of FLOAT64 values in fixed buckets, with their
// exact minimum and maximum. The zero Percentile is empty.
type Percentile struct {
	// buckets holds the buckets that hold values, in the order of their IDs.
	buckets  []bucket
	total    uint64
	min, max float64
}

// BucketOf returns the ID of the bucket of the finite value f: 0 for 0.0
// and -0.0, and for another value, with the sign of f, 1 plus the 11 bits of
// the exponent of f and the 6 high bits of its mantissa. The order of the
// IDs is the order of the values.
func BucketOf(f float64) int32 {
	if f == 0 {
		return 0
	}
	b := math.Float64bits(f)
	raw := int32((b>>52)&0x7ff)<<6 | int32((b>>46)&0x3f)
	if f < 0 {
		return -(1 + raw)
	}
	return 1 + raw
}

// Add adds the value f to p. It returns false, and adds nothing, when f is
// NaN or an infinity, which have no bucket.
func (p *Percentile) Add(f float64) bool {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return false
	}
	if f == 0 {
		f = 0
	}
	p.addCount(BucketOf(f), 1)
	p.addRange(f, f)
	p.total++
	return true
}

// addCount adds n values to the bucket id.
func (p *Percentile) addCount(id int32, n uint64) {
	i, found := slices.BinarySearchFunc(p.buckets, id, func(b bucket, id int32) int {
		return int(b.id) - int(id)
	})
	if found {
		p.buckets[i].count += n
		return
	}
	p.buckets = slices.Insert(p.buckets, i, bucket{id: id, count: n})
}

// addRange widens the minimum and the maximum of p to lo and hi.
func (p *Percentile) addRange(lo, hi float64) {
	if p.total == 0 {
		p.min, p.max = lo, hi
		return
	}
	p.min, p.max = min(p.min, lo), max(p.max, hi)
}

// Merge adds the values of o to p. The counts are integers, so p then has
// the counts of all the values exactly.
func (p *Percentile) Merge(o *Percentile) {
	if o.total == 0 {
		return
	}
	merged := make([]bucket, 0, len(p.buckets)+len(o.buckets))
	a, b := p.buckets, o.buckets
	for len(a) > 0 && len(b) > 0 {
		switch {
		case a[0].id < b[0].id:
			merged, a = append(merged, a[0]), a[1:]
		case b[0].id < a[0].id:
			merged, b = append(merged, b[0]), b[1:]
		default:
			merged = append(merged, bucket{id: a[0].id, count: a[0].count + b[0].count})
			a, b = a[1:], b[1:]
		}
	}
	p.buckets = append(append(merged, a...), b...)
	p.addRange(o.min, o.max)
	p.total += o.total
}

// Total returns the number of the values of p.
func (p *Percentile) Total() uint64 { return p.total }

// KeptBytes returns the size that the working memory counts for p: 0 when
// it took no value, and otherwise 96 bytes and 12 bytes for each bucket
// that holds a value.
func (p *Percentile) KeptBytes() int {
	if p.total == 0 {
		return 0
	}
	return percentileBaseBytes + bucketBytes*len(p.buckets)
}

// Quantile returns the quantile q, from 0 to 1, of the values of p, which
// took a value: the exact minimum for q = 0 or when all the values are
// equal, and the exact maximum for q = 1. Otherwise it finds the bucket of
// the value at the rank q * (n - 1), counted from 0 in the order of the n
// values, and returns the geometric midpoint of the bucket, within the
// minimum and the maximum.
func (p *Percentile) Quantile(q float64) float64 {
	switch {
	case q <= 0 || p.min == p.max:
		return p.min
	case q >= 1:
		return p.max
	}
	rank := uint64(q * float64(p.total-1))
	var seen uint64
	for _, b := range p.buckets {
		seen += b.count
		if seen > rank {
			return min(max(midpoint(b.id), p.min), p.max)
		}
	}
	return p.max
}

// midpoint returns the geometric midpoint of the bucket id: of the values
// from the least value of the bucket up to the least value of the next one,
// with the sign of the bucket. It multiplies the least value by the square
// root of the ratio of the two, so it does not overflow at the largest
// bucket.
func midpoint(id int32) float64 {
	if id == 0 {
		return 0
	}
	raw := id - 1
	if id < 0 {
		raw = -id - 1
	}
	exp, mant := uint64(raw>>6), uint64(raw&0x3f)
	lo := math.Float64frombits(exp<<52 | mant<<46)
	var mid float64
	switch {
	case exp >= 1:
		mid = lo * math.Sqrt(float64(65+mant)/float64(64+mant))
	case mant >= 1:
		mid = lo * math.Sqrt(float64(mant+1)/float64(mant))
	default:
		// The subnormal values below 2^-1028, from the least, 2^-1074.
		mid = math.Ldexp(1, -1051)
	}
	if id < 0 {
		return -mid
	}
	return mid
}
