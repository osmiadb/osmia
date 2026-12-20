package decimal

import "fmt"

// Sum is the exact sum of Decimal values. A sum of many values can have more
// digits than a Decimal holds before its last value, and fewer after it, so
// Sum keeps every digit, and only its result must fit in a Decimal. The zero
// Sum is 0.
//
// Sum holds the absolute value of the sum times 10^scale in 256 bits, at the
// largest scale of the values that it took. A value of DECIMAL(p, s) is
// less than 10^p times 10^-s, so the sum of n such values at the scale s or
// less is less than n times 10^38, and 256 bits hold it for more values than
// a statement can read.
type Sum struct {
	mag   uint256
	neg   bool
	scale uint8
	// over is true when the sum did not fit in 256 bits: Total and Mean
	// then report that no Decimal holds the result.
	over bool
}

// Add adds d to s.
func (s *Sum) Add(d Decimal) { s.add(wide(d.coef), d.neg, d.scale) }

// Merge adds the sum o of other values to s: s then is the sum of the
// values of both, whatever the order in which they came.
func (s *Sum) Merge(o Sum) {
	if o.over {
		s.over = true
		return
	}
	s.add(o.mag, o.neg, o.scale)
}

// add adds (-1)^neg * mag / 10^scale to s.
func (s *Sum) add(mag uint256, neg bool, scale uint8) {
	if s.over {
		return
	}
	if scale > s.scale {
		m, overflow := s.mag.mulPow10(int(scale - s.scale))
		if overflow {
			s.over = true
			return
		}
		s.mag, s.scale = m, scale
	}
	c, overflow := mag.mulPow10(int(s.scale - scale))
	if overflow {
		s.over = true
		return
	}
	switch {
	case c.isZero():
	case s.mag.isZero():
		s.mag, s.neg = c, neg
	case s.neg == neg:
		var carry bool
		s.mag, carry = s.mag.add(c)
		s.over = carry
	case s.mag.cmp(c) >= 0:
		s.mag = s.mag.sub(c)
	default:
		s.mag, s.neg = c.sub(s.mag), neg
	}
}

// Total returns the sum, and whether a Decimal holds it: whether it has
// MaxDigits digits or less.
func (s Sum) Total() (sum Decimal, ok bool) {
	if s.over {
		return Decimal{}, false
	}
	return fromWide(s.mag, s.neg, int(s.scale))
}

// Mean returns the sum divided by n as a value of DECIMAL(MaxDigits,
// scale): the quotient rounded to scale digits after the point. When the
// quotient is exactly halfway between two such numbers, Mean returns the one
// farther from 0, as Div does. ok is false when DECIMAL(MaxDigits, scale)
// does not hold the rounded quotient.
//
// Mean panics when n is 0, or scale is not from 0 to MaxDigits.
func (s Sum) Mean(n uint64, scale int) (mean Decimal, ok bool) {
	if n == 0 {
		// Precondition: callers call Mean only after adding at least one value.
		panic("decimal: Mean of no values")
	}
	if scale < 0 || scale > MaxDigits {
		// Precondition: callers pass a validated DECIMAL scale in [0, MaxDigits].
		panic(fmt.Sprintf("decimal: Mean to the scale %d; the scale is from 0 to %d", scale, MaxDigits))
	}
	if s.over {
		return Decimal{}, false
	}
	// The sum / n * 10^scale is the integer quotient of the sum at its
	// scale and n, with the power of 10 on the side that keeps both
	// integers.
	num, den := s.mag, uint256{n}
	if k := scale - int(s.scale); k >= 0 {
		var overflow bool
		if num, overflow = num.mulPow10(k); overflow {
			// num is 2^256 or more, and den less than 2^64, so the
			// quotient is more than 10^38.
			return Decimal{}, false
		}
	} else {
		// -k is MaxDigits or less, so den stays less than 2^64 times
		// 10^38.
		den, _ = den.mulPow10(-k)
	}
	q, r := divmod(num, den)
	if r.cmp(den.sub(r)) >= 0 {
		// The rest is half of den or more, and not 0, so den is 2 or more,
		// q is less than 2^255, and q+1 fits in 256 bits.
		q, _ = q.add(uint256{1})
	}
	c, fits := q.narrow()
	if !fits || c.cmp(pow10[MaxDigits]) >= 0 {
		return Decimal{}, false
	}
	return normal(c, s.neg, scale), true
}
