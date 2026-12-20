package decimal

import "fmt"

// The arithmetic computes the exact result in 256 bits, and then makes a
// Decimal of it, or reports that no Decimal holds it. So no operation
// allocates, and a result never loses a digit without a rule that rounds it.

// Sign returns -1 when d is less than 0, 0 when d is 0, and +1 when d is
// greater than 0.
func (d Decimal) Sign() int {
	switch {
	case d.neg:
		return -1
	case d.coef.isZero():
		return 0
	}
	return 1
}

// Neg returns -d.
func (d Decimal) Neg() Decimal {
	if !d.coef.isZero() {
		d.neg = !d.neg
	}
	return d
}

// Abs returns the absolute value of d.
func (d Decimal) Abs() Decimal {
	d.neg = false
	return d
}

// Add returns d + e. ok is false when the sum has more than MaxDigits
// digits.
func (d Decimal) Add(e Decimal) (sum Decimal, ok bool) { return add(d, e) }

// Sub returns d - e. ok is false when the difference has more than
// MaxDigits digits.
func (d Decimal) Sub(e Decimal) (diff Decimal, ok bool) { return add(d, e.Neg()) }

// add returns d + e.
func add(d, e Decimal) (Decimal, bool) {
	scale := max(d.scale, e.scale)
	// Each coefficient is less than 10^38, and each power of 10 is 10^38 or
	// less, so the products and their sum fit in 256 bits.
	a, _ := wide(d.coef).mulPow10(int(scale - d.scale))
	b, _ := wide(e.coef).mulPow10(int(scale - e.scale))
	switch {
	case d.neg == e.neg:
		s, _ := a.add(b)
		return fromWide(s, d.neg, int(scale))
	case a.cmp(b) >= 0:
		return fromWide(a.sub(b), d.neg, int(scale))
	}
	return fromWide(b.sub(a), e.neg, int(scale))
}

// Mul returns the exact product d * e. ok is false when the product has more
// than MaxDigits digits.
func (d Decimal) Mul(e Decimal) (product Decimal, ok bool) {
	return fromWide(mul128(d.coef, e.coef), d.neg != e.neg, int(d.scale)+int(e.scale))
}

// Div returns d / e as a value of DECIMAL(MaxDigits, scale): the quotient
// rounded to scale digits after the point. When the quotient is exactly
// halfway between two such numbers, Div returns the one farther from 0, as
// Round does. ok is false when DECIMAL(MaxDigits, scale) does not hold the
// rounded quotient: when it has more than MaxDigits - scale digits before
// the point.
//
// Div panics when e is 0, or scale is not from 0 to MaxDigits.
func (d Decimal) Div(e Decimal, scale int) (quotient Decimal, ok bool) {
	if e.coef.isZero() {
		// Precondition: callers reject division by zero before calling Div.
		panic("decimal: Div by 0")
	}
	if scale < 0 || scale > MaxDigits {
		// Precondition: callers pass a validated DECIMAL scale in [0, MaxDigits].
		panic(fmt.Sprintf("decimal: Div to the scale %d; the scale is from 0 to %d", scale, MaxDigits))
	}
	// d / e * 10^scale is the integer quotient of the coefficients, with
	// the power of 10 on the side that keeps both integers.
	n, m := wide(d.coef), wide(e.coef)
	if k := int(e.scale) + scale - int(d.scale); k >= 0 {
		var overflow bool
		if n, overflow = n.mulPow10(k); overflow {
			// n is 2^256 or more, and m is less than 10^38, so the
			// quotient is more than 10^38.
			return Decimal{}, false
		}
	} else {
		// -k is MaxDigits or less, so m stays less than 10^76.
		m, _ = m.mulPow10(-k)
	}
	q, r := divmod(n, m)
	if r.cmp(m.sub(r)) >= 0 {
		// The rest is half of m or more, and not 0, so m is 2 or more, q
		// is less than 2^255, and q+1 fits in 256 bits.
		q, _ = q.add(uint256{1})
	}
	c, fits := q.narrow()
	if !fits || c.cmp(pow10[MaxDigits]) >= 0 {
		return Decimal{}, false
	}
	return normal(c, d.neg != e.neg, scale), true
}

// RoundHalfEven returns d rounded to scale digits after the point. When d
// is exactly halfway between two such numbers, RoundHalfEven returns the
// one whose last digit is even: 2.5 becomes 2, 3.5 becomes 4, and -2.5
// becomes -2. RoundHalfEven returns d when its scale is scale or less. It
// panics when scale is less than 0.
func (d Decimal) RoundHalfEven(scale int) Decimal {
	if scale < 0 {
		// Precondition: callers pass a non-negative rounding scale.
		panic(fmt.Sprintf("decimal: RoundHalfEven to the scale %d, less than 0", scale))
	}
	if scale >= int(d.scale) {
		return d
	}
	n := int(d.scale) - scale
	q, r := divPow10(d.coef, n)
	half, _ := pow10[n-1].mul64(5)
	if c := r.cmp(half); c > 0 || c == 0 && q.lo%2 == 1 {
		// q is less than 10^37, so q+1 has at most 38 digits.
		q = q.add64(1)
	}
	return normal(q, d.neg, scale)
}

// fromWide returns the Decimal of the number (-1)^neg * c / 10^scale, and
// whether a Decimal holds it: whether the number has MaxDigits digits or
// less. scale is 0 or more.
func fromWide(c uint256, neg bool, scale int) (Decimal, bool) {
	limit := wide(pow10[MaxDigits])
	// Drop the zeros at the end while the number has too many digits after
	// the point, or its coefficient too many digits. A digit that is not 0
	// there is a digit of the number.
	for scale > 0 && (scale > MaxDigits || c.cmp(limit) >= 0) {
		q, r := c.divmod64(10)
		if r != 0 {
			return Decimal{}, false
		}
		c, scale = q, scale-1
	}
	if c.cmp(limit) >= 0 {
		return Decimal{}, false
	}
	n, _ := c.narrow()
	return normal(n, neg, scale), true
}
