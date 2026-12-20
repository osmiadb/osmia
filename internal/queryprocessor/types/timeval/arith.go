package timeval

// The arithmetic of the instants, the days, and the lengths of time. Each
// operation is exact, and reports a result outside the range of its type.

// Add returns the instant i after t, or before t when i is negative. ok is
// false when the instant is outside the range of TIMESTAMP.
func (t Timestamp) Add(i Interval) (u Timestamp, ok bool) {
	// Both counts are within ±2^59, so their sum does not overflow.
	return TimestampFromMicros(t.micros + i.micros)
}

// Sub returns the length of time from u to t: negative when t is before u.
// The difference of any two instants of TIMESTAMP is in the range of
// INTERVAL.
func (t Timestamp) Sub(u Timestamp) Interval { return Interval{micros: t.micros - u.micros} }

// AddDays returns the date days after d, or before d when days is negative.
// ok is false when the date is outside the range of DATE.
func (d Date) AddDays(days int64) (e Date, ok bool) {
	if days < minDays-maxDays || days > maxDays-minDays {
		return Date{}, false
	}
	return DateFromDays(int64(d.days) + days)
}

// Sub returns the number of days from e to d: negative when d is before e.
func (d Date) Sub(e Date) int64 { return int64(d.days) - int64(e.days) }

// Days returns the length i as a number of days of 24 hours, and whether i
// is a whole number of days.
func (i Interval) Days() (days int64, whole bool) {
	return i.micros / microsPerDay, i.micros%microsPerDay == 0
}

// Neg returns -i. The range of INTERVAL holds it.
func (i Interval) Neg() Interval { return Interval{micros: -i.micros} }

// Add returns i + j. ok is false when the sum is outside the range of
// INTERVAL.
func (i Interval) Add(j Interval) (sum Interval, ok bool) {
	// Both counts are within ±2^59, so their sum does not overflow.
	return IntervalFromMicros(i.micros + j.micros)
}

// Mul returns i times n. ok is false when the product is outside the range
// of INTERVAL.
func (i Interval) Mul(n int64) (product Interval, ok bool) {
	// A product with |n| above the range is outside it too, unless i is 0.
	// The check also keeps n from the smallest int64, whose product with -1
	// overflows without a sign that the division below sees.
	if i.micros != 0 && (n > MaxIntervalMicros || n < -MaxIntervalMicros) {
		return Interval{}, false
	}
	// A product of two counts of at most 2^59 can overflow 64 bits, so
	// check it by division.
	p := i.micros * n
	if i.micros != 0 && p/i.micros != n {
		return Interval{}, false
	}
	return IntervalFromMicros(p)
}

// Div returns i divided by n, cut to whole microseconds toward 0. The
// quotient is in the range of INTERVAL. Div panics when n is 0.
func (i Interval) Div(n int64) Interval {
	if n == 0 {
		// Precondition: callers reject division by zero before calling Div.
		panic("timeval: an INTERVAL divided by 0")
	}
	return Interval{micros: i.micros / n}
}
