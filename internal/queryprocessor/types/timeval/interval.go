package timeval

import (
	"fmt"
	"math/bits"
	"strconv"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// Interval is an INTERVAL: a length of time in microseconds, which can be
// negative, from -MaxIntervalMicros to MaxIntervalMicros. A day is always
// 24 hours. Two Intervals are equal with == when they have the same length.
type Interval struct {
	micros int64
}

// MaxIntervalMicros is the length of the longest INTERVAL, 315,576,000,000
// seconds, in microseconds. It is the range of google.protobuf.Duration, so
// that every INTERVAL has a Duration, also in the JSON of Protobuf. The
// shortest INTERVAL is -MaxIntervalMicros.
const MaxIntervalMicros = 315_576_000_000 * microsPerSecond

// intervalRange names the range of INTERVAL in the messages.
const intervalRange = "the range of INTERVAL, -315576000000 to 315576000000 seconds"

// IntervalFromMicros returns the interval of micros microseconds. ok is
// false when micros is outside the range of INTERVAL.
func IntervalFromMicros(micros int64) (i Interval, ok bool) {
	if micros < -MaxIntervalMicros || micros > MaxIntervalMicros {
		return Interval{}, false
	}
	return Interval{micros: micros}, true
}

// Micros returns the length in microseconds.
func (i Interval) Micros() int64 { return i.micros }

// The units of the text of an INTERVAL, in microseconds.
const (
	microsPerMinute = 60 * microsPerSecond
	microsPerHour   = 60 * microsPerMinute
)

// AppendFormat appends the canonical unit text of the interval: "0s" for 0,
// and otherwise an optional leading '-' followed by the greedy decomposition
// of its magnitude across d, h, m, s, ms, and us with no spaces.
func (i Interval) AppendFormat(b []byte) []byte {
	if i.micros == 0 {
		return append(b, "0s"...)
	}
	m := uint64(i.micros)
	if i.micros < 0 {
		b = append(b, '-')
		m = uint64(-i.micros)
	}
	for _, u := range unitIntervalUnits {
		if q := m / u.micros; q != 0 {
			b = strconv.AppendUint(b, q, 10)
			b = append(b, u.name...)
			m %= u.micros
		}
	}
	return b
}

// unitIntervalUnits lists the units of the unit-interval form in strictly
// descending order, with each unit's length in microseconds.
var unitIntervalUnits = [...]struct {
	name   string
	micros uint64
}{
	{"d", microsPerDay},
	{"h", microsPerHour},
	{"m", microsPerMinute},
	{"s", microsPerSecond},
	{"ms", 1000},
	{"us", 1},
}

func unitIntervalIndex(name string) int {
	for i, u := range unitIntervalUnits {
		if u.name == name {
			return i
		}
	}
	return -1
}

func isASCIILetter(c byte) bool {
	return 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z'
}

// ScanUnitInterval scans a unit-interval literal starting at the beginning of
// s (without a leading '-'). It matches one or more <digits>[.<digits>]<unit>
// segments with units strictly descending in {d, h, m, s, ms, us} and '.' at
// most on the final segment. It returns the byte length of the matched prefix
// and true, or (0, false) when s does not start with a valid unit interval.
// Range and sub-microsecond checks are performed by ParseUnitInterval.
func ScanUnitInterval(s string) (end int, ok bool) {
	i := 0
	prev := -1
	for {
		intStart := i
		for i < len(s) && isDigit(s[i]) {
			i++
		}
		if i == intStart {
			return 0, false
		}
		hasDot := false
		if i < len(s) && s[i] == '.' {
			hasDot = true
			i++
			fracStart := i
			for i < len(s) && isDigit(s[i]) {
				i++
			}
			if i == fracStart {
				return 0, false
			}
		}
		unitStart := i
		for i < len(s) && isASCIILetter(s[i]) {
			i++
		}
		idx := unitIntervalIndex(s[unitStart:i])
		if idx < 0 || idx <= prev {
			return 0, false
		}
		prev = idx
		if hasDot || i >= len(s) || !isDigit(s[i]) {
			return i, true
		}
	}
}

// ParseUnitInterval parses a unit-interval text: an optional single leading
// '-' followed by one or more <digits>[.<digits>]<unit> segments with units
// strictly descending in {d, h, m, s, ms, us}, '.' at most on the final
// segment, and no spaces. It fails with INVALID_VALUE when s does not match
// the form or has a fraction of a microsecond, and with VALUE_OUT_OF_RANGE
// when the total is outside the range of INTERVAL.
func ParseUnitInterval(s string) (Interval, error) {
	iv, matched, err := scanAndParseUnitInterval(s)
	if !matched {
		return Interval{}, dberr.New(reasons.InvalidValue, "the INTERVAL text does not match the unit form such as 1h30m, 500ms, or 0s")
	}
	return iv, err
}

func scanAndParseUnitInterval(s string) (iv Interval, matched bool, err error) {
	if s == "" {
		return Interval{}, false, nil
	}
	negative := s[0] == '-'
	body := s
	offset := 0
	if negative {
		body = s[1:]
		offset = 1
	}
	end, ok := ScanUnitInterval(body)
	if !ok || end != len(body) {
		return Interval{}, false, nil
	}
	var total uint64
	overflow := false
	for i := 0; i < len(body); {
		segStart := i
		intStart := i
		for i < len(body) && isDigit(body[i]) {
			i++
		}
		intDigits := body[intStart:i]
		var fracDigits string
		if i < len(body) && body[i] == '.' {
			i++
			fracStart := i
			for i < len(body) && isDigit(body[i]) {
				i++
			}
			fracDigits = body[fracStart:i]
		}
		unitStart := i
		for i < len(body) && isASCIILetter(body[i]) {
			i++
		}
		idx := unitIntervalIndex(body[unitStart:i])
		m, exact, fits := termMicros(intDigits, fracDigits, unitIntervalUnits[idx].micros)
		if !exact {
			return Interval{}, true, subMicroFault(offset + segStart)
		}
		if !fits {
			overflow = true
			continue
		}
		var carry uint64
		total, carry = bits.Add64(total, m, 0)
		if carry != 0 || total > MaxIntervalMicros {
			overflow = true
		}
	}
	if overflow {
		return Interval{}, true, dberr.New(reasons.ValueOutOfRange, "the INTERVAL text is outside "+intervalRange)
	}
	if negative {
		return Interval{micros: -int64(total)}, true, nil
	}
	return Interval{micros: int64(total)}, true, nil
}

// Format returns the text of the interval, as AppendFormat writes it.
func (i Interval) Format() string { return string(i.AppendFormat(nil)) }

// ParseInterval reads a unit-interval text, as ParseUnitInterval does.
func ParseInterval(s string) (Interval, error) {
	return ParseUnitInterval(s)
}

// termMicros returns the magnitude in microseconds of the number with the
// integer digits intDigits and the fraction digits fracDigits, of the unit
// of unit microseconds. exact is false when the magnitude has a fraction of
// a microsecond. fits is false when it is more than 1<<63.
func termMicros(intDigits, fracDigits string, unit uint64) (m uint64, exact, fits bool) {
	for len(intDigits) > 1 && intDigits[0] == '0' {
		intDigits = intDigits[1:]
	}
	for len(fracDigits) > 0 && fracDigits[len(fracDigits)-1] == '0' {
		fracDigits = fracDigits[:len(fracDigits)-1]
	}
	// A unit is 2^a 5^b times a factor prime to 10, with a and b at most
	// 13. A fraction of more than 13 digits whose last digit is not 0
	// leaves a part of a microsecond.
	if len(fracDigits) > 13 {
		return 0, false, true
	}
	var frac uint64
	if len(fracDigits) > 0 {
		f, _ := strconv.ParseUint(fracDigits, 10, 64)
		h, l := bits.Mul64(f, unit)
		q, r := bits.Div64(h, l, pow10(len(fracDigits)))
		if r != 0 {
			return 0, false, true
		}
		frac = q
	}
	// 20 digits exceed 1<<63, and every unit is 1 microsecond or more.
	if len(intDigits) > 19 {
		return 0, true, false
	}
	n, _ := strconv.ParseUint(intDigits, 10, 64)
	h, l := bits.Mul64(n, unit)
	sum, carry := bits.Add64(l, frac, 0)
	if h != 0 || carry != 0 || sum > 1<<63 {
		return 0, true, false
	}
	return sum, true, true
}

func pow10(n int) uint64 {
	p := uint64(1)
	for range n {
		p *= 10
	}
	return p
}

// intervalFault returns the INVALID_VALUE error for a unit-interval term that
// has a fraction of a microsecond.
func subMicroFault(at int) error {
	return dberr.New(reasons.InvalidValue, fmt.Sprintf("the term of the INTERVAL text at the position %d has a fraction of a microsecond", at))
}
