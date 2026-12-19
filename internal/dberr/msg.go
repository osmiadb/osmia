package dberr

import (
	"fmt"
	"log/slog"
	"time"
)

// ConstMsg is the format of a Msg. A constant or an explicit conversion makes
// one.
type ConstMsg string

// Msg is a text that an error or a log line may hold. The zero value is the
// empty text.
type Msg struct {
	s string
}

// Const returns text as a Msg without interpreting format verbs.
func Const(text ConstMsg) Msg { return Msg{s: string(text)} }

// Sprintf returns the text of format with args, as fmt.Sprintf formats it.
func Sprintf(format ConstMsg, args ...any) Msg {
	return Msg{s: fmt.Sprintf(string(format), args...)}
}

// String returns the text.
func (m Msg) String() string { return m.s }

// LogValue returns the text as a string value.
func (m Msg) LogValue() slog.Value { return slog.StringValue(m.s) }

// DurationMsg formats d using Go's duration syntax as a Msg.
func DurationMsg(d time.Duration) Msg {
	if d == 0 {
		return Sprintf("0s")
	}
	neg := d < 0
	var u uint64
	if neg {
		u = uint64(-d)
	} else {
		u = uint64(d)
	}
	sign := Sprintf("")
	if neg {
		sign = Sprintf("-")
	}
	if u < uint64(time.Second) {
		switch {
		case u < uint64(time.Microsecond):
			return Sprintf("%s%dns", sign, u)
		case u < uint64(time.Millisecond):
			return Sprintf("%s%sµs", sign, fracMsg(u, uint64(time.Microsecond), 3))
		default:
			return Sprintf("%s%sms", sign, fracMsg(u, uint64(time.Millisecond), 6))
		}
	}
	sec := u / uint64(time.Second)
	ns := u % uint64(time.Second)
	if sec < 60 {
		return Sprintf("%s%ss", sign, fracMsg(u, uint64(time.Second), 9))
	}
	m := sec / 60
	sec %= 60
	if m < 60 {
		return Sprintf("%s%dm%ss", sign, m, fracMsg(sec*uint64(time.Second)+ns, uint64(time.Second), 9))
	}
	h := m / 60
	m %= 60
	return Sprintf("%s%dh%dm%ss", sign, h, m, fracMsg(sec*uint64(time.Second)+ns, uint64(time.Second), 9))
}

func fracMsg(u, unit uint64, prec int) Msg {
	whole := u / unit
	rem := u % unit
	if rem == 0 {
		return Sprintf("%d", whole)
	}
	for prec > 0 && rem%10 == 0 {
		rem /= 10
		prec--
	}
	return Sprintf("%d.%0*d", whole, prec, rem)
}

// RFC3339NanoMsg formats t in UTC using RFC3339Nano layout as a Msg.
func RFC3339NanoMsg(t time.Time) Msg {
	t = t.UTC()
	y, mo, d := t.Date()
	h, mi, s := t.Clock()
	ns := t.Nanosecond()
	if ns == 0 {
		return Sprintf("%04d-%02d-%02dT%02d:%02d:%02dZ", y, int(mo), d, h, mi, s)
	}
	digits := 9
	for ns%10 == 0 {
		ns /= 10
		digits--
	}
	return Sprintf("%04d-%02d-%02dT%02d:%02d:%02d.%0*dZ", y, int(mo), d, h, mi, s, digits, ns)
}
