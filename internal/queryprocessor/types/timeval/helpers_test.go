package timeval

import (
	"errors"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
)

// reason returns the reason of the error, such as "INVALID_VALUE", or ""
// when err is nil, or "not a dberr" when err is another error.
func reason(err error) string {
	if err == nil {
		return ""
	}
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		return "not a dberr"
	}
	return e.Reason().Reason()
}

// zone returns the zone of the name, or the zero Zone for "".
func zone(t testing.TB, name string) Zone {
	t.Helper()
	if name == "" {
		return Zone{}
	}
	z, err := LoadZone(name)
	if err != nil {
		t.Fatalf("LoadZone(%q): %v", name, err)
	}
	return z
}

// micros returns the instant of the RFC 3339 text in microseconds, as Go
// reads it.
func micros(t testing.TB, s string) int64 {
	t.Helper()
	u, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		t.Fatal(err)
	}
	return u.UnixMicro()
}

// timestamp returns the Timestamp of the RFC 3339 text, as Go reads it.
func timestamp(t testing.TB, s string) Timestamp {
	t.Helper()
	ts, ok := TimestampFromMicros(micros(t, s))
	if !ok {
		t.Fatalf("%s is outside the range of TIMESTAMP", s)
	}
	return ts
}

// isReason reports whether a wanted result of a test is the reason of an
// error.
func isReason(s string) bool { return s == "INVALID_VALUE" || s == "VALUE_OUT_OF_RANGE" }

// date returns the Date of the text YYYY-MM-DD.
func date(t testing.TB, s string) Date {
	t.Helper()
	d, err := ParseDate(s)
	if err != nil {
		t.Fatalf("ParseDate(%q): %v", s, err)
	}
	return d
}
