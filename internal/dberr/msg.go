package dberr

import (
	"fmt"
	"log/slog"
)

// ConstMsg is the format of a Msg. A constant or an explicit conversion makes
// one.
type ConstMsg string

// Msg is a text that an error or a log line may hold. The zero value is the
// empty text.
type Msg struct {
	s string
}

// Sprintf returns the text of format with args, as fmt.Sprintf formats it.
func Sprintf(format ConstMsg, args ...any) Msg {
	return Msg{s: fmt.Sprintf(string(format), args...)}
}

// String returns the text.
func (m Msg) String() string { return m.s }

// LogValue returns the text as a string value.
func (m Msg) LogValue() slog.Value { return slog.StringValue(m.s) }
