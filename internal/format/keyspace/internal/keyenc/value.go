package keyenc

import (
	"encoding/binary"
	"fmt"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

// AppendTime appends the time at to the value v: 8 bytes of two's
// complement in big-endian order.
func AppendTime(v []byte, at ids.EpochMicros) []byte {
	return binary.BigEndian.AppendUint64(v, uint64(at))
}

// DecodeTime reads a time that AppendTime wrote at the start of v, which has
// at least 8 bytes.
func DecodeTime(v []byte) ids.EpochMicros { return ids.EpochMicros(binary.BigEndian.Uint64(v)) }

// AppendDuration appends the duration d to the value v as AppendTime appends
// a time.
func AppendDuration(v []byte, d ids.DurationMicros) []byte {
	return binary.BigEndian.AppendUint64(v, uint64(d))
}

// DecodeDuration reads a duration that AppendDuration wrote at the start of
// v, which has at least 8 bytes.
func DecodeDuration(v []byte) ids.DurationMicros {
	return ids.DurationMicros(binary.BigEndian.Uint64(v))
}

// AppendTimeSeq appends a time and a sequence number to key, as the keys by
// time have them: the time as AppendInt64Of writes it, and 8 bytes of the
// sequence number in big-endian order.
func AppendTimeSeq(key []byte, at ids.EpochMicros, seq ids.StreamSeq) []byte {
	return binary.BigEndian.AppendUint64(AppendInt64Of(key, at), uint64(seq))
}

// DecodeTimeSeq reads the bytes that AppendTimeSeq appended, which are all
// of rest. what names the mark of the key in the error.
func DecodeTimeSeq(rest []byte, what string) (at ids.EpochMicros, seq ids.StreamSeq, err error) {
	if len(rest) != 16 {
		return 0, 0, fmt.Errorf("decode a stream key: the key has %d bytes after the mark %s, want 16", len(rest), what)
	}
	at, rest, _ = DecodeEpochMicros(rest)
	return at, ids.StreamSeq(binary.BigEndian.Uint64(rest)), nil
}

// AppendField appends the length of s as an unsigned varint, and s.
func AppendField(v []byte, s string) []byte {
	return append(binary.AppendUvarint(v, uint64(len(s))), s...)
}

// FieldSize returns the number of the bytes that AppendField appends for a
// field of n bytes.
func FieldSize(n int) int {
	size := 1
	for x := uint64(n); x >= 0x80; x >>= 7 {
		size++
	}
	return size + n
}

// OptionalSize returns the number of the bytes that AppendOptional appends
// for a field of n bytes, or for a field with no value.
func OptionalSize(n opt.Val[int]) int {
	if l, ok := n.Get(); ok {
		return 1 + FieldSize(l)
	}
	return 1
}

// AppendOptional appends the byte 1 and the field s when field has a value,
// and the byte 0 alone otherwise.
func AppendOptional(v []byte, field opt.Val[string]) []byte {
	s, ok := field.Get()
	if !ok {
		return append(v, 0)
	}
	return AppendField(append(v, 1), s)
}

// FieldReader reads the fields of a value: the fields that AppendField and
// AppendOptional appended, and fixed fields. It keeps the first error, and
// gives empty fields after it, so that a decoder reads every field and checks
// the error once at the end.
type FieldReader struct {
	rest []byte
	what string
	err  error
}

// NewFieldReader returns a reader of the fields of value. what names the
// value in the errors.
func NewFieldReader(value []byte, what string) FieldReader {
	return FieldReader{rest: value, what: what}
}

// What returns the name of the value in the errors.
func (r *FieldReader) What() string { return r.what }

// Len returns the number of the bytes that are not read yet.
func (r *FieldReader) Len() int { return len(r.rest) }

// Err returns the first error of the reader.
func (r *FieldReader) Err() error { return r.err }

// Fail keeps err as the error of the reader, unless it has one already.
func (r *FieldReader) Fail(err error) {
	if r.err == nil {
		r.err = err
	}
}

// Field reads a field that AppendField appended.
func (r *FieldReader) Field() string {
	if r.err != nil {
		return ""
	}
	n, size := binary.Uvarint(r.rest)
	if size <= 0 || (size > 1 && r.rest[size-1] == 0) || n > uint64(len(r.rest)-size) {
		r.err = fmt.Errorf("decode the value of %s: a string field has an invalid length", r.what)
		return ""
	}
	s := string(r.rest[size : size+int(n)])
	r.rest = r.rest[size+int(n):]
	return s
}

// Optional reads a field that AppendOptional appended.
func (r *FieldReader) Optional() opt.Val[string] {
	if r.err != nil {
		return opt.None[string]()
	}
	if len(r.rest) == 0 || r.rest[0] > 1 {
		r.err = fmt.Errorf("decode the value of %s: an optional field has no flag of 0 or 1", r.what)
		return opt.None[string]()
	}
	has := r.rest[0] == 1
	r.rest = r.rest[1:]
	if !has {
		return opt.None[string]()
	}
	return opt.Some(r.Field())
}

// Fixed reads n bytes of fixed fields. After an error, it returns n zero
// bytes.
func (r *FieldReader) Fixed(n int) []byte {
	if r.err != nil {
		return make([]byte, n)
	}
	if len(r.rest) < n {
		r.err = fmt.Errorf("decode the value of %s: it ends before its fixed fields", r.what)
		return make([]byte, n)
	}
	v := r.rest[:n]
	r.rest = r.rest[n:]
	return v
}

// Flags reads a byte of flags with no bit outside mask.
func (r *FieldReader) Flags(mask byte) byte {
	f := r.Fixed(1)[0]
	if r.err == nil && f&^mask != 0 {
		r.err = fmt.Errorf("decode the value of %s: the flags %#02x have bits with no meaning", r.what, f)
	}
	return f
}

// End fails when the value has bytes after its last field, and returns the
// first error of the reader.
func (r *FieldReader) End() error {
	if r.err == nil && len(r.rest) != 0 {
		r.err = fmt.Errorf("decode the value of %s: it has %d bytes after its last field", r.what, len(r.rest))
	}
	return r.err
}
