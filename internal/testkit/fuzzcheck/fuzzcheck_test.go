package fuzzcheck

import "testing"

type recorder struct {
	testing.TB
	failed string
}

func (r *recorder) Helper() {}

func (r *recorder) Fatalf(format string, args ...any) {
	r.failed = format
}

func TestSameBytesPassesTheSameBytes(t *testing.T) {
	r := &recorder{TB: t}
	SameBytes(r, "block", []byte("abc"), []byte("abc"))
	if r.failed != "" {
		t.Errorf("SameBytes failed for the same bytes")
	}
}

func TestSameBytesFailsOtherBytes(t *testing.T) {
	for _, again := range [][]byte{[]byte("abd"), []byte("ab"), []byte("abcd"), nil} {
		r := &recorder{TB: t}
		SameBytes(r, "block", []byte("abc"), again)
		if r.failed == "" {
			t.Errorf("SameBytes passed %q for %q", again, "abc")
		}
	}
}

func TestAllocPassesADecoderWithinTheBound(t *testing.T) {
	r := &recorder{TB: t}
	Alloc(r, 10, func() {})
	if r.failed != "" {
		t.Errorf("Alloc failed a decoder that allocates nothing")
	}
}

var sink []byte

func TestAllocFailsADecoderPastTheBound(t *testing.T) {
	r := &recorder{TB: t}
	Alloc(r, 10, func() { sink = make([]byte, AllocBound(10)+1024) })
	if r.failed == "" {
		t.Errorf("Alloc passed a decoder that allocates more than the bound")
	}
}

func TestAllocPerByteEnforcesCustomBound(t *testing.T) {
	r := &recorder{TB: t}
	AllocPerByte(r, 100, 64, func() { sink = make([]byte, 4096) })
	if r.failed != "" {
		t.Errorf("AllocPerByte failed a decoder within custom bound")
	}
	r = &recorder{TB: t}
	AllocPerByte(r, 100, 64, func() { sink = make([]byte, AllocBoundPerByte(100, 64)+1024) })
	if r.failed == "" {
		t.Errorf("AllocPerByte passed a decoder past custom bound")
	}
}
