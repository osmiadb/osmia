package choice

import (
	"bytes"
	"fmt"
	"math/bits"
	"math/rand/v2"
)

// seedStream is the stream number of the PCG generator of FromSeed.
const seedStream = 0x63686f696365

// draw is one recorded choice: a number below the bound n, or a byte string
// of at most n-1 bytes.
type draw struct {
	n       uint64
	v       uint64
	b       []byte
	isBytes bool
}

// kind is how the shrinker drops a scope.
type kind uint8

const (
	// kindPlain is a scope of Scope. The shrinker deletes its choices.
	kindPlain kind = iota
	// kindMaybe is a scope of Maybe. The shrinker replaces its choices with
	// one false Bool.
	kindMaybe
	// kindItem is a part of Repeat. The shrinker deletes its choices.
	kindItem
	// kindList is the whole of a Repeat. The shrinker does not drop it.
	kindList
	// kindFixed is the zero that ends a Repeat before max parts. The
	// shrinker does not drop it.
	kindFixed
)

// scope is one recorded scope: the choices [start, end) of the run, inside
// the scope parent, or at the top when parent is -1.
type scope struct {
	label      string
	kind       kind
	start, end int
	parent     int
}

// Source gives a generator its choices, and records them. Use FromSeed or
// FromBytes to make one.
type Source struct {
	rng       *rand.Rand
	in        []byte
	replaying bool
	replay    []draw
	pos       int

	run    []draw
	scopes []scope
	open   int
}

// FromSeed returns a Source whose choices come from the seed.
func FromSeed(seed uint64) *Source {
	return &Source{rng: rand.New(rand.NewPCG(seed, seedStream)), open: -1}
}

// FromBytes returns a Source whose choices come from the bytes b, read as
// the package documentation says. Any bytes are valid.
func FromBytes(b []byte) *Source {
	return &Source{in: b, open: -1}
}

// fromDraws returns a Source that replays the choices of a run by their
// position.
func fromDraws(d []draw) *Source {
	return &Source{replaying: true, replay: d, open: -1}
}

// width returns the number of bytes that a number below n takes.
func width(n uint64) int { return (bits.Len64(n-1) + 7) / 8 }

// readNumber reads a number of width(n) bytes from the input, and reduces it
// modulo n. It reads zero bytes after the end of the input.
func (s *Source) readNumber(n uint64) uint64 {
	var v uint64
	for range width(n) {
		v <<= 8
		if len(s.in) > 0 {
			v |= uint64(s.in[0])
			s.in = s.in[1:]
		}
	}
	return v % n
}

// number returns the next number below n, and records it.
func (s *Source) number(n uint64) uint64 {
	var v uint64
	switch {
	case s.rng != nil:
		v = s.rng.Uint64N(n)
	case s.replaying:
		if s.pos < len(s.replay) && !s.replay[s.pos].isBytes {
			v = s.replay[s.pos].v % n
		}
		s.pos++
	default:
		v = s.readNumber(n)
	}
	s.run = append(s.run, draw{n: n, v: v})
	return v
}

// Uint64N returns a number in [0, n). It panics when n is 0.
func (s *Source) Uint64N(n uint64) uint64 {
	if n == 0 {
		panic("choice: Uint64N of 0")
	}
	return s.number(n)
}

// IntN returns a number in [0, n). It panics when n is not positive.
func (s *Source) IntN(n int) int {
	if n <= 0 {
		panic(fmt.Sprintf("choice: IntN of %d", n))
	}
	return int(s.number(uint64(n)))
}

// Bool returns true or false. The shrinker prefers false.
func (s *Source) Bool() bool { return s.number(2) == 1 }

// Pick returns one of the items of xs. The shrinker prefers the first ones.
// It panics when xs is empty.
func Pick[T any](s *Source, xs []T) T {
	if len(xs) == 0 {
		panic("choice: Pick of an empty slice")
	}
	return xs[s.number(uint64(len(xs)))]
}

// Bytes returns a byte string of at most max bytes, in a new slice. It
// panics when max is negative.
func (s *Source) Bytes(max int) []byte {
	if max < 0 {
		panic(fmt.Sprintf("choice: Bytes of %d", max))
	}
	n := uint64(max) + 1
	var b []byte
	switch {
	case s.rng != nil:
		b = make([]byte, s.rng.Uint64N(n))
		for i := range b {
			b[i] = byte(s.rng.Uint64N(256))
		}
	case s.replaying:
		if s.pos < len(s.replay) && s.replay[s.pos].isBytes {
			r := s.replay[s.pos].b
			b = bytes.Clone(r[:min(len(r), max)])
		}
		s.pos++
	default:
		b = make([]byte, s.readNumber(n))
		m := copy(b, s.in)
		s.in = s.in[m:]
	}
	if b == nil {
		b = []byte{}
	}
	s.run = append(s.run, draw{n: n, b: b, isBytes: true})
	return bytes.Clone(b)
}

// enter opens a scope, and returns its index.
func (s *Source) enter(label string, k kind) int {
	i := len(s.scopes)
	s.scopes = append(s.scopes, scope{label: label, kind: k, start: len(s.run), parent: s.open})
	s.open = i
	return i
}

// leave closes the scope i.
func (s *Source) leave(i int) {
	s.scopes[i].end = len(s.run)
	s.open = s.scopes[i].parent
}

// Scope runs fn, and records the choices that fn makes as one scope with
// the label. The shrinker tries to delete them.
func (s *Source) Scope(label string, fn func()) {
	i := s.enter(label, kindPlain)
	defer s.leave(i)
	fn()
}

// Maybe draws a Bool in a scope with the label, and runs fn in the scope
// when it is true. It returns the Bool. The shrinker drops the scope by
// setting the Bool to false.
func (s *Source) Maybe(label string, fn func()) bool {
	i := s.enter(label, kindMaybe)
	defer s.leave(i)
	if !s.Bool() {
		return false
	}
	fn()
	return true
}

// Repeat runs fn for each part of a list of at most max parts, with the
// index of the part, and returns the number of parts. Each part is a scope
// with the label that starts with a number below max+1 that is not zero, and
// a zero ends the list before max parts. So a list from a seed has about
// 1-1/e (0.63) of max parts on average when max is large. The shrinker deletes parts, and lowers
// the number of a part to zero to cut the list there.
func (s *Source) Repeat(label string, max int, fn func(i int)) int {
	if max < 0 {
		panic(fmt.Sprintf("choice: Repeat of %d", max))
	}
	outer := s.enter(label, kindList)
	defer s.leave(outer)
	for i := range max {
		if !s.item(label, uint64(max)+1, i, fn) {
			return i
		}
	}
	return max
}

// item draws the number of the part i of Repeat in a scope, and runs fn in
// the scope when it is not zero. It reports whether it ran fn.
func (s *Source) item(label string, n uint64, i int, fn func(i int)) bool {
	j := s.enter(label, kindItem)
	defer s.leave(j)
	if s.number(n) == 0 {
		s.scopes[j].kind = kindFixed
		return false
	}
	fn(i)
	return true
}

// Encode returns the canonical bytes of the choices that the Source made,
// as the package documentation says. FromBytes of them makes the same
// choices again.
func (s *Source) Encode() []byte { return encode(s.run) }

// encode returns the canonical bytes of the run d.
func encode(d []draw) []byte {
	var out []byte
	for _, c := range d {
		v := c.v
		if c.isBytes {
			v = uint64(len(c.b))
		}
		for i := width(c.n) - 1; i >= 0; i-- {
			out = append(out, byte(v>>(8*i)))
		}
		out = append(out, c.b...)
	}
	return bytes.TrimRight(out, "\x00")
}
