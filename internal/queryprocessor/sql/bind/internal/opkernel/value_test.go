package opkernel

import (
	"math/rand/v2"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"
)

// caseGrowth bounds the bytes of the case mapping of every character, so
// MapCase never skips the count of a result over the limit.
func TestCaseGrowthBoundsTheMappingOfEveryCharacter(t *testing.T) {
	for r := rune(0); r <= unicode.MaxRune; r++ {
		if !utf8.ValidRune(r) {
			continue
		}
		n := utf8.RuneLen(r)
		for _, to := range []func(rune) rune{unicode.ToLower, unicode.ToUpper} {
			if m := utf8.RuneLen(to(r)); m > caseGrowth(n) {
				t.Errorf("%U maps to %U of %d bytes, over the bound %d", r, to(r), m, caseGrowth(n))
			}
		}
	}
}

// Trimmed removes the characters of a long cutset as it removes those of a
// short one, which strings.Trim takes.
func TestTrimWithALongCutset(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	alphabet := []rune("abcé日本\u0000 ")
	word := func(n int) string {
		w := make([]rune, n)
		for i := range w {
			w[i] = alphabet[r.IntN(len(alphabet))]
		}
		return string(w)
	}
	for range 2000 {
		s, cut := word(r.IntN(12)), word(r.IntN(40))
		// x is in no word, so the long cutset removes what cut removes.
		longCut := cut + strings.Repeat("x", shortCut)
		if got, want := Trimmed(s, longCut), strings.Trim(s, cut); got != want {
			t.Fatalf("Trimmed(%q, %q) = %q, want %q", s, longCut, got, want)
		}
		if got, want := Trimmed(s, cut), strings.Trim(s, cut); got != want {
			t.Fatalf("Trimmed(%q, %q) = %q, want %q", s, cut, got, want)
		}
	}
}
