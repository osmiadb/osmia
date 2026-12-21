package bind

import (
	"errors"
	"math/rand/v2"
	"regexp"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/opkernel"
)

// likeRegexp returns the regular expression of the pattern p of LIKE with
// the escape character escape, or "" for none, and false when p is not
// valid. It reads the pattern on its own, so that the regular expressions
// of package regexp are an independent check of opkernel.LikeRule.
func likeRegexp(p, escape string) (*regexp.Regexp, bool) {
	var b strings.Builder
	b.WriteString(`(?s)\A`)
	rs := []rune(p)
	for i := 0; i < len(rs); i++ {
		switch r := rs[i]; {
		case escape != "" && string(r) == escape:
			if i+1 == len(rs) {
				return nil, false
			}
			i++
			if c := string(rs[i]); c != "%" && c != "_" && c != escape {
				return nil, false
			}
			b.WriteString(regexp.QuoteMeta(string(rs[i])))
		case r == '%':
			b.WriteString(".*")
		case r == '_':
			b.WriteString(".")
		default:
			b.WriteString(regexp.QuoteMeta(string(r)))
		}
	}
	b.WriteString(`\z`)
	return regexp.MustCompile(b.String()), true
}

// LIKE matches as the regular expression of its pattern does, with each
// escape character, on texts and patterns of letters in both cases,
// characters of two and three bytes, a line break, a backslash, and the
// characters % and _. A pattern with a wrong escape fails with
// INVALID_VALUE, as no regular expression can read it.
func TestLikeMatchesAsTheRegularExpressionOfItsPattern(t *testing.T) {
	alphabet := []string{"a", "b", "A", "é", "日", "\n", `\`, "%", "_"}
	rng := rand.New(rand.NewPCG(1, 2))
	word := func(n int) string {
		var b strings.Builder
		for range rng.IntN(n + 1) {
			b.WriteString(alphabet[rng.IntN(len(alphabet))])
		}
		return b.String()
	}
	matched, refused := 0, 0
	for _, escape := range []string{"", `\`, "%", "_", "é"} {
		rule := opkernel.PlainLike(3)
		if escape != "" {
			var err error
			if rule, err = opkernel.NewLikeRule(escape, 3); err != nil {
				t.Fatalf("NewLikeRule(%q): %v", escape, err)
			}
		}
		for range 8000 {
			s, p := word(8), word(6)
			re, valid := likeRegexp(p, escape)
			err := rule.Check(p)
			if !valid {
				var e *dberr.Error
				if !errors.As(err, &e) || e.Reason() != reasons.InvalidValue {
					t.Errorf("the pattern %q with the escape %q: %v, want INVALID_VALUE", p, escape, err)
				}
				refused++
				continue
			}
			if err != nil {
				t.Fatalf("the pattern %q with the escape %q: %v, want no error", p, escape, err)
			}
			got, err := rule.Match(s, p, func(int) error { return nil })
			if want := re.MatchString(s); err != nil || got != want {
				t.Errorf("%q LIKE %q ESCAPE %q = %v, %v, want %v", s, p, escape, got, err, want)
			}
			if got {
				matched++
			}
		}
	}
	if matched < 1000 || refused < 1000 {
		t.Errorf("the cases have %d matches and %d wrong patterns; the generator does not reach both", matched, refused)
	}
}

// An ESCAPE of zero characters, or of more than one, fails with
// INVALID_VALUE. A character counts as one code point, of any number of
// bytes.
func TestTheEscapeOfLikeIsOneCharacter(t *testing.T) {
	for _, c := range []struct {
		escape string
		ok     bool
	}{
		{"", false}, {"ab", false}, {"é", true}, {"日", true}, {"日本", false}, {`\`, true},
	} {
		_, err := opkernel.NewLikeRule(c.escape, 0)
		var e *dberr.Error
		switch {
		case c.ok && err != nil:
			t.Errorf("ESCAPE %q: %v, want no error", c.escape, err)
		case !c.ok && (!errors.As(err, &e) || e.Reason() != reasons.InvalidValue):
			t.Errorf("ESCAPE %q: %v, want INVALID_VALUE", c.escape, err)
		}
		if n := utf8.RuneCountInString(c.escape); c.ok != (n == 1) {
			t.Errorf("the case %q has %d characters and ok %v", c.escape, n, c.ok)
		}
	}
}
