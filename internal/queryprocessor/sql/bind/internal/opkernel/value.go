package opkernel

import (
	"fmt"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// Order returns the comparison that takes the result of types.Compare to test,
// and gives UNKNOWN for NULL.
func Order(test func(c int) bool) func(a, b types.Value) types.Truth {
	return func(a, b types.Value) types.Truth {
		if a.IsNull() || b.IsNull() {
			return types.Unknown
		}
		return Truth(test(types.Compare(a, b)))
	}
}

// Truth returns TRUE for true, and FALSE for false.
func Truth(b bool) types.Truth {
	if b {
		return types.True
	}
	return types.False
}

// Not returns NOT t in the three-valued logic.
func Not(t types.Truth) types.Truth {
	switch t {
	case types.True:
		return types.False
	case types.False:
		return types.True
	case types.Unknown:
	}
	return types.Unknown
}

// TruthValue returns t as a value of BOOL: NULL for UNKNOWN.
func TruthValue(t types.Truth) types.Value {
	if t == types.Unknown {
		return types.Null()
	}
	return types.BoolValue(t == types.True)
}

// FindKey returns the index of the entry of the Map m whose key is k, and
// whether m has the key.
func FindKey(m, k types.Value) (int, bool) {
	n := m.Entries()
	i := sort.Search(n, func(i int) bool {
		key, _ := m.Entry(i)
		return types.Compare(key, k) >= 0
	})
	if i < n {
		key, _ := m.Entry(i)
		return i, types.Compare(key, k) == 0
	}
	return i, false
}

// NoJSON says why a value of the type t has no value of JSON, or returns ""
// when it has one. A part without a type needs none.
func NoJSON(t types.Type) string {
	switch t.Kind() {
	case types.Array:
		return NoJSON(t.Elem())
	case types.Map:
		if k := t.Key().ValueType().Kind(); k != 0 && k != types.String {
			return "only a Map with STRING keys has a value of JSON, an object"
		}
		return NoJSON(t.Value())
	case types.Struct:
		for _, f := range t.Fields() {
			if f.Name == "" {
				return "the fields of the Struct have no names, the keys of the object"
			}
			if why := NoJSON(f.Type); why != "" {
				return why
			}
		}
	case types.Bool, types.Int64, types.Uint64, types.Decimal, types.Float64,
		types.String, types.Bytes, types.UUID, types.Timestamp, types.Date,
		types.Interval, types.JSON, types.Nominal:
	}
	return ""
}

// ASCIISpace holds the characters that trim removes without its second
// argument.
const ASCIISpace = " \t\n\v\f\r"

// caseGrowth returns a bound of the bytes of the case mapping of a string of
// n bytes in UTF-8. The mapping of a character of k bytes has at most
// k + k/2 bytes: a character of two bytes can map to one of three.
func caseGrowth(n int) int { return n + n/2 }

// MapCase maps each character of s with to. The result can be longer than s,
// so MapCase checks its size before it builds it when caseGrowth exceeds the
// limit, and otherwise records the mapped length through CheckComputed on rec.
func MapCase(rec ComputedRecorder, s string, to func(rune) rune, what dberr.Msg, pos int) (string, error) {
	if account.BytesMemorySize(caseGrowth(len(s))) > computedMax {
		n := 0
		for _, r := range s {
			n += utf8.RuneLen(to(r))
		}
		if err := CheckComputed(rec, account.BytesMemorySize(n), what, pos); err != nil {
			return "", err
		}
		return strings.Map(to, s), nil
	}
	out := strings.Map(to, s)
	if err := CheckComputed(rec, account.BytesMemorySize(len(out)), what, pos); err != nil {
		return "", err
	}
	return out, nil
}

// shortCut is the most bytes of a cutset that Trimmed searches for each
// character. A longer cutset becomes a set, so that the time of trim grows
// with the sum of the lengths of s and of the cutset, and not with their
// product.
const shortCut = 64

// Trimmed returns s without the characters of cut at its start and its end.
func Trimmed(s, cut string) string {
	if len(cut) <= shortCut {
		return strings.Trim(s, cut)
	}
	set := make(map[rune]struct{})
	for _, r := range cut {
		set[r] = struct{}{}
	}
	return strings.TrimFunc(s, func(r rune) bool {
		_, ok := set[r]
		return ok
	})
}

// SubstringOf returns the characters of s from the character start, counted
// from 1, and at most length of them, or all of them when length is -1.
func SubstringOf(s string, start, length int64) string {
	i := 0
	for n := int64(1); n < start; n++ {
		if i >= len(s) {
			return ""
		}
		_, size := utf8.DecodeRuneInString(s[i:])
		i += size
	}
	if length < 0 {
		return s[i:]
	}
	j := i
	for n := int64(0); n < length && j < len(s); n++ {
		_, size := utf8.DecodeRuneInString(s[j:])
		j += size
	}
	return s[i:j]
}

// LikeRule is how LIKE reads a pattern. In a pattern, % matches zero or more
// characters, _ matches one character, and each other character matches
// itself. A character is a Unicode code point, and a letter matches only
// itself, in its case.
//
// A pattern has an escape character only with ESCAPE, which gives one
// character: any character, also % or _. Without ESCAPE, no character
// escapes another; a backslash matches itself. In a pattern, the escape
// character comes only before %, _, or itself, and the pair matches the
// second character. An escape character before another character, or at
// the end of the pattern, makes the pattern not valid, as an ESCAPE of
// another length does: they fail with INVALID_VALUE, and do not match as
// text.
type LikeRule struct {
	// escape is the escape character when present.
	escape opt.Val[rune]
	// at is the offset of the LIKE in the statement.
	at int
}

// PlainLike returns the rule of the LIKE at offset at with no ESCAPE
// character.
func PlainLike(at int) LikeRule {
	return LikeRule{escape: opt.None[rune](), at: at}
}

// NewLikeRule returns the rule of the LIKE at offset at whose ESCAPE gives
// escape. It fails with INVALID_VALUE when escape is not one character.
func NewLikeRule(escape string, at int) (LikeRule, error) {
	if n := utf8.RuneCountInString(escape); n != 1 {
		return LikeRule{}, dberr.New(reasons.InvalidValue, fmt.Sprintf("the ESCAPE of the LIKE at the offset %d has %d characters; it has one character", at, n))
	}
	r, _ := utf8.DecodeRuneInString(escape)
	return LikeRule{escape: opt.Some(r), at: at}, nil
}

// Check fails with INVALID_VALUE when the pattern p has the escape character
// at its end, or before a character other than %, _, and the escape
// character.
func (l LikeRule) Check(p string) error {
	esc, escapes := l.escape.Get()
	if !escapes {
		return nil
	}
	n := 0
	for i := 0; i < len(p); {
		r, w := utf8.DecodeRuneInString(p[i:])
		i += w
		n++
		if r != esc {
			continue
		}
		if i == len(p) {
			return dberr.New(reasons.InvalidValue, fmt.Sprintf("the pattern of the LIKE at the offset %d ends with the escape character; the escape character comes before %%, _, or itself", l.at))
		}
		c, w := utf8.DecodeRuneInString(p[i:])
		if c != '%' && c != '_' && c != esc {
			return dberr.New(reasons.InvalidValue, fmt.Sprintf("the pattern of the LIKE at the offset %d has the escape character as its character %d, before a character other than %%, _, and itself", l.at, n))
		}
		i += w
		n++
	}
	return nil
}

// The kinds of the parts of a pattern of LIKE.
const (
	// likeChar matches one character.
	likeChar = iota
	// likeOne is _, which matches any one character.
	likeOne
	// likeAny is %, which matches zero or more characters.
	likeAny
)

// part returns the part of the pattern p at the offset i, which is before
// the end of p: its kind, its character for likeChar, and the offset after
// it. p passed Check.
func (l LikeRule) part(p string, i int) (kind int, r rune, next int) {
	esc, escapes := l.escape.Get()
	r, w := utf8.DecodeRuneInString(p[i:])
	switch {
	case escapes && r == esc:
		c, n := utf8.DecodeRuneInString(p[i+w:])
		return likeChar, c, i + w + n
	case r == '%':
		return likeAny, 0, i + w
	case r == '_':
		return likeOne, 0, i + w
	}
	return likeChar, r, i + w
}

// likeTurns is the number of the turns of Match that it counts in its
// account at once. A turn takes about as long as a call of the account, so
// Match counts a batch of turns, as the bytes of the characters that they
// read.
const likeTurns = 1024

// Match reports whether the text s matches the pattern p, which passed
// Check. It walks s and p from the left. At a %, it notes the place in both,
// and matches the rest of p with the rest of s. When that fails, it goes
// back to the last %, which then takes one more character of s. Going back
// to an earlier % never helps: the last % can take any text that an earlier
// one could. So Match uses no memory beyond its places, and its time is at
// most the product of the lengths of s and p. It reports work batches to
// pass and stops with its error.
func (l LikeRule) Match(s, p string, pass func(int) error) (bool, error) {
	si, pi := 0, 0
	anyPi, anyS := -1, 0
	turns := 0
	for si < len(s) {
		if turns++; turns == likeTurns {
			turns = 0
			if err := pass(likeTurns); err != nil {
				return false, err
			}
		}
		if pi < len(p) {
			kind, r, next := l.part(p, pi)
			c, w := utf8.DecodeRuneInString(s[si:])
			switch {
			case kind == likeAny:
				anyPi, anyS, pi = next, si, next
				continue
			case kind == likeOne || c == r:
				si, pi = si+w, next
				continue
			}
		}
		if anyPi < 0 {
			return false, nil
		}
		_, w := utf8.DecodeRuneInString(s[anyS:])
		anyS += w
		si, pi = anyS, anyPi
	}
	for pi < len(p) {
		kind, _, next := l.part(p, pi)
		if kind != likeAny {
			return false, nil
		}
		pi = next
	}
	return true, nil
}
