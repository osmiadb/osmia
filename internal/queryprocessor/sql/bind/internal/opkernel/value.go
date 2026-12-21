package opkernel

import (
	"fmt"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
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

func caseGrowth(n int) int { return n + n/2 }

// MapCase maps each character of s with to, checking ComputedMax before
// building the resulting string when growth could exceed ComputedMax.
func MapCase(s string, to func(rune) rune, what dberr.Msg, pos int) (string, error) {
	if account.BytesMemorySize(caseGrowth(len(s))) > ComputedMax {
		n := 0
		for _, r := range s {
			n += utf8.RuneLen(to(r))
		}
		if err := CheckComputed(account.BytesMemorySize(n), what, pos); err != nil {
			return "", err
		}
	}
	return strings.Map(to, s), nil
}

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

// LikeRule defines how LIKE interprets a pattern and optional escape character.
type LikeRule struct {
	escape  rune
	escapes bool
	At      int
}

// NewLikeRule returns the rule of the LIKE at offset at whose ESCAPE gives
// escape. It fails with INVALID_VALUE when escape is not one character.
func NewLikeRule(escape string, at int) (LikeRule, error) {
	if n := utf8.RuneCountInString(escape); n != 1 {
		return LikeRule{}, dberr.New(reasons.InvalidValue, fmt.Sprintf("the ESCAPE of the LIKE at the offset %d has %d characters; it has one character", at, n))
	}
	r, _ := utf8.DecodeRuneInString(escape)
	return LikeRule{escape: r, escapes: true, At: at}, nil
}

// Check fails with INVALID_VALUE when pattern p has the escape character at
// its end or before a character other than %, _, or itself.
func (l LikeRule) Check(p string) error {
	if !l.escapes {
		return nil
	}
	n := 0
	for i := 0; i < len(p); {
		r, w := utf8.DecodeRuneInString(p[i:])
		i += w
		n++
		if r != l.escape {
			continue
		}
		if i == len(p) {
			return dberr.New(reasons.InvalidValue, fmt.Sprintf("the pattern of the LIKE at the offset %d ends with the escape character; the escape character comes before %%, _, or itself", l.At))
		}
		c, w := utf8.DecodeRuneInString(p[i:])
		if c != '%' && c != '_' && c != l.escape {
			return dberr.New(reasons.InvalidValue, fmt.Sprintf("the pattern of the LIKE at the offset %d has the escape character as its character %d, before a character other than %%, _, and itself", l.At, n))
		}
		i += w
		n++
	}
	return nil
}

const (
	likeChar = iota
	likeOne
	likeAny
)

func (l LikeRule) part(p string, i int) (kind int, r rune, next int) {
	r, w := utf8.DecodeRuneInString(p[i:])
	switch {
	case l.escapes && r == l.escape:
		c, n := utf8.DecodeRuneInString(p[i+w:])
		return likeChar, c, i + w + n
	case r == '%':
		return likeAny, 0, i + w
	case r == '_':
		return likeOne, 0, i + w
	}
	return likeChar, r, i + w
}

const likeTurns = 1024

// Match reports whether text s matches validated pattern p, reporting work
// batches to pass.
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
