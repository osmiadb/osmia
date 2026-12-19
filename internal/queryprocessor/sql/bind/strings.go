package bind

import (
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/functions"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// The functions of the strings and the bytes.
//
// A character is a Unicode code point. lower and upper map each character
// on its own, by the simple case mappings of the Unicode data of the
// package unicode, whose version is unicode.Version. They use no rule of a
// language, and never map one character to two.
//
// trim without its second argument removes the ASCII whitespace: the space
// (U+0020), the tab (U+0009), the line feed (U+000A), the vertical tab
// (U+000B), the form feed (U+000C), and the carriage return (U+000D). With
// its second argument, it removes each character of that string.
//
// Each function returns NULL when an argument is NULL, before it checks the
// values of the other arguments. So substring(NULL, 0) is NULL, and not an
// error.

// asciiSpace holds the characters that trim removes without its second
// argument.
const asciiSpace = " \t\n\v\f\r"

// stringCall returns the expression of the call c whose value f computes from
// the values of its arguments, none of which is NULL, in a time that grows
// with their sizes.
func stringCall(c *call, f func(vs argValues) (types.Value, error)) (*Expr, error) {
	return c.expr(func(vs argValues, env *Env) (types.Value, error) {
		n := 0
		for _, v := range vs {
			n += v.Len()
		}
		if err := env.Step(n); err != nil {
			return types.Value{}, err
		}
		return f(vs)
	})
}

func (scalars) Lower(functions.Signature) scalarKernel { return caseMapping(unicode.ToLower) }

func (scalars) Upper(functions.Signature) scalarKernel { return caseMapping(unicode.ToUpper) }

// caseMapping returns the kernel of a function that maps each character of
// its STRING argument with to.
func caseMapping(to func(rune) rune) scalarKernel {
	return func(c *call) (*Expr, error) {
		what, pos := dberr.Sprintf("the function %s", dberr.IdentOf(c.fn)), c.at
		return stringCall(c, func(vs argValues) (types.Value, error) {
			s, err := mapCase(vs[0].AsString(), to, what, pos)
			if err != nil {
				return types.Value{}, err
			}
			return types.StringValue(s), nil
		})
	}
}

// caseGrowth returns a bound of the bytes of the case mapping of a string of
// n bytes in UTF-8. The mapping of a character of k bytes has at most
// k + k/2 bytes: a character of two bytes can map to one of three.
func caseGrowth(n int) int { return n + n/2 }

// mapCase maps each character of s with to. The result can be longer than
// s, so mapCase checks its size before it builds it, as the value that what
// at the offset pos computes.
func mapCase(s string, to func(rune) rune, what dberr.Msg, pos int) (string, error) {
	if account.BytesMemorySize(caseGrowth(len(s))) > computedMax {
		n := 0
		for _, r := range s {
			n += utf8.RuneLen(to(r))
		}
		if err := checkComputed(account.BytesMemorySize(n), what, pos); err != nil {
			return "", err
		}
	}
	return strings.Map(to, s), nil
}

// CharLength is the kernel of char_length(s): the number of the
// characters.
func (scalars) CharLength(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		return stringCall(c, func(vs argValues) (types.Value, error) {
			return types.Int64Value(int64(utf8.RuneCountInString(vs[0].AsString()))), nil
		})
	}
}

// ByteLengthString is the kernel of byte_length(s): the number of the bytes
// of the STRING s, in UTF-8.
func (scalars) ByteLengthString(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		return stringCall(c, func(vs argValues) (types.Value, error) {
			return types.Int64Value(int64(len(vs[0].AsString()))), nil
		})
	}
}

// ByteLengthBytes is the kernel of byte_length(x): the number of the bytes
// of the BYTES x.
func (scalars) ByteLengthBytes(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		return stringCall(c, func(vs argValues) (types.Value, error) {
			return types.Int64Value(int64(len(vs[0].AsBytes()))), nil
		})
	}
}

// Trim is the kernel of trim(s [, chars]).
func (scalars) Trim(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		chars := len(c.args) == 2
		return stringCall(c, func(vs argValues) (types.Value, error) {
			cut := asciiSpace
			if chars {
				cut = vs[1].AsString()
			}
			return types.StringValue(trimmed(vs[0].AsString(), cut)), nil
		})
	}
}

// shortCut is the most bytes of a cutset that trimmed searches for each
// character. A longer cutset becomes a set, so that the time of trim grows
// with the sum of the lengths of s and of the cutset, and not with their
// product.
const shortCut = 64

// trimmed returns s without the characters of cut at its start and its end.
func trimmed(s, cut string) string {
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

// Substring is the kernel of substring(s, start [, len]). start counts the
// characters from 1.
func (scalars) Substring(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		pos, hasLen := c.at, len(c.args) == 3
		return stringCall(c, func(vs argValues) (types.Value, error) {
			s, start := vs[0].AsString(), vs[1].AsInt64()
			if start < 1 {
				return types.Value{}, dberr.New(reasons.InvalidValue, fmt.Sprintf("the function substring at the offset %d takes a start of 1 or more", pos))
			}
			length := int64(-1)
			if hasLen {
				length = vs[2].AsInt64()
				if length < 0 {
					return types.Value{}, dberr.New(reasons.InvalidValue, fmt.Sprintf("the function substring at the offset %d takes a length of 0 or more", pos))
				}
			}
			return types.StringValue(substringOf(s, start, length)), nil
		})
	}
}

// substringOf returns the characters of s from the character start, counted
// from 1, and at most length of them, or all of them when length is -1.
func substringOf(s string, start, length int64) string {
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
