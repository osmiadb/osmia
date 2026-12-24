package bind

import (
	"fmt"
	"unicode"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/functions"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/opkernel"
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

// stringCall returns the expression of the call c whose value f computes from
// the values of its arguments, none of which is NULL, in a time that grows
// with their sizes.
func stringCall(c *call, f func(vs argValues, env *Env) (types.Value, error)) (*Expr, error) {
	return c.expr(func(vs argValues, env *Env) (types.Value, error) {
		n := 0
		for _, v := range vs {
			n += v.Len()
		}
		if err := env.Step(n); err != nil {
			return types.Value{}, err
		}
		return f(vs, env)
	})
}

func (scalars) Lower(functions.Signature) scalarKernel { return caseMapping(unicode.ToLower) }

func (scalars) Upper(functions.Signature) scalarKernel { return caseMapping(unicode.ToUpper) }

// caseMapping returns the kernel of a function that maps each character of
// its STRING argument with to.
func caseMapping(to func(rune) rune) scalarKernel {
	return func(c *call) (*Expr, error) {
		what, pos := dberr.Sprintf("the function %s", dberr.IdentOf(c.fn)), c.at
		return stringCall(c, func(vs argValues, env *Env) (types.Value, error) {
			s, err := opkernel.MapCase(env.Work, vs[0].AsString(), to, what, pos)
			if err != nil {
				return types.Value{}, err
			}
			return types.StringValue(s), nil
		})
	}
}

// CharLength is the kernel of char_length(s): the number of the
// characters.
func (scalars) CharLength(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		return stringCall(c, func(vs argValues, _ *Env) (types.Value, error) {
			return types.Int64Value(int64(utf8.RuneCountInString(vs[0].AsString()))), nil
		})
	}
}

// ByteLengthString is the kernel of byte_length(s): the number of the bytes
// of the STRING s, in UTF-8.
func (scalars) ByteLengthString(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		return stringCall(c, func(vs argValues, _ *Env) (types.Value, error) {
			return types.Int64Value(int64(len(vs[0].AsString()))), nil
		})
	}
}

// ByteLengthBytes is the kernel of byte_length(x): the number of the bytes
// of the BYTES x.
func (scalars) ByteLengthBytes(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		return stringCall(c, func(vs argValues, _ *Env) (types.Value, error) {
			return types.Int64Value(int64(len(vs[0].AsBytes()))), nil
		})
	}
}

// Trim is the kernel of trim(s [, chars]).
func (scalars) Trim(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		pos, chars := c.at, len(c.args) == 2
		return stringCall(c, func(vs argValues, env *Env) (types.Value, error) {
			cut := opkernel.ASCIISpace
			if chars {
				cut = vs[1].AsString()
			}
			out := opkernel.Trimmed(vs[0].AsString(), cut)
			if err := opkernel.CheckComputed(env.Work, account.BytesMemorySize(len(out)), dberr.Sprintf("the function trim"), pos); err != nil {
				return types.Value{}, err
			}
			return types.StringValue(out), nil
		})
	}
}

// Substring is the kernel of substring(s, start [, len]). start counts the
// characters from 1.
func (scalars) Substring(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		pos, hasLen := c.at, len(c.args) == 3
		return stringCall(c, func(vs argValues, env *Env) (types.Value, error) {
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
			out := opkernel.SubstringOf(s, start, length)
			if err := opkernel.CheckComputed(env.Work, account.BytesMemorySize(len(out)), dberr.Sprintf("the function substring"), pos); err != nil {
				return types.Value{}, err
			}
			return types.StringValue(out), nil
		})
	}
}
