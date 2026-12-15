package sqlmodel

import (
	"strings"

	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/history"
)

// The functions of the strings and the bytes. lower and upper map each code
// point by the simple case mappings of the Unicode data that Go carries,
// which is the data of the binary of the server.

// stringArgs returns the outcomes of the arguments args, whose number is
// from least to most, in places that expect a STRING and then INT64s.
func (ev *evaluator) stringArgs(args []syntax.Expr, least, most int) ([]outcome, error) {
	if len(args) < least || len(args) > most {
		return nil, notRunForm("a call with %d arguments, and the function takes %d to %d", len(args), least, most)
	}
	out := make([]outcome, len(args))
	for i, a := range args {
		want := int64Type
		if i == 0 {
			want = types.Of(types.String)
		}
		var err error
		if out[i], err = ev.eval(a, want); err != nil {
			return nil, err
		}
	}
	if k := out[0].t.Kind(); k != types.String && k != 0 {
		return nil, notRunForm("a function of the strings on %s", out[0].t)
	}
	return out, nil
}

// mapFunc returns the model of a function that maps each code point of a
// STRING with m.
func mapFunc(m func(rune) rune) exprFunc {
	return func(ev *evaluator, args []syntax.Expr, _ types.Type) (outcome, error) {
		xs, err := ev.stringArgs(args, 1, 1)
		if err != nil {
			return outcome{}, err
		}
		t := types.Of(types.String)
		return strict(t, history.NullValue(), xs, func(vs []Value) outcome {
			return give(history.StringValue(strings.Map(m, *vs[0].String)), t)
		}), nil
	}
}

// lengthOf returns the model of char_length, the number of the code points
// of a STRING, with types.String, or of byte_length, the number of the bytes
// of a STRING or of BYTES, with 0.
func lengthOf(of types.Kind) exprFunc {
	return func(ev *evaluator, args []syntax.Expr, _ types.Type) (outcome, error) {
		if len(args) != 1 {
			return outcome{}, notRunForm("a length with %d arguments", len(args))
		}
		x, err := ev.eval(args[0], types.Of(types.String))
		if err != nil {
			return outcome{}, err
		}
		if k := x.t.Kind(); k != types.String && (of != 0 || k != types.Bytes) && k != 0 {
			return outcome{}, notRunForm("a length of %s", x.t)
		}
		return strict(int64Type, history.NullValue(), []outcome{x}, func(vs []Value) outcome {
			v := vs[0]
			switch {
			case v.Bytes != nil:
				return give(history.Int64Value(int64(len(*v.Bytes)/2)), int64Type)
			case of == types.String:
				return give(history.Int64Value(int64(utf8.RuneCountInString(*v.String))), int64Type)
			}
			return give(history.Int64Value(int64(len(*v.String))), int64Type)
		}), nil
	}
}

// trimFunc is trim(s [, chars]): s without the code points of chars at its
// start and its end, and without the ASCII white space when chars is left
// out.
func trimFunc(ev *evaluator, args []syntax.Expr, _ types.Type) (outcome, error) {
	if len(args) < 1 || len(args) > 2 {
		return outcome{}, notRunForm("trim with %d arguments", len(args))
	}
	xs := make([]outcome, len(args))
	for i, a := range args {
		var err error
		if xs[i], err = ev.eval(a, types.Of(types.String)); err != nil {
			return outcome{}, err
		}
		if k := xs[i].t.Kind(); k != types.String && k != 0 {
			return outcome{}, notRunForm("trim of %s", xs[i].t)
		}
	}
	t := types.Of(types.String)
	return strict(t, history.NullValue(), xs, func(vs []Value) outcome {
		cut := " \t\n\v\f\r"
		if len(vs) == 2 {
			cut = *vs[1].String
		}
		return give(history.StringValue(strings.Trim(*vs[0].String, cut)), t)
	}), nil
}

// substringFunc is substring(s, start [, len]): len code points of s from
// the code point start, counted from 1, or up to the end. A start below 1 and
// a negative len fail, and a start after the end gives ”.
func substringFunc(ev *evaluator, args []syntax.Expr, _ types.Type) (outcome, error) {
	xs, err := ev.stringArgs(args, 2, 3)
	if err != nil {
		return outcome{}, err
	}
	for _, x := range xs[1:] {
		if k := x.t.Kind(); k != types.Int64 && k != 0 {
			return outcome{}, notRunForm("substring with a position of %s", x.t)
		}
	}
	t := types.Of(types.String)
	return strict(t, history.NullValue(), xs, func(vs []Value) outcome {
		rs := []rune(*vs[0].String)
		start := *vs[1].Int64
		n := int64(len(rs))
		if len(vs) == 3 {
			n = *vs[2].Int64
		}
		if start < 1 || n < 0 {
			return fail(t, FailInvalid)
		}
		if start > int64(len(rs)) {
			return give(history.StringValue(""), t)
		}
		end := int64(len(rs))
		if n < end-(start-1) {
			end = start - 1 + n
		}
		return give(history.StringValue(string(rs[start-1:end])), t)
	}), nil
}
