package bind

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/functions"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/opkernel"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind/internal/typerule"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/cast"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/jsonvalue"
)

// The operators and the functions of JSON. A document argument is a JSON,
// and a string literal there is a JSON literal. A path argument is a STRING
// that jsonvalue.ParsePath reads; a path that is not valid fails with
// INVALID_VALUE when the call is evaluated, as other errors of values do. A
// value argument of json_object, json_array, and json_set takes any type
// that has a value of JSON, and cast.AppendJSON gives that value: a NULL
// value is the null of JSON, and does not make the result NULL. A NULL
// document, path, key of ->, or candidate gives NULL.

// jsonRule returns the rule of the postfix operator op: ->'k', which is
// json_query of the key k, or ->>'k', which is json_value of the key k.
// The key is the key itself, and not a path.
func jsonRule(op syntax.BinaryOp) (postfixRule, error) {
	name, read := dberr.Sprintf("->"), queryResult
	if op == syntax.OpJSONText {
		name, read = dberr.Sprintf("->>"), valueResult
	}
	typ := read(jsonvalue.Doc{}, false).typ
	return func(_ exprBinder, t types.Type, s syntax.Step, _ *scope) (foldStep, types.Type, error) {
		if !typerule.IsNull(t) && t.Kind() != types.JSON {
			return foldStep{}, types.Type{}, typerule.Mismatch(s.At, dberr.Sprintf("the operator %s takes a JSON, and its operand has the type %s", name, dberr.IdentOf(t)))
		}
		// The parser takes only a string literal after the operator.
		path := jsonvalue.Path{{Key: s.Y.(*syntax.Literal).Text.Raw()}}
		return foldStep{apply: func(v, _ types.Value, env *Env) (types.Value, error) {
			if v.IsNull() {
				return types.Null(), nil
			}
			if err := env.Step(v.Len()); err != nil {
				return types.Value{}, err
			}
			found, ok := jsonvalue.Find(v.AsJSON(), path)
			res := read(found, ok).v
			if !res.IsNull() {
				if err := opkernel.CheckComputed(env.Work, account.ValueMemorySize(res), dberr.Sprintf("the operator %s", name), s.At); err != nil {
					return types.Value{}, err
				}
			}
			return res, nil
		}}, typ, nil
	}, nil
}

// readResult is the value and the type of the result of a function that reads
// the value at a path.
type readResult struct {
	v   types.Value
	typ types.Type
}

// valueResult is the result of json_value: the text of the scalar found,
// and NULL for null, an object, an array, and no match.
func valueResult(found jsonvalue.Doc, ok bool) readResult {
	r := readResult{typ: typerule.Scalar(types.String, true)}
	if ok {
		if text, scalar := jsonvalue.Scalar(found.Text()); scalar {
			r.v = types.StringValue(text)
		}
	}
	return r
}

// queryResult is the result of json_query: the value found, and NULL for no
// match.
func queryResult(found jsonvalue.Doc, ok bool) readResult {
	r := readResult{typ: typerule.Scalar(types.JSON, true)}
	if ok {
		r.v = types.JSONValue(found)
	}
	return r
}

// compileJSONParamPostfix compiles a postfix chain whose first operand is '?'
// followed by '->' or '->>', inferring JSON for '?'.
func (b exprBinder) compileJSONParamPostfix(e *syntax.Fold, sc *scope) (*Expr, error) {
	rules := make([]postfixRule, len(e.Steps))
	for i := len(e.Steps) - 1; i >= 0; i-- {
		rule, err := postfixRuleOf(e.Steps[i].Op)
		if err != nil {
			return nil, err
		}
		rules[i] = rule
	}
	first, err := b.compileAs(e.First, sc, typerule.Expect{T: types.Of(types.JSON)})
	if err != nil {
		return nil, err
	}
	typ := first.typ
	steps := make([]foldStep, len(e.Steps))
	for i, s := range e.Steps {
		steps[i], typ, err = rules[i](b, typ, s, sc)
		if err != nil {
			return nil, err
		}
	}
	return folded(typ, first, steps), nil
}

// pathOf returns the function that reads the path of the argument i of the
// call c. A string literal is read once, here, and its error waits for the
// evaluation, so that an expression that is not evaluated does not fail.
func pathOf(c *call, i int) func(types.Value) (jsonvalue.Path, error) {
	e := c.written[i]
	of := dberr.Sprintf("the path of the function %s at the offset %d", dberr.IdentOf(c.fn), e.Pos())
	read := func(v types.Value) (jsonvalue.Path, error) {
		p, perr := jsonvalue.ParsePath(v.AsString())
		if perr != nil {
			return nil, perr.DBError(of)
		}
		return p, nil
	}
	if l, ok := e.(*syntax.Literal); ok && l.Kind == syntax.LiteralString {
		p, err := read(types.StringValue(l.Text.Raw()))
		return func(types.Value) (jsonvalue.Path, error) { return p, err }
	}
	return read
}

// reading returns the kernel of a function that reads the value at a path:
// json_value, json_query, and json_exists. read gives the result from the
// value found. When check is true, a non-NULL result is checked and recorded
// through opkernel.CheckComputed.
func reading(check bool, read func(found jsonvalue.Doc, ok bool) types.Value) scalarKernel {
	return func(c *call) (*Expr, error) {
		parse := pathOf(c, 1)
		what, at := dberr.Sprintf("the function %s", dberr.IdentOf(c.fn)), c.at
		return c.expr(func(vs argValues, env *Env) (types.Value, error) {
			if err := env.Step(vs[0].Len() + vs[1].Len()); err != nil {
				return types.Value{}, err
			}
			p, err := parse(vs[1])
			if err != nil {
				return types.Value{}, err
			}
			found, ok := jsonvalue.Find(vs[0].AsJSON(), p)
			v := read(found, ok)
			if check && !v.IsNull() {
				if err := opkernel.CheckComputed(env.Work, account.ValueMemorySize(v), what, at); err != nil {
					return types.Value{}, err
				}
			}
			return v, nil
		})
	}
}

func (scalars) JsonValue(functions.Signature) scalarKernel {
	return reading(true, func(found jsonvalue.Doc, ok bool) types.Value { return valueResult(found, ok).v })
}

func (scalars) JsonQuery(functions.Signature) scalarKernel {
	return reading(true, func(found jsonvalue.Doc, ok bool) types.Value { return queryResult(found, ok).v })
}

// JsonExists is the kernel of json_exists: TRUE when the path matches a
// value, also null.
func (scalars) JsonExists(functions.Signature) scalarKernel {
	return reading(false, func(_ jsonvalue.Doc, ok bool) types.Value { return types.BoolValue(ok) })
}

// JsonContains is the kernel of json_contains(doc, candidate): whether the
// document doc contains the document candidate. jsonvalue.Contains counts
// its work in the account of the statement.
func (scalars) JsonContains(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		return c.expr(func(vs argValues, env *Env) (types.Value, error) {
			in, err := jsonvalue.Contains(vs[0].AsJSON(), vs[1].AsJSON(), env.Work)
			if err != nil {
				return types.Value{}, err
			}
			return types.BoolValue(in), nil
		})
	}
}

// textForm returns the text form of the value of JSON of v, a value of the
// type t: v itself for a JSON.
func textForm(v types.Value, t types.Type) (string, error) {
	if v.Kind() == types.JSON {
		return v.AsJSON(), nil
	}
	doc, err := cast.ToJSON(v, t)
	return doc.Text(), err
}

// JsonSet is the kernel of json_set(doc, path, value): doc with value at the
// path.
func (scalars) JsonSet(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		parse, at, valueType := pathOf(c, 1), c.at, c.args[2].typ
		return c.expr(func(vs argValues, env *Env) (types.Value, error) {
			if err := env.Step(vs[0].Len() + vs[1].Len() + vs[2].Len()); err != nil {
				return types.Value{}, err
			}
			p, err := parse(vs[1])
			if err != nil {
				return types.Value{}, err
			}
			text, err := textForm(vs[2], valueType)
			if err != nil {
				return types.Value{}, err
			}
			out, perr := jsonvalue.Set(vs[0].AsJSON(), p, text)
			if perr != nil {
				return types.Value{}, perr.DBError(dberr.Sprintf("the function json_set at the offset %d cannot set the value: the path", at))
			}
			if err := opkernel.CheckComputed(env.Work, account.BytesMemorySize(len(out.Text())), dberr.Sprintf("the function json_set"), at); err != nil {
				return types.Value{}, err
			}
			return types.JSONValue(out), nil
		})
	}
}

// JsonRemove is the kernel of json_remove(doc, path): doc without the value
// at the path.
func (scalars) JsonRemove(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		parse, at := pathOf(c, 1), c.at
		return c.expr(func(vs argValues, env *Env) (types.Value, error) {
			if err := env.Step(vs[0].Len() + vs[1].Len()); err != nil {
				return types.Value{}, err
			}
			p, err := parse(vs[1])
			if err != nil {
				return types.Value{}, err
			}
			out, perr := jsonvalue.Remove(vs[0].AsJSON(), p)
			if perr != nil {
				return types.Value{}, perr.DBError(dberr.Sprintf("the function json_remove at the offset %d cannot remove the value: the path", at))
			}
			if err := opkernel.CheckComputed(env.Work, account.BytesMemorySize(len(out.Text())), dberr.Sprintf("the function json_remove"), at); err != nil {
				return types.Value{}, err
			}
			return types.JSONValue(out), nil
		})
	}
}

// builder builds the text of the JSON that json_object or json_array
// returns, and checks its size after each part and on the final encoded text.
// It counts its work in the account of env: the bytes of each part, and of
// the text that it checks.
type builder struct {
	name dberr.Msg
	at   int
	buf  []byte
	env  *Env
}

// value appends the value of JSON of v, a value of the type t, and checks
// the size of the text so far.
func (bd *builder) value(v types.Value, t types.Type) error {
	n := len(bd.buf)
	bd.buf = cast.AppendJSON(bd.buf, v, t)
	if err := opkernel.CheckComputed(bd.env.Work, account.BytesMemorySize(len(bd.buf)), dberr.Sprintf("the function %s", bd.name), bd.at); err != nil {
		return err
	}
	return bd.env.Step(len(bd.buf) - n)
}

// done returns the JSON of the text, in its text form. It checks the final
// encoded text size (including the closing delimiter and empty []/{}) and
// fails when the text nests objects and arrays deeper than the limit of JSON.
func (bd *builder) done() (types.Value, error) {
	if err := bd.env.Step(len(bd.buf)); err != nil {
		return types.Value{}, err
	}
	if err := opkernel.CheckComputed(bd.env.Work, account.BytesMemorySize(len(bd.buf)), dberr.Sprintf("the function %s", bd.name), bd.at); err != nil {
		return types.Value{}, err
	}
	doc, perr := jsonvalue.Parse(string(bd.buf))
	if perr != nil {
		return types.Value{}, perr.DBError(dberr.Sprintf("the result of the function %s at the offset %d", bd.name, bd.at))
	}
	return types.JSONValue(doc), nil
}

// JsonArray is the kernel of json_array(v1, ...): the array of the values.
// A NULL value is the null of JSON, so the array is never NULL.
func (scalars) JsonArray(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		xs, at := c.args, c.at
		return newExpr(c.typ, func(row []types.Value, env *Env) (types.Value, error) {
			bd := builder{name: dberr.Sprintf("json_array"), at: at, buf: []byte{'['}, env: env}
			for i, x := range xs {
				v, err := x.eval(row, env)
				if err != nil {
					return types.Value{}, err
				}
				if i > 0 {
					bd.buf = append(bd.buf, ',')
				}
				if err := bd.value(v, x.typ); err != nil {
					return types.Value{}, err
				}
			}
			bd.buf = append(bd.buf, ']')
			return bd.done()
		}, xs...), nil
	}
}

// JsonObject is the kernel of json_object(k1, v1, ...): the object of the
// keys and the values. A NULL key and a key that comes twice fail with
// INVALID_VALUE, and a NULL value is the null of JSON, so the object is never
// NULL.
func (scalars) JsonObject(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		xs, pos := c.args, c.at
		return newExpr(c.typ, func(row []types.Value, env *Env) (types.Value, error) {
			bd := builder{name: dberr.Sprintf("json_object"), at: pos, buf: []byte{'{'}, env: env}
			keys := make(map[string]struct{}, len(xs)/2)
			seen := make([]string, 0, len(xs)/2)
			for i := 0; i < len(xs); i += 2 {
				k, err := xs[i].eval(row, env)
				if err != nil {
					return types.Value{}, err
				}
				if k.IsNull() {
					return types.Value{}, dberr.New(reasons.InvalidValue, fmt.Sprintf("the key of the argument %d of the function json_object at the offset %d is NULL; a key of an object is a string", i+1, pos))
				}
				ks := k.AsString()
				if _, dup := keys[ks]; dup {
					first := 0
					for j, prev := range seen {
						if prev == ks {
							first = 2*j + 1
							break
						}
					}
					return types.Value{}, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the keys of the arguments %d and %d of the function json_object at the offset %d are the same; an object has each key once", first, i+1, pos))
				}
				keys[ks] = struct{}{}
				seen = append(seen, ks)
				v, err := xs[i+1].eval(row, env)
				if err != nil {
					return types.Value{}, err
				}
				if i > 0 {
					bd.buf = append(bd.buf, ',')
				}
				if err := bd.value(k, xs[i].typ); err != nil {
					return types.Value{}, err
				}
				bd.buf = append(bd.buf, ':')
				if err := bd.value(v, xs[i+1].typ); err != nil {
					return types.Value{}, err
				}
			}
			bd.buf = append(bd.buf, '}')
			return bd.done()
		}, xs...), nil
	}
}
