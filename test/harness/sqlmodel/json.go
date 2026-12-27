package sqlmodel

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/jsonvalue"
	"github.com/osmiadb/osmia/test/harness/history"
)

// The operators and the functions of JSON. The model holds a JSON value as a
// tree, follows the paths and changes the trees as the rules of the paths
// say, and writes the text form of a tree with the package of the values. It
// builds JSON values only from JSON, STRING, INT64, BOOL, and NULL, which
// the load sends.

// ParseJSONValue parses s as a typed JSON value.
func ParseJSONValue(s string) (types.Value, error) {
	j, err := jsonvalue.Parse(s)
	if err != nil {
		return types.Value{}, err
	}
	return types.JSONValue(j), nil
}

// jnode is a JSON value: an object, with its keys and values in order, an
// array, with its elements, or a scalar, with its text.
type jnode struct {
	kind jsontext.Kind
	raw  string
	keys []string
	vals []*jnode
}

// parseJSON returns the tree of the JSON text.
func parseJSON(text string) (*jnode, error) {
	dec := jsontext.NewDecoder(strings.NewReader(text))
	n, err := readJSON(dec)
	if err != nil {
		return nil, err
	}
	if _, err := dec.ReadToken(); !errors.Is(err, io.EOF) {
		return nil, errors.New("a JSON text with more than one value")
	}
	return n, nil
}

func readJSON(dec *jsontext.Decoder) (*jnode, error) {
	kind := dec.PeekKind()
	if kind != '{' && kind != '[' {
		v, err := dec.ReadValue()
		return &jnode{kind: kind, raw: string(v)}, err
	}
	if _, err := dec.ReadToken(); err != nil {
		return nil, err
	}
	n := &jnode{kind: kind}
	for dec.PeekKind() != '}' && dec.PeekKind() != ']' {
		if kind == '{' {
			key, err := dec.ReadToken()
			if err != nil {
				return nil, err
			}
			n.keys = append(n.keys, key.String())
		}
		v, err := readJSON(dec)
		if err != nil {
			return nil, err
		}
		n.vals = append(n.vals, v)
	}
	_, err := dec.ReadToken()
	return n, err
}

// text returns the text form of n.
func (n *jnode) text() string {
	b := n.append(nil)
	doc, err := jsonvalue.Parse(string(b))
	if err != nil {
		panic("harness: the model wrote a JSON text that does not parse: " + err.Error())
	}
	return doc.Text()
}

func (n *jnode) append(b []byte) []byte {
	if n.kind == '{' || n.kind == '[' {
		b = append(b, byte(n.kind))
		for i, v := range n.vals {
			if i > 0 {
				b = append(b, ',')
			}
			if n.kind == '{' {
				var err error
				if b, err = jsontext.AppendQuote(b, n.keys[i]); err != nil {
					panic("harness: a key of a JSON object that is not UTF-8: " + err.Error())
				}
				b = append(b, ':')
			}
			b = v.append(b)
		}
		if n.kind == '{' {
			return append(b, '}')
		}
		return append(b, ']')
	}
	return append(b, n.raw...)
}

// clone returns a copy of n that shares nothing with n.
func (n *jnode) clone() *jnode {
	c := &jnode{kind: n.kind, raw: n.raw, keys: slices.Clone(n.keys)}
	for _, v := range n.vals {
		c.vals = append(c.vals, v.clone())
	}
	return c
}

// member returns the position of the key in the object n, or -1.
func (n *jnode) member(key string) int {
	if n.kind != '{' {
		return -1
	}
	return slices.Index(n.keys, key)
}

// jstep is a step of a path: the key of an object, or the element of an
// array, from 0. An index that no array reaches is -1.
type jstep struct {
	key     string
	index   int
	isIndex bool
}

// parsePath returns the steps of the path p: $, and then .<key>, ."<key>",
// or [<n>]. ok is false for another text.
func parsePath(p string) (steps []jstep, ok bool) {
	rest, ok := strings.CutPrefix(p, "$")
	if !ok {
		return nil, false
	}
	for rest != "" {
		switch {
		case strings.HasPrefix(rest, `."`):
			end := 2
			for end < len(rest) && rest[end] != '"' {
				if rest[end] == '\\' {
					end++
				}
				end++
			}
			if end >= len(rest) {
				return nil, false
			}
			var key string
			if err := json.Unmarshal([]byte(rest[1:end+1]), &key); err != nil {
				return nil, false
			}
			steps, rest = append(steps, jstep{key: key}), rest[end+1:]
		case strings.HasPrefix(rest, "."):
			end := 1
			for end < len(rest) && (isASCIILetter(rest[end]) || rest[end] == '_' || end > 1 && '0' <= rest[end] && rest[end] <= '9') {
				end++
			}
			if end == 1 {
				return nil, false
			}
			steps, rest = append(steps, jstep{key: rest[1:end]}), rest[end:]
		case strings.HasPrefix(rest, "["):
			digits, after, found := strings.Cut(rest[1:], "]")
			if !found || digits == "" || strings.Trim(digits, "0123456789") != "" {
				return nil, false
			}
			i, err := strconv.Atoi(digits)
			if err != nil || i > math.MaxInt32 {
				i = -1
			}
			steps, rest = append(steps, jstep{index: i, isIndex: true}), after
		default:
			return nil, false
		}
	}
	return steps, true
}

func isASCIILetter(c byte) bool { return 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' }

// find returns the value at the path in doc, and false when the path does
// not match.
func (n *jnode) find(steps []jstep) (*jnode, bool) {
	for _, s := range steps {
		switch {
		case s.isIndex && n.kind == '[' && s.index >= 0 && s.index < len(n.vals):
			n = n.vals[s.index]
		case !s.isIndex && n.member(s.key) >= 0:
			n = n.vals[n.member(s.key)]
		default:
			return nil, false
		}
	}
	return n, true
}

// scalarText returns the value of json_value of n: the content of a string,
// the text of a number, true or false, and false for null, an object, and
// an array.
func (n *jnode) scalarText() (string, bool) {
	switch n.kind {
	case jsontext.KindString:
		var s string
		if err := json.Unmarshal([]byte(n.raw), &s); err != nil {
			panic("harness: a JSON string that does not parse: " + err.Error())
		}
		return s, true
	case jsontext.KindNumber, jsontext.KindTrue, jsontext.KindFalse:
		return n.raw, true
	case jsontext.KindNull, jsontext.KindBeginObject, jsontext.KindBeginArray,
		jsontext.KindEndObject, jsontext.KindEndArray, jsontext.KindInvalid:
		// null, an object, and an array give nothing.
	}
	return "", false
}

// contains reports whether doc contains cand: objects by each key, arrays by
// each element, and scalars by =.
func contains(doc, cand *jnode) bool {
	switch {
	case doc.kind == '{' && cand.kind == '{':
		for i, key := range cand.keys {
			at := doc.member(key)
			if at < 0 || !contains(doc.vals[at], cand.vals[i]) {
				return false
			}
		}
		return true
	case doc.kind == '[' && cand.kind == '[':
		for _, c := range cand.vals {
			if !slices.ContainsFunc(doc.vals, func(d *jnode) bool { return contains(d, c) }) {
				return false
			}
		}
		return true
	case doc.kind != '{' && doc.kind != '[' && cand.kind != '{' && cand.kind != '[':
		return jsonvalue.Equal(doc.raw, cand.raw)
	}
	return false
}

// setPath returns doc with the value at the path, as json_set says. ok is
// false for a step on a value that is not an object or an array, and for an
// element that the array does not have.
func setPath(doc *jnode, steps []jstep, v *jnode) (*jnode, bool) {
	if len(steps) == 0 {
		return v, true
	}
	out := doc.clone()
	n := out
	for k, s := range steps {
		last := k == len(steps)-1
		switch {
		case s.isIndex && n.kind == '[' && s.index >= 0 && s.index < len(n.vals):
			if last {
				n.vals[s.index] = v
			}
			n = n.vals[s.index]
		case !s.isIndex && n.kind == '{':
			at := n.member(s.key)
			if at < 0 {
				n.keys, n.vals = append(n.keys, s.key), append(n.vals, &jnode{kind: '{'})
				at = len(n.vals) - 1
			}
			if last {
				n.vals[at] = v
			}
			n = n.vals[at]
		default:
			return nil, false
		}
	}
	return out, true
}

// removePath returns doc without the value at the path, as json_remove
// says: doc itself when the path does not match.
func removePath(doc *jnode, steps []jstep) *jnode {
	parent, ok := doc.find(steps[:len(steps)-1])
	if !ok {
		return doc
	}
	s := steps[len(steps)-1]
	at := parent.member(s.key)
	if s.isIndex {
		at = -1
		if parent.kind == '[' && s.index >= 0 && s.index < len(parent.vals) {
			at = s.index
		}
	}
	if at < 0 {
		return doc
	}
	out := doc.clone()
	p, _ := out.find(steps[:len(steps)-1])
	if !s.isIndex {
		p.keys = slices.Delete(p.keys, at, at+1)
	}
	p.vals = slices.Delete(p.vals, at, at+1)
	return out
}

// jsonOf returns the JSON value of the SQL value v, of the type t, in
// json_object, json_array, and json_set: NULL as null.
func jsonOf(v Value) (*jnode, error) {
	switch {
	case v.IsNull():
		return &jnode{kind: 'n', raw: "null"}, nil
	case v.JSON != nil:
		return parseJSON(*v.JSON)
	case v.String != nil:
		b, err := jsontext.AppendQuote(nil, *v.String)
		return &jnode{kind: '"', raw: string(b)}, err
	case v.Int64 != nil:
		return &jnode{kind: '0', raw: strconv.FormatInt(*v.Int64, 10)}, nil
	case v.Bool != nil:
		if *v.Bool {
			return &jnode{kind: 't', raw: "true"}, nil
		}
		return &jnode{kind: 'f', raw: "false"}, nil
	}
	return nil, NotRunForm("a JSON value of the kind %s", KindOf(v))
}

// The types of the results of JSON.
var (
	jsonType   = types.Of(types.JSON)
	stringType = types.Of(types.String)
)

// jsonArgs returns the outcomes of a JSON document and a path, and of the
// other arguments in places that expect no type, of a call with n
// arguments.
func (ev *evaluator) jsonArgs(args []syntax.Expr, n int) ([]outcome, error) {
	if len(args) != n {
		return nil, NotRunForm("a function of JSON with %d arguments, and it takes %d", len(args), n)
	}
	out := make([]outcome, n)
	for i, a := range args {
		want := types.Type{}
		switch i {
		case 0:
			want = jsonType
		case 1:
			want = stringType
		}
		var err error
		if out[i], err = ev.eval(a, want); err != nil {
			return nil, err
		}
	}
	if k := out[0].t.Kind(); k != types.JSON && k != 0 {
		return nil, NotRunForm("a function of JSON on %s", out[0].t)
	}
	return out, nil
}

// withPath returns the outcome of a function of a document and a path, of
// the type t: NULL when the document or the path is NULL, an error with an
// invalid path, and otherwise what f returns from the tree of the document,
// the steps of the path, and the values of the other arguments, which are
// needed then. An invalid path beside a NULL can fail or not.
func withPath(t types.Type, args []outcome, f func(doc *jnode, steps []jstep, vs []Value) outcome) outcome {
	var bad bool
	if p := args[1]; p.ok && !p.v.IsNull() {
		_, valid := parsePath(*p.v.String)
		bad = !valid
	}
	restOK := true
	for _, a := range args[2:] {
		restOK = restOK && a.ok
	}
	o := strict(t, history.NullValue(), args[:2], func(vs []Value) outcome {
		switch {
		case bad:
			return fail(t, FailInvalid)
		case !restOK:
			return fail(t, 0)
		}
		doc, err := parseJSON(*vs[0].JSON)
		if err != nil {
			panic("harness: a JSON value that does not parse: " + err.Error())
		}
		steps, _ := parsePath(*vs[1].String)
		rest := make([]Value, len(args)-2)
		for i, a := range args[2:] {
			rest[i] = a.v
		}
		return f(doc, steps, rest)
	})
	if bad && o.ok {
		o.fails |= FailInvalid
	}
	for _, a := range args[2:] {
		o.fails |= a.fails
	}
	return o
}

// jsonRead returns the model of json_value, json_query, or json_exists:
// read says what each gives from the value at the path, which is nil when
// the path does not match.
func jsonRead(t types.Type, read func(n *jnode) Value) exprFunc {
	return func(ev *evaluator, args []syntax.Expr, _ types.Type) (outcome, error) {
		xs, err := ev.jsonArgs(args, 2)
		if err != nil {
			return outcome{}, err
		}
		return withPath(t, xs, func(doc *jnode, steps []jstep, _ []Value) outcome {
			n, ok := doc.find(steps)
			if !ok {
				n = nil
			}
			return give(read(n), t)
		}), nil
	}
}

// jsonValueOf, jsonQueryOf, and jsonExistsOf are what json_value,
// json_query, and json_exists give from the value n at a path, or from nil
// when the path does not match.
func jsonValueOf(n *jnode) Value {
	if n == nil {
		return history.NullValue()
	}
	s, ok := n.scalarText()
	if !ok {
		return history.NullValue()
	}
	return history.StringValue(s)
}

func jsonQueryOf(n *jnode) Value {
	if n == nil {
		return history.NullValue()
	}
	return history.JSONValue(n.text())
}

func jsonExistsOf(n *jnode) Value { return history.BoolValue(n != nil) }

// jsonKey returns the outcome of doc->'k' or doc->>'k', with text: the value
// of the key k of the object doc, as json_query or json_value gives it.
func jsonKey(doc outcome, key string, text bool) outcome {
	t, read := jsonType, jsonQueryOf
	if text {
		t, read = stringType, jsonValueOf
	}
	return strict(t, history.NullValue(), []outcome{doc}, func(vs []Value) outcome {
		n, err := parseJSON(*vs[0].JSON)
		if err != nil {
			panic("harness: a JSON value that does not parse: " + err.Error())
		}
		if at := n.member(key); at >= 0 {
			return give(read(n.vals[at]), t)
		}
		return give(history.NullValue(), t)
	})
}

// jsonSetFunc is json_set(doc, path, value).
func jsonSetFunc(ev *evaluator, args []syntax.Expr, _ types.Type) (outcome, error) {
	xs, err := ev.jsonArgs(args, 3)
	if err != nil {
		return outcome{}, err
	}
	var jerr error
	o := withPath(jsonType, xs, func(doc *jnode, steps []jstep, vs []Value) outcome {
		v, err := jsonOf(vs[0])
		if err != nil {
			jerr = err
			return outcome{}
		}
		out, ok := setPath(doc, steps, v)
		if !ok {
			return fail(jsonType, FailInvalid)
		}
		return give(history.JSONValue(out.text()), jsonType)
	})
	return o, jerr
}

// jsonRemoveFunc is json_remove(doc, path). The path $ alone fails.
func jsonRemoveFunc(ev *evaluator, args []syntax.Expr, _ types.Type) (outcome, error) {
	xs, err := ev.jsonArgs(args, 2)
	if err != nil {
		return outcome{}, err
	}
	return withPath(jsonType, xs, func(doc *jnode, steps []jstep, _ []Value) outcome {
		if len(steps) == 0 {
			return fail(jsonType, FailInvalid)
		}
		return give(history.JSONValue(removePath(doc, steps).text()), jsonType)
	}), nil
}

// jsonContainsFunc is json_contains(doc, candidate).
func jsonContainsFunc(ev *evaluator, args []syntax.Expr, _ types.Type) (outcome, error) {
	if len(args) != 2 {
		return outcome{}, NotRunForm("json_contains with %d arguments", len(args))
	}
	xs := make([]outcome, 2)
	for i, a := range args {
		var err error
		if xs[i], err = ev.eval(a, jsonType); err != nil {
			return outcome{}, err
		}
		if k := xs[i].t.Kind(); k != types.JSON && k != 0 {
			return outcome{}, NotRunForm("json_contains of %s", xs[i].t)
		}
	}
	return strict(boolType, history.NullValue(), xs, func(vs []Value) outcome {
		doc, err := parseJSON(*vs[0].JSON)
		if err != nil {
			panic("harness: " + err.Error())
		}
		cand, err := parseJSON(*vs[1].JSON)
		if err != nil {
			panic("harness: " + err.Error())
		}
		return give(history.BoolValue(contains(doc, cand)), boolType)
	}), nil
}

// jsonBuildFunc returns the model of json_object(k1, v1, ...), with object,
// or of json_array(v1, ...). Each argument is needed. A NULL key and a key
// two times fail.
func jsonBuildFunc(object bool) exprFunc {
	return func(ev *evaluator, args []syntax.Expr, _ types.Type) (outcome, error) {
		if object && len(args)%2 != 0 {
			return outcome{}, NotRunForm("json_object with %d arguments", len(args))
		}
		out := outcome{t: jsonType, ok: true}
		vs := make([]Value, len(args))
		for i, a := range args {
			want := types.Type{}
			if object && i%2 == 0 {
				want = stringType
			}
			o, err := ev.eval(a, want)
			if err != nil {
				return outcome{}, err
			}
			out.fails |= o.fails
			out.ok = out.ok && o.ok
			vs[i] = o.v
		}
		// A NULL key or a key two times fails, whichever argument the
		// server evaluates first.
		keys := map[string]bool{}
		for i := 0; object && i < len(vs); i += 2 {
			switch {
			case vs[i].IsNull():
				out.ok, out.fails = false, out.fails|FailInvalid
			case vs[i].String != nil && keys[*vs[i].String]:
				out.ok, out.fails = false, out.fails|FailInvalid
			case vs[i].String != nil:
				keys[*vs[i].String] = true
			}
		}
		if !out.ok {
			return out, nil
		}
		n := &jnode{kind: '['}
		if object {
			n.kind = '{'
		}
		for i := 0; i < len(vs); i++ {
			if object {
				n.keys = append(n.keys, *vs[i].String)
				i++
			}
			v, err := jsonOf(vs[i])
			if err != nil {
				return outcome{}, err
			}
			n.vals = append(n.vals, v)
		}
		out.v = history.JSONValue(n.text())
		return out, nil
	}
}

// jsonStep returns the outcome of x->y or x->>y, whose right operand is a
// string literal: the key.
func (ev *evaluator) jsonStep(x outcome, s syntax.Step) (outcome, error) {
	lit, ok := s.Y.(*syntax.Literal)
	if !ok || lit.Kind != syntax.LiteralString {
		return outcome{}, NotRunForm("a right operand of -> that is not a string literal")
	}
	if k := x.t.Kind(); k != types.JSON && k != 0 {
		return outcome{}, NotRunForm("-> of %s", x.t)
	}
	return jsonKey(x, lit.Text.Raw(), s.Op == syntax.OpJSONText), nil
}
