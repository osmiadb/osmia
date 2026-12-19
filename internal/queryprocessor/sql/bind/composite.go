package bind

import (
	"cmp"
	"fmt"
	"hash/maphash"
	"slices"
	"sort"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/functions"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// The parts of the values of an Array, a Struct, and a Map: the subscript
// [i] of an Array and [k] of a Map, the fields of a Struct, and the
// functions of the arrays and of the Maps.
//
// Where a part has no value, such as a missing key or a field of a NULL
// Struct, the part is NULL, also when it is an Array or a Map. NULL alone
// has NULL parts.

// orNone returns the type of a value of the type t, or of NULL: Nullable(t),
// and t for a Nullable type. A type with a part without a type, of a
// parameter, stays t, as Nullable takes only whole types.
func orNone(t types.Type) types.Type {
	if t.Complete() && !t.Nullable() {
		t, _ = types.NullableOf(t)
	}
	return t
}

// indexRule returns the rule of the postfix operator []: [i] of an Array,
// and [k] of a Map.
func indexRule() (postfixRule, error) { return index, nil }

// index checks the step s, [i] or [k], after a value of the type t.
func index(b binder, t types.Type, s syntax.Step, sc *scope) (foldStep, types.Type, error) {
	// The other kinds have no [].
	switch t.Kind() {
	case types.Array:
		return b.element(t, s, sc)
	case types.Map:
		return b.entry(t, s, sc)
	case 0:
		y, err := b.compile(s.Y, sc)
		if err != nil {
			return foldStep{}, types.Type{}, err
		}
		return foldStep{y: y, apply: func(types.Value, types.Value, *Env) (types.Value, error) { return types.Null(), nil }}, types.Type{}, nil
	case types.Bool, types.Int64, types.Uint64, types.Decimal, types.Float64,
		types.String, types.Bytes, types.UUID, types.Timestamp, types.Date,
		types.Interval, types.JSON, types.Struct, types.Nominal:
	}
	return foldStep{}, types.Type{}, mismatch(s.At, dberr.Sprintf("the operator [] takes an Array or a Map, and its operand has the type %s", dberr.IdentOf(t)))
}

// element checks the subscript [i] of an Array of the type t. i is an
// INT64, and counts from 1. A NULL Array and a NULL i give NULL, before the
// check of the range of i.
func (b binder) element(t types.Type, s syntax.Step, sc *scope) (foldStep, types.Type, error) {
	i, err := b.compileAs(s.Y, sc, expect{t: types.Of(types.Int64)})
	if err != nil {
		return foldStep{}, types.Type{}, err
	}
	if !isNull(i.typ) && i.typ.Kind() != types.Int64 {
		return foldStep{}, types.Type{}, mismatch(s.Y.Pos(), dberr.Sprintf("the subscript of an Array has the type %s, and this subscript has the type %s", dberr.IdentOf(types.Of(types.Int64)), dberr.IdentOf(i.typ)))
	}
	typ := t.Elem()
	if t.Nullable() || i.typ.Nullable() || isNull(i.typ) {
		typ = orNone(typ)
	}
	at := s.At
	return foldStep{y: i, apply: func(v, w types.Value, _ *Env) (types.Value, error) {
		if v.IsNull() || w.IsNull() {
			return types.Null(), nil
		}
		elems := v.Elems()
		if n := w.AsInt64(); n >= 1 && n <= int64(len(elems)) {
			return elems[n-1], nil
		}
		return types.Value{}, dberr.New(reasons.ValueOutOfRange, fmt.Sprintf("the subscript of the [] at the offset %d is out of the range of the Array; a subscript is from 1 to the number of the elements", at))
	}}, typ, nil
}

// entry checks the key [k] of a Map of the type t. k has the type of the
// keys. A missing key, a NULL Map, and a NULL k give NULL.
func (b binder) entry(t types.Type, s syntax.Step, sc *scope) (foldStep, types.Type, error) {
	// k is compared with the keys and is not stored, so a number keeps its
	// own digits, as in a comparison.
	k, err := b.compileAs(s.Y, sc, expect{t: t.Key(), compare: true})
	if err != nil {
		return foldStep{}, types.Type{}, err
	}
	if !isNull(k.typ) && !alike(t.Key(), k.typ) {
		return foldStep{}, types.Type{}, mismatch(s.Y.Pos(), dberr.Sprintf("the key has the type %s, and the Map has keys of the type %s", dberr.IdentOf(k.typ), dberr.IdentOf(t.Key())))
	}
	typ := orNone(t.Value())
	return foldStep{y: k, apply: func(v, w types.Value, _ *Env) (types.Value, error) {
		if !v.IsNull() && !w.IsNull() {
			if i, ok := findKey(v, w); ok {
				_, value := v.Entry(i)
				return value, nil
			}
		}
		return types.Null(), nil
	}}, typ, nil
}

// findKey returns the index of the entry of the Map m whose key is k, and
// whether m has the key. It searches the entries, which are in the order of
// their keys.
func findKey(m, k types.Value) (int, bool) {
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

// fieldRule is the rule of the postfix operator .name: the field of a
// Struct.
func fieldRule(_ binder, t types.Type, s syntax.Step, _ *scope) (foldStep, types.Type, error) {
	read, typ, err := field(t, s.Name)
	if err != nil {
		return foldStep{}, types.Type{}, err
	}
	return foldStep{apply: func(v, _ types.Value, _ *Env) (types.Value, error) { return read(v), nil }}, typ, nil
}

// field returns the function that reads the field name from a value of the
// type t, a Struct, and the type of the field. A field of a Nullable Struct
// has the type that orNone gives, and a NULL Struct gives NULL. The field
// of NULL alone is NULL alone. A name that the type
// does not have fails with TYPE_MISMATCH: a field is a part of the type,
// not an object of the catalog.
func field(t types.Type, name *syntax.Ident) (func(types.Value) types.Value, types.Type, error) {
	// The other kinds have no field.
	switch t.Kind() {
	case 0:
		return func(types.Value) types.Value { return types.Null() }, types.Type{}, nil
	case types.Struct:
	case types.Bool, types.Int64, types.Uint64, types.Decimal, types.Float64,
		types.String, types.Bytes, types.UUID, types.Timestamp, types.Date,
		types.Interval, types.JSON, types.Array, types.Map, types.Nominal:
		return nil, types.Type{}, mismatch(name.At, dberr.Sprintf("the operator . takes a Struct, and its operand has the type %s", dberr.IdentOf(t)))
	}
	for i, f := range t.Fields() {
		if f.Name != name.Name {
			continue
		}
		typ := f.Type
		if t.Nullable() {
			typ = orNone(typ)
		}
		return func(v types.Value) types.Value {
			if v.IsNull() {
				return types.Null()
			}
			return v.Fields()[i]
		}, typ, nil
	}
	return nil, types.Type{}, mismatch(name.At, dberr.Sprintf("the type %s has no field %s", dberr.IdentOf(t), dberr.IdentOf(name)))
}

// LengthArray is the kernel of length(arr): the number of the elements of
// the Array arr.
func (scalars) LengthArray(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		return c.expr(func(vs argValues, _ *Env) (types.Value, error) {
			return types.Int64Value(int64(len(vs[0].Elems()))), nil
		})
	}
}

// LengthMap is the kernel of length(m): the number of the keys of the Map
// m.
func (scalars) LengthMap(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		return c.expr(func(vs argValues, _ *Env) (types.Value, error) {
			return types.Int64Value(int64(vs[0].Entries())), nil
		})
	}
}

// MapContainsKey is the kernel of map_contains_key(m, k): whether the Map m
// has the key k.
func (scalars) MapContainsKey(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		return c.expr(func(vs argValues, _ *Env) (types.Value, error) {
			_, ok := findKey(vs[0], vs[1])
			return types.BoolValue(ok), nil
		})
	}
}

// MapKeys is the kernel of map_keys(m): the keys of the Map m, in their
// order.
func (scalars) MapKeys(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		return c.expr(func(vs argValues, env *Env) (types.Value, error) {
			m := vs[0]
			if err := env.Step(m.Entries()); err != nil {
				return types.Value{}, err
			}
			keys := make([]types.Value, m.Entries())
			for i := range keys {
				keys[i], _ = m.Entry(i)
			}
			out := types.ArrayValue(keys)
			if err := checkComputed(account.ValueMemorySize(out), dberr.Sprintf("the function map_keys"), c.at); err != nil {
				return types.Value{}, err
			}
			return out, nil
		})
	}
}

// The functions has, has_any, and has_all find a value in an Array as the
// operator = does: an element matches when = gives TRUE, and not when it
// gives FALSE or UNKNOWN, such as for a Struct with a NULL field. So they
// give TRUE or FALSE for two arrays and a value that are not NULL, and NOT
// has(...) keeps the elements that a match leaves out. They return NULL
// only for a NULL argument. Their arguments are checked as the operands of a
// comparison: the argument of the lower rank first.

// Has is the kernel of has(arr, x): whether the Array arr has the value x.
// The call has HasForm with HasElem, which narrows the read of a multi-valued
// index.
func (scalars) Has(functions.Signature) scalarKernel {
	return func(c *call) (*Expr, error) {
		return c.formed(HasElem, func(vs argValues, env *Env) (types.Value, error) {
			a, y := vs[0], vs[1]
			if err := env.Step(a.Len() + y.Len()); err != nil {
				return types.Value{}, err
			}
			return types.BoolValue(slices.ContainsFunc(a.Elems(), func(v types.Value) bool { return types.Eq(v, y) == types.True })), nil
		})
	}
}

// HasAny is the kernel of has_any(arr, xs): whether the Array arr has one of
// the elements of the Array xs. It is FALSE for an empty xs.
func (scalars) HasAny(functions.Signature) scalarKernel { return hasSomeOf(false) }

// HasAll is the kernel of has_all(arr, xs): whether the Array arr has every
// element of the Array xs. It is TRUE for an empty xs.
func (scalars) HasAll(functions.Signature) scalarKernel { return hasSomeOf(true) }

// hasSomeOf returns the kernel of has_all when all is true, and of has_any
// otherwise. The call has HasForm with HasAll or HasAny.
func hasSomeOf(all bool) scalarKernel {
	kind := HasAny
	if all {
		kind = HasAll
	}
	return func(c *call) (*Expr, error) {
		return c.formed(kind, func(vs argValues, env *Env) (types.Value, error) {
			a, ys := vs[0], vs[1]
			if err := env.Step(a.Len() + ys.Len()); err != nil {
				return types.Value{}, err
			}
			has, err := hasSome(a.Elems(), ys.Elems(), all, env)
			if err != nil {
				return types.Value{}, err
			}
			return types.BoolValue(has), nil
		})
	}
}

// hasSome reports whether vs has every value of ys, when all is true, or
// one of them. It finds each value of ys among vs by its hash, so that its
// time grows with the sum of the lengths, and not with their product, unless
// many values have one hash. It counts each comparison in the account of
// env, and stops with its error.
func hasSome(vs, ys []types.Value, all bool, env *Env) (bool, error) {
	if len(ys) == 0 {
		return all, nil
	}
	ix := indexValues(vs)
	for _, y := range ys {
		has, err := ix.has(y, env)
		if err != nil {
			return false, err
		}
		if has != all {
			return !all, nil
		}
	}
	return all, nil
}

// hashSeed is the seed of the hashes of valueIndex. The seed changes only
// the time of a lookup, and not its result.
var hashSeed = maphash.MakeSeed()

// valueIndex finds a value in a list of values: it holds the hash of each
// value with its position, in the order of the hashes, and compares a value
// only with the values of its hash.
type valueIndex struct {
	values []types.Value
	hashes []hashedValue
}

// hashedValue is the hash of the value at the position at of a list.
type hashedValue struct {
	hash uint64
	at   int
}

// indexValues returns the index of the values vs.
func indexValues(vs []types.Value) valueIndex {
	hashes := make([]hashedValue, len(vs))
	for i, v := range vs {
		hashes[i] = hashedValue{hash: hashOf(v), at: i}
	}
	slices.SortFunc(hashes, func(a, b hashedValue) int { return cmp.Compare(a.hash, b.hash) })
	return valueIndex{values: vs, hashes: hashes}
}

// has reports whether the index has a value that the operator = finds
// equal to y: types.Eq gives TRUE. A value that Eq finds TRUE is also one
// that types.Equal finds equal, so it has the hash of y. It counts each comparison in the account of env, and stops with its
// error: values that have one hash, such as Structs that differ only in a
// JSON field, which writes no hash of its content, make a long loop.
func (ix valueIndex) has(y types.Value, env *Env) (bool, error) {
	h := hashOf(y)
	i, _ := slices.BinarySearchFunc(ix.hashes, h, func(e hashedValue, h uint64) int { return cmp.Compare(e.hash, h) })
	for ; i < len(ix.hashes) && ix.hashes[i].hash == h; i++ {
		if err := env.Work.Pass(y.Len()); err != nil {
			return false, err
		}
		if types.Eq(ix.values[ix.hashes[i].at], y) == types.True {
			return true, nil
		}
	}
	return false, nil
}

// hashOf returns the hash of v.
func hashOf(v types.Value) uint64 {
	var h maphash.Hash
	h.SetSeed(hashSeed)
	types.WriteHash(&h, v)
	return h.Sum64()
}
