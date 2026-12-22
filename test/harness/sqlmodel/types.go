package sqlmodel

import (
	"bytes"
	"cmp"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/sqltypes"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/jsonvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
	"github.com/osmiadb/osmia/test/harness/history"
)

// The model computes the values that the statements of the load write and
// read with the functions of this file, from the rules of the types, and not
// with the code of the server that binds, runs, encodes, and decodes them. So
// a fault of that code gives other values than the model expects. The
// functions read and write the text forms of the types with the packages of
// the values, which have their own tests against outside references.
//
//   - ParamValue returns the value that a statement sees for a parameter:
//     the server makes a FLOAT64 of -0 into 0, cuts a TIMESTAMP to whole
//     microseconds toward the past, and puts the entries of a Map in the
//     order of their keys.
//   - StoreValue returns the value that a column of a type holds after a
//     write of a value: a DECIMAL has as many digits after the point as the
//     scale of the type. It fails on what a write refuses: NULL where the
//     type allows none, also in a field of a Struct, and a DECIMAL with more
//     digits than the type holds.
//   - CompareValues orders two values of a type that has an order, as the
//     rules of the types say: FALSE before TRUE, numbers by their values,
//     STRING and BYTES by their bytes, UUID as a 128-bit unsigned integer,
//     and TIMESTAMP, DATE, and INTERVAL by time.

// The range of DATE in days from the Unix epoch.
const (
	minDateDay = -719162
	maxDateDay = 2932896
)

// The range of TIMESTAMP.
var (
	minTimestamp = time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC)
	maxTimestamp = time.Date(9999, 12, 31, 23, 59, 59, 999999000, time.UTC)
)

// ParamValue returns the value that a statement sees for the parameter v. It
// fails on a value that the server refuses as a parameter.
func ParamValue(v Value) (Value, error) {
	if v.Members() != 1 {
		return Value{}, errValueForm
	}
	typ, ok := KindOf(v).SQLType()
	if !ok {
		return v, nil
	}
	// The other kinds reach the statement as they are.
	same := func() (Value, error) { return v, nil }
	return typ.Match(sqltypes.Cases[func() (Value, error)]{
		Bool:   same,
		Int64:  same,
		Uint64: same,
		Decimal: func() (Value, error) {
			d, err := decimal.Parse(*v.Decimal)
			if err != nil {
				return Value{}, fmt.Errorf("a DECIMAL: %w", err)
			}
			return history.DecimalValue(d.Format(d.Scale())), nil
		},
		Float64: func() (Value, error) {
			f := *v.Float64
			if math.IsNaN(f) || math.IsInf(f, 0) {
				return Value{}, errors.New("a FLOAT64 is NaN or an infinity")
			}
			if f == 0 {
				// -0 is 0.
				f = 0
			}
			return history.Float64Value(f), nil
		},
		String: same,
		Bytes: func() (Value, error) {
			b, err := hex.DecodeString(*v.Bytes)
			if err != nil {
				return Value{}, fmt.Errorf("a BYTES is not in hexadecimal: %w", err)
			}
			return history.BytesValue(b), nil
		},
		Uuid: func() (Value, error) {
			u, err := uuidvalue.Parse(*v.UUID)
			if err != nil {
				return Value{}, err
			}
			return history.UUIDValue(u.String()), nil
		},
		Timestamp: func() (Value, error) {
			t, err := history.ParseTimestamp(*v.Timestamp)
			if err != nil {
				return Value{}, err
			}
			// Truncate rounds down from the zero time, which is a whole second
			// of the Unix time, so it cuts toward the past.
			t = t.Truncate(time.Microsecond)
			if t.Before(minTimestamp) || t.After(maxTimestamp) {
				return Value{}, errors.New("a TIMESTAMP is outside the range of TIMESTAMP")
			}
			return history.TimestampValue(t.Unix(), int32(t.Nanosecond())), nil
		},
		Date: func() (Value, error) {
			d, err := timeval.ParseDate(*v.Date)
			if err != nil {
				return Value{}, err
			}
			return DateValue(d), nil
		},
		Interval: func() (Value, error) {
			iv, err := timeval.ParseInterval(*v.Interval)
			if err != nil {
				return Value{}, err
			}
			return IntervalValue(iv), nil
		},
		Json: func() (Value, error) {
			doc, err := jsonvalue.Parse(*v.JSON)
			if err != nil {
				return Value{}, err
			}
			return history.JSONValue(doc.Text()), nil
		},
		Array: func() (Value, error) {
			elems, err := ParamValues(*v.Array, "an element of an Array")
			if err != nil {
				return Value{}, err
			}
			return history.ArrayValue(elems...), nil
		},
		Struct: func() (Value, error) {
			fields := make([]Value, len(*v.Struct))
			for i, f := range *v.Struct {
				var err error
				if fields[i], err = ParamValue(f); err != nil {
					return Value{}, err
				}
			}
			return history.StructValue(fields...), nil
		},
		Map: func() (Value, error) {
			return paramMap(*v.Map)
		},
	})()
}

// ParamValues returns the values that a statement sees for vs, which are
// not NULL. of names a value of vs in a message.
func ParamValues(vs []Value, of string) ([]Value, error) {
	out := make([]Value, len(vs))
	for i, v := range vs {
		var err error
		if out[i], err = ParamValue(v); err != nil {
			return nil, err
		}
		if out[i].IsNull() {
			return nil, fmt.Errorf("%s is NULL", of)
		}
	}
	return out, nil
}

// paramMap returns the Map that a statement sees for the entries: in the
// order of their keys. It fails when two keys are equal, or have different
// kinds or a kind without an order, and on a key or a value that is NULL.
func paramMap(entries []MapEntry) (Value, error) {
	keys := make([]Value, len(entries))
	values := make([]Value, len(entries))
	for i, e := range entries {
		keys[i], values[i] = e.Key, e.Value
	}
	keys, err := ParamValues(keys, "a key of a Map")
	if err != nil {
		return Value{}, err
	}
	if values, err = ParamValues(values, "a value of a Map"); err != nil {
		return Value{}, err
	}
	out := make([]MapEntry, len(entries))
	for i := range out {
		out[i] = MapEntry{Key: keys[i], Value: values[i]}
	}
	var cerr error
	slices.SortStableFunc(out, func(a, b MapEntry) int {
		c, err := CompareValues(a.Key, b.Key)
		cerr = cmp.Or(cerr, err)
		return c
	})
	if cerr != nil {
		return Value{}, fmt.Errorf("the keys of a Map: %w", cerr)
	}
	for i := 1; i < len(out); i++ {
		if c, _ := CompareValues(out[i-1].Key, out[i].Key); c == 0 {
			return Value{}, errors.New("a Map has a key two times")
		}
	}
	return history.MapValue(out...), nil
}

// StoreValue returns the value that a place of the type t, such as a
// column, holds after a write of v, a value that ParamValue or the
// evaluation of an expression returned.
func StoreValue(v Value, t types.Type) (Value, error) {
	t = t.ValueType()
	if v.IsNull() {
		if !t.Nullable() {
			return Value{}, &storeError{fail: FailNotNull, msg: fmt.Sprintf("NULL in a place of the type %s, which does not allow NULL", t)}
		}
		return v, nil
	}
	if KindOf(v) != t.Kind() {
		return Value{}, &storeError{fail: FailType, msg: fmt.Sprintf("a value of the kind %s in a place of the type %s", KindOf(v), t)}
	}
	typ, ok := t.Kind().SQLType()
	if !ok {
		return v, nil
	}
	// The values of the other kinds stay as they are.
	same := func() (Value, error) { return v, nil }
	return typ.Match(sqltypes.Cases[func() (Value, error)]{
		Bool:   same,
		Int64:  same,
		Uint64: same,
		Decimal: func() (Value, error) {
			d, err := decimal.Parse(*v.Decimal)
			if err != nil {
				return Value{}, fmt.Errorf("a DECIMAL: %w", err)
			}
			if !d.FitsIn(t.Precision(), t.Scale()) {
				return Value{}, &storeError{fail: FailRange, msg: fmt.Sprintf("a DECIMAL has more digits than the type %s holds", t)}
			}
			return history.DecimalValue(d.Format(t.Scale())), nil
		},
		Float64:   same,
		String:    same,
		Bytes:     same,
		Uuid:      same,
		Timestamp: same,
		Date:      same,
		Interval:  same,
		Json:      same,
		Array: func() (Value, error) {
			elems := make([]Value, len(*v.Array))
			for i, e := range *v.Array {
				var err error
				if elems[i], err = StoreValue(e, t.Elem()); err != nil {
					return Value{}, err
				}
			}
			return history.ArrayValue(elems...), nil
		},
		Struct: func() (Value, error) {
			fields := t.Fields()
			if len(*v.Struct) != len(fields) {
				return Value{}, &storeError{fail: FailType, msg: fmt.Sprintf("a Struct has %d fields in a place of the type %s", len(*v.Struct), t)}
			}
			out := make([]Value, len(fields))
			for i, f := range *v.Struct {
				var err error
				if out[i], err = StoreValue(f, fields[i].Type); err != nil {
					return Value{}, fmt.Errorf("the field %s: %w", fields[i].Name, err)
				}
			}
			return history.StructValue(out...), nil
		},
		Map: func() (Value, error) {
			out := make([]MapEntry, len(*v.Map))
			for i, e := range *v.Map {
				key, err := StoreValue(e.Key, t.Key())
				if err != nil {
					return Value{}, err
				}
				value, err := StoreValue(e.Value, t.Value())
				if err != nil {
					return Value{}, err
				}
				out[i] = MapEntry{Key: key, Value: value}
			}
			return history.MapValue(out...), nil
		},
	})()
}

// StoredParam returns the value that a place of the type t holds after a
// write of the parameter v.
func StoredParam(v Value, t types.Type) (Value, error) {
	p, err := ParamValue(v)
	if err != nil {
		return Value{}, err
	}
	return StoreValue(p, t)
}

// CompareValues returns the order of a and b, two values of one kind with
// an order that are not NULL. It fails on other values.
func CompareValues(a, b Value) (int, error) {
	k := KindOf(a)
	if k == 0 || k != KindOf(b) {
		return 0, fmt.Errorf("the values of the kinds %s and %s have no order", k, KindOf(b))
	}
	typ, _ := k.SQLType()
	return compareKernels.Get(typ)(a, b)
}

// compareKernels holds the order of two values of each type. It fails for
// a type without an order.
var compareKernels = sqltypes.NewTable(sqltypes.Cases[func(a, b Value) (int, error)]{
	Bool: func(a, b Value) (int, error) {
		return cmp.Compare(boolInt(*a.Bool), boolInt(*b.Bool)), nil
	},
	Int64: func(a, b Value) (int, error) {
		return cmp.Compare(*a.Int64, *b.Int64), nil
	},
	Uint64: func(a, b Value) (int, error) {
		return cmp.Compare(*a.Uint64, *b.Uint64), nil
	},
	Decimal: func(a, b Value) (int, error) {
		x, err := decimal.Parse(*a.Decimal)
		if err != nil {
			return 0, err
		}
		y, err := decimal.Parse(*b.Decimal)
		if err != nil {
			return 0, err
		}
		return x.Compare(y), nil
	},
	Float64: func(a, b Value) (int, error) {
		return cmp.Compare(*a.Float64, *b.Float64), nil
	},
	String: func(a, b Value) (int, error) {
		return strings.Compare(*a.String, *b.String), nil
	},
	Bytes: func(a, b Value) (int, error) {
		x, err := hex.DecodeString(*a.Bytes)
		if err != nil {
			return 0, err
		}
		y, err := hex.DecodeString(*b.Bytes)
		if err != nil {
			return 0, err
		}
		return bytes.Compare(x, y), nil
	},
	Uuid: func(a, b Value) (int, error) {
		x, err := uuidvalue.Parse(*a.UUID)
		if err != nil {
			return 0, err
		}
		y, err := uuidvalue.Parse(*b.UUID)
		if err != nil {
			return 0, err
		}
		return bytes.Compare(x[:], y[:]), nil
	},
	Timestamp: func(a, b Value) (int, error) {
		x, err := history.ParseTimestamp(*a.Timestamp)
		if err != nil {
			return 0, err
		}
		y, err := history.ParseTimestamp(*b.Timestamp)
		if err != nil {
			return 0, err
		}
		return x.Compare(y), nil
	},
	Date: func(a, b Value) (int, error) {
		x, err := timeval.ParseDate(*a.Date)
		if err != nil {
			return 0, err
		}
		y, err := timeval.ParseDate(*b.Date)
		if err != nil {
			return 0, err
		}
		return cmp.Compare(x.Days(), y.Days()), nil
	},
	Interval: func(a, b Value) (int, error) {
		x, err := timeval.ParseInterval(*a.Interval)
		if err != nil {
			return 0, err
		}
		y, err := timeval.ParseInterval(*b.Interval)
		if err != nil {
			return 0, err
		}
		return cmp.Compare(x.Micros(), y.Micros()), nil
	},
	Json:   noOrder,
	Array:  noOrder,
	Struct: noOrder,
	Map:    noOrder,
})

// noOrder is the order of two values of a type without an order: an error.
func noOrder(a, _ Value) (int, error) {
	return 0, fmt.Errorf("the values of the kind %s have no order", KindOf(a))
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// ValueOf returns v, a value of the type t that the decoding of a row of the
// Table / State layer gave, as a value of the harness.
func ValueOf(v types.Value, t types.Type) (Value, error) {
	t = t.ValueType()
	if v.IsNull() {
		return history.NullValue(), nil
	}
	if v.Kind() != t.Kind() {
		return Value{}, fmt.Errorf("a value of the kind %s in a place of the type %s", v.Kind(), t)
	}
	typ, ok := v.Kind().SQLType()
	if !ok {
		return Value{}, fmt.Errorf("a value of the kind %s, which no type has", v.Kind())
	}
	// A value has the kind of the values of its type: a REF has the kind of
	// its key.
	return typ.Match(sqltypes.Cases[func() (Value, error)]{
		Bool: func() (Value, error) {
			return history.BoolValue(v.AsBool()), nil
		},
		Int64: func() (Value, error) {
			return history.Int64Value(v.AsInt64()), nil
		},
		Uint64: func() (Value, error) {
			return history.Uint64Value(v.AsUint64()), nil
		},
		Decimal: func() (Value, error) {
			d := v.AsDecimal()
			return history.DecimalValue(d.Format(max(t.Scale(), d.Scale()))), nil
		},
		Float64: func() (Value, error) {
			return history.Float64Value(v.AsFloat64()), nil
		},
		String: func() (Value, error) {
			return history.StringValue(v.AsString()), nil
		},
		Bytes: func() (Value, error) {
			return history.BytesValue([]byte(v.AsBytes())), nil
		},
		Uuid: func() (Value, error) {
			return history.UUIDValue(v.AsUUID().String()), nil
		},
		Timestamp: func() (Value, error) {
			sec, nsec := v.AsTimestamp().Unix()
			return history.TimestampValue(sec, nsec), nil
		},
		Date: func() (Value, error) {
			return DateValue(v.AsDate()), nil
		},
		Interval: func() (Value, error) {
			return IntervalValue(v.AsInterval()), nil
		},
		Json: func() (Value, error) {
			return history.JSONValue(v.AsJSON()), nil
		},
		Array: func() (Value, error) {
			elems := make([]Value, len(v.Elems()))
			for i, e := range v.Elems() {
				var err error
				if elems[i], err = ValueOf(e, t.Elem()); err != nil {
					return Value{}, err
				}
			}
			return history.ArrayValue(elems...), nil
		},
		Struct: func() (Value, error) {
			fields := t.Fields()
			if len(v.Fields()) != len(fields) {
				return Value{}, fmt.Errorf("a Struct has %d fields in a place of the type %s", len(v.Fields()), t)
			}
			out := make([]Value, len(fields))
			for i, f := range v.Fields() {
				var err error
				if out[i], err = ValueOf(f, fields[i].Type); err != nil {
					return Value{}, err
				}
			}
			return history.StructValue(out...), nil
		},
		Map: func() (Value, error) {
			entries := make([]MapEntry, v.Entries())
			for i := range entries {
				k, x := v.Entry(i)
				key, err := ValueOf(k, t.Key())
				if err != nil {
					return Value{}, err
				}
				value, err := ValueOf(x, t.Value())
				if err != nil {
					return Value{}, err
				}
				entries[i] = MapEntry{Key: key, Value: value}
			}
			return history.MapValue(entries...), nil
		},
	})()
}

// TenantTypeName is the name of the tenant type of every load that names one
// tenant type, and TenantType its object ID: the first object that a load
// creates.
const (
	TenantTypeName        = "h_tenant"
	TenantType     uint64 = uint64(catalog.PublicID) + 1
)

// TenantTypeDef is a tenant type of the loads: its name and the kind of its
// base type.
type TenantTypeDef struct {
	Name string
	Base types.Kind
}

// TenantTypes are the tenant types of the loads, in the order of their
// object IDs: tenant type i has the object ID TenantType + i. h_tenant is
// the tenant type of every load that names one tenant type. The load of the
// tenant types (tenantTypeCreateSteps) creates the others right after it,
// so that their object IDs follow. The other types reach every base type
// of a tenant type, and the tenant IDs of the load give the same text in
// several of them, such as 42, which are different tenants.
var TenantTypes = []TenantTypeDef{
	{Name: TenantTypeName, Base: types.String},
	{Name: "h_org", Base: types.String},
	{Name: "h_acct", Base: types.Int64},
	{Name: "h_member", Base: types.Uint64},
	{Name: "h_dev", Base: types.UUID},
}

// TenantRefSep separates the name of a tenant type from a tenant ID in the
// text of a tenant (TenantRef). No tenant ID has it.
const TenantRefSep = "/"

// TenantLayout maps TenantTypes to their catalog object IDs. Its zero value
// is DefaultTenantLayout (unauthenticated instances starting at TenantType).
type TenantLayout struct {
	authBootstrapped bool
}

// DefaultTenantLayout returns the layout for an instance without auth
// bootstrap (h_tenant at TenantType).
func DefaultTenantLayout() TenantLayout { return TenantLayout{} }

// AuthTenantLayout returns the layout for an instance bootstrapped with auth
// enabled, where the reserved admin token occupies TenantType and h_tenant
// starts at TenantType + 1.
func AuthTenantLayout() TenantLayout { return TenantLayout{authBootstrapped: true} }

// TenantLayoutFor returns AuthTenantLayout when authBootstrapped is true and
// DefaultTenantLayout otherwise.
func TenantLayoutFor(authBootstrapped bool) TenantLayout {
	return TenantLayout{authBootstrapped: authBootstrapped}
}

// Base returns the catalog object ID of h_tenant under l.
func (l TenantLayout) Base() uint64 {
	if l.authBootstrapped {
		return TenantType + 1
	}
	return TenantType
}

// PrimaryTypeID returns the TenantTypeID of h_tenant under l.
func (l TenantLayout) PrimaryTypeID() ids.TenantTypeID {
	return ids.TenantTypeID(l.Base())
}

// AuthBootstrapped reports whether l accounts for a bootstrapped admin token.
func (l TenantLayout) AuthBootstrapped() bool { return l.authBootstrapped }

// Ref returns the tenant ref for (typeID, id) under l.
func (l TenantLayout) Ref(typeID uint64, id string) string {
	base := l.Base()
	if typeID == base {
		return id
	}
	if i := typeID - base; typeID > base && i < uint64(len(TenantTypes)) {
		return TenantTypes[i].Name + TenantRefSep + id
	}
	return fmt.Sprintf("#%d%s%s", typeID, TenantRefSep, id)
}

// SplitRef parses ref into (typeID, base kind, tenant ID) under l.
func (l TenantLayout) SplitRef(ref string) (typeID uint64, base types.Kind, id string, err error) {
	baseID := l.Base()
	name, id, found := strings.Cut(ref, TenantRefSep)
	if !found {
		return baseID, types.String, ref, nil
	}
	for i, tt := range TenantTypes {
		if tt.Name == name {
			return baseID + uint64(i), tt.Base, id, nil
		}
	}
	return 0, 0, "", fmt.Errorf("the tenant %q names no tenant type of the loads", ref)
}

// KeyOf returns the tenant key of ref under l.
func (l TenantLayout) KeyOf(ref string) (tenant.Key, error) {
	typeID, base, id, err := l.SplitRef(ref)
	if err != nil {
		return tenant.Key{}, err
	}
	return tenant.ParseOfKind(ids.TenantTypeID(typeID), base, id, "the tenant ID")
}

// TypeOf returns the object ID of the tenant type of ref under l, or 0 if
// ref does not name a load tenant type.
func (l TenantLayout) TypeOf(ref string) uint64 {
	typeID, _, _, err := l.SplitRef(ref)
	if err != nil {
		return 0
	}
	return typeID
}

// Keyspace returns the keyspace tenant of ref under l.
func (l TenantLayout) Keyspace(ref string) keyspace.Tenant {
	typeID, _, id, err := l.SplitRef(ref)
	if err != nil {
		return keyspace.ForTenant(0, ref)
	}
	return keyspace.ForTenant(ids.TenantTypeID(typeID), id)
}

// ShardOfTenant returns the shard of ref in sm under l.
func (l TenantLayout) ShardOfTenant(sm shardmap.Map, ref string) string {
	typeID, _, id, err := l.SplitRef(ref)
	if err != nil {
		return ""
	}
	return string(sm.ShardForTenant(ids.TenantTypeID(typeID), id))
}

// TenantOf returns the tenant ref of v for tenant type typeID under l.
func (l TenantLayout) TenantOf(typeID uint64, v Value) (ref string, ok bool) {
	typ, ok := KindOf(v).SQLType()
	if !ok {
		return "", false
	}
	tv, ok := tenantValues.Get(typ)(v)
	if !ok {
		return "", false
	}
	tid, err := tenant.Of(ids.TenantTypeID(typeID), tv, "")
	if err != nil {
		return "", false
	}
	id, ok := tid.Get()
	if !ok {
		return "", false
	}
	return l.Ref(typeID, id), true
}

// TenantRef returns the text by which the harness names the tenant of the
// tenant ID id of the tenant type typeID: id for h_tenant, and
// <type>/<id> for another type, so that two tenants with the same ID and
// different types have different texts. A Request names its tenant with
// it, and the checks compare the tenants of the requests, the rows, and
// the keys by it. A type that is no type of TenantTypes gives
// #<object ID>/<id>.
func TenantRef(typeID uint64, id string) string {
	return DefaultTenantLayout().Ref(typeID, id)
}

// SplitTenantRef returns the object ID of the tenant type, the kind of its
// base type, and the tenant ID of the tenant ref, which TenantRef returned.
// It fails on a ref with the name of no tenant type of TenantTypes.
func SplitTenantRef(ref string) (typeID uint64, base types.Kind, id string, err error) {
	return DefaultTenantLayout().SplitRef(ref)
}

// TenantKeyOf returns the tenant key of the tenant ref. It fails on a ref
// that SplitTenantRef does not take, and on a tenant ID that its type does
// not take.
func TenantKeyOf(ref string) (tenant.Key, error) {
	return DefaultTenantLayout().KeyOf(ref)
}

// TenantTypeOf returns the object ID of the tenant type of the tenant ref,
// or 0 for a ref that SplitTenantRef does not take.
func TenantTypeOf(ref string) uint64 {
	return DefaultTenantLayout().TypeOf(ref)
}

// TenantKeyspace returns the tenant of the keys of the tenant ref.
func TenantKeyspace(ref string) keyspace.Tenant {
	return DefaultTenantLayout().Keyspace(ref)
}

// ShardOfTenant returns the shard of the tenant ref in sm.
func ShardOfTenant(sm shardmap.Map, ref string) string {
	return DefaultTenantLayout().ShardOfTenant(sm, ref)
}

// TenantOf returns the tenant ref of v, a value of a tenant column of the
// tenant type typeID. ok is false when v holds no tenant ID.
func TenantOf(typeID uint64, v Value) (ref string, ok bool) {
	return DefaultTenantLayout().TenantOf(typeID, v)
}

// tenantValues holds the tenant ID of a value of each type. The second
// result of a function is false for a type that a tenant column cannot
// have, and for a value that is not in its text form.
var tenantValues = sqltypes.NewTable(sqltypes.Cases[func(v Value) (types.Value, bool)]{
	Bool:    noTenantID,
	Int64:   func(v Value) (types.Value, bool) { return types.Int64Value(*v.Int64), true },
	Uint64:  func(v Value) (types.Value, bool) { return types.Uint64Value(*v.Uint64), true },
	Decimal: noTenantID,
	Float64: noTenantID,
	String:  func(v Value) (types.Value, bool) { return types.StringValue(*v.String), true },
	Bytes:   noTenantID,
	Uuid: func(v Value) (types.Value, bool) {
		u, err := uuidvalue.Parse(*v.UUID)
		if err != nil {
			return types.Value{}, false
		}
		return types.UUIDValue(u), true
	},
	Timestamp: noTenantID,
	Date:      noTenantID,
	Interval:  noTenantID,
	Json:      noTenantID,
	Array:     noTenantID,
	Struct:    noTenantID,
	Map:       noTenantID,
})

// noTenantID is the tenant ID of a value of a type that a tenant column
// cannot have: none.
func noTenantID(Value) (types.Value, bool) { return types.Value{}, false }

// TypeResolver resolves a nominal type name in the namespace public to its
// descriptor.
type TypeResolver func(name string) (*catalog.NominalType, bool)

// TypeOf returns the type that a statement writes as st.
func TypeOf(st *syntax.Type) (types.Type, error) {
	return TypeOfWith(st, nil)
}

// TypeOfWith returns the type that a statement writes as st, resolving nominal
// types with resolve when non-nil.
func TypeOfWith(st *syntax.Type, resolve TypeResolver) (types.Type, error) {
	if st.Kind == syntax.TypeNullable {
		inner, err := TypeOfWith(st.Elem, resolve)
		if err != nil {
			return types.Type{}, err
		}
		return types.NullableOf(inner)
	}
	if st.Kind == syntax.TypeNamed {
		if st.Name == nil || st.Name.Name == nil {
			return types.Type{}, errors.New("a named type has no name")
		}
		if st.Name.Schema != nil && st.Name.Schema.Name != catalog.PublicName {
			return types.Type{}, fmt.Errorf("named type in namespace %s", st.Name.Schema.Name)
		}
		name := st.Name.Name.Name
		if resolve == nil {
			return types.Type{}, fmt.Errorf("named type %s without a type resolver", name)
		}
		nt, ok := resolve(name)
		if !ok || nt == nil {
			return types.Type{}, fmt.Errorf("no nominal type has the name %s", name)
		}
		return types.NominalOf(types.NominalTarget{ID: nt.ID, Schema: catalog.PublicName, Name: name, IsTenant: nt.IsTenant}, nt.Base), nil
	}
	typ, ok := sqlTypeOf(st.Kind)
	if !ok {
		return types.Type{}, fmt.Errorf("the type of the kind %d, which the check does not know", st.Kind)
	}
	// The other types have no argument and no part.
	simple := func() (types.Type, error) { return types.Of(types.KindOf(typ)), nil }
	return typ.Match(sqltypes.Cases[func() (types.Type, error)]{
		Bool:   simple,
		Int64:  simple,
		Uint64: simple,
		Decimal: func() (types.Type, error) {
			return types.DecimalOf(st.Precision, st.Scale)
		},
		Float64:   simple,
		String:    simple,
		Bytes:     simple,
		Uuid:      simple,
		Timestamp: simple,
		Date:      simple,
		Interval:  simple,
		Json:      simple,
		Array: func() (types.Type, error) {
			elem, err := TypeOfWith(st.Elem, resolve)
			if err != nil {
				return types.Type{}, err
			}
			return types.ArrayOf(elem)
		},
		Struct: func() (types.Type, error) {
			fields := make([]types.Field, len(st.Fields))
			for i, f := range st.Fields {
				t, err := TypeOfWith(f.Type, resolve)
				if err != nil {
					return types.Type{}, err
				}
				fields[i] = types.Field{Name: f.Name.Name, Type: t}
			}
			return types.StructOf(fields)
		},
		Map: func() (types.Type, error) {
			key, err := TypeOfWith(st.Key, resolve)
			if err != nil {
				return types.Type{}, err
			}
			value, err := TypeOfWith(st.Elem, resolve)
			if err != nil {
				return types.Type{}, err
			}
			return types.MapOf(key, value)
		},
	})()
}

// sqlTypeOf returns the type of the list of the types of SQL that a type of
// a statement of the kind k has, without its arguments. The second result
// is false for Nullable and for a named type, which are no type of the
// list.
func sqlTypeOf(k syntax.TypeKind) (sqltypes.Type, bool) {
	switch k {
	case syntax.TypeBool:
		return sqltypes.Bool, true
	case syntax.TypeInt64:
		return sqltypes.Int64, true
	case syntax.TypeUint64:
		return sqltypes.Uint64, true
	case syntax.TypeDecimal:
		return sqltypes.Decimal, true
	case syntax.TypeFloat64:
		return sqltypes.Float64, true
	case syntax.TypeString:
		return sqltypes.String, true
	case syntax.TypeBytes:
		return sqltypes.Bytes, true
	case syntax.TypeUUID:
		return sqltypes.Uuid, true
	case syntax.TypeTimestamp:
		return sqltypes.Timestamp, true
	case syntax.TypeDate:
		return sqltypes.Date, true
	case syntax.TypeInterval:
		return sqltypes.Interval, true
	case syntax.TypeJSON:
		return sqltypes.Json, true
	case syntax.TypeArray:
		return sqltypes.Array, true
	case syntax.TypeStruct:
		return sqltypes.Struct, true
	case syntax.TypeMap:
		return sqltypes.Map, true
	case syntax.TypeNullable, syntax.TypeNamed:
	}
	return sqltypes.Type{}, false
}

// SortOrder returns the order of the values a and b of one column of
// ORDER BY with explicit NULL placement.
func SortOrder(a, b Value, desc, nullsFirst bool) (int, error) {
	switch {
	case a.IsNull() && b.IsNull():
		return 0, nil
	case a.IsNull():
		if nullsFirst {
			return -1, nil
		}
		return 1, nil
	case b.IsNull():
		if nullsFirst {
			return 1, nil
		}
		return -1, nil
	}
	c, err := CompareValues(a, b)
	if err != nil {
		return 0, err
	}
	if desc {
		c = -c
	}
	return c, nil
}

// CompareTuples compares value tuples a and b element by element using
// SortOrder with desc and nullsFirst, then compares their lengths.
func CompareTuples(a, b []Value, desc, nullsFirst bool) (int, error) {
	for i := range min(len(a), len(b)) {
		c, err := SortOrder(a[i], b[i], desc, nullsFirst)
		if err != nil {
			return 0, err
		}
		if c != 0 {
			return c, nil
		}
	}
	return cmp.Compare(len(a), len(b)), nil
}

// SameValue reports whether a and b are the same value, as IS NOT DISTINCT
// FROM says: two NULLs are the same, and so are the NULLs in the fields of
// Structs and in Arrays and Maps.
func SameValue(a, b Value) bool {
	switch {
	case a.IsNull() || b.IsNull():
		return a.IsNull() && b.IsNull()
	case KindOf(a) != KindOf(b):
		return false
	}
	typ, ok := KindOf(a).SQLType()
	if !ok {
		return false
	}
	ordered := func() bool {
		c, err := CompareValues(a, b)
		return err == nil && c == 0
	}
	return typ.Match(sqltypes.Cases[func() bool]{
		Bool:      ordered,
		Int64:     ordered,
		Uint64:    ordered,
		Decimal:   ordered,
		Float64:   ordered,
		String:    ordered,
		Bytes:     ordered,
		Uuid:      ordered,
		Timestamp: ordered,
		Date:      ordered,
		Interval:  ordered,
		Json:      func() bool { return jsonvalue.Equal(canonicalJSON(*a.JSON), canonicalJSON(*b.JSON)) },
		Array:     func() bool { return sameValues(*a.Array, *b.Array) },
		Struct:    func() bool { return sameValues(*a.Struct, *b.Struct) },
		Map: func() bool {
			x, y := *a.Map, *b.Map
			if len(x) != len(y) {
				return false
			}
			for i := range x {
				if !SameValue(x[i].Key, y[i].Key) || !SameValue(x[i].Value, y[i].Value) {
					return false
				}
			}
			return true
		},
	})()
}

func sameValues(a, b []Value) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !SameValue(a[i], b[i]) {
			return false
		}
	}
	return true
}

// SameStoredValue reports whether a and b hold the same canonical stored
// value observable by a query: both NULL, or values of the same kind whose
// stored forms match. Non-JSON scalars match SameValue, JSON compares
// canonical text forms byte-for-byte (so 1 and 1.0, or -0 and 0, differ
// while reordered object keys match), and Array, Struct, and Map recurse
// elementwise.
func SameStoredValue(a, b Value) bool {
	switch {
	case a.IsNull() || b.IsNull():
		return a.IsNull() && b.IsNull()
	case KindOf(a) != KindOf(b):
		return false
	}
	typ, ok := KindOf(a).SQLType()
	if !ok {
		return false
	}
	ordered := func() bool {
		c, err := CompareValues(a, b)
		return err == nil && c == 0
	}
	return typ.Match(sqltypes.Cases[func() bool]{
		Bool:      ordered,
		Int64:     ordered,
		Uint64:    ordered,
		Decimal:   ordered,
		Float64:   ordered,
		String:    ordered,
		Bytes:     ordered,
		Uuid:      ordered,
		Timestamp: ordered,
		Date:      ordered,
		Interval:  ordered,
		Json:      func() bool { return canonicalJSON(*a.JSON) == canonicalJSON(*b.JSON) },
		Array:     func() bool { return SameStoredValues(*a.Array, *b.Array) },
		Struct:    func() bool { return SameStoredValues(*a.Struct, *b.Struct) },
		Map: func() bool {
			x, y := *a.Map, *b.Map
			if len(x) != len(y) {
				return false
			}
			for i := range x {
				if !SameStoredValue(x[i].Key, y[i].Key) || !SameStoredValue(x[i].Value, y[i].Value) {
					return false
				}
			}
			return true
		},
	})()
}

func canonicalJSON(s string) string {
	doc, err := jsonvalue.Parse(s)
	if err != nil {
		panic("sqlmodel: JSON value does not parse: " + err.Error())
	}
	return doc.Text()
}

// SameStoredValues reports whether a and b have the same length and hold
// equal values under SameStoredValue at every position.
func SameStoredValues(a, b []Value) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !SameStoredValue(a[i], b[i]) {
			return false
		}
	}
	return true
}

// eqTruth reports the 3-valued result of a = b: NULL gives TruthUnknown,
// Arrays and Structs of different lengths and Maps with different key sets
// give TruthFalse, and otherwise elements, fields, and values combine as
// AND does (TruthFalse beats TruthUnknown, which beats TruthTrue).
func eqTruth(a, b Value) Truth {
	switch {
	case a.IsNull() || b.IsNull():
		return TruthUnknown
	case KindOf(a) != KindOf(b):
		return TruthFalse
	}
	typ, ok := KindOf(a).SQLType()
	if !ok {
		return TruthFalse
	}
	ordered := func() Truth {
		c, err := CompareValues(a, b)
		if err == nil && c == 0 {
			return TruthTrue
		}
		return TruthFalse
	}
	return typ.Match(sqltypes.Cases[func() Truth]{
		Bool:      ordered,
		Int64:     ordered,
		Uint64:    ordered,
		Decimal:   ordered,
		Float64:   ordered,
		String:    ordered,
		Bytes:     ordered,
		Uuid:      ordered,
		Timestamp: ordered,
		Date:      ordered,
		Interval:  ordered,
		Json: func() Truth {
			if jsonvalue.Equal(*a.JSON, *b.JSON) {
				return TruthTrue
			}
			return TruthFalse
		},
		Array:  func() Truth { return eqAllValues(*a.Array, *b.Array) },
		Struct: func() Truth { return eqAllValues(*a.Struct, *b.Struct) },
		Map: func() Truth {
			x, y := *a.Map, *b.Map
			if len(x) != len(y) {
				return TruthFalse
			}
			for i := range x {
				if !SameValue(x[i].Key, y[i].Key) {
					return TruthFalse
				}
			}
			t := TruthTrue
			for i := range x {
				switch eqTruth(x[i].Value, y[i].Value) {
				case TruthFalse:
					return TruthFalse
				case TruthUnknown:
					t = TruthUnknown
				case TruthTrue:
				}
			}
			return t
		},
	})()
}

func eqAllValues(a, b []Value) Truth {
	if len(a) != len(b) {
		return TruthFalse
	}
	t := TruthTrue
	for i := range a {
		switch eqTruth(a[i], b[i]) {
		case TruthFalse:
			return TruthFalse
		case TruthUnknown:
			t = TruthUnknown
		case TruthTrue:
		}
	}
	return t
}

// SameType reports whether a and b are the same type, with the same nominal
// type identity.
func SameType(a, b types.Type) bool { return a.Equal(b) && a.String() == b.String() }
