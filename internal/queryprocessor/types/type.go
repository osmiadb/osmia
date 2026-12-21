package types

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/reservedwords"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
)

// MaxDepth is the limit of the nesting of a type. Each Array, Map, and
// Struct is one level, so Array(Struct(tags Map(STRING, INT64))) has 3
// levels. Comparing, encoding, and decoding a value use the stack for each
// level, so the limit keeps a deep type from using up the stack.
const MaxDepth = 16

// MaxFields is the limit of the number of the fields of one Struct.
const MaxFields = 256

// FieldID is the ID of a field of a Struct in its column. A column gives
// the IDs from 1 up, to the fields of every Struct in its type, and never
// gives an ID twice, also after the field is dropped. A stored value holds
// the value of a field under its ID. The zero FieldID is no ID: the field
// gets one when its column does.
type FieldID uint32

// Field is a field of a Struct.
type Field struct {
	Name string
	ID   FieldID
	Type Type
}

// Type is a type of SQL. The zero Type is no type: the type of NULL
// written alone.
//
// A Type from the functions of this package other than TypeOf is complete:
// it has no part without a type. A Type from TypeOf, the type that the
// value of a parameter gives, can have such parts: the zero Kind where the
// value does not give the type, and fields without names.
type Type struct {
	kind     Kind
	nullable bool
	// depth is the number of the levels of Array, Map, and Struct.
	depth uint8
	// precision and scale are the arguments of DECIMAL.
	precision, scale uint8
	// elem is the type of the elements of an Array, and of the values of a
	// Map. key is the type of the keys of a Map.
	elem, key *Type
	// fields are the fields of a Struct, in their order.
	fields []Field
	// nominal identifies a Nominal type. elem holds its underlying built-in
	// ordered scalar type, or is nil when parsed without a catalog.
	nominal *NominalTarget
}

// NominalTarget identifies a nominal scalar type: its object ID, namespace
// name, and type name. Two resolved nominal types are the same type when their
// IDs match; unresolved nominal types (ID == 0, parsed without a catalog)
// compare by Schema and Name. IsTenant is true for a tenant type, which
// CREATE TENANT TYPE defines: each value of a tenant type over STRING
// follows the rule of tenant IDs.
type NominalTarget struct {
	ID       ids.ObjectID
	Schema   string
	Name     string
	IsTenant bool
}

// TenantType returns the TenantTypeID of n when n is a tenant type.
func (n NominalTarget) TenantType() (ids.TenantTypeID, bool) {
	if !n.IsTenant {
		return ids.NoTenantType, false
	}
	return ids.TenantTypeID(n.ID), true
}

// FullName returns "<schema>.<name>", or "<name>" when Schema is empty.
func (n NominalTarget) FullName() string {
	if n.Schema == "" {
		return n.Name
	}
	return n.Schema + "." + n.Name
}

// Of returns the type of the kind k: BOOL, INT64, UINT64, FLOAT64, STRING,
// BYTES, UUID, TIMESTAMP, DATE, INTERVAL, or JSON. It
// panics for a kind that has arguments.
func Of(k Kind) Type {
	if !k.Valid() || k == Decimal || k == Nominal || k.IsComposite() {
		// Precondition: callers use DecimalOf, NominalOf, ArrayOf, MapOf, or
		// StructOf for parameterized or composite kinds.
		panic(fmt.Sprintf("types: Of the kind %s, which has arguments or is no kind", k))
	}
	return Type{kind: k}
}

// DecimalOf returns DECIMAL(precision, scale). It fails with INVALID_VALUE
// when precision is not from 1 to decimal.MaxDigits, or scale is not from 0
// to precision.
func DecimalOf(precision, scale int) (Type, error) {
	if precision < 1 || precision > decimal.MaxDigits {
		return Type{}, dberr.New(reasons.InvalidValue, fmt.Sprintf("DECIMAL(p, s) has the precision p of %d; p is from 1 to %d", precision, decimal.MaxDigits))
	}
	if scale < 0 || scale > decimal.MaxDigits || scale > precision {
		return Type{}, dberr.New(reasons.InvalidValue, fmt.Sprintf("DECIMAL(p, s) has the precision p of %d and the scale s of %d; s is from 0 to p", precision, scale))
	}
	return Type{kind: Decimal, precision: uint8(precision), scale: uint8(scale)}, nil
}

// CheckNullable returns nil when Nullable(inner) is a type. It returns
// SQL_SYNTAX when inner is Nullable: the DB has no such type.
// Nullable(Array(T)) and Nullable(Map(K, V)) are types of expressions and
// parameters; CheckStoredColumnType keeps them out of stored columns.
func CheckNullable(inner Type) error {
	if inner.nullable {
		return syntaxError("a Nullable type cannot hold a Nullable type")
	}
	return nil
}

// CheckStoredColumnType returns nil when a column of a table can have the
// type t. It returns INVALID_REQUEST when t, or the type of a field of a
// Struct in t, is Nullable(Array(T)) or Nullable(Map(K, V)): a stored row
// has one way to hold no elements, the empty Array or Map. It visits each
// part of t once, and a type has at most MaxDepth levels.
func CheckStoredColumnType(t Type) error {
	// The other kinds have no part that holds a Struct.
	switch t.kind {
	case Array:
		if t.nullable {
			return dberr.New(reasons.InvalidRequest, "a column and a field of a Struct in a column cannot be of the type Nullable(Array(T)); a stored Array holds no elements as the empty Array, and not as NULL")
		}
		return CheckStoredColumnType(*t.elem)
	case Map:
		if t.nullable {
			return dberr.New(reasons.InvalidRequest, "a column and a field of a Struct in a column cannot be of the type Nullable(Map(K, V)); a stored Map holds no elements as the empty Map, and not as NULL")
		}
		return CheckStoredColumnType(*t.elem)
	case Struct:
		for _, f := range t.fields {
			if err := CheckStoredColumnType(f.Type); err != nil {
				return err
			}
		}
	case Bool, Int64, Uint64, Decimal, Float64, String, Bytes, UUID,
		Timestamp, Date, Interval, JSON, Nominal:
	}
	return nil
}

// CheckElement returns nil when Array(elem) is a type. It returns
// SQL_SYNTAX when elem is Nullable, an Array, or JSON: the DB has no such
// type.
func CheckElement(elem Type) error {
	switch {
	case elem.nullable:
		return syntaxError("an Array type cannot hold a Nullable type")
	case elem.kind == Array:
		return syntaxError("an Array type cannot hold an Array type")
	case elem.kind == JSON:
		return syntaxError("an Array type cannot hold the type JSON")
	}
	return nil
}

// CheckMapKey returns nil when a Map can have keys of the type key. It
// returns SQL_SYNTAX when key is Nullable, or of a kind that has no order:
// the DB has no such type.
func CheckMapKey(key Type) error {
	switch {
	case key.nullable:
		return syntaxError("the keys of a Map cannot be of a Nullable type")
	case !key.kind.Ordered():
		return syntaxError("the keys of a Map are of the type BOOL, INT64, UINT64, DECIMAL, FLOAT64, STRING, BYTES, UUID, TIMESTAMP, DATE, or INTERVAL")
	}
	return nil
}

// CheckMapValue returns nil when a Map can have values of the type value.
// It returns SQL_SYNTAX when value is Nullable: the DB has no such type, so
// that a missing key and a NULL value are not two ways to have nothing.
func CheckMapValue(value Type) error {
	if value.nullable {
		return syntaxError("the values of a Map cannot be of a Nullable type")
	}
	return nil
}

// syntaxError returns the SQL_SYNTAX error with the message msg, which is a
// constant.
func syntaxError(msg dberr.ConstMsg) error {
	return dberr.NewMsg(reasons.SqlSyntax, dberr.Const(msg))
}

// NullableOf returns Nullable(inner). It fails as CheckNullable does.
func NullableOf(inner Type) (Type, error) {
	mustComplete(inner)
	if err := CheckNullable(inner); err != nil {
		return Type{}, err
	}
	inner.nullable = true
	return inner, nil
}

// ArrayOf returns Array(elem). It fails as CheckElement does, and with
// INVALID_VALUE when the type nests more than MaxDepth levels.
func ArrayOf(elem Type) (Type, error) {
	mustComplete(elem)
	if err := CheckElement(elem); err != nil {
		return Type{}, err
	}
	return nested(Type{kind: Array, elem: &elem}, elem.depth)
}

// MapOf returns Map(key, value). It fails as CheckMapKey and CheckMapValue
// do, and with INVALID_VALUE when the type nests more than MaxDepth levels.
func MapOf(key, value Type) (Type, error) {
	mustComplete(key)
	mustComplete(value)
	if err := CheckMapKey(key); err != nil {
		return Type{}, err
	}
	if err := CheckMapValue(value); err != nil {
		return Type{}, err
	}
	return nested(Type{kind: Map, key: &key, elem: &value}, value.depth)
}

// StructOf returns Struct(fields), with the fields in their order. A field
// can have the ID 0. StructOf fails with SQL_SYNTAX when fields is empty,
// with INVALID_VALUE when there are more than MaxFields fields, a name
// breaks the rule of the names of objects, or the type nests more than
// MaxDepth levels, and with INVALID_REQUEST when two fields have the same
// name.
func StructOf(fields []Field) (Type, error) {
	if len(fields) == 0 {
		return Type{}, syntaxError("a Struct type has at least one field")
	}
	if len(fields) > MaxFields {
		return Type{}, dberr.New(reasons.InvalidValue, fmt.Sprintf("the Struct type has %d fields, more than the limit of %d fields", len(fields), MaxFields))
	}
	var depth uint8
	seen := make(map[string]bool, len(fields))
	for _, f := range fields {
		mustComplete(f.Type)
		fn, err := ParseName("field", f.Name)
		if err != nil {
			return Type{}, err
		}
		if seen[f.Name] {
			return Type{}, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the Struct type has two fields with the name %s", dberr.IdentOf(fn)))
		}
		seen[f.Name] = true
		depth = max(depth, f.Type.depth)
	}
	return nested(Type{kind: Struct, fields: append([]Field{}, fields...)}, depth)
}

// NominalOf returns a nominal scalar type for target wrapping base. base must
// be one of the 11 built-in ordered scalar types (neither Nullable nor
// Nominal), or the zero Type when parsed without a catalog. target.Schema,
// when non-empty, and target.Name must satisfy CheckName. NominalOf panics
// otherwise. A Nominal type adds no composite nesting depth.
func NominalOf(target NominalTarget, base Type) Type {
	if target.Schema != "" {
		if err := CheckName("schema", target.Schema); err != nil {
			// Precondition: callers validate schema name with CheckName first.
			panic(fmt.Sprintf("types: invalid nominal target schema: %v", err))
		}
	}
	if err := CheckName("type", target.Name); err != nil {
		// Precondition: callers validate type name with CheckName first.
		panic(fmt.Sprintf("types: invalid nominal target name: %v", err))
	}
	if base.kind != 0 {
		if base.nullable || base.kind == Nominal || !base.kind.Ordered() {
			// Precondition: callers pass a non-null built-in ordered scalar base type or zero Type.
			panic(fmt.Sprintf("types: a nominal type has the base type %s, which is not an ordered built-in scalar type", base))
		}
		b := base
		return Type{kind: Nominal, elem: &b, nominal: &target}
	}
	return Type{kind: Nominal, nominal: &target}
}

// nested returns t, an Array, a Map, or a Struct whose deepest part has
// inner levels, with its depth. It fails with INVALID_VALUE when t has more
// than MaxDepth levels.
func nested(t Type, inner uint8) (Type, error) {
	if inner >= MaxDepth {
		return Type{}, dberr.New(reasons.InvalidValue, fmt.Sprintf("the type nests more than the limit of %d levels of Array, Map, and Struct", MaxDepth))
	}
	t.depth = inner + 1
	return t, nil
}

// mustComplete panics when t has a part without a type. The functions that
// build a type take only complete types.
func mustComplete(t Type) {
	if !t.Complete() {
		// Precondition: type constructors accept only complete types.
		panic("types: a type is built from a type that is not complete")
	}
}

// Kind returns the kind of t. It is the zero Kind for the zero Type.
func (t Type) Kind() Kind { return t.kind }

// Nullable reports whether t allows NULL: whether t is Nullable(T).
func (t Type) Nullable() bool { return t.nullable }

// NonNull returns t without Nullable: T for Nullable(T), and t otherwise.
func (t Type) NonNull() Type {
	t.nullable = false
	return t
}

// Precision and Scale return the arguments of DECIMAL(p, s).
func (t Type) Precision() int { return int(t.precision) }
func (t Type) Scale() int     { return int(t.scale) }

// Elem returns the type of the elements of an Array. It panics when t is
// not an Array.
func (t Type) Elem() Type {
	t.must(Array)
	return *t.elem
}

// Key returns the type of the keys of a Map. It panics when t is not a Map.
func (t Type) Key() Type {
	t.must(Map)
	return *t.key
}

// Value returns the type of the values of a Map. It panics when t is not a
// Map.
func (t Type) Value() Type {
	t.must(Map)
	return *t.elem
}

// Fields returns a copy of the fields of a Struct, in their order.
// It panics when t is not a Struct.
func (t Type) Fields() []Field {
	t.must(Struct)
	return slices.Clone(t.fields)
}

// FieldName returns the validated name of field i of the Struct type t.
// ok is false when field i has no name (such as a Struct from TypeOf).
// It panics when t is not a Struct or i is out of range.
func (t Type) FieldName(i int) (ValidName, bool) {
	t.must(Struct)
	name := t.fields[i].Name
	if name == "" {
		return ValidName{}, false
	}
	return ValidName{s: name}, true
}

// NominalTarget returns the identity of a Nominal type. It panics when t is
// not a Nominal type.
func (t Type) NominalTarget() NominalTarget {
	t.must(Nominal)
	return *t.nominal
}

// NominalIdent returns the validated unquoted "<schema>.<name>" (or "<name>"
// when Schema is empty) of a Nominal type. It panics when t is not a Nominal
// type.
func (t Type) NominalIdent() dberr.Ident {
	t.must(Nominal)
	n := dberr.IdentOf(ValidName{s: t.nominal.Name})
	if t.nominal.Schema == "" {
		return n
	}
	return dberr.Qualified(dberr.IdentOf(ValidName{s: t.nominal.Schema}), n)
}

// BaseType returns the underlying built-in ordered scalar type of a Nominal
// type (without Nullable) and true, or (Type{}, false) when the Nominal type
// is unresolved (parsed without a catalog). It panics when t is not a Nominal
// type.
func (t Type) BaseType() (Type, bool) {
	t.must(Nominal)
	if t.elem == nil {
		return Type{}, false
	}
	return *t.elem, true
}

// ValueType returns the type whose values the values of t are: the underlying
// built-in scalar type for Nominal (Nullable when t is), and t itself
// for the other kinds. The encodings of the values of a column take this type.
func (t Type) ValueType() Type {
	if t.kind == Nominal {
		if t.elem == nil {
			return Type{nullable: t.nullable}
		}
		v := *t.elem
		v.nullable = t.nullable
		return v
	}
	return t
}

// Keyable reports whether a primary key, a unique constraint, and an index
// can hold a column of the type t as it is: its values have an order.
func (t Type) Keyable() bool { return t.ValueType().kind.Ordered() }

// must panics when t is not of the kind k.
func (t Type) must(k Kind) {
	if t.kind != k {
		// Precondition: callers invoke each kind-specific accessor only on a Type of kind k.
		panic(fmt.Sprintf("types: a type of the kind %s is used as a type of the kind %s", t.kind, k))
	}
}

// Complete reports whether every part of t has a type: whether t has no
// part of the zero Kind, and every field of a Struct in t has a name.
func (t Type) Complete() bool {
	// The other kinds have no part.
	switch t.kind {
	case 0:
		return false
	case Array:
		return t.elem.Complete()
	case Map:
		return t.key.Complete() && t.elem.Complete()
	case Struct:
		for _, f := range t.fields {
			if f.Name == "" || !f.Type.Complete() {
				return false
			}
		}
	case Bool, Int64, Uint64, Decimal, Float64, String, Bytes, UUID,
		Timestamp, Date, Interval, JSON, Nominal:
	}
	return true
}

// Equal reports whether t and u are the same type: the same kind, the same
// Nullable, the same precision and scale of DECIMAL, the same nominal type,
// and the same types in their parts, with the same names of the fields
// in the same order. The IDs of the fields do not count.
func (t Type) Equal(u Type) bool {
	if t.kind != u.kind || t.nullable != u.nullable || t.precision != u.precision || t.scale != u.scale {
		return false
	}
	// The other kinds have no part.
	switch t.kind {
	case Array:
		return t.elem.Equal(*u.elem)
	case Map:
		return t.key.Equal(*u.key) && t.elem.Equal(*u.elem)
	case Nominal:
		return nominalEqual(*t.nominal, *u.nominal)
	case Struct:
		if len(t.fields) != len(u.fields) {
			return false
		}
		for i, f := range t.fields {
			if f.Name != u.fields[i].Name || !f.Type.Equal(u.fields[i].Type) {
				return false
			}
		}
	case Bool, Int64, Uint64, Decimal, Float64, String, Bytes, UUID,
		Timestamp, Date, Interval, JSON:
	}
	return true
}

// Identical reports whether t and u are the same type, as Equal says, with
// the same ID in each field of a Struct: a value means the same in both.
func (t Type) Identical(u Type) bool {
	if t.kind != u.kind || t.nullable != u.nullable || t.precision != u.precision || t.scale != u.scale {
		return false
	}
	switch t.kind {
	case Array:
		return t.elem.Identical(*u.elem)
	case Map:
		return t.key.Identical(*u.key) && t.elem.Identical(*u.elem)
	case Nominal:
		if !nominalEqual(*t.nominal, *u.nominal) {
			return false
		}
		if (t.elem == nil) != (u.elem == nil) {
			return false
		}
		return t.elem == nil || t.elem.Identical(*u.elem)
	case Struct:
		if len(t.fields) != len(u.fields) {
			return false
		}
		for i, f := range t.fields {
			if f.Name != u.fields[i].Name || f.ID != u.fields[i].ID || !f.Type.Identical(u.fields[i].Type) {
				return false
			}
		}
	case Bool, Int64, Uint64, Decimal, Float64, String, Bytes, UUID,
		Timestamp, Date, Interval, JSON:
	}
	return true
}

// Accepts reports whether a value of the type p can take the place of a
// value of t without a conversion: every part of p with a type has the kind
// of the same part of t. A part of p without a type takes the type of t.
// The arguments of DECIMAL and TIMESTAMP and Nullable do not count: the
// write of the value checks its digits and its NULLs. A Struct of p has as
// many fields as the Struct of t. A Struct of p whose fields have names,
// the Struct of a type that is not from TypeOf, is the same type as the
// Struct of t, as Equal says: a Struct takes no value of another Struct
// type.
func (t Type) Accepts(p Type) bool {
	if p.kind == 0 {
		return true
	}
	if t.kind != p.kind {
		return false
	}
	switch t.kind {
	case Array:
		return t.elem.Accepts(*p.elem)
	case Map:
		return t.key.Accepts(*p.key) && t.elem.Accepts(*p.elem)
	case Nominal:
		return nominalEqual(*t.nominal, *p.nominal)
	case Struct:
		if len(t.fields) != len(p.fields) {
			return false
		}
		for i, f := range p.fields {
			if f.Name != "" {
				return t.NonNull().Equal(p.NonNull())
			}
			if !t.fields[i].Type.Accepts(f.Type) {
				return false
			}
		}
	case Bool, Int64, Uint64, Decimal, Float64, String, Bytes, UUID,
		Timestamp, Date, Interval, JSON:
	}
	return true
}

// GiveFieldIDs returns t with an ID for each field of a Struct in t whose ID
// is 0. The IDs follow last, the highest ID that the column gave, in the
// order of the fields in the text of the type. It also returns the highest
// ID after it. It fails when the IDs run out.
func (t Type) GiveFieldIDs(last FieldID) (Type, FieldID, error) {
	switch t.kind {
	case Array, Map:
		elem, last, err := t.elem.GiveFieldIDs(last)
		if err != nil {
			return Type{}, 0, err
		}
		// The key of a Map has no Struct, so it has no field.
		t.elem = &elem
		return t, last, nil
	case Struct:
		fields := append([]Field{}, t.fields...)
		for i := range fields {
			if fields[i].ID == 0 {
				if last == ^FieldID(0) {
					return Type{}, 0, fmt.Errorf("give an ID to the field %q: the column has given every field ID up to %d", fields[i].Name, last)
				}
				last++
				fields[i].ID = last
			}
			var err error
			if fields[i].Type, last, err = fields[i].Type.GiveFieldIDs(last); err != nil {
				return Type{}, 0, err
			}
		}
		t.fields = fields
	case Bool, Int64, Uint64, Decimal, Float64, String, Bytes, UUID,
		Timestamp, Date, Interval, JSON, Nominal:
	}
	return t, last, nil
}

// String returns the name of t in SQL, such as "DECIMAL(12, 2)",
// "public.task_id", or "Struct(id INT64, name Nullable(STRING))".
// A statement can write the type with this name. A part without a type is
// "NULL", and a field without a name has only its type.
func (t Type) String() string {
	var b strings.Builder
	t.write(&b)
	return b.String()
}

// IdentName returns the name of t in SQL, as String returns it.
// An error or a log line names the type with it.
func (t Type) IdentName() string { return t.String() }

// write writes the name of t to b.
func (t Type) write(b *strings.Builder) {
	if t.nullable {
		b.WriteString("Nullable(")
		t.NonNull().write(b)
		b.WriteByte(')')
		return
	}
	switch t.kind {
	case 0:
		b.WriteString("NULL")
	case Decimal:
		fmt.Fprintf(b, "DECIMAL(%d, %d)", t.precision, t.scale)
	case Array:
		b.WriteString("Array(")
		t.elem.write(b)
		b.WriteByte(')')
	case Map:
		b.WriteString("Map(")
		t.key.write(b)
		b.WriteString(", ")
		t.elem.write(b)
		b.WriteByte(')')
	case Nominal:
		if t.nominal.Schema != "" {
			b.WriteString(fieldName(t.nominal.Schema))
			b.WriteByte('.')
		}
		b.WriteString(fieldName(t.nominal.Name))
	case Struct:
		b.WriteString("Struct(")
		for i, f := range t.fields {
			if i > 0 {
				b.WriteString(", ")
			}
			if f.Name != "" {
				b.WriteString(fieldName(f.Name))
				b.WriteByte(' ')
			}
			f.Type.write(b)
		}
		b.WriteByte(')')
	case Bool, Int64, Uint64, Float64, String, Bytes, UUID, Timestamp, Date, Interval, JSON:
		b.WriteString(t.kind.String())
	}
}

// nominalEqual reports whether two nominal targets refer to the same nominal
// type. Resolved targets (ID != 0) compare by ID; unresolved targets (both
// ID == 0) compare by Schema and Name.
func nominalEqual(a, b NominalTarget) bool {
	if a.ID != 0 || b.ID != 0 {
		return a.ID == b.ID
	}
	return a.Schema == b.Schema && a.Name == b.Name
}

// fieldName returns the name of a field as a statement writes it: in double
// quotes when it is a reserved word. A name follows the rule of the names of
// objects, so it needs no other quotes.
func fieldName(name string) string {
	if _, reserved := reservedwords.Lookup([]byte(strings.ToUpper(name))); reserved {
		return strconv.Quote(name)
	}
	return name
}
