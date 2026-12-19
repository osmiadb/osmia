package types

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// The functions of this file change the fields of a Struct in the type of a
// column. A path names a field by the names of the fields from the type of
// the column down to it, such as address.city. The elements of an Array and
// the values of a Map have no name: a path passes through them to the
// Struct that they hold. The fields keep their IDs, and a new field gets the
// ID after the highest ID that the column gave, so a stored value never
// reads the value of another field under the ID of a field.

// AddStructField returns t with a new field of the type typ, which allows
// NULL, as the last field of the Struct that path without its last name
// names: the type of the column itself for a path of one name. The new
// field has the last name of path, and gets the ID after last, the highest
// ID that the column gave, and each field of a Struct in typ an ID after
// that. It also returns the highest ID after them. A value that was written
// before has no value of the new field, and reads NULL in it.
//
// It fails with INVALID_REQUEST when typ does not allow NULL, when a
// column cannot have typ, as CheckStoredColumnType says, when path names no
// Struct, and when the Struct has a field with the name. It fails
// with INVALID_VALUE when the name breaks the rule of the names of objects,
// the Struct would have more than MaxFields fields, or the type would nest
// more than MaxDepth levels, and when the IDs run out.
func (t Type) AddStructField(path []string, typ Type, last FieldID) (Type, FieldID, error) {
	if len(path) == 0 {
		return Type{}, 0, fmt.Errorf("add a field to the type %s: the path of the field is empty", t)
	}
	if !typ.Nullable() {
		return Type{}, 0, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the field %s has the type %s, which does not allow NULL; a field that a Struct gets after its values were written allows NULL", pathMsg(path), dberr.IdentOf(typ)))
	}
	if err := CheckStoredColumnType(typ); err != nil {
		return Type{}, 0, err
	}
	name := path[len(path)-1]
	out, err := t.editStruct(path[:len(path)-1], func(fields []Field) ([]Field, error) {
		return append(slices.Clone(fields), Field{Name: name, Type: typ}), nil
	})
	if err != nil {
		return Type{}, 0, err
	}
	return out.GiveFieldIDs(last)
}

// RenameStructField returns t with the field that path names renamed to
// name. The field keeps its ID. It fails with INVALID_REQUEST when path
// names no field, and when the Struct of the field has a field with the
// name, and with INVALID_VALUE when the name breaks the rule of the names of
// objects.
func (t Type) RenameStructField(path []string, name string) (Type, error) {
	if len(path) == 0 {
		return Type{}, fmt.Errorf("rename a field of the type %s: the path of the field is empty", t)
	}
	old := path[len(path)-1]
	return t.editStruct(path[:len(path)-1], func(fields []Field) ([]Field, error) {
		i := slices.IndexFunc(fields, func(f Field) bool { return f.Name == old })
		if i < 0 {
			return nil, noField(path)
		}
		fields = slices.Clone(fields)
		fields[i].Name = name
		return fields, nil
	})
}

// DropStructField returns t without the field that path names. Its ID goes
// to no other field: a stored value that holds the field keeps its bytes,
// and a read skips them. It fails with INVALID_REQUEST when path names no
// field, and when the field is the only field of its Struct, because a
// Struct has at least one field.
func (t Type) DropStructField(path []string) (Type, error) {
	if len(path) == 0 {
		return Type{}, fmt.Errorf("drop a field of the type %s: the path of the field is empty", t)
	}
	name := path[len(path)-1]
	return t.editStruct(path[:len(path)-1], func(fields []Field) ([]Field, error) {
		i := slices.IndexFunc(fields, func(f Field) bool { return f.Name == name })
		switch {
		case i < 0:
			return nil, noField(path)
		case len(fields) == 1:
			return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the field %s is the only field of its Struct, and a Struct has at least one field", pathMsg(path)))
		}
		return slices.Delete(slices.Clone(fields), i, i+1), nil
	})
}

// editStruct returns t with the fields of the Struct that the names at
// name the fields that edit returns. It passes through Nullable, the
// elements of an Array, and the values of a Map, and builds each type on
// the way again, so that each keeps the rules of its constructor. It fails
// with INVALID_REQUEST when at names no Struct of t.
func (t Type) editStruct(at []string, edit func([]Field) ([]Field, error)) (Type, error) {
	out, found, err := t.edit(at, edit)
	if err != nil {
		return Type{}, err
	}
	if !found {
		if len(at) == 0 {
			return Type{}, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the type %s of the column holds no Struct", dberr.IdentOf(t)))
		}
		return Type{}, noField(at)
	}
	return out, nil
}

// edit is editStruct, and found is false when at names no Struct of t.
func (t Type) edit(at []string, edit func([]Field) ([]Field, error)) (out Type, found bool, err error) {
	if t.nullable {
		out, found, err = t.NonNull().edit(at, edit)
		if err != nil || !found {
			return Type{}, found, err
		}
		out, err = NullableOf(out)
		return out, true, err
	}
	var inner Type
	// The other kinds hold no Struct.
	switch t.kind {
	case Array:
		if inner, found, err = t.elem.edit(at, edit); err != nil || !found {
			return Type{}, found, err
		}
		out, err = ArrayOf(inner)
		return out, true, err
	case Map:
		if inner, found, err = t.elem.edit(at, edit); err != nil || !found {
			return Type{}, found, err
		}
		out, err = MapOf(*t.key, inner)
		return out, true, err
	case Struct:
		fields := t.fields
		if len(at) == 0 {
			if fields, err = edit(fields); err != nil {
				return Type{}, true, err
			}
		} else {
			i := slices.IndexFunc(fields, func(f Field) bool { return f.Name == at[0] })
			if i < 0 {
				return Type{}, false, nil
			}
			if inner, found, err = fields[i].Type.edit(at[1:], edit); err != nil || !found {
				return Type{}, found, err
			}
			fields = slices.Clone(fields)
			fields[i].Type = inner
		}
		out, err = StructOf(fields)
		return out, true, err
	case Bool, Int64, Uint64, Decimal, Float64, String, Bytes, UUID,
		Timestamp, Date, Interval, JSON, Nominal:
	}
	return Type{}, false, nil
}

// noField returns the INVALID_REQUEST error of a path that names no field of
// a Struct of the type of a column.
func noField(path []string) error {
	return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the type of the column has no field %s", pathMsg(path)))
}

// pathMsg formats a field path for an error message, validating each segment
// with ParseName so untrusted text cannot enter the message.
func pathMsg(path []string) dberr.Msg {
	var out dberr.Msg
	for i, seg := range path {
		vn, err := ParseName("field", seg)
		if err != nil {
			return dberr.Sprintf("(path of %d segments)", len(path))
		}
		if i == 0 {
			out = dberr.Sprintf("%s", dberr.IdentOf(vn))
		} else {
			out = dberr.Sprintf("%s.%s", out, dberr.IdentOf(vn))
		}
	}
	return out
}
