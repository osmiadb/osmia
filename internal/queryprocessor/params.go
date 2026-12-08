package queryprocessor

import (
	"errors"
	"fmt"
	"strconv"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// checkParamCount fails with INVALID_REQUEST when the request does not provide
// one value for each '?' placeholder in the statement.
func checkParamCount(got, want int) error {
	if got != want {
		return dberr.New(reasons.InvalidRequest, fmt.Sprintf("the statement has %d parameters, and the request sends %d values", want, got))
	}
	return nil
}

// validateParams validates the runtime parameter values params against the
// statically inferred parameter specifications specs.
func validateParams(params []types.Value, specs []bind.ParamSpec) error {
	if err := checkParamCount(len(params), len(specs)); err != nil {
		return err
	}
	for i, v := range params {
		if err := validateParam(v, specs[i]); err != nil {
			return ofParameter(err, i)
		}
	}
	return nil
}

// validateParam checks one runtime value v against its statically inferred
// specification spec.
func validateParam(v types.Value, spec bind.ParamSpec) error {
	if v.IsNull() {
		if spec.Type.Nullable() {
			return nil
		}
		//msgcheck:allow spec.Type is a SQL type name, and spec.Pos is an integer byte offset
		return dberr.New(reasons.TypeMismatch, fmt.Sprintf("the value is NULL, and the parameter has the type %s", spec.Type)).With(dberr.Field(reasons.MetadataSqlOffset, strconv.Itoa(spec.Pos)))
	}
	err := validateValue(v, spec.Type, spec.AnyDecimal())
	if e, ok := errors.AsType[*dberr.Error](err); ok && e.Reason() == reasons.TypeMismatch {
		//msgcheck:allow spec.Pos is an integer byte offset
		return e.With(dberr.Field(reasons.MetadataSqlOffset, strconv.Itoa(spec.Pos)))
	}
	return err
}

// validateValue checks that non-NULL value v matches the type t, unwrapping
// Nominal and Ref types to their wire scalar representations. When anyDecimal
// is true (comparison contexts), DECIMAL precision and scale are not enforced.
func validateValue(v types.Value, t types.Type, anyDecimal bool) error {
	vt := t.ValueType().NonNull()
	if v.Kind() != vt.Kind() {
		//msgcheck:allow v.Kind() and t are SQL type names, not data values
		return dberr.New(reasons.TypeMismatch, fmt.Sprintf("the value has the type %s, and the parameter has the type %s", v.Kind(), t))
	}
	// The other scalar kinds require no structural or range check beyond kind.
	//exhaustive:ignore
	switch vt.Kind() {
	case types.Decimal:
		if !anyDecimal && !v.AsDecimal().FitsIn(vt.Precision(), vt.Scale()) {
			//msgcheck:allow t is a SQL type name and precision/scale are type parameters
			return dberr.New(reasons.ValueOutOfRange, fmt.Sprintf("the value does not fit %s: it has more than %d digits after the point, or more than %d digits before it", t, vt.Scale(), vt.Precision()-vt.Scale()))
		}
	case types.String:
		if !utf8.ValidString(v.AsString()) {
			return dberr.New(reasons.InvalidValue, "the STRING value is not valid UTF-8")
		}
	case types.Array:
		for j, e := range v.Elems() {
			if e.IsNull() {
				return dberr.New(reasons.InvalidValue, fmt.Sprintf("the element %d of the Array is NULL; an Array has no NULL element", j+1))
			}
			if err := validateValue(e, vt.Elem(), anyDecimal); err != nil {
				return withinPart(err, fmt.Sprintf("the element %d of the Array", j+1))
			}
		}
	case types.Map:
		for j := range v.Entries() {
			k, val := v.Entry(j)
			if k.IsNull() {
				return dberr.New(reasons.InvalidValue, fmt.Sprintf("the key of the entry %d of the Map is NULL; a Map has no NULL key", j+1))
			}
			if err := validateValue(k, vt.Key(), anyDecimal); err != nil {
				return withinPart(err, fmt.Sprintf("the key of the entry %d of the Map", j+1))
			}
			if val.IsNull() {
				return dberr.New(reasons.InvalidValue, fmt.Sprintf("the value of the entry %d of the Map is NULL; a Map has no NULL value", j+1))
			}
			if err := validateValue(val, vt.Value(), anyDecimal); err != nil {
				return withinPart(err, fmt.Sprintf("the value of the entry %d of the Map", j+1))
			}
		}
	case types.Struct:
		fs := v.Fields()
		tfs := vt.Fields()
		if len(fs) != len(tfs) {
			//msgcheck:allow t is a SQL type name and field counts are numbers
			return dberr.New(reasons.TypeMismatch, fmt.Sprintf("the Struct value has %d fields, and the type %s has %d", len(fs), t, len(tfs)))
		}
		for j, f := range tfs {
			if fs[j].IsNull() {
				if !f.Type.Nullable() {
					//msgcheck:allow f.Name is a field name and f.Type is a SQL type name
					return dberr.New(reasons.InvalidValue, fmt.Sprintf("the field %s of the Struct is NULL, and its type %s does not allow NULL", f.Name, f.Type))
				}
				continue
			}
			if err := validateValue(fs[j], f.Type, anyDecimal); err != nil {
				return withinPart(err, "the field "+f.Name+" of the Struct")
			}
		}
	}
	return nil
}

// withinPart returns err with place prefixed to its message, keeping its
// reason and metadata.
func withinPart(err error, place string) error {
	var e *dberr.Error
	if !errors.As(err, &e) {
		return fmt.Errorf("%s: %w", place, err)
	}
	//msgcheck:allow place names a part of a composite value by position or field name
	return e.Within(place)
}

// ofParameter returns err, an error of the value of the parameter at the
// index i, with the number of the parameter in front of its message. It
// keeps the reason and the metadata of err.
func ofParameter(err error, i int) error {
	var e *dberr.Error
	if !errors.As(err, &e) {
		return err
	}
	return e.Within(fmt.Sprintf("the parameter %d", i+1))
}
