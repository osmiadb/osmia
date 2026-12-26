package queryprocessor

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/stepbind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// StepRef names an earlier step and column projection bound into a named
// parameter of a later step in the same ordered step list.
type StepRef = stepbind.Ref

// StepProjection selects a single-row column or multi-row column set from an
// earlier step result.
type StepProjection = stepbind.Projection

// StepProjectionCases holds one handler for each StepProjection variant.
type StepProjectionCases[R any] = stepbind.ProjectionCases[R]

// SingleColumn returns a StepProjection binding one column from a 1-row result.
func SingleColumn(name string) StepProjection { return stepbind.SingleColumn(name) }

// RowSetColumns returns a StepProjection binding one or more columns across
// all 0..N rows of an earlier step result.
func RowSetColumns(names []string) StepProjection { return stepbind.RowSetColumns(names) }

// ParamMap holds the named parameters of a request: the slot of each
// '$<name>' that the request sends, by its name.
type ParamMap map[string]ParamSlot

// ParamSlot is the slot of one named parameter of a request: its state, and
// its value when the state is ParamValue.
type ParamSlot = bind.ParamSlot

// The states of a ParamSlot that a request sends. A request omits a
// parameter by leaving its name out of the ParamMap.
const (
	// ParamNull is a parameter that the request sends as NULL.
	ParamNull = bind.ParamNull
	// ParamValue is a parameter that the request sends with a value.
	ParamValue = bind.ParamValue
)

// namedParams checks the named parameters m of a request against the named
// parameters t of its statement, and returns the value of each parameter by
// its ParamID, as Env.Params holds them. A name that breaks the rule of the
// names of objects fails with INVALID_VALUE. A name that the statement does
// not have, a slot with the state ParamValue and no value, and a required
// parameter that m omits fail with INVALID_REQUEST. A value that does not
// match the type of its parameter fails as validateParam says. It checks
// the names of m in the UTF-8 byte order, so the error of a request does not
// depend on the order of the map, and the values in the order of t. The
// errors name the parameters, and never hold their values.
func namedParams(m ParamMap, t bind.ParamTable) ([]types.Value, error) {
	ids := make(map[string]dberr.Ident, len(t))
	for _, e := range t {
		ids[e.Name] = e.Ident
	}
	if err := checkParamKeys(m, ids); err != nil {
		return nil, err
	}
	values := make([]types.Value, len(t))
	for id, e := range t {
		slot := m[e.Name]
		switch slot.State {
		case bind.ParamOmitted:
			if e.Required {
				return nil, dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the request does not send the parameter %s, which the statement requires", e.Ident))
			}
			continue
		case bind.ParamNull:
			values[id] = types.Null()
		case bind.ParamValue:
			values[id] = slot.Value
		}
		if err := validateParam(values[id], e.ParamSpec); err != nil {
			return nil, withinParameter(err, e.Ident)
		}
	}
	return values, nil
}

// checkParamKeys checks the names of the named parameters m of a request
// against the names of the parameters of its statement, in the UTF-8 byte
// order of the names of m. A name that breaks the rule of the names of
// objects fails with INVALID_VALUE. A name that the statement does not have,
// and a slot with the state ParamValue and no value, fail with
// INVALID_REQUEST. Unknown parameter keys are reported by sorted index and
// byte length rather than echoing untrusted map keys.
func checkParamKeys(m ParamMap, names map[string]dberr.Ident) error {
	for i, name := range slices.Sorted(maps.Keys(m)) {
		if err := types.CheckName("parameter", name); err != nil {
			return err
		}
		id, ok := names[name]
		if !ok {
			return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the request sends an unknown parameter at sorted index %d (%d bytes), which the statement does not have", i, len(name)))
		}
		if slot := m[name]; slot.State == bind.ParamValue && slot.Value.IsNull() {
			if id == (dberr.Ident{}) {
				return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the request sends the parameter at sorted index %d (%d bytes) with no value; send null_value for NULL, or leave the parameter out", i, len(name)))
			}
			return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the request sends the parameter %s with no value; send null_value for NULL, or leave the parameter out", id))
		}
	}
	return nil
}

// checkParamNames checks the named parameters m of a request against the
// parameters of its statement, as namedParams does, without their types, for
// a statement that this server does not bind. A name of the statement that
// breaks the rule of the names of objects fails with INVALID_VALUE, as bind
// fails. Each parameter of such a statement is required.
func checkParamNames(m ParamMap, params []*syntax.Param) error {
	return checkParamNamesWithStep(m, nil, params, false)
}

func checkParamNamesWithStep(m ParamMap, stepParams map[string]StepRef, params []*syntax.Param, allowOmitted bool) error {
	set := make(map[string]dberr.Ident, len(params))
	for _, p := range params {
		if err := types.CheckName("parameter", p.Name); err != nil {
			return err
		}
		set[p.Name] = dberr.IdentOf(p)
	}
	if err := checkParamKeys(m, set); err != nil {
		return err
	}
	if len(stepParams) > 0 {
		for i, name := range slices.Sorted(maps.Keys(stepParams)) {
			if err := types.CheckName("parameter", name); err != nil {
				return stepbind.InvalidParamName(name, i)
			}
			if _, dup := m[name]; dup {
				return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the step_params entry at sorted index %d (%d bytes) also appears in params; send each parameter in one of params and step_params", i, len(name)))
			}
			if _, ok := set[name]; !ok {
				return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the request sends an unknown parameter at sorted index %d (%d bytes), which the statement does not have", i, len(name)))
			}
		}
	}
	if !allowOmitted {
		for _, p := range params {
			if _, bound := stepParams[p.Name]; !bound && m[p.Name].State == bind.ParamOmitted {
				return dberr.NewMsg(reasons.InvalidRequest, dberr.Sprintf("the request does not send the parameter %s, which the statement requires", dberr.IdentOf(p)))
			}
		}
	}
	return nil
}

// withinParameter returns err, an error of the value of the parameter
// id, with the name of the parameter in front of its message. It keeps
// the reason and the metadata of err.
func withinParameter(err error, id dberr.Ident) error {
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		return err
	}
	return e.WithinMsg(dberr.Sprintf("the parameter $%s", id))
}

// validateParam checks one runtime value v against its statically inferred
// specification spec. An error of an element of the array of a RowIndexed
// parameter names the element by rowIndex, and an error of a parameter that
// one row of a multi-row VALUES holds names that row.
func validateParam(v types.Value, spec bind.ParamSpec) error {
	row, err := checkParam(v, spec)
	if err == nil {
		return nil
	}
	if row < 0 {
		row = spec.ValueRow - 1
	}
	if row >= 0 {
		return bind.AtRow(err, row)
	}
	return err
}

// checkParam checks v against spec as validateParam does, and returns the
// index of the element of the array of a RowIndexed parameter that fails,
// or -1.
func checkParam(v types.Value, spec bind.ParamSpec) (int, error) {
	if v.IsNull() {
		if spec.Type.Nullable() {
			return -1, nil
		}
		return -1, dberr.NewMsg(reasons.TypeMismatch, dberr.Sprintf("the value is NULL, and the parameter has the type %s", dberr.IdentOf(spec.Type))).With(dberr.FieldInt(reasons.MetadataSqlOffset, int64(spec.Pos)))
	}
	var err error
	row := -1
	if vt := spec.Type.ValueType().NonNull(); spec.RowIndexed && vt.Kind() == types.Array && v.Kind() == types.Array {
		row, err = validateElems(v, vt.Elem(), spec.AnyDecimal())
	} else {
		err = validateValue(v, spec.Type, spec.AnyDecimal())
	}
	if e, ok := errors.AsType[*dberr.Error](err); ok && e.Reason() == reasons.TypeMismatch {
		err = e.With(dberr.FieldInt(reasons.MetadataSqlOffset, int64(spec.Pos)))
	}
	return row, err
}

// validateElems checks each element of the non-NULL Array value v against
// the type elem of the elements, as validateValue does, and returns the
// index of the element that fails, counted from 0, with its error.
func validateElems(v types.Value, elem types.Type, anyDecimal bool) (int, error) {
	for j, e := range v.Elems() {
		if e.IsNull() {
			return j, dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the element %d of the Array is NULL; an Array has no NULL element", j+1))
		}
		if err := validateValue(e, elem, anyDecimal); err != nil {
			return j, withinPart(err, dberr.Sprintf("the element %d of the Array", j+1))
		}
	}
	return -1, nil
}

// validateValue checks that non-NULL value v matches the type t, unwrapping
// Nominal and Ref types to their wire scalar representations. A value of a
// tenant type over STRING follows the rule of tenant IDs. When anyDecimal
// is true (comparison contexts), DECIMAL precision and scale are not enforced.
func validateValue(v types.Value, t types.Type, anyDecimal bool) error {
	vt := t.ValueType().NonNull()
	if v.Kind() != vt.Kind() {
		return dberr.NewMsg(reasons.TypeMismatch, dberr.Sprintf("the value has the type %s, and the parameter has the type %s", dberr.IdentOf(v.Kind()), dberr.IdentOf(t)))
	}
	if err := types.CheckTenantValue(t, v); err != nil {
		return err
	}
	// The other scalar kinds require no structural or range check beyond kind.
	switch vt.Kind() {
	case types.Decimal:
		if !anyDecimal && !v.AsDecimal().FitsIn(vt.Precision(), vt.Scale()) {
			return dberr.NewMsg(reasons.ValueOutOfRange, dberr.Sprintf("the value does not fit %s: it has more than %d digits after the point, or more than %d digits before it", dberr.IdentOf(t), vt.Scale(), vt.Precision()-vt.Scale()))
		}
	case types.String:
		if !utf8.ValidString(v.AsString()) {
			return dberr.New(reasons.InvalidValue, "the STRING value is not valid UTF-8")
		}
	case types.Array:
		_, err := validateElems(v, vt.Elem(), anyDecimal)
		return err
	case types.Map:
		for j := range v.Entries() {
			k, val := v.Entry(j)
			if k.IsNull() {
				return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the key of the entry %d of the Map is NULL; a Map has no NULL key", j+1))
			}
			if err := validateValue(k, vt.Key(), anyDecimal); err != nil {
				return withinPart(err, dberr.Sprintf("the key of the entry %d of the Map", j+1))
			}
			if val.IsNull() {
				return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the value of the entry %d of the Map is NULL; a Map has no NULL value", j+1))
			}
			if err := validateValue(val, vt.Value(), anyDecimal); err != nil {
				return withinPart(err, dberr.Sprintf("the value of the entry %d of the Map", j+1))
			}
		}
	case types.Struct:
		fs := v.Fields()
		tfs := vt.Fields()
		if len(fs) != len(tfs) {
			return dberr.NewMsg(reasons.TypeMismatch, dberr.Sprintf("the Struct value has %d fields, and the type %s has %d", len(fs), dberr.IdentOf(t), len(tfs)))
		}
		for j, f := range tfs {
			fieldName, _ := vt.FieldName(j)
			if fs[j].IsNull() {
				if !f.Type.Nullable() {
					return dberr.NewMsg(reasons.InvalidValue, dberr.Sprintf("the field %s of the Struct is NULL, and its type %s does not allow NULL", dberr.IdentOf(fieldName), dberr.IdentOf(f.Type)))
				}
				continue
			}
			if err := validateValue(fs[j], f.Type, anyDecimal); err != nil {
				return withinPart(err, dberr.Sprintf("the field %s of the Struct", dberr.IdentOf(fieldName)))
			}
		}
	case types.Bool, types.Int64, types.Uint64, types.Float64, types.Bytes,
		types.UUID, types.Timestamp, types.Date, types.Interval, types.JSON, types.Nominal:
	}
	return nil
}

// withinPart returns err with place prefixed to its message, keeping its
// reason and metadata.
func withinPart(err error, place dberr.Msg) error {
	var e *dberr.Error
	if !errors.As(err, &e) {
		return fmt.Errorf("%s: %w", place, err)
	}
	return e.WithinMsg(place)
}
