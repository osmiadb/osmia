package server

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/dberr"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/wirevalue"
)

// params returns the named parameters vs of a statement, in the order of
// their names, as the leader takes them: a Value with null is NULL, and a
// Value of another kind a value. A name that the map does not have leaves
// its parameter out. where names the statement in the messages, such as
// "the statement 2". A name that breaks the rule of the names of objects
// fails with INVALID_VALUE.
//
// It reads and checks each value as wirevalue.DecodeUntyped does, and fails
// with its error, with the name of the parameter in front of the message.
//
// The type of a parameter comes from its value: types.TypeOf gives it to
// bind, and the column that the parameter takes the place of gives the
// rest. The checks that need the type, such as the digits of a DECIMAL and a
// NULL in a field of a Struct, run when the statement writes the value.
func params(vs map[string]*osmiav1.Value, where string) (queryprocessor.ParamMap, error) {
	if len(vs) == 0 {
		return nil, nil
	}
	out := make(queryprocessor.ParamMap, len(vs))
	for _, name := range slices.Sorted(maps.Keys(vs)) {
		if err := types.CheckName("parameter", name); err != nil {
			return nil, err
		}
		v := vs[name]
		if _, ok := v.GetKind().(*osmiav1.Value_Null); ok {
			out[name] = queryprocessor.ParamSlot{State: queryprocessor.ParamNull, Value: types.Null()}
			continue
		}
		x, err := wirevalue.DecodeUntyped(v)
		if e, ok := errors.AsType[*dberr.Error](err); ok {
			//msgcheck:allow the name of a parameter follows the rule of the names of objects, which the loop checked, and where names the statement by its position
			return nil, e.Within(fmt.Sprintf("the parameter %s of %s", name, where))
		}
		if err != nil {
			return nil, err
		}
		out[name] = queryprocessor.ParamSlot{State: queryprocessor.ParamValue, Value: x}
	}
	return out, nil
}

// resultColumns returns the columns of a result as columns of osmia.v1.
func resultColumns(cols []queryprocessor.Column) []*osmiav1.Column {
	if cols == nil {
		return nil
	}
	out := make([]*osmiav1.Column, len(cols))
	for i, c := range cols {
		out[i] = &osmiav1.Column{Name: c.Name, Type: c.Type.String()}
	}
	return out
}

// row returns the values of one row, whose columns are cols, as a row of
// osmia.v1.
func row(values []types.Value, cols []queryprocessor.Column) *osmiav1.Row {
	r := &osmiav1.Row{Values: make([]*osmiav1.Value, len(values))}
	for i, v := range values {
		r.Values[i] = wirevalue.Encode(v, cols[i].Type)
	}
	return r
}

// stepResult returns the result of one statement of a batch as a StepResult
// of osmia.v1.
func stepResult(res queryprocessor.Result) *osmiav1.StepResult {
	out := &osmiav1.StepResult{
		Count:         res.Count,
		NextPageToken: res.NextPageToken,
		PrevPageToken: res.PrevPageToken,
	}
	if res.Columns != nil {
		out.Rows = &osmiav1.ResultSet{Columns: resultColumns(res.Columns), Rows: make([]*osmiav1.Row, len(res.Rows))}
		for i, r := range res.Rows {
			out.Rows.Rows[i] = row(r, res.Columns)
		}
	}
	if len(res.RowErrors) > 0 {
		out.RowErrors = make([]*osmiav1.RowError, len(res.RowErrors))
		for i, re := range res.RowErrors {
			out.RowErrors[i] = &osmiav1.RowError{RowIndex: re.RowIndex, Reason: re.Reason.Reason(), Message: re.Message, Metadata: re.Metadata}
		}
	}
	out.ReturnedRowIndices = res.ReturnedRowIndices
	return out
}
