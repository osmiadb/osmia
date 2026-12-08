package queryprocessor

import (
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// paramTypes returns the types that the values params give, in their order.
// It fails with TYPE_MISMATCH when the elements of an Array or the entries of
// a Map in a value have different types.
func paramTypes(params []types.Value) ([]types.Type, error) {
	typs := make([]types.Type, len(params))
	for i, v := range params {
		t, err := types.TypeOf(v)
		if err != nil {
			return nil, ofParameter(err, i)
		}
		typs[i] = t
	}
	return typs, nil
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
