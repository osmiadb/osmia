package types

import (
	"errors"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// ReasonError is the failure of a package of values to read a text as a
// value, or to convert a value: the error types of the packages decimal,
// numeric, jsonvalue, and uuidvalue. Each builds its message with
// dberr.Sprintf, from positions, offsets, sizes, numbers of digits, the
// names of types, and limits, and never from a value of the data.
type ReasonError interface {
	error
	// Reason returns the error of the list that the failure is.
	Reason() reasons.Error
	// Msg returns the message, the text of Error.
	Msg() dberr.Msg
}

// ValueError returns err as an error of the DB: err itself when it is one
// already, the error with the reason and the message of the ReasonError in
// err, or err itself when it holds none.
func ValueError(err error) error {
	if _, ok := errors.AsType[*dberr.Error](err); ok {
		return err
	}
	r, ok := errors.AsType[ReasonError](err)
	if !ok {
		return err
	}
	return dberr.NewMsg(r.Reason(), r.Msg())
}
