package cast_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/jsonvalue"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/numeric"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
)

// The error types of the packages of values are each a types.ReasonError.
var _ = []types.ReasonError{(*decimal.Error)(nil), (*numeric.Error)(nil), (*jsonvalue.Error)(nil), (*jsonvalue.PathError)(nil), (*uuidvalue.Error)(nil)}

// ValueError gives the error of the DB with the reason and the message of
// the failure of each package of values, whose message holds no part of the
// text. It keeps an error of the DB, and an error that is neither.
func TestValueErrorKeepsTheReasonAndTheMessageOfAValueError(t *testing.T) {
	const secret = "secret"
	failure := func(_ any, err error) error { return err }
	jsonFailure := func(_ jsonvalue.Doc, err *jsonvalue.Error) error { return err }
	pathFailure := func(_ jsonvalue.Path, err *jsonvalue.PathError) error { return err }
	uuidFailure := func(_ [16]byte, err *uuidvalue.Error) error { return err }
	for _, c := range []struct {
		name   string
		err    error
		reason reasons.Error
	}{
		{"decimal.Parse of a letter", failure(decimal.Parse("1" + secret)), reasons.InvalidValue},
		{"decimal.Parse of too many digits", failure(decimal.Parse(strings.Repeat("9", decimal.MaxDigits+1))), reasons.ValueOutOfRange},
		{"numeric.ParseInt64 of a letter", failure(numeric.ParseInt64(secret)), reasons.InvalidValue},
		{"numeric.ParseInt64 out of range", failure(numeric.ParseInt64("99999999999999999999")), reasons.ValueOutOfRange},
		{"jsonvalue.Parse of a cut document", jsonFailure(jsonvalue.Parse(`{"` + secret + `"`)), reasons.InvalidValue},
		{"jsonvalue.ParsePath of no $", pathFailure(jsonvalue.ParsePath(secret)), reasons.InvalidValue},
		{"uuidvalue.Parse of a short text", uuidFailure(uuidvalue.Parse(secret)), reasons.InvalidValue},
	} {
		got, ok := errors.AsType[*dberr.Error](types.ValueError(c.err))
		if !ok || got.Reason() != c.reason || got.Error() != c.err.Error() || strings.Contains(got.Error(), secret) {
			t.Errorf("ValueError of %s (%v) = %v, want %s with the same message and no part of the text", c.name, c.err, got, c.reason.Reason())
		}
	}
	db := dberr.New(reasons.TypeMismatch, "the types differ")
	if got := types.ValueError(db); !errors.Is(got, db) {
		t.Errorf("ValueError of an error of the DB = %v, want the error itself", got)
	}
	plain := errors.New("a failure of a read")
	if got := types.ValueError(plain); !errors.Is(got, plain) {
		t.Errorf("ValueError of another error = %v, want the error itself", got)
	}
}
