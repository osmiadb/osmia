package queryprocessor

import (
	"errors"
	"strconv"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// AtStep returns err, the error of the statement at index step of its batch,
// with the number of the statement in the metadata. The error of the list
// that err holds comes first in the result, with the number added, and err
// stays in the chain of the result, so that errors.Is still finds what err
// wraps. AtStep returns a defect as it is.
func AtStep(step int, err error) error {
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() == reasons.Internal {
		return err
	}
	//msgcheck:allow the value is the decimal digits of the position of the statement in its batch
	return errors.Join(e.With(dberr.Field(reasons.MetadataStepIndex, strconv.Itoa(step))), err)
}
