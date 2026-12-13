package bind

import (
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// computedMax is the limit of the size of a value that an expression
// computes, in the bytes that account.ValueMemorySize counts for the value. An
// operator, a function, a composite literal, and a CAST check each value that
// they build with checkComputed: a value in the middle of an expression, and
// the value of the whole expression. A value of a column or of a parameter is
// not built by the expression, so the limits of a row and of a request hold it.
const computedMax = 32 << 20

// checkComputed returns nil when size, the size of a value that what at the
// offset at of the statement computes, is at most computedMax. Otherwise it
// returns SIZE_LIMIT_EXCEEDED with the limit computed_value. what names the
// operator or the function, such as "the operator ||". size comes from
// account.ValueMemorySize, or from account.BytesMemorySize for a value of STRING
// or BYTES, which a caller can check before it builds the value.
func checkComputed(size int, what string, at int) error {
	if size <= computedMax {
		return nil
	}
	//msgcheck:allow what is a constant of the callers, and the offset and the sizes are numbers
	return dberr.New(reasons.SizeLimitExceeded, fmt.Sprintf("%s at the offset %d computes a value of %d bytes, over the limit of %d bytes of a value that an expression computes", what, at, size, computedMax),
		dberr.Field(reasons.MetadataLimit, "computed_value"))
}
