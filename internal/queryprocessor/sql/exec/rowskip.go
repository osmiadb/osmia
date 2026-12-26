package exec

import (
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
)

func notRowCatchable(*dberr.Error) bool { return false }

var rowCatchableReasonChecks = reasons.NewTable(reasons.Cases[func(*dberr.Error) bool]{
	InvalidValue:       func(*dberr.Error) bool { return true },
	ValueOutOfRange:    func(*dberr.Error) bool { return true },
	DivisionByZero:     func(*dberr.Error) bool { return true },
	TenantMismatch:     func(*dberr.Error) bool { return true },
	NotNullViolation:   func(*dberr.Error) bool { return true },
	CheckViolation:     func(*dberr.Error) bool { return true },
	UniqueViolation:    func(*dberr.Error) bool { return true },
	ReferenceViolation: func(*dberr.Error) bool { return true },
	NamedEventExists:   func(*dberr.Error) bool { return true },
	DependentsExist:    func(*dberr.Error) bool { return true },
	SizeLimitExceeded: func(e *dberr.Error) bool {
		switch limit, _ := e.Value(reasons.MetadataLimit); limit {
		case "computed_value", "row", "event", "row_delete_writes":
			return true
		}
		return false
	},
	TxConflict:            notRowCatchable,
	LeaderUnavailable:     notRowCatchable,
	IssuerKeysUnavailable: notRowCatchable,
	CommitResultUnknown:   notRowCatchable,
	QueryKilled:           notRowCatchable,
	AssertionFailed:       notRowCatchable,
	ReceiptInvalid:        notRowCatchable,
	WatermarkInvalid:      notRowCatchable,
	IdempotencyKeyReused:  notRowCatchable,
	JobInProgress:         notRowCatchable,
	InvalidState:          notRowCatchable,
	TenantNotDrained:      notRowCatchable,
	TenantFenced:          notRowCatchable,
	ObjectAlreadyExists:   notRowCatchable,
	ObjectNotFound:        notRowCatchable,
	SqlSyntax:             notRowCatchable,
	TypeMismatch:          notRowCatchable,
	InvalidRequest:        notRowCatchable,
	BufferFull:            notRowCatchable,
	TenantQuotaExceeded:   notRowCatchable,
	DiskFull:              notRowCatchable,
	TxTooLarge:            notRowCatchable,
	SnapshotExpired:       notRowCatchable,
	ServerBusy:            notRowCatchable,
	DeadlineExceeded:      notRowCatchable,
	Cancelled:             notRowCatchable,
	PermissionDenied:      notRowCatchable,
	Unauthenticated:       notRowCatchable,
	Unimplemented:         notRowCatchable,
	Internal:              notRowCatchable,
})

// isRowCatchableError reports whether err is an error of one input row of a
// statement, which ON ROW ERROR SKIP catches: an error of the value, of the
// size, or of a constraint of the row. DEPENDENTS_EXIST is the error of a
// row whose DO UPDATE changes the values of a UNIQUE constraint that a link
// still names. Another error, such as an error of a
// limit of the statement or of the transaction, a conflict, or a defect,
// fails the statement.
func isRowCatchableError(err error) bool {
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		return false
	}
	return rowCatchableReasonChecks.Get(e.Reason())(e)
}

// rowErrorCollector collects the RowErrors of a statement with ON ROW ERROR
// SKIP, in the order of the input rows, and counts each in the working
// memory of the statement.
type rowErrorCollector struct {
	acct     *account.Statement
	recorded []dberr.RowError
}

// Add records err, the failure of the input row row, and returns nil when
// isRowCatchableError holds for err: the statement skips the row. It
// returns err itself for another error, which fails the statement. It
// fails with SIZE_LIMIT_EXCEEDED when the working memory of the statement
// cannot hold the RowError, and with INTERNAL when row is not after the
// row of the last RowError, or the metadata of err has a value that is not
// in the list of the values of its field.
func (c *rowErrorCollector) Add(row uint32, err error) error {
	if !isRowCatchableError(err) {
		return err
	}
	if n := len(c.recorded); n > 0 && row <= c.recorded[n-1].RowIndex {
		return dberr.Internal(fmt.Errorf("the input row %d failed after the input row %d", row, c.recorded[n-1].RowIndex))
	}
	e, _ := errors.AsType[*dberr.Error](err)
	re, ferr := dberr.AsRowError(e, row)
	if ferr != nil {
		return dberr.Internal(ferr)
	}
	if herr := c.acct.Hold(account.RowErrorMemorySize(re)); herr != nil {
		return herr
	}
	c.recorded = append(c.recorded, re)
	return nil
}

// mergeRowErrors returns the RowErrors of a and of b in the order of their
// input rows, in one pass. Each of a and b is in the order of its input
// rows. It fails with INTERNAL when an input row has two RowErrors, or a or
// b is not in order.
func mergeRowErrors(a, b []dberr.RowError) ([]dberr.RowError, error) {
	out := make([]dberr.RowError, 0, len(a)+len(b))
	i, j := 0, 0
	for i < len(a) || j < len(b) {
		var next dberr.RowError
		if j == len(b) || i < len(a) && a[i].RowIndex < b[j].RowIndex {
			next, i = a[i], i+1
		} else {
			next, j = b[j], j+1
		}
		if n := len(out); n > 0 && next.RowIndex <= out[n-1].RowIndex {
			return nil, dberr.Internal(fmt.Errorf("the input row %d has a RowError after the input row %d", next.RowIndex, out[n-1].RowIndex))
		}
		out = append(out, next)
	}
	return out, nil
}

// returnedIndicesCollector collects the position of the input row of each
// row that a statement returns, in the order of the rows, and counts each
// in the working memory of the statement.
type returnedIndicesCollector struct {
	acct    *account.Statement
	indices []uint32
}

// Add records row, the position of the input row of the next row that the
// statement returns. It fails with SIZE_LIMIT_EXCEEDED when the working
// memory of the statement cannot hold it, and with INTERNAL when row is not
// after the last position.
func (c *returnedIndicesCollector) Add(row uint32) error {
	if n := len(c.indices); n > 0 && row <= c.indices[n-1] {
		return dberr.Internal(fmt.Errorf("the input row %d returned a row after the input row %d", row, c.indices[n-1]))
	}
	if err := c.acct.Hold(account.ReturnedRowIndexBytes); err != nil {
		return err
	}
	c.indices = append(c.indices, row)
	return nil
}
