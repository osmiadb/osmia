package check

import (
	"errors"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/tablecheck"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func rowStatement(s syntax.Statement) (names []string, ok bool) {
	return tablecheck.RowStatement(s)
}

func errorAsRefusal(err error) (*sqlmodel.Refusal, bool) {
	return errors.AsType[*sqlmodel.Refusal](err)
}

func errorAsFail(err error) (*sqlmodel.FailError, bool) {
	return errors.AsType[*sqlmodel.FailError](err)
}
