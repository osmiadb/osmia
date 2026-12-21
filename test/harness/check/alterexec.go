package check

import (
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/ddlcheck"
	"github.com/osmiadb/osmia/test/harness/history"
)

// IsAlterEventsName reports whether name is the name of a Stream or a Queue
// of the changes.
func IsAlterEventsName(name string) bool { return checkcore.IsAlterEventsName(name) }

// EventAlters reports whether steps are ALTER STREAM and ALTER QUEUE
// statements of the objects of the changes.
func EventAlters(steps []history.Step) bool { return checkcore.EventAlters(steps) }

// SeqEqualRead returns the sequence number of the statement q of the step
// when it reads the events of one sequence number on one page: its WHERE is
// _seq = <integer>, and it has no LIMIT, no parameter, and no page size.
// ok is false for another statement.
func SeqEqualRead(q *syntax.Query, step history.Step) (seq uint64, ok bool) {
	return ddlcheck.SeqEqualRead(q, step)
}
