package check

import (
	"fmt"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// The checks of the analytic queries compare the rows of GROUP BY ... FILL,
// approx_count_distinct, and approx_percentile with the model of the
// queries (sqlmodel), with the other reads. CheckAnalytics checks the
// refusals of FILL and the pairs of reads that the server folds.

// CheckAnalytics checks the analytic queries of the history ops: a
// statement that the rules of FILL refuse with INVALID_REQUEST, or whose
// FILL makes more than sqlmodel.MaxFillBuckets buckets, fails with that reason, and
// the two reads of a pair of foldPairTag return the same rows. The other
// checks run the rows and the other errors of the queries with the model
// of the expressions and of GROUP BY.
func CheckAnalytics(ops []history.Op) []history.Violation {
	return checkAnalytics(ops, nil)
}

// CheckAnalytics checks the analytic queries of the history that c checked,
// reusing its parsed statements.
func (c *TxChecker) CheckAnalytics() []history.Violation {
	return checkAnalytics(c.ops, c.statements)
}

func checkAnalytics(ops []history.Op, parsed [][]syntax.Statement) []history.Violation {
	var vs []history.Violation
	add := func(invariant, format string, args ...any) {
		vs = append(vs, history.Violation{Check: history.CheckNameHistory, Invariant: invariant, Message: fmt.Sprintf(format, args...)})
	}
	for i, op := range ops {
		if op.Request == nil || Replayed(op) {
			continue
		}
		if foldPair(op) {
			res := results(op)
			if op.Outcome == history.OK && len(res) == 2 && !slices.Equal(sqlmodel.ResultSet(res[0].Rows), sqlmodel.ResultSet(res[1].Rows)) {
				add("TX-5", "operation %d reads the same rows with a condition that the server folds for each tenant and with the condition in another form, and they return %d and %d rows: %s", op.ID, len(res[0].Rows), len(res[1].Rows), describeRowDiff("the folded read", sqlmodel.ResultSet(res[0].Rows), "the other read", sqlmodel.ResultSet(res[1].Rows)))
			}
			continue
		}
		for j, st := range op.Request.Steps() {
			var stmt syntax.Statement
			if i < len(parsed) && j < len(parsed[i]) {
				stmt = parsed[i][j]
			} else if p, perr := syntax.Parse(st.SQL); perr == nil {
				stmt = p.Statement
			}
			if stmt == nil {
				continue
			}
			want, counted := fillRefusal(stmt, st.Params)
			switch {
			case want != "" && op.Outcome == history.OK:
				add("TX-3", "operation %d succeeded, and the rules of FILL refuse its statement %d with %s", op.ID, j, want)
			case want != "" && op.Outcome == history.Fail && op.Reason != want && statementReason(op.Reason):
				add("TX-4", "operation %d failed with %q, and the rules of FILL refuse its statement %d with %s", op.ID, describeError(op), j, want)
			case want == "" && counted && op.Outcome == history.Fail && op.Reason == reasons.SizeLimitExceeded.Reason():
				add("TX-4", "operation %d failed with SIZE_LIMIT_EXCEEDED, and the FILL of its statement %d makes %d buckets or fewer", op.ID, j, sqlmodel.MaxFillBuckets)
			}
		}
	}
	return vs
}

// foldPair reports whether op is a pair of reads marked with the SQL comment
// tag workload.FoldPairTag, which syntax.Parse discards.
func foldPair(op history.Op) bool {
	steps := op.Request.Steps()
	return len(steps) == 2 && strings.HasPrefix(steps[0].SQL, workload.FoldPairTag) && strings.HasPrefix(steps[1].SQL, workload.FoldPairTag)
}

// statementReason reports whether reason is the reason of an error of a
// statement, which the server gives after it reads the statement, and not
// of an error before, such as of a leader.
func statementReason(reason string) bool {
	switch reason {
	case reasons.SqlSyntax.Reason():
		return true
	}
	return sqlmodel.FailureOf(reason) != 0
}

// fillRefusal returns the reason with which the server refuses stmt with
// params for its FILL (sqlmodel.Fill): INVALID_REQUEST of a rule of the
// clause, and SIZE_LIMIT_EXCEEDED of more than sqlmodel.MaxFillBuckets
// buckets. It returns "" when stmt has no FILL, or when the rules of FILL
// do not refuse it, and then counted says whether its FILL makes
// sqlmodel.MaxFillBuckets buckets or fewer.
func fillRefusal(stmt syntax.Statement, params []history.Value) (reason string, counted bool) {
	q, ok := stmt.(*syntax.Query)
	if !ok || len(q.Selects) != 1 || q.Selects[0].Fill == nil {
		return "", false
	}
	fails, ok, err := sqlmodel.Fill(q.Selects[0], params)
	switch {
	case err != nil:
		return "", false
	case fails&sqlmodel.FailRequest != 0:
		return reasons.InvalidRequest.Reason(), false
	case fails&sqlmodel.FailSize != 0:
		return reasons.SizeLimitExceeded.Reason(), false
	}
	return "", ok
}
