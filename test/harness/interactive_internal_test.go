package harness

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/test/harness/history"
)

// The outcome of a Transaction follows from what its client sent: it did
// not commit without CommitTx, whatever the error, and its outcome is
// unknown after CommitTx without an answer.
func TestTransactionOutcomeFollowsWhatTheClientSent(t *testing.T) {
	transport := errors.New("the connection ended")
	for _, tc := range []struct {
		name string
		run  txRun
		want history.Outcome
	}{
		{"committed", txRun{finish: history.FinishCommit}, history.OK},
		{"a rollback", txRun{finish: history.FinishRollback}, history.Fail},
		{"a cut before CommitTx", txRun{cut: true, err: errClientCut}, history.Fail},
		{"an error of the connection before CommitTx", txRun{err: transport}, history.Fail},
		{"a cut after CommitTx", txRun{finish: history.FinishCommit, cut: true, err: errClientCut}, history.Unknown},
		{"an error of the connection after CommitTx", txRun{finish: history.FinishCommit, err: transport}, history.Unknown},
	} {
		got, _, _, err := transactionOutcome(tc.run, false, false)
		if err != nil || got != tc.want {
			t.Errorf("%s: transactionOutcome = %s, %v, want %s", tc.name, got, err, tc.want)
		}
	}
}
