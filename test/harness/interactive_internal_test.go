package harness

import (
	"errors"
	"testing"
)

// The outcome of a Transaction follows from what its client sent: it did
// not commit without CommitTx, whatever the error, and its outcome is
// unknown after CommitTx without an answer.
func TestTransactionOutcomeFollowsWhatTheClientSent(t *testing.T) {
	transport := errors.New("the connection ended")
	for _, tc := range []struct {
		name string
		run  txRun
		want Outcome
	}{
		{"committed", txRun{finish: FinishCommit}, OK},
		{"a rollback", txRun{finish: FinishRollback}, Fail},
		{"a cut before CommitTx", txRun{cut: true, err: errClientCut}, Fail},
		{"an error of the connection before CommitTx", txRun{err: transport}, Fail},
		{"a cut after CommitTx", txRun{finish: FinishCommit, cut: true, err: errClientCut}, Unknown},
		{"an error of the connection after CommitTx", txRun{finish: FinishCommit, err: transport}, Unknown},
	} {
		got, _, _, err := transactionOutcome(tc.run, false)
		if err != nil || got != tc.want {
			t.Errorf("%s: transactionOutcome = %s, %v, want %s", tc.name, got, err, tc.want)
		}
	}
}
