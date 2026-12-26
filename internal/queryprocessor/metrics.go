package queryprocessor

import "time"

// Metrics records the metrics of the transactions. Its methods are safe for
// concurrent use.
type Metrics interface {
	// TxCommitted counts one transaction of the kind kind that committed.
	TxCommitted(kind string)
	// TxConflicted counts one conflict of a transaction of the kind kind,
	// also when the leader runs the transaction again.
	TxConflicted(kind string)
	// TxCommitTook records the time d from the request to commit a
	// transaction until its commit was final.
	TxCommitTook(d time.Duration)
	// TxHistoryLimitConflicted counts one conflict of a transaction of the
	// kind kind because the history of the committed writes dropped an
	// entry after its snapshot for its age or at its limit. TxConflicted
	// counts it too.
	TxHistoryLimitConflicted(kind string)
	// InProgress records the number n of the transactions or the queries of
	// the kind kind in progress.
	InProgress(kind string, n int)
	// IdempotencyRecords records the number n of the records of the
	// idempotency keys, and their size in the bytes of their keys and
	// values.
	IdempotencyRecords(n, bytes int64)
}

// The kinds of the transactions and the queries in the metrics.
const (
	kindBatch       = "BATCH_TX"
	kindInteractive = "INTERACTIVE_TX"
	kindQuery       = "QUERY"
)

// noMetrics records nothing.
type noMetrics struct{}

func (noMetrics) TxCommitted(string)              {}
func (noMetrics) TxConflicted(string)             {}
func (noMetrics) TxCommitTook(time.Duration)      {}
func (noMetrics) TxHistoryLimitConflicted(string) {}
func (noMetrics) InProgress(string, int)          {}
func (noMetrics) IdempotencyRecords(int64, int64) {}
