package harness

import (
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// alterKey is the idempotency key of the batch of ALTER TABLE of the tests of
// CheckOnlineChanges.
const alterKey = "ddl-m-7"

// alterOps returns the history of one batch of ALTER TABLE with the key
// alterKey, which succeeded.
func alterOps() []Op {
	return []Op{{ID: 0, Request: &Request{Method: MethodExecuteTx, Key: alterKey, Steps: []Step{{SQL: "ALTER TABLE t ADD COLUMN c Nullable(INT64)"}}}, Outcome: OK, Invoked: 0, Ended: 1}}
}

// alterFrames returns the frames of the entry of the batch of alterOps on
// Meta at LSN 5, with the mutations more, and of its sync to the global
// shard, with the mutations sync.
func alterFrames(t *testing.T, more, sync []logentry.Mutation) []commitlog.FrameEntry {
	t.Helper()
	prefix, err := keyspace.IdempotencyKeyPrefix(keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	record := logentry.TablePut{Key: append(prefix, alterKey...), Value: []byte("r")}
	def := logentry.TablePut{Key: catalog.DescriptorKey(41), Value: []byte("d")}
	meta, err := logentry.EncodeEntry(logentry.Entry{LSN: 5, LeaderTime: time.Unix(1, 0), Mutations: append([]logentry.Mutation{def, record}, more...)})
	if err != nil {
		t.Fatal(err)
	}
	data, err := logentry.EncodeEntry(logentry.Entry{LSN: 3, LeaderTime: time.Unix(1, 0), CatalogVersion: 5, Mutations: append([]logentry.Mutation{def}, sync...)})
	if err != nil {
		t.Fatal(err)
	}
	return []commitlog.FrameEntry{{ShardID: shardmap.MetaID, LSN: 5, Data: meta}, {ShardID: shardmap.GlobalID, LSN: 3, Data: data}}
}

// onlineReports fails the test unless vs is one violation of invariant whose
// message holds each of the texts.
func onlineReports(t *testing.T, vs []Violation, invariant string, texts ...string) {
	t.Helper()
	if len(vs) != 1 || vs[0].Check != CheckNameOnline || vs[0].Invariant != invariant {
		t.Fatalf("got the violations %v, want one of %s", vs, invariant)
	}
	for _, text := range texts {
		if !strings.Contains(vs[0].Message, text) {
			t.Errorf("the violation %q does not say %q", vs[0], text)
		}
	}
}

// TestCheckOnlineChangesReportsARewriteOfRows gives CheckOnlineChanges the
// entries of an immediate ALTER TABLE that write a row: on Meta, and in the
// sync to a Data Shard. Each breaks OP-1. The same entries without the row,
// and a sync that deletes the rows of a table whose definition it deletes,
// break nothing.
func TestCheckOnlineChangesReportsARewriteOfRows(t *testing.T) {
	row, err := keyspace.TableRowPrefix(41, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	put := logentry.TablePut{Key: append(row, 1), Value: []byte("v")}
	if vs := CheckOnlineChanges(alterFrames(t, nil, nil), alterOps()); len(vs) > 0 {
		t.Fatalf("an ALTER TABLE that writes only its definition: got the violations %v, want none", vs)
	}
	onlineReports(t, CheckOnlineChanges(alterFrames(t, []logentry.Mutation{put}, nil), alterOps()), "OP-1", "of an immediate ALTER TABLE writes the key")
	onlineReports(t, CheckOnlineChanges(alterFrames(t, nil, []logentry.Mutation{put}), alterOps()), "OP-1", "of the sync of the immediate ALTER TABLE of the catalog version 5 writes the row")
	span := keyspace.TableRowGroupSpan(41)
	rows := logentry.TableDeleteRange{Lower: span.Start, Upper: span.End}
	onlineReports(t, CheckOnlineChanges(alterFrames(t, nil, []logentry.Mutation{rows}), alterOps()), "OP-1", "deletes the range", "whose definition stays")
	onlineReports(t, CheckOnlineChanges(alterFrames(t, nil, []logentry.Mutation{logentry.ColumnarDelete{TableID: 41}}), alterOps()), "OP-1", "deletes rows of the Append-Only table 41")
	drop := logentry.TableDelete{Key: catalog.DescriptorKey(41)}
	if vs := CheckOnlineChanges(alterFrames(t, nil, []logentry.Mutation{drop, rows}), alterOps()); len(vs) > 0 {
		t.Fatalf("a sync that also drops the table: got the violations %v, want none", vs)
	}
}

// straddleOps returns the history of a Transaction of the kind kind across
// the DROP COLUMN of the same worker, which ends with the outcome and the
// reason, and of the change, which ends with drop.
func straddleOps(kind string, outcome Outcome, reason string, drop Outcome) []Op {
	return []Op{
		{ID: 0, Worker: 3, Request: &Request{Method: MethodTransaction, Straddle: kind, Steps: []Step{{SQL: "SELECT k, d FROM t WHERE k = 1"}}}, Outcome: outcome, Reason: reason, Invoked: 0, Ended: 5},
		{ID: 1, Worker: 3, Request: &Request{Method: MethodExecuteTx, Key: "ddl-m-1", Steps: []Step{{SQL: "ALTER TABLE t DROP COLUMN d"}}}, Outcome: drop, Invoked: 2, Ended: 3},
	}
}

// partStraddleOps returns the history of two Transactions of the same
// worker across a SET DEFAULT and a SET DATA TYPE in one batch, as
// partStraddle sends them: the Transaction of the kind
// StraddleUsedPartWrite, which ends with the outcome used and the reason
// usedReason, runs around the Transaction of the kind
// StraddleUnusedPartWrite, which ends with the outcome unused and the
// reason unusedReason, and the change, which succeeds.
func partStraddleOps(used Outcome, usedReason string, unused Outcome, unusedReason string) []Op {
	return []Op{
		{ID: 0, Worker: 3, Request: &Request{Method: MethodTransaction, Straddle: StraddleUsedPartWrite, Steps: []Step{{SQL: "INSERT INTO t (k) VALUES (1)"}}}, Outcome: used, Reason: usedReason, Invoked: 0, Ended: 7},
		{ID: 1, Worker: 3, Request: &Request{Method: MethodTransaction, Straddle: StraddleUnusedPartWrite, Steps: []Step{{SQL: "UPDATE t SET u = 'a' WHERE k = 2"}}}, Outcome: unused, Reason: unusedReason, Invoked: 1, Ended: 5},
		{ID: 2, Worker: 3, Request: &Request{Method: MethodExecuteTx, Key: "ddl-m-1", Steps: []Step{{SQL: "ALTER TABLE t ALTER COLUMN v SET DEFAULT 'y'"}, {SQL: "ALTER TABLE t ALTER COLUMN p SET DATA TYPE DECIMAL(12, 2)"}}}, Outcome: OK, Invoked: 2, Ended: 3},
	}
}

// TestCheckOnlineChangesReportsASpuriousConflict gives CheckOnlineChanges the
// Transactions across a DROP COLUMN: one that touched no dropped column and
// failed breaks OP-1, as does one across a DROP INDEX that scanned no entry
// of the index and failed, and one that read the dropped column and wrote,
// or wrote it, and committed breaks TX-3. Those that ended as the rules say, and those
// whose change failed, break nothing.
func TestCheckOnlineChangesReportsASpuriousConflict(t *testing.T) {
	conflict, notFound := reasons.TxConflict.Reason(), reasons.ObjectNotFound.Reason()
	for _, tc := range []struct {
		kind, reason string
		outcome      Outcome
	}{
		{StraddleReadOnly, "", OK},
		{StraddleDisjointWrite, "", OK},
		{StraddleWriteDropped, notFound, Fail},
		{StraddleReadDroppedWrite, conflict, Fail},
		{StraddleDisjointWrite, reasons.LeaderUnavailable.Reason(), Fail},
		{StraddleIndexDisjointWrite, "", OK},
	} {
		if vs := CheckOnlineChanges(nil, straddleOps(tc.kind, tc.outcome, tc.reason, OK)); len(vs) > 0 {
			t.Errorf("a Transaction of the kind %s that ended with %s %s: got the violations %v, want none", tc.kind, tc.outcome, tc.reason, vs)
		}
	}
	if vs := CheckOnlineChanges(nil, straddleOps(StraddleDisjointWrite, Fail, conflict, Fail)); len(vs) > 0 {
		t.Errorf("a Transaction whose change failed: got the violations %v, want none", vs)
	}
	onlineReports(t, CheckOnlineChanges(nil, straddleOps(StraddleDisjointWrite, Fail, conflict, OK)), "OP-1", "failed with TX_CONFLICT, and the change gives it a commit")
	onlineReports(t, CheckOnlineChanges(nil, straddleOps(StraddleReadOnly, Fail, notFound, OK)), "OP-1", "failed with OBJECT_NOT_FOUND")
	onlineReports(t, CheckOnlineChanges(nil, straddleOps(StraddleIndexDisjointWrite, Fail, conflict, OK)), "OP-1", "of the kind index_disjoint_write", "failed with TX_CONFLICT")
	onlineReports(t, CheckOnlineChanges(nil, straddleOps(StraddleReadDroppedWrite, Fail, notFound, OK)), "OP-1", "the change gives it TX_CONFLICT")
	onlineReports(t, CheckOnlineChanges(nil, straddleOps(StraddleReadDroppedWrite, OK, "", OK)), "TX-3", "committed")
	onlineReports(t, CheckOnlineChanges(nil, straddleOps(StraddleWriteDropped, OK, "", OK)), "TX-3", "gives it OBJECT_NOT_FOUND")
}

// TestCheckOnlineChangesReportsAWriteAcrossAChangeOfAPartThatItUsed gives
// CheckOnlineChanges the two Transactions across a change of the parts of
// the definitions of columns: the one that used a part that the change
// changed, and wrote, and the one that used none. The first fails with
// TX_CONFLICT and the second commits, which breaks nothing, also when a
// server that stops answers neither. A commit of the first breaks TX-3,
// and a conflict of the second, or another error of either, OP-1.
func TestCheckOnlineChangesReportsAWriteAcrossAChangeOfAPartThatItUsed(t *testing.T) {
	conflict, unavailable := reasons.TxConflict.Reason(), reasons.LeaderUnavailable.Reason()
	if vs := CheckOnlineChanges(nil, partStraddleOps(Fail, conflict, OK, "")); len(vs) > 0 {
		t.Fatalf("Transactions that ended as the change gives them: got the violations %v, want none", vs)
	}
	if vs := CheckOnlineChanges(nil, partStraddleOps(Fail, unavailable, Fail, unavailable)); len(vs) > 0 {
		t.Fatalf("Transactions without an answer of the server: got the violations %v, want none", vs)
	}
	onlineReports(t, CheckOnlineChanges(nil, partStraddleOps(OK, "", OK, "")), "TX-3", "operation 0, a Transaction of the kind used_part_write across the change of operation 2, committed", "gives it TX_CONFLICT")
	onlineReports(t, CheckOnlineChanges(nil, partStraddleOps(Fail, conflict, Fail, conflict)), "OP-1", "operation 1, a Transaction of the kind unused_part_write", "failed with TX_CONFLICT, and the change gives it a commit")
	onlineReports(t, CheckOnlineChanges(nil, partStraddleOps(Fail, reasons.TypeMismatch.Reason(), OK, "")), "OP-1", "operation 0", "failed with TYPE_MISMATCH, and the change gives it TX_CONFLICT")
}

// TestCheckOnlineChangesReportsARequestOnAnOldDefinition gives
// CheckOnlineChanges the requests of the worker of the changes: one that
// fails with TYPE_MISMATCH after the requests before it succeeded breaks
// SH-3, and no request after a request that did not succeed counts. The
// TYPE_MISMATCH of a request of another worker is for checkErrors.
func TestCheckOnlineChangesReportsARequestOnAnOldDefinition(t *testing.T) {
	planned := func(id int, outcome Outcome, reason string) Op {
		return Op{ID: id, Request: &Request{Method: MethodExecuteTx, Planned: true, MinCatalogVersion: "9", Steps: []Step{{SQL: "INSERT INTO t (k, s) VALUES (1, ?)"}}}, Outcome: outcome, Reason: reason, Invoked: 2 * id, Ended: 2*id + 1}
	}
	mismatch := reasons.TypeMismatch.Reason()
	if vs := CheckOnlineChanges(nil, []Op{planned(0, OK, ""), planned(1, OK, "")}); len(vs) > 0 {
		t.Fatalf("requests that succeeded: got the violations %v, want none", vs)
	}
	onlineReports(t, CheckOnlineChanges(nil, []Op{planned(0, OK, ""), planned(1, Fail, mismatch), planned(2, Fail, mismatch)}), "SH-3", "operation 1 of the worker of the changes", "TYPE_MISMATCH")
	if vs := CheckOnlineChanges(nil, []Op{planned(0, Unknown, ""), planned(1, Fail, mismatch)}); len(vs) > 0 {
		t.Fatalf("a request after one whose outcome is unknown: got the violations %v, want none", vs)
	}
	other := planned(0, Fail, mismatch)
	other.Request.Planned = false
	if vs := CheckOnlineChanges(nil, []Op{other}); len(vs) > 0 {
		t.Fatalf("a request of another worker: got the violations %v, want none", vs)
	}
}

// TestCheckOnlineChangesReportsAnyOtherFailureOfAStraddle gives
// CheckOnlineChanges Transactions across a drop that fail with a reason
// that is neither the one that the change gives them nor one without an
// answer of the server: each breaks OP-1.
func TestCheckOnlineChangesReportsAnyOtherFailureOfAStraddle(t *testing.T) {
	for _, kind := range []string{StraddleReadOnly, StraddleDisjointWrite, StraddleIndexDisjointWrite, StraddleWriteDropped, StraddleReadDroppedWrite} {
		for _, reason := range []string{reasons.NotNullViolation.Reason(), reasons.TypeMismatch.Reason(), reasons.ObjectAlreadyExists.Reason()} {
			vs := CheckOnlineChanges(nil, straddleOps(kind, Fail, reason, OK))
			if len(vs) != 1 || vs[0].Invariant != "OP-1" || !strings.Contains(vs[0].Message, "failed with "+reason) {
				t.Errorf("a Transaction of the kind %s that failed with %s: got the violations %v, want one of OP-1", kind, reason, vs)
			}
		}
		for _, reason := range []string{reasons.LeaderUnavailable.Reason(), ""} {
			if vs := CheckOnlineChanges(nil, straddleOps(kind, Fail, reason, OK)); len(vs) > 0 {
				t.Errorf("a Transaction of the kind %s without an answer of the server (%q): got the violations %v, want none", kind, reason, vs)
			}
		}
	}
}

// TestCheckOnlineChangesReportsAnyOtherFailureOfAPlannedRequest gives
// CheckOnlineChanges requests of the worker of the changes that fail with a
// reason that the plan does not give them: each is a violation, and a
// request after one without an answer of the server, which a fault ends,
// counts no more. The batch that fails by its plan fails with OBJECT_NOT_FOUND and
// breaks nothing; with another reason, it is a violation.
func TestCheckOnlineChangesReportsAnyOtherFailureOfAPlannedRequest(t *testing.T) {
	planned := func(id int, outcome Outcome, reason string) Op {
		return Op{ID: id, Request: &Request{Method: MethodExecuteTx, Planned: true, Steps: []Step{{SQL: "ALTER TABLE t ALTER COLUMN s DROP FIELD a"}}}, Outcome: outcome, Reason: reason, Invoked: 2 * id, Ended: 2*id + 1}
	}
	for _, reason := range []string{reasons.InvalidState.Reason(), reasons.SqlSyntax.Reason(), reasons.AssertionFailed.Reason()} {
		vs := CheckOnlineChanges(nil, []Op{planned(0, OK, ""), planned(1, Fail, reason)})
		if len(vs) != 1 || vs[0].Invariant != "OP-1" || !strings.Contains(vs[0].Message, "failed with "+reason) {
			t.Errorf("a planned request that failed with %s: got the violations %v, want one of OP-1", reason, vs)
		}
	}
	for _, reason := range []string{reasons.LeaderUnavailable.Reason(), ""} {
		if vs := CheckOnlineChanges(nil, []Op{planned(0, Fail, reason), planned(1, Fail, reasons.InvalidState.Reason())}); len(vs) > 0 {
			t.Errorf("a planned request after one without an answer of the server (%q): got the violations %v, want none", reason, vs)
		}
	}
	fails := planned(0, Fail, reasons.ObjectNotFound.Reason())
	fails.Request.FailsWith = reasons.ObjectNotFound.Reason()
	onlineReports(t, CheckOnlineChanges(nil, []Op{fails, planned(1, Fail, reasons.InvalidState.Reason())}), "OP-1", "operation 1")
	fails.Reason = reasons.InvalidState.Reason()
	onlineReports(t, CheckOnlineChanges(nil, []Op{fails}), "OP-1", "operation 0", "failed with INVALID_STATE")
}

// TestCheckOnlineChangesExcusesAPlannedBatchThatKeptConflicting gives
// CheckOnlineChanges a batch of the worker of the changes that failed with
// TX_CONFLICT, as the server fails a long batch that conflicted in each of
// its runs with the writes of the other workers to its rows: it breaks
// nothing, and a request after it counts no more. A planned Transaction
// that failed with TX_CONFLICT, which its plan does not give it, breaks
// OP-1.
func TestCheckOnlineChangesExcusesAPlannedBatchThatKeptConflicting(t *testing.T) {
	planned := func(id int, method string, outcome Outcome, reason string) Op {
		return Op{ID: id, Request: &Request{Method: method, Planned: true, MinCatalogVersion: "9", Steps: []Step{{SQL: "UPDATE t SET w = NULL WHERE k = 0"}}}, Outcome: outcome, Reason: reason, Invoked: 2 * id, Ended: 2*id + 1}
	}
	conflict := reasons.TxConflict.Reason()
	if vs := CheckOnlineChanges(nil, []Op{planned(0, MethodExecuteTx, OK, ""), planned(1, MethodExecuteTx, Fail, conflict), planned(2, MethodExecuteTx, Fail, reasons.TypeMismatch.Reason())}); len(vs) > 0 {
		t.Fatalf("a planned batch that kept conflicting, and a request after it: got the violations %v, want none", vs)
	}
	onlineReports(t, CheckOnlineChanges(nil, []Op{planned(0, MethodExecuteTx, OK, ""), planned(1, MethodTransaction, Fail, conflict)}), "OP-1", "operation 1 of the worker of the changes", "failed with TX_CONFLICT")
}
