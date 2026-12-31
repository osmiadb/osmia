package check

import (
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// alterKey is the idempotency key of the batch of ALTER TABLE of the tests of
// CheckOnlineChanges.
const alterKey = "ddl-m-7"

// alterOps returns the history of one batch of ALTER TABLE with the key
// alterKey, which succeeded.
func alterOps() []history.Op {
	return []history.Op{{ID: 0, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some(alterKey), Steps: []history.Step{{SQL: "ALTER TABLE t ADD COLUMN c Nullable(INT64)"}}}}, Outcome: history.OK, Invoked: 0, Ended: 1}}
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
	meta, err := logentry.EncodeEntry(logentry.Entry{LSN: 5, LeaderTime: ids.StampOf(time.Unix(1, 0)), Mutations: append([]logentry.Mutation{def, record}, more...)})
	if err != nil {
		t.Fatal(err)
	}
	data, err := logentry.EncodeEntry(logentry.Entry{LSN: 3, LeaderTime: ids.StampOf(time.Unix(1, 0)), CatalogVersion: 5, Mutations: append([]logentry.Mutation{def}, sync...)})
	if err != nil {
		t.Fatal(err)
	}
	return []commitlog.FrameEntry{{ShardID: shardmap.MetaID, LSN: 5, Data: meta}, {ShardID: shardmap.GlobalID, LSN: 3, Data: data}}
}

// onlineReports fails the test unless vs is one violation of invariant whose
// message holds each of the texts.
func onlineReports(t *testing.T, vs []history.Violation, invariant string, texts ...string) {
	t.Helper()
	if len(vs) != 1 || vs[0].Check != history.CheckNameOnline || vs[0].Invariant != invariant {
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
	row, err := tablekey.TableRowPrefix(41, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	put := logentry.TablePut{Key: append(row, 1), Value: []byte("v")}
	if vs := CheckOnlineChanges(alterFrames(t, nil, nil), alterOps(), nil, nil, nil); len(vs) > 0 {
		t.Fatalf("an ALTER TABLE that writes only its definition: got the violations %v, want none", vs)
	}
	onlineReports(t, CheckOnlineChanges(alterFrames(t, []logentry.Mutation{put}, nil), alterOps(), nil, nil, nil), "OP-1", "of an immediate ALTER TABLE writes the key")
	onlineReports(t, CheckOnlineChanges(alterFrames(t, nil, []logentry.Mutation{put}), alterOps(), nil, nil, nil), "OP-1", "of the sync of the immediate ALTER TABLE of the catalog version 5 writes the row")
	span := tablekey.TableRowGroupSpan(41)
	rows := logentry.TableDeleteRange{Lower: span.Start, Upper: span.End}
	onlineReports(t, CheckOnlineChanges(alterFrames(t, nil, []logentry.Mutation{rows}), alterOps(), nil, nil, nil), "OP-1", "deletes the range", "whose definition stays")
	drop := logentry.TableDelete{Key: catalog.DescriptorKey(41)}
	if vs := CheckOnlineChanges(alterFrames(t, nil, []logentry.Mutation{drop, rows}), alterOps(), nil, nil, nil); len(vs) > 0 {
		t.Fatalf("a sync that also drops the table: got the violations %v, want none", vs)
	}
}

func TestCheckOnlineChangesReportsRowCellWrites(t *testing.T) {
	cellPrefix, err := tablekey.RowCellPrefix(41, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	cellKey := append(cellPrefix, 1, 2)
	put := logentry.TablePut{Key: cellKey, Value: []byte("c")}
	del := logentry.TableDelete{Key: cellKey}
	span := tablekey.RowCellGroupSpan(41)
	rng := logentry.TableDeleteRange{Lower: span.Start, Upper: span.End}

	onlineReports(t, CheckOnlineChanges(alterFrames(t, []logentry.Mutation{rng}, nil), alterOps(), nil, nil, nil), "OP-1", "deletes the range")
	onlineReports(t, CheckOnlineChanges(alterFrames(t, nil, []logentry.Mutation{put}), alterOps(), nil, nil, nil), "OP-1", "writes the row")
	onlineReports(t, CheckOnlineChanges(alterFrames(t, nil, []logentry.Mutation{del}), alterOps(), nil, nil, nil), "OP-1", "deletes the row")
	onlineReports(t, CheckOnlineChanges(alterFrames(t, nil, []logentry.Mutation{rng}), alterOps(), nil, nil, nil), "OP-1", "deletes the range", "whose definition stays")
	drop := logentry.TableDelete{Key: catalog.DescriptorKey(41)}
	if vs := CheckOnlineChanges(alterFrames(t, nil, []logentry.Mutation{drop, rng}), alterOps(), nil, nil, nil); len(vs) > 0 {
		t.Fatalf("a sync that drops the table and deletes its row_cell range: got %v, want none", vs)
	}
}

// straddleOps returns the history of a Transaction of the kind kind across
// the DROP COLUMN of the same worker, which ends with the outcome and the
// reason, and of the change, which ends with drop.
func straddleOps(kind string, outcome history.Outcome, reason string, drop history.Outcome) []history.Op {
	return []history.Op{
		{ID: 0, Worker: 3, Request: &history.Request{Body: history.TransactionRequest{Straddle: opt.Some(kind), Steps: []history.Step{{SQL: "SELECT k, d FROM t WHERE k = 1"}}}}, Outcome: outcome, Reason: reason, Invoked: 0, Ended: 5},
		{ID: 1, Worker: 3, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("ddl-m-1"), Steps: []history.Step{{SQL: "ALTER TABLE t DROP COLUMN d"}}}}, Outcome: drop, Invoked: 2, Ended: 3},
	}
}

// partStraddleOps returns the history of two Transactions of the same
// worker across a SET DEFAULT and a SET DATA TYPE in one batch, as
// partStraddle sends them: the Transaction of the kind
// StraddleUsedPartWrite, which ends with the outcome used and the reason
// usedReason, runs around the Transaction of the kind
// StraddleUnusedPartWrite, which ends with the outcome unused and the
// reason unusedReason, and the change, which succeeds.
func partStraddleOps(used history.Outcome, usedReason string, unused history.Outcome, unusedReason string) []history.Op {
	return []history.Op{
		{ID: 0, Worker: 3, Request: &history.Request{Body: history.TransactionRequest{Straddle: opt.Some(workload.StraddleUsedPartWrite), Steps: []history.Step{{SQL: "INSERT INTO t (k) VALUES (1)"}}}}, Outcome: used, Reason: usedReason, Invoked: 0, Ended: 7},
		{ID: 1, Worker: 3, Request: &history.Request{Body: history.TransactionRequest{Straddle: opt.Some(workload.StraddleUnusedPartWrite), Steps: []history.Step{{SQL: "UPDATE t SET u = 'a' WHERE k = 2"}}}}, Outcome: unused, Reason: unusedReason, Invoked: 1, Ended: 5},
		{ID: 2, Worker: 3, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("ddl-m-1"), Steps: []history.Step{{SQL: "ALTER TABLE t ALTER COLUMN v SET DEFAULT 'y'"}, {SQL: "ALTER TABLE t ALTER COLUMN p SET DATA TYPE DECIMAL(12, 2)"}}}}, Outcome: history.OK, Invoked: 2, Ended: 3},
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
		outcome      history.Outcome
	}{
		{workload.StraddleReadOnly, "", history.OK},
		{workload.StraddleDisjointWrite, "", history.OK},
		{workload.StraddleWriteDropped, notFound, history.Fail},
		{workload.StraddleReadDroppedWrite, conflict, history.Fail},
		{workload.StraddleDisjointWrite, reasons.LeaderUnavailable.Reason(), history.Fail},
		{workload.StraddleIndexDisjointWrite, "", history.OK},
	} {
		if vs := CheckOnlineChanges(nil, straddleOps(tc.kind, tc.outcome, tc.reason, history.OK), nil, nil, nil); len(vs) > 0 {
			t.Errorf("a Transaction of the kind %s that ended with %s %s: got the violations %v, want none", tc.kind, tc.outcome, tc.reason, vs)
		}
	}
	if vs := CheckOnlineChanges(nil, straddleOps(workload.StraddleDisjointWrite, history.Fail, conflict, history.Fail), nil, nil, nil); len(vs) > 0 {
		t.Errorf("a Transaction whose change failed: got the violations %v, want none", vs)
	}
	onlineReports(t, CheckOnlineChanges(nil, straddleOps(workload.StraddleDisjointWrite, history.Fail, conflict, history.OK), nil, nil, nil), "OP-1", "failed with TX_CONFLICT, and the change gives it a commit")
	onlineReports(t, CheckOnlineChanges(nil, straddleOps(workload.StraddleReadOnly, history.Fail, notFound, history.OK), nil, nil, nil), "OP-1", "failed with OBJECT_NOT_FOUND")
	onlineReports(t, CheckOnlineChanges(nil, straddleOps(workload.StraddleIndexDisjointWrite, history.Fail, conflict, history.OK), nil, nil, nil), "OP-1", "of the kind index_disjoint_write", "failed with TX_CONFLICT")
	onlineReports(t, CheckOnlineChanges(nil, straddleOps(workload.StraddleReadDroppedWrite, history.Fail, notFound, history.OK), nil, nil, nil), "OP-1", "the change gives it TX_CONFLICT")
	onlineReports(t, CheckOnlineChanges(nil, straddleOps(workload.StraddleReadDroppedWrite, history.OK, "", history.OK), nil, nil, nil), "TX-3", "committed")
	onlineReports(t, CheckOnlineChanges(nil, straddleOps(workload.StraddleWriteDropped, history.OK, "", history.OK), nil, nil, nil), "TX-3", "gives it OBJECT_NOT_FOUND")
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
	if vs := CheckOnlineChanges(nil, partStraddleOps(history.Fail, conflict, history.OK, ""), nil, nil, nil); len(vs) > 0 {
		t.Fatalf("Transactions that ended as the change gives them: got the violations %v, want none", vs)
	}
	if vs := CheckOnlineChanges(nil, partStraddleOps(history.Fail, unavailable, history.Fail, unavailable), nil, nil, nil); len(vs) > 0 {
		t.Fatalf("Transactions without an answer of the server: got the violations %v, want none", vs)
	}
	onlineReports(t, CheckOnlineChanges(nil, partStraddleOps(history.OK, "", history.OK, ""), nil, nil, nil), "TX-3", "operation 0, a Transaction of the kind used_part_write across the change of operation 2, committed", "gives it TX_CONFLICT")
	onlineReports(t, CheckOnlineChanges(nil, partStraddleOps(history.Fail, conflict, history.Fail, conflict), nil, nil, nil), "OP-1", "operation 1, a Transaction of the kind unused_part_write", "failed with TX_CONFLICT, and the change gives it a commit")
	onlineReports(t, CheckOnlineChanges(nil, partStraddleOps(history.Fail, reasons.TypeMismatch.Reason(), history.OK, ""), nil, nil, nil), "OP-1", "operation 0", "failed with TYPE_MISMATCH, and the change gives it TX_CONFLICT")
}

// TestCheckOnlineChangesReportsARequestOnAnOldDefinition gives
// CheckOnlineChanges the requests of the worker of the changes: one that
// fails with TYPE_MISMATCH after the requests before it succeeded breaks
// SH-3, and no request after a request that did not succeed counts. The
// TYPE_MISMATCH of a request of another worker is for checkErrors.
func TestCheckOnlineChangesReportsARequestOnAnOldDefinition(t *testing.T) {
	planned := func(id int, outcome history.Outcome, reason string) history.Op {
		return history.Op{ID: id, Request: &history.Request{Planned: true, MinCatalogVersion: opt.Some("9"), Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "INSERT INTO t (k, s) VALUES (1, $p1)"}}}}, Outcome: outcome, Reason: reason, Invoked: 2 * id, Ended: 2*id + 1}
	}
	mismatch := reasons.TypeMismatch.Reason()
	if vs := CheckOnlineChanges(nil, []history.Op{planned(0, history.OK, ""), planned(1, history.OK, "")}, nil, nil, nil); len(vs) > 0 {
		t.Fatalf("requests that succeeded: got the violations %v, want none", vs)
	}
	onlineReports(t, CheckOnlineChanges(nil, []history.Op{planned(0, history.OK, ""), planned(1, history.Fail, mismatch), planned(2, history.Fail, mismatch)}, nil, nil, nil), "SH-3", "operation 1 of the worker of the changes", "TYPE_MISMATCH")
	if vs := CheckOnlineChanges(nil, []history.Op{planned(0, history.Unknown, ""), planned(1, history.Fail, mismatch)}, nil, nil, nil); len(vs) > 0 {
		t.Fatalf("a request after one whose outcome is unknown: got the violations %v, want none", vs)
	}
	other := planned(0, history.Fail, mismatch)
	other.Request.Planned = false
	if vs := CheckOnlineChanges(nil, []history.Op{other}, nil, nil, nil); len(vs) > 0 {
		t.Fatalf("a request of another worker: got the violations %v, want none", vs)
	}
}

// TestCheckOnlineChangesReportsAnyOtherFailureOfAStraddle gives
// CheckOnlineChanges Transactions across a drop that fail with a reason
// that is neither the one that the change gives them nor one without an
// answer of the server: each breaks OP-1.
func TestCheckOnlineChangesReportsAnyOtherFailureOfAStraddle(t *testing.T) {
	for _, kind := range []string{workload.StraddleReadOnly, workload.StraddleDisjointWrite, workload.StraddleIndexDisjointWrite, workload.StraddleWriteDropped, workload.StraddleReadDroppedWrite} {
		for _, reason := range []string{reasons.NotNullViolation.Reason(), reasons.TypeMismatch.Reason(), reasons.ObjectAlreadyExists.Reason()} {
			vs := CheckOnlineChanges(nil, straddleOps(kind, history.Fail, reason, history.OK), nil, nil, nil)
			if len(vs) != 1 || vs[0].Invariant != "OP-1" || !strings.Contains(vs[0].Message, "failed with "+reason) {
				t.Errorf("a Transaction of the kind %s that failed with %s: got the violations %v, want one of OP-1", kind, reason, vs)
			}
		}
		for _, reason := range []string{reasons.LeaderUnavailable.Reason(), ""} {
			if vs := CheckOnlineChanges(nil, straddleOps(kind, history.Fail, reason, history.OK), nil, nil, nil); len(vs) > 0 {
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
	planned := func(id int, outcome history.Outcome, reason string) history.Op {
		return history.Op{ID: id, Request: &history.Request{Planned: true, Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "ALTER TABLE t ALTER COLUMN s DROP FIELD a"}}}}, Outcome: outcome, Reason: reason, Invoked: 2 * id, Ended: 2*id + 1}
	}
	for _, reason := range []string{reasons.InvalidState.Reason(), reasons.SqlSyntax.Reason(), reasons.AssertionFailed.Reason()} {
		vs := CheckOnlineChanges(nil, []history.Op{planned(0, history.OK, ""), planned(1, history.Fail, reason)}, nil, nil, nil)
		if len(vs) != 1 || vs[0].Invariant != "OP-1" || !strings.Contains(vs[0].Message, "failed with "+reason) {
			t.Errorf("a planned request that failed with %s: got the violations %v, want one of OP-1", reason, vs)
		}
	}
	for _, reason := range []string{reasons.LeaderUnavailable.Reason(), ""} {
		if vs := CheckOnlineChanges(nil, []history.Op{planned(0, history.Fail, reason), planned(1, history.Fail, reasons.InvalidState.Reason())}, nil, nil, nil); len(vs) > 0 {
			t.Errorf("a planned request after one without an answer of the server (%q): got the violations %v, want none", reason, vs)
		}
	}
	fails := planned(0, history.Fail, reasons.ObjectNotFound.Reason())
	fails.Request.FailsWith = opt.Some(reasons.ObjectNotFound.Reason())
	onlineReports(t, CheckOnlineChanges(nil, []history.Op{fails, planned(1, history.Fail, reasons.InvalidState.Reason())}, nil, nil, nil), "OP-1", "operation 1")
	fails.Reason = reasons.InvalidState.Reason()
	onlineReports(t, CheckOnlineChanges(nil, []history.Op{fails}, nil, nil, nil), "OP-1", "operation 0", "failed with INVALID_STATE")
}

// TestCheckOnlineChangesExcusesAPlannedBatchThatKeptConflicting gives
// CheckOnlineChanges a batch of the worker of the changes that failed with
// TX_CONFLICT, as the server fails a long batch that conflicted in each of
// its runs with the writes of the other workers to its rows: it breaks
// nothing, and a request after it counts no more. A planned Transaction
// that failed with TX_CONFLICT, which its plan does not give it, breaks
// OP-1.
func TestCheckOnlineChangesExcusesAPlannedBatchThatKeptConflicting(t *testing.T) {
	planned := func(id int, method string, outcome history.Outcome, reason string) history.Op {
		var body history.RequestBody = history.ExecuteTxRequest{Steps: []history.Step{{SQL: "UPDATE t SET w = NULL WHERE k = 0"}}}
		if method == history.MethodTransaction {
			body = history.TransactionRequest{Steps: []history.Step{{SQL: "UPDATE t SET w = NULL WHERE k = 0"}}}
		}
		return history.Op{ID: id, Request: &history.Request{Planned: true, MinCatalogVersion: opt.Some("9"), Body: body}, Outcome: outcome, Reason: reason, Invoked: 2 * id, Ended: 2*id + 1}
	}
	conflict := reasons.TxConflict.Reason()
	if vs := CheckOnlineChanges(nil, []history.Op{planned(0, history.MethodExecuteTx, history.OK, ""), planned(1, history.MethodExecuteTx, history.Fail, conflict), planned(2, history.MethodExecuteTx, history.Fail, reasons.TypeMismatch.Reason())}, nil, nil, nil); len(vs) > 0 {
		t.Fatalf("a planned batch that kept conflicting, and a request after it: got the violations %v, want none", vs)
	}
	onlineReports(t, CheckOnlineChanges(nil, []history.Op{planned(0, history.MethodExecuteTx, history.OK, ""), planned(1, history.MethodTransaction, history.Fail, conflict)}, nil, nil, nil), "OP-1", "operation 1 of the worker of the changes", "failed with TX_CONFLICT")
}

func testOPGrantKey(t *testing.T, role string, priv authz.Privilege, kind catalog.GrantTargetKind, schema, obj string) []byte {
	t.Helper()
	rn, err := authz.ParseRoleName(role)
	if err != nil {
		t.Fatal(err)
	}
	sn, err := types.ParseName("schema", schema)
	if err != nil {
		t.Fatal(err)
	}
	on, err := types.ParseName("object", obj)
	if err != nil {
		t.Fatal(err)
	}
	target, ok := catalog.ObjectGrantTarget(kind, sn, on)
	if !ok {
		t.Fatalf("invalid grant target kind %v", kind)
	}
	key, err := catalog.GrantKey(catalog.GrantRecord{Role: rn, Privilege: priv, Target: target})
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func TestCheckOnlineChangesGrantMovesOnRename(t *testing.T) {
	opsWith := func(steps ...string) []history.Op {
		ss := make([]history.Step, len(steps))
		for i, s := range steps {
			ss[i] = history.Step{SQL: s}
		}
		return []history.Op{{
			ID:      0,
			Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some(alterKey), Steps: ss}},
			Outcome: history.OK,
			Invoked: 0,
			Ended:   1,
		}}
	}
	delT := logentry.TableDelete{Key: testOPGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "t")}
	delT2 := logentry.TableDelete{Key: testOPGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "t2")}
	putT2 := logentry.TablePut{Key: testOPGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "t2"), Value: []byte("g")}
	putT3 := logentry.TablePut{Key: testOPGrantKey(t, "r1", authz.PrivSelect, catalog.GrantTargetTable, "public", "t3"), Value: []byte("g")}
	delStream := logentry.TableDelete{Key: testOPGrantKey(t, "r1", authz.PrivEmit, catalog.GrantTargetStream, "public", "s1")}
	putStream := logentry.TablePut{Key: testOPGrantKey(t, "r1", authz.PrivEmit, catalog.GrantTargetStream, "public", "s2"), Value: []byte("g")}
	rn, err := authz.ParseRoleName("r1")
	if err != nil {
		t.Fatal(err)
	}
	putRole := logentry.TablePut{Key: catalog.RoleKey(rn), Value: []byte("r")}

	cases := []struct {
		name  string
		steps []string
		more  []logentry.Mutation
		want  int
	}{
		{
			name:  "rename_with_paired_grant_move",
			steps: []string{"ALTER TABLE t RENAME TO t2"},
			more:  []logentry.Mutation{delT, putT2},
			want:  0,
		},
		{
			name:  "chained_rename_with_intermediate_tombstone",
			steps: []string{"ALTER TABLE t RENAME TO t2", "ALTER TABLE t2 RENAME TO t3"},
			more:  []logentry.Mutation{delT, delT2, putT3},
			want:  0,
		},
		{
			name:  "non_rename_alter_with_grant_put",
			steps: []string{"ALTER TABLE t ADD COLUMN c Nullable(INT64)"},
			more:  []logentry.Mutation{putT2},
			want:  1,
		},
		{
			name:  "non_rename_alter_with_grant_delete",
			steps: []string{"ALTER TABLE t ADD COLUMN c Nullable(INT64)"},
			more:  []logentry.Mutation{delT},
			want:  1,
		},
		{
			name:  "non_rename_alter_with_paired_grant_move",
			steps: []string{"ALTER TABLE t ADD COLUMN c Nullable(INT64)"},
			more:  []logentry.Mutation{delT, putT2},
			want:  2,
		},
		{
			name:  "rename_with_lone_grant_put",
			steps: []string{"ALTER TABLE t RENAME TO t2"},
			more:  []logentry.Mutation{putT2},
			want:  1,
		},
		{
			name:  "rename_with_lone_grant_delete",
			steps: []string{"ALTER TABLE t RENAME TO t2"},
			more:  []logentry.Mutation{delT},
			want:  1,
		},
		{
			name:  "rename_with_paired_stream_grant_move",
			steps: []string{"ALTER TABLE t RENAME TO t2"},
			more:  []logentry.Mutation{delStream, putStream},
			want:  2,
		},
		{
			name:  "rename_with_role_put",
			steps: []string{"ALTER TABLE t RENAME TO t2"},
			more:  []logentry.Mutation{putRole},
			want:  1,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			vs := CheckOnlineChanges(alterFrames(t, tc.more, nil), opsWith(tc.steps...), nil, nil, nil)
			if len(vs) != tc.want {
				t.Fatalf("got %d violations %v, want %d OP-1", len(vs), vs, tc.want)
			}
			for _, v := range vs {
				if v.Invariant != "OP-1" {
					t.Errorf("got invariant %s, want OP-1: %v", v.Invariant, v)
				}
			}
		})
	}
}

func TestCheckOnlineChangesSkipsStampedNonSyncDataEntry(t *testing.T) {
	frames := alterFrames(t, nil, nil)
	row, err := tablekey.TableRowPrefix(41, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	// Global has synced version 5. A data entry with an older version, and
	// one with the same version, are not syncs.
	for i, version := range []logentry.LSN{4, 5} {
		lsn := logentry.LSN(4 + i)
		nonSync, err := logentry.EncodeEntry(logentry.Entry{
			LSN:            lsn,
			LeaderTime:     ids.StampOf(time.Unix(2, 0)),
			CatalogVersion: version,
			Mutations:      []logentry.Mutation{logentry.TablePut{Key: append(row, 1), Value: []byte("v")}},
		})
		if err != nil {
			t.Fatal(err)
		}
		frames = append(frames, commitlog.FrameEntry{ShardID: shardmap.GlobalID, LSN: lsn, Data: nonSync})
	}
	ops := []history.Op{{
		ID: 1,
		Request: &history.Request{
			Body: history.ExecuteTxRequest{
				Key:   opt.Some(string(alterKey)),
				Steps: []history.Step{{SQL: "ALTER TABLE t ADD COLUMN c INT64"}},
			},
		},
		Outcome: history.OK,
		Invoked: 0,
		Ended:   1,
	}}
	if vs := CheckOnlineChanges(frames, ops, nil, nil, nil); len(vs) != 0 {
		t.Fatalf("got violations %v, want none for stamped non-sync entry", vs)
	}
}

func TestCheckOnlineChangesSnapshotExpiredRequiresElapsedMono(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	makeLives := func(adv time.Duration) ([]workload.LifeClock, []workload.EventTiming) {
		lc := workload.LifeClock{
			Life:         0,
			WallStart:    t0,
			WallEnd:      t0.Add(time.Second),
			MonoElapsed:  time.Second,
			ClockPattern: true,
			Moves: []workload.ClockMove{
				{Kind: workload.ClockAdvance{By: adv}, BeforeEvents: 1, AfterEvents: opt.Some(1), BeforeMono: 10 * time.Millisecond, AfterMono: 10 * time.Millisecond},
			},
		}
		ev := []workload.EventTiming{
			{Life: 0, Mono: 0, Wall: t0},
			{Life: 0, Mono: 10 * time.Millisecond, Wall: t0},
			{Life: 0, Mono: 20 * time.Millisecond, Wall: t0},
			{Life: 0, Mono: 30 * time.Millisecond, Wall: t0},
			{Life: 0, Mono: 40 * time.Millisecond, Wall: t0},
			{Life: 0, Mono: 50 * time.Millisecond, Wall: t0},
		}
		return []workload.LifeClock{lc}, ev
	}
	expired := reasons.SnapshotExpired.Reason()

	shortLives, shortEv := makeLives(4 * time.Minute)
	longLives, longEv := makeLives(5 * time.Minute)

	onlineReports(t, CheckOnlineChanges(nil, straddleOps(workload.StraddleDisjointWrite, history.Fail, expired, history.OK), nil, shortLives, shortEv), "OP-1", "SNAPSHOT_EXPIRED")
	if vs := CheckOnlineChanges(nil, straddleOps(workload.StraddleDisjointWrite, history.Fail, expired, history.OK), nil, longLives, longEv); len(vs) > 0 {
		t.Fatalf("straddle SNAPSHOT_EXPIRED across 5m advance got %v, want none", vs)
	}

	conflict := reasons.TxConflict.Reason()
	onlineReports(t, CheckOnlineChanges(nil, straddleOps(workload.StraddleDisjointWrite, history.Fail, conflict, history.OK), nil, shortLives, shortEv), "OP-1", "TX_CONFLICT")
	if vs := CheckOnlineChanges(nil, straddleOps(workload.StraddleDisjointWrite, history.Fail, conflict, history.OK), nil, longLives, longEv); len(vs) > 0 {
		t.Fatalf("straddle TX_CONFLICT across 5m advance got %v, want none", vs)
	}

	planned := history.Op{
		ID:      0,
		Request: &history.Request{Life: 0, Planned: true, Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "INSERT INTO t (k) VALUES (1)"}}}},
		Outcome: history.Fail,
		Reason:  expired,
		Invoked: 0,
		Ended:   5,
	}
	onlineReports(t, CheckOnlineChanges(nil, []history.Op{planned}, nil, shortLives, shortEv), "OP-1", "SNAPSHOT_EXPIRED")
	if vs := CheckOnlineChanges(nil, []history.Op{planned}, nil, longLives, longEv); len(vs) > 0 {
		t.Fatalf("planned SNAPSHOT_EXPIRED across 5m advance got %v, want none", vs)
	}
	onlineReports(t, CheckOnlineChanges(nil, []history.Op{planned}, nil, nil, nil), "OP-1", "SNAPSHOT_EXPIRED")
}

func TestCheckOnlineChangesExcusesAStraddleAfterABrokenPlan(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	// The clock jumps by 5m between the events 0 and 2, so only a request
	// that runs across them can have an expired snapshot.
	lives := []workload.LifeClock{{
		Life:         0,
		WallStart:    t0,
		WallEnd:      t0.Add(time.Second),
		MonoElapsed:  time.Second,
		ClockPattern: true,
		Moves:        []workload.ClockMove{{Kind: workload.ClockAdvance{By: 5 * time.Minute}, BeforeEvents: 1, AfterEvents: opt.Some(1), BeforeMono: 10 * time.Millisecond, AfterMono: 10 * time.Millisecond}},
	}}
	var events []workload.EventTiming
	for k := range 12 {
		events = append(events, workload.EventTiming{Life: 0, Mono: time.Duration(k) * 10 * time.Millisecond, Wall: t0})
	}
	// ops returns a request of the plan that was sent at the event sent and
	// ends with the outcome and SNAPSHOT_EXPIRED, and a Transaction of the
	// kind write_dropped that was sent at the event 4.
	ops := func(sent int, planned, tx history.Outcome) []history.Op {
		insert := history.Op{ID: 0, Worker: 3, Request: &history.Request{Planned: true, Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "INSERT INTO t (k, d) VALUES (1, 1)"}}}}, Outcome: planned, Invoked: sent, Ended: sent + 3}
		if planned == history.Fail {
			insert.Reason = reasons.SnapshotExpired.Reason()
		}
		straddle := straddleOps(workload.StraddleWriteDropped, tx, "", history.OK)
		straddle[0].ID, straddle[0].Invoked, straddle[0].Ended = 1, 4, 8
		straddle[1].ID, straddle[1].Invoked, straddle[1].Ended = 2, 5, 6
		if tx == history.Fail {
			straddle[0].Reason = reasons.TxConflict.Reason()
		}
		if sent > straddle[0].Invoked {
			return append(straddle, insert)
		}
		return append([]history.Op{insert}, straddle...)
	}
	check := func(h []history.Op) []history.Violation {
		return CheckOnlineChanges(nil, h, nil, lives, events)
	}

	if vs := check(ops(0, history.Fail, history.Fail)); len(vs) > 0 {
		t.Fatalf("a TX_CONFLICT after a broken plan: got %v, want none", vs)
	}
	onlineReports(t, check(ops(0, history.Fail, history.OK)), "TX-3", "operation 1", "committed", "gives it OBJECT_NOT_FOUND")
	onlineReports(t, check(ops(0, history.OK, history.Fail)), "OP-1", "operation 1", "failed with TX_CONFLICT")

	// A request that breaks the plan after the Transaction was sent excuses
	// nothing. It is sent at the event 5, and fails for a full disk.
	late := ops(5, history.Fail, history.Fail)
	late[len(late)-1].Reason = reasons.DiskFull.Reason()
	late[len(late)-1].Ended = 10
	windows := []history.DiskSpaceWindow{{Life: 0, SetMark: opt.Some(history.DiskSpaceMark{At: 9})}}
	onlineReports(t, CheckOnlineChanges(nil, late, windows, lives, events), "OP-1", "operation 1", "failed with TX_CONFLICT")
}
