package check

import (
	"errors"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// The scenes that the harness counts. A scene is a situation that the harness
// aims at.
const (
	// SceneTableAndStream is a committed entry that has a table change and
	// an event.
	SceneTableAndStream = "entry_with_table_change_and_event"
	// SceneOverlap is an operation that starts while an operation of another
	// worker has started and has not ended.
	SceneOverlap = "operations_overlap"
	// SceneUnknown is an operation whose outcome is unknown.
	SceneUnknown = "outcome_unknown"
	// SceneFail is an operation that Append refused.
	SceneFail = "append_refused"
	// SceneSameLeaderTime is a committed entry with the leader time of the
	// entry before it.
	SceneSameLeaderTime = "same_leader_time"
)

// The scenes of the faults. The harness counts them from what it injects,
// and from the trace of the disk of a child process.
const (
	// SceneKillInGroupCommit is a kill with SIGKILL after the WAL wrote a
	// frame, and before the sync of the frame returned.
	SceneKillInGroupCommit = "kill_after_write_before_fsync"
	// SceneTornTailCut is a start of the WAL that cuts the torn tail of its
	// last segment.
	SceneTornTailCut = "torn_wal_tail_cut"
	// SceneStopOnFailedSync is a stop with write_failed after a sync that
	// failed.
	SceneStopOnFailedSync = "stop_on_failed_fsync"
	// SceneStopOnWriteError is a stop with write_failed after a write with
	// an I/O error.
	SceneStopOnWriteError = "stop_on_write_io_error"
	// SceneStopOnChecksum is a stop with data_corrupted after a change of a
	// bit of a committed WAL frame, whose checksum then does not match.
	SceneStopOnChecksum = "stop_on_checksum_mismatch"
	// SceneStopOnReadError is a stop with data_corrupted after a read with
	// an I/O error.
	SceneStopOnReadError = "stop_on_read_io_error"
	// SceneClockBack is a reading of the clock under the leader clock that
	// is before the reading before it.
	SceneClockBack = "os_clock_goes_back"
	// SceneKillInCheckpoint is a kill with SIGKILL in the middle of a
	// checkpoint: at a create, a write, a sync, or a rename of a manifest of
	// the KV Store, the root of the durable state, or at the removal of a
	// WAL segment after a checkpoint.
	SceneKillInCheckpoint = "kill_in_checkpoint"
)

// The scenes of the load of batches and interactive transactions on a
// server. The harness counts them from the history, from the trace of the
// disk of the server, and from the scenes of the test-only build that a
// server process writes when it ends without a kill (batchScenes).
const (
	// SceneKillInCommit is a kill of a server with SIGKILL after the WAL
	// wrote a frame of the entries of transactions, and before the sync of
	// the frame returned.
	SceneKillInCommit = "kill_in_commit"
	// SceneSharedSync is a sync of the WAL of a server that makes a frame
	// with the entries of two or more transactions durable.
	SceneSharedSync = "transactions_in_one_fsync"
	// SceneRetried is a batch that the server runs again at the same time
	// as the other batches, because its run before conflicted. It is a
	// scene of the test-only build.
	SceneRetried = "batch_retried"
	// SceneSerialized is a batch that the server runs alone, because it
	// conflicted in each of its runs at the same time as the other batches.
	// It is a scene of the test-only build.
	SceneSerialized = "batch_serialized"
	// SceneTxConflict is a batch that ended with TX_CONFLICT.
	SceneTxConflict = "batch_tx_conflict"
	// SceneBatchUnknown is a batch whose outcome is unknown.
	SceneBatchUnknown = "batch_outcome_unknown"
	// SceneDDLAndDML is a batch with CREATE TABLE or DROP TABLE that
	// overlaps a batch of another worker that writes rows of a table of the
	// data: each starts before the other ends.
	SceneDDLAndDML = "ddl_and_dml_overlap"
	// SceneCreatesOfOneName is a batch with CREATE TABLE that overlaps a
	// batch of another worker with CREATE TABLE of the same name.
	SceneCreatesOfOneName = "creates_of_one_name_overlap"
	// SceneTenantsOverlap is a batch with a tenant ID that overlaps a batch
	// of another worker with another tenant ID.
	SceneTenantsOverlap = "batches_of_tenants_overlap"
	// SceneDDLDMLMixRejected is an ExecuteTx batch that mixes DDL with a
	// query or DML statement and fails with INVALID_REQUEST.
	SceneDDLDMLMixRejected = "ddl_dml_mix_rejected"
	// SceneTenantSharedRejected is a request with a tenant ID that accesses a
	// shared table and fails with INVALID_REQUEST.
	SceneTenantSharedRejected = "tenant_shared_table_rejected"
	// ScenePurgeAndWrites is a batch with PURGE TENANT that overlaps a batch
	// of another worker that writes rows, with the tenant ID of the purge.
	ScenePurgeAndWrites = "purge_and_writes_of_its_tenant_overlap"
	// SceneKillAfterPurge is a kill of a server whose last committed batch
	// before the kill has PURGE TENANT.
	SceneKillAfterPurge = "kill_after_purge"
	// SceneInteractiveConflict is an interactive transaction that ended
	// with TX_CONFLICT.
	SceneInteractiveConflict = "interactive_tx_conflict"
	// SceneCutInRequest is a request whose client cut its connection before
	// it sent CommitTx: in the middle of a batch, or of a Transaction.
	SceneCutInRequest = "cut_in_request"
	// SceneCutAfterCommit is a Transaction whose client cut its connection
	// after it sent CommitTx, so that its outcome is unknown.
	SceneCutAfterCommit = "cut_after_commit"
	// SceneResendUnknown is a send of an idempotency key after another send
	// of the key ended with an unknown outcome.
	SceneResendUnknown = "resend_after_unknown_outcome"
	// SceneSameKeyAtOnce is a send of an idempotency key that starts while a
	// send of the key by another worker runs.
	SceneSameKeyAtOnce = "same_key_at_once"
	// SceneResendAfterTTL is a send of an idempotency key that started after
	// a commit whose leader time is past the expiry of the record of the
	// key.
	SceneResendAfterTTL = "resend_after_ttl"
	// SceneBeginWaitsForKey is a Transaction with an idempotency key that
	// begins while another Transaction with the key runs, so that its begin
	// waits for that one.
	SceneBeginWaitsForKey = "begin_waits_for_key"
	// SceneSameKeyOtherTenant is an idempotency key that requests of two or
	// more tenants, or of a tenant and of no tenant, sent, and that the
	// server answered.
	SceneSameKeyOtherTenant = "same_key_other_tenant"
	// SceneIdempotencyKeyReused is a reuse probe that reused an active
	// idempotency key with different content, TTL, or method and received
	// IDEMPOTENCY_KEY_REUSED with zero marker commit.
	SceneIdempotencyKeyReused = "idempotency_key_reused"
	// SceneCrossTenantMultiShardQuery is a Query with empty tenant reading a
	// tenant-partitioned table across Data Shards.
	SceneCrossTenantMultiShardQuery = "cross_tenant_multi_shard_query"
	// ScenePaginatedQueryOverlapsWrites is a multi-page paginated read whose
	// target table and tenant overlap an INSERT or DELETE of another worker.
	ScenePaginatedQueryOverlapsWrites = "paginated_query_overlaps_writes"
	// SceneInteractiveSameSnapshotPagination is a multi-page forward/backward
	// paginated read inside an interactive Transaction reading one consistent
	// snapshot while another worker commits target-row mutations between pages.
	SceneInteractiveSameSnapshotPagination = "interactive_same_snapshot_pagination"
	// SceneSQLCLIPaginationPastSnapshotLimit is a non-interactive
	// osmia sql --page-size continuous extraction completing with exit code 0
	// across server clock advances exceeding the 5-minute SNAPSHOT_EXPIRED
	// limit between pages.
	SceneSQLCLIPaginationPastSnapshotLimit = "sql_cli_pagination_past_snapshot_limit"
	// ScenePageStoppedWithNoRow is a page of a paginated read that gave no
	// row and a token in its direction: it stopped at the limit of its scan
	// before a row of WHERE.
	ScenePageStoppedWithNoRow = "page_stopped_with_no_row"
	// SceneBitmapIndexConcurrentWrites is concurrent INSERT, UPDATE, and DELETE
	// operations by multiple workers on the same multi-index bitmap table and
	// tenant updating multiple single-column bitmap indexes while preserving
	// row_id non-reuse.
	SceneBitmapIndexConcurrentWrites = "bitmap_index_concurrent_writes"
	// SceneBitmapPaginatedMultiFilterOverlapsWrites is a multi-page paginated
	// read combining multiple single-column bitmap conditions and ORDER BY that
	// overlaps concurrent target-row INSERT and DELETE operations on the same
	// table and tenant.
	SceneBitmapPaginatedMultiFilterOverlapsWrites = "bitmap_paginated_multi_filter_overlaps_writes"
	// SceneBitmapWorkingMemoryLimitExceeded is a bitmap combination query
	// failing with SIZE_LIMIT_EXCEEDED (limit=statement_memory) while
	// concurrent requests on other workers continue cleanly.
	SceneBitmapWorkingMemoryLimitExceeded = "bitmap_working_memory_limit_exceeded"
	// SceneCompositeLinkParentDeleteChildInsert is a DELETE on a composite-LINK
	// parent table that overlaps an INSERT on a child table referencing that
	// parent table on another worker in the same tenant and life.
	SceneCompositeLinkParentDeleteChildInsert = "composite_link_parent_delete_and_child_insert_overlap"
	// SceneSharedUpdateVsTenantWriteConflict is a tenanted write transaction
	// reading a SHARED table and writing a tenanted table that overlaps a
	// Shard 0 update to that SHARED table and fails with TX_CONFLICT.
	SceneSharedUpdateVsTenantWriteConflict = "shared_update_vs_tenant_write_conflict"
	// SceneCrossLinkOrderPagination is a multi-page paginated read with
	// ORDER BY across a LINK path (s.<link>.<col>) that overlaps concurrent
	// writes to the source or target table in the same tenant and life.
	SceneCrossLinkOrderPagination = "cross_link_order_pagination_overlaps_writes"
	// SceneOptionalMixed is a read that succeeded, with an OPTIONAL term
	// whose control parameters the request left out, and one whose control
	// parameters it gave.
	SceneOptionalMixed = "optional_terms_given_and_left_out"
	// SceneOptionalNoWrite is a committed UPDATE whose OPTIONAL items of SET
	// the request all left out, and whose WHERE matched a row: it returned
	// the row and counted it, and wrote nothing.
	SceneOptionalNoWrite = "optional_update_without_writes"
	// SceneOptionalPartialRejected is a request whose OPTIONAL term had only
	// some of its control parameters, which failed with INVALID_REQUEST.
	SceneOptionalPartialRejected = "optional_partial_parameters_rejected"
	// SceneSwitchBothWays is a paginated read with ORDER BY SWITCH that read
	// a page backward after it read pages forward.
	SceneSwitchBothWays = "switch_pagination_both_ways"
	// SceneSwitchLabelRejected is a read with a label of ORDER BY SWITCH that
	// no branch has, which failed with INVALID_VALUE.
	SceneSwitchLabelRejected = "switch_label_rejected"
	// SceneOptionalOmittedCommit is a Transaction of ForcedOptionalOmitted
	// that committed after its batch committed.
	SceneOptionalOmittedCommit = "optional_omitted_concurrent_write_commit"
	// SceneOptionalActiveConflict is a Transaction of ForcedOptionalActive
	// that failed with TX_CONFLICT after its batch committed.
	SceneOptionalActiveConflict = "optional_active_concurrent_write_conflict"
	// SceneCommitSteps is a Transaction that committed with statements in
	// CommitTx.steps, and got their results.
	SceneCommitSteps = "commit_steps_committed"
	// SceneCommitEmitReturning is a Transaction that committed with an EMIT
	// in CommitTx.steps that returns seq, emitted_at, and visible_at, which
	// the commit gives, and got the row of its event.
	SceneCommitEmitReturning = "commit_steps_emit_returning"
	// SceneCommitCancelRename is a Transaction that committed with a CANCEL
	// and then an EMIT with a name in CommitTx.steps, and got the row of the
	// event of the EMIT.
	SceneCommitCancelRename = "commit_steps_cancel_then_same_name_emit"
	// SceneAssertionFailed is a request that failed with ASSERTION_FAILED.
	SceneAssertionFailed = "assertion_failed"
	// SceneReadOnlyPages is a read_only batch or Transaction that succeeded,
	// and read two or more pages on its snapshot.
	SceneReadOnlyPages = "read_only_pages"
)

// DynamicSceneNames are the scenes of the dynamic SQL: OPTIONAL terms and
// items, ORDER BY SWITCH, read_only transactions, and CommitTx.steps.
var DynamicSceneNames = []string{
	SceneOptionalMixed, SceneOptionalNoWrite, SceneOptionalPartialRejected,
	SceneSwitchBothWays, SceneSwitchLabelRejected, SceneReadOnlyPages,
	SceneOptionalOmittedCommit, SceneOptionalActiveConflict, SceneCommitSteps, SceneAssertionFailed,
	SceneCommitEmitReturning, SceneCommitCancelRename,
}

// The scenes of ON ROW ERROR SKIP on a server. The harness counts them from
// the history (CountSkipScenes), and from the runs of osmia sql
// (runSQLSkipCLI).
const (
	// SceneSkipTableRows is a committed INSERT into a table with ON ROW
	// ERROR SKIP and RETURNING that returned the row of an input row, and
	// skipped another input row.
	SceneSkipTableRows = "skip_table_rows_returned_and_skipped"
	// SceneSkipEventRows is a committed EMIT with ON ROW ERROR SKIP and
	// RETURNING that returned the receipt of an input row, and skipped
	// another input row.
	SceneSkipEventRows = "skip_event_rows_returned_and_skipped"
	// SceneSkipDeadLetterRows is a committed INSERT INTO dead_letters() with
	// ON ROW ERROR SKIP and RETURNING that returned the row of an input row,
	// and skipped another input row.
	SceneSkipDeadLetterRows = "skip_dead_letter_rows_returned_and_skipped"
	// SceneSkipCombined is a committed transaction whose INSERT into a
	// table, EMIT, and INSERT INTO dead_letters() each skipped an input row
	// with ON ROW ERROR SKIP.
	SceneSkipCombined = "skip_table_event_dead_letter_in_one_transaction"
	// SceneSkipCommitSteps is a committed Transaction whose statement in
	// CommitTx.steps skipped an input row with ON ROW ERROR SKIP.
	SceneSkipCommitSteps = "skip_in_commit_steps"
	// SceneSkipReplayed is a send of an idempotency key that got the answer
	// of an earlier send, with the RowErrors of a statement with ON ROW
	// ERROR SKIP.
	SceneSkipReplayed = "skip_replayed_for_key"
	// SceneSkipDryRun is a batch with dry_run that succeeded, whose
	// statement skipped an input row with ON ROW ERROR SKIP.
	SceneSkipDryRun = "skip_dry_run"
	// SceneSkipAssertionFailed is a request with a statement with ON ROW
	// ERROR SKIP that failed with ASSERTION_FAILED.
	SceneSkipAssertionFailed = "skip_assertion_failed"
	// SceneSkipSQLCLI is a run of osmia sql whose statement skipped an input
	// row with ON ROW ERROR SKIP, and that wrote the error of the row.
	SceneSkipSQLCLI = "skip_sql_cli_row_errors"
)

// SkipRowSceneNames are the scenes of the input rows that ON ROW ERROR SKIP
// writes and skips in one statement, of each kind of statement, and in one
// transaction. Each run of a load on a server aims at each of them.
var SkipRowSceneNames = []string{SceneSkipTableRows, SceneSkipEventRows, SceneSkipDeadLetterRows, SceneSkipCombined}

// SkipSceneNames are the scenes of ON ROW ERROR SKIP on a server.
var SkipSceneNames = slices.Concat(SkipRowSceneNames, []string{
	SceneSkipCommitSteps, SceneSkipReplayed, SceneSkipDryRun, SceneSkipAssertionFailed, SceneSkipSQLCLI,
})

// The kinds of the statements with ON ROW ERROR SKIP (skipKindOf).
const (
	SkipNone = iota
	SkipTable
	SkipEvent
	SkipDeadLetter
	SkipAsyncEvent
)

// parseOpSteps parses each step of steps once. Unparseable entries are nil.
func parseOpSteps(steps []history.Step) []*syntax.Parsed {
	out := make([]*syntax.Parsed, len(steps))
	for j, st := range steps {
		if p, err := syntax.Parse(st.SQL); err == nil {
			out[j] = p
		}
	}
	return out
}

// parseAllOps parses every step of every operation in ops once.
func parseAllOps(ops []history.Op) [][]*syntax.Parsed {
	out := make([][]*syntax.Parsed, len(ops))
	for i, op := range ops {
		if op.Request != nil {
			out[i] = parseOpSteps(op.Request.Steps())
		}
	}
	return out
}

// SkipKindOf returns the kind of the statement sql: an INSERT into a table,
// an EMIT, an INSERT INTO dead_letters(), or an EMIT ASYNC INTO with ON ROW
// ERROR SKIP, or SkipNone.
func SkipKindOf(sql string) int {
	p, err := syntax.Parse(sql)
	if err != nil {
		return SkipNone
	}
	return skipKindOfStmt(p.Statement)
}

func skipKindOfStmt(s syntax.Statement) int {
	switch s := s.(type) {
	case *syntax.Emit:
		if !s.OnRowErrorSkip {
			return SkipNone
		}
		if s.Async {
			return SkipAsyncEvent
		}
		return SkipEvent
	case *syntax.Insert:
		if !s.OnRowErrorSkip {
			return SkipNone
		}
		if s.DeadLetters != nil {
			return SkipDeadLetter
		}
		return SkipTable
	}
	return SkipNone
}

func skipHasReturning(s syntax.Statement) bool {
	switch s := s.(type) {
	case *syntax.Emit:
		return len(s.Returning) > 0
	case *syntax.Insert:
		return len(s.Returning) > 0
	}
	return false
}

// CountSkipScenes counts the scenes of ON ROW ERROR SKIP of ops
// (SkipSceneNames), except SceneSkipSQLCLI, and SceneSkipAsyncEventRows.
// SceneSkipCombined is a transaction that skips rows of an INSERT into a
// table, of an EMIT, and of an INSERT INTO dead_letters().
func CountSkipScenes(ops []history.Op) Scenes {
	return countSkipScenes(ops, parseAllOps(ops))
}

func countSkipScenes(ops []history.Op, parsed [][]*syntax.Parsed) Scenes {
	s := Scenes{}
	for _, name := range SkipSceneNames {
		if name != SceneSkipSQLCLI {
			s[name] = 0
		}
	}
	rowScenes := map[int]string{SkipTable: SceneSkipTableRows, SkipEvent: SceneSkipEventRows, SkipDeadLetter: SceneSkipDeadLetterRows, SkipAsyncEvent: SceneSkipAsyncEventRows}
	for i, op := range ops {
		req := op.Request
		if req == nil || req.Method() == history.MethodQuery {
			continue
		}
		stmts := parsed[i]
		skips := false
		for _, p := range stmts {
			if p != nil && skipKindOfStmt(p.Statement) != SkipNone {
				skips = true
				break
			}
		}
		if !skips {
			continue
		}
		if op.Reason == reasons.AssertionFailed.Reason() {
			s[SceneSkipAssertionFailed]++
		}
		if op.Outcome != history.OK || op.Response == nil || len(op.Response.Results) != len(req.Steps()) || op.Finish == history.FinishRollback {
			continue
		}
		skipped := map[int]bool{}
		inCommit := false
		ex, isExec := req.ExecuteTx()
		tx, _ := req.Transaction()
		isDryRun := isExec && ex.DryRun
		commitSteps := tx.CommitSteps
		for j, p := range stmts {
			if p == nil {
				continue
			}
			kind, res := skipKindOfStmt(p.Statement), op.Response.Results[j]
			if kind == SkipNone || len(res.RowErrors) == 0 {
				continue
			}
			skipped[kind] = true
			inCommit = inCommit || j >= len(req.Steps())-commitSteps
			if !isDryRun && skipHasReturning(p.Statement) && len(res.ReturnedRowIndices) > 0 {
				s[rowScenes[kind]]++
			}
		}
		switch {
		case len(skipped) == 0:
		case isDryRun:
			s[SceneSkipDryRun]++
		case op.Response.Replayed:
			s[SceneSkipReplayed]++
		}
		if !isDryRun && skipped[SkipTable] && skipped[SkipEvent] && skipped[SkipDeadLetter] {
			s[SceneSkipCombined]++
		}
		if !isDryRun && inCommit && commitSteps > 0 {
			s[SceneSkipCommitSteps]++
		}
	}
	return s
}

// forcedRunOf returns the end of ops[i], a Transaction of a kind of
// Request.Forced: a commit, or the reason of its error. ok is false when its
// outcome is unknown, when its client cut its connection, when no server
// answered its end (noAnswer), when its first read returned no row, and
// when its batch, the first batch of its worker while it ran, did not commit
// an update of one row: the batch that inserted the rows can have failed, or
// committed after the snapshot of the Transaction, which then conflicts.
func forcedRunOf(ops []history.Op, i int) (end string, ok bool) {
	tx := ops[i]
	if tx.Request == nil || tx.Outcome == history.Unknown || tx.Ended < 0 || tx.Cut {
		return "", false
	}
	txBody, ok := tx.Request.Transaction()
	if !ok || !txBody.Forced.IsSome() {
		return "", false
	}
	if (tx.Outcome != history.OK && workload.NoAnswer(tx.Reason)) || tx.Response == nil || len(tx.Response.Results) == 0 || len(tx.Response.Results[0].Rows) == 0 {
		return "", false
	}
	for _, op := range ops {
		if op.Worker != tx.Worker || op.Invoked <= tx.Invoked || op.Invoked >= tx.Ended || op.Request == nil || op.Request.Method() != history.MethodExecuteTx {
			continue
		}
		if op.Outcome != history.OK || op.Response == nil || len(op.Response.Results) == 0 || op.Response.Results[0].Count != 1 {
			return "", false
		}
		if tx.Outcome == history.OK {
			return committed, true
		}
		return tx.Reason, true
	}
	return "", false
}

// LinkSharedSceneNames are the scenes of composite LINK races, cross-shard
// SHARED OCC conflicts, and cross-link ORDER BY pagination.
var LinkSharedSceneNames = []string{
	SceneCompositeLinkParentDeleteChildInsert,
	SceneSharedUpdateVsTenantWriteConflict,
	SceneCrossLinkOrderPagination,
}

// The scenes of the storage engine of the Table / State layer. The harness
// counts the kills and the failures from what it injects, with the kind of
// the step that runs, which the test-only build tells to the disk of the
// process. A process of the test-only build counts the others.
const (
	// SceneKillInFlush is a kill of a server with SIGKILL at a write of a
	// file of the storage engine while a flush runs.
	SceneKillInFlush = "kill_in_flush"
	// SceneKillInMerge is a kill of a server with SIGKILL at a write of a
	// file of the storage engine while a merge runs.
	SceneKillInMerge = "kill_in_merge"
	// SceneStopOnFlushFailure is a stop with write_failed after a failed
	// write or sync of a file of the storage engine while a flush runs.
	SceneStopOnFlushFailure = "stop_on_flush_failure"
	// SceneStopOnMergeFailure is a stop with write_failed after a failed
	// write or sync of a file of the storage engine while a merge runs.
	SceneStopOnMergeFailure = "stop_on_merge_failure"
	// SceneEngineByteChanged is a change of a bit of a committed file of the
	// storage engine, after which the server reads every table.
	SceneEngineByteChanged = "engine_byte_changed"
	// SceneMergeWithOlderSnapshot is a merge or a rewrite of a data file
	// that a range deletion narrowed, while a snapshot of a state before
	// that range deletion is open. It is a scene of the test-only build.
	SceneMergeWithOlderSnapshot = "deleted_range_merge_with_older_snapshot"
	// SceneReadAfterFailure is a read of the storage engine that started
	// before the engine broke, and returned after the break. It is a scene
	// of the test-only build.
	SceneReadAfterFailure = "read_returned_after_failure"
)

// The scenes of the load of the Streams on a server. The Adjudicator of a
// server process of the test-only build counts them, and the process writes
// them when it ends without a kill (batchScenes).
const (
	// SceneStreamFull is an EMIT that a Stream rejects with BUFFER_FULL,
	// because its max_size on the shard has no room for the event.
	SceneStreamFull = "stream_full_rejected"
	// SceneStreamDropOldest is a committed entry that deletes the oldest
	// events of a Stream with on_full = 'DROP_OLDEST', to make room for an
	// event within max_size or max_size_per_tenant.
	SceneStreamDropOldest = "stream_drop_oldest"
	// SceneStreamMaxAge is a committed entry that deletes the events of a
	// Stream that have been visible for its max_age or longer.
	SceneStreamMaxAge = "stream_max_age_expired"
	// SceneStreamTenantQuota is an EMIT that a Stream rejects with
	// TENANT_QUOTA_EXCEEDED, because the max_size_per_tenant of the tenant
	// has no room for the event.
	SceneStreamTenantQuota = "stream_tenant_quota_rejected"
	// SceneStreamSegment is a new segment of a Stream of the Stream layer,
	// because the next event does not fit in the last segment.
	SceneStreamSegment = "stream_segment_started"
)

// StreamSceneNames are the scenes of the load of the Streams on a server.
var StreamSceneNames = []string{SceneStreamFull, SceneStreamDropOldest, SceneStreamMaxAge, SceneStreamTenantQuota, SceneStreamSegment}

// EngineSceneNames are the scenes of the storage engine that a process of
// the test-only build counts. A run of many faults reaches each of them.
var EngineSceneNames = []string{SceneMergeWithOlderSnapshot, SceneReadAfterFailure}

// EngineScenes returns the counts of EngineSceneNames in this process. They
// are 0 in the release build.
func EngineScenes() Scenes {
	s := Scenes{}
	for _, name := range EngineSceneNames {
		s[name] = testport.SceneCount(name)
	}
	return s
}

// ColumnarSceneNames are the scenes of the steps of the columnar
// projection that a server process of the test-only build counts: a seal
// that installed its files, a rewrite that installed its files, a purge or a
// truncate of a tenant that retired a file of that tenant alone, and a step
// that retired a file while a view of the state was open. The load of the
// projection (test/harness/columnar_load.go) reaches each of them in each run on a
// server.
var ColumnarSceneNames = []string{
	testport.CpartSealed, testport.CpartRewritten, testport.CpartSingleTenantUnlinked, testport.CpartStepWithOpenView,
}

// BatchScenes are the scenes of the test-only build that a server process
// counts, and writes when it ends without a kill.
var BatchScenes = slices.Concat([]string{
	SceneRetried, SceneSerialized, SceneMergeWithOlderSnapshot, SceneReadAfterFailure,
	SceneStreamFull, SceneStreamDropOldest, SceneStreamMaxAge, SceneStreamTenantQuota, SceneStreamSegment, SceneStreamSegmentCompacted,
}, AlterPortScenes, ColumnarSceneNames)

// TxSceneNames are the names of the scenes of the load of batches and
// interactive transactions on a server, with the scenes of the dynamic SQL.
// A run of many faults on servers reaches each of them: a single run
// reaches only some of them.
var TxSceneNames = slices.Concat(DynamicSceneNames, []string{
	SceneKillInCommit, SceneSharedSync, SceneRetried, SceneSerialized, SceneTxConflict,
	SceneBatchUnknown, SceneKillInCheckpoint, SceneDDLAndDML, SceneCreatesOfOneName,
	SceneTenantsOverlap, SceneDDLDMLMixRejected, SceneTenantSharedRejected, ScenePurgeAndWrites, SceneKillAfterPurge,
	SceneInteractiveConflict, SceneCutAfterCommit, SceneResendUnknown, SceneSameKeyAtOnce,
	SceneResendAfterTTL, SceneBeginWaitsForKey, SceneSameKeyOtherTenant, SceneIdempotencyKeyReused, SceneCrossTenantMultiShardQuery,
	ScenePaginatedQueryOverlapsWrites, SceneInteractiveSameSnapshotPagination, SceneSQLCLIPaginationPastSnapshotLimit, ScenePageStoppedWithNoRow,
	SceneBitmapIndexConcurrentWrites, SceneBitmapPaginatedMultiFilterOverlapsWrites, SceneBitmapWorkingMemoryLimitExceeded,
	SceneCompositeLinkParentDeleteChildInsert, SceneSharedUpdateVsTenantWriteConflict, SceneCrossLinkOrderPagination,
})

// The scenes of the probes of the unsettled events (test/harness/unsettledload.go) on a
// server. The checks of the Consumers count them (checkUnsettled).
const (
	// SceneUnsettledQueryPages is a read of unsettled_events() with Query
	// that read two or more pages.
	SceneUnsettledQueryPages = "unsettled_query_pages"
	// SceneUnsettledReadOnlyBatch is a read_only batch that read the three
	// paths of unsettled_events() on one snapshot.
	SceneUnsettledReadOnlyBatch = "unsettled_read_only_batch"
	// SceneUnsettledTransactionPages is a read_only Transaction that read
	// the paths of unsettled_events() on its snapshot, one of them in two or
	// more pages.
	SceneUnsettledTransactionPages = "unsettled_transaction_pages"
	// The scenes of the paths of unsettled_events() that returned rows: the
	// events of an ordering key, the events in process, and every event.
	SceneUnsettledOrderingKey   = "unsettled_ordering_key_path"
	SceneUnsettledDeliveryState = "unsettled_delivery_state_path"
	SceneUnsettledEventSeq      = "unsettled_event_seq_path"
	// SceneUnsettledLink is a read_only Transaction that followed the link
	// of an event of unsettled_events() to the row that it read.
	SceneUnsettledLink = "unsettled_link_followed"
	// SceneUnsettledOverlapsSettle is a read of unsettled_events() while a
	// worker of the Consumers got a delivery or settled one.
	SceneUnsettledOverlapsSettle = "unsettled_read_overlaps_settlements"
	// SceneUnsettledOverlapsAlter is a read of unsettled_events() while a
	// request with ALTER STREAM or ALTER QUEUE ran.
	SceneUnsettledOverlapsAlter = "unsettled_read_overlaps_alter"
	// SceneUnsettledReconciled is a count of the unsettled events of a
	// Consumer or a Queue after the load that the checks compared with the
	// system views and the metrics.
	SceneUnsettledReconciled = "unsettled_counts_reconciled"
)

// UnsettledSceneNames are the scenes of the probes of the unsettled events,
// with the requests of the probes of the refusals. A run on a server without
// a fault reaches each request of the refusals and the count after the load;
// the runs of the fixed seeds on a server reach each scene.
var UnsettledSceneNames = slices.Concat([]string{
	SceneUnsettledQueryPages, SceneUnsettledReadOnlyBatch, SceneUnsettledTransactionPages,
	SceneUnsettledOrderingKey, SceneUnsettledDeliveryState, SceneUnsettledEventSeq, SceneUnsettledLink,
	SceneUnsettledOverlapsSettle, SceneUnsettledOverlapsAlter, SceneUnsettledReconciled,
}, workload.RefusalSceneNames)

// SceneNames are the names of the scenes that CountScenes counts.
var SceneNames = []string{SceneTableAndStream, SceneOverlap, SceneUnknown, SceneFail, SceneSameLeaderTime}

// FaultSceneNames are the names of the scenes of the faults.
var FaultSceneNames = []string{
	SceneKillInGroupCommit, SceneTornTailCut, SceneStopOnFailedSync, SceneStopOnWriteError,
	SceneStopOnChecksum, SceneStopOnReadError, SceneClockBack, SceneKillInCheckpoint,
}

// Scenes holds the number of times that each scene happened in a run.
type Scenes map[string]uint64

// Add adds the counts of o to s.
func (s Scenes) Add(o Scenes) {
	for name, n := range o {
		s[name] += n
	}
}

// Missing returns the names in names of the scenes that did not happen.
func (s Scenes) Missing(names []string) []string {
	var out []string
	for _, name := range names {
		if s[name] == 0 {
			out = append(out, name)
		}
	}
	return out
}

// CountScenes counts the scenes of a run from its history h and its commits.
func CountScenes(h []history.Event, commits []history.Commit) Scenes {
	s := Scenes{}
	for _, name := range SceneNames {
		s[name] = 0
	}
	// running holds the worker of each operation that has started and has
	// not ended.
	running := map[int]int{}
	countStart := func(op, worker int) {
		for _, w := range running {
			if w != worker {
				s[SceneOverlap]++
				break
			}
		}
		running[op] = worker
	}
	countEnd := func(op int, o history.Outcome) {
		delete(running, op)
		switch o {
		case history.Unknown:
			s[SceneUnknown]++
		case history.Fail:
			s[SceneFail]++
		case history.OK:
		}
	}
	for _, ev := range h {
		ev.Match(history.EventKindCases[struct{}]{
			InvokeEntry:   func(history.InvokeEntryEvent) struct{} { countStart(ev.Op, ev.Worker); return struct{}{} },
			InvokeRequest: func(history.InvokeRequestEvent) struct{} { countStart(ev.Op, ev.Worker); return struct{}{} },
			Step:          func(history.StepEvent) struct{} { return struct{}{} },
			EndEntry:      func(k history.EndEntryEvent) struct{} { countEnd(ev.Op, k.Outcome); return struct{}{} },
			EndRequest:    func(k history.EndRequestEvent) struct{} { countEnd(ev.Op, k.Outcome); return struct{}{} },
		})
	}
	// An operation that has no end in the history has an unknown outcome.
	s[SceneUnknown] += uint64(len(running))

	// prev is the entry of the commit before, when it is an entry.
	var prev *logentry.Entry
	for _, c := range commits {
		e, err := logentry.DecodeEntry(c.LSN, c.Data)
		if err != nil {
			prev = nil
			continue
		}
		var table, stream bool
		for _, eff := range e.Mutations {
			switch eff.(type) {
			case logentry.TablePut, logentry.TableDelete, logentry.TableDeleteRange:
				table = true
			case logentry.StreamAppend:
				stream = true
			}
		}
		if table && stream {
			s[SceneTableAndStream]++
		}
		if prev != nil && e.LeaderTime.Equal(prev.LeaderTime) {
			s[SceneSameLeaderTime]++
		}
		prev = &e
	}
	return s
}

// CountTxScenes counts the scenes of the batches and the interactive
// transactions of ops, the operations of a run on a server whose history has
// events events, and the cuts of their connections. An operation that has
// no end overlaps each later operation of its life.
func CountTxScenes(ops []history.Op, events int) Scenes {
	s := Scenes{
		SceneTxConflict: 0, SceneBatchUnknown: 0, SceneDDLAndDML: 0, SceneCreatesOfOneName: 0, SceneTenantsOverlap: 0, SceneDDLDMLMixRejected: 0, SceneTenantSharedRejected: 0, ScenePurgeAndWrites: 0,
		SceneInteractiveConflict: 0, SceneCutInRequest: 0, SceneCutAfterCommit: 0, SceneCrossTenantMultiShardQuery: 0,
		ScenePaginatedQueryOverlapsWrites: 0,
		SceneBitmapIndexConcurrentWrites:  0, SceneBitmapPaginatedMultiFilterOverlapsWrites: 0, SceneBitmapWorkingMemoryLimitExceeded: 0,
		SceneCompositeLinkParentDeleteChildInsert: 0, SceneSharedUpdateVsTenantWriteConflict: 0, SceneCrossLinkOrderPagination: 0,
	}
	type batch struct {
		op        history.Op
		end       int
		ddl, rows bool
		creates   []string
		// purged are the tenants of the PURGE TENANT statements.
		purged []string
	}
	type tableWrite struct {
		worker, life, invoked, end    int
		tenant, table                 string
		ins, upd, anyUpd, del, failed bool
	}
	type pageChainSpan struct {
		worker, life, start, end int
		tenant, table            string
		pages                    int
		multiBitmapFilter        bool
		crossLinkOrder           bool
	}
	type sharedConflictSpan struct {
		life, invoked, end int
	}
	type chainIDKey struct {
		life, worker, chain int
	}
	var batches []batch
	var tableWrites []tableWrite
	var sharedConflicts []sharedConflictSpan
	parsed := parseAllOps(ops)
	pageChains := map[chainIDKey]*pageChainSpan{}
	for i, op := range ops {
		if op.Request == nil {
			continue
		}
		stmts := parsed[i]
		switch {
		case op.Cut && op.Finish == history.FinishCommit:
			s[SceneCutAfterCommit]++
		case op.Cut:
			s[SceneCutInRequest]++
		}
		if op.Request.Method() == history.MethodTransaction && op.Reason == reasons.TxConflict.Reason() {
			s[SceneInteractiveConflict]++
		}
		if tenantSharedRejected(op, stmts) {
			s[SceneTenantSharedRejected]++
		}
		if crossTenantMultiShardQuery(op, stmts) {
			s[SceneCrossTenantMultiShardQuery]++
		}
		end := op.Ended
		if end < 0 {
			end = events
		}
		qBody, isQuery := op.Request.Query()
		opTn, hasTn := op.Request.Tenant.Get()
		if isQuery && len(stmts) > 0 && stmts[0] != nil {
			if chain, hasChain := qBody.PageChain.Get(); hasChain && chain > 0 && qBody.Step.PageSize > 0 {
				if tbl := queryTargetTable(stmts[0].Statement); tbl != "" {
					ck := chainIDKey{life: op.Request.Life, worker: op.Worker, chain: chain}
					sp := pageChains[ck]
					mbf := hasMultiBitmapFilter(stmts[0].Statement, tbl)
					clo := hasCrossLinkOrder(stmts[0].Statement)
					if sp == nil {
						sp = &pageChainSpan{worker: op.Worker, life: op.Request.Life, start: op.Invoked, end: end, tenant: opTn, table: tbl, multiBitmapFilter: mbf, crossLinkOrder: clo}
						pageChains[ck] = sp
					} else {
						sp.start = min(sp.start, op.Invoked)
						sp.end = max(sp.end, end)
						sp.multiBitmapFilter = sp.multiBitmapFilter || mbf
						sp.crossLinkOrder = sp.crossLinkOrder || clo
					}
					sp.pages++
				}
			}
		}
		if op.Request.Method() == history.MethodExecuteTx || op.Request.Method() == history.MethodTransaction {
			writes := writeKindsByTable(stmts)
			for tbl, kinds := range writes {
				tableWrites = append(tableWrites, tableWrite{
					worker: op.Worker, life: op.Request.Life, invoked: op.Invoked, end: end,
					tenant: opTn, table: tbl,
					ins: kinds.ins, upd: kinds.upd, anyUpd: kinds.anyUpd, del: kinds.del, failed: op.Outcome == history.Fail,
				})
			}
			if hasTn && op.Reason == reasons.TxConflict.Reason() && len(writes) > 0 && stmtsReadTable(stmts, workload.ShCfgTable) {
				sharedConflicts = append(sharedConflicts, sharedConflictSpan{life: op.Request.Life, invoked: op.Invoked, end: end})
			}
		}
		if isQuery && qBody.BitmapMemProbe && op.Outcome == history.Fail && op.Reason == reasons.SizeLimitExceeded.Reason() && op.ErrorLimit == "statement_memory" {
			for _, other := range ops {
				if other.Request == nil || other.Worker == op.Worker || other.Request.Life != op.Request.Life || other.Outcome != history.OK {
					continue
				}
				if other.Ended >= op.Invoked {
					s[SceneBitmapWorkingMemoryLimitExceeded]++
					break
				}
			}
		}
		if op.Request.Method() != history.MethodExecuteTx {
			continue
		}
		switch {
		case op.Outcome == history.Unknown:
			s[SceneBatchUnknown]++
		case op.Reason == reasons.TxConflict.Reason():
			s[SceneTxConflict]++
		}
		b := batch{op: op, end: op.Ended}
		if b.end < 0 {
			b.end = events
		}
		if ddlDMLMixRejected(op, stmts) {
			s[SceneDDLDMLMixRejected]++
		}
		for j, step := range op.Request.Steps() {
			p := stmts[j]
			if p == nil {
				continue
			}
			switch st := p.Statement.(type) {
			case *syntax.CreateTable:
				b.ddl = true
				if st.Name != nil && st.Name.Name != nil {
					b.creates = append(b.creates, st.Name.Name.Name)
				}
			case *syntax.DropTable:
				b.ddl = true
			case *syntax.PurgeTenant:
				if tn := purgedTenant(op.Request, step, p); tn != "" {
					b.purged = append(b.purged, tn)
				}
			case *syntax.Insert:
				if st.Table == nil || !workload.IsMarkerTable(st.Table.Name.Name) {
					b.rows = true
				}
			case *syntax.Update, *syntax.Delete:
				b.rows = true
			}
		}
		if b.ddl || b.rows || hasTn || len(b.purged) > 0 {
			batches = append(batches, b)
		}
	}
	for i, a := range batches {
		var rows, create, tenants, purge bool
		aTn, aHasTn := a.op.Request.Tenant.Get()
		for j, b := range batches {
			if i == j || a.op.Worker == b.op.Worker || a.op.Request.Life != b.op.Request.Life || a.op.Invoked > b.end || b.op.Invoked > a.end {
				continue
			}
			bTn, bHasTn := b.op.Request.Tenant.Get()
			rows = rows || b.rows
			for _, name := range a.creates {
				create = create || slices.Contains(b.creates, name)
			}
			tenants = tenants || aHasTn && bHasTn && aTn != bTn
			purge = purge || b.rows && slices.Contains(a.purged, bTn)
		}
		if a.ddl && rows {
			s[SceneDDLAndDML]++
		}
		if create {
			s[SceneCreatesOfOneName]++
		}
		if tenants {
			s[SceneTenantsOverlap]++
		}
		if purge {
			s[ScenePurgeAndWrites]++
		}
	}
	for i, a := range tableWrites {
		if a.del && a.table == workload.CpTable {
			for j, b := range tableWrites {
				if i == j || a.worker == b.worker || a.life != b.life || a.invoked > b.end || b.invoked > a.end {
					continue
				}
				if b.ins && (b.table == workload.CcTable || b.table == workload.CcPKTable) && (a.tenant == b.tenant || a.tenant == "" || b.tenant == "") {
					s[SceneCompositeLinkParentDeleteChildInsert]++
					break
				}
			}
		}
		if !isMultiBitmapTable(a.table) {
			continue
		}
		hasIns, hasUpd, hasDel := a.ins, a.upd, a.del
		otherOverlap := false
		for j, b := range tableWrites {
			if i == j || a.worker == b.worker || a.life != b.life || a.table != b.table || a.tenant != b.tenant || a.invoked > b.end || b.invoked > a.end {
				continue
			}
			otherOverlap = true
			hasIns = hasIns || b.ins
			hasUpd = hasUpd || b.upd
			hasDel = hasDel || b.del
		}
		if otherOverlap && hasIns && hasUpd && hasDel {
			s[SceneBitmapIndexConcurrentWrites]++
		}
	}
	for _, sc := range sharedConflicts {
		for _, w := range tableWrites {
			if w.life == sc.life && w.table == workload.ShCfgTable && w.tenant == "" && !w.failed && w.anyUpd && sc.invoked <= w.end && w.invoked <= sc.end {
				s[SceneSharedUpdateVsTenantWriteConflict]++
				break
			}
		}
	}
	for _, sp := range pageChains {
		if sp.pages < 2 {
			continue
		}
		var hasIns, hasDel, hasCrossWrite bool
		target := crossLinkOrderTarget(sp.table)
		for _, w := range tableWrites {
			if w.worker == sp.worker || w.life != sp.life || (w.tenant != sp.tenant && w.tenant != "") || sp.start > w.end || w.invoked > sp.end {
				continue
			}
			if w.table == sp.table {
				hasIns = hasIns || w.ins
				hasDel = hasDel || w.del
				hasCrossWrite = true
			} else if target != "" && w.table == target {
				hasCrossWrite = true
			}
		}
		if hasIns || hasDel {
			s[ScenePaginatedQueryOverlapsWrites]++
		}
		if sp.multiBitmapFilter && hasIns && hasDel {
			s[SceneBitmapPaginatedMultiFilterOverlapsWrites]++
		}
		if sp.crossLinkOrder && hasCrossWrite {
			s[SceneCrossLinkOrderPagination]++
		}
	}
	s.Add(countDynamicScenes(ops, parsed))
	s.Add(countSkipScenes(ops, parsed))
	return s
}

// CountDynamicScenes counts the scenes of the dynamic SQL of ops
// (DynamicSceneNames).
func CountDynamicScenes(ops []history.Op) Scenes {
	return countDynamicScenes(ops, parseAllOps(ops))
}

func countDynamicScenes(ops []history.Op, parsed [][]*syntax.Parsed) Scenes {
	s := Scenes{}
	for _, name := range DynamicSceneNames {
		s[name] = 0
	}
	for i, op := range ops {
		if op.Request == nil {
			continue
		}
		stmts := parsed[i]
		var res []history.StepResult
		if op.Response != nil {
			res = op.Response.Results
		}
		pages := 0
		for j, st := range op.Request.Steps() {
			p := stmts[j]
			if p != nil {
				switch {
				case op.Reason == reasons.InvalidRequest.Reason() && stmtHasOptional(p.Statement) && partialOptional(p.Statement, st.Params):
					s[SceneOptionalPartialRejected]++
				case op.Reason == reasons.InvalidValue.Reason() && stmtOrderSwitch(p.Statement) && slices.ContainsFunc(st.Params, func(v history.Value) bool { return v.String != nil && *v.String == workload.SwitchLabelMarker }):
					s[SceneSwitchLabelRejected]++
				case op.Outcome != history.OK || j >= len(res):
				case stmtOrderSwitch(p.Statement) && st.PageDir == history.PageBackward && st.PageToken != "":
					s[SceneSwitchBothWays]++
				case isUpdateSetOptional(p.Statement) && len(st.Params) >= 3 &&
					st.Params[0].IsOmitted() && st.Params[1].IsOmitted() && st.Params[2].IsOmitted() && len(res[j].Rows) > 0 && res[j].Count > 0:
					s[SceneOptionalNoWrite]++
				case isSelectWithOptional(p.Statement) &&
					slices.ContainsFunc(st.Params, history.Value.IsOmitted) && slices.ContainsFunc(st.Params, func(v history.Value) bool { return !v.IsOmitted() }):
					s[SceneOptionalMixed]++
				}
			}
			if st.PageSize > 0 && op.Outcome == history.OK && j < len(res) {
				pages++
			}
		}
		if op.Request.ReadOnly() && op.Outcome == history.OK && pages >= 2 {
			s[SceneReadOnlyPages]++
		}
		if txBody, ok := op.Request.Transaction(); ok && txBody.CommitSteps > 0 && op.Outcome == history.OK && len(res) == len(op.Request.Steps()) {
			s[SceneCommitSteps]++
			canceled := false
			for j := len(res) - txBody.CommitSteps; j < len(res); j++ {
				p := stmts[j]
				if p == nil {
					continue
				}
				switch stmt := p.Statement.(type) {
				case *syntax.Cancel:
					canceled = true
				case *syntax.Emit:
					if isCommittedReturning(stmt.Returning) && len(res[j].Rows) == 1 {
						s[SceneCommitEmitReturning]++
						if canceled && stmt.Visibility != nil && stmt.Visibility.Named != nil {
							s[SceneCommitCancelRename]++
						}
					}
				}
			}
		}
		if op.Reason == reasons.AssertionFailed.Reason() {
			s[SceneAssertionFailed]++
		}
	}
	for i, op := range ops {
		end, ok := forcedRunOf(ops, i)
		txBody, isTx := op.Request.Transaction()
		forced := ""
		if isTx {
			forced, _ = txBody.Forced.Get()
		}
		switch {
		case !ok:
		case forced == workload.ForcedOptionalOmitted && end == committed:
			s[SceneOptionalOmittedCommit]++
		case forced == workload.ForcedOptionalActive && end == reasons.TxConflict.Reason():
			s[SceneOptionalActiveConflict]++
		}
	}
	return s
}

var committedReturningCols = strings.Split(workload.CommittedReturning, ", ")

func isCommittedReturning(items []*syntax.SelectItem) bool {
	if len(items) != len(committedReturningCols) {
		return false
	}
	for i, item := range items {
		ref, ok := item.Expr.(*syntax.ColumnRef)
		if item.Star || item.Alias != nil || !ok || len(ref.Parts) != 1 || ref.Parts[0].Name != committedReturningCols[i] {
			return false
		}
	}
	return true
}

func exprHasOptional(e syntax.Expr) bool {
	switch x := e.(type) {
	case *syntax.Optional:
		return true
	case *syntax.Chain:
		return x.Op == syntax.OpAnd && slices.ContainsFunc(x.Terms, exprHasOptional)
	}
	return false
}

func queryHasOptional(q *syntax.Query) bool {
	for _, sel := range q.Selects {
		if exprHasOptional(sel.Where) || exprHasOptional(sel.Having) {
			return true
		}
	}
	return false
}

func stmtHasOptional(s syntax.Statement) bool {
	switch s := s.(type) {
	case *syntax.Query:
		return queryHasOptional(s)
	case *syntax.Update:
		return exprHasOptional(s.Where) || slices.ContainsFunc(s.Set, func(a *syntax.Assignment) bool { return a.Optional })
	case *syntax.Delete:
		return exprHasOptional(s.Where)
	}
	return false
}

func isUpdateSetOptional(s syntax.Statement) bool {
	u, ok := s.(*syntax.Update)
	return ok && slices.ContainsFunc(u.Set, func(a *syntax.Assignment) bool { return a.Optional })
}

func isSelectWithOptional(s syntax.Statement) bool {
	q, ok := s.(*syntax.Query)
	return ok && !q.CrossTenant && queryHasOptional(q)
}

func stmtOrderSwitch(s syntax.Statement) bool {
	switch s := s.(type) {
	case *syntax.Query:
		return s.OrderSwitch != nil
	case *syntax.Update:
		return s.OrderSwitch != nil
	case *syntax.Delete:
		return s.OrderSwitch != nil
	case *syntax.Emit:
		return s.OrderSwitch != nil
	}
	return false
}

// partialOptional reports whether the statement stmt has an OPTIONAL part
// with only some of its control parameters, which the server refuses
// (sqlmodel.Resolve).
func partialOptional(stmt syntax.Statement, params []history.Value) bool {
	_, err := sqlmodel.Resolve(stmt, params)
	_, refused := errors.AsType[*sqlmodel.Refusal](err)
	return refused
}

// hasCrossLinkOrder reports whether stmt is a SELECT with an ORDER BY item
// traversing a LINK path (such as s.l1.rank).
func hasCrossLinkOrder(stmt syntax.Statement) bool {
	q, ok := stmt.(*syntax.Query)
	if !ok {
		return false
	}
	for _, o := range q.OrderBy {
		if ref, ok := o.Expr.(*syntax.ColumnRef); ok && len(ref.Parts) >= 3 {
			return true
		}
	}
	return false
}

// crossLinkOrderTarget returns the LINK target table for a cross-link ORDER BY
// source table, or "".
func crossLinkOrderTarget(table string) string {
	if table == workload.CcTable || table == workload.CcPKTable {
		return workload.CpTable
	}
	return ""
}

// OpReadsTable reports whether any step of op reads table.
func OpReadsTable(op history.Op, table string) bool {
	if op.Request == nil {
		return false
	}
	return stmtsReadTable(parseOpSteps(op.Request.Steps()), table)
}

func stmtsReadTable(stmts []*syntax.Parsed, table string) bool {
	found := false
	for _, p := range stmts {
		if p == nil {
			continue
		}
		stmtReadTables(p.Statement, func(name string) {
			if name == table {
				found = true
			}
		})
		if found {
			return true
		}
	}
	return false
}

type writeKindFlags struct {
	ins, upd, anyUpd, del bool
}

// writeKindsByTable returns the non-marker target tables written by INSERT,
// UPDATE (with upd marking multi-bitmap indexed-column updates and anyUpd
// marking any UPDATE), or DELETE statements in stmts.
func writeKindsByTable(stmts []*syntax.Parsed) map[string]writeKindFlags {
	var out map[string]writeKindFlags
	for _, p := range stmts {
		if p == nil {
			continue
		}
		var name string
		var ins, upd, anyUpd, del bool
		switch st := p.Statement.(type) {
		case *syntax.Insert:
			if st.Table == nil {
				continue
			}
			name, ins = st.Table.Name.Name, true
		case *syntax.Update:
			name, anyUpd = st.Table.Name.Name, true
			idxCols := multiBitmapIndexedColumns(name)
			for _, a := range st.Set {
				if slices.Contains(idxCols, a.Column.Name) {
					upd = true
					break
				}
			}
		case *syntax.Delete:
			if st.Table != nil {
				name, del = st.Table.Name.Name, true
			}
		}
		if name == "" || workload.IsMarkerTable(name) || (!ins && !upd && !anyUpd && !del) {
			continue
		}
		if out == nil {
			out = map[string]writeKindFlags{}
		}
		f := out[name]
		f.ins = f.ins || ins
		f.upd = f.upd || upd
		f.anyUpd = f.anyUpd || anyUpd
		f.del = f.del || del
		out[name] = f
	}
	return out
}

// multiBitmapIndexedColumns returns the single-column bitmap-indexed columns of
// table when table has two or more single-column bitmap indexes in the harness
// workload, or nil otherwise.
func multiBitmapIndexedColumns(table string) []string {
	switch table {
	case workload.BmTable, workload.TbmTable:
		return []string{"cat", "flag", "tags", "p"}
	case workload.AltTenantBitmap:
		return []string{"b1", "b2", "b3", "b4"}
	case workload.AltTenantTypes:
		return nil
	}
	if table == "" || table == "t0" || table == workload.TenantTablePrefix+"0" || table == workload.MarkerTable || table == workload.TenantMarkerTable {
		return nil
	}
	if strings.HasPrefix(table, "t") || strings.HasPrefix(table, "d") {
		if !slices.Contains([]string{workload.NpTable, workload.NcTable, workload.ApTable, workload.AcTable, workload.EmTable}, table) {
			return []string{"b", "n"}
		}
	}
	return nil
}

// isMultiBitmapTable reports whether table has two or more single-column bitmap
// indexes in the harness workload.
func isMultiBitmapTable(table string) bool {
	return len(multiBitmapIndexedColumns(table)) >= 2
}

// hasMultiBitmapFilter reports whether stmt is a single-table SELECT with
// ORDER BY whose WHERE clause references two or more distinct single-column
// bitmap-indexed columns of table.
func hasMultiBitmapFilter(stmt syntax.Statement, table string) bool {
	idxCols := multiBitmapIndexedColumns(table)
	if len(idxCols) < 2 {
		return false
	}
	q, ok := stmt.(*syntax.Query)
	if !ok || len(q.Selects) != 1 || len(q.OrderBy) == 0 || q.Selects[0].Where == nil {
		return false
	}
	seen := map[string]bool{}
	var walk func(e syntax.Expr)
	walk = func(e syntax.Expr) {
		if e == nil {
			return
		}
		switch x := e.(type) {
		case *syntax.ColumnRef:
			if len(x.Parts) > 0 {
				col := x.Parts[len(x.Parts)-1].Name
				if slices.Contains(idxCols, col) {
					seen[col] = true
				}
			}
		case *syntax.Chain:
			for _, t := range x.Terms {
				walk(t)
			}
		case *syntax.Binary:
			walk(x.L)
			walk(x.R)
		case *syntax.Unary:
			walk(x.X)
		case *syntax.IsNull:
			walk(x.X)
		case *syntax.Between:
			walk(x.X)
			walk(x.Low)
			walk(x.High)
		case *syntax.In:
			walk(x.X)
			for _, v := range x.List {
				walk(v)
			}
		case *syntax.Tuple:
			for _, v := range x.Elems {
				walk(v)
			}
		case *syntax.Call:
			for _, arg := range x.Args {
				walk(arg)
			}
		case *syntax.ArrayLit:
			for _, el := range x.Elems {
				walk(el)
			}
		}
	}
	walk(q.Selects[0].Where)
	return len(seen) >= 2
}

// queryTargetTable returns the single FROM table name of a paginated SELECT,
// or "" if stmt is not one.
func queryTargetTable(stmt syntax.Statement) string {
	q, ok := stmt.(*syntax.Query)
	if !ok || len(q.Selects) != 1 || q.Selects[0].From == nil {
		return ""
	}
	name, _, ferr := fromName(q.Selects[0].From.First)
	if ferr != nil {
		return ""
	}
	return name
}

// purgedTenant returns the tenant ID of the statement PURGE TENANT step of
// the request req, or "" when the check of the history cannot read it.
func purgedTenant(req *history.Request, step history.Step, p *syntax.Parsed) string {
	_, ok := p.Statement.(*syntax.PurgeTenant)
	if !ok || !workload.StepParamsMatch(p, len(step.Params)) {
		return ""
	}
	reqTn, _ := req.Tenant.Get()
	tn, err := batchPurgedTenant(reqTn)
	if err != nil {
		return ""
	}
	return tn
}

// CountKillsAfterPurge returns the number of the lives killed whose last
// committed batch, of the batches that c checked, has PURGE TENANT.
func CountKillsAfterPurge(c *TxChecker, killed []int) uint64 {
	var n uint64
	for _, life := range killed {
		for k := len(c.lsns) - 1; k >= 0; k-- {
			i, ok := c.commitOp[c.lsns[k]]
			if !ok || c.ops[i].Request.Life != life {
				continue
			}
			if slices.ContainsFunc(c.statements[i], func(s syntax.Statement) bool {
				_, ok := s.(*syntax.PurgeTenant)
				return ok
			}) {
				n++
			}
			break
		}
	}
	return n
}

// ddlDMLMixRejected reports whether op is an ExecuteTx batch that mixes
// DDL with a non-DDL statement and failed with INVALID_REQUEST.
func ddlDMLMixRejected(op history.Op, stmts []*syntax.Parsed) bool {
	if op.Outcome != history.Fail || op.Reason != reasons.InvalidRequest.Reason() || op.Request.Method() != history.MethodExecuteTx {
		return false
	}
	var ddl, other bool
	for _, p := range stmts {
		if p == nil {
			continue
		}
		switch p.Statement.(type) {
		case *syntax.CreateTable, *syntax.DropTable, *syntax.CreateSchema, *syntax.DropSchema:
			ddl = true
		default:
			other = true
		}
	}
	return ddl && other
}

// tenantSharedRejected reports whether op is a request with a tenant ID that
// accesses a shared table and failed with INVALID_REQUEST.
func tenantSharedRejected(op history.Op, stmts []*syntax.Parsed) bool {
	if op.Outcome != history.Fail || op.Reason != reasons.InvalidRequest.Reason() || !op.Request.Tenant.IsSome() {
		return false
	}
	for _, p := range stmts {
		if p == nil {
			continue
		}
		s := p.Statement
		if ex, ok := s.(*syntax.Explain); ok {
			s = ex.Statement
		}
		tables, ok := rowStatement(s)
		if !ok {
			continue
		}
		for _, name := range tables {
			if !workload.IsTenantTable(name) && name != workload.AltTenantTypes {
				return true
			}
		}
	}
	return false
}

// crossTenantMultiShardQuery reports whether op is a succeeded Query with
// empty tenant reading any tenant-partitioned table.
func crossTenantMultiShardQuery(op history.Op, stmts []*syntax.Parsed) bool {
	if op.Outcome != history.OK || op.Request.Method() != history.MethodQuery || op.Request.Tenant.IsSome() {
		return false
	}
	for _, p := range stmts {
		if p == nil {
			continue
		}
		q, ok := p.Statement.(*syntax.Query)
		if !ok {
			continue
		}
		spec, serr := readOf(q)
		if serr != nil {
			continue
		}
		for _, name := range spec.tables {
			if workload.IsTenantTable(name) || name == workload.AltTenantTypes {
				return true
			}
		}
	}
	return false
}

// The scenes of the load of the tenant types (test/harness/typeload.go). The checks of
// the transactions count them from the history and the committed entries,
// and a run on a server counts SceneRefKVMatched from its data directory.
const (
	// SceneSameIDTenantTypes is a tenant ID that committed writes of
	// tenants of two or more tenant types have.
	SceneSameIDTenantTypes = "same_tenant_id_in_tenant_types"
	// ScenePurgeSameIDTenant is a committed PURGE TENANT of a tenant whose
	// ID a tenant of another tenant type, with committed writes, has.
	ScenePurgeSameIDTenant = "purge_of_tenant_id_of_other_types"
	// SceneStaticRefused is a request that a rule of the modes or of the
	// primary key refuses (staticRefusal), which failed with
	// INVALID_REQUEST.
	SceneStaticRefused = "static_rule_refused"
	// SceneStaticRefusedUnknown is a request that a rule of staticRefusal
	// refuses, whose outcome is unknown: its client cut its connection, or
	// the server ended, or did not answer.
	SceneStaticRefusedUnknown = "static_rule_refused_outcome_unknown"
	// SceneCrossCorrelated is a CROSS TENANT Query with a correlated
	// subquery on a table with TENANT KEY that succeeded.
	SceneCrossCorrelated = "cross_tenant_correlated_subquery"
	// SceneUnenforcedLinkMissing is a read that succeeded and gives NULL for
	// the path of a link without ENFORCED whose columns name a row that
	// does not exist.
	SceneUnenforcedLinkMissing = "unenforced_link_names_missing_row"
	// SceneEnforcedLinkRefused is a write of the load of the tenant types
	// that failed with REFERENCE_VIOLATION or DEPENDENTS_EXIST.
	SceneEnforcedLinkRefused = "enforced_link_write_refused"
	// The Transactions of the kinds of Request.Forced of the load of the
	// tenant types whose batch committed while they ran: one whose batch
	// wrote a GLOBAL table and that committed, and one whose batch wrote a
	// SHARED table that it read, which ended either way.
	SceneGlobalBeforeSharedRead  = "global_write_before_shared_read_commit"
	SceneGlobalBetweenSharedRead = "global_write_between_shared_reads_commit"
	SceneSharedBeforeSharedRead  = "shared_write_before_shared_read"
	SceneSharedBetweenSharedRead = "shared_write_between_shared_reads"
	// SceneRefKVMatched is a stop of a server whose projection of the SHARED
	// tables (RefKV) matches the SHARED tables of the Global Shard at the
	// position that it holds (CheckRefKV).
	SceneRefKVMatched = "ref_kv_matches_shared_tables"
)

// TenantTypeSceneNames are the scenes of the load of the tenant types.
var TenantTypeSceneNames = []string{
	SceneSameIDTenantTypes, ScenePurgeSameIDTenant, SceneStaticRefused, SceneStaticRefusedUnknown,
	SceneCrossCorrelated, SceneUnenforcedLinkMissing, SceneEnforcedLinkRefused,
	SceneGlobalBeforeSharedRead, SceneGlobalBetweenSharedRead, SceneSharedBeforeSharedRead, SceneSharedBetweenSharedRead,
	SceneRefKVMatched,
}

// forcedScenes are the scenes of the kinds of Request.Forced of the load of
// the tenant types, and whether each counts only a commit.
var forcedScenes = map[string]struct {
	scene      string
	commitOnly bool
}{
	workload.ForcedGlobalBeforeRead:  {SceneGlobalBeforeSharedRead, true},
	workload.ForcedGlobalBetweenRead: {SceneGlobalBetweenSharedRead, true},
	workload.ForcedSharedBeforeRead:  {SceneSharedBeforeSharedRead, false},
	workload.ForcedSharedBetweenRead: {SceneSharedBetweenSharedRead, false},
}

// countTenantTypeScenes counts the scenes of TenantTypeSceneNames that the
// history and the committed entries show, but SceneRefKVMatched.
func (c *TxChecker) countTenantTypeScenes() {
	for _, name := range TenantTypeSceneNames {
		if name != SceneRefKVMatched {
			c.scenes[name] += 0
		}
	}
	scopes := tableScopes(c.statements)
	// written holds the tenant types of the tenants of each tenant ID with
	// committed writes.
	written := map[string]map[string]bool{}
	idOf := func(ref string) string {
		_, id, _ := strings.Cut(ref, sqlmodel.TenantRefSep)
		if id == "" {
			return ref
		}
		return id
	}
	for i, op := range c.ops {
		if op.Request == nil {
			continue
		}
		if r, ok := c.staticRefused[i]; ok && r.why != "" {
			switch {
			case op.Outcome == history.Fail && op.Reason == reasons.InvalidRequest.Reason():
				c.scenes[SceneStaticRefused]++
			case op.Outcome == history.Unknown:
				c.scenes[SceneStaticRefusedUnknown]++
			}
			continue
		}
		if txBody, isTx := op.Request.Transaction(); isTx {
			if forced, hasForced := txBody.Forced.Get(); hasForced {
				if f, ok := forcedScenes[forced]; ok {
					if end, ran := forcedRunOf(c.ops, i); ran && (end == committed || !f.commitOnly) {
						c.scenes[f.scene]++
					}
				}
			}
		}
		if tn, hasTn := op.Request.Tenant.Get(); hasTn && len(c.committed[i]) > 0 {
			if written[idOf(tn)] == nil {
				written[idOf(tn)] = map[string]bool{}
			}
			written[idOf(tn)][workload.RefTypeName(tn)] = true
		}
		if op.Outcome == history.Fail && (op.Reason == reasons.ReferenceViolation.Reason() || op.Reason == reasons.DependentsExist.Reason()) && c.touchesTenantTypeTables(i) {
			c.scenes[SceneEnforcedLinkRefused]++
		}
		res := results(op)
		for j, s := range c.statements[i] {
			if j >= len(res) || op.Outcome != history.OK {
				break
			}
			q, ok := s.(*syntax.Query)
			if !ok {
				continue
			}
			if q.CrossTenant && op.Request.Method() == history.MethodQuery && crossCorrelated(q, scopes) {
				c.scenes[SceneCrossCorrelated]++
			}
			if unenforcedMissing(res[j]) {
				c.scenes[SceneUnenforcedLinkMissing]++
			}
		}
	}
	for _, types := range written {
		if len(types) >= 2 {
			c.scenes[SceneSameIDTenantTypes]++
		}
	}
	for _, p := range c.purges() {
		types := written[idOf(p.tenant)]
		if len(types) >= 2 || len(types) == 1 && !types[workload.RefTypeName(p.tenant)] {
			c.scenes[ScenePurgeSameIDTenant]++
		}
	}
}

// touchesTenantTypeTables reports whether a statement of operation i writes
// a table of the load of the tenant types.
func (c *TxChecker) touchesTenantTypeTables(i int) bool {
	for _, s := range c.statements[i] {
		if name, _ := writtenTable(s); strings.HasPrefix(name, "kt_") {
			return true
		}
	}
	return false
}

// crossCorrelated reports whether the CROSS TENANT query q has a subquery
// in a SELECT part that reads a table with TENANT KEY of scopes, and names
// the table of the FROM of that part.
func crossCorrelated(q *syntax.Query, scopes map[string]tableScope) bool {
	found := false
	for _, sel := range q.Selects {
		if sel.From == nil {
			continue
		}
		_, outer, err := fromName(sel.From.First)
		if err != nil {
			continue
		}
		exprs := []syntax.Expr{sel.Where}
		for _, it := range sel.Items {
			exprs = append(exprs, it.Expr)
		}
		for _, e := range exprs {
			_ = exprQueries(e, func(sub *syntax.Query) error {
				for _, ss := range sub.Selects {
					if ss.From == nil {
						continue
					}
					name, _, err := fromName(ss.From.First)
					if sc, known := scopes[name]; err != nil || !known || sc.tenantType == "" {
						continue
					}
					_ = sqlmodel.WalkExpr(ss.Where, func(x syntax.Expr) error {
						if ref, ok := x.(*syntax.ColumnRef); ok && len(ref.Parts) >= 2 && ref.Parts[0].Name == outer {
							found = true
						}
						return nil
					})
				}
				return nil
			})
		}
	}
	return found
}

// unenforcedMissing reports whether the result r of a read of the load of
// the tenant types has a row whose link without ENFORCED names a row that
// does not exist: a column of the link, cfg or p, that is not NULL, and a
// column label of the path that is NULL. A row of a target of such a link
// always has a label.
func unenforcedMissing(r history.StepResult) bool {
	link := slices.IndexFunc(r.Columns, func(c history.Column) bool { return c.Name == "cfg" || c.Name == "p" })
	label := slices.IndexFunc(r.Columns, func(c history.Column) bool { return c.Name == "label" })
	if link < 0 || label < 0 {
		return false
	}
	for _, row := range r.Rows {
		if link < len(row) && label < len(row) && !row[link].IsNull() && row[label].IsNull() {
			return true
		}
	}
	return false
}
