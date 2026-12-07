package harness

import (
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// The scenes of the Append-Only tables and of the Columnar Store. The
// Columnar Store of a process of the test-only build counts the scenes of
// ColumnarPortScenes, and a server process writes them when it ends without
// a kill (batchScenes). The harness counts the others from the history, from
// the committed entries, and from what it injects.
const (
	// SceneMemPartFlushed is a flush of the MemParts of the Columnar Store
	// into parts after an entry whose rows reach the bytes of a flush.
	SceneMemPartFlushed = "columnar_mempart_flushed"
	// SceneColumnarStepWithOlderSnapshot is a commit of a merge or a rewrite
	// of parts of the Columnar Store while a snapshot of a state before the
	// step is open.
	SceneColumnarStepWithOlderSnapshot = "columnar_step_with_older_snapshot"
	// ScenePurgeSingleTenantPart is a deletion of the rows of a tenant that
	// removes a part that holds only rows of that tenant.
	ScenePurgeSingleTenantPart = "columnar_purge_single_tenant_part"
	// ScenePurgeRewriteMixedPart is a plan of a rewrite of a part that holds
	// rows of a tenant whose rows a deletion removed, and rows of other
	// tenants.
	ScenePurgeRewriteMixedPart = "columnar_purge_rewrite_mixed_part"
	// SceneReverseLimitStopped is a scan of the Columnar Store in the
	// reverse order of the time that its reader stops before its end, as a
	// read with ORDER BY at DESC and LIMIT does.
	SceneReverseLimitStopped = "columnar_reverse_limit_stopped"
	// SceneTTLExpired is a committed entry of the leader that expires the
	// days of an Append-Only table whose TTL passed.
	SceneTTLExpired = "ttl_days_expired"
	// SceneKillInMemPartFlush is a kill of a server with SIGKILL at a write
	// of a file of a part while a flush of the MemParts of the Columnar
	// Store writes it.
	SceneKillInMemPartFlush = "kill_in_mempart_flush"
	// SceneStopOnMemPartFlushFailure is a stop with write_failed after a
	// failed write or sync of a file of a part of a flush of the MemParts.
	SceneStopOnMemPartFlushFailure = "stop_on_mempart_flush_failure"
	// SceneColumnarByteChanged is a change of a bit of a part of the
	// Columnar Store, after which the server reads every table.
	SceneColumnarByteChanged = "columnar_byte_changed"
	// SceneAppendRowRejected is a batch whose AppendBatch has a row that
	// breaks CHECK, or has a value of another type, and that failed with
	// that error, with the index of the AppendBatch and of the row.
	SceneAppendRowRejected = "append_batch_row_rejected"
)

// ColumnarPortScenes are the scenes of the Columnar Store that a process of
// the test-only build counts.
var ColumnarPortScenes = []string{SceneMemPartFlushed, SceneColumnarStepWithOlderSnapshot, ScenePurgeSingleTenantPart, ScenePurgeRewriteMixedPart, SceneReverseLimitStopped}

// The scenes of the load of the Append-Only tables that the harness counts
// from the history.
const (
	// SceneDateTruncAcrossDST is a read that succeeded and grouped the rows
	// of tnaoTable by date_trunc of the day in dstZone, with a group of a
	// day on which the daylight saving time starts or ends, which has 23 or
	// 25 hours.
	SceneDateTruncAcrossDST = "date_trunc_across_dst"
	// ScenePercentileMemoryExceeded is a Query of percentile that failed
	// with SIZE_LIMIT_EXCEEDED (limit=statement_memory), while a request of
	// another worker succeeded.
	ScenePercentileMemoryExceeded = "percentile_memory_limit_exceeded"
)

// AppendSceneNames are the scenes of the Append-Only tables and of the
// Columnar Store. A run of many faults on servers reaches each of them: a
// single run reaches only some of them. SceneMemPartFlushed is not one of
// them: a size starts that flush, and the runs with the small thresholds
// reach it, as they reach the other paths that a size starts.
var AppendSceneNames = []string{
	SceneColumnarStepWithOlderSnapshot, ScenePurgeSingleTenantPart, ScenePurgeRewriteMixedPart, SceneReverseLimitStopped,
	SceneKillInMemPartFlush, SceneStopOnMemPartFlushFailure, SceneColumnarByteChanged, SceneTTLExpired,
	SceneAppendRowRejected, SceneDateTruncAcrossDST, ScenePercentileMemoryExceeded,
}

// dstDays are the starts of the days in dstZone on which the daylight saving
// time of 2026 starts and ends.
func dstDays() []string {
	loc, err := time.LoadLocation(dstZone)
	if err != nil {
		panic("harness: the time zone " + dstZone + ": " + err.Error())
	}
	var out []string
	for _, d := range []time.Time{time.Date(2026, time.March, 8, 0, 0, 0, 0, loc), time.Date(2026, time.November, 1, 0, 0, 0, 0, loc)} {
		out = append(out, *TimestampValue(d.Unix(), 0).Timestamp)
	}
	return out
}

// countAppendScenes counts the scenes of the load of the Append-Only tables
// of ops, the operations of a run on a server.
func countAppendScenes(ops []Op) Scenes {
	s := Scenes{SceneDateTruncAcrossDST: 0, ScenePercentileMemoryExceeded: 0}
	days := dstDays()
	for _, op := range ops {
		if op.Request == nil {
			continue
		}
		if op.Outcome == OK && op.Response != nil && len(op.Request.Steps) == len(op.Response.Results) {
			for j, step := range op.Request.Steps {
				if !strings.Contains(step.SQL, "date_trunc('day', at, '"+dstZone+"')") {
					continue
				}
				for _, row := range op.Response.Results[j].Rows {
					if len(row) > 0 && row[0].Timestamp != nil && slices.Contains(days, *row[0].Timestamp) {
						s[SceneDateTruncAcrossDST]++
						break
					}
				}
			}
		}
		if op.Request.PercentileProbe && op.Outcome == Fail && op.Reason == reasons.SizeLimitExceeded.Reason() && op.ErrorLimit == "statement_memory" {
			if slices.ContainsFunc(ops, func(other Op) bool {
				return other.Request != nil && other.Worker != op.Worker && other.Request.Life == op.Request.Life && other.Outcome == OK && other.Ended >= op.Invoked
			}) {
				s[ScenePercentileMemoryExceeded]++
			}
		}
	}
	return s
}

// checkPercentileProbes checks the limit of the working memory of a
// statement on each Query that keeps values of percentile over it: the Query
// fails with SIZE_LIMIT_EXCEEDED (limit=statement_memory), unless its
// outcome is unknown.
func (c *txChecker) checkPercentileProbes() {
	for _, op := range c.ops {
		if !op.Request.PercentileProbe || op.Outcome == Unknown {
			continue
		}
		if op.Outcome == OK || op.Reason != reasons.SizeLimitExceeded.Reason() || op.ErrorLimit != "statement_memory" {
			c.add("", "operation %d keeps values of percentile over the working memory of a statement, and ended with %s %s, limit %q, in place of SIZE_LIMIT_EXCEEDED with limit=statement_memory", op.ID, op.Outcome, op.Reason, op.ErrorLimit)
		}
	}
}
