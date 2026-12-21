package harness

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// The probe of the REDRIVE near the limit of the writes of a transaction.
// One run on a server in redriveProbeOneIn sends it: the probe takes a few
// seconds of a server with the race detector. consumerProbeWorker is the
// worker of the Consumers that sends it, and
// redriveProbeEvents the fewest events in the DLQ of the tenant with which
// it sends it, after redriveProbeTerms TERMs of events of the tenant, and
// after at most redriveProbeLooks reads of the DLQ. The REDRIVE counts about
// 2 KiB in the writes of its transaction at its first event, more than
// redriveProbeRoom, the room that the writes before the REDRIVE leave under
// the limit. A row of cwPadTable with a value of about 1 MiB writes its
// value, padRowBytes, and the bytes of the tenant ID. The rows have at most padRowMax bytes each,
// under the limit of a row, and a statement inserts or deletes
// padRowsPerInsert rows, under the limit of the working memory of a
// statement. The REDRIVEs after the probe move redriveProbeLimit events
// each, at most redriveProbeDrains times.
const (
	redriveProbeOneIn   = 8
	consumerProbeWorker = 2
	redriveProbeEvents  = 2
	redriveProbeTerms   = 2
	redriveProbeLooks   = 8
	txWritesMax         = 64 << 20
	redriveProbeRoom    = 1 << 10
	padRowBytes         = 17
	padRowMax           = 1000 << 10
	padRowsPerInsert    = 4
	padBuiltRows        = 2
	padRepeat           = 16
	redriveProbeLimit   = 2
	redriveProbeDrains  = 24
)

// probeRedrive sends the probe of the REDRIVE near the limit of the writes
// of a transaction, and the REDRIVEs with a LIMIT after it, when the worker
// sends the probe, did not send it yet, and TERMed enough events of a tenant
// whose DLQ in c_fan holds enough events.
func (cw *consumerWorker) probeRedrive(ctx context.Context) error {
	if !cw.probe || cw.probed || cw.probeLooks == redriveProbeLooks {
		return nil
	}
	tn := ""
	for _, t := range slices.Sorted(maps.Keys(cw.termed)) {
		if t != "" && cw.termed[t] >= redriveProbeTerms {
			tn = t
			break
		}
	}
	if tn == "" {
		return nil
	}
	cw.probeLooks++
	look := workload.QueryStepOp(tn, history.Step{SQL: "SELECT count(*) AS n FROM dead_letters(" + workload.CwFanName + ")"})
	o, _, res, err := cw.client.sendOp(ctx, cw.life, cw.w, look, "", cw.rec)
	if err != nil || o != history.OK || len(res.Results) != 1 || len(res.Results[0].Rows) != 1 || res.Results[0].Rows[0][0].Int64 == nil {
		return err
	}
	if *res.Results[0].Rows[0][0].Int64 < redriveProbeEvents {
		cw.termed[tn] = 0
		return nil
	}
	cw.probed = true
	if _, _, _, err := cw.client.sendOp(ctx, cw.life, cw.w, cw.redriveProbeOp(tn), "", cw.rec); err != nil {
		return err
	}
	for range redriveProbeDrains {
		cw.markers++
		drain := workload.ExecuteTxOp(tn, history.Step{SQL: fmt.Sprintf("REDRIVE FROM dead_letters(%s) LIMIT %d", workload.CwFanName, redriveProbeLimit)}, workload.MarkerStepIn(tn, cw.markers))
		o, _, res, err := cw.client.sendOp(ctx, cw.life, cw.w, drain, "", cw.rec)
		if err != nil {
			return err
		}
		if o == history.OK && len(res.Results) > 0 && res.Results[0].ChangedCount == 0 {
			return nil
		}
	}
	return nil
}

// redriveProbeOp returns the batch of the tenant tn of the probe of the
// REDRIVE near the limit of the writes of a transaction: the inserts of
// rows into cwPadTable whose writes leave redriveProbeRoom bytes under the
// limit, the REDRIVE of c_fan, the deletes of the rows, and the marker. The
// first padBuiltRows rows get their values from an UPDATE that repeats a
// value padRepeat times, so that the request stays under the limit of a
// request, whose statements and parameters take more bytes than the rows
// add to the values.
func (cw *consumerWorker) redriveProbeOp(tn string) workload.TxOp {
	perRow := padRowBytes + len(tn)
	total := txWritesMax - redriveProbeRoom
	rows := (total + padRowMax - 1) / padRowMax
	values := make([]int, rows)
	for j := range values {
		values[j] = total/rows - perRow
	}
	for j := range padBuiltRows {
		extra := values[j] % padRepeat
		values[j] -= extra
		values[rows-1] += extra
	}
	values[rows-1] += total - rows*(total/rows)
	var steps, built, deletes []history.Step
	for i := 0; i < rows; i += padRowsPerInsert {
		var tuples []string
		var params []history.Value
		for j := i; j < min(rows, i+padRowsPerInsert); j++ {
			n := values[j]
			if j < padBuiltRows {
				n /= padRepeat
				built = append(built, history.Step{SQL: "UPDATE " + workload.CwPadTable + " SET v = v" + strings.Repeat(" || v", padRepeat-1) + " WHERE id = $p1", Params: []history.Value{history.Int64Value(int64(j))}})
			}
			tuples = append(tuples, "("+workload.ParamMarks(len(params), 2)+")")
			params = append(params, history.Int64Value(int64(j)), history.BytesValue(make([]byte, n)))
		}
		steps = append(steps, history.Step{SQL: "INSERT INTO " + workload.CwPadTable + " (id, v) VALUES " + strings.Join(tuples, ", "), Params: params})
		deletes = append(deletes, history.Step{SQL: "DELETE FROM " + workload.CwPadTable + " WHERE id >= $p1 AND id < $p2", Params: []history.Value{history.Int64Value(int64(i)), history.Int64Value(int64(i + padRowsPerInsert))}})
	}
	cw.markers++
	steps = append(append(steps, built...), history.Step{SQL: "REDRIVE FROM dead_letters(" + workload.CwFanName + ")"})
	steps = append(append(steps, deletes...), workload.MarkerStepIn(tn, cw.markers))
	return workload.ModeExecuteTxOp(tn, workload.BatchRedriveProbe(), steps...)
}
