//go:build osmiatest

package queryprocessor

import (
	"context"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/joblease"
)

// BeginTableJobLeaseForTest starts a table_job_lease registration on proc for
// osmiatest wiring tests, returning its term-bound context and an abort func.
func BeginTableJobLeaseForTest(ctx context.Context, proc *Processor, jobID ids.JobID, tableIDs []ids.ObjectID) (regCtx context.Context, abort func(context.Context) error, err error) {
	reg, err := proc.leases.BeginRegistration(ctx, jobID, tableIDs)
	if err != nil {
		return nil, nil, mapLeaseErr(proc.leases.ShardID(), err)
	}
	return reg.Context(), func(rctx context.Context) error {
		return mapLeaseErr(proc.leases.ShardID(), reg.Resolve(rctx, joblease.OutcomeAborted{}))
	}, nil
}
