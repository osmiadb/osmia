//go:build osmiatest

package consumerupkeep

import (
	"context"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// Commit commits a tenantless consumer operation on shardID after catching up
// its catalog with Meta.
func (r *Runner) Commit(ctx context.Context, shardID ids.ShardID, op commitrequest.StreamOp) (commitrequest.Answer, error) {
	return r.CommitOf(ctx, shardID, op, keyspace.NoTenant(), commitrequest.DiskFullAllowInternal)
}

// ConsumerMeta reads the shard metadata of Consumer id in v.
func ConsumerMeta(v *statemachine.View, id ids.ObjectID) (opt.Val[consumerkey.ConsumerShardMeta], error) {
	return consumerMeta(v, id)
}

// WaitDue returns the earliest redelivery or defer deadline for Consumer id.
func WaitDue(v *statemachine.View, id ids.ObjectID) (opt.Val[ids.EpochMicros], error) {
	return firstWaitDue(v, consumerkey.ConsumerWaitDueSpan(id))
}

// ReadScheduleState reads the firing state of Schedule id in v, or the zero
// state if absent.
func ReadScheduleState(v *statemachine.View, id ids.ObjectID) (streamkey.ScheduleState, error) {
	return readScheduleState(v, id)
}
