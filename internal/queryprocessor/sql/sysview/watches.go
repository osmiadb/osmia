package sysview

import (
	"fmt"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

func readWatches(c *Context, yield func(row systemviews.WatchesRow[types.Value]) error) error {
	if c.Server.Watches == nil {
		return nil
	}
	for _, r := range c.Server.Watches() {
		charge := len(r.NodeID) + len(r.ShardID) + len(r.Fingerprint) + len(r.Statement)
		tenantType := types.Null()
		tenantID := types.Null()
		if qt, ok := r.Tenant.Get(); ok {
			if tid, hasID := qt.Key.Get(); hasID {
				charge += len(qt.TypeName) + len(tid)
				tenantType = types.StringValue(qt.TypeName)
				tenantID = types.StringValue(tid)
			}
		}
		tag := types.Null()
		if tg, ok := r.Tag.Get(); ok {
			ts := tg.String()
			charge += len(ts)
			tag = types.StringValue(ts)
		}
		roleNames := make([]types.Value, len(r.RoleNames))
		for i, rn := range r.RoleNames {
			charge += len(rn)
			roleNames[i] = types.StringValue(rn)
		}
		if tn, ok := r.TokenName.Get(); ok {
			charge += len(tn)
		}
		if iss, ok := r.TokenIssuerName.Get(); ok {
			charge += len(iss)
		}
		if sub, ok := r.Subject.Get(); ok {
			charge += len(sub)
		}
		if err := c.Acct.Pass(charge); err != nil {
			return err
		}
		startedMicros := ids.EpochMicrosOf(r.StartedAt.Truncate(time.Microsecond))
		startedAt, ok := timeval.TimestampFromMicros(int64(startedMicros))
		if !ok {
			return fmt.Errorf("watch started_at %d microseconds is outside TIMESTAMP range", startedMicros)
		}
		if err := yield(systemviews.WatchesRow[types.Value]{
			Id:                 types.UUIDValue(r.ID),
			NodeId:             types.StringValue(r.NodeID),
			ShardId:            types.StringValue(string(r.ShardID)),
			TenantType:         tenantType,
			Tenant:             tenantID,
			Tag:                tag,
			RoleNames:          types.ArrayValue(roleNames),
			TokenName:          nullableString(r.TokenName),
			TokenIssuerName:    nullableString(r.TokenIssuerName),
			Subject:            nullableString(r.Subject),
			StartedAt:          types.TimestampValue(startedAt),
			Fingerprint:        types.StringValue(r.Fingerprint),
			Statement:          types.StringValue(r.Statement),
			StatementTruncated: types.BoolValue(r.StatementTruncated),
			ReadRecordBytes:    types.Uint64Value(r.ReadRecordBytes),
			ReadsShared:        types.BoolValue(r.ReadsShared),
		}); err != nil {
			return err
		}
	}
	return nil
}
