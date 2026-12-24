package sysview

import (
	"fmt"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

func readQueries(c *Context, yield func(row systemviews.QueriesRow[types.Value]) error) error {
	if c.Server.Queries == nil {
		return nil
	}
	for _, r := range c.Server.Queries() {
		stmtLen := 0
		stmt := types.Null()
		truncated := false
		if s, ok := r.Statement.Get(); ok {
			stmtLen = len(s)
			stmt = types.StringValue(s)
			truncated = r.StatementTruncated
		}
		if err := c.Acct.Pass(len(r.Kind) + len(r.State) + stmtLen); err != nil {
			return err
		}
		tenantType := types.Null()
		tenantID := types.Null()
		if tid, ok := r.Tenant.Get(); ok {
			var typeName string
			if tt, hasTT := r.TenantType.Get(); hasTT {
				typeName = tt
			} else {
				var err error
				typeName, err = c.tenantTypeName(r.Tenant.TypeID())
				if err != nil {
					return err
				}
			}
			tenantType = types.StringValue(typeName)
			tenantID = types.StringValue(tid)
		}
		tag := types.Null()
		if tg, ok := r.Tag.Get(); ok {
			tag = types.StringValue(tg.String())
		}
		roleNames := make([]types.Value, len(r.RoleNames))
		for i, rn := range r.RoleNames {
			roleNames[i] = types.StringValue(rn)
		}
		startedMicros := ids.EpochMicrosOf(r.StartedAt.Truncate(time.Microsecond))
		startedAt, ok := timeval.TimestampFromMicros(int64(startedMicros))
		if !ok {
			return fmt.Errorf("query started_at %d microseconds is outside TIMESTAMP range", startedMicros)
		}
		if err := yield(systemviews.QueriesRow[types.Value]{
			Id:                 types.UUIDValue(r.ID),
			Kind:               types.StringValue(r.Kind),
			TenantType:         tenantType,
			Tenant:             tenantID,
			Tag:                tag,
			RoleNames:          types.ArrayValue(roleNames),
			TokenName:          nullableString(r.TokenName),
			TokenIssuerName:    nullableString(r.TokenIssuerName),
			Subject:            nullableString(r.Subject),
			StartedAt:          types.TimestampValue(startedAt),
			State:              types.StringValue(r.State),
			Statement:          stmt,
			StatementTruncated: types.BoolValue(truncated),
		}); err != nil {
			return err
		}
	}
	return nil
}
