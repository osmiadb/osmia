package sysview

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// readOutbox reads system.outbox: a row for each group of the events of EMIT
// ASYNC INTO that a shard holds, in the order of the shards, and on each
// shard in the order of the keys of the groups by their receiver. It reads
// those keys with SystemShardLookup, which gives the shard of each, and the
// counts of each group from the keys of its sender. The reason of the last
// try of a group is what the server keeps of it in memory, at the time of
// the read.
//
// A tenant type that was dropped while its tenants held events has no name:
// the row names it by its ID, as "#<id>", so that it is not NULL, which
// names the Global Shard or a global target.
func readOutbox(c *Context, yield func(row systemviews.OutboxRow[types.Value]) error) error {
	if c.SystemShardLookup == nil {
		return errors.New("system.outbox reads the keys of each shard, and the read has no reader of them")
	}
	span := outboxkey.OutboxDestIndexAllSpan()
	return c.SystemShardLookup(span.Start, span.End, func(shardID ids.ShardID, key, _ []byte) error {
		if err := c.Acct.Pass(len(key)); err != nil {
			return err
		}
		k, err := outboxkey.DecodeOutboxShardMetaKey(key)
		if err != nil {
			return err
		}
		g := k.Group
		gkey, err := outboxkey.OutboxGroupKey(g)
		if err != nil {
			return err
		}
		var raw []byte
		if err := c.names()(gkey, append(bytes.Clone(gkey), 0), func(_, value []byte) error {
			raw = bytes.Clone(value)
			return nil
		}); err != nil {
			return err
		}
		if raw == nil {
			return fmt.Errorf("the shard %q has a group of EMIT ASYNC INTO by its receiver, and no counts of the group", shardID)
		}
		meta, err := outboxkey.DecodeOutboxGroupMeta(raw)
		if err != nil {
			return err
		}
		oldest, ok := timeval.TimestampFromMicros(int64(meta.OldestEmittedAtMicros))
		if !ok {
			return fmt.Errorf("a group of EMIT ASYNC INTO has the commit time %d microseconds, outside the range of TIMESTAMP", meta.OldestEmittedAtMicros)
		}
		srcType, src, err := c.outboxParty(g.Src)
		if err != nil {
			return err
		}
		dstType, dst, err := c.outboxParty(g.Dst)
		if err != nil {
			return err
		}
		target := "STREAM"
		if meta.TargetKind == outboxkey.OutboxTargetQueue {
			target = "QUEUE"
		}
		reason := types.Null()
		if c.Server.OutboxLastError != nil {
			if r, ok := c.Server.OutboxLastError(shardID, g); ok {
				reason = types.StringValue(r)
			}
		}
		return yield(systemviews.OutboxRow[types.Value]{
			ShardId:          types.StringValue(string(shardID)),
			SourceTenantType: srcType,
			SourceTenant:     src,
			TargetType:       types.StringValue(target),
			TargetSchema:     types.StringValue(meta.TargetSchema),
			TargetName:       types.StringValue(meta.TargetName),
			TargetTenantType: dstType,
			TargetTenant:     dst,
			PendingCount:     types.Uint64Value(meta.PendingCount),
			PendingBytes:     types.Uint64Value(meta.PendingBytes),
			OldestEmittedAt:  types.TimestampValue(oldest),
			LastErrorReason:  reason,
		})
	})
}

// outboxParty returns the tenant type and the tenant ID of the sender or
// the receiver t of a group, or NULL and NULL for no tenant.
func (c *Context) outboxParty(t keyspace.Tenant) (typeName, id types.Value, err error) {
	tid, ok := t.ID()
	if !ok {
		return types.Null(), types.Null(), nil
	}
	name, err := c.tenantTypeName(uint64(t.TypeID()))
	if err != nil {
		if _, named := c.tenantTypes[uint64(t.TypeID())]; c.tenantTypes == nil || named {
			return types.Value{}, types.Value{}, err
		}
		name = fmt.Sprintf("#%d", t.TypeID())
	}
	return types.StringValue(name), types.StringValue(tid), nil
}
