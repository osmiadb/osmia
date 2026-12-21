package adjudicator

import (
	"bytes"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

var droppedSpanOf = keys.NewTable(keys.Cases[func(ids.ObjectID) (keyspace.Span, bool)]{
	ConsumerState:     func(id ids.ObjectID) (keyspace.Span, bool) { return consumerkey.ConsumerStateGroupSpan(id), false },
	StreamEvent:       func(id ids.ObjectID) (keyspace.Span, bool) { return streamkey.StreamEventGroupSpan(id), true },
	TableRow:          nil,
	IndexEntry:        nil,
	UniqueEntry:       nil,
	AutoIncrement:     nil,
	IdempotencyKey:    nil,
	Job:               nil,
	StatementStats:    nil,
	Descriptor:        nil,
	Name:              nil,
	IdCounter:         nil,
	Role:              nil,
	Grant:             nil,
	Token:             nil,
	Issuer:            nil,
	TokenHash:         nil,
	ClusterState:      nil,
	StreamEnd:         nil,
	ColumnarPart:      nil,
	ColumnarWatermark: nil,
	ShardMap:          nil,
	RowIdCounter:      nil,
	RowIdMap:          nil,
	ColumnarMark:      nil,
	StreamMeta:        nil,
	ScheduleState:     nil,
	TenantFence:       nil,
	OutboxMeta:        nil,
	OutboxPayload:     nil,
	InboxDedup:        nil,
	RetiredDedup:      nil,
	ControlState:      nil,
})

// droppedConsumers returns the Consumers whose state on the shard the
// mutations delete with one range each, as the sync of the catalog writes the
// drop of a Consumer, and the Streams whose events they delete with one range
// each, as it writes the drop of a Stream.
func droppedConsumers(mutations []logentry.Mutation) (out, streams []ids.ObjectID) {
	for _, m := range mutations {
		r, ok := m.(logentry.TableDeleteRange)
		if !ok {
			continue
		}
		kind, group, ok := keyspace.GroupID(r.Lower)
		if !ok {
			continue
		}
		spanOf := droppedSpanOf.Get(kind)
		if spanOf == nil {
			continue
		}
		id := ids.ObjectID(group)
		span, isStream := spanOf(id)
		if !bytes.Equal(r.Lower, span.Start) || !bytes.Equal(r.Upper, span.End) {
			continue
		}
		if isStream {
			streams = append(streams, id)
		} else {
			out = append(out, id)
		}
	}
	slices.Sort(out)
	return slices.Compact(out), streams
}
