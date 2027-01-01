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

type droppedKind uint8

const (
	droppedNone droppedKind = iota
	droppedConsumer
	droppedStream
)

//sumtype:decl
type droppedTarget interface {
	droppedTarget()
}

type droppedConsumerTarget struct {
	id   ids.ObjectID
	span keyspace.Span
}

type droppedStreamTarget struct {
	id   ids.ObjectID
	span keyspace.Span
}

func (droppedConsumerTarget) droppedTarget() {}
func (droppedStreamTarget) droppedTarget()   {}

// exhaustruct in golangci-lint (not the Go compiler) checks keys.Cases.
var droppedKindOf = keys.NewTable(keys.Cases[droppedKind]{
	ConsumerState:     droppedConsumer,
	StreamEvent:       droppedStream,
	TableRow:          droppedNone,
	IndexEntry:        droppedNone,
	UniqueEntry:       droppedNone,
	AutoIncrement:     droppedNone,
	IdempotencyKey:    droppedNone,
	Job:               droppedNone,
	StatementStats:    droppedNone,
	Descriptor:        droppedNone,
	Name:              droppedNone,
	IdCounter:         droppedNone,
	Role:              droppedNone,
	Grant:             droppedNone,
	Token:             droppedNone,
	Issuer:            droppedNone,
	TokenHash:         droppedNone,
	ClusterState:      droppedNone,
	StreamEnd:         droppedNone,
	ColumnarPart:      droppedNone,
	ColumnarWatermark: droppedNone,
	ShardMap:          droppedNone,
	RowIdCounter:      droppedNone,
	RowIdMap:          droppedNone,
	ColumnarMark:      droppedNone,
	StreamMeta:        droppedNone,
	ScheduleState:     droppedNone,
	TenantFence:       droppedNone,
	OutboxMeta:        droppedNone,
	OutboxPayload:     droppedNone,
	InboxDedup:        droppedNone,
	RetiredDedup:      droppedNone,
	ControlState:      droppedNone,
	DatabaseId:        droppedNone,
	TenantStats:       droppedNone,
	JobProgress:       droppedNone,
	TenantJob:         droppedNone,
	TableJobLease:     droppedNone,
	ActiveDmlJob:      droppedNone,
	JobData:           droppedNone,
	RowCell:           droppedNone,
	StampSigningKey:   droppedNone,
	EventEntry:        droppedNone,
	EventMeta:         droppedNone,
})

func droppedTargetFor(kind keys.Kind, id ids.ObjectID) (droppedTarget, bool) {
	switch droppedKindOf.Get(kind) {
	case droppedConsumer:
		return droppedConsumerTarget{id: id, span: consumerkey.ConsumerStateGroupSpan(id)}, true
	case droppedStream:
		return droppedStreamTarget{id: id, span: streamkey.StreamEventGroupSpan(id)}, true
	case droppedNone:
		return nil, false
	}
	return nil, false
}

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
		target, ok := droppedTargetFor(kind, ids.ObjectID(group))
		if !ok {
			continue
		}
		switch t := target.(type) {
		case droppedConsumerTarget:
			if bytes.Equal(r.Lower, t.span.Start) && bytes.Equal(r.Upper, t.span.End) {
				out = append(out, t.id)
			}
		case droppedStreamTarget:
			if bytes.Equal(r.Lower, t.span.Start) && bytes.Equal(r.Upper, t.span.End) {
				streams = append(streams, t.id)
			}
		}
	}
	slices.Sort(out)
	return slices.Compact(out), streams
}
