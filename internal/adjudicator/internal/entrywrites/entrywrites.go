// Package entrywrites deterministically derives the tracked key write ranges
// from the mutations of a committed log entry.
//
// Invariants:
//   - Every key kind in defs/keys is explicitly classified in tracksHistoryKind
//     through keys.NewTable; exhaustruct in golangci-lint (not the Go compiler)
//     fails on a new key kind until classified.
//   - TableRow, IndexEntry, UniqueEntry, Descriptor, Name, RowIdMap,
//     and RowCell are always tracked. StreamEvent and EventEntry are tracked
//     except tenant-stats keys (streamkey.IsTenantStatsKey and
//     eventkey.IsEventTenantStatsKey). ConsumerState is tracked only for DLQ
//     index keys (consumerkey.IsDeadLetterIndexKey).
//   - A TableDeleteRange whose span overlaps only untracked key kinds is
//     omitted; a span that overlaps a tracked kind or no registered kind tag is
//     retained with cloned bounds so callers do not pin the entry buffer.
//   - StreamAppend and StreamDelete are ignored because SQL reads stream_event
//     index keys instead of stream positions.
//   - Unprefixed keys without a registered kind tag default to tracked.
package entrywrites

import (
	"bytes"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

func trackAll([]byte) bool { return true }

func isTrackedStreamEvent(key []byte) bool {
	return !streamkey.IsTenantStatsKey(key)
}

func isTrackedEventEntry(key []byte) bool {
	return !eventkey.IsEventTenantStatsKey(key)
}

func isTrackedConsumerState(key []byte) bool {
	_, _, rest, err := consumerkey.DecodeConsumerStatePrefix(key)
	if err != nil || len(rest) == 0 {
		return true
	}
	return consumerkey.IsDeadLetterIndexKey(key)
}

var tracksHistoryKind = keys.NewTable(keys.Cases[func([]byte) bool]{
	TableRow:          trackAll,
	IndexEntry:        trackAll,
	UniqueEntry:       trackAll,
	AutoIncrement:     nil,
	IdempotencyKey:    nil,
	Job:               nil,
	StatementStats:    nil,
	Descriptor:        trackAll,
	Name:              trackAll,
	IdCounter:         nil,
	ConsumerState:     isTrackedConsumerState,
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
	RowIdMap:          trackAll,
	ColumnarMark:      nil,
	StreamEvent:       isTrackedStreamEvent,
	StreamMeta:        nil,
	ScheduleState:     nil,
	TenantFence:       nil,
	OutboxMeta:        nil,
	OutboxPayload:     nil,
	InboxDedup:        nil,
	RetiredDedup:      nil,
	ControlState:      nil,
	DatabaseId:        nil,
	TenantStats:       nil,
	JobProgress:       nil,
	TenantJob:         nil,
	TableJobLease:     nil,
	ActiveDmlJob:      nil,
	JobData:           nil,
	RowCell:           trackAll,
	StampSigningKey:   nil,
	EventEntry:        isTrackedEventEntry,
	EventMeta:         nil,
})

// Derive returns the tracked write ranges of mutations.
func Derive(mutations []logentry.Mutation) []commitrequest.Range {
	if len(mutations) == 0 {
		return nil
	}
	v := visitor{}
	for _, m := range mutations {
		m.AcceptMutation(&v)
	}
	return v.writes
}

type visitor struct {
	writes []commitrequest.Range
}

var _ logentry.MutationVisitor = (*visitor)(nil)

func (v *visitor) recordPoint(key []byte) {
	k, ok := keys.KindOf(key)
	if !ok {
		v.writes = append(v.writes, commitrequest.Point(key))
		return
	}
	pred := tracksHistoryKind.Get(k)
	if pred != nil && pred(key) {
		v.writes = append(v.writes, commitrequest.Point(key))
	}
}

func (v *visitor) VisitTablePut(m logentry.TablePut) {
	v.recordPoint(m.Key)
}

func (v *visitor) VisitTableDelete(m logentry.TableDelete) {
	v.recordPoint(m.Key)
}

func (v *visitor) VisitTableDeleteRange(m logentry.TableDeleteRange) {
	if m.Upper != nil && bytes.Compare(m.Lower, m.Upper) >= 0 {
		return
	}
	if !shouldTrackRange(m.Lower, m.Upper) {
		return
	}
	v.writes = append(v.writes, commitrequest.Range{
		Lower: bytes.Clone(m.Lower),
		Upper: bytes.Clone(m.Upper),
	})
}

func (v *visitor) VisitStreamAppend(logentry.StreamAppend) {}

func (v *visitor) VisitStreamDelete(logentry.StreamDelete) {}

func shouldTrackRange(lower, upper []byte) bool {
	foundAny := false
	for _, k := range keys.Kinds() {
		if !overlapsKind(lower, upper, k) {
			continue
		}
		foundAny = true
		if tracksHistoryKind.Get(k) != nil {
			return true
		}
	}
	return !foundAny
}

func overlapsKind(lower, upper []byte, k keys.Kind) bool {
	return bytes.Compare(lower, k.End()) < 0 && (upper == nil || bytes.Compare(k.Tag(), upper) < 0)
}
