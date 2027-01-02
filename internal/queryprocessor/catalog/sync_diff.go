package catalog

import (
	"bytes"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
)

// DropMutations returns the mutations that delete the keys of the Stream,
// the Consumer, the Queue, or the Schedule d from a Data Shard when its
// definition is deleted, or none for another object. A Queue has the keys
// of a Stream and of a Consumer, both with its object ID, and a Schedule
// also the state of its automatic firing.
func DropMutations(d Descriptor) []logentry.Mutation {
	none := func() []logentry.Mutation { return nil }
	return MatchDescriptor(d, DescriptorCases[[]logentry.Mutation]{
		Namespace:   func(*Namespace) []logentry.Mutation { return none() },
		NominalType: func(*NominalType) []logentry.Mutation { return none() },
		Table:       func(*Table) []logentry.Mutation { return none() },
		Stream:      func(s *Stream) []logentry.Mutation { return streamDrop(s.ID) },
		Queue: func(q *Queue) []logentry.Mutation {
			return slices.Concat(streamDrop(q.ID), consumerDrop(q.ID))
		},
		Consumer: func(c *Consumer) []logentry.Mutation { return consumerDrop(c.ID) },
		Schedule: func(s *Schedule) []logentry.Mutation {
			return slices.Concat(streamDrop(s.ID), consumerDrop(s.ID),
				[]logentry.Mutation{logentry.TableDelete{Key: streamkey.ScheduleStateKey(s.ID)}})
		},
		Event: func(e *Event) []logentry.Mutation { return eventDrop(e.ID) },
	})
}

func eventDrop(id ObjectID) []logentry.Mutation {
	entries, meta := eventkey.EventEntryGroupSpan(id), eventkey.EventMetaGroupSpan(id)
	return []logentry.Mutation{
		logentry.TableDeleteRange{Lower: entries.Start, Upper: entries.End},
		logentry.TableDeleteRange{Lower: meta.Start, Upper: meta.End},
		logentry.StreamDelete{Stream: logentry.StreamID(id), Drop: true},
	}
}

// streamDrop returns the mutations that delete the Stream id from a Data
// Shard: the keys of its events and of its counts, and its positions in the
// Stream layer.
func streamDrop(id ObjectID) []logentry.Mutation {
	events, meta := streamkey.StreamEventGroupSpan(id), streamkey.StreamMetaGroupSpan(id)
	return []logentry.Mutation{
		logentry.TableDeleteRange{Lower: events.Start, Upper: events.End},
		logentry.TableDeleteRange{Lower: meta.Start, Upper: meta.End},
		logentry.StreamDelete{Stream: logentry.StreamID(id), Drop: true},
	}
}

// consumerDrop returns the mutations that delete the delivery state of the
// Consumer, Queue, or Schedule id from a Data Shard.
func consumerDrop(id ObjectID) []logentry.Mutation {
	state := consumerkey.ConsumerStateGroupSpan(id)
	return []logentry.Mutation{
		logentry.TableDeleteRange{Lower: state.Start, Upper: state.End},
	}
}

// DiffChange is the change of one key of the catalog of a Data Shard to the
// catalog of Meta: Change puts or deletes the key, and Dropped deletes the
// keys of the Data Shard that the change takes away.
type DiffChange struct {
	Change  logentry.Mutation
	Dropped []logentry.Mutation
}

// Diff returns the changes that make the catalog that shard reads the
// catalog that meta reads, in the order of the keys. A key that only shard
// has is deleted, with the keys of its table, Stream, Consumer, Queue, or
// Schedule when it is a definition. A key whose value differs is put, with
// the deletes of the spans that the change of the definition of a table
// takes away.
func Diff(meta, shard Scan) ([]DiffChange, error) {
	metaKeys, err := catalogKeys(meta)
	if err != nil {
		return nil, err
	}
	shardKeys, err := catalogKeys(shard)
	if err != nil {
		return nil, err
	}
	all := slices.Sorted(maps.Keys(metaKeys))
	for k := range shardKeys {
		if _, ok := metaKeys[k]; !ok {
			all = append(all, k)
		}
	}
	slices.Sort(all)
	var out []DiffChange
	markedStreams := map[ObjectID]bool{}
	for _, k := range all {
		mv, inMeta := metaKeys[k]
		sv, inShard := shardKeys[k]
		key := []byte(k)
		switch {
		case inMeta && !inShard:
			out = append(out, DiffChange{Change: logentry.TablePut{Key: key, Value: mv}})
		case inMeta && !bytes.Equal(mv, sv):
			dropped, err := changedTableSpans(key, sv, mv)
			if err != nil {
				return nil, err
			}
			out = append(out, DiffChange{Change: logentry.TablePut{Key: key, Value: mv}, Dropped: dropped})
		case !inMeta:
			dropped, streamID, hasStream, err := deletedKeys(key, sv)
			if err != nil {
				return nil, err
			}
			if hasStream && !markedStreams[streamID] {
				if _, streamLive := metaKeys[string(DescriptorKey(streamID))]; streamLive {
					existing, err := readDiffPending(shard, streamID)
					if err != nil {
						return nil, err
					}
					next := streamkey.NextDiffPending(existing)
					dropped = append(dropped, logentry.TablePut{
						Key:   streamkey.StreamDiffPendingKey(streamID),
						Value: streamkey.EncodeDiffPending(next),
					})
					markedStreams[streamID] = true
				}
			}
			out = append(out, DiffChange{Change: logentry.TableDelete{Key: key}, Dropped: dropped})
		}
	}
	return out, nil
}

func readDiffPending(shard Scan, streamID ObjectID) (opt.Val[streamkey.DiffPending], error) {
	key := streamkey.StreamDiffPendingKey(streamID)
	upper := append(bytes.Clone(key), 0)
	var out opt.Val[streamkey.DiffPending]
	if err := shard(key, upper, func(k, value []byte) error {
		if !bytes.Equal(k, key) {
			return nil
		}
		dp, err := streamkey.DecodeDiffPending(value)
		if err != nil {
			return err
		}
		out = opt.Some(dp)
		return nil
	}); err != nil {
		return opt.None[streamkey.DiffPending](), err
	}
	return out, nil
}

// catalogKeys returns a copy of each key of the catalog that scan reads,
// with its value.
func catalogKeys(scan Scan) (map[string][]byte, error) {
	out := map[string][]byte{}
	for _, k := range keys.Kinds() {
		if !k.Catalog() {
			continue
		}
		if err := scan(k.Tag(), k.End(), func(key, value []byte) error {
			out[string(key)] = bytes.Clone(value)
			return nil
		}); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// deletedKeys returns the deletes of the keys of a Data Shard that the
// delete of the catalog key key, whose value was value, takes away: the
// spans of a table, and the keys of a Stream, a Consumer, a Queue, or a
// Schedule. When key names a Consumer descriptor, streamID holds its Stream
// and hasStream is true.
func deletedKeys(key, value []byte) (muts []logentry.Mutation, streamID ObjectID, hasStream bool, err error) {
	if !bytes.HasPrefix(key, keys.Descriptor.Tag()) {
		return nil, 0, false, nil
	}
	id, err := DecodeDescriptorKey(key)
	if err != nil {
		return nil, 0, false, err
	}
	d, err := DecodeDescriptor(id, value)
	if err != nil {
		return nil, 0, false, err
	}
	var out []logentry.Mutation
	switch desc := d.(type) {
	case *Table:
		for _, span := range TableSpans(id) {
			out = append(out, logentry.TableDeleteRange{Lower: span.Start, Upper: span.End})
		}
	case *Consumer:
		streamID, hasStream = desc.Stream, true
	case *Namespace, *NominalType, *Stream, *Queue, *Schedule, *Event:
	}
	return append(out, DropMutations(d)...), streamID, hasStream, nil
}

// changedTableSpans returns the deletes of the ranges of the keys that the
// change of the definition of a table at the descriptor key key, from the
// value before to the value after, takes away, as DroppedSpans gives them,
// or none when key is not the descriptor key of a table.
func changedTableSpans(key, before, after []byte) ([]logentry.Mutation, error) {
	if !bytes.HasPrefix(key, keys.Descriptor.Tag()) {
		return nil, nil
	}
	id, err := DecodeDescriptorKey(key)
	if err != nil {
		return nil, err
	}
	old, err := DecodeDescriptor(id, before)
	if err != nil {
		return nil, err
	}
	def, err := DecodeDescriptor(id, after)
	if err != nil {
		return nil, err
	}
	oldTable, ok := old.(*Table)
	newTable, isTable := def.(*Table)
	if !ok || !isTable {
		return nil, nil
	}
	spans, err := DroppedSpans(oldTable, newTable)
	if err != nil {
		return nil, err
	}
	out := make([]logentry.Mutation, len(spans))
	for i, span := range spans {
		out[i] = logentry.TableDeleteRange{Lower: span.Start, Upper: span.End}
	}
	return out, nil
}

// ScheduleLiquidation counts the scheduled times of a rule of the Schedule
// that passed while the rule was in force, from its raw catalog anchor
// OldAnchorMicros (combined by the Adjudicator with ScheduleResumeMicros and
// any stored reset baseline) up to UpToMicros, so that the entry that ends the
// rule holds them.
type ScheduleLiquidation struct {
	Schedule                    ObjectID
	OldCron, OldTimeZone        string
	OldAnchorMicros, UpToMicros ids.EpochMicros
}

// ScheduleLiquidations returns the liquidations of the change of the
// catalog mutations, on a state whose catalog old and scan read before the
// change. When old has not paused background work, a Schedule that old has not
// paused gets a liquidation up to its new anchor when the change gives it a
// new rule, up to its paused time when the change pauses it, and up to
// background_paused_at_micros when the change pauses background work (using
// scan so untouched Schedules are liquidated identically for incremental deltas
// and full diffs). Raw catalog anchors are preserved in OldAnchorMicros and
// liquidations for rules already active in old are emitted even when
// UpToMicros <= OldAnchorMicros so the Adjudicator can evaluate stored reset
// baselines and clear BlockedReason. While old has background_paused set, no
// Schedule rule is active and no liquidation is emitted.
func ScheduleLiquidations(old Get, scan Scan, mutations []logentry.Mutation) ([]ScheduleLiquidation, error) {
	oldControl, err := old.ControlState()
	if err != nil {
		return nil, err
	}
	if oldControl.BackgroundPaused {
		return nil, nil
	}
	var (
		hasControl  bool
		nextControl ControlState
	)
	deleted := map[ObjectID]bool{}
	for _, m := range mutations {
		switch m := m.(type) {
		case logentry.TablePut:
			if bytes.Equal(m.Key, keyspace.ControlStateKey()) {
				c, err := DecodeControlState(m.Value)
				if err != nil {
					return nil, err
				}
				nextControl, hasControl = c, true
			}
		case logentry.TableDelete:
			if bytes.Equal(m.Key, keyspace.ControlStateKey()) {
				nextControl, hasControl = ControlState{}, true
				continue
			}
			if bytes.HasPrefix(m.Key, keys.Descriptor.Tag()) {
				id, err := DecodeDescriptorKey(m.Key)
				if err != nil {
					return nil, err
				}
				deleted[id] = true
			}
		}
	}
	var bgPausedAt opt.Val[ids.EpochMicros]
	if hasControl && nextControl.BackgroundPaused {
		bgPausedAt = nextControl.BackgroundPausedAtMicros
	}
	capAt := func(upTo ids.EpochMicros) ids.EpochMicros {
		if at, ok := bgPausedAt.Get(); ok {
			return min(upTo, at)
		}
		return upTo
	}
	seen := map[ObjectID]bool{}
	var out []ScheduleLiquidation
	for _, m := range mutations {
		put, ok := m.(logentry.TablePut)
		if !ok || !bytes.HasPrefix(put.Key, keys.Descriptor.Tag()) {
			continue
		}
		id, err := DecodeDescriptorKey(put.Key)
		if err != nil {
			return nil, err
		}
		kind, err := PeekDescriptorKind(put.Value)
		if err != nil {
			return nil, fmt.Errorf("decode the descriptor of the object %d: %w", id, err)
		}
		if kind != KindSchedule {
			continue
		}
		seen[id] = true
		d, err := DecodeDescriptor(id, put.Value)
		if err != nil {
			return nil, err
		}
		next, ok := d.(*Schedule)
		if !ok {
			return nil, fmt.Errorf("the descriptor of the object %d is not of a schedule", id)
		}
		rawNextAnchor, err := next.CommittedAnchor()
		if err != nil {
			return nil, err
		}
		oldDesc, found, err := old.Descriptor(id)
		if err != nil {
			return nil, err
		}
		if !found {
			if at, ok := bgPausedAt.Get(); ok && !next.PausedAt.IsSome() && rawNextAnchor < at {
				out = append(out, ScheduleLiquidation{
					Schedule: id, OldCron: next.Cron, OldTimeZone: next.TimeZone, OldAnchorMicros: rawNextAnchor, UpToMicros: at,
				})
			}
			continue
		}
		prev, ok := oldDesc.(*Schedule)
		if !ok {
			continue
		}
		if prev.PausedAt.IsSome() {
			if at, ok := bgPausedAt.Get(); ok && !next.PausedAt.IsSome() && rawNextAnchor < at {
				out = append(out, ScheduleLiquidation{
					Schedule: id, OldCron: next.Cron, OldTimeZone: next.TimeZone, OldAnchorMicros: rawNextAnchor, UpToMicros: at,
				})
			}
			continue
		}
		rawPrevAnchor, err := prev.CommittedAnchor()
		if err != nil {
			return nil, err
		}
		if rawNextAnchor != rawPrevAnchor {
			out = append(out, ScheduleLiquidation{
				Schedule: id, OldCron: prev.Cron, OldTimeZone: prev.TimeZone, OldAnchorMicros: rawPrevAnchor, UpToMicros: capAt(rawNextAnchor),
			})
		}
		switch {
		case next.PausedAt.IsSome():
			pausedAt, _ := next.PausedAt.Get()
			if upTo := capAt(pausedAt); rawNextAnchor == rawPrevAnchor || upTo > rawNextAnchor {
				out = append(out, ScheduleLiquidation{
					Schedule: id, OldCron: next.Cron, OldTimeZone: next.TimeZone, OldAnchorMicros: rawNextAnchor, UpToMicros: upTo,
				})
			}
		case bgPausedAt.IsSome():
			at, _ := bgPausedAt.Get()
			if rawNextAnchor == rawPrevAnchor || at > rawNextAnchor {
				out = append(out, ScheduleLiquidation{
					Schedule: id, OldCron: next.Cron, OldTimeZone: next.TimeZone, OldAnchorMicros: rawNextAnchor, UpToMicros: at,
				})
			}
		}
	}
	if at, ok := bgPausedAt.Get(); ok && scan != nil {
		if err := ScanSchedules(scan, func(id ObjectID, prev *Schedule) error {
			if seen[id] || deleted[id] || prev.PausedAt.IsSome() {
				return nil
			}
			rawPrevAnchor, err := prev.CommittedAnchor()
			if err != nil {
				return err
			}
			out = append(out, ScheduleLiquidation{
				Schedule: id, OldCron: prev.Cron, OldTimeZone: prev.TimeZone, OldAnchorMicros: rawPrevAnchor, UpToMicros: at,
			})
			return nil
		}); err != nil {
			return nil, err
		}
	}
	return out, nil
}
