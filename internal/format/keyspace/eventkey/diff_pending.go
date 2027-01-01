package eventkey

import (
	"encoding/binary"
	"fmt"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

// EventDiffPending is the value of the event_meta diff_pending key (sub-mark
// 0x03). Cursor is the next stream position to scan, and NeedsPass records that
// another range deletion arrived while a pass was active.
type EventDiffPending struct {
	Cursor    ids.StreamPos
	NeedsPass bool
}

// EventDiffPendingKey returns the event_meta diff_pending key of eventID.
func EventDiffPendingKey(eventID ids.ObjectID) []byte {
	return append(EventMetaPrefix(eventID), eventShardDiffPendingMark)
}

// DecodeEventDiffPendingKey reads a key created by EventDiffPendingKey.
func DecodeEventDiffPendingKey(key []byte) (eventID ids.ObjectID, err error) {
	eventID, _, err = cutEventMetaKey(key, eventShardDiffPendingMark, 0, "of a pending scattered retirement")
	return eventID, err
}

// EncodeEventDiffPending encodes v into its canonical 9-byte representation.
func EncodeEventDiffPending(v EventDiffPending) []byte {
	out := binary.BigEndian.AppendUint64(make([]byte, 0, EventDiffPendingValueSize), uint64(v.Cursor))
	if v.NeedsPass {
		return append(out, 1)
	}
	return append(out, 0)
}

// DecodeEventDiffPending decodes a value created by EncodeEventDiffPending.
func DecodeEventDiffPending(value []byte) (EventDiffPending, error) {
	if len(value) != EventDiffPendingValueSize {
		return EventDiffPending{}, fmt.Errorf("decode the event pending scattered retirement value: it has %d bytes, want %d", len(value), EventDiffPendingValueSize)
	}
	switch value[8] {
	case 0:
		return EventDiffPending{Cursor: ids.StreamPos(binary.BigEndian.Uint64(value))}, nil
	case 1:
		return EventDiffPending{Cursor: ids.StreamPos(binary.BigEndian.Uint64(value)), NeedsPass: true}, nil
	default:
		return EventDiffPending{}, fmt.Errorf("decode the event pending scattered retirement value: the needs_pass flag %d is not 0 or 1", value[8])
	}
}

// NextEventDiffPending returns the EventDiffPending value to write when a new
// range deletion fires on an event log. When existing is None it returns
// {Cursor: 0, NeedsPass: false}. When existing is Some(cur) it preserves
// cur.Cursor and unconditionally sets NeedsPass true (even when cur.Cursor == 0)
// so positions truncated during multi-step chunk-0 bitset collection are never
// missed.
func NextEventDiffPending(existing opt.Val[EventDiffPending]) EventDiffPending {
	if cur, ok := existing.Get(); ok {
		return EventDiffPending{Cursor: cur.Cursor, NeedsPass: true}
	}
	return EventDiffPending{}
}
