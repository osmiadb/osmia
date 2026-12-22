package logentry

import (
	"fmt"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
)

// StreamDelete deletes events of a stream of the Stream layer by their
// positions, or the whole stream when Drop is true. Ranges are the
// positions, in increasing order: the ranges do not overlap and do not
// touch, and each starts before it ends. Erase marks a deletion that requires
// physical erasure within the range-delete erasure bound. A StreamDelete that
// does not drop the stream has at least one range.
type StreamDelete struct {
	Stream StreamID
	Drop   bool
	Ranges []StreamPosRange
	Erase  bool
}

// StreamPosRange is the positions from Start up to End. Start is in the
// range, and End is not.
type StreamPosRange struct {
	Start, End StreamPos
}

func (StreamDelete) isMutation() {}

// CheckStreamDelete returns an error when d, the mutation i of n, is not a
// StreamDelete that every build can apply: it deletes nothing, or its ranges
// are empty, reversed, or not in increasing order apart from each other.
func CheckStreamDelete(i, n int, d StreamDelete) error {
	what := fmt.Sprintf("mutation %d of %d deletes %d ranges of the events of stream %d", i, n, len(d.Ranges), d.Stream)
	if !d.Drop && len(d.Ranges) == 0 {
		return fmt.Errorf("%s, and it does not drop the stream, so it deletes nothing", what)
	}
	for j, r := range d.Ranges {
		switch {
		case r.Start >= r.End:
			return fmt.Errorf("%s, and range %d starts at %d, which is not before its end %d", what, j, r.Start, r.End)
		case j > 0 && r.Start <= d.Ranges[j-1].End:
			return fmt.Errorf("%s, and range %d starts at %d, which is not after the end %d of the range before it", what, j, r.Start, d.Ranges[j-1].End)
		}
	}
	return nil
}

// streamDeleteMessage returns the message of d.
func streamDeleteMessage(d StreamDelete) *internalv1.StreamDelete {
	msg := &internalv1.StreamDelete{StreamId: uint64(d.Stream), Drop: d.Drop, Ranges: make([]*internalv1.StreamPositionRange, len(d.Ranges)), Erase: d.Erase}
	for j, r := range d.Ranges {
		msg.Ranges[j] = &internalv1.StreamPositionRange{Start: uint64(r.Start), End: uint64(r.End)}
	}
	return msg
}

// streamDelete returns the StreamDelete of msg.
func streamDelete(msg *internalv1.StreamDelete) StreamDelete {
	d := StreamDelete{Stream: StreamID(msg.GetStreamId()), Drop: msg.GetDrop(), Erase: msg.GetErase()}
	if rs := msg.GetRanges(); len(rs) > 0 {
		d.Ranges = make([]StreamPosRange, len(rs))
		for j, r := range rs {
			d.Ranges[j] = StreamPosRange{Start: StreamPos(r.GetStart()), End: StreamPos(r.GetEnd())}
		}
	}
	return d
}

// EventText holds user-supplied text of a stream event, such as its name,
// ordering key, or header value. It has no String or LogValue method so event
// data cannot be formatted directly into an error or log line.
type EventText struct {
	s string
}

// NewEventText wraps s as an EventText.
func NewEventText(s string) EventText { return EventText{s: s} }

// Raw returns the text.
func (t EventText) Raw() string { return t.s }

// Len returns the number of bytes in t.
func (t EventText) Len() int { return len(t.s) }

// IsEmpty reports whether t holds the empty text.
func (t EventText) IsEmpty() bool { return t.s == "" }

// EventBytes holds user-supplied payload bytes of a stream event. It has no
// String or LogValue method so event data cannot be formatted directly into
// an error or log line.
type EventBytes struct {
	b []byte
}

// NewEventBytes wraps b as an EventBytes.
func NewEventBytes(b []byte) EventBytes { return EventBytes{b: b} }

// Bytes returns the underlying byte slice.
func (p EventBytes) Bytes() []byte { return p.b }

// Len returns the number of bytes in p.
func (p EventBytes) Len() int { return len(p.b) }

// IsEmpty reports whether p holds no bytes.
func (p EventBytes) IsEmpty() bool { return len(p.b) == 0 }

// StreamEvent is one event as a segment of the Stream layer keeps it: the
// bytes of one event of a StreamAppend are EncodeStreamEvent of it.
type StreamEvent struct {
	// EventID is the UUIDv7 of the event.
	EventID [16]byte
	// Seq is the sequence number of the event in its Stream on its shard.
	Seq ids.StreamSeq
	// EmittedAt and VisibleAt are the commit time of the event and the time
	// from which it is visible, in microseconds since the Unix epoch.
	EmittedAt ids.EpochMicros
	VisibleAt ids.EpochMicros
	// HasTenant says whether the event has a tenant, and TenantTypeID and
	// Tenant are its tenant type ID and its tenant ID when it has one.
	// HasOrderingKey and HasName say the same of the ordering key and of the
	// name.
	HasTenant      bool
	TenantTypeID   ids.TenantTypeID
	Tenant         string
	HasOrderingKey bool
	OrderingKey    EventText
	HasName        bool
	Name           EventText
	// Headers are the headers of the event. EncodeStreamEvent puts them in
	// increasing order of the bytes of their names, and DecodeStreamEvent
	// gives them in that order.
	Headers []StreamHeader
	// Payload is the bytes of the typed columns of the event, in the
	// encoding of the value of a row of a table.
	Payload EventBytes
	// CausedBy are the event IDs of the deliveries that the transaction of
	// the event settled, without duplicates, in the order of their
	// settlements.
	CausedBy [][16]byte
	// HasTick says whether the event is a tick of a Schedule. ScheduledAt is
	// then its scheduled time, in microseconds since the Unix epoch, and
	// Trigger what added it. Both are zero for another event.
	HasTick     bool
	ScheduledAt int64
	Trigger     TickTrigger
}

// TickTrigger is what added a tick of a Schedule.
type TickTrigger uint8

// The triggers of a tick.
const (
	// TickCron is the automatic firing at a scheduled time.
	TickCron TickTrigger = iota + 1
	// TickManual is TRIGGER SCHEDULE.
	TickManual
)

// tickTriggers maps each TickTrigger to its value in the bytes of an event.
var tickTriggers = [...]internalv1.TickTrigger{
	TickCron:   internalv1.TickTrigger_TICK_TRIGGER_CRON,
	TickManual: internalv1.TickTrigger_TICK_TRIGGER_MANUAL,
}

// minEventSize is the least size that Size gives an event. Each event that
// a Stream, a Queue, or a Schedule keeps takes room for its keys and its
// system columns, also a tick with no columns.
const minEventSize = 64

// StreamHeader is one header of an event.
type StreamHeader struct {
	Name  string
	Value EventText
}

// Size returns the size of e that the limits of a Stream count: the bytes of
// its payload, and of the name and the value of each of its headers, and at
// least minEventSize.
func (e StreamEvent) Size() uint64 {
	n := uint64(e.Payload.Len())
	for _, h := range e.Headers {
		n += uint64(len(h.Name)) + uint64(h.Value.Len())
	}
	return max(n, minEventSize)
}

// EncodeStreamEvent returns the bytes of e in a segment. The bytes of one
// event are the same on every build: the headers are in increasing order
// of the bytes of their names, and the encoding is deterministic. It fails
// when two headers have the same name, when the event has a tenant with the
// tenant type ID 0, or when it is a tick with no known trigger.
func EncodeStreamEvent(e StreamEvent) ([]byte, error) {
	headers := slices.Clone(e.Headers)
	slices.SortStableFunc(headers, func(a, b StreamHeader) int { return strings.Compare(a.Name, b.Name) })
	msg := &internalv1.StreamEventRecord{
		EventId:         e.EventID[:],
		Seq:             uint64(e.Seq),
		EmittedAtMicros: int64(e.EmittedAt),
		VisibleAtMicros: int64(e.VisibleAt),
		Headers:         make([]*internalv1.StreamEventHeader, len(headers)),
		Payload:         e.Payload.Bytes(),
	}
	if e.HasTenant {
		if e.TenantTypeID == ids.NoTenantType {
			return nil, fmt.Errorf("encode the event %d: it has a tenant with the tenant type ID 0", e.Seq)
		}
		typeID := uint64(e.TenantTypeID)
		msg.Tenant = &e.Tenant
		msg.TenantTypeId = &typeID
	}
	if e.HasOrderingKey {
		ord := e.OrderingKey.Raw()
		msg.OrderingKey = &ord
	}
	if e.HasName {
		name := e.Name.Raw()
		msg.Name = &name
	}
	if e.HasTick {
		if e.Trigger != TickCron && e.Trigger != TickManual {
			return nil, fmt.Errorf("encode the event %d: it is a tick with the trigger %d, which is no trigger", e.Seq, e.Trigger)
		}
		trigger := tickTriggers[e.Trigger]
		msg.ScheduledAtMicros = &e.ScheduledAt
		msg.TriggerKind = &trigger
	}
	for j, h := range headers {
		if j > 0 && h.Name == headers[j-1].Name {
			return nil, fmt.Errorf("encode the event %d: two headers have the same name of %d bytes", e.Seq, len(h.Name))
		}
		msg.Headers[j] = &internalv1.StreamEventHeader{Name: h.Name, Value: h.Value.Raw()}
	}
	if len(e.CausedBy) > 0 {
		seen := make(map[[16]byte]bool, len(e.CausedBy))
		msg.CausedBy = make([][]byte, len(e.CausedBy))
		for j, id := range e.CausedBy {
			if seen[id] {
				return nil, fmt.Errorf("encode the event %d: its causing event %d is there twice", e.Seq, j)
			}
			seen[id] = true
			msg.CausedBy[j] = id[:]
		}
	}
	data, err := proto.MarshalOptions{Deterministic: true}.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("encode the event %d: %w", e.Seq, err)
	}
	return data, nil
}

// DecodeStreamEvent decodes the bytes of an event that EncodeStreamEvent
// made. It fails when data is not such bytes: the event ID or a causing
// event ID does not have 16 bytes, a causing event ID is there twice, the
// tenant ID and the tenant type ID are not both there or both absent, the
// scheduled time and the trigger of a tick are not both there or both
// absent, the trigger is not known, or the headers are not in increasing
// order of their names.
func DecodeStreamEvent(data []byte) (StreamEvent, error) {
	var msg internalv1.StreamEventRecord
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(data, &msg); err != nil {
		return StreamEvent{}, fmt.Errorf("decode an event of %d bytes: %w", len(data), err)
	}
	if len(msg.GetEventId()) != 16 {
		return StreamEvent{}, fmt.Errorf("decode the event %d: its event ID has %d bytes, want 16", msg.GetSeq(), len(msg.GetEventId()))
	}
	if (msg.Tenant != nil) != (msg.TenantTypeId != nil) || msg.TenantTypeId != nil && msg.GetTenantTypeId() == 0 {
		return StreamEvent{}, fmt.Errorf("decode the event %d: its tenant ID and its tenant type ID do not agree", msg.GetSeq())
	}
	e := StreamEvent{
		Seq:            ids.StreamSeq(msg.GetSeq()),
		EmittedAt:      ids.EpochMicros(msg.GetEmittedAtMicros()),
		VisibleAt:      ids.EpochMicros(msg.GetVisibleAtMicros()),
		HasTenant:      msg.Tenant != nil,
		TenantTypeID:   ids.TenantTypeID(msg.GetTenantTypeId()),
		Tenant:         msg.GetTenant(),
		HasOrderingKey: msg.OrderingKey != nil,
		OrderingKey:    NewEventText(msg.GetOrderingKey()),
		HasName:        msg.Name != nil,
		Name:           NewEventText(msg.GetName()),
		Payload:        NewEventBytes(msg.GetPayload()),
	}
	copy(e.EventID[:], msg.GetEventId())
	if (msg.ScheduledAtMicros != nil) != (msg.TriggerKind != nil) {
		return StreamEvent{}, fmt.Errorf("decode the event %d: its scheduled time and its trigger do not agree", e.Seq)
	}
	if msg.TriggerKind != nil {
		switch msg.GetTriggerKind() {
		case internalv1.TickTrigger_TICK_TRIGGER_CRON:
			e.Trigger = TickCron
		case internalv1.TickTrigger_TICK_TRIGGER_MANUAL:
			e.Trigger = TickManual
		case internalv1.TickTrigger_TICK_TRIGGER_UNSPECIFIED:
		}
		if e.Trigger == 0 {
			return StreamEvent{}, fmt.Errorf("decode the event %d: it is a tick with the trigger %d, which is no trigger", e.Seq, msg.GetTriggerKind())
		}
		e.HasTick, e.ScheduledAt = true, msg.GetScheduledAtMicros()
	}
	if hs := msg.GetHeaders(); len(hs) > 0 {
		e.Headers = make([]StreamHeader, len(hs))
		for j, h := range hs {
			if j > 0 && hs[j-1].GetName() >= h.GetName() {
				return StreamEvent{}, fmt.Errorf("decode the event %d: its header %d is not after the header before it in the order of their names", e.Seq, j)
			}
			e.Headers[j] = StreamHeader{Name: h.GetName(), Value: NewEventText(h.GetValue())}
		}
	}
	if ids := msg.GetCausedBy(); len(ids) > 0 {
		seen := make(map[[16]byte]bool, len(ids))
		e.CausedBy = make([][16]byte, len(ids))
		for j, id := range ids {
			if len(id) != 16 {
				return StreamEvent{}, fmt.Errorf("decode the event %d: its causing event %d has an ID of %d bytes, want 16", e.Seq, j, len(id))
			}
			e.CausedBy[j] = [16]byte(id)
			if seen[e.CausedBy[j]] {
				return StreamEvent{}, fmt.Errorf("decode the event %d: its causing event %d is there twice", e.Seq, j)
			}
			seen[e.CausedBy[j]] = true
		}
	}
	return e, nil
}
