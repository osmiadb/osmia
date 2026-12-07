package catalog

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/gen/internalv1"
)

// StreamRetention is how a Stream keeps its events.
type StreamRetention uint8

// The ways that a Stream keeps its events.
const (
	// RetentionLimits keeps the events within the limits of time and size
	// of the Stream.
	RetentionLimits StreamRetention = iota + 1
	// RetentionWorkQueue drops an event when it is consumed.
	RetentionWorkQueue
)

// StreamOnFull is what an EMIT does when a size limit of its Stream has no
// room for its event.
type StreamOnFull uint8

// The things that an EMIT can do when a size limit has no room.
const (
	// OnFullReject aborts the transaction of the EMIT.
	OnFullReject StreamOnFull = iota + 1
	// OnFullDropOldest deletes the oldest events of the shard, or of the
	// tenant, until the event fits.
	OnFullDropOldest
)

// The lowest values of the limits of a Stream.
const (
	// StreamMaxAgeMinMicros is the shortest max_age, one second in
	// microseconds.
	StreamMaxAgeMinMicros = 1_000_000
	// StreamMaxSizeMinBytes is the smallest max_size and
	// max_size_per_tenant, 1 MiB: an event of the largest size fits.
	StreamMaxSizeMinBytes = 1 << 20
)

// Stream is the definition of a Stream. A limit that the Stream does not
// have has its Has field false and its value 0.
type Stream struct {
	// ID is the object ID of the Stream. It is the part of the descriptor
	// key, and not a part of the value.
	ID        ObjectID
	Retention StreamRetention
	// MaxAgeMicros is the longest time that the Stream keeps an event after
	// it became visible, at least StreamMaxAgeMinMicros.
	HasMaxAge    bool
	MaxAgeMicros int64
	// MaxSizeBytes is the most bytes of events that the Stream keeps on one
	// shard, and MaxSizePerTenantBytes the most that it keeps for one
	// tenant, each at least StreamMaxSizeMinBytes.
	HasMaxSize            bool
	MaxSizeBytes          uint64
	HasMaxSizePerTenant   bool
	MaxSizePerTenantBytes uint64
	OnFull                StreamOnFull
	// Consumers are the Consumers of the Stream, in the order of their IDs.
	Consumers []AttachedConsumer
}

// NewStream returns the definition of a new Stream with the object ID id and
// the default settings: it keeps its events within its limits, has no limit,
// and rejects an EMIT when a limit has no room.
func NewStream(id ObjectID) *Stream {
	return &Stream{ID: id, Retention: RetentionLimits, OnFull: OnFullReject}
}

// Object returns the kind and the ID of the Stream.
func (s *Stream) Object() NameTarget { return NameTarget{Kind: KindStream, ID: s.ID} }

// Clone returns a copy of s that a change can edit while s stays as it is.
func (s *Stream) Clone() *Stream {
	c := *s
	c.Consumers = slices.Clone(s.Consumers)
	return &c
}

// validate checks that s is a definition that a build can read and write:
// it has an object ID, a known retention and a known on_full, and each limit
// that it has is at least its lowest value, and each that it does not have
// is 0, and its Consumers are valid.
func (s *Stream) validate() error {
	switch {
	case s.ID == 0:
		return fmt.Errorf("the stream has the object ID 0")
	case s.Retention != RetentionLimits && s.Retention != RetentionWorkQueue:
		return fmt.Errorf("the stream %d has a retention that this build does not know", s.ID)
	case s.OnFull != OnFullReject && s.OnFull != OnFullDropOldest:
		return fmt.Errorf("the stream %d has an on_full that this build does not know", s.ID)
	case s.HasMaxAge && s.MaxAgeMicros < StreamMaxAgeMinMicros:
		return fmt.Errorf("the stream %d has a max_age of %d microseconds, less than the lowest %d", s.ID, s.MaxAgeMicros, StreamMaxAgeMinMicros)
	case !s.HasMaxAge && s.MaxAgeMicros != 0:
		return fmt.Errorf("the stream %d has no max_age and a max_age of %d microseconds", s.ID, s.MaxAgeMicros)
	}
	for _, l := range []struct {
		name  string
		has   bool
		bytes uint64
	}{{"max_size", s.HasMaxSize, s.MaxSizeBytes}, {"max_size_per_tenant", s.HasMaxSizePerTenant, s.MaxSizePerTenantBytes}} {
		switch {
		case l.has && l.bytes < StreamMaxSizeMinBytes:
			return fmt.Errorf("the stream %d has a %s of %d bytes, less than the lowest %d", s.ID, l.name, l.bytes, StreamMaxSizeMinBytes)
		case !l.has && l.bytes != 0:
			return fmt.Errorf("the stream %d has no %s and a %s of %d bytes", s.ID, l.name, l.name, l.bytes)
		}
	}
	return s.validateAttached()
}

// streamMessage returns the message of the definition s, which is valid.
func streamMessage(s *Stream) *internalv1.StreamDescriptor {
	msg := &internalv1.StreamDescriptor{
		Retention:             internalv1.StreamRetention_STREAM_RETENTION_LIMITS,
		HasMaxAge:             s.HasMaxAge,
		MaxAgeMicros:          s.MaxAgeMicros,
		HasMaxSize:            s.HasMaxSize,
		MaxSizeBytes:          s.MaxSizeBytes,
		HasMaxSizePerTenant:   s.HasMaxSizePerTenant,
		MaxSizePerTenantBytes: s.MaxSizePerTenantBytes,
		OnFull:                internalv1.StreamOnFull_STREAM_ON_FULL_REJECT,
		Consumers:             attachedMessages(s.Consumers),
	}
	if s.Retention == RetentionWorkQueue {
		msg.Retention = internalv1.StreamRetention_STREAM_RETENTION_WORKQUEUE
	}
	if s.OnFull == OnFullDropOldest {
		msg.OnFull = internalv1.StreamOnFull_STREAM_ON_FULL_DROP_OLDEST
	}
	return msg
}

// stream returns the definition of the Stream id in msg. A retention or an
// on_full that this build does not know stays 0, which validate refuses.
func stream(id ObjectID, msg *internalv1.StreamDescriptor) *Stream {
	s := &Stream{
		ID:                    id,
		HasMaxAge:             msg.GetHasMaxAge(),
		MaxAgeMicros:          msg.GetMaxAgeMicros(),
		HasMaxSize:            msg.GetHasMaxSize(),
		MaxSizeBytes:          msg.GetMaxSizeBytes(),
		HasMaxSizePerTenant:   msg.GetHasMaxSizePerTenant(),
		MaxSizePerTenantBytes: msg.GetMaxSizePerTenantBytes(),
		Consumers:             attached(msg.GetConsumers()),
	}
	switch msg.GetRetention() {
	case internalv1.StreamRetention_STREAM_RETENTION_LIMITS:
		s.Retention = RetentionLimits
	case internalv1.StreamRetention_STREAM_RETENTION_WORKQUEUE:
		s.Retention = RetentionWorkQueue
	case internalv1.StreamRetention_STREAM_RETENTION_UNSPECIFIED:
	}
	switch msg.GetOnFull() {
	case internalv1.StreamOnFull_STREAM_ON_FULL_REJECT:
		s.OnFull = OnFullReject
	case internalv1.StreamOnFull_STREAM_ON_FULL_DROP_OLDEST:
		s.OnFull = OnFullDropOldest
	case internalv1.StreamOnFull_STREAM_ON_FULL_UNSPECIFIED:
	}
	return s
}
