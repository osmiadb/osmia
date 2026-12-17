package catalog

import (
	"errors"
	"math"
	"reflect"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
)

// newConsumer returns the definition of the Consumer id of the Stream 5
// with the default settings.
func newConsumer(id ObjectID) *Consumer {
	return &Consumer{
		ID: id, Stream: 5, StreamSchema: "public", StreamName: "jobs", StartAt: StartLatest,
		MaxInflightPerTenant: 16, AckWaitMicros: 30_000_000, MaxDeliver: 20, MaxDefer: ConsumerMaxDeferDefault,
		RetryDelayMinMicros: 1_000_000, RetryDelayMaxMicros: 300_000_000,
		HasDeadLetterMaxAge: true, DeadLetterMaxAge: 14 * 24 * 3600 * 1_000_000,
		HasDeadLetterMaxSize: true, DeadLetterMaxSize: 1 << 30,
	}
}

// someConsumers are definitions of Consumers that a build can read and
// write: the default one, one at the lowest bounds, one at the highest, and
// one of a Stream without TENANT KEY at the highest max_inflight.
func someConsumers() []*Consumer {
	lowest := newConsumer(8)
	lowest.StartAt = StartEarliest
	lowest.MaxInflightPerTenant, lowest.AckWaitMicros, lowest.MaxDeliver = ConsumerMaxInflightMin, ConsumerAckWaitMinMicros, ConsumerMaxDeliverMin
	lowest.MaxDefer = ConsumerMaxDeferMin
	lowest.RetryDelayMinMicros, lowest.RetryDelayMaxMicros = ConsumerRetryDelayMinMicros, ConsumerRetryDelayMinMicros
	lowest.DeadLetterMaxAge, lowest.DeadLetterMaxSize = DeadLetterMaxAgeMinMicros, DeadLetterMaxSizeMinBytes
	lowest.HasDeadLetterMaxSizePerTenant, lowest.DeadLetterMaxSizePerTenant = true, DeadLetterMaxSizeMinBytes
	highest := newConsumer(math.MaxUint64)
	highest.StartAt, highest.StartAtMicros = StartTime, -1
	highest.MaxInflightPerTenant, highest.AckWaitMicros, highest.MaxDeliver = ConsumerMaxInflightPerTenantMax, ConsumerAckWaitMaxMicros, ConsumerMaxDeliverMax
	highest.MaxDefer = ConsumerMaxDeferMax
	highest.RetryDelayMinMicros, highest.RetryDelayMaxMicros = ConsumerRetryDelayMaxMicros, ConsumerRetryDelayMaxMicros
	highest.HasDeadLetterMaxAge, highest.DeadLetterMaxAge, highest.HasDeadLetterMaxSize, highest.DeadLetterMaxSize = false, 0, false, 0
	global := newConsumer(9)
	global.MaxInflightPerTenant, global.MaxInflight = 0, ConsumerMaxInflightMax
	globalLowest := newConsumer(10)
	globalLowest.MaxInflightPerTenant, globalLowest.MaxInflight = 0, ConsumerMaxInflightMin
	paused := newConsumer(11)
	paused.Paused, paused.PausedAtMicros = true, 1_796_115_600_000_000
	return []*Consumer{newConsumer(7), lowest, highest, global, globalLowest, paused}
}

// A new Consumer has the default max_defer, and no limit of its DLQ.
func TestANewConsumerHasTheDefaultMaxDefer(t *testing.T) {
	c := NewConsumer(5, "public", "jobs")
	want := Consumer{Stream: 5, StreamSchema: "public", StreamName: "jobs", MaxDefer: ConsumerMaxDeferDefault}
	if *c != want {
		t.Errorf("NewConsumer = %+v, want %+v", *c, want)
	}
}

func TestAConsumerDecodesToTheDefinitionThatWasEncoded(t *testing.T) {
	for _, c := range someConsumers() {
		value, err := EncodeDescriptor(c)
		if err != nil {
			t.Fatalf("EncodeDescriptor(%+v): %v", c, err)
		}
		got, err := DecodeDescriptor(c.ID, value)
		if err != nil {
			t.Fatalf("DecodeDescriptor of %+v: %v", c, err)
		}
		if !reflect.DeepEqual(got, c) {
			t.Errorf("DecodeDescriptor(EncodeDescriptor(%+v)) = %+v", c, got)
		}
		if got.Object() != (NameTarget{Kind: KindConsumer, ID: c.ID}) {
			t.Errorf("Object() = %v, want the consumer %d", got.Object(), c.ID)
		}
	}
}

// invalidConsumers are changes that make a Consumer a definition that no
// build can use.
var invalidConsumers = []struct {
	name   string
	change func(*Consumer)
}{
	{"no object ID", func(c *Consumer) { c.ID = 0 }},
	{"no stream", func(c *Consumer) { c.Stream = 0 }},
	{"no name of the stream", func(c *Consumer) { c.StreamName = "" }},
	{"no namespace of the stream", func(c *Consumer) { c.StreamSchema = "" }},
	{"no start", func(c *Consumer) { c.StartAt = 0 }},
	{"an unknown start", func(c *Consumer) { c.StartAt = 9 }},
	{"a time with no time to start", func(c *Consumer) { c.StartAtMicros = 1 }},
	{"neither max_inflight_per_tenant nor max_inflight", func(c *Consumer) { c.MaxInflightPerTenant = 0 }},
	{"both max_inflight_per_tenant and max_inflight", func(c *Consumer) { c.MaxInflight = 1 }},
	{"a max_inflight_per_tenant over 1000", func(c *Consumer) { c.MaxInflightPerTenant = ConsumerMaxInflightPerTenantMax + 1 }},
	{"a max_inflight over 10000", func(c *Consumer) { c.MaxInflightPerTenant, c.MaxInflight = 0, ConsumerMaxInflightMax+1 }},
	{"a max_defer of 0", func(c *Consumer) { c.MaxDefer = 0 }},
	{"a max_defer over 1000", func(c *Consumer) { c.MaxDefer = ConsumerMaxDeferMax + 1 }},
	{"an ack_wait under one second", func(c *Consumer) { c.AckWaitMicros = ConsumerAckWaitMinMicros - 1 }},
	{"an ack_wait over one hour", func(c *Consumer) { c.AckWaitMicros = ConsumerAckWaitMaxMicros + 1 }},
	{"a max_deliver of 0", func(c *Consumer) { c.MaxDeliver = 0 }},
	{"a max_deliver over 1000", func(c *Consumer) { c.MaxDeliver = ConsumerMaxDeliverMax + 1 }},
	{"a retry_delay_min under one millisecond", func(c *Consumer) { c.RetryDelayMinMicros = ConsumerRetryDelayMinMicros - 1 }},
	{"a retry_delay_max over one day", func(c *Consumer) { c.RetryDelayMaxMicros = ConsumerRetryDelayMaxMicros + 1 }},
	{"a retry_delay_min over retry_delay_max", func(c *Consumer) { c.RetryDelayMinMicros = c.RetryDelayMaxMicros + 1 }},
	{"a dead_letter_max_age under one second", func(c *Consumer) { c.DeadLetterMaxAge = DeadLetterMaxAgeMinMicros - 1 }},
	{"a dead_letter_max_age with no dead_letter_max_age", func(c *Consumer) { c.HasDeadLetterMaxAge = false }},
	{"a dead_letter_max_size under 1 MiB", func(c *Consumer) { c.DeadLetterMaxSize = DeadLetterMaxSizeMinBytes - 1 }},
	{"a dead_letter_max_size with no dead_letter_max_size", func(c *Consumer) { c.HasDeadLetterMaxSize = false }},
	{"a paused time with no pause", func(c *Consumer) { c.PausedAtMicros = 1 }},
	{"a dead_letter_max_size_per_tenant under 1 MiB", func(c *Consumer) {
		c.HasDeadLetterMaxSizePerTenant, c.DeadLetterMaxSizePerTenant = true, DeadLetterMaxSizeMinBytes-1
	}},
	{"a dead_letter_max_size_per_tenant with no dead_letter_max_size_per_tenant", func(c *Consumer) { c.DeadLetterMaxSizePerTenant = DeadLetterMaxSizeMinBytes }},
	{"a dead_letter_max_size_per_tenant of a Stream without TENANT KEY", func(c *Consumer) {
		c.MaxInflightPerTenant, c.MaxInflight = 0, 16
		c.HasDeadLetterMaxSizePerTenant, c.DeadLetterMaxSizePerTenant = true, DeadLetterMaxSizeMinBytes
	}},
}

func TestTheCatalogRefusesAConsumerThatABuildCannotUse(t *testing.T) {
	for _, c := range invalidConsumers {
		def := newConsumer(5)
		c.change(def)
		if value, err := EncodeDescriptor(def); err == nil {
			t.Errorf("%s: EncodeDescriptor = %x, want an error", c.name, value)
		}
		if def.ID == 0 {
			// The ID is in the key, not in the value.
			continue
		}
		msg := consumerMessage(def)
		if def.StartAt != 0 && (def.StartAt < StartEarliest || def.StartAt > StartTime) {
			msg.StartAtKind = internalv1.ConsumerStartAt(def.StartAt)
		}
		value := mustMarshal(t, &internalv1.Descriptor{Kind: &internalv1.Descriptor_Consumer{Consumer: msg}})
		if got, err := DecodeDescriptor(5, value); err == nil {
			t.Errorf("%s: DecodeDescriptor = %+v, want an error", c.name, got)
		}
	}
}

func TestACloneOfAConsumerChangesAlone(t *testing.T) {
	c := someConsumers()[1]
	want := *c
	clone := c.Clone()
	clone.MaxDeliver = 999
	if *c != want || clone.ID != c.ID {
		t.Errorf("the clone %+v changed the consumer to %+v, want %+v", clone, *c, want)
	}
}

// attachedTo returns the Stream id with n Consumers in the namespace 2.
func attachedTo(id ObjectID, n int) *Stream {
	s := NewStream(id)
	for i := range n {
		s.Consumers = append(s.Consumers, AttachedConsumer{ID: ObjectID(100 + i), Namespace: 2, Schema: "jobs", Name: "c"})
	}
	return s
}

func TestAStreamKeepsItsConsumers(t *testing.T) {
	s := attachedTo(9, 3)
	value, err := EncodeDescriptor(s)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeDescriptor(9, value)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, s) {
		t.Errorf("DecodeDescriptor(EncodeDescriptor(%+v)) = %+v", s, got)
	}
	clone := s.Clone()
	clone.Consumers[0].Name = "other"
	clone.Consumers = clone.Consumers[:1]
	if s.Consumers[0].Name != "c" || len(s.Consumers) != 3 {
		t.Errorf("a change of the clone changed the consumers to %+v", s.Consumers)
	}
	for _, c := range []struct {
		name   string
		change func(*Stream)
	}{
		{"a consumer with the object ID 0", func(s *Stream) { s.Consumers[0].ID = 0 }},
		{"two consumers out of the order of their IDs", func(s *Stream) { s.Consumers[0].ID, s.Consumers[1].ID = 101, 100 }},
		{"one consumer twice", func(s *Stream) { s.Consumers[1].ID = 100 }},
		{"a consumer with no namespace", func(s *Stream) { s.Consumers[1].Namespace = 0 }},
		{"a consumer with no name", func(s *Stream) { s.Consumers[1].Name = "" }},
		{"a consumer with no name of its namespace", func(s *Stream) { s.Consumers[1].Schema = "" }},
	} {
		s := attachedTo(9, 3)
		c.change(s)
		if value, err := EncodeDescriptor(s); err == nil {
			t.Errorf("%s: EncodeDescriptor = %x, want an error", c.name, value)
		}
		value := mustMarshal(t, &internalv1.Descriptor{Kind: &internalv1.Descriptor_Stream{Stream: streamMessage(s)}})
		if got, err := DecodeDescriptor(9, value); err == nil {
			t.Errorf("%s: DecodeDescriptor = %+v, want an error", c.name, got)
		}
	}
}

// The definition of a Stream grows with its Consumers, so the limit of the
// size of a definition bounds the number of the Consumers of a Stream.
func TestTheConsumersOfAStreamCountInTheSizeOfItsDefinition(t *testing.T) {
	for _, c := range []struct {
		n    int
		fits bool
	}{{1, true}, {20_000, true}, {80_000, false}} {
		s := attachedTo(9, c.n)
		value, err := EncodeDescriptor(s)
		if err != nil {
			t.Fatal(err)
		}
		err = CheckDefinition(s, "public.s", value)
		if c.fits != (err == nil) {
			t.Errorf("CheckDefinition of a stream with %d consumers in %d bytes = %v, want fits = %t", c.n, len(value), err, c.fits)
		}
		if e, ok := errors.AsType[*dberr.Error](err); err != nil && (!ok || e.Reason() != reasons.SizeLimitExceeded) {
			t.Errorf("CheckDefinition of a stream with %d consumers = %v, want SIZE_LIMIT_EXCEEDED", c.n, err)
		}
	}
}

// The paused time of a Consumer and of a Queue has a fixed size in the
// definition, so the definition of a PAUSE has the same size at any time:
// the commit writes it with the commit time in place of the time that the
// statement held.
func TestThePausedTimeHasAFixedSize(t *testing.T) {
	sizes := map[string]map[int]bool{"consumer": {}, "queue": {}}
	for _, at := range []int64{1, 1_796_115_600_000_000, math.MaxInt64, -1} {
		c := newConsumer(7)
		c.Paused, c.PausedAtMicros = true, at
		q := newQueue(7)
		q.Paused, q.PausedAtMicros = true, at
		for kind, d := range map[string]Descriptor{"consumer": c, "queue": q} {
			value, err := EncodeDescriptor(d)
			if err != nil {
				t.Fatalf("EncodeDescriptor of a %s paused at %d: %v", kind, at, err)
			}
			sizes[kind][len(value)] = true
		}
	}
	for kind, s := range sizes {
		if len(s) != 1 {
			t.Errorf("the definitions of a paused %s have the sizes %v, want one size", kind, s)
		}
	}
}
