package catalog

import (
	"errors"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// newConsumer returns the definition of the Consumer id of the Stream 5
// with the default settings.
func newConsumer(id ObjectID) *Consumer {
	return &Consumer{
		ID: id, Stream: 5, StreamSchema: "public", StreamName: "jobs", Start: StartLatest{},
		DeliveryPolicy: DeliveryPolicy{
			AckWait: 30_000_000, MaxDeliver: 20, MaxDefer: ConsumerMaxDeferDefault,
			RetryDelayMin: 1_000_000, RetryDelayMax: 300_000_000,
			DeadLetterMaxAge: opt.Some[ids.DurationMicros](14 * 24 * 3600 * 1_000_000), DeadLetterMaxSize: opt.Some[uint64](1 << 30),
			CompletedMaxAge: opt.Some(ConsumerCompletedMaxAgeDefaultMicros), CompletedMaxSize: opt.Some(CompletedMaxSizeDefaultBytes),
		},
		TenantDeliveryLimits: TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](16)},
	}
}

// someConsumers are definitions of Consumers that a build can read and
// write: the default one, one at the lowest bounds, one at the highest, and
// one of a Stream without TENANT KEY at the highest max_delivering.
func someConsumers() []*Consumer {
	lowest := newConsumer(8)
	lowest.Start = StartEarliest{}
	lowest.MaxInflightPerTenant, lowest.AckWait, lowest.MaxDeliver = opt.Some[uint64](ConsumerMaxInflightMin), ConsumerAckWaitMinMicros, ConsumerMaxDeliverMin
	lowest.MaxDefer = ConsumerMaxDeferMin
	lowest.RetryDelayMin, lowest.RetryDelayMax = ConsumerRetryDelayMinMicros, ConsumerRetryDelayMinMicros
	lowest.DeadLetterMaxAge, lowest.DeadLetterMaxSize = opt.Some[ids.DurationMicros](DeadLetterMaxAgeMinMicros), opt.Some[uint64](DeadLetterMaxSizeMinBytes)
	lowest.DeadLetterMaxSizePerTenant = opt.Some[uint64](DeadLetterMaxSizeMinBytes)
	lowest.CompletedMaxAge, lowest.CompletedMaxSize = opt.Some[ids.DurationMicros](0), opt.Some(CompletedMaxSizeMinBytes)
	highest := newConsumer(math.MaxUint64)
	highest.Start = StartTime{At: -1, Decision: StartDecisionTakesLater}
	highest.MaxInflightPerTenant, highest.AckWait, highest.MaxDeliver = opt.Some[uint64](ConsumerMaxInflightPerTenantMax), ConsumerAckWaitMaxMicros, ConsumerMaxDeliverMax
	highest.MaxDefer = ConsumerMaxDeferMax
	highest.RetryDelayMin, highest.RetryDelayMax = ConsumerRetryDelayMaxMicros, ConsumerRetryDelayMaxMicros
	highest.DeadLetterMaxAge, highest.DeadLetterMaxSize = opt.None[ids.DurationMicros](), opt.None[uint64]()
	global := newConsumer(9)
	global.MaxInflightPerTenant, global.MaxInflight = opt.None[uint64](), opt.Some[uint64](ConsumerMaxInflightMax)
	globalLowest := newConsumer(10)
	globalLowest.MaxInflightPerTenant, globalLowest.MaxInflight = opt.None[uint64](), opt.Some[uint64](ConsumerMaxInflightMin)
	paused := newConsumer(11)
	paused.PausedAt = opt.Some[ids.EpochMicros](1_796_115_600_000_000)
	return []*Consumer{newConsumer(7), lowest, highest, global, globalLowest, paused}
}

// A new Consumer has the default max_defer, completed_max_age, and
// completed_max_bytes, and no limit of its DLQ.
func TestANewConsumerHasTheDefaultMaxDefer(t *testing.T) {
	c := NewConsumer(5, "public", "jobs")
	want := Consumer{Stream: 5, StreamSchema: "public", StreamName: "jobs", DeliveryPolicy: DeliveryPolicy{
		MaxDefer:         ConsumerMaxDeferDefault,
		CompletedMaxAge:  opt.Some(ConsumerCompletedMaxAgeDefaultMicros),
		CompletedMaxSize: opt.Some(CompletedMaxSizeDefaultBytes),
	}}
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
	{"no start", func(c *Consumer) { c.Start = nil }},
	{"neither max_delivering_per_tenant nor max_delivering", func(c *Consumer) { c.MaxInflightPerTenant = opt.None[uint64]() }},
	{"both max_delivering_per_tenant and max_delivering", func(c *Consumer) { c.MaxInflight = opt.Some[uint64](1) }},
	{"a max_delivering_per_tenant over 1000", func(c *Consumer) { c.MaxInflightPerTenant = opt.Some[uint64](ConsumerMaxInflightPerTenantMax + 1) }},
	{"a max_delivering over 10000", func(c *Consumer) {
		c.MaxInflightPerTenant, c.MaxInflight = opt.None[uint64](), opt.Some[uint64](ConsumerMaxInflightMax+1)
	}},
	{"a max_defer of 0", func(c *Consumer) { c.MaxDefer = 0 }},
	{"a max_defer over 1000", func(c *Consumer) { c.MaxDefer = ConsumerMaxDeferMax + 1 }},
	{"an ack_wait under one second", func(c *Consumer) { c.AckWait = ConsumerAckWaitMinMicros - 1 }},
	{"an ack_wait over one hour", func(c *Consumer) { c.AckWait = ConsumerAckWaitMaxMicros + 1 }},
	{"a max_deliver of 0", func(c *Consumer) { c.MaxDeliver = 0 }},
	{"a max_deliver over 1000", func(c *Consumer) { c.MaxDeliver = ConsumerMaxDeliverMax + 1 }},
	{"a retry_delay_min under one millisecond", func(c *Consumer) { c.RetryDelayMin = ConsumerRetryDelayMinMicros - 1 }},
	{"a retry_delay_max over one day", func(c *Consumer) { c.RetryDelayMax = ConsumerRetryDelayMaxMicros + 1 }},
	{"a retry_delay_min over retry_delay_max", func(c *Consumer) { c.RetryDelayMin = c.RetryDelayMax + 1 }},
	{"a dead_letter_max_age under one second", func(c *Consumer) { c.DeadLetterMaxAge = opt.Some[ids.DurationMicros](DeadLetterMaxAgeMinMicros - 1) }},
	{"a dead_letter_max_bytes under 1 MiB", func(c *Consumer) { c.DeadLetterMaxSize = opt.Some[uint64](DeadLetterMaxSizeMinBytes - 1) }},
	{"a dead_letter_max_bytes_per_tenant under 1 MiB", func(c *Consumer) {
		c.DeadLetterMaxSizePerTenant = opt.Some[uint64](DeadLetterMaxSizeMinBytes - 1)
	}},
	{"a dead_letter_max_bytes_per_tenant of a Stream without TENANT KEY", func(c *Consumer) {
		c.MaxInflightPerTenant, c.MaxInflight = opt.None[uint64](), opt.Some[uint64](16)
		c.DeadLetterMaxSizePerTenant = opt.Some[uint64](DeadLetterMaxSizeMinBytes)
	}},
	{"a completed_max_age below zero", func(c *Consumer) {
		c.CompletedMaxAge = opt.Some[ids.DurationMicros](-1)
	}},
	{"a completed_max_bytes under 1 MiB", func(c *Consumer) {
		c.CompletedMaxSize = opt.Some(CompletedMaxSizeMinBytes - 1)
	}},
}

func TestTheCatalogRefusesAConsumerThatABuildCannotUse(t *testing.T) {
	for _, c := range invalidConsumers {
		def := newConsumer(5)
		c.change(def)
		if value, err := EncodeDescriptor(def); err == nil {
			t.Errorf("%s: EncodeDescriptor = %x, want an error", c.name, value)
		}
		if def.ID == 0 || def.Start == nil {
			// The ID is in the key, not in the value; a missing start is
			// tested on the wire message below.
			continue
		}
		msg := consumerMessage(def)
		value := mustMarshal(t, &internalv1.Descriptor{Kind: &internalv1.Descriptor_Consumer{Consumer: msg}})
		if got, err := DecodeDescriptor(5, value); err == nil {
			t.Errorf("%s: DecodeDescriptor = %+v, want an error", c.name, got)
		}
	}
	for _, w := range []struct {
		name   string
		change func(*internalv1.ConsumerDescriptor)
	}{
		{"no start", func(m *internalv1.ConsumerDescriptor) {
			m.StartAtKind = internalv1.ConsumerStartAt_CONSUMER_START_AT_UNSPECIFIED
		}},
		{"an unknown start", func(m *internalv1.ConsumerDescriptor) { m.StartAtKind = 9 }},
		{"a time with earliest start", func(m *internalv1.ConsumerDescriptor) {
			m.StartAtKind, m.StartAtMicros = internalv1.ConsumerStartAt_CONSUMER_START_AT_EARLIEST, 1
		}},
		{"a start_at_decision with earliest start", func(m *internalv1.ConsumerDescriptor) {
			m.StartAtKind, m.StartAtDecision = internalv1.ConsumerStartAt_CONSUMER_START_AT_EARLIEST, internalv1.ConsumerStartAtDecision_CONSUMER_START_AT_DECISION_TAKES_LATER
		}},
		{"a start_at_decision with latest start", func(m *internalv1.ConsumerDescriptor) {
			m.StartAtKind, m.StartAtDecision = internalv1.ConsumerStartAt_CONSUMER_START_AT_LATEST, internalv1.ConsumerStartAtDecision_CONSUMER_START_AT_DECISION_COMPARES
		}},
		{"an unspecified start_at_decision with time start", func(m *internalv1.ConsumerDescriptor) {
			m.StartAtKind, m.StartAtMicros = internalv1.ConsumerStartAt_CONSUMER_START_AT_TIME, 1
			m.StartAtDecision = internalv1.ConsumerStartAtDecision_CONSUMER_START_AT_DECISION_UNSPECIFIED
		}},
		{"an unknown start_at_decision with time start", func(m *internalv1.ConsumerDescriptor) {
			m.StartAtKind, m.StartAtMicros = internalv1.ConsumerStartAt_CONSUMER_START_AT_TIME, 1
			m.StartAtDecision = 9
		}},
		{"a time with no time to start", func(m *internalv1.ConsumerDescriptor) { m.StartAtMicros = 1 }},
		{"a paused time with no pause", func(m *internalv1.ConsumerDescriptor) { m.PausedAtMicros = 1 }},
	} {
		msg := consumerMessage(newConsumer(5))
		w.change(msg)
		value := mustMarshal(t, &internalv1.Descriptor{Kind: &internalv1.Descriptor_Consumer{Consumer: msg}})
		if got, err := DecodeDescriptor(5, value); err == nil {
			t.Errorf("%s: DecodeDescriptor = %+v, want an error", w.name, got)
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
	jobs, err := types.ParseName("schema", "jobs")
	if err != nil {
		panic(err)
	}
	cname, err := types.ParseName("consumer", "c")
	if err != nil {
		panic(err)
	}
	s := NewStream(id)
	for i := range n {
		s.Consumers = append(s.Consumers, AttachedConsumer{ID: ObjectID(100 + i), Namespace: 2, Schema: "jobs", Name: "c", SchemaIdent: dberr.IdentOf(jobs), NameIdent: dberr.IdentOf(cname)})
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
		sm, err := streamMessage(s)
		if err != nil {
			t.Fatal(err)
		}
		value := mustMarshal(t, &internalv1.Descriptor{Kind: &internalv1.Descriptor_Stream{Stream: sm}})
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
		pub, _ := types.ParseName("schema", "public")
		sname, _ := types.ParseName("stream", "s")
		err = CheckDefinition(s, dberr.Qualified(dberr.IdentOf(pub), dberr.IdentOf(sname)), value)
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
	for _, at := range []ids.EpochMicros{1, 1_796_115_600_000_000, math.MaxInt64, -1} {
		c := newConsumer(7)
		c.PausedAt = opt.Some(at)
		q := newQueue(7)
		q.PausedAt = opt.Some(at)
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

// A message of the settings of the deliveries that holds the value of a
// setting that it marks as missing is broken data: the catalog refuses it
// for a Consumer, a Queue, and a Schedule.
func TestTheCatalogRefusesADeliveryValueThatTheMessageMarksAsMissing(t *testing.T) {
	type marks struct {
		hasAge, hasSize, hasPerTenant *bool
		age                           *int64
		size, perTenant               *uint64
	}
	for _, c := range []struct {
		name   string
		change func(m marks)
	}{
		{"dead_letter_max_age", func(m marks) { *m.hasAge, *m.age = false, DeadLetterMaxAgeMinMicros }},
		{"dead_letter_max_bytes", func(m marks) { *m.hasSize, *m.size = false, DeadLetterMaxSizeMinBytes }},
		{"dead_letter_max_bytes_per_tenant", func(m marks) {
			if m.hasPerTenant != nil {
				*m.hasPerTenant, *m.perTenant = false, DeadLetterMaxSizeMinBytes
			}
		}},
	} {
		cm := consumerMessage(newConsumer(5))
		c.change(marks{&cm.HasDeadLetterMaxAge, &cm.HasDeadLetterMaxSize, &cm.HasDeadLetterMaxSizePerTenant, &cm.DeadLetterMaxAgeMicros, &cm.DeadLetterMaxSizeBytes, &cm.DeadLetterMaxSizePerTenantBytes})
		qm, err := queueMessage(newQueue(5))
		if err != nil {
			t.Fatal(err)
		}
		c.change(marks{&qm.HasDeadLetterMaxAge, &qm.HasDeadLetterMaxSize, &qm.HasDeadLetterMaxSizePerTenant, &qm.DeadLetterMaxAgeMicros, &qm.DeadLetterMaxSizeBytes, &qm.DeadLetterMaxSizePerTenantBytes})
		sm := scheduleMessage(newSchedule(5))
		c.change(marks{hasAge: &sm.HasDeadLetterMaxAge, hasSize: &sm.HasDeadLetterMaxSize, age: &sm.DeadLetterMaxAgeMicros, size: &sm.DeadLetterMaxSizeBytes})
		msgs := map[string]*internalv1.Descriptor{
			"consumer": {Kind: &internalv1.Descriptor_Consumer{Consumer: cm}},
			"queue":    {Kind: &internalv1.Descriptor_Queue{Queue: qm}},
		}
		if c.name != "dead_letter_max_bytes_per_tenant" {
			msgs["schedule"] = &internalv1.Descriptor{Kind: &internalv1.Descriptor_Schedule{Schedule: sm}}
		}
		for kind, msg := range msgs {
			if got, err := DecodeDescriptor(5, mustMarshal(t, msg)); err == nil {
				t.Errorf("the %s with a %s that the message marks as missing: DecodeDescriptor = %+v, want an error", kind, c.name, got)
			}
		}
	}
}

// Absent optional completed_max_age_micros and completed_max_size_bytes fields
// in encoded descriptors default to 24h (Consumer/Queue), 7d (Schedule), and
// 64 MiB, while an explicit 0 is preserved.
func TestCompletedSettingsDefaultWhenAbsentAndPreserveZero(t *testing.T) {
	cm := consumerMessage(newConsumer(5))
	cm.CompletedMaxAgeMicros, cm.CompletedMaxSizeBytes = nil, nil
	gotC, err := DecodeDescriptor(5, mustMarshal(t, &internalv1.Descriptor{Kind: &internalv1.Descriptor_Consumer{Consumer: cm}}))
	if err != nil {
		t.Fatal(err)
	}
	c := gotC.(*Consumer)
	if c.CompletedMaxAge != opt.Some(ConsumerCompletedMaxAgeDefaultMicros) || c.CompletedMaxSize != opt.Some(CompletedMaxSizeDefaultBytes) {
		t.Errorf("legacy consumer completed settings = (%v, %v), want (%v, %v)", c.CompletedMaxAge, c.CompletedMaxSize, ConsumerCompletedMaxAgeDefaultMicros, CompletedMaxSizeDefaultBytes)
	}
	qm, err := queueMessage(newQueue(6))
	if err != nil {
		t.Fatal(err)
	}
	qm.CompletedMaxAgeMicros, qm.CompletedMaxSizeBytes = nil, nil
	gotQ, err := DecodeDescriptor(6, mustMarshal(t, &internalv1.Descriptor{Kind: &internalv1.Descriptor_Queue{Queue: qm}}))
	if err != nil {
		t.Fatal(err)
	}
	q := gotQ.(*Queue)
	if q.CompletedMaxAge != opt.Some(ConsumerCompletedMaxAgeDefaultMicros) || q.CompletedMaxSize != opt.Some(CompletedMaxSizeDefaultBytes) {
		t.Errorf("legacy queue completed settings = (%v, %v), want (%v, %v)", q.CompletedMaxAge, q.CompletedMaxSize, ConsumerCompletedMaxAgeDefaultMicros, CompletedMaxSizeDefaultBytes)
	}
	sm := scheduleMessage(newSchedule(7))
	sm.CompletedMaxAgeMicros, sm.CompletedMaxSizeBytes = nil, nil
	gotS, err := DecodeDescriptor(7, mustMarshal(t, &internalv1.Descriptor{Kind: &internalv1.Descriptor_Schedule{Schedule: sm}}))
	if err != nil {
		t.Fatal(err)
	}
	s := gotS.(*Schedule)
	if s.CompletedMaxAge != opt.Some(ScheduleCompletedMaxAgeDefaultMicros) || s.CompletedMaxSize != opt.Some(CompletedMaxSizeDefaultBytes) {
		t.Errorf("legacy schedule completed settings = (%v, %v), want (%v, %v)", s.CompletedMaxAge, s.CompletedMaxSize, ScheduleCompletedMaxAgeDefaultMicros, CompletedMaxSizeDefaultBytes)
	}
	// Explicit 0 must round-trip without falling back to the default.
	zero := int64(0)
	sm.CompletedMaxAgeMicros = &zero
	gotS0, err := DecodeDescriptor(7, mustMarshal(t, &internalv1.Descriptor{Kind: &internalv1.Descriptor_Schedule{Schedule: sm}}))
	if err != nil {
		t.Fatal(err)
	}
	if s0 := gotS0.(*Schedule); s0.CompletedMaxAge != opt.Some[ids.DurationMicros](0) || s0.EffectiveCompletedMaxAge() != 0 {
		t.Errorf("schedule explicit zero completed_max_age = (%v, %v), want 0", s0.CompletedMaxAge, s0.EffectiveCompletedMaxAge())
	}
}

func TestConsumerStartTimeStampsAtCommitWithFixedSize(t *testing.T) {
	c := newConsumer(7)
	c.Start = StartTime{At: 1_000_000}
	if !c.StampsAtCommit() {
		t.Fatal("StartTime with StartDecisionPending should StampsAtCommit")
	}
	if _, _, err := c.CommittedStartTime(); err == nil {
		t.Fatal("CommittedStartTime should fail before commit")
	}
	pendingEnc, err := EncodeDescriptor(c)
	if err != nil {
		t.Fatal(err)
	}
	pendingDec, err := DecodeDescriptor(7, pendingEnc)
	if err != nil {
		t.Fatalf("DecodeDescriptor(pending): %v", err)
	}
	if !pendingDec.(*Consumer).StampsAtCommit() {
		t.Fatal("decoded pending consumer should preserve StampsAtCommit")
	}
	if _, _, err := pendingDec.(*Consumer).CommittedStartTime(); err == nil {
		t.Fatal("decoded pending consumer CommittedStartTime should fail")
	}
	pastEnc, err := EncodeDescriptor(c.AtCommit(time.UnixMicro(1_000_000)))
	if err != nil {
		t.Fatal(err)
	}
	futureEnc, err := EncodeDescriptor(c.AtCommit(time.UnixMicro(999_999)))
	if err != nil {
		t.Fatal(err)
	}
	if len(pendingEnc) != len(pastEnc) || len(pendingEnc) != len(futureEnc) {
		t.Fatalf("encoded sizes differ: pending=%d past=%d future=%d", len(pendingEnc), len(pastEnc), len(futureEnc))
	}
	past, err := DecodeDescriptor(7, pastEnc)
	if err != nil {
		t.Fatal(err)
	}
	at, tl, err := past.(*Consumer).CommittedStartTime()
	if err != nil || at != 1_000_000 || !tl {
		t.Fatalf("past CommittedStartTime = (%d, %v, %v), want (1000000, true, nil)", at, tl, err)
	}
	future, err := DecodeDescriptor(7, futureEnc)
	if err != nil {
		t.Fatal(err)
	}
	at, tl, err = future.(*Consumer).CommittedStartTime()
	if err != nil || at != 1_000_000 || tl {
		t.Fatalf("future CommittedStartTime = (%d, %v, %v), want (1000000, false, nil)", at, tl, err)
	}
}
