package catalog

import (
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
)

// newConsumer returns the definition of the Consumer id of the Stream 5
// with the default settings.
func newConsumer(id ObjectID) *Consumer {
	return &Consumer{
		ID: id, Stream: 5, StreamSchema: "public", StreamName: "jobs", Filter: "#", StartAt: StartLatest,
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
	lowest.Filter, lowest.StartAt = "_osmia.*.#", StartEarliest
	lowest.MaxInflightPerTenant, lowest.AckWaitMicros, lowest.MaxDeliver = ConsumerMaxInflightMin, ConsumerAckWaitMinMicros, ConsumerMaxDeliverMin
	lowest.MaxDefer = ConsumerMaxDeferMin
	lowest.RetryDelayMinMicros, lowest.RetryDelayMaxMicros = ConsumerRetryDelayMinMicros, ConsumerRetryDelayMinMicros
	lowest.DeadLetterMaxAge, lowest.DeadLetterMaxSize = DeadLetterMaxAgeMinMicros, DeadLetterMaxSizeMinBytes
	highest := newConsumer(math.MaxUint64)
	highest.Filter, highest.StartAt, highest.StartAtMicros = strings.Repeat("x", FilterMaxBytes), StartTime, -1
	highest.MaxInflightPerTenant, highest.AckWaitMicros, highest.MaxDeliver = ConsumerMaxInflightPerTenantMax, ConsumerAckWaitMaxMicros, ConsumerMaxDeliverMax
	highest.MaxDefer = ConsumerMaxDeferMax
	highest.RetryDelayMinMicros, highest.RetryDelayMaxMicros = ConsumerRetryDelayMaxMicros, ConsumerRetryDelayMaxMicros
	highest.HasDeadLetterMaxAge, highest.DeadLetterMaxAge, highest.HasDeadLetterMaxSize, highest.DeadLetterMaxSize = false, 0, false, 0
	global := newConsumer(9)
	global.MaxInflightPerTenant, global.MaxInflight = 0, ConsumerMaxInflightMax
	globalLowest := newConsumer(10)
	globalLowest.MaxInflightPerTenant, globalLowest.MaxInflight = 0, ConsumerMaxInflightMin
	return []*Consumer{newConsumer(7), lowest, highest, global, globalLowest}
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
	{"an invalid filter", func(c *Consumer) { c.Filter = "a..b" }},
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
	if *c != want || clone.ID != c.ID || clone.Filter != c.Filter {
		t.Errorf("the clone %+v changed the consumer to %+v, want %+v", clone, *c, want)
	}
}

// attachedTo returns the Stream id with n Consumers in the namespace 2.
func attachedTo(id ObjectID, n int) *Stream {
	s := NewStream(id)
	for i := range n {
		s.Consumers = append(s.Consumers, AttachedConsumer{ID: ObjectID(100 + i), Namespace: 2, Schema: "jobs", Name: "c", Filter: "a.*.#"})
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
		{"a consumer with an invalid filter", func(s *Stream) { s.Consumers[2].Filter = "" }},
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
	}{{1, true}, {20_000, true}, {60_000, false}} {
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

func TestCheckFilter(t *testing.T) {
	for _, f := range []string{"#", "*", "a", "a.b", "_osmia.#", "a.*.#.b-c_d.9", "#.#", "*.*", strings.Repeat("a.", 15) + "a", strings.Repeat("a", FilterMaxBytes)} {
		if err := CheckFilter(f); err != nil {
			t.Errorf("CheckFilter(%q) = %v, want nil", f, err)
		}
	}
	for _, f := range []string{"", ".", "a.", ".a", "a..b", "A", "a.B", "a b", "a*", "*a", "a.##", "#*", "é", "a/b", strings.Repeat("a.", 16) + "a", strings.Repeat("a", FilterMaxBytes+1)} {
		err := CheckFilter(f)
		if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.InvalidValue {
			t.Errorf("CheckFilter(%q) = %v, want INVALID_VALUE", f, err)
		}
	}
}

// matches is the reference of MatchTopic: a direct recursion over the
// segments.
func matches(f, t []string) bool {
	switch {
	case len(f) == 0:
		return len(t) == 0
	case f[0] == "#":
		return matches(f[1:], t) || len(t) > 0 && matches(f, t[1:])
	case len(t) == 0:
		return false
	case f[0] == "*" || f[0] == t[0]:
		return matches(f[1:], t[1:])
	}
	return false
}

// words returns every list of 1 to max segments, each one of alphabet,
// joined by '.'.
func words(alphabet []string, maxSegments int) []string {
	var out []string
	level := []string{""}
	for range maxSegments {
		var next []string
		for _, prefix := range level {
			for _, w := range alphabet {
				if prefix == "" {
					next = append(next, w)
				} else {
					next = append(next, prefix+"."+w)
				}
			}
		}
		out = append(out, next...)
		level = next
	}
	return out
}

// MatchTopic agrees with the reference on every filter of up to 4 segments
// of a, b, *, and #, and every TYPE of up to 5 segments of a and b.
func TestMatchTopicAgreesWithTheReference(t *testing.T) {
	topics := words([]string{"a", "b"}, 5)
	for _, f := range words([]string{"a", "b", "*", "#"}, 4) {
		for _, typ := range topics {
			want := matches(strings.Split(f, "."), strings.Split(typ, "."))
			if got := MatchTopic(f, typ); got != want {
				t.Errorf("MatchTopic(%q, %q) = %t, want %t", f, typ, got, want)
			}
		}
	}
	for _, c := range []struct {
		filter, typ string
		want        bool
	}{
		{"email.#", "email", true},
		{"email.#", "email.send.welcome", true},
		{"email.*", "email", false},
		{"email.*", "email.send", true},
		{"email.*", "email.send.welcome", false},
		{"#", "x", true},
		{"a.#.b", "a.b", true},
		{"a.#.b", "a.x.y.b", true},
		{"a.#.b", "a.x.y.c", false},
		{"_osmia.#", "_osmia.dead_letter", true},
	} {
		if got := MatchTopic(c.filter, c.typ); got != c.want {
			t.Errorf("MatchTopic(%q, %q) = %t, want %t", c.filter, c.typ, got, c.want)
		}
	}
}

// FiltersOverlap agrees with a search of every TYPE on every pair of
// filters of up to 3 segments of a, b, *, and #. A TYPE that both match, if
// one exists, has at most 6 segments of a, b, and c: a segment that only
// wildcards match can be c.
func TestFiltersOverlapAgreesWithASearchOfTheTypes(t *testing.T) {
	filters := words([]string{"a", "b", "*", "#"}, 3)
	topics := words([]string{"a", "b", "c"}, 6)
	matched := make([][]bool, len(filters))
	for i, f := range filters {
		matched[i] = make([]bool, len(topics))
		for j, typ := range topics {
			matched[i][j] = MatchTopic(f, typ)
		}
	}
	for i, a := range filters {
		for k, b := range filters {
			want := false
			for j := range topics {
				if matched[i][j] && matched[k][j] {
					want = true
					break
				}
			}
			if got := FiltersOverlap(a, b); got != want {
				t.Errorf("FiltersOverlap(%q, %q) = %t, want %t", a, b, got, want)
			}
		}
	}
}

// Two filters overlap only on a TYPE that an event can have: at most
// FilterMaxSegments segments and FilterMaxBytes bytes.
func TestFiltersOverlapOnlyOnATypeThatCanExist(t *testing.T) {
	seq := func(prefix string, n int) string {
		parts := make([]string, n)
		for i := range parts {
			parts[i] = prefix + string(rune('a'+i))
		}
		return strings.Join(parts, ".")
	}
	for _, c := range []struct {
		name string
		a, b string
		want bool
	}{
		{"16 segments", seq("x", 8) + ".#", "#." + seq("y", 8), true},
		{"17 segments", seq("x", 9) + ".#", "#." + seq("y", 8), false},
		{"16 segments of 255 bytes", strings.Repeat("x", 120) + ".#", "#." + strings.Repeat("y", 134), true},
		{"256 bytes", strings.Repeat("x", 120) + ".#", "#." + strings.Repeat("y", 135), false},
		{"a wildcard on a long word", "*.#", "#." + strings.Repeat("y", 253), true},
		{"16 wildcards", strings.Repeat("*.", 15) + "*", "#", true},
		{"two hashes", "#", "#", true},
		{"no common word", "a.b", "a.c", false},
	} {
		if got := FiltersOverlap(c.a, c.b); got != c.want {
			t.Errorf("%s: FiltersOverlap(%q, %q) = %t, want %t", c.name, c.a, c.b, got, c.want)
		}
		if got := FiltersOverlap(c.b, c.a); got != c.want {
			t.Errorf("%s: FiltersOverlap(%q, %q) = %t, want %t", c.name, c.b, c.a, got, c.want)
		}
	}
}
