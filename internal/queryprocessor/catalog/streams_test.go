package catalog

import (
	"math"
	"reflect"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/internalv1"
)

// someStreams are definitions of Streams that a build can read and write:
// the default one, one with every limit, and one at the lowest limits.
func someStreams() []*Stream {
	full := NewStream(7)
	full.Retention = RetentionWorkQueue
	full.HasMaxAge, full.MaxAgeMicros = true, 7*24*3600*1_000_000
	full.HasMaxSize, full.MaxSizeBytes = true, 10<<30
	full.HasMaxSizePerTenant, full.MaxSizePerTenantBytes = true, math.MaxUint64
	full.OnFull = OnFullDropOldest
	lowest := NewStream(math.MaxUint64)
	lowest.HasMaxAge, lowest.MaxAgeMicros = true, StreamMaxAgeMinMicros
	lowest.HasMaxSize, lowest.MaxSizeBytes = true, StreamMaxSizeMinBytes
	lowest.HasMaxSizePerTenant, lowest.MaxSizePerTenantBytes = true, StreamMaxSizeMinBytes
	return []*Stream{NewStream(5), full, lowest}
}

func TestAStreamDecodesToTheDefinitionThatWasEncoded(t *testing.T) {
	for _, s := range someStreams() {
		value, err := EncodeDescriptor(s)
		if err != nil {
			t.Fatalf("EncodeDescriptor(%+v): %v", s, err)
		}
		got, err := DecodeDescriptor(s.ID, value)
		if err != nil {
			t.Fatalf("DecodeDescriptor of %+v: %v", s, err)
		}
		if !reflect.DeepEqual(got, s) {
			t.Errorf("DecodeDescriptor(EncodeDescriptor(%+v)) = %+v", s, got)
		}
		if got.Object() != (NameTarget{Kind: KindStream, ID: s.ID}) {
			t.Errorf("Object() = %v, want the stream %d", got.Object(), s.ID)
		}
	}
}

// invalidStreams are changes that make a Stream a definition that no build
// can use.
var invalidStreams = []struct {
	name   string
	change func(*Stream)
}{
	{"no object ID", func(s *Stream) { s.ID = 0 }},
	{"no retention", func(s *Stream) { s.Retention = 0 }},
	{"an unknown retention", func(s *Stream) { s.Retention = 9 }},
	{"no on_full", func(s *Stream) { s.OnFull = 0 }},
	{"a max_age under one second", func(s *Stream) { s.HasMaxAge, s.MaxAgeMicros = true, StreamMaxAgeMinMicros-1 }},
	{"a max_age with no max_age", func(s *Stream) { s.MaxAgeMicros = StreamMaxAgeMinMicros }},
	{"a max_size under 1 MiB", func(s *Stream) { s.HasMaxSize, s.MaxSizeBytes = true, StreamMaxSizeMinBytes-1 }},
	{"a max_size with no max_size", func(s *Stream) { s.MaxSizeBytes = StreamMaxSizeMinBytes }},
	{"a max_size_per_tenant of 0", func(s *Stream) { s.HasMaxSizePerTenant = true }},
	{"a max_size_per_tenant with no max_size_per_tenant", func(s *Stream) { s.MaxSizePerTenantBytes = 1 << 30 }},
}

func TestTheCatalogRefusesAStreamThatABuildCannotUse(t *testing.T) {
	for _, c := range invalidStreams {
		s := NewStream(5)
		c.change(s)
		if value, err := EncodeDescriptor(s); err == nil {
			t.Errorf("%s: EncodeDescriptor = %x, want an error", c.name, value)
		}
		if s.ID == 0 {
			// The ID is in the key, not in the value.
			continue
		}
		msg := streamMessage(s)
		if s.Retention != RetentionLimits && s.Retention != RetentionWorkQueue {
			msg.Retention = internalv1.StreamRetention(s.Retention)
		}
		if s.OnFull == 0 {
			msg.OnFull = internalv1.StreamOnFull_STREAM_ON_FULL_UNSPECIFIED
		}
		value := mustMarshal(t, &internalv1.Descriptor{Kind: &internalv1.Descriptor_Stream{Stream: msg}})
		if got, err := DecodeDescriptor(5, value); err == nil {
			t.Errorf("%s: DecodeDescriptor = %+v, want an error", c.name, got)
		}
	}
}

func TestACloneOfAStreamChangesAlone(t *testing.T) {
	s := someStreams()[1]
	want := *s
	c := s.Clone()
	c.MaxSizeBytes = 1 << 40
	c.OnFull = OnFullReject
	if !reflect.DeepEqual(*s, want) {
		t.Errorf("a change of the clone changed the stream to %+v, want %+v", *s, want)
	}
	if c.ID != s.ID || c.Retention != s.Retention {
		t.Errorf("the clone is %+v, want a copy of %+v", c, s)
	}
}
