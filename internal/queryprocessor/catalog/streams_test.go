package catalog

import (
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// someStreams are definitions of Streams that a build can read and write:
// the default one, one with every limit, and one at the lowest limits.
func someStreams() []*Stream {
	full := NewStream(7)
	full.MaxAge = opt.Some[ids.DurationMicros](7 * 24 * 3600 * 1_000_000)
	full.MaxSize = opt.Some[uint64](10 << 30)
	full.MaxSizePerTenant = opt.Some[uint64](math.MaxUint64)
	full.OnFull = OnFullDropOldest
	lowest := NewStream(math.MaxUint64)
	lowest.MaxAge = opt.Some[ids.DurationMicros](StreamMaxAgeMinMicros)
	lowest.MaxSize = opt.Some[uint64](StreamMaxSizeMinBytes)
	lowest.MaxSizePerTenant = opt.Some[uint64](StreamMaxSizeMinBytes)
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
	{"no on_full", func(s *Stream) { s.OnFull = 0 }},
	{"a max_age under one second", func(s *Stream) { s.MaxAge = opt.Some[ids.DurationMicros](StreamMaxAgeMinMicros - 1) }},
	{"a max_bytes under 1 MiB", func(s *Stream) { s.MaxSize = opt.Some[uint64](StreamMaxSizeMinBytes - 1) }},
	{"a max_bytes_per_tenant of 0", func(s *Stream) { s.MaxSizePerTenant = opt.Some[uint64](0) }},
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
		msg, err := streamMessage(s)
		if err != nil {
			t.Fatal(err)
		}
		if s.OnFull == 0 {
			msg.OnFull = internalv1.StreamOnFull_STREAM_ON_FULL_UNSPECIFIED
		}
		value := mustMarshal(t, &internalv1.Descriptor{Kind: &internalv1.Descriptor_Stream{Stream: msg}})
		if got, err := DecodeDescriptor(5, value); err == nil {
			t.Errorf("%s: DecodeDescriptor = %+v, want an error", c.name, got)
		}
	}
	for _, w := range []struct {
		name   string
		change func(*internalv1.StreamDescriptor)
	}{
		{"a max_age with no max_age", func(m *internalv1.StreamDescriptor) { m.MaxAgeMicros = StreamMaxAgeMinMicros }},
		{"a max_bytes with no max_bytes", func(m *internalv1.StreamDescriptor) { m.MaxSizeBytes = StreamMaxSizeMinBytes }},
		{"a max_bytes_per_tenant with no max_bytes_per_tenant", func(m *internalv1.StreamDescriptor) { m.MaxSizePerTenantBytes = 1 << 30 }},
	} {
		msg, err := streamMessage(NewStream(5))
		if err != nil {
			t.Fatal(err)
		}
		w.change(msg)
		value := mustMarshal(t, &internalv1.Descriptor{Kind: &internalv1.Descriptor_Stream{Stream: msg}})
		if got, err := DecodeDescriptor(5, value); err == nil {
			t.Errorf("%s: DecodeDescriptor = %+v, want an error", w.name, got)
		}
	}
}

func TestACloneOfAStreamChangesAlone(t *testing.T) {
	s := someStreams()[1]
	want := *s
	c := s.Clone()
	c.MaxSize = opt.Some[uint64](1 << 40)
	c.OnFull = OnFullReject
	if !reflect.DeepEqual(*s, want) {
		t.Errorf("a change of the clone changed the stream to %+v, want %+v", *s, want)
	}
	if c.ID != s.ID || c.OnFull == s.OnFull {
		t.Errorf("the clone is %+v, want a copy of %+v", c, s)
	}
}

// A typed Stream keeps the definition of its events through the encoding.
func TestATypedStreamDecodesToTheDefinitionThatWasEncoded(t *testing.T) {
	s := NewStream(11)
	s.Schema = typedEvents()
	s.MaxSizePerTenant = opt.Some[uint64](StreamMaxSizeMinBytes)
	value, err := EncodeDescriptor(s)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeDescriptor(11, value)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, s) {
		t.Errorf("DecodeDescriptor(EncodeDescriptor(%+v)) = %+v", s, got)
	}
	c := s.Clone()
	c.Schema.Columns[0].Name = "renamed"
	if s.Schema.Columns[0].Name != "workspace_id" {
		t.Error("a change of the columns of the clone changed the stream")
	}
}

// invalidEvents are changes that make the definition of events one that no
// build can use, for a Stream and for a Queue alike.
var invalidEvents = []struct {
	name   string
	change func(*EventSchema)
}{
	{"a column ID over the highest", func(e *EventSchema) { e.Columns[1].ID = 6 }},
	{"a column ID 0", func(e *EventSchema) { e.Columns[1].ID = 0 }},
	{"two columns with one ID", func(e *EventSchema) { e.Columns[2].ID = 3 }},
	{"two columns with one name", func(e *EventSchema) { e.Columns[2].Name = "invoice_id" }},
	{"a column with no name", func(e *EventSchema) { e.Columns[2].Name = "" }},
	{"a column name that begins with _", func(e *EventSchema) { e.Columns[2].Name = "_amount" }},
	{"an AUTO_INCREMENT column", func(e *EventSchema) { e.Columns[1].AutoIncrement = true }},
	{"a DEFAULT and a generated expression", func(e *EventSchema) { e.Columns[2].Generated = &Expression{SQL: "1"} }},
	{"an origin value of a column of CREATE", func(e *EventSchema) { e.Columns[3].HasOriginDefault = false }},
	{"a tenant type with no tenant column", func(e *EventSchema) { e.TenantColumn = 0 }},
	{"a tenant column that is no column", func(e *EventSchema) { e.TenantColumn = 2 }},
	{"a tenant column of no tenant type", func(e *EventSchema) { e.TenantColumn = 3 }},
	{"a tenant column of another tenant type", func(e *EventSchema) { e.TenantType = 41 }},
	{"a tenant column that allows NULL", func(e *EventSchema) { e.Columns[0].Type = typestest.Nullable(e.Columns[0].Type) }},
	{"a tenant column with a DEFAULT", func(e *EventSchema) { e.Columns[0].Default = &Expression{SQL: "'a'"} }},
	{"a CHECK ID over the highest", func(e *EventSchema) { e.Checks[0].ID = 3 }},
	{"a CHECK with no name", func(e *EventSchema) { e.Checks[0].Name = "" }},
	{"a CHECK with no condition", func(e *EventSchema) { e.Checks[0].Condition.SQL = "" }},
	{"two CHECKs with one name", func(e *EventSchema) {
		e.MaxConstraintID = 3
		e.Checks = append(e.Checks, Check{ID: 3, Name: e.Checks[0].Name, Condition: Expression{SQL: "TRUE"}})
	}},
	{"an ENFORCED link", func(e *EventSchema) { e.Links[0].Enforced = true }},
	{"a link name that begins with _", func(e *EventSchema) { e.Links[0].Name = "_invoice" }},
	{"a link with the name of a column", func(e *EventSchema) { e.Links[0].Name = "amount" }},
	{"a link ID over the highest", func(e *EventSchema) { e.Links[0].ID = 2 }},
	{"a link with no column", func(e *EventSchema) { e.Links[0].Columns = nil }},
	{"a link of a column that is no column", func(e *EventSchema) { e.Links[0].Columns = []ColumnID{2} }},
	{"a link of one column twice", func(e *EventSchema) { e.Links[0].Columns = []ColumnID{3, 3} }},
	{"a link of a generated column", func(e *EventSchema) { e.Columns[1].Generated = &Expression{SQL: "1"} }},
	{"a link with no target", func(e *EventSchema) { e.Links[0].TargetTable = 0 }},
}

func TestTheCatalogRefusesEventsThatABuildCannotUse(t *testing.T) {
	for _, c := range invalidEvents {
		e := typedEvents()
		c.change(&e)
		s := NewStream(5)
		s.Schema = e
		q := newQueue(6)
		q.Schema = e
		if !e.HasTenant() {
			q.MaxInflightPerTenant, q.MaxInflight = opt.None[uint64](), opt.Some[uint64](16)
		}
		for _, d := range []Descriptor{s, q} {
			if value, err := EncodeDescriptor(d); err == nil {
				t.Errorf("%s: EncodeDescriptor of the %s = %x, want an error", c.name, d.Object().Kind, value)
			}
		}
		sm, err := streamMessage(s)
		if err != nil {
			t.Fatal(err)
		}
		value := mustMarshal(t, &internalv1.Descriptor{Kind: &internalv1.Descriptor_Stream{Stream: sm}})
		if got, err := DecodeDescriptor(5, value); err == nil {
			t.Errorf("%s: DecodeDescriptor = %+v, want an error", c.name, got)
		}
	}
}

// The system columns of the reads of events begin with the eight columns of
// every read, each with "_", and the reads of the scheduled events, of the
// unsettled events, and of a DLQ add theirs after them.
func TestTheSystemColumnsOfTheReadsOfEvents(t *testing.T) {
	base := []string{"_event_id", "_seq", "_emitted_at", "_visible_at", "_ordering_key", "_name", "_headers", "_caused_by"}
	for _, c := range []struct {
		name  string
		cols  []StreamColumn
		added []string
	}{
		{"every read", EventSystemColumns(), nil},
		{"the scheduled events", ScheduledSystemColumns(), []string{"_receipt"}},
		{"the unsettled events", UnsettledSystemColumns(), []string{"_state", "_delivered_at", "_due_at", "_deliver_count", "_defer_count", "_redrive_count", "_last_error"}},
		{"a DLQ", DeadLetterSystemColumns(), []string{"_dead_lettered_at", "_dead_letter_reason", "_deliver_count", "_defer_count", "_redrive_count", "_last_error"}},
	} {
		var names []string
		for _, col := range c.cols {
			if !strings.HasPrefix(col.Name, eventNamePrefix) || !col.Type.Complete() {
				t.Errorf("%s: the system column %q of the type %s", c.name, col.Name, col.Type)
			}
			names = append(names, col.Name)
		}
		if want := append(slices.Clone(base), c.added...); !slices.Equal(names, want) {
			t.Errorf("%s: the system columns %v, want %v", c.name, names, want)
		}
	}
	for name, want := range map[string]string{
		"_caused_by": "Array(UUID)", "_headers": "Map(STRING, STRING)", "_ordering_key": "Nullable(STRING)",
		"_delivered_at": "Nullable(TIMESTAMP)", "_deliver_count": "UINT64", "_receipt": "STRING",
	} {
		for _, cols := range [][]StreamColumn{EventSystemColumns(), ScheduledSystemColumns(), UnsettledSystemColumns(), DeadLetterSystemColumns()} {
			for _, col := range cols {
				if col.Name == name && col.Type.String() != want {
					t.Errorf("the system column %s has the type %s, want %s", name, col.Type, want)
				}
			}
		}
	}
}
