package logentry_test

import (
	"bytes"
	"reflect"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
)

func TestAStreamDeleteKeepsItsFieldsThroughTheEncoding(t *testing.T) {
	for _, d := range []logentry.StreamDelete{
		{Stream: 7, Ranges: []logentry.StreamPosRange{{Start: 0, End: 1}}},
		{Stream: 7, Ranges: []logentry.StreamPosRange{{Start: 3, End: 5}, {Start: 6, End: 9}, {Start: 1 << 40, End: ^logentry.StreamPos(0)}}},
		{Stream: 8, Drop: true},
		{Stream: 8, Drop: true, Ranges: []logentry.StreamPosRange{{Start: 2, End: 4}}},
	} {
		e := logentry.Entry{LeaderTime: t0, Mutations: []logentry.Mutation{d}}
		got, err := logentry.DecodeEntry(3, mustEncode(t, e))
		if err != nil {
			t.Fatalf("DecodeEntry of %+v: %v", d, err)
		}
		if !reflect.DeepEqual(got.Mutations, e.Mutations) {
			t.Errorf("the mutations are %+v, want %+v", got.Mutations, e.Mutations)
		}
		if logentry.ChangesCatalog(d) {
			t.Errorf("ChangesCatalog(%+v) = true, want false", d)
		}
	}
}

// Each StreamDelete that breaks a rule is refused by the encoding and by the
// decoding, so that no build applies it.
func TestTheEncodingRefusesAStreamDeleteThatNoBuildCanApply(t *testing.T) {
	for _, c := range []struct {
		name string
		d    logentry.StreamDelete
		want string
	}{
		{"no range and no drop", logentry.StreamDelete{Stream: 1}, "deletes nothing"},
		{"an empty range", logentry.StreamDelete{Stream: 1, Ranges: []logentry.StreamPosRange{{Start: 4, End: 4}}}, "not before its end"},
		{"a reversed range", logentry.StreamDelete{Stream: 1, Ranges: []logentry.StreamPosRange{{Start: 5, End: 4}}}, "not before its end"},
		{"ranges out of order", logentry.StreamDelete{Stream: 1, Ranges: []logentry.StreamPosRange{{Start: 5, End: 6}, {Start: 1, End: 2}}}, "not after the end"},
		{"ranges that overlap", logentry.StreamDelete{Stream: 1, Ranges: []logentry.StreamPosRange{{Start: 1, End: 4}, {Start: 3, End: 6}}}, "not after the end"},
		{"ranges that touch", logentry.StreamDelete{Stream: 1, Ranges: []logentry.StreamPosRange{{Start: 1, End: 4}, {Start: 4, End: 6}}}, "not after the end"},
	} {
		e := logentry.Entry{LeaderTime: t0, Mutations: []logentry.Mutation{c.d}}
		if _, err := logentry.EncodeEntry(e); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: EncodeEntry error = %v, want one that says %q", c.name, err, c.want)
		}
		msg := &internalv1.StreamDelete{StreamId: uint64(c.d.Stream), Drop: c.d.Drop}
		for _, r := range c.d.Ranges {
			msg.Ranges = append(msg.Ranges, &internalv1.StreamPositionRange{Start: uint64(r.Start), End: uint64(r.End)})
		}
		data := marshal(t, &internalv1.Entry{LeaderTime: timestamppb.New(t0.Time()), Effects: []*internalv1.Effect{{Kind: &internalv1.Effect_StreamDelete{StreamDelete: msg}}}})
		if _, err := logentry.DecodeEntry(5, data); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: DecodeEntry error = %v, want one that says %q", c.name, err, c.want)
		}
	}
}

// The bytes of an event do not depend on the order of its headers, and an
// event decodes to itself with its headers in the order of their names.
func FuzzStreamEvent(f *testing.F) {
	f.Add([]byte("payload"), true, "b", "2", "a", "1", true, "tenant", int64(-5), uint64(9))
	f.Add([]byte{}, true, "", "", "\xff", "", false, "", int64(0), uint64(0))
	f.Add([]byte{0}, false, "same", "x", "same", "y", true, "", int64(1)<<62, ^uint64(0))
	f.Add([]byte("0"), false, "0", "0", "1", "0", false, "\xec", int64(-5), uint64(9))
	f.Fuzz(func(t *testing.T, payload []byte, hasOrderingKey bool, n1, v1, n2, v2 string, hasTenant bool, tenant string, at int64, seq uint64) {
		e := logentry.StreamEvent{
			EventID: [16]byte{0x01, 0x93, 15: byte(seq)}, Seq: ids.StreamSeq(seq), EmittedAt: ids.EpochMicros(at), VisibleAt: ids.EpochMicros(at + 1),
			HasTenant: hasTenant, TenantTypeID: testTenantType, Tenant: tenant, HasOrderingKey: hasOrderingKey, OrderingKey: logentry.NewEventText(n1),
			HasName: hasTenant && len(payload)%2 == 1, Name: logentry.NewEventText(v2),
			Headers: []logentry.StreamHeader{{Name: n1, Value: logentry.NewEventText(v1)}, {Name: n2, Value: logentry.NewEventText(v2)}},
			Payload: logentry.NewEventBytes(payload),
		}
		if seq%3 != 0 {
			e.CausedBy = [][16]byte{{0x02, 15: byte(seq)}, {0x03}}
		}
		if !e.HasTenant {
			e.TenantTypeID, e.Tenant = 0, ""
		}
		if !e.HasOrderingKey {
			e.OrderingKey = logentry.EventText{}
		}
		if !e.HasName {
			e.Name = logentry.EventText{}
		}
		data, err := logentry.EncodeStreamEvent(e)
		if !streamEventStringsAreUTF8(e) {
			// Every string of the DB is valid UTF-8, and the encoding
			// refuses one that is not.
			if err == nil {
				t.Fatalf("EncodeStreamEvent took a string that is not UTF-8")
			}
			return
		}
		if n1 == n2 {
			if err == nil {
				t.Fatalf("EncodeStreamEvent took two headers with the same name")
			}
			return
		}
		if err != nil {
			t.Fatalf("EncodeStreamEvent: %v", err)
		}
		swapped := e
		swapped.Headers = []logentry.StreamHeader{e.Headers[1], e.Headers[0]}
		if again, err := logentry.EncodeStreamEvent(swapped); err != nil || !bytes.Equal(again, data) {
			t.Fatalf("the bytes of the event depend on the order of its headers: %x, %v, want %x", again, err, data)
		}
		got, err := logentry.DecodeStreamEvent(data)
		if err != nil {
			t.Fatalf("DecodeStreamEvent: %v", err)
		}
		want := e
		want.Headers = slices.Clone(e.Headers)
		slices.SortFunc(want.Headers, func(a, b logentry.StreamHeader) int { return strings.Compare(a.Name, b.Name) })
		if want.Payload.IsEmpty() {
			want.Payload = logentry.EventBytes{}
			got.Payload = logentry.EventBytes{}
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("DecodeStreamEvent = %+v, want %+v", got, want)
		}
		if size := max(uint64(len(payload)+len(n1)+len(v1)+len(n2)+len(v2)), 64); e.Size() != size {
			t.Fatalf("Size = %d, want %d", e.Size(), size)
		}
	})
}

// streamEventStringsAreUTF8 reports whether every string that
// EncodeStreamEvent puts into the bytes of e is valid UTF-8.
func streamEventStringsAreUTF8(e logentry.StreamEvent) bool {
	for _, s := range []string{e.Tenant, e.OrderingKey.Raw(), e.Name.Raw()} {
		if !utf8.ValidString(s) {
			return false
		}
	}
	for _, h := range e.Headers {
		if !utf8.ValidString(h.Name) || !utf8.ValidString(h.Value.Raw()) {
			return false
		}
	}
	return true
}

// The encoding refuses an event with a string that is not UTF-8 in each
// field that it encodes, and takes the same event with the string made valid.
func TestTheEncodingRefusesAnEventWithAStringThatIsNotUTF8(t *testing.T) {
	const bad = "\xec"
	for _, c := range []struct {
		name string
		set  func(e *logentry.StreamEvent, s string)
	}{
		{"tenant", func(e *logentry.StreamEvent, s string) { e.Tenant = s }},
		{"ordering key", func(e *logentry.StreamEvent, s string) { e.OrderingKey = logentry.NewEventText(s) }},
		{"name", func(e *logentry.StreamEvent, s string) { e.Name = logentry.NewEventText(s) }},
		{"header name", func(e *logentry.StreamEvent, s string) { e.Headers[0].Name = s }},
		{"header value", func(e *logentry.StreamEvent, s string) { e.Headers[0].Value = logentry.NewEventText(s) }},
	} {
		for _, s := range []string{"ok", bad} {
			e := logentry.StreamEvent{
				EventID: [16]byte{0x01}, Seq: 1, EmittedAt: 5, VisibleAt: 6,
				HasTenant: true, TenantTypeID: testTenantType, Tenant: "t",
				HasOrderingKey: true, OrderingKey: logentry.NewEventText("k"), HasName: true, Name: logentry.NewEventText("n"),
				Headers: []logentry.StreamHeader{{Name: "h", Value: logentry.NewEventText("v")}},
			}
			c.set(&e, s)
			_, err := logentry.EncodeStreamEvent(e)
			if valid := s != bad; streamEventStringsAreUTF8(e) != valid || (err == nil) != valid {
				t.Errorf("%s %q: EncodeStreamEvent error = %v, UTF-8 = %v", c.name, s, err, streamEventStringsAreUTF8(e))
			}
		}
	}
}

func TestDecodeStreamEventRefusesBytesThatAreNotAnEvent(t *testing.T) {
	id := make([]byte, 16)
	for _, c := range []struct {
		name string
		msg  *internalv1.StreamEventRecord
		want string
	}{
		{"no event ID", &internalv1.StreamEventRecord{Seq: 1}, "event ID has 0 bytes"},
		{"a short event ID", &internalv1.StreamEventRecord{EventId: id[:15]}, "event ID has 15 bytes"},
		{"headers out of order", &internalv1.StreamEventRecord{EventId: id, Headers: []*internalv1.StreamEventHeader{{Name: "b"}, {Name: "a"}}}, "header 1 is not after"},
		{"two headers with one name", &internalv1.StreamEventRecord{EventId: id, Headers: []*internalv1.StreamEventHeader{{Name: "a"}, {Name: "a"}}}, "header 1 is not after"},
		{"a short causing event ID", &internalv1.StreamEventRecord{EventId: id, CausedBy: [][]byte{id, id[:15]}}, "causing event 1 has an ID of 15 bytes"},
		{"a causing event ID twice", &internalv1.StreamEventRecord{EventId: id, CausedBy: [][]byte{id, append(make([]byte, 15), 1), id}}, "causing event 2 is there twice"},
	} {
		if _, err := logentry.DecodeStreamEvent(marshal(t, c.msg)); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: DecodeStreamEvent error = %v, want one that says %q", c.name, err, c.want)
		}
	}
	if _, err := logentry.DecodeStreamEvent([]byte{0xff, 0xff}); err == nil {
		t.Error("DecodeStreamEvent decoded bytes that are not Protobuf")
	}
}

// testTenantType is the tenant type ID of the tenants of the tests.
const testTenantType = 1

// The tenant type ID of an event goes with its tenant ID: an event with a
// tenant has a tenant type ID that is not 0, and an event with no tenant has
// none.
func TestAnEventHasATenantTypeIDWithItsTenant(t *testing.T) {
	e := logentry.StreamEvent{EventID: [16]byte{1}, Seq: 1, HasTenant: true, TenantTypeID: 7, Tenant: "acme"}
	data, err := logentry.EncodeStreamEvent(e)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := logentry.DecodeStreamEvent(data); err != nil || got.TenantTypeID != 7 || got.Tenant != "acme" || !got.HasTenant {
		t.Fatalf("DecodeStreamEvent = %+v, %v, want the tenant 7:acme", got, err)
	}
	zero := e
	zero.TenantTypeID = 0
	if _, err := logentry.EncodeStreamEvent(zero); err == nil {
		t.Error("EncodeStreamEvent took a tenant with the tenant type ID 0")
	}
	typeID, id := uint64(7), "acme"
	var zeroID uint64
	for name, msg := range map[string]*internalv1.StreamEventRecord{
		"a tenant ID and no tenant type ID": {EventId: make([]byte, 16), Tenant: &id},
		"a tenant type ID and no tenant ID": {EventId: make([]byte, 16), TenantTypeId: &typeID},
		"the tenant type ID 0":              {EventId: make([]byte, 16), Tenant: &id, TenantTypeId: &zeroID},
	} {
		if _, err := logentry.DecodeStreamEvent(marshal(t, msg)); err == nil || !strings.Contains(err.Error(), "tenant type ID") {
			t.Errorf("%s: DecodeStreamEvent error = %v, want one about the tenant type ID", name, err)
		}
	}
}

// The causing event IDs of an event keep their order through the encoding,
// and the encoding refuses one that is there twice.
func TestAnEventKeepsItsCausingEventsInTheirOrder(t *testing.T) {
	e := logentry.StreamEvent{EventID: [16]byte{1}, Seq: 1, CausedBy: [][16]byte{{9}, {3}, {5}}}
	data, err := logentry.EncodeStreamEvent(e)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := logentry.DecodeStreamEvent(data); err != nil || !reflect.DeepEqual(got.CausedBy, e.CausedBy) {
		t.Fatalf("DecodeStreamEvent = %+v, %v, want the causing events %v", got, err, e.CausedBy)
	}
	twice := e
	twice.CausedBy = [][16]byte{{9}, {3}, {9}}
	if _, err := logentry.EncodeStreamEvent(twice); err == nil || !strings.Contains(err.Error(), "causing event 2 is there twice") {
		t.Errorf("EncodeStreamEvent error = %v, want one about the causing event 2", err)
	}
}

// An event counts the bytes of its columns and its headers, and at least 64
// bytes, so that a tick with no columns takes room in a Schedule.
func TestTheSizeOfAnEventIsAtLeast64Bytes(t *testing.T) {
	for _, c := range []struct {
		e    logentry.StreamEvent
		want uint64
	}{
		{logentry.StreamEvent{HasTick: true, ScheduledAt: 1, Trigger: logentry.TickCron}, 64},
		{logentry.StreamEvent{Payload: logentry.NewEventBytes(make([]byte, 63))}, 64},
		{logentry.StreamEvent{Payload: logentry.NewEventBytes(make([]byte, 60)), Headers: []logentry.StreamHeader{{Name: "ab", Value: logentry.NewEventText("cd")}}}, 64},
		{logentry.StreamEvent{Payload: logentry.NewEventBytes(make([]byte, 61)), Headers: []logentry.StreamHeader{{Name: "ab", Value: logentry.NewEventText("cd")}}}, 65},
		{logentry.StreamEvent{Payload: logentry.NewEventBytes(make([]byte, 1<<20))}, 1 << 20},
	} {
		if got := c.e.Size(); got != c.want {
			t.Errorf("Size of an event with %d bytes of columns and %d headers = %d, want %d", c.e.Payload.Len(), len(c.e.Headers), got, c.want)
		}
	}
}

func TestATickKeepsItsScheduledTimeAndItsTrigger(t *testing.T) {
	for _, e := range []logentry.StreamEvent{
		{Seq: 1, HasTick: true, ScheduledAt: -5, Trigger: logentry.TickCron, CausedBy: nil},
		{Seq: 2, HasTick: true, ScheduledAt: 1 << 50, Trigger: logentry.TickManual, CausedBy: [][16]byte{{1}}},
		{Seq: 3, HasTick: true, Trigger: logentry.TickManual},
	} {
		data, err := logentry.EncodeStreamEvent(e)
		if err != nil {
			t.Fatalf("EncodeStreamEvent(%+v): %v", e, err)
		}
		got, err := logentry.DecodeStreamEvent(data)
		if err != nil || !reflect.DeepEqual(got, e) {
			t.Fatalf("DecodeStreamEvent = %+v, %v, want %+v", got, err, e)
		}
	}
	for _, trigger := range []logentry.TickTrigger{0, 3} {
		if _, err := logentry.EncodeStreamEvent(logentry.StreamEvent{HasTick: true, Trigger: trigger}); err == nil {
			t.Errorf("EncodeStreamEvent took a tick with the trigger %d", trigger)
		}
	}
}

func TestDecodeStreamEventRefusesAPartOfATick(t *testing.T) {
	at := int64(7)
	cron := internalv1.TickTrigger_TICK_TRIGGER_CRON
	for name, msg := range map[string]*internalv1.StreamEventRecord{
		"a scheduled time with no trigger": {ScheduledAtMicros: &at},
		"a trigger with no scheduled time": {TriggerKind: &cron},
		"an unspecified trigger":           {ScheduledAtMicros: &at, TriggerKind: internalv1.TickTrigger_TICK_TRIGGER_UNSPECIFIED.Enum()},
		"an unknown trigger":               {ScheduledAtMicros: &at, TriggerKind: internalv1.TickTrigger(9).Enum()},
	} {
		msg.EventId = make([]byte, 16)
		data, err := proto.Marshal(msg)
		if err != nil {
			t.Fatal(err)
		}
		if e, err := logentry.DecodeStreamEvent(data); err == nil {
			t.Errorf("%s: DecodeStreamEvent = %+v, want an error", name, e)
		}
	}
}
