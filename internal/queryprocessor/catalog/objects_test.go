package catalog

import (
	"bytes"
	"encoding/binary"
	"math"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
)

func TestEachKeyBeginsWithTheTagOfItsKind(t *testing.T) {
	for _, c := range []struct {
		name string
		key  []byte
		kind keys.Kind
	}{
		{"a descriptor key", DescriptorKey(9), keys.Descriptor},
		{"the name key of a table", NameKey(PublicID, "t"), keys.Name},
		{"the name key of a namespace", NameKey(NoNamespace, PublicName), keys.Name},
		{"the id_counter key", IDCounterKey(), keys.IdCounter},
	} {
		if got, found := keys.KindOf(c.key); !found || got != c.kind {
			t.Errorf("%s %x is a key of the kind %q, want %q", c.name, c.key, got.Name(), c.kind.Name())
		}
	}
}

func TestTheIDCounterKeyIsItsTagAlone(t *testing.T) {
	if got, want := IDCounterKey(), keys.IdCounter.Tag(); !bytes.Equal(got, want) {
		t.Errorf("IDCounterKey() = %x, want the tag %x", got, want)
	}
}

func TestCatalogKeysDecodeToTheirParts(t *testing.T) {
	ids := []ObjectID{PublicID, 2, 0xf7, 0xf8, 0x1234, math.MaxUint64}
	for _, id := range ids {
		if got, err := DecodeDescriptorKey(DescriptorKey(id)); err != nil || got != id {
			t.Errorf("DecodeDescriptorKey(DescriptorKey(%d)) = %d, %v", id, got, err)
		}
	}
	for _, ns := range append([]ObjectID{NoNamespace}, ids...) {
		for _, name := range someStrings {
			if gotNS, gotName, err := DecodeNameKey(NameKey(ns, name)); err != nil || gotNS != ns || gotName != name {
				t.Errorf("DecodeNameKey(NameKey(%d, %q)) = %d, %q, %v", ns, name, gotNS, gotName, err)
			}
		}
	}
	for name, decode := range map[string]func() error{
		"a descriptor key with a byte after the ID": func() error { _, err := DecodeDescriptorKey(append(DescriptorKey(5), 0)); return err },
		"a name key as a descriptor key":            func() error { _, err := DecodeDescriptorKey(NameKey(5, "a")); return err },
		"a descriptor key with no ID":               func() error { _, err := DecodeDescriptorKey(keys.Descriptor.Tag()); return err },
		"a name key with a byte after the name":     func() error { _, _, err := DecodeNameKey(append(NameKey(5, "a"), 0)); return err },
		"a name key with no name":                   func() error { _, _, err := DecodeNameKey(NamePrefix(5)); return err },
		"a descriptor key as a name key":            func() error { _, _, err := DecodeNameKey(DescriptorKey(5)); return err },
	} {
		if err := decode(); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

func TestTheNamesOfOneNamespaceAreOneRange(t *testing.T) {
	namespaces := []ObjectID{NoNamespace, PublicID, 2, 0xf7, 0xf8, 0x100}
	for _, a := range namespaces {
		s := keyspace.NameGroupSpan(a)
		if !bytes.Equal(s.Start, NamePrefix(a)) {
			t.Errorf("the range of the names of the namespace %d starts at %x, want the prefix %x", a, s.Start, NamePrefix(a))
		}
		for _, b := range namespaces {
			for _, name := range someStrings {
				if got := s.Contains(NameKey(b, name)); got != (a == b) {
					t.Errorf("the range of the names of the namespace %d holds the name %q of the namespace %d: %v", a, name, b, got)
				}
			}
		}
	}
}

func TestANameTargetDecodesToWhatWasEncoded(t *testing.T) {
	for _, target := range []NameTarget{{KindNamespace, PublicID}, {KindTable, 2}, {KindTable, math.MaxUint64}, {KindStream, 3}, {KindQueue, 4}, {KindSchedule, 5}} {
		value, err := EncodeNameTarget(target)
		if err != nil {
			t.Fatalf("EncodeNameTarget(%v): %v", target, err)
		}
		if got, err := DecodeNameTarget(value); err != nil || got != target {
			t.Errorf("DecodeNameTarget(EncodeNameTarget(%v)) = %v, %v", target, got, err)
		}
	}
	for _, target := range []NameTarget{{KindTable, 0}, {0, 5}, {ObjectKind(9), 5}} {
		if _, err := EncodeNameTarget(target); err == nil {
			t.Errorf("EncodeNameTarget(%v): no error", target)
		}
	}
	// The field 1 is the kind, and 2 is the ID.
	for name, value := range map[string][]byte{
		"no kind and no ID":   {},
		"a kind with no ID":   {0x08, 0x02},
		"an ID with no kind":  {0x10, 0x05},
		"an unknown kind":     {0x08, 0x63, 0x10, 0x05},
		"bytes of no message": {0xff},
	} {
		if got, err := DecodeNameTarget(value); err == nil {
			t.Errorf("DecodeNameTarget of %s = %v, want an error", name, got)
		}
	}
}

func TestTheIDCounterDecodesToWhatWasEncoded(t *testing.T) {
	for _, highest := range []ObjectID{0, PublicID, 0x1234, math.MaxUint64} {
		value, err := EncodeIDCounter(highest)
		if err != nil {
			t.Fatalf("EncodeIDCounter(%d): %v", highest, err)
		}
		if got, err := DecodeIDCounter(value); err != nil || got != highest {
			t.Errorf("DecodeIDCounter(EncodeIDCounter(%d)) = %d, %v", highest, got, err)
		}
	}
	if got, err := DecodeIDCounter([]byte{0xff}); err == nil {
		t.Errorf("DecodeIDCounter of bytes of no message = %d, want an error", got)
	}
}

// The value of the counter that a writer builds from IDCounterPrefix and the
// varint of the highest ID is the value of EncodeIDCounter, for each ID of 1
// or more, and decodes to the ID.
func TestTheIDCounterPrefixAndTheVarintOfAnIDAreItsValue(t *testing.T) {
	for _, highest := range []ObjectID{PublicID, 0x7f, 0x80, 0x1234, 1 << 63, math.MaxUint64} {
		value := binary.AppendUvarint(IDCounterPrefix(), uint64(highest))
		want, err := EncodeIDCounter(highest)
		if err != nil {
			t.Fatalf("EncodeIDCounter(%d): %v", highest, err)
		}
		if !bytes.Equal(value, want) {
			t.Errorf("the value of %d from the prefix is %x, want %x", highest, value, want)
		}
		if got, err := DecodeIDCounter(value); err != nil || got != highest {
			t.Errorf("DecodeIDCounter of the value of %d from the prefix = %d, %v", highest, got, err)
		}
	}
}

// ListObjects lists the objects of one kind by namespace and then by name,
// with their names, and fails on a name whose object has no definition of
// the kind.
func TestListObjectsListsOneKindByNamespaceAndName(t *testing.T) {
	m := memState{}
	m.apply(t, mustBootstrap(t))
	other := &Namespace{ID: 2}
	value, err := EncodeDescriptor(other)
	if err != nil {
		t.Fatal(err)
	}
	target, err := EncodeNameTarget(other.Object())
	if err != nil {
		t.Fatal(err)
	}
	m[string(DescriptorKey(2))], m[string(NameKey(NoNamespace, "a"))] = value, target
	m.put(t, NewStream(10), "z")
	m.put(t, NewStream(11), "b")
	m.put(t, newQueue(12), "q")
	in := func(ns ObjectID, d Descriptor, name string) {
		target, err := EncodeNameTarget(d.Object())
		if err != nil {
			t.Fatal(err)
		}
		m[string(NameKey(ns, name))] = target
	}
	in(2, NewStream(13), "s")
	value, err = EncodeDescriptor(NewStream(13))
	if err != nil {
		t.Fatal(err)
	}
	m[string(DescriptorKey(13))] = value
	got, err := ListObjects[*Stream](m.scan, m.get)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, o := range got {
		if o.Def.ID != o.Def.Object().ID {
			t.Errorf("the stream %s.%s has the definition %d", o.Namespace, o.Name, o.Def.ID)
		}
		names = append(names, o.Namespace+"."+o.Name)
	}
	if want := []string{"a.s", "public.b", "public.z"}; !slices.Equal(names, want) {
		t.Errorf("ListObjects of the streams = %v, want %v", names, want)
	}
	queues, err := ListObjects[*Queue](m.scan, m.get)
	if err != nil || len(queues) != 1 || queues[0].Name != "q" {
		t.Errorf("ListObjects of the queues = %v, %v, want the queue q", queues, err)
	}
	delete(m, string(DescriptorKey(11)))
	if _, err := ListObjects[*Stream](m.scan, m.get); err == nil {
		t.Error("ListObjects over a name with no definition succeeded, want an error")
	}
}

// The limits of a Stream, a Queue, and a Schedule hold each limit that the
// definition has, and no other.
func TestTheLimitsOfAnObjectAreThoseOfItsDefinition(t *testing.T) {
	s := NewStream(1)
	if got := s.Limits(); got != (Limits{}) {
		t.Errorf("the limits of a stream with none = %+v, want none", got)
	}
	s.MaxAge = opt.Some[ids.DurationMicros](StreamMaxAgeMinMicros)
	s.MaxSize = opt.Some[uint64](2 << 20)
	s.MaxSizePerTenant = opt.Some[uint64](1 << 20)
	s.OnFull = OnFullDropOldest
	want := Limits{MaxAge: opt.Some[ids.DurationMicros](StreamMaxAgeMinMicros), MaxSize: opt.Some[uint64](2 << 20), MaxSizePerTenant: opt.Some[uint64](1 << 20), DropOldest: true}
	if got := s.Limits(); got != want {
		t.Errorf("the limits of a stream = %+v, want %+v", got, want)
	}
	q := newQueue(2)
	q.MaxSize = opt.Some[uint64](3 << 20)
	if got, want := q.Limits(), (Limits{MaxSize: opt.Some[uint64](3 << 20), IsQueue: true}); got != want {
		t.Errorf("the limits of a queue = %+v, want %+v", got, want)
	}
	sc := newSchedule(3)
	if got, want := sc.Limits(), (Limits{MaxSize: opt.Some(sc.MaxSizeBytes), IsQueue: true, IsSchedule: true}); got != want {
		t.Errorf("the limits of a schedule = %+v, want %+v", got, want)
	}
}

func TestObjectKindReceiptKind(t *testing.T) {
	cases := []struct {
		kind     ObjectKind
		wantKind commitrequest.ReceiptObjectKind
		wantOK   bool
	}{
		{KindNamespace, 0, false},
		{KindTable, 0, false},
		{KindStream, commitrequest.ReceiptObjectStream, true},
		{KindConsumer, commitrequest.ReceiptObjectConsumer, true},
		{KindType, 0, false},
		{KindQueue, commitrequest.ReceiptObjectQueue, true},
		{KindSchedule, commitrequest.ReceiptObjectSchedule, true},
	}
	for _, tc := range cases {
		gotKind, gotOK := tc.kind.ReceiptKind()
		if gotKind != tc.wantKind || gotOK != tc.wantOK {
			t.Errorf("%s.ReceiptKind() = (%v, %v), want (%v, %v)", tc.kind, gotKind, gotOK, tc.wantKind, tc.wantOK)
		}
	}
	for _, k := range []ObjectKind{0, KindSchedule + 1} {
		if gotKind, gotOK := k.ReceiptKind(); gotKind != 0 || gotOK {
			t.Errorf("%s.ReceiptKind() = (%v, %v), want (0, false)", k, gotKind, gotOK)
		}
	}
}
