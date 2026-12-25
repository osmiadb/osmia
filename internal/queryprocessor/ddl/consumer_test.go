package ddl

import (
	"maps"
	"slices"
	"sort"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// testConsumer returns the definition of the Consumer id of the Stream
// stream, whose name with its namespace is schema.name, with the default
// settings.
func testConsumer(id, stream catalog.ObjectID, schema, name string) *catalog.Consumer {
	return &catalog.Consumer{
		ID: id, Stream: stream, StreamSchema: schema, StreamName: name, Start: catalog.StartLatest{},
		DeliveryPolicy: catalog.DeliveryPolicy{
			AckWait: 30_000_000, MaxDeliver: 20, MaxDefer: catalog.ConsumerMaxDeferDefault,
			RetryDelayMin: 1_000_000, RetryDelayMax: 300_000_000,
		},
		TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](16)},
	}
}

// streams returns a transaction with the namespaces a at the ID 2 and b at
// the ID 3, the Stream a.x at the ID 4, and the Stream public.y at the ID 5.
func streams(t *testing.T) *memTxn {
	t.Helper()
	m := &memTxn{keys: map[string][]byte{}}
	if err := m.Put(catalog.DescriptorKey(catalog.PublicID), nil); err != nil {
		t.Fatal(err)
	}
	for _, ns := range []struct {
		name string
		id   catalog.ObjectID
	}{{"a", 2}, {"b", 3}} {
		if err := CreateNamespace(m, ns.name, &catalog.Namespace{ID: ns.id}); err != nil {
			t.Fatal(err)
		}
	}
	if err := CreateStream(m, 2, "x", "a.x", catalog.NewStream(4)); err != nil {
		t.Fatal(err)
	}
	if err := CreateStream(m, catalog.PublicID, "y", "public.y", catalog.NewStream(5)); err != nil {
		t.Fatal(err)
	}
	return m
}

// attachedIDs returns the IDs of the Consumers of the Stream id in m.
func attachedIDs(t *testing.T, m *memTxn, id catalog.ObjectID) []catalog.ObjectID {
	t.Helper()
	st, err := streamDef(m, id)
	if err != nil {
		t.Fatal(err)
	}
	var out []catalog.ObjectID
	for _, c := range st.Consumers {
		out = append(out, c.ID)
	}
	return out
}

// has reports whether m has the name name in the namespace ns and the
// definition of the object id.
func has(m *memTxn, ns catalog.ObjectID, name string, id catalog.ObjectID) (bool, bool) {
	_, named := m.keys[string(catalog.NameKey(ns, name))]
	_, defined := m.keys[string(catalog.DescriptorKey(id))]
	return named, defined
}

// CreateConsumer writes the Consumer and lists it in its Stream, in the
// order of the IDs. DropConsumer removes both, and keeps the other
// Consumers of the Stream.
func TestCreateAndDropConsumerKeepTheConsumersOfTheStream(t *testing.T) {
	m := streams(t)
	for _, c := range []struct {
		id   catalog.ObjectID
		ns   catalog.ObjectID
		name string
	}{{10, 3, "c"}, {11, catalog.PublicID, "d"}, {12, 2, "e"}} {
		schema := map[catalog.ObjectID]string{2: "a", 3: "b", catalog.PublicID: "public"}[c.ns]
		if err := CreateConsumer(m, c.ns, schema, c.name, testConsumer(c.id, 4, "a", "x")); err != nil {
			t.Fatalf("CreateConsumer %s.%s: %v", schema, c.name, err)
		}
	}
	if got := attachedIDs(t, m, 4); !slices.Equal(got, []catalog.ObjectID{10, 11, 12}) {
		t.Errorf("the stream lists the consumers %v, want [10 11 12]", got)
	}
	if err := DropConsumer(m, catalog.PublicID, catalog.PublicName, "d", 11); err != nil {
		t.Fatal(err)
	}
	if got := attachedIDs(t, m, 4); !slices.Equal(got, []catalog.ObjectID{10, 12}) {
		t.Errorf("after the drop the stream lists the consumers %v, want [10 12]", got)
	}
	if named, defined := has(m, catalog.PublicID, "d", 11); named || defined {
		t.Errorf("the dropped consumer keeps its name %t and its definition %t", named, defined)
	}
}

// DropStream of a Stream with a Consumer fails with DEPENDENTS_EXIST and
// removes nothing. With cascade, it removes the Consumers in every
// namespace.
func TestDropStreamDropsItsConsumersOnlyWithCascade(t *testing.T) {
	m := streams(t)
	if err := CreateConsumer(m, 3, "b", "c", testConsumer(10, 4, "a", "x")); err != nil {
		t.Fatal(err)
	}
	before := maps.Clone(m.keys)
	wantReason(t, "DropStream without cascade", DropStream(m, 2, "x", "a.x", 4, false), reasons.DependentsExist)
	if !maps.EqualFunc(m.keys, before, func(a, b []byte) bool { return string(a) == string(b) }) {
		t.Errorf("the failed DropStream changed the keys")
	}
	if err := DropStream(m, 2, "x", "a.x", 4, true); err != nil {
		t.Fatal(err)
	}
	for _, o := range []struct {
		ns   catalog.ObjectID
		name string
		id   catalog.ObjectID
	}{{2, "x", 4}, {3, "c", 10}} {
		if named, defined := has(m, o.ns, o.name, o.id); named || defined {
			t.Errorf("DropStream with cascade left the name %t and the definition %t of %s", named, defined, o.name)
		}
	}
	if err := DropStream(m, catalog.PublicID, "y", "public.y", 5, false); err != nil {
		t.Errorf("DropStream of a stream with no consumer: %v", err)
	}
}

// DropNamespace with cascade drops the Consumers of its Streams in every
// namespace, and its Consumers of the Streams of other namespaces, which
// keep their other Consumers. A Consumer in the namespace of its Stream is
// dropped once.
func TestDropNamespaceDropsTheConsumersOfItsStreamsAndItsConsumers(t *testing.T) {
	m := streams(t)
	for _, c := range []struct {
		id         catalog.ObjectID
		ns         catalog.ObjectID
		schema     string
		name       string
		stream     catalog.ObjectID
		sns, sname string
	}{
		{10, 3, "b", "c", 4, "a", "x"},
		{11, 2, "a", "d", 4, "a", "x"},
		{12, 2, "a", "e", 5, "public", "y"},
		{13, catalog.PublicID, "public", "f", 5, "public", "y"},
	} {
		if err := CreateConsumer(m, c.ns, c.schema, c.name, testConsumer(c.id, c.stream, c.sns, c.sname)); err != nil {
			t.Fatal(err)
		}
	}
	_, err := DropNamespace(m, statementAccount(t), 2, "a", false)
	wantReason(t, "DropNamespace without cascade", err, reasons.DependentsExist)
	if _, err := DropNamespace(m, statementAccount(t), 2, "a", true); err != nil {
		t.Fatal(err)
	}
	for _, o := range []struct {
		ns   catalog.ObjectID
		name string
		id   catalog.ObjectID
	}{{2, "x", 4}, {3, "c", 10}, {2, "d", 11}, {2, "e", 12}} {
		if named, defined := has(m, o.ns, o.name, o.id); named || defined {
			t.Errorf("DropNamespace with cascade left the name %t and the definition %t of %s", named, defined, o.name)
		}
	}
	if got := attachedIDs(t, m, 5); !slices.Equal(got, []catalog.ObjectID{13}) {
		t.Errorf("the stream public.y lists the consumers %v, want [13]", got)
	}
}

// nearlyFull returns the definition of the Stream id with Consumers up to
// less than one more Consumer under the limit of a definition.
func nearlyFull(t *testing.T, id catalog.ObjectID) []byte {
	t.Helper()
	full := catalog.NewStream(id)
	size := func(n int) int {
		full.Consumers = full.Consumers[:0]
		for i := range n {
			full.Consumers = append(full.Consumers, catalog.AttachedConsumer{ID: catalog.ObjectID(100 + i), Namespace: 3, Schema: "b", Name: "c"})
		}
		value, err := catalog.EncodeDescriptor(full)
		if err != nil {
			t.Fatal(err)
		}
		return len(value)
	}
	// The most Consumers that fit: size grows with n, and each Consumer
	// takes more than 8 bytes.
	n := sort.Search(catalog.DefinitionMaxBytes/8, func(n int) bool { return size(n) > catalog.DefinitionMaxBytes }) - 1
	size(n)
	value, err := catalog.EncodeDescriptor(full)
	if err != nil {
		t.Fatal(err)
	}
	return value
}

// CREATE CONSUMER writes the definition of the Stream too, so it fails with
// SIZE_LIMIT_EXCEEDED, and writes nothing, when the Stream would exceed the
// limit of a definition, and when the catalog is full.
func TestCreateConsumerChecksTheLimitsOfTheCatalog(t *testing.T) {
	m := streams(t)
	if err := m.Put(catalog.DescriptorKey(4), nearlyFull(t, 4)); err != nil {
		t.Fatal(err)
	}
	before := len(m.keys)
	err := CreateConsumer(m, 3, "b", "c", testConsumer(1_000_000, 4, "a", "x"))
	wantReason(t, "CREATE CONSUMER on a stream at the limit of a definition", err, reasons.SizeLimitExceeded)
	if len(m.keys) != before {
		t.Errorf("the failed CREATE CONSUMER left %d keys, want %d", len(m.keys), before)
	}

	m = streams(t)
	if err := m.Put(catalog.DescriptorKey(99), paddedDescriptor(t, catalog.NewStream(99), catalog.MaxBytes)); err != nil {
		t.Fatal(err)
	}
	before = len(m.keys)
	err = CreateConsumer(m, 3, "b", "c", testConsumer(10, 5, "public", "y"))
	wantReason(t, "CREATE CONSUMER on a full catalog", err, reasons.SizeLimitExceeded)
	if len(m.keys) != before {
		t.Errorf("the failed CREATE CONSUMER left %d keys, want %d", len(m.keys), before)
	}
}
