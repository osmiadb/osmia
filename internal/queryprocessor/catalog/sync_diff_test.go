package catalog

import (
	"maps"
	"reflect"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

// memState is a state of keys and values in memory, which a Scan and a Get
// read.
type memState map[string][]byte

func (m memState) scan(lower, upper []byte, fn func(key, value []byte) error) error {
	for _, k := range slices.Sorted(maps.Keys(m)) {
		if k < string(lower) || k >= string(upper) {
			continue
		}
		if err := fn([]byte(k), m[k]); err != nil {
			return err
		}
	}
	return nil
}

func (m memState) get(key []byte) ([]byte, bool, error) {
	v, ok := m[string(key)]
	return v, ok, nil
}

// put puts the definition d and its name name in the namespace public.
func (m memState) put(t *testing.T, d Descriptor, name string) {
	t.Helper()
	value, err := EncodeDescriptor(d)
	if err != nil {
		t.Fatal(err)
	}
	target, err := EncodeNameTarget(d.Object())
	if err != nil {
		t.Fatal(err)
	}
	m[string(DescriptorKey(d.Object().ID))] = value
	m[string(NameKey(PublicID, name))] = target
}

// mustBootstrap returns the mutations of Bootstrap.
func mustBootstrap(t *testing.T) []logentry.Mutation {
	t.Helper()
	m, err := Bootstrap()
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// apply applies the puts and the deletes of mutations to m.
func (m memState) apply(t *testing.T, mutations []logentry.Mutation) {
	t.Helper()
	for _, mu := range mutations {
		switch mu := mu.(type) {
		case logentry.TablePut:
			m[string(mu.Key)] = mu.Value
		case logentry.TableDelete:
			delete(m, string(mu.Key))
		default:
			t.Fatalf("a change of a catalog key is %T", mu)
		}
	}
}

// syncTables returns a table 9 with an index, and the same table after the
// index went: a SHARED table, so the drop of its last index takes away its
// index entries and row ID map while retaining its row ID counter.
func syncTables(t *testing.T) (old, def *Table) {
	t.Helper()
	old = accounts(t, 9)
	old.Shared = true
	if _, err := old.AddIndex(2); err != nil {
		t.Fatal(err)
	}
	def = old.Clone()
	def.Indexes = nil
	return old, def
}

// Diff gives the changes that make the catalog of a Data Shard the catalog
// of Meta: applied to the catalog of the shard, the changes give the
// catalog of Meta, and the diff of two equal catalogs is empty. A changed
// table deletes the spans that DroppedSpans names, a deleted table its
// spans, and a deleted Queue its keys as DropMutations names them. An
// added object and a changed name delete nothing.
func TestDiffMakesTheCatalogOfTheShardTheCatalogOfMeta(t *testing.T) {
	old, def := syncTables(t)
	shard, meta := memState{}, memState{}
	for _, s := range []memState{shard, meta} {
		s.apply(t, mustBootstrap(t))
		s.put(t, NewStream(10), "s")
	}
	shard.put(t, old, "t")
	meta.put(t, def, "t")
	shard.put(t, accounts(t, 11), "gone")
	shard.put(t, newQueue(12), "q")
	meta.put(t, NewStream(13), "added")
	counter, err := EncodeIDCounter(13)
	if err != nil {
		t.Fatal(err)
	}
	meta[string(IDCounterKey())] = counter

	changes, err := Diff(meta.scan, shard.scan)
	if err != nil {
		t.Fatal(err)
	}
	got := memState(maps.Clone(shard))
	dropped := map[string][]logentry.Mutation{}
	for _, c := range changes {
		got.apply(t, []logentry.Mutation{c.Change})
		var key []byte
		switch m := c.Change.(type) {
		case logentry.TablePut:
			key = m.Key
		case logentry.TableDelete:
			key = m.Key
		}
		if c.Dropped != nil {
			dropped[string(key)] = c.Dropped
		}
	}
	if !reflect.DeepEqual(got, meta) {
		t.Errorf("the catalog of the shard after the diff has %d keys, want the %d keys of Meta", len(got), len(meta))
	}
	spans, err := DroppedSpans(old, def)
	if err != nil {
		t.Fatal(err)
	}
	var tableDeletes []logentry.Mutation
	for _, s := range TableSpans(11) {
		tableDeletes = append(tableDeletes, logentry.TableDeleteRange{Lower: s.Start, Upper: s.End})
	}
	want := map[string][]logentry.Mutation{
		string(DescriptorKey(9)):  rangeDeletes(spans),
		string(DescriptorKey(11)): tableDeletes,
		string(DescriptorKey(12)): DropMutations(&Queue{ID: 12}),
	}
	if !reflect.DeepEqual(dropped, want) {
		t.Errorf("the diff deletes %v, want %v", dropped, want)
	}
	if same, err := Diff(meta.scan, meta.scan); err != nil || len(same) != 0 {
		t.Errorf("the diff of a catalog with itself = %v, %v, want no change", same, err)
	}
}

// rangeDeletes returns a delete of each of spans.
func rangeDeletes(spans []keyspace.Span) []logentry.Mutation {
	out := make([]logentry.Mutation, len(spans))
	for i, s := range spans {
		out[i] = logentry.TableDeleteRange{Lower: s.Start, Upper: s.End}
	}
	return out
}

// Diff fails on a definition that does not decode, also of a key that only
// the shard has: the sync does not leave the keys of an object behind.
func TestDiffFailsOnADefinitionThatDoesNotDecode(t *testing.T) {
	old, _ := syncTables(t)
	changed := memState{}
	changed.put(t, old, "t")
	for name, c := range map[string]struct{ meta, shard memState }{
		"a changed definition": {memState{string(DescriptorKey(9)): {0xff}}, changed},
		"a deleted definition": {memState{}, memState{string(DescriptorKey(9)): {0xff}}},
	} {
		if _, err := Diff(c.meta.scan, c.shard.scan); err == nil {
			t.Errorf("%s: the diff succeeded, want an error", name)
		}
	}
}

// changedTableSpans deletes the spans that DroppedSpans names for the
// change of the definition of a table, and nothing for another key.
func TestChangedTableSpansDeletesWhatTheChangeTookAway(t *testing.T) {
	old, def := syncTables(t)
	encode := func(d Descriptor) []byte {
		v, err := EncodeDescriptor(d)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	got, err := changedTableSpans(DescriptorKey(9), encode(old), encode(def))
	if err != nil {
		t.Fatal(err)
	}
	spans, err := DroppedSpans(old, def)
	if err != nil {
		t.Fatal(err)
	}
	if len(spans) != 2 || !reflect.DeepEqual(got, rangeDeletes(spans)) {
		t.Fatalf("the sync deletes %v, want the 2 spans %v", got, spans)
	}
	if more, err := changedTableSpans(NameKey(PublicID, "t"), []byte{1}, []byte{2}); err != nil || more != nil {
		t.Errorf("the sync of a name deletes %v, %v, want nothing", more, err)
	}
	if more, err := changedTableSpans(DescriptorKey(10), encode(NewStream(10)), encode(NewStream(10))); err != nil || more != nil {
		t.Errorf("the sync of a stream deletes %v, %v, want nothing", more, err)
	}
}

// The deletion of the definition of a Consumer deletes the keys of its
// state on a Data Shard, that of a Stream the keys of its events and its
// positions, that of a Queue the keys of its Stream and of its state, and that of a
// namespace or a table nothing more.
func TestDropMutations(t *testing.T) {
	state := func(id ObjectID) []logentry.Mutation {
		span := consumerkey.ConsumerStateGroupSpan(id)
		return []logentry.Mutation{
			logentry.TableDeleteRange{Lower: span.Start, Upper: span.End},
		}
	}
	stream := func(id ObjectID) []logentry.Mutation {
		events, meta := streamkey.StreamEventGroupSpan(id), streamkey.StreamMetaGroupSpan(id)
		return []logentry.Mutation{
			logentry.TableDeleteRange{Lower: events.Start, Upper: events.End},
			logentry.TableDeleteRange{Lower: meta.Start, Upper: meta.End},
			logentry.StreamDelete{Stream: logentry.StreamID(id), Drop: true},
		}
	}
	for _, c := range []struct {
		name string
		d    Descriptor
		want []logentry.Mutation
	}{
		{"a consumer", &Consumer{ID: 11, Stream: 10}, state(11)},
		{"a stream", NewStream(10), stream(10)},
		{"a queue", &Queue{ID: 12}, append(stream(12), state(12)...)},
		{"a namespace", &Namespace{ID: 5}, nil},
		{"a table", NewTable(9), nil},
	} {
		if got := DropMutations(c.d); !reflect.DeepEqual(got, c.want) {
			t.Errorf("the drop of %s gives %v, want %v", c.name, got, c.want)
		}
	}
}

func TestDiffMarksDiffPendingForDroppedConsumersOnlyWhenStreamLives(t *testing.T) {
	liveStream := NewStream(10)
	goneStream := NewStream(20)
	mkConsumer := func(id, streamID ObjectID, streamName string) *Consumer {
		c := newConsumer(id)
		c.Stream = streamID
		c.StreamName = streamName
		return c
	}
	c1 := mkConsumer(11, 10, "live_s")
	c2 := mkConsumer(12, 10, "live_s")
	cGone := mkConsumer(21, 20, "gone_s")

	meta, shard := memState{}, memState{}
	for _, s := range []memState{meta, shard} {
		s.apply(t, mustBootstrap(t))
		s.put(t, liveStream, "live_s")
	}
	shard.put(t, c1, "c1")
	shard.put(t, c2, "c2")
	shard.put(t, goneStream, "gone_s")
	shard.put(t, cGone, "c_gone")

	changes, err := Diff(meta.scan, shard.scan)
	if err != nil {
		t.Fatal(err)
	}
	var puts []logentry.TablePut
	for _, c := range changes {
		for _, m := range c.Dropped {
			if p, ok := m.(logentry.TablePut); ok {
				puts = append(puts, p)
			}
		}
	}
	wantKey := streamkey.StreamDiffPendingKey(10)
	wantVal := streamkey.EncodeDiffPending(streamkey.DiffPending{})
	if len(puts) != 1 || string(puts[0].Key) != string(wantKey) || string(puts[0].Value) != string(wantVal) {
		t.Fatalf("diff_pending puts = %+v, want one put for stream 10 with {0, false}", puts)
	}

	// Existing active cursor on shard is preserved with NeedsPass=true.
	shard[string(wantKey)] = streamkey.EncodeDiffPending(streamkey.DiffPending{Cursor: 90000})
	changes, err = Diff(meta.scan, shard.scan)
	if err != nil {
		t.Fatal(err)
	}
	puts = nil
	for _, c := range changes {
		for _, m := range c.Dropped {
			if p, ok := m.(logentry.TablePut); ok {
				puts = append(puts, p)
			}
		}
	}
	wantVal = streamkey.EncodeDiffPending(streamkey.DiffPending{Cursor: 90000, NeedsPass: true})
	if len(puts) != 1 || string(puts[0].Key) != string(wantKey) || string(puts[0].Value) != string(wantVal) {
		t.Fatalf("diff_pending puts with active cursor = %+v, want {90000, true}", puts)
	}
}
