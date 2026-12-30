package catalog

import (
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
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
// positions, that of a Queue the keys of its Stream and of its state, that
// of a Schedule also the state of its automatic firing, and that of a
// namespace or a table nothing more.
func TestDropMutations(t *testing.T) {
	state := func(id ObjectID) []logentry.Mutation {
		span := consumerkey.ConsumerStateGroupSpan(id)
		completed := consumerkey.CompletedEventGroupSpan(id)
		return []logentry.Mutation{
			logentry.TableDeleteRange{Lower: span.Start, Upper: span.End},
			logentry.TableDeleteRange{Lower: completed.Start, Upper: completed.End},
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
		{"a schedule", &Schedule{ID: 13}, append(append(stream(13), state(13)...), logentry.TableDelete{Key: streamkey.ScheduleStateKey(13)})},
		{"a namespace", &Namespace{ID: 5}, nil},
		{"a table", NewTable(9), nil},
	} {
		if got := DropMutations(c.d); !reflect.DeepEqual(got, c.want) {
			t.Errorf("the drop of %s gives %v, want %v", c.name, got, c.want)
		}
	}
}

// A Schedule that is not paused gets a liquidation of its old rule up to
// its new anchor when the change gives it a new anchor, and one of its new
// rule up to its paused time when the change pauses it. A Schedule that was
// paused, a new Schedule, and another definition get none.
func TestScheduleLiquidationsCountTheTimesOfTheRuleThatEnds(t *testing.T) {
	base := newSchedule(4)
	anchor, err := base.CommittedAnchor()
	if err != nil {
		t.Fatal(err)
	}
	moved := base.Clone()
	moved.Cron, moved.Anchor = "0 10 * * *", StampAt(anchor+1000)
	paused := base.Clone()
	paused.PausedAt = opt.Some(anchor + 500)
	wasPaused := base.Clone()
	wasPaused.PausedAt = opt.Some(anchor + 1)
	put := func(d Descriptor) logentry.Mutation {
		value, err := EncodeDescriptor(d)
		if err != nil {
			t.Fatal(err)
		}
		return logentry.TablePut{Key: DescriptorKey(d.Object().ID), Value: value}
	}
	for _, c := range []struct {
		name string
		old  opt.Val[Schedule]
		next Descriptor
		want []ScheduleLiquidation
	}{
		{"a new rule", opt.Some(*base), moved, []ScheduleLiquidation{{Schedule: 4, OldCron: base.Cron, OldTimeZone: base.TimeZone, OldAnchorMicros: anchor, UpToMicros: anchor + 1000}}},
		{"a pause", opt.Some(*base), paused, []ScheduleLiquidation{{Schedule: 4, OldCron: base.Cron, OldTimeZone: base.TimeZone, OldAnchorMicros: anchor, UpToMicros: anchor + 500}}},
		{"the same rule", opt.Some(*base), base, nil},
		{"a schedule that was paused", opt.Some(*wasPaused), moved, nil},
		{"a new schedule", opt.None[Schedule](), base, nil},
		{"a stream", opt.None[Schedule](), NewStream(4), nil},
	} {
		old := memState{}
		if s, ok := c.old.Get(); ok {
			old.put(t, &s, "s")
		}
		got, err := ScheduleLiquidations(old.get, old.scan, []logentry.Mutation{put(c.next), logentry.TablePut{Key: NameKey(PublicID, "s"), Value: []byte{1}}})
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: the liquidations are %+v, want %+v", c.name, got, c.want)
		}
	}
	bad := memState{string(DescriptorKey(4)): {0xff}}
	if _, err := ScheduleLiquidations(bad.get, bad.scan, []logentry.Mutation{put(base)}); err == nil {
		t.Error("the liquidations over a definition that does not decode succeeded, want an error")
	}
	if _, err := ScheduleLiquidations(memState{}.get, memState{}.scan, []logentry.Mutation{logentry.TablePut{Key: DescriptorKey(4), Value: []byte{0xff}}}); err == nil || !strings.Contains(err.Error(), "object 4") {
		t.Errorf("the liquidations over a put value that does not peek = %v, want error naming object 4", err)
	}
}

func TestScanSchedulesReturnsOnlySchedulesAndReportsErrors(t *testing.T) {
	s1 := newSchedule(4)
	s2 := newSchedule(7)
	state := memState{}
	state.apply(t, mustBootstrap(t))
	state.put(t, NewStream(2), "st")
	state.put(t, s1, "sc1")
	state.put(t, accounts(t, 5), "tb")
	state.put(t, s2, "sc2")

	var got []ObjectID
	if err := ScanSchedules(state.scan, func(id ObjectID, s *Schedule) error {
		if s.ID != id {
			t.Fatalf("ScanSchedules passed id %d with schedule ID %d", id, s.ID)
		}
		got = append(got, id)
		return nil
	}); err != nil {
		t.Fatalf("ScanSchedules: %v", err)
	}
	if !reflect.DeepEqual(got, []ObjectID{4, 7}) {
		t.Fatalf("ScanSchedules IDs = %v, want [4 7]", got)
	}
	bad := memState{string(DescriptorKey(9)): {0xff}}
	if err := ScanSchedules(bad.scan, func(ObjectID, *Schedule) error { return nil }); err == nil || !strings.Contains(err.Error(), "object 9") {
		t.Fatalf("ScanSchedules on corrupt descriptor = %v, want error naming object 9", err)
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

func TestScheduleLiquidationsForBackgroundPauseDeltaAndDiff(t *testing.T) {
	s1 := newSchedule(4)
	a1, err := s1.CommittedAnchor()
	if err != nil {
		t.Fatal(err)
	}
	sPaused := newSchedule(5)
	sPaused.PausedAt = opt.Some(a1 + 10)
	sNew := newSchedule(6)
	sNew.Anchor = StampAt(a1 + 200)
	sDropped := newSchedule(7)

	encodeControl := func(st ControlState) []byte {
		t.Helper()
		b, err := EncodeControlState(st)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	encodeDesc := func(d Descriptor) []byte {
		t.Helper()
		b, err := EncodeDescriptor(d)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}

	old := memState{}
	old.put(t, s1, "s1")
	old.put(t, sPaused, "s_paused")
	old.put(t, sDropped, "s_dropped")

	pauseAt := a1 + 1000
	provisional := logentry.TablePut{Key: keyspace.ControlStateKey(), Value: encodeControl(ControlState{BackgroundPaused: true, BackgroundPausedAtMicros: opt.Some(ids.EpochMicros(0))})}
	stamped := logentry.TablePut{Key: keyspace.ControlStateKey(), Value: encodeControl(ControlState{BackgroundPaused: true, BackgroundPausedAtMicros: opt.Some(pauseAt)})}

	// Incremental delta with provisional + stamped ControlState picks the final
	// commit-time stamp and liquidates only unpaused surviving schedules.
	got, err := ScheduleLiquidations(old.get, old.scan, []logentry.Mutation{
		provisional,
		stamped,
		logentry.TableDelete{Key: DescriptorKey(7)},
		logentry.TablePut{Key: DescriptorKey(6), Value: encodeDesc(sNew)},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []ScheduleLiquidation{
		{Schedule: 6, OldCron: sNew.Cron, OldTimeZone: sNew.TimeZone, OldAnchorMicros: a1 + 200, UpToMicros: pauseAt},
		{Schedule: 4, OldCron: s1.Cron, OldTimeZone: s1.TimeZone, OldAnchorMicros: a1, UpToMicros: pauseAt},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("delta liquidations = %+v, want %+v", got, want)
	}

	// Full-diff sync reproduces the exact same liquidation for untouched s1.
	meta := memState(maps.Clone(old))
	delete(meta, string(DescriptorKey(7)))
	delete(meta, string(NameKey(PublicID, "s_dropped")))
	meta.put(t, sNew, "s_new")
	meta[string(keyspace.ControlStateKey())] = stamped.Value
	changes, err := Diff(meta.scan, old.scan)
	if err != nil {
		t.Fatal(err)
	}
	var diffMuts []logentry.Mutation
	for _, c := range changes {
		diffMuts = append(diffMuts, c.Change)
		diffMuts = append(diffMuts, c.Dropped...)
	}
	gotDiff, err := ScheduleLiquidations(old.get, old.scan, diffMuts)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(gotDiff, want) {
		t.Fatalf("diff liquidations = %+v, want %+v", gotDiff, want)
	}

	// Raw catalog anchors are preserved even when ScheduleResumeMicros is
	// later, so the Adjudicator matches stored reset baselines and applies
	// ScheduleResumeMicros itself.
	resumeAt := a1 + 500
	aDropped, err := sDropped.CommittedAnchor()
	if err != nil {
		t.Fatal(err)
	}
	oldResumed := memState(maps.Clone(old))
	oldResumed[string(keyspace.ControlStateKey())] = encodeControl(ControlState{ScheduleResumeMicros: opt.Some(resumeAt)})
	gotResumed, err := ScheduleLiquidations(oldResumed.get, oldResumed.scan, []logentry.Mutation{stamped})
	if err != nil {
		t.Fatal(err)
	}
	wantResumed := []ScheduleLiquidation{
		{Schedule: 4, OldCron: s1.Cron, OldTimeZone: s1.TimeZone, OldAnchorMicros: a1, UpToMicros: pauseAt},
		{Schedule: 7, OldCron: sDropped.Cron, OldTimeZone: sDropped.TimeZone, OldAnchorMicros: aDropped, UpToMicros: pauseAt},
	}
	if !reflect.DeepEqual(gotResumed, wantResumed) {
		t.Fatalf("resumed liquidations = %+v, want %+v", gotResumed, wantResumed)
	}

	// While old already has BackgroundPaused=true, no liquidation is emitted.
	oldPaused := memState(maps.Clone(old))
	oldPaused[string(keyspace.ControlStateKey())] = stamped.Value
	moved := s1.Clone()
	moved.Anchor = StampAt(a1 + 2000)
	if gotPaused, err := ScheduleLiquidations(oldPaused.get, oldPaused.scan, []logentry.Mutation{
		logentry.TablePut{Key: DescriptorKey(4), Value: encodeDesc(moved)},
		logentry.TablePut{Key: keyspace.ControlStateKey(), Value: encodeControl(ControlState{ScheduleResumeMicros: opt.Some(a1 + 2000)})},
	}); err != nil || len(gotPaused) != 0 {
		t.Fatalf("liquidations while already paused = (%+v, %v), want empty", gotPaused, err)
	}
}

func TestScheduleLiquidationsCapDiffAtBackgroundPausedAt(t *testing.T) {
	const hour = ids.EpochMicros(3600 * 1_000_000)
	s := newSchedule(4)
	a0, err := s.CommittedAnchor()
	if err != nil {
		t.Fatal(err)
	}
	bgAt := a0 + 24*hour
	laterAt := a0 + 240*hour

	encodeControl := func(st ControlState) []byte {
		t.Helper()
		b, err := EncodeControlState(st)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	encodeDesc := func(d Descriptor) []byte {
		t.Helper()
		b, err := EncodeDescriptor(d)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	pausedCtrl := logentry.TablePut{
		Key:   keyspace.ControlStateKey(),
		Value: encodeControl(ControlState{BackgroundPaused: true, BackgroundPausedAtMicros: opt.Some(bgAt)}),
	}

	altered := s.Clone()
	altered.Cron = "*/5 * * * *"
	altered.Anchor = StampAt(laterAt)

	pausedSched := s.Clone()
	pausedSched.PausedAt = opt.Some(laterAt)

	alteredBeforePause := s.Clone()
	alteredBeforePause.Cron = "*/5 * * * *"
	alteredBeforePause.Anchor = StampAt(a0 + 12*hour)

	cases := []struct {
		name      string
		step1     []logentry.Mutation
		step2     []logentry.Mutation
		finalDesc *Schedule
		want      []ScheduleLiquidation
	}{
		{
			name:      "pause background then alter schedule",
			step1:     []logentry.Mutation{pausedCtrl},
			step2:     []logentry.Mutation{logentry.TablePut{Key: DescriptorKey(4), Value: encodeDesc(altered)}},
			finalDesc: altered,
			want: []ScheduleLiquidation{
				{Schedule: 4, OldCron: s.Cron, OldTimeZone: s.TimeZone, OldAnchorMicros: a0, UpToMicros: bgAt},
			},
		},
		{
			name:      "pause background then pause schedule",
			step1:     []logentry.Mutation{pausedCtrl},
			step2:     []logentry.Mutation{logentry.TablePut{Key: DescriptorKey(4), Value: encodeDesc(pausedSched)}},
			finalDesc: pausedSched,
			want: []ScheduleLiquidation{
				{Schedule: 4, OldCron: s.Cron, OldTimeZone: s.TimeZone, OldAnchorMicros: a0, UpToMicros: bgAt},
			},
		},
		{
			name:      "alter schedule before pause background",
			step1:     []logentry.Mutation{logentry.TablePut{Key: DescriptorKey(4), Value: encodeDesc(alteredBeforePause)}},
			step2:     []logentry.Mutation{pausedCtrl},
			finalDesc: alteredBeforePause,
			want: []ScheduleLiquidation{
				{Schedule: 4, OldCron: s.Cron, OldTimeZone: s.TimeZone, OldAnchorMicros: a0, UpToMicros: a0 + 12*hour},
				{Schedule: 4, OldCron: alteredBeforePause.Cron, OldTimeZone: alteredBeforePause.TimeZone, OldAnchorMicros: a0 + 12*hour, UpToMicros: bgAt},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			old := memState{}
			old.put(t, s, "s")

			delta1, err := ScheduleLiquidations(old.get, old.scan, tc.step1)
			if err != nil {
				t.Fatal(err)
			}
			mid := memState(maps.Clone(old))
			mid.apply(t, tc.step1)
			delta2, err := ScheduleLiquidations(mid.get, mid.scan, tc.step2)
			if err != nil {
				t.Fatal(err)
			}
			gotDelta := slices.Concat(delta1, delta2)
			if !reflect.DeepEqual(gotDelta, tc.want) {
				t.Fatalf("delta liquidations = %+v, want %+v", gotDelta, tc.want)
			}

			meta := memState{}
			meta.put(t, tc.finalDesc, "s")
			meta[string(keyspace.ControlStateKey())] = pausedCtrl.Value
			changes, err := Diff(meta.scan, old.scan)
			if err != nil {
				t.Fatal(err)
			}
			var diffMuts []logentry.Mutation
			for _, c := range changes {
				diffMuts = append(diffMuts, c.Change)
				diffMuts = append(diffMuts, c.Dropped...)
			}
			gotDiff, err := ScheduleLiquidations(old.get, old.scan, diffMuts)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(gotDiff, gotDelta) {
				t.Fatalf("diff liquidations = %+v, want delta %+v", gotDiff, gotDelta)
			}
		})
	}
}

func TestScheduleLiquidationsEmitRawAnchorAcrossClockCorrection(t *testing.T) {
	const hour = ids.EpochMicros(3600 * 1_000_000)
	s := newSchedule(4)
	baseAnchor, err := s.CommittedAnchor()
	if err != nil {
		t.Fatal(err)
	}
	futureAnchor := baseAnchor + 20*24*hour
	correctedAt := baseAnchor + 2*hour
	s.Anchor = StampAt(futureAnchor)

	encodeControl := func(st ControlState) []byte {
		t.Helper()
		b, err := EncodeControlState(st)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	encodeDesc := func(d Descriptor) []byte {
		t.Helper()
		b, err := EncodeDescriptor(d)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}

	old := memState{}
	old.put(t, s, "s")

	paused := s.Clone()
	paused.PausedAt = opt.Some(correctedAt)
	altered := s.Clone()
	altered.Cron = "*/5 * * * *"
	altered.Anchor = StampAt(correctedAt)
	bgPaused := logentry.TablePut{
		Key:   keyspace.ControlStateKey(),
		Value: encodeControl(ControlState{BackgroundPaused: true, BackgroundPausedAtMicros: opt.Some(correctedAt)}),
	}

	cases := []struct {
		name string
		muts []logentry.Mutation
		want []ScheduleLiquidation
	}{
		{
			name: "pause schedule after backward correction",
			muts: []logentry.Mutation{logentry.TablePut{Key: DescriptorKey(4), Value: encodeDesc(paused)}},
			want: []ScheduleLiquidation{{Schedule: 4, OldCron: s.Cron, OldTimeZone: s.TimeZone, OldAnchorMicros: futureAnchor, UpToMicros: correctedAt}},
		},
		{
			name: "alter schedule after backward correction",
			muts: []logentry.Mutation{logentry.TablePut{Key: DescriptorKey(4), Value: encodeDesc(altered)}},
			want: []ScheduleLiquidation{{Schedule: 4, OldCron: s.Cron, OldTimeZone: s.TimeZone, OldAnchorMicros: futureAnchor, UpToMicros: correctedAt}},
		},
		{
			name: "pause background after backward correction",
			muts: []logentry.Mutation{bgPaused},
			want: []ScheduleLiquidation{{Schedule: 4, OldCron: s.Cron, OldTimeZone: s.TimeZone, OldAnchorMicros: futureAnchor, UpToMicros: correctedAt}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ScheduleLiquidations(old.get, old.scan, tc.muts)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("liquidations = %+v, want %+v", got, tc.want)
			}
		})
	}

	// An older right-clock RESUME BACKGROUND later than anchor must not be
	// folded into OldAnchorMicros.
	sEarly := s.Clone()
	sEarly.Anchor = StampAt(baseAnchor)
	oldResume := memState{}
	oldResume.put(t, sEarly, "s")
	oldResume[string(keyspace.ControlStateKey())] = encodeControl(ControlState{
		ScheduleResumeMicros: opt.Some(baseAnchor + hour),
	})
	pausedEarly := sEarly.Clone()
	pausedEarly.PausedAt = opt.Some(correctedAt)
	gotResume, err := ScheduleLiquidations(oldResume.get, oldResume.scan, []logentry.Mutation{
		logentry.TablePut{Key: DescriptorKey(4), Value: encodeDesc(pausedEarly)},
	})
	if err != nil {
		t.Fatal(err)
	}
	wantResume := []ScheduleLiquidation{{Schedule: 4, OldCron: sEarly.Cron, OldTimeZone: sEarly.TimeZone, OldAnchorMicros: baseAnchor, UpToMicros: correctedAt}}
	if !reflect.DeepEqual(gotResume, wantResume) {
		t.Fatalf("resume > anchor liquidations = %+v, want %+v", gotResume, wantResume)
	}
}
