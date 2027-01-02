package streamcheck_test

import (
	"bytes"
	"iter"
	"slices"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/streamcheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

type noopHooks struct {
	stmts map[int][]history.Step
}

func (h noopHooks) CommitStatements(i int) ([]history.Step, []syntax.Statement, error) {
	steps := h.stmts[i]
	parsed := make([]syntax.Statement, len(steps))
	for j, st := range steps {
		p, err := syntax.Parse(st.SQL)
		if err != nil {
			return nil, nil, err
		}
		parsed[j] = p.Statement
	}
	return steps, parsed, nil
}

func (noopHooks) AlterEmits(int, int, checkcore.WantEvent, *syntax.Emit, []history.Value) ([]checkcore.WantEvent, error) {
	return nil, nil
}

func (noopHooks) AlterEventContent(_ logentry.LSN, _ checkcore.StreamEventView, _ []byte, w checkcore.WantEvent) checkcore.WantEvent {
	return w
}

func (noopHooks) CheckEventLimits(logentry.LSN, iter.Seq[checkcore.StreamEventView]) {}

func (noopHooks) DLQInserts(int) ([]checkcore.WantEvent, error) { return nil, nil }

func (noopHooks) EmitCommitCandidates(_ int, _ []int) []logentry.LSN { return nil }

func newTestEventDef(t *testing.T, id ids.ObjectID, layout sqlmodel.TenantLayout, tenanted bool, maxBytes, maxPerTenant uint64) *catalog.Event {
	t.Helper()
	ev := catalog.NewEvent(id)
	if tenanted {
		tenantType := types.NominalOf(types.NominalTarget{
			ID:       ids.ObjectID(layout.Base()),
			Schema:   catalog.PublicName,
			Name:     "h_tenant",
			IsTenant: true,
		}, types.Of(types.String))
		ev.MaxColumnID++
		gCol := catalog.ColumnID(ev.MaxColumnID)
		ev.Columns = append(ev.Columns, catalog.Column{ID: gCol, Name: "g", Type: tenantType})
		ev.TenantKey = opt.Some(catalog.TenantKeySpec{Column: gCol, Type: layout.Base()})
	}
	ev.MaxColumnID++
	ev.Columns = append(ev.Columns, catalog.Column{ID: ev.MaxColumnID, Name: "type", Type: types.Of(types.String)})
	ev.MaxColumnID++
	ev.Columns = append(ev.Columns, catalog.Column{ID: ev.MaxColumnID, Name: "payload", Type: types.Of(types.Bytes)})
	if maxBytes > 0 {
		ev.MaxSize = opt.Some(maxBytes)
	}
	if maxPerTenant > 0 {
		ev.MaxSizePerTenant = opt.Some(maxPerTenant)
	}
	return ev
}

func encodeTestEventRecord(t *testing.T, def *catalog.Event, evID [16]byte, seq ids.StreamSeq, at ids.EpochMicros, tn keyspace.Tenant, typ string, payload []byte) (logentry.StreamEvent, []byte) {
	t.Helper()
	var vals []types.Value
	if def.HasTenant() {
		id, _ := tn.ID()
		vals = append(vals, types.StringValue(id))
	}
	vals = append(vals, types.StringValue(typ), types.BytesValue(string(payload)))
	enc, err := codec.EncodeEventColumns(def.Columns, vals)
	if err != nil {
		t.Fatal(err)
	}
	ev := logentry.StreamEvent{
		EventID:   evID,
		Seq:       seq,
		EmittedAt: at,
		VisibleAt: at,
		Payload:   logentry.NewEventBytes(enc),
	}
	if id, has := tn.ID(); has {
		ev.HasTenant = true
		ev.TenantTypeID = tn.TypeID()
		ev.Tenant = id
	}
	raw, err := logentry.EncodeStreamEvent(ev)
	if err != nil {
		t.Fatal(err)
	}
	return ev, raw
}

func newEventEnv(t *testing.T, layout sqlmodel.TenantLayout, ops []history.Op, stmts map[int][]history.Step, shard ids.ShardID, lsns ...logentry.LSN) (streamcheck.Env, *checkcore.Findings) {
	t.Helper()
	f := checkcore.NewFindings(nil, nil)
	parsed := make([][]syntax.Statement, len(ops))
	for i := range ops {
		for _, st := range stmts[i] {
			p, err := syntax.Parse(st.SQL)
			if err != nil {
				t.Fatal(err)
			}
			parsed[i] = append(parsed[i], p.Statement)
		}
	}
	shardOf := map[logentry.LSN]ids.ShardID{}
	leaderTime := map[logentry.LSN]time.Time{}
	commitOp := map[logentry.LSN]int{}
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	for _, lsn := range lsns {
		shardOf[lsn] = shard
		leaderTime[lsn] = t0.Add(time.Duration(lsn) * time.Second)
	}
	h := &checkcore.HistoryIndex{
		Ops:          ops,
		Statements:   parsed,
		ShardOf:      shardOf,
		LeaderTime:   leaderTime,
		CommitOp:     commitOp,
		LSNs:         lsns,
		TenantLayout: layout,
	}
	return streamcheck.Env{
		History:  h,
		Idem:     &checkcore.IdempotencyIndex{},
		Purges:   &checkcore.PurgeIndex{},
		Model:    noopModel{layout: layout},
		Findings: f,
		Hooks:    noopHooks{stmts: stmts},
	}, f
}

type noopModel struct {
	layout sqlmodel.TenantLayout
}

func (m noopModel) TenantLayout() sqlmodel.TenantLayout             { return m.layout }
func (m noopModel) CatalogClone() *sqlmodel.Catalog                 { return sqlmodel.NewCatalog(m.layout) }
func (noopModel) CatalogAt(logentry.LSN) (*sqlmodel.Catalog, error) { return nil, nil }
func (noopModel) TypeNames() iter.Seq[string]                       { return slices.Values([]string(nil)) }
func (noopModel) TypeByName(string) (catalog.NominalType, bool)     { return catalog.NominalType{}, false }
func (noopModel) TableID(string) (catalog.ObjectID, bool)           { return 0, false }
func (noopModel) TableByID(catalog.ObjectID) (catalog.Table, bool)  { return catalog.Table{}, false }
func (noopModel) LatestTable(string) (catalog.Table, bool)          { return catalog.Table{}, false }
func (noopModel) NamedTableIDs() iter.Seq[catalog.ObjectID] {
	return slices.Values([]catalog.ObjectID(nil))
}
func (noopModel) TableIDs() iter.Seq[catalog.ObjectID]  { return slices.Values([]catalog.ObjectID(nil)) }
func (noopModel) NamedTables(catalog.ObjectID) []string { return nil }
func (noopModel) IDsNamed(string) []catalog.ObjectID    { return nil }
func (noopModel) Linked([]string) []string              { return nil }
func (noopModel) Version(string, logentry.LSN) (checkcore.TableVersionView, bool) {
	return checkcore.TableVersionView{}, false
}
func (noopModel) VersionOf(catalog.ObjectID, logentry.LSN) (checkcore.TableVersionView, bool) {
	return checkcore.TableVersionView{}, false
}
func (noopModel) VersionLSNs(string) iter.Seq[logentry.LSN] {
	return slices.Values([]logentry.LSN(nil))
}
func (noopModel) TenantColumn(string) (string, uint64, bool) { return "", 0, false }
func (noopModel) Renames() []sqlmodel.Rename                 { return nil }
func (noopModel) FwdChunk(string) ([]byte, bool)             { return nil, false }
func (noopModel) Rows(catalog.ObjectID) iter.Seq2[string, uint64] {
	return func(func(string, uint64) bool) {}
}
func (noopModel) RowIDOf(catalog.ObjectID, string) (uint64, bool) { return 0, false }
func (noopModel) HasRow(catalog.ObjectID, string) bool            { return false }
func (noopModel) Changes([]checkcore.Observation, logentry.LSN, logentry.LSN) []logentry.LSN {
	return nil
}
func (noopModel) MatchesWithSource([]checkcore.Observation, func(string) checkcore.Source, logentry.LSN, map[string]checkcore.PageBoundary) (bool, error) {
	return false, nil
}
func (noopModel) Source(logentry.LSN, string) checkcore.Source { return nil }

func TestEventPositionInvariantsAndIndexParity(t *testing.T) {
	layout := sqlmodel.DefaultTenantLayout()
	shard := shardmap.Default().Ranges[0].ShardID
	const evID = ids.ObjectID(901)
	const evName = "el_test"
	def := newTestEventDef(t, evID, layout, true, 0, 0)
	tnA := layout.Keyspace("tenant-a")
	tnB := layout.Keyspace("tenant-b")
	t0 := ids.EpochMicrosOf(time.Date(2026, 6, 1, 12, 0, 1, 0, time.UTC))

	ev1, raw1 := encodeTestEventRecord(t, def, [16]byte{1}, 1, t0, tnA, "e.a", []byte("tag1;a"))
	ev2, raw2 := encodeTestEventRecord(t, def, [16]byte{2}, 2, t0, tnB, "e.b", []byte("tag2;b"))
	seqK1, err := eventkey.EventBySeqKey(evID, tnA, 1)
	if err != nil {
		t.Fatal(err)
	}
	seqV1 := eventkey.EncodeEventBySeqValue(eventkey.EventBySeqValue{Pos: 0, Size: uint32(ev1.Size()), EmittedAt: t0})
	emitK1, err := eventkey.EventByEmittedAtKey(evID, tnA, t0, 1)
	if err != nil {
		t.Fatal(err)
	}
	emitV1 := eventkey.EncodeEventByEmittedAtValue(eventkey.EventByEmittedAtValue{Pos: 0, Size: uint32(ev1.Size())})

	seqK2, err := eventkey.EventBySeqKey(evID, tnB, 2)
	if err != nil {
		t.Fatal(err)
	}
	seqV2 := eventkey.EncodeEventBySeqValue(eventkey.EventBySeqValue{Pos: 1, Size: uint32(ev2.Size()), EmittedAt: t0})
	emitK2, err := eventkey.EventByEmittedAtKey(evID, tnB, t0, 2)
	if err != nil {
		t.Fatal(err)
	}
	emitV2 := eventkey.EncodeEventByEmittedAtValue(eventkey.EventByEmittedAtValue{Pos: 1, Size: uint32(ev2.Size())})

	seedCatalog := func(sc *streamcheck.Checker, env streamcheck.Env) {
		if err := sc.Apply(env, 1, -1, streamcheck.ApplyChanges{
			EventLogs:     map[catalog.ObjectID]*catalog.Event{evID: def},
			EventLogNames: map[string]catalog.ObjectID{evName: evID},
		}); err != nil {
			t.Fatal(err)
		}
	}

	hasViolation := func(f *checkcore.Findings, inv, substr string) bool {
		return slices.ContainsFunc(f.Violations(), func(v history.Violation) bool {
			return v.Invariant == inv && strings.Contains(v.Message, substr)
		})
	}

	t.Run("multi-tenant truncate with pending retirement then completion passes", func(t *testing.T) {
		env, f := newEventEnv(t, layout, nil, nil, shard, 1, 2, 3, 4)
		sc := streamcheck.NewChecker()
		seedCatalog(&sc, env)
		if err := sc.Apply(env, 2, -1, streamcheck.ApplyChanges{
			Events: []logentry.Mutation{
				logentry.StreamAppend{Stream: logentry.StreamID(evID), Position: 0, Events: [][]byte{raw1, raw2}},
			},
			EventEntries: []logentry.Mutation{
				logentry.TablePut{Key: seqK1, Value: seqV1},
				logentry.TablePut{Key: emitK1, Value: emitV1},
				logentry.TablePut{Key: seqK2, Value: seqV2},
				logentry.TablePut{Key: emitK2, Value: emitV2},
				logentry.TablePut{Key: eventkey.EventShardStatsKey(evID), Value: eventkey.EncodeEventShardStats(eventkey.EventShardStats{NextSeq: 3, Count: 2, Bytes: ev1.Size() + ev2.Size()})},
			},
		}); err != nil {
			t.Fatal(err)
		}
		spA, err := eventkey.EventEntrySpan(evID, tnA.Scope())
		if err != nil {
			t.Fatal(err)
		}
		if err := sc.Apply(env, 3, -1, streamcheck.ApplyChanges{
			EventEntries: []logentry.Mutation{
				logentry.TableDeleteRange{Lower: spA.Start, Upper: spA.End},
				logentry.TablePut{Key: eventkey.EventShardStatsKey(evID), Value: eventkey.EncodeEventShardStats(eventkey.EventShardStats{NextSeq: 3, Count: 1, Bytes: ev2.Size()})},
				logentry.TablePut{Key: eventkey.EventDiffPendingKey(evID), Value: eventkey.EncodeEventDiffPending(eventkey.EventDiffPending{})},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if err := sc.Apply(env, 4, -1, streamcheck.ApplyChanges{
			Events: []logentry.Mutation{
				logentry.StreamDelete{Stream: logentry.StreamID(evID), Ranges: []logentry.StreamPosRange{{Start: 0, End: 1}}, Erase: true},
			},
			EventEntries: []logentry.Mutation{
				logentry.TableDelete{Key: eventkey.EventDiffPendingKey(evID)},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if vs := f.Violations(); len(vs) != 0 {
			t.Fatalf("unexpected violations: %+v", vs)
		}
	})

	t.Run("invariant 1 catches EventBySeq pointing to deleted position", func(t *testing.T) {
		env, f := newEventEnv(t, layout, nil, nil, shard, 1, 2, 3)
		sc := streamcheck.NewChecker()
		seedCatalog(&sc, env)
		if err := sc.Apply(env, 2, -1, streamcheck.ApplyChanges{
			Events: []logentry.Mutation{
				logentry.StreamAppend{Stream: logentry.StreamID(evID), Position: 0, Events: [][]byte{raw1}},
			},
			EventEntries: []logentry.Mutation{
				logentry.TablePut{Key: seqK1, Value: seqV1},
				logentry.TablePut{Key: emitK1, Value: emitV1},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if err := sc.Apply(env, 3, -1, streamcheck.ApplyChanges{
			Events: []logentry.Mutation{
				logentry.StreamDelete{Stream: logentry.StreamID(evID), Ranges: []logentry.StreamPosRange{{Start: 0, End: 1}}, Erase: true},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if !hasViolation(f, "TX-2", "EventBySeq") {
			t.Fatalf("violations = %+v, want TX-2 for live EventBySeq on deleted pos", f.Violations())
		}
	})

	t.Run("invariant 2 catches EventExpire missing StreamDelete", func(t *testing.T) {
		env, f := newEventEnv(t, layout, nil, nil, shard, 1, 2, 3)
		sc := streamcheck.NewChecker()
		seedCatalog(&sc, env)
		if err := sc.Apply(env, 2, -1, streamcheck.ApplyChanges{
			Events: []logentry.Mutation{
				logentry.StreamAppend{Stream: logentry.StreamID(evID), Position: 0, Events: [][]byte{raw1}},
			},
			EventEntries: []logentry.Mutation{
				logentry.TablePut{Key: seqK1, Value: seqV1},
				logentry.TablePut{Key: emitK1, Value: emitV1},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if err := sc.Apply(env, 3, -1, streamcheck.ApplyChanges{
			EventEntries: []logentry.Mutation{
				logentry.TableDelete{Key: seqK1},
				logentry.TableDelete{Key: emitK1},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if !hasViolation(f, "TX-2", "without deleting it from the Stream Store in the same entry") {
			t.Fatalf("violations = %+v, want TX-2 for EventExpire missing StreamDelete", f.Violations())
		}
	})

	t.Run("invariant 3 catches range-deleted pos remaining live when EventDiffPendingKey removed", func(t *testing.T) {
		env, f := newEventEnv(t, layout, nil, nil, shard, 1, 2, 3, 4)
		sc := streamcheck.NewChecker()
		seedCatalog(&sc, env)
		if err := sc.Apply(env, 2, -1, streamcheck.ApplyChanges{
			Events: []logentry.Mutation{
				logentry.StreamAppend{Stream: logentry.StreamID(evID), Position: 0, Events: [][]byte{raw1, raw2}},
			},
			EventEntries: []logentry.Mutation{
				logentry.TablePut{Key: seqK1, Value: seqV1},
				logentry.TablePut{Key: emitK1, Value: emitV1},
				logentry.TablePut{Key: seqK2, Value: seqV2},
				logentry.TablePut{Key: emitK2, Value: emitV2},
				logentry.TablePut{Key: eventkey.EventShardStatsKey(evID), Value: eventkey.EncodeEventShardStats(eventkey.EventShardStats{NextSeq: 3, Count: 2, Bytes: ev1.Size() + ev2.Size()})},
			},
		}); err != nil {
			t.Fatal(err)
		}
		spA, err := eventkey.EventEntrySpan(evID, tnA.Scope())
		if err != nil {
			t.Fatal(err)
		}
		if err := sc.Apply(env, 3, -1, streamcheck.ApplyChanges{
			EventEntries: []logentry.Mutation{
				logentry.TableDeleteRange{Lower: spA.Start, Upper: spA.End},
				logentry.TablePut{Key: eventkey.EventShardStatsKey(evID), Value: eventkey.EncodeEventShardStats(eventkey.EventShardStats{NextSeq: 3, Count: 1, Bytes: ev2.Size()})},
				logentry.TablePut{Key: eventkey.EventDiffPendingKey(evID), Value: eventkey.EncodeEventDiffPending(eventkey.EventDiffPending{})},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if err := sc.Apply(env, 4, -1, streamcheck.ApplyChanges{
			EventEntries: []logentry.Mutation{
				logentry.TableDelete{Key: eventkey.EventDiffPendingKey(evID)},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if !hasViolation(f, "TX-2", "removes EventDiffPendingKey") {
			t.Fatalf("violations = %+v, want TX-2 for unretired pos when EventDiffPendingKey removed", f.Violations())
		}
	})

	t.Run("EventBySeq and EventByEmittedAt divergence rejected", func(t *testing.T) {
		env, f := newEventEnv(t, layout, nil, nil, shard, 1, 2)
		sc := streamcheck.NewChecker()
		seedCatalog(&sc, env)
		if err := sc.Apply(env, 2, -1, streamcheck.ApplyChanges{
			Events: []logentry.Mutation{
				logentry.StreamAppend{Stream: logentry.StreamID(evID), Position: 0, Events: [][]byte{raw1}},
			},
			EventEntries: []logentry.Mutation{
				logentry.TablePut{Key: seqK1, Value: seqV1},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if !hasViolation(f, "TX-2", "without matching EventByEmittedAt") {
			t.Fatalf("violations = %+v, want TX-2 for EventBySeq/EventByEmittedAt divergence", f.Violations())
		}
	})

	t.Run("max_bytes violation reported as EV-9", func(t *testing.T) {
		smallDef := newTestEventDef(t, evID, layout, true, 10, 0)
		env, f := newEventEnv(t, layout, nil, nil, shard, 1, 2)
		sc := streamcheck.NewChecker()
		if err := sc.Apply(env, 1, -1, streamcheck.ApplyChanges{
			EventLogs:     map[catalog.ObjectID]*catalog.Event{evID: smallDef},
			EventLogNames: map[string]catalog.ObjectID{evName: evID},
		}); err != nil {
			t.Fatal(err)
		}
		if err := sc.Apply(env, 2, -1, streamcheck.ApplyChanges{
			Events: []logentry.Mutation{
				logentry.StreamAppend{Stream: logentry.StreamID(evID), Position: 0, Events: [][]byte{raw1}},
			},
			EventEntries: []logentry.Mutation{
				logentry.TablePut{Key: seqK1, Value: seqV1},
				logentry.TablePut{Key: emitK1, Value: emitV1},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if !hasViolation(f, "EV-9", "max_bytes") {
			t.Fatalf("violations = %+v, want EV-9 for max_bytes overflow", f.Violations())
		}
	})

	t.Run("crash-truncated history without EndRequestEvent does not panic", func(t *testing.T) {
		readSQL := "SELECT * FROM " + evName + " ORDER BY _seq"
		op := history.Op{
			ID:      0,
			Invoked: 0,
			Ended:   -1,
			Outcome: history.Unknown,
			Request: &history.Request{
				Life:   0,
				Tenant: opt.Some("tenant-a"),
				Body:   history.QueryRequest{Step: history.Step{SQL: readSQL}},
			},
		}
		env, f := newEventEnv(t, layout, []history.Op{op}, map[int][]history.Step{0: {{SQL: readSQL}}}, shard, 1, 2)
		sc := streamcheck.NewChecker()
		seedCatalog(&sc, env)
		if err := sc.Apply(env, 2, -1, streamcheck.ApplyChanges{
			Events: []logentry.Mutation{
				logentry.StreamAppend{Stream: logentry.StreamID(evID), Position: 0, Events: [][]byte{raw1}},
			},
			EventEntries: []logentry.Mutation{
				logentry.TablePut{Key: seqK1, Value: seqV1},
				logentry.TablePut{Key: emitK1, Value: emitV1},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if err := sc.CheckReads(env); err != nil {
			t.Fatal(err)
		}
		if err := sc.CheckEmitResults(env); err != nil {
			t.Fatal(err)
		}
		if vs := f.Violations(); len(vs) != 0 {
			t.Fatalf("unexpected violations on truncated crash history: %+v", vs)
		}
	})

	t.Run("ReadLogEvents decodes EVENT result without _visible_at", func(t *testing.T) {
		uid := [16]byte{1}
		res := history.StepResult{
			Columns: []history.Column{
				{Name: "_event_id"}, {Name: "_seq"}, {Name: "_emitted_at"}, {Name: "_headers"}, {Name: "_caused_by"},
				{Name: "g"}, {Name: "type"}, {Name: "payload"},
			},
			Rows: [][]history.Value{{
				history.UUIDValue(uuid.UUID(uid).String()),
				history.Uint64Value(1),
				history.TimestampValue(t0.Time().Unix(), int32(t0.Time().Nanosecond())),
				{Map: &[]history.MapEntry{}},
				history.ArrayValue(),
				history.StringValue("tenant-a"),
				history.StringValue("e.a"),
				history.BytesValue([]byte("tag1;a")),
			}},
		}
		evs, err := streamcheck.ReadLogEvents(res, sqlmodel.EventTable(evID, sqlmodel.EventLogSchema(def)))
		if err != nil {
			t.Fatalf("ReadLogEvents: %v", err)
		}
		if len(evs) != 1 || evs[0].Seq != 1 || !bytes.Equal([]byte("tag1;a"), []byte("tag1;a")) {
			t.Fatalf("ReadLogEvents = %+v", evs)
		}
	})
}
