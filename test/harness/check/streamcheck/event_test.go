package streamcheck_test

import (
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
	cands map[int][]logentry.LSN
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

func (h noopHooks) EmitCommitCandidates(i int, _ []int) []logentry.LSN {
	return h.cands[i]
}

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
		Committed:    map[int][]logentry.LSN{},
		LSNs:         lsns,
		TenantLayout: layout,
	}
	return streamcheck.Env{
		History:  h,
		Idem:     &checkcore.IdempotencyIndex{Marker: make([]int64, len(ops))},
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

func emitStep(name, typ, payload string) history.Step {
	return history.Step{
		SQL:    "EMIT INTO " + name + " (type, payload) VALUES ($p1, $p2)",
		Params: []history.Value{history.StringValue(typ), history.BytesValue([]byte(payload))},
	}
}

func eventIndexMuts(t *testing.T, evID ids.ObjectID, tn keyspace.Tenant, seq ids.StreamSeq, pos ids.StreamPos, size uint32, atSeq, atEmit ids.EpochMicros) []logentry.Mutation {
	t.Helper()
	sk, err := eventkey.EventBySeqKey(evID, tn, seq)
	if err != nil {
		t.Fatal(err)
	}
	ek, err := eventkey.EventByEmittedAtKey(evID, tn, atEmit, seq)
	if err != nil {
		t.Fatal(err)
	}
	return []logentry.Mutation{
		logentry.TablePut{Key: sk, Value: eventkey.EncodeEventBySeqValue(eventkey.EventBySeqValue{Pos: pos, Size: size, EmittedAt: atSeq})},
		logentry.TablePut{Key: ek, Value: eventkey.EncodeEventByEmittedAtValue(eventkey.EventByEmittedAtValue{Pos: pos, Size: size})},
	}
}

func hasEvViolation(f *checkcore.Findings, inv, substr string) bool {
	return slices.ContainsFunc(f.Violations(), func(v history.Violation) bool {
		return v.Invariant == inv && strings.Contains(v.Message, substr)
	})
}

func TestEventPositionInvariantsAndIndexParity(t *testing.T) {
	layout := sqlmodel.DefaultTenantLayout()
	shard := shardmap.Default().Ranges[0].ShardID
	const evID = ids.ObjectID(901)
	const otherEvID = ids.ObjectID(902)
	const evName = "el_test"
	const otherEvName = "el_other"
	def := newTestEventDef(t, evID, layout, true, 0, 0)
	otherDef := newTestEventDef(t, otherEvID, layout, true, 0, 0)
	tnA := layout.Keyspace("tenant-a")
	tnB := layout.Keyspace("tenant-b")
	tBase := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	t0 := ids.EpochMicrosOf(tBase.Add(2 * time.Second))
	t2 := ids.EpochMicrosOf(tBase.Add(3 * time.Second))

	ev1, raw1 := encodeTestEventRecord(t, def, [16]byte{1}, 1, t0, tnA, "e.a", []byte("tag1;a"))
	ev2, raw2 := encodeTestEventRecord(t, def, [16]byte{2}, 2, t2, tnB, "e.b", []byte("tag2;b"))
	idx1 := eventIndexMuts(t, evID, tnA, 1, 0, uint32(ev1.Size()), t0, t0)
	idx2 := eventIndexMuts(t, evID, tnB, 2, 1, uint32(ev2.Size()), t2, t2)
	seqK1, emitK1 := idx1[0].(logentry.TablePut).Key, idx1[1].(logentry.TablePut).Key

	seedCatalog := func(sc *streamcheck.Checker, env streamcheck.Env) {
		if err := sc.Apply(env, 1, -1, streamcheck.ApplyChanges{
			EventLogs:     map[catalog.ObjectID]*catalog.Event{evID: def, otherEvID: otherDef},
			EventLogNames: map[string]catalog.ObjectID{evName: evID, otherEvName: otherEvID},
		}); err != nil {
			t.Fatal(err)
		}
	}

	batchOp := func(tn string, steps ...history.Step) (history.Op, []history.Step) {
		return history.Op{
			ID: 0, Ended: 1, Outcome: history.OK,
			Request: &history.Request{Tenant: opt.Some(tn), Body: history.ExecuteTxRequest{Steps: steps}},
		}, steps
	}

	emitPairOps := func() ([]history.Op, map[int][]history.Step) {
		op0, s0 := batchOp("tenant-a", emitStep(evName, "e.a", "tag1;a"))
		op1, s1 := batchOp("tenant-b", emitStep(evName, "e.b", "tag2;b"))
		op1.ID = 1
		return []history.Op{op0, op1}, map[int][]history.Step{0: s0, 1: s1}
	}

	seedOneEmit := func(sc *streamcheck.Checker, env streamcheck.Env) {
		if err := sc.Apply(env, 2, 0, streamcheck.ApplyChanges{
			Events:       []logentry.Mutation{logentry.StreamAppend{Stream: logentry.StreamID(evID), Position: 0, Events: [][]byte{raw1}}},
			EventEntries: idx1,
		}); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("multi-tenant truncate with pending retirement then completion passes", func(t *testing.T) {
		ops, stmts := emitPairOps()
		env, f := newEventEnv(t, layout, ops, stmts, shard, 1, 2, 3, 4, 5)
		sc := streamcheck.NewChecker()
		seedCatalog(&sc, env)
		seedOneEmit(&sc, env)
		if err := sc.Apply(env, 3, 1, streamcheck.ApplyChanges{
			Events:       []logentry.Mutation{logentry.StreamAppend{Stream: logentry.StreamID(evID), Position: 1, Events: [][]byte{raw2}}},
			EventEntries: append(slices.Clone(idx2), logentry.TablePut{Key: eventkey.EventShardStatsKey(evID), Value: eventkey.EncodeEventShardStats(eventkey.EventShardStats{NextSeq: 3, Count: 2, Bytes: ev1.Size() + ev2.Size()})}),
		}); err != nil {
			t.Fatal(err)
		}
		spA, err := eventkey.EventEntrySpan(evID, tnA.Scope())
		if err != nil {
			t.Fatal(err)
		}
		if err := sc.Apply(env, 4, -1, streamcheck.ApplyChanges{
			EventEntries: []logentry.Mutation{
				logentry.TableDeleteRange{Lower: spA.Start, Upper: spA.End},
				logentry.TablePut{Key: eventkey.EventShardStatsKey(evID), Value: eventkey.EncodeEventShardStats(eventkey.EventShardStats{NextSeq: 3, Count: 1, Bytes: ev2.Size()})},
				logentry.TablePut{Key: eventkey.EventDiffPendingKey(evID), Value: eventkey.EncodeEventDiffPending(eventkey.EventDiffPending{})},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if err := sc.Apply(env, 5, -1, streamcheck.ApplyChanges{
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

	t.Run("autonomous EVENT StreamAppend without batch reports TX-2", func(t *testing.T) {
		env, f := newEventEnv(t, layout, nil, nil, shard, 1, 2)
		sc := streamcheck.NewChecker()
		seedCatalog(&sc, env)
		if err := sc.Apply(env, 2, -1, streamcheck.ApplyChanges{
			Events:       []logentry.Mutation{logentry.StreamAppend{Stream: logentry.StreamID(evID), Position: 0, Events: [][]byte{raw1}}},
			EventEntries: idx1,
		}); err != nil {
			t.Fatal(err)
		}
		if !hasEvViolation(f, "TX-2", "has no batch, and appends") {
			t.Fatalf("violations = %+v, want TX-2 for autonomous EVENT append", f.Violations())
		}
	})

	t.Run("invariant 1 catches EventBySeq pointing to deleted position", func(t *testing.T) {
		op0, s0 := batchOp("tenant-a", emitStep(evName, "e.a", "tag1;a"))
		env, f := newEventEnv(t, layout, []history.Op{op0}, map[int][]history.Step{0: s0}, shard, 1, 2, 3)
		sc := streamcheck.NewChecker()
		seedCatalog(&sc, env)
		seedOneEmit(&sc, env)
		if err := sc.Apply(env, 3, -1, streamcheck.ApplyChanges{
			Events: []logentry.Mutation{
				logentry.StreamDelete{Stream: logentry.StreamID(evID), Ranges: []logentry.StreamPosRange{{Start: 0, End: 1}}, Erase: true},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if !hasEvViolation(f, "TX-2", "EventBySeq") {
			t.Fatalf("violations = %+v, want TX-2 for live EventBySeq on deleted pos", f.Violations())
		}
	})

	t.Run("invariant 2 catches EventExpire missing StreamDelete", func(t *testing.T) {
		op0, s0 := batchOp("tenant-a", emitStep(evName, "e.a", "tag1;a"))
		env, f := newEventEnv(t, layout, []history.Op{op0}, map[int][]history.Step{0: s0}, shard, 1, 2, 3)
		sc := streamcheck.NewChecker()
		seedCatalog(&sc, env)
		seedOneEmit(&sc, env)
		if err := sc.Apply(env, 3, -1, streamcheck.ApplyChanges{
			EventEntries: []logentry.Mutation{
				logentry.TableDelete{Key: seqK1},
				logentry.TableDelete{Key: emitK1},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if !hasEvViolation(f, "TX-2", "without deleting it from the Stream Store in the same entry") {
			t.Fatalf("violations = %+v, want TX-2 for EventExpire missing StreamDelete", f.Violations())
		}
	})

	t.Run("invariant 3 catches range-deleted pos remaining live when EventDiffPendingKey removed", func(t *testing.T) {
		ops, stmts := emitPairOps()
		env, f := newEventEnv(t, layout, ops, stmts, shard, 1, 2, 3, 4, 5)
		sc := streamcheck.NewChecker()
		seedCatalog(&sc, env)
		seedOneEmit(&sc, env)
		if err := sc.Apply(env, 3, 1, streamcheck.ApplyChanges{
			Events:       []logentry.Mutation{logentry.StreamAppend{Stream: logentry.StreamID(evID), Position: 1, Events: [][]byte{raw2}}},
			EventEntries: append(slices.Clone(idx2), logentry.TablePut{Key: eventkey.EventShardStatsKey(evID), Value: eventkey.EncodeEventShardStats(eventkey.EventShardStats{NextSeq: 3, Count: 2, Bytes: ev1.Size() + ev2.Size()})}),
		}); err != nil {
			t.Fatal(err)
		}
		spA, err := eventkey.EventEntrySpan(evID, tnA.Scope())
		if err != nil {
			t.Fatal(err)
		}
		if err := sc.Apply(env, 4, -1, streamcheck.ApplyChanges{
			EventEntries: []logentry.Mutation{
				logentry.TableDeleteRange{Lower: spA.Start, Upper: spA.End},
				logentry.TablePut{Key: eventkey.EventShardStatsKey(evID), Value: eventkey.EncodeEventShardStats(eventkey.EventShardStats{NextSeq: 3, Count: 1, Bytes: ev2.Size()})},
				logentry.TablePut{Key: eventkey.EventDiffPendingKey(evID), Value: eventkey.EncodeEventDiffPending(eventkey.EventDiffPending{})},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if err := sc.Apply(env, 5, -1, streamcheck.ApplyChanges{
			EventEntries: []logentry.Mutation{
				logentry.TableDelete{Key: eventkey.EventDiffPendingKey(evID)},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if !hasEvViolation(f, "TX-2", "removes EventDiffPendingKey") {
			t.Fatalf("violations = %+v, want TX-2 for unretired pos when EventDiffPendingKey removed", f.Violations())
		}
	})

	t.Run("invariant 3 catches shardStats count 0 leaving range-deleted pos live", func(t *testing.T) {
		op0, s0 := batchOp("tenant-a", emitStep(evName, "e.a", "tag1;a"))
		env, f := newEventEnv(t, layout, []history.Op{op0}, map[int][]history.Step{0: s0}, shard, 1, 2, 3)
		sc := streamcheck.NewChecker()
		seedCatalog(&sc, env)
		seedOneEmit(&sc, env)
		spA, err := eventkey.EventEntrySpan(evID, tnA.Scope())
		if err != nil {
			t.Fatal(err)
		}
		if err := sc.Apply(env, 3, -1, streamcheck.ApplyChanges{
			EventEntries: []logentry.Mutation{
				logentry.TableDeleteRange{Lower: spA.Start, Upper: spA.End},
				logentry.TablePut{Key: eventkey.EventShardStatsKey(evID), Value: eventkey.EncodeEventShardStats(eventkey.EventShardStats{NextSeq: 2, Count: 0, Bytes: 0})},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if !hasEvViolation(f, "TX-2", "to count 0 but leaves range-deleted position") {
			t.Fatalf("violations = %+v, want TX-2 for count 0 leaving range-deleted pos live", f.Violations())
		}
	})

	t.Run("EventBySeq and EventByEmittedAt put and delete parity", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			put  []logentry.Mutation
			del  []logentry.Mutation
			want string
		}{
			{"EventBySeq without EventByEmittedAt", idx1[:1], nil, "without matching EventByEmittedAt"},
			{"EventByEmittedAt without EventBySeq", idx1[1:], nil, "without matching EventBySeq"},
			{"delete EventBySeq without EventByEmittedAt", idx1, []logentry.Mutation{logentry.TableDelete{Key: seqK1}}, "without matching EventByEmittedAt"},
			{"delete EventByEmittedAt without EventBySeq", idx1, []logentry.Mutation{logentry.TableDelete{Key: emitK1}}, "without matching EventBySeq"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				op0, s0 := batchOp("tenant-a", emitStep(evName, "e.a", "tag1;a"))
				env, f := newEventEnv(t, layout, []history.Op{op0}, map[int][]history.Step{0: s0}, shard, 1, 2, 3)
				sc := streamcheck.NewChecker()
				seedCatalog(&sc, env)
				if err := sc.Apply(env, 2, 0, streamcheck.ApplyChanges{
					Events:       []logentry.Mutation{logentry.StreamAppend{Stream: logentry.StreamID(evID), Position: 0, Events: [][]byte{raw1}}},
					EventEntries: tc.put,
				}); err != nil {
					t.Fatal(err)
				}
				if tc.del != nil {
					if err := sc.Apply(env, 3, -1, streamcheck.ApplyChanges{
						Events:       []logentry.Mutation{logentry.StreamDelete{Stream: logentry.StreamID(evID), Ranges: []logentry.StreamPosRange{{Start: 0, End: 1}}, Erase: true}},
						EventEntries: tc.del,
					}); err != nil {
						t.Fatal(err)
					}
				}
				if !hasEvViolation(f, "TX-2", tc.want) {
					t.Fatalf("violations = %+v, want TX-2 containing %q", f.Violations(), tc.want)
				}
			})
		}
	})

	t.Run("index record parity checks tenant, emitted_at, seq, and size", func(t *testing.T) {
		skew := ids.EpochMicros(3600 * 1_000_000)
		for _, tc := range []struct {
			name string
			maxB uint64
			muts []logentry.Mutation
			inv  string
			want string
		}{
			{"other tenant", 0, eventIndexMuts(t, evID, tnB, 1, 0, uint32(ev1.Size()), t0, t0), "TN-1", "tenant-b"},
			{"emitted_at skew", 0, eventIndexMuts(t, evID, tnA, 1, 0, uint32(ev1.Size()), t0-skew, t0+skew), "TX-2", "emitted_at"},
			{"seq mismatch", 0, eventIndexMuts(t, evID, tnA, 9, 0, uint32(ev1.Size()), t0, t0), "EV-1", "seq 9"},
			{"size underreported", 10, eventIndexMuts(t, evID, tnA, 1, 0, 1, t0, t0), "EV-9", "max_bytes"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				op0, s0 := batchOp("tenant-a", emitStep(evName, "e.a", "tag1;a"))
				env, f := newEventEnv(t, layout, []history.Op{op0}, map[int][]history.Step{0: s0}, shard, 1, 2)
				sc := streamcheck.NewChecker()
				evDef := newTestEventDef(t, evID, layout, true, tc.maxB, 0)
				if err := sc.Apply(env, 1, -1, streamcheck.ApplyChanges{
					EventLogs:     map[catalog.ObjectID]*catalog.Event{evID: evDef},
					EventLogNames: map[string]catalog.ObjectID{evName: evID},
				}); err != nil {
					t.Fatal(err)
				}
				if err := sc.Apply(env, 2, 0, streamcheck.ApplyChanges{
					Events:       []logentry.Mutation{logentry.StreamAppend{Stream: logentry.StreamID(evID), Position: 0, Events: [][]byte{raw1}}},
					EventEntries: tc.muts,
				}); err != nil {
					t.Fatal(err)
				}
				if !hasEvViolation(f, tc.inv, tc.want) {
					t.Fatalf("violations = %+v, want %s containing %q", f.Violations(), tc.inv, tc.want)
				}
				if tc.name == "size underreported" && !hasEvViolation(f, "TX-2", "size 1") {
					t.Fatalf("violations = %+v, also want TX-2 for underreported size", f.Violations())
				}
			})
		}
	})

	t.Run("max_bytes and max_bytes_per_tenant violations reported as EV-9", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			maxB, maxPT uint64
			want        string
		}{
			{"max_bytes", 10, 0, "max_bytes of 10"},
			{"max_bytes_per_tenant", 0, 10, "max_bytes_per_tenant of 10"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				smallDef := newTestEventDef(t, evID, layout, true, tc.maxB, tc.maxPT)
				op0, s0 := batchOp("tenant-a", emitStep(evName, "e.a", "tag1;a"))
				env, f := newEventEnv(t, layout, []history.Op{op0}, map[int][]history.Step{0: s0}, shard, 1, 2)
				sc := streamcheck.NewChecker()
				if err := sc.Apply(env, 1, -1, streamcheck.ApplyChanges{
					EventLogs:     map[catalog.ObjectID]*catalog.Event{evID: smallDef},
					EventLogNames: map[string]catalog.ObjectID{evName: evID},
				}); err != nil {
					t.Fatal(err)
				}
				seedOneEmit(&sc, env)
				if !hasEvViolation(f, "EV-9", tc.want) {
					t.Fatalf("violations = %+v, want EV-9 containing %q", f.Violations(), tc.want)
				}
			})
		}
	})

	t.Run("ALTER EVENT lowering max_bytes then expire has 0 violations", func(t *testing.T) {
		op0, s0 := batchOp("tenant-a", emitStep(evName, "e.a", "tag1;a"))
		op1, s1 := batchOp("tenant-a", emitStep(evName, "e.a", "tag2;b"))
		op1.ID = 1
		e2, r2 := encodeTestEventRecord(t, def, [16]byte{42}, 2, t2, tnA, "e.a", []byte("tag2;b"))
		env, f := newEventEnv(t, layout, []history.Op{op0, op1}, map[int][]history.Step{0: s0, 1: s1}, shard, 1, 2, 3, 4, 5)
		sc := streamcheck.NewChecker()
		highDef := newTestEventDef(t, evID, layout, true, 100000, 0)
		if err := sc.Apply(env, 1, -1, streamcheck.ApplyChanges{
			EventLogs:     map[catalog.ObjectID]*catalog.Event{evID: highDef},
			EventLogNames: map[string]catalog.ObjectID{evName: evID},
		}); err != nil {
			t.Fatal(err)
		}
		seedOneEmit(&sc, env)
		if err := sc.Apply(env, 3, 1, streamcheck.ApplyChanges{
			Events:       []logentry.Mutation{logentry.StreamAppend{Stream: logentry.StreamID(evID), Position: 1, Events: [][]byte{r2}}},
			EventEntries: eventIndexMuts(t, evID, tnA, 2, 1, uint32(e2.Size()), t2, t2),
		}); err != nil {
			t.Fatal(err)
		}
		lowDef := newTestEventDef(t, evID, layout, true, 10, 0)
		if err := sc.Apply(env, 4, -1, streamcheck.ApplyChanges{
			EventLogs: map[catalog.ObjectID]*catalog.Event{evID: lowDef},
		}); err != nil {
			t.Fatal(err)
		}
		// Expire only the first event so remaining held bytes stay above lowered max_bytes (10).
		if err := sc.Apply(env, 5, -1, streamcheck.ApplyChanges{
			Events: []logentry.Mutation{
				logentry.StreamDelete{Stream: logentry.StreamID(evID), Ranges: []logentry.StreamPosRange{{Start: 0, End: 1}}, Erase: true},
			},
			EventEntries: []logentry.Mutation{
				logentry.TableDelete{Key: seqK1},
				logentry.TableDelete{Key: emitK1},
			},
		}); err != nil {
			t.Fatal(err)
		}
		if vs := f.Violations(); len(vs) != 0 {
			t.Fatalf("unexpected violations: %+v", vs)
		}
	})

	t.Run("append without index and truncate ordering parity", func(t *testing.T) {
		t.Run("append without index and no truncate reports TX-2", func(t *testing.T) {
			op0, s0 := batchOp("tenant-a", emitStep(evName, "e.a", "tag1;a"))
			env, f := newEventEnv(t, layout, []history.Op{op0}, map[int][]history.Step{0: s0}, shard, 1, 2)
			sc := streamcheck.NewChecker()
			seedCatalog(&sc, env)
			if err := sc.Apply(env, 2, 0, streamcheck.ApplyChanges{
				Events: []logentry.Mutation{logentry.StreamAppend{Stream: logentry.StreamID(evID), Position: 0, Events: [][]byte{raw1}}},
			}); err != nil {
				t.Fatal(err)
			}
			if !hasEvViolation(f, "TX-2", "without writing EventBySeq") {
				t.Fatalf("violations = %+v, want TX-2 for missing EventBySeq", f.Violations())
			}
		})

		t.Run("TRUNCATE other then EMIT missing EventBySeq reports TX-2", func(t *testing.T) {
			op0, s0 := batchOp("tenant-a", history.Step{SQL: "TRUNCATE EVENT " + otherEvName}, emitStep(evName, "e.a", "tag1;a"))
			env, f := newEventEnv(t, layout, []history.Op{op0}, map[int][]history.Step{0: s0}, shard, 1, 2)
			sc := streamcheck.NewChecker()
			seedCatalog(&sc, env)
			spOther, err := eventkey.EventEntrySpan(otherEvID, tnA.Scope())
			if err != nil {
				t.Fatal(err)
			}
			if err := sc.Apply(env, 2, 0, streamcheck.ApplyChanges{
				Events: []logentry.Mutation{logentry.StreamAppend{Stream: logentry.StreamID(evID), Position: 0, Events: [][]byte{raw1}}},
				EventEntries: []logentry.Mutation{
					logentry.TableDeleteRange{Lower: spOther.Start, Upper: spOther.End},
				},
			}); err != nil {
				t.Fatal(err)
			}
			if !hasEvViolation(f, "TX-2", "without writing EventBySeq") {
				t.Fatalf("violations = %+v, want TX-2 for missing EventBySeq after TRUNCATE other", f.Violations())
			}
		})

		t.Run("TRUNCATE same then EMIT missing EventBySeq reports TX-2", func(t *testing.T) {
			op0, s0 := batchOp("tenant-a", emitStep(evName, "e.a", "old"))
			op1, s1 := batchOp("tenant-a", history.Step{SQL: "TRUNCATE EVENT " + evName}, emitStep(evName, "e.a", "new"))
			op1.ID = 1
			_, rOld := encodeTestEventRecord(t, def, [16]byte{11}, 1, t0, tnA, "e.a", []byte("old"))
			_, rNew := encodeTestEventRecord(t, def, [16]byte{12}, 2, t2, tnA, "e.a", []byte("new"))
			env, f := newEventEnv(t, layout, []history.Op{op0, op1}, map[int][]history.Step{0: s0, 1: s1}, shard, 1, 2, 3)
			sc := streamcheck.NewChecker()
			seedCatalog(&sc, env)
			if err := sc.Apply(env, 2, 0, streamcheck.ApplyChanges{
				Events:       []logentry.Mutation{logentry.StreamAppend{Stream: logentry.StreamID(evID), Position: 0, Events: [][]byte{rOld}}},
				EventEntries: eventIndexMuts(t, evID, tnA, 1, 0, uint32(ev1.Size()), t0, t0),
			}); err != nil {
				t.Fatal(err)
			}
			sp, err := eventkey.EventEntrySpan(evID, tnA.Scope())
			if err != nil {
				t.Fatal(err)
			}
			if err := sc.Apply(env, 3, 1, streamcheck.ApplyChanges{
				Events: []logentry.Mutation{logentry.StreamAppend{Stream: logentry.StreamID(evID), Position: 1, Events: [][]byte{rNew}}},
				EventEntries: []logentry.Mutation{
					logentry.TableDeleteRange{Lower: sp.Start, Upper: sp.End},
					logentry.TablePut{Key: eventkey.EventDiffPendingKey(evID), Value: eventkey.EncodeEventDiffPending(eventkey.EventDiffPending{})},
				},
			}); err != nil {
				t.Fatal(err)
			}
			if !hasEvViolation(f, "TX-2", "without writing EventBySeq") {
				t.Fatalf("violations = %+v, want TX-2 for TRUNCATE->EMIT missing EventBySeq", f.Violations())
			}
		})

		t.Run("EMIT before TRUNCATE omitting EventBySeq passes and leaving EventBySeq fails", func(t *testing.T) {
			op0, s0 := batchOp("tenant-a", emitStep(evName, "e.a", "tag1;a"), history.Step{SQL: "TRUNCATE EVENT " + evName})
			envOK, fOK := newEventEnv(t, layout, []history.Op{op0}, map[int][]history.Step{0: s0}, shard, 1, 2)
			scOK := streamcheck.NewChecker()
			seedCatalog(&scOK, envOK)
			sp, err := eventkey.EventEntrySpan(evID, tnA.Scope())
			if err != nil {
				t.Fatal(err)
			}
			if err := scOK.Apply(envOK, 2, 0, streamcheck.ApplyChanges{
				Events:       []logentry.Mutation{logentry.StreamAppend{Stream: logentry.StreamID(evID), Position: 0, Events: [][]byte{raw1}}},
				EventEntries: []logentry.Mutation{logentry.TableDeleteRange{Lower: sp.Start, Upper: sp.End}},
			}); err != nil {
				t.Fatal(err)
			}
			if vs := fOK.Violations(); len(vs) != 0 {
				t.Fatalf("unexpected violations on EMIT->TRUNCATE omitting EventBySeq: %+v", vs)
			}

			envBad, fBad := newEventEnv(t, layout, []history.Op{op0}, map[int][]history.Step{0: s0}, shard, 1, 2)
			scBad := streamcheck.NewChecker()
			seedCatalog(&scBad, envBad)
			if err := scBad.Apply(envBad, 2, 0, streamcheck.ApplyChanges{
				Events:       []logentry.Mutation{logentry.StreamAppend{Stream: logentry.StreamID(evID), Position: 0, Events: [][]byte{raw1}}},
				EventEntries: idx1, // kept live after TRUNCATE
			}); err != nil {
				t.Fatal(err)
			}
			if !hasEvViolation(fBad, "TX-2", "before the statement 1, which deletes the events") {
				t.Fatalf("violations = %+v, want TX-2 for live event emitted before TRUNCATE", fBad.Violations())
			}
		})
	})

	t.Run("EMIT SELECT enforces TN-1 and preserves sibling VALUES matching", func(t *testing.T) {
		emitSel := history.Step{SQL: "EMIT INTO " + evName + " (type, payload) SELECT 'e.a', CAST(w AS BYTES) FROM t0 WHERE k = 1"}
		t.Run("cross-tenant EMIT SELECT triggers TN-1", func(t *testing.T) {
			op0, s0 := batchOp("tenant-a", emitSel)
			env, f := newEventEnv(t, layout, []history.Op{op0}, map[int][]history.Step{0: s0}, shard, 1, 2)
			sc := streamcheck.NewChecker()
			seedCatalog(&sc, env)
			evB, rawB := encodeTestEventRecord(t, def, [16]byte{21}, 1, t0, tnB, "e.a", []byte("s"))
			if err := sc.Apply(env, 2, 0, streamcheck.ApplyChanges{
				Events:       []logentry.Mutation{logentry.StreamAppend{Stream: logentry.StreamID(evID), Position: 0, Events: [][]byte{rawB}}},
				EventEntries: eventIndexMuts(t, evID, tnB, 1, 0, uint32(evB.Size()), t0, t0),
			}); err != nil {
				t.Fatal(err)
			}
			if !hasEvViolation(f, "TN-1", "tenant-b") {
				t.Fatalf("violations = %+v, want TN-1 for cross-tenant EMIT SELECT", f.Violations())
			}
		})

		t.Run("mixed VALUES and SELECT into same EVENT passes", func(t *testing.T) {
			op0, s0 := batchOp("tenant-a", emitStep(evName, "e.a", "v"), emitSel)
			env, f := newEventEnv(t, layout, []history.Op{op0}, map[int][]history.Step{0: s0}, shard, 1, 2)
			sc := streamcheck.NewChecker()
			seedCatalog(&sc, env)
			eV, rV := encodeTestEventRecord(t, def, [16]byte{31}, 1, t0, tnA, "e.a", []byte("v"))
			eS, rS := encodeTestEventRecord(t, def, [16]byte{32}, 2, t0, tnA, "e.a", []byte("s"))
			if err := sc.Apply(env, 2, 0, streamcheck.ApplyChanges{
				Events:       []logentry.Mutation{logentry.StreamAppend{Stream: logentry.StreamID(evID), Position: 0, Events: [][]byte{rV, rS}}},
				EventEntries: append(eventIndexMuts(t, evID, tnA, 1, 0, uint32(eV.Size()), t0, t0), eventIndexMuts(t, evID, tnA, 2, 1, uint32(eS.Size()), t0, t0)...),
			}); err != nil {
				t.Fatal(err)
			}
			if vs := f.Violations(); len(vs) != 0 {
				t.Fatalf("unexpected violations on mixed VALUES+SELECT: %+v", vs)
			}
		})
	})

	t.Run("RETURNING checks row count and user column values", func(t *testing.T) {
		for name, rows := range map[string][][]history.Value{
			"dropped row":   nil,
			"wrong payload": {{history.BytesValue([]byte("WRONG"))}},
		} {
			t.Run(name, func(t *testing.T) {
				st := emitStep(evName, "e.a", "tag1;a")
				st.SQL += " RETURNING payload"
				op0, s0 := batchOp("tenant-a", st)
				op0.Response = &history.Response{Results: []history.StepResult{{Columns: []history.Column{{Name: "payload"}}, Rows: rows}}}
				env, f := newEventEnv(t, layout, []history.Op{op0}, map[int][]history.Step{0: s0}, shard, 1, 2)
				env.Hooks = noopHooks{stmts: map[int][]history.Step{0: s0}, cands: map[int][]logentry.LSN{0: {2}}}
				sc := streamcheck.NewChecker()
				seedCatalog(&sc, env)
				seedOneEmit(&sc, env)
				if err := sc.CheckEmitResults(env); err != nil {
					t.Fatal(err)
				}
				if !hasEvViolation(f, "EV-1", "EVENT") {
					t.Fatalf("violations = %+v, want EV-1 for RETURNING %s", f.Violations(), name)
				}
			})
		}
	})

	t.Run("EmitFails produces RowOutcomes for EVENT", func(t *testing.T) {
		op0, s0 := batchOp("tenant-a", emitStep(evName, "e.a", "tag1;a"))
		env, _ := newEventEnv(t, layout, []history.Op{op0}, map[int][]history.Step{0: s0}, shard, 1)
		sc := streamcheck.NewChecker()
		seedCatalog(&sc, env)
		p, perr := syntax.Parse(emitStep(evName, "e.a", "tag1;a").SQL)
		if perr != nil {
			t.Fatal(perr)
		}
		out, err := sc.EmitFails(env.Model, p.Statement.(*syntax.Emit), s0[0].Params, "tenant-a", t0.Time())
		if err != nil {
			t.Fatalf("EmitFails: %v", err)
		}
		if out == nil || out.N != 1 || out.ChangedCount != opt.Some[uint64](1) {
			t.Fatalf("EmitFails outcomes = %+v, want N=1 ChangedCount=1", out)
		}
	})

	t.Run("crash-truncated history without EndRequestEvent does not panic", func(t *testing.T) {
		readSQL := "SELECT * FROM " + evName + " ORDER BY _seq"
		opEmit, sEmit := batchOp("tenant-a", emitStep(evName, "e.a", "tag1;a"))
		opRead := history.Op{
			ID:      1,
			Invoked: 0,
			Ended:   -1,
			Outcome: history.Unknown,
			Request: &history.Request{
				Life:   0,
				Tenant: opt.Some("tenant-a"),
				Body:   history.QueryRequest{Step: history.Step{SQL: readSQL}},
			},
		}
		env, f := newEventEnv(t, layout, []history.Op{opEmit, opRead}, map[int][]history.Step{0: sEmit, 1: {{SQL: readSQL}}}, shard, 1, 2)
		sc := streamcheck.NewChecker()
		seedCatalog(&sc, env)
		seedOneEmit(&sc, env)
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

	t.Run("ReadLogEvents and CheckReads verify decoded EVENT fields", func(t *testing.T) {
		uid := [16]byte{1}
		makeRes := func(payload string) history.StepResult {
			return history.StepResult{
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
					history.BytesValue([]byte(payload)),
				}},
			}
		}
		evs, err := streamcheck.ReadLogEvents(makeRes("tag1;a"), sqlmodel.EventTable(evID, sqlmodel.EventLogSchema(def)))
		if err != nil {
			t.Fatalf("ReadLogEvents: %v", err)
		}
		if len(evs) != 1 || evs[0].ID != checkcore.EventIDText(uid) || evs[0].Seq != 1 || evs[0].Visible != int64(t0) {
			t.Fatalf("ReadLogEvents = %+v, want id=%s seq=1 visible=%d", evs, checkcore.EventIDText(uid), t0)
		}

		readSQL := "SELECT * FROM " + evName + " ORDER BY _seq"
		opEmit, sEmit := batchOp("tenant-a", emitStep(evName, "e.a", "tag1;a"))
		opReadOK := history.Op{
			ID: 1, Invoked: 2, Ended: 3, Outcome: history.OK,
			Request:  &history.Request{Life: 0, Tenant: opt.Some("tenant-a"), Body: history.QueryRequest{Step: history.Step{SQL: readSQL}}},
			Response: &history.Response{Results: []history.StepResult{makeRes("tag1;a")}},
		}
		opReadBad := opReadOK
		opReadBad.ID = 2
		opReadBad.Response = &history.Response{Results: []history.StepResult{makeRes("tampered")}}

		env, f := newEventEnv(t, layout, []history.Op{opEmit, opReadOK, opReadBad}, map[int][]history.Step{0: sEmit, 1: {{SQL: readSQL}}, 2: {{SQL: readSQL}}}, shard, 1, 2)
		sc := streamcheck.NewChecker()
		seedCatalog(&sc, env)
		seedOneEmit(&sc, env)
		if err := sc.CheckReads(env); err != nil {
			t.Fatal(err)
		}
		if !hasEvViolation(f, "EV-1", "operation 2") {
			t.Fatalf("violations = %+v, want EV-1 on operation 2 tampered payload", f.Violations())
		}
		if slices.ContainsFunc(f.Violations(), func(v history.Violation) bool { return strings.Contains(v.Message, "operation 1") }) {
			t.Fatalf("unexpected violation on clean read operation 1: %+v", f.Violations())
		}
	})
}
