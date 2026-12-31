package idempotency_test

import (
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/idempotency"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

func newTestState(ops []history.Op, commits map[int][]logentry.LSN, commitOp map[logentry.LSN]int, lsns []logentry.LSN, times map[logentry.LSN]time.Time, shardOf map[logentry.LSN]ids.ShardID) (*checkcore.HistoryIndex, *checkcore.IdempotencyIndex, *checkcore.Findings) {
	for i := range ops {
		ops[i].ID = i
	}
	h := &checkcore.HistoryIndex{
		Ops:           ops,
		Statements:    make([][]syntax.Statement, len(ops)),
		Committed:     commits,
		CommitOp:      commitOp,
		MultiAssigned: map[logentry.LSN]bool{},
		SendsOf:       map[logentry.LSN][]int{},
		LSNs:          lsns,
		LeaderTime:    times,
		MultiShard:    shardOf != nil,
		ShardOf:       shardOf,
	}
	idx := &checkcore.IdempotencyIndex{
		Marker:   make([]int64, len(ops)),
		ByMarker: map[int64]int{},
	}
	return h, idx, checkcore.NewFindings(nil, checkcore.Scenes{})
}

func parseAndGroup(t *testing.T, h *checkcore.HistoryIndex, idx *checkcore.IdempotencyIndex) {
	t.Helper()
	for i, op := range h.Ops {
		for j, s := range op.Request.Steps() {
			p, perr := syntax.Parse(s.SQL)
			if perr != nil {
				t.Fatalf("op %d step %d: %v", i, j, perr)
			}
			stmt, err := sqlmodel.Resolve(p.Statement, s.Params)
			if err != nil {
				t.Fatalf("op %d step %d: %v", i, j, err)
			}
			h.Statements[i] = append(h.Statements[i], stmt)
			m, ok, merr := checkcore.MarkerOf(stmt, s.Params)
			if merr != nil {
				t.Fatalf("op %d step %d: %v", i, j, merr)
			}
			if !ok {
				continue
			}
			idx.Marker[i] = m
			if !op.Request.Key().IsSome() {
				idx.ByMarker[m] = i
			}
		}
	}
	if err := idempotency.GroupKeys(h.Ops, h.Statements, idx); err != nil {
		t.Fatal(err)
	}
}

func TestCountKeyScenes(t *testing.T) {
	send := func(w, invoked, ended int, method, tn string, o history.Outcome) history.Op {
		var tnOpt opt.Val[string]
		if tn != "" {
			tnOpt = opt.Some(tn)
		}
		var body history.RequestBody = history.ExecuteTxRequest{Key: opt.Some("k")}
		if method == history.MethodTransaction {
			body = history.TransactionRequest{Key: opt.Some("k")}
		}
		return history.Op{Worker: w, Invoked: invoked, Ended: ended, Outcome: o, Request: &history.Request{Tenant: tnOpt, Body: body}}
	}
	for _, tc := range []struct {
		name string
		ops  []history.Op
		want checkcore.Scenes
	}{
		{"a resend after an unknown outcome", []history.Op{send(0, 0, 1, history.MethodExecuteTx, "", history.Unknown), send(0, 2, 3, history.MethodExecuteTx, "", history.OK)}, checkcore.Scenes{checkcore.SceneResendUnknown: 1}},
		{"two batches of two workers at once", []history.Op{send(0, 0, 3, history.MethodExecuteTx, "", history.OK), send(1, 1, 2, history.MethodExecuteTx, "", history.OK)}, checkcore.Scenes{checkcore.SceneSameKeyAtOnce: 1}},
		{"a begin while a Transaction of the key runs", []history.Op{send(0, 0, -1, history.MethodTransaction, "", history.Unknown), send(1, 1, 2, history.MethodTransaction, "", history.OK)}, checkcore.Scenes{checkcore.SceneSameKeyAtOnce: 1, checkcore.SceneBeginWaitsForKey: 1}},
		{"one key of two tenants", []history.Op{send(0, 0, 1, history.MethodExecuteTx, "a", history.OK), send(0, 2, 3, history.MethodExecuteTx, "", history.Fail)}, checkcore.Scenes{checkcore.SceneSameKeyOtherTenant: 1}},
		{"no scene: one after the other, and a key of a tenant with no answer", []history.Op{send(0, 0, 1, history.MethodExecuteTx, "", history.OK), send(1, 2, 3, history.MethodExecuteTx, "", history.OK), send(0, 4, -1, history.MethodExecuteTx, "a", history.Unknown)}, checkcore.Scenes{}},
	} {
		h, idx, f := newTestState(tc.ops, map[int][]logentry.LSN{}, nil, nil, map[logentry.LSN]time.Time{}, nil)
		if err := idempotency.GroupKeys(h.Ops, h.Statements, idx); err != nil {
			t.Fatal(err)
		}
		idempotency.CheckKeys(h, idx, checkcore.NewPurgeIndex(h), f, nil)
		for _, name := range []string{checkcore.SceneResendUnknown, checkcore.SceneSameKeyAtOnce, checkcore.SceneBeginWaitsForKey, checkcore.SceneSameKeyOtherTenant} {
			if f.Scenes()[name] != tc.want[name] {
				t.Errorf("%s: the scene %s has the count %d, want %d", tc.name, name, f.Scenes()[name], tc.want[name])
			}
		}
	}
}

func TestKeyCheckMultiEpochAndDeadZones(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	const (
		id1 = "0194f000-0000-7000-8000-000000000001"
		id2 = "0194f000-0000-7000-8000-000000000002"
	)

	t.Run("M=0 unmarked Transaction replay is TX-6", func(t *testing.T) {
		ops := []history.Op{
			{Worker: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Body: history.TransactionRequest{Key: opt.Some("k0")}}, Response: &history.Response{Replayed: true}},
		}
		h, idx, f := newTestState(ops, map[int][]logentry.LSN{}, map[logentry.LSN]int{}, nil, map[logentry.LSN]time.Time{}, nil)
		if err := idempotency.GroupKeys(h.Ops, h.Statements, idx); err != nil {
			t.Fatal(err)
		}
		idempotency.CheckKeys(h, idx, checkcore.NewPurgeIndex(h), f, h.Done())
		if !slices.ContainsFunc(f.Violations(), func(v history.Violation) bool { return v.Invariant == "TX-6" }) {
			t.Fatalf("violations = %v, want TX-6 for M=0 replay", f.Violations())
		}
	})

	t.Run("M=1 dead-zone replay before first commit is TX-6", func(t *testing.T) {
		ops := []history.Op{
			{Worker: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("k1")}}, Response: &history.Response{Replayed: true, Results: []history.StepResult{{ChangedCount: 1}}}},
			{Worker: 1, Invoked: 2, Ended: 3, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("k1")}}, Response: &history.Response{Results: []history.StepResult{{ChangedCount: 1}}}},
		}
		h, idx, f := newTestState(ops,
			map[int][]logentry.LSN{0: {10}, 1: {10}},
			map[logentry.LSN]int{10: 1},
			[]logentry.LSN{10},
			map[logentry.LSN]time.Time{10: base},
			nil,
		)
		idx.Marker[0], idx.Marker[1] = 1, 1
		if err := idempotency.GroupKeys(h.Ops, h.Statements, idx); err != nil {
			t.Fatal(err)
		}
		idempotency.CheckKeys(h, idx, checkcore.NewPurgeIndex(h), f, h.Done())
		if !slices.ContainsFunc(f.Violations(), func(v history.Violation) bool { return v.Invariant == "TX-6" && v.Message != "" }) {
			t.Fatalf("violations = %v, want TX-6 for pre-commit dead-zone replay", f.Violations())
		}
	})

	t.Run("M=1 replayed Transaction gives no step results", func(t *testing.T) {
		read := history.StepResult{MatchedCount: 2, Rows: [][]history.Value{{history.Int64Value(1)}, {history.Int64Value(2)}}}
		marker := history.StepResult{ChangedCount: 1}
		for _, tc := range []struct {
			name   string
			replay []history.StepResult
			want   bool
		}{
			{"empty replay", nil, false},
			{"single leaked result", []history.StepResult{marker}, true},
			{"every result leaked", []history.StepResult{read, marker}, true},
		} {
			ops := []history.Op{
				{Worker: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Body: history.TransactionRequest{Key: opt.Some("ktx"), Steps: []history.Step{{SQL: "SELECT k FROM t0"}, workload.MarkerStep(1)}}}, Response: &history.Response{Results: []history.StepResult{read, marker}, CatalogVersion: "7"}},
				{Worker: 0, Invoked: 2, Ended: 3, Outcome: history.OK, Request: &history.Request{Body: history.TransactionRequest{Key: opt.Some("ktx")}}, Response: &history.Response{Replayed: true, Results: tc.replay, CatalogVersion: "7"}},
			}
			h, idx, f := newTestState(ops, map[int][]logentry.LSN{0: {10}, 1: {10}}, nil, []logentry.LSN{10}, map[logentry.LSN]time.Time{10: base}, nil)
			parseAndGroup(t, h, idx)
			h.CommitOp = map[logentry.LSN]int{10: 0}
			idempotency.CheckKeys(h, idx, checkcore.NewPurgeIndex(h), f, h.Done())
			got := slices.ContainsFunc(f.Violations(), func(v history.Violation) bool { return v.Invariant == "TX-6" })
			if got != tc.want {
				t.Errorf("%s: violations = %v, want TX-6: %t", tc.name, f.Violations(), tc.want)
			}
		}
	})

	t.Run("M=1 tampered Transaction Emits on replay is TX-6", func(t *testing.T) {
		ops := []history.Op{
			{Worker: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Body: history.TransactionRequest{Key: opt.Some("ktx"), Steps: []history.Step{workload.MarkerStep(1)}}}, Response: &history.Response{Emits: []history.EmitResult{{EventID: id1, Seq: 1, Receipt: "r1"}}}},
			{Worker: 0, Invoked: 2, Ended: 3, Outcome: history.OK, Request: &history.Request{Body: history.TransactionRequest{Key: opt.Some("ktx")}}, Response: &history.Response{Replayed: true, Emits: []history.EmitResult{{EventID: id2, Seq: 1, Receipt: "r1"}}}},
		}
		h, idx, f := newTestState(ops, map[int][]logentry.LSN{0: {10}, 1: {10}}, nil, []logentry.LSN{10}, map[logentry.LSN]time.Time{10: base}, nil)
		parseAndGroup(t, h, idx)
		h.CommitOp = map[logentry.LSN]int{10: 0}
		idempotency.CheckKeys(h, idx, checkcore.NewPurgeIndex(h), f, h.Done())
		if !slices.ContainsFunc(f.Violations(), func(v history.Violation) bool { return v.Invariant == "TX-6" }) {
			t.Fatalf("violations = %v, want TX-6 for tampered Transaction Emits on replay", f.Violations())
		}
	})

	t.Run("M=2 TTL-separated fresh-marker reuse: clean, stale replay, dead-zone, and SceneResendAfterTTL", func(t *testing.T) {
		build := func(replayRes *history.Response, deadZone bool) *checkcore.Findings {
			ops := []history.Op{
				{Worker: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("k2"), TTLSeconds: opt.Some[int64](1), Steps: []history.Step{workload.MarkerStep(1)}}}, Response: &history.Response{Results: []history.StepResult{{ChangedCount: 1}}, Emits: []history.EmitResult{{EventID: id1, Seq: 1}}}},
				{Worker: 0, Invoked: 2, Ended: 3, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{workload.MarkerStep(99)}}}, Response: &history.Response{}},
				{Worker: 0, Invoked: 6, Ended: 7, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("k2"), TTLSeconds: opt.Some[int64](workload.LongTTLSeconds), Steps: []history.Step{workload.MarkerStep(2)}}}, Response: &history.Response{Results: []history.StepResult{{ChangedCount: 2}}, Emits: []history.EmitResult{{EventID: id2, Seq: 2}}}},
				{Worker: 0, Invoked: 8, Ended: 9, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("k2"), TTLSeconds: opt.Some[int64](workload.LongTTLSeconds), Steps: []history.Step{workload.MarkerStep(2)}}}, Response: replayRes},
			}
			commits := map[int][]logentry.LSN{0: {10}, 1: {11}, 2: {12}, 3: {12}}
			if deadZone {
				ops[3].Invoked, ops[3].Ended = 4, 5
			}
			h, idx, f := newTestState(ops, commits, nil, []logentry.LSN{10, 11, 12}, map[logentry.LSN]time.Time{10: base, 11: base.Add(2 * time.Second), 12: base.Add(2100 * time.Millisecond)}, nil)
			parseAndGroup(t, h, idx)
			h.CommitOp = map[logentry.LSN]int{10: 0, 11: 1, 12: 2}
			idempotency.CheckKeys(h, idx, checkcore.NewPurgeIndex(h), f, h.Done())
			return f
		}
		clean := build(&history.Response{Replayed: true, Results: []history.StepResult{{ChangedCount: 2}}, Emits: []history.EmitResult{{EventID: id2, Seq: 2}}}, false)
		if len(clean.Violations()) > 0 {
			t.Fatalf("clean M=2 violations = %v, want none", clean.Violations())
		}
		if clean.Scenes()[checkcore.SceneResendAfterTTL] != 1 {
			t.Errorf("clean M=2 SceneResendAfterTTL = %d, want 1", clean.Scenes()[checkcore.SceneResendAfterTTL])
		}
		stale := build(&history.Response{Replayed: true, Results: []history.StepResult{{ChangedCount: 1}}, Emits: []history.EmitResult{{EventID: id1, Seq: 1}}}, false)
		if !slices.ContainsFunc(stale.Violations(), func(v history.Violation) bool { return v.Invariant == "TX-6" }) {
			t.Fatalf("stale M=2 replay violations = %v, want TX-6", stale.Violations())
		}
		dz := build(&history.Response{Replayed: true, Results: []history.StepResult{{ChangedCount: 1}}}, true)
		if !slices.ContainsFunc(dz.Violations(), func(v history.Violation) bool { return v.Invariant == "TX-6" }) {
			t.Fatalf("dead-zone M=2 replay violations = %v, want TX-6", dz.Violations())
		}

		opsEarly := []history.Op{
			{Worker: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("k2e"), TTLSeconds: opt.Some[int64](workload.LongTTLSeconds), Steps: []history.Step{workload.MarkerStep(1)}}}, Response: &history.Response{}},
			{Worker: 0, Invoked: 2, Ended: 3, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("k2e"), TTLSeconds: opt.Some[int64](workload.LongTTLSeconds), Steps: []history.Step{workload.MarkerStep(2)}}}, Response: &history.Response{}},
		}
		hEarly, idxEarly, fEarly := newTestState(opsEarly, map[int][]logentry.LSN{0: {10}, 1: {11}}, nil, []logentry.LSN{10, 11}, map[logentry.LSN]time.Time{10: base, 11: base.Add(time.Second)}, nil)
		parseAndGroup(t, hEarly, idxEarly)
		hEarly.CommitOp = map[logentry.LSN]int{10: 0, 11: 1}
		idempotency.CheckKeys(hEarly, idxEarly, checkcore.NewPurgeIndex(hEarly), fEarly, hEarly.Done())
		if !slices.ContainsFunc(fEarly.Violations(), func(v history.Violation) bool { return v.Invariant == "TX-6" }) {
			t.Fatalf("early Epoch-2 commit violations = %v, want TX-6", fEarly.Violations())
		}
	})

	t.Run("M=2 PURGE TENANT-separated dead-zone replay and stale replay are TX-6", func(t *testing.T) {
		runPurged := func(deadZone, stale bool) []history.Violation {
			ops := []history.Op{
				{Worker: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Tenant: opt.Some("t1"), Body: history.ExecuteTxRequest{Key: opt.Some("kp"), Steps: []history.Step{workload.MarkerStepIn("t1", 1)}}}, Response: &history.Response{Results: []history.StepResult{{ChangedCount: 1}}}},
				{Worker: 0, Invoked: 2, Ended: 3, Outcome: history.OK, Request: &history.Request{Tenant: opt.Some("t1"), Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "PURGE TENANT"}, workload.MarkerStepIn("t1", 2)}}}, Response: &history.Response{}},
				{Worker: 0, Invoked: 6, Ended: 7, Outcome: history.OK, Request: &history.Request{Tenant: opt.Some("t1"), Body: history.ExecuteTxRequest{Key: opt.Some("kp"), Steps: []history.Step{workload.MarkerStepIn("t1", 1)}}}, Response: &history.Response{Results: []history.StepResult{{ChangedCount: 2}}}},
				{Worker: 0, Invoked: 8, Ended: 9, Outcome: history.OK, Request: &history.Request{Tenant: opt.Some("t1"), Body: history.ExecuteTxRequest{Key: opt.Some("kp"), Steps: []history.Step{workload.MarkerStepIn("t1", 1)}}}, Response: &history.Response{Replayed: true, Results: []history.StepResult{{ChangedCount: 2}}}},
			}
			if deadZone {
				ops[3].Invoked, ops[3].Ended = 4, 5
			}
			if stale {
				ops[3].Response.Results[0].ChangedCount = 1
			}
			h, idx, f := newTestState(ops, map[int][]logentry.LSN{0: {10, 12}, 1: {11}, 2: {10, 12}, 3: {10, 12}}, nil, []logentry.LSN{10, 11, 12}, map[logentry.LSN]time.Time{10: base, 11: base.Add(time.Millisecond), 12: base.Add(2 * time.Millisecond)}, nil)
			parseAndGroup(t, h, idx)
			h.CommitOp = map[logentry.LSN]int{10: 0, 11: 1, 12: 2}
			h.MultiAssigned[10] = true
			h.MultiAssigned[12] = true
			idempotency.CheckKeys(h, idx, checkcore.NewPurgeIndex(h), f, h.Done())
			return f.Violations()
		}
		if vs := runPurged(false, false); len(vs) > 0 {
			t.Fatalf("clean PURGE M=2 violations = %v, want none", vs)
		}
		if vs := runPurged(true, false); !slices.ContainsFunc(vs, func(v history.Violation) bool { return v.Invariant == "TX-6" }) {
			t.Fatalf("post-PURGE dead-zone replay violations = %v, want TX-6", vs)
		}
		if vs := runPurged(false, true); !slices.ContainsFunc(vs, func(v history.Violation) bool { return v.Invariant == "TX-6" }) {
			t.Fatalf("post-PURGE stale Epoch-1 replay violations = %v, want TX-6", vs)
		}
	})

	t.Run("cross-shard clock skew does not mix shard clocks", func(t *testing.T) {
		shardA := shardmap.Default().ShardForTenant(ids.TenantTypeID(sqlmodel.TenantType), "tenant-0")
		shardB := shardmap.GlobalID
		if shardA == shardB {
			t.Fatal("expected distinct shards")
		}
		ops := []history.Op{
			{Worker: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Tenant: opt.Some("tenant-0"), Body: history.ExecuteTxRequest{Key: opt.Some("kskew"), TTLSeconds: opt.Some[int64](1)}}, Response: &history.Response{Results: []history.StepResult{{ChangedCount: 1}}}},
			{Worker: 1, Invoked: 1, Ended: 2, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Response: &history.Response{}},
			{Worker: 0, Invoked: 3, Ended: 4, Outcome: history.OK, Request: &history.Request{Tenant: opt.Some("tenant-0"), Body: history.ExecuteTxRequest{Key: opt.Some("kskew"), TTLSeconds: opt.Some[int64](1)}}, Response: &history.Response{Replayed: true, Results: []history.StepResult{{ChangedCount: 1}}}},
			{Worker: 0, Invoked: 5, Ended: 6, Outcome: history.OK, Request: &history.Request{Tenant: opt.Some("tenant-0"), Body: history.ExecuteTxRequest{}}, Response: &history.Response{}},
		}
		shardOf := map[logentry.LSN]ids.ShardID{10: shardA, 11: shardB, 12: shardA}
		times := map[logentry.LSN]time.Time{10: base, 11: base.Add(10 * time.Second), 12: base.Add(500 * time.Millisecond)}
		h, idx, f := newTestState(ops, map[int][]logentry.LSN{0: {10}, 1: {11}, 2: {10}, 3: {12}}, map[logentry.LSN]int{10: 0, 11: 1, 12: 3}, []logentry.LSN{10, 11, 12}, times, shardOf)
		idx.Marker[0], idx.Marker[1], idx.Marker[2], idx.Marker[3] = 1, 2, 1, 3
		if err := idempotency.GroupKeys(h.Ops, h.Statements, idx); err != nil {
			t.Fatal(err)
		}
		idempotency.CheckKeys(h, idx, checkcore.NewPurgeIndex(h), f, h.Done())
		if len(f.Violations()) > 0 {
			t.Fatalf("valid shardA replay with skewed shardB clock reported violations %v, want none", f.Violations())
		}
		if f.Scenes()[checkcore.SceneResendAfterTTL] != 0 {
			t.Errorf("skewed shardB clock falsely incremented SceneResendAfterTTL to %d", f.Scenes()[checkcore.SceneResendAfterTTL])
		}

		opsLag := slices.Clone(ops)
		opsLag[2] = history.Op{Worker: 0, Invoked: 3, Ended: 4, Outcome: history.Fail, Reason: reasons.UniqueViolation.Reason(), Request: &history.Request{Tenant: opt.Some("tenant-0"), Body: history.ExecuteTxRequest{Key: opt.Some("kskew"), TTLSeconds: opt.Some[int64](1)}}}
		hLag, idxLag, fLag := newTestState(opsLag, map[int][]logentry.LSN{0: {10}, 1: {11}, 2: {10}, 3: {12}}, map[logentry.LSN]int{10: 0, 11: 1, 12: 3}, []logentry.LSN{10, 11, 12}, map[logentry.LSN]time.Time{10: base, 11: base.Add(2 * time.Second), 12: base.Add(200 * time.Millisecond)}, map[logentry.LSN]ids.ShardID{10: shardA, 11: shardA, 12: shardB})
		idxLag.Marker[0], idxLag.Marker[1], idxLag.Marker[2], idxLag.Marker[3] = 1, 2, 1, 3
		if err := idempotency.GroupKeys(hLag.Ops, hLag.Statements, idxLag); err != nil {
			t.Fatal(err)
		}
		idempotency.CheckKeys(hLag, idxLag, checkcore.NewPurgeIndex(hLag), fLag, hLag.Done())
		if len(fLag.Violations()) > 0 {
			t.Fatalf("post-TTL shardA re-execution with lagging shardB clock reported false violations %v, want none", fLag.Violations())
		}
	})

	t.Run("KeyReuseProbe verifies IDEMPOTENCY_KEY_REUSED and catches violations", func(t *testing.T) {
		runProbe := func(outcome history.Outcome, reason string, replayedResp, probeCommitted bool) *checkcore.Findings {
			probe := history.Op{
				Worker: 0, Invoked: 2, Ended: 3, Outcome: outcome, Reason: reason,
				Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("kr"), Probe: opt.Some(history.KeyReuseExecuteTxProbe())}},
			}
			if replayedResp {
				probe.Response = &history.Response{Replayed: true}
			}
			ops := []history.Op{
				{Worker: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("kr")}}, Response: &history.Response{Results: []history.StepResult{{ChangedCount: 1}}}},
				probe,
			}
			commits := map[int][]logentry.LSN{0: {10}}
			commitOp := map[logentry.LSN]int{10: 0}
			lsns := []logentry.LSN{10}
			times := map[logentry.LSN]time.Time{10: base}
			if probeCommitted {
				commits[1] = []logentry.LSN{11}
				commitOp[11] = 1
				lsns = append(lsns, 11)
				times[11] = base.Add(time.Millisecond)
			}
			h, idx, f := newTestState(ops, commits, commitOp, lsns, times, nil)
			idx.Marker[0], idx.Marker[1] = 1, 2
			if err := idempotency.GroupKeys(h.Ops, h.Statements, idx); err != nil {
				t.Fatal(err)
			}
			idempotency.CheckKeys(h, idx, checkcore.NewPurgeIndex(h), f, h.Done())
			return f
		}
		fOK := runProbe(history.Fail, reasons.IdempotencyKeyReused.Reason(), false, false)
		if len(fOK.Violations()) > 0 {
			t.Fatalf("clean KeyReuseProbe reported violations %v, want none", fOK.Violations())
		}
		if fOK.Scenes()[checkcore.SceneIdempotencyKeyReused] != 1 {
			t.Errorf("clean KeyReuseProbe SceneIdempotencyKeyReused = %d, want 1", fOK.Scenes()[checkcore.SceneIdempotencyKeyReused])
		}
		if vs := runProbe(history.OK, "", false, true).Violations(); !slices.ContainsFunc(vs, func(v history.Violation) bool { return v.Invariant == "TX-6" }) {
			t.Fatalf("committed KeyReuseProbe violations = %v, want TX-6", vs)
		}
		if vs := runProbe(history.OK, "", true, false).Violations(); !slices.ContainsFunc(vs, func(v history.Violation) bool { return v.Invariant == "TX-6" }) {
			t.Fatalf("replayed KeyReuseProbe violations = %v, want TX-6", vs)
		}
		if vs := runProbe(history.Fail, reasons.IdempotencyKeyReused.Reason(), false, true).Violations(); !slices.ContainsFunc(vs, func(v history.Violation) bool { return v.Invariant == "TX-6" }) {
			t.Fatalf("IDEMPOTENCY_KEY_REUSED with committed marker violations = %v, want TX-6", vs)
		}

		opsCut := []history.Op{
			{Worker: 0, Invoked: 0, Ended: 1, Outcome: history.Fail, Cut: true, Request: &history.Request{Body: history.TransactionRequest{Key: opt.Some("krcut"), Steps: []history.Step{workload.MarkerStep(1)}}}},
			{Worker: 0, Invoked: 2, Ended: 3, Outcome: history.Unknown, Cut: true, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("krcut"), Probe: opt.Some(history.KeyReuseExecuteTxProbe()), Steps: []history.Step{workload.MarkerStep(2)}}}},
			{Worker: 0, Invoked: 4, Ended: 5, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("krcut"), Probe: opt.Some(history.KeyReuseExecuteTxProbe()), Steps: []history.Step{workload.MarkerStep(2)}}}, Response: &history.Response{Results: []history.StepResult{{ChangedCount: 1}}}},
		}
		hCut, idxCut, _ := newTestState(opsCut, map[int][]logentry.LSN{}, nil, []logentry.LSN{10}, map[logentry.LSN]time.Time{10: base}, nil)
		parseAndGroup(t, hCut, idxCut)
		if got := idxCut.ByMarker[2]; got != 2 {
			t.Fatalf("ByMarker[2] = %d, want 2 (OK resend)", got)
		}
		if got := idxCut.Sends(hCut.Ops, 2); !slices.Equal(got, []int{1, 2}) {
			t.Fatalf("Sends(2) = %v, want [1 2]", got)
		}

		fp0, fp1 := workload.FingerprintFor("krfp", 0), workload.FingerprintFor("krfp", 1)
		opsFp := []history.Op{
			{Worker: 0, Invoked: 0, Ended: 1, Outcome: history.Fail, Reason: reasons.TxConflict.Reason(), Request: &history.Request{Tenant: opt.Some("t1"), Body: history.TransactionRequest{Key: opt.Some("krfp"), TTLSeconds: opt.Some[int64](workload.LongTTLSeconds), Fingerprint: opt.Some(fp0), Steps: []history.Step{workload.MarkerStepIn("t1", 1)}}}},
			{Worker: 0, Invoked: 2, Ended: 3, Outcome: history.Unknown, Cut: true, Request: &history.Request{Tenant: opt.Some("t1"), FailsWith: opt.Some(reasons.IdempotencyKeyReused.Reason()), Body: history.TransactionRequest{Key: opt.Some("krfp"), TTLSeconds: opt.Some[int64](workload.LongTTLSeconds), Fingerprint: opt.Some(fp1), Probe: opt.Some(history.KeyReuseTransactionProbe()), Steps: []history.Step{workload.MarkerStepIn("t1", 2)}}}},
			{Worker: 0, Invoked: 4, Ended: 5, Outcome: history.OK, Request: &history.Request{Tenant: opt.Some("t1"), FailsWith: opt.Some(reasons.IdempotencyKeyReused.Reason()), Body: history.TransactionRequest{Key: opt.Some("krfp"), TTLSeconds: opt.Some[int64](workload.LongTTLSeconds), Fingerprint: opt.Some(fp1), Probe: opt.Some(history.KeyReuseTransactionProbe())}}, Response: &history.Response{Replayed: true}},
		}
		hFp, idxFp, fFp := newTestState(opsFp, map[int][]logentry.LSN{1: {10}}, map[logentry.LSN]int{10: 1}, []logentry.LSN{10}, map[logentry.LSN]time.Time{10: base}, nil)
		parseAndGroup(t, hFp, idxFp)
		if got := idxFp.Sends(hFp.Ops, 1); !slices.Equal(got, []int{1, 2}) {
			t.Fatalf("Sends(1) = %v, want [1 2]", got)
		}
		if got := idxFp.ByMarker[2]; got != 1 {
			t.Fatalf("ByMarker[2] = %d, want 1", got)
		}
		idempotency.CheckKeys(hFp, idxFp, checkcore.NewPurgeIndex(hFp), fFp, hFp.Done())
		if len(fFp.Violations()) > 0 {
			t.Fatalf("replay of the own commit of a probe reported violations %v, want none", fFp.Violations())
		}

		opsBack := []history.Op{
			{Worker: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("kback"), TTLSeconds: opt.Some[int64](1), Steps: []history.Step{workload.MarkerStep(1)}}}, Response: &history.Response{Results: []history.StepResult{{ChangedCount: 1}}}},
			{Worker: 0, Invoked: 2, Ended: 3, Outcome: history.Fail, Reason: reasons.IdempotencyKeyReused.Reason(), Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("kback"), TTLSeconds: opt.Some[int64](workload.LongTTLSeconds), Steps: []history.Step{workload.MarkerStep(2)}}}},
			{Worker: 0, Invoked: 4, Ended: 5, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{workload.MarkerStep(3)}}}, Response: &history.Response{}},
		}
		hBack, idxBack, fBack := newTestState(opsBack, map[int][]logentry.LSN{0: {10}, 2: {11}}, nil, []logentry.LSN{10, 11}, map[logentry.LSN]time.Time{10: base, 11: base.Add(200 * time.Millisecond)}, nil)
		parseAndGroup(t, hBack, idxBack)
		hBack.CommitOp = map[logentry.LSN]int{10: 0, 11: 2}
		idempotency.CheckKeys(hBack, idxBack, checkcore.NewPurgeIndex(hBack), fBack, hBack.Done())
		if len(fBack.Violations()) > 0 {
			t.Fatalf("fresh-marker Epoch-2 rejected before expiry reported violations %v, want none", fBack.Violations())
		}
	})
}

func TestGroupKeysPutsASendWithoutAMarkerInTheGroupOfItsTTL(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tx := func(invoked int, ttl int64, o history.Outcome, steps ...history.Step) history.Op {
		op := history.Op{Worker: 0, Invoked: invoked, Ended: invoked + 1, Outcome: o, Request: &history.Request{Tenant: opt.Some("t1"), Body: history.TransactionRequest{Key: opt.Some("k"), TTLSeconds: opt.Some(ttl), Steps: steps}}}
		if o == history.OK {
			op.Response = &history.Response{}
		} else {
			op.Error = "unavailable: connect: connection refused"
		}
		return op
	}

	t.Run("the first send of the reuse after the TTL sent no marker", func(t *testing.T) {
		ops := []history.Op{
			tx(0, workload.ShortTTLSeconds, history.OK, workload.MarkerStepIn("t1", 1)),
			{Worker: 0, Invoked: 2, Ended: 3, Outcome: history.OK, Request: &history.Request{Tenant: opt.Some("t1"), Body: history.ExecuteTxRequest{Steps: []history.Step{workload.MarkerStepIn("t1", 99)}}}, Response: &history.Response{}},
			tx(4, workload.LongTTLSeconds, history.Fail),
			tx(6, workload.LongTTLSeconds, history.OK, workload.MarkerStepIn("t1", 2)),
		}
		h, idx, f := newTestState(ops, map[int][]logentry.LSN{0: {10}, 1: {11}, 2: {12}, 3: {12}}, nil, []logentry.LSN{10, 11, 12}, map[logentry.LSN]time.Time{10: base, 11: base.Add(2 * time.Second), 12: base.Add(2100 * time.Millisecond)}, nil)
		parseAndGroup(t, h, idx)
		if idx.Group[2] != idx.Group[3] || idx.Group[2] == idx.Group[0] || idx.Marker[2] != 2 {
			t.Fatalf("op 2 group=%d marker=%d, op 0 group=%d, op 3 group=%d", idx.Group[2], idx.Marker[2], idx.Group[0], idx.Group[3])
		}
		h.CommitOp = map[logentry.LSN]int{10: 0, 11: 1, 12: 3}
		idempotency.CheckKeys(h, idx, checkcore.NewPurgeIndex(h), f, h.Done())
		if len(f.Violations()) > 0 {
			t.Fatalf("violations = %v, want none", f.Violations())
		}
	})

	t.Run("no send of either request sent a marker", func(t *testing.T) {
		ops := []history.Op{tx(0, workload.ShortTTLSeconds, history.Fail), tx(2, workload.LongTTLSeconds, history.Fail), tx(4, workload.LongTTLSeconds, history.Fail)}
		h, idx, _ := newTestState(ops, map[int][]logentry.LSN{}, nil, nil, map[logentry.LSN]time.Time{}, nil)
		parseAndGroup(t, h, idx)
		if want := []int{0, 1, 1}; !slices.Equal(idx.Group, want) {
			t.Fatalf("groups = %v, want %v", idx.Group, want)
		}
	})

	t.Run("a send without a marker whose TTL two markers of the key have is a load error", func(t *testing.T) {
		ops := []history.Op{
			tx(0, workload.LongTTLSeconds, history.OK, workload.MarkerStepIn("t1", 1)),
			tx(2, workload.LongTTLSeconds, history.OK, workload.MarkerStepIn("t1", 2)),
			tx(4, workload.LongTTLSeconds, history.Fail),
		}
		h, idx, _ := newTestState(ops, map[int][]logentry.LSN{}, nil, nil, map[logentry.LSN]time.Time{}, nil)
		for i, op := range h.Ops {
			for _, s := range op.Request.Steps() {
				p, perr := syntax.Parse(s.SQL)
				if perr != nil {
					t.Fatal(perr)
				}
				stmt, err := sqlmodel.Resolve(p.Statement, s.Params)
				if err != nil {
					t.Fatal(err)
				}
				h.Statements[i] = append(h.Statements[i], stmt)
				if m, ok, err := checkcore.MarkerOf(stmt, s.Params); err != nil {
					t.Fatal(err)
				} else if ok {
					idx.Marker[i] = m
				}
			}
		}
		if err := idempotency.GroupKeys(h.Ops, h.Statements, idx); err == nil {
			t.Fatalf("GroupKeys grouped op 2 into group %d, want error", idx.Group[2])
		}
	})
}

func TestTrackerCheckOutcomes(t *testing.T) {
	ops := []history.Op{
		{ID: 1, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{}}},
		{ID: 2, Outcome: history.Fail, Request: &history.Request{Body: history.ExecuteTxRequest{}}},
		{ID: 3, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("k")}}, Response: &history.Response{Replayed: true}},
		{ID: 4, Ended: -1, Cut: true, Outcome: history.Unknown, Request: &history.Request{Body: history.ExecuteTxRequest{}}},
	}
	tr := idempotency.NewTracker(len(ops))
	idx := tr.Index()
	idx.Group = []int{-1, -1, -1, -1}
	idx.Marker = []int64{1, 2, 3, 4}
	tr.RecordCommit(10, opt.None[idempotency.CommitClock]())
	tr.RecordMarkerCommit(ops, 10, 1)
	var findings checkcore.Findings
	tr.CheckOutcomes(ops, &findings)
	vs := findings.Violations()
	if len(vs) != 3 {
		t.Fatalf("CheckOutcomes violations = %v, want 3 (TX-1, TX-2, TX-6; none for truncated Unknown)", vs)
	}
	for i, wantInv := range []string{"TX-1", "TX-2", "TX-6"} {
		if vs[i].Invariant != wantInv {
			t.Errorf("violation[%d].Invariant = %s, want %s (%v)", i, vs[i].Invariant, wantInv, vs[i])
		}
	}
}

func TestCheckKeysDelegatesSecondRunExpiryInClockPatternLives(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	mk := func(clockPattern bool) []history.Violation {
		ops := []history.Op{
			{Worker: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{Key: opt.Some("k"), TTLSeconds: opt.Some(int64(workload.LongTTLSeconds)), Steps: []history.Step{workload.MarkerStep(1)}}}, Response: &history.Response{}},
			{Worker: 0, Invoked: 2, Ended: 3, Outcome: history.Fail, Reason: "CONSTRAINT_VIOLATION", Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{Key: opt.Some("k"), TTLSeconds: opt.Some(int64(workload.LongTTLSeconds)), Steps: []history.Step{workload.MarkerStep(1)}}}},
		}
		h, idx, f := newTestState(ops, map[int][]logentry.LSN{0: {10}}, map[logentry.LSN]int{10: 0}, []logentry.LSN{10, 11}, map[logentry.LSN]time.Time{10: base, 11: base.Add(48 * time.Hour)}, nil)
		if clockPattern {
			h.ClockPatternLives = map[int]bool{0: true}
		}
		parseAndGroup(t, h, idx)
		idempotency.CheckKeys(h, idx, checkcore.NewPurgeIndex(h), f, h.Done())
		return f.Violations()
	}
	if vs := mk(false); len(vs) == 0 {
		t.Fatalf("without ClockPatternLives, CheckKeys violations = %v, want TX-6", vs)
	}
	if vs := mk(true); len(vs) != 0 {
		t.Fatalf("with ClockPatternLives, CheckKeys violations = %v, want none (delegated to clockcheck)", vs)
	}
}
