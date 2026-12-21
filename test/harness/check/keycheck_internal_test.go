package check

import (
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check/ddlcheck"
	"github.com/osmiadb/osmia/test/harness/check/idempotency"
	"github.com/osmiadb/osmia/test/harness/check/probecheck"
	"github.com/osmiadb/osmia/test/harness/check/streamcheck"
	"github.com/osmiadb/osmia/test/harness/check/txmodel"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

// countKeyScenes counts a resend after an unknown outcome, sends of one key
// at once by two workers, a begin that waits for a Transaction of its key,
// and a key of two tenants that the server answered.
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
		want Scenes
	}{
		{"a resend after an unknown outcome", []history.Op{send(0, 0, 1, history.MethodExecuteTx, "", history.Unknown), send(0, 2, 3, history.MethodExecuteTx, "", history.OK)}, Scenes{SceneResendUnknown: 1}},
		{"two batches of two workers at once", []history.Op{send(0, 0, 3, history.MethodExecuteTx, "", history.OK), send(1, 1, 2, history.MethodExecuteTx, "", history.OK)}, Scenes{SceneSameKeyAtOnce: 1}},
		{"a begin while a Transaction of the key runs", []history.Op{send(0, 0, -1, history.MethodTransaction, "", history.Unknown), send(1, 1, 2, history.MethodTransaction, "", history.OK)}, Scenes{SceneSameKeyAtOnce: 1, SceneBeginWaitsForKey: 1}},
		{"one key of two tenants", []history.Op{send(0, 0, 1, history.MethodExecuteTx, "a", history.OK), send(0, 2, 3, history.MethodExecuteTx, "", history.Fail)}, Scenes{SceneSameKeyOtherTenant: 1}},
		{"no scene: one after the other, and a key of a tenant with no answer", []history.Op{send(0, 0, 1, history.MethodExecuteTx, "", history.OK), send(1, 2, 3, history.MethodExecuteTx, "", history.OK), send(0, 4, -1, history.MethodExecuteTx, "a", history.Unknown)}, Scenes{}},
	} {
		c := &TxChecker{ops: tc.ops, idem: idempotency.NewTracker(len(tc.ops)), probes: probecheck.NewChecker(len(tc.ops))}
		for i := range c.ops {
			c.ops[i].ID = i
		}
		if err := idempotency.GroupKeys(c.ops, c.probes.Statements(), c.idem.Index()); err != nil {
			t.Fatal(err)
		}
		idempotency.CheckKeys(c.historyIndex(), c.idem.Index(), c.purgeIndex(), &c.findings, nil)
		for _, name := range []string{SceneResendUnknown, SceneSameKeyAtOnce, SceneBeginWaitsForKey, SceneSameKeyOtherTenant} {
			if c.Scenes()[name] != tc.want[name] {
				t.Errorf("%s: the scene %s has the count %d, want %d", tc.name, name, c.Scenes()[name], tc.want[name])
			}
		}
	}
}

func makeSyntheticChecker(ops []history.Op, commits map[int][]logentry.LSN, commitOp map[logentry.LSN]int, lsns []logentry.LSN, times map[logentry.LSN]time.Time, shardOf map[logentry.LSN]ids.ShardID) *TxChecker {
	idem := idempotency.NewTracker(len(ops))
	for _, lsn := range lsns {
		if at, ok := times[lsn]; ok {
			idem.RecordCommit(lsn, opt.Some(at))
		} else {
			idem.RecordCommit(lsn, opt.None[time.Time]())
		}
	}
	idem.Index().Group = make([]int, len(ops))
	for i := range idem.Index().Group {
		idem.Index().Group[i] = -1
	}
	c := &TxChecker{
		ops:        ops,
		model:      txmodel.NewModel(),
		ddl:        ddlcheck.NewChecker(),
		probes:     probecheck.NewChecker(len(ops)),
		idem:       idem,
		multiShard: shardOf != nil,
		shardOf:    shardOf,
	}
	for i := range c.ops {
		c.ops[i].ID = i
	}
	return c
}

func recordTestCommits(c *TxChecker, commitOp map[logentry.LSN]int) {
	lsns := slices.Sorted(maps.Keys(commitOp))
	for _, lsn := range lsns {
		c.idem.RecordMarkerCommit(c.ops, lsn, commitOp[lsn])
	}
}

func (c *TxChecker) readTestRequests() error {
	if err := c.probes.ReadRequests(c.ops, c.idem.Index(), &c.findings, staticRefusalAll(c.probes.Statements)); err != nil {
		return err
	}
	return idempotency.GroupKeys(c.ops, c.probes.Statements(), c.idem.Index())
}

func (c *TxChecker) groupTestKeys() error {
	return idempotency.GroupKeys(c.ops, c.probes.Statements(), c.idem.Index())
}

func (c *TxChecker) checkTestKeys() {
	idempotency.CheckKeys(c.historyIndex(), c.idem.Index(), c.purgeIndex(), &c.findings, c.historyIndex().Done())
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
		c := makeSyntheticChecker(ops, map[int][]logentry.LSN{}, map[logentry.LSN]int{}, nil, map[logentry.LSN]time.Time{}, nil)
		if err := c.groupTestKeys(); err != nil {
			t.Fatal(err)
		}
		recordTestCommits(c, map[logentry.LSN]int{10: 1})
		c.checkTestKeys()
		if !slices.ContainsFunc(c.Violations(), func(v history.Violation) bool { return v.Invariant == "TX-6" }) {
			t.Fatalf("violations = %v, want TX-6 for M=0 replay", c.Violations())
		}
	})

	t.Run("M=1 dead-zone replay before first commit is TX-6", func(t *testing.T) {
		ops := []history.Op{
			// op 0: replay ends BEFORE op 1 even starts!
			{Worker: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("k1")}}, Response: &history.Response{Replayed: true, Results: []history.StepResult{{ChangedCount: 1}}}},
			// op 1: commits key k1 at LSN 10
			{Worker: 1, Invoked: 2, Ended: 3, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("k1")}}, Response: &history.Response{Results: []history.StepResult{{ChangedCount: 1}}}},
		}
		c := makeSyntheticChecker(ops,
			map[int][]logentry.LSN{0: {10}, 1: {10}},
			map[logentry.LSN]int{10: 1},
			[]logentry.LSN{10},
			map[logentry.LSN]time.Time{10: base},
			nil,
		)
		c.idem.Index().Marker[0], c.idem.Index().Marker[1] = 1, 1
		if err := c.groupTestKeys(); err != nil {
			t.Fatal(err)
		}
		recordTestCommits(c, map[logentry.LSN]int{10: 1})
		c.checkTestKeys()
		if !slices.ContainsFunc(c.Violations(), func(v history.Violation) bool { return v.Invariant == "TX-6" && v.Message != "" }) {
			t.Fatalf("violations = %v, want TX-6 for pre-commit dead-zone replay", c.Violations())
		}
	})

	t.Run("M=1 replayed Transaction gives the results of CommitTx.steps", func(t *testing.T) {
		read := history.StepResult{MatchedCount: 2, Rows: [][]history.Value{{history.Int64Value(1)}, {history.Int64Value(2)}}}
		marker := history.StepResult{ChangedCount: 1}
		for _, tc := range []struct {
			name        string
			commitSteps int
			replay      []history.StepResult
			want        bool
		}{
			{"the tail", 1, []history.StepResult{marker}, false},
			{"no statement in CommitTx", 0, nil, false},
			{"missing", 1, nil, true},
			{"wrong count", 1, []history.StepResult{{ChangedCount: 2}}, true},
			{"every result", 1, []history.StepResult{read, marker}, true},
			{"a result without CommitTx.steps", 0, []history.StepResult{marker}, true},
		} {
			ops := []history.Op{
				{Worker: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Body: history.TransactionRequest{Key: opt.Some("ktx"), CommitSteps: tc.commitSteps, Steps: []history.Step{{SQL: "SELECT k FROM t0"}, workload.MarkerStep(1)}}}, Response: &history.Response{Results: []history.StepResult{read, marker}}},
				{Worker: 0, Invoked: 2, Ended: 3, Outcome: history.OK, Request: &history.Request{Body: history.TransactionRequest{Key: opt.Some("ktx")}}, Response: &history.Response{Replayed: true, Results: tc.replay}},
			}
			c := makeSyntheticChecker(ops,
				map[int][]logentry.LSN{0: {10}, 1: {10}},
				nil,
				[]logentry.LSN{10},
				map[logentry.LSN]time.Time{10: base},
				nil,
			)
			if err := c.readTestRequests(); err != nil {
				t.Fatal(err)
			}
			c.idem.RecordMarkerCommit(c.ops, 10, 0)
			c.checkTestKeys()
			got := slices.ContainsFunc(c.Violations(), func(v history.Violation) bool { return v.Invariant == "TX-6" })
			if got != tc.want {
				t.Errorf("%s: violations = %v, want TX-6: %t", tc.name, c.Violations(), tc.want)
			}
		}
	})

	t.Run("M=1 tampered Transaction Emits on replay is TX-6", func(t *testing.T) {
		ops := []history.Op{
			{Worker: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Body: history.TransactionRequest{Key: opt.Some("ktx"), Steps: []history.Step{workload.MarkerStep(1)}}}, Response: &history.Response{Emits: []history.EmitResult{{EventID: id1, Seq: 1, Receipt: "r1"}}}},
			{Worker: 0, Invoked: 2, Ended: 3, Outcome: history.OK, Request: &history.Request{Body: history.TransactionRequest{Key: opt.Some("ktx")}}, Response: &history.Response{Replayed: true, Emits: []history.EmitResult{{EventID: id2, Seq: 1, Receipt: "r1"}}}},
		}
		c := makeSyntheticChecker(ops,
			map[int][]logentry.LSN{0: {10}, 1: {10}},
			nil,
			[]logentry.LSN{10},
			map[logentry.LSN]time.Time{10: base},
			nil,
		)
		if err := c.readTestRequests(); err != nil {
			t.Fatal(err)
		}
		c.idem.RecordMarkerCommit(c.ops, 10, 0)
		c.checkTestKeys()
		if !slices.ContainsFunc(c.Violations(), func(v history.Violation) bool { return v.Invariant == "TX-6" }) {
			t.Fatalf("violations = %v, want TX-6 for tampered Transaction Emits on replay", c.Violations())
		}
	})

	t.Run("M=2 TTL-separated fresh-marker reuse: clean, stale replay, dead-zone, and SceneResendAfterTTL", func(t *testing.T) {
		build := func(replayRes *history.Response, deadZone bool) *TxChecker {
			ops := []history.Op{
				// op 0: Epoch 1 commit (m=1, TTL=1s) at LSN 10, t=0s
				{Worker: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("k2"), TTLSeconds: opt.Some[int64](1), Steps: []history.Step{workload.MarkerStep(1)}}}, Response: &history.Response{Results: []history.StepResult{{ChangedCount: 1}}, Emits: []history.EmitResult{{EventID: id1, Seq: 1}}}},
				// op 1: TTL probe at LSN 11, t=2s
				{Worker: 0, Invoked: 2, Ended: 3, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{workload.MarkerStep(99)}}}, Response: &history.Response{}},
				// op 2: Epoch 2 commit (m=2, TTL=7200s) at LSN 12, t=2.1s
				{Worker: 0, Invoked: 6, Ended: 7, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("k2"), TTLSeconds: opt.Some[int64](workload.LongTTLSeconds), Steps: []history.Step{workload.MarkerStep(2)}}}, Response: &history.Response{Results: []history.StepResult{{ChangedCount: 2}}, Emits: []history.EmitResult{{EventID: id2, Seq: 2}}}},
				// op 3: Epoch 2 duplicate replay
				{Worker: 0, Invoked: 8, Ended: 9, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("k2"), TTLSeconds: opt.Some[int64](workload.LongTTLSeconds), Steps: []history.Step{workload.MarkerStep(2)}}}, Response: replayRes},
			}
			commits := map[int][]logentry.LSN{0: {10}, 1: {11}, 2: {12}, 3: {12}}
			if deadZone {
				// Place op 3 in the dead zone after probe (t=2s) and before op 2 starts!
				ops[3].Invoked, ops[3].Ended = 4, 5
			}
			c := makeSyntheticChecker(ops,
				commits,
				nil,
				[]logentry.LSN{10, 11, 12},
				map[logentry.LSN]time.Time{10: base, 11: base.Add(2 * time.Second), 12: base.Add(2100 * time.Millisecond)},
				nil,
			)
			if err := c.readTestRequests(); err != nil {
				t.Fatal(err)
			}
			c.idem.RecordMarkerCommit(c.ops, 10, 0)
			c.idem.RecordMarkerCommit(c.ops, 11, 1)
			c.idem.RecordMarkerCommit(c.ops, 12, 2)
			c.checkTestKeys()
			return c
		}

		// Clean M=2: op 3 replays Epoch 2 response.
		clean := build(&history.Response{Replayed: true, Results: []history.StepResult{{ChangedCount: 2}}, Emits: []history.EmitResult{{EventID: id2, Seq: 2}}}, false)
		if len(clean.Violations()) > 0 {
			t.Fatalf("clean M=2 violations = %v, want none", clean.Violations())
		}
		if clean.Scenes()[SceneResendAfterTTL] != 1 {
			t.Errorf("clean M=2 SceneResendAfterTTL = %d, want 1", clean.Scenes()[SceneResendAfterTTL])
		}

		// Stale replay: op 3 returns Epoch 1 response instead of Epoch 2 response.
		stale := build(&history.Response{Replayed: true, Results: []history.StepResult{{ChangedCount: 1}}, Emits: []history.EmitResult{{EventID: id1, Seq: 1}}}, false)
		if !slices.ContainsFunc(stale.Violations(), func(v history.Violation) bool { return v.Invariant == "TX-6" }) {
			t.Fatalf("stale M=2 replay violations = %v, want TX-6", stale.Violations())
		}

		// Dead-zone replay: op 3 replays between Epoch 1 expiry and Epoch 2 commit.
		dz := build(&history.Response{Replayed: true, Results: []history.StepResult{{ChangedCount: 1}}}, true)
		if !slices.ContainsFunc(dz.Violations(), func(v history.Violation) bool { return v.Invariant == "TX-6" }) {
			t.Fatalf("dead-zone M=2 replay violations = %v, want TX-6", dz.Violations())
		}

		// Early Epoch-2 commit before Epoch-1 TTL expiry is caught as TX-6.
		opsEarly := []history.Op{
			{Worker: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("k2e"), TTLSeconds: opt.Some[int64](workload.LongTTLSeconds), Steps: []history.Step{workload.MarkerStep(1)}}}, Response: &history.Response{}},
			{Worker: 0, Invoked: 2, Ended: 3, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("k2e"), TTLSeconds: opt.Some[int64](workload.LongTTLSeconds), Steps: []history.Step{workload.MarkerStep(2)}}}, Response: &history.Response{}},
		}
		cEarly := makeSyntheticChecker(opsEarly,
			map[int][]logentry.LSN{0: {10}, 1: {11}},
			nil,
			[]logentry.LSN{10, 11},
			map[logentry.LSN]time.Time{10: base, 11: base.Add(time.Second)},
			nil,
		)
		if err := cEarly.readTestRequests(); err != nil {
			t.Fatal(err)
		}
		cEarly.idem.RecordMarkerCommit(cEarly.ops, 10, 0)
		cEarly.idem.RecordMarkerCommit(cEarly.ops, 11, 1)
		cEarly.checkTestKeys()
		if !slices.ContainsFunc(cEarly.Violations(), func(v history.Violation) bool { return v.Invariant == "TX-6" }) {
			t.Fatalf("early Epoch-2 commit violations = %v, want TX-6", cEarly.Violations())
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
			c := makeSyntheticChecker(ops,
				map[int][]logentry.LSN{0: {10, 12}, 1: {11}, 2: {10, 12}, 3: {10, 12}},
				nil,
				[]logentry.LSN{10, 11, 12},
				map[logentry.LSN]time.Time{10: base, 11: base.Add(time.Millisecond), 12: base.Add(2 * time.Millisecond)},
				nil,
			)
			if err := c.readTestRequests(); err != nil {
				t.Fatal(err)
			}
			recordTestCommits(c, map[logentry.LSN]int{10: 0, 11: 1, 12: 2})
			c.idem.BuildPurgeIndex(c.ops, c.probes.Statements(), c.probes.RefusedMap(), c.multiShard, c.shardOf)
			c.idem.AssignMultiCommitOps(c.ops, c.probes.Statements(), c.multiShard, c.shardOf)
			c.checkTestKeys()
			return c.Violations()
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
		// Op 0 commits on shardA at t=0s (TTL=1s, expiry=1s).
		// Op 1 commits on shardB at t=10s (skewed ahead of shardA!) before Op 2 starts.
		// Op 2 replays Op 0 on shardA, followed by Op 3 committing on shardA at t=0.5s (still within shardA's TTL!).
		ops := []history.Op{
			{Worker: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Tenant: opt.Some("tenant-0"), Body: history.ExecuteTxRequest{Key: opt.Some("kskew"), TTLSeconds: opt.Some[int64](1)}}, Response: &history.Response{Results: []history.StepResult{{ChangedCount: 1}}}},
			{Worker: 1, Invoked: 1, Ended: 2, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Response: &history.Response{}},
			{Worker: 0, Invoked: 3, Ended: 4, Outcome: history.OK, Request: &history.Request{Tenant: opt.Some("tenant-0"), Body: history.ExecuteTxRequest{Key: opt.Some("kskew"), TTLSeconds: opt.Some[int64](1)}}, Response: &history.Response{Replayed: true, Results: []history.StepResult{{ChangedCount: 1}}}},
			{Worker: 0, Invoked: 5, Ended: 6, Outcome: history.OK, Request: &history.Request{Tenant: opt.Some("tenant-0"), Body: history.ExecuteTxRequest{}}, Response: &history.Response{}},
		}
		shardOf := map[logentry.LSN]ids.ShardID{10: shardA, 11: shardB, 12: shardA}
		times := map[logentry.LSN]time.Time{
			10: base,
			11: base.Add(10 * time.Second), // shardB ahead by 10s
			12: base.Add(500 * time.Millisecond),
		}
		c := makeSyntheticChecker(ops,
			map[int][]logentry.LSN{0: {10}, 1: {11}, 2: {10}, 3: {12}},
			map[logentry.LSN]int{10: 0, 11: 1, 12: 3},
			[]logentry.LSN{10, 11, 12},
			times,
			shardOf,
		)
		c.idem.Index().Marker[0], c.idem.Index().Marker[1], c.idem.Index().Marker[2], c.idem.Index().Marker[3] = 1, 2, 1, 3
		if err := c.groupTestKeys(); err != nil {
			t.Fatal(err)
		}
		recordTestCommits(c, map[logentry.LSN]int{10: 0, 11: 1, 12: 3})
		c.checkTestKeys()
		if len(c.Violations()) > 0 {
			t.Fatalf("valid shardA replay with skewed shardB clock reported violations %v, want none", c.Violations())
		}
		if c.Scenes()[SceneResendAfterTTL] != 0 {
			t.Errorf("skewed shardB clock falsely incremented SceneResendAfterTTL to %d", c.Scenes()[SceneResendAfterTTL])
		}

		// Conversely, if Op 2 ran again on shardA after shardA expired (t=2s),
		// a lagging shardB commit (t=0.2s) after Op 2 must NOT falsely trigger TX-6.
		opsLag := slices.Clone(ops)
		opsLag[2] = history.Op{Worker: 0, Invoked: 3, Ended: 4, Outcome: history.Fail, Reason: reasons.UniqueViolation.Reason(), Request: &history.Request{Tenant: opt.Some("tenant-0"), Body: history.ExecuteTxRequest{Key: opt.Some("kskew"), TTLSeconds: opt.Some[int64](1)}}}
		// Op 1 commits on shardA at t=2s (advancing shardA past expiry!), Op 3 commits on shardB at t=0.2s (lagging!).
		cLag := makeSyntheticChecker(opsLag,
			map[int][]logentry.LSN{0: {10}, 1: {11}, 2: {10}, 3: {12}},
			map[logentry.LSN]int{10: 0, 11: 1, 12: 3},
			[]logentry.LSN{10, 11, 12},
			map[logentry.LSN]time.Time{10: base, 11: base.Add(2 * time.Second), 12: base.Add(200 * time.Millisecond)},
			map[logentry.LSN]ids.ShardID{10: shardA, 11: shardA, 12: shardB},
		)
		cLag.idem.Index().Marker[0], cLag.idem.Index().Marker[1], cLag.idem.Index().Marker[2], cLag.idem.Index().Marker[3] = 1, 2, 1, 3
		if err := cLag.groupTestKeys(); err != nil {
			t.Fatal(err)
		}
		recordTestCommits(cLag, map[logentry.LSN]int{10: 0, 11: 1, 12: 3})
		cLag.checkTestKeys()
		if len(cLag.Violations()) > 0 {
			t.Fatalf("post-TTL shardA re-execution with lagging shardB clock reported false violations %v, want none", cLag.Violations())
		}
	})

	t.Run("KeyReuseProbe verifies IDEMPOTENCY_KEY_REUSED and catches violations", func(t *testing.T) {
		runProbe := func(outcome history.Outcome, reason string, replayedResp bool, probeCommitted bool) (*TxChecker, []history.Violation) {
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
			c := makeSyntheticChecker(ops, commits, commitOp, lsns, times, nil)
			c.idem.Index().Marker[0], c.idem.Index().Marker[1] = 1, 2
			if err := c.groupTestKeys(); err != nil {
				t.Fatal(err)
			}
			recordTestCommits(c, commitOp)
			c.checkTestKeys()
			return c, c.Violations()
		}

		cOK, vsOK := runProbe(history.Fail, reasons.IdempotencyKeyReused.Reason(), false, false)
		if len(vsOK) > 0 {
			t.Fatalf("clean KeyReuseProbe reported violations %v, want none", vsOK)
		}
		if cOK.Scenes()[SceneIdempotencyKeyReused] != 1 {
			t.Errorf("clean KeyReuseProbe SceneIdempotencyKeyReused = %d, want 1", cOK.Scenes()[SceneIdempotencyKeyReused])
		}
		if _, vs := runProbe(history.OK, "", false, true); !slices.ContainsFunc(vs, func(v history.Violation) bool { return v.Invariant == "TX-6" }) {
			t.Fatalf("committed KeyReuseProbe violations = %v, want TX-6", vs)
		}
		if _, vs := runProbe(history.OK, "", true, false); !slices.ContainsFunc(vs, func(v history.Violation) bool { return v.Invariant == "TX-6" }) {
			t.Fatalf("replayed KeyReuseProbe violations = %v, want TX-6", vs)
		}
		if _, vs := runProbe(history.Fail, reasons.IdempotencyKeyReused.Reason(), false, true); !slices.ContainsFunc(vs, func(v history.Violation) bool { return v.Invariant == "TX-6" }) {
			t.Fatalf("IDEMPOTENCY_KEY_REUSED with committed marker violations = %v, want TX-6", vs)
		}

		// Resent fresh-marker KeyReuseProbe whose base tx never committed: sends()
		// attributes the commit to both resends and picks the OK resend in byMarker.
		opsCut := []history.Op{
			{Worker: 0, Invoked: 0, Ended: 1, Outcome: history.Fail, Cut: true, Request: &history.Request{Body: history.TransactionRequest{Key: opt.Some("krcut"), Steps: []history.Step{workload.MarkerStep(1)}}}},
			{Worker: 0, Invoked: 2, Ended: 3, Outcome: history.Unknown, Cut: true, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("krcut"), Probe: opt.Some(history.KeyReuseExecuteTxProbe()), Steps: []history.Step{workload.MarkerStep(2)}}}},
			{Worker: 0, Invoked: 4, Ended: 5, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("krcut"), Probe: opt.Some(history.KeyReuseExecuteTxProbe()), Steps: []history.Step{workload.MarkerStep(2)}}}, Response: &history.Response{Results: []history.StepResult{{ChangedCount: 1}}}},
		}
		cCut := makeSyntheticChecker(opsCut, map[int][]logentry.LSN{}, nil, []logentry.LSN{10}, map[logentry.LSN]time.Time{10: base}, nil)
		if err := cCut.readTestRequests(); err != nil {
			t.Fatal(err)
		}
		if got := cCut.idem.Index().ByMarker[2]; got != 2 {
			t.Fatalf("byMarker[2] = %d, want 2 (OK resend)", got)
		}
		if got := cCut.idem.Index().Sends(cCut.ops, 2); !slices.Equal(got, []int{1, 2}) {
			t.Fatalf("sends(2) = %v, want [1 2]", got)
		}

		// A Transaction probe with another idempotency_fingerprint whose base
		// failed: its first send commits its marker, and its client cuts
		// after CommitTx. The resend gets the first response of the probe
		// replayed at BeginTx, and sends no marker. It takes the marker of
		// the first send, so the commit is its own, and no violation.
		fp0, fp1 := workload.FingerprintFor("krfp", 0), workload.FingerprintFor("krfp", 1)
		opsFp := []history.Op{
			{Worker: 0, Invoked: 0, Ended: 1, Outcome: history.Fail, Reason: reasons.TxConflict.Reason(), Request: &history.Request{Tenant: opt.Some("t1"), Body: history.TransactionRequest{Key: opt.Some("krfp"), TTLSeconds: opt.Some[int64](workload.LongTTLSeconds), Fingerprint: opt.Some(fp0), Steps: []history.Step{workload.MarkerStepIn("t1", 1)}}}},
			{Worker: 0, Invoked: 2, Ended: 3, Outcome: history.Unknown, Cut: true, Request: &history.Request{Tenant: opt.Some("t1"), FailsWith: opt.Some(reasons.IdempotencyKeyReused.Reason()), Body: history.TransactionRequest{Key: opt.Some("krfp"), TTLSeconds: opt.Some[int64](workload.LongTTLSeconds), Fingerprint: opt.Some(fp1), Probe: opt.Some(history.KeyReuseTransactionProbe()), Steps: []history.Step{workload.MarkerStepIn("t1", 2)}}}},
			{Worker: 0, Invoked: 4, Ended: 5, Outcome: history.OK, Request: &history.Request{Tenant: opt.Some("t1"), FailsWith: opt.Some(reasons.IdempotencyKeyReused.Reason()), Body: history.TransactionRequest{Key: opt.Some("krfp"), TTLSeconds: opt.Some[int64](workload.LongTTLSeconds), Fingerprint: opt.Some(fp1), Probe: opt.Some(history.KeyReuseTransactionProbe())}}, Response: &history.Response{Replayed: true}},
		}
		cFp := makeSyntheticChecker(opsFp, map[int][]logentry.LSN{1: {10}}, map[logentry.LSN]int{10: 1}, []logentry.LSN{10}, map[logentry.LSN]time.Time{10: base}, nil)
		if err := cFp.readTestRequests(); err != nil {
			t.Fatal(err)
		}
		if got := cFp.idem.Index().Sends(cFp.ops, 1); !slices.Equal(got, []int{1, 2}) {
			t.Fatalf("sends(1) = %v, want [1 2]", got)
		}
		if got := cFp.idem.Index().ByMarker[2]; got != 1 {
			t.Fatalf("byMarker[2] = %d, want 1, the send that sent the marker", got)
		}
		recordTestCommits(cFp, map[logentry.LSN]int{10: 1})
		cFp.checkTestKeys()
		if len(cFp.Violations()) > 0 {
			t.Fatalf("replay of the own commit of a probe reported violations %v, want none", cFp.Violations())
		}

		// Fresh-marker Epoch-2 op arriving before Epoch-1 expires (e.g. backward
		// clock jump) legitimately receives IDEMPOTENCY_KEY_REUSED with zero violations.
		opsBack := []history.Op{
			{Worker: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("kback"), TTLSeconds: opt.Some[int64](1), Steps: []history.Step{workload.MarkerStep(1)}}}, Response: &history.Response{Results: []history.StepResult{{ChangedCount: 1}}}},
			{Worker: 0, Invoked: 2, Ended: 3, Outcome: history.Fail, Reason: reasons.IdempotencyKeyReused.Reason(), Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("kback"), TTLSeconds: opt.Some[int64](workload.LongTTLSeconds), Steps: []history.Step{workload.MarkerStep(2)}}}},
			{Worker: 0, Invoked: 4, Ended: 5, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{workload.MarkerStep(3)}}}, Response: &history.Response{}},
		}
		cBack := makeSyntheticChecker(opsBack,
			map[int][]logentry.LSN{0: {10}, 2: {11}},
			nil,
			[]logentry.LSN{10, 11},
			map[logentry.LSN]time.Time{10: base, 11: base.Add(200 * time.Millisecond)},
			nil,
		)
		if err := cBack.readTestRequests(); err != nil {
			t.Fatal(err)
		}
		cBack.idem.RecordMarkerCommit(cBack.ops, 10, 0)
		cBack.idem.RecordMarkerCommit(cBack.ops, 11, 2)
		cBack.checkTestKeys()
		if len(cBack.Violations()) > 0 {
			t.Fatalf("fresh-marker Epoch-2 rejected before expiry reported violations %v, want none", cBack.Violations())
		}
	})

	t.Run("M=2 streamcheck checkEmitResults catches tampered Seq/EventID without skipping", func(t *testing.T) {
		var ev1ID, ev2ID [16]byte
		ev1ID[6], ev1ID[8], ev1ID[15] = 0x70, 0x80, 1
		ev2ID[6], ev2ID[8], ev2ID[15] = 0x70, 0x80, 2
		emitMut := []history.Emit{{Stream: workload.KeepStream, Type: "e", Payload: []byte("m2p")}}
		runEmitCheck := func(tamperSeq bool) []history.Violation {
			e2Seq := uint64(2)
			if tamperSeq {
				e2Seq = 99
			}
			ops := []history.Op{
				{Worker: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Tenant: opt.Some("t1"), Body: history.ExecuteTxRequest{Key: opt.Some("ke"), Steps: []history.Step{workload.MarkerStepIn("t1", 1)}, Emits: emitMut}}, Response: &history.Response{Emits: []history.EmitResult{{EventID: EventIDText(ev1ID), Seq: 1}}}},
				{Worker: 0, Invoked: 2, Ended: 3, Outcome: history.OK, Request: &history.Request{Tenant: opt.Some("t1"), Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "PURGE TENANT"}, workload.MarkerStepIn("t1", 2)}}}, Response: &history.Response{}},
				{Worker: 0, Invoked: 4, Ended: 5, Outcome: history.OK, Request: &history.Request{Tenant: opt.Some("t1"), Body: history.ExecuteTxRequest{Key: opt.Some("ke"), Steps: []history.Step{workload.MarkerStepIn("t1", 1)}, Emits: emitMut}}, Response: &history.Response{Emits: []history.EmitResult{{EventID: EventIDText(ev2ID), Seq: e2Seq}}}},
			}
			c := makeSyntheticChecker(ops,
				map[int][]logentry.LSN{0: {10, 12}, 1: {11}, 2: {10, 12}},
				nil,
				[]logentry.LSN{10, 11, 12},
				map[logentry.LSN]time.Time{10: base, 11: base.Add(time.Millisecond), 12: base.Add(2 * time.Millisecond)},
				nil,
			)
			c.streams = streamcheck.NewChecker()
			if err := c.readTestRequests(); err != nil {
				t.Fatal(err)
			}
			recordTestCommits(c, map[logentry.LSN]int{10: 0, 11: 1, 12: 2})
			if err := c.streams.Apply(c.streamEnv(), 0, -1, streamcheck.ApplyChanges{
				StreamNames: map[string]catalog.ObjectID{workload.KeepStream: 1},
				Streams:     map[catalog.ObjectID]*catalog.Stream{1: {ID: 1, Schema: catalog.EventSchema{ColumnSchema: catalog.ColumnSchema{Columns: workload.EventDecodeColumns}}}},
			}); err != nil {
				t.Fatal(err)
			}
			e1, err := logentry.EncodeStreamEvent(logentry.StreamEvent{EventID: ev1ID, Seq: 1, EmittedAt: ids.EpochMicrosOf(base), VisibleAt: ids.EpochMicrosOf(base), HasTenant: true, TenantTypeID: ids.TenantTypeID(sqlmodel.TenantType), Tenant: "t1", Payload: logentry.NewEventBytes(loadEventBytes("e", "m2p"))})
			if err != nil {
				t.Fatal(err)
			}
			e2, err := logentry.EncodeStreamEvent(logentry.StreamEvent{EventID: ev2ID, Seq: 2, EmittedAt: ids.EpochMicrosOf(base.Add(2 * time.Millisecond)), VisibleAt: ids.EpochMicrosOf(base.Add(2 * time.Millisecond)), HasTenant: true, TenantTypeID: ids.TenantTypeID(sqlmodel.TenantType), Tenant: "t1", Payload: logentry.NewEventBytes(loadEventBytes("e", "m2p"))})
			if err != nil {
				t.Fatal(err)
			}
			if err := c.streams.Apply(c.streamEnv(), 10, 0, streamcheck.ApplyChanges{Events: []logentry.Mutation{logentry.StreamAppend{Stream: 1, Events: [][]byte{e1}}}}); err != nil {
				t.Fatal(err)
			}
			if err := c.streams.Apply(c.streamEnv(), 12, 2, streamcheck.ApplyChanges{Events: []logentry.Mutation{logentry.StreamAppend{Stream: 1, Position: 1, Events: [][]byte{e2}}}}); err != nil {
				t.Fatal(err)
			}
			c.idem.BuildPurgeIndex(c.ops, c.probes.Statements(), c.probes.RefusedMap(), c.multiShard, c.shardOf)
			c.idem.AssignMultiCommitOps(c.ops, c.probes.Statements(), c.multiShard, c.shardOf)
			if err := c.streams.CheckEmitResults(c.streamEnv()); err != nil {
				t.Fatal(err)
			}
			return c.Violations()
		}
		if vs := runEmitCheck(false); len(vs) > 0 {
			t.Fatalf("clean M=2 checkEmitResults violations = %v, want none", vs)
		}
		if vs := runEmitCheck(true); !slices.ContainsFunc(vs, func(v history.Violation) bool { return v.Invariant == "EV-1" }) {
			t.Fatalf("tampered M=2 checkEmitResults violations = %v, want EV-1", vs)
		}
	})
}

// A Transaction that ends before it sends the insert of its marker sends no
// marker, and it can be the first send of its logical request: a kill of the
// server refuses its connection. The logical requests of one key differ in
// TTL, so such a send joins the group of its TTL, in any order of the starts.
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
		c := makeSyntheticChecker(ops,
			map[int][]logentry.LSN{0: {10}, 1: {11}, 2: {12}, 3: {12}},
			nil,
			[]logentry.LSN{10, 11, 12},
			map[logentry.LSN]time.Time{10: base, 11: base.Add(2 * time.Second), 12: base.Add(2100 * time.Millisecond)},
			nil,
		)
		if err := c.readTestRequests(); err != nil {
			t.Fatal(err)
		}
		if c.idem.Index().Group[2] != c.idem.Index().Group[3] || c.idem.Index().Group[2] == c.idem.Index().Group[0] || c.idem.Index().Marker[2] != 2 {
			t.Fatalf("operation 2 is in the group %d with the marker %d, operation 0 in the group %d, and operation 3 in the group %d: want operation 2 in the group of operation 3, with the marker 2", c.idem.Index().Group[2], c.idem.Index().Marker[2], c.idem.Index().Group[0], c.idem.Index().Group[3])
		}
		c.idem.RecordMarkerCommit(c.ops, 10, 0)
		c.idem.RecordMarkerCommit(c.ops, 11, 1)
		c.idem.RecordMarkerCommit(c.ops, 12, 3)
		c.checkTestKeys()
		if len(c.Violations()) > 0 {
			t.Fatalf("violations = %v, want none", c.Violations())
		}
	})

	t.Run("no send of either request sent a marker", func(t *testing.T) {
		ops := []history.Op{tx(0, workload.ShortTTLSeconds, history.Fail), tx(2, workload.LongTTLSeconds, history.Fail), tx(4, workload.LongTTLSeconds, history.Fail)}
		c := makeSyntheticChecker(ops, map[int][]logentry.LSN{}, nil, nil, map[logentry.LSN]time.Time{}, nil)
		if err := c.readTestRequests(); err != nil {
			t.Fatal(err)
		}
		if want := []int{0, 1, 1}; !slices.Equal(c.idem.Index().Group, want) {
			t.Fatalf("groups = %v, want %v", c.idem.Index().Group, want)
		}
	})

	t.Run("a send without a marker whose TTL two markers of the key have is a load error", func(t *testing.T) {
		ops := []history.Op{
			tx(0, workload.LongTTLSeconds, history.OK, workload.MarkerStepIn("t1", 1)),
			tx(2, workload.LongTTLSeconds, history.OK, workload.MarkerStepIn("t1", 2)),
			tx(4, workload.LongTTLSeconds, history.Fail),
		}
		c := makeSyntheticChecker(ops, map[int][]logentry.LSN{}, nil, nil, map[logentry.LSN]time.Time{}, nil)
		if err := c.readTestRequests(); err == nil {
			t.Fatalf("readRequests grouped operation 2 into the group %d, want an error", c.idem.Index().Group[2])
		}
	})
}
