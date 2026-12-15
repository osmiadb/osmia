package harness

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// The script sends J and K again with their keys, and the server replays
// their first responses. It sends L again after PURGE TENANT of its tenant,
// which removed the record of its key, so the server runs it again. The key
// of J in another tenant is another key, which runs.
func TestTheScriptReplaysTheFirstResponseOfAKey(t *testing.T) {
	ops, _ := scriptRun(t)
	for _, tc := range []struct {
		op       int
		replayed bool
	}{{opKeyJ, false}, {opKeyJAgain, true}, {opKeyK, false}, {opKeyKAgain, true}, {opKeyJOfTenant, false}, {opKeyLAgain, false}} {
		if got := replayed(ops[tc.op]); got != tc.replayed {
			t.Errorf("operation %d got a replayed response: %t, want %t", tc.op, got, tc.replayed)
		}
	}
	if d := diffResponses(ops[opKeyJ].Response, ops[opKeyJAgain].Response, nil); d != "" {
		t.Errorf("the replayed response of J is not its first response: it %s", d)
	}
	if n := len(ops[opKeyKAgain].Request.Steps); n != 0 {
		t.Errorf("the Transaction K sent %d statements again, want none after the replayed answer to BeginTx", n)
	}
}

// keyReports runs CheckTransactions on ops and commits, and fails the test
// unless it reports a violation of TX-6 whose message has each of words.
func keyReports(t *testing.T, ops []Op, commits []Commit, words ...string) {
	t.Helper()
	checkReports(t, ops, commits, "TX-6", words...)
}

// A send of a key that started after the commit of the key was visible, and
// that the server ran again, is a violation of TX-6: a batch that failed on
// its rows, and a Transaction that the server answered with begun.
func TestCheckTransactionsReportsASendOfAKeyThatRanAgain(t *testing.T) {
	ops, commits := scriptRun(t)
	batch := slices.Clone(ops)
	batch[opKeyJAgain].Outcome, batch[opKeyJAgain].Reason, batch[opKeyJAgain].Response = Fail, "UNIQUE_VIOLATION", nil
	keyReports(t, batch, commits, "operation 16 of the key \"key-j\"", "the server ran it again: it ended with UNIQUE_VIOLATION")

	tx := slices.Clone(ops)
	k := tx[opKeyKAgain]
	req := *k.Request
	req.Steps = slices.Clone(tx[opKeyK].Request.Steps)
	k.Request, k.Outcome, k.Reason, k.Response = &req, Fail, "UNIQUE_VIOLATION", &Response{}
	tx[opKeyKAgain] = k
	keyReports(t, tx, commits, "operation 18 of the key \"key-k\"", "the server ran it again")
}

// A replayed response that is not the first response is a violation of
// TX-6.
func TestCheckTransactionsReportsAReplayThatIsNotTheFirstResponse(t *testing.T) {
	ops, commits := scriptRun(t)
	ops = slices.Clone(ops)
	again := ops[opKeyJAgain]
	res := &Response{Results: slices.Clone(again.Response.Results), Replayed: true}
	res.Results[1].Count++
	again.Response = res
	ops[opKeyJAgain] = again
	keyReports(t, ops, commits, "operation 16 got a replayed response of the key \"key-j\"", "that is not the first response")
}

// A replay of a key whose marker is not committed, a marker of a key that
// is committed twice, and IDEMPOTENCY_KEY_REUSED for the same request are
// violations of TX-6.
func TestCheckTransactionsReportsTheEffectsOfAKey(t *testing.T) {
	ops, commits := scriptRun(t)
	j := commitOf(t, commits, 15)
	keyReports(t, ops, slices.Delete(slices.Clone(commits), j, j+1), "operation 16 got the first response of its key \"key-j\" replayed, and its marker 15 is not committed")

	twice := append(slices.Clone(commits), Commit{LSN: commits[len(commits)-1].LSN + 1, Data: commits[j].Data})
	keyReports(t, ops, twice, "the marker 15 of the key \"key-j\"", "is committed 2 times")

	reused := slices.Clone(ops)
	reused[opKeyJAgain].Outcome, reused[opKeyJAgain].Reason, reused[opKeyJAgain].Response = Fail, "IDEMPOTENCY_KEY_REUSED", nil
	keyReports(t, reused, commits, "operation 16 got IDEMPOTENCY_KEY_REUSED for the key \"key-j\"")
}

// The commit of a key writes the record of the key, and no other one.
func TestCheckTransactionsReportsAnEntryWithoutTheRecordOfItsKey(t *testing.T) {
	ops, commits := scriptRun(t)
	commits = slices.Clone(commits)
	j := commitOf(t, commits, 15)
	commits[j] = editEntry(t, commits[j], func(mutations []logentry.Mutation) []logentry.Mutation {
		return slices.DeleteFunc(mutations, func(eff logentry.Mutation) bool {
			p, ok := eff.(logentry.TablePut)
			return ok && p.Key[0] == 5
		})
	})
	checkReports(t, ops, commits, "TX-2", "operation 14", "does not write the record of its idempotency key \"key-j\"")
}

// A send that started after a commit whose leader time is past the expiry
// of the record of its key reads no valid record. A replay is then a
// violation of TX-6, and the run counts the scene of the resend after the
// TTL.
func TestCheckTransactionsReportsAReplayAfterTheTTL(t *testing.T) {
	ops, commits := scriptRun(t)
	ops = slices.Clone(ops)
	for _, i := range []int{opKeyJ, opKeyJAgain} {
		req := *ops[i].Request
		req.TTLSeconds = shortTTLSeconds
		ops[i].Request = &req
	}
	// The probe commits 2 seconds of leader time after J, and the commits
	// after it move with it, so that the leader time does not go back.
	commits = slices.Clone(commits)
	for k := commitOf(t, commits, 16); k < len(commits); k++ {
		commits[k] = shiftLeaderTime(t, commits[k], 2*time.Second)
	}
	keyReports(t, ops, commits, "operation 16 got the first response of the key \"key-j\"", "after the expiry")
	c, err := checkTransactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	if n := c.scenes[SceneResendAfterTTL]; n != 1 {
		t.Errorf("the checks counted the scene %s %d times, want 1", SceneResendAfterTTL, n)
	}
}

// shiftLeaderTime returns c with the leader time of its entry later by d.
func shiftLeaderTime(t *testing.T, c Commit, d time.Duration) Commit {
	t.Helper()
	e, err := logentry.DecodeEntry(c.LSN, c.Data)
	if err != nil {
		t.Fatal(err)
	}
	e.LeaderTime = e.LeaderTime.Add(d)
	data, err := logentry.EncodeEntry(e)
	if err != nil {
		t.Fatal(err)
	}
	return Commit{LSN: c.LSN, Data: data}
}

// countKeyScenes counts a resend after an unknown outcome, sends of one key
// at once by two workers, a begin that waits for a Transaction of its key,
// and a key of two tenants that the server answered.
func TestCountKeyScenes(t *testing.T) {
	send := func(w, invoked, ended int, method, tn string, o Outcome) Op {
		return Op{Worker: w, Invoked: invoked, Ended: ended, Outcome: o, Request: &Request{Method: method, Tenant: tn, Key: "k"}}
	}
	for _, tc := range []struct {
		name string
		ops  []Op
		want Scenes
	}{
		{"a resend after an unknown outcome", []Op{send(0, 0, 1, MethodExecuteTx, "", Unknown), send(0, 2, 3, MethodExecuteTx, "", OK)}, Scenes{SceneResendUnknown: 1}},
		{"two batches of two workers at once", []Op{send(0, 0, 3, MethodExecuteTx, "", OK), send(1, 1, 2, MethodExecuteTx, "", OK)}, Scenes{SceneSameKeyAtOnce: 1}},
		{"a begin while a Transaction of the key runs", []Op{send(0, 0, -1, MethodTransaction, "", Unknown), send(1, 1, 2, MethodTransaction, "", OK)}, Scenes{SceneSameKeyAtOnce: 1, SceneBeginWaitsForKey: 1}},
		{"one key of two tenants", []Op{send(0, 0, 1, MethodExecuteTx, "a", OK), send(0, 2, 3, MethodExecuteTx, "", Fail)}, Scenes{SceneSameKeyOtherTenant: 1}},
		{"no scene: one after the other, and a key of a tenant with no answer", []Op{send(0, 0, 1, MethodExecuteTx, "", OK), send(1, 2, 3, MethodExecuteTx, "", OK), send(0, 4, -1, MethodExecuteTx, "a", Unknown)}, Scenes{}},
	} {
		c := &txChecker{ops: tc.ops, marker: make([]int64, len(tc.ops)), byMarker: map[int64]int{}, committed: map[int][]logentry.LSN{}}
		for i := range c.ops {
			c.ops[i].ID = i
		}
		if err := c.groupKeys(); err != nil {
			t.Fatal(err)
		}
		c.checkKeys(nil)
		for _, name := range []string{SceneResendUnknown, SceneSameKeyAtOnce, SceneBeginWaitsForKey, SceneSameKeyOtherTenant} {
			if c.scenes[name] != tc.want[name] {
				t.Errorf("%s: the scene %s has the count %d, want %d", tc.name, name, c.scenes[name], tc.want[name])
			}
		}
	}
}

func makeSyntheticChecker(ops []Op, commits map[int][]logentry.LSN, commitOp map[logentry.LSN]int, lsns []logentry.LSN, times map[logentry.LSN]time.Time, shardOf map[logentry.LSN]string) *txChecker {
	c := &txChecker{
		ops:           ops,
		model:         newTxModel(),
		statements:    make([][]syntax.Statement, len(ops)),
		marker:        make([]int64, len(ops)),
		byMarker:      map[int64]int{},
		committed:     commits,
		commitOp:      commitOp,
		multiAssigned: map[logentry.LSN]bool{},
		sendsOf:       map[logentry.LSN][]int{},
		lsns:          lsns,
		leaderTime:    times,
		multiShard:    shardOf != nil,
		shardOf:       shardOf,
		scenes:        Scenes{},
	}
	for i := range c.ops {
		c.ops[i].ID = i
	}
	return c
}

func TestKeyCheckMultiEpochAndDeadZones(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	const (
		id1 = "0194f000-0000-7000-8000-000000000001"
		id2 = "0194f000-0000-7000-8000-000000000002"
	)

	t.Run("M=0 unmarked Transaction replay is TX-6", func(t *testing.T) {
		ops := []Op{
			{Worker: 0, Invoked: 0, Ended: 1, Outcome: OK, Request: &Request{Method: MethodTransaction, Key: "k0"}, Response: &Response{Replayed: true}},
		}
		c := makeSyntheticChecker(ops, map[int][]logentry.LSN{}, map[logentry.LSN]int{}, nil, map[logentry.LSN]time.Time{}, nil)
		if err := c.groupKeys(); err != nil {
			t.Fatal(err)
		}
		c.checkKeys(c.done())
		if !slices.ContainsFunc(c.violations, func(v Violation) bool { return v.Invariant == "TX-6" }) {
			t.Fatalf("violations = %v, want TX-6 for M=0 replay", c.violations)
		}
	})

	t.Run("M=1 dead-zone replay before first commit is TX-6", func(t *testing.T) {
		ops := []Op{
			// op 0: replay ends BEFORE op 1 even starts!
			{Worker: 0, Invoked: 0, Ended: 1, Outcome: OK, Request: &Request{Method: MethodExecuteTx, Key: "k1"}, Response: &Response{Replayed: true, Results: []StepResult{{Count: 1}}}},
			// op 1: commits key k1 at LSN 10
			{Worker: 1, Invoked: 2, Ended: 3, Outcome: OK, Request: &Request{Method: MethodExecuteTx, Key: "k1"}, Response: &Response{Results: []StepResult{{Count: 1}}}},
		}
		c := makeSyntheticChecker(ops,
			map[int][]logentry.LSN{0: {10}, 1: {10}},
			map[logentry.LSN]int{10: 1},
			[]logentry.LSN{10},
			map[logentry.LSN]time.Time{10: base},
			nil,
		)
		c.marker[0], c.marker[1] = 1, 1
		if err := c.groupKeys(); err != nil {
			t.Fatal(err)
		}
		c.checkKeys(c.done())
		if !slices.ContainsFunc(c.violations, func(v Violation) bool { return v.Invariant == "TX-6" && v.Message != "" }) {
			t.Fatalf("violations = %v, want TX-6 for pre-commit dead-zone replay", c.violations)
		}
	})

	t.Run("M=1 replayed Transaction gives the results of CommitTx.steps", func(t *testing.T) {
		read := StepResult{Count: 2, Rows: [][]Value{{Int64Value(1)}, {Int64Value(2)}}}
		marker := StepResult{Count: 1}
		for _, tc := range []struct {
			name        string
			commitSteps int
			replay      []StepResult
			want        bool
		}{
			{"the tail", 1, []StepResult{marker}, false},
			{"no statement in CommitTx", 0, nil, false},
			{"missing", 1, nil, true},
			{"wrong count", 1, []StepResult{{Count: 2}}, true},
			{"every result", 1, []StepResult{read, marker}, true},
			{"a result without CommitTx.steps", 0, []StepResult{marker}, true},
		} {
			ops := []Op{
				{Worker: 0, Invoked: 0, Ended: 1, Outcome: OK, Request: &Request{Method: MethodTransaction, Key: "ktx", CommitSteps: tc.commitSteps, Steps: []Step{{SQL: "SELECT k FROM t0"}, markerStep(1)}}, Response: &Response{Results: []StepResult{read, marker}}},
				{Worker: 0, Invoked: 2, Ended: 3, Outcome: OK, Request: &Request{Method: MethodTransaction, Key: "ktx"}, Response: &Response{Replayed: true, Results: tc.replay}},
			}
			c := makeSyntheticChecker(ops,
				map[int][]logentry.LSN{0: {10}, 1: {10}},
				nil,
				[]logentry.LSN{10},
				map[logentry.LSN]time.Time{10: base},
				nil,
			)
			if err := c.readRequests(); err != nil {
				t.Fatal(err)
			}
			c.commitOp = map[logentry.LSN]int{10: 0}
			c.checkKeys(c.done())
			got := slices.ContainsFunc(c.violations, func(v Violation) bool { return v.Invariant == "TX-6" })
			if got != tc.want {
				t.Errorf("%s: violations = %v, want TX-6: %t", tc.name, c.violations, tc.want)
			}
		}
	})

	t.Run("M=1 tampered Transaction Emits on replay is TX-6", func(t *testing.T) {
		ops := []Op{
			{Worker: 0, Invoked: 0, Ended: 1, Outcome: OK, Request: &Request{Method: MethodTransaction, Key: "ktx", Steps: []Step{markerStep(1)}}, Response: &Response{Emits: []EmitResult{{EventID: id1, Seq: 1, Receipt: "r1"}}}},
			{Worker: 0, Invoked: 2, Ended: 3, Outcome: OK, Request: &Request{Method: MethodTransaction, Key: "ktx"}, Response: &Response{Replayed: true, Emits: []EmitResult{{EventID: id2, Seq: 1, Receipt: "r1"}}}},
		}
		c := makeSyntheticChecker(ops,
			map[int][]logentry.LSN{0: {10}, 1: {10}},
			nil,
			[]logentry.LSN{10},
			map[logentry.LSN]time.Time{10: base},
			nil,
		)
		if err := c.readRequests(); err != nil {
			t.Fatal(err)
		}
		c.commitOp = map[logentry.LSN]int{10: 0}
		c.checkKeys(c.done())
		if !slices.ContainsFunc(c.violations, func(v Violation) bool { return v.Invariant == "TX-6" }) {
			t.Fatalf("violations = %v, want TX-6 for tampered Transaction Emits on replay", c.violations)
		}
	})

	t.Run("M=2 TTL-separated fresh-marker reuse: clean, stale replay, dead-zone, and SceneResendAfterTTL", func(t *testing.T) {
		build := func(replayRes *Response, deadZone bool) *txChecker {
			ops := []Op{
				// op 0: Epoch 1 commit (m=1, TTL=1s) at LSN 10, t=0s
				{Worker: 0, Invoked: 0, Ended: 1, Outcome: OK, Request: &Request{Method: MethodExecuteTx, Key: "k2", TTLSeconds: 1, Steps: []Step{markerStep(1)}}, Response: &Response{Results: []StepResult{{Count: 1}}, Emits: []EmitResult{{EventID: id1, Seq: 1}}}},
				// op 1: TTL probe at LSN 11, t=2s
				{Worker: 0, Invoked: 2, Ended: 3, Outcome: OK, Request: &Request{Method: MethodExecuteTx, Steps: []Step{markerStep(99)}}, Response: &Response{}},
				// op 2: Epoch 2 commit (m=2, TTL=7200s) at LSN 12, t=2.1s
				{Worker: 0, Invoked: 6, Ended: 7, Outcome: OK, Request: &Request{Method: MethodExecuteTx, Key: "k2", TTLSeconds: longTTLSeconds, Steps: []Step{markerStep(2)}}, Response: &Response{Results: []StepResult{{Count: 2}}, Emits: []EmitResult{{EventID: id2, Seq: 2}}}},
				// op 3: Epoch 2 duplicate replay
				{Worker: 0, Invoked: 8, Ended: 9, Outcome: OK, Request: &Request{Method: MethodExecuteTx, Key: "k2", TTLSeconds: longTTLSeconds, Steps: []Step{markerStep(2)}}, Response: replayRes},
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
			if err := c.readRequests(); err != nil {
				t.Fatal(err)
			}
			c.commitOp = map[logentry.LSN]int{10: 0, 11: 1, 12: 2}
			c.checkKeys(c.done())
			return c
		}

		// Clean M=2: op 3 replays Epoch 2 response.
		clean := build(&Response{Replayed: true, Results: []StepResult{{Count: 2}}, Emits: []EmitResult{{EventID: id2, Seq: 2}}}, false)
		if len(clean.violations) > 0 {
			t.Fatalf("clean M=2 violations = %v, want none", clean.violations)
		}
		if clean.scenes[SceneResendAfterTTL] != 1 {
			t.Errorf("clean M=2 SceneResendAfterTTL = %d, want 1", clean.scenes[SceneResendAfterTTL])
		}

		// Stale replay: op 3 returns Epoch 1 response instead of Epoch 2 response.
		stale := build(&Response{Replayed: true, Results: []StepResult{{Count: 1}}, Emits: []EmitResult{{EventID: id1, Seq: 1}}}, false)
		if !slices.ContainsFunc(stale.violations, func(v Violation) bool { return v.Invariant == "TX-6" }) {
			t.Fatalf("stale M=2 replay violations = %v, want TX-6", stale.violations)
		}

		// Dead-zone replay: op 3 replays between Epoch 1 expiry and Epoch 2 commit.
		dz := build(&Response{Replayed: true, Results: []StepResult{{Count: 1}}}, true)
		if !slices.ContainsFunc(dz.violations, func(v Violation) bool { return v.Invariant == "TX-6" }) {
			t.Fatalf("dead-zone M=2 replay violations = %v, want TX-6", dz.violations)
		}

		// Early Epoch-2 commit before Epoch-1 TTL expiry is caught as TX-6.
		opsEarly := []Op{
			{Worker: 0, Invoked: 0, Ended: 1, Outcome: OK, Request: &Request{Method: MethodExecuteTx, Key: "k2e", TTLSeconds: longTTLSeconds, Steps: []Step{markerStep(1)}}, Response: &Response{}},
			{Worker: 0, Invoked: 2, Ended: 3, Outcome: OK, Request: &Request{Method: MethodExecuteTx, Key: "k2e", TTLSeconds: longTTLSeconds, Steps: []Step{markerStep(2)}}, Response: &Response{}},
		}
		cEarly := makeSyntheticChecker(opsEarly,
			map[int][]logentry.LSN{0: {10}, 1: {11}},
			nil,
			[]logentry.LSN{10, 11},
			map[logentry.LSN]time.Time{10: base, 11: base.Add(time.Second)},
			nil,
		)
		if err := cEarly.readRequests(); err != nil {
			t.Fatal(err)
		}
		cEarly.commitOp = map[logentry.LSN]int{10: 0, 11: 1}
		cEarly.checkKeys(cEarly.done())
		if !slices.ContainsFunc(cEarly.violations, func(v Violation) bool { return v.Invariant == "TX-6" }) {
			t.Fatalf("early Epoch-2 commit violations = %v, want TX-6", cEarly.violations)
		}
	})

	t.Run("M=2 PURGE TENANT-separated dead-zone replay and stale replay are TX-6", func(t *testing.T) {
		runPurged := func(deadZone, stale bool) []Violation {
			ops := []Op{
				{Worker: 0, Invoked: 0, Ended: 1, Outcome: OK, Request: &Request{Method: MethodExecuteTx, Tenant: "t1", Key: "kp", Steps: []Step{markerStepIn("t1", 1)}}, Response: &Response{Results: []StepResult{{Count: 1}}}},
				{Worker: 0, Invoked: 2, Ended: 3, Outcome: OK, Request: &Request{Method: MethodExecuteTx, Tenant: "t1", Steps: []Step{{SQL: "PURGE TENANT"}, markerStepIn("t1", 2)}}, Response: &Response{}},
				{Worker: 0, Invoked: 6, Ended: 7, Outcome: OK, Request: &Request{Method: MethodExecuteTx, Tenant: "t1", Key: "kp", Steps: []Step{markerStepIn("t1", 1)}}, Response: &Response{Results: []StepResult{{Count: 2}}}},
				{Worker: 0, Invoked: 8, Ended: 9, Outcome: OK, Request: &Request{Method: MethodExecuteTx, Tenant: "t1", Key: "kp", Steps: []Step{markerStepIn("t1", 1)}}, Response: &Response{Replayed: true, Results: []StepResult{{Count: 2}}}},
			}
			if deadZone {
				ops[3].Invoked, ops[3].Ended = 4, 5
			}
			if stale {
				ops[3].Response.Results[0].Count = 1
			}
			c := makeSyntheticChecker(ops,
				map[int][]logentry.LSN{0: {10, 12}, 1: {11}, 2: {10, 12}, 3: {10, 12}},
				nil,
				[]logentry.LSN{10, 11, 12},
				map[logentry.LSN]time.Time{10: base, 11: base.Add(time.Millisecond), 12: base.Add(2 * time.Millisecond)},
				nil,
			)
			if err := c.readRequests(); err != nil {
				t.Fatal(err)
			}
			c.commitOp = map[logentry.LSN]int{10: 0, 11: 1, 12: 2}
			c.multiAssigned[10] = true
			c.multiAssigned[12] = true
			c.checkKeys(c.done())
			return c.violations
		}
		if vs := runPurged(false, false); len(vs) > 0 {
			t.Fatalf("clean PURGE M=2 violations = %v, want none", vs)
		}
		if vs := runPurged(true, false); !slices.ContainsFunc(vs, func(v Violation) bool { return v.Invariant == "TX-6" }) {
			t.Fatalf("post-PURGE dead-zone replay violations = %v, want TX-6", vs)
		}
		if vs := runPurged(false, true); !slices.ContainsFunc(vs, func(v Violation) bool { return v.Invariant == "TX-6" }) {
			t.Fatalf("post-PURGE stale Epoch-1 replay violations = %v, want TX-6", vs)
		}
	})

	t.Run("cross-shard clock skew does not mix shard clocks", func(t *testing.T) {
		shardA := shardmap.Default().ShardForTenant(tenantType, "tenant-0")
		shardB := shardmap.GlobalID
		if shardA == shardB {
			t.Fatal("expected distinct shards")
		}
		// Op 0 commits on shardA at t=0s (TTL=1s, expiry=1s).
		// Op 1 commits on shardB at t=10s (skewed ahead of shardA!) before Op 2 starts.
		// Op 2 replays Op 0 on shardA, followed by Op 3 committing on shardA at t=0.5s (still within shardA's TTL!).
		ops := []Op{
			{Worker: 0, Invoked: 0, Ended: 1, Outcome: OK, Request: &Request{Method: MethodExecuteTx, Tenant: "tenant-0", Key: "kskew", TTLSeconds: 1}, Response: &Response{Results: []StepResult{{Count: 1}}}},
			{Worker: 1, Invoked: 1, Ended: 2, Outcome: OK, Request: &Request{Method: MethodExecuteTx}, Response: &Response{}},
			{Worker: 0, Invoked: 3, Ended: 4, Outcome: OK, Request: &Request{Method: MethodExecuteTx, Tenant: "tenant-0", Key: "kskew", TTLSeconds: 1}, Response: &Response{Replayed: true, Results: []StepResult{{Count: 1}}}},
			{Worker: 0, Invoked: 5, Ended: 6, Outcome: OK, Request: &Request{Method: MethodExecuteTx, Tenant: "tenant-0"}, Response: &Response{}},
		}
		shardOf := map[logentry.LSN]string{10: shardA, 11: shardB, 12: shardA}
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
		c.marker[0], c.marker[1], c.marker[2], c.marker[3] = 1, 2, 1, 3
		if err := c.groupKeys(); err != nil {
			t.Fatal(err)
		}
		c.checkKeys(c.done())
		if len(c.violations) > 0 {
			t.Fatalf("valid shardA replay with skewed shardB clock reported violations %v, want none", c.violations)
		}
		if c.scenes[SceneResendAfterTTL] != 0 {
			t.Errorf("skewed shardB clock falsely incremented SceneResendAfterTTL to %d", c.scenes[SceneResendAfterTTL])
		}

		// Conversely, if Op 2 ran again on shardA after shardA expired (t=2s),
		// a lagging shardB commit (t=0.2s) after Op 2 must NOT falsely trigger TX-6.
		opsLag := slices.Clone(ops)
		opsLag[2] = Op{Worker: 0, Invoked: 3, Ended: 4, Outcome: Fail, Reason: reasons.UniqueViolation.Reason(), Request: &Request{Method: MethodExecuteTx, Tenant: "tenant-0", Key: "kskew", TTLSeconds: 1}}
		// Op 1 commits on shardA at t=2s (advancing shardA past expiry!), Op 3 commits on shardB at t=0.2s (lagging!).
		cLag := makeSyntheticChecker(opsLag,
			map[int][]logentry.LSN{0: {10}, 1: {11}, 2: {10}, 3: {12}},
			map[logentry.LSN]int{10: 0, 11: 1, 12: 3},
			[]logentry.LSN{10, 11, 12},
			map[logentry.LSN]time.Time{10: base, 11: base.Add(2 * time.Second), 12: base.Add(200 * time.Millisecond)},
			map[logentry.LSN]string{10: shardA, 11: shardA, 12: shardB},
		)
		cLag.marker[0], cLag.marker[1], cLag.marker[2], cLag.marker[3] = 1, 2, 1, 3
		if err := cLag.groupKeys(); err != nil {
			t.Fatal(err)
		}
		cLag.checkKeys(cLag.done())
		if len(cLag.violations) > 0 {
			t.Fatalf("post-TTL shardA re-execution with lagging shardB clock reported false violations %v, want none", cLag.violations)
		}
	})

	t.Run("KeyReuseProbe verifies IDEMPOTENCY_KEY_REUSED and catches violations", func(t *testing.T) {
		runProbe := func(outcome Outcome, reason string, replayedResp bool, probeCommitted bool) (*txChecker, []Violation) {
			probe := Op{
				Worker: 0, Invoked: 2, Ended: 3, Outcome: outcome, Reason: reason,
				Request: &Request{Method: MethodExecuteTx, Key: "kr", KeyReuseProbe: true},
			}
			if replayedResp {
				probe.Response = &Response{Replayed: true}
			}
			ops := []Op{
				{Worker: 0, Invoked: 0, Ended: 1, Outcome: OK, Request: &Request{Method: MethodExecuteTx, Key: "kr"}, Response: &Response{Results: []StepResult{{Count: 1}}}},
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
			c.marker[0], c.marker[1] = 1, 2
			if err := c.groupKeys(); err != nil {
				t.Fatal(err)
			}
			c.checkKeys(c.done())
			return c, c.violations
		}

		cOK, vsOK := runProbe(Fail, reasons.IdempotencyKeyReused.Reason(), false, false)
		if len(vsOK) > 0 {
			t.Fatalf("clean KeyReuseProbe reported violations %v, want none", vsOK)
		}
		if cOK.scenes[SceneIdempotencyKeyReused] != 1 {
			t.Errorf("clean KeyReuseProbe SceneIdempotencyKeyReused = %d, want 1", cOK.scenes[SceneIdempotencyKeyReused])
		}
		if _, vs := runProbe(OK, "", false, true); !slices.ContainsFunc(vs, func(v Violation) bool { return v.Invariant == "TX-6" }) {
			t.Fatalf("committed KeyReuseProbe violations = %v, want TX-6", vs)
		}
		if _, vs := runProbe(OK, "", true, false); !slices.ContainsFunc(vs, func(v Violation) bool { return v.Invariant == "TX-6" }) {
			t.Fatalf("replayed KeyReuseProbe violations = %v, want TX-6", vs)
		}
		if _, vs := runProbe(Fail, reasons.IdempotencyKeyReused.Reason(), false, true); !slices.ContainsFunc(vs, func(v Violation) bool { return v.Invariant == "TX-6" }) {
			t.Fatalf("IDEMPOTENCY_KEY_REUSED with committed marker violations = %v, want TX-6", vs)
		}

		// Resent fresh-marker KeyReuseProbe whose base tx never committed: sends()
		// attributes the commit to both resends and picks the OK resend in byMarker.
		opsCut := []Op{
			{Worker: 0, Invoked: 0, Ended: 1, Outcome: Fail, Cut: true, Request: &Request{Method: MethodTransaction, Key: "krcut", Steps: []Step{markerStep(1)}}},
			{Worker: 0, Invoked: 2, Ended: 3, Outcome: Unknown, Cut: true, Request: &Request{Method: MethodExecuteTx, Key: "krcut", KeyReuseProbe: true, Steps: []Step{markerStep(2)}}},
			{Worker: 0, Invoked: 4, Ended: 5, Outcome: OK, Request: &Request{Method: MethodExecuteTx, Key: "krcut", KeyReuseProbe: true, Steps: []Step{markerStep(2)}}, Response: &Response{Results: []StepResult{{Count: 1}}}},
		}
		cCut := makeSyntheticChecker(opsCut, map[int][]logentry.LSN{}, nil, []logentry.LSN{10}, map[logentry.LSN]time.Time{10: base}, nil)
		if err := cCut.readRequests(); err != nil {
			t.Fatal(err)
		}
		if got := cCut.byMarker[2]; got != 2 {
			t.Fatalf("byMarker[2] = %d, want 2 (OK resend)", got)
		}
		if got := cCut.sends(2); !slices.Equal(got, []int{1, 2}) {
			t.Fatalf("sends(2) = %v, want [1 2]", got)
		}

		// A Transaction probe with another idempotency_fingerprint whose base
		// failed: its first send commits its marker, and its client cuts
		// after CommitTx. The resend gets the first response of the probe
		// replayed at BeginTx, and sends no marker. It takes the marker of
		// the first send, so the commit is its own, and no violation.
		fp0, fp1 := fingerprintFor("krfp", 0), fingerprintFor("krfp", 1)
		opsFp := []Op{
			{Worker: 0, Invoked: 0, Ended: 1, Outcome: Fail, Reason: reasons.TxConflict.Reason(), Request: &Request{Method: MethodTransaction, Tenant: "t1", Key: "krfp", TTLSeconds: longTTLSeconds, Fingerprint: fp0, Steps: []Step{markerStepIn("t1", 1)}}},
			{Worker: 0, Invoked: 2, Ended: 3, Outcome: Unknown, Cut: true, Request: &Request{Method: MethodTransaction, Tenant: "t1", Key: "krfp", TTLSeconds: longTTLSeconds, Fingerprint: fp1, FailsWith: reasons.IdempotencyKeyReused.Reason(), Steps: []Step{markerStepIn("t1", 2)}}},
			{Worker: 0, Invoked: 4, Ended: 5, Outcome: OK, Request: &Request{Method: MethodTransaction, Tenant: "t1", Key: "krfp", TTLSeconds: longTTLSeconds, Fingerprint: fp1, FailsWith: reasons.IdempotencyKeyReused.Reason()}, Response: &Response{Replayed: true}},
		}
		cFp := makeSyntheticChecker(opsFp, map[int][]logentry.LSN{1: {10}}, map[logentry.LSN]int{10: 1}, []logentry.LSN{10}, map[logentry.LSN]time.Time{10: base}, nil)
		if err := cFp.readRequests(); err != nil {
			t.Fatal(err)
		}
		if got := cFp.sends(1); !slices.Equal(got, []int{1, 2}) {
			t.Fatalf("sends(1) = %v, want [1 2]", got)
		}
		if got := cFp.byMarker[2]; got != 1 {
			t.Fatalf("byMarker[2] = %d, want 1, the send that sent the marker", got)
		}
		cFp.checkKeys(cFp.done())
		if len(cFp.violations) > 0 {
			t.Fatalf("replay of the own commit of a probe reported violations %v, want none", cFp.violations)
		}

		// Fresh-marker Epoch-2 op arriving before Epoch-1 expires (e.g. backward
		// clock jump) legitimately receives IDEMPOTENCY_KEY_REUSED with zero violations.
		opsBack := []Op{
			{Worker: 0, Invoked: 0, Ended: 1, Outcome: OK, Request: &Request{Method: MethodExecuteTx, Key: "kback", TTLSeconds: 1, Steps: []Step{markerStep(1)}}, Response: &Response{Results: []StepResult{{Count: 1}}}},
			{Worker: 0, Invoked: 2, Ended: 3, Outcome: Fail, Reason: reasons.IdempotencyKeyReused.Reason(), Request: &Request{Method: MethodExecuteTx, Key: "kback", TTLSeconds: longTTLSeconds, Steps: []Step{markerStep(2)}}},
			{Worker: 0, Invoked: 4, Ended: 5, Outcome: OK, Request: &Request{Method: MethodExecuteTx, Steps: []Step{markerStep(3)}}, Response: &Response{}},
		}
		cBack := makeSyntheticChecker(opsBack,
			map[int][]logentry.LSN{0: {10}, 2: {11}},
			nil,
			[]logentry.LSN{10, 11},
			map[logentry.LSN]time.Time{10: base, 11: base.Add(200 * time.Millisecond)},
			nil,
		)
		if err := cBack.readRequests(); err != nil {
			t.Fatal(err)
		}
		cBack.commitOp = map[logentry.LSN]int{10: 0, 11: 2}
		cBack.checkKeys(cBack.done())
		if len(cBack.violations) > 0 {
			t.Fatalf("fresh-marker Epoch-2 rejected before expiry reported violations %v, want none", cBack.violations)
		}
	})

	t.Run("M=2 streamcheck checkEmitResults catches tampered Seq/EventID without skipping", func(t *testing.T) {
		var ev1ID, ev2ID [16]byte
		ev1ID[6], ev1ID[8], ev1ID[15] = 0x70, 0x80, 1
		ev2ID[6], ev2ID[8], ev2ID[15] = 0x70, 0x80, 2
		emitMut := []Emit{{Stream: keepStream, Type: "e", Payload: []byte("m2p")}}
		runEmitCheck := func(tamperSeq bool) []Violation {
			e2Seq := uint64(2)
			if tamperSeq {
				e2Seq = 99
			}
			ops := []Op{
				{Worker: 0, Invoked: 0, Ended: 1, Outcome: OK, Request: &Request{Method: MethodExecuteTx, Tenant: "t1", Key: "ke", Steps: []Step{markerStepIn("t1", 1)}, Emits: emitMut}, Response: &Response{Emits: []EmitResult{{EventID: eventIDText(ev1ID), Seq: 1}}}},
				{Worker: 0, Invoked: 2, Ended: 3, Outcome: OK, Request: &Request{Method: MethodExecuteTx, Tenant: "t1", Steps: []Step{{SQL: "PURGE TENANT"}, markerStepIn("t1", 2)}}, Response: &Response{}},
				{Worker: 0, Invoked: 4, Ended: 5, Outcome: OK, Request: &Request{Method: MethodExecuteTx, Tenant: "t1", Key: "ke", Steps: []Step{markerStepIn("t1", 1)}, Emits: emitMut}, Response: &Response{Emits: []EmitResult{{EventID: eventIDText(ev2ID), Seq: e2Seq}}}},
			}
			c := makeSyntheticChecker(ops,
				map[int][]logentry.LSN{0: {10, 12}, 1: {11}, 2: {10, 12}},
				nil,
				[]logentry.LSN{10, 11, 12},
				map[logentry.LSN]time.Time{10: base, 11: base.Add(time.Millisecond), 12: base.Add(2 * time.Millisecond)},
				nil,
			)
			c.streams = newStreamChecker()
			c.streams.appended[10] = []*committedEvent{{lsn: 10, event: logentry.StreamEvent{EventID: ev1ID, Seq: 1, Payload: loadEventBytes("e", "m2p")}}}
			c.streams.appended[12] = []*committedEvent{{lsn: 12, event: logentry.StreamEvent{EventID: ev2ID, Seq: 2, Payload: loadEventBytes("e", "m2p")}}}
			if err := c.readRequests(); err != nil {
				t.Fatal(err)
			}
			c.commitOp = map[logentry.LSN]int{10: 0, 11: 1, 12: 2}
			c.multiAssigned[10] = true
			c.multiAssigned[12] = true
			if err := c.checkEmitResults(); err != nil {
				t.Fatal(err)
			}
			return c.violations
		}
		if vs := runEmitCheck(false); len(vs) > 0 {
			t.Fatalf("clean M=2 checkEmitResults violations = %v, want none", vs)
		}
		if vs := runEmitCheck(true); !slices.ContainsFunc(vs, func(v Violation) bool { return v.Invariant == "EV-1" }) {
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
	tx := func(invoked int, ttl int64, o Outcome, steps ...Step) Op {
		op := Op{Worker: 0, Invoked: invoked, Ended: invoked + 1, Outcome: o, Request: &Request{Method: MethodTransaction, Tenant: "t1", Key: "k", TTLSeconds: ttl, Steps: steps}}
		if o == OK {
			op.Response = &Response{}
		} else {
			op.Error = "unavailable: connect: connection refused"
		}
		return op
	}

	t.Run("the first send of the reuse after the TTL sent no marker", func(t *testing.T) {
		ops := []Op{
			tx(0, shortTTLSeconds, OK, markerStepIn("t1", 1)),
			{Worker: 0, Invoked: 2, Ended: 3, Outcome: OK, Request: &Request{Method: MethodExecuteTx, Tenant: "t1", Steps: []Step{markerStepIn("t1", 99)}}, Response: &Response{}},
			tx(4, longTTLSeconds, Fail),
			tx(6, longTTLSeconds, OK, markerStepIn("t1", 2)),
		}
		c := makeSyntheticChecker(ops,
			map[int][]logentry.LSN{0: {10}, 1: {11}, 2: {12}, 3: {12}},
			nil,
			[]logentry.LSN{10, 11, 12},
			map[logentry.LSN]time.Time{10: base, 11: base.Add(2 * time.Second), 12: base.Add(2100 * time.Millisecond)},
			nil,
		)
		if err := c.readRequests(); err != nil {
			t.Fatal(err)
		}
		if c.group[2] != c.group[3] || c.group[2] == c.group[0] || c.marker[2] != 2 {
			t.Fatalf("operation 2 is in the group %d with the marker %d, operation 0 in the group %d, and operation 3 in the group %d: want operation 2 in the group of operation 3, with the marker 2", c.group[2], c.marker[2], c.group[0], c.group[3])
		}
		c.commitOp = map[logentry.LSN]int{10: 0, 11: 1, 12: 3}
		c.checkKeys(c.done())
		if len(c.violations) > 0 {
			t.Fatalf("violations = %v, want none", c.violations)
		}
	})

	t.Run("no send of either request sent a marker", func(t *testing.T) {
		ops := []Op{tx(0, shortTTLSeconds, Fail), tx(2, longTTLSeconds, Fail), tx(4, longTTLSeconds, Fail)}
		c := makeSyntheticChecker(ops, map[int][]logentry.LSN{}, nil, nil, map[logentry.LSN]time.Time{}, nil)
		if err := c.readRequests(); err != nil {
			t.Fatal(err)
		}
		if want := []int{0, 1, 1}; !slices.Equal(c.group, want) {
			t.Fatalf("groups = %v, want %v", c.group, want)
		}
	})

	t.Run("a send without a marker whose TTL two markers of the key have is a load error", func(t *testing.T) {
		ops := []Op{
			tx(0, longTTLSeconds, OK, markerStepIn("t1", 1)),
			tx(2, longTTLSeconds, OK, markerStepIn("t1", 2)),
			tx(4, longTTLSeconds, Fail),
		}
		c := makeSyntheticChecker(ops, map[int][]logentry.LSN{}, nil, nil, map[logentry.LSN]time.Time{}, nil)
		if err := c.readRequests(); err == nil {
			t.Fatalf("readRequests grouped operation 2 into the group %d, want an error", c.group[2])
		}
	})
}

// TX-6: a replay of a key whose RowErrors, or whose input rows of the rows
// of RETURNING, are not those of the first response of the key.
func TestCheckTransactionsReportsAReplayWithOtherRowErrors(t *testing.T) {
	ops, commits, _ := skipScript(t)
	first := ops[skKey].Response.Results[0]
	if len(first.RowErrors) != 1 {
		t.Fatalf("the first send of the key of the skip script skipped %v, want one row", first.RowErrors)
	}
	for _, edit := range []func(*StepResult){
		func(r *StepResult) { r.RowErrors[0].Message = "another message" },
		func(r *StepResult) { r.RowErrors[0].Metadata = map[string]string{"constraint": "other"} },
		func(r *StepResult) { r.ReturnedRowIndices = []uint32{0} },
	} {
		edited := slices.Clone(ops)
		res := *edited[skKeyAgain].Response
		res.Results = slices.Clone(res.Results)
		got := res.Results[0]
		got.RowErrors = slices.Clone(got.RowErrors)
		edit(&got)
		res.Results[0] = got
		edited[skKeyAgain].Response = &res
		checkReports(t, edited, commits, "TX-6", fmt.Sprintf("operation %d got a replayed response of the key \"key-skip\"", skKeyAgain), "for statement 0, and the replay")
	}
}
