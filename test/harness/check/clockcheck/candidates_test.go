package clockcheck_test

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/clockcheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// twoLives returns two one-minute lives, where the clock of the second starts
// at secondWall.
func twoLives(secondWall time.Time) []workload.LifeClock {
	return []workload.LifeClock{
		{Life: 0, WallStart: baseTime, WallEnd: baseTime.Add(time.Minute), MonoElapsed: time.Minute},
		{Life: 1, WallStart: secondWall, WallEnd: secondWall.Add(time.Minute), MonoElapsed: time.Minute},
	}
}

// keyedSend is the send id of the key "k" in life, answered before the next
// send starts. An Unknown send is a Transaction, which can be a second run
// that did not commit.
func keyedSend(id, life int, outcome history.Outcome, reason string) history.Op {
	var body history.RequestBody = history.ExecuteTxRequest{Key: opt.Some("k")}
	if outcome == history.Unknown {
		body = history.TransactionRequest{Key: opt.Some("k"), Steps: []history.Step{{SQL: "SELECT 1"}}}
	}
	return history.Op{ID: id, Invoked: 2 * id, Ended: 2*id + 1, Outcome: outcome, Reason: reason, Request: &history.Request{Life: life, Body: body}}
}

func TestSecondRunNeedsEveryCandidateBeforeIt(t *testing.T) {
	ref := checkcore.CommitRef{Shard: shardmap.GlobalID, LSN: 1}
	run := func(t *testing.T, ops []history.Op, cands []int) []history.Violation {
		t.Helper()
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shardmap.GlobalID: {{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime,
					logentry.TablePut{Key: mustIdemKey(t, "k"), Value: mustEncodeIdemVal(baseTime, baseTime.Add(time.Hour))})}},
			},
			Ops:       ops,
			CommitOps: candidates(map[checkcore.CommitRef][]int{ref: cands}),
			Lives:     twoLives(baseTime.Add(time.Minute)),
		})
		if err != nil {
			t.Fatal(err)
		}
		return vs
	}

	for _, lastLife := range []int{0, 1} {
		requireNoViolations(t, run(t, []history.Op{
			keyedSend(0, 0, history.Unknown, ""),
			keyedSend(1, lastLife, history.Unknown, ""),
		}, []int{0, 1}))
		requireNoViolations(t, run(t, []history.Op{
			keyedSend(0, 0, history.Fail, "TX_CONFLICT"),
			keyedSend(1, 0, history.Unknown, ""),
			keyedSend(2, lastLife, history.Unknown, ""),
		}, []int{1, 2}))
	}
	requireViolation(t, run(t, []history.Op{
		keyedSend(0, 0, history.OK, ""),
		keyedSend(1, 0, history.Fail, "NOT_NULL_VIOLATION"),
	}, []int{0}), "TX-6", "bounded deletion clock")
	// A commit with no candidate send proves nothing about a later send.
	requireNoViolations(t, run(t, []history.Op{keyedSend(0, 0, history.Fail, "NOT_NULL_VIOLATION")}, nil))
	// A candidate whose outcome is Unknown does not prove that it committed
	// before a later send of the same life.
	requireNoViolations(t, run(t, []history.Op{
		keyedSend(0, 0, history.Unknown, ""),
		keyedSend(1, 0, history.Fail, "NOT_NULL_VIOLATION"),
	}, []int{0}))
	// An OK answer after the start of a later send does not bound the commit.
	late := keyedSend(0, 0, history.OK, "")
	late.Ended = 5
	requireNoViolations(t, run(t, []history.Op{late, keyedSend(1, 0, history.Fail, "NOT_NULL_VIOLATION")}, []int{0}))
}

func TestEpochEndNeedsEveryCandidateAfterTheRerun(t *testing.T) {
	commit := checkcore.CommitRef{Shard: shardmap.GlobalID, LSN: 1}
	end := checkcore.CommitRef{Shard: shardmap.GlobalID, LSN: 2}
	ops := []history.Op{
		keyedSend(0, 0, history.OK, ""),
		keyedSend(1, 0, history.OK, ""),
		keyedSend(2, 0, history.Fail, "NOT_NULL_VIOLATION"),
		keyedSend(3, 0, history.OK, ""),
		keyedSend(4, 0, history.OK, ""),
	}
	run := func(endCands []int) []history.Violation {
		key := mustIdemKey(t, "k")
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shardmap.GlobalID: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime,
						logentry.TablePut{Key: key, Value: mustEncodeIdemVal(baseTime, baseTime.Add(time.Hour))})},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(time.Second), baseTime.Add(time.Second),
						logentry.TableDeleteRange{Lower: key, Upper: append(mustIdemKey(t, "k"), 0)})},
				},
			},
			Ops:       ops,
			CommitOps: candidates(map[checkcore.CommitRef][]int{commit: {0}, end: endCands}),
			Lives:     twoLives(baseTime.Add(time.Minute)),
		})
		if err != nil {
			t.Fatal(err)
		}
		return vs
	}
	// Send 1 ended before the rerun, so the key may have been free for it.
	requireNoViolations(t, run([]int{3, 1}))
	requireViolation(t, run([]int{3, 4}), "TX-6", "bounded deletion clock")
}

func TestAssignWindowsSpansTheLivesOfTheCandidates(t *testing.T) {
	later := baseTime.Add(48 * time.Hour)
	ref := checkcore.CommitRef{Shard: shard0, LSN: 1}
	ops := []history.Op{
		keyedSend(0, 0, history.Unknown, ""),
		keyedSend(1, 1, history.Unknown, ""),
	}
	for _, cands := range [][]int{{0, 1}, {1, 0}} {
		for _, date := range []time.Time{baseTime.Add(time.Second), later.Add(time.Second)} {
			vs, err := clockcheck.Check(clockcheck.Input{
				CommitsByShard: map[ids.ShardID][]history.Commit{
					shard0: {{LSN: 1, Data: mustEncodeEntry(t, date, date)}},
				},
				Ops:       ops,
				CommitOps: candidates(map[checkcore.CommitRef][]int{ref: cands}),
				Lives:     twoLives(later),
			})
			if err != nil {
				t.Fatal(err)
			}
			requireNoViolations(t, vs)
		}
	}
}

func TestRangeDeleteClearsConvergedTenantBytes(t *testing.T) {
	const streamID = ids.ObjectID(70)
	const consumerID = ids.ObjectID(71)
	at := ids.EpochMicrosOf(baseTime)
	evID := [16]byte{0x74}
	tenant := keyspace.NoTenant()
	dlqKey, err := consumerkey.ConsumerDLQKey(consumerID, tenant, at, evID)
	if err != nil {
		t.Fatal(err)
	}
	dlqVal := consumerkey.EncodeConsumerDeadLetter(consumerkey.ConsumerDeadLetter{
		Event:  consumerkey.ConsumerEvent{StreamEventRef: streamkey.StreamEventRef{Pos: 1, Size: 100 << 10}, Seq: 1, Stamp: ids.StampOf(baseTime), EmittedAt: at, VisibleAt: at},
		Reason: consumerkey.DeadLetterMaxDeliver,
	})
	cs := mustNewConsumer(streamID, consumerID)
	cs.MaxInflight = opt.None[uint64]()
	cs.MaxInflightPerTenant = opt.Some[uint64](16)
	cs.DeadLetterMaxAge = opt.Some(ids.DurationMicros((2 * time.Hour).Microseconds()))
	cs.DeadLetterMaxSizePerTenant = opt.Some[uint64](1 << 20)
	metaKey := consumerkey.ConsumerShardMetaKey(consumerID)
	metaUpper := append(append([]byte(nil), metaKey...), 0xff)
	ref := func(lsn logentry.LSN) checkcore.CommitRef { return checkcore.CommitRef{Shard: shard0, LSN: lsn} }
	run := func(second ...logentry.Mutation) []history.Violation {
		later := baseTime.Add(48 * time.Hour)
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime,
						mustDescPut(t, cs),
						logentry.StreamAppend{Stream: streamID, Position: 1, Events: [][]byte{mustStreamEventSized(t, evID, 1, at, 100<<10)}},
						logentry.TablePut{Key: dlqKey, Value: dlqVal},
						logentry.TablePut{Key: metaKey, Value: consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{ConvergedPerTenantBytes: 2 << 20})})},
					{LSN: 2, Data: mustEncodeEntry(t, later, later, second...)},
					{LSN: 3, Data: mustEncodeEntry(t, later.Add(time.Microsecond), later, logentry.TableDelete{Key: dlqKey})},
				},
			},
			Ops:       []history.Op{keyedSend(0, 0, history.OK, ""), keyedSend(1, 0, history.OK, ""), keyedSend(2, 0, history.OK, "")},
			CommitOps: oneSend(map[checkcore.CommitRef]int{ref(1): 0, ref(2): 1, ref(3): 2}),
			Lives: []workload.LifeClock{{Life: 0, WallStart: baseTime, WallEnd: baseTime.Add(time.Minute), MonoElapsed: time.Minute, Moves: []workload.ClockMove{
				{Kind: workload.ClockSet{Target: baseTime}, AfterEvents: opt.Some(0), WallAfter: opt.Some(baseTime)},
				{Kind: workload.ClockSet{Target: later}, BeforeEvents: 2, AfterEvents: opt.Some(2), BeforeMono: 10 * time.Second, AfterMono: 10 * time.Second, WallAfter: opt.Some(later)},
			}}},
		})
		if err != nil {
			t.Fatal(err)
		}
		return vs
	}
	// The converged bytes exceed the limit, so the deletion is a size eviction.
	requireNoViolations(t, run())
	requireViolation(t, run(logentry.TableDeleteRange{Lower: metaKey, Upper: metaUpper}), "EV-2", "consumer 71")
}
