package clockcheck_test

import (
	"encoding/binary"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/clockcheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

var (
	baseTime = time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	shard0   = shardmap.Default().Ranges[0].ShardID
)

func mustEncodeEntry(t *testing.T, stamp, date time.Time, muts ...logentry.Mutation) []byte {
	t.Helper()
	var dateOpt opt.Val[ids.EpochMicros]
	if !date.Equal(stamp) {
		dateOpt = opt.Some(ids.EpochMicrosOf(date))
	}
	data, err := logentry.EncodeEntry(logentry.Entry{
		LeaderTime: ids.StampOf(stamp),
		Date:       dateOpt,
		Mutations:  muts,
	})
	if err != nil {
		t.Fatalf("EncodeEntry: %v", err)
	}
	return data
}

func mustEncodeRawEntry(t *testing.T, stamp time.Time, dateMicros *int64) []byte {
	t.Helper()
	msg := &internalv1.Entry{
		LeaderTime: timestamppb.New(stamp),
		DateMicros: dateMicros,
	}
	data, err := proto.Marshal(msg)
	if err != nil {
		t.Fatalf("proto.Marshal: %v", err)
	}
	return data
}

func mustEncodeIdemVal(committed, expires time.Time) []byte {
	buf := make([]byte, 1+32+8+8)
	buf[0] = 0x01
	binary.BigEndian.PutUint64(buf[33:41], uint64(committed.UnixNano()))
	binary.BigEndian.PutUint64(buf[41:49], uint64(expires.UnixNano()))
	return buf
}

func mustIdemKey(t *testing.T, raw string) []byte {
	t.Helper()
	pfx, err := keyspace.IdempotencyKeyPrefix(keyspace.NoTenant())
	if err != nil {
		t.Fatalf("IdempotencyKeyPrefix: %v", err)
	}
	return append(pfx, raw...)
}

func mustStreamEventSized(t *testing.T, evID [16]byte, seq ids.StreamSeq, at ids.EpochMicros, size int) []byte {
	t.Helper()
	payload := logentry.NewEventBytes(make([]byte, size))
	data, err := logentry.EncodeStreamEvent(logentry.StreamEvent{
		EventID:   evID,
		Seq:       seq,
		EmittedAt: at,
		VisibleAt: at,
		Payload:   payload,
	})
	if err != nil {
		t.Fatalf("EncodeStreamEvent: %v", err)
	}
	return data
}

func mustStreamEvent(t *testing.T, evID [16]byte, seq ids.StreamSeq, at ids.EpochMicros) []byte {
	return mustStreamEventSized(t, evID, seq, at, len("payload-bytes"))
}

func mustDescPut(t *testing.T, d catalog.Descriptor) logentry.TablePut {
	t.Helper()
	val, err := catalog.EncodeDescriptor(d)
	if err != nil {
		t.Fatalf("EncodeDescriptor: %v", err)
	}
	return logentry.TablePut{Key: catalog.DescriptorKey(d.Object().ID), Value: val}
}

func mustNewConsumer(streamID, consumerID ids.ObjectID) *catalog.Consumer {
	cs := catalog.NewConsumer(streamID, "main", "c")
	cs.ID = consumerID
	cs.Start = catalog.StartEarliest{}
	cs.MaxInflight = opt.Some[uint64](16)
	cs.AckWait = catalog.ConsumerAckWaitMinMicros
	cs.MaxDeliver = 3
	cs.RetryDelayMin = catalog.ConsumerRetryDelayMinMicros
	cs.RetryDelayMax = catalog.ConsumerRetryDelayMinMicros
	return cs
}

func requireViolation(t *testing.T, vs []history.Violation, inv, substr string) {
	t.Helper()
	for _, v := range vs {
		if v.Invariant == inv && (substr == "" || strings.Contains(v.Message, substr)) {
			return
		}
	}
	t.Fatalf("violations = %v, want invariant %s containing %q", vs, inv, substr)
}

func requireNoViolations(t *testing.T, vs []history.Violation) {
	t.Helper()
	if len(vs) != 0 {
		t.Fatalf("violations = %v, want none", vs)
	}
}

func TestStampAndDateRules(t *testing.T) {
	t.Run("raw date_micros equal to stamp rejected", func(t *testing.T) {
		eq := ids.StampOf(baseTime).EpochMicros()
		raw := int64(eq)
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {{LSN: 1, Data: mustEncodeRawEntry(t, baseTime, &raw)}},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vs, "TX-7", "equal to its stamp")
	})

	t.Run("distinct date_micros different from stamp accepted", func(t *testing.T) {
		older := baseTime.Add(-time.Hour)
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {{LSN: 1, Data: mustEncodeEntry(t, baseTime, older)}},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		requireNoViolations(t, vs)
	})

	t.Run("non-strictly growing stamps per shard rejected", func(t *testing.T) {
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime)},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime, baseTime)},
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vs, "TX-7", "not after stamp")
	})

	t.Run("entry date after stamp rejected", func(t *testing.T) {
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime.Add(time.Second))}},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vs, "TX-7", "after its stamp")
	})

	t.Run("entry date outside harness clock interval rejected and inside accepted", func(t *testing.T) {
		lc := workload.LifeClock{
			Life:        0,
			WallStart:   baseTime,
			WallEnd:     baseTime.Add(time.Second),
			MonoElapsed: time.Second,
			Moves: []workload.ClockMove{
				{Kind: workload.ClockSet{Target: baseTime.Add(24 * time.Hour)}, BeforeEvents: 0, AfterEvents: 0, BeforeMono: 0, AfterMono: 0, WallAfter: baseTime.Add(24 * time.Hour)},
				{Kind: workload.ClockAdvance{By: 2 * time.Minute}, BeforeEvents: 2, AfterEvents: 2, BeforeMono: 100 * time.Millisecond, AfterMono: 100 * time.Millisecond, WallAfter: baseTime.Add(24*time.Hour + 2*time.Minute)},
			},
		}
		op0 := history.Op{ID: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}}
		op1 := history.Op{ID: 1, Invoked: 2, Ended: 3, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}}

		vsOK, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime.Add(24*time.Hour), baseTime.Add(24*time.Hour))},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(24*time.Hour+2*time.Minute), baseTime.Add(24*time.Hour+2*time.Minute))},
				},
			},
			Ops:      []history.Op{op0, op1},
			CommitOp: map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1},
			Lives:    []workload.LifeClock{lc},
		})
		if err != nil {
			t.Fatal(err)
		}
		requireNoViolations(t, vsOK)

		vsBad, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour), baseTime.Add(48*time.Hour))},
				},
			},
			Ops:      []history.Op{op0},
			CommitOp: map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0},
			Lives:    []workload.LifeClock{lc},
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vsBad, "TX-7", "outside every reachable harness clock interval")
	})

	t.Run("clock shift allows shifted date and rejects unshifted mismatch", func(t *testing.T) {
		lc := workload.LifeClock{
			Life:        0,
			WallStart:   baseTime,
			WallEnd:     baseTime.Add(time.Second),
			MonoElapsed: time.Second,
			Moves: []workload.ClockMove{
				{Kind: workload.ClockShift{By: 48 * time.Hour}, BeforeEvents: 0, AfterEvents: 2, BeforeMono: 0, AfterMono: 0},
			},
		}
		vsOK, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {{LSN: 1, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour), baseTime.Add(48*time.Hour))}},
			},
			Lives: []workload.LifeClock{lc},
		})
		if err != nil {
			t.Fatal(err)
		}
		requireNoViolations(t, vsOK)

		vsBad, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {{LSN: 1, Data: mustEncodeEntry(t, baseTime.Add(6*time.Hour), baseTime.Add(6*time.Hour))}},
			},
			Lives: []workload.LifeClock{lc},
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vsBad, "TX-7", "outside every reachable harness clock interval")
	})
}

func TestDeletionBoundedByDModel(t *testing.T) {
	// Jump W ahead by 2 days with only 1 minute real elapsed: D grows by at
	// most 25 minutes, so deleting a 2h TTL deadline must fail (even though W
	// is far past it). Advancing M by 10m allows D to grow by 250m (> 2h).
	makeLives := func(advance time.Duration) ([]workload.LifeClock, []history.Op) {
		moves := []workload.ClockMove{
			{Kind: workload.ClockSet{Target: baseTime}, BeforeEvents: 0, AfterEvents: 0, BeforeMono: 0, AfterMono: 0, WallAfter: baseTime},
			{Kind: workload.ClockSet{Target: baseTime.Add(48 * time.Hour)}, BeforeEvents: 2, AfterEvents: 2, BeforeMono: 10 * time.Second, AfterMono: 10 * time.Second, WallAfter: baseTime.Add(48 * time.Hour)},
		}
		evEnd := 3
		if advance > 0 {
			moves = append(moves, workload.ClockMove{Kind: workload.ClockAdvance{By: advance}, BeforeEvents: 2, AfterEvents: 2, BeforeMono: 20 * time.Second, AfterMono: 20 * time.Second, WallAfter: baseTime.Add(48*time.Hour + advance)})
		}
		lc := workload.LifeClock{
			Life:        0,
			WallStart:   baseTime,
			WallEnd:     baseTime.Add(time.Minute),
			MonoElapsed: time.Minute,
			Moves:       moves,
		}
		ops := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}},
			{ID: 1, Invoked: 2, Ended: evEnd, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}},
		}
		return []workload.LifeClock{lc}, ops
	}

	t.Run("table TTL rejected after W but before Dmax and accepted after advance", func(t *testing.T) {
		deadline := ids.EpochMicrosOf(baseTime.Add(2 * time.Hour))
		lives, ops := makeLives(0)
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime)},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour), baseTime.Add(48*time.Hour))},
				},
			},
			Ops:          ops,
			CommitOp:     map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1},
			Lives:        lives,
			TTLDeletions: []clockcheck.TTLDeletion{{Shard: shard0, LSN: 2, Deadline: deadline}},
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vs, "JB-5", "table TTL")

		livesOK, opsOK := makeLives(10 * time.Minute)
		vsOK, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime)},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour+10*time.Minute), baseTime.Add(48*time.Hour+10*time.Minute))},
				},
			},
			Ops:          opsOK,
			CommitOp:     map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1},
			Lives:        livesOK,
			TTLDeletions: []clockcheck.TTLDeletion{{Shard: shard0, LSN: 2, Deadline: deadline}},
		})
		if err != nil {
			t.Fatal(err)
		}
		requireNoViolations(t, vsOK)
	})

	t.Run("clean restart preserves Dmax while killed restart resets D to W", func(t *testing.T) {
		mk := func(prevKilled bool) []history.Violation {
			lives := []workload.LifeClock{
				{
					Life:        0,
					WallStart:   baseTime,
					WallEnd:     baseTime.Add(10 * time.Second),
					MonoElapsed: 10 * time.Second,
					Moves: []workload.ClockMove{
						{Kind: workload.ClockSet{Target: baseTime}, BeforeEvents: 0, AfterEvents: 0, BeforeMono: 0, AfterMono: 0, WallAfter: baseTime},
					},
				},
				{
					Life:        1,
					PrevKilled:  prevKilled,
					WallStart:   baseTime.Add(48 * time.Hour),
					WallEnd:     baseTime.Add(48*time.Hour + 10*time.Second),
					MonoElapsed: 10 * time.Second,
					Moves: []workload.ClockMove{
						{Kind: workload.ClockSet{Target: baseTime.Add(48 * time.Hour)}, BeforeEvents: 0, AfterEvents: 0, BeforeMono: 0, AfterMono: 0, WallAfter: baseTime.Add(48 * time.Hour)},
					},
				},
			}
			ops := []history.Op{
				{ID: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}},
				{ID: 1, Invoked: 2, Ended: 3, Outcome: history.OK, Request: &history.Request{Life: 1, Body: history.ExecuteTxRequest{}}},
			}
			vs, err := clockcheck.Check(clockcheck.Input{
				CommitsByShard: map[ids.ShardID][]history.Commit{
					shard0: {
						{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime)},
						{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour), baseTime.Add(48*time.Hour))},
					},
				},
				Ops:          ops,
				CommitOp:     map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1},
				Lives:        lives,
				TTLDeletions: []clockcheck.TTLDeletion{{Shard: shard0, LSN: 2, Deadline: ids.EpochMicrosOf(baseTime.Add(2 * time.Hour))}},
			})
			if err != nil {
				t.Fatal(err)
			}
			return vs
		}
		requireViolation(t, mk(false), "JB-5", "table TTL")
		requireNoViolations(t, mk(true))
	})

	t.Run("stream max_age deletion checked and max_size exempted", func(t *testing.T) {
		const streamID = ids.ObjectID(10)
		evID := [16]byte{1, 2, 3}
		visAt := ids.EpochMicrosOf(baseTime)
		visKey, err := streamkey.StreamByVisibleAtKey(streamID, keyspace.NoTenant(), ids.StampOf(baseTime), visAt, 1)
		if err != nil {
			t.Fatal(err)
		}
		visVal := streamkey.EncodeStreamByVisibleAtValue(streamkey.StreamByVisibleAtValue{
			StreamEventRef: streamkey.StreamEventRef{Pos: 1, Size: 64},
			EmittedAt:      visAt,
			EventID:        evID,
		})
		run := func(maxSize opt.Val[uint64], advance time.Duration) []history.Violation {
			st := catalog.NewStream(streamID)
			st.MaxAge = opt.Some(ids.DurationMicros((2 * time.Hour).Microseconds()))
			st.MaxSize = maxSize
			evBytes := [][]byte{mustStreamEvent(t, evID, 1, visAt)}
			muts := []logentry.Mutation{
				mustDescPut(t, st),
				logentry.StreamAppend{Stream: streamID, Position: 1, Events: evBytes},
				logentry.TablePut{Key: visKey, Value: visVal},
			}
			if maxSize.IsSome() {
				evID2 := [16]byte{1, 2, 4}
				visKey2, err := streamkey.StreamByVisibleAtKey(streamID, keyspace.NoTenant(), ids.StampOf(baseTime), visAt, 2)
				if err != nil {
					t.Fatal(err)
				}
				visVal2 := streamkey.EncodeStreamByVisibleAtValue(streamkey.StreamByVisibleAtValue{
					StreamEventRef: streamkey.StreamEventRef{Pos: 2, Size: 600 << 10},
					EmittedAt:      visAt,
					EventID:        evID2,
				})
				muts[1] = logentry.StreamAppend{Stream: streamID, Position: 1, Events: [][]byte{
					mustStreamEventSized(t, evID, 1, visAt, 600<<10),
					mustStreamEventSized(t, evID2, 2, visAt, 600<<10),
				}}
				muts = append(muts, logentry.TablePut{Key: visKey2, Value: visVal2})
			}
			lives, ops := makeLives(advance)
			vs, err := clockcheck.Check(clockcheck.Input{
				CommitsByShard: map[ids.ShardID][]history.Commit{
					shard0: {
						{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, muts...)},
						{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour+advance), baseTime.Add(48*time.Hour+advance),
							logentry.TableDelete{Key: visKey},
						)},
					},
				},
				Ops:      ops,
				CommitOp: map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1},
				Lives:    lives,
			})
			if err != nil {
				t.Fatal(err)
			}
			return vs
		}
		requireViolation(t, run(opt.None[uint64](), 0), "EV-9", "stream 10")
		requireNoViolations(t, run(opt.None[uint64](), 10*time.Minute))
		requireNoViolations(t, run(opt.Some(uint64(1<<20)), 0))
	})

	t.Run("DLQ dead_letter_max_age deletion checked and size/delete/redrive exempted", func(t *testing.T) {
		const streamID = ids.ObjectID(11)
		const consumerID = ids.ObjectID(12)
		evID := [16]byte{4, 5, 6}
		deadAt := ids.EpochMicrosOf(baseTime)
		dlqKey, err := consumerkey.ConsumerDLQKey(consumerID, keyspace.NoTenant(), deadAt, evID)
		if err != nil {
			t.Fatal(err)
		}
		dlqVal := consumerkey.EncodeConsumerDeadLetter(consumerkey.ConsumerDeadLetter{
			Event:  consumerkey.ConsumerEvent{StreamEventRef: streamkey.StreamEventRef{Pos: 1, Size: 64}, Seq: 1, Stamp: ids.StampOf(baseTime), EmittedAt: deadAt, VisibleAt: deadAt},
			Reason: consumerkey.DeadLetterMaxDeliver,
		})
		run := func(maxSize opt.Val[uint64], advance time.Duration, opBody history.RequestBody) []history.Violation {
			cs := mustNewConsumer(streamID, consumerID)
			cs.DeadLetterMaxAge = opt.Some(ids.DurationMicros((2 * time.Hour).Microseconds()))
			cs.DeadLetterMaxSize = maxSize
			muts := []logentry.Mutation{
				mustDescPut(t, cs),
				logentry.StreamAppend{Stream: streamID, Position: 1, Events: [][]byte{mustStreamEvent(t, evID, 1, deadAt)}},
				logentry.TablePut{Key: dlqKey, Value: dlqVal},
			}
			if maxSize.IsSome() {
				evID2 := [16]byte{4, 5, 7}
				dlqKey2, err := consumerkey.ConsumerDLQKey(consumerID, keyspace.NoTenant(), deadAt, evID2)
				if err != nil {
					t.Fatal(err)
				}
				dlqVal2 := consumerkey.EncodeConsumerDeadLetter(consumerkey.ConsumerDeadLetter{
					Event:  consumerkey.ConsumerEvent{StreamEventRef: streamkey.StreamEventRef{Pos: 2, Size: 600 << 10}, Seq: 2, Stamp: ids.StampOf(baseTime), EmittedAt: deadAt, VisibleAt: deadAt},
					Reason: consumerkey.DeadLetterMaxDeliver,
				})
				muts[1] = logentry.StreamAppend{Stream: streamID, Position: 1, Events: [][]byte{
					mustStreamEventSized(t, evID, 1, deadAt, 600<<10),
					mustStreamEventSized(t, evID2, 2, deadAt, 600<<10),
				}}
				muts = append(muts, logentry.TablePut{Key: dlqKey2, Value: dlqVal2})
			}
			lives, ops := makeLives(advance)
			if opBody != nil {
				ops[1].Request.Body = opBody
			}
			vs, err := clockcheck.Check(clockcheck.Input{
				CommitsByShard: map[ids.ShardID][]history.Commit{
					shard0: {
						{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, muts...)},
						{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour+advance), baseTime.Add(48*time.Hour+advance),
							logentry.TableDelete{Key: dlqKey},
						)},
					},
				},
				Ops:      ops,
				CommitOp: map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1},
				Lives:    lives,
			})
			if err != nil {
				t.Fatal(err)
			}
			return vs
		}
		requireViolation(t, run(opt.None[uint64](), 0, nil), "EV-2", "consumer 12")
		requireNoViolations(t, run(opt.None[uint64](), 10*time.Minute, nil))
		requireNoViolations(t, run(opt.Some(uint64(1<<20)), 0, nil))
		requireNoViolations(t, run(opt.None[uint64](), 0, history.ExecuteTxRequest{Steps: []history.Step{{SQL: "DELETE FROM dead_letters(c)"}}}))
		requireNoViolations(t, run(opt.None[uint64](), 0, history.ExecuteTxRequest{Steps: []history.Step{{SQL: "REDRIVE FROM dead_letters(c)"}}}))
	})

	t.Run("completed event completed_max_age eviction checked and size exempted", func(t *testing.T) {
		const streamID = ids.ObjectID(13)
		const consumerID = ids.ObjectID(14)
		evID := [16]byte{7, 8, 9}
		compAt := ids.EpochMicrosOf(baseTime)
		compKey, err := consumerkey.CompletedRecordKey(consumerID, keyspace.NoTenant(), evID)
		if err != nil {
			t.Fatal(err)
		}
		compVal, err := consumerkey.EncodeCompletedRecord(consumerkey.CompletedRecord{Seq: 1, CompletedAt: compAt, Outcome: consumerkey.CompletedOutcomeAck, DeliverCount: 1})
		if err != nil {
			t.Fatal(err)
		}
		run := func(maxSize opt.Val[uint64], advance time.Duration) []history.Violation {
			cs := mustNewConsumer(streamID, consumerID)
			cs.CompletedMaxAge = opt.Some(ids.DurationMicros((2 * time.Hour).Microseconds()))
			cs.CompletedMaxSize = maxSize
			muts := []logentry.Mutation{
				mustDescPut(t, cs),
				logentry.TablePut{Key: compKey, Value: compVal},
			}
			if maxSize.IsSome() {
				bigErr := opt.Some(strings.Repeat("e", 1000))
				bigVal, err := consumerkey.EncodeCompletedRecord(consumerkey.CompletedRecord{Seq: 1, CompletedAt: compAt, Outcome: consumerkey.CompletedOutcomeAck, DeliverCount: 1, LastError: bigErr})
				if err != nil {
					t.Fatal(err)
				}
				for i := range 1100 {
					var id [16]byte
					binary.BigEndian.PutUint64(id[8:], uint64(i+100))
					k, err := consumerkey.CompletedRecordKey(consumerID, keyspace.NoTenant(), id)
					if err != nil {
						t.Fatal(err)
					}
					muts = append(muts, logentry.TablePut{Key: k, Value: bigVal})
				}
			}
			lives, ops := makeLives(advance)
			vs, err := clockcheck.Check(clockcheck.Input{
				CommitsByShard: map[ids.ShardID][]history.Commit{
					shard0: {
						{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, muts...)},
						{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour+advance), baseTime.Add(48*time.Hour+advance),
							logentry.TableDelete{Key: compKey},
						)},
					},
				},
				Ops:      ops,
				CommitOp: map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1},
				Lives:    lives,
			})
			if err != nil {
				t.Fatal(err)
			}
			return vs
		}
		requireViolation(t, run(opt.None[uint64](), 0), "EV-12", "object 14")
		requireNoViolations(t, run(opt.None[uint64](), 10*time.Minute))
		requireNoViolations(t, run(opt.Some(uint64(1<<20)), 0))
	})

	t.Run("idempotency deletion, committing second run, non-committing second run, and purge", func(t *testing.T) {
		k := mustIdemKey(t, "k1")
		val := mustEncodeIdemVal(baseTime, baseTime.Add(2*time.Hour))
		lives, ops := makeLives(0)

		// Delete before Dmax.
		vsDel, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, logentry.TablePut{Key: k, Value: val})},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour), baseTime.Add(48*time.Hour), logentry.TableDelete{Key: k})},
				},
			},
			Ops:      ops,
			CommitOp: map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1},
			Lives:    lives,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vsDel, "TX-6", "deletes idempotency record")

		// Committing second run (overwrite without range delete) before Dmax.
		vsPut, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, logentry.TablePut{Key: k, Value: val})},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour), baseTime.Add(48*time.Hour), logentry.TablePut{Key: k, Value: mustEncodeIdemVal(baseTime.Add(48*time.Hour), baseTime.Add(50*time.Hour))})},
				},
			},
			Ops:      ops,
			CommitOp: map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1},
			Lives:    lives,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vsPut, "TX-6", "runs idempotency key again")

		// Range delete (PURGE TENANT) clears the active record so a later put is valid.
		upper := append(append([]byte(nil), k...), 0xff)
		vsPurge, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, logentry.TablePut{Key: k, Value: val})},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour), baseTime.Add(48*time.Hour),
						logentry.TableDeleteRange{Lower: k, Upper: upper},
						logentry.TablePut{Key: k, Value: mustEncodeIdemVal(baseTime.Add(48*time.Hour), baseTime.Add(50*time.Hour))},
					)},
				},
			},
			Ops:      ops,
			CommitOp: map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1},
			Lives:    lives,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireNoViolations(t, vsPurge)

		// Non-committing second run fails against active record before Dmax,
		// and passes when it carries a pre-key reason.
		opsNC := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{Key: opt.Some("k1")}}},
			{ID: 1, Invoked: 2, Ended: 3, Outcome: history.Fail, Reason: "CONSTRAINT_VIOLATION", Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{Key: opt.Some("k1")}}},
		}
		vsNC, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, logentry.TablePut{Key: k, Value: val})}},
			},
			Ops:      opsNC,
			CommitOp: map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0},
			Lives:    lives,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vsNC, "TX-6", "ran idempotency key")

		opsPreKey := []history.Op{
			opsNC[0],
			{ID: 1, Invoked: 2, Ended: 3, Outcome: history.Fail, Reason: "IDEMPOTENCY_KEY_REUSED", Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{Key: opt.Some("k1")}}},
			{ID: 2, Invoked: 4, Ended: 5, Outcome: history.Fail, Reason: "", Error: "unavailable: dial tcp 127.0.0.1:1: connect: connection refused", Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{Key: opt.Some("k1")}}},
		}
		vsPreKey, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, logentry.TablePut{Key: k, Value: val})}},
			},
			Ops:      opsPreKey,
			CommitOp: map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0},
			Lives:    lives,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireNoViolations(t, vsPreKey)
	})

	t.Run("re-insert after purge is checked for later non-committing second run", func(t *testing.T) {
		k := mustIdemKey(t, "k2")
		upper := append(append([]byte(nil), k...), 0xff)
		lives, _ := makeLives(0)
		ops := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{Key: opt.Some("k2")}}},
			{ID: 1, Invoked: 2, Ended: 3, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{Key: opt.Some("k2")}}},
			{ID: 2, Invoked: 4, Ended: 5, Outcome: history.Fail, Reason: "CONSTRAINT_VIOLATION", Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{Key: opt.Some("k2")}}},
		}
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, logentry.TablePut{Key: k, Value: mustEncodeIdemVal(baseTime, baseTime.Add(2*time.Hour))})},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour), baseTime.Add(48*time.Hour),
						logentry.TableDeleteRange{Lower: k, Upper: upper},
						logentry.TablePut{Key: k, Value: mustEncodeIdemVal(baseTime.Add(48*time.Hour), baseTime.Add(50*time.Hour))},
					)},
				},
			},
			Ops:      ops,
			CommitOp: map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1},
			Lives:    lives,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vs, "TX-6", "ran idempotency key")
	})

	t.Run("later Meta ALTER does not overwrite earlier shard CatalogSync descriptor", func(t *testing.T) {
		const streamID = ids.ObjectID(20)
		evID := [16]byte{9, 9, 9}
		visAt := ids.EpochMicrosOf(baseTime)
		visKey, err := streamkey.StreamByVisibleAtKey(streamID, keyspace.NoTenant(), ids.StampOf(baseTime), visAt, 1)
		if err != nil {
			t.Fatal(err)
		}
		visVal := streamkey.EncodeStreamByVisibleAtValue(streamkey.StreamByVisibleAtValue{
			StreamEventRef: streamkey.StreamEventRef{Pos: 1, Size: 64},
			EmittedAt:      visAt,
			EventID:        evID,
		})
		stShort := catalog.NewStream(streamID)
		stShort.MaxAge = opt.Some(ids.DurationMicros((10 * time.Minute).Microseconds()))
		stLong := catalog.NewStream(streamID)
		stLong.MaxAge = opt.Some(ids.DurationMicros((24 * time.Hour).Microseconds()))
		lives, ops := makeLives(0)
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shardmap.MetaID: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, mustDescPut(t, stShort))},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour), baseTime.Add(48*time.Hour), mustDescPut(t, stLong))},
				},
				shard0: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime,
						mustDescPut(t, stShort),
						logentry.StreamAppend{Stream: streamID, Position: 1, Events: [][]byte{mustStreamEvent(t, evID, 1, visAt)}},
						logentry.TablePut{Key: visKey, Value: visVal},
					)},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour), baseTime.Add(48*time.Hour),
						logentry.TableDelete{Key: visKey},
					)},
				},
			},
			Ops:      ops,
			CommitOp: map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1},
			Lives:    lives,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireNoViolations(t, vs)
	})
}

func TestRunningTimeRules(t *testing.T) {
	const consumerID = ids.ObjectID(30)
	evID := [16]byte{0xa, 0xb, 0xc}
	infKey, err := consumerkey.ConsumerInflightKey(consumerID, keyspace.NoTenant(), evID)
	if err != nil {
		t.Fatal(err)
	}
	mkInf := func(state consumerkey.ConsumerDeliveryState, tok uint64, ackWait time.Duration) logentry.TablePut {
		return logentry.TablePut{
			Key: infKey,
			Value: consumerkey.EncodeConsumerInflight(consumerkey.ConsumerInflight{
				Event:         consumerkey.ConsumerEvent{StreamEventRef: streamkey.StreamEventRef{Pos: 1, Size: 64}, Seq: 1, Stamp: ids.StampOf(baseTime), EmittedAt: ids.EpochMicrosOf(baseTime), VisibleAt: ids.EpochMicrosOf(baseTime)},
				State:         state,
				DueAt:         ids.EpochMicrosOf(baseTime.Add(ackWait)),
				DeliveredAt:   ids.EpochMicrosOf(baseTime),
				AckWaitMicros: ids.DurationMicros(ackWait.Microseconds()),
				Token:         tok,
				DeliverCount:  1,
			}),
		}
	}

	t.Run("delivery expiring before ack_wait rejected and after accepted", func(t *testing.T) {
		run := func(elapsed time.Duration, settled bool, state consumerkey.ConsumerDeliveryState, newTok uint64) []history.Violation {
			lc := workload.LifeClock{
				Life:        0,
				WallStart:   baseTime,
				WallEnd:     baseTime.Add(elapsed),
				MonoElapsed: elapsed,
			}
			ev := []workload.EventTiming{
				{Life: 0, Mono: 0},
				{Life: 0, Mono: 0},
				{Life: 0, Mono: elapsed},
				{Life: 0, Mono: elapsed},
			}
			ops := []history.Op{
				{ID: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}},
				{ID: 1, Invoked: 2, Ended: 3, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}},
			}
			var consumes []history.ConsumeRecord
			if settled {
				rc, err := streamkey.EncodeReceipt(streamkey.Receipt{
					Kind:     streamkey.ReceiptDelivery,
					ObjectID: consumerID,
					EventID:  evID,
					Token:    streamkey.NewReceiptToken(1),
				})
				if err != nil {
					t.Fatal(err)
				}
				consumes = []history.ConsumeRecord{{
					Kind:   history.ConsumeSettle,
					Settle: &history.SettleRecord{Outcome: history.OK, Actions: []history.Settlement{{Receipt: rc, Action: history.SettleNak}}},
				}}
			}
			vs, err := clockcheck.Check(clockcheck.Input{
				CommitsByShard: map[ids.ShardID][]history.Commit{
					shard0: {
						{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, mkInf(consumerkey.StateDelivering, 1, 30*time.Second))},
						{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(elapsed), baseTime.Add(elapsed), mkInf(state, newTok, 30*time.Second))},
					},
				},
				Ops:      ops,
				CommitOp: map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1},
				Consumes: consumes,
				Lives:    []workload.LifeClock{lc},
				Events:   ev,
			})
			if err != nil {
				t.Fatal(err)
			}
			return vs
		}
		requireViolation(t, run(10*time.Second, false, consumerkey.StateRetryWaiting, 1), "EV-4", "before ack_wait")
		requireNoViolations(t, run(30*time.Second, false, consumerkey.StateRetryWaiting, 1))
		requireViolation(t, run(10*time.Second, false, consumerkey.StateDelivering, 2), "EV-4", "before ack_wait")
		requireNoViolations(t, run(10*time.Second, true, consumerkey.StateRetryWaiting, 1))
	})

	t.Run("EXTEND refreshes ack_wait window", func(t *testing.T) {
		lc := workload.LifeClock{Life: 0, WallStart: baseTime, WallEnd: baseTime.Add(45 * time.Second), MonoElapsed: 45 * time.Second}
		ev := []workload.EventTiming{
			{Life: 0, Mono: 0}, {Life: 0, Mono: 0},
			{Life: 0, Mono: 25 * time.Second}, {Life: 0, Mono: 25 * time.Second},
			{Life: 0, Mono: 40 * time.Second}, {Life: 0, Mono: 40 * time.Second},
		}
		ops := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}},
			{ID: 1, Invoked: 2, Ended: 3, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}},
			{ID: 2, Invoked: 4, Ended: 5, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}},
		}
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, mkInf(consumerkey.StateDelivering, 1, 30*time.Second))},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(25*time.Second), baseTime.Add(25*time.Second), mkInf(consumerkey.StateDelivering, 1, 30*time.Second))},
					{LSN: 3, Data: mustEncodeEntry(t, baseTime.Add(40*time.Second), baseTime.Add(40*time.Second), mkInf(consumerkey.StateRetryWaiting, 1, 30*time.Second))},
				},
			},
			Ops:      ops,
			CommitOp: map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1, {Shard: shard0, LSN: 3}: 2},
			Lives:    []workload.LifeClock{lc},
			Events:   ev,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vs, "EV-4", "before ack_wait")
	})

	t.Run("restart resets ack_wait from new life boot", func(t *testing.T) {
		lives := []workload.LifeClock{
			{Life: 0, WallStart: baseTime, WallEnd: baseTime.Add(25 * time.Second), MonoElapsed: 25 * time.Second},
			{Life: 1, WallStart: baseTime.Add(25 * time.Second), WallEnd: baseTime.Add(35 * time.Second), MonoElapsed: 10 * time.Second},
		}
		ev := []workload.EventTiming{
			{Life: 0, Mono: 0}, {Life: 0, Mono: 0},
			{Life: 1, Mono: 10 * time.Second}, {Life: 1, Mono: 10 * time.Second},
		}
		ops := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}},
			{ID: 1, Invoked: 2, Ended: 3, Outcome: history.OK, Request: &history.Request{Life: 1, Body: history.ExecuteTxRequest{}}},
		}
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, mkInf(consumerkey.StateDelivering, 1, 30*time.Second))},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(35*time.Second), baseTime.Add(35*time.Second), mkInf(consumerkey.StateRetryWaiting, 1, 30*time.Second))},
				},
			},
			Ops:      ops,
			CommitOp: map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1},
			Lives:    lives,
			Events:   ev,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vs, "EV-4", "before ack_wait")
	})

	t.Run("snapshot age explicit bounds and history StepEvent clock advance", func(t *testing.T) {
		vsBad, err := clockcheck.Check(clockcheck.Input{
			TxSnapshotBounds: []clockcheck.TxSnapshotBound{
				{OpID: 7, Committed: true, SnapshotMaxMono: 10 * time.Second, CommitMinMono: 10*time.Second + clockcheck.MaxSnapshotAge + time.Nanosecond},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vsBad, "TX-4", "exceeding limit")

		vsOK, err := clockcheck.Check(clockcheck.Input{
			TxSnapshotBounds: []clockcheck.TxSnapshotBound{
				{OpID: 7, Committed: true, SnapshotMaxMono: 10 * time.Second, CommitMinMono: 10*time.Second + clockcheck.MaxSnapshotAge},
				{OpID: 8, Committed: false, SnapshotMaxMono: 0, CommitMinMono: 10 * time.Minute},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		requireNoViolations(t, vsOK)

		runHist := func(advance time.Duration, replayed bool) []history.Violation {
			lc := workload.LifeClock{
				Life:        0,
				WallStart:   baseTime,
				WallEnd:     baseTime.Add(time.Second),
				MonoElapsed: time.Second,
				Moves: []workload.ClockMove{
					{Kind: workload.ClockAdvance{By: advance}, BeforeEvents: 2, AfterEvents: 2, BeforeMono: 10 * time.Millisecond, AfterMono: 10 * time.Millisecond},
				},
			}
			hist := []history.Event{
				{Index: 0, Op: 1, Kind: history.InvokeRequestEvent{}},
				{Index: 1, Op: 1, Kind: history.StepEvent{}},
				{Index: 2, Op: 1, Kind: history.StepEvent{}},
				{Index: 3, Op: 1, Kind: history.EndRequestEvent{}},
			}
			ev := []workload.EventTiming{
				{Life: 0, Mono: 0}, {Life: 0, Mono: 10 * time.Millisecond},
				{Life: 0, Mono: 10 * time.Millisecond}, {Life: 0, Mono: 20 * time.Millisecond},
			}
			op := history.Op{
				ID:       1,
				Invoked:  0,
				Ended:    3,
				Outcome:  history.OK,
				Finish:   history.FinishCommit,
				Request:  &history.Request{Life: 0, Body: history.TransactionRequest{}},
				Response: &history.Response{Replayed: replayed},
			}
			vs, err := clockcheck.Check(clockcheck.Input{
				Ops:     []history.Op{op},
				History: hist,
				Lives:   []workload.LifeClock{lc},
				Events:  ev,
			})
			if err != nil {
				t.Fatal(err)
			}
			return vs
		}
		requireViolation(t, runHist(6*time.Minute, false), "TX-4", "exceeding limit")
		requireNoViolations(t, runHist(4*time.Minute, false))
		requireNoViolations(t, runHist(6*time.Minute, true))
	})
}
