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
				{Kind: workload.ClockSet{Target: baseTime.Add(24 * time.Hour)}, BeforeEvents: 0, AfterEvents: opt.Some(0), BeforeMono: 0, AfterMono: 0, WallAfter: opt.Some(baseTime.Add(24 * time.Hour))},
				{Kind: workload.ClockAdvance{By: 2 * time.Minute}, BeforeEvents: 2, AfterEvents: opt.Some(2), BeforeMono: 100 * time.Millisecond, AfterMono: 100 * time.Millisecond, WallAfter: opt.Some(baseTime.Add(24*time.Hour + 2*time.Minute))},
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
				{Kind: workload.ClockShift{By: 48 * time.Hour}, BeforeEvents: 0, AfterEvents: opt.Some(2), BeforeMono: 0, AfterMono: 0},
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
	t.Run("unpinned entry date is bounded by entry window not full life", func(t *testing.T) {
		lc := workload.LifeClock{
			Life:        0,
			WallStart:   baseTime,
			WallEnd:     baseTime.Add(time.Hour),
			MonoElapsed: time.Hour,
		}
		ev := []workload.EventTiming{
			{Life: 0, Mono: 0, Wall: baseTime},
			{Life: 0, Mono: time.Second, Wall: baseTime.Add(time.Second)},
		}
		op := history.Op{ID: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}}

		vsOK, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {{LSN: 1, Data: mustEncodeEntry(t, baseTime.Add(500*time.Millisecond), baseTime.Add(500*time.Millisecond))}},
			},
			Ops:      []history.Op{op},
			CommitOp: map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0},
			Lives:    []workload.LifeClock{lc},
			Events:   ev,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireNoViolations(t, vsOK)

		vsBad, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {{LSN: 1, Data: mustEncodeEntry(t, baseTime.Add(59*time.Minute), baseTime.Add(59*time.Minute))}},
			},
			Ops:      []history.Op{op},
			CommitOp: map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0},
			Lives:    []workload.LifeClock{lc},
			Events:   ev,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vsBad, "TX-7", "outside every reachable harness clock interval")

		// An Unknown op may commit on the server after op.Ended up to the end of its life.
		opUnk := history.Op{ID: 1, Invoked: 0, Ended: 1, Outcome: history.Unknown, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}}
		vsUnkOK, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {{LSN: 1, Data: mustEncodeEntry(t, baseTime.Add(1500*time.Millisecond), baseTime.Add(1500*time.Millisecond))}},
			},
			Ops:      []history.Op{opUnk},
			CommitOp: map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0},
			Lives:    []workload.LifeClock{lc},
			Events:   ev,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireNoViolations(t, vsUnkOK)

		vsUnkBad, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {{LSN: 1, Data: mustEncodeEntry(t, baseTime.Add(61*time.Minute), baseTime.Add(61*time.Minute))}},
			},
			Ops:      []history.Op{opUnk},
			CommitOp: map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0},
			Lives:    []workload.LifeClock{lc},
			Events:   ev,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vsUnkBad, "TX-7", "outside every reachable harness clock interval")
	})
}

func TestDeletionBoundedByDModel(t *testing.T) {
	// Jump W ahead by 2 days with only 1 minute real elapsed: D grows by at
	// most 25 minutes, so deleting a 2h TTL deadline must fail (even though W
	// is far past it). Advancing M by 10m allows D to grow by 250m (> 2h).
	makeLives := func(advance time.Duration) ([]workload.LifeClock, []history.Op) {
		moves := []workload.ClockMove{
			{Kind: workload.ClockSet{Target: baseTime}, BeforeEvents: 0, AfterEvents: opt.Some(0), BeforeMono: 0, AfterMono: 0, WallAfter: opt.Some(baseTime)},
			{Kind: workload.ClockSet{Target: baseTime.Add(48 * time.Hour)}, BeforeEvents: 2, AfterEvents: opt.Some(2), BeforeMono: 10 * time.Second, AfterMono: 10 * time.Second, WallAfter: opt.Some(baseTime.Add(48 * time.Hour))},
		}
		evEnd := 3
		if advance > 0 {
			moves = append(moves, workload.ClockMove{Kind: workload.ClockAdvance{By: advance}, BeforeEvents: 2, AfterEvents: opt.Some(2), BeforeMono: 20 * time.Second, AfterMono: 20 * time.Second, WallAfter: opt.Some(baseTime.Add(48*time.Hour + advance))})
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
		cf := checkcore.NewFindings(nil, nil)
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
			Findings:     cf,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vs, "JB-5", "table TTL")
		if cf.Scenes()[clockcheck.SceneTTLChecked] != 1 {
			t.Fatalf("SceneTTLChecked = %d, want 1", cf.Scenes()[clockcheck.SceneTTLChecked])
		}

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

	t.Run("restart preserves Dmax when uptime file exists and resets to W only when absent", func(t *testing.T) {
		mk := func(prevKilled, uptimePresent bool) []history.Violation {
			lives := []workload.LifeClock{
				{
					Life:        0,
					WallStart:   baseTime,
					WallEnd:     baseTime.Add(10 * time.Second),
					MonoElapsed: 10 * time.Second,
					Moves: []workload.ClockMove{
						{Kind: workload.ClockSet{Target: baseTime}, BeforeEvents: 0, AfterEvents: opt.Some(0), BeforeMono: 0, AfterMono: 0, WallAfter: opt.Some(baseTime)},
					},
				},
				{
					Life:              1,
					PrevKilled:        prevKilled,
					UptimeFilePresent: uptimePresent,
					WallStart:         baseTime.Add(48 * time.Hour),
					WallEnd:           baseTime.Add(48*time.Hour + 10*time.Second),
					MonoElapsed:       10 * time.Second,
					Moves: []workload.ClockMove{
						{Kind: workload.ClockSet{Target: baseTime.Add(48 * time.Hour)}, BeforeEvents: 0, AfterEvents: opt.Some(0), BeforeMono: 0, AfterMono: 0, WallAfter: opt.Some(baseTime.Add(48 * time.Hour))},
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
		requireViolation(t, mk(false, true), "JB-5", "table TTL")
		requireViolation(t, mk(true, true), "JB-5", "table TTL")
		requireNoViolations(t, mk(true, false))
	})

	t.Run("W check enforced when W < deadline <= D", func(t *testing.T) {
		lives := []workload.LifeClock{{
			Life:        0,
			WallStart:   baseTime,
			WallEnd:     baseTime.Add(time.Minute),
			MonoElapsed: time.Minute,
			Moves: []workload.ClockMove{
				{Kind: workload.ClockSet{Target: baseTime}, BeforeEvents: 0, AfterEvents: opt.Some(0), BeforeMono: 0, AfterMono: 0, WallAfter: opt.Some(baseTime)},
				{Kind: workload.ClockSet{Target: baseTime.Add(48 * time.Hour)}, BeforeEvents: 2, AfterEvents: opt.Some(2), BeforeMono: time.Second, AfterMono: time.Second, WallAfter: opt.Some(baseTime.Add(48 * time.Hour))},
				{Kind: workload.ClockAdvance{By: 10 * time.Minute}, BeforeEvents: 2, AfterEvents: opt.Some(2), BeforeMono: 2 * time.Second, AfterMono: 2 * time.Second, WallAfter: opt.Some(baseTime.Add(48*time.Hour + 10*time.Minute))},
				{Kind: workload.ClockSet{Target: baseTime.Add(time.Hour)}, BeforeEvents: 4, AfterEvents: opt.Some(4), BeforeMono: 3 * time.Second, AfterMono: 3 * time.Second, WallAfter: opt.Some(baseTime.Add(time.Hour))},
			},
		}}
		ops := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}},
			{ID: 1, Invoked: 2, Ended: 3, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}},
			{ID: 2, Invoked: 4, Ended: 5, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}},
		}
		mk := func(deadline time.Time) []history.Violation {
			vs, err := clockcheck.Check(clockcheck.Input{
				CommitsByShard: map[ids.ShardID][]history.Commit{
					shard0: {
						{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime)},
						{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(time.Hour), baseTime.Add(time.Hour))},
					},
				},
				Ops:          ops,
				CommitOp:     map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 2},
				Lives:        lives,
				TTLDeletions: []clockcheck.TTLDeletion{{Shard: shard0, LSN: 2, Deadline: ids.EpochMicrosOf(deadline)}},
			})
			if err != nil {
				t.Fatal(err)
			}
			return vs
		}
		// Dmax is +250m, W is +1h: +2h must fail (kills dropping W check).
		requireViolation(t, mk(baseTime.Add(2*time.Hour)), "JB-5", "table TTL")
		requireNoViolations(t, mk(baseTime.Add(time.Hour)))
	})

	t.Run("maxGainRate 25x and 1s TTL boundary enforced", func(t *testing.T) {
		lives := []workload.LifeClock{{
			Life:        0,
			WallStart:   baseTime,
			WallEnd:     baseTime.Add(2 * time.Second),
			MonoElapsed: 2 * time.Second,
			Moves: []workload.ClockMove{
				{Kind: workload.ClockSet{Target: baseTime}, BeforeEvents: 0, AfterEvents: opt.Some(0), BeforeMono: 0, AfterMono: 0, WallAfter: opt.Some(baseTime)},
				{Kind: workload.ClockSet{Target: baseTime.Add(48 * time.Hour)}, BeforeEvents: 2, AfterEvents: opt.Some(2), BeforeMono: time.Second, AfterMono: time.Second, WallAfter: opt.Some(baseTime.Add(48 * time.Hour))},
				{Kind: workload.ClockAdvance{By: time.Minute}, BeforeEvents: 2, AfterEvents: opt.Some(2), BeforeMono: time.Second, AfterMono: time.Second, WallAfter: opt.Some(baseTime.Add(48*time.Hour + time.Minute))},
			},
		}}
		ev := []workload.EventTiming{
			{Life: 0, Mono: 0}, {Life: 0, Mono: 0},
			{Life: 0, Mono: time.Second}, {Life: 0, Mono: time.Second},
		}
		ops := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}},
			{ID: 1, Invoked: 2, Ended: 3, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}},
		}
		exactBound := baseTime.Add(25 * 61 * time.Second) // 25m25s
		mk := func(deadline time.Time) []history.Violation {
			vs, err := clockcheck.Check(clockcheck.Input{
				CommitsByShard: map[ids.ShardID][]history.Commit{
					shard0: {
						{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime)},
						{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour+time.Minute), baseTime.Add(48*time.Hour+time.Minute))},
					},
				},
				Ops:          ops,
				CommitOp:     map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1},
				Lives:        lives,
				Events:       ev,
				TTLDeletions: []clockcheck.TTLDeletion{{Shard: shard0, LSN: 2, Deadline: ids.EpochMicrosOf(deadline)}},
			})
			if err != nil {
				t.Fatal(err)
			}
			return vs
		}
		requireNoViolations(t, mk(exactBound))
		requireViolation(t, mk(exactBound.Add(time.Second)), "JB-5", "table TTL")
		// 40m is well below 50*61s=50m50s, killing maxGainRate 25 -> 50.
		requireViolation(t, mk(baseTime.Add(40*time.Minute)), "JB-5", "table TTL")
	})

	t.Run("endDMax caps unattributed commit spanning state transition", func(t *testing.T) {
		lives := []workload.LifeClock{{
			Life:        0,
			WallStart:   baseTime,
			WallEnd:     baseTime.Add(time.Minute),
			MonoElapsed: time.Minute,
			Moves: []workload.ClockMove{
				{Kind: workload.ClockSet{Target: baseTime}, BeforeEvents: 0, AfterEvents: opt.Some(0), BeforeMono: 0, AfterMono: 0, WallAfter: opt.Some(baseTime)},
				{Kind: workload.ClockSet{Target: baseTime.Add(72 * time.Hour)}, BeforeEvents: 2, AfterEvents: opt.Some(2), BeforeMono: time.Second, AfterMono: time.Second, WallAfter: opt.Some(baseTime.Add(72 * time.Hour))},
				{Kind: workload.ClockSet{Target: baseTime}, BeforeEvents: 2, AfterEvents: opt.Some(2), BeforeMono: 10 * time.Second, AfterMono: 10 * time.Second, WallAfter: opt.Some(baseTime)},
			},
		}}
		ev := []workload.EventTiming{
			{Life: 0, Mono: 0}, {Life: 0, Mono: time.Second},
			{Life: 0, Mono: time.Minute}, {Life: 0, Mono: time.Minute},
		}
		ops := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}},
			{ID: 1, Invoked: 2, Ended: 3, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}},
		}
		// Commit 2 is unattributed between op 0 (0..1s) and op 1 (60s). State 2
		// (+72h) ended at 10s so endDMax caps D at +250s (4m10s), not +1500s (25m).
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime)},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(72*time.Hour), baseTime.Add(72*time.Hour))},
					{LSN: 3, Data: mustEncodeEntry(t, baseTime.Add(72*time.Hour+time.Microsecond), baseTime)},
				},
			},
			Ops:          ops,
			CommitOp:     map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 3}: 1},
			Lives:        lives,
			Events:       ev,
			TTLDeletions: []clockcheck.TTLDeletion{{Shard: shard0, LSN: 2, Deadline: ids.EpochMicrosOf(baseTime.Add(10 * time.Minute))}},
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vs, "JB-5", "table TTL")
	})

	t.Run("D model unsampledM carry-over and slow backward RPC propagation", func(t *testing.T) {
		// Pattern 2: -1h -> Advance(+1h) -> +1h. Unsampled 1h advance carries
		// across the final +1h wall jump so deleting +1h immediately succeeds.
		p2Lives := []workload.LifeClock{{
			Life:        0,
			WallStart:   baseTime,
			WallEnd:     baseTime.Add(40 * time.Millisecond),
			MonoElapsed: 40 * time.Millisecond,
			Moves: []workload.ClockMove{
				{Kind: workload.ClockSet{Target: baseTime}, BeforeEvents: 0, AfterEvents: opt.Some(0), BeforeMono: 0, AfterMono: 0, WallAfter: opt.Some(baseTime)},
				{Kind: workload.ClockSet{Target: baseTime.Add(-time.Hour)}, BeforeEvents: 2, AfterEvents: opt.Some(2), BeforeMono: 10 * time.Millisecond, AfterMono: 10 * time.Millisecond, WallAfter: opt.Some(baseTime.Add(-time.Hour))},
				{Kind: workload.ClockAdvance{By: time.Hour}, BeforeEvents: 2, AfterEvents: opt.Some(2), BeforeMono: 20 * time.Millisecond, AfterMono: 20 * time.Millisecond, WallAfter: opt.Some(baseTime)},
				{Kind: workload.ClockSet{Target: baseTime.Add(time.Hour)}, BeforeEvents: 2, AfterEvents: opt.Some(2), BeforeMono: 30 * time.Millisecond, AfterMono: 30 * time.Millisecond, WallAfter: opt.Some(baseTime.Add(time.Hour))},
			},
		}}
		p2Ev := []workload.EventTiming{
			{Life: 0, Mono: 0}, {Life: 0, Mono: 5 * time.Millisecond},
			{Life: 0, Mono: 35 * time.Millisecond}, {Life: 0, Mono: 40 * time.Millisecond},
		}
		p2Ops := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}},
			{ID: 1, Invoked: 2, Ended: 3, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}},
		}
		vsP2, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime)},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(time.Hour), baseTime.Add(time.Hour))},
				},
			},
			Ops:          p2Ops,
			CommitOp:     map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1},
			Lives:        p2Lives,
			Events:       p2Ev,
			TTLDeletions: []clockcheck.TTLDeletion{{Shard: shard0, LSN: 2, Deadline: ids.EpochMicrosOf(baseTime.Add(time.Hour))}},
		})
		if err != nil {
			t.Fatal(err)
		}
		requireNoViolations(t, vsP2)

		// 50s quiet + +72h jump: unsampled 50s carries over (25*50s = 20m50s),
		// while +25m is still rejected.
		mkQuiet := func(quiet time.Duration, deadline time.Time) []history.Violation {
			ql := []workload.LifeClock{{
				Life:        0,
				WallStart:   baseTime,
				WallEnd:     baseTime.Add(quiet + 10*time.Millisecond),
				MonoElapsed: quiet + 10*time.Millisecond,
				Moves: []workload.ClockMove{
					{Kind: workload.ClockSet{Target: baseTime}, BeforeEvents: 0, AfterEvents: opt.Some(0), BeforeMono: 0, AfterMono: 0, WallAfter: opt.Some(baseTime)},
					{Kind: workload.ClockSet{Target: baseTime.Add(72 * time.Hour)}, BeforeEvents: 2, AfterEvents: opt.Some(2), BeforeMono: quiet, AfterMono: quiet, WallAfter: opt.Some(baseTime.Add(72 * time.Hour))},
				},
			}}
			qev := []workload.EventTiming{
				{Life: 0, Mono: 0}, {Life: 0, Mono: time.Millisecond},
				{Life: 0, Mono: quiet + 10*time.Millisecond}, {Life: 0, Mono: quiet + 10*time.Millisecond},
			}
			vs, err := clockcheck.Check(clockcheck.Input{
				CommitsByShard: map[ids.ShardID][]history.Commit{
					shard0: {
						{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime)},
						{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(72*time.Hour), baseTime.Add(72*time.Hour))},
					},
				},
				Ops:          p2Ops,
				CommitOp:     map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1},
				Lives:        ql,
				Events:       qev,
				TTLDeletions: []clockcheck.TTLDeletion{{Shard: shard0, LSN: 2, Deadline: ids.EpochMicrosOf(deadline)}},
			})
			if err != nil {
				t.Fatal(err)
			}
			return vs
		}
		requireNoViolations(t, mkQuiet(50*time.Second, baseTime.Add(20*time.Minute)))
		requireViolation(t, mkQuiet(50*time.Second, baseTime.Add(25*time.Minute)), "JB-5", "table TTL")
		// 2m quiet clamps unsampledM to SaveInterval (1m -> +25m max).
		requireNoViolations(t, mkQuiet(2*time.Minute, baseTime.Add(25*time.Minute)))
		requireViolation(t, mkQuiet(2*time.Minute, baseTime.Add(26*time.Minute)), "JB-5", "table TTL")

		// 100ms backward ClockSet RPC followed by forward ClockSet preserves
		// gain earned during [BeforeMono, AfterMono] (120ms * 25 = 3s).
		rpcLives := []workload.LifeClock{{
			Life:        0,
			WallStart:   baseTime,
			WallEnd:     baseTime.Add(120 * time.Millisecond),
			MonoElapsed: 120 * time.Millisecond,
			Moves: []workload.ClockMove{
				{Kind: workload.ClockSet{Target: baseTime}, BeforeEvents: 0, AfterEvents: opt.Some(0), BeforeMono: 0, AfterMono: 0, WallAfter: opt.Some(baseTime)},
				{Kind: workload.ClockSet{Target: baseTime.Add(72 * time.Hour)}, BeforeEvents: 2, AfterEvents: opt.Some(2), BeforeMono: 10 * time.Millisecond, AfterMono: 10 * time.Millisecond, WallAfter: opt.Some(baseTime.Add(72 * time.Hour))},
				{Kind: workload.ClockSet{Target: baseTime}, BeforeEvents: 2, AfterEvents: opt.Some(2), BeforeMono: 20 * time.Millisecond, AfterMono: 120 * time.Millisecond, WallAfter: opt.Some(baseTime)},
				{Kind: workload.ClockSet{Target: baseTime.Add(72 * time.Hour)}, BeforeEvents: 2, AfterEvents: opt.Some(2), BeforeMono: 120 * time.Millisecond, AfterMono: 120 * time.Millisecond, WallAfter: opt.Some(baseTime.Add(72 * time.Hour))},
			},
		}}
		rpcEv := []workload.EventTiming{
			{Life: 0, Mono: 0}, {Life: 0, Mono: 5 * time.Millisecond},
			{Life: 0, Mono: 120 * time.Millisecond}, {Life: 0, Mono: 120 * time.Millisecond},
		}
		vsRPC, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime)},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(72*time.Hour), baseTime.Add(72*time.Hour))},
				},
			},
			Ops:          p2Ops,
			CommitOp:     map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1},
			Lives:        rpcLives,
			Events:       rpcEv,
			TTLDeletions: []clockcheck.TTLDeletion{{Shard: shard0, LSN: 2, Deadline: ids.EpochMicrosOf(baseTime.Add(3 * time.Second))}},
		})
		if err != nil {
			t.Fatal(err)
		}
		requireNoViolations(t, vsRPC)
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
		cfStream := checkcore.NewFindings(nil, nil)
		livesStream, opsStream := makeLives(0)
		stNoLimit := catalog.NewStream(streamID)
		stNoLimit.MaxAge = opt.Some(ids.DurationMicros((2 * time.Hour).Microseconds()))
		vsStreamScene, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, mustDescPut(t, stNoLimit), logentry.StreamAppend{Stream: streamID, Position: 1, Events: [][]byte{mustStreamEvent(t, evID, 1, visAt)}}, logentry.TablePut{Key: visKey, Value: visVal})},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour), baseTime.Add(48*time.Hour), logentry.TableDelete{Key: visKey})},
				},
			},
			Ops:      opsStream,
			CommitOp: map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1},
			Lives:    livesStream,
			Findings: cfStream,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vsStreamScene, "EV-9", "stream 10")
		if cfStream.Scenes()[clockcheck.SceneStreamMaxAgeChecked] != 1 {
			t.Fatalf("SceneStreamMaxAgeChecked = %d, want 1", cfStream.Scenes()[clockcheck.SceneStreamMaxAgeChecked])
		}
		requireNoViolations(t, run(opt.None[uint64](), 10*time.Minute))
		requireNoViolations(t, run(opt.Some(uint64(1<<20)), 0))
	})

	t.Run("later Meta drop does not excuse earlier shard deletion", func(t *testing.T) {
		const streamID = ids.ObjectID(21)
		const consumerID = ids.ObjectID(22)
		evID := [16]byte{0x15, 0x16}
		at := ids.EpochMicrosOf(baseTime)
		visKey, err := streamkey.StreamByVisibleAtKey(streamID, keyspace.NoTenant(), ids.StampOf(baseTime), at, 1)
		if err != nil {
			t.Fatal(err)
		}
		visVal := streamkey.EncodeStreamByVisibleAtValue(streamkey.StreamByVisibleAtValue{
			StreamEventRef: streamkey.StreamEventRef{Pos: 1, Size: 64},
			EmittedAt:      at,
			EventID:        evID,
		})
		dlqKey, err := consumerkey.ConsumerDLQKey(consumerID, keyspace.NoTenant(), at, evID)
		if err != nil {
			t.Fatal(err)
		}
		dlqVal := consumerkey.EncodeConsumerDeadLetter(consumerkey.ConsumerDeadLetter{
			Event:  consumerkey.ConsumerEvent{StreamEventRef: streamkey.StreamEventRef{Pos: 1, Size: 64}, Seq: 1, Stamp: ids.StampOf(baseTime), EmittedAt: at, VisibleAt: at},
			Reason: consumerkey.DeadLetterMaxDeliver,
		})
		compKey, err := consumerkey.CompletedRecordKey(consumerID, keyspace.NoTenant(), evID)
		if err != nil {
			t.Fatal(err)
		}
		compVal, err := consumerkey.EncodeCompletedRecord(consumerkey.CompletedRecord{Seq: 1, CompletedAt: at, Outcome: consumerkey.CompletedOutcomeAck, DeliverCount: 1})
		if err != nil {
			t.Fatal(err)
		}
		st := catalog.NewStream(streamID)
		st.MaxAge = opt.Some(ids.DurationMicros((2 * time.Hour).Microseconds()))
		cs := mustNewConsumer(streamID, consumerID)
		cs.DeadLetterMaxAge = opt.Some(ids.DurationMicros((2 * time.Hour).Microseconds()))
		cs.CompletedMaxAge = opt.Some(ids.DurationMicros((2 * time.Hour).Microseconds()))
		lives, ops := makeLives(0)
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shardmap.MetaID: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, mustDescPut(t, st), mustDescPut(t, cs))},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour), baseTime.Add(48*time.Hour), logentry.TableDelete{Key: catalog.DescriptorKey(streamID)}, logentry.TableDelete{Key: catalog.DescriptorKey(consumerID)})},
				},
				shard0: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime,
						mustDescPut(t, st),
						mustDescPut(t, cs),
						logentry.StreamAppend{Stream: streamID, Position: 1, Events: [][]byte{mustStreamEvent(t, evID, 1, at)}},
						logentry.TablePut{Key: visKey, Value: visVal},
						logentry.TablePut{Key: dlqKey, Value: dlqVal},
						logentry.TablePut{Key: compKey, Value: compVal},
					)},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour), baseTime.Add(48*time.Hour),
						logentry.TableDelete{Key: visKey},
						logentry.TableDelete{Key: dlqKey},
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
		requireViolation(t, vs, "EV-9", "stream 21")
		requireViolation(t, vs, "EV-2", "consumer 22")
		requireViolation(t, vs, "EV-12", "object 22")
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
		cfDLQ := checkcore.NewFindings(nil, nil)
		livesDLQ, opsDLQ := makeLives(0)
		csDLQ := mustNewConsumer(streamID, consumerID)
		csDLQ.DeadLetterMaxAge = opt.Some(ids.DurationMicros((2 * time.Hour).Microseconds()))
		vsDLQScene, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, mustDescPut(t, csDLQ), logentry.StreamAppend{Stream: streamID, Position: 1, Events: [][]byte{mustStreamEvent(t, evID, 1, deadAt)}}, logentry.TablePut{Key: dlqKey, Value: dlqVal})},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour), baseTime.Add(48*time.Hour), logentry.TableDelete{Key: dlqKey})},
				},
			},
			Ops:      opsDLQ,
			CommitOp: map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1},
			Lives:    livesDLQ,
			Findings: cfDLQ,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vsDLQScene, "EV-2", "consumer 12")
		if cfDLQ.Scenes()[clockcheck.SceneDLQAgeChecked] != 1 {
			t.Fatalf("SceneDLQAgeChecked = %d, want 1", cfDLQ.Scenes()[clockcheck.SceneDLQAgeChecked])
		}
		requireNoViolations(t, run(opt.None[uint64](), 10*time.Minute, nil))
		requireNoViolations(t, run(opt.Some(uint64(1<<20)), 0, nil))
		requireNoViolations(t, run(opt.None[uint64](), 0, history.ExecuteTxRequest{Steps: []history.Step{{SQL: "DELETE FROM dead_letters(c)"}}}))
		requireNoViolations(t, run(opt.None[uint64](), 0, history.ExecuteTxRequest{Steps: []history.Step{{SQL: "REDRIVE FROM dead_letters(c)"}}}))
	})

	t.Run("DLQ mixed inflight delete exempts only bytes explained by size limit", func(t *testing.T) {
		const streamID = ids.ObjectID(15)
		const consumerID = ids.ObjectID(16)
		ev1 := [16]byte{0x31}
		ev2 := [16]byte{0x32}
		evInflight := [16]byte{0x33}
		at := ids.EpochMicrosOf(baseTime)
		mkDLQ := func(id [16]byte, pos ids.StreamPos, sz uint32) ([]byte, []byte) {
			k, err := consumerkey.ConsumerDLQKey(consumerID, keyspace.NoTenant(), at, id)
			if err != nil {
				t.Fatal(err)
			}
			v := consumerkey.EncodeConsumerDeadLetter(consumerkey.ConsumerDeadLetter{
				Event:  consumerkey.ConsumerEvent{StreamEventRef: streamkey.StreamEventRef{Pos: pos, Size: sz}, Seq: ids.StreamSeq(pos), Stamp: ids.StampOf(baseTime), EmittedAt: at, VisibleAt: at},
				Reason: consumerkey.DeadLetterMaxDeliver,
			})
			return k, v
		}
		dlq1Key, dlq1Val := mkDLQ(ev1, 1, 600<<10)
		dlq2Key, dlq2Val := mkDLQ(ev2, 2, 600<<10)
		infKey, err := consumerkey.ConsumerInflightKey(consumerID, keyspace.NoTenant(), evInflight)
		if err != nil {
			t.Fatal(err)
		}
		mkInf := func(sz uint32) logentry.TablePut {
			return logentry.TablePut{
				Key: infKey,
				Value: consumerkey.EncodeConsumerInflight(consumerkey.ConsumerInflight{
					Event:         consumerkey.ConsumerEvent{StreamEventRef: streamkey.StreamEventRef{Pos: 3, Size: sz}, Seq: 3, Stamp: ids.StampOf(baseTime), EmittedAt: at, VisibleAt: at},
					State:         consumerkey.StateDelivering,
					DueAt:         at,
					DeliveredAt:   at,
					AckWaitMicros: ids.DurationMicros((30 * time.Second).Microseconds()),
					Token:         1,
					DeliverCount:  1,
				}),
			}
		}
		runCase := func(maxSize opt.Val[uint64], infSize uint32, delSecond bool) []history.Violation {
			cs := mustNewConsumer(streamID, consumerID)
			cs.DeadLetterMaxAge = opt.Some(ids.DurationMicros((2 * time.Hour).Microseconds()))
			cs.DeadLetterMaxSize = maxSize
			initMuts := []logentry.Mutation{
				mustDescPut(t, cs),
				logentry.StreamAppend{Stream: streamID, Position: 1, Events: [][]byte{
					mustStreamEventSized(t, ev1, 1, at, 600<<10),
					mustStreamEventSized(t, ev2, 2, at, 600<<10),
					mustStreamEventSized(t, evInflight, 3, at, int(infSize)),
				}},
				logentry.TablePut{Key: dlq1Key, Value: dlq1Val},
				mkInf(infSize),
			}
			if delSecond {
				initMuts = append(initMuts, logentry.TablePut{Key: dlq2Key, Value: dlq2Val})
			}
			delMuts := []logentry.Mutation{
				logentry.TableDelete{Key: infKey},
				logentry.TableDelete{Key: dlq1Key},
			}
			if delSecond {
				delMuts = append(delMuts, logentry.TableDelete{Key: dlq2Key})
			}
			lives, ops := makeLives(0)
			vs, err := clockcheck.Check(clockcheck.Input{
				CommitsByShard: map[ids.ShardID][]history.Commit{
					shard0: {
						{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, initMuts...)},
						{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour), baseTime.Add(48*time.Hour), delMuts...)},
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
		// No size limit + unrelated inflight delete MUST report EV-2.
		requireViolation(t, runCase(opt.None[uint64](), 600<<10, false), "EV-2", "consumer 16")
		// Size limit + omitted transitioned event explaining eviction (600+600 > 1024) accepted.
		requireNoViolations(t, runCase(opt.Some(uint64(1<<20)), 600<<10, false))
		// Size limit + small omitted event (600+100 <= 1024) MUST report EV-2.
		requireViolation(t, runCase(opt.Some(uint64(1<<20)), 100<<10, false), "EV-2", "consumer 16")
		// Size limit + two deletes with 300 KiB omitted event (600+600+300 = 1500 ->
		// deleting the first leaves 900 <= 1024, so the second delete is unexplained).
		requireViolation(t, runCase(opt.Some(uint64(1<<20)), 300<<10, true), "EV-2", "consumer 16")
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
		cfComp := checkcore.NewFindings(nil, nil)
		livesComp, opsComp := makeLives(0)
		csComp := mustNewConsumer(streamID, consumerID)
		csComp.CompletedMaxAge = opt.Some(ids.DurationMicros((2 * time.Hour).Microseconds()))
		vsCompScene, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, mustDescPut(t, csComp), logentry.TablePut{Key: compKey, Value: compVal})},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour), baseTime.Add(48*time.Hour), logentry.TableDelete{Key: compKey})},
				},
			},
			Ops:      opsComp,
			CommitOp: map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1},
			Lives:    livesComp,
			Findings: cfComp,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vsCompScene, "EV-12", "object 14")
		if cfComp.Scenes()[clockcheck.SceneCompletedAgeChecked] != 1 {
			t.Fatalf("SceneCompletedAgeChecked = %d, want 1", cfComp.Scenes()[clockcheck.SceneCompletedAgeChecked])
		}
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
		cfIdem := checkcore.NewFindings(nil, nil)
		vsNC, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shardmap.GlobalID: {{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, logentry.TablePut{Key: k, Value: val})}},
			},
			Ops:      opsNC,
			CommitOp: map[checkcore.CommitRef]int{{Shard: shardmap.GlobalID, LSN: 1}: 0},
			Lives:    lives,
			Findings: cfIdem,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vsNC, "TX-6", "ran idempotency key")
		if cfIdem.Scenes()[clockcheck.SceneIdemSecondRunChecked] != 1 {
			t.Fatalf("SceneIdemSecondRunChecked = %d, want 1", cfIdem.Scenes()[clockcheck.SceneIdemSecondRunChecked])
		}

		opsPreKey := []history.Op{
			opsNC[0],
			{ID: 1, Invoked: 2, Ended: 3, Outcome: history.Fail, Reason: "IDEMPOTENCY_KEY_REUSED", Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{Key: opt.Some("k1")}}},
			{ID: 2, Invoked: 4, Ended: 5, Outcome: history.Fail, Reason: "TENANT_FENCED", Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{Key: opt.Some("k1")}}},
			{ID: 3, Invoked: 6, Ended: 7, Outcome: history.Fail, Reason: "PERMISSION_DENIED", Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{Key: opt.Some("k1")}}},
			{ID: 4, Invoked: 8, Ended: 9, Outcome: history.Fail, Reason: "UNAUTHENTICATED", Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{Key: opt.Some("k1")}}},
			{ID: 5, Invoked: 10, Ended: 11, Outcome: history.Fail, Reason: "", Error: "unavailable: dial tcp 127.0.0.1:1: connect: connection refused", Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{Key: opt.Some("k1")}}},
		}
		vsPreKey, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shardmap.GlobalID: {{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, logentry.TablePut{Key: k, Value: val})}},
			},
			Ops:      opsPreKey,
			CommitOp: map[checkcore.CommitRef]int{{Shard: shardmap.GlobalID, LSN: 1}: 0},
			Lives:    lives,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireNoViolations(t, vsPreKey)
	})

	t.Run("idempotency epoch history, rollback/unknown second runs, and Meta vs Global isolation", func(t *testing.T) {
		k := mustIdemKey(t, "k-ep")
		upper := append(append([]byte(nil), k...), 0xff)
		lives, _ := makeLives(0)

		// Earlier epoch rerun (op 1 at [2,3]) before later purge/re-commit (op 2 at [4,5]).
		opsEpoch := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{Key: opt.Some("k-ep")}}},
			{ID: 1, Invoked: 2, Ended: 3, Outcome: history.Fail, Reason: "CONSTRAINT_VIOLATION", Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{Key: opt.Some("k-ep")}}},
			{ID: 2, Invoked: 4, Ended: 5, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{Key: opt.Some("k-ep")}}},
		}
		vsEpoch, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shardmap.GlobalID: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, logentry.TablePut{Key: k, Value: mustEncodeIdemVal(baseTime, baseTime.Add(2*time.Hour))})},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour), baseTime.Add(48*time.Hour),
						logentry.TableDeleteRange{Lower: k, Upper: upper},
						logentry.TablePut{Key: k, Value: mustEncodeIdemVal(baseTime.Add(48*time.Hour), baseTime.Add(50*time.Hour))},
					)},
				},
			},
			Ops:      opsEpoch,
			CommitOp: map[checkcore.CommitRef]int{{Shard: shardmap.GlobalID, LSN: 1}: 0, {Shard: shardmap.GlobalID, LSN: 2}: 2},
			Lives:    lives,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vsEpoch, "TX-6", "operation 1 ran idempotency key")

		// Rolled-back OK transaction and mid-stream Unknown transaction are caught.
		for _, tc := range []struct {
			name string
			op   history.Op
		}{
			{
				name: "rollback_ok",
				op: history.Op{
					ID: 1, Invoked: 2, Ended: 3, Outcome: history.OK, Finish: history.FinishRollback,
					Request: &history.Request{Life: 0, Body: history.TransactionRequest{Key: opt.Some("k-ep"), Steps: []history.Step{{SQL: "SELECT 1"}}}},
				},
			},
			{
				name: "midstream_unknown",
				op: history.Op{
					ID: 1, Invoked: 2, Ended: 3, Outcome: history.Unknown,
					Request: &history.Request{Life: 0, Body: history.TransactionRequest{Key: opt.Some("k-ep"), Steps: []history.Step{{SQL: "SELECT 1"}}}},
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				vs, err := clockcheck.Check(clockcheck.Input{
					CommitsByShard: map[ids.ShardID][]history.Commit{
						shardmap.GlobalID: {{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, logentry.TablePut{Key: k, Value: mustEncodeIdemVal(baseTime, baseTime.Add(2*time.Hour))})}},
					},
					Ops:      []history.Op{opsEpoch[0], tc.op},
					CommitOp: map[checkcore.CommitRef]int{{Shard: shardmap.GlobalID, LSN: 1}: 0},
					Lives:    lives,
				})
				if err != nil {
					t.Fatal(err)
				}
				requireViolation(t, vs, "TX-6", "operation 1 ran idempotency key")
			})
		}

		// Meta DDL op with NoTenant key must not collide with Global DML key of same bytes,
		// while matching a Meta DDL commit on shardmap.MetaID.
		opsMetaGlobal := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{Key: opt.Some("k-ep"), Steps: []history.Step{{SQL: "INSERT INTO t (id) VALUES (1)"}}}}},
			{ID: 1, Invoked: 2, Ended: 3, Outcome: history.Fail, Reason: "OBJECT_ALREADY_EXISTS", Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{Key: opt.Some("k-ep"), Steps: []history.Step{{SQL: "CREATE TABLE t2 (id INT64, PRIMARY KEY (id))"}}}}},
		}
		vsMeta, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shardmap.GlobalID: {{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, logentry.TablePut{Key: k, Value: mustEncodeIdemVal(baseTime, baseTime.Add(2*time.Hour))})}},
			},
			Ops:      opsMetaGlobal,
			CommitOp: map[checkcore.CommitRef]int{{Shard: shardmap.GlobalID, LSN: 1}: 0},
			Lives:    lives,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireNoViolations(t, vsMeta)

		opsMetaSame := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{Key: opt.Some("k-ep"), Steps: []history.Step{{SQL: "CREATE TABLE t2 (id INT64, PRIMARY KEY (id))"}}}}},
			opsMetaGlobal[1],
		}
		vsMetaSame, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shardmap.MetaID: {{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, logentry.TablePut{Key: k, Value: mustEncodeIdemVal(baseTime, baseTime.Add(2*time.Hour))})}},
			},
			Ops:      opsMetaSame,
			CommitOp: map[checkcore.CommitRef]int{{Shard: shardmap.MetaID, LSN: 1}: 0},
			Lives:    lives,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vsMetaSame, "TX-6", "operation 1 ran idempotency key")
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
				shardmap.GlobalID: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, logentry.TablePut{Key: k, Value: mustEncodeIdemVal(baseTime, baseTime.Add(2*time.Hour))})},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour), baseTime.Add(48*time.Hour),
						logentry.TableDeleteRange{Lower: k, Upper: upper},
						logentry.TablePut{Key: k, Value: mustEncodeIdemVal(baseTime.Add(48*time.Hour), baseTime.Add(50*time.Hour))},
					)},
				},
			},
			Ops:      ops,
			CommitOp: map[checkcore.CommitRef]int{{Shard: shardmap.GlobalID, LSN: 1}: 0, {Shard: shardmap.GlobalID, LSN: 2}: 1},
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
		runRestart := func(life1Elapsed time.Duration) []history.Violation {
			lives := []workload.LifeClock{
				{Life: 0, WallStart: baseTime, WallEnd: baseTime.Add(25 * time.Second), MonoElapsed: 25 * time.Second},
				{Life: 1, WallStart: baseTime.Add(25 * time.Second), WallEnd: baseTime.Add(25*time.Second + life1Elapsed), MonoElapsed: life1Elapsed, UptimeFilePresent: true},
			}
			ev := []workload.EventTiming{
				{Life: 0, Mono: 0}, {Life: 0, Mono: 0},
				{Life: 1, Mono: life1Elapsed}, {Life: 1, Mono: life1Elapsed},
			}
			ops := []history.Op{
				{ID: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}},
				{ID: 1, Invoked: 2, Ended: 3, Outcome: history.OK, Request: &history.Request{Life: 1, Body: history.ExecuteTxRequest{}}},
			}
			vs, err := clockcheck.Check(clockcheck.Input{
				CommitsByShard: map[ids.ShardID][]history.Commit{
					shard0: {
						{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, mkInf(consumerkey.StateDelivering, 1, 30*time.Second))},
						{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(25*time.Second+life1Elapsed), baseTime.Add(25*time.Second+life1Elapsed), mkInf(consumerkey.StateRetryWaiting, 1, 30*time.Second))},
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
			return vs
		}
		requireViolation(t, runRestart(29*time.Second), "EV-4", "before ack_wait")
		requireNoViolations(t, runRestart(30*time.Second))
	})

	t.Run("MaxDeliver to DLQ expiry checked and cross-consumer dlqPut isolated", func(t *testing.T) {
		const c2 = ids.ObjectID(31)
		infKey2, err := consumerkey.ConsumerInflightKey(c2, keyspace.NoTenant(), evID)
		if err != nil {
			t.Fatal(err)
		}
		mkDLQ := func(cid ids.ObjectID, reason consumerkey.DeadLetterReason) logentry.TablePut {
			k, err := consumerkey.ConsumerDLQKey(cid, keyspace.NoTenant(), ids.EpochMicrosOf(baseTime), evID)
			if err != nil {
				t.Fatal(err)
			}
			return logentry.TablePut{
				Key: k,
				Value: consumerkey.EncodeConsumerDeadLetter(consumerkey.ConsumerDeadLetter{
					Event:  consumerkey.ConsumerEvent{StreamEventRef: streamkey.StreamEventRef{Pos: 1, Size: 64}, Seq: 1, Stamp: ids.StampOf(baseTime), EmittedAt: ids.EpochMicrosOf(baseTime), VisibleAt: ids.EpochMicrosOf(baseTime)},
					Reason: reason,
				}),
			}
		}
		runDLQExp := func(elapsed time.Duration, withOtherConsumer bool) []history.Violation {
			lc := workload.LifeClock{Life: 0, WallStart: baseTime, WallEnd: baseTime.Add(elapsed), MonoElapsed: elapsed}
			ev := []workload.EventTiming{{Life: 0, Mono: 0}, {Life: 0, Mono: 0}, {Life: 0, Mono: elapsed}, {Life: 0, Mono: elapsed}}
			ops := []history.Op{
				{ID: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}},
				{ID: 1, Invoked: 2, Ended: 3, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}},
			}
			initMuts := []logentry.Mutation{mkInf(consumerkey.StateDelivering, 1, 30*time.Second)}
			endMuts := []logentry.Mutation{logentry.TableDelete{Key: infKey}, mkDLQ(consumerID, consumerkey.DeadLetterMaxDeliver)}
			if withOtherConsumer {
				initMuts = append(initMuts, logentry.TablePut{Key: infKey2, Value: mkInf(consumerkey.StateDelivering, 2, 30*time.Second).Value})
				endMuts = append(endMuts, logentry.TableDelete{Key: infKey2}, mkDLQ(c2, consumerkey.DeadLetterTerm))
			}
			vs, err := clockcheck.Check(clockcheck.Input{
				CommitsByShard: map[ids.ShardID][]history.Commit{
					shard0: {
						{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, initMuts...)},
						{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(elapsed), baseTime.Add(elapsed), endMuts...)},
					},
				},
				Ops:      ops,
				CommitOp: map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1},
				Lives:    []workload.LifeClock{lc},
				Events:   ev,
			})
			if err != nil {
				t.Fatal(err)
			}
			return vs
		}
		requireViolation(t, runDLQExp(29*time.Second, false), "EV-4", "consumer 30")
		requireNoViolations(t, runDLQExp(30*time.Second, false))
		// Consumer 2 puts DeadLetterTerm on the same evID after Consumer 1's DeadLetterMaxDeliver.
		requireViolation(t, runDLQExp(10*time.Second, true), "EV-4", "consumer 30")
	})

	t.Run("EndLSN clamps unattributed life-tail commit to owning life", func(t *testing.T) {
		lives := []workload.LifeClock{
			{
				Life:        0,
				WallStart:   baseTime,
				WallEnd:     baseTime.Add(time.Second),
				MonoElapsed: time.Second,
				EndLSN:      map[ids.ShardID]logentry.LSN{shard0: 2},
			},
			{
				Life:              1,
				UptimeFilePresent: true,
				WallStart:         baseTime.Add(time.Second),
				WallEnd:           baseTime.Add(2 * time.Second),
				MonoElapsed:       time.Second,
				EndLSN:            map[ids.ShardID]logentry.LSN{shard0: 3},
				Moves: []workload.ClockMove{
					{Kind: workload.ClockAdvance{By: 6 * time.Minute}, BeforeEvents: 2, AfterEvents: opt.Some(2), BeforeMono: 100 * time.Millisecond, AfterMono: 100 * time.Millisecond},
				},
			},
		}
		ev := []workload.EventTiming{
			{Life: 0, Mono: 0}, {Life: 0, Mono: 0},
			{Life: 1, Mono: time.Second}, {Life: 1, Mono: time.Second},
		}
		ops := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}},
			{ID: 1, Invoked: 2, Ended: 3, Outcome: history.OK, Request: &history.Request{Life: 1, Body: history.ExecuteTxRequest{}}},
		}
		// LSN 2 is unattributed at the tail of Life 0 (EndLSN=2). Without
		// EndLSN clamping, LSN 2 would stretch into Life 1's +6m advance.
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, mkInf(consumerkey.StateDelivering, 1, 30*time.Second))},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(time.Second), baseTime.Add(time.Second), mkInf(consumerkey.StateRetryWaiting, 1, 30*time.Second))},
					{LSN: 3, Data: mustEncodeEntry(t, baseTime.Add(6*time.Minute), baseTime.Add(6*time.Minute))},
				},
			},
			Ops:      ops,
			CommitOp: map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 3}: 1},
			Lives:    lives,
			Events:   ev,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vs, "EV-4", "before ack_wait")
	})

	t.Run("snapshot age and SNAPSHOT_EXPIRED enforced from history and events", func(t *testing.T) {
		runHist := func(advance time.Duration, replayed bool) []history.Violation {
			lc := workload.LifeClock{
				Life:        0,
				WallStart:   baseTime,
				WallEnd:     baseTime.Add(time.Second),
				MonoElapsed: time.Second,
				Moves: []workload.ClockMove{
					{Kind: workload.ClockAdvance{By: advance}, BeforeEvents: 2, AfterEvents: opt.Some(2), BeforeMono: 10 * time.Millisecond, AfterMono: 10 * time.Millisecond},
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
		requireViolation(t, runHist(5*time.Minute+time.Second, false), "TX-4", "exceeding limit")
		requireNoViolations(t, runHist(5*time.Minute, false))
		requireNoViolations(t, runHist(6*time.Minute, true))

		runExpired := func(advance time.Duration) []history.Violation {
			lc := workload.LifeClock{
				Life:        0,
				WallStart:   baseTime,
				WallEnd:     baseTime.Add(time.Second),
				MonoElapsed: time.Second,
				Moves: []workload.ClockMove{
					{Kind: workload.ClockAdvance{By: advance}, BeforeEvents: 1, AfterEvents: opt.Some(1), BeforeMono: 10 * time.Millisecond, AfterMono: 10 * time.Millisecond},
				},
			}
			ev := []workload.EventTiming{
				{Life: 0, Mono: 0}, {Life: 0, Mono: 10 * time.Millisecond},
				{Life: 0, Mono: 10 * time.Millisecond}, {Life: 0, Mono: 10 * time.Millisecond},
			}
			op := history.Op{
				ID:      9,
				Invoked: 0,
				Ended:   3,
				Outcome: history.Fail,
				Reason:  "SNAPSHOT_EXPIRED",
				Request: &history.Request{Life: 0, Body: history.TransactionRequest{}},
			}
			vs, err := clockcheck.Check(clockcheck.Input{
				Ops:    []history.Op{op},
				Lives:  []workload.LifeClock{lc},
				Events: ev,
			})
			if err != nil {
				t.Fatal(err)
			}
			return vs
		}
		requireViolation(t, runExpired(5*time.Minute-time.Second), "TX-4", "SNAPSHOT_EXPIRED")
		requireNoViolations(t, runExpired(5*time.Minute))
	})
}
