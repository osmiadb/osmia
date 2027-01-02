package clockcheck_test

import (
	"encoding/binary"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/format/stamp"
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

// candidates attributes each commit of m to its candidate sends.
func candidates(m map[checkcore.CommitRef][]int) func(ids.ShardID, logentry.LSN) ([]int, bool) {
	return func(sid ids.ShardID, lsn logentry.LSN) ([]int, bool) {
		sends, ok := m[checkcore.CommitRef{Shard: sid, LSN: lsn}]
		return sends, ok
	}
}

// oneSend attributes each commit of m to its one send.
func oneSend(m map[checkcore.CommitRef]int) func(ids.ShardID, logentry.LSN) ([]int, bool) {
	each := make(map[checkcore.CommitRef][]int, len(m))
	for ref, send := range m {
		each[ref] = []int{send}
	}
	return candidates(each)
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
			Ops:       []history.Op{op0, op1},
			CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1}),
			Lives:     []workload.LifeClock{lc},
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
			Ops:       []history.Op{op0},
			CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0}),
			Lives:     []workload.LifeClock{lc},
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vsBad, "TX-7", "outside every reachable harness clock interval")
	})

	t.Run("entry date past the monotonic span of its operation rejected", func(t *testing.T) {
		date := baseTime.Add(30 * time.Second)
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{shard0: {{LSN: 1, Data: mustEncodeEntry(t, date, date)}}},
			Ops:            []history.Op{{ID: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}}},
			CommitOps:      oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: logentry.LSN(1)}: 0}),
			Events:         []workload.EventTiming{{Life: 0, Mono: time.Millisecond}, {Life: 0, Mono: 2 * time.Millisecond}},
			Lives:          []workload.LifeClock{{Life: 0, WallStart: baseTime, WallEnd: baseTime.Add(time.Minute), MonoElapsed: time.Minute}},
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vs, "TX-7", "outside every reachable harness clock interval")
	})

	t.Run("entry date at the wall end of a life accepted when monotonic time is shorter", func(t *testing.T) {
		end := baseTime.Add(64 * time.Millisecond)
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {{LSN: 1, Data: mustEncodeEntry(t, end, end)}},
			},
			Lives: []workload.LifeClock{{Life: 0, WallStart: baseTime, WallEnd: end, MonoElapsed: 63 * time.Millisecond}},
		})
		if err != nil {
			t.Fatal(err)
		}
		requireNoViolations(t, vs)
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
			Ops:       []history.Op{op},
			CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0}),
			Lives:     []workload.LifeClock{lc},
			Events:    ev,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireNoViolations(t, vsOK)

		vsBad, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {{LSN: 1, Data: mustEncodeEntry(t, baseTime.Add(59*time.Minute), baseTime.Add(59*time.Minute))}},
			},
			Ops:       []history.Op{op},
			CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0}),
			Lives:     []workload.LifeClock{lc},
			Events:    ev,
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
			Ops:       []history.Op{opUnk},
			CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0}),
			Lives:     []workload.LifeClock{lc},
			Events:    ev,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireNoViolations(t, vsUnkOK)

		vsUnkBad, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {{LSN: 1, Data: mustEncodeEntry(t, baseTime.Add(61*time.Minute), baseTime.Add(61*time.Minute))}},
			},
			Ops:       []history.Op{opUnk},
			CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0}),
			Lives:     []workload.LifeClock{lc},
			Events:    ev,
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
			CommitOps:    oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1}),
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
			CommitOps:    oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1}),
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
				CommitOps:    oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1}),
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
				CommitOps:    oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 2}),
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
				CommitOps:    oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1}),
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
			CommitOps:    oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 3}: 1}),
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
			CommitOps:    oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1}),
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
				CommitOps:    oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1}),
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
			CommitOps:    oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1}),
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
				Ops:       ops,
				CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1}),
				Lives:     lives,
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
			Ops:       opsStream,
			CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1}),
			Lives:     livesStream,
			Findings:  cfStream,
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
		st := catalog.NewStream(streamID)
		st.MaxAge = opt.Some(ids.DurationMicros((2 * time.Hour).Microseconds()))
		cs := mustNewConsumer(streamID, consumerID)
		cs.DeadLetterMaxAge = opt.Some(ids.DurationMicros((2 * time.Hour).Microseconds()))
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
					)},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour), baseTime.Add(48*time.Hour),
						logentry.TableDelete{Key: visKey},
						logentry.TableDelete{Key: dlqKey},
					)},
				},
			},
			Ops:       ops,
			CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1}),
			Lives:     lives,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vs, "EV-9", "stream 21")
		requireViolation(t, vs, "EV-2", "consumer 22")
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
				Ops:       ops,
				CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1}),
				Lives:     lives,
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
			Ops:       opsDLQ,
			CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1}),
			Lives:     livesDLQ,
			Findings:  cfDLQ,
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

		// One candidate send that deletes or redrives dead letters exempts the
		// deletion, whichever place it has among the candidates.
		for _, sql := range []string{"DELETE FROM dead_letters(c)", "REDRIVE FROM dead_letters(c)"} {
			lives, ops := makeLives(0)
			third := ops[1]
			third.ID = 2
			third.Request = &history.Request{Life: ops[1].Request.Life, Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: sql}}}}
			vs, err := clockcheck.Check(clockcheck.Input{
				CommitsByShard: map[ids.ShardID][]history.Commit{
					shard0: {
						{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, mustDescPut(t, csDLQ), logentry.StreamAppend{Stream: streamID, Position: 1, Events: [][]byte{mustStreamEvent(t, evID, 1, deadAt)}}, logentry.TablePut{Key: dlqKey, Value: dlqVal})},
						{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour), baseTime.Add(48*time.Hour), logentry.TableDelete{Key: dlqKey})},
					},
				},
				Ops:       append(ops, third),
				CommitOps: candidates(map[checkcore.CommitRef][]int{{Shard: shard0, LSN: 1}: {0}, {Shard: shard0, LSN: 2}: {1, 2}}),
				Lives:     lives,
			})
			if err != nil {
				t.Fatal(err)
			}
			requireNoViolations(t, vs)

			first := []history.Op{ops[0], third, ops[1]}
			first[1].ID, first[2].ID = 1, 2
			vs, err = clockcheck.Check(clockcheck.Input{
				CommitsByShard: map[ids.ShardID][]history.Commit{
					shard0: {
						{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, mustDescPut(t, csDLQ), logentry.StreamAppend{Stream: streamID, Position: 1, Events: [][]byte{mustStreamEvent(t, evID, 1, deadAt)}}, logentry.TablePut{Key: dlqKey, Value: dlqVal})},
						{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour), baseTime.Add(48*time.Hour), logentry.TableDelete{Key: dlqKey})},
					},
				},
				Ops:       first,
				CommitOps: candidates(map[checkcore.CommitRef][]int{{Shard: shard0, LSN: 1}: {0}, {Shard: shard0, LSN: 2}: {1, 2}}),
				Lives:     lives,
			})
			if err != nil {
				t.Fatal(err)
			}
			requireNoViolations(t, vs)
		}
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
		dlqInfKey, err := consumerkey.ConsumerDLQKey(consumerID, keyspace.NoTenant(), at, evInflight)
		if err != nil {
			t.Fatal(err)
		}
		metaKey := consumerkey.ConsumerShardMetaKey(consumerID)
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
			dropped := uint64(2)
			delMuts := []logentry.Mutation{
				logentry.TableDelete{Key: infKey},
				logentry.TableDelete{Key: dlq1Key},
				logentry.TableDelete{Key: dlqInfKey},
			}
			if delSecond {
				dropped = 3
				delMuts = append(delMuts, logentry.TableDelete{Key: dlq2Key})
			}
			delMuts = append(delMuts, logentry.TablePut{
				Key:   metaKey,
				Value: consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{DLQDroppedCount: dropped}),
			})
			lives, ops := makeLives(0)
			vs, err := clockcheck.Check(clockcheck.Input{
				CommitsByShard: map[ids.ShardID][]history.Commit{
					shard0: {
						{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, initMuts...)},
						{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour), baseTime.Add(48*time.Hour), delMuts...)},
					},
				},
				Ops:       ops,
				CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1}),
				Lives:     lives,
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

	t.Run("ACK bytes do not excuse premature DLQ deletion", func(t *testing.T) {
		const streamID, consumerID = ids.ObjectID(15), ids.ObjectID(16)
		dead, acked, small, older := [16]byte{0x31}, [16]byte{0x33}, [16]byte{0x34}, [16]byte{0x35}
		at := ids.EpochMicrosOf(baseTime)
		ev := func(pos ids.StreamPos, sz uint32) consumerkey.ConsumerEvent {
			return consumerkey.ConsumerEvent{StreamEventRef: streamkey.StreamEventRef{Pos: pos, Size: sz}, Seq: ids.StreamSeq(pos), Stamp: ids.StampOf(baseTime), EmittedAt: at, VisibleAt: at}
		}
		dlqKey, err := consumerkey.ConsumerDLQKey(consumerID, keyspace.NoTenant(), at, dead)
		if err != nil {
			t.Fatal(err)
		}
		infKey, err := consumerkey.ConsumerInflightKey(consumerID, keyspace.NoTenant(), acked)
		if err != nil {
			t.Fatal(err)
		}
		smallInfKey, err := consumerkey.ConsumerInflightKey(consumerID, keyspace.NoTenant(), small)
		if err != nil {
			t.Fatal(err)
		}
		smallDLQKey, err := consumerkey.ConsumerDLQKey(consumerID, keyspace.NoTenant(), at, small)
		if err != nil {
			t.Fatal(err)
		}
		ackedDLQKey, err := consumerkey.ConsumerDLQKey(consumerID, keyspace.NoTenant(), at, acked)
		if err != nil {
			t.Fatal(err)
		}
		otherTenantDLQKey, err := consumerkey.ConsumerDLQKey(consumerID, keyspace.ForTenant(ids.TenantTypeID(1), "t"), at, acked)
		if err != nil {
			t.Fatal(err)
		}
		olderInfKey, err := consumerkey.ConsumerInflightKey(consumerID, keyspace.NoTenant(), older)
		if err != nil {
			t.Fatal(err)
		}
		// Dead-lettered long enough ago that deleting it by age is allowed.
		olderDLQKey, err := consumerkey.ConsumerDLQKey(consumerID, keyspace.NoTenant(), ids.EpochMicrosOf(baseTime.Add(-100*time.Hour)), older)
		if err != nil {
			t.Fatal(err)
		}
		olderAbsentDLQKey, err := consumerkey.ConsumerDLQKey(consumerID, keyspace.NoTenant(), at, older)
		if err != nil {
			t.Fatal(err)
		}
		metaKey := consumerkey.ConsumerShardMetaKey(consumerID)
		metaPut := func(dropped uint64) logentry.TablePut {
			return logentry.TablePut{Key: metaKey, Value: consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{DLQDroppedCount: dropped})}
		}
		cs := mustNewConsumer(streamID, consumerID)
		cs.DeadLetterMaxAge = opt.Some(ids.DurationMicros((2 * time.Hour).Microseconds()))
		cs.DeadLetterMaxSize = opt.Some(uint64(1 << 20))
		lives := []workload.LifeClock{{
			WallStart: baseTime, WallEnd: baseTime.Add(time.Minute), MonoElapsed: time.Minute,
			Moves: []workload.ClockMove{
				{Kind: workload.ClockSet{Target: baseTime}, AfterEvents: opt.Some(0), WallAfter: opt.Some(baseTime)},
				{Kind: workload.ClockSet{Target: baseTime.Add(48 * time.Hour)}, BeforeEvents: 2, AfterEvents: opt.Some(2), BeforeMono: 10 * time.Second, AfterMono: 10 * time.Second, WallAfter: opt.Some(baseTime.Add(48 * time.Hour))},
			},
		}}
		ops := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{}}},
			{ID: 1, Invoked: 2, Ended: 3, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{
				Steps:             []history.Step{{SQL: "ACK ON c 'r'"}},
				CausalSettlements: []history.CausalSettlement{{EventID: "33000000-0000-0000-0000-000000000000", Action: history.SettleAck, Target: "c"}},
			}}},
		}
		runAck := func(extraInit, extraSettle []logentry.Mutation) []history.Violation {
			initMuts := append([]logentry.Mutation{
				mustDescPut(t, cs),
				logentry.StreamAppend{Stream: streamID, Position: 1, Events: [][]byte{
					mustStreamEventSized(t, dead, 1, at, 600<<10),
					mustStreamEventSized(t, acked, 2, at, 600<<10),
					mustStreamEventSized(t, small, 3, at, 100<<10),
					mustStreamEventSized(t, older, 4, at, 300<<10),
				}},
				logentry.TablePut{Key: dlqKey, Value: consumerkey.EncodeConsumerDeadLetter(consumerkey.ConsumerDeadLetter{Event: ev(1, 600<<10), Reason: consumerkey.DeadLetterTerm})},
				logentry.TablePut{Key: infKey, Value: consumerkey.EncodeConsumerInflight(consumerkey.ConsumerInflight{Event: ev(2, 600<<10), State: consumerkey.StateDelivering, DueAt: at, DeliveredAt: at, AckWaitMicros: 30_000_000, Token: 1, DeliverCount: 1})},
			}, extraInit...)
			settle := append([]logentry.Mutation{logentry.TableDelete{Key: infKey}, logentry.TableDelete{Key: dlqKey}}, extraSettle...)
			vs, err := clockcheck.Check(clockcheck.Input{
				CommitsByShard: map[ids.ShardID][]history.Commit{shard0: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, initMuts...)},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour), baseTime.Add(48*time.Hour), settle...)},
				}},
				Ops:       ops,
				CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1}),
				Lives:     lives,
			})
			if err != nil {
				t.Fatal(err)
			}
			return vs
		}
		// Plain ACK of 600 KiB + premature delete of 600 KiB dead letter with 1 MiB limit.
		requireViolation(t, runAck(nil, nil), "EV-2", "consumer 16")
		// An absent DLQ key deletion without a DLQDroppedCount increase is not a size eviction.
		requireViolation(t, runAck(nil, []logentry.Mutation{logentry.TableDelete{Key: ackedDLQKey}}), "EV-2", "consumer 16")
		requireViolation(t, runAck(nil, []logentry.Mutation{logentry.TableDelete{Key: ackedDLQKey}, metaPut(0)}), "EV-2", "consumer 16")
		// A DLQ key covered by a range delete, or of another tenant, is not this event's size eviction.
		requireViolation(t, runAck(nil, []logentry.Mutation{
			logentry.TableDelete{Key: ackedDLQKey},
			logentry.TableDeleteRange{Lower: ackedDLQKey, Upper: append(slices.Clone(ackedDLQKey), 0)},
			metaPut(1),
		}), "EV-2", "consumer 16")
		requireViolation(t, runAck(nil, []logentry.Mutation{logentry.TableDelete{Key: otherTenantDLQKey}, metaPut(1)}), "EV-2", "consumer 16")
		// Deleting a dead letter that already existed is not a same-commit dead-lettering.
		requireViolation(t, runAck(
			[]logentry.Mutation{
				logentry.TablePut{Key: olderInfKey, Value: consumerkey.EncodeConsumerInflight(consumerkey.ConsumerInflight{Event: ev(4, 300<<10), State: consumerkey.StateDelivering, DueAt: at, DeliveredAt: at, AckWaitMicros: 30_000_000, Token: 3, DeliverCount: 1})},
				logentry.TablePut{Key: olderDLQKey, Value: consumerkey.EncodeConsumerDeadLetter(consumerkey.ConsumerDeadLetter{Event: ev(4, 300<<10), Reason: consumerkey.DeadLetterTerm})},
			},
			[]logentry.Mutation{logentry.TableDelete{Key: olderInfKey}, logentry.TableDelete{Key: olderDLQKey}, metaPut(1)},
		), "EV-2", "consumer 16")
		// An event that this commit keeps in the DLQ was not evicted from it.
		requireViolation(t, runAck(
			[]logentry.Mutation{
				logentry.TablePut{Key: olderInfKey, Value: consumerkey.EncodeConsumerInflight(consumerkey.ConsumerInflight{Event: ev(4, 300<<10), State: consumerkey.StateDelivering, DueAt: at, DeliveredAt: at, AckWaitMicros: 30_000_000, Token: 3, DeliverCount: 1})},
			},
			[]logentry.Mutation{
				logentry.TableDelete{Key: olderInfKey},
				logentry.TablePut{Key: olderDLQKey, Value: consumerkey.EncodeConsumerDeadLetter(consumerkey.ConsumerDeadLetter{Event: ev(4, 300<<10), Reason: consumerkey.DeadLetterTerm})},
				logentry.TableDelete{Key: olderAbsentDLQKey},
				metaPut(1),
			},
		), "EV-2", "consumer 16")
		// ACK + DLQDroppedCount bump from an age eviction still cannot excuse deletion.
		requireViolation(t, runAck(nil, []logentry.Mutation{
			logentry.TablePut{Key: metaKey, Value: consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{DLQDroppedCount: 1})},
		}), "EV-2", "consumer 16")
		// ACK of 600 KiB alongside a same-commit 100 KiB DLQ eviction counts only 100 KiB (600+100 <= 1024).
		requireViolation(t, runAck(
			[]logentry.Mutation{
				logentry.TablePut{Key: smallInfKey, Value: consumerkey.EncodeConsumerInflight(consumerkey.ConsumerInflight{Event: ev(3, 100<<10), State: consumerkey.StateDelivering, DueAt: at, DeliveredAt: at, AckWaitMicros: 30_000_000, Token: 2, DeliverCount: 1})},
			},
			[]logentry.Mutation{
				logentry.TableDelete{Key: smallInfKey},
				logentry.TableDelete{Key: smallDLQKey},
				logentry.TablePut{Key: metaKey, Value: consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{DLQDroppedCount: 2})},
			},
		), "EV-2", "consumer 16")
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
			Ops:       ops,
			CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1}),
			Lives:     lives,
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
			Ops:       ops,
			CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1}),
			Lives:     lives,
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
			Ops:       ops,
			CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1}),
			Lives:     lives,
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
			Ops:       opsNC,
			CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shardmap.GlobalID, LSN: 1}: 0}),
			Lives:     lives,
			Findings:  cfIdem,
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
			Ops:       opsPreKey,
			CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shardmap.GlobalID, LSN: 1}: 0}),
			Lives:     lives,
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
			Ops:       opsEpoch,
			CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shardmap.GlobalID, LSN: 1}: 0, {Shard: shardmap.GlobalID, LSN: 2}: 2}),
			Lives:     lives,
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
					Ops:       []history.Op{opsEpoch[0], tc.op},
					CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shardmap.GlobalID, LSN: 1}: 0}),
					Lives:     lives,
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
			Ops:       opsMetaGlobal,
			CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shardmap.GlobalID, LSN: 1}: 0}),
			Lives:     lives,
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
			Ops:       opsMetaSame,
			CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shardmap.MetaID, LSN: 1}: 0}),
			Lives:     lives,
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
			Ops:       ops,
			CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shardmap.GlobalID, LSN: 1}: 0, {Shard: shardmap.GlobalID, LSN: 2}: 1}),
			Lives:     lives,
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
			Ops:       ops,
			CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1}),
			Lives:     lives,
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
				Ops:       ops,
				CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1}),
				Consumes:  consumes,
				Lives:     []workload.LifeClock{lc},
				Events:    ev,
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
			Ops:       ops,
			CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1, {Shard: shard0, LSN: 3}: 2}),
			Lives:     []workload.LifeClock{lc},
			Events:    ev,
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
				Ops:       ops,
				CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1}),
				Lives:     lives,
				Events:    ev,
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
				Ops:       ops,
				CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1}),
				Lives:     []workload.LifeClock{lc},
				Events:    ev,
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
				EndLSN:      opt.Some(workload.LifeEndLSNs{ByShard: map[ids.ShardID]logentry.LSN{shard0: 2}}),
			},
			{
				Life:              1,
				UptimeFilePresent: true,
				WallStart:         baseTime.Add(time.Second),
				WallEnd:           baseTime.Add(2 * time.Second),
				MonoElapsed:       time.Second,
				EndLSN:            opt.Some(workload.LifeEndLSNs{ByShard: map[ids.ShardID]logentry.LSN{shard0: 3}}),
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
			Ops:       ops,
			CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 3}: 1}),
			Lives:     lives,
			Events:    ev,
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

func TestDLQHeldBytesIncludesRedrivenAndOutOfStream(t *testing.T) {
	const streamID = ids.ObjectID(40)
	const consumerID = ids.ObjectID(41)
	tenant := keyspace.ForTenant(1, "t1")
	evOld := [16]byte{0x41}
	evNew := [16]byte{0x42}
	at := ids.EpochMicrosOf(baseTime)
	mkDLQ := func(evID [16]byte, pos ids.StreamPos, sz uint32) ([]byte, []byte) {
		k, err := consumerkey.ConsumerDLQKey(consumerID, tenant, at, evID)
		if err != nil {
			t.Fatal(err)
		}
		v := consumerkey.EncodeConsumerDeadLetter(consumerkey.ConsumerDeadLetter{
			Event:  consumerkey.ConsumerEvent{StreamEventRef: streamkey.StreamEventRef{Pos: pos, Size: sz}, Seq: ids.StreamSeq(pos), Stamp: ids.StampOf(baseTime), EmittedAt: at, VisibleAt: at},
			Reason: consumerkey.DeadLetterMaxDeliver,
		})
		return k, v
	}
	oldKey, oldVal := mkDLQ(evOld, 1, 100<<10)
	newKey, newVal := mkDLQ(evNew, 2, 400<<10)
	metaKey := consumerkey.ConsumerShardMetaKey(consumerID)
	statsKey, err := consumerkey.ConsumerTenantStatsKey(consumerID, tenant)
	if err != nil {
		t.Fatal(err)
	}
	lives := []workload.LifeClock{{
		Life:        0,
		WallStart:   baseTime,
		WallEnd:     baseTime.Add(time.Minute),
		MonoElapsed: time.Minute,
		Moves: []workload.ClockMove{
			{Kind: workload.ClockSet{Target: baseTime}, BeforeEvents: 0, AfterEvents: opt.Some(0), BeforeMono: 0, AfterMono: 0, WallAfter: opt.Some(baseTime)},
			{Kind: workload.ClockSet{Target: baseTime.Add(48 * time.Hour)}, BeforeEvents: 2, AfterEvents: opt.Some(2), BeforeMono: 10 * time.Second, AfterMono: 10 * time.Second, WallAfter: opt.Some(baseTime.Add(48 * time.Hour))},
		},
	}}
	ops := []history.Op{
		{ID: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}},
		{ID: 1, Invoked: 2, Ended: 3, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}},
	}

	run := func(shardLimit, tenantLimit opt.Val[uint64], shardRedriven, shardOut, tenRedriven, tenOut uint64) []history.Violation {
		cs := mustNewConsumer(streamID, consumerID)
		cs.DeadLetterMaxAge = opt.Some(ids.DurationMicros((2 * time.Hour).Microseconds()))
		cs.DeadLetterMaxSize = shardLimit
		if tenantLimit.IsSome() {
			cs.MaxInflight = opt.None[uint64]()
			cs.MaxInflightPerTenant = opt.Some[uint64](16)
		}
		cs.DeadLetterMaxSizePerTenant = tenantLimit
		initMuts := []logentry.Mutation{
			mustDescPut(t, cs),
			logentry.StreamAppend{Stream: streamID, Position: 1, Events: [][]byte{
				mustStreamEventSized(t, evOld, 1, at, 100<<10),
				mustStreamEventSized(t, evNew, 2, at, 400<<10),
			}},
			logentry.TablePut{Key: oldKey, Value: oldVal},
			logentry.TablePut{Key: metaKey, Value: consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{
				ShardDLQCount:              1,
				ShardDLQBytes:              100 << 10,
				ShardInStreamRedrivenBytes: shardRedriven,
				ShardOutOfStreamBytes:      shardOut,
			})},
			logentry.TablePut{Key: statsKey, Value: consumerkey.EncodeConsumerTenantStats(consumerkey.ConsumerTenantStats{
				DLQCount:              1,
				DLQBytes:              100 << 10,
				InStreamRedrivenBytes: tenRedriven,
				OutOfStreamBytes:      tenOut,
			})},
		}
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, initMuts...)},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour), baseTime.Add(48*time.Hour),
						logentry.TablePut{Key: newKey, Value: newVal},
						logentry.TableDelete{Key: oldKey},
					)},
				},
			},
			Ops:       ops,
			CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1}),
			Lives:     lives,
		})
		if err != nil {
			t.Fatal(err)
		}
		return vs
	}

	const oneMiB = uint64(1 << 20)
	// 100 KiB DLQ + 600 KiB redriven + 400 KiB new = 1100 KiB > 1 MiB: legal size eviction.
	requireNoViolations(t, run(opt.Some(oneMiB), opt.None[uint64](), 600<<10, 0, 0, 0))
	// 100 KiB DLQ + 600 KiB out-of-stream + 400 KiB new = 1100 KiB > 1 MiB: legal size eviction.
	requireNoViolations(t, run(opt.Some(oneMiB), opt.None[uint64](), 0, 600<<10, 0, 0))
	// Without redriven/out-of-stream bytes, 100 KiB + 400 KiB <= 1 MiB: early EV-2.
	requireViolation(t, run(opt.Some(oneMiB), opt.None[uint64](), 0, 0, 0, 0), "EV-2", "consumer 41")
	// Per-tenant: 100 KiB DLQ + 600 KiB tenant redriven + 400 KiB new > 1 MiB: legal.
	requireNoViolations(t, run(opt.None[uint64](), opt.Some(oneMiB), 0, 0, 600<<10, 0))
	// Per-tenant: 100 KiB DLQ + 600 KiB tenant out-of-stream + 400 KiB new > 1 MiB: legal.
	requireNoViolations(t, run(opt.None[uint64](), opt.Some(oneMiB), 0, 0, 0, 600<<10))
	// Per-tenant under limit and converged (ConvergedPerTenantBytes=0 <= 1 MiB): early EV-2.
	requireViolation(t, run(opt.None[uint64](), opt.Some(oneMiB), 0, 0, 0, 0), "EV-2", "consumer 41")
}

func TestAdvanceUnseenRandomizedAgainstTracker(t *testing.T) {
	// Exact uptime.Tracker step function matching internal/node/internal/uptime
	// (nanosecond time.Time accumulation, rounded to EpochMicros on read).
	stepTracker := func(d time.Time, w time.Time, deltaM time.Duration) time.Time {
		w = w.UTC().Round(0)
		if deltaM <= 0 || !d.Before(w) {
			return d
		}
		cand := d
		if deltaM <= math.MaxInt64/25 {
			cand = cand.Add(deltaM * 25)
		} else {
			for range 25 {
				cand = cand.Add(deltaM)
				if !cand.Before(w) {
					break
				}
			}
		}
		if cand.After(w) {
			cand = w
		}
		return cand
	}

	rng := rand.New(rand.NewPCG(2440, 6))
	const cases = 5000
	for c := range cases {
		type simMove struct {
			atMono time.Duration
			kind   workload.ClockMoveKind
		}
		var plan []simMove
		switch c % 4 {
		case 0:
			// ahead -> +3m -> back -> ahead (with random waits spanning > SaveInterval)
			days := time.Duration(2+rng.IntN(6)) * 24 * time.Hour
			adv := time.Duration(1+rng.IntN(3)) * time.Minute
			t1 := time.Duration(rng.IntN(90)) * time.Second
			t2 := t1 + time.Duration(rng.IntN(90))*time.Second
			t3 := t2 + time.Duration(rng.IntN(90))*time.Second
			t4 := t3 + time.Duration(rng.IntN(90))*time.Second
			plan = []simMove{
				{0, workload.ClockSet{Target: baseTime}},
				{t1, workload.ClockSet{Target: baseTime.Add(days)}},
				{t2, workload.ClockAdvance{By: adv}},
				{t3, workload.ClockSet{Target: baseTime.Add(adv)}},
				{t4, workload.ClockSet{Target: baseTime.Add(days + adv)}},
			}
		case 1:
			// back_and_forward
			t1 := time.Duration(rng.IntN(90)) * time.Second
			t2 := t1 + time.Duration(rng.IntN(90))*time.Second
			t3 := t2 + time.Duration(rng.IntN(90))*time.Second
			plan = []simMove{
				{0, workload.ClockSet{Target: baseTime}},
				{t1, workload.ClockSet{Target: baseTime.Add(-time.Hour)}},
				{t2, workload.ClockAdvance{By: time.Hour}},
				{t3, workload.ClockSet{Target: baseTime.Add(time.Hour)}},
			}
		case 2:
			// sleep + jump back + jump ahead
			hrs := time.Duration(2+rng.IntN(22)) * time.Hour
			t1 := time.Duration(rng.IntN(90)) * time.Second
			t2 := t1 + time.Duration(rng.IntN(120))*time.Second
			plan = []simMove{
				{0, workload.ClockSet{Target: baseTime}},
				{t1, workload.ClockSet{Target: baseTime.Add(hrs)}},
				{t2, workload.ClockSet{Target: baseTime}},
			}
		default:
			// General random sequence of sets and advances.
			cur := time.Duration(0)
			plan = append(plan, simMove{0, workload.ClockSet{Target: baseTime}})
			nMoves := 2 + rng.IntN(6)
			for range nMoves {
				cur += time.Duration(rng.IntN(100)) * time.Second
				if rng.IntN(3) == 0 {
					plan = append(plan, simMove{cur, workload.ClockAdvance{By: time.Duration(1+rng.IntN(5)) * time.Minute}})
				} else {
					off := time.Duration(rng.IntN(10)-2) * time.Hour
					if rng.IntN(2) == 0 {
						off *= 24
					}
					plan = append(plan, simMove{cur, workload.ClockSet{Target: baseTime.Add(off)}})
				}
			}
		}

		tailDur := time.Duration(rng.IntN(120)) * time.Second
		endMono := plan[len(plan)-1].atMono + tailDur

		realW := baseTime
		realM := time.Duration(0)
		lastM := time.Duration(0)
		lastReal := time.Duration(0)
		lastReadReal := time.Duration(0)
		realD := baseTime

		moves := make([]workload.ClockMove, 0, len(plan))
		readNow := func() {
			realD = stepTracker(realD, realW, realM-lastM)
			lastM = realM
			lastReadReal = lastReal
		}
		advanceRealTo := func(target time.Duration) {
			for lastReadReal+time.Minute <= target {
				next := lastReadReal + time.Duration(1+rng.IntN(60))*time.Second
				if next > target {
					next = lastReadReal + time.Minute
				}
				realM += next - lastReal
				lastReal = next
				readNow()
			}
			// Optional random read before reaching target.
			if lastReal < target && rng.IntN(2) == 0 {
				mid := lastReal + time.Duration(rng.Int64N(int64(target-lastReal)))
				realM += mid - lastReal
				lastReal = mid
				readNow()
			}
			realM += target - lastReal
			lastReal = target
		}
		for idx, sm := range plan {
			advanceRealTo(sm.atMono)
			if idx == 0 || rng.IntN(2) == 0 {
				readNow()
			}
			switch k := sm.kind.(type) {
			case workload.ClockSet:
				realW = k.Target
			case workload.ClockAdvance:
				realW = realW.Add(k.By)
				realM += k.By
			}
			if rng.IntN(2) == 0 {
				readNow()
			}
			moves = append(moves, workload.ClockMove{
				Kind:         sm.kind,
				BeforeEvents: 0,
				AfterEvents:  opt.Some(0),
				BeforeMono:   sm.atMono,
				AfterMono:    sm.atMono,
				WallAfter:    opt.Some(realW),
			})
		}
		advanceRealTo(endMono)
		readNow()
		deletable := min(ids.EpochMicrosOf(realW), ids.EpochMicrosOf(realD))

		lc := workload.LifeClock{
			Life:        0,
			WallStart:   baseTime,
			WallEnd:     baseTime.Add(endMono),
			MonoElapsed: endMono,
			Moves:       moves,
		}
		op := history.Op{ID: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}}
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {{LSN: 1, Data: mustEncodeEntry(t, realW, realW)}},
			},
			Ops:          []history.Op{op},
			CommitOps:    oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0}),
			Lives:        []workload.LifeClock{lc},
			Events:       []workload.EventTiming{{Life: 0, Mono: 0}, {Life: 0, Mono: endMono}},
			TTLDeletions: []clockcheck.TTLDeletion{{Shard: shard0, LSN: 1, Deadline: deletable}},
		})
		if err != nil {
			t.Fatalf("case %d: Check error: %v", c, err)
		}
		if len(vs) != 0 {
			t.Fatalf("case %d (pattern %d): false violation against exact tracker (deletable=%d): %v", c, c%4, deletable, vs)
		}
	}
}

func TestClockcheckMutantGuards(t *testing.T) {
	makeLives := func(advance time.Duration) ([]workload.LifeClock, []history.Op) {
		moves := []workload.ClockMove{
			{Kind: workload.ClockSet{Target: baseTime}, BeforeEvents: 0, AfterEvents: opt.Some(0), BeforeMono: 0, AfterMono: 0, WallAfter: opt.Some(baseTime)},
			{Kind: workload.ClockSet{Target: baseTime.Add(48 * time.Hour)}, BeforeEvents: 2, AfterEvents: opt.Some(2), BeforeMono: 10 * time.Second, AfterMono: 10 * time.Second, WallAfter: opt.Some(baseTime.Add(48 * time.Hour))},
		}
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
			{ID: 1, Invoked: 2, Ended: 3, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}},
		}
		return []workload.LifeClock{lc}, ops
	}

	t.Run("epochLiveDuringOp excludes op strictly after epoch purge", func(t *testing.T) {
		k := mustIdemKey(t, "k-purged")
		upper := append(append([]byte(nil), k...), 0xff)
		lives, _ := makeLives(0)
		ops := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{Key: opt.Some("k-purged")}}},
			{ID: 1, Invoked: 2, Ended: 3, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}},
			{ID: 2, Invoked: 4, Ended: 5, Outcome: history.Fail, Reason: "CONSTRAINT_VIOLATION", Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{Key: opt.Some("k-purged")}}},
		}
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shardmap.GlobalID: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, logentry.TablePut{Key: k, Value: mustEncodeIdemVal(baseTime, baseTime.Add(2*time.Hour))})},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour), baseTime.Add(48*time.Hour), logentry.TableDeleteRange{Lower: k, Upper: upper})},
				},
			},
			Ops:       ops,
			CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shardmap.GlobalID, LSN: 1}: 0, {Shard: shardmap.GlobalID, LSN: 2}: 1}),
			Lives:     lives,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireNoViolations(t, vs)
	})

	t.Run("droppedNow and st.dropped exempt deletions at and after shard drop", func(t *testing.T) {
		const streamID = ids.ObjectID(50)
		const consumerID = ids.ObjectID(51)
		evID := [16]byte{0x51}
		at := ids.EpochMicrosOf(baseTime)
		visKey, err := streamkey.StreamByVisibleAtKey(streamID, keyspace.NoTenant(), ids.StampOf(baseTime), at, 1)
		if err != nil {
			t.Fatal(err)
		}
		visVal := streamkey.EncodeStreamByVisibleAtValue(streamkey.StreamByVisibleAtValue{
			StreamEventRef: streamkey.StreamEventRef{Pos: 1, Size: 64}, EmittedAt: at, EventID: evID,
		})
		dlqKey, err := consumerkey.ConsumerDLQKey(consumerID, keyspace.NoTenant(), at, evID)
		if err != nil {
			t.Fatal(err)
		}
		dlqVal := consumerkey.EncodeConsumerDeadLetter(consumerkey.ConsumerDeadLetter{
			Event: consumerkey.ConsumerEvent{StreamEventRef: streamkey.StreamEventRef{Pos: 1, Size: 64}, Seq: 1, Stamp: ids.StampOf(baseTime), EmittedAt: at, VisibleAt: at}, Reason: consumerkey.DeadLetterMaxDeliver,
		})
		st := catalog.NewStream(streamID)
		st.MaxAge = opt.Some(ids.DurationMicros((2 * time.Hour).Microseconds()))
		cs := mustNewConsumer(streamID, consumerID)
		cs.DeadLetterMaxAge = opt.Some(ids.DurationMicros((2 * time.Hour).Microseconds()))
		lives, ops := makeLives(0)
		// Same-entry drop (droppedNow).
		vsNow, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime,
						mustDescPut(t, st), mustDescPut(t, cs),
						logentry.StreamAppend{Stream: streamID, Position: 1, Events: [][]byte{mustStreamEvent(t, evID, 1, at)}},
						logentry.TablePut{Key: visKey, Value: visVal},
						logentry.TablePut{Key: dlqKey, Value: dlqVal},
					)},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour), baseTime.Add(48*time.Hour),
						logentry.TableDelete{Key: visKey},
						logentry.TableDelete{Key: dlqKey},
						logentry.TableDelete{Key: catalog.DescriptorKey(streamID)},
						logentry.TableDelete{Key: catalog.DescriptorKey(consumerID)},
					)},
				},
			},
			Ops:       ops,
			CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1}),
			Lives:     lives,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireNoViolations(t, vsNow)

		// Later-entry delete after shard drop (st.dropped).
		ops3 := append(ops, history.Op{ID: 2, Invoked: 4, Ended: 5, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}})
		vsAfter, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime,
						mustDescPut(t, st), mustDescPut(t, cs),
						logentry.StreamAppend{Stream: streamID, Position: 1, Events: [][]byte{mustStreamEvent(t, evID, 1, at)}},
						logentry.TablePut{Key: visKey, Value: visVal},
						logentry.TablePut{Key: dlqKey, Value: dlqVal},
					)},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour), baseTime.Add(48*time.Hour),
						logentry.TableDelete{Key: catalog.DescriptorKey(streamID)},
						logentry.TableDelete{Key: catalog.DescriptorKey(consumerID)},
					)},
					{LSN: 3, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour+time.Microsecond), baseTime.Add(48*time.Hour),
						logentry.TableDelete{Key: visKey},
						logentry.TableDelete{Key: dlqKey},
					)},
				},
			},
			Ops:       ops3,
			CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1, {Shard: shard0, LSN: 3}: 2}),
			Lives:     lives,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireNoViolations(t, vsAfter)
	})

	t.Run("EndLSN lifeLo prevents Life 1 entry from stretching backward into Life 0", func(t *testing.T) {
		const consumerID = ids.ObjectID(52)
		evID := [16]byte{0x52}
		infKey, err := consumerkey.ConsumerInflightKey(consumerID, keyspace.NoTenant(), evID)
		if err != nil {
			t.Fatal(err)
		}
		mkInf := func(state consumerkey.ConsumerDeliveryState) logentry.TablePut {
			return logentry.TablePut{
				Key: infKey,
				Value: consumerkey.EncodeConsumerInflight(consumerkey.ConsumerInflight{
					Event:         consumerkey.ConsumerEvent{StreamEventRef: streamkey.StreamEventRef{Pos: 1, Size: 64}, Seq: 1, Stamp: ids.StampOf(baseTime), EmittedAt: ids.EpochMicrosOf(baseTime), VisibleAt: ids.EpochMicrosOf(baseTime)},
					State:         state,
					DueAt:         ids.EpochMicrosOf(baseTime.Add(30 * time.Second)),
					DeliveredAt:   ids.EpochMicrosOf(baseTime),
					AckWaitMicros: ids.DurationMicros((30 * time.Second).Microseconds()),
					Token:         1,
					DeliverCount:  1,
				}),
			}
		}
		lives := []workload.LifeClock{
			{
				Life:        0,
				WallStart:   baseTime,
				WallEnd:     baseTime.Add(time.Second),
				MonoElapsed: time.Second,
				EndLSN:      opt.Some(workload.LifeEndLSNs{ByShard: map[ids.ShardID]logentry.LSN{shard0: 1}}),
				Moves: []workload.ClockMove{
					{Kind: workload.ClockAdvance{By: 6 * time.Minute}, BeforeEvents: 2, AfterEvents: opt.Some(2), BeforeMono: 100 * time.Millisecond, AfterMono: 100 * time.Millisecond},
				},
			},
			{
				Life:              1,
				UptimeFilePresent: true,
				WallStart:         baseTime.Add(6 * time.Minute),
				WallEnd:           baseTime.Add(6*time.Minute + time.Second),
				MonoElapsed:       time.Second,
				EndLSN:            opt.Some(workload.LifeEndLSNs{ByShard: map[ids.ShardID]logentry.LSN{shard0: 3}}),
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
		// LSN 2 > Life 0 EndLSN (1), so it belongs to Life 1 (MonoElapsed 1s < 30s).
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, mkInf(consumerkey.StateDelivering))},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(6*time.Minute), baseTime.Add(6*time.Minute), mkInf(consumerkey.StateRetryWaiting))},
					{LSN: 3, Data: mustEncodeEntry(t, baseTime.Add(6*time.Minute+time.Second), baseTime.Add(6*time.Minute+time.Second))},
				},
			},
			Ops:       ops,
			CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 3}: 1}),
			Lives:     lives,
			Events:    ev,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vs, "EV-4", "before ack_wait")
	})

	t.Run("per-tenant stream and DLQ size limits and converged bound", func(t *testing.T) {
		const streamID = ids.ObjectID(53)
		const consumerID = ids.ObjectID(54)
		const oneMiB = uint64(1 << 20)
		tA := keyspace.ForTenant(1, "ta")
		tB := keyspace.ForTenant(1, "tb")
		at := ids.EpochMicrosOf(baseTime)

		st := catalog.NewStream(streamID)
		st.MaxAge = opt.Some(ids.DurationMicros((2 * time.Hour).Microseconds()))
		st.MaxSizePerTenant = opt.Some(oneMiB)
		evA1, evA2, evB1 := [16]byte{0x61}, [16]byte{0x62}, [16]byte{0x63}
		visKey := func(tn keyspace.Tenant, seq uint64) []byte {
			k, err := streamkey.StreamByVisibleAtKey(streamID, tn, ids.StampOf(baseTime), at, ids.StreamSeq(seq))
			if err != nil {
				t.Fatal(err)
			}
			return k
		}
		visVal := func(pos ids.StreamPos, sz uint32, id [16]byte) []byte {
			return streamkey.EncodeStreamByVisibleAtValue(streamkey.StreamByVisibleAtValue{
				StreamEventRef: streamkey.StreamEventRef{Pos: pos, Size: sz}, EmittedAt: at, EventID: id,
			})
		}
		mkStreamEv := func(id [16]byte, seq ids.StreamSeq, sz int, tn string) []byte {
			data, err := logentry.EncodeStreamEvent(logentry.StreamEvent{
				EventID: id, Seq: seq, EmittedAt: at, VisibleAt: at,
				HasTenant: true, TenantTypeID: 1, Tenant: tn,
				Payload: logentry.NewEventBytes(make([]byte, sz)),
			})
			if err != nil {
				t.Fatal(err)
			}
			return data
		}
		vkA1, vkA2, vkB1 := visKey(tA, 1), visKey(tA, 2), visKey(tB, 3)
		lives, ops := makeLives(0)
		// Tenant A (1200 KiB > 1 MiB) is exempt; Tenant B (100 KiB <= 1 MiB) triggers EV-9.
		runStreamTen := func(delKey []byte) []history.Violation {
			vs, err := clockcheck.Check(clockcheck.Input{
				CommitsByShard: map[ids.ShardID][]history.Commit{
					shard0: {
						{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime,
							mustDescPut(t, st),
							logentry.StreamAppend{Stream: streamID, Position: 1, Events: [][]byte{
								mkStreamEv(evA1, 1, 600<<10, "ta"),
								mkStreamEv(evA2, 2, 600<<10, "ta"),
								mkStreamEv(evB1, 3, 100<<10, "tb"),
							}},
							logentry.TablePut{Key: vkA1, Value: visVal(1, 600<<10, evA1)},
							logentry.TablePut{Key: vkA2, Value: visVal(2, 600<<10, evA2)},
							logentry.TablePut{Key: vkB1, Value: visVal(3, 100<<10, evB1)},
						)},
						{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour), baseTime.Add(48*time.Hour), logentry.TableDelete{Key: delKey})},
					},
				},
				Ops:       ops,
				CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1}),
				Lives:     lives,
			})
			if err != nil {
				t.Fatal(err)
			}
			return vs
		}
		requireNoViolations(t, runStreamTen(vkA1))
		requireViolation(t, runStreamTen(vkB1), "EV-9", "stream 53")

		// DLQ per-tenant limit and ConvergedPerTenantBytes checks.
		dlqKeyA1, err := consumerkey.ConsumerDLQKey(consumerID, tA, at, evA1)
		if err != nil {
			t.Fatal(err)
		}
		dlqKeyA2, err := consumerkey.ConsumerDLQKey(consumerID, tA, at, evA2)
		if err != nil {
			t.Fatal(err)
		}
		dlqValOf := func(pos ids.StreamPos, sz uint32) []byte {
			return consumerkey.EncodeConsumerDeadLetter(consumerkey.ConsumerDeadLetter{
				Event: consumerkey.ConsumerEvent{StreamEventRef: streamkey.StreamEventRef{Pos: pos, Size: sz}, Seq: ids.StreamSeq(pos), Stamp: ids.StampOf(baseTime), EmittedAt: at, VisibleAt: at}, Reason: consumerkey.DeadLetterMaxDeliver,
			})
		}
		metaKey := consumerkey.ConsumerShardMetaKey(consumerID)
		runDLQConv := func(overTenant bool, converged uint64) []history.Violation {
			cs := mustNewConsumer(streamID, consumerID)
			cs.MaxInflight = opt.None[uint64]()
			cs.MaxInflightPerTenant = opt.Some[uint64](16)
			cs.DeadLetterMaxAge = opt.Some(ids.DurationMicros((2 * time.Hour).Microseconds()))
			cs.DeadLetterMaxSizePerTenant = opt.Some(oneMiB)
			evs := [][]byte{mkStreamEv(evA1, 1, 100<<10, "ta")}
			muts := []logentry.Mutation{
				mustDescPut(t, cs),
				logentry.TablePut{Key: dlqKeyA1, Value: dlqValOf(1, 100<<10)},
				logentry.TablePut{Key: metaKey, Value: consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{ConvergedPerTenantBytes: converged})},
			}
			if overTenant {
				evs = append(evs, mkStreamEv(evA2, 2, 1100<<10, "ta"))
				muts = append(muts, logentry.TablePut{Key: dlqKeyA2, Value: dlqValOf(2, 1100<<10)})
			}
			muts = append(muts, logentry.StreamAppend{Stream: streamID, Position: 1, Events: evs})
			vs, err := clockcheck.Check(clockcheck.Input{
				CommitsByShard: map[ids.ShardID][]history.Commit{
					shard0: {
						{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, muts...)},
						{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour), baseTime.Add(48*time.Hour), logentry.TableDelete{Key: dlqKeyA1})},
					},
				},
				Ops:       ops,
				CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1}),
				Lives:     lives,
			})
			if err != nil {
				t.Fatal(err)
			}
			return vs
		}
		// Over per-tenant limit with converged=0: exempt.
		requireNoViolations(t, runDLQConv(true, 0))
		// Under per-tenant limit with converged > limit (including MaxUint64): exempt.
		requireNoViolations(t, runDLQConv(false, 2<<20))
		requireNoViolations(t, runDLQConv(false, math.MaxUint64))
		// Under per-tenant limit and converged <= limit: EV-2 violation.
		requireViolation(t, runDLQConv(false, 500<<10), "EV-2", "consumer 54")
	})

	t.Run("unseen ClockAdvance flushes after SaveInterval of real time at old wall", func(t *testing.T) {
		lives := []workload.LifeClock{{
			Life:        0,
			WallStart:   baseTime,
			WallEnd:     baseTime.Add(62 * time.Second),
			MonoElapsed: 62 * time.Second,
			Moves: []workload.ClockMove{
				{Kind: workload.ClockSet{Target: baseTime}, BeforeEvents: 0, AfterEvents: opt.Some(0), BeforeMono: 0, AfterMono: 0, WallAfter: opt.Some(baseTime)},
				{Kind: workload.ClockAdvance{By: 3 * time.Minute}, BeforeEvents: 0, AfterEvents: opt.Some(0), BeforeMono: 0, AfterMono: 0, WallAfter: opt.Some(baseTime.Add(3 * time.Minute))},
				{Kind: workload.ClockSet{Target: baseTime.Add(72 * time.Hour)}, BeforeEvents: 2, AfterEvents: opt.Some(2), BeforeMono: 61 * time.Second, AfterMono: 61 * time.Second, WallAfter: opt.Some(baseTime.Add(72 * time.Hour))},
			},
		}}
		ev := []workload.EventTiming{
			{Life: 0, Mono: 0}, {Life: 0, Mono: 0},
			{Life: 0, Mono: 61 * time.Second}, {Life: 0, Mono: 61 * time.Second},
		}
		ops := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}},
			{ID: 1, Invoked: 2, Ended: 3, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}},
		}
		mk := func(deadline time.Time) []history.Violation {
			vs, err := clockcheck.Check(clockcheck.Input{
				CommitsByShard: map[ids.ShardID][]history.Commit{
					shard0: {
						{LSN: 1, Data: mustEncodeEntry(t, baseTime.Add(3*time.Minute), baseTime.Add(3*time.Minute))},
						{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(72*time.Hour), baseTime.Add(72*time.Hour))},
					},
				},
				Ops:          ops,
				CommitOps:    oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1}),
				Lives:        lives,
				Events:       ev,
				TTLDeletions: []clockcheck.TTLDeletion{{Shard: shard0, LSN: 2, Deadline: ids.EpochMicrosOf(deadline)}},
			})
			if err != nil {
				t.Fatal(err)
			}
			return vs
		}
		// 61s real time elapsed after ClockAdvance(+3m) at W=baseTime+3m, so
		// the 3m advance flushed at W=baseTime+3m; only 60s real unseen remains
		// (+3m + 25*60s = +28m). Keeping the 3m advance unseen gives +103m.
		requireNoViolations(t, mk(baseTime.Add(28*time.Minute)))
		requireViolation(t, mk(baseTime.Add(50*time.Minute)), "JB-5", "table TTL")
	})

	t.Run("slow backward ClockSet RPC gain survives 61s quiet under lower wall", func(t *testing.T) {
		lives := []workload.LifeClock{{
			Life:        0,
			WallStart:   baseTime,
			WallEnd:     baseTime.Add(62 * time.Second),
			MonoElapsed: 62 * time.Second,
			Moves: []workload.ClockMove{
				{Kind: workload.ClockSet{Target: baseTime}, BeforeEvents: 0, AfterEvents: opt.Some(0), BeforeMono: 0, AfterMono: 0, WallAfter: opt.Some(baseTime)},
				{Kind: workload.ClockSet{Target: baseTime.Add(72 * time.Hour)}, BeforeEvents: 2, AfterEvents: opt.Some(2), BeforeMono: 10 * time.Millisecond, AfterMono: 10 * time.Millisecond, WallAfter: opt.Some(baseTime.Add(72 * time.Hour))},
				{Kind: workload.ClockSet{Target: baseTime}, BeforeEvents: 2, AfterEvents: opt.Some(2), BeforeMono: 10 * time.Millisecond, AfterMono: 110 * time.Millisecond, WallAfter: opt.Some(baseTime)},
				{Kind: workload.ClockSet{Target: baseTime.Add(72 * time.Hour)}, BeforeEvents: 2, AfterEvents: opt.Some(2), BeforeMono: 61*time.Second + 110*time.Millisecond, AfterMono: 61*time.Second + 110*time.Millisecond, WallAfter: opt.Some(baseTime.Add(72 * time.Hour))},
			},
		}}
		ev := []workload.EventTiming{
			{Life: 0, Mono: 0}, {Life: 0, Mono: 5 * time.Millisecond},
			{Life: 0, Mono: 61*time.Second + 110*time.Millisecond}, {Life: 0, Mono: 61*time.Second + 110*time.Millisecond},
		}
		ops := []history.Op{
			{ID: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}},
			{ID: 1, Invoked: 2, Ended: 3, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}},
		}
		// 10ms before + 100ms RPC at +72h earns 2.75s, plus 60s unseen at final +72h earns 25m -> 25m2.75s.
		// Using next.wallHi instead of moveWMax on the 100ms RPC drops the 2.5s gain (leaving 25m0.25s).
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime)},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(72*time.Hour), baseTime.Add(72*time.Hour))},
				},
			},
			Ops:          ops,
			CommitOps:    oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1}),
			Lives:        lives,
			Events:       ev,
			TTLDeletions: []clockcheck.TTLDeletion{{Shard: shard0, LSN: 2, Deadline: ids.EpochMicrosOf(baseTime.Add(25*time.Minute + 2*time.Second))}},
		})
		if err != nil {
			t.Fatal(err)
		}
		requireNoViolations(t, vs)
	})

	t.Run("DLQ held bytes saturate at MaxUint64 without wrapping", func(t *testing.T) {
		const streamID = ids.ObjectID(60)
		const consumerID = ids.ObjectID(61)
		const oneMiB = uint64(1 << 20)
		at := ids.EpochMicrosOf(baseTime)
		evID := [16]byte{0x71}
		dlqKey, err := consumerkey.ConsumerDLQKey(consumerID, keyspace.NoTenant(), at, evID)
		if err != nil {
			t.Fatal(err)
		}
		dlqVal := consumerkey.EncodeConsumerDeadLetter(consumerkey.ConsumerDeadLetter{
			Event:  consumerkey.ConsumerEvent{StreamEventRef: streamkey.StreamEventRef{Pos: 1, Size: 100 << 10}, Seq: 1, Stamp: ids.StampOf(baseTime), EmittedAt: at, VisibleAt: at},
			Reason: consumerkey.DeadLetterMaxDeliver,
		})
		cs := mustNewConsumer(streamID, consumerID)
		cs.DeadLetterMaxAge = opt.Some(ids.DurationMicros((2 * time.Hour).Microseconds()))
		cs.DeadLetterMaxSize = opt.Some(oneMiB)
		lives, ops := makeLives(0)
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime,
						mustDescPut(t, cs),
						logentry.StreamAppend{Stream: streamID, Position: 1, Events: [][]byte{mustStreamEventSized(t, evID, 1, at, 100<<10)}},
						logentry.TablePut{Key: dlqKey, Value: dlqVal},
						logentry.TablePut{
							Key: consumerkey.ConsumerShardMetaKey(consumerID),
							Value: consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{
								ShardInStreamRedrivenBytes: math.MaxUint64 - 10,
								ShardOutOfStreamBytes:      100,
							}),
						},
					)},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour), baseTime.Add(48*time.Hour),
						logentry.TableDelete{Key: dlqKey},
					)},
				},
			},
			Ops:       ops,
			CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1}),
			Lives:     lives,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireNoViolations(t, vs)
	})

	t.Run("range delete clears dlqShardMeta before early DLQ eviction", func(t *testing.T) {
		const streamID = ids.ObjectID(62)
		const consumerID = ids.ObjectID(63)
		const oneMiB = uint64(1 << 20)
		at := ids.EpochMicrosOf(baseTime)
		evID := [16]byte{0x72}
		dlqKey, err := consumerkey.ConsumerDLQKey(consumerID, keyspace.NoTenant(), at, evID)
		if err != nil {
			t.Fatal(err)
		}
		dlqVal := consumerkey.EncodeConsumerDeadLetter(consumerkey.ConsumerDeadLetter{
			Event:  consumerkey.ConsumerEvent{StreamEventRef: streamkey.StreamEventRef{Pos: 1, Size: 100 << 10}, Seq: 1, Stamp: ids.StampOf(baseTime), EmittedAt: at, VisibleAt: at},
			Reason: consumerkey.DeadLetterMaxDeliver,
		})
		cs := mustNewConsumer(streamID, consumerID)
		cs.DeadLetterMaxAge = opt.Some(ids.DurationMicros((2 * time.Hour).Microseconds()))
		cs.DeadLetterMaxSize = opt.Some(oneMiB)
		metaKey := consumerkey.ConsumerShardMetaKey(consumerID)
		metaUpper := append(append([]byte(nil), metaKey...), 0xff)
		lives, ops := makeLives(0)
		ops3 := append(ops, history.Op{ID: 2, Invoked: 4, Ended: 5, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}})
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime,
						mustDescPut(t, cs),
						logentry.StreamAppend{Stream: streamID, Position: 1, Events: [][]byte{mustStreamEventSized(t, evID, 1, at, 100<<10)}},
						logentry.TablePut{Key: dlqKey, Value: dlqVal},
						logentry.TablePut{
							Key:   metaKey,
							Value: consumerkey.EncodeConsumerShardMeta(consumerkey.ConsumerShardMeta{ShardOutOfStreamBytes: 2 << 20}),
						},
					)},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour), baseTime.Add(48*time.Hour),
						logentry.TableDeleteRange{Lower: metaKey, Upper: metaUpper},
					)},
					{LSN: 3, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour+time.Microsecond), baseTime.Add(48*time.Hour),
						logentry.TableDelete{Key: dlqKey},
					)},
				},
			},
			Ops:       ops3,
			CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1, {Shard: shard0, LSN: 3}: 2}),
			Lives:     lives,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vs, "EV-2", "consumer 63")
	})

	t.Run("range delete clears dlqTenantStats before early DLQ eviction", func(t *testing.T) {
		const streamID = ids.ObjectID(64)
		const consumerID = ids.ObjectID(65)
		const oneMiB = uint64(1 << 20)
		tA := keyspace.ForTenant(1, "ta")
		at := ids.EpochMicrosOf(baseTime)
		evID := [16]byte{0x73}
		dlqKey, err := consumerkey.ConsumerDLQKey(consumerID, tA, at, evID)
		if err != nil {
			t.Fatal(err)
		}
		dlqVal := consumerkey.EncodeConsumerDeadLetter(consumerkey.ConsumerDeadLetter{
			Event:  consumerkey.ConsumerEvent{StreamEventRef: streamkey.StreamEventRef{Pos: 1, Size: 100 << 10}, Seq: 1, Stamp: ids.StampOf(baseTime), EmittedAt: at, VisibleAt: at},
			Reason: consumerkey.DeadLetterMaxDeliver,
		})
		evBytes, err := logentry.EncodeStreamEvent(logentry.StreamEvent{
			EventID: evID, Seq: 1, EmittedAt: at, VisibleAt: at,
			HasTenant: true, TenantTypeID: 1, Tenant: "ta",
			Payload: logentry.NewEventBytes(make([]byte, 100<<10)),
		})
		if err != nil {
			t.Fatal(err)
		}
		cs := mustNewConsumer(streamID, consumerID)
		cs.MaxInflight = opt.None[uint64]()
		cs.MaxInflightPerTenant = opt.Some[uint64](16)
		cs.DeadLetterMaxAge = opt.Some(ids.DurationMicros((2 * time.Hour).Microseconds()))
		cs.DeadLetterMaxSizePerTenant = opt.Some(oneMiB)
		tsKey, err := consumerkey.ConsumerTenantStatsKey(consumerID, tA)
		if err != nil {
			t.Fatal(err)
		}
		tsUpper := append(append([]byte(nil), tsKey...), 0xff)
		lives, ops := makeLives(0)
		ops3 := append(ops, history.Op{ID: 2, Invoked: 4, Ended: 5, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{}}})
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime,
						mustDescPut(t, cs),
						logentry.StreamAppend{Stream: streamID, Position: 1, Events: [][]byte{evBytes}},
						logentry.TablePut{Key: dlqKey, Value: dlqVal},
						logentry.TablePut{
							Key:   tsKey,
							Value: consumerkey.EncodeConsumerTenantStats(consumerkey.ConsumerTenantStats{OutOfStreamBytes: 2 << 20}),
						},
					)},
					{LSN: 2, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour), baseTime.Add(48*time.Hour),
						logentry.TableDeleteRange{Lower: tsKey, Upper: tsUpper},
					)},
					{LSN: 3, Data: mustEncodeEntry(t, baseTime.Add(48*time.Hour+time.Microsecond), baseTime.Add(48*time.Hour),
						logentry.TableDelete{Key: dlqKey},
					)},
				},
			},
			Ops:       ops3,
			CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shard0, LSN: 1}: 0, {Shard: shard0, LSN: 2}: 1, {Shard: shard0, LSN: 3}: 2}),
			Lives:     lives,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vs, "EV-2", "consumer 65")
	})
}

func TestAssignWindowsUnionsCandidateSends(t *testing.T) {
	back := baseTime.Add(-time.Hour)
	lc := workload.LifeClock{
		Life:        0,
		WallStart:   baseTime,
		WallEnd:     baseTime.Add(10 * time.Second),
		MonoElapsed: 10 * time.Second,
		Moves: []workload.ClockMove{
			{
				Kind:         workload.ClockSet{Target: back},
				BeforeEvents: 2,
				AfterEvents:  opt.Some(2),
				BeforeMono:   2 * time.Second,
				AfterMono:    2 * time.Second,
				WallAfter:    opt.Some(back),
			},
		},
	}
	ev := []workload.EventTiming{
		{Life: 0, Mono: 0, Wall: baseTime},
		{Life: 0, Mono: time.Second, Wall: baseTime.Add(time.Second)},
		{Life: 0, Mono: 3 * time.Second, Wall: back},
		{Life: 0, Mono: 4 * time.Second, Wall: back},
		{Life: 0, Mono: 5 * time.Second, Wall: back},
		{Life: 0, Mono: 6 * time.Second, Wall: back},
	}
	ops := []history.Op{
		// Send 0 failed with TX_CONFLICT before the -1h step (never a candidate).
		{ID: 0, Invoked: 0, Ended: 1, Outcome: history.Fail, Reason: "TX_CONFLICT", Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{Key: opt.Some("k")}}},
		// Sends 1 and 2 are Unknown after the -1h step.
		{ID: 1, Invoked: 2, Ended: 3, Outcome: history.Unknown, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{Key: opt.Some("k")}}},
		{ID: 2, Invoked: 4, Ended: 5, Outcome: history.Unknown, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{Key: opt.Some("k")}}},
	}
	ref := checkcore.CommitRef{Shard: shard0, LSN: 1}

	vs, err := clockcheck.Check(clockcheck.Input{
		CommitsByShard: map[ids.ShardID][]history.Commit{
			shard0: {{LSN: 1, Data: mustEncodeEntry(t, back, back)}},
		},
		Ops:       ops,
		CommitOps: candidates(map[checkcore.CommitRef][]int{ref: {1, 2}}),
		Lives:     []workload.LifeClock{lc},
		Events:    ev,
	})
	if err != nil {
		t.Fatal(err)
	}
	requireNoViolations(t, vs)

	// Union across two OK sends spanning a -1h wall step accepts dates on both
	// sides of the step and rejects a date outside the union.
	opsOK := []history.Op{
		{ID: 0, Invoked: 0, Ended: 1, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{Key: opt.Some("k")}}},
		{ID: 1, Invoked: 2, Ended: 3, Outcome: history.OK, Request: &history.Request{Life: 0, Body: history.ExecuteTxRequest{Key: opt.Some("k")}}},
	}
	for _, date := range []time.Time{baseTime, back} {
		vsUnion, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shard0: {{LSN: 1, Data: mustEncodeEntry(t, date, date)}},
			},
			Ops:       opsOK,
			CommitOps: candidates(map[checkcore.CommitRef][]int{ref: {0, 1}}),
			Lives:     []workload.LifeClock{lc},
			Events:    ev,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireNoViolations(t, vsUnion)
	}
	vsOut, err := clockcheck.Check(clockcheck.Input{
		CommitsByShard: map[ids.ShardID][]history.Commit{
			shard0: {{LSN: 1, Data: mustEncodeEntry(t, baseTime.Add(2*time.Hour), baseTime.Add(2*time.Hour))}},
		},
		Ops:       opsOK,
		CommitOps: candidates(map[checkcore.CommitRef][]int{ref: {0, 1}}),
		Lives:     []workload.LifeClock{lc},
		Events:    ev,
	})
	if err != nil {
		t.Fatal(err)
	}
	requireViolation(t, vsOut, "TX-7", "outside every reachable harness clock interval")
}

func testStampIdentity(t *testing.T, seed byte) stamp.Identity {
	t.Helper()
	var dbRaw [ids.DatabaseIDSize]byte
	var histRaw [ids.HistoryIDSize]byte
	var keyRaw [stamp.SigningKeySize]byte
	for i := range dbRaw {
		dbRaw[i] = seed + byte(i+1)
	}
	for i := range histRaw {
		histRaw[i] = seed ^ byte(0xa5+i)
		if histRaw[i] == 0 {
			histRaw[i] = 1
		}
	}
	for i := range keyRaw {
		keyRaw[i] = seed + byte(i*17+31)
		if keyRaw[i] == 0 {
			keyRaw[i] = 0x5a
		}
	}
	dbID, err := ids.DatabaseIDFromBytes(dbRaw[:])
	if err != nil {
		t.Fatal(err)
	}
	histID, err := ids.HistoryIDFromBytes(histRaw[:])
	if err != nil {
		t.Fatal(err)
	}
	dh, err := ids.NewDatabaseHistory(dbID, 1, histID)
	if err != nil {
		t.Fatal(err)
	}
	sk, err := stamp.DecodeSigningKey(keyRaw[:])
	if err != nil {
		t.Fatal(err)
	}
	ident, err := stamp.NewIdentity(dh, sk)
	if err != nil {
		t.Fatal(err)
	}
	return ident
}

func mustMetaIdentityCommit(t *testing.T, ident stamp.Identity, lsn logentry.LSN, at time.Time) history.Commit {
	t.Helper()
	dhBytes := ident.History().Bytes()
	skBytes := ident.SigningKey().Bytes()
	return history.Commit{
		LSN: lsn,
		Data: mustEncodeEntry(t, at, at,
			logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: dhBytes[:]},
			logentry.TablePut{Key: keyspace.StampSigningKeyKey(), Value: skBytes[:]},
		),
	}
}

func mustSignStamp(t *testing.T, ident stamp.Identity, at time.Time) string {
	t.Helper()
	tok, err := ident.Sign(ids.StampOf(at))
	if err != nil {
		t.Fatalf("ident.Sign: %v", err)
	}
	return tok
}

func TestSignedStampAndAfterStampChecks(t *testing.T) {
	ident := testStampIdentity(t, 1)
	otherIdent := testStampIdentity(t, 9)
	t1 := baseTime
	t2 := baseTime.Add(10 * time.Microsecond)
	t3 := baseTime.Add(20 * time.Microsecond)
	t4 := baseTime.Add(30 * time.Microsecond)
	s1 := mustSignStamp(t, ident, t1)
	s2 := mustSignStamp(t, ident, t2)
	s3 := mustSignStamp(t, ident, t3)
	s4 := mustSignStamp(t, ident, t4)
	metaCommits := []history.Commit{mustMetaIdentityCommit(t, ident, 1, t1)}

	shardA := shardmap.Default().Ranges[0].ShardID
	shardB := shardmap.Default().Ranges[1].ShardID

	t.Run("valid cross-shard after_stamp chain passes", func(t *testing.T) {
		ops := []history.Op{
			{ID: 0, Outcome: history.OK, Request: &history.Request{Tenant: opt.Some("ta"), Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "INSERT INTO t VALUES (1)"}}}}, Response: &history.Response{Stamp: opt.Some(s1)}},
			{ID: 1, Outcome: history.OK, Request: &history.Request{Tenant: opt.Some("tb"), Body: history.ExecuteTxRequest{AfterStamp: opt.Some(s1), Steps: []history.Step{{SQL: "INSERT INTO t VALUES (2)"}}}}, Response: &history.Response{Stamp: opt.Some(s2)}},
			{ID: 2, Outcome: history.OK, Request: &history.Request{Tenant: opt.Some("ta"), Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}}}, Response: &history.Response{Stamp: opt.Some(s3)}},
			{ID: 3, Outcome: history.OK, Finish: history.FinishCommit, Request: &history.Request{Tenant: opt.Some("tb"), Body: history.TransactionRequest{AfterStamp: opt.Some(s3), Steps: []history.Step{{SQL: "INSERT INTO t VALUES (3)"}}}}, Response: &history.Response{Stamp: opt.Some(s4)}},
		}
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shardmap.MetaID: metaCommits,
				shardA:          {{LSN: 1, Data: mustEncodeEntry(t, t1, t1)}},
				shardB: {
					{LSN: 1, Data: mustEncodeEntry(t, t2, t2)},
					{LSN: 2, Data: mustEncodeEntry(t, t4, t4)},
				},
			},
			Ops: ops,
			CommitOps: oneSend(map[checkcore.CommitRef]int{
				{Shard: shardA, LSN: 1}: 0,
				{Shard: shardB, LSN: 1}: 1,
				{Shard: shardB, LSN: 2}: 3,
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		requireNoViolations(t, vs)
	})

	t.Run("after_stamp equal to and greater than commit stamp rejected", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			commit time.Time
			after  string
		}{
			{"equal", t2, s2},
			{"less", t1, s2},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ops := []history.Op{{
					ID:       0,
					Outcome:  history.OK,
					Request:  &history.Request{Tenant: opt.Some("tb"), Body: history.ExecuteTxRequest{AfterStamp: opt.Some(tc.after), Steps: []history.Step{{SQL: "INSERT INTO t VALUES (1)"}}}},
					Response: &history.Response{Stamp: opt.Some(mustSignStamp(t, ident, tc.commit))},
				}}
				vs, err := clockcheck.Check(clockcheck.Input{
					CommitsByShard: map[ids.ShardID][]history.Commit{
						shardmap.MetaID: metaCommits,
						shardB:          {{LSN: 1, Data: mustEncodeEntry(t, tc.commit, tc.commit)}},
					},
					Ops:       ops,
					CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shardB, LSN: 1}: 0}),
				})
				if err != nil {
					t.Fatal(err)
				}
				requireViolation(t, vs, "TX-7", "which is not after after_stamp")
			})
		}
	})

	t.Run("multi-candidate opCands uses minimum after_stamp and skips mixed", func(t *testing.T) {
		ops := []history.Op{
			{ID: 0, Outcome: history.Unknown, Request: &history.Request{Tenant: opt.Some("tb"), Body: history.ExecuteTxRequest{AfterStamp: opt.Some(s3), Steps: []history.Step{{SQL: "INSERT INTO t VALUES (1)"}}}}},
			{ID: 1, Outcome: history.OK, Request: &history.Request{Tenant: opt.Some("tb"), Body: history.ExecuteTxRequest{AfterStamp: opt.Some(s1), Steps: []history.Step{{SQL: "INSERT INTO t VALUES (1)"}}}}, Response: &history.Response{Stamp: opt.Some(s2)}},
		}
		// commit at t2 is > min(s3, s1) == s1, so valid.
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shardmap.MetaID: metaCommits,
				shardB:          {{LSN: 1, Data: mustEncodeEntry(t, t2, t2)}},
			},
			Ops:       ops,
			CommitOps: candidates(map[checkcore.CommitRef][]int{{Shard: shardB, LSN: 1}: {0, 1}}),
		})
		if err != nil {
			t.Fatal(err)
		}
		requireNoViolations(t, vs)

		// commit at t1 is == min(s3, s1) == s1, so violated.
		ops[1].Response = &history.Response{Stamp: opt.Some(s1)}
		vsBad, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shardmap.MetaID: metaCommits,
				shardB:          {{LSN: 1, Data: mustEncodeEntry(t, t1, t1)}},
			},
			Ops:       ops,
			CommitOps: candidates(map[checkcore.CommitRef][]int{{Shard: shardB, LSN: 1}: {0, 1}}),
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vsBad, "TX-7", "which is not after after_stamp")

		// Candidate 0 missing AfterStamp skips the entry check cleanly.
		ops[0].Request.Body = history.ExecuteTxRequest{Steps: []history.Step{{SQL: "INSERT INTO t VALUES (1)"}}}
		vsSkip, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shardmap.MetaID: metaCommits,
				shardB:          {{LSN: 1, Data: mustEncodeEntry(t, t1, t1)}},
			},
			Ops:       ops,
			CommitOps: candidates(map[checkcore.CommitRef][]int{{Shard: shardB, LSN: 1}: {0, 1}}),
		})
		if err != nil {
			t.Fatal(err)
		}
		requireNoViolations(t, vsSkip)
	})

	t.Run("missing forged wrong-history and mismatched response stamps rejected", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			resp   *history.Response
			commit *history.Commit
			substr string
		}{
			{"missing", &history.Response{}, nil, "without a response stamp"},
			{"empty", &history.Response{Stamp: opt.Some("")}, nil, "without a response stamp"},
			{"corrupt", &history.Response{Stamp: opt.Some("s1.bad")}, nil, "invalid response stamp"},
			{"wrong_key", &history.Response{Stamp: opt.Some(mustSignStamp(t, otherIdent, t1))}, nil, "invalid response stamp"},
			{"mismatch_entry", &history.Response{Stamp: opt.Some(s2)}, &history.Commit{LSN: 1, Data: mustEncodeEntry(t, t1, t1)}, "does not match response stamp"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				commits := map[ids.ShardID][]history.Commit{shardmap.MetaID: metaCommits}
				var cfunc func(ids.ShardID, logentry.LSN) ([]int, bool)
				if tc.commit != nil {
					commits[shardA] = []history.Commit{*tc.commit}
					cfunc = oneSend(map[checkcore.CommitRef]int{{Shard: shardA, LSN: 1}: 0})
				}
				vs, err := clockcheck.Check(clockcheck.Input{
					CommitsByShard: commits,
					Ops: []history.Op{{
						ID:       0,
						Outcome:  history.OK,
						Request:  &history.Request{Tenant: opt.Some("ta"), Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "INSERT INTO t VALUES (1)"}}}},
						Response: tc.resp,
					}},
					CommitOps: cfunc,
				})
				if err != nil {
					t.Fatal(err)
				}
				requireViolation(t, vs, "TX-7", tc.substr)
			})
		}
	})

	t.Run("replayed response allowed to differ from commit entry stamp", func(t *testing.T) {
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shardmap.MetaID: metaCommits,
				shardA:          {{LSN: 1, Data: mustEncodeEntry(t, t1, t1)}},
			},
			Ops: []history.Op{{
				ID:       0,
				Outcome:  history.OK,
				Request:  &history.Request{Tenant: opt.Some("ta"), Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "INSERT INTO t VALUES (1)"}}}},
				Response: &history.Response{Replayed: true, Stamp: opt.Some(s2)},
			}},
			CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shardA, LSN: 1}: 0}),
		})
		if err != nil {
			t.Fatal(err)
		}
		requireNoViolations(t, vs)
	})

	t.Run("catalog DDL excluded, ALTER CLUSTER and tenanted CREATE checked, nil response skipped", func(t *testing.T) {
		ops := []history.Op{
			{ID: 0, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "CREATE TABLE t (k INT64, PRIMARY KEY (k))"}}}}, Response: &history.Response{}},
			{ID: 1, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "DROP TABLE t"}}}}, Response: &history.Response{}},
			{ID: 2, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "GRANT SELECT ON t TO r"}}}}, Response: &history.Response{}},
			{ID: 3, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "REVOKE SELECT ON t FROM r"}}}}, Response: &history.Response{}},
			{ID: 4, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "alter table t add column x INT64"}}}}, Response: &history.Response{}},
			{ID: 5, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{}}, Response: nil},
		}
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{shardmap.MetaID: metaCommits},
			Ops:            ops,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireNoViolations(t, vs)

		// ALTER CLUSTER and tenanted CREATE are NOT catalog RPC exclusions.
		for _, tc := range []struct {
			name string
			req  history.Request
		}{
			{"alter_cluster", history.Request{Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "ALTER CLUSTER SET x = 1"}}}}},
			{"tenanted_create", history.Request{Tenant: opt.Some("ta"), Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "CREATE TABLE t (k INT64)"}}}}},
		} {
			vs, err := clockcheck.Check(clockcheck.Input{
				CommitsByShard: map[ids.ShardID][]history.Commit{shardmap.MetaID: metaCommits},
				Ops:            []history.Op{{ID: 0, Outcome: history.OK, Request: &tc.req, Response: &history.Response{}}},
			})
			if err != nil {
				t.Fatal(err)
			}
			requireViolation(t, vs, "TX-7", "without a response stamp")
		}
	})

	t.Run("missing Meta commits or missing 0x2d key skips signed stamp checks", func(t *testing.T) {
		op := history.Op{ID: 0, Outcome: history.OK, Request: &history.Request{Body: history.QueryRequest{Step: history.Step{SQL: "SELECT 1"}}}, Response: &history.Response{}}
		vsNoMeta, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{shardmap.GlobalID: {{LSN: 1, Data: mustEncodeEntry(t, t1, t1)}}},
			Ops:            []history.Op{op},
		})
		if err != nil {
			t.Fatal(err)
		}
		requireNoViolations(t, vsNoMeta)

		dhBytes := ident.History().Bytes()
		skBytes := ident.SigningKey().Bytes()
		sigKey := keyspace.StampSigningKeyKey()
		sigUpper := append(append([]byte(nil), sigKey...), 0xff)

		for name, meta := range map[string][]history.Commit{
			"only_0x24": {{LSN: 1, Data: mustEncodeEntry(t, t1, t1, logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: dhBytes[:]})}},
			"deleted_0x2d": {
				mustMetaIdentityCommit(t, ident, 1, t1),
				{LSN: 2, Data: mustEncodeEntry(t, t2, t2, logentry.TableDelete{Key: sigKey})},
			},
			"range_deleted_0x2d": {
				mustMetaIdentityCommit(t, ident, 1, t1),
				{LSN: 2, Data: mustEncodeEntry(t, t2, t2, logentry.TableDeleteRange{Lower: sigKey, Upper: sigUpper})},
			},
		} {
			t.Run(name, func(t *testing.T) {
				vs, err := clockcheck.Check(clockcheck.Input{
					CommitsByShard: map[ids.ShardID][]history.Commit{shardmap.MetaID: meta},
					Ops:            []history.Op{op},
				})
				if err != nil {
					t.Fatal(err)
				}
				requireNoViolations(t, vs)
			})
		}

		// 0x2d without 0x24 is a malformed Meta identity.
		vsBadMeta, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shardmap.MetaID: {{LSN: 1, Data: mustEncodeEntry(t, t1, t1, logentry.TablePut{Key: sigKey, Value: skBytes[:]})}},
			},
			Ops: []history.Op{op},
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vsBadMeta, "TX-7", "meta stamp identity is invalid")
	})

	t.Run("crash-truncated history without EndRequestEvent still checks after_stamp", func(t *testing.T) {
		hist := []history.Event{
			{Index: 0, Op: 0, Worker: 0, Kind: history.InvokeRequestEvent{
				Request: history.Request{Tenant: opt.Some("tb"), Body: history.ExecuteTxRequest{AfterStamp: opt.Some(s2), Steps: []history.Step{{SQL: "INSERT INTO t VALUES (1)"}}}},
			}},
		}
		ops, err := history.Ops(hist)
		if err != nil {
			t.Fatalf("history.Ops: %v", err)
		}
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shardmap.MetaID: metaCommits,
				shardB:          {{LSN: 1, Data: mustEncodeEntry(t, t2, t2)}},
			},
			Ops:       ops,
			History:   hist,
			CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shardB, LSN: 1}: 0}),
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vs, "TX-7", "which is not after after_stamp")
	})

	t.Run("invalid after_stamp ignored on Fail and reported on OK or committed Unknown", func(t *testing.T) {
		failOp := history.Op{ID: 0, Outcome: history.Fail, Request: &history.Request{Body: history.ExecuteTxRequest{AfterStamp: opt.Some("s1.bad"), Steps: []history.Step{{SQL: "INSERT INTO t VALUES (1)"}}}}}
		vsFail, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{shardmap.MetaID: metaCommits},
			Ops:            []history.Op{failOp},
		})
		if err != nil {
			t.Fatal(err)
		}
		requireNoViolations(t, vsFail)

		okOp := history.Op{ID: 0, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{AfterStamp: opt.Some("s1.bad"), Steps: []history.Step{{SQL: "INSERT INTO t VALUES (1)"}}}}, Response: &history.Response{Stamp: opt.Some(s1)}}
		vsOK, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{shardmap.MetaID: metaCommits},
			Ops:            []history.Op{okOp},
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vsOK, "TX-7", "invalid after_stamp")

		unkOp := history.Op{ID: 0, Outcome: history.Unknown, Request: &history.Request{Body: history.ExecuteTxRequest{AfterStamp: opt.Some("s1.bad"), Steps: []history.Step{{SQL: "INSERT INTO t VALUES (1)"}}}}}
		vsUnk, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shardmap.MetaID: metaCommits,
				shardB:          {{LSN: 1, Data: mustEncodeEntry(t, t2, t2)}},
			},
			Ops:       []history.Op{unkOp},
			CommitOps: oneSend(map[checkcore.CommitRef]int{{Shard: shardB, LSN: 1}: 0}),
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vsUnk, "TX-7", "invalid after_stamp")
	})
}

// stampCase is a run of one Data Shard under the identity of Meta.
type stampCase struct {
	ops     []history.Op
	commits []history.Commit
	cands   map[checkcore.CommitRef][]int
	meta    []history.Commit
}

func checkStampCase(t *testing.T, ident stamp.Identity, shard ids.ShardID, c stampCase) []history.Violation {
	t.Helper()
	meta := append([]history.Commit{mustMetaIdentityCommit(t, ident, 1, baseTime)}, c.meta...)
	vs, err := clockcheck.Check(clockcheck.Input{
		CommitsByShard: map[ids.ShardID][]history.Commit{shardmap.MetaID: meta, shard: c.commits},
		Ops:            c.ops,
		CommitOps:      candidates(c.cands),
	})
	if err != nil {
		t.Fatal(err)
	}
	return vs
}

func TestSignedStampGuards(t *testing.T) {
	ident := testStampIdentity(t, 1)
	t1, t2, t3 := baseTime, baseTime.Add(10*time.Microsecond), baseTime.Add(20*time.Microsecond)
	s1 := mustSignStamp(t, ident, t1)
	s2 := mustSignStamp(t, ident, t2)
	s3 := mustSignStamp(t, ident, t3)
	shard := shardmap.Default().Ranges[0].ShardID
	first := checkcore.CommitRef{Shard: shard, LSN: 1}
	second := checkcore.CommitRef{Shard: shard, LSN: 2}
	commit := func(lsn logentry.LSN, at time.Time) history.Commit {
		return history.Commit{LSN: lsn, Data: mustEncodeEntry(t, at, at)}
	}
	// exec returns an ExecuteTx with the id, the outcome, the after_stamp when
	// after is not empty, and the response stamp when resp is not empty.
	exec := func(id int, outcome history.Outcome, after, resp string) history.Op {
		body := history.ExecuteTxRequest{Steps: []history.Step{{SQL: "INSERT INTO t VALUES (1)"}}}
		if after != "" {
			body.AfterStamp = opt.Some(after)
		}
		op := history.Op{ID: id, Outcome: outcome, Request: &history.Request{Tenant: opt.Some("ta"), Body: body}}
		if resp != "" {
			op.Response = &history.Response{Stamp: opt.Some(resp)}
		}
		return op
	}
	replayed := exec(0, history.OK, "s1.bad", s2)
	replayed.Response.Replayed = true
	rollback := func(after opt.Val[string]) history.Op {
		return history.Op{Outcome: history.OK, Finish: history.FinishRollback, Request: &history.Request{Tenant: opt.Some("ta"), Body: history.TransactionRequest{AfterStamp: after}}, Response: &history.Response{}}
	}

	for name, c := range map[string]stampCase{
		"rollback without a response stamp":           {ops: []history.Op{rollback(opt.None[string]())}},
		"rollback with an invalid after_stamp":        {ops: []history.Op{rollback(opt.Some("s1.bad"))}},
		"replayed answer with an invalid after_stamp": {ops: []history.Op{replayed}},
		"one operation of two entries": {
			ops:     []history.Op{exec(0, history.OK, "", s2)},
			commits: []history.Commit{commit(1, t1), commit(2, t2)},
			cands:   map[checkcore.CommitRef][]int{first: {0}, second: {0}},
		},
		"two operations of one entry": {
			ops:     []history.Op{exec(0, history.OK, "", s2), exec(1, history.Unknown, "", "")},
			commits: []history.Commit{commit(1, t1)},
			cands:   map[checkcore.CommitRef][]int{first: {0, 1}},
		},
		"valid candidate beside an unknown one with an invalid after_stamp": {
			ops:     []history.Op{exec(0, history.Unknown, "s1.bad", ""), exec(1, history.OK, s1, s2)},
			commits: []history.Commit{commit(1, t2)},
			cands:   map[checkcore.CommitRef][]int{first: {0, 1}},
		},
		"candidate without after_stamp beside an unknown invalid one": {
			ops:     []history.Op{exec(0, history.Unknown, "s1.bad", ""), exec(1, history.OK, "", s2)},
			commits: []history.Commit{commit(1, t2)},
			cands:   map[checkcore.CommitRef][]int{first: {0, 1}},
		},
		"later candidate after its after_stamp explains the entry": {
			ops:     []history.Op{exec(0, history.Unknown, s3, ""), exec(1, history.OK, s1, s2)},
			commits: []history.Commit{commit(1, t2)},
			cands:   map[checkcore.CommitRef][]int{first: {0, 1}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			requireNoViolations(t, checkStampCase(t, ident, shard, c))
		})
	}

	for name, tc := range map[string]struct {
		c      stampCase
		substr string
	}{
		"every candidate invalid": {
			c: stampCase{
				ops:     []history.Op{exec(0, history.Unknown, "s1.bad", ""), exec(1, history.Unknown, "s1.worse", "")},
				commits: []history.Commit{commit(1, t2)},
				cands:   map[checkcore.CommitRef][]int{first: {0, 1}},
			},
			substr: "invalid after_stamp",
		},
		"invalid candidate beside one that is too early": {
			c: stampCase{
				ops:     []history.Op{exec(0, history.Unknown, "s1.bad", ""), exec(1, history.Unknown, s3, "")},
				commits: []history.Commit{commit(1, t2)},
				cands:   map[checkcore.CommitRef][]int{first: {0, 1}},
			},
			substr: "which is not after after_stamp",
		},
		"range delete of the database ID": {
			c: stampCase{meta: []history.Commit{{LSN: 2, Data: mustEncodeEntry(t, t2, t2, logentry.TableDeleteRange{
				Lower: keyspace.DatabaseIdKey(),
				Upper: append(slices.Clone(keyspace.DatabaseIdKey()), 0),
			})}}},
			substr: "meta stamp identity is invalid",
		},
	} {
		t.Run(name, func(t *testing.T) {
			requireViolation(t, checkStampCase(t, ident, shard, tc.c), "TX-7", tc.substr)
		})
	}
}

func TestEventMaxAgeDeletionAndScene(t *testing.T) {
	if !slices.Contains(clockcheck.SceneNames(), clockcheck.SceneEventMaxAgeChecked) {
		t.Fatalf("SceneEventMaxAgeChecked missing from SceneNames: %v", clockcheck.SceneNames())
	}
	if !slices.Contains(clockcheck.CompletionSceneNames(), clockcheck.SceneEventMaxAgeChecked) {
		t.Fatalf("SceneEventMaxAgeChecked missing from CompletionSceneNames: %v", clockcheck.CompletionSceneNames())
	}
	const evID = ids.ObjectID(701)
	const maxAge = 10 * time.Second
	evDef := catalog.NewEvent(evID)
	evDef.MaxAge = opt.Some(ids.DurationMicrosOf(maxAge))
	evDef.MaxSize = opt.Some[uint64](catalog.StreamMaxSizeMinBytes) // Size overflow must NOT excuse premature EVENT deletion.

	tn := keyspace.NoTenant()
	seqKey, err := eventkey.EventBySeqKey(evID, tn, 1)
	if err != nil {
		t.Fatal(err)
	}
	emittedAt := ids.EpochMicrosOf(baseTime)
	seqVal := eventkey.EncodeEventBySeqValue(eventkey.EventBySeqValue{
		Pos:       0,
		Size:      catalog.StreamMaxSizeMinBytes + 100,
		EmittedAt: emittedAt,
	})
	meta := []history.Commit{{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, mustDescPut(t, evDef))}}
	appendEntry := history.Commit{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, logentry.TablePut{Key: seqKey, Value: seqVal})}

	t.Run("valid deletion after max_age records scene", func(t *testing.T) {
		delAt := baseTime.Add(maxAge + time.Second)
		f := checkcore.NewFindings(nil, nil)
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shardmap.MetaID: meta,
				shard0:          {appendEntry, {LSN: 2, Data: mustEncodeEntry(t, delAt, delAt, logentry.TableDelete{Key: seqKey})}},
			},
			Lives: []workload.LifeClock{{
				Life:        0,
				WallStart:   baseTime,
				WallEnd:     delAt,
				MonoElapsed: maxAge + time.Second,
			}},
			Findings: f,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireNoViolations(t, vs)
		if f.Scenes()[clockcheck.SceneEventMaxAgeChecked] == 0 {
			t.Fatalf("expected %s to be recorded, got %v", clockcheck.SceneEventMaxAgeChecked, f.Scenes())
		}
	})

	t.Run("premature deletion on wall clock reports EV-9 even when over max_bytes", func(t *testing.T) {
		delAt := baseTime.Add(maxAge - time.Second)
		f := checkcore.NewFindings(nil, nil)
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shardmap.MetaID: meta,
				shard0:          {appendEntry, {LSN: 2, Data: mustEncodeEntry(t, delAt, delAt, logentry.TableDelete{Key: seqKey})}},
			},
			Lives: []workload.LifeClock{{
				Life:        0,
				WallStart:   baseTime,
				WallEnd:     delAt,
				MonoElapsed: maxAge - time.Second,
			}},
			Findings: f,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vs, "EV-9", "EVENT")
	})

	t.Run("premature deletion on deletion clock D reports EV-9", func(t *testing.T) {
		jumpAt := baseTime.Add(24 * time.Hour)
		f := checkcore.NewFindings(nil, nil)
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shardmap.MetaID: meta,
				shard0:          {appendEntry, {LSN: 2, Data: mustEncodeEntry(t, jumpAt, jumpAt, logentry.TableDelete{Key: seqKey})}},
			},
			Lives: []workload.LifeClock{
				{
					Life:        0,
					WallStart:   baseTime,
					WallEnd:     baseTime,
					MonoElapsed: 0,
					EndLSN: opt.Some(workload.LifeEndLSNs{
						ByShard: map[ids.ShardID]logentry.LSN{
							shardmap.MetaID: 1,
							shard0:          1,
						},
					}),
				},
				{
					Life:              1,
					WallStart:         jumpAt,
					WallEnd:           jumpAt,
					MonoElapsed:       100 * time.Millisecond,
					UptimeFilePresent: true,
				},
			},
			Findings: f,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vs, "EV-9", "EVENT")
	})

	t.Run("range deletion does not report premature expiry", func(t *testing.T) {
		delAt := baseTime.Add(time.Second)
		sp, err := eventkey.EventEntrySpan(evID, tn.Scope())
		if err != nil {
			t.Fatal(err)
		}
		f := checkcore.NewFindings(nil, nil)
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shardmap.MetaID: meta,
				shard0:          {appendEntry, {LSN: 2, Data: mustEncodeEntry(t, delAt, delAt, logentry.TableDeleteRange{Lower: sp.Start, Upper: sp.End})}},
			},
			Lives: []workload.LifeClock{{
				Life:        0,
				WallStart:   baseTime,
				WallEnd:     delAt,
				MonoElapsed: time.Second,
			}},
			Findings: f,
		})
		if err != nil {
			t.Fatal(err)
		}
		requireNoViolations(t, vs)
	})

	t.Run("autonomous deletion of EVENT without max_age reports EV-9", func(t *testing.T) {
		const noAgeID = ids.ObjectID(702)
		noAgeDef := catalog.NewEvent(noAgeID)
		noAgeKey, err := eventkey.EventBySeqKey(noAgeID, tn, 1)
		if err != nil {
			t.Fatal(err)
		}
		noAgeVal := eventkey.EncodeEventBySeqValue(eventkey.EventBySeqValue{Pos: 0, Size: 64, EmittedAt: emittedAt})
		delAt := baseTime.Add(time.Second)
		vs, err := clockcheck.Check(clockcheck.Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shardmap.MetaID: {{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, mustDescPut(t, noAgeDef))}},
				shard0: {
					{LSN: 1, Data: mustEncodeEntry(t, baseTime, baseTime, logentry.TablePut{Key: noAgeKey, Value: noAgeVal})},
					{LSN: 2, Data: mustEncodeEntry(t, delAt, delAt, logentry.TableDelete{Key: noAgeKey})},
				},
			},
			Lives: []workload.LifeClock{{
				Life:        0,
				WallStart:   baseTime,
				WallEnd:     delAt,
				MonoElapsed: time.Second,
			}},
			Findings: checkcore.NewFindings(nil, nil),
		})
		if err != nil {
			t.Fatal(err)
		}
		requireViolation(t, vs, "EV-9", "no max_age")
	})
}
