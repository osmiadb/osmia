package clockcheck

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/format/stamp"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// The window of a request that the history does not hold spans an advance of
// the monotonic clock that its events bound, and no shorter time.
func TestCanSnapshotExpireRecorded(t *testing.T) {
	for _, tc := range []struct {
		advance time.Duration
		want    bool
	}{{4 * time.Minute, false}, {MaxSnapshotAge, true}} {
		lives := []workload.LifeClock{{
			MonoElapsed: time.Second,
			Moves:       []workload.ClockMove{{Kind: workload.ClockAdvance{By: tc.advance}, BeforeEvents: 1, AfterEvents: opt.Some(1)}},
		}}
		events := []workload.EventTiming{{Mono: 0}, {Mono: time.Millisecond}}
		if got := CanSnapshotExpireRecorded(lives, events, 0, 1, 1); got != tc.want {
			t.Errorf("a request across an advance of %s: got %t, want %t", tc.advance, got, tc.want)
		}
		if CanSnapshotExpireRecorded(lives, events, 0, 2, 2) {
			t.Errorf("a request sent after an advance of %s can expire", tc.advance)
		}
	}
}

func TestClockCheckAfterStampWorkScaling(t *testing.T) {
	var dbRaw [ids.DatabaseIDSize]byte
	var histRaw [ids.HistoryIDSize]byte
	var keyRaw [stamp.SigningKeySize]byte
	for i := range dbRaw {
		dbRaw[i] = byte(i + 1)
	}
	for i := range histRaw {
		histRaw[i] = byte(0xa5 ^ i)
	}
	for i := range keyRaw {
		keyRaw[i] = byte(i*13 + 7)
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
	dhBytes := dh.Bytes()
	skBytes := sk.Bytes()
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	encodeEntry := func(at time.Time, muts ...logentry.Mutation) []byte {
		data, eerr := logentry.EncodeEntry(logentry.Entry{LeaderTime: ids.StampOf(at), Mutations: muts})
		if eerr != nil {
			t.Fatalf("EncodeEntry: %v", eerr)
		}
		return data
	}
	shardA := shardmap.Default().Ranges[0].ShardID
	shardB := shardmap.Default().Ranges[1].ShardID
	build := func(n int) Input {
		meta := []history.Commit{{
			LSN: 1,
			Data: encodeEntry(t0,
				logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: dhBytes[:]},
				logentry.TablePut{Key: keyspace.StampSigningKeyKey(), Value: skBytes[:]},
			),
		}}
		commitsA := make([]history.Commit, 0, n)
		commitsB := make([]history.Commit, 0, n)
		ops := make([]history.Op, 0, 2*n)
		attr := make(map[checkcore.CommitRef][]int, 2*n)
		for i := range n {
			atA := t0.Add(time.Duration(2*i+1) * time.Microsecond)
			atB := t0.Add(time.Duration(2*i+2) * time.Microsecond)
			tokA, serr := ident.Sign(ids.StampOf(atA))
			if serr != nil {
				t.Fatal(serr)
			}
			tokB, serr := ident.Sign(ids.StampOf(atB))
			if serr != nil {
				t.Fatal(serr)
			}
			lsn := logentry.LSN(i + 1)
			commitsA = append(commitsA, history.Commit{LSN: lsn, Data: encodeEntry(atA)})
			commitsB = append(commitsB, history.Commit{LSN: lsn, Data: encodeEntry(atB)})
			opA := 2 * i
			opB := 2*i + 1
			ops = append(ops,
				history.Op{ID: opA, Outcome: history.OK, Request: &history.Request{Tenant: opt.Some("ta"), Body: history.ExecuteTxRequest{Steps: []history.Step{{SQL: "INSERT INTO t VALUES (1)"}}}}, Response: &history.Response{Stamp: opt.Some(tokA)}},
				history.Op{ID: opB, Outcome: history.OK, Request: &history.Request{Tenant: opt.Some("tb"), Body: history.ExecuteTxRequest{AfterStamp: opt.Some(tokA), Steps: []history.Step{{SQL: "INSERT INTO t VALUES (2)"}}}}, Response: &history.Response{Stamp: opt.Some(tokB)}},
			)
			attr[checkcore.CommitRef{Shard: shardA, LSN: lsn}] = []int{opA}
			attr[checkcore.CommitRef{Shard: shardB, LSN: lsn}] = []int{opB}
		}
		return Input{
			CommitsByShard: map[ids.ShardID][]history.Commit{
				shardmap.MetaID: meta,
				shardA:          commitsA,
				shardB:          commitsB,
			},
			Ops: ops,
			CommitOps: func(sid ids.ShardID, lsn logentry.LSN) ([]int, bool) {
				sends, ok := attr[checkcore.CommitRef{Shard: sid, LSN: lsn}]
				return sends, ok
			},
		}
	}
	measure := func(n int) uint64 {
		in := build(n)
		var verifyCalls uint64
		vs, cerr := checkWithVerifier(in, func(id stamp.Identity, p stamp.Parsed) (ids.Stamp, error) {
			verifyCalls++
			if !id.Valid() || p.DatabaseHistory() != id.History() {
				return 0, stamp.ErrHistoryMismatch
			}
			return p.Verify(id.SigningKey())
		})
		if cerr != nil {
			t.Fatalf("checkWithVerifier(n=%d): %v", n, cerr)
		}
		if len(vs) != 0 {
			t.Fatalf("checkWithVerifier(n=%d) violations = %v, want none", n, vs)
		}
		if verifyCalls == 0 {
			t.Fatalf("checkWithVerifier(n=%d) made 0 Parsed.Verify calls", n)
		}
		return verifyCalls
	}
	workmeter.Check(t, "clockcheck_after_stamp_cold", workmeter.Sizes{Small: 10, Large: 100}, workmeter.Proportional{Factor: 10}, measure)
	workmeter.Check(t, "clockcheck_after_stamp_warm", workmeter.Sizes{Small: 10, Large: 100}, workmeter.Proportional{Factor: 10}, measure)
}
