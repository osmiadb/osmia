package harness

import (
	"encoding/binary"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/check/clockcheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// The check of the clock rules of a run gets the sends that can have made
// each commit: without them it cannot tell that the send after the restart
// ran the key again while its record was valid.
func TestCheckServerRunGivesTheClockCheckTheSendsOfACommit(t *testing.T) {
	key := workload.ReclaimMarkerKey(1)
	at := time.Unix(1_700_000_000, 0).UTC()
	prefix, err := keyspace.IdempotencyKeyPrefix(keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	record := make([]byte, 1+32+8+8)
	record[0] = 0x01
	binary.BigEndian.PutUint64(record[33:41], uint64(at.UnixNano()))
	binary.BigEndian.PutUint64(record[41:49], uint64(at.Add(time.Hour).UnixNano()))
	data, err := logentry.EncodeEntry(logentry.Entry{LSN: 1, LeaderTime: ids.StampOf(at), Mutations: []logentry.Mutation{
		logentry.TablePut{Key: append(prefix, key...), Value: record},
	}})
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	walDir := filepath.Join(dir, "data", serverWALDir)
	if err := os.MkdirAll(walDir, 0o755); err != nil {
		t.Fatal(err)
	}
	cl, err := commitlog.Open(vfs.OS{}, walDir, commitlog.Options{Gate: gate.New(gate.Config{})})
	if err != nil {
		t.Fatal(err)
	}
	sh, err := cl.Shard(shardmap.GlobalID)
	if err != nil {
		t.Fatal(err)
	}
	appended, err := sh.Append(t.Context(), data)
	if err != nil {
		t.Fatal(err)
	}
	accepted, ok := appended.(logentry.Accepted)
	if !ok {
		t.Fatalf("Append returned %T", appended)
	}
	if err := sh.WaitCommitted(t.Context(), accepted.Ticket); err != nil {
		t.Fatal(err)
	}
	if err := cl.Close(); err != nil {
		t.Fatal(err)
	}

	// run checks a server run of the four sends of the key, where the first
	// is in life 0 and the last is in life 1, and reports whether the clock
	// check found the rerun of the last send.
	run := func(t *testing.T, middleLife int) bool {
		t.Helper()
		var events []history.Event
		for op, s := range []struct {
			life    int
			outcome history.Outcome
			reason  opt.Val[string]
		}{
			{0, history.Fail, opt.Some("TX_CONFLICT")},
			{middleLife, history.Unknown, opt.None[string]()},
			{middleLife, history.Unknown, opt.None[string]()},
			{1, history.Fail, opt.Some("NOT_NULL_VIOLATION")},
		} {
			req := history.Request{Life: s.life, EntryPoint: history.EntryGRPC, Body: history.ExecuteTxRequest{Key: opt.Some(key)}}
			events = append(events,
				history.Event{Index: 2 * op, Op: op, Kind: history.InvokeRequestEvent{Request: req}},
				history.Event{Index: 2*op + 1, Op: op, Kind: history.EndRequestEvent{Outcome: s.outcome, Error: opt.Some("refused"), Reason: s.reason}})
		}
		ends := workload.LifeEnds{Lives: []workload.LifeClock{
			{Life: 0, WallStart: at, WallEnd: at.Add(time.Minute), MonoElapsed: time.Minute},
			{Life: 1, WallStart: at.Add(time.Minute), WallEnd: at.Add(2 * time.Minute), MonoElapsed: time.Minute},
		}}
		res := &Result{Seed: 1, LogLayer: ServerLogLayer, Scenes: check.Scenes{}, History: events}
		if err := checkServerRunWithProbes(t.Context(), t.TempDir(), filepath.Join(dir, "data"), res, false, false, ends, nil, opt.None[uint64](), authIdentity{}, sqlmodel.DefaultTenantLayout(), check.SecretWatch{}, nil); err != nil {
			t.Fatal(err)
		}
		return slices.ContainsFunc(res.Violations, func(v history.Violation) bool {
			return v.Invariant == "TX-6" && strings.Contains(v.Message, "bounded deletion clock")
		})
	}
	// Every send that can have made the commit is in the life before the last
	// send, so the key was taken when the last send ran.
	if !run(t, 0) {
		t.Fatal("no TX-6 of the clock check with every candidate send in life 0")
	}
	// The sends that can have made the commit are in the life of the last
	// send and have no answer, so none of them is proven to precede it.
	if run(t, 1) {
		t.Fatal("TX-6 of the clock check with every candidate send in the life of the last send")
	}
}

// TestTheCutOfAnUntracedFrameLowersTheEndLSNsOfEarlierLives checks the record
// of a life whose segment holds frames that its trace does not have. The
// harness cuts them before a change of a bit, and a later life writes other
// entries at their LSNs, so the earlier life ends at the last frame that the
// WAL still holds.
func TestTheCutOfAnUntracedFrameLowersTheEndLSNsOfEarlierLives(t *testing.T) {
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "data")
	walDir := filepath.Join(dataDir, serverWALDir)
	if err := os.MkdirAll(walDir, 0o755); err != nil {
		t.Fatal(err)
	}
	cl, err := commitlog.Open(vfs.OS{}, walDir, commitlog.Options{Gate: gate.New(gate.Config{})})
	if err != nil {
		t.Fatal(err)
	}
	at := time.Unix(1_700_000_000, 0).UTC()
	entry := func(lsn logentry.LSN, stamp time.Time) []byte {
		t.Helper()
		data, err := logentry.EncodeEntry(logentry.Entry{LSN: lsn, LeaderTime: ids.StampOf(stamp)})
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	appendTo := func(sid ids.ShardID, data []byte) {
		t.Helper()
		sh, err := cl.Shard(sid)
		if err != nil {
			t.Fatal(err)
		}
		appended, err := sh.Append(t.Context(), data)
		if err != nil {
			t.Fatal(err)
		}
		accepted, ok := appended.(logentry.Accepted)
		if !ok {
			t.Fatalf("Append returned %T", appended)
		}
		if err := sh.WaitCommitted(t.Context(), accepted.Ticket); err != nil {
			t.Fatal(err)
		}
	}
	segment := func() (string, int64) {
		t.Helper()
		paths, err := filepath.Glob(filepath.Join(walDir, "*"+walSuffix))
		if err != nil || len(paths) != 1 {
			t.Fatalf("the WAL has the segments %v, want one: %v", paths, err)
		}
		info, err := os.Stat(paths[0])
		if err != nil {
			t.Fatal(err)
		}
		return filepath.Base(paths[0]), info.Size()
	}

	// The trace has the first frame only. The other two, one of them of a
	// shard that no traced frame names, are the frames that a kill leaves.
	const tailShard = ids.ShardID("shard_1")
	// The registration of a shard starts a new segment, so both shards are
	// registered before the first frame.
	for _, sid := range []ids.ShardID{shardmap.GlobalID, tailShard} {
		if _, err := cl.Shard(sid); err != nil {
			t.Fatal(err)
		}
	}
	_, start := segment()
	appendTo(shardmap.GlobalID, entry(1, at))
	name, end := segment()
	appendTo(shardmap.GlobalID, entry(2, at.Add(500*time.Millisecond)))
	appendTo(tailShard, entry(1, at.Add(500*time.Millisecond)))
	if err := cl.Close(); err != nil {
		t.Fatal(err)
	}
	frames := []frameWrite{{File: name, Off: start, Len: end - start}}

	l := &serverLives{dir: dir, dataDir: dataDir}
	read, err := l.readLifeEndLSNs(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if read.ByShard[shardmap.GlobalID] != 2 || read.ByShard[tailShard] != 1 {
		t.Fatalf("end LSNs of life 0 before the cut are %v", read.ByShard)
	}
	l.lifeClocks = []workload.LifeClock{{Life: 0, WallStart: at, WallEnd: at.Add(time.Second), MonoElapsed: time.Second, EndLSN: opt.Some(read)}}

	if err := l.cutUntracedFramesBeforeFlip(t.Context(), 1, frames); err != nil {
		t.Fatal(err)
	}
	cut, ok := l.lifeClocks[0].EndLSN.Get()
	if !ok {
		t.Fatal("life 0 has no end LSNs after the cut")
	}
	if want := map[ids.ShardID]logentry.LSN{shardmap.GlobalID: 1}; !maps.Equal(cut.ByShard, want) {
		t.Errorf("end LSNs of life 0 after the cut are %v, want %v", cut.ByShard, want)
	}

	// Life 1 writes at the LSNs of the cut frames, long after life 0 ended.
	later := at.Add(time.Hour)
	lives := append(l.lifeClocks, workload.LifeClock{Life: 1, UptimeFilePresent: true, WallStart: later, WallEnd: later.Add(time.Second), MonoElapsed: time.Second})
	vs, err := clockcheck.Check(clockcheck.Input{
		CommitsByShard: map[ids.ShardID][]history.Commit{
			shardmap.GlobalID: {
				{LSN: 1, Data: entry(1, at)},
				{LSN: 2, Data: entry(2, later.Add(500*time.Millisecond))},
			},
			tailShard: {{LSN: 1, Data: entry(1, later.Add(500*time.Millisecond))}},
		},
		Lives:  lives,
		Events: []workload.EventTiming{{Life: 0}, {Life: 1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(vs) != 0 {
		t.Errorf("violations of the clock rules: %v", vs)
	}
}
