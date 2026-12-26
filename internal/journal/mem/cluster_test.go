package mem_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/journal/mem"
	"github.com/osmiadb/osmia/internal/opt"
)

func shard(t *testing.T, c *mem.Cluster, id ids.ShardID) *mem.Log {
	t.Helper()
	l, err := c.Shard(id)
	if err != nil {
		t.Fatalf("Shard(%q): %v", id, err)
	}
	return l
}

func appendData(t *testing.T, l *mem.Log, data string) {
	t.Helper()
	journaltest.MustAppend(t, t.Context(), l, []byte(data))
}

func checkpoint(t *testing.T, l *mem.Log, lsn logentry.LSN) {
	t.Helper()
	if err := l.Checkpointed(lsn); err != nil {
		t.Fatalf("Checkpointed(%d): %v", lsn, err)
	}
}

func closeCluster(t *testing.T, c *mem.Cluster) {
	t.Helper()
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

type scanned struct {
	shard string
	lsn   logentry.LSN
	data  string
}

func scanFrames(t *testing.T, c *mem.Cluster) []scanned {
	t.Helper()
	var got []scanned
	if err := c.ScanFrames(t.Context(), func(frame []mem.FrameEntry) error {
		for _, e := range frame {
			got = append(got, scanned{string(e.ShardID), e.LSN, string(e.Data)})
		}
		return nil
	}); err != nil {
		t.Fatalf("ScanFrames: %v", err)
	}
	return got
}

func scanShard(t *testing.T, c *mem.Cluster, id ids.ShardID) ([]scanned, error) {
	t.Helper()
	var got []scanned
	err := c.ScanShard(t.Context(), id, func(lsn logentry.LSN, data []byte) error {
		got = append(got, scanned{string(id), lsn, string(data)})
		return nil
	})
	return got, err
}

// A checkpoint drops the entries up to it and keeps the entries after it:
// ScanFrames passes the kept entries in the order of their Append across
// the shards, and ScanShard, which starts at LSN 1, fails only on a shard
// whose entries from LSN 1 a checkpoint dropped.
func TestScansAfterACheckpointPassTheEntriesAfterIt(t *testing.T) {
	c := mem.NewCluster(gate.New(gate.Config{}))
	defer closeCluster(t, c)
	meta := shard(t, c, "meta")
	s0 := shard(t, c, "shard_0")
	appendData(t, meta, "meta-1")
	appendData(t, s0, "s0-1")
	appendData(t, meta, "meta-2")
	appendData(t, s0, "s0-2")
	appendData(t, meta, "meta-3")

	want := []scanned{{"meta", 1, "meta-1"}, {"shard_0", 1, "s0-1"}, {"meta", 2, "meta-2"}, {"shard_0", 2, "s0-2"}, {"meta", 3, "meta-3"}}
	if got := scanFrames(t, c); !slices.Equal(got, want) {
		t.Fatalf("ScanFrames before a checkpoint = %v, want %v", got, want)
	}

	checkpoint(t, meta, 2)
	want = []scanned{{"shard_0", 1, "s0-1"}, {"shard_0", 2, "s0-2"}, {"meta", 3, "meta-3"}}
	if got := scanFrames(t, c); !slices.Equal(got, want) {
		t.Fatalf("ScanFrames after the checkpoint of meta at LSN 2 = %v, want %v", got, want)
	}
	if got, err := scanShard(t, c, "meta"); !errors.Is(err, journal.ErrDataCorrupted) || len(got) != 0 {
		t.Fatalf("ScanShard of meta below its checkpoint = %v, %v, want no entry and ErrDataCorrupted", got, err)
	}
	wantS0 := []scanned{{"shard_0", 1, "s0-1"}, {"shard_0", 2, "s0-2"}}
	if got, err := scanShard(t, c, "shard_0"); err != nil || !slices.Equal(got, wantS0) {
		t.Fatalf("ScanShard of shard_0 = %v, %v, want %v", got, err, wantS0)
	}

	appendData(t, meta, "meta-4")
	checkpoint(t, s0, 2)
	want = []scanned{{"meta", 3, "meta-3"}, {"meta", 4, "meta-4"}}
	if got := scanFrames(t, c); !slices.Equal(got, want) {
		t.Fatalf("ScanFrames after the checkpoint of shard_0 at LSN 2 = %v, want %v", got, want)
	}
	if got, err := scanShard(t, c, "shard_0"); !errors.Is(err, journal.ErrDataCorrupted) || len(got) != 0 {
		t.Fatalf("ScanShard of shard_0 below its checkpoint = %v, %v, want no entry and ErrDataCorrupted", got, err)
	}
	if got, err := scanShard(t, c, "unknown"); err != nil || len(got) != 0 {
		t.Fatalf("ScanShard of a shard that the cluster does not hold = %v, %v, want no entry", got, err)
	}
}

// PendingBytes counts the data of the entries after the last checkpoint of
// each shard.
func TestPendingBytesCountsTheEntriesAfterTheCheckpoints(t *testing.T) {
	c := mem.NewCluster(gate.New(gate.Config{}))
	defer closeCluster(t, c)
	s0 := shard(t, c, "meta")
	s1 := shard(t, c, "shard_0")
	if got := c.PendingBytes(); got != 0 {
		t.Fatalf("PendingBytes with no entries = %d, want 0", got)
	}
	appendData(t, s0, "aaaa")
	appendData(t, s0, "bbbb")
	appendData(t, s1, "cccccc")
	for _, step := range []struct {
		log  *mem.Log
		lsn  logentry.LSN
		want int64
	}{
		{nil, 0, 14},
		{s0, 1, 10},
		{s0, 1, 10},
		{s0, 2, 6},
		{s1, 1, 0},
	} {
		if step.log != nil {
			checkpoint(t, step.log, step.lsn)
		}
		if got := c.PendingBytes(); got != step.want {
			t.Fatalf("PendingBytes after a checkpoint at LSN %d = %d, want %d", step.lsn, got, step.want)
		}
	}
}

func TestShardOpensEachShardOnce(t *testing.T) {
	c := mem.NewCluster(gate.New(gate.Config{}))
	defer closeCluster(t, c)
	if _, err := c.Shard(""); err == nil {
		t.Fatal(`Shard("") succeeded, want an error`)
	}
	l := shard(t, c, "shard_0")
	if _, err := c.Shard("shard_0"); err == nil {
		t.Fatal("a second Shard of shard_0 succeeded, want an error")
	}
	if err := l.Close(); err != nil {
		t.Fatalf("Log.Close: %v", err)
	}
	if _, err := c.Shard("shard_0"); err == nil {
		t.Fatal("Shard of shard_0 after the Close of its Log succeeded, want an error")
	}
}

// The Close of the Cluster ends the leadership of each Log and closes it,
// and a second Close returns ErrClosed.
func TestCloseOfTheClusterClosesItsShards(t *testing.T) {
	c := mem.NewCluster(gate.New(gate.Config{}))
	open := shard(t, c, "meta")
	closed := shard(t, c, "shard_0")
	appendData(t, open, "meta-1")
	if err := closed.Close(); err != nil {
		t.Fatalf("Log.Close: %v", err)
	}
	st, changed := open.LeaderState()
	if !st.Leading || !st.Ready {
		t.Fatalf("LeaderState of an open Log = %+v, want a ready leader", st)
	}
	closeCluster(t, c)
	select {
	case <-changed:
	default:
		t.Fatal("the channel of LeaderState is open after the Close of the Cluster")
	}
	if st, _ := open.LeaderState(); st.Leading || st.Ready {
		t.Errorf("LeaderState after the Close of the Cluster = %+v, want a Log that does not lead", st)
	}
	if _, err := open.Append(t.Context(), []byte("meta-2")); !errors.Is(err, journal.ErrClosed) {
		t.Errorf("Append after the Close of the Cluster = %v, want ErrClosed", err)
	}
	if err := open.Close(); !errors.Is(err, journal.ErrClosed) {
		t.Errorf("Log.Close after the Close of the Cluster = %v, want ErrClosed", err)
	}
	if got := c.PendingBytes(); got != 0 {
		t.Errorf("PendingBytes after the Close of the Cluster = %d, want 0", got)
	}
	if err := c.Close(); !errors.Is(err, journal.ErrClosed) {
		t.Errorf("second Close = %v, want ErrClosed", err)
	}
	if _, err := c.Shard("shard_1"); !errors.Is(err, journal.ErrClosed) {
		t.Errorf("Shard after Close = %v, want ErrClosed", err)
	}
	if err := c.ScanFrames(t.Context(), func([]mem.FrameEntry) error { return nil }); !errors.Is(err, journal.ErrClosed) {
		t.Errorf("ScanFrames after Close = %v, want ErrClosed", err)
	}
	if err := c.ScanShard(t.Context(), "meta", func(logentry.LSN, []byte) error { return nil }); !errors.Is(err, journal.ErrClosed) {
		t.Errorf("ScanShard after Close = %v, want ErrClosed", err)
	}
}

// A scan stops at the first error of fn or of its context, and returns it.
func TestScansReturnTheErrorOfTheCallerAndOfTheContext(t *testing.T) {
	c := mem.NewCluster(gate.New(gate.Config{}))
	defer closeCluster(t, c)
	l := shard(t, c, "shard_0")
	appendData(t, l, "s0-1")
	appendData(t, l, "s0-2")
	stop := errors.New("stop")
	calls := 0
	if err := c.ScanFrames(t.Context(), func([]mem.FrameEntry) error { calls++; return stop }); !errors.Is(err, stop) || calls != 1 {
		t.Errorf("ScanFrames with a failing fn = %v after %d calls, want %v after 1 call", err, calls, stop)
	}
	calls = 0
	if err := c.ScanShard(t.Context(), "shard_0", func(logentry.LSN, []byte) error { calls++; return stop }); !errors.Is(err, stop) || calls != 1 {
		t.Errorf("ScanShard with a failing fn = %v after %d calls, want %v after 1 call", err, calls, stop)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := c.ScanFrames(ctx, func([]mem.FrameEntry) error { return nil }); !errors.Is(err, context.Canceled) {
		t.Errorf("ScanFrames with a canceled context = %v, want context.Canceled", err)
	}
	if err := c.ScanShard(ctx, "shard_0", func(logentry.LSN, []byte) error { return nil }); !errors.Is(err, context.Canceled) {
		t.Errorf("ScanShard with a canceled context = %v, want context.Canceled", err)
	}
}

func scanShardRange(t *testing.T, c *mem.Cluster, id ids.ShardID, afterLSN, upToLSN logentry.LSN) ([]scanned, error) {
	t.Helper()
	var got []scanned
	err := c.ScanShardRange(t.Context(), id, afterLSN, upToLSN, func(lsn logentry.LSN, data []byte) error {
		got = append(got, scanned{string(id), lsn, string(data)})
		return nil
	})
	return got, err
}

func TestClusterScanShardRangeAndCloneFloor(t *testing.T) {
	c := mem.NewCluster(gate.New(gate.Config{}))
	defer closeCluster(t, c)

	// Setting a clone floor before opening the shard still pins it once opened.
	if err := c.SetCloneFloor("s0", opt.Some(logentry.LSN(3))); err != nil {
		t.Fatalf("SetCloneFloor before Shard: %v", err)
	}
	if err := c.SetCloneFloor("", opt.Some(logentry.LSN(1))); err == nil {
		t.Fatal("SetCloneFloor with empty shard ID succeeded")
	}
	if err := c.SetCloneFloor("s0", opt.Some(logentry.LSN(0))); err == nil {
		t.Fatal("SetCloneFloor with LSN 0 succeeded")
	}

	s0 := shard(t, c, "s0")
	s1 := shard(t, c, "s1")
	for _, d := range []string{"a1", "a2", "a3", "a4", "a5"} {
		appendData(t, s0, d)
	}
	for _, d := range []string{"b1", "b2", "b3"} {
		appendData(t, s1, d)
	}

	// Lower floor value must not move the pinned floor backwards.
	if err := c.SetCloneFloor("s0", opt.Some(logentry.LSN(2))); err != nil {
		t.Fatalf("SetCloneFloor lower value: %v", err)
	}

	// Checkpoint s0 past its floor and s1 fully: s0 keeps [3..5], s1 drops all.
	checkpoint(t, s0, 5)
	checkpoint(t, s1, 3)

	if got, err := scanShardRange(t, c, "s0", 2, 5); err != nil || !slices.Equal(got, []scanned{{"s0", 3, "a3"}, {"s0", 4, "a4"}, {"s0", 5, "a5"}}) {
		t.Fatalf("ScanShardRange(s0, 2, 5) = (%v, %v), want LSNs 3..5", got, err)
	}
	if got, err := scanShardRange(t, c, "s0", 1, 5); err == nil {
		t.Fatalf("ScanShardRange(s0, 1, 5) = %v, want ErrRangeReclaimed", got)
	} else if gap, ok := errors.AsType[*journal.ErrRangeReclaimed](err); !ok || gap.Requested != 2 || gap.Available != 3 {
		t.Fatalf("ScanShardRange(s0, 1, 5) err = %v, want ErrRangeReclaimed{Requested:2 Available:3}", err)
	}
	if got, err := scanShardRange(t, c, "s1", 0, 3); err == nil {
		t.Fatalf("ScanShardRange(s1, 0, 3) = %v, want ErrRangeReclaimed", got)
	} else if gap, ok := errors.AsType[*journal.ErrRangeReclaimed](err); !ok || gap.Requested != 1 || gap.Available != 4 {
		t.Fatalf("ScanShardRange(s1, 0, 3) err = %v, want ErrRangeReclaimed{Requested:1 Available:4}", err)
	}
	if c.PendingBytes() != 0 {
		t.Fatalf("PendingBytes while s0 retains [3..5] = %d, want 0", c.PendingBytes())
	}

	// Roll clone floor forward to 5: LSNs 3..4 drop immediately.
	if err := c.SetCloneFloor("s0", opt.Some(logentry.LSN(5))); err != nil {
		t.Fatalf("SetCloneFloor(5): %v", err)
	}
	if got, err := scanShardRange(t, c, "s0", 3, 5); err == nil {
		t.Fatalf("ScanShardRange(s0, 3, 5) = %v, want ErrRangeReclaimed", got)
	} else if gap, ok := errors.AsType[*journal.ErrRangeReclaimed](err); !ok || gap.Requested != 4 || gap.Available != 5 {
		t.Fatalf("ScanShardRange(s0, 3, 5) err = %v, want ErrRangeReclaimed{Requested:4 Available:5}", err)
	}
	if got, err := scanShardRange(t, c, "s0", 4, 5); err != nil || !slices.Equal(got, []scanned{{"s0", 5, "a5"}}) {
		t.Fatalf("ScanShardRange(s0, 4, 5) = (%v, %v), want LSN 5", got, err)
	}

	// Empty and invalid range checks.
	if got, err := scanShardRange(t, c, "s0", 5, 5); err != nil || len(got) != 0 {
		t.Fatalf("ScanShardRange(s0, 5, 5) = (%v, %v), want empty nil", got, err)
	}
	if _, err := scanShardRange(t, c, "s0", 4, 3); err == nil {
		t.Fatal("ScanShardRange(s0, 4, 3) succeeded")
	}
	if _, err := scanShardRange(t, c, "s0", 0, 6); err == nil {
		t.Fatal("ScanShardRange(s0, 0, 6) succeeded past committed")
	}
	if _, err := scanShardRange(t, c, "unknown", 0, 0); err != nil {
		t.Fatalf("ScanShardRange(unknown, 0, 0) = %v, want nil", err)
	}
	if _, err := scanShardRange(t, c, "unknown", 0, 1); err == nil {
		t.Fatal("ScanShardRange(unknown, 0, 1) succeeded")
	}

	// Releasing clone floor drops entry 5 covered by logicalCheckpointed=5.
	if err := c.SetCloneFloor("s0", opt.None[logentry.LSN]()); err != nil {
		t.Fatalf("SetCloneFloor(None): %v", err)
	}
	if c.PendingBytes() != 0 {
		t.Fatalf("PendingBytes after releasing clone floor = %d, want 0", c.PendingBytes())
	}
}

func TestPendingBytesExcludesCloneRetainedEntries(t *testing.T) {
	c := mem.NewCluster(gate.New(gate.Config{}))
	defer closeCluster(t, c)
	if err := c.SetCloneFloor("s0", opt.Some(logentry.LSN(1))); err != nil {
		t.Fatalf("SetCloneFloor: %v", err)
	}
	s0 := shard(t, c, "s0")
	for _, d := range []string{"e1", "e2", "e3", "e4", "e5"} {
		appendData(t, s0, d)
	}
	if got := c.PendingBytes(); got != 10 {
		t.Fatalf("PendingBytes before checkpoint = %d, want 10", got)
	}
	checkpoint(t, s0, 5)
	if got := c.PendingBytes(); got != 0 {
		t.Fatalf("PendingBytes after checkpoint with cloneFloor=1 = %d, want 0", got)
	}
	want := []scanned{{"s0", 1, "e1"}, {"s0", 2, "e2"}, {"s0", 3, "e3"}, {"s0", 4, "e4"}, {"s0", 5, "e5"}}
	if got, err := scanShardRange(t, c, "s0", 0, 5); err != nil || !slices.Equal(got, want) {
		t.Fatalf("ScanShardRange(s0, 0, 5) = (%v, %v), want %v", got, err, want)
	}
	appendData(t, s0, "new")
	if got := c.PendingBytes(); got != 3 {
		t.Fatalf("PendingBytes after appending 3-byte entry = %d, want 3", got)
	}
	if err := c.SetCloneFloor("s0", opt.None[logentry.LSN]()); err != nil {
		t.Fatalf("SetCloneFloor(None): %v", err)
	}
	if got := c.PendingBytes(); got != 3 {
		t.Fatalf("PendingBytes after releasing clone floor = %d, want 3", got)
	}
	if _, err := scanShardRange(t, c, "s0", 0, 5); err == nil {
		t.Fatal("ScanShardRange(s0, 0, 5) succeeded after releasing clone floor")
	}
}

func TestClusterGateAccountingAndLifecycle(t *testing.T) {
	entrySize := func(s string) int64 { return gate.EntryBytes([]byte(s)) }
	limit := entrySize("aaaa") + entrySize("bbbb")
	var (
		c       *mem.Cluster
		s0      *mem.Log
		presses int
		sawRead bool
	)
	g := gate.New(gate.Config{
		WALLimit: opt.Some(limit),
		OnPress: func() {
			presses++
			if c != nil && s0 != nil {
				// Must not hold Cluster.mu or Log.mu when invoking OnPress.
				_ = c.PendingBytes()
				_ = s0.CommittedLSN()
				sawRead = true
			}
		},
	})
	c = mem.NewCluster(g)
	s0 = shard(t, c, "s0")
	s1 := shard(t, c, "s1")

	checkWAL := func(phase string, want int64) {
		t.Helper()
		if got := g.WALBytes(); got != want {
			t.Fatalf("%s: gate.WALBytes() = %d, want %d", phase, got, want)
		}
	}
	isOpen := func(ch <-chan struct{}) bool {
		select {
		case <-ch:
			return false
		default:
			return true
		}
	}

	var want int64
	appendData(t, s0, "aaaa")
	want += entrySize("aaaa")
	appendData(t, s1, "bbbb")
	want += entrySize("bbbb")
	checkWAL("after multi-shard append", want)

	res, err := s0.Append(t.Context(), []byte("blocked"))
	if err != nil {
		t.Fatalf("blocked Append error: %v", err)
	}
	full, ok := res.(logentry.Full)
	if !ok {
		t.Fatalf("blocked Append = %T, want logentry.Full", res)
	}
	if !isOpen(full.Opened) {
		t.Fatal("Full.Opened closed while still at limit")
	}
	if presses != 1 || !sawRead {
		t.Fatalf("OnPress presses=%d sawRead=%v, want 1 and true", presses, sawRead)
	}
	checkWAL("after rejected append", want)

	checkpoint(t, s0, 1)
	want -= entrySize("aaaa")
	checkWAL("after s0 checkpoint", want)
	if isOpen(full.Opened) {
		t.Fatal("Full.Opened remained open after checkpoint freed room")
	}

	// Checkpointing under a clone floor frees bytes from the gate immediately;
	// releasing the floor must not double-free them.
	if err := c.SetCloneFloor("s0", opt.Some(logentry.LSN(2))); err != nil {
		t.Fatalf("SetCloneFloor: %v", err)
	}
	appendData(t, s0, "cc")
	want += entrySize("cc")
	appendData(t, s0, "ddd")
	want += entrySize("ddd")
	checkWAL("after s0 clone-floor appends", want)

	checkpoint(t, s0, 2)
	want -= entrySize("cc")
	checkWAL("after s0 checkpoint under clone floor", want)
	if got, err := scanShardRange(t, c, "s0", 1, 2); err != nil || len(got) != 1 || got[0].data != "cc" {
		t.Fatalf("ScanShardRange(s0, 1, 2) = (%v, %v), want [s0#2 cc]", got, err)
	}
	if err := c.SetCloneFloor("s0", opt.None[logentry.LSN]()); err != nil {
		t.Fatalf("release clone floor: %v", err)
	}
	checkWAL("after releasing clone floor", want)

	// Re-pin clone floor at s0#3, checkpoint s0#3, append uncheckpointed s0#4,
	// and push s1 alone above limit so s0.Close frees only s0#4 and leaves the
	// shared Cluster gate open.
	if err := c.SetCloneFloor("s0", opt.Some(logentry.LSN(3))); err != nil {
		t.Fatalf("SetCloneFloor(3): %v", err)
	}
	checkpoint(t, s0, 3)
	want -= entrySize("ddd")
	appendData(t, s0, "e")
	want += entrySize("e")
	big := string(make([]byte, limit))
	appendData(t, s1, big)
	want += entrySize(big)
	checkWAL("before closing s0 with gate full", want)

	res2, err := s1.Append(t.Context(), []byte("still-full"))
	if err != nil {
		t.Fatalf("s1 blocked Append error: %v", err)
	}
	full2, ok := res2.(logentry.Full)
	if !ok || !isOpen(full2.Opened) {
		t.Fatalf("s1 blocked Append = %T, want open logentry.Full", res2)
	}
	if presses != 2 {
		t.Fatalf("presses = %d, want 2", presses)
	}

	if err := s0.Close(); err != nil {
		t.Fatalf("s0.Close: %v", err)
	}
	want -= entrySize("e")
	checkWAL("after s0.Close", want)
	if !isOpen(full2.Opened) {
		t.Fatal("s0.Close closed shared Cluster gate Full.Opened")
	}

	closeCluster(t, c)
	checkWAL("after Cluster.Close", 0)
	if isOpen(full2.Opened) {
		t.Fatal("Cluster.Close did not close Full.Opened")
	}
	afterClose, ok := g.Take(1).Get()
	if !ok || isOpen(afterClose.Opened) {
		t.Fatalf("gate.Take after Cluster.Close = (%+v, %v), want closed Full", afterClose, ok)
	}
}
