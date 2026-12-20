package mem_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/mem"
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
	if _, err := l.Append(t.Context(), []byte(data)); err != nil {
		t.Fatalf("Append(%q): %v", data, err)
	}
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
	c := mem.NewCluster()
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
	c := mem.NewCluster()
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
	c := mem.NewCluster()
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
	c := mem.NewCluster()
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
	c := mem.NewCluster()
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
