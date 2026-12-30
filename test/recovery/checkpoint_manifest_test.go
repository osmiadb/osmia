package recovery_test

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

func checkpointEntries(t *testing.T, n int) [][]byte {
	t.Helper()
	mutations, err := catalog.Bootstrap()
	if err != nil {
		t.Fatalf("the mutations of the catalog: %v", err)
	}
	first, err := logentry.EncodeEntry(logentry.Entry{LeaderTime: ids.StampOf(time.Unix(1_700_000_000, 0)), Mutations: mutations})
	if err != nil {
		t.Fatalf("encode the entry of the catalog: %v", err)
	}
	out := [][]byte{first}
	for i := range n - 1 {
		data, err := logentry.EncodeEntry(logentry.Entry{
			LeaderTime: ids.StampOf(time.Unix(int64(1_700_000_001+i), 0)),
			Mutations: []logentry.Mutation{
				logentry.TablePut{Key: fmt.Appendf(nil, "k%03d", i), Value: fmt.Appendf(nil, "v%d", i)},
				logentry.StreamAppend{Stream: 1, Position: logentry.StreamPos(i), Events: [][]byte{fmt.Appendf(nil, "e%d", i)}},
			},
		})
		if err != nil {
			t.Fatalf("encode entry %d: %v", i+2, err)
		}
		out = append(out, data)
	}
	return out
}

func writeCheckpointWAL(t *testing.T, dir string, entries [][]byte) {
	t.Helper()
	cl, err := commitlog.Open(vfs.OS{}, filepath.Join(dir, node.WALDir), commitlog.Options{Gate: gate.New(gate.Config{})})
	if err != nil {
		t.Fatalf("open the CommitLog: %v", err)
	}
	l, err := cl.Shard(shardmap.GlobalID)
	if err != nil {
		_ = cl.Close()
		t.Fatalf("open shard %q: %v", shardmap.GlobalID, err)
	}
	var last logentry.Ticket
	for _, e := range entries {
		last = journaltest.MustAppend(t, t.Context(), l, e)
	}
	if err := l.WaitCommitted(t.Context(), last); err != nil {
		t.Fatalf("wait for the commit of LSN %d: %v", last.LSN(), err)
	}
	if err := l.Close(); err != nil {
		t.Fatalf("close the shard log: %v", err)
	}
	if err := cl.Close(); err != nil {
		t.Fatalf("close the CommitLog: %v", err)
	}
}

func wantCheckpointDigest(t *testing.T, entries [][]byte) statemachine.Digest {
	t.Helper()
	m, err := openMachineOn(vfs.NewMem(), string(shardmap.GlobalID), clock.Real{}, backgroundtest.New(t, clock.Real{}))
	if err != nil {
		t.Fatalf("open a state machine in memory: %v", err)
	}
	for i, e := range entries {
		if err := m.Apply(logentry.LSN(i+1), e); err != nil {
			t.Fatalf("apply the entry at LSN %d: %v", i+1, err)
		}
	}
	d, err := m.Digest()
	if err != nil {
		t.Fatalf("digest: %v", err)
	}
	if err := m.Close(); err != nil {
		t.Fatalf("close the state machine: %v", err)
	}
	return d
}

func checkWALFiles(t *testing.T, dir string) {
	t.Helper()
	names, err := os.ReadDir(filepath.Join(dir, node.WALDir))
	if err != nil {
		t.Fatalf("list the WAL of the data directory: %v", err)
	}
	for _, e := range names {
		if e.Name() != "LOCK" && !strings.HasSuffix(e.Name(), ".wal") && !strings.HasSuffix(e.Name(), ".wal.tmp") {
			t.Errorf("the WAL holds the file %s, which is neither its lock nor a segment", e.Name())
		}
		if digits, ok := strings.CutSuffix(e.Name(), ".wal"); ok {
			if _, err := strconv.ParseUint(digits, 10, 64); err != nil {
				t.Fatalf("the WAL segment %s has no sequence number in its name: %v", e.Name(), err)
			}
		}
	}
}

func checkpointState(t *testing.T, dir string) (logentry.LSN, statemachine.Digest) {
	t.Helper()
	shardNames, err := os.ReadDir(filepath.Join(dir, "shards"))
	if err != nil {
		t.Fatalf("list the shards directory: %v", err)
	}
	var gotShards []ids.ShardID
	for _, e := range shardNames {
		gotShards = append(gotShards, ids.ShardID(e.Name()))
	}
	wantShards := slices.Clone(node.AllShardIDs())
	slices.Sort(wantShards)
	slices.Sort(gotShards)
	if !slices.Equal(gotShards, wantShards) {
		t.Fatalf("the shards directory holds %v after the stop, want %v", gotShards, wantShards)
	}
	for _, id := range wantShards {
		names, err := os.ReadDir(node.ShardDir(dir, id))
		if err != nil {
			t.Fatalf("list shard %q directory: %v", id, err)
		}
		var got []string
		for _, e := range names {
			got = append(got, e.Name())
		}
		want := []string{"columnar", "kv", "streams"}
		if id == shardmap.MetaID {
			// The meta shard holds only the catalog.
			want = []string{"kv"}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("shard %q directory holds %v after the stop, want %v", id, got, want)
		}
	}
	checkWALFiles(t, dir)
	m, err := openMachineOn(vfs.OS{}, node.ShardDir(dir, shardmap.GlobalID), clock.Real{}, backgroundtest.New(t, clock.Real{}))
	if err != nil {
		t.Fatalf("open the state machine of the data directory: %v", err)
	}
	defer func() {
		if err := m.Close(); err != nil {
			t.Fatalf("close the state machine of the data directory: %v", err)
		}
	}()
	d, err := m.Digest()
	if err != nil {
		t.Fatalf("digest of the state machine of the data directory: %v", err)
	}
	return m.AppliedLSN(), d
}

// TestShutdownMakesACheckpoint verifies that a clean node shutdown checkpoints
// every shard's State Machine at the last committed entry, passes its LSN to
// the WAL, and preserves the exact state digest across repeated restarts.
func TestShutdownMakesACheckpoint(t *testing.T) {
	const n = 30
	dir := t.TempDir()
	entries := checkpointEntries(t, n)
	writeCheckpointWAL(t, dir, entries)
	want := wantCheckpointDigest(t, entries)

	for i := range 2 {
		nd, err := node.Open(node.Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{})})
		if err != nil {
			t.Fatalf("open node %d: %v", i+1, err)
		}
		if err := nd.Close(t.Context(), true); err != nil {
			t.Fatalf("close node %d: %v", i+1, err)
		}
		lsn, got := checkpointState(t, dir)
		if lsn != n {
			t.Errorf("stop %d: the checkpoint is at LSN %d, want the last committed LSN %d", i+1, lsn, n)
		}
		if got != want {
			t.Errorf("stop %d: the state digest is %s, want %s", i+1, got, want)
		}
	}
}
