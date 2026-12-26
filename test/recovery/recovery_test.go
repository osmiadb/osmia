package recovery_test

import (
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// walOptions makes segments small, so that the entries fill many segments,
// and a checkpoint lets the CommitLog remove some.
var walOptions = commitlog.Options{SegmentSize: 256}

type walHandle struct {
	*commitlog.ShardLog
	cl *commitlog.CommitLog
}

func (w *walHandle) Close() error {
	return errors.Join(w.ShardLog.Close(), w.cl.Close())
}

// openWAL opens the CommitLog in the directory "wal" on disk.
func openWAL(t testing.TB, disk vfs.FS) *walHandle {
	t.Helper()
	opts := walOptions
	opts.Gate = gate.New(gate.Config{})
	cl, err := commitlog.Open(disk, "wal", opts)
	if err != nil {
		t.Fatalf("open the CommitLog: %v", err)
	}
	l, err := cl.Shard(shardmap.GlobalID)
	if err != nil {
		_ = cl.Close()
		t.Fatalf("open shard %q: %v", shardmap.GlobalID, err)
	}
	return &walHandle{ShardLog: l, cl: cl}
}

// closeWAL closes l, and fails the test on an error.
func closeWAL(t testing.TB, l journal.Log) {
	t.Helper()
	if err := l.Close(); err != nil {
		t.Fatalf("Close the WAL: %v", err)
	}
}

// walSegments returns the sequence numbers of the segments of the CommitLog in
// the directory "wal" on disk, in order.
func walSegments(t testing.TB, disk vfs.FS) []uint64 {
	t.Helper()
	names, err := disk.List("wal")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	var seqs []uint64
	for _, name := range names {
		digits, ok := strings.CutSuffix(name, ".wal")
		if !ok {
			continue
		}
		n, err := strconv.ParseUint(digits, 10, 64)
		if err != nil {
			t.Fatalf("the WAL segment %s has no sequence number in its name: %v", name, err)
		}
		seqs = append(seqs, n)
	}
	return seqs
}

// checkpoint makes a checkpoint of m, and passes its LSN to l, as a node
// does.
func checkpoint(t testing.TB, l journal.Log, m *statemachine.Machine) {
	t.Helper()
	if err := m.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	lsn, err := m.CheckpointLSN()
	if err != nil {
		t.Fatalf("CheckpointLSN: %v", err)
	}
	if lsn != m.AppliedLSN() {
		t.Fatalf("after a checkpoint at LSN %d, CheckpointLSN is %d", m.AppliedLSN(), lsn)
	}
	if err := l.Checkpointed(lsn); err != nil {
		t.Fatalf("Checkpointed: %v", err)
	}
}

// TestRecoversFromTheCheckpointAndTheWAL runs Machines on the WAL, makes a
// checkpoint at LSN 20 of one of them, and passes it to the WAL, which then
// keeps only the segments after the checkpoint. After a restart of the WAL,
// each Machine whose state is at the checkpoint or after it recovers from
// its own checkpoint and the entries after it, and builds the state digest of
// a replay of every entry from the empty state. A Machine whose state is
// before the checkpoint does not recover: the WAL fails with corrupted data,
// because such a state lost what the checkpoint made durable.
func TestRecoversFromTheCheckpointAndTheWAL(t *testing.T) {
	const checkpointAt, behindAt, last = 20, 10, 40
	all := entries(t, last)
	disk := vfs.NewMem()
	l := openWAL(t, disk)

	appendCommitted(t, l, all[:checkpointAt]...)
	behind := openMachine(t, disk, "behind")
	runTo(t, l, behind, behindAt)
	closeMachine(t, behind)
	live := openMachine(t, disk, "live")
	runTo(t, l, live, checkpointAt)

	// The reference: a replay of the whole WAL, from the empty state, before
	// the WAL drops any entry.
	appendCommitted(t, l, all[checkpointAt:]...)
	ref := openMachine(t, disk, "reference")
	runTo(t, l, ref, last)
	want := digestOf(t, ref)
	closeMachine(t, ref)

	before := walSegments(t, disk)
	checkpoint(t, l, live)
	after := walSegments(t, disk)
	if len(after) >= len(before) || len(after) == 0 || after[0] <= before[0] {
		t.Fatalf("after the checkpoint at LSN %d, the WAL has segments %v (before: %v), want pre-checkpoint segments dropped", checkpointAt, after, before)
	}
	runTo(t, l, live, last)
	if got := digestOf(t, live); got != want {
		t.Fatalf("the Machine that applied each entry once has the digest %s, and the replay of the whole WAL has %s", got, want)
	}
	closeMachine(t, live)
	closeWAL(t, l)

	l = openWAL(t, disk)
	defer closeWAL(t, l)
	cases := []struct {
		name string
		dir  string
		// from is the LSN that the Machine starts at after Open.
		from logentry.LSN
		// recovers says that the WAL has the entries after from.
		recovers bool
	}{
		{"a new state machine", "new", 0, false},
		{"a state machine with a checkpoint before the checkpoint of the WAL", "behind", behindAt, false},
		{"the state machine that made the checkpoint", "live", last, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			m := openMachine(t, disk, c.dir)
			defer closeMachine(t, m)
			if m.AppliedLSN() != c.from {
				t.Fatalf("Open started at LSN %d, want LSN %d", m.AppliedLSN(), c.from)
			}
			err := tryRunTo(t.Context(), l, m, last)
			if !c.recovers {
				if !errors.Is(err, journal.ErrDataCorrupted) {
					t.Errorf("Run = %v, want an error of corrupted data", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := digestOf(t, m); got != want {
				t.Errorf("the recovered state has the digest %s, and the replay of the whole WAL has %s", got, want)
			}
		})
	}
}
