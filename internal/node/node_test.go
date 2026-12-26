package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/journal/mem"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// Close of the node writes out every entry that the Journal received, also
// the entries whose commit nobody waited for. A WAL that opens after Close
// has all of them as committed.
func TestCloseWritesOutTheEntriesThatWait(t *testing.T) {
	h, _, _ := testHalter()
	dir := filepath.Join(t.TempDir(), "data")
	s, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open the storage: %v", err)
	}
	const n = 50
	for i := range n {
		data, err := logentry.EncodeEntry(logentry.Entry{
			LeaderTime: time.Unix(int64(i), 0),
			Mutations:  []logentry.Mutation{logentry.TablePut{Key: fmt.Appendf(nil, "k%d", i), Value: []byte("v")}},
		})
		if err != nil {
			t.Fatalf("encode entry %d: %v", i, err)
		}
		journaltest.MustAppend(t, t.Context(), s.global.log, data)
	}
	if err := s.Close(t.Context(), true); err != nil {
		t.Fatalf("close the storage: %v", err)
	}

	cl, err := commitlog.Open(vfs.OS{}, filepath.Join(dir, WALDir), commitlog.Options{Gate: gate.New(gate.Config{})})
	if err != nil {
		t.Fatalf("open the CommitLog after close: %v", err)
	}
	l, err := cl.Shard(DefaultShardID)
	if err != nil {
		_ = cl.Close()
		t.Fatalf("open shard %q on the CommitLog after close: %v", DefaultShardID, err)
	}
	if got := l.CommittedLSN(); got != n {
		t.Errorf("the CommitLog after close has the entries up to LSN %d, want %d", got, n)
	}
	if err := l.Close(); err != nil {
		t.Fatalf("close the shard log: %v", err)
	}
	if err := cl.Close(); err != nil {
		t.Fatalf("close the CommitLog: %v", err)
	}

	// The next storage on the same data directory passes the entries to its
	// State Machine again, and closes without a failure.
	s, err = Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open the storage again: %v", err)
	}
	if err := s.Close(t.Context(), true); err != nil {
		t.Fatalf("close the storage again: %v", err)
	}
}

// With InMemory, the node writes nothing to the data directory.
func TestTheNodeInMemoryWritesNoDataDirectory(t *testing.T) {
	h, _, _ := testHalter()
	dir := filepath.Join(t.TempDir(), "data")
	s, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, InMemory: true, Clock: clock.Real{}, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open the storage: %v", err)
	}
	if err := s.Close(t.Context(), true); err != nil {
		t.Fatalf("close the storage: %v", err)
	}
	if _, err := (vfs.OS{}).Stat(dir); err == nil {
		t.Errorf("the storage with --in-memory made the data directory %s", dir)
	}
}

// When the State Machine refuses an entry, the node stops the process through
// the stop function, here Stop of a Halter. Failed receives the error of that
// stop, and Close returns it.
func TestTheNodeStopsTheProcessWhenTheStateMachineFails(t *testing.T) {
	h, buf, codes := testHalter()
	s, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: filepath.Join(t.TempDir(), "data"), Clock: clock.Real{}, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open the storage: %v", err)
	}
	journaltest.MustAppend(t, t.Context(), s.global.log, []byte{0xff})
	stopErr := <-s.Failed()
	if _, ok := errors.AsType[*halt.Error](stopErr); !ok {
		t.Errorf("failed received %v, want the *halt.Error of the stop", stopErr)
	}
	if got := *codes; len(got) != 1 || got[0] != 1 {
		t.Errorf("the exit codes are %v, want [1]", got)
	}
	if !strings.Contains(buf.String(), `"level":"error"`) {
		t.Errorf("the stop wrote %q, want an error line", buf.String())
	}
	if err := s.Close(t.Context(), true); !errors.Is(err, stopErr) {
		t.Errorf("close after the stop = %v, want the error of the stop", err)
	}
}

// A data directory that cannot be opened for another reason than a failed
// write or corrupted data fails Open with an error after which the owner does
// not stop, and the node calls no stop.
func TestOpenFailureIsNotFatal(t *testing.T) {
	h, _, codes := testHalter()
	dir := filepath.Join(t.TempDir(), "data")
	first, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open the node: %v", err)
	}
	t.Cleanup(func() {
		if err := first.Close(t.Context(), true); err != nil {
			t.Errorf("close the node: %v", err)
		}
	})
	// The WAL of the first node holds the lock of the directory.
	_, err = Open(Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop})
	if err == nil || halt.Fatal(err) {
		t.Errorf("open a locked data directory = %v, want an error that is not fatal", err)
	}
	if got := *codes; len(got) != 0 {
		t.Errorf("the exit codes are %v, want none", got)
	}
}

// A WAL that holds corrupted data fails Open with an error of corrupted
// data, after which the owner stops.
func TestOpenFailsOnACorruptedWAL(t *testing.T) {
	h, _, codes := testHalter()
	dir := filepath.Join(t.TempDir(), "data")
	s, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open the node: %v", err)
	}
	if err := s.Close(t.Context(), true); err != nil {
		t.Fatalf("close the node: %v", err)
	}
	segments, err := filepath.Glob(filepath.Join(dir, WALDir, "*.wal"))
	if err != nil || len(segments) == 0 {
		t.Fatalf("find the WAL segments: %v %v", segments, err)
	}
	if err := os.WriteFile(segments[0], bytes.Repeat([]byte{0xab}, 64), 0o600); err != nil {
		t.Fatalf("corrupt the WAL segment: %v", err)
	}
	_, err = Open(Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop})
	if !errors.Is(err, diskerr.ErrDataCorrupted) || halt.Record(err).Event() != "data_corrupted" {
		t.Errorf("open a corrupted WAL = %v, want an error of data_corrupted", err)
	}
	if got := *codes; len(got) != 0 {
		t.Errorf("the exit codes are %v, want none: the owner stops", got)
	}
}

// withExecutor returns o with an executor of backgroundtest on the clock of
// o. The background tasks of the node then run only when the test asks for
// them, or on goroutines with the flag -background-free.
func withExecutor(t testing.TB, o Options) Options {
	t.Helper()
	o.Executor = backgroundtest.New(t, o.Clock)
	return o
}

// pauseBackgroundTasks pauses Maintenance and Autonomous tasks on ex and
// returns a function that resumes them in reverse order. It does not pause
// background Stages (such as kv flush, commitlog writer, journal run, or
// leadership watch).
func pauseBackgroundTasks(ex *background.Executor) func() {
	ex.Pause(background.Maintenance)
	ex.Pause(background.Autonomous)
	return func() {
		ex.Resume(background.Autonomous)
		ex.Resume(background.Maintenance)
	}
}

// waitTestShardApplied waits until sh has applied at least target.
func waitTestShardApplied(t *testing.T, sh *shardUnit, target logentry.LSN) {
	t.Helper()
	<-sh.machine.Views().Wait(target)
	applied, err := sh.machine.Views().Applied()
	if err != nil || applied < target {
		t.Fatalf("shard %q applied %d, want >= %d", sh.id, applied, target)
	}
}

// waitTestShardCatalogApplied waits until sh has applied its latest
// committed or appended catalog LSN.
func waitTestShardCatalogApplied(t *testing.T, sh *shardUnit) {
	t.Helper()
	target := sh.log.CommittedLSN()
	if adj := sh.currentAdj(); adj != nil {
		target = max(target, adj.CatalogLSN())
	}
	waitTestShardApplied(t, sh, target)
}

// isClosed reports whether ch is closed, without a wait.
func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// readState reads the last state of sh with read.
func readState[T any](t *testing.T, sh *shardUnit, read func(v *statemachine.View) (T, error)) T {
	t.Helper()
	v, err := sh.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	got, err := read(v)
	err = errors.Join(err, v.Close())
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// fixedClock is a clock that stays at one time, the base of a Virtual clock.
type fixedClock struct{ at time.Time }

func (c fixedClock) Now() time.Time { return c.at }

// testHalter returns a Halter whose exit function records the codes instead
// of ending the process, the buffer of its lines, and the codes.
func testHalter() (*halt.Halter, *bytes.Buffer, *[]int) {
	var buf bytes.Buffer
	var codes []int
	return halt.New(logging.New(&buf, slog.LevelInfo), func(code int) { codes = append(codes, code) }), &buf, &codes
}

// A close with a checkpoint makes the checkpoint of the State Machine at the
// last committed entry, and passes it to the WAL, which drops the segments
// before it. The next node starts at the checkpoint. A close without a
// checkpoint drops no segment. The data directory holds no checkpoint file
// and no snapshot file in either case: the KV Store is the root of the
// durable state.
func TestCloseMakesACheckpoint(t *testing.T) {
	const n = 20
	for _, checkpoint := range []bool{true, false} {
		t.Run(fmt.Sprintf("checkpoint %t", checkpoint), func(t *testing.T) {
			h, _, _ := testHalter()
			dir := filepath.Join(t.TempDir(), "data")
			// Each segment of the WAL holds one frame.
			opts := Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop, SegmentSize: 1}
			s, err := Open(withExecutor(t, opts))
			if err != nil {
				t.Fatalf("open the node: %v", err)
			}
			entries, _ := sizedEntries(t, n)
			applyEach(t, s, entries)
			before := walFiles(t, filepath.Join(dir, WALDir))
			if len(before) == 0 {
				t.Fatalf("no WAL segments before close")
			}
			if err := s.Close(t.Context(), checkpoint); err != nil {
				t.Fatalf("close the node: %v", err)
			}
			checkFiles(t, dir)
			after := walFiles(t, filepath.Join(dir, WALDir))
			if dropped := len(after) > 0 && after[0] > before[0]; dropped != checkpoint {
				t.Errorf("the WAL segments after close are %v (before: %v), want older segments dropped: %t", after, before, checkpoint)
			}

			s, err = Open(withExecutor(t, opts))
			if err != nil {
				t.Fatalf("open the node again: %v", err)
			}
			if checkpoint && s.global.saved != n {
				t.Errorf("the next node starts at LSN %d, want the checkpoint at LSN %d", s.global.saved, n)
			}
			more, _ := sizedEntries(t, n+1)
			applyEach(t, s, more[n:])
			if err := s.Close(t.Context(), checkpoint); err != nil {
				t.Fatalf("close the node again: %v", err)
			}
			checkFiles(t, dir)
			m, err := statemachine.Open(vfs.OS{}, ShardDir(dir, DefaultShardID), statemachine.Options{Tables: kv.Options{Clock: clock.Real{}}})
			if err != nil {
				t.Fatalf("open the state machine: %v", err)
			}
			defer func() {
				if err := m.Close(); err != nil {
					t.Errorf("close the state machine: %v", err)
				}
			}()
			if checkpoint && m.AppliedLSN() != n+1 {
				t.Errorf("the state machine starts at LSN %d, want the checkpoint at LSN %d", m.AppliedLSN(), n+1)
			}
		})
	}
}

// checkFiles fails the test when the data directory dir holds another file
// than the segments and the lock of the WAL, and the directories of the KV
// Store, the Stream Store, and the Columnar Store.
func checkFiles(t *testing.T, dir string) {
	t.Helper()
	wal, err := os.ReadDir(filepath.Join(dir, WALDir))
	if err != nil {
		t.Fatalf("list the WAL directory: %v", err)
	}
	for _, e := range wal {
		if e.Name() != "LOCK" && !strings.HasSuffix(e.Name(), ".wal") {
			t.Errorf("the WAL directory holds %s, which is neither a segment nor the lock", e.Name())
		}
	}
	for _, id := range AllShardIDs() {
		state, err := os.ReadDir(ShardDir(dir, id))
		if err != nil {
			t.Fatalf("list shard %q directory: %v", id, err)
		}
		var names []string
		for _, e := range state {
			names = append(names, e.Name())
		}
		want := []string{"columnar", "kv", "streams"}
		if id == shardmap.MetaID {
			want = []string{"kv"}
		}
		if !slices.Equal(names, want) {
			t.Errorf("shard %q directory holds %v, want %v", id, names, want)
		}
	}
}

// sizedEntries returns n entries of the same size, each with one put, and
// that size.
func sizedEntries(t *testing.T, n int) ([][]byte, int64) {
	t.Helper()
	out := make([][]byte, n)
	for i := range n {
		data, err := logentry.EncodeEntry(logentry.Entry{
			LeaderTime: time.Unix(int64(1_700_000_000+i), 0),
			Mutations:  []logentry.Mutation{logentry.TablePut{Key: fmt.Appendf(nil, "k%03d", i), Value: bytes.Repeat([]byte("v"), 100)}},
		})
		if err != nil {
			t.Fatalf("encode entry %d: %v", i, err)
		}
		if i > 0 && len(data) != len(out[0]) {
			t.Fatalf("entry %d has %d bytes, and entry 0 has %d", i, len(data), len(out[0]))
		}
		out[i] = data
	}
	return out, int64(len(out[0]))
}

// applyEach appends each entry to the node s, and waits until the State
// Machine applied it, before it appends the next one. So the WAL writes each
// entry in a frame of its own.
func applyEach(t *testing.T, s *Node, entries [][]byte) {
	t.Helper()
	for _, data := range entries {
		ticket := journaltest.MustAppend(t, t.Context(), s.global.log, data)
		if err := s.global.log.WaitCommitted(t.Context(), ticket); err != nil {
			t.Fatalf("wait for the commit of LSN %d: %v", ticket.LSN(), err)
		}
		<-s.global.machine.Views().Wait(ticket.LSN())
	}
}

// walFiles returns the sequence numbers of the segments in the WAL directory
// dir, in ascending order.
func walFiles(t *testing.T, dir string) []uint64 {
	t.Helper()
	names, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("list the WAL directory: %v", err)
	}
	var seqs []uint64
	for _, e := range names {
		if digits, ok := strings.CutSuffix(e.Name(), ".wal"); ok {
			n, err := strconv.ParseUint(digits, 10, 64)
			if err != nil {
				t.Fatalf("the WAL segment %s has no sequence number in its name: %v", e.Name(), err)
			}
			seqs = append(seqs, n)
		}
	}
	return seqs
}

// While the node runs, its background task makes a checkpoint when the
// entries that the State Machine applied after the last one reach the set
// amount, and the WAL drops
// the segments whose entries are all in the checkpoint. The amount then
// counts again from zero. The next node starts at the last checkpoint, and
// has every entry.
func TestTheNodeMakesACheckpointAfterTheSetAmountOfEntries(t *testing.T) {
	h, _, codes := testHalter()
	dir := filepath.Join(t.TempDir(), "data")
	entries, size := sizedEntries(t, 10)
	// Each entry is a frame (+36 bytes header), and each frame starts a new segment.
	// The fourth entry reaches the amount, and so does the eighth.
	s, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop, CheckpointAmount: 4 * (size + 36), SegmentSize: 1}))
	if err != nil {
		t.Fatalf("open the storage: %v", err)
	}
	applyEach(t, s, entries[:3])
	s.o.Executor.RunUntilQuiet()
	before := walFiles(t, filepath.Join(dir, WALDir))
	if len(before) != 3 {
		t.Errorf("the WAL has %d segments %v after 3 entries, under the amount of 4 entries, want 3", len(before), before)
	}
	applyEach(t, s, entries[3:4])
	s.o.Executor.RunUntilQuiet()
	after4 := walFiles(t, filepath.Join(dir, WALDir))
	if len(after4) == 0 || after4[0] <= before[len(before)-1] {
		t.Errorf("the WAL segments are %v after the checkpoint at LSN 4 (before: %v), want segments up to LSN 4 dropped", after4, before)
	}
	applyEach(t, s, entries[4:7])
	s.o.Executor.RunUntilQuiet()
	applyEach(t, s, entries[7:8])
	s.o.Executor.RunUntilQuiet()
	applyEach(t, s, entries[8:9])
	if err := s.Close(t.Context(), false); err != nil {
		t.Fatalf("close the storage: %v", err)
	}
	if s.global.saved != 8 {
		t.Errorf("the last checkpoint is at LSN %d, want LSN 8", s.global.saved)
	}
	if after8 := walFiles(t, filepath.Join(dir, WALDir)); len(after8) == 0 || after8[0] <= after4[0] {
		t.Errorf("the WAL segments are %v after the checkpoint at LSN 8 (after4: %v), want segments up to LSN 8 dropped", after8, after4)
	}

	s, err = Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop, CheckpointAmount: 4 * (size + 36), SegmentSize: 1}))
	if err != nil {
		t.Fatalf("open the storage again: %v", err)
	}
	applyEach(t, s, entries[9:])
	got, err := s.global.machine.Digest()
	if err != nil {
		t.Fatalf("digest of the state: %v", err)
	}
	if want := digestOf(t, entries); got != want {
		t.Errorf("the state after the restart has the digest %s, want %s", got, want)
	}
	if err := s.Close(t.Context(), true); err != nil {
		t.Fatalf("close the storage again: %v", err)
	}
	if len(*codes) != 0 {
		t.Errorf("the process stopped with the exit codes %v", *codes)
	}
}

// digestOf returns the state digest of a State Machine that applied the
// entries from the empty state.
func digestOf(t *testing.T, entries [][]byte) statemachine.Digest {
	t.Helper()
	m, err := statemachine.Open(vfs.NewMem(), string(DefaultShardID), statemachine.Options{Tables: kv.Options{Clock: clock.Real{}}})
	if err != nil {
		t.Fatalf("open a state machine in memory: %v", err)
	}
	for i, data := range entries {
		if err := m.Apply(logentry.LSN(i+1), data); err != nil {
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

// With InMemory, the node makes the checkpoints too, and the Journal in
// memory drops the entries up to each one.
func TestTheNodeInMemoryMakesACheckpointAfterTheSetAmountOfEntries(t *testing.T) {
	h, _, codes := testHalter()
	entries, size := sizedEntries(t, 6)
	s, err := Open(withExecutor(t, Options{InMemory: true, Clock: clock.Real{}, Stop: h.Stop, CheckpointAmount: 4 * size}))
	if err != nil {
		t.Fatalf("open the storage: %v", err)
	}
	applyEach(t, s, entries[:3])
	s.o.Executor.RunUntilQuiet()
	applyEach(t, s, entries[3:4])
	s.o.Executor.RunUntilQuiet()
	applyEach(t, s, entries[4:])
	got, err := s.global.machine.Digest()
	if err != nil {
		t.Fatalf("digest of the state: %v", err)
	}
	if err := s.Close(t.Context(), true); err != nil {
		t.Fatalf("close the storage: %v", err)
	}
	if s.global.saved != 4 {
		t.Errorf("the last checkpoint is at LSN %d, want LSN 4", s.global.saved)
	}
	if want := digestOf(t, entries); got != want {
		t.Errorf("the state has the digest %s, want %s", got, want)
	}
	if len(*codes) != 0 {
		t.Errorf("the process stopped with the exit codes %v", *codes)
	}
}

// Apply samples pending WAL bytes before the State Machine wakes view waiters.
// An entry committed after Views().Wait returns does not trigger a checkpoint
// at the previous LSN.
// When the removal of the expired records of the idempotency keys meets
// committed data that it cannot read correctly, a record that does not
// decode, the node stops the process through the stop function.
func TestTheNodeStopsWhenTheRemovalOfTheRecordsFails(t *testing.T) {
	stops := make(chan error, 1)
	stop := func(_ context.Context, err error) error {
		stops <- err
		return err
	}
	s, err := Open(withExecutor(t, Options{InMemory: true, Clock: clock.Real{}, Stop: stop}))
	if err != nil {
		t.Fatalf("open the node: %v", err)
	}
	prefix, err := keyspace.IdempotencyKeyPrefix(keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	data, err := logentry.EncodeEntry(logentry.Entry{LeaderTime: time.Unix(1, 0), Mutations: []logentry.Mutation{logentry.TablePut{Key: append(prefix, 'k'), Value: []byte{1}}}})
	if err != nil {
		t.Fatal(err)
	}
	ticket := journaltest.MustAppend(t, t.Context(), s.global.log, data)
	if err := s.global.log.WaitCommitted(t.Context(), ticket); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Lead(t.Context()); err != nil {
		t.Fatalf("lead: %v", err)
	}
	s.o.Executor.RunUntilQuiet()
	if len(stops) == 0 {
		t.Fatal("the node did not stop after the removal of the records ran")
	}
	if err := <-stops; err == nil || !strings.Contains(err.Error(), "idempotency key") {
		t.Errorf("the node stopped with %v, want the failure to decode the record", err)
	}
	if err := s.Close(t.Context(), false); err != nil {
		t.Errorf("close: %v", err)
	}
}

func TestPendingBytesTracksUncheckpointedWALAndResetsAtCheckpoint(t *testing.T) {
	entries, size := sizedEntries(t, 5)
	for _, inMem := range []bool{false, true} {
		name := "disk"
		if inMem {
			name = "in-memory"
		}
		t.Run(name, func(t *testing.T) {
			h, _, codes := testHalter()
			opts := Options{InMemory: inMem, Clock: clock.Real{}, Stop: h.Stop, CheckpointAmount: 4 * size}
			if !inMem {
				opts.FS = vfs.OS{}
				opts.Dir = filepath.Join(t.TempDir(), "data")
			}
			s, err := Open(withExecutor(t, opts))
			if err != nil {
				t.Fatalf("open the node: %v", err)
			}
			if got := s.checkpointer.Pending(); got != 0 {
				t.Fatalf("initial pending() = %d, want 0", got)
			}
			applyEach(t, s, entries[:3])
			s.o.Executor.RunUntilQuiet()
			after3 := s.checkpointer.Pending()
			if after3 <= 0 {
				t.Fatalf("pending() after 3 entries = %d, want > 0", after3)
			}
			// The apply of entry 4 wakes the task of the checkpoint, so the
			// executor is quiet after the checkpoint.
			applyEach(t, s, entries[3:4])
			s.o.Executor.RunUntilQuiet()
			s.global.applyMu.Lock()
			saved := s.global.saved
			s.global.applyMu.Unlock()
			if saved != 4 {
				t.Fatalf("saved after entry 4 = %d, want 4", saved)
			}
			if got := s.checkpointer.Pending(); got != 0 {
				t.Fatalf("pending() after checkpoint at entry 4 = %d, want 0", got)
			}
			applyEach(t, s, entries[4:5])
			if got := s.checkpointer.Pending(); got <= 0 || got >= after3 {
				t.Fatalf("pending() after entry 5 = %d (after 3 = %d), want in (0, %d)", got, after3, after3)
			}
			if err := s.Close(t.Context(), true); err != nil {
				t.Fatalf("close the node: %v", err)
			}
			if !inMem {
				if got := s.checkpointer.Pending(); got != 0 {
					t.Fatalf("pending() after Close(..., true) = %d, want 0", got)
				}
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected exit codes %v", *codes)
			}
		})
	}
}

// paramsOf returns the named parameters of a request that sends the values
// vs as $p1, $p2, and so on: NULL for a NULL value.
func paramsOf(vs ...types.Value) queryprocessor.ParamMap {
	m := make(queryprocessor.ParamMap, len(vs))
	for i, v := range vs {
		slot := bind.ParamSlot{State: bind.ParamValue, Value: v}
		if v.IsNull() {
			slot.State = bind.ParamNull
		}
		m["p"+strconv.Itoa(i+1)] = slot
	}
	return m
}

// executeTx runs steps in l as ExecuteTx does, and as ExecuteCatalogTx does
// when tn is the zero ID and the first step is a statement that
// ExecuteCatalogTx sends, such as DDL.
func executeTx(l *queryprocessor.Processor, ctx context.Context, tn tenant.Key, steps []queryprocessor.Step, fit func([]exec.Result) error, key *queryprocessor.Idempotency) ([]exec.Result, error) {
	if _, ok := tn.Get(); !ok && len(steps) > 0 {
		if p, err := syntax.Parse(steps[0].SQL); err == nil && p.Statement.Kind().Class().Sends(statements.RpcExecuteCatalogTx) {
			res, _, err := l.ExecuteCatalogTx(ctx, steps, fit, key)
			return res, err
		}
	}
	return l.ExecuteTx(ctx, tn, steps, fit, key)
}

func TestOpenShardLogsCleanupNoNilWrap(t *testing.T) {
	ex := backgroundtest.New(t, clock.Real{})
	pool := kv.NewPool(kv.PoolOptions{})
	t.Cleanup(func() {
		if err := pool.Close(); err != nil {
			t.Errorf("close pool: %v", err)
		}
	})
	colCache := columnar.NewChunkCache(0)
	stop := func(error) {}
	shardIDs := []ids.ShardID{shardmap.MetaID, shardmap.GlobalID}
	machines := make([]*statemachine.Machine, len(shardIDs))
	for i, id := range shardIDs {
		m, err := statemachine.Open(vfs.NewMem(), string(id), statemachine.Options{
			Tables:      kv.Options{OnBroken: stop, Clock: clock.Real{}, Pool: pool, Executor: ex},
			Streams:     stream.Options{OnBroken: stop, Files: pool.Files()},
			Columnar:    columnar.Options{Cache: colCache, OnCorrupt: stop, OnFatalIO: stop, Files: pool.Files()},
			CatalogOnly: id == shardmap.MetaID,
		})
		if err != nil {
			for _, prev := range machines[:i] {
				_ = prev.Close()
			}
			t.Fatalf("open machine %q: %v", id, err)
		}
		machines[i] = m
	}

	c := mem.NewCluster(gate.New(gate.Config{}))
	t.Cleanup(func() {
		if err := c.Close(); err != nil {
			t.Errorf("close cluster: %v", err)
		}
	})
	var openedMeta journal.Log
	sentinel := errors.New("shard log boom")
	logs, err := openShardLogs(shardIDs, nil, func(id ids.ShardID) (journal.Log, error) {
		if id == shardmap.MetaID {
			sl, serr := c.Shard(id)
			openedMeta = sl
			return sl, serr
		}
		return nil, sentinel
	}, machines)
	if logs != nil {
		t.Fatalf("openShardLogs returned logs %v on error, want nil", logs)
	}
	if !errors.Is(err, sentinel) {
		t.Fatalf("openShardLogs err = %v, want %v", err, sentinel)
	}
	if strings.Contains(err.Error(), "%!w(<nil>)") {
		t.Fatalf("openShardLogs err contains nil wrap: %q", err.Error())
	}
	if openedMeta == nil {
		t.Fatal("meta shard log was not opened")
	}
	if _, aerr := openedMeta.Append(t.Context(), []byte("x")); !errors.Is(aerr, journal.ErrClosed) {
		t.Fatalf("Append to cleaned-up meta log = %v, want ErrClosed", aerr)
	}
}

func TestNodeAppendIncrementsWALGate(t *testing.T) {
	for _, tc := range []struct {
		name     string
		inMemory bool
	}{
		{name: "disk", inMemory: false},
		{name: "in_memory", inMemory: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, _, _ := testHalter()
			opts := Options{
				FS:       vfs.OS{},
				Dir:      filepath.Join(t.TempDir(), "data"),
				Clock:    clock.Real{},
				Stop:     h.Stop,
				InMemory: tc.inMemory,
			}
			if tc.inMemory {
				opts.FS = nil
				opts.Dir = ""
			}
			n, err := Open(withExecutor(t, opts))
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			t.Cleanup(func() {
				if err := n.Close(t.Context(), false); err != nil {
					t.Errorf("Close: %v", err)
				}
			})
			if n.walGate == nil {
				t.Fatal("walGate is nil")
			}
			before := n.walGate.WALBytes()
			data, err := logentry.EncodeEntry(logentry.Entry{
				LeaderTime: time.Unix(1, 0),
				Mutations:  []logentry.Mutation{logentry.TablePut{Key: []byte("gate-k"), Value: []byte("gate-v")}},
			})
			if err != nil {
				t.Fatalf("EncodeEntry: %v", err)
			}
			tk := journaltest.MustAppend(t, t.Context(), n.global.log, data)
			want := before + gate.EntryBytes(data)
			if got := n.walGate.WALBytes(); got != want {
				t.Fatalf("walGate.WALBytes() after Append = %d, want %d (before=%d entry=%d)", got, want, before, gate.EntryBytes(data))
			}
			if err := n.global.log.WaitCommitted(t.Context(), tk); err != nil {
				t.Fatalf("WaitCommitted: %v", err)
			}
		})
	}
}
