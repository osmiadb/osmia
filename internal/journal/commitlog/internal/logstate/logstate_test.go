package logstate

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/commitlog/internal/walformat"
	"github.com/osmiadb/osmia/internal/journal/gate"
)

func newTestState(t *testing.T) (*State, *Shard) {
	t.Helper()
	s := New(Config{
		NextSeq:      2,
		NextShardNum: 1,
		Gate:         gate.New(gate.Config{}),
		Segments: []SegmentInit{
			{
				Meta:   SegmentMeta{Path: "/wal/1", Seq: 1, Start: 32, End: 32},
				Shards: make(map[ShardNum]ShardSpan),
			},
		},
	})
	sh, _, _, err := s.OpenShard("s0", func() {})
	if err != nil {
		t.Fatal(err)
	}
	return s, sh
}

func TestFailRepliesToPendingRotationAndUnblocksWaiters(t *testing.T) {
	s, sh := newTestState(t)
	res := s.Enqueue(sh, make([]byte, 16), 1024)
	enq, ok := res.(Enqueued)
	if !ok || enq.LSN != 1 {
		t.Fatalf("Enqueue = %#v, want Enqueued{LSN: 1}", res)
	}
	step := s.NextWrite(1024)
	rw, ok := step.(RotateAndWriteGroup)
	if !ok || rw.Full {
		t.Fatalf("NextWrite = %#v, want RotateAndWriteGroup{Full: false}", step)
	}
	seq, recs := s.PrepareNewSegment()
	_ = s.InstallSegment(SegmentMeta{Path: "/wal/2", Seq: seq, Start: 32, End: 32}, recs)
	if err := s.RecordCommitted(int64(len(rw.Group.Buf)), rw.Group.Entries, rw.Group.EntryBytes, clock.Mono{}); err != nil {
		t.Fatalf("RecordCommitted: %v", err)
	}

	cutStep := s.RequestCut()
	cpCut, ok := cutStep.(CutPending)
	if !ok {
		t.Fatalf("RequestCut = %T, want CutPending", cutStep)
	}
	rot := cpCut.Rotation

	errBoom := errors.New("boom")
	s.Fail(errBoom)
	if got := rot.Wait(); !errors.Is(got, errBoom) {
		t.Fatalf("rot.Wait() = %v, want %v", got, errBoom)
	}
	if _, ok := s.RequestCut().(CutFailed); !ok {
		t.Fatalf("RequestCut after Fail must return CutFailed")
	}
	if got := s.Enqueue(sh, nil, 1024); got != (EnqueueFailed{Err: errBoom}) {
		t.Fatalf("Enqueue after Fail = %#v, want EnqueueFailed{Err: %v}", got, errBoom)
	}
	if _, ok := s.NextWrite(1024).(StopWrite); !ok {
		t.Fatalf("NextWrite after Fail must return StopWrite")
	}
}

func TestRequestCutNoopOnEmptyActiveAndClosed(t *testing.T) {
	s, _ := newTestState(t)
	if _, ok := s.RequestCut().(CutNoop); !ok {
		t.Fatalf("RequestCut on empty active segment must return CutNoop")
	}
	if _, err := s.BeginClose(); err != nil {
		t.Fatalf("BeginClose: %v", err)
	}
	if _, ok := s.RequestCut().(CutClosed); !ok {
		t.Fatalf("RequestCut after BeginClose must return CutClosed")
	}
}

func TestBeginCloseIsIdempotentAndReturnsStoppers(t *testing.T) {
	s := New(Config{
		NextSeq:      2,
		NextShardNum: 1,
		Gate:         gate.New(gate.Config{}),
		Segments: []SegmentInit{
			{Meta: SegmentMeta{Path: "/wal/1", Seq: 1, Start: 32, End: 32}, Shards: make(map[ShardNum]ShardSpan)},
		},
	})
	stopped := 0
	if _, _, _, err := s.OpenShard("a", func() { stopped++ }); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := s.OpenShard("b", func() { stopped++ }); err != nil {
		t.Fatal(err)
	}
	stoppers, err := s.BeginClose()
	if err != nil {
		t.Fatalf("BeginClose: %v", err)
	}
	for _, stop := range stoppers {
		stop()
	}
	if stopped != 2 {
		t.Fatalf("stopped = %d, want 2", stopped)
	}
	if _, err := s.BeginClose(); !errors.Is(err, journal.ErrClosed) {
		t.Fatalf("second BeginClose = %v, want ErrClosed", err)
	}
	if _, _, _, err := s.OpenShard("c", func() {}); !errors.Is(err, journal.ErrClosed) {
		t.Fatalf("OpenShard after BeginClose = %v, want ErrClosed", err)
	}
}

func TestAdvanceCheckpointNoopVsRotation(t *testing.T) {
	s, sh := newTestState(t)
	if _, ok := s.AdvanceCheckpoint(sh, 1).(CheckpointAfterCommit); !ok {
		t.Fatal("checkpoint past committed must return CheckpointAfterCommit")
	}
	if _, ok := s.AdvanceCheckpoint(sh, 0).(CheckpointNoop); !ok {
		t.Fatal("checkpoint at current floor must return CheckpointNoop")
	}
}

func TestNewPanicsOnNilGate(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("New with nil Gate did not panic")
		}
	}()
	New(Config{NextSeq: 1, NextShardNum: 1})
}

func TestRecordCommittedReturnsErrorWithoutSegments(t *testing.T) {
	s := New(Config{NextSeq: 1, NextShardNum: 1, Gate: gate.New(gate.Config{})})
	if err := s.RecordCommitted(walformat.FrameHeaderSize, nil, 0, clock.Mono{}); err == nil {
		t.Fatal("RecordCommitted on empty segments returned nil error, want non-nil")
	}
}

func TestRecordCommittedRejectsInvalidEntryBytes(t *testing.T) {
	s, sh := newTestState(t)
	if err := s.RecordCommitted(walformat.FrameHeaderSize, nil, -1, clock.Mono{}); err == nil {
		t.Fatal("RecordCommitted with negative entryBytes returned nil, want error")
	}
	if err := s.RecordCommitted(walformat.FrameHeaderSize, nil, 1, clock.Mono{}); err == nil {
		t.Fatal("RecordCommitted with entryBytes > unwrittenEntryBytes (0) returned nil, want error")
	}

	payload := []byte("hello")
	res := s.Enqueue(sh, payload, 1024)
	if _, ok := res.(Enqueued); !ok {
		t.Fatalf("Enqueue = %#v, want Enqueued", res)
	}
	rw, ok := s.NextWrite(1024).(RotateAndWriteGroup)
	if !ok {
		t.Fatalf("NextWrite = %T, want RotateAndWriteGroup", rw)
	}
	if err := s.RecordCommitted(int64(len(rw.Group.Buf)), rw.Group.Entries, rw.Group.EntryBytes+1, clock.Mono{}); err == nil {
		t.Fatal("RecordCommitted with entryBytes exceeding unwrittenEntryBytes returned nil, want error")
	}
	if err := s.RecordCommitted(int64(len(rw.Group.Buf)), rw.Group.Entries, rw.Group.EntryBytes, clock.Mono{}); err != nil {
		t.Fatalf("valid RecordCommitted after rejected calls failed: %v", err)
	}
}

func TestStartRunResultStates(t *testing.T) {
	s, sh := newTestState(t)
	if got := s.StartRun(sh); got != StartRunOK {
		t.Fatalf("first StartRun = %v, want StartRunOK", got)
	}
	if got := s.StartRun(sh); got != StartRunAlreadyRunning {
		t.Fatalf("second StartRun = %v, want StartRunAlreadyRunning", got)
	}
	s.StopRun(sh)
	if got := s.StartRun(sh); got != StartRunOK {
		t.Fatalf("StartRun after StopRun = %v, want StartRunOK", got)
	}
	if _, err := s.BeginClose(); err != nil {
		t.Fatalf("BeginClose: %v", err)
	}
	if got := s.StartRun(sh); got != StartRunClosed {
		t.Fatalf("StartRun after BeginClose = %v, want StartRunClosed", got)
	}
}

func TestNextWriteSealedVariants(t *testing.T) {
	s, sh := newTestState(t)
	// First write for unpersisted shard rotates without Full.
	if res := s.Enqueue(sh, []byte("a"), 1024); !isEnqueued(res) {
		t.Fatalf("Enqueue = %#v, want Enqueued", res)
	}
	rw, ok := s.NextWrite(1024).(RotateAndWriteGroup)
	if !ok || rw.Full {
		t.Fatalf("unpersisted shard NextWrite = %#v, want RotateAndWriteGroup{Full: false}", rw)
	}
	seq, recs := s.PrepareNewSegment()
	_ = s.InstallSegment(SegmentMeta{Path: "/wal/2", Seq: seq, Start: 32, End: 32}, recs)
	if err := s.RecordCommitted(int64(len(rw.Group.Buf)), rw.Group.Entries, rw.Group.EntryBytes, clock.Mono{}); err != nil {
		t.Fatal(err)
	}

	// Next write below segmentSize targets the current segment directly.
	if res := s.Enqueue(sh, []byte("b"), 1024); !isEnqueued(res) {
		t.Fatalf("Enqueue = %#v, want Enqueued", res)
	}
	ws, ok := s.NextWrite(1024).(WriteToSegment)
	if !ok || ws.Seg.Seq != seq {
		t.Fatalf("in-segment NextWrite = %#v, want WriteToSegment for seq %d", ws, seq)
	}
	if err := s.RecordCommitted(int64(len(ws.Group.Buf)), ws.Group.Entries, ws.Group.EntryBytes, clock.Mono{}); err != nil {
		t.Fatal(err)
	}

	// Next write when segment reached segmentSize rotates with Full=true.
	if res := s.Enqueue(sh, []byte("c"), 1024); !isEnqueued(res) {
		t.Fatalf("Enqueue = %#v, want Enqueued", res)
	}
	rf, ok := s.NextWrite(32).(RotateAndWriteGroup)
	if !ok || !rf.Full {
		t.Fatalf("full segment NextWrite = %#v, want RotateAndWriteGroup{Full: true}", rf)
	}
}

func isEnqueued(r EnqueueResult) bool {
	_, ok := r.(Enqueued)
	return ok
}
