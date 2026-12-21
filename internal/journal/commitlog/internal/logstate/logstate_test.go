package logstate

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
)

func newTestState(t *testing.T) (*State, *Shard) {
	t.Helper()
	s := New(Config{
		NextSeq:      2,
		NextShardNum: 1,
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
	lsn, err := s.Enqueue(sh, 20, 16, 1024, func(buf []byte, _ ShardNum, _ logentry.LSN) []byte {
		return append(buf, make([]byte, 16)...)
	})
	if err != nil || lsn != 1 {
		t.Fatalf("Enqueue = (%d, %v), want (1, nil)", lsn, err)
	}
	step := s.NextWrite(1024)
	wg, ok := step.(WriteGroup)
	if !ok {
		t.Fatalf("NextWrite = %T, want WriteGroup", step)
	}
	s.RecordCommitted(wg.Seg.Seq, int64(len(wg.Group.Buf)), wg.Group.Entries)

	cpStep := s.AdvanceCheckpoint(sh, 1)
	adv, ok := cpStep.(CheckpointAdvanced)
	if !ok {
		t.Fatalf("AdvanceCheckpoint = %T, want CheckpointAdvanced", cpStep)
	}
	rot, ok := adv.Rotation.(PendingRotation)
	if !ok {
		t.Fatalf("Rotation = %T, want PendingRotation", adv.Rotation)
	}

	errBoom := errors.New("boom")
	s.Fail(errBoom)
	if got := rot.Wait(); !errors.Is(got, errBoom) {
		t.Fatalf("rot.Wait() = %v, want %v", got, errBoom)
	}
	if _, err := s.Enqueue(sh, 20, 16, 1024, func(buf []byte, _ ShardNum, _ logentry.LSN) []byte {
		return buf
	}); !errors.Is(err, errBoom) {
		t.Fatalf("Enqueue after Fail = %v, want %v", err, errBoom)
	}
	if _, ok := s.NextWrite(1024).(StopWrite); !ok {
		t.Fatalf("NextWrite after Fail must return StopWrite")
	}
}

func TestBeginCloseIsIdempotentAndReturnsStoppers(t *testing.T) {
	s := New(Config{
		NextSeq:      2,
		NextShardNum: 1,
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
