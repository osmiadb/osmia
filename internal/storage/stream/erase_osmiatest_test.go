//go:build osmiatest

package stream

import (
	"bytes"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func TestAckHolesNeverTrigger12hOr20hErasure(t *testing.T) {
	var now atomic.Int64
	var stamps []SegStamp
	fsys := vfs.NewMem()
	s, err := Open(fsys, "streams", nil, Options{
		SegmentSize: 32 + 10*18,
		Timeline: LiveTimeline{
			Now: func() time.Duration { return time.Duration(now.Load()) },
			OnSegmentDeleted: func(sid logentry.StreamID, first ids.StreamPos, del opt.Val[time.Duration]) {
				stamps = append(stamps, SegStamp{Stream: sid, First: first, DeletedAt: del})
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })

	evs := make([][]byte, 15)
	for i := range evs {
		evs[i] = []byte("xx")
	}
	if err := s.Append(1, 0, evs); err != nil {
		t.Fatal(err)
	}
	if err := s.Delete(1, 2, false, false, []logentry.StreamPosRange{{Start: 0, End: 2}, {Start: 10, End: 11}}); err != nil {
		t.Fatal(err)
	}
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	before := testport.SceneCount(sceneSegmentErased)
	now.Store(int64(24 * time.Hour))
	res, err := s.Maintain(2, 3)
	if err != nil {
		t.Fatal(err)
	}
	if res.DidWork || res.NextAfter.IsSome() || len(stamps) != 0 {
		t.Fatalf("ACK holes triggered erasure: res=%+v stamps=%+v", res, stamps)
	}
	if s.streams[1].segments[1].sealed {
		t.Fatal("ACK hole sealed tail segment")
	}
	if got := testport.SceneCount(sceneSegmentErased) - before; got != 0 {
		t.Fatalf("stream_segment_erased = %d, want 0", got)
	}
}

func TestTail12hRotationMixed20hRewriteAndDefect(t *testing.T) {
	t.Run("mixed_tail_rotates_at_12h_and_rewrites_at_20h", func(t *testing.T) {
		var now atomic.Int64
		tracked := map[ids.StreamPos]time.Duration{}
		fsys := vfs.NewMem()
		const segSize = int64(32 + 10*24)
		s, err := Open(fsys, "streams", nil, Options{
			SegmentSize: segSize,
			Timeline: LiveTimeline{
				Now: func() time.Duration { return time.Duration(now.Load()) },
				OnSegmentDeleted: func(_ logentry.StreamID, first ids.StreamPos, del opt.Val[time.Duration]) {
					if d, ok := del.Get(); ok {
						tracked[first] = d
					} else {
						delete(tracked, first)
					}
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })

		canary := []byte("CANARY!!")
		keep := []byte("KEEP!!!!")
		if err := s.Append(1, 0, [][]byte{canary, keep, keep, keep, keep}); err != nil {
			t.Fatal(err)
		}
		if err := s.Delete(1, 2, false, true, []logentry.StreamPosRange{{Start: 0, End: 1}}); err != nil {
			t.Fatal(err)
		}
		if err := s.Sync(); err != nil {
			t.Fatal(err)
		}
		if _, ok := tracked[0]; !ok {
			t.Fatal("expected segment 0 stamped on Erase=true")
		}
		now.Store(int64(TailRotateAge - time.Second))
		if res, err := s.Maintain(2, 3); err != nil || res.DidWork {
			t.Fatalf("before 12h Maintain = (%+v, %v), want no work", res, err)
		}
		if s.streams[1].segments[0].sealed {
			t.Fatal("tail sealed before 12h")
		}
		now.Store(int64(TailRotateAge))
		if res, err := s.Maintain(2, 3); err != nil || !res.DidWork {
			t.Fatalf("at 12h Maintain = (%+v, %v), want work", res, err)
		}
		if !s.streams[1].segments[0].sealed {
			t.Fatal("tail did not seal at 12h")
		}
		if err := s.Append(1, 5, [][]byte{keep}); err != nil {
			t.Fatal(err)
		}
		if len(s.streams[1].segments) != 2 {
			t.Fatalf("segments after append past sealed tail = %d, want 2", len(s.streams[1].segments))
		}
		now.Store(int64(EraseRewriteAge - time.Second))
		if res, err := s.Maintain(2, 3); err != nil || res.DidWork {
			t.Fatalf("before 20h Maintain = (%+v, %v), want no work", res, err)
		}
		erasedBefore := testport.SceneCount(sceneSegmentErased)
		now.Store(int64(EraseRewriteAge))
		if res, err := s.Maintain(2, 3); err != nil || !res.DidWork {
			t.Fatalf("at 20h Maintain = (%+v, %v), want work", res, err)
		}
		if got := testport.SceneCount(sceneSegmentErased) - erasedBefore; got != 1 {
			t.Fatalf("stream_segment_erased = %d, want 1", got)
		}
		seg0 := s.streams[1].segments[0]
		if seg0.file.gen != 1 || seg0.prev != nil {
			t.Fatalf("after 20h Maintain seg0 gen=%d prev=%v, want gen=1 prev=nil", seg0.file.gen, seg0.prev)
		}
		if _, ok := tracked[0]; ok {
			t.Fatal("expected segment 0 stamp cleared after rewrite")
		}
		data, err := vfs.ReadFile(fsys, seg0.file.path)
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(data, canary) {
			t.Fatal("canary bytes remain in rewritten segment")
		}
		if !bytes.Contains(data, keep) {
			t.Fatal("live bytes missing from rewritten segment")
		}
	})
}

func TestAllDeletedTailUnlinksAt12hAndDefectBlocks(t *testing.T) {
	var now atomic.Int64
	fsys := vfs.NewMem()
	s, err := Open(fsys, "streams", nil, Options{
		SegmentSize: 1024,
		Timeline: LiveTimeline{
			Now: func() time.Duration { return time.Duration(now.Load()) },
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Append(1, 0, [][]byte{[]byte("ALLDEAD!")}); err != nil {
		t.Fatal(err)
	}
	if err := s.Delete(1, 2, false, true, []logentry.StreamPosRange{{Start: 0, End: 1}}); err != nil {
		t.Fatal(err)
	}
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	testport.SetDefect(testport.StreamKeepsPurgedTail, true)
	now.Store(int64(24 * time.Hour))
	if res, err := s.Maintain(2, 3); err != nil || res.DidWork {
		t.Fatalf("with defect on, Maintain = (%+v, %v), want no work", res, err)
	}
	if len(s.streams[1].segments) != 1 {
		t.Fatal("with defect on, tail segment was removed")
	}
	testport.SetDefect(testport.StreamKeepsPurgedTail, false)
	if res, err := s.Maintain(2, 3); err != nil || !res.DidWork {
		t.Fatalf("with defect off, Maintain = (%+v, %v), want work", res, err)
	}
	if len(s.streams[1].segments) != 0 {
		t.Fatalf("remaining segments = %d, want 0", len(s.streams[1].segments))
	}
}

func TestRewriteGateSerializesConcurrentStores(t *testing.T) {
	gate := NewRewriteGate()
	var now atomic.Int64
	var active, peak atomic.Int32
	SetStepHook(func(_, kind string) {
		if kind != "compact" {
			return
		}
		cur := active.Add(1)
		for {
			p := peak.Load()
			if cur <= p || peak.CompareAndSwap(p, cur) {
				break
			}
		}
		active.Add(-1)
	})
	t.Cleanup(func() { SetStepHook(nil) })

	stores := make([]*Store, 2)
	for i := range stores {
		fsys := vfs.NewMem()
		s, err := Open(fsys, "streams", nil, Options{
			SegmentSize: 1024,
			Timeline:    LiveTimeline{Now: func() time.Duration { return time.Duration(now.Load()) }, Gate: gate},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		if err := s.Append(1, 0, [][]byte{[]byte("x"), []byte("y"), []byte("z")}); err != nil {
			t.Fatal(err)
		}
		if err := s.Delete(1, 2, false, true, []logentry.StreamPosRange{{Start: 0, End: 1}}); err != nil {
			t.Fatal(err)
		}
		if err := s.Sync(); err != nil {
			t.Fatal(err)
		}
		stores[i] = s
	}
	now.Store(int64(EraseRewriteAge))
	if err := testworkers.EachOn(2, 2, func(i int) error {
		_, err := stores[i].Maintain(2, 3)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if got := peak.Load(); got != 1 {
		t.Fatalf("peak concurrent compact steps under RewriteGate = %d, want 1", got)
	}
}
