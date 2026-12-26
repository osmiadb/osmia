//go:build osmiatest

package stream

import (
	"bytes"
	"sync/atomic"
	"testing"
	"testing/synctest"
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
	if s.meta.streams[1].segments[1].sealed {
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
		if s.meta.streams[1].segments[0].sealed {
			t.Fatal("tail sealed before 12h")
		}
		now.Store(int64(TailRotateAge))
		if res, err := s.Maintain(2, 3); err != nil || !res.DidWork {
			t.Fatalf("at 12h Maintain = (%+v, %v), want work", res, err)
		}
		if !s.meta.streams[1].segments[0].sealed {
			t.Fatal("tail did not seal at 12h")
		}
		if err := s.Append(1, 5, [][]byte{keep}); err != nil {
			t.Fatal(err)
		}
		if len(s.meta.streams[1].segments) != 2 {
			t.Fatalf("segments after append past sealed tail = %d, want 2", len(s.meta.streams[1].segments))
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
		seg0 := s.meta.streams[1].segments[0]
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
	if len(s.meta.streams[1].segments) != 1 {
		t.Fatal("with defect on, tail segment was removed")
	}
	testport.SetDefect(testport.StreamKeepsPurgedTail, false)
	if res, err := s.Maintain(2, 3); err != nil || !res.DidWork {
		t.Fatalf("with defect off, Maintain = (%+v, %v), want work", res, err)
	}
	if len(s.meta.streams[1].segments) != 0 {
		t.Fatalf("remaining segments = %d, want 0", len(s.meta.streams[1].segments))
	}
}

func TestRewriteGateSerializesConcurrentStores(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := NewRewriteGate()
		var now atomic.Int64
		var entered atomic.Int32
		firstEntered := make(chan struct{})
		releaseFirst := make(chan struct{})
		secondEntered := make(chan struct{})
		SetStepHook(func(_, kind string) {
			if kind != "compact" {
				return
			}
			if entered.Add(1) == 1 {
				close(firstEntered)
				<-releaseFirst
				return
			}
			close(secondEntered)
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
		w := testworkers.Start(2, func(i int) error {
			_, err := stores[i].Maintain(2, 3)
			return err
		})
		<-firstEntered
		synctest.Wait()
		select {
		case <-secondEntered:
			close(releaseFirst)
			_ = w.Wait()
			t.Fatal("second store entered compact step while first held RewriteGate")
		default:
		}
		close(releaseFirst)
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		if got := entered.Load(); got != 2 {
			t.Fatalf("compact step count = %d, want 2", got)
		}
	})
}

func TestStampEmissionPreservesOrderWithConcurrentDelete(t *testing.T) {
	var now atomic.Int64
	tracked := map[ids.StreamPos]time.Duration{}
	fsys := vfs.NewMem()
	s, err := Open(fsys, "streams", nil, Options{
		SegmentSize: 1024,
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

	if err := s.Append(1, 0, [][]byte{[]byte("a"), []byte("b"), []byte("c"), []byte("d")}); err != nil {
		t.Fatal(err)
	}
	if err := s.Delete(1, 2, false, true, []logentry.StreamPosRange{{Start: 0, End: 1}}); err != nil {
		t.Fatal(err)
	}
	if err := s.Sync(); err != nil {
		t.Fatal(err)
	}

	// Pause Maintain's install right after unlocking s.mu and before draining
	// its clear stamp, then run a newer Delete(Erase) that re-stamps seg 0.
	const newStamp = EraseRewriteAge + 5*time.Minute
	var hooked atomic.Bool
	var delErr error
	SetStampBeforeDrainHook(func(stamps []SegStamp) {
		if len(stamps) != 1 || stamps[0].DeletedAt.IsSome() || !hooked.CompareAndSwap(false, true) {
			return
		}
		now.Store(int64(newStamp))
		delErr = s.Delete(1, 3, false, true, []logentry.StreamPosRange{{Start: 1, End: 2}})
	})
	t.Cleanup(func() { SetStampBeforeDrainHook(nil) })

	now.Store(int64(EraseRewriteAge))
	if res, err := s.Maintain(2, 3); err != nil || !res.DidWork {
		t.Fatalf("Maintain = (%+v, %v), want work", res, err)
	}
	if !hooked.Load() {
		t.Fatal("stamp-before-drain hook did not fire for install clear")
	}
	if delErr != nil {
		t.Fatalf("concurrent Delete(Erase): %v", delErr)
	}
	got, ok := tracked[0]
	if !ok || got != newStamp {
		t.Fatalf("tracked[0] = (%s, %t), want (%s, true)", got, ok, newStamp)
	}
	stamps := s.DeletedStamps()
	if len(stamps) != 1 || stamps[0].DeletedAt != opt.Some(newStamp) {
		t.Fatalf("Store.DeletedStamps() = %+v, want [pos 0 -> %s]", stamps, newStamp)
	}
}
