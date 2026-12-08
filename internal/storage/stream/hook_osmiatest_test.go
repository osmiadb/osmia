//go:build osmiatest

package stream_test

import (
	"errors"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/stream"
)

func TestOnBrokenAndBreakHookBlockMutations(t *testing.T) {
	cases := []struct {
		name string
		run  func(t *testing.T, fsys vfs.FS, s *stream.Store, trigger func()) error
		mark error
	}{
		{
			name: "append write failure",
			mark: diskerr.ErrWriteFailed,
			run: func(_ *testing.T, _ vfs.FS, s *stream.Store, trigger func()) error {
				trigger()
				return s.Append(1, 0, events("e0"))
			},
		},
		{
			name: "compaction write failure",
			mark: diskerr.ErrWriteFailed,
			run: func(t *testing.T, _ vfs.FS, s *stream.Store, trigger func()) error {
				mustAppend(t, s, 1, 0, evs(0, 12)...)
				del(t, s, 1, 4, logentry.StreamPosRange{Start: 0, End: 7})
				if err := s.Sync(); err != nil {
					t.Fatalf("Sync: %v", err)
				}
				trigger()
				return s.Reclaim(4, noView)
			},
		},
		{
			name: "compaction read corruption",
			mark: diskerr.ErrDataCorrupted,
			run: func(t *testing.T, fsys vfs.FS, s *stream.Store, trigger func()) error {
				mustAppend(t, s, 1, 0, evs(0, 12)...)
				del(t, s, 1, 4, logentry.StreamPosRange{Start: 0, End: 7})
				if err := s.Sync(); err != nil {
					t.Fatalf("Sync: %v", err)
				}
				writeAt(t, fsys, filepath.Join(streamDir(1), segmentName(0)), []byte("X"), firstEvent)
				trigger()
				return s.Reclaim(4, noView)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var failWrites atomic.Bool
			var broke atomic.Bool
			var mutationsAfterBreak []string
			mem := vfs.NewMem()
			fsys := vfs.NewFault(mem, func(class vfs.Class, path string) error {
				if broke.Load() && (class == vfs.ClassWrite || class == vfs.ClassSync) {
					mutationsAfterBreak = append(mutationsAfterBreak, string(class)+":"+path)
				}
				if failWrites.Load() && errors.Is(tc.mark, diskerr.ErrWriteFailed) && class == vfs.ClassWrite {
					return errDisk
				}
				return nil
			})

			var hookErrs []error
			stream.SetBreakHook(func(err error) {
				broke.Store(true)
				hookErrs = append(hookErrs, err)
			})
			defer stream.SetBreakHook(nil)

			var onBrokenErrs []error
			opts := ten
			opts.OnBroken = func(err error) { onBrokenErrs = append(onBrokenErrs, err) }
			s, err := stream.Open(fsys, "streams", nil, opts)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			defer func() { _ = s.Close() }()

			err = tc.run(t, mem, s, func() { failWrites.Store(true) })
			if !errors.Is(err, tc.mark) {
				t.Fatalf("operation returned %v, want mark %v", err, tc.mark)
			}
			failWrites.Store(false)

			// Further operations must fail with the same error and perform no disk mutation.
			if aerr := s.Append(1, s.Len(1), events("after")); !errors.Is(aerr, tc.mark) {
				t.Errorf("Append after break returned %v, want %v", aerr, tc.mark)
			}
			if serr := s.Sync(); !errors.Is(serr, tc.mark) {
				t.Errorf("Sync after break returned %v, want %v", serr, tc.mark)
			}
			if rerr := s.Reclaim(now, noView); !errors.Is(rerr, tc.mark) {
				t.Errorf("Reclaim after break returned %v, want %v", rerr, tc.mark)
			}
			if len(hookErrs) != 1 || !errors.Is(hookErrs[0], tc.mark) {
				t.Errorf("break hook got %v, want 1 error with %v", hookErrs, tc.mark)
			}
			if len(onBrokenErrs) != 1 || !errors.Is(onBrokenErrs[0], tc.mark) {
				t.Errorf("OnBroken got %v, want 1 error with %v", onBrokenErrs, tc.mark)
			}
			if len(mutationsAfterBreak) != 0 {
				t.Errorf("disk mutations occurred after break: %v", mutationsAfterBreak)
			}
		})
	}
}

func TestStepHookRunsBeforeCompactionTempCreate(t *testing.T) {
	mem := vfs.NewMem()
	var eventsLog []string
	var hookedPath string
	var hookedKind string
	stream.SetStepHook(func(path, kind string) {
		hookedPath = path
		hookedKind = kind
		eventsLog = append(eventsLog, "hook:"+path)
	})
	defer stream.SetStepHook(nil)

	fsys := vfs.NewFault(mem, func(class vfs.Class, path string) error {
		if class == vfs.ClassWrite && strings.HasSuffix(path, ".tmp") {
			eventsLog = append(eventsLog, "write:"+path)
		}
		return nil
	})
	s := open(t, fsys, ten, nil)
	mustAppend(t, s, 1, 0, evs(0, 12)...)
	del(t, s, 1, 4, logentry.StreamPosRange{Start: 0, End: 7})
	if err := s.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	reclaim(t, s, 4, noView)

	if hookedKind != "compact" {
		t.Fatalf("step hook kind = %q, want %q", hookedKind, "compact")
	}
	if !strings.HasSuffix(hookedPath, ".tmp") {
		t.Fatalf("step hook path = %q, want .tmp suffix", hookedPath)
	}
	if len(eventsLog) < 2 || eventsLog[0] != "hook:"+hookedPath || eventsLog[1] != "write:"+hookedPath {
		t.Fatalf("event order = %v, want hook before create/write of %q", eventsLog, hookedPath)
	}
}
