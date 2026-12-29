package newdir

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

func writeStageDB(t *testing.T, s *Staging, payload string) {
	t.Helper()
	r := s.Root()
	for _, rel := range []string{"shards/meta", "shards/global", "wal"} {
		if err := r.MkdirAll(rel); err != nil {
			t.Fatalf("MkdirAll(%q): %v", rel, err)
		}
	}
	files := map[string]string{
		"shards/meta/data":   "meta:" + payload,
		"shards/global/data": "global:" + payload,
		"wal/seg-1":          "wal:" + payload,
	}
	for rel, body := range files {
		f, err := r.Create(rel)
		if err != nil {
			t.Fatalf("Create(%q): %v", rel, err)
		}
		if _, err := f.Write([]byte(body)); err != nil {
			_ = f.Close()
			t.Fatalf("Write(%q): %v", rel, err)
		}
		if err := errors.Join(f.Sync(), f.Close()); err != nil {
			t.Fatalf("Sync/Close(%q): %v", rel, err)
		}
	}
	for _, rel := range []string{"shards/meta", "shards/global"} {
		if err := r.SyncDir(rel); err != nil {
			t.Fatalf("SyncDir(%q): %v", rel, err)
		}
	}
}

func verifyStageDB(t *testing.T, fsys vfs.FS, dir, payload string) {
	t.Helper()
	if err := CheckReady(fsys, dir); err != nil {
		t.Fatalf("CheckReady(%q): %v", dir, err)
	}
	entries, err := fsys.List(dir)
	if err != nil {
		t.Fatalf("List(%q): %v", dir, err)
	}
	for _, name := range entries {
		if name == MarkFileName || strings.HasPrefix(name, StagingPrefix) {
			t.Fatalf("unexpected leftover %q in %q (entries=%v)", name, dir, entries)
		}
	}
	want := map[string]string{
		"shards/meta/data":   "meta:" + payload,
		"shards/global/data": "global:" + payload,
		"wal/seg-1":          "wal:" + payload,
	}
	for rel, body := range want {
		got, err := vfs.ReadFile(fsys, filepath.Join(dir, rel))
		if err != nil {
			t.Fatalf("ReadFile(%q): %v", rel, err)
		}
		if string(got) != body {
			t.Fatalf("%s = %q, want %q", rel, got, body)
		}
	}
}

func mountPointFS(base vfs.FS, target string) vfs.FS {
	cleanTarget := filepath.Clean(target)
	return &vfstest.HookFS{
		Base: base,
		OnRename: func(b vfs.FS, oldname, newname string) error {
			if filepath.Clean(oldname) == cleanTarget || filepath.Clean(newname) == cleanTarget {
				return syscall.EBUSY
			}
			return b.Rename(oldname, newname)
		},
		OnRemove: func(b vfs.FS, name string) error {
			if filepath.Clean(name) == cleanTarget {
				return syscall.EBUSY
			}
			return b.Remove(name)
		},
	}
}

func TestPrepareAndCommitOnMountPoint(t *testing.T) {
	for _, withLostFound := range []bool{false, true} {
		name := "empty"
		if withLostFound {
			name = "with_lost_found"
		}
		t.Run(name+"/mem", func(t *testing.T) {
			mem := vfs.NewMem()
			target := "/mnt/osmia"
			if err := vfs.MkdirAll(mem, target); err != nil {
				t.Fatal(err)
			}
			if withLostFound {
				if err := mem.Mkdir(filepath.Join(target, "lost+found")); err != nil {
					t.Fatal(err)
				}
			}
			fsys := mountPointFS(mem, target)
			if err := CheckFree(fsys, target); err != nil {
				t.Fatalf("CheckFree: %v", err)
			}
			s, err := Prepare(fsys, target, "restore backup")
			if err != nil {
				t.Fatalf("Prepare: %v", err)
			}
			writeStageDB(t, s, "v1")
			if err := s.Commit(); err != nil {
				t.Fatalf("Commit: %v", err)
			}
			if err := s.Abort(); err != nil {
				t.Fatalf("Abort after Commit: %v", err)
			}
			verifyStageDB(t, mem, target, "v1")
			if withLostFound {
				if info, err := mem.Stat(filepath.Join(target, "lost+found")); err != nil || !info.IsDir() {
					t.Fatalf("lost+found lost: info=%v err=%v", info, err)
				}
			}
		})

		t.Run(name+"/abort_leaves_mount", func(t *testing.T) {
			mem := vfs.NewMem()
			target := "/mnt/osmia"
			if err := vfs.MkdirAll(mem, target); err != nil {
				t.Fatal(err)
			}
			if withLostFound {
				if err := mem.Mkdir(filepath.Join(target, "lost+found")); err != nil {
					t.Fatal(err)
				}
			}
			fsys := mountPointFS(mem, target)
			s, err := Prepare(fsys, target, "restore backup")
			if err != nil {
				t.Fatalf("Prepare: %v", err)
			}
			writeStageDB(t, s, "aborted")
			if err := s.Abort(); err != nil {
				t.Fatalf("Abort: %v", err)
			}
			entries, err := mem.List(target)
			if err != nil {
				t.Fatal(err)
			}
			var want []string
			if withLostFound {
				want = []string{"lost+found"}
			}
			if !slices.Equal(entries, want) {
				t.Fatalf("entries after abort = %v, want %v", entries, want)
			}
		})
	}
}

func TestRefusesOccupiedTargetsAndUnfinishedMark(t *testing.T) {
	t.Run("shards_without_mark_refused_untouched", func(t *testing.T) {
		mem := vfs.NewMem()
		target := "/data"
		if err := vfs.MkdirAll(mem, filepath.Join(target, "shards", "meta")); err != nil {
			t.Fatal(err)
		}
		if err := mem.Mkdir(filepath.Join(target, "lost+found")); err != nil {
			t.Fatal(err)
		}
		f, err := mem.Create(filepath.Join(target, "shards", "meta", "state"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write([]byte("precious")); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		if err := CheckFree(mem, target); err == nil {
			t.Fatal("CheckFree accepted directory with shards/ and no mark")
		}
		if _, err := Prepare(mem, target, "restore backup"); err == nil {
			t.Fatal("Prepare accepted directory with shards/ and no mark")
		}
		got, err := vfs.ReadFile(mem, filepath.Join(target, "shards", "meta", "state"))
		if err != nil || string(got) != "precious" {
			t.Fatalf("shards/meta/state altered: got=%q err=%v", got, err)
		}
		if _, err := mem.Stat(filepath.Join(target, MarkFileName)); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("mark file created in refused directory: %v", err)
		}
	})

	t.Run("non_empty_lost_found_and_file_lost_found_refused", func(t *testing.T) {
		mem := vfs.NewMem()
		nonEmptyLF := "/nonempty-lf"
		if err := vfs.MkdirAll(mem, filepath.Join(nonEmptyLF, "lost+found")); err != nil {
			t.Fatal(err)
		}
		f, err := mem.Create(filepath.Join(nonEmptyLF, "lost+found", "orphan"))
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		if err := CheckFree(mem, nonEmptyLF); err == nil {
			t.Fatal("CheckFree accepted non-empty lost+found")
		}

		fileLF := "/file-lf"
		if err := mem.Mkdir(fileLF); err != nil {
			t.Fatal(err)
		}
		f2, err := mem.Create(filepath.Join(fileLF, "lost+found"))
		if err != nil {
			t.Fatal(err)
		}
		if err := f2.Close(); err != nil {
			t.Fatal(err)
		}
		if err := CheckFree(mem, fileLF); err == nil {
			t.Fatal("CheckFree accepted regular file named lost+found")
		}
	})

	t.Run("check_ready_and_invalid_targets", func(t *testing.T) {
		mem := vfs.NewMem()
		if err := CheckReady(mem, "/missing"); err != nil {
			t.Fatalf("CheckReady(missing): %v", err)
		}
		f, err := mem.Create("/regular")
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		if err := CheckReady(mem, "/regular"); err != nil {
			t.Fatalf("CheckReady(regular): %v", err)
		}
		if err := CheckFree(mem, "/regular"); err == nil {
			t.Fatal("CheckFree accepted regular file target")
		}
		if err := CheckFree(mem, "/"); err == nil {
			t.Fatal("CheckFree accepted filesystem root")
		}
		if err := CheckFree(mem, ""); err == nil {
			t.Fatal("CheckFree accepted empty path")
		}
		if err := mem.Mkdir("/half"); err != nil {
			t.Fatal(err)
		}
		mf, err := mem.Create(filepath.Join("/half", MarkFileName))
		if err != nil {
			t.Fatal(err)
		}
		if err := mf.Close(); err != nil {
			t.Fatal(err)
		}
		err = CheckReady(mem, "/half")
		if _, ok := errors.AsType[*IncompleteError](err); !ok {
			t.Fatalf("CheckReady(/half) = %v, want *IncompleteError", err)
		}
		if !strings.Contains(err.Error(), "did not finish") || !strings.Contains(err.Error(), "run it again") {
			t.Fatalf("IncompleteError message = %q, want unfinished restore guidance", err.Error())
		}
	})
}

func TestExtraFileAddedAfterStopStays(t *testing.T) {
	mem := vfs.NewMem()
	target := "/mnt/data"
	if err := vfs.MkdirAll(mem, filepath.Join(target, "lost+found")); err != nil {
		t.Fatal(err)
	}
	// Simulate a stop right after step 4 moved shards/ up before step 6 removed the mark.
	s1, err := Prepare(mem, target, "restore backup")
	if err != nil {
		t.Fatalf("first Prepare: %v", err)
	}
	writeStageDB(t, s1, "old")
	if err := s1.closeRoot(); err != nil {
		t.Fatal(err)
	}
	namesLine, err := encodeNamesLine([]string{"shards", "wal"})
	if err != nil {
		t.Fatal(err)
	}
	tRoot, err := vfs.OpenRoot(mem, target)
	if err != nil {
		t.Fatal(err)
	}
	if err := appendAndSync(tRoot, MarkFileName, namesLine); err != nil {
		_ = tRoot.Close()
		t.Fatal(err)
	}
	if err := tRoot.Close(); err != nil {
		t.Fatal(err)
	}
	if err := mem.Rename(filepath.Join(s1.Dir(), "shards"), filepath.Join(target, "shards")); err != nil {
		t.Fatal(err)
	}
	if err := s1.releaseLock(); err != nil {
		t.Fatal(err)
	}

	// Operator or another tool places an unrelated file in target after the stop.
	extraPath := filepath.Join(target, "note.txt")
	ef, err := mem.Create(extraPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ef.Write([]byte("do-not-delete")); err != nil {
		t.Fatal(err)
	}
	if err := ef.Close(); err != nil {
		t.Fatal(err)
	}

	// Next restore cleans only the mark's names and staging dir, keeps note.txt and lost+found, and succeeds.
	s2, err := Prepare(mem, target, "restore backup")
	if err != nil {
		t.Fatalf("second Prepare: %v", err)
	}
	writeStageDB(t, s2, "new")
	if err := s2.Commit(); err != nil {
		t.Fatalf("second Commit: %v", err)
	}
	verifyStageDB(t, mem, target, "new")
	got, err := vfs.ReadFile(mem, extraPath)
	if err != nil || string(got) != "do-not-delete" {
		t.Fatalf("extra file altered after recovery: got=%q err=%v", got, err)
	}
	if info, err := mem.Stat(filepath.Join(target, "lost+found")); err != nil || !info.IsDir() {
		t.Fatalf("lost+found lost after recovery: info=%v err=%v", info, err)
	}
}

func TestCollidingExtraEntryAfterStep2RefusedUntouched(t *testing.T) {
	mem := vfs.NewMem()
	target := "/data"
	if err := mem.Mkdir(target); err != nil {
		t.Fatal(err)
	}
	s1, err := Prepare(mem, target, "restore backup")
	if err != nil {
		t.Fatal(err)
	}
	if err := s1.closeRoot(); err != nil {
		t.Fatal(err)
	}
	if err := s1.releaseLock(); err != nil {
		t.Fatal(err)
	}
	// User creates shards/keep after stop before step 3 recorded any names.
	if err := vfs.MkdirAll(mem, filepath.Join(target, "shards")); err != nil {
		t.Fatal(err)
	}
	f, err := mem.Create(filepath.Join(target, "shards", "keep"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("user-shards")); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	s2, err := Prepare(mem, target, "restore backup")
	if err != nil {
		t.Fatalf("second Prepare: %v", err)
	}
	writeStageDB(t, s2, "new")
	if err := s2.Commit(); err == nil {
		t.Fatal("Commit succeeded despite colliding user shards/ directory")
	}
	if err := s2.Abort(); err != nil {
		t.Fatalf("Abort: %v", err)
	}
	got, err := vfs.ReadFile(mem, filepath.Join(target, "shards", "keep"))
	if err != nil || string(got) != "user-shards" {
		t.Fatalf("user shards/keep altered: got=%q err=%v", got, err)
	}
}

func TestConcurrentPrepareRefusesSecondCaller(t *testing.T) {
	for _, kind := range []string{"mem", "os"} {
		t.Run(kind, func(t *testing.T) {
			var (
				fsys   vfs.FS
				target string
			)
			if kind == "mem" {
				fsys = vfs.NewMem()
				target = "/data"
			} else {
				fsys = vfs.OS{}
				target = filepath.Join(t.TempDir(), "data")
			}
			s1, err := Prepare(fsys, target, "restore backup")
			if err != nil {
				t.Fatalf("first Prepare: %v", err)
			}
			if _, err := Prepare(fsys, target, "restore backup"); err == nil {
				_ = s1.Abort()
				t.Fatal("second concurrent Prepare succeeded")
			} else if !strings.Contains(err.Error(), "in use by another restore or clone") {
				_ = s1.Abort()
				t.Fatalf("second Prepare err = %v, want lock contention message", err)
			}
			writeStageDB(t, s1, "winner")
			if err := s1.Commit(); err != nil {
				t.Fatalf("first Commit: %v", err)
			}
			verifyStageDB(t, fsys, target, "winner")
		})
	}
}

func TestSymlinkEscapeAndMarkValidation(t *testing.T) {
	t.Run("symlink_escape_rejected_and_abort_safe", func(t *testing.T) {
		outside := t.TempDir()
		target := filepath.Join(t.TempDir(), "target")
		s, err := Prepare(vfs.OS{}, target, "restore backup")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outside, filepath.Join(s.Dir(), "escape")); err != nil {
			_ = s.Abort()
			t.Fatal(err)
		}
		if _, err := s.Root().Create(filepath.Join("escape", "pwned")); err == nil {
			_ = s.Abort()
			t.Fatal("Create followed symlink escaping staging")
		}
		if _, err := os.Stat(filepath.Join(outside, "pwned")); !errors.Is(err, fs.ErrNotExist) {
			_ = s.Abort()
			t.Fatalf("symlink escape wrote outside staging: %v", err)
		}
		if err := os.WriteFile(filepath.Join(outside, "untouched"), []byte("ok"), 0o600); err != nil {
			_ = s.Abort()
			t.Fatal(err)
		}
		if err := s.Abort(); err != nil {
			t.Fatalf("Abort with escaping symlink: %v", err)
		}
		if got, err := os.ReadFile(filepath.Join(outside, "untouched")); err != nil || string(got) != "ok" {
			t.Fatalf("outside file altered by Abort: got=%q err=%v", got, err)
		}
		if _, err := os.Stat(target); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("created target not removed on Abort: %v", err)
		}
	})

	t.Run("mark_encoding_roundtrip_and_corruption", func(t *testing.T) {
		hdr := encodeStagingLine(".osmia-restore-0123456789abcdef")
		names, err := encodeNamesLine([]string{"shards", "wal", "space name"})
		if err != nil {
			t.Fatalf("encodeNamesLine: %v", err)
		}
		st := parseMark(append(slices.Clone(hdr), names...))
		ready, ok := st.(markReady)
		if !ok {
			t.Fatalf("parseMark = %T, want markReady", st)
		}
		if ready.staging != ".osmia-restore-0123456789abcdef" || !slices.Equal(ready.names, []string{"shards", "space name", "wal"}) {
			t.Fatalf("unexpected markReady: %+v", ready)
		}
		if _, ok := parseMark(hdr).(markStagingOnly); !ok {
			t.Fatalf("expected markStagingOnly for header only")
		}
		if _, ok := parseMark(nil).(markEmpty); !ok {
			t.Fatalf("expected markEmpty for empty data")
		}
		badHdr := slices.Clone(hdr)
		badHdr[len(badHdr)-2] ^= 0x0f
		if _, ok := parseMark(badHdr).(markBadHeader); !ok {
			t.Fatalf("expected markBadHeader for flipped CRC")
		}
		badNames := append(slices.Clone(hdr), names[:len(names)/2]...)
		if _, ok := parseMark(badNames).(markBadNames); !ok {
			t.Fatalf("expected markBadNames for truncated names")
		}
		for _, bad := range []string{"", ".", "..", "a/b", `a\b`, MarkFileName, "lost+found", ".osmia-restore-abc"} {
			if _, err := encodeNamesLine([]string{bad}); err == nil {
				t.Errorf("encodeNamesLine accepted reserved/invalid name %q", bad)
			}
		}
	})

	t.Run("bad_header_or_names_with_shards_preserves_shards", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			data []byte
		}{
			{"bad_header", []byte("corrupt\n")},
			{"bad_names", append(slices.Clone(encodeStagingLine(".osmia-restore-0011223344556677")), []byte("osmia-restore-1 names shards deadbeef\n")...)},
		} {
			t.Run(tc.name, func(t *testing.T) {
				mem := vfs.NewMem()
				target := "/data"
				if err := vfs.MkdirAll(mem, filepath.Join(target, "shards")); err != nil {
					t.Fatal(err)
				}
				mf, err := mem.Create(filepath.Join(target, MarkFileName))
				if err != nil {
					t.Fatal(err)
				}
				if _, err := mf.Write(tc.data); err != nil {
					t.Fatal(err)
				}
				if err := mf.Close(); err != nil {
					t.Fatal(err)
				}
				s, err := Prepare(mem, target, "restore backup")
				if err != nil {
					t.Fatalf("Prepare failed on pre-existing %s: %v", tc.name, err)
				}
				writeStageDB(t, s, "new")
				if err := s.Commit(); err == nil {
					t.Fatal("Commit succeeded despite colliding shards/")
				}
				if err := s.Abort(); err != nil {
					t.Fatalf("Abort: %v", err)
				}
				if _, err := mem.Stat(filepath.Join(target, "shards")); err != nil {
					t.Fatalf("shards/ removed: %v", err)
				}
			})
		}
	})

	t.Run("step6_sync_failure_preserves_published_db", func(t *testing.T) {
		mem := vfs.NewMem()
		target := "/mnt/db"
		if err := vfs.MkdirAll(mem, target); err != nil {
			t.Fatal(err)
		}
		injected := errors.New("injected final sync error")
		failed := false
		fsys := &vfstest.HookFS{
			Base: mem,
			OnOpenRoot: func(b vfs.FS, dir string) (vfs.Root, error) {
				r, err := b.OpenRoot(dir)
				if err != nil {
					return nil, err
				}
				if filepath.Clean(dir) != target {
					return r, nil
				}
				return &step6SyncRoot{
					Root: r,
					onSync: func(name string) error {
						if !failed && filepath.Clean(name) == "." {
							if _, serr := mem.Stat(filepath.Join(target, MarkFileName)); errors.Is(serr, fs.ErrNotExist) {
								failed = true
								return injected
							}
						}
						return r.SyncDir(name)
					},
				}, nil
			},
		}
		s, err := Prepare(fsys, target, "restore backup")
		if err != nil {
			t.Fatal(err)
		}
		writeStageDB(t, s, "final")
		if err := s.Commit(); !errors.Is(err, injected) {
			t.Fatalf("Commit err = %v, want %v", err, injected)
		}
		if err := s.Abort(); err != nil {
			t.Fatalf("Abort: %v", err)
		}
		verifyStageDB(t, mem, target, "final")
	})

	t.Run("abort_removes_only_created_target_keeps_parent", func(t *testing.T) {
		mem := vfs.NewMem()
		target := "/deep/parent/newdb"
		s, err := Prepare(mem, target, "restore backup")
		if err != nil {
			t.Fatal(err)
		}
		writeStageDB(t, s, "x")
		if err := s.Abort(); err != nil {
			t.Fatal(err)
		}
		if _, err := mem.Stat(target); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("created target survived Abort: %v", err)
		}
		if info, err := mem.Stat("/deep/parent"); err != nil || !info.IsDir() {
			t.Fatalf("parent missing after Abort: info=%v err=%v", info, err)
		}
	})
}

type step6SyncRoot struct {
	vfs.Root
	onSync func(name string) error
}

func (r *step6SyncRoot) SyncDir(name string) error {
	return r.onSync(name)
}

type hookRoot struct {
	vfs.Root
	onRename func(oldname, newname string) error
	onRemove func(name string) error
	onSync   func(name string) error
}

func (r *hookRoot) Rename(oldname, newname string) error {
	if r.onRename != nil {
		return r.onRename(oldname, newname)
	}
	return r.Root.Rename(oldname, newname)
}

func (r *hookRoot) Remove(name string) error {
	if r.onRemove != nil {
		return r.onRemove(name)
	}
	return r.Root.Remove(name)
}

func (r *hookRoot) SyncDir(name string) error {
	if r.onSync != nil {
		return r.onSync(name)
	}
	return r.Root.SyncDir(name)
}

func TestCommitVsPrepareRaceDoesNotPoisonDB(t *testing.T) {
	t.Run("on_lock_existing", func(t *testing.T) {
		target := filepath.Join(t.TempDir(), "db")
		sA, err := Prepare(vfs.OS{}, target, "restore backup")
		if err != nil {
			t.Fatalf("Prepare A: %v", err)
		}
		writeStageDB(t, sA, "winner")

		var committed bool
		fsB := &vfstest.HookFS{
			Base: vfs.OS{},
			OnLockExisting: func(base vfs.FS, name string) (io.Closer, error) {
				if !committed {
					committed = true
					if cerr := sA.Commit(); cerr != nil {
						t.Errorf("Commit A: %v", cerr)
					}
				}
				return base.LockExisting(name)
			},
		}
		if _, err := Prepare(fsB, target, "restore backup"); err == nil {
			t.Fatal("Prepare B succeeded on finished DB")
		}
		if !committed {
			t.Fatal("OnLockExisting hook did not fire")
		}
		verifyStageDB(t, vfs.OS{}, target, "winner")
		if _, err := Prepare(vfs.OS{}, target, "restore backup"); err == nil {
			t.Fatal("third Prepare succeeded on finished DB")
		}
		verifyStageDB(t, vfs.OS{}, target, "winner")
	})

	t.Run("on_lock_create", func(t *testing.T) {
		target := filepath.Join(t.TempDir(), "db")
		if err := os.Mkdir(target, 0o700); err != nil {
			t.Fatal(err)
		}
		var committed bool
		fsB := &vfstest.HookFS{
			Base: vfs.OS{},
			OnLockCreate: func(base vfs.FS, name string) (io.Closer, error) {
				if !committed {
					committed = true
					sA, aerr := Prepare(vfs.OS{}, target, "restore backup")
					if aerr != nil {
						t.Errorf("Prepare A: %v", aerr)
					} else {
						writeStageDB(t, sA, "winner")
						if cerr := sA.Commit(); cerr != nil {
							t.Errorf("Commit A: %v", cerr)
						}
					}
				}
				return base.LockCreate(name)
			},
		}
		if _, err := Prepare(fsB, target, "restore backup"); err == nil {
			t.Fatal("Prepare B succeeded on finished DB")
		}
		if !committed {
			t.Fatal("OnLockCreate hook did not fire")
		}
		verifyStageDB(t, vfs.OS{}, target, "winner")
		if _, err := Prepare(vfs.OS{}, target, "restore backup"); err == nil {
			t.Fatal("third Prepare succeeded on finished DB")
		}
		verifyStageDB(t, vfs.OS{}, target, "winner")
	})
}

func TestAbortDoesNotDeleteForeignEntry(t *testing.T) {
	target := filepath.Join(t.TempDir(), "db")
	foreignCreated := false
	fsys := &vfstest.HookFS{
		Base: vfs.OS{},
		OnOpenRoot: func(base vfs.FS, dir string) (vfs.Root, error) {
			r, err := base.OpenRoot(dir)
			if err != nil {
				return nil, err
			}
			if filepath.Clean(dir) != filepath.Clean(target) {
				return r, nil
			}
			return &hookRoot{
				Root: r,
				onRename: func(oldname, newname string) error {
					if !foreignCreated && newname == "wal" {
						foreignCreated = true
						if err := os.Mkdir(filepath.Join(target, "wal"), 0o700); err != nil {
							return err
						}
						if err := os.WriteFile(filepath.Join(target, "wal", "foreign"), []byte("keep"), 0o600); err != nil {
							return err
						}
					}
					return r.Rename(oldname, newname)
				},
			}, nil
		},
	}
	s, err := Prepare(fsys, target, "restore backup")
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	writeStageDB(t, s, "new")
	if err := s.Commit(); err == nil {
		t.Fatal("Commit succeeded despite colliding foreign wal/")
	}
	if !foreignCreated {
		t.Fatal("foreign wal/ hook did not fire")
	}
	if err := s.Abort(); err != nil {
		t.Fatalf("Abort: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(target, "wal", "foreign"))
	if err != nil || string(got) != "keep" {
		t.Fatalf("foreign wal/foreign altered: got=%q err=%v", got, err)
	}
	if _, err := os.Stat(filepath.Join(target, "shards")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("moved shards/ survived Abort: %v", err)
	}
	if _, err := os.Stat(filepath.Join(target, MarkFileName)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("mark survived Abort: %v", err)
	}
}

func TestRecoveryRefusesNameInBothStagingAndTarget(t *testing.T) {
	mem := vfs.NewMem()
	target := "/mnt/data"
	if err := vfs.MkdirAll(mem, target); err != nil {
		t.Fatal(err)
	}
	s1, err := Prepare(mem, target, "restore backup")
	if err != nil {
		t.Fatalf("first Prepare: %v", err)
	}
	writeStageDB(t, s1, "old")
	if err := s1.closeRoot(); err != nil {
		t.Fatal(err)
	}
	namesLine, err := encodeNamesLine([]string{"shards", "wal"})
	if err != nil {
		t.Fatal(err)
	}
	tRoot, err := vfs.OpenRoot(mem, target)
	if err != nil {
		t.Fatal(err)
	}
	if err := appendAndSync(tRoot, MarkFileName, namesLine); err != nil {
		_ = tRoot.Close()
		t.Fatal(err)
	}
	if err := tRoot.Close(); err != nil {
		t.Fatal(err)
	}
	// Move shards/ only; wal/ stays in staging (simulating a stop mid-step 4).
	if err := mem.Rename(filepath.Join(s1.Dir(), "shards"), filepath.Join(target, "shards")); err != nil {
		t.Fatal(err)
	}
	stagingDir := s1.Dir()
	if err := s1.releaseLock(); err != nil {
		t.Fatal(err)
	}
	// Place a foreign wal/user while staging/wal still exists.
	if err := vfs.MkdirAll(mem, filepath.Join(target, "wal")); err != nil {
		t.Fatal(err)
	}
	f, err := mem.Create(filepath.Join(target, "wal", "user"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte("precious")); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := Prepare(mem, target, "restore backup"); err == nil {
		t.Fatal("Prepare succeeded when wal exists in both staging and target")
	}
	if got, err := vfs.ReadFile(mem, filepath.Join(target, "wal", "user")); err != nil || string(got) != "precious" {
		t.Fatalf("foreign wal/user altered: got=%q err=%v", got, err)
	}
	if _, err := mem.Stat(filepath.Join(target, "shards")); err != nil {
		t.Fatalf("target shards/ removed on refused recovery: %v", err)
	}
	if _, err := mem.Stat(filepath.Join(stagingDir, "wal")); err != nil {
		t.Fatalf("staging wal/ removed on refused recovery: %v", err)
	}
	if _, err := mem.Stat(filepath.Join(target, MarkFileName)); err != nil {
		t.Fatalf("mark removed on refused recovery: %v", err)
	}
}

func TestExtraFileWithPreExistingEmptyOrTornMarkRecovers(t *testing.T) {
	staleStaging := StagingPrefix + "deadbeef01234567"
	cases := []struct {
		name        string
		data        []byte
		createStale bool
	}{
		{name: "empty_mark", data: nil},
		{name: "bad_header", data: []byte("osmia-restore-1 stag")},
		{
			name:        "bad_names",
			data:        append(slices.Clone(encodeStagingLine(staleStaging)), []byte("osmia-restore-1 names shards deadbeef\n")...),
			createStale: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mem := vfs.NewMem()
			target := "/mnt/data"
			if err := vfs.MkdirAll(mem, target); err != nil {
				t.Fatal(err)
			}
			mf, err := mem.Create(filepath.Join(target, MarkFileName))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := mf.Write(tc.data); err != nil {
				t.Fatal(err)
			}
			if err := mf.Close(); err != nil {
				t.Fatal(err)
			}
			if tc.createStale {
				if err := vfs.MkdirAll(mem, filepath.Join(target, staleStaging, "old")); err != nil {
					t.Fatal(err)
				}
			}
			extraPath := filepath.Join(target, "note.txt")
			ef, err := mem.Create(extraPath)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := ef.Write([]byte("keep-me")); err != nil {
				t.Fatal(err)
			}
			if err := ef.Close(); err != nil {
				t.Fatal(err)
			}
			s, err := Prepare(mem, target, "restore backup")
			if err != nil {
				t.Fatalf("Prepare: %v", err)
			}
			writeStageDB(t, s, "recovered")
			if err := s.Commit(); err != nil {
				t.Fatalf("Commit: %v", err)
			}
			verifyStageDB(t, mem, target, "recovered")
			got, err := vfs.ReadFile(mem, extraPath)
			if err != nil || string(got) != "keep-me" {
				t.Fatalf("note.txt altered: got=%q err=%v", got, err)
			}
			if tc.createStale {
				if _, err := mem.Stat(filepath.Join(target, staleStaging)); !errors.Is(err, fs.ErrNotExist) {
					t.Fatalf("stale staging dir remained: %v", err)
				}
			}
		})
	}
}

func TestAbortKeepsMarkWhenCleanupFails(t *testing.T) {
	injected := errors.New("injected cleanup failure")
	for _, tc := range []struct {
		name string
		wrap func(target string, stageName string, r vfs.Root) vfs.Root
	}{
		{
			name: "remove_staging_fails",
			wrap: func(_, stageName string, r vfs.Root) vfs.Root {
				return &hookRoot{
					Root: r,
					onRemove: func(name string) error {
						if strings.HasPrefix(filepath.Clean(name), stageName) {
							return injected
						}
						return r.Remove(name)
					},
				}
			},
		},
		{
			name: "pre_unlink_sync_fails",
			wrap: func(_, _ string, r vfs.Root) vfs.Root {
				first := true
				return &hookRoot{
					Root: r,
					onSync: func(name string) error {
						if first && filepath.Clean(name) == "." {
							first = false
							return injected
						}
						return r.SyncDir(name)
					},
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := vfs.NewMem()
			target := "/mnt/db"
			if err := vfs.MkdirAll(mem, target); err != nil {
				t.Fatal(err)
			}
			var stageName string
			active := false
			fsys := &vfstest.HookFS{
				Base: mem,
				OnOpenRoot: func(base vfs.FS, dir string) (vfs.Root, error) {
					r, err := base.OpenRoot(dir)
					if err != nil {
						return nil, err
					}
					if active && filepath.Clean(dir) == target {
						return tc.wrap(target, stageName, r), nil
					}
					return r, nil
				},
			}
			s, err := Prepare(fsys, target, "restore backup")
			if err != nil {
				t.Fatalf("Prepare: %v", err)
			}
			stageName = filepath.Base(s.Dir())
			writeStageDB(t, s, "x")
			active = true
			if err := s.Abort(); !errors.Is(err, injected) {
				t.Fatalf("Abort err = %v, want %v", err, injected)
			}
			err = CheckReady(mem, target)
			if _, ok := errors.AsType[*IncompleteError](err); !ok {
				t.Fatalf("CheckReady after failed Abort = %v, want *IncompleteError", err)
			}
		})
	}
}

func TestSymlinkMarkRefusedUntouched(t *testing.T) {
	outside := filepath.Join(t.TempDir(), "secret")
	if err := os.WriteFile(outside, []byte("untouched"), 0o600); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(t.TempDir(), "target")
	if err := os.Mkdir(target, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(target, MarkFileName)); err != nil {
		t.Fatal(err)
	}
	if _, err := Prepare(vfs.OS{}, target, "restore backup"); err == nil {
		t.Fatal("Prepare followed symlink mark file")
	}
	got, err := os.ReadFile(outside)
	if err != nil || string(got) != "untouched" {
		t.Fatalf("outside file altered: got=%q err=%v", got, err)
	}
}

type failOpenRoot struct{ vfs.Root }

func (r failOpenRoot) Open(name string) (vfs.File, error) {
	return nil, &os.PathError{Op: "open", Path: name, Err: syscall.EIO}
}

// failFirstMarkRead returns an OnOpenRoot hook. It makes the first root that
// it opens while armed fail every Open.
func failFirstMarkRead(armed *bool) func(vfs.FS, string) (vfs.Root, error) {
	return func(base vfs.FS, dir string) (vfs.Root, error) {
		r, err := base.OpenRoot(dir)
		if err != nil || !*armed {
			return r, err
		}
		*armed = false
		return failOpenRoot{r}, nil
	}
}

func TestMarkReadFailureRemovesCreatedMark(t *testing.T) {
	t.Run("finished_database", func(t *testing.T) {
		target := filepath.Join(t.TempDir(), "db")
		if err := os.Mkdir(target, 0o700); err != nil {
			t.Fatal(err)
		}
		armed := false
		fsys := &vfstest.HookFS{
			Base: vfs.OS{},
			// Another caller commits between the listing and the lock.
			OnLockCreate: func(base vfs.FS, name string) (io.Closer, error) {
				s, err := Prepare(vfs.OS{}, target, "winner")
				if err != nil {
					t.Fatal(err)
				}
				writeStageDB(t, s, "winner")
				if err := s.Commit(); err != nil {
					t.Fatal(err)
				}
				armed = true
				return base.LockCreate(name)
			},
			OnOpenRoot: failFirstMarkRead(&armed),
		}
		if _, err := Prepare(fsys, target, "loser"); !errors.Is(err, syscall.EIO) {
			t.Fatalf("Prepare = %v, want EIO", err)
		}
		verifyStageDB(t, vfs.OS{}, target, "winner")
	})

	t.Run("created_target", func(t *testing.T) {
		target := filepath.Join(t.TempDir(), "db")
		armed := true
		fsys := &vfstest.HookFS{Base: vfs.OS{}, OnOpenRoot: failFirstMarkRead(&armed)}
		if _, err := Prepare(fsys, target, "restore"); !errors.Is(err, syscall.EIO) {
			t.Fatalf("Prepare = %v, want EIO", err)
		}
		if _, err := os.Lstat(target); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("created target left behind: %v", err)
		}
	})
}

func TestLockFailureRemovesCreatedTarget(t *testing.T) {
	target := filepath.Join(t.TempDir(), "db")
	fsys := &vfstest.HookFS{
		Base: vfs.OS{},
		OnLockCreate: func(_ vfs.FS, name string) (io.Closer, error) {
			return nil, &os.PathError{Op: "lock", Path: name, Err: syscall.ENOLCK}
		},
	}
	if _, err := Prepare(fsys, target, "restore"); !errors.Is(err, syscall.ENOLCK) {
		t.Fatalf("Prepare = %v, want ENOLCK", err)
	}
	if _, err := os.Lstat(target); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("created target left behind: %v", err)
	}
}

// stopPoint is a step of the removal of an unfinished build.
type stopPoint int

const (
	stopAtFirstSync stopPoint = iota + 1
	stopAtSecondSync
	stopAtMarkRemoval
)

// stoppingRoot fails the step at of a removal once armed.
func stoppingRoot(r vfs.Root, at stopPoint, armed *bool, injected error) *hookRoot {
	syncs := 0
	return &hookRoot{
		Root: r,
		onSync: func(name string) error {
			if *armed && name == "." {
				syncs++
				if at == stopAtFirstSync && syncs == 1 || at == stopAtSecondSync && syncs == 2 {
					return injected
				}
			}
			return r.SyncDir(name)
		},
		onRemove: func(name string) error {
			if *armed && at == stopAtMarkRemoval && name == MarkFileName {
				return injected
			}
			return r.Remove(name)
		},
	}
}

func writeForeign(t *testing.T, target, name string) {
	t.Helper()
	if err := os.Mkdir(filepath.Join(target, name), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(target, name, "foreign"), []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
}

func checkForeignSurvivesPrepare(t *testing.T, target, name string) {
	t.Helper()
	// Prepare may refuse or succeed. It must not delete the entry.
	s, err := Prepare(vfs.OS{}, target, "again")
	if err == nil {
		if err := s.Abort(); err != nil {
			t.Fatalf("Abort: %v", err)
		}
	}
	got, err := os.ReadFile(filepath.Join(target, name, "foreign"))
	if err != nil || string(got) != "keep" {
		t.Fatalf("foreign entry = %q, %v", got, err)
	}
}

func TestStoppedAbortThenRecoveryPreservesForeignEntry(t *testing.T) {
	injected := errors.New("stop")
	// shards/ moves first, so its rename fails before any entry moved.
	for _, foreign := range []string{"shards", "wal"} {
		for _, at := range []stopPoint{stopAtFirstSync, stopAtSecondSync, stopAtMarkRemoval} {
			t.Run(fmt.Sprintf("%s/stop_%d", foreign, at), func(t *testing.T) {
				target := filepath.Join(t.TempDir(), "db")
				armed := false
				fsys := &vfstest.HookFS{
					Base: vfs.OS{},
					OnOpenRoot: func(base vfs.FS, dir string) (vfs.Root, error) {
						r, err := base.OpenRoot(dir)
						if err != nil || dir != target {
							return r, err
						}
						h := stoppingRoot(r, at, &armed, injected)
						h.onRename = func(oldname, newname string) error {
							if newname == foreign {
								writeForeign(t, target, foreign)
								armed = true
							}
							return r.Rename(oldname, newname)
						}
						return h, nil
					},
				}
				s, err := Prepare(fsys, target, "restore")
				if err != nil {
					t.Fatal(err)
				}
				writeStageDB(t, s, "new")
				if err := s.Commit(); err == nil {
					t.Fatal("Commit moved over a foreign entry")
				}
				if err := s.Abort(); !errors.Is(err, injected) {
					t.Fatalf("Abort = %v, want %v", err, injected)
				}
				checkForeignSurvivesPrepare(t, target, foreign)
			})
		}
	}
}

func TestStoppedRecoveryThenRecoveryPreservesForeignEntry(t *testing.T) {
	injected := errors.New("stop")
	target := filepath.Join(t.TempDir(), "db")
	staging := StagingPrefix + "0011223344556677"
	if err := os.MkdirAll(filepath.Join(target, staging, "wal"), 0o700); err != nil {
		t.Fatal(err)
	}
	names, err := encodeNamesLine([]string{"wal"})
	if err != nil {
		t.Fatal(err)
	}
	mark := append(encodeStagingLine(staging), names...)
	if err := os.WriteFile(filepath.Join(target, MarkFileName), mark, 0o600); err != nil {
		t.Fatal(err)
	}
	armed := true
	fsys := &vfstest.HookFS{
		Base: vfs.OS{},
		OnOpenRoot: func(base vfs.FS, dir string) (vfs.Root, error) {
			r, err := base.OpenRoot(dir)
			if err != nil {
				return nil, err
			}
			return stoppingRoot(r, stopAtSecondSync, &armed, injected), nil
		},
	}
	if _, err := Prepare(fsys, target, "restore"); !errors.Is(err, injected) {
		t.Fatalf("Prepare = %v, want %v", err, injected)
	}
	writeForeign(t, target, "wal")
	checkForeignSurvivesPrepare(t, target, "wal")
}

func TestAbortAfterStagingRemovedFreesTarget(t *testing.T) {
	injected := errors.New("stop")
	target := filepath.Join(t.TempDir(), "db")
	if err := os.Mkdir(target, 0o700); err != nil {
		t.Fatal(err)
	}
	armed := true
	fsys := &vfstest.HookFS{
		Base: vfs.OS{},
		OnOpenRoot: func(base vfs.FS, dir string) (vfs.Root, error) {
			r, err := base.OpenRoot(dir)
			if err != nil || dir != target {
				return r, err
			}
			return &hookRoot{Root: r, onRemove: func(name string) error {
				if armed && name == MarkFileName {
					armed = false
					return injected
				}
				return r.Remove(name)
			}}, nil
		},
	}
	s, err := Prepare(fsys, target, "restore")
	if err != nil {
		t.Fatal(err)
	}
	writeStageDB(t, s, "new")
	if err := s.Commit(); !errors.Is(err, injected) {
		t.Fatalf("Commit = %v, want %v", err, injected)
	}
	if err := s.Abort(); err != nil {
		t.Fatalf("Abort: %v", err)
	}
	if entries, err := os.ReadDir(target); err != nil || len(entries) != 0 {
		t.Fatalf("target after Abort = %v, %v", entries, err)
	}
}

func TestFailedRemovalOfMovedNameKeepsNamesInMark(t *testing.T) {
	injected := errors.New("stop")
	target := filepath.Join(t.TempDir(), "db")
	staging := StagingPrefix + "0011223344556677"
	for _, dir := range []string{staging, "shards", "wal"} {
		if err := os.MkdirAll(filepath.Join(target, dir), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	names, err := encodeNamesLine([]string{"shards", "wal"})
	if err != nil {
		t.Fatal(err)
	}
	mark := append(encodeStagingLine(staging), names...)
	markPath := filepath.Join(target, MarkFileName)
	if err := os.WriteFile(markPath, mark, 0o600); err != nil {
		t.Fatal(err)
	}
	fsys := &vfstest.HookFS{
		Base: vfs.OS{},
		OnOpenRoot: func(base vfs.FS, dir string) (vfs.Root, error) {
			r, err := base.OpenRoot(dir)
			if err != nil {
				return nil, err
			}
			return &hookRoot{Root: r, onRemove: func(name string) error {
				if name == "shards" {
					return injected
				}
				return r.Remove(name)
			}}, nil
		},
	}
	if _, err := Prepare(fsys, target, "restore"); !errors.Is(err, injected) {
		t.Fatalf("Prepare = %v, want %v", err, injected)
	}
	if got, err := os.ReadFile(markPath); err != nil || !bytes.Equal(got, mark) {
		t.Fatalf("mark = %q, %v, want %q", got, err, mark)
	}
}
