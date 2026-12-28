package newdir

import (
	"errors"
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
	for _, rel := range []string{"shards/meta", "shards/global", "shards", "wal"} {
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
	if err := s1.CloseRoot(); err != nil {
		t.Fatal(err)
	}
	namesLine, err := encodeNamesLine([]string{"shards", "wal"})
	if err != nil {
		t.Fatal(err)
	}
	if err := appendAndSync(mem, s1.markPath, namesLine); err != nil {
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
	if err := s1.CloseRoot(); err != nil {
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

	t.Run("bad_header_or_names_with_shards_refused_untouched", func(t *testing.T) {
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
				if _, err := Prepare(mem, target, "restore backup"); err == nil {
					t.Fatal("Prepare succeeded despite unreadable mark and shards/")
				}
				if _, err := mem.Stat(filepath.Join(target, "shards")); err != nil {
					t.Fatalf("shards/ removed: %v", err)
				}
				if _, err := mem.Stat(filepath.Join(target, MarkFileName)); err != nil {
					t.Fatalf("mark removed: %v", err)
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
