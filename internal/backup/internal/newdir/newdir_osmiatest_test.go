//go:build osmiatest

package newdir

import (
	"errors"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
)

// TestEnsureParentDirCleansNonCanonicalSpellings checks that ensureParentDir
// cleans dir before computing its parent so trailing-slash and trailing-dot
// spellings create and sync the real parent directory.
func TestEnsureParentDirCleansNonCanonicalSpellings(t *testing.T) {
	spellings := []struct {
		name string
		dir  string
	}{
		{name: "clean", dir: "/srv/parent"},
		{name: "trailing_slash", dir: "/srv/parent/"},
		{name: "trailing_dot", dir: "/srv/parent/."},
	}
	for _, existing := range []bool{false, true} {
		mode := "fresh"
		if existing {
			mode = "unsynced_existing"
		}
		for _, sp := range spellings {
			t.Run(mode+"/"+sp.name, func(t *testing.T) {
				start := vfs.NewMem()
				if err := start.Mkdir("/srv"); err != nil {
					t.Fatal(err)
				}
				rec := vfs.NewRecording(start)
				if existing {
					if err := rec.Mkdir("/srv/parent"); err != nil {
						t.Fatal(err)
					}
				}
				if err := ensureParentDir(rec, sp.dir, "restore backup"); err != nil {
					t.Fatalf("ensureParentDir(%q): %v", sp.dir, err)
				}
				disk, err := rec.Crash(len(rec.Ops()), vfs.LoseUnsynced)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := disk.Stat("/srv/parent"); err != nil {
					t.Fatalf("after power loss, /srv/parent: %v", err)
				}
			})
		}
	}
}

// TestStepsPowerLossEveryBoundary stops and crashes at every operation
// boundary of steps 1–6 under LoseUnsynced, KeepUnsynced, single-op adversarial
// reorderings, and torn mark writes. Every resulting disk must either be free,
// hold MarkFileName (blocking startup), or hold the complete database, and a
// fresh Prepare+Commit must always succeed on top of it.
func TestStepsPowerLossEveryBoundary(t *testing.T) {
	for _, mode := range []string{"nonexistent", "empty", "with_lost_found"} {
		t.Run(mode, func(t *testing.T) {
			start := vfs.NewMem()
			target := "/mnt/db"
			if err := vfs.MkdirAll(start, "/mnt"); err != nil {
				t.Fatal(err)
			}
			switch mode {
			case "empty":
				if err := start.Mkdir(target); err != nil {
					t.Fatal(err)
				}
			case "with_lost_found":
				if err := vfs.MkdirAll(start, filepath.Join(target, "lost+found")); err != nil {
					t.Fatal(err)
				}
			}

			rec := vfs.NewRecording(start)
			s, err := Prepare(rec, target, "restore backup")
			if err != nil {
				t.Fatalf("Prepare: %v", err)
			}
			writeStageDB(t, s, "first")
			if err := s.Commit(); err != nil {
				t.Fatalf("Commit: %v", err)
			}

			ops := rec.Ops()
			// Final durable state after Commit returns must hold the complete DB.
			finalDisk, err := rec.Crash(len(ops), vfs.LoseUnsynced)
			if err != nil {
				t.Fatal(err)
			}
			verifyStageDB(t, finalDisk, target, "first")
			if mode == "with_lost_found" {
				if info, err := finalDisk.Stat(filepath.Join(target, "lost+found")); err != nil || !info.IsDir() {
					t.Fatalf("lost+found lost on final durable disk: info=%v err=%v", info, err)
				}
			}

			checkDisk := func(label string, disk *vfs.Mem) {
				t.Helper()
				state := assertValidCrashState(t, label, disk, target, "first", mode == "with_lost_found")
				if state == crashComplete {
					if _, err := Prepare(disk, target, "restore backup"); err == nil {
						t.Fatalf("%s: Prepare overwrote a complete database", label)
					}
					verifyStageDB(t, disk, target, "first")
					return
				}
				// Recovery from every free or marked crash/stop state must succeed completely.
				rec2 := vfs.NewRecording(disk)
				s2, err := Prepare(rec2, target, "restore backup")
				if err != nil {
					t.Fatalf("%s: recovery Prepare failed: %v", label, err)
				}
				writeStageDB(t, s2, "recovered")
				if err := s2.Commit(); err != nil {
					t.Fatalf("%s: recovery Commit failed: %v", label, err)
				}
				verifyStageDB(t, rec2, target, "recovered")
				dur, err := rec2.Crash(len(rec2.Ops()), vfs.LoseUnsynced)
				if err != nil {
					t.Fatalf("%s: recovery Crash: %v", label, err)
				}
				verifyStageDB(t, dur, target, "recovered")
				if mode == "with_lost_found" {
					if info, err := dur.Stat(filepath.Join(target, "lost+found")); err != nil || !info.IsDir() {
						t.Fatalf("%s: lost+found lost after recovery: info=%v err=%v", label, info, err)
					}
				}
			}

			for b := range len(ops) + 1 {
				// 1. LoseUnsynced (full power loss).
				dLose, err := rec.Crash(b, vfs.LoseUnsynced)
				if err != nil {
					t.Fatalf("boundary %d LoseUnsynced: %v", b, err)
				}
				checkDisk(crashLabel(b, "lose"), dLose)

				// 2. KeepUnsynced (process kill while OS keeps page cache).
				dKeep, err := rec.At(b)
				if err != nil {
					t.Fatalf("boundary %d KeepUnsynced: %v", b, err)
				}
				checkDisk(crashLabel(b, "keep"), dKeep.Mem)

				// 3. Adversarial single-op survival and torn writes for mark/dir ops.
				if b == 0 {
					continue
				}
				for j := max(0, b-16); j < b; j++ {
					op := ops[j]
					switch op.Kind {
					case vfs.OpCreate, vfs.OpMkdir, vfs.OpRename, vfs.OpRemove, vfs.OpWrite:
					case vfs.OpTruncate, vfs.OpLink, vfs.OpSync, vfs.OpSyncDir, vfs.OpSyncFailed:
						continue
					}
					targetIdx := j
					dOne, err := rec.Crash(b, func(i int, _ vfs.Op) vfs.Fate {
						return vfs.Fate{Keep: i == targetIdx}
					})
					if err != nil {
						t.Fatalf("boundary %d keep-only %d: %v", b, j, err)
					}
					checkDisk(crashLabel(b, "only-"+op.Kind.String()), dOne)

					dDrop, err := rec.Crash(b, func(i int, _ vfs.Op) vfs.Fate {
						return vfs.Fate{Keep: i != targetIdx}
					})
					if err != nil {
						t.Fatalf("boundary %d drop-only %d: %v", b, j, err)
					}
					checkDisk(crashLabel(b, "drop-"+op.Kind.String()), dDrop)

					if op.Kind == vfs.OpWrite && strings.HasSuffix(op.Path, MarkFileName) && len(op.Data) > 1 {
						for _, torn := range []int{1, len(op.Data) / 2} {
							dTorn, err := rec.Crash(b, func(i int, _ vfs.Op) vfs.Fate {
								if i == targetIdx {
									return vfs.Fate{Keep: true, Torn: torn}
								}
								return vfs.Fate{}
							})
							if err != nil {
								t.Fatalf("boundary %d torn %d/%d: %v", b, j, torn, err)
							}
							checkDisk(crashLabel(b, "torn"), dTorn)
						}
					}
				}
			}
		})
	}
}

func crashLabel(b int, kind string) string {
	return "b=" + string(rune('0'+(b/100)%10)) + string(rune('0'+(b/10)%10)) + string(rune('0'+b%10)) + ":" + kind
}

type crashState int

const (
	crashFree crashState = iota
	crashMarked
	crashComplete
)

func assertValidCrashState(t *testing.T, label string, disk *vfs.Mem, target, payload string, hasLostFound bool) crashState {
	t.Helper()
	info, err := disk.Stat(target)
	if errors.Is(err, fs.ErrNotExist) {
		return crashFree
	}
	if err != nil || !info.IsDir() {
		t.Fatalf("%s: target stat info=%v err=%v", label, info, err)
	}
	entries, err := disk.List(target)
	if err != nil {
		t.Fatalf("%s: list target: %v", label, err)
	}
	var hasMark, hasStaging, hasOther bool
	for _, e := range entries {
		switch {
		case e == MarkFileName:
			hasMark = true
		case strings.HasPrefix(e, StagingPrefix):
			hasStaging = true
		case hasLostFound && e == "lost+found":
		default:
			hasOther = true
		}
	}
	if hasMark {
		if err := CheckReady(disk, target); err == nil {
			t.Fatalf("%s: mark exists but CheckReady allowed opening", label)
		}
		return crashMarked
	}
	if !hasStaging && !hasOther {
		return crashFree
	}
	if hasStaging {
		t.Fatalf("%s: staging dir present without mark (entries=%v)", label, entries)
	}
	// No mark and no staging with other entries must be the complete database.
	verifyStageDB(t, disk, target, payload)
	return crashComplete
}
