//go:build osmiatest

package newdir

import (
	"errors"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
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

			checkDisk := func(label string, disk vfs.FS, mem *vfs.Mem) {
				t.Helper()
				state := assertValidCrashState(t, label, mem, target, "first", mode == "with_lost_found")
				if state == crashComplete {
					if _, err := Prepare(disk, target, "restore backup"); err == nil {
						t.Fatalf("%s: Prepare overwrote a complete database", label)
					}
					verifyStageDB(t, mem, target, "first")
					return
				}
				// Recovery from every free or marked crash/stop state must succeed completely.
				// When disk is already a *vfs.Recording (KeepUnsynced), recover directly on it
				// so unsynced operations from the stopped run remain tracked until recovery syncs them.
				rec2, isRec := disk.(*vfs.Recording)
				if !isRec {
					rec2 = vfs.NewRecording(mem)
				}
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
				checkDisk(crashLabel(b, "lose"), dLose, dLose)

				// 2. KeepUnsynced (process kill while OS keeps page cache).
				dKeep, err := rec.At(b)
				if err != nil {
					t.Fatalf("boundary %d KeepUnsynced: %v", b, err)
				}
				checkDisk(crashLabel(b, "keep"), dKeep, dKeep.Mem)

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
					checkDisk(crashLabel(b, "only-"+op.Kind.String()), dOne, dOne)

					dDrop, err := rec.Crash(b, func(i int, _ vfs.Op) vfs.Fate {
						return vfs.Fate{Keep: i != targetIdx}
					})
					if err != nil {
						t.Fatalf("boundary %d drop-only %d: %v", b, j, err)
					}
					checkDisk(crashLabel(b, "drop-"+op.Kind.String()), dDrop, dDrop)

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
							checkDisk(crashLabel(b, "torn"), dTorn, dTorn)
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

func TestUnsyncedExistingTargetSurvivesPowerLoss(t *testing.T) {
	start := vfs.NewMem()
	if err := start.Mkdir("/mnt"); err != nil {
		t.Fatal(err)
	}
	target := "/mnt/db"
	rec := vfs.NewRecording(start)
	// Simulate an existing target directory whose creation in /mnt was never synced.
	if err := rec.Mkdir(target); err != nil {
		t.Fatal(err)
	}
	s, err := Prepare(rec, target, "restore backup")
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	writeStageDB(t, s, "durable")
	if err := s.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	after, err := rec.Crash(len(rec.Ops()), vfs.LoseUnsynced)
	if err != nil {
		t.Fatal(err)
	}
	verifyStageDB(t, after, target, "durable")
}

func checkBoundaryRecovery(t *testing.T, label string, disk vfs.FS, mem *vfs.Mem, target, payload string) {
	t.Helper()
	state := assertValidCrashState(t, label, mem, target, payload, false)
	if state == crashComplete {
		return
	}
	rec, isRec := disk.(*vfs.Recording)
	if !isRec {
		rec = vfs.NewRecording(mem)
	}
	s, err := Prepare(rec, target, "restore backup")
	if err != nil {
		t.Fatalf("%s: recovery Prepare failed: %v", label, err)
	}
	writeStageDB(t, s, "recovered")
	if err := s.Commit(); err != nil {
		t.Fatalf("%s: recovery Commit failed: %v", label, err)
	}
	dur, err := rec.Crash(len(rec.Ops()), vfs.LoseUnsynced)
	if err != nil {
		t.Fatalf("%s: recovery Crash: %v", label, err)
	}
	verifyStageDB(t, dur, target, "recovered")
}

func TestAbortPowerLossEveryBoundary(t *testing.T) {
	cases := []struct {
		name         string
		createTarget bool
		stageStep    string // "building", "mid_move", "after_staging_removed"
	}{
		{name: "created_target_building", createTarget: true, stageStep: "building"},
		{name: "existing_target_building", createTarget: false, stageStep: "building"},
		{name: "existing_target_mid_move", createTarget: false, stageStep: "mid_move"},
		{name: "existing_target_after_staging_removed", createTarget: false, stageStep: "after_staging_removed"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			start := vfs.NewMem()
			target := "/mnt/db"
			if err := start.Mkdir("/mnt"); err != nil {
				t.Fatal(err)
			}
			if !tc.createTarget {
				if err := start.Mkdir(target); err != nil {
					t.Fatal(err)
				}
			}
			rec := vfs.NewRecording(start)
			s, err := Prepare(rec, target, "restore backup")
			if err != nil {
				t.Fatalf("Prepare: %v", err)
			}
			writeStageDB(t, s, "aborted")
			if tc.stageStep != "building" {
				// The step 2 syncs of Commit.
				for _, name := range []string{"shards", "wal"} {
					if err := s.Root().SyncDir(name); err != nil {
						t.Fatal(err)
					}
				}
				stagingPath := s.Dir()
				if err := s.closeRoot(); err != nil {
					t.Fatal(err)
				}
				tRoot, err := vfs.OpenRoot(rec, target)
				if err != nil {
					t.Fatal(err)
				}
				namesLine, err := encodeNamesLine([]string{"shards", "wal"})
				if err != nil {
					_ = tRoot.Close()
					t.Fatal(err)
				}
				if err := appendAndSync(tRoot, MarkFileName, namesLine); err != nil {
					_ = tRoot.Close()
					t.Fatal(err)
				}
				stageName := filepath.Base(s.Dir())
				if err := tRoot.Rename(filepath.Join(stageName, "shards"), "shards"); err != nil {
					_ = tRoot.Close()
					t.Fatal(err)
				}
				moved := []string{"shards"}
				switch tc.stageStep {
				case "mid_move":
					s.phase = phaseMoving{stagingName: stageName, stagingPath: stagingPath, moved: moved}
				case "after_staging_removed":
					if err := tRoot.Rename(filepath.Join(stageName, "wal"), "wal"); err != nil {
						_ = tRoot.Close()
						t.Fatal(err)
					}
					moved = append(moved, "wal")
					if err := tRoot.SyncDir(stageName); err != nil {
						_ = tRoot.Close()
						t.Fatal(err)
					}
					if err := tRoot.Remove(stageName); err != nil {
						_ = tRoot.Close()
						t.Fatal(err)
					}
					if err := tRoot.SyncDir("."); err != nil {
						_ = tRoot.Close()
						t.Fatal(err)
					}
					s.phase = phaseMoving{stagingName: stageName, stagingPath: stagingPath, moved: moved}
				}
				if err := tRoot.Close(); err != nil {
					t.Fatal(err)
				}
			}

			abortStart := len(rec.Ops())
			if err := s.Abort(); err != nil {
				t.Fatalf("Abort: %v", err)
			}
			ops := rec.Ops()
			finalDisk, err := rec.Crash(len(ops), vfs.LoseUnsynced)
			if err != nil {
				t.Fatal(err)
			}
			if tc.createTarget {
				if _, err := finalDisk.Stat(target); !errors.Is(err, fs.ErrNotExist) {
					t.Fatalf("created target survived Abort power loss: %v", err)
				}
			} else if state := assertValidCrashState(t, "final", finalDisk, target, "aborted", false); state != crashFree {
				t.Fatalf("final state after Abort power loss = %v, want free", state)
			}

			for b := abortStart; b <= len(ops); b++ {
				dLose, err := rec.Crash(b, vfs.LoseUnsynced)
				if err != nil {
					t.Fatal(err)
				}
				checkBoundaryRecovery(t, crashLabel(b, "abort-lose"), dLose, dLose, target, "aborted")

				dKeep, err := rec.At(b)
				if err != nil {
					t.Fatal(err)
				}
				checkBoundaryRecovery(t, crashLabel(b, "abort-keep"), dKeep, dKeep.Mem, target, "aborted")

				for j := max(abortStart, b-16); j < b; j++ {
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
						t.Fatal(err)
					}
					checkBoundaryRecovery(t, crashLabel(b, "abort-only-"+op.Kind.String()), dOne, dOne, target, "aborted")

					dDrop, err := rec.Crash(b, func(i int, _ vfs.Op) vfs.Fate {
						return vfs.Fate{Keep: i != targetIdx}
					})
					if err != nil {
						t.Fatal(err)
					}
					checkBoundaryRecovery(t, crashLabel(b, "abort-drop-"+op.Kind.String()), dDrop, dDrop, target, "aborted")
				}
			}
		})
	}
}

func TestRecoveryPowerLossEveryBoundary(t *testing.T) {
	stopped := vfs.NewMem()
	target := "/mnt/db"
	if err := vfs.MkdirAll(stopped, target); err != nil {
		t.Fatal(err)
	}
	s1, err := Prepare(stopped, target, "restore backup")
	if err != nil {
		t.Fatalf("Prepare 1: %v", err)
	}
	writeStageDB(t, s1, "old")
	if err := s1.closeRoot(); err != nil {
		t.Fatal(err)
	}
	tRoot, err := vfs.OpenRoot(stopped, target)
	if err != nil {
		t.Fatal(err)
	}
	namesLine, err := encodeNamesLine([]string{"shards", "wal"})
	if err != nil {
		_ = tRoot.Close()
		t.Fatal(err)
	}
	if err := appendAndSync(tRoot, MarkFileName, namesLine); err != nil {
		_ = tRoot.Close()
		t.Fatal(err)
	}
	if err := tRoot.Rename(filepath.Join(filepath.Base(s1.Dir()), "shards"), "shards"); err != nil {
		_ = tRoot.Close()
		t.Fatal(err)
	}
	if err := tRoot.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s1.releaseLock(); err != nil {
		t.Fatal(err)
	}

	rec := vfs.NewRecording(stopped)
	s2, err := Prepare(rec, target, "restore backup")
	if err != nil {
		t.Fatalf("recovery Prepare: %v", err)
	}
	writeStageDB(t, s2, "recovered")
	if err := s2.Commit(); err != nil {
		t.Fatalf("recovery Commit: %v", err)
	}
	ops := rec.Ops()
	for b := range len(ops) + 1 {
		dLose, err := rec.Crash(b, vfs.LoseUnsynced)
		if err != nil {
			t.Fatal(err)
		}
		checkBoundaryRecovery(t, crashLabel(b, "rec-lose"), dLose, dLose, target, "recovered")

		dKeep, err := rec.At(b)
		if err != nil {
			t.Fatal(err)
		}
		checkBoundaryRecovery(t, crashLabel(b, "rec-keep"), dKeep, dKeep.Mem, target, "recovered")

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
				t.Fatal(err)
			}
			checkBoundaryRecovery(t, crashLabel(b, "rec-only-"+op.Kind.String()), dOne, dOne, target, "recovered")

			dDrop, err := rec.Crash(b, func(i int, _ vfs.Op) vfs.Fate {
				return vfs.Fate{Keep: i != targetIdx}
			})
			if err != nil {
				t.Fatal(err)
			}
			checkBoundaryRecovery(t, crashLabel(b, "rec-drop-"+op.Kind.String()), dDrop, dDrop, target, "recovered")
		}
	}
}

// TestCommitSyncOrder verifies step 4 syncs the staging directory strictly
// after the last rename out of staging and strictly before step 5 syncs target
// (preventing split staging/target presence on filesystems that reorder
// directory blocks across directories).
func TestCommitSyncOrder(t *testing.T) {
	start := vfs.NewMem()
	target := "/mnt/db"
	if err := vfs.MkdirAll(start, target); err != nil {
		t.Fatal(err)
	}
	rec := vfs.NewRecording(start)
	s, err := Prepare(rec, target, "restore backup")
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	stagingDir := s.Dir()
	writeStageDB(t, s, "order")
	if err := s.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	ops := rec.Ops()
	lastRename := -1
	stageSyncAfterRename := -1
	targetSyncAfterRemove := -1
	removeStaging := -1
	for i, op := range ops {
		switch op.Kind {
		case vfs.OpRename:
			if strings.HasPrefix(op.Path, stagingDir+"/") {
				lastRename = i
			}
		case vfs.OpSyncDir:
			if lastRename >= 0 && op.Path == stagingDir && stageSyncAfterRename < 0 {
				stageSyncAfterRename = i
			}
			if removeStaging >= 0 && op.Path == target && targetSyncAfterRemove < 0 {
				targetSyncAfterRemove = i
			}
		case vfs.OpRemove:
			if op.Path == stagingDir {
				removeStaging = i
			}
		case vfs.OpCreate, vfs.OpMkdir, vfs.OpWrite, vfs.OpTruncate, vfs.OpLink, vfs.OpSync, vfs.OpSyncFailed:
		}
	}
	if lastRename < 0 {
		t.Fatal("missing OpRename from staging")
	}
	if stageSyncAfterRename < lastRename {
		t.Fatalf("missing staging OpSyncDir after last rename (lastRename=%d, stageSync=%d)", lastRename, stageSyncAfterRename)
	}
	if removeStaging < stageSyncAfterRename {
		t.Fatalf("staging removed before its post-rename sync (stageSync=%d, remove=%d)", stageSyncAfterRename, removeStaging)
	}
	if targetSyncAfterRemove < removeStaging {
		t.Fatalf("missing target OpSyncDir after removing staging (remove=%d, targetSync=%d)", removeStaging, targetSyncAfterRemove)
	}
}

// TestAbortPowerLossKeepsForeignEntry checks that the mark forgets its names
// durably before the staging directory goes. A name that was never moved, and
// that a foreign entry has, must not look moved after a power loss.
func TestAbortPowerLossKeepsForeignEntry(t *testing.T) {
	start := vfs.NewMem()
	target := "/mnt/db"
	if err := vfs.MkdirAll(start, target); err != nil {
		t.Fatal(err)
	}
	rec := vfs.NewRecording(start)
	foreign := filepath.Join(target, "wal", "foreign")
	// The foreign entry appears durably just before the move of wal/.
	writeDurableForeign := func() {
		if err := rec.Mkdir(filepath.Dir(foreign)); err != nil {
			t.Fatal(err)
		}
		f, err := rec.Create(foreign)
		if err != nil {
			t.Fatal(err)
		}
		_, werr := f.Write([]byte("keep"))
		if err := errors.Join(werr, f.Sync(), f.Close()); err != nil {
			t.Fatal(err)
		}
		for _, dir := range []string{filepath.Dir(foreign), target} {
			if err := syncDir(rec, dir); err != nil {
				t.Fatal(err)
			}
		}
	}
	fsys := &vfstest.HookFS{
		Base: rec,
		OnOpenRoot: func(base vfs.FS, dir string) (vfs.Root, error) {
			r, err := base.OpenRoot(dir)
			if err != nil || dir != target {
				return r, err
			}
			return &hookRoot{Root: r, onRename: func(oldname, newname string) error {
				if newname == "wal" {
					writeDurableForeign()
				}
				return r.Rename(oldname, newname)
			}}, nil
		},
	}
	s, err := Prepare(fsys, target, "restore backup")
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	writeStageDB(t, s, "new")
	if err := s.Commit(); err == nil {
		t.Fatal("Commit moved over a foreign entry")
	}
	abortStart := len(rec.Ops())
	if err := s.Abort(); err != nil {
		t.Fatalf("Abort: %v", err)
	}
	for b := abortStart; b <= len(rec.Ops()); b++ {
		disk, err := rec.Crash(b, vfs.LoseUnsynced)
		if err != nil {
			t.Fatal(err)
		}
		// Prepare may refuse or succeed. It must not delete the entry.
		if again, err := Prepare(disk, target, "again"); err == nil {
			if err := again.Abort(); err != nil {
				t.Fatalf("%s: Abort: %v", crashLabel(b, "foreign"), err)
			}
		}
		if got, err := vfs.ReadFile(disk, foreign); err != nil || string(got) != "keep" {
			t.Fatalf("%s: foreign entry = %q, %v", crashLabel(b, "foreign"), got, err)
		}
	}
}

// TestPowerLossBeforeMoveKeepsLaterForeignEntry crashes Commit at each boundary
// before the first move. An entry that takes a listed name after the restart
// must survive recovery, because it was never moved.
func TestPowerLossBeforeMoveKeepsLaterForeignEntry(t *testing.T) {
	start := vfs.NewMem()
	target := "/mnt/db"
	if err := vfs.MkdirAll(start, target); err != nil {
		t.Fatal(err)
	}
	rec := vfs.NewRecording(start)
	s, err := Prepare(rec, target, "restore backup")
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	writeStageDB(t, s, "new")
	commitStart := len(rec.Ops())
	if err := s.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	firstMove := slices.IndexFunc(rec.Ops(), func(op vfs.Op) bool { return op.Kind == vfs.OpRename })
	if firstMove < commitStart {
		t.Fatalf("first move at %d, Commit starts at %d", firstMove, commitStart)
	}
	foreign := filepath.Join(target, "wal", "foreign")
	for b := commitStart; b <= firstMove; b++ {
		disk, err := rec.Crash(b, vfs.LoseUnsynced)
		if err != nil {
			t.Fatal(err)
		}
		if err := disk.Mkdir(filepath.Dir(foreign)); err != nil {
			t.Fatal(err)
		}
		f, err := disk.Create(foreign)
		if err != nil {
			t.Fatal(err)
		}
		_, werr := f.Write([]byte("keep"))
		if err := errors.Join(werr, f.Close()); err != nil {
			t.Fatal(err)
		}
		// Prepare may refuse or succeed. It must not delete the entry.
		if again, err := Prepare(disk, target, "again"); err == nil {
			if err := again.Abort(); err != nil {
				t.Fatalf("%s: Abort: %v", crashLabel(b, "before-move"), err)
			}
		}
		if got, err := vfs.ReadFile(disk, foreign); err != nil || string(got) != "keep" {
			t.Fatalf("%s: foreign entry = %q, %v", crashLabel(b, "before-move"), got, err)
		}
	}
}
