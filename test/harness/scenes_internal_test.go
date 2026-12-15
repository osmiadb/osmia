package harness

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/osmiadb/osmia/test/harness/check"
)

// TestTraceTellsAKillInACommitAndASharedSync checks the scenes of the WAL of
// a server from a trace: a kill after the write of a frame of entries of
// transactions and before its sync, and a sync that makes a frame with two or
// more entries durable. The frame of the entry at LSN 1 starts the catalog,
// before the server serves, so a kill at its sync is not in a commit.
func TestTraceTellsAKillInACommitAndASharedSync(t *testing.T) {
	start := traceLine{Op: traceWrite, File: "1.wal", Off: 64, Len: 10, First: 1, Entries: 1}
	one := traceLine{Op: traceWrite, File: "1.wal", Off: 74, Len: 10, First: 2, Entries: 1}
	two := traceLine{Op: traceWrite, File: "1.wal", Off: 84, Len: 20, First: 3, Entries: 2}
	sync := traceLine{Op: traceSync, File: "1.wal"}
	kill := traceLine{Op: traceKill, File: "1.wal"}
	for _, tc := range []struct {
		name   string
		trace  []traceLine
		commit bool
		shared int
	}{
		{"a kill at the sync of the frame that starts the catalog", []traceLine{start, kill}, false, 0},
		{"a kill at the sync of a frame of one transaction", []traceLine{start, sync, one, kill}, true, 0},
		{"a kill at the sync of a frame of two transactions", []traceLine{start, sync, one, sync, two, kill}, true, 0},
		{"a kill after the sync of a frame of two transactions", []traceLine{start, sync, two, sync, kill}, false, 1},
		{"two syncs of frames of two transactions", []traceLine{start, sync, two, sync, one, sync, two, sync}, false, 2},
		{"a sync of a segment with no frame", []traceLine{sync, {Op: traceWrite, File: "2.wal", Len: 32}, sync}, false, 0},
	} {
		if got := killedInCommit(tc.trace); got != tc.commit {
			t.Errorf("%s: killedInCommit = %t, want %t", tc.name, got, tc.commit)
		}
		if got := sharedSyncs(tc.trace); got != tc.shared {
			t.Errorf("%s: sharedSyncs = %d, want %d", tc.name, got, tc.shared)
		}
	}
}

// TestTheScenesOfAServerProcessComeBackFromItsFile checks that the counts of
// the scenes that a server process writes come back, that a process that
// wrote no file, as after a kill, has no count, and that a file that is not
// a JSON object of counts is an error.
func TestTheScenesOfAServerProcessComeBackFromItsFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "life-0.scenes")
	writeScenes(path)
	s, err := readScenes(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range check.BatchScenes {
		if _, ok := s[name]; !ok {
			t.Errorf("the counts %v have no count of the scene %s", s, name)
		}
	}
	if s, err := readScenes(filepath.Join(dir, "none")); err != nil || len(s) != 0 {
		t.Errorf("readScenes of no file = %v, %v, want no count and no error", s, err)
	}
	bad := filepath.Join(dir, "bad")
	if err := os.WriteFile(bad, []byte("[1]"), 0o644); err != nil {
		t.Fatal(err)
	}
	if s, err := readScenes(bad); err == nil {
		t.Errorf("readScenes of a file that is not an object of counts = %v, want an error", s)
	}
}
