//go:build osmiatest

package columnar

import (
	"math/rand/v2"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
)

// TestANewDirectoryOutlivesAPowerLoss opens a Store in a durable parent,
// installs a file, and loses each change that no sync covers. The Store
// must open again with the file. Its directory does not exist before the
// first Open, or exists with a name that is not durable, as a stop of the
// process during an earlier Open leaves it.
func TestANewDirectoryOutlivesAPowerLoss(t *testing.T) {
	for _, made := range []bool{false, true} {
		t.Run(map[bool]string{false: "new", true: "not durable"}[made], func(t *testing.T) {
			testANewDirectoryOutlivesAPowerLoss(t, made)
		})
	}
}

func testANewDirectoryOutlivesAPowerLoss(t *testing.T, made bool) {
	start := vfs.NewMem()
	if err := start.Mkdir("shard"); err != nil {
		t.Fatal(err)
	}
	disk := vfs.NewRecording(start)
	if made {
		if err := disk.Mkdir(testDir); err != nil {
			t.Fatal(err)
		}
	}
	rows := genRows(rand.New(rand.NewPCG(9, 16)), genOptions{tenants: 1, perTenant: 20})
	var h halts
	s, err := Open(disk, testDir, nil, h.options())
	if err != nil {
		t.Fatal(err)
	}
	infos := seal(t, s, 10, allColumns, rows)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	after, err := disk.Crash(len(disk.Ops()), vfs.LoseUnsynced)
	if err != nil {
		t.Fatal(err)
	}
	s = openStore(t, after, []LivePart{{TableID: 10, Hash: infos[0].Hash}}, h.options())
	snap := s.Snapshot()
	defer snap.Close()
	checkRows(t, rows, readTable(t, snap, 10, columnIDs(allColumns)))
}
