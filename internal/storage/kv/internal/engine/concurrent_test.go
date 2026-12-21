package engine

import (
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// The concurrent test writes versions of one state. The batch of the version
// v sets each key to a value that names v, except the key v mod
// versionKeys, which it deletes. So a read that sees whole batches sees the
// state of one version, and a read that sees a part of a batch sees a mix.

// versionKeys is the number of the keys of the versions.
const versionKeys = 12

func versionKey(i int) string { return fmt.Sprintf("key%02d", i) }

// versionBatch returns the operations of the version v.
func versionBatch(v int) []memtable.Op {
	var ops []memtable.Op
	for i := range versionKeys {
		if i == v%versionKeys {
			ops = append(ops, del(versionKey(i)))
			continue
		}
		ops = append(ops, set(versionKey(i), fmt.Sprintf("%d/%d/%s", v, i, strings.Repeat("x", i*8))))
	}
	return ops
}

// checkVersion reads the snapshot s, and returns the version that it holds.
// It fails unless the snapshot reads the whole state of one version, and its
// applied record names that version.
func checkVersion(s *Snapshot) (int, error) {
	got, err := contents(s)
	if err != nil {
		return 0, err
	}
	rec, err := s.Applied()
	if err != nil {
		return 0, err
	}
	if len(got) == 0 && rec == nil {
		return 0, nil
	}
	v, err := strconv.Atoi(string(rec))
	if err != nil {
		return 0, fmt.Errorf("the snapshot has the applied record %q", rec)
	}
	for i := range versionKeys {
		value, found := got[versionKey(i)]
		if i == v%versionKeys {
			if found {
				return 0, fmt.Errorf("the snapshot of the version %d holds the deleted key %s", v, versionKey(i))
			}
			continue
		}
		if want := fmt.Sprintf("%d/%d/%s", v, i, strings.Repeat("x", i*8)); !found || value != want {
			return 0, fmt.Errorf("the snapshot of the version %d holds %q, %t at %s, want %q", v, value, found, versionKey(i), want)
		}
	}
	if len(got) != versionKeys-1 {
		return 0, fmt.Errorf("the snapshot of the version %d holds %d keys, want %d", v, len(got), versionKeys-1)
	}
	return v, nil
}

// versions is the number of the versions that the writer writes.
const versions = 300

// TestReadersOnSnapshotsSeeWholeBatchesWhileTheWriterWritesAndFlushes runs
// readers on several goroutines. Each makes snapshots, reads each of them
// whole, and closes it, while the test goroutine writes the versions and
// runs a freeze and a flush every few versions. Each snapshot reads the
// state of one version, and a reader never sees an older version after a
// newer one (SE-2). The race detector checks the memory of the engine.
func TestReadersOnSnapshotsSeeWholeBatchesWhileTheWriterWritesAndFlushes(t *testing.T) {
	e := mustOpen(t, options(vfs.NewMem(), testFixed(), nil))
	readWhileWriting(t, e, func() (bool, error) { return e.Step() })
	if len(e.versions.current().Runs(0)) < 10 {
		t.Fatalf("the writer made %d runs, want 10 or more", len(e.versions.current().Runs(0)))
	}
}

// readWhileWriting runs readers on several goroutines, which check that
// each snapshot reads the state of one version, and never an older version
// after a newer one, while the test goroutine writes the versions into e. It
// freezes the active memtable every 7 versions, and calls step every 11.
func readWhileWriting(t *testing.T, e *Engine, step func() (bool, error)) {
	t.Helper()
	var done atomic.Bool
	calls := testworkers.Start(4, func(int) error {
		seen := 0
		for {
			finished := done.Load()
			s, err := e.View()
			if err != nil {
				return err
			}
			v, err := checkVersion(s)
			if cerr := s.Close(); err == nil {
				err = cerr
			}
			if err != nil {
				return err
			}
			if v < seen {
				return fmt.Errorf("a snapshot read the version %d after the version %d", v, seen)
			}
			seen = v
			if finished {
				if v != versions {
					return fmt.Errorf("a snapshot after the last batch read the version %d, want %d", v, versions)
				}
				return nil
			}
		}
	})
	var werr error
	for v := 1; v <= versions && werr == nil; v++ {
		werr = e.Write(versionBatch(v), []byte(strconv.Itoa(v)))
		if werr == nil && v%7 == 0 {
			werr = e.Freeze()
		}
		if werr == nil && v%11 == 0 {
			_, werr = step()
		}
	}
	done.Store(true)
	if err := calls.Wait(); err != nil {
		t.Fatal(err)
	}
	if werr != nil {
		t.Fatal(werr)
	}
}

// TestTheCheckOfVersionsFindsAPartOfABatch writes a version as two
// batches, so that a snapshot between them sees a mix of two versions.
func TestTheCheckOfVersionsFindsAPartOfABatch(t *testing.T) {
	e := mustOpen(t, options(vfs.NewMem(), testFixed(), nil))
	mustWrite(t, e, "1", versionBatch(1)...)
	ops := versionBatch(2)
	mustWrite(t, e, "2", ops[:len(ops)/2]...)
	if v, err := checkVersion(mustView(t, e)); err == nil {
		t.Fatalf("the check passed a snapshot of a part of a batch, as the version %d", v)
	}
}
