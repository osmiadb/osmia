package kv_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/kv/kvtest"
)

// The lists of the model test come from fixed seeds and have fixed sizes, so
// that the test does the same in each run, and is short. modelSeeds are the
// seeds of the lists without a stop, each of modelOps operations.
var modelSeeds = []uint64{1, 2, 3, 4}

const modelOps = 300

// TestTheStoreMatchesTheModel gives lists of operations to the Store and to
// the model, on a disk in memory, and compares each read. The Store gives
// the runner the steps of its task, and tells it of each flush.
func TestTheStoreMatchesTheModel(t *testing.T) {
	for _, seed := range modelSeeds {
		if err := kvtest.Run(openStepped(t, modelFixed()), vfs.NewMem(), kvtest.Options{Seed: seed, Ops: modelOps, Exact: true}); err != nil {
			t.Fatal(err)
		}
	}
}

// TestTheModelTestFindsAWrongRead gives a list of operations to a store with
// a defect that changes what a read returns. The model test reports that
// the store does not match the model.
func TestTheModelTestFindsAWrongRead(t *testing.T) {
	defects := []struct {
		name   string
		defect func(kv.Store) kv.Store
	}{
		{"a view that reads a later write", func(s kv.Store) kv.Store { return liveViews{s} }},
		{"a delete of a range that removes a later set of the same batch", func(s kv.Store) kv.Store { return rangeDeletionsLast{s} }},
	}
	for _, d := range defects {
		t.Run(d.name, func(t *testing.T) {
			err := kvtest.Run(withDefect(openStepped(t, modelFixed()), d.defect), vfs.NewMem(), kvtest.Options{Seed: modelSeeds[0], Ops: modelOps, Exact: true})
			if !errors.Is(err, kvtest.ErrMismatch) {
				t.Fatalf("the model test of the store with the defect returned %v, want an error with %v", err, kvtest.ErrMismatch)
			}
		})
	}
}

// TestTheListsOfTheModelTestHaveEachOperation checks that the lists of the
// model test have each kind of operation: a write, a flush, the open of a
// View, a read of a key and a scan, through a View and through the Store,
// the close of a View, a close and an open of the Store, a step, and a move
// of the clock.
func TestTheListsOfTheModelTestHaveEachOperation(t *testing.T) {
	kinds := map[kvtest.OpKind]int{}
	reads := map[bool]int{}
	for _, seed := range modelSeeds {
		for _, o := range kvtest.Generate(seed, modelOps) {
			kinds[o.Kind]++
			if o.Kind == kvtest.OpGet || o.Kind == kvtest.OpScan {
				reads[o.View != 0]++
			}
		}
	}
	for k := kvtest.OpWrite; k <= kvtest.OpAdvance; k++ {
		if kinds[k] == 0 {
			t.Errorf("the lists of the model test have no operation of the kind %d", k)
		}
	}
	if reads[true] == 0 || reads[false] == 0 {
		t.Errorf("the lists of the model test read through a View %d times and through the Store %d times, want both", reads[true], reads[false])
	}
}

// TestTheGroupsOfTheKeysChangeNoRead gives the lists of the model test to
// Stores whose functions of the groups differ: the groups of the Table /
// State layer, one group for every key, and a group for each key. The
// fixed values make the long values of the lists large values, which the
// engine moves into value files by group. Each Store matches the model, so
// the groups change no read. The Store with one group writes value files.
func TestTheGroupsOfTheKeysChangeNoRead(t *testing.T) {
	f := modelFixed()
	f.LargeValueThreshold = 64
	f.ValueSplitMin = 256
	f.ValueChunkSize = 64
	f.ValueFileSizeTarget = 1 << 10
	groups := []struct {
		name  string
		group func(key []byte) int
	}{
		{"the groups of the table / state layer", keyspace.Group},
		{"one group", func([]byte) int { return 0 }},
		{"a group for each key", func(key []byte) int { return len(key) }},
	}
	for _, g := range groups {
		t.Run(g.name, func(t *testing.T) {
			open := openSteppedWith(t, f, g.group)
			values := 0
			for _, seed := range modelSeeds {
				disk := vfs.NewMem()
				if err := kvtest.Run(open, disk, kvtest.Options{Seed: seed, Ops: modelOps, Exact: true}); err != nil {
					t.Fatal(err)
				}
				names, err := disk.List("kv")
				if err != nil {
					t.Fatal(err)
				}
				for _, n := range names {
					if strings.HasSuffix(n, ".value") {
						values++
					}
				}
			}
			t.Logf("the stores have %d value files at their ends", values)
			if g.name == "one group" && values == 0 {
				t.Error("the stores with one group have no value file at their ends, so the test moves no value")
			}
		})
	}
}
