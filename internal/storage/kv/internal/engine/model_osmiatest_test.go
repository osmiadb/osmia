//go:build osmiatest

package engine_test

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/engine"
	"github.com/osmiadb/osmia/internal/storage/kv/kvtest"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// stopSeeds are the seeds of the lists that the model test records, each of
// stopOps operations. The test stops the disk at each boundary of each
// recording, so the lists are short.
var stopSeeds = []uint64{1, 2, 3, 4, 5, 6}

const stopOps = 150

// TestTheEngineMatchesTheModelAfterAStop records lists with steps at random
// places, and stops the disk at each boundary of each recording. After each
// stop, the engine that opens holds exactly the batches of the last flush
// that ended, or the batches of the flush that ran at the stop (SE-1), and its directory holds only the manifest, the files that it
// names, and the lock file (SE-5). The fates of a stop lose and keep the
// changes of the names of one directory in any order.
func TestTheEngineMatchesTheModelAfterAStop(t *testing.T) {
	for _, seed := range stopSeeds {
		r, err := kvtest.Record(openStore(modelFixed()), modelOptions(seed, stopOps))
		if err != nil {
			t.Fatal(err)
		}
		if err := testworkers.Each(r.Boundaries(), r.CheckStop); err != nil {
			t.Fatal(err)
		}
		t.Logf("the recording of the seed %d has %d boundaries", seed, r.Boundaries())
	}
}

// TestTheModelTestFindsAFlushThatDropsDeleteMarks gives a list to an engine
// whose flush drops every delete mark, also when an older run holds a value
// of the key. The value comes back, and a read finds it.
func TestTheModelTestFindsAFlushThatDropsDeleteMarks(t *testing.T) {
	engine.SetDropDeleteMarks(true)
	t.Cleanup(func() { engine.SetDropDeleteMarks(false) })
	err := kvtest.Run(openStore(modelFixed()), vfs.NewMem(), modelOptions(modelSeeds[0], modelOps))
	if !errors.Is(err, kvtest.ErrMismatch) {
		t.Fatalf("the model test of the engine with the defect returned %v, want an error with %v", err, kvtest.ErrMismatch)
	}
}

// TestExactFindsAFlushThatTheRunnerDidNotHearOf gives a list to an adapter
// that also flushes after each Write, and gives the engine no BeforeFlush
// and no AfterFlush, so that the runner hears of no flush. A stop after such
// a flush leaves batches of a flush that the runner did not hear of, and
// the option Exact finds them.
func TestExactFindsAFlushThatTheRunnerDidNotHearOf(t *testing.T) {
	open := func(fsys vfs.FS, dir string, o kv.Options) (kv.Store, error) {
		o.BeforeFlush, o.AfterFlush = nil, nil
		s, err := openStore(modelFixed())(fsys, dir, o)
		if err != nil {
			return nil, err
		}
		return flushEachWrite{s.(*store)}, nil
	}
	r, err := kvtest.Record(open, modelOptions(stopSeeds[0], stopOps/3))
	if err != nil {
		t.Fatal(err)
	}
	if err := testworkers.Each(r.Boundaries(), r.CheckStop); !errors.Is(err, kvtest.ErrMismatch) {
		t.Fatalf("the stops of the adapter with the defect returned %v, want an error with %v", err, kvtest.ErrMismatch)
	}
}

// flushEachWrite is a store that freezes the active memtable and runs a step
// after each Write, without telling the runner.
type flushEachWrite struct{ *store }

func (s flushEachWrite) WriteBatch(writes []kvtest.Write, applied []byte) error {
	if err := s.store.WriteBatch(writes, applied); err != nil {
		return err
	}
	if err := s.e.Freeze(); err != nil {
		return err
	}
	_, err := s.e.Step()
	return err
}

// record runs the list of o on the engine with the fixed values f, on a new
// recording, and returns the operations of the disk.
func record(f base.Fixed, o kvtest.Options) ([]vfs.Op, error) {
	rec := vfs.NewRecording(vfs.NewMem())
	if err := kvtest.Run(openStore(f), rec, o); err != nil {
		return nil, err
	}
	return rec.Ops(), nil
}

// sameOps returns an error that names the first operation of the disk that
// differs between a and b, or nil when they are the same.
func sameOps(a, b []vfs.Op) error {
	for i := range min(len(a), len(b)) {
		x, y := a[i], b[i]
		if x.Kind != y.Kind || x.Path != y.Path || x.NewPath != y.NewPath || x.Offset != y.Offset || !bytes.Equal(x.Data, y.Data) {
			return fmt.Errorf("the operation %d of the disk is %v in one run and %v in the other", i, x, y)
		}
	}
	if len(a) != len(b) {
		return fmt.Errorf("one run made %d operations of the disk, and the other %d", len(a), len(b))
	}
	return nil
}

// TestTwoRunsOfOneListMakeTheSameDisk runs each list twice, each time on a
// new disk, and compares the operations of the disk: the same names, in the
// same order, with the same bytes. So the names of the data files are the
// same (SE-9).
func TestTwoRunsOfOneListMakeTheSameDisk(t *testing.T) {
	for _, seed := range modelSeeds {
		o := modelOptions(seed, modelOps)
		a, err := record(modelFixed(), o)
		if err != nil {
			t.Fatal(err)
		}
		b, err := record(modelFixed(), o)
		if err != nil {
			t.Fatal(err)
		}
		if err := sameOps(a, b); err != nil {
			t.Fatalf("the seed %d: %v", seed, err)
		}
	}
}

// TestTheComparisonOfTwoRunsFindsAnotherFile runs one list with two targets
// of the size of a data file. The flushes cut the files at other places, and
// the comparison finds it.
func TestTheComparisonOfTwoRunsFindsAnotherFile(t *testing.T) {
	o := modelOptions(modelSeeds[0], modelOps)
	a, err := record(modelFixed(), o)
	if err != nil {
		t.Fatal(err)
	}
	f := modelFixed()
	f.DataFileSizeTarget *= 2
	b, err := record(f, o)
	if err != nil {
		t.Fatal(err)
	}
	if err := sameOps(a, b); err == nil {
		t.Fatal("the comparison found no difference between two runs that cut the data files at other places")
	}
}
