//go:build osmiatest

package kv_test

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/kv/kvtest"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// stopSeeds are the seeds of the lists that the model test records, each of
// stopOps operations. The model test stops the disk at each boundary of each
// recording, so the lists are short.
var stopSeeds = []uint64{1, 2, 3}

const stopOps = 80

// checkEveryStop records the list of the options on a Store that f opens,
// and checks a stop at each boundary of the recording. It returns the
// number of the boundaries.
func checkEveryStop(f kvtest.Factory, o kvtest.Options) (int, error) {
	r, err := kvtest.Record(f, o)
	if err != nil {
		return 0, err
	}
	return r.Boundaries(), testworkers.Each(r.Boundaries(), r.CheckStop)
}

// TestTheStoreMatchesTheModelAfterAStop records lists of operations on the
// Store, and stops the disk at each boundary of each recording. After each
// stop, the Store that opens holds exactly the batches of the last flush
// that ended, and no part of a later batch. The random fates of a stop keep
// or lose each change of a name on its own: the Store does not rely on a
// file system that keeps the changes of the names in their order.
func TestTheStoreMatchesTheModelAfterAStop(t *testing.T) {
	for _, seed := range stopSeeds {
		n, err := checkEveryStop(openStepped(t, modelFixed()), kvtest.Options{Seed: seed, Ops: stopOps, Exact: true})
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("the recording of the seed %d has %d boundaries", seed, n)
	}
}

// TestTheModelTestFindsAFlushThatIsNotDurable gives a list of operations to
// a store whose Flush makes nothing durable. Each read without a stop
// matches the model, so only a stop shows the defect: the Store that opens
// after it lacks batches that a Flush returned for.
func TestTheModelTestFindsAFlushThatIsNotDurable(t *testing.T) {
	f := withDefect(openStepped(t, modelFixed()), func(s kv.Store) kv.Store { return noFlush{s} })
	o := kvtest.Options{Seed: stopSeeds[0], Ops: stopOps, Exact: true}
	if err := kvtest.Run(f, vfs.NewMem(), o); err != nil {
		t.Fatalf("without a stop, the model test of the store with the defect failed: %v", err)
	}
	if _, err := checkEveryStop(f, o); !errors.Is(err, kvtest.ErrMismatch) {
		t.Fatalf("the model test of the store with the defect returned %v, want an error with %v", err, kvtest.ErrMismatch)
	}
}

// TestExactFindsAFlushThatTheStoreDoesNotReport gives a list of operations
// to a store that flushes after each Write, and calls neither BeforeFlush
// nor AfterFlush. The store passes the model test without the option
// Exact, which takes only the Flushes and the Closes as points at which
// batches become durable, and fails it with Exact, because a stop leaves the
// batches of a flush that the store did not report.
func TestExactFindsAFlushThatTheStoreDoesNotReport(t *testing.T) {
	f := unreported(withDefect(openStepped(t, modelFixed()), func(s kv.Store) kv.Store { return flushEachWrite{s} }))
	o := kvtest.Options{Seed: stopSeeds[0], Ops: stopOps / 3}
	if _, err := checkEveryStop(f, o); err != nil {
		t.Fatalf("without Exact: %v", err)
	}
	o.Exact = true
	if _, err := checkEveryStop(f, o); !errors.Is(err, kvtest.ErrMismatch) {
		t.Fatalf("with Exact, the model test returned %v, want an error with %v", err, kvtest.ErrMismatch)
	}
}

// noFlush is a Store whose Flush returns at once and makes no batch
// durable. So an open after a stop loses the batches that the last Flush
// made durable, unless the Store flushed them on its own.
type noFlush struct{ kv.Store }

func (noFlush) Flush() error { return nil }

// flushEachWrite is a Store that flushes after each Write. It breaks no
// property of the contract, which lets a Store hold the batches after the
// last Flush after a stop.
type flushEachWrite struct{ kv.Store }

func (s flushEachWrite) Write(b *kv.Batch) error {
	if err := s.Store.Write(b); err != nil {
		return err
	}
	return s.Flush()
}

// unreported returns the function that opens a Store with f, with no
// BeforeFlush and no AfterFlush in its options, so that the Store reports
// no flush.
func unreported(f kvtest.Factory) kvtest.Factory {
	return func(fsys vfs.FS, dir string, o kv.Options) (kv.Store, error) {
		o.BeforeFlush, o.AfterFlush = nil, nil
		return f(fsys, dir, o)
	}
}
