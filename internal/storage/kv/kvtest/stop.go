//go:build osmiatest

package kvtest

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv"
)

// Recording is a run of a list of operations on a vfs.Recording, with what
// the check of a stop at each boundary of the recording needs.
type Recording struct {
	open Factory
	o    Options
	ops  []Op
	rec  *vfs.Recording
	// disk is the recording of the run.
	disk []vfs.Op
	// h holds the batches of the run.
	h History
	// starts[i] is the boundary at the start of the operation i, and
	// starts[len(ops)] is the boundary at the start of the last Close.
	starts []int
	// promises are the Flushes and the Closes of the run, and flushes the
	// flushes that the Store reported through BeforeFlush and AfterFlush,
	// each in their order.
	promises, flushes []flush
}

// flush is a Flush or a Close of the Store in a run, or a flush that the
// Store reported.
type flush struct {
	// start is the boundary at its start, and end is the boundary after it
	// returned.
	start, end int
	// batches is the number of the batches that are durable after it.
	batches int
}

// Record runs the operations of the list of o on a new vfs.Recording, as
// Run does, and returns the recording.
func Record(open Factory, o Options) (*Recording, error) {
	ops := generate(o)
	r := &Recording{open: open, o: o, ops: ops, rec: vfs.NewRecording(vfs.NewMem())}
	// The goroutine of a flush of the Store calls flushing and flushed, so
	// mu guards flushStart and flushes. One flush runs at a time.
	var mu sync.Mutex
	start, flushStart := 0, 0
	run := &runner{
		open:     open,
		fsys:     r.rec,
		at:       func(int) { r.starts = append(r.starts, len(r.rec.Ops())) },
		starting: func() { start = len(r.rec.Ops()) },
		durable: func(batches int) {
			r.promises = append(r.promises, flush{start: start, end: len(r.rec.Ops()), batches: batches})
		},
		flushing: func() {
			mu.Lock()
			defer mu.Unlock()
			flushStart = len(r.rec.Ops())
		},
		flushed: func(batches int) {
			mu.Lock()
			defer mu.Unlock()
			r.flushes = append(r.flushes, flush{start: flushStart, end: len(r.rec.Ops()), batches: batches})
		},
	}
	if err := run.run(ops); err != nil {
		return nil, describe(o.Seed, ops, err)
	}
	r.h = run.h
	r.disk = r.rec.Ops()
	return r, nil
}

// Boundaries returns the number of the boundaries of the recording. The
// boundaries are 0 to Boundaries()-1.
func (r *Recording) Boundaries() int { return len(r.disk) + 1 }

// CheckStop stops the disk at the boundary b of the recording with each
// fate, opens the Store on the disk that the stop leaves, and compares it
// with the model. The fates decide what the disk keeps of each operation
// that was not durable at b: none of them, all of them, a random subset
// from the seed and b, or all of them with the last write torn. The applied
// record of the Store names a batch j. j is not before the last Flush or
// Close that returned before b, and the keys of the Store are the state
// after batch j. With Exact, j is the batch of the last flush that the Store
// reported as ended before b, or of a flush that it reported as started and
// not ended at b.
//
// CheckStop is safe for concurrent use. The error of a failed check names
// the seed, the boundary, and the fate, and lists the operations.
func (r *Recording) CheckStop(b int) error {
	promised, _ := durableAt(r.promises, b)
	durable, running := durableAt(r.flushes, b)
	// Two fates that decide the same for each operation leave the same
	// disk, so the check runs once for them. At a boundary where every
	// operation is durable, each fate leaves the same disk.
	checked := map[string]bool{}
	for _, f := range r.fates(b) {
		var decided strings.Builder
		disk, err := r.rec.Crash(b, func(i int, op vfs.Op) vfs.Fate {
			fate := f.crash(i, op)
			fmt.Fprintf(&decided, "%d:%t:%d;", i, fate.Keep, fate.Torn)
			return fate
		})
		if err != nil {
			return fmt.Errorf("stop at boundary %d: %w", b, err)
		}
		if checked[decided.String()] {
			continue
		}
		checked[decided.String()] = true
		if err := r.checkDisk(disk, promised, durable, running); err != nil {
			return fmt.Errorf("the run of the seed %d, stopped at boundary %d of %d during operation %d after %s, with the fate %q: %w\nthe operations of the seed %d:\n%s",
				r.o.Seed, b, len(r.disk), r.opAt(b), r.diskOpBefore(b), f.name, err, r.o.Seed, formatOps(r.ops))
		}
	}
	return nil
}

// durableAt returns the number of the batches that the last of flushes
// that ended before the boundary b made durable. It also returns the number
// of the batches of one of flushes that ran at b, or the first number when
// none ran.
func durableAt(flushes []flush, b int) (durable, running int) {
	running = -1
	for _, f := range flushes {
		switch {
		case f.end <= b:
			durable = f.batches
		case f.start <= b:
			running = f.batches
		}
	}
	if running < 0 {
		running = durable
	}
	return durable, running
}

// checkDisk opens the Store on disk, and compares it with the model, as
// CheckStop says.
func (r *Recording) checkDisk(disk *vfs.Mem, promised, durable, running int) (err error) {
	s, err := r.open(disk, dir, kv.Options{})
	if err != nil {
		return fmt.Errorf("open the store: %w", err)
	}
	defer func() {
		if cerr := s.Close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("close the store: %w", cerr))
		}
	}()
	record, err := s.Applied()
	if err != nil {
		return fmt.Errorf("read the applied record: %w", err)
	}
	j, err := batchOf(record)
	switch {
	case err != nil:
		return mismatch("%v", err)
	case j > r.h.Batches():
		return mismatch("the applied record names batch %d, and the run wrote %d batches", j, r.h.Batches())
	case j < promised:
		return mismatch("the store holds the batches up to %d, and a Flush or a Close made the batches up to %d durable", j, promised)
	case r.o.Exact && j != durable && j != running:
		return mismatch("the store holds the batches up to %d, want exactly the batches up to %d of the last flush that ended, or up to %d of the flush that ran", j, durable, running)
	}
	got, err := scan(s, nil, nil)
	if err != nil {
		return err
	}
	if want := r.h.After(j).Scan(nil, nil); !slices.Equal(got, want) {
		return mismatch("the store, whose applied record names batch %d, holds %s, want the state after batch %d, %s", j, formatPairs(got), j, formatPairs(want))
	}
	return nil
}

// opAt returns the index of the operation of the list that ran at the
// boundary b, or the number of the operations for the last Close.
func (r *Recording) opAt(b int) int {
	i := 0
	for k, start := range r.starts {
		if start <= b {
			i = k
		}
	}
	return i
}

// diskOpBefore describes the operation of the disk before the boundary b.
func (r *Recording) diskOpBefore(b int) string {
	if b == 0 {
		return "no operation of the disk"
	}
	return r.disk[b-1].String()
}

// fate is a Crash with a name.
type fate struct {
	name  string
	crash vfs.Crash
}

// fates returns the fates of a stop at the boundary b.
func (r *Recording) fates(b int) []fate {
	return []fate{
		{"lose each operation that is not durable", vfs.LoseUnsynced},
		{"keep each operation that is not durable", vfs.KeepUnsynced},
		{"keep, lose, or tear each operation that is not durable at random", randomFate(rand.New(rand.NewPCG(r.o.Seed, uint64(b))))},
		{"keep each operation that is not durable, with a torn last write", tornLastWrite(r.disk[:b])},
	}
}

// randomFate keeps, loses, or tears each operation at random. It keeps or
// loses each change of a name on its own, as a file system that does not
// keep the changes of the names in their order can.
func randomFate(r *rand.Rand) vfs.Crash {
	return func(_ int, op vfs.Op) vfs.Fate {
		f := vfs.Fate{Keep: r.IntN(2) == 0}
		if op.Kind == vfs.OpWrite && f.Keep && len(op.Data) > 1 && r.IntN(2) == 0 {
			f.Torn = 1 + r.IntN(len(op.Data)-1)
		}
		return f
	}
}

// tornLastWrite returns the Crash after the operations ops that keeps each
// operation that is not durable, and keeps only the first half of the data
// of the last write, when that write is not durable.
func tornLastWrite(ops []vfs.Op) vfs.Crash {
	last := -1
	for i, op := range ops {
		if op.Kind == vfs.OpWrite && len(op.Data) >= 2 {
			last = i
		}
	}
	return func(i int, op vfs.Op) vfs.Fate {
		if i == last {
			return vfs.Fate{Keep: true, Torn: len(op.Data) / 2}
		}
		return vfs.Fate{Keep: true}
	}
}
