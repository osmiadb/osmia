package engine

import (
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
)

// flushed is what the batches of a frozen memtable gave the engine, which
// the step of its flush reads under mu: the applied record of the memtable,
// the times of its batches with a delete of a range, and the functions that
// its batches gave Insert for their durability.
type flushed struct {
	applied   []byte
	times     []rangeTime
	onDurable []func()
}

// flush runs the flush of the frozen memtable f, with what its batches gave
// the engine, on the state cur. It first applies the range deletions of the
// memtable to each slice of cur. Then it writes the newest item of each key
// into new data files, which are a new run of the level 0, and switches the
// manifest and the memtables in one change. Then it calls the functions of
// the batches for their durability, and AfterFlush, and moves pinned
// memtables to files while their memory is above the limit. The caller
// holds stepMu. A failure breaks the engine, and flush returns the first
// error.
func (e *Engine) flush(f *mem, fd flushed, cur *manifest.State) error {
	applied, times := fd.applied, fd.times
	gen := cur.Generation() + 1
	b := cur.Edit()
	dels := f.m.OldestDeletions()
	if keepDeletedSlices {
		dels = &memtable.Deletions{}
	}
	if err := applyDeletions(b, cur, dels, times); err != nil {
		return e.fs.Fail(fmt.Errorf("the range deletions of the flush to the generation %d: %w", gen, err))
	}
	narrowed, err := b.Build()
	if err != nil {
		return e.fs.Fail(fmt.Errorf("the state of the range deletions of the flush to the generation %d: %w", gen, err))
	}
	marks := narrowed
	if marksBeforeDeletions {
		marks = cur
	}
	run, out, err := e.writeRun(f, marks, gen)
	if err != nil {
		return e.fs.Fail(fmt.Errorf("the flush to the generation %d: %w", gen, err))
	}
	if applied != nil {
		b.SetApplied(applied)
	}
	if run != nil {
		b.SetRuns(0, append(slices.Clip(narrowed.Runs(0)), run))
	}
	setValueFiles(b, narrowed, nil, out)
	next, err := e.build(b)
	if err != nil {
		return e.fs.Fail(fmt.Errorf("the state of the flush to the generation %d: %w", gen, err))
	}
	if err := e.dir.Switch(next, out.news, func() {
		hook(beforeSwap)
		e.swap(next, f)
		hook(afterSwap)
	}); err != nil {
		return err
	}
	e.done = stepBytes{written: out.bytes, files: len(out.news)}
	for _, fn := range fd.onDurable {
		fn()
	}
	if e.afterFlush != nil {
		e.afterFlush(f.m.Last())
	}
	e.mu.Lock()
	e.reported = f.m.Last()
	e.signal()
	e.mu.Unlock()
	return e.movePinned()
}

// swap makes next the state in memory, and drops the flushed memtable f from
// the list of the memtables, in one change under mu. f stays pinned while a
// snapshot holds it. A freeze that waited for the flush runs in the same
// change.
func (e *Engine) swap(next *manifest.State, f *mem) {
	if splitSwap {
		e.mu.Lock()
		e.frozen = nil
		e.mu.Unlock()
		hook(betweenChanges)
	}
	e.mu.Lock()
	e.state = next
	e.frozen = nil
	e.durable = f.m.Last()
	e.pin(f.h, f.m.Size())
	e.signal()
	if !e.freezeIfWanted() {
		e.chargeMem()
	}
	e.mu.Unlock()
}

// writeRun writes the newest item of each key of the memtable f into new
// data files of the generation gen, under temporary names, and returns the
// run of their slices and the outputs. The memtable gives no write that a
// later range deletion of it holds. writeRun drops a delete mark when no
// slice of cur holds its key, because no older item needs it to hide it: the
// new run is newer than each place of cur, which is the state after the
// range deletions of the memtable. A new file starts when the file before it
// reached DataFileSizeTarget. Before the first item, writeRun sums the large
// values of each group that it writes, from the memtable, and writes the
// large values of each group whose sum reaches ValueSplitMin into new value
// files. writeRun reads no existing file. The run is nil when the memtable
// has no item to write.
func (e *Engine) writeRun(f *mem, cur *manifest.State, gen uint64) (*manifest.Run, *outputs, error) {
	inline, err := e.memtableInline(f.m)
	if err != nil {
		return nil, nil, err
	}
	out := &outputs{e: e, gen: gen, split: e.splitOf(inline), nextID: cur.NextValueFileID()}
	at := place{level: 0, run: len(cur.Runs(0))}
	it := f.m.Newest()
	dropOne := defectOn(defectFlushDropsAnItem)
	err = func() error {
		for ok := it.First(); ok; ok = it.Next() {
			item := it.Item()
			if item.Kind == base.KindDelete && (dropDeleteMarks || !olderHolds(cur, at, item.Key)) {
				continue
			}
			if dropOne {
				dropOne = false
				continue
			}
			if out.open() && out.size() >= e.fixed.DataFileSizeTarget {
				if err := out.finish(); err != nil {
					return err
				}
			}
			if err := out.add(item); err != nil {
				return err
			}
		}
		if err := it.Err(); err != nil {
			return err
		}
		return out.finishAll()
	}()
	if cerr := it.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return nil, nil, out.abort(err)
	}
	if len(out.slices) == 0 {
		return nil, out, nil
	}
	run, err := manifest.NewRun(out.slices, out.facts)
	if err != nil {
		return nil, nil, err
	}
	return run, out, nil
}

// sliceOf returns the slice of the run r that holds key. ok is false when no
// slice holds it.
func sliceOf(r *manifest.Run, key []byte) (s base.Slice, ok bool) {
	ss := r.Slices()
	i, _ := slices.BinarySearchFunc(ss, key, func(s base.Slice, key []byte) int {
		if s.Range.Upper.After(key) {
			return 1
		}
		return -1
	})
	if i == len(ss) || !ss[i].Range.Contains(key) {
		return base.Slice{}, false
	}
	return ss[i], true
}
