package engine

import (
	"fmt"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
)

// flushed is what the batches of a frozen memtable gave the engine, which
// the step of its flush reads under mu: the applied record of the memtable,
// the times of its batches with a delete of a range, the oldest write time
// in LiveTimeline mode, and the functions that its batches gave Insert for
// their durability.
type flushed struct {
	applied     []byte
	times       []rangeTime
	oldestWrite time.Time
	onDurable   []func()
}

// flush runs the flush of the frozen memtable f, with what its batches gave
// the engine, on the state cur. It first applies the range deletions of the
// memtable to each slice of cur. Then it writes the newest item of each key
// into new data files, which are a new run of the level 0, and switches the
// manifest and the memtables in one change. Then it calls the functions of
// the batches for their durability, and AfterFlush, and moves pinned
// memtables to files while their memory is above the limit. The caller
// holds e.steps. A failure breaks the engine, and flush returns the first
// error.
func (e *Engine) flush(f *mem, fd flushed, cur *manifest.State, releaseStep func()) error {
	applied, times := fd.applied, fd.times
	gen := cur.Generation() + 1
	b := cur.Edit()
	dels := f.m.OldestDeletions()
	var rawDels []memtable.Deletion
	if keepDeletedSlices {
		dels = &memtable.Deletions{}
	} else {
		rawDels = f.m.AllDeletions()
	}
	if err := applyDeletions(b, cur, dels, rawDels, times); err != nil {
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
	var verified opt.Val[time.Time]
	if !isInspect(e.timeline) {
		vt := fd.oldestWrite
		if vt.IsZero() {
			vt = e.versions.nowTime()
		}
		verified = opt.Some(vt)
	}
	run, out, err := e.writeRun(f, marks, gen, verified)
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
	next, err := e.versions.build(b)
	if err != nil {
		return e.fs.Fail(fmt.Errorf("the state of the flush to the generation %d: %w", gen, err))
	}
	sum := summarizeState(next, &e.fixed)
	var froze bool
	if err := e.dir.Switch(next, out.news, func() {
		hook(beforeSwap)
		froze = e.swap(next, f, sum, stepWrite{kind: StepFlush, bytes: out.bytes})
		hook(afterSwap)
	}); err != nil {
		return err
	}
	if froze {
		e.tell()
	}
	e.steps.setDone(stepBytes{written: out.bytes, files: len(out.news)})
	if releaseStep != nil {
		releaseStep()
	} else if e.releaseStep != nil {
		e.releaseStep()
	}
	for _, fn := range fd.onDurable {
		fn()
	}
	if e.afterFlush != nil {
		e.afterFlush(f.m.Last())
	}
	e.versions.markReported(f.m.Last())
	return e.movePinned()
}

// swap makes next the state in memory, and drops the flushed memtable f from
// the list of the memtables, in one change under versionState.mu. f stays
// pinned while a snapshot holds it. A freeze that waited for the flush runs
// in the same change when no Reservation is open and no FlushBusy waiter holds
// its slot. Otherwise it waits until both conditions end.
func (e *Engine) swap(next *manifest.State, f *mem, sum stateSummary, w stepWrite) bool {
	if splitSwap {
		e.versions.clearFrozenForSplit()
		hook(betweenChanges)
	}
	return e.versions.installFlush(next, f, sum, w)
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
func (e *Engine) writeRun(f *mem, cur *manifest.State, gen uint64, verified opt.Val[time.Time]) (*manifest.Run, *outputs, error) {
	inline, err := e.memtableInline(f.m)
	if err != nil {
		return nil, nil, err
	}
	out := &outputs{e: e, gen: gen, split: e.splitOf(inline), nextID: cur.NextValueFileID(), verified: verified}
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
	err = base.JoinErr(err, it.Close())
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
