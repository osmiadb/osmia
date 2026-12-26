package engine

import (
	"bytes"
	"fmt"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/datafile"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// rewriteStats are the counts of one rewrite.
type rewriteStats struct {
	// row is the row of the order that chose the rewrite.
	row Row
	// at is the place of the data file.
	at place
	// read is the size of the data file plus the bytes of the blocks that the
	// lookups in the newer and the older places read from the disk, and
	// written the sum of the sizes of the new files.
	read, written uint64
	newFiles      int
	// newValueFiles is the number of the new value files.
	newValueFiles int
	// The items: read from the slices of the data file, written into the
	// new files, and dropped: delete marks that no older place holds, and
	// items shadowed by newer places.
	itemsRead, itemsWritten, marksDropped, itemsShadowed uint64
	// keptDelete is true when at least one KindDelete survived because an
	// older data file actually holds its key. olderMinVerified is the minimum
	// Verified timestamp across all older data files holding kept-delete keys.
	keptDelete       bool
	olderMinVerified opt.Val[time.Time]
	// cuts are the numbers of the cuts of the new files, by their reason.
	cuts [cutGap + 1]int
}

// findFile returns the place of the data file of the name in s, and its run.
// ok is false when s has no such data file.
func findFile(s *manifest.State, name base.FileName) (at place, r *manifest.Run, ok bool) {
	for level := range manifest.NumLevels {
		for i, r := range s.Runs(level) {
			if _, ok := r.File(name); ok {
				return place{level: level, run: i}, r, true
			}
		}
	}
	return place{}, nil, false
}

// rewrite runs the rewrite of the data file that st names, on the state cur.
// It writes the items of the slices of the file into new data files under
// temporary names, which take the place of the file in its run, and switches
// the manifest. The caller holds e.steps. A failure breaks the engine, and
// rewrite returns the first error.
func (e *Engine) rewrite(cur *manifest.State, st step) error {
	gen := cur.Generation() + 1
	what := fmt.Sprintf("the rewrite of the data file %s into the generation %d", st.file, gen)
	at, run, ok := findFile(cur, st.file)
	if !ok {
		return e.fs.Fail(fmt.Errorf("%s: the state has no such data file", what))
	}
	in := filesOf(run, func(n base.FileName) bool { return n == st.file })[0]
	stats := rewriteStats{row: st.row, at: at, read: in.file.Size}
	drops := refDrops{}
	out, err := e.writeRewrite(cur, at, run, in, gen, &stats, drops)
	if err != nil {
		return e.fs.Fail(fmt.Errorf("%s: %w", what, err))
	}
	if dropped := stats.marksDropped + stats.itemsShadowed; stats.itemsRead != stats.itemsWritten+dropped {
		return e.fs.Fail(fmt.Errorf("%s read %d items, and wrote %d and dropped %d", what, stats.itemsRead, stats.itemsWritten, dropped))
	}
	if !isInspect(e.timeline) {
		vt := e.versions.nowTime()
		if stats.keptDelete {
			if olderV, ok := stats.olderMinVerified.Get(); ok && olderV.Before(vt) {
				vt = olderV
			}
		}
		stamp := opt.Some(vt)
		for i := range out.facts {
			out.facts[i].Verified = stamp
		}
		for i := range out.values {
			out.values[i].Verified = stamp
		}
	}
	next, err := e.rewriteState(cur, at, run, in, out, drops)
	if err != nil {
		return e.fs.Fail(fmt.Errorf("the state of %s: %w", what, err))
	}
	sum := summarizeState(next, &e.fixed)
	var checkErr error
	err = e.dir.Switch(next, out.news, func() {
		checkErr = e.checkStep(cur, next)
		e.versions.swapState(next, sum, stepWrite{kind: StepRewrite, bytes: stats.written})
	})
	if err != nil {
		return err
	}
	if checkErr != nil {
		return e.fs.Fail(fmt.Errorf("%s: %w", what, checkErr))
	}
	e.steps.setDone(stepBytes{read: stats.read, written: stats.written, files: len(out.news)})
	rewriteDone(stats)
	if st.byVerified {
		oldVersionRewritten()
	}
	return nil
}

// writeRewrite reads the items of the slices of the data file in, at the
// place at in the run r of cur, and writes them into new data files of the
// generation gen. It drops items shadowed by newer places via shadowCursor
// (keeping shadowed values and value references under the defect port), and
// drops a delete mark when no older place actually holds its key via
// olderCursor: for a run of level 0, the runs of level 0 before it and the
// levels 1 to 6. It ends the new files as a merge into the same run
// does: at DataFileSizeTarget, before a key when a slice of the run that is
// not of the data file lies between the key before it and that key, and,
// for a level from 1 to 5, before a key that would make the file overlap
// more than OverlapMax bytes of the next level. A run of level 0 has no next
// level for that cut, as the flush has none. It copies a value reference as
// it is. Before the first item, it takes the bytes of the large values of
// each group that the data file holds as values, from its properties, and
// writes the large values of each group whose bytes reach ValueSplitMin into
// new value files.
func (e *Engine) writeRewrite(cur *manifest.State, at place, r *manifest.Run, in *input, gen uint64, stats *rewriteStats, drops refDrops) (*outputs, error) {
	only, err := manifest.NewRun(slices.Clone(in.slices), []manifest.DataFile{in.file})
	if err != nil {
		return nil, err
	}
	inline, err := e.filesInline([]manifest.DataFile{in.file})
	if err != nil {
		return nil, err
	}
	var obstacles []base.Slice
	for _, s := range r.Slices() {
		if s.File != in.file.Name {
			obstacles = append(obstacles, s)
		}
	}
	var next *manifest.Run
	if at.level > 0 {
		next = runOf(cur, at.level+1)
	}
	older := at
	if rewriteAsLevel && at.level == 0 {
		older.run = 0
	}
	c := &cutter{fixed: &e.fixed, next: next, obstacles: obstacles}
	out := &outputs{e: e, gen: gen, noFilter: at.level == manifest.NumLevels-1, split: e.splitOf(inline), nextID: cur.NextValueFileID()}
	span := spanOf(in.slices)
	meter := &datafile.ReadMeter{}
	sc, err := newShadowCursor(e, cur, at, span, meter)
	if err != nil {
		return nil, err
	}
	oc := newOlderCursor(e, cur, older, span, meter)
	keepShadowed := testport.Enabled && testport.Defect(testport.KVRewriteKeepsShadowedItem)
	src := &runIter{e: e, run: only, bounds: allKeys, cache: datafile.PeekCache{}}
	lost := false
	err = func() error {
		for ok := src.First(); ok; ok = src.Next() {
			it := src.Item()
			stats.itemsRead++
			if loseItem && !lost {
				lost = true
				continue
			}
			if it.Kind == base.KindDelete {
				shadowed, serr := sc.covers(it.Key)
				if serr != nil {
					return serr
				}
				if shadowed {
					stats.itemsShadowed++
					continue
				}
				held, minV, oerr := oc.lookup(it.Key)
				if oerr != nil {
					return oerr
				}
				if !held {
					stats.marksDropped++
					continue
				}
				stats.keptDelete = true
				if v, ok := minV.Get(); ok {
					if prev, has := stats.olderMinVerified.Get(); !has || v.Before(prev) {
						stats.olderMinVerified = opt.Some(v)
					}
				}
			} else if !keepShadowed && (it.Kind == base.KindValue || it.Kind == base.KindValueRef) {
				shadowed, serr := sc.covers(it.Key)
				if serr != nil {
					return serr
				}
				if shadowed {
					stats.itemsShadowed++
					drops.add(it)
					continue
				}
			}
			if out.open() {
				if why := c.before(it.Key, out.size()); why != cutNone {
					stats.cuts[why]++
					if err := out.finish(); err != nil {
						return err
					}
				}
			}
			if !out.open() {
				c.start(it.Key)
			}
			c.add(it.Key)
			if err := out.add(it); err != nil {
				return err
			}
		}
		return src.Err()
	}()
	err = base.JoinErr(err, src.Close())
	err = base.JoinErr(err, sc.Close())
	err = base.JoinErr(err, oc.Close())
	if err == nil {
		err = out.finishAll()
	}
	if err != nil {
		return nil, out.abort(err)
	}
	stats.read += meter.Bytes()
	stats.itemsWritten = out.items
	stats.written = out.bytes
	stats.newFiles = len(out.facts)
	stats.newValueFiles = len(out.values)
	return out, nil
}

// rewriteState returns the state after the rewrite of the data file in, at
// the place at in the run r of cur, whose new files out wrote: the slices of
// the new files take the place of the slices of in, in the same run, the
// dropped shadowed value references lower their estimates, and the new value
// files join. A run with no slice left leaves its level.
func (e *Engine) rewriteState(cur *manifest.State, at place, r *manifest.Run, in *input, out *outputs, drops refDrops) (*manifest.State, error) {
	b := cur.Edit()
	setValueFiles(b, cur, drops, out)
	var ss []base.Slice
	var facts []manifest.DataFile
	for _, f := range filesOf(r, func(n base.FileName) bool { return n != in.file.Name }) {
		ss = append(ss, f.slices...)
		facts = append(facts, f.file)
	}
	ss = append(ss, out.slices...)
	facts = append(facts, out.facts...)
	if at.level > 0 {
		if err := setRun(b, at.level, ss, facts); err != nil {
			return nil, err
		}
		return e.versions.build(b)
	}
	runs := slices.Clone(cur.Runs(0))
	if len(ss) == 0 {
		runs = slices.Delete(runs, at.run, at.run+1)
	} else {
		slices.SortFunc(ss, func(a, b base.Slice) int { return bytes.Compare(a.Range.Lower, b.Range.Lower) })
		nr, err := manifest.NewRun(ss, facts)
		if err != nil {
			return nil, err
		}
		runs[at.run] = nr
	}
	if len(runs) == 0 {
		runs = nil
	}
	b.SetRuns(0, runs)
	return e.versions.build(b)
}
