package engine

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/datafile"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
)

// place is a place of the state into which a step writes: a run of level 0,
// by its index from the oldest, or a level from 1 to 6, whose run is 0.
type place struct {
	level int
	run   int
}

// olderHolds reports whether a slice of a place older than p holds key. The
// places older than the run i of level 0 are the runs of level 0 before it
// and the levels 1 to 6; an index past the last run is a new run, newer than
// each run of s. The places older than a level from 1 to 6 are the levels
// after it.
func olderHolds(s *manifest.State, p place, key []byte) bool {
	from := p.level + 1
	if p.level == 0 {
		runs := s.Runs(0)
		if !level0AsLevel {
			for _, r := range runs[:min(p.run, len(runs))] {
				if _, ok := sliceOf(r, key); ok {
					return true
				}
			}
		}
		from = 1
	}
	for level := from; level < manifest.NumLevels; level++ {
		for _, r := range s.Runs(level) {
			if _, ok := sliceOf(r, key); ok {
				return true
			}
		}
	}
	return false
}

// input is a data file that a merge takes: its facts and its slices, in the
// order of their keys. A merge takes every slice of each of its data files.
type input struct {
	file   manifest.DataFile
	slices []base.Slice
	// moved is true when the merge moves the file into the destination with
	// no rewrite.
	moved bool
}

// narrowed reports whether a range deletion narrowed the data file: the file
// has a time of a range deletion, or more than one slice.
func (in *input) narrowed() bool {
	return !in.file.RangeDeleted.IsZero() || len(in.slices) != 1
}

// filesOf returns the data files of the run r that keep returns true for,
// in the order of their first slices, each with all its slices.
func filesOf(r *manifest.Run, keep func(name base.FileName) bool) []*input {
	var out []*input
	at := map[base.FileName]*input{}
	for _, s := range r.Slices() {
		in := at[s.File]
		if in == nil {
			if !keep(s.File) {
				continue
			}
			f, _ := r.File(s.File)
			in = &input{file: f}
			at[s.File] = in
			out = append(out, in)
		}
		in.slices = append(in.slices, s)
	}
	return out
}

// sourceRun is the inputs of one run of a merge.
type sourceRun struct {
	run    *manifest.Run
	inputs []*input
	// all are the slices of the inputs, in the order of their keys, when the
	// plan needs them.
	all []base.Slice
}

// slices returns the slices of the inputs of the source, in the order of
// their keys.
func (s *sourceRun) slices() []base.Slice {
	var out []base.Slice
	for _, in := range s.inputs {
		out = append(out, in.slices...)
	}
	slices.SortFunc(out, func(a, b base.Slice) int { return bytes.Compare(a.Range.Lower, b.Range.Lower) })
	return out
}

// mergePlan is what a merge or a push-down reads, moves, and writes.
type mergePlan struct {
	kind StepKind
	// from is the level from which the data goes down: 0 for a merge of
	// level 0. to is the destination.
	from, to int
	// sources are the runs of the inputs, from the newest: for a merge of
	// level 0, the runs of level 0 from the newest, then the destination;
	// for a push-down, the level from, then the destination. The destination
	// source is the last one, and can have no input.
	sources []sourceRun
	// taken are the names of the inputs of the level from of a push-down,
	// which leave its run.
	taken map[base.FileName]bool
	// advancePos reports whether a push-down advances the level's round-robin
	// merge position. RowDensePushDown leaves it false.
	advancePos bool
}

// describe names the step, for an error.
func (p *mergePlan) describe(gen uint64) string {
	if p.kind == StepMergeLevel0 {
		return fmt.Sprintf("the merge of level 0 into the level %d of the generation %d", p.to, gen)
	}
	return fmt.Sprintf("the push-down from the level %d into the level %d of the generation %d", p.from, p.to, gen)
}

// dest returns the source of the destination.
func (p *mergePlan) dest() *sourceRun { return &p.sources[len(p.sources)-1] }

// overlapping returns the names of the data files of r that have a slice
// that overlaps one of ss.
func overlapping(r *manifest.Run, ss []base.Slice) map[base.FileName]bool {
	out := map[base.FileName]bool{}
	if r == nil {
		return out
	}
	rs := r.Slices()
	for _, s := range ss {
		i := sort.Search(len(rs), func(i int) bool { return rs[i].Range.Upper.After(s.Range.Lower) })
		for ; i < len(rs) && s.Range.Upper.After(rs[i].Range.Lower); i++ {
			out[rs[i].File] = true
		}
	}
	return out
}

// overlapBytes returns the sum of the sizes of the data files of r that
// overlap one of ss. It is 0 when r is nil.
func overlapBytes(r *manifest.Run, ss []base.Slice) uint64 {
	var n uint64
	for _, name := range slices.SortedFunc(maps.Keys(overlapping(r, ss)), base.FileName.Compare) {
		f, _ := r.File(name)
		n += f.Size
	}
	return n
}

// overlapsAny reports whether one of a overlaps one of b. Both are in the
// order of their keys, with no overlap among themselves.
func overlapsAny(a, b []base.Slice) bool {
	for _, s := range a {
		i := sort.Search(len(b), func(i int) bool { return b[i].Range.Upper.After(s.Range.Lower) })
		if i < len(b) && s.Range.Upper.After(b[i].Range.Lower) {
			return true
		}
	}
	return false
}

// runOf returns the run of the level, or nil. The levels 1 to 6 have one run
// at most.
func runOf(s *manifest.State, level int) *manifest.Run {
	if level >= manifest.NumLevels {
		return nil
	}
	if runs := s.Runs(level); len(runs) > 0 {
		return runs[0]
	}
	return nil
}

// movable reports whether the merge can move the input in, which overlaps
// no other input, into the destination with no rewrite: it is not narrowed,
// and it overlaps at most OverlapMax bytes of the level after the
// destination.
func (e *Engine) movable(s *manifest.State, to int, in *input) bool {
	if in.narrowed() {
		return false
	}
	return moveIgnoresOverlap || overlapBytes(runOf(s, to+1), in.slices) <= uint64(e.fixed.OverlapMax)
}

// planLevel0 returns the plan of the merge of level 0 into the base level:
// each run of level 0, and the data files of the base level that overlap
// them. A data file of level 0 moves when it overlaps no other input and is
// movable.
func (e *Engine) planLevel0(s *manifest.State, to int) *mergePlan {
	p := &mergePlan{kind: StepMergeLevel0, from: 0, to: to}
	runs := s.Runs(0)
	var all []base.Slice
	for i := len(runs) - 1; i >= 0; i-- {
		p.sources = append(p.sources, sourceRun{run: runs[i], inputs: filesOf(runs[i], func(base.FileName) bool { return true })})
		all = append(all, runs[i].Slices()...)
	}
	dst := runOf(s, to)
	names := overlapping(dst, all)
	p.sources = append(p.sources, sourceRun{run: dst})
	if dst != nil {
		p.dest().inputs = filesOf(dst, func(n base.FileName) bool { return names[n] })
	}
	for i := range p.sources {
		p.sources[i].all = p.sources[i].slices()
	}
	for i := range p.sources[:len(p.sources)-1] {
		for _, in := range p.sources[i].inputs {
			in.moved = !p.overlapsOther(i, in) && e.movable(s, to, in)
		}
	}
	return p
}

// overlapsOther reports whether the input in of the source i overlaps an
// input of another source.
func (p *mergePlan) overlapsOther(i int, in *input) bool {
	for j := range p.sources {
		if j != i && overlapsAny(in.slices, p.sources[j].all) {
			return true
		}
	}
	return false
}

// planPushDown returns the plan of the push-down from the level: when
// chosenFile is set (RowDensePushDown), that single file without moving
// subsequent files or advancing the merge position; otherwise the data file
// that the merge position chooses, plus any following movable non-overlapping
// files.
func (e *Engine) planPushDown(s *manifest.State, from int, chosenFile opt.Val[base.FileName]) *mergePlan {
	to := from + 1
	src, dst := runOf(s, from), runOf(s, to)
	files := filesOf(src, func(base.FileName) bool { return true })
	var k int
	advancePos := true
	if name, ok := chosenFile.Get(); ok {
		advancePos = false
		k = slices.IndexFunc(files, func(in *input) bool { return in.file.Name == name })
		if k < 0 {
			return nil
		}
	} else {
		k = chosen(src, files, s.MergePosition(from))
	}
	p := &mergePlan{kind: StepPushDown, from: from, to: to, taken: map[base.FileName]bool{}, advancePos: advancePos}
	first := files[k]
	names := overlapping(dst, first.slices)
	if len(names) == 0 && e.movable(s, to, first) {
		for _, in := range files[k:] {
			if in != first && (!advancePos || len(overlapping(dst, in.slices)) > 0 || !e.movable(s, to, in)) {
				break
			}
			in.moved = true
			p.taken[in.file.Name] = true
			p.sources = append(p.sources, sourceRun{run: src, inputs: []*input{in}})
		}
		p.sources = append(p.sources, sourceRun{run: dst})
		return p
	}
	p.taken[first.file.Name] = true
	p.sources = append(p.sources, sourceRun{run: src, inputs: []*input{first}})
	p.sources = append(p.sources, sourceRun{run: dst})
	if dst != nil {
		p.dest().inputs = filesOf(dst, func(n base.FileName) bool { return names[n] })
	}
	return p
}

// chosen returns the index in files, the data files of the run r in the
// order of their first slices, of the file that a push-down chooses: the
// file of the first slice that holds a key after the merge position, or the
// first file when no slice does, or when the position is the start of the
// level.
func chosen(r *manifest.Run, files []*input, pos manifest.Position) int {
	name := r.Slices()[0].File
	if key, ok := pos.Key(); ok {
		after := base.KeyAfter(key)
		ss := r.Slices()
		if i := sort.Search(len(ss), func(i int) bool { return ss[i].Range.Upper.After(after) }); i < len(ss) {
			name = ss[i].File
		}
	}
	return slices.IndexFunc(files, func(in *input) bool { return in.file.Name == name })
}

// mergeStats are the counts and the sizes of one merge or push-down.
type mergeStats struct {
	kind     StepKind
	from, to int
	// readFrom and readTo are the sums of the sizes of the inputs that the
	// step rewrote, of the level from and of the destination. moved is the
	// sum of the sizes of the moved files, and written of the new files.
	readFrom, readTo, moved, written uint64
	movedFiles, newFiles             int
	// newValueFiles is the number of the new value files.
	newValueFiles int
	// largestTo is the size of the largest input of the destination, and
	// baseTarget, for a merge of level 0, the target of the base level, or
	// BaseSize when the base level is level 6.
	largestTo, baseTarget uint64
	// The items: read from the inputs, written into the new files, and
	// dropped: an older item of a key, or a delete mark that no older place
	// needs.
	itemsRead, itemsWritten, shadowed, marksDropped uint64
	// cuts are the numbers of the cuts of the new files, by their reason.
	cuts [cutGap + 1]int
}

// merge runs the merge of level 0, or the push-down that st names, on the
// state cur. For RowDensePushDown and RowDenseLevel0, it re-measures live
// hidden bytes before writing any output file, writing only a manifest Hidden
// update when measured hidden bytes are under half of the step's read bytes
// (or falling back to RowMergeLevel0 when level 0 already holds
// Level0MergeRuns runs). The caller holds e.steps. A failure breaks the
// engine, and merge returns the first error.
func (e *Engine) merge(cur *manifest.State, st step) (Row, error) {
	gen := cur.Generation() + 1
	var p *mergePlan
	var baseTarget uint64
	switch st.kind {
	case StepMergeLevel0:
		t := targetsOf(cur, &e.fixed)
		p = e.planLevel0(cur, t.base)
		baseTarget = t.size[t.base]
		if t.base == manifest.NumLevels-1 {
			baseTarget = uint64(e.fixed.BaseSize)
		}
	case StepPushDown:
		p = e.planPushDown(cur, st.level, st.chosenFile())
		if p == nil {
			return st.row, e.fs.Fail(fmt.Errorf("the push-down from level %d into the generation %d: the state has no data file %s", st.level, gen, st.file))
		}
	case StepNone, StepFlush, StepRewrite, StepRewriteValue:
		return st.row, e.fs.Fail(fmt.Errorf("the merge got the step %v", st.kind))
	}
	what := p.describe(gen)
	var measuredRead uint64
	if st.row == RowDensePushDown || st.row == RowDenseLevel0 {
		meter := &datafile.ReadMeter{}
		planRead := densePlanReadBytes(p)
		var totalHidden uint64
		updates := map[base.FileName]uint64{}
		if st.row == RowDensePushDown {
			in := p.sources[0].inputs[0]
			h, err := measureFileHidden(e, cur, place{level: st.level}, in, meter)
			if err != nil {
				return st.row, e.fs.Fail(fmt.Errorf("%s: measure hidden bytes: %w", what, err))
			}
			totalHidden = h
			updates[in.file.Name] = h
		} else {
			runs := cur.Runs(0)
			for i := len(runs) - 1; i >= 0; i-- {
				src := &p.sources[len(runs)-1-i]
				for _, in := range src.inputs {
					if in.file.DeleteMarks == 0 {
						continue
					}
					h, err := measureFileHidden(e, cur, place{level: 0, run: i}, in, meter)
					if err != nil {
						return st.row, e.fs.Fail(fmt.Errorf("%s: measure hidden bytes: %w", what, err))
					}
					totalHidden = addSat(totalHidden, h)
					updates[in.file.Name] = h
				}
			}
		}
		measuredRead = meter.Bytes()
		if !atLeastHalf(totalHidden, planRead) {
			if st.row == RowDenseLevel0 && int64(len(cur.Runs(0))) >= e.fixed.Level0MergeRuns {
				st.row = RowMergeLevel0
			} else {
				return st.row, writeHiddenUpdate(e, cur, st.level, updates, measuredRead)
			}
		}
	}
	stats := mergeStats{kind: p.kind, from: p.from, to: p.to, baseTarget: baseTarget}
	drops := refDrops{}
	out, err := e.writeMerge(cur, p, gen, &stats, drops)
	if err != nil {
		return st.row, e.fs.Fail(fmt.Errorf("%s: %w", what, err))
	}
	if dropped := stats.shadowed + stats.marksDropped; stats.itemsRead != stats.itemsWritten+dropped {
		return st.row, e.fs.Fail(fmt.Errorf("%s read %d items, and wrote %d and dropped %d", what, stats.itemsRead, stats.itemsWritten, dropped))
	}
	next, err := e.mergeState(cur, p, out, drops)
	if err != nil {
		return st.row, e.fs.Fail(fmt.Errorf("the state of %s: %w", what, err))
	}
	sum := summarizeState(next, &e.fixed)
	var checkErr error
	err = e.dir.Switch(next, out.news, func() {
		checkErr = e.checkStep(cur, next)
		e.versions.swapState(next, sum, stepWrite{kind: st.kind, bytes: stats.written})
	})
	if err != nil {
		return st.row, err
	}
	if checkErr != nil {
		return st.row, e.fs.Fail(fmt.Errorf("%s: %w", what, checkErr))
	}
	e.steps.setDone(stepBytes{read: stats.readFrom + stats.readTo + measuredRead, written: stats.written, files: len(out.news)})
	stepDone(stats)
	return st.row, nil
}

// writeMerge reads the inputs of p that do not move, from the newest
// source, and writes the newest item of each key into new data files of the
// generation gen. It drops a delete mark when no slice of a place older than
// the destination holds its key. It ends a new file when the file reached
// DataFileSizeTarget, before a key that would make the file overlap more
// than OverlapMax bytes of the level after the destination, and before a key
// when a slice of the destination that is not a new file lies between the
// key before it and that key. It copies a value reference as it is, and adds
// to drops each reference that it reads and does not write. Before the
// first item, it sums the large values of each group that the inputs that it
// reads hold as values, from their properties, and writes the large values
// of each group whose sum reaches ValueSplitMin into new value files.
func (e *Engine) writeMerge(cur *manifest.State, p *mergePlan, gen uint64, stats *mergeStats, drops refDrops) (*outputs, error) {
	var read []manifest.DataFile
	var verified opt.Val[time.Time]
	inspect := isInspect(e.timeline)
	for i := range p.sources {
		for _, in := range p.sources[i].inputs {
			if !in.moved {
				read = append(read, in.file)
				if !inspect {
					vt, ok := in.file.Verified.Get()
					if !ok || vt.IsZero() {
						vt = cur.NewestTime()
					}
					if prev, has := verified.Get(); !has || vt.Before(prev) {
						verified = opt.Some(vt)
					}
				}
			}
		}
	}
	inline, err := e.filesInline(read)
	if err != nil {
		return nil, err
	}
	out := &outputs{e: e, gen: gen, noFilter: p.to == manifest.NumLevels-1, split: e.splitOf(inline), nextID: cur.NextValueFileID(), verified: verified}
	var srcs []base.Iterator
	var obstacles []base.Slice
	for i := range p.sources {
		src := &p.sources[i]
		var ss []base.Slice
		var facts []manifest.DataFile
		for _, in := range src.inputs {
			if in.moved {
				stats.moved += in.file.Size
				stats.movedFiles++
				obstacles = append(obstacles, in.slices...)
				continue
			}
			ss = append(ss, in.slices...)
			facts = append(facts, in.file)
			if i == len(p.sources)-1 {
				stats.readTo += in.file.Size
				stats.largestTo = max(stats.largestTo, in.file.Size)
			} else {
				stats.readFrom += in.file.Size
			}
		}
		if len(ss) == 0 {
			continue
		}
		slices.SortFunc(ss, func(a, b base.Slice) int { return bytes.Compare(a.Range.Lower, b.Range.Lower) })
		r, err := manifest.NewRun(ss, facts)
		if err != nil {
			return nil, err
		}
		srcs = append(srcs, &runIter{e: e, run: r, bounds: allKeys, cache: datafile.PeekCache{}})
	}
	if dst := p.dest(); dst.run != nil {
		in := map[base.FileName]bool{}
		for _, f := range dst.inputs {
			in[f.file.Name] = true
		}
		for _, s := range dst.run.Slices() {
			if !in[s.File] {
				obstacles = append(obstacles, s)
			}
		}
	}
	slices.SortFunc(obstacles, func(a, b base.Slice) int { return bytes.Compare(a.Range.Lower, b.Range.Lower) })
	c := &cutter{fixed: &e.fixed, next: runOf(cur, p.to+1), obstacles: obstacles}
	at := place{level: p.to}
	lost := false
	if mergeKeepsOlder || defectOn(defectMergeKeepsOlderItem) {
		slices.Reverse(srcs)
	}
	err = mergeItems(srcs, stats, drops, func(it base.Item) error {
		if it.Kind == base.KindDelete && (dropMergeMarks || !olderHolds(cur, at, it.Key)) {
			stats.marksDropped++
			return nil
		}
		if loseItem && !lost {
			lost = true
			return nil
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
		return out.add(it)
	})
	for _, src := range srcs {
		err = base.JoinErr(err, src.Close())
	}
	if err == nil {
		err = out.finishAll()
	}
	if err != nil {
		return nil, out.abort(err)
	}
	stats.itemsWritten = out.items
	stats.written = out.bytes
	stats.newFiles = len(out.facts)
	stats.newValueFiles = len(out.values)
	return out, nil
}

// mergeItems calls fn with the newest item of each key of the sources, which
// are from the newest, in the order of the keys. It counts each item that it
// reads, and each older item of a key, which it drops, and adds such an item
// to drops when it is a value reference. fn must not keep the item after it
// returns. The caller closes the sources.
func mergeItems(srcs []base.Iterator, stats *mergeStats, drops refDrops, fn func(base.Item) error) error {
	m := newMerge(srcs, false)
	for i, src := range srcs {
		if src.First() {
			m.items[i] = src.Item()
			m.h.Push(i)
			stats.itemsRead++
			continue
		}
		if err := src.Err(); err != nil {
			return err
		}
	}
	var key []byte
	for {
		top, ok := m.h.Peek()
		if !ok {
			return nil
		}
		if err := fn(m.items[top]); err != nil {
			return err
		}
		// The item of each source is valid until the source moves, so the
		// key stays in a buffer of its own while the sources move.
		key = append(key[:0], m.items[top].Key...)
		for {
			i, ok := m.h.Peek()
			if !ok || !bytes.Equal(m.items[i].Key, key) {
				break
			}
			if i != top {
				stats.shadowed++
				drops.add(m.items[i])
			}
			if m.srcs[i].Next() {
				m.items[i] = m.srcs[i].Item()
				stats.itemsRead++
				m.h.Fix(0)
				continue
			}
			if err := m.srcs[i].Err(); err != nil {
				return err
			}
			m.h.Pop()
		}
	}
}

// cutReason is the reason to end a new file before a key.
type cutReason int

const (
	cutNone cutReason = iota
	// cutSize: the file reached DataFileSizeTarget.
	cutSize
	// cutOverlap: the key would make the file overlap more than OverlapMax
	// bytes of the level after the destination.
	cutOverlap
	// cutGap: a slice of the destination that is not a new file lies between
	// the last key of the file and the key.
	cutGap
)

// cutter decides where a merge ends its new files. It follows the keys of
// the current file: its first key and its last key, and the data files of
// the level after the destination that the range of the file overlaps.
type cutter struct {
	fixed *base.Fixed
	// next is the run of the level after the destination, or nil.
	next *manifest.Run
	// obstacles are the slices of the destination after the step that are
	// not new files, in the order of their keys: the slices of the
	// destination that are not inputs, and the slices of the moved files. No
	// key of the merge is in one of them.
	obstacles []base.Slice
	// o is the index of the first obstacle that is not before the last key.
	o int

	last []byte
	// counted are the data files of next that the file overlaps, and
	// overlap the sum of their sizes. j is the index of the first slice of
	// next that the file does not overlap.
	counted map[base.FileName]bool
	overlap uint64
	j       int
}

// start starts a new file at key.
func (c *cutter) start(key []byte) {
	c.counted = map[base.FileName]bool{}
	c.overlap = 0
	c.j = 0
	if c.next != nil {
		ss := c.next.Slices()
		c.j = sort.Search(len(ss), func(i int) bool { return ss[i].Range.Upper.After(key) })
	}
}

// grow returns the slices of next, from j, that a file to key would overlap
// and does not overlap yet, and the sum of the sizes of their data files that
// the file does not overlap yet.
func (c *cutter) grow(key []byte) (n int, added uint64) {
	if c.next == nil {
		return 0, 0
	}
	ss := c.next.Slices()
	seen := map[base.FileName]bool{}
	for n = 0; c.j+n < len(ss) && bytes.Compare(ss[c.j+n].Range.Lower, key) <= 0; n++ {
		name := ss[c.j+n].File
		if c.counted[name] || seen[name] {
			continue
		}
		seen[name] = true
		f, _ := c.next.File(name)
		added += f.Size
	}
	return n, added
}

// before returns the reason to end the current file, of size bytes, before
// key, or cutNone.
func (c *cutter) before(key []byte, size int64) cutReason {
	if size >= c.fixed.DataFileSizeTarget {
		return cutSize
	}
	for c.o < len(c.obstacles) && !c.obstacles[c.o].Range.Upper.After(c.last) {
		c.o++
	}
	if !noGapCut && c.o < len(c.obstacles) && bytes.Compare(c.obstacles[c.o].Range.Lower, key) < 0 {
		return cutGap
	}
	if _, added := c.grow(key); added > 0 && c.overlap+added > uint64(c.fixed.OverlapMax) {
		return cutOverlap
	}
	return cutNone
}

// add adds key, the next key of the current file.
func (c *cutter) add(key []byte) {
	c.last = append(c.last[:0], key...)
	if c.next == nil {
		return
	}
	n, added := c.grow(key)
	ss := c.next.Slices()
	for _, s := range ss[c.j : c.j+n] {
		c.counted[s.File] = true
	}
	c.j += n
	c.overlap += added
}

// mergeState returns the state after the merge p, whose new files out wrote:
// the inputs leave their runs, the new files and the moved files join the
// destination, and a push-down moves the merge position of its level to the
// largest key of the data files that it took. The estimates of the value
// files go down by the references drops, and the new value files join.
func (e *Engine) mergeState(cur *manifest.State, p *mergePlan, out *outputs, drops refDrops) (*manifest.State, error) {
	b := cur.Edit()
	setValueFiles(b, cur, drops, out)
	ss := slices.Clone(out.slices)
	facts := slices.Clone(out.facts)
	var largest []byte
	for _, src := range p.sources[:len(p.sources)-1] {
		for _, in := range src.inputs {
			if p.kind == StepPushDown && p.advancePos {
				key, err := e.largestKey(in.file)
				if err != nil {
					return nil, err
				}
				if bytes.Compare(key, largest) > 0 {
					largest = key
				}
			}
			if in.moved {
				ss = append(ss, in.slices...)
				facts = append(facts, in.file)
			}
		}
	}
	dst := p.dest()
	if dst.run != nil {
		in := map[base.FileName]bool{}
		for _, f := range dst.inputs {
			in[f.file.Name] = true
		}
		for _, f := range filesOf(dst.run, func(n base.FileName) bool { return !in[n] }) {
			ss = append(ss, f.slices...)
			facts = append(facts, f.file)
		}
	}
	if err := setRun(b, p.to, ss, facts); err != nil {
		return nil, err
	}
	switch p.kind {
	case StepMergeLevel0:
		b.SetRuns(0, nil)
	case StepPushDown:
		var rest []base.Slice
		var restFacts []manifest.DataFile
		for _, f := range filesOf(runOf(cur, p.from), func(n base.FileName) bool { return !p.taken[n] }) {
			rest = append(rest, f.slices...)
			restFacts = append(restFacts, f.file)
		}
		if err := setRun(b, p.from, rest, restFacts); err != nil {
			return nil, err
		}
		if p.advancePos {
			b.SetMergePosition(p.from, manifest.PositionAt(largest))
		}
	case StepNone, StepFlush, StepRewrite, StepRewriteValue:
		return nil, errors.New("a merge has the kind of another step")
	}
	return e.versions.build(b)
}

// setRun sets the run of the level, from 1 to 6, to the slices ss, in any
// order, and the data files that they show: no run when there is no slice.
func setRun(b *manifest.Builder, level int, ss []base.Slice, facts []manifest.DataFile) error {
	if len(ss) == 0 {
		b.SetRuns(level, nil)
		return nil
	}
	slices.SortFunc(ss, func(a, b base.Slice) int { return bytes.Compare(a.Range.Lower, b.Range.Lower) })
	r, err := manifest.NewRun(ss, facts)
	if err != nil {
		return err
	}
	b.SetRuns(level, []*manifest.Run{r})
	return nil
}

// largestKey returns the largest key of the data file, from its properties.
func (e *Engine) largestKey(f manifest.DataFile) ([]byte, error) {
	rd, err := e.tables.reader(f)
	if err != nil {
		return nil, err
	}
	return rd.Properties().Largest, nil
}

// allKeys is the range of every key.
var allKeys = base.Range{Upper: base.NoUpper()}
