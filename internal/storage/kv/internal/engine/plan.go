package engine

import (
	"bytes"
	"fmt"
	"maps"
	"math"
	"slices"
	"sort"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/datafile"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/disk"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/valuefile"
)

// Result is what a call of StepIfRoom did.
type Result struct {
	// Kind is the kind of the next step, and Row the row of the order that
	// chose it. Kind is StepNone when there was no step.
	Kind StepKind
	Row  Row
	// MayWrite is the most bytes that the step may write: the raw bytes of
	// the items of its input, a fixed amount for each item, and a fixed
	// amount for each file that it may write. Raw and Items are the raw
	// bytes and the number of the items of the input.
	MayWrite   int64
	Raw, Items uint64
	// NoRoom is true when the disk lacked free space for the step (MayWrite,
	// or the encoded next manifest for a zero-output value-file rewrite), so
	// the step did not run.
	NoRoom bool
	// Read and Written are the bytes of the files that the step read and
	// wrote, and Files the number of the files that it wrote, when it ran. A
	// flush reads no file.
	Read, Written uint64
	Files         int
	// Full is true for a flush of a memtable that a Write froze because it
	// was full.
	Full bool
}

// Ran reports whether the step ran.
func (r Result) Ran() bool { return r.Kind != StepNone && !r.NoRoom }

// stepBytes is what a step that ended read and wrote. The step sets it, and
// the caller of the step reads it, both with stepGate.mu held.
type stepBytes struct {
	read, written uint64
	files         int
}

// StepIfRoom runs the next step, as Step does, when the disk has room for
// it: when its free space is at least the bytes that the step may write (or
// the encoded next manifest for a zero-output value-file rewrite). It reads
// the free space after it chose the step, and before the step writes. When
// the free space is less, optional rows yield once, and if a frozen memtable
// waits, StepIfRoom runs StepFlush directly (ignoring Level0RunsMax) when the
// flush fits. When no step fits, it runs no step and reports NoRoom: that is
// not a failure. A disk whose file system cannot read its free space has
// room. A failed read of the free space breaks the engine.
func (e *Engine) StepIfRoom() (Result, error) {
	e.steps.lock()
	r, err := e.step(true, anyStep, true, nil)
	e.steps.unlock()
	if r.Kind == StepFlush && err == nil {
		e.pool.mem.notifyFreed()
	} else if err != nil {
		notifyIfBroken(e)
	}
	return r, err
}

// StepIfRoomWhile runs the next step, as StepIfRoom does, only while a
// frozen memtable waits for its flush when frozen is true, and only while
// none waits when it is false. Otherwise it runs no step, and reports no
// step (StepNone). It decides with the lock of the steps held, so two
// owners that share the steps, one for each value of frozen, never run a
// step of the other.
func (e *Engine) StepIfRoomWhile(frozen bool) (Result, error) {
	e.steps.lock()
	when := whileUnfrozen
	if frozen {
		when = whileFrozen
	}
	r, err := e.step(true, when, true, nil)
	e.steps.unlock()
	if r.Kind == StepFlush && err == nil {
		e.pool.mem.notifyFreed()
	} else if err != nil {
		notifyIfBroken(e)
	}
	return r, err
}

// roomReading is a single free-space reading of the engine directory.
type roomReading struct {
	// avail is the free space in bytes. It holds no value when the file
	// system cannot read its free space.
	avail opt.Val[uint64]
}

// readRoom reads the free space of the directory path on fs.
func readRoom(fs *disk.FS, path string) (roomReading, error) {
	avail, ok, err := fs.Avail(path)
	if err != nil || !ok {
		return roomReading{}, err
	}
	return roomReading{avail: opt.Some(avail)}, nil
}

// fits reports whether a step that may write need bytes fits within r.
func (r roomReading) fits(need int64) bool {
	avail, ok := r.avail.Get()
	return !ok || avail >= uint64(max(need, 0))
}

// chosenStep binds a chosen step and its Result bound to the step snapshot
// on which it was planned.
type chosenStep struct {
	st  step
	r   Result
	cur *manifest.State
	f   *mem
	fd  flushed
}

// withBound returns c updated for st with its bound input and cut count.
func (c chosenStep) withBound(st step, fixed *base.Fixed, in boundInput, cuts int) chosenStep {
	c.st = st
	c.r = Result{Kind: st.kind, Row: st.row, MayWrite: boundOf(fixed, in, cuts), Raw: in.raw, Items: in.items}
	return c
}

// asFlush returns c replaced with StepFlush for c.f.
func (c chosenStep) asFlush(fixed *base.Fixed) chosenStep {
	return c.withBound(step{kind: StepFlush, row: RowFlush}, fixed, flushInput(c.f), 0)
}

// tryFlushFallback replaces c with StepFlush when a frozen memtable waits
// and the flush fits in space. It ignores Level0RunsMax.
func (c chosenStep) tryFlushFallback(fixed *base.Fixed, space roomReading) (chosenStep, bool) {
	if c.f == nil {
		return c, false
	}
	fl := c.asFlush(fixed)
	if !space.fits(fl.r.MayWrite) {
		return c, false
	}
	return fl, true
}

// flushInput returns the bound input for flushing f.
func flushInput(f *mem) boundInput {
	return boundInput{raw: f.m.RawBytes(), items: f.m.Writes()}
}

// room reports whether the disk of the engine has at least need bytes of
// free space.
func (e *Engine) room(need int64) (bool, error) {
	space, err := readRoom(e.fs, e.path)
	if err != nil {
		return false, err
	}
	return space.fits(need), nil
}

// boundInput is what the bound of a step counts of its input: the raw bytes
// of its items (base.Fixed.RawBytes), and the number of its items.
type boundInput struct {
	raw, items uint64
}

// plus returns the sum of a and b.
func (a boundInput) plus(b boundInput) boundInput {
	return boundInput{raw: addSat(a.raw, b.raw), items: addSat(a.items, b.items)}
}

// dataInput returns the input of the data file f, from the manifest.
func dataInput(f manifest.DataFile) boundInput { return boundInput{raw: f.RawBytes, items: f.Items} }

// valueInput returns the input of the value file f, from the manifest: its
// values, and twice its size less the bytes of its values as their raw
// bytes. Each value of the file has its record and its key in the file, and
// its raw bytes count the record and the key twice. So the keys have at
// most the size less the bytes of the values, and the raw bytes have at most
// the size and the keys once more.
func valueInput(f manifest.ValueFile) boundInput {
	return boundInput{raw: addSat(f.Size, f.Size-min(f.ValueBytes, f.Size)), items: f.Values}
}

// inputOf returns the input of the step st on the state cur, with the frozen
// memtable f, and the cuts of its output: a flush reads the writes of its
// memtable, a merge the data files that it rewrites, and a rewrite its file.
func (e *Engine) inputOf(cur *manifest.State, st step, f *mem) (boundInput, int) {
	switch st.kind {
	case StepFlush:
		return flushInput(f), 0
	case StepMergeLevel0, StepPushDown:
		var p *mergePlan
		if st.kind == StepMergeLevel0 {
			p = e.planLevel0(cur, targetsOf(cur, &e.fixed).base)
		} else {
			p = e.planPushDown(cur, st.level, st.chosenFile())
		}
		if p == nil {
			return boundInput{}, 0
		}
		var in boundInput
		var ss []base.Slice
		inputs := map[base.FileName]bool{}
		for i := range p.sources {
			for _, x := range p.sources[i].inputs {
				inputs[x.file.Name] = true
				if !x.moved {
					in = in.plus(dataInput(x.file))
					ss = append(ss, x.slices...)
				}
			}
		}
		return in, cutsIn(cur, p.to, spanOf(ss), inputs)
	case StepRewrite:
		if at, r, ok := findFile(cur, st.file); ok {
			in := filesOf(r, func(n base.FileName) bool { return n == st.file })[0]
			return dataInput(in.file), rewriteCuts(cur, at, r, in)
		}
	case StepRewriteValue:
		if vf, ok := cur.ValueFile(st.value); ok {
			return valueInput(vf), 0
		}
	case StepNone:
	}
	return boundInput{}, 0
}

// rewriteCuts returns the cuts of the rewrite of the data file in, at the
// place at in the run r of cur.
func rewriteCuts(cur *manifest.State, at place, r *manifest.Run, in *input) int {
	span := spanOf(in.slices)
	cuts := len(slicesIn(r, span)) - len(in.slices)
	if at.level > 0 {
		cuts += len(overlapping(runOf(cur, at.level+1), []base.Slice{{Range: span}}))
	}
	return cuts
}

// itemOverheadOf returns the most bytes beyond its raw bytes that a step
// writes for one item of its input: what a data file holds for an item
// (datafile.ItemOverhead), and, when the step moves its large value into a
// value file, the reference in the data file in place of the value and the
// entry of the value in the table of the value file. The raw bytes of the
// large value count its record and its key in the value file.
func itemOverheadOf(fixed *base.Fixed) uint64 {
	if defectOn(defectBoundOfRawBytes) {
		return 0
	}
	return uint64(max(datafile.ItemOverhead(*fixed), 0)) + base.ValueRefSize + valuefile.ValueOverhead
}

// fileOverheadOf returns the most bytes that one new file of a step holds
// beyond its items: datafile.FileOverhead, which is more than
// valuefile.FileOverhead.
func fileOverheadOf(fixed *base.Fixed) uint64 {
	if noFileOverhead || defectOn(defectBoundOfRawBytes) {
		return 0
	}
	return max(uint64(max(datafile.FileOverhead(*fixed), 0)), valuefile.FileOverhead)
}

// filesMaxOf returns the most files that a step with the input in and the
// cuts may write. A step starts a new data file after the item at which the
// file reached DataFileSizeTarget, and at each of the cuts: a slice of the
// destination that lies in the range of the input and is not an input, and
// a data file of the level after the destination that overlaps that range.
// The Size of a data file is at most the bound of its items so far
// (datafile.FileOverhead and datafile.ItemOverhead), so a file that ends at
// the target has a share of the raw bytes and of the item overheads of the
// input of at least DataFileSizeTarget less the overhead of a file. A data
// file holds one item at least. A step starts a new value file after the
// value at which the file reached ValueFileSizeTarget, and for each group
// that it moves into value files, which has ValueSplitMin raw bytes or more.
func filesMaxOf(fixed *base.Fixed, in boundInput, cuts int) uint64 {
	budget := addSat(in.raw, mulSat(in.items, itemOverheadOf(fixed)))
	sized := in.items
	if target, cf := uint64(max(fixed.DataFileSizeTarget, 0)), fileOverheadOf(fixed); target > cf {
		sized = min(sized, budget/(target-cf))
	}
	per := func(target int64) uint64 { return in.raw / uint64(max(target, 1)) }
	values := min(in.items, addSat(per(fixed.ValueFileSizeTarget), per(fixed.ValueSplitMin))+1)
	return addSat(addSat(sized, uint64(max(cuts, 0))+1), values)
}

// boundForOf returns the bound of the bytes of a step with the input in that
// writes files new files: the raw bytes of the input, itemOverheadOf for each
// of its items, and fileOverheadOf for each new file.
func boundForOf(fixed *base.Fixed, in boundInput, files uint64) uint64 {
	return addSat(addSat(in.raw, mulSat(in.items, itemOverheadOf(fixed))), mulSat(files, fileOverheadOf(fixed)))
}

// checkBytes returns an error when the step r on the state cur wrote more
// bytes than its bound (SE-11): the raw bytes of the items of its input, a
// fixed amount for each of them, and a fixed amount for each file that it
// wrote. It also returns an error when the step wrote more files than its
// bound before it counted, and when a step that is not a flush may write
// more than the bound of its kind that StepBytesMax takes on cur. A failed
// check breaks the engine, in each build. A memtable takes writes until its freeze, so the
// check of a flush is only its own bound.
func (e *Engine) checkBytes(cur *manifest.State, r Result) error {
	in := boundInput{raw: r.Raw, items: r.Items}
	var err error
	switch {
	case r.Written > boundForOf(&e.fixed, in, uint64(max(r.Files, 0))):
		err = fmt.Errorf("the %s wrote %d bytes in %d files, more than its bound of %d bytes for %d items of %d raw bytes (SE-11)", r.Kind, r.Written, r.Files, boundForOf(&e.fixed, in, uint64(max(r.Files, 0))), r.Items, r.Raw)
	case r.Written > uint64(max(r.MayWrite, 0)):
		err = fmt.Errorf("the %s wrote %d bytes in %d files, more than the %d bytes that it may write (SE-11)", r.Kind, r.Written, r.Files, r.MayWrite)
	case r.Kind != StepFlush && r.MayWrite > boundsOfState(cur, &e.fixed).of(r.Kind):
		err = fmt.Errorf("the %s may write %d bytes, more than the %d bytes of its bound in the threshold of the steps", r.Kind, r.MayWrite, boundsOfState(cur, &e.fixed).of(r.Kind))
	}
	if err != nil {
		return e.fs.Fail(err)
	}
	return nil
}

// boundOf returns the most bytes that a step with the input in and the cuts
// may write: boundForOf for the most files that it may write.
func boundOf(fixed *base.Fixed, in boundInput, cuts int) int64 {
	return int64(min(boundForOf(fixed, in, filesMaxOf(fixed, in, cuts)), math.MaxInt64))
}

// addSat returns a + b, or the largest uint64 when the sum is larger.
func addSat(a, b uint64) uint64 {
	if a > math.MaxUint64-b {
		return math.MaxUint64
	}
	return a + b
}

// spanOf returns the range from the lower bound of the first of ss up to the
// upper bound of the last of ss, which are in the order of their keys. It is
// empty when ss is.
func spanOf(ss []base.Slice) base.Range {
	if len(ss) == 0 {
		return base.Range{Upper: base.UpperAt(nil)}
	}
	sorted := slices.Clone(ss)
	slices.SortFunc(sorted, func(a, b base.Slice) int { return bytes.Compare(a.Range.Lower, b.Range.Lower) })
	r := base.Range{Lower: sorted[0].Range.Lower, Upper: sorted[0].Range.Upper}
	for _, sl := range sorted[1:] {
		last, ok := r.Upper.Key()
		if !ok {
			break
		}
		if u, ok := sl.Range.Upper.Key(); !ok || bytes.Compare(u, last) > 0 {
			r.Upper = sl.Range.Upper
		}
	}
	return r
}

// slicesIn returns the slices of the run r that overlap the range span.
func slicesIn(r *manifest.Run, span base.Range) []base.Slice {
	if r == nil || span.IsEmpty() {
		return nil
	}
	rs := r.Slices()
	i := sort.Search(len(rs), func(i int) bool { return rs[i].Range.Upper.After(span.Lower) })
	j := i
	for j < len(rs) && span.Upper.After(rs[j].Range.Lower) {
		j++
	}
	return rs[i:j]
}

// filesAt returns the data files of the level, or none for a level after 6.
func filesAt(s *manifest.State, level int) []manifest.DataFile {
	if level >= manifest.NumLevels {
		return nil
	}
	var out []manifest.DataFile
	for _, r := range s.Runs(level) {
		out = append(out, r.Files()...)
	}
	return out
}

// cutsIn returns the number of the cuts of a merge into the level whose
// input lies in span: the slices of the level in span that are not of the
// inputs, and the data files of the level after it that overlap span.
func cutsIn(s *manifest.State, level int, span base.Range, inputs map[base.FileName]bool) int {
	n := len(overlapping(runOf(s, level+1), []base.Slice{{Range: span}}))
	for _, sl := range slicesIn(runOf(s, level), span) {
		if !inputs[sl.File] {
			n++
		}
	}
	return n
}

// StepBytesMax returns the most bytes that a step may write on the current
// state. It is the largest of these bounds, each as a step counts its own
// bound before it starts:
//
//   - the flush of the frozen memtable and of the active memtable, with the
//     writes that they hold;
//   - the merge of level 0: all the runs of level 0 and all the data files of
//     the base level, with the cuts of the whole range of the keys;
//   - the push-down of each data file of the levels 1 to 5, with the data
//     files of the next level that it overlaps;
//   - the rewrite of each data file and of each value file.
//
// The threshold of the free space at which the owner refuses writes holds
// this amount. The amount changes with the state and with the writes, so
// the owner reads it again after them.
func (e *Engine) StepBytesMax() int64 {
	return max(e.versions.stepBytesMax.Load(), e.versions.memStepMax.Load())
}

// stepBounds are the bounds of StepBytesMax on the levels of a state, by
// the kinds of the steps.
type stepBounds struct {
	level0, pushDown, rewrite int64
}

// of returns the bound of the kind k, or 0 for a flush and no step.
func (b stepBounds) of(k StepKind) int64 {
	switch k {
	case StepMergeLevel0:
		return b.level0
	case StepPushDown:
		return b.pushDown
	case StepRewrite, StepRewriteValue:
		return b.rewrite
	case StepNone, StepFlush:
	}
	return 0
}

// boundsOfState computes stepBounds from cur and fixed without taking any
// Engine lock.
func boundsOfState(cur *manifest.State, fixed *base.Fixed) stepBounds {
	t := targetsOf(cur, fixed)
	var level0 boundInput
	for _, f := range filesAt(cur, 0) {
		level0 = level0.plus(dataInput(f))
	}
	if t.base > 0 && !thresholdWithoutBase {
		for _, f := range filesAt(cur, t.base) {
			level0 = level0.plus(dataInput(f))
		}
	}
	b := stepBounds{level0: boundOf(fixed, level0, cutsIn(cur, t.base, base.Range{Upper: base.NoUpper()}, nil))}
	var below map[base.FileName]*input
	for level := manifest.NumLevels - 1; level >= 0; level-- {
		here := map[base.FileName]*input{}
		for i, r := range cur.Runs(level) {
			for _, in := range filesOf(r, func(base.FileName) bool { return true }) {
				here[in.file.Name] = in
				b.rewrite = max(b.rewrite, boundOf(fixed, dataInput(in.file), rewriteCuts(cur, place{level: level, run: i}, r, in)))
				if level == 0 || level == manifest.NumLevels-1 {
					continue
				}
				names := overlapping(runOf(cur, level+1), in.slices)
				sum := dataInput(in.file)
				ss := slices.Clone(in.slices)
				for _, name := range slices.SortedFunc(maps.Keys(names), base.FileName.Compare) {
					sum = sum.plus(dataInput(below[name].file))
					ss = append(ss, below[name].slices...)
				}
				names[in.file.Name] = true
				b.pushDown = max(b.pushDown, boundOf(fixed, sum, cutsIn(cur, level+1, spanOf(ss), names)))
			}
		}
		below = here
	}
	for _, f := range cur.ValueFiles() {
		b.rewrite = max(b.rewrite, boundOf(fixed, valueInput(f), 0))
	}
	return b
}

// Plan is what the owner needs to know of the next step to wait between the
// steps.
type Plan struct {
	// Kind is the kind of the next step, or StepNone.
	Kind StepKind
	// Urgent is true when the owner runs the next step with no wait: a
	// frozen memtable waits for its flush, or RowUrgent or RowSlices chose
	// the step. Frozen is true when a frozen memtable waits.
	Urgent, Frozen bool
	// Rewrite is the earliest engine timestamp at which a file reaches its
	// RowRewrite start deadline (min of RangeDeleted+RewriteStartAge and
	// Verified+OldVersionRewriteStartAge). It is zero when no file has one
	// or in InspectMode.
	Rewrite time.Time
}

// Plan returns the plan of the next step. In LiveTimeline mode it reads
// LiveTimeline.Now, as the choice of a step does.
func (e *Engine) Plan() (Plan, error) {
	cur, frozen, dense, err := e.versions.planSnapshot()
	if err != nil {
		return Plan{}, err
	}
	inspect := isInspect(e.timeline)
	var now time.Time
	if !inspect {
		now = e.tick()
	}
	st := nextStepWith(cur, frozen, now, inspect, &e.fixed, dense, true)
	p := Plan{Kind: st.kind, Urgent: frozen || st.row == RowUrgent || st.row == RowSlices, Frozen: frozen}
	if !inspect {
		if at, ok := earliestStartDeadline(cur, &e.fixed); ok {
			p.Rewrite = at
		}
	}
	return p, nil
}

// oldestDeleted returns the oldest time of a range deletion of a data file
// or a value file of s. ok is false when no file has such a time.
func oldestDeleted(s *manifest.State) (at time.Time, ok bool) {
	take := func(t time.Time) {
		if t.IsZero() {
			return
		}
		if !ok || t.Before(at) {
			at, ok = t, true
		}
	}
	for level := range manifest.NumLevels {
		for _, f := range filesAt(s, level) {
			take(f.RangeDeleted)
		}
	}
	for _, f := range s.ValueFiles() {
		take(f.RangeDeleted)
	}
	return at, ok
}

// Stats are the numbers of the engine that its owner shows as metrics. The
// numbers of the memtables and of the state, and Written, are of one moment.
type Stats struct {
	// Written is the bytes that the steps wrote since the open, by the
	// StepKind of each step. It has the bytes of each step whose state the
	// other numbers show.
	Written [StepRewriteValue + 1]uint64
	// MemtableBytes is the memory of the active memtable and of the frozen
	// memtable, and RangeDeletions the number of the range deletions of the
	// active memtable.
	MemtableBytes  int64
	RangeDeletions int64
	// Level0Runs is the number of the runs of level 0.
	Level0Runs int
	// MergePendingBytes is the sum, over the levels 1 to 5, of the bytes by
	// which a level is larger than its target.
	MergePendingBytes uint64
	// ExtraSlices is the number of the slices beyond one for each data file.
	ExtraSlices int64
	// ManifestBytes is the size of the manifest of the current state.
	ManifestBytes int
	// PinnedMemory and PinnedDisk are the bytes that snapshots keep out of
	// the current state, as PinnedBytes returns them.
	PinnedMemory, PinnedDisk int64
	// CacheBytes is the memory of the cache of blocks, and OpenFiles the
	// number of the open files.
	CacheBytes int64
	OpenFiles  int
	// DataFiles and ValueFiles are the numbers of the files of the state.
	DataFiles, ValueFiles int
	// DeletedFiles is the number of the data files and the value files of
	// the state that have a time of a range deletion: they wait for their
	// rewrite. DeletedOldest is the oldest such time, or zero when there is
	// none. UnverifiedOldest is the oldest Verified timestamp across data
	// and value files, or zero when there is none.
	DeletedFiles     int
	DeletedOldest    time.Time
	UnverifiedOldest time.Time
	// ValueGarbageBytes is the sum, over the value files, of the bytes of
	// their values that no reference refers to, by the estimate of the
	// manifest.
	ValueGarbageBytes uint64
}

// Stats returns the numbers of the engine. It reads no clock and no file.
func (e *Engine) Stats() (Stats, error) {
	cur, memBytes, rangeDels, written, err := e.versions.statsSnapshot()
	if err != nil {
		return Stats{}, err
	}
	st := Stats{Written: written, MemtableBytes: memBytes, RangeDeletions: rangeDels}
	st.Level0Runs = len(cur.Runs(0))
	t := targetsOf(cur, &e.fixed)
	for level := 1; level < manifest.NumLevels-1; level++ {
		if size := levelSize(cur, level); size > t.size[level] {
			st.MergePendingBytes += size - t.size[level]
		}
	}
	in := stepInput{state: cur}
	st.ExtraSlices = in.counts().extra
	st.ManifestBytes = e.dir.ManifestBytes()
	st.PinnedMemory, st.PinnedDisk = e.PinnedBytes()
	st.CacheBytes = e.blocks.Bytes()
	st.OpenFiles = e.files.Count()
	for level := range manifest.NumLevels {
		for _, f := range filesAt(cur, level) {
			st.DataFiles++
			if !f.RangeDeleted.IsZero() {
				st.DeletedFiles++
			}
		}
	}
	for _, f := range cur.ValueFiles() {
		st.ValueFiles++
		if !f.RangeDeleted.IsZero() {
			st.DeletedFiles++
		}
		st.ValueGarbageBytes += f.ValueBytes - min(f.ReferencedBytes, f.ValueBytes)
	}
	st.DeletedOldest, _ = oldestDeleted(cur)
	st.UnverifiedOldest, _ = oldestVerified(cur)
	return st, nil
}
