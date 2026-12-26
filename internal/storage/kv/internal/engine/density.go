package engine

import (
	"bytes"
	"cmp"
	"fmt"
	"maps"
	"math"
	"math/bits"
	"slices"
	"sort"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/datafile"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
)

// denseSampleLimit controls the per-overlapped-slice stride sampler. The
// sampler keeps every mark while fewer than 2*denseSampleLimit marks fall in a
// slice, and otherwise halves deterministically so it holds
// [denseSampleLimit, 2*denseSampleLimit) evenly spaced marks in sorted order.
// At 10,000 marks in one slice, stride is 8 (1,250 samples), so any 20
// adjacent marks hit 2 or 3 samples (0.83x..1.17x on skewed sizes).
const denseSampleLimit = 1024

// stateSummary holds the precomputed step bounds and dense-merge candidates
// derived from a manifest.State outside versionState.mu.
type stateSummary struct {
	bounds stepBounds
	dense  denseCandidates
}

// denseCandidates holds the best candidate for RowDensePushDown and whether
// RowDenseLevel0 qualifies on a manifest.State.
type denseCandidates struct {
	pushDown opt.Val[densePushCandidate]
	level0   bool
}

type densePushCandidate struct {
	level  int
	file   base.FileName
	hidden uint64
	read   uint64
}

// summarizeState computes step bounds and dense-merge candidates from cur
// without taking versionState.mu.
func summarizeState(cur *manifest.State, fixed *base.Fixed) stateSummary {
	beforeBounds()
	return stateSummary{
		bounds: boundsOfState(cur, fixed),
		dense:  denseCandidatesOf(cur, fixed),
	}
}

// atLeastHalf reports whether a >= b/2 (equivalently 2*a >= b) with b > 0,
// avoiding rounding division and uint64 overflow.
func atLeastHalf(a, b uint64) bool {
	return b > 0 && a >= b-min(a, b)
}

// compareRatio compares h1/r1 against h2/r2 using exact 128-bit products.
// Callers pass r1 > 0 and r2 > 0.
func compareRatio(h1, r1, h2, r2 uint64) int {
	hi1, lo1 := bits.Mul64(h1, r2)
	hi2, lo2 := bits.Mul64(h2, r1)
	if hi1 != hi2 {
		return cmp.Compare(hi1, hi2)
	}
	return cmp.Compare(lo1, lo2)
}

// mulDivSat returns floor(a * b / c), saturating at math.MaxUint64.
func mulDivSat(a, b, c uint64) uint64 {
	if c == 0 {
		return 0
	}
	hi, lo := bits.Mul64(a, b)
	if hi >= c {
		return math.MaxUint64
	}
	q, _ := bits.Div64(hi, lo, c)
	return q
}

// olderRunsOf returns the runs strictly older than at, ordered from newest to
// oldest: for level 0, older runs of level 0 followed by levels 1..6; for
// levels 1..6, levels at.level+1..6.
func olderRunsOf(cur *manifest.State, at place) []*manifest.Run {
	var out []*manifest.Run
	from := at.level + 1
	if at.level == 0 {
		runs := cur.Runs(0)
		for i := min(at.run, len(runs)) - 1; i >= 0; i-- {
			out = append(out, runs[i])
		}
		from = 1
	}
	for level := from; level < manifest.NumLevels; level++ {
		if r := runOf(cur, level); r != nil {
			out = append(out, r)
		}
	}
	return out
}

type valueFileRange struct {
	rg       base.Range
	refBytes uint64
}

// valueFileIndex answers overlapping value-file ReferencedBytes sums in
// O((k+1) log V) per slice using an implicit augmented interval tree sorted
// by Range.Lower.
type valueFileIndex struct {
	built    bool
	entries  []valueFileRange
	maxUpper []base.Upper
	seen     []uint32
	gen      uint32
}

func (idx *valueFileIndex) ensure(files []manifest.ValueFile) {
	if idx.built {
		return
	}
	idx.built = true
	if len(files) == 0 {
		return
	}
	entries := make([]valueFileRange, len(files))
	for i, vf := range files {
		entries[i] = valueFileRange{
			rg:       base.RangeOf(vf.Smallest, vf.Largest),
			refBytes: vf.ReferencedBytes,
		}
	}
	slices.SortFunc(entries, func(a, b valueFileRange) int {
		return bytes.Compare(a.rg.Lower, b.rg.Lower)
	})
	idx.entries = entries
	idx.maxUpper = make([]base.Upper, len(entries))
	idx.seen = make([]uint32, len(entries))
	idx.build(0, len(entries))
}

func (idx *valueFileIndex) build(lo, hi int) base.Upper {
	mid := lo + (hi-lo)/2
	mx := idx.entries[mid].rg.Upper
	if lo < mid {
		if left := idx.build(lo, mid); base.CompareUpper(left, mx) > 0 {
			mx = left
		}
	}
	if mid+1 < hi {
		if right := idx.build(mid+1, hi); base.CompareUpper(right, mx) > 0 {
			mx = right
		}
	}
	idx.maxUpper[mid] = mx
	return mx
}

func (idx *valueFileIndex) overlappingBytes(ss []base.Slice) uint64 {
	if len(idx.entries) == 0 || len(ss) == 0 {
		return 0
	}
	idx.gen++
	if idx.gen == 0 {
		clear(idx.seen)
		idx.gen = 1
	}
	var total uint64
	for _, sl := range ss {
		if sl.Range.IsEmpty() {
			continue
		}
		total = addSat(total, idx.query(0, len(idx.entries), sl.Range))
	}
	return total
}

func (idx *valueFileIndex) query(lo, hi int, q base.Range) uint64 {
	if lo >= hi {
		return 0
	}
	mid := lo + (hi-lo)/2
	if !idx.maxUpper[mid].After(q.Lower) {
		return 0
	}
	var total uint64
	if lo < mid {
		total = addSat(total, idx.query(lo, mid, q))
	}
	e := &idx.entries[mid]
	if idx.seen[mid] != idx.gen && e.rg.Overlaps(q) {
		idx.seen[mid] = idx.gen
		total = addSat(total, e.refBytes)
	}
	if mid+1 < hi && q.Upper.After(e.rg.Lower) {
		total = addSat(total, idx.query(mid+1, hi, q))
	}
	return total
}

// estimateFileHidden returns the cheap manifest-only estimate of older bytes
// hidden by in's delete marks when manifest.DataFile.Hidden is unset:
// min(deleteMarks, lowerItems) * (lowerRawBytes + overlappingValueFileBytes) /
// lowerItems.
func estimateFileHidden(cur *manifest.State, vfIdx *valueFileIndex, at place, in *input) uint64 {
	if in.file.DeleteMarks == 0 {
		return 0
	}
	lowerRuns := olderRunsOf(cur, at)
	if len(lowerRuns) == 0 {
		return 0
	}
	seenFiles := map[base.FileName]bool{}
	var lowerItems, lowerBytes uint64
	anyRefs := false
	for _, lr := range lowerRuns {
		for _, name := range slices.SortedFunc(maps.Keys(overlapping(lr, in.slices)), base.FileName.Compare) {
			if seenFiles[name] {
				continue
			}
			seenFiles[name] = true
			lf, ok := lr.File(name)
			if !ok {
				continue
			}
			lowerItems = addSat(lowerItems, lf.Items)
			lowerBytes = addSat(lowerBytes, lf.RawBytes)
			if lf.ValueRefs > 0 {
				anyRefs = true
			}
		}
	}
	if lowerItems == 0 {
		return 0
	}
	if anyRefs {
		vfIdx.ensure(cur.ValueFiles())
		lowerBytes = addSat(lowerBytes, vfIdx.overlappingBytes(in.slices))
	}
	marks := min(in.file.DeleteMarks, lowerItems)
	return mulDivSat(marks, lowerBytes, lowerItems)
}

// denseCandidatesOf selects the best RowDensePushDown candidate and checks
// RowDenseLevel0 eligibility from the manifest alone. Stored DataFile.Hidden
// acts solely as a row-selection filter; unset files use estimateFileHidden.
func denseCandidatesOf(cur *manifest.State, fixed *base.Fixed) denseCandidates {
	var out denseCandidates
	var vfIdx valueFileIndex
	var best densePushCandidate
	haveBest := false
	for level := manifest.NumLevels - 2; level >= 1; level-- {
		r := runOf(cur, level)
		if r == nil {
			continue
		}
		nextRun := runOf(cur, level+1)
		for _, in := range filesOf(r, func(base.FileName) bool { return true }) {
			if in.file.DeleteMarks == 0 {
				continue
			}
			read := addSat(in.file.Size, overlapBytes(nextRun, in.slices))
			hidden, ok := in.file.Hidden.Get()
			if !ok {
				hidden = estimateFileHidden(cur, &vfIdx, place{level: level}, in)
			}
			if !atLeastHalf(hidden, read) {
				continue
			}
			cand := densePushCandidate{level: level, file: in.file.Name, hidden: hidden, read: read}
			if !haveBest {
				best, haveBest = cand, true
				continue
			}
			c := compareRatio(cand.hidden, cand.read, best.hidden, best.read)
			if c > 0 || (c == 0 && (cand.level > best.level || (cand.level == best.level && nameBefore(cand.file, best.file)))) {
				best = cand
			}
		}
	}
	if haveBest {
		out.pushDown = opt.Some(best)
	}
	if runs := cur.Runs(0); len(runs) > 0 {
		var l0Size, hidden uint64
		anyMarks := false
		for i, r := range runs {
			for _, in := range filesOf(r, func(base.FileName) bool { return true }) {
				l0Size = addSat(l0Size, in.file.Size)
				if in.file.DeleteMarks == 0 {
					continue
				}
				anyMarks = true
				h, ok := in.file.Hidden.Get()
				if !ok {
					h = estimateFileHidden(cur, &vfIdx, place{level: 0, run: i}, in)
				}
				hidden = addSat(hidden, h)
			}
		}
		if anyMarks {
			var allSlices []base.Slice
			for _, r := range runs {
				allSlices = append(allSlices, r.Slices()...)
			}
			t := targetsOf(cur, fixed)
			read := addSat(l0Size, overlapBytes(runOf(cur, t.base), allSlices))
			out.level0 = atLeastHalf(hidden, read)
		}
	}
	return out
}

// strideSampler deterministically keeps evenly spaced keys from a sorted
// stream of unknown length in O(limit) memory.
type strideSampler struct {
	limit  int
	stride uint64
	seen   uint64
	keys   [][]byte
}

func newStrideSampler(limit int) strideSampler {
	return strideSampler{limit: limit, stride: 1}
}

func (s *strideSampler) add(key []byte) {
	if s.seen%s.stride == 0 {
		s.keys = append(s.keys, bytes.Clone(key))
		if len(s.keys) >= 2*s.limit {
			keep := s.keys[:0]
			for i := 0; i < len(s.keys); i += 2 {
				keep = append(keep, s.keys[i])
			}
			clear(s.keys[len(keep):])
			s.keys = keep
			s.stride *= 2
		}
	}
	s.seen++
}

// scaledItemBytes returns the estimated bytes freed by deleting it from lower
// data file lf: data-file raw bytes scaled by lf.Size / lf.RawBytes, plus
// referenced value-file bytes unscaled.
func scaledItemBytes(fixed *base.Fixed, lf manifest.DataFile, it base.Item) uint64 {
	if it.Kind == base.KindDelete {
		return 0
	}
	raw := fixed.RawBytes(len(it.Key), it.Kind, len(it.Value))
	dataBytes := raw
	if lf.RawBytes > 0 {
		hi, lo := bits.Mul64(raw, lf.Size)
		if hi >= lf.RawBytes {
			dataBytes = lf.Size
		} else {
			dataBytes, _ = bits.Div64(hi, lo, lf.RawBytes)
		}
	}
	if it.Kind == base.KindValueRef {
		return addSat(dataBytes, it.Ref.Size)
	}
	return dataBytes
}

type overlappedSlice struct {
	sl      base.Slice
	file    manifest.DataFile
	sampler strideSampler
}

type lowerRunSampler struct {
	run    *manifest.Run
	slices []overlappedSlice
	cur    int
	it     *runIter
}

// overlappedSlicesOf returns the slices of lr that overlap any slice of ss,
// preserving lr's sorted slice order without duplicates.
func overlappedSlicesOf(lr *manifest.Run, ss []base.Slice) []overlappedSlice {
	lss := lr.Slices()
	var out []overlappedSlice
	last := -1
	for _, s := range ss {
		i := sort.Search(len(lss), func(i int) bool { return lss[i].Range.Upper.After(s.Range.Lower) })
		if i <= last {
			i = last + 1
		}
		for ; i < len(lss) && s.Range.Upper.After(lss[i].Range.Lower); i++ {
			f, ok := lr.File(lss[i].File)
			if !ok {
				continue
			}
			out = append(out, overlappedSlice{sl: lss[i], file: f, sampler: newStrideSampler(denseSampleLimit)})
			last = i
		}
	}
	return out
}

// measureFileHidden measures older bytes hidden by in's delete marks across
// all lower runs using per-overlapped-slice sampling and
// datafile.MeteredPeekCache. Delete marks shadowed by a newer lower delete
// mark are excluded so redundant marks do not double-count deep data.
func measureFileHidden(e *Engine, cur *manifest.State, at place, in *input, meter *datafile.ReadMeter) (uint64, error) {
	if in.file.DeleteMarks == 0 {
		return 0, nil
	}
	lowerRuns := olderRunsOf(cur, at)
	if len(lowerRuns) == 0 {
		return 0, nil
	}
	blocks := datafile.MeteredPeekCache{Meter: meter}
	span := spanOf(in.slices)
	var states []lowerRunSampler
	for _, lr := range lowerRuns {
		ov := overlappedSlicesOf(lr, in.slices)
		if len(ov) == 0 {
			continue
		}
		states = append(states, lowerRunSampler{
			run:    lr,
			slices: ov,
			it:     &runIter{e: e, run: lr, bounds: span, cache: blocks},
		})
	}
	if len(states) == 0 {
		return 0, nil
	}
	only, err := manifest.NewRun(slices.Clone(in.slices), []manifest.DataFile{in.file})
	if err != nil {
		return 0, err
	}
	var total uint64
	flushSlice := func(idx int, os *overlappedSlice) error {
		if len(os.sampler.keys) == 0 {
			return nil
		}
		ls := &states[idx]
		var sampleBytes uint64
		for _, k := range os.sampler.keys {
			if !ls.it.SeekGE(k) {
				if err := ls.it.Err(); err != nil {
					return err
				}
				continue
			}
			found := ls.it.Item()
			if !bytes.Equal(found.Key, k) || found.Kind == base.KindDelete {
				continue
			}
			shadowed := false
			for j := range idx {
				ni, ok, err := e.getRun(states[j].run, k, blocks)
				if err != nil {
					return err
				}
				if ok && ni.Kind == base.KindDelete {
					shadowed = true
					break
				}
			}
			if shadowed {
				continue
			}
			sampleBytes = addSat(sampleBytes, scaledItemBytes(&e.fixed, os.file, found))
		}
		scaled := mulDivSat(sampleBytes, os.sampler.seen, uint64(len(os.sampler.keys)))
		total = addSat(total, scaled)
		clear(os.sampler.keys)
		os.sampler.keys = nil
		return nil
	}
	src := &runIter{e: e, run: only, bounds: allKeys, cache: blocks}
	walkErr := func() error {
		for ok := src.First(); ok; ok = src.Next() {
			it := src.Item()
			if it.Kind != base.KindDelete {
				continue
			}
			for idx := range states {
				ls := &states[idx]
				for ls.cur < len(ls.slices) && !ls.slices[ls.cur].sl.Range.Upper.After(it.Key) {
					if err := flushSlice(idx, &ls.slices[ls.cur]); err != nil {
						return err
					}
					ls.cur++
				}
				if ls.cur < len(ls.slices) && ls.slices[ls.cur].sl.Range.Contains(it.Key) {
					ls.slices[ls.cur].sampler.add(it.Key)
				}
			}
		}
		if err := src.Err(); err != nil {
			return err
		}
		for idx := range states {
			ls := &states[idx]
			for ; ls.cur < len(ls.slices); ls.cur++ {
				if err := flushSlice(idx, &ls.slices[ls.cur]); err != nil {
					return err
				}
			}
		}
		return nil
	}()
	walkErr = base.JoinErr(walkErr, src.Close())
	for idx := range states {
		walkErr = base.JoinErr(walkErr, states[idx].it.Close())
	}
	return total, walkErr
}

// writeHiddenUpdate writes a manifest-only update storing measured Hidden
// values on files of level whose Verified time is present.
func writeHiddenUpdate(e *Engine, cur *manifest.State, level int, updates map[base.FileName]uint64, readBytes uint64) error {
	runs := cur.Runs(level)
	newRuns := slices.Clone(runs)
	changed := false
	for i, r := range runs {
		files := r.Files()
		runChanged := false
		var nf []manifest.DataFile
		for j := range files {
			newH, ok := updates[files[j].Name]
			if !ok || !files[j].Verified.IsSome() {
				continue
			}
			if prev, has := files[j].Hidden.Get(); has && prev == newH {
				continue
			}
			if !runChanged {
				nf = slices.Clone(files)
				runChanged = true
			}
			nf[j].Hidden = opt.Some(newH)
		}
		if !runChanged {
			continue
		}
		nr, err := manifest.NewRun(slices.Clone(r.Slices()), nf)
		if err != nil {
			return e.fs.Fail(fmt.Errorf("update hidden bytes in level %d: %w", level, err))
		}
		newRuns[i] = nr
		changed = true
	}
	if !changed {
		e.steps.setDone(stepBytes{read: readBytes})
		return nil
	}
	b := cur.Edit()
	b.SetRuns(level, newRuns)
	next, err := e.versions.build(b)
	if err != nil {
		return e.fs.Fail(fmt.Errorf("the state of hidden byte update in level %d: %w", level, err))
	}
	sum := summarizeState(next, &e.fixed)
	var checkErr error
	err = e.dir.Switch(next, nil, func() {
		checkErr = e.checkStep(cur, next)
		e.versions.swapState(next, sum)
	})
	if err != nil {
		return err
	}
	if checkErr != nil {
		return e.fs.Fail(fmt.Errorf("hidden byte update in level %d: %w", level, checkErr))
	}
	e.steps.setDone(stepBytes{read: readBytes})
	return nil
}

// densePlanReadBytes returns the merge-plan read denominator used by both
// denseCandidatesOf and live re-measurement.
func densePlanReadBytes(p *mergePlan) uint64 {
	var read uint64
	for i := range p.sources {
		for _, in := range p.sources[i].inputs {
			read = addSat(read, in.file.Size)
		}
	}
	return read
}
