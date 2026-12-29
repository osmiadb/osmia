package engine

import (
	"bytes"
	"fmt"
	"slices"
	"sort"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
)

// rangeTime is a batch with a delete of a range, and the time of the engine
// at which Write took it.
type rangeTime struct {
	seq uint64
	at  time.Time
}

// timeOf returns the time of the batch seq among times, which are in the
// order of their numbers. ok is false when no batch of times has the number.
func timeOf(times []rangeTime, seq uint64) (at time.Time, ok bool) {
	i, ok := slices.BinarySearchFunc(times, seq, func(t rangeTime, seq uint64) int {
		switch {
		case t.seq < seq:
			return -1
		case t.seq > seq:
			return 1
		}
		return 0
	})
	if !ok {
		return time.Time{}, false
	}
	return times[i].at, true
}

// applyDeletions applies the deleted range dels to each run and value file of
// the state cur, in the builder b of the state that follows it. dels are the
// range deletions of a memtable, as OldestDeletions gives them: their union
// is the deleted range. rawDels are all range deletions of the memtable with
// their origin elapsed durations, used to find the oldest origin timestamp
// across overlapping deletions (including later-seq deletions backdated
// earlier via Elapsed). times are the times of the batches of the memtable
// that have a delete of a range. narrowRun and narrowValueFiles apply the
// rules for data files and value files, and a merge position that dels holds
// goes back to the start of its level.
//
// It reads no file. A run that no piece hits stays the same run, so the new
// state shares it, and so do the value files when no piece overlaps one.
func applyDeletions(b *manifest.Builder, cur *manifest.State, dels *memtable.Deletions, rawDels []memtable.Deletion, times []rangeTime) error {
	if dels.Len() == 0 {
		return nil
	}
	if err := narrowValueFiles(b, cur, dels, rawDels, times); err != nil {
		return err
	}
	for level := range manifest.NumLevels {
		var runs []*manifest.Run
		changed := false
		for _, r := range cur.Runs(level) {
			nr, hit, err := narrowRun(r, dels, rawDels, times)
			if err != nil {
				return fmt.Errorf("the level %d: %w", level, err)
			}
			if hit {
				changed = true
			}
			if nr != nil {
				runs = append(runs, nr)
			}
		}
		if changed {
			b.SetRuns(level, runs)
		}
		if key, ok := cur.MergePosition(level).Key(); ok && !keepPositions {
			if _, in := dels.Covering(key); in {
				b.SetMergePosition(level, manifest.Position{})
			}
		}
	}
	return nil
}

// oldestOriginAt returns the oldest backdated origin timestamp among the
// deletions in rawDels that overlap rg.
func oldestOriginAt(rg base.Range, rawDels []memtable.Deletion, times []rangeTime) (time.Time, error) {
	var oldest time.Time
	found := false
	for _, d := range rawDels {
		if !rg.Overlaps(d.Range) {
			continue
		}
		bt, ok := timeOf(times, d.Seq)
		if !ok {
			return time.Time{}, fmt.Errorf("a range deletion of the batch %d has no time", d.Seq)
		}
		at := backdateAtOrigin(bt, d.Elapsed)
		if !found || at.Before(oldest) {
			oldest, found = at, true
		}
	}
	if !found {
		return time.Time{}, fmt.Errorf("a narrowed range has no overlapping deletion record")
	}
	return oldest, nil
}

// narrowValueFiles applies the deleted range dels to the value files of
// cur, in the builder b: a value file whose keys dels holds whole leaves,
// and one whose keys dels holds in part gets the oldest origin time among
// the deletions that overlap them, unless it has an older time. It reads no
// file.
func narrowValueFiles(b *manifest.Builder, cur *manifest.State, dels *memtable.Deletions, rawDels []memtable.Deletion, times []rangeTime) error {
	var out []manifest.ValueFile
	changed := false
	for _, f := range cur.ValueFiles() {
		rg := base.RangeOf(f.Smallest, f.Largest)
		parts, _, hit := subtract(rg, dels)
		if !hit {
			out = append(out, f)
			continue
		}
		changed = true
		if len(parts) == 0 {
			continue
		}
		at, err := oldestOriginAt(rg, rawDels, times)
		if err != nil {
			return err
		}
		if !noValueTimes && (f.RangeDeleted.IsZero() || at.Before(f.RangeDeleted)) {
			f.RangeDeleted = at
		}
		out = append(out, f)
	}
	if changed {
		b.SetValueFiles(out)
	}
	return nil
}

// narrowRun returns the run r after the deleted range dels, and reports
// whether a piece of dels hit an occupied key range of any file in r. The run
// is r itself when nothing hit, and nil when no slice is left.
//
// For each file in r, narrowRun clips its KeyRanges to the file's slices
// before subtracting dels. When no key range overlaps dels, the file and its
// slices stay untouched; when no key range remains, the file and all its
// slices leave the run; otherwise only the pieces of dels that overlapped
// the file's clipped KeyRanges are subtracted from the file's slices, slices
// that overlap no surviving key range are dropped, KeyRanges is updated to the
// surviving ranges (coalesced to MaxDataFileKeyRanges), the file gets the
// oldest origin time of the range deletions that overlapped its clipped
// KeyRanges (unless it already has an older time), and its Hidden estimate is
// cleared.
func narrowRun(r *manifest.Run, dels *memtable.Deletions, rawDels []memtable.Deletion, times []rangeTime) (*manifest.Run, bool, error) {
	// Fast path: check whether dels overlaps any slice at all before building
	// per-file metadata.
	anySliceHit := false
	for _, s := range r.Slices() {
		if _, _, hit := subtract(s.Range, dels); hit {
			anySliceHit = true
			break
		}
	}
	if !anySliceHit {
		return r, false, nil
	}

	fileSlices := make(map[base.FileName][]base.Range)
	for _, s := range r.Slices() {
		fileSlices[s.File] = append(fileSlices[s.File], s.Range)
	}

	type fileUpdate struct {
		dropped   bool
		at        time.Time
		keyRanges []base.Range
		hitDels   []base.Range
	}
	updates := make(map[base.FileName]fileUpdate, len(r.Files()))
	anyChanged := false
	for _, f := range r.Files() {
		clipped := clipRanges(f.KeyRanges, fileSlices[f.Name])
		remaining, hit, at, err := subtractKeyRanges(clipped, dels, rawDels, times)
		if err != nil {
			return nil, true, err
		}
		if !hit {
			continue
		}
		anyChanged = true
		var hitDels []base.Range
		if len(remaining) > 0 {
			hitDels = overlappingDeletions(dels, clipped)
		}
		updates[f.Name] = fileUpdate{
			dropped:   len(remaining) == 0,
			at:        at,
			keyRanges: coalesceKeyRanges(remaining, manifest.MaxDataFileKeyRanges),
			hitDels:   hitDels,
		}
	}
	if !anyChanged {
		return r, false, nil
	}

	var ss []base.Slice
	for _, s := range r.Slices() {
		u, hit := updates[s.File]
		if !hit {
			ss = append(ss, s)
			continue
		}
		if u.dropped {
			continue
		}
		for _, p := range subtractRanges(s.Range, u.hitDels) {
			if overlapsAnyRange(p, u.keyRanges) {
				ss = append(ss, base.Slice{File: s.File, Range: p})
			}
		}
	}
	if len(ss) == 0 {
		return nil, true, nil
	}
	left := map[base.FileName]bool{}
	for _, s := range ss {
		left[s.File] = true
	}
	var facts []manifest.DataFile
	for _, f := range r.Files() {
		if !left[f.Name] {
			continue
		}
		if u, hit := updates[f.Name]; hit {
			f.KeyRanges = u.keyRanges
			if (f.RangeDeleted.IsZero() || u.at.Before(f.RangeDeleted)) && !defectOn(defectFlushRecordsNoDeletionTime) {
				f.RangeDeleted = u.at
			}
			// A cut or trimmed slice invalidates the stored Hidden estimate.
			f.Hidden = opt.None[uint64]()
		}
		facts = append(facts, f)
	}
	nr, err := manifest.NewRun(ss, facts)
	if err != nil {
		return nil, true, err
	}
	return nr, true, nil
}

// keyRangeTracker builds a bounded, conservative, sorted, non-overlapping,
// non-touching list of key ranges covering every key written to one data file.
// Items must be added in strictly ascending key order.
type keyRangeTracker struct {
	ranges    []base.Range
	haveGroup bool
	curGroup  []byte
	curLower  []byte
	curLast   []byte
}

func (t *keyRangeTracker) add(group, key []byte) {
	if t.haveGroup && bytes.Equal(group, t.curGroup) {
		t.curLast = append(t.curLast[:0], key...)
		return
	}
	if t.haveGroup {
		t.push(base.Range{
			Lower: t.curLower,
			Upper: truncUpper(t.curLast, manifest.MaxDataFileKeyRangeBound),
		})
	}
	t.haveGroup = true
	t.curGroup = append(t.curGroup[:0], group...)
	t.curLower = truncLower(key, manifest.MaxDataFileKeyRangeBound)
	t.curLast = append(t.curLast[:0], key...)
}

func (t *keyRangeTracker) finish() []base.Range {
	if t.haveGroup {
		t.push(base.Range{
			Lower: t.curLower,
			Upper: truncUpper(t.curLast, manifest.MaxDataFileKeyRangeBound),
		})
	}
	out := coalesceKeyRanges(t.ranges, manifest.MaxDataFileKeyRanges)
	*t = keyRangeTracker{}
	return out
}

func (t *keyRangeTracker) push(rg base.Range) {
	if n := len(t.ranges); n > 0 {
		if prev, ok := t.ranges[n-1].Upper.Key(); !ok || bytes.Compare(prev, rg.Lower) >= 0 {
			if base.CompareUpper(rg.Upper, t.ranges[n-1].Upper) > 0 {
				t.ranges[n-1].Upper = rg.Upper
			}
			return
		}
	}
	t.ranges = append(t.ranges, rg)
	if len(t.ranges) > manifest.MaxDataFileKeyRanges {
		t.ranges = coalesceKeyRanges(t.ranges, manifest.MaxDataFileKeyRanges)
	}
}

func truncLower(key []byte, maxBytes int) []byte {
	return bytes.Clone(key[:min(len(key), maxBytes)])
}

func truncUpper(key []byte, maxBytes int) base.Upper {
	if len(key) < maxBytes {
		return base.UpperAt(base.KeyAfter(key))
	}
	return nextPrefixUpper(key[:maxBytes])
}

// nextPrefixUpper returns the exclusive upper bound for all keys having prefix p.
// If every byte of p is 0xff, it returns base.NoUpper().
func nextPrefixUpper(p []byte) base.Upper {
	out := bytes.Clone(p)
	for i := len(out) - 1; i >= 0; i-- {
		if out[i] < 0xff {
			out[i]++
			return base.UpperAt(out[:i+1])
		}
	}
	return base.NoUpper()
}

// boundKeyRange widens rg conservatively so both bounds fit within maxBytes.
func boundKeyRange(rg base.Range, maxBytes int) base.Range {
	lo := rg.Lower
	if len(lo) > maxBytes {
		lo = bytes.Clone(lo[:maxBytes])
	}
	hi := rg.Upper
	if u, ok := hi.Key(); ok && len(u) > maxBytes {
		hi = nextPrefixUpper(u[:maxBytes])
	}
	return base.Range{Lower: lo, Upper: hi}
}

// coalesceKeyRanges bounds each range to MaxDataFileKeyRangeBound, merges
// overlapping/touching ranges, and, while more than maxRanges remain, merges
// the adjacent pair sharing the longest common lower prefix (keeping distant
// key tags separate).
func coalesceKeyRanges(ranges []base.Range, maxRanges int) []base.Range {
	if len(ranges) == 0 {
		return nil
	}
	out := make([]base.Range, 0, len(ranges))
	for _, rg := range ranges {
		rg = boundKeyRange(rg, manifest.MaxDataFileKeyRangeBound)
		if n := len(out); n > 0 {
			if prev, ok := out[n-1].Upper.Key(); !ok || bytes.Compare(prev, rg.Lower) >= 0 {
				if base.CompareUpper(rg.Upper, out[n-1].Upper) > 0 {
					out[n-1].Upper = rg.Upper
				}
				continue
			}
		}
		out = append(out, rg)
	}
	for len(out) > maxRanges {
		best := 0
		bestLCP := commonPrefixLen(out[0].Lower, out[1].Lower)
		for i := 1; i < len(out)-1; i++ {
			if n := commonPrefixLen(out[i].Lower, out[i+1].Lower); n > bestLCP {
				best, bestLCP = i, n
			}
		}
		out[best].Upper = out[best+1].Upper
		out = slices.Delete(out, best+1, best+2)
	}
	return slices.Clip(out)
}

func commonPrefixLen(a, b []byte) int {
	n := min(len(a), len(b))
	for i := range n {
		if a[i] != b[i] {
			return i
		}
	}
	return n
}

// clipRanges returns the non-empty intersections of ranges with slices. Both
// arguments are sorted and non-overlapping.
func clipRanges(ranges, fileSlices []base.Range) []base.Range {
	var out []base.Range
	j := 0
	for _, kr := range ranges {
		for j < len(fileSlices) && !fileSlices[j].Upper.After(kr.Lower) {
			j++
		}
		for k := j; k < len(fileSlices) && kr.Upper.After(fileSlices[k].Lower); k++ {
			lo := kr.Lower
			if bytes.Compare(fileSlices[k].Lower, lo) > 0 {
				lo = fileSlices[k].Lower
			}
			hi := kr.Upper
			if base.CompareUpper(fileSlices[k].Upper, hi) < 0 {
				hi = fileSlices[k].Upper
			}
			if hi.After(lo) {
				out = append(out, base.Range{Lower: lo, Upper: hi})
			}
		}
	}
	return out
}

func subtractKeyRanges(ranges []base.Range, dels *memtable.Deletions, rawDels []memtable.Deletion, times []rangeTime) (remaining []base.Range, anyHit bool, oldest time.Time, err error) {
	for _, kr := range ranges {
		parts, _, hit := subtract(kr, dels)
		if !hit {
			remaining = append(remaining, kr)
			continue
		}
		at, err := oldestOriginAt(kr, rawDels, times)
		if err != nil {
			return nil, true, time.Time{}, err
		}
		if !anyHit || at.Before(oldest) {
			oldest = at
		}
		anyHit = true
		remaining = append(remaining, parts...)
	}
	return remaining, anyHit, oldest, nil
}

// overlappingDeletions returns the pieces of dels that overlap at least one
// range in targets, in sorted, non-overlapping order. Both arguments are
// sorted and non-overlapping.
func overlappingDeletions(dels *memtable.Deletions, targets []base.Range) []base.Range {
	var out []base.Range
	j := 0
	for i := range dels.Len() {
		p, _ := dels.At(i)
		for j < len(targets) && !targets[j].Upper.After(p.Lower) {
			j++
		}
		if j < len(targets) && p.Upper.After(targets[j].Lower) {
			out = append(out, p)
		}
	}
	return out
}

// subtractRanges returns the parts of rg that no piece of dels holds, in the
// order of their keys, with no empty part. dels must be sorted and
// non-overlapping. The parts own bounds copied from dels so the state does
// not keep memtable memory.
func subtractRanges(rg base.Range, dels []base.Range) []base.Range {
	i := sort.Search(len(dels), func(i int) bool {
		return dels[i].Upper.After(rg.Lower)
	})
	var parts []base.Range
	lower := rg.Lower
	for ; i < len(dels); i++ {
		p := dels[i]
		if !rg.Upper.After(p.Lower) {
			break
		}
		if bytes.Compare(p.Lower, lower) > 0 {
			parts = append(parts, base.Range{Lower: lower, Upper: base.UpperAt(bytes.Clone(p.Lower))})
		}
		k, ok := p.Upper.Key()
		if !ok {
			return parts
		}
		lower = bytes.Clone(k)
	}
	if rg.Upper.After(lower) {
		parts = append(parts, base.Range{Lower: lower, Upper: rg.Upper})
	}
	return parts
}

func overlapsAnyRange(rg base.Range, ranges []base.Range) bool {
	i := sort.Search(len(ranges), func(i int) bool {
		return ranges[i].Upper.After(rg.Lower)
	})
	return i < len(ranges) && rg.Upper.After(ranges[i].Lower)
}

// subtract returns the parts of rg that no piece of dels holds, in the order
// of their keys, with no empty part. hit reports whether a piece overlaps
// rg, and seq is the smallest number of those pieces. The parts own their
// bounds: a bound that comes from a piece is a copy, so that the state does
// not keep the memory of the memtable.
func subtract(rg base.Range, dels *memtable.Deletions) (parts []base.Range, seq uint64, hit bool) {
	n := dels.Len()
	i := sort.Search(n, func(i int) bool {
		p, _ := dels.At(i)
		return p.Upper.After(rg.Lower)
	})
	lower := rg.Lower
	for ; i < n; i++ {
		p, s := dels.At(i)
		if !rg.Upper.After(p.Lower) {
			break
		}
		if !hit || s < seq {
			seq = s
		}
		hit = true
		if bytes.Compare(p.Lower, lower) > 0 {
			parts = append(parts, base.Range{Lower: lower, Upper: base.UpperAt(bytes.Clone(p.Lower))})
		}
		k, ok := p.Upper.Key()
		if !ok {
			return parts, seq, true
		}
		lower = bytes.Clone(k)
	}
	if rg.Upper.After(lower) {
		parts = append(parts, base.Range{Lower: lower, Upper: rg.Upper})
	}
	return parts, seq, hit
}
