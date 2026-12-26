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

// applyDeletions applies the deleted range dels to each slice of the state
// cur, in the builder b of the state that follows it. dels are the range
// deletions of a memtable, as OldestDeletions gives them: their union is the
// deleted range. rawDels are all range deletions of the memtable with their
// origin elapsed durations, used to find the oldest origin timestamp across
// overlapping deletions (including later-seq deletions backdated earlier via
// Elapsed). times are the times of the batches of the memtable that have a
// delete of a range. The rules are:
//
//   - a slice whose range the deleted range holds whole leaves its run;
//   - a slice whose range the deleted range holds in part keeps the parts
//     that the deleted range does not hold, one slice for each part;
//   - a data file that lost a slice or a part of one, and keeps a slice,
//     gets the oldest origin time of the range deletions that overlap one
//     of its slices, unless it has an older time;
//   - a data file with no slice left leaves the state, and a run with no
//     slice left leaves its level;
//   - the merge position of a level that the deleted range holds goes back
//     to the start of the level;
//   - a value file whose keys, from the smallest to the largest, the
//     deleted range holds whole leaves the state: each of its values is of
//     a deleted key;
//   - a value file whose keys the deleted range holds in part gets the
//     oldest origin time of the range deletions that overlap them, unless
//     it has an older time.
//
// It reads no file. A run that no piece overlaps stays the same run, so the
// new state shares it, and so do the value files when no piece overlaps
// one.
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
// whether a piece of dels overlaps a slice of r. The run is r itself when no
// piece does, and nil when no slice is left.
func narrowRun(r *manifest.Run, dels *memtable.Deletions, rawDels []memtable.Deletion, times []rangeTime) (*manifest.Run, bool, error) {
	var ss []base.Slice
	// oldest is the oldest origin time of the deletions that overlap a slice
	// of each hit data file.
	var oldest map[base.FileName]time.Time
	for _, s := range r.Slices() {
		parts, _, hit := subtract(s.Range, dels)
		if !hit {
			ss = append(ss, s)
			continue
		}
		at, err := oldestOriginAt(s.Range, rawDels, times)
		if err != nil {
			return nil, true, err
		}
		if oldest == nil {
			oldest = map[base.FileName]time.Time{}
		}
		if old, ok := oldest[s.File]; !ok || at.Before(old) {
			oldest[s.File] = at
		}
		for _, p := range parts {
			ss = append(ss, base.Slice{File: s.File, Range: p})
		}
	}
	if oldest == nil {
		return r, false, nil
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
		if at, ok := oldest[f.Name]; ok {
			if (f.RangeDeleted.IsZero() || at.Before(f.RangeDeleted)) && !defectOn(defectFlushRecordsNoDeletionTime) {
				f.RangeDeleted = at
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
