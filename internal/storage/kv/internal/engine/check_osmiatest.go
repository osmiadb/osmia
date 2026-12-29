//go:build osmiatest

package engine

import (
	"bytes"
	"fmt"
	"sort"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/cache"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/datafile"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
)

// checkStep returns an error when a read of the state next gives another
// result than the same read of the state cur (SE-3). A step that is not a
// flush only writes the same state into other files. The swap of the step
// calls it, while the files of both states are on the disk.
func (e *Engine) checkStep(cur, next *manifest.State) error {
	if noReadCheck {
		return nil
	}
	if err := sameReads(e, cur, next); err != nil {
		return fmt.Errorf("the step changed a read (SE-3): %w", err)
	}
	return checkOverlaps(cur, next, uint64(e.fixed.OverlapMax))
}

// checkOverlaps returns an error unless each data file that the step from
// cur to next put into a level from 1 to 5 overlaps at most limit bytes of
// the level after it, or overlaps only the data files that its first key
// overlaps. A new file ends before a key that would make it overlap more,
// and a data file moves only when it overlaps at most limit bytes, so that a
// later push-down of the file reads a bounded amount.
func checkOverlaps(cur, next *manifest.State, limit uint64) error {
	for level := 1; level < manifest.NumLevels-1; level++ {
		after := runOf(next, level+1)
		was := map[base.FileName]bool{}
		for _, r := range cur.Runs(level) {
			for _, f := range r.Files() {
				was[f.Name] = true
			}
		}
		for _, r := range next.Runs(level) {
			for _, in := range filesOf(r, func(n base.FileName) bool { return !was[n] }) {
				n := overlapBytes(after, in.slices)
				if n <= limit {
					continue
				}
				first := in.slices[0].Range.Lower
				point := []base.Slice{{Range: base.Range{Lower: first, Upper: base.UpperAt(base.KeyAfter(first))}}}
				if overlapBytes(after, point) != n {
					return fmt.Errorf("the data file %s that the step put into the level %d overlaps %d bytes of the level after it, more than the limit %d", in.file.Name, level, n, limit)
				}
			}
		}
	}
	return nil
}

// sameReads returns an error unless a walk of all the keys of a and of b
// gives the same keys and values, and a get of each of those keys in a and
// in b gives the same value.
func sameReads(e *Engine, a, b *manifest.State) error {
	ka, va, err := walkState(e, a)
	if err != nil {
		return err
	}
	kb, vb, err := walkState(e, b)
	if err != nil {
		return err
	}
	if len(ka) != len(kb) {
		return fmt.Errorf("a walk of the state before gave %d keys, and of the state after %d", len(ka), len(kb))
	}
	for i := range ka {
		if !bytes.Equal(ka[i], kb[i]) || !bytes.Equal(va[i], vb[i]) {
			return fmt.Errorf("the key %d of a walk of the state after differs from the state before", i)
		}
	}
	// Reuse decoded blocks across the sorted point lookups of one check without
	// filling the engine's shared block cache.
	blocks := cache.New(4 << 20)
	for i, k := range ka {
		for _, s := range []*manifest.State{a, b} {
			value, found, err := (&Snapshot{e: e, state: s, cache: datafile.LocalCache{Cache: blocks}}).Get(k)
			if err != nil {
				return err
			}
			if !found || !bytes.Equal(value, va[i]) {
				return fmt.Errorf("a get of the key %d of the walk differs from the walk", i)
			}
		}
	}
	return nil
}

// walkState returns the keys and the values of a walk of all the keys of
// the state s.
func walkState(e *Engine, s *manifest.State) (keys, values [][]byte, err error) {
	err = e.scan(&Snapshot{e: e, state: s, cache: datafile.PeekCache{}}, allKeys, func(k, v []byte) error {
		keys = append(keys, bytes.Clone(k))
		values = append(values, bytes.Clone(v))
		return nil
	})
	return keys, values, err
}

// checkRuns breaks the engine unless the current state keeps the rules of
// the runs (SE-4). Each step calls it before it returns. With keys, it also
// reads the smallest and the largest key of each data file, and checks that
// each slice is within them. A flush reads no file, so the check after a
// flush reads none either: the slices of the new run are the ranges of the
// keys that the flush wrote.
func (e *Engine) checkRuns(keys bool) error {
	s := e.versions.current()
	if err := runRules(e, s, keys); err != nil {
		return e.fs.Fail(fmt.Errorf("the state of the generation %d breaks a rule of the runs (SE-4): %w", s.Generation(), err))
	}
	return nil
}

// runRules returns an error unless, in the state s, the levels 1 to 6 have
// one run at most, the slices of each run are in the order of their keys
// with no overlap and no empty range, and the slices of one data file are in
// one run. With keys, the range of each slice must also be within the range
// of the keys of its data file.
func runRules(e *Engine, s *manifest.State, keys bool) error {
	runOf := map[base.FileName]string{}
	for level := range manifest.NumLevels {
		runs := s.Runs(level)
		if level > 0 && len(runs) > 1 {
			return fmt.Errorf("the level %d has %d runs", level, len(runs))
		}
		for i, r := range runs {
			where := fmt.Sprintf("the run %d of the level %d", i, level)
			ss := r.Slices()
			for j, sl := range ss {
				if sl.Range.IsEmpty() {
					return fmt.Errorf("the slice %d of %s is empty", j, where)
				}
				if j > 0 {
					prev, ok := ss[j-1].Range.Upper.Key()
					if !ok || bytes.Compare(prev, sl.Range.Lower) > 0 {
						return fmt.Errorf("the slice %d of %s is not after the slice before it", j, where)
					}
				}
				if other, ok := runOf[sl.File]; ok && other != where {
					return fmt.Errorf("the data file %s has slices in %s and in %s", sl.File, other, where)
				}
				runOf[sl.File] = where
				f, ok := r.File(sl.File)
				if !ok {
					return fmt.Errorf("the slice %d of %s shows the data file %s, which the run does not hold", j, where, sl.File)
				}
				if !keys {
					continue
				}
				rd, err := e.tables.reader(f)
				if err != nil {
					return err
				}
				props := rd.Properties()
				if !base.RangeOf(props.Smallest, props.Largest).Covers(sl.Range) {
					return fmt.Errorf("the slice %d of %s is not within the keys of its data file %s", j, where, sl.File)
				}
				if len(f.KeyRanges) > 0 {
					it := rd.IterWith(sl.Range, datafile.PeekCache{})
					for ok := it.First(); ok; ok = it.Next() {
						if k := it.Item().Key; !containsKeyRange(f.KeyRanges, k) {
							return base.JoinErr(fmt.Errorf("the data file %s holds key %x in slice %d of %s outside its KeyRanges", sl.File, k, j, where), it.Close())
						}
					}
					if err := base.JoinErr(it.Err(), it.Close()); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}

func containsKeyRange(ranges []base.Range, key []byte) bool {
	i := sort.Search(len(ranges), func(i int) bool {
		return ranges[i].Upper.After(key)
	})
	return i < len(ranges) && ranges[i].Contains(key)
}

// checkRefs breaks the engine unless each key whose first item in the
// current state is a value reference names a value that the state holds
// (SE-7): the state names the value file of the ID, the file holds the
// ordinal, with the size and the checksum of the reference, and the value
// reads whole and matches its checksums. Each step calls it before it
// returns.
func (e *Engine) checkRefs() error {
	if noRefCheck {
		return nil
	}
	s := e.versions.current()
	if err := refRules(e, s); err != nil {
		return e.fs.Fail(fmt.Errorf("the state of the generation %d breaks a rule of the value references (SE-7): %w", s.Generation(), err))
	}
	return nil
}

// refRules returns an error unless each key whose first item in the state s
// is a value reference names a value that s holds, with the size and the
// checksum of the reference, and the value reads whole.
func refRules(e *Engine, s *manifest.State) error {
	var srcs []base.Iterator
	runs := s.Runs(0)
	for i := len(runs) - 1; i >= 0; i-- {
		srcs = append(srcs, &runIter{e: e, run: runs[i], bounds: allKeys, cache: datafile.PeekCache{}})
	}
	for level := 1; level < manifest.NumLevels; level++ {
		for _, r := range s.Runs(level) {
			srcs = append(srcs, &runIter{e: e, run: r, bounds: allKeys, cache: datafile.PeekCache{}})
		}
	}
	var value []byte
	err := mergeItems(srcs, &mergeStats{}, refDrops{}, func(it base.Item) error {
		if it.Kind != base.KindValueRef {
			return nil
		}
		ref := it.Ref
		f, ok := s.ValueFile(ref.File)
		if !ok {
			return fmt.Errorf("the first item of a key is a reference to the value file %d, which the state does not name", ref.File)
		}
		vr, err := e.tables.valueReader(f)
		if err != nil {
			return err
		}
		en, ok := vr.Lookup(ref.Ordinal)
		if !ok {
			return fmt.Errorf("the first item of a key is a reference to the ordinal %d of the value file %d, which the file does not hold", ref.Ordinal, ref.File)
		}
		if en.Ref != ref {
			return fmt.Errorf("the first item of a key is a reference to the ordinal %d of the value file %d with the size %d and the checksum %#08x, and the file has %d and %#08x", ref.Ordinal, ref.File, ref.Size, ref.Checksum, en.Ref.Size, en.Ref.Checksum)
		}
		value, err = vr.ReadValue(value[:0], ref)
		return err
	})
	for _, src := range srcs {
		err = base.JoinErr(err, src.Close())
	}
	return err
}

// checkNames breaks the engine unless each name in its directory is one that
// SE-5 allows: the manifest, a file that a held state names, the lock file,
// or the temporary area. With opened, the temporary area must be empty, as
// the open leaves it. Open calls it at its end, and each step before it
// returns.
func (e *Engine) checkNames(opened bool) error {
	if err := e.dir.CheckNames(opened); err != nil {
		return e.fs.Fail(err)
	}
	return nil
}
