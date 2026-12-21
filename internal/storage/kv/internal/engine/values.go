package engine

import (
	"fmt"
	"iter"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/datafile"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/valuefile"
)

// inlineBytes are the bytes of the large values that the inputs of a step
// hold as values, for each group, by the prefix of the group.
type inlineBytes map[string]uint64

// addGroups adds the bytes of the groups of the properties of a data file.
func (in inlineBytes) addGroups(groups []datafile.GroupBytes) {
	for _, g := range groups {
		in[string(g.Prefix)] += g.Bytes
	}
}

// splitOf returns the prefixes of the groups whose large values the step
// writes into value files: the groups whose bytes in in reach ValueSplitMin.
// It is nil when no group does.
func (e *Engine) splitOf(in inlineBytes) map[string]bool {
	var out map[string]bool
	for _, prefix := range slices.Sorted(maps.Keys(in)) {
		if in[prefix] >= uint64(max(e.fixed.ValueSplitMin, 0)) {
			if out == nil {
				out = map[string]bool{}
			}
			out[prefix] = true
		}
	}
	return out
}

// memtableInline returns the bytes of the large values of each group that
// the flush of the memtable m writes: the newest write of each key that the
// flush writes, when it is a value of LargeValueThreshold bytes or more. It
// walks the memtable in memory, and reads no file.
func (e *Engine) memtableInline(m *memtable.Memtable) (inlineBytes, error) {
	in := inlineBytes{}
	it := m.Newest()
	for ok := it.First(); ok; ok = it.Next() {
		item := it.Item()
		if item.Kind != base.KindValue || int64(len(item.Value)) < e.fixed.LargeValueThreshold {
			continue
		}
		g, err := groupOf(e.group, item.Key)
		if err != nil {
			return nil, err
		}
		in[string(item.Key[:g])] += uint64(len(item.Value))
	}
	return in, it.Close()
}

// filesInline returns the bytes of the large values of each group that the
// data files hold as values, from their properties.
func (e *Engine) filesInline(files []manifest.DataFile) (inlineBytes, error) {
	in := inlineBytes{}
	for _, f := range files {
		rd, err := e.tables.reader(f)
		if err != nil {
			return nil, err
		}
		in.addGroups(rd.Properties().Groups)
	}
	return in, nil
}

// refDrops are the bytes of the value references that a step read and did
// not copy into its output, for each value file.
type refDrops map[base.ValueFileID]uint64

// add counts the item when it is a value reference.
func (d refDrops) add(it base.Item) {
	if it.Kind == base.KindValueRef {
		d[it.Ref.File] += it.Ref.Size
	}
}

// valueFilesAfter returns the value files of a state after a step: the
// value files files of the state before it, with the estimate of the
// referenced bytes of each lowered by its drops, and not below 0, and then
// the new value files news. A drop for an ID that files does not hold is of
// a value that is gone: the reference was not the first item of its key. ok
// is false when nothing changes, so that the new state shares the list.
func valueFilesAfter(files []manifest.ValueFile, drops refDrops, news []manifest.ValueFile) (out []manifest.ValueFile, ok bool) {
	changed := len(news) > 0
	for _, f := range files {
		if d := drops[f.ID]; d > 0 && f.ReferencedBytes > 0 {
			changed = true
			break
		}
	}
	if !changed {
		return nil, false
	}
	out = make([]manifest.ValueFile, 0, len(files)+len(news))
	for _, f := range files {
		d := drops[f.ID]
		f.ReferencedBytes -= min(d, f.ReferencedBytes)
		out = append(out, f)
	}
	return append(out, news...), true
}

// setValueFiles sets in b the value files of the state cur after a step
// that dropped the references drops and wrote the value files of out, and
// the next ID of a value file.
func setValueFiles(b *manifest.Builder, cur *manifest.State, drops refDrops, out *outputs) {
	if files, ok := valueFilesAfter(cur.ValueFiles(), drops, out.values); ok {
		b.SetValueFiles(files)
	}
	b.SetNextValueFileID(out.nextID)
}

// readValue appends to dst the value that ref names, from the value file of
// the state s, and checks it against its checksums. A read follows only a
// reference that is the first item of its key, so a state that does not
// hold the value file, or a value file that does not hold the value, is a
// defect (SE-7), and breaks the engine.
func (e *Engine) readValue(s *manifest.State, ref base.ValueRef, dst []byte) ([]byte, error) {
	f, ok := s.ValueFile(ref.File)
	if !ok {
		return dst, e.fs.Fail(fmt.Errorf("the first item of a key is a reference to the value file %d, which the state of the generation %d does not hold (SE-7)", ref.File, s.Generation()))
	}
	vr, err := e.tables.valueReader(f)
	if err != nil {
		return dst, err
	}
	return vr.ReadValue(dst, ref)
}

// valueOf appends to dst the value of the item it, which a read found first
// in the state s: its value, or the value that its reference names.
func (e *Engine) valueOf(s *manifest.State, it base.Item, dst []byte) ([]byte, error) {
	if it.Kind == base.KindValueRef {
		return e.readValue(s, it.Ref, dst)
	}
	return append(dst, it.Value...), nil
}

// liveness is what the rewrite of a value file found of its values: the
// live ones, in the order of their ordinals, the sum of their sizes, and the
// number of the values that it checked.
type liveness struct {
	live    []valuefile.Entry
	bytes   uint64
	checked int
}

// all reports whether each value that the rewrite checked is live.
func (l *liveness) all() bool { return len(l.live) == l.checked }

// liveValues checks each value of entries, values of the value file f in
// the order of their ordinals. A value is live when a lookup of its key in
// the state s, from the newest place, finds first a reference to the ID of
// f and to the ordinal of the value. A first reference to the ordinal with
// another size or checksum than the file has is a defect. It keeps no block
// of a data file in the cache.
func (e *Engine) liveValues(s *manifest.State, f manifest.ValueFile, entries iter.Seq[valuefile.Entry]) (*liveness, error) {
	l := &liveness{}
	snap := &Snapshot{e: e, state: s, cache: datafile.PeekCache{}}
	for en := range entries {
		l.checked++
		var it base.Item
		var ok bool
		var err error
		if liveFromOldest {
			it, ok, err = e.oldestItem(s, en.Key)
		} else {
			it, ok, err = e.get(snap, en.Key)
		}
		if err != nil {
			return nil, err
		}
		if !ok || it.Kind != base.KindValueRef || it.Ref.File != f.ID || it.Ref.Ordinal != en.Ref.Ordinal {
			continue
		}
		if it.Ref != en.Ref {
			return nil, fmt.Errorf("the first item of the key of the ordinal %d of the value file %d is a reference with the size %d and the checksum %#08x, and the file has %d and %#08x", en.Ref.Ordinal, f.ID, it.Ref.Size, it.Ref.Checksum, en.Ref.Size, en.Ref.Checksum)
		}
		l.live = append(l.live, valuefile.Entry{Key: slices.Clone(en.Key), Ref: en.Ref})
		l.bytes += en.Ref.Size
	}
	return l, nil
}

// oldestItem returns the item of key in the oldest place of the state s
// that holds it: the levels from 6 to 1, then the runs of level 0 from the
// oldest. Only the deliberate defect liveFromOldest uses it.
func (e *Engine) oldestItem(s *manifest.State, key []byte) (base.Item, bool, error) {
	for level := manifest.NumLevels - 1; level >= 1; level-- {
		for _, r := range s.Runs(level) {
			if it, ok, err := e.getRun(r, key, datafile.PeekCache{}); err != nil || ok {
				return it, ok, err
			}
		}
	}
	for _, r := range s.Runs(0) {
		if it, ok, err := e.getRun(r, key, datafile.PeekCache{}); err != nil || ok {
			return it, ok, err
		}
	}
	return base.Item{}, false, nil
}
