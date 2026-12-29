package manifest

import (
	"bytes"
	"cmp"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
)

// NumLevels is the number of the levels: 0 to 6.
const NumLevels = 7

// firstValueFileID is the ID that the empty state gives to its first value
// file.
const firstValueFileID base.ValueFileID = 1

// MaxDataFileKeyRanges is the most key ranges recorded on one DataFile.
const MaxDataFileKeyRanges = 32

// MaxDataFileKeyRangeBound is the longest lower or upper key bound recorded in
// one range of DataFile.KeyRanges.
const MaxDataFileKeyRangeBound = 64

// DataFile is what the manifest holds of a data file.
type DataFile struct {
	Name base.FileName
	// Size is the size of the file, in bytes.
	Size uint64
	// TailChecksum is the checksum of the tail of the file.
	TailChecksum uint32
	// Items is the number of the items of the file.
	Items uint64
	// DeleteMarks is the number of the delete marks among the items.
	DeleteMarks uint64
	// ValueRefs is the number of the value references among the items.
	ValueRefs uint64
	// RawBytes is the sum of the raw bytes (base.Fixed.RawBytes) of the
	// items, which the bound of a step that reads the file counts.
	RawBytes uint64
	// RangeDeleted is the oldest time at which a range deletion hit the
	// file, or the zero time when none did.
	RangeDeleted time.Time
	// Verified is the time up to which overwrites and single-row deletes have
	// been removed from the file, or none when absent from the record.
	Verified opt.Val[time.Time]
	// Hidden is the estimated bytes of older items that the file's delete
	// marks hide in lower levels, or none when unmeasured. It is an
	// estimate and filter, not an exact upper bound.
	Hidden opt.Val[uint64]
	// KeyRanges is a non-empty conservative superset of the keys in the file,
	// in sorted, non-overlapping, non-touching order, bounded by
	// MaxDataFileKeyRanges and MaxDataFileKeyRangeBound. Each slice of the
	// file in its run overlaps at least one range in KeyRanges.
	KeyRanges []base.Range

	// ext holds any trailing extension bytes after Verified and Hidden.
	ext []byte
}

// ValueFile is what the manifest holds of a value file.
type ValueFile struct {
	ID   base.ValueFileID
	Name base.FileName
	// Size is the size of the file, in bytes.
	Size uint64
	// TailChecksum is the checksum of the tail of the file.
	TailChecksum uint32
	// Values is the number of the values of the file.
	Values uint64
	// ValueBytes is the number of the bytes of all the values of the file.
	ValueBytes uint64
	// ReferencedBytes is the estimate of the bytes of the values that a
	// value reference refers to. It is not more than ValueBytes.
	ReferencedBytes uint64
	// Smallest and Largest are the smallest and the largest key of the
	// values.
	Smallest, Largest []byte
	// RangeDeleted is the oldest time at which a range deletion hit the
	// file, or the zero time when none did.
	RangeDeleted time.Time
	// Verified is the time up to which overwrites and single-row deletes have
	// been removed from the file, or none when absent from the record.
	Verified opt.Val[time.Time]

	// ext holds any trailing extension bytes after Verified.
	ext []byte
}

// File is the name and the size of a file that a state names.
type File struct {
	Name base.FileName
	Size uint64
}

// Position is the place of the merge of a level: the start of the level, or
// a key, the largest key of the data file that the last push-down from the
// level chose. The zero Position is the start of the level.
type Position struct {
	key opt.Val[[]byte]
}

// PositionAt returns the position at key. The Position keeps key, so the
// caller must not change it.
func PositionAt(key []byte) Position { return Position{key: opt.Some(key)} }

// Key returns the key of the position. ok is false at the start of the level.
func (p Position) Key() (key []byte, ok bool) { return p.key.Get() }

// Run is a list of slices in the order of their keys, whose ranges do not
// overlap, and the data files that the slices show. A Run does not change.
// States share it.
type Run struct {
	slices []base.Slice
	files  []DataFile // in the order of their names
}

// NewRun returns the run of slices, which show the data files files. Each
// file has one slice or more, and each slice shows one of files. NewRun
// keeps slices and files, and sorts files by their names: the caller must
// not use them after. The error reports a run that breaks a rule, which is
// a defect of the caller.
func NewRun(slices []base.Slice, files []DataFile) (*Run, error) {
	sortFiles(files)
	r := &Run{slices: slices, files: files}
	if err := r.check(); err != nil {
		return nil, err
	}
	return r, nil
}

// Slices returns the slices of the run, in the order of their keys. The
// caller must not change them.
func (r *Run) Slices() []base.Slice { return r.slices }

// Files returns the data files of the run, in the order of their names. The
// caller must not change them.
func (r *Run) Files() []DataFile { return r.files }

// File returns the data file of the run with the name. ok is false when the
// run has no such file.
func (r *Run) File(name base.FileName) (f DataFile, ok bool) {
	i, ok := r.index(name)
	if !ok {
		return DataFile{}, false
	}
	return r.files[i], true
}

// index returns the index of the data file with the name in the files of the
// run. ok is false when the run has no such file.
func (r *Run) index(name base.FileName) (i int, ok bool) {
	return slices.BinarySearchFunc(r.files, name, func(f DataFile, n base.FileName) int { return compareNames(f.Name, n) })
}

// compareNames returns -1, 0, or 1 when the name a is before, the same as,
// or after b, in the order of their strings, as base.FileName.Compare does,
// with no allocation. The strings are the sums in hexadecimal, of one
// length, and then the extension, and ".data" is before ".value".
func compareNames(a, b base.FileName) int {
	sa, sb := a.Sum(), b.Sum()
	if c := bytes.Compare(sa[:], sb[:]); c != 0 {
		return c
	}
	return cmp.Compare(a.Kind(), b.Kind())
}

// sortFiles sorts files by their names.
func sortFiles(files []DataFile) {
	slices.SortFunc(files, func(a, b DataFile) int { return compareNames(a.Name, b.Name) })
}

// check returns an error when the run breaks a rule: a run has a slice or
// more, the slices are in the order of their keys with no overlap and no
// empty range, the files are in the order of their names with no name
// twice, each slice shows a file of the run and overlaps at least one key
// range of that file, and each file has a slice.
func (r *Run) check() error {
	if len(r.slices) == 0 {
		return fmt.Errorf("a run has no slice")
	}
	if len(r.slices) > math.MaxUint32 || len(r.files) > math.MaxUint32 {
		return fmt.Errorf("a run has %d slices and %d data files, more than the %d that a manifest holds", len(r.slices), len(r.files), uint32(math.MaxUint32))
	}
	for i := range r.files {
		f := &r.files[i]
		if err := f.check(); err != nil {
			return fmt.Errorf("the data file %d of the run: %w", i, err)
		}
		if i > 0 && compareNames(r.files[i-1].Name, f.Name) >= 0 {
			return fmt.Errorf("the data file %d of the run is not after the data file before it in the order of the names", i)
		}
	}
	used := make([]bool, len(r.files))
	for i, s := range r.slices {
		if err := checkRange(s.Range); err != nil {
			return fmt.Errorf("the slice %d of the run: %w", i, err)
		}
		if i > 0 {
			prev, ok := r.slices[i-1].Range.Upper.Key()
			if !ok || base.Compare(prev, s.Range.Lower) > 0 {
				return fmt.Errorf("the slice %d of the run is not after the slice before it", i)
			}
		}
		j, ok := r.index(s.File)
		if !ok {
			return fmt.Errorf("the slice %d of the run shows the data file %s, which the run does not hold", i, s.File)
		}
		if !slices.ContainsFunc(r.files[j].KeyRanges, func(kr base.Range) bool { return s.Range.Overlaps(kr) }) {
			return fmt.Errorf("the slice %d of the run does not overlap any key range of its data file %s", i, s.File)
		}
		used[j] = true
	}
	for j, u := range used {
		if !u {
			return fmt.Errorf("the run holds the data file %s, which no slice of the run shows", r.files[j].Name)
		}
	}
	return nil
}

// checkRange returns an error when r is empty, or when a bound is too long
// for a manifest.
func checkRange(r base.Range) error {
	upper, _ := r.Upper.Key()
	if err := checkKey(r.Lower); err != nil {
		return err
	}
	if err := checkKey(upper); err != nil {
		return err
	}
	if r.IsEmpty() {
		return fmt.Errorf("the range of the slice is empty")
	}
	return nil
}

// checkKey returns an error when key is too long for a manifest.
func checkKey(key []byte) error {
	if len(key) > math.MaxUint32 {
		return fmt.Errorf("a key of %d bytes is longer than the %d bytes that a manifest holds", len(key), uint32(math.MaxUint32))
	}
	return nil
}

// check returns an error when the facts of the data file break a rule.
func (f *DataFile) check() error {
	switch {
	case f.Name.Kind() != base.DataFile:
		return fmt.Errorf("the name of the data file is the name of a %s", f.Name.Kind())
	case f.Items == 0:
		return fmt.Errorf("the data file %s has no item", f.Name)
	case f.DeleteMarks > f.Items || f.ValueRefs > f.Items-f.DeleteMarks:
		return fmt.Errorf("the data file %s has %d delete marks and %d value references, more than its %d items", f.Name, f.DeleteMarks, f.ValueRefs, f.Items)
	case f.RawBytes < f.ValueRefs*base.ValueRefSize:
		return fmt.Errorf("the data file %s has %d raw bytes, fewer than the %d bytes of its %d value references", f.Name, f.RawBytes, f.ValueRefs*base.ValueRefSize, f.ValueRefs)
	case f.Hidden.IsSome() && !f.Verified.IsSome():
		return fmt.Errorf("the data file %s has a hidden byte estimate without a verified time", f.Name)
	case len(f.ext) > 0 && !f.Verified.IsSome():
		return fmt.Errorf("the data file %s has %d trailing extension bytes without a verified time", f.Name, len(f.ext))
	case f.Verified.IsSome() && uint64(dataFileExtLen(f.Hidden, f.ext)) > math.MaxUint32:
		return fmt.Errorf("the extension of the data file %s has %d bytes, more than the %d that a manifest holds", f.Name, uint64(dataFileExtLen(f.Hidden, f.ext)), uint32(math.MaxUint32))
	}
	if v, ok := f.Verified.Get(); ok {
		if err := checkTime(v, "the verified time of the data file "+f.Name.String()); err != nil {
			return err
		}
	}
	if err := checkKeyRanges(f.KeyRanges, f.Name); err != nil {
		return err
	}
	return checkTime(f.RangeDeleted, "the time of the range deletion of the data file "+f.Name.String())
}

// checkKeyRanges verifies that ranges are non-empty, stay within the manifest
// bounds, and are non-empty ranges in sorted, non-overlapping, non-touching
// order.
func checkKeyRanges(ranges []base.Range, name base.FileName) error {
	if len(ranges) == 0 {
		return fmt.Errorf("the data file %s has no key range", name)
	}
	if len(ranges) > MaxDataFileKeyRanges {
		return fmt.Errorf("the data file %s has %d key ranges, more than the limit %d", name, len(ranges), MaxDataFileKeyRanges)
	}
	for i, rg := range ranges {
		if err := checkRange(rg); err != nil {
			return fmt.Errorf("the key range %d of the data file %s: %w", i, name, err)
		}
		if len(rg.Lower) > MaxDataFileKeyRangeBound {
			return fmt.Errorf("the lower bound of key range %d of the data file %s has %d bytes, more than the limit %d", i, name, len(rg.Lower), MaxDataFileKeyRangeBound)
		}
		if upper, ok := rg.Upper.Key(); ok && len(upper) > MaxDataFileKeyRangeBound {
			return fmt.Errorf("the upper bound of key range %d of the data file %s has %d bytes, more than the limit %d", i, name, len(upper), MaxDataFileKeyRangeBound)
		}
		if i > 0 {
			prev, ok := ranges[i-1].Upper.Key()
			if !ok || base.Compare(prev, rg.Lower) >= 0 {
				return fmt.Errorf("the key range %d of the data file %s is not strictly after the range before it", i, name)
			}
		}
	}
	return nil
}

// check returns an error when the facts of the value file break a rule.
func (f *ValueFile) check() error {
	switch {
	case f.Name.Kind() != base.ValueFile:
		return fmt.Errorf("the name of the value file %d is the name of a %s", f.ID, f.Name.Kind())
	case f.Values == 0:
		return fmt.Errorf("the value file %d has no value", f.ID)
	case f.ReferencedBytes > f.ValueBytes:
		return fmt.Errorf("the value file %d has an estimate of %d referenced bytes, more than its %d bytes of values", f.ID, f.ReferencedBytes, f.ValueBytes)
	case base.Compare(f.Smallest, f.Largest) > 0:
		return fmt.Errorf("the smallest key of the value file %d is after its largest key", f.ID)
	case len(f.ext) > 0 && !f.Verified.IsSome():
		return fmt.Errorf("the value file %d has %d trailing extension bytes without a verified time", f.ID, len(f.ext))
	case f.Verified.IsSome() && uint64(timeSize)+uint64(len(f.ext)) > math.MaxUint32:
		return fmt.Errorf("the extension of the value file %d has %d bytes, more than the %d that a manifest holds", f.ID, uint64(timeSize)+uint64(len(f.ext)), uint32(math.MaxUint32))
	}
	if err := checkKey(f.Smallest); err != nil {
		return err
	}
	if err := checkKey(f.Largest); err != nil {
		return err
	}
	if v, ok := f.Verified.Get(); ok {
		if err := checkTime(v, fmt.Sprintf("the verified time of the value file %d", f.ID)); err != nil {
			return err
		}
	}
	return checkTime(f.RangeDeleted, fmt.Sprintf("the time of the range deletion of the value file %d", f.ID))
}

// The times that a manifest holds: the nanoseconds since the Unix epoch in
// an int64.
var (
	minTime = time.Unix(0, math.MinInt64)
	maxTime = time.Unix(0, math.MaxInt64)
)

// checkTime returns an error when t is not the zero time and a manifest
// cannot hold it. what names the time in the error.
func checkTime(t time.Time, what string) error {
	if t.IsZero() || (!t.Before(minTime) && !t.After(maxTime)) {
		return nil
	}
	return fmt.Errorf("%s is not from %s to %s, the times that a manifest holds", what, minTime.UTC().Format(time.RFC3339), maxTime.UTC().Format(time.RFC3339))
}

// level is the runs of a level, and its position of the merge.
type level struct {
	runs []*Run
	pos  Position
}

// State is the durable state of the storage engine: what a manifest holds. A
// State does not change. A new state shares the runs of the levels that did
// not change, so a snapshot that holds an old state keeps only the levels
// that later steps changed.
type State struct {
	gen             uint64
	applied         opt.Val[[]byte]
	levels          [NumLevels]level
	valueFiles      []ValueFile // in the order of their IDs
	nextValueFileID base.ValueFileID
	newest          time.Time

	// timeline is the cumulative-uptime timeline ID of the state, or none
	// when absent from the manifest extension.
	timeline opt.Val[base.TimelineID]
	// ext holds any trailing extension bytes after timeline.
	ext []byte
}

// Empty returns the state of the generation 1 that holds nothing.
func Empty() *State { return &State{gen: 1, nextValueFileID: firstValueFileID} }

// Generation returns the generation of the state.
func (s *State) Generation() uint64 { return s.gen }

// Applied returns the applied record of the state. ok is false when the
// state has no applied record. The caller must not change the record.
func (s *State) Applied() (record []byte, ok bool) { return s.applied.Get() }

// Runs returns the runs of the level: for the level 0, its runs from the
// oldest to the newest; for the levels 1 to 6, no run or one. The caller
// must not change them.
func (s *State) Runs(level int) []*Run { return s.levels[level].runs }

// MergePosition returns the position of the merge of the level.
func (s *State) MergePosition(level int) Position { return s.levels[level].pos }

// ValueFiles returns the value files, in the order of their IDs. The caller
// must not change them.
func (s *State) ValueFiles() []ValueFile { return s.valueFiles }

// ValueFile returns the value file with the ID. ok is false when the state
// has no such value file.
func (s *State) ValueFile(id base.ValueFileID) (f ValueFile, ok bool) {
	i, ok := slices.BinarySearchFunc(s.valueFiles, id, func(f ValueFile, id base.ValueFileID) int { return cmpID(f.ID, id) })
	if !ok {
		return ValueFile{}, false
	}
	return s.valueFiles[i], true
}

// DataFile returns the data file with the name. ok is false when the state
// has no such data file.
func (s *State) DataFile(name base.FileName) (f DataFile, ok bool) {
	for _, l := range s.levels {
		for _, r := range l.runs {
			if f, ok := r.File(name); ok {
				return f, true
			}
		}
	}
	return DataFile{}, false
}

// NextValueFileID returns the ID that the next new value file takes.
func (s *State) NextValueFileID() base.ValueFileID { return s.nextValueFileID }

// NewestTime returns the newest time that the storage engine saw, or the
// zero time when it saw none.
func (s *State) NewestTime() time.Time { return s.newest }

// TimelineID returns the cumulative-uptime timeline ID recorded in the
// manifest extension, or false when absent.
func (s *State) TimelineID() (base.TimelineID, bool) { return s.timeline.Get() }

// Files returns the names and the sizes of the data files and the value
// files of the state, in the order of their names.
func (s *State) Files() []File {
	var out []File
	for _, l := range s.levels {
		for _, r := range l.runs {
			for _, f := range r.files {
				out = append(out, File{Name: f.Name, Size: f.Size})
			}
		}
	}
	for _, f := range s.valueFiles {
		out = append(out, File{Name: f.Name, Size: f.Size})
	}
	slices.SortFunc(out, func(a, b File) int { return compareNames(a.Name, b.Name) })
	return out
}

// cmpID compares two IDs of value files.
func cmpID(a, b base.ValueFileID) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// check returns an error when the state breaks a rule that is not a rule of
// one run: the generation is 1 or more, the levels 1 to 6 have one run at
// most, no name is in two runs or twice in the value files, the value files
// are in the order of their IDs, and each ID is 1 or more and before the next
// ID.
func (s *State) check() error {
	if s.gen == 0 {
		return fmt.Errorf("the state has the generation 0, and the generations start at 1")
	}
	if s.nextValueFileID < firstValueFileID {
		return fmt.Errorf("the next ID of a value file is %d, and the IDs start at %d", s.nextValueFileID, firstValueFileID)
	}
	applied, _ := s.applied.Get()
	if len(applied) > math.MaxUint32 {
		return fmt.Errorf("the applied record of %d bytes is longer than the %d bytes that a manifest holds", len(applied), uint32(math.MaxUint32))
	}
	if len(s.ext) > 0 && !s.timeline.IsSome() {
		return fmt.Errorf("the state has %d trailing extension bytes without a timeline ID", len(s.ext))
	}
	if s.timeline.IsSome() && uint64(timelineIDSize)+uint64(len(s.ext)) > math.MaxUint32 {
		return fmt.Errorf("the extension of the state has %d bytes, more than the %d that a manifest holds", uint64(timelineIDSize)+uint64(len(s.ext)), uint32(math.MaxUint32))
	}
	if err := checkTime(s.newest, "the newest time"); err != nil {
		return err
	}
	var names []base.FileName
	for lv, l := range s.levels {
		if lv > 0 && len(l.runs) > 1 {
			return fmt.Errorf("the level %d has %d runs, and the levels 1 to %d have one run at most", lv, len(l.runs), NumLevels-1)
		}
		if len(l.runs) > math.MaxUint32 {
			return fmt.Errorf("the level %d has %d runs, more than the %d that a manifest holds", lv, len(l.runs), uint32(math.MaxUint32))
		}
		if posKey, ok := l.pos.key.Get(); ok {
			if err := checkKey(posKey); err != nil {
				return fmt.Errorf("the position of the merge of the level %d: %w", lv, err)
			}
		}
		for i, r := range l.runs {
			if r == nil {
				return fmt.Errorf("the run %d of the level %d is nil", i, lv)
			}
			for _, f := range r.files {
				names = append(names, f.Name)
			}
		}
	}
	if len(s.valueFiles) > math.MaxUint32 {
		return fmt.Errorf("the state has %d value files, more than the %d that a manifest holds", len(s.valueFiles), uint32(math.MaxUint32))
	}
	for i := range s.valueFiles {
		f := &s.valueFiles[i]
		if err := f.check(); err != nil {
			return err
		}
		if f.ID < firstValueFileID || f.ID >= s.nextValueFileID {
			return fmt.Errorf("the value file %d has an ID that is not from %d up to the next ID %d", f.ID, firstValueFileID, s.nextValueFileID)
		}
		if i > 0 && s.valueFiles[i-1].ID >= f.ID {
			return fmt.Errorf("the value file %d is not after the value file %d in the order of the IDs", f.ID, s.valueFiles[i-1].ID)
		}
		names = append(names, f.Name)
	}
	slices.SortFunc(names, compareNames)
	for i := 1; i < len(names); i++ {
		if names[i-1] == names[i] {
			return fmt.Errorf("the state names the file %s twice", names[i])
		}
	}
	return nil
}

// Builder makes a new state from a state. Each method changes one part of
// the new state, and Build checks the whole state.
type Builder struct {
	s State
}

// Edit returns a Builder of the state that follows s: the same parts as s,
// with the next generation. The new state has no timeline ID and no extension.
func (s *State) Edit() *Builder {
	b := &Builder{s: *s}
	b.s.gen++
	b.s.timeline = opt.None[base.TimelineID]()
	b.s.ext = nil
	return b
}

// SetTimelineID sets the cumulative-uptime timeline ID of the new state.
func (b *Builder) SetTimelineID(id base.TimelineID) {
	b.s.timeline = opt.Some(id)
}

// SetApplied sets the applied record. The state keeps record, so the caller
// must not change it.
func (b *Builder) SetApplied(record []byte) {
	if record == nil {
		record = []byte{}
	}
	b.s.applied = opt.Some(record)
}

// SetRuns sets the runs of the level: for the level 0, its runs from the
// oldest to the newest; for the levels 1 to 6, no run or one. The state
// keeps runs, so the caller must not change it.
func (b *Builder) SetRuns(level int, runs []*Run) { b.s.levels[level].runs = runs }

// SetMergePosition sets the position of the merge of the level.
func (b *Builder) SetMergePosition(level int, p Position) { b.s.levels[level].pos = p }

// SetValueFiles sets the value files, in the order of their IDs. The state
// keeps files, so the caller must not change it.
func (b *Builder) SetValueFiles(files []ValueFile) { b.s.valueFiles = files }

// SetNextValueFileID sets the ID that the next new value file takes.
func (b *Builder) SetNextValueFileID(id base.ValueFileID) { b.s.nextValueFileID = id }

// SetNewestTime sets the newest time that the storage engine saw.
func (b *Builder) SetNewestTime(t time.Time) { b.s.newest = t }

// Build returns the new state. The error reports a state that breaks a rule,
// which is a defect of the caller.
func (b *Builder) Build() (*State, error) {
	s := b.s
	if err := s.check(); err != nil {
		return nil, err
	}
	return &s, nil
}
