package datafile

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash"
	"maps"
	"math"
	"slices"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/block"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/disk"
)

// Options are the options of a Writer.
type Options struct {
	// Version is the format version of the file. It must be FormatVersion1.
	Version uint32
	// Fixed are the fixed values of the storage engine. The writer uses
	// DataBlockSizeTarget, LargeValueThreshold, and SyncInterval.
	Fixed base.Fixed
	// Group gives the group of a key, for the bytes of the large values of
	// each group.
	Group base.GroupFunc
	// NoFilter makes a file with no filter, for a file written into level 6.
	NoFilter bool
	// Generation is the generation of the manifest of the step that writes the
	// file.
	Generation uint64
	// Number is the number of the file in that step.
	Number uint32
}

// Result is what a Writer wrote.
type Result struct {
	// Name is the name of the file, from the SHA-256 of all its bytes.
	Name base.FileName
	// Size is the size of the file.
	Size int64
	// TailChecksum is the checksum of the tail, which the manifest holds.
	TailChecksum uint32
	// Properties are the properties of the file.
	Properties Properties
}

// errFinished is returned when Add or Finish is called after Finish or Abort.
var errFinished = errors.New("the writer of the data file is finished")

type writerState uint8

const (
	writerOpen writerState = iota
	writerFinished
	writerAborted
)

// Writer writes a data file from items in the order of their keys. A Writer
// is for one goroutine.
type Writer struct {
	f    *disk.Writer
	opts Options
	sum  hash.Hash
	off  uint64
	// unsynced is the number of bytes written since the last sync.
	unsynced int64
	state    writerState
	err      error

	data    block.DataBuilder
	lastKey []byte
	// noBlockGuard and noIndexGuard leave out, as deliberate defects of a
	// test, the rule that a data block, or an index block, ends only after
	// a separator that it pays for.
	noBlockGuard, noIndexGuard bool
	// levels are the index blocks that are not written, from the leaves up.
	levels []indexLevel
	filter filterBuilder
	props  Properties
	groups map[string]uint64
}

// indexLevel is the index block of one level that the writer fills.
type indexLevel struct {
	b       block.IndexBuilder
	lastSep []byte
}

// Create creates the file at path, and returns a Writer of it. path is a
// temporary name; the caller renames the file after Finish.
func Create(d *disk.FS, path string, opts Options) (*Writer, error) {
	if err := opts.check(); err != nil {
		return nil, err
	}
	f, err := d.Create(path)
	if err != nil {
		return nil, err
	}
	return NewWriter(f, opts)
}

// NewWriter returns a Writer of the new empty file f, which the caller made
// under a temporary name. The Writer owns f: Finish and Abort close it. When
// the options are wrong, NewWriter closes f, and returns the error.
func NewWriter(f *disk.Writer, opts Options) (*Writer, error) {
	if err := opts.check(); err != nil {
		if cerr := f.Close(); cerr != nil {
			return nil, errors.Join(err, cerr)
		}
		return nil, err
	}
	return &Writer{
		f:    f,
		opts: opts,
		sum:  sha256.New(),
		props: Properties{
			Version:    opts.Version,
			Generation: opts.Generation,
			Number:     opts.Number,
		},
		groups: map[string]uint64{},
	}, nil
}

// check returns an error when the options are wrong: a format version that
// this build does not write, or no function for the groups.
func (o Options) check() error {
	if o.Version != FormatVersion1 {
		return fmt.Errorf("the writer of a data file got the format version %d, and this build writes only the version %d", o.Version, FormatVersion1)
	}
	if o.Group == nil {
		return errors.New("the writer of a data file got no function for the groups of the keys")
	}
	return nil
}

// itemSize returns the bytes that it adds to a data block, or more.
func itemSize(it base.Item) int {
	size := 1 + 4 + 4 + 4 + len(it.Key)
	switch it.Kind {
	case base.KindValue:
		size += len(it.Value)
	case base.KindValueRef:
		size += base.ValueRefSize
	case base.KindDelete:
	}
	return size
}

// Add adds an item. Its key must be after the key of the item before it. Add
// copies the key and the value. After a failure, the Writer fails each call
// with the same error.
func (w *Writer) Add(it base.Item) error {
	if w.err != nil {
		return w.err
	}
	if w.state != writerOpen {
		return errFinished
	}
	if w.props.Items > 0 && bytes.Compare(it.Key, w.lastKey) <= 0 {
		return w.fail(fmt.Errorf("the item %d of a data file is not after the item before it", w.props.Items))
	}
	group := w.opts.Group(it.Key)
	if group < 0 || group > len(it.Key) {
		return w.fail(fmt.Errorf("the group of the key of the item %d of a data file has the length %d, which is not from 0 to the %d bytes of the key", w.props.Items, group, len(it.Key)))
	}
	if err := w.endBlocks(it); err != nil {
		return err
	}
	if err := w.data.Add(it); err != nil {
		return w.fail(err)
	}
	switch it.Kind {
	case base.KindDelete:
		w.props.Deletes++
	case base.KindValueRef:
		w.props.ValueRefs++
	case base.KindValue:
		if int64(len(it.Value)) >= w.opts.Fixed.LargeValueThreshold {
			w.groups[string(it.Key[:group])] += uint64(len(it.Value))
		}
	}
	valueLen := len(it.Value)
	if it.Kind == base.KindValueRef {
		valueLen = base.ValueRefSize
	}
	w.props.RawBytes += w.opts.Fixed.RawBytes(len(it.Key), it.Kind, valueLen)
	if w.props.Items == 0 {
		w.props.Smallest = slices.Clone(it.Key)
	}
	w.props.Items++
	w.lastKey = append(w.lastKey[:0], it.Key...)
	if !w.opts.NoFilter {
		w.filter.add(it.Key)
	}
	return nil
}

// fail keeps err as the error of the Writer, and returns it.
func (w *Writer) fail(err error) error {
	w.err = err
	return err
}

// write writes a physical block, and returns its handle.
func (w *Writer) write(phys []byte, checksum uint32) (block.Handle, error) {
	if uint64(len(phys)) > math.MaxUint32 {
		return block.Handle{}, w.fail(fmt.Errorf("a block of %d bytes does not fit in a data file, whose blocks have %d bytes at most", len(phys), uint32(math.MaxUint32)))
	}
	h := block.Handle{Offset: w.off, Size: uint32(len(phys)), Checksum: checksum}
	if err := w.writeBytes(phys); err != nil {
		return block.Handle{}, err
	}
	return h, nil
}

// writeBytes writes b, and syncs the file when SyncInterval bytes or more
// are not synced.
func (w *Writer) writeBytes(b []byte) error {
	if err := w.f.Write(b); err != nil {
		return w.fail(err)
	}
	_, _ = w.sum.Write(b) // the Write of a hash.Hash never fails
	w.off += uint64(len(b))
	w.unsynced += int64(len(b))
	if w.unsynced >= w.opts.Fixed.SyncInterval {
		if err := w.f.Sync(); err != nil {
			return w.fail(err)
		}
		w.unsynced = 0
	}
	return nil
}

// freeSeparator is the length of a separator that a data block may always
// end at. A longer separator must be paid for by the prefix that the items
// of the block share.
const freeSeparator = 64

// endBlocks ends data blocks before the item it, while the block that the
// writer fills would be larger than DataBlockSizeTarget with it. Each block
// ends at the last item after which it may end, and the items after that go
// on into the next block.
func (w *Writer) endBlocks(it base.Item) error {
	for w.data.Len() > 0 && int64(w.data.Size()+itemSize(it)) > w.opts.Fixed.DataBlockSizeTarget {
		n, sep := w.cut(it.Key)
		if n == 0 {
			return nil
		}
		if err := w.finishData(n, sep); err != nil {
			return err
		}
	}
	return nil
}

// cut returns the number of the first items of the block that the writer
// fills after which the block may end, and the separator there, with next
// the key of the item that comes after the block. It is the largest n whose
// separator has at most freeSeparator bytes more than the bytes that the
// shared prefix of the n items saves: the prefix is in the block once, not n
// times. It is 0 when there is no such n. The separator is a copy.
func (w *Writer) cut(next []byte) (int, []byte) {
	for n := w.data.Len(); n >= 1; n-- {
		after := next
		if n < w.data.Len() {
			after = w.data.Key(n)
		}
		sep := separator(w.data.Key(n-1), after)
		if w.noBlockGuard || len(sep) <= freeSeparator+(n-1)*w.data.PrefixLen(n) {
			return n, slices.Clone(sep)
		}
	}
	return 0, nil
}

// finishData writes the data block of the first n items that the writer
// fills, and adds its handle to the index with the separator sep.
func (w *Writer) finishData(n int, sep []byte) error {
	h, err := w.write(block.Seal(w.data.FinishFirst(n)))
	if err != nil {
		return err
	}
	return w.addHandle(0, sep, h)
}

// separator returns the separator of a data block whose largest key is last,
// when the next data block starts with the key next, which is after last:
// the shortest prefix of next that is after last and before next, or last
// when no prefix of next is. The prefix is the common prefix of last and
// next and one more byte of next. It is after last, because that byte is
// after the byte of last at its place, or last ends before it. It is before
// next, because it is shorter than next.
func separator(last, next []byte) []byte {
	n := 0
	for n < len(last) && n < len(next) && last[n] == next[n] {
		n++
	}
	if n+1 < len(next) {
		return next[:n+1]
	}
	return last
}

// addHandle adds the handle of a child with the separator sep to the index
// block of the level. Before that, it writes the block when the block holds
// two handles or more, the bytes of the block after the prefix that its
// separators share would be more than DataBlockSizeTarget with sep, and the
// block may end: its last separator, which its parent holds, has at most
// freeSeparator bytes more than the bytes that the shared prefix saves.
func (w *Writer) addHandle(level int, sep []byte, h block.Handle) error {
	if level == len(w.levels) {
		w.levels = append(w.levels, indexLevel{})
	}
	if l := &w.levels[level]; l.b.Len() >= 2 && int64(l.b.SizeAfterPrefixWith(sep)) > w.opts.Fixed.DataBlockSizeTarget &&
		(w.noIndexGuard || len(l.lastSep) <= freeSeparator+(l.b.Len()-1)*l.b.PrefixLen()) {
		if err := w.finishIndex(level); err != nil {
			return err
		}
	}
	l := &w.levels[level]
	if err := l.b.Add(sep, h); err != nil {
		return w.fail(err)
	}
	l.lastSep = append(l.lastSep[:0], sep...)
	return nil
}

// finishIndex writes the index block of the level, and adds its handle to
// the level above.
func (w *Writer) finishIndex(level int) error {
	l := &w.levels[level]
	h, err := w.write(block.Seal(l.b.Finish()))
	if err != nil {
		return err
	}
	sep := slices.Clone(l.lastSep)
	return w.addHandle(level+1, sep, h)
}

// Finish writes the rest of the file, syncs it, closes it, and returns what
// it wrote. The file must have an item. After Finish, the caller renames the
// file to the name in the Result.
func (w *Writer) Finish() (Result, error) {
	if w.err != nil {
		return Result{}, w.closeAfter(w.err)
	}
	if w.state != writerOpen {
		return Result{}, errFinished
	}
	if w.props.Items == 0 {
		return Result{}, w.closeAfter(w.fail(errors.New("a data file must have an item, and the writer got none")))
	}
	res, err := w.finish()
	if err != nil {
		return Result{}, w.closeAfter(err)
	}
	w.state = writerFinished
	if err := w.close(); err != nil {
		return Result{}, w.fail(err)
	}
	return res, nil
}

// closeAfter closes the file after the failure err, and returns err and the
// failure of the close, unless the close returned err again.
func (w *Writer) closeAfter(err error) error {
	if cerr := w.close(); cerr != nil && !errors.Is(err, cerr) {
		return errors.Join(err, cerr)
	}
	return err
}

func (w *Writer) finish() (Result, error) {
	if err := w.finishData(w.data.Len(), w.lastKey); err != nil {
		return Result{}, err
	}
	var t Tail
	for level := 0; ; level++ {
		l := &w.levels[level]
		if level == len(w.levels)-1 {
			h, err := w.write(block.Seal(l.b.Finish()))
			if err != nil {
				return Result{}, err
			}
			t.Root, t.Height = h, uint32(level+1)
			break
		}
		if l.b.Len() > 0 {
			if err := w.finishIndex(level); err != nil {
				return Result{}, err
			}
		}
	}
	if !w.opts.NoFilter {
		h, err := w.write(block.Seal(w.filter.build()))
		if err != nil {
			return Result{}, err
		}
		t.Filter, t.FilterMethod = h, FuseAndSuRF
	}
	w.props.Largest = slices.Clone(w.lastKey)
	w.props.Groups = w.sortedGroups()
	h, err := w.write(block.Seal(AppendProperties(nil, w.props)))
	if err != nil {
		return Result{}, err
	}
	t.Properties = h
	t.Extension = block.Handle{Offset: w.off}
	t.Version = w.opts.Version
	tail := AppendTail(nil, t)
	if err := w.writeBytes(tail); err != nil {
		return Result{}, err
	}
	if w.unsynced > 0 {
		if err := w.f.Sync(); err != nil {
			return Result{}, w.fail(err)
		}
	}
	return Result{
		Name:         base.NewFileName(base.DataFile, [sha256.Size]byte(w.sum.Sum(nil))),
		Size:         int64(w.off),
		TailChecksum: block.Checksum(tail),
		Properties:   w.props,
	}, nil
}

// sortedGroups returns the bytes of the large values of each group, in the
// order of the prefixes.
func (w *Writer) sortedGroups() []GroupBytes {
	if len(w.groups) == 0 {
		return nil
	}
	groups := make([]GroupBytes, 0, len(w.groups))
	for _, prefix := range slices.Sorted(maps.Keys(w.groups)) {
		groups = append(groups, GroupBytes{Prefix: []byte(prefix), Bytes: w.groups[prefix]})
	}
	return groups
}

// Abort closes the file without finishing it. The caller removes the file.
// Abort after Finish does nothing.
func (w *Writer) Abort() error {
	if w.state != writerOpen {
		return nil
	}
	w.state = writerAborted
	err := w.close()
	if err != nil && !errors.Is(w.err, err) {
		w.err = errors.Join(w.err, err)
	}
	return err
}

// close closes the file once.
func (w *Writer) close() error {
	if w.f == nil {
		return nil
	}
	err := w.f.Close()
	w.f = nil
	return err
}

// Size returns the bytes that the writer wrote, and the bytes of the data
// block that it fills. The caller compares it with DataFileSizeTarget to end
// a file.
func (w *Writer) Size() int64 {
	if w.data.Len() == 0 {
		return int64(w.off)
	}
	return int64(w.off) + int64(w.data.Size())
}
