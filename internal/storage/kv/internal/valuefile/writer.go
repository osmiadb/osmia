package valuefile

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash"
	"math"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/block"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/disk"
)

// The most ordinals in a value file, and the most bytes of all its keys. The
// table holds each number in 4 bytes. Tests make them smaller.
var (
	ordinalsMax uint64 = math.MaxUint32
	keyBytesMax uint64 = math.MaxUint32
)

// Options are the options of a new value file.
type Options struct {
	// ID is the ID of the value file.
	ID base.ValueFileID
	// Generation is the generation of the manifest of the step that writes
	// the file.
	Generation uint64
	// ChunkSize is the size of a chunk of a value: from 1 to 2^32-1.
	ChunkSize int64
	// SyncInterval is the number of bytes after which the Writer syncs the
	// file: 1 or more.
	SyncInterval int64
	// Group gives the group of a key.
	Group base.GroupFunc
}

// Result describes a value file that a Writer or Copy wrote.
type Result struct {
	// Name is the name of the file: the SHA-256 of all its bytes.
	Name base.FileName
	// Size is the size of the file, in bytes.
	Size int64
	// TailChecksum is the CRC32C of the tail. The manifest holds it, and Open
	// takes it.
	TailChecksum uint32
	// Values is the number of the present ordinals.
	Values int
	// ValueBytes is the sum of the sizes of the present values.
	ValueBytes uint64
	// MinKey and MaxKey are the smallest and the largest key of the present
	// values.
	MinKey, MaxKey []byte
}

// Writer writes a new value file, from its first ordinal to its tail.
type Writer struct {
	f        *disk.Writer
	props    properties
	group    base.GroupFunc
	prefix   []byte // the group of the first key; nil before it
	sync     int64
	unsynced int64
	sum      hash.Hash
	tb       tableBuilder
	res      Result
	closed   bool
}

// Create makes the file at path, which is a temporary name, and returns a
// Writer of a value file in it. The caller renames the file to the name that
// Finish returns.
func Create(d *disk.FS, path string, o Options) (*Writer, error) {
	if o.Group == nil {
		// Precondition: callers supply a non-nil Group function.
		panic("valuefile: Create with no group function")
	}
	return create(d, path, o)
}

func create(d *disk.FS, path string, o Options) (*Writer, error) {
	if o.ChunkSize < 1 || o.ChunkSize > math.MaxUint32 {
		return nil, fmt.Errorf("the chunk size of a value file is %d, want 1 to %d", o.ChunkSize, uint32(math.MaxUint32))
	}
	if o.SyncInterval < 1 {
		return nil, fmt.Errorf("the sync interval of a value file is %d, want 1 or more", o.SyncInterval)
	}
	f, err := d.Create(path)
	if err != nil {
		return nil, err
	}
	return &Writer{
		f:     f,
		props: properties{id: o.ID, generation: o.Generation, chunkSize: uint32(o.ChunkSize)},
		group: o.Group,
		sync:  o.SyncInterval,
		sum:   sha256.New(),
	}, nil
}

// Add adds value, the value of the item with key, at the next ordinal, and
// returns the reference to it. It refuses a key of another group than the
// first key, and leaves the file as it was.
func (w *Writer) Add(key, value []byte) (base.ValueRef, error) {
	if w.closed {
		return base.ValueRef{}, errors.New("add a value to a value file that is closed")
	}
	g := w.group(key)
	if g < 0 || g > len(key) {
		return base.ValueRef{}, fmt.Errorf("the group function gives the length %d for a key of %d bytes", g, len(key))
	}
	if w.prefix == nil {
		w.prefix = append(make([]byte, 0, g), key[:g]...)
	} else if !bytes.Equal(key[:g], w.prefix) {
		return base.ValueRef{}, fmt.Errorf("a key with a group of %d bytes is not in the group of %d bytes of the value file %d", g, len(w.prefix), w.props.id)
	}
	if err := w.checkRoom(len(key)); err != nil {
		return base.ValueRef{}, err
	}
	c := uint64(w.props.chunkSize)
	size := uint64(len(value))
	sums := make([]byte, 0, 4*chunkCount(size, w.props.chunkSize))
	for at := uint64(0); at < size; at += c {
		sums = le.AppendUint32(sums, block.Checksum(value[at:min(at+c, size)]))
	}
	return w.addRecord(key, size, block.Checksum(sums), func() error {
		if err := w.write(sums); err != nil {
			return err
		}
		return w.write(value)
	})
}

// Size returns the number of the bytes that the Writer wrote: the records of
// the values so far.
func (w *Writer) Size() int64 { return w.f.Size() }

// checkRoom returns an error when the table has no room for one more ordinal
// with a key of keyLen bytes.
func (w *Writer) checkRoom(keyLen int) error {
	if uint64(w.tb.len()) >= ordinalsMax {
		return fmt.Errorf("the value file %d has %d ordinals, the most that it can hold", w.props.id, w.tb.len())
	}
	if uint64(len(w.tb.keys))+uint64(keyLen) > keyBytesMax {
		return fmt.Errorf("the keys of the value file %d would have %d bytes, more than the most of %d", w.props.id, uint64(len(w.tb.keys))+uint64(keyLen), keyBytesMax)
	}
	return nil
}

// addRecord writes the record of a value of size bytes with the checksum,
// with writeRecord, and adds its ordinal to the table.
func (w *Writer) addRecord(key []byte, size uint64, checksum uint32, writeRecord func() error) (base.ValueRef, error) {
	offset := uint64(w.f.Size())
	if err := writeRecord(); err != nil {
		return base.ValueRef{}, err
	}
	ordinal := uint32(w.tb.len())
	w.tb.addPresent(offset, size, checksum, key)
	if w.res.Values == 0 || bytes.Compare(key, w.res.MinKey) < 0 {
		w.res.MinKey = append(w.res.MinKey[:0], key...)
	}
	if w.res.Values == 0 || bytes.Compare(key, w.res.MaxKey) > 0 {
		w.res.MaxKey = append(w.res.MaxKey[:0], key...)
	}
	w.res.Values++
	w.res.ValueBytes += size
	return base.ValueRef{File: w.props.id, Ordinal: ordinal, Size: size, Checksum: checksum}, nil
}

// write writes p to the file, adds it to the SHA-256, and syncs the file
// after each SyncInterval bytes.
func (w *Writer) write(p []byte) error {
	for len(p) > 0 {
		n := min(int64(len(p)), w.sync-w.unsynced)
		if err := w.f.Write(p[:n]); err != nil {
			return err
		}
		w.sum.Write(p[:n])
		p = p[n:]
		w.unsynced += n
		if w.unsynced == w.sync {
			if err := w.f.Sync(); err != nil {
				return err
			}
			w.unsynced = 0
		}
	}
	return nil
}

// Finish writes the table, the properties, and the tail, syncs and closes
// the file, and returns the result. A value file holds at least one value.
// The Writer is closed after Finish, also when Finish fails.
func (w *Writer) Finish() (Result, error) {
	if w.closed {
		return Result{}, errors.New("finish a value file that is closed")
	}
	if w.res.Values == 0 {
		return Result{}, errors.Join(fmt.Errorf("the value file %d has no value", w.props.id), w.Abort())
	}
	res, err := w.finish()
	if cerr := w.Abort(); err == nil {
		err = cerr
	}
	if err != nil {
		return Result{}, err
	}
	return res, nil
}

func (w *Writer) finish() (Result, error) {
	tbl := w.tb.append(nil)
	props := w.props.append(nil)
	t := tail{
		tableOffset:   uint64(w.f.Size()),
		tableSize:     uint64(len(tbl)),
		tableChecksum: block.Checksum(tbl),
		propsOffset:   uint64(w.f.Size()) + uint64(len(tbl)),
		propsSize:     uint32(len(props)),
		propsChecksum: block.Checksum(props),
		version:       FormatVersion,
	}
	tl := t.append(nil)
	for _, p := range [][]byte{tbl, props, tl} {
		if err := w.write(p); err != nil {
			return Result{}, err
		}
	}
	if w.unsynced > 0 {
		if err := w.f.Sync(); err != nil {
			return Result{}, err
		}
	}
	res := w.res
	res.Name = base.NewFileName(base.ValueFile, [sha256.Size]byte(w.sum.Sum(nil)))
	res.Size = w.f.Size()
	res.TailChecksum = block.Checksum(tl)
	return res, nil
}

// Abort closes the file, unless it is closed, and leaves it as it is. The
// caller removes it. Abort after Finish does nothing.
func (w *Writer) Abort() error {
	if w.closed {
		return nil
	}
	w.closed = true
	return w.f.Close()
}
