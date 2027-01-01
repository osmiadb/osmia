package datafile

import (
	"bytes"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/block"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/cache"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/disk"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// File is the open file that a Reader reads. *disk.Reader is a File. A
// failed ReadAt breaks the disk.FS of the Reader, and returns an error with
// the mark of corrupted data.
type File interface {
	// ReadAt reads len(p) bytes from the offset off. Fewer bytes is a
	// failure.
	ReadAt(p []byte, off int64) error
	// Size returns the size of the file.
	Size() int64
}

var _ File = (*disk.Reader)(nil)

// Reader reads a data file. Its methods are safe for concurrent use when the
// ReadAt of its File is.
type Reader struct {
	d      *disk.FS
	f      File
	store  uint32
	name   base.FileName
	blocks *cache.Cache

	tail   Tail
	root   block.Index
	filter *filter
	props  Properties
}

// Open reads the tail, the root, the filter, and the properties of the data
// file f, whose store id is store and whose name is name. tailChecksum is the
// checksum of the tail that the manifest holds. blocks is the cache of the
// blocks below the root: a cache.Cache with the budget 0 keeps no block. A
// failure breaks d, and Open returns the first error of d.
func Open(d *disk.FS, f File, store uint32, name base.FileName, tailChecksum uint32, blocks *cache.Cache) (*Reader, error) {
	r := &Reader{d: d, f: f, store: store, name: name, blocks: blocks}
	if err := r.open(tailChecksum); err != nil {
		return nil, d.Fail(fmt.Errorf("open the data file %s: %w", name, err))
	}
	return r, nil
}

func (r *Reader) open(tailChecksum uint32) error {
	size := r.f.Size()
	if size < TailSize {
		return corrupted("the file has %d bytes, fewer than the %d bytes of a tail", size, TailSize)
	}
	tail := make([]byte, TailSize)
	if err := r.f.ReadAt(tail, size-TailSize); err != nil {
		return err
	}
	if err := block.Verify(tail, tailChecksum, "tail"); err != nil {
		return err
	}
	t, err := DecodeTail(tail)
	if err != nil {
		return err
	}
	if err := follows("extension of the tail", t.Extension, uint64(size-TailSize)); err != nil {
		return err
	}
	r.tail = t
	body, err := r.readPart(t.Root)
	if err != nil {
		return fmt.Errorf("the root index block: %w", err)
	}
	if r.root, err = block.DecodeIndex(body); err != nil {
		return fmt.Errorf("the root index block: %w", err)
	}
	if t.FilterMethod == FuseAndSuRF {
		body, err := r.readPart(t.Filter)
		if err != nil {
			return fmt.Errorf("the filter: %w", err)
		}
		f, err := decodeFilter(body)
		if err != nil {
			return err
		}
		r.filter = &f
	}
	body, err = r.readPart(t.Properties)
	if err != nil {
		return fmt.Errorf("the properties: %w", err)
	}
	if r.props, err = DecodeProperties(body, t.Version); err != nil {
		return err
	}
	last := r.root.AppendSeparator(nil, r.root.Len()-1)
	if !bytes.Equal(last, r.props.Largest) {
		return corrupted("the last separator of the root index block is not the largest key of the properties")
	}
	return nil
}

// readPart reads a part that Open keeps: the root, the filter, or the
// properties. It does not go through the cache.
func (r *Reader) readPart(h block.Handle) ([]byte, error) {
	phys := make([]byte, h.Size)
	if err := r.f.ReadAt(phys, int64(h.Offset)); err != nil {
		return nil, err
	}
	return block.Unseal(phys, h.Checksum)
}

// The kinds of the blocks in the cache.
const (
	kindIndex uint8 = iota + 1
	kindData
)

// BlockCache chooses how a Reader reads blocks below the root.
// It is a sealed set of FillCache, PeekCache, MeteredPeekCache, and
// LocalCache.
//
//sumtype:decl
type BlockCache interface {
	blockCache()
}

// FillCache reads through the Reader's shared block cache and inserts misses.
type FillCache struct{}

func (FillCache) blockCache() {}

// PeekCache takes hits from the Reader's shared block cache without inserting
// misses.
type PeekCache struct{}

func (PeekCache) blockCache() {}

// ReadMeter counts the bytes of the blocks that the reads through a
// MeteredPeekCache read from the files. It is for one goroutine.
type ReadMeter struct{ bytes uint64 }

// Bytes returns the bytes that the meter counted.
func (m *ReadMeter) Bytes() uint64 { return m.bytes }

// MeteredPeekCache reads as PeekCache does, and adds to Meter, which must not
// be nil, the bytes of each block that it reads from the file. A block that
// the shared cache holds adds nothing.
type MeteredPeekCache struct {
	Meter *ReadMeter
}

func (MeteredPeekCache) blockCache() {}

// LocalCache reads through Cache instead of the Reader's shared block cache.
type LocalCache struct {
	Cache *cache.Cache
}

func (LocalCache) blockCache() {}

// readIndex returns the index block at h, which must end at bound or before,
// using the cache chosen by src. The returned index views immutable bytes that
// may be evicted from the cache while still read.
func (r *Reader) readIndex(h block.Handle, bound uint64, src BlockCache) (block.Index, error) {
	blk, err := r.read(h, bound, kindIndex, src, func(body []byte) error {
		_, err := block.DecodeIndex(body)
		return err
	})
	if err != nil {
		return block.Index{}, err
	}
	return block.ViewIndex(blk), nil
}

// readData returns the data block at h, which must end at bound or before,
// using the cache chosen by src. The returned data block views immutable bytes
// that may be evicted from the cache while still read.
func (r *Reader) readData(h block.Handle, bound uint64, src BlockCache) (block.Data, error) {
	blk, err := r.read(h, bound, kindData, src, func(body []byte) error {
		_, err := block.DecodeData(body)
		return err
	})
	if err != nil {
		return block.Data{}, err
	}
	return block.ViewData(blk), nil
}

// read returns the immutable body of the block at h, which must end at bound
// or before, from the cache chosen by src. On a miss, it reads the block into
// a new slice, checks it against its checksum and with check, and the cache
// owns the slice after that. The cache keeps the block under the kind, so a
// hit returns only a body that check accepted.
func (r *Reader) read(h block.Handle, bound uint64, kind uint8, src BlockCache, check func([]byte) error) ([]byte, error) {
	if e, ok := end(h); !ok || e > bound {
		return nil, corrupted("a block of %d bytes at the offset %d does not end before its parent at %d", h.Size, h.Offset, bound)
	}
	var get func(cache.Key, func() ([]byte, error)) ([]byte, error)
	switch src := src.(type) {
	case FillCache:
		get = r.blocks.Get
	case PeekCache:
		get = r.blocks.Peek
	case MeteredPeekCache:
		if src.Meter == nil {
			panic("datafile: MeteredPeekCache has nil Meter")
		}
		get = func(k cache.Key, load func() ([]byte, error)) ([]byte, error) {
			return r.blocks.Peek(k, func() ([]byte, error) {
				src.Meter.bytes += uint64(h.Size)
				return load()
			})
		}
	case LocalCache:
		if src.Cache == nil {
			panic("datafile: LocalCache has nil Cache")
		}
		get = src.Cache.Get
	default:
		panic(fmt.Sprintf("datafile: invalid BlockCache %T", src))
	}
	// end checked that the block ends in the file, whose size is an int64.
	return get(cache.Key{Store: r.store, File: r.name, Offset: int64(h.Offset), Kind: kind}, func() ([]byte, error) {
		phys := make([]byte, h.Size)
		if err := r.f.ReadAt(phys, int64(h.Offset)); err != nil {
			return nil, err
		}
		var body []byte
		if testport.Defect(defectSkipChecksums) && len(phys) > 0 {
			body = phys[1:]
		} else {
			var err error
			if body, err = block.Unseal(phys, h.Checksum); err != nil {
				return nil, err
			}
		}
		if err := check(body); err != nil {
			return nil, err
		}
		return body, nil
	})
}

// defectSkipChecksums is the defect switch of the test-only build that makes
// a read of a block below the root take the block with no check of its
// checksum (SE-6).
const defectSkipChecksums = "read_skips_checksums"

// Name returns the name of the file.
func (r *Reader) Name() base.FileName { return r.name }

// Properties returns the properties of the file. The caller must not change
// the slices in them.
func (r *Reader) Properties() Properties { return r.props }

// HasFilter reports whether the file has a filter.
func (r *Reader) HasFilter() bool { return r.filter != nil }

// MemoryBytes returns the bytes of the root index block and filter slices
// retained in memory by r.
func (r *Reader) MemoryBytes() int64 {
	if r == nil {
		return 0
	}
	n := r.root.ByteSize()
	if r.filter != nil {
		n += r.filter.byteSize()
	}
	return n
}

// MayOverlap reports whether the file may hold a key in rng. When it returns
// false, the file holds no key in rng. It checks the file's key bounds first,
// then queries SuRF when the file has a filter and rng has at least one bound.
func (r *Reader) MayOverlap(rng base.Range) bool {
	if rng.IsEmpty() {
		return false
	}
	if bytes.Compare(r.props.Largest, rng.Lower) < 0 || !rng.Upper.After(r.props.Smallest) {
		return false
	}
	if r.filter == nil {
		return true
	}
	if len(rng.Lower) == 0 && rng.Upper.IsNone() {
		return true
	}
	return r.filter.mayOverlap(rng)
}

// Get returns the item whose key is key. ok is false when the file has no
// such item. It asks the filter first, and reads no block when the filter
// says that the file does not have the key. The item has slices of its own.
// A failure breaks the disk.FS of the Reader, and Get returns the first error
// of the disk.FS.
func (r *Reader) Get(key []byte) (item base.Item, ok bool, err error) {
	return r.get(key, FillCache{})
}

// GetWith returns the item whose key is key, reading blocks through src.
func (r *Reader) GetWith(key []byte, src BlockCache) (item base.Item, ok bool, err error) {
	return r.get(key, src)
}

func (r *Reader) get(key []byte, src BlockCache) (item base.Item, ok bool, err error) {
	if bytes.Compare(key, r.props.Smallest) < 0 || bytes.Compare(key, r.props.Largest) > 0 {
		return base.Item{}, false, nil
	}
	if r.filter != nil && !r.filter.mayContain(key) {
		return base.Item{}, false, nil
	}
	it := r.iter(base.Range{Lower: key, Upper: base.UpperAt(base.KeyAfter(key))}, src)
	if !it.SeekGE(key) {
		return base.Item{}, false, it.Close()
	}
	item = it.Item()
	item.Key = slices.Clone(item.Key)
	item.Value = slices.Clone(item.Value)
	return item, true, it.Close()
}
