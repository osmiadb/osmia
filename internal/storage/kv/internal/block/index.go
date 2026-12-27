package block

import (
	"encoding/binary"
	"fmt"
)

// indexHeaderSize is the size of the fixed part of the header of an index
// block.
const indexHeaderSize = 16

// Handle is the place of a child block in a data file.
type Handle struct {
	// Offset is the position of the physical block in the file.
	Offset uint64
	// Size is the size of the physical block.
	Size uint32
	// Checksum is the checksum of the physical block.
	Checksum uint32
}

// Index is a decoded index block. It points into the body that DecodeIndex
// read.
type Index struct {
	keys      keyColumn
	offsets   []byte
	sizes     []byte
	checksums []byte
	ext       []byte
}

// DecodeIndex decodes the body of an index block, and checks every byte of
// it.
func DecodeIndex(body []byte) (Index, error) {
	x, err := layoutIndex(body)
	if err != nil {
		return Index{}, err
	}
	if err := x.keys.check("separator"); err != nil {
		return Index{}, err
	}
	return x, nil
}

// ViewIndex returns the index block of a body that DecodeIndex accepted. It
// reads only the header, and checks nothing else, so its time does not grow
// with the block. It panics on a body whose parts do not fit; other bytes
// that DecodeIndex did not accept give an Index whose methods may panic.
func ViewIndex(body []byte) Index {
	x, err := layoutIndex(body)
	if err != nil {
		// Precondition: callers validate body with DecodeIndex first.
		panic(fmt.Sprintf("block: ViewIndex of a body that DecodeIndex does not accept: %v", err))
	}
	return x
}

// layoutIndex reads the header of the body of an index block, and cuts the
// body into its parts. It checks that the parts fill the body.
func layoutIndex(body []byte) (Index, error) {
	r := reader{b: body}
	n, p, s, e := r.u32(), r.u32(), r.u32(), r.u32()
	if r.err != nil {
		return Index{}, fmt.Errorf("the header of an index block: %w", r.err)
	}
	if n == 0 {
		return Index{}, corrupted("an index block has no handle")
	}
	x := Index{ext: r.take(uint64(e))}
	x.keys.n = int(n)
	x.keys.prefix = r.take(uint64(p))
	x.keys.heads = r.take(headSize * uint64(n))
	x.keys.ends = r.take(4 * uint64(n))
	x.offsets = r.take(8 * uint64(n))
	x.sizes = r.take(4 * uint64(n))
	x.checksums = r.take(4 * uint64(n))
	x.keys.suffix = r.take(uint64(s))
	if r.err != nil {
		return Index{}, fmt.Errorf("an index block of %d handles: %w", n, r.err)
	}
	if r.off != uint64(len(body)) {
		return Index{}, corrupted("an index block of %d handles has %d bytes, and its parts end at %d", n, len(body), r.off)
	}
	return x, nil
}

// Len returns the number of handles.
func (x *Index) Len() int { return x.keys.n }

// ByteSize returns the sum of the slice lengths retained by x.
func (x *Index) ByteSize() int64 {
	return int64(len(x.keys.prefix) + len(x.keys.heads) + len(x.keys.ends) + len(x.keys.suffix) +
		len(x.offsets) + len(x.sizes) + len(x.checksums) + len(x.ext))
}

// AppendSeparator appends the separator of the child i to dst.
func (x *Index) AppendSeparator(dst []byte, i int) []byte { return x.keys.appendKey(dst, i) }

// Handle returns the handle of the child i.
func (x *Index) Handle(i int) Handle {
	return Handle{
		Offset:   binary.LittleEndian.Uint64(x.offsets[8*i:]),
		Size:     binary.LittleEndian.Uint32(x.sizes[4*i:]),
		Checksum: binary.LittleEndian.Uint32(x.checksums[4*i:]),
	}
}

// Search returns the first child whose separator is not before key: the
// only child that can hold key. It returns Len when every separator is
// before key.
func (x *Index) Search(key []byte) int { return x.keys.search(key) }

// IndexBuilder builds an index block from handles in the order of their
// separators. The zero IndexBuilder is empty.
type IndexBuilder struct {
	keys    keyBuffer
	handles []Handle
}

// Add adds the handle of a child with its separator, a key that is not
// before any key of the child. The separator must be after the separator
// before it. Add copies the
// separator. It fails, and adds nothing, when the separator is not after the
// one before it.
func (b *IndexBuilder) Add(separator []byte, h Handle) error {
	if ok, why := b.keys.add(separator); !ok {
		return fmt.Errorf("the separator %d of an index block %s", b.Len(), why)
	}
	b.handles = append(b.handles, h)
	return nil
}

// Len returns the number of handles that the builder holds.
func (b *IndexBuilder) Len() int { return len(b.handles) }

// Size returns the size of the physical block of the handles that the
// builder holds, or more: it counts the separators with no shared prefix.
func (b *IndexBuilder) Size() int {
	return 1 + indexHeaderSize + (headSize+20)*b.Len() + len(b.keys.keys)
}

// PrefixLen returns the length of the prefix that the separators of the
// builder share, which an index block of them holds once: the whole
// separator when there is one, and the longest prefix of the first and the
// last separator when there are more. The builder must hold a handle.
func (b *IndexBuilder) PrefixLen() int { return b.keys.prefixLen(b.Len()) }

// SizeAfterPrefixWith returns the size of the physical block of the handles
// that the builder holds and one more handle with the separator sep, without
// the prefix that the separators share, which the block holds once. The
// builder must hold a handle, and sep must be after its last separator.
func (b *IndexBuilder) SizeAfterPrefixWith(sep []byte) int {
	n := b.Len() + 1
	p := commonPrefix(b.keys.at(0), sep)
	return 1 + indexHeaderSize + (headSize+20)*n + len(b.keys.keys) + len(sep) - n*p
}

// Finish returns the body of the index block, and empties the builder. The
// builder must hold a handle.
func (b *IndexBuilder) Finish() []byte {
	if b.Len() == 0 {
		// Precondition: callers add at least one handle before calling Finish.
		panic("block: Finish of an index block with no handle")
	}
	body := appendIndex(nil, nil, &b.keys, b.handles)
	b.keys.reset()
	b.handles = b.handles[:0]
	return body
}

// appendIndex appends the body of an index block to dst, with the extension
// ext.
func appendIndex(dst, ext []byte, keys *keyBuffer, handles []Handle) []byte {
	prefix, heads, ends, suffixes := keys.encode()
	le := binary.LittleEndian
	dst = le.AppendUint32(dst, uint32(len(handles)))
	dst = le.AppendUint32(dst, uint32(len(prefix)))
	dst = le.AppendUint32(dst, uint32(len(suffixes)))
	dst = le.AppendUint32(dst, uint32(len(ext)))
	dst = append(dst, ext...)
	dst = append(dst, prefix...)
	dst = append(dst, heads...)
	dst = append(dst, ends...)
	for _, h := range handles {
		dst = le.AppendUint64(dst, h.Offset)
	}
	for _, h := range handles {
		dst = le.AppendUint32(dst, h.Size)
	}
	for _, h := range handles {
		dst = le.AppendUint32(dst, h.Checksum)
	}
	return append(dst, suffixes...)
}
