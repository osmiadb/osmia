package block

import (
	"encoding/binary"
	"fmt"
	"math"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
)

// dataHeaderSize is the size of the fixed part of the header of a data block.
const dataHeaderSize = 20

// The sizes of the parts of a block that do not depend on its keys and its
// values.
const (
	// DataFixedSize is the size of a physical data block with no item: the
	// compression method and the header.
	DataFixedSize = 1 + dataHeaderSize
	// ItemFieldsSize is the size of the fixed-width fields of one item of a
	// data block: its kind, the head of its suffix, the end of its suffix,
	// and the end of its value.
	ItemFieldsSize = 1 + headSize + 4 + 4
	// IndexFixedSize is the size of a physical index block with no handle:
	// the compression method and the header.
	IndexFixedSize = 1 + indexHeaderSize
	// HandleFieldsSize is the size of the fixed-width fields of one handle
	// of an index block: the head of its suffix, the end of its suffix, and
	// the offset, the size, and the checksum of the child.
	HandleFieldsSize = headSize + 4 + 8 + 4 + 4
)

// Data is a decoded data block. It points into the body that DecodeData
// read.
type Data struct {
	keys      keyColumn
	kinds     []byte
	valueEnds []byte
	values    []byte
	ext       []byte
}

// DecodeData decodes the body of a data block, and checks every byte of it.
func DecodeData(body []byte) (Data, error) {
	d, err := layoutData(body)
	if err != nil {
		return Data{}, err
	}
	n := d.keys.n
	if err := d.keys.check("key"); err != nil {
		return Data{}, err
	}
	prev := uint32(0)
	for i := range n {
		end := binary.LittleEndian.Uint32(d.valueEnds[4*i:])
		if end < prev || uint64(end) > uint64(len(d.values)) {
			return Data{}, corrupted("the value of the item %d ends at %d, which is not from %d to %d", i, end, prev, len(d.values))
		}
		size := end - prev
		prev = end
		switch k := base.Kind(d.kinds[i]); k {
		case base.KindValue:
		case base.KindDelete:
			if size != 0 {
				return Data{}, corrupted("the delete mark %d has a value of %d bytes", i, size)
			}
		case base.KindValueRef:
			if size != base.ValueRefSize {
				return Data{}, corrupted("the value reference %d has %d bytes, want %d", i, size, base.ValueRefSize)
			}
		default:
			return Data{}, corrupted("the item %d has the kind %d, which is not a kind", i, uint8(k))
		}
	}
	if int(prev) != len(d.values) {
		return Data{}, corrupted("the values of the items end at %d, but they have %d bytes", prev, len(d.values))
	}
	return d, nil
}

// ViewData returns the data block of a body that DecodeData accepted. It
// reads only the header, and checks nothing else, so its time does not grow
// with the block. It panics on a body whose parts do not fit; other bytes
// that DecodeData did not accept give a Data whose methods may panic.
func ViewData(body []byte) Data {
	d, err := layoutData(body)
	if err != nil {
		// Precondition: callers validate body with DecodeData first.
		panic(fmt.Sprintf("block: ViewData of a body that DecodeData does not accept: %v", err))
	}
	return d
}

// layoutData reads the header of the body of a data block, and cuts the body
// into its parts. It checks that the parts fill the body.
func layoutData(body []byte) (Data, error) {
	r := reader{b: body}
	n, p, s, v, e := r.u32(), r.u32(), r.u32(), r.u32(), r.u32()
	if r.err != nil {
		return Data{}, fmt.Errorf("the header of a data block: %w", r.err)
	}
	if n == 0 {
		return Data{}, corrupted("a data block has no item")
	}
	d := Data{ext: r.take(uint64(e))}
	d.keys.n = int(n)
	d.keys.prefix = r.take(uint64(p))
	d.kinds = r.take(uint64(n))
	d.keys.heads = r.take(headSize * uint64(n))
	d.keys.ends = r.take(4 * uint64(n))
	d.valueEnds = r.take(4 * uint64(n))
	d.keys.suffix = r.take(uint64(s))
	d.values = r.take(uint64(v))
	if r.err != nil {
		return Data{}, fmt.Errorf("a data block of %d items: %w", n, r.err)
	}
	if r.off != uint64(len(body)) {
		return Data{}, corrupted("a data block of %d items has %d bytes, and its parts end at %d", n, len(body), r.off)
	}
	return d, nil
}

// Len returns the number of items.
func (d *Data) Len() int { return d.keys.n }

// AppendKey appends the key of the item i to dst.
func (d *Data) AppendKey(dst []byte, i int) []byte { return d.keys.appendKey(dst, i) }

// Kind returns the kind of the item i.
func (d *Data) Kind(i int) base.Kind { return base.Kind(d.kinds[i]) }

// value returns the bytes of the value of the item i. Their capacity is
// their length, so an append to them does not write over the next value.
func (d *Data) value(i int) []byte {
	start := uint32(0)
	if i > 0 {
		start = binary.LittleEndian.Uint32(d.valueEnds[4*(i-1):])
	}
	end := binary.LittleEndian.Uint32(d.valueEnds[4*i:])
	return d.values[start:end:end]
}

// Item returns the item i. Its key is appended to buf, and its value points
// into the block.
func (d *Data) Item(buf []byte, i int) base.Item {
	it := base.Item{Key: d.AppendKey(buf, i), Kind: d.Kind(i)}
	switch it.Kind {
	case base.KindValue:
		it.Value = d.value(i)
	case base.KindValueRef:
		// DecodeData checked the size of the reference, so it decodes.
		it.Ref, _ = base.DecodeValueRef(d.value(i))
	case base.KindDelete:
	}
	return it
}

// Search returns the first i whose key is not before key, or Len when every
// key is before key.
func (d *Data) Search(key []byte) int { return d.keys.search(key) }

// Iter returns an iterator over the items of the block.
func (d *Data) Iter() *DataIter { return &DataIter{d: d, i: -1} }

// DataIter is a base.Iterator over the items of a data block.
type DataIter struct {
	d   *Data
	i   int
	buf []byte
}

var _ base.Iterator = (*DataIter)(nil)

func (it *DataIter) First() bool { return it.at(0) }

func (it *DataIter) Last() bool { return it.at(it.d.Len() - 1) }

func (it *DataIter) SeekGE(key []byte) bool { return it.at(it.d.Search(key)) }

func (it *DataIter) SeekLT(key []byte) bool { return it.at(it.d.Search(key) - 1) }

func (it *DataIter) Next() bool {
	if it.i < 0 || it.i >= it.d.Len() {
		return false
	}
	return it.at(it.i + 1)
}

func (it *DataIter) Prev() bool {
	if it.i < 0 || it.i >= it.d.Len() {
		return false
	}
	return it.at(it.i - 1)
}

func (it *DataIter) at(i int) bool {
	if i < 0 {
		it.i = -1
		return false
	}
	if i >= it.d.Len() {
		it.i = it.d.Len()
		return false
	}
	it.i = i
	return true
}

func (it *DataIter) Item() base.Item {
	item := it.d.Item(it.buf[:0], it.i)
	it.buf = item.Key
	return item
}

func (it *DataIter) Err() error { return nil }

func (it *DataIter) Close() error { return nil }

// DataBuilder builds a data block from items in the order of their keys.
// The zero DataBuilder is empty.
type DataBuilder struct {
	keys      keyBuffer
	kinds     []byte
	values    []byte
	valueEnds []uint32
}

// Add adds an item. Its key must be after the key of the item before it. Add
// copies the key and the value. It fails, and adds nothing, when the item
// cannot follow the items before it.
func (b *DataBuilder) Add(it base.Item) error {
	size := uint64(0)
	switch it.Kind {
	case base.KindValue:
		size = uint64(len(it.Value))
	case base.KindValueRef:
		size = base.ValueRefSize
	case base.KindDelete:
	default:
		return fmt.Errorf("the item %d of a data block has the kind %d, which is not a kind", b.Len(), uint8(it.Kind))
	}
	if uint64(len(b.values))+size > math.MaxUint32 {
		return fmt.Errorf("the value of %d bytes of the item %d does not fit in a data block with %d bytes of values", size, b.Len(), len(b.values))
	}
	if ok, why := b.keys.add(it.Key); !ok {
		return fmt.Errorf("the key of the item %d of a data block %s", b.Len(), why)
	}
	b.kinds = append(b.kinds, byte(it.Kind))
	switch it.Kind {
	case base.KindValue:
		b.values = append(b.values, it.Value...)
	case base.KindValueRef:
		b.values = base.AppendValueRef(b.values, it.Ref)
	case base.KindDelete:
	}
	b.valueEnds = append(b.valueEnds, uint32(len(b.values)))
	return nil
}

// Len returns the number of items that the builder holds.
func (b *DataBuilder) Len() int { return b.keys.len() }

// Size returns the size of the physical block of the items that the builder
// holds, or more: it counts the keys with no shared prefix.
func (b *DataBuilder) Size() int {
	return 1 + dataHeaderSize + (1+headSize+8)*b.Len() + len(b.keys.keys) + len(b.values)
}

// Key returns the key of the item i. It points into the builder, and stays
// valid until the next change of the builder.
func (b *DataBuilder) Key(i int) []byte { return b.keys.at(i) }

// PrefixLen returns the length of the prefix that the first n items share,
// which a data block of these items holds once: the whole key when n is 1,
// and the longest prefix of the key 0 and the key n-1 when n is more. n must
// be from 1 to Len.
func (b *DataBuilder) PrefixLen(n int) int { return b.keys.prefixLen(n) }

// Finish returns the body of the data block, and empties the builder. The
// builder must hold an item.
func (b *DataBuilder) Finish() []byte { return b.FinishFirst(b.Len()) }

// FinishFirst returns the body of the data block of the first n items, and
// keeps the other items in the builder, in their order. n must be from 1 to
// Len.
func (b *DataBuilder) FinishFirst(n int) []byte {
	if n < 1 || n > b.Len() {
		// Precondition: callers pass n in [1, b.Len()].
		panic(fmt.Sprintf("block: FinishFirst of %d items of a data block of %d items", n, b.Len()))
	}
	keys := b.keys.first(n)
	body := appendData(nil, nil, &keys, b.kinds[:n], b.valueEnds[:n], b.values[:b.valueEnds[n-1]])
	cut := b.valueEnds[n-1]
	b.keys.drop(n)
	b.kinds = b.kinds[:copy(b.kinds, b.kinds[n:])]
	b.values = b.values[:copy(b.values, b.values[cut:])]
	b.valueEnds = b.valueEnds[:copy(b.valueEnds, b.valueEnds[n:])]
	for i := range b.valueEnds {
		b.valueEnds[i] -= cut
	}
	return body
}

// appendData appends the body of a data block to dst, with the extension
// ext.
func appendData(dst, ext []byte, keys *keyBuffer, kinds []byte, valueEnds []uint32, values []byte) []byte {
	prefix, heads, ends, suffixes := keys.encode()
	le := binary.LittleEndian
	dst = le.AppendUint32(dst, uint32(len(kinds)))
	dst = le.AppendUint32(dst, uint32(len(prefix)))
	dst = le.AppendUint32(dst, uint32(len(suffixes)))
	dst = le.AppendUint32(dst, uint32(len(values)))
	dst = le.AppendUint32(dst, uint32(len(ext)))
	dst = append(dst, ext...)
	dst = append(dst, prefix...)
	dst = append(dst, kinds...)
	dst = append(dst, heads...)
	dst = append(dst, ends...)
	for _, e := range valueEnds {
		dst = le.AppendUint32(dst, e)
	}
	dst = append(dst, suffixes...)
	return append(dst, values...)
}
