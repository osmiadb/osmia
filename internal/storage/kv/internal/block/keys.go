package block

import (
	"bytes"
	"encoding/binary"
	"math"
)

// headSize is the size of the head of a suffix.
const headSize = 4

// keyColumn is the keys of a block: the shared prefix, the heads, the ends of
// the suffixes, and the suffixes. Each slice points into the body.
type keyColumn struct {
	n      int
	prefix []byte
	heads  []byte // n heads of headSize bytes
	ends   []byte // n ends of 4 bytes
	suffix []byte
}

// head returns the head of a suffix: its first headSize bytes, with 0 bytes
// after a suffix that is shorter.
func head(suffix []byte) [headSize]byte {
	var h [headSize]byte
	copy(h[:], suffix)
	return h
}

// suffixAt returns the suffix of the key i, clamped so appending cannot
// overwrite the next suffix.
func (c *keyColumn) suffixAt(i int) []byte {
	start := uint32(0)
	if i > 0 {
		start = binary.LittleEndian.Uint32(c.ends[4*(i-1):])
	}
	end := binary.LittleEndian.Uint32(c.ends[4*i:])
	return c.suffix[start:end:end]
}

// appendKey appends the key i to dst.
func (c *keyColumn) appendKey(dst []byte, i int) []byte {
	return append(append(dst, c.prefix...), c.suffixAt(i)...)
}

// search returns the first i whose key is not before key, or n when every
// key is before key.
func (c *keyColumn) search(key []byte) int {
	if !bytes.HasPrefix(key, c.prefix) {
		if bytes.Compare(key, c.prefix) < 0 {
			return 0
		}
		return c.n
	}
	rest := key[len(c.prefix):]
	h := head(rest)
	lo, hi := 0, c.n
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		cmp := bytes.Compare(c.heads[headSize*mid:headSize*mid+headSize], h[:])
		if cmp == 0 {
			cmp = bytes.Compare(c.suffixAt(mid), rest)
		}
		if cmp < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

// check checks the keys: the ends are in order and end at the end of the
// suffixes, each head is the head of its suffix, the keys are in order with
// no key twice, and the prefix is the longest prefix of the first key and
// the last key. what names the keys in the error.
func (c *keyColumn) check(what string) error {
	prev := uint32(0)
	for i := range c.n {
		end := binary.LittleEndian.Uint32(c.ends[4*i:])
		if end < prev || uint64(end) > uint64(len(c.suffix)) {
			return corrupted("the suffix of the %s %d ends at %d, which is not from %d to %d", what, i, end, prev, len(c.suffix))
		}
		prev = end
	}
	if int(prev) != len(c.suffix) {
		return corrupted("the suffixes of the %ss end at %d, but they have %d bytes", what, prev, len(c.suffix))
	}
	for i := range c.n {
		s := c.suffixAt(i)
		if h := head(s); !bytes.Equal(h[:], c.heads[headSize*i:headSize*i+headSize]) {
			return corrupted("the head of the %s %d is not the first bytes of its suffix", what, i)
		}
		if i > 0 && bytes.Compare(c.suffixAt(i-1), s) >= 0 {
			return corrupted("the %s %d is not after the %s before it", what, i, what)
		}
	}
	first, last := c.suffixAt(0), c.suffixAt(c.n-1)
	switch {
	case c.n == 1 && len(first) > 0:
		return corrupted("the only %s has a suffix of %d bytes after the prefix, but the prefix is the whole key", what, len(first))
	case c.n > 1 && len(first) > 0 && len(last) > 0 && first[0] == last[0]:
		return corrupted("the first and the last %s share a byte after the prefix, so the prefix is not the longest", what)
	}
	return nil
}

// reader reads the fixed-width parts of a body in order.
type reader struct {
	b   []byte
	off uint64
	err error
}

// u32 reads a number of 4 bytes.
func (r *reader) u32() uint32 {
	b := r.take(4)
	if b == nil {
		return 0
	}
	return binary.LittleEndian.Uint32(b)
}

// take returns the next n bytes, or nil after the end of the body.
func (r *reader) take(n uint64) []byte {
	if r.err != nil {
		return nil
	}
	if n > uint64(len(r.b))-r.off {
		r.err = corrupted("a block of %d bytes needs %d bytes at the offset %d", len(r.b), n, r.off)
		return nil
	}
	b := r.b[r.off : r.off+n : r.off+n]
	r.off += n
	return b
}

// commonPrefix returns the length of the longest prefix of a and b.
func commonPrefix(a, b []byte) int {
	n := min(len(a), len(b))
	for i := range n {
		if a[i] != b[i] {
			return i
		}
	}
	return n
}

// keyBuffer collects the keys of a block that a builder adds.
type keyBuffer struct {
	keys []byte   // the keys, one after another
	ends []uint32 // the end of each key in keys
}

func (k *keyBuffer) len() int { return len(k.ends) }

func (k *keyBuffer) at(i int) []byte {
	start := uint32(0)
	if i > 0 {
		start = k.ends[i-1]
	}
	end := k.ends[i]
	return k.keys[start:end:end]
}

// add adds key, which must be after the last key. It reports false when it
// is not, or when the keys would not fit in the block.
func (k *keyBuffer) add(key []byte) (ok bool, why string) {
	if n := k.len(); n > 0 && bytes.Compare(key, k.at(n-1)) <= 0 {
		return false, "is not after the key before it"
	}
	if uint64(len(k.keys))+uint64(len(key)) > math.MaxUint32 || k.len() >= math.MaxUint32 {
		return false, "does not fit in a block"
	}
	k.keys = append(k.keys, key...)
	k.ends = append(k.ends, uint32(len(k.keys)))
	return true, ""
}

// prefixLen returns the length of the shared prefix of the first n keys:
// the whole key when n is 1, and the longest prefix of the first key and the
// key n-1 when n is more. n must be from 1 to the number of the keys.
func (k *keyBuffer) prefixLen(n int) int {
	if n == 1 {
		return len(k.at(0))
	}
	return commonPrefix(k.at(0), k.at(n-1))
}

// first returns a view of the first n keys. It shares the bytes of k.
func (k *keyBuffer) first(n int) keyBuffer {
	if n == 0 {
		return keyBuffer{}
	}
	return keyBuffer{keys: k.keys[:k.ends[n-1]], ends: k.ends[:n]}
}

// drop removes the first n keys, and keeps the others in their order.
func (k *keyBuffer) drop(n int) {
	if n == 0 {
		return
	}
	cut := k.ends[n-1]
	k.keys = k.keys[:copy(k.keys, k.keys[cut:])]
	k.ends = k.ends[:copy(k.ends, k.ends[n:])]
	for i := range k.ends {
		k.ends[i] -= cut
	}
}

// encode returns the prefix, and appends to the three arrays the heads, the
// ends of the suffixes, and the suffixes.
func (k *keyBuffer) encode() (prefix, heads, ends, suffixes []byte) {
	n := k.len()
	switch n {
	case 0:
	case 1:
		prefix = k.at(0)
	default:
		first := k.at(0)
		prefix = first[:commonPrefix(first, k.at(n-1))]
	}
	for i := range n {
		s := k.at(i)[len(prefix):]
		h := head(s)
		heads = append(heads, h[:]...)
		suffixes = append(suffixes, s...)
		ends = binary.LittleEndian.AppendUint32(ends, uint32(len(suffixes)))
	}
	return prefix, heads, ends, suffixes
}

func (k *keyBuffer) reset() {
	k.keys = k.keys[:0]
	k.ends = k.ends[:0]
}
