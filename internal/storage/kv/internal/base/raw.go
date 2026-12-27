package base

// MaxKeySize is the size of the largest key that the Table / State layer
// writes: the 4,096-byte user key limit plus a 4-byte column ID for a row_cell
// key. The bound of the bytes that a step writes counts this size for the
// keys that a new file holds once more: the smallest and the largest key in
// the properties of a data file, and the largest key at each level of its
// index. The storage engine refuses a write of a longer key.
const MaxKeySize = (4 << 10) + 4

// chunkChecksumSize is the size of the checksum of one chunk of a value in a
// value file.
const chunkChecksumSize = 4

// RawBytes returns the raw bytes of an item of the kind k, with a key of
// keyLen bytes and a value of valueLen bytes: the bytes that the bound of a
// step counts for the item. They are the bytes of its key, and of its value
// as a data file holds it: the value, a reference of ValueRefSize bytes, or
// nothing for a delete mark. A value of LargeValueThreshold bytes or more
// counts its key once more, and the checksums of its chunks in a value file,
// because a step can move it into a value file, which holds the key of each
// value and the checksum of each chunk. A data file that holds such a value
// itself holds at most the key once more, as the prefix of its group.
func (f *Fixed) RawBytes(keyLen int, k Kind, valueLen int) uint64 {
	n := uint64(keyLen)
	switch k {
	case KindValue:
		n += uint64(valueLen)
		if int64(valueLen) >= f.LargeValueThreshold {
			chunk := uint64(max(f.ValueChunkSize, 1))
			n += uint64(keyLen) + chunkChecksumSize*((uint64(valueLen)+chunk-1)/chunk)
		}
	case KindValueRef:
		n += ValueRefSize
	case KindDelete:
	}
	return n
}
