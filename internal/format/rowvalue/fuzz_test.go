package rowvalue

import (
	"bytes"
	"crypto/sha256"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

// FuzzDecodeRowValue exercises every decoder in package rowvalue under bounded
// allocation and verifies canonical re-encoding for accepted marks and cell
// keys.
func FuzzDecodeRowValue(f *testing.F) {
	rowKey := append(keys.TableRow.Tag(), 0x01, 0x00, 0x05)
	ck, err := CellKey(rowKey, 3)
	if err != nil {
		f.Fatal(err)
	}
	p := bytes.Repeat([]byte("s"), MarkStringPrefixBytes)
	m := Mark{
		EncodedLength: uint64(len(p)),
		MemorySize:    64 + uint64(len(p)),
		SHA256:        sha256.Sum256(p),
		HasPrefix:     true,
	}
	copy(m.StringPrefix[:], p)
	val := EncodeMarkField(AppendRowIDPrefix(nil, 11), 3, m)
	f.Add(ck, val, AppendMark(nil, m))
	f.Add(rowKey, []byte{}, []byte{})
	f.Add([]byte{0x2c, 0x01, 0x00, 0x00, 0x00, 0x01}, []byte{0x00, 0x01}, []byte{0x01, 0x00})

	f.Fuzz(func(t *testing.T, key, value, markBytes []byte) {
		fuzzcheck.Alloc(t, len(key)+len(value)+len(markBytes), func() {
			_, rest, err := DecodeRowIDPrefix(value)
			if err == nil {
				var last uint64
				for len(rest) > 0 {
					fld, after, ferr := CutField(value, rest, last)
					if ferr != nil {
						break
					}
					last, rest = fld.ID, after
					if fld.IsMark() {
						_, _ = DecodeMark(fld.Payload)
					}
				}
			}
			_ = CountedSize(key, value)
			_ = CountedValueSize(value)
		})

		var gotMark Mark
		var merr error
		fuzzcheck.Alloc(t, len(markBytes), func() {
			gotMark, merr = DecodeMark(markBytes)
		})
		if merr == nil {
			fuzzcheck.SameBytes(t, "mark", markBytes, AppendMark(nil, gotMark))
		}

		var tail []byte
		var colID uint32
		var cerr error
		fuzzcheck.Alloc(t, len(key), func() {
			tail, colID, cerr = DecodeCellKey(key)
		})
		if cerr == nil {
			rebuiltRow := append(keys.TableRow.Tag(), tail...)
			rebuiltCell, err := CellKey(rebuiltRow, colID)
			if err != nil {
				t.Fatalf("CellKey re-encode failed: %v", err)
			}
			fuzzcheck.SameBytes(t, "cell key", key, rebuiltCell)
		}
	})
}
