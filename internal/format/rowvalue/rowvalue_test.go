package rowvalue

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"math"
	"os"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
)

func TestMain(m *testing.M) { os.Exit(leakcheck.Run(m)) }

func TestCountedSizeMatchesInlineAndZeroForRowCell(t *testing.T) {
	rowKey := append(keys.TableRow.Tag(), 0x01, 0x00, 0x42)
	payload := bytes.Repeat([]byte("a"), 20000)
	var inlineVal []byte
	inlineVal = AppendRowIDPrefix(inlineVal, 7)
	inlineVal = binary.AppendUvarint(inlineVal, 2)
	inlineVal = binary.AppendUvarint(inlineVal, 4)
	inlineVal = append(inlineVal, "abc"...)
	inlineVal = binary.AppendUvarint(inlineVal, 3)
	inlineVal = binary.AppendUvarint(inlineVal, uint64(len(payload))+1)
	inlineVal = append(inlineVal, payload...)

	m := Mark{
		EncodedLength: uint64(len(payload)),
		MemorySize:    64 + uint64(len(payload)),
		SHA256:        sha256.Sum256(payload),
		HasPrefix:     true,
	}
	copy(m.StringPrefix[:], payload[:MarkStringPrefixBytes])

	var markedVal []byte
	markedVal = AppendRowIDPrefix(markedVal, 7)
	markedVal = binary.AppendUvarint(markedVal, 2)
	markedVal = binary.AppendUvarint(markedVal, 4)
	markedVal = append(markedVal, "abc"...)
	markedVal = EncodeMarkField(markedVal, 3, m)

	want := int64(len(rowKey) + len(inlineVal))
	if got := CountedSize(rowKey, inlineVal); got != want {
		t.Fatalf("CountedSize(inline) = %d, want %d", got, want)
	}
	if got := CountedSize(rowKey, markedVal); got != want {
		t.Fatalf("CountedSize(marked) = %d, want %d", got, want)
	}
	if got := CountedValueSize(markedVal); got != int64(len(inlineVal)) {
		t.Fatalf("CountedValueSize(marked) = %d, want %d", got, len(inlineVal))
	}

	cellKey, err := CellKey(rowKey, 3)
	if err != nil {
		t.Fatalf("CellKey: %v", err)
	}
	if got := CountedSize(cellKey, payload); got != 0 {
		t.Fatalf("CountedSize(row_cell) = %d, want 0", got)
	}

	otherKey := append(keys.IndexEntry.Tag(), 0x01, 0x02)
	if got := CountedSize(otherKey, []byte("xyz")); got != int64(len(otherKey)+3) {
		t.Fatalf("CountedSize(other) = %d, want %d", got, len(otherKey)+3)
	}

	// Corrupt table_row value falls back to physical size.
	corrupt := []byte{0x00, 0x00}
	if got := CountedSize(rowKey, corrupt); got != int64(len(rowKey)+len(corrupt)) {
		t.Fatalf("CountedSize(corrupt) = %d, want %d", got, len(rowKey)+len(corrupt))
	}
	// Overflowing encoded length inside mark falls back to physical size.
	badMark := EncodeMarkField(nil, 2, Mark{EncodedLength: math.MaxInt64, MemorySize: 64})
	if got := CountedSize(rowKey, badMark); got != int64(len(rowKey)+len(badMark)) {
		t.Fatalf("CountedSize(overflow mark) = %d, want %d", got, len(rowKey)+len(badMark))
	}
}

func TestCellKeyAndMarkRoundTrip(t *testing.T) {
	rowKey := append(keys.TableRow.Tag(), 0x05, 0x01, 0x02, 0x03)
	ck, err := CellKey(rowKey, 0x01020304)
	if err != nil {
		t.Fatal(err)
	}
	if ck[0] != keys.RowCell.Tag()[0] {
		t.Fatalf("tag = %x, want %x", ck[0], keys.RowCell.Tag()[0])
	}
	gotRow, colID, err := WriteRowKeyFromCellKey(nil, ck)
	if err != nil || colID != 0x01020304 || !bytes.Equal(gotRow, rowKey) {
		t.Fatalf("WriteRowKeyFromCellKey = (%x, %d, %v), want (%x, %d, nil)", gotRow, colID, err, rowKey, 0x01020304)
	}

	var walked []uint32
	var m Mark
	m.EncodedLength = 16384
	m.MemorySize = 16448
	m.SHA256 = sha256.Sum256(bytes.Repeat([]byte("z"), 16384))
	val := EncodeMarkField(AppendRowIDPrefix(nil, 9), 7, m)
	if err := WalkMarks(val, func(id uint32, got Mark) error {
		walked = append(walked, id)
		if got != m {
			t.Fatalf("WalkMarks mark mismatch: got %+v want %+v", got, m)
		}
		return nil
	}); err != nil {
		t.Fatalf("WalkMarks: %v", err)
	}
	if len(walked) != 1 || walked[0] != 7 {
		t.Fatalf("walked = %v, want [7]", walked)
	}
}

func TestDecodeMarkRejectsInvalidInputs(t *testing.T) {
	if _, err := DecodeMark(nil); err == nil {
		t.Error("empty mark accepted")
	}
	if _, err := DecodeMark(AppendMark(nil, Mark{EncodedLength: 0, MemorySize: 10})); err == nil {
		t.Error("zero encoded length accepted")
	}
	if _, err := DecodeMark(AppendMark(nil, Mark{EncodedLength: 10, MemorySize: 10, HasPrefix: true})); err == nil {
		t.Error("prefix with encodedLength < 64 accepted")
	}
	badTrailer := append(AppendMark(nil, Mark{EncodedLength: 100, MemorySize: 164}), 0x01)
	if _, err := DecodeMark(badTrailer); err == nil {
		t.Error("wrong trailer length accepted")
	}
	if _, err := DecodeMark(AppendMark(nil, Mark{EncodedLength: 100, MemorySize: uint64(math.MaxInt64) + 1})); err == nil {
		t.Error("memorySize > MaxInt64 accepted")
	}
	if _, err := CellKey([]byte{0x02, 0x01}, 1); err == nil {
		t.Error("non-table_row key accepted by CellKey")
	}
	if _, err := CellKey([]byte{0x01, 0x01}, 0); err == nil {
		t.Error("zero column ID accepted by CellKey")
	}
	if _, _, err := DecodeCellKey([]byte{keys.RowCell.Tag()[0], 0x01, 0x00, 0x00, 0x00, 0x00}); err == nil {
		t.Error("zero column ID accepted by DecodeCellKey")
	}
}

func TestCountedSizeGuardsInt64Overflow(t *testing.T) {
	rowKey := append(keys.TableRow.Tag(), 0x05, 0x01, 0x02)
	// A mark whose EncodedLength produces CountedValueSize == math.MaxInt64
	// must fall back to physical size instead of wrapping negative when
	// len(rowKey) is added.
	const colID = uint32(1)
	const rid = uint64(1)
	prefixLen := 1 + UvarintLen(rid)
	idLen := UvarintLen(uint64(colID))
	// Choose encLen so prefixLen + idLen + UvarintLen(encLen+1) + encLen == math.MaxInt64.
	encLen := uint64(math.MaxInt64) - uint64(prefixLen+idLen+9)
	if UvarintLen(encLen+1) != 9 {
		t.Fatalf("unexpected uvarint len %d for %d", UvarintLen(encLen+1), encLen+1)
	}
	val := EncodeMarkField(AppendRowIDPrefix(nil, rid), colID, Mark{
		EncodedLength: encLen,
		MemorySize:    100,
	})
	if got := CountedValueSize(val); got != math.MaxInt64 {
		t.Fatalf("CountedValueSize = %d, want math.MaxInt64", got)
	}
	if got, want := CountedSize(rowKey, val), int64(len(rowKey)+len(val)); got != want {
		t.Fatalf("CountedSize on overflow = %d, want physical %d", got, want)
	}
}
