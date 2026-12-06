package valuefile

import (
	"bytes"
	"encoding/hex"
	"errors"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/internal/fuzzcheck"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/block"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/disk"
)

// unhex returns the bytes of the hexadecimal parts, which may have spaces.
func unhex(t testing.TB, parts ...string) []byte {
	t.Helper()
	b, err := hex.DecodeString(strings.ReplaceAll(strings.Join(parts, ""), " ", ""))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// The parts of storedFile: a value file of the format version 1 with the ID
// 7, the generation 4, and the chunk size 4. The ordinal 0 holds "hello"
// with the key "ka", the ordinal 1 is absent, and the ordinal 2 holds an
// empty value with the key "kc".
func storedRecords(t testing.TB) []byte {
	return unhex(t,
		"34f599a0 17fca86d", // the checksums of the chunks "hell" and "o"
		"68656c6c6f",        // "hello"
	)
}

func storedTable(t testing.TB) []byte {
	return unhex(t,
		"03000000 00000000", // n, e
		"01 02 01",          // the states: present, absent, present
		"0000000000000000 0000000000000000 0d00000000000000", // the offsets
		"0500000000000000 0000000000000000 0000000000000000", // the sizes
		"7db6bcad 00000000 00000000",                         // the checksums
		"02000000 02000000 04000000",                         // the ends of the keys
		"6b61 6b63",                                          // "ka" "kc"
	)
}

func storedProps(t testing.TB) []byte {
	return unhex(t, "0700000000000000 0400000000000000 04000000 00000000") // the ID, the generation, the chunk size, e
}

func storedTail(t testing.TB) []byte {
	return unhex(t,
		"0d00000000000000 5700000000000000 cd468ea4", // the offset, the size, and the checksum of the table
		"6400000000000000 18000000 d114394a",         // the offset, the size, and the checksum of the properties
		"01000000",                                   // the format version
	)
}

func storedFile(t testing.TB) []byte {
	return bytes.Join([][]byte{storedRecords(t), storedTable(t), storedProps(t), storedTail(t)}, nil)
}

// storedTailChecksum is the checksum of the tail of storedFile.
const storedTailChecksum = 0x1218e546

// storedRefs are the references to the present values of storedFile.
var storedRefs = []base.ValueRef{
	{File: 7, Ordinal: 0, Size: 5, Checksum: 0xadbcb67d},
	{File: 7, Ordinal: 2, Size: 0, Checksum: 0},
}

func TestDecodeAStoredValueFile(t *testing.T) {
	r, _ := openFile(t, memWith(t, "v", storedFile(t)), "v", storedTailChecksum)
	if r.ID() != 7 || r.Generation() != 4 || r.ChunkSize() != 4 || r.Ordinals() != 3 {
		t.Fatalf("the stored file has the ID %d, the generation %d, the chunk size %d, and %d ordinals", r.ID(), r.Generation(), r.ChunkSize(), r.Ordinals())
	}
	var keys []string
	for e := range r.All() {
		keys = append(keys, string(e.Key))
		if e.Ref != storedRefs[len(keys)-1] {
			t.Errorf("the entry of the key %s has the ref %+v, want %+v", e.Key, e.Ref, storedRefs[len(keys)-1])
		}
	}
	if strings.Join(keys, ",") != "ka,kc" {
		t.Errorf("the walk gives the keys %v", keys)
	}
	if _, ok := r.Lookup(1); ok {
		t.Error("the absent ordinal 1 is found")
	}
	for i, want := range []string{"hello", ""} {
		if got, err := r.ReadValue(nil, storedRefs[i]); err != nil || string(got) != want {
			t.Errorf("ReadValue of %+v = %q, %v", storedRefs[i], got, err)
		}
	}
}

// TestTheWriterAndCopyWriteTheStoredBytes pins the encoders to the format
// version 1: a copy of the ordinals 0 and 2 of a written file is storedFile.
func TestTheWriterAndCopyWriteTheStoredBytes(t *testing.T) {
	w := writeValues(t, vfs.NewMem(), "v.tmp", options(4), []testValue{
		{key: []byte("ka"), value: []byte("hello")},
		{key: []byte("kb"), value: []byte("gone")},
		{key: []byte("kc"), value: []byte("")},
	})
	r, _ := openFile(t, w.fsys, w.path, w.res.TailChecksum)
	res, err := Copy(disk.New(w.fsys, nil), r, []uint32{0, 2}, "c.tmp", 4, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if got := fileBytes(t, w.fsys, "c.tmp"); !bytes.Equal(got, storedFile(t)) {
		t.Fatalf("the copy is\n%x\nwant\n%x", got, storedFile(t))
	}
	if res.TailChecksum != storedTailChecksum || res.Name != base.FileNameOf(base.ValueFile, storedFile(t)) {
		t.Fatalf("the copy has the tail checksum %#08x and the name %s", res.TailChecksum, res.Name)
	}
}

// assemble returns a value file of the parts, with a tail that places them
// and holds their checksums, and the checksum of the tail. edit changes the
// tail before its checksum.
func assemble(records, tbl, props []byte, edit func(*tail)) ([]byte, uint32) {
	tl := tail{
		tableOffset:   uint64(len(records)),
		tableSize:     uint64(len(tbl)),
		tableChecksum: block.Checksum(tbl),
		propsOffset:   uint64(len(records) + len(tbl)),
		propsSize:     uint32(len(props)),
		propsChecksum: block.Checksum(props),
		version:       FormatVersion,
	}
	if edit != nil {
		edit(&tl)
	}
	tb := tl.append(nil)
	return bytes.Join([][]byte{records, tbl, props, tb}, nil), block.Checksum(tb)
}

func TestAValueFileWithExtensionsDecodes(t *testing.T) {
	tbl := storedTable(t)
	tbl[4] = 3 // e
	tbl = bytes.Join([][]byte{tbl[:8], []byte("ext"), tbl[8:]}, nil)
	props := storedProps(t)
	props[20] = 2 // e
	props = append(props, "xy"...)
	file, sum := assemble(storedRecords(t), tbl, props, nil)
	r, _ := openFile(t, memWith(t, "v", file), "v", sum)
	if got, err := r.ReadValue(nil, storedRefs[0]); err != nil || string(got) != "hello" {
		t.Fatalf("ReadValue of a file with extensions = %q, %v", got, err)
	}
}

func TestOpenRefusesPartsThatDoNotFit(t *testing.T) {
	for _, tc := range []struct {
		name    string
		records []byte
		edit    func(*tail)
		want    string
	}{
		{"a record longer than its value", append(storedRecords(t), 0), nil, "records of the value file v end at 13, and its table starts at 14"},
		{"another format version", storedRecords(t), func(tl *tail) { tl.version = 2 }, "format version 2"},
		{"properties that do not end at the tail", storedRecords(t), func(tl *tail) { tl.propsSize-- }, "do not end at the tail"},
		{"a table that does not end at the properties", storedRecords(t), func(tl *tail) { tl.tableOffset-- }, "does not end at the properties"},
	} {
		file, sum := assemble(tc.records, storedTable(t), storedProps(t), tc.edit)
		d := disk.New(memWith(t, "v", file), nil)
		_, err := Open(d, "v", sum)
		wantCorrupted(t, d, err, "Open of a file with "+tc.name)
		if !strings.Contains(err.Error(), tc.want) {
			t.Errorf("Open of a file with %s = %v, want %q", tc.name, err, tc.want)
		}
	}
	// A bad table or bad properties, with right checksums, also fail Open.
	for _, tc := range []struct {
		name       string
		tbl, props []byte
	}{
		{"a bad table", storedTable(t)[:7], storedProps(t)},
		{"bad properties", storedTable(t), storedProps(t)[:23]},
	} {
		file, sum := assemble(storedRecords(t), tc.tbl, tc.props, nil)
		d := disk.New(memWith(t, "v", file), nil)
		_, err := Open(d, "v", sum)
		wantCorrupted(t, d, err, "Open of a file with "+tc.name)
	}
}

func TestDecodeTailRefusesABadTail(t *testing.T) {
	good := storedTail(t)
	size := uint64(len(storedFile(t)))
	if _, err := decodeTail(good, size); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		b    []byte
		size uint64
		want string
	}{
		{"a short tail", good[:TailSize-1], size, "has 39 bytes"},
		{"a file shorter than the tail", good, TailSize - 1, "shorter than its tail"},
		{"properties past the end", good, TailSize + 10, "do not end at the tail"},
		{"a table longer than the file before the properties", append(append(bytes.Clone(good[:8]), 200), good[9:]...), size, "does not end at the properties"},
		{"a table that ends before the properties", append(append(bytes.Clone(good[:8]), 86), good[9:]...), size, "does not end at the properties"},
	} {
		_, err := decodeTail(tc.b, tc.size)
		if !errors.Is(err, diskerr.ErrDataCorrupted) || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("decodeTail of %s = %v, want %q", tc.name, err, tc.want)
		}
	}
}

func TestDecodePropertiesRefusesBadProperties(t *testing.T) {
	good := storedProps(t)
	for _, tc := range []struct {
		name string
		b    []byte
		want string
	}{
		{"short properties", good[:propsFixedSize-1], "fewer than 24"},
		{"the chunk size 0", append(good[:16:16], 0, 0, 0, 0, 0, 0, 0, 0), "chunk size 0"},
		{"a long extension", append(good[:20:20], 1, 0, 0, 0), "extension of 1 bytes, want 0"},
		{"bytes after the extension", append(good, 'x'), "extension of 0 bytes, want 1"},
	} {
		_, err := decodeProperties(tc.b)
		if !errors.Is(err, diskerr.ErrDataCorrupted) || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("decodeProperties of %s = %v, want %q", tc.name, err, tc.want)
		}
	}
}

func TestDecodeTableRefusesABadTable(t *testing.T) {
	good := storedTable(t)
	if _, err := decodeTable(good, 4); err != nil {
		t.Fatal(err)
	}
	// set returns good with the bytes b at the offset at.
	set := func(at int, b ...byte) []byte {
		c := bytes.Clone(good)
		copy(c[at:], b)
		return c
	}
	const (
		states    = 8
		offsets   = states + 3
		sizes     = offsets + 24
		checksums = sizes + 24
		keyEnds   = checksums + 12
	)
	for _, tc := range []struct {
		name  string
		b     []byte
		chunk uint32
		want  string
	}{
		{"a short table", good[:7], 4, "fewer than 8"},
		{"a long extension", set(4, 0xff), 4, "extension of 255 bytes"},
		{"too many ordinals", set(0, 4), 4, "4 ordinals of 25 bytes"},
		{"no ordinal", append(make([]byte, 8), 0), 4, "has no ordinal"},
		{"a key end before the last", set(keyEnds+4, 1), 4, "ends at 1"},
		{"a key end past the keys", set(keyEnds+8, 5), 4, "ends at 5"},
		{"a record at another offset", set(offsets+16, 14), 4, "at the offset 14, want 13"},
		{"a value too large for a file", set(sizes+7, 0xff), 1, "too large for a file"},
		{"an absent ordinal with a size", set(sizes+8, 1), 4, "absent ordinal 1"},
		{"an absent ordinal with a key", set(keyEnds+4, 3), 4, "absent ordinal 1"},
		{"a bad state", set(states+1, 0), 4, "the state 0"},
		{"bytes after the keys", append(bytes.Clone(good), 'x'), 4, "end at 4, and the table has 5 bytes of keys"},
		{"no present ordinal", unhex(t, "01000000 00000000 02", "0000000000000000 0000000000000000 00000000 00000000"), 4, "none is present"},
	} {
		_, err := decodeTable(tc.b, tc.chunk)
		if !errors.Is(err, diskerr.ErrDataCorrupted) || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("decodeTable of %s = %v, want %q", tc.name, err, tc.want)
		}
	}
}

func TestTheRecordSizeOfAHugeValueOverflows(t *testing.T) {
	if _, ok := recordSize(1<<63, 1); ok {
		t.Error("the record of a value of 2^63 bytes in chunks of 1 byte fits in a uint64")
	}
	if _, ok := recordSize(^uint64(0)-3, 1<<31); ok {
		t.Error("the record of a value of 2^64-4 bytes fits in a uint64")
	}
	if n, ok := recordSize(9, 4); !ok || n != 4*3+9 {
		t.Errorf("the record of 9 bytes in chunks of 4 is %d, %v", n, ok)
	}
}

// reencodeTable encodes the table t again.
func reencodeTable(t *table) []byte {
	b := tableBuilder{ext: t.ext}
	for i := range t.len() {
		if e := t.entry(i); e.present {
			b.addPresent(e.offset, e.size, e.checksum, e.key)
		} else {
			b.addAbsent()
		}
	}
	return b.append(nil)
}

func FuzzDecodeTail(f *testing.F) {
	f.Add(storedTail(f), uint64(len(storedFile(f))))
	f.Add(storedTail(f)[:20], uint64(100))
	f.Add([]byte{}, uint64(0))
	f.Fuzz(func(t *testing.T, b []byte, size uint64) {
		var tl tail
		var err error
		fuzzcheck.Alloc(t, len(b), func() { tl, err = decodeTail(b, size) })
		if err != nil {
			if !errors.Is(err, diskerr.ErrDataCorrupted) {
				t.Fatalf("decodeTail failed with no mark of corrupted data: %v", err)
			}
			return
		}
		fuzzcheck.SameBytes(t, "tail", b, tl.append(nil))
	})
}

func FuzzDecodeProperties(f *testing.F) {
	f.Add(storedProps(f))
	f.Add(append(storedProps(f)[:20:20], 2, 0, 0, 0, 'x', 'y'))
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, b []byte) {
		var p properties
		var err error
		fuzzcheck.Alloc(t, len(b), func() { p, err = decodeProperties(b) })
		if err != nil {
			if !errors.Is(err, diskerr.ErrDataCorrupted) {
				t.Fatalf("decodeProperties failed with no mark of corrupted data: %v", err)
			}
			return
		}
		fuzzcheck.SameBytes(t, "properties", b, p.append(nil))
	})
}

func FuzzDecodeTable(f *testing.F) {
	f.Add(storedTable(f), uint32(4))
	f.Add(storedTable(f), uint32(1))
	f.Add(storedTable(f)[:30], uint32(4))
	f.Add([]byte{}, uint32(0))
	f.Fuzz(func(t *testing.T, b []byte, chunk uint32) {
		if chunk == 0 {
			chunk = 1 // decodeProperties refuses the chunk size 0
		}
		var tbl table
		var err error
		fuzzcheck.Alloc(t, len(b), func() { tbl, err = decodeTable(b, chunk) })
		if err != nil {
			if !errors.Is(err, diskerr.ErrDataCorrupted) {
				t.Fatalf("decodeTable failed with no mark of corrupted data: %v", err)
			}
			return
		}
		fuzzcheck.SameBytes(t, "table", b, reencodeTable(&tbl))
		var end uint64
		for i := range tbl.len() {
			if e := tbl.entry(i); e.present {
				if e.offset != end {
					t.Fatalf("the ordinal %d is at %d, want %d", i, e.offset, end)
				}
				n, _ := recordSize(e.size, chunk)
				end += n
			}
		}
		if end != tbl.end {
			t.Fatalf("the records end at %d, and the table says %d", end, tbl.end)
		}
	})
}
