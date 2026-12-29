package manifest

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/block"
	"github.com/osmiadb/osmia/internal/testkit/fuzzcheck"
)

// storedV1 is a manifest of the format version 1, as a build wrote it: the
// manifest of exampleState.
const storedV1 = "" +
	"4f534d49414d4e46010000000000000003000000000000000900000000000000" +
	"01159dba7ca96fed1801080000007265636f7264203302000000020000002c3a" +
	"4249d77070058649dbd822dcaf7957586fce428cfb2ca88b94741eda8b07d007" +
	"000000000000d4c3b2a10a000000000000000200000000000000030000000000" +
	"0000b80b00000000000000000000000000000001000000010000006401010000" +
	"006600000000f55ff16f66f43360266b95db6f8fec01d76031054306ae4a4b38" +
	"0598f6cfd114e803000000000000d4c3b2a10a00000000000000020000000000" +
	"00000300000000000000b80b0000000000000000000000000000000200000001" +
	"0000006101010000006301000000670101000000680000000003000000010000" +
	"0001000000610101000000630000000001000000640101000000660100000001" +
	"00000067010100000068010000007dc96f776c8423e57a2785489a3f9c43fb6e" +
	"756876d6ad9a9cac4aa4e72ec193b80b000000000000d4c3b2a10a0000000000" +
	"000002000000000000000300000000000000b80b000000000000000000000000" +
	"0000000100000000000000010100000062000000000100000000000000000000" +
	"0001010000006200000000000000000000000000000000000000000000000100" +
	"000001000000d0f631ca1ddba8db3bcfcb9e057cdc98d0379f1bee00e75a5451" +
	"47a27dadd982a00f000000000000d4c3b2a10a00000000000000020000000000" +
	"00000300000000000000b80b00000000000001155d491b1d69ed180100000001" +
	"0000006b01010000006d000000000100000000000000010000006b0101000000" +
	"6d01010000006c00000000000000000000000000010000000001000000010000" +
	"008b53639f152c8fc6ef30802fde462ba0be9cf085f7580dc69efd72e002abbb" +
	"358813000000000000d4c3b2a10a000000000000000200000000000000030000" +
	"0000000000b80b00000000000000000000000000000001000000010000006e00" +
	"00000000000000000100000000000000010000006e0000000000000000000002" +
	"0000000200000000000000fb04dcb6970e4c3d1873de51fd5a50d7bb46b33831" +
	"13602665c350ec40b5f9907017000000000000fecaad0b0400000000000000a0" +
	"0f000000000000b80b00000000000003000000762d6103000000762d7a000000" +
	"000000000000000000000500000000000000ee8616502dd081f3f250cdef1b5f" +
	"1c40a7be6b5eedd5936f26dccb2c5e312131581b000000000000fecaad0b0400" +
	"000000000000a00f000000000000b80b00000000000003000000762d61030000" +
	"00762d7a0115fd014c636ced1800000000618787d9"

func stored(t testing.TB) []byte {
	t.Helper()
	b, err := hex.DecodeString(storedV1)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestStoredBytesOfTheFormatVersion1Decode(t *testing.T) {
	b := stored(t)
	s, err := Decode(b)
	if err != nil {
		t.Fatal(err)
	}
	if rec, ok := s.Applied(); s.Generation() != 3 || !ok || string(rec) != "record 3" {
		t.Errorf("the generation is %d, and the applied record is %q, %t", s.Generation(), rec, ok)
	}
	if !s.NewestTime().Equal(at.Add(2*time.Hour)) || s.NextValueFileID() != 9 {
		t.Errorf("the newest time is %v, and the next ID is %d", s.NewestTime(), s.NextValueFileID())
	}
	runs := s.Runs(0)
	if len(runs) != 2 || len(runs[0].Slices()) != 3 || len(runs[1].Slices()) != 1 || len(s.Runs(1)) != 0 || len(s.Runs(3)) != 1 || len(s.Runs(6)) != 1 {
		t.Fatalf("the levels have the wrong runs")
	}
	if sl := runs[0].Slices()[1]; sl.File != fileName(base.DataFile, "a2") || string(sl.Range.Lower) != "d" || !bytes.Equal(upperKey(sl.Range.Upper), []byte("f")) {
		t.Errorf("the second slice of the first run of the level 0 is %v", sl)
	}
	if sl := runs[1].Slices()[0]; len(sl.Range.Lower) != 0 || string(upperKey(sl.Range.Upper)) != "b" {
		t.Errorf("the slice of the second run of the level 0 is %v", sl)
	}
	if sl := s.Runs(6)[0].Slices()[0]; !sl.Range.Upper.IsNone() || string(sl.Range.Lower) != "n" {
		t.Errorf("the slice of the level 6 is %v, want no upper bound", sl)
	}
	c1, ok := s.DataFile(fileName(base.DataFile, "c1"))
	if !ok || c1.Size != 4000 || c1.TailChecksum != 0xa1b2c3d4 || c1.Items != 10 || c1.DeleteMarks != 2 || c1.ValueRefs != 3 || c1.RawBytes != 3000 || !c1.RangeDeleted.Equal(at) {
		t.Errorf("the data file c1 is %+v", c1)
	}
	if d1, _ := s.DataFile(fileName(base.DataFile, "d1")); !d1.RangeDeleted.IsZero() {
		t.Errorf("the data file d1 has the time of a range deletion %v, want none", d1.RangeDeleted)
	}
	if k, ok := s.MergePosition(3).Key(); !ok || string(k) != "l" {
		t.Errorf("the position of the level 3 is %q, %t", k, ok)
	}
	if k, ok := s.MergePosition(5).Key(); !ok || len(k) != 0 {
		t.Errorf("the position of the level 5 is %q, %t, want the empty key", k, ok)
	}
	if _, ok := s.MergePosition(4).Key(); ok {
		t.Errorf("the position of the level 4 is not the start of the level")
	}
	v5, ok := s.ValueFile(5)
	if !ok || v5.Name != fileName(base.ValueFile, "v5") || v5.Size != 7000 || v5.Values != 4 || v5.ValueBytes != 4000 || v5.ReferencedBytes != 3000 ||
		string(v5.Smallest) != "v-a" || string(v5.Largest) != "v-z" || !v5.RangeDeleted.Equal(at.Add(time.Hour)) {
		t.Errorf("the value file 5 is %+v", v5)
	}
	if _, ok := s.ValueFile(3); ok {
		t.Errorf("the state has the value file 3")
	}
	sameState(t, "the stored manifest and the example", s, exampleState(t))
	fuzzcheck.SameBytes(t, "manifest", b, s.Encode())
}

func upperKey(u base.Upper) []byte {
	k, _ := u.Key()
	return k
}

func TestARandomStateEncodesAndDecodesToItself(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for range 200 {
		s := randomState(t, r)
		b := s.Encode()
		if len(b) != s.EncodedSize() {
			t.Fatalf("the manifest has %d bytes, and EncodedSize says %d", len(b), s.EncodedSize())
		}
		got, err := Decode(b)
		if err != nil {
			t.Fatal(err)
		}
		fuzzcheck.SameBytes(t, "manifest", b, got.Encode())
		if got.Generation() != s.Generation() || len(got.Files()) != len(s.Files()) {
			t.Fatalf("the decoded state has the generation %d and %d files, want %d and %d", got.Generation(), len(got.Files()), s.Generation(), len(s.Files()))
		}
	}
}

func TestAnExtensionDecodesAndOnlyAnEditOfTheStateDropsIt(t *testing.T) {
	s := *exampleState(t)
	tid := base.TimelineID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	s.timeline = opt.Some(tid)
	s.ext = []byte("trailing manifest")
	run := *s.levels[3].runs[0]
	run.files = append([]DataFile{}, run.files...)
	run.files[0].Verified = opt.Some(at)
	run.files[0].ext = []byte("a later fact of a data file")
	s.levels[3].runs = []*Run{&run}
	s.valueFiles = append([]ValueFile{}, s.valueFiles...)
	s.valueFiles[1].Verified = opt.Some(at.Add(time.Minute))
	s.valueFiles[1].ext = []byte("a later fact of a value file")
	b := s.Encode()
	got, err := Decode(b)
	if err != nil {
		t.Fatal(err)
	}
	fuzzcheck.SameBytes(t, "manifest with extensions", b, got.Encode())
	if gotID, ok := got.TimelineID(); !ok || gotID != tid {
		t.Errorf("TimelineID = %v, %t; want %v, true", gotID, ok, tid)
	}
	if v, ok := got.Runs(3)[0].Files()[0].Verified.Get(); !ok || !v.Equal(at) {
		t.Errorf("data file Verified = %v, %t; want %v, true", v, ok, at)
	}
	if v, ok := got.ValueFiles()[1].Verified.Get(); !ok || !v.Equal(at.Add(time.Minute)) {
		t.Errorf("value file Verified = %v, %t; want %v, true", v, ok, at.Add(time.Minute))
	}
	next := mustBuild(t, got.Edit())
	if _, ok := next.TimelineID(); ok || len(next.ext) != 0 {
		t.Errorf("the edit kept the timeline ID or extension of the manifest")
	}
	if string(next.Runs(3)[0].Files()[0].ext) != "a later fact of a data file" || string(next.ValueFiles()[1].ext) != "a later fact of a value file" {
		t.Errorf("the edit dropped the extension of a record that it kept")
	}
	// Verify Hidden round-trips as Some(0), Some(n), and None with Verified only (9 bytes).
	for _, tc := range []struct {
		name   string
		hidden opt.Val[uint64]
		ext    []byte
		want   int
	}{
		{"verified only stays 9 bytes", opt.None[uint64](), nil, timeSize},
		{"hidden zero stays set", opt.Some(uint64(0)), nil, timeSize + hiddenSize},
		{"hidden unset with trailing ext", opt.None[uint64](), []byte("future"), timeSize + hiddenSize + len("future")},
		{"hidden non-zero with trailing ext", opt.Some(uint64(12345)), []byte("future"), timeSize + hiddenSize + len("future")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s2 := *exampleState(t)
			run2 := *s2.levels[3].runs[0]
			run2.files = append([]DataFile{}, run2.files...)
			run2.files[0].Verified = opt.Some(at)
			run2.files[0].Hidden = tc.hidden
			run2.files[0].ext = tc.ext
			s2.levels[3].runs = []*Run{&run2}
			enc := s2.Encode()
			dec, err := Decode(enc)
			if err != nil {
				t.Fatal(err)
			}
			fuzzcheck.SameBytes(t, "manifest hidden", enc, dec.Encode())
			df := dec.Runs(3)[0].Files()[0]
			if df.Hidden != tc.hidden || !bytes.Equal(df.ext, tc.ext) {
				t.Fatalf("decoded Hidden=%v ext=%q, want Hidden=%v ext=%q", df.Hidden, df.ext, tc.hidden, tc.ext)
			}
			if gotLen := dataFileExtLen(df.Hidden, df.ext); gotLen != tc.want {
				t.Fatalf("dataFileExtLen = %d, want %d", gotLen, tc.want)
			}
		})
	}
}

func TestDecodeRejectsTruncatedTimelineAndVerifiedExtensions(t *testing.T) {
	// Manifest extension of 1..15 bytes must be rejected as corrupted.
	for n := 1; n < timelineIDSize; n++ {
		m := (&manifest{}).raw([]byte(mark)...).u32(FormatVersion).u32(uint32(n)).raw(make([]byte, n)...).
			u64(1).u64(1).u8(0).u64(0).u8(0).u32(0).emptyLevels(0).u32(0).seal()
		if _, err := Decode(m); !errors.Is(err, diskerr.ErrDataCorrupted) {
			t.Errorf("manifest ext len %d: Decode = %v, want ErrDataCorrupted", n, err)
		}
	}
	// Data file extension of 1..8 or 10..17 bytes, bad Hidden flag, or unset Hidden != 0 must be rejected.
	f := dataFile("f", 100)
	sum := f.Name.Sum()
	for n := 1; n < timeSize+hiddenSize; n++ {
		if n == timeSize {
			continue
		}
		m := (&manifest{}).header(FormatVersion).
			u32(1).u32(1).raw(sum[:]...).u64(f.Size).u32(f.TailChecksum).u64(f.Items).u64(f.DeleteMarks).u64(f.ValueRefs).u64(f.RawBytes).u8(0).u64(0).
			u32(1).u32(0).u8(0).u32(0).u32(uint32(n)).raw(make([]byte, n)...).
			u32(1).u32(0).u32(1).u8('a').u8(1).u32(1).u8('b').
			u8(0).u32(0).emptyLevels(1).u32(0).seal()
		if _, err := Decode(m); !errors.Is(err, diskerr.ErrDataCorrupted) {
			t.Errorf("data file ext len %d: Decode = %v, want ErrDataCorrupted", n, err)
		}
	}
	for _, tc := range []struct {
		name string
		flag byte
		val  uint64
	}{
		{"unset hidden without trailing ext", 0, 0},
		{"unset hidden non-zero", 0, 7},
		{"invalid hidden flag", 2, 0},
	} {
		m := (&manifest{}).header(FormatVersion).
			u32(1).u32(1).raw(sum[:]...).u64(f.Size).u32(f.TailChecksum).u64(f.Items).u64(f.DeleteMarks).u64(f.ValueRefs).u64(f.RawBytes).u8(0).u64(0).
			u32(1).u32(0).u8(0).u32(0).u32(timeSize + hiddenSize).u8(1).u64(uint64(at.UnixNano())).u8(tc.flag).u64(tc.val).
			u32(1).u32(0).u32(1).u8('a').u8(1).u32(1).u8('b').
			u8(0).u32(0).emptyLevels(1).u32(0).seal()
		if _, err := Decode(m); !errors.Is(err, diskerr.ErrDataCorrupted) {
			t.Errorf("%s: Decode = %v, want ErrDataCorrupted", tc.name, err)
		}
	}
	// Value file extension of 1..8 bytes must be rejected as corrupted.
	vf := valueFile(1, "v", 100)
	vsum := vf.Name.Sum()
	for n := 1; n < timeSize; n++ {
		m := (&manifest{}).header(FormatVersion).emptyLevels(0).
			u32(1).u64(uint64(vf.ID)).raw(vsum[:]...).u64(vf.Size).u32(vf.TailChecksum).u64(vf.Values).u64(vf.ValueBytes).u64(vf.ReferencedBytes).
			u32(1).u8('a').u32(1).u8('z').u8(0).u64(0).
			u32(uint32(n)).raw(make([]byte, n)...).seal()
		if _, err := Decode(m); !errors.Is(err, diskerr.ErrDataCorrupted) {
			t.Errorf("value file ext len %d: Decode = %v, want ErrDataCorrupted", n, err)
		}
	}
}

// manifest builds the bytes of a manifest part by part.
type manifest struct{ b []byte }

func (m *manifest) u8(v byte) *manifest    { m.b = append(m.b, v); return m }
func (m *manifest) u32(v uint32) *manifest { m.b = binary.LittleEndian.AppendUint32(m.b, v); return m }
func (m *manifest) u64(v uint64) *manifest { m.b = binary.LittleEndian.AppendUint64(m.b, v); return m }
func (m *manifest) raw(p ...byte) *manifest {
	m.b = append(m.b, p...)
	return m
}

// header appends the mark, the version, an empty extension, the generation
// 1, the next ID 1, no newest time, and no applied record.
func (m *manifest) header(version uint32) *manifest {
	return m.raw([]byte(mark)...).u32(version).u32(0).u64(1).u64(1).u8(0).u64(0).u8(0).u32(0)
}

// emptyLevels appends the levels from the level from to the level 6, each
// with no run and its position at the start.
func (m *manifest) emptyLevels(from int) *manifest {
	for range NumLevels - from {
		m.u32(0).u8(0).u32(0)
	}
	return m
}

// dataFile appends the record of the data file f with one full key range and
// no extension.
func (m *manifest) dataFile(f DataFile) *manifest {
	sum := f.Name.Sum()
	return m.raw(sum[:]...).u64(f.Size).u32(f.TailChecksum).u64(f.Items).u64(f.DeleteMarks).u64(f.ValueRefs).u64(f.RawBytes).u8(0).u64(0).u32(1).u32(0).u8(0).u32(0).u32(0)
}

// seal appends the checksum.
func (m *manifest) seal() []byte { return binary.LittleEndian.AppendUint32(m.b, block.Checksum(m.b)) }

func TestTheEmptyStateHasTheLayoutOfThePackage(t *testing.T) {
	want := (&manifest{}).header(FormatVersion).emptyLevels(0).u32(0).seal()
	if got := Empty().Encode(); !bytes.Equal(got, want) {
		t.Fatalf("the empty state encodes to %x, want %x", got, want)
	}
}

func TestDecodeRefusesBytesThatAreNotAManifest(t *testing.T) {
	f := dataFile("f", 100)
	fsum := f.Name.Sum()
	empty := func() *manifest { return (&manifest{}).header(FormatVersion) }
	cases := []struct {
		name  string
		bytes []byte
		want  string // a part of the message
	}{
		{"no byte", nil, "fewer than"},
		{"a mark of another file", append([]byte("OSMIAMNX"), Empty().Encode()[8:]...), "mark"},
		{"the format version 0", (&manifest{}).header(0).emptyLevels(0).u32(0).seal(), "format version 0"},
		{"a newer format version", (&manifest{}).header(FormatVersion + 1).emptyLevels(0).u32(0).seal(), "format version 2"},
		{"a newer format version with a bad checksum", (&manifest{}).header(FormatVersion+1).raw(1, 2, 3, 4).b, "format version 2"},
		{"a header cut short", Empty().Encode()[:prefixSize], "fewer than"},
		{"a changed checksum", func() []byte { b := Empty().Encode(); b[len(b)-1]++; return b }(), "checksum"},
		{"a byte after its parts", empty().emptyLevels(0).u32(0).u8(0).seal(), "parts end"},
		{"a body cut short", empty().emptyLevels(0).seal(), "needs 4 bytes"},
		{"a flag byte of 2", (&manifest{}).raw([]byte(mark)...).u32(FormatVersion).u32(0).u64(1).u64(1).u8(2).u64(0).u8(0).u32(0).emptyLevels(0).u32(0).seal(), "flag"},
		{"a time that is not set and is not 0", (&manifest{}).raw([]byte(mark)...).u32(FormatVersion).u32(0).u64(1).u64(1).u8(0).u64(5).u8(0).u32(0).emptyLevels(0).u32(0).seal(), "not 0"},
		{"an applied record that is not set and has bytes", (&manifest{}).raw([]byte(mark)...).u32(FormatVersion).u32(0).u64(1).u64(1).u8(0).u64(0).u8(0).u32(1).u8('x').emptyLevels(0).u32(0).seal(), "not set"},
		{"a position that is not set and has a key", empty().u32(0).u8(0).u32(1).u8('x').emptyLevels(1).u32(0).seal(), "not set"},
		{"more runs than its bytes", empty().u32(1 << 30).emptyLevels(1).u32(0).seal(), "count"},
		{"more value files than its bytes", empty().emptyLevels(0).u32(1 << 30).seal(), "count"},
		{"more data files than its bytes", empty().u32(1).u32(1 << 30).seal(), "count"},
		{"more slices than its bytes", empty().u32(1).u32(1).dataFile(f).u32(1 << 30).seal(), "count"},
		{"more key ranges than its bytes", empty().u32(1).u32(1).raw(fsum[:]...).u64(f.Size).u32(f.TailChecksum).u64(f.Items).u64(f.DeleteMarks).u64(f.ValueRefs).u64(f.RawBytes).u8(0).u64(0).u32(1 << 30).seal(), "count"},
		{"a data file with no key range", empty().u32(1).u32(1).raw(fsum[:]...).u64(f.Size).u32(f.TailChecksum).u64(f.Items).u64(f.DeleteMarks).u64(f.ValueRefs).u64(f.RawBytes).u8(0).u64(0).u32(0).u32(0).u32(1).u32(0).u32(1).u8('a').u8(1).u32(1).u8('b').u8(0).u32(0).emptyLevels(1).u32(0).seal(), "no key range"},
		{"a data file with more key ranges than the limit", empty().u32(1).u32(1).raw(fsum[:]...).u64(f.Size).u32(f.TailChecksum).u64(f.Items).u64(f.DeleteMarks).u64(f.ValueRefs).u64(f.RawBytes).u8(0).u64(0).u32(MaxDataFileKeyRanges + 1).raw(make([]byte, (MaxDataFileKeyRanges+1)*keyRangeSize)...).seal(), "more than the limit"},
		{"a data file with a key range lower bound longer than the limit", empty().u32(1).u32(1).raw(fsum[:]...).u64(f.Size).u32(f.TailChecksum).u64(f.Items).u64(f.DeleteMarks).u64(f.ValueRefs).u64(f.RawBytes).u8(0).u64(0).u32(1).u32(MaxDataFileKeyRangeBound + 1).raw(make([]byte, MaxDataFileKeyRangeBound+1)...).u8(0).u32(0).seal(), "more than the limit"},
		{"a data file with a key range upper bound longer than the limit", empty().u32(1).u32(1).raw(fsum[:]...).u64(f.Size).u32(f.TailChecksum).u64(f.Items).u64(f.DeleteMarks).u64(f.ValueRefs).u64(f.RawBytes).u8(0).u64(0).u32(1).u32(1).u8('a').u8(1).u32(MaxDataFileKeyRangeBound + 1).raw(make([]byte, MaxDataFileKeyRangeBound+1)...).seal(), "more than the limit"},
		{"a run with no slice", empty().u32(1).u32(1).dataFile(f).u32(0).u8(0).u32(0).emptyLevels(1).u32(0).seal(), "no slice"},
		{"a slice of a data file that the run does not hold", empty().u32(1).u32(1).dataFile(f).u32(1).u32(1).u32(0).u8(0).u32(0).u8(0).u32(0).emptyLevels(1).u32(0).seal(), "shows the data file 1"},
		{"two runs in the level 1", empty().emptyLevels(6).u32(2).
			u32(1).dataFile(f).u32(1).u32(0).u32(1).u8('a').u8(1).u32(1).u8('b').
			u32(1).dataFile(dataFile("g", 100)).u32(1).u32(0).u32(1).u8('c').u8(1).u32(1).u8('d').
			u8(0).u32(0).emptyLevels(2).u32(0).seal(), "has 2 runs"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := Decode(c.bytes)
			if !errors.Is(err, diskerr.ErrDataCorrupted) || !strings.Contains(err.Error(), c.want) {
				t.Errorf("Decode = %v, want corrupted data with %q", err, c.want)
			}
		})
	}
}

// brokenStates change a copy of exampleState so that it breaks a rule of a
// state. Encode does not check, so its manifest has a good checksum.
var brokenStates = []struct {
	name   string
	change func(s *State)
}{
	{"slices out of order", func(s *State) {
		r := s.levels[0].runs[0]
		s.levels[0].runs = []*Run{{slices: []base.Slice{r.slices[1], r.slices[0], r.slices[2]}, files: r.files}}
	}},
	{"slices that overlap", func(s *State) {
		r := s.levels[0].runs[0]
		bad := r.slices[1]
		bad.Range.Lower = []byte("b")
		s.levels[0].runs = []*Run{{slices: []base.Slice{r.slices[0], bad, r.slices[2]}, files: r.files}}
	}},
	{"a slice after a slice with no upper bound", func(s *State) {
		r := s.levels[0].runs[0]
		first := r.slices[0]
		first.Range.Upper = base.NoUpper()
		s.levels[0].runs = []*Run{{slices: []base.Slice{first, r.slices[1], r.slices[2]}, files: r.files}}
	}},
	{"a slice with an empty range", func(s *State) {
		r := s.levels[3].runs[0]
		bad := r.slices[0]
		bad.Range.Upper = base.UpperAt([]byte("k"))
		s.levels[3].runs = []*Run{{slices: []base.Slice{bad}, files: r.files}}
	}},
	{"a data file that no slice shows", func(s *State) {
		r := s.levels[3].runs[0]
		s.levels[3].runs = []*Run{{slices: r.slices, files: []DataFile{r.files[0], dataFile("zz", 10)}}}
		sortFiles(s.levels[3].runs[0].files)
	}},
	{"data files out of the order of their names", func(s *State) {
		r := s.levels[0].runs[0]
		s.levels[0].runs = []*Run{{slices: r.slices, files: []DataFile{r.files[1], r.files[0]}}}
	}},
	{"a data file twice in a run", func(s *State) {
		r := s.levels[3].runs[0]
		s.levels[3].runs = []*Run{{slices: r.slices, files: []DataFile{r.files[0], r.files[0]}}}
	}},
	{"a data file in two runs", func(s *State) { s.levels[2].runs = s.levels[3].runs }},
	{"a data file with no item", func(s *State) {
		s.levels[3].runs = []*Run{withFile(s.levels[3].runs[0], func(f *DataFile) { f.Items = 0 })}
	}},
	{"more delete marks and value references than items", func(s *State) {
		s.levels[3].runs = []*Run{withFile(s.levels[3].runs[0], func(f *DataFile) { f.DeleteMarks, f.ValueRefs = 6, 5 })}
	}},
	{"fewer raw bytes than the value references", func(s *State) {
		s.levels[3].runs = []*Run{withFile(s.levels[3].runs[0], func(f *DataFile) { f.RawBytes = 3*base.ValueRefSize - 1 })}
	}},
	{"a data file with no key range", func(s *State) {
		s.levels[3].runs = []*Run{withFile(s.levels[3].runs[0], func(f *DataFile) { f.KeyRanges = nil })}
	}},
	{"a slice that no key range of its file overlaps", func(s *State) {
		s.levels[3].runs = []*Run{withFile(s.levels[3].runs[0], func(f *DataFile) { f.KeyRanges = []base.Range{base.RangeOf([]byte("x"), []byte("y"))} })}
	}},
	{"value files out of the order of their IDs", func(s *State) { s.valueFiles = []ValueFile{s.valueFiles[1], s.valueFiles[0]} }},
	{"a value file at the next ID", func(s *State) { s.nextValueFileID = 5 }},
	{"a value file with the ID 0", func(s *State) { s.valueFiles = withValueFile(s.valueFiles, 0, func(f *ValueFile) { f.ID = 0 }) }},
	{"a value file with more referenced bytes than bytes", func(s *State) {
		s.valueFiles = withValueFile(s.valueFiles, 0, func(f *ValueFile) { f.ReferencedBytes = f.ValueBytes + 1 })
	}},
	{"a value file whose smallest key is after its largest", func(s *State) {
		s.valueFiles = withValueFile(s.valueFiles, 0, func(f *ValueFile) { f.Smallest, f.Largest = f.Largest, f.Smallest })
	}},
	{"a value file with no value", func(s *State) { s.valueFiles = withValueFile(s.valueFiles, 1, func(f *ValueFile) { f.Values = 0 }) }},
	{"two value files with one name", func(s *State) {
		s.valueFiles = withValueFile(s.valueFiles, 1, func(f *ValueFile) { f.Name = s.valueFiles[0].Name })
	}},
	{"the generation 0", func(s *State) { s.gen = 0 }},
	{"the next ID 0", func(s *State) { s.nextValueFileID = 0; s.valueFiles = nil }},
}

// withFile returns a copy of the run whose first data file f changes.
func withFile(r *Run, f func(*DataFile)) *Run {
	files := append([]DataFile{}, r.files...)
	f(&files[0])
	return &Run{slices: r.slices, files: files}
}

// withValueFile returns a copy of files whose file i f changes.
func withValueFile(files []ValueFile, i int, f func(*ValueFile)) []ValueFile {
	out := append([]ValueFile{}, files...)
	f(&out[i])
	return out
}

func TestDecodeRefusesAStateThatBreaksARule(t *testing.T) {
	for _, c := range brokenStates {
		t.Run(c.name, func(t *testing.T) {
			s := *exampleState(t)
			c.change(&s)
			if _, err := Decode(s.Encode()); !errors.Is(err, diskerr.ErrDataCorrupted) {
				t.Errorf("Decode = %v, want corrupted data", err)
			}
		})
	}
}

// TestAChangedByteIsCorruptedData changes each byte of a manifest in turn.
// No change gives a state: each gives an error with the mark of corrupted
// data.
func TestAChangedByteIsCorruptedData(t *testing.T) {
	good := stored(t)
	for i := range good {
		for _, bit := range []byte{0x01, 0x80} {
			b := bytes.Clone(good)
			b[i] ^= bit
			if s, err := Decode(b); !errors.Is(err, diskerr.ErrDataCorrupted) {
				t.Fatalf("the manifest with the byte %d changed decoded to the generation %v, %v, want corrupted data", i, s, err)
			}
		}
	}
	for n := range len(good) {
		if _, err := Decode(good[:n]); !errors.Is(err, diskerr.ErrDataCorrupted) {
			t.Fatalf("the first %d bytes of the manifest gave %v, want corrupted data", n, err)
		}
	}
}

// withChecksum returns b with the checksum at its end made good, so that a
// fuzz input reaches the parts after the checksum.
func withChecksum(b []byte) []byte {
	if len(b) < headerSize+checksumSize {
		return b
	}
	b = bytes.Clone(b)
	binary.LittleEndian.PutUint32(b[len(b)-checksumSize:], block.Checksum(b[:len(b)-checksumSize]))
	return b
}

func TestDecodeRejectsOversizedKeyRangeCountWithoutExcessAllocation(t *testing.T) {
	const size = 1 << 20
	for _, tc := range []struct {
		name   string
		ranges bool
	}{
		{"oversized key range count", true},
		{"no key range count", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := (&manifest{}).header(FormatVersion)
			f := dataFile("f", 100)
			sum := f.Name.Sum()
			b = b.u32(1).u32(uint32((size - 200) / dataFileSize))
			b = b.raw(sum[:]...).u64(f.Size).u32(f.TailChecksum).u64(f.Items).u64(f.DeleteMarks).u64(f.ValueRefs).u64(f.RawBytes).u8(0).u64(0)
			if tc.ranges {
				b = b.u32(uint32((size - 400) / keyRangeSize))
			}
			b = b.raw(make([]byte, size-len(b.b)-4)...)
			m := b.seal()
			var err error
			fuzzcheck.Alloc(t, len(m), func() { _, err = Decode(m) })
			if !errors.Is(err, diskerr.ErrDataCorrupted) {
				t.Fatalf("Decode = %v, want ErrDataCorrupted", err)
			}
			if tc.ranges && !strings.Contains(err.Error(), "more than the limit") {
				t.Fatalf("Decode = %v, want key range limit error", err)
			}
		})
	}
}

func FuzzDecode(f *testing.F) {
	f.Add(stored(f))
	f.Add(Empty().Encode())
	r := rand.New(rand.NewPCG(3, 4))
	for range 4 {
		f.Add(randomState(f, r).Encode())
	}
	f.Add([]byte(mark))
	f.Fuzz(func(t *testing.T, b []byte) {
		b = withChecksum(b)
		var s *State
		var err error
		fuzzcheck.Alloc(t, len(b), func() { s, err = Decode(b) })
		if err != nil {
			if !errors.Is(err, diskerr.ErrDataCorrupted) {
				t.Fatalf("Decode failed with no mark of corrupted data: %v", err)
			}
			return
		}
		fuzzcheck.SameBytes(t, "manifest", b, s.Encode())
	})
}
