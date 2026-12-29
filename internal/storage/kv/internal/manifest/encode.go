package manifest

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"time"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/block"
)

// FormatVersion is the format version of the manifests that this build
// writes, and the newest that it reads.
const FormatVersion = 1

// mark is the first bytes of every manifest.
const mark = "OSMIAMNF"

const (
	// prefixSize is the size of the mark and the format version.
	prefixSize = len(mark) + 4
	// headerSize is the size of the fixed part of the header.
	headerSize = prefixSize + 4
	// checksumSize is the size of the checksum at the end.
	checksumSize = 4
	// timeSize is the size of a time: a flag byte and 8 bytes.
	timeSize = 1 + 8
	// hiddenSize is the size of a Hidden estimate: a flag byte and 8 bytes.
	hiddenSize = 1 + 8
	// timelineIDSize is the size of a cumulative-uptime timeline ID in bytes.
	timelineIDSize = len(base.TimelineID{})
	// dataFileFixedSize is the fixed head of a data file record before its
	// key ranges and extension.
	dataFileFixedSize = sha256.Size + 8 + 4 + 4*8 + timeSize
	// keyRangeSize is the size of a key range with two empty bounds.
	keyRangeSize = 4 + 1 + 4
	// dataFileSize is the smallest size of a data file record: one empty key
	// range and no extension.
	dataFileSize = dataFileFixedSize + 4 + keyRangeSize + 4
	// sliceSize is the size of a slice with two empty keys.
	sliceSize = 4 + 4 + 1 + 4
	// runSize is the size of the smallest run: one data file, one slice.
	runSize = 4 + dataFileSize + 4 + sliceSize
	// valueFileSize is the size of the record of a value file with two
	// empty keys and no extension.
	valueFileSize = 8 + sha256.Size + 8 + 4 + 3*8 + 4 + 4 + timeSize + 4
)

var le = binary.LittleEndian

// Encode returns the manifest of the state. Decode of it returns the same
// state.
func (s *State) Encode() []byte {
	b := make([]byte, 0, s.EncodedSize())
	b = append(b, mark...)
	b = le.AppendUint32(b, FormatVersion)
	b = appendTimelineExt(b, s.timeline, s.ext)
	b = le.AppendUint64(b, s.gen)
	b = le.AppendUint64(b, uint64(s.nextValueFileID))
	b = appendTime(b, s.newest)
	b = appendFlagged(b, s.applied)
	for _, l := range s.levels {
		b = le.AppendUint32(b, uint32(len(l.runs)))
		for _, r := range l.runs {
			b = appendRun(b, r)
		}
		b = appendFlagged(b, l.pos.key)
	}
	b = le.AppendUint32(b, uint32(len(s.valueFiles)))
	for i := range s.valueFiles {
		b = appendValueFile(b, &s.valueFiles[i])
	}
	return le.AppendUint32(b, block.Checksum(b))
}

// EncodedSize returns the exact byte length of Encode.
func (s *State) EncodedSize() int {
	applied, _ := s.applied.Get()
	n := headerSize + timelineExtSize(s.timeline, s.ext) - 4 + 8 + 8 + timeSize + 1 + 4 + len(applied) + 4 + checksumSize
	for _, l := range s.levels {
		posKey, _ := l.pos.key.Get()
		n += 4 + 1 + 4 + len(posKey)
		for _, r := range l.runs {
			n += 4 + 4
			for i := range r.files {
				n += dataFileFixedSize + keyRangesSize(r.files[i].KeyRanges) + dataFileExtSize(r.files[i].Verified, r.files[i].Hidden, r.files[i].ext)
			}
			for _, sl := range r.slices {
				upper, _ := sl.Range.Upper.Key()
				n += sliceSize + len(sl.Range.Lower) + len(upper)
			}
		}
	}
	for i := range s.valueFiles {
		f := &s.valueFiles[i]
		n += valueFileSize + len(f.Smallest) + len(f.Largest) + timeExtSize(f.Verified, f.ext) - 4
	}
	return n
}

// appendBytes appends the length of p in 4 bytes, and p.
func appendBytes(b, p []byte) []byte {
	return append(le.AppendUint32(b, uint32(len(p))), p...)
}

// appendFlagged appends a flag byte, 1 when v holds a value, and then its
// bytes as appendBytes does. The bytes are empty when v holds no value.
func appendFlagged(b []byte, v opt.Val[[]byte]) []byte {
	p, ok := v.Get()
	if !ok {
		return appendBytes(append(b, 0), nil)
	}
	return appendBytes(append(b, 1), p)
}

// appendTime appends a flag byte, 1 when t is not the zero time, and the
// nanoseconds of t since the Unix epoch, 0 for the zero time.
func appendTime(b []byte, t time.Time) []byte {
	if t.IsZero() {
		return le.AppendUint64(append(b, 0), 0)
	}
	return le.AppendUint64(append(b, 1), uint64(t.UnixNano()))
}

func appendRun(b []byte, r *Run) []byte {
	b = le.AppendUint32(b, uint32(len(r.files)))
	for i := range r.files {
		b = appendDataFile(b, &r.files[i])
	}
	b = le.AppendUint32(b, uint32(len(r.slices)))
	for _, s := range r.slices {
		// check found the file of each slice.
		i, _ := r.index(s.File)
		b = le.AppendUint32(b, uint32(i))
		b = appendBytes(b, s.Range.Lower)
		upper, ok := s.Range.Upper.Key()
		var v opt.Val[[]byte]
		if ok {
			v = opt.Some(upper)
		}
		b = appendFlagged(b, v)
	}
	return b
}

func appendOptUint64(b []byte, v opt.Val[uint64]) []byte {
	n, ok := v.Get()
	if !ok {
		return le.AppendUint64(append(b, 0), 0)
	}
	return le.AppendUint64(append(b, 1), n)
}

func dataFileExtLen(hidden opt.Val[uint64], ext []byte) int {
	if !hidden.IsSome() && len(ext) == 0 {
		return timeSize
	}
	return timeSize + hiddenSize + len(ext)
}

func dataFileExtSize(v opt.Val[time.Time], hidden opt.Val[uint64], ext []byte) int {
	if !v.IsSome() {
		return 4
	}
	return 4 + dataFileExtLen(hidden, ext)
}

func appendDataFileExt(b []byte, v opt.Val[time.Time], hidden opt.Val[uint64], ext []byte) []byte {
	t, ok := v.Get()
	if !ok {
		return appendBytes(b, nil)
	}
	b = le.AppendUint32(b, uint32(dataFileExtLen(hidden, ext)))
	b = appendTime(b, t)
	if !hidden.IsSome() && len(ext) == 0 {
		return b
	}
	b = appendOptUint64(b, hidden)
	return append(b, ext...)
}

func appendTimeExt(b []byte, v opt.Val[time.Time], ext []byte) []byte {
	t, ok := v.Get()
	if !ok {
		return appendBytes(b, nil)
	}
	b = le.AppendUint32(b, uint32(timeSize+len(ext)))
	b = appendTime(b, t)
	return append(b, ext...)
}

func timeExtSize(v opt.Val[time.Time], ext []byte) int {
	if !v.IsSome() {
		return 4
	}
	return 4 + timeSize + len(ext)
}

func appendTimelineExt(b []byte, id opt.Val[base.TimelineID], ext []byte) []byte {
	tid, ok := id.Get()
	if !ok {
		return appendBytes(b, nil)
	}
	b = le.AppendUint32(b, uint32(timelineIDSize+len(ext)))
	b = append(b, tid[:]...)
	return append(b, ext...)
}

func timelineExtSize(id opt.Val[base.TimelineID], ext []byte) int {
	if !id.IsSome() {
		return 4
	}
	return 4 + timelineIDSize + len(ext)
}

func keyRangesSize(ranges []base.Range) int {
	n := 4
	for _, rg := range ranges {
		upper, _ := rg.Upper.Key()
		n += keyRangeSize + len(rg.Lower) + len(upper)
	}
	return n
}

func appendKeyRanges(b []byte, ranges []base.Range) []byte {
	b = le.AppendUint32(b, uint32(len(ranges)))
	for _, rg := range ranges {
		b = appendBytes(b, rg.Lower)
		upper, ok := rg.Upper.Key()
		var v opt.Val[[]byte]
		if ok {
			v = opt.Some(upper)
		}
		b = appendFlagged(b, v)
	}
	return b
}

func appendDataFile(b []byte, f *DataFile) []byte {
	sum := f.Name.Sum()
	b = append(b, sum[:]...)
	b = le.AppendUint64(b, f.Size)
	b = le.AppendUint32(b, f.TailChecksum)
	b = le.AppendUint64(b, f.Items)
	b = le.AppendUint64(b, f.DeleteMarks)
	b = le.AppendUint64(b, f.ValueRefs)
	b = le.AppendUint64(b, f.RawBytes)
	b = appendTime(b, f.RangeDeleted)
	b = appendKeyRanges(b, f.KeyRanges)
	return appendDataFileExt(b, f.Verified, f.Hidden, f.ext)
}

func appendValueFile(b []byte, f *ValueFile) []byte {
	b = le.AppendUint64(b, uint64(f.ID))
	sum := f.Name.Sum()
	b = append(b, sum[:]...)
	b = le.AppendUint64(b, f.Size)
	b = le.AppendUint32(b, f.TailChecksum)
	b = le.AppendUint64(b, f.Values)
	b = le.AppendUint64(b, f.ValueBytes)
	b = le.AppendUint64(b, f.ReferencedBytes)
	b = appendBytes(b, f.Smallest)
	b = appendBytes(b, f.Largest)
	b = appendTime(b, f.RangeDeleted)
	return appendTimeExt(b, f.Verified, f.ext)
}

// Decode returns the state of the manifest b. It checks the mark and the
// format version first, then the checksum, and then each part. The error has
// the mark diskerr.ErrDataCorrupted. The state points into b, so the caller
// must not change b.
func Decode(b []byte) (*State, error) {
	if len(b) < prefixSize {
		return nil, corrupted("the manifest has %d bytes, fewer than the %d bytes of its mark and its format version", len(b), prefixSize)
	}
	if string(b[:len(mark)]) != mark {
		return nil, corrupted("the manifest does not start with the mark of a manifest")
	}
	switch v := le.Uint32(b[len(mark):]); {
	case v > FormatVersion:
		return nil, corrupted("the manifest has the format version %d, and this build reads the format versions up to %d", v, FormatVersion)
	case v == 0:
		return nil, corrupted("the manifest has the format version 0, and the format versions start at 1")
	}
	if len(b) < headerSize+checksumSize {
		return nil, corrupted("the manifest has %d bytes, fewer than the %d bytes of its header and its checksum", len(b), headerSize+checksumSize)
	}
	body := b[:len(b)-checksumSize]
	if err := block.Verify(body, le.Uint32(b[len(body):]), "manifest"); err != nil {
		return nil, err
	}
	s, err := decodeBody(body)
	if err != nil {
		return nil, err
	}
	return s, nil
}

// decodeBody decodes the manifest body, which has a good checksum.
func decodeBody(body []byte) (*State, error) {
	r := reader{b: body, off: uint64(prefixSize)}
	s := &State{}
	s.timeline, s.ext = r.timelineExt()
	s.gen = r.u64()
	s.nextValueFileID = base.ValueFileID(r.u64())
	s.newest = r.time()
	s.applied = r.flagged()
	for lv := range s.levels {
		n := r.count(runSize)
		if n > 0 {
			s.levels[lv].runs = make([]*Run, 0, n)
		}
		for i := range n {
			run := r.run()
			if r.err != nil {
				return nil, fmt.Errorf("the run %d of the level %d: %w", i, lv, r.err)
			}
			if err := run.check(); err != nil {
				return nil, corrupted("the run %d of the level %d: %w", i, lv, err)
			}
			s.levels[lv].runs = append(s.levels[lv].runs, run)
		}
		s.levels[lv].pos = Position{key: r.flagged()}
	}
	if n := r.count(valueFileSize); n > 0 {
		s.valueFiles = make([]ValueFile, n)
		for i := range s.valueFiles {
			r.valueFile(&s.valueFiles[i])
		}
	}
	if r.err != nil {
		return nil, r.err
	}
	if r.off != uint64(len(body)) {
		return nil, corrupted("the manifest has %d bytes before its checksum, and its parts end at %d", len(body), r.off)
	}
	if err := s.check(); err != nil {
		return nil, corrupted("%w", err)
	}
	return s, nil
}

// reader reads the parts of a manifest in order. After the first error, it
// reads nothing, and each read returns the zero value.
type reader struct {
	b   []byte
	off uint64
	err error
}

// take returns the next n bytes, or nil after the end of the body.
func (r *reader) take(n uint64) []byte {
	if r.err != nil {
		return nil
	}
	if n > uint64(len(r.b))-r.off {
		r.err = corrupted("the manifest has %d bytes before its checksum, and a part needs %d bytes at the offset %d", len(r.b), n, r.off)
		return nil
	}
	b := r.b[r.off : r.off+n : r.off+n]
	r.off += n
	return b
}

func (r *reader) u8() byte {
	if b := r.take(1); b != nil {
		return b[0]
	}
	return 0
}

func (r *reader) u32() uint32 {
	if b := r.take(4); b != nil {
		return le.Uint32(b)
	}
	return 0
}

func (r *reader) u64() uint64 {
	if b := r.take(8); b != nil {
		return le.Uint64(b)
	}
	return 0
}

// fail records the error of the part at the offset at, unless there is one.
func (r *reader) fail(at uint64, format string, args ...any) {
	if r.err == nil {
		r.err = corrupted("at the offset %d of the manifest, %s", at, fmt.Sprintf(format, args...))
	}
}

// count reads a count of parts whose smallest size is min, and checks that
// the bytes left can hold them, so that a damaged count does not make a
// decoder allocate more than its input.
func (r *reader) count(min uint64) int {
	at := r.off
	n := uint64(r.u32())
	if r.err == nil && n > (uint64(len(r.b))-r.off)/min {
		r.fail(at, "a count of %d parts of %d bytes or more is more than the %d bytes left", n, min, uint64(len(r.b))-r.off)
		return 0
	}
	return int(n)
}

// bytes reads a length in 4 bytes, and the bytes of that length.
func (r *reader) bytes() []byte { return r.take(uint64(r.u32())) }

// flag reads a flag byte, which is 0 or 1.
func (r *reader) flag() bool {
	at := r.off
	switch r.u8() {
	case 0:
		return false
	case 1:
		return true
	}
	r.fail(at, "a flag byte is not 0 or 1")
	return false
}

// flagged reads what appendFlagged appends. It returns opt.None when the flag
// is 0.
func (r *reader) flagged() opt.Val[[]byte] {
	ok := r.flag()
	at := r.off
	p := r.bytes()
	if !ok {
		if len(p) != 0 {
			r.fail(at, "a part that is not set has %d bytes", len(p))
		}
		return opt.None[[]byte]()
	}
	return opt.Some(p)
}

// time reads what appendTime appends.
func (r *reader) time() time.Time {
	ok := r.flag()
	at := r.off
	n := r.u64()
	if !ok {
		if n != 0 {
			r.fail(at, "a time that is not set is not 0")
		}
		return time.Time{}
	}
	return time.Unix(0, int64(n)).UTC()
}

// sum reads the SHA-256 of a file.
func (r *reader) sum() [sha256.Size]byte {
	var s [sha256.Size]byte
	copy(s[:], r.take(sha256.Size))
	return s
}

// run reads a run. The caller checks it.
func (r *reader) run() *Run {
	run := &Run{}
	if n := r.count(dataFileSize); n > 0 {
		run.files = make([]DataFile, n)
		for i := range run.files {
			r.dataFile(&run.files[i])
		}
	}
	if n := r.count(sliceSize); n > 0 {
		run.slices = make([]base.Slice, n)
		for i := range run.slices {
			at := r.off
			j := uint64(r.u32())
			lower := r.bytes()
			upperVal := r.flagged()
			if r.err != nil {
				return nil
			}
			if j >= uint64(len(run.files)) {
				r.fail(at, "a slice shows the data file %d of a run of %d data files", j, len(run.files))
				return nil
			}
			u := base.NoUpper()
			if upper, ok := upperVal.Get(); ok {
				u = base.UpperAt(upper)
			}
			run.slices[i] = base.Slice{File: run.files[j].Name, Range: base.Range{Lower: lower, Upper: u}}
		}
	}
	return run
}

func (r *reader) keyRanges() []base.Range {
	at := r.off
	n := r.count(keyRangeSize)
	if r.err != nil {
		return nil
	}
	if n == 0 {
		r.fail(at, "a data file has no key range")
		return nil
	}
	if n > MaxDataFileKeyRanges {
		r.fail(at, "a data file has %d key ranges, more than the limit %d", n, MaxDataFileKeyRanges)
		return nil
	}
	out := make([]base.Range, n)
	for i := range out {
		lat := r.off
		lower := r.bytes()
		if r.err != nil {
			return nil
		}
		if len(lower) > MaxDataFileKeyRangeBound {
			r.fail(lat, "the lower bound of key range %d has %d bytes, more than the limit %d", i, len(lower), MaxDataFileKeyRangeBound)
			return nil
		}
		uat := r.off
		upperVal := r.flagged()
		if r.err != nil {
			return nil
		}
		u := base.NoUpper()
		if upper, ok := upperVal.Get(); ok {
			if len(upper) > MaxDataFileKeyRangeBound {
				r.fail(uat, "the upper bound of key range %d has %d bytes, more than the limit %d", i, len(upper), MaxDataFileKeyRangeBound)
				return nil
			}
			u = base.UpperAt(upper)
		}
		out[i] = base.Range{Lower: lower, Upper: u}
	}
	return out
}

func (r *reader) dataFile(f *DataFile) {
	f.Name = base.NewFileName(base.DataFile, r.sum())
	f.Size = r.u64()
	f.TailChecksum = r.u32()
	f.Items = r.u64()
	f.DeleteMarks = r.u64()
	f.ValueRefs = r.u64()
	f.RawBytes = r.u64()
	f.RangeDeleted = r.time()
	f.KeyRanges = r.keyRanges()
	f.Verified, f.Hidden, f.ext = r.dataFileExt()
}

func (r *reader) valueFile(f *ValueFile) {
	f.ID = base.ValueFileID(r.u64())
	f.Name = base.NewFileName(base.ValueFile, r.sum())
	f.Size = r.u64()
	f.TailChecksum = r.u32()
	f.Values = r.u64()
	f.ValueBytes = r.u64()
	f.ReferencedBytes = r.u64()
	f.Smallest = r.bytes()
	f.Largest = r.bytes()
	f.RangeDeleted = r.time()
	f.Verified, f.ext = r.timeExt()
}

func (r *reader) timelineExt() (opt.Val[base.TimelineID], []byte) {
	at := r.off
	p := r.bytes()
	if r.err != nil || len(p) == 0 {
		return opt.None[base.TimelineID](), nil
	}
	if len(p) < timelineIDSize {
		r.fail(at, "the manifest extension has %d bytes, fewer than the %d bytes of a timeline ID", len(p), timelineIDSize)
		return opt.None[base.TimelineID](), nil
	}
	var id base.TimelineID
	copy(id[:], p[:timelineIDSize])
	var rest []byte
	if len(p) > timelineIDSize {
		rest = p[timelineIDSize:]
	}
	return opt.Some(id), rest
}

func (r *reader) parseTimeExt(at uint64, p []byte) (opt.Val[time.Time], []byte, bool) {
	if len(p) < timeSize {
		r.fail(at, "a file record extension has %d bytes, fewer than the %d bytes of a verified time", len(p), timeSize)
		return opt.None[time.Time](), nil, false
	}
	flag := p[0]
	n := le.Uint64(p[1:timeSize])
	var t time.Time
	switch flag {
	case 0:
		if n != 0 {
			r.fail(at, "a verified time that is not set is not 0")
			return opt.None[time.Time](), nil, false
		}
	case 1:
		t = time.Unix(0, int64(n)).UTC()
	default:
		r.fail(at, "a verified time flag byte is not 0 or 1")
		return opt.None[time.Time](), nil, false
	}
	var rest []byte
	if len(p) > timeSize {
		rest = p[timeSize:]
	}
	return opt.Some(t), rest, true
}

func (r *reader) timeExt() (opt.Val[time.Time], []byte) {
	at := r.off
	p := r.bytes()
	if r.err != nil || len(p) == 0 {
		return opt.None[time.Time](), nil
	}
	v, rest, ok := r.parseTimeExt(at, p)
	if !ok {
		return opt.None[time.Time](), nil
	}
	return v, rest
}

func (r *reader) dataFileExt() (opt.Val[time.Time], opt.Val[uint64], []byte) {
	at := r.off
	p := r.bytes()
	if r.err != nil || len(p) == 0 {
		return opt.None[time.Time](), opt.None[uint64](), nil
	}
	v, rest, ok := r.parseTimeExt(at, p)
	if !ok || len(rest) == 0 {
		return v, opt.None[uint64](), nil
	}
	if len(rest) < hiddenSize {
		r.fail(at, "a data file extension has %d bytes, fewer than the %d bytes of a verified time and a hidden byte estimate", len(p), timeSize+hiddenSize)
		return opt.None[time.Time](), opt.None[uint64](), nil
	}
	var hidden opt.Val[uint64]
	flag := rest[0]
	n := le.Uint64(rest[1:hiddenSize])
	switch flag {
	case 0:
		if n != 0 {
			r.fail(at, "a hidden byte estimate that is not set is not 0")
			return opt.None[time.Time](), opt.None[uint64](), nil
		}
		if len(rest) == hiddenSize {
			r.fail(at, "a hidden byte estimate that is not set has no trailing extension bytes")
			return opt.None[time.Time](), opt.None[uint64](), nil
		}
	case 1:
		hidden = opt.Some(n)
	default:
		r.fail(at, "a hidden byte estimate flag byte is not 0 or 1")
		return opt.None[time.Time](), opt.None[uint64](), nil
	}
	var ext []byte
	if len(rest) > hiddenSize {
		ext = rest[hiddenSize:]
	}
	return v, hidden, ext
}

// corrupted returns an error with the mark of corrupted data.
func corrupted(format string, args ...any) error {
	return diskerr.Corrupted(fmt.Errorf(format, args...))
}
