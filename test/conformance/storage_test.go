package conformance

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	dto "github.com/prometheus/client_model/go"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

// The tests in this file check the storage engine of the Table / State layer
// from outside the server: the bytes of a dropped table, and the metrics of
// the engine. The server runs the test-only build with a data directory and
// the small thresholds, so that the rows reach the files of the engine. A
// test moves the clock of the operating system, as the server reads it,
// through the control connection.

// The rows of the check of a dropped table: dropBatches batches, each of
// which inserts dropRowsPerBatch rows into each of two tables, each with a
// body of dropBodyBytes random letters. A body is under the threshold of a
// large value with the small thresholds, so it stays in the data files, as
// the bytes of its row.
const (
	dropBatches      = 24
	dropRowsPerBatch = 8
	dropBodyBytes    = 200
)

// rewriteUrgentAge is the age of the time of a range deletion at which the
// storage engine rewrites a file that holds deleted data before it merges.
// It is under the limit of the time for which deleted data stays in the data
// directory, which is 24 hours.
const rewriteUrgentAge = 20 * time.Hour

// oldVersionUrgentAge is the age of Verified at which the storage engine
// urgently rewrites a file to drop shadowed older versions within 168 hours.
const oldVersionUrgentAge = 160 * time.Hour

const (
	sceneKVOldVersionRewritten       = "kv_old_version_rewritten"
	defectKVRewriteKeepsShadowedItem = "kv_rewrite_keeps_shadowed_item"
)

// storageServer is a server of the checks of the storage engine, with its
// control connection.
type storageServer struct {
	s       *osmiaServer
	cl      *client
	control func(req string)
	ask     func(req string) map[string]any
}

// startStorageServer starts the test-only build on the data directory dir,
// with the small thresholds and the defect switches defects, and stops the
// clock of the operating system, as the server reads it, at clockStart.
func startStorageServer(t *testing.T, dir string, defects ...string) *storageServer {
	t.Helper()
	recordServerConfig(t, configSingleNode)
	p, ask := startAsked(t, []string{"--listen", listenAnyPort, "--data-dir", dir})
	control := func(req string) { ask(req) }
	control(`{"op":"threshold","on":true}`)
	for _, d := range defects {
		control(`{"op":"defect","name":"` + d + `","on":true}`)
	}
	control(`{"op":"clock","name":"` + faultOSClock + `","set":"` + clockStart + `"}`)
	control(`{"op":"resume"}`)
	s := awaitServer(t, p)
	return &storageServer{s: s, cl: newClient(t, s, entryGRPC), control: control, ask: ask}
}

func (r *storageServer) scene(t *testing.T, name string) float64 {
	t.Helper()
	n, ok := r.ask(`{"op":"scene","name":"` + name + `"}`)["count"].(float64)
	if !ok {
		t.Fatalf("the scene request for %s got no count", name)
	}
	return n
}

// advance moves the clock of the server forward by d.
func (r *storageServer) advance(d time.Duration) {
	r.control(`{"op":"clock","name":"` + faultOSClock + `","advance":"` + d.String() + `"}`)
}

// stopped stops the server with SIGTERM, and fails the test unless it exits
// with 0.
func (r *storageServer) stopped(t *testing.T) {
	t.Helper()
	if code := r.s.stop(t); code != 0 {
		t.Fatalf("osmia exited with %d after SIGTERM, want 0", code)
	}
}

// storageRoot names one of the five on-disk storage roots in a data directory.
type storageRoot string

const (
	rootWAL      storageRoot = "wal"
	rootRefKV    storageRoot = "ref_kv"
	rootKV       storageRoot = "shards/*/kv"
	rootStreams  storageRoot = "shards/*/streams"
	rootColumnar storageRoot = "shards/*/columnar"

	// scanChunkBytes is the fixed read/decode chunk size used by the streaming
	// scanner so multi-hundred-MiB scans keep runner RSS flat.
	scanChunkBytes     = 1 << 20
	zstdHeaderMaxBytes = 18
	// maxZstdDecodedBytes bounds a single decoded .cpart column chunk (RowGroup
	// rows of max-width keys plus framing).
	maxZstdDecodedBytes = 36 << 20

	cpartFormatVersion = 1
	cpartHeaderFixed   = 8 + 4 + 8 + 4
	cpartHeaderColumn  = 9
	cpartFooterSize    = 32
	cpartColumnsMax    = 1024
	cpartSysChunks     = 3
	cpartSpanFixed     = 2 + 4 + 4 + 8 + 8
	cpartZoneFixed     = 1 + 4 + 4 + 1 + 1
	cpartMaxDirBytes   = 64 << 20
	cpartCRCBufBytes   = 32 << 10
	cpartKindString    = 7
)

var (
	cpartMagic    = [8]byte{'O', 'S', 'M', 'C', 'P', 'A', 'R', '1'}
	cpartCRCTable = crc32.MakeTable(crc32.Castagnoli)
)

var allStorageRoots = []storageRoot{
	rootWAL,
	rootRefKV,
	rootKV,
	rootStreams,
	rootColumnar,
}

// storageFile locates one regular file under one of the five storage roots.
type storageFile struct {
	root storageRoot
	path string
}

// storageLayerFiles enumerates regular files across all five on-disk storage
// roots (wal/, ref_kv/, shards/*/kv/, shards/*/streams/, shards/*/columnar/)
// without reading file contents. When allowVanished is true, files and
// directories removed concurrently (fs.ErrNotExist) are skipped; when false,
// only an absent top-level root directory is skipped and any error on a
// discovered entry fails the test.
func storageLayerFiles(t *testing.T, dir string, allowVanished bool) []storageFile {
	t.Helper()
	files, err := storageLayerFilesErr(dir, allowVanished)
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func storageLayerFilesErr(dir string, allowVanished bool) ([]storageFile, error) {
	type rootEntry struct {
		root storageRoot
		path string
	}
	roots := []rootEntry{
		{root: rootWAL, path: filepath.Join(dir, walDir)},
		{root: rootRefKV, path: filepath.Join(dir, "ref_kv")},
	}
	shardsPath := filepath.Join(dir, shardsDir)
	entries, err := os.ReadDir(shardsPath)
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("read shards dir %s: %w", shardsPath, err)
		}
	} else {
		for _, ent := range entries {
			if !ent.IsDir() {
				continue
			}
			base := filepath.Join(shardsPath, ent.Name())
			roots = append(roots,
				rootEntry{root: rootKV, path: filepath.Join(base, "kv")},
				rootEntry{root: rootStreams, path: filepath.Join(base, "streams")},
				rootEntry{root: rootColumnar, path: filepath.Join(base, "columnar")},
			)
		}
	}
	var out []storageFile
	for _, r := range roots {
		err := filepath.WalkDir(r.path, func(path string, d fs.DirEntry, werr error) error {
			if werr != nil {
				if errors.Is(werr, fs.ErrNotExist) && (allowVanished || path == r.path) {
					return nil
				}
				return werr
			}
			if d.IsDir() {
				return nil
			}
			out = append(out, storageFile{root: r.root, path: path})
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("walk storage root %s (%s): %w", r.root, r.path, err)
		}
	}
	slices.SortFunc(out, func(a, b storageFile) int {
		if c := strings.Compare(string(a.root), string(b.root)); c != 0 {
			return c
		}
		return strings.Compare(a.path, b.path)
	})
	return out, nil
}

// canaryScanResult summarizes hits found by scanStorageRoots, grouped by root
// and by marker index.
type canaryScanResult struct {
	filesByRoot   map[storageRoot][]string
	markersByRoot map[storageRoot]map[int]struct{}
	totalFiles    int
	totalBytes    int64
}

func (r canaryScanResult) hitFiles(root storageRoot) []string {
	return r.filesByRoot[root]
}

func (r canaryScanResult) allHitFiles() []string {
	var out []string
	for _, root := range allStorageRoots {
		out = append(out, r.filesByRoot[root]...)
	}
	slices.Sort(out)
	return out
}

func (r canaryScanResult) foundMarkerCount(root storageRoot) int {
	return len(r.markersByRoot[root])
}

// byteMatcher matches a set of non-empty byte markers in a single pass using a
// 2-byte prefix bitset and buckets, keeping multi-hundred-marker streaming
// scans fast.
type byteMatcher struct {
	markers    [][]byte
	prefixBits [1024]uint64
	buckets    map[uint16][]int
	singleByte []int
	maxLen     int
}

func newByteMatcher(markers [][]byte) (*byteMatcher, error) {
	m := &byteMatcher{
		markers: markers,
		buckets: make(map[uint16][]int, len(markers)),
	}
	for i, mk := range markers {
		if len(mk) == 0 {
			return nil, fmt.Errorf("canary marker %d is empty", i)
		}
		if len(mk) > m.maxLen {
			m.maxLen = len(mk)
		}
		if len(mk) == 1 {
			m.singleByte = append(m.singleByte, i)
			continue
		}
		k := uint16(mk[0])<<8 | uint16(mk[1])
		m.prefixBits[k>>6] |= uint64(1) << (k & 63)
		m.buckets[k] = append(m.buckets[k], i)
	}
	return m, nil
}

func (m *byteMatcher) scan(window []byte, onHit func(idx int)) {
	for _, idx := range m.singleByte {
		if bytes.Contains(window, m.markers[idx]) {
			onHit(idx)
		}
	}
	if len(m.buckets) == 0 || len(window) < 2 {
		return
	}
	limit := len(window) - 1
	for i := range limit {
		k := uint16(window[i])<<8 | uint16(window[i+1])
		if m.prefixBits[k>>6]&(uint64(1)<<(k&63)) == 0 {
			continue
		}
		for _, idx := range m.buckets[k] {
			if bytes.HasPrefix(window[i:], m.markers[idx]) {
				onHit(idx)
			}
		}
	}
}

// scanStorageRoots streams every regular file across all five on-disk storage
// roots using fixed-size 1 MiB chunks with maxCanaryLen-1 trailing-byte
// overlap. For .cpart files under shards/*/columnar/, every zstd chunk frame
// listed in the file directory is checksum-verified and decoded in bounded
// 1 MiB streaming chunks to its exact recorded uncompressed byte count. When
// exts is non-empty, only files whose path ends with one of exts are scanned.
func scanStorageRoots(t *testing.T, dir string, allowVanished bool, markers [][]byte, exts ...string) canaryScanResult {
	t.Helper()
	res, err := scanStorageRootsErr(dir, allowVanished, markers, exts...)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func scanStorageRootsErr(dir string, allowVanished bool, markers [][]byte, exts ...string) (canaryScanResult, error) {
	res := canaryScanResult{
		filesByRoot:   make(map[storageRoot][]string, len(allStorageRoots)),
		markersByRoot: make(map[storageRoot]map[int]struct{}, len(allStorageRoots)),
	}
	if len(markers) == 0 {
		return res, nil
	}
	matcher, err := newByteMatcher(markers)
	if err != nil {
		return res, err
	}
	overlap := max(matcher.maxLen-1, 0)
	readBuf := make([]byte, scanChunkBytes+overlap)
	var (
		dec    *zstd.Decoder
		decBuf []byte
		crcBuf []byte
	)
	defer func() {
		if dec != nil {
			dec.Close()
		}
	}()

	files, err := storageLayerFilesErr(dir, allowVanished)
	if err != nil {
		return res, err
	}
	for _, sf := range files {
		if len(exts) > 0 && !slices.ContainsFunc(exts, func(ext string) bool { return strings.HasSuffix(sf.path, ext) }) {
			continue
		}
		isCpart := sf.root == rootColumnar && strings.HasSuffix(sf.path, ".cpart")
		if isCpart && dec == nil {
			dec, err = zstd.NewReader(nil,
				zstd.WithDecoderConcurrency(1),
				zstd.WithDecoderLowmem(true),
				zstd.WithDecoderMaxMemory(maxZstdDecodedBytes),
				zstd.WithDecoderMaxWindow(1<<26),
			)
			if err != nil {
				return res, fmt.Errorf("zstd.NewReader: %w", err)
			}
			decBuf = make([]byte, scanChunkBytes+overlap)
			crcBuf = make([]byte, cpartCRCBufBytes)
		}
		matched, size, ok, serr := scanStorageFileErr(sf.path, isCpart, allowVanished, overlap, readBuf, dec, decBuf, crcBuf, matcher, func(idx int) {
			set := res.markersByRoot[sf.root]
			if set == nil {
				set = make(map[int]struct{})
				res.markersByRoot[sf.root] = set
			}
			set[idx] = struct{}{}
		})
		if serr != nil {
			return res, serr
		}
		if !ok {
			continue
		}
		res.totalFiles++
		res.totalBytes += size
		if matched {
			res.filesByRoot[sf.root] = append(res.filesByRoot[sf.root], sf.path)
		}
	}
	return res, nil
}

func scanStorageFileErr(
	path string,
	isCpart bool,
	allowVanished bool,
	overlap int,
	readBuf []byte,
	dec *zstd.Decoder,
	decBuf []byte,
	crcBuf []byte,
	matcher *byteMatcher,
	record func(idx int),
) (matched bool, size int64, ok bool, err error) {
	f, err := os.Open(path)
	if err != nil {
		if allowVanished && errors.Is(err, fs.ErrNotExist) {
			return false, 0, false, nil
		}
		return false, 0, false, fmt.Errorf("open %s: %w", path, err)
	}
	defer func() {
		if cerr := f.Close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("close %s: %w", path, cerr))
		}
	}()
	fi, err := f.Stat()
	if err != nil {
		if allowVanished && errors.Is(err, fs.ErrNotExist) {
			return false, 0, false, nil
		}
		return false, 0, false, fmt.Errorf("stat %s: %w", path, err)
	}
	size = fi.Size()

	onHit := func(idx int) {
		matched = true
		record(idx)
	}
	carry := 0
	for {
		n, rerr := f.Read(readBuf[carry:])
		if n > 0 {
			window := readBuf[:carry+n]
			matcher.scan(window, onHit)
			if overlap > 0 {
				if len(window) >= overlap {
					copy(readBuf[:overlap], window[len(window)-overlap:])
					carry = overlap
				} else {
					carry = len(window)
				}
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			if allowVanished && errors.Is(rerr, fs.ErrNotExist) {
				return false, 0, false, nil
			}
			return false, 0, false, fmt.Errorf("read %s: %w", path, rerr)
		}
	}
	if isCpart {
		if ferr := scanCpartFrames(f, size, path, dec, decBuf, overlap, crcBuf, matcher, onHit); ferr != nil {
			if allowVanished && errors.Is(ferr, fs.ErrNotExist) {
				return false, 0, false, nil
			}
			return false, 0, false, ferr
		}
	}
	return matched, size, true, nil
}

type cpartChunkRef struct {
	off  uint64
	size uint32
	raw  uint32
}

type cpartDirReader struct {
	b   []byte
	err error
}

func (r *cpartDirReader) take(n int) []byte {
	if r.err != nil {
		return nil
	}
	if n < 0 || len(r.b) < n {
		r.err = errors.New("cpart directory ends early")
		return nil
	}
	out := r.b[:n:n]
	r.b = r.b[n:]
	return out
}

func (r *cpartDirReader) u8() uint8 {
	if b := r.take(1); b != nil {
		return b[0]
	}
	return 0
}

func (r *cpartDirReader) u16() uint16 {
	if b := r.take(2); b != nil {
		return binary.LittleEndian.Uint16(b)
	}
	return 0
}

func (r *cpartDirReader) u32() uint32 {
	if b := r.take(4); b != nil {
		return binary.LittleEndian.Uint32(b)
	}
	return 0
}

func (r *cpartDirReader) u64() uint64 {
	if b := r.take(8); b != nil {
		return binary.LittleEndian.Uint64(b)
	}
	return 0
}

func readExactAt(f *os.File, b []byte, off int64) error {
	n, err := f.ReadAt(b, off)
	if n == len(b) {
		return nil
	}
	if err == nil || errors.Is(err, io.EOF) {
		return fmt.Errorf("short read at %d: got %d of %d bytes", off, n, len(b))
	}
	return err
}

func readCpartChunks(f *os.File, fileSize int64, path string) ([]cpartChunkRef, error) {
	minSize := int64(cpartHeaderFixed + 4 + cpartFooterSize)
	if fileSize < minSize {
		return nil, fmt.Errorf("cpart %s size %d < minimum %d", path, fileSize, minSize)
	}
	var hdrFixed [cpartHeaderFixed]byte
	if err := readExactAt(f, hdrFixed[:], 0); err != nil {
		return nil, fmt.Errorf("cpart %s header prefix: %w", path, err)
	}
	if !bytes.Equal(hdrFixed[:8], cpartMagic[:]) {
		return nil, fmt.Errorf("cpart %s invalid header magic", path)
	}
	numCols := binary.LittleEndian.Uint32(hdrFixed[20:])
	if numCols > cpartColumnsMax {
		return nil, fmt.Errorf("cpart %s header columns %d > %d", path, numCols, cpartColumnsMax)
	}
	hsize := cpartHeaderFixed + cpartHeaderColumn*int(numCols) + 4
	if int64(hsize)+cpartFooterSize > fileSize {
		return nil, fmt.Errorf("cpart %s size %d < header %d + footer %d", path, fileSize, hsize, cpartFooterSize)
	}
	hdr := make([]byte, hsize)
	if err := readExactAt(f, hdr, 0); err != nil {
		return nil, fmt.Errorf("cpart %s header: %w", path, err)
	}
	if crc32.Checksum(hdr[:hsize-4], cpartCRCTable) != binary.LittleEndian.Uint32(hdr[hsize-4:]) {
		return nil, fmt.Errorf("cpart %s header checksum mismatch", path)
	}
	if v := binary.LittleEndian.Uint32(hdr[8:12]); v != cpartFormatVersion {
		return nil, fmt.Errorf("cpart %s unsupported format version %d", path, v)
	}

	var ftr [cpartFooterSize]byte
	if err := readExactAt(f, ftr[:], fileSize-cpartFooterSize); err != nil {
		return nil, fmt.Errorf("cpart %s footer: %w", path, err)
	}
	if !bytes.Equal(ftr[20:28], cpartMagic[:]) {
		return nil, fmt.Errorf("cpart %s invalid footer magic", path)
	}
	if crc32.Checksum(ftr[:28], cpartCRCTable) != binary.LittleEndian.Uint32(ftr[28:]) {
		return nil, fmt.Errorf("cpart %s footer checksum mismatch", path)
	}
	dirOff := binary.LittleEndian.Uint64(ftr[0:8])
	dirLen := binary.LittleEndian.Uint64(ftr[8:16])
	rowGroups := binary.LittleEndian.Uint32(ftr[16:20])
	end := uint64(fileSize) - cpartFooterSize
	if dirOff < uint64(hsize) || dirOff > end || dirLen != end-dirOff || dirLen < 4 || dirLen > cpartMaxDirBytes {
		return nil, fmt.Errorf("cpart %s invalid directory range off=%d len=%d fileSize=%d", path, dirOff, dirLen, fileSize)
	}
	if rowGroups == 0 {
		return nil, fmt.Errorf("cpart %s footer lists 0 row groups", path)
	}

	dir := make([]byte, dirLen)
	if err := readExactAt(f, dir, int64(dirOff)); err != nil {
		return nil, fmt.Errorf("cpart %s directory: %w", path, err)
	}
	body := dir[:len(dir)-4]
	if crc32.Checksum(body, cpartCRCTable) != binary.LittleEndian.Uint32(dir[len(dir)-4:]) {
		return nil, fmt.Errorf("cpart %s directory checksum mismatch", path)
	}
	chunksPerRG := cpartSysChunks + int(numCols)
	minRG := 8 + cpartSpanFixed + 16*chunksPerRG + cpartZoneFixed*int(numCols)
	if uint64(rowGroups)*uint64(minRG) > uint64(len(body)) {
		return nil, fmt.Errorf("cpart %s directory of %d bytes cannot hold %d row groups", path, len(body), rowGroups)
	}

	r := cpartDirReader{b: body}
	refs := make([]cpartChunkRef, 0, int(rowGroups)*chunksPerRG)
	next := uint64(hsize)
	for rg := range rowGroups {
		rows := r.u32()
		spans := r.u32()
		if r.err != nil {
			return nil, fmt.Errorf("cpart %s row group %d: %w", path, rg, r.err)
		}
		if rows == 0 || spans == 0 || spans > rows || uint64(spans)*cpartSpanFixed > uint64(len(r.b)) {
			return nil, fmt.Errorf("cpart %s row group %d invalid rows=%d spans=%d", path, rg, rows, spans)
		}
		for range spans {
			tlen := int(r.u16())
			r.take(tlen)
			r.take(24)
			if r.err != nil {
				return nil, fmt.Errorf("cpart %s row group %d span: %w", path, rg, r.err)
			}
		}
		for ci := range chunksPerRG {
			ref := cpartChunkRef{off: r.u64(), size: r.u32(), raw: r.u32()}
			if r.err != nil {
				return nil, fmt.Errorf("cpart %s row group %d chunk %d: %w", path, rg, ci, r.err)
			}
			if ref.off != next || ref.size <= 4 || uint64(ref.size) > dirOff-next || ref.raw > maxZstdDecodedBytes {
				return nil, fmt.Errorf("cpart %s row group %d chunk %d invalid off=%d size=%d raw=%d next=%d", path, rg, ci, ref.off, ref.size, ref.raw, next)
			}
			next += uint64(ref.size)
			refs = append(refs, ref)
		}
		for ci := range int(numCols) {
			r.take(9)
			minLen := int(r.u8())
			r.take(minLen)
			maxLen := int(r.u8())
			r.take(maxLen)
			if r.err != nil {
				return nil, fmt.Errorf("cpart %s row group %d zone %d: %w", path, rg, ci, r.err)
			}
		}
	}
	if len(r.b) != 0 {
		return nil, fmt.Errorf("cpart %s directory has %d trailing bytes", path, len(r.b))
	}
	if next != dirOff {
		return nil, fmt.Errorf("cpart %s chunks end at %d, directory starts at %d", path, next, dirOff)
	}
	return refs, nil
}

func scanCpartFrames(
	f *os.File,
	fileSize int64,
	path string,
	dec *zstd.Decoder,
	decBuf []byte,
	decOverlap int,
	crcBuf []byte,
	matcher *byteMatcher,
	onHit func(idx int),
) error {
	refs, err := readCpartChunks(f, fileSize, path)
	if err != nil {
		return err
	}
	for i, ref := range refs {
		if err := scanCpartChunk(f, path, i, ref, dec, decBuf, decOverlap, crcBuf, matcher, onHit); err != nil {
			return err
		}
	}
	return nil
}

func scanCpartChunk(
	f *os.File,
	path string,
	chunkIdx int,
	ref cpartChunkRef,
	dec *zstd.Decoder,
	decBuf []byte,
	decOverlap int,
	crcBuf []byte,
	matcher *byteMatcher,
	onHit func(idx int),
) error {
	frameLen := int64(ref.size - 4)
	crcHash := crc32.New(cpartCRCTable)
	if n, err := io.CopyBuffer(crcHash, io.NewSectionReader(f, int64(ref.off), frameLen), crcBuf); err != nil {
		return fmt.Errorf("cpart %s chunk %d crc read: %w", path, chunkIdx, err)
	} else if n != frameLen {
		return fmt.Errorf("cpart %s chunk %d short crc read: %d of %d", path, chunkIdx, n, frameLen)
	}
	var trailer [4]byte
	if err := readExactAt(f, trailer[:], int64(ref.off)+frameLen); err != nil {
		return fmt.Errorf("cpart %s chunk %d crc trailer: %w", path, chunkIdx, err)
	}
	if want := binary.LittleEndian.Uint32(trailer[:]); crcHash.Sum32() != want {
		return fmt.Errorf("cpart %s chunk %d checksum mismatch: got %#x want %#x", path, chunkIdx, crcHash.Sum32(), want)
	}

	var hdrBuf [zstdHeaderMaxBytes]byte
	hdrWant := min(len(hdrBuf), int(frameLen))
	if err := readExactAt(f, hdrBuf[:hdrWant], int64(ref.off)); err != nil {
		return fmt.Errorf("cpart %s chunk %d zstd header read: %w", path, chunkIdx, err)
	}
	if hdrWant < len(zstdMagic) {
		return fmt.Errorf("cpart %s chunk %d frame length %d shorter than zstd magic", path, chunkIdx, frameLen)
	}
	var h zstd.Header
	if err := h.Decode(hdrBuf[:hdrWant]); err != nil {
		return fmt.Errorf("cpart %s chunk %d zstd header decode: %w", path, chunkIdx, err)
	}
	if h.Skippable || h.DictionaryID != 0 {
		return fmt.Errorf("cpart %s chunk %d unsupported zstd frame (skippable=%t dict=%d)", path, chunkIdx, h.Skippable, h.DictionaryID)
	}
	if h.HasFCS && h.FrameContentSize != uint64(ref.raw) {
		return fmt.Errorf("cpart %s chunk %d zstd FCS %d != raw %d", path, chunkIdx, h.FrameContentSize, ref.raw)
	}

	if err := dec.Reset(io.NewSectionReader(f, int64(ref.off), frameLen)); err != nil {
		return fmt.Errorf("cpart %s chunk %d zstd reset: %w", path, chunkIdx, err)
	}
	var (
		carry    int
		produced uint64
	)
	for {
		n, rerr := io.ReadFull(dec, decBuf[carry:])
		if n > 0 {
			produced += uint64(n)
			if produced > uint64(ref.raw) {
				return fmt.Errorf("cpart %s chunk %d decoded bytes %d exceed raw %d", path, chunkIdx, produced, ref.raw)
			}
			window := decBuf[:carry+n]
			matcher.scan(window, onHit)
			if decOverlap > 0 {
				if len(window) >= decOverlap {
					copy(decBuf[:decOverlap], window[len(window)-decOverlap:])
					carry = decOverlap
				} else {
					carry = len(window)
				}
			}
		}
		if rerr == io.EOF || rerr == io.ErrUnexpectedEOF {
			break
		}
		if rerr != nil {
			return fmt.Errorf("cpart %s chunk %d zstd decode: %w", path, chunkIdx, rerr)
		}
	}
	if produced != uint64(ref.raw) {
		return fmt.Errorf("cpart %s chunk %d decoded %d bytes, want raw %d", path, chunkIdx, produced, ref.raw)
	}
	return nil
}

// writeTestCpart writes a minimal valid .cpart file containing one Row Group,
// three small system column chunks, and one user STRING column chunk encoded
// from payload. It returns the encoded user column zstd frame bytes.
func writeTestCpart(t *testing.T, path string, payload []byte) []byte {
	t.Helper()
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithEncoderCRC(false), zstd.WithEncoderLevel(zstd.SpeedBestCompression))
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	buf.Write(cpartMagic[:])
	buf.Write(binary.LittleEndian.AppendUint32(nil, cpartFormatVersion))
	buf.Write(binary.LittleEndian.AppendUint64(nil, 1))
	buf.Write(binary.LittleEndian.AppendUint32(nil, 1))
	buf.Write(binary.LittleEndian.AppendUint64(nil, 1))
	buf.WriteByte(cpartKindString)
	hdrCRC := crc32.Checksum(buf.Bytes(), cpartCRCTable)
	buf.Write(binary.LittleEndian.AppendUint32(nil, hdrCRC))

	sysRaw := []byte{0, 0, 0, 0, 0, 0, 0, 0}
	var refs [4]cpartChunkRef
	var userFrame []byte
	for i := range 4 {
		raw := sysRaw
		if i == 3 {
			raw = payload
		}
		frame := enc.EncodeAll(raw, nil)
		if i == 3 {
			userFrame = bytes.Clone(frame)
		}
		off := uint64(buf.Len())
		buf.Write(frame)
		buf.Write(binary.LittleEndian.AppendUint32(nil, crc32.Checksum(frame, cpartCRCTable)))
		refs[i] = cpartChunkRef{off: off, size: uint32(len(frame) + 4), raw: uint32(len(raw))}
	}
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}

	dirOff := uint64(buf.Len())
	var dir bytes.Buffer
	dir.Write(binary.LittleEndian.AppendUint32(nil, 1)) // rows
	dir.Write(binary.LittleEndian.AppendUint32(nil, 1)) // spans
	dir.Write(binary.LittleEndian.AppendUint16(nil, 1)) // tenant len
	dir.WriteByte('t')
	dir.Write(binary.LittleEndian.AppendUint32(nil, 0)) // start row
	dir.Write(binary.LittleEndian.AppendUint32(nil, 1)) // row count
	dir.Write(binary.LittleEndian.AppendUint64(nil, 1)) // min row ID
	dir.Write(binary.LittleEndian.AppendUint64(nil, 1)) // max row ID
	for _, ref := range refs {
		dir.Write(binary.LittleEndian.AppendUint64(nil, ref.off))
		dir.Write(binary.LittleEndian.AppendUint32(nil, ref.size))
		dir.Write(binary.LittleEndian.AppendUint32(nil, ref.raw))
	}
	// ZoneMap: flags=0, nulls=0, over=0, minLen=0, maxLen=0.
	dir.Write([]byte{0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0})
	dirCRC := crc32.Checksum(dir.Bytes(), cpartCRCTable)
	dir.Write(binary.LittleEndian.AppendUint32(nil, dirCRC))
	dirLen := uint64(dir.Len())
	buf.Write(dir.Bytes())

	var ftr bytes.Buffer
	ftr.Write(binary.LittleEndian.AppendUint64(nil, dirOff))
	ftr.Write(binary.LittleEndian.AppendUint64(nil, dirLen))
	ftr.Write(binary.LittleEndian.AppendUint32(nil, 1))
	ftr.Write(cpartMagic[:])
	ftrCRC := crc32.Checksum(ftr.Bytes(), cpartCRCTable)
	ftr.Write(binary.LittleEndian.AppendUint32(nil, ftrCRC))
	buf.Write(ftr.Bytes())

	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	return userFrame
}

// engineFiles returns the content of each file of the KV storage engine of
// the data directory dir, by its path.
func engineFiles(t *testing.T, dir string) map[string][]byte {
	t.Helper()
	out := map[string][]byte{}
	for _, sf := range storageLayerFiles(t, dir, false) {
		if sf.root != rootKV {
			continue
		}
		b, err := os.ReadFile(sf.path)
		if err != nil {
			t.Fatalf("read the files of the storage engine: %v", err)
		}
		out[sf.path] = b
	}
	return out
}

// space returns the bytes of the files.
func space(files map[string][]byte) int {
	n := 0
	for _, b := range files {
		n += len(b)
	}
	return n
}

// holding returns the paths of the files that hold one of bodies, in order.
func holding(files map[string][]byte, bodies []string) []string {
	var out []string
	for path, b := range files {
		for _, body := range bodies {
			if bytes.Contains(b, []byte(body)) {
				out = append(out, path)
				break
			}
		}
	}
	slices.Sort(out)
	return out
}

// dropCheck is the record of a check of a dropped table: what it measured,
// and the problems that it found.
type dropCheck struct {
	full, after int
	waiting     float64
	problems    []string
}

// checkDroppedTable inserts rows into the tables kept and gone of a new
// server, so that the data files hold rows of both, drops gone, and stops
// the server, which makes the drop durable. Then it starts the server again,
// moves its clock forward by rewriteUrgentAge, and waits until no file
// waits for the rewrite of deleted data. Then it stops the server, and
// reads every file of the storage engine. It returns
// the problems: a file that holds the bytes of a row of gone, no file that
// holds the bytes of a row of kept, and space that did not come back. The
// defect switches defects are on in the server of the drop.
func checkDroppedTable(t *testing.T, defects ...string) dropCheck {
	t.Helper()
	dir := t.TempDir()
	rnd := rand.New(rand.NewPCG(11, 0))
	one := startStorageServer(t, dir)
	one.cl.batch(t, sqlStep("CREATE TABLE kept (id INT64, body STRING, PRIMARY KEY (id))"), sqlStep("CREATE TABLE gone (id INT64, body STRING, PRIMARY KEY (id))"))
	var kept, gone []string
	for b := range dropBatches {
		var steps []*osmiav1.SqlStep
		for i := range dropRowsPerBatch {
			id := int64Value(int64(b*dropRowsPerBatch + i))
			k, g := randomLetters(rnd, dropBodyBytes), randomLetters(rnd, dropBodyBytes)
			kept, gone = append(kept, k), append(gone, g)
			steps = append(steps, sqlStep("INSERT INTO kept (id, body) VALUES ($p1, $p2)", id, stringValue(k)), sqlStep("INSERT INTO gone (id, body) VALUES ($p1, $p2)", id, stringValue(g)))
		}
		one.cl.batch(t, steps...)
		// The checkpoint and the merges run in the background. The next
		// batch waits for them, so each run gives the same data files, and
		// no merge of one is left to run after the drop.
		eventually(t, "the checkpoint of a batch and the merges after it", func() bool {
			fams := endpointsScrape(t, one.s)
			return endpointsGauge(t, fams, "osmia_checkpoint_pending_wal_bytes") < smallCheckpointAmount &&
				endpointsGauge(t, fams, "osmia_storage_merge_pending_bytes") == 0 &&
				endpointsGauge(t, fams, "osmia_storage_level0_runs") < 2
		})
	}
	one.stopped(t)
	var c dropCheck
	c.full = space(engineFiles(t, dir))

	two := startStorageServer(t, dir, defects...)
	// A merge after the drop would leave out the rows of gone, so the merges
	// that the checkpoint at the stop of one made due end before the drop.
	eventually(t, "the merges before the drop", func() bool {
		fams := endpointsScrape(t, two.s)
		return endpointsGauge(t, fams, "osmia_storage_merge_pending_bytes") == 0 &&
			endpointsGauge(t, fams, "osmia_storage_level0_runs") < 2
	})
	two.cl.batch(t, sqlStep("DROP TABLE gone"))
	two.stopped(t)

	// The open counts the age of the time of the drop from the start, so
	// the clock moves after the start.
	three := startStorageServer(t, dir)
	c.waiting = gauge(t, three.s, "osmia_storage_deleted_data_files")
	three.advance(rewriteUrgentAge + time.Second)
	// The engine rewrites each file whose deleted data is past the urgent
	// age, one after another, with no wait between them. /metrics ends the
	// wait when the rewrites end; a server that keeps such a file fails the
	// test at the limit of the time of the tests.
	for gauge(t, three.s, "osmia_storage_deleted_data_files") != 0 {
	}
	three.stopped(t)

	files := engineFiles(t, dir)
	c.after = space(files)
	if paths := holding(files, gone); len(paths) > 0 {
		c.problems = append(c.problems, fmt.Sprintf("after the drop and %s, the files %v of the storage engine hold the bytes of rows of the dropped table", rewriteUrgentAge+time.Second, paths))
	}
	if paths := holding(files, kept); len(paths) == 0 {
		c.problems = append(c.problems, "no file of the storage engine holds the bytes of a row of the kept table, so the check of the bytes reads nothing")
	}
	if goneBytes := dropBatches * dropRowsPerBatch * dropBodyBytes; c.after > c.full-goneBytes/2 {
		c.problems = append(c.problems, fmt.Sprintf("after the drop and the rewrites, the files of the storage engine use %d bytes, and %d bytes with the %d bytes of the bodies of the dropped table: want at most %d", c.after, c.full, goneBytes, c.full-goneBytes/2))
	}
	return c
}

// TestScaleTheDataOfADroppedTableLeavesEveryFileWithinTheLimit drops a table
// whose rows share the data files with the rows of another table, on a
// server with no other write. The drop takes each file that holds only rows
// of the dropped table out of the state, and narrows the other files. Within
// the limit of the data directory, the storage engine rewrites them: the
// space of the rows comes back, and no file holds the bytes of a deleted row
// (SE-8).
func TestScaleTheDataOfADroppedTableLeavesEveryFileWithinTheLimit(t *testing.T) {
	parallel(t)
	c := checkDroppedTable(t)
	if c.waiting == 0 {
		t.Errorf("after the drop, no file of the storage engine waits for the rewrite of deleted data, so the check rewrites nothing")
	}
	for _, p := range c.problems {
		t.Error(p)
	}
	t.Logf("the files use %d bytes with the rows of both tables, %d bytes after the drop and the rewrites, and %v files waited for the rewrite", c.full, c.after, c.waiting)
}

// TestTheCheckOfTheDroppedTableFindsAFlushThatRecordsNoDeletionTime runs the
// check of the dropped table with a defect of the flush: it records no time
// of a range deletion on a data file that the deletion narrows. No file
// waits for a rewrite, the narrowed files keep the rows of the dropped
// table, and the check reports their bytes.
func TestTheCheckOfTheDroppedTableFindsAFlushThatRecordsNoDeletionTime(t *testing.T) {
	parallel(t)
	c := checkDroppedTable(t, "flush_records_no_deletion_time")
	if !slices.ContainsFunc(c.problems, func(p string) bool { return strings.Contains(p, "hold the bytes of rows of the dropped table") }) {
		t.Errorf("with the defect, the check of the dropped table found %q, want the bytes of rows of the dropped table", c.problems)
	}
}

// storageMetrics are the metrics of the storage engine, each with the values
// of its label kind, or nil for a metric with no label.
var storageMetrics = map[string][]string{
	"osmia_storage_write_buffer_bytes":              nil,
	"osmia_storage_write_stall_seconds_total":       nil,
	"osmia_storage_write_buffer_range_deletions":    nil,
	"osmia_storage_level0_runs":                     nil,
	"osmia_storage_merge_pending_bytes":             nil,
	"osmia_storage_extra_slices":                    nil,
	"osmia_storage_manifest_bytes":                  nil,
	"osmia_storage_step_bytes_total":                {"flush", "level0_merge", "push_down", "data_file_rewrite", "value_file_rewrite"},
	"osmia_storage_pinned_bytes":                    {"memory", "disk"},
	"osmia_storage_cache_bytes":                     nil,
	"osmia_storage_open_files":                      nil,
	"osmia_storage_deleted_data_oldest_age_seconds": nil,
	"osmia_storage_unverified_oldest_age_seconds":   nil,
	"osmia_storage_deleted_data_files":              nil,
	"osmia_storage_value_garbage_bytes":             nil,
	"osmia_storage_files":                           {"data", "value"},
}

// The metrics of the storage engine show its state. After the inserts of a
// server with the small thresholds, the engine has flushed and merged: the
// files, the bytes of the steps of a flush and of a merge, the manifest, and
// the cache of the blocks are not 0. After a drop of a table whose rows share
// the files with another table, files wait for the rewrite of deleted data,
// and the oldest of them is as old as the time since the drop on the clock
// of the server. Every other metric of the engine has its series.
func TestTheMetricsOfTheStorageEngineShowItsState(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	r := startStorageServer(t, dir)
	rnd := rand.New(rand.NewPCG(13, 0))
	r.cl.batch(t, sqlStep("CREATE TABLE kept (id INT64, body STRING, PRIMARY KEY (id))"), sqlStep("CREATE TABLE gone (id INT64, body STRING, PRIMARY KEY (id))"))
	for b := range dropBatches {
		var steps []*osmiav1.SqlStep
		for i := range dropRowsPerBatch {
			id := int64Value(int64(b*dropRowsPerBatch + i))
			steps = append(steps, sqlStep("INSERT INTO kept (id, body) VALUES ($p1, $p2)", id, stringValue(randomLetters(rnd, dropBodyBytes))), sqlStep("INSERT INTO gone (id, body) VALUES ($p1, $p2)", id, stringValue(randomLetters(rnd, dropBodyBytes))))
		}
		r.cl.batch(t, steps...)
	}
	// The checkpoint and the merges run in the background. Wait for them to
	// finish before reading the metrics.
	eventually(t, "the checkpoint of the inserts and the merges after it", func() bool {
		fams := endpointsScrape(t, r.s)
		return endpointsGauge(t, fams, "osmia_checkpoint_pending_wal_bytes") < smallCheckpointAmount &&
			endpointsGauge(t, fams, "osmia_storage_merge_pending_bytes") == 0 &&
			endpointsGauge(t, fams, "osmia_storage_level0_runs") < 2
	})
	families := endpointsScrape(t, r.s)
	value := func(name, kind string) float64 {
		for _, m := range families[name].GetMetric() {
			if endpointsLabels(m)["kind"] != kind {
				continue
			}
			if g := m.GetGauge(); g != nil {
				return g.GetValue()
			}
			return m.GetCounter().GetValue()
		}
		t.Errorf("/metrics has no series of %s with the kind %q", name, kind)
		return 0
	}
	for name, kinds := range storageMetrics {
		if len(kinds) == 0 {
			kinds = []string{""}
		}
		if got := len(families[name].GetMetric()); got != len(kinds) {
			t.Errorf("/metrics has %d series of %s, want %d", got, name, len(kinds))
		}
		for _, kind := range kinds {
			value(name, kind)
		}
	}
	for _, m := range []struct{ name, kind string }{
		{"osmia_storage_files", "data"},
		{"osmia_storage_step_bytes_total", "flush"},
		{"osmia_storage_step_bytes_total", "level0_merge"},
		{"osmia_storage_manifest_bytes", ""},
		{"osmia_storage_cache_bytes", ""},
	} {
		if v := value(m.name, m.kind); v <= 0 {
			t.Errorf("after the inserts, %s with the kind %q is %v, want more than 0", m.name, m.kind, v)
		}
	}
	r.stopped(t)

	// A merge rewrites the files that a drop narrows, and leaves no deleted
	// data. So the drop comes after the merges of level 0 end: with one run
	// of level 0 left, no merge starts.
	two := startStorageServer(t, dir)
	eventually(t, "the merges before the drop", func() bool {
		families := endpointsScrape(t, two.s)
		return endpointsGauge(t, families, "osmia_storage_level0_runs") < 2 &&
			endpointsGauge(t, families, "osmia_storage_merge_pending_bytes") == 0
	})
	two.cl.batch(t, sqlStep("DROP TABLE gone"))
	two.stopped(t)

	again := startStorageServer(t, dir)
	const age = 3 * time.Hour
	again.advance(age)
	families = endpointsScrape(t, again.s)
	if got := endpointsGauge(t, families, "osmia_storage_deleted_data_files"); got <= 0 {
		t.Errorf("after the drop, osmia_storage_deleted_data_files is %v, want more than 0", got)
	}
	if got := endpointsGauge(t, families, "osmia_storage_deleted_data_oldest_age_seconds"); got < age.Seconds() || got > age.Seconds()+10 {
		t.Errorf("after the drop and %s on the clock of the server, osmia_storage_deleted_data_oldest_age_seconds is %v, want in [%v, %v]", age, got, age.Seconds(), age.Seconds()+10)
	}
}

func storageStepBytes(fams map[string]*dto.MetricFamily, kind string) float64 {
	for _, m := range fams["osmia_storage_step_bytes_total"].GetMetric() {
		if endpointsLabels(m)["kind"] == kind {
			return m.GetCounter().GetValue()
		}
	}
	return 0
}

// level0Settled waits until flushed holds, and then until a later scrape
// shows that osmia_storage_merge_pending_bytes is 0 and that the max
// osmia_storage_level0_runs across all stores is below 2. It returns one more
// scrape, taken after both. The metrics of one scrape are not of one moment,
// so each of the three reads is its own scrape: the second shows level 0 after
// what flushed saw, and the third has the step bytes of each merge that the
// second saw.
func level0Settled(t *testing.T, s *osmiaServer, timeout time.Duration, flushed func(map[string]*dto.MetricFamily) bool) (map[string]*dto.MetricFamily, bool) {
	t.Helper()
	var settled map[string]*dto.MetricFamily
	ok := procrunner.Until(timeout, func() bool {
		if !flushed(endpointsScrape(t, s)) {
			return false
		}
		fams := endpointsScrape(t, s)
		if endpointsGauge(t, fams, "osmia_storage_merge_pending_bytes") != 0 ||
			endpointsGauge(t, fams, "osmia_storage_level0_runs") >= 2 {
			return false
		}
		settled = endpointsScrape(t, s)
		return true
	})
	return settled, ok
}

// drainLevel0 flushes pad batches via insertPad until the summed
// osmia_storage_step_bytes_total{kind="level0_merge"} counter advanced since
// before the batch. After each batch it waits, with level0Settled, for the
// summed osmia_storage_step_bytes_total{kind="flush"} counter to advance and
// extraSettled to hold, and then for level 0 to settle. Callers open an idle
// server with no in-flight writes and level 0 settled. Other stores may keep
// one level-0 run, and the level0_merge advance is summed across all stores
// rather than identifying global directly.
func drainLevel0(t *testing.T, s *osmiaServer, label string, timeout time.Duration, insertPad func(attempt int), extraSettled func(map[string]*dto.MetricFamily) bool) {
	t.Helper()
	for attempt := range 4 {
		fams0 := endpointsScrape(t, s)
		flushBefore := storageStepBytes(fams0, "flush")
		mergeBefore := storageStepBytes(fams0, "level0_merge")
		insertPad(attempt)
		settled, ok := level0Settled(t, s, timeout, func(fams map[string]*dto.MetricFamily) bool {
			return storageStepBytes(fams, "flush") > flushBefore && extraSettled(fams)
		})
		if !ok {
			fams := endpointsScrape(t, s)
			t.Fatalf("pad batch %d for %s did not flush and settle within %s (pending=%v buf=%v l0=%v mergePending=%v flush=%v l0m=%v)",
				attempt, label, timeout,
				endpointsGauge(t, fams, "osmia_checkpoint_pending_wal_bytes"),
				endpointsGauge(t, fams, "osmia_storage_write_buffer_bytes"),
				endpointsGauge(t, fams, "osmia_storage_level0_runs"),
				endpointsGauge(t, fams, "osmia_storage_merge_pending_bytes"),
				storageStepBytes(fams, "flush"),
				storageStepBytes(fams, "level0_merge"),
			)
		}
		if storageStepBytes(settled, "level0_merge") > mergeBefore {
			return
		}
	}
	fams := endpointsScrape(t, s)
	t.Fatalf("could not drain level 0 of %s (pending=%v buf=%v l0=%v mergePending=%v flush=%v l0m=%v)",
		label,
		endpointsGauge(t, fams, "osmia_checkpoint_pending_wal_bytes"),
		endpointsGauge(t, fams, "osmia_storage_write_buffer_bytes"),
		endpointsGauge(t, fams, "osmia_storage_level0_runs"),
		endpointsGauge(t, fams, "osmia_storage_merge_pending_bytes"),
		storageStepBytes(fams, "flush"),
		storageStepBytes(fams, "level0_merge"),
	)
}

// drainGlobalLevel0 waits for pending WAL bytes, and then pending merge bytes
// and L0 runs, to settle, then calls drainLevel0 with disjoint pad batches larger than
// smallCheckpointAmount.
func drainGlobalLevel0(t *testing.T, r *storageServer, table string, startID int64) {
	t.Helper()
	if _, ok := level0Settled(t, r.s, consumePatience, func(fams map[string]*dto.MetricFamily) bool {
		return endpointsGauge(t, fams, "osmia_checkpoint_pending_wal_bytes") == 0
	}); !ok {
		t.Fatal("timed out waiting for the merges before draining level 0")
	}
	const padRowsPerBatch = 3 * dropRowsPerBatch
	padBody := stringValue(strings.Repeat("p", dropBodyBytes))
	drainLevel0(t, r.s, table, consumePatience, func(attempt int) {
		var steps []*osmiav1.SqlStep
		for i := range padRowsPerBatch {
			id := int64Value(startID + int64(attempt*padRowsPerBatch+i))
			steps = append(steps, sqlStep("INSERT INTO "+table+" (id, body) VALUES ($p1, $p2)", id, padBody))
		}
		r.cl.batch(t, steps...)
	}, func(fams map[string]*dto.MetricFamily) bool {
		return endpointsGauge(t, fams, "osmia_checkpoint_pending_wal_bytes") == 0
	})
}

func checkOverwrittenVersions(t *testing.T, defects ...string) (oldFound, newFound []string, sceneDelta float64) {
	t.Helper()
	dir := t.TempDir()
	rnd := rand.New(rand.NewPCG(29, 0))
	one := startStorageServer(t, dir)
	one.cl.batch(t, sqlStep("CREATE TABLE items (id INT64, body STRING, PRIMARY KEY (id))"))
	var oldBodies, newBodies []string
	for b := range dropBatches {
		var steps []*osmiav1.SqlStep
		for i := range dropRowsPerBatch {
			id := int64Value(int64(b*dropRowsPerBatch + i))
			body := randomLetters(rnd, dropBodyBytes)
			oldBodies = append(oldBodies, body)
			steps = append(steps, sqlStep("INSERT INTO items (id, body) VALUES ($p1, $p2)", id, stringValue(body)))
		}
		one.cl.batch(t, steps...)
		// The checkpoint and the merges run in the background. Wait for them
		// after each batch so the data files are laid out deterministically.
		eventually(t, "the checkpoint of a batch and the merges after it", func() bool {
			fams := endpointsScrape(t, one.s)
			return endpointsGauge(t, fams, "osmia_checkpoint_pending_wal_bytes") < smallCheckpointAmount &&
				endpointsGauge(t, fams, "osmia_storage_merge_pending_bytes") == 0 &&
				endpointsGauge(t, fams, "osmia_storage_level0_runs") < 2
		})
	}
	one.stopped(t)

	// Drain global's level 0 to 0 so all initial rows are pushed down into
	// the base level and the small update batch stays in a single L0 run in
	// three without triggering a level 0 merge ahead of the rewrite.
	two := startStorageServer(t, dir)
	drainGlobalLevel0(t, two, "items", dropBatches*dropRowsPerBatch)
	var updates []*osmiav1.SqlStep
	for i := range 4 {
		nb := randomLetters(rnd, dropBodyBytes)
		newBodies = append(newBodies, nb)
		updates = append(updates, sqlStep("UPDATE items SET body = $p1 WHERE id = $p2", stringValue(nb), int64Value(int64(i))))
	}
	two.cl.batch(t, updates...)
	two.stopped(t)

	three := startStorageServer(t, dir, defects...)
	beforeScene := three.scene(t, sceneKVOldVersionRewritten)
	const probeAge = 3 * time.Hour
	three.advance(probeAge)
	if got := gauge(t, three.s, "osmia_storage_unverified_oldest_age_seconds"); got < probeAge.Seconds() || got > probeAge.Seconds()+10 {
		t.Errorf("after %s uptime, osmia_storage_unverified_oldest_age_seconds = %v, want in [%v, %v]", probeAge, got, probeAge.Seconds(), probeAge.Seconds()+10)
	}
	three.advance(oldVersionUrgentAge - probeAge + time.Minute)
	for gauge(t, three.s, "osmia_storage_unverified_oldest_age_seconds") >= oldVersionUrgentAge.Seconds() {
	}
	sceneDelta = three.scene(t, sceneKVOldVersionRewritten) - beforeScene
	three.stopped(t)

	files := engineFiles(t, dir)
	return holding(files, oldBodies[:4]), holding(files, newBodies), sceneDelta
}

func TestStorageKVOldVersionErasedWithin168h(t *testing.T) {
	parallel(t)
	oldFound, newFound, sceneDelta := checkOverwrittenVersions(t)
	if sceneDelta <= 0 {
		t.Errorf("scene %s delta = %v, want > 0", sceneKVOldVersionRewritten, sceneDelta)
	}
	if len(oldFound) > 0 {
		t.Errorf("after %s, overwritten bodies still appear in %v", oldVersionUrgentAge, oldFound)
	}
	if len(newFound) == 0 {
		t.Errorf("new bodies missing from KV files after rewrite")
	}
}

func TestStorageKVRewriteKeepsShadowedItemDefect(t *testing.T) {
	parallel(t)
	oldFound, _, _ := checkOverwrittenVersions(t, defectKVRewriteKeepsShadowedItem)
	if len(oldFound) == 0 {
		t.Errorf("with defect %s enabled, expected overwritten bodies to survive rewrite", defectKVRewriteKeepsShadowedItem)
	}
}
