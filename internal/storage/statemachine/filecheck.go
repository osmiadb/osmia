package statemachine

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"path"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/storage/columnar"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/stream"
)

// checkChunk is the size of the largest read of a check of a file.
const checkChunk = 256 << 10

// FileSums are the checksums of the bytes of a file.
type FileSums struct {
	SHA256 [sha256.Size]byte
	CRC32C uint32
}

// CheckFile reads r, which gives the bytes of the file at p of a snapshot,
// and returns their checksums. It fails unless r gives size bytes that the
// file at p can hold: the name of a data file, a value file, or a .cpart
// file is the SHA-256 of its bytes, and a segment file has the checksums and
// the positions that its header and its name give. The name of a manifest
// says nothing about its bytes: a snapshot gives them from memory, and the
// open of a copy checks the checksum in them. A file of any other name fails,
// so that no copy takes a file of a new kind with no check of its bytes.
func CheckFile(p string, size int64, r io.Reader) (FileSums, error) {
	if size < 0 {
		return FileSums{}, fmt.Errorf("the file %s has the negative size %d", p, size)
	}
	layer, rest, err := splitSnapshotPath(p)
	if err != nil {
		return FileSums{}, err
	}
	name := path.Base(rest)
	sum := newSumReader(r)
	var byName [sha256.Size]byte
	var named bool
	switch layer {
	case tablesDir:
		if byName, named = kv.FileSum(name); !named && !kv.IsManifestName(name) {
			return FileSums{}, fmt.Errorf("the file %s of the snapshot is of no kind whose bytes have a check", p)
		}
	case columnarDir:
		if byName, named = columnar.ParseName(name); !named {
			return FileSums{}, fmt.Errorf("the file %s of the snapshot is of no kind whose bytes have a check", p)
		}
	case streamsDir:
		if err := stream.CheckSegment(name, size, sum); err != nil {
			return FileSums{}, fmt.Errorf("check the file %s: %w", p, err)
		}
	default:
		return FileSums{}, fmt.Errorf("the file %s of the snapshot is of no kind whose bytes have a check", p)
	}
	// The buffer has room for a byte after the size, which shows that the file
	// is longer. Subtracting before adding avoids overflow when size is max int64.
	buf := make([]byte, min(size, checkChunk-1)+1)
	var rerr error
	for rerr == nil {
		_, rerr = sum.Read(buf)
	}
	if !errors.Is(rerr, io.EOF) {
		return FileSums{}, fmt.Errorf("read the file %s: %w", p, rerr)
	}
	got := sum.sums()
	switch {
	case sum.n != size:
		return FileSums{}, fmt.Errorf("the file %s has %d bytes, want %d", p, sum.n, size)
	case named && got.SHA256 != byName:
		return FileSums{}, fmt.Errorf("the bytes of the file %s have the SHA-256 %x, which is not the one in its name", p, got.SHA256)
	}
	return got, nil
}

// sumReader gives the bytes of r, and keeps their count and their checksums.
type sumReader struct {
	r   io.Reader
	sha hash.Hash
	crc hash.Hash32
	n   int64
}

func newSumReader(r io.Reader) *sumReader {
	return &sumReader{r: r, sha: sha256.New(), crc: crc32.New(crcTable)}
}

func (s *sumReader) Read(p []byte) (int, error) {
	n, err := s.r.Read(p)
	s.sha.Write(p[:n])
	s.crc.Write(p[:n])
	s.n += int64(n)
	return n, err
}

func (s *sumReader) sums() FileSums {
	out := FileSums{CRC32C: s.crc.Sum32()}
	s.sha.Sum(out.SHA256[:0])
	return out
}

// readerFunc is a function that is the Read of an io.Reader.
type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

// checkFile reads the file at p of s once, and checks it with CheckFile. It
// calls mayRead before each read, and returns its error when it has one. A
// file that fails the check stops m. An error of mayRead, and the end or the
// Close of s, do not stop m.
func (m *Machine) checkFile(s *Snapshot, p string, mayRead func() error) (FileSums, error) {
	r, err := s.Open(p)
	if err != nil {
		return FileSums{}, err
	}
	var stopped, readEnd error
	sums, err := CheckFile(p, r.Size(), readerFunc(func(b []byte) (int, error) {
		if stopped = mayRead(); stopped != nil {
			return 0, stopped
		}
		n, rerr := r.Read(b)
		if readEnd == nil && (errors.Is(rerr, ErrSnapshotClosed) || errors.Is(rerr, ErrClosed)) {
			readEnd = rerr
		}
		return n, rerr
	}))
	switch {
	case stopped != nil:
		return FileSums{}, stopped
	case readEnd != nil && err != nil:
		// Pass the snapshot-end error directly so a recordReader wrapper does
		// not add diskerr.ErrDataCorrupted when s ended during CheckSegment.
		return FileSums{}, m.badFile(s, readEnd)
	case err != nil:
		return FileSums{}, m.badFile(s, err)
	}
	return sums, nil
}

// badFile closes s and stops m with err, the error of a read or of a check
// of a file of s, and returns it. The file is a part of the durable state,
// which the layers hold, so the layers do not hold what they made durable.
// badFile returns err as it is when a concurrent install or Close ended s.
func (m *Machine) badFile(s *Snapshot, err error) error {
	if errors.Is(err, ErrSnapshotClosed) || errors.Is(err, ErrClosed) {
		return err
	}
	// The close releases the hold of the files, which can remove files, so
	// it runs before the Machine stops and calls OnBroken.
	err = errors.Join(fmt.Errorf("read the snapshot at LSN %d: %w", s.lsn, diskerr.Corrupted(err)), s.Close())
	m.fail(err)
	m.onBroken(err)
	return err
}

// Check reads the file at path once, and returns the checksums of its bytes.
// Each file of h must pass Check before its bytes leave the Machine: a file
// that does not hold what its name says stops the Machine. Check calls
// mayRead before each read, and returns its error when it has one, and then
// the Machine runs on.
func (h *HeldSnapshot) Check(path string, mayRead func() error) (FileSums, error) {
	return h.m.checkFile(h.snap, path, mayRead)
}

// Open returns a reader of the bytes of the file at path, for which Check
// returned sums. The reader reads the file again, and gives the last byte
// only when all bytes have sums, so that a reader that got every byte has
// the bytes that Check read. Other bytes stop the Machine.
func (h *HeldSnapshot) Open(path string, sums FileSums) (io.Reader, error) {
	r, err := h.snap.Open(path)
	if err != nil {
		return nil, err
	}
	return &checkedReader{h: h, path: path, size: r.Size(), want: sums, sum: newSumReader(r)}, nil
}

// checkedReader is the reader of HeldSnapshot.Open.
type checkedReader struct {
	h    *HeldSnapshot
	path string
	size int64
	want FileSums
	sum  *sumReader
}

func (c *checkedReader) Read(p []byte) (int, error) {
	n, err := c.sum.Read(p)
	switch {
	case err != nil && !errors.Is(err, io.EOF):
		return 0, c.h.m.badFile(c.h.snap, fmt.Errorf("read the file %s again: %w", c.path, err))
	case errors.Is(err, io.EOF) && c.sum.n != c.size:
		return 0, c.h.m.badFile(c.h.snap, fmt.Errorf("the file %s has %d bytes, want %d", c.path, c.sum.n, c.size))
	case c.sum.n == c.size && c.sum.sums() != c.want:
		return 0, c.h.m.badFile(c.h.snap, fmt.Errorf("the second read of the file %s gave other bytes than the first", c.path))
	}
	return n, err
}
