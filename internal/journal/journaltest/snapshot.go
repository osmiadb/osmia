package journaltest

import (
	"bytes"
	"fmt"
	"hash/crc32"
	"io"
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// memSnapshot is a Snapshot whose files are in memory. Its files do not
// change, so several readers can share it.
type memSnapshot struct {
	lsn   logentry.LSN
	files []journal.SnapshotFile
	data  map[string][]byte
}

// NewSnapshot returns a Snapshot at lsn whose files are files, by path. It
// keeps copies of the bytes.
func NewSnapshot(lsn logentry.LSN, files map[string][]byte) journal.Snapshot {
	s := &memSnapshot{lsn: lsn, data: make(map[string][]byte, len(files))}
	for _, p := range slices.Sorted(maps.Keys(files)) {
		b := bytes.Clone(files[p])
		s.data[p] = b
		s.files = append(s.files, journal.SnapshotFile{Path: p, Size: int64(len(b)), CRC32C: crc32.Checksum(b, castagnoli)})
	}
	return s
}

func (s *memSnapshot) LSN() logentry.LSN             { return s.lsn }
func (s *memSnapshot) Files() []journal.SnapshotFile { return slices.Clone(s.files) }
func (s *memSnapshot) Close() error                  { return nil }

func (s *memSnapshot) Open(path string) (*io.SectionReader, error) {
	b, ok := s.data[path]
	if !ok {
		return nil, fmt.Errorf("open the file %q of the snapshot at LSN %d: the snapshot has no such file", path, s.lsn)
	}
	return io.NewSectionReader(bytes.NewReader(b), 0, int64(len(b))), nil
}

// ReadSnapshot reads every file of snap, and checks its size and its
// checksum. It does not close snap.
func ReadSnapshot(snap journal.Snapshot) (map[string][]byte, error) {
	out := map[string][]byte{}
	var prev string
	for i, f := range snap.Files() {
		if i > 0 && strings.Compare(prev, f.Path) >= 0 {
			return nil, fmt.Errorf("read the snapshot at LSN %d: the file %q comes after the file %q, and the files must be in increasing order of their paths", snap.LSN(), f.Path, prev)
		}
		prev = f.Path
		r, err := snap.Open(f.Path)
		if err != nil {
			return nil, fmt.Errorf("read the snapshot at LSN %d: %w", snap.LSN(), err)
		}
		b, err := io.ReadAll(r)
		if err != nil {
			return nil, fmt.Errorf("read the file %q of the snapshot at LSN %d: %w", f.Path, snap.LSN(), err)
		}
		if int64(len(b)) != f.Size || crc32.Checksum(b, castagnoli) != f.CRC32C {
			return nil, fmt.Errorf("read the file %q of the snapshot at LSN %d: it has %d bytes with the checksum %08x, and the list of the files gives %d bytes with the checksum %08x", f.Path, snap.LSN(), len(b), crc32.Checksum(b, castagnoli), f.Size, f.CRC32C)
		}
		out[f.Path] = b
	}
	return out, nil
}
