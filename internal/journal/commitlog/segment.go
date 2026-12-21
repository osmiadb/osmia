package commitlog

import (
	"fmt"
	"io/fs"
	"sync"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
)

// shardSpan records the first and last LSN of a shard within one segment.
type shardSpan struct {
	first logentry.LSN
	last  logentry.LSN
}

// segment describes one .wal segment file.
type segment struct {
	path   string
	seq    uint64
	start  int64
	end    int64
	shards map[uint32]shardSpan
	// reader is the file of the segment open for reading, which every read
	// of the segment shares. A copy of the segment shares it too.
	reader *segReader
}

// hasFrames reports whether the segment holds at least one written frame.
func (s *segment) hasFrames() bool { return s.end > s.start }

// segReader is the file of a segment open for reading. A read opens it
// once, while it holds readMu for reading, and keeps it open for the next
// reads, so that the reads of the entries open each segment once, and not
// once for each wakeup. The removal of the segment and Close close it while
// they hold readMu for writing, so no read uses it then.
type segReader struct {
	mu sync.Mutex
	f  vfs.File
	// removed says that the segment left the CommitLog, and closed that
	// the CommitLog closed. Then no read opens the file again.
	removed, closed bool
}

// readFile returns the file of seg open for reading, and opens it when it is
// not open. The caller holds readMu for reading.
func (c *CommitLog) readFile(seg *segment) (vfs.File, error) {
	r := seg.reader
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case r.closed:
		return nil, journal.ErrClosed
	case r.removed:
		return nil, &fs.PathError{Op: "open", Path: seg.path, Err: fs.ErrNotExist}
	case r.f == nil:
		f, err := c.fsys.Open(seg.path)
		if err != nil {
			return nil, err
		}
		r.f = f
	}
	return r.f, nil
}

// close closes the file of the segment, when a read opened it, and makes
// the later reads fail: with journal.ErrClosed when closed is true, and as
// reads of a removed file otherwise. The caller holds readMu for writing.
func (r *segReader) close(path string, closed bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if closed {
		r.closed = true
	} else {
		r.removed = true
	}
	if r.f == nil {
		return nil
	}
	f := r.f
	r.f = nil
	if err := f.Close(); err != nil {
		return corrupted(fmt.Errorf("close the CommitLog segment %s after reads: %w", path, err))
	}
	return nil
}
