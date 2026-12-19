package columnar

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/colpart"
)

// scrubChunk is the size of the reads of Scrub.
const scrubChunk = 64 << 10

// Scrub reads the .cpart file pv, a file of a Snapshot or of a build of a
// Store, from the disk again, past the cache. It checks that the SHA-256 of
// its bytes is its name, the checksums of its header, its directory, and its
// footer, and the checksum of each chunk of each Row Group, also of the
// columns that want does not name. Then it calls fn with each row of the
// file in its order, with the values of the columns want as BuildRewrite
// gives them to keep: present tells which values the file holds. The bytes
// of r are valid until fn returns.
//
// Scrub fails with diskerr.ErrDataCorrupted, and calls OnCorrupt of the
// Store, when a check fails or the file cannot be read. It returns the error
// of fn as it is.
func Scrub(pv colpart.PartView, want []colpart.Column, fn func(r *colpart.Row, present []bool) error) error {
	p, ok := pv.(*part)
	if !ok {
		return fmt.Errorf("scrub a .cpart file: %T is not a file of a columnar store", pv)
	}
	if err := p.checkBytes(); err != nil {
		return p.s.corrupt(diskerr.Corrupted(fmt.Errorf("scrub the .cpart file %s: %w", p.name, err)))
	}
	src := &rewriteSource{p: p, want: want}
	present := make([]bool, len(want))
	var r colpart.Row
	var buf []byte
	for rg := range p.rgs {
		var sys [sysChunks]*block
		for j, id := range [sysChunks]uint64{sysRowID, sysPK, sysKVBytes} {
			b, err := p.scrubChunk(rg, id)
			if err != nil {
				return err
			}
			sys[j] = b
		}
		cols := map[uint64]*block{}
		for _, c := range p.h.cols {
			b, err := p.scrubChunk(rg, c.ID)
			if err != nil {
				return err
			}
			cols[c.ID] = b
		}
		src.cols = map[uint64]*block{}
		for _, c := range want {
			if ci, ok := p.column(c.ID); ok && p.h.cols[ci].Kind == c.Kind {
				src.cols[c.ID] = cols[c.ID]
			}
		}
		src.rg, src.i, src.span, src.loaded, src.sys = rg, 0, 0, true, sys
		for src.i < p.rgs[rg].rows {
			buf = src.row(&r, present, buf)
			src.i++
			if err := fn(&r, present); err != nil {
				return err
			}
		}
	}
	return nil
}

// scrubChunk reads, checks, and decodes the chunk of the column col in the
// Row Group rg from the disk.
func (p *part) scrubChunk(rg int, col uint64) (*block, error) {
	b, err := p.decode(rg, col)
	if err != nil {
		return nil, p.s.corrupt(diskerr.Corrupted(fmt.Errorf("scrub the column %d of the Row Group %d of the .cpart file %s: %w", col, rg, p.name, err)))
	}
	return b, nil
}

// checkBytes reads the bytes of the file, and checks that their SHA-256 is
// the hash of p, that the file has the size that it had at its open, and
// that its header, its directory, and its footer pass their checksums.
func (p *part) checkBytes() error {
	return p.withFile(func(f vfs.File) error {
		h := sha256.New()
		if _, err := io.CopyBuffer(h, io.NewSectionReader(f, 0, p.size), make([]byte, scrubChunk)); err != nil {
			return err
		}
		if [sha256.Size]byte(h.Sum(nil)) != p.hash {
			return errors.New("the SHA-256 of the bytes of the file is not its name")
		}
		st, err := f.Stat()
		if err != nil {
			return err
		}
		if st.Size() != p.size {
			return fmt.Errorf("the file has %d bytes, and had %d bytes at its open", st.Size(), p.size)
		}
		if _, _, err := readMeta(f, p.size); err != nil {
			return err
		}
		return nil
	})
}

// FileColumns returns the columns of the .cpart file pv, a file of a
// Snapshot or of a build of a Store, in increasing order of their IDs. A
// DECIMAL column has the scale 0: each chunk holds its scale.
func FileColumns(pv colpart.PartView) ([]colpart.Column, error) {
	p, ok := pv.(*part)
	if !ok {
		return nil, fmt.Errorf("read the columns of a .cpart file: %T is not a file of a columnar store", pv)
	}
	return append([]colpart.Column(nil), p.h.cols...), nil
}
