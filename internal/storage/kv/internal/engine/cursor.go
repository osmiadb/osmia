package engine

import (
	"bytes"
	"errors"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
)

// Cursor reads ranges of a snapshot one after another, as Scan reads each,
// through one set of sources that it keeps open between the reads. A read
// seeks each source to the start of its range. A source that seeks near
// the place where it is keeps the blocks that it holds, so the reads of
// ranges in the order of their keys move forward through the data files,
// and read each block once. A Cursor is for one goroutine. It holds blocks
// in the cache, and the files of its sources, until Close, which must come
// before the Close of its snapshot.
type Cursor struct {
	s *Snapshot
	w walker
	m merge
	// err is ErrClosed after Close, and else the error of a source that
	// failed: a source that failed gives no item after that.
	err error
}

// Cursor returns a Cursor of s. The caller closes it.
func (s *Snapshot) Cursor() (*Cursor, error) {
	if err := s.usable(); err != nil {
		return nil, err
	}
	c := &Cursor{s: s, w: walker{e: s.e, state: s.state}}
	c.m.srcs, c.w.dels = s.e.sources(s, base.Range{Upper: base.NoUpper()})
	c.m.items = make([]base.Item, len(c.m.srcs))
	return c, nil
}

// Scan calls fn with each key of r that the snapshot reads, and its value,
// in the order of the keys, as Snapshot.Scan does.
func (c *Cursor) Scan(r base.Range, fn func(key, value []byte) error) error {
	if c.err != nil {
		return c.err
	}
	if err := c.s.usable(); err != nil {
		return err
	}
	if r.IsEmpty() {
		return nil
	}
	defer c.s.e.readEnds(c.s.e.readStarts())
	c.w.fn = fn
	defer func() {
		c.w.fn = nil
		c.w.buf = nil
	}()
	c.m.rev = false
	c.m.h = c.m.h[:0]
	for i, src := range c.m.srcs {
		if run, ok := src.(*runIter); ok {
			run.SetBounds(r)
		}
		if !src.SeekGE(r.Lower) {
			if err := src.Err(); err != nil {
				c.err = err
				return err
			}
			continue
		}
		c.m.items[i] = src.Item()
		if r.Upper.After(c.m.items[i].Key) {
			c.m.h = append(c.m.h, i)
		}
	}
	if len(c.m.h) == 0 {
		return nil
	}
	err := c.w.walk(&c.m, r.Upper)
	for _, src := range c.m.srcs {
		if serr := src.Err(); serr != nil {
			c.err = serr
		}
	}
	return err
}

// ScanReverse calls fn with each key of r that the snapshot reads, and its
// value, in the reverse order of the keys, as Snapshot.ScanReverse does.
func (c *Cursor) ScanReverse(r base.Range, fn func(key, value []byte) error) error {
	if c.err != nil {
		return c.err
	}
	if err := c.s.usable(); err != nil {
		return err
	}
	if r.IsEmpty() {
		return nil
	}
	defer c.s.e.readEnds(c.s.e.readStarts())
	c.w.fn = fn
	defer func() {
		c.w.fn = nil
		c.w.buf = nil
	}()
	c.m.rev = true
	c.m.h = c.m.h[:0]
	u, hasUpper := r.Upper.Key()
	for i, src := range c.m.srcs {
		if run, ok := src.(*runIter); ok {
			run.SetBounds(r)
		}
		var ok bool
		if hasUpper {
			ok = src.SeekLT(u)
		} else {
			ok = src.Last()
		}
		if !ok {
			if err := src.Err(); err != nil {
				c.err = err
				return err
			}
			continue
		}
		c.m.items[i] = src.Item()
		if bytes.Compare(c.m.items[i].Key, r.Lower) >= 0 {
			c.m.h = append(c.m.h, i)
		}
	}
	if len(c.m.h) == 0 {
		return nil
	}
	err := c.w.walkReverse(&c.m, r.Lower)
	for _, src := range c.m.srcs {
		if serr := src.Err(); serr != nil {
			c.err = serr
		}
	}
	return err
}

// Close closes the sources of c, and returns the first error of a source.
// A second Close returns ErrClosed.
func (c *Cursor) Close() error {
	if errors.Is(c.err, ErrClosed) {
		return ErrClosed
	}
	var err error
	for _, src := range c.m.srcs {
		if cerr := src.Close(); err == nil {
			err = cerr
		}
	}
	c.err = ErrClosed
	c.w.buf = nil
	return err
}
