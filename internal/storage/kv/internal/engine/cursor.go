package engine

import (
	"bytes"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
)

// Cursor reads ranges of a snapshot one after another, as Scan reads each,
// through one set of sources that it keeps open between the reads. A read
// seeks each source to the start of its range. A source that seeks near
// the place where it is keeps the blocks that it holds, so the reads of
// ranges in the order of their keys move forward through the data files,
// and read each block once. A Cursor is for one goroutine. It retains the
// block slices on the paths of its sources, which the cache may drop
// meanwhile, and holds the files of its sources, until Close, which must
// come before the Close of its snapshot.
type Cursor struct {
	s *Snapshot
	w walker
	m *merge
	// closed reports whether Close has been called.
	closed bool
	// err holds the failure of a source: a source that failed gives no item
	// after that. It never holds ErrClosed.
	err error
}

// Cursor returns a Cursor of s. The caller closes it.
func (s *Snapshot) Cursor() (*Cursor, error) {
	if err := s.usable(); err != nil {
		return nil, err
	}
	c := &Cursor{s: s, w: walker{e: s.e, state: s.state}}
	var srcs []base.Iterator
	srcs, c.w.dels = s.e.sources(s, base.Range{Upper: base.NoUpper()})
	c.m = newMerge(srcs, false)
	return c, nil
}

// Scan calls fn with each key of r that the snapshot reads, and its value,
// in the order of the keys, as Snapshot.Scan does.
func (c *Cursor) Scan(r base.Range, fn func(key, value []byte) error) error {
	if c.closed {
		return ErrClosed
	}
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
	c.m.h.Clear()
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
			c.m.h.Push(i)
		}
	}
	if c.m.h.Len() == 0 {
		return nil
	}
	err := c.w.walk(c.m, r.Upper)
	for _, src := range c.m.srcs {
		if serr := src.Err(); serr != nil {
			c.err = base.JoinErr(c.err, serr)
		}
	}
	return err
}

// ScanReverse calls fn with each key of r that the snapshot reads, and its
// value, in the reverse order of the keys, as Snapshot.ScanReverse does.
func (c *Cursor) ScanReverse(r base.Range, fn func(key, value []byte) error) error {
	if c.closed {
		return ErrClosed
	}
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
	c.m.h.Clear()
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
			c.m.h.Push(i)
		}
	}
	if c.m.h.Len() == 0 {
		return nil
	}
	err := c.w.walkReverse(c.m, r.Lower)
	for _, src := range c.m.srcs {
		if serr := src.Err(); serr != nil {
			c.err = base.JoinErr(c.err, serr)
		}
	}
	return err
}

// Close closes the sources of c, and returns their joined errors.
// A second Close returns ErrClosed without modifying c.err.
func (c *Cursor) Close() error {
	if c.closed {
		return ErrClosed
	}
	var err error
	for _, src := range c.m.srcs {
		err = base.JoinErr(err, src.Close())
	}
	c.closed = true
	c.w.buf = nil
	return err
}
