// Package filepool keeps the files that the storage layers of a node read
// open, and bounds the number of the files that are open across all of
// them: the data and value files of the KV Stores, the .cpart files of the
// Columnar Stores, and the segment files of the Stream layers.
//
// A Pool holds one LRU list of the open files that no reader uses, across
// all its Groups. A Group is the files of one store, which it opens in its
// own way, by name. Open returns an open file, and opens it once, however
// many readers ask for it at the same time. When more files are open across
// the Pool than its limit, the Pool closes the least recently used files
// that no reader uses, of any Group. A file that a reader uses stays open,
// also above the limit. A reader of an open file calls Release when it no
// longer reads it. Many readers read one open file at the same time.
//
// Evict closes the file of a name, so that a removed file does not keep its
// space on the disk, and a later Open of the name opens the file that has
// the name then. When a reader uses the file, it closes on the last
// Release. A store evicts each file before it removes or renames it, so the
// Pool never keeps a file that left its name open.
//
// # Failures
//
// Open, Release, Evict, and Close of a Group return the error of closing a
// file of that Group. When an Open or a Release of one Group makes the Pool
// close a file of another Group, the Pool passes the error of that close to
// the function report of the Group of the file, with no lock of the Pool
// held. report must not wait for a lock that a caller of the Pool can hold.
//
// The order in which the Pool closes files depends only on the order of the
// calls. It does not depend on the order of a map, on time, or on random
// numbers.
package filepool

import (
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"sync"
)

// ErrClosed is in the chain of the error of Open after Close of the Group or
// of its Pool.
var ErrClosed = errors.New("the pool of open files is closed")

// entry is a file that a Group opened or opens.
type entry struct {
	g    *group
	name string
	// done is closed when the open ends. f and err are its result.
	done chan struct{}
	f    io.Closer
	err  error
	// refs is the number of readers that use the file, and of the readers
	// that wait for its open.
	refs int
	// evicted says that the file left the map of its Group: it closes on
	// its last Release.
	evicted bool
	// prev and next link the files in the LRU list of the files that no
	// reader uses, from the most recently used.
	prev, next *entry
}

// Pool bounds the number of the open files across its Groups. It is safe
// for concurrent use.
type Pool struct {
	max int

	mu sync.Mutex
	// head and tail end the list of the open files that no reader uses,
	// from the most recently used (head) to the least recently used (tail).
	head, tail *entry
	// open is the number of the open files across all the Groups.
	open   int
	groups []*group
	closed bool
}

// New returns a Pool that keeps at most limit files open that no reader
// uses.
func New(limit int) *Pool {
	return &Pool{max: max(limit, 0)}
}

// Count returns the number of the open files across the Pool. It is above
// the limit only while readers use more files than the limit.
func (p *Pool) Count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.open
}

// Close closes the files of every Group that no reader uses, evicts the
// others, so that they close on their last Release, and closes every
// Group. It returns the first error of a close. A second Close does
// nothing.
func (p *Pool) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	var toClose []*entry
	for e := p.head; e != nil; e = p.head {
		p.unlink(e)
		e.g.forget(e)
		e.g.count--
		p.open--
		toClose = append(toClose, e)
	}
	for _, g := range p.groups {
		g.forgetAll()
		g.closed = true
	}
	p.groups = nil
	p.mu.Unlock()
	var first error
	for _, e := range toClose {
		if err := e.f.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

// trim takes the least recently used files out while more files are open
// than the limit, and returns them, so that the caller closes them after it
// unlocks mu. The caller holds mu.
func (p *Pool) trim() []*entry {
	var toClose []*entry
	for p.open > p.max && p.tail != nil {
		e := p.tail
		p.unlink(e)
		e.g.forget(e)
		e.g.count--
		p.open--
		toClose = append(toClose, e)
	}
	return toClose
}

func (p *Pool) pushHead(e *entry) {
	e.prev, e.next = nil, p.head
	if p.head != nil {
		p.head.prev = e
	} else {
		p.tail = e
	}
	p.head = e
}

func (p *Pool) unlink(e *entry) {
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		p.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		p.tail = e.prev
	}
	e.prev, e.next = nil, nil
}

// group is the part of a Group that does not depend on the type of its
// files.
type group struct {
	p      *Pool
	open   func(name string) (io.Closer, error)
	report func(error)

	// files, count, and closed are guarded by p.mu. count is the number of
	// the open files of the Group.
	files  map[string]*entry
	count  int
	closed bool

	// onWait, when set, is called when a reader starts to wait for the
	// open of another reader. Only tests set it.
	onWait func(name string)
}

// Group is the files of one store in a Pool. F is the type of its open
// files. It is safe for concurrent use.
type Group[F io.Closer] struct {
	g *group
}

// Attach returns a Group of p whose files open opens by name. The Pool
// passes report the error of closing a file of the Group that it closes
// for another Group. report can be nil when the Close of a file reports its
// own failure.
func Attach[F io.Closer](p *Pool, open func(name string) (F, error), report func(error)) *Group[F] {
	g := &group{
		p:      p,
		report: report,
		files:  map[string]*entry{},
		open: func(name string) (io.Closer, error) {
			f, err := open(name)
			if err != nil {
				return nil, err
			}
			return f, nil
		},
	}
	p.mu.Lock()
	if p.closed {
		g.closed = true
	} else {
		p.groups = append(p.groups, g)
	}
	p.mu.Unlock()
	return &Group[F]{g: g}
}

// Count returns the number of the open files of the Group.
func (g *Group[F]) Count() int {
	p := g.g.p
	p.mu.Lock()
	defer p.mu.Unlock()
	return g.g.count
}

// Handle is an open file that Group.Open returned. The zero Handle holds no
// file.
type Handle[F io.Closer] struct {
	g *group
	e *entry
}

// File returns the open file. Many goroutines may read it at the same time.
// The caller must not close it, and must not use it after Release.
func (h *Handle[F]) File() F { return h.e.f.(F) }

// Release tells the Pool that the reader no longer reads the file, and makes
// h the zero Handle. When the file is then unused and more files are open
// across the Pool than the limit, or the file was evicted, Release closes
// it. It returns the error of closing a file of the Group of h. Release of
// the zero Handle does nothing.
func (h *Handle[F]) Release() error {
	g, e := h.g, h.e
	*h = Handle[F]{}
	if g == nil {
		return nil
	}
	return g.release(e)
}

func (g *group) release(e *entry) error {
	p := g.p
	p.mu.Lock()
	if e.refs <= 0 {
		p.mu.Unlock()
		// Precondition: callers must not copy a Handle by value or release it twice.
		panic("filepool: Release of a file that the Handle no longer holds")
	}
	e.refs--
	if e.refs > 0 {
		p.mu.Unlock()
		return nil
	}
	if e.evicted {
		g.count--
		p.open--
		p.mu.Unlock()
		return e.f.Close()
	}
	p.pushHead(e)
	toClose := p.trim()
	p.mu.Unlock()
	return g.closeAll(toClose)
}

// Open returns the open file of name. When the file is not open, Open opens
// it in the goroutine of the caller. When another reader opens the same
// file, Open waits for that open, and returns its file or its error. An
// error of the open is not kept: the next Open of the name opens the file
// again.
func (g *Group[F]) Open(name string) (Handle[F], error) {
	e, err := g.g.acquire(name)
	if err != nil {
		return Handle[F]{}, err
	}
	return Handle[F]{g: g.g, e: e}, nil
}

func (g *group) acquire(name string) (*entry, error) {
	p := g.p
	p.mu.Lock()
	if g.closed {
		p.mu.Unlock()
		return nil, fmt.Errorf("open the file %s: %w", name, ErrClosed)
	}
	if e := g.files[name]; e != nil {
		if e.f != nil {
			if e.refs == 0 {
				p.unlink(e)
			}
			e.refs++
			p.mu.Unlock()
			return e, nil
		}
		e.refs++
		onWait := g.onWait
		p.mu.Unlock()
		if onWait != nil {
			onWait(name)
		}
		<-e.done
		if e.err != nil {
			return nil, e.err
		}
		return e, nil
	}
	e := &entry{g: g, name: name, done: make(chan struct{}), refs: 1}
	g.files[name] = e
	p.mu.Unlock()

	returned := false
	defer func() {
		if returned {
			return
		}
		// The open panicked. The readers that wait get an error, and the
		// panic goes on in this goroutine.
		p.mu.Lock()
		g.forget(e)
		e.err = fmt.Errorf("filepool: the open of the file %s panicked", name)
		p.mu.Unlock()
		close(e.done)
	}()
	f, err := g.open(name)
	returned = true

	p.mu.Lock()
	if err != nil {
		g.forget(e)
		e.err = err
		p.mu.Unlock()
		close(e.done)
		return nil, err
	}
	e.f = f
	g.count++
	p.open++
	toClose := p.trim()
	p.mu.Unlock()
	close(e.done)
	if cerr := g.closeAll(toClose); cerr != nil {
		// A close of a file of the Group failed. A close in Release
		// returns its error too.
		if rerr := g.release(e); rerr != nil {
			return nil, rerr
		}
		return nil, cerr
	}
	return e, nil
}

// Evict closes the file of name, so that a later Open opens it again. When
// readers use the file, or wait for its open, it closes on the last
// Release. Evict returns the error of the close.
func (g *Group[F]) Evict(name string) error {
	gr := g.g
	p := gr.p
	p.mu.Lock()
	e := gr.files[name]
	if e == nil {
		p.mu.Unlock()
		return nil
	}
	gr.forget(e)
	if e.refs > 0 {
		p.mu.Unlock()
		return nil
	}
	p.unlink(e)
	gr.count--
	p.open--
	p.mu.Unlock()
	return e.f.Close()
}

// Close closes the files of the Group that no reader uses, evicts the
// others, so that they close on their last Release, and detaches the Group
// from its Pool. Open fails after Close. It returns the first error of a
// close. A second Close does nothing.
func (g *Group[F]) Close() error {
	gr := g.g
	p := gr.p
	p.mu.Lock()
	var toClose []*entry
	for _, name := range slices.Sorted(maps.Keys(gr.files)) {
		e := gr.files[name]
		gr.forget(e)
		if e.refs == 0 && e.f != nil {
			p.unlink(e)
			gr.count--
			p.open--
			toClose = append(toClose, e)
		}
	}
	gr.closed = true
	if i := slices.Index(p.groups, gr); i >= 0 {
		p.groups = slices.Delete(p.groups, i, i+1)
	}
	p.mu.Unlock()
	return gr.closeAll(toClose)
}

// forget takes e out of the map of the Group, so that it closes on its last
// Release. The caller holds p.mu.
func (g *group) forget(e *entry) {
	if g.files[e.name] == e {
		delete(g.files, e.name)
	}
	e.evicted = true
}

// forgetAll forgets each file of the Group. The caller holds p.mu.
func (g *group) forgetAll() {
	for _, name := range slices.Sorted(maps.Keys(g.files)) {
		g.forget(g.files[name])
	}
}

// closeAll closes the files entries, which the Pool took out, and returns
// the first error of a file of g. It passes the error of a file of another
// Group to the report of that Group.
func (g *group) closeAll(entries []*entry) error {
	var first error
	for _, e := range entries {
		err := e.f.Close()
		switch {
		case err == nil:
		case e.g == g:
			if first == nil {
				first = err
			}
		case e.g.report != nil:
			e.g.report(err)
		}
	}
	return first
}
