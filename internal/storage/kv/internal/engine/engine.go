package engine

import (
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/filepool"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/cache"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/disk"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
)

// ErrClosed is the error of the engine and of its snapshots after Close.
var ErrClosed = errors.New("the storage engine is closed")

// Options are what the owner gives the engine when it opens it.
type Options struct {
	// FS is the file system, and Dir is the directory of the engine on it.
	FS  vfs.FS
	Dir string
	// Fixed are the fixed values, from base.LoadFixed.
	Fixed base.Fixed
	// Group gives the group of a key.
	Group base.GroupFunc
	// Clock gives the time. The engine reads it at the open, at each Insert
	// of a batch with a delete of a range, and at each choice of the next
	// step.
	Clock clock.Clock
	// OnBroken is called once, with the first error, by the goroutine that
	// breaks the engine, after Open returned. A failure while Open runs is
	// the error of Open, and OnBroken does not hear of it. The goroutine can
	// hold a lock of the engine, so OnBroken must not call the engine. It
	// can be nil.
	OnBroken func(err error)
	// Wake is called after each call of Freeze and Flush, and after each
	// Write that froze the active memtable, with no lock of the engine
	// held, so that the owner calls Step. A Write that froze none changes
	// no step that the order chooses. Wake must not wait, and must not call
	// the engine. It can be nil.
	Wake func()
	// OnStall is called when a Write starts to wait for the flush of the
	// frozen memtable, with no lock of the engine held, and the function
	// that it returns is called when the wait ends. It must not call the
	// engine. It can be nil.
	OnStall func() (end func())
	// BeforeFlush is called by each flush step, before the step writes a
	// file, with no lock of the engine held. The memtable that the step
	// flushes is frozen then, so it takes no more batches. The owner makes
	// durable there the data outside the engine that the batches of the
	// memtable name. A crash then leaves no manifest that names such data
	// before it is durable, also after a flush of a memtable that a Write
	// froze. When it fails, the engine breaks with its error, and the step
	// switches no manifest. It must not call the engine. It can be nil.
	BeforeFlush func() error
	// AfterFlush is called by each flush after its manifest is durable,
	// with the number of the last batch that the durable state holds, and
	// with no lock of the engine held but the lock of the steps. A Flush
	// that waits for the batches of the flush returns after the call. It
	// must not call the engine. It can be nil.
	AfterFlush func(durable uint64)
	// Helped is called after a step that a Write of another engine of the
	// Pool ran on this engine, with the result of the step, and with no
	// lock of the engine held. It must not wait, and must not call the
	// engine. It can be nil.
	Helped func(r Result)
	// Pool, when non-nil, shares block cache, open-file LRU, pinned memtable
	// memory, and memtable memory limits across multiple engines. When nil,
	// Open allocates an internal single-engine Pool from Fixed, with no limit
	// of the memory of the memtables.
	Pool *Pool
}

// Engine is the storage engine. Its methods are safe for concurrent use,
// with the rules below.
//
//   - One Reservation at a time is open. A ReserveWrite, or a Write, that
//     runs while another Reservation is open waits until it ends.
//   - Step and Close take turns: one waits for the other.
//   - Close must not run at the same time as a Write, an open Reservation,
//     a Flush, or a read of the engine or of its snapshots, except a Write,
//     a ReserveWrite, and a Flush that wait after the engine broke. Close of a snapshot may run at the same time
//     as Close.
type Engine struct {
	fs *disk.FS
	// path is the directory of the engine.
	path        string
	storeID     uint32
	pool        *Pool
	sharedPool  bool
	pinPool     *pinPool
	dir         *manifest.Dir
	files       *filepool.Group[*disk.Reader]
	blocks      *cache.Cache
	tables      tables
	fixed       base.Fixed
	group       base.GroupFunc
	clock       clock.Clock
	wake        func()
	onStall     func() func()
	onBroken    func(err error)
	beforeFlush func() error
	afterFlush  func(durable uint64)
	helped      func(r Result)
	// opened is true after Open returned the engine. Before it, a break is
	// the error of Open.
	opened atomic.Bool
	// broken is closed when the disk.FS breaks.
	broken chan struct{}

	// writeMu is held by the open Reservation, from ReserveWrite to its
	// Insert or Release, so that one batch at a time takes the room of the
	// active memtable.
	writeMu sync.Mutex
	// stepMu lets one step run at a time, and makes Close wait for it. The
	// rewrite of a value file gives it up while it checks its values.
	stepMu sync.Mutex
	// valueScan is non-nil while the rewrite of a value file checks the
	// liveness of its values without stepMu. The rewrite closes it, and sets
	// it to nil, when it holds stepMu again. Another rewrite of a value file
	// and Close wait for it. stepMu guards it.
	valueScan chan struct{}
	// moveMu serializes pinned-memtable spills for this Engine and waits for
	// any cross-store spill of this Engine to finish before Close cleans up.
	moveMu sync.Mutex
	// done is what the last step read and wrote. The step sets it with
	// stepMu held.
	done stepBytes

	// mu guards the fields below. The state, the memtables, the number of
	// the last batch, and the applied record change under it, so that a
	// snapshot takes them all from one moment.
	mu sync.Mutex
	// state is the state of the current manifest.
	state *manifest.State
	// active is the memtable that takes the batches, and frozen is the
	// memtable that waits for its flush, or nil.
	active, frozen *mem
	// seq is the number of the last batch that Write finished, or 0.
	seq uint64
	// durable is the number of the last batch that the current manifest
	// holds, or 0 when it holds no batch of this open.
	durable uint64
	// reported is the number of the last batch of the last flush that
	// returned from AfterFlush, or 0 before the first.
	reported uint64
	// applied is the applied record of the last batch that has one, or the
	// record of the manifest when no batch of this open has one. It is nil
	// when there is none.
	applied []byte
	// writing is true while a Reservation is open: its batch goes into
	// the active memtable, so no freeze runs.
	writing bool
	// freezeWanted asks for a freeze of the active memtable as soon as no
	// memtable waits for its flush and no Reservation is open.
	freezeWanted bool
	// changed is closed and made again at each change that a waiting Write
	// or Flush may wait for.
	changed chan struct{}
	// pins are the flushed memtables that snapshots hold.
	pins pins
	// now is the time of the engine: the latest of the times that the
	// clock gave and of the newest time of the manifest at the open. It
	// never goes back.
	now time.Time
	// floor is the time of the engine at the open minus RewriteStartAge.
	// The order of the steps takes a time of a range deletion before it as
	// floor. It does not change after the open.
	floor time.Time

	// closed is true after Close.
	closed atomic.Bool

	// memHeld is the bytes of the memtables that the pool of the memtables
	// counts for the engine, and memJoined is true while the pool holds
	// the engine. memPool.mu guards them.
	memHeld   int64
	memJoined bool
}

// mem is a memtable and the applied record of its batches.
type mem struct {
	m *memtable.Memtable
	// applied is the applied record of the last batch of the memtable that
	// has one, or nil. The engine sets it under its lock.
	applied []byte
	// h is the memtable as the snapshots hold it.
	h *heldMem
	// full is true when a Write froze the memtable because it was full.
	full bool
	// times are the batches of the memtable with a delete of a range, in
	// the order of their numbers, each with the time of the engine at which
	// Write took it. The engine adds to it under its lock.
	times []rangeTime
	// onDurable are the functions that the batches of the memtable gave
	// Insert, in the order of the batches. The flush of the memtable calls
	// them. The engine adds to it under its lock.
	onDurable []func()
}

// Open opens the engine in the directory o.Dir of o.FS. It opens the
// manifest of the directory: a directory with no manifest and no data file
// is the empty state. A failure breaks the engine, and Open returns the
// error.
func Open(o Options) (*Engine, error) {
	if o.Group == nil {
		return nil, errors.New("the storage engine got no function for the groups of the keys")
	}
	if o.Clock == nil {
		return nil, errors.New("the storage engine got no clock")
	}
	e := &Engine{
		path:        o.Dir,
		fixed:       o.Fixed,
		group:       o.Group,
		clock:       o.Clock,
		wake:        o.Wake,
		onStall:     o.OnStall,
		onBroken:    o.OnBroken,
		beforeFlush: o.BeforeFlush,
		afterFlush:  o.AfterFlush,
		helped:      o.Helped,
		broken:      make(chan struct{}),
		changed:     make(chan struct{}),
	}
	e.fs = disk.New(o.FS, e.brokenBy)
	dir, err := manifest.Open(e.fs, o.Dir)
	if err != nil {
		return nil, err
	}
	e.dir = dir
	if err := e.checkNames(true); err != nil {
		return nil, errors.Join(err, dir.Close())
	}
	pool := o.Pool
	sharedPool := pool != nil
	if pool == nil {
		pool = NewPool(o.Fixed, nil, nil)
	}
	e.pool = pool
	e.sharedPool = sharedPool
	e.storeID = pool.nextStoreID()
	e.pinPool = pool.pins
	fsys, root := e.fs, o.Dir
	// A failed close of a file breaks the disk.FS of the engine, so the
	// Pool needs no report.
	e.files = filepool.Attach(pool.files, func(name string) (*disk.Reader, error) {
		return fsys.Open(filepath.Join(root, name))
	}, nil)
	e.blocks = pool.blocks
	e.tables = tables{m: map[base.FileName]*table{}, v: map[base.FileName]*valueTable{}}
	dir.SetOnRemove(e.leaving)
	e.state = dir.Current()
	if rec, ok := e.state.Applied(); ok {
		e.applied = rec
	}
	e.now = e.state.NewestTime()
	e.floor = e.tick().Add(-o.Fixed.RewriteStartAge)
	e.active = e.newMem()
	e.mu.Lock()
	e.chargeMem()
	e.mu.Unlock()
	e.opened.Store(true)
	return e, nil
}

// brokenBy is the function that the disk.FS calls once, from the goroutine
// that breaks it, after the break. It wakes the calls that wait, and tells
// the owner.
func (e *Engine) brokenBy(err error) {
	breakRuns(err)
	close(e.broken)
	if e.opened.Load() && e.onBroken != nil {
		e.onBroken(err)
	}
}

// leaving forgets the data file or the value file of the name, which leaves
// the disk, and closes it. The manifest calls it with its lock held.
func (e *Engine) leaving(name base.FileName) error {
	e.tables.forget(name)
	return e.files.Evict(name.String())
}

func (e *Engine) newMem() *mem {
	m := memtable.New(e.fixed)
	return &mem{m: m, h: newHeldMem(e, m)}
}

// usable returns ErrClosed after Close, the first error after a break, and
// nil otherwise.
func (e *Engine) usable() error {
	if e.closed.Load() {
		return ErrClosed
	}
	return e.fs.Err()
}

// signal wakes each call that waits for a change. The caller holds mu.
func (e *Engine) signal() {
	close(e.changed)
	e.changed = make(chan struct{})
}

// wait waits for the next change or for the break. The caller holds mu, and
// holds it again when wait returns.
func (e *Engine) wait() {
	ch := e.changed
	e.mu.Unlock()
	//detcheck:allow waits for a flush or break signal; state does not depend on select order
	select {
	case <-ch:
	case <-e.broken:
	}
	woken()
	e.mu.Lock()
}

// tell calls the function Wake of the owner.
func (e *Engine) tell() {
	if e.wake != nil {
		e.wake()
	}
}

// freeze freezes the active memtable, which takes the place of the frozen
// memtable, and makes a new active memtable. The caller holds mu, no
// memtable waits for its flush, and no Reservation is open.
func (e *Engine) freeze() {
	e.active.m.Freeze()
	e.frozen, e.active = e.active, e.newMem()
	e.freezeWanted = false
	e.chargeMem()
	e.signal()
}

// freezeIfWanted freezes the active memtable when a freeze was asked and can
// run now, and reports whether it froze it. A freeze of an active memtable
// with no batch does nothing. The caller holds mu.
func (e *Engine) freezeIfWanted() bool {
	if !e.freezeWanted || e.frozen != nil || e.writing {
		return false
	}
	if e.active.m.Last() == 0 {
		e.freezeWanted = false
		return false
	}
	e.freeze()
	return true
}

// stall calls the function OnStall of the owner, when it is set, and returns
// the function to call when the stall ends. The caller holds mu, and holds it
// again when stall returns.
func (e *Engine) stall() func() {
	if e.onStall == nil {
		return func() {}
	}
	e.mu.Unlock()
	end := e.onStall()
	e.mu.Lock()
	return end
}

// Write makes the operations of a batch, in their order, at once, with the
// next number: it is ReserveWrite, and then Insert of the Reservation with
// no function for the durability. applied is the applied record of the
// batch, or nil when the batch has none. A later snapshot reads the batch.
// Write does not make the batch durable.
//
// Write refuses a batch with a key, or a bound of a range, of more than
// base.MaxKeySize bytes before it waits for room. It returns an error with no
// mark of the disk, and takes no part of the batch. The engine stays usable.
func (e *Engine) Write(ops []memtable.Op, applied []byte) error {
	if err := checkKeys(ops); err != nil {
		return err
	}
	r, err := e.ReserveWrite()
	if err != nil {
		return err
	}
	return r.Insert(ops, applied, nil)
}

// Reservation is the room of the next batch in the active memtable. While
// it is open, the active memtable takes no other batch and does not freeze,
// so Insert finds the room that ReserveWrite waited for. One goroutine uses
// a Reservation. The caller ends it with Insert or with Release.
type Reservation struct {
	e *Engine
	// m is the active memtable when ReserveWrite returned.
	m *mem
	// ended is true after Insert or Release.
	ended bool
}

// ReserveWrite waits for room in the active memtable for the next batch,
// and returns a Reservation of it. Other writes wait until the Reservation
// ends.
//
// Before the room, ReserveWrite flushes the memtables of the other engines
// of the Pool while the memtables of the Pool hold more than their limit, on
// its own goroutine, as relieve says. Then it freezes the active memtable
// when it is full. When a memtable already waits for its flush, it waits for
// that flush. These waits are all the waits of a write, so the caller takes
// no lock that a reader waits for before ReserveWrite returns.
func (e *Engine) ReserveWrite() (*Reservation, error) {
	if err := e.usable(); err != nil {
		return nil, err
	}
	e.writeMu.Lock()
	e.relieve()
	e.mu.Lock()
	froze := false
	var endStall func()
	for {
		if err := e.usable(); err != nil {
			e.mu.Unlock()
			if endStall != nil {
				endStall()
			}
			e.writeMu.Unlock()
			return nil, err
		}
		if !e.active.m.Full() {
			break
		}
		if e.frozen == nil {
			e.active.full = true
			e.freeze()
			froze = true
			break
		}
		if endStall == nil {
			// The state can change while stall gives up the lock, so the
			// loop looks at it again.
			endStall = e.stall()
			continue
		}
		e.wait()
	}
	e.writing = true
	r := &Reservation{e: e, m: e.active}
	e.mu.Unlock()
	if endStall != nil {
		endStall()
	}
	if froze {
		e.tell()
	}
	return r, nil
}

// Insert makes the operations of a batch, in their order, at once, with the
// next number, in the room of r, and ends r. applied is the applied record
// of the batch, or nil when the batch has none. A later snapshot reads the
// batch. Insert does not make the batch durable, and never waits: it takes
// the lock of the engine only for a short change.
//
// When Insert takes the batch, the flush that makes the batch durable calls
// onDurable after its manifest is durable, and before it calls AfterFlush,
// with no lock of the engine held but the lock of the steps. A Flush that
// waits for the batch returns after the call. When Insert fails, or the
// engine breaks before that flush, no one calls onDurable. onDurable may
// call Batches, Unflushed, and DurableApplied, and no other method of the
// engine. It can be nil.
//
// A batch with a delete of a range that is not empty takes the time of the
// engine when Insert starts. It does not freeze the active memtable: the
// range deletion waits there for the next freeze, and the flush stamps the
// files that it narrows with that time. The engine keeps the bytes of a
// large value, and the record, so the caller must not change them after
// Insert.
//
// Insert refuses a batch with a key, or a bound of a range, of more than
// base.MaxKeySize bytes. It returns an error with no mark of the disk, and
// takes no part of the batch. The engine stays usable. When the engine broke
// or closed after ReserveWrite, Insert returns the error of Err, and takes
// no part of the batch. An active memtable
// that is not the one of r, or that is full, is a defect, which breaks the
// engine.
func (r *Reservation) Insert(ops []memtable.Op, applied []byte, onDurable func()) error {
	if r.ended {
		return errors.New("insert a batch into the storage engine: the reservation ended")
	}
	r.ended = true
	e := r.e
	defer e.writeMu.Unlock()
	if err := checkKeys(ops); err != nil {
		e.endReservation()
		return err
	}
	ranges := slices.ContainsFunc(ops, func(op memtable.Op) bool {
		return op.Kind == memtable.OpDeleteRange && !op.Range.IsEmpty()
	})
	var at time.Time
	if ranges {
		at = e.tick()
	}
	e.mu.Lock()
	if err := e.usable(); err != nil {
		e.writing = false
		e.mu.Unlock()
		return err
	}
	m, seq := r.m, e.seq+1
	if e.active != m || m.m.Full() {
		e.mu.Unlock()
		e.endReservation()
		return e.fs.Fail(fmt.Errorf("the insert of the batch %d: the active memtable has no room that a reservation kept", seq))
	}
	e.mu.Unlock()

	err := m.m.Insert(seq, ops)

	e.mu.Lock()
	e.writing = false
	e.chargeMem()
	if err == nil {
		e.seq = seq
		if applied != nil {
			m.applied, e.applied = applied, applied
		}
		if ranges {
			m.times = append(m.times, rangeTime{seq: seq, at: at})
		}
		if onDurable != nil {
			m.onDurable = append(m.onDurable, onDurable)
		}
	}
	// A Freeze or a Flush that ran while the batch went in asked for a
	// freeze that runs now, after its call of Wake, so the Write wakes the
	// owner again.
	froze := e.freezeIfWanted()
	e.mu.Unlock()
	if err != nil {
		// The engine gave the memtable a number that it takes, and the
		// operations have kinds, so a failed Insert is a defect.
		return e.fs.Fail(fmt.Errorf("the insert of the batch %d: %w", seq, err))
	}
	if froze {
		e.tell()
	}
	return nil
}

// Release ends r with no batch. It does nothing after Insert or Release.
func (r *Reservation) Release() {
	if r.ended {
		return
	}
	r.ended = true
	r.e.endReservation()
	r.e.writeMu.Unlock()
}

// endReservation ends the open Reservation with no batch: it runs a freeze
// that was asked while the Reservation was open. The caller holds writeMu,
// and no other lock of the engine.
func (e *Engine) endReservation() {
	e.mu.Lock()
	e.writing = false
	froze := e.freezeIfWanted()
	e.mu.Unlock()
	if froze {
		e.tell()
	}
}

// checkKeys returns an error when an operation of a batch has a key, or a
// bound of its range, of more than base.MaxKeySize bytes. The bound of the
// bytes of a step counts no longer key, and the callers write none, so such a
// key is a defect of the DB.
func checkKeys(ops []memtable.Op) error {
	for i, op := range ops {
		n := len(op.Key)
		if op.Kind == memtable.OpDeleteRange {
			upper, _ := op.Range.Upper.Key()
			n = max(len(op.Range.Lower), len(upper))
		}
		if n > base.MaxKeySize {
			return fmt.Errorf("the storage engine refused the operation %d of a batch: its key has %d bytes, more than the largest key of %d bytes", i, n, base.MaxKeySize)
		}
	}
	return nil
}

// Freeze freezes the active memtable, so that the next step flushes it, and
// does not wait for the flush. When a memtable already waits for its flush,
// the freeze happens when that flush ends. An active memtable with no batch
// stays active.
func (e *Engine) Freeze() error {
	e.mu.Lock()
	err := e.usable()
	if err == nil && e.active.m.Last() > 0 {
		e.freezeWanted = true
		e.freezeIfWanted()
	}
	e.mu.Unlock()
	if err == nil {
		e.tell()
	}
	return err
}

// Flush freezes the active memtable as Freeze does, and waits until the
// flush makes durable each batch that a Write finished before, and its call
// of AfterFlush returned. So the owner removed what only the durable state
// before the flush named when Flush returns. It returns at once when those
// batches are durable and reported. It returns the first error when the
// engine breaks before it returns, also when the flush ended before it saw
// the end. Its wait ends with ErrClosed when the engine closes.
func (e *Engine) Flush() error {
	e.mu.Lock()
	if err := e.usable(); err != nil {
		e.mu.Unlock()
		return err
	}
	target := e.seq
	if e.reported >= target {
		e.mu.Unlock()
		return nil
	}
	if e.active.m.Last() > 0 {
		e.freezeWanted = true
		e.freezeIfWanted()
	}
	e.mu.Unlock()
	e.tell()
	return e.WaitFlushed(target)
}

// WaitFlushed waits until the flushes made durable each batch up to the
// number seq, as Batches numbers them, and their calls of AfterFlush
// returned. It freezes no memtable: the caller froze the memtable of the
// batch seq before, with Freeze, so that its flush comes with no write. It
// returns at once when those batches are durable and reported. It returns
// the first error when the engine breaks before it returns, and its wait
// ends with ErrClosed when the engine closes. It does not wait for a step,
// and may run at the same time as a Write.
func (e *Engine) WaitFlushed(seq uint64) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	for e.reported < seq {
		if err := e.usable(); err != nil {
			return err
		}
		e.wait()
	}
	return e.fs.Err()
}

// Err returns ErrClosed after Close, the first error after a break, and nil
// otherwise.
func (e *Engine) Err() error { return e.usable() }

// Failure returns the first error after a break, also after Close, and nil
// when the engine did not break.
func (e *Engine) Failure() error { return e.fs.Err() }

// Broken returns a channel that is closed when the engine breaks.
func (e *Engine) Broken() <-chan struct{} { return e.broken }

// Applied returns the applied record of the last batch that has one, also
// when the batch is in a memtable, or the record of the manifest when no
// batch of this open has one. It is nil when there is none.
func (e *Engine) Applied() ([]byte, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.usable(); err != nil {
		return nil, err
	}
	return slices.Clone(e.applied), nil
}

// Batches returns the number of the last batch that Write finished, and the
// number of the last batch that the durable state holds. The numbers start
// at 1 at the first batch of this open, so both are 0 before it.
func (e *Engine) Batches() (written, durable uint64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.seq, e.durable
}

// Unflushed reports whether a batch that Write finished waits for the end
// of the flush that makes it durable: the calls of onDurable of its batches
// and of AfterFlush. So it stays true while those calls run, also when
// Batches already reports the batch durable.
func (e *Engine) Unflushed() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.seq > e.reported
}

// DurableApplied returns the applied record of the durable state: the record
// of the current manifest. It is nil when the manifest has none.
func (e *Engine) DurableApplied() ([]byte, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.usable(); err != nil {
		return nil, err
	}
	rec, ok := e.state.Applied()
	if !ok {
		return nil, nil
	}
	return slices.Clone(rec), nil
}

// Step runs the next step, and reports whether there was one: the flush of
// the frozen memtable, the rewrite of a data file, the push-down from a
// level, the merge of level 0, or the rewrite of a value file, in the order
// of the steps. It reads the clock to choose the step. A failure breaks the
// engine, and Step returns the first error.
func (e *Engine) Step() (bool, error) {
	e.stepMu.Lock()
	defer e.stepMu.Unlock()
	r, err := e.step(false, anyStep, true)
	return r.Ran(), err
}

// stepWhen says when a call runs the next step: always, only while a frozen
// memtable waits for its flush, or only while none waits.
type stepWhen uint8

const (
	anyStep stepWhen = iota
	whileFrozen
	whileUnfrozen
)

// step runs the next step, when when allows it. With checkRoom, it runs no
// step when the disk has less free space than the step may write. When it
// chooses the rewrite of a value file while another one checks its values,
// it waits for that one with mayWait, and runs no step without it. The
// caller holds stepMu.
func (e *Engine) step(checkRoom bool, when stepWhen, mayWait bool) (Result, error) {
	e.mu.Lock()
	err := e.usable()
	f, cur := e.frozen, e.state
	var applied []byte
	var times []rangeTime
	var onDurable []func()
	if f != nil {
		applied, times, onDurable = f.applied, f.times, f.onDurable
	}
	e.mu.Unlock()
	if err != nil {
		return Result{}, err
	}
	if (when == whileFrozen && f == nil) || (when == whileUnfrozen && f != nil) {
		return Result{}, nil
	}
	st := nextStep(cur, f != nil, e.tick(), e.floor, &e.fixed)
	if st.kind == StepNone {
		return Result{}, nil
	}
	if st.kind == StepRewriteValue && e.valueScan != nil {
		// Another rewrite of a value file checks its values without stepMu.
		// The step waits for it, and chooses again on the state after it.
		if !mayWait {
			return Result{}, nil
		}
		e.waitValueScan()
		return e.step(checkRoom, when, mayWait)
	}
	in, cuts := e.inputOf(cur, st, f)
	r := Result{Kind: st.kind, Row: st.row, MayWrite: e.bound(in, cuts), Raw: in.raw, Items: in.items}
	// The rewrite of a value file checks the room itself, after it checked
	// the liveness of the values.
	if checkRoom && st.kind != StepRewriteValue {
		ok, err := e.room(r.MayWrite)
		if err != nil {
			return Result{}, err
		}
		if !ok {
			r.NoRoom = true
			return r, nil
		}
	}
	e.done = stepBytes{}
	e.countStepScenes(cur, st)
	stepRuns(st.kind)
	switch st.kind {
	case StepNone:
	case StepFlush:
		r.Full = f.full
		if err = e.callBeforeFlush(cur); err == nil {
			err = e.flush(f, flushed{applied: applied, times: times, onDurable: onDurable}, cur)
		}
	case StepPushDown, StepMergeLevel0:
		err = e.merge(cur, st)
	case StepRewrite:
		err = e.rewrite(cur, st)
	case StepRewriteValue:
		err = e.rewriteValue(cur, st, checkRoom, &r)
		if err == nil && r.NoRoom {
			stepRuns(StepNone)
			return r, nil
		}
	}
	stepRuns(StepNone)
	r.Read, r.Written, r.Files = e.done.read, e.done.written, e.done.files
	if err == nil {
		err = e.checkBytes(cur, r)
	}
	if err == nil {
		err = e.checkRuns(st.kind != StepFlush)
	}
	if err == nil {
		err = e.checkRefs()
	}
	if err == nil {
		err = e.checkNames(false)
	}
	return r, err
}

// waitValueScan waits until the rewrite of a value file that checks its
// values without stepMu took stepMu again and ended, or the engine broke.
// The caller holds stepMu, and holds it again when waitValueScan returns.
func (e *Engine) waitValueScan() {
	ch := e.valueScan
	e.stepMu.Unlock()
	<-ch
	e.stepMu.Lock()
}

// callBeforeFlush calls the function BeforeFlush of the owner before the
// flush of a step on the state cur. A failure breaks the engine.
func (e *Engine) callBeforeFlush(cur *manifest.State) error {
	if e.beforeFlush == nil {
		return nil
	}
	if err := e.beforeFlush(); err != nil {
		return e.fs.Fail(fmt.Errorf("make durable the data outside the storage engine before the flush to the generation %d: %w", cur.Generation()+1, err))
	}
	return nil
}

// Close makes durable each batch that a Write finished, as Flush does, and
// closes the engine and each snapshot of it. It runs the steps itself until
// each batch is durable: the flushes, and the steps that a flush waits for.
// It removes the files of the moved memtables. After a break, it flushes
// nothing, removes nothing, and returns the first error. After Close, each
// call of the engine and of its snapshots returns ErrClosed. A second Close
// returns ErrClosed.
func (e *Engine) Close() error {
	e.stepMu.Lock()
	defer e.stepMu.Unlock()
	for e.valueScan != nil {
		e.waitValueScan()
	}
	if e.closed.Load() {
		return ErrClosed
	}
	err := e.flushAll()
	e.mu.Lock()
	e.closed.Store(true)
	e.pool.mem.leave(e)
	moved := e.dropPins()
	e.signal()
	e.mu.Unlock()
	e.moveMu.Lock()
	defer e.moveMu.Unlock()
	if rerr := e.removeMoved(moved); err == nil {
		err = rerr
	}
	if derr := e.dir.Close(); err == nil {
		err = derr
	}
	if ferr := e.files.Close(); err == nil {
		err = ferr
	}
	return err
}

// flushAll runs the steps until each batch is durable: the flushes, and the
// steps that the order puts before a flush when level 0 is full. The caller
// holds stepMu.
func (e *Engine) flushAll() error {
	for {
		e.mu.Lock()
		if err := e.fs.Err(); err != nil {
			e.mu.Unlock()
			return err
		}
		if e.frozen == nil && e.active.m.Last() > 0 && !e.writing {
			e.freeze()
		}
		waits := e.frozen != nil
		e.mu.Unlock()
		if !waits {
			return nil
		}
		r, err := e.step(false, anyStep, true)
		if err != nil {
			return err
		}
		if !r.Ran() {
			return e.fs.Fail(errors.New("a frozen memtable waits for its flush, and the order of the steps has no step"))
		}
	}
}

// tick reads the clock, and returns the time of the engine: the later of
// the time of the clock and the newest time that the engine saw. The time of
// the engine never goes back.
func (e *Engine) tick() time.Time {
	t := e.clock.Now().Round(0)
	e.mu.Lock()
	defer e.mu.Unlock()
	if t.After(e.now) {
		e.now = t
	}
	return e.now
}

// build returns the state of the builder b of a step, with the time of the
// engine as its newest time.
func (e *Engine) build(b *manifest.Builder) (*manifest.State, error) {
	e.mu.Lock()
	b.SetNewestTime(e.now)
	e.mu.Unlock()
	return b.Build()
}
