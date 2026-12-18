package kvtest

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/cursor"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv"
)

// Factory opens a Store in the directory dir on fsys, as kv.Open does. The
// checks of this package open each Store through a Factory, so that they
// check any implementation of Store.
type Factory func(fsys vfs.FS, dir string, o kv.Options) (kv.Store, error)

// dir is the directory of the Store on the disk of a run.
const dir = "kv"

// Options are the options of a run.
type Options struct {
	// Seed is the seed of the list of operations, and of the random fates
	// of a stop.
	Seed uint64
	// Ops is the number of the operations of the list.
	Ops int
	// Exact asks that a Store that opens after a stop holds exactly the
	// batches of the last flush that ended, as AfterFlush of the options
	// reports it, or of the flush that ran at the stop, from its call of
	// BeforeFlush. The runner gives these two functions in the options of
	// each open. Without Exact, the Store may hold any number of the
	// batches after the last Flush or Close.
	Exact bool
}

// Stepper is a Store whose owner runs its work in steps. The runner gives
// it OpStep, and makes it run its steps before a Flush and a Close until
// each batch is durable.
type Stepper interface {
	// Step runs the work of the Store that waits for it.
	Step() error
	// DurableApplied returns the applied record of the last batch that is
	// durable, or nil when none is.
	DurableApplied() ([]byte, error)
}

// Advancer is a Store whose clock the runner moves. The runner gives it
// each OpAdvance.
type Advancer interface {
	// Advance moves the clock of the Store forward by d.
	Advance(d time.Duration) error
}

// stepsMax is the most steps that the runner runs to make each batch durable
// before a Flush or a Close. A Stepper that needs more makes no progress.
const stepsMax = 8

// BatchWriter is a Store that takes a batch as the Writes of this package.
// The runner gives each batch to WriteBatch in place of Write. A Store under
// test whose batches are not a kv.Batch is a BatchWriter.
type BatchWriter interface {
	// WriteBatch makes the writes at once, in their order, as Write does,
	// with the applied record.
	WriteBatch(writes []Write, applied []byte) error
}

// ErrMismatch is in the chain of the error of a check when the Store holds
// or reads what the model does not hold.
var ErrMismatch = errors.New("the store does not match the model")

// mismatch returns an error with ErrMismatch in its chain, and the message
// of the format.
func mismatch(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrMismatch, fmt.Sprintf(format, args...))
}

// Run gives the operations of Generate(o.Seed, o.Ops) to a Store that open
// opens in the directory "kv" on fsys, and to the model. It compares each
// read of the Store and of its Views with the model, and the whole Store
// after each open and at the end. It closes the Store before it returns.
// The error of a failed run names the seed, and lists the operations.
func Run(open Factory, fsys vfs.FS, o Options) error {
	ops := generate(o)
	r := &runner{open: open, fsys: fsys}
	if err := r.run(ops); err != nil {
		return describe(o.Seed, ops, err)
	}
	return nil
}

// describe adds the seed and the list of operations to the error of a run.
func describe(seed uint64, ops []Op, err error) error {
	return fmt.Errorf("the run of the seed %d failed: %w\nthe operations of the seed %d:\n%s", seed, err, seed, formatOps(ops))
}

// runner gives the operations of a list to a Store and to the model.
type runner struct {
	open Factory
	fsys vfs.FS
	// at, when it is not nil, is called before each operation with its
	// index, and before the last Close of the Store with the number of the
	// operations.
	at func(i int)
	// starting, when it is not nil, is called before each Flush and each
	// Close of the Store. durable, when it is not nil, is called after each
	// of them returned, with the number of the batches that are durable.
	starting func()
	durable  func(batches int)
	// flushing and flushed, when they are not nil, are called at the start
	// and at the end of each flush of the Store, from BeforeFlush and
	// AfterFlush of its options, with the number of the batches that are
	// durable after the flush. The goroutine of the flush calls them.
	flushing func()
	flushed  func(batches int)

	// s is the Store while it is open, and h holds the batches.
	s kv.Store
	h History
	// views holds the Views that are open, by their numbers.
	views map[int]openView
}

// openView is a View that is open, its Cursor, and the number of the
// batches before it. Each scan of the View reads the Cursor too, so the
// Cursor reads the ranges of the list in the order of the list, forward and
// back, while the Store writes and runs steps.
type openView struct {
	v       kv.View
	c       cursor.RangeCursor
	batches int
}

// run gives the operations of ops, and closes the Store at the end.
func (r *runner) run(ops []Op) (err error) {
	r.views = map[int]openView{}
	if r.s, err = r.open(r.fsys, dir, r.options()); err != nil {
		return fmt.Errorf("open the store: %w", err)
	}
	defer func() {
		if r.s != nil {
			err = errors.Join(err, r.s.Close())
		}
	}()
	if err := r.checkAll("after the open"); err != nil {
		return err
	}
	for i, o := range ops {
		r.mark(i)
		if err := r.do(o); err != nil {
			return fmt.Errorf("operation %d, %v: %w", i, o, err)
		}
	}
	r.mark(len(ops))
	if err := r.checkAll("at the end"); err != nil {
		return err
	}
	return r.close()
}

// options returns the options of an open of the Store: BeforeFlush and
// AfterFlush tell flushing and flushed of each flush. The Store numbers its
// batches from 1 at each open, after the batches of the run so far.
func (r *runner) options() kv.Options {
	base := r.h.Batches()
	return kv.Options{
		BeforeFlush: func() error {
			if r.flushing != nil {
				r.flushing()
			}
			return nil
		},
		AfterFlush: func(durable uint64) {
			if r.flushed != nil {
				r.flushed(base + int(durable))
			}
		},
	}
}

// mark calls at, when it is not nil.
func (r *runner) mark(i int) {
	if r.at != nil {
		r.at(i)
	}
}

// start calls starting, when it is not nil.
func (r *runner) start() {
	if r.starting != nil {
		r.starting()
	}
}

// madeDurable calls durable, when it is not nil, with the number of the
// batches that are durable.
func (r *runner) madeDurable(batches int) {
	if r.durable != nil {
		r.durable(batches)
	}
}

// close closes the Store and its Views.
func (r *runner) close() error {
	if err := r.drain(); err != nil {
		return err
	}
	for _, n := range slices.Sorted(maps.Keys(r.views)) {
		if err := r.views[n].c.Close(); err != nil {
			return fmt.Errorf("close the cursor of view %d: %w", n, err)
		}
	}
	s := r.s
	r.s = nil
	clear(r.views)
	r.start()
	if err := s.Close(); err != nil {
		return fmt.Errorf("close the store: %w", err)
	}
	r.madeDurable(r.h.Batches())
	return nil
}

// step runs the work of a Stepper, and checks that the durable applied
// record names a batch of the run.
func (r *runner) step(st Stepper) error {
	if err := st.Step(); err != nil {
		return fmt.Errorf("step: %w", err)
	}
	record, err := st.DurableApplied()
	if err != nil {
		return fmt.Errorf("read the durable applied record: %w", err)
	}
	n, err := batchOf(record)
	switch {
	case err != nil:
		return mismatch("after a step, %v", err)
	case n > r.h.Batches():
		return mismatch("after a step, the durable applied record names batch %d, and the run wrote %d batches", n, r.h.Batches())
	}
	return nil
}

// drain runs the steps of a Stepper until each batch is durable, so that a
// Flush or a Close that follows has nothing to make durable, also for a
// Stepper with no owner of its own that would flush for the Flush. It does
// nothing for a Store that is not a Stepper.
func (r *runner) drain() error {
	st, ok := r.s.(Stepper)
	if !ok {
		return nil
	}
	for range stepsMax {
		record, err := st.DurableApplied()
		if err != nil {
			return fmt.Errorf("read the durable applied record: %w", err)
		}
		n, err := batchOf(record)
		if err != nil {
			return mismatch("%v", err)
		}
		if n == r.h.Batches() {
			return nil
		}
		if err := r.step(st); err != nil {
			return err
		}
	}
	return fmt.Errorf("after %d steps, the store does not hold each of the %d batches durable", stepsMax, r.h.Batches())
}

// do gives the operation o to the Store and to the model.
func (r *runner) do(o Op) error {
	switch o.Kind {
	case OpWrite:
		record := appliedRecord(r.h.Batches() + 1)
		var b kv.Batch
		for _, w := range o.Writes {
			switch w.Kind {
			case Set:
				b.Set(w.Key, w.Value)
			case Delete:
				b.Delete(w.Key)
			case DeleteRange:
				b.DeleteRange(w.Key, w.End)
			default:
				return fmt.Errorf("the write %v has an unknown kind", w)
			}
		}
		b.SetApplied(record)
		var err error
		if bw, ok := r.s.(BatchWriter); ok {
			err = bw.WriteBatch(o.Writes, record)
		} else {
			err = r.s.Write(&b)
		}
		if err != nil {
			return fmt.Errorf("write: %w", err)
		}
		r.h.Add(o.Writes, record)
	case OpFlush:
		if err := r.drain(); err != nil {
			return err
		}
		r.start()
		if err := r.s.Flush(); err != nil {
			return fmt.Errorf("flush: %w", err)
		}
		r.madeDurable(r.h.Batches())
	case OpStep:
		if st, ok := r.s.(Stepper); ok {
			return r.step(st)
		}
	case OpAdvance:
		if a, ok := r.s.(Advancer); ok {
			if err := a.Advance(o.Advance); err != nil {
				return fmt.Errorf("advance the clock: %w", err)
			}
		}
	case OpView:
		if _, ok := r.views[o.View]; ok || o.View < 1 {
			return fmt.Errorf("the list opens view %d while it is open, or gives it a number less than 1", o.View)
		}
		v, err := r.s.View()
		if err != nil {
			return fmt.Errorf("open a view: %w", err)
		}
		c, err := v.Cursor()
		if err != nil {
			return errors.Join(fmt.Errorf("open the cursor of a view: %w", err), v.Close())
		}
		r.views[o.View] = openView{v: v, c: c, batches: r.h.Batches()}
	case OpGet, OpScan:
		return r.read(o)
	case OpCloseView:
		v, ok := r.views[o.View]
		if !ok {
			return fmt.Errorf("the list closes view %d, which is not open", o.View)
		}
		delete(r.views, o.View)
		if err := v.c.Close(); err != nil {
			return errors.Join(fmt.Errorf("close the cursor of view %d: %w", o.View, err), v.v.Close())
		}
		if err := v.v.Close(); err != nil {
			return fmt.Errorf("close view %d: %w", o.View, err)
		}
	case OpReopen:
		if err := r.close(); err != nil {
			return err
		}
		s, err := r.open(r.fsys, dir, r.options())
		if err != nil {
			return fmt.Errorf("open the store again: %w", err)
		}
		r.s = s
		return r.checkAll("after the open")
	default:
		return fmt.Errorf("the operation has an unknown kind")
	}
	return nil
}

// read compares a read of an OpGet or of an OpScan with the model, and the
// applied record of the same reader.
func (r *runner) read(o Op) error {
	var reader kv.Reader = r.s
	var cursor cursor.RangeCursor
	applied := r.s.Applied
	batches := r.h.Batches()
	if o.View != 0 {
		v, ok := r.views[o.View]
		if !ok {
			return fmt.Errorf("the list reads view %d, which is not open", o.View)
		}
		reader, cursor, applied, batches = v.v, v.c, v.v.Applied, v.batches
	}
	who := fmt.Sprintf("%s, of the state after batch %d,", readerName(o.View), batches)
	want := r.h.After(batches)
	if o.Kind == OpGet {
		value, found, err := reader.Get(o.Key)
		if err != nil {
			return fmt.Errorf("get: %w", err)
		}
		wantValue, wantFound := want.Get(o.Key)
		if found != wantFound || string(value) != wantValue {
			return mismatch("%s reads %s at %s, want %s", who, describeValue(value, found), quote(o.Key), describeValue([]byte(wantValue), wantFound))
		}
	} else {
		got, err := scan(reader, o.Lower, o.Upper)
		if err != nil {
			return err
		}
		wantPairs := want.Scan(o.Lower, o.Upper)
		if !slices.Equal(got, wantPairs) {
			return mismatch("%s reads %s, want %s", who, formatPairs(got), formatPairs(wantPairs))
		}
		wantRev := want.ScanReverse(o.Lower, o.Upper)
		gotRev, err := scanReverse(reader, o.Lower, o.Upper)
		if err != nil {
			return err
		}
		if !slices.Equal(gotRev, wantRev) {
			return mismatch("%s reverse-reads %s, want %s", who, formatPairs(gotRev), formatPairs(wantRev))
		}
		if cursor != nil {
			if got, err = scan(cursor, o.Lower, o.Upper); err != nil {
				return fmt.Errorf("the cursor: %w", err)
			}
			if !slices.Equal(got, wantPairs) {
				return mismatch("the cursor of %s reads %s, want %s", who, formatPairs(got), formatPairs(wantPairs))
			}
			if gotRev, err = scanReverse(cursor, o.Lower, o.Upper); err != nil {
				return fmt.Errorf("the cursor: %w", err)
			}
			if !slices.Equal(gotRev, wantRev) {
				return mismatch("the cursor of %s reverse-reads %s, want %s", who, formatPairs(gotRev), formatPairs(wantRev))
			}
		}
	}
	return checkApplied(who, applied, want.Applied())
}

// checkAll compares every key of the Store, and its applied record, with
// the state after the last batch.
func (r *runner) checkAll(when string) error {
	batches := r.h.Batches()
	who := fmt.Sprintf("%s, the store, of the state after batch %d,", when, batches)
	got, err := scan(r.s, nil, nil)
	if err != nil {
		return fmt.Errorf("%s: %w", when, err)
	}
	if want := r.h.After(batches).Scan(nil, nil); !slices.Equal(got, want) {
		return mismatch("%s holds %s, want %s", who, formatPairs(got), formatPairs(want))
	}
	gotRev, err := scanReverse(r.s, nil, nil)
	if err != nil {
		return fmt.Errorf("%s: %w", when, err)
	}
	if wantRev := r.h.After(batches).ScanReverse(nil, nil); !slices.Equal(gotRev, wantRev) {
		return mismatch("%s reverse-holds %s, want %s", who, formatPairs(gotRev), formatPairs(wantRev))
	}
	return checkApplied(who, r.s.Applied, r.h.After(batches).Applied())
}

// checkApplied compares the applied record that applied returns with want.
func checkApplied(who string, applied func() ([]byte, error), want []byte) error {
	record, err := applied()
	if err != nil {
		return fmt.Errorf("read the applied record: %w", err)
	}
	if (record == nil) != (want == nil) || !bytes.Equal(record, want) {
		return mismatch("%s has the applied record %s, want %s", who, quote(record), quote(want))
	}
	return nil
}

// scan returns the pairs that reader reads from lower up to upper.
func scan(reader interface {
	Scan(lower, upper []byte, fn func(key, value []byte) error) error
}, lower, upper []byte) ([]Pair, error) {
	var got []Pair
	if err := reader.Scan(lower, upper, func(k, v []byte) error {
		got = append(got, Pair{string(k), string(v)})
		return nil
	}); err != nil {
		return nil, fmt.Errorf("scan: %w", err)
	}
	return got, nil
}

// scanReverse returns the pairs that reader reads from lower up to upper in
// reverse key order.
func scanReverse(reader interface {
	ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error
}, lower, upper []byte) ([]Pair, error) {
	var got []Pair
	if err := reader.ScanReverse(lower, upper, func(k, v []byte) error {
		got = append(got, Pair{string(k), string(v)})
		return nil
	}); err != nil {
		return nil, fmt.Errorf("scan reverse: %w", err)
	}
	return got, nil
}

// batchOf returns the number of the batch whose applied record is record,
// or 0 for a nil record.
func batchOf(record []byte) (int, error) {
	if record == nil {
		return 0, nil
	}
	s, ok := strings.CutPrefix(string(record), "batch ")
	n, err := strconv.Atoi(s)
	if !ok || err != nil || n < 1 {
		return 0, fmt.Errorf("the applied record %s names no batch", quote(record))
	}
	return n, nil
}

// describeValue describes the value of a key for a message.
func describeValue(value []byte, found bool) string {
	if !found {
		return "no value"
	}
	return quote(value)
}
