package engine

import (
	"bytes"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/datafile"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
)

func initMergeSources(srcs []base.Iterator) (*merge, error) {
	if len(srcs) == 0 {
		return nil, nil
	}
	m := newMerge(srcs, false)
	for i, src := range srcs {
		if src.First() {
			m.items[i] = src.Item()
			m.h.Push(i)
			continue
		}
		if err := src.Err(); err != nil {
			return nil, base.JoinErr(err, closeSources(srcs))
		}
	}
	return m, nil
}

func closeSources(srcs []base.Iterator) error {
	var err error
	for _, src := range srcs {
		err = base.JoinErr(err, src.Close())
	}
	return err
}

// shadowCursor streams keys from all places newer than a target rewrite place
// within span, allowing StepRewrite to drop shadowed KindValue, KindValueRef,
// and KindDelete items without adding methods to Engine.
type shadowCursor struct {
	srcs []base.Iterator
	m    *merge
}

func newShadowCursor(e *Engine, cur *manifest.State, at place, span base.Range) (*shadowCursor, error) {
	var srcs []base.Iterator
	if at.level == 0 {
		runs := cur.Runs(0)
		for i := len(runs) - 1; i > at.run; i-- {
			srcs = append(srcs, &runIter{e: e, run: runs[i], bounds: span, cache: datafile.PeekCache{}})
		}
	} else {
		runs := cur.Runs(0)
		for i := len(runs) - 1; i >= 0; i-- {
			srcs = append(srcs, &runIter{e: e, run: runs[i], bounds: span, cache: datafile.PeekCache{}})
		}
		for level := 1; level < at.level; level++ {
			for _, r := range cur.Runs(level) {
				srcs = append(srcs, &runIter{e: e, run: r, bounds: span, cache: datafile.PeekCache{}})
			}
		}
	}
	m, err := initMergeSources(srcs)
	if err != nil {
		return nil, err
	}
	if m == nil {
		return &shadowCursor{}, nil
	}
	return &shadowCursor{srcs: srcs, m: m}, nil
}

// covers reports whether any newer place contains key. Callers must pass keys
// in strictly increasing order.
func (sc *shadowCursor) covers(key []byte) (bool, error) {
	if sc.m == nil {
		return false, nil
	}
	for {
		top, ok := sc.m.h.Peek()
		if !ok {
			return false, nil
		}
		c := bytes.Compare(sc.m.items[top].Key, key)
		if c > 0 {
			return false, nil
		}
		if c == 0 {
			return true, nil
		}
		if sc.m.srcs[top].Next() {
			sc.m.items[top] = sc.m.srcs[top].Item()
			sc.m.h.Fix(0)
			continue
		}
		if err := sc.m.srcs[top].Err(); err != nil {
			return false, err
		}
		sc.m.h.Pop()
	}
}

func (sc *shadowCursor) Close() error { return closeSources(sc.srcs) }

// olderCursor streams exact keys from all places older than a target rewrite
// place within span, tracking the minimum Verified timestamp across every older
// data file that actually holds a queried key.
type olderCursor struct {
	srcs  []base.Iterator
	iters []*runIter
	m     *merge
}

func newOlderCursor(e *Engine, cur *manifest.State, older place, span base.Range) (*olderCursor, error) {
	var srcs []base.Iterator
	var iters []*runIter
	addRun := func(r *manifest.Run) {
		ri := &runIter{e: e, run: r, bounds: span, cache: datafile.PeekCache{}}
		srcs = append(srcs, ri)
		iters = append(iters, ri)
	}
	from := older.level + 1
	if older.level == 0 {
		runs := cur.Runs(0)
		if !level0AsLevel {
			for i := range min(older.run, len(runs)) {
				addRun(runs[i])
			}
		}
		from = 1
	}
	for level := from; level < manifest.NumLevels; level++ {
		for _, r := range cur.Runs(level) {
			addRun(r)
		}
	}
	m, err := initMergeSources(srcs)
	if err != nil {
		return nil, err
	}
	if m == nil {
		return &olderCursor{}, nil
	}
	return &olderCursor{srcs: srcs, iters: iters, m: m}, nil
}

func runIterVerified(r *runIter) opt.Val[time.Time] {
	ss := r.run.Slices()
	if !r.at || r.i < 0 || r.i >= len(ss) {
		return opt.None[time.Time]()
	}
	f, ok := r.run.File(ss[r.i].File)
	if !ok {
		return opt.None[time.Time]()
	}
	return f.Verified
}

// lookup reports whether any older place actually holds key, along with the
// minimum non-zero Verified timestamp across all older data files holding key.
// Callers must pass keys in strictly increasing order.
func (oc *olderCursor) lookup(key []byte) (held bool, minVerified opt.Val[time.Time], err error) {
	if oc.m == nil {
		return false, opt.None[time.Time](), nil
	}
	for {
		top, ok := oc.m.h.Peek()
		if !ok {
			return held, minVerified, nil
		}
		c := bytes.Compare(oc.m.items[top].Key, key)
		if c > 0 {
			return held, minVerified, nil
		}
		if c == 0 {
			held = true
			if v, ok := runIterVerified(oc.iters[top]).Get(); ok && !v.IsZero() {
				if prev, has := minVerified.Get(); !has || v.Before(prev) {
					minVerified = opt.Some(v)
				}
			}
		}
		if oc.m.srcs[top].Next() {
			oc.m.items[top] = oc.m.srcs[top].Item()
			oc.m.h.Fix(0)
			continue
		}
		if err := oc.m.srcs[top].Err(); err != nil {
			return false, opt.None[time.Time](), err
		}
		oc.m.h.Pop()
	}
}

func (oc *olderCursor) Close() error { return closeSources(oc.srcs) }
