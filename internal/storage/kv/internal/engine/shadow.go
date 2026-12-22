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

func newShadowCursor(e *Engine, cur *manifest.State, at place, span base.Range, meter *datafile.ReadMeter) (*shadowCursor, error) {
	var srcs []base.Iterator
	blocks := datafile.MeteredPeekCache{Meter: meter}
	if at.level == 0 {
		runs := cur.Runs(0)
		for i := len(runs) - 1; i > at.run; i-- {
			srcs = append(srcs, &runIter{e: e, run: runs[i], bounds: span, cache: blocks})
		}
	} else {
		runs := cur.Runs(0)
		for i := len(runs) - 1; i >= 0; i-- {
			srcs = append(srcs, &runIter{e: e, run: runs[i], bounds: span, cache: blocks})
		}
		for level := 1; level < at.level; level++ {
			for _, r := range cur.Runs(level) {
				srcs = append(srcs, &runIter{e: e, run: r, bounds: span, cache: blocks})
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
		if sc.m.srcs[top].SeekGE(key) {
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

// olderCursor looks up exact keys in all places older than a target rewrite
// place within span, tracking the minimum Verified timestamp across every older
// data file that actually holds a queried key. It seeks each older run to each
// key, so it reads the blocks on the paths to the keys, not the items between
// them.
type olderCursor struct {
	iters []*runIter
}

func newOlderCursor(e *Engine, cur *manifest.State, older place, span base.Range, meter *datafile.ReadMeter) *olderCursor {
	oc := &olderCursor{}
	blocks := datafile.MeteredPeekCache{Meter: meter}
	addRun := func(r *manifest.Run) {
		oc.iters = append(oc.iters, &runIter{e: e, run: r, bounds: span, cache: blocks})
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
	return oc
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
	for _, it := range oc.iters {
		if !it.SeekGE(key) {
			if err := it.Err(); err != nil {
				return false, opt.None[time.Time](), err
			}
			continue
		}
		if !bytes.Equal(it.Item().Key, key) {
			continue
		}
		held = true
		if v, ok := runIterVerified(it).Get(); ok && !v.IsZero() {
			if prev, has := minVerified.Get(); !has || v.Before(prev) {
				minVerified = opt.Some(v)
			}
		}
	}
	return held, minVerified, nil
}

func (oc *olderCursor) Close() error {
	var err error
	for _, it := range oc.iters {
		err = base.JoinErr(err, it.Close())
	}
	return err
}
