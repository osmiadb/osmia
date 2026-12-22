package engine

import (
	"bytes"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/datafile"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
)

// shadowCursor streams keys from all places newer than a target rewrite place
// within span, allowing StepRewrite to drop shadowed KindValue and KindValueRef
// items without adding methods to Engine.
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
	if len(srcs) == 0 {
		return &shadowCursor{}, nil
	}
	m := newMerge(srcs, false)
	for i, src := range srcs {
		if src.First() {
			m.items[i] = src.Item()
			m.h.Push(i)
			continue
		}
		if err := src.Err(); err != nil {
			for _, s := range srcs {
				err = base.JoinErr(err, s.Close())
			}
			return nil, err
		}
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

func (sc *shadowCursor) Close() error {
	var err error
	for _, src := range sc.srcs {
		err = base.JoinErr(err, src.Close())
	}
	return err
}
