package kvcache

import (
	"bytes"
	"slices"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/keyspace"
)

// Window is a range as a run of decisions changes it: the first keys of the
// range in the state (the base), and the changes of the run. It changes
// neither the state nor a Cache: Replay gives its changes to a Cache when the
// entry of the run commits.
//
// The base is in the order of the keys. The run removes keys of the base by
// marking them, and holds the keys that it inserts apart, in the order of
// the keys. The keys of the range after the changes are the keys of the base
// that are not marked, merged with the inserted keys. When the base is not
// complete, the state can have keys after the last key of the base that come
// before an inserted key.
type Window struct {
	id       string
	span     keyspace.Span
	loaded   bool
	base     []commitrequest.KeyValue
	complete bool
	// skip is the number of the first keys of base that the run removed.
	skip      int
	removed   map[string]bool
	ins       []commitrequest.KeyValue
	truncated bool
	log       []windowOp
}

// windowOp is one change of a range: the write or the deletion of a key, or
// the deletion of every key.
type windowOp struct {
	key, value []byte
	del        bool
	truncate   bool
}

// NewWindow returns a Window of the range span with no base and no change.
func NewWindow(span keyspace.Span) *Window {
	return &Window{id: WindowID(span), span: span}
}

// ID returns WindowID of the range of w.
func (w *Window) ID() string { return w.id }

// Span returns the range of w.
func (w *Window) Span() keyspace.Span { return w.span }

// Load gives w its base: the first keys of its range in the state, in the
// order of the keys, and whether they are all its keys. The caller does not
// change base after it.
func (w *Window) Load(base []commitrequest.KeyValue, complete bool) {
	w.base, w.complete, w.loaded = base, complete, true
}

// Loaded reports whether w has its base.
func (w *Window) Loaded() bool { return w.loaded }

// Base returns the base of w, with the keys that the run removed.
func (w *Window) Base() []commitrequest.KeyValue { return w.base }

// Complete reports whether the base of w holds every key of its range in the
// state.
func (w *Window) Complete() bool { return w.complete }

// Truncated reports whether the run deleted every key of the range.
func (w *Window) Truncated() bool { return w.truncated }

// Inserted returns the keys that the run inserted and did not remove, in the
// order of the keys.
func (w *Window) Inserted() []commitrequest.KeyValue { return w.ins }

// First returns the first key of the range after the changes. w has its base,
// or is truncated. found is false when the range is empty. holds is false
// when the run removed every key of a base that is not complete: the state
// can have more keys, and the caller loads a larger base.
func (w *Window) First() (kv commitrequest.KeyValue, found, holds bool) {
	var b *commitrequest.KeyValue
	if !w.truncated {
		for w.skip < len(w.base) && w.removed[string(w.base[w.skip].Key)] {
			w.skip++
		}
		if w.skip < len(w.base) {
			b = &w.base[w.skip]
		} else if !w.complete {
			return commitrequest.KeyValue{}, false, false
		}
	}
	switch {
	case len(w.ins) > 0 && (b == nil || bytes.Compare(w.ins[0].Key, b.Key) < 0):
		return w.ins[0], true, true
	case b != nil:
		return *b, true, true
	}
	return commitrequest.KeyValue{}, false, true
}

// Peek returns the first keys of the range after the changes, at most n of
// them, from what w has: it reads nothing, and when w is not loaded, or past
// the last key of a base that is not complete, keys of the state can come
// before them.
func (w *Window) Peek(n int) []commitrequest.KeyValue {
	var out []commitrequest.KeyValue
	bi, ii := w.skip, 0
	for len(out) < n {
		var b *commitrequest.KeyValue
		if w.loaded && !w.truncated {
			for bi < len(w.base) && w.removed[string(w.base[bi].Key)] {
				bi++
			}
			if bi < len(w.base) {
				b = &w.base[bi]
			}
		}
		switch {
		case ii < len(w.ins) && (b == nil || bytes.Compare(w.ins[ii].Key, b.Key) < 0):
			out = append(out, w.ins[ii])
			ii++
		case b != nil:
			out = append(out, *b)
			bi++
		default:
			return out
		}
	}
	return out
}

// From returns the keys of the range after the changes from pos, or from its
// start for nil, among the first n keys of Peek, and the key after the last
// key of the base, or nil when the keys end the range. w has its base, or is
// truncated. holds is false when the base has no key at pos or after it and
// the range goes on.
func (w *Window) From(pos []byte, n int) (entries []commitrequest.KeyValue, next []byte, holds bool) {
	all := w.Peek(n)
	done := w.complete || w.truncated
	var last []byte
	if len(w.base) > 0 {
		last = w.base[len(w.base)-1].Key
	}
	if !done && pos != nil && (last == nil || bytes.Compare(pos, last) > 0) {
		return nil, nil, false
	}
	for _, e := range all {
		if pos == nil || bytes.Compare(e.Key, pos) >= 0 {
			entries = append(entries, e)
		}
	}
	if done {
		return entries, nil, true
	}
	return entries, append(bytes.Clone(last), 0), true
}

// Remove deletes key from the range.
func (w *Window) Remove(key []byte) {
	w.log = append(w.log, windowOp{key: key, del: true})
	if i, found := slices.BinarySearchFunc(w.ins, key, compareEntry); found {
		w.ins = slices.Delete(w.ins, i, i+1)
		return
	}
	if w.removed == nil {
		w.removed = map[string]bool{}
	}
	w.removed[string(key)] = true
}

// Insert adds key with value to the range, which does not have key after
// the changes.
func (w *Window) Insert(key, value []byte) {
	w.log = append(w.log, windowOp{key: key, value: value})
	i, _ := slices.BinarySearchFunc(w.ins, key, compareEntry)
	w.ins = slices.Insert(w.ins, i, commitrequest.KeyValue{Key: key, Value: value})
}

// Truncate deletes every key of the range.
func (w *Window) Truncate() {
	w.log = append(w.log, windowOp{truncate: true})
	w.truncated, w.ins, w.removed = true, nil, nil
}
