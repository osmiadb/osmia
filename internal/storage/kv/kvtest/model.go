// Package kvtest checks a kv.Store against a reference model.
//
// The model is a sorted list of keys and values in memory, with the applied
// record of the last batch. A History keeps the state of the model after
// each batch. Generate makes a list of operations on a Store from a seed.
// Run gives each operation to a Store and to the model, and compares each
// read. In the test-only build, Record runs the operations on a
// vfs.Recording, and CheckStop stops the disk at one boundary of the
// recording, opens the Store again, and compares it with the model.
//
// A Store whose owner runs its work in steps is a Stepper. The lists have
// operations that run the steps, which the other Stores ignore. A Store
// whose clock the runner moves is an Advancer. The lists have operations
// that advance the clock, which the other Stores ignore. The runner learns
// of each flush of a Store from BeforeFlush and AfterFlush of the options
// that it gives the Store.
//
// The package fails no test itself. Each check returns its failure, so that
// a test can run the checks of many boundaries on several goroutines.
package kvtest

import (
	"bytes"
	"cmp"
	"slices"
	"strings"
)

// Pair is a key and its value.
type Pair struct {
	Key, Value string
}

// Model is the state of a Store: its keys and values in the order of the
// keys, and its applied record. The zero Model is the state of a Store that
// got no batch. A Model does not change: Apply returns a new Model.
type Model struct {
	// pairs are the keys and their values, sorted by key, each key once.
	pairs []Pair
	// applied is the applied record of the last batch that had one, or nil.
	applied []byte
}

// Apply returns the state after a batch of the writes, in their order, with
// the applied record. A nil record keeps the record of m.
func (m Model) Apply(writes []Write, applied []byte) Model {
	pairs := slices.Clone(m.pairs)
	for _, w := range writes {
		switch w.Kind {
		case Set:
			i, found := find(pairs, w.Key)
			p := Pair{string(w.Key), string(w.Value)}
			if found {
				pairs[i] = p
			} else {
				pairs = slices.Insert(pairs, i, p)
			}
		case Delete:
			if i, found := find(pairs, w.Key); found {
				pairs = slices.Delete(pairs, i, i+1)
			}
		case DeleteRange:
			pairs = slices.DeleteFunc(pairs, func(p Pair) bool { return inRange(p.Key, w.Key, w.End) })
		}
	}
	if applied == nil {
		applied = m.applied
	}
	return Model{pairs: pairs, applied: bytes.Clone(applied)}
}

// Get returns the value at key. found is false when key has no value.
func (m Model) Get(key []byte) (value string, found bool) {
	i, found := find(m.pairs, key)
	if !found {
		return "", false
	}
	return m.pairs[i].Value, true
}

// Scan returns the pairs from lower up to upper, in the order of the keys.
// lower is in the range, and upper is not. A nil upper is after every key.
func (m Model) Scan(lower, upper []byte) []Pair {
	var out []Pair
	for _, p := range m.pairs {
		if inRange(p.Key, lower, upper) {
			out = append(out, p)
		}
	}
	return out
}

// ScanReverse returns the pairs from lower up to upper, in the reverse order
// of the keys. lower is in the range, and upper is not. A nil upper is after
// every key.
func (m Model) ScanReverse(lower, upper []byte) []Pair {
	out := m.Scan(lower, upper)
	slices.Reverse(out)
	return out
}

// Applied returns the applied record, or nil when no batch had one.
func (m Model) Applied() []byte { return m.applied }

// find returns the index of key in pairs, or the index where key would be.
func find(pairs []Pair, key []byte) (int, bool) {
	return slices.BinarySearchFunc(pairs, string(key), func(p Pair, k string) int { return cmp.Compare(p.Key, k) })
}

// inRange reports whether key is from lower up to upper. A nil upper is
// after every key.
func inRange(key string, lower, upper []byte) bool {
	return key >= string(lower) && (upper == nil || key < string(upper))
}

// History is the list of the states of a Store: the state after each batch.
// The zero History has no batch.
type History struct {
	// after[i] is the state after the first i+1 batches.
	after []Model
}

// Add adds a batch of the writes with the applied record.
func (h *History) Add(writes []Write, applied []byte) {
	h.after = append(h.after, h.After(h.Batches()).Apply(writes, applied))
}

// Batches returns the number of the batches.
func (h *History) Batches() int { return len(h.after) }

// After returns the state after the first i batches. After(0) is the state
// of a Store that got no batch.
func (h *History) After(i int) Model {
	if i == 0 {
		return Model{}
	}
	return h.after[i-1]
}

// formatPairs describes pairs for a message.
func formatPairs(pairs []Pair) string {
	parts := make([]string, len(pairs))
	for i, p := range pairs {
		parts[i] = quote([]byte(p.Key)) + ": " + quote([]byte(p.Value))
	}
	return "{" + strings.Join(parts, ", ") + "}"
}
