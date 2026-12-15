package kvcache

import (
	"bytes"
	"fmt"
	"maps"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/testkit/choice"
)

// windowModel is what a Window must report: the keys of its range in the
// state (truth), the keys of its base, the keys that the run removed, and
// the keys whose last change was an Insert.
type windowModel struct {
	truth     state
	base      []string
	removed   map[string]bool
	inserted  map[string]bool
	loaded    bool
	complete  bool
	truncated bool
}

// view returns the keys of the range after the changes that the window has:
// the keys of the base that the run did not remove, and the inserted keys.
func (m *windowModel) view() []commitrequest.KeyValue {
	var out []commitrequest.KeyValue
	for _, k := range slices.Sorted(maps.Keys(m.truth)) {
		inBase := m.loaded && !m.truncated && slices.Contains(m.base, k) && !m.removed[k]
		if inBase || m.inserted[k] {
			out = append(out, commitrequest.KeyValue{Key: []byte(k), Value: []byte(m.truth[k])})
		}
	}
	return out
}

func (m *windowModel) lastBase() []byte {
	if len(m.base) == 0 {
		return nil
	}
	return []byte(m.base[len(m.base)-1])
}

type windowCoverage struct {
	unheld, empty, wrapped, unbounded, cut int
}

func runWindowModel(src *choice.Source, steps int) (cov windowCoverage, err error) {
	keys := modelKeys[:12]
	sp := span("k00", "k30")
	m := &windowModel{truth: state{}, removed: map[string]bool{}, inserted: map[string]bool{}}
	for _, k := range keys {
		if src.Bool() {
			m.truth[k] = "v0"
		}
	}
	w := NewWindow(sp)
	if w.ID() != WindowID(sp) || !bytes.Equal(w.Span().Start, sp.Start) {
		return cov, fmt.Errorf("NewWindow has the ID %q and the start %q", w.ID(), w.Span().Start)
	}
	if src.IntN(4) != 0 {
		all := slices.Sorted(maps.Keys(m.truth))
		n := src.IntN(len(all) + 1)
		m.base, m.loaded, m.complete = all[:n], true, n == len(all)
		var base []commitrequest.KeyValue
		for _, k := range m.base {
			base = append(base, commitrequest.KeyValue{Key: []byte(k), Value: []byte(m.truth[k])})
		}
		w.Load(base, m.complete)
	}
	src.Repeat("step", steps, func(i int) {
		if err != nil {
			return
		}
		k := choice.Pick(src, keys)
		_, present := m.truth[k]
		switch op := src.IntN(12); {
		case op < 3 && !present:
			v := fmt.Sprintf("v%d", i+1)
			w.Insert([]byte(k), []byte(v))
			m.truth[k], m.inserted[k] = v, true
		case op < 3:
			v := fmt.Sprintf("v%d", i+1)
			w.Remove([]byte(k))
			w.Insert([]byte(k), []byte(v))
			m.removed[k] = true
			m.truth[k], m.inserted[k] = v, true
		case op < 6:
			w.Remove([]byte(k))
			delete(m.truth, k)
			m.removed[k], m.inserted[k] = true, false
		case op < 7:
			w.Truncate()
			m.truth, m.inserted, m.truncated = state{}, map[string]bool{}, true
		case op < 9:
			n := src.IntN(len(keys) + 2)
			want := m.view()
			want = want[:min(n, len(want))]
			if got := w.Peek(n); !sameEntries(got, want) {
				err = fmt.Errorf("step %d: Peek(%d) = %q, want %q", i, n, got, want)
			}
		case !m.loaded && !m.truncated:
		case op < 10:
			err = m.checkFirst(w, &cov)
		default:
			var pos []byte
			if src.Bool() {
				pos = []byte(k)
			}
			err = m.checkFrom(w, pos, src.IntN(len(keys)+2), &cov)
		}
		if err == nil {
			err = m.checkTruth(w)
		}
		if err != nil {
			err = fmt.Errorf("step %d: %w", i, err)
		}
	})
	return cov, err
}

func (m *windowModel) checkFirst(w *Window, cov *windowCoverage) error {
	kv, found, holds := w.First()
	live := false
	for _, k := range m.base {
		live = live || !m.removed[k]
	}
	wantHolds := m.truncated || m.complete || live
	if holds != wantHolds {
		return fmt.Errorf("First holds = %v, want %v", holds, wantHolds)
	}
	if !holds {
		cov.unheld++
		return nil
	}
	view := m.view()
	if found != (len(view) > 0) || (found && !sameEntries([]commitrequest.KeyValue{kv}, view[:1])) {
		return fmt.Errorf("First = %q, %v; the keys are %q", kv.Key, found, view)
	}
	if !found {
		cov.empty++
	}
	return nil
}

func (m *windowModel) checkFrom(w *Window, pos []byte, n int, cov *windowCoverage) error {
	entries, next, holds := w.From(pos, n)
	all := m.view()
	cut := len(all) > n
	all = all[:min(n, len(all))]
	done := m.complete || m.truncated
	last := m.lastBase()
	if !done && pos != nil && (last == nil || bytes.Compare(pos, last) > 0) {
		if holds {
			return fmt.Errorf("From(%q) holds past the last key %q of a base that is not complete", pos, last)
		}
		cov.unheld++
		return nil
	}
	if !holds {
		return fmt.Errorf("From(%q, %d) does not hold", pos, n)
	}
	var want []commitrequest.KeyValue
	for _, e := range all {
		if pos == nil || bytes.Compare(e.Key, pos) >= 0 {
			want = append(want, e)
		}
	}
	var wantNext []byte
	if !done {
		wantNext = append(slices.Clone(last), 0)
	}
	if !sameEntries(entries, want) || !bytes.Equal(next, wantNext) {
		return fmt.Errorf("From(%q, %d) = %q, %q; want %q, %q", pos, n, entries, next, want, wantNext)
	}
	if cut {
		cov.cut++
		return nil
	}
	var truth []commitrequest.KeyValue
	for _, k := range slices.Sorted(maps.Keys(m.truth)) {
		if (pos == nil || k >= string(pos)) && (next == nil || k < string(next)) {
			truth = append(truth, commitrequest.KeyValue{Key: []byte(k), Value: []byte(m.truth[k])})
		}
	}
	var got []commitrequest.KeyValue
	for _, e := range entries {
		if next == nil || bytes.Compare(e.Key, next) < 0 {
			got = append(got, e)
		}
	}
	if !sameEntries(got, truth) {
		return fmt.Errorf("From(%q, %d) gives %q before %q, the state %q", pos, n, got, next, truth)
	}
	if next == nil {
		cov.unbounded++
	} else if len(entries) > len(got) {
		cov.wrapped++
	}
	return nil
}

// checkTruth checks that the keys of the window agree with the state: all of
// them when the base is complete or the range truncated, and up to the last
// key of the base otherwise.
func (m *windowModel) checkTruth(w *Window) error {
	if w.Loaded() != m.loaded || w.Complete() != m.complete || w.Truncated() != m.truncated {
		return fmt.Errorf("window loaded/complete/truncated = %v/%v/%v, want %v/%v/%v", w.Loaded(), w.Complete(), w.Truncated(), m.loaded, m.complete, m.truncated)
	}
	if !m.loaded && !m.truncated {
		return nil
	}
	got := w.Peek(len(modelKeys))
	last := m.lastBase()
	for _, k := range slices.Sorted(maps.Keys(m.truth)) {
		if m.complete || m.truncated || (last != nil && k <= string(last)) {
			i := slices.IndexFunc(got, func(e commitrequest.KeyValue) bool { return string(e.Key) == k })
			if i < 0 || string(got[i].Value) != m.truth[k] {
				return fmt.Errorf("the window lacks the key %q of the state, or holds another value", k)
			}
		}
	}
	for _, e := range got {
		if v, ok := m.truth[string(e.Key)]; !ok || v != string(e.Value) {
			return fmt.Errorf("the window holds the key %q, which the state does not", e.Key)
		}
	}
	for _, e := range w.Inserted() {
		if !m.inserted[string(e.Key)] {
			return fmt.Errorf("Inserted holds %q, which the run did not insert last", e.Key)
		}
	}
	return nil
}

// A Window reports the keys of its range after the changes as a model of
// its base, its removed keys, and its inserted keys says, and agrees with
// the state where its base reaches.
func TestWindowMatchesAModel(t *testing.T) {
	const steps = 60
	var total windowCoverage
	for seed := range uint64(200) {
		src := choice.FromSeed(seed)
		cov, err := runWindowModel(src, steps)
		if err != nil {
			reportShrunk(t, fmt.Sprintf("seed %d", seed), src.Encode(), err, func(s *choice.Source) error {
				_, err := runWindowModel(s, steps)
				return err
			})
		}
		total.unheld += cov.unheld
		total.empty += cov.empty
		total.wrapped += cov.wrapped
		total.unbounded += cov.unbounded
		total.cut += cov.cut
	}
	for name, n := range map[string]int{
		"read past the base": total.unheld, "empty range": total.empty, "From with an inserted key past the base": total.wrapped,
		"From to the end of the range": total.unbounded, "From cut by its count": total.cut,
	} {
		if n == 0 {
			t.Errorf("no run reached a %s", name)
		}
	}
}

// FuzzWindow runs the model test of Window with the choices of the fuzz
// input.
func FuzzWindow(f *testing.F) {
	f.Add(choice.FromSeed(0).Encode())
	f.Fuzz(func(t *testing.T, data []byte) {
		if _, err := runWindowModel(choice.FromBytes(data), 60); err != nil {
			t.Fatal(err)
		}
	})
}
