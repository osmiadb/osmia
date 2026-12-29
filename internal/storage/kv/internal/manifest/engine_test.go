package manifest

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
)

// engine plays the part of the storage engine that uses a Dir: it writes the
// new files of a step, makes the next state, and switches to it. It holds
// the state in memory, which the switch changes.
type engine struct {
	d     *Dir
	state *State
	r     *rand.Rand
	n     int // the number of the files that the engine wrote
}

func newEngine(d *Dir, seed uint64) *engine {
	return &engine{d: d, state: d.Current(), r: rand.New(rand.NewPCG(seed, 7))}
}

// change is what a step does to the state.
type change struct {
	data, values int             // the numbers of the new data files and value files
	drop         []base.FileName // the files that leave the state
	toLevel6     bool            // the runs of the level 0 move to the level 6
	applied      string          // the new applied record, when it is not empty
}

// write writes a new file of the kind under a temporary name, in two writes,
// and syncs and closes it. It returns the new file and its size.
func (e *engine) write(kind base.FileKind) (NewFile, uint64, error) {
	e.n++
	data := make([]byte, 16+e.r.IntN(48))
	for i := range data {
		data[i] = byte(e.r.Uint32())
	}
	copy(data, fmt.Sprintf("file %d", e.n))
	w, err := e.d.CreateTemp()
	if err != nil {
		return NewFile{}, 0, err
	}
	half := len(data) / 2
	if err := w.Write(data[:half]); err != nil {
		return NewFile{Temp: w.Name(), Name: base.FileNameOf(kind, data)}, uint64(len(data)), errors.Join(err, w.Close())
	}
	if err := w.Write(data[half:]); err != nil {
		return NewFile{Temp: w.Name(), Name: base.FileNameOf(kind, data)}, uint64(len(data)), errors.Join(err, w.Close())
	}
	if err := w.Sync(); err != nil {
		return NewFile{Temp: w.Name(), Name: base.FileNameOf(kind, data)}, uint64(len(data)), errors.Join(err, w.Close())
	}
	err = w.Close()
	return NewFile{Temp: w.Name(), Name: base.FileNameOf(kind, data)}, uint64(len(data)), err
}

// next writes the new files of the change, and returns them and the next
// state.
func (e *engine) next(c change) (*State, []NewFile, error) {
	cur := e.state
	b := cur.Edit()
	if c.applied != "" {
		b.SetApplied([]byte(c.applied))
	}
	// The data files that stay, by their runs.
	var l0 []*Run
	var moved []DataFile
	var movedSlices []base.Slice
	for _, r := range cur.Runs(0) {
		var files []DataFile
		var sl []base.Slice
		for _, f := range r.Files() {
			if !slices.Contains(c.drop, f.Name) {
				files = append(files, f)
			}
		}
		for _, s := range r.Slices() {
			if !slices.Contains(c.drop, s.File) {
				sl = append(sl, s)
			}
		}
		switch {
		case len(sl) == 0:
		case c.toLevel6:
			moved, movedSlices = append(moved, files...), append(movedSlices, sl...)
		case len(sl) == len(r.Slices()):
			l0 = append(l0, r)
		default:
			run, err := NewRun(sl, files)
			if err != nil {
				return nil, nil, err
			}
			l0 = append(l0, run)
		}
	}
	for _, r := range cur.Runs(6) {
		for _, f := range r.Files() {
			if !slices.Contains(c.drop, f.Name) {
				moved = append(moved, f)
			}
		}
		for _, s := range r.Slices() {
			if !slices.Contains(c.drop, s.File) {
				movedSlices = append(movedSlices, s)
			}
		}
	}
	var l6 []*Run
	if len(movedSlices) > 0 {
		slices.SortFunc(movedSlices, func(a, b base.Slice) int { return base.Compare(a.Range.Lower, b.Range.Lower) })
		run, err := NewRun(movedSlices, moved)
		if err != nil {
			return nil, nil, err
		}
		l6 = []*Run{run}
	}
	var news []NewFile
	if c.data > 0 {
		var files []DataFile
		var sl []base.Slice
		for range c.data {
			nf, size, err := e.write(base.DataFile)
			if err != nil {
				return nil, nil, err
			}
			news = append(news, nf)
			key := []byte(fmt.Sprintf("key %06d", e.n))
			rg := base.RangeOf(key, key)
			f := DataFile{Name: nf.Name, Size: size, Items: 1, KeyRanges: []base.Range{rg}}
			files = append(files, f)
			sl = append(sl, base.Slice{File: f.Name, Range: rg})
		}
		run, err := NewRun(sl, files)
		if err != nil {
			return nil, nil, err
		}
		l0 = append(l0, run)
	}
	b.SetRuns(0, l0)
	b.SetRuns(6, l6)
	var vfs []ValueFile
	for _, f := range cur.ValueFiles() {
		if !slices.Contains(c.drop, f.Name) {
			vfs = append(vfs, f)
		}
	}
	id := cur.NextValueFileID()
	for range c.values {
		nf, size, err := e.write(base.ValueFile)
		if err != nil {
			return nil, nil, err
		}
		news = append(news, nf)
		vfs = append(vfs, ValueFile{ID: id, Name: nf.Name, Size: size, Values: 1, ValueBytes: 1, ReferencedBytes: 1, Smallest: []byte("v"), Largest: []byte("v")})
		id++
	}
	b.SetValueFiles(vfs)
	b.SetNextValueFileID(id)
	next, err := b.Build()
	return next, news, err
}

// step makes the change, and switches to the next state.
func (e *engine) step(c change) error {
	next, news, err := e.next(c)
	if err != nil {
		return err
	}
	return e.d.Switch(next, news, func() { e.state = next })
}

// mustStep makes the change, and switches to the next state. Then the Dir
// gives the size of the manifest of that state.
func (e *engine) mustStep(t testing.TB, c change) {
	t.Helper()
	if err := e.step(c); err != nil {
		t.Fatal(err)
	}
	if got, want := e.d.ManifestBytes(), len(e.state.Encode()); got != want {
		t.Fatalf("ManifestBytes = %d after a switch, want the %d bytes of the manifest", got, want)
	}
}

// dataNames returns the names of the data files of the state.
func dataNames(s *State) []base.FileName {
	var out []base.FileName
	for _, f := range s.Files() {
		if f.Name.Kind() == base.DataFile {
			out = append(out, f.Name)
		}
	}
	return out
}

// namesOf returns the names in the directory of the state: its manifest, its
// files, and the lock file, sorted.
func namesOf(s *State) []string {
	out := []string{Name(s.Generation()), LockName}
	for _, f := range s.Files() {
		out = append(out, f.Name.String())
	}
	slices.Sort(out)
	return out
}
