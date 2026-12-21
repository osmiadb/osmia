package manifest

import (
	"cmp"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// Hold keeps the files that a state names on the disk, until Release. A
// file leaves the disk when no state that a hold keeps names it, and the
// current state does not name it. The Dir counts the holds and removes the
// files under one lock, so it removes each file once.
type Hold struct {
	d        *Dir
	s        *State
	released bool // guarded by d.mu
}

// Hold keeps the files of s on the disk until Release. s must be the current
// state, or a state that another hold keeps: a state that nothing keeps may
// have lost its files, so a hold of it is a defect of the DB, and breaks the
// FS. After Close, Hold returns ErrClosed. After a break of the FS, it
// returns the first error.
func (d *Dir) Hold(s *State) (*Hold, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil, ErrClosed
	}
	if err := d.fs.Err(); err != nil {
		return nil, err
	}
	if d.states[s] == 0 {
		return nil, d.fs.Fail(defect("a hold of the state of the generation %d, which no hold keeps and which is not the current state of the generation %d", s.gen, d.current.gen))
	}
	return d.newHold(s), nil
}

// Release ends the hold, and removes each file that no state keeps any more,
// before it returns. A second Release, and a Release after Close, does
// nothing. After a break of the FS, Release removes nothing, and returns the
// first error.
func (h *Hold) Release() error {
	d := h.d
	d.mu.Lock()
	defer d.mu.Unlock()
	if h.released {
		return nil
	}
	h.released = true
	delete(d.holds, h)
	return d.unhold(h.s)
}

// Copy is a hold of the durable state: the bytes of its manifest, and the
// names and the sizes of the files that the manifest names. Until Release,
// the files stay on the disk. A Copy does not stop a switch.
type Copy struct {
	// Manifest is the manifest of the state. The caller must not change it.
	Manifest []byte
	// Files are the data files and the value files that the manifest names,
	// in the order of their names.
	Files []File
	hold  *Hold
}

// HoldCopy returns a hold of the durable state. After Close, it returns
// ErrClosed. After a break of the FS, it returns the first error.
func (d *Dir) HoldCopy() (*Copy, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil, ErrClosed
	}
	if err := d.fs.Err(); err != nil {
		return nil, err
	}
	return &Copy{Manifest: d.manifest, Files: d.current.Files(), hold: d.newHold(d.current)}, nil
}

// Generation returns the generation of the state of the copy, which names
// its manifest.
func (c *Copy) Generation() uint64 { return c.hold.s.gen }

// Applied returns the applied record of the state of the copy. ok is false
// when the state has no applied record. The caller must not change it.
func (c *Copy) Applied() (record []byte, ok bool) { return c.hold.s.Applied() }

// Release ends the hold of the copy, as Hold.Release does.
func (c *Copy) Release() error { return c.hold.Release() }

// HeldBytes returns the size of the data files and the value files that
// holds and copies keep on the disk, and that the current state does not
// name.
func (d *Dir) HeldBytes() uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.bytes - d.currentBytes
}

// Close releases each hold that is not released, in the order in which the
// Dir made them, and removes the files that only they kept. Then it releases
// the lock file. After a break of the FS, Close removes nothing, releases the
// lock file, and returns the first error. A second Close returns ErrClosed.
func (d *Dir) Close() error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return ErrClosed
	}
	open := slices.SortedFunc(maps.Keys(d.holds), func(a, b *Hold) int { return cmp.Compare(d.holds[a], d.holds[b]) })
	var err error
	for _, h := range open {
		h.released = true
		delete(d.holds, h)
		err = base.JoinErr(err, d.unhold(h.s))
	}
	d.closed = true
	d.mu.Unlock()
	return base.JoinErr(err, d.lock.Close())
}

// newHold returns a new hold of s. The caller holds d.mu.
func (d *Dir) newHold(s *State) *Hold {
	d.hold(s)
	h := &Hold{d: d, s: s}
	d.holds[h] = d.nextHold
	d.nextHold++
	return h
}

// hold counts one more hold of s. The caller holds d.mu.
func (d *Dir) hold(s *State) {
	d.states[s]++
	if d.states[s] > 1 {
		return
	}
	for _, f := range s.Files() {
		d.files[f.Name]++
		if d.files[f.Name] == 1 {
			d.bytes += f.Size
		}
	}
}

// unhold counts one hold of s less. When no hold keeps s, it removes each
// file of s that no other state names, in the order of their names. After a
// break of the FS, it removes nothing, and returns the first error. The
// caller holds d.mu.
func (d *Dir) unhold(s *State) error {
	err := d.fs.Err()
	d.states[s]--
	if d.states[s] > 0 {
		return err
	}
	delete(d.states, s)
	for _, f := range s.Files() {
		d.files[f.Name]--
		if d.files[f.Name] > 0 {
			continue
		}
		delete(d.files, f.Name)
		d.bytes -= f.Size
		if err == nil && d.onRemove != nil {
			err = d.onRemove(f.Name)
		}
		if err == nil && !testport.Defect(defectFilesStay) {
			err = d.fs.Remove(d.Path(f.Name))
		}
	}
	return err
}

// defectFilesStay is the defect switch of the test-only build that keeps
// each data file and value file on the disk when no state keeps it (SE-5).
const defectFilesStay = "files_stay_after_their_state"
