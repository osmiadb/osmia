//go:build osmiatest

package manifest

import (
	"cmp"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
)

// CheckNames returns an error unless each name in the directory is the
// manifest of the current state, a data file or a value file that a held
// state names, the lock file, or the temporary area (SE-5). With opened, the
// temporary area must also be empty or absent, as Open leaves it. The Dir
// lists the directory under its lock, so a file that a switch or a release
// removes at the same time is either still held, tracked as a removal in
// progress, or not listed. Only the test-only build has it.
func (d *Dir) CheckNames(opened bool) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	names, err := d.fs.List(d.path)
	if err != nil {
		return err
	}
	current := Name(d.current.gen)
	for _, n := range names {
		switch n {
		case current, LockName:
			continue
		case TempDir:
			if !opened {
				continue
			}
			empty, err := d.emptyDir(d.join(TempDir))
			if err != nil {
				return err
			}
			if !empty {
				return fmt.Errorf("the temporary area of the directory %s is not empty after the open (SE-5)", d.path)
			}
			continue
		}
		if _, ok := d.removing[n]; ok {
			continue
		}
		if name, ok := base.ParseFileName(n); ok && d.files[name] > 0 {
			continue
		}
		return fmt.Errorf("the directory %s has the name %s, which is neither the manifest %s, a file that a held state names, the lock file, nor the temporary area (SE-5)", d.path, n, current)
	}
	return nil
}

// HeldStates returns the current state and each state that a hold keeps.
// Only the test-only build has it.
func (d *Dir) HeldStates() []*State {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.SortedFunc(maps.Keys(d.states), func(a, b *State) int { return cmp.Compare(a.gen, b.gen) })
}
