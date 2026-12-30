package engine

import (
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
)

// Start is the time at which each TestClock starts.
var Start = time.Date(2026, time.March, 1, 0, 0, 0, 0, time.UTC)

// TestClock is a clock that a test moves. It starts at Start, and moves only
// when the test moves it. It is safe for concurrent use.
type TestClock struct {
	mu      sync.Mutex
	t       time.Time
	elapsed time.Duration
}

// NewTestClock returns a TestClock at Start.
func NewTestClock() *TestClock { return &TestClock{t: Start} }

// WallNow returns the wall-clock time of the clock.
func (c *TestClock) WallNow() clock.Wall {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.WallOf(c.t)
}

// MonoNow returns the monotonic reading of the clock.
func (c *TestClock) MonoNow() clock.Mono {
	c.mu.Lock()
	defer c.mu.Unlock()
	return clock.MonoFromElapsed(c.elapsed)
}

// Advance moves the clock forward by d.
func (c *TestClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
	c.elapsed += d
}

// Set moves the clock to t, also back. A backward move leaves the monotonic
// reading unchanged.
func (c *TestClock) Set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if d := t.Sub(c.t); d > 0 {
		c.elapsed += d
	}
	c.t = t
}

// CheckFiles returns an error unless the directory of e holds exactly the
// manifest of the current state, the files that it names and the files that
// the states of the snapshots open name, the lock file, and the temporary
// area when it exists. The temporary area must hold exactly the files of the
// moved memtables that the snapshots open hold.
func CheckFiles(e *Engine, open []*Snapshot) error { return e.checkFiles(open) }

func (e *Engine) checkFiles(open []*Snapshot) error {
	cur := e.versions.current()
	names, err := e.fs.List(e.path)
	if err != nil {
		return err
	}
	want := map[string]bool{manifest.Name(cur.Generation()): true, manifest.LockName: true}
	for _, f := range cur.Files() {
		want[f.Name.String()] = true
	}
	for _, s := range open {
		for _, f := range s.state.Files() {
			want[f.Name.String()] = true
		}
	}
	if err := e.checkTemp(names, open); err != nil {
		return err
	}
	var extra []string
	for _, n := range names {
		if !want[n] && n != manifest.TempDir {
			extra = append(extra, n)
		}
		delete(want, n)
	}
	if len(extra) > 0 || len(want) > 0 {
		var missing []string
		for n := range want {
			missing = append(missing, n)
		}
		slices.Sort(missing)
		return fmt.Errorf("the directory %s has the names %q that nothing keeps, and lacks the names %q", e.path, extra, missing)
	}
	return nil
}
