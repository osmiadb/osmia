// Package gate tracks node-wide WAL and unapplied entry byte counts in front
// of Journal.Append.
//
// Invariants:
//   - Gate.mu is a leaf mutex. No method holds Gate.mu while calling OnPress.
//   - wal equals seeded bytes plus accepted Take deltas minus Free deltas, and
//     never goes negative.
//   - unapplied equals accepted Take deltas minus Applied deltas, and never
//     goes negative.
//   - opened is created lazily only when Take is rejected while the gate is
//     open. It is closed once when neither configured limit is reached after
//     Free or Applied, or when Close runs.
//   - After Close, Take charges no bytes and returns an already-closed Opened
//     channel, Close is a no-op, and Press skips OnPress.
package gate

import (
	"fmt"
	"math"
	"sync"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

// WALCapFactor multiplies the checkpoint start threshold to derive the WAL
// cap enforced by Gate.
const WALCapFactor = 3

// WALCapFromStart returns WALCapFactor * start for a positive checkpoint
// start threshold. It panics if start is not positive or overflows int64.
func WALCapFromStart(start int64) int64 {
	if start <= 0 {
		panic(fmt.Sprintf("gate.WALCapFromStart: start threshold must be positive, got %d", start))
	}
	if start > math.MaxInt64/WALCapFactor {
		panic(fmt.Sprintf("gate.WALCapFromStart: start threshold %d overflows int64", start))
	}
	return WALCapFactor * start
}

// entryHeaderSize matches the fixed per-entry WAL header size in walformat.
// Keeping this value here lets packages that cannot import walformat share one
// measure of WAL entry bytes.
const entryHeaderSize = 16

// EntryBytes returns the WAL byte cost of data: the fixed entry header plus
// len(data), excluding the enclosing frame header.
func EntryBytes(data []byte) int64 {
	return entryHeaderSize + int64(len(data))
}

// Config configures optional limits and pressure notification for a Gate. A
// None limit disables that limit. When present, a limit must be positive.
type Config struct {
	WALLimit opt.Val[int64]
	MemLimit opt.Val[int64]
	OnPress  func()
}

var closedChan = func() chan struct{} {
	c := make(chan struct{})
	close(c)
	return c
}()

// Gate accounts for pending WAL bytes and unapplied accepted entry bytes
// across the shards of one node. Its methods are safe for concurrent use.
type Gate struct {
	walLimit opt.Val[int64]
	memLimit opt.Val[int64]
	onPress  func()

	mu        sync.Mutex
	wal       int64
	unapplied int64
	closed    bool
	opened    chan struct{}
}

// New constructs a Gate with the limits and callback in cfg.
func New(cfg Config) *Gate {
	if lim, ok := cfg.WALLimit.Get(); ok && lim <= 0 {
		panic(fmt.Sprintf("gate.New: WAL limit must be positive, got %d", lim))
	}
	if lim, ok := cfg.MemLimit.Get(); ok && lim <= 0 {
		panic(fmt.Sprintf("gate.New: memory limit must be positive, got %d", lim))
	}
	return &Gate{
		walLimit: cfg.WALLimit,
		memLimit: cfg.MemLimit,
		onPress:  cfg.OnPress,
	}
}

// Seed adds recovered pending WAL bytes to wal without adding to unapplied.
func (g *Gate) Seed(n int64) {
	if n < 0 {
		panic(fmt.Sprintf("gate.Seed: negative byte count %d", n))
	}
	g.mu.Lock()
	g.wal += n
	g.mu.Unlock()
}

// Take reserves n bytes if no active limit is reached. While wal is below
// WALLimit and unapplied is below MemLimit, Take accepts one entry regardless
// of n so an entry larger than the limit cannot starve. When full or closed,
// Take charges no bytes and returns Full with a channel that closes when room
// may be available or the gate closes.
func (g *Gate) Take(n int64) opt.Val[logentry.Full] {
	if n < 0 {
		panic(fmt.Sprintf("gate.Take: negative byte count %d", n))
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return opt.Some(logentry.Full{Opened: closedChan})
	}
	if g.fullLocked() {
		if g.opened == nil {
			g.opened = make(chan struct{})
		}
		return opt.Some(logentry.Full{Opened: g.opened})
	}
	g.wal += n
	g.unapplied += n
	return opt.None[logentry.Full]()
}

// Applied releases n bytes of unapplied accepted entries and closes Opened if
// no active limit remains reached.
func (g *Gate) Applied(n int64) {
	if n < 0 {
		panic(fmt.Sprintf("gate.Applied: negative byte count %d", n))
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if n > g.unapplied {
		panic(fmt.Sprintf("gate.Applied: releasing %d bytes exceeds unapplied %d", n, g.unapplied))
	}
	g.unapplied -= n
	g.maybeOpenLocked()
}

// Free releases n bytes of pending WAL entries and closes Opened if no active
// limit remains reached.
func (g *Gate) Free(n int64) {
	if n < 0 {
		panic(fmt.Sprintf("gate.Free: negative byte count %d", n))
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if n > g.wal {
		panic(fmt.Sprintf("gate.Free: freeing %d bytes exceeds wal %d", n, g.wal))
	}
	g.wal -= n
	g.maybeOpenLocked()
}

// SetOnPress sets the callback invoked by Press outside Gate.mu.
func (g *Gate) SetOnPress(fn func()) {
	g.mu.Lock()
	g.onPress = fn
	g.mu.Unlock()
}

// Press invokes OnPress outside Gate.mu unless Close has already run.
func (g *Gate) Press() {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return
	}
	fn := g.onPress
	g.mu.Unlock()
	if fn != nil {
		fn()
	}
}

// Close marks the gate closed and closes any open Full.Opened channel. Close
// is idempotent.
func (g *Gate) Close() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return
	}
	g.closed = true
	if g.opened != nil {
		close(g.opened)
		g.opened = nil
	}
}

// WALBytes returns the current pending WAL byte count.
func (g *Gate) WALBytes() int64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.wal
}

// UnappliedBytes returns the current unapplied accepted entry byte count.
func (g *Gate) UnappliedBytes() int64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.unapplied
}

func (g *Gate) fullLocked() bool {
	if lim, ok := g.walLimit.Get(); ok && g.wal >= lim {
		return true
	}
	if lim, ok := g.memLimit.Get(); ok && g.unapplied >= lim {
		return true
	}
	return false
}

func (g *Gate) maybeOpenLocked() {
	if g.opened != nil && !g.fullLocked() {
		close(g.opened)
		g.opened = nil
	}
}
