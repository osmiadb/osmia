package chunkrunner

import (
	"maps"
	"time"

	"github.com/osmiadb/osmia/internal/background"
)

type entry struct {
	streak    int
	notBefore time.Duration
}

// ExpDelay returns the exponential backoff delay for streak starting at base
// and capped at maxDelay, avoiding int64 duration overflow.
func ExpDelay(base, maxDelay time.Duration, streak int) time.Duration {
	if base <= 0 || streak <= 0 {
		return 0
	}
	maxDelay = max(maxDelay, base)
	delay := base
	for i := 1; i < streak && delay < maxDelay; i++ {
		if delay > maxDelay/2 {
			return maxDelay
		}
		delay *= 2
	}
	return min(delay, maxDelay)
}

// KeyedBackoff tracks generation-fenced per-key retry deadlines against
// monotonic background.Executor.Elapsed timestamps. Construct instances with
// NewKeyedBackoff and guard access with the caller's mutex.
type KeyedBackoff[K comparable] struct {
	base    time.Duration
	max     time.Duration
	gen     uint64
	entries map[K]entry
}

// NewKeyedBackoff returns an empty KeyedBackoff using base and maxDelay for
// RecordExp delays.
func NewKeyedBackoff[K comparable](base, maxDelay time.Duration) KeyedBackoff[K] {
	return KeyedBackoff[K]{
		base:    base,
		max:     maxDelay,
		entries: map[K]entry{},
	}
}

// Gen returns the current term generation fence.
func (b *KeyedBackoff[K]) Gen() uint64 {
	return b.gen
}

// Due reports whether key has no active backoff deadline after now.
func (b *KeyedBackoff[K]) Due(key K, now time.Duration) bool {
	e, ok := b.entries[key]
	if !ok {
		return true
	}
	return now >= e.notBefore
}

// RecordExp increments key's consecutive failure streak and sets its deadline
// to at + ExpDelay(base, max, streak) when gen matches the current generation.
// It reports (0, false) when gen is stale.
func (b *KeyedBackoff[K]) RecordExp(gen uint64, key K, at time.Duration) (delay time.Duration, applied bool) {
	if b.gen != gen {
		return 0, false
	}
	e := b.entries[key]
	e.streak++
	delay = ExpDelay(b.base, b.max, e.streak)
	e.notBefore = at + delay
	b.entries[key] = e
	return delay, true
}

// RecordFixed resets key's streak to 0 and sets its deadline to at + delay when
// gen matches the current generation. It reports false when gen is stale.
func (b *KeyedBackoff[K]) RecordFixed(gen uint64, key K, at, delay time.Duration) bool {
	if b.gen != gen {
		return false
	}
	b.entries[key] = entry{
		streak:    0,
		notBefore: at + delay,
	}
	return true
}

// Clear removes key's backoff entry when gen matches the current generation.
func (b *KeyedBackoff[K]) Clear(gen uint64, key K) {
	if b.gen != gen {
		return
	}
	delete(b.entries, key)
}

// DeleteFunc deletes every backoff entry for which fn(key) returns true when
// gen matches the current generation.
func (b *KeyedBackoff[K]) DeleteFunc(gen uint64, fn func(K) bool) {
	if b.gen != gen {
		return
	}
	maps.DeleteFunc(b.entries, func(k K, _ entry) bool {
		return fn(k)
	})
}

// ResetTerm increments the term generation fence, clears all backoff entries,
// and returns the new generation.
func (b *KeyedBackoff[K]) ResetTerm() uint64 {
	b.gen++
	clear(b.entries)
	return b.gen
}

// EarliestAfter returns the smallest recorded deadline strictly after now.
func (b *KeyedBackoff[K]) EarliestAfter(now time.Duration) (time.Duration, bool) {
	var (
		minAt time.Duration
		found bool
	)
	for _, e := range b.entries {
		if e.notBefore <= now {
			continue
		}
		if !found || e.notBefore < minAt {
			minAt = e.notBefore
			found = true
		}
	}
	return minAt, found
}

// HasDue reports whether any recorded backoff entry has deadline <= now.
func (b *KeyedBackoff[K]) HasDue(now time.Duration) bool {
	for _, e := range b.entries {
		if e.notBefore <= now {
			return true
		}
	}
	return false
}

// Count returns the number of recorded backoff entries matching fn.
func (b *KeyedBackoff[K]) Count(fn func(K) bool) int {
	n := 0
	for k := range b.entries {
		if fn(k) {
			n++
		}
	}
	return n
}

// NextIdle returns background.Until(at) for the earliest backoff deadline
// strictly after now using the absolute elapsed timestamp at, or
// background.Idle() when none exists.
func (b *KeyedBackoff[K]) NextIdle(now time.Duration) background.Next {
	if at, ok := b.EarliestAfter(now); ok {
		return background.Until(at)
	}
	return background.Idle()
}

// NextAfter returns background.Until(at) using the absolute elapsed timestamp
// at when a backoff deadline strictly after now falls sooner than
// curElapsed + d, or background.After(d) otherwise.
func (b *KeyedBackoff[K]) NextAfter(d, now, curElapsed time.Duration) background.Next {
	if at, ok := b.EarliestAfter(now); ok && at-curElapsed < d {
		return background.Until(at)
	}
	return background.After(d)
}
