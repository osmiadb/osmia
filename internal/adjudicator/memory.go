package adjudicator

import (
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/process/memlimit"
)

// share binds the caches to their pool of b, and reserves the history in b
// only when this term owns it. When waitApplied is nil, every entry counts as
// applied.
func (a *Adjudicator) share(b *memlimit.Budget, ownHistory bool) {
	if b == nil {
		return
	}
	pool := b.Caches()
	bm, st, cons := pool.Account(), pool.Account(), pool.Account()
	a.accounts = []*memlimit.Account{bm, st, cons}
	if ownHistory {
		hist := b.Reservation()
		a.accounts = append(a.accounts, hist)
		a.hist.Reserve(hist)
	}
	waitApplied := a.waitApplied
	applied := func(lsn logentry.LSN) bool { return waitApplied == nil || closed(waitApplied(lsn)) }
	a.bitmaps.pool, a.bitmaps.mem, a.bitmaps.applied = pool, bm, applied
	a.streams.cache.Share(pool, st, applied)
	a.streams.cons.pool, a.streams.cons.mem = pool, cons
}
