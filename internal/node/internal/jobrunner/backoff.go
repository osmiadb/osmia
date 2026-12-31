package jobrunner

import (
	"maps"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

const (
	backoffBase = retryInterval
	backoffMax  = time.Minute
)

type backoffKey interface{ backoffKey() }

type listKind uint8

const (
	listMetaDDL listKind = iota + 1
	listMetaDML
	listShardActiveDML
	listShardCrossDML
	listShardPendingDDL
)

type pauseBackoff struct{}               // gates the whole step until BackgroundPaused is confirmed false
type listBackoff struct{ kind listKind } // one per discovery list
type sweepBackoff struct{}               // SweepOrphanProgress on Data Shards
type catSyncBackoff struct{}             // SyncAllTo, paired with pendingCatSyncVer
type settlementBackoff struct{}          // table job lease settlement on Data Shards
type jobBackoff struct {                 // per-job stage, progress, or chunk
	kind listKind // the list that discovers the job; pruning selects by it
	ID   ids.JobID
}

func (pauseBackoff) backoffKey()      {}
func (listBackoff) backoffKey()       {}
func (sweepBackoff) backoffKey()      {}
func (catSyncBackoff) backoffKey()    {}
func (settlementBackoff) backoffKey() {}
func (jobBackoff) backoffKey()        {}

type backoffEntry struct {
	streak    int
	notBefore time.Duration
}

type backoffState struct {
	gen               uint64
	entries           map[backoffKey]backoffEntry
	pendingCatSyncVer logentry.LSN
	catSyncSeeded     bool
}

func newBackoffState() backoffState {
	return backoffState{
		entries: map[backoffKey]backoffEntry{},
	}
}

func backoffDelay(streak int) time.Duration {
	delay := backoffBase
	for i := 1; i < streak && delay < backoffMax; i++ {
		delay *= 2
	}
	return min(delay, backoffMax)
}

func (b *backoffState) due(key backoffKey, now time.Duration) bool {
	e, ok := b.entries[key]
	if !ok {
		return true
	}
	return now >= e.notBefore
}

func (b *backoffState) recordExp(gen uint64, key backoffKey, at time.Duration) (delay time.Duration, applied bool) {
	if b.gen != gen {
		return 0, false
	}
	e := b.entries[key]
	e.streak++
	delay = backoffDelay(e.streak)
	e.notBefore = at + delay
	b.entries[key] = e
	return delay, true
}

func (b *backoffState) recordFixed(gen uint64, key backoffKey, at, delay time.Duration) bool {
	if b.gen != gen {
		return false
	}
	e := b.entries[key]
	e.streak = 0
	e.notBefore = at + delay
	b.entries[key] = e
	return true
}

func (b *backoffState) clear(gen uint64, key backoffKey) {
	if b.gen != gen {
		return
	}
	delete(b.entries, key)
}

func (b *backoffState) pruneJobs(gen uint64, kind listKind, keep map[ids.JobID]struct{}) {
	if b.gen != gen {
		return
	}
	maps.DeleteFunc(b.entries, func(k backoffKey, _ backoffEntry) bool {
		jb, ok := k.(jobBackoff)
		if !ok || jb.kind != kind {
			return false
		}
		_, found := keep[jb.ID]
		return !found
	})
}

func (b *backoffState) raiseCatSync(ver logentry.LSN) logentry.LSN {
	b.pendingCatSyncVer = max(b.pendingCatSyncVer, ver)
	return b.pendingCatSyncVer
}

func (b *backoffState) clearCatSyncIfReached(gen uint64, synced logentry.LSN) {
	if b.pendingCatSyncVer <= synced {
		b.pendingCatSyncVer = 0
	}
	if b.gen == gen {
		delete(b.entries, catSyncBackoff{})
	}
}

func (b *backoffState) resetTerm() {
	b.gen++
	clear(b.entries)
	b.catSyncSeeded = false
	// Keep pendingCatSyncVer: it is a committed Meta LSN and the only trigger
	// left to sync the catalog after a terminal job leaves active lists.
}

func (b *backoffState) earliestAfter(now time.Duration) (time.Duration, bool) {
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

func (b *backoffState) jobEntries() int {
	n := 0
	for k := range b.entries {
		if _, ok := k.(jobBackoff); ok {
			n++
		}
	}
	return n
}
