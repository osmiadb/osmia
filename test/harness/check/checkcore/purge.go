package checkcore

import (
	"cmp"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"
)

// ShardTenant identifies one tenant scope on one shard.
type ShardTenant struct {
	Shard  ids.ShardID
	Tenant keyspace.Tenant
}

// CompareShardTenant orders ShardTenant deterministically by shard ID, tenant
// type ID, and tenant ID.
func CompareShardTenant(a, b ShardTenant) int {
	if a.Shard != b.Shard {
		return cmp.Compare(a.Shard, b.Shard)
	}
	return CompareTenant(a.Tenant, b.Tenant)
}

// OpInterval holds the [Invoked, Ended] history event index span of one
// operation.
type OpInterval struct {
	Invoked int
	Ended   int
}

// PurgeRef identifies one purged tenant on its owning shard, optionally paired
// with its WAL purge LSN and client history Op ID.
type PurgeRef struct {
	Tenant   keyspace.Tenant
	ShardID  ids.ShardID
	PurgeLSN opt.Val[logentry.LSN]
	PurgeOp  opt.Val[int]
}

// PurgeWindow records the owning shard, WAL commit LSN (when known), and
// client operation interval (when known) of one purge event.
type PurgeWindow struct {
	ShardID  ids.ShardID
	LSN      opt.Val[logentry.LSN]
	Interval opt.Val[OpInterval]
}

// RecordPurgeLSN inserts lsn into dst[ShardTenant{sid, tn}] while keeping the
// slice sorted and deduplicated.
func RecordPurgeLSN(dst map[ShardTenant][]logentry.LSN, sid ids.ShardID, tn keyspace.Tenant, lsn logentry.LSN) {
	k := ShardTenant{Shard: sid, Tenant: tn}
	if !slices.Contains(dst[k], lsn) {
		dst[k] = append(dst[k], lsn)
		slices.Sort(dst[k])
	}
}

// ResolvePurgeWindows resolves each PurgeRef (plus any uncovered WAL purge
// LSNs for the same ShardTenant) into PurgeWindows keyed by typed
// keyspace.Tenant so distinct tenant types with identical ID strings never
// collide.
func ResolvePurgeWindows(
	ops []history.Op,
	commitOps map[CommitRef]int,
	refs []PurgeRef,
	walPurges map[ShardTenant][]logentry.LSN,
) map[keyspace.Tenant][]PurgeWindow {
	opByID := make(map[int]history.Op, len(ops))
	for _, op := range ops {
		opByID[op.ID] = op
	}
	out := map[keyspace.Tenant][]PurgeWindow{}
	covered := map[ShardTenant]map[logentry.LSN]bool{}
	hasOpOnlyRef := map[ShardTenant]bool{}

	for _, ref := range refs {
		st := ShardTenant{Shard: ref.ShardID, Tenant: ref.Tenant}
		var (
			iv        opt.Val[OpInterval]
			chosenLSN = ref.PurgeLSN
		)
		walLSNs := walPurges[st]
		if opID, ok := ref.PurgeOp.Get(); ok {
			if op, found := opByID[opID]; found {
				iv = opt.Some(OpInterval{Invoked: op.Invoked, Ended: op.Ended})
			}
			// A tenant may be purged more than once, so the commit of this
			// operation decides which purge LSN belongs to it.
			if !chosenLSN.IsSome() {
				for _, lsn := range walLSNs {
					opIdx, ok := commitOps[CommitRef{Shard: ref.ShardID, LSN: lsn}]
					if ok && opIdx >= 0 && opIdx < len(ops) && ops[opIdx].ID == opID {
						chosenLSN = opt.Some(lsn)
						break
					}
				}
			}
		}
		if !iv.IsSome() && commitOps != nil {
			var candidates []logentry.LSN
			if l, ok := ref.PurgeLSN.Get(); ok {
				candidates = append(candidates, l)
			}
			candidates = append(candidates, walLSNs...)
			for _, lsn := range candidates {
				if opIdx, ok := commitOps[CommitRef{Shard: ref.ShardID, LSN: lsn}]; ok && opIdx >= 0 && opIdx < len(ops) {
					op := ops[opIdx]
					iv = opt.Some(OpInterval{Invoked: op.Invoked, Ended: op.Ended})
					if !chosenLSN.IsSome() {
						chosenLSN = opt.Some(lsn)
					}
					break
				}
			}
		}
		if !chosenLSN.IsSome() && len(walLSNs) > 0 {
			chosenLSN = opt.Some(walLSNs[len(walLSNs)-1])
			if iv.IsSome() {
				hasOpOnlyRef[st] = true
			}
		}
		if lsn, ok := chosenLSN.Get(); ok {
			if covered[st] == nil {
				covered[st] = map[logentry.LSN]bool{}
			}
			covered[st][lsn] = true
		}
		out[ref.Tenant] = append(out[ref.Tenant], PurgeWindow{
			ShardID:  ref.ShardID,
			LSN:      chosenLSN,
			Interval: iv,
		})
	}

	// Include any additional WAL purge LSNs not already represented by a
	// PurgeRef (for example, a second purge discovered from WAL range deletes).
	for _, st := range slices.SortedFunc(maps.Keys(walPurges), CompareShardTenant) {
		for _, lsn := range walPurges[st] {
			if covered[st][lsn] {
				continue
			}
			var iv opt.Val[OpInterval]
			if commitOps != nil {
				if opIdx, ok := commitOps[CommitRef{Shard: st.Shard, LSN: lsn}]; ok && opIdx >= 0 && opIdx < len(ops) {
					op := ops[opIdx]
					iv = opt.Some(OpInterval{Invoked: op.Invoked, Ended: op.Ended})
				}
			}
			if !iv.IsSome() && hasOpOnlyRef[st] {
				continue
			}
			out[st.Tenant] = append(out[st.Tenant], PurgeWindow{
				ShardID:  st.Shard,
				LSN:      opt.Some(lsn),
				Interval: iv,
			})
		}
	}
	return out
}

// ReadAfterPurge reports whether op started strictly after at least one purge
// in windows completed (op.Invoked > w.Interval.Ended, or w has no recorded
// Interval; a purge operation with no recorded end never completed) and rewrittenAfter returns false for the latest completed purge
// LSN (or None when any completed purge lacks a recorded LSN). Reads that
// started before or overlapped every purge window return false.
func ReadAfterPurge(op history.Op, windows []PurgeWindow, rewrittenAfter func(latestCompleted opt.Val[logentry.LSN]) bool) bool {
	if len(windows) == 0 {
		return false
	}
	var (
		completed       bool
		missingLSN      bool
		latestCompleted opt.Val[logentry.LSN]
	)
	for _, w := range windows {
		if iv, hasIV := w.Interval.Get(); hasIV && (iv.Ended < 0 || op.Invoked <= iv.Ended) {
			continue
		}
		completed = true
		lsn, hasLSN := w.LSN.Get()
		if !hasLSN {
			missingLSN = true
			continue
		}
		if cur, ok := latestCompleted.Get(); !ok || lsn > cur {
			latestCompleted = opt.Some(lsn)
		}
	}
	if !completed {
		return false
	}
	if missingLSN {
		return !rewrittenAfter(opt.None[logentry.LSN]())
	}
	return !rewrittenAfter(latestCompleted)
}

// FirstLSNInInterval returns the first LSN in list strictly greater than after
// and at most through.
func FirstLSNInInterval(list []logentry.LSN, after, through logentry.LSN) (logentry.LSN, bool) {
	for _, lsn := range list {
		if lsn > after && lsn <= through {
			return lsn, true
		}
	}
	return 0, false
}

// FirstLSNAfter returns the first LSN in list strictly greater than after.
func FirstLSNAfter(list []logentry.LSN, after logentry.LSN) (logentry.LSN, bool) {
	for _, lsn := range list {
		if lsn > after {
			return lsn, true
		}
	}
	return 0, false
}

// HasLSNAfter reports whether list contains any LSN strictly greater than after.
func HasLSNAfter(list []logentry.LSN, after logentry.LSN) bool {
	_, ok := FirstLSNAfter(list, after)
	return ok
}
