package archive

import (
	"bytes"
	"cmp"
	"fmt"
	"maps"
	"math"
	"slices"

	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/opt"
)

func maxBaseCut(bases opt.Val[backupfmt.BaseState]) (backupfmt.UnixNanos, bool) {
	st, ok := bases.Get()
	if !ok || len(st.Bases) == 0 {
		return 0, false
	}
	mx := st.Bases[0].CutTime
	for _, sb := range st.Bases[1:] {
		mx = max(mx, sb.CutTime)
	}
	return mx, true
}

func (d Destination) computeRestorableRange() opt.Val[RestorableRange] {
	type interval struct {
		lo         backupfmt.UnixNanos
		hi         backupfmt.UnixNanos
		restorable bool
	}
	var intervals []interval
	oldestTime, hasOldest := d.oldestTime.Get()
	newerFrom := d.newerHistoryStarts()

	for i := range d.segments {
		seg := &d.segments[i]
		for j := range seg.commits {
			rec := &seg.commits[j]
			if !rec.info.Selectable {
				continue
			}
			hi := rec.info.EffectiveCutTime
			var lo backupfmt.UnixNanos
			switch {
			case i > 0 && j == 0:
				// Times strictly before a takeover's first commit clamp to the
				// parent cut; the takeover commit itself begins at its CutTime.
				lo = rec.info.Commit.CutTime
			case len(intervals) == 0:
				lo = hi
				if hasOldest {
					lo = oldestTime
				} else if mx, ok := maxBaseCut(rec.bases); ok {
					lo = mx
				}
			default:
				prevHi := intervals[len(intervals)-1].hi
				if prevHi == math.MaxInt64 {
					continue
				}
				lo = prevHi + 1
			}
			// A newer history owns every time from its first cut on, so At
			// never resolves such a time in this segment.
			if from, ok := newerFrom[i].Get(); ok {
				if lo >= from {
					continue
				}
				hi = min(hi, from-1) // lo < from, so from-1 does not wrap
			}
			if hi < lo {
				continue
			}
			intervals = append(intervals, interval{lo: lo, hi: hi, restorable: rec.info.ComputedRestorable})
		}
	}

	firstIdx := slices.IndexFunc(intervals, func(iv interval) bool { return iv.restorable })
	if firstIdx < 0 {
		return opt.None[RestorableRange]()
	}
	lastIdx := firstIdx
	for i := firstIdx + 1; i < len(intervals); i++ {
		if intervals[i].restorable {
			lastIdx = i
		}
	}

	var gaps []TimeGap
	inGap := false
	var gapAfter backupfmt.UnixNanos
	for i := firstIdx + 1; i <= lastIdx; i++ {
		iv := intervals[i]
		if !iv.restorable {
			if !inGap {
				inGap = true
				gapAfter = iv.lo - 1
			}
			continue
		}
		if inGap {
			gaps = append(gaps, TimeGap{After: gapAfter, Through: iv.lo - 1})
			inGap = false
		}
	}
	return opt.Some(RestorableRange{
		First: intervals[firstIdx].lo,
		Last:  intervals[lastIdx].hi,
		Gaps:  gaps,
	})
}

// newerHistoryStarts returns, for each segment, the earliest first-commit cut
// time among the segments after it.
func (d Destination) newerHistoryStarts() []opt.Val[backupfmt.UnixNanos] {
	starts := make([]opt.Val[backupfmt.UnixNanos], len(d.segments))
	var earliest opt.Val[backupfmt.UnixNanos]
	for i := len(d.segments) - 1; i >= 0; i-- {
		starts[i] = earliest
		if commits := d.segments[i].commits; len(commits) > 0 {
			first := commits[0].info.Commit.CutTime
			if e, ok := earliest.Get(); ok {
				first = min(first, e)
			}
			earliest = opt.Some(first)
		}
	}
	return starts
}

func (d Destination) locateCommit(place backupfmt.Place) (int, int, bool) {
	for i := range d.segments {
		seg := &d.segments[i]
		for j := range seg.commits {
			if seg.commits[j].info.Commit.Place == place {
				return i, j, true
			}
		}
	}
	return 0, 0, false
}

// resolveCommit walks active segments newest to oldest, clamping eff to
// min(eff, cut.ToTime) at takeover boundaries, and scans each segment's open
// commits linearly for the first commit with CutTime >= eff.
func (d Destination) resolveCommit(t backupfmt.UnixNanos) (segIdx, commitIdx int, eff backupfmt.UnixNanos, reason OutsideReason, ok bool) {
	eff = t
	for i := len(d.segments) - 1; i >= 0; i-- {
		seg := &d.segments[i]
		if len(seg.commits) == 0 {
			continue
		}
		if eff < seg.commits[0].info.Commit.CutTime {
			if i > 0 {
				cut, hasCut := seg.parentCut.Get()
				if !hasCut {
					return 0, 0, eff, OutsideBeforeOldest, false
				}
				eff = min(eff, cut.ToTime)
				continue
			}
			// Oldest open segment with no open parent: times from its base
			// cut through its first commit's cut map to commits[0].
		}
		// Linear scan over each open commit in order (never binary search).
		for j := range seg.commits {
			if seg.commits[j].info.Commit.CutTime >= eff {
				return i, j, eff, "", true
			}
		}
		// Only reachable if eff exceeded the last commit of an ancestor
		// segment despite clamping.
		return 0, 0, eff, OutsideAfterLast, false
	}
	return 0, 0, eff, OutsideBeforeOldest, false
}

// verifyFloorOldestTime independently verifies fl.OldestTime against the
// reader's own time->commit search and returns the oldest time to enforce for
// lookups:
//   - open predecessor prev in the same segment: prev.CutTime == oldest.CutTime
//     is a finding; otherwise expected = prev.CutTime + 1.
//   - seq 1 with an open parent segment: expected = oldest.CutTime.
//   - seq 1 with no open parent segment: expected = max base CutTime (finding
//     if the commit has no bases).
//   - seq > 1 with no open predecessor (closed by Floor.Closed): do not read
//     closed commits; require max base CutTime < fl.OldestTime <= oldest.EffectiveCutTime.
func (d Destination) verifyFloorOldestTime(fl backupfmt.Floor) (opt.Val[backupfmt.UnixNanos], string) {
	segIdx, commitIdx, found := d.locateCommit(fl.Oldest)
	if !found {
		return opt.None[backupfmt.UnixNanos](), fmt.Sprintf("floor oldest commit %v is not on the active lineage", fl.Oldest)
	}
	rec := &d.segments[segIdx].commits[commitIdx]

	var want backupfmt.UnixNanos
	switch {
	case commitIdx > 0:
		prevCut := d.segments[segIdx].commits[commitIdx-1].info.Commit.CutTime
		if prevCut == rec.info.Commit.CutTime {
			return opt.None[backupfmt.UnixNanos](), fmt.Sprintf("floor oldest commit %v shares cut_time %d with preceding commit", fl.Oldest, prevCut)
		}
		if prevCut == math.MaxInt64 {
			return opt.None[backupfmt.UnixNanos](), fmt.Sprintf("commit before floor oldest %v has max int64 cut_time", fl.Oldest)
		}
		want = prevCut + 1
	case rec.info.Commit.Place.Seq == 1 && segIdx > 0:
		want = rec.info.Commit.CutTime
	case rec.info.Commit.Place.Seq == 1:
		mx, ok := maxBaseCut(rec.bases)
		if !ok {
			return opt.None[backupfmt.UnixNanos](), fmt.Sprintf("floor oldest commit %v has no bases", fl.Oldest)
		}
		want = mx
	default:
		// Predecessor is closed by Floor.Closed; never read closed commits.
		mx, ok := maxBaseCut(rec.bases)
		if !ok {
			return opt.None[backupfmt.UnixNanos](), fmt.Sprintf("floor oldest commit %v has no bases", fl.Oldest)
		}
		if fl.OldestTime <= mx || fl.OldestTime > rec.info.EffectiveCutTime {
			return opt.None[backupfmt.UnixNanos](), fmt.Sprintf("floor oldest_time %d outside (%d, %d] for oldest commit %v with closed predecessor", fl.OldestTime, mx, rec.info.EffectiveCutTime, fl.Oldest)
		}
		gotSeg, gotCommit, _, _, ok := d.resolveCommit(fl.OldestTime)
		if !ok || d.segments[gotSeg].commits[gotCommit].info.Commit.Place != fl.Oldest {
			return opt.None[backupfmt.UnixNanos](), fmt.Sprintf("floor oldest_time %d did not map to oldest commit %v", fl.OldestTime, fl.Oldest)
		}
		return opt.Some(fl.OldestTime), ""
	}

	gotSeg, gotCommit, _, _, ok := d.resolveCommit(want)
	if !ok || d.segments[gotSeg].commits[gotCommit].info.Commit.Place != fl.Oldest {
		return opt.None[backupfmt.UnixNanos](), fmt.Sprintf("no time maps to floor oldest commit %v (candidate %d did not map to it)", fl.Oldest, want)
	}
	if (segIdx != 0 || commitIdx != 0) && want > math.MinInt64 {
		pSeg, pCommit, _, _, pOK := d.resolveCommit(want - 1)
		if pOK && d.segments[pSeg].commits[pCommit].info.Commit.Place == fl.Oldest {
			return opt.None[backupfmt.UnixNanos](), fmt.Sprintf("time %d before candidate %d already maps to floor oldest commit %v", want-1, want, fl.Oldest)
		}
	}
	if fl.OldestTime != want {
		return opt.Some(want), fmt.Sprintf("floor oldest_time %d does not match first time %d mapping to oldest commit %v", fl.OldestTime, want, fl.Oldest)
	}
	return opt.Some(want), ""
}

// At resolves t to a Snapshot, OutsideRetention, or NotRestorable by walking
// the active lineage from newest to oldest, clamping t to min(t, cut.ToTime)
// at each takeover boundary, and scanning open commits linearly.
func (d Destination) At(t backupfmt.UnixNanos) LookupResult {
	if len(d.commits) == 0 {
		return OutsideRetention{Time: t, Reason: OutsideBeforeOldest}
	}
	lastCut := d.commits[len(d.commits)-1].EffectiveCutTime
	if t > lastCut {
		return OutsideRetention{Time: t, Reason: OutsideAfterLast}
	}
	if oldestTime, hasOldest := d.oldestTime.Get(); hasOldest {
		if t < oldestTime {
			return OutsideRetention{Time: t, Reason: OutsideBeforeOldest}
		}
	} else if len(d.segments) > 0 && len(d.segments[0].commits) > 0 {
		if minBase, ok := maxBaseCut(d.segments[0].commits[0].bases); ok && t < minBase {
			return OutsideRetention{Time: t, Reason: OutsideBeforeOldest}
		}
	}

	segIdx, commitIdx, eff, reason, ok := d.resolveCommit(t)
	if !ok {
		return OutsideRetention{Time: t, Reason: reason}
	}
	seg := &d.segments[segIdx]
	rec := &seg.commits[commitIdx]
	if !rec.info.Selectable {
		return OutsideRetention{Time: t, Reason: OutsideBeforeOldest}
	}
	if !rec.info.ComputedRestorable {
		return NotRestorable{
			Time:   t,
			Commit: cloneCommitInfo(rec.info),
			Reason: "commit is not restorable",
		}
	}
	return d.buildSnapshot(seg, rec, opt.Some(t), eff)
}

// Latest returns the last restorable commit snapshot, or NoRestorable if no
// selectable commit can be restored.
func (d Destination) Latest() LookupResult {
	for i := len(d.segments) - 1; i >= 0; i-- {
		seg := &d.segments[i]
		for j := len(seg.commits) - 1; j >= 0; j-- {
			rec := &seg.commits[j]
			if rec.info.Selectable && rec.info.ComputedRestorable {
				return d.buildSnapshot(seg, rec, opt.None[backupfmt.UnixNanos](), rec.info.EffectiveCutTime)
			}
		}
	}
	return NoRestorable{}
}

func (d Destination) buildSnapshot(
	seg *segment,
	rec *commitRecord,
	req opt.Val[backupfmt.UnixNanos],
	eff backupfmt.UnixNanos,
) LookupResult {
	st, ok := rec.bases.Get()
	if !ok {
		return NotRestorable{
			Time:   eff,
			Commit: cloneCommitInfo(rec.info),
			Reason: "commit has no base state",
		}
	}
	bases := slices.Clone(st.Bases)
	slices.SortFunc(bases, func(a, b backupfmt.ShardBase) int {
		return cmp.Compare(a.ShardID, b.ShardID)
	})
	shards := make([]ShardSnapshot, 0, len(bases))
	for _, sb := range bases {
		if sb.CutTime > eff {
			return NotRestorable{
				Time:   eff,
				Commit: cloneCommitInfo(rec.info),
				Reason: "shard base cut_time exceeds effective time",
			}
		}
		cm, ok := d.manifests[sb.Manifest.String()]
		if !ok {
			return NotRestorable{
				Time:   eff,
				Commit: cloneCommitInfo(rec.info),
				Reason: "shard manifest is unavailable",
			}
		}
		files := make([]SnapshotFile, 0, len(cm.manifest.Files))
		for _, bf := range cm.manifest.Files {
			objKey, hasObj := bf.Object.Get()
			if !hasObj {
				return NotRestorable{
					Time:   eff,
					Commit: cloneCommitInfo(rec.info),
					Reason: "base file object key is missing",
				}
			}
			cf, exists := d.files[objKey.String()]
			if !exists {
				return NotRestorable{
					Time:   eff,
					Commit: cloneCommitInfo(rec.info),
					Reason: "base file object is unavailable",
				}
			}
			files = append(files, SnapshotFile{
				Meta: bf,
				Data: bytes.Clone(cf.data),
			})
		}
		slices.SortFunc(files, func(a, b SnapshotFile) int {
			return cmp.Compare(a.Meta.Path, b.Meta.Path)
		})
		var frames []WALFrame
		shardMap := seg.frameLookup[sb.ShardID]
		for _, lsn := range slices.Sorted(maps.Keys(shardMap)) {
			if lsn <= sb.CheckpointLSN {
				continue
			}
			ifr := shardMap[lsn]
			if ifr.place.Compare(rec.info.Commit.Place) > 0 {
				continue
			}
			if ifr.frame.Meta.Time > eff {
				continue
			}
			frames = append(frames, WALFrame{
				Offset: ifr.frame.Offset,
				Meta:   ifr.frame.Meta,
				Entry:  bytes.Clone(ifr.frame.Entry),
			})
		}
		manifest := cm.manifest
		manifest.Files = slices.Clone(manifest.Files)
		shards = append(shards, ShardSnapshot{
			ShardID:  sb.ShardID,
			Base:     sb,
			Manifest: manifest,
			Files:    files,
			WAL:      frames,
		})
	}
	return Snapshot{
		RequestedTime: req,
		EffectiveTime: eff,
		Commit:        cloneCommitInfo(rec.info),
		Shards:        shards,
	}
}
