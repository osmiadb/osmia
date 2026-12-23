package backup

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

type recoveryPhase uint8

const (
	recoverWatermarks recoveryPhase = iota
	recoverListBases
	recoverReadManifest
	recoverListWAL
	recoverListIncomplete
	recoverAbortIncomplete
	recoverFinalize
)

type walSpan struct {
	first logentry.LSN
	last  logentry.LSN
	size  int64
}

type manifestSummary struct {
	key       backupfmt.ObjectKey
	lsn       logentry.LSN
	gen       backupfmt.BaseGen
	cutTime   time.Time
	liveBytes int64
}

type retainedBase struct {
	lsn           logentry.LSN
	contiguousEnd logentry.LSN
}

type recoveryState struct {
	phase               recoveryPhase
	shards              []ids.ShardID
	shardIdx            int
	cursor              opt.Val[objstore.PageCursor]
	manifestQueue       []backupfmt.ObjectKey
	manifestIdx         int
	incompletePrefixes  []string
	incompletePrefixIdx int
	incompleteQueue     []objstore.IncompleteUpload
	incompleteIdx       int
	maxSeenGen          map[ids.ShardID]backupfmt.BaseGen
	latestBase          map[ids.ShardID]manifestSummary
	oldestBaseLSN       map[ids.ShardID]logentry.LSN
	baseLSNs            map[ids.ShardID][]logentry.LSN
	walSpans            map[ids.ShardID][]walSpan
	highTime            map[ids.ShardID]opt.Val[time.Time]
}

func (s *Shipper) stepRecovery(ctx context.Context) (bool, error) {
	s.mu.Lock()
	r := s.activeRecovery
	s.mu.Unlock()
	if r == nil {
		r = &recoveryState{
			phase:         recoverWatermarks,
			shards:        s.host.ShardIDs(),
			maxSeenGen:    map[ids.ShardID]backupfmt.BaseGen{},
			latestBase:    map[ids.ShardID]manifestSummary{},
			oldestBaseLSN: map[ids.ShardID]logentry.LSN{},
			baseLSNs:      map[ids.ShardID][]logentry.LSN{},
			walSpans:      map[ids.ShardID][]walSpan{},
			highTime:      map[ids.ShardID]opt.Val[time.Time]{},
		}
		s.mu.Lock()
		s.activeRecovery = r
		s.mu.Unlock()
	}

	myID, err := s.resolveDBID()
	if err != nil {
		return false, err
	}

	switch r.phase {
	case recoverWatermarks:
		data, err := s.store.Get(ctx, s.watermarksKey)
		if err == nil {
			if hdr, payload, derr := backupfmt.DecodeEnvelope(data); derr == nil && hdr.DatabaseID == myID {
				if wm, werr := backupfmt.DecodeNodeWatermarks(payload); werr == nil && wm.DatabaseID == myID {
					for _, sw := range wm.Watermarks {
						if sw.HighTime <= 0 {
							continue
						}
						t := time.Unix(0, int64(sw.HighTime)).UTC()
						if prev, ok := r.highTime[sw.ShardID].Get(); !ok || t.After(prev) {
							r.highTime[sw.ShardID] = opt.Some(t)
						}
					}
				}
			}
		} else if !errors.Is(err, objstore.ErrNotFound) {
			return false, err
		}
		r.phase = recoverListBases
		r.shardIdx = 0
		r.cursor = opt.None[objstore.PageCursor]()
		return true, nil

	case recoverListBases:
		if r.shardIdx >= len(r.shards) {
			r.phase = recoverReadManifest
			r.manifestIdx = 0
			r.cursor = opt.None[objstore.PageCursor]()
			s.fireHook(hookAfterRecoveryList, "", backupfmt.ObjectKey{})
			return true, nil
		}
		shard := r.shards[r.shardIdx]
		page, err := s.store.ListPage(ctx, fmt.Sprintf("shards/%s/bases/", shard), r.cursor, s.listPageSize)
		if err != nil {
			return false, err
		}
		for _, obj := range page.Objects {
			if _, gen, ok := parseBaseKey(obj.Key); ok {
				recordSeenGen(r.maxSeenGen, shard, gen)
				r.manifestQueue = append(r.manifestQueue, obj.Key)
			}
		}
		r.cursor = page.NextCursor
		if !r.cursor.IsSome() {
			r.shardIdx++
		}
		return true, nil

	case recoverReadManifest:
		if r.manifestIdx >= len(r.manifestQueue) {
			r.phase = recoverListWAL
			r.shardIdx = 0
			r.cursor = opt.None[objstore.PageCursor]()
			return true, nil
		}
		key := r.manifestQueue[r.manifestIdx]
		data, err := s.store.Get(ctx, key)
		if errors.Is(err, objstore.ErrNotFound) {
			r.manifestIdx++
			return true, nil
		}
		if err != nil {
			return false, err
		}
		hdr, payload, err := backupfmt.DecodeEnvelope(data)
		if err != nil {
			return false, fmt.Errorf("backup recovery decode manifest %s: %w", key, err)
		}
		if hdr.DatabaseID != myID {
			r.manifestIdx++
			return true, nil
		}
		m, err := backupfmt.DecodeBaseManifest(payload)
		if err != nil {
			return false, fmt.Errorf("backup recovery decode manifest %s payload: %w", key, err)
		}
		if m.DatabaseID != myID {
			r.manifestIdx++
			return true, nil
		}
		recordSeenGen(r.maxSeenGen, m.ShardID, m.Generation)
		var liveBytes int64
		for _, f := range m.Files {
			liveBytes += int64(f.Size)
		}
		sum := manifestSummary{
			key:       key,
			lsn:       m.CheckpointLSN,
			gen:       m.Generation,
			cutTime:   time.Unix(0, int64(m.CutTime)).UTC(),
			liveBytes: liveBytes,
		}
		prev, has := r.latestBase[m.ShardID]
		if !has || sum.lsn > prev.lsn || (sum.lsn == prev.lsn && sum.gen > prev.gen) {
			r.latestBase[m.ShardID] = sum
		}
		if oldest, hasOld := r.oldestBaseLSN[m.ShardID]; !hasOld || m.CheckpointLSN < oldest {
			r.oldestBaseLSN[m.ShardID] = m.CheckpointLSN
		}
		r.baseLSNs[m.ShardID] = append(r.baseLSNs[m.ShardID], m.CheckpointLSN)
		r.manifestIdx++
		return true, nil

	case recoverListWAL:
		if r.shardIdx >= len(r.shards) {
			r.phase = recoverListIncomplete
			r.incompletePrefixes = s.incompletePrefixes()
			r.incompletePrefixIdx = 0
			r.cursor = opt.None[objstore.PageCursor]()
			return true, nil
		}
		shard := r.shards[r.shardIdx]
		page, err := s.store.ListPage(ctx, fmt.Sprintf("shards/%s/wal/", shard), r.cursor, s.listPageSize)
		if err != nil {
			return false, err
		}
		for _, obj := range page.Objects {
			if first, last, ok := parseWALKey(obj.Key); ok {
				r.walSpans[shard] = append(r.walSpans[shard], walSpan{first: first, last: last, size: obj.Size})
			}
		}
		r.cursor = page.NextCursor
		if !r.cursor.IsSome() {
			r.shardIdx++
		}
		return true, nil

	case recoverListIncomplete:
		if r.incompletePrefixIdx >= len(r.incompletePrefixes) {
			if len(r.incompleteQueue) == 0 {
				r.phase = recoverFinalize
			} else {
				r.incompleteIdx = 0
				r.phase = recoverAbortIncomplete
			}
			return true, nil
		}
		prefix := r.incompletePrefixes[r.incompletePrefixIdx]
		page, err := s.store.ListIncompletePage(ctx, prefix, r.cursor, s.listPageSize)
		if err != nil {
			return false, err
		}
		for _, up := range page.Uploads {
			if !s.isOwnedIncompleteKey(r.shards, up.Key) {
				continue
			}
			if shard, gen, ok := parseBaseKeyWithShard(up.Key); ok {
				recordSeenGen(r.maxSeenGen, shard, gen)
			}
			r.incompleteQueue = append(r.incompleteQueue, up)
		}
		r.cursor = page.NextCursor
		if !r.cursor.IsSome() {
			r.incompletePrefixIdx++
			if r.incompletePrefixIdx >= len(r.incompletePrefixes) {
				if len(r.incompleteQueue) == 0 {
					r.phase = recoverFinalize
				} else {
					r.incompleteIdx = 0
					r.phase = recoverAbortIncomplete
				}
			}
		}
		return true, nil

	case recoverAbortIncomplete:
		if r.incompleteIdx >= len(r.incompleteQueue) {
			r.phase = recoverFinalize
			return true, nil
		}
		up := r.incompleteQueue[r.incompleteIdx]
		if err := s.store.AbortIncomplete(ctx, up); err != nil && !errors.Is(err, objstore.ErrNotFound) {
			return false, err
		}
		r.incompleteIdx++
		return true, nil

	case recoverFinalize:
		mono := clock.Monotonic()
		s.mu.Lock()
		for _, shard := range r.shards {
			if maxGen, ok := r.maxSeenGen[shard]; ok {
				s.nextGen[shard] = maxGen + 1
			} else {
				s.nextGen[shard] = 0
			}
			var latestBaseLSN logentry.LSN
			if b, ok := r.latestBase[shard]; ok {
				s.lastBase[shard] = baseRecord{
					cutWall:   b.cutTime,
					cutMono:   mono,
					liveBytes: b.liveBytes,
				}
				latestBaseLSN = b.lsn
			}
			// Compute contiguous shipped prefix starting from the oldest
			// retained base (or LSN 0 when no base exists) so any missing WAL
			// between an older base and a newer base is shipped from local WAL.
			startLSN := r.oldestBaseLSN[shard]
			shipped := contiguousShippedLSN(startLSN, r.walSpans[shard])
			s.shippedLSN[shard] = shipped

			if rawLSNs := r.baseLSNs[shard]; len(rawLSNs) > 0 {
				sorted := slices.Clone(rawLSNs)
				slices.Sort(sorted)
				sorted = slices.Compact(sorted)
				var kept []retainedBase
				for _, lsn := range sorted {
					if lsn > shipped {
						kept = append(kept, retainedBase{
							lsn:           lsn,
							contiguousEnd: contiguousShippedLSN(lsn, r.walSpans[shard]),
						})
					}
				}
				if len(kept) > 0 {
					s.retainedBases[shard] = kept
				} else {
					delete(s.retainedBases, shard)
				}
			}

			var walBytes int64
			for _, sp := range r.walSpans[shard] {
				if sp.last > latestBaseLSN {
					walBytes += sp.size
				}
			}
			s.shippedWALBytesSinceBase[shard] = walBytes

			if t, ok := r.highTime[shard].Get(); ok {
				if cur, hasCur := s.highTime[shard].Get(); !hasCur || t.After(cur) {
					s.highTime[shard] = opt.Some(t)
				}
			}
			s.pendingBaseChecked[shard] = false
		}
		s.recovered = true
		s.activeRecovery = nil
		s.nextWALMono = mono
		s.mu.Unlock()
		s.noteSuccess(ctx, subsysRecovery)
		return true, nil
	default:
		return false, fmt.Errorf("unexpected backup recovery phase %d", r.phase)
	}
}

func recordSeenGen(maxGen map[ids.ShardID]backupfmt.BaseGen, shard ids.ShardID, gen backupfmt.BaseGen) {
	if prev, ok := maxGen[shard]; !ok || gen > prev {
		maxGen[shard] = gen
	}
}

func contiguousShippedLSN(baseLSN logentry.LSN, spans []walSpan) logentry.LSN {
	if len(spans) == 0 {
		return baseLSN
	}
	sorted := slices.Clone(spans)
	slices.SortFunc(sorted, func(a, b walSpan) int {
		if c := cmp.Compare(a.first, b.first); c != 0 {
			return c
		}
		return cmp.Compare(a.last, b.last)
	})
	cur := baseLSN
	for _, sp := range sorted {
		if sp.first <= cur+1 && sp.last > cur {
			cur = sp.last
		}
	}
	return cur
}

func (s *Shipper) incompletePrefixes() []string {
	return []string{
		"shards/",
		s.watermarksKey.String(),
		backupfmt.MarkerKey().String(),
	}
}

func (s *Shipper) isOwnedIncompleteKey(shards []ids.ShardID, key backupfmt.ObjectKey) bool {
	return isShardBackupKey(shards, key) || key == s.watermarksKey || key == backupfmt.MarkerKey()
}

func isShardBackupKey(shards []ids.ShardID, key backupfmt.ObjectKey) bool {
	rest, ok := strings.CutPrefix(key.String(), "shards/")
	if !ok {
		return false
	}
	shardStr, tail, ok := strings.Cut(rest, "/")
	if !ok || !slices.Contains(shards, ids.ShardID(shardStr)) {
		return false
	}
	return strings.HasPrefix(tail, "bases/") ||
		strings.HasPrefix(tail, "wal/") ||
		strings.HasPrefix(tail, "objects/")
}

func parseBaseKeyWithShard(key backupfmt.ObjectKey) (ids.ShardID, backupfmt.BaseGen, bool) {
	rest, ok := strings.CutPrefix(key.String(), "shards/")
	if !ok {
		return "", 0, false
	}
	shardStr, tail, ok := strings.Cut(rest, "/")
	if !ok || !strings.HasPrefix(tail, "bases/") {
		return "", 0, false
	}
	_, gen, ok := parseBaseKey(key)
	if !ok {
		return "", 0, false
	}
	return ids.ShardID(shardStr), gen, true
}

func parseBaseKey(key backupfmt.ObjectKey) (logentry.LSN, backupfmt.BaseGen, bool) {
	rest, ok := strings.CutPrefix(key.String(), "shards/")
	if !ok {
		return 0, 0, false
	}
	_, tail, ok := strings.Cut(rest, "/")
	if !ok {
		return 0, 0, false
	}
	baseRest, ok := strings.CutPrefix(tail, "bases/")
	if !ok {
		return 0, 0, false
	}
	dir, ok := strings.CutSuffix(baseRest, "/manifest.pb")
	if !ok {
		return 0, 0, false
	}
	lsnStr, genStr, ok := strings.Cut(dir, "-")
	if !ok || len(lsnStr) != 20 || len(genStr) != 10 {
		return 0, 0, false
	}
	lsn, err := strconv.ParseUint(lsnStr, 10, 64)
	if err != nil {
		return 0, 0, false
	}
	gen, err := strconv.ParseUint(genStr, 10, 64)
	if err != nil {
		return 0, 0, false
	}
	return logentry.LSN(lsn), backupfmt.BaseGen(gen), true
}

func parseWALKey(key backupfmt.ObjectKey) (logentry.LSN, logentry.LSN, bool) {
	rest, ok := strings.CutPrefix(key.String(), "shards/")
	if !ok {
		return 0, 0, false
	}
	_, tail, ok := strings.Cut(rest, "/")
	if !ok {
		return 0, 0, false
	}
	walRest, ok := strings.CutPrefix(tail, "wal/")
	if !ok {
		return 0, 0, false
	}
	span, ok := strings.CutSuffix(walRest, ".wal")
	if !ok {
		return 0, 0, false
	}
	firstStr, lastStr, ok := strings.Cut(span, "-")
	if !ok || len(firstStr) != 20 || len(lastStr) != 20 {
		return 0, 0, false
	}
	first, err := strconv.ParseUint(firstStr, 10, 64)
	if err != nil {
		return 0, 0, false
	}
	last, err := strconv.ParseUint(lastStr, 10, 64)
	if err != nil {
		return 0, 0, false
	}
	return logentry.LSN(first), logentry.LSN(last), true
}
