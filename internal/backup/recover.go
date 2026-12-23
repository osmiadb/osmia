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
}

type manifestSummary struct {
	key       backupfmt.ObjectKey
	lsn       logentry.LSN
	gen       backupfmt.BaseGen
	cutTime   time.Time
	liveBytes int64
}

type recoveryState struct {
	phase           recoveryPhase
	shards          []ids.ShardID
	shardIdx        int
	manifestQueue   []backupfmt.ObjectKey
	manifestIdx     int
	incompleteQueue []objstore.IncompleteUpload
	incompleteIdx   int
	maxSeenGen      map[ids.ShardID]backupfmt.BaseGen
	hasSeenGen      map[ids.ShardID]bool
	latestBase      map[ids.ShardID]manifestSummary
	hasBase         map[ids.ShardID]bool
	walSpans        map[ids.ShardID][]walSpan
	highTime        map[ids.ShardID]time.Time
}

func (s *Shipper) stepRecovery(ctx context.Context) (bool, error) {
	s.mu.Lock()
	r := s.activeRecovery
	if r == nil {
		r = &recoveryState{
			phase:      recoverWatermarks,
			shards:     s.host.ShardIDs(),
			maxSeenGen: map[ids.ShardID]backupfmt.BaseGen{},
			hasSeenGen: map[ids.ShardID]bool{},
			latestBase: map[ids.ShardID]manifestSummary{},
			hasBase:    map[ids.ShardID]bool{},
			walSpans:   map[ids.ShardID][]walSpan{},
			highTime:   map[ids.ShardID]time.Time{},
		}
		s.activeRecovery = r
	}
	s.mu.Unlock()

	myID, err := s.resolveDBID()
	if err != nil {
		return false, err
	}

	switch r.phase {
	case recoverWatermarks:
		key, err := backupfmt.WatermarksKey(s.writerID)
		if err != nil {
			return false, err
		}
		data, err := s.store.Get(ctx, key)
		if err == nil {
			if hdr, payload, derr := backupfmt.DecodeEnvelope(data); derr == nil && hdr.DatabaseID == myID {
				if wm, werr := backupfmt.DecodeNodeWatermarks(payload); werr == nil && wm.DatabaseID == myID {
					for _, sw := range wm.Watermarks {
						t := time.Unix(0, int64(sw.HighTime)).UTC()
						if t.After(r.highTime[sw.ShardID]) {
							r.highTime[sw.ShardID] = t
						}
					}
				}
			}
		} else if !errors.Is(err, objstore.ErrNotFound) {
			return false, err
		}
		r.phase = recoverListBases
		r.shardIdx = 0
		return true, nil

	case recoverListBases:
		if r.shardIdx >= len(r.shards) {
			r.phase = recoverReadManifest
			r.manifestIdx = 0
			s.fireHook(hookAfterRecoveryList, "", backupfmt.ObjectKey{})
			return true, nil
		}
		shard := r.shards[r.shardIdx]
		objs, err := s.store.List(ctx, fmt.Sprintf("shards/%s/bases/", shard))
		if err != nil {
			return false, err
		}
		for _, obj := range objs {
			if _, gen, ok := parseBaseKey(obj.Key); ok {
				recordSeenGen(r.hasSeenGen, r.maxSeenGen, shard, gen)
				r.manifestQueue = append(r.manifestQueue, obj.Key)
			}
		}
		r.shardIdx++
		return true, nil

	case recoverReadManifest:
		if r.manifestIdx >= len(r.manifestQueue) {
			r.phase = recoverListWAL
			r.shardIdx = 0
			return true, nil
		}
		key := r.manifestQueue[r.manifestIdx]
		r.manifestIdx++
		data, err := s.store.Get(ctx, key)
		if errors.Is(err, objstore.ErrNotFound) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		hdr, payload, err := backupfmt.DecodeEnvelope(data)
		if err != nil || hdr.DatabaseID != myID {
			return true, nil
		}
		m, err := backupfmt.DecodeBaseManifest(payload)
		if err != nil || m.DatabaseID != myID {
			return true, nil
		}
		recordSeenGen(r.hasSeenGen, r.maxSeenGen, m.ShardID, m.Generation)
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
			r.hasBase[m.ShardID] = true
		}
		return true, nil

	case recoverListWAL:
		if r.shardIdx >= len(r.shards) {
			r.phase = recoverListIncomplete
			return true, nil
		}
		shard := r.shards[r.shardIdx]
		objs, err := s.store.List(ctx, fmt.Sprintf("shards/%s/wal/", shard))
		if err != nil {
			return false, err
		}
		for _, obj := range objs {
			if first, last, ok := parseWALKey(obj.Key); ok {
				r.walSpans[shard] = append(r.walSpans[shard], walSpan{first: first, last: last})
			}
		}
		r.shardIdx++
		return true, nil

	case recoverListIncomplete:
		incomplete, err := s.store.ListIncomplete(ctx, "")
		if err != nil {
			return false, err
		}
		for _, up := range incomplete {
			if shard, gen, ok := parseBaseKeyWithShard(up.Key); ok {
				recordSeenGen(r.hasSeenGen, r.maxSeenGen, shard, gen)
			}
		}
		r.incompleteQueue = incomplete
		r.incompleteIdx = 0
		r.phase = recoverAbortIncomplete
		return true, nil

	case recoverAbortIncomplete:
		if r.incompleteIdx >= len(r.incompleteQueue) {
			r.phase = recoverFinalize
			return true, nil
		}
		up := r.incompleteQueue[r.incompleteIdx]
		r.incompleteIdx++
		if err := s.store.AbortIncomplete(ctx, up); err != nil {
			return false, err
		}
		return true, nil

	case recoverFinalize:
		mono := clock.Monotonic()
		s.mu.Lock()
		for _, shard := range r.shards {
			if r.hasSeenGen[shard] {
				s.nextGen[shard] = r.maxSeenGen[shard] + 1
			} else {
				s.nextGen[shard] = 0
			}
			var startLSN logentry.LSN
			if r.hasBase[shard] {
				b := r.latestBase[shard]
				s.hasAnyBase[shard] = true
				s.lastBaseLSN[shard] = b.lsn
				s.lastBaseCutWall[shard] = b.cutTime
				s.lastBaseCutMono[shard] = mono
				s.lastLiveBaseBytes[shard] = b.liveBytes
				startLSN = b.lsn
			}
			s.shippedLSN[shard] = contiguousShippedLSN(startLSN, r.walSpans[shard])
			if t := r.highTime[shard]; t.After(s.highTime[shard]) {
				s.highTime[shard] = t
			}
			s.pendingBaseChecked[shard] = false
		}
		s.recovered = true
		s.activeRecovery = nil
		s.nextWALMono = mono
		s.mu.Unlock()
		return true, nil
	default:
		return false, fmt.Errorf("unexpected backup recovery phase %d", r.phase)
	}
}

func recordSeenGen(has map[ids.ShardID]bool, maxGen map[ids.ShardID]backupfmt.BaseGen, shard ids.ShardID, gen backupfmt.BaseGen) {
	if !has[shard] || gen > maxGen[shard] {
		maxGen[shard] = gen
		has[shard] = true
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
