package archive

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"fmt"
	"hash/crc32"
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
)

type readerState struct {
	objs      map[string][]byte
	used      map[string]bool
	dbID      ids.DatabaseID
	destID    backupfmt.DestinationID
	floor     opt.Val[backupfmt.Floor]
	floorKey  string
	histories map[backupfmt.LogIndex]HistoryInfo
	manifests map[string]cachedManifest
	files     map[string]cachedFile
	findings  []Finding
}

func (r *readerState) add(kind FindingKind, obj, format string, args ...any) {
	r.findings = append(r.findings, Finding{
		Kind:    kind,
		Object:  obj,
		Message: fmt.Sprintf(format, args...),
	})
}

// Read parses and independently verifies the backup destination in objs.
// When the log itself cannot be established, Read returns opt.None and the
// log findings. Otherwise Read returns the decoded Destination together with
// any findings discovered across open commits, WAL objects, manifests, and
// base files.
func Read(objs map[string][]byte) (opt.Val[Destination], []Finding) {
	r := &readerState{
		objs:      objs,
		used:      map[string]bool{},
		histories: map[backupfmt.LogIndex]HistoryInfo{},
		manifests: map[string]cachedManifest{},
		files:     map[string]cachedFile{},
	}
	histList, current, identity, logLen, ok := r.readLog()
	if !ok {
		return opt.None[Destination](), r.findings
	}
	segments := r.buildLineage(current)
	var allCommits []CommitInfo
	for i := range segments {
		r.readSegment(&segments[i])
		for _, rec := range segments[i].commits {
			allCommits = append(allCommits, rec.info)
		}
	}
	var unused []string
	for _, k := range slices.Sorted(maps.Keys(objs)) {
		if !r.used[k] {
			unused = append(unused, k)
		}
	}
	d := Destination{
		destID:    r.destID,
		identity:  identity,
		current:   current,
		logLen:    logLen,
		floor:     r.floor,
		histories: histList,
		segments:  segments,
		commits:   allCommits,
		unused:    unused,
		manifests: r.manifests,
		files:     r.files,
	}
	if fl, hasFloor := r.floor.Get(); hasFloor {
		oldestTime, errMsg := d.verifyFloorOldestTime(fl)
		if errMsg != "" {
			r.add(FindingOldestTimeMismatch, r.floorKey, "%s", errMsg)
		}
		if segIdx, commitIdx, found := d.locateCommit(fl.Oldest); found && !d.segments[segIdx].commits[commitIdx].info.ComputedRestorable {
			r.add(FindingInvalidLog, r.floorKey, "floor oldest commit %v is not restorable", fl.Oldest)
		}
		d.oldestTime = oldestTime
	}
	d.restorable = d.computeRestorableRange()
	return opt.Some(d), r.findings
}

func (r *readerState) decodeLogItem(key string) (backupfmt.EnvelopeHeader, backupfmt.Item, bool) {
	hdr, payload, err := backupfmt.DecodeEnvelope(r.objs[key])
	if err != nil {
		r.add(FindingEnvelope, key, "%v", err)
		return backupfmt.EnvelopeHeader{}, nil, false
	}
	item, err := backupfmt.DecodeLogItem(payload)
	if err != nil {
		r.add(FindingInvalidLog, key, "%v", err)
		return backupfmt.EnvelopeHeader{}, nil, false
	}
	return hdr, item, true
}

func (r *readerState) readLog() (histList []HistoryInfo, current backupfmt.HistoryRef, identity ids.DatabaseHistory, logLen backupfmt.LogIndex, ok bool) {
	firstKey := backupfmt.FirstItemKey().String()
	if _, hasFirst := r.objs[firstKey]; !hasFirst {
		for _, k := range slices.Sorted(maps.Keys(r.objs)) {
			if !strings.HasPrefix(k, "log/") {
				continue
			}
			parsed, err := backupfmt.ParseObjectKey(k)
			if err != nil {
				r.add(FindingInvalidLog, k, "invalid log object key: %v", err)
				return nil, backupfmt.HistoryRef{}, ids.DatabaseHistory{}, 0, false
			}
			if _, isItem := backupfmt.ParseLogItemKey(parsed); !isItem {
				r.add(FindingInvalidLog, k, "key under log/ is not a log item key")
				return nil, backupfmt.HistoryRef{}, ids.DatabaseHistory{}, 0, false
			}
		}
		r.add(FindingInvalidLog, firstKey, "destination is missing log item 1")
		return nil, backupfmt.HistoryRef{}, ids.DatabaseHistory{}, 0, false
	}

	hdr1, item1, ok := r.decodeLogItem(firstKey)
	if !ok {
		return nil, backupfmt.HistoryRef{}, ids.DatabaseHistory{}, 0, false
	}
	if item1.ItemIdentity().DatabaseID() != hdr1.DatabaseID {
		r.add(FindingInvalidLog, firstKey, "item database ID %s does not match envelope database ID %s", item1.ItemIdentity().DatabaseID(), hdr1.DatabaseID)
		return nil, backupfmt.HistoryRef{}, ids.DatabaseHistory{}, 0, false
	}
	firstStart, isStart := item1.(backupfmt.StartItem)
	if !isStart {
		r.add(FindingInvalidLog, firstKey, "first log item must be a start item")
		return nil, backupfmt.HistoryRef{}, ids.DatabaseHistory{}, 0, false
	}
	if firstStart.Current.Index != 1 {
		r.add(FindingInvalidLog, firstKey, "start item current index %d does not match log index 1", firstStart.Current.Index)
		return nil, backupfmt.HistoryRef{}, ids.DatabaseHistory{}, 0, false
	}
	if firstStart.Cut.IsSome() {
		r.add(FindingInvalidLog, firstKey, "first log item must not carry a cut")
		return nil, backupfmt.HistoryRef{}, ids.DatabaseHistory{}, 0, false
	}

	r.dbID = hdr1.DatabaseID
	r.destID = backupfmt.DestinationIDOf(firstStart.ID)
	r.used[firstKey] = true
	if fl, hasFl := firstStart.Floor.Get(); hasFl {
		if !r.advanceFloor(firstKey, fl) {
			return nil, backupfmt.HistoryRef{}, ids.DatabaseHistory{}, 0, false
		}
	}
	firstHist := HistoryInfo{
		Ref:      firstStart.Current,
		Identity: firstStart.Identity,
		Cut:      firstStart.Cut,
	}
	r.histories[firstStart.Current.Index] = firstHist
	histList = append(histList, firstHist)
	current = firstStart.Current
	identity = firstStart.Identity
	logLen = 1

	type rawLogEntry struct {
		key string
		idx backupfmt.LogIndex
	}
	var entries []rawLogEntry
	for _, k := range slices.Sorted(maps.Keys(r.objs)) {
		if !strings.HasPrefix(k, "log/") || k == firstKey {
			continue
		}
		parsed, err := backupfmt.ParseObjectKey(k)
		if err != nil {
			r.add(FindingInvalidLog, k, "invalid log object key: %v", err)
			return nil, backupfmt.HistoryRef{}, ids.DatabaseHistory{}, 0, false
		}
		lk, isItem := backupfmt.ParseLogItemKey(parsed)
		if !isItem {
			r.add(FindingInvalidLog, k, "key under log/ is not a log item key")
			return nil, backupfmt.HistoryRef{}, ids.DatabaseHistory{}, 0, false
		}
		dest, hasDest := lk.Destination.Get()
		if !hasDest {
			r.add(FindingInvalidLog, k, "log item at index %d is missing destination ID", lk.Index)
			return nil, backupfmt.HistoryRef{}, ids.DatabaseHistory{}, 0, false
		}
		if dest != r.destID {
			// Late request from another destination log at this place: leave unused with no finding.
			continue
		}
		entries = append(entries, rawLogEntry{key: k, idx: lk.Index})
	}
	slices.SortFunc(entries, func(a, b rawLogEntry) int {
		return cmp.Compare(a.idx, b.idx)
	})
	for i, e := range entries {
		want := backupfmt.LogIndex(i + 2)
		if e.idx != want {
			r.add(FindingInvalidLog, e.key, "log gap: expected index %d, got %d", want, e.idx)
			return nil, backupfmt.HistoryRef{}, ids.DatabaseHistory{}, 0, false
		}
	}

	for _, e := range entries {
		hdr, item, ok := r.decodeLogItem(e.key)
		if !ok {
			return nil, backupfmt.HistoryRef{}, ids.DatabaseHistory{}, 0, false
		}
		if hdr.DatabaseID != r.dbID {
			r.add(FindingEnvelope, e.key, "envelope database ID %s does not match log database ID %s", hdr.DatabaseID, r.dbID)
			return nil, backupfmt.HistoryRef{}, ids.DatabaseHistory{}, 0, false
		}
		if item.ItemIdentity().DatabaseID() != r.dbID {
			r.add(FindingInvalidLog, e.key, "item database ID %s does not match envelope database ID %s", item.ItemIdentity().DatabaseID(), r.dbID)
			return nil, backupfmt.HistoryRef{}, ids.DatabaseHistory{}, 0, false
		}
		r.used[e.key] = true

		switch it := item.(type) {
		case backupfmt.StartItem:
			if it.Current.Index != e.idx {
				r.add(FindingInvalidLog, e.key, "start item current index %d does not match log index %d", it.Current.Index, e.idx)
				return nil, backupfmt.HistoryRef{}, ids.DatabaseHistory{}, 0, false
			}
			if it.Identity.Number() != identity.Number()+1 {
				r.add(FindingInvalidLog, e.key, "takeover history number %d does not follow %d", it.Identity.Number(), identity.Number())
				return nil, backupfmt.HistoryRef{}, ids.DatabaseHistory{}, 0, false
			}
			if cut, hasCut := it.Cut.Get(); hasCut {
				parent, exists := r.histories[cut.History.Index]
				if !exists || parent.Ref.ID != cut.History.ID {
					r.add(FindingInvalidLog, e.key, "takeover cut references unknown history %d-%s", cut.History.Index, cut.History.ID)
					return nil, backupfmt.HistoryRef{}, ids.DatabaseHistory{}, 0, false
				}
			} else {
				want := backupfmt.Place{History: e.idx, Seq: 1}
				fl, hasFl := it.Floor.Get()
				if !hasFl || fl.Closed != want || fl.Oldest != want {
					r.add(FindingInvalidLog, e.key, "takeover start item without cut requires floor closed and oldest at %v", want)
					return nil, backupfmt.HistoryRef{}, ids.DatabaseHistory{}, 0, false
				}
			}
			if fl, hasFl := it.Floor.Get(); hasFl {
				if !r.advanceFloor(e.key, fl) {
					return nil, backupfmt.HistoryRef{}, ids.DatabaseHistory{}, 0, false
				}
			}
			hi := HistoryInfo{
				Ref:      it.Current,
				Identity: it.Identity,
				Cut:      it.Cut,
			}
			r.histories[it.Current.Index] = hi
			histList = append(histList, hi)
			current = it.Current
			identity = it.Identity

		case backupfmt.CloseItem:
			if it.Current != current || it.Identity != identity {
				r.add(FindingInvalidLog, e.key, "close item identity or current history does not match active history")
				return nil, backupfmt.HistoryRef{}, ids.DatabaseHistory{}, 0, false
			}
			if !r.advanceFloor(e.key, it.Floor) {
				return nil, backupfmt.HistoryRef{}, ids.DatabaseHistory{}, 0, false
			}
		}
		logLen = e.idx
	}

	// Mark histories that belong to the active lineage rooted at current.
	lineage := map[backupfmt.LogIndex]bool{}
	walk := current
	for {
		lineage[walk.Index] = true
		hi := r.histories[walk.Index]
		cut, hasCut := hi.Cut.Get()
		if !hasCut {
			break
		}
		if fl, hasFl := r.floor.Get(); hasFl && (backupfmt.Place{History: cut.History.Index, Seq: cut.Seq}).Before(fl.Closed) {
			break
		}
		walk = cut.History
	}
	for i := range histList {
		histList[i].InLineage = lineage[histList[i].Ref.Index]
	}
	return histList, current, identity, logLen, true
}

func (r *readerState) advanceFloor(key string, next backupfmt.Floor) bool {
	if prev, ok := r.floor.Get(); ok {
		if next.Closed.Before(prev.Closed) {
			r.add(FindingInvalidLog, key, "floor closed %v regressed below %v", next.Closed, prev.Closed)
			return false
		}
		if next.Oldest.Before(prev.Oldest) {
			r.add(FindingInvalidLog, key, "floor oldest %v regressed below %v", next.Oldest, prev.Oldest)
			return false
		}
	}
	r.floor = opt.Some(next)
	r.floorKey = key
	return true
}

func (r *readerState) buildLineage(current backupfmt.HistoryRef) []segment {
	var rev []segment
	walk := current
	var childCut opt.Val[backupfmt.Cut]
	for {
		hi := r.histories[walk.Index]
		rev = append(rev, segment{
			history:     hi.Ref,
			parentCut:   hi.Cut,
			childCut:    childCut,
			frameLookup: map[ids.ShardID]map[logentry.LSN]indexedFrame{},
		})
		cut, hasCut := hi.Cut.Get()
		if !hasCut {
			break
		}
		cutPlace := backupfmt.Place{History: cut.History.Index, Seq: cut.Seq}
		if fl, hasFl := r.floor.Get(); hasFl && cutPlace.Before(fl.Closed) {
			break
		}
		childCut = opt.Some(cut)
		walk = cut.History
	}
	slices.Reverse(rev)
	return rev
}

func (r *readerState) readSegment(seg *segment) {
	firstOpen := backupfmt.CommitSeq(1)
	fl, hasFloor := r.floor.Get()
	if hasFloor && fl.Closed.History == seg.history.Index {
		firstOpen = fl.Closed.Seq
	}
	maxSeq := opt.None[backupfmt.CommitSeq]()
	if cc, hasCC := seg.childCut.Get(); hasCC {
		maxSeq = opt.Some(cc.Seq)
	}

	commitPfx := backupfmt.CommitPrefix(r.destID, seg.history)
	type commitEntry struct {
		key string
		seq backupfmt.CommitSeq
	}
	var found []commitEntry
	for _, k := range slices.Sorted(maps.Keys(r.objs)) {
		if !strings.HasPrefix(k, commitPfx) {
			continue
		}
		parsedKey, err := backupfmt.ParseObjectKey(k)
		if err != nil {
			r.add(FindingInvalidCommit, k, "invalid commit key: %v", err)
			continue
		}
		parsed, ok := backupfmt.ParseHistoryObject(parsedKey)
		if !ok {
			r.add(FindingInvalidCommit, k, "unexpected key under commit prefix")
			continue
		}
		co, isCommit := parsed.(backupfmt.CommitObject)
		if !isCommit || co.Destination != r.destID || co.History != seg.history {
			r.add(FindingInvalidCommit, k, "unexpected key under commit prefix")
			continue
		}
		if co.Seq < firstOpen {
			// Ignore closed commits even when their objects remain present.
			continue
		}
		if limit, hasLimit := maxSeq.Get(); hasLimit && co.Seq > limit {
			// Ignore parent commits past the takeover cut; they stay unused.
			continue
		}
		found = append(found, commitEntry{key: k, seq: co.Seq})
	}
	slices.SortFunc(found, func(a, b commitEntry) int {
		return cmp.Compare(a.seq, b.seq)
	})

	if len(found) == 0 {
		if hasFloor && fl.Closed.History == seg.history.Index {
			r.add(FindingMissingObject, commitPfx, "missing commit at closed floor %v", fl.Closed)
		} else if cc, hasCC := seg.childCut.Get(); hasCC {
			r.add(FindingMissingObject, commitPfx, "missing ancestor cut commit %v", backupfmt.Place{History: seg.history.Index, Seq: cc.Seq})
		} else if seg.parentCut.IsSome() {
			r.add(FindingMissingObject, commitPfx, "takeover history %d-%s has no open commit", seg.history.Index, seg.history.ID)
		}
		return
	}

	// Verify contiguous sequence numbers starting at firstOpen (or seq 1).
	if found[0].seq != firstOpen {
		r.add(FindingMissingObject, found[0].key, "first open commit seq is %d, want %d", found[0].seq, firstOpen)
	}
	for i := 1; i < len(found); i++ {
		want := found[i-1].seq + 1
		if found[i].seq != want {
			r.add(FindingMissingObject, found[i].key, "commit seq gap: got %d, want %d", found[i].seq, want)
		}
	}
	if cc, hasCC := seg.childCut.Get(); hasCC && found[len(found)-1].seq != cc.Seq {
		r.add(FindingMissingObject, commitPfx, "ancestor history missing commits up to cut seq %d (last found %d)", cc.Seq, found[len(found)-1].seq)
	}

	var prevID opt.Val[backupfmt.CommitID]
	var prevSeq backupfmt.CommitSeq
	var prevCutTime opt.Val[backupfmt.UnixNanos]
	var curBases opt.Val[backupfmt.BaseState]
	sawBases := false
	basesBySeq := map[backupfmt.CommitSeq]backupfmt.BaseState{}

	for _, e := range found {
		r.used[e.key] = true
		hdr, payload, err := backupfmt.DecodeEnvelope(r.objs[e.key])
		if err != nil {
			r.add(FindingEnvelope, e.key, "%v", err)
			prevID = opt.None[backupfmt.CommitID]()
			prevSeq = e.seq
			continue
		}
		if hdr.DatabaseID != r.dbID {
			r.add(FindingEnvelope, e.key, "commit envelope database ID %s does not match log database ID %s", hdr.DatabaseID, r.dbID)
		}
		commit, cid, err := backupfmt.DecodeCommit(payload)
		if err != nil {
			r.add(FindingInvalidCommit, e.key, "%v", err)
			prevID = opt.None[backupfmt.CommitID]()
			prevSeq = e.seq
			continue
		}
		if commit.Place.History != seg.history.Index || commit.Place.Seq != e.seq {
			r.add(FindingInvalidCommit, e.key, "commit place %v does not match key %d/%d", commit.Place, seg.history.Index, e.seq)
		}
		if pID, hasPrev := prevID.Get(); hasPrev && e.seq == prevSeq+1 {
			gotPrev, hasGot := commit.PreviousCommitID.Get()
			if !hasGot || gotPrev != pID {
				r.add(FindingCommitIDChain, e.key, "previous_commit_id mismatch at %v: got %v, want %s", commit.Place, gotPrev, pID)
			}
		}
		prevOpenCut := prevCutTime
		if prevCut, hasPrevCut := prevOpenCut.Get(); hasPrevCut && commit.CutTime < prevCut {
			r.add(FindingInvalidCommit, e.key, "commit cut_time %d regressed below previous %d", commit.CutTime, prevCut)
		}
		prevID = opt.Some(cid)
		prevSeq = e.seq
		prevCutTime = opt.Some(commit.CutTime)

		if pc, hasPC := seg.parentCut.Get(); hasPC && e.seq == 1 && commit.CutTime < pc.ToTime {
			r.add(FindingCutMismatch, e.key, "takeover first commit %v cut_time %d precedes parent cut to_time %d", commit.Place, commit.CutTime, pc.ToTime)
		}
		if cc, hasCC := seg.childCut.Get(); hasCC && e.seq == cc.Seq {
			if cid != cc.CommitID {
				r.add(FindingCutMismatch, e.key, "cut commit %v ID %s does not match cut.CommitID %s", commit.Place, cid, cc.CommitID)
			}
			if cc.ToTime > commit.CutTime {
				r.add(FindingCutMismatch, e.key, "cut to_time %d exceeds cut commit %v cut_time %d", cc.ToTime, commit.Place, commit.CutTime)
			}
		}

		selectable := !hasFloor || !commit.Place.Before(fl.Oldest)
		curBases, sawBases = r.advanceBases(e.key, seg.history, firstOpen, selectable, commit, curBases, sawBases, basesBySeq)

		commitFrames := r.readCommitWAL(e.key, seg, commit, prevOpenCut)
		if selectable {
			if st, hasSt := curBases.Get(); hasSt {
				r.verifyCommitBases(e.key, seg, commit, st, fl, hasFloor)
			}
		} else if st, hasSt := curBases.Get(); hasSt {
			for _, sb := range st.Bases {
				if sb.CutTime > commit.CutTime {
					r.add(FindingBaseAfterCut, e.key, "shard %q base cut_time %d exceeds commit cut_time %d", sb.ShardID, sb.CutTime, commit.CutTime)
				}
			}
		}

		computedRestorable := false
		if selectable {
			computedRestorable = r.computeCommitRestorable(e.key, seg, commit, curBases, prevOpenCut)
			if commit.Restorable && !computedRestorable {
				r.add(FindingFalseRestorable, e.key, "commit %v is marked restorable but cannot be restored", commit.Place)
			}
		}

		effCut := commit.CutTime
		if cc, hasCC := seg.childCut.Get(); hasCC && cc.ToTime < effCut {
			effCut = cc.ToTime
		}
		seg.commits = append(seg.commits, commitRecord{
			info: CommitInfo{
				History:            seg.history,
				Key:                e.key,
				ID:                 cid,
				Commit:             commit,
				Selectable:         selectable,
				MarkedRestorable:   commit.Restorable,
				ComputedRestorable: computedRestorable,
				EffectiveCutTime:   effCut,
				Frames:             commitFrames,
			},
			bases: cloneBaseStateOpt(curBases),
		})
	}
}

func (r *readerState) advanceBases(
	key string,
	hist backupfmt.HistoryRef,
	firstOpen backupfmt.CommitSeq,
	selectable bool,
	commit backupfmt.Commit,
	cur opt.Val[backupfmt.BaseState],
	sawBases bool,
	basesBySeq map[backupfmt.CommitSeq]backupfmt.BaseState,
) (opt.Val[backupfmt.BaseState], bool) {
	switch b := commit.Bases.(type) {
	case backupfmt.NoBases:
		if sawBases {
			r.add(FindingInvalidCommit, key, "commit %v has NoBases after earlier base state", commit.Place)
		}
		return opt.None[backupfmt.BaseState](), sawBases
	case backupfmt.NewBases:
		st := cloneBaseState(b.State)
		basesBySeq[commit.Place.Seq] = st
		return opt.Some(st), true
	case backupfmt.BasesAt:
		if b.Seq < firstOpen {
			if selectable {
				r.add(FindingClosedBaseRef, key, "commit %v BasesAt references closed commit %d-%s seq %d", commit.Place, hist.Index, hist.ID, b.Seq)
			}
			return opt.None[backupfmt.BaseState](), true
		}
		ref, ok := basesBySeq[b.Seq]
		if !ok {
			r.add(FindingInvalidCommit, key, "commit %v BasesAt seq %d does not hold NewBases", commit.Place, b.Seq)
			return cur, true
		}
		curSt, hasCur := cur.Get()
		if !hasCur || !equalBaseStates(curSt, ref) {
			r.add(FindingBasesMismatch, key, "commit %v BasesAt seq %d disagrees with sequentially tracked base state", commit.Place, b.Seq)
		}
		return cur, true
	default:
		r.add(FindingInvalidCommit, key, "commit %v has unknown Bases shape %T", commit.Place, commit.Bases)
		return opt.None[backupfmt.BaseState](), sawBases
	}
}

func (r *readerState) readCommitWAL(commitKey string, seg *segment, commit backupfmt.Commit, prevOpenCut opt.Val[backupfmt.UnixNanos]) []CommitFrame {
	endByShard := make(map[ids.ShardID]logentry.LSN, len(commit.Ends))
	for _, se := range commit.Ends {
		endByShard[se.ShardID] = se.LSN
	}
	var out []CommitFrame
	for i, w := range commit.WAL {
		var payload []byte
		walObjLabel := commitKey
		switch p := w.Payload.(type) {
		case backupfmt.InlineWAL:
			payload = p.Frames
		case backupfmt.ObjectWAL:
			walKeyStr := p.Key.String()
			walObjLabel = walKeyStr
			parsed, ok := backupfmt.ParseHistoryObject(p.Key)
			if !ok {
				r.add(FindingInvalidWAL, walKeyStr, "commit %v WAL %d key is not a history object", commit.Place, i)
				continue
			}
			wo, isWAL := parsed.(backupfmt.WALObject)
			if !isWAL {
				r.add(FindingInvalidWAL, walKeyStr, "commit %v WAL %d key is not a WAL object", commit.Place, i)
				continue
			}
			if wo.Destination != r.destID {
				r.add(FindingInvalidWAL, walKeyStr, "commit %v WAL %d key destination %s does not match log destination %s", commit.Place, i, wo.Destination, r.destID)
				continue
			}
			if wo.History != seg.history || wo.Seq != commit.Place.Seq {
				r.add(FindingInvalidWAL, walKeyStr, "commit %v WAL %d key does not belong to history %d-%s seq %d", commit.Place, i, seg.history.Index, seg.history.ID, commit.Place.Seq)
				continue
			}
			raw, exists := r.objs[walKeyStr]
			if !exists {
				r.add(FindingMissingObject, walKeyStr, "commit %v missing WAL object", commit.Place)
				continue
			}
			r.used[walKeyStr] = true
			hdr, decPayload, err := backupfmt.DecodeEnvelope(raw)
			if err != nil {
				r.add(FindingEnvelope, walKeyStr, "%v", err)
				continue
			}
			if hdr.DatabaseID != r.dbID {
				r.add(FindingEnvelope, walKeyStr, "WAL envelope database ID %s does not match log database ID %s", hdr.DatabaseID, r.dbID)
			}
			sum := sha256.Sum256(decPayload)
			if !bytes.Equal(sum[:16], wo.Hash[:]) {
				r.add(FindingHashMismatch, walKeyStr, "WAL object name hash %x does not match payload SHA-256 prefix %x", wo.Hash, sum[:16])
			}
			payload = decPayload
		default:
			r.add(FindingInvalidWAL, commitKey, "commit %v WAL %d has unknown payload type %T", commit.Place, i, w.Payload)
			continue
		}

		frames, err := DecodeWALFrames(payload)
		if err != nil {
			r.add(FindingInvalidWAL, walObjLabel, "decode WAL frames: %v", err)
			continue
		}
		wantLSN := w.FirstLSN
		for _, fr := range frames {
			if fr.Meta.LSN != wantLSN || fr.Meta.LSN > w.LastLSN {
				r.add(FindingInvalidWAL, walObjLabel, "shard %q WAL frame LSN %d outside expected contiguous %d..%d", w.ShardID, fr.Meta.LSN, wantLSN, w.LastLSN)
				break
			}
			if fr.Meta.Time > commit.CutTime {
				r.add(FindingInvalidWAL, walObjLabel, "shard %q WAL frame LSN %d time %d exceeds commit cut_time %d", w.ShardID, fr.Meta.LSN, fr.Meta.Time, commit.CutTime)
			}
			endLSN, hasEnd := endByShard[w.ShardID]
			if !hasEnd {
				r.add(FindingInvalidWAL, walObjLabel, "shard %q WAL frame LSN %d has no entry in commit %v ends", w.ShardID, fr.Meta.LSN, commit.Place)
				wantLSN++
				continue
			}
			if fr.Meta.LSN > endLSN {
				r.add(FindingInvalidWAL, walObjLabel, "shard %q WAL frame LSN %d exceeds commit %v end LSN %d", w.ShardID, fr.Meta.LSN, commit.Place, endLSN)
				wantLSN++
				continue
			}
			if seg.frameLookup[w.ShardID] == nil {
				seg.frameLookup[w.ShardID] = map[logentry.LSN]indexedFrame{}
			}
			if prev, exists := seg.frameLookup[w.ShardID][fr.Meta.LSN]; exists {
				if prev.frame.Meta != fr.Meta || !bytes.Equal(prev.frame.Entry, fr.Entry) {
					r.add(FindingDuplicateLSN, walObjLabel, "shard %q LSN %d differs from earlier frame in history %d-%s", w.ShardID, fr.Meta.LSN, seg.history.Index, seg.history.ID)
				}
			} else {
				if prevCut, hasPrevCut := prevOpenCut.Get(); hasPrevCut && fr.Meta.Time <= prevCut {
					r.add(FindingInvalidWAL, walObjLabel, "shard %q WAL frame LSN %d time %d is at or before previous commit cut_time %d", w.ShardID, fr.Meta.LSN, fr.Meta.Time, prevCut)
				}
				seg.frameLookup[w.ShardID][fr.Meta.LSN] = indexedFrame{place: commit.Place, frame: fr}
			}
			out = append(out, CommitFrame{ShardID: w.ShardID, Frame: fr})
			wantLSN++
		}
		if wantLSN <= w.LastLSN {
			r.add(FindingInvalidWAL, walObjLabel, "shard %q WAL ended at LSN %d before declared last_lsn %d", w.ShardID, wantLSN-1, w.LastLSN)
		}
	}
	return out
}

func (r *readerState) verifyCommitBases(
	commitKey string,
	seg *segment,
	commit backupfmt.Commit,
	st backupfmt.BaseState,
	fl backupfmt.Floor,
	hasFloor bool,
) {
	for _, sb := range st.Bases {
		if sb.CutTime > commit.CutTime {
			r.add(FindingBaseAfterCut, commitKey, "shard %q base cut_time %d exceeds commit cut_time %d", sb.ShardID, sb.CutTime, commit.CutTime)
		}
		if hasFloor && sb.WalFrom.Before(fl.Closed) {
			r.add(FindingClosedBaseRef, commitKey, "shard %q base wal_from %v is before floor closed %v", sb.ShardID, sb.WalFrom, fl.Closed)
		}
		if sb.WalFrom.Compare(commit.Place) > 0 {
			r.add(FindingInvalidCommit, commitKey, "shard %q base wal_from %v is after commit place %v", sb.ShardID, sb.WalFrom, commit.Place)
		}
		shardFrames := seg.frameLookup[sb.ShardID]
		for _, lsn := range slices.Sorted(maps.Keys(shardFrames)) {
			if lsn <= sb.CheckpointLSN {
				continue
			}
			if ifr := shardFrames[lsn]; ifr.place.Before(sb.WalFrom) {
				r.add(FindingInvalidCommit, commitKey, "shard %q base wal_from %v skips open commit %v with WAL LSN %d after checkpoint %d", sb.ShardID, sb.WalFrom, ifr.place, lsn, sb.CheckpointLSN)
			}
		}
		r.verifyManifestAndFiles(commitKey, seg.history, sb)
	}
}

// isCutAncestor reports whether ancestor equals descendant or is reachable
// from descendant by following StartItem.Cut links (including cuts before
// Floor.Closed, because blobs owned by a closed ancestor remain valid).
func (r *readerState) isCutAncestor(ancestor, descendant backupfmt.HistoryRef) bool {
	walk := descendant
	for {
		if walk == ancestor {
			return true
		}
		hi, ok := r.histories[walk.Index]
		if !ok || hi.Ref.ID != walk.ID {
			return false
		}
		cut, hasCut := hi.Cut.Get()
		if !hasCut {
			return false
		}
		walk = cut.History
	}
}

func (r *readerState) verifyManifestAndFiles(commitKey string, commitHist backupfmt.HistoryRef, sb backupfmt.ShardBase) {
	mKey := sb.Manifest.String()
	parsed, ok := backupfmt.ParseHistoryObject(sb.Manifest)
	if !ok {
		r.add(FindingInvalidManifest, mKey, "manifest key is not a history object")
		return
	}
	fo, isFile := parsed.(backupfmt.FileObject)
	if !isFile || fo.Shard != sb.ShardID {
		r.add(FindingInvalidManifest, mKey, "manifest key does not match shard %q", sb.ShardID)
		return
	}
	if fo.Destination != r.destID {
		r.add(FindingInvalidManifest, mKey, "manifest key destination %s does not match log destination %s", fo.Destination, r.destID)
		return
	}
	if !r.isCutAncestor(fo.History, commitHist) {
		r.add(FindingInvalidManifest, mKey, "manifest history %d-%s is not an ancestor of history %d-%s", fo.History.Index, fo.History.ID, commitHist.Index, commitHist.ID)
		return
	}
	cm, cached := r.manifests[mKey]
	if !cached {
		raw, exists := r.objs[mKey]
		if !exists {
			r.add(FindingMissingObject, mKey, "commit references missing manifest for shard %q", sb.ShardID)
			return
		}
		r.used[mKey] = true
		hdr, payload, err := backupfmt.DecodeEnvelope(raw)
		if err != nil {
			r.add(FindingEnvelope, mKey, "%v", err)
			return
		}
		if hdr.DatabaseID != r.dbID {
			r.add(FindingEnvelope, mKey, "manifest envelope database ID %s does not match log database ID %s", hdr.DatabaseID, r.dbID)
		}
		sum := sha256.Sum256(payload)
		if !bytes.Equal(sum[:16], fo.Hash[:]) {
			r.add(FindingHashMismatch, mKey, "manifest object name hash %x does not match payload SHA-256 prefix %x", fo.Hash, sum[:16])
		}
		m, err := backupfmt.DecodeBaseManifest(payload)
		if err != nil {
			r.add(FindingInvalidManifest, mKey, "%v", err)
			return
		}
		cm = cachedManifest{manifest: m, history: fo.History}
		r.manifests[mKey] = cm
	}

	m := cm.manifest
	if m.DatabaseID != r.dbID || m.ShardID != sb.ShardID || m.CheckpointLSN != sb.CheckpointLSN || m.CutTime != sb.CutTime {
		r.add(FindingInvalidManifest, commitKey, "manifest metadata does not match ShardBase for shard %q", sb.ShardID)
	}
	for _, bf := range m.Files {
		r.verifyBaseFile(mKey, cm.history, sb.ShardID, bf)
	}
}

func (r *readerState) verifyBaseFile(manifestKey string, manifestHist backupfmt.HistoryRef, shard ids.ShardID, bf backupfmt.BaseFile) {
	objKey, hasObj := bf.Object.Get()
	if !hasObj {
		r.add(FindingBaseFile, manifestKey, "base file %q is missing object key", bf.Path)
		return
	}
	fKey := objKey.String()
	parsed, ok := backupfmt.ParseHistoryObject(objKey)
	if !ok {
		r.add(FindingBaseFile, fKey, "base file %q object key is not a history object", bf.Path)
		return
	}
	fo, isFile := parsed.(backupfmt.FileObject)
	if !isFile || fo.Shard != shard {
		r.add(FindingBaseFile, fKey, "base file %q object key does not match shard %q", bf.Path, shard)
		return
	}
	if fo.Destination != r.destID {
		r.add(FindingBaseFile, fKey, "base file %q object key destination %s does not match log destination %s", bf.Path, fo.Destination, r.destID)
		return
	}
	if !r.isCutAncestor(fo.History, manifestHist) {
		r.add(FindingBaseFile, fKey, "base file %q history %d-%s is not an ancestor of history %d-%s", bf.Path, fo.History.Index, fo.History.ID, manifestHist.Index, manifestHist.ID)
		return
	}
	cf, cached := r.files[fKey]
	if !cached {
		raw, exists := r.objs[fKey]
		if !exists {
			r.add(FindingMissingObject, fKey, "manifest references missing base file %q", bf.Path)
			return
		}
		r.used[fKey] = true
		hdr, payload, err := backupfmt.DecodeEnvelope(raw)
		if err != nil {
			r.add(FindingEnvelope, fKey, "%v", err)
			return
		}
		if hdr.DatabaseID != r.dbID {
			r.add(FindingEnvelope, fKey, "base file envelope database ID %s does not match log database ID %s", hdr.DatabaseID, r.dbID)
		}
		sum := sha256.Sum256(payload)
		if !bytes.Equal(sum[:16], fo.Hash[:]) {
			r.add(FindingHashMismatch, fKey, "base file object name hash %x does not match payload SHA-256 prefix %x", fo.Hash, sum[:16])
		}
		cf = cachedFile{
			data:   bytes.Clone(payload),
			sha256: sum,
			crc32c: crc32.Checksum(payload, crc32cTable),
			size:   uint64(len(payload)),
		}
		r.files[fKey] = cf
	}
	if cf.sha256 != bf.SHA256 {
		r.add(FindingHashMismatch, fKey, "base file %q SHA-256 %x does not match manifest %x", bf.Path, cf.sha256, bf.SHA256)
	}
	if cf.crc32c != bf.CRC32C {
		r.add(FindingHashMismatch, fKey, "base file %q CRC-32C %08x does not match manifest %08x", bf.Path, cf.crc32c, bf.CRC32C)
	}
	if cf.size != bf.Size {
		r.add(FindingBaseFile, fKey, "base file %q size %d does not match manifest %d", bf.Path, cf.size, bf.Size)
	}
}

func (r *readerState) computeCommitRestorable(
	commitKey string,
	seg *segment,
	commit backupfmt.Commit,
	curBases opt.Val[backupfmt.BaseState],
	prevOpenCut opt.Val[backupfmt.UnixNanos],
) bool {
	st, hasBases := curBases.Get()
	if !hasBases || len(commit.Ends) == 0 {
		return false
	}
	baseByShard := make(map[ids.ShardID]backupfmt.ShardBase, len(st.Bases))
	for _, sb := range st.Bases {
		baseByShard[sb.ShardID] = sb
	}
	endByShard := make(map[ids.ShardID]backupfmt.ShardEnd, len(commit.Ends))
	for _, se := range commit.Ends {
		endByShard[se.ShardID] = se
	}
	if len(baseByShard) != len(endByShard) {
		return false
	}
	restorable := true
	prevCut, hasPrevCut := prevOpenCut.Get()
	for _, se := range commit.Ends {
		sb, ok := baseByShard[se.ShardID]
		if !ok {
			return false
		}
		if sb.CutTime > commit.CutTime {
			restorable = false
			continue
		}
		if hasPrevCut && prevCut < commit.CutTime && sb.CutTime > prevCut {
			restorable = false
		}
		if se.LSN < sb.CheckpointLSN {
			r.add(FindingInvalidCommit, commitKey, "shard %q end LSN %d is before base checkpoint LSN %d", se.ShardID, se.LSN, sb.CheckpointLSN)
			restorable = false
			continue
		}
		wantCount := se.LSN - sb.CheckpointLSN
		if wantCount == 0 {
			continue
		}
		shardFrames := seg.frameLookup[se.ShardID]
		var gotCount logentry.LSN
		for _, lsn := range slices.Sorted(maps.Keys(shardFrames)) {
			if lsn <= sb.CheckpointLSN || lsn > se.LSN {
				continue
			}
			if shardFrames[lsn].place.Compare(commit.Place) <= 0 {
				gotCount++
			}
		}
		if gotCount != wantCount {
			restorable = false
		}
	}
	return restorable
}

func cloneBaseStateOpt(v opt.Val[backupfmt.BaseState]) opt.Val[backupfmt.BaseState] {
	st, ok := v.Get()
	if !ok {
		return opt.None[backupfmt.BaseState]()
	}
	return opt.Some(cloneBaseState(st))
}

func cloneBaseState(st backupfmt.BaseState) backupfmt.BaseState {
	return backupfmt.BaseState{Bases: slices.Clone(st.Bases)}
}

func equalBaseStates(a, b backupfmt.BaseState) bool {
	if len(a.Bases) != len(b.Bases) {
		return false
	}
	byShard := make(map[ids.ShardID]backupfmt.ShardBase, len(a.Bases))
	for _, sb := range a.Bases {
		byShard[sb.ShardID] = sb
	}
	for _, sb := range b.Bases {
		other, ok := byShard[sb.ShardID]
		if !ok || other != sb {
			return false
		}
	}
	return true
}
