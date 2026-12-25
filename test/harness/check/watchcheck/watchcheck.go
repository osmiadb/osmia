package watchcheck

import (
	"bytes"
	"cmp"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

// AuthEvent describes one committed authorization change (REVOKE, token
// revocation/drop, issuer change/drop, or credential expiry) evaluated at the
// Watch send boundary for WT-4.
type AuthEvent struct {
	WatchID int
	At      time.Time
	Reason  string
}

// FenceEvent describes one committed tenant fence transition evaluated at the
// Watch send boundary for TN-4.
type FenceEvent struct {
	Tenant        history.TenantRef
	ShardID       ids.ShardID
	LSN           logentry.LSN
	FenceTokenRef opt.Val[string]
	At            time.Time
	PostFenceAt   opt.Val[time.Time]
}

// KillEvent describes one KILL WATCH RPC attempt checked directly against
// unbound admin authorization without crediting stmtPrivUnmodelled.
type KillEvent struct {
	TargetWatchID        int
	CallerIsUnboundAdmin bool
	Outcome              history.Outcome
	Code                 opt.Val[string]
	Reason               opt.Val[string]
	At                   time.Time
}

// HistoryTrimWindow marks a CommitHistory/RefCommitHistory eviction range or
// snapshot restore jump (InstallSnapshot/RefSnapshot) for WT-3 convergence.
type HistoryTrimWindow struct {
	ShardID ids.ShardID
	IsRef   bool
	FromLSN logentry.LSN
	ToLSN   logentry.LSN
}

// SnapshotObservation records one idle-Phase-2 storage snapshot age scrape and
// OLTP progress flag for WT-5 without asserting global age == 0 during
// concurrent reads.
type SnapshotObservation struct {
	WatchID                    int
	ConcurrentLongReadActive   bool
	OLTPCommittedAfterWatching bool
	ObservedOldestAge          time.Duration
	MaxAllowedIdleAge          time.Duration
	ObservedAt                 time.Time
}

// CausalReadState records the observed raw-WAL state position or stale-row
// match for one WatermarkReadRecord when checking WT-1.
type CausalReadState struct {
	ReadID         int
	ObservedLSN    logentry.LSN
	ObservedRefLSN opt.Val[logentry.LSN]
	ObservedCatVer ids.CatalogVersion
	ObservedEpoch  ids.ShardMapEpoch
	ShardID        ids.ShardID
}

// WatchBaseOverride optionally supplies the exact invocation base watermark
// when a Watch opened without after_watermark.
type WatchBaseOverride struct {
	WatchID     int
	ShardID     ids.ShardID
	Base        history.DecodedWatermark
	ReadsShared bool
}

// Input configures one watchcheck.Check run.
type Input struct {
	ShardMap         shardmap.Map
	RawFrames        []commitlog.FrameEntry
	WatchRecords     []history.WatchRecord
	WatchBases       []WatchBaseOverride
	CausalStates     []CausalReadState
	AuthEvents       []AuthEvent
	FenceEvents      []FenceEvent
	KillEvents       []KillEvent
	HistoryTrims     []HistoryTrimWindow
	SnapshotEvidence []SnapshotObservation
	SharedTableNames []string
	UnappliedPending bool
	Findings         *checkcore.Findings
}

type watchTrace struct {
	invoke history.WatchInvokeRecord
	frames []history.WatchFrameRecord
	end    opt.Val[history.WatchEndRecord]
	invSeq int
	endSeq int
}

type readTrace struct {
	read history.WatermarkReadRecord
	end  opt.Val[history.WatermarkReadEndRecord]
}

// Check validates WT-1, WT-2, WT-3, WT-4, TN-4, and WT-5 over raw committed
// WAL frames and crash-safe wire Watch records.
func Check(in Input) error {
	f := in.Findings
	if f == nil {
		f = checkcore.NewFindings(nil, nil)
	}
	sm := in.ShardMap
	if sm.Epoch == 0 {
		sm = shardmap.Default()
	}
	tl, err := BuildRawTimeline(in.RawFrames, sm.Epoch)
	if err != nil {
		return err
	}
	knownIDs := collectKnownNameIDs(tl)
	sharedSet := map[string]bool{}
	for _, s := range in.SharedTableNames {
		sharedSet[s] = true
	}
	baseByWatch := map[int]WatchBaseOverride{}
	for _, b := range in.WatchBases {
		baseByWatch[b.WatchID] = b
	}
	causalByRead := map[int]CausalReadState{}
	for _, cs := range in.CausalStates {
		causalByRead[cs.ReadID] = cs
	}

	watches := map[int]*watchTrace{}
	reads := map[int]*readTrace{}
	for _, rec := range in.WatchRecords {
		rec.Match(history.WatchRecordCases[struct{}]{
			Invoke: func(k history.WatchInvokeRecord) struct{} {
				watches[k.WatchID] = &watchTrace{invoke: k, invSeq: rec.Seq, endSeq: -1}
				return struct{}{}
			},
			Frame: func(k history.WatchFrameRecord) struct{} {
				if wt := watches[k.WatchID]; wt != nil {
					wt.frames = append(wt.frames, k)
				}
				return struct{}{}
			},
			End: func(k history.WatchEndRecord) struct{} {
				if wt := watches[k.WatchID]; wt != nil {
					wt.end = opt.Some(k)
					wt.endSeq = rec.Seq
				}
				return struct{}{}
			},
			Read: func(k history.WatermarkReadRecord) struct{} {
				reads[k.ReadID] = &readTrace{read: k}
				return struct{}{}
			},
			ReadEnd: func(k history.WatermarkReadEndRecord) struct{} {
				if rt := reads[k.ReadID]; rt != nil {
					rt.end = opt.Some(k)
				}
				return struct{}{}
			},
		})
	}

	checkWT1(reads, causalByRead, f)
	checkWT2AndWT3(watches, baseByWatch, tl, sm, sharedSet, knownIDs, in.HistoryTrims, in.UnappliedPending, f)
	checkWT4(watches, in.AuthEvents, in.KillEvents, f)
	checkTN4(watches, in.FenceEvents, f)
	checkWT5(in.SnapshotEvidence, f)
	return nil
}

func collectKnownNameIDs(tl *RawTimeline) map[string][]ids.ObjectID {
	out := map[string][]ids.ObjectID{}
	add := func(name string, id ids.ObjectID) {
		if !slices.Contains(out[name], id) {
			out[name] = append(out[name], id)
		}
	}
	for _, sid := range slices.Sorted(maps.Keys(tl.ByShard)) {
		for _, pt := range tl.ByShard[sid] {
			for _, name := range slices.Sorted(maps.Keys(pt.namesAfter)) {
				add(name, pt.namesAfter[name])
			}
		}
	}
	return out
}

func checkWT1(reads map[int]*readTrace, causal map[int]CausalReadState, f *checkcore.Findings) {
	for _, rid := range slices.Sorted(maps.Keys(reads)) {
		rt := reads[rid]
		end, hasEnd := rt.end.Get()
		if !hasEnd || end.Outcome != history.OK {
			continue
		}
		minWM, hasMin := rt.read.MinWatermark.Get()
		if !hasMin {
			f.AddViolation("WT-1", "watermark read %d succeeded without decoded min_watermark", rid)
			continue
		}
		cs, hasCS := causal[rid]
		if !hasCS {
			continue
		}
		f.RecordScene(SceneCausalReadChecked, 1)
		if cs.ObservedEpoch < minWM.ShardMapEpoch {
			f.AddViolation("WT-1", "watermark read %d observed ShardMapEpoch %d < min_watermark ShardMapEpoch %d", rid, cs.ObservedEpoch, minWM.ShardMapEpoch)
		}
		if cs.ObservedEpoch == minWM.ShardMapEpoch && cs.ObservedLSN < minWM.LSN {
			f.AddViolation("WT-1", "watermark read %d observed LSN %d < min_watermark LSN %d on shard %q", rid, cs.ObservedLSN, minWM.LSN, cs.ShardID)
		}
		if minRef, wantRef := minWM.RefLSN.Get(); wantRef {
			obsRef, hasObsRef := cs.ObservedRefLSN.Get()
			if !hasObsRef || obsRef < minRef {
				f.AddViolation("WT-1", "watermark read %d observed RefLSN (%d, present=%t) < min_watermark RefLSN %d", rid, obsRef, hasObsRef, minRef)
			}
		}
		if cs.ObservedCatVer < minWM.CatalogVersion {
			f.AddViolation("WT-1", "watermark read %d observed CatalogVersion %d < min_watermark CatalogVersion %d", rid, cs.ObservedCatVer, minWM.CatalogVersion)
		}
	}
}

func checkWT2AndWT3(
	watches map[int]*watchTrace,
	bases map[int]WatchBaseOverride,
	tl *RawTimeline,
	sm shardmap.Map,
	sharedSet map[string]bool,
	knownIDs map[string][]ids.ObjectID,
	trims []HistoryTrimWindow,
	unappliedPending bool,
	f *checkcore.Findings,
) {
	for _, wid := range slices.Sorted(maps.Keys(watches)) {
		wt := watches[wid]
		refs, err := QueryTargetRefs(wt.invoke.SQL)
		if err != nil {
			f.AddViolation("WT-2", "watch %d SQL %q could not be parsed for WT-2 inspection: %v", wid, wt.invoke.SQL, err)
			continue
		}
		readsShared := false
		for _, r := range refs {
			if sharedSet[r] {
				readsShared = true
				break
			}
		}
		sid := shardmap.GlobalID
		if tn, hasTn := wt.invoke.Tenant.Get(); hasTn {
			if ov, ok := bases[wid]; ok && ov.ShardID != "" {
				sid = ov.ShardID
			} else if aw, ok := wt.invoke.AfterWatermark.Get(); ok && aw.TenantTypeID != 0 {
				sid = sm.ShardForTenant(aw.TenantTypeID, tn.ID)
			} else {
				sid = sm.ShardForTenant(1, tn.ID)
			}
		} else if ov, ok := bases[wid]; ok && ov.ShardID != "" {
			sid = ov.ShardID
		}
		if ov, ok := bases[wid]; ok && ov.ReadsShared {
			readsShared = true
		}

		var base opt.Val[history.DecodedWatermark]
		if aw, ok := wt.invoke.AfterWatermark.Get(); ok {
			base = opt.Some(aw)
		} else if ov, ok := bases[wid]; ok {
			base = opt.Some(ov.Base)
		}

		var watching opt.Val[history.DecodedWatermark]
		var changed opt.Val[history.DecodedWatermark]
		for _, fr := range wt.frames {
			switch fr.State {
			case history.WatchFrameWatching:
				watching = fr.Watermark
			case history.WatchFrameChanged:
				changed = fr.Watermark
			case history.WatchFrameHeartbeat:
			}
		}

		// WT-3: Check whether any trimmed/evicted or snapshot-restored interval
		// overlapped (W_base, W_reg] without retrying or emitting CHANGED.
		bWM, hasBase := base.Get()
		wWM, hasWatch := watching.Get()
		cWM, hasChanged := changed.Get()
		wt3Violated := false
		for _, tr := range trims {
			if !tr.IsRef && tr.ShardID != sid {
				continue
			}
			if tr.IsRef && !readsShared {
				continue
			}
			if !hasBase {
				continue
			}
			basePos := bWM.LSN
			if tr.IsRef {
				basePos, _ = bWM.RefLSN.Get()
			}
			if basePos > tr.FromLSN {
				continue
			}
			if hasWatch {
				wPos := wWM.LSN
				if tr.IsRef {
					wPos, _ = wWM.RefLSN.Get()
				}
				if wPos >= tr.ToLSN {
					wt3Violated = true
					f.AddViolation("WT-3", "watch %d emitted WATCHING at position %d across trimmed/restored range [%d, %d] on shard %q (ref=%t)", wid, wPos, tr.FromLSN, tr.ToLSN, tr.ShardID, tr.IsRef)
					continue
				}
			}
			if hasChanged {
				cPos := cWM.LSN
				if tr.IsRef {
					cPos, _ = cWM.RefLSN.Get()
				}
				if cPos >= tr.ToLSN {
					f.RecordScene(SceneHistoryTrimConverged, 1)
				}
			}
		}

		// WT-2: Gap check (W_base, W_reg] when WATCHING was emitted.
		if !wt3Violated && hasBase && hasWatch {
			if wWM.ShardMapEpoch == bWM.ShardMapEpoch {
				gapPts := tl.PointsBetween(sid, bWM.LSN, wWM.LSN)
				if hit, kind := anyMatchingChange(gapPts, refs, knownIDs); hit {
					f.AddViolation("WT-2", "watch %d emitted WATCHING at LSN %d across %s change in (%d, %d] on shard %q", wid, wWM.LSN, kind, bWM.LSN, wWM.LSN, sid)
				}
			}
			if readsShared {
				bRef, hasBRef := bWM.RefLSN.Get()
				wRef, hasWRef := wWM.RefLSN.Get()
				if hasBRef && hasWRef {
					refPts := tl.RefPointsBetween(bRef, wRef)
					if hit, kind := anyMatchingChange(refPts, refs, knownIDs); hit {
						f.AddViolation("WT-2", "watch %d emitted WATCHING at RefLSN %d across SHARED %s change in (%d, %d]", wid, wRef, kind, bRef, wRef)
					}
				}
			}
			// Also check changes after W_reg if the watch stayed open without CHANGED
			// and did not end with an error (auth/fence/kill/cancel).
			if !hasChanged {
				end, hasEnd := wt.end.Get()
				if !hasEnd || end.Outcome == history.OK {
					afterPts := tl.PointsBetween(sid, wWM.LSN, ^logentry.LSN(0))
					if hit, kind := anyMatchingChange(afterPts, refs, knownIDs); hit {
						f.AddViolation("WT-2", "watch %d remained in WATCHING from LSN %d across subsequent %s change without emitting CHANGED", wid, wWM.LSN, kind)
					}
					if readsShared {
						if wRef, hasWRef := wWM.RefLSN.Get(); hasWRef {
							refPts := tl.RefPointsBetween(wRef, ^logentry.LSN(0))
							if hit, kind := anyMatchingChange(refPts, refs, knownIDs); hit {
								f.AddViolation("WT-2", "watch %d remained in WATCHING from RefLSN %d across subsequent SHARED %s change without emitting CHANGED", wid, wRef, kind)
							}
						}
					}
				}
			}
		}

		// WT-2 / Shape D: Spurious CHANGED emitted at W_base with no touching commit
		// and no missing-RefLSN SHARED overflow or history trim.
		if hasChanged && hasBase && !hasWatch {
			samePos := cWM.ShardMapEpoch == bWM.ShardMapEpoch &&
				cWM.LSN == bWM.LSN &&
				cWM.CatalogVersion == bWM.CatalogVersion &&
				cWM.RefLSN == bWM.RefLSN
			missingRefOverflow := readsShared && !bWM.RefLSN.IsSome()
			if samePos && !missingRefOverflow {
				if unappliedPending {
					f.AddViolation("WT-2", "watch %d emitted CHANGED at unchanged watermark LSN %d while an unapplied pending append existed (TX-3 Shape D leak)", wid, cWM.LSN)
				} else {
					f.AddViolation("WT-2", "watch %d emitted CHANGED at unchanged watermark LSN %d with no matching commit", wid, cWM.LSN)
				}
			} else if cWM.LSN > bWM.LSN || cWM.CatalogVersion > bWM.CatalogVersion {
				gapPts := tl.PointsBetween(sid, bWM.LSN, cWM.LSN)
				if hit, kind := anyMatchingChange(gapPts, refs, knownIDs); hit {
					f.RecordScene(SceneGapCommitCaught, 1)
					if kind == "catalog" {
						f.RecordScene(SceneCatalogChangeCaught, 1)
					}
				}
			}
			if readsShared {
				if bRef, ok1 := bWM.RefLSN.Get(); ok1 {
					if cRef, ok2 := cWM.RefLSN.Get(); ok2 && cRef > bRef {
						if hit, _ := anyMatchingChange(tl.RefPointsBetween(bRef, cRef), refs, knownIDs); hit {
							f.RecordScene(SceneSharedChangeCaught, 1)
						}
					}
				}
			}
		}
		if hasChanged && hasBase {
			// Track transient change-then-revert scenes caught cleanly.
			if cWM.LSN > bWM.LSN {
				pts := tl.PointsBetween(sid, bWM.LSN, cWM.LSN)
				if len(pts) >= 2 && hasTransientRevert(pts, refs, knownIDs) {
					f.RecordScene(SceneTransientChangeCaught, 1)
				}
			}
		}
	}
}

func anyMatchingChange(pts []TimelinePoint, refs []string, knownIDs map[string][]ids.ObjectID) (bool, string) {
	for _, pt := range pts {
		if !pt.TouchMatchesRefs(refs, knownIDs) {
			continue
		}
		if pt.CatalogChanged {
			return true, "catalog"
		}
		if pt.HasStreamMutation {
			return true, "stream"
		}
		if pt.HasDLQMutation {
			return true, "dlq"
		}
		return true, "data"
	}
	return false, ""
}

func hasTransientRevert(pts []TimelinePoint, refs []string, knownIDs map[string][]ids.ObjectID) bool {
	if len(pts) < 2 {
		return false
	}
	first := pts[0]
	last := pts[len(pts)-1]
	if !first.TouchMatchesRefs(refs, knownIDs) {
		return false
	}
	for _, k := range slices.Sorted(maps.Keys(first.TouchedKeys)) {
		if bytes.Equal(first.kvAfter[k], last.kvAfter[k]) {
			continue
		}
		return true
	}
	return false
}

func checkWT4(watches map[int]*watchTrace, authEvents []AuthEvent, killEvents []KillEvent, f *checkcore.Findings) {
	for _, ae := range authEvents {
		wt := watches[ae.WatchID]
		if wt == nil {
			continue
		}
		f.RecordScene(SceneAuthEvictionChecked, 1)
		for _, fr := range wt.frames {
			if fr.State == history.WatchFrameChanged && !fr.ObservedAt.IsZero() && !ae.At.IsZero() && !fr.ObservedAt.Before(ae.At) {
				f.AddViolation("WT-4", "watch %d delivered CHANGED frame %d at %s after auth revocation %q at %s", ae.WatchID, fr.FrameSeq, fr.ObservedAt.Format(time.RFC3339Nano), ae.Reason, ae.At.Format(time.RFC3339Nano))
			}
		}
		end, hasEnd := wt.end.Get()
		if !hasEnd {
			continue
		}
		if end.Outcome == history.OK {
			f.AddViolation("WT-4", "watch %d completed with OK instead of %s after auth revocation", ae.WatchID, ae.Reason)
			continue
		}
		if ae.Reason != "" {
			if !matchesCodeOrReason(end.Code, end.Reason, ae.Reason) {
				got := ""
				if r, ok := end.Reason.Get(); ok {
					got = r
				} else if c, ok := end.Code.Get(); ok {
					got = c
				}
				f.AddViolation("WT-4", "watch %d ended with %q, want %q after auth revocation", ae.WatchID, got, ae.Reason)
			}
		}
	}

	// Verify KILL WATCH authorization directly without crediting stmtPrivUnmodelled.
	for _, ke := range killEvents {
		f.RecordScene(SceneKillWatchChecked, 1)
		if !ke.CallerIsUnboundAdmin {
			if ke.Outcome == history.OK {
				f.AddViolation("WT-4", "non-admin KILL WATCH targeting watch %d succeeded", ke.TargetWatchID)
				continue
			}
			if !matchesCodeOrReason(ke.Code, ke.Reason, "permission_denied") {
				f.AddViolation("WT-4", "non-admin KILL WATCH targeting watch %d failed with code=%v reason=%v, want PERMISSION_DENIED", ke.TargetWatchID, ke.Code, ke.Reason)
			}
			continue
		}
		if ke.Outcome != history.OK {
			continue
		}
		wt := watches[ke.TargetWatchID]
		if wt == nil {
			continue
		}
		for _, fr := range wt.frames {
			if fr.State == history.WatchFrameChanged && !fr.ObservedAt.IsZero() && !ke.At.IsZero() && !fr.ObservedAt.Before(ke.At) {
				f.AddViolation("WT-4", "watch %d delivered CHANGED frame %d at %s after KILL WATCH at %s", ke.TargetWatchID, fr.FrameSeq, fr.ObservedAt.Format(time.RFC3339Nano), ke.At.Format(time.RFC3339Nano))
			}
		}
		if end, hasEnd := wt.end.Get(); hasEnd {
			if r, ok := end.Reason.Get(); !ok || r != reasons.QueryKilled.Reason() {
				f.AddViolation("WT-4", "killed watch %d ended with reason %q, want QUERY_KILLED", ke.TargetWatchID, r)
			}
		}
	}
}

func checkTN4(watches map[int]*watchTrace, fences []FenceEvent, f *checkcore.Findings) {
	for _, wid := range slices.Sorted(maps.Keys(watches)) {
		wt := watches[wid]
		tn, hasTn := wt.invoke.Tenant.Get()
		if !hasTn {
			continue
		}
		for _, fe := range fences {
			if fe.Tenant != tn {
				continue
			}
			if fe.FenceTokenRef == wt.invoke.FenceTokenRef {
				continue
			}
			f.RecordScene(SceneFenceEvictionChecked, 1)
			for _, fr := range wt.frames {
				if fr.State == history.WatchFrameChanged && !fr.ObservedAt.IsZero() && !fe.At.IsZero() && !fr.ObservedAt.Before(fe.At) {
					f.AddViolation("TN-4", "watch %d of tenant %q delivered CHANGED at %s after mismatched FENCE TENANT at %s", wid, tn.ID, fr.ObservedAt.Format(time.RFC3339Nano), fe.At.Format(time.RFC3339Nano))
				}
			}
			end, hasEnd := wt.end.Get()
			if !hasEnd {
				if fe.PostFenceAt.IsSome() {
					f.AddViolation("TN-4", "watch %d of tenant %q remained active past post-fence operation after mismatched FENCE TENANT", wid, tn.ID)
				}
				continue
			}
			if r, ok := end.Reason.Get(); !ok || r != reasons.TenantFenced.Reason() {
				f.AddViolation("TN-4", "watch %d of tenant %q ended with reason %q, want TENANT_FENCED after mismatched FENCE TENANT", wid, tn.ID, r)
			}
			if postAt, hasPost := fe.PostFenceAt.Get(); hasPost && !end.EndedAt.IsZero() && end.EndedAt.After(postAt) {
				f.AddViolation("TN-4", "watch %d of tenant %q terminated at %s after post-fence operation at %s", wid, tn.ID, end.EndedAt.Format(time.RFC3339Nano), postAt.Format(time.RFC3339Nano))
			}
		}
	}
}

func checkWT5(obs []SnapshotObservation, f *checkcore.Findings) {
	for _, o := range obs {
		if o.ConcurrentLongReadActive {
			// Concurrent reads may legitimately hold a snapshot; do not assert age == 0.
			continue
		}
		if !o.OLTPCommittedAfterWatching {
			f.AddViolation("WT-5", "watch %d blocked OLTP progress while idle in Phase 2", o.WatchID)
			continue
		}
		if o.MaxAllowedIdleAge > 0 && o.ObservedOldestAge > o.MaxAllowedIdleAge {
			f.AddViolation("WT-5", "watch %d retained Phase 1 snapshot into Phase 2: osmia_snapshot_oldest_age_seconds=%s exceeds idle threshold %s", o.WatchID, o.ObservedOldestAge, o.MaxAllowedIdleAge)
			continue
		}
		f.RecordScene(SceneSnapshotReleased, 1)
	}
}

func matchesCodeOrReason(code, reason opt.Val[string], want string) bool {
	if r, ok := reason.Get(); ok && r != "" && strings.EqualFold(r, want) {
		return true
	}
	if c, ok := code.Get(); ok && c != "" && strings.EqualFold(c, want) {
		return true
	}
	return false
}

// CompareSortedRows compares actual and expected row matrices canonically.
func CompareSortedRows(actual, expected [][]history.Value) bool {
	ac := make([]string, len(actual))
	for i, r := range actual {
		ac[i] = history.RowText(r)
	}
	ec := make([]string, len(expected))
	for i, r := range expected {
		ec[i] = history.RowText(r)
	}
	slices.SortFunc(ac, cmp.Compare)
	slices.SortFunc(ec, cmp.Compare)
	return slices.Equal(ac, ec)
}
