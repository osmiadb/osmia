package watchcheck

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// AuthEvent describes one committed authorization change (REVOKE, token
// revocation/drop, issuer change/drop, or credential expiry) evaluated at the
// Watch send boundary for WT-4. CompletedAt is the RPC completion time used to
// exclude Watches that cleanly finished before the auth change took effect;
// CommittedCatalogVersion compares against watermark.CatalogVersion so no
// cross-shard LSN comparison is performed.
type AuthEvent struct {
	WatchID                 int
	At                      opt.Val[time.Time]
	CompletedAt             opt.Val[time.Time]
	CommittedCatalogVersion opt.Val[ids.CatalogVersion]
	PostEventAt             opt.Val[time.Time]
	Reason                  string
}

// KillEvent describes one KILL WATCH RPC attempt checked directly against
// unbound admin authorization without crediting stmtPrivUnmodelled.
type KillEvent struct {
	TargetWatchID        int
	CallerIsUnboundAdmin bool
	Outcome              history.Outcome
	Code                 opt.Val[string]
	Reason               opt.Val[string]
	At                   opt.Val[time.Time]
	CompletedAt          opt.Val[time.Time]
	PostEventAt          opt.Val[time.Time]
}

// HistoryTrimWindow records that CommitHistory/RefCommitHistory eviction was
// observed by EvictionObservedAtLSN (an upper-bound LSN, not the exact retained
// floor) or a snapshot restore jump for WT-3 convergence.
type HistoryTrimWindow struct {
	ShardID               ids.ShardID
	IsRef                 bool
	FromLSN               logentry.LSN
	EvictionObservedAtLSN logentry.LSN
}

// LocalShardBound pairs a local shard ID with the highest observed LSN on that
// shard after a Watch entered WATCHING without receiving CHANGED.
type LocalShardBound struct {
	ShardID  ids.ShardID
	UpperLSN logentry.LSN
}

// WatchObservedBound records the highest observed local shard position and/or
// Global Shard Ref position after a Watch entered WATCHING and was
// client-cancelled without receiving CHANGED, allowing WT-2 to report missed
// changes up to those observed upper bounds.
type WatchObservedBound struct {
	WatchID     int
	Local       opt.Val[LocalShardBound]
	UpperRefLSN opt.Val[logentry.LSN]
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
	ObservedAt                 opt.Val[time.Time]
}

// CausalReadState records the actual server response position and required
// returned rows (non-nil slice; empty slice for 0 rows) for one
// WatermarkReadRecord when checking WT-1.
type CausalReadState struct {
	ReadID         int
	ObservedLSN    logentry.LSN
	ObservedRefLSN opt.Val[logentry.LSN]
	ObservedCatVer ids.CatalogVersion
	ObservedEpoch  ids.ShardMapEpoch
	ShardID        ids.ShardID
	ObservedRows   [][]history.Value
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
	TenantLayout     sqlmodel.TenantLayout
	RawFrames        []commitlog.FrameEntry
	WatchRecords     []history.WatchRecord
	WatchBases       []WatchBaseOverride
	ObservedBounds   []WatchObservedBound
	CausalStates     []CausalReadState
	AuthEvents       []AuthEvent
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

// Check validates WT-1, WT-2, WT-3, WT-4, and WT-5 over raw committed WAL
// frames and crash-safe wire Watch records. Active Watch termination under
// tenant fences (TN-4) is checked exclusively by fencecheck.CheckWatches.
func Check(in Input) error {
	if in.Findings == nil {
		return errors.New("watchcheck: Findings is nil")
	}
	if in.ShardMap.Epoch == 0 {
		return errors.New("watchcheck: ShardMap.Epoch is 0")
	}
	f := in.Findings
	sm := in.ShardMap
	layout := in.TenantLayout
	if layout.Base() == 0 {
		layout = sqlmodel.DefaultTenantLayout()
	}
	tl, err := BuildRawTimeline(in.RawFrames)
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
	boundsByWatch := map[int]WatchObservedBound{}
	for _, b := range in.ObservedBounds {
		boundsByWatch[b.WatchID] = b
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

	if err := checkWT1(reads, causalByRead, tl, layout, f); err != nil {
		return err
	}
	if err := checkWT2AndWT3(watches, baseByWatch, boundsByWatch, tl, sm, layout, sharedSet, knownIDs, in.HistoryTrims, in.UnappliedPending, f); err != nil {
		return err
	}
	checkWT4(watches, in.AuthEvents, in.KillEvents, f)
	checkWT5(in.SnapshotEvidence, f)
	return nil
}

func collectKnownNameIDs(tl *RawTimeline) map[QualifiedName][]ids.ObjectID {
	out := map[QualifiedName][]ids.ObjectID{}
	add := func(qn QualifiedName, id ids.ObjectID) {
		if !slices.Contains(out[qn], id) {
			out[qn] = append(out[qn], id)
		}
	}
	for _, sid := range slices.Sorted(maps.Keys(tl.ByShard)) {
		for _, pt := range tl.ByShard[sid] {
			for _, qn := range slices.SortedFunc(maps.Keys(pt.namesAfter), compareQualifiedName) {
				add(qn, pt.namesAfter[qn].ID)
			}
		}
	}
	return out
}

func checkWT1(reads map[int]*readTrace, causal map[int]CausalReadState, tl *RawTimeline, layout sqlmodel.TenantLayout, f *checkcore.Findings) error {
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
			f.AddViolation("WT-1", "watermark read %d succeeded without causal observation state", rid)
			continue
		}
		violated := false
		if cs.ObservedEpoch < minWM.ShardMapEpoch {
			violated = true
			f.AddViolation("WT-1", "watermark read %d observed ShardMapEpoch %d < min_watermark ShardMapEpoch %d", rid, cs.ObservedEpoch, minWM.ShardMapEpoch)
		}
		if cs.ObservedEpoch == minWM.ShardMapEpoch && cs.ObservedLSN < minWM.LSN {
			violated = true
			f.AddViolation("WT-1", "watermark read %d observed LSN %d < min_watermark LSN %d on shard %q", rid, cs.ObservedLSN, minWM.LSN, cs.ShardID)
		}
		if minRef, wantRef := minWM.RefLSN.Get(); wantRef {
			obsRef, hasObsRef := cs.ObservedRefLSN.Get()
			if !hasObsRef || obsRef < minRef {
				violated = true
				f.AddViolation("WT-1", "watermark read %d observed RefLSN (%d, present=%t) < min_watermark RefLSN %d", rid, obsRef, hasObsRef, minRef)
			}
		}
		if cs.ObservedCatVer < minWM.CatalogVersion {
			violated = true
			f.AddViolation("WT-1", "watermark read %d observed CatalogVersion %d < min_watermark CatalogVersion %d", rid, cs.ObservedCatVer, minWM.CatalogVersion)
		}
		if cs.ObservedRows == nil {
			f.AddViolation("WT-1", "watermark read %d is missing observed rows", rid)
			continue
		}
		tnKey, tnRef, ok := readTenantArgs(rt.read.Tenant, tl, layout)
		if !ok {
			return errors.New("watchcheck: cannot resolve tenant type for WT-1 row verification")
		}
		var ps uint32
		if v, ok := rt.read.PageSize.Get(); ok {
			ps = v
		}
		var pt string
		if v, ok := rt.read.PageToken.Get(); ok {
			pt = v
		}
		want, err := EvalWatchQuery(tl, cs.ShardID, cs.ObservedLSN, cs.ObservedRefLSN, layout, tnKey, tnRef, rt.read.SQL, rt.read.Params, ps, pt, opt.None[ids.EpochMicros]())
		if err != nil {
			return err
		}
		gotRes := evalResult{mode: want.mode, ordered: want.ordered, rows: cs.ObservedRows}
		if !evalResultsEqual(gotRes, want) {
			violated = true
			f.AddViolation("WT-1", "watermark read %d returned rows at observed LSN %d (RefLSN=%v) that do not match raw-WAL state", rid, cs.ObservedLSN, cs.ObservedRefLSN)
		}
		if !violated {
			f.RecordScene(SceneCausalReadChecked, 1)
		}
	}
	return nil
}

func readTenantArgs(tnOpt opt.Val[history.TenantRef], tl *RawTimeline, layout sqlmodel.TenantLayout) (opt.Val[keyspace.Tenant], string, bool) {
	tn, hasTn := tnOpt.Get()
	if !hasTn {
		return opt.None[keyspace.Tenant](), "", true
	}
	ttID, ok := tl.TenantTypes[tn.Type]
	if !ok {
		// Fall back to layout lookup only when the name matches a known layout type.
		short := strings.TrimPrefix(tn.Type, "public.")
		if parsed, _, _, err := layout.SplitRef(short + sqlmodel.TenantRefSep + tn.ID); err == nil {
			ttID = parsed
		} else {
			return opt.None[keyspace.Tenant](), "", false
		}
	}
	return opt.Some(keyspace.ForTenant(ttID, tn.ID)), layout.Ref(ttID, tn.ID), true
}

func resolveWatchTenantType(tn history.TenantRef, aw opt.Val[history.DecodedWatermark], ov opt.Val[WatchBaseOverride], tl *RawTimeline) (ids.TenantTypeID, bool) {
	if d, ok := aw.Get(); ok && d.TenantTypeID != 0 {
		return d.TenantTypeID, true
	}
	if b, ok := ov.Get(); ok && b.Base.TenantTypeID != 0 {
		return b.Base.TenantTypeID, true
	}
	if id, ok := tl.TenantTypes[tn.Type]; ok && id != 0 {
		return id, true
	}
	return 0, false
}

func checkWT2AndWT3(
	watches map[int]*watchTrace,
	bases map[int]WatchBaseOverride,
	bounds map[int]WatchObservedBound,
	tl *RawTimeline,
	sm shardmap.Map,
	layout sqlmodel.TenantLayout,
	sharedSet map[string]bool,
	knownIDs map[QualifiedName][]ids.ObjectID,
	trims []HistoryTrimWindow,
	unappliedPending bool,
	f *checkcore.Findings,
) error {
	for _, wid := range slices.Sorted(maps.Keys(watches)) {
		wt := watches[wid]
		ovVal, hasOv := bases[wid]
		var ovOpt opt.Val[WatchBaseOverride]
		if hasOv {
			ovOpt = opt.Some(ovVal)
		}
		if wt.invoke.AfterWatermarkRaw.IsSome() && !wt.invoke.AfterWatermark.IsSome() {
			f.AddViolation("WT-2", "watch %d after_watermark could not be decoded", wid)
			continue
		}
		sid := shardmap.GlobalID
		var tnKey opt.Val[keyspace.Tenant]
		var tnRef string
		if tn, hasTn := wt.invoke.Tenant.Get(); hasTn {
			ttID, ok := resolveWatchTenantType(tn, wt.invoke.AfterWatermark, ovOpt, tl)
			if !ok {
				f.AddViolation("WT-2", "watch %d tenant type %q could not be resolved from catalog or watermark", wid, tn.Type)
				continue
			}
			tnKey = opt.Some(keyspace.ForTenant(ttID, tn.ID))
			tnRef = layout.Ref(ttID, tn.ID)
			if hasOv && ovVal.ShardID != "" {
				sid = ovVal.ShardID
			} else {
				sid = sm.ShardForTenant(ttID, tn.ID)
			}
		} else if hasOv && ovVal.ShardID != "" {
			sid = ovVal.ShardID
		}

		var base opt.Val[history.DecodedWatermark]
		if aw, ok := wt.invoke.AfterWatermark.Get(); ok {
			base = opt.Some(aw)
		} else if hasOv {
			base = opt.Some(ovVal.Base)
		}

		var watching opt.Val[history.DecodedWatermark]
		var changed opt.Val[history.DecodedWatermark]
		badFrameWM := false
		sawWatchingFrame := false
		for _, fr := range wt.frames {
			if fr.WatermarkRaw.IsSome() && !fr.Watermark.IsSome() {
				badFrameWM = true
				f.AddViolation("WT-2", "watch %d frame %d (%s) watermark could not be decoded", wid, fr.FrameSeq, fr.State)
				continue
			}
			switch fr.State {
			case history.WatchFrameWatching:
				sawWatchingFrame = true
				if !fr.Watermark.IsSome() {
					badFrameWM = true
					f.AddViolation("WT-2", "watch %d WATCHING frame %d is missing watermark", wid, fr.FrameSeq)
					continue
				}
				watching = fr.Watermark
			case history.WatchFrameChanged:
				if !fr.Watermark.IsSome() {
					badFrameWM = true
					f.AddViolation("WT-2", "watch %d CHANGED frame %d is missing watermark", wid, fr.FrameSeq)
					continue
				}
				changed = fr.Watermark
			case history.WatchFrameHeartbeat:
			}
		}
		if badFrameWM && !sawWatchingFrame {
			continue
		}

		bWM, hasBase := base.Get()
		wWM, hasWatch := watching.Get()
		cWM, hasChanged := changed.Get()

		// Choose the catalog snapshot at which to resolve query object IDs and LINKs.
		var refLSN opt.Val[logentry.LSN]
		var catLSN logentry.LSN
		switch {
		case hasBase:
			catLSN = bWM.LSN
			refLSN = bWM.RefLSN
		case hasWatch:
			catLSN = wWM.LSN
			refLSN = wWM.RefLSN
		case hasChanged:
			catLSN = cWM.LSN
			refLSN = cWM.RefLSN
		default:
			if pts := tl.ByShard[sid]; len(pts) > 0 {
				catLSN = pts[len(pts)-1].LSN
			}
		}
		refs, err := ResolveQueryRefs(wt.invoke.SQL, tl, sid, catLSN, refLSN)
		if err != nil {
			f.AddViolation("WT-2", "watch %d SQL %q could not be parsed for WT-2 inspection: %v", wid, wt.invoke.SQL, err)
			continue
		}
		readsShared := refs.ReadsShared || (hasOv && ovVal.ReadsShared)
		if !readsShared {
			for _, r := range refs.Names {
				if sharedSet[r.Name] || sharedSet[r.Schema+"."+r.Name] {
					readsShared = true
					break
				}
			}
		}
		var pageSize uint32
		if ps, ok := wt.invoke.PageSize.Get(); ok {
			pageSize = ps
		}
		var pageToken string
		if pt, ok := wt.invoke.PageToken.Get(); ok {
			pageToken = pt
		}

		// WT-3: Any basePos strictly before EvictionObservedAtLSN lacks history
		// guaranteed to cover the observed eviction boundary.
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
			if basePos >= tr.EvictionObservedAtLSN {
				continue
			}
			if hasWatch {
				wPos := wWM.LSN
				if tr.IsRef {
					wPos, _ = wWM.RefLSN.Get()
				}
				if wPos >= tr.EvictionObservedAtLSN {
					wt3Violated = true
					f.AddViolation("WT-3", "watch %d emitted WATCHING at position %d across eviction window [%d, %d] on shard %q (ref=%t)", wid, wPos, tr.FromLSN, tr.EvictionObservedAtLSN, tr.ShardID, tr.IsRef)
					continue
				}
			}
			if hasChanged {
				cPos := cWM.LSN
				if tr.IsRef {
					cPos, _ = cWM.RefLSN.Get()
				}
				if cPos >= tr.EvictionObservedAtLSN {
					f.RecordScene(SceneHistoryTrimConverged, 1)
				}
			}
		}

		// WT-2: Gap check (W_base, W_reg] when WATCHING was emitted.
		if !wt3Violated && hasBase && hasWatch {
			if wWM.ShardMapEpoch == bWM.ShardMapEpoch {
				gapPts := tl.PointsBetween(sid, bWM.LSN, wWM.LSN)
				hit, kind, err := findEffectiveChange(tl, sid, bWM.LSN, bWM.RefLSN, gapPts, false, refs, knownIDs, layout, tnKey, tnRef, wt.invoke.SQL, wt.invoke.Params, pageSize, pageToken)
				if err != nil {
					return err
				}
				if hit {
					f.AddViolation("WT-2", "watch %d emitted WATCHING at LSN %d across %s change in (%d, %d] on shard %q", wid, wWM.LSN, kind, bWM.LSN, wWM.LSN, sid)
				}
			}
			if readsShared {
				bRef, hasBRef := bWM.RefLSN.Get()
				wRef, hasWRef := wWM.RefLSN.Get()
				if hasBRef && hasWRef {
					refPts := tl.RefPointsBetween(bRef, wRef)
					hit, kind, err := findEffectiveChange(tl, sid, bWM.LSN, opt.Some(bRef), refPts, true, refs, knownIDs, layout, tnKey, tnRef, wt.invoke.SQL, wt.invoke.Params, pageSize, pageToken)
					if err != nil {
						return err
					}
					if hit {
						f.AddViolation("WT-2", "watch %d emitted WATCHING at RefLSN %d across SHARED %s change in (%d, %d]", wid, wRef, kind, bRef, wRef)
					}
				}
			}
		}

		// WT-2: Post-WATCHING missed change check runs regardless of whether
		// after_watermark was sent. It checks unboundedly when End is OK, or up
		// to ObservedBounds when the client cancelled after a bounded wait.
		// Truncated crash prefixes missing End are skipped.
		if hasWatch && !hasChanged {
			if end, hasEnd := wt.end.Get(); hasEnd {
				var (
					checkLocal bool
					upperLSN   logentry.LSN
					upperRef   opt.Val[logentry.LSN]
				)
				if end.Outcome == history.OK {
					checkLocal = true
					upperLSN = ^logentry.LSN(0)
					upperRef = opt.Some(^logentry.LSN(0))
				} else if bound, hasBound := bounds[wid]; hasBound {
					if local, hasLocal := bound.Local.Get(); hasLocal {
						if local.ShardID != sid {
							return fmt.Errorf("watchcheck: watch %d observed bound shard %q does not match target shard %q", wid, local.ShardID, sid)
						}
						checkLocal = true
						upperLSN = local.UpperLSN
					}
					upperRef = bound.UpperRefLSN
				}
				if checkLocal {
					afterPts := tl.PointsBetween(sid, wWM.LSN, upperLSN)
					hit, kind, err := findEffectiveChange(tl, sid, wWM.LSN, wWM.RefLSN, afterPts, false, refs, knownIDs, layout, tnKey, tnRef, wt.invoke.SQL, wt.invoke.Params, pageSize, pageToken)
					if err != nil {
						return err
					}
					if hit {
						f.AddViolation("WT-2", "watch %d remained in WATCHING from LSN %d across subsequent %s change without emitting CHANGED", wid, wWM.LSN, kind)
					}
				}
				if readsShared {
					if wRef, hasWRef := wWM.RefLSN.Get(); hasWRef {
						if uRef, hasURef := upperRef.Get(); hasURef {
							refPts := tl.RefPointsBetween(wRef, uRef)
							hit, kind, err := findEffectiveChange(tl, sid, wWM.LSN, opt.Some(wRef), refPts, true, refs, knownIDs, layout, tnKey, tnRef, wt.invoke.SQL, wt.invoke.Params, pageSize, pageToken)
							if err != nil {
								return err
							}
							if hit {
								f.AddViolation("WT-2", "watch %d remained in WATCHING from RefLSN %d across subsequent SHARED %s change without emitting CHANGED", wid, wRef, kind)
							}
						}
					}
				}
			}
		}

		// WT-2 / Shape D: Spurious CHANGED emitted at W_base with no touching commit
		// and no missing-RefLSN SHARED overflow.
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
		if hasChanged && hasBase && cWM.LSN > bWM.LSN {
			pts := tl.PointsBetween(sid, bWM.LSN, cWM.LSN)
			if len(pts) >= 2 && hasTransientRevert(tl, sid, bWM.LSN, pts, refs, knownIDs) {
				f.RecordScene(SceneTransientChangeCaught, 1)
			}
		}
	}
	return nil
}

func findEffectiveChange(
	tl *RawTimeline,
	sid ids.ShardID,
	baseLSN logentry.LSN,
	baseRef opt.Val[logentry.LSN],
	pts []TimelinePoint,
	isRef bool,
	refs ResolvedRefs,
	knownIDs map[QualifiedName][]ids.ObjectID,
	layout sqlmodel.TenantLayout,
	tnKey opt.Val[keyspace.Tenant],
	tnRef string,
	sqlText string,
	params []history.Value,
	pageSize uint32,
	pageToken string,
) (bool, string, error) {
	var (
		baseRes   evalResult
		baseReady bool
		baseErr   error
	)
	getBase := func() (evalResult, error) {
		if baseReady {
			return baseRes, baseErr
		}
		baseReady = true
		baseRes, baseErr = EvalWatchQuery(tl, sid, baseLSN, baseRef, layout, tnKey, tnRef, sqlText, params, pageSize, pageToken, opt.None[ids.EpochMicros]())
		return baseRes, baseErr
	}
	for _, pt := range pts {
		if !pt.TouchMatchesRefs(refs, knownIDs) {
			continue
		}
		if pt.CatalogChanged {
			return true, "catalog", nil
		}
		if pt.hasDirectStreamOp {
			return true, "stream", nil
		}
		curLSN := pt.LSN
		curRef := baseRef
		if isRef {
			curLSN = baseLSN
			curRef = opt.Some(pt.LSN)
		}
		bRes, bErr := getBase()
		if errors.Is(bErr, errNonPublicEval) {
			return true, changeKindOf(pt), nil
		}
		if bErr != nil {
			return false, "", bErr
		}
		var evalNow opt.Val[ids.EpochMicros]
		if !pt.LeaderTime.IsZero() {
			evalNow = opt.Some(ids.EpochMicrosOf(pt.LeaderTime))
		}
		cRes, cErr := EvalWatchQuery(tl, sid, curLSN, curRef, layout, tnKey, tnRef, sqlText, params, pageSize, pageToken, evalNow)
		if errors.Is(cErr, errNonPublicEval) {
			return true, changeKindOf(pt), nil
		}
		if cErr != nil {
			return false, "", cErr
		}
		if !evalResultsEqual(bRes, cRes) {
			return true, changeKindOf(pt), nil
		}
	}
	return false, "", nil
}

func changeKindOf(pt TimelinePoint) string {
	if pt.CatalogChanged {
		return "catalog"
	}
	if pt.HasStreamMutation {
		return "stream"
	}
	if pt.HasDLQMutation {
		return "dlq"
	}
	return "data"
}

func anyMatchingChange(pts []TimelinePoint, refs ResolvedRefs, knownIDs map[QualifiedName][]ids.ObjectID) (bool, string) {
	for _, pt := range pts {
		if !pt.TouchMatchesRefs(refs, knownIDs) {
			continue
		}
		return true, changeKindOf(pt)
	}
	return false, ""
}

// hasTransientRevert reports whether pts mutated at least one matching key away
// from its base state (at baseLSN) and reverted every mutated key back to that
// base value by the final point in pts.
func hasTransientRevert(tl *RawTimeline, sid ids.ShardID, baseLSN logentry.LSN, pts []TimelinePoint, refs ResolvedRefs, knownIDs map[QualifiedName][]ids.ObjectID) bool {
	if len(pts) < 2 {
		return false
	}
	basePt, _ := tl.PointAt(sid, baseLSN)
	last := pts[len(pts)-1]
	touchedKeys := map[string]bool{}
	sawDivergence := false
	for _, pt := range pts {
		if !pt.TouchMatchesRefs(refs, knownIDs) {
			continue
		}
		for _, k := range slices.Sorted(maps.Keys(pt.TouchedKeys)) {
			touchedKeys[k] = true
			bv, bOk := basePt.kvAfter[k]
			mv, mOk := pt.kvAfter[k]
			if bOk != mOk || !bytes.Equal(bv, mv) {
				sawDivergence = true
			}
		}
	}
	if !sawDivergence || len(touchedKeys) == 0 {
		return false
	}
	for _, k := range slices.Sorted(maps.Keys(touchedKeys)) {
		bv, bOk := basePt.kvAfter[k]
		lv, lOk := last.kvAfter[k]
		if bOk != lOk || !bytes.Equal(bv, lv) {
			return false
		}
	}
	return true
}

func checkWT4(watches map[int]*watchTrace, authEvents []AuthEvent, killEvents []KillEvent, f *checkcore.Findings) {
	for _, ae := range authEvents {
		wt := watches[ae.WatchID]
		if wt == nil {
			continue
		}
		boundary := eventBoundary(ae.CompletedAt, ae.At)
		if cCatVer, hasCat := ae.CommittedCatalogVersion.Get(); hasCat {
			for _, fr := range wt.frames {
				if fr.State != history.WatchFrameChanged {
					continue
				}
				if wm, ok := fr.Watermark.Get(); ok && wm.CatalogVersion >= cCatVer {
					f.AddViolation("WT-4", "watch %d delivered CHANGED frame %d at CatalogVersion %d at or after auth revocation %q committed at CatalogVersion %d", ae.WatchID, fr.FrameSeq, wm.CatalogVersion, ae.Reason, cCatVer)
				}
			}
		}
		if terminatedBeforeEvent(wt, boundary) {
			continue
		}
		end, hasEnd := wt.end.Get()
		if !hasEnd || end.ClientCancelled {
			if postAt, hasPost := ae.PostEventAt.Get(); hasPost {
				f.AddViolation("WT-4", "watch %d remained open past post-event time %s after auth revocation %q", ae.WatchID, postAt.Format(time.RFC3339Nano), ae.Reason)
			} else {
				f.AddViolation("WT-4", "watch %d remained open without terminating after auth revocation %q", ae.WatchID, ae.Reason)
			}
			continue
		}
		f.RecordScene(SceneAuthEvictionChecked, 1)
		bTime, hasBoundary := boundary.Get()
		for _, fr := range wt.frames {
			if fr.State != history.WatchFrameChanged {
				continue
			}
			if cCatVer, hasCat := ae.CommittedCatalogVersion.Get(); hasCat {
				if wm, ok := fr.Watermark.Get(); ok && wm.CatalogVersion >= cCatVer {
					continue
				}
			}
			if obsAt, hasObs := fr.ObservedAt.Get(); hasObs && hasBoundary && !obsAt.Before(bTime) {
				f.AddViolation("WT-4", "watch %d delivered CHANGED frame %d at %s after auth revocation %q at %s", ae.WatchID, fr.FrameSeq, obsAt.Format(time.RFC3339Nano), ae.Reason, bTime.Format(time.RFC3339Nano))
			}
		}
		if end.Outcome == history.OK {
			f.AddViolation("WT-4", "watch %d completed with OK instead of %s after auth revocation", ae.WatchID, ae.Reason)
			continue
		}
		if ae.Reason != "" && !matchesCodeOrReason(end.Code, end.Reason, ae.Reason) {
			got := ""
			if r, ok := end.Reason.Get(); ok {
				got = r
			} else if c, ok := end.Code.Get(); ok {
				got = c
			}
			f.AddViolation("WT-4", "watch %d ended with %q, want %q after auth revocation", ae.WatchID, got, ae.Reason)
		}
		if postAt, hasPost := ae.PostEventAt.Get(); hasPost {
			if endedAt, hasEndedAt := end.EndedAt.Get(); hasEndedAt && endedAt.After(postAt) {
				f.AddViolation("WT-4", "watch %d ended at %s after post-event time %s following auth revocation", ae.WatchID, endedAt.Format(time.RFC3339Nano), postAt.Format(time.RFC3339Nano))
			}
		}
	}

	// Verify KILL WATCH authorization directly without crediting stmtPrivUnmodelled.
	for _, ke := range killEvents {
		if !ke.CallerIsUnboundAdmin {
			f.RecordScene(SceneKillWatchChecked, 1)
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
		boundary := eventBoundary(ke.CompletedAt, ke.At)
		if terminatedBeforeEvent(wt, boundary) {
			continue
		}
		end, hasEnd := wt.end.Get()
		if !hasEnd || end.ClientCancelled {
			if postAt, hasPost := ke.PostEventAt.Get(); hasPost {
				f.AddViolation("WT-4", "watch %d remained open past post-event time %s after KILL WATCH succeeded", ke.TargetWatchID, postAt.Format(time.RFC3339Nano))
			} else {
				f.AddViolation("WT-4", "watch %d remained open without terminating after KILL WATCH succeeded", ke.TargetWatchID)
			}
			continue
		}
		f.RecordScene(SceneKillWatchChecked, 1)
		keAt, hasKeAt := boundary.Get()
		for _, fr := range wt.frames {
			if fr.State != history.WatchFrameChanged {
				continue
			}
			if obsAt, hasObs := fr.ObservedAt.Get(); hasObs && hasKeAt && !obsAt.Before(keAt) {
				f.AddViolation("WT-4", "watch %d delivered CHANGED frame %d at %s after KILL WATCH at %s", ke.TargetWatchID, fr.FrameSeq, obsAt.Format(time.RFC3339Nano), keAt.Format(time.RFC3339Nano))
			}
		}
		if r, ok := end.Reason.Get(); !ok || r != reasons.QueryKilled.Reason() {
			f.AddViolation("WT-4", "killed watch %d ended with reason %q, want QUERY_KILLED", ke.TargetWatchID, r)
		}
		if postAt, hasPost := ke.PostEventAt.Get(); hasPost {
			if endedAt, hasEndedAt := end.EndedAt.Get(); hasEndedAt && endedAt.After(postAt) {
				f.AddViolation("WT-4", "killed watch %d ended at %s after post-event time %s", ke.TargetWatchID, endedAt.Format(time.RFC3339Nano), postAt.Format(time.RFC3339Nano))
			}
		}
	}
}

func eventBoundary(completedAt, sentAt opt.Val[time.Time]) opt.Val[time.Time] {
	if completedAt.IsSome() {
		return completedAt
	}
	return sentAt
}

func terminatedBeforeEvent(wt *watchTrace, boundary opt.Val[time.Time]) bool {
	end, hasEnd := wt.end.Get()
	if !hasEnd || end.Outcome != history.OK {
		return false
	}
	evAt, hasEvAt := boundary.Get()
	if !hasEvAt {
		return false
	}
	endedAt, hasEndedAt := end.EndedAt.Get()
	sawChanged := false
	for _, fr := range wt.frames {
		if fr.State != history.WatchFrameChanged {
			continue
		}
		sawChanged = true
		if obsAt, hasObs := fr.ObservedAt.Get(); hasObs {
			if !obsAt.Before(evAt) {
				return false
			}
			continue
		}
		if !hasEndedAt || !endedAt.Before(evAt) {
			return false
		}
	}
	if sawChanged {
		return true
	}
	return hasEndedAt && endedAt.Before(evAt)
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
		if o.MaxAllowedIdleAge <= 0 {
			f.AddViolation("WT-5", "watch %d has non-positive MaxAllowedIdleAge %s", o.WatchID, o.MaxAllowedIdleAge)
			continue
		}
		if o.ObservedOldestAge > o.MaxAllowedIdleAge {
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
