package completedcheck

import (
	"bytes"
	"maps"
	"slices"
	"strconv"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

func checkPurgedErasure(
	layers map[ids.ShardID]history.Model,
	purged []PurgedTenantSpec,
	walPurges map[checkcore.ShardTenant][]logentry.LSN,
	latestPutLSN map[recordKey]logentry.LSN,
	latestPutByTimeLSN map[string]logentry.LSN,
	latestPutByTenant map[checkcore.ShardTenant]logentry.LSN,
	latestTenantWrite map[checkcore.ShardTenant]logentry.LSN,
	compacted map[ids.ShardID][]byte,
	findings *checkcore.Findings,
) {
	maxPurge := map[checkcore.ShardTenant]logentry.LSN{}
	for _, stk := range slices.SortedFunc(maps.Keys(walPurges), checkcore.CompareShardTenant) {
		lsns := walPurges[stk]
		if len(lsns) > 0 {
			maxPurge[stk] = lsns[len(lsns)-1]
		}
	}
	for _, p := range purged {
		stk := checkcore.ShardTenant{Shard: p.ShardID, Tenant: p.Tenant}
		if lsn, ok := p.PurgeLSN.Get(); ok && lsn > maxPurge[stk] {
			maxPurge[stk] = lsn
		}
	}

	for _, p := range purged {
		stk := checkcore.ShardTenant{Shard: p.ShardID, Tenant: p.Tenant}
		lastPurge, hasPurgeLSN := maxPurge[stk]
		for _, sid := range slices.Sorted(maps.Keys(layers)) {
			if sid == shardmap.MetaID {
				continue
			}
			for _, ks := range slices.Sorted(maps.Keys(layers[sid].Tables)) {
				k := []byte(ks)
				if !bytes.HasPrefix(k, keys.CompletedEvent.Tag()) {
					continue
				}
				info, ok := checkcore.DecodeCompletedKey(k)
				if !ok || info.Tenant != p.Tenant {
					continue
				}
				// Allow rows written strictly after the purge LSN (tenant reuse).
				if hasPurgeLSN && sid == p.ShardID {
					switch info.Kind {
					case checkcore.CompletedKeyRecord:
						if objID, tn, evID, err := consumerkey.DecodeCompletedRecordKey(k); err == nil {
							if putLSN, written := latestPutLSN[recordKey{objID: objID, tenant: tn, eventID: evID}]; written && putLSN > lastPurge {
								continue
							}
						}
					case checkcore.CompletedKeyByTime:
						if putLSN, written := latestPutByTimeLSN[ks]; written && putLSN > lastPurge {
							continue
						}
					case checkcore.CompletedKeyCounts:
						if putLSN, written := latestPutByTenant[stk]; written && putLSN > lastPurge {
							continue
						}
					case checkcore.CompletedKeyShardCounts, checkcore.CompletedKeyBucketAge, checkcore.CompletedKeyBucketByID:
					}
				}
				findings.AddViolation("SE-8", "purged tenant %q still has live completed_event key %x on shard %q after purge LSN %d", p.TenantID, k, sid, lastPurge)
			}
		}
		blob, hasBlob := compacted[p.ShardID]
		if !hasBlob {
			continue
		}
		for _, marker := range p.PrePurgeMarkers {
			if len(marker) > 0 && bytes.Contains(blob, marker) {
				findings.AddViolation("SE-8", "compacted storage on shard %q still contains pre-purge marker %x of purged tenant %q after purge LSN %d", p.ShardID, marker, p.TenantID, lastPurge)
			}
		}
		if !p.Tenant.HasTenant() {
			continue
		}
		// Skip raw tenant-key byte checks for a tenant legitimately recreated
		// strictly after its latest purge LSN.
		if hasPurgeLSN && latestTenantWrite[stk] > lastPurge {
			continue
		}
		part, err := checkcore.EncodedTenantKeyPart(p.Tenant)
		if err != nil || len(part) == 0 {
			continue
		}
		if bytes.Contains(blob, part) {
			findings.AddViolation("SE-8", "compacted storage on shard %q still contains encoded tenant key bytes of purged tenant %q after purge LSN %d", p.ShardID, p.TenantID, lastPurge)
		}
	}
}

var completedFixedColumns = []string{
	"_event_id",
	"_seq",
	"_completed_at",
	"_outcome",
	"_deliver_count",
	"_defer_count",
	"_redrive_count",
	"_last_error",
}

func valueText(v history.Value) (string, bool) {
	switch {
	case v.String != nil:
		return *v.String, true
	case v.UUID != nil:
		return *v.UUID, true
	default:
		return "", false
	}
}

func tenantKeyText(v history.Value) (string, bool) {
	switch {
	case v.String != nil:
		return *v.String, true
	case v.UUID != nil:
		return *v.UUID, true
	case v.Int64 != nil:
		return strconv.FormatInt(*v.Int64, 10), true
	case v.Uint64 != nil:
		return strconv.FormatUint(*v.Uint64, 10), true
	default:
		return "", false
	}
}

func outcomeAllowed(got string, liveRec consumerkey.CompletedRecord, isLive bool, histOuts map[consumerkey.CompletedOutcome]bool) bool {
	if isLive && got == liveRec.Outcome.String() {
		return true
	}
	for _, o := range slices.Sorted(maps.Keys(histOuts)) {
		if histOuts[o] && o.String() == got {
			return true
		}
	}
	return false
}

func tenantColIndex(r CompletedReadCheck, cols []history.Column, colIdx map[string]int, fixedMatch bool) (int, bool) {
	if r.TenantColumn != "" {
		idx, ok := colIdx[r.TenantColumn]
		return idx, ok
	}
	if fixedMatch && len(cols) == len(completedFixedColumns)+1 {
		return len(completedFixedColumns), true
	}
	return -1, false
}

func objectTenantType(objID ids.ObjectID, initialCfgs map[ids.ObjectID]ObjectConfig, finalCfgs map[shardObjKey]ObjectConfig) ids.TenantTypeID {
	if cfg, ok := initialCfgs[objID]; ok && cfg.TenantType != ids.NoTenantType {
		return cfg.TenantType
	}
	for _, so := range slices.SortedFunc(maps.Keys(finalCfgs), compareShardObjKey) {
		if so.objID == objID && finalCfgs[so].TenantType != ids.NoTenantType {
			return finalCfgs[so].TenantType
		}
	}
	return ids.NoTenantType
}

func compareShardObjKey(a, b shardObjKey) int {
	if a.sid != b.sid {
		if a.sid < b.sid {
			return -1
		}
		return 1
	}
	if a.objID < b.objID {
		return -1
	}
	if a.objID > b.objID {
		return 1
	}
	return 0
}

func checkCompletedReads(
	reads []CompletedReadCheck,
	ops []history.Op,
	commitOps map[checkcore.CommitRef]int,
	initialCfgs map[ids.ObjectID]ObjectConfig,
	finalCfgs map[shardObjKey]ObjectConfig,
	liveRecs map[recordKey]consumerkey.CompletedRecord,
	walOutcomes map[recordKey]map[consumerkey.CompletedOutcome]bool,
	latestPutLSN map[recordKey]logentry.LSN,
	purged []PurgedTenantSpec,
	walPurges map[checkcore.ShardTenant][]logentry.LSN,
	findings *checkcore.Findings,
) {
	refs := make([]checkcore.PurgeRef, 0, len(purged))
	for _, p := range purged {
		refs = append(refs, checkcore.PurgeRef{
			Tenant:   p.Tenant,
			ShardID:  p.ShardID,
			PurgeLSN: p.PurgeLSN,
			PurgeOp:  p.PurgeOp,
		})
	}
	purgeWindows := checkcore.ResolvePurgeWindows(ops, commitOps, refs, walPurges)
	haveHistory := len(liveRecs) > 0 || len(walOutcomes) > 0

	for _, r := range reads {
		if r.Op.Outcome == history.Fail && r.Op.Reason == "PERMISSION_DENIED" {
			// Unmodelled completed_events() reads never credit verified denials.
			if r.Modelled && r.Allows {
				findings.AddViolation("AU-1", "authorized completed_events() read operation %d was denied with PERMISSION_DENIED", r.Op.ID)
			}
			continue
		}
		if r.Op.Outcome != history.OK || r.Op.Response == nil {
			continue
		}
		bad := false
		if r.Modelled && !r.Allows {
			findings.AddViolation("TN-3", "unauthorized completed_events() read operation %d succeeded", r.Op.ID)
			bad = true
		}
		if r.Op.Request != nil && r.Op.Request.HasJWT() {
			if bt, bound := r.Auth.Credential.BoundTenant.Get(); bound && r.CrossTenant {
				findings.AddViolation("TN-3", "tenant-bound JWT %q ran CROSS TENANT completed_events() in operation %d", bt.ID, r.Op.ID)
				bad = true
			}
		}
		if len(r.Op.Response.Results) == 0 {
			continue
		}
		sr := r.Op.Response.Results[0]
		colIdx := make(map[string]int, len(sr.Columns))
		for i, c := range sr.Columns {
			colIdx[c.Name] = i
		}
		fixedMatch := len(sr.Columns) == len(completedFixedColumns) || len(sr.Columns) == len(completedFixedColumns)+1
		if fixedMatch {
			for i, want := range completedFixedColumns {
				if sr.Columns[i].Name != want {
					findings.AddViolation("EV-12", "completed_events() operation %d column %d is %q, want %q", r.Op.ID, i, sr.Columns[i].Name, want)
					bad = true
					fixedMatch = false
				}
			}
		}
		outIdx, hasOut := colIdx["_outcome"]
		idIdx, hasID := colIdx["_event_id"]
		tnIdx, hasTNCol := tenantColIndex(r, sr.Columns, colIdx, fixedMatch)
		seenIDs := map[[16]byte]bool{}
		for rowNum, row := range sr.Rows {
			var gotOutcome string
			var hasOutcomeText bool
			if hasOut && outIdx < len(row) {
				if s, ok := valueText(row[outIdx]); ok {
					gotOutcome, hasOutcomeText = s, true
					switch s {
					case "ACK", "TERM", "MAX_DELIVER", "MAX_DEFER":
					default:
						findings.AddViolation("EV-12", "completed_events() operation %d row %d has invalid _outcome %q", r.Op.ID, rowNum, s)
						bad = true
					}
				}
			}
			if !hasID || idIdx >= len(row) {
				continue
			}
			idStr, ok := valueText(row[idIdx])
			if !ok {
				continue
			}
			evID, err := parseUUID16(idStr)
			if err != nil {
				findings.AddViolation("EV-12", "completed_events() operation %d row %d has invalid _event_id %q", r.Op.ID, rowNum, idStr)
				bad = true
				continue
			}
			if seenIDs[evID] {
				findings.AddViolation("EV-12", "completed_events() operation %d returned duplicate _event_id %x", r.Op.ID, evID)
				bad = true
			}
			seenIDs[evID] = true

			rowTenant := r.Tenant
			rowTenantKnown := !r.CrossTenant
			if r.CrossTenant && hasTNCol && tnIdx < len(row) {
				if tid, ok := tenantKeyText(row[tnIdx]); ok {
					// With an unknown tenant type, the row matches candidate
					// records of any tenant.
					if tt := objectTenantType(r.ObjectID, initialCfgs, finalCfgs); tt != ids.NoTenantType {
						rowTenant = keyspace.ForTenant(tt, tid)
						rowTenantKnown = true
					}
				}
			}

			// CROSS TENANT read without a projected tenant-key column matches
			// candidate records for (ObjectID, evID) across tenants.
			if r.CrossTenant && !rowTenantKnown {
				if r.ObjectID == 0 || !haveHistory {
					continue
				}
				cands := matchingRecordKeys(r.ObjectID, evID, liveRecs, walOutcomes)
				if len(cands) == 0 {
					findings.AddViolation("EV-12", "completed_events() operation %d returned unknown or fabricated _event_id %x", r.Op.ID, evID)
					bad = true
					continue
				}
				allPurged := true
				for _, ck := range cands {
					if !recordAfterPurge(r.Op, ck, purgeWindows[ck.tenant], latestPutLSN) {
						allPurged = false
						break
					}
				}
				if allPurged {
					findings.AddViolation("SE-8", "completed_events() operation %d returned purged tenant event %x", r.Op.ID, evID)
					bad = true
				}
				if !hasOutcomeText {
					continue
				}
				anyOutOK := false
				for _, ck := range cands {
					liveRec, isLive := liveRecs[ck]
					histOuts := walOutcomes[ck]
					if outcomeAllowed(gotOutcome, liveRec, isLive, histOuts) {
						anyOutOK = true
						break
					}
				}
				if !anyOutOK {
					findings.AddViolation("EV-12", "completed_events() operation %d returned _outcome %q for event %x, which was never recorded with that outcome", r.Op.ID, gotOutcome, evID)
					bad = true
				}
				continue
			}

			rk := recordKey{objID: r.ObjectID, tenant: rowTenant, eventID: evID}
			if recordAfterPurge(r.Op, rk, purgeWindows[rowTenant], latestPutLSN) {
				findings.AddViolation("SE-8", "completed_events() operation %d returned purged tenant event %x", r.Op.ID, evID)
				bad = true
			}
			if r.ObjectID == 0 || !haveHistory {
				continue
			}
			liveRec, isLive := liveRecs[rk]
			histOuts, inWAL := walOutcomes[rk]
			if !isLive && !inWAL {
				leaked := false
				if !r.CrossTenant {
					for _, other := range slices.SortedFunc(maps.Keys(liveRecs), compareRecordKey) {
						if other.objID == r.ObjectID && other.eventID == evID && other.tenant != rowTenant {
							findings.AddViolation("TN-1", "completed_events() operation %d leaked foreign tenant event %x", r.Op.ID, evID)
							leaked = true
							bad = true
							break
						}
					}
				}
				if !leaked {
					findings.AddViolation("EV-12", "completed_events() operation %d returned unknown or fabricated _event_id %x", r.Op.ID, evID)
					bad = true
				}
				continue
			}
			if !hasOutcomeText {
				continue
			}
			if !outcomeAllowed(gotOutcome, liveRec, isLive, histOuts) {
				if isLive && !inWAL {
					findings.AddViolation("EV-12", "completed_events() operation %d returned _outcome %q for event %x, want %s", r.Op.ID, gotOutcome, evID, liveRec.Outcome)
				} else {
					findings.AddViolation("EV-12", "completed_events() operation %d returned _outcome %q for event %x, which was never recorded with that outcome", r.Op.ID, gotOutcome, evID)
				}
				bad = true
			}
		}
		if !bad {
			findings.RecordScene(SceneCompletedEventsReadOK, 1)
		}
	}
}

func recordAfterPurge(op history.Op, rk recordKey, windows []checkcore.PurgeWindow, latestPutLSN map[recordKey]logentry.LSN) bool {
	return checkcore.ReadAfterPurge(op, windows, func(latestCompleted opt.Val[logentry.LSN]) bool {
		purgeLSN, hasPurgeLSN := latestCompleted.Get()
		if !hasPurgeLSN {
			return false
		}
		putLSN, written := latestPutLSN[rk]
		return written && putLSN > purgeLSN
	})
}

func matchingRecordKeys(
	objID ids.ObjectID,
	evID [16]byte,
	liveRecs map[recordKey]consumerkey.CompletedRecord,
	walOutcomes map[recordKey]map[consumerkey.CompletedOutcome]bool,
) []recordKey {
	seen := map[recordKey]bool{}
	var out []recordKey
	for _, rk := range slices.SortedFunc(maps.Keys(liveRecs), compareRecordKey) {
		if rk.objID == objID && rk.eventID == evID && !seen[rk] {
			seen[rk] = true
			out = append(out, rk)
		}
	}
	for _, rk := range slices.SortedFunc(maps.Keys(walOutcomes), compareRecordKey) {
		if rk.objID == objID && rk.eventID == evID && !seen[rk] {
			seen[rk] = true
			out = append(out, rk)
		}
	}
	return out
}
