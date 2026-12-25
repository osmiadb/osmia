package completedcheck

import (
	"bytes"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

func checkPurgedErasure(
	layers map[ids.ShardID]history.Model,
	purged []PurgedTenantSpec,
	walPurges map[shardTenantKey][]logentry.LSN,
	latestPutLSN map[recordKey]logentry.LSN,
	latestPutByTimeLSN map[string]logentry.LSN,
	latestPutByTenant map[shardTenantKey]logentry.LSN,
	compacted map[ids.ShardID][]byte,
	findings *checkcore.Findings,
) {
	maxPurge := map[shardTenantKey]logentry.LSN{}
	for _, stk := range slices.SortedFunc(maps.Keys(walPurges), compareShardTenantKey) {
		lsns := walPurges[stk]
		if len(lsns) > 0 {
			maxPurge[stk] = lsns[len(lsns)-1]
		}
	}
	for _, p := range purged {
		stk := shardTenantKey{sid: p.ShardID, tenant: p.Tenant}
		if lsn, ok := p.PurgeLSN.Get(); ok && lsn > maxPurge[stk] {
			maxPurge[stk] = lsn
		}
	}

	for _, p := range purged {
		stk := shardTenantKey{sid: p.ShardID, tenant: p.Tenant}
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
		if !p.Tenant.HasTenant() {
			continue
		}
		part, err := checkcore.EncodedTenantKeyPart(p.Tenant)
		if err != nil || len(part) == 0 {
			continue
		}
		if blob, ok := compacted[p.ShardID]; ok && bytes.Contains(blob, part) {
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

type purgeWindow struct {
	hasInterval bool
	invoked     int
	ended       int
}

func resolvePurgeWindows(
	ops []history.Op,
	commitOps map[checkcore.CommitRef]int,
	purged []PurgedTenantSpec,
	walPurges map[shardTenantKey][]logentry.LSN,
) map[keyspace.Tenant][]purgeWindow {
	opByID := make(map[int]history.Op, len(ops))
	for _, op := range ops {
		opByID[op.ID] = op
	}
	out := map[keyspace.Tenant][]purgeWindow{}
	for _, p := range purged {
		var w purgeWindow
		if opID, ok := p.PurgeOp.Get(); ok {
			if op, found := opByID[opID]; found {
				w = purgeWindow{hasInterval: true, invoked: op.Invoked, ended: op.Ended}
			}
		}
		if !w.hasInterval && commitOps != nil {
			var lsns []logentry.LSN
			if l, ok := p.PurgeLSN.Get(); ok {
				lsns = append(lsns, l)
			}
			lsns = append(lsns, walPurges[shardTenantKey{sid: p.ShardID, tenant: p.Tenant}]...)
			for _, lsn := range lsns {
				if opIdx, ok := commitOps[checkcore.CommitRef{Shard: p.ShardID, LSN: lsn}]; ok && opIdx >= 0 && opIdx < len(ops) {
					op := ops[opIdx]
					w = purgeWindow{hasInterval: true, invoked: op.Invoked, ended: op.Ended}
					break
				}
			}
		}
		out[p.Tenant] = append(out[p.Tenant], w)
	}
	return out
}

func readAfterPurge(op history.Op, windows []purgeWindow) bool {
	if len(windows) == 0 {
		return false
	}
	for _, w := range windows {
		if !w.hasInterval {
			return true
		}
		// A read that ended strictly before the purge started is legal.
		if op.Ended >= 0 && op.Ended < w.invoked {
			continue
		}
		return true
	}
	return false
}

func checkCompletedReads(
	reads []CompletedReadCheck,
	ops []history.Op,
	commitOps map[checkcore.CommitRef]int,
	liveRecs map[recordKey]consumerkey.CompletedRecord,
	walOutcomes map[recordKey]map[consumerkey.CompletedOutcome]bool,
	purged []PurgedTenantSpec,
	walPurges map[shardTenantKey][]logentry.LSN,
	findings *checkcore.Findings,
) {
	purgeWindows := resolvePurgeWindows(ops, commitOps, purged, walPurges)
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
		if len(sr.Columns) == len(completedFixedColumns) || len(sr.Columns) == len(completedFixedColumns)+1 {
			for i, want := range completedFixedColumns {
				if sr.Columns[i].Name != want {
					findings.AddViolation("EV-12", "completed_events() operation %d column %d is %q, want %q", r.Op.ID, i, sr.Columns[i].Name, want)
					bad = true
				}
			}
		}
		outIdx, hasOut := colIdx["_outcome"]
		idIdx, hasID := colIdx["_event_id"]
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

			if readAfterPurge(r.Op, purgeWindows[r.Tenant]) {
				findings.AddViolation("SE-8", "completed_events() operation %d returned purged tenant event %x", r.Op.ID, evID)
				bad = true
			}
			if r.ObjectID == 0 || !haveHistory {
				continue
			}
			rk := recordKey{objID: r.ObjectID, tenant: r.Tenant, eventID: evID}
			liveRec, isLive := liveRecs[rk]
			histOuts, inWAL := walOutcomes[rk]
			if !isLive && !inWAL {
				leaked := false
				if !r.CrossTenant {
					for _, other := range slices.SortedFunc(maps.Keys(liveRecs), compareRecordKey) {
						if other.objID == r.ObjectID && other.eventID == evID && other.tenant != r.Tenant {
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
			if isLive {
				if gotOutcome != liveRec.Outcome.String() {
					findings.AddViolation("EV-12", "completed_events() operation %d returned _outcome %q for event %x, want %s", r.Op.ID, gotOutcome, evID, liveRec.Outcome)
					bad = true
				}
				continue
			}
			matchedOut := false
			for _, o := range slices.Sorted(maps.Keys(histOuts)) {
				if histOuts[o] && o.String() == gotOutcome {
					matchedOut = true
					break
				}
			}
			if !matchedOut {
				findings.AddViolation("EV-12", "completed_events() operation %d returned _outcome %q for event %x, which was never recorded with that outcome", r.Op.ID, gotOutcome, evID)
				bad = true
			}
		}
		if !bad {
			findings.RecordScene(SceneCompletedEventsReadOK, 1)
		}
	}
}
