package completedcheck

import (
	"bytes"
	"maps"
	"math"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

// maxCompletedEvictPerSettle mirrors commitrequest.MaxCompletedEvictPerSettle
// because test/harness/check does not import internal/commitrequest.
const maxCompletedEvictPerSettle = 8

type expectedState struct {
	outcome consumerkey.CompletedOutcome
	lsn     logentry.LSN
	shard   ids.ShardID
	evicted bool
	cleared bool
}

type walSummary struct {
	finalCfgs          map[shardObjKey]ObjectConfig
	sizeExempt         map[shardObjKey]bool
	walOutcomes        map[recordKey]map[consumerkey.CompletedOutcome]bool
	latestPutLSN       map[recordKey]logentry.LSN
	latestPutByTimeLSN map[string]logentry.LSN
	latestPutByTenant  map[checkcore.ShardTenant]logentry.LSN
	purges             map[checkcore.ShardTenant][]logentry.LSN
	// latestTenantWrite is the last LSN that wrote data of a purged tenant on
	// its shard.
	latestTenantWrite map[checkcore.ShardTenant]logentry.LSN
}

type streamTenantKey struct {
	stream ids.ObjectID
	tenant keyspace.Tenant
}

type consumerTenantKey struct {
	objID  ids.ObjectID
	tenant keyspace.Tenant
}

type streamVisDelCounts struct {
	byVisible int
	bySeq     int
	byEmitted int
}

func (c streamVisDelCounts) completeCount() int {
	return min(c.byVisible, c.bySeq, c.byEmitted)
}

func checkWALAndEV12(
	sm shardmap.Map,
	in Input,
	initialCfgs map[ids.ObjectID]ObjectConfig,
) walSummary {
	expected := map[recordKey]expectedState{}
	for _, exp := range in.ExpectedOutcomes {
		sid := exp.ShardID
		if sid == "" {
			sid = shardmap.GlobalID
			if id, has := exp.Tenant.ID(); has {
				sid = sm.ShardForTenant(exp.Tenant.TypeID(), id)
			}
		}
		rk := recordKey{objID: exp.ObjectID, tenant: exp.Tenant, eventID: exp.EventID}
		expected[rk] = expectedState{outcome: exp.Outcome, lsn: exp.CommitLSN, shard: sid}
	}

	ws := walSummary{
		finalCfgs:          map[shardObjKey]ObjectConfig{},
		sizeExempt:         map[shardObjKey]bool{},
		walOutcomes:        map[recordKey]map[consumerkey.CompletedOutcome]bool{},
		latestPutLSN:       map[recordKey]logentry.LSN{},
		latestPutByTimeLSN: map[string]logentry.LSN{},
		latestPutByTenant:  map[checkcore.ShardTenant]logentry.LSN{},
		purges:             map[checkcore.ShardTenant][]logentry.LSN{},
		latestTenantWrite:  map[checkcore.ShardTenant]logentry.LSN{},
	}
	streamTenantTypes := map[ids.ObjectID]ids.TenantTypeID{}

	explicitPurgeTenantsAt := map[checkcore.CommitRef]map[keyspace.Tenant]bool{}
	for _, p := range in.PurgedTenants {
		if lsn, ok := p.PurgeLSN.Get(); ok {
			checkcore.RecordPurgeLSN(ws.purges, p.ShardID, p.Tenant, lsn)
			ref := checkcore.CommitRef{Shard: p.ShardID, LSN: lsn}
			if explicitPurgeTenantsAt[ref] == nil {
				explicitPurgeTenantsAt[ref] = map[keyspace.Tenant]bool{}
			}
			explicitPurgeTenantsAt[ref][p.Tenant] = true
		}
	}

	// Track per-shard config and ConsumerShardMeta evolution independently so
	// one shard's ALTER or retention counter never leaks into another shard.
	for _, sid := range slices.Sorted(maps.Keys(in.CommitsByShard)) {
		if sid == shardmap.MetaID {
			continue
		}
		cfgs := maps.Clone(initialCfgs)
		if cfgs == nil {
			cfgs = map[ids.ObjectID]ObjectConfig{}
		}
		state := map[recordKey]consumerkey.CompletedRecord{}
		stateBytes := map[recordKey]uint64{}
		prevDropped := map[ids.ObjectID]uint64{}
		var recordedCount, recordedDiskFullCount, evictAgeCount, evictSizeCount uint64

		for _, cm := range in.CommitsByShard[sid] {
			e, err := logentry.DecodeEntry(cm.LSN, cm.Data)
			if err != nil {
				in.Findings.AddViolation("EV-9", "shard %q commit LSN %d failed to decode: %v", sid, cm.LSN, err)
				continue
			}
			recordTenantWrites(ws.latestTenantWrite, in.PurgedTenants, sid, cm.LSN, e)

			droppedObjs := map[ids.ObjectID]bool{}
			loweredObjs := map[ids.ObjectID]bool{}
			for _, m := range e.Mutations {
				switch mut := m.(type) {
				case logentry.TablePut:
					if !bytes.HasPrefix(mut.Key, keys.Descriptor.Tag()) {
						continue
					}
					if id, derr := catalog.DecodeDescriptorKey(mut.Key); derr == nil {
						if d, derr := catalog.DecodeDescriptor(id, mut.Value); derr == nil {
							if s, ok := d.(*catalog.Stream); ok {
								streamTenantTypes[ids.ObjectID(id)] = s.Schema.TenantTypeID()
							}
							prev, hadPrev := cfgs[ids.ObjectID(id)]
							updateObjCfg(cfgs, ids.ObjectID(id), d)
							next := cfgs[ids.ObjectID(id)]
							if hadPrev && next.CompletedMaxSizeBytes < prev.CompletedMaxSizeBytes {
								loweredObjs[ids.ObjectID(id)] = true
							}
						}
					}
				case logentry.TableDelete:
					if !bytes.HasPrefix(mut.Key, keys.Descriptor.Tag()) {
						continue
					}
					if id, derr := catalog.DecodeDescriptorKey(mut.Key); derr == nil {
						oid := ids.ObjectID(id)
						droppedObjs[oid] = true
						if prev, ok := cfgs[oid]; ok {
							prev.Dropped = true
							cfgs[oid] = prev
						}
					}
				}
			}

			var (
				compRanges        []logentry.TableDeleteRange
				cstateRanges      []logentry.TableDeleteRange
				consumerTruncates = map[consumerTenantKey]bool{}
				streamTruncates   = map[streamTenantKey]bool{}
				statsPurgeTenants = map[keyspace.Tenant]bool{}
				streamDropIDs     = map[ids.ObjectID]bool{}
				streamVisDels     = map[streamTenantKey]streamVisDelCounts{}
				curDropped        = map[ids.ObjectID]uint64{}
				puts02            = map[recordKey]consumerkey.CompletedRecord{}
				putSizes02        = map[recordKey]uint64{}
				puts02ByObj       = map[ids.ObjectID]int{}
				dels02            = map[recordKey]bool{}
				activeDels        = map[recordKey]bool{}
				activePuts        = map[recordKey]bool{}
				pendingPuts       = map[recordKey]bool{}
				dlqPuts           = map[recordKey]consumerkey.DeadLetterReason{}
				dlqDels           = map[recordKey][]ids.EpochMicros{}
			)

			for _, m := range e.Mutations {
				switch mut := m.(type) {
				case logentry.StreamDelete:
					if mut.Drop {
						streamDropIDs[mut.Stream] = true
					}
				case logentry.TableDeleteRange:
					if checkcore.IsCompletedRange(mut) {
						compRanges = append(compRanges, mut)
					}
					if checkcore.IsConsumerRange(mut) {
						cstateRanges = append(cstateRanges, mut)
						if oid, tn, rest, err := consumerkey.DecodeConsumerStatePrefix(mut.Lower); err == nil && len(rest) == 0 {
							if want, serr := consumerkey.ConsumerStateSpan(oid, tn.Scope()); serr == nil && bytes.Equal(mut.Lower, want.Start) && bytes.Equal(mut.Upper, want.End) {
								consumerTruncates[consumerTenantKey{objID: oid, tenant: tn}] = true
							}
						}
					}
					if checkcore.IsStreamRange(mut) {
						if streamID, tn, rest, err := streamkey.DecodeStreamEventPrefix(mut.Lower); err == nil && len(rest) == 0 {
							if want, serr := streamkey.StreamEventSpan(streamID, tn.Scope()); serr == nil && bytes.Equal(mut.Lower, want.Start) && bytes.Equal(mut.Upper, want.End) {
								streamTruncates[streamTenantKey{stream: streamID, tenant: tn}] = true
							}
						}
					}
					if checkcore.IsStatsRange(mut) {
						if tn, rest, err := keyspace.DecodeTenantStatsPrefix(mut.Lower); err == nil && len(rest) == 0 && tn.HasTenant() {
							if want, serr := keyspace.TenantStatsSpan(tn.Scope()); serr == nil && bytes.Equal(mut.Lower, want.Start) && bytes.Equal(mut.Upper, want.End) {
								statsPurgeTenants[tn] = true
								checkcore.RecordPurgeLSN(ws.purges, sid, tn, cm.LSN)
							}
						}
					}
				case logentry.TablePut:
					switch {
					case bytes.HasPrefix(mut.Key, keys.CompletedEvent.Tag()):
						if objID, tn, evID, derr := consumerkey.DecodeCompletedRecordKey(mut.Key); derr == nil {
							rec, rerr := consumerkey.DecodeCompletedRecord(mut.Value)
							if rerr == nil {
								rk := recordKey{objID: objID, tenant: tn, eventID: evID}
								puts02[rk] = rec
								puts02ByObj[objID]++
								if sz, serr := consumerkey.CompletedRecordBytes(mut.Key, mut.Value); serr == nil {
									putSizes02[rk] = sz
								}
								if ws.walOutcomes[rk] == nil {
									ws.walOutcomes[rk] = map[consumerkey.CompletedOutcome]bool{}
								}
								ws.walOutcomes[rk][rec.Outcome] = true
								ws.latestPutLSN[rk] = cm.LSN
								stk := checkcore.ShardTenant{Shard: sid, Tenant: tn}
								if cm.LSN > ws.latestPutByTenant[stk] {
									ws.latestPutByTenant[stk] = cm.LSN
								}
								recordedCount++
							}
						} else if _, _, _, _, derr := consumerkey.DecodeCompletedByTimeKey(mut.Key); derr == nil {
							ws.latestPutByTimeLSN[string(mut.Key)] = cm.LSN
						}
					case bytes.HasPrefix(mut.Key, keys.ConsumerState.Tag()):
						if cid, derr := consumerkey.DecodeConsumerShardMetaKey(mut.Key); derr == nil {
							if meta, merr := consumerkey.DecodeConsumerShardMeta(mut.Value); merr == nil {
								curDropped[cid] = meta.DroppedUnconsumedCount
							}
							continue
						}
						if objID, tn, rest, derr := consumerkey.DecodeConsumerStatePrefix(mut.Key); derr == nil && len(rest) > 0 {
							switch rest[0] {
							case consumerMarkInStreamActive, consumerMarkOutOfStreamActive:
								if len(rest) == 1+16 {
									activePuts[recordKey{objID: objID, tenant: tn, eventID: [16]byte(rest[1:])}] = true
								}
							case consumerMarkInStreamPending, consumerMarkOutOfStreamPend:
								if _, _, _, _, evID, derr := consumerkey.DecodeConsumerPendingKey(mut.Key); derr == nil {
									pendingPuts[recordKey{objID: objID, tenant: tn, eventID: evID}] = true
								}
							case consumerMarkDLQ:
								if len(rest) == 1+8+16 {
									if dlq, rerr := consumerkey.DecodeConsumerDeadLetter(mut.Value); rerr == nil {
										dlqPuts[recordKey{objID: objID, tenant: tn, eventID: [16]byte(rest[9:])}] = dlq.Reason
									}
								}
							}
						}
					}
				case logentry.TableDelete:
					switch {
					case bytes.HasPrefix(mut.Key, keys.CompletedEvent.Tag()):
						if objID, tn, evID, derr := consumerkey.DecodeCompletedRecordKey(mut.Key); derr == nil {
							dels02[recordKey{objID: objID, tenant: tn, eventID: evID}] = true
						}
					case bytes.HasPrefix(mut.Key, keys.ConsumerState.Tag()):
						if objID, tn, rest, derr := consumerkey.DecodeConsumerStatePrefix(mut.Key); derr == nil && len(rest) > 0 {
							switch rest[0] {
							case consumerMarkInStreamActive, consumerMarkOutOfStreamActive:
								if len(rest) == 1+16 {
									activeDels[recordKey{objID: objID, tenant: tn, eventID: [16]byte(rest[1:])}] = true
								}
							case consumerMarkDLQ:
								if len(rest) == 1+8+16 {
									if _, _, dlqAt, evID, derr := consumerkey.DecodeConsumerDLQKey(mut.Key); derr == nil {
										rk := recordKey{objID: objID, tenant: tn, eventID: evID}
										dlqDels[rk] = append(dlqDels[rk], dlqAt)
									}
								}
							}
						}
					case bytes.HasPrefix(mut.Key, keys.StreamEvent.Tag()):
						if streamID, tn, _, _, _, derr := streamkey.DecodeStreamByVisibleAtKey(mut.Key); derr == nil {
							k := streamTenantKey{stream: streamID, tenant: tn}
							c := streamVisDels[k]
							c.byVisible++
							streamVisDels[k] = c
						} else if streamID, tn, _, derr := streamkey.DecodeStreamBySeqKey(mut.Key); derr == nil {
							k := streamTenantKey{stream: streamID, tenant: tn}
							c := streamVisDels[k]
							c.bySeq++
							streamVisDels[k] = c
						} else if streamID, tn, _, _, derr := streamkey.DecodeStreamByEmittedAtKey(mut.Key); derr == nil {
							k := streamTenantKey{stream: streamID, tenant: tn}
							c := streamVisDels[k]
							c.byEmitted++
							streamVisDels[k] = c
						}
					}
				}
			}

			// Verify every completed_event range delete matches a DROP,
			// TRUNCATE, or PURGE cause for the exact same object and tenant.
			explicitTenants := explicitPurgeTenantsAt[checkcore.CommitRef{Shard: sid, LSN: cm.LSN}]
			for _, r := range compRanges {
				if !isJustifiedCompletedRange(r, cfgs, droppedObjs, consumerTruncates, streamTruncates, streamDropIDs, statsPurgeTenants, explicitTenants) {
					in.Findings.AddViolation("EV-12", "shard %q commit LSN %d range-deleted completed_event [%x, %x) without DROP, TRUNCATE, or PURGE cause", sid, cm.LSN, r.Lower, r.Upper)
				}
			}

			explicitActions := explicitSettlementActions(in, e, sid, cm.LSN)
			leaderMicros := e.LeaderTime.EpochMicros()
			retentionDroppedBudget := map[ids.ObjectID]uint64{}
			for _, cid := range slices.Sorted(maps.Keys(curDropped)) {
				cur := curDropped[cid]
				if prev, hadPrev := prevDropped[cid]; hadPrev {
					if cur > prev {
						retentionDroppedBudget[cid] = cur - prev
					}
				} else if cur > 0 {
					retentionDroppedBudget[cid] = cur
				}
			}
			maps.Copy(prevDropped, curDropped)
			// The index deletions of a Stream are evidence for every Consumer of
			// it, so each Consumer and tenant counts its own use of them.
			retentionUsed := map[consumerTenantKey]int{}

			inDiskFull := commitDefinitelyFull(in, sid, cm.LSN)

			// Detect terminal settlements directly from committed WAL frames so
			// crash-truncated histories and DISK_FULL settlements are checked
			// without relying on EndRequestEvent.
			for _, rk := range slices.SortedFunc(maps.Keys(activeDels), compareRecordKey) {
				if activePuts[rk] || pendingPuts[rk] {
					continue
				}
				if rangeCoversRecord(cstateRanges, rk) {
					continue
				}
				cfg, hasCfg := cfgs[rk.objID]
				var outcome consumerkey.CompletedOutcome
				if reason, isDLQ := dlqPuts[rk]; isDLQ {
					switch reason {
					case consumerkey.DeadLetterTerm:
						outcome = consumerkey.CompletedOutcomeTerm
					case consumerkey.DeadLetterMaxDeliver:
						outcome = consumerkey.CompletedOutcomeMaxDeliver
					case consumerkey.DeadLetterMaxDefer:
						outcome = consumerkey.CompletedOutcomeMaxDefer
					default:
						in.Findings.AddViolation("EV-12", "shard %q commit LSN %d moved object %d event %x to DLQ with unknown reason %d", sid, cm.LSN, rk.objID, rk.eventID, reason)
						continue
					}
				} else if rec, wrote := puts02[rk]; wrote && slices.Contains(dlqDels[rk], leaderMicros) {
					// putDeadLetter and same-commit DLQ size eviction coalesce
					// to TableDelete(0x0a) at LeaderTime, leaving no dlqPut in the entry.
					if actions, hasExplicit := explicitActions[rk.eventID]; hasExplicit {
						outcome = expectedDLQOutcomeFromActions(actions, rec.Outcome)
					} else if rec.Outcome == consumerkey.CompletedOutcomeTerm ||
						rec.Outcome == consumerkey.CompletedOutcomeMaxDeliver ||
						rec.Outcome == consumerkey.CompletedOutcomeMaxDefer {
						outcome = rec.Outcome
					} else {
						outcome = consumerkey.CompletedOutcomeAck
					}
				} else if _, wrote := puts02[rk]; wrote {
					outcome = consumerkey.CompletedOutcomeAck
				} else if consumeStreamRetentionExcuse(rk, hasCfg, cfg, streamVisDels, retentionUsed, retentionDroppedBudget, explicitActions) {
					// Stream max_age / max_size retention removes a Consumer's
					// active state while deleting all three stream indexes and
					// incrementing DroppedUnconsumedCount without calling comp.record.
					continue
				} else if !hasCfg {
					in.Findings.AddViolation("EV-12", "shard %q commit LSN %d settled object %d event %x without known object config or 0x02 completed_event record", sid, cm.LSN, rk.objID, rk.eventID)
					continue
				} else {
					outcome = consumerkey.CompletedOutcomeAck
				}
				if hasCfg && cfg.CompletedMaxAgeMicros == 0 {
					continue
				}
				expected[rk] = expectedState{outcome: outcome, lsn: cm.LSN, shard: sid}
				rec, wrote := puts02[rk]
				if !wrote {
					suffix := ""
					if inDiskFull {
						suffix = " (during DISK_FULL window)"
					}
					in.Findings.AddViolation("EV-12", "shard %q commit LSN %d settled object %d event %x (%s) without writing a 0x02 completed_event record%s", sid, cm.LSN, rk.objID, rk.eventID, outcome, suffix)
				} else {
					if inDiskFull {
						recordedDiskFullCount++
					}
					if rec.Outcome != outcome {
						in.Findings.AddViolation("EV-12", "shard %q commit LSN %d wrote completed_event outcome %s for object %d event %x, want %s", sid, cm.LSN, rec.Outcome, rk.objID, rk.eventID, outcome)
					}
				}
			}

			// Compute cumulative live bytes per object before point evictions
			// (pre-state + net byte delta of puts in this commit).
			remObjBytes := map[ids.ObjectID]uint64{}
			for _, rk := range slices.SortedFunc(maps.Keys(stateBytes), compareRecordKey) {
				remObjBytes[rk.objID] += stateBytes[rk]
			}
			for _, rk := range slices.SortedFunc(maps.Keys(putSizes02), compareRecordKey) {
				if oldSz, existed := stateBytes[rk]; existed {
					remObjBytes[rk.objID] -= oldSz
				}
				remObjBytes[rk.objID] += putSizes02[rk]
			}

			// Validate strict oldest _completed_at eviction order and
			// eviction justification (age elapsed, size exceeded, max_age=0,
			// or object dropped).
			preState := maps.Clone(state)
			evictKeys := make([]recordKey, 0, len(dels02))
			for _, rk := range slices.SortedFunc(maps.Keys(dels02), compareRecordKey) {
				if _, replaced := puts02[rk]; replaced {
					continue
				}
				if rangeCoversCompleted(compRanges, rk) {
					continue
				}
				if _, existed := preState[rk]; !existed {
					continue
				}
				evictKeys = append(evictKeys, rk)
			}
			slices.SortFunc(evictKeys, func(a, b recordKey) int {
				ta, tb := preState[a].CompletedAt, preState[b].CompletedAt
				if ta != tb {
					if ta < tb {
						return -1
					}
					return 1
				}
				return compareRecordKey(a, b)
			})
			evictedCount := map[ids.ObjectID]int{}

			for _, rk := range evictKeys {
				delRec := preState[rk]
				cfg, hasCfg := cfgs[rk.objID]
				if !hasCfg {
					in.Findings.AddViolation("EV-12", "shard %q commit LSN %d evicted object %d event %x without known object config", sid, cm.LSN, rk.objID, rk.eventID)
					remObjBytes[rk.objID] -= stateBytes[rk]
					evictedCount[rk.objID]++
					if es, ok := expected[rk]; ok && es.lsn <= cm.LSN {
						es.evicted = true
						expected[rk] = es
					}
					continue
				}
				if cfg.CompletedMaxAgeMicros == 0 || cfg.Dropped {
					evictAgeCount++
					remObjBytes[rk.objID] -= stateBytes[rk]
					evictedCount[rk.objID]++
					if es, ok := expected[rk]; ok && es.lsn <= cm.LSN {
						es.evicted = true
						expected[rk] = es
					}
					continue
				}
				for _, otherRK := range slices.SortedFunc(maps.Keys(preState), compareRecordKey) {
					otherRec := preState[otherRK]
					if otherRK.objID != rk.objID || otherRK == rk || dels02[otherRK] {
						continue
					}
					if _, replacedOther := puts02[otherRK]; replacedOther {
						continue
					}
					if otherRec.CompletedAt < delRec.CompletedAt {
						in.Findings.AddViolation("EV-12", "shard %q commit LSN %d evicted object %d event %x (completed_at %d) while older event %x (completed_at %d) survived", sid, cm.LSN, rk.objID, rk.eventID, delRec.CompletedAt, otherRK.eventID, otherRec.CompletedAt)
					}
				}
				ageExpired := leaderMicros >= ids.EpochMicros(math.MinInt64).Add(cfg.CompletedMaxAgeMicros) && delRec.CompletedAt <= leaderMicros.Sub(cfg.CompletedMaxAgeMicros)
				sizeExceeded := cfg.CompletedMaxSizeBytes > 0 && remObjBytes[rk.objID] > cfg.CompletedMaxSizeBytes
				switch {
				case ageExpired:
					evictAgeCount++
				case sizeExceeded:
					evictSizeCount++
				default:
					in.Findings.AddViolation("EV-12", "shard %q commit LSN %d evicted object %d event %x (completed_at %d, bytes %d/%d) without completed_max_age (%d) elapsed at leader_time %d or completed_max_size exceeded", sid, cm.LSN, rk.objID, rk.eventID, delRec.CompletedAt, remObjBytes[rk.objID], cfg.CompletedMaxSizeBytes, cfg.CompletedMaxAgeMicros, leaderMicros)
				}
				remObjBytes[rk.objID] -= stateBytes[rk]
				evictedCount[rk.objID]++
				if es, ok := expected[rk]; ok && es.lsn <= cm.LSN {
					es.evicted = true
					expected[rk] = es
				}
			}

			// Apply range deletes, point deletes, and point puts to state.
			for _, r := range compRanges {
				for _, rk := range slices.SortedFunc(maps.Keys(state), compareRecordKey) {
					if rangeCoversCompleted([]logentry.TableDeleteRange{r}, rk) {
						delete(state, rk)
						delete(stateBytes, rk)
					}
				}
				for _, rk := range slices.SortedFunc(maps.Keys(expected), compareRecordKey) {
					es := expected[rk]
					if es.shard == sid && es.lsn <= cm.LSN && rangeCoversCompleted([]logentry.TableDeleteRange{r}, rk) {
						es.cleared = true
						expected[rk] = es
					}
				}
			}
			for _, rk := range slices.SortedFunc(maps.Keys(dels02), compareRecordKey) {
				delete(state, rk)
				delete(stateBytes, rk)
			}
			for _, rk := range slices.SortedFunc(maps.Keys(puts02), compareRecordKey) {
				state[rk] = puts02[rk]
				stateBytes[rk] = putSizes02[rk]
				if es, ok := expected[rk]; ok && es.lsn == cm.LSN {
					es.evicted = false
					expected[rk] = es
				}
			}
			// Update per-settle cap and downward ALTER size exemption state.
			// A downward ALTER exempts only until the next settlement entry;
			// every settlement that ends above completed_max_size must evict
			// MaxCompletedEvictPerSettle records.
			finalBytes := map[ids.ObjectID]uint64{}
			for _, rk := range slices.SortedFunc(maps.Keys(stateBytes), compareRecordKey) {
				finalBytes[rk.objID] += stateBytes[rk]
			}
			for _, oid := range slices.Sorted(maps.Keys(cfgs)) {
				cfg := cfgs[oid]
				so := shardObjKey{sid: sid, objID: oid}
				if cfg.Dropped || cfg.CompletedMaxAgeMicros == 0 || cfg.CompletedMaxSizeBytes == 0 || finalBytes[oid] <= cfg.CompletedMaxSizeBytes {
					delete(ws.sizeExempt, so)
					continue
				}
				if puts02ByObj[oid] > 0 {
					if evictedCount[oid] >= maxCompletedEvictPerSettle {
						ws.sizeExempt[so] = true
					} else {
						delete(ws.sizeExempt, so)
						in.Findings.AddViolation("EV-9", "shard %q commit LSN %d object %d settled with live completed_event bytes %d exceeding completed_max_size %d after evicting only %d records (want %d)", sid, cm.LSN, oid, finalBytes[oid], cfg.CompletedMaxSizeBytes, evictedCount[oid], maxCompletedEvictPerSettle)
					}
					continue
				}
				if loweredObjs[oid] {
					ws.sizeExempt[so] = true
				}
			}

			// A REDRIVE or re-queue putting an event back into active/pending
			// means any prior settlement is superseded once re-settled.
			for _, rk := range slices.SortedFunc(maps.Keys(activePuts), compareRecordKey) {
				if es, ok := expected[rk]; ok && es.lsn < cm.LSN {
					delete(expected, rk)
				}
			}
			for _, rk := range slices.SortedFunc(maps.Keys(pendingPuts), compareRecordKey) {
				if es, ok := expected[rk]; ok && es.lsn < cm.LSN {
					delete(expected, rk)
				}
			}
		}

		for _, oid := range slices.Sorted(maps.Keys(cfgs)) {
			ws.finalCfgs[shardObjKey{sid: sid, objID: oid}] = cfgs[oid]
		}
		in.Findings.RecordScene(SceneCompletedEventRecorded, recordedCount)
		in.Findings.RecordScene(SceneCompletedEventRecordedDiskFull, recordedDiskFullCount)
		in.Findings.RecordScene(SceneCompletedEventEvictedSize, evictSizeCount)
		in.Findings.RecordScene(SceneCompletedEventEvictedAge, evictAgeCount)
	}

	// A Consumer descriptor does not carry a tenant type. Its source Stream
	// does.
	for _, so := range slices.SortedFunc(maps.Keys(ws.finalCfgs), compareShardObjKey) {
		cfg := ws.finalCfgs[so]
		if effectiveKind(cfg) == ObjectKindConsumer && cfg.TenantType == ids.NoTenantType {
			cfg.TenantType = streamTenantTypes[cfg.StreamID]
			ws.finalCfgs[so] = cfg
		}
	}

	// Enforce exact 1-record live presence for every enabled, un-evicted,
	// un-cleared expected terminal settlement when the caller supplied live
	// layers (a nil map denotes a history-only pass).
	if in.LayersByShard != nil {
		for _, rk := range slices.SortedFunc(maps.Keys(expected), compareRecordKey) {
			es := expected[rk]
			if es.evicted || es.cleared {
				continue
			}
			if cfg, ok := ws.finalCfgs[shardObjKey{sid: es.shard, objID: rk.objID}]; ok && (cfg.Dropped || cfg.CompletedMaxAgeMicros == 0) {
				continue
			}
			rec, present := checkLivePresence(es, rk, in.LayersByShard)
			if !present {
				in.Findings.AddViolation("EV-12", "object %d event %x settled (%s at LSN %d on %q) is missing from live 0x26 completed_event records", rk.objID, rk.eventID, es.outcome, es.lsn, es.shard)
				continue
			}
			if rec.Outcome != es.outcome {
				in.Findings.AddViolation("EV-12", "object %d event %x live completed_event outcome is %s, want %s", rk.objID, rk.eventID, rec.Outcome, es.outcome)
			}
		}
	}
	return ws
}

func checkLivePresence(es expectedState, rk recordKey, layers map[ids.ShardID]history.Model) (consumerkey.CompletedRecord, bool) {
	k, err := consumerkey.CompletedRecordKey(rk.objID, rk.tenant, rk.eventID)
	if err != nil {
		return consumerkey.CompletedRecord{}, false
	}
	if m, ok := layers[es.shard]; ok {
		if raw, found := m.Tables[string(k)]; found {
			rec, err := consumerkey.DecodeCompletedRecord([]byte(raw))
			return rec, err == nil
		}
	}
	for _, sid := range slices.Sorted(maps.Keys(layers)) {
		m := layers[sid]
		if raw, found := m.Tables[string(k)]; found {
			rec, err := consumerkey.DecodeCompletedRecord([]byte(raw))
			return rec, err == nil
		}
	}
	return consumerkey.CompletedRecord{}, false
}

func commitDefinitelyFull(in Input, sid ids.ShardID, lsn logentry.LSN) bool {
	if len(in.SpaceWindows) == 0 || in.CommitOps == nil {
		return false
	}
	opIdx, ok := in.CommitOps[checkcore.CommitRef{Shard: sid, LSN: lsn}]
	if !ok || opIdx < 0 || opIdx >= len(in.Ops) {
		return false
	}
	op := in.Ops[opIdx]
	if op.Request == nil {
		return false
	}
	return history.DefinitelyFull(in.SpaceWindows, op.Request.Life, op.Invoked, op.Ended)
}

func explicitSettlementActions(in Input, e logentry.Entry, sid ids.ShardID, lsn logentry.LSN) map[[16]byte]map[string]bool {
	if len(in.Ops) == 0 {
		return nil
	}
	opIdx, matched := -1, false
	if in.CommitOps != nil {
		opIdx, matched = in.CommitOps[checkcore.CommitRef{Shard: sid, LSN: lsn}]
	}
	if !matched && len(in.Markers) > 0 {
		opIdx, matched = matchCommitOp(e, in.Markers)
	}
	if !matched || opIdx < 0 || opIdx >= len(in.Ops) {
		return nil
	}
	op := in.Ops[opIdx]
	if op.Request == nil {
		return nil
	}
	settlements, _, ok := opCausalInputs(*op.Request)
	if !ok || len(settlements) == 0 {
		return nil
	}
	var out map[[16]byte]map[string]bool
	for _, s := range settlements {
		switch s.Action {
		case history.SettleAck, history.SettleTerm, history.SettleNak, history.SettleDefer:
		default:
			continue
		}
		evID, err := parseUUID16(s.EventID)
		if err != nil {
			continue
		}
		if out == nil {
			out = map[[16]byte]map[string]bool{}
		}
		if out[evID] == nil {
			out[evID] = map[string]bool{}
		}
		out[evID][s.Action] = true
	}
	return out
}

func expectedDLQOutcomeFromActions(actions map[string]bool, recorded consumerkey.CompletedOutcome) consumerkey.CompletedOutcome {
	if actions[history.SettleAck] {
		return consumerkey.CompletedOutcomeAck
	}
	var allowed []consumerkey.CompletedOutcome
	if actions[history.SettleTerm] {
		allowed = append(allowed, consumerkey.CompletedOutcomeTerm)
	}
	if actions[history.SettleNak] {
		allowed = append(allowed, consumerkey.CompletedOutcomeMaxDeliver)
	}
	if actions[history.SettleDefer] {
		allowed = append(allowed, consumerkey.CompletedOutcomeMaxDefer)
	}
	if len(allowed) == 0 {
		return consumerkey.CompletedOutcomeAck
	}
	if slices.Contains(allowed, recorded) {
		return recorded
	}
	return allowed[0]
}

func consumeStreamRetentionExcuse(
	rk recordKey,
	hasCfg bool,
	cfg ObjectConfig,
	visDels map[streamTenantKey]streamVisDelCounts,
	used map[consumerTenantKey]int,
	droppedBudget map[ids.ObjectID]uint64,
	explicitActions map[[16]byte]map[string]bool,
) bool {
	if !hasCfg || effectiveKind(cfg) != ObjectKindConsumer || cfg.StreamID == 0 {
		return false
	}
	if explicitActions[rk.eventID][history.SettleAck] {
		return false
	}
	// No StreamDelete is required: the Stream keeps the position of an event
	// that another Consumer holds, and deletes only its visibility indexes.
	ct := consumerTenantKey{objID: rk.objID, tenant: rk.tenant}
	stk := streamTenantKey{stream: cfg.StreamID, tenant: rk.tenant}
	if used[ct] >= visDels[stk].completeCount() || droppedBudget[rk.objID] == 0 {
		return false
	}
	used[ct]++
	droppedBudget[rk.objID]--
	return true
}

// recordTenantWrites records lsn for each purged tenant of shard sid that e
// writes a key or a Stream event of.
func recordTenantWrites(dst map[checkcore.ShardTenant]logentry.LSN, purged []PurgedTenantSpec, sid ids.ShardID, lsn logentry.LSN, e logentry.Entry) {
	for _, p := range purged {
		if p.ShardID != sid || !p.Tenant.HasTenant() {
			continue
		}
		part, err := checkcore.EncodedTenantKeyPart(p.Tenant)
		if err != nil || len(part) == 0 {
			continue
		}
		stk := checkcore.ShardTenant{Shard: sid, Tenant: p.Tenant}
		for _, m := range e.Mutations {
			switch mut := m.(type) {
			case logentry.TablePut:
				if bytes.Contains(mut.Key, part) {
					dst[stk] = max(dst[stk], lsn)
				}
			case logentry.StreamAppend:
				for _, raw := range mut.Events {
					ev, err := logentry.DecodeStreamEvent(raw)
					if err == nil && ev.HasTenant && keyspace.ForTenant(ev.TenantTypeID, ev.Tenant) == p.Tenant {
						dst[stk] = max(dst[stk], lsn)
					}
				}
			case logentry.TableDelete, logentry.TableDeleteRange, logentry.StreamDelete:
			}
		}
	}
}

func isJustifiedCompletedRange(
	r logentry.TableDeleteRange,
	cfgs map[ids.ObjectID]ObjectConfig,
	droppedObjs map[ids.ObjectID]bool,
	consumerTruncates map[consumerTenantKey]bool,
	streamTruncates map[streamTenantKey]bool,
	streamDropIDs map[ids.ObjectID]bool,
	statsPurgeTenants map[keyspace.Tenant]bool,
	explicitPurgeTenants map[keyspace.Tenant]bool,
) bool {
	for _, oid := range slices.Sorted(maps.Keys(droppedObjs)) {
		span := consumerkey.CompletedEventGroupSpan(oid)
		if bytes.Equal(r.Lower, span.Start) && bytes.Equal(r.Upper, span.End) {
			return true
		}
	}
	compObjID, compTenant, compRest, err := consumerkey.DecodeCompletedEventPrefix(r.Lower)
	if err != nil || len(compRest) != 0 {
		return false
	}
	want, serr := consumerkey.CompletedEventSpan(compObjID, compTenant.Scope())
	if serr != nil || !bytes.Equal(r.Lower, want.Start) || !bytes.Equal(r.Upper, want.End) {
		return false
	}
	if consumerTruncates[consumerTenantKey{objID: compObjID, tenant: compTenant}] {
		return true
	}
	if cfg, hasCfg := cfgs[compObjID]; hasCfg {
		streamID := cfg.StreamID
		if effectiveKind(cfg) != ObjectKindConsumer {
			streamID = compObjID
		}
		if streamID != 0 && (streamTruncates[streamTenantKey{stream: streamID, tenant: compTenant}] || streamDropIDs[streamID]) {
			return true
		}
	}
	if compTenant.HasTenant() && (statsPurgeTenants[compTenant] || explicitPurgeTenants[compTenant]) {
		return true
	}
	return false
}

func updateObjCfg(cfgs map[ids.ObjectID]ObjectConfig, id ids.ObjectID, d catalog.Descriptor) {
	prev := cfgs[id]
	switch def := d.(type) {
	case *catalog.Consumer:
		cfgs[id] = ObjectConfig{
			ID:                    id,
			Name:                  prev.Name,
			Kind:                  ObjectKindConsumer,
			StreamID:              ids.ObjectID(def.Stream),
			TenantType:            prev.TenantType,
			CompletedMaxAgeMicros: def.EffectiveCompletedMaxAge(),
			CompletedMaxSizeBytes: def.EffectiveCompletedMaxSize(),
		}
	case *catalog.Queue:
		cfgs[id] = ObjectConfig{
			ID:                    id,
			Name:                  prev.Name,
			Kind:                  ObjectKindQueue,
			StreamID:              id,
			TenantType:            def.Schema.TenantTypeID(),
			CompletedMaxAgeMicros: def.EffectiveCompletedMaxAge(),
			CompletedMaxSizeBytes: def.EffectiveCompletedMaxSize(),
		}
	case *catalog.Schedule:
		cfgs[id] = ObjectConfig{
			ID:                    id,
			Name:                  prev.Name,
			Kind:                  ObjectKindSchedule,
			TenantType:            ids.NoTenantType,
			CompletedMaxAgeMicros: def.EffectiveCompletedMaxAge(),
			CompletedMaxSizeBytes: def.EffectiveCompletedMaxSize(),
		}
	}
}

func rangeCoversCompleted(ranges []logentry.TableDeleteRange, rk recordKey) bool {
	if len(ranges) == 0 {
		return false
	}
	k, err := consumerkey.CompletedRecordKey(rk.objID, rk.tenant, rk.eventID)
	if err != nil {
		return false
	}
	for _, r := range ranges {
		if bytes.Compare(r.Lower, k) <= 0 && bytes.Compare(k, r.Upper) < 0 {
			return true
		}
	}
	return false
}

func rangeCoversRecord(ranges []logentry.TableDeleteRange, rk recordKey) bool {
	if len(ranges) == 0 {
		return false
	}
	prefix, err := consumerkey.ConsumerStatePrefix(rk.objID, rk.tenant)
	if err != nil {
		return false
	}
	for _, mark := range []byte{consumerMarkInStreamActive, consumerMarkOutOfStreamActive} {
		probe := append(bytes.Clone(prefix), mark)
		probe = append(probe, rk.eventID[:]...)
		for _, r := range ranges {
			if bytes.Compare(r.Lower, probe) <= 0 && bytes.Compare(probe, r.Upper) < 0 {
				return true
			}
		}
	}
	return false
}
