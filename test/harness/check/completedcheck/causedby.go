package completedcheck

import (
	"bytes"
	"encoding/hex"
	"errors"
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

type causedSource struct {
	shard    ids.ShardID
	lsn      logentry.LSN
	opID     opt.Val[int]
	isOutbox bool
	eventID  [16]byte
	causedBy [][16]byte
}

type streamEventLoc struct {
	shard    ids.ShardID
	lsn      logentry.LSN
	stream   logentry.StreamID
	causedBy [][16]byte
}

type observedEmit struct {
	kind      history.CausalEmitKind
	targetID  ids.ObjectID
	tenant    string
	hasTenant bool
	used      bool
}

type opEmitCheck struct {
	opID     int
	firstRef checkcore.CommitRef
	declared []history.CausalEmit
	observed []observedEmit
}

func opCausalInputs(req history.Request) ([]history.CausalSettlement, []history.CausalEmit, bool) {
	type res struct {
		settlements []history.CausalSettlement
		emits       []history.CausalEmit
		ok          bool
	}
	got := req.Match(history.RequestBodyCases[res]{
		ExecuteTx: func(b history.ExecuteTxRequest) res {
			return res{settlements: b.CausalSettlements, emits: b.CausalEmits, ok: true}
		},
		Transaction: func(b history.TransactionRequest) res {
			return res{settlements: b.CausalSettlements, emits: b.CausalEmits, ok: true}
		},
		Query:   func(history.QueryRequest) res { return res{} },
		Control: func(history.ControlRequest) res { return res{} },
	})
	return got.settlements, got.emits, got.ok
}

func checkCausedBy(in Input) {
	nameToObjID := map[string]ids.ObjectID{}
	for _, cfg := range in.Objects {
		if cfg.Name != "" {
			nameToObjID[cfg.Name] = cfg.ID
		}
	}

	var (
		sources             []causedSource
		allStreamEvents     = map[[16]byte][]streamEventLoc{}
		opChecks            = map[int]*opEmitCheck{}
		unmappedEmitCommits uint64
	)

	// Index StreamAppend destinations and OutboxPayload sources across every
	// shard before CommitOps matching so Outbox _caused_by loss is caught even
	// when the source commit is not mapped to an op.
	for _, sid := range slices.Sorted(maps.Keys(in.CommitsByShard)) {
		if sid == shardmap.MetaID {
			continue
		}
		for _, cm := range in.CommitsByShard[sid] {
			e, err := logentry.DecodeEntry(cm.LSN, cm.Data)
			if err != nil {
				continue
			}

			var (
				hasEmitMut bool
				outboxPuts []outboxkey.OutboxPayload
				outboxKeys []outboxkey.OutboxGroup
				dlqEmits   []observedEmit
				streamObs  []observedEmit
			)
			for _, m := range e.Mutations {
				switch mut := m.(type) {
				case logentry.StreamAppend:
					if len(mut.Events) > 0 {
						hasEmitMut = true
					}
					for _, raw := range mut.Events {
						ev, derr := logentry.DecodeStreamEvent(raw)
						if derr != nil {
							continue
						}
						allStreamEvents[ev.EventID] = append(allStreamEvents[ev.EventID], streamEventLoc{
							shard:    sid,
							lsn:      cm.LSN,
							stream:   mut.Stream,
							causedBy: ev.CausedBy,
						})
						streamObs = append(streamObs, observedEmit{
							kind:      history.CausalEmitStream,
							targetID:  ids.ObjectID(mut.Stream),
							tenant:    ev.Tenant,
							hasTenant: ev.HasTenant,
						})
					}
				case logentry.TablePut:
					switch {
					case bytes.HasPrefix(mut.Key, keys.OutboxPayload.Tag()):
						hasEmitMut = true
						p, derr := outboxkey.DecodeOutboxPayload(mut.Value)
						if derr != nil {
							in.Findings.AddViolation("EV-11", "shard %q commit LSN %d outbox payload failed to decode: %v", sid, cm.LSN, derr)
							continue
						}
						_, grp, _, kerr := outboxkey.DecodeOutboxPayloadKey(mut.Key)
						if kerr == nil {
							outboxKeys = append(outboxKeys, grp)
						} else {
							outboxKeys = append(outboxKeys, outboxkey.OutboxGroup{})
						}
						outboxPuts = append(outboxPuts, p)
						sources = append(sources, causedSource{
							shard:    sid,
							lsn:      cm.LSN,
							isOutbox: true,
							eventID:  p.EventID,
							causedBy: p.CausedBy,
						})
					case bytes.HasPrefix(mut.Key, keys.ConsumerState.Tag()):
						if objID, tn, rest, derr := consumerkey.DecodeConsumerStatePrefix(mut.Key); derr == nil && len(rest) == 1+8+16 && rest[0] == consumerMarkDLQ {
							tid, hasT := tn.ID()
							dlqEmits = append(dlqEmits, observedEmit{
								kind:      history.CausalEmitDLQ,
								targetID:  objID,
								tenant:    tid,
								hasTenant: hasT,
							})
						}
					}
				}
			}

			opIdx, matched := -1, false
			if len(in.Ops) > 0 {
				if in.CommitOps != nil {
					opIdx, matched = in.CommitOps[checkcore.CommitRef{Shard: sid, LSN: cm.LSN}]
				}
				if !matched && len(in.Markers) > 0 {
					opIdx, matched = matchCommitOp(e, in.Markers)
				}
			}
			if !matched || opIdx < 0 || opIdx >= len(in.Ops) {
				if hasEmitMut {
					unmappedEmitCommits++
				}
				continue
			}
			op := in.Ops[opIdx]
			if op.Request == nil {
				continue
			}
			settlements, emits, ok := opCausalInputs(*op.Request)
			if !ok {
				continue
			}
			oc := opChecks[opIdx]
			if oc == nil {
				oc = &opEmitCheck{
					opID:     op.ID,
					firstRef: checkcore.CommitRef{Shard: sid, LSN: cm.LSN},
					declared: emits,
				}
				opChecks[opIdx] = oc
			}
			oc.observed = append(oc.observed, streamObs...)
			for i := range outboxPuts {
				grp := outboxKeys[i]
				dstTID, hasDst := grp.Dst.ID()
				oc.observed = append(oc.observed, observedEmit{
					kind:      history.CausalEmitOutbox,
					targetID:  grp.Target,
					tenant:    dstTID,
					hasTenant: hasDst,
				})
			}
			oc.observed = append(oc.observed, dlqEmits...)

			want, werr := expectedCausedBy(settlements)
			if werr != nil {
				in.Findings.AddViolation("EV-11", "op %d has invalid pre-send causal settlement: %v", op.ID, werr)
				continue
			}
			// Zero-settlement batches are verified against empty _caused_by so
			// spurious provenance fails EV-11.
			for _, m := range e.Mutations {
				sa, ok := m.(logentry.StreamAppend)
				if !ok {
					continue
				}
				for j, raw := range sa.Events {
					ev, derr := logentry.DecodeStreamEvent(raw)
					if derr != nil {
						in.Findings.AddViolation("EV-11", "shard %q commit LSN %d op %d stream %d event %d failed to decode: %v", sid, cm.LSN, op.ID, sa.Stream, j, derr)
						continue
					}
					if !slices.Equal(ev.CausedBy, want) {
						in.Findings.AddViolation("EV-11", "shard %q commit LSN %d op %d stream %d event %d has _caused_by %x, want %x", sid, cm.LSN, op.ID, sa.Stream, j, ev.CausedBy, want)
					}
					sources = append(sources, causedSource{
						shard:    sid,
						lsn:      cm.LSN,
						opID:     opt.Some(op.ID),
						eventID:  ev.EventID,
						causedBy: ev.CausedBy,
					})
				}
			}
			for _, p := range outboxPuts {
				if !slices.Equal(p.CausedBy, want) {
					in.Findings.AddViolation("EV-11", "shard %q commit LSN %d op %d outbox event %x has _caused_by %x, want %x", sid, cm.LSN, op.ID, p.EventID, p.CausedBy, want)
				}
			}
			// Attach op ID to the OutboxPayload sources collected above.
			for i := len(sources) - 1; i >= 0; i-- {
				if !sources[i].isOutbox || sources[i].shard != sid || sources[i].lsn != cm.LSN || sources[i].opID.IsSome() {
					break
				}
				sources[i].opID = opt.Some(op.ID)
			}
		}
	}

	in.Findings.RecordScene(SceneCausedByUnmappedEmitCommit, unmappedEmitCommits)

	// Verify every declared pre-send CausalEmit actually committed for its op.
	for _, opIdx := range slices.Sorted(maps.Keys(opChecks)) {
		oc := opChecks[opIdx]
		for _, em := range oc.declared {
			if !em.Kind.Valid() {
				in.Findings.AddViolation("EV-11", "op %d has invalid pre-send causal emit kind %q", oc.opID, em.Kind)
				continue
			}
			if !consumeObservedEmit(oc.observed, em, nameToObjID) {
				in.Findings.AddViolation("EV-11", "shard %q commit LSN %d op %d declared causal emit (%s target=%q tenant=%q) missing from committed entry", oc.firstRef.Shard, oc.firstRef.LSN, oc.opID, em.Kind, em.Target, em.Tenant)
			}
		}
	}

	// Verify every destination StreamAppend matching a source event ID
	// (including Outbox delivery across shards) preserves _caused_by.
	for _, src := range sources {
		for _, dst := range allStreamEvents[src.eventID] {
			if !src.isOutbox && dst.shard == src.shard && dst.lsn == src.lsn {
				continue
			}
			if !slices.Equal(dst.causedBy, src.causedBy) {
				if opID, hasOp := src.opID.Get(); hasOp {
					in.Findings.AddViolation("EV-11", "shard %q commit LSN %d op %d destination stream %d event %x has _caused_by %x, want source %x from shard %q LSN %d", dst.shard, dst.lsn, opID, dst.stream, src.eventID, dst.causedBy, src.causedBy, src.shard, src.lsn)
				} else {
					in.Findings.AddViolation("EV-11", "shard %q commit LSN %d destination stream %d event %x has _caused_by %x, want source %x from shard %q LSN %d", dst.shard, dst.lsn, dst.stream, src.eventID, dst.causedBy, src.causedBy, src.shard, src.lsn)
				}
			}
		}
	}
}

func consumeObservedEmit(observed []observedEmit, em history.CausalEmit, nameToObjID map[string]ids.ObjectID) bool {
	wantKind := em.Kind
	if wantKind == history.CausalEmitQueue {
		wantKind = history.CausalEmitStream
	}
	wantID, checkID := nameToObjID[em.Target]
	for i := range observed {
		obs := &observed[i]
		if obs.used || obs.kind != wantKind {
			continue
		}
		if checkID && obs.targetID != wantID {
			continue
		}
		if em.Tenant != "" && (!obs.hasTenant || obs.tenant != em.Tenant) {
			continue
		}
		obs.used = true
		return true
	}
	return false
}

func matchCommitOp(e logentry.Entry, markers map[int64]int) (int, bool) {
	// Callers supply exact marker table puts by matching encoded marker IDs.
	for _, m := range e.Mutations {
		put, ok := m.(logentry.TablePut)
		if !ok || !bytes.HasPrefix(put.Key, keys.TableRow.Tag()) {
			continue
		}
		if len(put.Key) < 8 {
			continue
		}
		tail := put.Key[len(put.Key)-8:]
		// TableRow integer primary keys flip the sign bit for big-endian sort order.
		raw := uint64(tail[0])<<56 | uint64(tail[1])<<48 | uint64(tail[2])<<40 | uint64(tail[3])<<32 |
			uint64(tail[4])<<24 | uint64(tail[5])<<16 | uint64(tail[6])<<8 | uint64(tail[7])
		mk := int64(raw ^ (1 << 63))
		if opIdx, found := markers[mk]; found {
			return opIdx, true
		}
	}
	return -1, false
}

func expectedCausedBy(settlements []history.CausalSettlement) ([][16]byte, error) {
	seen := make(map[[16]byte]struct{}, len(settlements))
	var out [][16]byte
	for _, s := range settlements {
		switch s.Action {
		case history.SettleAck, history.SettleNak, history.SettleDefer, history.SettleTerm:
		case history.SettleExtend, history.SettleExtendScheduled:
			continue
		default:
			continue
		}
		id, err := parseUUID16(s.EventID)
		if err != nil {
			return nil, err
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out, nil
}

func parseUUID16(s string) ([16]byte, error) {
	compact := strings.ReplaceAll(s, "-", "")
	if len(compact) != 32 {
		return [16]byte{}, errors.New("invalid UUID length: " + s)
	}
	b, err := hex.DecodeString(compact)
	if err != nil {
		return [16]byte{}, err
	}
	return [16]byte(b), nil
}
