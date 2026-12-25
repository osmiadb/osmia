package completedcheck

import (
	"bytes"
	"encoding/hex"
	"errors"
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

type causedSource struct {
	shard    ids.ShardID
	lsn      logentry.LSN
	opID     int
	eventID  [16]byte
	causedBy [][16]byte
}

type streamEventLoc struct {
	shard    ids.ShardID
	lsn      logentry.LSN
	stream   logentry.StreamID
	causedBy [][16]byte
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
	if len(in.Ops) == 0 || (len(in.Markers) == 0 && len(in.CommitOps) == 0) {
		return
	}

	var sources []causedSource
	allStreamEvents := map[[16]byte][]streamEventLoc{}

	// Resolve commit -> op index using shard-qualified CommitRef (and marker
	// fallback). Crash-truncated ops (Outcome == Unknown, Ended == -1) are
	// included because InvokeRequestEvent and StepEvent record causal inputs
	// before RPC dispatch.
	for _, sid := range slices.Sorted(maps.Keys(in.CommitsByShard)) {
		if sid == shardmap.MetaID {
			continue
		}
		for _, cm := range in.CommitsByShard[sid] {
			e, err := logentry.DecodeEntry(cm.LSN, cm.Data)
			if err != nil {
				continue
			}

			// Always index StreamAppend events across all shards so Outbox
			// destination events are verified even when the destination commit
			// is not mapped in CommitOps.
			for _, m := range e.Mutations {
				sa, ok := m.(logentry.StreamAppend)
				if !ok {
					continue
				}
				for _, raw := range sa.Events {
					ev, derr := logentry.DecodeStreamEvent(raw)
					if derr != nil {
						continue
					}
					allStreamEvents[ev.EventID] = append(allStreamEvents[ev.EventID], streamEventLoc{
						shard:    sid,
						lsn:      cm.LSN,
						stream:   sa.Stream,
						causedBy: ev.CausedBy,
					})
				}
			}

			opIdx, matched := -1, false
			if in.CommitOps != nil {
				opIdx, matched = in.CommitOps[checkcore.CommitRef{Shard: sid, LSN: cm.LSN}]
			}
			if !matched && len(in.Markers) > 0 {
				opIdx, matched = matchCommitOp(e, in.Markers)
			}
			if !matched || opIdx < 0 || opIdx >= len(in.Ops) {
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
			for _, em := range emits {
				if !em.Kind.Valid() {
					in.Findings.AddViolation("EV-11", "op %d has invalid pre-send causal emit kind %q", op.ID, em.Kind)
				}
			}
			want, werr := expectedCausedBy(settlements)
			if werr != nil {
				in.Findings.AddViolation("EV-11", "op %d has invalid pre-send causal settlement: %v", op.ID, werr)
				continue
			}
			// Zero-settlement batches are verified against empty _caused_by so
			// spurious provenance fails EV-11.
			for _, m := range e.Mutations {
				switch mut := m.(type) {
				case logentry.StreamAppend:
					for j, raw := range mut.Events {
						ev, derr := logentry.DecodeStreamEvent(raw)
						if derr != nil {
							in.Findings.AddViolation("EV-11", "shard %q commit LSN %d op %d stream %d event %d failed to decode: %v", sid, cm.LSN, op.ID, mut.Stream, j, derr)
							continue
						}
						if !slices.Equal(ev.CausedBy, want) {
							in.Findings.AddViolation("EV-11", "shard %q commit LSN %d op %d stream %d event %d has _caused_by %x, want %x", sid, cm.LSN, op.ID, mut.Stream, j, ev.CausedBy, want)
						}
						sources = append(sources, causedSource{
							shard:    sid,
							lsn:      cm.LSN,
							opID:     op.ID,
							eventID:  ev.EventID,
							causedBy: ev.CausedBy,
						})
					}
				case logentry.TablePut:
					if !bytes.HasPrefix(mut.Key, keys.OutboxPayload.Tag()) {
						continue
					}
					p, derr := outboxkey.DecodeOutboxPayload(mut.Value)
					if derr != nil {
						in.Findings.AddViolation("EV-11", "shard %q commit LSN %d op %d outbox payload failed to decode: %v", sid, cm.LSN, op.ID, derr)
						continue
					}
					if !slices.Equal(p.CausedBy, want) {
						in.Findings.AddViolation("EV-11", "shard %q commit LSN %d op %d outbox event %x has _caused_by %x, want %x", sid, cm.LSN, op.ID, p.EventID, p.CausedBy, want)
					}
					sources = append(sources, causedSource{
						shard:    sid,
						lsn:      cm.LSN,
						opID:     op.ID,
						eventID:  p.EventID,
						causedBy: p.CausedBy,
					})
				}
			}
		}
	}

	// Verify every destination StreamAppend matching a source event ID
	// (including Outbox delivery across shards) preserves _caused_by.
	for _, src := range sources {
		for _, dst := range allStreamEvents[src.eventID] {
			if dst.shard == src.shard && dst.lsn == src.lsn {
				continue
			}
			if !slices.Equal(dst.causedBy, src.causedBy) {
				in.Findings.AddViolation("EV-11", "shard %q commit LSN %d op %d destination stream %d event %x has _caused_by %x, want source %x from shard %q LSN %d", dst.shard, dst.lsn, src.opID, dst.stream, src.eventID, dst.causedBy, src.causedBy, src.shard, src.lsn)
			}
		}
	}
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
