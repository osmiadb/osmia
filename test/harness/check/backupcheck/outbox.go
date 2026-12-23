package backupcheck

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
)

type outboxEventID struct {
	sender  keyspace.Tenant
	eventID [16]byte
}

type outboxPayloadID struct {
	hour  outboxkey.HourBucket
	group outboxkey.OutboxGroup
	pos   outboxkey.OutboxPos
}

type causalTime struct {
	ts    backupfmt.UnixNanos
	exact bool
}

type causalLog struct {
	emits          map[outboxEventID]causalTime
	senderOf       map[[16]byte]keyspace.Tenant
	deliveries     map[[16]byte]causalTime
	acks           map[[16]byte]causalTime
	keyToEvent     map[string]outboxEventID
	payloadToEvent map[outboxPayloadID]outboxEventID
}

func newCausalLog() *causalLog {
	return &causalLog{
		emits:          map[outboxEventID]causalTime{},
		senderOf:       map[[16]byte]keyspace.Tenant{},
		deliveries:     map[[16]byte]causalTime{},
		acks:           map[[16]byte]causalTime{},
		keyToEvent:     map[string]outboxEventID{},
		payloadToEvent: map[outboxPayloadID]outboxEventID{},
	}
}

type restoredOutboxState struct {
	outbox       map[outboxEventID]outboxkey.OutboxEntry
	entryPayload map[outboxPayloadID]outboxEventID
	payloads     map[outboxPayloadID]outboxkey.OutboxPayload
	inbox        map[[16]byte]bool
	retired      map[[16]byte]bool
}

func newRestoredOutboxState() *restoredOutboxState {
	return &restoredOutboxState{
		outbox:       map[outboxEventID]outboxkey.OutboxEntry{},
		entryPayload: map[outboxPayloadID]outboxEventID{},
		payloads:     map[outboxPayloadID]outboxkey.OutboxPayload{},
		inbox:        map[[16]byte]bool{},
		retired:      map[[16]byte]bool{},
	}
}

// recordCausalTime keeps the earliest timestamp per precision class and lets
// exact nanosecond WAL timestamps override microsecond-truncated base seeds.
func recordCausalTime[K comparable](dst map[K]causalTime, key K, ts backupfmt.UnixNanos, exact bool) {
	prev, ok := dst[key]
	if !ok || (exact && !prev.exact) || (exact == prev.exact && ts < prev.ts) {
		dst[key] = causalTime{ts: ts, exact: exact}
	}
}

func decodeStoreTimeOrFallback(v []byte, fallback backupfmt.UnixNanos) backupfmt.UnixNanos {
	if len(v) == 8 {
		micros := int64(binary.BigEndian.Uint64(v))
		if micros > 0 {
			return backupfmt.UnixNanos(micros) * 1000
		}
	}
	return fallback
}

func recordCausalBase(c *causalLog, m *statemachine.Machine, baseCutTime backupfmt.UnixNanos) error {
	tables, _ := m.Layers()
	return tables.Scan(nil, nil, func(k, v []byte) error {
		switch {
		case bytes.HasPrefix(k, keys.OutboxMeta.Tag()):
			if mk, err := outboxkey.DecodeOutboxMetaKey(k); err == nil && mk.Kind == outboxkey.OutboxEntryKind {
				ent, derr := outboxkey.DecodeOutboxEntry(v)
				if derr != nil {
					return derr
				}
				id := outboxEventID{sender: mk.Group.Src, eventID: ent.EventID}
				pid := outboxPayloadID{hour: ent.EmitHour, group: mk.Group, pos: mk.Pos}
				ts := baseCutTime
				if ent.EmittedAtMicros > 0 {
					ts = backupfmt.UnixNanos(ent.EmittedAtMicros) * 1000
				}
				c.keyToEvent[string(k)] = id
				c.senderOf[ent.EventID] = mk.Group.Src
				c.payloadToEvent[pid] = id
				recordCausalTime(c.emits, id, ts, false)
			} else if mk, err := outboxkey.DecodeOutboxShardMetaKey(k); err == nil && mk.Kind == outboxkey.OutboxPendingRetire {
				if ret, derr := outboxkey.DecodeOutboxRetire(v); derr == nil {
					ackTS := baseCutTime
					if ret.AckTimeMicros > 0 {
						ackTS = backupfmt.UnixNanos(ret.AckTimeMicros) * 1000
					}
					for _, evID := range ret.EventIDs {
						recordCausalTime(c.acks, evID, ackTS, false)
					}
				}
			}
		case bytes.HasPrefix(k, keys.InboxDedup.Tag()):
			if dk, err := outboxkey.DecodeInboxDedupKey(k); err == nil && !dk.Cutoff {
				recordCausalTime(c.deliveries, dk.EventID, decodeStoreTimeOrFallback(v, baseCutTime), false)
			}
		case bytes.HasPrefix(k, keys.RetiredDedup.Tag()):
			if _, _, evID, err := outboxkey.DecodeRetiredDedupKey(k); err == nil {
				recordCausalTime(c.deliveries, evID, decodeStoreTimeOrFallback(v, baseCutTime), false)
			}
		}
		return nil
	})
}

func recordCausalEntry(c *causalLog, lsn logentry.LSN, ts backupfmt.UnixNanos, raw []byte) error {
	e, err := logentry.DecodeEntry(lsn, raw)
	if err != nil {
		return err
	}
	for _, mut := range e.Mutations {
		switch m := mut.(type) {
		case logentry.TablePut:
			switch {
			case bytes.HasPrefix(m.Key, keys.OutboxMeta.Tag()):
				if mk, err := outboxkey.DecodeOutboxMetaKey(m.Key); err == nil && mk.Kind == outboxkey.OutboxEntryKind {
					if ent, derr := outboxkey.DecodeOutboxEntry(m.Value); derr == nil {
						id := outboxEventID{sender: mk.Group.Src, eventID: ent.EventID}
						pid := outboxPayloadID{hour: ent.EmitHour, group: mk.Group, pos: mk.Pos}
						c.keyToEvent[string(m.Key)] = id
						c.senderOf[ent.EventID] = mk.Group.Src
						c.payloadToEvent[pid] = id
						recordCausalTime(c.emits, id, ts, true)
					}
				} else if mk, err := outboxkey.DecodeOutboxShardMetaKey(m.Key); err == nil && mk.Kind == outboxkey.OutboxPendingRetire {
					if ret, derr := outboxkey.DecodeOutboxRetire(m.Value); derr == nil {
						for _, evID := range ret.EventIDs {
							recordCausalTime(c.acks, evID, ts, true)
						}
					}
				}
			case bytes.HasPrefix(m.Key, keys.InboxDedup.Tag()):
				if dk, err := outboxkey.DecodeInboxDedupKey(m.Key); err == nil && !dk.Cutoff {
					recordCausalTime(c.deliveries, dk.EventID, ts, true)
				}
			}
		case logentry.TableDelete:
			if id, ok := c.keyToEvent[string(m.Key)]; ok {
				recordCausalTime(c.acks, id.eventID, ts, true)
			}
		}
	}
	return nil
}

func collectRestoredOutboxState(m *statemachine.Machine, st *restoredOutboxState) error {
	tables, _ := m.Layers()
	return tables.Scan(nil, nil, func(k, v []byte) error {
		switch {
		case bytes.HasPrefix(k, keys.OutboxMeta.Tag()):
			if mk, err := outboxkey.DecodeOutboxMetaKey(k); err == nil && mk.Kind == outboxkey.OutboxEntryKind {
				ent, derr := outboxkey.DecodeOutboxEntry(v)
				if derr != nil {
					return derr
				}
				id := outboxEventID{sender: mk.Group.Src, eventID: ent.EventID}
				pid := outboxPayloadID{hour: ent.EmitHour, group: mk.Group, pos: mk.Pos}
				st.outbox[id] = ent
				st.entryPayload[pid] = id
			}
		case bytes.HasPrefix(k, keys.OutboxPayload.Tag()):
			hour, grp, pos, err := outboxkey.DecodeOutboxPayloadKey(k)
			if err != nil {
				return fmt.Errorf("decode outbox_payload key: %w", err)
			}
			p, err := outboxkey.DecodeOutboxPayload(v)
			if err != nil {
				return fmt.Errorf("decode outbox_payload value: %w", err)
			}
			st.payloads[outboxPayloadID{hour: hour, group: grp, pos: pos}] = p
		case bytes.HasPrefix(k, keys.InboxDedup.Tag()):
			if dk, err := outboxkey.DecodeInboxDedupKey(k); err == nil && !dk.Cutoff {
				st.inbox[dk.EventID] = true
			}
		case bytes.HasPrefix(k, keys.RetiredDedup.Tag()):
			if _, _, evID, err := outboxkey.DecodeRetiredDedupKey(k); err == nil {
				st.retired[evID] = true
			}
		}
		return nil
	})
}

func compareEventIDBytes(a, b [16]byte) int {
	return bytes.Compare(a[:], b[:])
}

func compareTenant(a, b keyspace.Tenant) int {
	if c := cmp.Compare(a.TypeID(), b.TypeID()); c != 0 {
		return c
	}
	aid, _ := a.ID()
	bid, _ := b.ID()
	return cmp.Compare(aid, bid)
}

func compareOutboxEventID(a, b outboxEventID) int {
	if c := compareTenant(a.sender, b.sender); c != 0 {
		return c
	}
	return bytes.Compare(a.eventID[:], b.eventID[:])
}

func compareOutboxPayloadID(a, b outboxPayloadID) int {
	if c := cmp.Compare(a.hour, b.hour); c != 0 {
		return c
	}
	if c := compareTenant(a.group.Src, b.group.Src); c != 0 {
		return c
	}
	if c := compareTenant(a.group.Dst, b.group.Dst); c != 0 {
		return c
	}
	if c := cmp.Compare(a.group.Target, b.group.Target); c != 0 {
		return c
	}
	if c := cmp.Compare(a.pos.OriginShardMapEpoch, b.pos.OriginShardMapEpoch); c != 0 {
		return c
	}
	if c := cmp.Compare(a.pos.SourceLSN, b.pos.SourceLSN); c != 0 {
		return c
	}
	return cmp.Compare(a.pos.EmitOrdinal, b.pos.EmitOrdinal)
}

func checkOutboxCausality(f *checkcore.Findings, cutTime backupfmt.UnixNanos, causal *causalLog, st *restoredOutboxState) bool {
	saw := len(causal.emits) > 0 || len(causal.deliveries) > 0 || len(st.outbox) > 0 || len(st.payloads) > 0 || len(st.inbox) > 0 || len(st.retired) > 0
	for _, evID := range slices.SortedFunc(maps.Keys(causal.deliveries), compareEventIDBytes) {
		t3 := causal.deliveries[evID].ts
		if sender, hasSender := causal.senderOf[evID]; hasSender {
			id := outboxEventID{sender: sender, eventID: evID}
			if t1, hasEmit := causal.emits[id]; hasEmit && t1.ts >= t3 {
				f.AddViolation("EV-11", "outbox event %x violated strict HLC order T1 < T3 (%d >= %d)", evID, t1.ts, t3)
			}
		}
		if t4, hasAck := causal.acks[evID]; hasAck && t3 >= t4.ts {
			f.AddViolation("EV-11", "outbox event %x violated strict HLC order T3 < T4 (%d >= %d)", evID, t3, t4.ts)
		}
	}
	for _, pid := range slices.SortedFunc(maps.Keys(st.entryPayload), compareOutboxPayloadID) {
		id := st.entryPayload[pid]
		ent := st.outbox[id]
		p, ok := st.payloads[pid]
		if !ok {
			f.AddViolation("EV-11", "outbox entry %x is missing paired outbox_payload (hour=%d, lsn=%d, ord=%d)", id.eventID, pid.hour, pid.pos.SourceLSN, pid.pos.EmitOrdinal)
			continue
		}
		if p.EventID != ent.EventID || p.EmittedAtMicros != ent.EmittedAtMicros {
			f.AddViolation("EV-11", "outbox_payload for event %x does not match outbox_meta entry (payload_event=%x, payload_time=%d, entry_time=%d)", id.eventID, p.EventID, p.EmittedAtMicros, ent.EmittedAtMicros)
		}
	}
	for _, pid := range slices.SortedFunc(maps.Keys(st.payloads), compareOutboxPayloadID) {
		if _, live := st.entryPayload[pid]; live {
			continue
		}
		if id, known := causal.payloadToEvent[pid]; known {
			if t1, hasEmit := causal.emits[id]; hasEmit && t1.ts > cutTime {
				f.AddViolation("EV-11", "restored outbox_payload contains orphan event %x emitted after cut (%d > %d)", id.eventID, t1.ts, cutTime)
			}
		}
	}
	for _, evID := range slices.SortedFunc(maps.Keys(st.inbox), compareEventIDBytes) {
		if sender, hasSender := causal.senderOf[evID]; hasSender {
			if t1, hasEmit := causal.emits[outboxEventID{sender: sender, eventID: evID}]; hasEmit && t1.ts > cutTime {
				f.AddViolation("EV-11", "restored inbox_dedup contains orphan event %x emitted after cut (%d > %d)", evID, t1.ts, cutTime)
			}
		}
	}
	for _, evID := range slices.SortedFunc(maps.Keys(st.retired), compareEventIDBytes) {
		if sender, hasSender := causal.senderOf[evID]; hasSender {
			if t1, hasEmit := causal.emits[outboxEventID{sender: sender, eventID: evID}]; hasEmit && t1.ts > cutTime {
				f.AddViolation("EV-11", "restored retired_dedup contains orphan event %x emitted after cut (%d > %d)", evID, t1.ts, cutTime)
			}
		}
	}
	for _, id := range slices.SortedFunc(maps.Keys(causal.emits), compareOutboxEventID) {
		t1 := causal.emits[id].ts
		if t1 > cutTime {
			continue
		}
		if t4, hasAck := causal.acks[id.eventID]; hasAck && t4.ts <= cutTime {
			continue
		}
		if _, ok := st.outbox[id]; !ok && !st.inbox[id.eventID] && !st.retired[id.eventID] {
			f.AddViolation("EV-11", "outbox event %x emitted at %d <= %d missing from restored outbox, inbox_dedup, and retired_dedup", id.eventID, t1, cutTime)
		}
	}
	return saw
}
