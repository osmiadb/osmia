package backupcheck

import (
	"bytes"
	"cmp"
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

type causalLog struct {
	emits      map[outboxEventID]backupfmt.UnixNanos
	senderOf   map[[16]byte]keyspace.Tenant
	deliveries map[[16]byte]backupfmt.UnixNanos
	acks       map[[16]byte]backupfmt.UnixNanos
	keyToEvent map[string]outboxEventID
}

func newCausalLog() *causalLog {
	return &causalLog{
		emits:      map[outboxEventID]backupfmt.UnixNanos{},
		senderOf:   map[[16]byte]keyspace.Tenant{},
		deliveries: map[[16]byte]backupfmt.UnixNanos{},
		acks:       map[[16]byte]backupfmt.UnixNanos{},
		keyToEvent: map[string]outboxEventID{},
	}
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
						c.keyToEvent[string(m.Key)] = id
						c.senderOf[ent.EventID] = mk.Group.Src
						if prev, ok := c.emits[id]; !ok || ts < prev {
							c.emits[id] = ts
						}
					}
				} else if mk, err := outboxkey.DecodeOutboxShardMetaKey(m.Key); err == nil && mk.Kind == outboxkey.OutboxPendingRetire {
					if ret, derr := outboxkey.DecodeOutboxRetire(m.Value); derr == nil {
						for _, evID := range ret.EventIDs {
							if prev, ok := c.acks[evID]; !ok || ts < prev {
								c.acks[evID] = ts
							}
						}
					}
				}
			case bytes.HasPrefix(m.Key, keys.InboxDedup.Tag()):
				if dk, err := outboxkey.DecodeInboxDedupKey(m.Key); err == nil && !dk.Cutoff {
					if prev, ok := c.deliveries[dk.EventID]; !ok || ts < prev {
						c.deliveries[dk.EventID] = ts
					}
				}
			}
		case logentry.TableDelete:
			if id, ok := c.keyToEvent[string(m.Key)]; ok {
				if prev, has := c.acks[id.eventID]; !has || ts < prev {
					c.acks[id.eventID] = ts
				}
			}
		}
	}
	return nil
}

func collectRestoredOutboxState(m *statemachine.Machine, outbox map[outboxEventID]bool, inbox, retired map[[16]byte]bool) error {
	tables, _ := m.Layers()
	return tables.Scan(nil, nil, func(k, v []byte) error {
		switch {
		case bytes.HasPrefix(k, keys.OutboxMeta.Tag()):
			if mk, err := outboxkey.DecodeOutboxMetaKey(k); err == nil && mk.Kind == outboxkey.OutboxEntryKind {
				ent, derr := outboxkey.DecodeOutboxEntry(v)
				if derr != nil {
					return derr
				}
				outbox[outboxEventID{sender: mk.Group.Src, eventID: ent.EventID}] = true
			}
		case bytes.HasPrefix(k, keys.InboxDedup.Tag()):
			if dk, err := outboxkey.DecodeInboxDedupKey(k); err == nil && !dk.Cutoff {
				inbox[dk.EventID] = true
			}
		case bytes.HasPrefix(k, keys.RetiredDedup.Tag()):
			if _, _, evID, err := outboxkey.DecodeRetiredDedupKey(k); err == nil {
				retired[evID] = true
			}
		}
		return nil
	})
}

func compareEventIDBytes(a, b [16]byte) int {
	return bytes.Compare(a[:], b[:])
}

func compareOutboxEventID(a, b outboxEventID) int {
	if c := cmp.Compare(a.sender.TypeID(), b.sender.TypeID()); c != 0 {
		return c
	}
	aid, _ := a.sender.ID()
	bid, _ := b.sender.ID()
	if c := cmp.Compare(aid, bid); c != 0 {
		return c
	}
	return bytes.Compare(a.eventID[:], b.eventID[:])
}

func checkOutboxCausality(f *checkcore.Findings, cutTime backupfmt.UnixNanos, causal *causalLog, outbox map[outboxEventID]bool, inbox, retired map[[16]byte]bool) bool {
	saw := len(causal.emits) > 0 || len(causal.deliveries) > 0 || len(outbox) > 0 || len(inbox) > 0 || len(retired) > 0
	for _, evID := range slices.SortedFunc(maps.Keys(causal.deliveries), compareEventIDBytes) {
		t3 := causal.deliveries[evID]
		if sender, hasSender := causal.senderOf[evID]; hasSender {
			id := outboxEventID{sender: sender, eventID: evID}
			if t1, hasEmit := causal.emits[id]; hasEmit && t1 >= t3 {
				f.AddViolation("EV-11", "outbox event %x violated strict HLC order T1 < T3 (%d >= %d)", evID, t1, t3)
			}
		}
		if t4, hasAck := causal.acks[evID]; hasAck && t3 >= t4 {
			f.AddViolation("EV-11", "outbox event %x violated strict HLC order T3 < T4 (%d >= %d)", evID, t3, t4)
		}
	}
	for _, evID := range slices.SortedFunc(maps.Keys(inbox), compareEventIDBytes) {
		if sender, hasSender := causal.senderOf[evID]; hasSender {
			if t1, hasEmit := causal.emits[outboxEventID{sender: sender, eventID: evID}]; hasEmit && t1 > cutTime {
				f.AddViolation("EV-11", "restored inbox_dedup contains orphan event %x emitted after cut (%d > %d)", evID, t1, cutTime)
			}
		}
	}
	for _, id := range slices.SortedFunc(maps.Keys(causal.emits), compareOutboxEventID) {
		t1 := causal.emits[id]
		if t1 > cutTime {
			continue
		}
		if t4, hasAck := causal.acks[id.eventID]; hasAck && t4 <= cutTime {
			continue
		}
		if !outbox[id] && !inbox[id.eventID] && !retired[id.eventID] {
			f.AddViolation("EV-11", "outbox event %x emitted at %d <= %d missing from restored outbox, inbox_dedup, and retired_dedup", id.eventID, t1, cutTime)
		}
	}
	return saw
}
