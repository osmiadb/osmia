// Package eventkey builds and reads the keys and values of the append-only
// EVENT fact log on a shard (kinds event_entry 0x2e and event_meta 0x2f).
//
// The generated functions encode and decode the typed prefixes and spans from
// defs/keys.txtpb. The hand-written functions append the sub-marks and parts
// after those prefixes:
//
// Under event_entry (0x2e, eventID || tenant):
//   - 0x00: tenant stats (empty suffix -> EventTenantStats, 48 bytes).
//   - 0x01: visible events by sequence number (seq -> EventBySeqValue, 28 bytes).
//   - 0x02: visible events by emitted_at (ordered emittedAt || seq -> EventByEmittedAtValue, 12 bytes).
//
// Under event_meta (0x2f, eventID):
//   - 0x00: shard stats (empty suffix -> EventShardStats, 24 bytes).
//   - 0x01: oldest event per tenant (ordered oldestEmittedAt || oldestSeq -> tenant part).
//   - 0x02: lowest live position per tenant (minLivePos || tenant part -> empty value).
//   - 0x03: pending scattered position retirement pass (empty suffix -> EventDiffPending, 9 bytes).
//
// Invariants:
//   - Every decoder validates the key tag, sub-mark, fixed lengths, and tenant
//     encoding, and rejects trailing bytes so accepted inputs re-encode
//     canonically byte-for-byte.
//   - EventBySeq, EventByEmittedAt, EventShardAge, and EventShardMinPos preserve
//     unsigned / ordered-epoch byte monotonicity.
//   - NextEventDiffPending preserves cur.Cursor and unconditionally sets
//     NeedsPass true whenever existing is Some(cur), even when cur.Cursor == 0.
package eventkey
