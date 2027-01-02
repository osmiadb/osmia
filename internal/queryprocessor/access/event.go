package access

import (
	"bytes"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/source"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// EventLogRange selects committed EVENT records in event_entry (0x2e) by
// sequence number or emitted_at for one tenant (or NoTenant), or every tenant
// when Every is true.
type EventLogRange struct {
	Every                bool
	Tenant               keyspace.Tenant
	Index                catalog.EventIndex
	SeqLower, SeqUpper   opt.Val[ids.StreamSeq]
	TimeLower, TimeUpper opt.Val[ids.EpochMicros]
	Fenced               FencedSet
}

func (r EventLogRange) span(id ids.ObjectID) (lower, upper []byte, ok bool, err error) {
	if r.Every {
		none, err := eventkey.EventEntrySpan(id, keyspace.NoTenant().Scope())
		if err != nil {
			return nil, nil, false, err
		}
		return eventkey.EventEntryGroupSpan(id).Start, none.Start, true, nil
	}
	if r.Index == catalog.IndexEmittedAt {
		whole, err := eventkey.EventByEmittedAtSpan(id, r.Tenant)
		if err != nil {
			return nil, nil, false, nil
		}
		return boundedSpan(whole, r.TimeLower, r.TimeUpper, func(at ids.EpochMicros) ([]byte, error) {
			return eventkey.EventByEmittedAtKey(id, r.Tenant, at, 0)
		})
	}
	whole, err := eventkey.EventBySeqSpan(id, r.Tenant)
	if err != nil {
		return nil, nil, false, nil
	}
	return boundedSpan(whole, r.SeqLower, r.SeqUpper, func(seq ids.StreamSeq) ([]byte, error) {
		return eventkey.EventBySeqKey(id, r.Tenant, seq)
	})
}

// ScanEventLog reads committed EVENT records matching r from event_entry (0x2e)
// and fetches payloads via tx.StreamEventAt(logentry.StreamID(ev.ID), key, pos).
// Rows are passed to fn in catalog.EventLogSystemColumns order followed by
// ev.Def.Columns in DDL order.
func ScanEventLog(tx source.EventScanSource, src catalog.ReadSource, acct *account.Statement, ev catalog.EventRef, r EventLogRange, fn func(values []types.Value) error) error {
	id := ev.ID
	lower, upper, ok, err := r.span(id)
	if err != nil || !ok {
		return err
	}
	var tenantSpan, seqSpan keyspace.Span
	visit := func(key, value []byte) error {
		if r.Every {
			if !inSpan(key, tenantSpan) {
				_, kt, _, err := eventkey.DecodeEventEntryPrefix(key)
				if err != nil {
					return err
				}
				if tenantSpan, err = eventkey.EventEntrySpan(id, kt.Scope()); err != nil {
					return err
				}
				if seqSpan, err = eventkey.EventBySeqSpan(id, kt); err != nil {
					return err
				}
			}
			if !inSpan(key, seqSpan) {
				return acct.Pass(len(key) + len(value))
			}
		}
		var pos uint64
		var evSize uint64
		if r.Index == catalog.IndexEmittedAt {
			v, err := eventkey.DecodeEventByEmittedAtValue(value)
			if err != nil {
				return err
			}
			pos, evSize = uint64(v.Pos), uint64(v.Size)
		} else {
			v, err := eventkey.DecodeEventBySeqValue(value)
			if err != nil {
				return err
			}
			pos, evSize = uint64(v.Pos), uint64(v.Size)
		}
		data, err := tx.StreamEventAt(logentry.StreamID(id), key, pos)
		if err != nil {
			return err
		}
		if err := acct.Pass(len(key) + len(value) + len(data)); err != nil {
			return err
		}
		acct.AddScanBytes(evSize)
		e, err := logentry.DecodeStreamEvent(data)
		if err != nil {
			return err
		}
		values, err := EventLogValues(e, ev.Def.Columns)
		if err != nil {
			return err
		}
		return fn(values)
	}
	if !r.Every || r.Fenced.Len() == 0 {
		return tx.Scan(src, lower, upper, visit)
	}
	return r.Fenced.outside(lower, upper, func(kt keyspace.Tenant) (keyspace.Span, error) {
		return eventkey.EventEntrySpan(id, kt.Scope())
	}, func(lower, upper []byte) error {
		return tx.Scan(src, lower, upper, visit)
	})
}

// EventTotals summarizes retained EVENT counts and byte sizes across shards.
type EventTotals struct {
	EventCount    uint64
	SizeBytes     uint64
	MaxShardBytes uint64
}

// ReadEventTotals sums EventShardStatsKey(id) across every shard scanned by
// look in O(shards).
func ReadEventTotals(look Look, acct *account.Statement, id catalog.ObjectID) (EventTotals, error) {
	var t EventTotals
	key := eventkey.EventShardStatsKey(id)
	err := look(key, append(bytes.Clone(key), 0), func(k, v []byte) error {
		if err := pass(acct, len(k)+len(v)); err != nil {
			return err
		}
		s, err := eventkey.DecodeEventShardStats(v)
		if err != nil {
			return err
		}
		count, size := s.Events()
		t.EventCount += count
		t.SizeBytes += size
		t.MaxShardBytes = max(t.MaxShardBytes, size)
		return nil
	})
	if err != nil {
		return EventTotals{}, err
	}
	return t, nil
}

// TenantEventStats holds the retained event count and size for one tenant of
// an EVENT log.
type TenantEventStats struct {
	Tenant     opt.Val[keyspace.Tenant]
	EventCount uint64
	SizeBytes  uint64
}

// ReadTenantEventStats calls fn with stats for tn when set, or for every
// non-empty tenant enumerated through EventShardMinPosSpan(id) in O(tenants).
func ReadTenantEventStats(look Look, acct *account.Statement, id catalog.ObjectID, tn tenant.Key, fn func(TenantEventStats) error) error {
	if s, ok := tn.Get(); ok {
		return visitTenantEventStats(look, acct, id, keyspace.ForTenant(tn.TypeID(), s), fn)
	}
	owners := eventkey.EventShardMinPosSpan(id)
	return look(owners.Start, owners.End, func(k, v []byte) error {
		if err := pass(acct, len(k)+len(v)); err != nil {
			return err
		}
		_, _, kt, err := eventkey.DecodeEventShardMinPosKey(k)
		if err != nil {
			return err
		}
		return visitTenantEventStats(look, acct, id, kt, fn)
	})
}

func visitTenantEventStats(look Look, acct *account.Statement, id catalog.ObjectID, kt keyspace.Tenant, fn func(TenantEventStats) error) error {
	st, found, err := readTenantEventStats(look, acct, id, kt)
	if err != nil || !found {
		return err
	}
	return fn(st)
}

func readTenantEventStats(look Look, acct *account.Statement, id catalog.ObjectID, kt keyspace.Tenant) (TenantEventStats, bool, error) {
	key, err := eventkey.EventTenantStatsKey(id, kt)
	if err != nil {
		return TenantEventStats{}, false, nil
	}
	var stats opt.Val[eventkey.EventTenantStats]
	err = look(key, append(bytes.Clone(key), 0), func(k, v []byte) error {
		if err := pass(acct, len(k)+len(v)); err != nil {
			return err
		}
		s, err := eventkey.DecodeEventTenantStats(v)
		if err != nil {
			return err
		}
		stats = opt.Some(s)
		return nil
	})
	st, ok := stats.Get()
	if err != nil || !ok {
		return TenantEventStats{}, false, err
	}
	var ten opt.Val[keyspace.Tenant]
	if _, has := kt.ID(); has {
		ten = opt.Some(kt)
	}
	count, size := st.Events()
	return TenantEventStats{Tenant: ten, EventCount: count, SizeBytes: size}, true, nil
}
