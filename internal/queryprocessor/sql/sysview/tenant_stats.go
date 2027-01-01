package sysview

import (
	"cmp"
	"errors"
	"fmt"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/heapx"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// TenantStatsEntry pairs one decoded tenant_stats (0x25) row key and value.
type TenantStatsEntry struct {
	Key   keyspace.TenantStatsRow
	Value keyspace.TenantStatsValue
}

// TenantStatsStream yields one shard's visible tenant_stats rows: first all
// tenantless and "other" rows in CompareTenantStatsNoTenantKeys order, then
// that shard's epoch-owned tenant rows. Close releases any underlying snapshot
// and cursor.
type TenantStatsStream interface {
	Next() (TenantStatsEntry, bool, error)
	Close() error
}

// CompareTenantStatsNoTenantKeys orders tenantless rows (is_other = false)
// before overflow "other" rows (is_other = true), and then by ascending
// period_start.
func CompareTenantStatsNoTenantKeys(a, b keyspace.TenantStatsRow) int {
	aOther, aPeriod, aOK := noTenantKeyOf(a)
	bOther, bPeriod, bOK := noTenantKeyOf(b)
	if !aOK || !bOK {
		return cmp.Compare(boolRank(aOK), boolRank(bOK))
	}
	if c := cmp.Compare(boolRank(aOther), boolRank(bOther)); c != 0 {
		return c
	}
	return cmp.Compare(aPeriod, bPeriod)
}

func boolRank(b bool) int {
	if b {
		return 1
	}
	return 0
}

func noTenantKeyOf(k keyspace.TenantStatsRow) (isOther bool, period int64, ok bool) {
	switch r := k.(type) {
	case keyspace.TenantStatsTenantlessRow:
		return false, int64(r.PeriodStart), true
	case keyspace.TenantStatsOtherRow:
		return true, int64(r.PeriodStart), true
	case keyspace.TenantStatsTenantRow:
		return false, 0, false
	default:
		return false, 0, false
	}
}

// MergeTenantStatsValue sums all ten tenant_stats counters of src into dst.
func MergeTenantStatsValue(dst, src keyspace.TenantStatsValue) keyspace.TenantStatsValue {
	dst.QueryCount += src.QueryCount
	dst.TxCommitCount += src.TxCommitCount
	dst.TxAbortCount += src.TxAbortCount
	dst.TxConflictCount += src.TxConflictCount
	dst.ExecutionTimeUs += src.ExecutionTimeUs
	dst.ScanBytes += src.ScanBytes
	dst.WriteBytes += src.WriteBytes
	dst.EmittedEventCount += src.EmittedEventCount
	dst.DeliveredEventCount += src.DeliveredEventCount
	dst.SettledEventCount += src.SettledEventCount
	return dst
}

type tenantNoTenantHeapItem struct {
	entry TenantStatsEntry
	idx   int
}

// MergeTenantStatsStreams streams Global tenantless rows, cross-shard summed
// "other" rows, and per-shard epoch-owned tenant rows in O(len(sources))
// memory, closing every source before returning.
func MergeTenantStatsStreams(sources []TenantStatsStream, yield func(TenantStatsEntry) error) (retErr error) {
	defer func() {
		for _, s := range sources {
			if s != nil {
				retErr = errors.Join(retErr, s.Close())
			}
		}
	}()
	lookahead := make([]opt.Val[TenantStatsEntry], len(sources))
	h := heapx.New(func(a, b tenantNoTenantHeapItem) bool {
		return CompareTenantStatsNoTenantKeys(a.entry.Key, b.entry.Key) < 0
	})
	pullNoTenant := func(i int) error {
		s := sources[i]
		if s == nil {
			return nil
		}
		e, ok, err := s.Next()
		if err != nil || !ok {
			return err
		}
		if _, _, isNoTenant := noTenantKeyOf(e.Key); isNoTenant {
			h.Push(tenantNoTenantHeapItem{entry: e, idx: i})
			return nil
		}
		lookahead[i] = opt.Some(e)
		return nil
	}
	for i := range sources {
		if err := pullNoTenant(i); err != nil {
			return err
		}
	}
	for h.Len() > 0 {
		cur, _ := h.Pop()
		if err := pullNoTenant(cur.idx); err != nil {
			return err
		}
		for h.Len() > 0 {
			top, ok := h.Peek()
			if !ok || CompareTenantStatsNoTenantKeys(top.entry.Key, cur.entry.Key) != 0 {
				break
			}
			dup, _ := h.Pop()
			cur.entry.Value = MergeTenantStatsValue(cur.entry.Value, dup.entry.Value)
			if err := pullNoTenant(dup.idx); err != nil {
				return err
			}
		}
		if err := yield(cur.entry); err != nil {
			return err
		}
	}
	for i, s := range sources {
		if s == nil {
			continue
		}
		if first, ok := lookahead[i].Get(); ok {
			if err := yield(first); err != nil {
				return err
			}
		}
		for {
			e, ok, err := s.Next()
			if err != nil {
				return err
			}
			if !ok {
				break
			}
			if _, _, isNoTenant := noTenantKeyOf(e.Key); isNoTenant {
				return fmt.Errorf("tenant_stats stream %d yielded a non-tenant row after tenant rows", i)
			}
			if err := yield(e); err != nil {
				return err
			}
		}
	}
	return nil
}

func readTenantStats(c *Context, yield func(row systemviews.TenantStatsRow[types.Value]) error) error {
	if c.Server.TenantStatsStreams == nil {
		return nil
	}
	sources, err := c.Server.TenantStatsStreams()
	if err != nil {
		return err
	}
	return MergeTenantStatsStreams(sources, func(e TenantStatsEntry) error {
		var (
			periodMicros int64
			typeVal      = types.Null()
			tenantVal    = types.Null()
			isOther      bool
			size         = 128
		)
		switch r := e.Key.(type) {
		case keyspace.TenantStatsTenantlessRow:
			periodMicros = int64(r.PeriodStart.EpochMicros())
		case keyspace.TenantStatsOtherRow:
			periodMicros = int64(r.PeriodStart.EpochMicros())
			isOther = true
		case keyspace.TenantStatsTenantRow:
			periodMicros = int64(r.PeriodStart.EpochMicros())
			var terr error
			typeVal, tenantVal, terr = c.outboxParty(r.Tenant)
			if terr != nil {
				return terr
			}
			if id, ok := r.Tenant.ID(); ok {
				size += len(id)
			}
		default:
			return fmt.Errorf("unexpected tenant_stats row kind %T", e.Key)
		}
		if err := c.Acct.Pass(size); err != nil {
			return err
		}
		period, ok := timeval.TimestampFromMicros(periodMicros)
		if !ok {
			return fmt.Errorf("tenant_stats period_start %d microseconds is outside TIMESTAMP range", periodMicros)
		}
		return yield(systemviews.TenantStatsRow[types.Value]{
			PeriodStart:         types.TimestampValue(period),
			TenantType:          typeVal,
			Tenant:              tenantVal,
			IsOther:             types.BoolValue(isOther),
			QueryCount:          types.Uint64Value(e.Value.QueryCount),
			TxCommitCount:       types.Uint64Value(e.Value.TxCommitCount),
			TxAbortCount:        types.Uint64Value(e.Value.TxAbortCount),
			TxConflictCount:     types.Uint64Value(e.Value.TxConflictCount),
			ExecutionTimeUs:     types.Uint64Value(e.Value.ExecutionTimeUs),
			ScanBytes:           types.Uint64Value(e.Value.ScanBytes),
			WriteBytes:          types.Uint64Value(e.Value.WriteBytes),
			EmittedEventCount:   types.Uint64Value(e.Value.EmittedEventCount),
			DeliveredEventCount: types.Uint64Value(e.Value.DeliveredEventCount),
			SettledEventCount:   types.Uint64Value(e.Value.SettledEventCount),
		})
	})
}
