package sysview

import (
	"errors"
	"runtime"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type sliceTenantStatsStream struct {
	entries []TenantStatsEntry
	idx     int
	closed  bool
}

func (s *sliceTenantStatsStream) Next() (TenantStatsEntry, bool, error) {
	if s.idx >= len(s.entries) {
		return TenantStatsEntry{}, false, nil
	}
	e := s.entries[s.idx]
	s.idx++
	return e, true, nil
}

func (s *sliceTenantStatsStream) Close() error {
	s.closed = true
	return nil
}

type generatedTenantStatsStream struct {
	period ids.StatsPeriodStart
	shard  int
	total  int
	idx    int
	closed bool
}

func (s *generatedTenantStatsStream) Next() (TenantStatsEntry, bool, error) {
	if s.idx >= s.total {
		return TenantStatsEntry{}, false, nil
	}
	i := s.idx
	s.idx++
	tn := keyspace.ForTenant(1, "t-"+string(rune('a'+(s.shard%26)))+"-"+itoa(i))
	return TenantStatsEntry{
		Key: keyspace.TenantStatsTenantRow{Tenant: tn, PeriodStart: s.period},
		Value: keyspace.TenantStatsValue{
			QueryCount:      1,
			ExecutionTimeUs: uint64(i),
			ScanBytes:       uint64(i * 10),
		},
	}, true, nil
}

func (s *generatedTenantStatsStream) Close() error {
	s.closed = true
	return nil
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}

func TestReadTenantStatsMergeAndAll14Columns(t *testing.T) {
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)))
	tnA := keyspace.ForTenant(10, "acme")
	tnDropped := keyspace.ForTenant(99, "gone")

	global := &sliceTenantStatsStream{entries: []TenantStatsEntry{
		{
			Key: keyspace.TenantStatsTenantlessRow{PeriodStart: p0},
			Value: keyspace.TenantStatsValue{
				QueryCount: 2, TxCommitCount: 3, TxAbortCount: 4, TxConflictCount: 5,
				ExecutionTimeUs: 600, ScanBytes: 700, WriteBytes: 800,
				EmittedEventCount: 9, DeliveredEventCount: 10, SettledEventCount: 11,
			},
		},
	}}
	sh1 := &sliceTenantStatsStream{entries: []TenantStatsEntry{
		{
			Key: keyspace.TenantStatsOtherRow{PeriodStart: p0},
			Value: keyspace.TenantStatsValue{
				QueryCount: 10, TxCommitCount: 20, ExecutionTimeUs: 1000,
			},
		},
		{
			Key: keyspace.TenantStatsTenantRow{Tenant: tnA, PeriodStart: p0},
			Value: keyspace.TenantStatsValue{
				QueryCount: 1, TxCommitCount: 2, TxAbortCount: 3, TxConflictCount: 4,
				ExecutionTimeUs: 50, ScanBytes: 60, WriteBytes: 70,
				EmittedEventCount: 8, DeliveredEventCount: 9, SettledEventCount: 10,
			},
		},
	}}
	sh2 := &sliceTenantStatsStream{entries: []TenantStatsEntry{
		{
			Key: keyspace.TenantStatsOtherRow{PeriodStart: p0},
			Value: keyspace.TenantStatsValue{
				QueryCount: 5, TxCommitCount: 7, ExecutionTimeUs: 250,
				DeliveredEventCount: 3, SettledEventCount: 2,
			},
		},
		{
			Key: keyspace.TenantStatsTenantRow{Tenant: tnDropped, PeriodStart: p0},
			Value: keyspace.TenantStatsValue{
				QueryCount: 4,
			},
		},
	}}

	req := account.NewRequest(t.Context(), tenant.Key{}, account.User)
	acct := req.Transaction(func() error { return nil }).Statement()
	ctx := &Context{
		Acct:        acct,
		tenantTypes: map[ids.TenantTypeID]string{10: "billing.workspace_id"},
		Server: Server{
			TenantStatsStreams: func() ([]TenantStatsStream, error) {
				return []TenantStatsStream{global, sh1, sh2}, nil
			},
		},
	}

	var rows [][]types.Value
	if err := Read(systemviews.TenantStats, ctx, func(row []types.Value) error {
		rows = append(rows, row)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for i, s := range []*sliceTenantStatsStream{global, sh1, sh2} {
		if !s.closed {
			t.Errorf("stream %d not closed", i)
		}
	}
	if len(rows) != 4 {
		t.Fatalf("got %d rows, want 4: %+v", len(rows), rows)
	}
	if len(rows[0]) != 14 {
		t.Fatalf("row has %d columns, want 14", len(rows[0]))
	}
	// Row 0: Global tenantless (NULL, NULL, false).
	r0 := rows[0]
	if !r0[1].IsNull() || !r0[2].IsNull() || r0[3].AsBool() {
		t.Errorf("global header = (%v, %v, %v), want (NULL, NULL, false)", r0[1], r0[2], r0[3])
	}
	for col, want := range map[int]uint64{4: 2, 5: 3, 6: 4, 7: 5, 8: 600, 9: 700, 10: 800, 11: 9, 12: 10, 13: 11} {
		if got := r0[col].AsUint64(); got != want {
			t.Errorf("global col %d = %d, want %d", col, got, want)
		}
	}
	// Row 1: Cross-shard summed "other" row (NULL, NULL, true).
	r1 := rows[1]
	if !r1[1].IsNull() || !r1[2].IsNull() || !r1[3].AsBool() {
		t.Errorf("other header = (%v, %v, %v), want (NULL, NULL, true)", r1[1], r1[2], r1[3])
	}
	for col, want := range map[int]uint64{4: 15, 5: 27, 8: 1250, 12: 3, 13: 2} {
		if got := r1[col].AsUint64(); got != want {
			t.Errorf("other col %d = %d, want %d", col, got, want)
		}
	}
	// Row 2: Tenant A.
	r2 := rows[2]
	if r2[1].AsString() != "billing.workspace_id" || r2[2].AsString() != "acme" || r2[3].AsBool() {
		t.Errorf("tenant A header = (%v, %v, %v), want (billing.workspace_id, acme, false)", r2[1], r2[2], r2[3])
	}
	for col, want := range map[int]uint64{4: 1, 5: 2, 6: 3, 7: 4, 8: 50, 9: 60, 10: 70, 11: 8, 12: 9, 13: 10} {
		if got := r2[col].AsUint64(); got != want {
			t.Errorf("tenant A col %d = %d, want %d", col, got, want)
		}
	}
	// Row 3: Dropped tenant type falls back to "#99".
	r3 := rows[3]
	if r3[1].AsString() != "#99" || r3[2].AsString() != "gone" || r3[3].AsBool() {
		t.Errorf("dropped tenant header = (%v, %v, %v), want (#99, gone, false)", r3[1], r3[2], r3[3])
	}
}

func TestReadTenantStatsOutOfOrderAndEarlyClose(t *testing.T) {
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)))
	tn := keyspace.ForTenant(1, "a")
	bad := &sliceTenantStatsStream{entries: []TenantStatsEntry{
		{Key: keyspace.TenantStatsTenantRow{Tenant: tn, PeriodStart: p0}},
		{Key: keyspace.TenantStatsOtherRow{PeriodStart: p0}},
	}}
	req := account.NewRequest(t.Context(), tenant.Key{}, account.User)
	acct := req.Transaction(func() error { return nil }).Statement()
	err := Read(systemviews.TenantStats, &Context{
		Acct:        acct,
		tenantTypes: map[ids.TenantTypeID]string{1: "public.tk"},
		Server: Server{
			TenantStatsStreams: func() ([]TenantStatsStream, error) {
				return []TenantStatsStream{bad}, nil
			},
		},
	}, func([]types.Value) error { return nil })
	if err == nil {
		t.Fatal("expected error for non-tenant row yielded after tenant row")
	}
	if !bad.closed {
		t.Error("bad stream was not closed on error")
	}

	stopErr := errors.New("stop mid-stream")
	s0 := &sliceTenantStatsStream{entries: []TenantStatsEntry{
		{Key: keyspace.TenantStatsTenantRow{Tenant: tn, PeriodStart: p0}},
		{Key: keyspace.TenantStatsTenantRow{Tenant: keyspace.ForTenant(1, "b"), PeriodStart: p0}},
	}}
	s1 := &sliceTenantStatsStream{entries: []TenantStatsEntry{
		{Key: keyspace.TenantStatsTenantRow{Tenant: keyspace.ForTenant(1, "c"), PeriodStart: p0}},
	}}
	seen := 0
	err = Read(systemviews.TenantStats, &Context{
		Acct:        acct,
		tenantTypes: map[ids.TenantTypeID]string{1: "public.tk"},
		Server: Server{
			TenantStatsStreams: func() ([]TenantStatsStream, error) {
				return []TenantStatsStream{s0, s1}, nil
			},
		},
	}, func([]types.Value) error {
		seen++
		if seen == 1 {
			return stopErr
		}
		return nil
	})
	if !errors.Is(err, stopErr) {
		t.Fatalf("early stop err = %v, want %v", err, stopErr)
	}
	if !s0.closed || !s1.closed {
		t.Errorf("streams closed = (%v, %v), want (true, true)", s0.closed, s1.closed)
	}
}

func TestReadTenantStatsStreams100kRowsInO1Memory(t *testing.T) {
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)))
	const shards = 8
	const perShard = 12500 // 100,000 rows total
	streams := make([]*generatedTenantStatsStream, shards)
	for i := range streams {
		streams[i] = &generatedTenantStatsStream{period: p0, shard: i + 1, total: perShard}
	}
	req := account.NewRequest(t.Context(), tenant.Key{}, account.User)
	acct := req.Transaction(func() error { return nil }).Statement()
	runtime.GC()
	var before, mid, after runtime.MemStats
	runtime.ReadMemStats(&before)
	count := 0
	if err := Read(systemviews.TenantStats, &Context{
		Acct:        acct,
		tenantTypes: map[ids.TenantTypeID]string{1: "public.tk"},
		Server: Server{
			TenantStatsStreams: func() ([]TenantStatsStream, error) {
				out := make([]TenantStatsStream, len(streams))
				for i, s := range streams {
					out[i] = s
				}
				return out, nil
			},
		},
	}, func([]types.Value) error {
		count++
		if count == 50000 {
			if acct.PeakMemory() != 0 {
				return errors.New("statement Hold memory grew mid-stream")
			}
			runtime.GC()
			runtime.ReadMemStats(&mid)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	if count != shards*perShard {
		t.Fatalf("streamed %d rows, want %d", count, shards*perShard)
	}
	if acct.PeakMemory() != 0 {
		t.Fatalf("acct.PeakMemory() = %d, want 0", acct.PeakMemory())
	}
	if mid.HeapAlloc > before.HeapAlloc && mid.HeapAlloc-before.HeapAlloc >= 1<<20 {
		t.Errorf("streaming %d rows held %d bytes on heap mid-stream, want < 1 MiB", count, mid.HeapAlloc-before.HeapAlloc)
	}
	if after.HeapAlloc > before.HeapAlloc && after.HeapAlloc-before.HeapAlloc >= 1<<20 {
		t.Errorf("streaming %d rows retained %d bytes on heap, want < 1 MiB", count, after.HeapAlloc-before.HeapAlloc)
	}
}
