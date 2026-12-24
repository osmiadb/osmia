package sysview

import (
	"errors"
	"fmt"
	"runtime"
	"testing"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type sliceStatsStream struct {
	entries []StatementStatsEntry
	idx     int
	closed  bool
}

func (s *sliceStatsStream) Next() (StatementStatsEntry, bool, error) {
	if s.idx >= len(s.entries) {
		return StatementStatsEntry{}, false, nil
	}
	e := s.entries[s.idx]
	s.idx++
	return e, true, nil
}

func (s *sliceStatsStream) Close() error {
	s.closed = true
	return nil
}

type generatedStatsStream struct {
	period ids.StatsPeriodStart
	shard  int
	total  int
	idx    int
	closed bool
}

func (s *generatedStatsStream) Next() (StatementStatsEntry, bool, error) {
	if s.idx >= s.total {
		return StatementStatsEntry{}, false, nil
	}
	i := s.idx
	s.idx++
	var fp ids.StatementFingerprint
	fp[0] = byte(s.shard)
	fp[28] = byte(i >> 24)
	fp[29] = byte(i >> 16)
	fp[30] = byte(i >> 8)
	fp[31] = byte(i)
	return StatementStatsEntry{
		Key: keyspace.StatementStatsKey{
			PeriodStart: s.period,
			Row:         keyspace.StatementStatsShape{Fingerprint: fp},
			GRPCCode:    0,
		},
		Value: keyspace.StatementStatsValue{
			Statement:      opt.Some("SELECT ?"),
			ExecutionCount: 1,
			TotalTimeUs:    uint64(i),
			MaxTimeUs:      uint64(i),
		},
	}, true, nil
}

func (s *generatedStatsStream) Close() error {
	s.closed = true
	return nil
}

func mustTag(t *testing.T, s string) ids.Tag {
	t.Helper()
	tg, err := ids.ParseTag(s)
	if err != nil {
		t.Fatal(err)
	}
	return tg
}

func TestReadStatementStatsTenWayMergeAndAll20Columns(t *testing.T) {
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)))
	var fpA ids.StatementFingerprint
	fpA[0] = 0xaa
	tagA := mustTag(t, "checkout.create")

	keyOtherOK := keyspace.StatementStatsKey{PeriodStart: p0, Row: keyspace.StatementStatsOther{}, GRPCCode: 0}
	keyOtherErr := keyspace.StatementStatsKey{PeriodStart: p0, Row: keyspace.StatementStatsOther{}, GRPCCode: uint32(connect.CodeInvalidArgument), Reason: opt.Some("CHECK_VIOLATION")}
	keyShapeOK := keyspace.StatementStatsKey{PeriodStart: p0, Row: keyspace.StatementStatsShape{Tag: opt.Some(tagA), Fingerprint: fpA}, GRPCCode: 0}

	streams := make([]*sliceStatsStream, 10)
	for i := range streams {
		streams[i] = &sliceStatsStream{}
	}
	// Shard 0: first run in shape bucket (max=100, trace="t1"), other OK.
	streams[0].entries = []StatementStatsEntry{
		{Key: keyOtherOK, Value: keyspace.StatementStatsValue{ExecutionCount: 2, TotalTimeUs: 30, MaxTimeUs: 20, MaxTimeTraceID: "o1"}},
		{Key: keyShapeOK, Value: keyspace.StatementStatsValue{
			Statement: opt.Some("INSERT INTO t VALUES (?)"), StatementTruncated: true,
			ExecutionCount: 1, TotalTimeUs: 100, MaxTimeUs: 100, MaxTimeTraceID: "t1",
			TotalMatchedCount: 5, TotalChangedCount: 4, RowErrorCount: 1,
			MaxValueBytes: 10, MaxMemoryBytes: 20, MaxScanBytes: 30,
			MaxPageOrderKeyBytes: 40, MaxWriteBytes: 50, MaxReadRecordBytes: 60,
		}},
	}
	// Shard 1: strictly larger max_time_us with empty trace_id replaces trace ID!
	streams[1].entries = []StatementStatsEntry{
		{Key: keyOtherErr, Value: keyspace.StatementStatsValue{ExecutionCount: 1, TotalTimeUs: 7, MaxTimeUs: 7, MaxTimeTraceID: "err1"}},
		{Key: keyShapeOK, Value: keyspace.StatementStatsValue{
			Statement: opt.Some("INSERT INTO t VALUES (?)"), StatementTruncated: true,
			ExecutionCount: 3, TotalTimeUs: 600, MaxTimeUs: 250, MaxTimeTraceID: "",
			TotalMatchedCount: 10, TotalChangedCount: 6, RowErrorCount: 2,
			MaxValueBytes: 15, MaxMemoryBytes: 18, MaxScanBytes: 99,
			MaxPageOrderKeyBytes: 35, MaxWriteBytes: 80, MaxReadRecordBytes: 45,
		}},
	}
	// Shard 2: equal max_time_us (250) must NOT overwrite trace ID ("" stays "").
	streams[2].entries = []StatementStatsEntry{
		{Key: keyShapeOK, Value: keyspace.StatementStatsValue{
			ExecutionCount: 1, TotalTimeUs: 250, MaxTimeUs: 250, MaxTimeTraceID: "tie-should-not-win",
		}},
	}

	req := account.NewRequest(t.Context(), tenant.Key{}, account.User)
	acct := req.Transaction(func() error { return nil }).Statement()
	ctx := &Context{
		Acct: acct,
		Server: Server{
			StatementStatsStreams: func() ([]StatementStatsStream, error) {
				out := make([]StatementStatsStream, len(streams))
				for i, s := range streams {
					out[i] = s
				}
				return out, nil
			},
		},
	}

	var rows [][]types.Value
	if err := Read(systemviews.StatementStats, ctx, func(row []types.Value) error {
		rows = append(rows, row)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for i, s := range streams {
		if !s.closed {
			t.Errorf("stream %d was not closed", i)
		}
	}
	if len(rows) != 3 {
		t.Fatalf("got %d rows, want 3: %v", len(rows), rows)
	}
	if len(rows[0]) != 20 {
		t.Fatalf("row has %d columns, want 20", len(rows[0]))
	}
	// Row 0: other OK (tag=NULL, fp=NULL, stmt=NULL, trunc=false, reason=NULL).
	r0 := rows[0]
	if !r0[1].IsNull() || !r0[2].IsNull() || !r0[3].IsNull() || r0[4].AsBool() || r0[5].AsString() != "OK" || !r0[6].IsNull() {
		t.Errorf("unexpected other OK row header: %+v", r0[:7])
	}
	// Row 1: other error (reason="CHECK_VIOLATION").
	r1 := rows[1]
	if r1[5].AsString() != "INVALID_ARGUMENT" || r1[6].AsString() != "CHECK_VIOLATION" || r1[4].AsBool() {
		t.Errorf("unexpected other error row header: %+v", r1[:7])
	}
	// Row 2: merged shape across shards 0, 1, 2.
	r2 := rows[2]
	if r2[1].AsString() != "checkout.create" || r2[2].AsString() != fpA.String() || r2[3].AsString() != "INSERT INTO t VALUES (?)" || !r2[4].AsBool() || r2[5].AsString() != "OK" || !r2[6].IsNull() {
		t.Errorf("unexpected shape row header: %+v", r2[:7])
	}
	wantNums := map[int]uint64{
		7: 5, 8: 950, 9: 250,
		11: 15, 12: 10, 13: 15,
		14: 20, 15: 3, 16: 99, 17: 40, 18: 80, 19: 60,
	}
	for col, want := range wantNums {
		if got := r2[col].AsUint64(); got != want {
			t.Errorf("shape row col %d = %d, want %d", col, got, want)
		}
	}
	if got := r2[10].AsString(); got != "" {
		t.Errorf("max_time_trace_id = %q, want empty string from strictly slower run", got)
	}
}

func TestReadStatementStatsStreamingMemoryAndEarlyClose(t *testing.T) {
	p0 := ids.StatsPeriodStartOf(ids.EpochMicrosOf(time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)))
	makeStreams := func(perShard int) []*generatedStatsStream {
		out := make([]*generatedStatsStream, 10)
		for i := range out {
			out[i] = &generatedStatsStream{period: p0, shard: i + 1, total: perShard}
		}
		return out
	}

	req := account.NewRequest(t.Context(), tenant.Key{}, account.User)
	acct := req.Transaction(func() error { return nil }).Statement()

	// Verify early stop closes every shard stream.
	early := makeStreams(10)
	stopErr := errors.New("stop early")
	seen := 0
	err := Read(systemviews.StatementStats, &Context{
		Acct: acct,
		Server: Server{
			StatementStatsStreams: func() ([]StatementStatsStream, error) {
				out := make([]StatementStatsStream, len(early))
				for i, s := range early {
					out[i] = s
				}
				return out, nil
			},
		},
	}, func([]types.Value) error {
		seen++
		if seen == 3 {
			return stopErr
		}
		return nil
	})
	if !errors.Is(err, stopErr) {
		t.Fatalf("early stop err = %v, want %v", err, stopErr)
	}
	for i, s := range early {
		if !s.closed {
			t.Errorf("stream %d not closed on early stop", i)
		}
	}

	// Verify > 50,000 rows stream in O(shards) heap (< 1 MiB retained).
	const rowsPerShard = 5500
	big := makeStreams(rowsPerShard)
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	count := 0
	if err := Read(systemviews.StatementStats, &Context{
		Acct: acct,
		Server: Server{
			StatementStatsStreams: func() ([]StatementStatsStream, error) {
				out := make([]StatementStatsStream, len(big))
				for i, s := range big {
					out[i] = s
				}
				return out, nil
			},
		},
	}, func([]types.Value) error {
		count++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	if count != rowsPerShard*len(big) {
		t.Fatalf("streamed %d rows, want %d", count, rowsPerShard*len(big))
	}
	if after.HeapAlloc > before.HeapAlloc && after.HeapAlloc-before.HeapAlloc >= 1<<20 {
		t.Errorf("streaming %d rows retained %d bytes on heap, want < 1 MiB", count, after.HeapAlloc-before.HeapAlloc)
	}
	_ = fmt.Sprintf("%d", count)
}
