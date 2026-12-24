package sysview

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"strings"

	"connectrpc.com/connect/v2"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/systemviews"
	"github.com/osmiadb/osmia/internal/heapx"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// StatementStatsEntry pairs one decoded statement_stats (0x07) key and value.
type StatementStatsEntry struct {
	Key   keyspace.StatementStatsKey
	Value keyspace.StatementStatsValue
}

// StatementStatsStream yields one shard's visible statement_stats rows in
// strictly ascending CompareStatementStatsKeys order. Close releases any
// underlying snapshot and cursor.
type StatementStatsStream interface {
	Next() (StatementStatsEntry, bool, error)
	Close() error
}

// GRPCCodeName formats a canonical gRPC status code number as the uppercase
// name reported by system.statement_stats and osmia_rpc_requests_total.
func GRPCCodeName(code uint32) string {
	if code == 0 {
		return "OK"
	}
	cc := connect.Code(code)
	if cc == connect.CodeCanceled {
		return "CANCELLED"
	}
	return strings.ToUpper(cc.String())
}

// CompareStatementStatsKeys compares a and b in canonical encoded
// statement_stats (0x07) key order: (period_start, tag, fingerprint,
// grpc_code, reason), with overflow ("other") rows sorting before shape rows.
func CompareStatementStatsKeys(a, b keyspace.StatementStatsKey) int {
	if c := cmp.Compare(a.PeriodStart, b.PeriodStart); c != 0 {
		return c
	}
	if c := compareStatementStatsRow(a.Row, b.Row); c != 0 {
		return c
	}
	if c := cmp.Compare(a.GRPCCode, b.GRPCCode); c != 0 {
		return c
	}
	ra, hasA := a.Reason.Get()
	rb, hasB := b.Reason.Get()
	switch {
	case !hasA && !hasB:
		return 0
	case !hasA:
		return -1
	case !hasB:
		return 1
	default:
		return cmp.Compare(ra, rb)
	}
}

func compareStatementStatsRow(a, b keyspace.StatementStatsRow) int {
	sa, aShape := a.(keyspace.StatementStatsShape)
	sb, bShape := b.(keyspace.StatementStatsShape)
	if !aShape && !bShape {
		return 0
	}
	if !aShape {
		return -1
	}
	if !bShape {
		return 1
	}
	ta, hasTA := sa.Tag.Get()
	tb, hasTB := sb.Tag.Get()
	switch {
	case !hasTA && hasTB:
		return -1
	case hasTA && !hasTB:
		return 1
	case hasTA && hasTB:
		if c := cmp.Compare(ta.String(), tb.String()); c != 0 {
			return c
		}
	}
	return bytes.Compare(sa.Fingerprint[:], sb.Fingerprint[:])
}

// MergeStatementStatsValue folds src into dst using statement_stats rollup
// semantics. MaxTimeTraceID is replaced only on the first run in a bucket or
// when src.MaxTimeUs strictly exceeds dst.MaxTimeUs.
func MergeStatementStatsValue(dst, src keyspace.StatementStatsValue) keyspace.StatementStatsValue {
	if src.ExecutionCount == 0 {
		return dst
	}
	if dst.ExecutionCount == 0 {
		return src
	}
	if !dst.Statement.IsSome() && src.Statement.IsSome() {
		dst.Statement = src.Statement
		dst.StatementTruncated = src.StatementTruncated
	}
	if src.MaxTimeUs > dst.MaxTimeUs {
		dst.MaxTimeUs = src.MaxTimeUs
		dst.MaxTimeTraceID = src.MaxTimeTraceID
	}
	dst.ExecutionCount += src.ExecutionCount
	dst.TotalTimeUs += src.TotalTimeUs
	dst.TotalMatchedCount += src.TotalMatchedCount
	dst.TotalChangedCount += src.TotalChangedCount
	dst.RowErrorCount += src.RowErrorCount
	dst.MaxValueBytes = max(dst.MaxValueBytes, src.MaxValueBytes)
	dst.MaxMemoryBytes = max(dst.MaxMemoryBytes, src.MaxMemoryBytes)
	dst.MaxScanBytes = max(dst.MaxScanBytes, src.MaxScanBytes)
	dst.MaxPageOrderKeyBytes = max(dst.MaxPageOrderKeyBytes, src.MaxPageOrderKeyBytes)
	dst.MaxWriteBytes = max(dst.MaxWriteBytes, src.MaxWriteBytes)
	dst.MaxReadRecordBytes = max(dst.MaxReadRecordBytes, src.MaxReadRecordBytes)
	return dst
}

type statsHeapItem struct {
	entry StatementStatsEntry
	idx   int
}

// MergeStatementStatsStreams performs an O(len(sources)) k-way merge across
// ordered shard streams, summing duplicate keys and closing every source
// before returning.
func MergeStatementStatsStreams(sources []StatementStatsStream, yield func(StatementStatsEntry) error) (retErr error) {
	defer func() {
		for _, s := range sources {
			if s != nil {
				retErr = errors.Join(retErr, s.Close())
			}
		}
	}()
	h := heapx.New(func(a, b statsHeapItem) bool {
		return CompareStatementStatsKeys(a.entry.Key, b.entry.Key) < 0
	})
	for i, s := range sources {
		if s == nil {
			continue
		}
		e, ok, err := s.Next()
		if err != nil {
			return err
		}
		if ok {
			h.Push(statsHeapItem{entry: e, idx: i})
		}
	}
	for h.Len() > 0 {
		cur, _ := h.Pop()
		if e, ok, err := sources[cur.idx].Next(); err != nil {
			return err
		} else if ok {
			h.Push(statsHeapItem{entry: e, idx: cur.idx})
		}
		for h.Len() > 0 {
			top, ok := h.Peek()
			if !ok || CompareStatementStatsKeys(top.entry.Key, cur.entry.Key) != 0 {
				break
			}
			dup, _ := h.Pop()
			cur.entry.Value = MergeStatementStatsValue(cur.entry.Value, dup.entry.Value)
			if e, ok, err := sources[dup.idx].Next(); err != nil {
				return err
			} else if ok {
				h.Push(statsHeapItem{entry: e, idx: dup.idx})
			}
		}
		if err := yield(cur.entry); err != nil {
			return err
		}
	}
	return nil
}

func readStatementStats(c *Context, yield func(row systemviews.StatementStatsRow[types.Value]) error) error {
	if c.Server.StatementStatsStreams == nil {
		return nil
	}
	sources, err := c.Server.StatementStatsStreams()
	if err != nil {
		return err
	}
	return MergeStatementStatsStreams(sources, func(e StatementStatsEntry) error {
		stmtText, hasStmt := e.Value.Statement.Get()
		tagVal := types.Null()
		fpVal := types.Null()
		stmtVal := types.Null()
		truncVal := false
		size := 64 + len(e.Value.MaxTimeTraceID)
		switch r := e.Key.Row.(type) {
		case keyspace.StatementStatsShape:
			if tg, ok := r.Tag.Get(); ok {
				s := tg.String()
				tagVal = types.StringValue(s)
				size += len(s)
			}
			fpVal = types.StringValue(r.Fingerprint.String())
			size += len(r.Fingerprint) * 2
			if hasStmt {
				stmtVal = types.StringValue(stmtText)
				truncVal = e.Value.StatementTruncated
				size += len(stmtText)
			}
		case keyspace.StatementStatsOther:
			truncVal = false
		default:
			return fmt.Errorf("unexpected statement_stats row kind %T", e.Key.Row)
		}
		if rs, ok := e.Key.Reason.Get(); ok {
			size += len(rs)
		}
		if err := c.Acct.Pass(size); err != nil {
			return err
		}
		period, ok := timeval.TimestampFromMicros(int64(e.Key.PeriodStart.EpochMicros()))
		if !ok {
			return fmt.Errorf("statement_stats period_start %d microseconds is outside TIMESTAMP range", e.Key.PeriodStart)
		}
		reasonVal := types.Null()
		if e.Key.GRPCCode != 0 {
			reasonVal = nullableString(e.Key.Reason)
		}
		return yield(systemviews.StatementStatsRow[types.Value]{
			PeriodStart:          types.TimestampValue(period),
			Tag:                  tagVal,
			Fingerprint:          fpVal,
			Statement:            stmtVal,
			StatementTruncated:   types.BoolValue(truncVal),
			GrpcCode:             types.StringValue(GRPCCodeName(e.Key.GRPCCode)),
			Reason:               reasonVal,
			ExecutionCount:       types.Uint64Value(e.Value.ExecutionCount),
			TotalTimeUs:          types.Uint64Value(e.Value.TotalTimeUs),
			MaxTimeUs:            types.Uint64Value(e.Value.MaxTimeUs),
			MaxTimeTraceId:       types.StringValue(string(e.Value.MaxTimeTraceID)),
			TotalMatchedCount:    types.Uint64Value(e.Value.TotalMatchedCount),
			TotalChangedCount:    types.Uint64Value(e.Value.TotalChangedCount),
			MaxValueBytes:        types.Uint64Value(e.Value.MaxValueBytes),
			MaxMemoryBytes:       types.Uint64Value(e.Value.MaxMemoryBytes),
			RowErrorCount:        types.Uint64Value(e.Value.RowErrorCount),
			MaxScanBytes:         types.Uint64Value(e.Value.MaxScanBytes),
			MaxPageOrderKeyBytes: types.Uint64Value(e.Value.MaxPageOrderKeyBytes),
			MaxWriteBytes:        types.Uint64Value(e.Value.MaxWriteBytes),
			MaxReadRecordBytes:   types.Uint64Value(e.Value.MaxReadRecordBytes),
		})
	})
}
