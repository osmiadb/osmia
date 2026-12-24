package queryprocessor

import (
	"context"
	"errors"
	"time"

	"connectrpc.com/connect/v2"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/inflight"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/exec"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// StatsRecorder records one completed SQL statement execution for
// system.statement_stats on the shard where the statement executed.
// Implementations must be safe for concurrent use and must not block on I/O.
type StatsRecorder interface {
	RecordStatement(sample StatementSample)
}

// StatementSample holds the metrics of one executed SQL statement recorded for
// system.statement_stats.
type StatementSample struct {
	PeriodStart          ids.StatsPeriodStart
	Tag                  opt.Val[ids.Tag]
	Fingerprint          ids.StatementFingerprint
	Statement            string
	StatementTruncated   bool
	GRPCCode             uint32
	Reason               opt.Val[string]
	DurationUs           uint64
	TraceID              ids.TraceID
	MatchedCount         uint64
	ChangedCount         uint64
	RowErrorCount        uint64
	MaxValueBytes        uint64
	MaxMemoryBytes       uint64
	MaxScanBytes         uint64
	MaxPageOrderKeyBytes uint64
	MaxWriteBytes        uint64
	MaxReadRecordBytes   uint64
}

type stmtStats struct {
	rec  StatsRecorder
	wall clock.Clock
	now  func() time.Time
}

func stmtStatsOf(p *Processor) stmtStats {
	return stmtStats{rec: p.stats, wall: p.wall, now: p.now}
}

func (s stmtStats) startTime() time.Time {
	if s.rec == nil || s.wall == nil {
		return time.Time{}
	}
	return s.wall.Now()
}

func (s stmtStats) elapsedSince(start time.Time) time.Duration {
	if s.rec == nil || s.wall == nil || start.IsZero() {
		return 0
	}
	return max(0, s.wall.Now().Sub(start))
}

func (s stmtStats) build(req *account.Request, parsed *syntax.Parsed, err error, elapsed time.Duration, matched, changed, rowErrors uint64, st *account.Statement, paginated, readOnly bool, tx *account.Transaction) opt.Val[StatementSample] {
	if s.rec == nil || parsed == nil || parsed.Statement == nil {
		return opt.None[StatementSample]()
	}
	if err != nil && req != nil {
		if h, ok := inflight.LookupHandle(req.Context()); ok {
			err = h.MapErr(err)
		}
	}
	var ctxErr error
	if req != nil {
		ctxErr = req.Context().Err()
	}
	code, reason, skip := classifyStatementErr(err, ctxErr)
	if skip {
		return opt.None[StatementSample]()
	}
	shape := syntax.StatementShapeOf(parsed)
	var tag opt.Val[ids.Tag]
	var traceID ids.TraceID
	if req != nil {
		tag = req.Tag
		traceID = req.TraceID
	}
	var maxVal, maxMem, maxScan, maxOrderKey uint64
	if st != nil {
		maxVal = st.MaxValueBytes()
		maxMem = uint64(max(st.PeakMemory(), 0))
		if paginated {
			maxScan = st.PageScannedBytes()
			maxOrderKey = st.MaxPageOrderKeyBytes()
		}
	}
	var maxWrite, maxReadRec uint64
	if !readOnly && tx != nil {
		maxWrite = uint64(max(tx.Writes(), 0))
		maxReadRec = uint64(max(tx.ReadRecord(), 0))
	}
	now := time.Time{}
	if s.now != nil {
		now = s.now()
	} else if s.wall != nil {
		now = s.wall.Now()
	}
	return opt.Some(StatementSample{
		PeriodStart:          ids.StatsPeriodStartOf(ids.EpochMicrosOf(now)),
		Tag:                  tag,
		Fingerprint:          shape.Fingerprint,
		Statement:            shape.Statement.String(),
		StatementTruncated:   shape.Truncated,
		GRPCCode:             code,
		Reason:               reason,
		DurationUs:           uint64(max(0, elapsed.Microseconds())),
		TraceID:              traceID,
		MatchedCount:         matched,
		ChangedCount:         changed,
		RowErrorCount:        rowErrors,
		MaxValueBytes:        maxVal,
		MaxMemoryBytes:       maxMem,
		MaxScanBytes:         maxScan,
		MaxPageOrderKeyBytes: maxOrderKey,
		MaxWriteBytes:        maxWrite,
		MaxReadRecordBytes:   maxReadRec,
	})
}

func (s stmtStats) emit(sample opt.Val[StatementSample]) {
	if s.rec == nil {
		return
	}
	if v, ok := sample.Get(); ok {
		s.rec.RecordStatement(v)
	}
}

func (s stmtStats) record(req *account.Request, parsed *syntax.Parsed, err error, elapsed time.Duration, matched, changed, rowErrors uint64, st *account.Statement, paginated, readOnly bool, tx *account.Transaction) {
	s.emit(s.build(req, parsed, err, elapsed, matched, changed, rowErrors, st, paginated, readOnly, tx))
}

// classifyStatementErr maps a statement execution outcome and request context
// error to its canonical gRPC status code number and optional error reason,
// matching the RPC error mapping order (dberr -> DeadlineExceeded -> Canceled
// -> INTERNAL). OK always yields a nil reason. Conflicts (commit-time or
// counter deletion during execution) return skip=true because they are not
// attributed to one statement.
func classifyStatementErr(err, ctxErr error) (code uint32, reason opt.Val[string], skip bool) {
	if err == nil {
		return 0, opt.None[string](), false
	}
	if errors.Is(err, errConflict) {
		return 0, opt.None[string](), true
	}
	if _, ok := errors.AsType[commitrequest.CounterDeleted](err); ok {
		return 0, opt.None[string](), true
	}
	if e, ok := errors.AsType[*dberr.Error](err); ok {
		code = uint32(e.Reason().Code())
		if code != 0 {
			if r := e.Reason().Reason(); r != "" {
				reason = opt.Some(r)
			}
		}
		return code, reason, false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctxErr, context.DeadlineExceeded) {
		return uint32(connect.CodeDeadlineExceeded), opt.None[string](), false
	}
	if errors.Is(err, context.Canceled) || errors.Is(ctxErr, context.Canceled) {
		return uint32(connect.CodeCanceled), opt.None[string](), false
	}
	return uint32(connect.CodeInternal), opt.None[string](), false
}

type countingRows struct {
	out   exec.Rows
	count uint64
}

func (c *countingRows) Columns(cols []exec.Column) error {
	return c.out.Columns(cols)
}

func (c *countingRows) Row(row []types.Value) error {
	if err := c.out.Row(row); err != nil {
		return err
	}
	c.count++
	return nil
}
