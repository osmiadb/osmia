package queryprocessor

import (
	"bytes"
	"context"
	"errors"
	"slices"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/rowvalue"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/diskfull"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/sharedrefs"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

const (
	// BackfillMaxRows is the default upper bound on rows processed in one chunk.
	BackfillMaxRows = 1024
	// BackfillTargetReadBytes bounds row bytes read per chunk once >= 1 row is
	// included.
	BackfillTargetReadBytes = 2 << 20
	// BackfillTargetWriteBytes bounds key/value bytes written per chunk once >= 1
	// row is included.
	BackfillTargetWriteBytes = 4 << 20
)

var errBackfillChunkDone = errors.New("backfill chunk limit reached")

// ChunkOutcome is the sealed outcome of executing one online DDL backfill chunk.
type ChunkOutcome interface {
	chunkOutcome()
}

// ChunkAdvanced reports that a chunk committed (or confirmed shard completion).
type ChunkAdvanced struct {
	ProcessedRows uint64
	Done          bool
}

// ChunkConflict reports a retryable OCC conflict during chunk commit.
type ChunkConflict struct {
	LastLSN logentry.LSN
}

// ChunkFenceChanged reports that the table was dropped, paused, or its PendingDDL
// header changed before the chunk committed.
type ChunkFenceChanged struct{}

// ChunkFailed reports a terminal error that should abort the DDL job.
type ChunkFailed struct {
	Reason  reasons.Error
	Message string
}

// ChunkDiskFull reports that free disk space is below the write-stop threshold.
type ChunkDiskFull struct{}

// ChunkBackgroundPaused reports that BackgroundPaused is enabled.
type ChunkBackgroundPaused struct{}

// ChunkNotLeader reports that the shard is not currently leading.
type ChunkNotLeader struct{}

func (ChunkAdvanced) chunkOutcome()         {}
func (ChunkConflict) chunkOutcome()         {}
func (ChunkFenceChanged) chunkOutcome()     {}
func (ChunkFailed) chunkOutcome()           {}
func (ChunkDiskFull) chunkOutcome()         {}
func (ChunkBackgroundPaused) chunkOutcome() {}
func (ChunkNotLeader) chunkOutcome()        {}

// ExecuteDDLChunk executes at most one backfill chunk of task on shardID.
func (c *JobCoordinator) ExecuteDDLChunk(ctx context.Context, shardID ids.ShardID, task PendingDDLTask, owner jobfmt.JobOwner, maxRows int, useAlone bool) (out ChunkOutcome, retErr error) {
	if maxRows <= 0 {
		maxRows = BackfillMaxRows
	}
	if maxRows > BackfillMaxRows {
		maxRows = BackfillMaxRows
	}
	p, ok := c.processorFor(shardID)
	if !ok {
		return ChunkNotLeader{}, nil
	}
	paused, err := c.IsBackgroundPaused(ctx)
	if err != nil {
		return classifyChunkError(err, maxRows)
	}
	if paused && (!testport.Enabled || !testport.Defect(testport.DefectJobRunsWhileBackgroundPaused)) {
		return ChunkBackgroundPaused{}, nil
	}
	if diskfull.IsFull(p.diskFull) {
		return ChunkDiskFull{}, nil
	}
	specOpt, err := c.activeDDLJobSpec(task.JobID)
	if err != nil {
		return classifyChunkError(err, maxRows)
	}
	spec, active := specOpt.Get()
	if !active {
		return ChunkFenceChanged{}, nil
	}
	allowed, err := c.CheckDDLJobPrivilege(ctx, task.JobID, spec, owner)
	if err != nil {
		return classifyChunkError(err, maxRows)
	}
	if !allowed {
		return ChunkFailed{
			Reason:  reasons.PermissionDenied,
			Message: "job owner no longer holds ALTER privilege on schema",
		}, nil
	}

	var alone Alone
	var minLSN logentry.LSN
	if useAlone {
		confirmed, err := p.readLSN(ctx)
		if err != nil {
			return classifyChunkError(err, maxRows)
		}
		alone, err = p.adj.Alone(ctx)
		if err != nil {
			return classifyChunkError(err, maxRows)
		}
		defer alone.End()
		minLSN = max(confirmed, alone.LSN())
	}
	var s *snapshots.Handle
	if useAlone {
		s, err = p.snapshot(ctx, minLSN, true)
	} else {
		s, err = p.sharedRefs.TenantSnapshot(ctx, tenant.Key{}, 0)
	}
	if err != nil {
		return classifyChunkError(err, maxRows)
	}

	catReader := s.Catalog().Reader(s.Get)
	desc, found, err := catReader.Descriptor(task.TableID)
	if err != nil {
		return nil, errors.Join(err, s.Close())
	}
	tbl, isTable := desc.(*catalog.Table)
	if !found || !isTable {
		return ChunkFenceChanged{}, s.Close()
	}
	ignoreStopFence := testport.Enabled && testport.Defect(testport.DefectJobChunkIgnoresStopFence)
	if !ignoreStopFence {
		if err := rowwrite.CheckChunkFence(tbl, task.Expected); err != nil {
			return ChunkFenceChanged{}, s.Close()
		}
	}
	tableName, hasName := resolveTableIdent(s.Scan, spec.NamespaceID, tbl.ID)
	tableNameStr := tableName.String()
	if !hasName {
		tableNameStr = "table"
	}
	backfill, err := prepareBackfillTarget(catReader, tbl, tableNameStr, task.Target)
	if err != nil {
		return nil, errors.Join(err, s.Close())
	}
	progKey := keyspace.JobProgressKey(task.TenantTypeID, 0, task.JobID)
	var processedRows uint64
	var startKey []byte
	rowSpan := catalog.RowSpan(task.TableID)
	startKey = rowSpan.Start

	tx := txn.New(s, p.txLeader(alone), newRequest(ctx, tenant.Key{}))
	txOpen := true
	closeTx := func() error {
		if !txOpen {
			return nil
		}
		txOpen = false
		return tx.Close()
	}
	defer func() {
		if cerr := closeTx(); cerr != nil {
			retErr = errors.Join(retErr, cerr)
		}
	}()

	progRaw, hasProg, err := tx.Get(nil, progKey)
	if err != nil {
		return classifyChunkError(err, maxRows)
	}
	if hasProg {
		prog, derr := jobfmt.DecodeJobProgress(progRaw)
		if derr != nil {
			return nil, derr
		}
		processedRows = prog.ProcessedRows
		switch cur := prog.Cursor.(type) {
		case jobfmt.CursorBucketDone:
			if cur.ThroughBucket >= keyspace.BucketCount-1 {
				return ChunkAdvanced{ProcessedRows: processedRows, Done: true}, nil
			}
		case jobfmt.CursorAfterRow:
			kt := keyspace.NoTenant()
			if tid, hasTID := cur.TenantID.Get(); hasTID {
				kt = keyspace.ForTenant(task.TenantTypeID, tid)
			}
			lastKey, kerr := codec.TableRowKeyFromPK(task.TableID, kt, cur.PrimaryKey)
			if kerr != nil {
				return nil, kerr
			}
			startKey = append(lastKey, 0x00)
		case jobfmt.CursorAfterTenant, jobfmt.CursorNotStarted:
		}
	}

	ct := codec.Prepare(catalog.TableRef{Def: tbl, Name: tableNameStr, NameIdent: tableName})
	env := &bind.Env{Now: tx.Time(), IDs: p.lead}
	var (
		chunkRows      int
		readBytes      int
		writeBytes     int
		reachedEnd     = true
		lastTenantID   opt.Val[string]
		lastPKBytes    []byte
		backfillWrites []commitrequest.Range
	)
	if bytes.Compare(startKey, rowSpan.End) < 0 {
		scanErr := s.Scan(startKey, rowSpan.End, func(key, value []byte) error {
			rowSize := int(rowvalue.CountedSize(key, value))
			if chunkRows >= maxRows || (chunkRows > 0 && (readBytes+rowSize > BackfillTargetReadBytes || writeBytes >= BackfillTargetWriteBytes)) {
				reachedEnd = false
				return errBackfillChunkDone
			}
			// Record point read on the processed row key so concurrent updates
			// or deletes abort this chunk cleanly for retry.
			curVal, exists, gerr := tx.Get(nil, key)
			if gerr != nil {
				return gerr
			}
			if !exists {
				return nil
			}
			st, derr := ct.DecodeStored(key, curVal)
			if derr != nil {
				return derr
			}
			row, derr := st.Row(txCellLookup{tx: tx}, backfill.need())
			if derr != nil {
				return derr
			}
			oldRow := row.Row()
			kt, pkBytes, kerr := codec.RowKeyTenantAndPK(tbl, &oldRow)
			if kerr != nil {
				return kerr
			}
			rewroteRow, wb, werr := backfill.applyRow(tx, &ct, key, curVal, row, kt, pkBytes, dberr.Sprintf("row of table %d", tbl.ID), env)
			if werr != nil {
				return werr
			}
			if rewroteRow {
				backfillWrites = append(backfillWrites, commitrequest.Point(bytes.Clone(key)))
			}
			chunkRows++
			readBytes += rowSize
			writeBytes += wb
			lastPKBytes = bytes.Clone(pkBytes)
			if tid, hasTID := kt.ID(); hasTID {
				lastTenantID = opt.Some(tid)
			} else {
				lastTenantID = opt.None[string]()
			}
			return nil
		})
		if scanErr != nil && !errors.Is(scanErr, errBackfillChunkDone) {
			return classifyChunkError(scanErr, maxRows)
		}
	}

	nextProcessed := processedRows + uint64(chunkRows)
	var nextCursor jobfmt.ProgressCursor
	if reachedEnd {
		nextCursor = jobfmt.CursorBucketDone{ThroughBucket: keyspace.BucketCount - 1}
	} else {
		nextCursor = jobfmt.CursorAfterRow{TenantID: lastTenantID, PrimaryKey: lastPKBytes}
	}
	encodedProg, err := jobfmt.EncodeJobProgress(jobfmt.JobProgress{
		JobID:         task.JobID,
		StopSeq:       task.Expected.StopSeq,
		ProcessedRows: nextProcessed,
		Cursor:        nextCursor,
	})
	if err != nil {
		return nil, err
	}
	if err := tx.Put(progKey, encodedProg); err != nil {
		return classifyChunkError(err, maxRows)
	}

	req, failure, err := tx.Request()
	if err != nil {
		return classifyChunkError(err, maxRows)
	}
	if failure != nil {
		return classifyChunkError(failure, maxRows)
	}
	req.Tenant = sharedrefs.RefTenant(tenant.Key{})
	req.DiskFullPolicy = commitrequest.DiskFullRejectClient
	if !testport.Enabled || !testport.Defect(testport.DefectJobBackfillConflictsWithReads) {
		req.Writes = stripBackfillWrites(req.Writes, backfillWrites)
		req.BackfillWrites = backfillWrites
	} else {
		req.BackfillWrites = nil
	}
	req.RowOriginWrites = nil
	if p.holdsShared() {
		if err := ComputeSharedDataDelta(&req, tx.PostStepSnapshot().Get, tx.SnapshotCatalog()); err != nil {
			return classifyChunkError(err, maxRows)
		}
	}
	if err := closeTx(); err != nil {
		return nil, err
	}

	var ans commitrequest.Answer
	if useAlone {
		ans, err = alone.Commit(ctx, req)
	} else {
		if testport.Enabled {
			testport.Stall(testport.Disk, testport.JobChunkCommitHold)
		}
		ans, err = p.adj.Commit(ctx, req)
	}
	if err != nil {
		return classifyChunkError(err, maxRows)
	}
	switch ans.Kind {
	case commitrequest.Aborted:
		return ChunkConflict{LastLSN: ans.LSN}, nil
	case commitrequest.BuildAgain:
		if testport.Enabled {
			testport.Scene(testport.JobChunkBuiltAgain)
		}
		if ignoreStopFence {
			return ChunkConflict{LastLSN: ans.Catalog}, nil
		}
		target, ferr := checkChunkFenceAt(ctx, p, task, ans.Catalog)
		if errors.Is(ferr, rowwrite.ErrChunkFenceChanged) {
			return ChunkFenceChanged{}, nil
		}
		if ferr != nil {
			return classifyChunkError(ferr, maxRows)
		}
		return ChunkConflict{LastLSN: target}, nil
	case commitrequest.Unknown:
		return ChunkConflict{LastLSN: ans.LSN}, nil
	case commitrequest.Committed:
		p.snapshots.Expire()
		if err := p.applied(ctx, ans.Ticket); err != nil {
			return classifyChunkError(err, maxRows)
		}
		if !reachedEnd {
			if testport.Enabled {
				testport.Stall(testport.Disk, testport.BackfillChunkHold)
			}
		}
		return ChunkAdvanced{ProcessedRows: nextProcessed, Done: reachedEnd}, nil
	default:
		return ChunkConflict{LastLSN: ans.LSN}, nil
	}
}

func stripBackfillWrites(writes, backfill []commitrequest.Range) []commitrequest.Range {
	if len(backfill) == 0 || len(writes) == 0 {
		return writes
	}
	bf := make(map[string]struct{}, len(backfill))
	for _, r := range backfill {
		bf[string(r.Lower)] = struct{}{}
	}
	return slices.DeleteFunc(writes, func(r commitrequest.Range) bool {
		if len(r.Upper) != len(r.Lower)+1 || r.Upper[len(r.Lower)] != 0 || !bytes.Equal(r.Upper[:len(r.Lower)], r.Lower) {
			return false
		}
		_, ok := bf[string(r.Lower)]
		return ok
	})
}

type chunkErrClass uint8

const (
	chunkErrUnknown chunkErrClass = iota
	chunkErrNotLeader
	chunkErrDiskFull
	chunkErrConflict
	chunkErrTooLarge
	chunkErrPermanent
)

var chunkErrClasses = reasons.NewTable(reasons.Cases[chunkErrClass]{
	TxConflict:            chunkErrConflict,
	LeaderUnavailable:     chunkErrNotLeader,
	IssuerKeysUnavailable: chunkErrUnknown,
	CommitResultUnknown:   chunkErrConflict,
	QueryKilled:           chunkErrUnknown,
	AssertionFailed:       chunkErrUnknown,
	ReceiptInvalid:        chunkErrUnknown,
	WatermarkInvalid:      chunkErrUnknown,
	IdempotencyKeyReused:  chunkErrUnknown,
	CheckViolation:        chunkErrPermanent,
	NotNullViolation:      chunkErrPermanent,
	ReferenceViolation:    chunkErrPermanent,
	DependentsExist:       chunkErrUnknown,
	JobInProgress:         chunkErrUnknown,
	InvalidState:          chunkErrUnknown,
	TenantNotDrained:      chunkErrUnknown,
	TenantFenced:          chunkErrUnknown,
	UniqueViolation:       chunkErrPermanent,
	NamedEventExists:      chunkErrUnknown,
	ObjectAlreadyExists:   chunkErrUnknown,
	ObjectNotFound:        chunkErrPermanent,
	SqlSyntax:             chunkErrUnknown,
	TypeMismatch:          chunkErrUnknown,
	TenantMismatch:        chunkErrUnknown,
	InvalidRequest:        chunkErrUnknown,
	InvalidValue:          chunkErrPermanent,
	ValueOutOfRange:       chunkErrPermanent,
	DivisionByZero:        chunkErrPermanent,
	BufferFull:            chunkErrUnknown,
	TenantQuotaExceeded:   chunkErrUnknown,
	DiskFull:              chunkErrDiskFull,
	TxTooLarge:            chunkErrTooLarge,
	SnapshotExpired:       chunkErrConflict,
	SizeLimitExceeded:     chunkErrPermanent,
	ServerBusy:            chunkErrConflict,
	DeadlineExceeded:      chunkErrUnknown,
	Cancelled:             chunkErrUnknown,
	PermissionDenied:      chunkErrPermanent,
	Unauthenticated:       chunkErrUnknown,
	Unimplemented:         chunkErrUnknown,
	Internal:              chunkErrUnknown,
})

func classifyChunkError(err error, maxRows int) (ChunkOutcome, error) {
	if isLeaderLost(err) {
		return ChunkNotLeader{}, nil
	}
	if _, deleted := errors.AsType[commitrequest.CounterDeleted](err); deleted {
		return ChunkConflict{}, nil
	}
	if cf, isConflict := errors.AsType[conflictError](err); isConflict {
		return ChunkConflict{LastLSN: cf.last}, nil
	}
	if _, defChanged := errors.AsType[txn.DefinitionChanged](err); defChanged {
		return ChunkConflict{}, nil
	}
	if de, isDB := errors.AsType[*dberr.Error](err); isDB {
		switch chunkErrClasses.Get(de.Reason()) {
		case chunkErrNotLeader:
			return ChunkNotLeader{}, nil
		case chunkErrDiskFull:
			return ChunkDiskFull{}, nil
		case chunkErrConflict:
			return ChunkConflict{}, nil
		case chunkErrTooLarge:
			if maxRows == 1 {
				return ChunkFailed{Reason: de.Reason(), Message: de.Error()}, nil
			}
			return ChunkConflict{}, nil
		case chunkErrPermanent:
			return ChunkFailed{Reason: de.Reason(), Message: de.Error()}, nil
		case chunkErrUnknown:
			return nil, err
		}
	}
	return nil, err
}

func checkChunkFenceAt(ctx context.Context, p *Processor, task PendingDDLTask, lsn logentry.LSN) (logentry.LSN, error) {
	committed, err := p.readLSN(ctx)
	if err != nil {
		return 0, err
	}
	target := max(lsn, committed)
	if err := p.waitApplied(ctx, target); err != nil {
		return 0, err
	}
	view, err := p.storage.View()
	if err != nil {
		return 0, snapshots.StateStopped()
	}
	v := p.catalogs.Take(view.CatalogVersion())
	cat := v.Reader(view.Get)
	desc, found, err := cat.Descriptor(task.TableID)
	if err == nil {
		if !found {
			err = rowwrite.ErrChunkFenceChanged
		} else if tbl, isTbl := desc.(*catalog.Table); isTbl {
			err = rowwrite.CheckChunkFence(tbl, task.Expected)
		} else {
			err = rowwrite.ErrChunkFenceChanged
		}
	}
	p.catalogs.Release(v)
	return target, errors.Join(err, view.Close())
}

func isLeaderLost(err error) bool {
	if de, ok := errors.AsType[*dberr.Error](err); ok {
		return de.Reason() == reasons.LeaderUnavailable
	}
	return false
}
