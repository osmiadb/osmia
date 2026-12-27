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
	backfill, err := prepareBackfillTarget(catReader, s.Scan, tbl, tableNameStr, tableName, task.Target)
	if err != nil {
		return nil, errors.Join(err, s.Close())
	}

	if tbl.HasTenant() {
		return c.executeTenantDDLChunk(ctx, p, s, shardID, task, tbl, tableName, tableNameStr, backfill, maxRows, alone)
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
	env := &bind.Env{Now: tx.Time(), IDs: p.lead, Work: tx.Account().Statement()}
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

func (c *JobCoordinator) executeTenantDDLChunk(
	ctx context.Context,
	p *Processor,
	s *snapshots.Handle,
	shardID ids.ShardID,
	task PendingDDLTask,
	tbl *catalog.Table,
	tableName dberr.Ident,
	tableNameStr string,
	backfill preparedBackfill,
	maxRows int,
	alone Alone,
) (out ChunkOutcome, retErr error) {
	sm, err := shardMapOf(c.meta)
	if err != nil {
		return nil, errors.Join(err, s.Close())
	}
	tt := tbl.TenantTypeID()
	owned := ownedBuckets(c.meta.sharedRefs.IsMultiShard(), sm, shardID, tt)
	work, err := nextBucketWork(s.Scan, owned, task.TableID, tt, task.JobID, true)
	if err != nil {
		return nil, errors.Join(err, s.Close())
	}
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

	var (
		progKey           []byte
		bucketProcessed   uint64
		nextProcessed     uint64
		reportProcessed   uint64
		nextCursor        jobfmt.ProgressCursor
		backfillWrites    []commitrequest.Range
		reachedShardEnd   bool
		commitCursorKey   []byte
		commitCursorVal   []byte
		delCursorKey      []byte
		legacyMoveFromKey []byte
		legacyDoneThrough uint16
	)

	switch w := work.(type) {
	case bucketWorkAllDone:
		return ChunkAdvanced{ProcessedRows: w.totalProcessed, Done: true}, nil
	case bucketWorkEmptySpan:
		progKey = w.progKey
		if _, _, gerr := tx.Get(nil, progKey); gerr != nil {
			return classifyChunkError(gerr, maxRows)
		}
		if _, rerr := checkEmptySpanInTx(tx, w.rangeStart, w.rangeEnd); rerr != nil {
			return classifyChunkError(rerr, maxRows)
		}
		entries, eerr := scanJobProgressOnView(s.Scan, tt, task.JobID)
		if eerr != nil {
			return nil, eerr
		}
		reachedShardEnd = isShardFinishedAfter(entries, owned, w.bucket, w.throughBucket)
		nextProcessed = w.bucketProcessed
		reportProcessed = totalProcessedAfter(entries, w.bucket, nextProcessed)
		nextCursor = jobfmt.CursorBucketDone{ThroughBucket: w.throughBucket}
	case bucketWorkResumeTenant, bucketWorkStartTenant:
		var (
			kt         keyspace.Tenant
			tenantID   string
			legacyPK   []byte
			startKey   []byte
			endKey     []byte
			hadCursor  bool
			tenantDone uint64
		)
		switch tw := w.(type) {
		case bucketWorkResumeTenant:
			progKey = tw.progKey
			bucketProcessed = tw.bucketProcessed
			tenantID = tw.tenantID
			kt = keyspace.ForTenant(tt, tenantID)
			legacyPK = tw.legacyPK
			legacyMoveFromKey = tw.legacyMoveFromKey
			legacyDoneThrough = tw.legacyDoneThrough
			if len(legacyMoveFromKey) > 0 {
				if _, _, gerr := tx.Get(nil, legacyMoveFromKey); gerr != nil {
					return classifyChunkError(gerr, maxRows)
				}
			}
			if _, _, gerr := tx.Get(nil, progKey); gerr != nil {
				return classifyChunkError(gerr, maxRows)
			}
			curKey, kerr := keyspace.JobRowCursorKey(kt, task.JobID)
			if kerr != nil {
				return nil, kerr
			}
			rawCur, foundCur, gerr := tx.Get(nil, curKey)
			if gerr != nil {
				return classifyChunkError(gerr, maxRows)
			}
			if !foundCur && len(legacyPK) == 0 {
				// Tenant was purged mid-job (0x2b wiped): advance without scanning rows.
				nextProcessed = bucketProcessed
				nextCursor = jobfmt.CursorAfterTenant{TenantID: tenantID}
				break
			}
			var resumePK []byte
			if foundCur {
				cur, derr := jobfmt.DecodeJobRowCursor(rawCur)
				if derr != nil {
					return nil, derr
				}
				resumePK = cur.PrimaryKey
				tenantDone = cur.ProcessedRows
				hadCursor = true
				delCursorKey = curKey
			} else {
				resumePK = legacyPK
			}
			lastKey, kerr := codec.TableRowKeyFromPK(task.TableID, kt, resumePK)
			if kerr != nil {
				return nil, kerr
			}
			tSpan, serr := codec.TableRowSpan(task.TableID, kt.Scope())
			if serr != nil {
				return nil, serr
			}
			startKey, endKey = append(lastKey, 0x00), tSpan.End
			commitCursorKey = curKey
		case bucketWorkStartTenant:
			progKey = tw.progKey
			bucketProcessed = tw.bucketProcessed
			kt = tw.tenant
			tenantID, _ = kt.ID()
			if _, _, gerr := tx.Get(nil, progKey); gerr != nil {
				return classifyChunkError(gerr, maxRows)
			}
			if _, rerr := checkEmptySpanInTx(tx, tw.gapStart, tw.gapEnd); rerr != nil {
				return classifyChunkError(rerr, maxRows)
			}
			tSpan, serr := codec.TableRowSpan(task.TableID, kt.Scope())
			if serr != nil {
				return nil, serr
			}
			startKey, endKey = tSpan.Start, tSpan.End
			curKey, kerr := keyspace.JobRowCursorKey(kt, task.JobID)
			if kerr != nil {
				return nil, kerr
			}
			commitCursorKey = curKey
		}

		if nextCursor == nil {
			ct := codec.Prepare(catalog.TableRef{Def: tbl, Name: tableNameStr, NameIdent: tableName})
			env := &bind.Env{Now: tx.Time(), IDs: p.lead, Work: tx.Account().Statement()}
			var (
				chunkRows   int
				readBytes   int
				writeBytes  int
				reachedEnd  = true
				lastPKBytes []byte
			)
			if bytes.Compare(startKey, endKey) < 0 {
				scanErr := s.Scan(startKey, endKey, func(key, value []byte) error {
					rowSize := len(key) + len(value)
					if chunkRows >= maxRows || (chunkRows > 0 && (readBytes+rowSize > BackfillTargetReadBytes || writeBytes >= BackfillTargetWriteBytes)) {
						reachedEnd = false
						return errBackfillChunkDone
					}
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
					rowKT, pkBytes, kerr := codec.RowKeyTenantAndPK(tbl, &oldRow)
					if kerr != nil {
						return kerr
					}
					rewroteRow, wb, werr := backfill.applyRow(tx, &ct, key, curVal, row, rowKT, pkBytes, dberr.Sprintf("row of table %d", tbl.ID), env)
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
					return nil
				})
				if scanErr != nil && !errors.Is(scanErr, errBackfillChunkDone) {
					return classifyChunkError(scanErr, maxRows)
				}
			}
			nextProcessed = bucketProcessed + uint64(chunkRows)
			if reachedEnd {
				nextCursor = jobfmt.CursorAfterTenant{TenantID: tenantID}
				commitCursorKey = nil
				if !hadCursor {
					delCursorKey = nil
				}
			} else {
				encodedCur, eerr := jobfmt.EncodeJobRowCursor(jobfmt.JobRowCursor{
					StopSeq:       task.Expected.StopSeq,
					ProcessedRows: tenantDone + uint64(chunkRows),
					PrimaryKey:    lastPKBytes,
				})
				if eerr != nil {
					return nil, eerr
				}
				commitCursorVal = encodedCur
				delCursorKey = nil
				// Zero tenant PK bytes in 0x27: mid-tenant PK lives exclusively in 0x2b.
				nextCursor = jobfmt.CursorAfterRow{TenantID: opt.Some(tenantID), PrimaryKey: nil}
			}
		}
	}

	if len(commitCursorKey) > 0 && len(commitCursorVal) > 0 {
		if err := tx.Put(commitCursorKey, commitCursorVal); err != nil {
			return classifyChunkError(err, maxRows)
		}
	} else if len(delCursorKey) > 0 {
		if err := tx.Delete(delCursorKey); err != nil {
			return classifyChunkError(err, maxRows)
		}
	}
	if len(legacyMoveFromKey) > 0 {
		encodedOld, eerr := jobfmt.EncodeJobProgress(jobfmt.JobProgress{
			JobID:         task.JobID,
			StopSeq:       task.Expected.StopSeq,
			ProcessedRows: 0,
			Cursor:        jobfmt.CursorBucketDone{ThroughBucket: legacyDoneThrough},
		})
		if eerr != nil {
			return nil, eerr
		}
		if err := tx.Put(legacyMoveFromKey, encodedOld); err != nil {
			return classifyChunkError(err, maxRows)
		}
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
	if alone != nil {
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
	ignoreStopFence := testport.Enabled && testport.Defect(testport.DefectJobChunkIgnoresStopFence)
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
		if !reachedShardEnd {
			if testport.Enabled {
				testport.Stall(testport.Disk, testport.BackfillChunkHold)
			}
			reportProcessed = nextProcessed
		}
		return ChunkAdvanced{ProcessedRows: reportProcessed, Done: reachedShardEnd}, nil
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
