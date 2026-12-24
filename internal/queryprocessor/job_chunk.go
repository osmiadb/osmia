package queryprocessor

import (
	"bytes"
	"context"
	"errors"
	"math"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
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
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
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

// ChunkOutcome is the sealed outcome of executing one ADD INDEX backfill chunk.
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

// ExecuteAddIndexChunk executes at most one backfill chunk of task on shardID.
func (c *JobCoordinator) ExecuteAddIndexChunk(ctx context.Context, shardID ids.ShardID, task PendingAddIndexTask, owner jobfmt.JobOwner, maxRows int, useAlone bool) (out ChunkOutcome, retErr error) {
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
		if isLeaderLost(err) {
			return ChunkNotLeader{}, nil
		}
		return nil, err
	}
	if paused {
		return ChunkBackgroundPaused{}, nil
	}
	if diskfull.IsFull(p.diskFull) {
		return ChunkDiskFull{}, nil
	}
	metaJobs, err := c.ListMetaDDLJobs(ctx)
	if err != nil {
		if isLeaderLost(err) {
			return ChunkNotLeader{}, nil
		}
		return nil, err
	}
	var spec jobfmt.DDLJobSpec
	foundJob := false
	for _, job := range metaJobs {
		if job.Record.ID == task.JobID {
			if job.Record.State().IsTerminal(job.Record.Spec.Kind()) || job.Record.State() == jobfmt.JobStatePaused {
				return ChunkFenceChanged{}, nil
			}
			spec = job.Spec
			foundJob = true
			break
		}
	}
	if !foundJob {
		return ChunkFenceChanged{}, nil
	}
	allowed, err := c.CheckDDLJobPrivilege(ctx, spec, owner)
	if err != nil {
		if isLeaderLost(err) {
			return ChunkNotLeader{}, nil
		}
		return nil, err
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
			if isLeaderLost(err) {
				return ChunkNotLeader{}, nil
			}
			return nil, err
		}
		alone, err = p.adj.Alone(ctx)
		if err != nil {
			if isLeaderLost(err) {
				return ChunkNotLeader{}, nil
			}
			return nil, err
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
		if isLeaderLost(err) {
			return ChunkNotLeader{}, nil
		}
		return nil, err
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
	if err := rowwrite.CheckChunkFence(tbl, task.Expected); err != nil {
		return ChunkFenceChanged{}, s.Close()
	}
	ixSpec, err := codec.BitmapIndexByID(tbl, task.IndexID)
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
		return nil, err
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

	tableName, hasName := resolveTableIdent(s.Scan, spec.NamespaceID, tbl.ID)
	tableNameStr := tableName.String()
	if !hasName {
		tableNameStr = "table"
	}
	ct := codec.Prepare(catalog.TableRef{Def: tbl, Name: tableNameStr, NameIdent: tableName})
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
			rowSize := len(key) + len(value)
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
			values, rowID, derr := ct.DecodeRowWithID(key, curVal)
			if derr != nil {
				return derr
			}
			row := codec.NewRow(values, key, rowID, false, nil)
			kt, pkBytes, kerr := codec.RowKeyTenantAndPK(tbl, &row)
			if kerr != nil {
				return kerr
			}
			rewroteRow, wb, werr := rowwrite.WriteBackfillIndexRow(tx, func(k []byte) ([]byte, bool, error) {
				return tx.Get(nil, k)
			}, &ct, ixSpec, key, curVal, values, rowID, kt, pkBytes, dberr.Sprintf("row of table %d", tbl.ID))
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
			if de, isDB := errors.AsType[*dberr.Error](scanErr); isDB {
				return ChunkFailed{Reason: de.Reason(), Message: de.Error()}, nil
			}
			return nil, scanErr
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
		if de, isDB := errors.AsType[*dberr.Error](err); isDB {
			return ChunkFailed{Reason: de.Reason(), Message: de.Error()}, nil
		}
		return nil, err
	}

	req, failure, err := tx.Request()
	if err != nil {
		return nil, err
	}
	if failure != nil {
		if de, isDB := errors.AsType[*dberr.Error](failure); isDB {
			return ChunkFailed{Reason: de.Reason(), Message: de.Error()}, nil
		}
		return nil, failure
	}
	req.Tenant = sharedrefs.RefTenant(tenant.Key{})
	req.DiskFullPolicy = commitrequest.DiskFullRejectClient
	req.BackfillWrites = backfillWrites
	req.RowOriginWrites = nil
	if p.holdsShared() {
		if err := ComputeSharedDataDelta(&req, tx.PostStepSnapshot().Get, tx.SnapshotCatalog()); err != nil {
			return nil, err
		}
	}
	if err := closeTx(); err != nil {
		return nil, err
	}

	sent := false
	sendFn := func(ctx context.Context, r commitrequest.Request) (commitrequest.Answer, error) {
		if useAlone && !sent {
			sent = true
			return alone.Commit(ctx, r)
		}
		sent = true
		return p.adj.Commit(ctx, r)
	}
	for {
		ans, err := sendFn(ctx, req)
		if err != nil {
			if isLeaderLost(err) {
				return ChunkNotLeader{}, nil
			}
			if de, isDB := errors.AsType[*dberr.Error](err); isDB {
				if de.Reason() == reasons.DiskFull {
					return ChunkDiskFull{}, nil
				}
				return ChunkFailed{Reason: de.Reason(), Message: de.Error()}, nil
			}
			return nil, err
		}
		switch ans.Kind {
		case commitrequest.Aborted:
			return ChunkConflict{LastLSN: ans.LSN}, nil
		case commitrequest.BuildAgain:
			rebuilt, berr := buildChunkAgain(ctx, p, tx, req, task, backfillWrites, ans.Catalog)
			if errors.Is(berr, rowwrite.ErrChunkFenceChanged) {
				return ChunkFenceChanged{}, nil
			}
			if cf, isConflict := errors.AsType[conflictError](berr); isConflict {
				return ChunkConflict{LastLSN: cf.last}, nil
			}
			if berr != nil {
				if isLeaderLost(berr) {
					return ChunkNotLeader{}, nil
				}
				if de, isDB := errors.AsType[*dberr.Error](berr); isDB {
					if de.Reason() == reasons.DiskFull {
						return ChunkDiskFull{}, nil
					}
					return ChunkFailed{Reason: de.Reason(), Message: de.Error()}, nil
				}
				return nil, berr
			}
			req = rebuilt
			continue
		case commitrequest.Unknown:
			return ChunkConflict{LastLSN: ans.LSN}, nil
		case commitrequest.Committed:
			p.snapshots.Expire()
			if err := p.applied(ctx, ans.Ticket); err != nil {
				if isLeaderLost(err) {
					return ChunkNotLeader{}, nil
				}
				return nil, err
			}
			return ChunkAdvanced{ProcessedRows: nextProcessed, Done: reachedEnd}, nil
		}
	}
}

func buildChunkAgain(ctx context.Context, p *Processor, tx *txn.Tx, req commitrequest.Request, task PendingAddIndexTask, backfillWrites []commitrequest.Range, lsn logentry.LSN) (commitrequest.Request, error) {
	committed, err := p.readLSN(ctx)
	if err != nil {
		return commitrequest.Request{}, err
	}
	if err := p.waitApplied(ctx, max(lsn, committed)); err != nil {
		return commitrequest.Request{}, err
	}
	view, err := p.storage.View()
	if err != nil {
		return commitrequest.Request{}, snapshots.StateStopped()
	}
	v := p.catalogs.Take(view.CatalogVersion())
	cat := v.Reader(view.Get)
	desc, found, err := cat.Descriptor(task.TableID)
	if err == nil && found {
		if tbl, isTbl := desc.(*catalog.Table); isTbl {
			err = rowwrite.CheckChunkFence(tbl, task.Expected)
		} else {
			err = rowwrite.ErrChunkFenceChanged
		}
	} else if err == nil {
		err = rowwrite.ErrChunkFenceChanged
	}
	if err != nil {
		p.catalogs.Release(v)
		return commitrequest.Request{}, errors.Join(err, view.Close())
	}

	var newMarks []commitrequest.Mark
	var newRaises []commitrequest.CounterRaise
	cb := rowwrite.ChunkBuilder{
		Expected: task.Expected,
		Builder: rowwrite.Builder{
			Default: func(def *catalog.Table, col catalog.Column) (types.Value, error) {
				return bind.ColumnDefault(def, col, tx.Time(), p.lead)
			},
			Check: func(def *catalog.Table, name string, nameIdent dberr.Ident, ck catalog.Check, row []types.Value) error {
				return bind.CheckRow(cat, def, name, nameIdent, ck, row)
			},
			Catalog: cat,
			Scan:    view.Scan,
			AllocRowID: func(tableID catalog.ObjectID, kt keyspace.Tenant) (ids.RowID, error) {
				m, kerr := rowwrite.RowIDCounterMark(tableID, kt)
				if kerr != nil {
					return 0, kerr
				}
				n, terr := p.txLeader(nil).TakeNumber(ctx, m, math.MaxUint64, 0, view.LSN())
				if d, deleted := errors.AsType[commitrequest.CounterDeleted](terr); deleted {
					return 0, conflictError{last: d.Deleted, reason: commitrequest.Conflict}
				}
				if terr != nil {
					return 0, terr
				}
				if n == 0 {
					return 0, dberr.New(reasons.ValueOutOfRange, "the row ID counter of the table reached its maximum value and has no row ID for the row")
				}
				newMarks = append(newMarks, m)
				newRaises = append(newRaises, commitrequest.CounterRaise{Key: m.Key, Limit: math.MaxUint64, Floor: n})
				return ids.RowID(n), nil
			},
		},
	}
	req, err = tx.BuildAgain(req, view, v, cb)
	if err == nil {
		req.RebuildReads.Snapshot = view.LSN()
		req.BackfillWrites = backfillWrites
		req.RowOriginWrites = nil
		mergeCounterMarks(&req, newMarks, newRaises)
		if p.holdsShared() {
			err = ComputeSharedDataDelta(&req, view.Get, cat)
		}
	}
	p.catalogs.Release(v)
	err = errors.Join(err, view.Close())
	if d, ok := errors.AsType[txn.DefinitionChanged](err); ok {
		return commitrequest.Request{}, conflictError{last: lsn, reason: commitrequest.Conflict, read: d.Read}
	}
	return req, err
}

func isLeaderLost(err error) bool {
	if de, ok := errors.AsType[*dberr.Error](err); ok {
		return de.Reason() == reasons.LeaderUnavailable
	}
	return false
}
