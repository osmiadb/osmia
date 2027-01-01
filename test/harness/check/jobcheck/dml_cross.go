package jobcheck

import (
	"bytes"
	"fmt"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
)

func (dt *dmlTracker) checkCrossTenantStartGap(
	st *dmlShardState,
	lsn logentry.LSN,
	jid ids.JobID,
	srcTableID ids.ObjectID,
	tt ids.TenantTypeID,
	bucket uint16,
	prior opt.Val[jobfmt.JobProgress],
	nextTenantID string,
	tSpan keyspace.Span,
) error {
	p, has := prior.Get()
	if !has {
		bSpan, err := tablekey.TableRowSpan(srcTableID, keyspace.BucketsForType(tt, bucket, bucket+1))
		if err != nil {
			return err
		}
		if bytes.Compare(bSpan.Start, tSpan.Start) > 0 {
			dt.addViolation("JB-2", "shard %s LSN %d cross-tenant DML job %s tenant %q precedes bucket %d span start", st.shard, lsn, jid, nextTenantID, bucket)
			return nil
		}
		if hasAnyRowInSpan(st.kv, bSpan.Start, tSpan.Start) {
			dt.addViolation("JB-2", "shard %s LSN %d cross-tenant DML job %s skipped source rows before tenant %q in [%x, %x)", st.shard, lsn, jid, nextTenantID, bSpan.Start, tSpan.Start)
		}
		return nil
	}
	switch pc := p.Cursor.(type) {
	case jobfmt.CursorAfterTenant:
		prevSpan, err := tablekey.TableRowSpan(srcTableID, keyspace.ForTenant(tt, pc.TenantID).Scope())
		if err != nil {
			return err
		}
		if bytes.Compare(prevSpan.End, tSpan.Start) > 0 {
			dt.addViolation("JB-2", "shard %s LSN %d cross-tenant DML job %s did not advance tenant cursor strictly (prev=%q next=%q)", st.shard, lsn, jid, pc.TenantID, nextTenantID)
			return nil
		}
		if hasAnyRowInSpan(st.kv, prevSpan.End, tSpan.Start) {
			dt.addViolation("JB-2", "shard %s LSN %d cross-tenant DML job %s skipped source rows between tenant %q and %q in [%x, %x)", st.shard, lsn, jid, pc.TenantID, nextTenantID, prevSpan.End, tSpan.Start)
		}
	case jobfmt.CursorAfterRow:
		if pc.TenantID == opt.Some(nextTenantID) {
			return nil
		}
		aID, hasA := pc.TenantID.Get()
		if !hasA {
			return nil
		}
		aKt := keyspace.ForTenant(tt, aID)
		aCurKey, err := keyspace.JobRowCursorKey(aKt, jid)
		if err != nil {
			return err
		}
		if _, stillLive := st.kv[string(aCurKey)]; stillLive {
			dt.addViolation("JB-2", "shard %s LSN %d cross-tenant DML job %s abandoned live tenant %q (0x2b cursor still exists) and jumped to tenant %q", st.shard, lsn, jid, aID, nextTenantID)
		}
		aSpan, err := tablekey.TableRowSpan(srcTableID, aKt.Scope())
		if err != nil {
			return err
		}
		if bytes.Compare(aSpan.End, tSpan.Start) > 0 {
			dt.addViolation("JB-2", "shard %s LSN %d cross-tenant DML job %s did not advance tenant cursor strictly (prev=%q next=%q)", st.shard, lsn, jid, aID, nextTenantID)
			return nil
		}
		if hasAnyRowInSpan(st.kv, aSpan.End, tSpan.Start) {
			dt.addViolation("JB-2", "shard %s LSN %d cross-tenant DML job %s skipped source rows between tenant %q and %q in [%x, %x)", st.shard, lsn, jid, aID, nextTenantID, aSpan.End, tSpan.Start)
		}
	case jobfmt.CursorBucketDone:
		dt.addViolation("JB-2", "shard %s LSN %d cross-tenant DML job %s wrote tenant %q after CursorBucketDone through %d", st.shard, lsn, jid, nextTenantID, pc.ThroughBucket)
	case jobfmt.CursorNotStarted:
	}
	return nil
}

func (dt *dmlTracker) checkCrossTenantChunk(
	st *dmlShardState,
	fr RawFrame,
	mj *dmlMetaJob,
	tt ids.TenantTypeID,
	bucket uint16,
	progKey []byte,
	prog jobfmt.JobProgress,
	cursorPut opt.Val[logentry.TablePut],
) error {
	jid := mj.rec.ID
	dt.findings.RecordScene(SceneDMLCrossTenantChecked, 1)

	var wantCursorKey []byte
	allowCrossCursorPut := false
	switch cur := prog.Cursor.(type) {
	case jobfmt.CursorAfterTenant:
		var kerr error
		wantCursorKey, kerr = keyspace.JobRowCursorKey(keyspace.ForTenant(tt, cur.TenantID), jid)
		if kerr != nil {
			return kerr
		}
	case jobfmt.CursorAfterRow:
		if tid, hasTID := cur.TenantID.Get(); hasTID {
			var kerr error
			wantCursorKey, kerr = keyspace.JobRowCursorKey(keyspace.ForTenant(tt, tid), jid)
			if kerr != nil {
				return kerr
			}
			allowCrossCursorPut = true
		}
	case jobfmt.CursorNotStarted, jobfmt.CursorBucketDone:
	}
	dt.checkDMLChunkKeyAllowlist(st, fr, jid, true, false, false, allowCrossCursorPut, nil, nil, wantCursorKey, progKey)

	cs := st.cross[jid]
	if cs == nil {
		cs = &dmlCrossShardState{byBucket: map[uint16][]dmlCrossBucketProgress{}}
		st.cross[jid] = cs
	}
	// Require every slot table on this shard to carry an unpaused reservation
	// for jobID with matching StopSeq before committing a cross-tenant chunk.
	slotTables, err := mj.spec.SlotTableIDs()
	if err != nil {
		return err
	}
	for _, tid := range slotTables {
		res, hasRes := st.reservations[tid]
		if !hasRes || res.JobID != jid || res.Paused || res.StopSeq != prog.StopSeq {
			dt.addViolation("JB-3", "shard %s LSN %d committed cross-tenant DML chunk for job %s (stop_seq %d) without matching active reservation on table %d (has=%t job=%s paused=%t stop_seq=%d)",
				st.shard, fr.LSN, jid, prog.StopSeq, tid, hasRes, res.JobID, res.Paused, res.StopSeq)
			break
		}
	}
	// Compare strictly against Data-Shard-local DMLReservation sync barriers and
	// resumes; never compare Meta LSNs against Data Shard LSNs.
	dt.checkDMLChunkBarriers(st.shard, fr.LSN, jid, prog.StopSeq, st.crossBarriers[jid], st.crossResumes[jid], false)

	var prior opt.Val[jobfmt.JobProgress]
	if hist := cs.byBucket[bucket]; len(hist) > 0 {
		prior = opt.Some(hist[len(hist)-1].prog)
	} else if rawPrior, ok := st.kv[string(progKey)]; ok {
		pp, perr := jobfmt.DecodeJobProgress(rawPrior)
		if perr != nil {
			return fmt.Errorf("jobcheck: shard %s LSN %d decode prior job_progress for %s: %w", st.shard, fr.LSN, jid, perr)
		}
		prior = opt.Some(pp)
	}

	srcTableID := mj.spec.TargetTableID
	if s, hasSrc := dmlSpecSourceID(mj.spec).Get(); hasSrc {
		srcTableID = s
	}
	bp := dmlCrossBucketProgress{bucket: bucket, prog: prog, lsn: fr.LSN}

	switch cur := prog.Cursor.(type) {
	case jobfmt.CursorBucketDone:
		if cur.ThroughBucket < bucket || cur.ThroughBucket >= keyspace.BucketCount {
			dt.addViolation("JB-1", "shard %s LSN %d cross-tenant DML job %s wrote invalid CursorBucketDone through %d for bucket %d", st.shard, fr.LSN, jid, cur.ThroughBucket, bucket)
			return nil
		}
		if p, has := prior.Get(); has {
			switch pc := p.Cursor.(type) {
			case jobfmt.CursorBucketDone:
				if pc.ThroughBucket >= cur.ThroughBucket {
					dt.addViolation("JB-2", "shard %s LSN %d cross-tenant DML job %s did not advance CursorBucketDone (prev=%d next=%d)", st.shard, fr.LSN, jid, pc.ThroughBucket, cur.ThroughBucket)
				}
			case jobfmt.CursorAfterRow:
				if aID, hasA := pc.TenantID.Get(); hasA {
					aCurKey, kerr := keyspace.JobRowCursorKey(keyspace.ForTenant(tt, aID), jid)
					if kerr != nil {
						return kerr
					}
					if _, stillLive := st.kv[string(aCurKey)]; stillLive {
						dt.addViolation("JB-2", "shard %s LSN %d cross-tenant DML job %s abandoned live tenant %q (0x2b cursor still exists) at CursorBucketDone", st.shard, fr.LSN, jid, aID)
					}
				}
			case jobfmt.CursorNotStarted, jobfmt.CursorAfterTenant:
			}
		}
		gapStart, err := crossBucketGapStart(srcTableID, tt, bucket, prior)
		if err != nil {
			return err
		}
		endSpan, err := tablekey.TableRowSpan(srcTableID, keyspace.BucketsForType(tt, bucket, cur.ThroughBucket+1))
		if err != nil {
			return err
		}
		if hasAnyRowInSpan(st.kv, gapStart, endSpan.End) {
			dt.addViolation("JB-2", "shard %s LSN %d cross-tenant DML job %s marked buckets [%d..%d] done while source rows exist in [%x, %x)", st.shard, fr.LSN, jid, bucket, cur.ThroughBucket, gapStart, endSpan.End)
		}
		dt.assertNoDataOrStreamMutations(st.shard, fr, jid, "empty cross-tenant bucket span")
		cs.doneRanges = append(cs.doneRanges, [2]uint16{bucket, cur.ThroughBucket})
		cs.byBucket[bucket] = append(cs.byBucket[bucket], bp)
		return nil

	case jobfmt.CursorAfterTenant:
		kt := keyspace.ForTenant(tt, cur.TenantID)
		tSpan, err := tablekey.TableRowSpan(srcTableID, kt.Scope())
		if err != nil {
			return err
		}
		if err := dt.checkCrossTenantStartGap(st, fr.LSN, jid, srcTableID, tt, bucket, prior, cur.TenantID, tSpan); err != nil {
			return err
		}
		// Purged mid-job check: prior CursorAfterRow for same tenant with no 0x2b(0x02).
		cursorKey, err := keyspace.JobRowCursorKey(kt, jid)
		if err != nil {
			return err
		}
		rawPrevCur, hadPrevCur := st.kv[string(cursorKey)]
		if p, has := prior.Get(); has {
			if par, isAR := p.Cursor.(jobfmt.CursorAfterRow); isAR && par.TenantID == opt.Some(cur.TenantID) && !hadPrevCur && len(par.PrimaryKey) == 0 {
				dt.assertNoDataOrStreamMutations(st.shard, fr, jid, "purged tenant skip")
				skipStart := tSpan.Start
				for _, prevBP := range cs.byBucket[bucket] {
					for _, iv := range prevBP.intervals {
						if bytes.Compare(iv.end, skipStart) > 0 && bytes.Compare(iv.end, tSpan.End) <= 0 {
							skipStart = iv.end
						}
					}
				}
				if bytes.Compare(skipStart, tSpan.End) < 0 {
					bp.intervals = append(bp.intervals, keyInterval{start: bytes.Clone(skipStart), end: bytes.Clone(tSpan.End), lsn: fr.LSN})
				}
				cs.byBucket[bucket] = append(cs.byBucket[bucket], bp)
				return nil
			}
		}
		// Newly discovered tenant that vanished before chunk execution (0 rows).
		if !hadPrevCur && !hasAnyRowInSpan(st.kv, tSpan.Start, tSpan.End) {
			dt.assertNoDataOrStreamMutations(st.shard, fr, jid, "vanished tenant skip")
			bp.intervals = append(bp.intervals, keyInterval{start: bytes.Clone(tSpan.Start), end: bytes.Clone(tSpan.End), lsn: fr.LSN})
			cs.byBucket[bucket] = append(cs.byBucket[bucket], bp)
			return nil
		}
		dt.checkChunkTenantIsolation(st, fr, jid, opt.Some(kt))
		dt.checkChunkFence(st, fr.LSN, jid, kt, jobfmt.DMLRegistrationUnbound{})
		lo := tSpan.Start
		if hadPrevCur {
			deletedPrev := false
			for _, m := range fr.Entry.Mutations {
				if d, ok := m.(logentry.TableDelete); ok && bytes.Equal(d.Key, cursorKey) {
					deletedPrev = true
					break
				}
			}
			if !deletedPrev {
				dt.addViolation("JB-3", "shard %s LSN %d cross-tenant DML job %s finished tenant %q without deleting prior job_data cursor (0x2b/0x02)", st.shard, fr.LSN, jid, cur.TenantID)
			}
			pc, perr := jobfmt.DecodeJobRowCursor(rawPrevCur)
			if perr != nil {
				return fmt.Errorf("jobcheck: shard %s LSN %d decode prior cross cursor: %w", st.shard, fr.LSN, perr)
			}
			pkKey, kerr := codec.TableRowKeyFromPK(srcTableID, kt, pc.PrimaryKey)
			if kerr != nil {
				return kerr
			}
			lo = codec.KeyAfter(pkKey)
		}
		payload, hasPayload := mj.payload.Get()
		if !hasPayload {
			dt.addViolation("JB-2", "shard %s LSN %d cross-tenant DML job %s missing Meta 0x2b(0x01) payload", st.shard, fr.LSN, jid)
			return nil
		}
		bp.intervals = append(bp.intervals, keyInterval{start: bytes.Clone(lo), end: bytes.Clone(tSpan.End), lsn: fr.LSN})
		cs.byBucket[bucket] = append(cs.byBucket[bucket], bp)
		return dt.replayAndCompareChunk(st, fr, jid, mj.spec, payload, kt, srcTableID, lo, tSpan.End)

	case jobfmt.CursorAfterRow:
		tid, hasTID := cur.TenantID.Get()
		if !hasTID {
			dt.addViolation("JB-2", "shard %s LSN %d cross-tenant DML job %s wrote CursorAfterRow without tenant_id", st.shard, fr.LSN, jid)
			return nil
		}
		kt := keyspace.ForTenant(tt, tid)
		tSpan, err := tablekey.TableRowSpan(srcTableID, kt.Scope())
		if err != nil {
			return err
		}
		if err := dt.checkCrossTenantStartGap(st, fr.LSN, jid, srcTableID, tt, bucket, prior, tid, tSpan); err != nil {
			return err
		}
		dt.checkChunkTenantIsolation(st, fr, jid, opt.Some(kt))
		dt.checkChunkFence(st, fr.LSN, jid, kt, jobfmt.DMLRegistrationUnbound{})
		cp, hasCP := cursorPut.Get()
		if !hasCP {
			dt.addViolation("JB-2", "shard %s LSN %d cross-tenant DML job %s wrote CursorAfterRow without 0x2b(0x02) put", st.shard, fr.LSN, jid)
			return nil
		}
		nextCur, err := jobfmt.DecodeJobRowCursor(cp.Value)
		if err != nil {
			return fmt.Errorf("jobcheck: shard %s LSN %d decode cross cursor put: %w", st.shard, fr.LSN, err)
		}
		cursorKey, err := keyspace.JobRowCursorKey(kt, jid)
		if err != nil {
			return err
		}
		lo := tSpan.Start
		if rawPrev, hadPrev := st.kv[string(cursorKey)]; hadPrev {
			pc, perr := jobfmt.DecodeJobRowCursor(rawPrev)
			if perr != nil {
				return perr
			}
			if bytes.Compare(nextCur.PrimaryKey, pc.PrimaryKey) <= 0 {
				dt.addViolation("JB-2", "shard %s LSN %d cross-tenant DML job %s did not advance cursor strictly (prev=%x next=%x)", st.shard, fr.LSN, jid, pc.PrimaryKey, nextCur.PrimaryKey)
				return nil
			}
			pkKey, kerr := codec.TableRowKeyFromPK(srcTableID, kt, pc.PrimaryKey)
			if kerr != nil {
				return kerr
			}
			lo = codec.KeyAfter(pkKey)
		}
		nextKey, err := codec.TableRowKeyFromPK(srcTableID, kt, nextCur.PrimaryKey)
		if err != nil {
			return err
		}
		hi := codec.KeyAfter(nextKey)
		payload, hasPayload := mj.payload.Get()
		if !hasPayload {
			dt.addViolation("JB-2", "shard %s LSN %d cross-tenant DML job %s missing Meta 0x2b(0x01) payload", st.shard, fr.LSN, jid)
			return nil
		}
		bp.intervals = append(bp.intervals, keyInterval{start: bytes.Clone(lo), end: bytes.Clone(hi), lsn: fr.LSN})
		cs.byBucket[bucket] = append(cs.byBucket[bucket], bp)
		return dt.replayAndCompareChunk(st, fr, jid, mj.spec, payload, kt, srcTableID, lo, hi)

	case jobfmt.CursorNotStarted:
		dt.addViolation("JB-2", "shard %s LSN %d cross-tenant DML job %s committed CursorNotStarted", st.shard, fr.LSN, jid)
		return nil
	default:
		return fmt.Errorf("jobcheck: unexpected progress cursor %T", prog.Cursor)
	}
}
