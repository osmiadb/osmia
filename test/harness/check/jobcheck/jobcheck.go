package jobcheck

import (
	"bytes"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// Scene names owned by jobcheck.
const (
	SceneStopIntervalChecked        = "job_stop_interval_checked"
	SceneResumeGenerationChecked    = "job_resume_generation_checked"
	SceneTerminalFenceChecked       = "job_terminal_fence_checked"
	SceneFinalizeCoverageChecked    = "job_finalize_coverage_checked"
	SceneCatsyncObserved            = "job_catsync_observed"
	SceneInteractiveConflictChecked = "job_interactive_conflict_checked"
)

var allSceneNames = []string{
	SceneStopIntervalChecked,
	SceneResumeGenerationChecked,
	SceneTerminalFenceChecked,
	SceneFinalizeCoverageChecked,
	SceneCatsyncObserved,
	SceneInteractiveConflictChecked,
}

// SceneNames returns a fresh copy of jobcheck's scene names.
func SceneNames() []string {
	return slices.Clone(allSceneNames)
}

// RawFrame carries one committed WAL entry on its owning shard captured BEFORE
// BuildEpochCommits filters Data Shard catalog-sync entries.
type RawFrame struct {
	ShardID      ids.ShardID
	LSN          logentry.LSN
	RefLSN       opt.Val[logentry.LSN]
	Entry        logentry.Entry
	IsSync       bool
	DroppedSpans []keyspace.Span
}

// StopBarrierAck records that shard completed AwaitStopBarrier for jobID at
// LocalBarrierLSN with the given StopSeq and CatalogVersion.
type StopBarrierAck struct {
	ShardID         ids.ShardID
	JobID           ids.JobID
	StopSeq         uint64
	CatalogVersion  logentry.LSN
	LocalBarrierLSN logentry.LSN
	Terminal        bool
}

// InteractiveReadOutcome records whether an interactive transaction reading a
// row concurrently rewritten by a backfill chunk failed with TX_CONFLICT.
type InteractiveReadOutcome struct {
	Tag            string
	JobID          ids.JobID
	FailedConflict bool
	Reason         string
}

// Input configures one jobcheck.Check evaluation.
type Input struct {
	ShardMap         shardmap.Map
	Layout           sqlmodel.TenantLayout
	RawFrames        []RawFrame
	StopAcks         []StopBarrierAck
	InteractiveReads []InteractiveReadOutcome
	Findings         *checkcore.Findings
}

type shardJobKey struct {
	shard ids.ShardID
	jobID ids.JobID
}

type stopInterval struct {
	startLSN      logentry.LSN
	stopSeq       uint64
	catalogVer    logentry.LSN
	nextResumeLSN opt.Val[logentry.LSN]
	nextStopSeq   uint64
	terminal      bool
}

type chunkWrite struct {
	shard   ids.ShardID
	lsn     logentry.LSN
	catVer  logentry.LSN
	jobID   ids.JobID
	stopSeq uint64
}

type resumeEvent struct {
	lsn     logentry.LSN
	stopSeq uint64
}

type finalizedJob struct {
	jobID     ids.JobID
	tableID   ids.ObjectID
	hasTenant bool
	metaLSN   logentry.LSN
}

// Check verifies JB-3 and OP-1 over raw per-shard commit streams, explicit
// stop-barrier acknowledgments, and interactive read observations. It runs in
// two passes (per-shard timeline collection, then cross-shard checks) so
// results never depend on inter-shard slice ordering.
func Check(in Input) error {
	f := in.Findings
	if f == nil {
		f = checkcore.NewFindings(nil, nil)
	}
	layout := in.Layout
	if layout == (sqlmodel.TenantLayout{}) {
		layout = sqlmodel.DefaultTenantLayout()
	}
	dml := newDMLTracker(layout, in.ShardMap, in.StopAcks, f)

	metaJobs := map[ids.JobID]jobfmt.JobRecord{}
	metaTables := map[ids.ObjectID]*catalog.Table{}
	shardPending := map[ids.ShardID]map[ids.ObjectID]map[ids.JobID]catalog.PendingDDLHeader{}
	droppedByShard := map[ids.ShardID][]keyspace.Span{}
	intervals := map[shardJobKey][]stopInterval{}
	resumes := map[shardJobKey][]resumeEvent{}
	doneByShardJob := map[shardJobKey]struct{}{}
	var chunks []chunkWrite
	var finalized []finalizedJob
	dataShards := map[ids.ShardID]bool{}
	for _, r := range in.ShardMap.Ranges {
		if r.ShardID != "" && r.ShardID != shardmap.MetaID && r.ShardID != shardmap.GlobalID {
			dataShards[r.ShardID] = true
		}
	}
	for _, sh := range slices.Sorted(maps.Values(in.ShardMap.Pins)) {
		if sh != "" && sh != shardmap.MetaID && sh != shardmap.GlobalID {
			dataShards[sh] = true
		}
	}

	// Pass 1: collect Meta lifecycle state and per-shard catsync intervals and
	// 0x27 chunk writes strictly in each shard's local LSN order.
	byShard := map[ids.ShardID][]RawFrame{}
	for _, fr := range in.RawFrames {
		byShard[fr.ShardID] = append(byShard[fr.ShardID], fr)
		if fr.ShardID != shardmap.MetaID && fr.ShardID != shardmap.GlobalID {
			dataShards[fr.ShardID] = true
		}
	}
	// Process Meta first, then Global (so SHARED snapshots are available to
	// Tenant Shards), then Tenant Shards in sorted ID order.
	sortedShards := slices.Sorted(maps.Keys(byShard))
	slices.SortFunc(sortedShards, func(a, b ids.ShardID) int {
		rank := func(s ids.ShardID) int {
			switch s {
			case shardmap.MetaID:
				return 0
			case shardmap.GlobalID:
				return 1
			default:
				return 2
			}
		}
		if ra, rb := rank(a), rank(b); ra != rb {
			return ra - rb
		}
		if a < b {
			return -1
		}
		if a > b {
			return 1
		}
		return 0
	})
	for _, sid := range sortedShards {
		frames := byShard[sid]
		slices.SortFunc(frames, func(a, b RawFrame) int {
			if a.LSN < b.LSN {
				return -1
			}
			if a.LSN > b.LSN {
				return 1
			}
			return 0
		})
		if sid == shardmap.MetaID {
			for _, fr := range frames {
				if err := dml.observeMetaFrame(fr); err != nil {
					return fmt.Errorf("jobcheck: meta LSN %d: %w", fr.LSN, err)
				}
				updatedJobs := map[ids.JobID]jobfmt.JobRecord{}
				updatedTables := map[ids.ObjectID]*catalog.Table{}
				for _, m := range fr.Entry.Mutations {
					switch mm := m.(type) {
					case logentry.TablePut:
						switch {
						case bytes.HasPrefix(mm.Key, keys.Job.Tag()):
							jid, err := keyspace.DecodeJobKey(mm.Key)
							if err != nil {
								return fmt.Errorf("jobcheck: meta LSN %d invalid job key: %w", fr.LSN, err)
							}
							rec, err := jobfmt.DecodeJobRecord(mm.Value)
							if err != nil {
								return fmt.Errorf("jobcheck: meta LSN %d invalid job record %s: %w", fr.LSN, jid, err)
							}
							updatedJobs[jid] = rec
						case bytes.HasPrefix(mm.Key, keys.Descriptor.Tag()):
							oid, err := catalog.DecodeDescriptorKey(mm.Key)
							if err != nil {
								return fmt.Errorf("jobcheck: meta LSN %d invalid descriptor key: %w", fr.LSN, err)
							}
							d, err := catalog.DecodeDescriptor(oid, mm.Value)
							if err != nil {
								return fmt.Errorf("jobcheck: meta LSN %d invalid descriptor %d: %w", fr.LSN, oid, err)
							}
							if tbl, ok := d.(*catalog.Table); ok {
								updatedTables[oid] = tbl
							}
						}
					case logentry.TableDelete:
						if !bytes.HasPrefix(mm.Key, keys.Descriptor.Tag()) {
							continue
						}
						oid, err := catalog.DecodeDescriptorKey(mm.Key)
						if err != nil {
							return fmt.Errorf("jobcheck: meta LSN %d invalid deleted descriptor key: %w", fr.LSN, err)
						}
						delete(metaTables, oid)
					}
				}
				for _, oid := range slices.Sorted(maps.Keys(updatedTables)) {
					nextTbl := updatedTables[oid]
					prevTbl := metaTables[oid]
					if prevTbl != nil {
						for _, pp := range prevTbl.PendingDDL {
							ph := pp.DDLHeader()
							if _, still := nextTbl.PendingHeader(ph.JobID); still {
								continue
							}
							rec, hasRec := updatedJobs[ph.JobID]
							if !hasRec {
								rec, hasRec = metaJobs[ph.JobID]
							}
							if hasRec && rec.State() == jobfmt.JobStateSucceeded {
								finalized = append(finalized, finalizedJob{
									jobID:     ph.JobID,
									tableID:   oid,
									hasTenant: nextTbl.HasTenant(),
									metaLSN:   fr.LSN,
								})
							}
						}
					}
					metaTables[oid] = nextTbl
				}
				for _, jid := range slices.SortedFunc(maps.Keys(updatedJobs), func(a, b ids.JobID) int { return a.Compare(b) }) {
					metaJobs[jid] = updatedJobs[jid]
				}
			}
			continue
		}

		// Data Shard timeline.
		if shardPending[sid] == nil {
			shardPending[sid] = map[ids.ObjectID]map[ids.JobID]catalog.PendingDDLHeader{}
		}
		for _, fr := range frames {
			if err := dml.observeDataFrame(sid, fr); err != nil {
				return err
			}
			if fr.IsSync {
				f.RecordScene(SceneCatsyncObserved, 1)
				for _, m := range fr.Entry.Mutations {
					switch mm := m.(type) {
					case logentry.TableDelete:
						if !bytes.HasPrefix(mm.Key, keys.Descriptor.Tag()) {
							continue
						}
						oid, err := catalog.DecodeDescriptorKey(mm.Key)
						if err != nil {
							return fmt.Errorf("jobcheck: shard %s LSN %d invalid deleted descriptor key: %w", sid, fr.LSN, err)
						}
						prev := shardPending[sid][oid]
						for _, jid := range slices.SortedFunc(maps.Keys(prev), func(a, b ids.JobID) int { return a.Compare(b) }) {
							ph := prev[jid]
							sjk := shardJobKey{shard: sid, jobID: jid}
							intervals[sjk] = append(intervals[sjk], stopInterval{
								startLSN:   fr.LSN,
								stopSeq:    ph.StopSeq,
								catalogVer: fr.Entry.CatalogVersion,
								terminal:   true,
							})
						}
						delete(shardPending[sid], oid)
					case logentry.TablePut:
						if !bytes.HasPrefix(mm.Key, keys.Descriptor.Tag()) {
							continue
						}
						oid, err := catalog.DecodeDescriptorKey(mm.Key)
						if err != nil {
							return fmt.Errorf("jobcheck: shard %s LSN %d invalid descriptor key: %w", sid, fr.LSN, err)
						}
						d, err := catalog.DecodeDescriptor(oid, mm.Value)
						if err != nil {
							return fmt.Errorf("jobcheck: shard %s LSN %d invalid descriptor %d: %w", sid, fr.LSN, oid, err)
						}
						tbl, isTbl := d.(*catalog.Table)
						if !isTbl {
							continue
						}
						prev := shardPending[sid][oid]
						next := make(map[ids.JobID]catalog.PendingDDLHeader, len(tbl.PendingDDL))
						for _, p := range tbl.PendingDDL {
							h := p.DDLHeader()
							next[h.JobID] = h
						}
						// Detect newly paused or resumed jobs on this shard.
						for _, jid := range slices.SortedFunc(maps.Keys(next), func(a, b ids.JobID) int { return a.Compare(b) }) {
							nh := next[jid]
							ph, existed := prev[jid]
							sjk := shardJobKey{shard: sid, jobID: jid}
							switch {
							case nh.Paused && (!existed || !ph.Paused || nh.StopSeq > ph.StopSeq):
								intervals[sjk] = append(intervals[sjk], stopInterval{
									startLSN:   fr.LSN,
									stopSeq:    nh.StopSeq,
									catalogVer: fr.Entry.CatalogVersion,
									terminal:   false,
								})
							case existed && ph.Paused && !nh.Paused:
								list := intervals[sjk]
								for i := len(list) - 1; i >= 0; i-- {
									if !list[i].terminal && !list[i].nextResumeLSN.IsSome() {
										list[i].nextResumeLSN = opt.Some(fr.LSN)
										list[i].nextStopSeq = nh.StopSeq
									}
								}
								intervals[sjk] = list
								resumes[sjk] = append(resumes[sjk], resumeEvent{lsn: fr.LSN, stopSeq: nh.StopSeq})
								f.RecordScene(SceneResumeGenerationChecked, 1)
							}
						}
						// Detect removed PendingDDL (KILL, DROP CASCADE, FAIL, or SUCCEEDED) as permanently terminal.
						for _, jid := range slices.SortedFunc(maps.Keys(prev), func(a, b ids.JobID) int { return a.Compare(b) }) {
							if _, still := next[jid]; still {
								continue
							}
							ph := prev[jid]
							sjk := shardJobKey{shard: sid, jobID: jid}
							intervals[sjk] = append(intervals[sjk], stopInterval{
								startLSN:   fr.LSN,
								stopSeq:    ph.StopSeq,
								catalogVer: fr.Entry.CatalogVersion,
								terminal:   true,
							})
						}
						shardPending[sid][oid] = next
					}
				}
				droppedByShard[sid] = append(droppedByShard[sid], fr.DroppedSpans...)
				continue
			}

			// Non-sync Data Shard entry: inspect 0x27 job_progress puts (chunks)
			// and reject writes into previously dropped spans on this shard.
			var frameChunkJob opt.Val[ids.JobID]
			for _, m := range fr.Entry.Mutations {
				put, ok := m.(logentry.TablePut)
				if !ok || !bytes.HasPrefix(put.Key, keys.JobProgress.Tag()) {
					continue
				}
				_, _, keyJID, err := keyspace.DecodeJobProgressKey(put.Key)
				if err != nil {
					return fmt.Errorf("jobcheck: shard %s LSN %d invalid job_progress key: %w", sid, fr.LSN, err)
				}
				prog, err := jobfmt.DecodeJobProgress(put.Value)
				if err != nil {
					return fmt.Errorf("jobcheck: shard %s LSN %d invalid job_progress value: %w", sid, fr.LSN, err)
				}
				jid := prog.JobID
				if jid.IsZero() {
					jid = keyJID
				}
				if dml.isCrossTenantDML(jid) {
					continue
				}
				frameChunkJob = opt.Some(jid)
				chunks = append(chunks, chunkWrite{
					shard:   sid,
					lsn:     fr.LSN,
					catVer:  fr.Entry.CatalogVersion,
					jobID:   jid,
					stopSeq: prog.StopSeq,
				})
				if cur, done := prog.Cursor.(jobfmt.CursorBucketDone); done && cur.ThroughBucket >= keyspace.BucketCount-1 {
					doneByShardJob[shardJobKey{shard: sid, jobID: jid}] = struct{}{}
				}
			}
			if jid, isChunk := frameChunkJob.Get(); isChunk && len(droppedByShard[sid]) > 0 {
				for _, m := range fr.Entry.Mutations {
					put, ok := m.(logentry.TablePut)
					if !ok || bytes.HasPrefix(put.Key, keys.JobProgress.Tag()) {
						continue
					}
					for _, sp := range droppedByShard[sid] {
						if sp.Contains(put.Key) {
							f.AddViolationIn(history.CheckNameHistory, "JB-3", "shard %s LSN %d backfill chunk for job %s wrote key %x inside dropped span [%x, %x)", sid, fr.LSN, jid, put.Key, sp.Start, sp.End)
							break
						}
					}
				}
			}
			droppedByShard[sid] = append(droppedByShard[sid], fr.DroppedSpans...)
		}
	}

	// Pass 2a: JB-3 stopped-interval and explicit StopBarrierAck checks.
	for _, cw := range chunks {
		sjk := shardJobKey{shard: cw.shard, jobID: cw.jobID}
		if ivs := intervals[sjk]; len(ivs) > 0 {
			f.RecordScene(SceneStopIntervalChecked, 1)
			for _, iv := range ivs {
				if iv.terminal {
					f.RecordScene(SceneTerminalFenceChecked, 1)
					if cw.lsn >= iv.startLSN {
						f.AddViolationIn(history.CheckNameHistory, "JB-3", "shard %s LSN %d committed backfill chunk for permanently terminal job %s (barrier LSN %d, catVer %d)", cw.shard, cw.lsn, cw.jobID, iv.startLSN, iv.catalogVer)
					}
					continue
				}
				nextRes, resumed := iv.nextResumeLSN.Get()
				if !resumed {
					if cw.lsn >= iv.startLSN {
						f.AddViolationIn(history.CheckNameHistory, "JB-3", "shard %s LSN %d committed backfill chunk while job %s stopped at barrier LSN %d (stop_seq %d, chunk stop_seq %d)", cw.shard, cw.lsn, cw.jobID, iv.startLSN, iv.stopSeq, cw.stopSeq)
					}
					continue
				}
				if cw.lsn >= iv.startLSN && cw.lsn < nextRes {
					f.AddViolationIn(history.CheckNameHistory, "JB-3", "shard %s LSN %d committed backfill chunk inside stopped interval [%d, %d) for job %s", cw.shard, cw.lsn, iv.startLSN, nextRes, cw.jobID)
					continue
				}
				if cw.lsn >= nextRes && cw.stopSeq < iv.nextStopSeq {
					f.AddViolationIn(history.CheckNameHistory, "JB-3", "shard %s LSN %d committed backfill chunk for job %s after resume at LSN %d with stale stop_seq %d < %d", cw.shard, cw.lsn, cw.jobID, nextRes, cw.stopSeq, iv.nextStopSeq)
				}
				if cw.lsn >= nextRes && cw.catVer < iv.catalogVer {
					f.AddViolationIn(history.CheckNameHistory, "JB-3", "shard %s LSN %d committed backfill chunk for job %s after resume at LSN %d with stale catalog version %d < %d", cw.shard, cw.lsn, cw.jobID, nextRes, cw.catVer, iv.catalogVer)
				}
			}
		}
		for _, ack := range in.StopAcks {
			if ack.ShardID != cw.shard || ack.JobID != cw.jobID {
				continue
			}
			f.RecordScene(SceneStopIntervalChecked, 1)
			if ack.Terminal {
				f.RecordScene(SceneTerminalFenceChecked, 1)
				if cw.lsn > ack.LocalBarrierLSN {
					f.AddViolationIn(history.CheckNameHistory, "JB-3", "shard %s LSN %d committed backfill chunk for terminal job %s after stop barrier ack LSN %d", cw.shard, cw.lsn, cw.jobID, ack.LocalBarrierLSN)
				}
				continue
			}
			if cw.lsn <= ack.LocalBarrierLSN {
				continue
			}
			resumedAfter := false
			for _, re := range resumes[sjk] {
				if re.lsn > ack.LocalBarrierLSN && re.lsn <= cw.lsn && re.stopSeq > ack.StopSeq && cw.stopSeq >= re.stopSeq {
					resumedAfter = true
					break
				}
			}
			if !resumedAfter {
				f.AddViolationIn(history.CheckNameHistory, "JB-3", "shard %s LSN %d committed backfill chunk for job %s after stop barrier ack LSN %d (stop_seq %d, chunk stop_seq %d) without valid RESUME", cw.shard, cw.lsn, cw.jobID, ack.LocalBarrierLSN, ack.StopSeq, cw.stopSeq)
			}
		}
	}

	// Pass 2b: OP-1 finalize coverage (every owning shard must commit
	// CursorBucketDone through BucketCount-1 before Meta promotes StagePublic).
	for _, fj := range finalized {
		f.RecordScene(SceneFinalizeCoverageChecked, 1)
		var owners []ids.ShardID
		if !fj.hasTenant {
			owners = []ids.ShardID{shardmap.GlobalID}
		} else {
			owners = slices.Sorted(maps.Keys(dataShards))
		}
		for _, sid := range owners {
			if _, ok := doneByShardJob[shardJobKey{shard: sid, jobID: fj.jobID}]; !ok {
				f.AddViolationIn(history.CheckNameHistory, "OP-1", "meta LSN %d promoted job %s on table %d to StagePublic before shard %s committed CursorBucketDone", fj.metaLSN, fj.jobID, fj.tableID, sid)
			}
		}
	}

	// Pass 2c: OP-1 interactive read vs backfill chunk conflict checks.
	for _, ir := range in.InteractiveReads {
		f.RecordScene(SceneInteractiveConflictChecked, 1)
		if ir.FailedConflict {
			f.AddViolationIn(history.CheckNameHistory, "OP-1", "interactive transaction %q failed with %s while reading row concurrently rewritten by backfill job %s", ir.Tag, ir.Reason, ir.JobID)
		}
	}
	// Pass 2d: JB-1 DML job scope completeness on SUCCEEDED.
	dml.checkCompleteness()
	return nil
}
