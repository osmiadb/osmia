package joblease

import (
	"bytes"
	"fmt"
	"slices"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// KilledJob identifies one active_dml_job (0x2a) killed during catalog drop
// sync and every table ID whose lease slot it held (including surviving
// partner tables of INSERT ... SELECT).
//
//exhaustruct:enforce
type KilledJob struct {
	JobID    ids.JobID
	TableIDs []ids.ObjectID
	Event    jobfmt.JobEvent
}

// DropKillPlan holds the conflict reads, write ranges, staged deletions,
// CommitTime finalizer, and post-commit release metadata for killing every
// single-partition DML job referencing dropped tables on one Data Shard.
//
//exhaustruct:enforce
type DropKillPlan struct {
	Reads     []commitrequest.Range
	Writes    []commitrequest.Range
	Mutations []logentry.Mutation
	Finalize  func(fin commitrequest.Finalized) ([]logentry.Mutation, error)
	Killed    []KilledJob
}

type finalizedKill struct {
	termKey []byte
	rec     jobfmt.JobRecord
	fill    jobfmt.CommitTimeFill
}

// PlanDropTableKills inspects v's active_dml_job (0x2a) records and builds a
// DropKillPlan for every job referencing any table in dropped. It always puts
// [0x2a, 0x2b) in Reads so a racing registration forces an abort and rescan.
func PlanDropTableKills(v View, isGlobal bool, dropped []ids.ObjectID) (DropKillPlan, error) {
	if len(dropped) == 0 {
		return DropKillPlan{Reads: nil, Writes: nil, Mutations: nil, Finalize: nil, Killed: nil}, nil
	}
	droppedSet := make(map[ids.ObjectID]bool, len(dropped))
	for _, id := range dropped {
		if id != 0 {
			droppedSet[id] = true
		}
	}
	if len(droppedSet) == 0 {
		return DropKillPlan{Reads: nil, Writes: nil, Mutations: nil, Finalize: nil, Killed: nil}, nil
	}
	plan := DropKillPlan{
		Reads: []commitrequest.Range{{
			Lower: keys.ActiveDmlJob.Tag(),
			Upper: keys.ActiveDmlJob.End(),
		}},
		Writes:    nil,
		Mutations: nil,
		Finalize:  nil,
		Killed:    nil,
	}
	var finalized []finalizedKill
	err := v.Scan(keys.ActiveDmlJob.Tag(), keys.ActiveDmlJob.End(), func(key, value []byte) error {
		tn, jid, derr := keyspace.DecodeActiveDmlJobKey(key)
		if derr != nil {
			return derr
		}
		rec, derr := jobfmt.DecodeJobRecord(value)
		if derr != nil {
			return derr
		}
		if rec.ID != jid {
			return fmt.Errorf("active_dml_job key %s holds record ID %s", jid, rec.ID)
		}
		if rec.State() == jobfmt.JobStatePaused && testport.Enabled && testport.Defect(testport.DefectDropCascadeSkipPausedDMLKill) {
			return nil
		}
		spec, _, derr := dmlSpecAndEpoch(rec.Spec, tn, isGlobal)
		if derr != nil {
			return fmt.Errorf("active_dml_job %s: %w", jid, derr)
		}
		tables, derr := spec.SlotTableIDs()
		if derr != nil {
			return fmt.Errorf("active_dml_job %s: %w", jid, derr)
		}
		if !slices.ContainsFunc(tables, func(id ids.ObjectID) bool { return droppedSet[id] }) {
			return nil
		}

		activeKey := bytes.Clone(key)
		payloadKey, derr := keyspace.JobPayloadKey(tn, jid)
		if derr != nil {
			return derr
		}
		cursorKey, derr := keyspace.JobRowCursorKey(tn, jid)
		if derr != nil {
			return derr
		}
		var termKey []byte
		if isGlobal {
			termKey = keyspace.JobKey(jid)
		} else {
			termKey, derr = keyspace.TenantJobKey(tn, jid)
			if derr != nil {
				return derr
			}
		}

		// Reading the row cursor key forces a conflict if a concurrent chunk
		// updates ProcessedRows before this kill commits.
		plan.Reads = append(plan.Reads, commitrequest.Point(cursorKey))
		rawCursor, hasCursor, gerr := v.Get(cursorKey)
		if gerr != nil {
			return gerr
		}
		processedRows := rec.ProcessedRows
		if hasCursor {
			cur, cerr := jobfmt.DecodeJobRowCursor(rawCursor)
			if cerr != nil {
				return fmt.Errorf("decode job_data row cursor for %s: %w", jid, cerr)
			}
			processedRows = max(processedRows, cur.ProcessedRows)
		}

		plan.Writes = append(plan.Writes,
			commitrequest.Point(activeKey),
			commitrequest.Point(payloadKey),
			commitrequest.Point(termKey),
		)
		plan.Mutations = append(plan.Mutations,
			logentry.TableDelete{Key: activeKey},
			logentry.TableDelete{Key: payloadKey},
		)
		if hasCursor {
			plan.Writes = append(plan.Writes, commitrequest.Point(cursorKey))
			plan.Mutations = append(plan.Mutations, logentry.TableDelete{Key: cursorKey})
		}

		nextRec, eff, nerr := jobfmt.Next(rec, jobfmt.Kill{
			FinishedAt:    jobfmt.PlaceholderCommitTime,
			ProcessedRows: opt.Some(processedRows),
		})
		if nerr != nil {
			return fmt.Errorf("active_dml_job %s: %w", jid, nerr)
		}
		finalized = append(finalized, finalizedKill{termKey: termKey, rec: nextRec, fill: eff.CommitTimeFill})
		plan.Killed = append(plan.Killed, KilledJob{JobID: jid, TableIDs: tables, Event: eff.Event})
		return nil
	})
	if err != nil {
		return DropKillPlan{}, err
	}
	if len(finalized) > 0 {
		plan.Finalize = func(fin commitrequest.Finalized) ([]logentry.Mutation, error) {
			at := ids.EpochMicrosOf(fin.CommitTime)
			out := make([]logentry.Mutation, 0, len(finalized))
			for _, fj := range finalized {
				stamped, ferr := jobfmt.FillCommitTime(fj.rec, fj.fill, at)
				if ferr != nil {
					return nil, ferr
				}
				encoded, eerr := jobfmt.EncodeJobRecord(stamped)
				if eerr != nil {
					return nil, eerr
				}
				out = append(out, logentry.TablePut{Key: fj.termKey, Value: encoded})
			}
			return out, nil
		}
	}
	return plan, nil
}
