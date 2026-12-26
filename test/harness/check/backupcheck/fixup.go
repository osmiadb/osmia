package backupcheck

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

type modelTableShardLease struct {
	tableID ids.ObjectID
	shardID ids.ShardID
}

type modelMetaSnapshot struct {
	cutTime     ids.EpochMicros
	liveTables  map[ids.ObjectID]bool
	dmlReserved map[ids.ObjectID]bool
}

type modelActiveDML struct {
	key    []byte
	tenant keyspace.Tenant
	rec    jobfmt.JobRecord
	epoch  ids.LeaseEpoch
	tables []ids.ObjectID
}

func applyModelFixup(machines map[ids.ShardID]*statemachine.Machine, shardIDs []ids.ShardID, newDBID ids.DatabaseID, mode FixupMode) error {
	var (
		pauseAt   opt.Val[ids.EpochMicros]
		clearAuth bool
	)
	switch m := mode.(type) {
	case ModeRestore:
	case ModeRestoreQuiesced:
		pauseAt = opt.Some(m.PausedAt)
	case ModeClone:
		pauseAt = opt.Some(m.PausedAt)
		clearAuth = true
	default:
		return fmt.Errorf("unknown fixup mode %T", mode)
	}
	mm := machines[shardmap.MetaID]
	if mm == nil {
		return fmt.Errorf("missing meta shard %q", shardmap.MetaID)
	}

	// Step 0: read Meta's LeaderTime, 0x08 table descriptors, and doomed cross-tenant 0x06 DML jobs.
	metaSnap, err := readModelMetaSnapshot(mm)
	if err != nil {
		return err
	}

	// Pass 1: reconcile Global and every Tenant Shard before mutating Meta.
	activeLeases := make(map[modelTableShardLease]ids.LeaseEpoch)
	for _, sid := range shardIDs {
		if sid == shardmap.MetaID {
			continue
		}
		m := machines[sid]
		if m == nil {
			return fmt.Errorf("missing data shard %q", sid)
		}
		var muts []logentry.Mutation
		if clearAuth {
			muts = append(muts, cloneAuthClear()...)
		}
		dmlMuts, err := reconcileModelDataShardDMLJobs(m, sid, metaSnap, activeLeases)
		if err != nil {
			return err
		}
		muts = append(muts, dmlMuts...)
		if err := applyModelEntry(m, m.CatalogVersion(), muts); err != nil {
			return err
		}
	}

	// Pass 2: apply one Meta entry covering identity, control_state, auth, 0x06/0x08 jobs, and 0x29 leases.
	raw := newDBID.Bytes()
	metaMuts := []logentry.Mutation{
		logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: raw[:]},
	}
	if pat, ok := pauseAt.Get(); ok {
		prev, found, err := readKey(mm, keyspace.ControlStateKey())
		if err != nil {
			return err
		}
		var st catalog.ControlState
		if found {
			st, err = catalog.DecodeControlState(prev)
			if err != nil {
				return err
			}
		}
		if !st.BackgroundPaused {
			st.BackgroundPaused = true
			st.BackgroundPausedAtMicros = opt.Some(pat)
		}
		enc, err := catalog.EncodeControlState(st)
		if err != nil {
			return err
		}
		metaMuts = append(metaMuts, logentry.TablePut{Key: keyspace.ControlStateKey(), Value: enc})
	}
	if clearAuth {
		metaMuts = append(metaMuts, cloneAuthClear()...)
	}
	jobMuts, err := reconcileModelMetaJobsAndLeases(mm, metaSnap, activeLeases)
	if err != nil {
		return err
	}
	metaMuts = append(metaMuts, jobMuts...)
	return applyModelEntry(mm, 0, metaMuts)
}

func applyModelEntry(m *statemachine.Machine, catVer logentry.LSN, muts []logentry.Mutation) error {
	if len(muts) == 0 {
		return nil
	}
	nextLSN := m.AppliedLSN() + 1
	rawEntry, err := logentry.EncodeEntry(logentry.Entry{
		LSN:            nextLSN,
		LeaderTime:     m.LeaderTime(),
		CatalogVersion: catVer,
		Mutations:      muts,
	})
	if err != nil {
		return err
	}
	return m.Apply(nextLSN, rawEntry)
}

type modelMetaDMLAction uint8

const (
	modelMetaDMLSkip modelMetaDMLAction = iota
	modelMetaDMLPause
	modelMetaDMLKill
)

func scanModelMetaJobs(v *statemachine.View) ([]jobfmt.JobRecord, error) {
	var jobs []jobfmt.JobRecord
	if err := v.Scan(keys.Job.Tag(), keys.Job.End(), func(key, value []byte) error {
		keyID, kerr := keyspace.DecodeJobKey(key)
		if kerr != nil {
			return kerr
		}
		rec, derr := jobfmt.DecodeJobRecord(value)
		if derr != nil {
			return fmt.Errorf("decode job %s: %w", keyID, derr)
		}
		if rec.ID != keyID {
			return fmt.Errorf("job key %s does not match record ID %s", keyID, rec.ID)
		}
		jobs = append(jobs, rec)
		return nil
	}); err != nil {
		return nil, err
	}
	return jobs, nil
}

func classifyModelMetaDMLJob(rec jobfmt.JobRecord, spec jobfmt.DMLJobSpec, liveTables map[ids.ObjectID]bool) ([]ids.ObjectID, modelMetaDMLAction, error) {
	if _, cross := spec.Scope.(jobfmt.DMLCrossTenant); !cross {
		return nil, modelMetaDMLSkip, fmt.Errorf("meta job %s has unsupported DML scope %T", rec.ID, spec.Scope)
	}
	switch rec.State() {
	case jobfmt.JobStateSucceeded, jobfmt.JobStateKilled:
		return nil, modelMetaDMLSkip, nil
	case jobfmt.JobStateRunning, jobfmt.JobStatePaused, jobfmt.JobStateFailed:
	default:
		return nil, modelMetaDMLSkip, fmt.Errorf("meta DML job %s has unexpected state %s", rec.ID, rec.State())
	}
	tables, err := modelDMLJobTableIDs(spec)
	if err != nil {
		return nil, modelMetaDMLSkip, fmt.Errorf("meta DML job %s: %w", rec.ID, err)
	}
	if slices.ContainsFunc(tables, func(tid ids.ObjectID) bool {
		return !liveTables[tid]
	}) {
		return tables, modelMetaDMLKill, nil
	}
	if rec.State() == jobfmt.JobStatePaused {
		return nil, modelMetaDMLSkip, nil
	}
	return tables, modelMetaDMLPause, nil
}

func readModelMetaSnapshot(meta *statemachine.Machine) (snap modelMetaSnapshot, retErr error) {
	v, err := meta.Views().View()
	if err != nil {
		return modelMetaSnapshot{}, err
	}
	defer func() {
		retErr = errors.Join(retErr, v.Close())
	}()

	liveTables := make(map[ids.ObjectID]bool)
	reservedBy := make(map[ids.ObjectID]ids.JobID)
	dmlReserved := make(map[ids.ObjectID]bool)
	sp := keyspace.DescriptorSpan()
	if err := v.Scan(sp.Start, sp.End, func(key, value []byte) error {
		objID, kerr := keyspace.DecodeDescriptorKey(key)
		if kerr != nil {
			return kerr
		}
		desc, derr := catalog.DecodeDescriptor(objID, value)
		if derr != nil {
			return fmt.Errorf("decode descriptor %d: %w", objID, derr)
		}
		tbl, ok := desc.(*catalog.Table)
		if !ok {
			return nil
		}
		liveTables[objID] = true
		if res, hasRes := tbl.DMLReservation.Get(); hasRes {
			reservedBy[objID] = res.JobID
			dmlReserved[objID] = true
		}
		return nil
	}); err != nil {
		return modelMetaSnapshot{}, err
	}

	jobs, err := scanModelMetaJobs(v)
	if err != nil {
		return modelMetaSnapshot{}, err
	}
	for _, rec := range jobs {
		spec, ok := rec.Spec.(jobfmt.DMLJobSpec)
		if !ok {
			continue
		}
		tables, action, err := classifyModelMetaDMLJob(rec, spec, liveTables)
		if err != nil {
			return modelMetaSnapshot{}, err
		}
		if action != modelMetaDMLKill {
			continue
		}
		for _, tid := range tables {
			if jobID, hasRes := reservedBy[tid]; hasRes && jobID == rec.ID {
				delete(dmlReserved, tid)
			}
		}
	}

	return modelMetaSnapshot{
		cutTime:     ids.EpochMicrosOf(meta.LeaderTime()),
		liveTables:  liveTables,
		dmlReserved: dmlReserved,
	}, nil
}

func reconcileModelDataShardDMLJobs(
	m *statemachine.Machine,
	sid ids.ShardID,
	metaSnap modelMetaSnapshot,
	activeLeases map[modelTableShardLease]ids.LeaseEpoch,
) (muts []logentry.Mutation, retErr error) {
	v, err := m.Views().View()
	if err != nil {
		return nil, err
	}
	defer func() {
		retErr = errors.Join(retErr, v.Close())
	}()

	isGlobal := sid == shardmap.GlobalID
	var toKill []modelActiveDML
	var surviving []modelActiveDML
	if err := v.Scan(keys.ActiveDmlJob.Tag(), keys.ActiveDmlJob.End(), func(key, value []byte) error {
		tn, jid, kerr := keyspace.DecodeActiveDmlJobKey(key)
		if kerr != nil {
			return fmt.Errorf("shard %q: %w", sid, kerr)
		}
		rec, derr := jobfmt.DecodeJobRecord(value)
		if derr != nil {
			return fmt.Errorf("shard %q: decode active DML job %s: %w", sid, jid, derr)
		}
		if rec.ID != jid {
			return fmt.Errorf("shard %q: active DML job key %s does not match record ID %s", sid, jid, rec.ID)
		}
		switch rec.State() {
		case jobfmt.JobStateRunning, jobfmt.JobStatePaused, jobfmt.JobStateFailed:
		case jobfmt.JobStateSucceeded, jobfmt.JobStateKilled:
			return fmt.Errorf("shard %q: active DML job %s has unexpected state %s", sid, jid, rec.State())
		default:
			return fmt.Errorf("shard %q: active DML job %s has unexpected state %s", sid, jid, rec.State())
		}
		spec, ep, serr := modelActiveDMLSpecAndEpoch(rec.Spec, tn, isGlobal)
		if serr != nil {
			return fmt.Errorf("shard %q: active DML job %s: %w", sid, jid, serr)
		}
		tables, terr := modelDMLJobTableIDs(spec)
		if terr != nil {
			return fmt.Errorf("shard %q: active DML job %s: %w", sid, jid, terr)
		}
		entry := modelActiveDML{
			key:    bytes.Clone(key),
			tenant: tn,
			rec:    rec,
			epoch:  ep,
			tables: tables,
		}
		if modelShouldKillDataShardDML(tables, metaSnap) {
			toKill = append(toKill, entry)
		} else {
			surviving = append(surviving, entry)
		}
		return nil
	}); err != nil {
		return nil, err
	}

	// Kill skewed or orphaned jobs first so they never enter activeLeases.
	for _, entry := range toKill {
		rec := entry.rec
		if rec.StopSeq == math.MaxUint64 {
			return nil, fmt.Errorf("shard %q: active DML job %s stop_seq exhausted", sid, rec.ID)
		}
		payloadKey, err := keyspace.JobPayloadKey(entry.tenant, rec.ID)
		if err != nil {
			return nil, fmt.Errorf("shard %q: %w", sid, err)
		}
		cursorKey, err := keyspace.JobRowCursorKey(entry.tenant, rec.ID)
		if err != nil {
			return nil, fmt.Errorf("shard %q: %w", sid, err)
		}
		var termKey []byte
		if isGlobal {
			termKey = keyspace.JobKey(rec.ID)
		} else {
			termKey, err = keyspace.TenantJobKey(entry.tenant, rec.ID)
			if err != nil {
				return nil, fmt.Errorf("shard %q: %w", sid, err)
			}
		}
		rawCursor, hasCursor, err := v.Get(cursorKey)
		if err != nil {
			return nil, fmt.Errorf("shard %q: read cursor for job %s: %w", sid, rec.ID, err)
		}
		processedRows := rec.ProcessedRows
		if hasCursor {
			cur, cerr := jobfmt.DecodeJobRowCursor(rawCursor)
			if cerr != nil {
				return nil, fmt.Errorf("shard %q: decode row cursor for job %s: %w", sid, rec.ID, cerr)
			}
			processedRows = max(processedRows, cur.ProcessedRows)
		}
		muts = append(muts,
			logentry.TableDelete{Key: entry.key},
			logentry.TableDelete{Key: payloadKey},
		)
		if hasCursor {
			muts = append(muts, logentry.TableDelete{Key: cursorKey})
		}
		rec.ProcessedRows = processedRows
		rec.StopSeq++
		rec.Status = jobfmt.StatusKilled{FinishedAt: metaSnap.cutTime}
		encoded, err := jobfmt.EncodeJobRecord(rec)
		if err != nil {
			return nil, fmt.Errorf("shard %q: encode killed job %s: %w", sid, rec.ID, err)
		}
		muts = append(muts, logentry.TablePut{Key: termKey, Value: encoded})
	}

	// Only surviving unfinished jobs contribute to activeLeases; RUNNING and
	// FAILED transition to PAUSED (clearing failure fields via StatusPaused).
	for _, entry := range surviving {
		for _, tableID := range entry.tables {
			lk := modelTableShardLease{tableID: tableID, shardID: sid}
			activeLeases[lk] = max(activeLeases[lk], entry.epoch)
		}
		rec := entry.rec
		if rec.State() == jobfmt.JobStatePaused {
			continue
		}
		if rec.StopSeq == math.MaxUint64 {
			return nil, fmt.Errorf("shard %q: active DML job %s stop_seq exhausted", sid, rec.ID)
		}
		rec.StopSeq++
		rec.Status = jobfmt.StatusPaused{}
		encoded, err := jobfmt.EncodeJobRecord(rec)
		if err != nil {
			return nil, fmt.Errorf("shard %q: encode paused job %s: %w", sid, rec.ID, err)
		}
		muts = append(muts, logentry.TablePut{Key: entry.key, Value: encoded})
	}
	return muts, nil
}

func modelShouldKillDataShardDML(tables []ids.ObjectID, metaSnap modelMetaSnapshot) bool {
	for _, tid := range tables {
		if !metaSnap.liveTables[tid] || metaSnap.dmlReserved[tid] {
			return true
		}
	}
	return false
}

func modelActiveDMLSpecAndEpoch(spec jobfmt.JobSpec, tn keyspace.Tenant, isGlobal bool) (jobfmt.DMLJobSpec, ids.LeaseEpoch, error) {
	dml, ok := spec.(jobfmt.DMLJobSpec)
	if !ok {
		return jobfmt.DMLJobSpec{}, 0, fmt.Errorf("spec is %T, want DMLJobSpec", spec)
	}
	switch sc := dml.Scope.(type) {
	case jobfmt.DMLSingleTenant:
		if isGlobal {
			return jobfmt.DMLJobSpec{}, 0, errors.New("single-tenant DML job stored on global shard")
		}
		tid, hasTenant := tn.ID()
		if !hasTenant {
			return jobfmt.DMLJobSpec{}, 0, errors.New("single-tenant DML key has no tenant")
		}
		if tn.TypeID() != sc.Tenant.TypeID || tid != sc.Tenant.ID {
			return jobfmt.DMLJobSpec{}, 0, errors.New("single-tenant DML key tenant does not match record scope")
		}
		if sc.LeaseEpoch == 0 {
			return jobfmt.DMLJobSpec{}, 0, errors.New("single-tenant DML job has zero lease epoch")
		}
		return dml, sc.LeaseEpoch, nil
	case jobfmt.DMLGlobal:
		if !isGlobal {
			return jobfmt.DMLJobSpec{}, 0, errors.New("global DML job stored on tenant shard")
		}
		if tn.HasTenant() {
			return jobfmt.DMLJobSpec{}, 0, errors.New("global DML key carries a tenant")
		}
		if sc.LeaseEpoch == 0 {
			return jobfmt.DMLJobSpec{}, 0, errors.New("global DML job has zero lease epoch")
		}
		return dml, sc.LeaseEpoch, nil
	default:
		return jobfmt.DMLJobSpec{}, 0, fmt.Errorf("unsupported active DML scope %T", dml.Scope)
	}
}

func modelDMLJobTableIDs(spec jobfmt.DMLJobSpec) ([]ids.ObjectID, error) {
	if spec.TargetTableID == 0 {
		return nil, errors.New("DML target table ID is zero")
	}
	switch stmt := spec.Statement.(type) {
	case jobfmt.DMLUpdate, jobfmt.DMLDelete:
		return []ids.ObjectID{spec.TargetTableID}, nil
	case jobfmt.DMLInsertSelect:
		if stmt.Source == 0 {
			return nil, errors.New("DML source table ID is zero")
		}
		if stmt.Source == spec.TargetTableID {
			return []ids.ObjectID{spec.TargetTableID}, nil
		}
		out := []ids.ObjectID{spec.TargetTableID, stmt.Source}
		slices.Sort(out)
		return out, nil
	default:
		return nil, fmt.Errorf("unsupported DML statement %T", spec.Statement)
	}
}

func reconcileModelMetaJobsAndLeases(
	meta *statemachine.Machine,
	metaSnap modelMetaSnapshot,
	activeLeases map[modelTableShardLease]ids.LeaseEpoch,
) (muts []logentry.Mutation, retErr error) {
	v, err := meta.Views().View()
	if err != nil {
		return nil, err
	}
	defer func() {
		retErr = errors.Join(retErr, v.Close())
	}()

	jobs, err := scanModelMetaJobs(v)
	if err != nil {
		return nil, err
	}

	updatedTables := make(map[ids.ObjectID]*catalog.Table)
	loadTable := func(tableID ids.ObjectID, jobID ids.JobID) (*catalog.Table, error) {
		if tbl, cached := updatedTables[tableID]; cached {
			return tbl, nil
		}
		desc, found, derr := catalog.Get(v.Get).Descriptor(tableID)
		if derr != nil {
			return nil, fmt.Errorf("read descriptor %d for job %s: %w", tableID, jobID, derr)
		}
		if !found {
			return nil, nil
		}
		t, ok := desc.(*catalog.Table)
		if !ok {
			return nil, fmt.Errorf("descriptor %d for job %s is %T, want *catalog.Table", tableID, jobID, desc)
		}
		return t, nil
	}

	for _, rec := range jobs {
		switch spec := rec.Spec.(type) {
		case jobfmt.DDLJobSpec:
			if rec.State() != jobfmt.JobStateRunning {
				continue
			}
			if rec.StopSeq == math.MaxUint64 {
				return nil, fmt.Errorf("job %s stop_seq exhausted", rec.ID)
			}
			oldStopSeq := rec.StopSeq
			tbl, err := loadTable(spec.TableID, rec.ID)
			if err != nil {
				return nil, err
			}
			if tbl != nil {
				for _, p := range tbl.PendingDDL {
					if p == nil || p.DDLHeader().JobID != rec.ID {
						continue
					}
					if p.DDLHeader().StopSeq != oldStopSeq {
						return nil, fmt.Errorf("job %s stop_seq %d disagrees with table %d pending DDL stop_seq %d", rec.ID, oldStopSeq, spec.TableID, p.DDLHeader().StopSeq)
					}
					updated, serr := catalog.SetPendingDDLPaused(tbl, rec.ID, true)
					if serr != nil {
						return nil, fmt.Errorf("pause pending DDL %s on table %d: %w", rec.ID, spec.TableID, serr)
					}
					updatedTables[spec.TableID] = updated
					break
				}
			}
			rec.StopSeq = oldStopSeq + 1
			rec.Status = jobfmt.StatusPaused{}
			encoded, err := jobfmt.EncodeJobRecord(rec)
			if err != nil {
				return nil, fmt.Errorf("encode job %s: %w", rec.ID, err)
			}
			muts = append(muts, logentry.TablePut{
				Key:   keyspace.JobKey(rec.ID),
				Value: encoded,
			})

		case jobfmt.DMLJobSpec:
			tables, action, err := classifyModelMetaDMLJob(rec, spec, metaSnap.liveTables)
			if err != nil {
				return nil, err
			}
			var missingTable bool
			switch action {
			case modelMetaDMLSkip:
				continue
			case modelMetaDMLPause:
				missingTable = false
			case modelMetaDMLKill:
				missingTable = true
			}
			if rec.StopSeq == math.MaxUint64 {
				return nil, fmt.Errorf("job %s stop_seq exhausted", rec.ID)
			}
			oldStopSeq := rec.StopSeq
			for _, tid := range tables {
				if !metaSnap.liveTables[tid] {
					continue
				}
				tbl, err := loadTable(tid, rec.ID)
				if err != nil {
					return nil, err
				}
				if tbl == nil {
					continue
				}
				res, hasRes := tbl.DMLReservation.Get()
				if !hasRes || res.JobID != rec.ID {
					continue
				}
				if res.StopSeq != oldStopSeq {
					return nil, fmt.Errorf("job %s stop_seq %d disagrees with table %d DML reservation stop_seq %d", rec.ID, oldStopSeq, tid, res.StopSeq)
				}
				cloned := tbl.Clone()
				if missingTable {
					cloned.DMLReservation = opt.None[catalog.DMLSlotReservation]()
				} else {
					cloned.DMLReservation = opt.Some(catalog.DMLSlotReservation{
						JobID:   res.JobID,
						StopSeq: oldStopSeq + 1,
						Paused:  true,
					})
				}
				updatedTables[tid] = cloned
			}
			rec.StopSeq = oldStopSeq + 1
			if missingTable {
				payloadKey, perr := keyspace.JobPayloadKey(keyspace.NoTenant(), rec.ID)
				if perr != nil {
					return nil, perr
				}
				muts = append(muts, logentry.TableDelete{Key: payloadKey})
				rec.Status = jobfmt.StatusKilled{FinishedAt: metaSnap.cutTime}
			} else {
				rec.Status = jobfmt.StatusPaused{}
			}
			encoded, err := jobfmt.EncodeJobRecord(rec)
			if err != nil {
				return nil, fmt.Errorf("encode job %s: %w", rec.ID, err)
			}
			muts = append(muts, logentry.TablePut{
				Key:   keyspace.JobKey(rec.ID),
				Value: encoded,
			})

		default:
			return nil, fmt.Errorf("job %s has unsupported spec %T", rec.ID, rec.Spec)
		}
	}

	for _, tableID := range slices.Sorted(maps.Keys(updatedTables)) {
		encodedDesc, err := catalog.EncodeDescriptor(updatedTables[tableID])
		if err != nil {
			return nil, fmt.Errorf("encode descriptor %d: %w", tableID, err)
		}
		muts = append(muts, logentry.TablePut{
			Key:   keyspace.DescriptorKey(tableID),
			Value: encodedDesc,
		})
	}

	leaseMuts, err := reconcileModelTableJobLeases(v, activeLeases)
	if err != nil {
		return nil, err
	}
	muts = append(muts, leaseMuts...)
	return muts, nil
}

func reconcileModelTableJobLeases(v *statemachine.View, activeLeases map[modelTableShardLease]ids.LeaseEpoch) ([]logentry.Mutation, error) {
	var muts []logentry.Mutation
	seen := make(map[modelTableShardLease]bool, len(activeLeases))
	if err := v.Scan(keys.TableJobLease.Tag(), keys.TableJobLease.End(), func(key, value []byte) error {
		tableID, sid, kerr := keyspace.DecodeTableJobLeaseKey(key)
		if kerr != nil {
			return kerr
		}
		curEpoch, verr := keyspace.DecodeTableJobLeaseEpoch(value)
		if verr != nil {
			return verr
		}
		lk := modelTableShardLease{tableID: tableID, shardID: sid}
		wantEpoch, ok := activeLeases[lk]
		if !ok {
			muts = append(muts, logentry.TableDelete{Key: bytes.Clone(key)})
			return nil
		}
		seen[lk] = true
		if curEpoch != wantEpoch {
			encoded, eerr := keyspace.EncodeTableJobLeaseEpoch(wantEpoch)
			if eerr != nil {
				return eerr
			}
			muts = append(muts, logentry.TablePut{Key: bytes.Clone(key), Value: encoded})
		}
		return nil
	}); err != nil {
		return nil, err
	}

	keysToInsert := slices.SortedFunc(maps.Keys(activeLeases), func(a, b modelTableShardLease) int {
		if c := cmp.Compare(a.tableID, b.tableID); c != 0 {
			return c
		}
		return shardmap.CompareDataShardIDs(a.shardID, b.shardID)
	})
	for _, lk := range keysToInsert {
		if seen[lk] {
			continue
		}
		encoded, err := keyspace.EncodeTableJobLeaseEpoch(activeLeases[lk])
		if err != nil {
			return nil, err
		}
		muts = append(muts, logentry.TablePut{
			Key:   keyspace.TableJobLeaseKey(lk.tableID, lk.shardID),
			Value: encoded,
		})
	}
	return muts, nil
}

func cloneAuthClear() []logentry.Mutation {
	tok := catalog.TokenSpan()
	iss := catalog.IssuerSpan()
	hsh := catalog.TokenHashSpan()
	return []logentry.Mutation{
		logentry.TableDeleteRange{Lower: tok.Start, Upper: tok.End},
		logentry.TableDeleteRange{Lower: iss.Start, Upper: iss.End},
		logentry.TableDeleteRange{Lower: hsh.Start, Upper: hsh.End},
	}
}
