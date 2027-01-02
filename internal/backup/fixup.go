package backup

import (
	"bytes"
	"cmp"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"maps"
	"path/filepath"
	"slices"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/format/stamp"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

const (
	walDirName    = "wal"
	shardsDirName = "shards"
)

// FixupMode selects the sealed set of pre-start mutations applied to a
// restored or cloned staging directory before seeding its fresh CommitLog.
// Clearing authentication credentials without pausing background work is
// unrepresentable at compile time.
//
//sumtype:decl
type FixupMode interface {
	fixupMode()
}

// FixupRestore updates Meta's database_id (0x24) to the 40-byte
// ids.DatabaseHistory, rotates Meta's stamp_signing_key (0x2d), sets
// background_paused = true on Meta's control_state (0x23) (preserving an
// existing background_paused_at_micros when already paused), and reconciles
// background job state across Data Shards and Meta in two passes. On Global
// and every Tenant Shard it scans active_dml_job (0x2a), kills any job
// referencing a table that is missing from Meta's descriptors or holds a Meta
// DMLReservation not cleared by killing a cross-tenant DML job (deleting 0x2a
// and 0x2b subkeys 0x01 and 0x02 while keeping subkey 0x03 and writing a
// terminal KILLED summary to 0x28 or Global 0x06), pauses surviving RUNNING
// and FAILED jobs (incrementing StopSeq and clearing failure fields, leaving
// PAUSED untouched), and writes one entry per Data Shard with mutations. On
// Meta it pauses unfinished 0x06 jobs (RUNNING DDL/DML and FAILED DML), updates
// matching 0x08 PendingDDL and DMLReservation headers, kills cross-tenant DML
// jobs referencing a missing table (deleting 0x2b subkey 0x01 while keeping
// 0x03 and clearing any surviving table's matching DMLReservation, which is
// excluded from the Data-Shard kill check), and reconciles table_job_lease
// (0x29) to the surviving 0x2a jobs. It keeps authentication credentials
// untouched.
//
//exhaustruct:enforce
type FixupRestore struct {
	PausedAt ids.EpochMicros
}

// FixupClone applies the same two-pass job and lease reconciliation and
// control_state quiescing as FixupRestore, and also range-deletes static
// tokens (0x0f), external JWT issuers (0x10), and token hashes (0x11) on Meta,
// Global, and every tenant shard while preserving roles (0x0d) and grants
// (0x0e).
//
//exhaustruct:enforce
type FixupClone struct {
	PausedAt ids.EpochMicros
}

func (FixupRestore) fixupMode() {}
func (FixupClone) fixupMode()   {}

// TableShardLease identifies a table-and-shard job lease entry (0x29).
type TableShardLease struct {
	TableID ids.ObjectID
	ShardID ids.ShardID
}

// MetaJobSnapshot holds the Meta table descriptors and cut time needed to
// reconcile unfinished background jobs across Data Shards and Meta.
type MetaJobSnapshot struct {
	cutTime     ids.EpochMicros
	liveTables  map[ids.ObjectID]bool
	dmlReserved map[ids.ObjectID]bool
}

// PlanIdentityRotation reads the persisted database_id and stamp_signing_key of
// Meta and returns the signing key to write with the next database_id, which
// differs from the persisted key. It returns None, and reads nothing from r,
// when the persisted database history already equals target. A half or
// malformed persisted pair fails with diskerr.ErrDataCorrupted.
func PlanIdentityRotation(v *statemachine.View, r io.Reader, target opt.Val[ids.DatabaseHistory]) (opt.Val[stamp.SigningKey], error) {
	idRaw, idFound, idErr := v.Get(keyspace.DatabaseIdKey())
	sigRaw, sigFound, sigErr := v.Get(keyspace.StampSigningKeyKey())
	if err := errors.Join(idErr, sigErr); err != nil {
		return opt.None[stamp.SigningKey](), fmt.Errorf("read persisted identity from meta: %w", err)
	}
	pair, err := stamp.DecodeIdentityPair(idRaw, idFound, sigRaw, sigFound)
	if err != nil {
		return opt.None[stamp.SigningKey](), diskerr.Corrupted(fmt.Errorf("read persisted identity from meta: %w", err))
	}
	var prev opt.Val[stamp.SigningKey]
	if current, ok := pair.Get(); ok {
		if want, has := target.Get(); has && current.History() == want {
			return opt.None[stamp.SigningKey](), nil
		}
		prev = opt.Some(current.SigningKey())
	}
	next, err := stamp.GenerateSigningKey(r, prev)
	if err != nil {
		return opt.None[stamp.SigningKey](), err
	}
	return opt.Some(next), nil
}

// ApplyPreStartFixup applies mode to the replayed State Machines under
// stagingDir in two passes (reading Meta descriptors, reconciling Data Shards,
// then writing Meta), checkpoints mutated State Machines, omits node-local
// auxiliary state (ref_kv, uptime, token-usage), collects each shard's
// post-fixup AppliedLSN in canonical order (Meta, Global, tenants), and seeds
// stagingDir/wal via commitlog.Seed.
func ApplyPreStartFixup(
	fsys vfs.FS,
	stagingDir string,
	shardIDs []ids.ShardID,
	newHistory ids.DatabaseHistory,
	mode FixupMode,
	clk clock.Clock,
) (seedLSNs []commitlog.SeedShard, retErr error) {
	return applyPreStartFixup(fsys, stagingDir, shardIDs, newHistory, mode, clk, func(ids.ShardID, []byte) {})
}

// applyPreStartFixup is ApplyPreStartFixup that also passes each encoded entry
// to applied before the shard applies it, so that a test can count the
// mutations of the entry.
func applyPreStartFixup(
	fsys vfs.FS,
	stagingDir string,
	shardIDs []ids.ShardID,
	newHistory ids.DatabaseHistory,
	mode FixupMode,
	clk clock.Clock,
	applied func(ids.ShardID, []byte),
) (seedLSNs []commitlog.SeedShard, retErr error) {
	if fsys == nil {
		return nil, errors.New("apply pre-start fixup: filesystem is nil")
	}
	if stagingDir == "" {
		return nil, errors.New("apply pre-start fixup: staging directory is empty")
	}
	if err := newHistory.Validate(); err != nil {
		return nil, fmt.Errorf("apply pre-start fixup: invalid database history: %w", err)
	}
	if mode == nil {
		return nil, errors.New("apply pre-start fixup: mode is nil")
	}
	if clk == nil {
		clk = clock.Real{}
	}
	if !slices.Contains(shardIDs, shardmap.MetaID) || !slices.Contains(shardIDs, shardmap.GlobalID) {
		return nil, fmt.Errorf("apply pre-start fixup: shard set must contain %q and %q", shardmap.MetaID, shardmap.GlobalID)
	}

	var (
		pauseAt   ids.EpochMicros
		clearAuth bool
	)
	switch m := mode.(type) {
	case FixupRestore:
		pauseAt = m.PausedAt
	case FixupClone:
		pauseAt = m.PausedAt
		clearAuth = true
	default:
		return nil, fmt.Errorf("apply pre-start fixup: unknown mode %T", mode)
	}

	ex := background.New(background.Options{Clock: clk, Stepped: true})
	defer func() {
		retErr = errors.Join(retErr, ex.Close())
	}()

	ordered := sortCanonicalShards(shardIDs)
	seedLSNs = make([]commitlog.SeedShard, len(ordered))

	openShard := func(sid ids.ShardID) (*statemachine.Machine, error) {
		shardDir := filepath.Join(stagingDir, shardsDirName, string(sid))
		m, err := statemachine.Open(fsys, shardDir, statemachine.Options{
			CatalogOnly: sid == shardmap.MetaID,
			Tables:      kv.Options{Clock: clk, Executor: ex},
		})
		if err != nil {
			return nil, fmt.Errorf("apply pre-start fixup: open shard %q: %w", sid, err)
		}
		return m, nil
	}

	now := clk.WallNow().EpochMicros()
	// Step 0: read 0x08 table descriptors and doomed cross-tenant 0x06 DML jobs.
	metaSnap, err := readMetaSnapshot(openShard, now)
	if err != nil {
		return nil, err
	}

	// Pass 1: reconcile Global and every Tenant Shard before writing Meta.
	activeLeases := make(map[TableShardLease]ids.LeaseEpoch)
	for i, sid := range ordered[1:] {
		m, err := openShard(sid)
		if err != nil {
			return nil, err
		}
		var muts []logentry.Mutation
		if clearAuth {
			muts = append(muts, authClearMutations()...)
		}
		dmlMuts, err := reconcileDataShardDMLJobs(m, sid, metaSnap, activeLeases)
		if err != nil {
			return nil, errors.Join(err, m.Close())
		}
		muts = append(muts, dmlMuts...)
		if err := applyAndCheckpointFixup(m, sid, m.CatalogVersion(), now, muts, applied); err != nil {
			return nil, errors.Join(err, m.Close())
		}
		seedLSNs[1+i] = commitlog.SeedShard{
			ShardID:    sid,
			AppliedLSN: m.AppliedLSN(),
		}
		if err := m.Close(); err != nil {
			return nil, fmt.Errorf("apply pre-start fixup: close shard %q: %w", sid, err)
		}
	}

	// Pass 2: apply one Meta entry covering identity, signing key, control_state, auth, 0x06/0x08 jobs, and 0x29 leases.
	mm, err := openShard(shardmap.MetaID)
	if err != nil {
		return nil, err
	}
	prevKeyView, err := mm.Views().View()
	if err != nil {
		return nil, errors.Join(fmt.Errorf("apply pre-start fixup: open meta view for signing key: %w", err), mm.Close())
	}
	// A fixup has no target history, so the plan always has a new key.
	rotation, keyErr := PlanIdentityRotation(prevKeyView, rand.Reader, opt.None[ids.DatabaseHistory]())
	if err := errors.Join(keyErr, prevKeyView.Close()); err != nil {
		return nil, errors.Join(fmt.Errorf("apply pre-start fixup: %w", err), mm.Close())
	}
	newKey, ok := rotation.Get()
	if !ok {
		return nil, errors.Join(errors.New("apply pre-start fixup: no new signing key"), mm.Close())
	}
	rawID := newHistory.Bytes()
	rawKey := newKey.Bytes()
	metaMuts := []logentry.Mutation{
		logentry.TablePut{
			Key:   keyspace.DatabaseIdKey(),
			Value: rawID[:],
		},
		logentry.TablePut{
			Key:   keyspace.StampSigningKeyKey(),
			Value: rawKey[:],
		},
	}
	ctrlMut, err := buildQuiescedControlPut(mm, pauseAt)
	if err != nil {
		return nil, errors.Join(err, mm.Close())
	}
	metaMuts = append(metaMuts, ctrlMut)
	if clearAuth {
		metaMuts = append(metaMuts, authClearMutations()...)
	}
	jobMuts, err := reconcileMetaJobsAndLeases(mm, metaSnap, activeLeases)
	if err != nil {
		return nil, errors.Join(err, mm.Close())
	}
	metaMuts = append(metaMuts, jobMuts...)
	if err := applyAndCheckpointFixup(mm, shardmap.MetaID, 0, now, metaMuts, applied); err != nil {
		return nil, errors.Join(err, mm.Close())
	}
	// Seed with post-fixup AppliedLSNs so boot's checkWALEnd matches.
	seedLSNs[0] = commitlog.SeedShard{
		ShardID:    shardmap.MetaID,
		AppliedLSN: mm.AppliedLSN(),
	}
	if err := mm.Close(); err != nil {
		return nil, fmt.Errorf("apply pre-start fixup: close shard %q: %w", shardmap.MetaID, err)
	}

	walDir := filepath.Join(stagingDir, walDirName)
	if err := commitlog.Seed(fsys, walDir, seedLSNs); err != nil {
		return nil, fmt.Errorf("apply pre-start fixup: seed commit log: %w", err)
	}
	return seedLSNs, nil
}

func applyAndCheckpointFixup(m *statemachine.Machine, sid ids.ShardID, catVer logentry.LSN, date ids.EpochMicros, muts []logentry.Mutation, applied func(ids.ShardID, []byte)) error {
	if len(muts) == 0 {
		return nil
	}
	nextLSN := m.AppliedLSN() + 1
	stamp := ids.Stamp(0)
	if last, ok := m.LeaderTime().Get(); ok {
		stamp = last.Next()
	}
	var optDate opt.Val[ids.EpochMicros]
	if date != stamp.EpochMicros() {
		optDate = opt.Some(date)
	}
	entry := logentry.Entry{
		LSN:            nextLSN,
		LeaderTime:     stamp,
		Date:           optDate,
		CatalogVersion: catVer,
		Mutations:      muts,
	}
	encoded, err := logentry.EncodeEntry(entry)
	if err != nil {
		return fmt.Errorf("apply pre-start fixup: encode entry for shard %q at LSN %d: %w", sid, nextLSN, err)
	}
	applied(sid, encoded)
	if err := m.Apply(nextLSN, encoded); err != nil {
		return fmt.Errorf("apply pre-start fixup: apply entry for shard %q at LSN %d: %w", sid, nextLSN, err)
	}
	if err := m.Checkpoint(); err != nil {
		return fmt.Errorf("apply pre-start fixup: checkpoint shard %q: %w", sid, err)
	}
	return nil
}

type metaDMLAction uint8

const (
	metaDMLSkip metaDMLAction = iota
	metaDMLPause
	metaDMLKill
)

func scanMetaJobs(v *statemachine.View) ([]jobfmt.JobRecord, error) {
	var jobs []jobfmt.JobRecord
	if err := v.Scan(keys.Job.Tag(), keys.Job.End(), func(key, value []byte) error {
		keyID, kerr := keyspace.DecodeJobKey(key)
		if kerr != nil {
			return fmt.Errorf("apply pre-start fixup: %w", kerr)
		}
		rec, derr := jobfmt.DecodeJobRecord(value)
		if derr != nil {
			return fmt.Errorf("apply pre-start fixup: decode job %s: %w", keyID, derr)
		}
		if rec.ID != keyID {
			return fmt.Errorf("apply pre-start fixup: job key %s does not match record ID %s", keyID, rec.ID)
		}
		jobs = append(jobs, rec)
		return nil
	}); err != nil {
		return nil, err
	}
	return jobs, nil
}

func classifyMetaDMLJob(rec jobfmt.JobRecord, spec jobfmt.DMLJobSpec, liveTables map[ids.ObjectID]bool) ([]ids.ObjectID, metaDMLAction, error) {
	if _, cross := spec.Scope.(jobfmt.DMLCrossTenant); !cross {
		return nil, metaDMLSkip, fmt.Errorf("apply pre-start fixup: meta job %s has unsupported DML scope %T", rec.ID, spec.Scope)
	}
	switch rec.State() {
	case jobfmt.JobStateSucceeded, jobfmt.JobStateKilled:
		return nil, metaDMLSkip, nil
	case jobfmt.JobStateRunning, jobfmt.JobStatePaused, jobfmt.JobStateFailed:
	default:
		return nil, metaDMLSkip, fmt.Errorf("apply pre-start fixup: meta DML job %s has unexpected state %s", rec.ID, rec.State())
	}
	tables, err := spec.SlotTableIDs()
	if err != nil {
		return nil, metaDMLSkip, fmt.Errorf("apply pre-start fixup: meta DML job %s: %w", rec.ID, err)
	}
	if slices.ContainsFunc(tables, func(tid ids.ObjectID) bool {
		return !liveTables[tid]
	}) {
		return tables, metaDMLKill, nil
	}
	if rec.State() == jobfmt.JobStatePaused {
		return nil, metaDMLSkip, nil
	}
	return tables, metaDMLPause, nil
}

func readMetaSnapshot(openShard func(ids.ShardID) (*statemachine.Machine, error), finishedAt ids.EpochMicros) (snap MetaJobSnapshot, retErr error) {
	mm, err := openShard(shardmap.MetaID)
	if err != nil {
		return MetaJobSnapshot{}, err
	}
	defer func() {
		retErr = errors.Join(retErr, mm.Close())
	}()

	v, err := mm.Views().View()
	if err != nil {
		return MetaJobSnapshot{}, fmt.Errorf("apply pre-start fixup: open meta view for descriptors: %w", err)
	}
	defer func() {
		retErr = errors.Join(retErr, v.Close())
	}()

	return ReadMetaJobSnapshot(v, finishedAt)
}

// ReadMetaJobSnapshot reads live table descriptors and DML reservations from v,
// excluding reservations held by cross-tenant DML jobs that reference a
// missing table and will be killed. Callers own closing v.
func ReadMetaJobSnapshot(v *statemachine.View, cutTime ids.EpochMicros) (MetaJobSnapshot, error) {
	liveTables := make(map[ids.ObjectID]bool)
	reservedBy := make(map[ids.ObjectID]ids.JobID)
	dmlReserved := make(map[ids.ObjectID]bool)
	sp := keyspace.DescriptorSpan()
	if err := v.Scan(sp.Start, sp.End, func(key, value []byte) error {
		objID, kerr := keyspace.DecodeDescriptorKey(key)
		if kerr != nil {
			return fmt.Errorf("apply pre-start fixup: %w", kerr)
		}
		desc, derr := catalog.DecodeDescriptor(objID, value)
		if derr != nil {
			return fmt.Errorf("apply pre-start fixup: decode descriptor %d: %w", objID, derr)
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
		return MetaJobSnapshot{}, err
	}

	jobs, err := scanMetaJobs(v)
	if err != nil {
		return MetaJobSnapshot{}, err
	}
	for _, rec := range jobs {
		spec, ok := rec.Spec.(jobfmt.DMLJobSpec)
		if !ok {
			continue
		}
		tables, action, err := classifyMetaDMLJob(rec, spec, liveTables)
		if err != nil {
			return MetaJobSnapshot{}, err
		}
		if action != metaDMLKill {
			continue
		}
		for _, tid := range tables {
			if jobID, hasRes := reservedBy[tid]; hasRes && jobID == rec.ID {
				delete(dmlReserved, tid)
			}
		}
	}

	return MetaJobSnapshot{
		cutTime:     cutTime,
		liveTables:  liveTables,
		dmlReserved: dmlReserved,
	}, nil
}

type scannedActiveDML struct {
	key    []byte
	tenant keyspace.Tenant
	rec    jobfmt.JobRecord
	epoch  ids.LeaseEpoch
	tables []ids.ObjectID
}

func reconcileDataShardDMLJobs(
	m *statemachine.Machine,
	sid ids.ShardID,
	metaSnap MetaJobSnapshot,
	activeLeases map[TableShardLease]ids.LeaseEpoch,
) (muts []logentry.Mutation, retErr error) {
	v, err := m.Views().View()
	if err != nil {
		return nil, fmt.Errorf("apply pre-start fixup: open shard %q view for active DML jobs: %w", sid, err)
	}
	defer func() {
		retErr = errors.Join(retErr, v.Close())
	}()

	return PlanDataShardJobFixup(v, sid, metaSnap, activeLeases)
}

// PlanDataShardJobFixup computes the mutations that kill orphaned or skewed
// active DML jobs and pause surviving RUNNING/FAILED DML jobs on one Data
// Shard view, recording surviving job lease epochs in activeLeases. Callers
// own closing v.
func PlanDataShardJobFixup(
	v *statemachine.View,
	sid ids.ShardID,
	metaSnap MetaJobSnapshot,
	activeLeases map[TableShardLease]ids.LeaseEpoch,
) ([]logentry.Mutation, error) {
	var muts []logentry.Mutation

	isGlobal := sid == shardmap.GlobalID
	var toKill []scannedActiveDML
	var surviving []scannedActiveDML
	if err := v.Scan(keys.ActiveDmlJob.Tag(), keys.ActiveDmlJob.End(), func(key, value []byte) error {
		tn, jid, kerr := keyspace.DecodeActiveDmlJobKey(key)
		if kerr != nil {
			return fmt.Errorf("apply pre-start fixup: shard %q: %w", sid, kerr)
		}
		rec, derr := jobfmt.DecodeJobRecord(value)
		if derr != nil {
			return fmt.Errorf("apply pre-start fixup: shard %q: decode active DML job %s: %w", sid, jid, derr)
		}
		if rec.ID != jid {
			return fmt.Errorf("apply pre-start fixup: shard %q: active DML job key %s does not match record ID %s", sid, jid, rec.ID)
		}
		switch rec.State() {
		case jobfmt.JobStateRunning, jobfmt.JobStatePaused, jobfmt.JobStateFailed:
		case jobfmt.JobStateSucceeded, jobfmt.JobStateKilled:
			return fmt.Errorf("apply pre-start fixup: shard %q: active DML job %s has unexpected state %s", sid, jid, rec.State())
		default:
			return fmt.Errorf("apply pre-start fixup: shard %q: active DML job %s has unexpected state %s", sid, jid, rec.State())
		}
		spec, ep, serr := activeDMLSpecAndEpoch(rec.Spec, tn, isGlobal)
		if serr != nil {
			return fmt.Errorf("apply pre-start fixup: shard %q: active DML job %s: %w", sid, jid, serr)
		}
		tables, terr := spec.SlotTableIDs()
		if terr != nil {
			return fmt.Errorf("apply pre-start fixup: shard %q: active DML job %s: %w", sid, jid, terr)
		}
		entry := scannedActiveDML{
			key:    bytes.Clone(key),
			tenant: tn,
			rec:    rec,
			epoch:  ep,
			tables: tables,
		}
		if shouldKillDataShardDML(tables, metaSnap) {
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
		payloadKey, err := keyspace.JobPayloadKey(entry.tenant, rec.ID)
		if err != nil {
			return nil, fmt.Errorf("apply pre-start fixup: shard %q: %w", sid, err)
		}
		cursorKey, err := keyspace.JobRowCursorKey(entry.tenant, rec.ID)
		if err != nil {
			return nil, fmt.Errorf("apply pre-start fixup: shard %q: %w", sid, err)
		}
		var termKey []byte
		if isGlobal {
			termKey = keyspace.JobKey(rec.ID)
		} else {
			termKey, err = keyspace.TenantJobKey(entry.tenant, rec.ID)
			if err != nil {
				return nil, fmt.Errorf("apply pre-start fixup: shard %q: %w", sid, err)
			}
		}
		rawCursor, hasCursor, err := v.Get(cursorKey)
		if err != nil {
			return nil, fmt.Errorf("apply pre-start fixup: shard %q: read cursor for job %s: %w", sid, rec.ID, err)
		}
		processedRows := rec.ProcessedRows
		if hasCursor {
			cur, cerr := jobfmt.DecodeJobRowCursor(rawCursor)
			if cerr != nil {
				return nil, fmt.Errorf("apply pre-start fixup: shard %q: decode row cursor for job %s: %w", sid, rec.ID, cerr)
			}
			processedRows = max(processedRows, cur.ProcessedRows)
		}
		nextRec, eff, err := jobfmt.Next(rec, jobfmt.RestoreKill{
			FinishedAt:    metaSnap.cutTime,
			ProcessedRows: opt.Some(processedRows),
		})
		if err != nil {
			return nil, fmt.Errorf("apply pre-start fixup: shard %q: active DML job %s: %w", sid, rec.ID, err)
		}
		if !eff.WriteRecord {
			return nil, fmt.Errorf("apply pre-start fixup: shard %q: active DML job %s restore kill returned no write", sid, rec.ID)
		}
		muts = append(muts,
			logentry.TableDelete{Key: entry.key},
			logentry.TableDelete{Key: payloadKey},
		)
		if hasCursor {
			muts = append(muts, logentry.TableDelete{Key: cursorKey})
		}
		encoded, err := jobfmt.EncodeJobRecord(nextRec)
		if err != nil {
			return nil, fmt.Errorf("apply pre-start fixup: shard %q: encode killed job %s: %w", sid, rec.ID, err)
		}
		muts = append(muts, logentry.TablePut{Key: termKey, Value: encoded})
	}

	// Only surviving unfinished jobs contribute to activeLeases; RUNNING and
	// FAILED transition to PAUSED (clearing failure fields via RestorePause).
	for _, entry := range surviving {
		for _, tableID := range entry.tables {
			lk := TableShardLease{TableID: tableID, ShardID: sid}
			activeLeases[lk] = max(activeLeases[lk], entry.epoch)
		}
		nextRec, eff, err := jobfmt.Next(entry.rec, jobfmt.RestorePause{})
		if err != nil {
			return nil, fmt.Errorf("apply pre-start fixup: shard %q: active DML job %s: %w", sid, entry.rec.ID, err)
		}
		if !eff.WriteRecord {
			continue
		}
		encoded, err := jobfmt.EncodeJobRecord(nextRec)
		if err != nil {
			return nil, fmt.Errorf("apply pre-start fixup: shard %q: encode paused job %s: %w", sid, entry.rec.ID, err)
		}
		muts = append(muts, logentry.TablePut{Key: entry.key, Value: encoded})
	}
	return muts, nil
}

func shouldKillDataShardDML(tables []ids.ObjectID, metaSnap MetaJobSnapshot) bool {
	for _, tid := range tables {
		if !metaSnap.liveTables[tid] || metaSnap.dmlReserved[tid] {
			return true
		}
	}
	return false
}

func activeDMLSpecAndEpoch(spec jobfmt.JobSpec, tn keyspace.Tenant, isGlobal bool) (jobfmt.DMLJobSpec, ids.LeaseEpoch, error) {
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
	case jobfmt.DMLCrossTenant, nil:
	}
	return jobfmt.DMLJobSpec{}, 0, fmt.Errorf("unsupported active DML scope %T", dml.Scope)
}

func buildQuiescedControlPut(meta *statemachine.Machine, pausedAt ids.EpochMicros) (logentry.TablePut, error) {
	v, err := meta.Views().View()
	if err != nil {
		return logentry.TablePut{}, fmt.Errorf("apply pre-start fixup: open meta view: %w", err)
	}
	state, serr := catalog.Get(v.Get).ControlState()
	cerr := v.Close()
	if err := errors.Join(serr, cerr); err != nil {
		return logentry.TablePut{}, fmt.Errorf("apply pre-start fixup: read control_state: %w", err)
	}
	if !state.BackgroundPaused {
		state.BackgroundPaused = true
		state.BackgroundPausedAtMicros = opt.Some(pausedAt)
	}
	encoded, err := catalog.EncodeControlState(state)
	if err != nil {
		return logentry.TablePut{}, fmt.Errorf("apply pre-start fixup: encode control_state: %w", err)
	}
	return logentry.TablePut{
		Key:   keyspace.ControlStateKey(),
		Value: encoded,
	}, nil
}

func reconcileMetaJobsAndLeases(
	meta *statemachine.Machine,
	metaSnap MetaJobSnapshot,
	activeLeases map[TableShardLease]ids.LeaseEpoch,
) (muts []logentry.Mutation, retErr error) {
	v, err := meta.Views().View()
	if err != nil {
		return nil, fmt.Errorf("apply pre-start fixup: open meta view for jobs: %w", err)
	}
	defer func() {
		retErr = errors.Join(retErr, v.Close())
	}()

	return PlanMetaJobFixup(v, metaSnap, activeLeases)
}

// PlanMetaJobFixup computes the Meta mutations that pause unfinished 0x06 jobs
// (updating matching 0x08 PendingDDL and DMLReservation headers), kill
// cross-tenant DML jobs referencing missing tables, and reconcile 0x29
// table_job_lease entries to activeLeases. Callers own closing v.
func PlanMetaJobFixup(
	v *statemachine.View,
	metaSnap MetaJobSnapshot,
	activeLeases map[TableShardLease]ids.LeaseEpoch,
) ([]logentry.Mutation, error) {
	var muts []logentry.Mutation

	jobs, err := scanMetaJobs(v)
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
			return nil, fmt.Errorf("apply pre-start fixup: read descriptor %d for job %s: %w", tableID, jobID, derr)
		}
		if !found {
			return nil, nil
		}
		t, ok := desc.(*catalog.Table)
		if !ok {
			return nil, fmt.Errorf("apply pre-start fixup: descriptor %d for job %s is %T, want *catalog.Table", tableID, jobID, desc)
		}
		return t, nil
	}

	for _, rec := range jobs {
		switch spec := rec.Spec.(type) {
		case jobfmt.DDLJobSpec:
			nextRec, eff, err := jobfmt.Next(rec, jobfmt.RestorePause{})
			if err != nil {
				return nil, fmt.Errorf("apply pre-start fixup: %w", err)
			}
			if !eff.WriteRecord {
				continue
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
						return nil, fmt.Errorf("apply pre-start fixup: job %s stop_seq %d disagrees with table %d pending DDL stop_seq %d", rec.ID, oldStopSeq, spec.TableID, p.DDLHeader().StopSeq)
					}
					updated, serr := catalog.SetPendingDDLPaused(tbl, rec.ID, true)
					if serr != nil {
						return nil, fmt.Errorf("apply pre-start fixup: pause pending DDL %s on table %d: %w", rec.ID, spec.TableID, serr)
					}
					updatedTables[spec.TableID] = updated
					break
				}
			}
			encoded, err := jobfmt.EncodeJobRecord(nextRec)
			if err != nil {
				return nil, fmt.Errorf("apply pre-start fixup: encode job %s: %w", rec.ID, err)
			}
			muts = append(muts, logentry.TablePut{
				Key:   keyspace.JobKey(rec.ID),
				Value: encoded,
			})

		case jobfmt.DMLJobSpec:
			tables, action, err := classifyMetaDMLJob(rec, spec, metaSnap.liveTables)
			if err != nil {
				return nil, err
			}
			var cmd jobfmt.Command
			switch action {
			case metaDMLSkip:
				continue
			case metaDMLPause:
				cmd = jobfmt.RestorePause{}
			case metaDMLKill:
				cmd = jobfmt.RestoreKill{
					FinishedAt:    metaSnap.cutTime,
					ProcessedRows: opt.None[uint64](),
				}
			}
			nextRec, eff, err := jobfmt.Next(rec, cmd)
			if err != nil {
				return nil, fmt.Errorf("apply pre-start fixup: %w", err)
			}
			if !eff.WriteRecord {
				continue
			}
			var newRes opt.Val[catalog.DMLSlotReservation]
			switch re := eff.Reservation.(type) {
			case jobfmt.ClearReservation:
				newRes = opt.None[catalog.DMLSlotReservation]()
			case jobfmt.SetReservation:
				newRes = opt.Some(catalog.DMLSlotReservation{
					JobID:   rec.ID,
					StopSeq: re.StopSeq,
					Paused:  re.Paused,
				})
			case jobfmt.NoReservationEffect:
				return nil, fmt.Errorf("apply pre-start fixup: meta DML job %s returned no reservation effect", rec.ID)
			default:
				return nil, fmt.Errorf("apply pre-start fixup: meta DML job %s returned unexpected reservation effect %T", rec.ID, eff.Reservation)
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
					return nil, fmt.Errorf("apply pre-start fixup: job %s stop_seq %d disagrees with table %d DML reservation stop_seq %d", rec.ID, oldStopSeq, tid, res.StopSeq)
				}
				cloned := tbl.Clone()
				cloned.DMLReservation = newRes
				updatedTables[tid] = cloned
			}
			if action == metaDMLKill {
				payloadKey, perr := keyspace.JobPayloadKey(keyspace.NoTenant(), rec.ID)
				if perr != nil {
					return nil, fmt.Errorf("apply pre-start fixup: %w", perr)
				}
				muts = append(muts, logentry.TableDelete{Key: payloadKey})
			}
			encoded, err := jobfmt.EncodeJobRecord(nextRec)
			if err != nil {
				return nil, fmt.Errorf("apply pre-start fixup: encode job %s: %w", rec.ID, err)
			}
			muts = append(muts, logentry.TablePut{
				Key:   keyspace.JobKey(rec.ID),
				Value: encoded,
			})

		default:
			return nil, fmt.Errorf("apply pre-start fixup: job %s has unsupported spec %T", rec.ID, rec.Spec)
		}
	}

	for _, tableID := range slices.Sorted(maps.Keys(updatedTables)) {
		encodedDesc, err := catalog.EncodeDescriptor(updatedTables[tableID])
		if err != nil {
			return nil, fmt.Errorf("apply pre-start fixup: encode descriptor %d: %w", tableID, err)
		}
		muts = append(muts, logentry.TablePut{
			Key:   keyspace.DescriptorKey(tableID),
			Value: encodedDesc,
		})
	}

	leaseMuts, err := reconcileTableJobLeases(v, activeLeases)
	if err != nil {
		return nil, err
	}
	muts = append(muts, leaseMuts...)
	return muts, nil
}

func reconcileTableJobLeases(v *statemachine.View, activeLeases map[TableShardLease]ids.LeaseEpoch) ([]logentry.Mutation, error) {
	var muts []logentry.Mutation
	seen := make(map[TableShardLease]bool, len(activeLeases))
	if err := v.Scan(keys.TableJobLease.Tag(), keys.TableJobLease.End(), func(key, value []byte) error {
		tableID, sid, kerr := keyspace.DecodeTableJobLeaseKey(key)
		if kerr != nil {
			return fmt.Errorf("apply pre-start fixup: %w", kerr)
		}
		curEpoch, verr := keyspace.DecodeTableJobLeaseEpoch(value)
		if verr != nil {
			return fmt.Errorf("apply pre-start fixup: %w", verr)
		}
		lk := TableShardLease{TableID: tableID, ShardID: sid}
		wantEpoch, ok := activeLeases[lk]
		if !ok {
			muts = append(muts, logentry.TableDelete{Key: bytes.Clone(key)})
			return nil
		}
		seen[lk] = true
		if curEpoch != wantEpoch {
			encoded, eerr := keyspace.EncodeTableJobLeaseEpoch(wantEpoch)
			if eerr != nil {
				return fmt.Errorf("apply pre-start fixup: %w", eerr)
			}
			muts = append(muts, logentry.TablePut{Key: bytes.Clone(key), Value: encoded})
		}
		return nil
	}); err != nil {
		return nil, err
	}

	keysToInsert := slices.SortedFunc(maps.Keys(activeLeases), func(a, b TableShardLease) int {
		if c := cmp.Compare(a.TableID, b.TableID); c != 0 {
			return c
		}
		return shardmap.CompareDataShardIDs(a.ShardID, b.ShardID)
	})
	for _, lk := range keysToInsert {
		if seen[lk] {
			continue
		}
		encoded, err := keyspace.EncodeTableJobLeaseEpoch(activeLeases[lk])
		if err != nil {
			return nil, fmt.Errorf("apply pre-start fixup: %w", err)
		}
		muts = append(muts, logentry.TablePut{
			Key:   keyspace.TableJobLeaseKey(lk.TableID, lk.ShardID),
			Value: encoded,
		})
	}
	return muts, nil
}

func sortCanonicalShards(in []ids.ShardID) []ids.ShardID {
	var hasMeta, hasGlobal bool
	tenants := make([]ids.ShardID, 0, len(in))
	seen := make(map[ids.ShardID]bool, len(in))
	for _, id := range in {
		if seen[id] {
			continue
		}
		seen[id] = true
		switch id {
		case shardmap.MetaID:
			hasMeta = true
		case shardmap.GlobalID:
			hasGlobal = true
		default:
			tenants = append(tenants, id)
		}
	}
	slices.SortFunc(tenants, shardmap.CompareDataShardIDs)
	out := make([]ids.ShardID, 0, len(seen))
	if hasMeta {
		out = append(out, shardmap.MetaID)
	}
	if hasGlobal {
		out = append(out, shardmap.GlobalID)
	}
	return append(out, tenants...)
}
