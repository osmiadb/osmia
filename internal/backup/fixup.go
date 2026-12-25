package backup

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"path/filepath"
	"slices"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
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
type FixupMode interface {
	fixupMode()
}

// FixupRestore updates Meta's database_id (0x24), pauses every RUNNING job
// record (0x06) with StopSeq incremented while preserving timestamps and
// leaving PAUSED and terminal jobs byte-identical, and updates matching
// Table.PendingDDL descriptors (0x08) on Meta. It keeps control_state and
// authentication credentials untouched and applies zero Data Shard mutations.
type FixupRestore struct{}

// FixupRestoreQuiesced updates Meta's database_id (0x24), sets
// background_paused = true on Meta's control_state (0x23), pauses every
// RUNNING job record (0x06) with StopSeq incremented while preserving
// timestamps and leaving PAUSED and terminal jobs byte-identical, and updates
// matching Table.PendingDDL descriptors (0x08) on Meta. It keeps
// authentication credentials untouched and applies zero Data Shard mutations.
type FixupRestoreQuiesced struct {
	PausedAt ids.EpochMicros
}

// FixupClone updates Meta's database_id (0x24), sets background_paused = true
// on Meta's control_state (0x23), pauses every RUNNING job record (0x06) with
// StopSeq incremented while preserving timestamps and leaving PAUSED and
// terminal jobs byte-identical, updates matching Table.PendingDDL descriptors
// (0x08) on Meta, and range-deletes static tokens (0x0f), external JWT issuers
// (0x10), and token hashes (0x11) on Meta, Global, and every tenant shard while
// preserving roles (0x0d) and grants (0x0e).
type FixupClone struct {
	PausedAt ids.EpochMicros
}

func (FixupRestore) fixupMode()         {}
func (FixupRestoreQuiesced) fixupMode() {}
func (FixupClone) fixupMode()           {}

// ApplyPreStartFixup applies mode to the replayed State Machines under
// stagingDir, checkpoints mutated State Machines, omits node-local auxiliary
// state (ref_kv, uptime, token-usage), collects each shard's post-fixup
// AppliedLSN, and seeds stagingDir/wal via commitlog.Seed.
func ApplyPreStartFixup(
	fsys vfs.FS,
	stagingDir string,
	shardIDs []ids.ShardID,
	newDBID ids.DatabaseID,
	mode FixupMode,
	clk clock.Clock,
) (seedLSNs []commitlog.SeedShard, retErr error) {
	if fsys == nil {
		return nil, errors.New("apply pre-start fixup: filesystem is nil")
	}
	if stagingDir == "" {
		return nil, errors.New("apply pre-start fixup: staging directory is empty")
	}
	if newDBID == (ids.DatabaseID{}) {
		return nil, errors.New("apply pre-start fixup: new database ID is zero")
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
		pauseAt   opt.Val[ids.EpochMicros]
		clearAuth bool
	)
	switch m := mode.(type) {
	case FixupRestore:
	case FixupRestoreQuiesced:
		pauseAt = opt.Some(m.PausedAt)
	case FixupClone:
		pauseAt = opt.Some(m.PausedAt)
		clearAuth = true
	default:
		return nil, fmt.Errorf("apply pre-start fixup: unknown mode %T", mode)
	}

	ex := background.New(background.Options{Clock: clk, Stepped: true})
	defer func() {
		retErr = errors.Join(retErr, ex.Close())
	}()

	ordered := sortCanonicalShards(shardIDs)
	seedLSNs = make([]commitlog.SeedShard, 0, len(ordered))
	for _, sid := range ordered {
		isMeta := sid == shardmap.MetaID
		shardDir := filepath.Join(stagingDir, shardsDirName, string(sid))
		m, err := statemachine.Open(fsys, shardDir, statemachine.Options{
			CatalogOnly: isMeta,
			Tables:      kv.Options{Clock: clk, Executor: ex},
		})
		if err != nil {
			return nil, fmt.Errorf("apply pre-start fixup: open shard %q: %w", sid, err)
		}
		var muts []logentry.Mutation
		var catVer logentry.LSN
		if isMeta {
			rawID := newDBID.Bytes()
			muts = append(muts, logentry.TablePut{
				Key:   keyspace.DatabaseIdKey(),
				Value: rawID[:],
			})
			if pat, ok := pauseAt.Get(); ok {
				ctrlMut, err := buildQuiescedControlPut(m, pat)
				if err != nil {
					return nil, errors.Join(err, m.Close())
				}
				muts = append(muts, ctrlMut)
			}
			if clearAuth {
				muts = append(muts, authClearMutations()...)
			}
			jobMuts, err := pauseRunningJobs(m)
			if err != nil {
				return nil, errors.Join(err, m.Close())
			}
			muts = append(muts, jobMuts...)
		} else {
			catVer = m.CatalogVersion()
			if clearAuth {
				muts = append(muts, authClearMutations()...)
			}
		}
		if len(muts) > 0 {
			nextLSN := m.AppliedLSN() + 1
			entry := logentry.Entry{
				LSN:            nextLSN,
				LeaderTime:     m.LeaderTime(),
				CatalogVersion: catVer,
				Mutations:      muts,
			}
			encoded, err := logentry.EncodeEntry(entry)
			if err != nil {
				return nil, errors.Join(fmt.Errorf("apply pre-start fixup: encode entry for shard %q at LSN %d: %w", sid, nextLSN, err), m.Close())
			}
			if err := m.Apply(nextLSN, encoded); err != nil {
				return nil, errors.Join(fmt.Errorf("apply pre-start fixup: apply entry for shard %q at LSN %d: %w", sid, nextLSN, err), m.Close())
			}
			if err := m.Checkpoint(); err != nil {
				return nil, errors.Join(fmt.Errorf("apply pre-start fixup: checkpoint shard %q: %w", sid, err), m.Close())
			}
		}
		// Seed with the post-fixup AppliedLSN so boot's checkWALEnd matches.
		seedLSNs = append(seedLSNs, commitlog.SeedShard{
			ShardID:    sid,
			AppliedLSN: m.AppliedLSN(),
		})
		if err := m.Close(); err != nil {
			return nil, fmt.Errorf("apply pre-start fixup: close shard %q: %w", sid, err)
		}
	}

	walDir := filepath.Join(stagingDir, walDirName)
	if err := commitlog.Seed(fsys, walDir, seedLSNs); err != nil {
		return nil, fmt.Errorf("apply pre-start fixup: seed commit log: %w", err)
	}
	return seedLSNs, nil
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

func pauseRunningJobs(meta *statemachine.Machine) (muts []logentry.Mutation, retErr error) {
	v, err := meta.Views().View()
	if err != nil {
		return nil, fmt.Errorf("apply pre-start fixup: open meta view for jobs: %w", err)
	}
	defer func() {
		retErr = errors.Join(retErr, v.Close())
	}()

	var running []jobfmt.JobRecord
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
		if rec.State() != jobfmt.JobStateRunning {
			return nil
		}
		running = append(running, rec)
		return nil
	}); err != nil {
		return nil, err
	}
	if len(running) == 0 {
		return nil, nil
	}

	pendingTables := make(map[ids.ObjectID]*catalog.Table)
	muts = make([]logentry.Mutation, 0, len(running))
	for _, rec := range running {
		if rec.StopSeq == math.MaxUint64 {
			return nil, fmt.Errorf("apply pre-start fixup: job %s stop_seq exhausted", rec.ID)
		}
		oldStopSeq := rec.StopSeq
		if spec, isDDL := rec.Spec.(jobfmt.DDLJobSpec); isDDL {
			tbl, cached := pendingTables[spec.TableID]
			if !cached {
				desc, found, derr := catalog.Get(v.Get).Descriptor(spec.TableID)
				if derr != nil {
					return nil, fmt.Errorf("apply pre-start fixup: read descriptor %d for job %s: %w", spec.TableID, rec.ID, derr)
				}
				if found {
					t, ok := desc.(*catalog.Table)
					if !ok {
						return nil, fmt.Errorf("apply pre-start fixup: descriptor %d for job %s is %T, want *catalog.Table", spec.TableID, rec.ID, desc)
					}
					tbl = t
				}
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
					pendingTables[spec.TableID] = updated
					break
				}
			}
		}
		rec.StopSeq = oldStopSeq + 1
		rec.Status = jobfmt.StatusPaused{}
		encoded, err := jobfmt.EncodeJobRecord(rec)
		if err != nil {
			return nil, fmt.Errorf("apply pre-start fixup: encode job %s: %w", rec.ID, err)
		}
		muts = append(muts, logentry.TablePut{
			Key:   keyspace.JobKey(rec.ID),
			Value: encoded,
		})
	}
	for _, tableID := range slices.Sorted(maps.Keys(pendingTables)) {
		encodedDesc, err := catalog.EncodeDescriptor(pendingTables[tableID])
		if err != nil {
			return nil, fmt.Errorf("apply pre-start fixup: encode descriptor %d: %w", tableID, err)
		}
		muts = append(muts, logentry.TablePut{
			Key:   keyspace.DescriptorKey(tableID),
			Value: encodedDesc,
		})
	}
	return muts, nil
}

// authClearMutations removes static tokens (0x0f), JWT issuers (0x10), and
// token hashes (0x11) while keeping roles (0x0d) and grants (0x0e).
func authClearMutations() []logentry.Mutation {
	tokenSpan := catalog.TokenSpan()
	issuerSpan := catalog.IssuerSpan()
	hashSpan := catalog.TokenHashSpan()
	return []logentry.Mutation{
		logentry.TableDeleteRange{Lower: tokenSpan.Start, Upper: tokenSpan.End},
		logentry.TableDeleteRange{Lower: issuerSpan.Start, Upper: issuerSpan.End},
		logentry.TableDeleteRange{Lower: hashSpan.Start, Upper: hashSpan.End},
	}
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
