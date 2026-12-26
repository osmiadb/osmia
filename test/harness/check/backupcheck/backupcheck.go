// Package backupcheck independently verifies OP-2 (restored state equals the
// committed prefix up to the cut time plus the enumerated FixupMode mutations,
// with post-fixup CommitLog seeding and omitted node-local auxiliary state) and
// EV-11 Outbox causal inclusion across equal timestamps and HLC skew.
//
// Invariants:
//   - backupcheck imports neither internal/backup nor any live-server package;
//     it decodes backup objects solely via internal/format/backupfmt and
//     replays entries independently in fresh statemachine.Machine instances.
//   - KV, Columnar .cpart, and Stream live events are compared across every
//     shard with both exact key-by-key diffs and 2 KiB SHAKE128 LtHash digests.
//   - Restored directories are copied into vfs.Mem before inspection so the
//     caller's directory is never mutated.
package backupcheck

import (
	"bytes"
	"crypto/sha256"
	"crypto/sha3"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"math"
	"path/filepath"
	"slices"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/storage/stream"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// Scene names owned exclusively by backupcheck so root test/harness/check adds
// zero mutable package variables.
const (
	SceneRestoreExactCut        = "restore_exact_cut"
	SceneRestoreQuiesced        = "restore_quiesced"
	SceneRestoreClone           = "restore_clone"
	SceneRestoreOver64Shards    = "restore_over_64_shards"
	SceneRestoreOutboxCausal    = "restore_outbox_causal"
	SceneRestorePITR            = "restore_pitr"
	SceneRestoreRefLSNAndOutbox = "restore_ref_lsn_and_outbox"
)

// SceneNames lists the OP-2 restore scenes tracked by backupcheck.
var SceneNames = []string{
	SceneRestoreExactCut,
	SceneRestoreQuiesced,
	SceneRestoreClone,
	SceneRestoreOver64Shards,
	SceneRestoreOutboxCausal,
	SceneRestorePITR,
	SceneRestoreRefLSNAndOutbox,
}

// CompletionSceneNames lists the backupcheck scenes guaranteed by the
// completion destination-fault runs.
var CompletionSceneNames = []string{
	SceneRestorePITR,
	SceneRestoreRefLSNAndOutbox,
}

// FixupMode is the oracle's independent sealed representation of pre-start
// identity, quiesce, and auth-clearing mutations.
type FixupMode interface {
	backupCheckFixup()
}

// ModeRestore expects Meta's database_id (0x24) rewritten, every RUNNING job
// record (0x06) paused with StopSeq incremented and timestamps preserved
// (leaving PAUSED and terminal jobs byte-identical), and matching
// Table.PendingDDL descriptors (0x08) synchronized on Meta.
type ModeRestore struct{}

// ModeRestoreQuiesced expects Meta's database_id (0x24) rewritten,
// background_paused = true persisted on Meta's control_state (0x23), every
// RUNNING job record (0x06) paused with StopSeq incremented and timestamps
// preserved, and matching Table.PendingDDL descriptors (0x08) synchronized on
// Meta.
type ModeRestoreQuiesced struct {
	PausedAt ids.EpochMicros
}

// ModeClone expects Meta's database_id (0x24) rewritten, background_paused =
// true persisted on Meta's control_state (0x23), 0x0f/0x10/0x11 range-deleted
// across Meta, Global, and all tenant shards, every RUNNING job record (0x06)
// paused with StopSeq incremented and timestamps preserved, and matching
// Table.PendingDDL descriptors (0x08) synchronized on Meta.
type ModeClone struct {
	PausedAt ids.EpochMicros
}

func (ModeRestore) backupCheckFixup()         {}
func (ModeRestoreQuiesced) backupCheckFixup() {}
func (ModeClone) backupCheckFixup()           {}

const ltLanes = 1024

// LtHash is a 2 KiB SHAKE128 lattice hash matching node.LtHash.
type LtHash [ltLanes]uint16

func ltItem(b []byte) LtHash {
	out := sha3.SumSHAKE128(b, 2*ltLanes)
	var h LtHash
	for i := range h {
		h[i] = binary.LittleEndian.Uint16(out[2*i:])
	}
	return h
}

// AddItem adds b to h.
func (h *LtHash) AddItem(b []byte) { h.Add(ltItem(b)) }

// Add combines o into h lane by lane modulo 2^16.
func (h *LtHash) Add(o LtHash) {
	for i := range h {
		h[i] += o[i]
	}
}

// Sub removes o from h lane by lane modulo 2^16.
func (h *LtHash) Sub(o LtHash) {
	for i := range h {
		h[i] -= o[i]
	}
}

// Sum returns the SHA-256 digest of h.
func (h LtHash) Sum() [sha256.Size]byte {
	var b [2 * ltLanes]byte
	for i, l := range h {
		binary.LittleEndian.PutUint16(b[2*i:], l)
	}
	return sha256.Sum256(b[:])
}

// Input configures one independent OP-2 / EV-11 verification pass.
type Input struct {
	ArchiveObjects map[string][]byte
	RestoredFS     vfs.FS
	RestoredDir    string
	Target         opt.Val[backupfmt.UnixNanos]
	NewDBID        ids.DatabaseID
	Mode           FixupMode
	Prefix         opt.Val[history.BackupPrefix]
	Layout         sqlmodel.TenantLayout
	Findings       *checkcore.Findings
}

func openInspectMachine(fsys vfs.FS, dir string, catalogOnly bool) (*statemachine.Machine, error) {
	return statemachine.Open(fsys, dir, statemachine.Options{
		CatalogOnly: catalogOnly,
		Tables:      kv.Options{Clock: clock.Real{}, Timeline: kv.InspectMode{}},
		Streams:     stream.Options{Timeline: stream.InspectMode{}},
	})
}

// CheckRestore independently replays the archive prefix up to in.Target,
// applies in.Mode, compares KV/Columnar/Stream state and LtHash digests across
// every shard, checks post-fixup CommitLog seeding and omitted auxiliary files,
// and validates EV-11 Outbox 0x1f-0x22 causal inclusion across equal timestamps
// and HLC skew.
func CheckRestore(in Input) (retErr error) {
	if in.Findings == nil {
		return errors.New("backupcheck: Findings is nil")
	}
	if in.RestoredFS == nil {
		return errors.New("backupcheck: RestoredFS is nil")
	}
	if in.Mode == nil {
		return errors.New("backupcheck: Mode is nil")
	}
	beforeViolations := len(in.Findings.Violations())
	arch, err := parseArchive(in.ArchiveObjects)
	if err != nil {
		in.Findings.AddViolation("OP-2", "parse backup archive: %v", err)
		return nil
	}
	tMin, tSafe, smHistory, err := computeWindow(arch)
	if err != nil {
		in.Findings.AddViolation("OP-2", "compute restore window: %v", err)
		return nil
	}
	cutTime := tSafe
	if req, ok := in.Target.Get(); ok {
		if req < tMin || req >= tSafe {
			in.Findings.AddViolation("OP-2", "target %d outside [%d, %d)", req, tMin, tSafe)
			return nil
		}
		cutTime = req
	}

	for _, name := range []string{"ref_kv", "uptime", "token-usage"} {
		if _, err := in.RestoredFS.Stat(filepath.Join(in.RestoredDir, name)); err == nil {
			in.Findings.AddViolation("OP-2", "restored directory contains forbidden auxiliary entry %q", name)
		} else if !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("backupcheck: stat %s: %w", name, err)
		}
	}

	smAtCut := shardMapAt(smHistory, cutTime)
	refMem := vfs.NewMem()
	refMachines := map[ids.ShardID]*statemachine.Machine{}
	causal := newCausalLog()
	defer func() {
		for _, sid := range slices.Sorted(maps.Keys(refMachines)) {
			retErr = errors.Join(retErr, refMachines[sid].Close())
		}
	}()

	// Seed causalLog from base checkpoints before scanning WALs so emits,
	// deliveries, and acknowledgments compacted prior to the retained WAL tail
	// remain visible to EV-11 checks.
	for _, sid := range slices.Sorted(maps.Keys(arch.bases)) {
		for i, base := range arch.bases[sid] {
			bdir := filepath.Join("causal", string(sid), fmt.Sprintf("b%d", i))
			bm, err := openBaseMachine(refMem, arch, sid, base, bdir)
			if err != nil {
				in.Findings.AddViolation("OP-2", "open base checkpoint for shard %q: %v", sid, err)
				return nil
			}
			rerr := recordCausalBase(causal, bm, base.manifest.CutTime)
			cerr := bm.Close()
			if err := errors.Join(rerr, cerr); err != nil {
				in.Findings.AddViolation("OP-2", "seed causal log from shard %q base: %v", sid, err)
				return nil
			}
		}
	}

	// Scan the full archived WAL timeline before prefix replay so EV-11 can
	// detect orphan inbox_dedup/retired_dedup/outbox_payload entries whose
	// emission committed after cutTime and validate strict T1 < T3 < T4 order.
	for _, sid := range slices.Sorted(maps.Keys(arch.wals)) {
		for _, sp := range arch.wals[sid] {
			frames, err := decodeWAL(sp.data)
			if err != nil {
				in.Findings.AddViolation("OP-2", "decode shard %q WAL %s: %v", sid, sp.key, err)
				return nil
			}
			for _, fr := range frames {
				if err := recordCausalEntry(causal, fr.meta.LSN, fr.meta.Time, fr.entry); err != nil {
					in.Findings.AddViolation("OP-2", "record causal entry shard %q LSN %d: %v", sid, fr.meta.LSN, err)
					return nil
				}
			}
		}
	}

	var maxRefLSN, maxCatVer logentry.LSN
	var maxEpoch ids.ShardMapEpoch

	replayShard := func(sid ids.ShardID, stop func(*statemachine.Machine, decodedFrame) (bool, error)) (*statemachine.Machine, error) {
		base, err := selectBase(arch, sid, cutTime)
		if err != nil {
			return nil, err
		}
		sdir := filepath.Join("ref", "shards", string(sid))
		m, err := openBaseMachine(refMem, arch, sid, base, sdir)
		if err != nil {
			return nil, err
		}
		maxCatVer = max(maxCatVer, logentry.LSN(base.manifest.CatalogVersion))
		maxEpoch = max(maxEpoch, base.manifest.ShardMapEpoch)
		nextLSN := base.manifest.CheckpointLSN + 1
		for _, sp := range arch.wals[sid] {
			if sp.last < nextLSN {
				continue
			}
			frames, err := decodeWAL(sp.data)
			if err != nil {
				return nil, errors.Join(err, m.Close())
			}
			for _, fr := range frames {
				if fr.meta.LSN < nextLSN {
					continue
				}
				if fr.meta.LSN != nextLSN {
					return nil, errors.Join(fmt.Errorf("shard %q WAL gap: got LSN %d, want %d", sid, fr.meta.LSN, nextLSN), m.Close())
				}
				shouldStop, serr := stop(m, fr)
				if serr != nil {
					return nil, errors.Join(serr, m.Close())
				}
				if shouldStop {
					return m, nil
				}
				if err := m.Apply(fr.meta.LSN, fr.entry); err != nil {
					return nil, errors.Join(err, m.Close())
				}
				if sid != shardmap.MetaID {
					maxCatVer = max(maxCatVer, logentry.LSN(fr.meta.CatalogVersion))
					maxEpoch = max(maxEpoch, fr.meta.ShardMapEpoch)
					if ref, ok := fr.meta.RefLSN.Get(); ok {
						maxRefLSN = max(maxRefLSN, ref)
					}
				}
				nextLSN++
			}
		}
		return m, nil
	}

	replayed := map[ids.ShardID]bool{}
	for _, sid := range smAtCut.ActiveTenantShards() {
		m, err := replayShard(sid, func(_ *statemachine.Machine, fr decodedFrame) (bool, error) {
			return fr.meta.Time > cutTime, nil
		})
		if err != nil {
			in.Findings.AddViolation("OP-2", "replay tenant shard %q: %v", sid, err)
			return nil
		}
		refMachines[sid] = m
		replayed[sid] = true
	}
	gm, err := replayShard(shardmap.GlobalID, func(m *statemachine.Machine, fr decodedFrame) (bool, error) {
		return fr.meta.Time > cutTime && m.AppliedLSN() >= maxRefLSN, nil
	})
	if err != nil {
		in.Findings.AddViolation("OP-2", "replay global shard: %v", err)
		return nil
	}
	refMachines[shardmap.GlobalID] = gm

	mm, err := replayShard(shardmap.MetaID, func(m *statemachine.Machine, fr decodedFrame) (bool, error) {
		if fr.meta.Time <= cutTime {
			return false, nil
		}
		epoch, err := readMetaShardMapEpoch(m)
		if err != nil {
			return false, err
		}
		return m.CatalogVersion() >= maxCatVer && epoch >= maxEpoch, nil
	})
	if err != nil {
		in.Findings.AddViolation("OP-2", "replay meta shard: %v", err)
		return nil
	}
	refMachines[shardmap.MetaID] = mm

	preFixupSMBytes, hasPreSM, err := readKey(mm, keyspace.ShardMapKey())
	if err != nil || !hasPreSM {
		in.Findings.AddViolation("OP-2", "reference meta missing shard_map (err=%v)", err)
		return nil
	}
	finalSM, err := shardmap.Unmarshal(preFixupSMBytes)
	if err != nil {
		in.Findings.AddViolation("OP-2", "reference meta shard_map invalid: %v", err)
		return nil
	}
	finalTenants := finalSM.ActiveTenantShards()
	finalShards := make([]ids.ShardID, 0, 2+len(finalTenants))
	finalShards = append(finalShards, shardmap.MetaID, shardmap.GlobalID)
	finalShards = append(finalShards, finalTenants...)
	for _, sid := range finalTenants {
		if replayed[sid] {
			continue
		}
		m, err := replayShard(sid, func(_ *statemachine.Machine, fr decodedFrame) (bool, error) {
			return fr.meta.Time > cutTime, nil
		})
		if err != nil {
			in.Findings.AddViolation("OP-2", "replay added tenant shard %q: %v", sid, err)
			return nil
		}
		refMachines[sid] = m
	}

	if err := applyModelFixup(refMachines, finalShards, in.NewDBID, in.Mode); err != nil {
		in.Findings.AddViolation("OP-2", "apply independent fixup model: %v", err)
		return nil
	}

	restoredShardsDir := filepath.Join(in.RestoredDir, "shards")
	dirEntries, err := in.RestoredFS.List(restoredShardsDir)
	if err != nil {
		in.Findings.AddViolation("OP-2", "list restored shards dir: %v", err)
		return nil
	}
	wantSet := make(map[ids.ShardID]bool, len(finalShards))
	for _, sid := range finalShards {
		wantSet[sid] = true
	}
	gotSet := make(map[ids.ShardID]bool, len(dirEntries))
	for _, name := range dirEntries {
		sid := ids.ShardID(name)
		gotSet[sid] = true
		if !wantSet[sid] {
			in.Findings.AddViolation("OP-2", "restored directory has unexpected shard %q", sid)
		}
	}
	for _, sid := range finalShards {
		if !gotSet[sid] {
			in.Findings.AddViolation("OP-2", "restored directory is missing shard %q", sid)
		}
	}

	restoredMem := vfs.NewMem()
	wantSeed := make(map[ids.ShardID]logentry.LSN, len(finalShards))
	restoredOutbox := newRestoredOutboxState()

	prefix, hasPrefix := in.Prefix.Get()
	var preSend *preSendVerifier
	if hasPrefix {
		preSend = newPreSendVerifier(in.Layout, opt.Some(cutTime))
		archMachines := make([]*statemachine.Machine, 0, len(finalShards))
		var archEntries []PreSendEntry
		for _, sid := range finalShards {
			archMachines = append(archMachines, refMachines[sid])
			for _, sp := range arch.wals[sid] {
				frames, derr := decodeWAL(sp.data)
				if derr != nil {
					in.Findings.AddViolation("OP-2", "decode shard %q WAL %s for pre-send check: %v", sid, sp.key, derr)
					return nil
				}
				for _, fr := range frames {
					if fr.meta.Time > cutTime {
						continue
					}
					ent, eerr := logentry.DecodeEntry(fr.meta.LSN, fr.entry)
					if eerr != nil {
						in.Findings.AddViolation("OP-2", "decode shard %q LSN %d for pre-send check: %v", sid, fr.meta.LSN, eerr)
						return nil
					}
					archEntries = append(archEntries, PreSendEntry{Shard: sid, Time: fr.meta.Time, Entry: ent})
				}
			}
		}
		catErr, obsErr := preSend.ingestArchive([]*statemachine.Machine{refMachines[shardmap.MetaID]}, archMachines, archEntries)
		if catErr != nil {
			in.Findings.AddViolation("OP-2", "scan reference meta catalog for pre-send check: %v", catErr)
			return nil
		}
		if obsErr != nil {
			in.Findings.AddViolation("OP-2", "scan reference archive for pre-send check: %v", obsErr)
			return nil
		}
	}

	for _, sid := range finalShards {
		if !gotSet[sid] {
			continue
		}
		src := filepath.Join(restoredShardsDir, string(sid))
		dst := filepath.Join("restored", "shards", string(sid))
		if err := copyDirToMem(in.RestoredFS, src, restoredMem, dst); err != nil {
			return fmt.Errorf("backupcheck: copy shard %q to mem: %w", sid, err)
		}
		gotM, err := openInspectMachine(restoredMem, dst, sid == shardmap.MetaID)
		if err != nil {
			in.Findings.AddViolation("OP-2", "open restored shard %q: %v", sid, err)
			continue
		}
		compareShard(in.Findings, sid, refMachines[sid], gotM, restoredMem, dst)
		if sid == shardmap.MetaID {
			gotSM, found, gerr := readKey(gotM, keyspace.ShardMapKey())
			if gerr != nil || !found || !bytes.Equal(gotSM, preFixupSMBytes) {
				in.Findings.AddViolation("OP-2", "meta shard_map changed during fixup (found=%v err=%v)", found, gerr)
			}
		}
		wantSeed[sid] = gotM.AppliedLSN()
		if err := collectRestoredOutboxState(gotM, restoredOutbox); err != nil {
			in.Findings.AddViolation("EV-11", "scan restored outbox state on shard %q: %v", sid, err)
		}
		if preSend != nil {
			if err := preSend.ingestRestored(gotM); err != nil {
				in.Findings.AddViolation("OP-2", "scan restored shard %q for pre-send check: %v", sid, err)
			}
		}
		if cerr := gotM.Close(); cerr != nil {
			return fmt.Errorf("backupcheck: close restored shard %q: %w", sid, cerr)
		}
	}
	if preSend != nil {
		preSend.verify(prefix, in.Findings)
	}

	if err := checkSeededWAL(in.Findings, in.RestoredFS, in.RestoredDir, restoredMem, finalShards, wantSeed); err != nil {
		return err
	}

	sawOutbox := checkOutboxCausality(in.Findings, cutTime, causal, restoredOutbox)
	if in.Target.IsSome() {
		in.Findings.RecordScene(SceneRestoreExactCut, 1)
	}
	switch in.Mode.(type) {
	case ModeRestore:
	case ModeRestoreQuiesced:
		in.Findings.RecordScene(SceneRestoreQuiesced, 1)
	case ModeClone:
		in.Findings.RecordScene(SceneRestoreClone, 1)
	}
	if len(finalTenants) > 64 {
		in.Findings.RecordScene(SceneRestoreOver64Shards, 1)
	}
	if sawOutbox {
		in.Findings.RecordScene(SceneRestoreOutboxCausal, 1)
	}
	if len(in.Findings.Violations()) == beforeViolations {
		if in.Target.IsSome() {
			in.Findings.RecordScene(SceneRestorePITR, 1)
		}
		if maxRefLSN > 0 && sawOutbox {
			in.Findings.RecordScene(SceneRestoreRefLSNAndOutbox, 1)
		}
	}
	return nil
}

func checkSeededWAL(
	f *checkcore.Findings,
	restoredFS vfs.FS,
	restoredDir string,
	restoredMem *vfs.Mem,
	finalShards []ids.ShardID,
	wantSeed map[ids.ShardID]logentry.LSN,
) (retErr error) {
	walMemDst := filepath.Join("restored", "wal")
	if err := copyDirToMem(restoredFS, filepath.Join(restoredDir, "wal"), restoredMem, walMemDst); err != nil {
		f.AddViolation("OP-2", "copy restored wal: %v", err)
		return nil
	}
	cl, err := commitlog.Open(restoredMem, walMemDst, commitlog.Options{Clock: clock.Real{}, Gate: gate.New(gate.Config{})})
	if err != nil {
		f.AddViolation("OP-2", "open seeded commitlog: %v", err)
		return nil
	}
	defer func() {
		retErr = errors.Join(retErr, cl.Close())
	}()
	for _, sid := range finalShards {
		sl, serr := cl.Shard(sid)
		if serr != nil {
			f.AddViolation("OP-2", "seeded commitlog missing shard %q: %v", sid, serr)
			continue
		}
		if got := sl.CommittedLSN(); got != wantSeed[sid] {
			f.AddViolation("OP-2", "seeded commitlog shard %q CommittedLSN=%d, want post-fixup AppliedLSN=%d", sid, got, wantSeed[sid])
		}
		if ls, _ := sl.LeaderState(); ls.ReadyLSN != wantSeed[sid] {
			f.AddViolation("OP-2", "seeded commitlog shard %q ReadyLSN=%d, want post-fixup AppliedLSN=%d", sid, ls.ReadyLSN, wantSeed[sid])
		}
		if cerr := sl.Close(); cerr != nil {
			return fmt.Errorf("backupcheck: close shard log %q: %w", sid, cerr)
		}
	}
	return nil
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
	for _, sid := range shardIDs {
		m := machines[sid]
		isMeta := sid == shardmap.MetaID
		var muts []logentry.Mutation
		var catVer logentry.LSN
		if isMeta {
			raw := newDBID.Bytes()
			muts = append(muts, logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: raw[:]})
			if pat, ok := pauseAt.Get(); ok {
				prev, found, err := readKey(m, keyspace.ControlStateKey())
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
				muts = append(muts, logentry.TablePut{Key: keyspace.ControlStateKey(), Value: enc})
			}
			if clearAuth {
				muts = append(muts, cloneAuthClear()...)
			}
			jobMuts, err := pauseModelRunningJobs(m)
			if err != nil {
				return err
			}
			muts = append(muts, jobMuts...)
		} else {
			catVer = m.CatalogVersion()
			if clearAuth {
				muts = append(muts, cloneAuthClear()...)
			}
		}
		if len(muts) == 0 {
			continue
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
		if err := m.Apply(nextLSN, rawEntry); err != nil {
			return err
		}
	}
	return nil
}

func pauseModelRunningJobs(meta *statemachine.Machine) (muts []logentry.Mutation, retErr error) {
	v, err := meta.Views().View()
	if err != nil {
		return nil, err
	}
	defer func() {
		retErr = errors.Join(retErr, v.Close())
	}()

	var running []jobfmt.JobRecord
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
			return nil, fmt.Errorf("job %s stop_seq exhausted", rec.ID)
		}
		oldStopSeq := rec.StopSeq
		if spec, isDDL := rec.Spec.(jobfmt.DDLJobSpec); isDDL {
			tbl, cached := pendingTables[spec.TableID]
			if !cached {
				desc, found, derr := catalog.Get(v.Get).Descriptor(spec.TableID)
				if derr != nil {
					return nil, fmt.Errorf("read descriptor %d for job %s: %w", spec.TableID, rec.ID, derr)
				}
				if found {
					t, ok := desc.(*catalog.Table)
					if !ok {
						return nil, fmt.Errorf("descriptor %d for job %s is %T, want *catalog.Table", spec.TableID, rec.ID, desc)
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
						return nil, fmt.Errorf("job %s stop_seq %d disagrees with table %d pending DDL stop_seq %d", rec.ID, oldStopSeq, spec.TableID, p.DDLHeader().StopSeq)
					}
					updated, serr := catalog.SetPendingDDLPaused(tbl, rec.ID, true)
					if serr != nil {
						return nil, fmt.Errorf("pause pending DDL %s on table %d: %w", rec.ID, spec.TableID, serr)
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
			return nil, fmt.Errorf("encode job %s: %w", rec.ID, err)
		}
		muts = append(muts, logentry.TablePut{
			Key:   keyspace.JobKey(rec.ID),
			Value: encoded,
		})
	}
	for _, tableID := range slices.Sorted(maps.Keys(pendingTables)) {
		encodedDesc, err := catalog.EncodeDescriptor(pendingTables[tableID])
		if err != nil {
			return nil, fmt.Errorf("encode descriptor %d: %w", tableID, err)
		}
		muts = append(muts, logentry.TablePut{
			Key:   keyspace.DescriptorKey(tableID),
			Value: encodedDesc,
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

func compareShard(f *checkcore.Findings, sid ids.ShardID, wantM, gotM *statemachine.Machine, gotFS vfs.FS, gotDir string) {
	if gotM.AppliedLSN() != wantM.AppliedLSN() {
		f.AddViolation("OP-2", "shard %q AppliedLSN=%d, want %d", sid, gotM.AppliedLSN(), wantM.AppliedLSN())
	}
	if gotM.CatalogVersion() != wantM.CatalogVersion() {
		f.AddViolation("OP-2", "shard %q CatalogVersion=%d, want %d", sid, gotM.CatalogVersion(), wantM.CatalogVersion())
	}
	wantKV, wantHash, err := snapshotKV(wantM)
	if err != nil {
		f.AddViolation("OP-2", "shard %q scan reference KV: %v", sid, err)
		return
	}
	gotKV, gotHash, err := snapshotKV(gotM)
	if err != nil {
		f.AddViolation("OP-2", "shard %q scan restored KV: %v", sid, err)
		return
	}
	if wantHash != gotHash {
		f.AddViolation("OP-2", "shard %q KV LtHash mismatch: got %x, want %x", sid, gotHash.Sum(), wantHash.Sum())
	}
	for _, k := range slices.Sorted(maps.Keys(wantKV)) {
		wv := wantKV[k]
		gv, ok := gotKV[k]
		if !ok {
			f.AddViolation("OP-2", "shard %q missing expected KV key %x", sid, []byte(k))
		} else if !bytes.Equal(gv, wv) {
			f.AddViolation("OP-2", "shard %q KV key %x value mismatch (got %x, want %x)", sid, []byte(k), gv, wv)
		}
	}
	for _, k := range slices.Sorted(maps.Keys(gotKV)) {
		if _, ok := wantKV[k]; !ok {
			f.AddViolation("OP-2", "shard %q has unexpected extra KV key %x", sid, []byte(k))
		}
	}
	wantDigest, err := wantM.Digest()
	if err != nil {
		f.AddViolation("OP-2", "shard %q reference state digest: %v", sid, err)
		return
	}
	gotDigest, err := gotM.Digest()
	if err != nil {
		f.AddViolation("OP-2", "shard %q restored state digest: %v", sid, err)
		return
	}
	if wantDigest != gotDigest {
		f.AddViolation("OP-2", "shard %q logical/stream digest mismatch: got %s, want %s", sid, gotDigest, wantDigest)
	}
	wantStreamHash, err := streamLtHash(wantM)
	if err != nil {
		f.AddViolation("OP-2", "shard %q reference stream LtHash: %v", sid, err)
		return
	}
	gotStreamHash, err := streamLtHash(gotM)
	if err != nil {
		f.AddViolation("OP-2", "shard %q restored stream LtHash: %v", sid, err)
		return
	}
	if wantStreamHash != gotStreamHash {
		f.AddViolation("OP-2", "shard %q stream LtHash mismatch: got %x, want %x", sid, gotStreamHash.Sum(), wantStreamHash.Sum())
	}
	if columnarPartsLtHash(wantM) != columnarPartsLtHash(gotM) {
		f.AddViolation("OP-2", "shard %q columnar parts LtHash mismatch", sid)
	}
	for _, p := range gotM.ColumnarParts() {
		name := hex.EncodeToString(p.Hash[:]) + ".cpart"
		raw, err := readFSFile(gotFS, filepath.Join(gotDir, "columnar", name))
		if err != nil {
			f.AddViolation("OP-2", "shard %q missing or unreadable .cpart %s: %v", sid, name, err)
			continue
		}
		if sum := sha256.Sum256(raw); sum != p.Hash {
			f.AddViolation("OP-2", "shard %q .cpart %s sha256 mismatch: got %x", sid, name, sum)
		}
	}
}

func isColumnarKey(key []byte) bool {
	return bytes.HasPrefix(key, keys.ColumnarPart.Tag()) ||
		bytes.HasPrefix(key, keys.ColumnarWatermark.Tag()) ||
		bytes.HasPrefix(key, keys.ColumnarMark.Tag())
}

func snapshotKV(m *statemachine.Machine) (map[string][]byte, LtHash, error) {
	tables, _ := m.Layers()
	out := map[string][]byte{}
	var h LtHash
	err := tables.Scan(nil, nil, func(k, v []byte) error {
		if isColumnarKey(k) {
			return nil
		}
		out[string(k)] = bytes.Clone(v)
		buf := make([]byte, 0, 8+len(k)+len(v))
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(k)))
		buf = append(buf, k...)
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(v)))
		buf = append(buf, v...)
		h.AddItem(buf)
		return nil
	})
	return out, h, err
}

func streamLtHash(m *statemachine.Machine) (LtHash, error) {
	_, streams := m.Layers()
	var h LtHash
	if streams == nil {
		return h, nil
	}
	for _, id := range streams.Streams() {
		if err := streams.Scan(id, func(pos logentry.StreamPos, ev []byte) error {
			buf := make([]byte, 0, 20+len(ev))
			buf = binary.LittleEndian.AppendUint64(buf, uint64(id))
			buf = binary.LittleEndian.AppendUint64(buf, uint64(pos))
			buf = binary.LittleEndian.AppendUint32(buf, uint32(len(ev)))
			buf = append(buf, ev...)
			h.AddItem(buf)
			return nil
		}); err != nil {
			return h, err
		}
	}
	return h, nil
}

func columnarPartsLtHash(m *statemachine.Machine) LtHash {
	var h LtHash
	for _, p := range m.ColumnarParts() {
		h.AddItem(p.Hash[:])
	}
	return h
}
