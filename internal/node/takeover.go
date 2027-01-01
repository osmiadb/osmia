package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/backup"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/format/stamp"
	"github.com/osmiadb/osmia/internal/gen/defs/serverexitcodes"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
)

// TakeoverOptions configures RunTakeover on a stopped local data directory.
type TakeoverOptions struct {
	FS            vfs.FS
	Dir           string
	Clock         clock.Clock
	RevertSending bool
	Run           func(ctx context.Context, host backup.TakeoverHost, records *backup.RecordStore) (backup.TakeoverResult, error)
}

// RunTakeover opens dir under wal/LOCK with RetainUntilShipped enabled and
// without background work, replays committed WAL in memory, executes
// opts.Run, and closes without checkpointing or dropping unsent WAL.
func RunTakeover(ctx context.Context, opts TakeoverOptions) (res backup.TakeoverResult, retErr error) {
	if opts.FS == nil {
		return backup.TakeoverResult{}, errors.New("takeover: filesystem is nil")
	}
	if opts.Dir == "" {
		return backup.TakeoverResult{}, errors.New("takeover: data directory is empty")
	}
	if opts.Run == nil {
		return backup.TakeoverResult{}, errors.New("takeover: runner is nil")
	}
	clk := opts.Clock
	if clk == nil {
		clk = clock.Real{}
	}
	h := halt.New(logging.New(io.Discard, slog.LevelError), func(int) {})
	ex := background.New(background.Options{Clock: clk, Stepped: true})
	n, err := Open(Options{
		FS:              opts.FS,
		Dir:             opts.Dir,
		Clock:           clk,
		Stop:            h.Stop,
		Executor:        ex,
		HoldForTakeover: true,
	})
	if err != nil {
		cerr := ex.Close()
		_ = h.End()
		return backup.TakeoverResult{}, errors.Join(err, cerr)
	}
	defer func() {
		cerr := errors.Join(n.Close(context.WithoutCancel(ctx), false), ex.Close())
		if code := h.End(); code != serverexitcodes.Code0 && cerr == nil {
			cerr = errors.New("fatal storage failure during takeover")
		}
		retErr = errors.Join(retErr, cerr)
	}()
	// Revert sending before opening the store so a missing destination still
	// leaves the directory back in "none" and ready for a normal start.
	if opts.RevertSending {
		if isSending, rerr := backup.IsTakeoverSending(n.records); rerr != nil {
			return backup.TakeoverResult{}, rerr
		} else if isSending {
			if rerr := backup.RevertTakeoverSending(n.records); rerr != nil {
				return backup.TakeoverResult{}, rerr
			}
		}
	}
	if err := n.applyCommitted(); err != nil {
		return backup.TakeoverResult{}, err
	}
	return opts.Run(ctx, nodeTakeoverHost{n: n}, n.records)
}

type nodeTakeoverHost struct {
	n *Node
}

func (h nodeTakeoverHost) LocalIdentity(context.Context) (ids.DatabaseHistory, error) {
	v, err := h.n.meta.machine.Views().View()
	if err != nil {
		return ids.DatabaseHistory{}, err
	}
	raw, found, gerr := v.Get(keyspace.DatabaseIdKey())
	cerr := v.Close()
	if err := errors.Join(gerr, cerr); err != nil {
		return ids.DatabaseHistory{}, err
	}
	if !found {
		return ids.DatabaseHistory{}, errors.New("data directory has no database identity in meta")
	}
	dh, err := ids.DatabaseHistoryFromBytes(raw)
	if err != nil {
		return ids.DatabaseHistory{}, diskerr.Corrupted(fmt.Errorf("decode database identity from meta: %w", err))
	}
	return dh, nil
}

func (h nodeTakeoverHost) LocalStateUpTo() time.Time {
	var maxT opt.Val[ids.Stamp]
	for _, sh := range h.n.shards {
		if lt, ok := sh.machine.Views().LeaderTime().Get(); ok {
			if cur, has := maxT.Get(); !has || lt > cur {
				maxT = opt.Some(lt)
			}
		}
	}
	if s, ok := maxT.Get(); ok {
		return s.Time()
	}
	return time.Time{}
}

func (h nodeTakeoverHost) ShardIDs() []ids.ShardID {
	out := make([]ids.ShardID, len(h.n.shards))
	for i, sh := range h.n.shards {
		out[i] = sh.id
	}
	return out
}

func (h nodeTakeoverHost) ShardMapEpoch() (ids.ShardMapEpoch, error) {
	v, err := h.n.meta.machine.Views().View()
	if err != nil {
		return 0, fmt.Errorf("open meta view for shard_map epoch: %w", err)
	}
	raw, found, gerr := v.Get(keyspace.ShardMapKey())
	if err := errors.Join(gerr, v.Close()); err != nil {
		return 0, fmt.Errorf("read meta shard_map: %w", err)
	}
	if !found {
		return 0, errors.New("meta shard_map is missing")
	}
	sm, err := shardmap.Unmarshal(raw)
	if err != nil {
		return 0, fmt.Errorf("decode meta shard_map: %w", err)
	}
	return sm.Epoch, nil
}

func (h nodeTakeoverHost) PrepareCheckpoint(_ context.Context, shardID ids.ShardID) error {
	sh := h.n.byID[shardID]
	if sh == nil {
		return fmt.Errorf("prepare checkpoint for shard %q: unknown shard", shardID)
	}
	if !sh.machine.Unflushed() {
		return nil
	}
	return sh.machine.Checkpoint()
}

func (h nodeTakeoverHost) HoldShardCheckpoint(ctx context.Context, shardID ids.ShardID) (backup.HeldCheckpoint, error) {
	held, err := h.n.HoldShardCheckpoint(ctx, shardID)
	if err != nil {
		return nil, err
	}
	return heldCheckpointAdapter{held: held}, nil
}

func (h nodeTakeoverHost) EstimateShardFiles(ctx context.Context, shardID ids.ShardID) ([]backup.CheckpointFile, map[string]statemachine.FileSums, error) {
	sh := h.n.byID[shardID]
	if sh == nil {
		return nil, nil, fmt.Errorf("estimate shard %q files: unknown shard", shardID)
	}
	if !sh.machine.Unflushed() {
		held, err := h.n.HoldShardCheckpoint(ctx, shardID)
		if err != nil {
			return nil, nil, err
		}
		files := held.Files()
		out := make([]backup.CheckpointFile, len(files))
		sums := make(map[string]statemachine.FileSums, len(files))
		var firstErr error
		for i, f := range files {
			out[i] = backup.CheckpointFile{Path: f.Path, Size: f.Size}
			fs, err := held.Check(f.Path, ctx.Err)
			if err != nil && firstErr == nil {
				firstErr = err
				break
			}
			sums[f.Path] = fs
		}
		return out, sums, errors.Join(firstErr, held.Close())
	}
	// Read durable files without flushing so --dry-run modifies nothing on disk.
	kvStore, streamStore := sh.machine.Layers()
	dc, err := kvStore.HoldDurable()
	if err != nil {
		return nil, nil, err
	}
	shardDir := ShardDir(h.n.o.Dir, shardID)
	var out []backup.CheckpointFile
	sums := make(map[string]statemachine.FileSums)
	addBytes := func(rel string, data []byte) error {
		fs, err := statemachine.CheckFile(rel, int64(len(data)), bytes.NewReader(data))
		if err != nil {
			return err
		}
		out = append(out, backup.CheckpointFile{Path: rel, Size: int64(len(data))})
		sums[rel] = fs
		return nil
	}
	addFile := func(rel string, size int64) error {
		f, err := h.n.o.FS.Open(filepath.Join(shardDir, filepath.FromSlash(rel)))
		if err != nil {
			return err
		}
		fs, cerr := statemachine.CheckFile(rel, size, f)
		rerr := f.Close()
		if err := errors.Join(cerr, rerr); err != nil {
			return err
		}
		out = append(out, backup.CheckpointFile{Path: rel, Size: size})
		sums[rel] = fs
		return nil
	}
	var retErr error
	if err := addBytes("kv/"+dc.ManifestName, dc.Manifest); err != nil {
		retErr = err
	}
	if retErr == nil && dc.Applied != nil {
		if err := addBytes("kv/APPLIED", dc.Applied); err != nil {
			retErr = err
		}
	}
	if retErr == nil {
		for _, f := range dc.Files {
			if err := ctx.Err(); err != nil {
				retErr = err
				break
			}
			if err := addFile("kv/"+f.Name, f.Size); err != nil {
				retErr = err
				break
			}
		}
	}
	retErr = errors.Join(retErr, dc.Release())
	if retErr == nil && streamStore != nil {
		sHold, heldFiles, serr := streamStore.Hold(sh.machine.AppliedLSN())
		if serr != nil {
			retErr = serr
		} else {
			for _, sf := range heldFiles {
				if err := ctx.Err(); err != nil {
					retErr = err
					break
				}
				if err := addFile("stream/"+sf.Path, sf.Size); err != nil {
					retErr = err
					break
				}
			}
			sHold.Release()
		}
	}
	return out, sums, retErr
}

func (h nodeTakeoverHost) AdvanceWatermarkFloor(t time.Time) error {
	return h.n.AdvanceWatermarkFloor(t)
}

// takeoverStep names the points of the first start after a takeover at which
// it can stop before it writes something.
type takeoverStep uint8

const (
	// takeoverBeforeJobPauses is before the entries that pause the jobs of the
	// data shards of a restored directory.
	takeoverBeforeJobPauses takeoverStep = iota + 1
	// takeoverBeforeIdentity is before the Meta entry with the new identity.
	takeoverBeforeIdentity
	// takeoverBeforeFinish is after every entry and before the record changes.
	takeoverBeforeFinish
)

// applyWonTakeover writes the normal CommitLog entries of the first start after
// a won takeover (new Meta identity, plus job pausing for restored directories)
// and atomically promotes the draft into backup-state. It runs in Node.Lead
// regardless of --backup-url or destination reachability.
func applyWonTakeover(ctx context.Context, n *Node) error {
	if n.records == nil {
		return nil
	}
	wonOpt, err := backup.LoadWonTakeover(n.records)
	if err != nil {
		return err
	}
	won, isWon := wonOpt.Get()
	if !isWon {
		return nil
	}
	if won.Restored {
		if err := applyRestoredTakeoverJobs(ctx, n, won.Identity); err != nil {
			return err
		}
	} else {
		if err := n.hooks.onTakeoverStep(takeoverBeforeIdentity); err != nil {
			return err
		}
		if err := commitMetaIdentity(ctx, n, won.Identity); err != nil {
			return err
		}
	}
	// The record changes only after every entry is applied, so that a start
	// that stops in between applies them again.
	if err := n.hooks.onTakeoverStep(takeoverBeforeFinish); err != nil {
		return err
	}
	return backup.FinishTakeover(n.records)
}

func planTakeoverIdentity(v *statemachine.View, identity ids.DatabaseHistory) ([]logentry.Mutation, bool, error) {
	idKey := keyspace.DatabaseIdKey()
	idRaw, idFound, idErr := v.Get(idKey)
	sigKey := keyspace.StampSigningKeyKey()
	sigRaw, sigFound, sigErr := v.Get(sigKey)
	if err := errors.Join(idErr, sigErr); err != nil {
		return nil, false, err
	}
	wantID := identity.Bytes()
	var prev opt.Val[stamp.SigningKey]
	switch {
	case idFound && sigFound:
		prevKey, err := stamp.DecodeSigningKey(sigRaw)
		if err != nil {
			return nil, false, diskerr.Corrupted(fmt.Errorf("decode stamp signing key from meta: %w", err))
		}
		if bytes.Equal(idRaw, wantID[:]) {
			return nil, true, nil
		}
		prev = opt.Some(prevKey)
	case idFound:
		return nil, false, diskerr.Corrupted(errors.New("takeover meta has database_id without stamp_signing_key"))
	case sigFound:
		return nil, false, diskerr.Corrupted(errors.New("takeover meta has stamp_signing_key without database_id"))
	}
	newKey, err := backup.NewDistinctSigningKey(prev)
	if err != nil {
		return nil, false, err
	}
	rawKey := newKey.Bytes()
	return []logentry.Mutation{
		logentry.TablePut{Key: idKey, Value: wantID[:]},
		logentry.TablePut{Key: sigKey, Value: rawKey[:]},
	}, false, nil
}

func commitMetaIdentity(ctx context.Context, n *Node, identity ids.DatabaseHistory) error {
	mv, err := n.meta.machine.Views().View()
	if err != nil {
		return err
	}
	idMuts, already, perr := planTakeoverIdentity(mv, identity)
	if err := errors.Join(perr, mv.Close()); err != nil {
		return err
	}
	if already {
		return nil
	}
	return commitMutationsOnShard(ctx, n, n.meta, idMuts, false)
}

func applyRestoredTakeoverJobs(ctx context.Context, n *Node, identity ids.DatabaseHistory) error {
	mv, err := n.meta.machine.Views().View()
	if err != nil {
		return err
	}
	metaAt := n.termClock.Clock().Now()
	metaSnap, serr := backup.ReadMetaJobSnapshot(mv, metaAt)
	if err := errors.Join(serr, mv.Close()); err != nil {
		return err
	}
	activeLeases := make(map[backup.TableShardLease]ids.LeaseEpoch)
	if err := n.hooks.onTakeoverStep(takeoverBeforeJobPauses); err != nil {
		return err
	}
	for _, sh := range n.dataShards {
		v, err := sh.machine.Views().View()
		if err != nil {
			return err
		}
		muts, perr := backup.PlanDataShardJobFixup(v, sh.id, metaSnap, activeLeases)
		if err := errors.Join(perr, v.Close()); err != nil {
			return err
		}
		if len(muts) == 0 {
			continue
		}
		if err := commitMutationsOnShard(ctx, n, sh, muts, false); err != nil {
			return err
		}
	}
	mv2, err := n.meta.machine.Views().View()
	if err != nil {
		return err
	}
	idMuts, already, ierr := planTakeoverIdentity(mv2, identity)
	var jobMuts []logentry.Mutation
	var perr error
	if ierr == nil {
		jobMuts, perr = backup.PlanMetaJobFixup(mv2, metaSnap, activeLeases)
	}
	if err := errors.Join(ierr, perr, mv2.Close()); err != nil {
		return err
	}
	if already && len(jobMuts) == 0 {
		return nil
	}
	metaMuts := make([]logentry.Mutation, 0, len(idMuts)+len(jobMuts))
	metaMuts = append(metaMuts, idMuts...)
	metaMuts = append(metaMuts, jobMuts...)
	if err := n.hooks.onTakeoverStep(takeoverBeforeIdentity); err != nil {
		return err
	}
	return commitMutationsOnShard(ctx, n, n.meta, metaMuts, len(jobMuts) > 0)
}

func commitMutationsOnShard(ctx context.Context, n *Node, sh *shardUnit, muts []logentry.Mutation, catalogChange bool) error {
	ranges := make([]commitrequest.Range, 0, len(muts))
	for _, m := range muts {
		switch mu := m.(type) {
		case logentry.TablePut:
			ranges = append(ranges, commitrequest.Point(mu.Key))
		case logentry.TableDelete:
			ranges = append(ranges, commitrequest.Point(mu.Key))
		default:
			return fmt.Errorf("commit takeover mutations on shard %q: unexpected mutation %T", sh.id, m)
		}
	}
	for {
		v, err := sh.machine.Views().View()
		if err != nil {
			return err
		}
		catVer := v.CatalogVersion()
		lsn := v.LSN()
		if cerr := v.Close(); cerr != nil {
			return cerr
		}
		req := commitrequest.Request{
			Snapshot:           lsn,
			Reads:              ranges,
			Writes:             ranges,
			Mutations:          muts,
			BaseCatalogVersion: ids.CatalogVersion(catVer),
			DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
		}
		if catalogChange {
			req.CatalogChange = opt.Some(commitrequest.CatalogChange{})
		}
		var retry bool
		_, err = (shardcommit.Committer{
			Leading:      func() (shardcommit.Leader, error) { return sh.leading() },
			Build:        func(context.Context) (commitrequest.Request, error) { return req, nil },
			BeforeCommit: nil,
			Committed: func(ctx context.Context, ans commitrequest.Answer) error {
				return n.waitShardAppliedLSN(ctx, sh, ans.LSN)
			},
			Unknown: shardcommit.UnknownErr,
		}).CommitOnce(ctx, shardcommit.SingleShot{
			OnAborted: func(commitrequest.Answer) error {
				retry = true
				return nil
			},
			OnBuildAgain: func(ctx context.Context, _ commitrequest.Answer) error {
				retry = true
				return n.waitShardCatalogApplied(ctx, sh)
			},
		})
		if err != nil {
			return err
		}
		if !retry {
			return nil
		}
	}
}
