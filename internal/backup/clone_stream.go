package backup

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"slices"
	"sync/atomic"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
	"github.com/osmiadb/osmia/internal/version"
)

const (
	// DefaultCloneChunkBytes is the maximum payload size of a single
	// CloneFileChunk or CloneWalChunk message.
	DefaultCloneChunkBytes = 1 << 20
	// DefaultCloneStallTimeout is the maximum time a clone stream may go
	// without byte progress before aborting and releasing WAL floors.
	DefaultCloneStallTimeout = 60 * time.Second
	// DefaultCloneMaxPinnedBytes is the maximum WAL retained by clone floors
	// before the stream aborts and releases them.
	DefaultCloneMaxPinnedBytes int64 = 4 << 30
	// DefaultCloneMaxPinnedAge is the maximum monotonic age of a closed WAL
	// segment blocked by clone floors before aborting (below the 1h erasure
	// margin).
	DefaultCloneMaxPinnedAge = 55 * time.Minute
	// DefaultClonePreCheckMaxAge is the maximum monotonic age of any existing
	// WAL segment accepted when starting an online clone.
	DefaultClonePreCheckMaxAge = time.Hour
	// DefaultCloneBoundsPollInterval is the maximum interval between clone
	// retention checks while waiting on HoldShardCheckpoint or ReserveClosedCut.
	DefaultCloneBoundsPollInterval = time.Second
)

// CloneHost supplies the live-node operations that Cloner needs without
// coupling package backup to package node.
type CloneHost interface {
	ShardIDs() []ids.ShardID
	AppliedLSN(shardID ids.ShardID) (logentry.LSN, error)
	CommittedLSN(shardID ids.ShardID) (logentry.LSN, error)
	HoldShardCheckpoint(ctx context.Context, shardID ids.ShardID) (HeldCheckpoint, error)
	SetCloneFloor(shardID ids.ShardID, floor opt.Val[logentry.LSN]) error
	PinnedCloneBytes() int64
	OldestPinnedCloneSegmentAge() opt.Val[time.Duration]
	OldestSegmentAge() opt.Val[time.Duration]
	ScanShardRange(ctx context.Context, shardID ids.ShardID, afterLSN, upToLSN logentry.LSN, fn func(logentry.LSN, []byte) error) error
	ReserveClosedCut(ctx context.Context) (time.Time, error)
	AdvanceWatermarkFloor(t time.Time) error
	ShardMapEpoch() ids.ShardMapEpoch
}

// Cloner serves at most one concurrent online Clone stream per node with
// rolling per-shard WAL floors and a single closed-timestamp cut.
type Cloner struct {
	host               CloneHost
	active             atomic.Bool
	now                func() time.Time
	newTimer           func(time.Duration) clock.Timer
	boundsPollInterval time.Duration
	chunkBytes         int
	stallTimeout       time.Duration
	maxPinnedBytes     int64
	maxPinnedAge       time.Duration
	maxPreCheckAge     time.Duration
}

// NewCloner constructs a Cloner backed by host using production bounds.
func NewCloner(host CloneHost) *Cloner {
	return &Cloner{
		host:               host,
		now:                clock.Monotonic,
		newTimer:           clock.NewElapsedTimer,
		boundsPollInterval: DefaultCloneBoundsPollInterval,
		chunkBytes:         DefaultCloneChunkBytes,
		stallTimeout:       DefaultCloneStallTimeout,
		maxPinnedBytes:     DefaultCloneMaxPinnedBytes,
		maxPinnedAge:       DefaultCloneMaxPinnedAge,
		maxPreCheckAge:     DefaultClonePreCheckMaxAge,
	}
}

// ActiveStreams returns 1 while an online clone stream is active and 0
// otherwise.
func (c *Cloner) ActiveStreams() int {
	if c.active.Load() {
		return 1
	}
	return 0
}

type cloneStreamState struct {
	c                *Cloner
	ctx              context.Context
	send             func(*osmiav1.CloneResponse) error
	pinned           []ids.ShardID
	pinnedSet        map[ids.ShardID]bool
	sentLSN          map[ids.ShardID]logentry.LSN
	curHeld          HeldCheckpoint
	maxRefLSN        logentry.LSN
	maxCatalogVer    logentry.LSN
	maxShardMapEpoch ids.ShardMapEpoch
}

// StreamClone streams a causally consistent physical clone of the host node.
// A concurrent call fails immediately with SERVER_BUSY and
// metadata["limit"] = "clone_streams_in_progress". On completion, abort, or
// cancellation, StreamClone releases every held checkpoint, clears every clone
// WAL floor, and returns ActiveStreams to 0.
func (c *Cloner) StreamClone(ctx context.Context, send func(*osmiav1.CloneResponse) error) (retErr error) {
	if c == nil || c.host == nil {
		return dberr.New(reasons.LeaderUnavailable, "online clone source is not attached")
	}
	if send == nil {
		return errors.New("stream clone: send callback is nil")
	}
	if !c.active.CompareAndSwap(false, true) {
		return dberr.New(
			reasons.ServerBusy,
			"another online clone stream is already active; retry after it completes",
			dberr.Field(reasons.MetadataLimit, "clone_streams_in_progress"),
		)
	}
	defer c.active.Store(false)

	if age, ok := c.host.OldestSegmentAge().Get(); ok && age >= c.maxPreCheckAge {
		return dberr.NewMsg(
			reasons.InvalidState,
			dberr.Sprintf("existing WAL segment age reached the erasure margin; wait for checkpointing before cloning"),
		)
	}

	shards := sortCanonicalShards(c.host.ShardIDs())
	if !slices.Contains(shards, shardmap.MetaID) || !slices.Contains(shards, shardmap.GlobalID) {
		return dberr.New(reasons.LeaderUnavailable, "online clone shard set is missing meta or global shard")
	}

	st := &cloneStreamState{
		c:         c,
		ctx:       ctx,
		send:      send,
		pinned:    make([]ids.ShardID, 0, len(shards)),
		pinnedSet: make(map[ids.ShardID]bool, len(shards)),
		sentLSN:   make(map[ids.ShardID]logentry.LSN, len(shards)),
	}
	defer func() {
		if st.curHeld != nil {
			retErr = errors.Join(retErr, st.curHeld.Close())
			st.curHeld = nil
		}
		for _, sid := range st.pinned {
			if err := c.host.SetCloneFloor(sid, opt.None[logentry.LSN]()); err != nil {
				retErr = errors.Join(retErr, fmt.Errorf("release clone floor for shard %q: %w", sid, err))
			}
		}
	}()

	headerIDs := make([]string, len(shards))
	for i, sid := range shards {
		headerIDs[i] = string(sid)
	}
	if err := st.sendResp(&osmiav1.CloneResponse{
		Part: &osmiav1.CloneResponse_Header{
			Header: &osmiav1.CloneHeader{
				FormatVersion: uint32(version.FormatVersion()),
				ShardIds:      headerIDs,
			},
		},
	}); err != nil {
		return err
	}

	transferred := make([]ids.ShardID, 0, len(shards))
	for _, sid := range shards {
		if err := st.checkBounds(); err != nil {
			return err
		}
		if err := st.streamShardBase(sid, transferred); err != nil {
			return err
		}
		transferred = append(transferred, sid)
		if err := st.drainShards(transferred); err != nil {
			return err
		}
	}

	if testport.Enabled {
		testport.Stall(testport.Network, testport.CloneStreamHold)
	}
	if err := st.checkBounds(); err != nil {
		return err
	}

	var cutWall time.Time
	if err := st.callWithBoundsWatch(func(wctx context.Context) error {
		var rerr error
		cutWall, rerr = c.host.ReserveClosedCut(wctx)
		return rerr
	}); err != nil {
		return err
	}
	cutWall = cutWall.UTC()
	if err := c.host.AdvanceWatermarkFloor(cutWall); err != nil {
		return err
	}

	cutLSNs, err := st.drainFinalCut(shards, cutWall)
	if err != nil {
		return err
	}

	// Clear every clone floor before sending CloneComplete so the host is
	// unpinned by the time the client observes completion.
	for _, sid := range st.pinned {
		if err := c.host.SetCloneFloor(sid, opt.None[logentry.LSN]()); err != nil {
			return fmt.Errorf("release clone floor for shard %q: %w", sid, err)
		}
	}
	st.pinned = nil
	clear(st.pinnedSet)

	wireCut := make(map[string]uint64, len(cutLSNs))
	for sid, lsn := range cutLSNs {
		wireCut[string(sid)] = uint64(lsn)
	}
	return st.sendResp(&osmiav1.CloneResponse{
		Part: &osmiav1.CloneResponse_Complete{
			Complete: &osmiav1.CloneComplete{
				CutLsns:         wireCut,
				CutTimeUnixNano: cutWall.UnixNano(),
			},
		},
	})
}

func (st *cloneStreamState) checkBounds() error {
	if err := st.ctx.Err(); err != nil {
		return err
	}
	return st.checkPinnedBounds()
}

func (st *cloneStreamState) checkPinnedBounds() error {
	if pinned := st.c.host.PinnedCloneBytes(); pinned > st.c.maxPinnedBytes {
		return dberr.New(reasons.SnapshotExpired, "clone stream aborted because pinned WAL bytes exceeded the clone retention limit")
	}
	if age, ok := st.c.host.OldestPinnedCloneSegmentAge().Get(); ok && age >= st.c.maxPinnedAge {
		return dberr.New(reasons.SnapshotExpired, "clone stream aborted because the oldest pinned WAL segment reached the retention age limit")
	}
	return nil
}

func (st *cloneStreamState) nextBoundsWait() time.Duration {
	wait := st.c.boundsPollInterval
	if wait <= 0 {
		wait = DefaultCloneBoundsPollInterval
	}
	if age, ok := st.c.host.OldestPinnedCloneSegmentAge().Get(); ok && age < st.c.maxPinnedAge {
		wait = max(time.Millisecond, min(wait, st.c.maxPinnedAge-age))
	}
	return wait
}

func (st *cloneStreamState) callWithBoundsWatch(fn func(ctx context.Context) error) error {
	if err := st.checkBounds(); err != nil {
		return err
	}
	childCtx, cancel := context.WithCancelCause(st.ctx)
	defer cancel(nil)

	done := make(chan struct{})
	var tripped atomic.Pointer[error]
	var callErr error
	background.ForkJoin(2, func(i int) {
		if i == 0 {
			defer close(done)
			callErr = fn(childCtx)
			return
		}
		for {
			if st.ctx.Err() != nil {
				return
			}
			if berr := st.checkPinnedBounds(); berr != nil {
				tripped.Store(&berr)
				cancel(berr)
				return
			}
			tm := st.c.newTimer(st.nextBoundsWait())
			select {
			case <-done:
				tm.Stop()
				return
			case <-tm.C():
			}
		}
	})
	if berr := tripped.Load(); berr != nil && (callErr == nil || errors.Is(callErr, context.Canceled)) {
		if callErr != nil {
			return errors.Join(*berr, callErr)
		}
		return *berr
	}
	return callErr
}

func (st *cloneStreamState) sendResp(resp *osmiav1.CloneResponse) error {
	if err := st.checkBounds(); err != nil {
		return err
	}
	sendStart := st.c.now()
	if err := st.send(resp); err != nil {
		return err
	}
	if st.c.now().Sub(sendStart) >= st.c.stallTimeout {
		return dberr.New(reasons.DeadlineExceeded, "clone stream aborted because send made no progress before the stall timeout")
	}
	return nil
}

func (st *cloneStreamState) pinShard(sid ids.ShardID, floor logentry.LSN) error {
	if floor == 0 {
		floor = 1
	}
	if err := st.c.host.SetCloneFloor(sid, opt.Some(floor)); err != nil {
		return fmt.Errorf("pin clone floor for shard %q at LSN %d: %w", sid, floor, err)
	}
	if !st.pinnedSet[sid] {
		st.pinnedSet[sid] = true
		st.pinned = append(st.pinned, sid)
	}
	return nil
}

func (st *cloneStreamState) streamShardBase(sid ids.ShardID, prior []ids.ShardID) error {
	// Pin at max(1, applied) before HoldShardCheckpoint so no segment needed
	// for the post-hold tail WAL can be reclaimed before the hold returns.
	applied, err := st.c.host.AppliedLSN(sid)
	if err != nil {
		return err
	}
	if err := st.pinShard(sid, max(logentry.LSN(1), applied)); err != nil {
		return err
	}

	var held HeldCheckpoint
	err = st.callWithBoundsWatch(func(wctx context.Context) error {
		var herr error
		held, herr = st.c.host.HoldShardCheckpoint(wctx, sid)
		return herr
	})
	if held != nil {
		st.curHeld = held
	}
	if err != nil {
		return err
	}
	heldLSN := held.LSN()
	if err := st.pinShard(sid, heldLSN+1); err != nil {
		return err
	}
	st.sentLSN[sid] = heldLSN

	files := held.Files()
	metas := make([]*osmiav1.CloneFileMeta, 0, len(files))
	buf := make([]byte, min(st.c.chunkBytes, 256<<10))
	for _, f := range files {
		if err := st.checkBounds(); err != nil {
			return err
		}
		crcVal, shaVal, err := hashCheckpointFile(st.checkBounds, held, f, buf)
		if err != nil {
			return err
		}
		metas = append(metas, &osmiav1.CloneFileMeta{
			Path:   f.Path,
			Size:   uint64(f.Size),
			Crc32C: crcVal,
			Sha256: shaVal[:],
		})
	}
	epoch := st.c.host.ShardMapEpoch()
	if sid != shardmap.MetaID {
		st.maxCatalogVer = max(st.maxCatalogVer, held.CatalogVersion())
		st.maxShardMapEpoch = max(st.maxShardMapEpoch, epoch)
	}
	if err := st.sendResp(&osmiav1.CloneResponse{
		Part: &osmiav1.CloneResponse_ShardBegin{
			ShardBegin: &osmiav1.CloneShardBegin{
				ShardId:         string(sid),
				CheckpointLsn:   uint64(heldLSN),
				CutTimeUnixNano: held.LeaderTime().UTC().UnixNano(),
				CatalogVersion:  uint64(held.CatalogVersion()),
				ShardMapEpoch:   uint64(epoch),
				Files:           metas,
			},
		},
	}); err != nil {
		return err
	}

	chunkBuf := make([]byte, st.c.chunkBytes)
	for i, f := range files {
		if err := st.streamHeldFile(sid, held, f, chunkBuf); err != nil {
			return err
		}
		if i+1 < len(files) && len(prior) > 0 {
			if err := st.drainShards(prior); err != nil {
				return err
			}
		}
	}

	st.curHeld = nil
	if err := held.Close(); err != nil {
		return fmt.Errorf("close held checkpoint for shard %q: %w", sid, err)
	}
	return nil
}

func hashCheckpointFile(check func() error, held HeldCheckpoint, f CheckpointFile, buf []byte) (uint32, [32]byte, error) {
	sr, err := held.Open(f.Path)
	if err != nil {
		return 0, [32]byte{}, fmt.Errorf("open held file %s: %w", f.Path, err)
	}
	crcHash := crc32.New(crc32cTable)
	shaHash := sha256.New()
	var written int64
	for {
		if err := check(); err != nil {
			return 0, [32]byte{}, err
		}
		n, rerr := sr.Read(buf)
		if n > 0 {
			written += int64(n)
			_, _ = crcHash.Write(buf[:n])
			_, _ = shaHash.Write(buf[:n])
		}
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return 0, [32]byte{}, fmt.Errorf("hash held file %s: %w", f.Path, rerr)
		}
	}
	if written != f.Size {
		return 0, [32]byte{}, fmt.Errorf("held file %s size mismatch: read %d, expected %d", f.Path, written, f.Size)
	}
	var sum [32]byte
	shaHash.Sum(sum[:0])
	return crcHash.Sum32(), sum, nil
}

func (st *cloneStreamState) streamHeldFile(sid ids.ShardID, held HeldCheckpoint, f CheckpointFile, buf []byte) error {
	if f.Size == 0 {
		return st.sendResp(&osmiav1.CloneResponse{
			Part: &osmiav1.CloneResponse_FileChunk{
				FileChunk: &osmiav1.CloneFileChunk{
					ShardId: string(sid),
					Path:    f.Path,
					Offset:  0,
					Data:    nil,
					Eof:     true,
					Crc32C:  crc32.Checksum(nil, crc32cTable),
				},
			},
		})
	}
	sr, err := held.Open(f.Path)
	if err != nil {
		return fmt.Errorf("open held file %s for shard %q: %w", f.Path, sid, err)
	}
	var offset int64
	for offset < f.Size {
		want := int(min(int64(len(buf)), f.Size-offset))
		n, rerr := io.ReadFull(sr, buf[:want])
		if rerr != nil {
			return fmt.Errorf("read held file %s for shard %q at offset %d: %w", f.Path, sid, offset, rerr)
		}
		data := make([]byte, n)
		copy(data, buf[:n])
		nextOff := offset + int64(n)
		if err := st.sendResp(&osmiav1.CloneResponse{
			Part: &osmiav1.CloneResponse_FileChunk{
				FileChunk: &osmiav1.CloneFileChunk{
					ShardId: string(sid),
					Path:    f.Path,
					Offset:  uint64(offset),
					Data:    data,
					Eof:     nextOff == f.Size,
					Crc32C:  crc32.Checksum(data, crc32cTable),
				},
			},
		}); err != nil {
			return err
		}
		offset = nextOff
	}
	return nil
}

func (st *cloneStreamState) drainShards(shards []ids.ShardID) error {
	for _, sid := range shards {
		if err := st.checkBounds(); err != nil {
			return err
		}
		// Fix target before scanning so target - sent strictly decreases
		// under continuous foreground writes.
		target, err := st.c.host.CommittedLSN(sid)
		if err != nil {
			return err
		}
		after := st.sentLSN[sid]
		if target <= after {
			continue
		}
		if err := st.c.host.ScanShardRange(st.ctx, sid, after, target, func(lsn logentry.LSN, data []byte) error {
			if err := st.streamWALEntry(sid, lsn, data); err != nil {
				return err
			}
			entry, derr := logentry.DecodeEntry(lsn, data)
			if derr != nil {
				return fmt.Errorf("decode WAL entry of shard %q at LSN %d: %w", sid, lsn, derr)
			}
			st.recordEntryFloors(sid, entry)
			st.sentLSN[sid] = lsn
			return st.pinShard(sid, lsn+1)
		}); err != nil {
			return err
		}
	}
	return nil
}

var errStopAfterCut = errors.New("wal entry is after closed cut time")

func (st *cloneStreamState) drainFinalCut(shards []ids.ShardID, cutWall time.Time) (map[ids.ShardID]logentry.LSN, error) {
	// Scan tenant shards before Global and Global before Meta so referenced
	// ref_lsn, catalog_version, and shard_map_epoch bounds are complete when
	// validating Global and Meta cut LSNs.
	ordered := make([]ids.ShardID, 0, len(shards))
	for _, sid := range shards {
		if sid != shardmap.MetaID && sid != shardmap.GlobalID {
			ordered = append(ordered, sid)
		}
	}
	ordered = append(ordered, shardmap.GlobalID, shardmap.MetaID)

	cutLSNs := make(map[ids.ShardID]logentry.LSN, len(shards))
	for _, sid := range ordered {
		target, err := st.c.host.CommittedLSN(sid)
		if err != nil {
			return nil, err
		}
		cutLSN := st.sentLSN[sid]
		if target > cutLSN {
			err := st.c.host.ScanShardRange(st.ctx, sid, cutLSN, target, func(lsn logentry.LSN, data []byte) error {
				entry, derr := logentry.DecodeEntry(lsn, data)
				if derr != nil {
					return fmt.Errorf("decode WAL entry of shard %q at LSN %d: %w", sid, lsn, derr)
				}
				if entry.LeaderTime.After(cutWall) {
					return errStopAfterCut
				}
				if err := st.streamWALEntry(sid, lsn, data); err != nil {
					return err
				}
				st.recordEntryFloors(sid, entry)
				st.sentLSN[sid] = lsn
				cutLSN = lsn
				return st.pinShard(sid, lsn+1)
			})
			if err != nil && !errors.Is(err, errStopAfterCut) {
				return nil, err
			}
		}
		cutLSNs[sid] = cutLSN
	}
	if cutLSNs[shardmap.GlobalID] < st.maxRefLSN {
		return nil, dberr.Internal(fmt.Errorf("clone cut global LSN %d is below referenced ref_lsn %d", cutLSNs[shardmap.GlobalID], st.maxRefLSN))
	}
	if cutLSNs[shardmap.MetaID] < st.maxCatalogVer {
		return nil, dberr.Internal(fmt.Errorf("clone cut meta LSN %d is below referenced catalog_version %d", cutLSNs[shardmap.MetaID], st.maxCatalogVer))
	}
	if cutLSNs[shardmap.MetaID] < logentry.LSN(st.maxShardMapEpoch) {
		return nil, dberr.Internal(fmt.Errorf("clone cut meta LSN %d is below referenced shard_map_epoch %d", cutLSNs[shardmap.MetaID], st.maxShardMapEpoch))
	}
	return cutLSNs, nil
}

func (st *cloneStreamState) recordEntryFloors(sid ids.ShardID, entry logentry.Entry) {
	if sid == shardmap.MetaID {
		return
	}
	st.maxCatalogVer = max(st.maxCatalogVer, entry.CatalogVersion)
	st.maxShardMapEpoch = max(st.maxShardMapEpoch, entry.ShardMapEpoch)
	if ref, ok := entry.RefLSN.Get(); ok {
		st.maxRefLSN = max(st.maxRefLSN, ref)
	}
}

func (st *cloneStreamState) streamWALEntry(sid ids.ShardID, lsn logentry.LSN, data []byte) error {
	if len(data) == 0 {
		return st.sendResp(&osmiav1.CloneResponse{
			Part: &osmiav1.CloneResponse_WalChunk{
				WalChunk: &osmiav1.CloneWalChunk{
					ShardId: string(sid),
					Lsn:     uint64(lsn),
					Offset:  0,
					Data:    nil,
					Eof:     true,
					Crc32C:  crc32.Checksum(nil, crc32cTable),
				},
			},
		})
	}
	chunkSize := st.c.chunkBytes
	for off := 0; off < len(data); off += chunkSize {
		end := min(off+chunkSize, len(data))
		part := make([]byte, end-off)
		copy(part, data[off:end])
		if err := st.sendResp(&osmiav1.CloneResponse{
			Part: &osmiav1.CloneResponse_WalChunk{
				WalChunk: &osmiav1.CloneWalChunk{
					ShardId: string(sid),
					Lsn:     uint64(lsn),
					Offset:  uint64(off),
					Data:    part,
					Eof:     end == len(data),
					Crc32C:  crc32.Checksum(part, crc32cTable),
				},
			},
		}); err != nil {
			return err
		}
	}
	return nil
}
