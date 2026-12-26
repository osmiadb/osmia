package backup

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

const (
	defaultWALInterval     = time.Second
	defaultGCInterval      = time.Hour
	defaultBaseMinBytes    = int64(4 << 20)
	defaultBaseCooldown    = 5 * time.Minute
	smallBaseCooldown      = time.Second
	defaultBasePeriodic    = 156 * time.Hour
	defaultWatchdogTimeout = 2 * time.Minute
	maxWALObjectBytes      = 8 << 20
	singleWriterName       = "single"

	defectBackupSkipsWALFrame = testport.BackupSkipsWALFrame
	defectRestoreSkipsRefLSN  = testport.RestoreSkipsRefLSN
)

func defectOn(name string) bool { return testport.Enabled && testport.Defect(name) }

// ErrRangeReclaimed reports that a requested WAL LSN was already reclaimed
// locally before shipping could read it.
var ErrRangeReclaimed = errors.New("backup WAL range was reclaimed locally")

// RangeReclaimedError carries the requested and earliest available LSNs when
// ScanShardRange cannot serve a WAL range.
type RangeReclaimedError struct {
	Requested logentry.LSN
	Available logentry.LSN
}

func (e *RangeReclaimedError) Error() string {
	return fmt.Sprintf("requested LSN %d is below first available LSN %d", e.Requested, e.Available)
}

func (e *RangeReclaimedError) Unwrap() error { return ErrRangeReclaimed }

// Options carries the destination store and retention period supplied by
// bootstrap without requiring callers to import internal/backup/objstore when
// forwarding Options.
type Options struct {
	Store     objstore.Store
	Retention time.Duration
}

// CheckpointFile identifies one file pinned by a HeldCheckpoint.
type CheckpointFile struct {
	Path string
	Size int64
}

// HeldCheckpoint is the narrow interface over one shard's pinned checkpoint
// files. A file passes Check before the backup or a clone uses its checksums,
// and Open gives the last byte of the file only when all its bytes have the
// checksums that Check returned. A file that fails either way is damaged on
// the disk of the node, and stops the node. Check calls mayRead before each
// read, and ends with its error.
type HeldCheckpoint interface {
	LSN() logentry.LSN
	LeaderTime() time.Time
	CatalogVersion() logentry.LSN
	Files() []CheckpointFile
	Check(path string, mayRead func() error) (statemachine.FileSums, error)
	Open(path string, sums statemachine.FileSums) (io.Reader, error)
	Close() error
}

// Host supplies the node operations that Shipper needs without depending on
// package node.
type Host interface {
	DatabaseID() opt.Val[ids.DatabaseID]
	ShardIDs() []ids.ShardID
	CloseShardTime(ctx context.Context, shardID ids.ShardID) (time.Time, logentry.LSN, error)
	ScanShardRange(ctx context.Context, shardID ids.ShardID, afterLSN, upToLSN logentry.LSN, fn func(logentry.LSN, []byte) error) error
	AdvanceWatermarkFloor(t time.Time) error
	MarkShipped(shardID ids.ShardID, lsn logentry.LSN) error
	UnshippedBytes() int64
	HoldShardCheckpoint(ctx context.Context, shardID ids.ShardID) (HeldCheckpoint, error)
	ShardMapEpoch() ids.ShardMapEpoch
	IsDiskFull() bool
}

// Config configures a Shipper.
type Config struct {
	Store     objstore.Store
	Retention time.Duration
	Host      Host
	Clock     clock.Clock
	Logger    *logging.Logger
	// OnFirstLag runs outside Shipper.mu once after the first send completes
	// and backup_lag becomes non-NULL.
	OnFirstLag func()

	// Optional overrides for unit tests; zero selects defaults.
	WALInterval     time.Duration
	GCInterval      time.Duration
	BaseMinBytes    int64
	BaseCooldown    time.Duration
	BasePeriodic    time.Duration
	WatchdogTimeout time.Duration
}

type markerState interface {
	isMarkerState()
}

type (
	markerUnverified    struct{}
	markerVerified      struct{}
	markerForeignHalted struct{}
)

func (markerUnverified) isMarkerState()    {}
func (markerVerified) isMarkerState()      {}
func (markerForeignHalted) isMarkerState() {}

type failureSubsystem uint8

const (
	subsysMarker failureSubsystem = iota
	subsysRecovery
	subsysWAL
	subsysBase
	subsysGC
	subsysCount
)

// baseCut is the instant at which a base checkpoint was cut. The periodic
// cadence is measured from it, and the manifest of a checkpoint without an
// entry has it as the cut time. It is read once, before the checkpoint is held:
// the upload takes time, and the destination can show the manifest before its
// Put returns, or when its Put fails.
type baseCut struct {
	wall time.Time
	mono time.Time
}

// baseUploaded is the instant at which the upload of a base ended. The
// cooldown is measured from it. An upload can take longer than the cooldown,
// so a cooldown that started at the cut would let the next base start at once,
// and a base upload goes before retention GC.
type baseUploaded struct {
	wall time.Time
	mono time.Time
}

type baseRecord struct {
	cut       baseCut
	uploaded  baseUploaded
	liveBytes int64
}

type hookStage uint8

const (
	hookAfterBaseExistenceCheck hookStage = iota + 1
	hookBeforeBaseManifestWrite
	hookBeforeGCDelete
	hookAfterRecoveryList
	hookAfterWALPass
)

type testHook func(stage hookStage, shard ids.ShardID, key backupfmt.ObjectKey)

// Shipper owns all mutable backup shipping, base checkpoint, recovery, marker,
// and retention GC state for one database instance.
type Shipper struct {
	store           objstore.Store
	retention       time.Duration
	host            Host
	clk             clock.Clock
	logger          *logging.Logger
	onFirstLag      func()
	writerID        backupfmt.WriterID
	watermarksKey   backupfmt.ObjectKey
	walInterval     time.Duration
	gcInterval      time.Duration
	baseMinBytes    int64
	baseCooldown    time.Duration
	basePeriodic    time.Duration
	watchdogTimeout time.Duration
	listPageSize    int

	mu                       sync.Mutex
	task                     *background.Task
	hook                     testHook
	dbID                     opt.Val[ids.DatabaseID]
	marker                   markerState
	recovered                bool
	failingSubsys            [subsysCount]bool
	lagReported              bool
	lastCompletedSendAt      opt.Val[time.Time]
	lastShardSendAt          map[ids.ShardID]time.Time
	shippedLSN               map[ids.ShardID]logentry.LSN
	retainedBases            map[ids.ShardID][]retainedBase
	highTime                 map[ids.ShardID]opt.Val[time.Time]
	nextGen                  map[ids.ShardID]backupfmt.BaseGen
	lastBase                 map[ids.ShardID]baseRecord
	shippedWALBytesSinceBase map[ids.ShardID]int64
	pendingBaseChecked       map[ids.ShardID]bool
	forceBaseAdvance         map[ids.ShardID]bool
	inFlightHashes           map[[32]byte]int
	gcActiveRefs             map[ids.ShardID]map[[32]byte]struct{}
	baseQueue                []ids.ShardID
	activeRecovery           *recoveryState
	activeWAL                *walPassState
	activeBase               *baseUploadState
	activeGC                 *gcPassState
	nextWALMono              time.Time
	nextGCWall               time.Time
	nextGCMono               time.Time
	gcDue                    bool
	closed                   bool
}

// New constructs a Shipper in markerUnverified state.
func New(cfg Config) (*Shipper, error) {
	if cfg.Store == nil {
		return nil, errors.New("new backup shipper: store is nil")
	}
	if cfg.Host == nil {
		return nil, errors.New("new backup shipper: host is nil")
	}
	if cfg.Retention < time.Second {
		return nil, fmt.Errorf("new backup shipper: retention %s must be at least 1s", cfg.Retention)
	}
	writerID, err := backupfmt.ParseWriterID(singleWriterName)
	if err != nil {
		return nil, err
	}
	watermarksKey, err := backupfmt.WatermarksKey(writerID)
	if err != nil {
		return nil, err
	}
	clk := cfg.Clock
	if clk == nil {
		clk = clock.Real{}
	}
	walInterval := cfg.WALInterval
	if walInterval <= 0 {
		walInterval = defaultWALInterval
	}
	gcInterval := cfg.GCInterval
	if gcInterval <= 0 {
		gcInterval = defaultGCInterval
	}
	baseMinBytes := cfg.BaseMinBytes
	if baseMinBytes <= 0 {
		baseMinBytes = defaultBaseMinBytes
	}
	baseCooldown := cfg.BaseCooldown
	if baseCooldown <= 0 {
		baseCooldown = time.Duration(testport.Threshold(int64(defaultBaseCooldown), int64(smallBaseCooldown)))
	}
	basePeriodic := cfg.BasePeriodic
	if basePeriodic <= 0 {
		basePeriodic = defaultBasePeriodic
	}
	watchdog := cfg.WatchdogTimeout
	if watchdog <= 0 {
		watchdog = defaultWatchdogTimeout
	}
	now := clk.Now()
	mono := clock.Monotonic()
	return &Shipper{
		store:                    cfg.Store,
		retention:                cfg.Retention,
		host:                     cfg.Host,
		clk:                      clk,
		logger:                   cfg.Logger,
		onFirstLag:               cfg.OnFirstLag,
		writerID:                 writerID,
		watermarksKey:            watermarksKey,
		walInterval:              walInterval,
		gcInterval:               gcInterval,
		baseMinBytes:             baseMinBytes,
		baseCooldown:             baseCooldown,
		basePeriodic:             basePeriodic,
		watchdogTimeout:          watchdog,
		listPageSize:             objstore.MaxListPageSize,
		marker:                   markerUnverified{},
		lastShardSendAt:          map[ids.ShardID]time.Time{},
		shippedLSN:               map[ids.ShardID]logentry.LSN{},
		retainedBases:            map[ids.ShardID][]retainedBase{},
		highTime:                 map[ids.ShardID]opt.Val[time.Time]{},
		nextGen:                  map[ids.ShardID]backupfmt.BaseGen{},
		lastBase:                 map[ids.ShardID]baseRecord{},
		shippedWALBytesSinceBase: map[ids.ShardID]int64{},
		pendingBaseChecked:       map[ids.ShardID]bool{},
		forceBaseAdvance:         map[ids.ShardID]bool{},
		inFlightHashes:           map[[32]byte]int{},
		gcActiveRefs:             map[ids.ShardID]map[[32]byte]struct{}{},
		nextWALMono:              mono,
		nextGCWall:               now.Add(gcInterval),
		nextGCMono:               mono.Add(gcInterval),
	}, nil
}

// Attach binds the background task registered by the node.
func (s *Shipper) Attach(task *background.Task) {
	s.mu.Lock()
	s.task = task
	s.mu.Unlock()
}

// Start wakes the attached background task to begin recovery/shipping unless
// the shipper is halted on a foreign destination.
func (s *Shipper) Start() {
	s.mu.Lock()
	task := s.task
	_, halted := s.marker.(markerForeignHalted)
	closed := s.closed
	s.mu.Unlock()
	if task != nil && !halted && !closed {
		task.Wake()
	}
}

// Close stops the attached background task and releases any active held
// checkpoint and its in-flight hashes.
func (s *Shipper) Close() error {
	s.mu.Lock()
	s.closed = true
	task := s.task
	s.task = nil
	s.mu.Unlock()
	var err error
	if task != nil {
		if terr := task.Close(); terr != nil && !errors.Is(terr, context.Canceled) {
			err = fmt.Errorf("close the background task backup: %w", terr)
		}
	}
	s.mu.Lock()
	b := s.activeBase
	s.activeBase = nil
	s.activeGC = nil
	clear(s.gcActiveRefs)
	if b != nil {
		s.releaseInFlightLocked(b.hashes)
	}
	s.mu.Unlock()
	if b != nil && b.held != nil {
		err = errors.Join(err, b.held.Close())
	}
	return err
}

// Stats returns unshipped WAL bytes and the maximum lag across shards since
// their last completed send (None before the first completed send).
func (s *Shipper) Stats() (pendingWALBytes uint64, lag opt.Val[time.Duration]) {
	raw := s.host.UnshippedBytes()
	if raw > 0 {
		pendingWALBytes = uint64(raw)
	}
	s.mu.Lock()
	lastOpt := s.lastCompletedSendAt
	s.mu.Unlock()
	if last, ok := lastOpt.Get(); ok {
		lag = opt.Some(max(0, s.clk.Now().Sub(last)))
	}
	return pendingWALBytes, lag
}

func (s *Shipper) setHook(h testHook) {
	s.mu.Lock()
	s.hook = h
	s.mu.Unlock()
}

func (s *Shipper) fireHook(stage hookStage, shard ids.ShardID, key backupfmt.ObjectKey) {
	s.mu.Lock()
	h := s.hook
	s.mu.Unlock()
	if h != nil {
		h(stage, shard, key)
	}
}

func (s *Shipper) anyFailingLocked() bool {
	for _, f := range s.failingSubsys {
		if f {
			return true
		}
	}
	return false
}

func (s *Shipper) noteFailure(ctx context.Context, subsys failureSubsystem) {
	pending := uint64(max(0, s.host.UnshippedBytes()))
	s.mu.Lock()
	wasFailing := s.anyFailingLocked()
	s.failingSubsys[subsys] = true
	emit := !wasFailing
	s.mu.Unlock()
	if emit && s.logger != nil {
		s.logger.Log(ctx, events.BackupFailing(pending))
	}
}

func (s *Shipper) noteSuccess(ctx context.Context, subsys failureSubsystem) {
	pending := uint64(max(0, s.host.UnshippedBytes()))
	s.mu.Lock()
	wasFailing := s.anyFailingLocked()
	s.failingSubsys[subsys] = false
	emit := wasFailing && !s.anyFailingLocked()
	s.mu.Unlock()
	if emit && s.logger != nil {
		s.logger.Log(ctx, events.BackupRecovered(pending))
	}
}

func (s *Shipper) recordShardSendCompleted(allShardIDs, completedIDs []ids.ShardID, completedAt time.Time) {
	s.mu.Lock()
	for _, id := range completedIDs {
		s.lastShardSendAt[id] = completedAt
	}
	allSeen := len(allShardIDs) > 0
	var oldest time.Time
	for i, id := range allShardIDs {
		t, ok := s.lastShardSendAt[id]
		if !ok {
			allSeen = false
			break
		}
		if i == 0 || t.Before(oldest) {
			oldest = t
		}
	}
	var notifyFirst bool
	if allSeen {
		s.lastCompletedSendAt = opt.Some(oldest)
		if !s.lagReported {
			s.lagReported = true
			notifyFirst = true
		}
	}
	s.mu.Unlock()
	if notifyFirst && s.onFirstLag != nil {
		s.onFirstLag()
	}
}

func (s *Shipper) addInFlightLocked(digest [32]byte) {
	s.inFlightHashes[digest]++
}

func (s *Shipper) releaseInFlightLocked(hashes map[[32]byte]struct{}) {
	for h := range hashes {
		if n := s.inFlightHashes[h]; n <= 1 {
			delete(s.inFlightHashes, h)
		} else {
			s.inFlightHashes[h] = n - 1
		}
	}
}

func (s *Shipper) pruneRetainedBasesLocked(shard ids.ShardID, upTo logentry.LSN) {
	list := s.retainedBases[shard]
	i := 0
	for i < len(list) && list[i].lsn <= upTo {
		i++
	}
	if i == len(list) {
		delete(s.retainedBases, shard)
		return
	}
	if i > 0 {
		s.retainedBases[shard] = slices.Clone(list[i:])
	}
}

func (s *Shipper) gcReadyLocked(now, mono time.Time) bool {
	return s.activeGC != nil || s.gcDue || !now.Before(s.nextGCWall) || !mono.Before(s.nextGCMono)
}

func (s *Shipper) enqueueBaseLocked(shard ids.ShardID) {
	if s.activeBase != nil && s.activeBase.shard == shard {
		return
	}
	if slices.Contains(s.baseQueue, shard) {
		return
	}
	s.baseQueue = append(s.baseQueue, shard)
}

func (s *Shipper) baseDueLocked(shard ids.ShardID, now, mono time.Time) (due, advanceOnDone bool) {
	last, hasBase := s.lastBase[shard]
	if !hasBase {
		return true, s.shippedLSN[shard] == 0
	}
	if s.forceBaseAdvance[shard] {
		return true, true
	}
	if now.Sub(last.cut.wall) >= s.basePeriodic || mono.Sub(last.cut.mono) >= s.basePeriodic {
		return true, false
	}
	threshold := max(last.liveBytes, s.baseMinBytes)
	cooled := now.Sub(last.uploaded.wall) >= s.baseCooldown || mono.Sub(last.uploaded.mono) >= s.baseCooldown
	if s.shippedWALBytesSinceBase[shard] > threshold && cooled {
		return true, false
	}
	return false, false
}

// Step executes one bounded unit of backup work (marker retry, restart
// recovery, WAL pass, base upload part, or retention GC step) and returns the
// next wake schedule. It never returns a non-nil error for transient
// destination failures; those are logged once via backup_failing and retried.
func (s *Shipper) Step(ctx context.Context) (background.Next, error) {
	if ctx.Err() != nil {
		return background.Next{}, ctx.Err()
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return background.Next{}, nil
	}
	ms := s.marker
	recovered := s.recovered
	walActive := s.activeWAL != nil
	baseActive := s.activeBase != nil
	hasQueuedBase := len(s.baseQueue) > 0
	nextWALMono := s.nextWALMono
	s.mu.Unlock()

	switch ms.(type) {
	case markerUnverified:
		if err := s.verifyMarkerOnce(ctx, false); err != nil {
			if ctx.Err() != nil {
				return background.Next{}, ctx.Err()
			}
			s.noteFailure(ctx, subsysMarker)
		}
		s.mu.Lock()
		_, halted := s.marker.(markerForeignHalted)
		_, verified := s.marker.(markerVerified)
		s.mu.Unlock()
		if halted {
			return background.Next{}, nil
		}
		if verified {
			return background.Next{More: true}, nil
		}
		return background.Next{After: s.walInterval}, nil
	case markerForeignHalted:
		return background.Next{}, nil
	case markerVerified:
	}

	if !recovered {
		if _, err := s.stepRecovery(ctx); err != nil {
			if ctx.Err() != nil {
				return background.Next{}, ctx.Err()
			}
			s.noteFailure(ctx, subsysRecovery)
			return background.Next{After: s.walInterval}, nil
		}
		return background.Next{More: true}, nil
	}

	mono := clock.Monotonic()
	now := s.clk.Now()

	if walActive || !mono.Before(nextWALMono) {
		more, err := s.stepWAL(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return background.Next{}, ctx.Err()
			}
			s.noteFailure(ctx, subsysWAL)
			s.mu.Lock()
			s.activeWAL = nil
			s.nextWALMono = clock.Monotonic().Add(s.walInterval)
			s.mu.Unlock()
			return background.Next{After: s.walInterval}, nil
		}
		if more {
			return background.Next{More: true}, nil
		}
		diskFull := s.host.IsDiskFull()
		nowAfter := s.clk.Now()
		monoAfter := clock.Monotonic()
		s.mu.Lock()
		s.nextWALMono = monoAfter.Add(s.walInterval)
		if nowAfter.Before(s.nextGCWall.Add(-s.gcInterval)) {
			s.nextGCWall = nowAfter.Add(s.gcInterval)
		}
		hasWork := s.activeBase != nil || (len(s.baseQueue) > 0 && !diskFull) || s.gcReadyLocked(nowAfter, monoAfter)
		s.mu.Unlock()
		if hasWork {
			return background.Next{More: true}, nil
		}
		return background.Next{After: s.walInterval}, nil
	}

	diskFull := s.host.IsDiskFull()
	if baseActive || (hasQueuedBase && !diskFull) {
		more, err := s.stepBase(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return background.Next{}, ctx.Err()
			}
			if !errors.Is(err, errBaseDeferredDiskFull) {
				s.noteFailure(ctx, subsysBase)
				return background.Next{After: s.walInterval}, nil
			}
			// DISK_FULL deferral is not a destination failure; yield to GC.
		} else {
			if more {
				return background.Next{More: true}, nil
			}
			return s.nextAfterWork(), nil
		}
	}

	s.mu.Lock()
	if now.Before(s.nextGCWall.Add(-s.gcInterval)) {
		s.nextGCWall = now.Add(s.gcInterval)
	}
	gcReady := s.gcReadyLocked(now, mono)
	s.mu.Unlock()
	if gcReady {
		more, err := s.stepGC(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return background.Next{}, ctx.Err()
			}
			s.noteFailure(ctx, subsysGC)
			s.mu.Lock()
			s.activeGC = nil
			clear(s.gcActiveRefs)
			s.gcDue = true
			s.nextGCWall = s.clk.Now().Add(s.gcInterval)
			s.nextGCMono = clock.Monotonic().Add(s.gcInterval)
			s.mu.Unlock()
			return background.Next{After: s.walInterval}, nil
		}
		if more {
			return background.Next{More: true}, nil
		}
		s.mu.Lock()
		s.nextGCWall = s.clk.Now().Add(s.gcInterval)
		s.nextGCMono = clock.Monotonic().Add(s.gcInterval)
		s.mu.Unlock()
		s.noteSuccess(ctx, subsysGC)
		return s.nextAfterWork(), nil
	}

	return s.nextAfterWork(), nil
}

func (s *Shipper) nextAfterWork() background.Next {
	diskFull := s.host.IsDiskFull()
	now := s.clk.Now()
	mono := clock.Monotonic()
	s.mu.Lock()
	defer s.mu.Unlock()
	if now.Before(s.nextGCWall.Add(-s.gcInterval)) {
		s.nextGCWall = now.Add(s.gcInterval)
	}
	if s.activeBase != nil || (len(s.baseQueue) > 0 && !diskFull) || s.gcReadyLocked(now, mono) || s.activeWAL != nil {
		return background.Next{More: true}
	}
	rem := s.nextWALMono.Sub(mono)
	if rem <= 0 {
		return background.Next{More: true}
	}
	return background.Next{After: rem}
}
