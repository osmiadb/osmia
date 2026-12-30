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
	"github.com/osmiadb/osmia/internal/backup/internal/ledger"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

const (
	defaultWALInterval = time.Second
	// defaultKeepaliveInterval is how often a database without new entries
	// writes a commit that advances only the cut time, so that its restorable
	// time moves forward and a copy started later is refused.
	defaultKeepaliveInterval = time.Minute
	smallKeepaliveInterval   = time.Second
	defaultGCInterval        = time.Hour
	// defaultGCGrace is the time between a Close item in the log and the
	// deletion of objects closed by it.
	defaultGCGrace = time.Hour
	// lookInterval is how often the server checks the destination log.
	lookInterval           = 5 * time.Second
	defaultBaseMinBytes    = int64(4 << 20)
	defaultBaseCooldown    = 5 * time.Minute
	smallBaseCooldown      = time.Second
	defaultBasePeriodic    = 156 * time.Hour
	defaultWatchdogTimeout = 2 * time.Minute
	maxWALObjectBytes      = 8 << 20

	defectBackupSkipsWALFrame        = testport.BackupSkipsWALFrame
	defectBackupReleasesWithoutProof = testport.BackupReleasesWithoutProof
	defectRestoreSkipsRefLSN         = testport.RestoreSkipsRefLSN
)

func defectOn(name string) bool { return testport.Enabled && testport.Defect(name) }

// HaltReason identifies why backup shipping and retention stopped permanently
// while the server keeps serving requests.
type HaltReason uint8

const (
	// HaltHistoryConflict indicates that another writer took the next commit
	// position or the destination moved past this data directory.
	HaltHistoryConflict HaltReason = iota + 1
	// HaltDestinationMissing indicates that confirmed log or commit records
	// disappeared from the destination.
	HaltDestinationMissing
	// HaltDestinationInUse indicates that the destination belongs to another
	// database, another branch, or an incompatible format.
	HaltDestinationInUse
)

// String returns the system.server backup_halt_reason string for r.
func (r HaltReason) String() string {
	switch r {
	case HaltHistoryConflict:
		return "HISTORY_CONFLICT"
	case HaltDestinationMissing:
		return "DESTINATION_MISSING"
	case HaltDestinationInUse:
		return "DESTINATION_IN_USE"
	}
	return ""
}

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

// RecordFile is the name of the durable backup ledger record inside the data
// directory.
const RecordFile = "backup-state"

// Options carries the destination store, canonical URL, and retention period
// supplied by bootstrap.
type Options struct {
	Store objstore.Store
	// URL names the destination in the data directory record, without
	// credentials.
	URL       string
	DataDir   string
	Retention time.Duration
	// Records shares an already-created RecordStore for the data directory.
	// When nil, the node creates one for <dir>/backup-state.
	Records *RecordStore
	// LastSend bounds the last send of a server that stops. nil sets no bound.
	LastSend func(ctx context.Context) (context.Context, context.CancelFunc)
}

// CheckpointFile identifies one file pinned by a HeldCheckpoint.
type CheckpointFile struct {
	Path string
	Size int64
}

// HeldCheckpoint is the narrow interface over one shard's pinned checkpoint
// files. A file passes Check before the backup or a clone uses its checksums,
// and Open gives the last byte of the file only when all its bytes have the
// checksums that Check returned. Check calls mayRead before each read, and ends
// with its error.
type HeldCheckpoint interface {
	LSN() logentry.LSN
	LeaderTime() opt.Val[ids.Stamp]
	CatalogVersion() logentry.LSN
	Files() []CheckpointFile
	Check(path string, mayRead func() error) (statemachine.FileSums, error)
	Open(path string, sums statemachine.FileSums) (io.Reader, error)
	Close() error
}

// Record is the durable place of the ledger record in the data directory.
type Record = ledger.Local

// RecordStore owns the backup record file in one open data directory.
type RecordStore = ledger.RecordStore

// NewRecordStore returns a RecordStore backed by local. It performs no I/O
// until first use and loads the file once.
func NewRecordStore(local Record) *RecordStore {
	return ledger.NewRecordStore(local)
}

// Host supplies the node operations that Shipper needs without depending on
// package node.
type Host interface {
	DatabaseHistory() opt.Val[ids.DatabaseHistory]
	ShardIDs() []ids.ShardID
	// CloseCut returns one time for all shards. Every entry up to it is
	// committed, and no later entry has a time up to it.
	CloseCut(ctx context.Context) (time.Time, error)
	ScanShardRange(ctx context.Context, shardID ids.ShardID, afterLSN, upToLSN logentry.LSN, fn func(logentry.LSN, []byte) error) error
	AdvanceWatermarkFloor(t time.Time) error
	// CommittedLSN returns the last committed LSN of the shard, which is
	// durable on this node.
	CommittedLSN(shardID ids.ShardID) (logentry.LSN, error)
	MarkShipped(shardID ids.ShardID, lsn logentry.LSN) error
	UnshippedBytes() int64
	HoldShardCheckpoint(ctx context.Context, shardID ids.ShardID) (HeldCheckpoint, error)
	ShardMapEpoch() ids.ShardMapEpoch
	IsDiskFull() bool
}

// Config configures a Shipper.
type Config struct {
	Store     objstore.Store
	URL       string
	DataDir   string
	Retention time.Duration
	// Records is the sole owner of the backup record file in the data directory.
	Records *RecordStore
	Host    Host
	Clock   clock.Clock
	Logger  *logging.Logger
	// OnFirstLag runs outside Shipper.mu once after the first restorable
	// commit completes and backup_lag becomes non-NULL.
	OnFirstLag func()
	// LastSend bounds SendRest. nil sets no bound.
	LastSend func(ctx context.Context) (context.Context, context.CancelFunc)

	// Optional overrides for unit tests; zero selects defaults.
	WALInterval       time.Duration
	KeepaliveInterval time.Duration
	GCInterval        time.Duration
	GCGrace           time.Duration
	BaseMinBytes      int64
	BaseCooldown      time.Duration
	BasePeriodic      time.Duration
	WatchdogTimeout   time.Duration
}

// Stats holds the live backup status reported to system.server and /metrics.
type Stats struct {
	PendingWALBytes uint64
	Lag             opt.Val[time.Duration]
	HaltReason      opt.Val[HaltReason]
	RestorableFrom  opt.Val[time.Time]
	RestorableTo    opt.Val[time.Time]
	Unrestorable    bool
}

type failureSubsystem uint8

const (
	subsysRecovery failureSubsystem = iota
	subsysLook
	subsysRange
	subsysWAL
	subsysBase
	subsysGC
	subsysCount
)

type adoptMode uint8

const (
	adoptBoot adoptMode = iota
	adoptSettle
	adoptCommit
)

// baseCut is the instant at which a base checkpoint was cut. The periodic
// cadence is measured from it, and the manifest of a checkpoint without an
// entry has it as the cut time. It is read once, before the checkpoint is held.
type baseCut struct {
	wall time.Time
	mono time.Time
}

// baseUploaded is the instant at which the upload of a base ended. The
// cooldown is measured from it so retention GC gets its turn after a slow
// upload.
type baseUploaded struct {
	wall time.Time
	mono time.Time
}

// instant pairs a reading of the node wall clock (UTC) and the monotonic
// clock. All clock reads in Shipper go through Shipper.now.
type instant struct {
	wall time.Time
	mono time.Time
}

func (i instant) add(d time.Duration) instant {
	return instant{wall: i.wall.Add(d), mono: i.mono.Add(d)}
}

func (i instant) reached(now instant) bool {
	return !now.wall.Before(i.wall) || !now.mono.Before(i.mono)
}

func (i instant) until(now instant) time.Duration {
	return min(max(0, i.wall.Sub(now.wall)), max(0, i.mono.Sub(now.mono)))
}

type baseRecord struct {
	cut       baseCut
	uploaded  baseUploaded
	liveBytes int64
}

type uploadedBase struct {
	base            backupfmt.ShardBase
	postCutWALBytes int64
}

type hookStage uint8

const (
	hookAfterBaseFileUpload hookStage = iota + 1
	hookBeforeBaseManifestWrite
	hookBeforeGCDelete
	hookAfterWALPass
)

type testHook func(stage hookStage, shard ids.ShardID, key backupfmt.ObjectKey)

type restorableCutCache struct {
	place backupfmt.Place
	cut   backupfmt.UnixNanos
}

type localBehindError struct {
	shard  ids.ShardID
	remote logentry.LSN
	local  logentry.LSN
}

func (e *localBehindError) Error() string {
	return fmt.Sprintf("backup destination has shard %q up to LSN %d, and this data directory ends at LSN %d", e.shard, e.remote, e.local)
}

// Shipper decides when a WAL pass, a base, and retention run, and what they
// send. The ledger decides what the destination holds. Only the steps of the
// single maintenance task use the fields before mu.
type Shipper struct {
	store             objstore.Store
	destName          string
	dataDir           string
	records           *RecordStore
	retention         time.Duration
	host              Host
	clk               clock.Clock
	logger            *logging.Logger
	onFirstLag        func()
	lastSend          func(ctx context.Context) (context.Context, context.CancelFunc)
	walInterval       time.Duration
	keepaliveInterval time.Duration
	gcInterval        time.Duration
	gcGrace           time.Duration
	baseMinBytes      int64
	baseCooldown      time.Duration
	basePeriodic      time.Duration
	watchdogTimeout   time.Duration

	led *ledger.Ledger
	// ends, bytes, and holes are the ones of the last commit.
	ends  map[ids.ShardID]logentry.LSN
	bytes map[ids.ShardID]int64
	holes map[ids.ShardID]logentry.LSN
	// uploaded holds bases at the destination that no commit names yet.
	uploaded      []*uploadedBase
	startedMono   time.Time
	written       instant
	pass          *walPass
	base          *baseUploadState
	baseQueue     []ids.ShardID
	lastBase      map[ids.ShardID]baseRecord
	gc            *gcPass
	nextWAL       instant
	nextGC        instant
	nextLook      instant
	pendingCloses []backupfmt.CloseItem
	// resolveRangePending triggers a one-time History.Oldest/OldestTime read
	// at low priority after a restart before any Close item.
	resolveRangePending bool
	nextRange           instant
	cachedOldestTime    opt.Val[backupfmt.UnixNanos]
	cachedRestorableTo  opt.Val[restorableCutCache]

	mu             sync.Mutex
	task           *background.Task
	hook           testHook
	haltReason     opt.Val[HaltReason]
	failingSubsys  [subsysCount]bool
	lagReported    bool
	lastCompleted  opt.Val[time.Time]
	restorableFrom opt.Val[time.Time]
	restorableTo   opt.Val[time.Time]
	unrestorable   bool
	closed         bool
}

func orDefault[T ~int64](v, def T) T {
	if v <= 0 {
		return def
	}
	return v
}

// New constructs a Shipper that has not contacted the destination yet.
func New(cfg Config) (*Shipper, error) {
	if cfg.Store == nil {
		return nil, errors.New("new backup shipper: store is nil")
	}
	if cfg.Records == nil {
		return nil, errors.New("new backup shipper: records is nil")
	}
	if cfg.Host == nil {
		return nil, errors.New("new backup shipper: host is nil")
	}
	if cfg.Retention < time.Second {
		return nil, fmt.Errorf("new backup shipper: retention %s must be at least 1s", cfg.Retention)
	}
	clk := cfg.Clock
	if clk == nil {
		clk = clock.Real{}
	}
	led := ledger.New(cfg.Store, cfg.Records, cfg.URL)
	small := func(release, s time.Duration) time.Duration {
		return time.Duration(testport.Threshold(int64(release), int64(s)))
	}
	s := &Shipper{
		store: cfg.Store, destName: cfg.URL, dataDir: cfg.DataDir, records: cfg.Records, retention: cfg.Retention, host: cfg.Host, clk: clk, logger: cfg.Logger,
		onFirstLag: cfg.OnFirstLag, lastSend: cfg.LastSend, led: led,
		walInterval:       orDefault(cfg.WALInterval, defaultWALInterval),
		keepaliveInterval: orDefault(cfg.KeepaliveInterval, small(defaultKeepaliveInterval, smallKeepaliveInterval)),
		gcInterval:        orDefault(cfg.GCInterval, defaultGCInterval),
		gcGrace:           orDefault(cfg.GCGrace, defaultGCGrace),
		baseMinBytes:      orDefault(cfg.BaseMinBytes, defaultBaseMinBytes),
		baseCooldown:      orDefault(cfg.BaseCooldown, small(defaultBaseCooldown, smallBaseCooldown)),
		basePeriodic:      orDefault(cfg.BasePeriodic, defaultBasePeriodic),
		watchdogTimeout:   orDefault(cfg.WatchdogTimeout, defaultWatchdogTimeout),
		ends:              map[ids.ShardID]logentry.LSN{},
		bytes:             map[ids.ShardID]int64{},
		holes:             map[ids.ShardID]logentry.LSN{},
		lastBase:          map[ids.ShardID]baseRecord{},
	}
	led.SetOnClose(func(c backupfmt.CloseItem) {
		s.pendingCloses = append(s.pendingCloses, c)
	})
	now := s.now()
	s.startedMono = now.mono
	s.nextWAL, s.nextLook = now, now
	// The first retention round sweeps what an earlier process left.
	s.nextGC = now
	return s, nil
}

// now is the single place where Shipper reads the node wall clock and the
// monotonic clock.
func (s *Shipper) now() instant {
	return instant{wall: s.clk.Now().UTC(), mono: clock.Monotonic()}
}

// Attach binds the background task registered by the node.
func (s *Shipper) Attach(task *background.Task) {
	s.mu.Lock()
	s.task = task
	s.mu.Unlock()
}

// Start wakes the attached background task unless the shipper is halted or
// closed.
func (s *Shipper) Start() {
	s.mu.Lock()
	task := s.task
	idle := s.haltReason.IsSome() || s.closed
	s.mu.Unlock()
	if task != nil && !idle {
		task.Wake()
	}
}

// Claim claims the backup destination for a database that does not yet have an
// identity in Meta, sharing this Shipper's store, URL, record store, clock, and
// logger.
func (s *Shipper) Claim(ctx context.Context, fsys vfs.FS, dir string) (ids.DatabaseHistory, error) {
	return Claim(ctx, ClaimConfig{
		Store:   s.store,
		URL:     s.destName,
		Records: s.records,
		FS:      fsys,
		Dir:     dir,
		Clock:   s.clk,
		Logger:  s.logger,
	})
}

// Close stops the attached background task and releases any active held
// checkpoint.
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
	return errors.Join(err, s.releaseBase())
}

// releaseBase releases the checkpoint of the active base without contacting
// the destination.
func (s *Shipper) releaseBase() error {
	b := s.base
	s.base = nil
	if b == nil {
		return nil
	}
	return b.held.Close()
}

// CloseCutFunc closes a cut, as Host.CloseCut does.
type CloseCutFunc func(ctx context.Context) (time.Time, error)

// SendRest sends what a restore needs and the destination still lacks, after
// Close, for a server that stops: the remaining WAL, and a base of each shard
// that has none or has a WAL gap. When shipping was already permanently halted,
// SendRest sends nothing, emits no backup_behind_at_stop event, and leaves the
// halt reason intact. Otherwise it ends when a restorable commit is proved by
// a look, at the first failure, or when the context of Config.LastSend ends.
// When it finds a newer history, it returns *TakenOverError, whose stop writes
// backup_superseded, and logs nothing itself. After any other failure at the
// destination, it logs backup_behind_at_stop.
func (s *Shipper) SendRest(ctx context.Context, closeCut CloseCutFunc) error {
	s.mu.Lock()
	halted := s.haltReason.IsSome()
	s.mu.Unlock()
	if halted {
		return s.releaseBase()
	}
	if s.lastSend != nil {
		var cancel context.CancelFunc
		ctx, cancel = s.lastSend(ctx)
		defer cancel()
	}
	err := s.sendRest(ctx, closeCut)
	cerr := s.releaseBase()
	if localFailure(err) {
		return errors.Join(err, cerr)
	}
	// backup_behind_at_stop says that the next run sends the rest, and a
	// server with a newer history has none.
	if end := s.takenOver(err); end != nil {
		return errors.Join(end, cerr)
	}
	if reason, _, ok := s.classifyRefusal(err); ok {
		s.logRefusal(ctx, reason, err)
		s.mu.Lock()
		s.haltReason = opt.Some(reason)
		s.mu.Unlock()
	}
	if err != nil && s.logger != nil {
		s.logger.Log(ctx, events.BackupBehindAtStop(uint64(max(0, s.host.UnshippedBytes()))))
	}
	return cerr
}

func (s *Shipper) needsBaseAtStop(id ids.ShardID) bool {
	if hole, hasHole := s.holes[id]; hasHole {
		return !slices.ContainsFunc(s.uploaded, func(u *uploadedBase) bool {
			return u.base.ShardID == id && u.base.CheckpointLSN >= hole
		})
	}
	if baseOf(s.led.State(), id).IsSome() {
		return false
	}
	return !slices.ContainsFunc(s.uploaded, func(u *uploadedBase) bool {
		return u.base.ShardID == id
	})
}

func (s *Shipper) sendRest(ctx context.Context, closeCut CloseCutFunc) error {
	s.pass = nil
	s.baseQueue = nil
	if !s.led.Ready() {
		if err := s.check(ctx); err != nil {
			return err
		}
	}
	// Round 0 commits the remaining WAL; if unrestorable, missing or
	// gap-covering bases upload next. Round 1 commits those bases, and round
	// 2 runs only when an uploaded base (such as an empty shard's base cut
	// after round 0) waited for round 1's cut time to enter state.
	for round := range 3 {
		cut, err := closeCut(ctx)
		if err != nil {
			return err
		}
		s.startPass(cut, true)
		for s.pass != nil {
			if err := s.stepPass(ctx); err != nil {
				return err
			}
		}
		if last, ok := s.led.Last().Get(); ok && last.Commit.Restorable {
			return s.look(ctx)
		}
		switch round {
		case 0:
			s.baseQueue = slices.DeleteFunc(s.host.ShardIDs(), func(id ids.ShardID) bool {
				return !s.needsBaseAtStop(id)
			})
			for len(s.baseQueue) > 0 || s.base != nil {
				if _, err := s.stepBase(ctx); err != nil {
					return err
				}
			}
		case 1:
			if len(s.uploaded) == 0 {
				return errors.New("the last commit does not have every entry")
			}
		case 2:
			return errors.New("the last commit does not have every entry")
		}
	}
	return errors.New("the last commit does not have every entry")
}

// Stats returns unshipped WAL bytes, lag, permanent halt reason, current
// restorable range, and unrestorable gap state.
func (s *Shipper) Stats() Stats {
	raw := s.host.UnshippedBytes()
	var pendingWAL uint64
	if raw > 0 {
		pendingWAL = uint64(raw)
	}
	s.mu.Lock()
	lastOpt := s.lastCompleted
	halt := s.haltReason
	from := s.restorableFrom
	to := s.restorableTo
	unrestorable := s.unrestorable
	s.mu.Unlock()
	var lag opt.Val[time.Duration]
	if last, ok := lastOpt.Get(); ok {
		lag = opt.Some(max(0, s.now().wall.Sub(last)))
	}
	return Stats{
		PendingWALBytes: pendingWAL,
		Lag:             lag,
		HaltReason:      halt,
		RestorableFrom:  from,
		RestorableTo:    to,
		Unrestorable:    unrestorable,
	}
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

// noteComplete records that the destination had every entry at time at.
func (s *Shipper) noteComplete(at time.Time) {
	s.mu.Lock()
	s.lastCompleted = opt.Some(at)
	first := !s.lagReported
	s.lagReported = true
	s.mu.Unlock()
	if first && s.onFirstLag != nil {
		s.onFirstLag()
	}
}

func (s *Shipper) ownDBID() opt.Val[ids.DatabaseID] {
	if dh, ok := s.host.DatabaseHistory().Get(); ok {
		return opt.Some(dh.DatabaseID())
	}
	if known, ok := s.led.Item(); ok {
		return opt.Some(known.Item.ItemIdentity().DatabaseID())
	}
	return opt.None[ids.DatabaseID]()
}

func (s *Shipper) ownDBIDMsg() dberr.Msg {
	if id, ok := s.ownDBID().Get(); ok {
		return dberr.Sprintf("%s", dberr.IdentOf(id))
	}
	return dberr.Sprintf("unknown")
}

func shardMsg(id ids.ShardID) dberr.Msg {
	if name, ok := shardmap.ShardNameOf(id); ok {
		return dberr.Sprintf("%s", dberr.IdentOf(name))
	}
	return dberr.Sprintf("unknown")
}

func formatEventTime(ns backupfmt.UnixNanos) dberr.Msg {
	t := time.Unix(0, int64(ns)).UTC()
	if t.Nanosecond() == 0 {
		return dberr.Sprintf("%04d-%02d-%02dT%02d:%02d:%02dZ", t.Year(), int(t.Month()), t.Day(), t.Hour(), t.Minute(), t.Second())
	}
	return dberr.Sprintf("%04d-%02d-%02dT%02d:%02d:%02d.%09dZ", t.Year(), int(t.Month()), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond())
}

func (s *Shipper) flushLedgerEvents(ctx context.Context) {
	if s.led.TakeNewDestination() && s.logger != nil {
		s.logger.Log(ctx, events.BackupDestinationChanged(s.ownDBIDMsg()))
	}
	if len(s.pendingCloses) == 0 {
		return
	}
	closes := s.pendingCloses
	s.pendingCloses = nil
	configured := backupfmt.DurationNanos(s.retention)
	for _, c := range closes {
		if c.Retention == configured || s.logger == nil {
			continue
		}
		cfgSec := uint64(max(0, configured) / backupfmt.DurationNanos(time.Second))
		closedSec := uint64(max(0, c.Retention) / backupfmt.DurationNanos(time.Second))
		s.logger.Log(ctx, events.BackupClosedWithDifferentRetention(
			cfgSec,
			closedSec,
			formatEventTime(c.WrittenAt),
			formatEventTime(c.Floor.OldestTime),
		))
	}
}

func (s *Shipper) enqueueBase(shard ids.ShardID) {
	if s.base != nil && s.base.shard == shard || slices.Contains(s.baseQueue, shard) ||
		slices.ContainsFunc(s.uploaded, func(u *uploadedBase) bool { return u.base.ShardID == shard }) {
		return
	}
	s.baseQueue = append(s.baseQueue, shard)
}

func (s *Shipper) baseDue(shard ids.ShardID, now instant) bool {
	last, ok := s.lastBase[shard]
	if _, hole := s.holes[shard]; !ok || hole {
		return true
	}
	if now.wall.Sub(last.cut.wall) >= s.basePeriodic || now.mono.Sub(last.cut.mono) >= s.basePeriodic {
		return true
	}
	cooled := now.wall.Sub(last.uploaded.wall) >= s.baseCooldown || now.mono.Sub(last.uploaded.mono) >= s.baseCooldown
	return s.bytes[shard] > max(last.liveBytes, s.baseMinBytes) && cooled
}

// check boots the ledger on first contact or settles any commit without an
// answer, then adopts the last commit state.
func (s *Shipper) check(ctx context.Context) error {
	if s.led.Booted() {
		if err := s.led.Settle(ctx); err != nil {
			return err
		}
		s.flushLedgerEvents(ctx)
		return s.adopt(ctx, adoptSettle, opt.None[ids.ShardID]())
	}
	if _, err := s.led.Load(); err != nil {
		return err
	}
	dh, ok := s.host.DatabaseHistory().Get()
	if !ok {
		return errors.New("check backup destination: database has no history identity")
	}
	now := s.now()
	if err := s.led.Boot(ctx, dh, now.wall); err != nil {
		return err
	}
	s.flushLedgerEvents(ctx)
	s.nextLook = s.now().add(lookInterval)
	return s.adopt(ctx, adoptBoot, opt.None[ids.ShardID]())
}

func allShardsHaveBases(state backupfmt.BaseState, shards []ids.ShardID) bool {
	if len(shards) == 0 {
		return false
	}
	for _, id := range shards {
		if !baseOf(state, id).IsSome() {
			return false
		}
	}
	return true
}

func (s *Shipper) syncUnrestorable(ctx context.Context, emit bool, newHoleShard opt.Val[ids.ShardID], last ledger.Commit) {
	s.mu.Lock()
	wasUnrestorable := s.unrestorable
	nowUnrestorable := len(s.holes) > 0 ||
		(!last.Commit.Restorable && (wasUnrestorable ||
			last.Commit.LastRestorable.IsSome() && allShardsHaveBases(s.led.State(), s.host.ShardIDs())))
	s.unrestorable = nowUnrestorable
	s.mu.Unlock()
	if !emit || s.logger == nil {
		return
	}
	if nowUnrestorable && !wasUnrestorable {
		var shard ids.ShardID
		if sh, ok := newHoleShard.Get(); ok {
			shard = sh
		} else {
			for id := range s.holes {
				if shard == "" || id < shard {
					shard = id
				}
			}
		}
		s.logger.Log(ctx, events.BackupUnrestorableStarted(shardMsg(shard)))
	} else if wasUnrestorable && !nowUnrestorable {
		s.logger.Log(ctx, events.BackupUnrestorableRecovered())
	}
}

// adopt refreshes in-memory commit state from ledger.
func (s *Shipper) adopt(ctx context.Context, mode adoptMode, newHoleShard opt.Val[ids.ShardID]) error {
	last, hasLast := s.led.Last().Get()
	clear(s.ends)
	clear(s.bytes)
	clear(s.holes)
	if !hasLast {
		s.mu.Lock()
		s.restorableFrom = opt.None[time.Time]()
		s.restorableTo = opt.None[time.Time]()
		s.unrestorable = false
		s.mu.Unlock()
		return nil
	}
	for _, e := range last.Commit.Ends {
		id := e.ShardID
		s.ends[id] = e.LSN
		s.bytes[id] = int64(e.WalBytesSinceBase)
		if h, hasHole := e.HoleLSN.Get(); hasHole {
			s.holes[id] = h
		}
		committed, err := s.host.CommittedLSN(id)
		if err != nil {
			return err
		}
		if committed < s.ends[id] {
			return &localBehindError{shard: id, remote: s.ends[id], local: committed}
		}
	}
	mono := s.now().mono
	for _, b := range s.led.State().Bases {
		taken := time.Unix(0, int64(b.TakenAt)).UTC()
		if old, ok := s.lastBase[b.ShardID]; !ok || taken.After(old.cut.wall) {
			s.lastBase[b.ShardID] = baseRecord{
				cut:       baseCut{wall: taken, mono: mono},
				uploaded:  baseUploaded{wall: taken, mono: mono},
				liveBytes: int64(b.LiveBytes),
			}
		}
		s.uploaded = slices.DeleteFunc(s.uploaded, func(u *uploadedBase) bool { return u.base.Manifest == b.Manifest })
	}
	fromKnown, toKnown := s.syncRestorableFromMemory(ctx, last)
	if mode != adoptCommit {
		needResolve := !fromKnown || (!toKnown && last.Commit.LastRestorable.IsSome())
		s.resolveRangePending = needResolve
		if needResolve {
			s.nextRange = instant{}
		}
	}
	s.syncUnrestorable(ctx, mode != adoptBoot, newHoleShard, last)
	return nil
}

func (s *Shipper) syncRestorableFromMemory(ctx context.Context, last ledger.Commit) (fromKnown, toKnown bool) {
	known, hasKnown := s.led.Item()
	var from opt.Val[time.Time]
	if hasKnown {
		if fl, hasFloor := known.Item.ItemFloor().Get(); hasFloor {
			s.cachedOldestTime = opt.None[backupfmt.UnixNanos]()
			from = opt.Some(time.Unix(0, int64(fl.OldestTime)).UTC())
		} else if cached, ok := s.cachedOldestTime.Get(); ok {
			from = opt.Some(time.Unix(0, int64(cached)).UTC())
		}
	}
	var to opt.Val[time.Time]
	if last.Commit.Restorable {
		s.cachedRestorableTo = opt.Some(restorableCutCache{place: last.Commit.Place, cut: last.Commit.CutTime})
		to = opt.Some(time.Unix(0, int64(last.Commit.CutTime)).UTC())
	} else if place, ok := last.Commit.LastRestorable.Get(); ok {
		if c, ok := s.cachedRestorableTo.Get(); ok && c.place == place {
			to = opt.Some(time.Unix(0, int64(c.cut)).UTC())
		}
	}
	s.mu.Lock()
	s.restorableFrom = from
	if to.IsSome() {
		s.restorableTo = to
	}
	fromKnown = s.restorableFrom.IsSome()
	toKnown = s.restorableTo.IsSome()
	s.mu.Unlock()
	if fromKnown && (toKnown || !last.Commit.LastRestorable.IsSome()) && s.resolveRangePending {
		s.resolveRangePending = false
		s.noteSuccess(ctx, subsysRange)
	}
	return fromKnown, toKnown
}

func (s *Shipper) updateRestorableRange(ctx context.Context, last ledger.Commit) error {
	known, hasKnown := s.led.Item()
	if !hasKnown {
		return nil
	}
	var to opt.Val[time.Time]
	if last.Commit.Restorable {
		s.cachedRestorableTo = opt.Some(restorableCutCache{place: last.Commit.Place, cut: last.Commit.CutTime})
		to = opt.Some(time.Unix(0, int64(last.Commit.CutTime)).UTC())
	} else if place, ok := last.Commit.LastRestorable.Get(); ok {
		if c, ok := s.cachedRestorableTo.Get(); ok && c.place == place {
			to = opt.Some(time.Unix(0, int64(c.cut)).UTC())
		} else {
			h, err := s.led.History()
			if err != nil {
				return err
			}
			at, err := h.Find(ctx, place)
			if err != nil {
				return err
			}
			s.cachedRestorableTo = opt.Some(restorableCutCache{place: place, cut: at.Commit.Commit.CutTime})
			to = opt.Some(time.Unix(0, int64(at.Commit.Commit.CutTime)).UTC())
		}
	}
	var from opt.Val[time.Time]
	if fl, hasFloor := known.Item.ItemFloor().Get(); hasFloor {
		s.cachedOldestTime = opt.None[backupfmt.UnixNanos]()
		from = opt.Some(time.Unix(0, int64(fl.OldestTime)).UTC())
	} else if cached, ok := s.cachedOldestTime.Get(); ok {
		from = opt.Some(time.Unix(0, int64(cached)).UTC())
	} else if to.IsSome() {
		h, err := s.led.History()
		if err != nil {
			return err
		}
		oldest, ok, err := h.Oldest(ctx)
		if err != nil {
			return err
		}
		if ok {
			t, err := h.OldestTime(ctx, opt.None[backupfmt.Place](), oldest)
			if err != nil {
				return err
			}
			s.cachedOldestTime = opt.Some(t)
			from = opt.Some(time.Unix(0, int64(t)).UTC())
		}
	}
	s.mu.Lock()
	s.restorableFrom = from
	s.restorableTo = to
	s.mu.Unlock()
	return nil
}

// look checks the destination log, proves made commits, and releases WAL for
// the proved commit.
func (s *Shipper) look(ctx context.Context) error {
	if err := s.led.Look(ctx); err != nil {
		return err
	}
	s.flushLedgerEvents(ctx)
	if last, ok := s.led.Last().Get(); ok {
		s.syncRestorableFromMemory(ctx, last)
	}
	return s.releaseEnds()
}

func (s *Shipper) releaseEnds() error {
	for id, lsn := range s.ends {
		if lsn == 0 {
			continue
		}
		if err := s.host.MarkShipped(id, lsn); err != nil {
			return err
		}
	}
	return nil
}

// classifyRefusal maps permanent destination failures to their HaltReason and
// operator guidance message.
func (s *Shipper) classifyRefusal(err error) (HaltReason, string, bool) {
	rawURL := s.destName
	if u, ok := objstore.URLOfName(s.destName); ok {
		rawURL = u
	}
	dir := s.dataDir
	takeoverCmd := func() string {
		if dir == "" {
			return fmt.Sprintf("osmia takeover --to %s", ledger.ShellQuote(rawURL))
		}
		return fmt.Sprintf("osmia takeover --to %s --data-dir %s", ledger.ShellQuote(rawURL), ledger.ShellQuote(dir))
	}
	restoreCmd := func() string {
		if dir == "" {
			return fmt.Sprintf("osmia restore --from %s", ledger.ShellQuote(rawURL))
		}
		return fmt.Sprintf("osmia restore --from %s --data-dir %s", ledger.ShellQuote(rawURL), ledger.ShellQuote(dir+"-restored"))
	}
	ownHistory := uint64(0)
	if dh, ok := s.host.DatabaseHistory().Get(); ok {
		ownHistory = uint64(dh.Number())
	}
	if _, ok := errors.AsType[*ledger.RestoredSourceError](err); ok {
		return HaltDestinationInUse, fmt.Sprintf("this data directory was restored from backup destination %q, and has not taken it over To make THIS data directory the active history there: %s", s.destName, takeoverCmd()), true
	}
	if e, ok := errors.AsType[*ledger.OldFormatError](err); ok {
		return HaltDestinationInUse, fmt.Sprintf("backup destination %q holds a backup of an incompatible format; specify a new empty --backup-url (%s)", s.destName, e.Error()), true
	}
	if e, ok := errors.AsType[*ledger.ForeignDatabaseError](err); ok {
		ownStr := "unknown"
		if id, ok := s.ownDBID().Get(); ok {
			ownStr = id.String()
		}
		return HaltDestinationInUse, fmt.Sprintf("backup destination %q belongs to database %s, not to database %s of this data directory; specify a new empty --backup-url", s.destName, e.Owner, ownStr), true
	}
	if e, ok := errors.AsType[*ledger.OtherBranchError](err); ok {
		return HaltDestinationInUse, fmt.Sprintf("backup destination %q holds another branch of database %s (history %d there, history %d here); specify a new empty --backup-url", s.destName, e.Own.DatabaseID(), e.Found.Number(), e.Own.Number()), true
	}
	if e, ok := errors.AsType[*ledger.OtherWriterError](err); ok {
		if e.Kind == ledger.OtherWriterClosed {
			return HaltHistoryConflict, fmt.Sprintf("the last confirmed backup of this data directory is no longer kept at backup destination %q To make THIS data directory the new active history (discards everything at the destination): %s To restore from the backup destination into a new directory instead: %s", s.destName, takeoverCmd(), restoreCmd()), true
		}
		return HaltHistoryConflict, fmt.Sprintf("backup destination %q advanced past this data directory in history %d To make THIS data directory the new active history (discards what the other writer sent after your last confirmed backup): %s To restore from the backup destination into a new directory instead: %s", s.destName, ownHistory, takeoverCmd(), restoreCmd()), true
	}
	if _, ok := errors.AsType[*localBehindError](err); ok {
		return HaltHistoryConflict, fmt.Sprintf("backup destination %q advanced past this data directory in history %d To make THIS data directory the new active history (discards what the other writer sent after your last confirmed backup): %s To restore from the backup destination into a new directory instead: %s", s.destName, ownHistory, takeoverCmd(), restoreCmd()), true
	}
	if e, ok := errors.AsType[*ledger.LostError](err); ok {
		return HaltDestinationMissing, fmt.Sprintf("backup destination %q lost records that this data directory confirmed there (check mount, bucket, endpoint, and rules that delete old files; to start a fresh backup intentionally, specify a new --backup-url): %s", s.destName, e.Error()), true
	}
	return 0, "", false
}

func localFailure(err error) bool {
	return errors.Is(err, diskerr.ErrDataCorrupted) || errors.Is(err, diskerr.ErrWriteFailed)
}

// DestinationError reports a destination that this database must not use. It
// stops server startup with exit code 3.
type DestinationError struct {
	Msg string
	Err error
}

func (e *DestinationError) Error() string { return e.Msg }
func (e *DestinationError) Unwrap() error { return e.Err }

// TakenOverError stops a server whose database has a newer history. It
// implements halt.Ended.
type TakenOverError struct {
	DatabaseID ids.DatabaseID
	OwnHistory ids.HistoryNumber
	NewHistory ids.HistoryNumber
}

func (e *TakenOverError) Error() string {
	return dberr.Sprintf("another data directory took over database %s from history %d as history %d",
		dberr.IdentOf(e.DatabaseID), e.OwnHistory, e.NewHistory).String()
}

// StopRecord returns the line of the stop.
func (e *TakenOverError) StopRecord() events.Record {
	return events.BackupSuperseded(
		dberr.Sprintf("%s", dberr.IdentOf(e.DatabaseID)),
		uint64(e.OwnHistory),
		uint64(e.NewHistory),
	)
}

// takenOver returns the error that stops the server when err reports that the
// database has a newer history, or nil.
func (s *Shipper) takenOver(err error) *TakenOverError {
	e, ok := errors.AsType[*ledger.SupersededError](err)
	if !ok {
		return nil
	}
	return &TakenOverError{
		DatabaseID: e.Own.DatabaseID(),
		OwnHistory: e.Own.Number(),
		NewHistory: e.Found.Number(),
	}
}

// VerifyDestinationAtBoot checks the destination before autonomous workers
// start. A destination that cannot be reached allows an existing database to
// start and defers the check to background steps, unless a durable superseded
// mark matches the current database identity.
func (s *Shipper) VerifyDestinationAtBoot(ctx context.Context) error {
	err := s.check(ctx)
	if err == nil || ctx.Err() != nil || localFailure(err) {
		return err
	}
	if errors.Is(err, objstore.ErrConditionalCreateUnsupported) {
		return &DestinationError{
			Msg: "backup destination does not support conditional create (If-None-Match: *); set --backup-url to a destination that supports conditional create",
			Err: err,
		}
	}
	if end := s.takenOver(err); end != nil {
		if s.logger != nil {
			s.logger.Log(ctx, end.StopRecord())
		}
		return &DestinationError{
			Msg: fmt.Sprintf("backup destination %q has already moved on to history %d; this directory belongs to history %d and cannot start or take over this destination (use the new server, or specify a new empty --backup-url to run this directory as a separate branch)",
				s.destName, end.NewHistory, end.OwnHistory),
			Err: err,
		}
	}
	if reason, msg, ok := s.classifyRefusal(err); ok {
		s.logRefusal(ctx, reason, err)
		s.mu.Lock()
		s.haltReason = opt.Some(reason)
		s.mu.Unlock()
		return &DestinationError{Msg: msg, Err: err}
	}
	if dh, ok := s.host.DatabaseHistory().Get(); ok {
		if m, marked := s.led.Superseded(dh); marked {
			return &DestinationError{
				Msg: fmt.Sprintf("the database of this data directory has moved on to history %d, and this directory belongs to history %d; it starts only when its backup destination answers, and %q did not answer: %v (use the new server, or specify a new empty --backup-url to run this directory as a separate branch)",
					m.ByHistory, dh.Number(), s.destName, err),
				Err: err,
			}
		}
	}
	s.noteFailure(ctx, subsysRecovery)
	return nil
}

func (s *Shipper) logRefusal(ctx context.Context, reason HaltReason, err error) {
	if s.logger == nil {
		return
	}
	ownID := s.ownDBIDMsg()
	switch reason {
	case HaltDestinationInUse:
		if e, ok := errors.AsType[*ledger.ForeignDatabaseError](err); ok {
			s.logger.Log(ctx, events.BackupDestinationInUse(ownID, dberr.Sprintf("%s", dberr.IdentOf(e.Owner))))
			return
		}
		if e, ok := errors.AsType[*ledger.OtherBranchError](err); ok {
			s.logger.Log(ctx, events.BackupDestinationInUse(ownID, dberr.Sprintf("%s", dberr.IdentOf(e.Found.DatabaseID()))))
			return
		}
		s.logger.Log(ctx, events.BackupDestinationInUse(ownID, dberr.Sprintf("")))
	case HaltHistoryConflict:
		s.logger.Log(ctx, events.BackupHistoryConflict(ownID))
	case HaltDestinationMissing:
		s.logger.Log(ctx, events.BackupDestinationMissing(ownID))
	}
}

// waitUntil returns the schedule for the next pass due at at: More when at
// has been reached, or After with the remaining positive duration. It never
// returns a zero Next, which the executor treats as idle until woken.
func (s *Shipper) waitUntil(at instant) background.Next {
	if rem := at.until(s.now()); rem > 0 {
		return background.Next{After: rem}
	}
	return background.Next{More: true}
}

// Step executes one bounded unit of work and returns the next wake schedule.
// Transient destination failures are logged once and retried.
func (s *Shipper) Step(ctx context.Context) (background.Next, error) {
	if ctx.Err() != nil {
		return background.Next{}, ctx.Err()
	}
	s.mu.Lock()
	closed := s.closed
	halted := s.haltReason.IsSome()
	s.mu.Unlock()
	if closed {
		return background.Next{}, nil
	}
	if halted {
		return s.stepHalted(ctx)
	}
	sub, more, err := s.step(ctx)
	switch {
	case err == nil && more:
		return background.Next{More: true}, nil
	case err == nil:
		return s.waitUntil(s.nextWAL), nil
	case ctx.Err() != nil:
		return background.Next{}, ctx.Err()
	case localFailure(err):
		return background.Next{}, err
	}
	if end := s.takenOver(err); end != nil {
		return background.Next{}, errors.Join(end, s.releaseBase())
	}
	if reason, _, ok := s.classifyRefusal(err); ok {
		s.logRefusal(ctx, reason, err)
		s.mu.Lock()
		s.haltReason = opt.Some(reason)
		s.mu.Unlock()
		return background.Next{After: lookInterval}, s.releaseBase()
	}
	s.noteFailure(ctx, sub)
	if sub == subsysRange {
		return s.waitUntil(s.nextWAL), nil
	}
	s.pass, s.gc = nil, nil
	s.nextWAL = s.now().add(s.walInterval)
	return background.Next{After: s.walInterval}, nil
}

// stepHalted continues looking at the destination log every lookInterval after
// a permanent halt without writing or deleting anything. A newer history stops
// the server even when shipping halted earlier for another reason.
func (s *Shipper) stepHalted(ctx context.Context) (background.Next, error) {
	var err error
	if _, ok := s.led.Item(); ok {
		err = s.led.Look(ctx)
	} else if own, ok := s.host.DatabaseHistory().Get(); ok {
		err = s.led.CheckSuperseded(ctx, own)
	}
	if err == nil {
		s.flushLedgerEvents(ctx)
		return background.Next{After: lookInterval}, ctx.Err()
	}
	if ctx.Err() != nil {
		return background.Next{}, ctx.Err()
	}
	if localFailure(err) {
		return background.Next{}, err
	}
	if end := s.takenOver(err); end != nil {
		return background.Next{}, end
	}
	return background.Next{After: lookInterval}, ctx.Err()
}

func (s *Shipper) step(ctx context.Context) (failureSubsystem, bool, error) {
	now := s.now()
	made, _ := s.led.Made()
	proved, _ := s.led.Proved()
	switch {
	case !s.led.Ready():
		err := s.check(ctx)
		if err == nil {
			s.noteSuccess(ctx, subsysRecovery)
		}
		return subsysRecovery, true, err
	case s.nextLook.reached(now) || s.pass == nil && s.gc.waitsForProof(made, proved):
		s.nextLook = now.add(lookInterval)
		err := s.look(ctx)
		if err == nil {
			s.noteSuccess(ctx, subsysLook)
		}
		return subsysLook, true, err
	case s.pass != nil:
		err := s.stepPass(ctx)
		if err == nil && s.pass == nil {
			s.noteSuccess(ctx, subsysWAL)
		}
		return subsysWAL, true, err
	case s.nextWAL.reached(now):
		s.nextWAL = now.add(s.walInterval)
		for _, id := range s.host.ShardIDs() {
			if s.baseDue(id, now) {
				s.enqueueBase(id)
			}
		}
		cut, err := s.host.CloseCut(ctx)
		if err != nil {
			return subsysWAL, false, err
		}
		s.startPass(cut, false)
		return subsysWAL, true, nil
	case s.base != nil || len(s.baseQueue) > 0 && !s.host.IsDiskFull():
		more, err := s.stepBase(ctx)
		if errors.Is(err, errBaseDeferredDiskFull) {
			return subsysBase, false, nil
		}
		return subsysBase, more, err
	case s.gc != nil && s.gcReady() || s.gc == nil && s.nextGC.reached(now):
		err := s.stepGC(ctx, now)
		if err == nil && s.gc == nil {
			s.nextGC = now.add(s.gcInterval)
			s.noteSuccess(ctx, subsysGC)
		}
		return subsysGC, err == nil, err
	case s.resolveRangePending && s.nextRange.reached(now):
		s.resolveRangePending = false
		if last, ok := s.led.Last().Get(); ok {
			if err := s.updateRestorableRange(ctx, last); err != nil {
				s.resolveRangePending = true
				s.nextRange = now.add(lookInterval)
				return subsysRange, false, err
			}
		}
		s.noteSuccess(ctx, subsysRange)
		return subsysRange, false, nil
	}
	return subsysWAL, false, nil
}
