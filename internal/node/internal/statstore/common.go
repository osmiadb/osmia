package statstore

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/node/internal/diskmon"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/opt"
)

type termID uint64
type flushID uint64
type pinID uint64

type readerPin struct {
	id       pinID
	floorLSN logentry.LSN
}

type retiredFlush[K comparable, V any] struct {
	appliedLSN logentry.LSN
	deltas     map[K]V
}

type termBase struct {
	id             termID
	loaded         bool
	nextFlush      time.Time
	pendingBytes   int64
	periodBytes    map[ids.StatsPeriodStart]int64
	persistedBytes int64
	minVisible     opt.Val[ids.StatsPeriodStart]
	needEvict      bool
	diskFullPeriod opt.Val[ids.StatsPeriodStart]
	diskFullCut    ids.StatsPeriodStart
}

func newTermBase(id termID, nextFlush time.Time, diskFull bool, curPeriod ids.StatsPeriodStart) termBase {
	tb := termBase{
		id:          id,
		nextFlush:   nextFlush,
		periodBytes: make(map[ids.StatsPeriodStart]int64),
	}
	if diskFull {
		tb.diskFullPeriod = opt.Some(curPeriod)
		tb.diskFullCut = curPeriod
	}
	return tb
}

func (b *termBase) noteDiskFullLocked(curPeriod ids.StatsPeriodStart) {
	if dfp, ok := b.diskFullPeriod.Get(); !ok || curPeriod < dfp {
		b.diskFullPeriod = opt.Some(curPeriod)
	}
}

func (b *termBase) isHiddenLocked(p ids.StatsPeriodStart) bool {
	if mv, ok := b.minVisible.Get(); ok && p < mv {
		return true
	}
	return p < b.diskFullCut
}

func (b *termBase) advanceMinVisibleLocked(minVis opt.Val[ids.StatsPeriodStart], discardBefore func(ids.StatsPeriodStart)) {
	mv, ok := minVis.Get()
	if !ok {
		return
	}
	if cur, hasCur := b.minVisible.Get(); !hasCur || mv > cur {
		b.minVisible = opt.Some(mv)
		discardBefore(mv)
	}
}

func (b *termBase) addPeriodBytesLocked(p ids.StatsPeriodStart, delta int64) {
	if delta == 0 {
		return
	}
	if delta > 0 {
		b.periodBytes[p] += delta
		b.persistedBytes += delta
		return
	}
	cur, ok := b.periodBytes[p]
	if !ok {
		return
	}
	next := cur + delta
	if next <= 0 {
		delete(b.periodBytes, p)
		b.persistedBytes -= cur
	} else {
		b.periodBytes[p] = next
		b.persistedBytes += delta
	}
	if b.persistedBytes < 0 {
		b.persistedBytes = 0
	}
}

func (b *termBase) computeEvictionTargetLocked(curPeriod, deletablePeriod ids.StatsPeriodStart) opt.Val[ids.StatsPeriodStart] {
	if len(b.periodBytes) == 0 {
		return opt.None[ids.StatsPeriodStart]()
	}
	periods := make([]ids.StatsPeriodStart, 0, len(b.periodBytes))
	for p := range b.periodBytes {
		periods = append(periods, p)
	}
	slices.Sort(periods)

	var remaining int64
	for _, p := range periods {
		if p > curPeriod {
			break
		}
		remaining += b.periodBytes[p]
	}

	target := b.minVisible
	retMicros := uint64(RetentionPeriod.Microseconds())

	for _, p := range periods {
		if p >= curPeriod {
			break
		}
		if cur, hasCur := target.Get(); hasCur && p < cur {
			remaining -= b.periodBytes[p]
			continue
		}
		ageExpired := deletablePeriod > p && uint64(deletablePeriod)-uint64(p) > retMicros
		overCap := remaining > MaxBytesPerShard
		if !ageExpired && !overCap {
			continue
		}
		target = opt.Some(p + ids.StatsPeriodStart(ids.StatsPeriodMicros))
		remaining -= b.periodBytes[p]
	}
	cand, hasTarget := target.Get()
	if !hasTarget {
		return opt.None[ids.StatsPeriodStart]()
	}
	if cur, hasCur := b.minVisible.Get(); hasCur && cand <= cur {
		return opt.None[ids.StatsPeriodStart]()
	}
	return opt.Some(cand)
}

func (b *termBase) hasEvictableLocked(curPeriod, deletablePeriod ids.StatsPeriodStart) bool {
	return b.computeEvictionTargetLocked(curPeriod, deletablePeriod).IsSome()
}

type shardCore[T any, K comparable, V any] struct {
	cfg           ShardConfig
	clk           clock.Clock
	deletableUpTo func() ids.EpochMicros
	diskState     func() diskmon.TransitionGen
	// errApplyStopped and errTermEnded build the errors of a commit of this
	// state whose shard stopped or whose term ended.
	errApplyStopped func() error
	errTermEnded    func() error
	baseOf          func(*T) *termBase

	mu          sync.Mutex
	disk        diskmon.TransitionGen
	nextTermID  termID
	nextFlushID flushID
	nextPinID   pinID
	term        opt.Val[T]
	retired     []retiredFlush[K, V]
	readers     []readerPin
}

func (s *shardCore[T, K, V]) observeDiskLocked(gen diskmon.TransitionGen) bool {
	if gen <= s.disk {
		return false
	}
	s.disk = gen
	return true
}

func (s *shardCore[T, K, V]) withTerm(fn func(*T)) bool {
	t, ok := s.term.Get()
	if !ok {
		return false
	}
	fn(&t)
	s.term = opt.Some(t)
	return true
}

func (s *shardCore[T, K, V]) withTermID(tid termID, fn func(*T)) bool {
	t, ok := s.term.Get()
	if !ok || s.baseOf(&t).id != tid {
		return false
	}
	fn(&t)
	s.term = opt.Some(t)
	return true
}

func (s *shardCore[T, K, V]) isCurrentTerm(tid termID) bool {
	s.mu.Lock()
	t, ok := s.term.Get()
	s.mu.Unlock()
	return ok && s.baseOf(&t).id == tid
}

func (s *shardCore[T, K, V]) now() time.Time {
	if s.cfg.LeaderTime != nil {
		if t := s.cfg.LeaderTime(); !t.IsZero() {
			return t
		}
	}
	return s.clk.Now()
}

func (s *shardCore[T, K, V]) currentPeriod() ids.StatsPeriodStart {
	return ids.StatsPeriodStartOf(ids.EpochMicrosOf(s.now()))
}

func (s *shardCore[T, K, V]) deletablePeriod() ids.StatsPeriodStart {
	var up ids.EpochMicros
	if s.deletableUpTo != nil {
		up = s.deletableUpTo()
	} else {
		up = ids.EpochMicrosOf(s.now())
	}
	return ids.StatsPeriodStartOf(up)
}

func (s *shardCore[T, K, V]) onSteppedDown() {
	s.mu.Lock()
	s.term = opt.None[T]()
	s.mu.Unlock()
}

func (s *shardCore[T, K, V]) onDiskTransition(gen diskmon.TransitionGen, discardFinished func(*T, ids.StatsPeriodStart)) {
	curPeriod := s.currentPeriod()
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.observeDiskLocked(gen) {
		return
	}
	s.withTerm(func(t *T) {
		b := s.baseOf(t)
		if gen.Full() {
			b.noteDiskFullLocked(curPeriod)
			discardFinished(t, curPeriod)
			return
		}
		if dfp, ok := b.diskFullPeriod.Get(); ok && curPeriod != dfp {
			discardFinished(t, curPeriod)
		} else if curPeriod < b.diskFullCut {
			b.diskFullCut = curPeriod
		}
		b.diskFullPeriod = opt.None[ids.StatsPeriodStart]()
	})
}

func (s *shardCore[T, K, V]) pruneRetiredLocked(applied logentry.LSN) {
	if len(s.retired) == 0 {
		return
	}
	minFloor := applied
	for _, pin := range s.readers {
		if pin.floorLSN < minFloor {
			minFloor = pin.floorLSN
		}
	}
	s.retired = slices.DeleteFunc(s.retired, func(r retiredFlush[K, V]) bool {
		return r.appliedLSN <= minFloor
	})
}

func (s *shardCore[T, K, V]) nextAfterFlush(tid termID, nextTick background.Next, hasMore func(*T) bool) background.Next {
	s.mu.Lock()
	var more bool
	if t, ok := s.term.Get(); ok && s.baseOf(&t).id == tid {
		more = hasMore(&t) || s.baseOf(&t).needEvict
	}
	s.mu.Unlock()
	if more {
		return background.Next{More: true}
	}
	return nextTick
}

func (s *shardCore[T, K, V]) waitApplied(ctx context.Context, lsn logentry.LSN) error {
	var stopped <-chan struct{}
	if s.cfg.Stopped != nil {
		stopped = s.cfg.Stopped()
	}
	select {
	case <-s.cfg.WaitApplied(lsn):
		return nil
	case <-stopped:
		return s.errApplyStopped()
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *shardCore[T, K, V]) commitOps(ctx context.Context, tid termID, snapLSN, catVer logentry.LSN, reads, writes []commitrequest.Range, muts []logentry.Mutation) (aborted bool, err error) {
	_, err = (shardcommit.Committer{
		Leading: func() (shardcommit.Leader, error) {
			if !s.isCurrentTerm(tid) {
				return nil, s.errTermEnded()
			}
			return s.cfg.Leading()
		},
		Build: func(context.Context) (commitrequest.Request, error) {
			return commitrequest.Request{
				Snapshot:           snapLSN,
				Reads:              reads,
				Writes:             writes,
				Mutations:          muts,
				BaseCatalogVersion: ids.CatalogVersion(catVer),
				DiskFullPolicy:     commitrequest.DiskFullRejectClient,
			}, nil
		},
		Committed: func(ctx context.Context, ans commitrequest.Answer) error {
			return s.waitApplied(ctx, ans.LSN)
		},
		Unknown:      shardcommit.UnknownErr,
		BeforeCommit: s.cfg.BeforeCommit,
	}).CommitOnce(ctx, shardcommit.SingleShot{
		OnAborted: func(commitrequest.Answer) error {
			aborted = true
			return nil
		},
		OnBuildAgain: func(context.Context, commitrequest.Answer) error {
			aborted = true
			return nil
		},
	})
	return aborted, err
}

func (s *shardCore[T, K, V]) handleFlushFailure(ctx context.Context, tid termID, fid flushID, aborted bool, err error, nextTick background.Next, mergeBack func(tid termID, fid flushID, curPeriod ids.StatsPeriodStart, errIsDiskFull bool) bool) (background.Next, error) {
	curPeriod := s.currentPeriod()
	errIsDiskFull := false
	if !aborted {
		switch classifyCommitErr(ctx, err) {
		case commitErrDiskFull:
			errIsDiskFull = true
		case commitErrLeaderUnavailable:
			mergeBack(tid, fid, curPeriod, false)
			return nextTick, nil
		case commitErrUnknown:
			// Outcome is unknown: retain chunkInFlight until PreApplyEntry or OnSteppedDown.
			return nextTick, nil
		case commitErrCanceled:
			// Wait canceled after submission: retain chunkInFlight to avoid double-count.
			return nextTick, ctx.Err()
		case commitErrFatal:
			return nextTick, err
		}
	}
	if mergeBack(tid, fid, curPeriod, errIsDiskFull) {
		return nextTick, nil
	}
	return background.Next{More: true}, nil
}

func (s *shardCore[T, K, V]) handleEvictErr(ctx context.Context, aborted bool, err error, nextTick background.Next) (background.Next, error) {
	if aborted {
		return background.Next{More: true}, nil
	}
	switch classifyCommitErr(ctx, err) {
	case commitErrDiskFull, commitErrLeaderUnavailable, commitErrUnknown:
		return nextTick, nil
	case commitErrCanceled:
		return nextTick, ctx.Err()
	case commitErrFatal:
		return nextTick, err
	}
	return nextTick, err
}

type flushStepHooks[T any] struct {
	load           func(tid termID, view View, curPeriod ids.StatsPeriodStart) (bool, error)
	discardOld     func(t *T, curPeriod ids.StatsPeriodStart)
	trySwapAndTake func(t *T, now time.Time, doSwap bool) (fid opt.Val[flushID], isIdle bool, err error)
	flushChunk     func(ctx context.Context, tid termID, fid flushID, nextTick background.Next) (background.Next, error)
	evict          func(ctx context.Context, tid termID, nextTick background.Next) (background.Next, error)
}

func (s *shardCore[T, K, V]) runFlushStep(ctx context.Context, hooks flushStepHooks[T]) (background.Next, error) {
	now := s.clk.Now()
	defaultTick := background.Next{At: now.Add(FlushInterval)}
	s.mu.Lock()
	t, ok := s.term.Get()
	if !ok {
		s.mu.Unlock()
		return defaultTick, nil
	}
	b := s.baseOf(&t)
	tid := b.id
	loaded := b.loaded
	s.mu.Unlock()

	curPeriod := s.currentPeriod()
	deletablePeriod := s.deletablePeriod()
	if !loaded {
		view, err := s.cfg.OpenView()
		if err != nil {
			return defaultTick, err
		}
		stale, lerr := hooks.load(tid, view, curPeriod)
		lerr = errors.Join(lerr, view.Close())
		if lerr != nil {
			return defaultTick, lerr
		}
		if stale {
			return background.Next{More: true}, nil
		}
	}

	var (
		fid      opt.Val[flushID]
		doEvict  bool
		skipTick bool
		nextTick = defaultTick
		encErr   error
	)
	s.mu.Lock()
	valid := s.withTermID(tid, func(t *T) {
		b := s.baseOf(t)
		if s.disk.Full() {
			if curPeriod != b.diskFullCut {
				hooks.discardOld(t, curPeriod)
			}
			skipTick = true
			return
		}
		if curPeriod < b.diskFullCut {
			b.diskFullCut = curPeriod
		}
		doSwap := !now.Before(b.nextFlush)
		var isIdle bool
		fid, isIdle, encErr = hooks.trySwapAndTake(t, now, doSwap)
		if encErr != nil {
			return
		}
		if !isIdle {
			nextTick = nextIdleTick(now, b.nextFlush)
			skipTick = true
			return
		}
		if b.hasEvictableLocked(curPeriod, deletablePeriod) {
			b.needEvict = true
		}
		nextTick = nextIdleTick(now, b.nextFlush)
		if !fid.IsSome() && b.needEvict {
			doEvict = true
		}
	})
	s.mu.Unlock()

	if encErr != nil {
		return nextTick, encErr
	}
	if !valid || skipTick {
		return nextTick, nil
	}
	if id, ok := fid.Get(); ok {
		return hooks.flushChunk(ctx, tid, id, nextTick)
	}
	if doEvict {
		return hooks.evict(ctx, tid, nextTick)
	}
	return nextTick, nil
}

func loadMinVisible(view View, minVisKey []byte) (opt.Val[ids.StatsPeriodStart], error) {
	raw, has, err := view.Get(minVisKey)
	if err != nil {
		return opt.None[ids.StatsPeriodStart](), err
	}
	if !has {
		return opt.None[ids.StatsPeriodStart](), nil
	}
	mv, derr := keyspace.DecodeStatsPeriodValue(raw)
	if derr != nil {
		return opt.None[ids.StatsPeriodStart](), derr
	}
	return opt.Some(mv), nil
}

func nextIdleTick(now, nextFlush time.Time) background.Next {
	if nextFlush.After(now) {
		return background.Next{At: nextFlush}
	}
	return background.Next{At: now.Add(FlushInterval)}
}

type buildTransition uint8

const (
	buildTransitionSkipped buildTransition = iota
	buildTransitionProceed
	buildTransitionDiskFullActive
	buildTransitionDiskFullCleared
)

type commitErrKind uint8

const (
	commitErrFatal commitErrKind = iota
	commitErrDiskFull
	commitErrLeaderUnavailable
	commitErrUnknown
	commitErrCanceled
)

var commitErrKinds = reasons.NewTable(reasons.Cases[commitErrKind]{
	TxConflict:            commitErrFatal,
	LeaderUnavailable:     commitErrLeaderUnavailable,
	IssuerKeysUnavailable: commitErrFatal,
	CommitResultUnknown:   commitErrUnknown,
	QueryKilled:           commitErrFatal,
	AssertionFailed:       commitErrFatal,
	ReceiptInvalid:        commitErrFatal,
	WatermarkInvalid:      commitErrFatal,
	IdempotencyKeyReused:  commitErrFatal,
	CheckViolation:        commitErrFatal,
	NotNullViolation:      commitErrFatal,
	ReferenceViolation:    commitErrFatal,
	DependentsExist:       commitErrFatal,
	JobInProgress:         commitErrFatal,
	InvalidState:          commitErrFatal,
	TenantNotDrained:      commitErrFatal,
	TenantFenced:          commitErrFatal,
	UniqueViolation:       commitErrFatal,
	NamedEventExists:      commitErrFatal,
	ObjectAlreadyExists:   commitErrFatal,
	ObjectNotFound:        commitErrFatal,
	SqlSyntax:             commitErrFatal,
	TypeMismatch:          commitErrFatal,
	TenantMismatch:        commitErrFatal,
	InvalidRequest:        commitErrFatal,
	InvalidValue:          commitErrFatal,
	ValueOutOfRange:       commitErrFatal,
	DivisionByZero:        commitErrFatal,
	BufferFull:            commitErrFatal,
	TenantQuotaExceeded:   commitErrFatal,
	DiskFull:              commitErrDiskFull,
	TxTooLarge:            commitErrFatal,
	SnapshotExpired:       commitErrFatal,
	SizeLimitExceeded:     commitErrFatal,
	ServerBusy:            commitErrFatal,
	DeadlineExceeded:      commitErrFatal,
	Cancelled:             commitErrFatal,
	PermissionDenied:      commitErrFatal,
	Unauthenticated:       commitErrFatal,
	Unimplemented:         commitErrFatal,
	Internal:              commitErrFatal,
})

func classifyCommitErr(ctx context.Context, err error) commitErrKind {
	if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		return commitErrCanceled
	}
	if de, ok := errors.AsType[*dberr.Error](err); ok {
		return commitErrKinds.Get(de.Reason())
	}
	return commitErrFatal
}

func matchesFlushMutations(puts map[string][]byte, muts []logentry.Mutation) bool {
	if len(puts) == 0 || len(muts) != len(puts) {
		return false
	}
	var seen map[string]struct{}
	for _, m := range muts {
		put, ok := m.(logentry.TablePut)
		if !ok {
			return false
		}
		k := string(put.Key)
		want, ok := puts[k]
		if !ok || !bytes.Equal(put.Value, want) {
			return false
		}
		if seen == nil {
			seen = make(map[string]struct{}, len(muts))
		}
		if _, dup := seen[k]; dup {
			return false
		}
		seen[k] = struct{}{}
	}
	return len(seen) == len(puts)
}
