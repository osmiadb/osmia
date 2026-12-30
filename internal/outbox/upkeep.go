package outbox

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// sceneOutboxUpkeepQuiet is the scene of a pass of the upkeep that leaves no
// work before a later time of the clock, which a test waits for after it moves
// the clock.
const sceneOutboxUpkeepQuiet = testport.OutboxUpkeepQuiet

// maxDateWait bounds how long upkeep waits before re-checking wall time
// against the next sweep hour, so a forward jump of W wakes upkeep within a
// minute.
const maxDateWait = time.Minute

// upkeepPassCursor holds pass-local state for the single upkeep task.
type upkeepPassCursor struct {
	inPass  bool
	shard   int
	seen    uint64
	retry   bool
	retired bool
	due     time.Time
}

// cloneOptBytes returns a cloned copy of v when Some, preserving None.
func cloneOptBytes(v opt.Val[[]byte]) opt.Val[[]byte] {
	if b, ok := v.Get(); ok {
		return opt.Some(bytes.Clone(b))
	}
	return opt.None[[]byte]()
}

// upkeepStep is the step of the upkeep. It works on one shard of the pass: it
// retires the records of one key of events to retire, or sends one
// OutboxSweep. After the last shard, the task has work at once when a wake
// came during the pass or the pass retired records, RetryMax later when a
// request of the pass failed, and at the next hour on the clock of the node
// (re-checked against wall time at least every minute) when a shard holds what
// a later sweep removes. The pass after a retirement
// sees the records that it moved onto a shard that the pass had left, and
// gives that shard its next hour.
func (e *Engine) upkeepStep(ctx context.Context) (background.Next, error) {
	up := &e.upkeep
	if !up.inPass {
		up.inPass, up.shard, up.retry, up.retired, up.due = true, 0, false, false, time.Time{}
		up.seen = e.upkeepWakes.Load()
	}
	s := e.order[up.shard]
	done, err := e.upkeepOn(ctx, s)
	if err != nil {
		if ctx.Err() != nil {
			return background.Next{}, ctx.Err()
		}
		if _, ok := errors.AsType[*dberr.Error](err); !ok {
			return background.Next{}, fmt.Errorf("retire the records of the events of EMIT ASYNC INTO of shard %q: %w", s.shard.ID(), err)
		}
		up.retry = true
		done = true
	}
	if !done {
		return background.Next{More: true}, nil
	}
	s.mu.Lock()
	s.shared.retireCursor = nil
	s.mu.Unlock()
	if up.shard++; up.shard < len(e.order) {
		return background.Next{More: true}, nil
	}
	up.inPass = false
	if up.retired || e.upkeepWakes.Load() != up.seen {
		return background.Next{More: true}, nil
	}
	now := e.clock.WallNow()
	if up.retry {
		wait := RetryMax
		if !up.due.IsZero() {
			if rem := dateWait(now, clock.WallOf(up.due), wait); rem > 0 && rem < wait {
				wait = rem
			}
		}
		return background.Next{After: wait}, nil
	}
	if up.due.IsZero() {
		testport.Scene(sceneOutboxUpkeepQuiet)
		return background.Next{}, nil
	}
	rem := dateWait(now, clock.WallOf(up.due), maxDateWait)
	if rem <= 0 {
		return background.Next{More: true}, nil
	}
	testport.Scene(sceneOutboxUpkeepQuiet)
	return background.Next{After: rem}, nil
}

func dateWait(now, due clock.Wall, limit time.Duration) time.Duration {
	if !now.Before(due) {
		return 0
	}
	diffMicros := int64(due.EpochMicros()) - int64(now.EpochMicros())
	if diffMicros <= 0 {
		return time.Microsecond
	}
	limitMicros := int64(limit / time.Microsecond)
	if diffMicros >= limitMicros {
		return limit
	}
	return time.Duration(diffMicros) * time.Microsecond
}

// upkeepOn retires the records of the next key of events to retire of s after
// the key at which the pass left it, or, when s has none left, sends an
// OutboxSweep to s when s holds what one removes and the hour of the leader
// time came since the last sweep of s (or a partial-hour sweep left a cursor).
// done is true when s has no work left for the pass, or the node does not lead s.
func (e *Engine) upkeepOn(ctx context.Context, s *sender) (done bool, err error) {
	sh := s.shard
	leader, err := sh.Leading()
	if err != nil {
		if de, ok := errors.AsType[*dberr.Error](err); ok && de.Reason() == reasons.LeaderUnavailable {
			return true, nil
		}
		return false, err
	}
	if err := sh.WaitApplied(ctx); err != nil {
		return false, err
	}
	s.mu.Lock()
	from := s.shared.retireCursor
	s.mu.Unlock()
	span := outboxkey.OutboxPendingRetireSpan()
	if from != nil {
		span.Start = append(bytes.Clone(from), 0)
	}
	v, err := sh.View()
	if err != nil {
		return false, dberr.New(reasons.LeaderUnavailable, "the state machine stopped, so the server retires no record of an event of EMIT ASYNC INTO")
	}
	key, value, found, err := firstKey(v, span)
	var sweep bool
	if err == nil && !found {
		sweep, err = needsSweep(v)
	}
	if err = errors.Join(err, v.Close()); err != nil {
		return false, err
	}
	if found {
		s.mu.Lock()
		s.shared.retireCursor = key
		s.mu.Unlock()
		if err := e.retire(ctx, sh, key, value); err != nil {
			if _, ok := errors.AsType[*dberr.Error](err); !ok || ctx.Err() != nil {
				return false, err
			}
			e.upkeep.retry = true
		} else {
			e.upkeep.retired = true
		}
		return false, nil
	}
	if !sweep {
		return true, nil
	}
	hour, _ := outboxkey.OutboxHour(leader.LeaderTime())
	if hour < math.MaxInt64/outboxkey.MicrosPerHour {
		if next := time.UnixMicro(int64(hour+1) * outboxkey.MicrosPerHour); e.upkeep.due.IsZero() || next.Before(e.upkeep.due) {
			e.upkeep.due = next
		}
	}
	s.mu.Lock()
	swept := s.shared.swept && s.shared.sweptHour >= uint64(hour)
	partialFrom := cloneOptBytes(s.shared.sweepCursor)
	s.mu.Unlock()
	if swept {
		return true, nil
	}
	ans, err := e.committer.CommitOutbox(ctx, sh.ID(), commitrequest.OutboxSweep{PartialFrom: partialFrom}, opt.None[ids.Stamp]())
	if err != nil {
		return false, err
	}
	if ans.More {
		s.mu.Lock()
		s.shared.sweepCursor = cloneOptBytes(ans.OutboxSweepNext)
		s.mu.Unlock()
		return false, nil
	}
	s.mu.Lock()
	s.shared.swept, s.shared.sweptHour, s.shared.sweepCursor = true, uint64(hour), opt.None[[]byte]()
	s.mu.Unlock()
	return true, nil
}

// firstKey returns the first key of span in v, and its value. found is false
// when span has no key.
func firstKey(v KVView, span keyspace.Span) (key, value []byte, found bool, err error) {
	err = v.Scan(span.Start, span.End, func(k, val []byte) error {
		key, value = bytes.Clone(k), bytes.Clone(val)
		return errEnough
	})
	if err != nil && !errors.Is(err, errEnough) {
		return nil, nil, false, err
	}
	return key, value, key != nil, nil
}

// needsSweep reports whether v holds what an OutboxSweep removes at a later
// hour: the count of the live events of an hour, or a record of a retired
// event.
func needsSweep(v KVView) (bool, error) {
	_, _, found, err := firstKey(v, outboxkey.OutboxHourRefSpan())
	if err != nil || found {
		return found, err
	}
	_, _, found, err = firstKey(v, keyspace.Span{Start: keys.RetiredDedup.Tag(), End: keys.RetiredDedup.End()})
	return found, err
}

// retire retires the records of the events of the key of events to retire key
// of sh, whose value is value, on the shard of their receiver, at a time at
// or after the removal of the events from the outbox, in requests of at most
// commitrequest.MaxOutboxEvents events each, and then deletes the key.
func (e *Engine) retire(ctx context.Context, sh Shard, key, value []byte) error {
	k, err := outboxkey.DecodeOutboxShardMetaKey(key)
	if err != nil {
		return err
	}
	if k.Kind != outboxkey.OutboxPendingRetire {
		return fmt.Errorf("a key of the events to retire of the outbox has the kind %#02x", byte(k.Kind))
	}
	r, err := outboxkey.DecodeOutboxRetire(value)
	if err != nil {
		return err
	}
	after := opt.Some(r.AckTimeMicros)
	for ids := range slices.Chunk(r.EventIDs, commitrequest.MaxOutboxEvents) {
		if err := e.transport.Retire(ctx, k.Group.Dst, ids, after); err != nil {
			return err
		}
	}
	_, err = e.committer.CommitOutbox(ctx, sh.ID(), commitrequest.OutboxClearPendingRetire{Dst: k.Group.Dst, AckLSN: uint64(k.AckLSN)}, opt.None[ids.Stamp]())
	return err
}
