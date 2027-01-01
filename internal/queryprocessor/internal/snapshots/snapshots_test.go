package snapshots

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
)

func isLeaderUnavailable(err error) bool {
	e, ok := errors.AsType[*dberr.Error](err)
	return ok && e.Reason() == reasons.LeaderUnavailable
}

func TestTheAgeOfTheOldestSnapshot(t *testing.T) {
	now := time.Unix(100, 0)
	mono := clock.MonoFromElapsed(0)
	s := NewRegistry(func() clock.Mono { return mono })
	if got := s.OldestAge(); got != 0 {
		t.Errorf("the age with no snapshot = %s, want 0", got)
	}
	older := s.add(1, now, mono)
	now = now.Add(time.Minute)
	mono = mono.Add(time.Minute)
	newer := s.add(2, now, mono)
	mono = mono.Add(3 * time.Minute)
	if got := s.OldestAge(); got != 4*time.Minute {
		t.Errorf("the age with two snapshots = %s, want 4m0s", got)
	}
	if oldest, ok := s.Oldest(); !ok || oldest.LSN() != 1 || !oldest.Taken().Equal(time.Unix(100, 0)) {
		t.Fatalf("Oldest = (%v, %t), want (lsn=1, t=100, true)", oldest, ok)
	}
	s.Release(older)
	if got := s.OldestAge(); got != 3*time.Minute {
		t.Errorf("the age after the release of the older snapshot = %s, want 3m0s", got)
	}
	s.Release(newer)
	if got := s.OldestAge(); got != 0 {
		t.Errorf("the age after the release of every snapshot = %s, want 0", got)
	}
}

func TestEndAllEndsEverySnapshotUntilResume(t *testing.T) {
	t0 := time.Unix(100, 0)
	m0 := clock.MonoFromElapsed(0)
	s := NewRegistry(func() clock.Mono { return m0 })
	var ended []string
	watched := func(name string) func(error) {
		return func(err error) {
			if !isLeaderUnavailable(err) {
				t.Errorf("the end of %s has the error %v, want LEADER_UNAVAILABLE", name, err)
			}
			ended = append(ended, name)
		}
	}
	second := s.Track(2, t0, m0, HolderQuery, watched("second"))
	first := s.Track(1, t0, m0, HolderTransaction, watched("first"))
	checked := s.add(3, t0, m0)

	end := dberr.New(reasons.LeaderUnavailable, "the shard stopped leading")
	s.EndAll(end)
	if !reflect.DeepEqual(ended, []string{"first", "second"}) {
		t.Errorf("EndAll ended %v, want first and second, in the order of their LSNs", ended)
	}
	if err := s.Check(checked, HolderTransaction); !isLeaderUnavailable(err) {
		t.Errorf("the check of a snapshot that EndAll ended = %v, want LEADER_UNAVAILABLE", err)
	}
	later := s.add(4, t0, m0)
	if err := s.Check(later, HolderQuery); !isLeaderUnavailable(err) {
		t.Errorf("the check of a snapshot added after EndAll = %v, want LEADER_UNAVAILABLE", err)
	}
	s.Watch(later, HolderQuery, watched("later"))
	if !reflect.DeepEqual(ended, []string{"first", "second", "later"}) {
		t.Errorf("the watch of a snapshot added after EndAll ended %v, want it ended at once", ended)
	}

	s.Resume()
	fresh := s.add(5, t0, m0)
	if err := s.Check(fresh, HolderQuery); err != nil {
		t.Errorf("the check of a snapshot added after Resume = %v, want nil", err)
	}
	for _, snap := range []*Snapshot{first, second, checked, later, fresh} {
		s.Release(snap)
	}
}

func TestCheckExpiresOnlyAfterHoldMax(t *testing.T) {
	t0 := time.Unix(100, 0)
	m0 := clock.MonoFromElapsed(0)
	now := m0
	s := NewRegistry(func() clock.Mono { return now })
	snap := s.add(1, t0, m0)
	defer s.Release(snap)

	now = m0.Add(HoldMax)
	if err := s.Check(snap, HolderQuery); err != nil {
		t.Fatalf("Check at HoldMax = %v, want nil", err)
	}
	now = m0.Add(HoldMax + time.Nanosecond)
	err := s.Check(snap, HolderQuery)
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.SnapshotExpired {
		t.Fatalf("Check past HoldMax = %v, want SNAPSHOT_EXPIRED", err)
	}
	if strings.Contains(err.Error(), "of leader time") {
		t.Fatalf("SNAPSHOT_EXPIRED message still mentions leader time: %q", err.Error())
	}
}

func TestExpireEndsOnlyExpiredWatchedSnapshots(t *testing.T) {
	t0 := time.Unix(100, 0)
	m0 := clock.MonoFromElapsed(0)
	now := m0
	s := NewRegistry(func() clock.Mono { return now })
	var gotExpired error
	expired := s.Track(1, t0, m0, HolderQuery, func(err error) { gotExpired = err })
	fresh := s.Track(2, t0.Add(time.Nanosecond), m0.Add(time.Nanosecond), HolderTransaction, func(err error) {
		t.Errorf("fresh snapshot expired unexpectedly: %v", err)
	})
	unwatched := s.add(3, t0, m0)
	defer func() {
		s.Release(expired)
		s.Release(fresh)
		s.Release(unwatched)
	}()

	now = m0.Add(HoldMax)
	s.Expire()
	if gotExpired != nil {
		t.Fatalf("Expire at HoldMax fired callback: %v", gotExpired)
	}

	now = m0.Add(HoldMax + time.Nanosecond)
	s.Expire()
	e, ok := errors.AsType[*dberr.Error](gotExpired)
	if !ok || e.Reason() != reasons.SnapshotExpired || !strings.HasPrefix(e.Error(), HolderQuery.String()+" ") {
		t.Fatalf("Expire error = %v, want SNAPSHOT_EXPIRED naming %q", gotExpired, HolderQuery.String())
	}
}

type fakeView struct {
	View
	lsn    logentry.LSN
	catVer logentry.LSN
	closes int
}

func (v *fakeView) LSN() logentry.LSN            { return v.lsn }
func (v *fakeView) CatalogVersion() logentry.LSN { return v.catVer }
func (v *fakeView) Close() error                 { v.closes++; return nil }

func TestHandleCloseReleasesRegistryCatalogAndViewOnce(t *testing.T) {
	t0 := time.Unix(100, 0)
	m0 := clock.MonoFromElapsed(0)
	reg := NewRegistry(func() clock.Mono { return m0 })
	cats := catalog.NewVersions()
	v := &fakeView{lsn: 7, catVer: 3}
	h := OpenHandle(v, reg, t0, m0, cats)
	if reg.Len() != 1 || cats.Len() != 1 {
		t.Fatalf("after OpenHandle: reg=%d cats=%d, want 1, 1", reg.Len(), cats.Len())
	}
	if err := h.Close(); err != nil {
		t.Fatalf("first Close = %v", err)
	}
	if err := h.Close(); err != nil {
		t.Fatalf("second Close = %v", err)
	}
	// Catalog versions keep only the newest version once its holds drop to 0,
	// so taking a newer version evicts v's version (3) only if Close released it.
	newer := cats.Take(4)
	cats.Release(newer)
	if reg.Len() != 0 || cats.Len() != 1 || v.closes != 1 {
		t.Fatalf("after double Close and newer version: reg=%d cats=%d viewCloses=%d, want 0, 1, 1", reg.Len(), cats.Len(), v.closes)
	}
}

type errJournal struct {
	err func(context.Context) error
}

func (j errJournal) ReadLSN(ctx context.Context) (logentry.LSN, error) {
	return 0, j.err(ctx)
}

func TestReadLSNPropagatesCancelCause(t *testing.T) {
	expired := ExpiredError(HolderQuery, HoldMax+time.Second)

	t.Run("WithCancelCause returns custom cause", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		cancel(expired)
		_, err := ReadLSN(ctx, errJournal{err: func(ctx context.Context) error {
			return fmt.Errorf("confirm leadership: %w", ctx.Err())
		}})
		e, ok := errors.AsType[*dberr.Error](err)
		if !ok || e.Reason() != reasons.SnapshotExpired || !errors.Is(err, expired) {
			t.Fatalf("ReadLSN = %v, want SNAPSHOT_EXPIRED cause %v", err, expired)
		}
	})

	t.Run("WithCancelCause nil returns context.Canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		cancel(nil)
		_, err := ReadLSN(ctx, errJournal{err: func(ctx context.Context) error {
			return fmt.Errorf("confirm leadership: %w", ctx.Err())
		}})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("ReadLSN = %v, want context.Canceled", err)
		}
	})

	t.Run("plain WithCancel returns context.Canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := ReadLSN(ctx, errJournal{err: func(ctx context.Context) error {
			return fmt.Errorf("confirm leadership: %w", ctx.Err())
		}})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("ReadLSN = %v, want context.Canceled", err)
		}
	})

	t.Run("WithDeadline returns context.DeadlineExceeded", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			<-ctx.Done()
			_, err := ReadLSN(ctx, errJournal{err: func(ctx context.Context) error {
				return fmt.Errorf("confirm leadership: %w", ctx.Err())
			}})
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("ReadLSN = %v, want context.DeadlineExceeded", err)
			}
		})
	})

	t.Run("non-matching error while canceled returns LEADER_UNAVAILABLE", func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		cancel(expired)
		_, err := ReadLSN(ctx, errJournal{err: func(context.Context) error {
			return errors.New("quorum unreachable")
		}})
		if !isLeaderUnavailable(err) {
			t.Fatalf("ReadLSN = %v, want LEADER_UNAVAILABLE", err)
		}
	})
}
