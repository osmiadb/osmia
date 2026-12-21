package snapshots

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

func isLeaderUnavailable(err error) bool {
	e, ok := errors.AsType[*dberr.Error](err)
	return ok && e.Reason() == reasons.LeaderUnavailable
}

func TestTheAgeOfTheOldestSnapshot(t *testing.T) {
	now := time.Unix(100, 0)
	s := NewRegistry(func() time.Time { return now })
	if got := s.OldestAge(); got != 0 {
		t.Errorf("the age with no snapshot = %s, want 0", got)
	}
	older := s.Add(1, now)
	now = now.Add(time.Minute)
	newer := s.Add(2, now)
	now = now.Add(3 * time.Minute)
	if got := s.OldestAge(); got != 4*time.Minute {
		t.Errorf("the age with two snapshots = %s, want 4m0s", got)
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
	s := NewRegistry(func() time.Time { return t0 })
	var ended []string
	watched := func(name string) func(error) {
		return func(err error) {
			if !isLeaderUnavailable(err) {
				t.Errorf("the end of %s has the error %v, want LEADER_UNAVAILABLE", name, err)
			}
			ended = append(ended, name)
		}
	}
	second := s.Add(2, t0)
	s.Watch(second, HolderQuery, watched("second"))
	first := s.Add(1, t0)
	s.Watch(first, HolderTransaction, watched("first"))
	checked := s.Add(3, t0)

	end := dberr.New(reasons.LeaderUnavailable, "the shard stopped leading")
	s.EndAll(end)
	if !reflect.DeepEqual(ended, []string{"first", "second"}) {
		t.Errorf("EndAll ended %v, want first and second, in the order of their LSNs", ended)
	}
	if err := s.Check(checked, HolderTransaction); !isLeaderUnavailable(err) {
		t.Errorf("the check of a snapshot that EndAll ended = %v, want LEADER_UNAVAILABLE", err)
	}
	later := s.Add(4, t0)
	if err := s.Check(later, HolderQuery); !isLeaderUnavailable(err) {
		t.Errorf("the check of a snapshot added after EndAll = %v, want LEADER_UNAVAILABLE", err)
	}
	s.Watch(later, HolderQuery, watched("later"))
	if !reflect.DeepEqual(ended, []string{"first", "second", "later"}) {
		t.Errorf("the watch of a snapshot added after EndAll ended %v, want it ended at once", ended)
	}

	s.Resume()
	fresh := s.Add(5, t0)
	if err := s.Check(fresh, HolderQuery); err != nil {
		t.Errorf("the check of a snapshot added after Resume = %v, want nil", err)
	}
	for _, snap := range []*Snapshot{first, second, checked, later, fresh} {
		s.Release(snap)
	}
}

func TestCheckExpiresOnlyAfterHoldMax(t *testing.T) {
	t0 := time.Unix(100, 0)
	now := t0
	s := NewRegistry(func() time.Time { return now })
	snap := s.Add(1, t0)
	defer s.Release(snap)

	now = t0.Add(HoldMax)
	if err := s.Check(snap, HolderQuery); err != nil {
		t.Fatalf("Check at HoldMax = %v, want nil", err)
	}
	now = t0.Add(HoldMax + time.Nanosecond)
	err := s.Check(snap, HolderQuery)
	if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.SnapshotExpired {
		t.Fatalf("Check past HoldMax = %v, want SNAPSHOT_EXPIRED", err)
	}
}
