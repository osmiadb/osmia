package engine

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/base"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
)

// TimelineMode selects how the engine interprets, re-bases, and persists
// erasure timestamps (RangeDeleted, Verified, and newest).
type TimelineMode interface {
	timelineMode()
}

// InspectMode opens a store for read-only inspection: it schedules zero
// rewrites, writes zero manifest bytes, and accepts any valid Verified
// timestamp. A nil TimelineMode behaves as InspectMode.
type InspectMode struct{}

func (InspectMode) timelineMode() {}

// LiveTimeline binds the engine to a node's cumulative-uptime timeline.
type LiveTimeline struct {
	ID     base.TimelineID
	Now    func() time.Duration
	WakeAt func(remaining time.Duration) time.Time
}

func (LiveTimeline) timelineMode() {}

func validateTimeline(m TimelineMode) error {
	switch t := m.(type) {
	case nil, InspectMode:
		return nil
	case LiveTimeline:
		if t.ID.IsZero() {
			return errors.New("open the storage engine: live timeline ID is zero")
		}
		if t.Now == nil {
			return errors.New("open the storage engine: live timeline Now callback is nil")
		}
		if t.WakeAt == nil {
			return errors.New("open the storage engine: live timeline WakeAt callback is nil")
		}
		return nil
	default:
		return fmt.Errorf("open the storage engine: unsupported timeline mode %T", m)
	}
}

func isInspect(m TimelineMode) bool {
	_, ok := m.(LiveTimeline)
	return !ok
}

func backdateAtOrigin(at time.Time, elapsed time.Duration) time.Time {
	if elapsed <= 0 {
		return at
	}
	origin := base.UptimeOrigin()
	if !at.After(origin) {
		return origin
	}
	if elapsed >= at.Sub(origin) {
		return origin
	}
	return at.Add(-elapsed)
}

func hasMissingVerified(s *manifest.State) bool {
	for level := range manifest.NumLevels {
		for _, r := range s.Runs(level) {
			for _, f := range r.Files() {
				if !f.Verified.IsSome() {
					return true
				}
			}
		}
	}
	for _, f := range s.ValueFiles() {
		if !f.Verified.IsSome() {
			return true
		}
	}
	return false
}

// rebaseState returns a new manifest state targeting id at localNow. When
// rebaseAll is true (absent or foreign TimelineID), every non-zero
// RangeDeleted, every Verified, and newest are unconditionally re-based to
// localNow. When rebaseAll is false, only files missing Verified are stamped
// with localNow while existing stamps and newest are preserved.
func rebaseState(cur *manifest.State, id base.TimelineID, localNow time.Time, rebaseAll bool) (*manifest.State, error) {
	b := cur.Edit()
	b.SetTimelineID(id)
	if rebaseAll {
		b.SetNewestTime(localNow)
	}
	for level := range manifest.NumLevels {
		runs := cur.Runs(level)
		if len(runs) == 0 {
			continue
		}
		var newRuns []*manifest.Run
		changed := false
		for _, r := range runs {
			files := r.Files()
			need := false
			for i := range files {
				if rebaseAll {
					if !files[i].RangeDeleted.IsZero() && !files[i].RangeDeleted.Equal(localNow) {
						need = true
						break
					}
					if v, ok := files[i].Verified.Get(); !ok || !v.Equal(localNow) {
						need = true
						break
					}
				} else if !files[i].Verified.IsSome() {
					need = true
					break
				}
			}
			if !need {
				newRuns = append(newRuns, r)
				continue
			}
			changed = true
			nf := slices.Clone(files)
			for i := range nf {
				if rebaseAll {
					if !nf[i].RangeDeleted.IsZero() {
						nf[i].RangeDeleted = localNow
					}
					nf[i].Verified = opt.Some(localNow)
				} else if !nf[i].Verified.IsSome() {
					nf[i].Verified = opt.Some(localNow)
				}
			}
			nr, err := manifest.NewRun(slices.Clone(r.Slices()), nf)
			if err != nil {
				return nil, err
			}
			newRuns = append(newRuns, nr)
		}
		if changed {
			b.SetRuns(level, newRuns)
		}
	}
	vfs := cur.ValueFiles()
	vfChanged := false
	for i := range vfs {
		if rebaseAll {
			if !vfs[i].RangeDeleted.IsZero() && !vfs[i].RangeDeleted.Equal(localNow) {
				vfChanged = true
				break
			}
			if v, ok := vfs[i].Verified.Get(); !ok || !v.Equal(localNow) {
				vfChanged = true
				break
			}
		} else if !vfs[i].Verified.IsSome() {
			vfChanged = true
			break
		}
	}
	if vfChanged {
		nf := slices.Clone(vfs)
		for i := range nf {
			if rebaseAll {
				if !nf[i].RangeDeleted.IsZero() {
					nf[i].RangeDeleted = localNow
				}
				nf[i].Verified = opt.Some(localNow)
			} else if !nf[i].Verified.IsSome() {
				nf[i].Verified = opt.Some(localNow)
			}
		}
		b.SetValueFiles(nf)
	}
	return b.Build()
}

func oldestVerified(s *manifest.State) (at time.Time, ok bool) {
	take := func(v opt.Val[time.Time]) {
		t, has := v.Get()
		if !has || t.IsZero() {
			return
		}
		if !ok || t.Before(at) {
			at, ok = t, true
		}
	}
	for level := range manifest.NumLevels {
		for _, f := range filesAt(s, level) {
			take(f.Verified)
		}
	}
	for _, f := range s.ValueFiles() {
		take(f.Verified)
	}
	return at, ok
}

func earliestStartDeadline(s *manifest.State, f *base.Fixed) (at time.Time, ok bool) {
	if del, has := oldestDeleted(s); has {
		at, ok = del.Add(f.RewriteStartAge), true
	}
	if ver, has := oldestVerified(s); has {
		dl := ver.Add(f.OldVersionRewriteStartAge)
		if !ok || dl.Before(at) {
			at, ok = dl, true
		}
	}
	return at, ok
}
