package backup

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
)

// The periodic cadence is measured from the cut of a base, not from the time
// its upload ends. Each case moves the clock inside one Put of the first base,
// as a reader of the destination that sees the object before Put returns does.
func TestBaseCadenceMeasuredFromCut(t *testing.T) {
	const (
		periodic = 156 * time.Hour
		delay    = 35 * time.Hour
	)
	errLostResponse := errors.New("lost response")
	for _, tc := range []struct {
		name       string
		onManifest bool
		putErr     error
	}{
		{name: "during a file upload"},
		{name: "after the manifest is visible", onManifest: true},
		{name: "before a retry of a manifest whose response is lost", onManifest: true, putErr: errLostResponse},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
			clk := newFakeClock(t0)
			dbID := mustDBID(t)
			mem := objstore.NewMem()
			rec := newRecordingStore(mem)
			host := newFakeHost(dbID, clk, "meta")
			host.heldFiles["meta"] = map[string][]byte{"kv/a.sst": []byte("a")}

			delayed := false
			rec.onPutData = func(key backupfmt.ObjectKey, data []byte) (bool, error) {
				isManifest := strings.HasPrefix(key.String(), "shards/meta/bases/")
				isFile := strings.HasPrefix(key.String(), "shards/meta/objects/")
				if delayed || (tc.onManifest && !isManifest) || (!tc.onManifest && !isFile) {
					return false, nil
				}
				delayed = true
				if err := mem.Put(t.Context(), key, data); err != nil {
					return true, err
				}
				clk.Advance(delay)
				return true, tc.putErr
			}
			s, err := New(Config{
				Store:        rec,
				Retention:    time.Hour,
				Host:         host,
				Clock:        clk,
				BasePeriodic: periodic,
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := s.VerifyMarkerAtBoot(t.Context()); err != nil {
				t.Fatal(err)
			}
			driveUntilIdle(t, s, 64)
			// A failed Put leaves the upload active, so the next steps
			// send the manifest again.
			driveUntilIdle(t, s, 64)
			if !delayed {
				t.Fatal("the first base did not reach the delayed Put")
			}

			// The shard has no entry, so the manifest has the time of the
			// cut.
			key, err := backupfmt.BaseManifestKey("meta", 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			if got := readManifestCutTime(t, mem, key); !got.Equal(t0) {
				t.Errorf("manifest.CutTime = %s, want the cut at %s", got, t0)
			}

			clk.Advance(t0.Add(periodic).Sub(clk.Now()))
			s.mu.Lock()
			s.nextWALMono = time.Time{}
			s.mu.Unlock()
			driveUntilIdle(t, s, 64)
			s.mu.Lock()
			cut := s.nextGen["meta"]
			s.mu.Unlock()
			if cut != 2 {
				t.Fatalf("bases cut one period after the first cut = %d, want 2", cut)
			}
		})
	}
}

// A base whose upload outlasts the cooldown, on a shard that always has enough
// new WAL for the next one, must still leave retention GC its turn, so the
// bases on the destination stay few.
func TestBaseCooldownAfterSlowUploadKeepsRetentionGCBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			cooldown = 5 * time.Minute
			upload   = cooldown + time.Minute
			run      = 3 * time.Hour
		)
		dbID := mustDBID(t)
		mem := objstore.NewMem()
		rec := newRecordingStore(mem)
		clk := clock.Real{}
		host := newFakeHost(dbID, newFakeClock(clk.Now()), "meta")
		writes := 0
		write := func() {
			writes++
			host.appendEntry("meta", clk.Now(), []byte("value"))
			host.mu.Lock()
			host.heldFiles["meta"] = map[string][]byte{"kv/a.sst": fmt.Append(nil, writes)}
			host.mu.Unlock()
		}
		write()
		// Each object and manifest of a base is slow, and the shard takes a
		// write meanwhile.
		rec.onPutData = func(key backupfmt.ObjectKey, _ []byte) (bool, error) {
			if strings.HasPrefix(key.String(), "shards/meta/objects/") || strings.HasPrefix(key.String(), "shards/meta/bases/") {
				write()
				wait(upload)
			}
			return false, nil
		}
		s, err := New(Config{
			Store:        rec,
			Retention:    time.Minute,
			Host:         host,
			Clock:        clk,
			BaseMinBytes: 1,
			BaseCooldown: cooldown,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.VerifyMarkerAtBoot(t.Context()); err != nil {
			t.Fatal(err)
		}

		for start := clock.Monotonic(); clock.Monotonic().Sub(start) < run; {
			next, err := s.Step(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if !next.More {
				wait(next.After)
			}
		}

		s.mu.Lock()
		cut := s.nextGen["meta"]
		s.mu.Unlock()
		if cut < 5 {
			t.Fatalf("bases cut in %s = %d, want at least 5", run, cut)
		}
		page, err := mem.ListPage(t.Context(), "shards/meta/bases/", opt.None[objstore.PageCursor](), objstore.MaxListPageSize)
		if err != nil {
			t.Fatal(err)
		}
		// The anchor of retention, the base after it, and one that completed
		// after the last GC pass.
		if got := len(page.Objects); got > 3 {
			t.Fatalf("base manifests on the destination after %d bases = %d, want at most 3", cut, got)
		}
	})
}

// The periodic cadence also runs on the monotonic clock, from the cut. Here
// the wall clock does not move at all, and the upload takes monotonic time.
func TestBaseCadenceMonotonicMeasuredFromCut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			periodic = 156 * time.Hour
			upload   = 35 * time.Hour
		)
		dbID := mustDBID(t)
		rec := newRecordingStore(objstore.NewMem())
		clk := newFakeClock(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
		host := newFakeHost(dbID, clk, "meta")
		host.heldFiles["meta"] = map[string][]byte{"kv/a.sst": []byte("a")}
		delayed := false
		rec.onPutData = func(key backupfmt.ObjectKey, _ []byte) (bool, error) {
			if !delayed && strings.HasPrefix(key.String(), "shards/meta/objects/") {
				delayed = true
				wait(upload)
			}
			return false, nil
		}
		s, err := New(Config{
			Store:        rec,
			Retention:    time.Hour,
			Host:         host,
			Clock:        clk,
			BasePeriodic: periodic,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.VerifyMarkerAtBoot(t.Context()); err != nil {
			t.Fatal(err)
		}
		start := clock.Monotonic()
		driveUntilIdle(t, s, 64)
		if !delayed {
			t.Fatal("the first base did not reach the delayed Put")
		}

		wait(periodic - clock.Monotonic().Sub(start))
		driveUntilIdle(t, s, 64)
		s.mu.Lock()
		cut := s.nextGen["meta"]
		s.mu.Unlock()
		if cut != 2 {
			t.Fatalf("bases cut one period after the first cut = %d, want 2", cut)
		}
	})
}

// wait passes d of the time of the bubble.
func wait(d time.Duration) {
	<-clock.NewTimer(clock.Real{}, d).C()
}

// slowHoldHost moves the clock while it holds a checkpoint.
type slowHoldHost struct {
	*fakeHost
	delay time.Duration
}

func (h slowHoldHost) HoldShardCheckpoint(ctx context.Context, shardID ids.ShardID) (HeldCheckpoint, error) {
	h.clk.Advance(h.delay)
	return h.fakeHost.HoldShardCheckpoint(ctx, shardID)
}

// The cut time of a base is read before its checkpoint is held, so the manifest
// of a checkpoint without an entry does not count the time of the hold.
func TestBaseCutTimeReadBeforeHold(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	dbID := mustDBID(t)
	mem := objstore.NewMem()
	host := newFakeHost(dbID, newFakeClock(t0), "meta")
	host.heldFiles["meta"] = map[string][]byte{"kv/a.sst": []byte("a")}
	s, err := New(Config{
		Store:     mem,
		Retention: time.Hour,
		Host:      slowHoldHost{fakeHost: host, delay: time.Minute},
		Clock:     host.clk,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.VerifyMarkerAtBoot(t.Context()); err != nil {
		t.Fatal(err)
	}
	driveUntilIdle(t, s, 64)

	key, err := backupfmt.BaseManifestKey("meta", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got := readManifestCutTime(t, mem, key); !got.Equal(t0) {
		t.Errorf("manifest.CutTime = %s, want the time before the hold, %s", got, t0)
	}
}

func readManifestCutTime(t *testing.T, store objstore.Store, key backupfmt.ObjectKey) time.Time {
	t.Helper()
	raw, err := store.Get(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	_, payload, err := backupfmt.DecodeEnvelope(raw)
	if err != nil {
		t.Fatal(err)
	}
	m, err := backupfmt.DecodeBaseManifest(payload)
	if err != nil {
		t.Fatal(err)
	}
	return time.Unix(0, int64(m.CutTime)).UTC()
}
