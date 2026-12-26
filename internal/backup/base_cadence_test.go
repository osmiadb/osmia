package backup

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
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
