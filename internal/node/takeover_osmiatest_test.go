//go:build osmiatest

package node

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/backup"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/format/stamp"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
)

// stopFirstStart starts the node of dir and makes the first start after the
// takeover fail at step. It closes the node without a checkpoint, as a stopped
// process leaves it.
func stopFirstStart(t *testing.T, dir string, step takeoverStep) {
	t.Helper()
	h, _, _ := testHalter()
	n, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	stopped := errors.New("first start stopped by the test")
	hook := func(s takeoverStep) error {
		if s == step {
			return stopped
		}
		return nil
	}
	n.hooks.takeoverStep.Store(&hook)
	_, lerr := n.Lead(t.Context())
	if err := n.Close(context.Background(), false); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !errors.Is(lerr, stopped) {
		t.Fatalf("Lead = %v, want the stop at step %d", lerr, step)
	}
}

func readTakeoverState(t *testing.T, dir string) backupfmt.TakeoverState {
	t.Helper()
	env, err := os.ReadFile(filepath.Join(dir, backup.RecordFile))
	if err != nil {
		t.Fatal(err)
	}
	_, payload, err := backupfmt.DecodeEnvelope(env)
	if err != nil {
		t.Fatal(err)
	}
	rec, err := backupfmt.DecodeBackupRecord(payload)
	if err != nil {
		t.Fatal(err)
	}
	return rec.Takeover
}

// A first start that stops before any of its writes leaves the record "won",
// and the next start applies the new identity and the job pauses.
func TestFirstStartStoppedBetweenEntriesFinishesOnTheNextStart(t *testing.T) {
	for _, tc := range []struct {
		name     string
		restored bool
		step     takeoverStep
	}{
		{"restored_before_job_pauses", true, takeoverBeforeJobPauses},
		{"restored_before_identity", true, takeoverBeforeIdentity},
		{"restored_before_finish", true, takeoverBeforeFinish},
		{"existing_before_identity", false, takeoverBeforeIdentity},
		{"existing_before_finish", false, takeoverBeforeFinish},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "data")
			n, dh, _ := seedWithJobs(t, dir)
			if err := n.Close(context.Background(), true); err != nil {
				t.Fatal(err)
			}
			newDH, recEnv := makeWonRecordFile(t, nil, dh, `file dir="/tmp/b"`, tc.restored)
			if err := os.WriteFile(filepath.Join(dir, backup.RecordFile), recEnv, 0o600); err != nil {
				t.Fatal(err)
			}

			stopFirstStart(t, dir, tc.step)
			if st := readTakeoverState(t, dir); !isWonTakeover(st) {
				t.Fatalf("state after the stop = %T, want TakeoverWon", st)
			}

			n2, gotDH := seedTakeoverTestDir(t, dir, nil, "")
			defer func() { _ = n2.Close(context.Background(), true) }()
			if gotDH != newDH {
				t.Fatalf("DatabaseHistory = %v, want %v", gotDH, newDH)
			}
			if st := readTakeoverState(t, dir); st != (backupfmt.TakeoverNone{}) {
				t.Fatalf("state after the next start = %T, want TakeoverNone", st)
			}
			var tenantShard *shardUnit
			for _, sh := range n2.dataShards {
				if sh.id != shardmap.GlobalID {
					tenantShard = sh
					break
				}
			}
			mState, tState, mStop, tStop := readStates(t, n2, tenantShard)
			want, wantMetaStop, wantTenantStop := jobfmt.JobStateRunning, uint64(2), uint64(3)
			if tc.restored {
				// Each job is paused once, also when its entry is planned again.
				want, wantMetaStop, wantTenantStop = jobfmt.JobStatePaused, 3, 4
			}
			if mState != want || tState != want {
				t.Fatalf("jobs: meta=%s tenant=%s, want both %s", mState, tState, want)
			}
			if mStop != wantMetaStop || tStop != wantTenantStop {
				t.Fatalf("stop_seq: meta=%d tenant=%d, want (%d, %d)", mStop, tStop, wantMetaStop, wantTenantStop)
			}
		})
	}
}

func isWonTakeover(s backupfmt.TakeoverState) bool {
	_, ok := s.(backupfmt.TakeoverWon)
	return ok
}

func TestTakeoverRotatesSigningKeyAndIsIdempotentAcrossCrashRetry(t *testing.T) {
	for _, restored := range []bool{false, true} {
		name := "non_restored"
		if restored {
			name = "restored"
		}
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "data")
			n1, oldDH := seedTakeoverTestDir(t, dir, nil, "")
			oldKeyBytes := readMetaSigningKey(t, n1)
			oldKey, err := stamp.DecodeSigningKey(oldKeyBytes[:])
			if err != nil {
				t.Fatal(err)
			}
			oldStampTok, err := n1.router.SignStamp(100)
			if err != nil {
				t.Fatal(err)
			}
			if err := n1.Close(context.Background(), true); err != nil {
				t.Fatal(err)
			}
			newDH, recEnv := makeWonRecordFile(t, nil, oldDH, `file dir="/tmp/b"`, restored)
			if err := os.WriteFile(filepath.Join(dir, backup.RecordFile), recEnv, 0o600); err != nil {
				t.Fatal(err)
			}

			// First start stops right before FinishTakeover after committing 0x24 + 0x2d.
			stopErr := errors.New("crash before FinishTakeover")
			h2, _, _ := testHalter()
			n2, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h2.Stop}))
			if err != nil {
				t.Fatal(err)
			}
			hook := func(step takeoverStep) error {
				if step == takeoverBeforeFinish {
					return stopErr
				}
				return nil
			}
			n2.hooks.takeoverStep.Store(&hook)
			if _, err := n2.Lead(t.Context()); !errors.Is(err, stopErr) {
				_ = n2.Close(context.Background(), false)
				t.Fatalf("first Lead = %v, want %v", err, stopErr)
			}
			lsnBeforeRetry := n2.meta.log.CommittedLSN()
			rotatedKeyBytes := readMetaSigningKey(t, n2)
			if bytes.Equal(rotatedKeyBytes[:], oldKeyBytes[:]) {
				_ = n2.Close(context.Background(), false)
				t.Fatal("takeover did not rotate stamp_signing_key")
			}
			if err := n2.Close(context.Background(), false); err != nil {
				t.Fatal(err)
			}

			// Retry start must preserve rotatedKeyBytes and finish takeover.
			n3, gotDH := seedTakeoverTestDir(t, dir, nil, "")
			defer func() { _ = n3.Close(context.Background(), true) }()
			if gotDH != newDH {
				t.Fatalf("DatabaseHistory after retry = %v, want %v", gotDH, newDH)
			}
			if gotKey := readMetaSigningKey(t, n3); gotKey != rotatedKeyBytes {
				t.Fatal("takeover retry overwrote already-rotated stamp_signing_key")
			}
			if gotLSN := n3.meta.log.CommittedLSN(); gotLSN != lsnBeforeRetry {
				t.Fatalf("takeover retry appended extra Meta entry: lsn=%d, want %d", gotLSN, lsnBeforeRetry)
			}

			// Router signs and verifies under (newDH, rotatedKey), rejecting old history and old key.
			newTok, err := n3.router.SignStamp(200)
			if err != nil {
				t.Fatal(err)
			}
			newParsed, err := stamp.Parse(newTok)
			if err != nil {
				t.Fatal(err)
			}
			if got, err := n3.router.VerifyStamp(newParsed); err != nil || got != 200 {
				t.Fatalf("VerifyStamp(new) = (%d, %v), want (200, nil)", got, err)
			}
			oldParsed, err := stamp.Parse(oldStampTok)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := n3.router.VerifyStamp(oldParsed); err == nil {
				t.Fatal("VerifyStamp(old history) unexpectedly succeeded")
			} else if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.WatermarkInvalid {
				t.Fatalf("VerifyStamp(old history) = %v, want WATERMARK_INVALID", err)
			}
			forgedTok, err := stamp.Encode(newDH, oldKey, 200)
			if err != nil {
				t.Fatal(err)
			}
			forgedParsed, err := stamp.Parse(forgedTok)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := n3.router.VerifyStamp(forgedParsed); err == nil {
				t.Fatal("VerifyStamp(old key) unexpectedly succeeded")
			} else if de, ok := errors.AsType[*dberr.Error](err); !ok || de.Reason() != reasons.InvalidValue {
				t.Fatalf("VerifyStamp(old key) = %v, want INVALID_VALUE", err)
			}
		})
	}
}

func TestFirstStartInterruptedWonSupersededRefusesUnreachableStart(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	store := objstore.NewMem()
	n, dh := seedTakeoverTestDir(t, dir, nil, "")
	if err := n.Close(context.Background(), true); err != nil {
		t.Fatal(err)
	}
	newDH, recEnv := makeWonRecordFile(t, store, dh, "mem://b", true)
	if err := os.WriteFile(filepath.Join(dir, backup.RecordFile), recEnv, 0o600); err != nil {
		t.Fatal(err)
	}
	// The first start stops after its entries, before the record changes.
	stopFirstStart(t, dir, takeoverBeforeFinish)
	// Decode the won record so we can plant its matching log/1, own log/2, and a later log/3.
	_, recPayload, err := backupfmt.DecodeEnvelope(recEnv)
	if err != nil {
		t.Fatal(err)
	}
	rec, err := backupfmt.DecodeBackupRecord(recPayload)
	if err != nil {
		t.Fatal(err)
	}
	won := rec.Takeover.(backupfmt.TakeoverWon)
	st1 := backupfmt.StartItem{
		Version:   backupfmt.LogItemVersion,
		ID:        won.Draft.LastItemID,
		WrittenAt: 1,
		Identity:  dh,
		Current:   backupfmt.HistoryRef{Index: 1, ID: dh.HistoryID()},
	}
	st1Payload, err := backupfmt.EncodeLogItem(st1)
	if err != nil {
		t.Fatal(err)
	}
	st1Env, err := backupfmt.EncodeEnvelope(dh.DatabaseID(), st1Payload)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(t.Context(), backupfmt.FirstItemKey(), st1Env); err != nil {
		t.Fatal(err)
	}
	k2, err := backupfmt.ItemKey(2, won.Draft.DestinationID)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(t.Context(), k2, won.StartBytes); err != nil {
		t.Fatal(err)
	}
	h3ID, err := ids.NewHistoryID(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	h3DH, err := ids.NewDatabaseHistory(dh.DatabaseID(), 3, h3ID)
	if err != nil {
		t.Fatal(err)
	}
	item3ID, err := backupfmt.NewItemID(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	st3Payload, err := backupfmt.EncodeLogItem(backupfmt.StartItem{
		Version:   backupfmt.LogItemVersion,
		ID:        item3ID,
		WrittenAt: 3,
		Identity:  h3DH,
		Current:   backupfmt.HistoryRef{Index: 3, ID: h3ID},
		Floor: opt.Some(backupfmt.Floor{
			Closed:     backupfmt.Place{History: 3, Seq: 1},
			Oldest:     backupfmt.Place{History: 3, Seq: 1},
			OldestTime: 3,
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	st3Env, err := backupfmt.EncodeEnvelope(dh.DatabaseID(), st3Payload)
	if err != nil {
		t.Fatal(err)
	}
	k3, err := backupfmt.ItemKey(3, won.Draft.DestinationID)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(t.Context(), k3, st3Env); err != nil {
		t.Fatal(err)
	}

	// Re-run takeover in won state: must fail, keep won, and persist SupersededMark with won.Identity.
	_, err = RunTakeover(t.Context(), TakeoverOptions{
		FS:    vfs.OS{},
		Dir:   dir,
		Clock: clock.Real{},
		Run: func(ctx context.Context, host backup.TakeoverHost, records *backup.RecordStore) (backup.TakeoverResult, error) {
			return backup.Takeover(ctx, backup.TakeoverOptions{
				Store:           store,
				DestinationName: "mem://b",
				DestinationURL:  "mem://b",
				DataDir:         dir,
				Records:         records,
				Host:            host,
				Clock:           clock.Real{},
				Yes:             true,
			})
		},
	})
	if err == nil {
		t.Fatal("expected won rerun to fail after later history 3 started")
	}

	// Start with an unreachable destination: Lead applies won.Identity again,
	// then refuses because the superseded mark matches it.
	unreach := failingBackupStore{Store: store, err: objstore.ErrUnreachable}
	h, _, _ := testHalter()
	n2, err := Open(withExecutor(t, Options{
		FS:    vfs.OS{},
		Dir:   dir,
		Clock: clock.Real{},
		Stop:  h.Stop,
		Backup: &backup.Options{
			Store:     unreach,
			URL:       "mem://b",
			DataDir:   dir,
			Retention: time.Hour,
		},
	}))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = n2.Close(context.Background(), false) }()
	_, lerr := n2.Lead(t.Context())
	if _, ok := errors.AsType[*backup.DestinationError](lerr); !ok || !strings.Contains(lerr.Error(), "moved on to history 3") {
		t.Fatalf("Lead = %v, want *backup.DestinationError for history 3", lerr)
	}
	rec2, err := n2.records.Get()
	if err != nil {
		t.Fatal(err)
	}
	if sup, ok := rec2.Superseded.Get(); !ok || sup.Identity != newDH || sup.ByHistory != 3 {
		t.Fatalf("SupersededMark = (%+v, %t), want identity=%v by=3", sup, ok, newDH)
	}
}

type failingBackupStore struct {
	objstore.Store
	err error
}

func (f failingBackupStore) Get(context.Context, backupfmt.ObjectKey) ([]byte, error) {
	return nil, f.err
}
