package node

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/backup"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
)

func seedTakeoverTestDir(t *testing.T, dir string, backupStore objstore.Store, backupURL string) (*Node, ids.DatabaseHistory) {
	t.Helper()
	h, _, codes := testHalter()
	o := Options{
		FS:    vfs.OS{},
		Dir:   dir,
		Clock: clock.Real{},
		Stop:  h.Stop,
	}
	if backupStore != nil {
		o.Backup = &backup.Options{
			Store:     backupStore,
			URL:       backupURL,
			DataDir:   dir,
			Retention: time.Hour,
		}
	}
	n, err := Open(withExecutor(t, o))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if _, err := n.Lead(t.Context()); err != nil {
		_ = n.Close(context.Background(), false)
		t.Fatalf("Lead: %v", err)
	}
	if len(*codes) != 0 {
		t.Fatalf("unexpected halt codes: %v", *codes)
	}
	dh, ok := n.DatabaseHistory().Get()
	if !ok {
		t.Fatal("missing DatabaseHistory after Lead")
	}
	return n, dh
}

func makeWonRecordFile(t *testing.T, destStore objstore.Store, oldDH ids.DatabaseHistory, destName string, restored bool) (ids.DatabaseHistory, []byte) {
	t.Helper()
	newHistID, err := ids.NewHistoryID(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	newDH, err := ids.NewDatabaseHistory(oldDH.DatabaseID(), oldDH.Number()+1, newHistID)
	if err != nil {
		t.Fatal(err)
	}
	itemID, err := backupfmt.NewItemID(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	destID := backupfmt.DestinationIDOf(itemID)
	now := backupfmt.UnixNanos(clock.Real{}.Now().UTC().UnixNano())
	startItem := backupfmt.StartItem{
		Version:   backupfmt.LogItemVersion,
		ID:        itemID,
		WrittenAt: now,
		Identity:  newDH,
		Current:   backupfmt.HistoryRef{Index: 2, ID: newHistID},
		Floor: opt.Some(backupfmt.Floor{
			Closed:     backupfmt.Place{History: 2, Seq: 1},
			Oldest:     backupfmt.Place{History: 2, Seq: 1},
			OldestTime: now,
		}),
	}
	payload, err := backupfmt.EncodeLogItem(startItem)
	if err != nil {
		t.Fatal(err)
	}
	env, err := backupfmt.EncodeEnvelope(oldDH.DatabaseID(), payload)
	if err != nil {
		t.Fatal(err)
	}
	var c1Raw [backupfmt.CommitIDSize]byte
	c1Raw[0] = 0x11
	c1ID, err := backupfmt.CommitIDFromBytes(c1Raw[:])
	if err != nil {
		t.Fatal(err)
	}
	srcKind := backupfmt.TakeoverSourceExisting
	if restored {
		srcKind = backupfmt.TakeoverSourceRestored
	}
	rec := backupfmt.BackupRecord{
		Version: backupfmt.BackupRecordVersion,
		Takeover: backupfmt.TakeoverWon{
			Draft: backupfmt.TakeoverDraft{
				URL:           destName,
				DestinationID: destID,
				LastItemIndex: 1,
				LastItemID:    itemID,
				HistoryID:     newHistID,
				Summary: backupfmt.TakeoverSummary{
					DatabaseID:            oldDH.DatabaseID(),
					PreviousHistoryNumber: oldDH.Number(),
					HistoryNumber:         newDH.Number(),
					HistoryID:             newHistID,
					SourceKind:            srcKind,
				},
			},
			Commit1ID:  c1ID,
			StartBytes: env,
			Identity:   newDH,
			Restored:   restored,
		},
	}
	if restored {
		rec.Source = opt.Some(backupfmt.BackupSource{
			DestinationID: destID,
			DatabaseID:    oldDH.DatabaseID(),
			Current:       backupfmt.HistoryRef{Index: 1, ID: oldDH.HistoryID()},
			Cut: backupfmt.Cut{
				History:  backupfmt.HistoryRef{Index: 1, ID: oldDH.HistoryID()},
				Seq:      1,
				CommitID: c1ID,
				ToTime:   now,
			},
		})
	}
	supHistID, err := ids.NewHistoryID(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	oldSupDH, err := ids.NewDatabaseHistory(oldDH.DatabaseID(), 1, supHistID)
	if err != nil {
		t.Fatal(err)
	}
	rec.Superseded = opt.Some(backupfmt.SupersededMark{Identity: oldSupDH, ByHistory: 2})
	// Add an open-start-only entry belonging to the old identity; FinishTakeover must remove it.
	sentID, err := backupfmt.NewItemID(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	rec.Histories = []backupfmt.LocalHistory{{
		URL: "file:///never-arrived",
		State: backupfmt.OpenStart{
			Identity:    oldDH,
			SentItemIDs: []backupfmt.ItemID{sentID},
		},
	}}
	recPayload, err := backupfmt.EncodeBackupRecord(rec)
	if err != nil {
		t.Fatal(err)
	}
	recEnv, err := backupfmt.EncodeEnvelope(oldDH.DatabaseID(), recPayload)
	if err != nil {
		t.Fatal(err)
	}
	_ = destStore
	return newDH, recEnv
}

func TestOpenRefusesSendingAndAskedWithOrWithoutBackupURL(t *testing.T) {
	for _, state := range []string{"sending", "asked"} {
		t.Run(state, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "data")
			n, dh := seedTakeoverTestDir(t, dir, nil, "")
			if err := n.Close(context.Background(), true); err != nil {
				t.Fatal(err)
			}
			itemID, err := backupfmt.NewItemID(rand.Reader)
			if err != nil {
				t.Fatal(err)
			}
			histID, err := ids.NewHistoryID(rand.Reader)
			if err != nil {
				t.Fatal(err)
			}
			draft := backupfmt.TakeoverDraft{
				URL:           `file dir="/tmp/b"`,
				DestinationID: backupfmt.DestinationIDOf(itemID),
				LastItemIndex: 1,
				LastItemID:    itemID,
				HistoryID:     histID,
				Summary: backupfmt.TakeoverSummary{
					DatabaseID:            dh.DatabaseID(),
					PreviousHistoryNumber: 1,
					HistoryNumber:         2,
					HistoryID:             histID,
					SourceKind:            backupfmt.TakeoverSourceExisting,
				},
			}
			var tk backupfmt.TakeoverState
			if state == "sending" {
				tk = backupfmt.TakeoverSending{Draft: draft}
			} else {
				newDH, err := ids.NewDatabaseHistory(dh.DatabaseID(), 2, histID)
				if err != nil {
					t.Fatal(err)
				}
				startItem := backupfmt.StartItem{
					Version:   backupfmt.LogItemVersion,
					ID:        itemID,
					WrittenAt: 1,
					Identity:  newDH,
					Current:   backupfmt.HistoryRef{Index: 2, ID: histID},
					Floor: opt.Some(backupfmt.Floor{
						Closed:     backupfmt.Place{History: 2, Seq: 1},
						Oldest:     backupfmt.Place{History: 2, Seq: 1},
						OldestTime: 1,
					}),
				}
				sp, err := backupfmt.EncodeLogItem(startItem)
				if err != nil {
					t.Fatal(err)
				}
				senv, err := backupfmt.EncodeEnvelope(dh.DatabaseID(), sp)
				if err != nil {
					t.Fatal(err)
				}
				var c1 [backupfmt.CommitIDSize]byte
				c1[0] = 1
				c1ID, err := backupfmt.CommitIDFromBytes(c1[:])
				if err != nil {
					t.Fatal(err)
				}
				tk = backupfmt.TakeoverAsked{Draft: draft, Commit1ID: c1ID, StartBytes: senv}
			}
			recPayload, err := backupfmt.EncodeBackupRecord(backupfmt.BackupRecord{
				Version:  backupfmt.BackupRecordVersion,
				Takeover: tk,
			})
			if err != nil {
				t.Fatal(err)
			}
			recEnv, err := backupfmt.EncodeEnvelope(dh.DatabaseID(), recPayload)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, backup.RecordFile), recEnv, 0o600); err != nil {
				t.Fatal(err)
			}

			h, _, _ := testHalter()
			_, openErr := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h.Stop}))
			var unfinished *backup.UnfinishedTakeoverError
			if !errors.As(openErr, &unfinished) {
				t.Fatalf("Open(%s without backup URL) = %T (%v), want *UnfinishedTakeoverError", state, openErr, openErr)
			}
			if state == "asked" && !unfinished.Asked {
				t.Errorf("expected Asked=true")
			}
			if state == "sending" && unfinished.Asked {
				t.Errorf("expected Asked=false")
			}
		})
	}
}

func TestHoldForTakeoverRevertsSendingAndEstimatesFilesReadOnly(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	n, dh := seedTakeoverTestDir(t, dir, nil, "")
	if err := n.Close(context.Background(), true); err != nil {
		t.Fatal(err)
	}
	// Plant sending state and run RunTakeover with RevertSending=true.
	itemID, err := backupfmt.NewItemID(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	histID, err := ids.NewHistoryID(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	var c1 [backupfmt.CommitIDSize]byte
	c1[0] = 0x22
	c1ID, err := backupfmt.CommitIDFromBytes(c1[:])
	if err != nil {
		t.Fatal(err)
	}
	recPayload, err := backupfmt.EncodeBackupRecord(backupfmt.BackupRecord{
		Version: backupfmt.BackupRecordVersion,
		Source: opt.Some(backupfmt.BackupSource{
			DestinationID: backupfmt.DestinationIDOf(itemID),
			DatabaseID:    dh.DatabaseID(),
			Current:       backupfmt.HistoryRef{Index: 1, ID: dh.HistoryID()},
			Cut: backupfmt.Cut{
				History:  backupfmt.HistoryRef{Index: 1, ID: dh.HistoryID()},
				Seq:      1,
				CommitID: c1ID,
				ToTime:   1,
			},
		}),
		Takeover: backupfmt.TakeoverSending{Draft: backupfmt.TakeoverDraft{
			URL:           `file dir="/nonexistent"`,
			DestinationID: backupfmt.DestinationIDOf(itemID),
			LastItemIndex: 1,
			LastItemID:    itemID,
			HistoryID:     histID,
			Summary: backupfmt.TakeoverSummary{
				DatabaseID:            dh.DatabaseID(),
				PreviousHistoryNumber: 1,
				HistoryNumber:         2,
				HistoryID:             histID,
				SourceKind:            backupfmt.TakeoverSourceRestored,
			},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	recEnv, err := backupfmt.EncodeEnvelope(dh.DatabaseID(), recPayload)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, backup.RecordFile), recEnv, 0o600); err != nil {
		t.Fatal(err)
	}

	var estCount int
	_, err = RunTakeover(t.Context(), TakeoverOptions{
		FS:            vfs.OS{},
		Dir:           dir,
		Clock:         clock.Real{},
		RevertSending: true,
		Run: func(ctx context.Context, host backup.TakeoverHost, records *backup.RecordStore) (backup.TakeoverResult, error) {
			sending, serr := backup.IsTakeoverSending(records)
			if serr != nil || sending {
				t.Fatalf("expected sending reverted before Run, got (%t, %v)", sending, serr)
			}
			for _, sid := range host.ShardIDs() {
				files, _, ferr := host.EstimateShardFiles(ctx, sid)
				if ferr != nil {
					return backup.TakeoverResult{}, ferr
				}
				estCount += len(files)
			}
			return backup.TakeoverResult{}, errors.New("stop after inspect")
		},
	})
	if err == nil || estCount == 0 {
		t.Fatalf("RunTakeover: err=%v estCount=%d", err, estCount)
	}
	// Normal open now succeeds because sending was reverted even without any destination.
	n2, dh2 := seedTakeoverTestDir(t, dir, nil, "")
	defer func() { _ = n2.Close(context.Background(), true) }()
	if dh2 != dh {
		t.Fatalf("identity changed = %v, want %v", dh2, dh)
	}
}

func TestFirstStartAfterWonTakeoverWithoutBackupURL(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	n, dh := seedTakeoverTestDir(t, dir, nil, "")
	if err := n.Close(context.Background(), true); err != nil {
		t.Fatal(err)
	}
	newDH, recEnv := makeWonRecordFile(t, nil, dh, `file dir="/tmp/b"`, true)
	if err := os.WriteFile(filepath.Join(dir, backup.RecordFile), recEnv, 0o600); err != nil {
		t.Fatal(err)
	}
	// Start without --backup-url: Lead must commit newDH, clear won->none, remove Source,
	// remove stale superseded mark, and remove open-start-only entry of old identity.
	n2, gotDH := seedTakeoverTestDir(t, dir, nil, "")
	defer func() { _ = n2.Close(context.Background(), true) }()
	if gotDH != newDH {
		t.Fatalf("DatabaseHistory after first start = %v, want %v", gotDH, newDH)
	}
	rec, err := n2.records.Get()
	if err != nil {
		t.Fatal(err)
	}
	if _, isNone := rec.Takeover.(backupfmt.TakeoverNone); !isNone {
		t.Fatalf("takeover state after first start = %T, want TakeoverNone", rec.Takeover)
	}
	if rec.Source.IsSome() {
		t.Fatal("Source must be cleared at first start")
	}
	if rec.Superseded.IsSome() {
		t.Fatal("stale Superseded mark of another identity must be cleared at first start")
	}
	if len(rec.Histories) != 1 || rec.Histories[0].URL != `file dir="/tmp/b"` {
		t.Fatalf("Histories after first start = %+v, want only won destination (old open-start removed)", rec.Histories)
	}
	// Verify Meta shard itself carries newDH across restart.
	if err := n2.Close(context.Background(), true); err != nil {
		t.Fatal(err)
	}
	n3, gotDH3 := seedTakeoverTestDir(t, dir, nil, "")
	defer func() { _ = n3.Close(context.Background(), true) }()
	if gotDH3 != newDH {
		t.Fatalf("DatabaseHistory after restart = %v, want %v", gotDH3, newDH)
	}
	_ = shardmap.MetaID
}

func TestCreateAdminTokenRespectsTakeoverStates(t *testing.T) {
	// sending and asked refuse CreateAdminToken.
	for _, asked := range []bool{false, true} {
		name := "sending"
		if asked {
			name = "asked"
		}
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "data")
			n, dh := seedTakeoverTestDir(t, dir, nil, "")
			if err := n.Close(context.Background(), true); err != nil {
				t.Fatal(err)
			}
			itemID, err := backupfmt.NewItemID(rand.Reader)
			if err != nil {
				t.Fatal(err)
			}
			histID, err := ids.NewHistoryID(rand.Reader)
			if err != nil {
				t.Fatal(err)
			}
			draft := backupfmt.TakeoverDraft{
				URL:           `file dir="/tmp/b"`,
				DestinationID: backupfmt.DestinationIDOf(itemID),
				LastItemIndex: 1,
				LastItemID:    itemID,
				HistoryID:     histID,
				Summary: backupfmt.TakeoverSummary{
					DatabaseID:            dh.DatabaseID(),
					PreviousHistoryNumber: 1,
					HistoryNumber:         2,
					HistoryID:             histID,
					SourceKind:            backupfmt.TakeoverSourceExisting,
				},
			}
			var tk backupfmt.TakeoverState = backupfmt.TakeoverSending{Draft: draft}
			if asked {
				newDH, err := ids.NewDatabaseHistory(dh.DatabaseID(), 2, histID)
				if err != nil {
					t.Fatal(err)
				}
				sp, err := backupfmt.EncodeLogItem(backupfmt.StartItem{
					Version:   backupfmt.LogItemVersion,
					ID:        itemID,
					WrittenAt: 1,
					Identity:  newDH,
					Current:   backupfmt.HistoryRef{Index: 2, ID: histID},
					Floor: opt.Some(backupfmt.Floor{
						Closed:     backupfmt.Place{History: 2, Seq: 1},
						Oldest:     backupfmt.Place{History: 2, Seq: 1},
						OldestTime: 1,
					}),
				})
				if err != nil {
					t.Fatal(err)
				}
				senv, err := backupfmt.EncodeEnvelope(dh.DatabaseID(), sp)
				if err != nil {
					t.Fatal(err)
				}
				var c1 [backupfmt.CommitIDSize]byte
				c1[0] = 1
				c1ID, err := backupfmt.CommitIDFromBytes(c1[:])
				if err != nil {
					t.Fatal(err)
				}
				tk = backupfmt.TakeoverAsked{Draft: draft, Commit1ID: c1ID, StartBytes: senv}
			}
			recPayload, err := backupfmt.EncodeBackupRecord(backupfmt.BackupRecord{Version: backupfmt.BackupRecordVersion, Takeover: tk})
			if err != nil {
				t.Fatal(err)
			}
			recEnv, err := backupfmt.EncodeEnvelope(dh.DatabaseID(), recPayload)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, backup.RecordFile), recEnv, 0o600); err != nil {
				t.Fatal(err)
			}
			_, err = CreateAdminToken(t.Context(), vfs.OS{}, dir, clock.Real{})
			var unfinished *backup.UnfinishedTakeoverError
			if !errors.As(err, &unfinished) {
				t.Fatalf("CreateAdminToken(%s) = %T (%v), want *UnfinishedTakeoverError", name, err, err)
			}
		})
	}

	// won runs the first start inside CreateAdminToken.
	t.Run("won", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "data")
		n, dh := seedTakeoverTestDir(t, dir, nil, "")
		if err := n.Close(context.Background(), true); err != nil {
			t.Fatal(err)
		}
		newDH, recEnv := makeWonRecordFile(t, nil, dh, `file dir="/tmp/b"`, false)
		if err := os.WriteFile(filepath.Join(dir, backup.RecordFile), recEnv, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := CreateAdminToken(t.Context(), vfs.OS{}, dir, clock.Real{}); err != nil {
			t.Fatalf("CreateAdminToken(won): %v", err)
		}
		n2, gotDH := seedTakeoverTestDir(t, dir, nil, "")
		defer func() { _ = n2.Close(context.Background(), true) }()
		if gotDH != newDH {
			t.Fatalf("identity after CreateAdminToken(won) = %v, want %v", gotDH, newDH)
		}
		rec, err := n2.records.Get()
		if err != nil {
			t.Fatal(err)
		}
		if _, isNone := rec.Takeover.(backupfmt.TakeoverNone); !isNone {
			t.Fatalf("takeover state = %T, want TakeoverNone", rec.Takeover)
		}
	})
}

func TestRestoredDirStartedAtNewEmptyDestRefusesOldDestTakeover(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "data")
		oldStore := objstore.NewMem()
		h, _, codes := testHalter()
		n, err := Open(withExecutor(t, Options{
			FS:    vfs.OS{},
			Dir:   dir,
			Clock: clock.Real{},
			Stop:  h.Stop,
			Backup: &backup.Options{
				Store:     oldStore,
				URL:       "mem://old",
				DataDir:   dir,
				Retention: time.Hour,
			},
		}))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := n.Lead(t.Context()); err != nil {
			_ = n.Close(context.Background(), false)
			t.Fatal(err)
		}
		closed := false
		defer func() {
			if !closed {
				_ = n.Close(context.Background(), false)
			}
		}()
		for range 100 {
			for {
				next, err := n.shipper.Step(t.Context())
				if err != nil {
					t.Fatalf("shipper.Step: %v", err)
				}
				if !next.More {
					break
				}
			}
			if n.shipper.Stats().RestorableTo.IsSome() {
				break
			}
			<-clock.NewElapsedTimer(time.Second).C()
		}
		if !n.shipper.Stats().RestorableTo.IsSome() || len(*codes) != 0 {
			t.Fatalf("backup did not reach restorable state (codes=%v)", *codes)
		}
		closed = true
		if err := n.Close(context.Background(), true); err != nil {
			t.Fatal(err)
		}
		// Restore oldStore -> newDir (so newDir has BackupSource pointing at oldStore).
		newDir := filepath.Join(t.TempDir(), "restored")
		if _, err := backup.Restore(t.Context(), backup.RestoreOptions{FS: vfs.OS{}, Store: oldStore, DataDir: newDir}); err != nil {
			t.Fatalf("Restore: %v", err)
		}
		// Start restored dir at a brand-new empty destination -> Source must be cleared.
		emptyStore := objstore.NewMem()
		n2, _ := seedTakeoverTestDir(t, newDir, emptyStore, "mem://new")
		rec, err := n2.records.Get()
		if err != nil {
			t.Fatal(err)
		}
		if rec.Source.IsSome() {
			t.Fatal("Source must be cleared once restored dir starts at a new empty destination")
		}
		if err := n2.Close(context.Background(), true); err != nil {
			t.Fatal(err)
		}
		// Takeover of oldStore from newDir must now fail because Source is gone.
		_, err = RunTakeover(t.Context(), TakeoverOptions{
			FS:            vfs.OS{},
			Dir:           newDir,
			Clock:         clock.Real{},
			RevertSending: true,
			Run: func(ctx context.Context, host backup.TakeoverHost, records *backup.RecordStore) (backup.TakeoverResult, error) {
				return backup.Takeover(ctx, backup.TakeoverOptions{
					Store:           oldStore,
					DestinationName: "mem://old",
					DestinationURL:  "mem://old",
					DataDir:         newDir,
					Records:         records,
					Host:            host,
					Clock:           clock.Real{},
					Yes:             true,
				})
			},
		})
		if err == nil {
			t.Fatal("expected takeover of old destination to fail after starting at new empty destination")
		}
	})
}
