package node

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/backup"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/format/stamp"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"google.golang.org/protobuf/proto"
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
	now := backupfmt.UnixNanos(clock.Real{}.WallNow().Time().UTC().UnixNano())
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
					Parent:                backupfmt.TakeoverNoParent{Reason: backupfmt.TakeoverNoCutNoCommit},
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
					Parent:                backupfmt.TakeoverNoParent{Reason: backupfmt.TakeoverNoCutNoCommit},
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
				Parent:                backupfmt.TakeoverNoParent{Reason: backupfmt.TakeoverNoCutNoCommit},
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
	oldKey := readMetaSigningKey(t, n)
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
	rotatedKey := readMetaSigningKey(t, n2)
	if rotatedKey == oldKey {
		t.Fatal("takeover did not rotate stamp_signing_key")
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
	// Verify Meta shard itself carries newDH and rotatedKey across restart.
	if err := n2.Close(context.Background(), true); err != nil {
		t.Fatal(err)
	}
	n3, gotDH3 := seedTakeoverTestDir(t, dir, nil, "")
	defer func() { _ = n3.Close(context.Background(), true) }()
	if gotDH3 != newDH {
		t.Fatalf("DatabaseHistory after restart = %v, want %v", gotDH3, newDH)
	}
	if gotKey3 := readMetaSigningKey(t, n3); gotKey3 != rotatedKey {
		t.Fatal("stamp_signing_key changed across restart after takeover")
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
					Parent:                backupfmt.TakeoverNoParent{Reason: backupfmt.TakeoverNoCutNoCommit},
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
		// The executor stays stepped even with -background-free because this test
		// drives n.shipper.Step directly.
		n, err := Open(manualExecutor(t, Options{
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
				if next != background.Now() {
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

func makeNodeTestTableDesc(t *testing.T, tableID ids.ObjectID, res opt.Val[catalog.DMLSlotReservation]) []byte {
	t.Helper()
	int64Type := func() *internalv1.ColumnType {
		return &internalv1.ColumnType{Kind: internalv1.TypeKind_TYPE_KIND_INT64}
	}
	raw, err := proto.Marshal(&internalv1.Descriptor{
		Kind: &internalv1.Descriptor_Table{
			Table: &internalv1.TableDescriptor{
				Columns: []*internalv1.ColumnDescriptor{
					{Id: 1, Name: "id", Type: int64Type()},
					{Id: 2, Name: "v", Type: int64Type()},
				},
				PrimaryKey:      &internalv1.PrimaryKeyDescriptor{ConstraintId: 1, Name: "pk", ColumnIds: []uint32{1}},
				KeyVersion:      uint32(catalog.KeyVersion1),
				MaxColumnId:     2,
				MaxConstraintId: 1,
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	dec, err := catalog.DecodeDescriptor(tableID, raw)
	if err != nil {
		t.Fatal(err)
	}
	tbl := dec.(*catalog.Table).Clone()
	tbl.DMLReservation = res
	out, err := catalog.EncodeDescriptor(tbl)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// The IDs of the jobs that seedWithJobs writes and readStates reads.
const (
	seedTenantJobID = "019512ef-0000-7000-8000-000000004001"
	seedMetaJobID   = "019512ef-0000-7000-8000-000000004002"
)

func seedJobID(t *testing.T, text string) ids.JobID {
	t.Helper()
	id, err := ids.ParseJobID(text)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func seedWithJobs(t *testing.T, dir string) (*Node, ids.DatabaseHistory, *shardUnit) {
	t.Helper()
	const (
		tblTenant = ids.ObjectID(101)
		tblCross  = ids.ObjectID(102)
	)
	tenantJobID, metaJobID := seedJobID(t, seedTenantJobID), seedJobID(t, seedMetaJobID)
	tnRef := jobfmt.JobTenantRef{TypeID: 1, ID: "t1", TypeName: opt.None[string]()}
	tnKey := keyspace.ForTenant(1, "t1")
	n, dh := seedTakeoverTestDir(t, dir, nil, "")
	if len(n.dataShards) == 0 {
		t.Fatal("expected at least one data shard")
	}
	var tenantShard *shardUnit
	for _, sh := range n.dataShards {
		if sh.id != shardmap.GlobalID {
			tenantShard = sh
			break
		}
	}
	if tenantShard == nil {
		t.Fatal("expected a tenant shard")
	}
	metaJobRec := jobfmt.JobRecord{
		ID:            metaJobID,
		Statement:     "",
		Status:        jobfmt.StatusRunning{},
		ProcessedRows: 0,
		StartedAt:     100,
		StopSeq:       2,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec: jobfmt.DMLJobSpec{
			Scope:             jobfmt.DMLCrossTenant{},
			Statement:         jobfmt.DMLUpdate{},
			TargetNamespaceID: opt.None[ids.ObjectID](),
			TargetTableID:     tblCross,
			FrozenNow:         100,
		},
	}
	rawMetaJob, err := jobfmt.EncodeJobRecord(metaJobRec)
	if err != nil {
		t.Fatal(err)
	}
	tenantJobRec := jobfmt.JobRecord{
		ID:            tenantJobID,
		Statement:     "",
		Status:        jobfmt.StatusRunning{},
		ProcessedRows: 0,
		StartedAt:     200,
		StopSeq:       3,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec: jobfmt.DMLJobSpec{
			Scope: jobfmt.DMLSingleTenant{
				Tenant:                tnRef,
				Registration:          jobfmt.DMLRegistrationUnbound{},
				LeaseEpoch:            5,
				CredentialTenantBound: false,
			},
			Statement:         jobfmt.DMLUpdate{},
			TargetNamespaceID: opt.None[ids.ObjectID](),
			TargetTableID:     tblTenant,
			FrozenNow:         200,
		},
	}
	rawTenantJob, err := jobfmt.EncodeJobRecord(tenantJobRec)
	if err != nil {
		t.Fatal(err)
	}
	leaseVal, err := keyspace.EncodeTableJobLeaseEpoch(5)
	if err != nil {
		t.Fatal(err)
	}
	if err := commitMutationsOnShard(t.Context(), n, n.meta, []logentry.Mutation{
		logentry.TablePut{Key: keyspace.DescriptorKey(tblTenant), Value: makeNodeTestTableDesc(t, tblTenant, opt.None[catalog.DMLSlotReservation]())},
		logentry.TablePut{Key: keyspace.DescriptorKey(tblCross), Value: makeNodeTestTableDesc(t, tblCross, opt.Some(catalog.DMLSlotReservation{JobID: metaJobID, StopSeq: 2, Paused: false}))},
		logentry.TablePut{Key: keyspace.JobKey(metaJobID), Value: rawMetaJob},
		logentry.TablePut{Key: keyspace.TableJobLeaseKey(tblTenant, tenantShard.id), Value: leaseVal},
	}, true); err != nil {
		t.Fatalf("seed meta job: %v", err)
	}
	activeKey, err := keyspace.ActiveDmlJobKey(tnKey, tenantJobID)
	if err != nil {
		t.Fatal(err)
	}
	if err := commitMutationsOnShard(t.Context(), n, tenantShard, []logentry.Mutation{
		logentry.TablePut{Key: activeKey, Value: rawTenantJob},
	}, false); err != nil {
		t.Fatalf("seed tenant job: %v", err)
	}
	return n, dh, tenantShard
}

func readStates(t *testing.T, n *Node, tenantShard *shardUnit) (metaState, tenantState jobfmt.JobState, metaStop, tenantStop uint64) {
	t.Helper()
	tenantJobID, metaJobID := seedJobID(t, seedTenantJobID), seedJobID(t, seedMetaJobID)
	tnKey := keyspace.ForTenant(1, "t1")
	mv, err := n.meta.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	rawMeta, found, gerr := mv.Get(keyspace.JobKey(metaJobID))
	if err := errors.Join(gerr, mv.Close()); err != nil || !found {
		t.Fatalf("read meta job: found=%t err=%v", found, err)
	}
	mRec, err := jobfmt.DecodeJobRecord(rawMeta)
	if err != nil {
		t.Fatal(err)
	}
	activeKey, err := keyspace.ActiveDmlJobKey(tnKey, tenantJobID)
	if err != nil {
		t.Fatal(err)
	}
	tv, err := tenantShard.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	rawTenant, found, gerr := tv.Get(activeKey)
	if err := errors.Join(gerr, tv.Close()); err != nil || !found {
		t.Fatalf("read tenant job: found=%t err=%v", found, err)
	}
	tRec, err := jobfmt.DecodeJobRecord(rawTenant)
	if err != nil {
		t.Fatal(err)
	}
	return mRec.State(), tRec.State(), mRec.StopSeq, tRec.StopSeq
}

func TestFirstStartAfterTakeoverJobsRestoredVsProduction(t *testing.T) {
	for _, restored := range []bool{true, false} {
		name := "production"
		if restored {
			name = "restored"
		}
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "data")
			n, dh, _ := seedWithJobs(t, dir)
			if err := n.Close(context.Background(), true); err != nil {
				t.Fatal(err)
			}
			newDH, recEnv := makeWonRecordFile(t, nil, dh, `file dir="/tmp/b"`, restored)
			if err := os.WriteFile(filepath.Join(dir, backup.RecordFile), recEnv, 0o600); err != nil {
				t.Fatal(err)
			}
			n2, gotDH := seedTakeoverTestDir(t, dir, nil, "")
			defer func() { _ = n2.Close(context.Background(), true) }()
			if gotDH != newDH {
				t.Fatalf("DatabaseHistory = %v, want %v", gotDH, newDH)
			}
			var ts2 *shardUnit
			for _, sh := range n2.dataShards {
				if sh.id != shardmap.GlobalID {
					ts2 = sh
					break
				}
			}
			mState, tState, mStop, tStop := readStates(t, n2, ts2)
			if restored {
				if mState != jobfmt.JobStatePaused || tState != jobfmt.JobStatePaused {
					t.Fatalf("restored first start: meta=%s tenant=%s, want both PAUSED", mState, tState)
				}
				if mStop != 3 || tStop != 4 {
					t.Fatalf("restored stop_seq: meta=%d tenant=%d, want (3, 4)", mStop, tStop)
				}
			} else {
				if mState != jobfmt.JobStateRunning || tState != jobfmt.JobStateRunning {
					t.Fatalf("production first start: meta=%s tenant=%s, want both RUNNING", mState, tState)
				}
				if mStop != 2 || tStop != 3 {
					t.Fatalf("production stop_seq: meta=%d tenant=%d, want (2, 3)", mStop, tStop)
				}
			}
		})
	}
}

func countWALSegments(t *testing.T, dir string) int {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(dir, WALDir))
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, e := range entries {
		if !e.IsDir() && e.Name() != "LOCK" {
			n++
		}
	}
	return n
}

func TestProdUnsentWALSurvivesDryRunCancelAndSendingSignal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "data")
		store := objstore.NewMem()
		h, _, codes := testHalter()
		// The executor stays stepped even with -background-free because this test
		// drives n.shipper.Step directly and commits unsent WAL without shipping it.
		n, err := Open(manualExecutor(t, Options{
			FS:               vfs.OS{},
			Dir:              dir,
			Clock:            clock.Real{},
			SegmentSize:      4 << 10,
			CheckpointAmount: 64 << 20,
			Stop:             h.Stop,
			Backup: &backup.Options{
				Store:     store,
				URL:       "mem://prod",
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
		for range 100 {
			for {
				next, err := n.shipper.Step(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				if next != background.Now() {
					break
				}
			}
			if n.shipper.Stats().RestorableTo.IsSome() {
				break
			}
			<-clock.NewElapsedTimer(time.Second).C()
		}
		segsShipped := countWALSegments(t, dir)
		// Write committed entries into Meta across at least two new WAL segments
		// without shipping them, so PrepareCheckpoint would reclaim the sealed
		// unsent segment if RetainUntilShipped were omitted on HoldForTakeover.
		k := keyspace.DescriptorKey(ids.ObjectID(777))
		descVal := makeNodeTestTableDesc(t, ids.ObjectID(777), opt.None[catalog.DMLSlotReservation]())
		if err := commitMutationsOnShard(t.Context(), n, n.meta, []logentry.Mutation{
			logentry.TablePut{Key: k, Value: descVal},
		}, true); err != nil {
			t.Fatalf("commit unsent meta mutation: %v", err)
		}
		unsentLSN := n.meta.machine.AppliedLSN()
		nextObjID := uint64(778)
		for range 32 {
			if countWALSegments(t, dir) >= segsShipped+2 {
				break
			}
			muts := make([]logentry.Mutation, 0, 16)
			for range 16 {
				oid := ids.ObjectID(nextObjID)
				nextObjID++
				muts = append(muts, logentry.TablePut{
					Key:   keyspace.DescriptorKey(oid),
					Value: makeNodeTestTableDesc(t, oid, opt.None[catalog.DMLSlotReservation]()),
				})
			}
			if err := commitMutationsOnShard(t.Context(), n, n.meta, muts, true); err != nil {
				t.Fatalf("roll unsent meta WAL: %v", err)
			}
		}
		segsBefore := countWALSegments(t, dir)
		if segsBefore < segsShipped+2 {
			t.Fatalf("WAL segments = %d (shipped=%d), want at least %d so a sealed unsent segment exists", segsBefore, segsShipped, segsShipped+2)
		}
		if err := n.Close(context.Background(), false); err != nil {
			t.Fatal(err)
		}
		if len(*codes) != 0 {
			t.Fatalf("unexpected halt codes: %v", *codes)
		}

		// Run dry-run, answer N, cancel in sending, and cancel after commit 1 upload
		// (after PrepareCheckpoint runs) on the real node via RunTakeover.
		runTO := func(ctx context.Context, optsFn func(*backup.TakeoverOptions)) error {
			_, err := RunTakeover(ctx, TakeoverOptions{
				FS:            vfs.OS{},
				Dir:           dir,
				Clock:         clock.Real{},
				RevertSending: true,
				Run: func(ctx context.Context, host backup.TakeoverHost, records *backup.RecordStore) (backup.TakeoverResult, error) {
					o := backup.TakeoverOptions{
						Store:           store,
						DestinationName: "mem://prod",
						DestinationURL:  "mem://prod",
						DataDir:         dir,
						Records:         records,
						Host:            host,
						Clock:           clock.Real{},
						Yes:             true,
					}
					if optsFn != nil {
						optsFn(&o)
					}
					return backup.Takeover(ctx, o)
				},
			})
			return err
		}
		if err := runTO(t.Context(), func(o *backup.TakeoverOptions) { o.DryRun = true }); err != nil {
			t.Fatalf("dry-run: %v", err)
		}
		if err := runTO(t.Context(), func(o *backup.TakeoverOptions) {
			o.Yes = false
			o.Confirm = func(backup.TakeoverPlan) (bool, error) { return false, nil }
		}); !errors.Is(err, backup.ErrTakeoverCanceled) {
			t.Fatalf("answer N err = %v, want ErrTakeoverCanceled", err)
		}
		ctxCancel, cancel := context.WithCancel(t.Context())
		if err := runTO(ctxCancel, func(o *backup.TakeoverOptions) {
			o.Hook = func(st backup.TakeoverHookStage) {
				if st == backup.TakeoverHookAfterSendingSaved {
					cancel()
				}
			}
		}); err == nil {
			t.Fatal("expected cancel in sending")
		}
		ctxCancelCP, cancelCP := context.WithCancel(t.Context())
		if err := runTO(ctxCancelCP, func(o *backup.TakeoverOptions) {
			o.Hook = func(st backup.TakeoverHookStage) {
				if st == backup.TakeoverHookAfterCommit1Uploaded {
					cancelCP()
				}
			}
		}); err == nil {
			t.Fatal("expected cancel after commit 1 uploaded")
		}
		if segsAfter := countWALSegments(t, dir); segsAfter < segsBefore {
			t.Fatalf("unsent WAL segments dropped during takeover: before=%d after=%d", segsBefore, segsAfter)
		}
		// Opening with HoldForTakeover must retain unshipped closed WAL segments
		// even if the checkpointer runs.
		hHold, _, codesHold := testHalter()
		nHold, err := Open(withExecutor(t, Options{
			FS:              vfs.OS{},
			Dir:             dir,
			Clock:           clock.Real{},
			SegmentSize:     4 << 10,
			Stop:            hHold.Stop,
			HoldForTakeover: true,
		}))
		if err != nil {
			t.Fatalf("HoldForTakeover Open: %v", err)
		}
		if err := nHold.applyCommitted(); err != nil {
			_ = nHold.Close(context.Background(), false)
			t.Fatalf("HoldForTakeover applyCommitted: %v", err)
		}
		if err := nHold.checkpointer.Checkpoint(); err != nil {
			_ = nHold.Close(context.Background(), false)
			t.Fatalf("HoldForTakeover Checkpoint: %v", err)
		}
		segsAfterCP := countWALSegments(t, dir)
		if err := nHold.Close(context.Background(), false); err != nil {
			t.Fatalf("HoldForTakeover Close: %v", err)
		}
		if len(*codesHold) != 0 {
			t.Fatalf("unexpected halt codes in HoldForTakeover: %v", *codesHold)
		}
		if segsAfterCP < segsBefore {
			t.Fatalf("unsent WAL segments dropped during HoldForTakeover checkpoint: before=%d after=%d (fails if RetainUntilShipped was omitted)", segsBefore, segsAfterCP)
		}

		// Restart normally, ship remaining WAL, and restore: the unsent entry must survive!
		h2, _, codes2 := testHalter()
		// The executor stays stepped even with -background-free because this test
		// drives n2.shipper.Step directly.
		n2, err := Open(manualExecutor(t, Options{
			FS:               vfs.OS{},
			Dir:              dir,
			Clock:            clock.Real{},
			SegmentSize:      4 << 10,
			CheckpointAmount: 64 << 20,
			Stop:             h2.Stop,
			Backup: &backup.Options{
				Store:     store,
				URL:       "mem://prod",
				DataDir:   dir,
				Retention: time.Hour,
			},
		}))
		if err != nil {
			t.Fatalf("restart Open: %v", err)
		}
		if _, err := n2.Lead(t.Context()); err != nil {
			_ = n2.Close(context.Background(), false)
			t.Fatal(err)
		}
		<-clock.NewElapsedTimer(2 * time.Second).C()
		for range 100 {
			for {
				next, err := n2.shipper.Step(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				if next != background.Now() {
					break
				}
			}
			if len(*codes2) != 0 {
				t.Fatalf("unexpected halt codes on restart: %v", *codes2)
			}
			if r := n2.shipper.Stats().RestorableTo; r.IsSome() && n2.shipper.Stats().PendingWALBytes == 0 {
				break
			}
			<-clock.NewElapsedTimer(time.Second).C()
		}
		if err := n2.Close(context.Background(), true); err != nil {
			t.Fatal(err)
		}
		restoredDir := filepath.Join(t.TempDir(), "restored")
		if _, err := backup.Restore(t.Context(), backup.RestoreOptions{FS: vfs.OS{}, Store: store, DataDir: restoredDir}); err != nil {
			t.Fatalf("Restore after unsent WAL restart: %v", err)
		}
		n3, _ := seedTakeoverTestDir(t, restoredDir, nil, "")
		defer func() { _ = n3.Close(context.Background(), false) }()
		if got := n3.meta.machine.AppliedLSN(); got < unsentLSN {
			t.Fatalf("restored meta LSN = %d, want >= %d", got, unsentLSN)
		}
		mv, err := n3.meta.machine.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		_, found, gerr := mv.Get(k)
		if err := errors.Join(gerr, mv.Close()); err != nil || !found {
			t.Fatalf("unsent WAL entry missing after restart+restore: found=%t err=%v (this fails if RetainUntilShipped was omitted)", found, err)
		}
	})
}

func TestRestoredTakeoverKilledJobFinishedAtUsesWallClock(t *testing.T) {
	day0 := time.Date(2026, time.December, 1, 8, 40, 0, 0, time.UTC)
	day20 := day0.Add(20 * 24 * time.Hour)
	dir := filepath.Join(t.TempDir(), "data")
	clk := &mutableNodeClock{now: day20}
	h, _, codes := testHalter()
	n1, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clk, Stop: h.Stop}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := n1.Lead(t.Context()); err != nil {
		_ = n1.Close(context.Background(), false)
		t.Fatal(err)
	}
	dh, ok := n1.DatabaseHistory().Get()
	if !ok {
		t.Fatal("missing DatabaseHistory")
	}
	jobID := seedJobID(t, seedMetaJobID)
	rec := jobfmt.JobRecord{
		ID:            jobID,
		Statement:     "",
		Status:        jobfmt.StatusRunning{},
		ProcessedRows: 0,
		StartedAt:     100,
		StopSeq:       2,
		Owner:         jobfmt.JobOwner{Origin: jobfmt.OriginUser{}, Roles: nil, Credential: jobfmt.NoCredential{}},
		Spec: jobfmt.DMLJobSpec{
			Scope:             jobfmt.DMLCrossTenant{},
			Statement:         jobfmt.DMLUpdate{},
			TargetNamespaceID: opt.None[ids.ObjectID](),
			TargetTableID:     ids.ObjectID(999),
			FrozenNow:         100,
		},
	}
	rawJob, err := jobfmt.EncodeJobRecord(rec)
	if err != nil {
		t.Fatal(err)
	}
	if err := commitMutationsOnShard(t.Context(), n1, n1.meta, []logentry.Mutation{
		logentry.TablePut{Key: keyspace.JobKey(jobID), Value: rawJob},
	}, false); err != nil {
		t.Fatal(err)
	}
	if err := n1.Close(context.Background(), true); err != nil {
		t.Fatal(err)
	}
	_, recEnv := makeWonRecordFile(t, nil, dh, `file dir="/tmp/b"`, true)
	if err := os.WriteFile(filepath.Join(dir, backup.RecordFile), recEnv, 0o600); err != nil {
		t.Fatal(err)
	}
	// Step wall clock back 20 days behind the Meta entry stamp before takeover.
	clk.set(day0)
	h2, _, codes2 := testHalter()
	n2, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clk, Stop: h2.Stop}))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = n2.Close(context.Background(), true) }()
	if _, err := n2.Lead(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(*codes) != 0 || len(*codes2) != 0 {
		t.Fatalf("unexpected halt codes: %v %v", *codes, *codes2)
	}
	if stamp := n2.meta.currentAdj().Stamp().Time(); stamp.Before(day20) {
		t.Fatalf("termClock stamp = %s, want >= %s", stamp, day20)
	}
	mv, err := n2.meta.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	rawOut, found, gerr := mv.Get(keyspace.JobKey(jobID))
	if err := errors.Join(gerr, mv.Close()); err != nil || !found {
		t.Fatalf("read killed meta job: found=%t err=%v", found, err)
	}
	outRec, err := jobfmt.DecodeJobRecord(rawOut)
	if err != nil {
		t.Fatal(err)
	}
	killed, ok := outRec.Status.(jobfmt.StatusKilled)
	if !ok {
		t.Fatalf("meta job status = %T, want StatusKilled", outRec.Status)
	}
	if killed.FinishedAt != ids.EpochMicrosOf(day0) {
		t.Fatalf("killed job FinishedAt = %d (%s), want wall clock %d (%s)", killed.FinishedAt, killed.FinishedAt.Time(), ids.EpochMicrosOf(day0), day0)
	}
}

func readMetaSigningKey(t *testing.T, n *Node) [stamp.SigningKeySize]byte {
	t.Helper()
	mv, err := n.meta.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	raw, found, gerr := mv.Get(keyspace.StampSigningKeyKey())
	if err := errors.Join(gerr, mv.Close()); err != nil || !found {
		t.Fatalf("read meta stamp_signing_key: found=%v err=%v", found, err)
	}
	sk, err := stamp.DecodeSigningKey(raw)
	if err != nil {
		t.Fatalf("decode meta stamp_signing_key: %v", err)
	}
	return sk.Bytes()
}

func TestTakeoverRetryMissingSigningKeyCorrupted(t *testing.T) {
	var zeroKey [stamp.SigningKeySize]byte
	var shortKey [stamp.SigningKeySize - 1]byte
	for i := range shortKey {
		shortKey[i] = byte(i + 1)
	}
	for _, tc := range []struct {
		name  string
		wonID bool
		mut   logentry.Mutation
	}{
		{"won_id_missing_key", true, logentry.TableDelete{Key: keyspace.StampSigningKeyKey()}},
		{"won_id_zero_key", true, logentry.TablePut{Key: keyspace.StampSigningKeyKey(), Value: zeroKey[:]}},
		{"won_id_short_key", true, logentry.TablePut{Key: keyspace.StampSigningKeyKey(), Value: shortKey[:]}},
		{"old_id_missing_key", false, logentry.TableDelete{Key: keyspace.StampSigningKeyKey()}},
		{"old_id_zero_key", false, logentry.TablePut{Key: keyspace.StampSigningKeyKey(), Value: zeroKey[:]}},
		{"missing_id", false, logentry.TableDelete{Key: keyspace.DatabaseIdKey()}},
		{"zero_id", false, logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: make([]byte, ids.DatabaseHistorySize)}},
		{"short_id", false, logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: []byte{1, 2, 3}}},
	} {
		for _, restored := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/restored=%v", tc.name, restored), func(t *testing.T) {
				dir := filepath.Join(t.TempDir(), "data")
				n1, oldDH := seedTakeoverTestDir(t, dir, nil, "")
				newDH, recEnv := makeWonRecordFile(t, nil, oldDH, `file dir="/tmp/b"`, restored)
				var muts []logentry.Mutation
				if tc.wonID {
					rawNew := newDH.Bytes()
					muts = append(muts, logentry.TablePut{Key: keyspace.DatabaseIdKey(), Value: rawNew[:]})
				}
				muts = append(muts, tc.mut)
				if err := commitMutationsOnShard(t.Context(), n1, n1.meta, muts, false); err != nil {
					_ = n1.Close(context.Background(), false)
					t.Fatal(err)
				}
				if err := n1.Close(context.Background(), true); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(dir, backup.RecordFile), recEnv, 0o600); err != nil {
					t.Fatal(err)
				}
				h2, _, _ := testHalter()
				n2, err := Open(withExecutor(t, Options{FS: vfs.OS{}, Dir: dir, Clock: clock.Real{}, Stop: h2.Stop}))
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = n2.Close(context.Background(), false) }()
				if _, err := n2.Lead(t.Context()); !errors.Is(err, diskerr.ErrDataCorrupted) {
					t.Fatalf("Lead(%s) = %v, want ErrDataCorrupted", tc.name, err)
				}
				wonOpt, werr := backup.LoadWonTakeover(n2.records)
				if werr != nil {
					t.Fatalf("LoadWonTakeover(%s): %v", tc.name, werr)
				}
				if !wonOpt.IsSome() {
					t.Fatalf("LoadWonTakeover(%s) returned None; corrupt takeover consumed the won record", tc.name)
				}
			})
		}
	}
}

// A takeover that writes a new identity makes a signing key that differs from
// the persisted one.
func TestPlanTakeoverIdentityRotatesPastPreviousKey(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	n, oldDH := seedTakeoverTestDir(t, dir, nil, "")
	defer func() { _ = n.Close(context.Background(), false) }()
	newDH, _ := makeWonRecordFile(t, nil, oldDH, `file dir="/tmp/b"`, false)
	prev := readMetaSigningKey(t, n)
	next := prev
	next[0] ^= 0xff
	v, err := n.meta.machine.Views().View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = v.Close() }()
	muts, already, err := planTakeoverIdentity(v, newDH, bytes.NewReader(append(append([]byte(nil), prev[:]...), next[:]...)))
	if err != nil || already || len(muts) != 2 {
		t.Fatalf("planTakeoverIdentity = (%d mutations, %v, %v), want 2 mutations", len(muts), already, err)
	}
	put, ok := muts[1].(logentry.TablePut)
	if !ok || !bytes.Equal(put.Value, next[:]) {
		t.Fatalf("planned signing key mutation = %+v, want the key after the persisted one", muts[1])
	}
}
