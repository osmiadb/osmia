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
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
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

func TestFirstStartAfterTakeoverJobsRestoredVsProduction(t *testing.T) {
	const (
		tblTenant = ids.ObjectID(101)
		tblCross  = ids.ObjectID(102)
	)
	tenantJobID, err := ids.ParseJobID("019512ef-0000-7000-8000-000000004001")
	if err != nil {
		t.Fatal(err)
	}
	metaJobID, err := ids.ParseJobID("019512ef-0000-7000-8000-000000004002")
	if err != nil {
		t.Fatal(err)
	}
	tnRef := jobfmt.JobTenantRef{TypeID: 1, ID: "t1", TypeName: opt.None[string]()}
	tnKey := keyspace.ForTenant(1, "t1")

	seedWithJobs := func(t *testing.T, dir string) (*Node, ids.DatabaseHistory, *shardUnit) {
		t.Helper()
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

	readStates := func(t *testing.T, n *Node, tenantShard *shardUnit) (metaState, tenantState jobfmt.JobState, metaStop, tenantStop uint64) {
		t.Helper()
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

	// Start with an unreachable destination: Lead applies won.Identity, then VerifyDestinationAtBoot
	// refuses because SupersededMark matches won.Identity!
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
	if _, err := n2.Lead(t.Context()); err != nil {
		t.Fatalf("Lead: %v", err)
	}
	if got, ok := n2.DatabaseHistory().Get(); !ok || got != newDH {
		t.Fatalf("DatabaseHistory = (%v, %t), want %v", got, ok, newDH)
	}
	rec2, err := n2.records.Get()
	if err != nil {
		t.Fatal(err)
	}
	if sup, ok := rec2.Superseded.Get(); !ok || sup.Identity != newDH || sup.ByHistory != 3 {
		t.Fatalf("SupersededMark = (%+v, %t), want identity=%v by=3", sup, ok, newDH)
	}
	if err := n2.shipper.VerifyDestinationAtBoot(t.Context()); err == nil {
		t.Fatal("expected VerifyDestinationAtBoot to refuse superseded identity when destination is unreachable")
	}
}

type failingBackupStore struct {
	objstore.Store
	err error
}

func (f failingBackupStore) Get(context.Context, backupfmt.ObjectKey) ([]byte, error) {
	return nil, f.err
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
		n, err := Open(withExecutor(t, Options{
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
				if !next.More {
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
		n2, err := Open(withExecutor(t, Options{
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
				if !next.More {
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
