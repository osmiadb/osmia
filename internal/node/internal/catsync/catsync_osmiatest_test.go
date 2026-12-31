//go:build osmiatest

package catsync

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func TestDropDeltasLeavesScheduleVersion(t *testing.T) {
	s := New(Config{
		BaseVersion: 0,
		Meta: MetaShard{
			View:               nil,
			WaitApplied:        nil,
			WaitCatalogApplied: nil,
			CatalogVersion:     nil,
		},
		DataShards: []Shard{{
			ID:                 "global",
			IsGlobal:           true,
			CatalogVersion:     func() logentry.LSN { return 0 },
			CommittedLSN:       nil,
			Leading:            nil,
			Alone:              nil,
			View:               nil,
			WaitCatalogApplied: nil,
			WaitAppliedLSN:     nil,
			StoppedFor:         nil,
			AddPendingAudit:    nil,
			EmitDropKillEvents: nil,
			NoteDropKillsLeft:  nil,
		}},
		WakeTransitions: func() {},
		WakeRetirement:  func() {},
		WakeOutboxRetry: func() {},
		ConsumersReady:  func(ids.ShardID, []ids.ObjectID) {},
		OnDroppedTables: nil,
	})
	schedRaw, err := catalog.EncodeDescriptor(testSchedule(7))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.RecordDelta(5, opt.None[ids.Stamp](), []logentry.Mutation{logentry.TablePut{Key: catalog.DescriptorKey(7), Value: schedRaw}}); err != nil {
		t.Fatal(err)
	}
	if !s.HasDeltasFor(0, 5) {
		t.Fatal("HasDeltasFor(0, 5) = false, want true")
	}
	s.DropDeltas(100)
	if s.ScheduleVersion() != 5 {
		t.Fatalf("ScheduleVersion after DropDeltas = %d, want 5", s.ScheduleVersion())
	}
	if s.HasDeltasFor(4, 5) {
		t.Fatal("HasDeltasFor(4, 5) = true after DropDeltas(100)")
	}
}

func TestAcquireGateSerializesSyncShard(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var catVer atomic.Uint64
		s := New(Config{
			BaseVersion: 0,
			Meta: MetaShard{
				View:               nil,
				WaitApplied:        nil,
				WaitCatalogApplied: nil,
				CatalogVersion:     nil,
			},
			DataShards: []Shard{{
				ID:             "shard_1",
				IsGlobal:       false,
				CatalogVersion: func() logentry.LSN { return logentry.LSN(catVer.Load()) },
				CommittedLSN:   nil,
				Leading:        nil,
				Alone:          nil,
				View:           nil,
				WaitCatalogApplied: func(context.Context) error {
					catVer.Store(5)
					return nil
				},
				WaitAppliedLSN:     nil,
				StoppedFor:         nil,
				AddPendingAudit:    nil,
				EmitDropKillEvents: nil,
				NoteDropKillsLeft:  nil,
			}},
			WakeTransitions: func() {},
			WakeRetirement:  func() {},
			WakeOutboxRetry: func() {},
			ConsumersReady:  func(ids.ShardID, []ids.ObjectID) {},
			OnDroppedTables: nil,
		})
		release, err := s.AcquireGate("shard_1")
		if err != nil {
			t.Fatalf("AcquireGate: %v", err)
		}
		done := make(chan struct{})
		w := testworkers.Start(1, func(int) error {
			defer close(done)
			return s.SyncShardsTo(t.Context(), 5, "shard_1")
		})
		synctest.Wait()
		select {
		case <-done:
			release()
			_ = w.Wait()
			t.Fatal("SyncShardsTo bypassed held gate")
		default:
		}
		release()
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestAcquireGateRejectsUnknownShard(t *testing.T) {
	s := New(Config{
		BaseVersion: 0,
		Meta: MetaShard{
			View:               nil,
			WaitApplied:        nil,
			WaitCatalogApplied: nil,
			CatalogVersion:     nil,
		},
		DataShards: []Shard{{
			ID:                 "shard_1",
			IsGlobal:           false,
			CatalogVersion:     func() logentry.LSN { return 0 },
			CommittedLSN:       nil,
			Leading:            nil,
			Alone:              nil,
			View:               nil,
			WaitCatalogApplied: nil,
			WaitAppliedLSN:     nil,
			StoppedFor:         nil,
			AddPendingAudit:    nil,
			EmitDropKillEvents: nil,
			NoteDropKillsLeft:  nil,
		}},
		WakeTransitions: func() {},
		WakeRetirement:  func() {},
		WakeOutboxRetry: func() {},
		ConsumersReady:  func(ids.ShardID, []ids.ObjectID) {},
		OnDroppedTables: nil,
	})
	release, err := s.AcquireGate("missing")
	if err == nil || release != nil {
		t.Fatalf("AcquireGate(missing) = (release!=nil: %t, %v), want (false, non-nil error)", release != nil, err)
	}
}

func TestRowPutsReportsCorruptObjectID(t *testing.T) {
	_, err := rowPuts(nil, []logentry.Mutation{logentry.TablePut{Key: catalog.DescriptorKey(77), Value: []byte{0xff}}})
	if err == nil || !strings.Contains(err.Error(), "object 77") {
		t.Fatalf("rowPuts over corrupt descriptor = %v, want error naming object 77", err)
	}
}
