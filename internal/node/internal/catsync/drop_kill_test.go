package catsync

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/node/internal/shardcommit"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func seedTableDescriptor(t *testing.T, m *statemachine.Machine, tableID catalog.ObjectID) {
	t.Helper()
	tbl := catalog.NewTable(tableID)
	colID, err := tbl.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if err := tbl.SetPrimaryKey("pk", []catalog.ColumnID{colID}); err != nil {
		t.Fatal(err)
	}
	raw, err := catalog.EncodeDescriptor(tbl)
	if err != nil {
		t.Fatal(err)
	}
	entry, err := logentry.EncodeEntry(logentry.Entry{
		LSN:        1,
		LeaderTime: ids.Stamp(1),
		Mutations: []logentry.Mutation{
			logentry.TablePut{Key: catalog.DescriptorKey(tableID), Value: raw},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(1, entry); err != nil {
		t.Fatal(err)
	}
}

type scriptedLeader struct {
	commitFn func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error)
	released []logentry.Ticket
}

func (l *scriptedLeader) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	return l.commitFn(ctx, req)
}

func (l *scriptedLeader) Release(tk logentry.Ticket) { l.released = append(l.released, tk) }

type scriptedAlone struct {
	queryprocessor.Alone
	lsn      logentry.LSN
	commitFn func(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error)
	ended    int
}

func (a *scriptedAlone) LSN() logentry.LSN { return a.lsn }
func (a *scriptedAlone) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	return a.commitFn(ctx, req)
}
func (a *scriptedAlone) End() { a.ended++ }

func TestDropSyncInvokesOnDroppedTablesOnBuildAbortedAndBuildAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := openCatsyncMachine(t, vfs.NewMem(), "shard")
		seedTableDescriptor(t, m, 10)

		var (
			callbackCalls  int
			callbackLSNs   []logentry.LSN
			committedCalls int
			waitedLSNs     []logentry.LSN
			catVer         atomic.Uint64
			attempt        int
			seenReads      [][]commitrequest.Range
			seenMuts       []int
		)
		catVer.Store(1)
		activeRange := commitrequest.Range{Lower: keys.ActiveDmlJob.Tag(), Upper: keys.ActiveDmlJob.End()}
		fl := &scriptedLeader{commitFn: func(_ context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			attempt++
			seenReads = append(seenReads, slices.Clone(req.Reads))
			seenMuts = append(seenMuts, len(req.Mutations))
			switch attempt {
			case 1:
				// Simulate a racing StartJob committing at LSN 2 before this sync commits.
				raw, err := logentry.EncodeEntry(logentry.Entry{LSN: 2, LeaderTime: ids.Stamp(2)})
				if err != nil {
					return commitrequest.Answer{}, err
				}
				if err := m.Apply(2, raw); err != nil {
					return commitrequest.Answer{}, err
				}
				return commitrequest.Answer{Kind: commitrequest.Aborted, LSN: 2}, nil
			case 2:
				// Simulate an unrelated catalog bump before target version 5.
				raw, err := logentry.EncodeEntry(logentry.Entry{LSN: 3, LeaderTime: ids.Stamp(3), CatalogVersion: 3})
				if err != nil {
					return commitrequest.Answer{}, err
				}
				if err := m.Apply(3, raw); err != nil {
					return commitrequest.Answer{}, err
				}
				return commitrequest.Answer{Kind: commitrequest.BuildAgain, Catalog: 3}, nil
			default:
				return commitrequest.Answer{Kind: commitrequest.Committed, LSN: 4}, nil
			}
		}}
		s := New(Config{
			BaseVersion: 0,
			Meta: MetaShard{
				View:               m.Views().View,
				WaitApplied:        nil,
				WaitCatalogApplied: nil,
				CatalogVersion:     nil,
			},
			DataShards: []Shard{{
				ID:             "shard_1",
				IsGlobal:       false,
				CatalogVersion: func() logentry.LSN { return logentry.LSN(catVer.Load()) },
				CommittedLSN:   func() logentry.LSN { return 1 },
				Leading:        func() (shardcommit.Leader, error) { return fl, nil },
				Alone:          nil,
				View:           m.Views().View,
				WaitCatalogApplied: func(context.Context) error {
					return nil
				},
				WaitAppliedLSN: func(_ context.Context, target logentry.LSN) error {
					waitedLSNs = append(waitedLSNs, target)
					switch target {
					case 4:
						catVer.Store(5)
					case 3:
						catVer.Store(3)
					}
					return nil
				},
				StoppedFor:         nil,
				AddPendingAudit:    nil,
				EmitDropKillEvents: nil,
				NoteDropKillsLeft:  nil,
			}},
			WakeTransitions: func() {},
			WakeRetirement:  func() {},
			WakeOutboxRetry: func() {},
			ConsumersReady:  func(ids.ShardID, []ids.ObjectID) {},
			OnDroppedTables: func(v *statemachine.View, shardID ids.ShardID, dropped []ids.ObjectID) (DropJobKillPlan, error) {
				if shardID != "shard_1" || !slices.Equal(dropped, []ids.ObjectID{10}) {
					t.Errorf("OnDroppedTables(%q, %v), want (shard_1, [10])", shardID, dropped)
				}
				callbackCalls++
				callbackLSNs = append(callbackLSNs, v.LSN())
				return DropJobKillPlan{
					Reads:       []commitrequest.Range{activeRange},
					Writes:      nil,
					Mutations:   []logentry.Mutation{logentry.TableDelete{Key: append(keys.ActiveDmlJob.Tag(), byte(callbackCalls))}},
					CommitFills: nil,
					Killed:      nil,
					Committed: func(context.Context) {
						committedCalls++
					},
				}, nil
			},
		})
		if err := s.ApplyDelta(t.Context(), "shard_1", 5, []logentry.Mutation{
			logentry.TableDelete{Key: catalog.DescriptorKey(10)},
		}); err != nil {
			t.Fatalf("ApplyDelta: %v", err)
		}
		if callbackCalls != 3 || !slices.Equal(callbackLSNs, []logentry.LSN{1, 2, 3}) {
			t.Fatalf("OnDroppedTables calls=%d LSNs=%v, want 3 calls at [1 2 3]", callbackCalls, callbackLSNs)
		}
		if committedCalls != 1 {
			t.Fatalf("Committed called %d times, want 1", committedCalls)
		}
		// Each retry must replace (not duplicate) the drop-kill read range and mutations.
		for i, reads := range seenReads {
			if len(reads) != 1 || !bytes.Equal(reads[0].Lower, activeRange.Lower) || !bytes.Equal(reads[0].Upper, activeRange.Upper) {
				t.Fatalf("attempt %d Reads = %+v, want single [0x2a, 0x2b)", i+1, reads)
			}
			if seenMuts[i] != 2 {
				t.Fatalf("attempt %d len(Mutations) = %d, want 2 (no duplicate accumulation)", i+1, seenMuts[i])
			}
		}
		if !slices.Contains(waitedLSNs, 2) {
			t.Fatalf("OnAborted did not wait for conflicting LSN 2 before reopening View: waited=%v", waitedLSNs)
		}
	})
}

func TestDropSyncAntiStarvationEscalatesToAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := openCatsyncMachine(t, vfs.NewMem(), "shard")
		seedTableDescriptor(t, m, 10)

		var (
			catVer        atomic.Uint64
			leadAttempts  atomic.Int32
			aloneAttempts atomic.Int32
			killedLSNs    []logentry.LSN
		)
		catVer.Store(1)
		activeRange := commitrequest.Range{Lower: keys.ActiveDmlJob.Tag(), Upper: keys.ActiveDmlJob.End()}

		// Simulate back-to-back 0x2a writers aborting every non-Alone drop sync.
		var latestLSN atomic.Uint64
		latestLSN.Store(1)
		var aloneObj *scriptedAlone
		fl := &scriptedLeader{commitFn: func(_ context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
			leadAttempts.Add(1)
			hasRange := slices.ContainsFunc(req.Reads, func(r commitrequest.Range) bool {
				return bytes.Equal(r.Lower, activeRange.Lower) && bytes.Equal(r.Upper, activeRange.Upper)
			})
			if !hasRange {
				t.Error("drop sync dropped [0x2a, 0x2b) from req.Reads")
			}
			// Advance LSN with a racing 0x2a registration.
			next := logentry.LSN(latestLSN.Add(1))
			raw, err := logentry.EncodeEntry(logentry.Entry{LSN: next, LeaderTime: ids.Stamp(next)})
			if err != nil {
				return commitrequest.Answer{}, err
			}
			if err := m.Apply(next, raw); err != nil {
				return commitrequest.Answer{}, err
			}
			return commitrequest.Answer{Kind: commitrequest.Aborted, LSN: next}, nil
		}}

		s := New(Config{
			BaseVersion: 0,
			Meta: MetaShard{
				View:               m.Views().View,
				WaitApplied:        nil,
				WaitCatalogApplied: nil,
				CatalogVersion:     nil,
			},
			DataShards: []Shard{{
				ID:             "shard_1",
				IsGlobal:       false,
				CatalogVersion: func() logentry.LSN { return logentry.LSN(catVer.Load()) },
				CommittedLSN:   func() logentry.LSN { return logentry.LSN(latestLSN.Load()) },
				Leading:        func() (shardcommit.Leader, error) { return fl, nil },
				Alone: func(context.Context) (queryprocessor.Alone, error) {
					aloneObj = &scriptedAlone{
						lsn: logentry.LSN(latestLSN.Load()),
						commitFn: func(_ context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
							aloneAttempts.Add(1)
							if req.Snapshot != logentry.LSN(latestLSN.Load()) {
								t.Errorf("Alone commit Snapshot = %d, want latest LSN %d", req.Snapshot, latestLSN.Load())
							}
							return commitrequest.Answer{Kind: commitrequest.Committed, LSN: logentry.LSN(latestLSN.Add(1))}, nil
						},
					}
					return aloneObj, nil
				},
				View: m.Views().View,
				WaitCatalogApplied: func(context.Context) error {
					return nil
				},
				WaitAppliedLSN: func(_ context.Context, target logentry.LSN) error {
					if target >= logentry.LSN(latestLSN.Load()) && aloneAttempts.Load() > 0 {
						catVer.Store(5)
					}
					return nil
				},
				StoppedFor:         nil,
				AddPendingAudit:    nil,
				EmitDropKillEvents: nil,
				NoteDropKillsLeft:  nil,
			}},
			WakeTransitions: func() {},
			WakeRetirement:  func() {},
			WakeOutboxRetry: func() {},
			ConsumersReady:  func(ids.ShardID, []ids.ObjectID) {},
			OnDroppedTables: func(v *statemachine.View, _ ids.ShardID, _ []ids.ObjectID) (DropJobKillPlan, error) {
				killedLSNs = append(killedLSNs, v.LSN())
				return DropJobKillPlan{
					Reads:       []commitrequest.Range{activeRange},
					Writes:      nil,
					Mutations:   nil,
					CommitFills: nil,
					Killed:      nil,
					Committed:   nil,
				}, nil
			},
		})

		err := s.ApplyDelta(t.Context(), "shard_1", 5, []logentry.Mutation{
			logentry.TableDelete{Key: catalog.DescriptorKey(10)},
		})
		if err != nil {
			t.Fatalf("ApplyDelta starved or failed: %v", err)
		}
		if leadAttempts.Load() != dropAloneConflictThreshold || aloneAttempts.Load() != 1 {
			t.Fatalf("leadAttempts=%d aloneAttempts=%d, want %d and 1", leadAttempts.Load(), aloneAttempts.Load(), dropAloneConflictThreshold)
		}
		if aloneObj == nil || aloneObj.ended == 0 {
			t.Fatal("Alone.End was not called")
		}
		if got := killedLSNs[len(killedLSNs)-1]; got != 3 {
			t.Fatalf("final OnDroppedTables saw LSN %d, want 3", got)
		}
	})
}

func TestDropPlanRebuildsDiffPendingFromSameView(t *testing.T) {
	m := openCatsyncMachine(t, vfs.NewMem(), "shard")
	seedTableDescriptor(t, m, 10)
	dpKey := streamkey.StreamDiffPendingKey(20)
	raw, err := logentry.EncodeEntry(logentry.Entry{LSN: 2, LeaderTime: ids.Stamp(2), Mutations: []logentry.Mutation{
		logentry.TablePut{Key: dpKey, Value: streamkey.EncodeDiffPending(streamkey.DiffPending{Cursor: 42})},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(2, raw); err != nil {
		t.Fatal(err)
	}
	fl := &fakeLeader{answers: []commitrequest.Answer{{Kind: commitrequest.Committed, LSN: 3}}}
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
			CommittedLSN:       func() logentry.LSN { return 2 },
			Leading:            func() (shardcommit.Leader, error) { return fl, nil },
			Alone:              nil,
			View:               m.Views().View,
			WaitCatalogApplied: func(context.Context) error { return nil },
			WaitAppliedLSN:     func(context.Context, logentry.LSN) error { return nil },
			StoppedFor:         nil,
			AddPendingAudit:    nil,
			EmitDropKillEvents: nil,
			NoteDropKillsLeft:  nil,
		}},
		WakeTransitions: func() {},
		WakeRetirement:  func() {},
		WakeOutboxRetry: func() {},
		ConsumersReady:  func(ids.ShardID, []ids.ObjectID) {},
		OnDroppedTables: func(*statemachine.View, ids.ShardID, []ids.ObjectID) (DropJobKillPlan, error) {
			return DropJobKillPlan{Reads: nil, Writes: nil, Mutations: nil, CommitFills: nil, Killed: nil, Committed: nil}, nil
		},
	})
	post, err := s.applyDiff(t.Context(), s.byID["shard_1"], 1, 5, opt.None[ids.Stamp](), []logentry.Mutation{
		logentry.TablePut{Key: dpKey, Value: streamkey.EncodeDiffPending(streamkey.DiffPending{})},
		logentry.TableDelete{Key: catalog.DescriptorKey(10)},
	})
	if err != nil {
		t.Fatalf("applyDiff: %v", err)
	}
	if post != nil {
		post(t.Context())
	}
	req := fl.reqs[0]
	dp, err := streamkey.DecodeDiffPending(req.Mutations[0].(logentry.TablePut).Value)
	if err != nil {
		t.Fatal(err)
	}
	if req.Snapshot != 2 || dp.Cursor != 42 || !dp.NeedsPass {
		t.Fatalf("Snapshot=%d diff_pending=%+v, want Snapshot=2 Cursor=42 NeedsPass=true", req.Snapshot, dp)
	}
}

func TestDropSyncReleasesTicketAndGateBeforePartnerRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := openCatsyncMachine(t, vfs.NewMem(), "shard")
		seedTableDescriptor(t, m, 10)
		var catVer atomic.Uint64
		catVer.Store(1)
		entered := make(chan struct{})
		proceed := make(chan struct{})
		tk := logentry.NewTicket(1, 11)
		fl := &scriptedLeader{commitFn: func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
			return commitrequest.Answer{Kind: commitrequest.Committed, LSN: 2, Ticket: tk}, nil
		}}
		s := New(Config{
			BaseVersion: 0,
			Meta: MetaShard{
				View:               m.Views().View,
				WaitApplied:        nil,
				WaitCatalogApplied: nil,
				CatalogVersion:     nil,
			},
			DataShards: []Shard{{
				ID:             "shard_1",
				IsGlobal:       false,
				CatalogVersion: func() logentry.LSN { return logentry.LSN(catVer.Load()) },
				CommittedLSN:   func() logentry.LSN { return 1 },
				Leading:        func() (shardcommit.Leader, error) { return fl, nil },
				Alone:          nil,
				View:           m.Views().View,
				WaitCatalogApplied: func(context.Context) error {
					return nil
				},
				WaitAppliedLSN: func(_ context.Context, target logentry.LSN) error {
					if target == 2 {
						catVer.Store(5)
					}
					return nil
				},
				StoppedFor:         nil,
				AddPendingAudit:    nil,
				EmitDropKillEvents: nil,
				NoteDropKillsLeft:  nil,
			}},
			WakeTransitions: func() {},
			WakeRetirement:  func() {},
			WakeOutboxRetry: func() {},
			ConsumersReady:  func(ids.ShardID, []ids.ObjectID) {},
			OnDroppedTables: func(*statemachine.View, ids.ShardID, []ids.ObjectID) (DropJobKillPlan, error) {
				return DropJobKillPlan{
					Reads:       nil,
					Writes:      nil,
					Mutations:   nil,
					CommitFills: nil,
					Killed:      nil,
					Committed: func(context.Context) {
						close(entered)
						<-proceed
					},
				}, nil
			},
		})
		if _, err := s.RecordDelta(5, opt.None[ids.Stamp](), []logentry.Mutation{logentry.TableDelete{Key: catalog.DescriptorKey(10)}}); err != nil {
			t.Fatal(err)
		}
		w := testworkers.Start(1, func(int) error {
			return s.SyncShardsTo(t.Context(), 5, "shard_1")
		})
		<-entered
		synctest.Wait()
		if !slices.Contains(fl.released, tk) {
			close(proceed)
			_ = w.Wait()
			t.Fatalf("entry Ticket %d was not released before Committed ran: released=%v", tk, fl.released)
		}
		select {
		case s.gates["shard_1"] <- struct{}{}:
			<-s.gates["shard_1"]
		default:
			close(proceed)
			_ = w.Wait()
			t.Fatal("per-shard sync gate was still held while Committed ran")
		}
		close(proceed)
		if err := w.Wait(); err != nil {
			t.Fatalf("SyncShardsTo: %v", err)
		}
	})
}

func TestDropSyncEndsAloneOnEveryExitPath(t *testing.T) {
	leadingErr := errors.New("leading failed after alone")
	dropErr := errors.New("on dropped tables failed under alone")

	runCase := func(t *testing.T, name string, mode string) {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := openCatsyncMachine(t, vfs.NewMem(), "shard")
				seedTableDescriptor(t, m, 10)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()

				var (
					attempts int
					aloneObj *scriptedAlone
				)
				fl := &scriptedLeader{commitFn: func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
					return commitrequest.Answer{Kind: commitrequest.Aborted, LSN: 1}, nil
				}}
				s := New(Config{
					BaseVersion: 0,
					Meta: MetaShard{
						View:               m.Views().View,
						WaitApplied:        nil,
						WaitCatalogApplied: nil,
						CatalogVersion:     nil,
					},
					DataShards: []Shard{{
						ID:             "shard_1",
						IsGlobal:       false,
						CatalogVersion: func() logentry.LSN { return 1 },
						CommittedLSN:   func() logentry.LSN { return 1 },
						Leading: func() (shardcommit.Leader, error) {
							if mode == "leading" && aloneObj != nil {
								return nil, leadingErr
							}
							return fl, nil
						},
						Alone: func(context.Context) (queryprocessor.Alone, error) {
							aloneObj = &scriptedAlone{
								lsn: 1,
								commitFn: func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
									return commitrequest.Answer{}, errors.New("unexpected commit under alone")
								},
							}
							return aloneObj, nil
						},
						View:               m.Views().View,
						WaitCatalogApplied: func(context.Context) error { return nil },
						WaitAppliedLSN: func(ctx context.Context, _ logentry.LSN) error {
							if mode == "cancel" && aloneObj != nil {
								cancel()
								return ctx.Err()
							}
							return nil
						},
						StoppedFor:         nil,
						AddPendingAudit:    nil,
						EmitDropKillEvents: nil,
						NoteDropKillsLeft:  nil,
					}},
					WakeTransitions: func() {},
					WakeRetirement:  func() {},
					WakeOutboxRetry: func() {},
					ConsumersReady:  func(ids.ShardID, []ids.ObjectID) {},
					OnDroppedTables: func(*statemachine.View, ids.ShardID, []ids.ObjectID) (DropJobKillPlan, error) {
						attempts++
						if mode == "dropped" && aloneObj != nil {
							return DropJobKillPlan{Reads: nil, Writes: nil, Mutations: nil, CommitFills: nil, Killed: nil, Committed: nil}, dropErr
						}
						return DropJobKillPlan{Reads: nil, Writes: nil, Mutations: nil, CommitFills: nil, Killed: nil, Committed: nil}, nil
					},
				})
				err := s.ApplyDelta(ctx, "shard_1", 5, []logentry.Mutation{
					logentry.TableDelete{Key: catalog.DescriptorKey(10)},
				})
				if aloneObj == nil {
					t.Fatalf("Alone was never acquired (attempts=%d err=%v)", attempts, err)
				}
				switch mode {
				case "leading":
					if !errors.Is(err, leadingErr) {
						t.Fatalf("err = %v, want %v", err, leadingErr)
					}
				case "dropped":
					if !errors.Is(err, dropErr) {
						t.Fatalf("err = %v, want %v", err, dropErr)
					}
				case "cancel":
					if !errors.Is(err, context.Canceled) {
						t.Fatalf("err = %v, want context.Canceled", err)
					}
				}
				if aloneObj.ended != 1 {
					t.Fatalf("Alone.End called %d times, want 1", aloneObj.ended)
				}
			})
		})
	}
	runCase(t, "leading_error", "leading")
	runCase(t, "on_dropped_tables_error", "dropped")
	runCase(t, "context_canceled", "cancel")
}

func TestAlreadySyncedReturnsViewCloseErr(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		removeErr := errors.New("injected remove failure")
		fsys := &failRemoveFS{FS: vfs.NewMem(), err: removeErr}
		m := openCatsyncMachine(t, fsys, "shard")
		ev, err := logentry.EncodeStreamEvent(logentry.StreamEvent{Payload: logentry.NewEventBytes([]byte("x"))})
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range []logentry.Entry{
			{LSN: 1, LeaderTime: ids.Stamp(1), Mutations: []logentry.Mutation{logentry.StreamAppend{Stream: 1, Position: 0, Events: [][]byte{ev}}}},
			{LSN: 2, LeaderTime: ids.Stamp(2), CatalogVersion: 5, Mutations: []logentry.Mutation{logentry.StreamDelete{Stream: 1, Drop: true}}},
		} {
			raw, err := logentry.EncodeEntry(e)
			if err != nil {
				t.Fatal(err)
			}
			if err := m.Apply(e.LSN, raw); err != nil {
				t.Fatal(err)
			}
		}
		pinned, err := m.Views().View()
		if err != nil {
			t.Fatal(err)
		}
		if err := m.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		fsys.fail.Store(true)
		fl := &fakeLeader{answers: []commitrequest.Answer{
			{Kind: commitrequest.Aborted, LSN: 2},
		}}
		dpKey := streamkey.StreamDiffPendingKey(10)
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
				CommittedLSN:       func() logentry.LSN { return 2 },
				Leading:            func() (shardcommit.Leader, error) { return fl, nil },
				Alone:              nil,
				View:               func() (*statemachine.View, error) { return pinned, nil },
				WaitCatalogApplied: nil,
				WaitAppliedLSN:     func(context.Context, logentry.LSN) error { return nil },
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
		post, err := s.applyDiff(t.Context(), s.byID["shard_1"], 0, 5, opt.None[ids.Stamp](), []logentry.Mutation{
			logentry.TablePut{Key: dpKey, Value: streamkey.EncodeDiffPending(streamkey.DiffPending{})},
		})
		if post != nil {
			post(t.Context())
		}
		if !errors.Is(err, removeErr) {
			t.Fatalf("applyDiff err = %v, want %v from View.Close", err, removeErr)
		}
		if errors.Is(err, errAlreadySynced) {
			t.Fatalf("applyDiff err = %v unexpectedly wrapped errAlreadySynced", err)
		}
	})
}

func TestDropSyncReplacesKilledSliceHandlesWaitFailureAndUnknownTicket(t *testing.T) {
	makeJob := func(tail byte) ids.JobID {
		var raw [ids.JobIDSize]byte
		raw[0] = 0x01
		raw[1] = 0x95
		raw[15] = tail
		id, err := ids.JobIDFromBytes(raw[:])
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	j1 := makeJob(1)
	j2 := makeJob(2)

	t.Run("rebuild_replaces_killed_slice_and_wait_failure_emits_and_notes_left", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			m := openCatsyncMachine(t, vfs.NewMem(), "shard")
			seedTableDescriptor(t, m, 10)
			var (
				attempt   int
				emitted   []ids.JobID
				notedLeft []ids.JobID
				committed int
				waitErr   = errors.New("wait applied failed")
			)
			fl := &scriptedLeader{commitFn: func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
				attempt++
				if attempt == 1 {
					return commitrequest.Answer{Kind: commitrequest.Aborted, LSN: 1}, nil
				}
				return commitrequest.Answer{Kind: commitrequest.Committed, LSN: 2}, nil
			}}
			s := New(Config{
				BaseVersion: 0,
				Meta:        MetaShard{View: m.Views().View, WaitApplied: nil, WaitCatalogApplied: nil, CatalogVersion: nil},
				DataShards: []Shard{{
					ID:                 "shard_1",
					IsGlobal:           false,
					CatalogVersion:     func() logentry.LSN { return 1 },
					CommittedLSN:       func() logentry.LSN { return 1 },
					Leading:            func() (shardcommit.Leader, error) { return fl, nil },
					Alone:              nil,
					View:               m.Views().View,
					WaitCatalogApplied: func(context.Context) error { return nil },
					WaitAppliedLSN: func(_ context.Context, target logentry.LSN) error {
						if target == 2 {
							return waitErr
						}
						return nil
					},
					StoppedFor:      func(logentry.Term) <-chan struct{} { return make(chan struct{}) },
					AddPendingAudit: func(logentry.LSN, <-chan struct{}, func(bool)) {},
					EmitDropKillEvents: func(killed []queryprocessor.KilledJob) {
						for _, kj := range killed {
							emitted = append(emitted, kj.JobID)
						}
					},
					NoteDropKillsLeft: func(killed []queryprocessor.KilledJob) {
						for _, kj := range killed {
							notedLeft = append(notedLeft, kj.JobID)
						}
					},
				}},
				WakeTransitions: func() {},
				WakeRetirement:  func() {},
				WakeOutboxRetry: func() {},
				ConsumersReady:  func(ids.ShardID, []ids.ObjectID) {},
				OnDroppedTables: func(*statemachine.View, ids.ShardID, []ids.ObjectID) (DropJobKillPlan, error) {
					jid := j1
					if attempt >= 1 {
						jid = j2
					}
					return DropJobKillPlan{
						Reads:       nil,
						Writes:      nil,
						Mutations:   nil,
						CommitFills: nil,
						Killed:      []queryprocessor.KilledJob{{JobID: jid, TableIDs: []ids.ObjectID{10, 20}}},
						Committed:   func(context.Context) { committed++ },
					}, nil
				},
			})
			err := s.ApplyDelta(t.Context(), "shard_1", 5, []logentry.Mutation{logentry.TableDelete{Key: catalog.DescriptorKey(10)}})
			if !errors.Is(err, waitErr) {
				t.Fatalf("ApplyDelta err = %v, want %v", err, waitErr)
			}
			if !slices.Equal(emitted, []ids.JobID{j2}) || !slices.Equal(notedLeft, []ids.JobID{j2}) || committed != 0 {
				t.Fatalf("emitted=%v notedLeft=%v committed=%d, want [%s] [%s] 0", emitted, notedLeft, committed, j2, j2)
			}
		})
	})

	t.Run("unknown_with_ticket_registers_pending_audit_and_handles_applied_and_discarded", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			ticket  logentry.Ticket
			applied bool
			wantRun bool
		}{
			{name: "applied_true", ticket: logentry.NewTicket(3, 55), applied: true, wantRun: true},
			{name: "applied_false", ticket: logentry.NewTicket(3, 56), applied: false, wantRun: false},
			{name: "zero_ticket", ticket: logentry.Ticket{}, applied: true, wantRun: false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					m := openCatsyncMachine(t, vfs.NewMem(), "shard")
					seedTableDescriptor(t, m, 10)
					var (
						gotTerm    logentry.Term
						gotLSN     logentry.LSN
						registered bool
						cb         func(bool)
						emitted    []ids.JobID
						notedLeft  []ids.JobID
					)
					fl := &scriptedLeader{commitFn: func(context.Context, commitrequest.Request) (commitrequest.Answer, error) {
						return commitrequest.Answer{
							Kind:   commitrequest.Unknown,
							Ticket: tc.ticket,
							Err:    context.Canceled,
						}, nil
					}}
					s := New(Config{
						BaseVersion: 0,
						Meta:        MetaShard{View: m.Views().View, WaitApplied: nil, WaitCatalogApplied: nil, CatalogVersion: nil},
						DataShards: []Shard{{
							ID:                 "shard_1",
							IsGlobal:           false,
							CatalogVersion:     func() logentry.LSN { return 1 },
							CommittedLSN:       func() logentry.LSN { return 1 },
							Leading:            func() (shardcommit.Leader, error) { return fl, nil },
							Alone:              nil,
							View:               m.Views().View,
							WaitCatalogApplied: func(context.Context) error { return nil },
							WaitAppliedLSN:     func(context.Context, logentry.LSN) error { return nil },
							StoppedFor: func(term logentry.Term) <-chan struct{} {
								gotTerm = term
								return make(chan struct{})
							},
							AddPendingAudit: func(lsn logentry.LSN, _ <-chan struct{}, emit func(applied bool)) {
								registered = true
								gotLSN = lsn
								cb = emit
							},
							EmitDropKillEvents: func(killed []queryprocessor.KilledJob) {
								for _, kj := range killed {
									emitted = append(emitted, kj.JobID)
								}
							},
							NoteDropKillsLeft: func(killed []queryprocessor.KilledJob) {
								for _, kj := range killed {
									notedLeft = append(notedLeft, kj.JobID)
								}
							},
						}},
						WakeTransitions: func() {},
						WakeRetirement:  func() {},
						WakeOutboxRetry: func() {},
						ConsumersReady:  func(ids.ShardID, []ids.ObjectID) {},
						OnDroppedTables: func(*statemachine.View, ids.ShardID, []ids.ObjectID) (DropJobKillPlan, error) {
							return DropJobKillPlan{
								Reads:       nil,
								Writes:      nil,
								Mutations:   nil,
								CommitFills: nil,
								Killed:      []queryprocessor.KilledJob{{JobID: j1, TableIDs: []ids.ObjectID{10, 20}}},
								Committed:   nil,
							}, nil
						},
					})
					err := s.ApplyDelta(t.Context(), "shard_1", 5, []logentry.Mutation{logentry.TableDelete{Key: catalog.DescriptorKey(10)}})
					if !errors.Is(err, context.Canceled) {
						t.Fatalf("ApplyDelta err = %v, want context.Canceled", err)
					}
					if tc.ticket.IsZero() {
						if registered {
							t.Fatal("zero ticket registered pending audit")
						}
						return
					}
					if !registered || gotTerm != tc.ticket.Term() || gotLSN != tc.ticket.LSN() {
						t.Fatalf("registered=%t term=%d lsn=%d, want true %d %d", registered, gotTerm, gotLSN, tc.ticket.Term(), tc.ticket.LSN())
					}
					cb(tc.applied)
					if tc.wantRun {
						if !slices.Equal(emitted, []ids.JobID{j1}) || !slices.Equal(notedLeft, []ids.JobID{j1}) {
							t.Fatalf("emitted=%v notedLeft=%v, want [%s]", emitted, notedLeft, j1)
						}
					} else if len(emitted) != 0 || len(notedLeft) != 0 {
						t.Fatalf("discarded callback ran: emitted=%v notedLeft=%v", emitted, notedLeft)
					}
				})
			})
		}
	})
}
