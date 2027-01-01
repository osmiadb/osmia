package queryprocessor

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/cursor"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/internal/snapshots"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

type workCountStorage struct {
	Storage
	catGets  uint64
	scanRows uint64
}

func (s *workCountStorage) reset() {
	s.catGets = 0
	s.scanRows = 0
}

func (s *workCountStorage) work() uint64 {
	return s.scanRows + s.catGets
}

func (s *workCountStorage) View() (View, error) {
	v, err := s.Storage.View()
	if err != nil {
		return nil, err
	}
	return workCountView{View: v, s: s}, nil
}

type workCountView struct {
	View
	s *workCountStorage
}

func (v workCountView) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	return v.View.Scan(lower, upper, func(key, value []byte) error {
		v.s.scanRows++
		return fn(key, value)
	})
}

func (v workCountView) ScanReverse(lower, upper []byte, fn func(key, value []byte) error) error {
	return v.View.ScanReverse(lower, upper, func(key, value []byte) error {
		v.s.scanRows++
		return fn(key, value)
	})
}

func (v workCountView) Cursor() (cursor.RangeCursor, error) {
	return nil, errors.New("workCountView: Cursor is forbidden in baseline measurements")
}

func (v workCountView) Get(key []byte) ([]byte, bool, error) {
	if k, ok := keys.KindOf(key); ok && k.Catalog() {
		v.s.catGets++
	}
	return v.View.Get(key)
}

type workBaselineEnv struct {
	proc  *Processor
	coord *JobCoordinator
	count *workCountStorage
}

func newWorkBaselineEnv(t *testing.T, tableCount int) *workBaselineEnv {
	t.Helper()
	e := newEnv(t, true)
	p := e.start(t, &fixedClock{t0})
	const batchSize = 20
	for start := 0; start < tableCount; start += batchSize {
		end := min(start+batchSize, tableCount)
		steps := make([]Step, 0, end-start)
		for i := start; i < end; i++ {
			steps = append(steps, step(fmt.Sprintf("CREATE TABLE ttl_base_%d (id INT64, exp TIMESTAMP, PRIMARY KEY (id)) SET ttl = exp", i)))
		}
		if _, _, err := p.ExecuteCatalogTx(t.Context(), steps, nil, nil); err != nil {
			t.Fatalf("create tables [%d,%d): %v", start, end, err)
		}
	}
	counter := &workCountStorage{Storage: p.storage}
	p.storage = counter
	return &workBaselineEnv{
		proc:  p,
		coord: NewJobCoordinator(p),
		count: counter,
	}
}

func TestWorkBaselineCatalogScans(t *testing.T) {
	sizes := workmeter.Sizes{Small: 20, Large: 200}

	type listerCase struct {
		name string
		call func(t *testing.T, env *workBaselineEnv, n int)
	}
	listers := []listerCase{
		{
			name: "ListShardPendingDDL",
			call: func(t *testing.T, env *workBaselineEnv, n int) {
				tasks, err := env.coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
				if err != nil {
					t.Fatalf("ListShardPendingDDL(%d): %v", n, err)
				}
				if len(tasks) != 0 {
					t.Fatalf("ListShardPendingDDL(%d) returned %d tasks, want 0", n, len(tasks))
				}
			},
		},
		{
			name: "ListShardCrossTenantDMLJobs",
			call: func(t *testing.T, env *workBaselineEnv, n int) {
				tasks, err := env.coord.ListShardCrossTenantDMLJobs(t.Context(), shardmap.GlobalID)
				if err != nil {
					t.Fatalf("ListShardCrossTenantDMLJobs(%d): %v", n, err)
				}
				if len(tasks) != 0 {
					t.Fatalf("ListShardCrossTenantDMLJobs(%d) returned %d tasks, want 0", n, len(tasks))
				}
			},
		},
		{
			name: "ListShardTTLTables",
			call: func(t *testing.T, env *workBaselineEnv, n int) {
				got, err := env.coord.ListShardTTLTables(t.Context(), shardmap.GlobalID)
				if err != nil {
					t.Fatalf("ListShardTTLTables(%d): %v", n, err)
				}
				if len(got) != n {
					t.Fatalf("ListShardTTLTables(%d) returned %d tables, want %d", n, len(got), n)
				}
			},
		},
	}

	t.Run("cold", func(t *testing.T) {
		for _, lc := range listers {
			t.Run(lc.name, func(t *testing.T) {
				workmeter.Check(t, "catalog work", sizes, workmeter.Proportional{Factor: 12}, func(n int) uint64 {
					env := newWorkBaselineEnv(t, n)
					env.count.reset()
					lc.call(t, env, n)
					return env.count.work()
				})
			})
		}
	})

	t.Run("warm_unchanged_and_data_only_insert", func(t *testing.T) {
		envs := map[int]*workBaselineEnv{
			sizes.Small: newWorkBaselineEnv(t, sizes.Small),
			sizes.Large: newWorkBaselineEnv(t, sizes.Large),
		}
		for _, n := range []int{sizes.Small, sizes.Large} {
			// Warm projection once before measuring steady-state reads.
			listers[0].call(t, envs[n], n)
		}
		for _, lc := range listers {
			t.Run(lc.name, func(t *testing.T) {
				workmeter.Check(t, "catalog work", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
					env := envs[n]
					env.count.reset()
					lc.call(t, env, n)
					if work := env.count.work(); work != 0 {
						t.Fatalf("%s(%d) warm unchanged work = %d (scanRows=%d catGets=%d), want 0", lc.name, n, work, env.count.scanRows, env.count.catGets)
					}
					return env.count.work()
				})
			})
		}
		for _, n := range []int{sizes.Small, sizes.Large} {
			env := envs[n]
			beforeLSN, err := env.proc.storage.Applied()
			if err != nil {
				t.Fatalf("Applied before insert (%d): %v", n, err)
			}
			if _, err := env.proc.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("INSERT INTO ttl_base_0 (id, exp) VALUES (1, '2030-01-01T00:00:00Z')")}, nil, nil); err != nil {
				t.Fatalf("INSERT (%d): %v", n, err)
			}
			afterLSN, err := env.proc.storage.Applied()
			if err != nil {
				t.Fatalf("Applied after insert (%d): %v", n, err)
			}
			if afterLSN <= beforeLSN {
				t.Fatalf("applied LSN did not advance after INSERT (%d): before=%d after=%d", n, beforeLSN, afterLSN)
			}
		}
		for _, lc := range listers {
			t.Run(lc.name+"_after_data_insert", func(t *testing.T) {
				workmeter.Check(t, "catalog work", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
					env := envs[n]
					env.count.reset()
					lc.call(t, env, n)
					if work := env.count.work(); work != 0 {
						t.Fatalf("%s(%d) after data-only INSERT work = %d (scanRows=%d catGets=%d), want 0", lc.name, n, work, env.count.scanRows, env.count.catGets)
					}
					return env.count.work()
				})
			})
		}
	})

	t.Run("warm_single_table_ddl_delta", func(t *testing.T) {
		ddlOps := []struct {
			name     string
			sql      string
			ttlDelta int
		}{
			{
				name:     "CREATE_TABLE",
				sql:      "CREATE TABLE ttl_extra (id INT64, exp TIMESTAMP, PRIMARY KEY (id)) SET ttl = exp",
				ttlDelta: 1,
			},
			{
				name:     "ALTER_TABLE",
				sql:      "ALTER TABLE ttl_extra ADD COLUMN note STRING DEFAULT ''",
				ttlDelta: 1,
			},
			{
				name:     "RENAME_TABLE",
				sql:      "ALTER TABLE ttl_extra RENAME TO ttl_extra_renamed",
				ttlDelta: 1,
			},
			{
				name:     "DROP_TABLE",
				sql:      "DROP TABLE ttl_extra_renamed",
				ttlDelta: 0,
			},
		}
		for _, lc := range listers {
			t.Run(lc.name, func(t *testing.T) {
				envs := map[int]*workBaselineEnv{
					sizes.Small: newWorkBaselineEnv(t, sizes.Small),
					sizes.Large: newWorkBaselineEnv(t, sizes.Large),
				}
				for _, n := range []int{sizes.Small, sizes.Large} {
					lc.call(t, envs[n], n)
				}
				for _, op := range ddlOps {
					t.Run(op.name, func(t *testing.T) {
						workmeter.Check(t, "catalog work", sizes, workmeter.Flat{Slack: 3}, func(n int) uint64 {
							env := envs[n]
							if _, _, err := env.proc.ExecuteCatalogTx(t.Context(), []Step{step(op.sql)}, nil, nil); err != nil {
								t.Fatalf("%s (%d): %v", op.name, n, err)
							}
							env.count.reset()
							wantCount := n + op.ttlDelta
							lc.call(t, env, wantCount)
							if env.count.scanRows != 0 {
								t.Fatalf("%s/%s(%d): scanRows=%d, want 0", lc.name, op.name, n, env.count.scanRows)
							}
							work := env.count.work()
							if work < 1 || work > 3 {
								t.Fatalf("%s/%s(%d): work=%d (catGets=%d), want 1..3", lc.name, op.name, n, work, env.count.catGets)
							}
							return work
						})
					})
				}
			})
		}
	})
}

func countTablePutsSince(t *testing.T, l *recordingLog, startIdx int, match func(key, value []byte) bool) uint64 {
	t.Helper()
	var puts uint64
	for i := startIdx; i < len(l.entries); i++ {
		ent, err := logentry.DecodeEntry(logentry.LSN(i+1), l.entries[i])
		if err != nil {
			t.Fatalf("DecodeEntry(%d): %v", i+1, err)
		}
		for _, m := range ent.Mutations {
			if p, ok := m.(logentry.TablePut); ok && match(p.Key, p.Value) {
				puts++
			}
		}
	}
	return puts
}

func TestWorkCatalogCommitFillsSinglePutPerKey(t *testing.T) {
	sizes := workmeter.Sizes{Small: 10, Large: 100}

	t.Run("pause_resume_background", func(t *testing.T) {
		ctrlKey := keyspace.ControlStateKey()
		cap := internalcap.MintLoopbackControl()
		workmeter.Check(t, "control_state puts", sizes, workmeter.Proportional{Factor: 10}, func(n int) uint64 {
			e := newEnv(t, true)
			p := e.start(t, &fixedClock{t0})
			start := len(e.log.entries)
			for i := range n {
				sql := "PAUSE BACKGROUND"
				if i%2 == 1 {
					sql = "RESUME BACKGROUND"
				}
				if _, err := p.Control(t.Context(), sql, nil, cap); err != nil {
					t.Fatalf("%s (%d/%d): %v", sql, i, n, err)
				}
			}
			got := countTablePutsSince(t, e.log, start, func(key, _ []byte) bool {
				return bytes.Equal(key, ctrlKey)
			})
			if got != uint64(n) {
				t.Fatalf("control_state TablePuts for %d transitions = %d, want %d", n, got, n)
			}
			return got
		})
	})

	t.Run("create_schedule", func(t *testing.T) {
		workmeter.Check(t, "schedule descriptor puts", sizes, workmeter.Proportional{Factor: 10}, func(n int) uint64 {
			e := newEnv(t, true)
			p := e.start(t, &fixedClock{t0})
			start := len(e.log.entries)
			for i := range n {
				sql := fmt.Sprintf("CREATE SCHEDULE sc_%d SET cron = '0 9 * * *'", i)
				if _, _, err := p.ExecuteCatalogTx(t.Context(), []Step{step(sql)}, nil, nil); err != nil {
					t.Fatalf("%s (%d/%d): %v", sql, i, n, err)
				}
			}
			got := countTablePutsSince(t, e.log, start, func(key, value []byte) bool {
				id, err := catalog.DecodeDescriptorKey(key)
				if err != nil {
					return false
				}
				d, err := catalog.DecodeDescriptor(id, value)
				if err != nil {
					t.Fatalf("DecodeDescriptor(%d): %v", id, err)
				}
				_, ok := d.(*catalog.Schedule)
				return ok
			})
			if got != uint64(n) {
				t.Fatalf("schedule descriptor TablePuts for %d CREATE SCHEDULE = %d, want %d", n, got, n)
			}
			return got
		})
	})

	t.Run("create_consumer_start_at_timestamp", func(t *testing.T) {
		workmeter.Check(t, "consumer descriptor puts", sizes, workmeter.Proportional{Factor: 10}, func(n int) uint64 {
			e := newEnv(t, true)
			p := e.start(t, &fixedClock{t0})
			if _, _, err := p.ExecuteCatalogTx(t.Context(), []Step{step("CREATE STREAM cs (type Nullable(STRING), payload Nullable(BYTES))")}, nil, nil); err != nil {
				t.Fatalf("CREATE STREAM: %v", err)
			}
			start := len(e.log.entries)
			for i := range n {
				sql := fmt.Sprintf("CREATE CONSUMER c_%d ON cs START AT TIMESTAMP '2000-01-01T00:00:00Z'", i)
				if _, _, err := p.ExecuteCatalogTx(t.Context(), []Step{step(sql)}, nil, nil); err != nil {
					t.Fatalf("%s (%d/%d): %v", sql, i, n, err)
				}
			}
			got := countTablePutsSince(t, e.log, start, func(key, value []byte) bool {
				id, err := catalog.DecodeDescriptorKey(key)
				if err != nil {
					return false
				}
				d, err := catalog.DecodeDescriptor(id, value)
				if err != nil {
					t.Fatalf("DecodeDescriptor(%d): %v", id, err)
				}
				_, ok := d.(*catalog.Consumer)
				return ok
			})
			if got != uint64(n) {
				t.Fatalf("consumer descriptor TablePuts for %d CREATE CONSUMER = %d, want %d", n, got, n)
			}
			return got
		})
	})
}

type emitCompletionSpy struct {
	*testAdjudicator
	inEmitCompletion  atomic.Bool
	emitCompletions   atomic.Int64
	stateReads        atomic.Int64
	chunkReads        atomic.Int64
	dbHistCalls       atomic.Int64
	lastCompletionErr atomic.Pointer[error]
	onEnter           func(context.Context)
}

type emitCompletionRouterSpy struct {
	ShardRouter
	spy *emitCompletionSpy
}

func (r emitCompletionRouterSpy) DatabaseHistory() opt.Val[ids.DatabaseHistory] {
	if r.spy.inEmitCompletion.Load() {
		r.spy.dbHistCalls.Add(1)
	}
	return r.ShardRouter.DatabaseHistory()
}

func (s *emitCompletionSpy) reset() {
	s.emitCompletions.Store(0)
	s.stateReads.Store(0)
	s.chunkReads.Store(0)
	s.dbHistCalls.Store(0)
	s.lastCompletionErr.Store(nil)
}

func (s *emitCompletionSpy) recordCompletionErr(err error) {
	s.lastCompletionErr.Store(&err)
}

func (s *emitCompletionSpy) completionErr() (error, bool) {
	p := s.lastCompletionErr.Load()
	if p == nil {
		return nil, false
	}
	return *p, true
}

func (s *emitCompletionSpy) wrapEmitCompletion(ec commitrequest.EmitCompletion) commitrequest.EmitCompletion {
	out, matched := ec.Match(commitrequest.EmitCompletionCases[commitrequest.EmitCompletion]{
		Results: func(fn func(context.Context, commitrequest.AssignedEmits) error) commitrequest.EmitCompletion {
			return commitrequest.CompleteEmitResults(func(ctx context.Context, ae commitrequest.AssignedEmits) error {
				s.inEmitCompletion.Store(true)
				defer s.inEmitCompletion.Store(false)
				if s.onEnter != nil {
					s.onEnter(ctx)
				}
				err := fn(ctx, ae)
				s.recordCompletionErr(err)
				return err
			})
		},
		Record: func(mark commitrequest.Mark, fn func(context.Context, commitrequest.AssignedEmits) ([]byte, error)) commitrequest.EmitCompletion {
			return commitrequest.CompleteEmitRecord(mark, func(ctx context.Context, ae commitrequest.AssignedEmits) ([]byte, error) {
				s.inEmitCompletion.Store(true)
				defer s.inEmitCompletion.Store(false)
				if s.onEnter != nil {
					s.onEnter(ctx)
				}
				b, err := fn(ctx, ae)
				s.recordCompletionErr(err)
				return b, err
			})
		},
	})
	if !matched {
		return ec
	}
	return out
}

func (s *emitCompletionSpy) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	if ec, ok := req.EmitCompletion.Get(); ok {
		s.emitCompletions.Add(1)
		req.EmitCompletion = opt.Some(s.wrapEmitCompletion(ec))
	}
	return s.testAdjudicator.Commit(ctx, req)
}

type emitTestConsumerSet struct {
	catalog   logentry.LSN
	streams   map[logentry.StreamID][]ids.ObjectID
	consumers map[ids.ObjectID]adjudicator.Consumer
}

func (s emitTestConsumerSet) Catalog() logentry.LSN { return s.catalog }
func (s emitTestConsumerSet) Stream(id logentry.StreamID) ([]ids.ObjectID, bool) {
	c, ok := s.streams[id]
	return c, ok
}
func (s emitTestConsumerSet) Consumer(id ids.ObjectID) (adjudicator.Consumer, bool) {
	c, ok := s.consumers[id]
	return c, ok
}
func (emitTestConsumerSet) OfTenantType(ids.TenantTypeID) []ids.ObjectID { return nil }
func (emitTestConsumerSet) OutboxPaused() bool                           { return false }
func (emitTestConsumerSet) BackgroundPaused() bool                       { return false }
func (emitTestConsumerSet) ScheduleResumeMicros() opt.Val[ids.EpochMicros] {
	return opt.None[ids.EpochMicros]()
}

func emitTestConsumerSource(state stateViews) adjudicator.ConsumerSource {
	return func(_ context.Context, catLSN logentry.LSN) (adjudicator.ConsumerSet, error) {
		<-state.Wait(catLSN)
		v, err := state.View()
		if err != nil {
			return nil, err
		}
		defer func() { _ = v.Close() }()
		set := emitTestConsumerSet{
			catalog:   catLSN,
			streams:   map[logentry.StreamID][]ids.ObjectID{},
			consumers: map[ids.ObjectID]adjudicator.Consumer{},
		}
		err = v.Scan(keys.Descriptor.Tag(), keys.Descriptor.End(), func(key, value []byte) error {
			id, derr := catalog.DecodeDescriptorKey(key)
			if derr != nil {
				return derr
			}
			d, derr := catalog.DecodeDescriptor(id, value)
			if derr != nil {
				return derr
			}
			switch d := d.(type) {
			case *catalog.Stream:
				sid := logentry.StreamID(d.ID)
				if _, ok := set.streams[sid]; !ok {
					set.streams[sid] = nil
				}
			case *catalog.Queue:
				sid := logentry.StreamID(d.ID)
				l := d.Limits()
				set.streams[sid] = []ids.ObjectID{d.ID}
				set.consumers[d.ID] = adjudicator.Consumer{
					ID:         d.ID,
					Stream:     sid,
					TenantType: d.Schema.TenantType,
					IsQueue:    true,
					Limits: commitrequest.StreamLimits{
						MaxAge:           l.MaxAge,
						MaxSize:          l.MaxSize,
						MaxSizePerTenant: l.MaxSizePerTenant,
						DropOldest:       l.DropOldest,
						IsQueue:          l.IsQueue,
						IsSchedule:       l.IsSchedule,
					},
				}
			case *catalog.Consumer:
				sid := logentry.StreamID(d.Stream)
				set.streams[sid] = append(set.streams[sid], d.ID)
				set.consumers[d.ID] = adjudicator.Consumer{
					ID:     d.ID,
					Stream: sid,
				}
			case *catalog.Namespace, *catalog.NominalType, *catalog.Schedule, *catalog.Table, *catalog.Event:
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		for sid := range set.streams {
			slices.Sort(set.streams[sid])
		}
		return set, nil
	}
}

func startWithEmitReadSpy(t *testing.T, clk clock.Clock) (*env, *Processor, *emitCompletionSpy) {
	t.Helper()
	e := newEnv(t, true)
	state := stateViews{e.machine.Views()}
	highest, err := HighestObjectID(state)
	if err != nil {
		t.Fatal(err)
	}
	baseReadState := stateReader(state)
	baseReadChunk := ReadChunk(state)
	var spy *emitCompletionSpy
	adj := adjudicator.Start(adjudicator.Config{
		Journal:    e.log,
		Clock:      clk,
		LeaderTime: e.machine.Views().LeaderTime(),
		Floor:      e.log.CommittedLSN(),
		ObjectIDs:  uint64(highest),
		ReadChunk: func(ctx context.Context, key []byte, from logentry.LSN) (opt.Val[[]byte], logentry.LSN, error) {
			if spy != nil && spy.inEmitCompletion.Load() {
				spy.chunkReads.Add(1)
			}
			return baseReadChunk(ctx, key, from)
		},
		ReadState: func(ctx context.Context, from logentry.LSN) (commitrequest.StateRead, error) {
			if spy != nil && spy.inEmitCompletion.Load() {
				spy.stateReads.Add(1)
			}
			return baseReadState(ctx, from)
		},
		Consumers: opt.Some(adjudicator.ConsumersConfig{
			Source: emitTestConsumerSource(state),
		}),
		ShardID:       "shard_1",
		ShardMapEpoch: func() ids.ShardMapEpoch { return 1 },
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
	})
	spy = &emitCompletionSpy{testAdjudicator: &testAdjudicator{Adjudicator: adj}}
	p, err := Start(t.Context(), Config{
		Storage:       state,
		Journal:       e.log,
		Adjudicator:   spy,
		Clock:         clk,
		PendingAudits: NewPendingAudits(),
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
	})
	if err != nil {
		t.Fatal(err)
	}
	p.router = emitCompletionRouterSpy{ShardRouter: p.router, spy: spy}
	return e, p, spy
}

func emitPayloadRows(n int, payload string) types.Value {
	elems := make([]types.Value, n)
	for i := range n {
		elems[i] = types.StructValue([]types.Value{types.Int64Value(int64(i)), types.StringValue(payload)})
	}
	return types.ArrayValue(elems)
}

func TestWorkEmitTransactionsCompletionScaling(t *testing.T) {
	payload := strings.Repeat("a", 16<<10)

	t.Run("no_hook_without_surviving_deferred_returning", func(t *testing.T) {
		sizes := workmeter.Sizes{Small: 10, Large: 100}
		cases := []struct {
			name string
			run  func(t *testing.T, p *Processor, n int)
		}{
			{
				name: "plain_execute_tx_emit",
				run: func(t *testing.T, p *Processor, n int) {
					batch(t, p, step("EMIT INTO q (k, payload) VALUES (u.k, u.p) FROM unnest($p1) AS u(k INT64, p STRING)", emitPayloadRows(n, payload)))
				},
			},
			{
				name: "plain_execute_tx_emit_with_idempotency_key",
				run: func(t *testing.T, p *Processor, n int) {
					key := &Idempotency{
						Key:      fmt.Sprintf("plain-%d", n),
						TTL:      time.Hour,
						Hash:     [sha256.Size]byte{byte(n)},
						Response: func() ([]byte, error) { return []byte("ok"), nil },
						Replay:   func([]byte) error { return nil },
					}
					if _, err := p.ExecuteTx(t.Context(), tenant.Key{}, []Step{
						step("EMIT INTO q (k, payload) VALUES (u.k, u.p) FROM unnest($p1) AS u(k INT64, p STRING)", emitPayloadRows(n, payload)),
					}, nil, key); err != nil {
						t.Fatalf("keyed plain EMIT(%d): %v", n, err)
					}
				},
			},
			{
				name: "execute_tx_emit_returning_event_id_and_receipt",
				run: func(t *testing.T, p *Processor, n int) {
					res := batch(t, p, step("EMIT INTO q (k, payload) VALUES (u.k, u.p) VISIBLE AFTER 10s NAMED 'r' || CAST(u.k AS STRING) FROM unnest($p1) AS u(k INT64, p STRING) RETURNING _event_id, _receipt", emitPayloadRows(n, payload)))
					if len(res[0].Rows) != n || res[0].Rows[0][1].AsString() == "" {
						t.Fatalf("RETURNING _event_id, _receipt(%d): rows=%d", n, len(res[0].Rows))
					}
				},
			},
			{
				name: "interactive_transaction_emit_with_idempotency_key",
				run: func(t *testing.T, p *Processor, n int) {
					ik, _ := interactiveKey(fmt.Sprintf("inter-%d", n), "ok")
					if err := p.Transaction(t.Context(), Begin{Key: ik, Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
						if _, err := it.Execute(step("EMIT INTO q (k, payload) VALUES (u.k, u.p) FROM unnest($p1) AS u(k INT64, p STRING)", emitPayloadRows(n, payload))); err != nil {
							return Rollback, err
						}
						return Commit, nil
					}); err != nil {
						t.Fatalf("interactive EMIT(%d): %v", n, err)
					}
				},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				workmeter.Check(t, "emit completion hooks", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
					_, p, spy := startWithEmitReadSpy(t, &fixedClock{t0})
					batch(t, p, step("CREATE QUEUE q (k INT64, payload STRING)"))
					spy.reset()
					tc.run(t, p, n)
					if got := spy.emitCompletions.Load(); got != 0 {
						t.Fatalf("%s(%d): emitCompletions=%d, want 0", tc.name, n, got)
					}
					return uint64(spy.emitCompletions.Load())
				})
			})
		}
	})

	t.Run("all_discarded_rows_attach_zero_hooks", func(t *testing.T) {
		sizes := workmeter.Sizes{Small: 10, Large: 100}
		t.Run("conflict_ignore", func(t *testing.T) {
			workmeter.Check(t, "emit completion hooks", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
				_, p, spy := startWithEmitReadSpy(t, &fixedClock{t0})
				batch(t, p, step("CREATE QUEUE q (k INT64, payload STRING)"))
				batch(t, p, step("EMIT INTO q (k, payload) VALUES (u.k, u.p) VISIBLE AFTER 1h NAMED 'taken-' || CAST(u.k AS STRING) FROM unnest($p1) AS u(k INT64, p STRING)", emitPayloadRows(n, payload)))
				spy.reset()
				batch(t, p,
					step("EMIT INTO q (k, payload) VALUES (u.k, u.p) VISIBLE AFTER 1h NAMED 'taken-' || CAST(u.k AS STRING) ON CONFLICT IGNORE FROM unnest($p1) AS u(k INT64, p STRING) RETURNING lower(payload || CAST(_seq AS STRING))", emitPayloadRows(n, payload)),
					step("EMIT INTO q (k, payload) VALUES (9999, 'other')"),
				)
				if got := spy.emitCompletions.Load(); got != 0 {
					t.Fatalf("all-ignored(%d): emitCompletions=%d, want 0", n, got)
				}
				return uint64(spy.emitCompletions.Load())
			})
		})
		t.Run("on_row_error_skip", func(t *testing.T) {
			workmeter.Check(t, "emit completion hooks", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
				_, p, spy := startWithEmitReadSpy(t, &fixedClock{t0})
				batch(t, p, step("CREATE QUEUE q (k INT64, e INT64, payload STRING)"))
				elems := make([]types.Value, n)
				for i := range n {
					elems[i] = types.StructValue([]types.Value{types.Int64Value(int64(i)), types.Int64Value(0), types.StringValue(payload)})
				}
				spy.reset()
				batch(t, p,
					step("EMIT INTO q (k, e, payload) VALUES (u.k, 10 / u.d, u.p) FROM unnest($p1) AS u(k INT64, d INT64, p STRING) ON ROW ERROR SKIP RETURNING lower(payload || CAST(_seq AS STRING))", types.ArrayValue(elems)),
					step("EMIT INTO q (k, e, payload) VALUES (9999, 1, 'other')"),
				)
				if got := spy.emitCompletions.Load(); got != 0 {
					t.Fatalf("all-skipped(%d): emitCompletions=%d, want 0", n, got)
				}
				return uint64(spy.emitCompletions.Load())
			})
		})
	})

	t.Run("canceled_inside_emit_completion_commits_nothing", func(t *testing.T) {
		for _, n := range []int{100, 1000} {
			t.Run(fmt.Sprintf("n=%d", n), func(t *testing.T) {
				e, p, spy := startWithEmitReadSpy(t, &fixedClock{t0})
				batch(t, p, step("CREATE STREAM s (k INT64, payload STRING)"))
				entriesBefore := len(e.log.entries)
				spy.reset()
				ctx, cancel := context.WithCancel(t.Context())
				spy.onEnter = func(commitCtx context.Context) {
					cancel()
					// The cancel reaches commitCtx on another goroutine.
					<-commitCtx.Done()
				}
				_, err := p.ExecuteTx(ctx, tenant.Key{}, []Step{
					step("EMIT INTO s (k, payload) VALUES (u.k, u.p) FROM unnest($p1) AS u(k INT64, p STRING) RETURNING lower(payload || CAST(_seq AS STRING)), _visible_at", emitPayloadRows(n, payload)),
				}, nil, nil)
				spy.onEnter = nil
				if gotErr, called := spy.completionErr(); !called || !errors.Is(gotErr, context.Canceled) {
					t.Fatalf("n=%d: EmitCompletion returned (%v, called=%v), want context.Canceled", n, gotErr, called)
				}
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("n=%d: err=%v, want context.Canceled", n, err)
				}
				if got := len(e.log.entries); got != entriesBefore {
					t.Fatalf("n=%d: journal entries grew %d -> %d after canceled EmitCompletion", n, entriesBefore, got)
				}
				res := batch(t, p, step("EMIT INTO s (k, payload) VALUES (1, 'after') RETURNING _seq"))
				if seq := res[0].Rows[0][0].AsUint64(); seq != 1 {
					t.Fatalf("n=%d: first surviving _seq=%d after cancel, want 1 (0 consumed)", n, seq)
				}
			})
		}
	})

	t.Run("zero_router_and_state_reads_inside_emit_completion", func(t *testing.T) {
		sizes := workmeter.Sizes{Small: 10, Large: 100}
		workmeter.Check(t, "external reads inside EmitCompletion", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
			_, p, spy := startWithEmitReadSpy(t, &fixedClock{t0})
			batch(t, p, step("CREATE QUEUE q (k INT64, payload STRING)"))
			spy.reset()
			res := batch(t, p, step("EMIT INTO q (k, payload) VALUES (u.k, u.p) VISIBLE AFTER 10s NAMED 'k' || CAST(u.k AS STRING) FROM unnest($p1) AS u(k INT64, p STRING) RETURNING lower(payload || CAST(_seq AS STRING)), _visible_at, _receipt", emitPayloadRows(n, payload)))
			if len(res[0].Rows) != n || res[0].Rows[0][2].AsString() == "" {
				t.Fatalf("n=%d: rows=%d receipt=%q", n, len(res[0].Rows), res[0].Rows[0][2].AsString())
			}
			if spy.emitCompletions.Load() != 1 {
				t.Fatalf("n=%d: emitCompletions=%d, want 1", n, spy.emitCompletions.Load())
			}
			reads := spy.dbHistCalls.Load() + spy.stateReads.Load() + spy.chunkReads.Load()
			if reads != 0 {
				t.Fatalf("n=%d: external reads inside EmitCompletion = (dbHist=%d state=%d chunk=%d), want 0/0/0",
					n, spy.dbHistCalls.Load(), spy.stateReads.Load(), spy.chunkReads.Load())
			}
			return uint64(reads)
		})
	})
}

func TestEmitCompletionCommitAssignedPathsAndQueueReceipt(t *testing.T) {
	_, p, spy := startWithEmitReadSpy(t, &fixedClock{t0})
	batch(t, p,
		step("CREATE QUEUE q (k INT64)"),
		step("CREATE STREAM s (k INT64)"),
		step("CREATE CONSUMER w ON s"),
	)

	spy.reset()
	dlqRes := batch(t, p, step("INSERT INTO dead_letters(w) (k) VALUES (1) RETURNING _seq, _dead_lettered_at"))
	if spy.emitCompletions.Load() != 1 || dlqRes[0].Rows[0][0].AsUint64() != 1 || dlqRes[0].Rows[0][1].IsNull() {
		t.Fatalf("DLQ returning: completions=%d row=%v, want 1 and non-null _seq/_dead_lettered_at", spy.emitCompletions.Load(), dlqRes[0].Rows[0])
	}

	spy.reset()
	asyncRes := batch(t, p, step("EMIT ASYNC INTO s (k) VALUES (2) RETURNING _emitted_at, _caused_by"))
	if spy.emitCompletions.Load() != 1 || asyncRes[0].Rows[0][0].IsNull() || asyncRes[0].Rows[0][1].IsNull() {
		t.Fatalf("EMIT ASYNC returning: completions=%d row=%v, want 1 and non-null _emitted_at/_caused_by", spy.emitCompletions.Load(), asyncRes[0].Rows[0])
	}

	spy.reset()
	qRes := batch(t, p, step("EMIT INTO q (k) VALUES (3) VISIBLE AFTER 10s NAMED 'k' RETURNING _seq, _visible_at, _receipt"))
	if spy.emitCompletions.Load() != 1 || qRes[0].Rows[0][0].AsUint64() != 1 || qRes[0].Rows[0][1].IsNull() || qRes[0].Rows[0][2].AsString() == "" {
		t.Fatalf("QUEUE returning: completions=%d row=%v, want 1, _seq=1, non-null _visible_at, non-empty _receipt", spy.emitCompletions.Load(), qRes[0].Rows[0])
	}
}

func TestEmitNonDeferredReplayWatermarkParity(t *testing.T) {
	_, p, spy := startWithEmitReadSpy(t, &fixedClock{t0})
	batch(t, p, step("CREATE STREAM s (k INT64)"))
	spy.reset()
	key1 := &Idempotency{
		Key:      "wm-emit",
		TTL:      time.Hour,
		Hash:     [sha256.Size]byte{9},
		Response: func() ([]byte, error) { return []byte("first"), nil },
		Replay:   func([]byte) error { return nil },
	}
	_, meta1, err := p.ExecuteBatch(t.Context(), Batch{
		Steps: []Step{step("EMIT INTO s (k) VALUES (1)")},
		Key:   key1,
		Auth:  DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if err != nil {
		t.Fatalf("initial keyed plain EMIT: %v", err)
	}
	if spy.emitCompletions.Load() != 0 || meta1.Watermark == "" {
		t.Fatalf("initial emitCompletions=%d watermark=%q, want 0 and non-empty", spy.emitCompletions.Load(), meta1.Watermark)
	}
	var replayed string
	key2 := &Idempotency{
		Key:      "wm-emit",
		TTL:      time.Hour,
		Hash:     [sha256.Size]byte{9},
		Response: func() ([]byte, error) { return []byte("ignored"), nil },
		Replay:   func(b []byte) error { replayed = string(b); return nil },
	}
	_, meta2, err := p.ExecuteBatch(t.Context(), Batch{
		Steps: []Step{step("EMIT INTO s (k) VALUES (2)")},
		Key:   key2,
		Auth:  DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if err != nil {
		t.Fatalf("replay keyed plain EMIT: %v", err)
	}
	if replayed != "first" || meta2.Watermark != meta1.Watermark {
		t.Fatalf("replay=(%q, wm=%q), want (\"first\", %q)", replayed, meta2.Watermark, meta1.Watermark)
	}
}

func TestEmitCompletionSnapshotExpiryAndCancelBubble(t *testing.T) {
	t.Run("snapshot_expiry_after_enter_commit_succeeds", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			_, p, spy := startWithEmitReadSpy(t, clk)
			batch(t, p, step("CREATE STREAM s (k INT64, payload STRING)"))
			var advanceErr error
			spy.onEnter = func(context.Context) {
				_, advanceErr = clk.Advance(snapshots.HoldMax + time.Second)
			}
			res := batch(t, p, step("EMIT INTO s (k, payload) VALUES (u.k, u.p) FROM unnest($p1) AS u(k INT64, p STRING) RETURNING _seq, _emitted_at, lower(payload || CAST(_seq AS STRING))", emitPayloadRows(100, strings.Repeat("a", 16<<10))))
			spy.onEnter = nil
			if advanceErr != nil {
				t.Fatalf("clk.Advance: %v", advanceErr)
			}
			if len(res[0].Rows) != 100 || res[0].Rows[0][0].AsUint64() != 1 || res[0].Rows[0][1].IsNull() || res[0].Rows[0][2].AsString() == "" {
				t.Fatalf("rows after HoldMax advance in EmitCompletion: len=%d first=%v, want 100 rows with _seq=1 and non-null _emitted_at/expression", len(res[0].Rows), res[0].Rows[0])
			}
		})
	})

	t.Run("cancel_inside_emit_completion_aborts_cleanly", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			clk := clock.NewVirtual(clock.Real{})
			e, p, spy := startWithEmitReadSpy(t, clk)
			batch(t, p, step("CREATE STREAM s (k INT64, payload STRING)"))
			payload := strings.Repeat("a", 16<<10)
			entriesBefore := len(e.log.entries)
			spy.reset()
			ctx, cancel := context.WithCancel(t.Context())
			spy.onEnter = func(commitCtx context.Context) {
				cancel()
				// The cancel reaches commitCtx on another goroutine.
				<-commitCtx.Done()
			}
			_, err := p.ExecuteTx(ctx, tenant.Key{}, []Step{
				step("EMIT INTO s (k, payload) VALUES (u.k, u.p) FROM unnest($p1) AS u(k INT64, p STRING) RETURNING lower(payload || CAST(_seq AS STRING)), _visible_at", emitPayloadRows(100, payload)),
			}, nil, nil)
			spy.onEnter = nil
			if gotErr, called := spy.completionErr(); !called || !errors.Is(gotErr, context.Canceled) {
				t.Fatalf("EmitCompletion returned (%v, called=%v), want context.Canceled", gotErr, called)
			}
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("err=%v, want context.Canceled", err)
			}
			if got := len(e.log.entries); got != entriesBefore {
				t.Fatalf("journal entries grew %d -> %d after cancel", entriesBefore, got)
			}
			res := batch(t, p, step("EMIT INTO s (k, payload) VALUES (1, 'ok') RETURNING _seq"))
			if seq := res[0].Rows[0][0].AsUint64(); seq != 1 {
				t.Fatalf("first surviving _seq=%d after cancel, want 1", seq)
			}
		})
	})
}

func TestEmitCompletionAtStepErrorAttribution(t *testing.T) {
	_, p, _ := startWithEmitReadSpy(t, &fixedClock{t0})
	batch(t, p, step("CREATE STREAM s (k INT64)"))
	_, err := p.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("EMIT INTO s (k) VALUES (1)"),
		step("EMIT INTO s (k) VALUES (2) RETURNING 1 / (CAST(_seq AS INT64) - CAST(_seq AS INT64))"),
	}, nil, nil)
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		t.Fatalf("err = %v, want *dberr.Error", err)
	}
	if got, _ := de.Value(reasons.MetadataStepIndex); got != "1" {
		t.Fatalf("step_index = %q, want 1 (err=%v)", got, err)
	}
	if !slices.Contains([]reasons.Error{reasons.InvalidValue, reasons.DivisionByZero}, de.Reason()) {
		t.Fatalf("reason = %s, want DIVISION_BY_ZERO or INVALID_VALUE (err=%v)", de.Reason().Reason(), err)
	}
}

func TestKillInsideEmitCompletionDoesNotStopCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, p, spy := startWithEmitReadSpy(t, &fixedClock{t0})
		batch(t, p, step("CREATE STREAM s (k INT64, payload STRING)"))
		type killResult struct {
			changed bool
			err     error
		}
		done := make(chan killResult, 1)
		spy.onEnter = func(context.Context) {
			running := p.inFlight.List()
			if len(running) != 1 {
				t.Errorf("in flight = %d, want 1", len(running))
				done <- killResult{}
				return
			}
			go func() {
				changed, err := p.inFlight.Kill(t.Context(), running[0].ID, nil)
				done <- killResult{changed: changed, err: err}
			}()
			synctest.Wait()
		}
		res := batch(t, p, step("EMIT INTO s (k, payload) VALUES (u.k, u.p) FROM unnest($p1) AS u(k INT64, p STRING) RETURNING lower(payload || CAST(_seq AS STRING))", emitPayloadRows(100, strings.Repeat("a", 16<<10))))
		spy.onEnter = nil
		got := <-done
		if got.err != nil || got.changed {
			t.Fatalf("Kill = (%v, %v), want (false, nil)", got.changed, got.err)
		}
		if len(res[0].Rows) != 100 {
			t.Fatalf("rows = %d, want 100", len(res[0].Rows))
		}
	})
}

type conflictFirstAdj struct {
	*emitCompletionSpy
	left int
	sent int
}

func (a *conflictFirstAdj) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	a.sent++
	if a.left > 0 {
		a.left--
		return commitrequest.Answer{Kind: commitrequest.Aborted, Reason: commitrequest.Conflict, LSN: req.Snapshot}, nil
	}
	return a.emitCompletionSpy.Commit(ctx, req)
}

func TestPreCommitOnceReachesSerialRetry(t *testing.T) {
	_, p, spy := startWithEmitReadSpy(t, &fixedClock{t0})
	batch(t, p, step("CREATE STREAM s (k INT64)"))
	a := &conflictFirstAdj{emitCompletionSpy: spy, left: concurrentRuns}
	p.adj = a
	calls := 0
	_, _, err := p.ExecuteBatch(t.Context(), Batch{
		Steps:         []Step{step("EMIT INTO s (k) VALUES (1)")},
		PreCommitOnce: func() error { calls++; return nil },
		Auth:          DataBatch(internalcap.MintLoopbackDataTx()),
	})
	if err != nil {
		t.Fatal(err)
	}
	if a.sent != concurrentRuns {
		t.Fatalf("concurrent commits = %d, want %d", a.sent, concurrentRuns)
	}
	if calls != 1 {
		t.Fatalf("PreCommitOnce calls = %d, want 1", calls)
	}
}

type commitReadSpy struct {
	*testAdjudicator
	inCommit   atomic.Bool
	stateReads atomic.Int64
	chunkReads atomic.Int64
}

func (s *commitReadSpy) reset() {
	s.stateReads.Store(0)
	s.chunkReads.Store(0)
}

func (s *commitReadSpy) reads() uint64 {
	return uint64(s.stateReads.Load() + s.chunkReads.Load())
}

func (s *commitReadSpy) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	s.inCommit.Store(true)
	defer s.inCommit.Store(false)
	return s.testAdjudicator.Commit(ctx, req)
}

func startWithCommitReadSpy(t *testing.T, clk clock.Clock) (*env, *Processor, *commitReadSpy) {
	t.Helper()
	e := newEnv(t, true)
	state := stateViews{e.machine.Views()}
	highest, err := HighestObjectID(state)
	if err != nil {
		t.Fatal(err)
	}
	baseReadState := stateReader(state)
	baseReadChunk := ReadChunk(state)
	var spy *commitReadSpy
	adj := adjudicator.Start(adjudicator.Config{
		Journal:    e.log,
		Clock:      clk,
		LeaderTime: e.machine.Views().LeaderTime(),
		Floor:      e.log.CommittedLSN(),
		ObjectIDs:  uint64(highest),
		ReadChunk: func(ctx context.Context, key []byte, from logentry.LSN) (opt.Val[[]byte], logentry.LSN, error) {
			if spy != nil && spy.inCommit.Load() {
				spy.chunkReads.Add(1)
			}
			return baseReadChunk(ctx, key, from)
		},
		ReadState: func(ctx context.Context, from logentry.LSN) (commitrequest.StateRead, error) {
			if spy != nil && spy.inCommit.Load() {
				spy.stateReads.Add(1)
			}
			return baseReadState(ctx, from)
		},
		ShardID:       "shard_1",
		ShardMapEpoch: func() ids.ShardMapEpoch { return 1 },
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
	})
	spy = &commitReadSpy{testAdjudicator: &testAdjudicator{Adjudicator: adj}}
	p, err := Start(t.Context(), Config{
		Storage:       state,
		Journal:       e.log,
		Adjudicator:   spy,
		Clock:         clk,
		PendingAudits: NewPendingAudits(),
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
	})
	if err != nil {
		t.Fatal(err)
	}
	return e, p, spy
}

func createJobFillTables(t *testing.T, p *Processor, prefix string, n int) []ids.ObjectID {
	t.Helper()
	const batchSize = 20
	for start := 0; start < n; start += batchSize {
		end := min(start+batchSize, n)
		steps := make([]Step, 0, end-start)
		for i := start; i < end; i++ {
			steps = append(steps, step(fmt.Sprintf("CREATE TABLE %s_%d (id INT64, v INT64, PRIMARY KEY (id))", prefix, i)))
		}
		if _, _, err := p.ExecuteCatalogTx(t.Context(), steps, nil, nil); err != nil {
			t.Fatalf("create tables [%d,%d): %v", start, end, err)
		}
	}
	tableIDs := make([]ids.ObjectID, n)
	for i := range n {
		tableIDs[i] = tableIDOf(t, p, fmt.Sprintf("%s_%d", prefix, i))
	}
	return tableIDs
}

func TestWorkJobCommitFillsSinglePutPerJob(t *testing.T) {
	sizes := workmeter.Sizes{Small: 10, Large: 100}
	cap := internalcap.MintLoopbackJob()

	t.Run("start_and_drop_kill_single_partition_dml_jobs", func(t *testing.T) {
		startReads := make(map[int]uint64, 2)
		killPuts := make(map[int]uint64, 2)
		killReads := make(map[int]uint64, 2)

		workmeter.Check(t, "active_dml_job TablePuts", sizes, workmeter.Proportional{Factor: 10}, func(n int) uint64 {
			e, p, spy := startWithCommitReadSpy(t, &fixedClock{t0})
			tableIDs := createJobFillTables(t, p, "cf_dml", n)

			startIdx := len(e.log.entries)
			spy.reset()
			for i := range n {
				if _, _, err := p.StartJob(t.Context(), StartJobRequest{
					SQL: fmt.Sprintf("START JOB UPDATE cf_dml_%d SET v = 1", i),
					Cap: cap,
				}, nil); err != nil {
					t.Fatalf("StartJob(%d/%d): %v", i, n, err)
				}
			}
			sReads := spy.reads()
			startReads[n] = sReads
			if sReads != 0 {
				t.Fatalf("StartJob(%d): serial-section ReadState/ReadChunk = %d, want 0", n, sReads)
			}
			gotStartPuts := countTablePutsSince(t, e.log, startIdx, func(key, _ []byte) bool {
				k, ok := keys.KindOf(key)
				return ok && k == keys.ActiveDmlJob
			})
			if gotStartPuts != uint64(n) {
				t.Fatalf("active_dml_job TablePuts for %d jobs = %d, want %d", n, gotStartPuts, n)
			}

			v, err := p.storage.View()
			if err != nil {
				t.Fatalf("View: %v", err)
			}
			plan, err := PlanDropTableKills(v, true, tableIDs)
			if err != nil {
				_ = v.Close()
				t.Fatalf("PlanDropTableKills(%d): %v", n, err)
			}
			snap := v.LSN()
			catVer := ids.CatalogVersion(v.CatalogVersion())
			if err := v.Close(); err != nil {
				t.Fatalf("View.Close: %v", err)
			}
			if len(plan.CommitFills) != n || len(plan.Killed) != n {
				t.Fatalf("PlanDropTableKills(%d): CommitFills=%d Killed=%d, want %d/%d", n, len(plan.CommitFills), len(plan.Killed), n, n)
			}

			killIdx := len(e.log.entries)
			spy.reset()
			ans, err := p.adj.Commit(t.Context(), commitrequest.Request{
				Snapshot:           snap,
				BaseCatalogVersion: catVer,
				Reads:              plan.Reads,
				Writes:             plan.Writes,
				Mutations:          plan.Mutations,
				CommitFills:        plan.CommitFills,
				DiskFullPolicy:     commitrequest.DiskFullAllowInternal,
			})
			if err != nil || ans.Kind != commitrequest.Committed {
				t.Fatalf("drop-kill Commit(%d) = (%+v, %v), want Committed", n, ans, err)
			}
			p.adj.Release(ans.Ticket)
			kReads := spy.reads()
			killReads[n] = kReads
			if kReads != 0 {
				t.Fatalf("PlanDropTableKills(%d): serial-section ReadState/ReadChunk = %d, want 0", n, kReads)
			}
			wantFinished := ids.EpochMicrosOf(ans.CommitTime)
			gotKillPuts := countTablePutsSince(t, e.log, killIdx, func(key, value []byte) bool {
				k, ok := keys.KindOf(key)
				if !ok || k != keys.Job {
					return false
				}
				rec, derr := jobfmt.DecodeJobRecord(value)
				if derr != nil {
					t.Fatalf("DecodeJobRecord: %v", derr)
				}
				st, isKilled := rec.Status.(jobfmt.StatusKilled)
				if !isKilled || st.FinishedAt != wantFinished {
					t.Fatalf("drop-kill record status = %#v, want StatusKilled at %d", rec.Status, wantFinished)
				}
				return true
			})
			if gotKillPuts != uint64(n) {
				t.Fatalf("job TablePuts for %d drop kills = %d, want %d", n, gotKillPuts, n)
			}
			killPuts[n] = gotKillPuts
			return gotStartPuts
		})
		workmeter.Check(t, "drop_kill job TablePuts", sizes, workmeter.Proportional{Factor: 10}, func(n int) uint64 {
			return killPuts[n]
		})
		workmeter.Check(t, "StartJob serial-section reads", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
			return startReads[n]
		})
		workmeter.Check(t, "drop_kill serial-section reads", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
			return killReads[n]
		})
	})

	t.Run("acquire_table_job_lease", func(t *testing.T) {
		leaseReads := make(map[int]uint64, 2)
		workmeter.Check(t, "table_job_lease TablePuts", sizes, workmeter.Proportional{Factor: 10}, func(n int) uint64 {
			e, p, spy := startWithCommitReadSpy(t, &fixedClock{t0})
			tableIDs := createJobFillTables(t, p, "cf_lease", n)
			coord := NewJobCoordinator(p)

			startIdx := len(e.log.entries)
			spy.reset()
			for i, tblID := range tableIDs {
				ep, err := coord.AcquireTableJobLease(t.Context(), tblID, "shard_1")
				if err != nil {
					t.Fatalf("AcquireTableJobLease(%d/%d): %v", i, n, err)
				}
				if got := readStoredLease(t, p, tblID, "shard_1"); got != ep {
					t.Fatalf("stored lease for table %d = %d, want %d", tblID, got, ep)
				}
			}
			reads := spy.reads()
			leaseReads[n] = reads
			if reads != 0 {
				t.Fatalf("AcquireTableJobLease(%d): serial-section ReadState/ReadChunk = %d, want 0", n, reads)
			}
			got := countTablePutsSince(t, e.log, startIdx, func(key, _ []byte) bool {
				k, ok := keys.KindOf(key)
				return ok && k == keys.TableJobLease
			})
			if got != uint64(n) {
				t.Fatalf("table_job_lease TablePuts for %d acquires = %d, want %d", n, got, n)
			}
			return got
		})
		workmeter.Check(t, "AcquireTableJobLease serial-section reads", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
			return leaseReads[n]
		})
	})
}
