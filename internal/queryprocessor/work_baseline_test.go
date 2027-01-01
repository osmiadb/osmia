package queryprocessor

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	"github.com/osmiadb/osmia/internal/cursor"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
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
