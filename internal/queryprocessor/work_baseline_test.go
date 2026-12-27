package queryprocessor

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

type workCountStorage struct {
	Storage
	gets     uint64
	descGets uint64
	scans    uint64
	scanRows uint64
}

func (s *workCountStorage) reset() {
	s.gets = 0
	s.descGets = 0
	s.scans = 0
	s.scanRows = 0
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
	v.s.scans++
	return v.View.Scan(lower, upper, func(key, value []byte) error {
		v.s.scanRows++
		return fn(key, value)
	})
}

func (v workCountView) Get(key []byte) ([]byte, bool, error) {
	v.s.gets++
	if bytes.HasPrefix(key, keys.Descriptor.Tag()) {
		v.s.descGets++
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
			steps = append(steps, step(fmt.Sprintf("CREATE TABLE ttl_base_%d (id INT64, exp TIMESTAMP, PRIMARY KEY (id), TTL (exp))", i)))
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
	envs := map[int]*workBaselineEnv{
		sizes.Small: newWorkBaselineEnv(t, sizes.Small),
		sizes.Large: newWorkBaselineEnv(t, sizes.Large),
	}

	t.Run("ListShardPendingDDL", func(t *testing.T) {
		workmeter.Check(t, "descriptor gets", sizes, workmeter.Proportional{Factor: 12}, func(n int) uint64 {
			env := envs[n]
			env.count.reset()
			tasks, err := env.coord.ListShardPendingDDL(t.Context(), shardmap.GlobalID)
			if err != nil {
				t.Fatalf("ListShardPendingDDL(%d): %v", n, err)
			}
			if len(tasks) != 0 {
				t.Fatalf("ListShardPendingDDL(%d) returned %d tasks, want 0", n, len(tasks))
			}
			return env.count.descGets
		})
	})

	t.Run("ListShardCrossTenantDMLJobs", func(t *testing.T) {
		workmeter.Check(t, "descriptor gets", sizes, workmeter.Proportional{Factor: 12}, func(n int) uint64 {
			env := envs[n]
			env.count.reset()
			tasks, err := env.coord.ListShardCrossTenantDMLJobs(t.Context(), shardmap.GlobalID)
			if err != nil {
				t.Fatalf("ListShardCrossTenantDMLJobs(%d): %v", n, err)
			}
			if len(tasks) != 0 {
				t.Fatalf("ListShardCrossTenantDMLJobs(%d) returned %d tasks, want 0", n, len(tasks))
			}
			return env.count.descGets
		})
	})

	t.Run("ListShardTTLTablesScanRows", func(t *testing.T) {
		measure := func(n int) uint64 {
			env := envs[n]
			env.count.reset()
			got, err := env.coord.ListShardTTLTables(t.Context(), shardmap.GlobalID)
			if err != nil {
				t.Fatalf("ListShardTTLTables(%d): %v", n, err)
			}
			if len(got) != n {
				t.Fatalf("ListShardTTLTables(%d) returned %d tables, want %d", n, len(got), n)
			}
			return env.count.scanRows
		}
		small := measure(sizes.Small)
		large := measure(sizes.Large)
		t.Logf("ListShardTTLTables scan rows: n=%d -> %d, n=%d -> %d", sizes.Small, small, sizes.Large, large)
		if small == 0 || large <= small*20 {
			t.Fatalf("ListShardTTLTables scan rows = (%d, %d), expected super-linear growth for %d -> %d tables", small, large, sizes.Small, sizes.Large)
		}
	})
}

var _ clock.Clock = (*fixedClock)(nil)
