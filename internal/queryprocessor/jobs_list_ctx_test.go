package queryprocessor

import (
	"context"
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
)

type hookListStorage struct {
	Storage
	onScanRow             func()
	onGet                 func(key []byte)
	scanErr               error
	getErr                error
	closeErr              error
	closeErrOnlyAfterScan bool
	scanRows              int
	catGets               int
}

func (s *hookListStorage) View() (View, error) {
	v, err := s.Storage.View()
	if err != nil {
		return nil, err
	}
	return &hookListView{View: v, s: s}, nil
}

type hookListView struct {
	View
	s       *hookListStorage
	sawScan bool
}

func (v *hookListView) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	v.sawScan = true
	if v.s.scanErr != nil {
		return v.s.scanErr
	}
	return v.View.Scan(lower, upper, func(key, value []byte) error {
		v.s.scanRows++
		if v.s.onScanRow != nil {
			v.s.onScanRow()
		}
		return fn(key, value)
	})
}

func (v *hookListView) Get(key []byte) ([]byte, bool, error) {
	if k, ok := keys.KindOf(key); ok && k.Catalog() {
		v.s.catGets++
	}
	if v.s.onGet != nil {
		v.s.onGet(key)
	}
	if v.s.getErr != nil {
		return nil, false, v.s.getErr
	}
	return v.View.Get(key)
}

func (v *hookListView) Close() error {
	cerr := v.View.Close()
	if v.s.closeErrOnlyAfterScan && !v.sawScan {
		return cerr
	}
	return errors.Join(cerr, v.s.closeErr)
}

// A runner that stops cancels the context of its task listers, and waits for
// them to return.
func TestShardTaskListersStopOnACanceledContext(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE TABLE a (id INT64, exp TIMESTAMP, PRIMARY KEY (id)) SET ttl = exp"),
		step("CREATE TABLE b (id INT64, exp TIMESTAMP, PRIMARY KEY (id)) SET ttl = exp"),
	)
	coord := NewJobCoordinator(l)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()

	if _, err := coord.ListShardPendingDDL(canceled, shardmap.GlobalID); !errors.Is(err, context.Canceled) {
		t.Errorf("ListShardPendingDDL = %v, want context.Canceled", err)
	}
	if _, err := coord.ListShardCrossTenantDMLJobs(canceled, shardmap.GlobalID); !errors.Is(err, context.Canceled) {
		t.Errorf("ListShardCrossTenantDMLJobs = %v, want context.Canceled", err)
	}
	if _, err := coord.ListShardTTLTables(canceled, shardmap.GlobalID); !errors.Is(err, context.Canceled) {
		t.Errorf("ListShardTTLTables = %v, want context.Canceled", err)
	}

	t.Run("mid_rebuild_cancellation_stops_and_keeps_projection_unbuilt", func(t *testing.T) {
		origStorage := l.storage
		defer func() { l.storage = origStorage }()

		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		hs := &hookListStorage{
			Storage: origStorage,
			onScanRow: func() {
				stop()
			},
		}
		l.storage = hs
		_, err := coord.ListShardPendingDDL(ctx, shardmap.GlobalID)
		if !errors.Is(err, context.Canceled) || hs.scanRows != 1 {
			t.Fatalf("ListShardPendingDDL mid-rebuild = (%d scan rows, %v), want (1, context.Canceled)", hs.scanRows, err)
		}

		// A fresh call must still rebuild from scratch and return both TTL tables.
		hs2 := &hookListStorage{Storage: origStorage}
		l.storage = hs2
		got, err := coord.ListShardTTLTables(t.Context(), shardmap.GlobalID)
		if err != nil || len(got) != 2 || hs2.scanRows == 0 {
			t.Fatalf("ListShardTTLTables after canceled rebuild = (%d tables, %d scan rows, %v), want 2 tables and full rebuild", len(got), hs2.scanRows, err)
		}
	})

	t.Run("mid_delta_cancellation_stops_and_keeps_prior_state", func(t *testing.T) {
		// Projection is warm with a and b. Add c and d in one batch so the delta has >= 2 keys.
		origStorage := l.storage
		defer func() { l.storage = origStorage }()

		batch(t, l,
			step("CREATE TABLE c (id INT64, exp TIMESTAMP, PRIMARY KEY (id)) SET ttl = exp"),
			step("CREATE TABLE d (id INT64, exp TIMESTAMP, PRIMARY KEY (id)) SET ttl = exp"),
		)
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		hs := &hookListStorage{
			Storage: origStorage,
			onGet: func([]byte) {
				stop()
			},
		}
		l.storage = hs
		_, err := coord.ListShardTTLTables(ctx, shardmap.GlobalID)
		if !errors.Is(err, context.Canceled) || hs.catGets != 1 {
			t.Fatalf("ListShardTTLTables mid-delta = (%d gets, %v), want (1, context.Canceled)", hs.catGets, err)
		}

		// Next call must re-apply the full delta and observe all 4 TTL tables.
		hs2 := &hookListStorage{Storage: origStorage}
		l.storage = hs2
		got, err := coord.ListShardTTLTables(t.Context(), shardmap.GlobalID)
		if err != nil || len(got) != 4 || hs2.scanRows != 0 || hs2.catGets < 2 {
			t.Fatalf("ListShardTTLTables after canceled delta = (%d tables, %d scan rows, %d gets, %v), want 4 tables via delta", len(got), hs2.scanRows, hs2.catGets, err)
		}
	})
}
