package queryprocessor

import (
	"context"
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/shardmap"
)

// A runner that stops cancels the context of its task listers, and waits for
// them to return.
func TestShardTaskListersStopOnACanceledContext(t *testing.T) {
	l := newEnv(t, true).start(t, clock.NewVirtual(clock.Real{}))
	batch(t, l,
		step("CREATE TABLE a (id INT64, PRIMARY KEY (id))"),
		step("CREATE TABLE b (id INT64, PRIMARY KEY (id))"),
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

	// A cancel during the listing stops before the next definition.
	v, err := l.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := v.Close(); err != nil {
			t.Error(err)
		}
	}()
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	var reads int
	_, err = listTablesCtx(ctx, v.Scan, func(key []byte) ([]byte, bool, error) {
		reads++
		stop()
		return v.Get(key)
	})
	if !errors.Is(err, context.Canceled) || reads != 1 {
		t.Errorf("listTablesCtx = (%d reads, %v), want 1 read and context.Canceled", reads, err)
	}
}
