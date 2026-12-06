package columnar

import (
	"context"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
)

func TestTheShardsOfANodeJustUnderAFlushLeaveRoomForAppends(t *testing.T) {
	p := NewPool(PoolOptions{Clock: clock.Real{}})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	under := loadLimits().flushBytes - 1
	for range nodeShardsMax {
		p.add(under)
	}
	if err := p.WaitRoom(ctx); err != nil {
		t.Fatalf("WaitRoom with %d shards at %d bytes each = %v, want no wait", nodeShardsMax, under, err)
	}
	p.add(nodeShardsMax)
	if err := p.WaitRoom(ctx); err == nil {
		t.Errorf("WaitRoom with %d shards at a flush each = nil, want a wait", nodeShardsMax)
	}
}
