package cache

import (
	"testing"

	"github.com/osmiadb/osmia/internal/process/memlimit"
)

func TestPooledCacheAccountsInsertEvictAndClose(t *testing.T) {
	for _, tc := range []struct {
		name   string
		budget int64
	}{
		{name: "limited", budget: 1 << 30},
		{name: "unlimited", budget: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := memlimit.NewBudget(tc.budget)
			c := NewPooled(2000, b)
			if got := b.Used(memlimit.BlockCache); got != 0 {
				t.Fatalf("initial Used(BlockCache) = %d, want 0", got)
			}
			for i := range 25 {
				if _, err := get(c, testKey(i), blockLen, nil); err != nil {
					t.Fatal(err)
				}
				if got, want := b.Used(memlimit.BlockCache), c.Bytes(); got != want {
					t.Fatalf("after insert %d: Used(BlockCache) = %d, c.Bytes() = %d", i, got, want)
				}
			}
			if _, _, drops := c.Counts(); drops == 0 {
				t.Fatal("expected evictions during pooled cache test")
			}
			if c.Bytes() <= 0 {
				t.Fatalf("c.Bytes() = %d, want > 0", c.Bytes())
			}
			key := testKey(24)
			if allocs := testing.AllocsPerRun(100, func() {
				if _, err := c.Get(key, unexpectedRead); err != nil {
					t.Fatal(err)
				}
			}); allocs != 0 {
				t.Fatalf("pooled Get hit allocated %.2f times per run, want 0", allocs)
			}
			if allocs := testing.AllocsPerRun(100, func() {
				if _, err := c.Peek(key, unexpectedRead); err != nil {
					t.Fatal(err)
				}
			}); allocs != 0 {
				t.Fatalf("pooled Peek hit allocated %.2f times per run, want 0", allocs)
			}
			c.Close()
			c.Close()
			if got := b.Used(memlimit.BlockCache); got != 0 {
				t.Fatalf("after Close: Used(BlockCache) = %d, want 0", got)
			}
			if _, err := get(c, testKey(99), blockLen, nil); err != nil {
				t.Fatal(err)
			}
			if got := b.Used(memlimit.BlockCache); got != 0 {
				t.Fatalf("after insert on closed Cache: Used(BlockCache) = %d, want 0", got)
			}
		})
	}
}
