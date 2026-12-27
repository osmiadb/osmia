package plancache

import (
	"fmt"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/process/memlimit"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

func TestPlanCacheAccountingInsertEvictClearClose(t *testing.T) {
	for _, tc := range []struct {
		name   string
		budget int64
	}{
		{name: "limited", budget: 1 << 30},
		{name: "unlimited", budget: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := memlimit.NewBudget(tc.budget)
			c := New(b)
			tx := fakeBindSource{version: 1}
			sel, perr := syntax.Parse("SELECT 1")
			if perr != nil {
				t.Fatal(perr)
			}
			cp, err := c.LookupPlan(tx, sel, bind.Request{}, nil)
			if err != nil {
				t.Fatal(err)
			}
			want := int64(planEntryBytes(sel.Text, cp.Bound))
			if got := b.Used(memlimit.PlanCache); got != want || got <= 0 {
				t.Fatalf("after insert: Used(PlanCache) = %d, want %d (> 0)", got, want)
			}
			// Cache hit does not double count.
			if _, err := c.LookupPlan(tx, sel, bind.Request{}, nil); err != nil {
				t.Fatal(err)
			}
			if got := b.Used(memlimit.PlanCache); got != want {
				t.Fatalf("after hit: Used(PlanCache) = %d, want %d", got, want)
			}
			// Insert enough distinct statements to trigger LRU evictions by
			// exceeding bytesBound/shards on every shard.
			inserted := want
			for i := range 1500 {
				sql := fmt.Sprintf("SELECT %d /* %s */", i, strings.Repeat("x", 1000))
				p, perr := syntax.Parse(sql)
				if perr != nil {
					t.Fatal(perr)
				}
				cp2, err := c.LookupPlan(tx, p, bind.Request{}, nil)
				if err != nil {
					t.Fatal(err)
				}
				inserted += int64(planEntryBytes(p.Text, cp2.Bound))
			}
			var shardSum int64
			for i := range c.shards {
				c.shards[i].mu.Lock()
				shardSum += int64(c.shards[i].bytes)
				c.shards[i].mu.Unlock()
			}
			if shardSum >= inserted {
				t.Fatalf("expected LRU eviction: shardSum=%d >= inserted=%d", shardSum, inserted)
			}
			if got := b.Used(memlimit.PlanCache); got != shardSum || got <= 0 {
				t.Fatalf("after evictions: Used(PlanCache) = %d, shard sum = %d", got, shardSum)
			}
			c.Clear()
			if got := b.Used(memlimit.PlanCache); got != 0 {
				t.Fatalf("after Clear: Used(PlanCache) = %d, want 0", got)
			}
			if _, err := c.LookupPlan(tx, sel, bind.Request{}, nil); err != nil {
				t.Fatal(err)
			}
			if got := b.Used(memlimit.PlanCache); got != want {
				t.Fatalf("after re-insert: Used(PlanCache) = %d, want %d", got, want)
			}
			c.Close()
			c.Close()
			if got := b.Used(memlimit.PlanCache); got != 0 {
				t.Fatalf("after Close: Used(PlanCache) = %d, want 0", got)
			}
			if _, err := c.LookupPlan(tx, sel, bind.Request{}, nil); err != nil {
				t.Fatal(err)
			}
			if got := b.Used(memlimit.PlanCache); got != 0 {
				t.Fatalf("after insert on closed Cache: Used(PlanCache) = %d, want 0", got)
			}
		})
	}
}
