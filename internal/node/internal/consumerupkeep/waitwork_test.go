package consumerupkeep

import (
	"errors"
	"fmt"
	"math"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/consumerkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

type countingScanner struct {
	scan  func(lower, upper []byte, fn func(key, value []byte) error) error
	calls int
	keys  int
}

func (c *countingScanner) Scan(lower, upper []byte, fn func(key, value []byte) error) error {
	c.calls++
	return c.scan(lower, upper, func(k, val []byte) error {
		c.keys++
		return fn(k, val)
	})
}

func openWaitDueMachine(t *testing.T, cid ids.ObjectID, now ids.EpochMicros, overdue int) *statemachine.Machine {
	t.Helper()
	clk := clock.NewVirtual(clock.Real{})
	ex := background.New(background.Options{Clock: clk, Stepped: true})
	t.Cleanup(func() {
		if err := ex.Close(); err != nil {
			t.Error(err)
		}
	})
	m := openTestMachine(t, clk, ex)
	muts := make([]logentry.Mutation, 0, overdue+2)
	for i := range overdue {
		tn := keyspace.ForTenant(1, fmt.Sprintf("t-%03d", i))
		key, err := consumerkey.ConsumerWaitDueKey(cid, now-ids.EpochMicros(i), tn)
		if err != nil {
			t.Fatal(err)
		}
		muts = append(muts, logentry.TablePut{Key: key, Value: []byte{}})
	}
	futureKey, err := consumerkey.ConsumerWaitDueKey(cid, now+1, keyspace.ForTenant(1, "future"))
	if err != nil {
		t.Fatal(err)
	}
	noTenantKey, err := consumerkey.ConsumerWaitDueKey(cid, now+2, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	muts = append(muts,
		logentry.TablePut{Key: futureKey, Value: []byte{}},
		logentry.TablePut{Key: noTenantKey, Value: []byte{}},
	)
	entry, err := logentry.EncodeEntry(logentry.Entry{
		LeaderTime: ids.Stamp(now),
		Mutations:  muts,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(1, entry); err != nil {
		t.Fatal(err)
	}
	return m
}

func TestWorkWaitWorkSkipsOverdueKeys(t *testing.T) {
	const (
		cid = ids.ObjectID(11)
		now = ids.EpochMicros(1_000_000_000)
	)
	t.Run("work scaling", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			workmeter.Check(t, "waitWork visited keys", workmeter.Sizes{Small: 10, Large: 100}, workmeter.Flat{Slack: 0}, func(n int) uint64 {
				m := openWaitDueMachine(t, cid, now, n)
				v, err := m.Views().View()
				if err != nil {
					t.Fatal(err)
				}
				cs := &countingScanner{scan: v.Scan}
				ready, next, err := waitWork(cs, cid, now)
				if cerr := v.Close(); cerr != nil {
					t.Fatalf("close view: %v", cerr)
				}
				if err != nil {
					t.Fatalf("n=%d waitWork error: %v", n, err)
				}
				if !ready || next != opt.Some(now+1) {
					t.Fatalf("n=%d waitWork = (%v, %v), want (true, %v)", n, ready, next, opt.Some(now+1))
				}
				if cs.calls != 2 || cs.keys != 2 {
					t.Fatalf("n=%d scan calls/keys = %d/%d, want 2/2", n, cs.calls, cs.keys)
				}
				return uint64(cs.keys)
			})
		})
	})

	const n = 10
	cases := []struct {
		name      string
		id        ids.ObjectID
		at        ids.EpochMicros
		wantReady bool
		wantNext  opt.Val[ids.EpochMicros]
		wantCalls int
		wantKeys  int
	}{
		{
			name:      "empty",
			id:        cid + 1,
			at:        now,
			wantReady: false,
			wantNext:  opt.None[ids.EpochMicros](),
			wantCalls: 1,
			wantKeys:  0,
		},
		{
			name:      "future only",
			id:        cid,
			at:        now - ids.EpochMicros(n),
			wantReady: false,
			wantNext:  opt.Some(now - ids.EpochMicros(n-1)),
			wantCalls: 1,
			wantKeys:  1,
		},
		{
			name:      "mixed",
			id:        cid,
			at:        now,
			wantReady: true,
			wantNext:  opt.Some(now + 1),
			wantCalls: 2,
			wantKeys:  2,
		},
		{
			name:      "all due",
			id:        cid,
			at:        now + 2,
			wantReady: true,
			wantNext:  opt.None[ids.EpochMicros](),
			wantCalls: 2,
			wantKeys:  1,
		},
		{
			name:      "largest time",
			id:        cid,
			at:        math.MaxInt64,
			wantReady: true,
			wantNext:  opt.None[ids.EpochMicros](),
			wantCalls: 2,
			wantKeys:  1,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := openWaitDueMachine(t, cid, now, n)
				v, err := m.Views().View()
				if err != nil {
					t.Fatal(err)
				}
				cs := &countingScanner{scan: v.Scan}
				ready, next, err := waitWork(cs, tc.id, tc.at)
				if cerr := v.Close(); cerr != nil {
					t.Fatalf("close view: %v", cerr)
				}
				if err != nil {
					t.Fatalf("waitWork error: %v", err)
				}
				if ready != tc.wantReady || next != tc.wantNext {
					t.Fatalf("waitWork = (%v, %v), want (%v, %v)", ready, next, tc.wantReady, tc.wantNext)
				}
				if cs.calls != tc.wantCalls || cs.keys != tc.wantKeys {
					t.Fatalf("scan calls/keys = %d/%d, want %d/%d", cs.calls, cs.keys, tc.wantCalls, tc.wantKeys)
				}
			})
		})
	}

	t.Run("error on first scan", func(t *testing.T) {
		wantErr := errors.New("first scan failed")
		cs := &countingScanner{scan: func(_, _ []byte, _ func(key, value []byte) error) error {
			return wantErr
		}}
		if _, _, err := waitWork(cs, cid, now); !errors.Is(err, wantErr) {
			t.Fatalf("err = %v, want %v", err, wantErr)
		}
		if cs.calls != 1 {
			t.Fatalf("scan calls = %d, want 1", cs.calls)
		}
	})

	t.Run("error on second scan", func(t *testing.T) {
		wantErr := errors.New("second scan failed")
		dueKey, err := consumerkey.ConsumerWaitDueKey(cid, now, keyspace.ForTenant(1, "due"))
		if err != nil {
			t.Fatal(err)
		}
		call := 0
		cs := &countingScanner{scan: func(_, _ []byte, fn func(key, value []byte) error) error {
			call++
			if call == 1 {
				return fn(dueKey, nil)
			}
			return wantErr
		}}
		if _, _, err := waitWork(cs, cid, now); !errors.Is(err, wantErr) {
			t.Fatalf("err = %v, want %v", err, wantErr)
		}
		if cs.calls != 2 {
			t.Fatalf("scan calls = %d, want 2", cs.calls)
		}
	})

	t.Run("decode error on malformed future key", func(t *testing.T) {
		dueKey, err := consumerkey.ConsumerWaitDueKey(cid, now, keyspace.ForTenant(1, "due"))
		if err != nil {
			t.Fatal(err)
		}
		badFuture, err := consumerkey.ConsumerWaitDueKey(cid, now+1, keyspace.ForTenant(1, "bad"))
		if err != nil {
			t.Fatal(err)
		}
		badFuture = badFuture[:len(badFuture)-1]
		cs := &countingScanner{scan: func(_, _ []byte, fn func(key, value []byte) error) error {
			return fn(badFuture, nil)
		}}
		if _, _, err := waitWork(cs, cid, now); err == nil {
			t.Fatal("malformed future key on first scan succeeded, want decode error")
		}
		call := 0
		cs = &countingScanner{scan: func(_, _ []byte, fn func(key, value []byte) error) error {
			call++
			if call == 1 {
				return fn(dueKey, nil)
			}
			return fn(badFuture, nil)
		}}
		if _, _, err := waitWork(cs, cid, now); err == nil {
			t.Fatal("malformed future key on second scan succeeded, want decode error")
		}
	})
}
