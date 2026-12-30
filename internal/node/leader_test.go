//go:build osmiatest

package node

import (
	"bytes"
	"context"
	"encoding/binary"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/backup"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/journal/mem"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/opt"
)

// setLog is a Journal whose state of the leadership the test sets.
type setLog struct {
	*mem.Log
	mu      sync.Mutex
	st      journal.LeaderState
	changed chan struct{}
}

func newSetLog() *setLog {
	return &setLog{Log: mem.New(), st: journal.LeaderState{Term: 1, Leading: true, Ready: true}, changed: make(chan struct{})}
}

func (l *setLog) LeaderState() (journal.LeaderState, <-chan struct{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.st, l.changed
}

// set makes st the state of the leadership, and wakes the waits for it.
func (l *setLog) set(st journal.LeaderState) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.st = st
	close(l.changed)
	l.changed = make(chan struct{})
}

// A term whose state the node waits to apply, and that ends before the
// apply, never starts: the node starts the next term on the state at its own
// ReadyLSN. When a term starts, the Query Processor of the shard takes live
// snapshots before the Adjudicator serves the term.
func TestATermThatEndsBeforeItsApplyDoesNotStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := map[string]*setLog{}
		journals := map[ids.ShardID]journal.Log{}
		for _, id := range AllShardIDs() {
			logs[string(id)] = newSetLog()
			journals[id] = logs[string(id)]
		}
		h, _, codes := testHalter()
		ex := background.New(background.Options{Clock: clock.Real{}})
		n, err := Open(Options{InMemory: true, Clock: clock.Real{}, Stop: h.Stop, Executor: ex, Journals: journals})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := n.Close(context.Background(), false); err != nil {
				t.Errorf("Close: %v", err)
			}
			if err := ex.Close(); err != nil {
				t.Error(err)
			}
			if len(*codes) != 0 {
				t.Errorf("unexpected halt exit codes: %v", *codes)
			}
		}()
		p, err := n.Lead(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		ta, _, shardA, _ := distinctShardTenants(t, p)
		execSQLTenant(t, p, "", "CREATE TENANT TYPE IF NOT EXISTS tk_string AS STRING", "CREATE TABLE kv (tn tk_string, id INT64, PRIMARY KEY (id)) TENANT KEY (tn)")
		if err := execOn(t.Context(), p, ta, "INSERT INTO kv (id) VALUES (1)"); err != nil {
			t.Fatal(err)
		}
		sh, l := n.byID[ids.ShardID(shardA)], logs[shardA]
		applied, err := sh.machine.Views().Applied()
		if err != nil {
			t.Fatal(err)
		}

		l.set(journal.LeaderState{Term: 2, Leading: true, Ready: true, ReadyLSN: applied + 1})
		synctest.Wait()
		l.set(journal.LeaderState{Term: 3})
		synctest.Wait()
		entries, _ := sizedEntries(t, 1)
		var startedTerms []logentry.Term
		termHook := func(s *shardUnit) {
			if s == sh {
				st, _ := sh.log.LeaderState()
				startedTerms = append(startedTerms, st.Term)
			}
		}
		n.hooks.beforeTerm.Store(&termHook)
		ticket := journaltest.MustAppend(t, t.Context(), l, entries[0])
		if err := l.WaitCommitted(t.Context(), ticket); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if sh.state.Load() != nil || len(startedTerms) != 0 {
			t.Fatalf("after the term 2 ended before its apply, the shard state is %v (started terms %v), want nil and no started terms", sh.state.Load(), startedTerms)
		}

		var queried error
		hook := func(s *shardUnit) {
			if s == sh {
				var rows collectRows
				queried = p.Query(t.Context(), ta, "SELECT id FROM kv", nil, &rows)
			}
		}
		n.hooks.beforeTerm.Store(&hook)
		l.set(journal.LeaderState{Term: 4, Leading: true, Ready: true, ReadyLSN: ticket.LSN()})
		synctest.Wait()
		n.hooks.beforeTerm.Store(nil)
		cur := sh.state.Load()
		if cur == nil || cur.term != 4 {
			t.Fatalf("the shard leads %+v, want term 4", cur)
		}
		if queried != nil {
			t.Errorf("a query when the term starts, before the Adjudicator serves it = %v, want nil", queried)
		}
		if err := execOn(t.Context(), p, ta, "INSERT INTO kv (id) VALUES (2)"); err != nil {
			t.Fatalf("a write in term 4: %v", err)
		}
	})
}

// The terms of the shards of a node share one LeaderClock. A term whose
// state has a later leader time raises that clock, and does not replace it:
// the Adjudicators of the other shards keep the clock, and with it a leader
// time and UUIDs that do not go back across the shards.
func TestATermRaisesTheSharedLeaderClock(t *testing.T) {
	n, _ := openLead(t)
	shared := n.termClock.Raise(opt.None[ids.Stamp]())
	floor := n.o.Clock.WallNow().Time().Add(time.Hour)
	before := shared.NewV7()
	if got := n.termClock.Raise(opt.Some(ids.StampOf(floor))); got != shared {
		t.Fatal("a term with a later floor replaced the LeaderClock of the node")
	}
	if got := shared.StampNow(); got < ids.StampOf(floor) {
		t.Errorf("after a term with the floor %s, the shared leader stamp is %d", floor, got)
	}
	if u := shared.NewV7(); bytes.Compare(u[:], before[:]) <= 0 || int64(binary.BigEndian.Uint64(u[:8])>>16) <= floor.UnixMilli() {
		t.Errorf("after a term with the floor %s, the UUID %s is not after the floor", floor, u)
	}
}

// A follower leaves the backup to the leader.
func TestCloseOfAFollowerSendsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		journals := map[ids.ShardID]journal.Log{}
		for _, id := range AllShardIDs() {
			l := newSetLog()
			l.set(journal.LeaderState{Term: 2})
			journals[id] = l
		}
		requests := 0
		store := &requestStore{Store: objstore.NewMem(), onRequest: func() { requests++ }}
		var logs bytes.Buffer
		h, _, _ := testHalter()
		n, err := Open(withExecutor(t, Options{
			FS:       vfs.NewMem(),
			Dir:      "/data",
			Clock:    clock.Real{},
			Stop:     h.Stop,
			Journals: journals,
			Logger:   logging.New(&logs, slog.LevelInfo),
			Backup:   &backup.Options{Store: store, URL: "mem://follower", Retention: time.Hour},
		}))
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if err := n.Close(t.Context(), true); err != nil {
			t.Fatal(err)
		}
		if requests != 0 || strings.Contains(logs.String(), "backup_behind_at_stop") {
			t.Errorf("Close made %d requests and logged:\n%s", requests, &logs)
		}
	})
}
