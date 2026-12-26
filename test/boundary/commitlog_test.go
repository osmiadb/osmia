package boundary_test

import (
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/journal/gate"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/journal/mem"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// shardCluster is the Journals of the shards of a node.
type shardCluster struct {
	shard func(id string) (journal.Log, error)
	close func() error
}

func TestCommitLogMultiShardBoundaries(t *testing.T) {
	openPair := []struct {
		name    string
		durable bool
		open    func(t *testing.T, dir string) shardCluster
	}{
		{
			name:    "mem",
			durable: false,
			open: func(*testing.T, string) shardCluster {
				c := mem.NewCluster(gate.New(gate.Config{}))
				return shardCluster{shard: func(id string) (journal.Log, error) { return c.Shard(ids.ShardID(id)) }, close: c.Close}
			},
		},
		{
			name:    "disk",
			durable: true,
			open: func(t *testing.T, dir string) shardCluster {
				cl, err := commitlog.Open(vfs.OS{}, dir, commitlog.Options{SegmentSize: walSegmentSize, Gate: gate.New(gate.Config{})})
				if err != nil {
					t.Fatalf("commitlog.Open: %v", err)
				}
				return shardCluster{shard: func(id string) (journal.Log, error) { return cl.Shard(ids.ShardID(id)) }, close: cl.Close}
			},
		},
	}

	for _, kind := range openPair {
		t.Run(kind.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "commitlog")
			cl := kind.open(t, dir)
			closeCL := func(c shardCluster) {
				if err := c.close(); err != nil && !errors.Is(err, journal.ErrClosed) {
					t.Errorf("close the journals of the shards: %v", err)
				}
			}

			shardIDs := []string{"meta", "shard_0", "shard_1", "shard_idle"}
			shards := make(map[string]journal.Log, len(shardIDs))
			for _, id := range shardIDs {
				s, err := cl.shard(id)
				if err != nil {
					t.Fatalf("Shard(%q): %v", id, err)
				}
				shards[id] = s
			}

			// Idle shard commits 2 entries and checkpoints them early.
			idle := shards["shard_idle"]
			appendCommitted(t, idle, []byte("idle-1"), []byte("idle-2"))
			if err := idle.Checkpointed(2); err != nil {
				t.Fatalf("idle.Checkpointed(2): %v", err)
			}

			// Active shards run concurrent appends while rotating segments.
			const perActive = 20
			active := []string{"meta", "shard_0", "shard_1"}
			w := testworkers.Start(len(active), func(idx int) error {
				id := active[idx]
				s := shards[id]
				var last logentry.Ticket
				for i := 1; i <= perActive; i++ {
					res, err := s.Append(t.Context(), fmt.Appendf(nil, "%s-%d", id, i))
					if err != nil {
						return err
					}
					var ticket logentry.Ticket
					switch v := res.(type) {
					case logentry.Accepted:
						ticket = v.Ticket
					case logentry.Full:
						return fmt.Errorf("shard %s Append returned Full; expected Accepted", id)
					default:
						return fmt.Errorf("shard %s Append returned unexpected result %T", id, res)
					}
					if int(ticket.LSN()) != i {
						return fmt.Errorf("shard %s got LSN %d, want %d", id, ticket.LSN(), i)
					}
					last = ticket
				}
				return s.WaitCommitted(t.Context(), last)
			})
			if err := w.Wait(); err != nil {
				t.Fatal(err)
			}

			// Checkpoint two active shards up to 10, leaving shard_1 at 20.
			if err := shards["meta"].Checkpointed(10); err != nil {
				t.Fatal(err)
			}
			if err := shards["shard_0"].Checkpointed(10); err != nil {
				t.Fatal(err)
			}
			if err := shards["shard_1"].Checkpointed(perActive); err != nil {
				t.Fatal(err)
			}

			// Verify each shard replays independently from its checkpoint.
			for _, id := range []string{"meta", "shard_0"} {
				r := newRecorder(t, shards[id], 10)
				if err := journaltest.RunTo(t.Context(), shards[id], r, perActive); err != nil {
					t.Fatalf("RunTo(%s): %v", id, err)
				}
				var want []event
				for i := 11; i <= perActive; i++ {
					want = append(want, applied(logentry.LSN(i), fmt.Appendf(nil, "%s-%d", id, i)))
				}
				r.checkEvents(t, want)
			}

			if !kind.durable {
				closeCL(cl)
				return
			}
			if err := cl.close(); err != nil {
				t.Fatalf("CommitLog.Close: %v", err)
			}

			// Reopen and verify idle shard recovered committed=2, checkpointed=2,
			// next=3, and AppliedLSN() < 2 fails with ErrDataCorrupted.
			cl = kind.open(t, dir)
			defer closeCL(cl)

			idle2, err := cl.shard("shard_idle")
			if err != nil {
				t.Fatal(err)
			}
			if got := idle2.CommittedLSN(); got != 2 {
				t.Fatalf("idle CommittedLSN after restart = %d, want 2", got)
			}
			if err := journaltest.RunTo(t.Context(), idle2, newRecorder(t, idle2, 1), 2); !errors.Is(err, journal.ErrDataCorrupted) {
				t.Fatalf("idle Run from LSN 1 (< checkpoint 2) = %v, want ErrDataCorrupted", err)
			}
			next := mustAppend(t, idle2, []byte("idle-3"))
			if next.LSN() != 3 {
				t.Fatalf("idle Append after restart = LSN %d, want 3", next.LSN())
			}
			if err := idle2.WaitCommitted(t.Context(), next); err != nil {
				t.Fatal(err)
			}

			for _, id := range []string{"meta", "shard_0"} {
				s, err := cl.shard(id)
				if err != nil {
					t.Fatal(err)
				}
				r := newRecorder(t, s, 10)
				if err := journaltest.RunTo(t.Context(), s, r, perActive); err != nil {
					t.Fatalf("reopened RunTo(%s): %v", id, err)
				}
			}
		})
	}
}
