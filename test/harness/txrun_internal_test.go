package harness

import (
	"github.com/osmiadb/osmia/internal/opt"
	"path/filepath"
	"testing"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/node"
)

// The state of the run after a stop is the checkpoint of the stop with the
// committed entries after it, as the next start applies them. The leader
// can commit an entry by itself while it stops, as a removal of the expired
// records of the idempotency keys, and the WAL keeps it after the
// checkpoint.
func TestTheStateOfAStopHasTheCommitsAfterItsCheckpoint(t *testing.T) {
	NeedProcesses(t)
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "data")
	stop, err := runServerLife(Context(t), dir, 0, dataDir, opt.None[uint64](), opt.None[ids.DatabaseHistory](), func(addr string) error {
		return sendAll(Context(t), addr, history.EntryGRPC, authIdentity{}, 0, 0, scriptRequests()[:opInsertA+1], &recorder{})
	})
	if err != nil {
		t.Fatal(err)
	}
	if vs := check.CheckStop(stop, nil); len(vs) > 0 {
		t.Fatalf("the server stopped by itself: %v", vs)
	}
	mr, err := readMultiCommits(Context(t), filepath.Join(dataDir, serverWALDir), filepath.Join(dir, removedWALDir), filepath.Join(dir, "readback"))
	if err != nil {
		t.Fatal(err)
	}
	sb := mr.byShard[shardmap.GlobalID]
	last := sb.commits[len(sb.commits)-1]
	checkpoint, err := check.OpenMachine(vfs.OS{}, node.ShardDir(dataDir, shardmap.GlobalID), nil)
	if err != nil {
		t.Fatal(err)
	}
	at := checkpoint.AppliedLSN()
	if err := checkpoint.Close(); err != nil {
		t.Fatal(err)
	}
	if at != last.LSN {
		t.Fatalf("the checkpoint of the stop is at LSN %d, want the last commit at LSN %d", at, last.LSN)
	}

	// A deletion of a record of an idempotency key after the checkpoint.
	e, err := logentry.DecodeEntry(last.LSN, last.Data)
	if err != nil {
		t.Fatal(err)
	}
	tail, err := logentry.EncodeEntry(logentry.Entry{LeaderTime: e.LeaderTime, Mutations: []logentry.Mutation{logentry.TableDelete{Key: []byte("\x05\x00k")}}})
	if err != nil {
		t.Fatal(err)
	}
	sb.commits = append(sb.commits, history.Commit{LSN: last.LSN + 1, Data: tail})
	states, _, err := openStopAll(dataDir, mr.byShard)
	if err != nil {
		t.Fatal(err)
	}
	got := states[shardmap.GlobalID].LSN
	if got != last.LSN+1 {
		t.Errorf("the state of the stop is at LSN %d, want the commit after its checkpoint at LSN %d", got, last.LSN+1)
	}
}
