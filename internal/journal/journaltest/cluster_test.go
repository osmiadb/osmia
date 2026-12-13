package journaltest_test

import (
	"bytes"
	"context"
	"errors"
	"hash/crc32"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/testkit/sim"
)

// badSnapshot is a snapshot whose list of files gives another checksum than
// the bytes of its file.
type badSnapshot struct{ journal.Snapshot }

func (s badSnapshot) Files() []journal.SnapshotFile {
	files := s.Snapshot.Files()
	files[0].CRC32C++
	return files
}

func TestSnapshotKeepsItsFiles(t *testing.T) {
	files := map[string][]byte{"b": []byte("second"), "a": []byte("first")}
	snap := journaltest.NewSnapshot(7, files)
	files["a"][0] = 'X'
	if snap.LSN() != 7 {
		t.Errorf("LSN = %d, want 7", snap.LSN())
	}
	list := snap.Files()
	if len(list) != 2 || list[0].Path != "a" || list[1].Path != "b" {
		t.Fatalf("Files = %+v, want a and b in order", list)
	}
	if list[0].Size != 5 || list[0].CRC32C != crc32.Checksum([]byte("first"), crc32.MakeTable(crc32.Castagnoli)) {
		t.Errorf("the file a = %+v, want 5 bytes with the checksum of %q", list[0], "first")
	}
	got, err := journaltest.ReadSnapshot(snap)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got["a"], []byte("first")) || !bytes.Equal(got["b"], []byte("second")) {
		t.Errorf("ReadSnapshot = %q, want the bytes that NewSnapshot got", got)
	}
	if _, err := snap.Open("c"); err == nil {
		t.Error("Open of a file that the snapshot does not have succeeded")
	}
	if _, err := journaltest.ReadSnapshot(badSnapshot{snap}); err == nil {
		t.Error("ReadSnapshot of a file with another checksum succeeded")
	}
	r, err := snap.Open("b")
	if err != nil {
		t.Fatal(err)
	}
	if b, _ := io.ReadAll(r); string(b) != "second" {
		t.Errorf("Open(b) reads %q", b)
	}
}

// TestGroupOfOneNode checks that the replica of a group of one node leads,
// commits each entry alone, and confirms reads alone.
func TestGroupOfOneNode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := journaltest.NewCluster(journaltest.ClusterConfig{Seed: 3, Nodes: 1})
		defer c.Close()
		g := c.NewGroup("shard_0")
		id, err := g.WaitLeader(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		l := g.Log(id)
		ticket, err := l.Append(t.Context(), []byte("one"))
		if err != nil {
			t.Fatal(err)
		}
		if err := l.WaitCommitted(t.Context(), ticket); err != nil {
			t.Fatal(err)
		}
		if lsn, err := l.ReadLSN(t.Context()); err != nil || lsn != 1 {
			t.Errorf("ReadLSN = %d, %v, want 1", lsn, err)
		}
		if err := c.Err(); err != nil {
			t.Error(err)
		}
	})
}

// TestTransferMovesTheLeadership checks that a leader refuses entries while
// it hands the leadership to another replica, and that the other replica
// leads after it.
func TestTransferMovesTheLeadership(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := journaltest.NewCluster(journaltest.ClusterConfig{Seed: 5, Nodes: 3})
		defer c.Close()
		g := c.NewGroup("shard_0")
		old, err := g.WaitLeader(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		to := old%3 + 1
		c.Isolate(to)
		if err := g.Transfer(to); err != nil {
			t.Fatal(err)
		}
		if _, err := g.Log(old).Append(t.Context(), []byte("refused")); !errors.Is(err, journal.ErrNotLeader) {
			t.Fatalf("Append during the transfer = %v, want ErrNotLeader", err)
		}
		c.Heal(to)
		if err := c.WaitUntil(t.Context(), func() bool { st, _ := g.Log(to).LeaderState(); return st.Ready }); err != nil {
			t.Fatal(err)
		}
		if st, _ := g.Log(old).LeaderState(); st.Leading {
			t.Errorf("LeaderState of the old leader after the transfer = %+v, want a follower", st)
		}
		if err := g.Transfer(sim.NodeID(9)); err == nil {
			t.Error("Transfer to a node that is not a member succeeded")
		}
		if err := c.Err(); err != nil {
			t.Error(err)
		}
	})
}

// TestWithinEndsOnVirtualTime checks that a context of Within ends after its
// time of the simulation, and not before.
func TestWithinEndsOnVirtualTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := journaltest.NewCluster(journaltest.ClusterConfig{Seed: 1, Nodes: 1})
		defer c.Close()
		start := c.Now()
		ctx, cancel := c.Within(t.Context(), time.Second)
		defer cancel()
		c.Advance(999 * time.Millisecond)
		if ctx.Err() != nil {
			t.Fatalf("the context ended at %s, before its time", c.Now()-start)
		}
		<-ctx.Done()
		if c.Now()-start < time.Second {
			t.Errorf("the context ended at %s, want after 1s", c.Now()-start)
		}
		if cause := context.Cause(ctx); cause == nil || errors.Is(cause, context.Canceled) {
			t.Errorf("the cause of the end = %v, want the end of the virtual time", cause)
		}
	})
}

// TestAddMemberRefusesWithoutAReadyLeader checks the refusals of AddMember.
func TestAddMemberRefusesWithoutAReadyLeader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := journaltest.NewCluster(journaltest.ClusterConfig{Seed: 2, Nodes: 4})
		defer c.Close()
		g := c.NewGroup("shard_0", 1, 2, 3)
		if err := g.AddMember(4); err == nil {
			t.Error("AddMember before an election succeeded")
		}
		if _, err := g.WaitLeader(t.Context()); err != nil {
			t.Fatal(err)
		}
		for _, node := range []sim.NodeID{2, 5} {
			if err := g.AddMember(node); err == nil {
				t.Errorf("AddMember(%d) succeeded, want an error", node)
			}
		}
		if err := g.AddMember(4); err != nil {
			t.Fatal(err)
		}
		if err := g.AddMember(4); err == nil {
			t.Error("a second AddMember(4) succeeded")
		}
		if err := c.WaitUntil(t.Context(), func() bool { return len(g.Info(4).Members) == 4 }); err != nil {
			t.Fatal(err)
		}
	})
}

// readResult is the result of a ReadLSN.
type readResult struct {
	lsn logentry.LSN
	err error
}

// TestCampaignOfALeaderEndsItsLeadership checks that a leader that starts
// an election ends the reads that wait, and its transfer.
func TestCampaignOfALeaderEndsItsLeadership(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := journaltest.NewCluster(journaltest.ClusterConfig{Seed: 4, Nodes: 3})
		defer c.Close()
		g := c.NewGroup("shard_0")
		lead, err := g.WaitLeader(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		c.Isolate(lead)
		// The read waits for its round of heartbeats, which the isolated
		// leader never gets.
		read := make(chan readResult, 1)
		go func() {
			lsn, err := g.Log(lead).ReadLSN(t.Context())
			read <- readResult{lsn, err}
		}()
		c.Advance(time.Millisecond)
		if err := g.Transfer(lead%3 + 1); err != nil {
			t.Fatal(err)
		}
		g.Campaign(lead)
		if r := <-read; !errors.Is(r.err, journal.ErrNotLeader) {
			t.Fatalf("ReadLSN when the leader started an election = %d, %v, want ErrNotLeader", r.lsn, r.err)
		}
		c.Heal(lead)
		g.Campaign(lead)
		if err := c.WaitUntil(t.Context(), func() bool { st, _ := g.Log(lead).LeaderState(); return st.Ready }); err != nil {
			t.Fatal(err)
		}
		if _, err := g.Log(lead).Append(t.Context(), []byte("after")); err != nil {
			t.Errorf("Append on the leader of a new term = %v, want the transfer of the old term to have ended", err)
		}
		if err := c.Err(); err != nil {
			t.Error(err)
		}
	})
}

// TestWaitAfterTheLeadershipEnded checks that a wait that starts after its
// leader lost the leadership reports an unknown fate at once.
func TestWaitAfterTheLeadershipEnded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := journaltest.NewCluster(journaltest.ClusterConfig{Seed: 6, Nodes: 3})
		defer c.Close()
		g := c.NewGroup("shard_0")
		lead, err := g.WaitLeader(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		l := g.Log(lead)
		c.Isolate(lead)
		ticket, err := l.Append(t.Context(), []byte("open"))
		if err != nil {
			t.Fatal(err)
		}
		if err := c.WaitUntil(t.Context(), func() bool { st, _ := l.LeaderState(); return !st.Leading }); err != nil {
			t.Fatal(err)
		}
		start := c.Now()
		ctx, cancel := c.Within(t.Context(), time.Second)
		defer cancel()
		if err := l.WaitCommitted(ctx, ticket); !errors.Is(err, journal.ErrCommitUnknown) {
			t.Errorf("WaitCommitted after the leader stepped down = %v, want ErrCommitUnknown", err)
		}
		if c.Now() != start {
			t.Errorf("WaitCommitted waited %s, want no wait", c.Now()-start)
		}
	})
}

// TestTheLeaderOfTheHighestTermActs checks that Transfer and AddMember act
// on the leader of the highest term, and not on an old leader that a
// partition cut off.
func TestTheLeaderOfTheHighestTermActs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := journaltest.NewCluster(journaltest.ClusterConfig{Seed: 8, Nodes: 4})
		defer c.Close()
		g := c.NewGroup("shard_0", 1, 2, 3)
		if _, err := g.WaitLeader(t.Context()); err != nil {
			t.Fatal(err)
		}
		ready := func(node sim.NodeID) error {
			return c.WaitUntil(t.Context(), func() bool { st, _ := g.Log(node).LeaderState(); return st.Ready })
		}
		g.Campaign(1)
		if err := ready(1); err != nil {
			t.Fatal(err)
		}
		c.Isolate(1)
		g.Campaign(2)
		if err := ready(2); err != nil {
			t.Fatal(err)
		}
		if st, _ := g.Log(1).LeaderState(); !st.Leading {
			t.Fatalf("node 1 stepped down already: %+v; the test needs an old leader", st)
		}
		if err := g.AddMember(4); err != nil {
			t.Fatal(err)
		}
		if err := c.WaitUntil(t.Context(), func() bool { return len(g.Info(2).Members) == 4 }); err != nil {
			t.Fatal(err)
		}
		if m := g.Info(1).Members; len(m) != 3 {
			t.Errorf("the old leader appended the membership %v", m)
		}
		if err := g.Transfer(3); err != nil {
			t.Fatal(err)
		}
		if _, err := g.Log(2).Append(t.Context(), []byte("refused")); !errors.Is(err, journal.ErrNotLeader) {
			t.Errorf("Append on the leader of the highest term during the transfer = %v, want ErrNotLeader", err)
		}
	})
}

// TestCloseEndsAWaitingRead checks that Close ends a read that waits for
// its round of heartbeats with ErrClosed.
func TestCloseEndsAWaitingRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := journaltest.NewCluster(journaltest.ClusterConfig{Seed: 9, Nodes: 3})
		defer c.Close()
		g := c.NewGroup("shard_0")
		lead, err := g.WaitLeader(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		c.Isolate(lead)
		// The read waits for its round of heartbeats, which the isolated
		// leader never gets.
		read := make(chan readResult, 1)
		go func() {
			lsn, err := g.Log(lead).ReadLSN(t.Context())
			read <- readResult{lsn, err}
		}()
		c.Advance(time.Millisecond)
		if err := g.Log(lead).Close(); err != nil {
			t.Fatal(err)
		}
		if r := <-read; !errors.Is(r.err, journal.ErrClosed) {
			t.Errorf("ReadLSN at Close = %d, %v, want ErrClosed", r.lsn, r.err)
		}
	})
}
