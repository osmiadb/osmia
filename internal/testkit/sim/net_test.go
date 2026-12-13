package sim_test

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/testkit/sim"
)

// arrival is a message that a node took, and the virtual time of its
// arrival.
type arrival struct {
	at time.Duration
	p  sim.Packet
}

// newNet returns a PacketNet on a new Scheduler, with a latency of 10ms and
// no jitter, and records the arrivals at nodes 1 and 2.
func newNet(cfg sim.NetConfig) (*sim.Scheduler, *sim.PacketNet, *[]arrival) {
	s := sim.NewScheduler(sim.SchedulerConfig{Seed: 1, Budget: 100, Mode: sim.Uniform})
	if cfg.Latency == 0 {
		cfg.Latency = 10 * time.Millisecond
	}
	if cfg.MaxInFlight == 0 {
		cfg.MaxInFlight = 100
	}
	n := sim.NewPacketNet(s, cfg)
	var got []arrival
	for _, node := range []sim.NodeID{1, 2} {
		n.Attach(node, func(p sim.Packet) bool {
			got = append(got, arrival{s.Now(), p})
			return true
		})
	}
	return s, n, &got
}

func TestPacketNetCutIsOneWay(t *testing.T) {
	s, n, got := newNet(sim.NetConfig{})
	n.Cut(1, 2, sim.KeepOnHeal)
	if r := n.Send(1, 2, "a"); r != sim.DroppedCut {
		t.Fatalf("a send on the cut direction gave %v; want %v", r, sim.DroppedCut)
	}
	if r := n.Send(2, 1, "b"); r != sim.Queued {
		t.Fatalf("a send on the other direction gave %v; want %v", r, sim.Queued)
	}
	s.Run(10)
	if len(*got) != 1 || (*got)[0].p.Payload != "b" || (*got)[0].at != 10*time.Millisecond {
		t.Fatalf("arrivals %v; want b at 10ms", *got)
	}
	n.Heal(1, 2)
	n.Send(1, 2, "c")
	s.Run(10)
	if len(*got) != 2 || (*got)[1].p.Payload != "c" {
		t.Fatalf("arrivals %v; want c after the heal", *got)
	}
}

// TestPacketNetHeal checks a message sent before a cut that arrives after
// the heal: it arrives on a kept connection, and not on a reset one.
func TestPacketNetHeal(t *testing.T) {
	for _, tc := range []struct {
		h        sim.Heal
		arrives  bool
		nextConn uint64
	}{
		{sim.KeepOnHeal, true, 0},
		{sim.ResetOnHeal, false, 1},
	} {
		s, n, got := newNet(sim.NetConfig{})
		n.Send(1, 2, "old")
		s.At(3*time.Millisecond, "test", func() { n.Cut(1, 2, tc.h) })
		s.At(6*time.Millisecond, "test", func() { n.Heal(1, 2) })
		s.Run(10)
		if arrived := len(*got) == 1; arrived != tc.arrives {
			t.Fatalf("heal %d: the old message arrived %v; want %v", tc.h, arrived, tc.arrives)
		}
		n.Send(1, 2, "new")
		s.Run(10)
		last := (*got)[len(*got)-1]
		if last.p.Payload != "new" || last.p.Conn != tc.nextConn {
			t.Fatalf("heal %d: last arrival %v; want new on connection %d", tc.h, last.p, tc.nextConn)
		}
		if st := n.Stats(1, 2); st.Sent != 2 || st.InFlight != 0 || st.Delivered+st.Dropped != 2 {
			t.Fatalf("heal %d: stats %+v", tc.h, st)
		}
	}
}

func TestPacketNetCutDropsArrivals(t *testing.T) {
	s, n, got := newNet(sim.NetConfig{})
	n.Send(1, 2, "a")
	s.At(5*time.Millisecond, "test", func() { n.Cut(1, 2, sim.KeepOnHeal) })
	s.At(20*time.Millisecond, "test", func() { n.Heal(1, 2) })
	s.Run(10)
	if len(*got) != 0 {
		t.Fatalf("a message arrived on a cut link: %v", *got)
	}
}

func TestPacketNetGray(t *testing.T) {
	s, n, got := newNet(sim.NetConfig{})
	n.SetPolicy(1, 2, sim.Policy{Gray: true})
	n.Send(1, 2, "slow")
	n.Send(2, 1, "fast")
	s.Run(10)
	want := map[any]time.Duration{"fast": 10 * time.Millisecond, "slow": sim.GrayFactor * 10 * time.Millisecond}
	for _, a := range *got {
		if a.at != want[a.p.Payload] {
			t.Errorf("%v arrived at %s; want %s", a.p.Payload, a.at, want[a.p.Payload])
		}
	}
	if len(*got) != 2 {
		t.Fatalf("arrivals %v; want 2", *got)
	}
}

func TestPacketNetBoundsInFlight(t *testing.T) {
	s, n, got := newNet(sim.NetConfig{MaxInFlight: 3})
	var results []sim.Sent
	for i := range 5 {
		results = append(results, n.Send(1, 2, i))
	}
	want := []sim.Sent{sim.Queued, sim.Queued, sim.Queued, sim.DroppedFull, sim.DroppedFull}
	for i := range want {
		if results[i] != want[i] {
			t.Fatalf("sends gave %v; want %v", results, want)
		}
	}
	if st := n.Stats(1, 2); st.InFlight != 3 {
		t.Fatalf("in flight %d; want 3", st.InFlight)
	}
	s.Run(10)
	if r := n.Send(1, 2, 5); r != sim.Queued || len(*got) != 3 {
		t.Fatalf("after the arrivals a send gave %v with %d arrivals; want queued and 3", r, len(*got))
	}
}

func TestPacketNetDropPolicy(t *testing.T) {
	s, n, got := newNet(sim.NetConfig{Policy: sim.Policy{DropPPM: 1_000_000}})
	if r := n.Send(1, 2, "x"); r != sim.DroppedPolicy {
		t.Fatalf("send gave %v; want %v", r, sim.DroppedPolicy)
	}
	s.Run(10)
	if len(*got) != 0 {
		t.Fatalf("a dropped message arrived: %v", *got)
	}
}

// TestPacketNetOrder checks that a link keeps the order of its messages
// under jitter, and reorders them under the reorder policy.
func TestPacketNetOrder(t *testing.T) {
	for _, tc := range []struct {
		reorder uint32
		inOrder bool
	}{{0, true}, {500_000, false}} {
		s, n, got := newNet(sim.NetConfig{Jitter: 10 * time.Millisecond, Policy: sim.Policy{ReorderPPM: tc.reorder}})
		for i := range 50 {
			s.At(time.Duration(i)*time.Millisecond, "test", func() { n.Send(1, 2, i) })
		}
		s.Run(1000)
		if len(*got) != 50 {
			t.Fatalf("reorder %d: %d of 50 arrived", tc.reorder, len(*got))
		}
		inOrder := true
		for i, a := range *got {
			if a.p.Payload != i {
				inOrder = false
			}
		}
		if inOrder != tc.inOrder {
			t.Fatalf("reorder %d: in order %v; want %v", tc.reorder, inOrder, tc.inOrder)
		}
	}
}

func TestPacketNetMailboxDropsWhenFull(t *testing.T) {
	s := sim.NewScheduler(sim.SchedulerConfig{Seed: 1, Budget: 100})
	n := sim.NewPacketNet(s, sim.NetConfig{Latency: time.Millisecond, MaxInFlight: 10})
	box := n.Mailbox(2, 2)
	for i := range 3 {
		n.Send(1, 2, i)
	}
	s.Run(10)
	if len(box) != 2 {
		t.Fatalf("the mailbox holds %d messages; want 2", len(box))
	}
	if st := n.Stats(1, 2); st.Delivered != 2 || st.Dropped != 1 {
		t.Fatalf("stats %+v; want 2 delivered and 1 dropped", st)
	}
}
