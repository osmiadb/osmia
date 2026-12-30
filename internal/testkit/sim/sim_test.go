package sim_test

import (
	"bytes"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/testkit/sim"
)

// scenario runs three nodes that send messages to each other on a lossy
// net, with clocks that drift, and faults that a Gate decides: cuts of one
// direction of a link, and jumps of a clock. It returns the trace of the
// run.
func scenario(seed uint64, mode sim.Mode) []byte {
	var trace bytes.Buffer
	s := sim.NewScheduler(sim.SchedulerConfig{Seed: seed, Budget: 3000, Mode: mode})
	n := sim.NewPacketNet(s, sim.NetConfig{
		Seed:        seed,
		Latency:     time.Millisecond,
		Jitter:      2 * time.Millisecond,
		MaxInFlight: 8,
		Policy:      sim.Policy{DropPPM: 50_000, ReorderPPM: 100_000},
	})
	g := sim.NewGate(seed, allOn())
	nodes := []sim.NodeID{1, 2, 3}
	clocks := map[sim.NodeID]*sim.NodeClock{}
	for _, id := range nodes {
		clocks[id] = sim.NewNodeClock(s, sim.DrawClock(seed, id, epoch))
		n.Attach(id, func(p sim.Packet) bool {
			fmt.Fprintf(&trace, "%d recv %d->%d %v conn %d wall %d\n", s.Now(), p.From, p.To, p.Payload, p.Conn, clocks[id].WallNow().Time().UnixNano())
			return true
		})
	}
	work := sim.Stream(seed, "test/work")
	for _, id := range nodes {
		count := 0
		var tick func()
		tick = func() {
			count++
			to := nodes[work.IntN(len(nodes))]
			if to != id {
				fmt.Fprintf(&trace, "%d send %d->%d %d %v\n", s.Now(), id, to, count, n.Send(id, to, count))
			}
			if turn, fire := g.Try("cut"); fire {
				to := nodes[work.IntN(len(nodes))]
				n.Cut(id, to, sim.Heal(work.IntN(2)))
				fmt.Fprintf(&trace, "%d %s cut %d->%d\n", s.Now(), turn, id, to)
				s.After(20*time.Millisecond, sim.TickActor(id), func() { n.Heal(id, to) })
			}
			if count < 300 {
				s.After(time.Duration(1+work.IntN(3))*time.Millisecond, sim.TickActor(id), tick)
			}
		}
		s.At(0, sim.TickActor(id), tick)
	}
	var jump func(after time.Duration)
	jump = func(after time.Duration) {
		a, ok := g.NextArrival("jump", after)
		if !ok {
			return
		}
		s.At(a.At, "faults", func() {
			if a.Fire {
				id := nodes[work.IntN(len(nodes))]
				d := time.Duration(work.Int64N(int64(2*time.Hour))) - time.Hour
				clocks[id].Jump(d)
				fmt.Fprintf(&trace, "%d %s jump %d %s\n", s.Now(), a.Turn, id, d)
			}
			if s.Now() < time.Second {
				jump(a.At)
			}
		})
	}
	jump(0)
	steps := s.Run(100_000)
	fmt.Fprintf(&trace, "end %d steps at %d\n", steps, s.Now())
	return trace.Bytes()
}

// TestReplayIsByteIdentical checks that two runs of one seed give the same
// trace, byte for byte, and that other seeds give other traces.
func TestReplayIsByteIdentical(t *testing.T) {
	for _, mode := range []sim.Mode{sim.Uniform, sim.PCT} {
		traces := map[string]uint64{}
		for seed := range uint64(5) {
			a, b := scenario(seed, mode), scenario(seed, mode)
			if !bytes.Equal(a, b) {
				t.Fatalf("%v seed %d: two runs differ", mode, seed)
			}
			if !bytes.Contains(a, []byte(" recv ")) || !bytes.Contains(a, []byte(" cut ")) || !bytes.Contains(a, []byte(" jump ")) {
				t.Fatalf("%v seed %d: the run missed a kind of event:\n%s", mode, seed, a)
			}
			if other, ok := traces[string(a)]; ok {
				t.Fatalf("%v: seeds %d and %d give one trace", mode, other, seed)
			}
			traces[string(a)] = seed
		}
	}
}

// TestDriveRunsBlockingNodes runs two nodes on goroutines of a bubble. Each
// node blocks on its mailbox and on the timers of its clock, and the
// Scheduler wakes it on virtual time.
func TestDriveRunsBlockingNodes(t *testing.T) {
	run := func() (string, time.Duration) {
		var log string
		var end time.Duration
		synctest.Test(t, func(t *testing.T) {
			s := sim.NewScheduler(sim.SchedulerConfig{Seed: 4, Budget: 1000})
			n := sim.NewPacketNet(s, sim.NetConfig{Seed: 4, Latency: time.Millisecond, MaxInFlight: 4})
			boxes := map[sim.NodeID]<-chan sim.Packet{1: n.Mailbox(1, 1), 2: n.Mailbox(2, 1)}
			c1 := sim.NewNodeClock(s, sim.ClockConfig{Epoch: epoch, DriftPPM: 50, Actor: sim.TickActor(1)})
			const rounds = 20
			lines := make(chan string, 2*rounds)
			done := make(chan struct{}, 2)
			go func() { // node 1: waits 5ms on its clock, then pings, and waits for the pong
				for i := range rounds {
					<-c1.NewTimer(5 * time.Millisecond).C()
					n.Send(1, 2, i)
					p := <-boxes[1]
					lines <- fmt.Sprintf("%d pong %v\n", s.Now(), p.Payload)
				}
				done <- struct{}{}
			}()
			go func() { // node 2: answers each ping
				for range rounds {
					p := <-boxes[2]
					lines <- fmt.Sprintf("%d ping %v\n", s.Now(), p.Payload)
					n.Send(2, 1, p.Payload)
				}
				done <- struct{}{}
			}()
			sim.Drive(s, 10_000)
			<-done
			<-done
			close(lines)
			for l := range lines {
				log += l
			}
			end = s.Now()
		})
		return log, end
	}
	log, end := run()
	// Each round waits 5ms of drifted time and two latencies of 1ms.
	if end < 20*7*time.Millisecond-20*time.Microsecond || end > 20*7*time.Millisecond {
		t.Fatalf("the run ended at %s; want about 140ms", end)
	}
	if again, _ := run(); again != log {
		t.Fatalf("two runs differ:\n%s\n%s", log, again)
	}
}

// TestDriveIgnoresGoroutineOrder runs nodes on goroutines of a bubble that
// all set timers of one duration before the first step, so the order in
// which the goroutines run decides the order of the calls. The steps must
// not depend on it.
func TestDriveIgnoresGoroutineOrder(t *testing.T) {
	for _, mode := range []sim.Mode{sim.Uniform, sim.PCT} {
		run := func() string {
			var log string
			synctest.Test(t, func(t *testing.T) {
				s := sim.NewScheduler(sim.SchedulerConfig{Seed: 8, Budget: 100, Mode: mode})
				const nodes, rounds = 8, 5
				lines := make(chan string, nodes*rounds)
				done := make(chan struct{}, nodes)
				for i := range nodes {
					c := sim.NewNodeClock(s, sim.ClockConfig{Epoch: epoch, Actor: sim.TickActor(sim.NodeID(i))})
					go func() {
						for r := range rounds {
							<-c.NewTimer(time.Millisecond).C()
							lines <- fmt.Sprintf("%d node %d round %d\n", s.Now(), i, r)
						}
						done <- struct{}{}
					}()
				}
				sim.Drive(s, 1000)
				for range nodes {
					<-done
				}
				close(lines)
				for l := range lines {
					log += l
				}
			})
			return log
		}
		first := run()
		for range 20 {
			if again := run(); again != first {
				t.Fatalf("%v: two runs differ:\n%s\n%s", mode, first, again)
			}
		}
	}
}
