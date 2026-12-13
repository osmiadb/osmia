package sim

import (
	"fmt"
	"math/rand/v2"
	"sync"
	"time"
)

// GrayFactor is the factor by which a gray link multiplies the latency of
// a message.
const GrayFactor = 20

// Policy is how one direction of a link treats the messages that it
// carries.
type Policy struct {
	// DropPPM is the chance, in parts per million, that the link drops a
	// message.
	DropPPM uint32
	// ReorderPPM is the chance, in parts per million, that a message is
	// late by up to its latency again, so that later messages pass it. The
	// other messages arrive in the order in which they were sent.
	ReorderPPM uint32
	// Gray is whether the link is slow: it multiplies the latency of each
	// message by GrayFactor.
	Gray bool
}

// NetConfig configures a PacketNet.
type NetConfig struct {
	Seed uint64
	// Latency is the least latency of a message, and Jitter the most that
	// is added to it.
	Latency, Jitter time.Duration
	// MaxInFlight is the most messages that one direction of a link
	// carries at a time. It must be positive.
	MaxInFlight int
	// Policy is the policy of each link until SetPolicy changes it.
	Policy Policy
}

// Heal is what a cut link does with its connection when it heals.
type Heal uint8

const (
	// KeepOnHeal keeps the connection: a message sent before the cut that
	// arrives after the heal is delivered.
	KeepOnHeal Heal = iota
	// ResetOnHeal starts a new connection: the link drops each message sent
	// before the heal that arrives after it, and later messages carry the
	// next Conn.
	ResetOnHeal
)

// Packet is a message of a PacketNet.
type Packet struct {
	From, To NodeID
	// Conn is the number of the connection of the link that carried the
	// message. It starts at 0, and grows at each heal with ResetOnHeal.
	Conn    uint64
	Payload any
}

// Sent is what PacketNet.Send did with a message.
type Sent uint8

const (
	// Queued is a message that the link carries. It may still be dropped
	// on its arrival, when the link is cut or reset by then, or the node
	// does not take it.
	Queued Sent = iota
	// DroppedCut is a message that a cut link dropped.
	DroppedCut
	// DroppedPolicy is a message that the policy of the link dropped.
	DroppedPolicy
	// DroppedFull is a message that the link dropped because it carried
	// MaxInFlight messages.
	DroppedFull
)

func (s Sent) String() string {
	switch s {
	case Queued:
		return "queued"
	case DroppedCut:
		return "dropped-cut"
	case DroppedPolicy:
		return "dropped-policy"
	case DroppedFull:
		return "dropped-full"
	}
	return fmt.Sprintf("Sent(%d)", uint8(s))
}

// LinkStats counts the messages of one direction of a link.
type LinkStats struct {
	Sent, Delivered, Dropped uint64
	// InFlight is the number of the messages that the link carries now.
	InFlight int
}

// PacketNet carries messages between nodes on the virtual time of a
// Scheduler. Each direction of a link is its own actor, its own random
// stream, and has its own policy and cut, so a link can be cut in one
// direction only. The methods are safe for concurrent use.
type PacketNet struct {
	s   *Scheduler
	cfg NetConfig

	mu      sync.Mutex
	links   map[[2]NodeID]*link
	deliver map[NodeID]func(Packet) bool
}

type link struct {
	actor  ActorID
	r      *rand.Rand
	policy Policy
	cut    bool
	reset  bool
	conn   uint64
	// fifo is the arrival time of the last message that kept its order.
	fifo  time.Duration
	stats LinkStats
}

// NewPacketNet returns a PacketNet on s. It panics when MaxInFlight is not
// positive, or a latency is negative.
func NewPacketNet(s *Scheduler, cfg NetConfig) *PacketNet {
	if cfg.MaxInFlight <= 0 {
		panic(fmt.Sprintf("sim: the in-flight limit of a link is %d; it must be positive", cfg.MaxInFlight))
	}
	if cfg.Latency < 0 || cfg.Jitter < 0 {
		panic(fmt.Sprintf("sim: the latency is %s and the jitter %s; they must not be negative", cfg.Latency, cfg.Jitter))
	}
	return &PacketNet{s: s, cfg: cfg, links: map[[2]NodeID]*link{}, deliver: map[NodeID]func(Packet) bool{}}
}

// Attach makes deliver take the messages to node. It runs on the goroutine
// of the step of the arrival, and reports whether the node took the
// message. A message to a node without deliver is dropped.
func (n *PacketNet) Attach(node NodeID, deliver func(Packet) bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.deliver[node] = deliver
}

// Mailbox attaches a channel of capacity messages to node, and returns it.
// A message that arrives while the channel is full is dropped.
func (n *PacketNet) Mailbox(node NodeID, capacity int) <-chan Packet {
	c := make(chan Packet, capacity)
	n.Attach(node, func(p Packet) bool {
		select {
		case c <- p:
			return true
		default:
			return false
		}
	})
	return c
}

// Send sends payload from one node to another. Each call draws the same
// numbers from the stream of the link, whatever it does with the message.
func (n *PacketNet) Send(from, to NodeID, payload any) Sent {
	n.mu.Lock()
	defer n.mu.Unlock()
	l := n.linkLocked(from, to)
	drop := hit(l.r, l.policy.DropPPM)
	reorder := hit(l.r, l.policy.ReorderPPM)
	jitter := time.Duration(l.r.Int64N(int64(n.cfg.Jitter) + 1))
	late := uint64(l.r.Uint32())
	l.stats.Sent++
	var sent Sent
	switch {
	case l.cut:
		sent = DroppedCut
	case drop:
		sent = DroppedPolicy
	case l.stats.InFlight >= n.cfg.MaxInFlight:
		sent = DroppedFull
	}
	if sent != Queued {
		l.stats.Dropped++
		return sent
	}
	latency := n.cfg.Latency + jitter
	if l.policy.Gray {
		latency *= GrayFactor
	}
	now := n.s.Now()
	at := now + latency
	if reorder {
		at += time.Duration(mulDiv(uint64(latency), late, 1<<32))
	} else {
		at = max(at, l.fifo)
		l.fifo = at
	}
	l.stats.InFlight++
	p := Packet{From: from, To: to, Conn: l.conn, Payload: payload}
	n.s.At(at, l.actor, func() { n.arrive(l, p) })
	return Queued
}

func (n *PacketNet) arrive(l *link, p Packet) {
	n.mu.Lock()
	l.stats.InFlight--
	deliver := n.deliver[p.To]
	if l.cut || p.Conn != l.conn || deliver == nil {
		l.stats.Dropped++
		n.mu.Unlock()
		return
	}
	n.mu.Unlock()
	took := deliver(p)
	n.mu.Lock()
	defer n.mu.Unlock()
	if took {
		l.stats.Delivered++
	} else {
		l.stats.Dropped++
	}
}

// Cut cuts the link from one node to another: it drops each message sent
// on it, and each message that arrives on it, until Heal. The link in the
// other direction still carries messages. h says what the heal does with
// the connection.
func (n *PacketNet) Cut(from, to NodeID, h Heal) {
	n.mu.Lock()
	defer n.mu.Unlock()
	l := n.linkLocked(from, to)
	l.cut = true
	l.reset = l.reset || h == ResetOnHeal
}

// Heal heals the cut of the link from one node to another.
func (n *PacketNet) Heal(from, to NodeID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	l := n.linkLocked(from, to)
	if !l.cut {
		return
	}
	if l.reset {
		l.conn++
	}
	l.cut, l.reset = false, false
}

// SetPolicy sets the policy of the link from one node to another.
func (n *PacketNet) SetPolicy(from, to NodeID, p Policy) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.linkLocked(from, to).policy = p
}

// Stats returns the counts of the link from one node to another.
func (n *PacketNet) Stats(from, to NodeID) LinkStats {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.linkLocked(from, to).stats
}

func (n *PacketNet) linkLocked(from, to NodeID) *link {
	k := [2]NodeID{from, to}
	l := n.links[k]
	if l == nil {
		l = &link{
			actor:  LinkActor(from, to),
			r:      Stream(n.cfg.Seed, fmt.Sprintf("net/%d->%d", from, to)),
			policy: n.cfg.Policy,
		}
		n.links[k] = l
	}
	return l
}
