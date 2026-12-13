// Package sim holds the parts of a deterministic simulation of several
// nodes in one process. A test builds a simulation from a seed, and the same
// seed gives the same run, byte for byte, on every machine.
//
// The parts are these:
//
//   - Stream derives a random stream from a seed and a label. Each part
//     draws from its own streams, so a change of the draws of one part does
//     not move the draws of another.
//   - SwarmSpec chooses from a seed which classes of faults a run injects,
//     and how often. Gate decides each fault of a class, and gives it a Turn.
//     A test that shrinks a failing run disables one Turn, and the run makes
//     the same draws as before, so the other faults stay where they were.
//   - Scheduler runs events on virtual time, one at a time. Each event
//     belongs to an actor. Among the events whose time came, the Scheduler
//     picks an actor at random (Uniform), or by a random priority of the
//     actor that drops at a few chosen steps (PCT). Virtual time jumps to the
//     next event when no event is due.
//   - PacketNet carries messages between nodes on the Scheduler, with
//     latency, drops, reordering, latency spikes, and cuts of one direction
//     of a link.
//   - NodeClock is the clock of one node. It runs at a drift from the
//     virtual time of the Scheduler, starts at an offset, and a test can
//     jump its wall clock. Its timers wait on the drifted time of the node,
//     not on its wall clock.
//
// All arithmetic on time is in integers, so that no floating-point rounding
// differs between machines.
//
// # Goroutines
//
// The Scheduler runs an event on the goroutine that calls Step. Its methods,
// and the methods of PacketNet and NodeClock, are safe to call from several
// goroutines. Code that blocks, such as a node that waits for a message,
// runs on goroutines of a bubble of testing/synctest, and Drive runs the
// Scheduler there: before each step it waits until every other goroutine of
// the bubble is durably blocked. The goroutines that one step wakes may
// run at the same time, and the run does not depend on which of them
// schedules first: an actor takes its priority from the seed and its name,
// and events of one time run in the order of the names of their actors. So
// the run stays deterministic when the events of one actor, and the draws
// of one fault class of a Gate, come from one goroutine at a time, such as
// the goroutine of the node that owns them. The goroutines wait on the
// timers of a NodeClock and on the channel of PacketNet.Mailbox, which
// run on the time of the Scheduler, and not on the timers of the bubble.
package sim
