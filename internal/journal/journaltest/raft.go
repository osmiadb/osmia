package journaltest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/testkit/sim"
)

// entryKind is the kind of an entry of the Raft log.
type entryKind uint8

const (
	// entryData is an entry that Append received. It has an LSN.
	entryData entryKind = iota + 1
	// entryBarrier is the first entry of the term of a leader. It has no
	// LSN, and the State Machine never gets it.
	entryBarrier
	// entryConfig is a change of the membership. It has no LSN.
	entryConfig
)

// entry is an entry of the Raft log. An entry never changes after its
// leader made it, so replicas share it.
type entry struct {
	term logentry.Term
	kind entryKind
	// lsn is the LSN of a data entry, and the LSN of the last data entry
	// before it for the other kinds.
	lsn     logentry.LSN
	data    []byte
	members []sim.NodeID
}

// termRun says that the data entries from the LSN first on have the term
// term, up to the first LSN of the next run.
type termRun struct {
	first logentry.LSN
	term  logentry.Term
}

// keptSnapshot is a snapshot of the State Machine that a replica keeps, with
// the state of the log at its LSN.
type keptSnapshot struct {
	lsn   logentry.LSN
	index uint64
	term  logentry.Term
	// members is the membership at index.
	members []sim.NodeID
	// runs are the terms of the data entries up to lsn.
	runs  []termRun
	files map[string][]byte
}

// disk is what a replica stores: it stays across a restart.
type disk struct {
	term logentry.Term
	vote sim.NodeID
	// snapIndex is the index of the last entry dropped from the log, and
	// snapTerm, snapLSN, snapMembers, and snapRuns its term, its LSN, the
	// membership at it, and the terms of the data entries up to it.
	snapIndex   uint64
	snapTerm    logentry.Term
	snapLSN     logentry.LSN
	snapMembers []sim.NodeID
	snapRuns    []termRun
	// log holds the entries after snapIndex.
	log []*entry
	// kept is the snapshot that the replica keeps, or nil.
	kept *keptSnapshot
	// checkpoint is the LSN of the last checkpoint.
	checkpoint logentry.LSN
}

func (d *disk) lastIndex() uint64 { return d.snapIndex + uint64(len(d.log)) }

// at returns the entry at index i, which is after snapIndex.
func (d *disk) at(i uint64) *entry { return d.log[i-d.snapIndex-1] }

// termAt returns the term of the entry at index i, and false when the log
// does not have it.
func (d *disk) termAt(i uint64) (logentry.Term, bool) {
	switch {
	case i == d.snapIndex:
		return d.snapTerm, true
	case i < d.snapIndex || i > d.lastIndex():
		return 0, false
	}
	return d.at(i).term, true
}

// lsnAt returns the LSN at index i, which is snapIndex or after it.
func (d *disk) lsnAt(i uint64) logentry.LSN {
	if i <= d.snapIndex {
		return d.snapLSN
	}
	return d.at(i).lsn
}

func (d *disk) lastLSN() logentry.LSN { return d.lsnAt(d.lastIndex()) }

func (d *disk) lastTerm() logentry.Term {
	t, _ := d.termAt(d.lastIndex())
	return t
}

// indexOf returns the index of the data entry at lsn, which is after
// snapLSN, and false when the log has none.
func (d *disk) indexOf(lsn logentry.LSN) (uint64, bool) {
	k, _ := slices.BinarySearchFunc(d.log, lsn, func(e *entry, lsn logentry.LSN) int { return cmpLSN(e.lsn, lsn) })
	for ; k < len(d.log) && d.log[k].lsn == lsn; k++ {
		if d.log[k].kind == entryData {
			return d.snapIndex + 1 + uint64(k), true
		}
	}
	return 0, false
}

func cmpLSN(a, b logentry.LSN) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// termOf returns the term of the data entry at lsn, and false when the
// replica does not know it.
func (d *disk) termOf(lsn logentry.LSN) (logentry.Term, bool) {
	if lsn <= d.snapLSN {
		return runTerm(d.snapRuns, lsn)
	}
	i, ok := d.indexOf(lsn)
	if !ok {
		return 0, false
	}
	return d.at(i).term, true
}

func runTerm(runs []termRun, lsn logentry.LSN) (logentry.Term, bool) {
	k, _ := slices.BinarySearchFunc(runs, lsn, func(r termRun, lsn logentry.LSN) int { return cmpLSN(r.first, lsn+1) })
	if k == 0 || lsn == 0 {
		return 0, false
	}
	return runs[k-1].term, true
}

// runsTo returns the terms of the data entries up to index i.
func (d *disk) runsTo(i uint64) []termRun {
	runs := slices.Clone(d.snapRuns)
	for j := d.snapIndex + 1; j <= i; j++ {
		if e := d.at(j); e.kind == entryData && (len(runs) == 0 || runs[len(runs)-1].term != e.term) {
			runs = append(runs, termRun{first: e.lsn, term: e.term})
		}
	}
	return runs
}

// membersAt returns the membership at index i, which is snapIndex or after
// it: the last change up to i.
func (d *disk) membersAt(i uint64) []sim.NodeID {
	for j := i; j > d.snapIndex; j-- {
		if e := d.at(j); e.kind == entryConfig {
			return e.members
		}
	}
	return d.snapMembers
}

func (d *disk) members() []sim.NodeID { return d.membersAt(d.lastIndex()) }

// compact drops the entries up to index i from the log.
func (d *disk) compact(i uint64) {
	d.snapRuns = d.runsTo(i)
	d.snapMembers = d.membersAt(i)
	d.snapTerm, _ = d.termAt(i)
	d.snapLSN = d.lsnAt(i)
	d.log = slices.Clone(d.log[i-d.snapIndex:])
	d.snapIndex = i
}

// role is the role of a replica in its term.
type role uint8

const (
	follower role = iota
	candidate
	leader
)

// progress is what a leader knows of another replica.
type progress struct {
	// next is the index of the next entry to send, and match the index of
	// the last entry that the replica has, as far as the leader knows.
	next, match uint64
	// ackRound is the last round of reads that the replica confirmed.
	ackRound uint64
	// heard is the elapsed time of the leader when the replica last
	// answered in its term.
	heard time.Duration
}

// readRequest is a ReadLSN that waits for its round of heartbeats.
type readRequest struct {
	lsn   logentry.LSN
	round uint64
	done  chan struct{}
	err   error
}

// replica is the replica of a group on one node, from a start to its Close.
// It is the journal.Log of the group on the node. Its state is guarded by
// the mu of the Cluster.
type replica struct {
	g           *Group
	c           *Cluster
	id          sim.NodeID
	incarnation int
	d           *disk
	rng         *rand.Rand

	closed bool
	role   role
	// leader is the leader of the term, or 0 when the replica knows none.
	leader sim.NodeID
	commit uint64
	votes  map[sim.NodeID]bool
	// deadline is the elapsed time at which a follower starts an election.
	deadline time.Duration

	// The fields below are the state of a leader.
	progress    map[sim.NodeID]*progress
	leaderSince time.Duration
	// barrier is the index of the first entry of the term.
	barrier  uint64
	ready    bool
	readyLSN logentry.LSN
	// transferTo is the node that the leadership moves to, or 0, and
	// transferEnd the elapsed time at which the transfer gives up.
	transferTo  sim.NodeID
	transferEnd time.Duration
	// round is the last round of heartbeats that the leader sent for reads.
	round uint64
	reads []*readRequest
	// kicked says that a flush of the leader is scheduled.
	kicked bool
	// snapWanted says that the leader needs a snapshot from its State
	// Machine.
	snapWanted bool

	running bool
	// changed is closed, and replaced, at each change of the state that a
	// wait of the Log looks at.
	changed chan struct{}
	state   journal.LeaderState
	// stateChanged is closed, and replaced, at each change of state.
	stateChanged chan struct{}
}

var _ journal.Log = (*replica)(nil)

func newReplica(g *Group, id sim.NodeID, d *disk, incarnation int) *replica {
	r := &replica{
		g:            g,
		c:            g.c,
		id:           id,
		incarnation:  incarnation,
		d:            d,
		rng:          sim.Stream(g.c.cfg.Seed, fmt.Sprintf("journaltest/%s/%d/%d", g.name, id, incarnation)),
		commit:       d.snapIndex,
		changed:      make(chan struct{}),
		stateChanged: make(chan struct{}),
	}
	r.resetDeadline()
	r.state = r.leaderState()
	return r
}

func nodeName(id sim.NodeID) string { return fmt.Sprintf("node%d", id) }

// now returns the elapsed time of the clock of the node.
func (r *replica) now() time.Duration { return r.c.clocks[r.id].Elapsed() }

func (r *replica) resetDeadline() {
	r.deadline = r.now() + electionTimeout + time.Duration(r.rng.Int64N(int64(electionTimeout)))
}

// notify wakes the waits of the Log.
func (r *replica) notify() {
	close(r.changed)
	r.changed = make(chan struct{})
}

func (r *replica) leaderState() journal.LeaderState {
	st := journal.LeaderState{Term: r.d.term}
	switch {
	case r.closed:
	case r.role == leader:
		st.Leading, st.LeaderID = true, nodeName(r.id)
		if r.ready {
			st.Ready, st.ReadyLSN = true, r.readyLSN
		}
	case r.leader != 0:
		st.LeaderID = nodeName(r.leader)
	}
	return st
}

// update tells the waits of the Log that the state changed.
func (r *replica) update() {
	r.notify()
	if st := r.leaderState(); st != r.state || r.closed {
		r.state = st
		close(r.stateChanged)
		r.stateChanged = make(chan struct{})
	}
}

func (r *replica) tracef(format string, args ...any) {
	r.c.tracef("%s/%d "+format, append([]any{r.g.name, r.id}, args...)...)
}

func (r *replica) members() []sim.NodeID { return r.d.members() }

func (r *replica) isMember(id sim.NodeID) bool { return slices.Contains(r.members(), id) }

func (r *replica) quorum() int { return len(r.members())/2 + 1 }

// peers returns the members other than the replica.
func (r *replica) peers() []sim.NodeID {
	var out []sim.NodeID
	for _, id := range r.members() {
		if id != r.id {
			out = append(out, id)
		}
	}
	return out
}

// tick runs the timers of Raft.
func (r *replica) tick() {
	now := r.now()
	if r.role != leader {
		if now >= r.deadline && r.isMember(r.id) {
			r.campaign()
		}
		return
	}
	if r.transferTo != 0 && now >= r.transferEnd {
		r.transferTo = 0
		r.tracef("transfer gives up")
	}
	heard := 1
	for _, id := range r.peers() {
		if pr := r.progress[id]; pr != nil && now-pr.heard < electionTimeout {
			heard++
		}
	}
	if heard < r.quorum() && now-r.leaderSince >= electionTimeout {
		r.tracef("steps down: heard from %d of %d members", heard, len(r.members()))
		r.becomeFollower(r.d.term, 0)
		return
	}
	for _, id := range r.peers() {
		if pr := r.progress[id]; pr != nil && pr.match < r.d.lastIndex() {
			pr.next = pr.match + 1
		}
	}
	r.broadcast()
}

// campaign starts an election in the next term.
func (r *replica) campaign() {
	if !r.isMember(r.id) {
		return
	}
	if r.role == leader {
		r.stepDown(fmt.Errorf("confirm the leadership of %s for a read: it started an election: %w", nodeName(r.id), journal.ErrNotLeader))
	}
	r.d.term++
	r.d.vote = r.id
	r.role, r.leader = candidate, 0
	r.votes = map[sim.NodeID]bool{r.id: true}
	r.resetDeadline()
	r.tracef("campaigns in term %d", r.d.term)
	r.update()
	if len(r.votes) >= r.quorum() {
		r.becomeLeader()
		return
	}
	for _, id := range r.peers() {
		r.c.send(r.g, r.id, id, message{kind: msgVote, term: r.d.term, index: r.d.lastIndex(), logTerm: r.d.lastTerm()})
	}
}

func (r *replica) becomeFollower(term logentry.Term, lead sim.NodeID) {
	wasLeader := r.role == leader
	if term > r.d.term {
		r.d.term, r.d.vote = term, 0
	}
	r.role, r.leader = follower, lead
	if wasLeader {
		r.stepDown(fmt.Errorf("confirm the leadership of %s for a read: it lost the leadership: %w", nodeName(r.id), journal.ErrNotLeader))
	}
	r.resetDeadline()
	r.update()
}

// stepDown drops the state of a leader, and ends each read that waits with
// err.
func (r *replica) stepDown(err error) {
	r.progress, r.ready, r.transferTo, r.snapWanted = nil, false, 0, false
	for _, rq := range r.reads {
		rq.err = err
		close(rq.done)
	}
	r.reads = nil
}

func (r *replica) becomeLeader() {
	term := uint64(r.d.term)
	if other, ok := r.g.leaders[term]; ok && other != r.id {
		r.c.violatef("group %s: nodes %d and %d lead term %d", r.g.name, other, r.id, term)
	}
	r.g.leaders[term] = r.id
	r.role, r.leader = leader, r.id
	r.leaderSince = r.now()
	r.progress = map[sim.NodeID]*progress{}
	for _, id := range r.peers() {
		r.progress[id] = &progress{next: r.d.lastIndex() + 1, heard: r.leaderSince}
	}
	r.round = 0
	r.d.log = append(r.d.log, &entry{term: r.d.term, kind: entryBarrier, lsn: r.d.lastLSN()})
	r.barrier = r.d.lastIndex()
	r.ready = false
	if r.c.cfg.Defects.EarlyReady {
		r.ready, r.readyLSN = true, r.d.lsnAt(r.commit)
	}
	r.tracef("leads term %d from index %d", r.d.term, r.barrier)
	r.update()
	r.maybeCommit()
	r.broadcast()
}

// transfer starts a transfer of the leadership to node.
func (r *replica) transfer(node sim.NodeID) error {
	if node == r.id || !r.isMember(node) {
		return fmt.Errorf("transfer the leadership of %s to node %d: the node is not another member", nodeName(r.id), node)
	}
	r.transferTo = node
	r.transferEnd = r.now() + electionTimeout
	if r.progress[node].match == r.d.lastIndex() {
		r.c.send(r.g, r.id, node, message{kind: msgTimeoutNow, term: r.d.term})
	} else {
		r.sendAppend(node)
	}
	return nil
}

func (r *replica) addMember(node sim.NodeID) error {
	for i := r.commit + 1; i <= r.d.lastIndex(); i++ {
		if r.d.at(i).kind == entryConfig {
			return fmt.Errorf("add node %d to the group %q: the change of the membership at index %d is not committed", node, r.g.name, i)
		}
	}
	members := slices.Sorted(slices.Values(append(slices.Clone(r.members()), node)))
	r.d.log = append(r.d.log, &entry{term: r.d.term, kind: entryConfig, lsn: r.d.lastLSN(), members: members})
	r.progress[node] = &progress{next: r.d.lastIndex() + 1, heard: r.now()}
	r.kick()
	return nil
}

// kick schedules a flush of the leader.
func (r *replica) kick() {
	if r.kicked {
		return
	}
	r.kicked = true
	r.c.s.After(0, sim.TickActor(r.id), func() {
		r.c.event(func() {
			r.kicked = false
			if !r.closed && r.role == leader {
				r.flush()
			}
		})
	})
}

// flush starts a round of reads when reads wait for one, and sends the
// entries that the other replicas miss.
func (r *replica) flush() {
	if n := len(r.reads); n > 0 && r.reads[n-1].round > r.round {
		r.round++
	}
	r.broadcast()
	r.maybeCommit()
	r.resolveReads()
}

func (r *replica) broadcast() {
	for _, id := range r.peers() {
		r.sendAppend(id)
	}
}

// sendAppend sends the entries from the next index of node, or a snapshot
// when the log no longer has them.
func (r *replica) sendAppend(node sim.NodeID) {
	pr := r.progress[node]
	if pr == nil {
		pr = &progress{next: r.d.lastIndex() + 1, heard: r.now()}
		r.progress[node] = pr
	}
	prev := pr.next - 1
	if prev < r.d.snapIndex {
		r.sendSnapshot(node, pr)
		return
	}
	prevTerm, _ := r.d.termAt(prev)
	last := min(r.d.lastIndex(), prev+maxBatch)
	var ents []*entry
	if last > prev {
		ents = slices.Clone(r.d.log[prev-r.d.snapIndex : last-r.d.snapIndex])
	}
	r.c.send(r.g, r.id, node, message{kind: msgAppend, term: r.d.term, index: prev, logTerm: prevTerm, entries: ents, commit: r.commit, round: r.round})
	pr.next = last + 1
}

// sendSnapshot sends node the snapshot that the leader keeps. When the
// leader keeps none that node can take, it asks its State Machine for one:
// a snapshot at the committed state, whose membership has node once the
// change that adds node commits.
func (r *replica) sendSnapshot(node sim.NodeID, pr *progress) {
	k := r.d.kept
	switch {
	case k == nil || k.index < r.d.snapIndex:
		r.wantSnapshot(node)
		return
	case !slices.Contains(k.members, node) && !r.c.cfg.Defects.StaleMembership:
		if k.index < r.commit && slices.Contains(r.d.membersAt(r.commit), node) {
			r.wantSnapshot(node)
		}
		return
	}
	r.tracef("sends the snapshot at LSN %d to node %d", k.lsn, node)
	r.c.send(r.g, r.id, node, message{kind: msgSnapshot, term: r.d.term, snap: k, round: r.round})
	pr.next = k.index + 1
}

// wantSnapshot asks the Run of the leader for a snapshot of its State
// Machine.
func (r *replica) wantSnapshot(node sim.NodeID) {
	if !r.snapWanted {
		r.snapWanted = true
		r.tracef("wants a snapshot for node %d", node)
		r.notify()
	}
}

// maybeCommit commits the last entry of the term that a quorum has.
func (r *replica) maybeCommit() {
	if r.role != leader {
		return
	}
	for n := r.d.lastIndex(); n > r.commit; n-- {
		if t, _ := r.d.termAt(n); t != r.d.term {
			break
		}
		count := 0
		for _, id := range r.members() {
			if id == r.id || (r.progress[id] != nil && r.progress[id].match >= n) {
				count++
			}
		}
		if count >= r.quorum() {
			r.setCommit(n)
			return
		}
	}
}

// setCommit moves the commit index to n.
func (r *replica) setCommit(n uint64) {
	if n <= r.commit {
		return
	}
	for i := r.commit + 1; i <= n; i++ {
		e := r.d.at(i)
		if e.kind != entryData {
			continue
		}
		if t, ok := r.g.committed[uint64(e.lsn)]; ok && t != uint64(e.term) {
			r.c.violatef("group %s: node %d commits the entry of term %d at LSN %d, and the entry of term %d committed there", r.g.name, r.id, e.term, e.lsn, t)
		}
		r.g.committed[uint64(e.lsn)] = uint64(e.term)
	}
	r.commit = n
	if r.role == leader && !r.ready && n >= r.barrier {
		r.ready, r.readyLSN = true, r.d.at(r.barrier).lsn
		r.tracef("ready at LSN %d", r.readyLSN)
	}
	r.tracef("commits index %d LSN %d", n, r.d.lsnAt(n))
	r.update()
}

// resolveReads ends the reads whose round a quorum confirmed.
func (r *replica) resolveReads() {
	if len(r.reads) == 0 {
		return
	}
	rounds := []uint64{r.round}
	for _, id := range r.peers() {
		if pr := r.progress[id]; pr != nil {
			rounds = append(rounds, pr.ackRound)
		} else {
			rounds = append(rounds, 0)
		}
	}
	slices.Sort(rounds)
	confirmed := rounds[len(rounds)-r.quorum()]
	k := 0
	for ; k < len(r.reads) && r.reads[k].round <= confirmed; k++ {
		close(r.reads[k].done)
	}
	r.reads = slices.Delete(r.reads, 0, k)
}

// messageKind is the kind of a message between replicas.
type messageKind uint8

const (
	msgVote messageKind = iota + 1
	msgVoteResp
	msgAppend
	msgAppendResp
	msgSnapshot
	msgTimeoutNow
)

// message is a message between two replicas of a group.
type message struct {
	kind messageKind
	term logentry.Term
	// index and logTerm are the last entry of a candidate, and the entry
	// before the entries of an append.
	index   uint64
	logTerm logentry.Term
	entries []*entry
	commit  uint64
	snap    *keptSnapshot
	// round is the round of reads of the leader, and the round that an
	// answer confirms.
	round uint64
	// granted is the vote of an answer to a vote, and success whether an
	// append or a snapshot matched. match is the last index that the
	// replica has after a success, and hint the next index to send after a
	// failure.
	granted, success bool
	match, hint      uint64
}

// step handles a message from another replica.
func (r *replica) step(from sim.NodeID, m message) {
	if m.term > r.d.term {
		switch m.kind {
		case msgAppend, msgSnapshot, msgTimeoutNow:
			r.becomeFollower(m.term, from)
		case msgVote, msgVoteResp, msgAppendResp:
			r.becomeFollower(m.term, 0)
		}
	}
	switch m.kind {
	case msgVote:
		r.handleVote(from, m)
	case msgVoteResp:
		if r.role == candidate && m.term == r.d.term && m.granted && r.isMember(from) {
			r.votes[from] = true
			if len(r.votes) >= r.quorum() {
				r.becomeLeader()
			}
		}
	case msgAppend:
		r.handleAppend(from, m)
	case msgSnapshot:
		r.handleSnapshot(from, m)
	case msgAppendResp:
		r.handleAppendResp(from, m)
	case msgTimeoutNow:
		if m.term == r.d.term && r.role != leader {
			r.tracef("gets the leadership from node %d", from)
			r.campaign()
		}
	}
}

func (r *replica) handleVote(from sim.NodeID, m message) {
	granted := false
	if m.term == r.d.term && (r.d.vote == 0 || r.d.vote == from) {
		lt := r.d.lastTerm()
		if m.logTerm > lt || (m.logTerm == lt && m.index >= r.d.lastIndex()) {
			granted = true
			r.d.vote = from
			r.resetDeadline()
		}
	}
	r.c.send(r.g, r.id, from, message{kind: msgVoteResp, term: r.d.term, granted: granted})
}

// accept makes the replica follow the leader from of the term of m. It
// reports false when m is of an earlier term.
func (r *replica) accept(from sim.NodeID, m message) bool {
	if m.term < r.d.term {
		r.c.send(r.g, r.id, from, message{kind: msgAppendResp, term: r.d.term})
		return false
	}
	if r.role == leader {
		r.c.violatef("group %s: node %d leads term %d, and node %d sent it entries of that term", r.g.name, r.id, m.term, from)
		return false
	}
	if r.role != follower || r.leader != from {
		r.becomeFollower(m.term, from)
	}
	r.resetDeadline()
	return true
}

func (r *replica) handleAppend(from sim.NodeID, m message) {
	if !r.accept(from, m) {
		return
	}
	reply := message{kind: msgAppendResp, term: r.d.term, round: m.round}
	prev, ents := m.index, m.entries
	if prev < r.d.snapIndex {
		skip := r.d.snapIndex - prev
		if skip >= uint64(len(ents)) {
			reply.success, reply.match = true, prev+uint64(len(ents))
			r.c.send(r.g, r.id, from, reply)
			return
		}
		ents = ents[skip:]
		prev = r.d.snapIndex
		m.logTerm = r.d.snapTerm
	}
	if t, ok := r.d.termAt(prev); !ok || t != m.logTerm {
		reply.hint = r.commit + 1
		r.c.send(r.g, r.id, from, reply)
		return
	}
	for k, e := range ents {
		i := prev + 1 + uint64(k)
		if i <= r.d.lastIndex() {
			if t, _ := r.d.termAt(i); t == e.term {
				continue
			}
			if i <= r.commit {
				r.c.violatef("group %s: node %d gets an entry of term %d at the committed index %d", r.g.name, r.id, e.term, i)
				return
			}
			r.tracef("drops the entries from index %d", i)
			r.d.log = slices.Clone(r.d.log[:i-r.d.snapIndex-1])
		}
		r.d.log = append(r.d.log, e)
	}
	last := prev + uint64(len(ents))
	r.setCommit(min(m.commit, last))
	r.notify()
	reply.success, reply.match = true, last
	r.c.send(r.g, r.id, from, reply)
}

func (r *replica) handleSnapshot(from sim.NodeID, m message) {
	if !r.accept(from, m) {
		return
	}
	reply := message{kind: msgAppendResp, term: r.d.term, round: m.round}
	k := m.snap
	switch {
	case !slices.Contains(k.members, r.id):
		r.tracef("refuses the snapshot at LSN %d: its membership %v does not have the node", k.lsn, k.members)
		r.c.send(r.g, r.id, from, reply)
		return
	case k.index <= r.commit:
		reply.success, reply.match = true, k.index
		r.c.send(r.g, r.id, from, reply)
		return
	}
	if t, ok := r.d.termAt(k.index); ok && t == k.term {
		r.d.log = slices.Clone(r.d.log[k.index-r.d.snapIndex:])
	} else {
		r.d.log = nil
	}
	r.d.snapIndex, r.d.snapTerm, r.d.snapLSN = k.index, k.term, k.lsn
	r.d.snapMembers, r.d.snapRuns = k.members, k.runs
	r.d.kept = k
	r.commit = k.index
	r.tracef("takes the snapshot at LSN %d from node %d", k.lsn, from)
	r.update()
	reply.success, reply.match = true, k.index
	r.c.send(r.g, r.id, from, reply)
}

func (r *replica) handleAppendResp(from sim.NodeID, m message) {
	if r.role != leader || m.term != r.d.term {
		return
	}
	pr := r.progress[from]
	if pr == nil {
		return
	}
	pr.heard = r.now()
	pr.ackRound = max(pr.ackRound, m.round)
	if m.success {
		pr.match = max(pr.match, m.match)
		pr.next = max(pr.next, pr.match+1)
		r.maybeCommit()
		if r.transferTo == from && pr.match == r.d.lastIndex() {
			r.c.send(r.g, r.id, from, message{kind: msgTimeoutNow, term: r.d.term})
		}
	} else if m.hint > 0 {
		pr.next = max(m.hint, pr.match+1)
		r.sendAppend(from)
	}
	r.resolveReads()
}

// closeLocked closes the replica.
func (r *replica) closeLocked() {
	if r.role == leader {
		r.stepDown(journal.ErrClosed)
	}
	r.role, r.leader = follower, 0
	r.closed = true
	r.update()
}

// fate is what a replica knows of the entry of a ticket.
type fate uint8

const (
	fateOpen fate = iota
	fateCommitted
	fateLost
	fateNone
)

func (r *replica) fate(t logentry.Ticket) fate {
	lsn, term := t.LSN(), t.Term()
	if t.IsZero() || lsn == 0 {
		return fateNone
	}
	if lsn <= r.d.lsnAt(r.commit) {
		if r.c.cfg.Defects.WaitByLSN {
			return fateCommitted
		}
		if got, ok := r.d.termOf(lsn); ok && got == term {
			return fateCommitted
		}
		return fateLost
	}
	if ct, _ := r.d.termAt(r.commit); ct > term {
		return fateLost
	}
	if r.role == leader && r.d.term == term && lsn > r.d.lastLSN() {
		return fateNone
	}
	return fateOpen
}

// Append receives the entry when the replica leads.
func (r *replica) Append(ctx context.Context, data []byte) (logentry.Ticket, error) {
	if err := ctx.Err(); err != nil {
		return logentry.Ticket{}, fmt.Errorf("append an entry: %w", err)
	}
	r.c.mu.Lock()
	defer r.c.mu.Unlock()
	switch {
	case r.closed:
		return logentry.Ticket{}, journal.ErrClosed
	case r.role != leader:
		return logentry.Ticket{}, fmt.Errorf("append an entry on %s: the leader is %q: %w", nodeName(r.id), r.leaderState().LeaderID, journal.ErrNotLeader)
	case r.transferTo != 0:
		return logentry.Ticket{}, fmt.Errorf("append an entry on %s: it moves the leadership to %s: %w", nodeName(r.id), nodeName(r.transferTo), journal.ErrNotLeader)
	}
	e := &entry{term: r.d.term, kind: entryData, lsn: r.d.lastLSN() + 1, data: bytes.Clone(data)}
	r.d.log = append(r.d.log, e)
	r.maybeCommit()
	r.kick()
	return logentry.NewTicket(e.term, e.lsn), nil
}

// WaitCommitted waits until the replica knows the fate of the entry of
// ticket. Only the leader of the term of ticket waits: another replica that
// does not know the fate returns ErrCommitUnknown at once.
func (r *replica) WaitCommitted(ctx context.Context, ticket logentry.Ticket) error {
	r.c.mu.Lock()
	defer r.c.mu.Unlock()
	for {
		if r.closed {
			return journal.ErrClosed
		}
		switch r.fate(ticket) {
		case fateCommitted:
			return nil
		case fateLost:
			return fmt.Errorf("wait for the commit of the entry at LSN %d of term %d on %s: %w", ticket.LSN(), ticket.Term(), nodeName(r.id), journal.ErrEntryLost)
		case fateNone:
			return fmt.Errorf("wait for the commit of the entry at LSN %d of term %d on %s: no entry has this ticket, and the last entry has LSN %d in term %d", ticket.LSN(), ticket.Term(), nodeName(r.id), r.d.lastLSN(), r.d.term)
		case fateOpen:
		}
		if r.role != leader || r.d.term != ticket.Term() {
			return fmt.Errorf("wait for the commit of the entry at LSN %d of term %d on %s: it does not lead term %d: %w", ticket.LSN(), ticket.Term(), nodeName(r.id), ticket.Term(), journal.ErrCommitUnknown)
		}
		if err := r.waitLocked(ctx); err != nil {
			return fmt.Errorf("wait for the commit of the entry at LSN %d of term %d: %w", ticket.LSN(), ticket.Term(), err)
		}
	}
}

// waitLocked waits for the next change of the replica, or the end of ctx.
// mu is held at the call and at the return.
func (r *replica) waitLocked(ctx context.Context) error {
	ch := r.changed
	r.c.mu.Unlock()
	defer r.c.mu.Lock()
	//detcheck:allow the wait ends at the next change of the replica or at the end of ctx, and either end lets the caller check its state again
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-ch:
		return nil
	}
}

// CommittedLSN returns the LSN of the last committed entry that the replica
// knows.
func (r *replica) CommittedLSN() logentry.LSN {
	r.c.mu.Lock()
	defer r.c.mu.Unlock()
	return r.d.lsnAt(r.commit)
}

// LeaderState returns the state of the leadership of the replica.
func (r *replica) LeaderState() (journal.LeaderState, <-chan struct{}) {
	r.c.mu.Lock()
	defer r.c.mu.Unlock()
	return r.state, r.stateChanged
}

// ReadLSN waits until the leader is ready, and confirms its leadership with
// a round of heartbeats that a quorum answers.
func (r *replica) ReadLSN(ctx context.Context) (logentry.LSN, error) {
	if err := ctx.Err(); err != nil {
		return 0, fmt.Errorf("confirm the leadership for a read: %w", err)
	}
	r.c.mu.Lock()
	defer r.c.mu.Unlock()
	for {
		switch {
		case r.closed:
			return 0, journal.ErrClosed
		case r.role != leader:
			return 0, fmt.Errorf("confirm the leadership of %s for a read: the leader is %q: %w", nodeName(r.id), r.leaderState().LeaderID, journal.ErrNotLeader)
		}
		if r.ready {
			break
		}
		if err := r.waitLocked(ctx); err != nil {
			return 0, fmt.Errorf("confirm the leadership for a read: %w", err)
		}
	}
	lsn := r.d.lsnAt(r.commit)
	if r.c.cfg.Defects.LocalRead {
		return lsn, nil
	}
	rq := &readRequest{lsn: lsn, round: r.round + 1, done: make(chan struct{})}
	r.reads = append(r.reads, rq)
	r.kick()
	r.c.mu.Unlock()
	defer r.c.mu.Lock()
	//detcheck:allow the read waits for its round of heartbeats or for the end of ctx, and either end answers the read
	select {
	case <-ctx.Done():
		return 0, fmt.Errorf("confirm the leadership for a read: %w", ctx.Err())
	case <-rq.done:
	}
	if rq.err != nil {
		return 0, rq.err
	}
	return rq.lsn, nil
}

// errRunning is the error of a second Run while one runs.
var errRunning = errors.New("the log layer passes entries to a state machine already, and passes them to one state machine at a time")

// Run passes the committed entries to sm, and the snapshot that the replica
// keeps when sm is behind the entries of the log.
func (r *replica) Run(ctx context.Context, sm journal.StateMachine) error {
	applied := sm.AppliedLSN()
	r.c.mu.Lock()
	switch {
	case r.closed:
		r.c.mu.Unlock()
		return journal.ErrClosed
	case r.running:
		r.c.mu.Unlock()
		return errRunning
	case applied > r.d.lastLSN():
		last := r.d.lastLSN()
		r.c.mu.Unlock()
		return fmt.Errorf("pass entries to the state machine: the state machine applied up to LSN %d, after the last LSN %d of the log", applied, last)
	}
	r.running = true
	r.c.mu.Unlock()
	defer func() {
		r.c.mu.Lock()
		r.running = false
		r.c.mu.Unlock()
	}()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		r.c.mu.Lock()
		if r.closed {
			r.c.mu.Unlock()
			return journal.ErrClosed
		}
		next := applied + 1
		if next > r.d.lsnAt(r.commit) {
			if r.snapWanted && r.role == leader {
				r.snapWanted = false
				r.c.mu.Unlock()
				if err := r.takeSnapshot(sm); err != nil {
					return err
				}
				continue
			}
			err := r.waitLocked(ctx)
			r.c.mu.Unlock()
			if err != nil {
				return err
			}
			continue
		}
		if next <= r.d.snapLSN {
			k := r.d.kept
			r.c.mu.Unlock()
			lsn, err := r.install(sm, k, applied)
			if err != nil {
				return err
			}
			applied = lsn
			continue
		}
		var batch []entry
		for i, _ := r.d.indexOf(next); i <= r.commit; i++ {
			if e := r.d.at(i); e.kind == entryData {
				batch = append(batch, *e)
			}
		}
		r.c.mu.Unlock()
		for _, e := range batch {
			if err := ctx.Err(); err != nil {
				return err
			}
			if r.c.cfg.Defects.ReplayCovered {
				if k := r.snapshotPast(applied); k != nil {
					if _, err := r.install(sm, k, applied); err != nil {
						return err
					}
				}
			}
			if err := sm.Apply(e.lsn, e.data); err != nil {
				return fmt.Errorf("pass the entry at LSN %d to the state machine: %w", e.lsn, err)
			}
			applied = e.lsn
		}
	}
}

// snapshotPast returns the snapshot that the replica keeps when the log
// dropped the entry after applied, or nil.
func (r *replica) snapshotPast(applied logentry.LSN) *keptSnapshot {
	r.c.mu.Lock()
	defer r.c.mu.Unlock()
	if applied+1 <= r.d.snapLSN {
		return r.d.kept
	}
	return nil
}

// install passes k to sm, whose state is at applied, in place of the entries
// that the log dropped. It returns the LSN of the state of sm after it.
func (r *replica) install(sm journal.StateMachine, k *keptSnapshot, applied logentry.LSN) (logentry.LSN, error) {
	if k == nil || k.lsn <= applied || k.index < r.snapIndex() {
		return 0, diskerr.Corrupted(fmt.Errorf("pass the entry at LSN %d to the state machine: the log layer keeps the entries after LSN %d and no snapshot after LSN %d", applied+1, r.snapLSN(), applied))
	}
	snap := NewSnapshot(k.lsn, k.files)
	err := sm.InstallSnapshot(snap)
	if cerr := snap.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return 0, fmt.Errorf("pass the snapshot at LSN %d to the state machine: %w", k.lsn, err)
	}
	r.c.mu.Lock()
	r.c.deferTracef("%s/%d installs the snapshot at LSN %d", r.g.name, r.id, k.lsn)
	r.c.mu.Unlock()
	return k.lsn, nil
}

func (r *replica) snapIndex() uint64 {
	r.c.mu.Lock()
	defer r.c.mu.Unlock()
	return r.d.snapIndex
}

func (r *replica) snapLSN() logentry.LSN {
	r.c.mu.Lock()
	defer r.c.mu.Unlock()
	return r.d.snapLSN
}

// takeSnapshot asks sm for a snapshot, and keeps it.
func (r *replica) takeSnapshot(sm journal.StateMachine) error {
	snap, err := sm.TakeSnapshot()
	if err != nil {
		return fmt.Errorf("take a snapshot of the state machine to send: %w", err)
	}
	lsn := snap.LSN()
	files, err := ReadSnapshot(snap)
	if cerr := snap.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return fmt.Errorf("take a snapshot of the state machine to send: %w", err)
	}
	r.c.mu.Lock()
	defer r.c.mu.Unlock()
	if r.closed || lsn < r.d.snapLSN || lsn > r.d.lsnAt(r.commit) {
		return nil
	}
	i := r.commit
	for i > r.d.snapIndex && r.d.lsnAt(i) > lsn {
		i--
	}
	t, _ := r.d.termAt(i)
	r.d.kept = &keptSnapshot{lsn: lsn, index: i, term: t, members: slices.Clone(r.d.membersAt(i)), runs: r.d.runsTo(i), files: files}
	r.c.deferTracef("%s/%d keeps a snapshot at LSN %d index %d members %v", r.g.name, r.id, lsn, i, r.d.kept.members)
	if r.role == leader {
		r.kick()
	}
	return nil
}

// Checkpointed drops the entries up to lsn from the log.
func (r *replica) Checkpointed(lsn logentry.LSN) error {
	r.c.mu.Lock()
	defer r.c.mu.Unlock()
	committed := r.d.lsnAt(r.commit)
	switch {
	case r.closed:
		return journal.ErrClosed
	case lsn > committed:
		return fmt.Errorf("drop the entries of the checkpoint at LSN %d: the last committed LSN is %d, and a checkpoint cannot be after it", lsn, committed)
	case lsn <= r.d.checkpoint:
		return nil
	}
	r.d.checkpoint = lsn
	if lsn <= r.d.snapLSN {
		return nil
	}
	i, _ := r.d.indexOf(lsn)
	r.d.compact(i)
	r.tracef("drops the entries up to LSN %d", lsn)
	return nil
}

// Close stops the replica.
func (r *replica) Close() error {
	r.c.mu.Lock()
	defer r.c.mu.Unlock()
	if r.closed {
		return journal.ErrClosed
	}
	r.closeLocked()
	r.tracef("closes")
	return nil
}
