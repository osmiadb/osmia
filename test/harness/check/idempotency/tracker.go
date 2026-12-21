package idempotency

import (
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

// Tracker owns the idempotency key grouping, marker map, commit-to-operation
// attribution, leader times, renamed bound steps, and cached PurgeIndex for a
// single transaction check run.
//
//exhaustruct:enforce
type Tracker struct {
	idem          checkcore.IdempotencyIndex
	committed     map[int][]logentry.LSN
	commitOp      map[logentry.LSN]int
	multiAssigned map[logentry.LSN]bool
	skipSerial    map[logentry.LSN]bool
	sendsOf       map[logentry.LSN][]int
	lsns          []logentry.LSN
	leaderTime    map[logentry.LSN]time.Time
	boundSteps    map[logentry.LSN][]history.Step
	purges        *checkcore.PurgeIndex
	hist          checkcore.HistoryIndex
}

// NewTracker returns an initialized Tracker sized for numOps operations.
func NewTracker(numOps int) Tracker {
	return Tracker{
		idem: checkcore.IdempotencyIndex{
			Marker:   make([]int64, numOps),
			ByMarker: map[int64]int{},
		},
		committed:     map[int][]logentry.LSN{},
		commitOp:      map[logentry.LSN]int{},
		multiAssigned: map[logentry.LSN]bool{},
		skipSerial:    map[logentry.LSN]bool{},
		sendsOf:       map[logentry.LSN][]int{},
		lsns:          nil,
		leaderTime:    map[logentry.LSN]time.Time{},
		boundSteps:    map[logentry.LSN][]history.Step{},
		purges:        nil,
		hist:          checkcore.HistoryIndex{},
	}
}

func (t *Tracker) ensureMaps() {
	if t.idem.ByMarker == nil {
		t.idem.ByMarker = map[int64]int{}
	}
	if t.committed == nil {
		t.committed = map[int][]logentry.LSN{}
	}
	if t.commitOp == nil {
		t.commitOp = map[logentry.LSN]int{}
	}
	if t.multiAssigned == nil {
		t.multiAssigned = map[logentry.LSN]bool{}
	}
	if t.skipSerial == nil {
		t.skipSerial = map[logentry.LSN]bool{}
	}
	if t.sendsOf == nil {
		t.sendsOf = map[logentry.LSN][]int{}
	}
	if t.leaderTime == nil {
		t.leaderTime = map[logentry.LSN]time.Time{}
	}
	if t.boundSteps == nil {
		t.boundSteps = map[logentry.LSN][]history.Step{}
	}
}

// Index returns the underlying IdempotencyIndex.
func (t *Tracker) Index() *checkcore.IdempotencyIndex {
	t.ensureMaps()
	return &t.idem
}

// HistoryIndex refreshes and returns the read-only HistoryIndex view.
func (t *Tracker) HistoryIndex(ops []history.Op, stmts [][]syntax.Statement, refused map[int]bool, multiShard bool, shardOf map[logentry.LSN]ids.ShardID) *checkcore.HistoryIndex {
	t.hist = checkcore.HistoryIndex{
		Ops:           ops,
		Statements:    stmts,
		Refused:       refused,
		Committed:     t.committed,
		CommitOp:      t.commitOp,
		MultiAssigned: t.multiAssigned,
		SkipSerial:    t.skipSerial,
		SendsOf:       t.sendsOf,
		LSNs:          t.lsns,
		LeaderTime:    t.leaderTime,
		MultiShard:    multiShard,
		ShardOf:       shardOf,
		BoundSteps:    t.boundSteps,
	}
	return &t.hist
}

// BuildPurgeIndex rebuilds the cached PurgeIndex from the current commit map.
func (t *Tracker) BuildPurgeIndex(ops []history.Op, stmts [][]syntax.Statement, refused map[int]bool, multiShard bool, shardOf map[logentry.LSN]ids.ShardID) *checkcore.PurgeIndex {
	t.purges = checkcore.NewPurgeIndex(t.HistoryIndex(ops, stmts, refused, multiShard, shardOf))
	return t.purges
}

// PurgeIndex returns the cached PurgeIndex, building it if nil.
func (t *Tracker) PurgeIndex(ops []history.Op, stmts [][]syntax.Statement, refused map[int]bool, multiShard bool, shardOf map[logentry.LSN]ids.ShardID) *checkcore.PurgeIndex {
	if t.purges == nil {
		t.purges = checkcore.NewPurgeIndex(t.HistoryIndex(ops, stmts, refused, multiShard, shardOf))
	}
	return t.purges
}

// RecordCommit appends lsn to the commit ledger and stores leaderTime when present.
func (t *Tracker) RecordCommit(lsn logentry.LSN, leaderTime opt.Val[time.Time]) {
	t.ensureMaps()
	t.lsns = append(t.lsns, lsn)
	if at, ok := leaderTime.Get(); ok {
		t.leaderTime[lsn] = at
	}
}

// RecordMarkerCommit attributes lsn to representative op i and all sends of its marker.
func (t *Tracker) RecordMarkerCommit(ops []history.Op, lsn logentry.LSN, i int) {
	t.ensureMaps()
	for _, j := range t.idem.Sends(ops, i) {
		t.committed[j] = append(t.committed[j], lsn)
	}
	t.commitOp[lsn] = i
}

// SetSkipSerial marks lsn as excluded from serial replay ordering.
func (t *Tracker) SetSkipSerial(lsn logentry.LSN) {
	t.ensureMaps()
	t.skipSerial[lsn] = true
}

// SkipSerial reports whether lsn is excluded from serial replay ordering.
func (t *Tracker) SkipSerial(lsn logentry.LSN) bool { return t.skipSerial[lsn] }

// SetBoundSteps records renamed steps bound for commit lsn.
func (t *Tracker) SetBoundSteps(lsn logentry.LSN, steps []history.Step) {
	t.ensureMaps()
	t.boundSteps[lsn] = steps
}

// BoundSteps returns a clone of the renamed steps bound for lsn, if any.
func (t *Tracker) BoundSteps(lsn logentry.LSN) ([]history.Step, bool) {
	steps, ok := t.boundSteps[lsn]
	return slices.Clone(steps), ok
}

// CommitOp returns the operation index attributed to commit lsn.
func (t *Tracker) CommitOp(lsn logentry.LSN) (int, bool) {
	i, ok := t.commitOp[lsn]
	return i, ok
}

// SetCommitOp records the operation index attributed to commit lsn.
func (t *Tracker) SetCommitOp(lsn logentry.LSN, opIdx int) {
	t.ensureMaps()
	t.commitOp[lsn] = opIdx
}

// Committed returns a clone of the committed LSNs attributed to operation i.
func (t *Tracker) Committed(i int) []logentry.LSN { return slices.Clone(t.committed[i]) }

// SetCommitted replaces the committed LSN slice for operation i in synthetic tests.
func (t *Tracker) SetCommitted(i int, lsns []logentry.LSN) {
	t.ensureMaps()
	t.committed[i] = lsns
}

// MultiAssigned reports whether commit lsn was uniquely assigned across multi-commit sends.
func (t *Tracker) MultiAssigned(lsn logentry.LSN) bool { return t.multiAssigned[lsn] }

// SetMultiAssigned records unique assignment for commit lsn.
func (t *Tracker) SetMultiAssigned(lsn logentry.LSN) {
	t.ensureMaps()
	t.multiAssigned[lsn] = true
}

// SendsOf returns the candidate sends that may have produced commit lsn.
func (t *Tracker) SendsOf(lsn logentry.LSN) []int { return t.sendsOf[lsn] }

// SetSendsOf records the candidate sends for commit lsn.
func (t *Tracker) SetSendsOf(lsn logentry.LSN, sends []int) {
	t.ensureMaps()
	t.sendsOf[lsn] = sends
}

// LSNs returns the committed LSNs in commit order.
func (t *Tracker) LSNs() []logentry.LSN { return t.lsns }

// LeaderTime returns the recorded leader time of commit lsn.
func (t *Tracker) LeaderTime(lsn logentry.LSN) time.Time { return t.leaderTime[lsn] }

// CheckOutcomes checks the commits of the marker of each batch against its
// outcome. The commit of the marker of a key belongs to one of its sends, so a
// send of a key that failed can have its marker committed by another.
func (t *Tracker) CheckOutcomes(ops []history.Op, findings *checkcore.Findings) {
	reported := map[int]bool{}
	for i, op := range ops {
		if t.idem.Marker[i] == 0 {
			continue
		}
		at, g := t.committed[i], t.idem.Group[i]
		switch {
		case len(at) > 1 && g >= 0:
			if !reported[g] && t.CommittedWithoutReset(t.idem.Groups[g], at) {
				opKey, _ := op.Request.Key().Get()
				opTn, _ := op.Request.Tenant.Get()
				findings.AddViolation("TX-6", "the marker %d of the key %q of the tenant %q is committed %d times, at the LSNs %v", t.idem.Marker[i], opKey, opTn, len(at), at)
			}
			reported[g] = true
		case len(at) > 1:
			findings.AddViolation("TX-2", "the marker %d of operation %d is committed %d times, at the LSNs %v", t.idem.Marker[i], op.ID, len(at), at)
		case op.Outcome == history.Fail && len(at) > 0 && (g < 0 || !t.idem.CanCommit(ops, g)):
			findings.AddViolation("TX-2", "operation %d failed with %s, and its marker %d is committed at LSN %d", op.ID, checkcore.DescribeError(op), t.idem.Marker[i], at[0])
		case op.Outcome == history.OK && len(at) == 0 && checkcore.Replayed(op):
			opKey, _ := op.Request.Key().Get()
			findings.AddViolation("TX-6", "operation %d got the first response of its key %q replayed, and its marker %d is not committed", op.ID, opKey, t.idem.Marker[i])
		case op.Outcome == history.OK && len(at) == 0:
			findings.AddViolation("TX-1", "operation %d succeeded, and its marker %d is not committed", op.ID, t.idem.Marker[i])
		}
	}
}

// CommittedWithoutReset reports whether kg committed more than once without an
// intervening PURGE TENANT or TTL expiry.
func (t *Tracker) CommittedWithoutReset(kg checkcore.KeyGroup, at []logentry.LSN) bool {
	if len(at) <= 1 {
		return false
	}
	for k := range len(at) - 1 {
		if kg.Tenant != "" {
			if purged, ok := t.purges.PurgeAfter(kg.Tenant, at[k]); ok && purged > 0 && purged < at[k+1] {
				continue
			}
		}
		if kg.TTL > 0 && !t.leaderTime[at[k+1]].Before(t.leaderTime[at[k]].Add(kg.TTL)) {
			continue
		}
		return true
	}
	return false
}

// AssignMultiCommitOps matches each committed LSN of a key group that
// committed multiple times across PURGE TENANT calls or TTL expiries to the
// send in the group whose execution window bounds that commit.
func (t *Tracker) AssignMultiCommitOps(ops []history.Op, stmts [][]syntax.Statement, multiShard bool, shardOf map[logentry.LSN]ids.ShardID) {
	t.ensureMaps()
	for _, kg := range t.idem.Groups {
		at := t.committed[kg.Ops[0]]
		if len(at) <= 1 || t.CommittedWithoutReset(kg, at) {
			continue
		}
		var eligible []int
		reqOK := map[int]bool{}
		for _, i := range kg.Ops {
			op := ops[i]
			if checkcore.Replayed(op) || !t.idem.SentMarker(ops, stmts, i) || (op.Outcome != history.OK && op.Outcome != history.Unknown) {
				continue
			}
			eligible = append(eligible, i)
			if op.Outcome == history.OK {
				reqOK[i] = true
			}
		}
		candidates := make([][]int, len(at))
		for k, lsn := range at {
			for _, i := range eligible {
				op := ops[i]
				if k == 0 && hasReplayBefore(ops, kg, op.Invoked) {
					continue
				}
				var before, after logentry.LSN
				for d, dop := range ops {
					if len(t.committed[d]) != 1 || checkcore.Replayed(dop) {
						continue
					}
					if g := t.idem.Group[d]; g >= 0 && t.idem.Executor(ops, stmts, g) != d {
						continue
					} else if g < 0 && dop.Outcome != history.OK {
						continue
					}
					dlsn := t.committed[d][0]
					if multiShard && shardOf[dlsn] != shardOf[lsn] {
						continue
					}
					if dop.Outcome == history.OK && dop.Ended >= 0 && dop.Ended < op.Invoked && dlsn > before {
						before = dlsn
					}
					if op.Outcome == history.OK && op.Ended >= 0 && dop.Invoked > op.Ended && (after == 0 || dlsn < after) {
						after = dlsn
					}
				}
				if lsn > before && (after == 0 || lsn < after) {
					candidates[k] = append(candidates[k], i)
				}
			}
		}
		if len(at) <= 8 {
			if agreed, ok := MatchSends(ops, candidates, reqOK, nil); ok {
				for k, opIdx := range agreed {
					if opIdx >= 0 {
						t.commitOp[at[k]] = opIdx
						t.multiAssigned[at[k]] = true
					}
				}
				if slices.Contains(agreed, -1) {
					for k, lsn := range at {
						t.sendsOf[lsn] = candidates[k]
					}
				}
				continue
			}
		}
		t.assignMultiCommitGreedy(ops, at, candidates)
	}
}

func hasReplayBefore(ops []history.Op, kg checkcore.KeyGroup, invoked int) bool {
	for _, r := range kg.Ops {
		rop := ops[r]
		if checkcore.Replayed(rop) && rop.Ended >= 0 && rop.Ended < invoked {
			return true
		}
	}
	return false
}

// MatchSends matches each commit k of a key, in the commit order, to one of
// the sends candidates[k] of the key that can have made it.
func MatchSends(ops []history.Op, candidates [][]int, reqOK map[int]bool, fits func(k, i int) bool) ([]int, bool) {
	const maxSolutions = 64
	used := map[int]bool{}
	cur := make([]int, len(candidates))
	agreed := make([]int, len(candidates))
	for k := range agreed {
		agreed[k] = -1
	}
	solutions := 0
	var search func(k, okUsed int)
	search = func(k, okUsed int) {
		if solutions >= maxSolutions {
			return
		}
		if k == len(candidates) {
			if okUsed != len(reqOK) {
				return
			}
			for j, opIdx := range cur {
				if solutions == 0 {
					agreed[j] = opIdx
				} else if agreed[j] != opIdx {
					agreed[j] = -1
				}
			}
			solutions++
			return
		}
		for _, i := range candidates[k] {
			if used[i] || fits != nil && !fits(k, i) {
				continue
			}
			ordered := true
			for prev := range k {
				if ops[i].Outcome == history.OK && ops[i].Ended >= 0 && ops[i].Ended < ops[cur[prev]].Invoked {
					ordered = false
					break
				}
			}
			if !ordered {
				continue
			}
			used[i] = true
			cur[k] = i
			addOK := 0
			if reqOK[i] {
				addOK = 1
			}
			search(k+1, okUsed+addOK)
			delete(used, i)
		}
	}
	search(0, 0)
	return agreed, solutions > 0
}

func (t *Tracker) assignMultiCommitGreedy(ops []history.Op, at []logentry.LSN, candidates [][]int) {
	claimed := map[int]bool{}
	for k, lsn := range at {
		if m := candidates[k]; len(m) == 1 && !claimed[m[0]] {
			t.commitOp[lsn] = m[0]
			t.multiAssigned[lsn] = true
			claimed[m[0]] = true
		}
	}
	for k, lsn := range at {
		if t.multiAssigned[lsn] {
			continue
		}
		var rest []int
		for _, i := range candidates[k] {
			if !claimed[i] {
				rest = append(rest, i)
			}
		}
		if len(rest) == 0 {
			continue
		}
		picked := rest[0]
		for _, i := range rest {
			if ops[i].Outcome == history.OK {
				picked = i
				break
			}
		}
		t.commitOp[lsn] = picked
		t.multiAssigned[lsn] = true
		claimed[picked] = true
	}
}

// CommitResults returns the send that made the commit at lsn of the marker of
// operation op, and the results of its statements.
func (t *Tracker) CommitResults(ops []history.Op, stmts [][]syntax.Statement, lsn logentry.LSN, op int) (int, []history.StepResult, bool) {
	switch {
	case t.idem.Group[op] < 0:
		return op, checkcore.Results(ops[op]), true
	case len(t.committed[op]) == 1:
		return op, t.idem.EntryResults(ops, stmts, op), true
	case !t.multiAssigned[lsn]:
		return 0, nil, false
	}
	i := t.commitOp[lsn]
	return i, checkcore.Results(ops[i]), true
}

// CommitterStart returns the index in the history of the start of the send
// that made the commit at lsn of operation i.
func (t *Tracker) CommitterStart(ops []history.Op, stmts [][]syntax.Statement, lsn logentry.LSN, i int) int {
	if t.multiAssigned[lsn] {
		return ops[t.commitOp[lsn]].Invoked
	}
	if sends := t.sendsOf[lsn]; len(sends) > 0 {
		first := ops[sends[0]].Invoked
		for _, j := range sends[1:] {
			first = min(first, ops[j].Invoked)
		}
		return first
	}
	if g := t.idem.Group[i]; g >= 0 && t.idem.Groups[g].RecordCommits == 1 {
		if e := t.idem.Executor(ops, stmts, g); e >= 0 {
			return ops[e].Invoked
		}
	}
	return t.idem.Started(ops, i)
}
