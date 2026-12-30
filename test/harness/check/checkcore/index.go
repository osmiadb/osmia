package checkcore

import (
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// KeyGroup is the sends of one idempotency key of one tenant that belong to
// one logical request (marker), in the order of their starts.
type KeyGroup struct {
	Tenant, Key string
	TTL         time.Duration
	Method      string
	// Fingerprint is the idempotency_fingerprint of the BeginTx of the
	// sends of a Transaction, or "".
	Fingerprint string
	Ops         []int
	Marker      int64
	// RecordCommits is the number of the commits of the run that write the
	// record of the key.
	RecordCommits int
}

// IdempotencyIndex holds the Pass-1 idempotency key grouping and marker map.
// Callers treat it as read-only after Pass 1 finishes.
type IdempotencyIndex struct {
	TenantLayout sqlmodel.TenantLayout
	Group        []int
	Groups       []KeyGroup
	Marker       []int64
	ByMarker     map[int64]int
}

// GroupOf returns the key group index for operation i, or (0, false) when
// operation i has no key group.
func (idx *IdempotencyIndex) GroupOf(i int) (int, bool) {
	if i < 0 || i >= len(idx.Group) || idx.Group[i] < 0 {
		return 0, false
	}
	return idx.Group[i], true
}

// MarkerOf returns the marker for operation i, or (0, false) when it has none.
func (idx *IdempotencyIndex) MarkerOf(i int) (int64, bool) {
	if i < 0 || i >= len(idx.Marker) || idx.Marker[i] == 0 {
		return 0, false
	}
	return idx.Marker[i], true
}

// OpOfMarker returns the representative operation index for marker m.
func (idx *IdempotencyIndex) OpOfMarker(m int64) (int, bool) {
	op, ok := idx.ByMarker[m]
	return op, ok
}

// Sends returns the operations whose marker is the marker of operation i:
// the sends of its key group, all resends of a fresh-marker KeyReuseProbe,
// or i alone.
func (idx *IdempotencyIndex) Sends(ops []history.Op, i int) []int {
	if g, ok := idx.GroupOf(i); ok {
		return idx.Groups[g].Ops
	}
	if m, hasMarker := idx.MarkerOf(i); hasMarker {
		if op := ops[i]; op.Request != nil && op.Request.IsKeyReuseProbe() {
			var out []int
			for j, o := range ops {
				if o.Request != nil && o.Request.IsKeyReuseProbe() && o.Request.Tenant == op.Request.Tenant && o.Request.Key() == op.Request.Key() && idx.Marker[j] == m {
					out = append(out, j)
				}
			}
			if len(out) > 0 {
				return out
			}
		}
	}
	return []int{i}
}

// SentMarker reports whether operation i sent the statement that inserts its
// marker or carried its DDL marker key. A Transaction that got the first
// response replayed sent none.
func (idx *IdempotencyIndex) SentMarker(ops []history.Op, stmts [][]syntax.Statement, i int) bool {
	if op := ops[i]; op.Request != nil {
		if key, ok := op.Request.Key().Get(); ok {
			if m, ok := workload.ParseReclaimMarker(key); ok && m == idx.Marker[i] {
				return true
			}
			if !op.Request.Tenant.IsSome() {
				if m, ok := workload.ParseDDLMarker(key); ok && m == idx.Marker[i] {
					return true
				}
			}
		}
	}
	if i >= len(stmts) {
		return false
	}
	for j, s := range ops[i].Request.Steps() {
		if m, ok, err := MarkerOf(stmts[i][j], s.Params); err == nil && ok && m == idx.Marker[i] {
			return true
		}
	}
	return false
}

// Executor returns the send of the group g that ran and committed, or -1
// when the history does not show which one: the one send that succeeded
// without a replay, or else the one send that sent the marker, has no
// replay, and has an unknown outcome.
func (idx *IdempotencyIndex) Executor(ops []history.Op, stmts [][]syntax.Statement, g int) int {
	var ok, unknown []int
	for _, i := range idx.Groups[g].Ops {
		op := ops[i]
		switch {
		case Replayed(op) || !idx.SentMarker(ops, stmts, i):
		case op.Outcome == history.OK:
			ok = append(ok, i)
		case op.Outcome == history.Unknown:
			unknown = append(unknown, i)
		}
	}
	switch {
	case len(ok) == 1:
		return ok[0]
	case len(ok) == 0 && len(unknown) == 1:
		return unknown[0]
	}
	return -1
}

// Representative returns the send of the group g whose statements the
// checks of its commit run: the send that ran and committed, when it is
// known, and otherwise the first send that sent the marker.
func (idx *IdempotencyIndex) Representative(ops []history.Op, stmts [][]syntax.Statement, g int) int {
	if e := idx.Executor(ops, stmts, g); e >= 0 {
		return e
	}
	for _, i := range idx.Groups[g].Ops {
		if idx.SentMarker(ops, stmts, i) {
			return i
		}
	}
	return idx.Groups[g].Ops[0]
}

// CanCommitOp reports whether a send of the marker of operation i (Sends) can
// have committed.
func (idx *IdempotencyIndex) CanCommitOp(ops []history.Op, i int) bool {
	return idx.CanCommitCount(ops, i) > 0
}

// CanCommitCount returns the number of the sends of the marker of operation i
// (Sends) that can have committed: the sends that succeeded without a replay,
// or whose outcome is unknown.
func (idx *IdempotencyIndex) CanCommitCount(ops []history.Op, i int) int {
	n := 0
	for _, j := range idx.Sends(ops, i) {
		op := ops[j]
		if !Replayed(op) && (op.Outcome == history.OK || op.Outcome == history.Unknown) {
			n++
		}
	}
	return n
}

// EntryResults returns the results of the reads of the transaction of the
// commit that operation i checks.
func (idx *IdempotencyIndex) EntryResults(ops []history.Op, stmts [][]syntax.Statement, i int) []history.StepResult {
	g, ok := idx.GroupOf(i)
	if !ok {
		return Results(ops[i])
	}
	if e := idx.Executor(ops, stmts, g); e >= 0 {
		return Results(ops[e])
	}
	for _, j := range idx.Groups[g].Ops {
		if op := ops[j]; Replayed(op) && op.Request.Method() == history.MethodExecuteTx {
			return op.Response.Results
		}
	}
	return nil
}

// Started returns the index in the history of the earliest start of a send
// of the marker of operation i.
func (idx *IdempotencyIndex) Started(ops []history.Op, i int) int {
	first := ops[i].Invoked
	for _, j := range idx.Sends(ops, i) {
		first = min(first, ops[j].Invoked)
	}
	return first
}

// RecordKey returns the key of the record of the idempotency key of
// operation i, or nil for an operation without a key.
func (idx *IdempotencyIndex) RecordKey(ops []history.Op, i int) ([]byte, error) {
	req := ops[i].Request
	key, hasKey := req.Key().Get()
	if !hasKey {
		return nil, nil
	}
	kt := keyspace.NoTenant()
	if tn, ok := req.Tenant.Get(); ok {
		kt = idx.TenantLayout.Keyspace(tn)
	}
	prefix, err := keyspace.IdempotencyKeyPrefix(kt)
	if err != nil {
		return nil, err
	}
	return append(prefix, key...), nil
}

// HistoryIndex holds the Pass-1/2 read-only index over the operations, parsed
// statements, commits, leader times, and shard assignments of a run.
type HistoryIndex struct {
	TenantLayout sqlmodel.TenantLayout
	Ops          []history.Op
	Statements   [][]syntax.Statement
	Refused      map[int]bool
	// Committed holds the LSNs of commits of each operation's marker. Sends
	// sharing an idempotency key share the same marker, so a non-empty entry
	// does not prove that send i itself committed; use Admitted or MadeCommit
	// to test send-level attribution.
	Committed              map[int][]logentry.LSN
	CommitOp               map[logentry.LSN]int
	MultiAssigned          map[logentry.LSN]bool
	SkipSerial             map[logentry.LSN]bool
	SendsOf                map[logentry.LSN][]int
	LSNs                   []logentry.LSN
	LeaderTime             map[logentry.LSN]time.Time
	LeaderStamp            map[logentry.LSN]ids.Stamp
	MultiShard             bool
	ShardOf                map[logentry.LSN]ids.ShardID
	BoundSteps             map[logentry.LSN][]history.Step
	AuthObs                map[int]AuthObservation
	WallClockMovedFromLife opt.Val[int]
	WallClockBackLives     map[int]bool
	ClockPatternLives      map[int]bool
}

// OnShard reports whether lsn belongs to shard (or all commits in single-shard
// runs).
func (h *HistoryIndex) OnShard(lsn logentry.LSN, shard ids.ShardID) bool {
	return !h.MultiShard || h.ShardOf[lsn] == shard
}

// Done returns the operations whose batch succeeded and is committed, in
// the order of their ends.
func (h *HistoryIndex) Done() []int {
	var done []int
	for i, op := range h.Ops {
		if op.Outcome == history.OK && len(h.Committed[i]) == 1 {
			done = append(done, i)
		}
	}
	slices.SortStableFunc(done, func(a, b int) int {
		if h.Ops[a].Ended < h.Ops[b].Ended {
			return -1
		}
		if h.Ops[a].Ended > h.Ops[b].Ended {
			return 1
		}
		return 0
	})
	return done
}

// Window returns the LSNs of the states that operation i can read, from
// lower to upper. lower is the LSN of the latest commit of an operation of
// done that succeeded before operation i started, and last is that
// operation, or -1. done is what h.Done returns.
func (h *HistoryIndex) Window(idem *IdempotencyIndex, i int, done []int) (lower, upper logentry.LSN, last int) {
	last = -1
	for _, d := range done {
		if h.Ops[d].Ended > h.Ops[i].Invoked {
			break
		}
		if at := h.Committed[d][0]; at > lower {
			lower, last = at, d
		}
	}
	return lower, max(h.Upper(idem, i), lower), last
}

// Upper returns the last LSN whose state operation i can read: the LSN
// before the commit of its batch, or the last LSN of a commit whose
// operation started before operation i ended. The commit of a key is the
// commit of only one of its sends.
//
// An operation that ended reads no state at or after the commit of an
// operation that started after its end, so upper stops before the first
// such commit, and the entries that no operation committed after it, such
// as those of the upkeep of the Streams, do not count. In a run on more
// than one shard, the order of the LSNs puts the entries of a Data Shard
// with the catalog version that the shard had, and so an entry of a shard
// that synced a newer version later can come after the commit of another
// shard that it came before. An entry of Meta has no such entry after it
// that came before it, so only a commit on Meta stops upper there.
func (h *HistoryIndex) Upper(idem *IdempotencyIndex, i int) logentry.LSN {
	if at := h.Committed[i]; len(at) == 1 {
		if g, has := idem.GroupOf(i); !has || idem.Executor(h.Ops, h.Statements, g) == i {
			return at[0] - 1
		}
	}
	end := h.Ops[i].Ended
	var upper logentry.LSN
	for _, lsn := range h.LSNs {
		if j, ok := h.CommitOp[lsn]; ok && end >= 0 && idem.Started(h.Ops, j) > end {
			if !h.MultiShard || h.ShardOf[lsn] == shardmap.MetaID {
				break
			}
			continue
		}
		upper = max(upper, lsn)
	}
	return upper
}

// ShardWindow returns the causal LSN window [lower, upper] on shardID for
// operation i.
func (h *HistoryIndex) ShardWindow(idem *IdempotencyIndex, i int, done []int, shardID ids.ShardID) (lower, upper logentry.LSN) {
	for _, d := range done {
		if h.Ops[d].Ended > h.Ops[i].Invoked {
			break
		}
		if at := h.Committed[d][0]; h.ShardOf[at] == shardID && at > lower {
			lower = at
		}
	}
	end := h.Ops[i].Ended
	upper = lower
	for _, lsn := range h.LSNs {
		if h.ShardOf[lsn] != shardID {
			continue
		}
		if j, ok := h.CommitOp[lsn]; ok && end >= 0 && idem.Started(h.Ops, j) > end {
			continue
		}
		upper = max(upper, lsn)
	}
	return lower, max(upper, lower)
}

// CommitStart returns the earliest history index at which the transaction
// that committed lsn can have started, and false when lsn has no history
// operation.
func (h *HistoryIndex) CommitStart(idem *IdempotencyIndex, lsn logentry.LSN) (int, bool) {
	j, ok := h.CommitOp[lsn]
	if !ok {
		return 0, false
	}
	if h.MultiAssigned[lsn] {
		return h.Ops[j].Invoked, true
	}
	return idem.Started(h.Ops, j), true
}

// CommitterStart returns the index in the history of the start of the send
// that made the commit at lsn of operation i.
func (h *HistoryIndex) CommitterStart(idem *IdempotencyIndex, lsn logentry.LSN, i int) int {
	if h.MultiAssigned[lsn] {
		return h.Ops[h.CommitOp[lsn]].Invoked
	}
	if sends := h.SendsOf[lsn]; len(sends) > 0 {
		first := h.Ops[sends[0]].Invoked
		for _, j := range sends[1:] {
			first = min(first, h.Ops[j].Invoked)
		}
		return first
	}
	if g, ok := idem.GroupOf(i); ok && idem.Groups[g].RecordCommits == 1 {
		if e := idem.Executor(h.Ops, h.Statements, g); e >= 0 {
			return h.Ops[e].Invoked
		}
	}
	return idem.Started(h.Ops, i)
}

// CommitEndedBy reports whether commitLSN's operation (or any retried send of
// its key group that maps uniquely to commitLSN) succeeded at or before start.
func (h *HistoryIndex) CommitEndedBy(idem *IdempotencyIndex, commitLSN logentry.LSN, start int) bool {
	gOp, ok := h.CommitOp[commitLSN]
	if !ok {
		return false
	}
	for _, d := range idem.Sends(h.Ops, gOp) {
		if h.Ops[d].Outcome == history.OK && len(h.Committed[d]) == 1 && h.Ops[d].Ended >= 0 && h.Ops[d].Ended <= start {
			return true
		}
	}
	return false
}

// CommitEndedBefore reports whether commitLSN's operation succeeded before
// operation opIdx started.
func (h *HistoryIndex) CommitEndedBefore(idem *IdempotencyIndex, commitLSN logentry.LSN, opIdx int) bool {
	return h.CommitEndedBy(idem, commitLSN, idem.Started(h.Ops, opIdx))
}

// CommitDoneEnd maps each committed LSN to the earliest Ended index of an
// operation in done that returned OK for that commit.
func (h *HistoryIndex) CommitDoneEnd(done []int) map[logentry.LSN]int {
	out := make(map[logentry.LSN]int, len(done))
	for _, d := range done {
		lsn := h.Committed[d][0]
		if prev, ok := out[lsn]; !ok || h.Ops[d].Ended < prev {
			out[lsn] = h.Ops[d].Ended
		}
	}
	return out
}

// Admitted reports whether send i itself executed or committed: true for OK
// outcomes, false for Fail outcomes, and for Unknown outcomes true only when
// Committed[i] is attributed solely to send i.
func (h *HistoryIndex) Admitted(idem *IdempotencyIndex, i int) bool {
	if h == nil || i < 0 || i >= len(h.Ops) {
		return false
	}
	switch h.Ops[i].Outcome {
	case history.OK:
		return true
	case history.Fail:
		return false
	case history.Unknown:
		if len(h.Committed[i]) == 0 {
			return false
		}
		_, made := h.MadeCommit(idem, i)
		return made
	default:
		return false
	}
}

// MadeCommit returns the commit that operation i made, and whether the
// history gives it one.
func (h *HistoryIndex) MadeCommit(idem *IdempotencyIndex, i int) (logentry.LSN, bool) {
	at := h.Committed[i]
	g, hasGroup := idem.GroupOf(i)
	switch {
	case len(at) == 0:
		return 0, false
	case !hasGroup:
		return at[0], len(at) == 1 && len(idem.Sends(h.Ops, i)) == 1
	case len(at) == 1:
		return at[0], idem.Executor(h.Ops, h.Statements, g) == i
	}
	for _, lsn := range at {
		if h.MultiAssigned[lsn] && h.CommitOp[lsn] == i {
			return lsn, true
		}
	}
	return 0, false
}

// PrevLSN returns the committed LSN immediately preceding target in h.LSNs, or
// 0 when target is the first commit.
func (h *HistoryIndex) PrevLSN(target logentry.LSN) logentry.LSN {
	var prev logentry.LSN
	for _, lsn := range h.LSNs {
		if lsn >= target {
			return prev
		}
		prev = lsn
	}
	return prev
}

// LifeOf returns the life of the server whose operation committed lsn.
func (h *HistoryIndex) LifeOf(lsn logentry.LSN) (int, bool) {
	i, ok := h.CommitOp[lsn]
	if !ok {
		return 0, false
	}
	return h.Ops[i].Request.Life, true
}

// LowerOf returns the LSN of the latest commit so far of an operation that
// succeeded before operation i started.
func (h *HistoryIndex) LowerOf(i int) logentry.LSN {
	var lower logentry.LSN
	for d, op := range h.Ops {
		if d == i || op.Outcome != history.OK || op.Ended < 0 || op.Ended > h.Ops[i].Invoked || len(h.Committed[d]) != 1 {
			continue
		}
		lower = max(lower, h.Committed[d][0])
	}
	return lower
}

// Purge is a committed PURGE TENANT: its tenant, the LSN of its commit, and
// the operation of its batch.
type Purge struct {
	Tenant string
	LSN    logentry.LSN
	Op     int
}

// PurgeIndex holds the committed PURGE TENANT statements in LSN order.
type PurgeIndex struct {
	purges []Purge
}

// NewPurgeIndex builds a PurgeIndex from h in LSN order.
func NewPurgeIndex(h *HistoryIndex) *PurgeIndex {
	var out []Purge
	for _, lsn := range h.LSNs {
		i, ok := h.CommitOp[lsn]
		if !ok {
			continue
		}
		op := h.Ops[i]
		if i >= len(h.Statements) {
			continue
		}
		for _, s := range h.Statements[i] {
			if _, ok := s.(*syntax.PurgeTenant); !ok {
				continue
			}
			opTn, _ := op.Request.Tenant.Get()
			if tn, err := BatchPurgedTenant(opTn); err == nil {
				out = append(out, Purge{Tenant: tn, LSN: lsn, Op: i})
			}
		}
	}
	return &PurgeIndex{purges: out}
}

// All returns the committed PURGE TENANT records in LSN order.
func (p *PurgeIndex) All() []Purge {
	if p == nil {
		return nil
	}
	return p.purges
}

// PurgeAfter returns the LSN of the first committed PURGE TENANT of tenant tn
// strictly after lsn, or (0, false) when tn is empty or no such purge committed.
func (p *PurgeIndex) PurgeAfter(tn string, lsn logentry.LSN) (logentry.LSN, bool) {
	if p == nil || tn == "" {
		return 0, false
	}
	for _, pr := range p.purges {
		if pr.Tenant == tn && pr.LSN > lsn {
			return pr.LSN, true
		}
	}
	return 0, false
}
