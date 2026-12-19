package check

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// The checks of the fences of the tenants run on the history and the
// committed entries of a run on a server, as a part of CheckTransactions.
// They follow the fence of each tenant through the keys of the kind
// tenant_fence that the entries write and delete, in the commit order: the
// fence ID, and the SHA-256 digest of the fence_token. A request is a fence
// request when its first statement is FENCE TENANT [REPLACE <expr> | FORCE]
// or its last statement is UNFENCE TENANT [FORCE]. Whether the server
// refuses a request of a tenant with TENANT_FENCED is a function of the
// request and of the fence of its tenant (fenceRefuses):
//
//   - FENCE TENANT passes when the tenant has no fence or has the fence of
//     its fence_token, REPLACE when the tenant has a fence with the fence ID
//     of its expression, and FORCE always.
//   - UNFENCE TENANT passes when the tenant has the fence of its
//     fence_token, and UNFENCE TENANT FORCE when it has an empty fence_token,
//     or the fence_token of the fence.
//   - Any other request passes when the tenant has the fence of its
//     fence_token, or has no fence and the request has no fence_token. A
//     request that the server answers with the first response of its
//     idempotency key passes unless the tenant has the fence of another
//     fence_token.
//
// The checks are:
//
//   - TN-4: the committed entry of a request of a tenant passes on the fence
//     of the tenant before the entry. A request that succeeded with no
//     entry passes on a fence of its tenant at some LSN of its window on the
//     shard of the tenant. No entry delivers an event of a tenant whose
//     fence it reads or sets, no lone settlement or extension of a
//     delivery of such a tenant commits, and the entry that sets a new fence
//     gives back each event of the tenant in delivery with one delivery
//     less, and leaves none in delivery (consumercheck.go). No range of an
//     entry deletes a fence.
//   - TX-2: an entry writes the fence of a tenant only for a fence request
//     of the tenant: FENCE TENANT writes the digest of its fence_token, with
//     a new fence ID unless the fence had that digest, and UNFENCE TENANT
//     deletes the fence. An entry with no marker changes a fence only for
//     such a request of the history that has no marker.
//   - TX-4: a request that failed with TENANT_FENCED fails so on a fence of
//     its tenant at some LSN of its window. A CROSS TENANT request that
//     failed so reads a table, and has a fenced tenant in its window.
//   - TX-3: a CROSS TENANT read that succeeded without EXCLUDING FENCED
//     (FenceCrossSQL) reads no tenant that was fenced through its window,
//     a read with EXCLUDING FENCED (FenceExcludingSQL) returns no row of
//     such a tenant, and returns the rows of each tenant without a fence
//     in its window at some LSN of that window, and a read of
//     system.tenant_fences (FenceViewSQL) returns the fence ID of a fence of
//     each tenant at some LSN of its window, and each tenant that has a fence
//     through its window.
//
// The checks of the leaks of the fence tokens (CheckFenceTokenLeaks) look
// for each fence_token of the history in the committed entries and in the
// state that the server kept (EL-1).

// The reads of the load of the fences whose results the checks compare.
// FenceCrossSQL reads the rows of apTable of every tenant, and
// FenceExcludingSQL those of every tenant without a fence. FenceViewSQL
// reads the fences of every tenant.
const (
	FenceCrossSQL     = "CROSS TENANT SELECT g, id FROM " + workload.ApTable
	FenceExcludingSQL = "CROSS TENANT EXCLUDING FENCED SELECT g, id FROM " + workload.ApTable
	FenceViewSQL      = "CROSS TENANT SELECT tenant_type, tenant, fence_id FROM system.tenant_fences"
)

// fenceWrite is a write or a delete of the key of the fence of a tenant.
type fenceWrite struct {
	key     string
	value   []byte
	deleted bool
}

// fenceAt is the fence of a tenant after the committed entry at lsn, or
// nil for none.
type fenceAt struct {
	lsn   logentry.LSN
	fence *keyspace.TenantFence
}

// fenceChecker holds what the checks of the fences read.
type fenceChecker struct {
	// log holds the fences of each tenant ref after each entry that changed
	// them, in the commit order.
	log map[string][]fenceAt
	// setting holds the tenant refs whose fence the entry that the checks
	// apply sets to another digest.
	setting map[string]bool
	// claimed holds the requests with no marker whose fence change an entry
	// with no marker made, and claimedAt the request of each such entry.
	claimed   map[int]bool
	claimedAt map[logentry.LSN]int
	// apTenants holds the tenants that have a row of apTable in some
	// version of the table, which loadTenants computes when a read first
	// needs them.
	apTenants []string
}

func newFenceChecker() *fenceChecker {
	return &fenceChecker{log: map[string][]fenceAt{}, setting: map[string]bool{}, claimed: map[int]bool{}, claimedAt: map[logentry.LSN]int{}}
}

// fenceOf returns the fence of the tenant ref after the entries up to lsn,
// or nil for none.
func (f *fenceChecker) fenceOf(ref string, lsn logentry.LSN) *keyspace.TenantFence {
	var out *keyspace.TenantFence
	for _, at := range f.log[ref] {
		if at.lsn > lsn {
			break
		}
		out = at.fence
	}
	return out
}

// current returns the fence of the tenant ref after the entries that the
// checks applied so far.
func (f *fenceChecker) current(ref string) *keyspace.TenantFence {
	if f == nil {
		return nil
	}
	log := f.log[ref]
	if len(log) == 0 {
		return nil
	}
	return log[len(log)-1].fence
}

// fenceRef returns the tenant ref of the key of a fence.
func fenceRef(key string) (string, error) {
	tn, err := keyspace.DecodeTenantFenceKey([]byte(key))
	if err != nil {
		return "", err
	}
	id, has := tn.ID()
	if !has {
		return "", fmt.Errorf("the tenant_fence key %x has no tenant", key)
	}
	return sqlmodel.TenantRef(uint64(tn.TypeID()), id), nil
}

// groupRef returns the tenant ref of the tenant tn of the keys, or "" for
// no tenant.
func groupRef(tn keyspace.Tenant) string {
	id, has := tn.ID()
	if !has {
		return ""
	}
	return sqlmodel.TenantRef(uint64(tn.TypeID()), id)
}

// fenceBlocks reports whether the tenant tn takes no delivery in the entry
// that the checks apply: it has a fence before the entry, or the entry sets
// a new one.
func (c *TxChecker) fenceBlocks(tn keyspace.Tenant) bool {
	if c.fences == nil {
		return false
	}
	ref := groupRef(tn)
	return ref != "" && (c.fences.current(ref) != nil || c.fences.setting[ref])
}

// fenceKind is the kind of a fence request.
type fenceKind int

const (
	fenceNone fenceKind = iota
	fenceSet
	fenceReplace
	fenceForce
	fenceUnset
	fenceUnsetForce
)

// fenceRequest is what the checks read of a request for its fence.
type fenceRequest struct {
	kind fenceKind
	// replaceID is the fence ID of the expression of REPLACE, and hasID says
	// that the parameter gives a UUID.
	replaceID [16]byte
	hasID     bool
	// digest is the SHA-256 digest of the fence_token, and token says that
	// the request has one.
	digest [32]byte
	token  bool
}

// fenceRequestOf returns what the checks read of operation i for its
// fence.
func (c *TxChecker) fenceRequestOf(i int) fenceRequest {
	req := c.ops[i].Request
	var out fenceRequest
	if tok, ok := req.FenceToken.Get(); ok {
		out.digest, out.token = sha256.Sum256([]byte(tok)), true
	}
	stmts := c.statements[i]
	if len(stmts) == 0 {
		return out
	}
	if f, ok := stmts[0].(*syntax.FenceTenant); ok {
		switch {
		case f.Replace != nil:
			out.kind = fenceReplace
			if p, ok := f.Replace.(*syntax.Param); ok && len(req.Steps()) > 0 {
				if v, given := sqlmodel.ParamOf(req.Steps()[0].Params, p); given && v.UUID != nil {
					if id, err := parseUUID(*v.UUID); err == nil {
						out.replaceID, out.hasID = id, true
					}
				}
			}
		case f.Force:
			out.kind = fenceForce
		default:
			out.kind = fenceSet
		}
		return out
	}
	if u, ok := stmts[len(stmts)-1].(*syntax.UnfenceTenant); ok {
		out.kind = fenceUnset
		if u.Force {
			out.kind = fenceUnsetForce
		}
	}
	return out
}

// sets reports whether the request sets a fence.
func (r fenceRequest) sets() bool {
	return r.kind == fenceSet || r.kind == fenceReplace || r.kind == fenceForce
}

// unsets reports whether the request removes a fence.
func (r fenceRequest) unsets() bool { return r.kind == fenceUnset || r.kind == fenceUnsetForce }

// fenceRefuses reports whether the server refuses the request r with
// TENANT_FENCED when its tenant has the fence f, or no fence for nil. A
// request that replayed reports whether it replays the first response of
// its idempotency key.
func fenceRefuses(r fenceRequest, f *keyspace.TenantFence, replayed bool) bool {
	mismatch := f != nil && (!r.token || f.TokenDigest != r.digest)
	switch {
	case replayed:
		return mismatch
	case r.kind == fenceSet:
		return mismatch
	case r.kind == fenceReplace:
		return f == nil || !r.hasID || f.FenceID != r.replaceID
	case r.kind == fenceForce:
		return false
	case r.kind == fenceUnsetForce && !r.token:
		return false
	case r.kind == fenceUnset:
		return f == nil || mismatch
	}
	return mismatch || f == nil && r.token
}

// describeFence describes the fence f of a tenant for a message.
func describeFence(f *keyspace.TenantFence) string {
	if f == nil {
		return "no fence"
	}
	return "the fence " + EventIDText(f.FenceID)
}

// beginFences notes the tenants whose fence the entry with the changes ch
// sets to another digest, before the checks of the Consumers read them.
func (c *TxChecker) beginFences(ch *entryChanges) {
	if c.fences == nil {
		c.fences = newFenceChecker()
	}
	clear(c.fences.setting)
	for _, w := range ch.fences {
		if w.deleted {
			continue
		}
		ref, err := fenceRef(w.key)
		if err != nil {
			continue
		}
		v, err := keyspace.DecodeTenantFence(w.value)
		if err != nil {
			continue
		}
		if old := c.fences.current(ref); old == nil || old.TokenDigest != v.TokenDigest {
			c.fences.setting[ref] = true
		}
	}
}

// applyFences checks the committed entry at lsn of operation i, or of no
// request for -1, with the changes ch on the fences, as the comment of the
// checks of the fences says, and notes the fences that it writes.
func (c *TxChecker) applyFences(lsn logentry.LSN, i int, ch *entryChanges) {
	if c.fences == nil {
		c.fences = newFenceChecker()
	}
	clear(c.fences.setting)
	for _, r := range ch.ranges {
		span := keyspace.Span{Start: r.Lower, End: r.Upper}
		for _, ref := range slices.Sorted(maps.Keys(c.fences.log)) {
			key, err := keyspace.TenantFenceKey(sqlmodel.TenantKeyspace(ref))
			if err == nil && c.fences.current(ref) != nil && span.Contains(key) {
				c.add("TN-4", "the committed entry at LSN %d deletes the range %x to %x, which holds the fence of the tenant %q, and only UNFENCE TENANT removes a fence", lsn, r.Lower, r.Upper, ref)
			}
		}
	}
	tn := ""
	var fr fenceRequest
	if i >= 0 {
		tn, _ = c.ops[i].Request.Tenant.Get()
		fr = c.fenceRequestOf(i)
		if tn != "" {
			before := c.fences.current(tn)
			if fenceRefuses(fr, before, false) {
				c.add("TN-4", "the committed entry at LSN %d is of operation %d of the tenant %q, whose fence_token %s, and the tenant has %s before the entry, which refuses it", lsn, c.ops[i].ID, tn, describeToken(fr), describeFence(before))
			} else if before != nil && fr.kind == fenceNone {
				c.findings.RecordScene(SceneFencedWriteWithToken, 1)
			}
		}
	}
	written := map[string]bool{}
	for _, w := range ch.fences {
		ref, err := fenceRef(w.key)
		if err != nil {
			c.add("TX-2", "the committed entry at LSN %d writes the tenant_fence key %x, which does not decode: %v", lsn, w.key, err)
			continue
		}
		written[ref] = true
		old := c.fences.current(ref)
		var next *keyspace.TenantFence
		if !w.deleted {
			v, err := keyspace.DecodeTenantFence(w.value)
			if err != nil {
				c.add("TX-2", "the committed entry at LSN %d writes the fence of the tenant %q with a value that does not decode: %v", lsn, ref, err)
				continue
			}
			next = &v
		}
		if i >= 0 {
			c.checkFenceWrite(lsn, i, tn, fr, ref, old, next)
		} else {
			c.claimFenceWrite(lsn, ref, old, next)
		}
		c.fences.log[ref] = append(c.fences.log[ref], fenceAt{lsn: lsn, fence: next})
	}
	if i < 0 || tn == "" || written[tn] {
		return
	}
	old := c.fences.current(tn)
	switch {
	case fr.sets() && (old == nil || old.TokenDigest != fr.digest):
		c.add("TX-2", "the committed entry at LSN %d of the FENCE TENANT of operation %d writes no fence of the tenant %q, which has %s with another digest", lsn, c.ops[i].ID, tn, describeFence(old))
	case fr.sets():
		c.findings.RecordScene(SceneFenceKept, 1)
	case fr.unsets() && old != nil:
		c.add("TX-2", "the committed entry at LSN %d of the UNFENCE TENANT of operation %d keeps %s of the tenant %q", lsn, c.ops[i].ID, describeFence(old), tn)
	}
}

// describeToken describes the fence_token of the request r for a message.
func describeToken(r fenceRequest) string {
	if !r.token {
		return "is empty"
	}
	return fmt.Sprintf("has the digest %x", r.digest[:4])
}

// checkFenceWrite checks the change of the fence of the tenant ref from old
// to next in the committed entry at lsn of operation i of the tenant tn,
// which is the fence request fr.
func (c *TxChecker) checkFenceWrite(lsn logentry.LSN, i int, tn string, fr fenceRequest, ref string, old, next *keyspace.TenantFence) {
	op := c.ops[i]
	switch {
	case ref != tn:
		c.add("TX-2", "the committed entry at LSN %d of operation %d of the tenant %q changes the fence of the tenant %q", lsn, op.ID, tn, ref)
	case fr.sets() && next == nil:
		c.add("TX-2", "the committed entry at LSN %d of the FENCE TENANT of operation %d deletes the fence of the tenant %q", lsn, op.ID, ref)
	case fr.sets() && next.TokenDigest != fr.digest:
		c.add("TX-2", "the committed entry at LSN %d of the FENCE TENANT of operation %d sets a fence of the tenant %q with another digest than the one of its fence_token", lsn, op.ID, ref)
	case fr.sets() && old != nil && old.TokenDigest == fr.digest && next.FenceID != old.FenceID:
		c.add("TX-2", "the committed entry at LSN %d of the FENCE TENANT of operation %d gives the fence of the tenant %q, which had the digest of its fence_token, the new fence ID %s", lsn, op.ID, ref, EventIDText(next.FenceID))
	case fr.sets() && old != nil && old.TokenDigest != fr.digest && next.FenceID == old.FenceID:
		c.add("TX-2", "the committed entry at LSN %d of the FENCE TENANT of operation %d replaces the fence of the tenant %q with a fence of another digest and the same fence ID %s", lsn, op.ID, ref, EventIDText(next.FenceID))
	case fr.sets():
		switch {
		case old == nil:
			c.findings.RecordScene(SceneFenceSet, 1)
		case fr.kind == fenceReplace:
			c.findings.RecordScene(SceneFenceReplaced, 1)
			if slices.ContainsFunc(c.statements[i], func(s syntax.Statement) bool { _, ok := s.(*syntax.PurgeTenant); return ok }) {
				c.findings.RecordScene(SceneFenceReplacedPurged, 1)
			}
		case fr.kind == fenceForce:
			c.findings.RecordScene(SceneFenceForced, 1)
		}
	case fr.unsets() && next != nil:
		c.add("TX-2", "the committed entry at LSN %d of the UNFENCE TENANT of operation %d writes a fence of the tenant %q", lsn, op.ID, ref)
	case fr.unsets():
		c.findings.RecordScene(SceneUnfenced, 1)
	default:
		c.add("TX-2", "the committed entry at LSN %d of operation %d changes the fence of the tenant %q from %s to %s, and the request neither begins with FENCE TENANT nor ends with UNFENCE TENANT", lsn, op.ID, ref, describeFence(old), describeFence(next))
	}
}

// claimFenceWrite checks the change of the fence of the tenant ref from old
// to next in the committed entry at lsn with no marker: a fence request of
// the tenant with no marker that did not fail made it, and passes on old.
func (c *TxChecker) claimFenceWrite(lsn logentry.LSN, ref string, old, next *keyspace.TenantFence) {
	for j, op := range c.ops {
		opTn, _ := op.Request.Tenant.Get()
		if c.fences.claimed[j] || c.idem.Marker[j] != 0 || opTn != ref || op.Outcome == history.Fail {
			continue
		}
		fr := c.fenceRequestOf(j)
		if fenceRefuses(fr, old, false) {
			continue
		}
		if next == nil && fr.unsets() || next != nil && fr.sets() && next.TokenDigest == fr.digest {
			c.fences.claimed[j], c.fences.claimedAt[lsn] = true, j
			if next == nil && fr.kind == fenceUnsetForce {
				c.findings.RecordScene(SceneUnfenceForced, 1)
			}
			return
		}
	}
	c.add("TX-2", "the committed entry at LSN %d, which has no marker, changes the fence of the tenant %q from %s to %s, and no request of the history without a marker can make the change", lsn, ref, describeFence(old), describeFence(next))
}

// tenantWindow returns the LSNs of the states of the shard of the tenant ref
// that operation i can read, from lower to upper.
func (c *TxChecker) tenantWindow(i int, done []int, ref string) (lower, upper logentry.LSN) {
	if c.multiShard {
		return c.shardWindow(i, done, ids.ShardID(sqlmodel.ShardOfTenant(shardmap.Default(), ref)))
	}
	lower, upper, _ = c.window(i, done)
	return lower, upper
}

// checkFences checks the requests that have no committed entry against the
// fences of their windows, as the comment of the checks of the fences says.
func (c *TxChecker) checkFences() {
	if c.fences == nil {
		c.fences = newFenceChecker()
	}
	if len(c.fences.log) == 0 && !slices.ContainsFunc(c.ops, func(op history.Op) bool { return op.Reason == reasons.TenantFenced.Reason() }) &&
		!slices.ContainsFunc(c.consumes, func(rc history.ConsumeRecord) bool {
			return rc.Settle != nil && rc.Settle.Reason == reasons.TenantFenced.Reason()
		}) {
		return
	}
	for _, rc := range c.consumes {
		if rc.Settle == nil || rc.Settle.Reason != reasons.TenantFenced.Reason() || len(rc.Settle.Actions) != 1 {
			continue
		}
		s := rc.Settle.Actions[0]
		switch {
		case len(c.fences.log[s.Tenant]) == 0:
			c.add("TX-4", "the lone %s of record %d of the Consumers failed with TENANT_FENCED, and the tenant %q of its delivery has no fence in the run", s.Action, rc.Index, s.Tenant)
		case s.Action == history.SettleExtend:
			c.findings.RecordScene(SceneFenceRefusedExtend, 1)
		case s.Action == history.SettleExtendScheduled:
			c.findings.RecordScene(SceneFenceRefusedExtendScheduled, 1)
		default:
			c.findings.RecordScene(SceneFenceRefusedSettle, 1)
		}
	}
	done := c.done()
	for i, op := range c.ops {
		req := op.Request
		tn, hasTn := req.Tenant.Get()
		if op.Cut && hasTn && !req.FenceToken.IsSome() && slices.ContainsFunc(c.fenceWindow(i, done, tn), func(f *keyspace.TenantFence) bool { return f != nil }) {
			c.findings.RecordScene(SceneFenceCutWhileFenced, 1)
		}
		switch {
		case op.Outcome == history.Unknown || len(c.committed[i]) > 0 && !Replayed(op):
		case hasTn:
			c.checkTenantFence(i, done)
		case len(c.statements[i]) == 1 && isCrossTenantQuery(c.statements[i][0]):
			c.checkCrossFence(i, done)
		}
	}
}

// checkTenantFence checks operation i of a tenant, which has no committed
// entry: a success passes on a fence of its window, and a failure with
// TENANT_FENCED fails on one.
func (c *TxChecker) checkTenantFence(i int, done []int) {
	op := c.ops[i]
	tn, _ := op.Request.Tenant.Get()
	fr := c.fenceRequestOf(i)
	fences := c.fenceWindow(i, done, tn)
	replayed := Replayed(op)
	switch {
	case op.Outcome == history.OK:
		if !slices.ContainsFunc(fences, func(f *keyspace.TenantFence) bool { return !fenceRefuses(fr, f, replayed) }) {
			c.add("TN-4", "operation %d of the tenant %q succeeded, whose fence_token %s, and the tenant has %s in its window, which refuses it", op.ID, tn, describeToken(fr), describeFences(fences))
			return
		}
		switch {
		case replayed && slices.ContainsFunc(fences, func(f *keyspace.TenantFence) bool { return f == nil }) && fr.token:
			c.findings.RecordScene(SceneFenceReplayAfterUnfence, 1)
		case fr.token && slices.ContainsFunc(fences, func(f *keyspace.TenantFence) bool { return f != nil }):
			c.findings.RecordScene(SceneFencedReadWithToken, 1)
		}
	case op.Outcome == history.Fail && op.Reason == reasons.TenantFenced.Reason():
		if !slices.ContainsFunc(fences, func(f *keyspace.TenantFence) bool { return fenceRefuses(fr, f, replayed) }) {
			c.add("TX-4", "operation %d of the tenant %q failed with TENANT_FENCED, whose fence_token %s, and the tenant has %s in its window, which does not refuse it", op.ID, tn, describeToken(fr), describeFences(fences))
			return
		}
		txBody, isTx := op.Request.Transaction()
		switch {
		case isTx && txBody.FenceRace.IsSome():
			c.findings.RecordScene(SceneFenceRaceAborted, 1)
		case fr.kind != fenceNone:
		case fr.token:
			c.findings.RecordScene(SceneFenceRefusedStaleToken, 1)
		case op.Request.Method() == history.MethodQuery:
			c.findings.RecordScene(SceneFenceRefusedQuery, 1)
		case op.Request.Method() == history.MethodTransaction:
			c.findings.RecordScene(SceneFenceRefusedTransaction, 1)
		default:
			c.findings.RecordScene(SceneFenceRefusedBatch, 1)
		}
	}
}

// fenceWindow returns the fences of the tenant ref that operation i can
// read: its fence at the LSN of the latest commit on the shard of the
// tenant of an operation that ended before operation i started, or of the
// latest change of the fence by such an operation, and each fence after it,
// up to the first change of the fence by a request that started after
// operation i ended. An entry with no marker that changes a
// fence is of the request that claimFenceWrite found for it.
func (c *TxChecker) fenceWindow(i int, done []int, ref string) []*keyspace.TenantFence {
	lower, _ := c.tenantWindow(i, done, ref)
	out := []*keyspace.TenantFence{c.fences.fenceOf(ref, lower)}
	end := c.ops[i].Ended
	for _, at := range c.fences.log[ref] {
		if at.lsn <= lower {
			continue
		}
		j, ok := c.commitOp[at.lsn]
		if !ok {
			j, ok = c.fences.claimedAt[at.lsn]
		}
		switch {
		case ok && end >= 0 && c.started(j) > end:
			return out
		case ok && c.ops[j].Outcome == history.OK && c.ops[j].Ended >= 0 && c.ops[j].Ended < c.ops[i].Invoked:
			// The change ended before operation i started, so no
			// fence before it is in the window.
			out = []*keyspace.TenantFence{at.fence}
		default:
			out = append(out, at.fence)
		}
	}
	return out
}

// describeFences describes the fences fs of a tenant for a message.
func describeFences(fs []*keyspace.TenantFence) string {
	out := make([]string, len(fs))
	for k, f := range fs {
		out[k] = describeFence(f)
	}
	return strings.Join(out, ", then ")
}

// checkCrossFence checks operation i, a Query with CROSS TENANT, which has
// no committed entry, against the fences of the tenants of the history.
func (c *TxChecker) checkCrossFence(i int, done []int) {
	op := c.ops[i]
	sql := op.Request.Steps()[0].SQL
	// fencedThrough holds the tenants that have a fence at each LSN of the
	// window of the read on their shard, and fencedIn those that have one at
	// some LSN of it.
	var fencedThrough, fencedIn []string
	for _, ref := range slices.Sorted(maps.Keys(c.fences.log)) {
		fences := c.fenceWindow(i, done, ref)
		if !slices.Contains(fences, nil) {
			fencedThrough = append(fencedThrough, ref)
		}
		if slices.ContainsFunc(fences, func(f *keyspace.TenantFence) bool { return f != nil }) {
			fencedIn = append(fencedIn, ref)
		}
	}
	stmt := c.statements[i][0]
	switch {
	case op.Outcome == history.Fail && op.Reason == reasons.TenantFenced.Reason():
		if readsSystemViews(stmt) {
			c.add("TX-4", "the CROSS TENANT Query %q of operation %d, which reads only system views, failed with TENANT_FENCED", sql, op.ID)
			return
		}
		if len(fencedIn) == 0 {
			c.add("TX-4", "the CROSS TENANT Query of operation %d failed with TENANT_FENCED, and no tenant has a fence in its window", op.ID)
			return
		}
		c.findings.RecordScene(SceneFenceRefusedCross, 1)
	case op.Outcome != history.OK:
	case sql == FenceCrossSQL:
		if t := slices.IndexFunc(fencedThrough, isLoadTenant); t >= 0 {
			c.add("TN-4", "the CROSS TENANT read %q of operation %d succeeded, and the tenant %q has a fence through its window", sql, op.ID, fencedThrough[t])
		}
	case isFenceCrossFiltered(stmt):
		if slices.ContainsFunc(fencedThrough, isLoadTenant) {
			c.findings.RecordScene(SceneFenceCrossDisjoint, 1)
		}
	case sql == FenceExcludingSQL:
		c.checkExcludingRead(i, done, fencedThrough)
	case sql == FenceViewSQL:
		c.checkFenceView(i, done, fencedThrough)
	}
}

func isCrossTenantQuery(stmt syntax.Statement) bool {
	q, ok := stmt.(*syntax.Query)
	return ok && q.CrossTenant
}

func isFenceCrossFiltered(stmt syntax.Statement) bool {
	q, ok := stmt.(*syntax.Query)
	if !ok || !q.CrossTenant || q.ExcludingFenced || len(q.Selects) != 1 || q.Selects[0].Where == nil || len(q.OrderBy) != 0 || q.Limit != nil {
		return false
	}
	sel := q.Selects[0]
	if sel.Distinct || sel.From == nil || sel.From.Unnest != nil || len(sel.Items) != 2 {
		return false
	}
	tn, ok := sel.From.First.(*syntax.TableName)
	if !ok || tn.Name.Schema != nil || tn.Name.Name.Name != workload.ApTable {
		return false
	}
	for k, want := range []string{"g", "id"} {
		col, ok := sel.Items[k].Expr.(*syntax.ColumnRef)
		if sel.Items[k].Star || sel.Items[k].Alias != nil || !ok || len(col.Parts) != 1 || col.Parts[0].Name != want {
			return false
		}
	}
	return true
}

// readsSystemViews reports whether every FROM table of stmt names a system
// view: a fence of a tenant does not refuse such a read.
func readsSystemViews(stmt syntax.Statement) bool {
	q, ok := stmt.(*syntax.Query)
	if !ok {
		return false
	}
	read := false
	allSystem := true
	var walkQuery func(*syntax.Query)
	walkQuery = func(q *syntax.Query) {
		for _, cte := range q.With {
			walkQuery(cte.Query)
		}
		for _, sel := range q.Selects {
			if sel.From != nil {
				tn, ok := sel.From.First.(*syntax.TableName)
				if !ok || tn.Name.Schema == nil || tn.Name.Schema.Name != "system" {
					allSystem = false
					return
				}
				read = true
			}
			for _, e := range []syntax.Expr{sel.Where, sel.Having} {
				if e == nil {
					continue
				}
				if err := exprQueries(e, func(sub *syntax.Query) error {
					walkQuery(sub)
					return nil
				}); err != nil {
					allSystem = false
					return
				}
			}
			for _, it := range sel.Items {
				if it.Expr == nil {
					continue
				}
				if err := exprQueries(it.Expr, func(sub *syntax.Query) error {
					walkQuery(sub)
					return nil
				}); err != nil {
					allSystem = false
					return
				}
			}
		}
	}
	walkQuery(q)
	return read && allSystem
}

// isLoadTenant reports whether the tenant ref is a tenant of h_tenant, the
// tenant type of apTable.
func isLoadTenant(ref string) bool { return workload.RefTypeName(ref) == sqlmodel.TenantTypeName }

// checkExcludingRead checks the read FenceExcludingSQL of operation i: it
// returns no row of the tenants of fencedThrough, and the rows of each
// other tenant of h_tenant without a fence in its window at some LSN of
// that window, which are no rows for a tenant that it leaves out.
func (c *TxChecker) checkExcludingRead(i int, done []int, fencedThrough []string) {
	op := c.ops[i]
	res := results(op)
	if len(res) != 1 {
		return
	}
	got := map[string][]string{}
	for _, row := range res[0].Rows {
		if len(row) != 2 || row[0].String == nil {
			c.add("TX-3", "the read %q of operation %d returns the row %v, which has no tenant", FenceExcludingSQL, op.ID, row)
			continue
		}
		got[*row[0].String] = append(got[*row[0].String], history.RowText(row[1:]))
	}
	for _, ref := range fencedThrough {
		if len(got[ref]) > 0 {
			c.add("TN-4", "the read %q of operation %d returns %d rows of the tenant %q, which has a fence through its window", FenceExcludingSQL, op.ID, len(got[ref]), ref)
		}
	}
	skipped := slices.ContainsFunc(fencedThrough, isLoadTenant)
	for _, ref := range slices.Sorted(maps.Keys(got)) {
		if slices.Contains(fencedThrough, ref) {
			continue
		}
		if slices.ContainsFunc(c.fenceWindow(i, done, ref), func(f *keyspace.TenantFence) bool { return f != nil }) {
			continue
		}
		lower, upper := c.tenantWindow(i, done, ref)
		want := slices.Sorted(slices.Values(got[ref]))
		if !c.tenantIDsIn(ref, lower, upper, want) {
			c.add("TX-3", "the read %q of operation %d returns the keys %v of the tenant %q, which the table has at no LSN of its window from %d to %d", FenceExcludingSQL, op.ID, want, ref, lower, upper)
			continue
		}
		if skipped {
			c.findings.RecordScene(SceneFenceExcludingSkipped, 1)
			skipped = false
		}
	}
	for _, ref := range c.loadTenants() {
		if _, ok := got[ref]; ok || slices.ContainsFunc(c.fenceWindow(i, done, ref), func(f *keyspace.TenantFence) bool { return f != nil }) {
			continue
		}
		if lower, upper := c.tenantWindow(i, done, ref); !c.tenantIDsIn(ref, lower, upper, nil) {
			c.add("TX-3", "the read %q of operation %d returns no row of the tenant %q, which has no fence in its window, and the table has rows of it at each LSN of its window from %d to %d", FenceExcludingSQL, op.ID, ref, lower, upper)
		}
	}
}

// loadTenants returns the tenants that have a row of apTable in some
// version of the table, in order.
func (c *TxChecker) loadTenants() []string {
	if c.fences.apTenants != nil {
		return c.fences.apTenants
	}
	set := map[string]bool{}
	for _, v := range c.model.versions[workload.ApTable] {
		if v.table == nil {
			continue
		}
		for _, row := range v.rows {
			if tn, ok := sqlmodel.RowTenant(v.table, row); ok {
				set[tn] = true
			}
		}
	}
	c.fences.apTenants = slices.Sorted(maps.Keys(set))
	if c.fences.apTenants == nil {
		c.fences.apTenants = []string{}
	}
	return c.fences.apTenants
}

// tenantIDsIn reports whether apTable has the keys want of the tenant ref,
// as texts of rows, at some LSN from lower to upper.
func (c *TxChecker) tenantIDsIn(ref string, lower, upper logentry.LSN, want []string) bool {
	lsns := []logentry.LSN{lower}
	for _, v := range c.model.versions[workload.ApTable] {
		if v.lsn > lower && v.lsn <= upper {
			lsns = append(lsns, v.lsn)
		}
	}
	for _, lsn := range lsns {
		v := c.model.version(workload.ApTable, lsn)
		if v == nil || v.table == nil {
			continue
		}
		pos, ok := v.table.ColumnIndexByName("id")
		if !ok {
			return false
		}
		var ids []string
		for _, r := range v.rowsOf(ref) {
			ids = append(ids, history.RowText(r.Values[pos:pos+1]))
		}
		slices.Sort(ids)
		if slices.Equal(ids, want) {
			return true
		}
	}
	return false
}

// checkFenceView checks the read FenceViewSQL of operation i: each row is
// a fence of its tenant at some LSN of the window of the read on its shard,
// and each tenant of fencedThrough has a row.
func (c *TxChecker) checkFenceView(i int, done []int, fencedThrough []string) {
	op := c.ops[i]
	res := results(op)
	if len(res) != 1 {
		return
	}
	seen := map[string]bool{}
	for _, row := range res[0].Rows {
		if len(row) != 3 || row[0].String == nil || row[1].String == nil || row[2].UUID == nil {
			c.add("TX-3", "the read %q of operation %d returns the row %v, which lacks a tenant type, a tenant, or a fence ID", FenceViewSQL, op.ID, row)
			continue
		}
		name := strings.TrimPrefix(*row[0].String, "public.")
		ref := *row[1].String
		if name != sqlmodel.TenantTypeName {
			ref = name + sqlmodel.TenantRefSep + ref
		}
		seen[ref] = true
		id, err := parseUUID(*row[2].UUID)
		fences := c.fenceWindow(i, done, ref)
		if err != nil || !slices.ContainsFunc(fences, func(f *keyspace.TenantFence) bool { return f != nil && f.FenceID == id }) {
			c.add("TX-3", "the read %q of operation %d returns the fence ID %s of the tenant %q, which has %s in its window", FenceViewSQL, op.ID, *row[2].UUID, ref, describeFences(fences))
		}
	}
	for _, ref := range fencedThrough {
		if !seen[ref] {
			c.add("TX-3", "the read %q of operation %d returns no row of the tenant %q, which has a fence through its window", FenceViewSQL, op.ID, ref)
		}
	}
	if len(seen) > 0 {
		c.findings.RecordScene(SceneFenceViewRead, 1)
	}
}

// parseUUID returns the bytes of the UUID in its standard form text.
func parseUUID(text string) ([16]byte, error) {
	var out [16]byte
	hexText := strings.ReplaceAll(text, "-", "")
	if len(hexText) != 32 || len(text) != 36 {
		return out, fmt.Errorf("the text %q is no UUID", text)
	}
	for k := range out {
		var b byte
		if _, err := fmt.Sscanf(hexText[2*k:2*k+2], "%02x", &b); err != nil {
			return out, fmt.Errorf("the text %q is no UUID: %w", text, err)
		}
		out[k] = b
	}
	return out, nil
}

// fenceTokenTexts returns each fence_token of the requests of ops, and the
// 43 characters after its prefix, by the text, with what each is.
func fenceTokenTexts(ops []history.Op) map[string]string {
	out := map[string]string{}
	for _, op := range ops {
		if op.Request == nil {
			continue
		}
		tok, ok := op.Request.FenceToken.Get()
		if !ok {
			continue
		}
		out[tok] = "a fence_token"
		if _, body, ok := strings.Cut(tok, "osmia_fence_"); ok && body != "" {
			out[body] = "the random part of a fence_token"
		}
	}
	return out
}

// CheckFenceTokenLeaks checks EL-1 on the fence tokens of the requests of
// ops: no committed entry of commits and no key or value of the state
// layers holds a fence_token or the random part of one. The DB keeps only
// the SHA-256 digest of a fence_token.
func CheckFenceTokenLeaks(ops []history.Op, commits []history.Commit, layers history.Model) []history.Violation {
	texts := fenceTokenTexts(ops)
	if len(texts) == 0 {
		return nil
	}
	secrets := slices.Sorted(maps.Keys(texts))
	var vs []history.Violation
	for _, cm := range commits {
		for _, s := range secrets {
			if bytes.Contains(cm.Data, []byte(s)) {
				vs = append(vs, history.Violation{Check: history.CheckNameOutput, Invariant: "EL-1", Message: fmt.Sprintf("the committed entry at LSN %d holds %s", cm.LSN, texts[s])})
				break
			}
		}
	}
	for _, key := range slices.Sorted(maps.Keys(layers.Tables)) {
		for _, s := range secrets {
			if strings.Contains(key, s) || strings.Contains(layers.Tables[key], s) {
				vs = append(vs, history.Violation{Check: history.CheckNameOutput, Invariant: "EL-1", Message: fmt.Sprintf("the key %x of the state that the server kept, or its value, holds %s", key, texts[s])})
				break
			}
		}
	}
	return vs
}
