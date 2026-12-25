package fencecheck

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/uuidvalue"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// Reads of the fence load whose results Check compares.
const (
	FenceCrossSQL     = "CROSS TENANT SELECT g, id FROM " + workload.ApTable
	FenceExcludingSQL = "CROSS TENANT EXCLUDING FENCED SELECT g, id FROM " + workload.ApTable
	FenceViewSQL      = "CROSS TENANT SELECT tenant_type, tenant, fence_id FROM system.tenant_fences"
)

type fenceAt struct {
	lsn   logentry.LSN
	fence opt.Val[keyspace.TenantFence]
}

// Checker owns tenant fence tracking state across Pass 2 and Pass 3 and
// implements checkcore.FenceView.
type Checker struct {
	layout    sqlmodel.TenantLayout
	log       map[string][]fenceAt
	setting   map[string]bool
	claimed   map[int]bool
	claimedAt map[logentry.LSN]int
	apTenants []string
}

var _ checkcore.FenceView = (*Checker)(nil)

// NewChecker returns an initialized tenant fence checker under layout.
func NewChecker(layout sqlmodel.TenantLayout) Checker {
	return Checker{
		layout:    layout,
		log:       map[string][]fenceAt{},
		setting:   map[string]bool{},
		claimed:   map[int]bool{},
		claimedAt: map[logentry.LSN]int{},
	}
}

// FenceAt returns the fence of tenant ref after entries up to lsn, if any.
func (c *Checker) FenceAt(ref string, lsn logentry.LSN) (keyspace.TenantFence, bool) {
	var out opt.Val[keyspace.TenantFence]
	for _, at := range c.log[ref] {
		if at.lsn > lsn {
			break
		}
		out = at.fence
	}
	return out.Get()
}

// CurrentFence returns the fence of tenant ref after the entries applied so far.
func (c *Checker) CurrentFence(ref string) (keyspace.TenantFence, bool) {
	entries := c.log[ref]
	if len(entries) == 0 {
		return keyspace.TenantFence{}, false
	}
	return entries[len(entries)-1].fence.Get()
}

// IsSetting reports whether the entry currently being applied sets ref's fence
// to a different token digest.
func (c *Checker) IsSetting(ref string) bool {
	return c.setting[ref]
}

// HasAnySetting reports whether the entry currently being applied changes any
// tenant's fence token digest.
func (c *Checker) HasAnySetting() bool {
	return len(c.setting) > 0
}

func fenceRef(layout sqlmodel.TenantLayout, key string) (string, error) {
	tn, err := keyspace.DecodeTenantFenceKey([]byte(key))
	if err != nil {
		return "", err
	}
	id, has := tn.ID()
	if !has {
		return "", fmt.Errorf("the tenant_fence key %x has no tenant", key)
	}
	return layout.Ref(tn.TypeID(), id), nil
}

type fenceKind int

const (
	fenceNone fenceKind = iota
	fenceSet
	fenceReplace
	fenceForce
	fenceUnset
	fenceUnsetForce
)

type fenceRequest struct {
	kind       fenceKind
	replaceID  [16]byte
	hasID      bool
	digest     [32]byte
	token      bool
	tokenName  opt.Val[string]
	issuerName opt.Val[string]
	subject    opt.Val[string]
}

func fenceRequestOf(h *checkcore.HistoryIndex, i int) fenceRequest {
	req := h.Ops[i].Request
	var out fenceRequest
	out.tokenName = req.TokenName
	out.issuerName = req.TokenIssuerName
	out.subject = req.Subject
	if tok, ok := req.FenceToken.Get(); ok {
		out.digest, out.token = sha256.Sum256([]byte(tok)), true
	}
	stmts := h.Statements[i]
	if len(stmts) == 0 {
		return out
	}
	if f, ok := stmts[0].(*syntax.FenceTenant); ok {
		switch {
		case f.Replace != nil:
			out.kind = fenceReplace
			if p, ok := f.Replace.(*syntax.Param); ok && len(req.Steps()) > 0 {
				if v, given := sqlmodel.ParamOf(req.Steps()[0].Params, p); given && v.UUID != nil {
					if id, err := uuidvalue.Parse(*v.UUID); err == nil {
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

func (r fenceRequest) sets() bool {
	return r.kind == fenceSet || r.kind == fenceReplace || r.kind == fenceForce
}

func (r fenceRequest) unsets() bool { return r.kind == fenceUnset || r.kind == fenceUnsetForce }

func fenceRefuses(r fenceRequest, f opt.Val[keyspace.TenantFence], replayed bool) bool {
	tf, hasFence := f.Get()
	mismatch := hasFence && (!r.token || tf.TokenDigest != r.digest)
	switch {
	case replayed:
		return mismatch
	case r.kind == fenceSet:
		return mismatch
	case r.kind == fenceReplace:
		return !hasFence || !r.hasID || tf.FenceID != r.replaceID
	case r.kind == fenceForce:
		return false
	case r.kind == fenceUnsetForce && !r.token:
		return false
	case r.kind == fenceUnset:
		return !hasFence || mismatch
	}
	return mismatch || !hasFence && r.token
}

func describeFence(f opt.Val[keyspace.TenantFence]) string {
	tf, ok := f.Get()
	if !ok {
		return "no fence"
	}
	return "the fence " + checkcore.EventIDText(tf.FenceID)
}

func formatTokenName(v opt.Val[string]) string {
	if s, ok := v.Get(); ok {
		return fmt.Sprintf("%q", s)
	}
	return "absent"
}

func describeToken(r fenceRequest) string {
	if !r.token {
		return "is empty"
	}
	return fmt.Sprintf("has the digest %x", r.digest[:4])
}

// Begin records the tenants whose fence the entry being applied sets to a new
// digest, before Consumer checks inspect FenceView.
func (c *Checker) Begin(writes []checkcore.FenceWrite) {
	clear(c.setting)
	for _, w := range writes {
		if w.Deleted {
			continue
		}
		ref, err := fenceRef(c.layout, w.Key)
		if err != nil {
			continue
		}
		v, err := keyspace.DecodeTenantFence(w.Value)
		if err != nil {
			continue
		}
		if old, has := c.CurrentFence(ref); !has || old.TokenDigest != v.TokenDigest {
			c.setting[ref] = true
		}
	}
}

// Apply checks tenant_fence writes and range deletes of the committed entry at
// lsn (for operation i, or -1 for an unmarked entry) and appends the new fence
// transitions.
func (c *Checker) Apply(h *checkcore.HistoryIndex, idem *checkcore.IdempotencyIndex, f *checkcore.Findings, lsn logentry.LSN, i int, writes []checkcore.FenceWrite, ranges []logentry.TableDeleteRange) {
	clear(c.setting)
	for _, r := range ranges {
		span := keyspace.Span{Start: r.Lower, End: r.Upper}
		for _, ref := range slices.Sorted(maps.Keys(c.log)) {
			key, err := keyspace.TenantFenceKey(c.layout.Keyspace(ref))
			if err != nil {
				continue
			}
			if _, has := c.CurrentFence(ref); has && span.Contains(key) {
				f.AddViolation("TN-4", "the committed entry at LSN %d deletes the range %x to %x, which holds the fence of the tenant %q, and only UNFENCE TENANT removes a fence", lsn, r.Lower, r.Upper, ref)
			}
		}
	}
	tn := ""
	var fr fenceRequest
	if i >= 0 {
		tn, _ = h.Ops[i].Request.Tenant.Get()
		fr = fenceRequestOf(h, i)
		if tn != "" {
			before, hasBefore := c.currentOpt(tn)
			if fenceRefuses(fr, before, false) {
				f.AddViolation("TN-4", "the committed entry at LSN %d is of operation %d of the tenant %q, whose fence_token %s, and the tenant has %s before the entry, which refuses it", lsn, h.Ops[i].ID, tn, describeToken(fr), describeFence(before))
			} else if hasBefore && fr.kind == fenceNone {
				f.RecordScene(SceneFencedWriteWithToken, 1)
			}
		}
	}
	written := map[string]bool{}
	for _, w := range writes {
		ref, err := fenceRef(c.layout, w.Key)
		if err != nil {
			f.AddViolation("TX-2", "the committed entry at LSN %d writes the tenant_fence key %x, which does not decode: %v", lsn, w.Key, err)
			continue
		}
		written[ref] = true
		old, _ := c.currentOpt(ref)
		var next opt.Val[keyspace.TenantFence]
		if !w.Deleted {
			v, err := keyspace.DecodeTenantFence(w.Value)
			if err != nil {
				f.AddViolation("TX-2", "the committed entry at LSN %d writes the fence of the tenant %q with a value that does not decode: %v", lsn, ref, err)
				continue
			}
			if !bytes.Equal(w.Value, keyspace.EncodeTenantFence(v)) {
				f.AddViolation("TX-2", "the committed entry at LSN %d writes the fence of the tenant %q with a non-canonical encoding", lsn, ref)
				continue
			}
			next = opt.Some(v)
		}
		if i >= 0 {
			c.checkFenceWrite(h, f, lsn, i, tn, fr, ref, old, next)
		} else {
			c.claimFenceWrite(h, idem, f, lsn, ref, old, next)
		}
		c.log[ref] = append(c.log[ref], fenceAt{lsn: lsn, fence: next})
	}
	if i < 0 || tn == "" || written[tn] {
		return
	}
	old, hasOld := c.currentOpt(tn)
	oldTF, _ := old.Get()
	switch {
	case fr.sets() && (!hasOld || oldTF.TokenDigest != fr.digest):
		f.AddViolation("TX-2", "the committed entry at LSN %d of the FENCE TENANT of operation %d writes no fence of the tenant %q, which has %s with another digest", lsn, h.Ops[i].ID, tn, describeFence(old))
	case fr.sets():
		f.RecordScene(SceneFenceKept, 1)
	case fr.unsets() && hasOld:
		f.AddViolation("TX-2", "the committed entry at LSN %d of the UNFENCE TENANT of operation %d keeps %s of the tenant %q", lsn, h.Ops[i].ID, describeFence(old), tn)
	}
}

func (c *Checker) currentOpt(ref string) (opt.Val[keyspace.TenantFence], bool) {
	tf, ok := c.CurrentFence(ref)
	if !ok {
		return opt.None[keyspace.TenantFence](), false
	}
	return opt.Some(tf), true
}

func (c *Checker) fenceAtOpt(ref string, lsn logentry.LSN) opt.Val[keyspace.TenantFence] {
	tf, ok := c.FenceAt(ref, lsn)
	if !ok {
		return opt.None[keyspace.TenantFence]()
	}
	return opt.Some(tf)
}

func (c *Checker) checkFenceWrite(h *checkcore.HistoryIndex, f *checkcore.Findings, lsn logentry.LSN, i int, tn string, fr fenceRequest, ref string, old, next opt.Val[keyspace.TenantFence]) {
	op := h.Ops[i]
	oldTF, hasOld := old.Get()
	nextTF, hasNext := next.Get()
	switch {
	case ref != tn:
		f.AddViolation("TX-2", "the committed entry at LSN %d of operation %d of the tenant %q changes the fence of the tenant %q", lsn, op.ID, tn, ref)
	case fr.sets() && !hasNext:
		f.AddViolation("TX-2", "the committed entry at LSN %d of the FENCE TENANT of operation %d deletes the fence of the tenant %q", lsn, op.ID, ref)
	case fr.sets() && nextTF.TokenDigest != fr.digest:
		f.AddViolation("TX-2", "the committed entry at LSN %d of the FENCE TENANT of operation %d sets a fence of the tenant %q with another digest than the one of its fence_token", lsn, op.ID, ref)
	case fr.sets() && nextTF.Caller.TokenName() != fr.tokenName:
		f.AddViolation("TX-2", "the committed entry at LSN %d of the FENCE TENANT of operation %d records token_name %s for the tenant %q, want %s", lsn, op.ID, formatTokenName(nextTF.Caller.TokenName()), ref, formatTokenName(fr.tokenName))
	case fr.sets() && nextTF.Caller.IssuerName() != fr.issuerName:
		f.AddViolation("TX-2", "the committed entry at LSN %d of the FENCE TENANT of operation %d records token_issuer_name %s for the tenant %q, want %s", lsn, op.ID, formatTokenName(nextTF.Caller.IssuerName()), ref, formatTokenName(fr.issuerName))
	case fr.sets() && nextTF.Caller.Subject() != fr.subject:
		f.AddViolation("TX-2", "the committed entry at LSN %d of the FENCE TENANT of operation %d records a different subject for the tenant %q than the request", lsn, op.ID, ref)
	case fr.sets() && hasOld && oldTF.TokenDigest == fr.digest && nextTF.FenceID != oldTF.FenceID:
		f.AddViolation("TX-2", "the committed entry at LSN %d of the FENCE TENANT of operation %d gives the fence of the tenant %q, which had the digest of its fence_token, the new fence ID %s", lsn, op.ID, ref, checkcore.EventIDText(nextTF.FenceID))
	case fr.sets() && hasOld && oldTF.TokenDigest != fr.digest && nextTF.FenceID == oldTF.FenceID:
		f.AddViolation("TX-2", "the committed entry at LSN %d of the FENCE TENANT of operation %d replaces the fence of the tenant %q with a fence of another digest and the same fence ID %s", lsn, op.ID, ref, checkcore.EventIDText(nextTF.FenceID))
	case fr.sets():
		switch {
		case !hasOld:
			f.RecordScene(SceneFenceSet, 1)
		case fr.kind == fenceReplace:
			f.RecordScene(SceneFenceReplaced, 1)
			if slices.ContainsFunc(h.Statements[i], func(s syntax.Statement) bool { _, ok := s.(*syntax.PurgeTenant); return ok }) {
				f.RecordScene(SceneFenceReplacedPurged, 1)
			}
		case fr.kind == fenceForce:
			f.RecordScene(SceneFenceForced, 1)
		}
	case fr.unsets() && hasNext:
		f.AddViolation("TX-2", "the committed entry at LSN %d of the UNFENCE TENANT of operation %d writes a fence of the tenant %q", lsn, op.ID, ref)
	case fr.unsets():
		f.RecordScene(SceneUnfenced, 1)
	default:
		f.AddViolation("TX-2", "the committed entry at LSN %d of operation %d changes the fence of the tenant %q from %s to %s, and the request neither begins with FENCE TENANT nor ends with UNFENCE TENANT", lsn, op.ID, ref, describeFence(old), describeFence(next))
	}
}

func (c *Checker) claimFenceWrite(h *checkcore.HistoryIndex, idem *checkcore.IdempotencyIndex, f *checkcore.Findings, lsn logentry.LSN, ref string, old, next opt.Val[keyspace.TenantFence]) {
	nextTF, hasNext := next.Get()
	for j, op := range h.Ops {
		opTn, _ := op.Request.Tenant.Get()
		if c.claimed[j] || idem.Marker[j] != 0 || opTn != ref || op.Outcome == history.Fail {
			continue
		}
		fr := fenceRequestOf(h, j)
		if fenceRefuses(fr, old, false) {
			continue
		}
		if !hasNext && fr.unsets() || hasNext && fr.sets() && nextTF.TokenDigest == fr.digest && nextTF.Caller.TokenName() == fr.tokenName && nextTF.Caller.IssuerName() == fr.issuerName && nextTF.Caller.Subject() == fr.subject {
			c.claimed[j], c.claimedAt[lsn] = true, j
			if !hasNext && fr.kind == fenceUnsetForce {
				f.RecordScene(SceneUnfenceForced, 1)
			}
			return
		}
	}
	f.AddViolation("TX-2", "the committed entry at LSN %d, which has no marker, changes the fence of the tenant %q from %s to %s, and no request of the history without a marker can make the change", lsn, ref, describeFence(old), describeFence(next))
}

func tenantWindow(h *checkcore.HistoryIndex, idem *checkcore.IdempotencyIndex, i int, done []int, ref string) (lower, upper logentry.LSN) {
	if h.MultiShard {
		return h.ShardWindow(idem, i, done, ids.ShardID(h.TenantLayout.ShardOfTenant(shardmap.Default(), ref)))
	}
	lower, upper, _ = h.Window(idem, i, done)
	return lower, upper
}

// Check validates requests without a committed entry and Consumer settlement
// TENANT_FENCED refusals against the fence windows recorded in c.
func (c *Checker) Check(h *checkcore.HistoryIndex, idem *checkcore.IdempotencyIndex, m checkcore.ModelView, f *checkcore.Findings, consumes []history.ConsumeRecord) {
	if len(c.log) == 0 && !slices.ContainsFunc(h.Ops, func(op history.Op) bool { return op.Reason == reasons.TenantFenced.Reason() }) &&
		!slices.ContainsFunc(consumes, func(rc history.ConsumeRecord) bool {
			return rc.Settle != nil && rc.Settle.Reason == reasons.TenantFenced.Reason()
		}) {
		return
	}
	for _, rc := range consumes {
		if rc.Settle == nil || rc.Settle.Reason != reasons.TenantFenced.Reason() || len(rc.Settle.Actions) != 1 {
			continue
		}
		s := rc.Settle.Actions[0]
		switch {
		case len(c.log[s.Tenant]) == 0:
			f.AddViolation("TX-4", "the lone %s of record %d of the Consumers failed with TENANT_FENCED, and the tenant %q of its delivery has no fence in the run", s.Action, rc.Index, s.Tenant)
		case s.Action == history.SettleExtend:
			f.RecordScene(SceneFenceRefusedExtend, 1)
		case s.Action == history.SettleExtendScheduled:
			f.RecordScene(SceneFenceRefusedExtendScheduled, 1)
		default:
			f.RecordScene(SceneFenceRefusedSettle, 1)
		}
	}
	done := h.Done()
	for i, op := range h.Ops {
		req := op.Request
		tn, hasTn := req.Tenant.Get()
		if op.Cut && hasTn && !req.FenceToken.IsSome() && slices.ContainsFunc(c.fenceWindow(h, idem, i, done, tn), func(v opt.Val[keyspace.TenantFence]) bool { return v.IsSome() }) {
			f.RecordScene(SceneFenceCutWhileFenced, 1)
		}
		switch {
		case op.Outcome == history.Unknown || len(h.Committed[i]) > 0 && !checkcore.Replayed(op):
		case hasTn:
			c.checkTenantFence(h, idem, f, i, done)
		case len(h.Statements[i]) == 1 && isCrossTenantQuery(h.Statements[i][0]):
			c.checkCrossFence(h, idem, m, f, i, done)
		}
	}
}

func (c *Checker) checkTenantFence(h *checkcore.HistoryIndex, idem *checkcore.IdempotencyIndex, f *checkcore.Findings, i int, done []int) {
	op := h.Ops[i]
	tn, _ := op.Request.Tenant.Get()
	fr := fenceRequestOf(h, i)
	fences := c.fenceWindow(h, idem, i, done, tn)
	replayed := checkcore.Replayed(op)
	switch {
	case op.Outcome == history.OK:
		if !slices.ContainsFunc(fences, func(v opt.Val[keyspace.TenantFence]) bool { return !fenceRefuses(fr, v, replayed) }) {
			f.AddViolation("TN-4", "operation %d of the tenant %q succeeded, whose fence_token %s, and the tenant has %s in its window, which refuses it", op.ID, tn, describeToken(fr), describeFences(fences))
			return
		}
		switch {
		case replayed && slices.ContainsFunc(fences, func(v opt.Val[keyspace.TenantFence]) bool { return !v.IsSome() }) && fr.token:
			f.RecordScene(SceneFenceReplayAfterUnfence, 1)
		case fr.token && slices.ContainsFunc(fences, func(v opt.Val[keyspace.TenantFence]) bool { return v.IsSome() }):
			f.RecordScene(SceneFencedReadWithToken, 1)
		}
	case op.Outcome == history.Fail && op.Reason == reasons.TenantFenced.Reason():
		if !slices.ContainsFunc(fences, func(v opt.Val[keyspace.TenantFence]) bool { return fenceRefuses(fr, v, replayed) }) {
			f.AddViolation("TX-4", "operation %d of the tenant %q failed with TENANT_FENCED, whose fence_token %s, and the tenant has %s in its window, which does not refuse it", op.ID, tn, describeToken(fr), describeFences(fences))
			return
		}
		txBody, isTx := op.Request.Transaction()
		switch {
		case isTx && txBody.FenceRace.IsSome():
			f.RecordScene(SceneFenceRaceAborted, 1)
		case fr.kind != fenceNone:
		case fr.token:
			f.RecordScene(SceneFenceRefusedStaleToken, 1)
		case op.Request.Method() == history.MethodQuery:
			f.RecordScene(SceneFenceRefusedQuery, 1)
		case op.Request.Method() == history.MethodTransaction:
			f.RecordScene(SceneFenceRefusedTransaction, 1)
		default:
			f.RecordScene(SceneFenceRefusedBatch, 1)
		}
	}
}

func (c *Checker) fenceWindow(h *checkcore.HistoryIndex, idem *checkcore.IdempotencyIndex, i int, done []int, ref string) []opt.Val[keyspace.TenantFence] {
	lower, _ := tenantWindow(h, idem, i, done, ref)
	out := []opt.Val[keyspace.TenantFence]{c.fenceAtOpt(ref, lower)}
	end := h.Ops[i].Ended
	for _, at := range c.log[ref] {
		if at.lsn <= lower {
			continue
		}
		j, ok := h.CommitOp[at.lsn]
		if !ok {
			j, ok = c.claimedAt[at.lsn]
		}
		switch {
		case ok && end >= 0 && idem.Started(h.Ops, j) > end:
			return out
		case ok && h.Ops[j].Outcome == history.OK && h.Ops[j].Ended >= 0 && h.Ops[j].Ended < h.Ops[i].Invoked:
			out = []opt.Val[keyspace.TenantFence]{at.fence}
		default:
			out = append(out, at.fence)
		}
	}
	return out
}

func describeFences(fs []opt.Val[keyspace.TenantFence]) string {
	out := make([]string, len(fs))
	for k, f := range fs {
		out[k] = describeFence(f)
	}
	return strings.Join(out, ", then ")
}

func (c *Checker) checkCrossFence(h *checkcore.HistoryIndex, idem *checkcore.IdempotencyIndex, m checkcore.ModelView, f *checkcore.Findings, i int, done []int) {
	op := h.Ops[i]
	sql := op.Request.Steps()[0].SQL
	var fencedThrough, fencedIn []string
	for _, ref := range slices.Sorted(maps.Keys(c.log)) {
		fences := c.fenceWindow(h, idem, i, done, ref)
		if !slices.ContainsFunc(fences, func(v opt.Val[keyspace.TenantFence]) bool { return !v.IsSome() }) {
			fencedThrough = append(fencedThrough, ref)
		}
		if slices.ContainsFunc(fences, func(v opt.Val[keyspace.TenantFence]) bool { return v.IsSome() }) {
			fencedIn = append(fencedIn, ref)
		}
	}
	stmt := h.Statements[i][0]
	switch {
	case op.Outcome == history.Fail && op.Reason == reasons.TenantFenced.Reason():
		if readsSystemViews(stmt) {
			f.AddViolation("TX-4", "the CROSS TENANT Query %q of operation %d, which reads only system views, failed with TENANT_FENCED", sql, op.ID)
			return
		}
		if len(fencedIn) == 0 {
			f.AddViolation("TX-4", "the CROSS TENANT Query of operation %d failed with TENANT_FENCED, and no tenant has a fence in its window", op.ID)
			return
		}
		f.RecordScene(SceneFenceRefusedCross, 1)
	case op.Outcome != history.OK:
	case sql == FenceCrossSQL:
		if t := slices.IndexFunc(fencedThrough, isLoadTenant); t >= 0 {
			f.AddViolation("TN-4", "the CROSS TENANT read %q of operation %d succeeded, and the tenant %q has a fence through its window", sql, op.ID, fencedThrough[t])
		}
	case isFenceCrossFiltered(stmt):
		if slices.ContainsFunc(fencedThrough, isLoadTenant) {
			f.RecordScene(SceneFenceCrossDisjoint, 1)
		}
	case sql == FenceExcludingSQL:
		c.checkExcludingRead(h, idem, m, f, i, done, fencedThrough)
	case sql == FenceViewSQL:
		c.checkFenceView(h, idem, f, i, done, fencedThrough)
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
				if err := checkcore.ExprQueries(e, func(sub *syntax.Query) error {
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
				if err := checkcore.ExprQueries(it.Expr, func(sub *syntax.Query) error {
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

func isLoadTenant(ref string) bool { return workload.RefTypeName(ref) == sqlmodel.TenantTypeName }

func (c *Checker) checkExcludingRead(h *checkcore.HistoryIndex, idem *checkcore.IdempotencyIndex, m checkcore.ModelView, f *checkcore.Findings, i int, done []int, fencedThrough []string) {
	op := h.Ops[i]
	res := checkcore.Results(op)
	if len(res) != 1 {
		return
	}
	got := map[string][]string{}
	for _, row := range res[0].Rows {
		if len(row) != 2 || row[0].String == nil {
			f.AddViolation("TX-3", "the read %q of operation %d returns the row %v, which has no tenant", FenceExcludingSQL, op.ID, row)
			continue
		}
		got[*row[0].String] = append(got[*row[0].String], history.RowText(row[1:]))
	}
	for _, ref := range fencedThrough {
		if len(got[ref]) > 0 {
			f.AddViolation("TN-4", "the read %q of operation %d returns %d rows of the tenant %q, which has a fence through its window", FenceExcludingSQL, op.ID, len(got[ref]), ref)
		}
	}
	skipped := slices.ContainsFunc(fencedThrough, isLoadTenant)
	for _, ref := range slices.Sorted(maps.Keys(got)) {
		if slices.Contains(fencedThrough, ref) {
			continue
		}
		if slices.ContainsFunc(c.fenceWindow(h, idem, i, done, ref), func(v opt.Val[keyspace.TenantFence]) bool { return v.IsSome() }) {
			continue
		}
		lower, upper := tenantWindow(h, idem, i, done, ref)
		want := slices.Sorted(slices.Values(got[ref]))
		if !tenantIDsIn(m, ref, lower, upper, want) {
			f.AddViolation("TX-3", "the read %q of operation %d returns the keys %v of the tenant %q, which the table has at no LSN of its window from %d to %d", FenceExcludingSQL, op.ID, want, ref, lower, upper)
			continue
		}
		if skipped {
			f.RecordScene(SceneFenceExcludingSkipped, 1)
			skipped = false
		}
	}
	for _, ref := range c.loadTenants(m) {
		if _, ok := got[ref]; ok || slices.ContainsFunc(c.fenceWindow(h, idem, i, done, ref), func(v opt.Val[keyspace.TenantFence]) bool { return v.IsSome() }) {
			continue
		}
		if lower, upper := tenantWindow(h, idem, i, done, ref); !tenantIDsIn(m, ref, lower, upper, nil) {
			f.AddViolation("TX-3", "the read %q of operation %d returns no row of the tenant %q, which has no fence in its window, and the table has rows of it at each LSN of its window from %d to %d", FenceExcludingSQL, op.ID, ref, lower, upper)
		}
	}
}

func (c *Checker) loadTenants(m checkcore.ModelView) []string {
	if c.apTenants != nil {
		return c.apTenants
	}
	set := map[string]bool{}
	for vLSN := range m.VersionLSNs(workload.ApTable) {
		v, ok := m.Version(workload.ApTable, vLSN)
		if !ok {
			continue
		}
		tbl, hasTbl := v.Table()
		if !hasTbl {
			continue
		}
		for _, row := range v.Rows() {
			if tn, ok := m.TenantLayout().RowTenant(&tbl, row); ok {
				set[tn] = true
			}
		}
	}
	c.apTenants = slices.Sorted(maps.Keys(set))
	if c.apTenants == nil {
		c.apTenants = []string{}
	}
	return c.apTenants
}

func tenantIDsIn(m checkcore.ModelView, ref string, lower, upper logentry.LSN, want []string) bool {
	lsns := []logentry.LSN{lower}
	for vLSN := range m.VersionLSNs(workload.ApTable) {
		if vLSN > lower && vLSN <= upper {
			lsns = append(lsns, vLSN)
		}
	}
	for _, lsn := range lsns {
		v, ok := m.Version(workload.ApTable, lsn)
		if !ok {
			continue
		}
		tbl, hasTbl := v.Table()
		if !hasTbl {
			continue
		}
		pos, ok := tbl.ColumnIndexByName("id")
		if !ok {
			return false
		}
		var ids []string
		for _, r := range v.Keyed(ref) {
			ids = append(ids, history.RowText(r.Values[pos:pos+1]))
		}
		slices.Sort(ids)
		if slices.Equal(ids, want) {
			return true
		}
	}
	return false
}

func (c *Checker) checkFenceView(h *checkcore.HistoryIndex, idem *checkcore.IdempotencyIndex, f *checkcore.Findings, i int, done []int, fencedThrough []string) {
	op := h.Ops[i]
	res := checkcore.Results(op)
	if len(res) != 1 {
		return
	}
	seen := map[string]bool{}
	for _, row := range res[0].Rows {
		if len(row) != 3 || row[0].String == nil || row[1].String == nil || row[2].UUID == nil {
			f.AddViolation("TX-3", "the read %q of operation %d returns the row %v, which lacks a tenant type, a tenant, or a fence ID", FenceViewSQL, op.ID, row)
			continue
		}
		name := strings.TrimPrefix(*row[0].String, "public.")
		ref := *row[1].String
		if name != sqlmodel.TenantTypeName {
			ref = name + sqlmodel.TenantRefSep + ref
		}
		seen[ref] = true
		id, err := uuidvalue.Parse(*row[2].UUID)
		fences := c.fenceWindow(h, idem, i, done, ref)
		if err != nil || !slices.ContainsFunc(fences, func(v opt.Val[keyspace.TenantFence]) bool {
			tf, ok := v.Get()
			return ok && tf.FenceID == id
		}) {
			f.AddViolation("TX-3", "the read %q of operation %d returns the fence ID %s of the tenant %q, which has %s in its window", FenceViewSQL, op.ID, *row[2].UUID, ref, describeFences(fences))
		}
	}
	for _, ref := range fencedThrough {
		if !seen[ref] {
			f.AddViolation("TX-3", "the read %q of operation %d returns no row of the tenant %q, which has a fence through its window", FenceViewSQL, op.ID, ref)
		}
	}
	if len(seen) > 0 {
		f.RecordScene(SceneFenceViewRead, 1)
	}
}

// FenceTokenTexts returns each fence_token of ops and its random suffix
// mapped to a label describing what leaked.
func FenceTokenTexts(ops []history.Op) map[string]string {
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

// ActiveWatch describes one Watch stream's tenant, fence token digest, and
// frame/termination marks (plus optional WAL positions) for TN-4 verification
// against committed tenant fences.
type ActiveWatch struct {
	WatchID       int
	Tenant        string
	FenceDigest   opt.Val[[32]byte]
	WatchingAt    opt.Val[int]
	FrameMarks    []int
	ChangedMarks  []int
	ChangedLSN    opt.Val[logentry.LSN]
	EndedMark     opt.Val[int]
	EndedReason   opt.Val[string]
	PostFenceMark opt.Val[int]
}

// WatchInput bundles the state required to evaluate TN-4 Watch fence
// invariants alongside watchcheck.
type WatchInput struct {
	Checker *Checker
	History *checkcore.HistoryIndex
	Watches []ActiveWatch
}

// CheckWatches checks TN-4 for active Watch streams: once a mismatched FENCE
// TENANT or UNFENCE TENANT commits at entry lsn (with operation end mark),
// a mismatched Watch opened afterward must be refused at entry, and an
// already-open Watch must terminate with TENANT_FENCED before post-fence
// operations complete and deliver no Watch frame at or after the fence mark.
func (c *Checker) CheckWatches(h *checkcore.HistoryIndex, f *checkcore.Findings, watches []ActiveWatch) {
	for _, w := range watches {
		if w.Tenant == "" {
			continue
		}
		entries := c.log[w.Tenant]
		if len(entries) == 0 {
			continue
		}
		for _, at := range entries {
			j, ok := h.CommitOp[at.lsn]
			if !ok {
				continue
			}
			fenceOp := h.Ops[j]
			if fenceOp.Outcome == history.Fail {
				continue
			}
			// Check whether this fence transition mismatches w's token digest.
			var digest [32]byte
			hasTok := false
			if d, ok := w.FenceDigest.Get(); ok {
				digest, hasTok = d, true
			}
			tf, hasFence := at.fence.Get()
			mismatch := hasFence && (!hasTok || tf.TokenDigest != digest) || !hasFence && hasTok
			if !mismatch {
				continue
			}
			fenceEnd := fenceOp.Ended
			if fenceEnd < 0 {
				fenceEnd = fenceOp.Invoked
			}
			// A mismatched Watch entering WATCHING after a committed fence
			// violates entry refusal (TN-4), even if it emits an older CHANGED LSN.
			if wAt, hasWAt := w.WatchingAt.Get(); hasWAt && fenceOp.Ended >= 0 && wAt > fenceOp.Ended {
				f.AddViolation("TN-4", "watch %d of tenant %q entered WATCHING at mark %d after mismatched fence transition of operation %d (LSN %d) ended at mark %d", w.WatchID, w.Tenant, wAt, fenceOp.ID, at.lsn, fenceOp.Ended)
				continue
			}
			// Exclude Watches whose CHANGED frame committed strictly before the
			// fence transition at at.lsn (even if observed after the fence reply).
			if cLSN, hasCLSN := w.ChangedLSN.Get(); hasCLSN && cLSN < at.lsn {
				continue
			}
			if endedAt, hasEnd := w.EndedMark.Get(); hasEnd {
				reason, hasReason := w.EndedReason.Get()
				isFencedEnd := hasReason && reason == reasons.TenantFenced.Reason()
				if endedAt < fenceOp.Invoked || (!isFencedEnd && fenceOp.Ended >= 0 && endedAt < fenceOp.Ended && !hasChangedAtOrAfter(w, fenceOp.Ended)) {
					continue
				}
			}
			violated := false
			if cLSN, hasCLSN := w.ChangedLSN.Get(); hasCLSN && cLSN >= at.lsn {
				violated = true
				f.AddViolation("TN-4", "watch %d of tenant %q delivered a CHANGED frame at LSN %d at or after mismatched fence transition of operation %d (LSN %d)", w.WatchID, w.Tenant, cLSN, fenceOp.ID, at.lsn)
			} else {
				for _, fm := range w.ChangedMarks {
					if fm >= fenceEnd {
						violated = true
						f.AddViolation("TN-4", "watch %d of tenant %q delivered a CHANGED frame at mark %d after mismatched fence transition of operation %d ended at mark %d", w.WatchID, w.Tenant, fm, fenceOp.ID, fenceEnd)
					}
				}
			}
			for _, fm := range w.FrameMarks {
				if fm > fenceEnd {
					violated = true
					f.AddViolation("TN-4", "watch %d of tenant %q delivered a frame at mark %d after mismatched fence transition of operation %d ended at mark %d", w.WatchID, w.Tenant, fm, fenceOp.ID, fenceEnd)
				}
			}
			postMark, hasPost := w.PostFenceMark.Get()
			endedAt, hasEnd := w.EndedMark.Get()
			reason, hasReason := w.EndedReason.Get()
			if !hasEnd {
				if hasPost {
					f.AddViolation("TN-4", "watch %d of tenant %q remained active past post-fence mark %d after mismatched fence transition of operation %d (LSN %d)", w.WatchID, w.Tenant, postMark, fenceOp.ID, at.lsn)
				} else {
					f.AddViolation("TN-4", "watch %d of tenant %q remained active without terminating after mismatched fence transition of operation %d (LSN %d)", w.WatchID, w.Tenant, fenceOp.ID, at.lsn)
				}
				continue
			}
			if !hasReason || reason != reasons.TenantFenced.Reason() {
				f.AddViolation("TN-4", "watch %d of tenant %q ended with reason %q at mark %d instead of TENANT_FENCED after mismatched fence transition of operation %d (LSN %d)", w.WatchID, w.Tenant, reason, endedAt, fenceOp.ID, at.lsn)
				continue
			}
			if hasPost && endedAt > postMark {
				f.AddViolation("TN-4", "watch %d of tenant %q terminated with TENANT_FENCED at mark %d after post-fence mark %d following operation %d (LSN %d)", w.WatchID, w.Tenant, endedAt, postMark, fenceOp.ID, at.lsn)
				continue
			}
			if !violated && w.WatchingAt.IsSome() {
				f.RecordScene(SceneFenceEvictedWatch, 1)
			}
		}
	}
}

func hasChangedAtOrAfter(w ActiveWatch, mark int) bool {
	for _, fm := range w.ChangedMarks {
		if fm >= mark {
			return true
		}
	}
	return false
}

// CheckFenceTokenLeaks checks EL-1 on the fence tokens of ops: no committed
// entry of commits and no key or value of layers holds a fence_token or its
// random part.
func CheckFenceTokenLeaks(ops []history.Op, commits []history.Commit, layers history.Model) []history.Violation {
	texts := FenceTokenTexts(ops)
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
