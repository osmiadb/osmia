package check

import (
	"crypto/sha256"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
)

// The operations of the fixture fence_tenant (fenceRequests of
// test/harness): the write before the fence, the FENCE TENANT, the batch
// and the Query without the fence_token, the batch and the Query with it,
// the UNFENCE TENANT FORCE, the Query with the fence_token after it, the
// batch after it, and the read of system.auto_increments.
const (
	fenceOpFence        = 2
	fenceOpRefusedBatch = 3
	fenceOpRefusedQuery = 4
	fenceOpTokenBatch   = 5
	fenceOpTokenQuery   = 6
	fenceOpUnfence      = 7
	fenceOpStaleQuery   = 8
	fenceOpAfter        = 9
	fenceOpCounters     = 10
)

// checkFenceFixture runs the checks of the transactions on the operations
// ops and the commits of the fixture fence_tenant, and returns the checker.
func checkFenceFixture(t *testing.T, ops []history.Op, commits []history.Commit, shardOf map[logentry.LSN]ids.ShardID) *TxChecker {
	t.Helper()
	c, err := CheckRunTransactions(ops, commits, shardOf, nil)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// wantViolation fails the test unless vs holds one violation of the
// invariant inv whose message holds part.
func wantViolation(t *testing.T, what string, vs []history.Violation, inv, part string) {
	t.Helper()
	if !slices.ContainsFunc(vs, func(v history.Violation) bool { return v.Invariant == inv && strings.Contains(v.Message, part) }) {
		t.Errorf("%s: the checks reported %v, want a violation of %s with %q", what, vs, inv, part)
	}
}

func TestCheckFencesPassOnTheRunOfAFence(t *testing.T) {
	ops, commits, shardOf := loadScript(t, "fence_tenant")
	c := checkFenceFixture(t, ops, commits, shardOf)
	if vs := c.Violations(); len(vs) > 0 {
		t.Fatalf("the checks reported %v on the run of a fence", vs)
	}
	for _, name := range []string{
		SceneFenceSet, SceneUnfenceForced, SceneFencedWriteWithToken, SceneFencedReadWithToken,
		SceneFenceRefusedBatch, SceneFenceRefusedQuery, SceneFenceRefusedStaleToken,
		SceneSetAutoIncrementRaised, SceneNumberAfterRaise, SceneAutoIncrementsTenant,
	} {
		if c.Scenes()[name] == 0 {
			t.Errorf("the scene %s did not happen in the run of a fence: %v", name, c.Scenes())
		}
	}
}

// The TN-4 checks: each changed outcome or fence_token of the fixture
// breaks the rule of the fence of the tenant.
func TestCheckFencesReportTheBreaksOfTheFence(t *testing.T) {
	ops, commits, shardOf := loadScript(t, "fence_tenant")
	cases := []struct {
		name   string
		change func(ops []history.Op)
		inv    string
		part   string
	}{
		{"a committed write of the fenced tenant without the fence_token", func(ops []history.Op) {
			ops[fenceOpTokenBatch].Request = withToken(ops[fenceOpTokenBatch].Request, "")
		}, "TN-4", "which refuses it"},
		{"a read of the fenced tenant without the fence_token that succeeded", func(ops []history.Op) {
			ops[fenceOpRefusedQuery].Outcome, ops[fenceOpRefusedQuery].Reason, ops[fenceOpRefusedQuery].Code = history.OK, "", ""
			ops[fenceOpRefusedQuery].Response = ops[fenceOpTokenQuery].Response
		}, "TN-4", "succeeded"},
		{"a read with a fence_token of a gone fence that succeeded", func(ops []history.Op) {
			ops[fenceOpStaleQuery].Outcome, ops[fenceOpStaleQuery].Reason, ops[fenceOpStaleQuery].Code = history.OK, "", ""
			ops[fenceOpStaleQuery].Response = ops[fenceOpTokenQuery].Response
		}, "TN-4", "succeeded"},
		{"a refusal of a read of a tenant without a fence", func(ops []history.Op) {
			ops[fenceOpStaleQuery].Request = withToken(ops[fenceOpStaleQuery].Request, "")
		}, "TX-4", "does not refuse it"},
		{"a refusal of a read with the fence_token of the fence", func(ops []history.Op) {
			tok, _ := ops[fenceOpFence].Request.FenceToken.Get()
			ops[fenceOpRefusedQuery].Request = withToken(ops[fenceOpRefusedQuery].Request, tok)
		}, "TX-4", "does not refuse it"},
		{"a FENCE TENANT with another fence_token than the digest of its entry", func(ops []history.Op) {
			ops[fenceOpFence].Request = withToken(ops[fenceOpFence].Request, "osmia_fence_"+strings.Repeat("A", 43))
		}, "TX-2", "another digest"},
	}
	for _, tc := range cases {
		mut := slices.Clone(ops)
		tc.change(mut)
		wantViolation(t, tc.name, checkFenceFixture(t, mut, commits, shardOf).Violations(), tc.inv, tc.part)
	}
}

// crossRead returns a copy of ops whose operation k, a Query of the
// fixture, is a Query with the statement sql and no tenant, which ends with
// the outcome o and the rows rows.
func crossRead(ops []history.Op, k int, sql string, o history.Outcome, rows [][]history.Value) []history.Op {
	out := slices.Clone(ops)
	op := out[k]
	op.Request = &history.Request{Body: history.QueryRequest{Step: history.Step{SQL: sql}}}
	op.Outcome, op.Response = o, nil
	if o == history.OK {
		op.Reason, op.Code = "", ""
		op.Response = &history.Response{Results: []history.StepResult{{Rows: rows}}}
	} else {
		op.Reason = reasons.TenantFenced.Reason()
	}
	out[k] = op
	return out
}

// TestCheckFencesReportTheBreaksOfTheCrossTenantReads puts the CROSS TENANT
// reads of the load at the times of the Queries of the fixture: the fenced
// tenant has a fence through the window of fenceOpTokenQuery, and no fence
// in the window of fenceOpStaleQuery. Each read with a changed outcome or
// changed rows breaks the rules of the fences.
func TestCheckFencesReportTheBreaksOfTheCrossTenantReads(t *testing.T) {
	ops, commits, shardOf := loadScript(t, "fence_tenant")
	tn, _ := ops[fenceOpFence].Request.Tenant.Get()
	fenced := checkFenceFixture(t, ops, commits, shardOf).fences.log[tn]
	if len(fenced) == 0 || fenced[0].fence == nil {
		t.Fatalf("the fixture has the fences %v of the tenant %q", fenced, tn)
	}
	id := fenced[0].fence.FenceID
	fenceID := fmt.Sprintf("%x-%x-%x-%x-%x", id[0:4], id[4:6], id[6:8], id[8:10], id[10:16])
	// rows are the rows of the tenant after the UNFENCE TENANT FORCE: those
	// of the read with the fence_token, as g and id.
	var rows [][]history.Value
	for _, r := range ops[fenceOpTokenQuery].Response.Results[0].Rows {
		rows = append(rows, []history.Value{history.StringValue(tn), r[0]})
	}
	view := func(fenceID string) [][]history.Value {
		return [][]history.Value{{history.StringValue("public." + sqlmodel.TenantTypeName), history.StringValue(tn), history.UUIDValue(fenceID)}}
	}
	for _, tc := range []struct {
		name  string
		ops   []history.Op
		scene string
	}{
		{"a refused CROSS TENANT read of a fenced tenant", crossRead(ops, fenceOpTokenQuery, FenceCrossSQL, history.Fail, nil), SceneFenceRefusedCross},
		{"a read with EXCLUDING FENCED of the rows of a tenant without a fence", crossRead(ops, fenceOpStaleQuery, FenceExcludingSQL, history.OK, rows), ""},
		{"a read with EXCLUDING FENCED that skips a fenced tenant", crossRead(ops, fenceOpTokenQuery, FenceExcludingSQL, history.OK, nil), ""},
		{"a read of the fence of a fenced tenant", crossRead(ops, fenceOpTokenQuery, FenceViewSQL, history.OK, view(fenceID)), SceneFenceViewRead},
	} {
		c := checkFenceFixture(t, tc.ops, commits, shardOf)
		if vs := c.Violations(); len(vs) > 0 {
			t.Errorf("%s: the checks reported %v", tc.name, vs)
		}
		if tc.scene != "" && c.Scenes()[tc.scene] == 0 {
			t.Errorf("%s: the scene %s did not happen: %v", tc.name, tc.scene, c.Scenes())
		}
	}
	wrongRows := slices.Clone(rows)
	wrongRows[0] = []history.Value{history.StringValue(tn), history.Int64Value(1 << 40)}
	for _, tc := range []struct {
		name string
		ops  []history.Op
		inv  string
		part string
	}{
		{"a CROSS TENANT read of a fenced tenant that succeeded", crossRead(ops, fenceOpTokenQuery, FenceCrossSQL, history.OK, rows), "TN-4", "has a fence through its window"},
		{"a CROSS TENANT read that failed with TENANT_FENCED without a fence", crossRead(ops, fenceOpStaleQuery, FenceCrossSQL, history.Fail, nil), "TX-4", "no tenant has a fence in its window"},
		{"a read with EXCLUDING FENCED of the rows of a fenced tenant", crossRead(ops, fenceOpTokenQuery, FenceExcludingSQL, history.OK, rows), "TN-4", "which has a fence through its window"},
		{"a read with EXCLUDING FENCED of wrong rows of a tenant without a fence", crossRead(ops, fenceOpStaleQuery, FenceExcludingSQL, history.OK, wrongRows), "TX-3", "which the table has at no LSN"},
		{"a read with EXCLUDING FENCED that leaves out a tenant without a fence", crossRead(ops, fenceOpStaleQuery, FenceExcludingSQL, history.OK, nil), "TX-3", "returns no row of the tenant"},
		{"a read of another fence ID of a fenced tenant", crossRead(ops, fenceOpTokenQuery, FenceViewSQL, history.OK, view("00000000-0000-0000-0000-000000000000")), "TX-3", "returns the fence ID"},
		{"a read of the fences that leaves out a fenced tenant", crossRead(ops, fenceOpTokenQuery, FenceViewSQL, history.OK, nil), "TX-3", "returns no row of the tenant"},
		{"a read of the fences that failed with TENANT_FENCED", crossRead(ops, fenceOpTokenQuery, FenceViewSQL, history.Fail, nil), "TX-4", "reads only system views"},
		{"a read of the counters that failed with TENANT_FENCED", crossRead(ops, fenceOpTokenQuery, "CROSS TENANT "+workload.AutoIncrementsSQL, history.Fail, nil), "TX-4", "reads only system views"},
	} {
		wantViolation(t, tc.name, checkFenceFixture(t, tc.ops, commits, shardOf).Violations(), tc.inv, tc.part)
	}
}

// withToken returns a copy of req with the fence_token tok.
func withToken(req *history.Request, tok string) *history.Request {
	out := *req
	if tok == "" {
		out.FenceToken = opt.None[string]()
	} else {
		out.FenceToken = opt.Some(tok)
	}
	return &out
}

// TestCheckFencesReportTheBreaksOfTheEntries changes the fence that the
// entries of the fixture write.
func TestCheckFencesReportTheBreaksOfTheEntries(t *testing.T) {
	ops, commits, shardOf := loadScript(t, "fence_tenant")
	fenceAt := func(change func(e *logentry.Entry)) []history.Commit {
		out := slices.Clone(commits)
		for k, cm := range out {
			e, err := logentry.DecodeEntry(cm.LSN, cm.Data)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.ContainsFunc(e.Mutations, isFenceMutation) {
				continue
			}
			change(&e)
			b, err := logentry.EncodeEntry(e)
			if err != nil {
				t.Fatal(err)
			}
			out[k].Data = b
			return out
		}
		t.Fatal("the fixture has no entry that writes a fence")
		return nil
	}
	drop := fenceAt(func(e *logentry.Entry) {
		e.Mutations = slices.DeleteFunc(e.Mutations, isFenceMutation)
	})
	wantViolation(t, "a FENCE TENANT whose entry writes no fence", checkFenceFixture(t, ops, drop, shardOf).Violations(), "TX-2", "writes no fence")
	wantViolation(t, "a write with the fence_token of no fence", checkFenceFixture(t, ops, drop, shardOf).Violations(), "TN-4", "which refuses it")
	other := fenceAt(func(e *logentry.Entry) {
		for k, m := range e.Mutations {
			if p, ok := m.(logentry.TablePut); ok && isFenceMutation(m) {
				f, err := keyspace.DecodeTenantFence(p.Value)
				if err != nil {
					t.Fatal(err)
				}
				f.TokenDigest = sha256.Sum256([]byte("another"))
				p.Value = keyspace.EncodeTenantFence(f)
				e.Mutations[k] = p
			}
		}
	})
	wantViolation(t, "a fence with another digest", checkFenceFixture(t, ops, other, shardOf).Violations(), "TX-2", "another digest")
}

// isFenceMutation reports whether m writes or deletes the fence of a tenant.
func isFenceMutation(m logentry.Mutation) bool {
	switch m := m.(type) {
	case logentry.TablePut:
		k, ok := keys.KindOf(m.Key)
		return ok && k == keys.TenantFence
	case logentry.TableDelete:
		k, ok := keys.KindOf(m.Key)
		return ok && k == keys.TenantFence
	}
	return false
}

// TestFenceRefusesFollowsTheRulesOfTheFences checks fenceRefuses on each
// kind of request against no fence, the fence of its fence_token, and
// another fence.
func TestFenceRefusesFollowsTheRulesOfTheFences(t *testing.T) {
	mine, other := sha256.Sum256([]byte("mine")), sha256.Sum256([]byte("other"))
	fence := &keyspace.TenantFence{FenceID: [16]byte{1}, TokenDigest: mine}
	foreign := &keyspace.TenantFence{FenceID: [16]byte{2}, TokenDigest: other}
	with := func(kind fenceKind) fenceRequest { return fenceRequest{kind: kind, digest: mine, token: true} }
	without := func(kind fenceKind) fenceRequest { return fenceRequest{kind: kind} }
	replace := with(fenceReplace)
	replace.replaceID, replace.hasID = [16]byte{2}, true
	cases := []struct {
		name     string
		r        fenceRequest
		f        *keyspace.TenantFence
		replayed bool
		want     bool
	}{
		{"a request without a token of a tenant without a fence", without(fenceNone), nil, false, false},
		{"a request with a token of a tenant without a fence", with(fenceNone), nil, false, true},
		{"a request with the token of the fence", with(fenceNone), fence, false, false},
		{"a request with another token", with(fenceNone), foreign, false, true},
		{"a request without a token of a fenced tenant", without(fenceNone), fence, false, true},
		{"a replay with the token of a tenant without a fence", with(fenceNone), nil, true, false},
		{"a replay with another token than the fence", with(fenceNone), foreign, true, true},
		{"FENCE TENANT of a tenant without a fence", with(fenceSet), nil, false, false},
		{"FENCE TENANT with the token of the fence", with(fenceSet), fence, false, false},
		{"FENCE TENANT with another token than the fence", with(fenceSet), foreign, false, true},
		{"FENCE TENANT REPLACE of the fence ID of the fence", replace, foreign, false, false},
		{"FENCE TENANT REPLACE of another fence ID", replace, fence, false, true},
		{"FENCE TENANT REPLACE of a tenant without a fence", replace, nil, false, true},
		{"FENCE TENANT FORCE", with(fenceForce), foreign, false, false},
		{"UNFENCE TENANT with the token of the fence", with(fenceUnset), fence, false, false},
		{"UNFENCE TENANT with another token", with(fenceUnset), foreign, false, true},
		{"UNFENCE TENANT of a tenant without a fence", with(fenceUnset), nil, false, true},
		{"UNFENCE TENANT FORCE without a token", without(fenceUnsetForce), foreign, false, false},
		{"UNFENCE TENANT FORCE with another token", with(fenceUnsetForce), foreign, false, true},
	}
	for _, tc := range cases {
		if got := fenceRefuses(tc.r, tc.f, tc.replayed); got != tc.want {
			t.Errorf("fenceRefuses of %s returned %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestCheckFenceTokenLeaksFindsAToken checks EL-1 on the fence tokens of the
// fixture: its commits and a state without them hold none, and a commit, a
// key or a value of the state, an error, and a log line with one or with
// its random part are violations.
func TestCheckFenceTokenLeaksFindsAToken(t *testing.T) {
	ops, commits, _ := loadScript(t, "fence_tenant")
	tok, _ := ops[fenceOpFence].Request.FenceToken.Get()
	if vs := CheckFenceTokenLeaks(ops, commits, history.Model{Tables: map[string]string{"k": "v"}}); len(vs) > 0 {
		t.Fatalf("CheckFenceTokenLeaks reported %v on the fixture", vs)
	}
	body := strings.TrimPrefix(tok, "osmia_fence_")
	leaky := slices.Clone(commits)
	leaky[0].Data = append(slices.Clone(leaky[0].Data), body...)
	wantViolation(t, "a commit with the random part of a token", CheckFenceTokenLeaks(ops, leaky, history.Model{}), "EL-1", "the random part of a fence_token")
	wantViolation(t, "a value of the state with a token", CheckFenceTokenLeaks(ops, commits, history.Model{Tables: map[string]string{"k": tok}}), "EL-1", "a fence_token")
	errOps := slices.Clone(ops)
	errOps[fenceOpRefusedBatch].Error = "the fence_token " + tok + " does not match"
	wantViolation(t, "an error with a token", CheckOutputLeaks(errOps, nil, nil), "EL-1", "a fence_token")
	wantViolation(t, "a log line with the random part of a token", CheckOutputLeaks(ops, nil, []LogLine{{Event: "x", Text: "a " + body}}), "EL-1", "the random part of a fence_token")
}

// TestCheckFencesReportsARefusedLoneSettlementOfATenantWithoutAFence checks
// that a lone settlement that failed with TENANT_FENCED names a tenant with
// a fence in the run.
func TestCheckFencesReportsARefusedLoneSettlementOfATenantWithoutAFence(t *testing.T) {
	ops, commits, shardOf := loadScript(t, "fence_tenant")
	refused := func(tn string) []history.ConsumeRecord {
		return []history.ConsumeRecord{{Index: 0, Kind: history.ConsumeSettle, Settle: &history.SettleRecord{
			Outcome: history.Fail, Reason: reasons.TenantFenced.Reason(), Actions: []history.Settlement{{Action: history.SettleAck, Tenant: tn}},
		}}}
	}
	tn, _ := ops[fenceOpFence].Request.Tenant.Get()
	c, err := CheckRunTransactions(ops, commits, shardOf, refused(tn))
	if err != nil {
		t.Fatal(err)
	}
	if vs := c.Violations(); len(vs) > 0 || c.Scenes()[SceneFenceRefusedSettle] == 0 {
		t.Errorf("a refused settlement of the fenced tenant: violations %v and the scenes %v", vs, c.Scenes())
	}
	c, err = CheckRunTransactions(ops, commits, shardOf, refused("tenant-z"))
	if err != nil {
		t.Fatal(err)
	}
	wantViolation(t, "a refused settlement of a tenant without a fence", c.Violations(), "TX-4", "has no fence in the run")
}
