package fencecheck

import (
	"bytes"
	"crypto/sha256"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

func TestFenceRefusesFollowsTheRulesOfTheFences(t *testing.T) {
	mine, other := sha256.Sum256([]byte("mine")), sha256.Sum256([]byte("other"))
	fence := opt.Some(keyspace.TenantFence{FenceID: [16]byte{1}, TokenDigest: mine})
	foreign := opt.Some(keyspace.TenantFence{FenceID: [16]byte{2}, TokenDigest: other})
	none := opt.None[keyspace.TenantFence]()
	with := func(kind fenceKind) fenceRequest { return fenceRequest{kind: kind, digest: mine, token: true} }
	without := func(kind fenceKind) fenceRequest { return fenceRequest{kind: kind} }
	replace := with(fenceReplace)
	replace.replaceID, replace.hasID = [16]byte{2}, true
	cases := []struct {
		name     string
		r        fenceRequest
		f        opt.Val[keyspace.TenantFence]
		replayed bool
		want     bool
	}{
		{"a request without a token of a tenant without a fence", without(fenceNone), none, false, false},
		{"a request with a token of a tenant without a fence", with(fenceNone), none, false, true},
		{"a request with the token of the fence", with(fenceNone), fence, false, false},
		{"a request with another token", with(fenceNone), foreign, false, true},
		{"a request without a token of a fenced tenant", without(fenceNone), fence, false, true},
		{"a replay with the token of a tenant without a fence", with(fenceNone), none, true, false},
		{"a replay with another token than the fence", with(fenceNone), foreign, true, true},
		{"FENCE TENANT of a tenant without a fence", with(fenceSet), none, false, false},
		{"FENCE TENANT with the token of the fence", with(fenceSet), fence, false, false},
		{"FENCE TENANT with another token than the fence", with(fenceSet), foreign, false, true},
		{"FENCE TENANT REPLACE of the fence ID of the fence", replace, foreign, false, false},
		{"FENCE TENANT REPLACE of another fence ID", replace, fence, false, true},
		{"FENCE TENANT REPLACE of a tenant without a fence", replace, none, false, true},
		{"FENCE TENANT FORCE", with(fenceForce), foreign, false, false},
		{"UNFENCE TENANT with the token of the fence", with(fenceUnset), fence, false, false},
		{"UNFENCE TENANT with another token", with(fenceUnset), foreign, false, true},
		{"UNFENCE TENANT of a tenant without a fence", with(fenceUnset), none, false, true},
		{"UNFENCE TENANT FORCE without a token", without(fenceUnsetForce), foreign, false, false},
		{"UNFENCE TENANT FORCE with another token", with(fenceUnsetForce), foreign, false, true},
	}
	for _, tc := range cases {
		if got := fenceRefuses(tc.r, tc.f, tc.replayed); got != tc.want {
			t.Errorf("fenceRefuses of %s returned %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestFenceCallerTokenNameValidation(t *testing.T) {
	digest := sha256.Sum256([]byte("tok"))
	adminCaller, err := keyspace.NewFenceCaller(opt.Some("admin"), opt.None[string](), opt.None[string]())
	if err != nil {
		t.Fatal(err)
	}
	opsCaller, err := keyspace.NewFenceCaller(opt.Some("ops"), opt.None[string](), opt.None[string]())
	if err != nil {
		t.Fatal(err)
	}
	makeFence := func(caller keyspace.FenceCaller) opt.Val[keyspace.TenantFence] {
		return opt.Some(keyspace.TenantFence{FenceID: [16]byte{1}, TokenDigest: digest, Caller: caller})
	}
	cases := []struct {
		name     string
		reqTok   opt.Val[string]
		caller   keyspace.FenceCaller
		wantFail bool
	}{
		{"both admin", opt.Some("admin"), adminCaller, false},
		{"both absent", opt.None[string](), keyspace.FenceCaller{}, false},
		{"mismatched name", opt.Some("admin"), opsCaller, true},
		{"missing when authenticated", opt.Some("admin"), keyspace.FenceCaller{}, true},
		{"present when unauthenticated", opt.None[string](), adminCaller, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := &checkcore.HistoryIndex{
				Ops: []history.Op{{
					ID:      0,
					Outcome: history.OK,
					Request: &history.Request{
						Tenant:     opt.Some("t0"),
						FenceToken: opt.Some("tok"),
						TokenName:  tc.reqTok,
						Body:       history.ExecuteTxRequest{Steps: []history.Step{{SQL: "FENCE TENANT FORCE"}}},
					},
				}},
			}
			// Exercise checkFenceWrite directly.
			c := NewChecker(sqlmodel.DefaultTenantLayout())
			var f checkcore.Findings
			fr := fenceRequest{kind: fenceForce, digest: digest, token: true, tokenName: tc.reqTok}
			c.checkFenceWrite(h, &f, 1, 0, "t0", fr, "t0", opt.None[keyspace.TenantFence](), makeFence(tc.caller))
			hasViol := len(f.Violations()) > 0
			if hasViol != tc.wantFail {
				t.Errorf("checkFenceWrite(%s) violations=%v, wantFail=%t", tc.name, f.Violations(), tc.wantFail)
			}
			if tc.wantFail && !strings.Contains(f.Violations()[0].Message, "token_name") {
				t.Errorf("checkFenceWrite(%s) message=%q, want token_name", tc.name, f.Violations()[0].Message)
			}

			// Exercise claimFenceWrite with unmarked entry matching.
			// Populate parsed statement for fenceRequestOf.
			c2 := NewChecker(sqlmodel.DefaultTenantLayout())
			var f2 checkcore.Findings
			idem := &checkcore.IdempotencyIndex{Marker: []int64{0}}
			p, err := syntax.Parse("FENCE TENANT FORCE")
			if err != nil {
				t.Fatal(err)
			}
			h.Statements = [][]syntax.Statement{{p.Statement}}
			c2.claimFenceWrite(h, idem, &f2, 1, "t0", opt.None[keyspace.TenantFence](), makeFence(tc.caller))
			if (len(f2.Violations()) > 0) != tc.wantFail {
				t.Errorf("claimFenceWrite(%s) violations=%v, wantFail=%t", tc.name, f2.Violations(), tc.wantFail)
			}
		})
	}
}

func TestFenceCallerJWTMatchesAcrossCrashTruncatedPrefix(t *testing.T) {
	digest := sha256.Sum256([]byte("jwt-fence-tok"))
	jwtCaller, err := keyspace.NewFenceCaller(opt.None[string](), opt.Some("portal_auth"), opt.Some("user-sub-42"))
	if err != nil {
		t.Fatal(err)
	}
	wrongIssuerCaller, err := keyspace.NewFenceCaller(opt.None[string](), opt.Some("other_auth"), opt.Some("user-sub-42"))
	if err != nil {
		t.Fatal(err)
	}
	wrongSubCaller, err := keyspace.NewFenceCaller(opt.None[string](), opt.Some("portal_auth"), opt.Some("other-sub"))
	if err != nil {
		t.Fatal(err)
	}
	staticCaller, err := keyspace.NewFenceCaller(opt.Some("ops"), opt.None[string](), opt.None[string]())
	if err != nil {
		t.Fatal(err)
	}

	// Simulate crash-truncated history: InvokeRequest + Step, no EndRequest.
	req := history.Request{
		EntryPoint: history.EntryGRPC,
		Life:       0,
		Tenant:     opt.Some("t0"),
		FenceToken: opt.Some("jwt-fence-tok"),
		RoleNames:  []string{"ops"},
		JWTCredential: history.JWTCredential{
			TokenIssuerID:    opt.Some[uint64](15),
			IssuerGeneration: opt.Some[uint64](1),
			TokenIssuerName:  opt.Some("portal_auth"),
			Subject:          opt.Some("user-sub-42"),
			BoundTenant:      opt.Some(history.TenantRef{Type: "public.h_tenant", ID: "t0"}),
			ExpiresAtMicros:  opt.Some[int64](4_102_444_800_000_000),
		},
		Body: history.TransactionRequest{},
	}
	prefix := []history.Event{
		{Index: 0, Op: 0, Worker: 0, Kind: history.InvokeRequestEvent{Request: req}},
		{Index: 1, Op: 0, Worker: 0, Kind: history.StepEvent{Step: history.Step{SQL: "FENCE TENANT FORCE"}}},
	}
	var buf bytes.Buffer
	if err := history.WriteHistory(&buf, prefix); err != nil {
		t.Fatal(err)
	}
	decoded, err := history.ReadHistory(&buf)
	if err != nil {
		t.Fatal(err)
	}
	ops, err := history.Ops(decoded)
	if err != nil {
		t.Fatal(err)
	}
	if ops[0].Outcome != history.Unknown || ops[0].Ended != -1 {
		t.Fatalf("expected crash-truncated Unknown op, got %+v", ops[0])
	}
	parsed, perr := syntax.Parse("FENCE TENANT FORCE")
	if perr != nil {
		t.Fatal(perr)
	}
	h := &checkcore.HistoryIndex{
		Ops:        ops,
		Statements: [][]syntax.Statement{{parsed.Statement}},
	}
	fenceKey, err := keyspace.TenantFenceKey(sqlmodel.DefaultTenantLayout().Keyspace("t0"))
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name     string
		caller   keyspace.FenceCaller
		wantSub  string
		wantFail bool
	}{
		{"matching JWT caller", jwtCaller, "", false},
		{"wrong issuer name", wrongIssuerCaller, "token_issuer_name", true},
		{"wrong subject", wrongSubCaller, "different subject", true},
		{"static caller instead of JWT", staticCaller, "token_name", true},
		{"empty caller instead of JWT", keyspace.FenceCaller{}, "token_issuer_name", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tf := keyspace.TenantFence{FenceID: [16]byte{7}, TokenDigest: digest, Caller: tc.caller}
			writes := []checkcore.FenceWrite{{Key: string(fenceKey), Value: keyspace.EncodeTenantFence(tf)}}
			// Marked entry check.
			c := NewChecker(sqlmodel.DefaultTenantLayout())
			var f checkcore.Findings
			c.Apply(h, &checkcore.IdempotencyIndex{Marker: []int64{0}}, &f, 1, 0, writes, nil)
			if (len(f.Violations()) > 0) != tc.wantFail {
				t.Fatalf("Apply(marked) violations=%v, wantFail=%t", f.Violations(), tc.wantFail)
			}
			if tc.wantFail && !strings.Contains(f.Violations()[0].Message, tc.wantSub) {
				t.Errorf("Apply(marked) message=%q, want substring %q", f.Violations()[0].Message, tc.wantSub)
			}
			// Unmarked entry claim check across crash-truncated op (Outcome=Unknown).
			c2 := NewChecker(sqlmodel.DefaultTenantLayout())
			var f2 checkcore.Findings
			c2.Apply(h, &checkcore.IdempotencyIndex{Marker: []int64{0}}, &f2, 1, -1, writes, nil)
			if (len(f2.Violations()) > 0) != tc.wantFail {
				t.Fatalf("Apply(unmarked) violations=%v, wantFail=%t", f2.Violations(), tc.wantFail)
			}
		})
	}
}

func TestCheckWatchesTN4TerminationAndInFlightFrames(t *testing.T) {
	digest := sha256.Sum256([]byte("fence-secret-1"))
	wrongDigest := sha256.Sum256([]byte("fence-secret-2"))
	fenceKey, err := keyspace.TenantFenceKey(sqlmodel.DefaultTenantLayout().Keyspace("t0"))
	if err != nil {
		t.Fatal(err)
	}
	tf := keyspace.TenantFence{FenceID: [16]byte{9}, TokenDigest: digest}
	parsed, perr := syntax.Parse("FENCE TENANT FORCE")
	if perr != nil {
		t.Fatal(perr)
	}
	h := &checkcore.HistoryIndex{
		Ops: []history.Op{{
			ID:      0,
			Outcome: history.OK,
			Invoked: 2,
			Ended:   4,
			Request: &history.Request{
				Tenant:     opt.Some("t0"),
				FenceToken: opt.Some("fence-secret-1"),
				Body:       history.ExecuteTxRequest{Steps: []history.Step{{SQL: "FENCE TENANT FORCE"}}},
			},
		}},
		Statements: [][]syntax.Statement{{parsed.Statement}},
		CommitOp:   map[logentry.LSN]int{10: 0},
	}
	c := NewChecker(sqlmodel.DefaultTenantLayout())
	var f0 checkcore.Findings
	c.Apply(h, &checkcore.IdempotencyIndex{Marker: []int64{0}}, &f0, 10, 0, []checkcore.FenceWrite{{Key: string(fenceKey), Value: keyspace.EncodeTenantFence(tf)}}, nil)
	if len(f0.Violations()) != 0 {
		t.Fatalf("Apply fence setup violations = %+v", f0.Violations())
	}

	// Clean: terminated with TENANT_FENCED before post-fence mark 6.
	var fClean checkcore.Findings
	c.CheckWatches(h, &fClean, []ActiveWatch{
		{WatchID: 1, Tenant: "t0", WatchingAt: opt.Some(1), EndedMark: opt.Some(4), EndedReason: opt.Some("TENANT_FENCED"), PostFenceMark: opt.Some(6)},
		{WatchID: 2, Tenant: "t0", FenceDigest: opt.Some(digest), WatchingAt: opt.Some(1), FrameMarks: []int{5}, PostFenceMark: opt.Some(6)},
	})
	if len(fClean.Violations()) != 0 {
		t.Fatalf("clean CheckWatches violations = %+v", fClean.Violations())
	}

	// Violated: active past post-fence mark, wrong reason, and CHANGED after fence.
	var fBad checkcore.Findings
	c.CheckWatches(h, &fBad, []ActiveWatch{
		{WatchID: 3, Tenant: "t0", WatchingAt: opt.Some(1), PostFenceMark: opt.Some(6)},
		{WatchID: 4, Tenant: "t0", FenceDigest: opt.Some(wrongDigest), WatchingAt: opt.Some(1), ChangedMarks: []int{5}, EndedMark: opt.Some(5), EndedReason: opt.Some("OK"), PostFenceMark: opt.Some(6)},
	})
	if len(fBad.Violations()) < 3 {
		t.Fatalf("expected >= 3 TN-4 violations, got %+v", fBad.Violations())
	}
	for _, v := range fBad.Violations() {
		if v.Invariant != "TN-4" {
			t.Errorf("unexpected invariant %q: %s", v.Invariant, v.Message)
		}
	}
}

func TestCheckWatchesTN4RulesAndNegativeControls(t *testing.T) {
	digest := sha256.Sum256([]byte("fence-secret-1"))
	fenceKey, err := keyspace.TenantFenceKey(sqlmodel.DefaultTenantLayout().Keyspace("t0"))
	if err != nil {
		t.Fatal(err)
	}
	tf := keyspace.TenantFence{FenceID: [16]byte{9}, TokenDigest: digest}
	parsed, perr := syntax.Parse("FENCE TENANT FORCE")
	if perr != nil {
		t.Fatal(perr)
	}
	setup := func(oc history.Outcome) (*Checker, *checkcore.HistoryIndex) {
		h := &checkcore.HistoryIndex{
			Ops: []history.Op{{
				ID:      0,
				Outcome: oc,
				Invoked: 2,
				Ended:   4,
				Request: &history.Request{
					Tenant:     opt.Some("t0"),
					FenceToken: opt.Some("fence-secret-1"),
					Body:       history.ExecuteTxRequest{Steps: []history.Step{{SQL: "FENCE TENANT FORCE"}}},
				},
			}},
			Statements: [][]syntax.Statement{{parsed.Statement}},
			CommitOp:   map[logentry.LSN]int{10: 0},
		}
		c := NewChecker(sqlmodel.DefaultTenantLayout())
		var f0 checkcore.Findings
		c.Apply(h, &checkcore.IdempotencyIndex{Marker: []int64{0}}, &f0, 10, 0, []checkcore.FenceWrite{{Key: string(fenceKey), Value: keyspace.EncodeTenantFence(tf)}}, nil)
		if len(f0.Violations()) != 0 {
			t.Fatalf("Apply setup violations = %+v", f0.Violations())
		}
		return &c, h
	}

	cases := []struct {
		name       string
		outcome    history.Outcome
		watch      ActiveWatch
		wantCount  int
		wantSubstr string
		wantScene  uint64
	}{
		{
			name:      "clean_eviction_credits_watch_scene_not_query_scene",
			outcome:   history.OK,
			watch:     ActiveWatch{WatchID: 1, Tenant: "t0", WatchingAt: opt.Some(1), EndedMark: opt.Some(4), EndedReason: opt.Some("TENANT_FENCED"), PostFenceMark: opt.Some(6)},
			wantCount: 0,
			wantScene: 1,
		},
		{
			name:       "entry_refusal_tokenless_watching_after_fence",
			outcome:    history.OK,
			watch:      ActiveWatch{WatchID: 2, Tenant: "t0", WatchingAt: opt.Some(5), FrameMarks: []int{5, 8}, ChangedMarks: []int{8}, PostFenceMark: opt.Some(6)},
			wantCount:  1,
			wantSubstr: "entered WATCHING",
		},
		{
			name:      "pre_fence_changed_and_end_during_inflight_fence_excluded",
			outcome:   history.OK,
			watch:     ActiveWatch{WatchID: 3, Tenant: "t0", WatchingAt: opt.Some(1), FrameMarks: []int{3}, ChangedMarks: []int{3}, EndedMark: opt.Some(3), PostFenceMark: opt.Some(6)},
			wantCount: 0,
		},
		{
			name:       "unknown_fence_outcome_with_committed_wal_still_checked",
			outcome:    history.Unknown,
			watch:      ActiveWatch{WatchID: 4, Tenant: "t0", WatchingAt: opt.Some(1), ChangedMarks: []int{8}, PostFenceMark: opt.Some(6)},
			wantCount:  2,
			wantSubstr: "CHANGED",
		},
		{
			name:       "open_watch_without_post_fence_mark_violates",
			outcome:    history.OK,
			watch:      ActiveWatch{WatchID: 5, Tenant: "t0", WatchingAt: opt.Some(1)},
			wantCount:  1,
			wantSubstr: "without terminating",
		},
		{
			name:       "ended_after_post_fence_mark_violates",
			outcome:    history.OK,
			watch:      ActiveWatch{WatchID: 6, Tenant: "t0", WatchingAt: opt.Some(1), EndedMark: opt.Some(8), EndedReason: opt.Some("TENANT_FENCED"), PostFenceMark: opt.Some(6)},
			wantCount:  1,
			wantSubstr: "after post-fence mark",
		},
		{
			name:      "pre_fence_changed_lsn_recorded_after_fence_reply_excluded",
			outcome:   history.OK,
			watch:     ActiveWatch{WatchID: 7, Tenant: "t0", WatchingAt: opt.Some(1), FrameMarks: []int{1, 5}, ChangedMarks: []int{5}, ChangedLSN: opt.Some[logentry.LSN](5), EndedMark: opt.Some(6), PostFenceMark: opt.Some(8)},
			wantCount: 0,
		},
		{
			name:      "missing_watching_at_does_not_credit_scene",
			outcome:   history.OK,
			watch:     ActiveWatch{WatchID: 8, Tenant: "t0", WatchingAt: opt.None[int](), EndedMark: opt.Some(5), EndedReason: opt.Some("TENANT_FENCED"), PostFenceMark: opt.Some(8)},
			wantCount: 0,
			wantScene: 0,
		},
		{
			name:       "changed_lsn_at_or_after_fence_with_early_mark_violates",
			outcome:    history.OK,
			watch:      ActiveWatch{WatchID: 9, Tenant: "t0", WatchingAt: opt.Some(1), ChangedMarks: []int{3}, ChangedLSN: opt.Some[logentry.LSN](10), EndedMark: opt.Some(5), EndedReason: opt.Some("TENANT_FENCED"), PostFenceMark: opt.Some(8)},
			wantCount:  1,
			wantSubstr: "at LSN",
		},
		{
			name:       "non_changed_frame_after_fence_end_violates",
			outcome:    history.OK,
			watch:      ActiveWatch{WatchID: 10, Tenant: "t0", WatchingAt: opt.Some(1), FrameMarks: []int{5}, EndedMark: opt.Some(5), EndedReason: opt.Some("TENANT_FENCED"), PostFenceMark: opt.Some(8)},
			wantCount:  1,
			wantSubstr: "delivered a frame at mark",
		},
		{
			name:       "probe_n5_entry_refusal_beats_old_changed_lsn",
			outcome:    history.OK,
			watch:      ActiveWatch{WatchID: 11, Tenant: "t0", WatchingAt: opt.Some(5), ChangedLSN: opt.Some[logentry.LSN](5), FrameMarks: []int{5}, PostFenceMark: opt.Some(6)},
			wantCount:  1,
			wantSubstr: "entered WATCHING",
		},
		{
			name:       "watching_at_fence_end_not_excluded_by_old_changed_lsn",
			outcome:    history.OK,
			watch:      ActiveWatch{WatchID: 12, Tenant: "t0", WatchingAt: opt.Some(4), ChangedLSN: opt.Some[logentry.LSN](5), ChangedMarks: []int{5}, EndedMark: opt.Some(6), EndedReason: opt.Some("TENANT_FENCED"), PostFenceMark: opt.Some(8)},
			wantCount:  1,
			wantSubstr: "delivered a CHANGED frame at mark 5",
		},
		{
			name:      "immediate_changed_lsn_without_watching_excluded",
			outcome:   history.OK,
			watch:     ActiveWatch{WatchID: 13, Tenant: "t0", ChangedLSN: opt.Some[logentry.LSN](5), ChangedMarks: []int{5}, EndedMark: opt.Some(6), PostFenceMark: opt.Some(8)},
			wantCount: 0,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, h := setup(tc.outcome)
			var f checkcore.Findings
			c.CheckWatches(h, &f, []ActiveWatch{tc.watch})
			vs := f.Violations()
			if len(vs) != tc.wantCount {
				t.Fatalf("violations = %+v (len %d), want %d", vs, len(vs), tc.wantCount)
			}
			for _, v := range vs {
				if v.Invariant != "TN-4" {
					t.Fatalf("unexpected invariant %q: %s", v.Invariant, v.Message)
				}
			}
			if tc.wantSubstr != "" && !strings.Contains(vs[0].Message, tc.wantSubstr) {
				t.Fatalf("violation message = %q, want substring %q", vs[0].Message, tc.wantSubstr)
			}
			if got := f.Scenes()[SceneFenceEvictedWatch]; got != tc.wantScene {
				t.Fatalf("SceneFenceEvictedWatch = %d, want %d", got, tc.wantScene)
			}
			if got := f.Scenes()[SceneFenceRefusedQuery]; got != 0 {
				t.Fatalf("SceneFenceRefusedQuery = %d, want 0 (Watch must not credit Query scene)", got)
			}
		})
	}
}
