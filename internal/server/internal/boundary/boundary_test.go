package boundary

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
)

func wantDBErr(t *testing.T, err error, want reasons.Error, limit string) {
	t.Helper()
	de, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		t.Fatalf("err = %v, want *dberr.Error(%s)", err, want.Reason())
	}
	if de.Reason() != want {
		t.Fatalf("reason = %s, want %s (err=%v)", de.Reason().Reason(), want.Reason(), err)
	}
	if limit != "" {
		if got, ok := de.Value(reasons.MetadataLimit); !ok || got != limit {
			t.Fatalf("metadata[%s] = (%q, %t), want (%q, true)", reasons.MetadataLimit.Name(), got, ok, limit)
		}
	}
}

func mustNormalize(t *testing.T, raw string) QualifiedObject {
	t.Helper()
	q, err := NormalizeObjectName("object", raw)
	if err != nil {
		t.Fatalf("NormalizeObjectName(%q): %v", raw, err)
	}
	return q
}

func mustTag(t *testing.T, raw string) opt.Val[ids.Tag] {
	t.Helper()
	tag, err := ids.ParseOptionalTag(raw)
	if err != nil {
		t.Fatalf("ParseOptionalTag(%q): %v", raw, err)
	}
	return tag
}

func TestNormalizeObjectNameAndTenantFilter(t *testing.T) {
	if got := mustNormalize(t, "jobs").Canonical(); got != "public.jobs" {
		t.Errorf("unqualified = %q, want public.jobs", got)
	}
	if got := mustNormalize(t, "app.jobs").Canonical(); got != "app.jobs" {
		t.Errorf("qualified = %q, want app.jobs", got)
	}
	if got := (QualifiedObject{}).Canonical(); got != "" {
		t.Errorf("zero QualifiedObject.Canonical() = %q, want empty", got)
	}
	for _, bad := range []string{"", "Jobs", "1jobs", "a.b.c", ".jobs", "public.", "a-b"} {
		if _, err := NormalizeObjectName("delivery target", bad); err == nil {
			t.Errorf("NormalizeObjectName(%q) succeeded, want INVALID_VALUE", bad)
		} else {
			wantDBErr(t, err, reasons.InvalidValue, "")
		}
	}

	shorthand, err := ParseTenantFilter("", "acme")
	if err != nil || shorthand.Type.IsSome() || shorthand.ID != "acme" {
		t.Fatalf("ParseTenantFilter shorthand = (%+v, %v), want unset type and acme", shorthand, err)
	}
	qual, err := ParseTenantFilter("ws", "ACME-01")
	if err != nil {
		t.Fatalf("ParseTenantFilter qualified: %v", err)
	}
	if typ, ok := qual.Type.Get(); !ok || typ.Canonical() != "public.ws" || qual.ID != "ACME-01" {
		t.Fatalf("ParseTenantFilter qualified = %+v, want public.ws / ACME-01", qual)
	}
	for _, tc := range []struct {
		typ, id string
	}{
		{"", ""},
		{"ws", ""},
		{"ws", "bad id"},
		{"BAD", "acme"},
		{"a.b.c", "acme"},
	} {
		if _, err := ParseTenantFilter(tc.typ, tc.id); err == nil {
			t.Errorf("ParseTenantFilter(%q, %q) succeeded, want INVALID_VALUE", tc.typ, tc.id)
		} else {
			wantDBErr(t, err, reasons.InvalidValue, "")
		}
	}
}

func TestTableValidation(t *testing.T) {
	tbl := New()
	validObj := mustNormalize(t, "w")
	cases := []struct {
		name string
		spec RuleSpec
		want reasons.Error
	}{
		{name: "missing count", spec: RuleSpec{Effect: TxConflictEffect{Target: TxAny}}, want: reasons.InvalidRequest},
		{name: "zero times", spec: RuleSpec{Count: TimesCount{N: 0}, Effect: TxConflictEffect{Target: TxAny}}, want: reasons.InvalidValue},
		{name: "missing effect", spec: RuleSpec{Count: UnlimitedCount{}}, want: reasons.InvalidRequest},
		{name: "unspecified conflict target", spec: RuleSpec{Count: UnlimitedCount{}, Effect: TxConflictEffect{}}, want: reasons.InvalidRequest},
		{name: "unspecified commit target", spec: RuleSpec{Count: UnlimitedCount{}, Effect: CommitUnknownEffect{Stage: StageBeforeCommit}}, want: reasons.InvalidRequest},
		{name: "unspecified commit stage", spec: RuleSpec{Count: UnlimitedCount{}, Effect: CommitUnknownEffect{Target: TxBatch}}, want: reasons.InvalidRequest},
		{name: "unspecified extend kind", spec: RuleSpec{Count: UnlimitedCount{}, Effect: ExtendBlockEffect{Target: validObj}}, want: reasons.InvalidRequest},
		{name: "empty extend target", spec: RuleSpec{Count: UnlimitedCount{}, Effect: ExtendBlockEffect{Kind: ExtendDelivery}}, want: reasons.InvalidValue},
		{name: "empty tenant id", spec: RuleSpec{Tenant: opt.Some(TenantFilter{}), Count: UnlimitedCount{}, Effect: TxConflictEffect{Target: TxAny}}, want: reasons.InvalidValue},
		{name: "empty tenant type", spec: RuleSpec{Tenant: opt.Some(TenantFilter{Type: opt.Some(QualifiedObject{}), ID: "acme"}), Count: UnlimitedCount{}, Effect: TxConflictEffect{Target: TxAny}}, want: reasons.InvalidValue},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := tbl.Add(tc.spec); err == nil {
				t.Fatalf("Add succeeded, want %s", tc.want.Reason())
			} else {
				wantDBErr(t, err, tc.want, "")
			}
		})
	}
	if tbl.HasActive() || tbl.Count() != 0 {
		t.Fatalf("invalid adds mutated table: active=%t count=%d", tbl.HasActive(), tbl.Count())
	}
}

func TestTableSkipTimesUnlimitedPriorityAndLifecycle(t *testing.T) {
	tbl := New()
	tagA := mustTag(t, "checkout.pay")
	tagB := mustTag(t, "other")

	r1, err := tbl.Add(RuleSpec{
		Skip:   1,
		Count:  TimesCount{N: 1},
		Effect: TxConflictEffect{Target: TxInteractive, Tag: tagA},
	})
	if err != nil || r1.ID != 1 {
		t.Fatalf("Add r1 = (%+v, %v)", r1, err)
	}
	r2, err := tbl.Add(RuleSpec{
		Count:  UnlimitedCount{},
		Effect: TxConflictEffect{Target: TxAny, Tag: tagA},
	})
	if err != nil || r2.ID != 2 {
		t.Fatalf("Add r2 = (%+v, %v)", r2, err)
	}

	// Non-matching target/tag skips both rules.
	if err := tbl.MatchPreCommit(TxBatch, nil, tagB); err != nil {
		t.Fatalf("non-matching MatchPreCommit = %v", err)
	}
	// First interactive tagA hit is consumed by r1's skip; r2 must NOT fire.
	if err := tbl.MatchPreCommit(TxInteractive, nil, tagA); err != nil {
		t.Fatalf("skipped MatchPreCommit = %v", err)
	}
	// Second interactive tagA hit fires and exhausts r1.
	wantDBErr(t, tbl.MatchPreCommit(TxInteractive, nil, tagA), reasons.TxConflict, "")
	// Third interactive tagA hit passes exhausted r1 and fires unlimited r2.
	wantDBErr(t, tbl.MatchPreCommit(TxInteractive, nil, tagA), reasons.TxConflict, "")
	// Batch tagA hit skips interactive r1 and fires TxAny r2.
	wantDBErr(t, tbl.MatchPreCommit(TxBatch, nil, tagA), reasons.TxConflict, "")

	listed := tbl.List()
	if len(listed) != 2 {
		t.Fatalf("len(List) = %d, want 2", len(listed))
	}
	if listed[0].ID != 1 || listed[0].SkippedCount != 1 || listed[0].MatchedCount != 1 || !listed[0].Exhausted {
		t.Errorf("rule 1 = %+v, want skipped=1 matched=1 exhausted=true", listed[0])
	}
	if listed[1].ID != 2 || listed[1].SkippedCount != 0 || listed[1].MatchedCount != 2 || listed[1].Exhausted {
		t.Errorf("rule 2 = %+v, want skipped=0 matched=2 exhausted=false", listed[1])
	}
	if !tbl.HasActive() || tbl.Count() != 2 {
		t.Fatalf("active=%t count=%d, want true and 2", tbl.HasActive(), tbl.Count())
	}

	// Remove validation and active counter decrement.
	wantDBErr(t, tbl.Remove(0), reasons.InvalidValue, "")
	err = tbl.Remove(99)
	wantDBErr(t, err, reasons.ObjectNotFound, "")
	if de, _ := errors.AsType[*dberr.Error](err); de != nil {
		if got, has := de.Value(reasons.MetadataObjectType); has {
			t.Errorf("Remove missing metadata[%s] = %q, want absent", reasons.MetadataObjectType.Name(), got)
		}
	}
	if err := tbl.Remove(r2.ID); err != nil {
		t.Fatalf("Remove r2: %v", err)
	}
	if tbl.HasActive() || tbl.Count() != 1 {
		t.Fatalf("after removing sole active rule: active=%t count=%d, want false and 1", tbl.HasActive(), tbl.Count())
	}

	// Clear resets rules and active count while keeping nextID monotonic.
	tbl.Clear()
	if tbl.HasActive() || tbl.Count() != 0 {
		t.Fatalf("after Clear: active=%t count=%d, want false and 0", tbl.HasActive(), tbl.Count())
	}
	r3, err := tbl.Add(RuleSpec{
		Count:  TimesCount{N: 1},
		Effect: CommitUnknownEffect{Target: TxBatch, Stage: StageAfterCommit},
	})
	if err != nil || r3.ID != 3 {
		t.Fatalf("Add after Clear = (%+v, %v), want rule_id=3", r3, err)
	}
	if err := tbl.MatchPreCommit(TxBatch, nil, opt.None[ids.Tag]()); err != nil {
		t.Fatalf("AFTER_COMMIT rule fired on MatchPreCommit: %v", err)
	}
	wantDBErr(t, tbl.MatchAfterCommit(TxBatch, nil, opt.None[ids.Tag]()), reasons.CommitResultUnknown, "")
	if tbl.HasActive() {
		t.Fatal("HasActive after exhausting final rule = true, want false")
	}
}

func TestTableCapTenantFiltersAndExtend(t *testing.T) {
	tbl := New()
	tf, err := ParseTenantFilter("ws", "acme")
	if err != nil {
		t.Fatalf("ParseTenantFilter: %v", err)
	}
	target := mustNormalize(t, "jobs")

	for i := range MaxRules {
		var count CountPolicy = TimesCount{N: 1}
		if i == 0 {
			count = UnlimitedCount{}
		}
		if _, err := tbl.Add(RuleSpec{
			Tenant: opt.Some(tf),
			Count:  count,
			Effect: ExtendBlockEffect{Kind: ExtendDelivery, Target: target},
		}); err != nil {
			t.Fatalf("Add rule %d: %v", i+1, err)
		}
	}
	wantDBErr(t, func() error {
		_, err := tbl.Add(RuleSpec{
			Count:  UnlimitedCount{},
			Effect: TxConflictEffect{Target: TxAny},
		})
		return err
	}(), reasons.SizeLimitExceeded, "test_boundary_rules")
	if tbl.Count() != MaxRules {
		t.Fatalf("Count = %d, want %d", tbl.Count(), MaxRules)
	}

	filters := tbl.ActiveTenantFilters()
	if len(filters) != 1 || filters[0] != tf {
		t.Fatalf("ActiveTenantFilters = %+v, want [%+v]", filters, tf)
	}

	// Wrong target, wrong kind, and unmatched tenant do not fire.
	if err := tbl.MatchExtend(ExtendScheduled, target, []TenantFilter{tf}); err != nil {
		t.Fatalf("wrong kind matched: %v", err)
	}
	if err := tbl.MatchExtend(ExtendDelivery, mustNormalize(t, "other"), []TenantFilter{tf}); err != nil {
		t.Fatalf("wrong target matched: %v", err)
	}
	if err := tbl.MatchExtend(ExtendDelivery, target, nil); err != nil {
		t.Fatalf("unmatched tenant matched: %v", err)
	}
	wantDBErr(t, tbl.MatchExtend(ExtendDelivery, target, []TenantFilter{tf}), reasons.LeaderUnavailable, "")

	// Exhausting a tenant-filtered rule drops it from ActiveTenantFilters.
	tbl.Clear()
	if _, err := tbl.Add(RuleSpec{
		Tenant: opt.Some(tf),
		Count:  TimesCount{N: 1},
		Effect: CommitUnknownEffect{Target: TxBatch, Stage: StageBeforeCommit},
	}); err != nil {
		t.Fatalf("Add before-commit rule: %v", err)
	}
	wantDBErr(t, tbl.MatchPreCommit(TxBatch, []TenantFilter{tf}, opt.None[ids.Tag]()), reasons.CommitResultUnknown, "")
	if got := tbl.ActiveTenantFilters(); len(got) != 0 {
		t.Fatalf("ActiveTenantFilters after exhaustion = %+v, want empty", got)
	}
	// Exhausted entry still counts toward MaxRules until removed or cleared.
	if tbl.Count() != 1 {
		t.Fatalf("Count with exhausted rule = %d, want 1", tbl.Count())
	}

	// Removing an exhausted rule leaves remaining active rules enabled.
	ex, err := tbl.Add(RuleSpec{
		Count:  TimesCount{N: 1},
		Effect: TxConflictEffect{Target: TxAny},
	})
	if err != nil {
		t.Fatalf("Add exhausted candidate: %v", err)
	}
	if _, err := tbl.Add(RuleSpec{
		Count:  UnlimitedCount{},
		Effect: TxConflictEffect{Target: TxAny},
	}); err != nil {
		t.Fatalf("Add active keeper: %v", err)
	}
	wantDBErr(t, tbl.MatchPreCommit(TxBatch, nil, opt.None[ids.Tag]()), reasons.TxConflict, "")
	if err := tbl.Remove(ex.ID); err != nil {
		t.Fatalf("Remove exhausted rule: %v", err)
	}
	if !tbl.HasActive() {
		t.Fatal("HasActive after removing exhausted rule = false, want true")
	}
	wantDBErr(t, tbl.MatchPreCommit(TxBatch, nil, opt.None[ids.Tag]()), reasons.TxConflict, "")
}
