// Package boundary owns the in-memory Layer-1 boundary injection rule table
// used by TestService in --in-memory mode.
//
// # Invariants
//
//   - Table.mu is a leaf lock. Callers never hold it across QueryProcessor,
//     catalog lookups, or stream I/O.
//   - Table.active equals the exact count of non-exhausted entries in
//     Table.rules and is updated only while holding Table.mu. HasActive reads
//     Table.active without locking.
//   - Table.nextID increases monotonically across Add calls. Clear empties
//     Table.rules and resets Table.active to zero without resetting nextID.
//   - len(Table.rules), counting both active and exhausted entries, never
//     exceeds MaxRules.
//   - Table.rules is kept in ascending RuleID order. Each matching call
//     updates only the first matching non-exhausted rule, including when that
//     rule is still skipping initial matches.
//   - Exhausted entries remain in Table.rules until removed by Remove or
//     cleared by Clear.
package boundary

import (
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// MaxRules is the maximum number of registered boundary rules per instance,
// counting both active and exhausted entries.
const MaxRules = 64

// RuleID uniquely identifies a boundary rule within one Table instance.
type RuleID uint64

// QualifiedObject is a validated <namespace>.<name> object identifier.
// Unqualified input names normalize to the "public" namespace.
type QualifiedObject struct {
	canonical string
}

// NormalizeObjectName validates raw as <namespace>.<name> or <name> (defaulting
// unqualified names to "public"). kind describes the object in error messages.
func NormalizeObjectName(kind dberr.ConstMsg, raw string) (QualifiedObject, error) {
	schema, name, qualified := strings.Cut(raw, ".")
	if !qualified {
		schema, name = "public", raw
	}
	if err := types.CheckName("namespace", schema); err != nil {
		return QualifiedObject{}, err
	}
	if err := types.CheckName(kind, name); err != nil {
		return QualifiedObject{}, err
	}
	return QualifiedObject{canonical: schema + "." + name}, nil
}

// Valid reports whether q holds a validated <namespace>.<name> identifier.
func (q QualifiedObject) Valid() bool {
	return q.canonical != ""
}

// Canonical returns "<namespace>.<name>", or "" for the zero QualifiedObject.
func (q QualifiedObject) Canonical() string {
	return q.canonical
}

// TenantFilter matches requests for one tenant. When Type is unset, ID matches
// the instance's sole tenant type.
type TenantFilter struct {
	Type opt.Val[QualifiedObject]
	ID   string
}

// ParseTenantFilter validates rawType (optional, normalized to public.<type>
// when unqualified) and rawID (required, validated against tenant ID rules).
func ParseTenantFilter(rawType, rawID string) (TenantFilter, error) {
	if err := types.CheckTenantID(rawID, dberr.Sprintf("the id of tenant in BoundaryRuleSpec")); err != nil {
		return TenantFilter{}, err
	}
	if rawType == "" {
		return TenantFilter{ID: rawID}, nil
	}
	norm, err := NormalizeObjectName("tenant type", rawType)
	if err != nil {
		return TenantFilter{}, err
	}
	return TenantFilter{Type: opt.Some(norm), ID: rawID}, nil
}

// TxTarget selects which write transaction RPC shapes match a rule.
type TxTarget uint8

const (
	// TxAny matches both interactive and batch write transactions.
	TxAny TxTarget = iota + 1
	// TxInteractive matches only interactive Transaction streams.
	TxInteractive
	// TxBatch matches only batch ExecuteTx calls.
	TxBatch
)

func (t TxTarget) valid() bool {
	return t == TxAny || t == TxInteractive || t == TxBatch
}

func (t TxTarget) matches(actual TxTarget) bool {
	return t == TxAny || t == actual
}

// CommitStage selects when COMMIT_RESULT_UNKNOWN is injected relative to
// durable commit.
type CommitStage uint8

const (
	// StageBeforeCommit fails before commit without recording idempotency_key.
	StageBeforeCommit CommitStage = iota + 1
	// StageAfterCommit fails after durable commit with idempotency_key recorded.
	StageAfterCommit
)

func (s CommitStage) valid() bool {
	return s == StageBeforeCommit || s == StageAfterCommit
}

// ExtendKind selects which ExtendRequest target branch matches a rule.
type ExtendKind uint8

const (
	// ExtendDelivery matches ExtendRequest.delivery.
	ExtendDelivery ExtendKind = iota + 1
	// ExtendScheduled matches ExtendRequest.scheduled.
	ExtendScheduled
)

func (k ExtendKind) valid() bool {
	return k == ExtendDelivery || k == ExtendScheduled
}

// CountPolicy controls how many times a rule fires after its skip count.
//
//sumtype:decl
type CountPolicy interface {
	countPolicy()
}

// TimesCount fires exactly N times (N > 0), then marks the rule exhausted.
type TimesCount struct {
	N uint32
}

func (TimesCount) countPolicy() {}

// UnlimitedCount keeps firing until the rule is removed or cleared.
type UnlimitedCount struct{}

func (UnlimitedCount) countPolicy() {}

// Effect selects the Layer-1 failure injected when a rule fires.
//
//sumtype:decl
type Effect interface {
	effect()
}

// TxConflictEffect aborts a matching write transaction before commit with
// TX_CONFLICT.
type TxConflictEffect struct {
	Target TxTarget
	Tag    opt.Val[ids.Tag]
}

func (TxConflictEffect) effect() {}

// CommitUnknownEffect fails a matching write transaction with
// COMMIT_RESULT_UNKNOWN at Stage.
type CommitUnknownEffect struct {
	Target TxTarget
	Stage  CommitStage
	Tag    opt.Val[ids.Tag]
}

func (CommitUnknownEffect) effect() {}

// ExtendBlockEffect refuses matching Extend requests with LEADER_UNAVAILABLE.
type ExtendBlockEffect struct {
	Kind   ExtendKind
	Target QualifiedObject
}

func (ExtendBlockEffect) effect() {}

// RuleSpec defines one validated boundary injection rule.
type RuleSpec struct {
	Tenant opt.Val[TenantFilter]
	Skip   uint32
	Count  CountPolicy
	Effect Effect
}

// Rule is a snapshot of one registered rule and its counters.
type Rule struct {
	ID           RuleID
	Spec         RuleSpec
	SkippedCount uint64
	MatchedCount uint64
	Exhausted    bool
}

type entry struct {
	id           RuleID
	spec         RuleSpec
	skippedCount uint64
	matchedCount uint64
	exhausted    bool
}

func (e *entry) snapshot() Rule {
	return Rule{
		ID:           e.id,
		Spec:         e.spec,
		SkippedCount: e.skippedCount,
		MatchedCount: e.matchedCount,
		Exhausted:    e.exhausted,
	}
}

// Table stores and evaluates boundary injection rules for one --in-memory
// server instance.
type Table struct {
	mu     sync.Mutex
	active atomic.Int32
	nextID RuleID
	rules  []entry
}

// New returns an empty Table.
func New() *Table {
	return &Table{}
}

// HasActive reports without locking whether at least one non-exhausted rule is
// registered.
func (t *Table) HasActive() bool {
	return t.active.Load() > 0
}

// Count returns the total number of registered rules, including exhausted
// entries.
func (t *Table) Count() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.rules)
}

// Add validates spec, enforces MaxRules, assigns the next monotonic RuleID,
// and returns a snapshot of the registered rule.
func (t *Table) Add(spec RuleSpec) (Rule, error) {
	if err := validateSpec(spec); err != nil {
		return Rule{}, err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.rules) >= MaxRules {
		return Rule{}, dberr.NewMsg(reasons.SizeLimitExceeded,
			dberr.Sprintf("the instance already has %d test boundary rules, the limit is %d; remove or clear existing rules before adding another", len(t.rules), MaxRules),
			dberr.Field(reasons.MetadataLimit, "test_boundary_rules"))
	}
	t.nextID++
	e := entry{id: t.nextID, spec: spec}
	t.rules = append(t.rules, e)
	t.active.Add(1)
	return e.snapshot(), nil
}

// Remove deletes the rule with id. Zero returns INVALID_VALUE; an unknown id
// returns OBJECT_NOT_FOUND without catalog objectType metadata.
func (t *Table) Remove(id RuleID) error {
	if id == 0 {
		return dberr.New(reasons.InvalidValue, "the field rule_id of RemoveBoundaryRuleRequest must be non-zero")
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	idx := slices.IndexFunc(t.rules, func(e entry) bool { return e.id == id })
	if idx < 0 {
		return dberr.NewMsg(reasons.ObjectNotFound, dberr.Sprintf("the test boundary rule %d does not exist", id))
	}
	if !t.rules[idx].exhausted {
		t.active.Add(-1)
	}
	t.rules = slices.Delete(t.rules, idx, idx+1)
	return nil
}

// List returns snapshots of all registered rules, including exhausted entries,
// in ascending RuleID order.
func (t *Table) List() []Rule {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]Rule, len(t.rules))
	for i := range t.rules {
		out[i] = t.rules[i].snapshot()
	}
	return out
}

// Clear removes all registered rules without resetting RuleID assignment.
func (t *Table) Clear() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.rules = nil
	t.active.Store(0)
}

// ActiveTenantFilters returns a deduplicated snapshot of TenantFilters carried
// by non-exhausted rules in ascending RuleID order.
func (t *Table) ActiveTenantFilters() []TenantFilter {
	if !t.HasActive() {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	var out []TenantFilter
	for i := range t.rules {
		if t.rules[i].exhausted {
			continue
		}
		f, ok := t.rules[i].spec.Tenant.Get()
		if !ok {
			continue
		}
		if !slices.Contains(out, f) {
			out = append(out, f)
		}
	}
	return out
}

// MatchPreCommit evaluates active TX_CONFLICT and BEFORE_COMMIT
// COMMIT_RESULT_UNKNOWN rules in ascending RuleID order. Only the first
// matching rule updates its counters.
func (t *Table) MatchPreCommit(target TxTarget, matchedTenants []TenantFilter, tag opt.Val[ids.Tag]) error {
	return t.match(func(spec RuleSpec) bool {
		if !matchesTenant(spec.Tenant, matchedTenants) {
			return false
		}
		switch e := spec.Effect.(type) {
		case TxConflictEffect:
			return e.Target.matches(target) && matchesTag(e.Tag, tag)
		case CommitUnknownEffect:
			return e.Stage == StageBeforeCommit && e.Target.matches(target) && matchesTag(e.Tag, tag)
		case ExtendBlockEffect:
			return false
		default:
			return false
		}
	})
}

// MatchAfterCommit evaluates active AFTER_COMMIT COMMIT_RESULT_UNKNOWN rules
// in ascending RuleID order using pre-resolved matchedTenants. It performs no
// external lookups or fallible calls.
func (t *Table) MatchAfterCommit(target TxTarget, matchedTenants []TenantFilter, tag opt.Val[ids.Tag]) error {
	return t.match(func(spec RuleSpec) bool {
		if !matchesTenant(spec.Tenant, matchedTenants) {
			return false
		}
		e, ok := spec.Effect.(CommitUnknownEffect)
		return ok && e.Stage == StageAfterCommit && e.Target.matches(target) && matchesTag(e.Tag, tag)
	})
}

// MatchExtend evaluates active ExtendBlockEffect rules in ascending RuleID
// order for the normalized target and pre-resolved matchedTenants.
func (t *Table) MatchExtend(kind ExtendKind, target QualifiedObject, matchedTenants []TenantFilter) error {
	return t.match(func(spec RuleSpec) bool {
		if !matchesTenant(spec.Tenant, matchedTenants) {
			return false
		}
		e, ok := spec.Effect.(ExtendBlockEffect)
		return ok && e.Kind == kind && e.Target == target
	})
}

func (t *Table) match(pred func(RuleSpec) bool) error {
	if !t.HasActive() {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for i := range t.rules {
		e := &t.rules[i]
		if e.exhausted || !pred(e.spec) {
			continue
		}
		return t.recordMatchLocked(e)
	}
	return nil
}

func (t *Table) recordMatchLocked(e *entry) error {
	if e.skippedCount < uint64(e.spec.Skip) {
		e.skippedCount++
		return nil
	}
	e.matchedCount++
	if tc, ok := e.spec.Count.(TimesCount); ok && e.matchedCount >= uint64(tc.N) {
		e.exhausted = true
		t.active.Add(-1)
	}
	return effectError(e.spec.Effect)
}

func effectError(effect Effect) error {
	switch e := effect.(type) {
	case TxConflictEffect:
		return dberr.New(reasons.TxConflict, "the transaction was aborted by an active test boundary rule")
	case CommitUnknownEffect:
		if e.Stage == StageAfterCommit {
			return dberr.New(reasons.CommitResultUnknown, "the transaction committed, and its result was hidden by an active test boundary rule")
		}
		return dberr.New(reasons.CommitResultUnknown, "the transaction failed before commit by an active test boundary rule")
	case ExtendBlockEffect:
		return dberr.New(reasons.LeaderUnavailable, "the deadline extension was refused by an active test boundary rule")
	default:
		return dberr.New(reasons.InvalidState, "the test boundary rule has no supported effect")
	}
}

func matchesTenant(filter opt.Val[TenantFilter], matched []TenantFilter) bool {
	want, ok := filter.Get()
	if !ok {
		return true
	}
	return slices.Contains(matched, want)
}

func matchesTag(filter, actual opt.Val[ids.Tag]) bool {
	want, ok := filter.Get()
	if !ok {
		return true
	}
	got, has := actual.Get()
	return has && got == want
}

func validateSpec(spec RuleSpec) error {
	if f, ok := spec.Tenant.Get(); ok {
		if err := types.CheckTenantID(f.ID, dberr.Sprintf("the id of tenant in BoundaryRuleSpec")); err != nil {
			return err
		}
		if typ, hasType := f.Type.Get(); hasType && !typ.Valid() {
			return dberr.New(reasons.InvalidValue, "the type of tenant in BoundaryRuleSpec is empty")
		}
	}
	switch c := spec.Count.(type) {
	case TimesCount:
		if c.N == 0 {
			return dberr.New(reasons.InvalidValue, "the field times of BoundaryRuleSpec must be greater than zero")
		}
	case UnlimitedCount:
	default:
		return dberr.New(reasons.InvalidRequest, "BoundaryRuleSpec has no count; set times or unlimited")
	}
	switch e := spec.Effect.(type) {
	case TxConflictEffect:
		if !e.Target.valid() {
			return dberr.New(reasons.InvalidRequest, "TxConflictInjection has an unspecified target")
		}
	case CommitUnknownEffect:
		if !e.Target.valid() {
			return dberr.New(reasons.InvalidRequest, "CommitUnknownInjection has an unspecified target")
		}
		if !e.Stage.valid() {
			return dberr.New(reasons.InvalidRequest, "CommitUnknownInjection has an unspecified stage")
		}
	case ExtendBlockEffect:
		if !e.Kind.valid() {
			return dberr.New(reasons.InvalidRequest, "ExtendBlockInjection has no target; set delivery or scheduled")
		}
		if !e.Target.Valid() {
			return dberr.New(reasons.InvalidValue, "ExtendBlockInjection has an empty target")
		}
	default:
		return dberr.New(reasons.InvalidRequest, "BoundaryRuleSpec has no effect; set tx_conflict, commit_unknown, or extend_block")
	}
	return nil
}
