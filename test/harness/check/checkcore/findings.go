package checkcore

import (
	"fmt"

	"github.com/osmiadb/osmia/test/harness/history"
)

// Scenes holds the number of times that each scene happened in a run.
type Scenes map[string]uint64

// Add adds the counts of o to s.
func (s Scenes) Add(o Scenes) {
	for name, n := range o {
		s[name] += n
	}
}

// Missing returns the names in names of the scenes that did not happen.
func (s Scenes) Missing(names []string) []string {
	var out []string
	for _, name := range names {
		if s[name] == 0 {
			out = append(out, name)
		}
	}
	return out
}

// Scene names shared across idempotency, table, and transaction checkers.
const (
	// SceneResendUnknown is a send of an idempotency key after another send
	// of the key ended with an unknown outcome.
	SceneResendUnknown = "resend_after_unknown_outcome"
	// SceneSameKeyAtOnce is a send of an idempotency key that starts while a
	// send of the key by another worker runs.
	SceneSameKeyAtOnce = "same_key_at_once"
	// SceneResendAfterTTL is a send of an idempotency key that started after
	// a commit whose leader time is past the expiry of the record of the
	// key.
	SceneResendAfterTTL = "resend_after_ttl"
	// SceneBeginWaitsForKey is a Transaction with an idempotency key that
	// begins while another Transaction with the key runs, so that its begin
	// waits for that one.
	SceneBeginWaitsForKey = "begin_waits_for_key"
	// SceneSameKeyOtherTenant is an idempotency key that requests of two or
	// more tenants, or of a tenant and of no tenant, sent, and that the
	// server answered.
	SceneSameKeyOtherTenant = "same_key_other_tenant"
	// SceneIdempotencyKeyReused is a reuse probe that reused an active
	// idempotency key with different content, TTL, or method and received
	// IDEMPOTENCY_KEY_REUSED with zero marker commit.
	SceneIdempotencyKeyReused = "idempotency_key_reused"
	// SceneInteractiveSameSnapshotPagination is a multi-page forward/backward
	// paginated read inside an interactive Transaction reading one consistent
	// snapshot while another worker commits target-row mutations between pages.
	SceneInteractiveSameSnapshotPagination = "interactive_same_snapshot_pagination"
	// ScenePageStoppedWithNoRow is a page of a paginated read that gave no
	// row and a token in its direction: it stopped at the limit of its scan
	// before a row of WHERE.
	ScenePageStoppedWithNoRow = "page_stopped_with_no_row"
)

// Findings is an append-only collector of violations and scene counts.
type Findings struct {
	violations []history.Violation
	scenes     Scenes
}

// NewFindings returns a Findings seeded with existing violations and scenes.
// It adopts the provided slice and map headers without copying so callers can
// pass a sub-oracle Findings without extra allocations.
func NewFindings(violations []history.Violation, scenes Scenes) *Findings {
	return &Findings{violations: violations, scenes: scenes}
}

// AddViolation appends a CheckNameHistory violation formatted with args.
func (f *Findings) AddViolation(invariant, format string, args ...any) {
	f.violations = append(f.violations, history.Violation{
		Check:     history.CheckNameHistory,
		Invariant: invariant,
		Message:   fmt.Sprintf(format, args...),
	})
}

// AddViolationIn appends a violation for checkName formatted with args.
func (f *Findings) AddViolationIn(checkName, invariant, format string, args ...any) {
	f.violations = append(f.violations, history.Violation{
		Check:     checkName,
		Invariant: invariant,
		Message:   fmt.Sprintf(format, args...),
	})
}

// AddRawViolation appends v unchanged.
func (f *Findings) AddRawViolation(v history.Violation) {
	f.violations = append(f.violations, v)
}

// RecordScene adds delta to scene name. A zero delta is a no-op.
func (f *Findings) RecordScene(name string, delta uint64) {
	if delta == 0 {
		return
	}
	if f.scenes == nil {
		f.scenes = Scenes{}
	}
	f.scenes[name] += delta
}

// AddScenes adds every count in o to f's scenes.
func (f *Findings) AddScenes(o Scenes) {
	if len(o) == 0 {
		return
	}
	if f.scenes == nil {
		f.scenes = make(Scenes, len(o))
	}
	f.scenes.Add(o)
}

// EnsureScenes ensures each named scene key exists in the scene map with at
// least count 0.
func (f *Findings) EnsureScenes(names ...string) {
	if len(names) == 0 {
		return
	}
	if f.scenes == nil {
		f.scenes = make(Scenes, len(names))
	}
	for _, name := range names {
		if _, ok := f.scenes[name]; !ok {
			f.scenes[name] = 0
		}
	}
}

// MergeProbe appends the violations and scene counts of p.
func (f *Findings) MergeProbe(p ProbeOutcome) {
	f.violations = append(f.violations, p.violations...)
	if len(p.scenes) > 0 {
		if f.scenes == nil {
			f.scenes = make(Scenes, len(p.scenes))
		}
		for name, n := range p.scenes {
			f.scenes[name] += n
		}
	}
}

// Violations returns the collected violations.
func (f *Findings) Violations() []history.Violation { return f.violations }

// Scenes returns the collected scene counts.
func (f *Findings) Scenes() Scenes { return f.scenes }
