package metrics

import (
	"testing"
)

func TestObserveTestBoundaryRules(t *testing.T) {
	r, err := NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	if got := scrapeLine(t, r, "osmia_test_boundary_rules"); got != "" {
		t.Fatalf("before ObserveTestBoundaryRules, got %q, want absent", got)
	}

	n := 2
	if err := ObserveTestBoundaryRules(r, func() int { return n }); err != nil {
		t.Fatalf("ObserveTestBoundaryRules: %v", err)
	}
	if got := scrapeLine(t, r, "osmia_test_boundary_rules"); got != "osmia_test_boundary_rules 2" {
		t.Fatalf("got %q, want 2", got)
	}
	n = 5
	if got := scrapeLine(t, r, "osmia_test_boundary_rules"); got != "osmia_test_boundary_rules 5" {
		t.Fatalf("after update, got %q, want 5", got)
	}

	// Second call replaces the reader without re-registering.
	if err := ObserveTestBoundaryRules(r, func() int { return 7 }); err != nil {
		t.Fatalf("second ObserveTestBoundaryRules: %v", err)
	}
	if got := scrapeLine(t, r, "osmia_test_boundary_rules"); got != "osmia_test_boundary_rules 7" {
		t.Fatalf("after swap, got %q, want 7", got)
	}

	// Duplicate underlying registration returns an error and clears the flag.
	r2, err := NewRegistry(func() uint64 { return 0 }, 0)
	if err != nil {
		t.Fatalf("NewRegistry r2: %v", err)
	}
	if err := r2.reg.RegisterOsmiaTestBoundaryRulesFunc(func() (float64, error) { return 0, nil }); err != nil {
		t.Fatalf("pre-register osmia_test_boundary_rules: %v", err)
	}
	if err := ObserveTestBoundaryRules(r2, func() int { return 1 }); err == nil {
		t.Fatal("ObserveTestBoundaryRules succeeded on duplicate registration, want error")
	}
	if r2.testBoundaryRegistered.Load() {
		t.Fatal("testBoundaryRegistered stayed true after failed registration")
	}
}
