package commitrequest

import (
	"testing"
)

func TestWaitHook(t *testing.T) {
	calls := 0
	RunWaitHook(t.Context())
	if calls != 0 {
		t.Fatalf("calls without hook = %d, want 0", calls)
	}

	ctx := WithWaitHook(t.Context(), func() { calls++ })
	RunWaitHook(ctx)
	if calls != 1 {
		t.Fatalf("calls with hook = %d, want 1", calls)
	}

	cleared := WithWaitHook(ctx, nil)
	RunWaitHook(cleared)
	if calls != 1 {
		t.Fatalf("calls after clearing hook = %d, want 1", calls)
	}
}
