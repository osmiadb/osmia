//go:build osmiatest

package harness

import (
	"context"
	"testing"

	"github.com/osmiadb/osmia/internal/testkit/testport"
)

func authLoadDefectRun(ctx context.Context, root string, s Seed, defects []string) (*Result, int, error) {
	return runAuthLoadRun(ctx, root, s, 0, defects)
}

func TestRunFaultsAuthSkipsLinkSelect(t *testing.T) {
	checkDefect(
		t,
		testport.AuthSkipsLinkSelect,
		ofViolation("TN-3", "traversed LINK customer to public.auth_customers without SELECT privilege"),
		authLoadDefectRun,
	)
}

func TestRunFaultsSysviewIgnoresScope(t *testing.T) {
	checkDefect(
		t,
		testport.SysviewIgnoresScope,
		ofViolation("TN-3", "read CROSS TENANT system.tenant_fences without monitor or admin role"),
		authLoadDefectRun,
	)
}

func TestRunFaultsAuthReplaySkipsPrivilege(t *testing.T) {
	checkDefect(
		t,
		testport.AuthReplaySkipsPrivilege,
		ofViolation("TN-3", "after required privilege was revoked"),
		authLoadDefectRun,
	)
}
