//go:build osmiatest

package harness

import (
	"context"
	"testing"

	"github.com/osmiadb/osmia/test/harness/history"
)

// mustExec runs the batch of steps with the tenant tn, and fails the test
// when it does not commit.
func mustExec(ctx context.Context, t *testing.T, c *serverClient, tn string, steps ...history.Step) {
	t.Helper()
	if _, err := c.send(ctx, &history.Request{Tenant: optString(tn), Body: history.ExecuteTxRequest{Steps: steps}}); err != nil {
		t.Fatalf("the batch %v: %v", steps, err)
	}
}
