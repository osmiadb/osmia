package harness

import (
	"strings"
	"testing"

	"github.com/osmiadb/osmia/test/harness/history"
)

// onlineReports fails the test unless vs is one violation of invariant whose
// message holds each of the texts.
func onlineReports(t *testing.T, vs []history.Violation, invariant string, texts ...string) {
	t.Helper()
	if len(vs) != 1 || vs[0].Check != history.CheckNameOnline || vs[0].Invariant != invariant {
		t.Fatalf("got the violations %v, want one of %s", vs, invariant)
	}
	for _, text := range texts {
		if !strings.Contains(vs[0].Message, text) {
			t.Errorf("the violation %q does not say %q", vs[0], text)
		}
	}
}
