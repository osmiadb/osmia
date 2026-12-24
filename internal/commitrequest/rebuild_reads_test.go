package commitrequest_test

import (
	"testing"

	"github.com/osmiadb/osmia/internal/commitrequest"
)

func TestRebuildReadsEmpty(t *testing.T) {
	if !(commitrequest.RebuildReads{}).Empty() {
		t.Fatal("zero RebuildReads reported non-empty")
	}
	if !(commitrequest.RebuildReads{Snapshot: 7, Ranges: []commitrequest.Range{}}).Empty() {
		t.Fatal("RebuildReads with empty Ranges reported non-empty")
	}
	r := commitrequest.RebuildReads{Snapshot: 7, Ranges: []commitrequest.Range{commitrequest.Point([]byte("a"))}}
	if r.Empty() {
		t.Fatal("RebuildReads with a range reported empty")
	}
}
