package harness

import (
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/history"
)

// The checks of a refusal bound its answer by the start of its request.
func TestRecordAnswerKeepsTheStartOfTheRequest(t *testing.T) {
	cw := &consumerWorker{rec: &recorder{}}
	if _, err := cw.recordAnswer(&history.ProbeRecord{Step: "s"}, 7, nil, false); err != nil {
		t.Fatal(err)
	}
	got := cw.rec.consumeHistory()
	if len(got) != 1 || got[0].Probe == nil || got[0].Probe.Invoked != opt.Some(7) {
		t.Fatalf("records = %+v, want one refusal invoked at 7", got)
	}
}
