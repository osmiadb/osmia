package check

import (
	"reflect"
	"testing"

	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/format/logentry"
)

func TestProbeOutcomeCommitOnlyOnWinner(t *testing.T) {
	baseViolation := history.Violation{Check: history.CheckNameHistory, Invariant: "TX-2", Message: "existing"}
	baseRead := entryReadCheck{lsn: 1, op: 0, step: 0, what: "read"}
	basePage := entryPageCheck{lsn: 1, op: 0, step: 1}
	baseOrigin := history.TimestampValue(10, 0)
	c := &TxChecker{
		violations: []history.Violation{baseViolation},
		entryReads: []entryReadCheck{baseRead},
		entryPages: []entryPageCheck{basePage},
		scenes:     Scenes{SceneManagerAndReports: 2},
		nowOrigins: map[logentry.LSN][]history.Value{1: {baseOrigin}},
	}

	var failed ProbeOutcome
	failed.addViolation("TX-3", "mismatch on candidate")
	failed.reads = append(failed.reads, entryReadCheck{lsn: 2, op: 1, step: 0, what: "read"})
	failed.pages = append(failed.pages, entryPageCheck{lsn: 2, op: 1, step: 1})
	failed.addScene(SceneManagerAndReports, 5)
	failed.addNowOrigin(history.TimestampValue(99, 0))
	if failed.clean() {
		t.Fatalf("failed probe reported clean")
	}

	// Discarding the failed probe leaves TxChecker unchanged.
	if len(c.violations) != 1 || c.violations[0] != baseViolation {
		t.Fatalf("violations mutated by failed probe: %+v", c.violations)
	}
	if len(c.entryReads) != 1 || !reflect.DeepEqual(c.entryReads[0], baseRead) {
		t.Fatalf("entryReads mutated by failed probe: %+v", c.entryReads)
	}
	if len(c.entryPages) != 1 || !reflect.DeepEqual(c.entryPages[0], basePage) {
		t.Fatalf("entryPages mutated by failed probe: %+v", c.entryPages)
	}
	if got := c.scenes[SceneManagerAndReports]; got != 2 {
		t.Fatalf("scenes mutated by failed probe: got %d, want 2", got)
	}
	if len(c.nowOrigins) != 1 || !reflect.DeepEqual(c.nowOrigins[1], []history.Value{baseOrigin}) {
		t.Fatalf("nowOrigins mutated by failed probe: %+v", c.nowOrigins)
	}

	// Committing the winning probe applies its exact deltas.
	var winner ProbeOutcome
	winRead := entryReadCheck{lsn: 2, op: 1, step: 0, what: "read"}
	winPage := entryPageCheck{lsn: 2, op: 1, step: 2}
	winOrigin := history.TimestampValue(20, 0)
	winner.reads = append(winner.reads, winRead)
	winner.pages = append(winner.pages, winPage)
	winner.addScene(SceneManagerAndReports, 3)
	winner.addScene(SceneEqualNumbers, 1)
	winner.addScene(SceneEqualNumbers, 0)
	winner.addNowOrigin(winOrigin)
	if !winner.clean() {
		t.Fatalf("winning probe reported dirty: %+v", winner.violations)
	}
	c.commitProbe(2, winner)

	if len(c.violations) != 1 || c.violations[0] != baseViolation {
		t.Fatalf("violations after winner = %+v, want unchanged", c.violations)
	}
	if len(c.entryReads) != 2 || !reflect.DeepEqual(c.entryReads[1], winRead) {
		t.Fatalf("entryReads after winner = %+v, want %+v appended", c.entryReads, winRead)
	}
	if len(c.entryPages) != 2 || !reflect.DeepEqual(c.entryPages[1], winPage) {
		t.Fatalf("entryPages after winner = %+v, want %+v appended", c.entryPages, winPage)
	}
	if got := c.scenes[SceneManagerAndReports]; got != 5 {
		t.Fatalf("SceneManagerAndReports = %d, want 5", got)
	}
	if got := c.scenes[SceneEqualNumbers]; got != 1 {
		t.Fatalf("SceneEqualNumbers = %d, want 1", got)
	}
	if !reflect.DeepEqual(c.nowOrigins[2], []history.Value{winOrigin}) {
		t.Fatalf("nowOrigins[2] = %+v, want %+v", c.nowOrigins[2], []history.Value{winOrigin})
	}
}
