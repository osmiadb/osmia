package harness

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/format/logentry"
)

// The script sends J and K again with their keys, and the server replays
// their first responses. It sends L again after PURGE TENANT of its tenant,
// which removed the record of its key, so the server runs it again. The key
// of J in another tenant is another key, which runs.
func TestTheScriptReplaysTheFirstResponseOfAKey(t *testing.T) {
	ops, _ := scriptRun(t)
	for _, tc := range []struct {
		op       int
		replayed bool
	}{{opKeyJ, false}, {opKeyJAgain, true}, {opKeyK, false}, {opKeyKAgain, true}, {opKeyJOfTenant, false}, {opKeyLAgain, false}} {
		if got := check.Replayed(ops[tc.op]); got != tc.replayed {
			t.Errorf("operation %d got a replayed response: %t, want %t", tc.op, got, tc.replayed)
		}
	}
	if d := check.DiffResponses(ops[opKeyJ].Response, ops[opKeyJAgain].Response, nil); d != "" {
		t.Errorf("the replayed response of J is not its first response: it %s", d)
	}
	if n := len(ops[opKeyKAgain].Request.Steps()); n != 0 {
		t.Errorf("the Transaction K sent %d statements again, want none after the replayed answer to BeginTx", n)
	}
}

// keyReports runs CheckTransactions on ops and commits, and fails the test
// unless it reports a violation of TX-6 whose message has each of words.
func keyReports(t *testing.T, ops []history.Op, commits []history.Commit, words ...string) {
	t.Helper()
	checkReports(t, ops, commits, "TX-6", words...)
}

// A send of a key that started after the commit of the key was visible, and
// that the server ran again, is a violation of TX-6: a batch that failed on
// its rows, and a Transaction that the server answered with begun.
func TestCheckTransactionsReportsASendOfAKeyThatRanAgain(t *testing.T) {
	ops, commits := scriptRun(t)
	batch := slices.Clone(ops)
	batch[opKeyJAgain].Outcome, batch[opKeyJAgain].Reason, batch[opKeyJAgain].Response = history.Fail, "UNIQUE_VIOLATION", nil
	keyReports(t, batch, commits, "operation 16 of the key \"key-j\"", "the server ran it again: it ended with UNIQUE_VIOLATION")

	tx := slices.Clone(ops)
	k := tx[opKeyKAgain]
	req := *k.Request
	var err error
	req, err = req.WithSteps(slices.Clone(tx[opKeyK].Request.Steps()))
	if err != nil {
		t.Fatal(err)
	}
	k.Request, k.Outcome, k.Reason, k.Response = &req, history.Fail, "UNIQUE_VIOLATION", &history.Response{}
	tx[opKeyKAgain] = k
	keyReports(t, tx, commits, "operation 18 of the key \"key-k\"", "the server ran it again")
}

// A replayed response that is not the first response is a violation of
// TX-6.
func TestCheckTransactionsReportsAReplayThatIsNotTheFirstResponse(t *testing.T) {
	ops, commits := scriptRun(t)
	ops = slices.Clone(ops)
	again := ops[opKeyJAgain]
	res := &history.Response{Results: slices.Clone(again.Response.Results), Replayed: true}
	res.Results[1].ChangedCount++
	again.Response = res
	ops[opKeyJAgain] = again
	keyReports(t, ops, commits, "operation 16 got a replayed response of the key \"key-j\"", "that is not the first response")
}

// A replay of a key whose marker is not committed, a marker of a key that
// is committed twice, and IDEMPOTENCY_KEY_REUSED for the same request are
// violations of TX-6.
func TestCheckTransactionsReportsTheEffectsOfAKey(t *testing.T) {
	ops, commits := scriptRun(t)
	j := commitOf(t, commits, 15)
	keyReports(t, ops, slices.Delete(slices.Clone(commits), j, j+1), "operation 16 got the first response of its key \"key-j\" replayed, and its marker 15 is not committed")

	twice := append(slices.Clone(commits), history.Commit{LSN: commits[len(commits)-1].LSN + 1, Data: commits[j].Data})
	keyReports(t, ops, twice, "the marker 15 of the key \"key-j\"", "is committed 2 times")

	reused := slices.Clone(ops)
	reused[opKeyJAgain].Outcome, reused[opKeyJAgain].Reason, reused[opKeyJAgain].Response = history.Fail, "IDEMPOTENCY_KEY_REUSED", nil
	keyReports(t, reused, commits, "operation 16 got IDEMPOTENCY_KEY_REUSED for the key \"key-j\"")
}

// The commit of a key writes the record of the key, and no other one.
func TestCheckTransactionsReportsAnEntryWithoutTheRecordOfItsKey(t *testing.T) {
	ops, commits := scriptRun(t)
	commits = slices.Clone(commits)
	j := commitOf(t, commits, 15)
	commits[j] = editEntry(t, commits[j], func(mutations []logentry.Mutation) []logentry.Mutation {
		return slices.DeleteFunc(mutations, func(eff logentry.Mutation) bool {
			p, ok := eff.(logentry.TablePut)
			return ok && p.Key[0] == 5
		})
	})
	checkReports(t, ops, commits, "TX-2", "operation 14", "does not write the record of its idempotency key \"key-j\"")
}

// A send that started after a commit whose leader time is past the expiry
// of the record of its key reads no valid record. A replay is then a
// violation of TX-6, and the run counts the scene of the resend after the
// TTL.
func TestCheckTransactionsReportsAReplayAfterTheTTL(t *testing.T) {
	ops, commits := scriptRun(t)
	ops = slices.Clone(ops)
	for _, i := range []int{opKeyJ, opKeyJAgain} {
		req := *ops[i].Request
		ex, ok := req.ExecuteTx()
		if !ok {
			t.Fatalf("operation %d is not ExecuteTx", i)
		}
		ex.TTLSeconds = opt.Some[int64](workload.ShortTTLSeconds)
		req.Body = ex
		ops[i].Request = &req
	}
	// The probe commits 2 seconds of leader time after J, and the commits
	// after it move with it, so that the leader time does not go back.
	commits = slices.Clone(commits)
	for k := commitOf(t, commits, 16); k < len(commits); k++ {
		commits[k] = shiftLeaderTime(t, commits[k], 2*time.Second)
	}
	keyReports(t, ops, commits, "operation 16 got the first response of the key \"key-j\"", "after the expiry")
	c, err := check.Transactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	if n := c.Scenes()[check.SceneResendAfterTTL]; n != 1 {
		t.Errorf("the checks counted the scene %s %d times, want 1", check.SceneResendAfterTTL, n)
	}
}

// shiftLeaderTime returns c with the leader time of its entry later by d.
func shiftLeaderTime(t *testing.T, c history.Commit, d time.Duration) history.Commit {
	t.Helper()
	e, err := logentry.DecodeEntry(c.LSN, c.Data)
	if err != nil {
		t.Fatal(err)
	}
	e.LeaderTime = e.LeaderTime.Add(ids.DurationMicrosOf(d))
	data, err := logentry.EncodeEntry(e)
	if err != nil {
		t.Fatal(err)
	}
	return history.Commit{LSN: c.LSN, Data: data}
}

// TX-6: a replay of a key whose RowErrors, or whose input rows of the rows
// of RETURNING, are not those of the first response of the key.
func TestCheckTransactionsReportsAReplayWithOtherRowErrors(t *testing.T) {
	ops, commits, _ := skipScript(t)
	first := ops[skKey].Response.Results[0]
	if len(first.RowErrors) != 1 {
		t.Fatalf("the first send of the key of the skip script skipped %v, want one row", first.RowErrors)
	}
	for _, edit := range []func(*history.StepResult){
		func(r *history.StepResult) { r.RowErrors[0].Message = "another message" },
		func(r *history.StepResult) { r.RowErrors[0].Metadata = map[string]string{"constraint": "other"} },
		func(r *history.StepResult) { r.ReturnedRowIndices = []uint32{0} },
	} {
		edited := slices.Clone(ops)
		res := *edited[skKeyAgain].Response
		res.Results = slices.Clone(res.Results)
		got := res.Results[0]
		got.RowErrors = slices.Clone(got.RowErrors)
		edit(&got)
		res.Results[0] = got
		edited[skKeyAgain].Response = &res
		checkReports(t, edited, commits, "TX-6", fmt.Sprintf("operation %d got a replayed response of the key \"key-skip\"", skKeyAgain), "for statement 0, and the replay")
	}
}
