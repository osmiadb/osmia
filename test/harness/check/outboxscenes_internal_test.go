package check

import (
	"testing"

	"github.com/osmiadb/osmia/test/harness/history"
)

func TestTheSkipsOfAnEmitAsyncAreTheirOwnScene(t *testing.T) {
	skipped := history.StepResult{RowErrors: []history.RowError{{RowIndex: 1}}, ReturnedRowIndices: []uint32{0}}
	op := func(sqls ...string) history.Op {
		req := &history.Request{Body: history.ExecuteTxRequest{}}
		res := &history.Response{}
		for _, sql := range sqls {
			*req = replaceSteps(*req, append(req.Steps(), history.Step{SQL: sql}))
			res.Results = append(res.Results, skipped)
		}
		return history.Op{Request: req, Response: res, Outcome: history.OK}
	}
	async := "EMIT ASYNC INTO ev_org (g, type, payload) VALUES ('o', 't', X'00') ON ROW ERROR SKIP RETURNING _event_id"
	s := CountSkipScenes([]history.Op{op(async)})
	if s[SceneSkipAsyncEventRows] != 1 || s[SceneSkipEventRows] != 0 {
		t.Errorf("the scenes of an EMIT ASYNC INTO that skipped a row are %v, want %s and not %s", s, SceneSkipAsyncEventRows, SceneSkipEventRows)
	}
	s = CountSkipScenes([]history.Op{op(
		"INSERT INTO t (k) VALUES (1) ON ROW ERROR SKIP RETURNING k",
		"EMIT INTO ev_keep (type, payload) VALUES ('t', X'00') ON ROW ERROR SKIP RETURNING _event_id",
		"INSERT INTO dead_letters(ev_q) (type, payload) VALUES ('t', X'00') ON ROW ERROR SKIP RETURNING type",
		async,
	)})
	if s[SceneSkipCombined] != 1 {
		t.Errorf("the scenes of a transaction that skipped rows of the four kinds are %v, want %s", s, SceneSkipCombined)
	}
}
