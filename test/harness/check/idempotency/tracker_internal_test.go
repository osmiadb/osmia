package idempotency

import (
	"cmp"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/history"
)

// The floor of the reads of the SHARED tables of a commit starts at the send
// that made the commit, which the first pass (attribute) finds from the
// history and the commits before the second pass (apply) reads it: the send
// that the match of the sends of the key to its commits gives the commit,
// the earliest of the sends that it leaves for the commit, and the earliest
// send of the marker only for a key without such a match.
func TestCommitterStartTakesTheSendThatTheFirstPassGaveTheCommit(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	ops := []history.Op{
		{ID: 0, Invoked: 0, Ended: 5, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("k")}}},
		{ID: 1, Invoked: 10, Ended: 15, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("k")}}},
		{ID: 2, Invoked: 20, Ended: 25, Outcome: history.Unknown, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("k")}}},
	}
	tr := NewTracker(len(ops))
	for _, lsn := range []logentry.LSN{3, 7, 9} {
		tr.RecordCommit(lsn, opt.Some(NewCommitClock(base, ids.StampOf(base))))
	}
	tr.idem.Marker[0], tr.idem.Marker[1], tr.idem.Marker[2] = 1, 1, 1
	stmts := make([][]syntax.Statement, len(ops))
	if err := GroupKeys(ops, stmts, tr.Index()); err != nil {
		t.Fatal(err)
	}
	for k := range tr.idem.Groups {
		tr.idem.Groups[k].RecordCommits = 3
	}
	for _, lsn := range []logentry.LSN{3, 7, 9} {
		tr.RecordMarkerCommit(ops, lsn, 0)
	}
	if got := tr.CommitterStart(ops, stmts, 7, 0); got != 0 {
		t.Fatalf("committerStart before the attribution = %d, want the earliest send 0", got)
	}
	tr.commitOp[7] = 1
	tr.multiAssigned[7] = true
	tr.sendsOf[9] = []int{2, 1}
	if got := tr.CommitterStart(ops, stmts, 7, 0); got != 10 {
		t.Errorf("committerStart of the commit that the first pass gave send 1 = %d, want its start 10", got)
	}
	if got := tr.CommitterStart(ops, stmts, 9, 0); got != 10 {
		t.Errorf("committerStart of the commit that the first pass left to sends 1 and 2 = %d, want the start 10 of the earlier", got)
	}
	if got := tr.CommitterStart(ops, stmts, 3, 0); got != 0 {
		t.Errorf("committerStart of a commit without an attribution = %d, want the earliest send 0", got)
	}
}

// TestMadeCommitGivesASendOnlyTheCommitThatItMade checks that MadeCommit maps
// each send only to the commit it actually made.
func TestMadeCommitGivesASendOnlyTheCommitThatItMade(t *testing.T) {
	const marker = "INSERT INTO marker (id) VALUES ($p1)"
	p, err := syntax.Parse(marker)
	if err != nil {
		t.Fatal(err)
	}
	send := func(outcome history.Outcome) history.Op {
		return history.Op{Outcome: outcome, Request: &history.Request{Body: history.ExecuteTxRequest{Key: opt.Some("key"), Steps: []history.Step{{SQL: marker, Params: []history.Value{history.Int64Value(7)}}}}}}
	}
	type want struct {
		lsn  logentry.LSN
		made bool
	}
	for _, c := range []struct {
		name     string
		outcomes []history.Outcome
		keyed    bool
		at       []logentry.LSN
		assigned map[logentry.LSN]int
		want     []want
	}{
		{name: "no key", outcomes: []history.Outcome{history.OK}, at: []logentry.LSN{3}, want: []want{{3, true}}},
		{name: "no commit", outcomes: []history.Outcome{history.OK}, want: []want{{0, false}}},
		{name: "a failed send and its retry", outcomes: []history.Outcome{history.Fail, history.OK}, keyed: true, at: []logentry.LSN{3}, want: []want{{3, false}, {3, true}}},
		{name: "two sends of unknown outcome", outcomes: []history.Outcome{history.Unknown, history.Unknown}, keyed: true, at: []logentry.LSN{3}, want: []want{{3, false}, {3, false}}},
		{name: "two commits matched to the sends", outcomes: []history.Outcome{history.OK, history.OK}, keyed: true, at: []logentry.LSN{3, 5}, assigned: map[logentry.LSN]int{3: 1, 5: 0}, want: []want{{5, true}, {3, true}}},
		{name: "two commits that the match does not give", outcomes: []history.Outcome{history.OK, history.OK}, keyed: true, at: []logentry.LSN{3, 5}, want: []want{{0, false}, {0, false}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			ops := make([]history.Op, 0, len(c.outcomes))
			stmts := make([][]syntax.Statement, len(c.outcomes))
			tr := NewTracker(len(c.outcomes))
			var sends []int
			for i, o := range c.outcomes {
				ops = append(ops, send(o))
				stmts[i] = []syntax.Statement{p.Statement}
				tr.idem.Marker[i] = 7
				tr.idem.Group = append(tr.idem.Group, -1)
				if c.keyed {
					tr.idem.Group[i] = 0
				}
				if len(c.at) > 0 {
					tr.committed[i] = c.at
				}
				sends = append(sends, i)
			}
			if c.keyed {
				tr.idem.Groups = []checkcore.KeyGroup{{Key: "key", Ops: sends, Marker: 7, RecordCommits: len(c.at)}}
			}
			for lsn, i := range c.assigned {
				tr.commitOp[lsn] = i
				tr.multiAssigned[lsn] = true
			}
			hi := tr.HistoryIndex(ops, stmts, nil, false, nil)
			for i, w := range c.want {
				if lsn, made := hi.MadeCommit(tr.Index(), i); made != w.made || made && lsn != w.lsn {
					t.Errorf("madeCommit(%d) = %d, %t, want %d, %t", i, lsn, made, w.lsn, w.made)
				}
			}
		})
	}
}

// TestCheckOutcomesAttributesResendsOfAReuseProbe checks TX-2 for the resends
// of a reuse probe, which have no key group and share one marker: a commit of
// the marker is judged against all of the sends.
func TestCheckOutcomesAttributesResendsOfAReuseProbe(t *testing.T) {
	type send struct {
		outcome  history.Outcome
		replayed bool
	}
	purge, err := syntax.Parse("PURGE TENANT")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name    string
		sends   []send
		probe   bool
		ttl     int64 // in seconds; 0 is 3600
		commits []logentry.LSN
		purged  bool // PURGE TENANT commits at LSN 5
		want    int
	}{
		{name: "unknown send committed, retry refused", probe: true, sends: []send{{outcome: history.Unknown}, {outcome: history.Fail}}, commits: []logentry.LSN{3}},
		{name: "succeeded send committed, retry refused", probe: true, sends: []send{{outcome: history.OK}, {outcome: history.Fail}}, commits: []logentry.LSN{3}},
		{name: "both sends failed", probe: true, sends: []send{{outcome: history.Fail}, {outcome: history.Fail}}, commits: []logentry.LSN{3}, want: 2},
		{name: "not a probe", sends: []send{{outcome: history.Fail}}, commits: []logentry.LSN{3}, want: 1},
		{name: "succeeded send was replayed", probe: true, sends: []send{{outcome: history.OK, replayed: true}, {outcome: history.Fail}}, commits: []logentry.LSN{3}, want: 1},
		{name: "committed again after PURGE TENANT", probe: true, sends: []send{{outcome: history.Unknown}, {outcome: history.OK}}, commits: []logentry.LSN{3, 7}, purged: true},
		{name: "committed again after the TTL", probe: true, ttl: 4, sends: []send{{outcome: history.Unknown}, {outcome: history.OK}}, commits: []logentry.LSN{3, 7}},
		{name: "committed twice without a reset", probe: true, sends: []send{{outcome: history.Unknown}, {outcome: history.OK}}, commits: []logentry.LSN{3, 7}, want: 2},
		{name: "one send can have committed, two commits split by PURGE TENANT", probe: true, sends: []send{{outcome: history.Unknown}, {outcome: history.Fail}}, commits: []logentry.LSN{3, 7}, purged: true, want: 2},
		{name: "one send committed twice", probe: true, sends: []send{{outcome: history.OK}}, commits: []logentry.LSN{3, 7}, purged: true, want: 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			var ops []history.Op
			for i, s := range c.sends {
				req := history.ExecuteTxRequest{Key: opt.Some("k"), TTLSeconds: opt.Some(cmp.Or(c.ttl, 3600))}
				if c.probe {
					req.Probe = opt.Some(history.KeyReuseExecuteTxProbe())
				}
				op := history.Op{ID: i, Invoked: 2 * i, Ended: 2*i + 1, Outcome: s.outcome, Request: &history.Request{Tenant: opt.Some("t1"), Body: req}}
				if s.replayed {
					op.Response = &history.Response{Replayed: true}
				}
				ops = append(ops, op)
			}
			purgeOp := len(ops)
			ops = append(ops, history.Op{ID: purgeOp, Outcome: history.OK, Request: &history.Request{Tenant: opt.Some("t1"), Body: history.ExecuteTxRequest{}}})
			stmts := make([][]syntax.Statement, len(ops))
			stmts[purgeOp] = []syntax.Statement{purge.Statement}

			tr := NewTracker(len(ops))
			// Only the first send has the marker: GroupKeys gives it to the resends.
			tr.idem.Marker[0] = 7
			if err := GroupKeys(ops, stmts, tr.Index()); err != nil {
				t.Fatal(err)
			}
			for _, lsn := range c.commits {
				if c.purged && lsn > 5 {
					tr.RecordCommit(5, opt.None[CommitClock]())
					tr.RecordMarkerCommit(ops, 5, purgeOp)
				}
				tr.RecordCommit(lsn, opt.Some(NewCommitClock(time.Date(2026, 1, 1, 0, 0, int(lsn), 0, time.UTC), ids.StampOf(time.Date(2026, 1, 1, 0, 0, int(lsn), 0, time.UTC)))))
				tr.RecordMarkerCommit(ops, lsn, 0)
			}
			tr.BuildPurgeIndex(ops, stmts, nil, false, nil)

			var findings checkcore.Findings
			tr.CheckOutcomes(ops, &findings)
			vs := findings.Violations()
			if len(vs) != c.want {
				t.Fatalf("CheckOutcomes violations = %v, want %d", vs, c.want)
			}
			for _, v := range vs {
				if v.Invariant != "TX-2" {
					t.Errorf("violation = %v, want TX-2", v)
				}
			}
		})
	}
}

func TestCommitOpsExcludesFailAndReplayedSends(t *testing.T) {
	const marker = "INSERT INTO marker (id) VALUES ($p1)"
	p, err := syntax.Parse(marker)
	if err != nil {
		t.Fatal(err)
	}
	send := func(id int, outcome history.Outcome, reason string, replayed bool) history.Op {
		op := history.Op{
			ID:      id,
			Invoked: 2 * id,
			Ended:   2*id + 1,
			Outcome: outcome,
			Reason:  reason,
			Request: &history.Request{Body: history.ExecuteTxRequest{
				Key:   opt.Some("k"),
				Steps: []history.Step{{SQL: marker, Params: []history.Value{history.Int64Value(1)}}},
			}},
		}
		if replayed {
			op.Response = &history.Response{Replayed: true}
		}
		return op
	}
	ops := []history.Op{
		send(0, history.Fail, "TX_CONFLICT", false),
		send(1, history.Unknown, "", false),
		send(2, history.Unknown, "", false),
	}
	stmts := [][]syntax.Statement{{p.Statement}, {p.Statement}, {p.Statement}}
	tr := NewTracker(len(ops))
	for i := range ops {
		tr.idem.Marker[i] = 1
	}
	if err := GroupKeys(ops, stmts, tr.Index()); err != nil {
		t.Fatal(err)
	}
	rep := tr.idem.Representative(ops, stmts, 0)
	if rep != 0 {
		t.Fatalf("Representative = %d, want 0 (setup expects Fail representative)", rep)
	}
	tr.RecordMarkerCommit(ops, 10, rep)
	got, ok := tr.CommitOps(ops, stmts, 10)
	if !ok || !slices.Equal(got, []int{1, 2}) {
		t.Fatalf("CommitOps = (%v, %t), want ([1 2], true)", got, ok)
	}

	// A replayed OK send is excluded from the candidates of its marker.
	ops2 := []history.Op{
		send(0, history.Unknown, "", false),
		send(1, history.OK, "", true),
		send(2, history.Unknown, "", false),
	}
	tr2 := NewTracker(len(ops2))
	for i := range ops2 {
		tr2.idem.Marker[i] = 1
	}
	if err := GroupKeys(ops2, stmts, tr2.Index()); err != nil {
		t.Fatal(err)
	}
	tr2.RecordMarkerCommit(ops2, 10, 0)
	got2, ok := tr2.CommitOps(ops2, stmts, 10)
	if !ok || !slices.Equal(got2, []int{0, 2}) {
		t.Fatalf("CommitOps(replayed) = (%v, %t), want ([0 2], true)", got2, ok)
	}

	// The one OK send of a key is the only candidate of its commit.
	ops3 := []history.Op{send(0, history.OK, "", false), send(1, history.Unknown, "", false)}
	tr3 := NewTracker(len(ops3))
	tr3.idem.Marker[0], tr3.idem.Marker[1] = 1, 1
	if err := GroupKeys(ops3, stmts[:2], tr3.Index()); err != nil {
		t.Fatal(err)
	}
	tr3.RecordMarkerCommit(ops3, 10, 0)
	if got5, ok := tr3.CommitOps(ops3, stmts[:2], 10); !ok || !slices.Equal(got5, []int{0}) {
		t.Fatalf("CommitOps(executor) = (%v, %t), want ([0], true)", got5, ok)
	}

	// Multi-commit ambiguous sendsOf filters out Fail entries if present.
	tr.sendsOf[11] = []int{0, 2}
	tr.commitOp[11] = 0
	got3, ok := tr.CommitOps(ops, stmts, 11)
	if !ok || !slices.Equal(got3, []int{2}) {
		t.Fatalf("CommitOps(sendsOf) = (%v, %t), want ([2], true)", got3, ok)
	}

	// When every send failed, CommitOps returns (nil, false).
	opsFail := []history.Op{
		send(0, history.Fail, "TX_CONFLICT", false),
		send(1, history.Fail, "TX_CONFLICT", false),
	}
	trFail := NewTracker(len(opsFail))
	trFail.idem.Marker[0], trFail.idem.Marker[1] = 1, 1
	if err := GroupKeys(opsFail, stmts[:2], trFail.Index()); err != nil {
		t.Fatal(err)
	}
	trFail.RecordMarkerCommit(opsFail, 10, 0)
	if got4, ok := trFail.CommitOps(opsFail, stmts[:2], 10); ok || len(got4) != 0 {
		t.Fatalf("CommitOps(all fail) = (%v, %t), want (nil, false)", got4, ok)
	}
}

// The history of the two sends of a key that committed again after its TTL
// tells which send made each commit, so each commit has only that send.
func TestCommitOpsGivesAMultiAssignedCommitItsSendOnly(t *testing.T) {
	p, err := syntax.Parse("INSERT INTO marker (id) VALUES ($p1)")
	if err != nil {
		t.Fatal(err)
	}
	send := func(id int) history.Op {
		return history.Op{ID: id, Invoked: 2 * id, Ended: 2*id + 1, Outcome: history.OK, Request: &history.Request{Body: history.ExecuteTxRequest{
			Key:   opt.Some("k"),
			Steps: []history.Step{{SQL: "INSERT INTO marker (id) VALUES ($p1)", Params: []history.Value{history.Int64Value(1)}}},
		}}}
	}
	ops := []history.Op{send(0), send(1)}
	stmts := [][]syntax.Statement{{p.Statement}, {p.Statement}}
	tr := NewTracker(len(ops))
	tr.idem.Marker[0], tr.idem.Marker[1] = 1, 1
	if err := GroupKeys(ops, stmts, tr.Index()); err != nil {
		t.Fatal(err)
	}
	base := time.Unix(1_700_000_000, 0)
	for k, lsn := range []logentry.LSN{10, 20} {
		at := base.Add(time.Duration(k) * 2 * history.DefaultTTL)
		tr.RecordCommit(lsn, opt.Some(NewCommitClock(at, ids.StampOf(at))))
		tr.RecordMarkerCommit(ops, lsn, 0)
	}
	tr.BuildPurgeIndex(ops, stmts, nil, false, nil)
	tr.AssignMultiCommitOps(ops, stmts, false, nil)
	for send, lsn := range []logentry.LSN{10, 20} {
		got, ok := tr.CommitOps(ops, stmts, lsn)
		if !ok || !slices.Equal(got, []int{send}) {
			t.Errorf("CommitOps(%d) = (%v, %t), want ([%d], true)", lsn, got, ok, send)
		}
	}
}

func TestTargetShardOfKeyRoutesEventDDLToMeta(t *testing.T) {
	for _, sql := range []string{
		"CREATE EVENT el_t (type STRING, payload BYTES)",
		"ALTER EVENT el_t SET max_bytes = 2MiB",
		"DROP EVENT el_t",
	} {
		p, err := syntax.Parse(sql)
		if err != nil {
			t.Fatal(err)
		}
		h := &checkcore.HistoryIndex{
			MultiShard: true,
			Statements: [][]syntax.Statement{{p.Statement}},
		}
		if got := targetShardOfKey(h, "", "k-ev", []int{0}, nil); got != shardmap.MetaID {
			t.Errorf("targetShardOfKey(%q) = %q, want %q", sql, got, shardmap.MetaID)
		}
	}
}
