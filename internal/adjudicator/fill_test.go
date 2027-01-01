package adjudicator

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

func mustTemplate(t *testing.T, raw []byte, spans ...commitrequest.FillSpan) commitrequest.ValueTemplate {
	t.Helper()
	tmpl, err := commitrequest.NewValueTemplate(raw, spans...)
	if err != nil {
		t.Fatalf("NewValueTemplate: %v", err)
	}
	return tmpl
}

func decodeEntryMutations(t *testing.T, j *journal, lsn logentry.LSN) []logentry.Mutation {
	t.Helper()
	j.mu.Lock()
	raw, ok := j.entries[lsn]
	j.mu.Unlock()
	if !ok {
		t.Fatalf("journal has no entry at LSN %d", lsn)
	}
	e, err := logentry.DecodeEntry(lsn, raw)
	if err != nil {
		t.Fatalf("DecodeEntry(%d): %v", lsn, err)
	}
	return e.Mutations
}

func TestWorkCommitFillsPerformZeroStateReads(t *testing.T) {
	j := newJournal(0)
	cs := newChunkStore(j)
	var ioReads uint64
	readState := func(ctx context.Context, from logentry.LSN) (commitrequest.StateRead, error) {
		ioReads++
		return cs.readState(ctx, from)
	}
	readChunk := func(ctx context.Context, key []byte, from logentry.LSN) (opt.Val[[]byte], logentry.LSN, error) {
		ioReads++
		return cs.read(ctx, key, from)
	}
	clk := &streamClock{now: t0}
	a := Start(Config{
		Journal:       j,
		Clock:         clk,
		ReadChunk:     readChunk,
		ReadState:     readState,
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(clk.WallNow().Time()) },
	})
	tmpl := mustTemplate(
		t,
		make([]byte, 16),
		commitrequest.FillSpan{Offset: 0, Len: 8, Value: commitrequest.FillCommitTimeMicrosLE64},
		commitrequest.FillSpan{Offset: 8, Len: 8, Value: commitrequest.FillCommitLSNBE64},
	)
	commitFills := func(n int) (reads, puts uint64) {
		fills := make([]commitrequest.CommitFill, n)
		for i := range n {
			fills[i] = commitrequest.CommitFill{
				Key:      fmt.Appendf(nil, "fill/%04d", i),
				Template: tmpl,
			}
		}
		before := ioReads
		ans, err := a.Commit(t.Context(), Request{Snapshot: j.last, CommitFills: fills})
		if err != nil || ans.Kind != Committed {
			t.Fatalf("Commit(%d fills) = (%+v, %v), want Committed", n, ans, err)
		}
		a.Release(ans.Ticket)
		muts := decodeEntryMutations(t, j, ans.LSN)
		for _, m := range muts {
			if _, ok := m.(logentry.TablePut); ok {
				puts++
			}
		}
		return ioReads - before, puts
	}

	workmeter.Check(t, "commit_fills_state_reads", workmeter.Sizes{Small: 10, Large: 100}, workmeter.Flat{Slack: 0}, func(n int) uint64 {
		reads, puts := commitFills(n)
		if reads != 0 {
			t.Fatalf("Commit(%d fills) performed %d ReadState/ReadChunk calls, want 0", n, reads)
		}
		if puts != uint64(n) {
			t.Fatalf("Commit(%d fills) wrote %d TablePuts, want %d", n, puts, n)
		}
		return reads
	})
	workmeter.Check(t, "commit_fills_wal_puts", workmeter.Sizes{Small: 10, Large: 100}, workmeter.Proportional{Factor: 10}, func(n int) uint64 {
		_, puts := commitFills(n)
		if puts != uint64(n) {
			t.Fatalf("Commit(%d fills) wrote %d TablePuts, want %d", n, puts, n)
		}
		return puts
	})
}

func runBothCommitModes(t *testing.T, fn func(t *testing.T, e *streamEnv, submit func(Request) (Answer, error))) {
	t.Helper()
	for _, mode := range []string{"Commit", "Alone.Commit"} {
		t.Run(mode, func(t *testing.T) {
			e := newStreamEnv(0)
			submit := func(req Request) (Answer, error) {
				if mode == "Commit" {
					return e.a.Commit(t.Context(), req)
				}
				alone, err := e.a.Alone(t.Context())
				if err != nil {
					t.Fatalf("Alone: %v", err)
				}
				return alone.Commit(t.Context(), req)
			}
			fn(t, e, submit)
		})
	}
}

func TestCommitFillValidationRejections(t *testing.T) {
	tmpl := mustTemplate(t, make([]byte, 8), commitrequest.FillSpan{Offset: 0, Len: 8, Value: commitrequest.FillCommitTimeMicrosLE64})
	bmKey, err := tablekey.BitmapForwardKey(7, 2, keyspace.NoTenant(), tablekey.BitmapOf(tablekey.Int64(1)), 0)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name    string
		req     Request
		wantErr string
	}{
		{
			name: "empty key",
			req:  Request{CommitFills: []commitrequest.CommitFill{{Key: nil, Template: tmpl}}},
		},
		{
			name: "invalid template",
			req:  Request{CommitFills: []commitrequest.CommitFill{{Key: []byte("f"), Template: commitrequest.ValueTemplate{}}}},
		},
		{
			name: "duplicate fill key",
			req: Request{CommitFills: []commitrequest.CommitFill{
				{Key: []byte("dup"), Template: tmpl},
				{Key: []byte("dup"), Template: tmpl},
			}},
		},
		{
			name: "collides with mark key",
			req: Request{
				Marks:       []Mark{{Key: []byte("mk"), Value: commitrequest.LeaderTime}},
				CommitFills: []commitrequest.CommitFill{{Key: []byte("mk"), Template: tmpl}},
			},
		},
		{
			name: "collides with bitmap edit key",
			req: Request{
				BitmapEdits: []commitrequest.BitmapEdit{{Key: bmKey, Set: []uint16{3}}},
				CommitFills: []commitrequest.CommitFill{{Key: bmKey, Template: tmpl}},
			},
			wantErr: "bitmap edit",
		},
		{
			name: "collides with table put key",
			req: Request{
				Mutations:   []logentry.Mutation{logentry.TablePut{Key: []byte("p"), Value: []byte("v")}},
				CommitFills: []commitrequest.CommitFill{{Key: []byte("p"), Template: tmpl}},
			},
		},
		{
			name: "collides with table delete key",
			req: Request{
				Mutations:   []logentry.Mutation{logentry.TableDelete{Key: []byte("d")}},
				CommitFills: []commitrequest.CommitFill{{Key: []byte("d"), Template: tmpl}},
			},
		},
	}
	runBothCommitModes(t, func(t *testing.T, e *streamEnv, submit func(Request) (Answer, error)) {
		before := e.j.last
		for _, tc := range cases {
			req := tc.req
			req.Snapshot = e.j.last
			_, err := submit(req)
			if err == nil {
				t.Errorf("%s: succeeded, want validation error", tc.name)
			} else if tc.wantErr != "" && !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("%s: err = %q, want substring %q", tc.name, err.Error(), tc.wantErr)
			}
			if e.j.last != before {
				t.Fatalf("%s: journal appended entry (%d -> %d)", tc.name, before, e.j.last)
			}
		}
	})
}

func TestEmitCompletionValidationRejections(t *testing.T) {
	tmpl := mustTemplate(t, make([]byte, 8), commitrequest.FillSpan{Offset: 0, Len: 8, Value: commitrequest.FillCommitTimeMicrosLE64})
	bmKey, err := tablekey.BitmapForwardKey(7, 2, keyspace.NoTenant(), tablekey.BitmapOf(tablekey.Int64(1)), 0)
	if err != nil {
		t.Fatal(err)
	}
	resFn := func(context.Context, commitrequest.AssignedEmits) error { return nil }
	recFn := func(context.Context, commitrequest.AssignedEmits) ([]byte, error) { return []byte("ok"), nil }
	recMark := func(k string, v commitrequest.Value) Mark {
		return Mark{Key: []byte(k), Value: v}
	}
	runBothCommitModes(t, func(t *testing.T, e *streamEnv, submit func(Request) (Answer, error)) {
		emitOp := []commitrequest.StreamOp{e.emit(1, "a", 10, commitrequest.StreamLimits{})}
		cases := []struct {
			name    string
			req     Request
			wantErr string
		}{
			{
				name: "zero EmitCompletion",
				req:  Request{StreamOps: emitOp, EmitCompletion: opt.Some(commitrequest.EmitCompletion{})},
			},
			{
				name: "nil Results callback",
				req:  Request{StreamOps: emitOp, EmitCompletion: opt.Some(commitrequest.CompleteEmitResults(nil))},
			},
			{
				name: "nil Record callback",
				req:  Request{StreamOps: emitOp, EmitCompletion: opt.Some(commitrequest.CompleteEmitRecord(recMark("r", commitrequest.LeaderTime), nil))},
			},
			{
				name: "empty Record key",
				req:  Request{StreamOps: emitOp, EmitCompletion: opt.Some(commitrequest.CompleteEmitRecord(Mark{Value: commitrequest.LeaderTime}, recFn))},
			},
			{
				name: "invalid Record mark value",
				req:  Request{StreamOps: emitOp, EmitCompletion: opt.Some(commitrequest.CompleteEmitRecord(recMark("r", commitrequest.Counter), recFn))},
			},
			{
				name: "no StreamOps",
				req:  Request{EmitCompletion: opt.Some(commitrequest.CompleteEmitResults(resFn))},
			},
			{
				name: "non-AssignsEmit StreamOp",
				req: Request{
					StreamOps:      []commitrequest.StreamOp{commitrequest.StreamTruncate{Stream: 1, Tenant: keyspace.ForTenant(testTenantType, "a")}},
					EmitCompletion: opt.Some(commitrequest.CompleteEmitResults(resFn)),
				},
			},
			{
				name: "Record writes Stream state key",
				req: Request{
					StreamOps:      emitOp,
					EmitCompletion: opt.Some(commitrequest.CompleteEmitRecord(Mark{Key: streamkey.StreamShardStatsKey(1), Value: commitrequest.LeaderTime}, recFn)),
				},
				wantErr: "state of the streams",
			},
			{
				name: "Record collides with Mark",
				req: Request{
					StreamOps:      emitOp,
					Marks:          []Mark{recMark("mk", commitrequest.LeaderTime)},
					EmitCompletion: opt.Some(commitrequest.CompleteEmitRecord(recMark("mk", commitrequest.MarkCommitPos), recFn)),
				},
			},
			{
				name: "Record collides with CommitFill",
				req: Request{
					StreamOps:      emitOp,
					CommitFills:    []commitrequest.CommitFill{{Key: []byte("cf"), Template: tmpl}},
					EmitCompletion: opt.Some(commitrequest.CompleteEmitRecord(recMark("cf", commitrequest.LeaderTime), recFn)),
				},
			},
			{
				name: "Record collides with BitmapEdit",
				req: Request{
					StreamOps:      emitOp,
					BitmapEdits:    []commitrequest.BitmapEdit{{Key: bmKey, Set: []uint16{3}}},
					EmitCompletion: opt.Some(commitrequest.CompleteEmitRecord(Mark{Key: bmKey, Value: commitrequest.LeaderTime}, recFn)),
				},
				wantErr: "bitmap edit",
			},
			{
				name: "Record collides with TablePut",
				req: Request{
					StreamOps:      emitOp,
					Mutations:      []logentry.Mutation{logentry.TablePut{Key: []byte("mp"), Value: []byte("v")}},
					EmitCompletion: opt.Some(commitrequest.CompleteEmitRecord(recMark("mp", commitrequest.LeaderTime), recFn)),
				},
			},
			{
				name: "Record collides with TableDelete",
				req: Request{
					StreamOps:      emitOp,
					Mutations:      []logentry.Mutation{logentry.TableDelete{Key: []byte("md")}},
					EmitCompletion: opt.Some(commitrequest.CompleteEmitRecord(recMark("md", commitrequest.LeaderTime), recFn)),
				},
			},
		}
		before := e.j.last
		for _, tc := range cases {
			req := tc.req
			req.Snapshot = e.j.last
			_, err := submit(req)
			if err == nil {
				t.Errorf("%s: succeeded, want validation error", tc.name)
			} else if tc.wantErr != "" && !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("%s: err = %q, want substring %q", tc.name, err.Error(), tc.wantErr)
			}
			if e.j.last != before {
				t.Fatalf("%s: journal appended entry (%d -> %d)", tc.name, before, e.j.last)
			}
		}
	})
}

func TestCommitFillsAndEmitCompletionStreamGuards(t *testing.T) {
	e := newStreamEnv(0)
	tmpl := mustTemplate(t, make([]byte, 8), commitrequest.FillSpan{Offset: 0, Len: 8, Value: commitrequest.FillCommitTimeMicrosLE64})
	emit := e.emit(1, "a", 10, commitrequest.StreamLimits{})

	// CommitFill targeting a Stream state key alongside StreamOps is rejected.
	if _, err := e.a.Commit(t.Context(), Request{
		Snapshot:    e.j.last,
		StreamOps:   []commitrequest.StreamOp{emit},
		CommitFills: []commitrequest.CommitFill{{Key: streamkey.StreamShardStatsKey(1), Template: tmpl}},
	}); err == nil || !strings.Contains(err.Error(), "state of the streams") {
		t.Fatalf("CommitFill on stream key = %v, want stream state rejection", err)
	}

	// opCheck.alone rejects CommitFills or EmitCompletion paired with RunsAlone op.
	deliver := commitrequest.ConsumerDeliver{Stream: 1, Consumer: 2, Max: 1}
	if _, err := e.a.Commit(t.Context(), Request{
		Snapshot:    e.j.last,
		StreamOps:   []commitrequest.StreamOp{deliver},
		CommitFills: []commitrequest.CommitFill{{Key: []byte("cf"), Template: tmpl}},
	}); err == nil || !strings.Contains(err.Error(), "runs alone") {
		t.Fatalf("RunsAlone with CommitFills = %v, want runs alone rejection", err)
	}
	if _, err := e.a.Commit(t.Context(), Request{
		Snapshot:       e.j.last,
		StreamOps:      []commitrequest.StreamOp{deliver},
		EmitCompletion: opt.Some(commitrequest.CompleteEmitResults(func(context.Context, commitrequest.AssignedEmits) error { return nil })),
	}); err == nil || !strings.Contains(err.Error(), "runs alone") {
		t.Fatalf("RunsAlone with EmitCompletion = %v, want runs alone rejection", err)
	}

	// checkEmit rejects unknown NameConflict and non-default policy without name.
	badPolicy := after(e.emit(1, "a", 10, commitrequest.StreamLimits{}), time.Minute, 1)
	badPolicy.Event.HasName, badPolicy.Event.Name = true, logentry.NewEventText("n")
	badPolicy.Schedule.NameConflict = commitrequest.NameConflict(99)
	if _, err := e.commitOps(t, badPolicy); err == nil || !strings.Contains(err.Error(), "name conflict policy") {
		t.Fatalf("unknown NameConflict = %v, want rejection", err)
	}
	for _, nc := range []commitrequest.NameConflict{commitrequest.NameConflictIgnore, commitrequest.NameConflictInvariant} {
		unnamed := after(e.emit(1, "a", 10, commitrequest.StreamLimits{}), time.Minute, 2)
		unnamed.Schedule.NameConflict = nc
		if _, err := e.commitOps(t, unnamed); err == nil || !strings.Contains(err.Error(), "no name") {
			t.Fatalf("NameConflict %d without name = %v, want rejection", nc, err)
		}
	}
}

func TestCommitFillsCoexistWithMarksEmitCompletionAndPromoteDue(t *testing.T) {
	e := newStreamEnv(0)
	lim := commitrequest.StreamLimits{}
	due := at(e.emit(1, "a", 10, lim), t0.Add(100*time.Millisecond).UnixMicro(), 1)
	e.mustCommit(t, due)
	before := e.j.last
	e.clk.add(time.Second)

	timeTmpl := mustTemplate(
		t,
		[]byte("T\x00\x00\x00\x00\x00\x00\x00\x00V\x00"),
		commitrequest.FillSpan{Offset: 1, Len: 8, Value: commitrequest.FillCommitTimeMicrosLE64},
		commitrequest.FillSpan{Offset: 10, Len: 1, Value: commitrequest.FillCommitTimeProtoInt64},
	)
	lsnTmpl := mustTemplate(
		t,
		[]byte("L\x00\x00\x00\x00\x00\x00\x00\x00"),
		commitrequest.FillSpan{Offset: 1, Len: 8, Value: commitrequest.FillCommitLSNBE64},
	)
	ev := after(e.emit(1, "a", 10, lim), time.Minute, 2)
	ev.Event.HasName, ev.Event.Name = true, logentry.NewEventText("unique")
	ev.Schedule.NameConflict = commitrequest.NameConflictInvariant

	var gotAssigned commitrequest.AssignedEmits
	recMark := Mark{Key: []byte("rec"), Prefix: []byte("R"), Value: commitrequest.MarkCommitPos}
	suffix := []byte("-suffix")
	req := Request{
		Snapshot:  e.j.last,
		Mutations: []logentry.Mutation{logentry.TablePut{Key: []byte("m0"), Value: []byte("v0")}},
		Marks:     []Mark{{Key: []byte("mk"), Prefix: []byte("M"), Value: commitrequest.LeaderTime}},
		CommitFills: []commitrequest.CommitFill{
			{Key: []byte("cf-time"), Template: timeTmpl},
			{Key: []byte("cf-lsn"), Template: lsnTmpl},
		},
		StreamOps: []commitrequest.StreamOp{ev},
		EmitCompletion: opt.Some(commitrequest.CompleteEmitRecord(recMark, func(_ context.Context, ae commitrequest.AssignedEmits) ([]byte, error) {
			gotAssigned = ae
			return suffix, nil
		})),
	}
	ans, err := e.a.Commit(t.Context(), req)
	if err != nil || ans.Kind != Committed {
		t.Fatalf("Commit = (%+v, %v), want Committed", ans, err)
	}
	aPos, ok := ans.CommitPos.Get()
	if !ok {
		t.Fatal("missing CommitPos on Committed answer")
	}
	if ans.LSN <= before+1 {
		t.Fatalf("LSN = %d, want > %d (promoteDue must shift CommitPos.LSN)", ans.LSN, before+1)
	}
	if gotAssigned.CommitPos != aPos || len(gotAssigned.Emits) != 1 || gotAssigned.Emits[0].Ignored {
		t.Fatalf("callback got %+v, want CommitPos %+v and 1 non-ignored emit", gotAssigned, aPos)
	}

	muts := decodeEntryMutations(t, e.j, ans.LSN)
	date := ids.EpochMicrosOf(ans.CommitTime)
	wantTime, err := timeTmpl.Materialize(date, aPos)
	if err != nil {
		t.Fatalf("Materialize timeTmpl: %v", err)
	}
	wantLSN, err := lsnTmpl.Materialize(date, aPos)
	if err != nil {
		t.Fatalf("Materialize lsnTmpl: %v", err)
	}
	wantRec := recMark.FillCommitPos(ans.CommitTime, aPos, opt.Some(suffix))
	wantMark := req.Marks[0].FillLeaderTime(ans.CommitTime, opt.None[[]byte]())

	// Check ordering: m0, mk, cf-time, cf-lsn, ..., rec last.
	put := func(i int) logentry.TablePut {
		t.Helper()
		p, ok := muts[i].(logentry.TablePut)
		if !ok {
			t.Fatalf("mutation %d is %T, want TablePut", i, muts[i])
		}
		return p
	}
	if p := put(0); string(p.Key) != "m0" || string(p.Value) != "v0" {
		t.Fatalf("put[0] = %q:%q, want m0:v0", p.Key, p.Value)
	}
	if p := put(1); string(p.Key) != "mk" || !bytes.Equal(p.Value, wantMark) {
		t.Fatalf("put[1] = %q:%x, want mk:%x", p.Key, p.Value, wantMark)
	}
	if p := put(2); string(p.Key) != "cf-time" || !bytes.Equal(p.Value, wantTime) {
		t.Fatalf("put[2] = %q:%x, want cf-time:%x", p.Key, p.Value, wantTime)
	}
	if p := put(3); string(p.Key) != "cf-lsn" || !bytes.Equal(p.Value, wantLSN) {
		t.Fatalf("put[3] = %q:%x, want cf-lsn:%x", p.Key, p.Value, wantLSN)
	}
	if p := put(len(muts) - 1); string(p.Key) != "rec" || !bytes.Equal(p.Value, wantRec) {
		t.Fatalf("last put = %q:%x, want rec:%x", p.Key, p.Value, wantRec)
	}
}

func TestCompleteEmitRecordLeaderTimeValue(t *testing.T) {
	e := newStreamEnv(0)
	recMark := Mark{
		Key:    []byte("rec-lt"),
		Prefix: []byte("P"),
		Value:  commitrequest.LeaderTime,
		Suffix: []byte("-orig"),
	}
	suffix := []byte("-suffix")
	ans, err := e.a.Commit(t.Context(), Request{
		Snapshot:  e.j.last,
		StreamOps: []commitrequest.StreamOp{e.emit(1, "a", 10, commitrequest.StreamLimits{})},
		EmitCompletion: opt.Some(commitrequest.CompleteEmitRecord(recMark, func(context.Context, commitrequest.AssignedEmits) ([]byte, error) {
			return suffix, nil
		})),
	})
	if err != nil || ans.Kind != Committed {
		t.Fatalf("Commit = (%+v, %v), want Committed", ans, err)
	}
	e.a.Release(ans.Ticket)
	aPos, ok := ans.CommitPos.Get()
	if !ok {
		t.Fatal("missing CommitPos on Committed answer")
	}
	muts := decodeEntryMutations(t, e.j, ans.LSN)
	last, ok := muts[len(muts)-1].(logentry.TablePut)
	if !ok || string(last.Key) != "rec-lt" {
		t.Fatalf("last mutation = %#v, want TablePut for rec-lt", muts[len(muts)-1])
	}
	want := recMark.FillLeaderTime(ans.CommitTime, opt.Some(suffix))
	wrongPos := recMark.FillCommitPos(ans.CommitTime, aPos, opt.Some(suffix))
	if bytes.Equal(last.Value, wrongPos) {
		t.Fatalf("last put value unexpectedly matched FillCommitPos: %x", last.Value)
	}
	if !bytes.Equal(last.Value, want) {
		t.Fatalf("last put value = %x, want %x", last.Value, want)
	}
}

func TestCompleteEmitRecordInvalidatesBitmapCache(t *testing.T) {
	e := newStreamEnv(0)
	bmKey, err := tablekey.BitmapForwardKey(7, 2, keyspace.NoTenant(), tablekey.BitmapOf(tablekey.Int64(1)), 0)
	if err != nil {
		t.Fatal(err)
	}
	ans1 := commit(t, e.a, Request{
		Snapshot:    e.j.last,
		BitmapEdits: []commitrequest.BitmapEdit{{Key: bmKey, Set: []uint16{3}}},
	})
	e.a.Release(ans1.Ticket)
	e.a.bitmaps.mu.Lock()
	liveBefore := e.a.bitmaps.liveLocked(bmKey)
	e.a.bitmaps.mu.Unlock()
	if liveBefore == nil {
		t.Fatal("bitmap chunk not cached after initial BitmapEdit commit")
	}

	ans2, err := e.a.Commit(t.Context(), Request{
		Snapshot:  e.j.last,
		StreamOps: []commitrequest.StreamOp{e.emit(1, "a", 10, commitrequest.StreamLimits{})},
		EmitCompletion: opt.Some(commitrequest.CompleteEmitRecord(
			Mark{Key: bmKey, Value: commitrequest.LeaderTime},
			func(context.Context, commitrequest.AssignedEmits) ([]byte, error) { return []byte("s"), nil },
		)),
	})
	if err != nil || ans2.Kind != Committed {
		t.Fatalf("Commit = (%+v, %v), want Committed", ans2, err)
	}
	e.a.Release(ans2.Ticket)
	e.a.bitmaps.mu.Lock()
	liveAfter := e.a.bitmaps.liveLocked(bmKey)
	floor := e.a.bitmaps.floor
	e.a.bitmaps.mu.Unlock()
	if liveAfter != nil {
		t.Fatalf("bitmap cache still holds chunk of LSN %d after CompleteEmitRecord at LSN %d", liveAfter.lsn, ans2.LSN)
	}
	if floor < ans2.LSN {
		t.Fatalf("bitmap floor = %d, want >= %d", floor, ans2.LSN)
	}
}

func TestCommitFillInvalidatesCachedStreamState(t *testing.T) {
	e := newStreamEnv(0)
	lim := commitrequest.StreamLimits{}
	e.mustCommit(t, e.emit(1, "a", 10, lim))
	tmpl := mustTemplate(t, make([]byte, 8), commitrequest.FillSpan{Offset: 0, Len: 8, Value: commitrequest.FillCommitTimeMicrosLE64})
	ans, err := e.a.Commit(t.Context(), Request{
		Snapshot:    e.j.last,
		CommitFills: []commitrequest.CommitFill{{Key: streamkey.StreamShardStatsKey(1), Template: tmpl}},
	})
	if err != nil || ans.Kind != Committed {
		t.Fatalf("Commit = (%+v, %v), want Committed", ans, err)
	}
	e.a.Release(ans.Ticket)
	// The fill wrote 8 bytes that do not decode as stats, so an EMIT that
	// reloads state fails, while an EMIT reading stale cached stats commits.
	if next, err := e.commitOps(t, e.emit(1, "a", 10, lim)); err == nil {
		t.Fatalf("emit = %+v on stale cached stats, want error reading fill value", next)
	}
}

func TestCommitFillInvalidatesBitmapCacheAndKeepsCounter(t *testing.T) {
	e := newStreamEnv(0)
	bmKey, err := tablekey.BitmapForwardKey(7, 2, keyspace.NoTenant(), tablekey.BitmapOf(tablekey.Int64(1)), 0)
	if err != nil {
		t.Fatal(err)
	}
	// Populate bitmap cache with a canonical chunk via BitmapEdits.
	ans1 := commit(t, e.a, Request{
		Snapshot:    e.j.last,
		BitmapEdits: []commitrequest.BitmapEdit{{Key: bmKey, Set: []uint16{3}}},
	})
	e.a.Release(ans1.Ticket)
	e.a.bitmaps.mu.Lock()
	_, cachedBefore := e.a.bitmaps.entries[string(bmKey)]
	e.a.bitmaps.mu.Unlock()
	if !cachedBefore {
		t.Fatal("bitmap chunk not cached after initial BitmapEdit commit")
	}

	// Prepare a counter via TakeNumber alongside the CommitFill overwriting bmKey.
	cntKey, err := tablekey.RowIdCounterKey(9, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	s := &state{values: map[string]uint64{}}
	n := take(t, e.a, s, string(cntKey), 100)
	if n != 1 {
		t.Fatalf("TakeNumber = %d, want 1", n)
	}
	tmpl := mustTemplate(t, make([]byte, 8), commitrequest.FillSpan{Offset: 0, Len: 8, Value: commitrequest.FillCommitTimeMicrosLE64})
	ans2 := commit(t, e.a, Request{
		Snapshot:    e.j.last,
		Marks:       []Mark{counterMark(string(cntKey))},
		CommitFills: []commitrequest.CommitFill{{Key: bmKey, Template: tmpl}},
	})
	e.a.Release(ans2.Ticket)

	// Materialized CommitFill must be in baseMutations and invalidate bitmap cache.
	e.a.bitmaps.mu.Lock()
	_, cachedAfter := e.a.bitmaps.entries[string(bmKey)]
	floor := e.a.bitmaps.floor
	e.a.bitmaps.mu.Unlock()
	if cachedAfter {
		t.Fatal("bitmap cache still holds key overwritten by CommitFill")
	}
	if floor < ans2.LSN {
		t.Fatalf("bitmap floor = %d, want >= %d", floor, ans2.LSN)
	}

	// Counter remains tracked and did not get dropped as an external overwrite.
	e.a.counters.mu.Lock()
	c, ok := e.a.counters.held[string(cntKey)]
	e.a.counters.mu.Unlock()
	if !ok || c.written != 1 || c.at != ans2.LSN {
		t.Fatalf("counter state after CommitFill+Mark = (ok=%v written=%d at=%d), want (true, 1, %d)", ok, c.written, c.at, ans2.LSN)
	}
}

func TestCommitFillAndEmitCompletionLSNMismatchContract(t *testing.T) {
	lsnTmpl := mustTemplate(t, make([]byte, 8), commitrequest.FillSpan{Offset: 0, Len: 8, Value: commitrequest.FillCommitLSNBE64})
	timeTmpl := mustTemplate(
		t,
		make([]byte, 9),
		commitrequest.FillSpan{Offset: 0, Len: 8, Value: commitrequest.FillCommitTimeMicrosLE64},
		commitrequest.FillSpan{Offset: 8, Len: 1, Value: commitrequest.FillCommitTimeProtoInt64},
	)
	bumpJournal := func(e *streamEnv) logentry.LSN {
		data, err := logentry.EncodeEntry(logentry.Entry{LeaderTime: ids.StampOf(t0)})
		if err != nil {
			t.Fatal(err)
		}
		e.j.mu.Lock()
		e.j.last++
		e.j.entries[e.j.last] = data
		want := e.j.last + 1
		e.j.mu.Unlock()
		return want
	}
	checkUnknown := func(t *testing.T, e *streamEnv, ans Answer, err error, wantLSN logentry.LSN) {
		t.Helper()
		if err != nil {
			t.Fatalf("Commit returned outer error %v, want nil with Unknown", err)
		}
		if ans.Kind != Unknown || ans.LSN != wantLSN || ans.Ticket.LSN() != wantLSN || ans.Ticket.LSN() == 0 {
			t.Fatalf("answer = %+v, want Unknown with LSN/Ticket %d", ans, wantLSN)
		}
		de, ok := errors.AsType[*dberr.Error](ans.Err)
		if !ok || de.Reason() != reasons.Internal || !strings.Contains(de.Detail(), "commit position holds the LSN") {
			t.Fatalf("answer Err = %v, want INTERNAL commit position mismatch", ans.Err)
		}
		e.a.appender.waits.mu.Lock()
		left := len(e.a.appender.waits.byTicket)
		e.a.appender.waits.mu.Unlock()
		if left != 0 {
			t.Fatalf("%d waits left after LSN mismatch, want 0", left)
		}
	}

	t.Run("FillCommitLSNBE64 arms usedCommitPos", func(t *testing.T) {
		e := newStreamEnv(0)
		wantLSN := bumpJournal(e)
		ans, err := e.a.Commit(t.Context(), Request{
			CommitFills: []commitrequest.CommitFill{{Key: []byte("lsn"), Template: lsnTmpl}},
		})
		checkUnknown(t, e, ans, err, wantLSN)
	})
	t.Run("CompleteEmitResults arms usedCommitPos", func(t *testing.T) {
		e := newStreamEnv(0)
		wantLSN := bumpJournal(e)
		ans, err := e.a.Commit(t.Context(), Request{
			StreamOps:      []commitrequest.StreamOp{e.emit(1, "a", 10, commitrequest.StreamLimits{})},
			EmitCompletion: opt.Some(commitrequest.CompleteEmitResults(func(context.Context, commitrequest.AssignedEmits) error { return nil })),
		})
		checkUnknown(t, e, ans, err, wantLSN)
	})
	t.Run("CompleteEmitRecord with LeaderTime arms usedCommitPos", func(t *testing.T) {
		e := newStreamEnv(0)
		wantLSN := bumpJournal(e)
		ans, err := e.a.Commit(t.Context(), Request{
			StreamOps: []commitrequest.StreamOp{e.emit(1, "a", 10, commitrequest.StreamLimits{})},
			EmitCompletion: opt.Some(commitrequest.CompleteEmitRecord(
				Mark{Key: []byte("rec"), Value: commitrequest.LeaderTime},
				func(context.Context, commitrequest.AssignedEmits) ([]byte, error) { return []byte("s"), nil },
			)),
		})
		checkUnknown(t, e, ans, err, wantLSN)
	})
	t.Run("timestamp-only CommitFill does not arm usedCommitPos", func(t *testing.T) {
		e := newStreamEnv(0)
		wantLSN := bumpJournal(e)
		ans, err := e.a.Commit(t.Context(), Request{
			CommitFills: []commitrequest.CommitFill{{Key: []byte("ts"), Template: timeTmpl}},
		})
		if err != nil || ans.Kind != Committed || ans.LSN != wantLSN {
			t.Fatalf("timestamp-only CommitFill = (%+v, %v), want Committed at LSN %d", ans, err, wantLSN)
		}
		e.a.Release(ans.Ticket)
	})
}

func TestNameConflictInvariantAndEmitCompletionFailureRollback(t *testing.T) {
	lim := commitrequest.StreamLimits{}
	cntKey, err := tablekey.RowIdCounterKey(5, keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	callbackErr := errors.New("emit completion rejected")
	const wantInvariantMsg = "the commit found a scheduled event with the name of an event of the transaction, whose name the transaction found free"

	cases := []struct {
		name        string
		conflict    commitrequest.NameConflict
		eventName   string
		completion  opt.Val[commitrequest.EmitCompletion]
		wantReason  opt.Val[reasons.Error]
		wantErrText string
	}{
		{
			name:        "NameConflictInvariant",
			conflict:    commitrequest.NameConflictInvariant,
			eventName:   "taken",
			wantReason:  opt.Some(reasons.Internal),
			wantErrText: wantInvariantMsg,
		},
		{
			name:        "CompleteEmitResults error",
			conflict:    commitrequest.NameConflictFail,
			eventName:   "free",
			completion:  opt.Some(commitrequest.CompleteEmitResults(func(context.Context, commitrequest.AssignedEmits) error { return callbackErr })),
			wantErrText: callbackErr.Error(),
		},
		{
			name:      "CompleteEmitRecord empty suffix",
			conflict:  commitrequest.NameConflictFail,
			eventName: "free",
			completion: opt.Some(commitrequest.CompleteEmitRecord(
				Mark{Key: []byte("rec"), Value: commitrequest.MarkCommitPos},
				func(context.Context, commitrequest.AssignedEmits) ([]byte, error) { return []byte{}, nil },
			)),
			wantErrText: "empty suffix",
		},
		{
			name:      "CompleteEmitRecord error with non-empty suffix",
			conflict:  commitrequest.NameConflictFail,
			eventName: "free",
			completion: opt.Some(commitrequest.CompleteEmitRecord(
				Mark{Key: []byte("rec"), Value: commitrequest.MarkCommitPos},
				func(context.Context, commitrequest.AssignedEmits) ([]byte, error) {
					return []byte("partial"), callbackErr
				},
			)),
			wantErrText: callbackErr.Error(),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			runBothCommitModes(t, func(t *testing.T, e *streamEnv, submit func(Request) (Answer, error)) {
				taken := after(e.emit(1, "a", 10, lim), time.Hour, 1)
				taken.Event.HasName, taken.Event.Name = true, logentry.NewEventText("taken")
				firstAns := e.mustCommit(t, taken)
				if len(firstAns.Emits) != 1 || firstAns.Emits[0].Seq != 1 {
					t.Fatalf("seed emit = %+v, want Seq 1", firstAns.Emits)
				}
				s := &state{values: map[string]uint64{}}
				if n := take(t, e.a, s, string(cntKey), 100); n != 1 {
					t.Fatalf("seed TakeNumber = %d, want 1", n)
				}
				beforeLSN := e.j.last

				ev := after(e.emit(1, "a", 10, lim), time.Hour, 2)
				ev.Event.HasName, ev.Event.Name = true, logentry.NewEventText(tc.eventName)
				ev.Schedule.NameConflict = tc.conflict
				req := Request{
					Snapshot:       e.j.last,
					Marks:          []Mark{counterMark(string(cntKey))},
					CounterRaises:  []commitrequest.CounterRaise{{Key: cntKey, Limit: 100, Floor: 5}},
					StreamOps:      []commitrequest.StreamOp{ev},
					EmitCompletion: tc.completion,
				}
				_, err := submit(req)
				if err == nil {
					t.Fatal("submit succeeded, want error")
				}
				if r, ok := tc.wantReason.Get(); ok {
					wantReason(t, tc.name, err, r)
					de, ok := errors.AsType[*dberr.Error](err)
					if !ok || !strings.Contains(de.Detail(), tc.wantErrText) {
						t.Fatalf("detail = %q, want substring %q", de.Detail(), tc.wantErrText)
					}
				} else if !strings.Contains(err.Error(), tc.wantErrText) {
					t.Fatalf("err = %q, want substring %q", err.Error(), tc.wantErrText)
				}
				if e.j.last != beforeLSN {
					t.Fatalf("journal LSN changed: %d -> %d", beforeLSN, e.j.last)
				}
				// Next stream emit still gets Seq 2 (the failed commit consumed no sequence number).
				nextAns := e.mustCommit(t, e.emit(1, "a", 10, lim))
				if len(nextAns.Emits) != 1 || nextAns.Emits[0].Seq != 2 {
					t.Fatalf("next emit Seq = %+v, want Seq 2", nextAns.Emits)
				}
				// Counter was not raised to Floor 5; next TakeNumber returns 2.
				if nextNum := take(t, e.a, s, string(cntKey), 100); nextNum != 2 {
					t.Fatalf("next TakeNumber = %d, want 2 (failed commit must not raise counter)", nextNum)
				}
			})
		})
	}

	// Verify NameConflictFail and NameConflictIgnore behavior explicitly.
	e := newStreamEnv(0)
	seed := named(after(e.emit(1, "a", 10, lim), time.Hour, 1), "dup", false)
	e.mustCommit(t, seed)
	if _, err := e.commitOps(t, named(after(e.emit(1, "a", 10, lim), time.Hour, 2), "dup", false)); !hasReason(err, reasons.NamedEventExists) {
		t.Fatalf("NameConflictFail err = %v, want NAMED_EVENT_EXISTS", err)
	}
	ign := named(after(e.emit(1, "a", 10, lim), time.Hour, 3), "dup", true)
	ignAns := e.mustCommit(t, ign)
	if len(ignAns.Emits) != 1 || !ignAns.Emits[0].Ignored || ignAns.Emits[0].EventID != ign.Event.EventID {
		t.Fatalf("NameConflictIgnore emits = %+v, want Ignored=true for %x", ignAns.Emits, ign.Event.EventID)
	}
}
