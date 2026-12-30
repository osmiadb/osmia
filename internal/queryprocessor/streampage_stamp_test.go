package queryprocessor

import (
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/outboxkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// An event emitted asynchronously at T1 that arrives after a local write at T2
// is still returned by WHERE _emitted_at < T2 ORDER BY _seq both with a page
// size of 10 and without a page size.
func TestEmitAsyncBeforeLocalWriteVisibleWithAndWithoutPageSize(t *testing.T) {
	e := newEnv(t, true)
	clk := &fixedClock{now: t0}
	p := e.start(t, clk)
	batch(t, p, step("CREATE STREAM ev2 (type Nullable(STRING), payload Nullable(BYTES))"))
	sid := mustStreamID(t, p, "ev2")
	t1 := ids.EpochMicrosOf(t0)
	clk.now = t0.Add(time.Second)
	batch(t, p, step("EMIT INTO ev2 (type, payload) VALUES ('local', X'02')"))
	t2 := mustReadEmittedAt(t, p, "ev2", "local")

	// Deliver the earlier async event at t0+2s (stamp T3 > T2, _emitted_at = T1 < T2).
	clk.now = t0.Add(2 * time.Second)
	var eventID [16]byte
	eventID[15] = 1
	lsn := mustReadLSN(t, p.journal)
	deliv := commitrequest.OutboxDeliver{
		Group:  mustOutboxGroup(sid),
		Limits: commitrequest.StreamLimits{},
		Events: []commitrequest.OutboxDeliverEvent{{
			Pos:            mustOutboxPos(1),
			OriginShardID:  ids.ShardID("s_other"),
			EmittedAtStamp: ids.StampOf(t0),
			Event: logentry.StreamEvent{
				EventID:   eventID,
				EmittedAt: t1,
				Payload:   logentry.NewEventBytes(mustEmptyStreamPayload(t, p, "ev2")),
			},
		}},
	}
	ans, err := p.adj.Commit(t.Context(), commitrequest.Request{
		Snapshot:           lsn,
		BaseCatalogVersion: ids.CatalogVersion(lsn),
		MinCommitTime:      opt.Some(ids.StampOf(t0).Next()),
		StreamOps:          []commitrequest.StreamOp{deliv},
	})
	if err != nil || ans.Kind != commitrequest.Committed {
		t.Fatalf("OutboxDeliver = (%+v, %v)", ans, err)
	}
	p.adj.Release(ans.Ticket)
	<-p.storage.Wait(ans.LSN)

	sql := "SELECT _seq FROM ev2 WHERE _emitted_at < TIMESTAMP '" + t2.Time().UTC().Format(time.RFC3339Nano) + "' ORDER BY _seq"
	unpaged, err := executeTx(p, t.Context(), tenant.Key{}, []Step{{SQL: sql}}, nil, nil)
	if err != nil {
		t.Fatalf("unpaged query: %v", err)
	}
	paged, err := executeTx(p, t.Context(), tenant.Key{}, []Step{{SQL: sql, PageSize: 10}}, nil, nil)
	if err != nil {
		t.Fatalf("paged query: %v", err)
	}
	if len(unpaged[0].Rows) != 1 || len(paged[0].Rows) != 1 {
		t.Fatalf("unpaged=%d rows, paged=%d rows; want 1 each (async event at T1 < T2)", len(unpaged[0].Rows), len(paged[0].Rows))
	}
	if !rowsEqual(unpaged[0].Rows, paged[0].Rows) {
		t.Fatalf("paged rows %v != unpaged rows %v", paged[0].Rows, unpaged[0].Rows)
	}
}

// A transaction that reads an old window with a page size (or the first page
// of an ORDER BY _seq DESC query ending inside the window) conflicts when a
// concurrent EMIT ASYNC INTO delivers an event with _emitted_at in that
// window, and does not conflict when _emitted_at is after the window.
func TestScanStreamPageEmittedAtConflict(t *testing.T) {
	runCase := func(t *testing.T, name, sql string, pageSize int, asyncAtOffset time.Duration, wantConflict bool) {
		t.Helper()
		e := newEnv(t, true)
		clk := &fixedClock{now: t0}
		p := e.start(t, clk)
		batch(t, p,
			step("CREATE TABLE marker (id INT64, PRIMARY KEY (id))"),
			step("CREATE STREAM s (type Nullable(STRING), payload Nullable(BYTES))"),
		)
		sid := mustStreamID(t, p, "s")
		// Window: [t0+10s, t0+15s), with later events at t0+20s..t0+25s.
		clk.now = t0.Add(11 * time.Second)
		batch(t, p, step("EMIT INTO s (type, payload) VALUES ('w1', X'01')"))
		clk.now = t0.Add(12 * time.Second)
		batch(t, p, step("EMIT INTO s (type, payload) VALUES ('w2', X'02')"))
		clk.now = t0.Add(13 * time.Second)
		batch(t, p, step("EMIT INTO s (type, payload) VALUES ('w3', X'03')"))
		clk.now = t0.Add(20 * time.Second)
		batch(t, p, step("EMIT INTO s (type, payload) VALUES ('late1', X'04')"))
		clk.now = t0.Add(21 * time.Second)
		batch(t, p, step("EMIT INTO s (type, payload) VALUES ('late2', X'05')"))

		err := p.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
			if _, err := it.Execute(Step{SQL: sql, PageSize: uint32(pageSize)}); err != nil {
				return Rollback, err
			}
			if _, err := it.Execute(step("INSERT INTO marker (id) VALUES (1)")); err != nil {
				return Rollback, err
			}
			// Concurrent EMIT ASYNC INTO before commit.
			clk.now = t0.Add(30 * time.Second)
			lsn := mustReadLSN(t, p.journal)
			asyncStamp := ids.StampOf(t0.Add(asyncAtOffset))
			var eventID [16]byte
			eventID[15] = 9
			deliv := commitrequest.OutboxDeliver{
				Group:  mustOutboxGroup(sid),
				Limits: commitrequest.StreamLimits{},
				Events: []commitrequest.OutboxDeliverEvent{{
					Pos:            mustOutboxPos(1),
					OriginShardID:  ids.ShardID("s_other"),
					EmittedAtStamp: asyncStamp,
					Event: logentry.StreamEvent{
						EventID:   eventID,
						EmittedAt: asyncStamp.EpochMicros(),
						Payload:   logentry.NewEventBytes(mustEmptyStreamPayload(t, p, "s")),
					},
				}},
			}
			ans, err := p.adj.Commit(t.Context(), commitrequest.Request{
				Snapshot:           lsn,
				BaseCatalogVersion: ids.CatalogVersion(lsn),
				MinCommitTime:      opt.Some(asyncStamp.Next()),
				StreamOps:          []commitrequest.StreamOp{deliv},
			})
			if err != nil || ans.Kind != commitrequest.Committed {
				t.Fatalf("concurrent OutboxDeliver (%s) = (%+v, %v)", name, ans, err)
			}
			p.adj.Release(ans.Ticket)
			<-p.storage.Wait(ans.LSN)
			return Commit, nil
		})
		if wantConflict {
			if errorReason(err) != reasons.TxConflict {
				t.Fatalf("%s: err = %v, want TX_CONFLICT", name, err)
			}
		} else if err != nil {
			t.Fatalf("%s: unexpected err = %v", name, err)
		}
	}

	lo := t0.Add(10 * time.Second).UTC().Format(time.RFC3339Nano)
	hi := t0.Add(15 * time.Second).UTC().Format(time.RFC3339Nano)
	ascSQL := "SELECT _seq FROM s WHERE _emitted_at >= TIMESTAMP '" + lo + "' AND _emitted_at < TIMESTAMP '" + hi + "' ORDER BY _seq"
	descSQL := "SELECT _seq FROM s WHERE _emitted_at >= TIMESTAMP '" + lo + "' AND _emitted_at < TIMESTAMP '" + hi + "' ORDER BY _seq DESC"

	runCase(t, "asc_in_window_conflicts", ascSQL, 10, 12*time.Second+500*time.Millisecond, true)
	runCase(t, "asc_after_window_commits", ascSQL, 10, 16*time.Second, false)
	runCase(t, "desc_first_page_in_window_conflicts", descSQL, 1, 12*time.Second+500*time.Millisecond, true)
}

// CREATE CONSUMER ... START AT TIMESTAMP saves whether T was at or before the
// commit time in catalog.StartTime. Later shard initialization uses that saved
// decision even after the clock jumps forward by a minute.
func TestConsumerStartAtTimestampDecisionSavedAtCreate(t *testing.T) {
	e := newEnv(t, true)
	clk := &fixedClock{now: t0}
	p := e.start(t, clk)

	tPast := t0.Add(-10 * time.Second).UTC().Format(time.RFC3339Nano)
	tFuture := t0.Add(10 * time.Second).UTC().Format(time.RFC3339Nano)
	batch(t, p,
		step("CREATE STREAM cs (type Nullable(STRING), payload Nullable(BYTES))"),
		step("CREATE CONSUMER c_past ON cs START AT TIMESTAMP '"+tPast+"'"),
		step("CREATE CONSUMER c_future ON cs START AT TIMESTAMP '"+tFuture+"'"),
	)

	// Confirm the saved catalog definitions carry the decision from CREATE time.
	checkCatalog := func(name string, want bool) catalog.ObjectID {
		t.Helper()
		view, err := p.storage.View()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = view.Close() }()
		cat := p.catalogs.Take(view.CatalogVersion())
		nt, found, err := cat.Reader(view.Get).Name(catalog.PublicID, name)
		if err != nil || !found {
			t.Fatalf("consumer %s lookup = (%+v, %v, %v)", name, nt, found, err)
		}
		desc, found, err := cat.Reader(view.Get).Descriptor(nt.ID)
		if err != nil || !found {
			t.Fatalf("consumer %s descriptor = (%v, %v)", name, found, err)
		}
		cons := desc.(*catalog.Consumer)
		_, takesLater, err := cons.CommittedStartTime()
		if err != nil {
			t.Fatalf("consumer %s CommittedStartTime: %v", name, err)
		}
		if takesLater != want {
			t.Fatalf("consumer %s saved TakesLater = %v, want %v", name, takesLater, want)
		}
		return nt.ID
	}
	checkCatalog("c_past", true)
	checkCatalog("c_future", false)
}

// CREATE CONSUMER ... START AT TIMESTAMP <past> followed by ALTER CONSUMER or
// ALTER STREAM RENAME in the same catalog transaction keeps the pending
// commit-time decision and commits with takesLater == true.
func TestCreateConsumerStartAtPastSurvivesAlterAndRenameInSameTx(t *testing.T) {
	tPast := t0.Add(-10 * time.Second).UTC().Format(time.RFC3339Nano)
	for _, tc := range []struct {
		name     string
		followUp string
	}{
		{"alter_consumer", "ALTER CONSUMER c_past SET max_deliver = 7"},
		{"alter_stream_rename", "ALTER STREAM cs RENAME TO cs_renamed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t, true)
			clk := &fixedClock{now: t0}
			p := e.start(t, clk)
			batch(t, p,
				step("CREATE STREAM cs (type Nullable(STRING), payload Nullable(BYTES))"),
				step("CREATE CONSUMER c_past ON cs START AT TIMESTAMP '"+tPast+"'"),
				step(tc.followUp),
			)
			view, err := p.storage.View()
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = view.Close() }()
			cat := p.catalogs.Take(view.CatalogVersion())
			nt, found, err := cat.Reader(view.Get).Name(catalog.PublicID, "c_past")
			if err != nil || !found {
				t.Fatalf("consumer c_past lookup = (%+v, %v, %v)", nt, found, err)
			}
			desc, found, err := cat.Reader(view.Get).Descriptor(nt.ID)
			if err != nil || !found {
				t.Fatalf("consumer c_past descriptor = (%v, %v)", found, err)
			}
			_, takesLater, err := desc.(*catalog.Consumer).CommittedStartTime()
			if err != nil {
				t.Fatalf("CommittedStartTime: %v", err)
			}
			if !takesLater {
				t.Fatalf("%s: saved takesLater = false, want true", tc.name)
			}
		})
	}
}

// A partial ASC page (PageSize: 1) with a lower _emitted_at bound T1 records
// the part that the bound skips, so a scheduled event with _emitted_at >= T1
// promoting into it triggers TX_CONFLICT, while promoting an event with
// _emitted_at < T1 commits cleanly, also when it lies between visible events
// before and after T1.
func TestScanStreamPageScheduledPromotionConflict(t *testing.T) {
	run := func(t *testing.T, name string, setup func(t *testing.T, p *Processor, clk *fixedClock), wantConflict bool) {
		t.Helper()
		e := newEnv(t, true)
		clk := &fixedClock{now: t0}
		p := e.start(t, clk)
		batch(t, p,
			step("CREATE TABLE marker (id INT64, PRIMARY KEY (id))"),
			step("CREATE STREAM s (type Nullable(STRING), payload Nullable(BYTES))"),
		)
		sid := mustStreamID(t, p, "s")
		setup(t, p, clk)
		lo := t0.Add(15 * time.Second).UTC().Format(time.RFC3339Nano)
		sql := "SELECT _seq FROM s WHERE _emitted_at >= TIMESTAMP '" + lo + "' ORDER BY _seq"

		err := p.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(it *Interactive) (End, error) {
			if _, err := it.Execute(Step{SQL: sql, PageSize: 1}); err != nil {
				return Rollback, err
			}
			if _, err := it.Execute(step("INSERT INTO marker (id) VALUES (1)")); err != nil {
				return Rollback, err
			}
			// Promote the scheduled event through the real StreamPromote path.
			clk.now = t0.Add(120 * time.Second)
			lsn := mustReadLSN(t, p.journal)
			ans, err := p.adj.Commit(t.Context(), commitrequest.Request{
				Snapshot:           lsn,
				BaseCatalogVersion: ids.CatalogVersion(lsn),
				StreamOps:          []commitrequest.StreamOp{commitrequest.StreamPromote{Stream: sid}},
			})
			if err != nil || ans.Kind != commitrequest.Committed {
				t.Fatalf("%s: concurrent StreamPromote = (%+v, %v)", name, ans, err)
			}
			p.adj.Release(ans.Ticket)
			<-p.storage.Wait(ans.LSN)
			return Commit, nil
		})
		if wantConflict {
			if errorReason(err) != reasons.TxConflict {
				t.Fatalf("%s: err = %v, want TX_CONFLICT", name, err)
			}
		} else if err != nil {
			t.Fatalf("%s: unexpected err = %v", name, err)
		}
	}

	vis := t0.Add(100 * time.Second).UTC().Format(time.RFC3339Nano)
	t.Run("gap_after_earlier_visible_conflicts", func(t *testing.T) {
		run(t, "gap_after_earlier_visible_conflicts", func(t *testing.T, p *Processor, clk *fixedClock) {
			clk.now = t0.Add(10 * time.Second)
			batch(t, p, step("EMIT INTO s (type, payload) VALUES ('e1', X'01')"))
			clk.now = t0.Add(20 * time.Second)
			batch(t, p, step("EMIT INTO s (type, payload) VALUES ('sched', X'02') VISIBLE AT TIMESTAMP '"+vis+"'"))
			clk.now = t0.Add(30 * time.Second)
			batch(t, p, step("EMIT INTO s (type, payload) VALUES ('e3', X'03')"))
			clk.now = t0.Add(40 * time.Second)
			batch(t, p, step("EMIT INTO s (type, payload) VALUES ('e4', X'04')"))
		}, true)
	})

	t.Run("no_earlier_visible_conflicts", func(t *testing.T) {
		run(t, "no_earlier_visible_conflicts", func(t *testing.T, p *Processor, clk *fixedClock) {
			clk.now = t0.Add(20 * time.Second)
			batch(t, p, step("EMIT INTO s (type, payload) VALUES ('sched', X'02') VISIBLE AT TIMESTAMP '"+vis+"'"))
			clk.now = t0.Add(30 * time.Second)
			batch(t, p, step("EMIT INTO s (type, payload) VALUES ('e2', X'03')"))
			clk.now = t0.Add(40 * time.Second)
			batch(t, p, step("EMIT INTO s (type, payload) VALUES ('e3', X'04')"))
		}, true)
	})

	t.Run("gap_before_t1_commits", func(t *testing.T) {
		run(t, "gap_before_t1_commits", func(t *testing.T, p *Processor, clk *fixedClock) {
			clk.now = t0.Add(5 * time.Second)
			batch(t, p, step("EMIT INTO s (type, payload) VALUES ('e1', X'01')"))
			clk.now = t0.Add(10 * time.Second)
			batch(t, p, step("EMIT INTO s (type, payload) VALUES ('early_sched', X'02') VISIBLE AT TIMESTAMP '"+vis+"'"))
			clk.now = t0.Add(30 * time.Second)
			batch(t, p, step("EMIT INTO s (type, payload) VALUES ('e3', X'03')"))
			clk.now = t0.Add(40 * time.Second)
			batch(t, p, step("EMIT INTO s (type, payload) VALUES ('e4', X'04')"))
		}, false)
	})

	t.Run("earlier_stamp_before_t1_commits", func(t *testing.T) {
		run(t, "earlier_stamp_before_t1_commits", func(t *testing.T, p *Processor, clk *fixedClock) {
			clk.now = t0.Add(5 * time.Second)
			batch(t, p, step("EMIT INTO s (type, payload) VALUES ('early_sched', X'01') VISIBLE AT TIMESTAMP '"+vis+"'"))
			clk.now = t0.Add(10 * time.Second)
			batch(t, p, step("EMIT INTO s (type, payload) VALUES ('e2', X'02')"))
			clk.now = t0.Add(30 * time.Second)
			batch(t, p, step("EMIT INTO s (type, payload) VALUES ('e3', X'03')"))
			clk.now = t0.Add(40 * time.Second)
			batch(t, p, step("EMIT INTO s (type, payload) VALUES ('e4', X'04')"))
		}, false)
	})
}

func mustStreamID(t *testing.T, p *Processor, name string) ids.ObjectID {
	t.Helper()
	view, err := p.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = view.Close() }()
	cat := p.catalogs.Take(view.CatalogVersion())
	nt, found, err := cat.Reader(view.Get).Name(catalog.PublicID, name)
	if err != nil || !found {
		t.Fatalf("stream %s lookup = (%+v, %v, %v)", name, nt, found, err)
	}
	return nt.ID
}

func mustReadEmittedAt(t *testing.T, p *Processor, streamName, eventType string) ids.EpochMicros {
	t.Helper()
	res, err := executeTx(p, t.Context(), tenant.Key{}, []Step{step("SELECT _emitted_at FROM " + streamName + " WHERE type = '" + eventType + "'")}, nil, nil)
	if err != nil || len(res[0].Rows) != 1 {
		t.Fatalf("read _emitted_at for %s/%s = (%+v, %v)", streamName, eventType, res, err)
	}
	return ids.EpochMicros(res[0].Rows[0][0].AsTimestamp().Micros())
}

func mustOutboxGroup(target ids.ObjectID) outboxkey.OutboxGroup {
	return outboxkey.OutboxGroup{Src: keyspace.NoTenant(), Dst: keyspace.NoTenant(), Target: target}
}

func mustOutboxPos(seq uint64) outboxkey.OutboxPos {
	return outboxkey.OutboxPos{OriginShardMapEpoch: 1, SourceLSN: logentry.LSN(seq)}
}

func mustEmptyStreamPayload(t *testing.T, p *Processor, name string) []byte {
	t.Helper()
	view, err := p.storage.View()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = view.Close() }()
	cat := p.catalogs.Take(view.CatalogVersion())
	nt, found, err := cat.Reader(view.Get).Name(catalog.PublicID, name)
	if err != nil || !found {
		t.Fatalf("stream %s lookup = (%+v, %v, %v)", name, nt, found, err)
	}
	desc, found, err := cat.Reader(view.Get).Descriptor(nt.ID)
	if err != nil || !found {
		t.Fatalf("stream %s descriptor = (%v, %v)", name, found, err)
	}
	cols := desc.(*catalog.Stream).Schema.Columns
	row := make([]types.Value, len(cols))
	for i := range row {
		row[i] = types.Null()
	}
	data, err := codec.EncodeEventColumns(cols, row)
	if err != nil {
		t.Fatalf("encode empty stream payload for %s: %v", name, err)
	}
	return data
}
