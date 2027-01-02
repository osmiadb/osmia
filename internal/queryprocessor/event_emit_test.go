package queryprocessor

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/osmiadb/osmia/internal/adjudicator"
	"github.com/osmiadb/osmia/internal/commitrequest"
	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/eventlog"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/eventkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/kvstage"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/auth/internalcap"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

type eventEmitSpy struct {
	kvReads        atomic.Uint64
	eventEmitOps   atomic.Uint64
	eventEmitBytes atomic.Uint64
}

func (s *eventEmitSpy) reset() {
	s.kvReads.Store(0)
	s.eventEmitOps.Store(0)
	s.eventEmitBytes.Store(0)
}

type eventEmitSpyStateRead struct {
	commitrequest.StateRead
	spy *eventEmitSpy
}

func (r eventEmitSpyStateRead) Get(key []byte) (opt.Val[[]byte], error) {
	if r.spy != nil {
		r.spy.kvReads.Add(1)
	}
	return r.StateRead.Get(key)
}

func (r eventEmitSpyStateRead) Scan(lower, upper []byte, limit int) ([]commitrequest.KeyValue, error) {
	if r.spy != nil {
		r.spy.kvReads.Add(1)
	}
	return r.StateRead.Scan(lower, upper, limit)
}

type eventEmitSpyAdj struct {
	Adjudicator
	spy *eventEmitSpy
}

func (a *eventEmitSpyAdj) Commit(ctx context.Context, req commitrequest.Request) (commitrequest.Answer, error) {
	if a.spy != nil {
		for _, op := range req.DomainOps {
			if ev, ok := op.(commitrequest.EventEmit); ok {
				a.spy.eventEmitOps.Add(1)
				a.spy.eventEmitBytes.Add(ev.Payload.Size())
			}
		}
	}
	return a.Adjudicator.Commit(ctx, req)
}

func startEventLogProcessor(t *testing.T, e *env, spy *eventEmitSpy) (*Processor, func() error) {
	t.Helper()
	c := &fixedClock{t0}
	state := stateViews{e.machine.Views()}
	reader := stateReader(state)
	if spy != nil {
		base := reader
		reader = func(ctx context.Context, from logentry.LSN) (commitrequest.StateRead, error) {
			sr, err := base(ctx, from)
			if err != nil {
				return nil, err
			}
			return eventEmitSpyStateRead{StateRead: sr, spy: spy}, nil
		}
	}
	newAdj := func() (Adjudicator, error) {
		highest, err := HighestObjectID(state)
		if err != nil {
			return nil, err
		}
		adj := adjudicator.Start(adjudicator.Config{
			Journal:       e.log,
			Closed:        journal.ErrClosed,
			NotLeader:     journal.ErrNotLeader,
			EntryLost:     journal.ErrEntryLost,
			Clock:         c,
			LeaderTime:    e.machine.Views().LeaderTime(),
			Floor:         e.log.CommittedLSN(),
			ObjectIDs:     uint64(highest),
			ReadChunk:     ReadChunk(state),
			ReadState:     reader,
			Extensions:    []kvstage.DomainExtension{eventlog.NewDecider()},
			ShardID:       "shard_1",
			ShardMapEpoch: func() ids.ShardMapEpoch { return 1 },
			DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(c.WallNow().Time()) },
		})
		var wrappedAdj Adjudicator = &testAdjudicator{Adjudicator: adj}
		if spy != nil {
			wrappedAdj = &eventEmitSpyAdj{Adjudicator: wrappedAdj, spy: spy}
		}
		return wrappedAdj, nil
	}
	adj, err := newAdj()
	if err != nil {
		t.Fatalf("newAdj: %v", err)
	}
	p, err := Start(t.Context(), Config{
		Storage:       state,
		Journal:       e.log,
		Adjudicator:   adj,
		Clock:         c,
		PendingAudits: NewPendingAudits(),
		DeletableUpTo: func() ids.EpochMicros { return ids.EpochMicrosOf(c.WallNow().Time()) },
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	resetAdj := func() error {
		next, err := newAdj()
		if err != nil {
			return err
		}
		p.adj = next
		return nil
	}
	return p, resetAdj
}

func lookupEventObj(t *testing.T, e *env, name string) *catalog.Event {
	t.Helper()
	v := lastState(t, e)
	cat := catalog.Get(v.Get)
	target, found, err := cat.Name(catalog.PublicID, name)
	if err != nil || !found || target.Kind != catalog.KindEvent {
		t.Fatalf("lookup event %q = (%+v, %v, %v), want KindEvent", name, target, found, err)
	}
	d, found, err := cat.Descriptor(target.ID)
	if err != nil || !found {
		t.Fatalf("descriptor %d = (%T, %v, %v)", target.ID, d, found, err)
	}
	return d.(*catalog.Event)
}

func readStoredEventLogs(t *testing.T, e *env, evID catalog.ObjectID, tn keyspace.Tenant) []logentry.StreamEvent {
	t.Helper()
	v := lastState(t, e)
	sp, err := eventkey.EventBySeqSpan(ids.ObjectID(evID), tn)
	if err != nil {
		t.Fatalf("EventBySeqSpan: %v", err)
	}
	var out []logentry.StreamEvent
	if err := v.Scan(sp.Start, sp.End, func(_, val []byte) error {
		b, derr := eventkey.DecodeEventBySeqValue(val)
		if derr != nil {
			return derr
		}
		raw, serr := v.StreamEvent(logentry.StreamID(evID), uint64(b.Pos))
		if serr != nil {
			return serr
		}
		se, serr := logentry.DecodeStreamEvent(raw)
		if serr != nil {
			return serr
		}
		out = append(out, se)
		return nil
	}); err != nil {
		t.Fatalf("scan event %d: %v", evID, err)
	}
	return out
}

func TestEventLogEmitTruncatePurgeAndRebuild(t *testing.T) {
	e := newEnv(t, true)
	p, _ := startEventLogProcessor(t, e, nil)

	if _, _, err := p.ExecuteCatalogTx(t.Context(), []Step{
		step("CREATE EVENT ev (n INT64, label STRING DEFAULT 'd')"),
		step("CREATE EVENT ev_empty"),
		step("CREATE TABLE src (n INT64, PRIMARY KEY (n))"),
		step("CREATE EVENT ev_chk (n INT64)"),
	}, nil, nil); err != nil {
		t.Fatalf("DDL: %v", err)
	}
	ev := lookupEventObj(t, e, "ev")
	evEmpty := lookupEventObj(t, e, "ev_empty")

	// TRUNCATE EVENT on a never-emitted EVENT (currentEnd == 0) succeeds.
	if _, err := p.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("TRUNCATE EVENT ev_empty")}, nil, nil); err != nil {
		t.Fatalf("TRUNCATE never-emitted EVENT: %v", err)
	}
	if got := readStoredEventLogs(t, e, evEmpty.ID, keyspace.NoTenant()); len(got) != 0 {
		t.Fatalf("ev_empty rows = %d, want 0", len(got))
	}

	// EMIT INTO -> TRUNCATE EVENT in one transaction leaves 0 rows.
	res, err := p.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("EMIT INTO ev (n, _headers) VALUES (1, MAP['x-trace' => 't1']) RETURNING _seq, _caused_by"),
		step("TRUNCATE EVENT ev"),
	}, nil, nil)
	if err != nil {
		t.Fatalf("EMIT -> TRUNCATE: %v", err)
	}
	if got := res[0].Rows[0][0].AsUint64(); got != 1 {
		t.Fatalf("EMIT -> TRUNCATE assigned _seq = %d, want 1", got)
	}
	if got := res[0].Rows[0][1].Len(); got != 0 {
		t.Fatalf("EVENT _caused_by len = %d, want 0", got)
	}
	if got := readStoredEventLogs(t, e, ev.ID, keyspace.NoTenant()); len(got) != 0 {
		t.Fatalf("after EMIT -> TRUNCATE rows = %d, want 0", len(got))
	}

	// TRUNCATE EVENT -> EMIT in one transaction leaves 1 row with continuing _seq = 2.
	if _, err := p.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("TRUNCATE EVENT ev"),
		step("EMIT INTO ev (n) VALUES (2)"),
	}, nil, nil); err != nil {
		t.Fatalf("TRUNCATE -> EMIT: %v", err)
	}
	stored := readStoredEventLogs(t, e, ev.ID, keyspace.NoTenant())
	if len(stored) != 1 || stored[0].Seq != 2 {
		t.Fatalf("after TRUNCATE -> EMIT stored = %+v, want 1 event with seq=2", stored)
	}
	if len(stored[0].CausedBy) != 0 {
		t.Fatalf("stored EVENT CausedBy = %x, want empty", stored[0].CausedBy)
	}

	// _headers NULL returns NOT_NULL_VIOLATION.
	_, err = p.ExecuteTx(t.Context(), tenant.Key{}, []Step{
		step("EMIT INTO ev (n, _headers) VALUES (3, NULL)"),
	}, nil, nil)
	if got := errorReason(err); got != reasons.NotNullViolation {
		t.Fatalf("_headers NULL reason = %v, want NOT_NULL_VIOLATION", err)
	}

	// BuildAgain rebuilds EventEmit payload on concurrent ALTER EVENT ADD COLUMN,
	// and aborts with DefinitionChanged on concurrent ALTER EVENT ADD CHECK.
	evChk := lookupEventObj(t, e, "ev_chk")
	t.Run("build_again_add_column_and_add_check", func(t *testing.T) {
		v0, err := p.confirmedSnapshot(t.Context(), 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = v0.Close() })
		tx := txn.New(v0, p.txLeader(nil), newRequest(t.Context(), tenant.Key{}))
		t.Cleanup(func() { _ = tx.Close() })
		tx.UseEvent(evChk.ID, "public", "ev_chk", execIdent("public.ev_chk"))
		tx.UseEventColumns(catalog.EventRef{ID: evChk.ID, Def: evChk, Name: "public.ev_chk", NameIdent: execIdent("public.ev_chk")}, "public", "ev_chk", execIdent("public.ev_chk"), txn.ColumnUse{Written: []catalog.ColumnID{1}})
		payload, err := codec.EncodeEventColumns(evChk.Columns, []types.Value{types.Int64Value(5)})
		if err != nil {
			t.Fatal(err)
		}
		se := logentry.StreamEvent{EventID: [16]byte{0xA1}, Payload: logentry.NewEventBytes(payload)}
		if _, err := tx.EmitEvent(evChk.ID, "public.ev_chk", execIdent("public.ev_chk"), se, len(payload)+64); err != nil {
			t.Fatal(err)
		}
		req, failure, err := tx.Request()
		if err != nil || failure != nil {
			t.Fatalf("Request = (%v, %v)", failure, err)
		}
		if len(req.DomainOps) != 1 {
			t.Fatalf("len(DomainOps) = %d, want 1", len(req.DomainOps))
		}
		if _, _, err := p.ExecuteCatalogTx(t.Context(), []Step{
			step("ALTER EVENT ev_chk ADD COLUMN extra INT64 DEFAULT 99"),
		}, nil, nil); err != nil {
			t.Fatalf("ALTER EVENT ADD COLUMN: %v", err)
		}
		v1, err := p.confirmedSnapshot(t.Context(), 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = v1.Close() })
		ver1 := v1.Catalog()
		b := rowwrite.Builder{
			Default: func(_ *catalog.Table, col catalog.Column) (types.Value, error) {
				if col.Name == "extra" {
					return types.Int64Value(99), nil
				}
				return types.Null(), nil
			},
		}
		rebuilt, err := tx.BuildAgain(req, v1, ver1, b)
		if err != nil {
			t.Fatalf("BuildAgain after ADD COLUMN: %v", err)
		}
		em := rebuilt.DomainOps[0].(commitrequest.EventEmit)
		if len(em.Payload.CausedBy) != 0 {
			t.Fatalf("rebuilt EVENT CausedBy = %x, want empty", em.Payload.CausedBy)
		}
		evChk1 := lookupEventObj(t, e, "ev_chk")
		vals := make([]types.Value, len(evChk1.Columns))
		if err := codec.DecodeEventColumnsInto(evChk1.Columns, nil, em.Payload.Payload.Bytes(), vals); err != nil {
			t.Fatalf("decode rebuilt payload: %v", err)
		}
		if vals[0].AsInt64() != 5 || vals[1].AsInt64() != 99 {
			t.Fatalf("rebuilt values = %v, want [5, 99]", vals)
		}
		if _, _, err := p.ExecuteCatalogTx(t.Context(), []Step{
			step("ALTER EVENT ev_chk ADD COLUMN flag INT64 DEFAULT 1"),
			step("ALTER EVENT ev_chk ADD CHECK (flag > 0)"),
		}, nil, nil); err != nil {
			t.Fatalf("ALTER EVENT ADD CHECK: %v", err)
		}
		v2, err := p.confirmedSnapshot(t.Context(), 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = v2.Close() })
		if _, err := tx.BuildAgain(rebuilt, v2, v2.Catalog(), b); !isDefinitionChanged(err) {
			t.Fatalf("BuildAgain after ADD CHECK err = %v, want DefinitionChanged", err)
		}
	})
}

func TestEventEmitExplainAndOpenEmitColumnConflicts(t *testing.T) {
	t.Run("explain_emit_drop_column_tx_conflict", func(t *testing.T) {
		e := newEnv(t, true)
		p, _ := startEventLogProcessor(t, e, nil)
		if _, _, err := p.ExecuteCatalogTx(t.Context(), []Step{
			step("CREATE TABLE t (id INT64, PRIMARY KEY (id))"),
			step("CREATE EVENT ev (n INT64, x INT64)"),
		}, nil, nil); err != nil {
			t.Fatalf("DDL: %v", err)
		}
		err := p.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(tx *Interactive) (End, error) {
			if _, serr := tx.Execute(step("EXPLAIN EMIT INTO ev (n, x) VALUES (1, 2)")); serr != nil {
				return Rollback, serr
			}
			if _, serr := tx.Execute(step("INSERT INTO t (id) VALUES (1)")); serr != nil {
				return Rollback, serr
			}
			if _, _, serr := p.ExecuteCatalogTx(t.Context(), []Step{step("ALTER EVENT ev DROP COLUMN x")}, nil, nil); serr != nil {
				return Rollback, serr
			}
			return Commit, nil
		})
		if got := errorReason(err); got != reasons.TxConflict {
			t.Fatalf("EXPLAIN EMIT + DROP COLUMN commit err = %v, want TX_CONFLICT", err)
		}
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok {
			t.Fatalf("error = %T, want *dberr.Error", err)
		}
		md := metadataOf(t, de)
		if md[reasons.MetadataObjectType.Name()] != catalog.ObjectEvent || md[reasons.MetadataObjectName.Name()] != "public.ev" {
			t.Fatalf("TX_CONFLICT metadata = %v, want EVENT public.ev", md)
		}
		if !strings.Contains(de.Error(), "the definition of the event public.ev") {
			t.Fatalf("TX_CONFLICT message = %q, want it to contain %q", de.Error(), "the definition of the event public.ev")
		}
	})

	t.Run("open_emit_drop_column_object_not_found", func(t *testing.T) {
		e := newEnv(t, true)
		p, _ := startEventLogProcessor(t, e, nil)
		if _, _, err := p.ExecuteCatalogTx(t.Context(), []Step{
			step("CREATE EVENT ev (n INT64, x INT64)"),
		}, nil, nil); err != nil {
			t.Fatalf("DDL: %v", err)
		}
		err := p.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(tx *Interactive) (End, error) {
			if _, serr := tx.Execute(step("EMIT INTO ev (n, x) VALUES (1, 2)")); serr != nil {
				return Rollback, serr
			}
			if _, _, serr := p.ExecuteCatalogTx(t.Context(), []Step{step("ALTER EVENT ev DROP COLUMN x")}, nil, nil); serr != nil {
				return Rollback, serr
			}
			return Commit, nil
		})
		if got := errorReason(err); got != reasons.ObjectNotFound {
			t.Fatalf("open EMIT + DROP COLUMN commit err = %v, want OBJECT_NOT_FOUND", err)
		}
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok {
			t.Fatalf("error = %T, want *dberr.Error", err)
		}
		md := metadataOf(t, de)
		if md[reasons.MetadataObjectType.Name()] != catalog.ObjectColumn || md[reasons.MetadataObjectName.Name()] != "public.ev.x" {
			t.Fatalf("OBJECT_NOT_FOUND metadata = %v, want COLUMN public.ev.x", md)
		}
	})

	t.Run("open_emit_change_default_tx_conflict", func(t *testing.T) {
		e := newEnv(t, true)
		p, _ := startEventLogProcessor(t, e, nil)
		if _, _, err := p.ExecuteCatalogTx(t.Context(), []Step{
			step("CREATE EVENT ev (n INT64, label STRING DEFAULT 'd')"),
		}, nil, nil); err != nil {
			t.Fatalf("DDL: %v", err)
		}
		err := p.Transaction(t.Context(), Begin{Cap: internalcap.MintLoopbackDataTx()}, func(tx *Interactive) (End, error) {
			if _, serr := tx.Execute(step("EMIT INTO ev (n) VALUES (1)")); serr != nil {
				return Rollback, serr
			}
			if _, _, serr := p.ExecuteCatalogTx(t.Context(), []Step{step("ALTER EVENT ev ALTER COLUMN label SET DEFAULT 'z'")}, nil, nil); serr != nil {
				return Rollback, serr
			}
			return Commit, nil
		})
		if got := errorReason(err); got != reasons.TxConflict {
			t.Fatalf("open EMIT + SET DEFAULT commit err = %v, want TX_CONFLICT", err)
		}
		de, ok := errors.AsType[*dberr.Error](err)
		if !ok {
			t.Fatalf("error = %T, want *dberr.Error", err)
		}
		if !strings.Contains(de.Error(), "the definition of the event public.ev") {
			t.Fatalf("TX_CONFLICT message = %q, want it to contain %q", de.Error(), "the definition of the event public.ev")
		}
	})
}

func TestWorkEmitIntoEventSelectScaling(t *testing.T) {
	sizes := workmeter.Sizes{Small: 50, Large: 500}
	type sample struct {
		emitOps, emitBytes, kvReads uint64
	}
	for _, mode := range []string{"cold", "warm"} {
		t.Run(mode, func(t *testing.T) {
			runCase := func(n int) sample {
				e := newEnv(t, true)
				spy := &eventEmitSpy{}
				p, resetAdj := startEventLogProcessor(t, e, spy)
				if _, _, err := p.ExecuteCatalogTx(t.Context(), []Step{
					step("CREATE TABLE src (id INT64, body STRING, PRIMARY KEY (id))"),
					step("CREATE EVENT ev (id INT64, body STRING)"),
				}, nil, nil); err != nil {
					t.Fatalf("DDL: %v", err)
				}
				evObj := lookupEventObj(t, e, "ev")
				body := strings.Repeat("x", 128)
				rows := make([]types.Value, n)
				for i := range n {
					rows[i] = types.StructValue([]types.Value{types.Int64Value(int64(i + 1)), types.StringValue(body)})
				}
				if _, err := p.ExecuteTx(t.Context(), tenant.Key{}, []Step{
					step("INSERT INTO src (id, body) SELECT u.id, u.body FROM unnest($p1) AS u(id INT64, body STRING)", types.ArrayValue(rows)),
				}, nil, nil); err != nil {
					t.Fatalf("seed src(%d): %v", n, err)
				}
				emitSQL := "EMIT INTO ev (id, body) SELECT id, body FROM src ORDER BY id"
				wantTotal := n
				if mode == "warm" {
					if _, err := p.ExecuteTx(t.Context(), tenant.Key{}, []Step{step(emitSQL)}, nil, nil); err != nil {
						t.Fatalf("warm emit(%d): %v", n, err)
					}
					// Reset only the adjudicator KV cache so the measured run tests a
					// plan-cache hit against cold eventlog KV state instead of 0->0 reads.
					if err := resetAdj(); err != nil {
						t.Fatalf("resetAdj(%d): %v", n, err)
					}
					wantTotal = 2 * n
				}
				spy.reset()
				beforePC, hasPC := readPlanCacheCounts(p.plans)
				if _, err := p.ExecuteTx(t.Context(), tenant.Key{}, []Step{step(emitSQL)}, nil, nil); err != nil {
					t.Fatalf("measure emit(%d): %v", n, err)
				}
				if hasPC {
					afterPC, _ := readPlanCacheCounts(p.plans)
					if mode == "warm" && (afterPC.hits-beforePC.hits != 1 || afterPC.misses != beforePC.misses) {
						t.Fatalf("warm(%d) plan cache delta = (hits=%d, misses=%d), want (1, 0)", n, afterPC.hits-beforePC.hits, afterPC.misses-beforePC.misses)
					}
					if mode == "cold" && (afterPC.misses-beforePC.misses != 1 || afterPC.hits != beforePC.hits) {
						t.Fatalf("cold(%d) plan cache delta = (hits=%d, misses=%d), want (0, 1)", n, afterPC.hits-beforePC.hits, afterPC.misses-beforePC.misses)
					}
				}
				s := sample{
					emitOps:   spy.eventEmitOps.Load(),
					emitBytes: spy.eventEmitBytes.Load(),
					kvReads:   spy.kvReads.Load(),
				}
				if s.kvReads != 3 {
					t.Fatalf("%s(%d) KV reads = %d, want exactly 3 (shard stats, stream end, tenant stats)", mode, n, s.kvReads)
				}
				stored := readStoredEventLogs(t, e, evObj.ID, keyspace.NoTenant())
				if len(stored) != wantTotal {
					t.Fatalf("%s(%d) stored event count = %d, want %d", mode, n, len(stored), wantTotal)
				}
				for i, ev := range stored {
					if ev.Seq != ids.StreamSeq(i+1) {
						t.Fatalf("%s(%d) stored[%d].Seq = %d, want %d", mode, n, i, ev.Seq, i+1)
					}
				}
				v := lastState(t, e)
				rawShard, found, err := v.Get(eventkey.EventShardStatsKey(ids.ObjectID(evObj.ID)))
				if err != nil || !found {
					t.Fatalf("%s(%d) shard stats = (%v, %v), want found", mode, n, found, err)
				}
				st, err := eventkey.DecodeEventShardStats(rawShard)
				if err != nil {
					t.Fatalf("%s(%d) decode shard stats: %v", mode, n, err)
				}
				if st.Count != uint64(wantTotal) || st.NextSeq != ids.StreamSeq(wantTotal+1) {
					t.Fatalf("%s(%d) shard stats = %+v, want Count=%d NextSeq=%d", mode, n, st, wantTotal, wantTotal+1)
				}
				tenKey, err := eventkey.EventTenantStatsKey(ids.ObjectID(evObj.ID), keyspace.NoTenant())
				if err != nil {
					t.Fatalf("%s(%d) tenant stats key: %v", mode, n, err)
				}
				rawTen, found, err := v.Get(tenKey)
				if err != nil || !found {
					t.Fatalf("%s(%d) tenant stats = (%v, %v), want found", mode, n, found, err)
				}
				ts, err := eventkey.DecodeEventTenantStats(rawTen)
				if err != nil {
					t.Fatalf("%s(%d) decode tenant stats: %v", mode, n, err)
				}
				if ts.Count != uint64(wantTotal) {
					t.Fatalf("%s(%d) tenant stats = %+v, want Count=%d", mode, n, ts, wantTotal)
				}
				return s
			}
			results := map[int]sample{
				sizes.Small: runCase(sizes.Small),
				sizes.Large: runCase(sizes.Large),
			}
			small, large := results[sizes.Small], results[sizes.Large]
			workmeter.Check(t, mode+"/event_emit_ops", sizes, workmeter.Proportional{Factor: 11}, func(n int) uint64 {
				return results[n].emitOps
			})
			if small.emitOps == 0 || large.emitOps < 5*small.emitOps {
				t.Fatalf("%s event_emit_ops non-vacuous scaling failed: small=%d large=%d", mode, small.emitOps, large.emitOps)
			}
			workmeter.Check(t, mode+"/event_emit_bytes", sizes, workmeter.Proportional{Factor: 11}, func(n int) uint64 {
				return results[n].emitBytes
			})
			if small.emitBytes == 0 || large.emitBytes < 5*small.emitBytes {
				t.Fatalf("%s event_emit_bytes non-vacuous scaling failed: small=%d large=%d", mode, small.emitBytes, large.emitBytes)
			}
			workmeter.Check(t, mode+"/event_kv_reads", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
				return results[n].kvReads
			})
		})
	}
}

func isDefinitionChanged(err error) bool {
	_, ok := errors.AsType[txn.DefinitionChanged](err)
	return ok
}

func TestEventEmitMixedBatchLegacyAndEventCausedBy(t *testing.T) {
	e := newEnv(t, true)
	p, _ := startEventLogProcessor(t, e, nil)
	if _, _, err := p.ExecuteCatalogTx(t.Context(), []Step{
		step("CREATE STREAM st (n INT64)"),
		step("CREATE CONSUMER w ON st"),
		step("CREATE EVENT ev (n INT64)"),
	}, nil, nil); err != nil {
		t.Fatalf("DDL: %v", err)
	}
	stRes, err := p.ExecuteTx(t.Context(), tenant.Key{}, []Step{step("EMIT INTO st (n) VALUES (1) RETURNING _event_id")}, nil, nil)
	if err != nil {
		t.Fatalf("seed stream: %v", err)
	}
	ackEventID := stRes[0].Rows[0][0].AsUUID()
	ev := lookupEventObj(t, e, "ev")

	// Direct check that EventEmit payloads carry empty CausedBy even alongside a legacy StreamEmit.
	v0, err := p.confirmedSnapshot(t.Context(), 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = v0.Close() })
	tx := txn.New(v0, p.txLeader(nil), newRequest(t.Context(), tenant.Key{}))
	t.Cleanup(func() { _ = tx.Close() })
	var settledID [16]byte = ackEventID
	if err := tx.Settle(commitrequest.ConsumerSettle{Consumer: 99, Action: commitrequest.SettleAck, EventID: settledID, Token: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.EmitEvent(ev.ID, "public.ev", execIdent("public.ev"), logentry.StreamEvent{EventID: [16]byte{0xE1}}, 64); err != nil {
		t.Fatal(err)
	}
	req, failure, err := tx.Request()
	if err != nil || failure != nil {
		t.Fatalf("Request = (%v, %v)", failure, err)
	}
	if len(req.DomainOps) != 1 {
		t.Fatalf("DomainOps len = %d, want 1", len(req.DomainOps))
	}
	em := req.DomainOps[0].(commitrequest.EventEmit)
	if len(em.Payload.CausedBy) != 0 {
		t.Fatalf("EventEmit CausedBy = %x, want empty", em.Payload.CausedBy)
	}
	if err := tx.Recount(); err != nil {
		t.Fatalf("Recount with settle + EventEmit: %v", err)
	}
}

func execIdent(full string) dberr.Ident {
	parts := strings.Split(full, ".")
	s, _ := types.ParseName("schema", parts[0])
	o, _ := types.ParseName("object", parts[1])
	return dberr.Qualified(dberr.IdentOf(s), dberr.IdentOf(o))
}
