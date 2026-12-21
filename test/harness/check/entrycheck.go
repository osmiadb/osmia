package check

import (
	"fmt"
	"maps"
	"reflect"
	"slices"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/consumercheck"
	"github.com/osmiadb/osmia/test/harness/check/ddlcheck"
	"github.com/osmiadb/osmia/test/harness/check/probecheck"
	"github.com/osmiadb/osmia/test/harness/check/sharedcheck"
	"github.com/osmiadb/osmia/test/harness/check/streamcheck"
	"github.com/osmiadb/osmia/test/harness/check/tablecheck"
	"github.com/osmiadb/osmia/test/harness/check/txmodel"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
)

// checkEntry checks the entry at lsn with the changes ch against the
// statements of the batch of operation i, which run on the state before the
// entry.
func (c *TxChecker) checkEntry(lsn logentry.LSN, i int, ch *txmodel.EntryChanges) error {
	stmts := c.probes.Statements()[i]
	steps := c.ops[i].Request.Steps()
	primary, err := c.checkEntryAs(lsn, i, ch, stmts, steps, 0)
	if err != nil {
		return err
	}
	if primary.Clean() && sharedcheck.EntryReadsMatch(c.historyIndex(), primary, i) {
		c.probes.CommitProbe(&c.findings, lsn, primary)
		return sharedcheck.RecordSharedSeen(&c.shared, c.sharedEnv(), lsn, stmts, 0, c.sameResultsAt(lsn, i, ch, stmts, steps, primary))
	}
	sid := ""
	if s := c.shardOf[lsn]; c.multiShard && s != "" && s != shardmap.MetaID && s != shardmap.GlobalID {
		sid = string(s)
	}
	if sid != "" && sharedcheck.ReadsShared(c.modelView(), stmts) {
		for _, s0 := range sharedcheck.SharedCommitCandidates(&c.shared, ids.ShardID(sid), lsn) {
			cand, err := c.checkEntryAs(lsn, i, ch, stmts, steps, s0)
			if err != nil {
				return err
			}
			if cand.Clean() && sharedcheck.EntryReadsMatch(c.historyIndex(), cand, i) {
				c.probes.CommitProbe(&c.findings, lsn, cand)
				return sharedcheck.RecordSharedSeen(&c.shared, c.sharedEnv(), lsn, stmts, s0, nil)
			}
		}
	}
	for _, at := range tablecheck.RenameSnapshots(c.historyIndex(), c.modelView(), i, lsn) {
		rsteps, rstmts, ok, err := tablecheck.RenamedSteps(c.historyIndex(), c.modelView(), eventSchemaView{c: c}, i, at)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		cand, err := c.checkEntryAs(lsn, i, ch, rstmts, rsteps, 0)
		if err != nil {
			return err
		}
		if cand.Clean() && sharedcheck.EntryReadsMatch(c.historyIndex(), cand, i) {
			c.probes.CommitProbe(&c.findings, lsn, cand)
			c.idem.SetBoundSteps(lsn, rsteps)
			if c.shared.HasCommitScope(lsn) {
				c.shared.RecordCommitScope(lsn, extractCommitScope(c.sharedEnv(), i, rstmts, ch))
			}
			return sharedcheck.RecordSharedSeen(&c.shared, c.sharedEnv(), lsn, rstmts, 0, c.sameResultsAt(lsn, i, ch, rstmts, rsteps, cand))
		}
		if sid == "" || !sharedcheck.ReadsShared(c.modelView(), rstmts) {
			continue
		}
		for _, s0 := range sharedcheck.RenamedSharedCandidates(&c.shared, c.sharedEnv(), ids.ShardID(sid), lsn, at) {
			cand, err := c.checkEntryAs(lsn, i, ch, rstmts, rsteps, s0)
			if err != nil {
				return err
			}
			if cand.Clean() && sharedcheck.EntryReadsMatch(c.historyIndex(), cand, i) {
				c.probes.CommitProbe(&c.findings, lsn, cand)
				if sharedcheck.LinearizesBefore(&c.shared, c.sharedEnv(), lsn, i, ids.ShardID(sid), at) {
					c.shared.RecordBeforeMeta(lsn, at)
				} else {
					c.idem.SetBoundSteps(lsn, rsteps)
					if c.shared.HasCommitScope(lsn) {
						c.shared.RecordCommitScope(lsn, extractCommitScope(c.sharedEnv(), i, rstmts, ch))
					}
				}
				return sharedcheck.RecordSharedSeen(&c.shared, c.sharedEnv(), lsn, rstmts, s0, nil)
			}
		}
	}
	c.probes.CommitProbe(&c.findings, lsn, primary)
	return nil
}

// sameResultsAt returns a function reporting whether stmts run on the state
// before lsn with SHARED tables from sharedLSN yield the same read/page
// results as want without mutating TxChecker.
func (c *TxChecker) sameResultsAt(lsn logentry.LSN, i int, ch *txmodel.EntryChanges, stmts []syntax.Statement, steps []history.Step, want ProbeOutcome) func(logentry.LSN) (bool, error) {
	return func(sharedLSN logentry.LSN) (bool, error) {
		probe, err := c.checkEntryAs(lsn, i, ch, stmts, steps, sharedLSN)
		if err != nil {
			return false, err
		}
		sameRead := func(a, b entryReadCheck) bool {
			return a.Step == b.Step && reflect.DeepEqual(a.Res, b.Res) && reflect.DeepEqual(a.Rows, b.Rows)
		}
		samePage := func(a, b entryPageCheck) bool { return a.Step == b.Step && reflect.DeepEqual(a.PS, b.PS) }
		return probe.Clean() &&
			slices.EqualFunc(want.Reads(), probe.Reads(), sameRead) &&
			slices.EqualFunc(want.Pages(), probe.Pages(), samePage), nil
	}
}

// checkEntryAs runs stmts of operation i against the pre-commit state at lsn
// (with SHARED tables from sharedLSN when non-zero) without mutating TxChecker.
func (c *TxChecker) checkEntryAs(lsn logentry.LSN, i int, ch *txmodel.EntryChanges, stmts []syntax.Statement, steps []history.Step, sharedLSN logentry.LSN) (ProbeOutcome, error) {
	var out ProbeOutcome
	op := c.ops[i]
	add := func(invariant, format string, args ...any) {
		out.AddViolation(invariant, "the committed entry at LSN %d of the transaction of operation %d %s", lsn, op.ID, fmt.Sprintf(format, args...))
	}
	opTn, _ := op.Request.Tenant.Get()
	b := txmodel.NewBatchRun(c.model, ch, c.ddl.History(), opTn)
	if sharedLSN != 0 {
		raw := sharedcheck.SharedAt(c.modelView(), sharedLSN)
		b.SharedTables = make(map[catalog.ObjectID]txmodel.SharedTableRows, len(raw))
		for id, sr := range raw {
			b.SharedTables[id] = sr
		}
	}
	b.IDs = &tablecheck.Recorded{Rows: c.tables.GenRows(lsn), Calls: map[types.Kind]int{}}
	b.Numbers, b.Recorded = maps.Clone(c.tables.Numbers(lsn)), c.tables.Numbers(lsn)
	leaderTime := c.idem.LeaderTime(lsn)
	c.outcomeHooks(b, leaderTime, lsn)
	b.MissingName = c.ddl.MissingNameAt(b.Catalog, c.streams.StreamTableNames, c.streams.StreamTable, lsn-1)
	prior := make([]sqlmodel.Result, len(stmts))
	origSteps := op.Request.Steps()
	parsed := c.probes.Parsed()
	for j, s := range stmts {
		var p *syntax.Parsed
		if len(steps[j].StepParams) > 0 || steps[j].Assert.IsSome() {
			if i < len(parsed) && j < len(parsed[i]) && j < len(origSteps) && steps[j].SQL == origSteps[j].SQL {
				p = parsed[i][j]
			}
		}
		stmt, params, ra, rerr := probecheck.ResolveOpStep(b.Catalog(), op.Request, p, s, steps[j], j, prior)
		if rerr != nil {
			add("TX-3", "has its statement %d, which fails on the state before the entry: %v", j, rerr)
			return out, nil
		}
		if steps[j].PageSize > 0 {
			if q, ok := stmt.(*syntax.Query); ok {
				ps, err := b.ReadPaged(q, params)
				if sqlmodel.NotRun(err) {
					return out, fmt.Errorf("statement %d of operation %d: %w", j, op.ID, err)
				}
				if err != nil {
					add("TX-3", "has its paginated statement %d, which fails on the state before the entry: %v", j, err)
					return out, nil
				}
				out.AddPage(entryPageCheck{LSN: lsn, Op: i, Step: j, StepSpec: steps[j], PS: ps})
				continue
			}
		}
		res, err := b.Run(stmt, params)
		rows := b.TakeOutcomes()
		last := b.TakeLastResult()
		if sqlmodel.NotRun(err) {
			return out, fmt.Errorf("statement %d of operation %d: %w", j, op.ID, err)
		}
		if err != nil {
			add("TX-3", "has its statement %d, which fails on the state before the entry: %v", j, err)
			return out, nil
		}
		if res != nil {
			prior[j] = *res
		} else if last != nil {
			prior[j] = *last
		}
		if resolved, ok := ra.Get(); ok {
			m, chCounts, hasCounts := modelCount(res, rows)
			if !hasCounts && last != nil {
				m, chCounts, hasCounts = last.MatchedCount, last.ChangedCount, true
			}
			if hasCounts {
				if ref := resolved.Check(m, chCounts); ref != nil {
					add("TX-3", "has its statement %d, %s: the statement fails with ASSERTION_FAILED", j, ref.Msg)
					return out, nil
				}
			}
		}
		if res != nil || rows != nil {
			what := "read"
			if _, read := s.(*syntax.Query); !read {
				what = "statement with RETURNING"
			}
			out.AddRead(entryReadCheck{LSN: lsn, Op: i, Step: j, What: what, Res: res, Rows: rows})
		}
	}
	out.AddScene(SceneManagerAndReports, uint64(b.SelfDeletes))
	for _, w := range b.Wrong {
		add("TX-2", "%s", w)
	}
	if b.Tx != nil {
		for _, w := range b.Tx.Wrong() {
			add("TX-2", "%s", w)
		}
	}
	b.Ranges = append(b.Ranges, tablecheck.CheckAlters(b.DDL, ch.Tables, ch.Names, leaderTime, add, out.AddNowOrigin)...)
	evAlterCh := ddlcheck.AlterChanges{StreamNames: ch.StreamNames, Streams: ch.Streams, Queues: ch.Queues}
	c.ddl.CheckEventAlters(leaderTime, b.DDL, evAlterCh, add, out.AddNowOrigin)
	created := b.DDL.CreatedTables()
	createdTypes := b.DDL.CreatedTypes()
	altered := b.DDL.Altered()
	renamed := b.DDL.Renamed()
	createdStreams := b.DDL.CreatedStreams()
	createdQueues := b.DDL.CreatedQueues()
	droppedStreams := b.DDL.DroppedStreams()
	evBatch := b.DDL.Events()
	for name, id := range ch.Names {
		if renamed[name] == id && id != 0 {
			continue
		}
		s, ok := created[name]
		if !ok {
			add("TX-2", "changes the name of the table %s, which no statement of the batch creates", name)
			continue
		}
		if err := txmodel.SameDefinitionWith(s, b.DDL.CreatedAlters(name), ch.Tables[id], b.ResolveType, sameRules); err != nil {
			add("TX-2", "creates the table %s with another definition than its statement: %v", name, err)
		}
	}
	for name, id := range ch.TypeNames {
		s, ok := createdTypes[name]
		if !ok {
			add("TX-2", "changes the name of the nominal type %s, which no statement of the batch creates", name)
			continue
		}
		if err := txmodel.SameNominalType(s, ch.Types[id]); err != nil {
			add("TX-2", "creates the nominal type %s with another definition than its statement: %v", name, err)
		}
	}
	for id, nt := range ch.Types {
		if slices.Contains(slices.Collect(maps.Values(ch.TypeNames)), id) {
			continue
		}
		if len(created) == 0 && len(altered) == 0 && len(b.KeyDeletes) == 0 && len(createdStreams) == 0 && len(createdQueues) == 0 && len(droppedStreams) == 0 && len(evBatch.Created()) == 0 && len(evBatch.Altered()) == 0 {
			add("TX-2", "writes the descriptor of the nominal type %d, which no statement of the batch creates or updates", id)
			continue
		}
		if old, ok := c.model.TypeDef(id); ok && !sqlmodel.SameType(old.Base, nt.Base) {
			add("TX-2", "changes the base type of the nominal type %d from %s to %s", id, old.Base, nt.Base)
		}
	}
	c.tables.CheckEntryWrites(c.modelView(), lsn, tablecheck.BatchWrites{
		Entries:        b.Entries,
		RowIDMapValues: b.RowIDMapValues,
		RevValues:      b.RevValues,
		BitmapDeltas:   b.BitmapDeltas,
		Ranges:         b.Ranges,
		Counters:       b.Counters,
		RowIDCounters:  b.RowIDCounters,
		Raises:         b.Raises,
		Recorded:       b.Recorded,
	}, tablecheck.WriteChanges{
		Entries:       ch.Entries,
		EntryValues:   ch.EntryValues,
		Counters:      ch.Counters,
		RowIDCounters: ch.RowIDCounters,
	}, add, out.AddScene)
	for id, t := range ch.Tables {
		if _, isAltered := altered[id]; isAltered || slices.Contains(slices.Collect(maps.Values(ch.Names)), id) {
			continue
		}
		if ddlcheck.EventPeers(c.modelView(), b.DDL, id, t, evAlterCh, tablecheck.CheckUnlinked, add) {
			continue
		}
		unlinked, added := b.DDL.UnlinkedIncoming(id, ch.Tables), b.DDL.AddedIncoming(id, ch.Tables, ch.Names)
		oldTbl, _ := c.model.TableDef(id)
		if len(unlinked) > 0 || len(added) > 0 || b.DDL.RenamedPeer(oldTbl) {
			tablecheck.CheckUnlinked(oldTbl, t, unlinked, added, add)
			continue
		}
		createdChild := slices.ContainsFunc(slices.Collect(maps.Values(ch.Names)), func(child catalog.ObjectID) bool {
			ct := ch.Tables[child]
			return ct != nil && slices.ContainsFunc(ct.Links, func(l catalog.Link) bool { return l.TargetTable == t.ID })
		})
		var droppedChild bool
		for _, ctID := range slices.Collect(c.modelView().TableIDs()) {
			if ct, ok := c.model.TableDef(ctID); ok && b.Dropped(ct) && slices.ContainsFunc(ct.Links, func(l catalog.Link) bool { return l.TargetTable == t.ID }) {
				droppedChild = true
				break
			}
		}
		createdChild = createdChild || ddlcheck.EventsLinkTo(b.DDL, evAlterCh, c.streams.StreamTable, t.ID)
		if !createdChild && !droppedChild {
			add("TX-2", "writes the descriptor of the object %d, which has no name of the entry", id)
		}
	}
	for name, id := range ch.StreamNames {
		if IsAlterEventsName(name) {
			continue
		}
		if q, ok := createdQueues[name]; ok {
			if err := streamcheck.SameQueue(q, ch.Queues[id]); err != nil {
				add("TX-2", "creates the Queue %s with another definition than its statement: %v", name, err)
			}
			continue
		}
		s, ok := createdStreams[name]
		if !ok {
			add("TX-2", "changes the name of the Stream %s, which no statement of the batch creates", name)
			continue
		}
		if err := streamcheck.SameStream(s, ch.Streams[id]); err != nil {
			add("TX-2", "creates the Stream %s with another definition than its statement: %v", name, err)
		}
	}
	consumercheck.CheckDefs(&c.consumers, b.CreatedConsumers, b.AlteredConsumers, ch.ConsumerNames, ch.Consumers, ch.StreamNames, add)
	createdSchedule, err := c.schedules.CheckDefs(leaderTime, c.model.ScheduleID, ch.ScheduleNames, ch.Schedules, ch.DroppedObjects, stmts, add)
	if err != nil {
		return out, fmt.Errorf("operation %d: %w", op.ID, err)
	}
	for id, d := range ch.Streams {
		if !slices.Contains(slices.Collect(maps.Values(ch.StreamNames)), id) && !consumercheck.AttachesConsumer(b.CreatedConsumers, d) && !c.ddl.Owns(id) {
			add("TX-2", "writes the descriptor of the Stream %d, which has no name of the entry", id)
		}
	}
	if ch.Counter && !createdSchedule && len(created)+len(createdTypes)+len(createdStreams)+len(createdQueues)+len(b.CreatedConsumers)+len(evBatch.Created()) == 0 {
		add("TX-2", "writes the id_counter, and no statement of the batch creates a table, a type, or a Stream")
	}
	if ch.System {
		add("TX-2", "writes the catalog of a namespace, which no statement of the batch writes")
	}
	txmodel.CheckRowWrites(b, ch, add)
	return out, nil
}

func (c *TxChecker) outcomeHooks(b *txmodel.BatchRun, at time.Time, lsn logentry.LSN) {
	b.EmitFails = func(s *syntax.Emit, params []history.Value, tn string) (*sqlmodel.RowOutcomes, error) {
		return c.streams.EmitFails(c.modelView(), s, params, tn, at)
	}
	b.EmitResult = func(cat *sqlmodel.Catalog, created *catalog.Table, e *syntax.Emit, params []history.Value) (*sqlmodel.Result, error) {
		return c.emitResult(cat, lsn, created, e, params)
	}
	b.DLQFails = func(s *syntax.Insert, params []history.Value, tn string) (*sqlmodel.RowOutcomes, error) {
		return c.consumers.DLQFails(c.consumerEnv(), s, params, tn)
	}
}

func (c *TxChecker) emitResult(cat *sqlmodel.Catalog, lsn logentry.LSN, created *catalog.Table, e *syntax.Emit, params []history.Value) (*sqlmodel.Result, error) {
	evCat, err := c.ddl.EventsCatalog(cat, lsn, c.streams.StreamTableNames, c.streams.StreamTable)
	if err != nil {
		return nil, err
	}
	if created != nil {
		if old, ok := evCat.Table(e.Stream.Name.Name); ok && old.ID != created.ID {
			evCat.DropTable(old.ID)
		}
		if err := evCat.PutEvents(e.Stream.Name.Name, created); err != nil {
			return nil, err
		}
	}
	bound, err := sqlmodel.Bind(evCat, e, params)
	if err != nil {
		return nil, err
	}
	cols := bound.Columns()
	return &sqlmodel.Result{
		Columns:  cols,
		Deferred: sqlmodel.EmitDeferredFlags(e, cols),
		Limit:    -1,
	}, nil
}

func (c *TxChecker) dryRunAt(i int, tables []string, lsn logentry.LSN) (string, error) {
	op := c.ops[i]
	st, err := c.model.StateAt(tables, lsn)
	if err != nil {
		return "", err
	}
	opTn, _ := op.Request.Tenant.Get()
	b := txmodel.NewBatchRun(st, &txmodel.EntryChanges{}, c.ddl.History(), opTn)
	c.outcomeHooks(b, c.idem.LeaderTime(lsn), lsn)
	got := op.Response.Results
	steps := op.Request.Steps()
	stmts := c.probes.Statements()[i]
	parsed := c.probes.Parsed()
	prior := make([]sqlmodel.Result, len(stmts))
	for j, s := range stmts {
		var p *syntax.Parsed
		if i < len(parsed) && j < len(parsed[i]) {
			p = parsed[i][j]
		}
		stmt, params, ra, rerr := probecheck.ResolveOpStep(b.Catalog(), op.Request, p, s, steps[j], j, prior)
		if rerr != nil {
			return fmt.Sprintf("its statement %d fails: %v", j, rerr), nil
		}
		res, err := b.Run(stmt, params)
		rows := b.TakeOutcomes()
		last := b.TakeLastResult()
		if sqlmodel.NotRun(err) {
			return "", fmt.Errorf("statement %d: %w", j, err)
		}
		if err != nil {
			return fmt.Sprintf("its statement %d fails: %v", j, err), nil
		}
		if res != nil {
			prior[j] = *res
		} else if last != nil {
			prior[j] = *last
		}
		if resolved, hasAssert := ra.Get(); hasAssert {
			m, chCounts, ok := modelCount(res, rows)
			if !ok && last != nil {
				m, chCounts, ok = last.MatchedCount, last.ChangedCount, true
			}
			if ok {
				if ref := resolved.Check(m, chCounts); ref != nil {
					return fmt.Sprintf("its statement %d fails: %v", j, ref), nil
				}
			}
		}
		if j >= len(got) {
			return fmt.Sprintf("it has no result of its statement %d", j), nil
		}
		if why := checkcore.EntryReadDiff(op.Request.Method(), entryReadCheck{Step: j, What: "statement", Res: res, Rows: rows}, got[j]); why != "" {
			return fmt.Sprintf("its statement %d, %s", j, why), nil
		}
	}
	return "", nil
}

func (c *TxChecker) errorsAt(i int, stmtsIdx []int, tables []string, lsn logentry.LSN) (tablecheck.ErrorObservation, error) {
	op := c.ops[i]
	st, err := c.model.StateAt(tables, lsn)
	if err != nil {
		return tablecheck.ErrorObservation{}, err
	}
	tn, _ := op.Request.Tenant.Get()
	steps := op.Request.Steps()
	b := txmodel.NewBatchRun(st, &txmodel.EntryChanges{}, c.ddl.History(), tn)
	c.outcomeHooks(b, c.idem.LeaderTime(lsn), lsn)
	prior := make([]sqlmodel.Result, len(steps))
	hasStepOrDyn := probecheck.OpUsesStepOrDynamic(op)
	stmts := c.probes.Statements()[i]
	parsed := c.probes.Parsed()
	for _, j := range stmtsIdx {
		var p *syntax.Parsed
		if i < len(parsed) && j < len(parsed[i]) {
			p = parsed[i][j]
		}
		stmt, params, ra, rerr := probecheck.ResolveOpStep(b.Catalog(), op.Request, p, stmts[j], steps[j], j, prior)
		if ref, isRef := errorAsRefusal(rerr); isRef {
			return tablecheck.ErrorObservation{
				Fails:     b.Fails | sqlmodel.FailureOf(ref.Reason.Reason()),
				StepIndex: checkcore.ExpectedStepIndex(op.Request, j),
				CheckMeta: true,
			}, nil
		}
		if rerr != nil {
			return tablecheck.ErrorObservation{}, fmt.Errorf("statement %d: %w", j, rerr)
		}
		res, err := b.Run(stmt, params)
		rows := b.TakeOutcomes()
		last := b.TakeLastResult()
		if sqlmodel.NotRun(err) {
			return tablecheck.ErrorObservation{}, fmt.Errorf("statement %d: %w", j, err)
		}
		if fe, ok := errorAsFail(err); ok {
			return tablecheck.ErrorObservation{
				Fails:     b.Fails | fe.Fails,
				StepIndex: checkcore.ExpectedStepIndex(op.Request, j),
				CheckMeta: hasStepOrDyn,
			}, nil
		}
		if err != nil {
			break
		}
		if res != nil {
			prior[j] = *res
		} else if last != nil {
			prior[j] = *last
		}
		if resolved, hasAssert := ra.Get(); hasAssert {
			m, chCounts, ok := modelCount(res, rows)
			if !ok && last != nil {
				m, chCounts, ok = last.MatchedCount, last.ChangedCount, true
			}
			if !ok {
				b.Fails |= sqlmodel.FailAssert
			} else if ref := resolved.Check(m, chCounts); ref != nil {
				return tablecheck.ErrorObservation{
					Fails:        b.Fails | sqlmodel.FailAssert,
					MatchedCount: m,
					ChangedCount: chCounts,
					StepIndex:    checkcore.ExpectedStepIndex(op.Request, j),
					CheckMeta:    true,
				}, nil
			}
		}
	}
	return tablecheck.ErrorObservation{Fails: b.Fails}, nil
}

func modelCount(res *sqlmodel.Result, rows *sqlmodel.RowOutcomes) (opt.Val[uint64], opt.Val[uint64], bool) {
	return checkcore.ModelCount(res, rows)
}
