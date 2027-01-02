package check

import (
	"bytes"
	"fmt"
	"maps"
	"slices"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/jobfmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/test/harness/check/authcheck"
	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/clockcheck"
	"github.com/osmiadb/osmia/test/harness/check/consumercheck"
	"github.com/osmiadb/osmia/test/harness/check/ddlcheck"
	"github.com/osmiadb/osmia/test/harness/check/diskfullcheck"
	"github.com/osmiadb/osmia/test/harness/check/fencecheck"
	"github.com/osmiadb/osmia/test/harness/check/idempotency"
	"github.com/osmiadb/osmia/test/harness/check/outboxcheck"
	"github.com/osmiadb/osmia/test/harness/check/probecheck"
	"github.com/osmiadb/osmia/test/harness/check/quiescecheck"
	"github.com/osmiadb/osmia/test/harness/check/schedulecheck"
	"github.com/osmiadb/osmia/test/harness/check/sharedcheck"
	"github.com/osmiadb/osmia/test/harness/check/streamcheck"
	"github.com/osmiadb/osmia/test/harness/check/tablecheck"
	"github.com/osmiadb/osmia/test/harness/check/ttlcheck"
	"github.com/osmiadb/osmia/test/harness/check/txmodel"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"
)

// CheckTransactions checks TX-1 and TX-2 at the unit of a transaction, and
// TX-4, on the history of the requests of the load of a server. ops is the
// history. commits are the committed entries in LSN order, from the first
// entry, as the data directory holds them.
//
// A batch that writes has a marker: the key of the row that it inserts into
// markerTable. The marker in a committed entry names the batch of the entry.
// The statements of the batch run on the state before the entry, as the
// server runs them, and give the writes that the entry must have. An
// interactive transaction is a batch for these checks: its statements are
// the statements that its client sent, and its reads are those that the
// server answered, whatever its outcome.
//
//   - TX-1: the marker of a batch that succeeded is committed. A read after a
//     restart sees the mutations of the batches that succeeded before it.
//   - TX-2: the marker of a batch that failed is not committed, and no
//     marker is committed twice. A committed entry has the marker of one
//     batch, a write at each key and only at the keys that the statements
//     of the batch write, and a delete of each range and only of the ranges
//     that they delete. An entry without a marker writes no table and no
//     name of a table.
//   - TX-4: each read sees the state at one LSN, which is not before the
//     commit of any batch that succeeded before the read started. A read is
//     a SELECT of a batch that succeeded, a Query that succeeded, and a
//     Query that found no table.
//   - TN-1: the committed entry of a batch with a tenant ID writes and
//     deletes only rows of that tenant in the tables with a tenant column,
//     and a read with a tenant ID that succeeded returns only rows of that
//     tenant of such a table.
//   - TN-2: a read that succeeded after the commit of PURGE TENANT returns
//     no row of the tenant that a batch committed before the purge wrote.
//
// A committed batch whose statement fails on the state before its entry,
// whose read returned other rows than that state has, or whose entry writes
// another value than its statements, is a violation of TX-3: the batch does
// not give the result of the run of the batches one at a time, in the commit
// order. A row that a committed entry writes and that breaks a rule of
// CheckState is a violation of TX-5. An error with the code INTERNAL is a
// violation of no single invariant.
//
// CheckTransactions returns an error when it cannot read the history or the
// commits: when a request is not a request of the load, when two batches
// have the same marker, when an entry cannot be decoded, or when a statement
// or an expression has a form that the checks do not run.
func CheckTransactions(ops []history.Op, commits []history.Commit) ([]history.Violation, error) {
	c, err := Transactions(ops, commits)
	if err != nil {
		return nil, err
	}
	return c.findings.Violations(), nil
}

// Transactions runs the checks of CheckTransactions, and returns the
// checker with what it read.
func Transactions(ops []history.Op, commits []history.Commit) (*TxChecker, error) {
	return CheckRunTransactions(ops, commits, nil, nil, nil, nil, sqlmodel.DefaultTenantLayout(), opt.None[int](), nil, nil, nil, nil)
}

// TransactionsOnShards runs the checks of CheckTransactions on the commits
// of the shards of shardOf, and returns the checker with what it read.
func TransactionsOnShards(ops []history.Op, commits []history.Commit, shardOf map[logentry.LSN]ids.ShardID) (*TxChecker, error) {
	return CheckRunTransactions(ops, commits, shardOf, nil, nil, nil, sqlmodel.DefaultTenantLayout(), opt.None[int](), nil, nil, nil, nil)
}

// TTLDeletions returns the verified row TTL expiry deadlines
// observed by c for clockcheck validation.
func (c *TxChecker) TTLDeletions() []clockcheck.TTLDeletion {
	if c.ttl == nil {
		return nil
	}
	raw := c.ttl.Deletions()
	out := make([]clockcheck.TTLDeletion, len(raw))
	for i, d := range raw {
		lsn := d.LSN
		if local, ok := c.localOf[d.LSN]; ok {
			lsn = local
		}
		out[i] = clockcheck.TTLDeletion{
			Shard:    d.Shard,
			LSN:      lsn,
			Deadline: d.Deadline,
		}
	}
	return out
}

// Violations returns the violations that the checks of c found.
func (c *TxChecker) Violations() []history.Violation { return c.findings.Violations() }

// Scenes returns the scenes that the checks of c counted.
func (c *TxChecker) Scenes() Scenes { return c.findings.Scenes() }

// Ops returns the operations of the history that c checked.
func (c *TxChecker) Ops() []history.Op { return c.ops }

// TxChecker coordinates the domain sub-checkers and holds only sub-checker
// references and immutable run configuration for CheckTransactions.
//
//   - model holds the committed table content and schema versions.
//   - probes holds the parsed statements of each request, the original
//     *syntax.Parsed records (with ParamNames and unresolved dynamic SQL),
//     refused operations (sqlmodel.Resolve or staticRefusal) and why,
//     recorded entry reads/pages, token bounds, matched snapshot LSNs, and
//     DEFAULT NOW() origin values.
//   - idem holds the idempotency key grouping, marker maps, committed LSNs
//     of each operation, operation of each commit, sends that can have made
//     each commit of a key that committed more than once, commit LSNs in
//     order, leader times, bound renamed steps, and cached PURGE TENANT index.
//   - tables holds committed AUTO_INCREMENT counter values and numbers,
//     committed highest_row_id values and allocated row IDs, and genTable rows.
//   - shared owns cross-shard SHARED linearizability tracking state.
//   - streams holds Stream check state, and consumers holds Consumer check
//     state with the record of the Consumers consumes.
//   - fences holds tenant fence check state.
//   - schedules holds Schedule check state.
//   - outbox holds outbox check state, or nil when the history has no outbox
//     request (outboxcheck.UsesOutbox).
//   - ttl holds table TTL check state, or nil when no committed entry carries
//     Entry.TTLOrigin.
//   - findings collects violations and scene counts across all checks.
type TxChecker struct {
	layout                 sqlmodel.TenantLayout
	ops                    []history.Op
	multiShard             bool
	shardOf                map[logentry.LSN]ids.ShardID
	localOf                map[logentry.LSN]logentry.LSN
	consumes               []history.ConsumeRecord
	windows                []history.DiskSpaceWindow
	wallClockMovedFromLife opt.Val[int]
	wallClockBackLives     map[int]bool
	clockPatternLives      map[int]bool
	ttlLife                int
	authBootstrapped       bool
	// lives and events are the clock timelines of the run. Without them, no
	// snapshot of the run can have expired.
	lives  []workload.LifeClock
	events []workload.EventTiming

	model     *txmodel.Model
	ddl       ddlcheck.Checker
	probes    probecheck.Checker
	idem      idempotency.Tracker
	tables    tablecheck.Tracker
	shared    sharedcheck.Tracker
	streams   streamcheck.Checker
	consumers consumercheck.Checker
	fences    fencecheck.Checker
	schedules schedulecheck.Checker
	outbox    *outboxcheck.Checker
	quiesce   *quiescecheck.Checker
	ttl       *ttlcheck.Checker
	findings  checkcore.Findings
}

// CheckRunTransactions runs the checks of CheckTransactions on the history
// ops and the commits of a run on the shards of shardOf (with optional
// merged-to-shard-local LSN map localOf from BuildEpochCommits so RefLSN
// lookups resolve against shard-local Global LSNs), with the record of the
// Consumers consumes and life-scoped DiskSpaceWindow marks windows under
// layout. wallClockMovedFromLife holds the earliest life index in which the
// wall clock moved alone without moving clock.Mono; wallClockBackLives marks
// each life in which the wall clock stepped backward; clockPatternLives marks
// each life running one of the clock fault patterns so idempotency delegates
// second-run expiry checks to clockcheck. lives and events are the clock
// timelines of the run, which say whether a snapshot can have expired.
func CheckRunTransactions(ops []history.Op, commits []history.Commit, shardOf map[logentry.LSN]ids.ShardID, localOf map[logentry.LSN]logentry.LSN, consumes []history.ConsumeRecord, windows []history.DiskSpaceWindow, layout sqlmodel.TenantLayout, wallClockMovedFromLife opt.Val[int], wallClockBackLives map[int]bool, clockPatternLives map[int]bool, lives []workload.LifeClock, events []workload.EventTiming) (*TxChecker, error) {
	c := &TxChecker{
		layout:                 layout,
		ops:                    ops,
		multiShard:             shardOf != nil,
		shardOf:                shardOf,
		localOf:                localOf,
		consumes:               consumes,
		windows:                windows,
		wallClockMovedFromLife: wallClockMovedFromLife,
		wallClockBackLives:     wallClockBackLives,
		clockPatternLives:      clockPatternLives,
		lives:                  lives,
		events:                 events,
		model:                  txmodel.NewModel(layout),
		ddl:                    ddlcheck.NewChecker(),
		probes:                 probecheck.NewChecker(len(ops)),
		idem:                   idempotency.NewTracker(len(ops)),
		tables:                 tablecheck.NewTracker(),
		shared:                 sharedcheck.NewTracker(),
		streams:                streamcheck.NewChecker(),
		consumers:              consumercheck.NewChecker(),
		fences:                 fencecheck.NewChecker(layout),
		schedules:              schedulecheck.NewChecker(),
		quiesce:                quiescecheck.NewChecker(consumes),
	}
	c.idem.Index().TenantLayout = layout
	c.findings.EnsureScenes(SceneManagerAndReports, SceneEqualNumbers, SceneInteractiveSameSnapshotPagination, ScenePageStoppedWithNoRow)
	if err := c.probes.ReadRequests(c.ops, c.idem.Index(), &c.findings, staticRefusalAll(c.probes.Statements)); err != nil {
		return nil, err
	}
	if err := idempotency.GroupKeys(c.ops, c.probes.Statements(), c.idem.Index()); err != nil {
		return nil, err
	}
	if err := idempotency.CountRecordCommits(c.ops, c.idem.Index(), commits); err != nil {
		return nil, err
	}
	c.streams.ReadExtends(consumes)
	c.consumers.ReadSettlements(c.historyIndex(), consumes)
	if outboxcheck.UsesOutbox(c.historyIndex(), c.consumes) {
		c.outbox = outboxcheck.NewChecker(nil, 0)
	}
	// Pass 1: the markers of the commits, and the send of each key that made
	// each commit, from the history and the commits alone.
	decoded, err := c.attribute(commits)
	if err != nil {
		return nil, err
	}
	if slices.ContainsFunc(decoded, func(d txmodel.DecodedCommit) bool { return d.Entry.TTLOrigin }) {
		c.ttl = ttlcheck.NewChecker(c.layout, c.multiShard)
	}
	// Pass 2: the state of the commits, with the reads of the SHARED tables
	// of each commit after the start of the send that made it.
	for _, d := range decoded {
		if err := c.apply(d, localOf); err != nil {
			return nil, err
		}
	}
	c.idem.BuildPurgeIndex(c.ops, c.probes.Statements(), c.probes.RefusedMap(), c.multiShard, c.shardOf)
	if c.shared.HasLinearized() {
		var committed []logentry.LSN
		for _, lsn := range c.idem.LSNs() {
			if _, ok := c.idem.CommitOp(lsn); ok && !c.idem.SkipSerial(lsn) {
				committed = append(committed, lsn)
			}
		}
		if _, ok := sharedcheck.ReorderSharedCommits(&c.shared, c.sharedEnv(), committed); !ok {
			c.findings.AddViolation("TX-3", "%v", ErrSharedOrderCycle)
		}
	}
	// Pass 3: the reads, the pages, the Streams, the Consumers, the
	// Schedules, and the plan of the serial run.
	c.probes.SetTokenBounds(tablecheck.BuildTokenBounds(c.historyIndex(), c.modelView(), &c.findings))
	pe := c.probeEnv()
	c.probes.CheckEntryReads(pe)
	c.idem.CheckOutcomes(c.ops, &c.findings)
	c.probes.CheckForced(pe)
	probecheck.CheckReadOnly(c.ops, &c.findings)
	c.probes.CheckAsserts(c.ops, &c.findings)
	c.probes.CheckStepResults(c.ops, &c.findings)
	if err := c.probes.CheckDryRuns(pe); err != nil {
		return nil, err
	}
	hi := c.historyIndex()
	authObs, opAllows, authState, err := buildAuthObsState(hi, c.idem.Index(), commits)
	if err != nil {
		return nil, err
	}
	hi.AuthObs = authObs
	denials := authcheck.CheckWithOpDenials(hi, c.idem.Index(), c.modelView(), &c.findings, opAllows)
	checkConsumeAuth(hi, c.idem.Index(), c.consumes, authState, &c.findings)
	idempotency.CheckKeysWithAuth(hi, c.idem.Index(), c.purgeIndex(), &c.findings, hi.Done(), denials)
	if err := c.probes.CheckReads(pe); err != nil {
		return nil, err
	}
	tablecheck.CheckPageChains(c.historyIndex(), c.modelView(), &c.findings)
	if err := tablecheck.CheckSingleSnapshotPagination(tablecheck.SingleSnapshotInput{
		History:           c.historyIndex(),
		Idempotency:       c.idem.Index(),
		Model:             c.modelView(),
		MatchedLSN:        c.probes.MatchedLSN(),
		MatchedSharedSnap: matchedSharedSnapMap(&c.probes, len(c.ops)),
		SharedLinearizeAt: c.shared.SharedLinearizeAt,
		BeforeMetaAt:      c.shared.BeforeMetaAt,
		MatchWalk: func(i int, hasSnap bool, done []int, accept acceptState) (sharedSnap, bool, error) {
			return c.probes.MatchWalk(pe, i, hasSnap, done, accept)
		},
	}, &c.findings); err != nil {
		return nil, err
	}
	c.probes.CheckOrders(c.ops, &c.findings)
	if err := tablecheck.CheckErrors(c.historyIndex(), c.idem.Index(), c.modelView(), &c.findings, c.errorsAt); err != nil {
		return nil, err
	}
	tablecheck.CheckTenantReads(c.historyIndex(), c.modelView(), &c.findings)
	c.tables.CheckAutoIncrementReads(c.historyIndex(), c.idem.Index(), c.modelView(), &c.findings)
	c.fences.Check(c.historyIndex(), c.idem.Index(), c.modelView(), &c.findings, c.consumes)
	sharedcheck.CheckSharedIsolation(c.historyIndex(), c.modelView(), &c.findings)
	tablecheck.CheckPurgedReads(c.historyIndex(), c.idem.Index(), c.purgeIndex(), c.modelView(), &c.findings)
	c.tables.CheckIDs(c.historyIndex(), c.idem.Index(), &c.findings)
	if err := c.streams.CheckReads(c.streamEnv()); err != nil {
		return nil, err
	}
	c.ddl.CheckAlterEventReads(c.ddlEnv())
	ddlcheck.CheckEventStraddles(c.eventStraddleEnv())
	if err := c.streams.CheckEmitResults(c.streamEnv()); err != nil {
		return nil, err
	}
	if err := c.streams.CountScheduledScenes(c.streamEnv()); err != nil {
		return nil, err
	}
	if c.outbox != nil {
		c.outbox.Finish(c.historyIndex(), eventSchemaView{c: c}, &c.findings, c.consumes)
	}
	c.streams.CheckExtends(c.streamEnv())
	c.consumers.CheckEnds(c.consumerEnv())
	c.schedules.CheckEnds(c.scheduleEnv())
	c.consumers.CheckReads(c.consumerEnv())
	c.consumers.CountScenes(c.consumerEnv())
	diskfullcheck.ValidateWindows(c.windows, &c.findings)
	opReplayed := func(i int) bool { return checkcore.Replayed(c.ops[i]) }
	diskfullcheck.CheckOps(c.windows, c.ops, opReplayed, &c.findings)
	diskfullcheck.CheckCommits(c.windows, c.ops, commits, c.idem.CommitOp, opReplayed, &c.findings)
	consumercheck.CheckDiskFull(c.consumerEnv(), c.windows)
	c.countTenantTypeScenes()
	return c, nil
}

func staticRefusalAll(stmtsFn func() [][]syntax.Statement) func(*history.Request, []syntax.Statement) (string, string) {
	var scopes map[string]tableScope
	return func(req *history.Request, stmts []syntax.Statement) (string, string) {
		if scopes == nil {
			scopes = tableScopes(stmtsFn())
		}
		return staticRefusal(req, stmts, scopes)
	}
}

func matchedSharedSnapMap(p *probecheck.Checker, n int) map[int]sharedSnap {
	out := map[int]sharedSnap{}
	for i := range n {
		if s, ok := p.MatchedSharedSnap(i); ok {
			out[i] = s
		}
	}
	return out
}

// RequestTenant returns the tenant of a request with the tenant ref ref
// (TenantLayout.Ref), or nil for an empty ref: the request then has no tenant.
func RequestTenant(ref string) *osmiav1.TenantKey { return txmodel.RequestTenant(ref) }

// TenantSpans returns the ranges of the keys of the rows of the tenant tn, a
// tenant ref of the tenant type of t, which has a tenant column, and of their
// entries: of the indexes, of the unique constraints, of the keys of the links,
// and of the row ID map.
func TenantSpans(layout sqlmodel.TenantLayout, t *catalog.Table, tn string) ([]keyspace.Span, error) {
	return txmodel.TenantSpans(layout, t, tn)
}

// CounterKey returns the key of the counter of the AUTO_INCREMENT column at
// pos of t for the tenant ref tn under layout, or for the table when t has no
// tenant column.
func CounterKey(layout sqlmodel.TenantLayout, t *catalog.Table, pos int, tn string) (string, error) {
	return checkcore.CounterKey(layout, t, pos, tn)
}

// RowRawKey returns the key of the row row of t in the state, from the values
// of its primary key and of its tenant column alone.
func RowRawKey(t *catalog.Table, row []history.Value) ([]byte, error) {
	return txmodel.RowRawKey(t, row)
}

// RowTable returns the ID of the table of the row whose key is key.
func RowTable(key []byte) (catalog.ObjectID, error) {
	return checkcore.RowTable(key)
}

// attribute is the first pass of the checks of the transactions, which reads
// the history and the commits and builds no state that the checks compare:
// it decodes each commit on a model of its own, finds its marker, gives the
// commit to the operation of the marker and to each send of its key
// (committed), and then matches the sends of each key that committed more
// than once to its commits (AssignMultiCommitOps). The second pass (apply)
// reads only what this pass finished: the floors of the reads of the SHARED
// tables of a commit start at the send that this pass gave it.
func (c *TxChecker) attribute(commits []history.Commit) ([]txmodel.DecodedCommit, error) {
	m := txmodel.NewModel(c.layout)
	out := make([]txmodel.DecodedCommit, 0, len(commits))
	for _, cm := range commits {
		e, err := logentry.DecodeEntry(cm.LSN, cm.Data)
		if err != nil {
			return nil, fmt.Errorf("decode the committed entry at LSN %d: %w", cm.LSN, err)
		}
		c.idem.RecordCommit(cm.LSN, opt.Some(idempotency.NewCommitClock(e.EntryDate().Time(), e.LeaderTime)))
		ch, err := m.Decode(e)
		if err != nil {
			return nil, fmt.Errorf("the committed entry at LSN %d: %w", cm.LSN, err)
		}
		d := txmodel.DecodedCommit{
			Commit:  cm,
			Entry:   e,
			Ch:      ch,
			Markers: nil,
			Sync:    cm.CatalogSync,
		}
		if !d.Sync {
			d.Markers = ch.Markers(m)
			if len(d.Markers) == 1 {
				if i, ok := c.idem.Index().OpOfMarker(d.Markers[0]); ok {
					c.idem.RecordMarkerCommit(c.ops, cm.LSN, i)
				}
			}
			if err := m.Apply(cm.LSN, ch, nil); err != nil {
				return nil, err
			}
		}
		out = append(out, d)
	}
	c.idem.BuildPurgeIndex(c.ops, c.probes.Statements(), c.probes.RefusedMap(), c.multiShard, c.shardOf)
	c.idem.AssignMultiCommitOps(c.ops, c.probes.Statements(), c.multiShard, c.shardOf)
	return out, nil
}

// apply checks the commit cm against the batch of its marker, and applies it
// to the model.
func (c *TxChecker) apply(d txmodel.DecodedCommit, localOf map[logentry.LSN]logentry.LSN) error {
	cm, e, ch := d.Commit, d.Entry, d.Ch
	ttlEntry := e
	if local, ok := localOf[cm.LSN]; ok {
		ttlEntry.LSN = local
	}
	if d.Sync {
		// The entry that catches a Data Shard up with a version of the
		// catalog of Meta, which the checks of the catalog check
		// (CheckCatalogSync). The checks of the Schedules and OP-4
		// (quiescecheck) read it.
		ctrl, err := entryControlState(e)
		if err != nil {
			return err
		}
		if err := c.schedules.Apply(c.scheduleEnv(), cm.LSN, -1, schedulecheck.ApplyChanges{
			SchedState:     ch.SchedState,
			ScheduleNames:  ch.ScheduleNames,
			Schedules:      ch.Schedules,
			DroppedObjects: ch.DroppedObjects,
			ControlState:   ctrl,
		}); err != nil {
			return err
		}
		if c.ttl != nil {
			if err := c.ttl.Observe(c.shardOrGlobal(cm.LSN), ttlEntry, true); err != nil {
				return err
			}
		}
		return c.applyQuiesce(cm.LSN, e, quiescecheck.OriginCatalogSync)
	}
	shard := c.shardOf[cm.LSN]
	dataShard := c.shardOrGlobal(cm.LSN)
	markers := d.Markers
	var (
		dsClass    txmodel.DataShardCommitClass
		hasDSClass bool
		isTableTTL bool
	)
	if dataShard != shardmap.MetaID && (len(markers) == 0 || e.TTLOrigin) {
		cls, derr := txmodel.DispatchDataShardCommit(txmodel.DataShardCommitInput{
			Model:              c.model,
			Shard:              dataShard,
			PrevCatalogVersion: e.CatalogVersion,
			IsPreStartFixup:    false,
			Entry:              e,
			Changes:            ch,
		})
		if derr != nil {
			return fmt.Errorf("the committed entry at LSN %d: %w", cm.LSN, derr)
		}
		dsClass = cls
		hasDSClass = true
		isTableTTL = txmodel.MatchDataShardCommitClass(cls, txmodel.DataShardCommitCases[bool]{
			CatalogSync:             func() bool { return false },
			PreStartFixup:           func() bool { return false },
			FenceOrPurge:            func() bool { return false },
			TableTTLChunk:           func() bool { return true },
			BackgroundJobChunk:      func() bool { return false },
			DMLJobControlOrRegister: func() bool { return false },
			ProgressCleanup:         func() bool { return false },
			RetentionGC:             func() bool { return false },
			ForegroundSQL:           func() bool { return false },
		})
	}
	stmts := c.probes.Statements()
	cellScenes := txmodel.CheckCells(c.model, ch, func(inv, format string, args ...any) {
		c.findings.AddViolation(inv, "the committed entry at LSN %d "+format, append([]any{cm.LSN}, args...)...)
	})
	for _, name := range slices.Sorted(maps.Keys(cellScenes)) {
		c.findings.RecordScene(name, cellScenes[name])
	}
	var (
		jobCommit       txmodel.JobCommit
		isJobEntry      bool
		isJobChunk      bool
		isDMLJobEntry   bool
		isDMLClientCtrl bool
	)
	if len(markers) == 0 && !isTableTTL {
		if jc, ok := txmodel.ClassifyJobCommit(c.model, c.shardAt(cm.LSN), opt.Some(e.LeaderTime), ch); ok {
			jobCommit = jc
			isJobEntry = true
			_, isJobChunk = jc.(txmodel.JobBackfillChunkCommit)
		} else if sid, ok := c.shardAt(cm.LSN).Get(); ok && sid == shardmap.MetaID {
			if isMetaDMLJobCommit(ch) {
				isDMLJobEntry = true
				isDMLClientCtrl = !hasTerminalOrFailedJobPut(ch.Jobs) && !isMetaDMLProgressOnly(c.model, ch)
			}
		} else if hasDSClass {
			type dmlDispatch struct{ handled, client bool }
			dd := txmodel.MatchDataShardCommitClass(dsClass, txmodel.DataShardCommitCases[dmlDispatch]{
				CatalogSync:        func() dmlDispatch { return dmlDispatch{} },
				PreStartFixup:      func() dmlDispatch { return dmlDispatch{} },
				FenceOrPurge:       func() dmlDispatch { return dmlDispatch{} },
				TableTTLChunk:      func() dmlDispatch { return dmlDispatch{} },
				BackgroundJobChunk: func() dmlDispatch { return dmlDispatch{handled: isDataShardDMLChunk(c.model, dataShard, ch)} },
				DMLJobControlOrRegister: func() dmlDispatch {
					return dmlDispatch{handled: true, client: !hasFailedActiveDMLPut(ch.ActiveDMLJobs)}
				},
				ProgressCleanup: func() dmlDispatch { return dmlDispatch{handled: isDataShardDMLProgressCleanup(c.model, ch)} },
				RetentionGC:     func() dmlDispatch { return dmlDispatch{handled: isDataShardDMLRetentionGC(ch)} },
				ForegroundSQL:   func() dmlDispatch { return dmlDispatch{} },
			})
			isDMLJobEntry, isDMLClientCtrl = dd.handled, dd.client
		}
	}
	gen := tablecheck.GenRows(c.modelView(), func(yield func(*catalog.Table, []history.Value) bool) {
		for _, k := range slices.Sorted(maps.Keys(ch.Stored)) {
			if !yield(ch.RowTables[k], ch.Stored[k].Values) {
				return
			}
		}
	})
	c.tables.RecordGenRows(cm.LSN, gen)
	for _, v := range txmodel.EntryRowViolationsWithModel(c.model, cm.LSN, ch) {
		c.findings.AddRawViolation(v)
	}
	for _, key := range ch.Orphans {
		id, err := RowTable(key)
		if err != nil {
			return fmt.Errorf("the committed entry at LSN %d: %w", cm.LSN, err)
		}
		c.findings.AddRawViolation(txmodel.StateViolation("the committed entry at LSN %d writes the row %x of the table %d, which has no descriptor", cm.LSN, key, id))
	}
	var numbers map[string][]history.Value
	switch {
	case len(markers) == 1:
		var err error
		if numbers, err = txmodel.RecordNumbers(c.model, ch); err != nil {
			return fmt.Errorf("the committed entry at LSN %d: %w", cm.LSN, err)
		}
		c.tables.RecordNumbers(cm.LSN, numbers)
	case isJobChunk:
		var err error
		if numbers, err = txmodel.RecordChunkNumbers(c.model, ch); err != nil {
			return fmt.Errorf("the committed entry at LSN %d: %w", cm.LSN, err)
		}
		c.tables.RecordNumbers(cm.LSN, numbers)
	}
	c.tables.CheckNumbers(&c.findings, cm.LSN, numbers, ch.Ranges, ch.Counters)
	c.tables.CheckRowIDs(c.modelView(), &c.findings, cm.LSN, tablecheck.RowIDChanges{
		Ranges:        ch.Ranges,
		Tables:        ch.Tables,
		RowIDCounters: ch.RowIDCounters,
		StoredRowIDs: func(yield func(string, tablecheck.RowIDEntry) bool) {
			for _, k := range slices.Sorted(maps.Keys(ch.Stored)) {
				if !yield(k, tablecheck.RowIDEntry{Table: ch.RowTables[k], RowID: ch.Stored[k].RowID}) {
					return
				}
			}
		},
		Entries: ch.Entries,
	})
	// batch is the operation of the batch of the entry, or -1.
	batch := -1
	switch {
	case len(markers) > 1:
		c.findings.AddViolation("TX-2", "the committed entry at LSN %d has the markers %v of %d batches, and the entry of a transaction has one", cm.LSN, markers, len(markers))
	case len(markers) == 1:
		if isTableTTL {
			c.findings.AddViolation("TX-2", "the committed entry at LSN %d is a TableTTLChunk entry and carries transaction marker %d", cm.LSN, markers[0])
			break
		}
		i, ok := c.idem.Index().OpOfMarker(markers[0])
		if !ok {
			c.findings.AddViolation("TX-2", "the committed entry at LSN %d has the marker %d, which no request of the history inserts", cm.LSN, markers[0])
			break
		}
		batch = i
		if c.ops[i].Request != nil {
			c.ttlLife = max(c.ttlLife, c.ops[i].Request.Life)
		}
		if c.multiShard {
			switch sid := c.shardOf[cm.LSN]; sid {
			case shardmap.MetaID:
				if slices.ContainsFunc(e.Mutations, logentry.ChangesCatalog) {
					c.shared.RecordMetaCommit(cm.LSN, extractMetaScope(c.model, c.modelView(), ch))
				}
			case shardmap.GlobalID:
				c.shared.RecordShard0Commit(cm.LSN, extractCommitScope(c.sharedEnv(), i, stmts[i], ch))
			default:
				if sid != "" {
					start := c.idem.CommitterStart(c.ops, stmts, cm.LSN, i)
					c.shared.AdvanceShardMaxShared(sid, sharedcheck.LowerShard0By(&c.shared, c.sharedEnv(), start))
					c.shared.RecordCommitScope(cm.LSN, extractCommitScope(c.sharedEnv(), i, stmts[i], ch))
				}
			}
		}
		key, _ := c.ops[i].Request.Key().Get()
		_, isDDL := workload.ParseDDLMarker(key)
		if r, refused := c.probes.StaticRefused(i); refused {
			c.findings.AddViolation(r.Inv, "the committed entry at LSN %d is of operation %d, which the server refuses with INVALID_REQUEST: %s", cm.LSN, c.ops[i].ID, r.Why)
		} else if isDDL && ch.NoDataOrCatalogEffects() && txmodel.CanBeNoOpDDL(stmts[i]) {
			// A conditional DDL batch that finds its precondition already met writes
			// only its idempotency record with no read conflict checks, so it
			// linearizes at its snapshot rather than its commit LSN.
			c.idem.SetSkipSerial(cm.LSN)
		} else {
			if err := c.checkEntry(cm.LSN, i, ch); err != nil {
				return err
			}
		}
		if c.multiShard {
			if sid := c.shardOf[cm.LSN]; sid != "" && sid != shardmap.MetaID && sid != shardmap.GlobalID {
				c.shared.RecordShardCausalFloor(cm.LSN, sid)
			}
		}
		tablecheck.CheckTenantWrites(c.ops, c.modelView(), &c.findings, cm.LSN, i, tablecheck.TenantWriteChanges{
			PutTables: ch.RowTables,
			Deletes:   ch.Deletes,
			Ranges:    ch.Ranges,
			Tables:    ch.Tables,
		})
		if err := idempotency.CheckRecords(c.ops, c.idem.Index(), &c.findings, cm.LSN, i, ch.Records, ch.RecordDeletes); err != nil {
			return err
		}
	default:
		if isTableTTL {
			break
		}
		if isJobEntry {
			if pc, ok := jobCommit.(txmodel.JobProgressCleanupCommit); ok {
				pc.PhysicallyTerminal = cm.TerminalJobs
				jobCommit = pc
			}
			txmodel.CheckJobCommit(c.model, c.shardAt(cm.LSN), jobCommit, ch, c.findings.AddViolation)
			break
		}
		if isDMLJobEntry {
			// Single-partition and cross-tenant DML job commits are validated
			// by jobcheck over raw per-shard commit streams.
			break
		}
		if names := ch.TableEffects(); len(names) > 0 {
			c.findings.AddViolation("TX-2", "the committed entry at LSN %d has no marker, and changes the tables %v, which only a batch changes", cm.LSN, names)
		}
		if len(ch.Jobs) > 0 || len(ch.JobProgress) > 0 || len(ch.Tables) > 0 {
			c.findings.AddViolation("TX-2", "the committed entry at LSN %d has no marker, and has unclassified job (%d), job_progress (%d), or table descriptor (%d) mutations", cm.LSN, len(ch.Jobs), len(ch.JobProgress), len(ch.Tables))
		}
		if len(ch.Auth) > 0 {
			if c.layout == sqlmodel.AuthTenantLayout() && !c.authBootstrapped && isBootstrapAdminAuth(ch.Auth) {
				c.authBootstrapped = true
			} else {
				c.findings.AddViolation("TX-2", "the committed entry at LSN %d has no marker, and changes %d auth keys, which only an auth batch or bootstrap changes", cm.LSN, len(ch.Auth))
			}
		}
		if len(ch.Stats) > 0 && ch.HasNonStatsEffects() {
			c.findings.AddViolation("TX-2", "the committed entry at LSN %d has no marker, and mixes %d stats mutations with non-stats mutations", cm.LSN, len(ch.Stats))
		}
		if err := idempotency.CheckRecords(c.ops, c.idem.Index(), &c.findings, cm.LSN, -1, ch.Records, ch.RecordDeletes); err != nil {
			return err
		}
	}
	if err := c.streams.Apply(c.streamEnv(), cm.LSN, batch, streamcheck.ApplyChanges{
		Events:         ch.Events,
		Outbox:         ch.Outbox,
		StreamNames:    ch.StreamNames,
		Streams:        ch.Streams,
		Queues:         ch.Queues,
		EventLogs:      ch.EventLogs,
		EventLogNames:  ch.EventLogNames,
		EventEntries:   ch.EventEntries,
		ScheduleNames:  ch.ScheduleNames,
		DroppedObjects: ch.DroppedObjects,
	}); err != nil {
		return err
	}
	c.fences.Begin(ch.Fences)
	if err := c.consumers.Apply(c.consumerEnv(), cm.LSN, batch, consumercheck.ApplyChanges{
		CState:        ch.CState,
		ConsumerNames: ch.ConsumerNames,
		Consumers:     ch.Consumers,
		StreamNames:   ch.StreamNames,
		Queues:        ch.Queues,
		ScheduleNames: ch.ScheduleNames,
		Schedules:     ch.Schedules,
	}); err != nil {
		return err
	}
	ctrl, err := entryControlState(e)
	if err != nil {
		return err
	}
	if err := c.schedules.Apply(c.scheduleEnv(), cm.LSN, batch, schedulecheck.ApplyChanges{
		SchedState:     ch.SchedState,
		ScheduleNames:  ch.ScheduleNames,
		Schedules:      ch.Schedules,
		DroppedObjects: ch.DroppedObjects,
		ControlState:   ctrl,
	}); err != nil {
		return err
	}
	c.fences.Apply(c.historyIndex(), c.idem.Index(), &c.findings, cm.LSN, batch, ch.Fences, ch.Ranges)
	qOrigin := quiescecheck.OriginAutonomous
	if batch >= 0 || (isJobEntry && jobCommit.IsClientOp()) || isDMLClientCtrl {
		qOrigin = quiescecheck.OriginClient
	}
	if err := c.applyQuiesce(cm.LSN, e, qOrigin); err != nil {
		return err
	}
	if c.outbox != nil {
		if err := c.outbox.Apply(c.historyIndex(), cm.LSN, batch, outboxcheck.ApplyChanges{
			Outbox:         ch.Outbox,
			Fences:         ch.Fences,
			Events:         ch.Events,
			DroppedObjects: ch.DroppedObjects,
		}); err != nil {
			return fmt.Errorf("the committed entry at LSN %d: %w", cm.LSN, err)
		}
	}
	eventRenames, err := c.ddl.Apply(cm.LSN, ddlcheck.ApplyChanges{
		Deletes:     ch.Deletes,
		StreamNames: ch.StreamNames,
		Streams:     ch.Streams,
		Queues:      ch.Queues,
	})
	if err != nil {
		return err
	}
	if isTableTTL {
		if err := c.ttl.CheckAndApply(&c.findings, dataShard, cm.LSN, ttlEntry); err != nil {
			return err
		}
	} else if c.ttl != nil {
		obsShard := shard
		if obsShard == "" {
			obsShard = shardmap.GlobalID
		}
		if err := c.ttl.Observe(obsShard, ttlEntry, false); err != nil {
			return err
		}
	}
	if err := c.model.ApplyOnShard(c.shardAt(cm.LSN), cm.LSN, ch, eventRenames); err != nil {
		return err
	}
	if batch >= 0 {
		if tn, ok := purgedTenantWithoutLaterEmit(c.ops[batch], stmts[batch]); ok && c.model.HasEventEntryKeysForTenant(tn) {
			c.findings.AddViolation("TN-2", "after the committed entry at LSN %d of the PURGE TENANT of operation %d, 0x2e EVENT keys remain for tenant %s", cm.LSN, c.ops[batch].ID, tn)
		}
	}
	if len(numbers) > 0 && txmodel.EqualNumbers(c.model, numbers) {
		c.findings.RecordScene(SceneEqualNumbers, 1)
	}
	return nil
}

// shardAt returns the shard of the commit at lsn, or none in a history of one
// log.
func (c *TxChecker) shardAt(lsn logentry.LSN) opt.Val[ids.ShardID] {
	if sid, ok := c.shardOf[lsn]; ok {
		return opt.Some(sid)
	}
	return opt.None[ids.ShardID]()
}

func (c *TxChecker) shardOrGlobal(lsn logentry.LSN) ids.ShardID {
	if shard := c.shardOf[lsn]; shard != "" {
		return shard
	}
	return shardmap.GlobalID
}

func (c *TxChecker) applyQuiesce(lsn logentry.LSN, e logentry.Entry, origin quiescecheck.EntryOrigin) error {
	return c.quiesce.Apply(&c.findings, c.shardOrGlobal(lsn), lsn, e, origin)
}

func hasFailedActiveDMLPut(muts []logentry.Mutation) bool {
	for _, m := range muts {
		put, ok := m.(logentry.TablePut)
		if !ok {
			continue
		}
		rec, err := jobfmt.DecodeJobRecord(put.Value)
		if err == nil && rec.State() == jobfmt.JobStateFailed {
			return true
		}
	}
	return false
}

func isMetaDMLJobCommit(ch *txmodel.EntryChanges) bool {
	if len(ch.Jobs) == 0 || len(ch.Puts) > 0 || len(ch.Orphans) > 0 ||
		len(ch.Deletes) > 0 || len(ch.Entries) > 0 || len(ch.Ranges) > 0 || len(ch.Events) > 0 || len(ch.EventEntries) > 0 {
		return false
	}
	hasPut := false
	for _, m := range ch.Jobs {
		put, ok := m.(logentry.TablePut)
		if !ok {
			continue
		}
		rec, err := jobfmt.DecodeJobRecord(put.Value)
		if err != nil || rec.Spec == nil || rec.Spec.Kind() != jobfmt.JobKindDML {
			return false
		}
		hasPut = true
	}
	return hasPut
}

func isDataShardDMLChunk(m *txmodel.Model, sid ids.ShardID, ch *txmodel.EntryChanges) bool {
	if len(ch.JobProgress) == 0 {
		for _, mut := range ch.JobData {
			if put, ok := mut.(logentry.TablePut); ok {
				if _, _, err := keyspace.DecodeJobRowCursorKey(put.Key); err == nil {
					return true
				}
			}
		}
	}
	for _, mut := range ch.JobProgress {
		put, ok := mut.(logentry.TablePut)
		if !ok {
			continue
		}
		_, _, jid, err := keyspace.DecodeJobProgressKey(put.Key)
		if err != nil {
			continue
		}
		if rec, ok := m.JobRecord(jid); ok && rec.Spec != nil && rec.Spec.Kind() == jobfmt.JobKindDML {
			return true
		}
	}
	for _, mut := range ch.TenantJobs {
		put, ok := mut.(logentry.TablePut)
		if !ok {
			continue
		}
		rec, err := jobfmt.DecodeJobRecord(put.Value)
		if err == nil && rec.Spec != nil && rec.Spec.Kind() == jobfmt.JobKindDML && rec.State() == jobfmt.JobStateSucceeded {
			return true
		}
	}
	if sid == shardmap.GlobalID {
		for _, mut := range ch.Jobs {
			put, ok := mut.(logentry.TablePut)
			if !ok {
				continue
			}
			rec, err := jobfmt.DecodeJobRecord(put.Value)
			if err == nil && rec.Spec != nil && rec.Spec.Kind() == jobfmt.JobKindDML && rec.State() == jobfmt.JobStateSucceeded {
				return true
			}
		}
	}
	return false
}

func isDataShardDMLProgressCleanup(m *txmodel.Model, ch *txmodel.EntryChanges) bool {
	if len(ch.JobProgress) == 0 {
		return false
	}
	for _, mut := range ch.JobProgress {
		del, ok := mut.(logentry.TableDelete)
		if !ok {
			return false
		}
		_, _, jid, err := keyspace.DecodeJobProgressKey(del.Key)
		if err != nil {
			return false
		}
		rec, ok := m.JobRecord(jid)
		if !ok || rec.Spec == nil || rec.Spec.Kind() != jobfmt.JobKindDML {
			return false
		}
	}
	return true
}

func isDataShardDMLRetentionGC(ch *txmodel.EntryChanges) bool {
	if len(ch.TenantJobs) == 0 {
		return false
	}
	for _, mut := range ch.TenantJobs {
		if _, ok := mut.(logentry.TableDelete); !ok {
			return false
		}
	}
	return true
}

func isMetaDMLProgressOnly(m *txmodel.Model, ch *txmodel.EntryChanges) bool {
	if len(ch.Tables) > 0 || len(ch.Types) > 0 || len(ch.Ranges) > 0 ||
		len(ch.JobData) > 0 || len(ch.JobLeases) > 0 || len(ch.Jobs) == 0 {
		return false
	}
	for _, mut := range ch.Jobs {
		put, ok := mut.(logentry.TablePut)
		if !ok {
			return false
		}
		rec, err := jobfmt.DecodeJobRecord(put.Value)
		if err != nil || rec.Spec == nil || rec.Spec.Kind() != jobfmt.JobKindDML || rec.State() != jobfmt.JobStateRunning {
			return false
		}
		prev, existed := m.JobRecord(rec.ID)
		if !existed || prev.State() != jobfmt.JobStateRunning || prev.StopSeq != rec.StopSeq {
			return false
		}
	}
	return true
}

func hasTerminalOrFailedJobPut(muts []logentry.Mutation) bool {
	for _, m := range muts {
		put, ok := m.(logentry.TablePut)
		if !ok {
			continue
		}
		rec, err := jobfmt.DecodeJobRecord(put.Value)
		if err != nil {
			continue
		}
		if st := rec.State(); st == jobfmt.JobStateFailed || st == jobfmt.JobStateSucceeded {
			return true
		}
	}
	return false
}

func purgedTenantWithoutLaterEmit(op history.Op, stmts []syntax.Statement) (string, bool) {
	purgeIdx := -1
	for j, s := range stmts {
		if _, ok := s.(*syntax.PurgeTenant); ok {
			purgeIdx = j
		}
	}
	if purgeIdx < 0 {
		return "", false
	}
	for _, s := range stmts[purgeIdx+1:] {
		if _, ok := s.(*syntax.Emit); ok {
			return "", false
		}
	}
	opTn, _ := op.Request.Tenant.Get()
	tn, err := checkcore.BatchPurgedTenant(opTn)
	if err != nil {
		return "", false
	}
	return tn, true
}

func entryControlState(e logentry.Entry) (opt.Val[catalog.ControlState], error) {
	var out opt.Val[catalog.ControlState]
	for _, m := range e.Mutations {
		switch m := m.(type) {
		case logentry.TablePut:
			if bytes.Equal(m.Key, keyspace.ControlStateKey()) {
				st, err := catalog.DecodeControlState(m.Value)
				if err != nil {
					return opt.None[catalog.ControlState](), err
				}
				out = opt.Some(st)
			}
		case logentry.TableDelete:
			if bytes.Equal(m.Key, keyspace.ControlStateKey()) {
				out = opt.Some(catalog.ControlState{})
			}
		}
	}
	return out, nil
}
