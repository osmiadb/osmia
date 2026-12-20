package check

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/consumercheck"
	"github.com/osmiadb/osmia/test/harness/check/fencecheck"
	"github.com/osmiadb/osmia/test/harness/check/outboxcheck"
	"github.com/osmiadb/osmia/test/harness/check/schedulecheck"
	"github.com/osmiadb/osmia/test/harness/check/sharedcheck"
	"github.com/osmiadb/osmia/test/harness/check/streamcheck"
	"github.com/osmiadb/osmia/test/harness/check/tablecheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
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
	return CheckRunTransactions(ops, commits, nil, nil)
}

// TransactionsOnShards runs the checks of CheckTransactions on the commits
// of the shards of shardOf, and returns the checker with what it read.
func TransactionsOnShards(ops []history.Op, commits []history.Commit, shardOf map[logentry.LSN]ids.ShardID) (*TxChecker, error) {
	return CheckRunTransactions(ops, commits, shardOf, nil)
}

// Violations returns the violations that the checks of c found.
func (c *TxChecker) Violations() []history.Violation { return c.findings.Violations() }

// Scenes returns the scenes that the checks of c counted.
func (c *TxChecker) Scenes() Scenes { return c.findings.Scenes() }

// Ops returns the operations of the history that c checked.
func (c *TxChecker) Ops() []history.Op { return c.ops }

// CheckRunTransactions runs the checks of CheckTransactions on the history
// ops and the commits of a run on the shards of shardOf, with the record of
// the Consumers consumes, and returns the checker.
func CheckRunTransactions(ops []history.Op, commits []history.Commit, shardOf map[logentry.LSN]ids.ShardID, consumes []history.ConsumeRecord) (*TxChecker, error) {
	c := &TxChecker{
		ops: ops, model: newTxModel(), committed: map[int][]logentry.LSN{},
		leaderTime: map[logentry.LSN]time.Time{}, genRows: map[logentry.LSN][]genRow{}, numbers: map[logentry.LSN]map[string][]history.Value{},
		skipSerial: map[logentry.LSN]bool{}, multiAssigned: map[logentry.LSN]bool{}, sendsOf: map[logentry.LSN][]int{},
		idem:        checkcore.IdempotencyIndex{Marker: make([]int64, len(ops)), ByMarker: map[int64]int{}},
		numberState: tablecheck.NewNumberState(),
		rowIDs:      tablecheck.NewRowIDState(),
		matchedLSN:  map[int]logentry.LSN{},
		multiShard:  shardOf != nil, shardOf: shardOf, streams: streamcheck.NewChecker(), consumers: consumercheck.NewChecker(), fences: fencecheck.NewChecker(), schedules: schedulecheck.NewChecker(), consumes: consumes,
		boundSteps: map[logentry.LSN][]history.Step{}, nowOrigins: map[logentry.LSN][]history.Value{},
		shared:            sharedcheck.NewTracker(),
		matchedSharedSnap: map[int]sharedSnap{},
	}
	c.findings.EnsureScenes(SceneManagerAndReports, SceneEqualNumbers, SceneInteractiveSameSnapshotPagination, ScenePageStoppedWithNoRow)
	if err := c.readRequests(); err != nil {
		return nil, err
	}
	if err := c.countRecordCommits(commits); err != nil {
		return nil, err
	}
	c.readSettlements(consumes)
	if c.usesOutbox() {
		c.outbox = outboxcheck.NewChecker(nil, 0)
	}
	// Pass 1: the markers of the commits, and the send of each key that made
	// each commit, from the history and the commits alone.
	decoded, err := c.attribute(commits)
	if err != nil {
		return nil, err
	}
	// Pass 2: the state of the commits, with the reads of the SHARED tables
	// of each commit after the start of the send that made it.
	for _, d := range decoded {
		if err := c.apply(d); err != nil {
			return nil, err
		}
	}
	c.purgesIdx = checkcore.NewPurgeIndex(c.historyIndex())
	if c.shared.HasLinearized() {
		var committed []logentry.LSN
		for _, lsn := range c.lsns {
			if _, ok := c.commitOp[lsn]; ok && !c.skipSerial[lsn] {
				committed = append(committed, lsn)
			}
		}
		if _, ok := c.reorderSharedCommits(committed); !ok {
			c.add("TX-3", "%v", ErrSharedOrderCycle)
		}
	}
	// Pass 3: the reads, the pages, the Streams, the Consumers, the
	// Schedules, and the plan of the serial run.
	c.buildTokenBounds()
	c.checkEntryReads()
	c.checkOutcomes()
	c.checkForced()
	c.checkReadOnly()
	c.checkAsserts()
	c.checkStepResults()
	if err := c.checkDryRuns(); err != nil {
		return nil, err
	}
	c.checkKeys(c.done())
	if err := c.checkReads(); err != nil {
		return nil, err
	}
	c.checkPageChains()
	if err := c.checkSingleSnapshotPagination(); err != nil {
		return nil, err
	}
	c.checkOrders()
	if err := c.checkErrors(); err != nil {
		return nil, err
	}
	c.checkTenantReads()
	c.checkAutoIncrementReads()
	c.checkFences()
	c.checkSharedIsolation()
	c.checkPurgedReads()
	c.checkIDs()
	if err := c.checkStreamReads(); err != nil {
		return nil, err
	}
	c.checkAlterEventReads()
	c.checkEventStraddles()
	if err := c.checkEmitResults(); err != nil {
		return nil, err
	}
	if err := c.countScheduledScenes(); err != nil {
		return nil, err
	}
	if c.outbox != nil {
		c.finishOutbox()
	}
	c.checkConsumerEnds()
	c.checkScheduleEnds()
	c.checkConsumerReads()
	c.countConsumerScenes()
	c.countTenantTypeScenes()
	return c, nil
}

// TxChecker holds what CheckTransactions has read so far.
type TxChecker struct {
	ops   []history.Op
	model *txModel
	// statements holds the parsed statements of the request of each
	// operation, and parsed holds the original *syntax.Parsed records (with
	// ParamNames and unresolved dynamic SQL).
	statements [][]syntax.Statement
	parsed     [][]*syntax.Parsed
	// refused holds the operations with a statement that the server
	// refuses before it runs for the parameters of the request
	// (sqlmodel.Resolve), or by the rules of staticRefusal.
	// staticRefused holds why the rules of staticRefusal refuse each of the
	// latter.
	refused       map[int]bool
	staticRefused map[int]refusal
	// marker and byMarker live in idem (checkcore.IdempotencyIndex).
	// committed holds the LSNs of the commits of the marker of each
	// operation, and commitOp the operation of each commit with a marker.
	committed     map[int][]logentry.LSN
	commitOp      map[logentry.LSN]int
	multiAssigned map[logentry.LSN]bool
	skipSerial    map[logentry.LSN]bool
	entryReads    []entryReadCheck
	entryPages    []entryPageCheck
	tokenBounds   map[string]pageBoundary
	matchedLSN    map[int]logentry.LSN
	// sendsOf holds the sends that can have made each commit of a key that
	// committed more than once, when the history does not tell which send
	// made which commit (assignMultiCommitOps).
	sendsOf map[logentry.LSN][]int
	// lsns are the LSNs of the commits, in order, and leaderTime holds the
	// leader time of each.
	lsns       []logentry.LSN
	leaderTime map[logentry.LSN]time.Time
	// genRows holds the rows of genTable that each committed entry writes,
	// in the order of their numbers.
	genRows map[logentry.LSN][]genRow
	// hist holds the cached HistoryIndex view populated by historyIndex.
	hist checkcore.HistoryIndex
	// idem holds the idempotency key grouping and marker maps.
	idem checkcore.IdempotencyIndex
	// purgesIdx caches the committed PURGE TENANT index built after Pass 2.
	purgesIdx *checkcore.PurgeIndex
	// numbers holds the numbers of the counters of the AUTO_INCREMENT
	// columns that each committed entry of a batch gave (recordNumbers), and
	// numberState tracks committed AUTO_INCREMENT counter values and numbers.
	numbers     map[logentry.LSN]map[string][]history.Value
	numberState tablecheck.NumberState
	// rowIDs tracks committed highest_row_id values and allocated row IDs.
	rowIDs tablecheck.RowIDState
	// findings collects violations and scene counts across all checks.
	findings   checkcore.Findings
	multiShard bool
	shardOf    map[logentry.LSN]ids.ShardID
	// streams holds what the checks of the Streams read (streamcheck),
	// and consumers what the checks of the Consumers read, with the record
	// of the Consumers consumes (consumercheck).
	streams   streamcheck.Checker
	consumers consumercheck.Checker
	consumes  []history.ConsumeRecord
	// fences holds what the checks of the fences of the tenants read
	// (fencecheck).
	fences fencecheck.Checker
	// schedules holds what the checks of the Schedules read
	// (schedulecheck).
	schedules schedulecheck.Checker
	// outbox holds the checks of the outbox, or nil for a run whose history
	// holds no request of the outbox (usesOutbox).
	outbox *outboxcheck.Checker
	// boundSteps holds the statements, with the names before the renames
	// after its start put in place, of each commit of a transaction that
	// ran across RENAME TO or RENAME COLUMN, and nowOrigins the values of
	// the rows from before each column that the ALTER TABLE statements of a
	// commit added with the DEFAULT NOW(), in their order (alterexec.go).
	boundSteps map[logentry.LSN][]history.Step
	nowOrigins map[logentry.LSN][]history.Value
	// shared owns cross-shard SHARED linearizability tracking state.
	shared            sharedcheck.Tracker
	matchedSharedSnap map[int]sharedSnap
}

func (c *TxChecker) add(invariant, format string, args ...any) {
	c.findings.AddViolation(invariant, format, args...)
}

// readRequests parses the statements of each request, and finds the marker
// of each batch.
func (c *TxChecker) readRequests() error {
	c.statements = make([][]syntax.Statement, len(c.ops))
	c.parsed = make([][]*syntax.Parsed, len(c.ops))
	c.refused, c.staticRefused = map[int]bool{}, map[int]refusal{}
	c.commitOp = map[logentry.LSN]int{}
	for i, op := range c.ops {
		if op.Request == nil {
			return fmt.Errorf("operation %d sent no request to a server", op.ID)
		}
		steps := op.Request.Steps()
		base := checkcore.StepScopeBase(op.Request, len(steps))
		for j, s := range steps {
			p, perr := syntax.Parse(s.SQL)
			if perr != nil {
				return fmt.Errorf("statement %d of operation %d does not parse: %w", j, op.ID, perr)
			}
			if !workload.StepParamsMatch(p, len(s.Params)) {
				return fmt.Errorf("statement %d of operation %d has the parameters %v, and the request gives %d values", j, op.ID, p.ParamNames, len(s.Params))
			}
			c.parsed[i] = append(c.parsed[i], p)
			var stmt syntax.Statement
			if len(s.StepParams) > 0 {
				if op.Request.Method() == history.MethodQuery || (op.Request.Method() == history.MethodTransaction && j < base) {
					c.checkRefused(i, op, j, &sqlmodel.Refusal{Reason: reasons.InvalidRequest, Msg: "step_params is only allowed in ExecuteTx and CommitTx.steps"})
				} else if verr := sqlmodel.ValidateStepParams(p, s.Params, s.StepParams, j-base); verr != nil {
					if _, refused := errors.AsType[*sqlmodel.Refusal](verr); refused {
						c.checkRefused(i, op, j, verr)
					} else {
						return fmt.Errorf("statement %d of operation %d: %w", j, op.ID, verr)
					}
				}
				// Never call sqlmodel.Resolve eagerly when step_params is set,
				// because reference holes hold OmittedValue until prior steps run.
				stmt = p.Statement
			} else {
				var err error
				stmt, err = sqlmodel.Resolve(p.Statement, s.Params)
				if _, refused := errors.AsType[*sqlmodel.Refusal](err); refused {
					c.checkRefused(i, op, j, err)
					stmt = p.Statement
				} else if err != nil {
					return fmt.Errorf("statement %d of operation %d: %w", j, op.ID, err)
				}
			}
			c.statements[i] = append(c.statements[i], stmt)
			m, ok, err := markerOf(stmt, s.Params)
			if err != nil {
				return fmt.Errorf("statement %d of operation %d: %w", j, op.ID, err)
			}
			if !ok {
				continue
			}
			if c.idem.Marker[i] != 0 {
				return fmt.Errorf("operation %d inserts two markers", op.ID)
			}
			c.idem.Marker[i] = m
			if op.Request.Key().IsSome() {
				// The sends of a key share the marker (groupKeys).
				continue
			}
			if prev, dup := c.idem.ByMarker[m]; dup {
				return fmt.Errorf("operations %d and %d have the same marker %d", c.ops[prev].ID, op.ID, m)
			}
			c.idem.ByMarker[m] = i
		}
		if c.idem.Marker[i] == 0 && !op.Request.Tenant.IsSome() {
			if key, hasKey := op.Request.Key().Get(); hasKey {
				if m, ok := workload.ParseDDLMarker(key); ok {
					c.idem.Marker[i] = m
				}
			}
		}
		if op.Request.Method() == history.MethodQuery && c.idem.Marker[i] != 0 {
			return fmt.Errorf("operation %d is a Query with a marker", op.ID)
		}
		if op.Code == workload.CodeInternal {
			c.add("", "operation %d got an error with the code INTERNAL: %s", op.ID, op.Error)
		}
	}
	scopes := tableScopes(c.statements)
	for i, op := range c.ops {
		if why, inv := staticRefusal(op.Request, c.statements[i], scopes); why != "" && !c.refused[i] {
			c.checkStaticRefused(i, op, why, inv)
		}
	}
	return c.groupKeys()
}

// checkStaticRefused checks operation op, which the server refuses with
// INVALID_REQUEST before its statements run, as why says (staticRefusal).
// The checks of the reads and of the entries do not run its statements. A
// success is a violation of the invariant inv. A failure with another
// reason is not, as the rules do not say which error wins when a statement
// before it fails. apply reports a commit.
func (c *TxChecker) checkStaticRefused(i int, op history.Op, why, inv string) {
	c.refused[i] = true
	c.staticRefused[i] = refusal{why: why, inv: inv}
	if op.Outcome != history.OK || Replayed(op) {
		return
	}
	c.add(inv, "operation %d succeeded, and the server refuses it with INVALID_REQUEST: %s", op.ID, why)
}

// checkRefused checks operation op, whose statement j the server refuses
// before it runs for the parameters of its request, as err says: an
// OPTIONAL part with some of its control parameters, or a label of ORDER BY
// SWITCH that no branch has. The operation fails with the reason of err. A
// success is a violation of TX-3, as no run of the statement gives a
// result. A failure with the other reason of a refusal, or with the reason
// of an error of a run of a statement, is a violation of TX-4. An error
// that comes before the server reads the statement, as of a leader, is not.
func (c *TxChecker) checkRefused(i int, op history.Op, j int, err error) {
	c.refused[i] = true
	if op.Response != nil && op.Response.Replayed {
		return
	}
	var want string
	if r, ok := errors.AsType[*sqlmodel.Refusal](err); ok {
		want = r.Reason.Reason()
	}
	switch {
	case op.Outcome == history.OK:
		c.add("TX-3", "operation %d succeeded, and %v in its statement %d", op.ID, err, j)
	case op.Outcome == history.Fail && op.Reason != want && (op.Reason == reasons.InvalidRequest.Reason() || sqlmodel.FailureOf(op.Reason) != 0):
		c.add("TX-4", "operation %d failed with %q, and %v in its statement %d", op.ID, describeError(op), err, j)
	case op.Outcome == history.Fail && op.Reason == want && opUsesStepOrDynamic(op):
		wantStep := checkcore.ExpectedStepIndex(op.Request, j)
		switch {
		case op.ErrorMatchedCount.IsSome() || op.ErrorChangedCount.IsSome():
			c.add("TX-3", "operation %d failed with %s and unexpectedly carried count metadata (matchedCount=%v, changedCount=%v)", op.ID, op.Reason, op.ErrorMatchedCount, op.ErrorChangedCount)
		case op.ErrorStepIndex != wantStep:
			c.add("TX-3", "operation %d failed with %s at stepIndex=%v, want %v", op.ID, op.Reason, op.ErrorStepIndex, wantStep)
		}
	}
}

// refusal is why the server refuses a request by a rule of staticRefusal,
// and the invariant that a success of the request breaks.
type refusal struct {
	why, inv string
}

// checkForced checks the Transactions of the kinds of Request.Forced whose
// batch committed while they ran (forcedRunOf). One of
// ForcedOptionalOmitted commits: a TX_CONFLICT says that the server read an
// index or recorded a read for an OPTIONAL term that the request left out.
// One of ForcedOptionalActive fails with TX_CONFLICT: a commit is a
// violation of TX-3, as its read in the commit order has the row that the
// batch changed. One of ForcedGlobalBeforeRead or ForcedGlobalBetweenRead,
// whose batch writes only a GLOBAL table, which a transaction with a tenant
// cannot read, commits: a TX_CONFLICT says that the server took a write of
// a GLOBAL table for a write of the SHARED tables that the Transaction
// reads. Only another request in the time of the Transaction can make it
// conflict (sharedConflictCause).
func (c *TxChecker) checkForced() {
	for i, op := range c.ops {
		end, ok := forcedRunOf(c.ops, i)
		txBody, isTx := op.Request.Transaction()
		forced := ""
		if isTx {
			forced, _ = txBody.Forced.Get()
		}
		opTn, _ := op.Request.Tenant.Get()
		switch {
		case !ok:
		case (forced == workload.ForcedGlobalBeforeRead || forced == workload.ForcedGlobalBetweenRead) && end == reasons.TxConflict.Reason() && !c.sharedConflictCause(i):
			c.add("TX-3", "operation %d, a Transaction with the tenant %s whose client sent a batch without a tenant that wrote only a GLOBAL table (%s), failed with TX_CONFLICT, and no other request in its time changed a definition, wrote %s, or wrote its tenant", op.ID, opTn, forced, workload.KtShx)
		case forced == workload.ForcedOptionalOmitted && end == reasons.TxConflict.Reason():
			c.add("TX-3", "operation %d, a Transaction whose OPTIONAL term on an indexed column the request left out, failed with TX_CONFLICT after a batch changed that column of a row outside its range: the term records no read", op.ID)
		case forced == workload.ForcedOptionalActive && end == committed:
			c.add("TX-3", "operation %d, a Transaction that read the rows of an OPTIONAL term that the request gave, committed after a batch gave a row the value of the term", op.ID)
		}
	}
}

// sharedConflictCause reports whether a request other than operation i, a
// Transaction of Request.Forced, and its batch can make it conflict: a
// request in the time of the Transaction that changes a definition, that
// writes ktShx, which the Transaction reads, or that has its tenant. A
// PAUSE or a RESUME of the controller of the pauses (test/harness/consumercontrol.go)
// that can have run in that time changes a definition too: Control commits
// the catalog and catches the Data Shards up.
func (c *TxChecker) sharedConflictCause(i int) bool {
	tx := c.ops[i]
	if slices.ContainsFunc(c.consumes, func(rc history.ConsumeRecord) bool {
		return rc.Kind == history.ConsumeControl && rc.Control != nil && rc.Control.Outcome != history.Fail && (tx.Ended < 0 || rc.Control.Invoked < tx.Ended) && rc.At > tx.Invoked
	}) {
		return true
	}
	for j, op := range c.ops {
		if j == i || op.Request == nil || op.Invoked >= tx.Ended || (op.Ended >= 0 && op.Ended <= tx.Invoked) {
			continue
		}
		if op.Worker == tx.Worker && !op.Request.Tenant.IsSome() {
			// The batch of the Transaction, which writes ktGlob.
			continue
		}
		if op.Request.Tenant == tx.Request.Tenant {
			return true
		}
		for _, s := range c.statements[j] {
			if s.Kind().Class().Sends(statements.RpcExecuteCatalogTx) {
				return true
			}
			if name, _ := writtenTable(s); name == workload.KtShx {
				return true
			}
		}
	}
	return false
}

// checkAsserts checks the asserts of the statements of the requests that
// succeeded: the count of the result of each statement with an assert
// passes it. A commit of a statement whose count does not pass is a
// violation of TX-3, as its run fails with ASSERTION_FAILED.
func (c *TxChecker) checkAsserts() {
	for i, op := range c.ops {
		if op.Outcome != history.OK || op.Response == nil || op.Response.Replayed {
			continue
		}
		steps := op.Request.Steps()
		base := checkcore.StepScopeBase(op.Request, len(steps))
		for j, st := range steps {
			a, ok := st.Assert.Get()
			if !ok || j >= len(op.Response.Results) {
				continue
			}
			var p *syntax.Parsed
			if i < len(c.parsed) && j < len(c.parsed[i]) {
				p = c.parsed[i][j]
			} else {
				var perr *syntax.Error
				p, perr = syntax.Parse(st.SQL)
				if perr != nil {
					if mb, hasM := a.Matched.Get(); hasM && isFixedBound(mb) {
						n := mb.Match(history.BoundTargetCases[uint64]{
							Count:    func(t history.CountTarget) uint64 { return t.N },
							Param:    func(history.ParamTarget) uint64 { return 0 },
							ParamLen: func(history.ParamLenTarget) uint64 { return 0 },
						})
						if !history.BoundHolds(mb.Op, op.Response.Results[j].MatchedCount, n) {
							c.add("TX-3", "operation %d succeeded, and its statement %d has matched_count %d, which does not pass its assert %s %d", op.ID, j, op.Response.Results[j].MatchedCount, mb.Op, n)
						}
					}
					if cb, hasC := a.Changed.Get(); hasC && isFixedBound(cb) {
						n := cb.Match(history.BoundTargetCases[uint64]{
							Count:    func(t history.CountTarget) uint64 { return t.N },
							Param:    func(history.ParamTarget) uint64 { return 0 },
							ParamLen: func(history.ParamLenTarget) uint64 { return 0 },
						})
						if !history.BoundHolds(cb.Op, op.Response.Results[j].ChangedCount, n) {
							c.add("TX-3", "operation %d succeeded, and its statement %d has changed_count %d, which does not pass its assert %s %d", op.ID, j, op.Response.Results[j].ChangedCount, cb.Op, n)
						}
					}
					continue
				}
			}
			params := st.Params
			if len(st.StepParams) > 0 {
				var perr error
				params, perr = resolveParamsFromResponse(p, st, op.Response.Results, base)
				if perr != nil {
					c.add("TX-3", "operation %d succeeded, and its statement %d step_params could not resolve assert: %v", op.ID, j, perr)
					continue
				}
			}
			ra, err := sqlmodel.ResolveAssert(p, nil, a, params)
			if err != nil {
				c.add("TX-3", "operation %d succeeded, and its statement %d has an invalid assert: %v", op.ID, j, err)
				continue
			}
			r := op.Response.Results[j]
			hasM, hasC := syntax.CountAxes(p.Statement)
			var m, ch opt.Val[uint64]
			if hasM {
				m = opt.Some(r.MatchedCount)
			}
			if hasC {
				ch = opt.Some(r.ChangedCount)
			}
			if ref := ra.Check(m, ch); ref != nil {
				c.add("TX-3", "operation %d succeeded, and its statement %d %s", op.ID, j, ref.Msg)
			}
		}
	}
}

func resolveParamsFromResponse(p *syntax.Parsed, st history.Step, results []history.StepResult, base int) ([]history.Value, error) {
	out := slices.Clone(st.Params)
	for _, key := range slices.Sorted(maps.Keys(st.StepParams)) {
		slot, ok := sqlmodel.ParamIndex(key, len(out))
		if !ok {
			return nil, fmt.Errorf("parameter %q out of range", key)
		}
		ref := st.StepParams[key]
		srcIdx := base + int(ref.Step)
		if srcIdx < 0 || srcIdx >= len(results) {
			return nil, fmt.Errorf("step %d out of range", ref.Step)
		}
		sr := results[srcIdx]
		val, err := ref.Match(history.StepProjectionCases[func() (history.Value, error)]{
			SingleColumn: func(sp history.SingleColumn) func() (history.Value, error) {
				return func() (history.Value, error) {
					colIdx := slices.IndexFunc(sr.Columns, func(c history.Column) bool { return c.Name == sp.Name })
					if colIdx < 0 {
						return history.Value{}, fmt.Errorf("column %q not found in step %d", sp.Name, ref.Step)
					}
					if len(sr.Rows) != 1 || colIdx >= len(sr.Rows[0]) {
						return history.Value{}, fmt.Errorf("step %d returned %d rows, want 1", ref.Step, len(sr.Rows))
					}
					return sr.Rows[0][colIdx], nil
				}
			},
			RowSetColumns: func(rp history.RowSetColumns) func() (history.Value, error) {
				return func() (history.Value, error) {
					indices := make([]int, len(rp.Names))
					for pos, name := range rp.Names {
						idx := slices.IndexFunc(sr.Columns, func(c history.Column) bool { return c.Name == name })
						if idx < 0 {
							return history.Value{}, fmt.Errorf("column %q not found in step %d", name, ref.Step)
						}
						indices[pos] = idx
					}
					elems := make([]history.Value, len(sr.Rows))
					for rIdx, row := range sr.Rows {
						if len(indices) == 1 {
							elems[rIdx] = row[indices[0]]
						} else {
							fields := make([]history.Value, len(indices))
							for fIdx, colIdx := range indices {
								fields[fIdx] = row[colIdx]
							}
							elems[rIdx] = history.StructValue(fields...)
						}
					}
					return history.ArrayValue(elems...), nil
				}
			},
		})()
		if err != nil {
			return nil, err
		}
		out[slot] = val
	}
	return out, nil
}

// checkReadOnly checks the read_only batches: each reads one snapshot and
// records no read, so none fails with TX_CONFLICT. A read_only
// Transaction can fail with TX_CONFLICT after a change of a SHARED table or
// of the catalog, which the load makes, so the check leaves it out.
func (c *TxChecker) checkReadOnly() {
	for _, op := range c.ops {
		if op.Request.ReadOnly() && op.Request.Method() == history.MethodExecuteTx && op.Reason == reasons.TxConflict.Reason() {
			c.add("TX-3", "operation %d, a read_only batch, failed with TX_CONFLICT: it records no read", op.ID)
		}
	}
}

func markerOf(s syntax.Statement, params []history.Value) (int64, bool, error) {
	return checkcore.MarkerOf(s, params)
}

// apply checks the commit cm against the batch of its marker, and applies it
// to the model.
func (c *TxChecker) apply(d decodedCommit) error {
	cm, e, ch := d.commit, d.entry, d.ch
	if d.sync {
		// The entry that catches a Data Shard up with a version of the
		// catalog of Meta, which the checks of the catalog check
		// (CheckCatalogSync). Only the checks of the Schedules read it.
		return c.applySchedules(cm.LSN, -1, ch)
	}
	if rows := genRows(c.model, ch); len(rows) > 0 {
		c.genRows[cm.LSN] = rows
	}
	for _, v := range entryRowViolations(cm.LSN, ch) {
		c.findings.AddRawViolation(v)
	}
	for _, key := range ch.orphans {
		id, err := RowTable(key)
		if err != nil {
			return fmt.Errorf("the committed entry at LSN %d: %w", cm.LSN, err)
		}
		c.findings.AddRawViolation(stateViolation("the committed entry at LSN %d writes the row %x of the table %d, which has no descriptor", cm.LSN, key, id))
	}
	var numbers map[string][]history.Value
	markers := d.markers
	if len(markers) == 1 {
		var err error
		if numbers, err = recordNumbers(c.model, ch); err != nil {
			return fmt.Errorf("the committed entry at LSN %d: %w", cm.LSN, err)
		}
		if len(numbers) > 0 {
			c.numbers[cm.LSN] = numbers
		}
	}
	c.checkNumbers(cm.LSN, numbers, ch)
	c.checkRowIDs(cm.LSN, ch)
	// batch is the operation of the batch of the entry, or -1.
	batch := -1
	switch {
	case len(markers) > 1:
		c.add("TX-2", "the committed entry at LSN %d has the markers %v of %d batches, and the entry of a transaction has one", cm.LSN, markers, len(markers))
	case len(markers) == 1:
		i, ok := c.idem.ByMarker[markers[0]]
		if !ok {
			c.add("TX-2", "the committed entry at LSN %d has the marker %d, which no request of the history inserts", cm.LSN, markers[0])
			break
		}
		batch = i
		if c.multiShard {
			switch sid := c.shardOf[cm.LSN]; sid {
			case shardmap.MetaID:
				if slices.ContainsFunc(e.Mutations, logentry.ChangesCatalog) {
					c.shared.RecordMetaCommit(cm.LSN, c.extractMetaScope(ch))
				}
			case shardmap.GlobalID:
				c.shared.RecordShard0Commit(cm.LSN, c.extractCommitScope(i, c.statements[i], ch))
			default:
				if sid != "" {
					c.shared.AdvanceShardMaxShared(sid, c.lowerShard0By(c.committerStart(cm.LSN, i)))
					c.shared.RecordCommitScope(cm.LSN, c.extractCommitScope(i, c.statements[i], ch))
				}
			}
		}
		key, _ := c.ops[i].Request.Key().Get()
		_, isDDL := workload.ParseDDLMarker(key)
		if r, refused := c.staticRefused[i]; refused {
			c.add(r.inv, "the committed entry at LSN %d is of operation %d, which the server refuses with INVALID_REQUEST: %s", cm.LSN, c.ops[i].ID, r.why)
		} else if isDDL && ch.noDataOrCatalogEffects() && canBeNoOpDDL(c.statements[i]) {
			// A conditional DDL batch that finds its precondition already met writes
			// only its idempotency record with no read conflict checks, so it
			// linearizes at its snapshot rather than its commit LSN.
			c.skipSerial[cm.LSN] = true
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
		c.checkTenantWrites(cm.LSN, i, ch)
		if err := c.checkRecords(cm.LSN, i, ch); err != nil {
			return err
		}
	default:
		if names := ch.tableEffects(); len(names) > 0 {
			c.add("TX-2", "the committed entry at LSN %d has no marker, and changes the tables %v, which only a batch changes", cm.LSN, names)
		}
		if err := c.checkRecords(cm.LSN, -1, ch); err != nil {
			return err
		}
	}
	if err := c.applyEvents(cm.LSN, batch, ch); err != nil {
		return err
	}
	c.beginFences(ch)
	if err := c.applyConsumers(cm.LSN, batch, ch); err != nil {
		return err
	}
	if err := c.applySchedules(cm.LSN, batch, ch); err != nil {
		return err
	}
	c.applyFences(cm.LSN, batch, ch)
	if c.outbox != nil {
		if err := c.applyOutbox(cm.LSN, batch, ch); err != nil {
			return fmt.Errorf("the committed entry at LSN %d: %w", cm.LSN, err)
		}
	}
	if err := c.model.apply(cm.LSN, ch); err != nil {
		return err
	}
	if len(numbers) > 0 && equalNumbers(c.model, numbers) {
		c.findings.RecordScene(SceneEqualNumbers, 1)
	}
	return nil
}

// checkOutcomes checks the commits of the marker of each batch against its
// outcome. The commit of the marker of a key belongs to one of its sends, so
// a send of a key that failed can have its marker committed by another.
func (c *TxChecker) checkOutcomes() {
	reported := map[int]bool{}
	for i, op := range c.ops {
		if c.idem.Marker[i] == 0 {
			continue
		}
		at, g := c.committed[i], c.idem.Group[i]
		switch {
		case len(at) > 1 && g >= 0:
			if !reported[g] && c.committedWithoutReset(c.idem.Groups[g], at) {
				opKey, _ := op.Request.Key().Get()
				opTn, _ := op.Request.Tenant.Get()
				c.add("TX-6", "the marker %d of the key %q of the tenant %q is committed %d times, at the LSNs %v", c.idem.Marker[i], opKey, opTn, len(at), at)
			}
			reported[g] = true
		case len(at) > 1:
			c.add("TX-2", "the marker %d of operation %d is committed %d times, at the LSNs %v", c.idem.Marker[i], op.ID, len(at), at)
		case op.Outcome == history.Fail && len(at) > 0 && (g < 0 || !c.canCommit(g)):
			c.add("TX-2", "operation %d failed with %s, and its marker %d is committed at LSN %d", op.ID, describeError(op), c.idem.Marker[i], at[0])
		case op.Outcome == history.OK && len(at) == 0 && Replayed(op):
			opKey, _ := op.Request.Key().Get()
			c.add("TX-6", "operation %d got the first response of its key %q replayed, and its marker %d is not committed", op.ID, opKey, c.idem.Marker[i])
		case op.Outcome == history.OK && len(at) == 0:
			c.add("TX-1", "operation %d succeeded, and its marker %d is not committed", op.ID, c.idem.Marker[i])
		}
	}
}

type entryReadCheck = checkcore.EntryReadCheck

func modelCount(res *sqlmodel.Result, rows *sqlmodel.RowOutcomes) (opt.Val[uint64], opt.Val[uint64], bool) {
	return checkcore.ModelCount(res, rows)
}

type entryPageCheck = checkcore.EntryPageCheck

func (c *TxChecker) committedWithoutReset(kg keyGroup, at []logentry.LSN) bool {
	if len(at) <= 1 {
		return false
	}
	for k := range len(at) - 1 {
		if kg.Tenant != "" {
			if purged := c.purgeAfter(kg.Tenant, at[k]); purged > 0 && purged < at[k+1] {
				continue
			}
		}
		if kg.TTL > 0 && !c.leaderTime[at[k+1]].Before(c.leaderTime[at[k]].Add(kg.TTL)) {
			continue
		}
		return true
	}
	return false
}

// canBeNoOpDDL reports whether every statement in stmts is conditional DDL
// (IF NOT EXISTS / IF EXISTS) that legitimately writes nothing when already met.
func canBeNoOpDDL(stmts []syntax.Statement) bool {
	if len(stmts) == 0 {
		return false
	}
	for _, s := range stmts {
		switch s := s.(type) {
		case *syntax.CreateTable:
			if !s.IfNotExists {
				return false
			}
		case *syntax.DropTable:
			if !s.IfExists {
				return false
			}
		case *syntax.CreateType:
			if !s.IfNotExists {
				return false
			}
		case *syntax.DropType:
			if !s.IfExists {
				return false
			}
		case *syntax.CreateStream:
			if !s.IfNotExists {
				return false
			}
		case *syntax.DropStream:
			if !s.IfExists {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// noDataOrCatalogEffects reports whether ch made no catalog or data mutations
// (at most idempotency record writes).
func (ch *entryChanges) noDataOrCatalogEffects() bool {
	return len(ch.names) == 0 && len(ch.tables) == 0 && len(ch.types) == 0 && len(ch.typeNames) == 0 && !ch.counter && !ch.system &&
		len(ch.puts) == 0 && len(ch.orphans) == 0 && len(ch.deletes) == 0 &&
		len(ch.ranges) == 0 && len(ch.entries) == 0 &&
		len(ch.counters) == 0 && len(ch.rowIDCounters) == 0 && len(ch.other) == 0 &&
		len(ch.streams) == 0 && len(ch.streamNames) == 0 && len(ch.queues) == 0 && len(ch.events) == 0 && len(ch.fences) == 0 &&
		len(ch.outbox) == 0
}

// assignMultiCommitOps matches each committed LSN of a key group that committed
// multiple times across PURGE TENANT calls or TTL expiries to the send in the
// group whose execution window bounds that commit. When two matches give a
// commit other sends, the history does not tell which send made it, and
// sendsOf keeps the sends that can have made each commit of the group, so
// that the serial run finds the match from the results.
func (c *TxChecker) assignMultiCommitOps() {
	for _, kg := range c.idem.Groups {
		at := c.committed[kg.Ops[0]]
		if len(at) <= 1 || c.committedWithoutReset(kg, at) {
			continue
		}
		var eligible []int
		reqOK := map[int]bool{}
		for _, i := range kg.Ops {
			op := c.ops[i]
			if Replayed(op) || !c.sentMarker(i) || (op.Outcome != history.OK && op.Outcome != history.Unknown) {
				continue
			}
			eligible = append(eligible, i)
			if op.Outcome == history.OK {
				reqOK[i] = true
			}
		}
		candidates := make([][]int, len(at))
		for k, lsn := range at {
			for _, i := range eligible {
				op := c.ops[i]
				if k == 0 && c.hasReplayBefore(kg, op.Invoked) {
					continue
				}
				var before, after logentry.LSN
				for d, dop := range c.ops {
					if len(c.committed[d]) != 1 || Replayed(dop) {
						continue
					}
					if g := c.idem.Group[d]; g >= 0 && c.executor(g) != d {
						continue
					} else if g < 0 && dop.Outcome != history.OK {
						continue
					}
					dlsn := c.committed[d][0]
					if c.multiShard && c.shardOf[dlsn] != c.shardOf[lsn] {
						continue
					}
					if dop.Outcome == history.OK && dop.Ended >= 0 && dop.Ended < op.Invoked && dlsn > before {
						before = dlsn
					}
					if op.Outcome == history.OK && op.Ended >= 0 && dop.Invoked > op.Ended && (after == 0 || dlsn < after) {
						after = dlsn
					}
				}
				if lsn > before && (after == 0 || lsn < after) {
					candidates[k] = append(candidates[k], i)
				}
			}
		}
		if len(at) <= 8 {
			if agreed, ok := matchSends(c.ops, candidates, reqOK, nil); ok {
				for k, opIdx := range agreed {
					if opIdx >= 0 {
						c.commitOp[at[k]] = opIdx
						c.multiAssigned[at[k]] = true
					}
				}
				if slices.Contains(agreed, -1) {
					for k, lsn := range at {
						c.sendsOf[lsn] = candidates[k]
					}
				}
				continue
			}
		}
		c.assignMultiCommitGreedy(at, candidates)
	}
}

func (c *TxChecker) hasReplayBefore(kg keyGroup, invoked int) bool {
	for _, r := range kg.Ops {
		rop := c.ops[r]
		if Replayed(rop) && rop.Ended >= 0 && rop.Ended < invoked {
			return true
		}
	}
	return false
}

// matchSends matches each commit k of a key, in the commit order, to one of
// the sends candidates[k] of the key that can have made it. A match uses
// each send at most once, and each send in reqOK once. When a send that
// succeeded ended before another send started, a match gives the first send
// the earlier commit. fits, when it is not nil, says whether send i can have
// made commit k. matchSends returns, for each commit, the send that every
// match it finds gives the commit, or -1 when two matches give it other
// sends, and whether it finds a match. It looks for at most 64 matches.
func matchSends(ops []history.Op, candidates [][]int, reqOK map[int]bool, fits func(k, i int) bool) ([]int, bool) {
	const maxSolutions = 64
	used := map[int]bool{}
	cur := make([]int, len(candidates))
	agreed := make([]int, len(candidates))
	for k := range agreed {
		agreed[k] = -1
	}
	solutions := 0
	var search func(k, okUsed int)
	search = func(k, okUsed int) {
		if solutions >= maxSolutions {
			return
		}
		if k == len(candidates) {
			if okUsed != len(reqOK) {
				return
			}
			for j, opIdx := range cur {
				if solutions == 0 {
					agreed[j] = opIdx
				} else if agreed[j] != opIdx {
					agreed[j] = -1
				}
			}
			solutions++
			return
		}
		for _, i := range candidates[k] {
			if used[i] || fits != nil && !fits(k, i) {
				continue
			}
			ordered := true
			for prev := range k {
				if ops[i].Outcome == history.OK && ops[i].Ended >= 0 && ops[i].Ended < ops[cur[prev]].Invoked {
					ordered = false
					break
				}
			}
			if !ordered {
				continue
			}
			used[i] = true
			cur[k] = i
			addOK := 0
			if reqOK[i] {
				addOK = 1
			}
			search(k+1, okUsed+addOK)
			delete(used, i)
		}
	}
	search(0, 0)
	return agreed, solutions > 0
}

func (c *TxChecker) assignMultiCommitGreedy(at []logentry.LSN, candidates [][]int) {
	claimed := map[int]bool{}
	for k, lsn := range at {
		if m := candidates[k]; len(m) == 1 && !claimed[m[0]] {
			c.commitOp[lsn] = m[0]
			c.multiAssigned[lsn] = true
			claimed[m[0]] = true
		}
	}
	for k, lsn := range at {
		if c.multiAssigned[lsn] {
			continue
		}
		var rest []int
		for _, i := range candidates[k] {
			if !claimed[i] {
				rest = append(rest, i)
			}
		}
		if len(rest) == 0 {
			continue
		}
		picked := rest[0]
		for _, i := range rest {
			if c.ops[i].Outcome == history.OK {
				picked = i
				break
			}
		}
		c.commitOp[lsn] = picked
		c.multiAssigned[lsn] = true
		claimed[picked] = true
	}
}

func describeError(op history.Op) string { return checkcore.DescribeError(op) }

func results(op history.Op) []history.StepResult { return checkcore.Results(op) }

// commitResults returns the send that made the commit at lsn of the marker
// of operation op, and the results of its statements: those of op, or for a
// key, those of entryResults, or for a key that committed more than once,
// those of the send that assignMultiCommitOps gave the commit. It returns
// false when the history does not tell which send of such a key made the
// commit. It runs after assignMultiCommitOps.
func (c *TxChecker) commitResults(lsn logentry.LSN, op int) (int, []history.StepResult, bool) {
	switch {
	case c.idem.Group[op] < 0:
		return op, results(c.ops[op]), true
	case len(c.committed[op]) == 1:
		return op, c.entryResults(op), true
	case !c.multiAssigned[lsn]:
		return 0, nil, false
	}
	i := c.commitOp[lsn]
	return i, results(c.ops[i]), true
}

// checkEntryReads compares each recorded model read result from checkEntry
// against the client response of the operation matched to that commit.
func (c *TxChecker) checkEntryReads() {
	for _, rc := range c.entryReads {
		opIdx, got, ok := c.commitResults(rc.LSN, rc.Op)
		if !ok || rc.Step >= len(got) {
			continue
		}
		if why := entryReadDiff(c.ops[opIdx].Request.Method(), rc, got[rc.Step]); why != "" {
			c.add("TX-3", "the committed entry at LSN %d of the transaction of operation %d has its %s %d, %s", rc.LSN, c.ops[opIdx].ID, rc.What, rc.Step, why)
		}
	}
	stepBoundsByLSN := map[logentry.LSN]map[string]pageBoundary{}
	for _, pc := range c.entryPages {
		opIdx, got, ok := c.commitResults(pc.LSN, pc.Op)
		if !ok || pc.Step >= len(got) {
			continue
		}
		sb := stepBoundsByLSN[pc.LSN]
		if sb == nil {
			sb = map[string]pageBoundary{}
			stepBoundsByLSN[pc.LSN] = sb
		}
		var b *pageBoundary
		if pc.StepSpec.PageToken != "" {
			if tb, found := sb[pc.StepSpec.PageToken]; found {
				b = &tb
			} else if tb, found := c.tokenBounds[pc.StepSpec.PageToken]; found {
				b = &tb
			}
		}
		mismatch, err := matchPageResult(pc.PS, pc.StepSpec, got[pc.Step], c.ops[opIdx].Request.Method(), b, sb)
		if err != nil {
			c.add("TX-3", "the committed entry at LSN %d of the transaction of operation %d has paginated read %d that cannot be verified: %v", pc.LSN, c.ops[opIdx].ID, pc.Step, err)
			continue
		}
		if mismatch != "" {
			c.add("TX-3", "the committed entry at LSN %d of the transaction of operation %d has paginated read %d, which disagrees with the state before the entry: %s", pc.LSN, c.ops[opIdx].ID, pc.Step, mismatch)
		}
	}
}

func entryReadDiff(method string, rc entryReadCheck, got history.StepResult) string {
	return checkcore.EntryReadDiff(method, rc, got)
}

// checkEntry checks the entry at lsn with the changes ch against the
// statements of the batch of operation i, which run on the state before the
// entry. The entry has exactly the writes of the statements: a write that
// the entry lacks or has more is a violation of TX-2. A statement that fails
// on that state, and a write of another value, are violations of TX-3: the
// batch does not give the result of the run of the batches one at a time, in
// the commit order. checkEntry returns an error for a statement that the
// checks do not run.
//
// The statements run as the operation sent them on the latest Shard 0
// state, and then, for a commit on a Data Shard that reads a SHARED table,
// on each earlier candidate (sharedCommitCandidates). When none of those
// runs gives the entry, they run in the names of each snapshot before a
// rename after the start of the operation (renameSnapshots), on the latest
// Shard 0 state and on the candidates of the snapshot
// (renamedSharedCandidates). The candidates of the snapshots do not
// overlap, so the runs grow with the renames and the Shard 0 commits, and
// not with their product. The first run that gives the entry decides. A
// commit that runs so on a candidate keeps its own statements when it
// comes before the Meta commits after the snapshot (linearizesBefore).
func (c *TxChecker) checkEntry(lsn logentry.LSN, i int, ch *entryChanges) error {
	primary, err := c.checkEntryAs(lsn, i, ch, c.statements[i], c.ops[i].Request.Steps(), 0)
	if err != nil {
		return err
	}
	if primary.Clean() && c.entryReadsMatch(primary, i) {
		c.commitProbe(lsn, primary)
		return c.recordSharedSeen(lsn, c.statements[i], 0, c.sameResultsAt(lsn, i, ch, c.statements[i], c.ops[i].Request.Steps(), primary))
	}
	sid := ""
	if s := c.shardOf[lsn]; c.multiShard && s != "" && s != shardmap.MetaID && s != shardmap.GlobalID {
		sid = string(s)
	}
	if sid != "" && c.readsShared(c.statements[i]) {
		for _, s0 := range c.sharedCommitCandidates(ids.ShardID(sid), lsn) {
			cand, err := c.checkEntryAs(lsn, i, ch, c.statements[i], c.ops[i].Request.Steps(), s0)
			if err != nil {
				return err
			}
			if cand.Clean() && c.entryReadsMatch(cand, i) {
				c.commitProbe(lsn, cand)
				return c.recordSharedSeen(lsn, c.statements[i], s0, nil)
			}
		}
	}
	for _, at := range c.renameSnapshots(i, lsn) {
		steps, stmts, ok, err := c.renamedSteps(i, at)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		cand, err := c.checkEntryAs(lsn, i, ch, stmts, steps, 0)
		if err != nil {
			return err
		}
		if cand.Clean() && c.entryReadsMatch(cand, i) {
			c.commitProbe(lsn, cand)
			c.bindRenamed(lsn, i, ch, steps, stmts)
			return c.recordSharedSeen(lsn, stmts, 0, c.sameResultsAt(lsn, i, ch, stmts, steps, cand))
		}
		if sid == "" || !c.readsShared(stmts) {
			continue
		}
		for _, s0 := range c.renamedSharedCandidates(ids.ShardID(sid), lsn, at) {
			cand, err := c.checkEntryAs(lsn, i, ch, stmts, steps, s0)
			if err != nil {
				return err
			}
			if cand.Clean() && c.entryReadsMatch(cand, i) {
				c.commitProbe(lsn, cand)
				if c.linearizesBefore(lsn, i, ids.ShardID(sid), at) {
					c.shared.RecordBeforeMeta(lsn, at)
				} else {
					c.bindRenamed(lsn, i, ch, steps, stmts)
				}
				return c.recordSharedSeen(lsn, stmts, s0, nil)
			}
		}
	}
	c.commitProbe(lsn, primary)
	return nil
}

// bindRenamed keeps the statements stmts, whose steps are steps, with which
// the commit at lsn of operation i with the changes ch ran across a rename:
// the serial run sends them, and the scope of the commit is that of their
// names.
func (c *TxChecker) bindRenamed(lsn logentry.LSN, i int, ch *entryChanges, steps []history.Step, stmts []syntax.Statement) {
	c.boundSteps[lsn] = steps
	if c.shared.HasCommitScope(lsn) {
		c.shared.RecordCommitScope(lsn, c.extractCommitScope(i, stmts, ch))
	}
}

// sameResultsAt returns a function that reports whether the statements stmts
// of operation i, whose steps are steps, run on the state before the entry at
// lsn with the reads of SHARED tables on the Shard 0 state at a given LSN,
// give the changes ch of the entry and the read/page results in want. Probing
// leaves TxChecker unchanged.
func (c *TxChecker) sameResultsAt(lsn logentry.LSN, i int, ch *entryChanges, stmts []syntax.Statement, steps []history.Step, want ProbeOutcome) func(logentry.LSN) (bool, error) {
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

// committerStart returns the index in the history of the start of the send
// that made the commit at lsn of operation i, as the first pass attributed
// the sends to the commits (attribute): the send of the commit, when the
// match of the sends of its key to its commits gives one; the earliest of
// the sends that the match leaves for the commit, when it gives several;
// the send of its key that ran and committed, when its key commits once in
// the run and the history shows which send made that commit (executor); and
// otherwise the earliest send of its marker (started), any of which can
// have made it.
func (c *TxChecker) committerStart(lsn logentry.LSN, i int) int {
	if c.multiAssigned[lsn] {
		return c.ops[c.commitOp[lsn]].Invoked
	}
	if sends := c.sendsOf[lsn]; len(sends) > 0 {
		first := c.ops[sends[0]].Invoked
		for _, j := range sends[1:] {
			first = min(first, c.ops[j].Invoked)
		}
		return first
	}
	if g := c.idem.Group[i]; g >= 0 && c.idem.Groups[g].RecordCommits == 1 {
		if e := c.executor(g); e >= 0 {
			return c.ops[e].Invoked
		}
	}
	return c.started(i)
}

// decodedCommit is a commit as the first pass decodes it: the entry, its
// changes on the state before it, its markers, and whether it is an entry
// that catches a Data Shard up with a version of the catalog of Meta.
type decodedCommit struct {
	commit  history.Commit
	entry   logentry.Entry
	ch      *entryChanges
	markers []int64
	sync    bool
}

// attribute is the first pass of the checks of the transactions, which reads
// the history and the commits and builds no state that the checks compare:
// it decodes each commit on a model of its own, finds its marker, gives the
// commit to the operation of the marker and to each send of its key
// (committed), and then matches the sends of each key that committed more
// than once to its commits (assignMultiCommitOps). The second pass (apply)
// reads only what this pass finished: the floors of the reads of the SHARED
// tables of a commit start at the send that this pass gave it.
func (c *TxChecker) attribute(commits []history.Commit) ([]decodedCommit, error) {
	m := newTxModel()
	out := make([]decodedCommit, 0, len(commits))
	for _, cm := range commits {
		e, err := logentry.DecodeEntry(cm.LSN, cm.Data)
		if err != nil {
			return nil, fmt.Errorf("decode the committed entry at LSN %d: %w", cm.LSN, err)
		}
		c.lsns = append(c.lsns, cm.LSN)
		c.leaderTime[cm.LSN] = e.LeaderTime
		ch, err := m.decode(e)
		if err != nil {
			return nil, fmt.Errorf("the committed entry at LSN %d: %w", cm.LSN, err)
		}
		d := decodedCommit{commit: cm, entry: e, ch: ch, sync: e.CatalogVersion > 0 && c.shardOf[cm.LSN] != shardmap.MetaID}
		if !d.sync {
			d.markers = ch.markers(m)
			if len(d.markers) == 1 {
				if i, ok := c.idem.ByMarker[d.markers[0]]; ok {
					for _, j := range c.sends(i) {
						c.committed[j] = append(c.committed[j], cm.LSN)
					}
					c.commitOp[cm.LSN] = i
				}
			}
			if err := m.apply(cm.LSN, ch); err != nil {
				return nil, err
			}
		}
		out = append(out, d)
	}
	c.purgesIdx = checkcore.NewPurgeIndex(c.historyIndex())
	c.assignMultiCommitOps()
	return out, nil
}

// checkEntryAs is checkEntry with the statements stmts, whose steps are
// steps, in place of the statements of operation i. When sharedLSN is non-zero,
// reads of SHARED tables use their Shard 0 state at sharedLSN. It collects its
// findings in the returned ProbeOutcome without mutating TxChecker.
func (c *TxChecker) checkEntryAs(lsn logentry.LSN, i int, ch *entryChanges, stmts []syntax.Statement, steps []history.Step, sharedLSN logentry.LSN) (ProbeOutcome, error) {
	var out ProbeOutcome
	op := c.ops[i]
	add := func(invariant, format string, args ...any) {
		out.AddViolation(invariant, "the committed entry at LSN %d of the transaction of operation %d %s", lsn, op.ID, fmt.Sprintf(format, args...))
	}
	opTn, _ := op.Request.Tenant.Get()
	b := newBatchRun(c.model, ch, opTn)
	if sharedLSN != 0 {
		b.sharedTables = c.model.sharedAt(sharedLSN)
	}
	b.ids = &recorded{Rows: c.genRows[lsn], Calls: map[types.Kind]int{}}
	b.numbers, b.recorded = maps.Clone(c.numbers[lsn]), c.numbers[lsn]
	c.outcomeHooks(b, c.leaderTime[lsn], lsn)
	b.missingName = c.missingNameAt(b, lsn-1)
	prior := make([]sqlmodel.Result, len(stmts))
	origSteps := op.Request.Steps()
	for j, s := range stmts {
		var p *syntax.Parsed
		if len(steps[j].StepParams) > 0 || steps[j].Assert.IsSome() {
			if i < len(c.parsed) && j < len(c.parsed[i]) && j < len(origSteps) && steps[j].SQL == origSteps[j].SQL {
				p = c.parsed[i][j]
			}
		}
		stmt, params, ra, rerr := resolveOpStep(b.catalog(), op.Request, p, s, steps[j], j, prior)
		if rerr != nil {
			add("TX-3", "has its statement %d, which fails on the state before the entry: %v", j, rerr)
			return out, nil
		}
		if steps[j].PageSize > 0 {
			if q, ok := stmt.(*syntax.Query); ok {
				ps, err := b.readPaged(q, params)
				if sqlmodel.NotRun(err) {
					return out, fmt.Errorf("statement %d of operation %d: %w", j, op.ID, err)
				}
				if err != nil {
					add("TX-3", "has its paginated statement %d, which fails on the state before the entry: %v", j, err)
					return out, nil
				}
				out.AddPage(entryPageCheck{
					LSN: lsn, Op: i, Step: j, StepSpec: steps[j], PS: ps,
				})
				continue
			}
		}
		res, err := b.run(stmt, params)
		rows := b.takeOutcomes()
		last := b.takeLastResult()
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
			m, ch, hasCounts := modelCount(res, rows)
			if !hasCounts && last != nil {
				m, ch, hasCounts = last.MatchedCount, last.ChangedCount, true
			}
			if hasCounts {
				if ref := resolved.Check(m, ch); ref != nil {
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
			out.AddRead(entryReadCheck{
				LSN: lsn, Op: i, Step: j, What: what, Res: res, Rows: rows,
			})
		}
	}
	out.AddScene(SceneManagerAndReports, uint64(b.selfDeletes))
	for _, w := range b.wrong {
		add("TX-2", "%s", w)
	}
	if b.tx != nil {
		for _, w := range b.tx.Wrong() {
			add("TX-2", "%s", w)
		}
	}
	c.checkAlters(lsn, b, ch, add, out.AddNowOrigin)
	c.checkEventAlters(lsn, b, ch, add, out.AddNowOrigin)
	created := b.ddl.CreatedTables()
	createdTypes := b.ddl.CreatedTypes()
	altered := b.ddl.Altered()
	renamed := b.ddl.Renamed()
	createdStreams := b.ddl.CreatedStreams()
	createdQueues := b.ddl.CreatedQueues()
	droppedStreams := b.ddl.DroppedStreams()
	evBatch := b.ddl.Events()
	for name, id := range ch.names {
		if renamed[name] == id && id != 0 {
			continue
		}
		s, ok := created[name]
		if !ok {
			add("TX-2", "changes the name of the table %s, which no statement of the batch creates", name)
			continue
		}
		if err := sameDefinitionWith(s, b.ddl.CreatedAlters(name), ch.tables[id], b.resolveType); err != nil {
			add("TX-2", "creates the table %s with another definition than its statement: %v", name, err)
		}
	}
	for name, id := range ch.typeNames {
		s, ok := createdTypes[name]
		if !ok {
			add("TX-2", "changes the name of the nominal type %s, which no statement of the batch creates", name)
			continue
		}
		if err := sameNominalType(s, ch.types[id]); err != nil {
			add("TX-2", "creates the nominal type %s with another definition than its statement: %v", name, err)
		}
	}
	for id, nt := range ch.types {
		if slices.Contains(slices.Collect(maps.Values(ch.typeNames)), id) {
			continue
		}
		// Creating, altering, or dropping a table, a Stream, or a Queue that
		// references a nominal type updates that nominal type's Users list.
		if len(created) == 0 && len(altered) == 0 && len(b.keyDeletes) == 0 && len(createdStreams) == 0 && len(createdQueues) == 0 && len(droppedStreams) == 0 && len(evBatch.Created()) == 0 && len(evBatch.Altered()) == 0 {
			add("TX-2", "writes the descriptor of the nominal type %d, which no statement of the batch creates or updates", id)
			continue
		}
		if old := c.model.types[id]; old != nil && !sqlmodel.SameType(old.Base, nt.Base) {
			add("TX-2", "changes the base type of the nominal type %d from %s to %s", id, old.Base, nt.Base)
		}
	}
	c.checkEntryWrites(lsn, b, ch, add, out.AddScene)
	for id, t := range ch.tables {
		if _, isAltered := altered[id]; isAltered || slices.Contains(slices.Collect(maps.Values(ch.names)), id) {
			continue
		}
		if c.eventPeers(b, id, t, ch, add) {
			continue
		}
		// An ALTER TABLE that drops or adds a link writes the definition of the
		// target, which lists the links that name it.
		unlinked, added := b.ddl.UnlinkedIncoming(id, ch.tables), b.ddl.AddedIncoming(id, ch.tables, ch.names)
		if len(unlinked) > 0 || len(added) > 0 || b.ddl.RenamedPeer(c.model.tables[id]) {
			checkUnlinked(c.model.tables[id], t, unlinked, added, add)
			continue
		}
		// The create or drop of a table with a link writes the definition of
		// the target, which lists the links that name it.
		createdChild := slices.ContainsFunc(slices.Collect(maps.Values(ch.names)), func(child catalog.ObjectID) bool {
			ct := ch.tables[child]
			return ct != nil && slices.ContainsFunc(ct.Links, func(l catalog.Link) bool { return l.TargetTable == t.ID })
		})
		droppedChild := slices.ContainsFunc(slices.Collect(maps.Values(c.model.tables)), func(ct *catalog.Table) bool {
			return b.dropped(ct) && slices.ContainsFunc(ct.Links, func(l catalog.Link) bool { return l.TargetTable == t.ID })
		})
		// The same holds for a Stream or a Queue of the load with a link.
		createdChild = createdChild || c.eventsLinkTo(b, ch, t.ID)
		if !createdChild && !droppedChild {
			add("TX-2", "writes the descriptor of the object %d, which has no name of the entry", id)
		}
	}
	for name, id := range ch.streamNames {
		if IsAlterEventsName(name) {
			// checkEventAlters checks the objects of the changes.
			continue
		}
		if q, ok := createdQueues[name]; ok {
			if err := streamcheck.SameQueue(q, ch.queues[id]); err != nil {
				add("TX-2", "creates the Queue %s with another definition than its statement: %v", name, err)
			}
			continue
		}
		s, ok := createdStreams[name]
		if !ok {
			add("TX-2", "changes the name of the Stream %s, which no statement of the batch creates", name)
			continue
		}
		if err := streamcheck.SameStream(s, ch.streams[id]); err != nil {
			add("TX-2", "creates the Stream %s with another definition than its statement: %v", name, err)
		}
	}
	c.checkConsumerDefs(b, ch, add)
	createdSchedule, err := c.checkScheduleDefs(lsn, b, ch, stmts, add)
	if err != nil {
		return out, fmt.Errorf("operation %d: %w", op.ID, err)
	}
	for id, d := range ch.streams {
		if !slices.Contains(slices.Collect(maps.Values(ch.streamNames)), id) && !attachesConsumer(b, d) && !c.model.events.hist.Owns(id) {
			add("TX-2", "writes the descriptor of the Stream %d, which has no name of the entry", id)
		}
	}
	if ch.counter && !createdSchedule && len(created)+len(createdTypes)+len(createdStreams)+len(createdQueues)+len(b.createdConsumers)+len(evBatch.Created()) == 0 {
		add("TX-2", "writes the id_counter, and no statement of the batch creates a table, a type, or a Stream")
	}
	if ch.system {
		add("TX-2", "writes the catalog of a namespace, which no statement of the batch writes")
	}
	c.checkRowWrites(b, ch, add)
	for _, key := range ch.other {
		add("TX-2", "writes the key %x, which no statement of the batch writes", key)
	}
	ranges := map[rangeKey]bool{}
	for _, r := range ch.ranges {
		ranges[rangeKey{lower: string(r.Lower), upper: string(r.Upper)}] = true
	}
	want := map[rangeKey]bool{}
	for _, r := range b.ranges {
		k := rangeKey{lower: string(r.Lower), upper: string(r.Upper)}
		want[k] = true
		if !ranges[k] {
			add("TX-2", "does not delete the range [%x, %x) of its statements", r.Lower, r.Upper)
		}
	}
	for _, r := range ch.ranges {
		if !want[rangeKey{lower: string(r.Lower), upper: string(r.Upper)}] {
			add("TX-2", "deletes the range [%x, %x), which no statement of the batch deletes", r.Lower, r.Upper)
		}
	}
	return out, nil
}

// rangeKey is a range of keys as a key of a map.
type rangeKey struct{ lower, upper string }

// checkRowWrites checks the writes of the entry with the changes ch to the
// rows and to the catalog against the writes of the statements of its batch,
// which b ran: a write of the statements that the entry lacks, and a write
// of the entry that no statement makes, are violations of TX-2, and a row
// with other values is a violation of TX-3. add adds a violation about the
// entry.
func (c *TxChecker) checkRowWrites(b *batchRun, ch *entryChanges, add func(invariant, format string, args ...any)) {
	// The decoding of a key refuses each form but one of a value, so no two
	// keys of an entry hold one row.
	puts := map[rowRef]storedRow{}
	for key, r := range ch.stored {
		puts[rowRef{table: ch.rowTables[key].ID, key: r.key}] = r
	}
	deleted := map[rowRef]bool{}
	for _, ref := range ch.deletedRows {
		deleted[ref] = true
	}
	writes := b.writes()
	for _, ref := range sortedRefs(writes) {
		w := writes[ref]
		put, written := puts[ref]
		switch {
		case w.deleted && !deleted[ref]:
			add("TX-2", "does not delete %s of its statements", describeRow(ref))
		case !w.deleted && !written:
			add("TX-2", "does not write %s of its statements", describeRow(ref))
		case !w.deleted:
			if got, want := history.RowText(put.values), history.RowText(w.row); got != want {
				add("TX-3", "writes %s with the values %s, and its statements write %s on the state before the entry", describeRow(ref), got, want)
			}
		}
	}
	for _, ref := range sortedRefs(puts) {
		if w, ok := writes[ref]; !ok || w.deleted {
			add("TX-2", "writes %s, which no statement of the batch writes", describeRow(ref))
		}
	}
	for _, rawKey := range slices.Sorted(maps.Keys(b.expectedRowIDs)) {
		wantID := b.expectedRowIDs[rawKey]
		if put, ok := ch.stored[rawKey]; ok && put.rowID != wantID {
			add("TX-2", "changes row_id of %s on UPDATE from %d to %d", describeRow(rowRef{table: ch.rowTables[rawKey].ID, key: put.key}), wantID, put.rowID)
		}
	}
	for _, ref := range sortedRefs(deleted) {
		if w, ok := writes[ref]; !ok || !w.deleted {
			add("TX-2", "deletes %s, which no statement of the batch deletes", describeRow(ref))
		}
	}
	deletedKeys := map[string]bool{}
	for _, key := range ch.deletes {
		if _, row := ch.deletedRows[string(key)]; row {
			continue
		}
		deletedKeys[string(key)] = true
		if !b.keyDeletes[string(key)] {
			add("TX-2", "deletes the key %x, which no statement of the batch deletes", key)
		}
	}
	for _, key := range slices.Sorted(maps.Keys(b.keyDeletes)) {
		if !deletedKeys[key] {
			add("TX-2", "does not delete the key %x of its statements", key)
		}
	}
}

// sortedRefs returns the rows of m in the order of their tables and of the
// texts of their keys.
func sortedRefs[V any](m map[rowRef]V) []rowRef {
	out := slices.Collect(maps.Keys(m))
	slices.SortFunc(out, func(a, b rowRef) int {
		return cmp.Or(cmp.Compare(a.table, b.table), strings.Compare(a.key, b.key))
	})
	return out
}

// describeRow returns the row ref in a form for a message.
func describeRow(ref rowRef) string {
	return fmt.Sprintf("the row %s of the table %d", ref.key, ref.table)
}

// sameNominalType returns an error when nt does not match CREATE TYPE s.
func sameNominalType(s *syntax.CreateType, nt *catalog.NominalType) error {
	if nt == nil {
		return errors.New("the entry has no descriptor of the nominal type")
	}
	want, err := sqlmodel.TypeOf(s.Base)
	if err != nil {
		return err
	}
	if !sqlmodel.SameType(nt.Base, want) {
		return fmt.Errorf("the nominal type has base %s in the descriptor, and %s in the statement", nt.Base, want)
	}
	if nt.IsTenant != s.Tenant {
		return fmt.Errorf("the nominal type is a tenant type %t in the descriptor, and %t in the statement", nt.IsTenant, s.Tenant)
	}
	return nil
}

// sameDefinitionWith returns an error when the table t does not match s (plus
// any same-batch ALTER TABLE ADD LINK statements alters), resolving nominal
// types with resolveType.
func sameDefinitionWith(s *syntax.CreateTable, alters []*syntax.AlterTable, t *catalog.Table, resolveType sqlmodel.TypeResolver) error {
	if t == nil {
		return errors.New("the entry has no descriptor of the table")
	}
	if t.Shared != (s.Scope == syntax.ScopeShared) {
		return fmt.Errorf("the descriptor is SHARED %t, and the statement %t", t.Shared, s.Scope == syntax.ScopeShared)
	}
	if len(t.Columns) != len(s.Columns) {
		return fmt.Errorf("the descriptor has %d columns, and the statement %d", len(t.Columns), len(s.Columns))
	}
	for i, col := range s.Columns {
		got := t.Columns[i]
		typ, err := sqlmodel.TypeOfWith(col.Type, resolveType)
		if err != nil {
			return err
		}
		if got.Name != col.Name.Name || !sqlmodel.SameType(got.Type, typ) {
			return fmt.Errorf("column %d is %s %s in the descriptor, and %s %s in the statement", i, got.Name, got.Type, col.Name.Name, typ)
		}
	}
	eff := s
	if len(alters) > 0 {
		cp := *s
		cp.Links = slices.Clone(s.Links)
		for _, a := range alters {
			if a.Action == syntax.AlterAddLink && a.Link != nil {
				cp.Links = append(cp.Links, a.Link)
			}
		}
		eff = &cp
	}
	if err := sameRules(eff, t); err != nil {
		return err
	}
	var pk []string
	for _, cs := range s.Constraints {
		if cs.Kind == syntax.ConstraintPrimaryKey {
			for _, col := range cs.Columns {
				pk = append(pk, col.Name)
			}
		}
	}
	var got []string
	for _, id := range t.PrimaryKey.Columns {
		i, ok := t.ColumnIndex(id)
		if !ok {
			return fmt.Errorf("the primary key has the column ID %d, which the table does not have", id)
		}
		got = append(got, t.Columns[i].Name)
	}
	if !slices.Equal(got, pk) {
		return fmt.Errorf("the primary key is %v in the descriptor, and %v in the statement", got, pk)
	}
	var tenantKey, gotTenant string
	if s.Scope == syntax.ScopeTenant {
		tenantKey = s.TenantKey.Name
	}
	if t.HasTenant() {
		i, ok := t.ColumnIndex(t.TenantColumn)
		if !ok {
			return fmt.Errorf("the tenant column has the column ID %d, which the table does not have", t.TenantColumn)
		}
		gotTenant = t.Columns[i].Name
	}
	if gotTenant != tenantKey {
		return fmt.Errorf("the tenant column is %q in the descriptor, and %q in the statement", gotTenant, tenantKey)
	}
	return nil
}

// observation is what one read saw: the rows of a query, or that a table
// of the query does not exist.
type observation = checkcore.Observation

// observations returns what the reads of operation i saw. A replayed
// response holds what the reads of another send of the key saw, which the
// checks of the keys compare. The server refuses an operation of c.refused
// before its statements run, and checkRefused judges its answer.
func (c *TxChecker) observations(i int) ([]observation, error) {
	op := c.ops[i]
	if Replayed(op) || c.refused[i] {
		return nil, nil
	}
	var out []observation
	steps := op.Request.Steps()
	hasStepParams := workload.HasStepParams(steps)
	for j, s := range c.statements[i] {
		q, ok := s.(*syntax.Query)
		if _, _, stream := StreamRead(s); !ok || stream {
			// checkStreamReads checks the reads of the Streams.
			continue
		}
		if _, consumers := ConsumerRead(s); consumers {
			// checkConsumerReads checks the reads of the Consumers.
			continue
		}
		if q.ExcludingFenced {
			// checkFences checks the reads that leave out the fenced
			// tenants (fencecheck.go).
			continue
		}
		spec, err := readOf(q)
		if err != nil {
			return nil, fmt.Errorf("statement %d of operation %d: %w", j, op.ID, err)
		}
		opTn, _ := op.Request.Tenant.Get()
		var p *syntax.Parsed
		if i < len(c.parsed) && j < len(c.parsed[i]) {
			p = c.parsed[i][j]
		}
		o := observation{Spec: spec, Tenant: opTn, Params: steps[j].Params, Step: steps[j], StepIdx: j, Base: checkcore.StepScopeBase(op.Request, len(steps)), Parsed: p, Method: op.Request.Method()}
		res := results(op)
		switch {
		case op.Outcome == history.OK && len(res) != len(c.statements[i]):
			return nil, fmt.Errorf("operation %d succeeded with no result for each of its %d statements", op.ID, len(c.statements[i]))
		case spec.Fromless():
			// A read without FROM reads no state. Keep it when the operation
			// uses step_params so dependent steps can resolve its result.
			if hasStepParams && j < len(res) {
				o.Exists, o.Rows, o.Result = true, sqlmodel.ResultSet(res[j].Rows), res[j]
				out = append(out, o)
			}
		case j < len(res):
			o.Exists, o.Rows, o.Result = true, sqlmodel.ResultSet(res[j].Rows), res[j]
			out = append(out, o)
		case op.Request.Method() == history.MethodQuery && op.Outcome == history.Fail && op.Reason == reasons.ObjectNotFound.Reason():
			out = append(out, o)
		}
	}
	return out, nil
}

// checkReads checks each read against the states of the commits.
func (c *TxChecker) checkReads() error {
	done := c.done()
	for i, op := range c.ops {
		obs, err := c.observations(i)
		if err != nil {
			return err
		}
		if len(obs) == 0 {
			continue
		}
		lower, upper, last := c.window(i, done)
		matched, found, err := c.matchIn(obs, lower, upper, nil)
		if err != nil {
			return fmt.Errorf("operation %d: %w", op.ID, err)
		}
		singleMatch := found
		if !found && c.multiShard && !op.Request.Tenant.IsSome() && op.Request.Method() == history.MethodQuery {
			found, err = c.matchCrossTenantIn(i, obs, done)
			if err != nil {
				return fmt.Errorf("operation %d: %w", op.ID, err)
			}
		}
		var matchedShared sharedSnap
		var sharedMatch bool
		if !found && c.multiShard && op.Request.Tenant.IsSome() && c.obsReadsShared(obs) {
			matchedShared, sharedMatch, err = c.matchTenantSharedIn(i, obs, done, nil)
			if err != nil {
				return fmt.Errorf("operation %d: %w", op.ID, err)
			}
			found = sharedMatch
		}
		if found {
			switch {
			case singleMatch:
				c.matchedLSN[i] = matched
			case sharedMatch:
				c.matchedSharedSnap[i] = matchedShared
			}
			continue
		}
		invariant := "TX-4"
		if last >= 0 && c.ops[last].Request.Life < op.Request.Life {
			invariant = "TX-1"
		}
		seen, ok, err := c.matchBefore(obs, lower)
		if err != nil {
			return fmt.Errorf("operation %d: %w", op.ID, err)
		}
		if ok {
			c.add(invariant, "the reads of operation %d see the state at LSN %d, and operation %d succeeded before operation %d started, with its commit at LSN %d", op.ID, seen, c.ops[last].ID, op.ID, lower)
			continue
		}
		c.add(invariant, "the reads of operation %d see no committed state from LSN %d to LSN %d: %s", op.ID, lower, upper, describeObservations(obs))
	}
	return nil
}

// checkOrders checks the order of the rows of each read with ORDER BY that
// the server answered: each row comes after the row before it, in the order
// of the columns of ORDER BY, by the rules of their types and of NULL. A
// read in another order is a violation of TX-3: no run of the batches one
// at a time returns it.
func (c *TxChecker) checkOrders() {
	for i, op := range c.ops {
		if c.refused[i] {
			// checkRefused judges the answer of a refused operation.
			continue
		}
		res := results(op)
		steps := op.Request.Steps()
		base := checkcore.StepScopeBase(op.Request, len(steps))
		for j, s := range c.statements[i] {
			q, ok := s.(*syntax.Query)
			_, consumers := ConsumerRead(s)
			if _, _, stream := StreamRead(s); !ok || stream || consumers || j >= len(res) {
				continue
			}
			if j < len(steps) && len(steps[j].StepParams) > 0 {
				var p *syntax.Parsed
				if i < len(c.parsed) && j < len(c.parsed[i]) {
					p = c.parsed[i][j]
				} else {
					p, _ = syntax.Parse(steps[j].SQL)
				}
				if p != nil {
					if params, err := resolveParamsFromResponse(p, steps[j], res, base); err == nil {
						if resolved, rerr := sqlmodel.Resolve(p.Statement, params); rerr == nil {
							if rq, isQ := resolved.(*syntax.Query); isQ {
								q = rq
							}
						}
					}
				}
			}
			// observations reports a read of another form.
			spec, err := readOf(q)
			if err != nil || len(spec.Order) == 0 {
				continue
			}
			if steps[j].PageSize > 0 {
				// Paginated queries may omit ORDER BY columns from SELECT;
				// their full order is verified against the reference model.
				allPresent := true
				for _, o := range spec.Order {
					if slices.IndexFunc(res[j].Columns, func(col history.Column) bool { return col.Name == o.Name }) < 0 {
						allPresent = false
						break
					}
				}
				if !allPresent {
					continue
				}
			}
			if problem := orderProblem(res[j], spec.Order); problem != "" {
				c.add("TX-3", "statement %d of operation %d returned its rows out of the order of its ORDER BY: %s", j, op.ID, problem)
			}
		}
	}
}

// orderProblem says where the rows of res are out of the order of the
// columns order, as the end of a sentence. It returns "" for rows in the
// order.
func orderProblem(res history.StepResult, order []SortColumn) string {
	pos := make([]int, len(order))
	for k, o := range order {
		pos[k] = slices.IndexFunc(res.Columns, func(c history.Column) bool { return c.Name == o.Name })
		if pos[k] < 0 {
			return fmt.Sprintf("the result has no column %s", o.Name)
		}
	}
	keyOf := func(row []history.Value) string {
		key := make([]history.Value, len(pos))
		for k, p := range pos {
			key[k] = row[p]
		}
		return history.RowText(key)
	}
	for r := 1; r < len(res.Rows); r++ {
		a, b := res.Rows[r-1], res.Rows[r]
		c := 0
		for k, p := range pos {
			var err error
			if c, err = sqlmodel.SortOrder(a[p], b[p], order[k].Desc, order[k].NullsFirst); err != nil {
				return fmt.Sprintf("the rows %d and %d have values of ORDER BY without an order: %v", r-1, r, err)
			}
			if c != 0 {
				break
			}
		}
		if c > 0 {
			return fmt.Sprintf("the row %d with %s comes before the row %d with %s", r-1, keyOf(a), r, keyOf(b))
		}
	}
	return ""
}

// done returns the operations whose batch succeeded and is committed, in
// the order of their ends.
func (c *TxChecker) done() []int {
	var done []int
	for i, op := range c.ops {
		if op.Outcome == history.OK && len(c.committed[i]) == 1 {
			done = append(done, i)
		}
	}
	sort.Slice(done, func(a, b int) bool { return c.ops[done[a]].Ended < c.ops[done[b]].Ended })
	return done
}

// window returns the LSNs of the states that operation i can read, from
// lower to upper. lower is the LSN of the latest commit of an operation of
// done that succeeded before operation i started, and last is that
// operation, or -1. done is what c.done returns.
func (c *TxChecker) window(i int, done []int) (lower, upper logentry.LSN, last int) {
	last = -1
	for _, d := range done {
		if c.ops[d].Ended > c.ops[i].Invoked {
			break
		}
		if at := c.committed[d][0]; at > lower {
			lower, last = at, d
		}
	}
	return lower, max(c.upper(i), lower), last
}

// upper returns the last LSN whose state operation i can read: the LSN
// before the commit of its batch, or the last LSN of a commit whose
// operation started before operation i ended. The commit of a key is the
// commit of only one of its sends.
//
// An operation that ended reads no state at or after the commit of an
// operation that started after its end, so upper stops before the first
// such commit, and the entries that no operation committed after it, such
// as those of the upkeep of the Streams, do not count. In a run on more
// than one shard, the order of the LSNs puts the entries of a Data Shard
// with the catalog version that the shard had, and so an entry of a shard
// that synced a newer version later can come after the commit of another
// shard that it came before. An entry of Meta has no such entry after it
// that came before it, so only a commit on Meta stops upper there.
func (c *TxChecker) upper(i int) logentry.LSN {
	if at := c.committed[i]; len(at) == 1 && (c.idem.Group[i] < 0 || c.executor(c.idem.Group[i]) == i) {
		return at[0] - 1
	}
	end := c.ops[i].Ended
	var upper logentry.LSN
	for _, lsn := range c.lsns {
		if j, ok := c.commitOp[lsn]; ok && end >= 0 && c.started(j) > end {
			if !c.multiShard || c.shardOf[lsn] == shardmap.MetaID {
				break
			}
			continue
		}
		upper = max(upper, lsn)
	}
	return upper
}

// matchIn reports whether the observations are the state at one LSN from
// lower to upper, returning the first such LSN. A state must also pass
// accept, when it is not nil.
func (c *TxChecker) matchIn(obs []observation, lower, upper logentry.LSN, accept acceptState) (logentry.LSN, bool, error) {
	for _, lsn := range c.model.changes(obs, lower, upper) {
		ok, err := c.model.matches(obs, lsn, c.tokenBounds)
		if err == nil && ok && accept != nil {
			ok, err = accept(func(tn string) source { return c.model.source(lsn, tn) })
		}
		if ok || err != nil {
			return lsn, ok, err
		}
	}
	return 0, false, nil
}

// acceptState reports whether the state whose tables srcOf gives, as a read
// with each tenant ID sees them, passes a check that the matches of the
// observations do not make.
type acceptState = checkcore.AcceptState

// matchBefore returns the last LSN before lower whose state the observations
// are.
func (c *TxChecker) matchBefore(obs []observation, lower logentry.LSN) (logentry.LSN, bool, error) {
	if lower == 0 {
		return 0, false, nil
	}
	lsns := c.model.changes(obs, 0, lower-1)
	for k := len(lsns) - 1; k >= 0; k-- {
		if ok, err := c.model.matches(obs, lsns[k], c.tokenBounds); ok || err != nil {
			return lsns[k], ok, err
		}
	}
	return 0, false, nil
}

// describeObservations returns the observations in a form for a message.
func describeObservations(obs []observation) string {
	var b bytes.Buffer
	for k, o := range obs {
		if k > 0 {
			b.WriteString("; ")
		}
		names := strings.Join(o.Spec.Tables, ", ")
		switch {
		case !o.Exists:
			fmt.Fprintf(&b, "a missing table among %s", names)
		case o.Spec.Whole != "":
			fmt.Fprintf(&b, "%d rows of %s", len(o.Rows), names)
		default:
			fmt.Fprintf(&b, "%d rows of a query of %s", len(o.Rows), names)
		}
	}
	return b.String()
}

// txModel is the content of the tables of the load, as the committed
// entries build it, at each LSN.
type txModel struct {
	// tables holds the definition of each table, and names the ID of the
	// table of each name of the namespace public. types and typeNames hold the
	// nominal types of the namespace public.
	tables    map[catalog.ObjectID]*catalog.Table
	names     map[string]catalog.ObjectID
	types     map[catalog.ObjectID]*catalog.NominalType
	typeNames map[string]catalog.ObjectID
	// rows holds the rows of each table, by their keys in the Table / State
	// layer, and keys holds the key of each row of a table by the text of
	// the key of the row.
	rows map[catalog.ObjectID]map[string]storedRow
	keys map[catalog.ObjectID]map[string]string
	// versions holds the states of each name, in LSN order, after each
	// commit that changed it. Before its first version, a name has no
	// table.
	versions map[string][]*tableVersion
	// cat is the catalog of the tables and the types of the state, which
	// catalog builds when a check first needs it after a change.
	cat *sqlmodel.Catalog
	// catalogs holds the catalog of the state at each LSN that a check
	// bound a statement against (catalogAt).
	catalogs map[logentry.LSN]*sqlmodel.Catalog
	// fwdChunks holds the committed 0x00 forward bitmap chunk bytes by raw key.
	fwdChunks map[string][]byte
	// streams holds the object ID of the Stream of each name of the
	// namespace public.
	streams map[string]catalog.ObjectID
	// schedules holds the object ID of the Schedule of each name of the
	// namespace public.
	schedules map[string]catalog.ObjectID
	// events holds the definitions of the Streams and the Queues of the
	// changes (alterexec.go).
	events *eventModel
	// renames are the renames of the tables and of the columns that the
	// committed entries made, in their order (alterexec.go).
	renames []sqlmodel.Rename
	// linkedTo holds the tables that a definition of each table linked to,
	// in any version of the table so far: a change of a definition can take
	// a link away, and a state before the change still has it.
	linkedTo map[catalog.ObjectID]map[catalog.ObjectID]bool
	// named holds the names that each table had so far, and ids the tables
	// that each name named so far: a read of a state before a drop or a
	// rename follows the links of the tables of that state.
	named map[catalog.ObjectID]map[string]bool
	ids   map[string]map[catalog.ObjectID]bool
}

// storedRow is a row that the Table / State layer holds: the text of its
// key, which sqlmodel.RowKey returns, and its values.
type storedRow struct {
	key    string
	values []history.Value
	rowID  uint64
}

// tableVersion is the state of a name from LSN up to the next version: the
// table of the name and its rows, or no table.
type tableVersion struct {
	lsn   logentry.LSN
	table *catalog.Table
	rows  [][]history.Value
	// all is the set of the texts of all the rows, which allRows computes
	// when a read first needs it, and seen holds the rows that a read with
	// each tenant ID sees, which keyed computes when a read first needs
	// them.
	all  []string
	seen map[string][]sqlmodel.Row
}

// allRows returns the set of the texts of all the rows of v.
func (v *tableVersion) allRows() []string {
	if v.all == nil {
		v.all = history.RowSet(v.rows)
	}
	return v.all
}

func newTxModel() *txModel {
	m := &txModel{
		tables: map[catalog.ObjectID]*catalog.Table{}, names: map[string]catalog.ObjectID{},
		types: map[catalog.ObjectID]*catalog.NominalType{}, typeNames: map[string]catalog.ObjectID{},
		rows: map[catalog.ObjectID]map[string]storedRow{},
		keys: map[catalog.ObjectID]map[string]string{}, versions: map[string][]*tableVersion{}, catalogs: map[logentry.LSN]*sqlmodel.Catalog{},
		fwdChunks: map[string][]byte{}, streams: map[string]catalog.ObjectID{}, schedules: map[string]catalog.ObjectID{}, events: newEventModel(),
		linkedTo: map[catalog.ObjectID]map[catalog.ObjectID]bool{},
		named:    map[catalog.ObjectID]map[string]bool{},
		ids:      map[string]map[catalog.ObjectID]bool{},
		cat:      sqlmodel.NewCatalog(),
	}
	return m
}

// removeRow removes the row of the table id at the key key.
func (m *txModel) removeRow(id catalog.ObjectID, key string) {
	r, ok := m.rows[id][key]
	if !ok {
		return
	}
	delete(m.rows[id], key)
	if m.keys[id][r.key] == key {
		delete(m.keys[id], r.key)
	}
}

// putRow puts the row r into the table id at the key key.
func (m *txModel) putRow(id catalog.ObjectID, key string, r storedRow) {
	if m.rows[id] == nil {
		m.rows[id], m.keys[id] = map[string]storedRow{}, map[string]string{}
	}
	m.rows[id][key] = r
	m.keys[id][r.key] = key
}

// entryChanges are the changes of one entry to the catalog and the rows.
type entryChanges struct {
	// names holds the tables of the names of the namespace public that the
	// entry writes, and tables the definitions of the tables that it writes.
	// typeNames and types hold the nominal types that it writes.
	names     map[string]catalog.ObjectID
	tables    map[catalog.ObjectID]*catalog.Table
	typeNames map[string]catalog.ObjectID
	types     map[catalog.ObjectID]*catalog.NominalType
	// counter says that the entry writes the id_counter.
	counter bool
	// puts holds the value of each row that the entry writes, by its key,
	// and rowTables the table of each such key. stored holds the row that
	// each such key and value decode to, and broken why a key and a value do
	// not decode.
	puts      map[string][]byte
	rowTables map[string]*catalog.Table
	stored    map[string]storedRow
	broken    map[string]error
	// orphans are the keys of the rows that the entry writes into a table
	// that has no descriptor, in the order of the entry. The model has no
	// table to hold them.
	orphans [][]byte
	// deletes are the keys that the entry deletes, and other the keys of
	// any other write. deletedRows holds the row of each key of deletes that
	// is the key of a row of a table with a descriptor, and that decodes.
	deletes, other [][]byte
	deletedRows    map[string]rowRef
	// records holds the value of each record of an idempotency key that the
	// entry writes, by its key, and recordDeletes are the keys of the
	// records that it deletes.
	records       map[string][]byte
	recordDeletes [][]byte
	// ranges are the ranges of the keys that the entry deletes, in the
	// order of its mutations.
	ranges []logentry.TableDeleteRange
	// system says that the entry writes the catalog of the instance: the
	// namespaces.
	system bool
	// entries holds the writes of the entry to the keys of unique entries,
	// 0x00/0x01 bitmap index entries, and row_id_map entries: true for a write,
	// and false for a delete. entryValues holds the raw value of each write.
	entries     map[string]bool
	entryValues map[string][]byte
	// counters holds the values of the counters of the AUTO_INCREMENT
	// columns that the entry writes, by their keys.
	counters map[string][]byte
	// rowIDCounters holds the values of the row_id_counter keys written by the entry.
	rowIDCounters map[string][]byte
	// streams holds the definitions of the Streams that the entry writes,
	// and streamNames the Stream of each name of the namespace public that
	// it writes.
	streams     map[catalog.ObjectID]*catalog.Stream
	streamNames map[string]catalog.ObjectID
	// queues holds the definitions of the Queues that the entry writes,
	// whose names streamNames holds with those of the Streams.
	queues map[catalog.ObjectID]*catalog.Queue
	// events are the mutations of the entry on the events of the Streams,
	// in the order of the entry: the appends to the Stream layer and its
	// deletes, and the writes and the deletes of the keys of the Streams.
	events []logentry.Mutation
	// droppedObjects are the objects whose definitions the entry deletes.
	droppedObjects []catalog.ObjectID
	// consumers holds the definitions of the Consumers that the entry
	// writes, consumerNames the Consumer of each name of the namespace
	// public that it writes, and cstate the writes and the deletes of the
	// keys of the state of the Consumers, and the ranges of them, in the
	// order of the entry (consumercheck.go).
	consumers     map[catalog.ObjectID]*catalog.Consumer
	consumerNames map[string]catalog.ObjectID
	cstate        []logentry.Mutation
	// fences are the writes and the deletes of the keys of the fences of
	// the tenants, in the order of the entry (fencecheck.go).
	fences []checkcore.FenceWrite
	// schedules holds the definitions of the Schedules that the entry
	// writes, scheduleNames the Schedule of each name of the namespace
	// public that it writes, and schedState the writes and the deletes of
	// the keys of the state of the firing of the Schedules, in the order of
	// the entry (schedulecheck.go).
	schedules     map[catalog.ObjectID]*catalog.Schedule
	scheduleNames map[string]catalog.ObjectID
	schedState    []logentry.Mutation
	// outbox are the writes and the deletes of the keys of the events of
	// EMIT ASYNC INTO and of the state of the operational controls, and the
	// ranges of the keys of those events, in the order of the entry.
	outbox []logentry.Mutation
}

// decode returns the changes of the entry e on the state of m.
func (m *txModel) decode(e logentry.Entry) (*entryChanges, error) {
	ch := &entryChanges{
		names: map[string]catalog.ObjectID{}, tables: map[catalog.ObjectID]*catalog.Table{},
		typeNames: map[string]catalog.ObjectID{}, types: map[catalog.ObjectID]*catalog.NominalType{},
		puts: map[string][]byte{}, rowTables: map[string]*catalog.Table{},
		stored: map[string]storedRow{}, broken: map[string]error{}, deletedRows: map[string]rowRef{}, records: map[string][]byte{},
		entries: map[string]bool{}, entryValues: map[string][]byte{}, counters: map[string][]byte{}, rowIDCounters: map[string][]byte{},
		streams: map[catalog.ObjectID]*catalog.Stream{}, streamNames: map[string]catalog.ObjectID{}, queues: map[catalog.ObjectID]*catalog.Queue{},
		consumers: map[catalog.ObjectID]*catalog.Consumer{}, consumerNames: map[string]catalog.ObjectID{},
		schedules: map[catalog.ObjectID]*catalog.Schedule{}, scheduleNames: map[string]catalog.ObjectID{},
	}
	var rowPuts []logentry.TablePut
	for _, eff := range e.Mutations {
		switch eff := eff.(type) {
		case logentry.TablePut:
			switch {
			case bytes.HasPrefix(eff.Key, keys.Descriptor.Tag()):
				id, err := catalog.DecodeDescriptorKey(eff.Key)
				if err != nil {
					return nil, err
				}
				d, err := catalog.DecodeDescriptor(id, eff.Value)
				if err != nil {
					return nil, err
				}
				switch d := d.(type) {
				case *catalog.Table:
					ch.tables[id] = d
				case *catalog.NominalType:
					ch.types[id] = d
				case *catalog.Stream:
					ch.streams[id] = d
				case *catalog.Queue:
					ch.queues[id] = d
				case *catalog.Consumer:
					ch.consumers[id] = d
				case *catalog.Schedule:
					ch.schedules[id] = d
				default:
					ch.system = true
				}
			case bytes.HasPrefix(eff.Key, keys.Name.Tag()):
				ns, name, err := catalog.DecodeNameKey(eff.Key)
				if err != nil {
					return nil, err
				}
				target, err := catalog.DecodeNameTarget(eff.Value)
				if err != nil {
					return nil, err
				}
				if ns == catalog.PublicID && target.Kind == catalog.KindType {
					ch.typeNames[name] = target.ID
					continue
				}
				if ns == catalog.PublicID && (target.Kind == catalog.KindStream || target.Kind == catalog.KindQueue) {
					ch.streamNames[name] = target.ID
					continue
				}
				if ns == catalog.PublicID && target.Kind == catalog.KindConsumer {
					ch.consumerNames[name] = target.ID
					continue
				}
				if ns == catalog.PublicID && target.Kind == catalog.KindSchedule {
					ch.scheduleNames[name] = target.ID
					continue
				}
				if ns != catalog.PublicID || target.Kind != catalog.KindTable {
					ch.system = true
					continue
				}
				ch.names[name] = target.ID
			case bytes.HasPrefix(eff.Key, keys.IdCounter.Tag()):
				ch.counter = true
			case bytes.HasPrefix(eff.Key, keys.TableRow.Tag()):
				rowPuts = append(rowPuts, eff)
			case bytes.HasPrefix(eff.Key, keys.IdempotencyKey.Tag()):
				ch.records[string(eff.Key)] = eff.Value
			case isEntryKey(eff.Key), bytes.HasPrefix(eff.Key, keys.RowIdMap.Tag()):
				ch.entries[string(eff.Key)] = true
				ch.entryValues[string(eff.Key)] = eff.Value
			case bytes.HasPrefix(eff.Key, keys.AutoIncrement.Tag()):
				ch.counters[string(eff.Key)] = eff.Value
			case bytes.HasPrefix(eff.Key, keys.RowIdCounter.Tag()):
				ch.rowIDCounters[string(eff.Key)] = eff.Value
			case streamcheck.IsStreamKey(eff.Key):
				ch.events = append(ch.events, eff)
			case consumercheck.IsConsumerKey(eff.Key):
				ch.cstate = append(ch.cstate, eff)
			case bytes.HasPrefix(eff.Key, keys.ScheduleState.Tag()):
				ch.schedState = append(ch.schedState, eff)
			case bytes.HasPrefix(eff.Key, keys.TenantFence.Tag()):
				ch.fences = append(ch.fences, checkcore.FenceWrite{Key: string(eff.Key), Value: eff.Value})
			case outboxcheck.IsOutboxKey(eff.Key):
				ch.outbox = append(ch.outbox, eff)
			default:
				ch.other = append(ch.other, eff.Key)
			}
		case logentry.TableDelete:
			switch {
			case streamcheck.IsStreamKey(eff.Key):
				ch.events = append(ch.events, eff)
				continue
			case consumercheck.IsConsumerKey(eff.Key):
				ch.cstate = append(ch.cstate, eff)
				continue
			case bytes.HasPrefix(eff.Key, keys.ScheduleState.Tag()):
				ch.schedState = append(ch.schedState, eff)
				continue
			case bytes.HasPrefix(eff.Key, keys.IdempotencyKey.Tag()):
				ch.recordDeletes = append(ch.recordDeletes, eff.Key)
				continue
			case bytes.HasPrefix(eff.Key, keys.TenantFence.Tag()):
				ch.fences = append(ch.fences, checkcore.FenceWrite{Key: string(eff.Key), Deleted: true})
				continue
			case outboxcheck.IsOutboxKey(eff.Key):
				ch.outbox = append(ch.outbox, eff)
				continue
			case isEntryKey(eff.Key), bytes.HasPrefix(eff.Key, keys.RowIdMap.Tag()):
				ch.entries[string(eff.Key)] = false
				delete(ch.entryValues, string(eff.Key))
				continue
			}
			if id, ok := streamcheck.DroppedObject(eff.Key); ok {
				ch.droppedObjects = append(ch.droppedObjects, id)
			}
			ch.deletes = append(ch.deletes, eff.Key)
		case logentry.TableDeleteRange:
			if streamcheck.IsStreamRange(eff) {
				ch.events = append(ch.events, eff)
				continue
			}
			if consumercheck.IsConsumerRange(eff) {
				ch.cstate = append(ch.cstate, eff)
				continue
			}
			if outboxcheck.IsOutboxRange(eff) {
				ch.outbox = append(ch.outbox, eff)
				continue
			}
			ch.ranges = append(ch.ranges, eff)
		case logentry.StreamAppend, logentry.StreamDelete:
			ch.events = append(ch.events, eff)
		default:
			return nil, fmt.Errorf("a mutation of the type %T, which the load does not cause", eff)
		}
	}
	for _, p := range rowPuts {
		id, err := RowTable(p.Key)
		if err != nil {
			return nil, err
		}
		t, ok := ch.tables[id]
		if !ok {
			t, ok = m.tables[id]
		}
		if !ok {
			ch.orphans = append(ch.orphans, p.Key)
			continue
		}
		ch.puts[string(p.Key)] = p.Value
		ch.rowTables[string(p.Key)] = t
		if r, err := decodeRow(t, p.Key, p.Value); err != nil {
			ch.broken[string(p.Key)] = err
		} else {
			ch.stored[string(p.Key)] = r
		}
	}
	for _, key := range ch.deletes {
		if !bytes.HasPrefix(key, keys.TableRow.Tag()) {
			continue
		}
		id, err := RowTable(key)
		if err != nil {
			continue
		}
		t, ok := ch.tables[id]
		if !ok {
			t, ok = m.tables[id]
		}
		if !ok {
			continue
		}
		if text, err := keyText(t, key); err == nil {
			ch.deletedRows[string(key)] = rowRef{table: id, key: text}
		}
	}
	return ch, nil
}

// isEntryKey reports whether key is the key of an entry of an index, of a
// unique constraint, or of the key of a link.
func isEntryKey(key []byte) bool {
	return bytes.HasPrefix(key, keys.IndexEntry.Tag()) || bytes.HasPrefix(key, keys.UniqueEntry.Tag())
}

// RowTable returns the ID of the table of the row whose key is key.
func RowTable(key []byte) (catalog.ObjectID, error) {
	return checkcore.RowTable(key)
}

// markers returns the markers that the entry with the changes ch inserts or
// records on the state of m.
func (ch *entryChanges) markers(m *txModel) []int64 {
	var out []int64
	add := func(v int64) {
		if !slices.Contains(out, v) {
			out = append(out, v)
		}
	}
	tableID := func(name string) (catalog.ObjectID, bool) {
		if id, ok := ch.names[name]; ok {
			return id, true
		}
		id, ok := m.names[name]
		return id, ok
	}
	if id, ok := tableID(workload.MarkerTable); ok {
		for key, t := range ch.rowTables {
			r, ok := ch.stored[key]
			if t.ID != id || !ok || len(r.values) != 1 || r.values[0].Int64 == nil {
				continue
			}
			add(*r.values[0].Int64)
		}
	}
	for _, name := range workload.TenantMarkerTables() {
		id, ok := tableID(name)
		if !ok {
			continue
		}
		for key, t := range ch.rowTables {
			r, ok := ch.stored[key]
			if t.ID != id || !ok || len(r.values) != 2 || r.values[1].Int64 == nil {
				continue
			}
			add(*r.values[1].Int64)
		}
	}
	if prefix, err := keyspace.IdempotencyKeyPrefix(keyspace.NoTenant()); err == nil {
		p := string(prefix)
		for key := range ch.records {
			if rest, ok := strings.CutPrefix(key, p); ok {
				if v, ok := workload.ParseDDLMarker(rest); ok {
					add(v)
				}
			}
		}
	}
	slices.Sort(out)
	return out
}

// tableEffects returns the names of the tables whose names or rows the entry
// with the changes ch writes, and "rows" for writes to rows of tables that
// have no name.
func (ch *entryChanges) tableEffects() []string {
	var out []string
	for name := range ch.names {
		out = append(out, name)
	}
	if len(ch.puts) > 0 || len(ch.orphans) > 0 || len(ch.deletes) > 0 || len(ch.ranges) > 0 || len(ch.entries) > 0 {
		out = append(out, "rows")
	}
	slices.Sort(out)
	return out
}

// apply applies the changes ch of the entry at lsn to m, and adds a version
// of each name that the changes change. The ranges come first, as in the
// entry, and then the deletes: the entry holds one write for each key, and
// a write after a range stays.
func (m *txModel) apply(lsn logentry.LSN, ch *entryChanges) error {
	renames, err := m.events.apply(lsn, ch)
	if err != nil {
		return err
	}
	m.renames = append(m.renames, renames...)
	m.renames = append(m.renames, m.renamesOf(lsn, ch)...)
	changed := map[string]bool{}
	// tableChanged marks the names of the table id as changed.
	tableChanged := func(id catalog.ObjectID) {
		for name, named := range m.names {
			if named == id {
				changed[name] = true
			}
		}
	}
	for _, r := range ch.ranges {
		span := keyspace.Span{Start: r.Lower, End: r.Upper}
		for id, rows := range m.rows {
			for key := range rows {
				if span.Contains([]byte(key)) {
					m.removeRow(id, key)
					tableChanged(id)
				}
			}
		}
		for key := range m.fwdChunks {
			if span.Contains([]byte(key)) {
				delete(m.fwdChunks, key)
			}
		}
	}
	for _, key := range ch.deletes {
		switch {
		case bytes.HasPrefix(key, keys.TableRow.Tag()):
			id, err := RowTable(key)
			if err != nil {
				return err
			}
			m.removeRow(id, string(key))
			tableChanged(id)
		case bytes.HasPrefix(key, keys.Name.Tag()):
			ns, name, err := catalog.DecodeNameKey(key)
			if err != nil {
				return err
			}
			if _, ok := m.names[name]; ok && ns == catalog.PublicID {
				delete(m.names, name)
				changed[name] = true
			}
			if ns == catalog.PublicID {
				delete(m.streams, name)
				delete(m.typeNames, name)
				delete(m.schedules, name)
			}
		case bytes.HasPrefix(key, keys.Descriptor.Tag()):
			id, err := catalog.DecodeDescriptorKey(key)
			if err != nil {
				return err
			}
			delete(m.tables, id)
			delete(m.types, id)
		}
	}
	for id, nt := range ch.types {
		m.types[id] = nt
	}
	for name, id := range ch.typeNames {
		m.typeNames[name] = id
	}
	for id, t := range ch.tables {
		if old := m.tables[id]; old != nil {
			// A change of the definition writes no row: the rows of the
			// table follow it.
			rows, err := projectRows(old, t, m.rows[id])
			if err != nil {
				return err
			}
			if len(rows) > 0 {
				m.rows[id] = rows
			}
			tableChanged(id)
		}
		m.tables[id] = t
		for _, l := range t.Links {
			if m.linkedTo[id] == nil {
				m.linkedTo[id] = map[catalog.ObjectID]bool{}
			}
			m.linkedTo[id][l.TargetTable] = true
		}
	}
	for name, id := range ch.names {
		m.names[name] = id
		changed[name] = true
		if m.named[id] == nil {
			m.named[id] = map[string]bool{}
		}
		m.named[id][name] = true
		if m.ids[name] == nil {
			m.ids[name] = map[catalog.ObjectID]bool{}
		}
		m.ids[name][id] = true
	}
	for name, id := range ch.streamNames {
		m.streams[name] = id
	}
	for name, id := range ch.scheduleNames {
		m.schedules[name] = id
	}
	for key := range ch.puts {
		t := ch.rowTables[key]
		// The model keeps a NULL in a column that does not allow NULL, and
		// has no row at a key whose value does not decode: the check of TX-5
		// reports both.
		m.removeRow(t.ID, key)
		if r, ok := ch.stored[key]; ok {
			m.putRow(t.ID, key, r)
		}
		tableChanged(t.ID)
	}
	for key, written := range ch.entries {
		if !bytes.HasPrefix([]byte(key), keys.IndexEntry.Tag()) {
			continue
		}
		if written {
			m.fwdChunks[key] = bytes.Clone(ch.entryValues[key])
		} else {
			delete(m.fwdChunks, key)
		}
	}
	for name := range changed {
		id, ok := m.names[name]
		if !ok {
			m.versions[name] = append(m.versions[name], &tableVersion{lsn: lsn})
			continue
		}
		var rows [][]history.Value
		for _, r := range m.rows[id] {
			rows = append(rows, r.values)
		}
		m.versions[name] = append(m.versions[name], &tableVersion{lsn: lsn, table: m.tables[id], rows: rows})
	}
	return m.buildCatalog()
}

// catalog returns the catalog of the tables and the types of the state of m.
func (m *txModel) catalog() *sqlmodel.Catalog { return m.cat }

// buildCatalog builds the catalog of the tables and the types of the state
// of m (catalog).
func (m *txModel) buildCatalog() error {
	cat := sqlmodel.NewCatalog()
	for _, name := range slices.Sorted(maps.Keys(m.typeNames)) {
		if nt := m.types[m.typeNames[name]]; nt != nil {
			cat.PutType(name, nt)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(m.names)) {
		if t := m.tables[m.names[name]]; t != nil {
			if err := cat.PutTable(name, t); err != nil {
				return err
			}
		}
	}
	m.cat = cat
	return nil
}

// catalogAt returns the catalog of the tables of the state at lsn, with the
// types of the state of m: the table of each name at lsn.
func (m *txModel) catalogAt(lsn logentry.LSN) (*sqlmodel.Catalog, error) {
	if cat, ok := m.catalogs[lsn]; ok {
		return cat, nil
	}
	cat := sqlmodel.NewCatalog()
	for _, name := range slices.Sorted(maps.Keys(m.typeNames)) {
		if nt := m.types[m.typeNames[name]]; nt != nil {
			cat.PutType(name, nt)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(m.versions)) {
		if v := m.version(name, lsn); v.table != nil {
			if err := cat.PutTable(name, v.table); err != nil {
				return nil, err
			}
		}
	}
	m.catalogs[lsn] = cat
	return cat, nil
}

// version returns the state of the table name at lsn.
func (m *txModel) version(name string, lsn logentry.LSN) *tableVersion {
	vs := m.versions[name]
	k := sort.Search(len(vs), func(k int) bool { return vs[k].lsn > lsn })
	if k == 0 {
		return &tableVersion{}
	}
	return vs[k-1]
}

// changes returns the LSNs from lower to upper at which the state of a
// table of the observations can differ from the LSN before: lower, and each
// LSN after it up to upper at which a version starts.
func (m *txModel) changes(obs []observation, lower, upper logentry.LSN) []logentry.LSN {
	set := map[logentry.LSN]bool{lower: true}
	for _, o := range obs {
		for _, name := range m.linked(o.Spec.Tables) {
			for _, v := range m.versions[name] {
				if v.lsn > lower && v.lsn <= upper {
					set[v.lsn] = true
				}
			}
		}
	}
	out := slices.Collect(maps.Keys(set))
	slices.Sort(out)
	return out
}

// linked returns the names, and the names of the tables that the tables of
// the names link to or that link to them, and so on: the tables whose rows a
// statement on the tables of the names can read through its paths, or check
// through the links. A link of any definition of a table so far counts
// (linkedTo), as a statement on a state before a change that took the link
// away still reads through it.
func (m *txModel) linked(names []string) []string {
	out := slices.Clone(names)
	for k := 0; k < len(out); k++ {
		for _, id := range slices.Sorted(maps.Keys(m.ids[out[k]])) {
			for _, target := range slices.Sorted(maps.Keys(m.linkedTo[id])) {
				if target != id {
					out = appendNames(out, m, target)
				}
			}
			for _, child := range slices.Sorted(maps.Keys(m.linkedTo)) {
				if child != id && m.linkedTo[child][id] {
					out = appendNames(out, m, child)
				}
			}
		}
	}
	return out
}

// appendNames appends to names each name that the table id of m had so far
// and that names does not have.
func appendNames(names []string, m *txModel, id catalog.ObjectID) []string {
	for _, name := range slices.Sorted(maps.Keys(m.named[id])) {
		if !slices.Contains(names, name) {
			names = append(names, name)
		}
	}
	return names
}

// matches reports whether each observation is the state of its tables at
// lsn: whether the read can succeed on that state, and return the rows of
// the observation.
func (m *txModel) matches(obs []observation, lsn logentry.LSN, tokenBounds map[string]pageBoundary) (bool, error) {
	return m.matchesWithSource(obs, func(tn string) source { return m.source(lsn, tn) }, lsn, tokenBounds)
}

func (m *txModel) matchesWithSource(obs []observation, srcOf func(tn string) source, wholeLSN logentry.LSN, tokenBounds map[string]pageBoundary) (bool, error) {
	stepBounds := map[string]pageBoundary{}
	anyStepParams := slices.ContainsFunc(obs, func(o observation) bool { return len(o.Step.StepParams) > 0 })
	prior := map[int]sqlmodel.Result{}
	for _, o := range obs {
		params := o.Params
		spec := o.Spec
		if len(o.Step.StepParams) > 0 {
			st, err := checkcore.StateOf(txModelView{m: m}, srcOf(o.Tenant), spec.Tables)
			if err != nil {
				return false, err
			}
			maxStep := max(0, o.StepIdx-o.Base)
			for _, ref := range o.Step.StepParams {
				maxStep = max(maxStep, int(ref.Step)+1)
			}
			pList := make([]sqlmodel.Result, maxStep)
			for idx, r := range prior {
				rel := idx - o.Base
				if rel >= 0 && rel < len(pList) {
					pList[rel] = r
				}
			}
			p := o.Parsed
			if p == nil {
				var perr *syntax.Error
				if p, perr = syntax.Parse(o.Step.SQL); perr != nil {
					return false, perr
				}
			}
			params, err = sqlmodel.ResolveStepParams(st.Catalog(), p, o.Params, o.Step.StepParams, o.StepIdx-o.Base, pList)
			if _, refused := errors.AsType[*sqlmodel.Refusal](err); refused {
				return false, nil
			}
			if err != nil {
				return false, err
			}
			resolvedStmt, rerr := sqlmodel.Resolve(p.Statement, params)
			if _, refused := errors.AsType[*sqlmodel.Refusal](rerr); refused {
				return false, nil
			}
			if rerr != nil {
				return false, rerr
			}
			if rq, ok := resolvedStmt.(*syntax.Query); ok {
				if spec, err = readOf(rq); err != nil {
					return false, err
				}
			}
		}
		if o.Step.PageSize > 0 {
			ps, err := spec.Page(txModelView{m: m}, srcOf(o.Tenant), o.Tenant, params)
			if sqlmodel.MissingName(err) {
				if o.Exists {
					return false, nil
				}
				continue
			}
			if _, failed := errors.AsType[*sqlmodel.FailError](err); failed {
				return false, nil
			}
			if err != nil {
				return false, err
			}
			if !o.Exists {
				return false, nil
			}
			var b *pageBoundary
			if o.Step.PageToken != "" {
				if tb, ok := stepBounds[o.Step.PageToken]; ok {
					b = &tb
				} else if tb, ok := tokenBounds[o.Step.PageToken]; ok {
					b = &tb
				} else {
					return false, nil
				}
			}
			mismatch, err := matchPageResult(ps, o.Step, o.Result, o.Method, b, stepBounds)
			if err != nil {
				return false, err
			}
			if mismatch != "" {
				return false, nil
			}
			continue
		}
		if !anyStepParams && wholeLSN != 0 && spec.Whole != "" && o.Exists {
			// The rows of a read of a whole table without a tenant ID are
			// all the rows of the table.
			if v := m.version(spec.Whole, wholeLSN); v.table != nil && (o.Tenant == "" || !v.table.HasTenant()) {
				if !slices.Equal(v.allRows(), o.Rows) {
					return false, nil
				}
				continue
			}
		}
		res, err := runRead(spec, m, srcOf(o.Tenant), o.Tenant, params)
		if sqlmodel.MissingName(err) {
			if o.Exists {
				return false, nil
			}
			continue
		}
		if _, failed := errors.AsType[*sqlmodel.FailError](err); failed {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if !o.Exists || !res.Gives(o.Rows) {
			return false, nil
		}
		prior[o.StepIdx] = *res
	}
	return true, nil
}

// source returns the tables of the state at lsn, as a read with the tenant
// ID tn sees them, or a read without one when tn is "".
func (m *txModel) source(lsn logentry.LSN, tn string) source {
	return func(name string) (*catalog.Table, []sqlmodel.Row, error) {
		v := m.version(name, lsn)
		if v.table == nil {
			return nil, nil, fmt.Errorf("%w %s", sqlmodel.ErrNoTable, name)
		}
		return v.table, v.keyed(tn), nil
	}
}

// keyed returns the rows of v that a read with the tenant ID tn sees, or
// with none when tn is "", in the order of the texts of their keys.
func (v *tableVersion) keyed(tn string) []sqlmodel.Row {
	if out, ok := v.seen[tn]; ok {
		return out
	}
	if v.seen == nil {
		v.seen = map[string][]sqlmodel.Row{}
	}
	out := v.rowsOf(tn)
	v.seen[tn] = out
	return out
}

// rowsOf returns the rows of v that a read with the tenant ID tn sees, as
// keyed does.
func (v *tableVersion) rowsOf(tn string) []sqlmodel.Row {
	var out []sqlmodel.Row
	for _, row := range v.rows {
		if tn != "" && !rowTenantIs(v.table, row, tn) {
			continue
		}
		key, err := sqlmodel.RowKey(v.table, row)
		if err != nil {
			key = history.RowText(row)
		}
		out = append(out, sqlmodel.Row{Key: key, Values: row})
	}
	slices.SortFunc(out, func(a, b sqlmodel.Row) int { return strings.Compare(a.Key, b.Key) })
	return out
}

func (c *TxChecker) shardWindow(i int, done []int, shardID ids.ShardID) (lower, upper logentry.LSN) {
	for _, d := range done {
		if c.ops[d].Ended > c.ops[i].Invoked {
			break
		}
		if at := c.committed[d][0]; c.shardOf[at] == shardID && at > lower {
			lower = at
		}
	}
	end := c.ops[i].Ended
	upper = lower
	for _, lsn := range c.lsns {
		if c.shardOf[lsn] != shardID {
			continue
		}
		if j, ok := c.commitOp[lsn]; ok && end >= 0 && c.started(j) > end {
			continue
		}
		upper = max(upper, lsn)
	}
	return lower, max(upper, lower)
}

func (c *TxChecker) dedupeShardCandidates(sid ids.ShardID, touched []string, cands []logentry.LSN, sm shardmap.Map) []logentry.LSN {
	if len(cands) <= 1 || sid == shardmap.MetaID {
		return cands
	}
	shardFingerprint := func(lsn logentry.LSN) string {
		var b strings.Builder
		for _, name := range touched {
			v := c.model.version(name, lsn)
			b.WriteString(name)
			if v.table == nil {
				b.WriteString("=nil;")
				continue
			}
			b.WriteByte('=')
			if !v.table.HasTenant() {
				if sid == shardmap.GlobalID {
					for _, kr := range v.keyed("") {
						b.WriteString(history.RowText(kr.Values))
						b.WriteByte(',')
					}
				}
				b.WriteByte(';')
				continue
			}
			if sid == shardmap.GlobalID {
				b.WriteByte(';')
				continue
			}
			var owned []string
			for _, row := range v.rows {
				if tn, ok := sqlmodel.RowTenant(v.table, row); ok && tn != "" && ids.ShardID(sqlmodel.ShardOfTenant(sm, tn)) == sid {
					owned = append(owned, history.RowText(row))
				}
			}
			slices.Sort(owned)
			for _, r := range owned {
				b.WriteString(r)
				b.WriteByte(',')
			}
			b.WriteByte(';')
		}
		return b.String()
	}
	out := make([]logentry.LSN, 0, len(cands))
	var prev string
	for k, lsn := range cands {
		fp := shardFingerprint(lsn)
		if k == 0 || fp != prev {
			out = append(out, lsn)
			prev = fp
		}
	}
	return out
}

func (c *TxChecker) matchCrossTenantIn(i int, obs []observation, done []int) (bool, error) {
	const maxCompositeEvals = 8192
	sm := shardmap.Default()
	allShards := shardIDs()
	touchedTables := make(map[string]bool)
	for _, o := range obs {
		for _, name := range c.model.linked(o.Spec.Tables) {
			touchedTables[name] = true
		}
	}
	touchedNames := slices.Collect(maps.Keys(touchedTables))
	slices.Sort(touchedNames)

	cands := make(map[ids.ShardID][]logentry.LSN, len(allShards))
	for _, sid := range allShards {
		lo, hi := c.shardWindow(i, done, sid)
		set := map[logentry.LSN]bool{lo: true}
		for name := range touchedTables {
			for _, v := range c.model.versions[name] {
				if v.lsn > lo && v.lsn <= hi && c.shardOf[v.lsn] == sid {
					set[v.lsn] = true
				}
			}
		}
		list := slices.Collect(maps.Keys(set))
		slices.Sort(list)
		cands[sid] = c.dedupeShardCandidates(sid, touchedNames, list, sm)
	}

	var branching []ids.ShardID
	total := 1
	fixed := make(map[ids.ShardID]logentry.LSN, len(allShards))
	for _, sid := range allShards {
		list := cands[sid]
		if len(list) == 1 {
			fixed[sid] = list[0]
			continue
		}
		branching = append(branching, sid)
		if total <= maxCompositeEvals {
			total *= len(list)
		}
	}

	snap := maps.Clone(fixed)
	if len(branching) == 0 {
		return c.model.matchesComposite(obs, snap, sm)
	}

	evals := 0
	visited := make(map[[10]logentry.LSN]bool)
	eval := func(vec map[ids.ShardID]logentry.LSN) (matched, exhausted bool, err error) {
		var key [10]logentry.LSN
		for idx, sid := range allShards {
			if idx < len(key) {
				key[idx] = vec[sid]
			}
		}
		if visited[key] {
			return false, evals >= maxCompositeEvals, nil
		}
		if evals >= maxCompositeEvals {
			return false, true, nil
		}
		visited[key] = true
		evals++
		ok, err := c.model.matchesComposite(obs, vec, sm)
		return ok, evals >= maxCompositeEvals, err
	}

	if total > maxCompositeEvals {
		pivotSet := make(map[logentry.LSN]bool)
		for _, sid := range branching {
			for _, lsn := range cands[sid] {
				pivotSet[lsn] = true
			}
		}
		pivots := slices.Collect(maps.Keys(pivotSet))
		slices.Sort(pivots)

		baseAt := func(pivot logentry.LSN) map[ids.ShardID]int {
			idxByShard := make(map[ids.ShardID]int, len(branching))
			for _, sid := range branching {
				list := cands[sid]
				pos, found := slices.BinarySearch(list, pivot)
				if !found && pos > 0 {
					pos--
				}
				idxByShard[sid] = pos
			}
			return idxByShard
		}

		// Pass 1: exact cut at each pivot across all branching shards.
		for _, pivot := range pivots {
			pIdx := baseAt(pivot)
			for _, sid := range branching {
				snap[sid] = cands[sid][pIdx[sid]]
			}
			ok, exhausted, err := eval(snap)
			if err != nil || ok {
				return ok, err
			}
			if exhausted {
				return false, nil
			}
		}

		// Pass 2: small per-shard snapshot skews around each pivot.
		oneShifts := []int{-1, 1, -2, 2, -3, 3}
		for _, pivot := range pivots {
			pIdx := baseAt(pivot)
			for _, sid := range branching {
				snap[sid] = cands[sid][pIdx[sid]]
			}
			for _, b := range branching {
				list := cands[b]
				orig := snap[b]
				for _, d := range oneShifts {
					k := pIdx[b] + d
					if k < 0 || k >= len(list) {
						continue
					}
					snap[b] = list[k]
					ok, exhausted, err := eval(snap)
					if err != nil || ok {
						return ok, err
					}
					if exhausted {
						return false, nil
					}
				}
				snap[b] = orig
			}
		}

		pairPasses := [][]int{{-1, 1}, {-2, 2}}
		for _, shifts := range pairPasses {
			for _, pivot := range pivots {
				pIdx := baseAt(pivot)
				for _, sid := range branching {
					snap[sid] = cands[sid][pIdx[sid]]
				}
				for i1 := range len(branching) {
					b1 := branching[i1]
					l1 := cands[b1]
					o1 := snap[b1]
					for _, d1 := range shifts {
						k1 := pIdx[b1] + d1
						if k1 < 0 || k1 >= len(l1) {
							continue
						}
						snap[b1] = l1[k1]
						for i2 := i1 + 1; i2 < len(branching); i2++ {
							b2 := branching[i2]
							l2 := cands[b2]
							o2 := snap[b2]
							for _, d2 := range shifts {
								k2 := pIdx[b2] + d2
								if k2 < 0 || k2 >= len(l2) {
									continue
								}
								snap[b2] = l2[k2]
								ok, exhausted, err := eval(snap)
								if err != nil || ok {
									return ok, err
								}
								if exhausted {
									return false, nil
								}
							}
							snap[b2] = o2
						}
					}
					snap[b1] = o1
				}
			}
		}

		tripleShifts := []int{-1, 1}
		for _, pivot := range pivots {
			pIdx := baseAt(pivot)
			for _, sid := range branching {
				snap[sid] = cands[sid][pIdx[sid]]
			}
			for i1 := range len(branching) {
				b1 := branching[i1]
				l1 := cands[b1]
				o1 := snap[b1]
				for _, d1 := range tripleShifts {
					k1 := pIdx[b1] + d1
					if k1 < 0 || k1 >= len(l1) {
						continue
					}
					snap[b1] = l1[k1]
					for i2 := i1 + 1; i2 < len(branching); i2++ {
						b2 := branching[i2]
						l2 := cands[b2]
						o2 := snap[b2]
						for _, d2 := range tripleShifts {
							k2 := pIdx[b2] + d2
							if k2 < 0 || k2 >= len(l2) {
								continue
							}
							snap[b2] = l2[k2]
							for i3 := i2 + 1; i3 < len(branching); i3++ {
								b3 := branching[i3]
								l3 := cands[b3]
								o3 := snap[b3]
								for _, d3 := range tripleShifts {
									k3 := pIdx[b3] + d3
									if k3 < 0 || k3 >= len(l3) {
										continue
									}
									snap[b3] = l3[k3]
									ok, exhausted, err := eval(snap)
									if err != nil || ok {
										return ok, err
									}
									if exhausted {
										return false, nil
									}
								}
								snap[b3] = o3
							}
						}
						snap[b2] = o2
					}
				}
				snap[b1] = o1
			}
		}
		return false, nil
	}

	var search func(idx int) (bool, error)
	search = func(idx int) (bool, error) {
		if idx == len(branching) {
			ok, _, err := eval(snap)
			return ok, err
		}
		sid := branching[idx]
		for _, lsn := range cands[sid] {
			snap[sid] = lsn
			ok, err := search(idx + 1)
			if err != nil || ok {
				return ok, err
			}
		}
		return false, nil
	}
	return search(0)
}

func (m *txModel) matchesComposite(obs []observation, snapByShard map[ids.ShardID]logentry.LSN, sm shardmap.Map) (bool, error) {
	src := m.compositeSource(snapByShard, sm)
	for _, o := range obs {
		res, err := runRead(o.Spec, m, src, "", o.Params)
		if sqlmodel.MissingName(err) {
			if o.Exists {
				return false, nil
			}
			continue
		}
		if _, failed := errors.AsType[*sqlmodel.FailError](err); failed {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if !o.Exists || !res.Gives(o.Rows) {
			return false, nil
		}
	}
	return true, nil
}

func (m *txModel) compositeSource(snapByShard map[ids.ShardID]logentry.LSN, sm shardmap.Map) source {
	metaLSN := snapByShard[shardmap.MetaID]
	return func(name string) (*catalog.Table, []sqlmodel.Row, error) {
		mv := m.version(name, metaLSN)
		if mv.table == nil {
			return nil, nil, fmt.Errorf("%w %s", sqlmodel.ErrNoTable, name)
		}
		// The read uses the definition of Meta, and a shard can hold its rows
		// as an older definition gives them: the rows follow the changes of
		// the definition between the two (projectRows).
		if !mv.table.HasTenant() {
			gv := m.version(name, snapByShard[shardmap.GlobalID])
			rows := gv.keyed("")
			if gv.table != nil && gv.table != mv.table {
				var err error
				if rows, err = projectKeyed(gv.table, mv.table, rows); err != nil {
					return nil, nil, err
				}
			}
			return mv.table, rows, nil
		}
		var combined []sqlmodel.Row
		for _, sid := range shardmap.DefaultDataShardIDs() {
			sv := m.version(name, snapByShard[sid])
			if sv.table == nil {
				continue
			}
			for _, row := range sv.rows {
				tn, ok := sqlmodel.RowTenant(sv.table, row)
				if !ok || tn == "" || ids.ShardID(sqlmodel.ShardOfTenant(sm, tn)) != sid {
					continue
				}
				key, err := sqlmodel.RowKey(sv.table, row)
				if err != nil {
					key = history.RowText(row)
				}
				kr := []sqlmodel.Row{{Key: key, Values: row}}
				if sv.table != mv.table {
					if kr, err = projectKeyed(sv.table, mv.table, kr); err != nil {
						return nil, nil, err
					}
				}
				combined = append(combined, kr...)
			}
		}
		slices.SortFunc(combined, func(a, b sqlmodel.Row) int { return strings.Compare(a.Key, b.Key) })
		return mv.table, combined, nil
	}
}

// skipsRows reports whether the statement s has ON ROW ERROR SKIP, and
// returns whether it has RETURNING, and whether it can leave out an input
// row without an error: ON CONFLICT DO NOTHING, DO UPDATE with WHERE, and
// ON CONFLICT IGNORE of an EMIT.
func skipsRows(s syntax.Statement) (skip, returning, leaves bool) {
	switch s := s.(type) {
	case *syntax.Insert:
		oc := s.OnConflict
		return s.OnRowErrorSkip, s.Returning != nil, oc != nil && (oc.DoNothing || oc.Where != nil)
	case *syntax.Emit:
		return s.OnRowErrorSkip, s.Returning != nil, s.Visibility != nil && s.Visibility.OnConflict == syntax.ConflictIgnore
	}
	return false, false, false
}

// unconditionalDoUpdate reports whether s is a table INSERT ... ON CONFLICT
// DO UPDATE without a WHERE clause. Every non-errored input row is newly
// inserted (changed), conflicted and changed (matched and changed), or
// conflicted and unchanged (matched), and is returned when RETURNING is set.
func unconditionalDoUpdate(s syntax.Statement) bool {
	ins, ok := s.(*syntax.Insert)
	return ok && ins.Table != nil && ins.OnConflict != nil && !ins.OnConflict.DoNothing && ins.OnConflict.Where == nil
}

// rowErrorReasons holds the reasons of the errors that ON ROW ERROR SKIP
// catches, the errors of one input row, by their names.
var rowErrorReasons = func() map[string]reasons.Error {
	out := map[string]reasons.Error{}
	for _, r := range []reasons.Error{
		reasons.InvalidValue, reasons.ValueOutOfRange, reasons.DivisionByZero, reasons.SizeLimitExceeded, reasons.TenantMismatch,
		reasons.NotNullViolation, reasons.CheckViolation, reasons.UniqueViolation, reasons.ReferenceViolation, reasons.NamedEventExists,
	} {
		out[r.Reason()] = r
	}
	return out
}()

// checkStepResults checks the rows of the RowErrors and of
// returned_row_indices of each result that the history holds, by the rules
// of the results of a statement, on every request: a statement without ON
// ROW ERROR SKIP skips no row; a statement with it skips each input row at
// most once, in the order of the rows, with an error that ON ROW ERROR SKIP
// catches, whose metadata names no step and no row, whose fields are those
// of its reason in valid UTF-8, and which fits in its limit; and a statement whose
// input rows have positions and that has RETURNING gives the input row of
// each row that it returns, in their order, and no other statement gives
// one. A statement that writes each input row that it does not skip counts
// the rows that it does not skip. A result that breaks a rule is no result
// of a run of the statement: a violation of TX-3. A replayed response of a
// batch holds the results of the send of the key that ran, whose own
// response can be lost, so the rules check it too.
func (c *TxChecker) checkStepResults() {
	for i, op := range c.ops {
		res := results(op)
		if Replayed(op) && op.Outcome == history.OK && op.Request.Method() == history.MethodExecuteTx {
			res = op.Response.Results
		}
		for j, got := range res {
			if j >= len(c.statements[i]) {
				break
			}
			steps := op.Request.Steps()
			params := steps[j].Params
			if len(steps[j].StepParams) > 0 && len(res) == len(steps) {
				var p *syntax.Parsed
				if i < len(c.parsed) && j < len(c.parsed[i]) {
					p = c.parsed[i][j]
				} else {
					p, _ = syntax.Parse(steps[j].SQL)
				}
				base := checkcore.StepScopeBase(op.Request, len(steps))
				if resolved, err := resolveParamsFromResponse(p, steps[j], res, base); err == nil {
					params = resolved
				}
			}
			if why := stepResultRules(c.statements[i][j], params, got); why != "" {
				c.add("TX-3", "the result of the statement %d of operation %d %s", j, op.ID, why)
			}
		}
	}
}

// stepResultRules says how got, the result of the statement s with the
// parameters params, breaks a rule of checkStepResults, or "".
func stepResultRules(s syntax.Statement, params []history.Value, got history.StepResult) string {
	n, indexed := sqlmodel.RowInputs(s, params)
	skip, returning, leaves := skipsRows(s)
	if !skip && len(got.RowErrors) > 0 {
		return fmt.Sprintf("has %d RowErrors, and the statement has no ON ROW ERROR SKIP", len(got.RowErrors))
	}
	skippedRows := map[uint32]bool{}
	for k, re := range got.RowErrors {
		switch {
		case int(re.RowIndex) >= n:
			return fmt.Sprintf("skips the input row %d, and the statement has %d input rows", re.RowIndex, n)
		case k > 0 && re.RowIndex <= got.RowErrors[k-1].RowIndex:
			return fmt.Sprintf("skips the input row %d after the input row %d", re.RowIndex, got.RowErrors[k-1].RowIndex)
		case rowErrorReasons[re.Reason] == (reasons.Error{}):
			return fmt.Sprintf("skips the input row %d with %s, which ON ROW ERROR SKIP does not catch", re.RowIndex, re.Reason)
		}
		if why := rowErrorFields(re); why != "" {
			return fmt.Sprintf("has the RowError of the input row %d, %s", re.RowIndex, why)
		}
		skippedRows[re.RowIndex] = true
	}
	if !indexed || !returning {
		if len(got.ReturnedRowIndices) > 0 {
			return fmt.Sprintf("gives returned_row_indices %v, and the input rows of the statement have no positions, or it has no RETURNING", got.ReturnedRowIndices)
		}
	} else {
		if len(got.ReturnedRowIndices) != len(got.Rows) {
			return fmt.Sprintf("gives %d returned_row_indices for %d rows", len(got.ReturnedRowIndices), len(got.Rows))
		}
		for k, r := range got.ReturnedRowIndices {
			switch {
			case int(r) >= n:
				return fmt.Sprintf("returns a row of the input row %d, and the statement has %d input rows", r, n)
			case k > 0 && r <= got.ReturnedRowIndices[k-1]:
				return fmt.Sprintf("returns a row of the input row %d after a row of the input row %d", r, got.ReturnedRowIndices[k-1])
			case skippedRows[r]:
				return fmt.Sprintf("returns a row of the input row %d, which it skips", r)
			}
		}
	}
	if indexed && !leaves {
		rem := uint64(n) - uint64(len(got.RowErrors))
		if unconditionalDoUpdate(s) {
			if got.ChangedCount > rem || got.MatchedCount > rem || got.MatchedCount < rem-got.ChangedCount {
				return fmt.Sprintf("gives matched_count %d and changed_count %d with %d RowErrors, and the statement has %d input rows, each of which it inserts, updates, matches unchanged, or skips", got.MatchedCount, got.ChangedCount, len(got.RowErrors), n)
			}
			if returning && uint64(len(got.Rows)) != rem {
				return fmt.Sprintf("returns %d rows with %d RowErrors, and the statement has %d input rows, each of which it returns or skips", len(got.Rows), len(got.RowErrors), n)
			}
		} else if got.ChangedCount != rem {
			return fmt.Sprintf("gives changed_count %d with %d RowErrors, and the statement has %d input rows, each of which it writes or skips", got.ChangedCount, len(got.RowErrors), n)
		}
	}
	return ""
}

// rowLimits holds the limits of a SIZE_LIMIT_EXCEEDED that ON ROW ERROR
// SKIP catches: those of the values of one input row. The limits of the
// statement, of the request, and of the response fail the statement.
var rowLimits = []string{"computed_value", "row", "event"}

// rowErrorFields says how the RowError re breaks the rules of its fields,
// or "": its metadata has no stepIndex and no rowIndex, each of its fields is
// a field of its reason, with a value of the list of the field where the
// field has one, a CHECK_VIOLATION and a UNIQUE_VIOLATION name their
// constraint, a SIZE_LIMIT_EXCEEDED names a limit of rowLimits, its message
// and metadata are valid UTF-8, and they fit in dberr.MaxBytes.
func rowErrorFields(re history.RowError) string {
	if !utf8.ValidString(re.Message) {
		return "whose message is not valid UTF-8"
	}
	size := len(re.Message)
	reason := rowErrorReasons[re.Reason]
	fields := reason.Metadata()
	for _, k := range slices.Sorted(maps.Keys(re.Metadata)) {
		v := re.Metadata[k]
		if !utf8.ValidString(k) || !utf8.ValidString(v) {
			return fmt.Sprintf("whose metadata has the key %q with the value %q, which are not valid UTF-8", k, v)
		}
		size += len(k) + len(v)
		if k == reasons.MetadataStepIndex.Name() || k == reasons.MetadataRowIndex.Name() {
			return fmt.Sprintf("whose metadata has %s", k)
		}
		at := slices.IndexFunc(fields, func(f reasons.MetadataField) bool { return f.Name() == k })
		if at < 0 {
			return fmt.Sprintf("whose metadata has %s, which is no field of %s", k, re.Reason)
		}
		if listed := fields[at].Values(); len(listed) > 0 && !slices.Contains(listed, v) {
			return fmt.Sprintf("whose metadata has %s = %q, which is not in the list of the field", k, v)
		}
	}
	if (re.Reason == reasons.CheckViolation.Reason() || re.Reason == reasons.UniqueViolation.Reason()) && re.Metadata[reasons.MetadataConstraint.Name()] == "" {
		return "which names no constraint"
	}
	if limit := re.Metadata[reasons.MetadataLimit.Name()]; re.Reason == reasons.SizeLimitExceeded.Reason() && !slices.Contains(rowLimits, limit) {
		return fmt.Sprintf("whose limit %q is no limit of the values of one input row", limit)
	}
	if size > dberr.MaxBytes {
		return fmt.Sprintf("whose message and metadata have %d bytes, more than %d", size, dberr.MaxBytes)
	}
	return ""
}

// outcomeHooks gives b the checks of the EMIT statements and of the INSERT
// INTO dead_letters() statements of a batch at a state whose leader time is
// at: the errors with which they fail, and what they give for their input
// rows.
func (c *TxChecker) outcomeHooks(b *batchRun, at time.Time, lsn logentry.LSN) {
	b.emitFails = func(s *syntax.Emit, params []history.Value, tn string) (*sqlmodel.RowOutcomes, error) {
		return c.emitFails(s, params, tn, at)
	}
	b.emitResult = func(cat *sqlmodel.Catalog, created *catalog.Table, e *syntax.Emit, params []history.Value) (*sqlmodel.Result, error) {
		return c.emitResult(cat, lsn, created, e, params)
	}
	b.dlqFails = c.dlqFails
}

func (c *TxChecker) emitResult(cat *sqlmodel.Catalog, lsn logentry.LSN, created *catalog.Table, e *syntax.Emit, params []history.Value) (*sqlmodel.Result, error) {
	evCat, err := c.eventsCatalog(cat, lsn)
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

// checkDryRuns checks each batch with dry_run that succeeded. It commits
// nothing: it has no marker, so an entry of it is an entry without a
// marker, which the checks of the entries report. Its results are those of
// its statements on one committed state that it can have read: the rows of
// RETURNING, the count, the RowErrors, and the input rows of the rows of
// each statement (entryReadDiff). Results of no such state are a violation
// of TX-4.
func (c *TxChecker) checkDryRuns() error {
	done := c.done()
	for i, op := range c.ops {
		ex, isExec := op.Request.ExecuteTx()
		if !isExec || !ex.DryRun || op.Outcome != history.OK || op.Response == nil || Replayed(op) || c.refused[i] {
			continue
		}
		names := map[string]bool{}
		for j, s := range c.statements[i] {
			tables, ok := rowStatement(s)
			if !ok {
				return fmt.Errorf("statement %d of operation %d: %w", j, op.ID, sqlmodel.NotRunForm("a dry run of a statement that reads or writes no rows"))
			}
			for _, name := range tables {
				names[name] = true
			}
		}
		lower, upper, _ := c.window(i, done)
		tables := slices.Sorted(maps.Keys(names))
		var first string
		matched := false
		for _, lsn := range c.model.tableChanges(tables, lower, upper) {
			why, err := c.dryRunAt(i, tables, lsn)
			if err != nil {
				return fmt.Errorf("operation %d: %w", op.ID, err)
			}
			if why == "" {
				matched = true
				break
			}
			if first == "" {
				first = why
			}
		}
		if !matched {
			c.add("TX-4", "the dry run of operation %d gives results that its statements give on no committed state from LSN %d to LSN %d: on the first, %s", op.ID, lower, upper, first)
		}
	}
	return nil
}

// dryRunAt says how the results of the dry run of operation i differ from
// those of its statements on the state at lsn of the tables, or "".
func (c *TxChecker) dryRunAt(i int, tables []string, lsn logentry.LSN) (string, error) {
	op := c.ops[i]
	st, err := c.model.stateAt(tables, lsn)
	if err != nil {
		return "", err
	}
	opTn, _ := op.Request.Tenant.Get()
	b := newBatchRun(st, &entryChanges{}, opTn)
	c.outcomeHooks(b, c.leaderTime[lsn], lsn)
	got := op.Response.Results
	steps := op.Request.Steps()
	prior := make([]sqlmodel.Result, len(c.statements[i]))
	for j, s := range c.statements[i] {
		var p *syntax.Parsed
		if i < len(c.parsed) && j < len(c.parsed[i]) {
			p = c.parsed[i][j]
		}
		stmt, params, ra, rerr := resolveOpStep(b.catalog(), op.Request, p, s, steps[j], j, prior)
		if rerr != nil {
			return fmt.Sprintf("its statement %d fails: %v", j, rerr), nil
		}
		res, err := b.run(stmt, params)
		rows := b.takeOutcomes()
		last := b.takeLastResult()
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
			m, ch, ok := modelCount(res, rows)
			if !ok && last != nil {
				m, ch, ok = last.MatchedCount, last.ChangedCount, true
			}
			if ok {
				if ref := resolved.Check(m, ch); ref != nil {
					return fmt.Sprintf("its statement %d fails: %v", j, ref), nil
				}
			}
		}
		if j >= len(got) {
			return fmt.Sprintf("it has no result of its statement %d", j), nil
		}
		if why := entryReadDiff(op.Request.Method(), entryReadCheck{Step: j, What: "statement", Res: res, Rows: rows}, got[j]); why != "" {
			return fmt.Sprintf("its statement %d, %s", j, why), nil
		}
	}
	return "", nil
}
