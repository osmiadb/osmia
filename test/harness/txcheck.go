package harness

import (
	"bytes"
	"cmp"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/node"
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
func CheckTransactions(ops []Op, commits []Commit) ([]Violation, error) {
	c, err := checkTransactions(ops, commits)
	if err != nil {
		return nil, err
	}
	return c.violations, nil
}

// checkTransactions runs the checks of CheckTransactions, and returns the
// checker with what it read.
func checkTransactions(ops []Op, commits []Commit) (*txChecker, error) {
	return checkTransactionsMulti(ops, commits, nil)
}

func checkTransactionsMulti(ops []Op, commits []Commit, shardOf map[logentry.LSN]string) (*txChecker, error) {
	return checkRunTransactions(ops, commits, shardOf, nil)
}

// checkRunTransactions runs the checks of CheckTransactions on the history
// ops and the commits of a run on the shards of shardOf, with the record of
// the Consumers consumes, and returns the checker.
func checkRunTransactions(ops []Op, commits []Commit, shardOf map[logentry.LSN]string, consumes []ConsumeRecord) (*txChecker, error) {
	c := &txChecker{
		ops: ops, model: newTxModel(), byMarker: map[int64]int{}, marker: make([]int64, len(ops)), committed: map[int][]logentry.LSN{},
		leaderTime: map[logentry.LSN]time.Time{}, genRows: map[logentry.LSN][]genRow{}, numbers: map[logentry.LSN]map[string][]Value{},
		given: map[string]map[string]logentry.LSN{}, autoCounters: map[string]uint64{}, rowIDCounters: map[string]uint64{}, usedRowIDs: map[string]map[uint64]logentry.LSN{},
		skipSerial: map[logentry.LSN]bool{}, multiAssigned: map[logentry.LSN]bool{}, sendsOf: map[logentry.LSN][]int{},
		matchedLSN: map[int]logentry.LSN{},
		scenes:     Scenes{SceneManagerAndReports: 0, SceneEqualNumbers: 0, SceneInteractiveSameSnapshotPagination: 0},
		multiShard: shardOf != nil, shardOf: shardOf, streams: newStreamChecker(), consumers: newConsumerChecker(), schedules: newScheduleChecker(), consumes: consumes,
		boundSteps: map[logentry.LSN][]Step{}, nowOrigins: map[logentry.LSN][]Value{},
		maxSharedLSN: map[string]logentry.LSN{}, sharedLinearize: map[logentry.LSN]logentry.LSN{},
		sharedSeen: map[logentry.LSN]logentry.LSN{}, shardCausalFloor: map[logentry.LSN]logentry.LSN{},
		matchedSharedSnap: map[int]sharedSnap{},
		metaChanged:       map[logentry.LSN]*objectScope{}, commitScope: map[logentry.LSN]*objectScope{},
	}
	if err := c.readRequests(); err != nil {
		return nil, err
	}
	if err := c.countRecordCommits(commits); err != nil {
		return nil, err
	}
	c.readSettlements(consumes)
	for _, cm := range commits {
		if err := c.apply(cm); err != nil {
			return nil, err
		}
	}
	if len(c.sharedLinearize) > 0 {
		var committed []logentry.LSN
		for _, lsn := range c.lsns {
			if _, ok := c.commitOp[lsn]; ok && !c.skipSerial[lsn] {
				committed = append(committed, lsn)
			}
		}
		if _, ok := c.reorderSharedCommits(committed); !ok {
			c.add("TX-3", "%v", errSharedOrderCycle)
		}
	}
	c.assignMultiCommitOps()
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
	c.checkConsumerEnds()
	c.checkScheduleEnds()
	c.checkConsumerReads()
	c.countConsumerScenes()
	c.countTenantTypeScenes()
	return c, nil
}

// txChecker holds what CheckTransactions has read so far.
type txChecker struct {
	ops   []Op
	model *txModel
	// statements holds the parsed statements of the request of each
	// operation.
	statements [][]syntax.Statement
	// refused holds the operations with a statement that the server
	// refuses before it runs for the parameters of the request
	// (resolveDynamic), or by the rules of staticRefusal.
	// staticRefused holds why the rules of staticRefusal refuse each of the
	// latter.
	refused       map[int]bool
	staticRefused map[int]refusal
	// marker holds the marker of each operation, or 0 for an operation
	// without one, and byMarker the operation of each marker.
	marker   []int64
	byMarker map[int64]int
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
	// group holds the group of the idempotency key of each operation, or -1
	// for an operation without a key, and groups the groups (keycheck.go).
	group  []int
	groups []keyGroup
	// numbers holds the numbers of the counters of the AUTO_INCREMENT
	// columns that each committed entry of a batch gave (recordNumbers),
	// given holds the LSN of the commit of each number that each counter
	// gave, by the key of the counter and the text of the number, and
	// autoCounters holds the latest committed value of each AUTO_INCREMENT
	// counter key until a TableDeleteRange removes it.
	numbers      map[logentry.LSN]map[string][]Value
	given        map[string]map[string]logentry.LSN
	autoCounters map[string]uint64
	// rowIDCounters tracks the latest committed highest_row_id per
	// row_id_counter key, and usedRowIDs tracks every committed newly allocated
	// row_id per row_id_counter key until a TableDeleteRange removes that
	// counter (DROP TABLE or PURGE TENANT).
	rowIDCounters map[string]uint64
	usedRowIDs    map[string]map[uint64]logentry.LSN
	// scenes holds the scenes of the keys and of the rules of the tables.
	scenes     Scenes
	violations []Violation
	multiShard bool
	shardOf    map[logentry.LSN]string
	// streams holds what the checks of the Streams read (streamcheck.go),
	// and consumers what the checks of the Consumers read, with the record
	// of the Consumers consumes (consumercheck.go).
	streams   *streamChecker
	consumers *consumerChecker
	consumes  []ConsumeRecord
	// schedules holds what the checks of the Schedules read
	// (schedulecheck.go).
	schedules *scheduleChecker
	// boundSteps holds the statements, with the names before the renames
	// after its start put in place, of each commit of a transaction that
	// ran across RENAME TO or RENAME COLUMN, and nowOrigins the values of
	// the rows from before each column that the ALTER TABLE statements of a
	// commit added with the DEFAULT NOW(), in their order (alterexec.go).
	boundSteps map[logentry.LSN][]Step
	nowOrigins map[logentry.LSN][]Value
	// Cross-shard SHARED linearizability tracking: metaLSNs and shard0LSNs list
	// catalog-changing Meta and Shard 0 commits in order, maxSharedLSN tracks
	// the lower bound of Shard 0 state seen per Data Shard, shardCausalFloor
	// records the Shard 0 causal floor at each Data Shard commit LSN,
	// sharedLinearize records Data Shard commits that linearized against an
	// earlier Shard 0 state before a concurrent Shard 0 commit, sharedSeen
	// records the Shard 0 state observed by each SHARED-reading Data Shard
	// commit, matchedSharedSnap records the matched (meta, tenant, shard0)
	// snapshot for tenanted reads that matched via matchTenantSharedIn, and
	// metaChanged / commitScope record catalog objects modified by Meta commits
	// and touched by non-Meta commits.
	metaLSNs          []logentry.LSN
	shard0LSNs        []logentry.LSN
	maxSharedLSN      map[string]logentry.LSN
	shardCausalFloor  map[logentry.LSN]logentry.LSN
	sharedLinearize   map[logentry.LSN]logentry.LSN
	sharedSeen        map[logentry.LSN]logentry.LSN
	matchedSharedSnap map[int]sharedSnap
	metaChanged       map[logentry.LSN]*objectScope
	commitScope       map[logentry.LSN]*objectScope
}

func (c *txChecker) add(invariant, format string, args ...any) {
	c.violations = append(c.violations, Violation{Check: CheckNameHistory, Invariant: invariant, Message: fmt.Sprintf(format, args...)})
}

// readRequests parses the statements of each request, and finds the marker
// of each batch.
func (c *txChecker) readRequests() error {
	c.statements = make([][]syntax.Statement, len(c.ops))
	c.refused, c.staticRefused = map[int]bool{}, map[int]refusal{}
	c.commitOp = map[logentry.LSN]int{}
	for i, op := range c.ops {
		if op.Request == nil {
			return fmt.Errorf("operation %d sent no request to a server", op.ID)
		}
		for j, s := range op.Request.Steps {
			p, perr := syntax.Parse(s.SQL)
			if perr != nil {
				return fmt.Errorf("statement %d of operation %d does not parse: %w", j, op.ID, perr)
			}
			if !stepParamsMatch(p, len(s.Params)) {
				return fmt.Errorf("statement %d of operation %d has the parameters %v, and the request gives %d values", j, op.ID, p.ParamNames, len(s.Params))
			}
			if err := resolveDynamic(s.SQL, p, s.Params); errors.Is(err, errRefused) {
				c.checkRefused(i, op, j, err)
			} else if err != nil {
				return fmt.Errorf("statement %d of operation %d: %w", j, op.ID, err)
			}
			c.statements[i] = append(c.statements[i], p.Statement)
			m, ok, err := markerOf(p.Statement, s.Params)
			if err != nil {
				return fmt.Errorf("statement %d of operation %d: %w", j, op.ID, err)
			}
			if !ok {
				continue
			}
			if c.marker[i] != 0 {
				return fmt.Errorf("operation %d inserts two markers", op.ID)
			}
			c.marker[i] = m
			if op.Request.Key != "" {
				// The sends of a key share the marker (groupKeys).
				continue
			}
			if prev, dup := c.byMarker[m]; dup {
				return fmt.Errorf("operations %d and %d have the same marker %d", c.ops[prev].ID, op.ID, m)
			}
			c.byMarker[m] = i
		}
		if c.marker[i] == 0 && op.Request.Tenant == "" {
			if m, ok := parseDDLMarker(op.Request.Key); ok {
				c.marker[i] = m
			}
		}
		if op.Request.Method == MethodQuery && c.marker[i] != 0 {
			return fmt.Errorf("operation %d is a Query with a marker", op.ID)
		}
		if op.Code == codeInternal {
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
func (c *txChecker) checkStaticRefused(i int, op Op, why, inv string) {
	c.refused[i] = true
	c.staticRefused[i] = refusal{why: why, inv: inv}
	if op.Outcome != OK || replayed(op) {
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
func (c *txChecker) checkRefused(i int, op Op, j int, err error) {
	c.refused[i] = true
	if op.Response != nil && op.Response.Replayed {
		return
	}
	want, _ := refusedReason(err)
	switch {
	case op.Outcome == OK:
		c.add("TX-3", "operation %d succeeded, and %v in its statement %d", op.ID, err, j)
	case op.Outcome == Fail && op.Reason != want && (op.Reason == reasons.InvalidRequest.Reason() || failureOf(op.Reason) != 0):
		c.add("TX-4", "operation %d failed with %q, and %v in its statement %d", op.ID, describeError(op), err, j)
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
func (c *txChecker) checkForced() {
	for i, op := range c.ops {
		end, ok := forcedRunOf(c.ops, i)
		switch {
		case !ok:
		case (op.Request.Forced == ForcedGlobalBeforeRead || op.Request.Forced == ForcedGlobalBetweenRead) && end == reasons.TxConflict.Reason() && !c.sharedConflictCause(i):
			c.add("TX-3", "operation %d, a Transaction with the tenant %s whose client sent a batch without a tenant that wrote only a GLOBAL table (%s), failed with TX_CONFLICT, and no other request in its time changed a definition, wrote %s, or wrote its tenant", op.ID, op.Request.Tenant, op.Request.Forced, ktShx)
		case op.Request.Forced == ForcedOptionalOmitted && end == reasons.TxConflict.Reason():
			c.add("TX-3", "operation %d, a Transaction whose OPTIONAL term on an indexed column the request left out, failed with TX_CONFLICT after a batch changed that column of a row outside its range: the term records no read", op.ID)
		case op.Request.Forced == ForcedOptionalActive && end == committed:
			c.add("TX-3", "operation %d, a Transaction that read the rows of an OPTIONAL term that the request gave, committed after a batch gave a row the value of the term", op.ID)
		}
	}
}

// sharedConflictCause reports whether a request other than operation i, a
// Transaction of Request.Forced, and its batch can make it conflict: a
// request in the time of the Transaction that changes a definition, that
// writes ktShx, which the Transaction reads, or that has its tenant. A
// PAUSE or a RESUME of the controller of the pauses (consumercontrol.go)
// that can have run in that time changes a definition too: Control commits
// the catalog and catches the Data Shards up.
func (c *txChecker) sharedConflictCause(i int) bool {
	tx := c.ops[i]
	if slices.ContainsFunc(c.consumes, func(rc ConsumeRecord) bool {
		return rc.Kind == ConsumeControl && rc.Control != nil && rc.Control.Outcome != Fail && (tx.Ended < 0 || rc.Control.Invoked < tx.Ended) && rc.At > tx.Invoked
	}) {
		return true
	}
	for j, op := range c.ops {
		if j == i || op.Request == nil || op.Invoked >= tx.Ended || (op.Ended >= 0 && op.Ended <= tx.Invoked) {
			continue
		}
		if op.Worker == tx.Worker && op.Request.Tenant == "" {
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
			if name, _ := writtenTable(s); name == ktShx {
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
func (c *txChecker) checkAsserts() {
	for _, op := range c.ops {
		if op.Outcome != OK || op.Response == nil || op.Response.Replayed {
			continue
		}
		for j, st := range op.Request.Steps {
			if st.Assert == nil || j >= len(op.Response.Results) {
				continue
			}
			if n := op.Response.Results[j].Count; !st.Assert.holds(n) {
				c.add("TX-3", "operation %d succeeded, and its statement %d has the count %d, which does not pass its assert %s %d", op.ID, j, n, st.Assert.Kind, st.Assert.N)
			}
		}
	}
}

// checkReadOnly checks the read_only batches: each reads one snapshot and
// records no read, so none fails with TX_CONFLICT. A read_only
// Transaction can fail with TX_CONFLICT after a change of a SHARED table or
// of the catalog, which the load makes, so the check leaves it out.
func (c *txChecker) checkReadOnly() {
	for _, op := range c.ops {
		if op.Request.ReadOnly && op.Request.Method == MethodExecuteTx && op.Reason == reasons.TxConflict.Reason() {
			c.add("TX-3", "operation %d, a read_only batch, failed with TX_CONFLICT: it records no read", op.ID)
		}
	}
}

// markerOf returns the marker that the statement s with the parameters
// params inserts into markerTable or a table of tenantMarkerTables, and
// false otherwise.
func markerOf(s syntax.Statement, params []Value) (int64, bool, error) {
	ins, ok := s.(*syntax.Insert)
	if !ok {
		return 0, false, nil
	}
	if ins.Table == nil {
		return 0, false, nil
	}
	name := ins.Table.Name.Name
	if !isMarkerTable(name) {
		return 0, false, nil
	}
	colIdx := 0
	if name != markerTable && len(ins.Columns) == 2 {
		colIdx = 1
	}
	if len(ins.Values) != 1 || len(ins.Values[0]) <= colIdx {
		return 0, false, errors.New("the insert of a marker has not the marker value")
	}
	p, ok := ins.Values[0][colIdx].(*syntax.Param)
	var v Value
	if ok {
		v, ok = paramOf(params, p)
	}
	if !ok || v.Int64 == nil || *v.Int64 <= 0 {
		return 0, false, errors.New("the insert of a marker has no parameter with a positive INT64")
	}
	return *v.Int64, true, nil
}

// apply checks the commit cm against the batch of its marker, and applies it
// to the model.
func (c *txChecker) apply(cm Commit) error {
	e, err := logentry.DecodeEntry(cm.LSN, cm.Data)
	if err != nil {
		return fmt.Errorf("decode the committed entry at LSN %d: %w", cm.LSN, err)
	}
	c.lsns = append(c.lsns, cm.LSN)
	c.leaderTime[cm.LSN] = e.LeaderTime
	ch, err := c.model.decode(e)
	if err != nil {
		return fmt.Errorf("the committed entry at LSN %d: %w", cm.LSN, err)
	}
	if e.CatalogVersion > 0 && c.shardOf[cm.LSN] != shardmap.MetaID {
		// The entry that catches a Data Shard up with a version of the
		// catalog of Meta, which the checks of the catalog check
		// (CheckCatalogSync). Only the checks of the Schedules read it.
		return c.applySchedules(cm.LSN, -1, ch)
	}
	if rows := genRows(c.model, ch); len(rows) > 0 {
		c.genRows[cm.LSN] = rows
	}
	c.violations = append(c.violations, entryRowViolations(cm.LSN, ch)...)
	for _, key := range ch.orphans {
		id, err := rowTable(key)
		if err != nil {
			return fmt.Errorf("the committed entry at LSN %d: %w", cm.LSN, err)
		}
		c.violations = append(c.violations, stateViolation("the committed entry at LSN %d writes the row %x of the table %d, which has no descriptor", cm.LSN, key, id))
	}
	var numbers map[string][]Value
	markers := ch.markers(c.model)
	if len(markers) == 1 {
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
		i, ok := c.byMarker[markers[0]]
		if !ok {
			c.add("TX-2", "the committed entry at LSN %d has the marker %d, which no request of the history inserts", cm.LSN, markers[0])
			break
		}
		for _, j := range c.sends(i) {
			c.committed[j] = append(c.committed[j], cm.LSN)
		}
		c.commitOp[cm.LSN] = i
		batch = i
		if c.multiShard {
			switch sid := c.shardOf[cm.LSN]; sid {
			case shardmap.MetaID:
				if slices.ContainsFunc(e.Mutations, logentry.ChangesCatalog) {
					c.metaLSNs = append(c.metaLSNs, cm.LSN)
					c.metaChanged[cm.LSN] = c.extractMetaScope(ch)
				}
			case shardmap.GlobalID:
				c.shard0LSNs = append(c.shard0LSNs, cm.LSN)
				c.commitScope[cm.LSN] = c.extractCommitScope(i, c.statements[i], ch)
			default:
				if sid != "" {
					c.maxSharedLSN[sid] = max(c.maxSharedLSN[sid], c.lowerShard0By(c.committerStart(i)))
					c.commitScope[cm.LSN] = c.extractCommitScope(i, c.statements[i], ch)
				}
			}
		}
		_, isDDL := parseDDLMarker(c.ops[i].Request.Key)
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
				c.shardCausalFloor[cm.LSN] = c.maxSharedLSN[sid]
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
	if err := c.applyConsumers(cm.LSN, batch, ch); err != nil {
		return err
	}
	if err := c.applySchedules(cm.LSN, batch, ch); err != nil {
		return err
	}
	if err := c.model.apply(cm.LSN, ch); err != nil {
		return err
	}
	if len(numbers) > 0 && equalNumbers(c.model, numbers) {
		c.scenes[SceneEqualNumbers]++
	}
	return nil
}

// checkOutcomes checks the commits of the marker of each batch against its
// outcome. The commit of the marker of a key belongs to one of its sends, so
// a send of a key that failed can have its marker committed by another.
func (c *txChecker) checkOutcomes() {
	reported := map[int]bool{}
	for i, op := range c.ops {
		if c.marker[i] == 0 {
			continue
		}
		at, g := c.committed[i], c.group[i]
		switch {
		case len(at) > 1 && g >= 0:
			if !reported[g] && c.committedWithoutReset(c.groups[g], at) {
				c.add("TX-6", "the marker %d of the key %q of the tenant %q is committed %d times, at the LSNs %v", c.marker[i], op.Request.Key, op.Request.Tenant, len(at), at)
			}
			reported[g] = true
		case len(at) > 1:
			c.add("TX-2", "the marker %d of operation %d is committed %d times, at the LSNs %v", c.marker[i], op.ID, len(at), at)
		case op.Outcome == Fail && len(at) > 0 && (g < 0 || !c.canCommit(g)):
			c.add("TX-2", "operation %d failed with %s, and its marker %d is committed at LSN %d", op.ID, describeError(op), c.marker[i], at[0])
		case op.Outcome == OK && len(at) == 0 && replayed(op):
			c.add("TX-6", "operation %d got the first response of its key %q replayed, and its marker %d is not committed", op.ID, op.Request.Key, c.marker[i])
		case op.Outcome == OK && len(at) == 0:
			c.add("TX-1", "operation %d succeeded, and its marker %d is not committed", op.ID, c.marker[i])
		}
	}
}

// entryReadCheck holds a read or RETURNING result produced by re-executing
// step of op at lsn against the model before lsn, checked against the client
// response after all commits and multi-commit assignments are resolved.
type entryReadCheck struct {
	lsn  logentry.LSN
	op   int
	step int
	what string
	res  *relation
	// rows is what the model gives for the input rows of a statement whose
	// input rows have positions, or nil.
	rows *rowOutcomes
}

// countMismatch reports whether got, the result of a statement of a request
// of the method, has another count than the rows of res, the result of the
// statement on the model, and returns that number of rows. The count of a
// statement with rows is the number of the rows: the rows that a read
// returns, and the rows that a write with RETURNING inserts, updates, or
// removes. A Query has no count.
func countMismatch(method string, got StepResult, res *relation) (uint64, bool) {
	if method == MethodQuery {
		return 0, false
	}
	n := uint64(res.shown())
	return n, got.Count != n
}

// modelCount returns the count that the statement whose result on the
// model is res, with the outcomes rows of its input rows, has, and false
// when the model does not give it: a statement without rows and without
// such outcomes.
func modelCount(res *relation, rows *rowOutcomes) (uint64, bool) {
	if rows != nil {
		return rows.count, true
	}
	if res == nil {
		return 0, false
	}
	return uint64(res.shown()), true
}

// entryPageCheck holds a paginated read produced by re-executing step of op at
// lsn against the model before lsn, checked against the client response after
// token boundaries and multi-commit assignments are resolved.
type entryPageCheck struct {
	lsn      logentry.LSN
	op       int
	step     int
	stepSpec Step
	ps       pagedRelation
}

// committedWithoutReset reports whether at holds two commits that are not
// separated by either a committed PURGE TENANT of kg.tenant or the expiry of
// kg.ttl between commit leader times.
func (c *txChecker) committedWithoutReset(kg keyGroup, at []logentry.LSN) bool {
	if len(at) <= 1 {
		return false
	}
	for k := range len(at) - 1 {
		if kg.tenant != "" {
			if purged := c.purgeAfter(kg.tenant, at[k]); purged > 0 && purged < at[k+1] {
				continue
			}
		}
		if kg.ttl > 0 && !c.leaderTime[at[k+1]].Before(c.leaderTime[at[k]].Add(kg.ttl)) {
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
		len(ch.streams) == 0 && len(ch.streamNames) == 0 && len(ch.queues) == 0 && len(ch.events) == 0
}

// assignMultiCommitOps matches each committed LSN of a key group that committed
// multiple times across PURGE TENANT calls or TTL expiries to the send in the
// group whose execution window bounds that commit. When two matches give a
// commit other sends, the history does not tell which send made it, and
// sendsOf keeps the sends that can have made each commit of the group, so
// that the serial run finds the match from the results.
func (c *txChecker) assignMultiCommitOps() {
	for _, kg := range c.groups {
		at := c.committed[kg.ops[0]]
		if len(at) <= 1 || c.committedWithoutReset(kg, at) {
			continue
		}
		var eligible []int
		reqOK := map[int]bool{}
		for _, i := range kg.ops {
			op := c.ops[i]
			if replayed(op) || !c.sentMarker(i) || (op.Outcome != OK && op.Outcome != Unknown) {
				continue
			}
			eligible = append(eligible, i)
			if op.Outcome == OK {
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
					if len(c.committed[d]) != 1 || replayed(dop) {
						continue
					}
					if g := c.group[d]; g >= 0 && c.executor(g) != d {
						continue
					} else if g < 0 && dop.Outcome != OK {
						continue
					}
					dlsn := c.committed[d][0]
					if c.multiShard && c.shardOf[dlsn] != c.shardOf[lsn] {
						continue
					}
					if dop.Outcome == OK && dop.Ended >= 0 && dop.Ended < op.Invoked && dlsn > before {
						before = dlsn
					}
					if op.Outcome == OK && op.Ended >= 0 && dop.Invoked > op.Ended && (after == 0 || dlsn < after) {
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

func (c *txChecker) hasReplayBefore(kg keyGroup, invoked int) bool {
	for _, r := range kg.ops {
		rop := c.ops[r]
		if replayed(rop) && rop.Ended >= 0 && rop.Ended < invoked {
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
func matchSends(ops []Op, candidates [][]int, reqOK map[int]bool, fits func(k, i int) bool) ([]int, bool) {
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
				if ops[i].Outcome == OK && ops[i].Ended >= 0 && ops[i].Ended < ops[cur[prev]].Invoked {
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

func (c *txChecker) assignMultiCommitGreedy(at []logentry.LSN, candidates [][]int) {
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
			if c.ops[i].Outcome == OK {
				picked = i
				break
			}
		}
		c.commitOp[lsn] = picked
		c.multiAssigned[lsn] = true
		claimed[picked] = true
	}
}

// describeError returns the reason or the code of the error of op, or how
// a Transaction without either ended.
func describeError(op Op) string {
	switch {
	case op.Reason != "":
		return op.Reason
	case op.Code != "":
		return "the code " + op.Code
	case op.Finish == FinishRollback:
		return "its RollbackTx"
	case op.Cut:
		return "a cut of its connection before CommitTx"
	}
	return op.Error
}

// results returns the results that the client of op got for its statements,
// in their order: of a batch or a Query that succeeded, and of a
// Transaction whatever its outcome. A replayed response holds the results
// of another send of the key, which the checks of the keys compare.
func results(op Op) []StepResult {
	if op.Response == nil || replayed(op) || op.Outcome != OK && op.Request.Method != MethodTransaction {
		return nil
	}
	return op.Response.Results
}

// commitResults returns the send that made the commit at lsn of the marker
// of operation op, and the results of its statements: those of op, or for a
// key, those of entryResults, or for a key that committed more than once,
// those of the send that assignMultiCommitOps gave the commit. It returns
// false when the history does not tell which send of such a key made the
// commit. It runs after assignMultiCommitOps.
func (c *txChecker) commitResults(lsn logentry.LSN, op int) (int, []StepResult, bool) {
	switch {
	case c.group[op] < 0:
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
func (c *txChecker) checkEntryReads() {
	for _, rc := range c.entryReads {
		opIdx, got, ok := c.commitResults(rc.lsn, rc.op)
		if !ok || rc.step >= len(got) {
			continue
		}
		if why := entryReadDiff(c.ops[opIdx].Request.Method, rc, got[rc.step]); why != "" {
			c.add("TX-3", "the committed entry at LSN %d of the transaction of operation %d has its %s %d, %s", rc.lsn, c.ops[opIdx].ID, rc.what, rc.step, why)
		}
	}
	stepBoundsByLSN := map[logentry.LSN]map[string]pageBoundary{}
	for _, pc := range c.entryPages {
		opIdx, got, ok := c.commitResults(pc.lsn, pc.op)
		if !ok || pc.step >= len(got) {
			continue
		}
		sb := stepBoundsByLSN[pc.lsn]
		if sb == nil {
			sb = map[string]pageBoundary{}
			stepBoundsByLSN[pc.lsn] = sb
		}
		var b *pageBoundary
		if pc.stepSpec.PageToken != "" {
			if tb, found := sb[pc.stepSpec.PageToken]; found {
				b = &tb
			} else if tb, found := c.tokenBounds[pc.stepSpec.PageToken]; found {
				b = &tb
			}
		}
		mismatch, err := matchPageResult(pc.ps, pc.stepSpec, got[pc.step], c.ops[opIdx].Request.Method, b, sb)
		if err != nil {
			c.add("TX-3", "the committed entry at LSN %d of the transaction of operation %d has paginated read %d that cannot be verified: %v", pc.lsn, c.ops[opIdx].ID, pc.step, err)
			continue
		}
		if mismatch != "" {
			c.add("TX-3", "the committed entry at LSN %d of the transaction of operation %d has paginated read %d, which disagrees with the state before the entry: %s", pc.lsn, c.ops[opIdx].ID, pc.step, mismatch)
		}
	}
}

// entryReadDiff says how got, the result of the statement of rc in a
// request of the method, differs from what the model gives for it on the
// state before the entry, or "".
func entryReadDiff(method string, rc entryReadCheck, got StepResult) string {
	if rc.rows != nil {
		if why := rc.rows.diff(got); why != "" {
			return "which " + why + " before the entry"
		}
	}
	if rc.res != nil {
		if seen := resultSet(got.Rows); !rc.res.gives(seen) {
			return "which returned other rows than the state before the entry has: " + describeRowDiff("the "+rc.what, seen, "the state", rowSet(rc.res.rows))
		}
		if n, ok := countMismatch(method, got, rc.res); ok {
			return fmt.Sprintf("which returned the count %d, and the state before the entry gives %d rows", got.Count, n)
		}
	}
	return ""
}

// checkEntry checks the entry at lsn with the changes ch against the
// statements of the batch of operation i, which run on the state before the
// entry. The entry has exactly the writes of the statements: a write that
// the entry lacks or has more is a violation of TX-2. A statement that fails
// on that state, and a write of another value, are violations of TX-3: the
// batch does not give the result of the run of the batches one at a time, in
// the commit order. checkEntry returns an error for a statement that the
// checks do not run.
func (c *txChecker) checkEntry(lsn logentry.LSN, i int, ch *entryChanges) error {
	before := c.markChecks()
	if err := c.checkEntryAs(lsn, i, ch, c.statements[i], c.ops[i].Request.Steps, 0); err != nil {
		return err
	}
	if c.clean(before) && c.entryReadsMatch(before, i) {
		return c.recordSharedSeen(lsn, c.statements[i], 0, c.sameResultsAt(lsn, i, ch, c.statements[i], c.ops[i].Request.Steps, before))
	}
	if c.multiShard {
		if sid := c.shardOf[lsn]; sid != "" && sid != shardmap.MetaID && sid != shardmap.GlobalID && c.opReadsShared(i) {
			for _, s0 := range c.sharedCommitCandidates(sid, lsn) {
				c.resetChecks(before, lsn)
				if err := c.checkEntryAs(lsn, i, ch, c.statements[i], c.ops[i].Request.Steps, s0); err != nil {
					return err
				}
				if c.clean(before) && c.entryReadsMatch(before, i) {
					return c.recordSharedSeen(lsn, c.statements[i], s0, nil)
				}
			}
		}
	}
	for _, names := range c.renameCandidates(i, lsn) {
		steps := renameSteps(c.ops[i].Request.Steps, names)
		stmts := make([]syntax.Statement, len(steps))
		for j, st := range steps {
			p, perr := syntax.Parse(st.SQL)
			if perr != nil {
				return fmt.Errorf("statement %d of operation %d with the names %v: %w", j, c.ops[i].ID, names, perr)
			}
			if err := resolveDynamic(st.SQL, p, st.Params); err != nil {
				return fmt.Errorf("statement %d of operation %d with the names %v: %w", j, c.ops[i].ID, names, err)
			}
			stmts[j] = p.Statement
		}
		c.resetChecks(before, lsn)
		if err := c.checkEntryAs(lsn, i, ch, stmts, steps, 0); err != nil {
			return err
		}
		if c.clean(before) && c.entryReadsMatch(before, i) {
			c.boundSteps[lsn] = steps
			if _, ok := c.commitScope[lsn]; ok {
				c.commitScope[lsn] = c.extractCommitScope(i, stmts, ch)
			}
			return c.recordSharedSeen(lsn, stmts, 0, c.sameResultsAt(lsn, i, ch, stmts, steps, before))
		}
	}
	c.resetChecks(before, lsn)
	return c.checkEntryAs(lsn, i, ch, c.statements[i], c.ops[i].Request.Steps, 0)
}

// sameResultsAt returns a function that reports whether the statements stmts
// of operation i, whose steps are steps, run on the state before the entry at
// lsn with the reads of SHARED tables on the Shard 0 state at a given LSN,
// give the changes ch of the entry, and the results that the checks after
// before found for them on the state before the entry. The function takes
// back what its run of the checks finds.
func (c *txChecker) sameResultsAt(lsn logentry.LSN, i int, ch *entryChanges, stmts []syntax.Statement, steps []Step, before checkMark) func(logentry.LSN) (bool, error) {
	return func(sharedLSN logentry.LSN) (bool, error) {
		found := c.markChecks()
		origins, hadOrigins := c.nowOrigins[lsn]
		defer func() {
			c.resetChecks(found, lsn)
			if hadOrigins {
				c.nowOrigins[lsn] = origins
			}
		}()
		if err := c.checkEntryAs(lsn, i, ch, stmts, steps, sharedLSN); err != nil {
			return false, err
		}
		sameRead := func(a, b entryReadCheck) bool {
			return a.step == b.step && reflect.DeepEqual(a.res, b.res) && reflect.DeepEqual(a.rows, b.rows)
		}
		samePage := func(a, b entryPageCheck) bool { return a.step == b.step && reflect.DeepEqual(a.ps, b.ps) }
		return c.clean(found) &&
			slices.EqualFunc(c.entryReads[before.reads:found.reads], c.entryReads[found.reads:], sameRead) &&
			slices.EqualFunc(c.entryPages[before.pages:found.pages], c.entryPages[found.pages:], samePage), nil
	}
}

// earliestSharedFit returns the earliest Shard 0 state, from seen back to
// the lower bound of the commit at lsn on the Data Shard sid, on which fits
// reports that the commit gives the same results as on seen, with each Shard
// 0 state between them as well. The reads of the commit fix
// only the rows that they read, so a change of another row of a SHARED table
// does not order the commit after the change. The states differ only where a
// version of one of the SHARED tables names starts, so earliestSharedFit
// runs fits once on each such state, from the newest back, and on no state
// for names nil. It stops at the first state that does not fit, and returns
// the last state that fit. The states that it runs on are those of the
// changes of the SHARED tables that the commit reads while the commit runs.
// The lower bound is the one of sharedFloor.
func (c *txChecker) earliestSharedFit(sid string, lsn, seen logentry.LSN, names []string, fits func(logentry.LSN) (bool, error)) (logentry.LSN, error) {
	floor := c.sharedFloor(sid, lsn)
	var starts []logentry.LSN
	for _, name := range names {
		for _, v := range c.model.versions[name] {
			if v.lsn > floor && v.lsn <= seen {
				starts = append(starts, v.lsn)
			}
		}
	}
	slices.Sort(starts)
	starts = slices.Compact(starts)
	slices.Reverse(starts)
	low := seen
	for k := range starts {
		s0 := floor
		if k+1 < len(starts) {
			s0 = starts[k+1]
		}
		if s0 == 0 || slices.ContainsFunc(names, func(name string) bool {
			v := c.model.version(name, s0)
			return v.table == nil || !v.table.Shared
		}) {
			break
		}
		ok, err := fits(s0)
		if err != nil || !ok {
			return low, err
		}
		low = s0
	}
	return low, nil
}

// committerStart returns the index in the history of the start of the send
// that made the commit of operation i: the send of its key that ran and
// committed, when its key commits once in the run and the history shows
// which send made that commit (executor), and otherwise the earliest send of
// its marker (started), any of which can have made it. A key that commits
// again after PURGE TENANT or the end of its TTL has a commit of each of
// several sends, and the one send that executor gives made only one of them.
func (c *txChecker) committerStart(i int) int {
	if g := c.group[i]; g >= 0 && c.groups[g].recordCommits == 1 {
		if e := c.executor(g); e >= 0 {
			return c.ops[e].Invoked
		}
	}
	return c.started(i)
}

// checkMark is how far the checks went: the numbers of the violations and
// of the reads that they found, and the counts of the scenes.
type checkMark struct {
	violations, reads, pages int
	scenes                   Scenes
}

// markChecks returns how far the checks went.
func (c *txChecker) markChecks() checkMark {
	return checkMark{violations: len(c.violations), reads: len(c.entryReads), pages: len(c.entryPages), scenes: maps.Clone(c.scenes)}
}

// clean reports whether the checks found no violation after m.
func (c *txChecker) clean(m checkMark) bool { return len(c.violations) == m.violations }

// resetChecks takes back what the checks of the entry at lsn found after m.
func (c *txChecker) resetChecks(m checkMark, lsn logentry.LSN) {
	c.violations, c.entryReads, c.entryPages, c.scenes = c.violations[:m.violations], c.entryReads[:m.reads], c.entryPages[:m.pages], maps.Clone(m.scenes)
	delete(c.nowOrigins, lsn)
}

// checkEntryAs is checkEntry with the statements stmts, whose steps are
// steps, in place of the statements of operation i. When sharedLSN is non-zero,
// reads of SHARED tables use their Shard 0 state at sharedLSN.
func (c *txChecker) checkEntryAs(lsn logentry.LSN, i int, ch *entryChanges, stmts []syntax.Statement, steps []Step, sharedLSN logentry.LSN) error {
	op := c.ops[i]
	add := func(invariant, format string, args ...any) {
		c.add(invariant, "the committed entry at LSN %d of the transaction of operation %d %s", lsn, op.ID, fmt.Sprintf(format, args...))
	}
	b := newBatchRun(c.model, ch, op.Request.Tenant)
	b.sharedLSN = sharedLSN
	b.ids = &recorded{rows: c.genRows[lsn], calls: map[types.Kind]int{}}
	b.numbers = maps.Clone(c.numbers[lsn])
	c.outcomeHooks(b, c.leaderTime[lsn])
	for j, s := range stmts {
		if steps[j].PageSize > 0 {
			if q, ok := s.(*syntax.Query); ok {
				ps, err := b.readPaged(q, steps[j].Params)
				if errors.Is(err, errNotRun) {
					return fmt.Errorf("statement %d of operation %d: %w", j, op.ID, err)
				}
				if err != nil {
					add("TX-3", "has its paginated statement %d, which fails on the state before the entry: %v", j, err)
					return nil
				}
				c.entryPages = append(c.entryPages, entryPageCheck{
					lsn: lsn, op: i, step: j, stepSpec: steps[j], ps: ps,
				})
				continue
			}
		}
		res, err := b.run(s, steps[j].Params)
		rows := b.takeOutcomes()
		if errors.Is(err, errNotRun) {
			return fmt.Errorf("statement %d of operation %d: %w", j, op.ID, err)
		}
		if err != nil {
			add("TX-3", "has its statement %d, which fails on the state before the entry: %v", j, err)
			return nil
		}
		if n, ok := modelCount(res, rows); ok && steps[j].Assert != nil && !steps[j].Assert.holds(n) {
			add("TX-3", "has its statement %d, whose count on the state before the entry is %d, which does not pass its assert %s %d: the statement fails with ASSERTION_FAILED", j, n, steps[j].Assert.Kind, steps[j].Assert.N)
			return nil
		}
		if res != nil || rows != nil {
			what := "read"
			if _, read := s.(*syntax.Query); !read {
				what = "statement with RETURNING"
			}
			c.entryReads = append(c.entryReads, entryReadCheck{
				lsn: lsn, op: i, step: j, what: what, res: res, rows: rows,
			})
		}
	}
	c.scenes[SceneManagerAndReports] += uint64(b.selfDeletes)
	for _, w := range b.wrong {
		add("TX-2", "%s", w)
	}
	c.checkAlters(lsn, b, ch, add)
	c.checkEventAlters(lsn, b, ch, add)
	for name, id := range ch.names {
		if b.renamed[name] == id && id != 0 {
			continue
		}
		s, ok := b.created[name]
		if !ok {
			add("TX-2", "changes the name of the table %s, which no statement of the batch creates", name)
			continue
		}
		if err := sameDefinitionWith(s, b.createdAlters[name], ch.tables[id], b.resolveType); err != nil {
			add("TX-2", "creates the table %s with another definition than its statement: %v", name, err)
		}
	}
	for name, id := range ch.typeNames {
		s, ok := b.createdTypes[name]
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
		if len(b.created) == 0 && len(b.altered) == 0 && len(b.keyDeletes) == 0 && len(b.createdStreams) == 0 && len(b.createdQueues) == 0 && len(b.droppedStreams) == 0 && len(b.events.created) == 0 && len(b.events.altered) == 0 {
			add("TX-2", "writes the descriptor of the nominal type %d, which no statement of the batch creates or updates", id)
			continue
		}
		if old := c.model.types[id]; old != nil && !sameType(old.Base, nt.Base) {
			add("TX-2", "changes the base type of the nominal type %d from %s to %s", id, old.Base, nt.Base)
		}
	}
	c.checkEntryWrites(b, ch, add)
	for id, t := range ch.tables {
		if _, altered := b.altered[id]; altered || slices.Contains(slices.Collect(maps.Values(ch.names)), id) {
			continue
		}
		if c.eventPeers(b, id, t, ch, add) {
			continue
		}
		// An ALTER TABLE that drops or adds a link writes the definition of the
		// target, which lists the links that name it.
		unlinked, added := b.unlinked(id, ch), b.addedLinks(id, ch)
		if len(unlinked) > 0 || len(added) > 0 {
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
		if isAlterEventsName(name) {
			// checkEventAlters checks the objects of the changes.
			continue
		}
		if q, ok := b.createdQueues[name]; ok {
			if err := sameQueue(q, ch.queues[id]); err != nil {
				add("TX-2", "creates the Queue %s with another definition than its statement: %v", name, err)
			}
			continue
		}
		s, ok := b.createdStreams[name]
		if !ok {
			add("TX-2", "changes the name of the Stream %s, which no statement of the batch creates", name)
			continue
		}
		if err := sameStream(s, ch.streams[id]); err != nil {
			add("TX-2", "creates the Stream %s with another definition than its statement: %v", name, err)
		}
	}
	c.checkConsumerDefs(b, ch, add)
	createdSchedule, err := c.checkScheduleDefs(lsn, b, ch, stmts, add)
	if err != nil {
		return fmt.Errorf("operation %d: %w", op.ID, err)
	}
	for id, d := range ch.streams {
		if !slices.Contains(slices.Collect(maps.Values(ch.streamNames)), id) && !attachesConsumer(b, d) && !c.model.events.owns(id) {
			add("TX-2", "writes the descriptor of the Stream %d, which has no name of the entry", id)
		}
	}
	if ch.counter && !createdSchedule && len(b.created)+len(b.createdTypes)+len(b.createdStreams)+len(b.createdQueues)+len(b.createdConsumers)+len(b.events.created) == 0 {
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
	return nil
}

// rangeKey is a range of keys as a key of a map.
type rangeKey struct{ lower, upper string }

// checkRowWrites checks the writes of the entry with the changes ch to the
// rows and to the catalog against the writes of the statements of its batch,
// which b ran: a write of the statements that the entry lacks, and a write
// of the entry that no statement makes, are violations of TX-2, and a row
// with other values is a violation of TX-3. add adds a violation about the
// entry.
func (c *txChecker) checkRowWrites(b *batchRun, ch *entryChanges, add func(invariant, format string, args ...any)) {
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
	for _, ref := range sortedRefs(b.writes) {
		w := b.writes[ref]
		put, written := puts[ref]
		switch {
		case w.deleted && !deleted[ref]:
			add("TX-2", "does not delete %s of its statements", describeRow(ref))
		case !w.deleted && !written:
			add("TX-2", "does not write %s of its statements", describeRow(ref))
		case !w.deleted:
			if got, want := rowText(put.values), rowText(w.row); got != want {
				add("TX-3", "writes %s with the values %s, and its statements write %s on the state before the entry", describeRow(ref), got, want)
			}
		}
	}
	for _, ref := range sortedRefs(puts) {
		if w, ok := b.writes[ref]; !ok || w.deleted {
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
		if w, ok := b.writes[ref]; !ok || !w.deleted {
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

// insertRow is a row that a statement writes, with the text of its key, or
// why the statement cannot write it, and the reasons of the errors that the
// evaluation of its values can end with. column is the column whose NOT NULL
// the row breaks, or "", and numbered says that the row took a number of an
// AUTO_INCREMENT column before it failed.
type insertRow struct {
	key      string
	row      []Value
	err      error
	fails    failures
	column   string
	numbered bool
}

// insertRows returns the rows that the insert s writes into t with the
// evaluator ev of its expressions, in the batch: a row for each tuple of
// VALUES, or for each row of the query of INSERT ... SELECT. In a batch with
// a tenant ID, a row of a table with a tenant column whose insert leaves out
// the tenant column gets the tenant ID, and a row of another tenant fails.
// An AUTO_INCREMENT column that the insert leaves out takes a number, a
// generated column the value of its expression, and another column that the
// insert leaves out gets NULL. Then the CHECK constraints run on the row.
// It returns the error of a query that fails, or that the checks do not
// run.
func (b *batchRun) insertRows(t *catalog.Table, s *syntax.Insert, ev evaluator) ([]insertRow, error) {
	tuples, err := insertTuples(t, s, ev)
	if err != nil {
		return nil, err
	}
	return b.rowsOfTuples(t, s.Columns, tuples)
}

// rowsOfTuples returns the rows that a statement writes into t with the
// tuples of the columns columns, or of every column for nil columns, as
// insertRows says.
func (b *batchRun) rowsOfTuples(t *catalog.Table, columns []*syntax.Ident, tuples [][]func(types.Type) (outcome, error)) ([]insertRow, error) {
	rules, err := b.m.rulesOf(t)
	if err != nil {
		return nil, err
	}
	out := make([]insertRow, 0, len(tuples))
	for _, tuple := range tuples {
		out = append(out, b.rowOfTuple(t, rules, columns, tuple))
	}
	return out, nil
}

// rowOfTuple returns the row that a statement writes into t, whose rules
// are rules, with the tuple of the columns columns, as insertRows says. The
// row takes the numbers of its AUTO_INCREMENT columns after its values,
// its tenant, and its defaults, and before its checks: a row whose value
// fails takes no number.
func (b *batchRun) rowOfTuple(t *catalog.Table, rules *tableRules, columns []*syntax.Ident, tuple []func(types.Type) (outcome, error)) insertRow {
	fill := -1
	if pos, ok := t.ColumnIndex(t.TenantColumn); ok && b.tenant != "" && t.HasTenant() && columns != nil &&
		!slices.ContainsFunc(columns, func(c *syntax.Ident) bool { return c.Name == t.Columns[pos].Name }) {
		fill = pos
	}
	r, err := insertRow{}, error(nil)
	r.row = make([]Value, len(t.Columns))
	given := make([]bool, len(t.Columns))
	for i := range r.row {
		r.row[i] = NullValue()
	}
	if fill >= 0 {
		r.row[fill], err = tenantValue(t.Columns[fill], b.tenant)
		given[fill] = true
	}
	var failed failures
	for k, e := range tuple {
		if err != nil {
			break
		}
		col := k
		if columns != nil {
			pos, found := t.ColumnIndexByName(columns[k].Name)
			if !found {
				err = fmt.Errorf("the table has no column %s", columns[k].Name)
				break
			}
			col = pos
		}
		if _, generated := rules.generated[col]; generated {
			err = fmt.Errorf("%w: an INSERT of the generated column %s", errNotRun, t.Columns[col].Name)
			break
		}
		given[col] = true
		var o outcome
		if o, err = e(t.Columns[col].Type); err != nil {
			break
		}
		r.fails |= o.fails
		if !o.ok {
			failed |= o.fails
			continue
		}
		r.row[col] = o.v
	}
	for _, pos := range slices.Sorted(maps.Keys(rules.defaults)) {
		if err != nil || given[pos] {
			continue
		}
		// A column that the insert leaves out takes its DEFAULT, which
		// the statement evaluates as its own expressions.
		ev := evaluator{ids: b.ids}
		var o outcome
		if o, err = ev.eval(rules.defaults[pos], t.Columns[pos].Type); err != nil {
			break
		}
		r.fails |= o.fails
		if !o.ok {
			failed |= o.fails
			continue
		}
		r.row[pos] = o.v
	}
	for _, pos := range rules.auto {
		if err == nil && failed == 0 && !given[pos] {
			r.row[pos], err = b.number(t, pos, r.row)
			r.numbered = true
		}
	}
	for i, c := range t.Columns {
		if _, generated := rules.generated[i]; err != nil || failed != 0 || generated {
			continue
		}
		var serr error
		r.row[i], serr = storeValue(r.row[i], c.Type)
		if se, ok := errors.AsType[*storeError](serr); ok {
			r.fails |= se.fail
			failed |= se.fail
			if se.fail == failNotNull {
				r.column = c.Name
			}
			continue
		}
		if serr != nil {
			err = fmt.Errorf("the column %s: %w", c.Name, serr)
		}
	}
	if err == nil && failed == 0 {
		f, ruleFailed, cerr := rules.complete(r.row)
		r.fails, err = r.fails|f, cerr
		if ruleFailed {
			failed |= f | failCheck
		}
	}
	if err == nil && failed != 0 {
		err = &failError{fails: r.fails, what: fmt.Sprintf("a row of the insert into the table %d", t.ID)}
	}
	if err == nil && b.tenant != "" && !rowTenantIs(t, r.row, b.tenant) {
		err = fmt.Errorf("a row of the table %d has another tenant than the batch", t.ID)
	}
	if err == nil {
		r.key, err = rowKey(t, r.row)
	}
	r.err = err
	return r
}

// insertTuples returns the values of each row that the insert s writes, as
// functions that give the outcome of a value in a column of a type: the
// expressions of VALUES, which ev evaluates, or the values of the rows of
// the query of INSERT ... SELECT, which ev runs on its state. It returns a
// failError when the query fails.
func insertTuples(t *catalog.Table, s *syntax.Insert, ev evaluator) ([][]func(types.Type) (outcome, error), error) {
	var out [][]func(types.Type) (outcome, error)
	if s.Query == nil {
		for _, tuple := range s.Values {
			fs := make([]func(types.Type) (outcome, error), len(tuple))
			for k, e := range tuple {
				fs[k] = func(want types.Type) (outcome, error) { return ev.eval(e, want) }
			}
			out = append(out, fs)
		}
		return out, nil
	}
	spec, err := readOf(s.Query)
	if err != nil {
		return nil, err
	}
	if ev.queries == nil {
		return nil, notRunForm("INSERT ... SELECT outside a statement on a state")
	}
	if t != nil {
		if len(s.Columns) > 0 {
			typesByPos := make([]types.Type, len(s.Columns))
			for i, col := range s.Columns {
				if idx, ok := t.ColumnIndexByName(col.Name); ok {
					typesByPos[i] = t.Columns[idx].Type
				}
			}
			ev.queries.unnestTypes = typesByPos
		} else {
			typesByPos := make([]types.Type, len(t.Columns))
			for i, col := range t.Columns {
				typesByPos[i] = col.Type
			}
			ev.queries.unnestTypes = typesByPos
		}
	}
	res, err := spec.run(ev.queries)
	if err != nil {
		return nil, err
	}
	if res.limit >= 0 {
		return nil, notRunForm("INSERT ... SELECT with LIMIT and without ORDER BY")
	}
	if !res.ok {
		return nil, &failError{fails: res.fails, what: "the query of the INSERT"}
	}
	for _, row := range res.rows {
		fs := make([]func(types.Type) (outcome, error), len(row))
		for k, v := range row {
			fs[k] = func(want types.Type) (outcome, error) {
				o := give(v, want)
				o.fails = res.fails
				return o, nil
			}
		}
		out = append(out, fs)
	}
	return out, nil
}

// rowKey returns the text of the key of the row row of t: the values of the
// tenant column, when t has one, and of the primary key, in the order of the
// key. It fails when a value of the key is NULL.
func rowKey(t *catalog.Table, row []Value) (string, error) {
	var key []Value
	ids := t.PrimaryKey.Columns
	if t.HasTenant() {
		ids = append([]catalog.ColumnID{t.TenantColumn}, ids...)
	}
	for _, id := range ids {
		pos, ok := t.ColumnIndex(id)
		if !ok {
			return "", fmt.Errorf("the key of the table %d has the column ID %d, which the table does not have", t.ID, id)
		}
		if row[pos].isNull() {
			return "", fmt.Errorf("the key of a row of the table %d has NULL in the column %s", t.ID, t.Columns[pos].Name)
		}
		key = append(key, row[pos])
	}
	b, err := json.Marshal(key)
	if err != nil {
		return "", fmt.Errorf("the key of a row of the table %d: %w", t.ID, err)
	}
	return string(b), nil
}

// tenantValue returns the value of the tenant column c whose tenant is the
// tenant ref tn.
func tenantValue(c catalog.Column, tn string) (Value, error) {
	id, err := tenantKeyOf(tn)
	if err != nil {
		return Value{}, err
	}
	v, ok := id.Value(c.Type.ValueType().Kind())
	if !ok {
		return Value{}, fmt.Errorf("no value of the tenant column %s has the tenant ID of the batch", c.Name)
	}
	return valueOf(v, c.Type)
}

// sameNominalType returns an error when nt does not match CREATE TYPE s.
func sameNominalType(s *syntax.CreateType, nt *catalog.NominalType) error {
	if nt == nil {
		return errors.New("the entry has no descriptor of the nominal type")
	}
	want, err := typeOf(s.Base)
	if err != nil {
		return err
	}
	if !sameType(nt.Base, want) {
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
func sameDefinitionWith(s *syntax.CreateTable, alters []*syntax.AlterTable, t *catalog.Table, resolveType typeResolver) error {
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
		typ, err := typeOfWith(col.Type, resolveType)
		if err != nil {
			return err
		}
		if got.Name != col.Name.Name || !sameType(got.Type, typ) {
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
type observation struct {
	// spec is the read.
	spec readSpec
	// tenant is the tenant ID of the read, or "" for none. A read with a
	// tenant ID sees only the rows of the tenant of a table with a tenant
	// column.
	tenant string
	// params are the parameters of its statement.
	params []Value
	exists bool
	rows   []string
	// step, method, and result are populated for paginated reads (step.PageSize > 0).
	step   Step
	method string
	result StepResult
}

// observations returns what the reads of operation i saw. A replayed
// response holds what the reads of another send of the key saw, which the
// checks of the keys compare. The server refuses an operation of c.refused
// before its statements run, and checkRefused judges its answer.
func (c *txChecker) observations(i int) ([]observation, error) {
	op := c.ops[i]
	if replayed(op) || c.refused[i] {
		return nil, nil
	}
	var out []observation
	for j, s := range c.statements[i] {
		q, ok := s.(*syntax.Query)
		if _, _, stream := streamRead(s); !ok || stream {
			// checkStreamReads checks the reads of the Streams.
			continue
		}
		if _, consumers := consumerRead(s); consumers {
			// checkConsumerReads checks the reads of the Consumers.
			continue
		}
		spec, err := readOf(q)
		if err != nil {
			return nil, fmt.Errorf("statement %d of operation %d: %w", j, op.ID, err)
		}
		o := observation{spec: spec, tenant: op.Request.Tenant, params: op.Request.Steps[j].Params, step: op.Request.Steps[j], method: op.Request.Method}
		res := results(op)
		switch {
		case op.Outcome == OK && len(res) != len(c.statements[i]):
			return nil, fmt.Errorf("operation %d succeeded with no result for each of its %d statements", op.ID, len(c.statements[i]))
		case spec.fromless():
			// A read without FROM reads no state. The values of NOW() and
			// uuidv7() that it returns are checked by checkIDs.
		case j < len(res):
			o.exists, o.rows, o.result = true, resultSet(res[j].Rows), res[j]
			out = append(out, o)
		case op.Request.Method == MethodQuery && op.Outcome == Fail && op.Reason == reasons.ObjectNotFound.Reason():
			out = append(out, o)
		}
	}
	return out, nil
}

// checkReads checks each read against the states of the commits.
func (c *txChecker) checkReads() error {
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
		matched, found, err := c.matchIn(obs, lower, upper)
		if err != nil {
			return fmt.Errorf("operation %d: %w", op.ID, err)
		}
		singleMatch := found
		if !found && c.multiShard && op.Request.Tenant == "" && op.Request.Method == MethodQuery {
			found, err = c.matchCrossTenantIn(i, obs, done)
			if err != nil {
				return fmt.Errorf("operation %d: %w", op.ID, err)
			}
		}
		var matchedShared sharedSnap
		var sharedMatch bool
		if !found && c.multiShard && op.Request.Tenant != "" && c.obsReadsShared(obs) {
			matchedShared, sharedMatch, err = c.matchTenantSharedIn(i, obs, done)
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
func (c *txChecker) checkOrders() {
	for i, op := range c.ops {
		if c.refused[i] {
			// checkRefused judges the answer of a refused operation.
			continue
		}
		res := results(op)
		for j, s := range c.statements[i] {
			q, ok := s.(*syntax.Query)
			_, consumers := consumerRead(s)
			if _, _, stream := streamRead(s); !ok || stream || consumers || j >= len(res) {
				continue
			}
			// observations reports a read of another form.
			spec, err := readOf(q)
			if err != nil || len(spec.order) == 0 {
				continue
			}
			if op.Request.Steps[j].PageSize > 0 {
				// Paginated queries may omit ORDER BY columns from SELECT;
				// their full order is verified against the reference model.
				allPresent := true
				for _, o := range spec.order {
					if slices.IndexFunc(res[j].Columns, func(col Column) bool { return col.Name == o.name }) < 0 {
						allPresent = false
						break
					}
				}
				if !allPresent {
					continue
				}
			}
			if problem := orderProblem(res[j], spec.order); problem != "" {
				c.add("TX-3", "statement %d of operation %d returned its rows out of the order of its ORDER BY: %s", j, op.ID, problem)
			}
		}
	}
}

// orderProblem says where the rows of res are out of the order of the
// columns order, as the end of a sentence. It returns "" for rows in the
// order.
func orderProblem(res StepResult, order []sortColumn) string {
	pos := make([]int, len(order))
	for k, o := range order {
		pos[k] = slices.IndexFunc(res.Columns, func(c Column) bool { return c.Name == o.name })
		if pos[k] < 0 {
			return fmt.Sprintf("the result has no column %s", o.name)
		}
	}
	keyOf := func(row []Value) string {
		key := make([]Value, len(pos))
		for k, p := range pos {
			key[k] = row[p]
		}
		return rowText(key)
	}
	for r := 1; r < len(res.Rows); r++ {
		a, b := res.Rows[r-1], res.Rows[r]
		c := 0
		for k, p := range pos {
			var err error
			if c, err = sortOrderWithNulls(a[p], b[p], order[k].desc, order[k].nullsFirst); err != nil {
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
func (c *txChecker) done() []int {
	var done []int
	for i, op := range c.ops {
		if op.Outcome == OK && len(c.committed[i]) == 1 {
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
func (c *txChecker) window(i int, done []int) (lower, upper logentry.LSN, last int) {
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
func (c *txChecker) upper(i int) logentry.LSN {
	if at := c.committed[i]; len(at) == 1 && (c.group[i] < 0 || c.executor(c.group[i]) == i) {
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
// lower to upper, returning that LSN when found.
func (c *txChecker) matchIn(obs []observation, lower, upper logentry.LSN) (logentry.LSN, bool, error) {
	for _, lsn := range c.model.changes(obs, lower, upper) {
		if ok, err := c.model.matches(obs, lsn, c.tokenBounds); ok || err != nil {
			return lsn, ok, err
		}
	}
	return 0, false, nil
}

// matchBefore returns the last LSN before lower whose state the observations
// are.
func (c *txChecker) matchBefore(obs []observation, lower logentry.LSN) (logentry.LSN, bool, error) {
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
		names := strings.Join(o.spec.tables, ", ")
		switch {
		case !o.exists:
			fmt.Fprintf(&b, "a missing table among %s", names)
		case o.spec.whole != "":
			fmt.Fprintf(&b, "%d rows of %s", len(o.rows), names)
		default:
			fmt.Fprintf(&b, "%d rows of a query of %s", len(o.rows), names)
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
	// rules holds the rules of each definition of a table that a check ran
	// (rulesOf).
	rules map[*catalog.Table]*tableRules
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
	renames []rename
	// linkedTo holds the tables that a definition of each table linked to,
	// in any version of the table so far: a change of a definition can take
	// a link away, and a state before the change still has it.
	linkedTo map[catalog.ObjectID]map[catalog.ObjectID]bool
}

// storedRow is a row that the Table / State layer holds: the text of its
// key, which rowKey returns, and its values.
type storedRow struct {
	key    string
	values []Value
	rowID  uint64
}

// tableVersion is the state of a name from LSN up to the next version: the
// table of the name and its rows, or no table.
type tableVersion struct {
	lsn   logentry.LSN
	table *catalog.Table
	rows  [][]Value
	// all is the set of the texts of all the rows, which allRows computes
	// when a read first needs it, and seen holds the rows that a read with
	// each tenant ID sees, which keyed computes when a read first needs
	// them.
	all  []string
	seen map[string][]keyedRow
}

// allRows returns the set of the texts of all the rows of v.
func (v *tableVersion) allRows() []string {
	if v.all == nil {
		v.all = rowSet(v.rows)
	}
	return v.all
}

func newTxModel() *txModel {
	return &txModel{
		tables: map[catalog.ObjectID]*catalog.Table{}, names: map[string]catalog.ObjectID{},
		types: map[catalog.ObjectID]*catalog.NominalType{}, typeNames: map[string]catalog.ObjectID{},
		rows: map[catalog.ObjectID]map[string]storedRow{},
		keys: map[catalog.ObjectID]map[string]string{}, versions: map[string][]*tableVersion{}, rules: map[*catalog.Table]*tableRules{},
		fwdChunks: map[string][]byte{}, streams: map[string]catalog.ObjectID{}, schedules: map[string]catalog.ObjectID{}, events: newEventModel(),
		linkedTo: map[catalog.ObjectID]map[catalog.ObjectID]bool{},
	}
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
	// schedules holds the definitions of the Schedules that the entry
	// writes, scheduleNames the Schedule of each name of the namespace
	// public that it writes, and schedState the writes and the deletes of
	// the keys of the state of the firing of the Schedules, in the order of
	// the entry (schedulecheck.go).
	schedules     map[catalog.ObjectID]*catalog.Schedule
	scheduleNames map[string]catalog.ObjectID
	schedState    []logentry.Mutation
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
			case isStreamKey(eff.Key):
				ch.events = append(ch.events, eff)
			case isConsumerKey(eff.Key):
				ch.cstate = append(ch.cstate, eff)
			case bytes.HasPrefix(eff.Key, keys.ScheduleState.Tag()):
				ch.schedState = append(ch.schedState, eff)
			default:
				ch.other = append(ch.other, eff.Key)
			}
		case logentry.TableDelete:
			switch {
			case isStreamKey(eff.Key):
				ch.events = append(ch.events, eff)
				continue
			case isConsumerKey(eff.Key):
				ch.cstate = append(ch.cstate, eff)
				continue
			case bytes.HasPrefix(eff.Key, keys.ScheduleState.Tag()):
				ch.schedState = append(ch.schedState, eff)
				continue
			case bytes.HasPrefix(eff.Key, keys.IdempotencyKey.Tag()):
				ch.recordDeletes = append(ch.recordDeletes, eff.Key)
				continue
			case isEntryKey(eff.Key), bytes.HasPrefix(eff.Key, keys.RowIdMap.Tag()):
				ch.entries[string(eff.Key)] = false
				delete(ch.entryValues, string(eff.Key))
				continue
			}
			if id, ok := droppedObject(eff.Key); ok {
				ch.droppedObjects = append(ch.droppedObjects, id)
			}
			ch.deletes = append(ch.deletes, eff.Key)
		case logentry.TableDeleteRange:
			if isStreamRange(eff) {
				ch.events = append(ch.events, eff)
				continue
			}
			if isConsumerRange(eff) {
				ch.cstate = append(ch.cstate, eff)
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
		id, err := rowTable(p.Key)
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
		id, err := rowTable(key)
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

// rowTable returns the ID of the table of the row whose key is key.
func rowTable(key []byte) (catalog.ObjectID, error) {
	id, _, _, err := keyspace.DecodeTableRowPrefix(key, 0)
	if err != nil {
		return 0, fmt.Errorf("decode the key of a row: %w", err)
	}
	return catalog.ObjectID(id), nil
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
	if id, ok := tableID(markerTable); ok {
		for key, t := range ch.rowTables {
			r, ok := ch.stored[key]
			if t.ID != id || !ok || len(r.values) != 1 || r.values[0].Int64 == nil {
				continue
			}
			add(*r.values[0].Int64)
		}
	}
	for _, name := range tenantMarkerTables() {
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
				if v, ok := parseDDLMarker(rest); ok {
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
	if err := m.events.apply(lsn, ch); err != nil {
		return err
	}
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
			id, err := rowTable(key)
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
		var rows [][]Value
		for _, r := range m.rows[id] {
			rows = append(rows, r.values)
		}
		m.versions[name] = append(m.versions[name], &tableVersion{lsn: lsn, table: m.tables[id], rows: rows})
	}
	return nil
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
		for _, name := range m.linked(o.spec.tables) {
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
		id, ok := m.names[out[k]]
		if !ok {
			continue
		}
		for _, target := range slices.Sorted(maps.Keys(m.linkedTo[id])) {
			if target != id {
				out = appendName(out, m, target)
			}
		}
		for _, child := range slices.Sorted(maps.Keys(m.linkedTo)) {
			if child != id && m.linkedTo[child][id] {
				out = appendName(out, m, child)
			}
		}
	}
	return out
}

// appendName appends to names the name of the table id of m, when it has one
// and names does not have it.
func appendName(names []string, m *txModel, id catalog.ObjectID) []string {
	for name, named := range m.names {
		if named == id && !slices.Contains(names, name) {
			return append(names, name)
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
	for _, o := range obs {
		if o.step.PageSize > 0 {
			qr := newQueryRun(srcOf(o.tenant), evaluator{params: o.params, ids: anyVolatile{}, everyTenant: o.tenant == ""})
			ps, err := evalPaged(qr, o.spec.q, o.spec)
			if missingName(err) {
				if o.exists {
					return false, nil
				}
				continue
			}
			if err != nil {
				return false, err
			}
			if !o.exists || !ps.ok {
				return false, nil
			}
			var b *pageBoundary
			if o.step.PageToken != "" {
				if tb, ok := stepBounds[o.step.PageToken]; ok {
					b = &tb
				} else if tb, ok := tokenBounds[o.step.PageToken]; ok {
					b = &tb
				} else {
					return false, nil
				}
			}
			mismatch, err := matchPageResult(ps, o.step, o.result, o.method, b, stepBounds)
			if err != nil {
				return false, err
			}
			if mismatch != "" {
				return false, nil
			}
			continue
		}
		if wholeLSN != 0 && o.spec.whole != "" && o.exists {
			// The rows of a read of a whole table without a tenant ID are
			// all the rows of the table.
			if v := m.version(o.spec.whole, wholeLSN); v.table != nil && (o.tenant == "" || !v.table.HasTenant()) {
				if !slices.Equal(v.allRows(), o.rows) {
					return false, nil
				}
				continue
			}
		}
		res, err := o.spec.run(newQueryRun(srcOf(o.tenant), evaluator{params: o.params, ids: anyVolatile{}, everyTenant: o.tenant == ""}))
		if missingName(err) {
			if o.exists {
				return false, nil
			}
			continue
		}
		if err != nil {
			return false, err
		}
		if !o.exists || !res.ok || !res.gives(o.rows) {
			return false, nil
		}
	}
	return true, nil
}

// source returns the tables of the state at lsn, as a read with the tenant
// ID tn sees them, or a read without one when tn is "".
func (m *txModel) source(lsn logentry.LSN, tn string) source {
	return func(name string) (*catalog.Table, []keyedRow, error) {
		v := m.version(name, lsn)
		if v.table == nil {
			return nil, nil, fmt.Errorf("%w %s", errNoTable, name)
		}
		return v.table, v.keyed(tn), nil
	}
}

// keyed returns the rows of v that a read with the tenant ID tn sees, or
// with none when tn is "", in the order of the texts of their keys.
func (v *tableVersion) keyed(tn string) []keyedRow {
	if out, ok := v.seen[tn]; ok {
		return out
	}
	if v.seen == nil {
		v.seen = map[string][]keyedRow{}
	}
	out := v.rowsOf(tn)
	v.seen[tn] = out
	return out
}

// rowsOf returns the rows of v that a read with the tenant ID tn sees, as
// keyed does.
func (v *tableVersion) rowsOf(tn string) []keyedRow {
	var out []keyedRow
	for _, row := range v.rows {
		if tn != "" && !rowTenantIs(v.table, row, tn) {
			continue
		}
		key, err := rowKey(v.table, row)
		if err != nil {
			key = rowText(row)
		}
		out = append(out, keyedRow{key: key, row: row})
	}
	slices.SortFunc(out, func(a, b keyedRow) int { return strings.Compare(a.key, b.key) })
	return out
}

func (c *txChecker) shardWindow(i int, done []int, shardID string) (lower, upper logentry.LSN) {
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

func (c *txChecker) dedupeShardCandidates(sid string, touched []string, cands []logentry.LSN, sm shardmap.Map) []logentry.LSN {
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
						b.WriteString(rowText(kr.row))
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
				if tn, ok := rowTenant(v.table, row); ok && tn != "" && shardOfTenant(sm, tn) == sid {
					owned = append(owned, rowText(row))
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

func (c *txChecker) matchCrossTenantIn(i int, obs []observation, done []int) (bool, error) {
	const maxCompositeEvals = 8192
	sm := shardmap.Default()
	allShards := node.AllShardIDs()
	touchedTables := make(map[string]bool)
	for _, o := range obs {
		for _, name := range c.model.linked(o.spec.tables) {
			touchedTables[name] = true
		}
	}
	touchedNames := slices.Collect(maps.Keys(touchedTables))
	slices.Sort(touchedNames)

	cands := make(map[string][]logentry.LSN, len(allShards))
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

	var branching []string
	total := 1
	fixed := make(map[string]logentry.LSN, len(allShards))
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
	eval := func(vec map[string]logentry.LSN) (matched, exhausted bool, err error) {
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

		baseAt := func(pivot logentry.LSN) map[string]int {
			idxByShard := make(map[string]int, len(branching))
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

func (m *txModel) matchesComposite(obs []observation, snapByShard map[string]logentry.LSN, sm shardmap.Map) (bool, error) {
	src := m.compositeSource(snapByShard, sm)
	for _, o := range obs {
		res, err := o.spec.run(newQueryRun(src, evaluator{params: o.params, ids: anyVolatile{}, everyTenant: true}))
		if missingName(err) {
			if o.exists {
				return false, nil
			}
			continue
		}
		if err != nil {
			return false, err
		}
		if !o.exists || !res.ok || !res.gives(o.rows) {
			return false, nil
		}
	}
	return true, nil
}

func (m *txModel) compositeSource(snapByShard map[string]logentry.LSN, sm shardmap.Map) source {
	metaLSN := snapByShard[shardmap.MetaID]
	return func(name string) (*catalog.Table, []keyedRow, error) {
		mv := m.version(name, metaLSN)
		if mv.table == nil {
			return nil, nil, fmt.Errorf("%w %s", errNoTable, name)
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
		var combined []keyedRow
		for _, sid := range shardmap.DefaultDataShardIDs() {
			sv := m.version(name, snapByShard[sid])
			if sv.table == nil {
				continue
			}
			for _, row := range sv.rows {
				tn, ok := rowTenant(sv.table, row)
				if !ok || tn == "" || shardOfTenant(sm, tn) != sid {
					continue
				}
				key, err := rowKey(sv.table, row)
				if err != nil {
					key = rowText(row)
				}
				kr := []keyedRow{{key: key, row: row}}
				if sv.table != mv.table {
					if kr, err = projectKeyed(sv.table, mv.table, kr); err != nil {
						return nil, nil, err
					}
				}
				combined = append(combined, kr...)
			}
		}
		slices.SortFunc(combined, func(a, b keyedRow) int { return strings.Compare(a.key, b.key) })
		return mv.table, combined, nil
	}
}

// rowOutcomes is what the model gives for the input rows of a statement
// whose input rows have positions (rowInputs): which input rows the
// statement skips with ON ROW ERROR SKIP, and the input row of each row of
// its RETURNING.
type rowOutcomes struct {
	// n is the number of the input rows, and count the number of the rows
	// that the statement wrote.
	n     int
	count uint64
	// failed holds the reasons of the errors with which each input row
	// that the statement skips can fail, by its position. link and column
	// hold the link of a REFERENCE_VIOLATION and the column of a
	// NOT_NULL_VIOLATION of a skipped row, where one rule decides it.
	failed map[int]failures
	link   map[int]string
	column map[int]string
	// maybe holds the input rows that the statement can skip or write, with
	// the reasons with which it can skip each: the state of the scheduled
	// names decides them, which the checks of the Streams judge.
	maybe map[int]failures
	// returned holds the input row of each row of RETURNING, or is nil for
	// a statement without RETURNING.
	returned []uint32
}

// newRowOutcomes returns the outcomes of a statement with n input rows,
// which skips no row yet.
func newRowOutcomes(n int, returning bool) *rowOutcomes {
	o := &rowOutcomes{n: n, failed: map[int]failures{}, link: map[int]string{}, column: map[int]string{}, maybe: map[int]failures{}}
	if returning {
		o.returned = []uint32{}
	}
	return o
}

// wrote notes that the statement wrote the input row i.
func (o *rowOutcomes) wrote(i int) {
	o.count++
	if o.returned != nil {
		o.returned = append(o.returned, uint32(i))
	}
}

// skipped notes that the statement skips the input row i, which fails with
// a reason of f, and the link or the column of the rule that it breaks.
func (o *rowOutcomes) skipped(i int, f failures, link, column string) {
	o.failed[i] = f
	if link != "" {
		o.link[i] = link
	}
	if column != "" {
		o.column[i] = column
	}
}

// diff says how got, the result of the statement, differs from what the
// model gives, or "".
func (o *rowOutcomes) diff(got StepResult) string {
	seen := map[int]bool{}
	for _, re := range got.RowErrors {
		i := int(re.RowIndex)
		seen[i] = true
		f, failed := o.failed[i]
		if !failed {
			f, failed = o.maybe[i]
		}
		if !failed {
			return fmt.Sprintf("skips the input row %d with %s, and the input row passes on the state", i, re.Reason)
		}
		if rowFailureOf(re.Reason)&f == 0 {
			return fmt.Sprintf("skips the input row %d with %s, and the input row fails with %s on the state", i, re.Reason, f)
		}
		if link := o.link[i]; link != "" && re.Reason == reasons.ReferenceViolation.Reason() && re.Metadata[reasons.MetadataLink.Name()] != link {
			return fmt.Sprintf("skips the input row %d with the link %q, and the input row breaks the link %s", i, re.Metadata[reasons.MetadataLink.Name()], link)
		}
		if column := o.column[i]; column != "" && re.Reason == reasons.NotNullViolation.Reason() && re.Metadata[reasons.MetadataColumn.Name()] != column {
			return fmt.Sprintf("skips the input row %d with the column %q, and the input row has NULL in the column %s", i, re.Metadata[reasons.MetadataColumn.Name()], column)
		}
	}
	for _, i := range slices.Sorted(maps.Keys(o.failed)) {
		if !seen[i] {
			return fmt.Sprintf("writes the input row %d, which fails with %s on the state", i, o.failed[i])
		}
	}
	if len(o.maybe) > 0 {
		return ""
	}
	if got.Count != o.count {
		return fmt.Sprintf("gives the count %d, and the state gives %d", got.Count, o.count)
	}
	if o.returned != nil && !slices.Equal(got.ReturnedRowIndices, o.returned) {
		return fmt.Sprintf("returns the rows of the input rows %v, and the state gives %v", got.ReturnedRowIndices, o.returned)
	}
	return ""
}

// rowInputs returns the number of the input rows of the statement s with
// the parameters params, and true when its input rows have positions: an
// INSERT, into a table or into dead_letters(), with VALUES or with a query
// that reads a standalone unnest of a parameter, and an EMIT with VALUES
// and no FROM, or whose FROM is a standalone unnest of a parameter, without
// WHERE and ORDER BY. The load sends no aggregate function in such a query.
func rowInputs(s syntax.Statement, params []Value) (int, bool) {
	unnestOf := func(from *syntax.From) (int, bool) {
		if from == nil || from.Unnest != nil {
			return 0, false
		}
		tf, ok := from.First.(*syntax.TableFunc)
		if !ok || !strings.EqualFold(tf.Name.Name, "unnest") || len(tf.Args) != 1 {
			return 0, false
		}
		p, ok := tf.Args[0].(*syntax.Param)
		if !ok {
			return 0, false
		}
		v, ok := paramOf(params, p)
		if !ok || v.Array == nil {
			return 0, false
		}
		return len(*v.Array), true
	}
	switch s := s.(type) {
	case *syntax.Insert:
		if s.Query == nil {
			return len(s.Values), len(s.Values) > 0
		}
		q := s.Query
		if len(q.With) > 0 || len(q.Selects) != 1 || len(q.OrderBy) > 0 || q.OrderSwitch != nil || q.Limit != nil {
			return 0, false
		}
		sel := q.Selects[0]
		if sel.Distinct || sel.Where != nil || len(sel.GroupBy) > 0 || sel.Having != nil {
			return 0, false
		}
		return unnestOf(sel.From)
	case *syntax.Emit:
		if s.From == nil {
			return len(s.Values), len(s.Values) > 0
		}
		if s.Where != nil || len(s.OrderBy) > 0 || s.OrderSwitch != nil {
			return 0, false
		}
		return unnestOf(s.From)
	}
	return 0, false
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
func (c *txChecker) checkStepResults() {
	for i, op := range c.ops {
		res := results(op)
		if replayed(op) && op.Outcome == OK && op.Request.Method == MethodExecuteTx {
			res = op.Response.Results
		}
		for j, got := range res {
			if j >= len(c.statements[i]) {
				break
			}
			if why := stepResultRules(c.statements[i][j], op.Request.Steps[j].Params, got); why != "" {
				c.add("TX-3", "the result of the statement %d of operation %d %s", j, op.ID, why)
			}
		}
	}
}

// stepResultRules says how got, the result of the statement s with the
// parameters params, breaks a rule of checkStepResults, or "".
func stepResultRules(s syntax.Statement, params []Value, got StepResult) string {
	n, indexed := rowInputs(s, params)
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
	if indexed && !leaves && got.Count+uint64(len(got.RowErrors)) != uint64(n) {
		return fmt.Sprintf("gives the count %d with %d RowErrors, and the statement has %d input rows, each of which it writes or skips", got.Count, len(got.RowErrors), n)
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
func rowErrorFields(re RowError) string {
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
func (c *txChecker) outcomeHooks(b *batchRun, at time.Time) {
	b.emitFails = func(s *syntax.Emit, params []Value, tn string) (*rowOutcomes, error) {
		return c.emitFails(s, params, tn, at)
	}
	b.dlqFails = c.dlqFails
}

// checkDryRuns checks each batch with dry_run that succeeded. It commits
// nothing: it has no marker, so an entry of it is an entry without a
// marker, which the checks of the entries report. Its results are those of
// its statements on one committed state that it can have read: the rows of
// RETURNING, the count, the RowErrors, and the input rows of the rows of
// each statement (entryReadDiff). Results of no such state are a violation
// of TX-4.
func (c *txChecker) checkDryRuns() error {
	done := c.done()
	for i, op := range c.ops {
		if !op.Request.DryRun || op.Outcome != OK || op.Response == nil || replayed(op) || c.refused[i] {
			continue
		}
		names := map[string]bool{}
		for j, s := range c.statements[i] {
			tables, ok := rowStatement(s)
			if !ok {
				return fmt.Errorf("statement %d of operation %d: %w", j, op.ID, notRunForm("a dry run of a statement that reads or writes no rows"))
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
func (c *txChecker) dryRunAt(i int, tables []string, lsn logentry.LSN) (string, error) {
	op := c.ops[i]
	b := newBatchRun(c.model.stateAt(tables, lsn), &entryChanges{}, op.Request.Tenant)
	c.outcomeHooks(b, c.leaderTime[lsn])
	got := op.Response.Results
	for j, s := range c.statements[i] {
		res, err := b.run(s, op.Request.Steps[j].Params)
		rows := b.takeOutcomes()
		if errors.Is(err, errNotRun) {
			return "", fmt.Errorf("statement %d: %w", j, err)
		}
		if err != nil {
			return fmt.Sprintf("its statement %d fails: %v", j, err), nil
		}
		if j >= len(got) {
			return fmt.Sprintf("it has no result of its statement %d", j), nil
		}
		if why := entryReadDiff(op.Request.Method, entryReadCheck{step: j, what: "statement", res: res, rows: rows}, got[j]); why != "" {
			return fmt.Sprintf("its statement %d, %s", j, why), nil
		}
	}
	return "", nil
}
