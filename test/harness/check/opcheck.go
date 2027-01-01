package check

import (
	"bytes"
	"fmt"
	"strings"

	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/clockcheck"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/queryprocessor/authz"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// onlineViolation returns a violation of invariant that the check of the
// online changes found.
func onlineViolation(invariant, format string, args ...any) history.Violation {
	return history.Violation{Check: history.CheckNameOnline, Invariant: invariant, Message: fmt.Sprintf(format, args...)}
}

// CheckOnlineChanges checks OP-1 on the immediate ALTER TABLE statements of a
// run on a server: the invariants hold while the definitions change, which
// the other checks check on the same run, and these rules of the changes,
// which make them immediate and online:
//
//   - The committed entry of a batch of immediate ALTER TABLE statements, on
//     Meta, writes only names and definitions of the catalog, the record of
//     its idempotency key, paired 0x0e table grant moves (delete + put) when
//     the batch contains a RENAME, and deletes of the ranges of the keys of
//     the indexes, the unique constraints, and the counters that the change
//     takes away. It writes no row, and deletes no range of rows.
//
//   - The entries of the sync of such a batch to each Data Shard write no
//     row, and delete no range of rows of a table whose definition stays.
//
//   - A Transaction of the load that ran across a DROP COLUMN commits when
//     it neither read nor wrote the column, and one that ran across a DROP
//     INDEX commits when it scanned no entry of the index: a failure is a
//     spurious conflict, or another error that the change does not cause.
//     One that wrote the dropped column fails with OBJECT_NOT_FOUND, and one
//     that read it and wrote another column fails with TX_CONFLICT: a
//     failure with another error breaks OP-1, and a commit of either is a
//     violation of TX-3, as the run of the transactions one at a time in the
//     commit order fails at the statement on the column.
//
//   - A Transaction of the load that ran across a change of a part of the
//     definition of a column, and that wrote, fails with TX_CONFLICT when a
//     statement before the change used that part: the DEFAULT of a column
//     that an INSERT left out, the expression of a generated column of a
//     row that it wrote, or the type of a column that it read or wrote. A
//     commit is a violation of TX-3, as its run after the change in the
//     commit order fails or gives another result. One whose statements used
//     no part that the change changed commits, and a failure breaks OP-1.
//     An insert that used the DEFAULT alone of a column that the change
//     drops used no such part: after the drop, it writes no value there.
//
//   - A request of the worker of the changes, which carries the catalog
//     version of the changes before it, runs on the definitions that they
//     give: while each request of the worker before it succeeded, it
//     succeeds, or fails with the reason of its plan. An error of an old
//     definition, such as TYPE_MISMATCH or OBJECT_NOT_FOUND, breaks SH-3,
//     and another error OP-1. The TYPE_MISMATCH of another request, of a
//     Struct whose fields a change changed, is an error of a state that
//     checkErrors checks.
//
// Only a failure without an answer of the server, of an error of the
// connection or of a server that a fault ended, or with LEADER_UNAVAILABLE,
// of a server that stops, excuses a request of the worker of the changes or
// a Transaction across a change that fails otherwise than its plan gives
// it. A batch of the worker of the changes that kept conflicting with the
// other workers, and failed with TX_CONFLICT, is also excused
// (keptConflicting). A Transaction across a change that was sent after a
// request of the worker of the changes of its life did not succeed by its
// plan can also fail otherwise, but must not commit where the change forbids
// that.
//
// frames are the committed CommitLog frames of every shard in their order,
// ops the history of the run, windows the life-scoped DiskSpaceWindow marks
// recorded during the run, and lives and events the harness-observed clock
// timelines (where SNAPSHOT_EXPIRED is accepted only when an operation's
// elapsed monotonic bound reaches clockcheck.MaxSnapshotAge).
func CheckOnlineChanges(frames []commitlog.FrameEntry, ops []history.Op, windows []history.DiskSpaceWindow, lives []workload.LifeClock, events []workload.EventTiming) []history.Violation {
	alters := map[string]alterKind{}
	for _, op := range ops {
		if op.Request == nil {
			continue
		}
		if kind, ok := classifyImmediateAlter(op.Request.Steps()); ok {
			if key, ok := op.Request.Key().Get(); ok && key != "" {
				alters[key] = kind
			}
		}
	}
	planned, brokenAt := checkPlanned(ops, windows, lives, events)
	vs := append(checkStraddles(ops, windows, lives, events, brokenAt), planned...)
	prefix, err := keyspace.IdempotencyKeyPrefix(keyspace.NoTenant())
	if err != nil {
		return append(vs, onlineViolation("OP-1", "the prefix of the records of the idempotency keys does not encode: %v", err))
	}
	var versions []logentry.LSN
	shardVer := map[ids.ShardID]logentry.LSN{}
	for _, fe := range frames {
		e, err := logentry.DecodeEntry(fe.LSN, fe.Data)
		if err != nil {
			continue
		}
		if ids.ShardID(fe.ShardID) == shardmap.MetaID {
			if kind, ok := alterEntry(e, prefix, alters); ok {
				versions = append(versions, fe.LSN)
				vs = append(vs, checkAlterEntry(fe, e, kind)...)
			}
			continue
		}
		prev := shardVer[ids.ShardID(fe.ShardID)]
		if e.CatalogVersion <= prev {
			continue
		}
		shardVer[ids.ShardID(fe.ShardID)] = e.CatalogVersion
		for _, v := range versions {
			if v > prev && v <= e.CatalogVersion {
				vs = append(vs, checkAlterSync(fe, e, v)...)
				break
			}
		}
	}
	return vs
}

type alterKind uint8

const (
	alterNonRename alterKind = iota
	alterWithRename
)

func classifyImmediateAlter(steps []history.Step) (alterKind, bool) {
	if len(steps) == 0 {
		return alterNonRename, false
	}
	kind := alterNonRename
	for _, st := range steps {
		p, err := syntax.Parse(st.SQL)
		if err != nil {
			return alterNonRename, false
		}
		a, ok := p.Statement.(*syntax.AlterTable)
		if !ok {
			return alterNonRename, false
		}
		if a.Action == syntax.AlterRenameTable {
			kind = alterWithRename
		}
	}
	return kind, true
}

// alterEntry reports whether the entry e writes the record of a key of
// alters, the keys of the batches of immediate ALTER TABLE statements, and
// returns the batch's alterKind. prefix is the prefix of the records of the
// keys without a tenant.
func alterEntry(e logentry.Entry, prefix []byte, alters map[string]alterKind) (alterKind, bool) {
	for _, m := range e.Mutations {
		if put, ok := m.(logentry.TablePut); ok && bytes.HasPrefix(put.Key, prefix) {
			if kind, ok := alters[string(put.Key[len(prefix):])]; ok {
				return kind, true
			}
		}
	}
	return alterNonRename, false
}

type grantMoveKey struct {
	role   authz.RoleName
	priv   authz.Privilege
	schema string
}

type grantMoveSeen struct {
	hasPut bool
	hasDel bool
}

func tableGrantMoveKey(key []byte) (grantMoveKey, bool) {
	g, err := catalog.DecodeGrantKey(key)
	if err != nil || g.Target.Kind() != catalog.GrantTargetTable {
		return grantMoveKey{}, false
	}
	mk := g.Target.Match(catalog.GrantTargetCases[grantMoveKey]{
		Instance:   func() grantMoveKey { return grantMoveKey{} },
		Schema:     func(types.ValidName) grantMoveKey { return grantMoveKey{} },
		TenantType: func(types.ValidName, types.ValidName) grantMoveKey { return grantMoveKey{} },
		Table: func(s, _ types.ValidName) grantMoveKey {
			return grantMoveKey{role: g.Role, priv: g.Privilege, schema: s.String()}
		},
		Stream:   func(types.ValidName, types.ValidName) grantMoveKey { return grantMoveKey{} },
		Queue:    func(types.ValidName, types.ValidName) grantMoveKey { return grantMoveKey{} },
		Consumer: func(types.ValidName, types.ValidName) grantMoveKey { return grantMoveKey{} },
		Schedule: func(types.ValidName, types.ValidName) grantMoveKey { return grantMoveKey{} },
		Event:    func(types.ValidName, types.ValidName) grantMoveKey { return grantMoveKey{} },
	})
	return mk, true
}

// checkAlterEntry checks the entry e of a batch of immediate ALTER TABLE
// statements, which the frame fe holds on Meta.
func checkAlterEntry(fe commitlog.FrameEntry, e logentry.Entry, kind alterKind) []history.Violation {
	var moves map[grantMoveKey]grantMoveSeen
	if kind == alterWithRename {
		moves = map[grantMoveKey]grantMoveSeen{}
		for _, m := range e.Mutations {
			switch m := m.(type) {
			case logentry.TablePut:
				if mk, ok := tableGrantMoveKey(m.Key); ok {
					s := moves[mk]
					s.hasPut = true
					moves[mk] = s
				}
			case logentry.TableDelete:
				if mk, ok := tableGrantMoveKey(m.Key); ok {
					s := moves[mk]
					s.hasDel = true
					moves[mk] = s
				}
			}
		}
	}
	isGrantMove := func(key []byte) bool {
		if kind != alterWithRename || !bytes.HasPrefix(key, keys.Grant.Tag()) {
			return false
		}
		mk, ok := tableGrantMoveKey(key)
		if !ok {
			return false
		}
		s := moves[mk]
		return s.hasPut && s.hasDel
	}
	var vs []history.Violation
	add := func(format string, args ...any) {
		vs = append(vs, onlineViolation("OP-1", "the entry at LSN %d of %q of an immediate ALTER TABLE %s", fe.LSN, fe.ShardID, fmt.Sprintf(format, args...)))
	}
	for _, m := range e.Mutations {
		switch m := m.(type) {
		case logentry.TablePut:
			if !bytes.HasPrefix(m.Key, keys.Descriptor.Tag()) && !bytes.HasPrefix(m.Key, keys.Name.Tag()) && !bytes.HasPrefix(m.Key, keys.IdempotencyKey.Tag()) && !isGrantMove(m.Key) {
				add("writes the key %x, which is no name, no definition, no record of a key, and no grant move of a rename", m.Key)
			}
		case logentry.TableDelete:
			if !bytes.HasPrefix(m.Key, keys.Name.Tag()) && !isGrantMove(m.Key) {
				add("deletes the key %x, which is no name and no grant move of a rename", m.Key)
			}
		case logentry.TableDeleteRange:
			if bytes.HasPrefix(m.Lower, keys.TableRow.Tag()) || bytes.HasPrefix(m.Lower, keys.RowCell.Tag()) {
				add("deletes the range [%x, %x) of rows", m.Lower, m.Upper)
			}
		default:
			add("has the mutation %T", m)
		}
	}
	return vs
}

// checkAlterSync checks the entry e of the sync of the catalog to a Data
// Shard, which the frame fe holds, and which brings the catalog version v of
// an immediate ALTER TABLE to the shard.
func checkAlterSync(fe commitlog.FrameEntry, e logentry.Entry, v logentry.LSN) []history.Violation {
	dropped := map[uint64]bool{}
	for _, m := range e.Mutations {
		if del, ok := m.(logentry.TableDelete); ok && bytes.HasPrefix(del.Key, keys.Descriptor.Tag()) {
			if id, err := catalog.DecodeDescriptorKey(del.Key); err == nil {
				dropped[uint64(id)] = true
			}
		}
	}
	var vs []history.Violation
	add := func(format string, args ...any) {
		vs = append(vs, onlineViolation("OP-1", "the entry at LSN %d of %q of the sync of the immediate ALTER TABLE of the catalog version %d %s", fe.LSN, fe.ShardID, v, fmt.Sprintf(format, args...)))
	}
	rowTable := func(key []byte) (uint64, bool) {
		switch {
		case bytes.HasPrefix(key, keys.TableRow.Tag()):
			id, _, _, err := tablekey.DecodeTableRowPrefix(key, 0)
			return uint64(id), err == nil
		case bytes.HasPrefix(key, keys.RowCell.Tag()):
			id, _, _, err := tablekey.DecodeRowCellPrefix(key, 0)
			return uint64(id), err == nil
		default:
			return 0, false
		}
	}
	for _, m := range e.Mutations {
		switch m := m.(type) {
		case logentry.TablePut:
			if _, ok := rowTable(m.Key); ok {
				add("writes the row %x", m.Key)
			}
		case logentry.TableDelete:
			if _, ok := rowTable(m.Key); ok {
				add("deletes the row %x", m.Key)
			}
		case logentry.TableDeleteRange:
			if id, ok := rowTable(m.Lower); ok && !dropped[id] {
				add("deletes the range [%x, %x) of the rows of the table %d, whose definition stays", m.Lower, m.Upper, id)
			}
		}
	}
	return vs
}

type straddleRun = checkcore.StraddleRun

func straddleOf(ops []history.Op, i int) (st straddleRun, ok bool) {
	return checkcore.StraddleOf(ops, i)
}

const committed = checkcore.StraddleCommitted

// checkStraddles checks that each Transaction across a change ends as the
// change gives it. brokenAt is the second result of checkPlanned: a
// Transaction that was sent after the plan of its life broke can fail in
// another way, as the requests of the plan that it needs did not all run. It
// still must not commit where the change forbids that.
func checkStraddles(ops []history.Op, windows []history.DiskSpaceWindow, lives []workload.LifeClock, events []workload.EventTiming, brokenAt map[int]int) []history.Violation {
	var vs []history.Violation
	for i := range ops {
		st, ok := straddleOf(ops, i)
		if !ok {
			continue
		}
		want, got := st.Expect(), st.Got()
		txBody, _ := st.Tx.Request.Transaction()
		straddle, _ := txBody.Straddle.Get()
		broken, isBroken := brokenAt[st.Tx.Request.Life]
		switch {
		case got == want:
		case got == committed:
			vs = append(vs, onlineViolation("TX-3", "operation %d, a Transaction of the kind %s across the change of operation %d, committed, and the change gives it %s, as its run after the change in the commit order fails or gives another result", st.Tx.ID, straddle, st.Change.ID, want))
		case workload.NoAnswer(got):
		case got == reasons.DiskFull.Reason() && history.PossiblyFull(windows, st.Tx.Request.Life, st.Tx.Invoked, st.Tx.Ended):
		case (got == reasons.SnapshotExpired.Reason() || got == reasons.TxConflict.Reason()) && clockcheck.CanSnapshotExpire(lives, events, st.Tx):
			// The commit history goes back a little further than the longest
			// snapshot hold, so a snapshot past the hold limit can also fail
			// with TX_CONFLICT.
		case isBroken && st.Tx.Invoked > broken:
		default:
			vs = append(vs, onlineViolation("OP-1", "operation %d, a Transaction of the kind %s across the change of operation %d, failed with %s, and the change gives it %s: %s", st.Tx.ID, straddle, st.Change.ID, got, want, strings.TrimSpace(st.Tx.Error)))
		}
	}
	return vs
}

// oldDefinition holds the reasons of the errors of a statement that runs on a
// definition before a change that it needs.
var oldDefinition = map[string]bool{
	reasons.InvalidRequest.Reason():      true,
	reasons.TypeMismatch.Reason():        true,
	reasons.ObjectNotFound.Reason():      true,
	reasons.ObjectAlreadyExists.Reason(): true,
	reasons.DependentsExist.Reason():     true,
	reasons.NotNullViolation.Reason():    true,
}

// keptConflicting reports whether op is a batch that failed with
// TX_CONFLICT. A batch of the worker of the changes writes rows that the
// other workers write too, such as a hot row of altTypes, so it can conflict
// in each of its runs at the same time as the other batches. The server then
// runs it alone only when it is short, and fails it with TX_CONFLICT when it
// is long. The server decides which batches are long, by their run time: a
// batch whose last run took the limit of the server or longer is long in
// every life, also on a busy runner, and in a life with the clock fault
// faultShortBatchLimit each batch is long. A batch with a tenant ID that
// reads a SHARED table also fails with TX_CONFLICT when it conflicts in each
// of its runs alone. The error does not say which of these happened, and its
// message is not for programs, so a TX_CONFLICT of a batch is no violation
// in any life. The batch committed nothing, which the check of the
// transactions checks.
func keptConflicting(op history.Op) bool {
	return op.Request.Method() == history.MethodExecuteTx && op.Reason == reasons.TxConflict.Reason()
}

// checkPlanned checks the requests of the worker of the changes of ops, in
// each life. Each succeeds, or fails with the reason that its plan gives it
// (Request.FailsWith): the first that fails otherwise, while each one before
// it succeeded, breaks SH-3 with an error of an old definition, and OP-1
// with another error. Only a failure without an answer of the server
// (noAnswer), and a batch that kept conflicting (keptConflicting), are no
// violation. A request that does not succeed by its plan ends the check of
// the life, as the requests after it need it. brokenAt has, for each life
// whose check ended, the Invoked of that request.
func checkPlanned(ops []history.Op, windows []history.DiskSpaceWindow, lives []workload.LifeClock, events []workload.EventTiming) (vs []history.Violation, brokenAt map[int]int) {
	brokenAt = map[int]int{}
	for _, op := range ops {
		if op.Request == nil || !op.Request.Planned {
			continue
		}
		life := op.Request.Life
		failsWith, hasFail := op.Request.FailsWith.Get()
		minCat, _ := op.Request.MinCatalogVersion.Get()
		_, broken := brokenAt[life]
		switch {
		case broken, op.Outcome == history.OK:
		case op.Outcome == history.Fail && hasFail && op.Reason == failsWith:
		case op.Outcome == history.Fail && (workload.NoAnswer(op.Reason) || keptConflicting(op)):
			brokenAt[life] = op.Invoked
		case op.Outcome == history.Fail && op.Reason == reasons.DiskFull.Reason() && history.PossiblyFull(windows, life, op.Invoked, op.Ended):
			brokenAt[life] = op.Invoked
		case op.Outcome == history.Fail && op.Reason == reasons.SnapshotExpired.Reason() && clockcheck.CanSnapshotExpire(lives, events, op):
			brokenAt[life] = op.Invoked
		case op.Outcome == history.Fail && oldDefinition[op.Reason]:
			vs = append(vs, onlineViolation("SH-3", "operation %d of the worker of the changes, with the catalog version %q of the changes before it, which succeeded, failed with %s, an error of a definition before them: %s", op.ID, minCat, op.Reason, strings.TrimSpace(op.Error)))
			brokenAt[life] = op.Invoked
		case op.Outcome == history.Fail:
			vs = append(vs, onlineViolation("OP-1", "operation %d of the worker of the changes, after the requests before it succeeded, failed with %s, which its plan does not give it: %s", op.ID, op.Reason, strings.TrimSpace(op.Error)))
			brokenAt[life] = op.Invoked
		default:
			brokenAt[life] = op.Invoked
		}
	}
	return vs, brokenAt
}
