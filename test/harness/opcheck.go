package harness

import (
	"bytes"
	"fmt"
	"strings"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/defs/keys"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// CheckNameOnline is the name of the check of the online changes of the
// definitions of tables.
const CheckNameOnline = "online"

// onlineViolation returns a violation of invariant that the check of the
// online changes found.
func onlineViolation(invariant, format string, args ...any) Violation {
	return Violation{Check: CheckNameOnline, Invariant: invariant, Message: fmt.Sprintf(format, args...)}
}

// CheckOnlineChanges checks OP-1 on the immediate ALTER TABLE statements of a
// run on a server: the invariants hold while the definitions change, which
// the other checks check on the same run, and these rules of the changes,
// which make them immediate and online:
//
//   - The committed entry of a batch of immediate ALTER TABLE statements, on
//     Meta, writes only names and definitions of the catalog, the record of
//     its idempotency key, and deletes of the ranges of the keys of the
//     indexes, the unique constraints, and the counters that the change
//     takes away. It writes no row, and deletes no range of rows.
//
//   - The entries of the sync of such a batch to each Data Shard write no
//     row, and delete no range of rows, no rows of the Columnar Store, of a
//     table whose definition stays. They change the columns of an
//     Append-Only table with a ColumnarAlterTable, which writes no part.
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
// (keptConflicting).
//
// frames are the committed CommitLog frames of every shard in their order,
// and ops the history of the run.
func CheckOnlineChanges(frames []commitlog.FrameEntry, ops []Op) []Violation {
	alters := map[string]bool{}
	for _, op := range ops {
		if op.Request != nil && op.Request.Key != "" && immediateAlters(op.Request.Steps) {
			alters[op.Request.Key] = true
		}
	}
	vs := append(checkStraddles(ops), checkPlanned(ops)...)
	prefix, err := keyspace.IdempotencyKeyPrefix(keyspace.NoTenant())
	if err != nil {
		return append(vs, onlineViolation("OP-1", "the prefix of the records of the idempotency keys does not encode: %v", err))
	}
	var versions []logentry.LSN
	shardVer := map[string]logentry.LSN{}
	for _, fe := range frames {
		e, err := logentry.DecodeEntry(fe.LSN, fe.Data)
		if err != nil {
			continue
		}
		if fe.ShardID == shardmap.MetaID {
			if alterEntry(e, prefix, alters) {
				versions = append(versions, fe.LSN)
				vs = append(vs, checkAlterEntry(fe, e)...)
			}
			continue
		}
		if e.CatalogVersion == 0 {
			continue
		}
		prev := shardVer[fe.ShardID]
		shardVer[fe.ShardID] = e.CatalogVersion
		for _, v := range versions {
			if v > prev && v <= e.CatalogVersion {
				vs = append(vs, checkAlterSync(fe, e, v)...)
				break
			}
		}
	}
	return vs
}

// immediateAlters reports whether steps are ALTER TABLE statements, each
// without IN BACKGROUND.
func immediateAlters(steps []Step) bool {
	if len(steps) == 0 {
		return false
	}
	for _, st := range steps {
		p, err := syntax.Parse(st.SQL)
		if err != nil {
			return false
		}
		a, ok := p.Statement.(*syntax.AlterTable)
		if !ok || a.InBackground {
			return false
		}
	}
	return true
}

// alterEntry reports whether the entry e writes the record of a key of
// alters, the keys of the batches of immediate ALTER TABLE statements.
// prefix is the prefix of the records of the keys without a tenant.
func alterEntry(e logentry.Entry, prefix []byte, alters map[string]bool) bool {
	for _, m := range e.Mutations {
		if put, ok := m.(logentry.TablePut); ok && bytes.HasPrefix(put.Key, prefix) && alters[string(put.Key[len(prefix):])] {
			return true
		}
	}
	return false
}

// checkAlterEntry checks the entry e of a batch of immediate ALTER TABLE
// statements, which the frame fe holds on Meta.
func checkAlterEntry(fe commitlog.FrameEntry, e logentry.Entry) []Violation {
	var vs []Violation
	add := func(format string, args ...any) {
		vs = append(vs, onlineViolation("OP-1", "the entry at LSN %d of %q of an immediate ALTER TABLE %s", fe.LSN, fe.ShardID, fmt.Sprintf(format, args...)))
	}
	for _, m := range e.Mutations {
		switch m := m.(type) {
		case logentry.TablePut:
			if !bytes.HasPrefix(m.Key, keys.Descriptor.Tag()) && !bytes.HasPrefix(m.Key, keys.Name.Tag()) && !bytes.HasPrefix(m.Key, keys.IdempotencyKey.Tag()) {
				add("writes the key %x, which is no name, no definition, and no record of a key", m.Key)
			}
		case logentry.TableDelete:
			if !bytes.HasPrefix(m.Key, keys.Name.Tag()) {
				add("deletes the key %x, which is no name", m.Key)
			}
		case logentry.TableDeleteRange:
			if bytes.HasPrefix(m.Lower, keys.TableRow.Tag()) {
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
func checkAlterSync(fe commitlog.FrameEntry, e logentry.Entry, v logentry.LSN) []Violation {
	dropped := map[uint64]bool{}
	for _, m := range e.Mutations {
		if del, ok := m.(logentry.TableDelete); ok && bytes.HasPrefix(del.Key, keys.Descriptor.Tag()) {
			if id, err := catalog.DecodeDescriptorKey(del.Key); err == nil {
				dropped[uint64(id)] = true
			}
		}
	}
	var vs []Violation
	add := func(format string, args ...any) {
		vs = append(vs, onlineViolation("OP-1", "the entry at LSN %d of %q of the sync of the immediate ALTER TABLE of the catalog version %d %s", fe.LSN, fe.ShardID, v, fmt.Sprintf(format, args...)))
	}
	rowTable := func(key []byte) (uint64, bool) {
		if !bytes.HasPrefix(key, keys.TableRow.Tag()) {
			return 0, false
		}
		id, _, _, err := keyspace.DecodeTableRowPrefix(key, false)
		return id, err == nil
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
		case logentry.ColumnarAppend:
			add("appends rows to the Append-Only table %d", m.TableID)
		case logentry.ColumnarDelete:
			if !dropped[m.TableID] {
				add("deletes rows of the Append-Only table %d, whose definition stays", m.TableID)
			}
		case logentry.ExpireColumnarParts:
			add("expires days of the Append-Only table %d", m.TableID)
		}
	}
	return vs
}

// straddleRun is a Transaction of the load that ran across a change of a
// definition, with the change that its client sent between its statements.
type straddleRun struct {
	tx, change Op
}

// straddleOf returns ops[i] with its change, when ops[i] is a Transaction
// across a change whose change committed, whose outcome is known, and whose
// client cut no connection. The change is the first batch of immediate
// ALTER TABLE statements that the client of the Transaction sent while the
// Transaction ran. ok is false otherwise.
func straddleOf(ops []Op, i int) (st straddleRun, ok bool) {
	tx := ops[i]
	if tx.Request == nil || tx.Request.Straddle == "" || tx.Outcome == Unknown || tx.Ended < 0 || tx.Cut {
		return straddleRun{}, false
	}
	for _, op := range ops {
		if op.Worker != tx.Worker || op.Invoked <= tx.Invoked || op.Invoked >= tx.Ended || op.Request == nil || op.Request.Method == MethodTransaction || !immediateAlters(op.Request.Steps) {
			continue
		}
		return straddleRun{tx: tx, change: op}, op.Outcome == OK
	}
	return straddleRun{}, false
}

// committed is how a Transaction that committed ends, for expect and got.
const committed = "a commit"

// expect returns how the Transaction of st ends, as the rules of the
// changes say: committed, or the reason of its error.
func (st straddleRun) expect() string {
	switch st.tx.Request.Straddle {
	case StraddleWriteDropped:
		return reasons.ObjectNotFound.Reason()
	case StraddleReadDroppedWrite, StraddleUsedPartWrite, StraddleIndexScannedWrite:
		return reasons.TxConflict.Reason()
	}
	return committed
}

// got returns how the Transaction of st ended: committed, or the reason of
// its error.
func (st straddleRun) got() string {
	if st.tx.Outcome == OK {
		return committed
	}
	return st.tx.Reason
}

// checkStraddles checks the Transactions of ops that ran across a change
// of a definition: each ends as the change gives it. Only a failure without
// an answer of the server decides nothing (noAnswer).
func checkStraddles(ops []Op) []Violation {
	var vs []Violation
	for i := range ops {
		st, ok := straddleOf(ops, i)
		if !ok {
			continue
		}
		want, got := st.expect(), st.got()
		switch {
		case got == want:
		case got == committed:
			vs = append(vs, onlineViolation("TX-3", "operation %d, a Transaction of the kind %s across the change of operation %d, committed, and the change gives it %s, as its run after the change in the commit order fails or gives another result", st.tx.ID, st.tx.Request.Straddle, st.change.ID, want))
		case noAnswer(got):
		default:
			vs = append(vs, onlineViolation("OP-1", "operation %d, a Transaction of the kind %s across the change of operation %d, failed with %s, and the change gives it %s: %s", st.tx.ID, st.tx.Request.Straddle, st.change.ID, got, want, strings.TrimSpace(st.tx.Error)))
		}
	}
	return vs
}

// noAnswer reports whether a request that failed with the reason has no
// answer of a server that ran it: no reason, of an error of the connection
// or of a server that a fault ended, or LEADER_UNAVAILABLE, of a server that
// stops.
func noAnswer(reason string) bool {
	return reason == "" || reason == reasons.LeaderUnavailable.Reason()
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
func keptConflicting(op Op) bool {
	return op.Request.Method == MethodExecuteTx && op.Reason == reasons.TxConflict.Reason()
}

// checkPlanned checks the requests of the worker of the changes of ops, in
// each life. Each succeeds, or fails with the reason that its plan gives it
// (Request.FailsWith): the first that fails otherwise, while each one before
// it succeeded, breaks SH-3 with an error of an old definition, and OP-1
// with another error. Only a failure without an answer of the server
// (noAnswer), and a batch that kept conflicting (keptConflicting), are no
// violation. A request that does not succeed by its plan ends the check of
// the life, as the requests after it need it.
func checkPlanned(ops []Op) []Violation {
	var vs []Violation
	broken := map[int]bool{}
	for _, op := range ops {
		if op.Request == nil || !op.Request.Planned {
			continue
		}
		life := op.Request.Life
		switch {
		case broken[life], op.Outcome == OK:
		case op.Outcome == Fail && op.Request.FailsWith != "" && op.Reason == op.Request.FailsWith:
		case op.Outcome == Fail && (noAnswer(op.Reason) || keptConflicting(op)):
			broken[life] = true
		case op.Outcome == Fail && oldDefinition[op.Reason]:
			vs = append(vs, onlineViolation("SH-3", "operation %d of the worker of the changes, with the catalog version %q of the changes before it, which succeeded, failed with %s, an error of a definition before them: %s", op.ID, op.Request.MinCatalogVersion, op.Reason, strings.TrimSpace(op.Error)))
			broken[life] = true
		case op.Outcome == Fail:
			vs = append(vs, onlineViolation("OP-1", "operation %d of the worker of the changes, after the requests before it succeeded, failed with %s, which its plan does not give it: %s", op.ID, op.Reason, strings.TrimSpace(op.Error)))
			broken[life] = true
		default:
			broken[life] = true
		}
	}
	return vs
}
