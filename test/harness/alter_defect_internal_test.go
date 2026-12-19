//go:build osmiatest

package harness

import (
	"github.com/osmiadb/osmia/test/harness/workload"
	"math/rand/v2"
	"testing"
)

// alterWorker is the script of the requests of the worker of the changes of
// the definitions (alterPlan), without the other workers. It plans them with
// random numbers of its own, so the script is the same for each seed.
func alterWorker(_ workload.TxLoad, p *workload.Planner) []workload.TxOp {
	return p.AlterPlan(rand.New(rand.NewPCG(0, 0)))
}

// TestRunFaultsReportsAnAlterThatRewritesRows runs the changes of the
// definitions on a server with a defect of the sync of the catalog: the
// sync of an immediate ALTER TABLE of a standard table to a Data Shard
// writes each row of the table again. The changes alter altA, whose rows
// the setup inserts on the global shard, and the check of the online
// changes reports OP-1.
func TestRunFaultsReportsAnAlterThatRewritesRows(t *testing.T) {
	checkDefect(t, "alter_table_rewrites_rows", ofInvariant("OP-1"), serverScript(alterWorker))
}

// TestRunFaultsReportsACommitAcrossAChangeOfAPartThatItUsed runs the
// changes of the definitions on a server with a defect of the commit: a
// change of a part of the definition of a column that a statement of a
// transaction used, such as the DEFAULT of a column that an INSERT left
// out, or the type of a column that it read, is no conflict. Across each
// such change of altTypes, the worker of the changes runs a Transaction
// that uses the part. The Transaction commits, and the check of the online
// changes reports TX-3.
func TestRunFaultsReportsACommitAcrossAChangeOfAPartThatItUsed(t *testing.T) {
	checkDefect(t, "used_column_part_kept", ofInvariant("TX-3"), serverScript(alterWorker))
}
