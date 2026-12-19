package workload

import "github.com/osmiadb/osmia/test/harness/history"

// FlipTable holds one row, which the setup of the load writes and no other
// request changes, and which each life reads. Its value FlipValue is a
// string that no other item of the storage engine holds, so that a changed
// bit of a committed file can land in a value that a Query of the life
// reads: a read that does not check the checksum of its block then returns
// another row (SE-6).
const (
	FlipTable       = "flip_target"
	FlipValue       = "the value of the row that a changed bit of a committed file of the storage engine reaches"
	CreateFlipTable = "CREATE TABLE " + FlipTable + " (id INT64, v STRING, PRIMARY KEY (id))"
)

// FlipSetupStep returns the insert of the row of FlipTable.
func FlipSetupStep() history.Step {
	return history.Step{SQL: "INSERT INTO " + FlipTable + " (id, v) VALUES (1, $p1)", Params: []history.Value{history.StringValue(FlipValue)}}
}

// FlipFinalRead returns the Query of the row of FlipTable.
func FlipFinalRead() TxOp {
	return TxOp{Method: history.MethodQuery, Steps: []history.Step{SelectAll(FlipTable)}}
}
