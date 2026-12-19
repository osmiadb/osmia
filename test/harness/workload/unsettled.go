package workload

import "github.com/osmiadb/osmia/test/harness/history"

// UnsettledCreateSteps returns the statements of the setup that create the
// tenant types, the Stream, and the Queue of the probes of DROP TYPE.
func UnsettledCreateSteps() []history.Step {
	out := []history.Step{{SQL: "CREATE TENANT TYPE " + TpsType + " AS STRING"}, {SQL: "CREATE TENANT TYPE " + TpqType + " AS INT64"}}
	for _, s := range TypeProbeObjects {
		out = append(out, history.Step{SQL: s.Create()})
	}
	return out
}
