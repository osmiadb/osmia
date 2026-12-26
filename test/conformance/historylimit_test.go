package conformance

import (
	"fmt"
	"strings"
	"testing"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// maxHistoryBytes is the limit of the history of the committed writes, for
// the whole instance: the bytes of the keys of its entries.
const maxHistoryBytes = 128 << 20

// historyRowsPerBatch is the number of the rows of y that one batch of the
// test of the history writes. An INSERT reads the key of each row, so the
// keys of one batch stay under the limit of the record of the reads, 4 MiB.
const historyRowsPerBatch = 1000

// keysOfSize returns primary keys of a STRING-key table whose encoded keys
// add up to n bytes. Each key has at most maxKeyBytes, so few rows make n.
// Each key has 7 digits and then the letter y.
func keysOfSize(t *testing.T, sz stringKeyRowSize, n int) []string {
	t.Helper()
	size := func(id string) int {
		key, _ := sz.rowBytes(id)
		return key
	}
	// The size of a key grows by one byte for each byte of its id.
	base := size("")
	smallest := base + 7
	sizes := make([]int, n/maxKeyBytes, n/maxKeyBytes+1)
	for i := range sizes {
		sizes[i] = maxKeyBytes
	}
	switch r := n % maxKeyBytes; {
	case r >= smallest:
		sizes = append(sizes, r)
	case r > 0:
		// Split the last full key and the rest into two keys of about half.
		last := maxKeyBytes + r
		sizes[len(sizes)-1] = last / 2
		sizes = append(sizes, last-last/2)
	}
	ids := make([]string, len(sizes))
	total := 0
	for i, s := range sizes {
		ids[i] = fmt.Sprintf("%07d", i) + strings.Repeat("y", s-smallest)
		total += size(ids[i])
	}
	if total != n {
		t.Fatalf("the keys add up to %d bytes, want %d", total, n)
	}
	return ids
}

// historyCounts reads from /metrics the size of the history and the
// conflicts of BATCH_TX that its limit caused.
func historyCounts(t *testing.T, s *osmiaServer) (size, limited float64) {
	t.Helper()
	families := endpointsScrape(t, s)
	for _, m := range families["osmia_tx_history_bytes"].GetMetric() {
		size = m.GetGauge().GetValue()
	}
	for _, m := range families["osmia_tx_history_limit_conflicts_total"].GetMetric() {
		if endpointsLabels(m)["kind"] == "BATCH_TX" {
			limited = m.GetCounter().GetValue()
		}
	}
	return size, limited
}

// Batch A writes a row of x, and waits at the hold point. Batches B then
// commit rows of y whose keys add up to exactly the limit of the history,
// and A commits with no conflict. On a second server, the keys add up to one
// byte more. The table y is SHARED and has no index, so the size of the keys
// that a row of y writes grows only with its primary key. The history then drops the first entry of B, which is after the
// snapshot of A. So A conflicts, runs again, and commits, and both counters
// of the conflicts count it.
func TestTheHistoryOfTheCommittedWritesHasALimit(t *testing.T) {
	const createHistoryKeys = "CREATE TABLE y (id STRING, PRIMARY KEY (id)) SHARED"
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("loading 64 MiB of conflict history does not depend on entry point"),
		config: AllConfigs(),
		send:   BatchOnly("it holds a batch at a point of the path of a batch, and the server runs that batch again after a conflict"),
		large:  true,
		run: func(t *testing.T, c combination) {
			// Measure exact encoded key size for table y on a probe server so
			// the test servers start with an empty conflict history.
			probeSrv := startIn(t, configInMemory)
			probeCl := newClient(t, probeSrv, c.entryPoint)
			probeCl.execDDL(t, sqlStep(createHistoryKeys))
			sz := measureStringKeyTable(t, probeSrv, probeCl, "y")
			if code := probeSrv.stop(t); code != 0 {
				t.Errorf("probe osmia exited with %d after SIGTERM, want 0", code)
			}
			for over := range 2 {
				// Pass GOMEMLIMIT=4GiB so the Global Shard history and
				// RefCommitHistory together stay under the node-wide history
				// cap (512 MiB) and this test checks the shard cap alone.
				s, control := startControlledIn(t, c.configuration, "GOMEMLIMIT=4GiB")
				cl := newClient(t, s, c.entryPoint)
				cl.execDDL(t, sqlStep(createHistoryKeys), sqlStep("CREATE TABLE x (id INT64, PRIMARY KEY (id))"))
				// Insert one probe row of y larger than Meta's DDL history so
				// osmia_tx_history_bytes reports the Global Shard's exact
				// starting size (including the two CREATE TABLE entries that
				// share the initial segment with y's first batch).
				probeID := "p" + strings.Repeat("p", 1024)
				got, _ := heldBatch(t, cl, control, sqlBatch("INSERT INTO x (id) VALUES (1)"), func() {
					if res := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{sqlStep("INSERT INTO y (id) VALUES ("+marks(0, 1)+")", stringValue(probeID))}}); res.code != 0 {
						t.Errorf("probe insert into y = %v, want its results", res)
						return
					}
					used, _ := historyCounts(t, s)
					ids := keysOfSize(t, sz, maxHistoryBytes-int(used)+over)
					for start := 0; start < len(ids); start += historyRowsPerBatch {
						chunk := ids[start:min(start+historyRowsPerBatch, len(ids))]
						var sql strings.Builder
						params := make([]*osmiav1.Value, len(chunk))
						sql.WriteString("INSERT INTO y (id) VALUES ")
						for i, id := range chunk {
							if i > 0 {
								sql.WriteString(", ")
							}
							sql.WriteString("(" + marks(i, 1) + ")")
							params[i] = stringValue(id)
						}
						// A failure here must not end the test: batch A
						// still waits at the hold point.
						if got := cl.executeTx(t, &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{sqlStep(sql.String(), params...)}}); got.code != 0 {
							t.Errorf("the batch of the rows %d to %d of y = %v, want its results", start, start+len(chunk)-1, got)
							return
						}
					}
					size, _ := historyCounts(t, s)
					if over == 0 {
						if size != float64(maxHistoryBytes) {
							t.Errorf("osmia_tx_history_bytes = %v at exactly %d bytes, want %d", size, maxHistoryBytes, maxHistoryBytes)
						}
					} else {
						const minRetained = float64(maxHistoryBytes) * 15 / 16
						if size < minRetained || size > float64(maxHistoryBytes) {
							t.Errorf("osmia_tx_history_bytes = %v after crossing %d bytes, want in [%v, %d]", size, maxHistoryBytes, minRetained, maxHistoryBytes)
						}
					}
				})
				if got.code != 0 {
					t.Fatalf("batch A after keys of %d bytes = %v, want its results", maxHistoryBytes+over, got)
				}
				_, limited := historyCounts(t, s)
				if n := batchTxCounts(t, s); n.conflicts != float64(over) || limited != float64(over) {
					t.Errorf("after keys of %d bytes, the metrics count %v conflicts and %v conflicts of the limit, want %d and %d", maxHistoryBytes+over, n.conflicts, limited, over, over)
				}
				if code := s.stop(t); code != 0 {
					t.Errorf("osmia exited with %d after SIGTERM, want 0", code)
				}
			}
		},
	})
}
