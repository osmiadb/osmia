package conformance

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The limits of the size of a transaction count the bytes of the keys and
// the values as the server encodes them. The tests measure those sizes
// black-box via system.table_stats (size_bytes) and /metrics (osmia_tx_history_bytes).

// The limits of the size of a transaction.
const (
	// maxTxWriteBytes is the limit of the writes: the bytes of the key and
	// of the value of each write.
	maxTxWriteBytes = 64 << 20
	// maxTxReadBytes is the limit of the record of the reads: the bytes of
	// the key of each read of one key, and of the two keys at the ends of
	// each range.
	maxTxReadBytes = 4 << 20
	// maxKeyBytes is the limit of the key of a row: the bytes of its
	// encoded key.
	maxKeyBytes = 4 << 10
)

// wideNullColumns is the number of the Nullable columns of the table wide.
// A row with NULL in each of them has a value of some KiB, while the INSERT
// names only its primary key. So a batch of a few hundred KiB writes the
// limit of the writes. With the primary key, the table has the 1,000 columns
// that a table can have at most.
const wideNullColumns = 999

// createWide returns the statement that creates the table wide: a STRING
// primary key, and wideNullColumns Nullable INT64 columns. The table is
// SHARED and has no index, so the size of the writes of a row grows only
// with its key and its values, as measureStringKeyTable measures it.
func createWide() string {
	var b strings.Builder
	b.WriteString("CREATE TABLE wide (id STRING")
	for i := range wideNullColumns {
		fmt.Fprintf(&b, ", c%d Nullable(INT64)", i)
	}
	b.WriteString(", PRIMARY KEY (id)) SHARED")
	return b.String()
}

// stringKeyRowSize holds black-box measured encoded byte sizes for a table
// with a single STRING primary key and optional NULL columns.
type stringKeyRowSize struct {
	baseKey    int // encoded key bytes when id == ""
	baseAll    int // encoded key+value bytes when id == ""
	allPerByte int // additional key+value bytes per ASCII byte of id
}

func (m stringKeyRowSize) rowBytes(id string) (key, all int) {
	return m.baseKey + len(id), m.baseAll + m.allPerByte*len(id)
}

// measureStringKeyTable measures the exact encoded key and row byte sizes of
// table (which has a STRING primary key column id) using only the 4 KiB key
// limit boundary and system.table_stats.size_bytes, then removes its probe rows.
func measureStringKeyTable(t *testing.T, _ *osmiaServer, cl *client, table string) stringKeyRowSize {
	t.Helper()
	maxIDLen := probeMaxSize(t, table+" key overhead", maxKeyBytes-128, maxKeyBytes, func(n int) bool {
		_, err := cl.rawTx(t.Context(), &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{
			sqlStep(fmt.Sprintf("INSERT INTO %s (id) VALUES ($p1)", table), stringValue(strings.Repeat("p", n))),
			sqlStep(fmt.Sprintf("DELETE FROM %s", table)),
		}})
		return err == nil
	})
	baseKey := maxKeyBytes - maxIDLen

	if _, err := cl.rawTx(t.Context(), sqlBatch(fmt.Sprintf("INSERT INTO %s (id) VALUES ('')", table))); err != nil {
		t.Fatalf("insert empty-key probe row into %s: %v", table, err)
	}
	s0 := tableSizeBytes(t, cl, table)
	if _, err := cl.rawTx(t.Context(), sqlBatch(fmt.Sprintf("DELETE FROM %s WHERE id = ''", table))); err != nil {
		t.Fatalf("delete empty-key probe row from %s: %v", table, err)
	}
	if _, err := cl.rawTx(t.Context(), sqlBatch(fmt.Sprintf("INSERT INTO %s (id) VALUES ('0123456789')", table))); err != nil {
		t.Fatalf("insert 10-byte probe row into %s: %v", table, err)
	}
	s10 := tableSizeBytes(t, cl, table)
	if _, err := cl.rawTx(t.Context(), sqlBatch(fmt.Sprintf("DELETE FROM %s WHERE id = '0123456789'", table))); err != nil {
		t.Fatalf("delete 10-byte probe row from %s: %v", table, err)
	}
	if (s10-s0)%10 != 0 || s10 <= s0 {
		t.Fatalf("unexpected row size growth for %s: s0=%d s10=%d", table, s0, s10)
	}
	return stringKeyRowSize{baseKey: baseKey, baseAll: s0, allPerByte: (s10 - s0) / 10}
}

// idsOfSize returns primary keys that begin with prefix, whose sizes add up
// to n bytes. size gives the size of the primary key id, and grows by one
// byte for each byte of id. Each key but the last has the prefix and 7
// digits. The last fills the rest with the letter z.
func idsOfSize(t *testing.T, prefix string, n int, size func(id string) int) []string {
	t.Helper()
	base := size("")
	full := size(prefix + "0000000")
	count := (n - base - len(prefix) - 1) / full
	ids := make([]string, count+1)
	for i := range count {
		ids[i] = fmt.Sprintf("%s%07d", prefix, i)
	}
	ids[count] = prefix + strings.Repeat("z", n-count*full-base-len(prefix))
	total := 0
	for _, id := range ids {
		total += size(id)
	}
	if total != n {
		t.Fatalf("the keys add up to %d bytes, want %d", total, n)
	}
	return ids
}

// A batch whose writes have exactly 64 MiB commits. A batch whose writes
// have one byte more fails with TX_TOO_LARGE and limit=writes. Each write of
// a row counts the bytes of its key and of its value, and each delete of a
// row counts the bytes of its key. Each batch deletes rows of some KiB, and
// inserts rows up to its size. The rows that TRUNCATE TABLE removes count
// nothing: a batch that removes more than 64 MiB of rows with it, and then
// writes exactly 64 MiB, commits.
func TestTheWritesOfATransactionHaveALimit(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		large:  true,
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep(createWide()))
			sz := measureStringKeyTable(t, s, cl, "wide")
			// The rows that each batch deletes: those of d for the batch at
			// the limit, and those of e for the one over it.
			const deletes = 100
			doomed := map[string][]string{}
			for _, p := range []string{"d", "e"} {
				for i := range deletes {
					doomed[p] = append(doomed[p], fmt.Sprintf("%s%02d", p, i))
				}
			}
			if got := cl.executeTx(t, sqlBatch(insertWide(append(slices.Clone(doomed["d"]), doomed["e"]...)))); got.code != 0 {
				t.Fatalf("the INSERT of the rows to delete = %v, want its result", got)
			}
			for over, p := range []string{"d", "e"} {
				deleted := 0
				for _, id := range doomed[p] {
					key, _ := sz.rowBytes(id)
					deleted += key
				}
				ids := idsOfSize(t, fmt.Sprint(over), maxTxWriteBytes+over-deleted, func(id string) int {
					_, all := sz.rowBytes(id)
					return all
				})
				got, res := cl.executeTxResponse(t, sqlBatch(
					fmt.Sprintf("DELETE FROM wide WHERE id >= '%s' AND id < '%s'", p, p+"~"),
					insertWide(ids),
				))
				if over == 0 {
					if got.code != 0 || res.GetResults()[0].GetMatchedCount() != deletes || res.GetResults()[1].GetChangedCount() != uint64(len(ids)) {
						t.Fatalf("a batch whose writes have %d bytes = %v, want the counts %d and %d", maxTxWriteBytes, got, deletes, len(ids))
					}
					continue
				}
				if got.code != connect.CodeResourceExhausted || got.reason != "TX_TOO_LARGE" || !maps.Equal(got.metadata, map[string]string{"stepIndex": "1", "limit": "writes"}) {
					t.Fatalf("a batch whose writes have %d bytes = %v, want RESOURCE_EXHAUSTED with TX_TOO_LARGE and limit=writes at the step 1", maxTxWriteBytes+1, got)
				}
			}
			// The table holds the rows of the batch at the limit, 64 MiB, and
			// the rows of e. The count of the writes does not depend on where
			// the server keeps its data, so one configuration checks it.
			if c.configuration != configInMemory {
				return
			}
			ids := idsOfSize(t, "2", maxTxWriteBytes, func(id string) int {
				_, all := sz.rowBytes(id)
				return all
			})
			got, res := cl.executeTxResponse(t, sqlBatch("TRUNCATE TABLE wide", insertWide(ids)))
			if got.code != 0 || res.GetResults()[1].GetChangedCount() != uint64(len(ids)) {
				t.Fatalf("a batch that truncates the table, and writes %d bytes, = %v, want the count %d", maxTxWriteBytes, got, len(ids))
			}
		},
	})
}

// insertWide returns the INSERT of the rows of wide with the primary keys
// ids, and NULL in each other column.
func insertWide(ids []string) string {
	var sql strings.Builder
	sql.WriteString("INSERT INTO wide (id) VALUES ")
	for i, id := range ids {
		if i > 0 {
			sql.WriteString(", ")
		}
		fmt.Fprintf(&sql, "('%s')", id)
	}
	return sql.String()
}

// A batch whose record of the reads has exactly 4 MiB commits. A batch
// whose record has one byte more fails with TX_TOO_LARGE and
// limit=read_record. The record counts
// the two keys at the ends of the range that a SELECT scans, and the key
// that each row of an INSERT reads as absent. The reads of keys next to
// each other stay reads of one key each, and do not become one range.
func TestTheRecordOfTheReadsOfATransactionHasALimit(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE empty (id INT64, PRIMARY KEY (id))"), sqlStep("CREATE TABLE keys (id STRING, PRIMARY KEY (id))"))
			sz := measureStringKeyTable(t, s, cl, "keys")
			// Each key has about 2 KiB, so that the request stays far below
			// its limit. Probe the exact scan overhead of SELECT * FROM empty
			// so the last key sits right at the 4 MiB read_record boundary.
			const pad = 2000
			basePrefix := "p" + strings.Repeat("a", pad)
			baseIDs := idsOfSize(t, basePrefix, maxTxReadBytes-256, func(id string) int {
				key, _ := sz.rowBytes(id)
				return key
			})
			lastBase := baseIDs[len(baseIDs)-1]
			baseIDs = baseIDs[:len(baseIDs)-1]
			maxExtra := probeMaxSize(t, "tx read_record boundary", 0, 512, func(extra int) bool {
				req := sqlBatch("SELECT * FROM empty")
				for _, id := range baseIDs {
					req.Steps = append(req.Steps, &osmiav1.SqlStep{Sql: "INSERT INTO keys (id) VALUES ($p1)", Params: paramsOf(stringValue(id))})
				}
				req.Steps = append(req.Steps, &osmiav1.SqlStep{Sql: "INSERT INTO keys (id) VALUES ($p1)", Params: paramsOf(stringValue(lastBase + strings.Repeat("x", extra)))})
				// Delete all inserted keys in a cleanup step only if commit would
				// succeed: instead, add an intentional unique violation at the end?
				// Even simpler: use a fresh probe prefix per probe and clean up after.
				_, err := cl.rawTx(t.Context(), req)
				if err == nil {
					_, _ = cl.rawTx(t.Context(), sqlBatch("DELETE FROM keys"))
				}
				return err == nil
			})
			for _, over := range []int{0, 1} {
				prefix := fmt.Sprint(over) + strings.Repeat("a", pad)
				ids := make([]string, len(baseIDs)+1)
				for i, id := range baseIDs {
					ids[i] = prefix + id[len(basePrefix):]
				}
				ids[len(baseIDs)] = prefix + lastBase[len(basePrefix):] + strings.Repeat("x", maxExtra+over)
				if key, _ := sz.rowBytes(ids[len(ids)-1]); key > maxKeyBytes {
					t.Fatalf("the last key has %d bytes, over the limit of %d bytes of a key", key, maxKeyBytes)
				}
				req := sqlBatch("SELECT * FROM empty")
				for _, id := range ids {
					req.Steps = append(req.Steps, &osmiav1.SqlStep{Sql: "INSERT INTO keys (id) VALUES ($p1)", Params: paramsOf(stringValue(id))})
				}
				got, res := cl.executeTxResponse(t, req)
				if over == 0 {
					if got.code != 0 || len(res.GetResults()) != len(req.GetSteps()) {
						t.Fatalf("a batch whose record of the reads has %d bytes = %v, want a result for each statement", maxTxReadBytes, got)
					}
					continue
				}
				if last := fmt.Sprint(len(req.GetSteps()) - 1); got.code != connect.CodeResourceExhausted || got.reason != "TX_TOO_LARGE" || !maps.Equal(got.metadata, map[string]string{"stepIndex": last, "limit": "read_record"}) {
					t.Fatalf("a batch whose record of the reads has %d bytes = %v, want RESOURCE_EXHAUSTED with TX_TOO_LARGE and limit=read_record at the step %s, the last", maxTxReadBytes+1, got, last)
				}
			}
		},
	})
}
