package harness

import (
	"bytes"
	"encoding/json/v2"
	"fmt"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/storage/columnar"
)

// opDropC is the operation of dropRequests that drops the table t1, which
// opCreateC created.
const opDropC = scriptLen + 1

// The markers of the batches of dropRequests that drop or repopulate a table.
const (
	markerDropC      = 8
	markerRecreateT0 = 11
	markerInsertC    = 22
	markerInsertT0   = 23
)

// dropRequests are the requests of scriptRequests, and then these requests:
// an insert into t1; a drop of t1; a Query of t1 and an insert into t1,
// which both fail with OBJECT_NOT_FOUND; a drop of t1 with IF EXISTS, which
// changes nothing; a batch that drops t0 with IF EXISTS and creates it
// again, followed by an insert into t0; and a Query of the new t0.
func dropRequests() []txOp {
	marked := func(m int64, steps ...Step) txOp {
		marker := Step{SQL: "INSERT INTO " + markerTable + " (id) VALUES (?)", Params: []Value{Int64Value(m)}}
		return txOp{method: MethodExecuteTx, steps: append(steps, marker)}
	}
	ddl := func(m int64, steps ...Step) txOp {
		return txOp{method: MethodExecuteTx, steps: steps, key: ddlMarkerKey(m)}
	}
	insert := func(table string, k int64) Step {
		return Step{SQL: "INSERT INTO " + table + " " + insertColumns + " VALUES (?, ?, ?, ?)", Params: []Value{Int64Value(k), StringValue("g"), NullValue(), Int64Value(startAmount)}}
	}
	return append(scriptRequests(),
		marked(markerInsertC, insert("t1", 1)),
		ddl(markerDropC, dropData("t1", false)),
		txOp{method: MethodQuery, steps: []Step{selectAll("t1")}},
		marked(9, insert("t1", 2)),
		ddl(10, dropData("t1", true)),
		ddl(markerRecreateT0, dropData("t0", true), Step{SQL: createData("t0", false)}),
		marked(markerInsertT0, insert("t0", 5)),
		txOp{method: MethodQuery, steps: []Step{selectAll("t0")}},
	)
}

// dropOutcomes are the outcomes of the operations of dropRequests.
var dropOutcomes = slices.Concat(scriptOutcomes, []Outcome{OK, OK, Fail, Fail, OK, OK, OK, OK})

// dropScript runs dropRequests on a server, and returns the history, the
// commits, the state of the server at its stop, and the content of its
// Table / State layer, with a copy of its map of the tables.
func dropScript(t *testing.T) ([]Op, []Commit, State, Model) {
	t.Helper()
	ops, commits, m := runScript(t, dropRequests(), dropOutcomes)
	m.Tables = maps.Clone(m.Tables)
	return ops, commits, State{LSN: commits[len(commits)-1].LSN}, m
}

// droppedID returns the ID of the table that the entry of the commit c
// drops.
func droppedID(t *testing.T, c Commit) catalog.ObjectID {
	t.Helper()
	for _, eff := range effectsOf(t, c) {
		if d, ok := eff.(logentry.TableDelete); ok {
			if id, err := catalog.DecodeDescriptorKey(d.Key); err == nil {
				return id
			}
		}
	}
	t.Fatalf("the entry at LSN %d drops no table", c.LSN)
	return 0
}

// putIn returns the key and the value of a put of the entry of the commit c
// in span.
func putIn(t *testing.T, c Commit, span keyspace.Span) (string, string) {
	t.Helper()
	for _, eff := range effectsOf(t, c) {
		if p, ok := eff.(logentry.TablePut); ok && span.Contains(p.Key) {
			return string(p.Key), string(p.Value)
		}
	}
	t.Fatalf("the entry at LSN %d puts no key from %x to %x", c.LSN, span.Start, span.End)
	return "", ""
}

// keySpan returns the span that holds only key.
func keySpan(key []byte) keyspace.Span {
	return keyspace.Span{Start: key, End: append(slices.Clone(key), 0)}
}

func TestTheChecksFindNoViolationInTheScriptWithDrops(t *testing.T) {
	ops, commits, state, layers := dropScript(t)
	if vs, err := CheckTransactions(ops, commits); err != nil || len(vs) > 0 {
		t.Errorf("CheckTransactions reported %v, %v on the script with drops, want none", vs, err)
	}
	if vs := CheckState(layers); len(vs) > 0 {
		t.Errorf("CheckState reported %v on the script with drops, want none", vs)
	}
	if vs := CheckRemovedKeys(commits, state, layers); len(vs) > 0 {
		t.Errorf("CheckRemovedKeys reported %v on the script with drops, want none", vs)
	}
	if vs := runSerialCheck(t, ops, commits, layers); len(vs) > 0 {
		t.Errorf("the checks of the serial run reported %v on the script with drops, want none", vs)
	}
}

func TestCheckRemovedKeysReportsAKeyOfADroppedTable(t *testing.T) {
	_, commits, state, layers := dropScript(t)
	dropC, recreate := commits[commitOf(t, commits, markerDropC)], commits[commitOf(t, commits, markerRecreateT0)]
	c, oldT0 := droppedID(t, dropC), droppedID(t, recreate)
	create := commits[commitOf(t, commits, 4)]
	rowKey, rowValue := putIn(t, commits[commitOf(t, commits, markerInsertC)], access.RowSpan(c))
	descriptor, descriptorValue := putIn(t, create, keySpan(catalog.DescriptorKey(c)))
	name, nameValue := putIn(t, create, keySpan(catalog.NameKey(catalog.PublicID, "t1")))
	oldRow, oldRowValue := putIn(t, commits[commitOf(t, commits, 2)], access.RowSpan(oldT0))
	oldName, err := catalog.EncodeNameTarget(catalog.NameTarget{Kind: catalog.KindTable, ID: oldT0})
	if err != nil {
		t.Fatal(err)
	}
	spans := access.TableSpans(c)
	droppedAt := fmt.Sprintf("which the committed entry at LSN %d dropped", dropC.LSN)
	recreatedAt := fmt.Sprintf("which the committed entry at LSN %d dropped", recreate.LSN)
	for _, tc := range []struct {
		name, key, value string
		words            []string
	}{
		{"a row", rowKey, rowValue, []string{fmt.Sprintf("has the key %x of the table %d", rowKey, c), droppedAt}},
		{"an index entry", string(spans[1].Start) + "\x00", "x", []string{fmt.Sprintf("of the table %d", c), droppedAt}},
		{"a unique entry", string(spans[2].Start) + "\x00", "x", []string{fmt.Sprintf("of the table %d", c), droppedAt}},
		{"a row_id_map entry", string(spans[3].Start) + "\x00", "x", []string{fmt.Sprintf("of the table %d", c), droppedAt}},
		{"a counter", string(spans[4].Start), "x", []string{fmt.Sprintf("of the table %d", c), droppedAt}},
		{"a row_id_counter entry", string(spans[5].Start), "x", []string{fmt.Sprintf("of the table %d", c), droppedAt}},
		{"the descriptor", descriptor, descriptorValue, []string{fmt.Sprintf("has the descriptor of the table %d", c), droppedAt}},
		{"the name", name, nameValue, []string{fmt.Sprintf("has the name t1 of the table %d", c), droppedAt}},
		{"a row of a table that a batch created again", oldRow, oldRowValue, []string{fmt.Sprintf("of the table %d", oldT0), recreatedAt}},
		{"the name of a table that a batch created again", string(catalog.NameKey(catalog.PublicID, "t0")), string(oldName), []string{fmt.Sprintf("has the name t0 of the table %d", oldT0), recreatedAt}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := Model{Tables: maps.Clone(layers.Tables), Streams: layers.Streams}
			m.Tables[tc.key] = tc.value
			vs := CheckRemovedKeys(commits, state, m)
			if len(vs) != 1 || vs[0].Invariant != "TX-2" || vs[0].Check != CheckNameHistory {
				t.Fatalf("CheckRemovedKeys reported %v, want one violation of TX-2", vs)
			}
			for _, w := range tc.words {
				if !strings.Contains(vs[0].Message, w) {
					t.Errorf("the violation %q does not say %q", vs[0].Message, w)
				}
			}
		})
	}
}

func TestCheckRemovedKeysReadsOnlyTheEntriesUpToTheState(t *testing.T) {
	_, commits, state, layers := dropScript(t)
	d := commitOf(t, commits, markerDropC)
	rowKey, rowValue := putIn(t, commits[commitOf(t, commits, markerInsertC)], access.RowSpan(droppedID(t, commits[d])))
	m := Model{Tables: maps.Clone(layers.Tables), Streams: layers.Streams}
	m.Tables[rowKey] = rowValue
	if vs := CheckRemovedKeys(commits, State{LSN: commits[d].LSN - 1}, m); len(vs) > 0 {
		t.Errorf("CheckRemovedKeys reported %v on a state before the drop, want none", vs)
	}
	if vs := CheckRemovedKeys(commits, state, m); len(vs) != 1 {
		t.Errorf("CheckRemovedKeys reported %v on the state after the drop, want one violation", vs)
	}
}

func TestCheckTransactionsReportsADropThatTheEntryDoesNotDo(t *testing.T) {
	ops, commits, _, _ := dropScript(t)
	d := commitOf(t, commits, markerDropC)
	c := droppedID(t, commits[d])
	for _, tc := range []struct {
		name   string
		remove func(logentry.Mutation) bool
		words  []string
	}{
		{"a range", func(eff logentry.Mutation) bool {
			r, ok := eff.(logentry.TableDeleteRange)
			return ok && bytes.Equal(r.Lower, access.RowSpan(c).Start)
		}, []string{fmt.Sprintf("does not delete the range [%x, %x) of its statements", access.RowSpan(c).Start, access.RowSpan(c).End)}},
		{"the descriptor", func(eff logentry.Mutation) bool {
			k, ok := eff.(logentry.TableDelete)
			return ok && bytes.Equal(k.Key, catalog.DescriptorKey(c))
		}, []string{fmt.Sprintf("does not delete the key %x of its statements", catalog.DescriptorKey(c))}},
		{"the name", func(eff logentry.Mutation) bool {
			k, ok := eff.(logentry.TableDelete)
			return ok && bytes.Equal(k.Key, catalog.NameKey(catalog.PublicID, "t1"))
		}, []string{fmt.Sprintf("does not delete the key %x of its statements", catalog.NameKey(catalog.PublicID, "t1"))}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			edited := slices.Clone(commits)
			edited[d] = editEntry(t, edited[d], func(mutations []logentry.Mutation) []logentry.Mutation {
				return slices.DeleteFunc(mutations, tc.remove)
			})
			checkReports(t, ops, edited, "TX-2", append(tc.words, fmt.Sprintf("operation %d", opDropC))...)
		})
	}
}

// TestCheckTransactionsReportsARowOfNoTable puts a row into a committed entry
// after the drop of its table, as a commit that misses the conflict of an
// insert with the drop would, and a row of a table that never existed. The
// history check reports each as a row of a table that has no descriptor, and
// goes on to check the later entries.
func TestCheckTransactionsReportsARowOfNoTable(t *testing.T) {
	ops, commits, _, _ := dropScript(t)
	dropC := commitOf(t, commits, markerDropC)
	c := droppedID(t, commits[dropC])
	rowKey, rowValue := putIn(t, commits[commitOf(t, commits, markerInsertC)], access.RowSpan(c))
	never := catalog.ObjectID(1 << 30)
	neverKey := append(slices.Clone(access.RowSpan(never).Start), 0x80)
	// The last batch with a marker inserts into t0 after it is recreated.
	last := commitOf(t, commits, markerInsertT0)
	for _, tc := range []struct {
		name string
		key  []byte
		id   catalog.ObjectID
	}{
		{"a row of the dropped table", []byte(rowKey), c},
		{"a row of a table that never existed", neverKey, never},
	} {
		t.Run(tc.name, func(t *testing.T) {
			edited := slices.Clone(commits)
			edited[dropC+1] = editEntry(t, edited[dropC+1], func(mutations []logentry.Mutation) []logentry.Mutation {
				return append(mutations, logentry.TablePut{Key: tc.key, Value: []byte(rowValue)})
			})
			at := fmt.Sprintf("the committed entry at LSN %d writes the row %x of the table %d, which has no descriptor", edited[dropC+1].LSN, tc.key, tc.id)
			checkReports(t, ops, edited, "TX-5", at)
			// The check of the later entries goes on: a change of the last
			// entry is reported too.
			edited[last] = editEntry(t, edited[last], func(mutations []logentry.Mutation) []logentry.Mutation {
				return append([]logentry.Mutation{logentry.TableDeleteRange{Lower: []byte{0xfe}, Upper: []byte{0xff}}}, mutations...)
			})
			checkReports(t, ops, edited, "TX-2", fmt.Sprintf("the committed entry at LSN %d", edited[last].LSN), "deletes the range [fe, ff), which no statement of the batch deletes")
		})
	}
}

func TestCheckTransactionsReportsARangeThatNoStatementDeletes(t *testing.T) {
	ops, commits, _, _ := dropScript(t)
	commits = slices.Clone(commits)
	a := commitOf(t, commits, 2)
	commits[a] = editEntry(t, commits[a], func(mutations []logentry.Mutation) []logentry.Mutation {
		return append([]logentry.Mutation{logentry.TableDeleteRange{Lower: []byte{0xfe}, Upper: []byte{0xff}}}, mutations...)
	})
	checkReports(t, ops, commits, "TX-2", "operation 1", "deletes the range [fe, ff), which no statement of the batch deletes")
}

func TestTheHistoryKeepsARangeDelete(t *testing.T) {
	e := logentry.Entry{LeaderTime: time.Date(2026, time.March, 1, 0, 0, 0, 0, time.UTC), Mutations: []logentry.Mutation{
		logentry.TablePut{Key: []byte("k1"), Value: []byte("a")},
		logentry.TableDeleteRange{Lower: []byte("k2"), Upper: []byte("k5")},
	}}
	r := &recorder{}
	if _, err := r.start(0, e); err != nil {
		t.Fatalf("record the start of an operation with a range delete: %v", err)
	}
	var buf bytes.Buffer
	if err := WriteHistory(&buf, r.history()); err != nil {
		t.Fatal(err)
	}
	h, err := ReadHistory(&buf)
	if err != nil {
		t.Fatal(err)
	}
	ops, err := Ops(h)
	if err != nil {
		t.Fatal(err)
	}
	want, err := logentry.EncodeEntry(e)
	if err != nil {
		t.Fatal(err)
	}
	got, err := logentry.EncodeEntry(ops[0].Entry)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("the history keeps the entry %+v, want %+v", ops[0].Entry, e)
	}
}

func TestTheKeptCommitsHoldTheRangeDeletesOfADrop(t *testing.T) {
	_, commits, _, _ := dropScript(t)
	dir := t.TempDir()
	if err := (&Result{Commits: commits}).Keep(dir); err != nil {
		t.Fatalf("keep a run whose commits drop a table: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(dir, fileCommits))
	if err != nil {
		t.Fatal(err)
	}
	ranges := 0
	for line := range bytes.Lines(data) {
		var c keptCommit
		if err := json.Unmarshal(line, &c); err != nil {
			t.Fatal(err)
		}
		if c.Error != "" || c.Entry == nil {
			t.Errorf("the kept commit at LSN %d has no entry, and the error %q", c.LSN, c.Error)
			continue
		}
		for _, eff := range c.Entry.Effects {
			if eff.DeleteRange != nil {
				ranges++
			}
		}
	}
	// Each of the two drops deletes the six ranges of its table (table_row,
	// index_entry, unique_entry, row_id_map, auto_increment, row_id_counter),
	// and the PURGE TENANT of the script deletes the table_row, row_id_map,
	// and row_id_counter ranges of tn0 and tn_marker plus the idempotency
	// keys of its tenant (12 + 6 + 1 = 19).
	if ranges != 19 {
		t.Errorf("the kept commits hold %d range deletes, want 19", ranges)
	}
}

func TestCheckRemovedKeysColumnarAndStreamFalsification(t *testing.T) {
	encode := func(t *testing.T, lsn logentry.LSN, muts ...logentry.Mutation) Commit {
		t.Helper()
		b, err := logentry.EncodeEntry(logentry.Entry{LSN: lsn, LeaderTime: time.Unix(int64(lsn), 0), Mutations: muts})
		if err != nil {
			t.Fatal(err)
		}
		return Commit{LSN: lsn, Data: b}
	}
	assertTX2 := func(t *testing.T, vs []Violation, word string) {
		t.Helper()
		for _, v := range vs {
			if v.Invariant == "TX-2" && v.Check == CheckNameHistory && strings.Contains(v.Message, word) {
				return
			}
		}
		t.Errorf("CheckRemovedKeys reported %v, want TX-2 mentioning %q", vs, word)
	}

	const (
		tblID    = catalog.ObjectID(20)
		streamID = logentry.StreamID(30)
	)
	seqKey, err := keyspace.ColumnarSeqKey(uint64(tblID), keyspace.NoTenant())
	if err != nil {
		t.Fatal(err)
	}
	evKey, err := keyspace.StreamBySeqKey(uint64(streamID), keyspace.NoTenant(), 1)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("dropped Append-Only table with surviving columnar row and columnar_seq", func(t *testing.T) {
		commits := []Commit{encode(t, 1, logentry.TableDelete{Key: catalog.DescriptorKey(tblID)})}
		m := Model{
			Tables:   map[string]string{string(seqKey): "\x08\x01"},
			Columnar: map[uint64][]columnar.Row{uint64(tblID): {{Seq: 1, Time: 100}}},
		}
		vs := CheckRemovedKeys(commits, State{LSN: 1}, m)
		assertTX2(t, vs, "columnar rows of the table 20")
		assertTX2(t, vs, "of the table 20")
	})

	t.Run("ColumnarDelete whole table and single tenant", func(t *testing.T) {
		commits := []Commit{encode(t, 1, logentry.ColumnarDelete{TableID: uint64(tblID)})}
		m := Model{Columnar: map[uint64][]columnar.Row{uint64(tblID): {{Seq: 1, Time: 100}}}}
		assertTX2(t, CheckRemovedKeys(commits, State{LSN: 1}, m), "ColumnarDelete")

		commitsT := []Commit{encode(t, 1, logentry.ColumnarDelete{TableID: uint64(tblID), HasTenant: true, Tenant: "t1"})}
		mOther := Model{Columnar: map[uint64][]columnar.Row{uint64(tblID): {{Tenant: "t2", Seq: 1, Time: 100}}}}
		if vs := CheckRemovedKeys(commitsT, State{LSN: 1}, mOther); len(vs) != 0 {
			t.Fatalf("ColumnarDelete for t1 reported %v on t2 row, want none", vs)
		}
		mSame := Model{Columnar: map[uint64][]columnar.Row{uint64(tblID): {{Tenant: "t1", Seq: 1, Time: 100}}}}
		assertTX2(t, CheckRemovedKeys(commitsT, State{LSN: 1}, mSame), `tenant="t1"`)
	})

	t.Run("ExpireColumnarParts with surviving row in expired day", func(t *testing.T) {
		const day = int32(10)
		dayMicros := int64(day) * 86_400_000_000
		commits := []Commit{encode(t, 1, logentry.ExpireColumnarParts{
			TableID:    uint64(tblID),
			Partitions: []logentry.ExpiredPartition{{PartitionDay: day, MaxTimestamp: dayMicros + 10}},
		})}
		mLive := Model{Columnar: map[uint64][]columnar.Row{uint64(tblID): {{Seq: 1, Time: (int64(day) + 1) * 86_400_000_000}}}}
		if vs := CheckRemovedKeys(commits, State{LSN: 1}, mLive); len(vs) != 0 {
			t.Fatalf("ExpireColumnarParts reported %v on newer day, want none", vs)
		}
		mExpired := Model{Columnar: map[uint64][]columnar.Row{uint64(tblID): {{Seq: 1, Time: dayMicros + 5}}}}
		assertTX2(t, CheckRemovedKeys(commits, State{LSN: 1}, mExpired), "ExpireColumnarParts at LSN 1 expired")
	})

	t.Run("dropped Stream and StreamDelete drop/range", func(t *testing.T) {
		commitsDrop := []Commit{encode(t, 1, logentry.TableDelete{Key: catalog.DescriptorKey(catalog.ObjectID(streamID))})}
		mDrop := Model{
			Tables: map[string]string{
				string(evKey):                                     "x",
				string(keyspace.StreamShardStatsKey(uint64(streamID))): "x",
				string(keyspace.StreamEndKey(uint64(streamID))):        "x",
			},
			Streams: map[logentry.StreamID][]StreamEvent{streamID: {{Pos: 0, Data: "x"}}},
		}
		vs := CheckRemovedKeys(commitsDrop, State{LSN: 1}, mDrop)
		assertTX2(t, vs, "has stream 30 in the stream layer")
		assertTX2(t, vs, "of the stream 30")

		commitsSDrop := []Commit{encode(t, 1, logentry.StreamDelete{Stream: streamID, Drop: true})}
		assertTX2(t, CheckRemovedKeys(commitsSDrop, State{LSN: 1}, Model{Streams: map[logentry.StreamID][]StreamEvent{streamID: {{Pos: 0, Data: "x"}}}}), "StreamDelete(drop)")

		commitsSRange := []Commit{encode(t, 1, logentry.StreamDelete{Stream: streamID, Ranges: []logentry.StreamPosRange{{Start: 2, End: 5}}})}
		mKeep := Model{Streams: map[logentry.StreamID][]StreamEvent{streamID: {{Pos: 1, Data: "x"}, {Pos: 5, Data: "y"}}}}
		if vs := CheckRemovedKeys(commitsSRange, State{LSN: 1}, mKeep); len(vs) != 0 {
			t.Fatalf("StreamDelete [2,5) reported %v on positions 1 and 5, want none", vs)
		}
		mGone := Model{Streams: map[logentry.StreamID][]StreamEvent{streamID: {{Pos: 3, Data: "x"}}}}
		assertTX2(t, CheckRemovedKeys(commitsSRange, State{LSN: 1}, mGone), "position 3")
	})
}
