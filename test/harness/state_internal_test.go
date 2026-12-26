package harness

import (
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/sqlmodel"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/workload"

	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/format/keyspace/streamkey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
)

// scriptState runs scriptRequests on a server, and returns the content of
// the Table / State layer that the server kept at its stop, with a copy of
// its map of the tables.
func scriptState(t *testing.T) history.Model {
	t.Helper()
	_, _, m := runScript(t, scriptRequests(), scriptOutcomes)
	m.Tables = maps.Clone(m.Tables)
	return m
}

// tableOf returns the definition of the table name of the namespace public
// in the state m.
func tableOf(t *testing.T, m history.Model, name string) *catalog.Table {
	t.Helper()
	target, err := catalog.DecodeNameTarget([]byte(m.Tables[string(catalog.NameKey(catalog.PublicID, name))]))
	if err != nil {
		t.Fatalf("the state has no name %s: %v", name, err)
	}
	d, err := catalog.DecodeDescriptor(target.ID, []byte(m.Tables[string(catalog.DescriptorKey(target.ID))]))
	if err != nil {
		t.Fatal(err)
	}
	return d.(*catalog.Table)
}

// withNull returns the value of the row of tbl with the key and the value,
// with NULL in the column col.
func withNull(t *testing.T, tbl *catalog.Table, key, value []byte, col string) []byte {
	t.Helper()
	st, err := (codec.Table{TableRef: catalog.TableRef{Def: tbl}}).DecodeStored(key, value)
	if err != nil {
		t.Fatal(err)
	}
	kv, err := st.Row(nil, codec.Every())
	if err != nil {
		t.Fatal(err)
	}
	row := kv.Values()
	i, ok := tbl.ColumnIndexByName(col)
	if !ok {
		t.Fatalf("the table %d has no column %s", tbl.ID, col)
	}
	row[i] = types.Null()
	_, out, err := codec.Table{TableRef: catalog.TableRef{Def: check.Nullable(tbl)}}.EncodeRow(row)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// stateReports fails the test unless vs has a violation of TX-5 whose
// message has each of words.
func stateReports(t *testing.T, vs []history.Violation, words ...string) {
	t.Helper()
	for _, v := range vs {
		found := v.Invariant == "TX-5" && v.Check == history.CheckNameState
		for _, w := range words {
			found = found && strings.Contains(v.Message, w)
		}
		if found {
			return
		}
	}
	t.Errorf("the check reported %v, want a violation of TX-5 with %q", vs, words)
}

func TestCheckStateFindsNoViolationInTheScript(t *testing.T) {
	if vs := check.CheckState(scriptState(t), sqlmodel.DefaultTenantLayout()); len(vs) > 0 {
		t.Errorf("CheckState reported %v on the state of the script, want none", vs)
	}
}

func TestCheckStateReportsANullInAColumnThatDoesNotAllowNull(t *testing.T) {
	m := scriptState(t)
	t0 := tableOf(t, m, "t0")
	key, err := codec.Table{TableRef: catalog.TableRef{Def: t0}}.RowKey([]types.Value{types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	m.Tables[string(key)] = string(withNull(t, t0, key, []byte(m.Tables[string(key)]), "n"))
	stateReports(t, check.CheckState(m, sqlmodel.DefaultTenantLayout()), "of the table t0 has NULL in the columns n")
}

func TestCheckStateReportsARowWhoseKeyIsNotAPrimaryKey(t *testing.T) {
	m := scriptState(t)
	t0 := tableOf(t, m, "t0")
	key, err := codec.Table{TableRef: catalog.TableRef{Def: t0}}.RowKey([]types.Value{types.Int64Value(1)})
	if err != nil {
		t.Fatal(err)
	}
	// The key has a byte after the primary key.
	m.Tables[string(key)+"\x00"] = m.Tables[string(key)]
	stateReports(t, check.CheckState(m, sqlmodel.DefaultTenantLayout()), "of the table t0 does not decode", "after the primary key")
}

func TestCheckStateReportsRowsAndANameOfATableWithoutADescriptor(t *testing.T) {
	m := scriptState(t)
	t0 := tableOf(t, m, "t0")
	delete(m.Tables, string(catalog.DescriptorKey(t0.ID)))
	vs := check.CheckState(m, sqlmodel.DefaultTenantLayout())
	stateReports(t, vs, "the name t0 names the table", "which has no descriptor")
	stateReports(t, vs, "the state has rows of the table", "which has no descriptor:")
}

func TestCheckTransactionsReportsAnEntryThatWritesANullInAColumnThatDoesNotAllowNull(t *testing.T) {
	ops, commits, m := runScript(t, scriptRequests(), scriptOutcomes)
	commits = slices.Clone(commits)
	t0 := tableOf(t, m, "t0")
	a := commitOf(t, commits, 2)
	commits[a] = editEntry(t, commits[a], func(mutations []logentry.Mutation) []logentry.Mutation {
		for i, eff := range mutations {
			if p, ok := eff.(logentry.TablePut); ok && catalog.RowSpan(t0.ID).Contains(p.Key) {
				mutations[i] = logentry.TablePut{Key: p.Key, Value: withNull(t, t0, p.Key, p.Value, "w")}
				break
			}
		}
		return mutations
	})
	vs, err := check.CheckTransactions(ops, commits)
	if err != nil {
		t.Fatal(err)
	}
	stateReports(t, vs, "the committed entry at LSN", "has NULL in the columns w")
}

func TestCheckStateStreamFalsification(t *testing.T) {
	ddlOp := workload.ExecuteTxOp("",
		history.Step{SQL: workload.CreateTenantType},
		history.Step{SQL: workload.CreateMarkerTable},
		history.Step{SQL: workload.CreateTenantMarkerTable},
		history.Step{SQL: "CREATE TYPE " + workload.NomCodeType + " AS STRING"},
		history.Step{SQL: workload.CreateRuleTables[0]},
		history.Step{SQL: workload.GlobalKeepSpec.Create()},
	)
	ex, _ := ddlOp.ExecuteTx()
	ex.Idempotency = opt.Some(workload.BatchIdempotency{Key: workload.DDLMarkerKey(1), TTLSeconds: 0})
	ddlOp.Body = ex
	reqs := []workload.TxOp{
		ddlOp,
		workload.ExecuteTxOp("",
			history.Step{SQL: "EMIT INTO " + workload.GlobalKeepStream + " (type, payload) VALUES ($p1, $p2)", Params: []history.Value{history.StringValue("order.created"), history.BytesValue([]byte("e1.0;ok"))}},
			history.Step{SQL: "INSERT INTO " + workload.MarkerTable + " (id) VALUES ($p1)", Params: []history.Value{history.Int64Value(1)}},
		),
	}
	_, _, base := runScript(t, reqs, []history.Outcome{history.OK, history.OK})
	if vs := check.CheckState(base, sqlmodel.DefaultTenantLayout()); len(vs) > 0 {
		t.Fatalf("CheckState on a clean state reported %v, want none", vs)
	}
	keepTarget, err := catalog.DecodeNameTarget([]byte(base.Tables[string(catalog.NameKey(catalog.PublicID, workload.GlobalKeepStream))]))
	if err != nil {
		t.Fatal(err)
	}
	keepID := logentry.StreamID(keepTarget.ID)

	clone := func() history.Model {
		st := make(map[logentry.StreamID][]history.StreamEvent, len(base.Streams))
		for k, v := range base.Streams {
			st[k] = slices.Clone(v)
		}
		return history.Model{Tables: maps.Clone(base.Tables), Streams: st}
	}

	t.Run("orphan stream keys, bad stream event, and missing Stream layer event", func(t *testing.T) {
		m := clone()
		m.Streams[999] = []history.StreamEvent{{Pos: 0, Data: "x"}}
		stateReports(t, check.CheckState(m, sqlmodel.DefaultTenantLayout()), "stream layer has stream 999, which has no descriptor")

		m2 := clone()
		m2.Tables[string(streamkey.StreamEndKey(999))] = "x"
		stateReports(t, check.CheckState(m2, sqlmodel.DefaultTenantLayout()), "stream_end key", "stream 999, which has no descriptor")

		m3 := clone()
		m3.Streams[keepID] = append(m3.Streams[keepID], history.StreamEvent{Pos: 99, Data: "not-protobuf"})
		stateReports(t, check.CheckState(m3, sqlmodel.DefaultTenantLayout()), "does not decode")

		m4 := clone()
		m4.Streams[keepID] = nil
		stateReports(t, check.CheckState(m4, sqlmodel.DefaultTenantLayout()), "missing from the Stream layer")
	})
}
