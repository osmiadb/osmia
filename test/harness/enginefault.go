package harness

import (
	"bytes"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"syscall"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/gen/defs/functions"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// The faults of the storage engine of the Table / State layer on a server:
// a kill and a failed write or sync while a flush or a merge runs, a changed
// bit of a committed file of the engine, and a read of a data file with an
// I/O error. They need the test-only build.

// afterSuffix ends the name of the file in which a server process keeps the
// violation of SE-10 that its disk found after a failed operation that
// changes a file of the storage engine. The rest of the name is the name of
// the file of the injected fault.
const afterSuffix = ".after"

// keptSE10Violation returns the violation of SE-10 that the server process
// with the file of the injected fault at injected kept, or "" when it kept
// none.
func keptSE10Violation(injected string) (string, error) {
	b, err := os.ReadFile(injected + afterSuffix)
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("read the violation of SE-10 of the server process: %w", err)
	}
	return string(b), nil
}

// engineChange is a changed bit of a committed file of the storage engine,
// and the name of the file.
type engineChange struct {
	change bitChange
	name   string
}

// flipTable holds one row, which the setup of the load writes and no other
// request changes, and which each life reads. Its value flipValue is a
// string that no other item of the storage engine holds, so that a changed
// bit of a committed file can land in a value that a Query of the life
// reads: a read that does not check the checksum of its block then returns
// another row (SE-6).
const (
	flipTable       = "flip_target"
	flipValue       = "the value of the row that a changed bit of a committed file of the storage engine reaches"
	createFlipTable = "CREATE TABLE " + flipTable + " (id INT64, v STRING, PRIMARY KEY (id))"
)

// flipSetupStep returns the insert of the row of flipTable.
func flipSetupStep() history.Step {
	return history.Step{SQL: "INSERT INTO " + flipTable + " (id, v) VALUES (1, $p1)", Params: []history.Value{history.StringValue(flipValue)}}
}

// flipFinalRead returns the Query of the row of flipTable.
func flipFinalRead() txOp {
	return txOp{method: history.MethodQuery, steps: []history.Step{selectAll(flipTable)}}
}

// engineFiles returns the paths of the data files in each shard's KV
// directory under shardsDir, in order.
func engineFiles(shardsDir string) ([]string, error) {
	var paths []string
	err := filepath.WalkDir(shardsDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		if strings.HasSuffix(d.Name(), ".data") && filepath.Base(filepath.Dir(path)) == check.EngineDir {
			paths = append(paths, path)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("list the files of the storage engine: %w", err)
	}
	if len(paths) == 0 {
		return nil, fmt.Errorf("the directory %s of the storage engine has no data file", shardsDir)
	}
	slices.Sort(paths)
	return paths, nil
}

// flipEngine changes one bit of a data file in any shard's KV directory under
// shardsDir, as f picks it, and returns the change. Each error of a read of a
// data file names the file.
func flipEngine(shardsDir string, f Flip) (engineChange, error) {
	paths, err := engineFiles(shardsDir)
	if err != nil {
		return engineChange{}, err
	}
	r := rand.New(rand.NewPCG(f.Seed, 1))
	path := paths[r.IntN(len(paths))]
	data, err := os.ReadFile(path)
	if err != nil {
		return engineChange{}, err
	}
	if len(data) == 0 {
		return engineChange{}, fmt.Errorf("the file %s of the storage engine is empty", path)
	}
	return writeEngineChange(path, data, r.Int64N(int64(len(data))), 1<<r.IntN(8))
}

// flipEngineValue changes one bit of a byte of flipValue in the data file
// under shardsDir that holds it, as f picks the byte and the bit, and
// returns the change. The changed byte is still an ASCII character, so the
// value is still a string. The value is in one place of one data file:
// another place is an error of the harness, because a read can then return
// the value from the place that the change missed.
func flipEngineValue(shardsDir string, f Flip) (engineChange, error) {
	paths, err := engineFiles(shardsDir)
	if err != nil {
		return engineChange{}, err
	}
	var (
		found []byte
		path  string
		at    int
		n     int
	)
	for _, p := range paths {
		data, err := os.ReadFile(p)
		if err != nil {
			return engineChange{}, err
		}
		c := bytes.Count(data, []byte(flipValue))
		if c > 0 && n == 0 {
			found, path, at = data, p, bytes.Index(data, []byte(flipValue))
		}
		n += c
	}
	if n != 1 {
		return engineChange{}, fmt.Errorf("the data files in %s hold the value of the row of %s %d times, want once", shardsDir, flipTable, n)
	}
	r := rand.New(rand.NewPCG(f.Seed, 1))
	return writeEngineChange(path, found, int64(at+r.IntN(len(flipValue))), 1<<r.IntN(7))
}

// writeEngineChange changes the bit bit of the byte at off of data, the
// bytes of the data file at path, writes the file, and returns the change.
func writeEngineChange(path string, data []byte, off int64, bit byte) (engineChange, error) {
	c := bitChange{path: path, off: off, bit: bit, removable: true}
	data[c.off] ^= c.bit
	if err := os.WriteFile(path, data, 0o600); err != nil {
		return engineChange{}, err
	}
	return engineChange{change: c, name: filepath.Base(path)}, nil
}

// checkChangedEngine checks SE-6 on life, which ran after the change c of a
// committed file of the storage engine, and ended with stop. A stop is a
// stop with data_corrupted, which CheckStop checks, and its line names the
// file that c changed: no other file has a changed byte. A life that did not stop, or that stopped in the stop that
// SIGTERM began after the server answered every request of the life
// (Stop.Terminated), read what the life before it read: each Query of the
// life before it that succeeded gets the same rows again, or ends with an
// outcome that is not known. A Query that calls NOW() or a volatile
// function, such as uuidv7(), gets other values in each life, and a Stream
// with max_age deletes its old events between the lives, so the check
// leaves out such Queries.
func checkChangedEngine(c engineChange, stop check.Stop, h []history.Event, life int) ([]history.Violation, error) {
	se6 := func(format string, args ...any) []history.Violation {
		return []history.Violation{{Check: history.CheckNameEngine, Invariant: "SE-6", Message: fmt.Sprintf(format, args...)}}
	}
	if stop.Stopped {
		for _, l := range stop.Lines {
			if l.Event == events.DataCorrupted(dberr.Msg{}).Event() && !strings.Contains(l.Text, c.name) {
				return se6("after a change of a bit of the committed file %s, the server stopped with data_corrupted at another place: %s", c.name, l.Text), nil
			}
		}
		if !stop.Terminated {
			return nil, nil
		}
	}
	ops, err := history.Ops(h)
	if err != nil {
		return nil, fmt.Errorf("read the history: %w", err)
	}
	before := queryResults(ops, life-1)
	var vs []history.Violation
	for _, op := range ops {
		if op.Request == nil || op.Request.Life != life || op.Request.Method != history.MethodQuery || op.Outcome == history.Unknown {
			continue
		}
		sql := op.Request.Steps[0].SQL
		want, ok := before[queryKey{tenant: op.Request.Tenant, sql: sql}]
		if !ok {
			continue
		}
		changing, err := callsChangingFunction(sql)
		if err != nil {
			return nil, err
		}
		if changing || readsAgingStream(sql) {
			continue
		}
		if op.Outcome != history.OK {
			vs = append(vs, se6("after a change of a bit of the committed file %s, the Query %q failed with %s %s, did not stop the server, and succeeded in the life before", c.name, sql, op.Code, op.Reason)...)
			continue
		}
		wantRows, err := encodeQueryResult(sql, want)
		if err != nil {
			return nil, err
		}
		got, err := encodeQueryResult(sql, op.Response)
		if err != nil {
			return nil, err
		}
		if got != wantRows {
			vs = append(vs, se6("after a change of a bit of the committed file %s, the Query %q read other rows than in the life before", c.name, sql)...)
		}
	}
	return vs, nil
}

// callsChangingFunction reports whether the statement sql calls a function
// whose value depends on more than its arguments, such as NOW(), whose value
// is the time of its transaction, or uuidv7(), whose value changes at each
// call: the rows of such a statement change from one read to the next.
func callsChangingFunction(sql string) (bool, error) {
	p, perr := syntax.Parse(sql)
	if perr != nil {
		return false, fmt.Errorf("parse the Query %q: %w", sql, perr)
	}
	found := false
	var walk func(v reflect.Value)
	walk = func(v reflect.Value) {
		if found {
			return
		}
		// A value of another kind than these holds no node of the tree.
		k := v.Kind()
		if (k == reflect.Pointer || k == reflect.Interface) && !v.IsNil() {
			if c, ok := v.Interface().(*syntax.Call); ok && c.Name != nil {
				f, ok := functions.Lookup(strings.ToLower(c.Name.Name))
				if ok && f.Dependence() != functions.DependenceArguments {
					found = true
					return
				}
			}
			walk(v.Elem())
		}
		if k == reflect.Struct {
			for i := range v.NumField() {
				if v.Type().Field(i).IsExported() {
					walk(v.Field(i))
				}
			}
		}
		if k == reflect.Slice || k == reflect.Array {
			for i := range v.Len() {
				walk(v.Index(i))
			}
		}
	}
	walk(reflect.ValueOf(p.Statement))
	return found, nil
}

// readsAgingStream reports whether the statement sql reads events that time
// changes: the events of the Consumers, whose deliveries expire and whose
// DLQs delete their old events, of a Stream of the Consumers, which has
// scheduled events, of a Stream of the load with max_age, or of the
// Stream of the scheduled events, whose events become visible.
func readsAgingStream(sql string) bool {
	p, err := syntax.Parse(sql)
	if err != nil {
		return false
	}
	if _, ok := check.ConsumerRead(p.Statement); ok {
		return true
	}
	name, _, ok := check.StreamRead(p.Statement)
	if !ok {
		return false
	}
	spec, ok := check.StreamSpecOf(name)
	return ok && (spec.MaxAge > 0 || name == check.SchedStream || isConsumerStreamName(name))
}

// queryKey is a Query of a life: its tenant ID, or "" for none, and its
// SQL.
type queryKey struct {
	tenant, sql string
}

// queryResults returns the response of each Query of life that succeeded,
// by its tenant ID and its SQL.
func queryResults(ops []history.Op, life int) map[queryKey]*history.Response {
	out := map[queryKey]*history.Response{}
	for _, op := range ops {
		if op.Request == nil || op.Request.Life != life || op.Request.Method != history.MethodQuery || op.Outcome != history.OK {
			continue
		}
		out[queryKey{tenant: op.Request.Tenant, sql: op.Request.Steps[0].SQL}] = op.Response
	}
	return out
}

// encodeQueryResult returns resp, the response of the Query sql, encoded. A
// Query without ORDER BY returns its rows in any order, which can change
// when the storage engine reads a table from another kind of file, so the
// encoding sorts the rows of each result of such a Query by their own
// encoding. It does not change resp.
func encodeQueryResult(sql string, resp *history.Response) (string, error) {
	p, perr := syntax.Parse(sql)
	if perr != nil {
		return "", fmt.Errorf("parse the Query %q: %w", sql, perr)
	}
	if q, ok := p.Statement.(*syntax.Query); ok && len(q.OrderBy) == 0 && q.OrderSwitch == nil && resp != nil {
		sorted := *resp
		sorted.Results = make([]history.StepResult, len(resp.Results))
		for i, r := range resp.Results {
			var err error
			if r.Rows, err = sortedRows(r.Rows); err != nil {
				return "", err
			}
			sorted.Results[i] = r
		}
		resp = &sorted
	}
	b, err := json.Marshal(resp)
	if err != nil {
		return "", fmt.Errorf("encode the response of a Query: %w", err)
	}
	return string(b), nil
}

// sortedRows returns a copy of rows, sorted by the encoding of each row.
func sortedRows(rows [][]history.Value) ([][]history.Value, error) {
	if len(rows) == 0 {
		return rows, nil
	}
	type keyed struct {
		key string
		row []history.Value
	}
	ks := make([]keyed, len(rows))
	for i, row := range rows {
		b, err := json.Marshal(row)
		if err != nil {
			return nil, fmt.Errorf("encode a row of a Query: %w", err)
		}
		ks[i] = keyed{key: string(b), row: row}
	}
	slices.SortStableFunc(ks, func(a, b keyed) int { return strings.Compare(a.key, b.key) })
	out := make([][]history.Value, len(ks))
	for i, k := range ks {
		out[i] = k.row
	}
	return out, nil
}

// planServerStepKill returns the lives of a run of a kill of a server while
// a step of the storage engine of the kind step runs: a life with the load,
// whose process kills itself at the start of a write to a file of the
// storage engine during such a step, and a life that reads every table.
func planServerStepKill(s Seed, step string) []serverLife {
	r := s.Rand(StreamFaults)
	return []serverLife{
		{load: true, small: true, disk: []DiskFault{{Op: DiskWrite, Step: step, After: r.IntN(4), Kill: true}}},
		{small: true},
	}
}

// planServerStepWrite returns the lives of a run of a failed write or sync
// of a file of the storage engine of a server, while a step of the kind step
// runs: a life with the load, which stops, and a life that reads every
// table.
func planServerStepWrite(s Seed, step string) []serverLife {
	r := s.Rand(StreamFaults)
	f := DiskFault{Op: DiskWrite, Step: step, After: r.IntN(4), Errno: syscall.EIO}
	if r.IntN(2) == 0 {
		f.Op, f.After = DiskSync, r.IntN(2)
	}
	return []serverLife{
		{load: true, small: true, disk: []DiskFault{f}, want: events.WriteFailed(dberr.Msg{}).Event()},
		{small: true},
	}
}

// planServerEngineFlip returns the lives of a run with a changed bit of a
// committed file of the storage engine of a server: a life with the load, a
// life that reads every table, a life that reads every table after the
// change, after which the harness changes the bit back, and a life that
// reads every table.
func planServerEngineFlip(s Seed) []serverLife {
	r := s.Rand(StreamFaults)
	return []serverLife{
		{load: true, small: true},
		{small: true},
		{small: true, engineFlip: &Flip{Seed: r.Uint64()}, restore: true},
		{small: true},
	}
}

// planServerEngineValueFlip returns the lives of a run with a changed bit of
// the value of the row of flipTable in a committed file of the storage
// engine of a server, as planServerEngineFlip has them. Each life reads the
// row, so the life after the change reads the changed bit.
func planServerEngineValueFlip(s Seed) []serverLife {
	lives := planServerEngineFlip(s)
	lives[2].flipValue = true
	return lives
}

// planServerEngineRead returns the lives of a run with a read with an I/O
// error of a data file of the storage engine of a server: a life with the
// load, after whose stop each batch is in a data file, a life whose start
// or whose reads of every table read the data files, which stops, and a
// life that reads every table.
func planServerEngineRead(s Seed) []serverLife {
	r := s.Rand(StreamFaults)
	return []serverLife{
		{load: true, small: true},
		{small: true, disk: []DiskFault{{Op: DiskRead, File: ".data", After: r.IntN(3), Errno: syscall.EIO}}, want: events.DataCorrupted(dberr.Msg{}).Event()},
		{small: true},
	}
}
