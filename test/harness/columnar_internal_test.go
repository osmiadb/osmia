package harness

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/columnar"
)

// colCommits returns committed entries that append rows to the Append-Only
// tables of the load at the boundary, of two tenants and of no tenant, in two
// days, with a table change in the same entry, a deletion of a tenant, and an
// expiry of a day.
func colCommits(t *testing.T) []Commit {
	t.Helper()
	day := firstDay
	row := func(table uint64, tn string, seq uint64, d int32, sec int64, key int64) logentry.ColumnarAppend {
		us := int64(d)*logentry.MicrosPerDay + sec*1_000_000
		name := tn + "." + time.Duration(sec*int64(time.Second)).String()
		return logentry.ColumnarAppend{
			TableID: table, PartitionDay: d, HasTenant: tn != "", Tenant: tn, TimeIndexColumnID: colTime, Columns: colColumns,
			FirstSeq: seq, Timestamps: []int64{us}, Rows: [][]byte{colRow(us, key, 1.5, &name)},
		}
	}
	entries := []logentry.Entry{
		{Mutations: []logentry.Mutation{logentry.TablePut{Key: []byte("k1"), Value: []byte("a")}, row(colTenanted, "ta", 1, day, 1, 1), row(colShared, "", 1, day, 2, 2)}},
		{Mutations: []logentry.Mutation{row(colTenanted, "tb", 1, day, 3, 3), row(colTenanted, "ta", 2, day+1, 4, 4)}},
		{Mutations: []logentry.Mutation{row(colShared, "", 2, day+1, 5, 5), row(colTenanted, "tb", 2, day, 6, 6)}},
		{Mutations: []logentry.Mutation{logentry.ColumnarDelete{TableID: colTenanted, HasTenant: true, Tenant: "ta"}, row(colShared, "", 3, day, 7, 7)}},
		{Mutations: []logentry.Mutation{logentry.ExpireColumnarParts{TableID: colShared, Partitions: []logentry.ExpiredPartition{{PartitionDay: day, MaxTimestamp: int64(day)*logentry.MicrosPerDay + 2_000_000}}}}},
		{Mutations: []logentry.Mutation{logentry.TablePut{Key: []byte("k2"), Value: []byte("b")}, row(colTenanted, "tc", 1, day+1, 8, 0)}},
	}
	var commits []Commit
	for i, e := range entries {
		e.LeaderTime = clockStart.Add(time.Duration(i) * time.Millisecond)
		data, err := logentry.EncodeEntry(e)
		if err != nil {
			t.Fatalf("EncodeEntry: %v", err)
		}
		commits = append(commits, Commit{LSN: logentry.LSN(i + 1), Data: data})
	}
	return commits
}

// TestCheckViewsReportsAViewThatReadsOtherRowsOfTheColumnarStore gives
// CheckViews a view with the rows of the Columnar Store that the committed
// entries leave at its LSN, which breaks nothing, and views that read a row
// more, a row less, or no rows because of an error, which break CL-2.
func TestCheckViewsReportsAViewThatReadsOtherRowsOfTheColumnarStore(t *testing.T) {
	commits := colCommits(t)
	const lsn = 4
	m, err := ModelOf(commits, lsn)
	if err != nil {
		t.Fatal(err)
	}
	view := func(rows map[uint64][]columnar.Row, readErr string) TableState {
		return TableState{LSN: lsn, Tables: m.Tables, Columnar: rows, ColumnarError: readErr}
	}
	if vs := CheckViews(commits, []TableState{view(m.Columnar, "")}); len(vs) > 0 {
		t.Fatalf("CheckViews reports violations of a view that reads the rows of its LSN: %v", vs)
	}
	later, err := ModelOf(commits, lsn+1)
	if err != nil {
		t.Fatal(err)
	}
	fewer := map[uint64][]columnar.Row{colShared: later.Columnar[colShared], colTenanted: m.Columnar[colTenanted]}
	more := map[uint64][]columnar.Row{colShared: m.Columnar[colShared], colTenanted: append(slices.Clone(m.Columnar[colTenanted]), m.Columnar[colTenanted][0])}
	for name, v := range map[string]TableState{
		"a row less":        view(fewer, ""),
		"a row more":        view(more, ""),
		"no rows, an error": view(nil, "the part is missing"),
	} {
		t.Run(name, func(t *testing.T) {
			vs := CheckViews(commits, []TableState{v})
			if len(vs) != 1 || vs[0].Invariant != "CL-2" || !strings.Contains(vs[0].Message, "view at LSN 4") {
				t.Errorf("CheckViews = %v, want one violation of CL-2 of the view at LSN 4", vs)
			}
		})
	}
}

// TestCheckPartsReportsOtherNamesOfTheParts applies the entries with a
// checkpoint after each entry, so that each flushes its rows into parts that
// the steps then merge and rewrite. CheckParts gets the names that a replay
// with the same calls gives, which break nothing, and a list without a part
// or with another name, which break CL-3, as does a list of entries that
// the replay does not apply.
func TestCheckPartsReportsOtherNamesOfTheParts(t *testing.T) {
	commits := colCommits(t)
	lsn := commits[len(commits)-1].LSN
	parts, err := replayParts(commits, lsn, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(parts) < 2 {
		t.Fatalf("the replay names %d parts, want at least 2", len(parts))
	}
	if vs := CheckParts(commits, lsn, 1, parts); len(vs) > 0 {
		t.Fatalf("CheckParts reports violations of the parts of the same calls: %v", vs)
	}
	renamed := slices.Clone(parts)
	renamed[0] = strings.Repeat("0", 64) + ".cpart"
	slices.Sort(renamed)
	for name, c := range map[string]struct {
		commits []Commit
		parts   []string
	}{
		"a part less":             {commits, parts[1:]},
		"another name":            {commits, renamed},
		"entries that fail apply": {append(slices.Clone(commits[:2]), commits[3:]...), parts},
	} {
		t.Run(name, func(t *testing.T) {
			vs := CheckParts(c.commits, lsn, 1, c.parts)
			if len(vs) != 1 || vs[0].Invariant != "CL-3" {
				t.Errorf("CheckParts = %v, want one violation of CL-3", vs)
			}
		})
	}
}

// TestCheckColumnarFilesReportsAFileOfNoPartAndAWaitingDeletion gives
// CheckColumnarFiles the files of a closed Columnar Store: the files of its
// parts, which break nothing, a file that no part names, which breaks CL-4,
// and a deletion that still waits for a rewrite after every step ran, which
// breaks CL-4 too. A deletion that waits while the steps did not all run
// breaks nothing.
func TestCheckColumnarFilesReportsAFileOfNoPartAndAWaitingDeletion(t *testing.T) {
	parts := []string{"a.cpart", "b.cpart"}
	for name, c := range map[string]struct {
		files ColumnarFiles
		want  string
	}{
		"the files of the parts":              {ColumnarFiles{Files: parts, Parts: parts, Quiet: true}, ""},
		"a deletion before the steps ran":     {ColumnarFiles{Files: parts, Parts: parts, Tombstones: 1}, ""},
		"a file of no part":                   {ColumnarFiles{Files: []string{"a.cpart", "b.cpart", "c.cpart"}, Parts: parts}, "c.cpart"},
		"a deletion after the steps ran":      {ColumnarFiles{Files: parts, Parts: parts, Tombstones: 2, Quiet: true}, "2 deletions"},
		"a file of a writer that did not end": {ColumnarFiles{Files: []string{"0001.tmp", "a.cpart"}, Parts: parts[:1]}, "0001.tmp"},
	} {
		t.Run(name, func(t *testing.T) {
			vs := CheckColumnarFiles("the state machine", c.files)
			switch {
			case c.want == "" && len(vs) > 0:
				t.Errorf("CheckColumnarFiles = %v, want no violation", vs)
			case c.want != "" && (len(vs) != 1 || vs[0].Invariant != "CL-4" || !strings.Contains(vs[0].Message, c.want)):
				t.Errorf("CheckColumnarFiles = %v, want one violation of CL-4 that says %q", vs, c.want)
			}
		})
	}
}

// TestTheStepsOfARunLeaveNoDeletionAndNoFileOfNoPart applies the entries
// with the steps after each entry, as a life with the load does, and checks
// that the closed State Machine leaves no deletion for a rewrite, and only the
// files of its parts, whose rows are the rows of the entries.
func TestTheStepsOfARunLeaveNoDeletionAndNoFileOfNoPart(t *testing.T) {
	commits := colCommits(t)
	m, err := newMachine()
	if err != nil {
		t.Fatal(err)
	}
	live := &liveMachine{m: m.Machine, every: 1, steps: true}
	for _, c := range commits {
		if err := live.Apply(c.LSN, c.Data); err != nil {
			t.Fatalf("Apply the entry at LSN %d: %v", c.LSN, err)
		}
	}
	state, err := stateOf(m.Machine)
	if err != nil {
		t.Fatal(err)
	}
	layers, err := m.layers()
	if err != nil {
		t.Fatal(err)
	}
	if vs := CheckModel(commits, state, layers); len(vs) > 0 {
		t.Errorf("CheckModel reports violations: %v", vs)
	}
	files, err := m.finishColumnar()
	if err != nil {
		t.Fatal(err)
	}
	files.Quiet = true
	if len(files.Parts) == 0 {
		t.Fatal("the closed state machine names no part")
	}
	if vs := CheckColumnarFiles("the state machine", files); len(vs) > 0 {
		t.Errorf("CheckColumnarFiles reports violations: %v", vs)
	}
}
