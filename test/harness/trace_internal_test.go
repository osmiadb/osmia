package harness

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/format/logentry"
)

// writeLines writes data to a new file in a directory of the test.
func writeLines(t *testing.T, data string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestReadTraceDropsALastLineThatAKillCut(t *testing.T) {
	path := writeLines(t, `{"op":"write","file":"1.wal","off":0,"len":32}
{"op":"sync","file":"1.wal"}
{"op":"write","file":"1.wal","off":32,"len":90}
{"op":"sy`)
	trace, err := readTrace(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(trace) != 3 || !killedInGroupCommit(trace) {
		t.Errorf("the trace is %+v, want 3 lines that end in the write of a frame", trace)
	}
	if got := frameWrites(trace); len(got) != 1 || got[0] != (frameWrite{File: "1.wal", Off: 32, Len: 90}) {
		t.Errorf("the frames are %+v, want the frame at offset 32", got)
	}
	if cutTornTail(trace) {
		t.Error("the trace has no truncate, and the harness found the cut of a torn tail")
	}
}

func TestReadTraceFindsWhereAKillLanded(t *testing.T) {
	cases := []struct {
		name         string
		data         string
		inGroup, cut bool
	}{
		{"after the sync of a frame", `{"op":"write","file":"1.wal","off":32,"len":9}` + "\n" + `{"op":"sync","file":"1.wal"}` + "\n", false, false},
		{"after the write of a header", `{"op":"write","file":"2.wal","len":32}` + "\n", false, false},
		{"after the cut of a torn tail", `{"op":"truncate","file":"1.wal","off":41}` + "\n" + `{"op":"sync","file":"1.wal"}` + "\n", false, true},
		{"before any operation", "", false, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			trace, err := readTrace(writeLines(t, c.data))
			if err != nil {
				t.Fatal(err)
			}
			if killedInGroupCommit(trace) != c.inGroup || cutTornTail(trace) != c.cut {
				t.Errorf("the trace %+v is in the group commit %t and has the cut %t, want %t and %t", trace, killedInGroupCommit(trace), cutTornTail(trace), c.inGroup, c.cut)
			}
		})
	}
}

func TestReadTraceRefusesALineThatIsNotALineOfATrace(t *testing.T) {
	if trace, err := readTrace(writeLines(t, `{"op":"write","size":3}`+"\n")); err == nil {
		t.Fatalf("readTrace = %+v, want an error", trace)
	}
}

func TestReadHistoryFileDropsALastLineThatAKillCutOnlyAfterAKill(t *testing.T) {
	path := writeLines(t, `{"index":0,"op":0,"worker":0,"type":"invoke","entry":{"leader_time":"2026-01-01T00:00:00Z","effects":[]}}
{"index":1,"op":0,"wor`)
	h, err := readHistoryFile(path, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(h) != 1 {
		t.Errorf("the history after a kill has %d events, want the 1 whole event", len(h))
	}
	if h, err := readHistoryFile(path, false); err == nil {
		t.Errorf("readHistoryFile of a history with a cut line and no kill = %+v, want an error", h)
	}
}

// failingWriter fails each write.
type failingWriter struct{}

var errSink = errors.New("the sink failed")

func (failingWriter) Write([]byte) (int, error) { return 0, errSink }

func TestRecorderReportsAFailedWriteOfTheHistory(t *testing.T) {
	r := &recorder{sink: failingWriter{}}
	if _, err := r.start(0, logentry.Entry{}); !errors.Is(err, errSink) {
		t.Errorf("start with a sink that fails returned %v, want %v", err, errSink)
	}
	r.end(0, 0, history.OK, 1, nil)
	if err := r.err(); !errors.Is(err, errSink) {
		t.Errorf("the recorder kept %v, want %v", err, errSink)
	}
}
