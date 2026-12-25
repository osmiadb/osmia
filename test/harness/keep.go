package harness

import (
	"bufio"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/format/logentry"
)

// The files that keep a run, next to its data directory "data".
const (
	// fileRun holds the seed, the Journal, the states, the fault, the
	// stop, the scenes, and the violations.
	fileRun = "run.json"
	// fileHistory holds the history, one event on each line.
	fileHistory = "history.jsonl"
	// fileCommits holds the committed entries, one on each line.
	fileCommits = "commits.jsonl"
	// fileConsumes holds the record of the Consumers, one record on each
	// line.
	fileConsumes = "consumes.jsonl"
	// fileWatchHistory holds the Watch wire records, one record on each line.
	fileWatchHistory = "watch_history.jsonl"
)

// keptRun is the content of fileRun.
type keptRun struct {
	Seed       Seed                `json:"seed"`
	LogLayer   string              `json:"log_layer"`
	Live       keptState           `json:"live"`
	Replays    []keptReplay        `json:"replays"`
	Fault      string              `json:"fault,omitempty"`
	Stop       check.Stop          `json:"stop"`
	Scenes     check.Scenes        `json:"scenes"`
	Violations []history.Violation `json:"violations"`
}

type keptState struct {
	LSN    logentry.LSN `json:"lsn"`
	Digest string       `json:"digest"`
}

type keptReplay struct {
	Path  string       `json:"path"`
	From  logentry.LSN `json:"from,omitzero"`
	State keptState    `json:"state"`
	Error string       `json:"error,omitempty"`
}

// keptCommit is one line of fileCommits. Entry is the decoded entry, when
// the data is an entry. Data is the bytes, in base64.
type keptCommit struct {
	LSN   logentry.LSN         `json:"lsn"`
	Entry *history.EntryRecord `json:"entry,omitempty"`
	Error string               `json:"error,omitempty"`
	Data  []byte               `json:"data"`
}

func keepState(s check.State) keptState { return keptState{LSN: s.LSN, Digest: s.Digest.String()} }

// Keep writes the record of the run to the files of dir. The data directory
// of the run is already in dir.
func (r *Result) Keep(dir string) error {
	k := keptRun{Seed: r.Seed, LogLayer: r.LogLayer, Live: keepState(r.Live), Fault: r.Fault, Stop: r.Stop, Scenes: r.Scenes, Violations: r.Violations}
	for _, rp := range r.Replays {
		k.Replays = append(k.Replays, keptReplay{Path: rp.Path, From: rp.From, State: keepState(rp.State), Error: rp.Error})
	}
	b, err := json.Marshal(k, jsontext.WithIndent("  "))
	if err != nil {
		return fmt.Errorf("encode the record of the run: %w", err)
	}
	if err := os.WriteFile(filepath.Join(dir, fileRun), append(b, '\n'), 0o644); err != nil {
		return fmt.Errorf("keep the record of the run: %w", err)
	}
	if err := writeFile(filepath.Join(dir, fileHistory), func(w *bufio.Writer) error { return history.WriteHistory(w, r.History) }); err != nil {
		return err
	}
	if err := writeFile(filepath.Join(dir, fileConsumes), func(w *bufio.Writer) error { return writeConsumes(w, r.Consumes) }); err != nil {
		return err
	}
	if len(r.WatchHistory) > 0 {
		if err := writeFile(filepath.Join(dir, fileWatchHistory), func(w *bufio.Writer) error { return history.WriteWatchHistory(w, r.WatchHistory) }); err != nil {
			return err
		}
	}
	return writeFile(filepath.Join(dir, fileCommits), func(w *bufio.Writer) error { return writeCommits(w, r.Commits) })
}

func writeConsumes(w io.Writer, consumes []history.ConsumeRecord) error {
	for _, rc := range consumes {
		b, err := json.Marshal(rc)
		if err != nil {
			return fmt.Errorf("encode record %d of the Consumers: %w", rc.Index, err)
		}
		if _, err := w.Write(append(b, '\n')); err != nil {
			return err
		}
	}
	return nil
}

func writeCommits(w io.Writer, commits []history.Commit) error {
	for _, c := range commits {
		kc := keptCommit{LSN: c.LSN, Data: c.Data}
		if e, err := logentry.DecodeEntry(c.LSN, c.Data); err != nil {
			kc.Error = err.Error()
		} else if kc.Entry, err = history.RecordOf(e); err != nil {
			kc.Error = err.Error()
		}
		// A corrupted entry can hold bytes that are not UTF-8.
		b, err := json.Marshal(kc, jsontext.AllowInvalidUTF8(true))
		if err != nil {
			return fmt.Errorf("encode the commit at LSN %d: %w", c.LSN, err)
		}
		if _, err := w.Write(append(b, '\n')); err != nil {
			return err
		}
	}
	return nil
}

// writeFile writes the file at path with write.
func writeFile(path string, write func(*bufio.Writer) error) (err error) {
	f, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("keep %s: %w", filepath.Base(path), err)
	}
	defer func() {
		if cerr := f.Close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("close %s: %w", filepath.Base(path), cerr))
		}
	}()
	w := bufio.NewWriter(f)
	if err := write(w); err != nil {
		return fmt.Errorf("keep %s: %w", filepath.Base(path), err)
	}
	if err := w.Flush(); err != nil {
		return fmt.Errorf("keep %s: %w", filepath.Base(path), err)
	}
	return nil
}
