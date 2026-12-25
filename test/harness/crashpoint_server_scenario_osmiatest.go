//go:build osmiatest

package harness

import (
	"context"
	"crypto/sha256"
	binenc "encoding/binary"
	"encoding/hex"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"hash"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
)

const (
	crashScenarioFile  = "scenario.json"
	crashRecordingFile = "recording.json"
	// crashBoundaryBlock keeps contiguous boundaries together in one shard so
	// identical crashed disk images still hit the in-memory memo caches.
	crashBoundaryBlock = 512
)

type savedServerScenario struct {
	Seed            string                  `json:"seed"`
	Events          []history.Event         `json:"events"`
	Marks           []int                   `json:"marks"`
	Consumes        []history.ConsumeRecord `json:"consumes"`
	ConsumeMarks    []savedConsumeMark      `json:"consume_marks"`
	SpaceWindows    []savedDiskSpaceWindow  `json:"space_windows,omitempty"`
	DrainProbes     []savedDrainProbe       `json:"drain_probes,omitempty"`
	Tenants         []string                `json:"tenants"`
	RecordingSHA256 string                  `json:"recording_sha256"`
}

type savedDiskSpaceWindow struct {
	Life             int                            `json:"life"`
	SetMark          opt.Val[history.DiskSpaceMark] `json:"set_mark,omitzero"`
	AckMark          opt.Val[history.DiskSpaceMark] `json:"ack_mark,omitzero"`
	ClearMark        opt.Val[history.DiskSpaceMark] `json:"clear_mark,omitzero"`
	ClearAckMark     opt.Val[history.DiskSpaceMark] `json:"clear_ack_mark,omitzero"`
	SetBoundary      opt.Val[int]                   `json:"set_boundary,omitzero"`
	AckBoundary      opt.Val[int]                   `json:"ack_boundary,omitzero"`
	ClearBoundary    opt.Val[int]                   `json:"clear_boundary,omitzero"`
	ClearAckBoundary opt.Val[int]                   `json:"clear_ack_boundary,omitzero"`
}

type savedConsumeMark struct {
	Invoke int `json:"invoke"`
	Done   int `json:"done"`
}

type savedDrainProbe struct {
	Op  int    `json:"op"`
	Tag string `json:"tag"`
}

type crashPartReport struct {
	PartIndex       int    `json:"part_index"`
	PartTotal       int    `json:"part_total"`
	CPU             int    `json:"cpu"`
	RecordingSHA256 string `json:"recording_sha256"`
	TotalTasks      int    `json:"total_tasks"`
	CheckedTasks    int    `json:"checked_tasks"`
}

type crashCohortSummary struct {
	cpu          int
	partTotal    int
	checkedTasks int
}

type crashPointsConfig interface {
	crashPointsMode()
}

type crashDefaultConfig struct{}

func (crashDefaultConfig) crashPointsMode() {}

type crashRecordConfig struct {
	recordDir string
}

func (crashRecordConfig) crashPointsMode() {}

type crashReplayConfig struct {
	scenarioDir string
	part        FaultPart
	reportPath  string
}

func (crashReplayConfig) crashPointsMode() {}

func resolveCrashPointsConfig(recordDir, scenarioDir, partVal, reportPath string) (crashPointsConfig, error) {
	if recordDir != "" {
		if scenarioDir != "" || partVal != "" || reportPath != "" {
			return nil, errors.New("-crash-record cannot be combined with -crash-scenario, -crash-part, or -crash-report")
		}
		return crashRecordConfig{recordDir: recordDir}, nil
	}
	if scenarioDir == "" {
		if partVal != "" {
			return nil, errors.New("-crash-part requires -crash-scenario so every shard replays the same recording")
		}
		if reportPath != "" {
			return nil, errors.New("-crash-report requires -crash-scenario")
		}
		return crashDefaultConfig{}, nil
	}
	var part FaultPart
	if partVal != "" {
		var err error
		part, err = ParseFaultPart(partVal)
		if err != nil {
			return nil, err
		}
	}
	return crashReplayConfig{
		scenarioDir: scenarioDir,
		part:        part,
		reportPath:  reportPath,
	}, nil
}

func (r *recorder) marksSnapshot() []int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.marks)
}

func nextHistoryOp(events []history.Event) int {
	next := 0
	for _, ev := range events {
		if ev.Op >= next {
			next = ev.Op + 1
		}
	}
	return next
}

type namedFile struct {
	name string
	data []byte
}

func readRemovedWALFiles(removed string) ([]namedFile, error) {
	entries, err := os.ReadDir(removed)
	if err != nil {
		return nil, fmt.Errorf("list the removed WAL segments: %w", err)
	}
	files := make([]namedFile, 0, len(entries))
	for _, e := range entries {
		if e.IsDir() {
			return nil, fmt.Errorf("unexpected directory %s in removed WAL directory %s", e.Name(), removed)
		}
		data, err := os.ReadFile(filepath.Join(removed, e.Name()))
		if err != nil {
			return nil, fmt.Errorf("read the removed WAL segment %s: %w", e.Name(), err)
		}
		files = append(files, namedFile{name: e.Name(), data: data})
	}
	return files, nil
}

func writeLenBytes(h hash.Hash, b []byte) {
	var lenBuf [8]byte
	binenc.BigEndian.PutUint64(lenBuf[:], uint64(len(b)))
	h.Write(lenBuf[:])
	h.Write(b)
}

func digestScenarioFiles(recording []byte, removedFiles []namedFile) string {
	h := sha256.New()
	writeLenBytes(h, []byte(crashRecordingFile))
	writeLenBytes(h, recording)
	for _, rf := range removedFiles {
		writeLenBytes(h, []byte(rf.name))
		writeLenBytes(h, rf.data)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func (r *recorder) recordedSpaceWindowsSnapshot() []recordedSpaceWindow {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.spaceWindows)
}

func validateScenarioMarks(sc *serverScenario) error {
	hist := sc.rec.history()
	marks := sc.rec.marksSnapshot()
	ops := sc.disk.Ops()
	if len(marks) != len(hist) || !slices.IsSorted(marks) || (len(marks) > 0 && marks[len(marks)-1] > len(ops)) {
		return fmt.Errorf("the history has %d marks %v for %d events, want one mark of each event, in order, at most %d", len(marks), marks, len(hist), len(ops))
	}
	for i, rw := range sc.rec.recordedSpaceWindowsSnapshot() {
		checks := []struct {
			name string
			mark bool
			b    opt.Val[int]
		}{
			{"Set", rw.window.SetMark.IsSome(), rw.marks.Set},
			{"Ack", rw.window.AckMark.IsSome(), rw.marks.Ack},
			{"Clear", rw.window.ClearMark.IsSome(), rw.marks.Clear},
			{"ClearAck", rw.window.ClearAckMark.IsSome(), rw.marks.ClearAck},
		}
		prev := -1
		for _, c := range checks {
			v, hasB := c.b.Get()
			if c.mark != hasB {
				return fmt.Errorf("disk space window %d %s mark presence (%t) disagrees with boundary presence (%t)", i, c.name, c.mark, hasB)
			}
			if !hasB {
				continue
			}
			if v < 0 || v > len(ops) {
				return fmt.Errorf("disk space window %d %s boundary = %d out of range [0, %d]", i, c.name, v, len(ops))
			}
			if v < prev {
				return fmt.Errorf("disk space window %d %s boundary = %d precedes previous boundary %d", i, c.name, v, prev)
			}
			prev = v
		}
	}
	if len(sc.commits) == 0 {
		return errors.New("the scenario committed no entry")
	}
	return nil
}

func saveServerScenario(dir string, seed Seed, sc *serverScenario, recordingSHA256 string) error {
	cMarks := make([]savedConsumeMark, len(sc.consumeMarks))
	for i, m := range sc.consumeMarks {
		cMarks[i] = savedConsumeMark{Invoke: m.invoke, Done: m.done}
	}
	recorded := sc.rec.recordedSpaceWindowsSnapshot()
	savedSpace := make([]savedDiskSpaceWindow, len(recorded))
	for i, rw := range recorded {
		w, bm := rw.window, rw.marks
		savedSpace[i] = savedDiskSpaceWindow{
			Life:             w.Life,
			SetMark:          w.SetMark,
			AckMark:          w.AckMark,
			ClearMark:        w.ClearMark,
			ClearAckMark:     w.ClearAckMark,
			SetBoundary:      bm.Set,
			AckBoundary:      bm.Ack,
			ClearBoundary:    bm.Clear,
			ClearAckBoundary: bm.ClearAck,
		}
	}
	probes := make([]savedDrainProbe, len(sc.drainProbes))
	for i, p := range sc.drainProbes {
		probes[i] = savedDrainProbe{Op: p.opID, Tag: p.selfTag}
	}
	doc := savedServerScenario{
		Seed:            seed.String(),
		Events:          sc.rec.history(),
		Marks:           sc.rec.marksSnapshot(),
		Consumes:        sc.rec.consumeHistory(),
		ConsumeMarks:    cMarks,
		SpaceWindows:    savedSpace,
		DrainProbes:     probes,
		Tenants:         slices.Clone(sc.tenants),
		RecordingSHA256: recordingSHA256,
	}
	data, err := json.Marshal(doc, json.Deterministic(true))
	if err != nil {
		return fmt.Errorf("encode crash scenario: %w", err)
	}
	if err := os.WriteFile(filepath.Join(dir, crashScenarioFile), data, 0o644); err != nil {
		return fmt.Errorf("write crash scenario: %w", err)
	}
	return nil
}

func recordCrashScenarioToDir(ctx context.Context, dir string, seed Seed) (*serverScenario, []history.Violation, string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, nil, "", fmt.Errorf("create crash scenario directory %s: %w", dir, err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, nil, "", fmt.Errorf("read crash scenario directory %s: %w", dir, err)
	}
	if len(entries) > 0 {
		return nil, nil, "", fmt.Errorf("crash scenario directory %s is not empty", dir)
	}
	sc, stopped, err := recordServerScenario(ctx, dir, seed, nil)
	if err != nil || len(stopped) > 0 {
		return nil, stopped, "", err
	}
	if err := validateScenarioMarks(sc); err != nil {
		return nil, nil, "", err
	}
	sha := sc.recordingSHA256
	if err := saveServerScenario(dir, seed, sc, sha); err != nil {
		return nil, nil, "", err
	}
	return sc, nil, sha, nil
}

func loadServerScenario(ctx context.Context, dir string) (*serverScenario, Seed, string, error) {
	data, err := os.ReadFile(filepath.Join(dir, crashScenarioFile))
	if err != nil {
		return nil, 0, "", fmt.Errorf("read crash scenario %s: %w", crashScenarioFile, err)
	}
	var doc savedServerScenario
	if err := json.Unmarshal(data, &doc, json.RejectUnknownMembers(true)); err != nil {
		return nil, 0, "", fmt.Errorf("decode crash scenario %s: %w", crashScenarioFile, err)
	}
	seed, err := ParseSeed(doc.Seed)
	if err != nil {
		return nil, 0, "", fmt.Errorf("crash scenario seed: %w", err)
	}
	if len(doc.Marks) != len(doc.Events) {
		return nil, 0, "", fmt.Errorf("crash scenario has %d marks for %d events", len(doc.Marks), len(doc.Events))
	}
	if len(doc.ConsumeMarks) > len(doc.Consumes) {
		return nil, 0, "", fmt.Errorf("crash scenario has %d consume marks for %d consume records", len(doc.ConsumeMarks), len(doc.Consumes))
	}
	if doc.RecordingSHA256 == "" {
		return nil, 0, "", errors.New("crash scenario is missing recording_sha256")
	}
	cMarks := make([]consumeMark, len(doc.ConsumeMarks))
	for i, m := range doc.ConsumeMarks {
		cMarks[i] = consumeMark{invoke: m.Invoke, done: m.Done}
	}
	probes := make([]drainedProbeRef, len(doc.DrainProbes))
	for i, p := range doc.DrainProbes {
		probes[i] = drainedProbeRef{opID: p.Op, selfTag: p.Tag}
	}
	spaceWindows := make([]recordedSpaceWindow, len(doc.SpaceWindows))
	for i, sw := range doc.SpaceWindows {
		spaceWindows[i] = recordedSpaceWindow{
			window: history.DiskSpaceWindow{
				Life:         sw.Life,
				SetMark:      sw.SetMark,
				AckMark:      sw.AckMark,
				ClearMark:    sw.ClearMark,
				ClearAckMark: sw.ClearAckMark,
			},
			marks: diskSpaceBoundary{
				Set:      sw.SetBoundary,
				Ack:      sw.AckBoundary,
				Clear:    sw.ClearBoundary,
				ClearAck: sw.ClearAckBoundary,
			},
		}
	}
	sc := &serverScenario{
		rec: &recorder{
			events:       doc.Events,
			marks:        doc.Marks,
			ops:          nextHistoryOp(doc.Events),
			consumes:     doc.Consumes,
			spaceWindows: spaceWindows,
		},
		consumeMarks: cMarks,
		tenants:      doc.Tenants,
		drainProbes:  probes,
	}
	sha, err := populateServerScenario(ctx, sc, dir, doc.RecordingSHA256)
	if err != nil {
		return nil, 0, "", err
	}
	if err := validateScenarioMarks(sc); err != nil {
		return nil, 0, "", err
	}
	return sc, seed, sha, nil
}

func buildCrashTasks(seed Seed, ops []vfs.Op) []crashTask {
	tasks := make([]crashTask, 0, len(ops)+1)
	for b := range len(ops) + 1 {
		for _, fate := range fatesAt(seed, ops, b) {
			tasks = append(tasks, crashTask{b: b, fate: fate})
		}
	}
	return tasks
}

func selectCrashTasks(tasks []crashTask, part FaultPart) []crashTask {
	norm := part.normalized()
	if norm.Total == 1 {
		return tasks
	}
	var out []crashTask
	for _, task := range tasks {
		if (task.b/crashBoundaryBlock)%norm.Total == norm.Index {
			out = append(out, task)
		}
	}
	return out
}

func replayServerCrashPart(ctx context.Context, root, scenarioDir string, part FaultPart, parallel int) (*Result, string, int, int, error) {
	sc, seed, sha, err := loadServerScenario(ctx, scenarioDir)
	if err != nil {
		return nil, "", 0, 0, err
	}
	allTasks := buildCrashTasks(seed, sc.disk.Ops())
	totalTasks := len(allTasks)
	if totalTasks < len(sc.commits) {
		return nil, "", 0, 0, fmt.Errorf("the scenario has %d crash points, want at least one for each of the %d committed entries", totalTasks, len(sc.commits))
	}
	selected := selectCrashTasks(allTasks, part)
	res := &Result{Seed: seed, LogLayer: crashServerLogLayer, Scenes: check.Scenes{}}
	if err := checkServerCrashTasks(ctx, scenarioDir, sc, parallel, selected, res); err != nil {
		return nil, "", 0, 0, err
	}
	if len(res.Violations) > 0 {
		if err := os.MkdirAll(root, 0o755); err != nil {
			return nil, "", 0, 0, fmt.Errorf("make the directory of the runs: %w", err)
		}
		dir, err := os.MkdirTemp(root, fmt.Sprintf("%s-seed-%s-", crashServerLogLayer, seed))
		if err != nil {
			return nil, "", 0, 0, fmt.Errorf("make the directory of the run: %w", err)
		}
		res.Kept = dir
		if err := res.Keep(dir); err != nil {
			return nil, "", 0, 0, fmt.Errorf("keep the crash points on a server of the seed %s in %s: %w", seed, dir, err)
		}
	}
	return res, sha, totalTasks, len(selected), nil
}

func writeCrashPartReport(path string, part FaultPart, cpu int, recordingSHA256 string, totalTasks, checkedTasks int) error {
	norm := part.normalized()
	if cpu <= 0 {
		cpu = runtime.GOMAXPROCS(0)
	}
	doc := crashPartReport{
		PartIndex:       norm.Index,
		PartTotal:       norm.Total,
		CPU:             cpu,
		RecordingSHA256: recordingSHA256,
		TotalTasks:      totalTasks,
		CheckedTasks:    checkedTasks,
	}
	data, err := json.Marshal(doc, json.Deterministic(true), jsontext.WithIndent("  "))
	if err != nil {
		return fmt.Errorf("encode crash part report: %w", err)
	}
	data = append(data, '\n')
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("create directory for crash part report: %w", err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		return fmt.Errorf("write crash part report: %w", err)
	}
	return nil
}

func mergeCrashPartReports(dir string) ([]crashCohortSummary, string, int, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, "", 0, fmt.Errorf("read crash report directory %s: %w", dir, err)
	}
	var files []string
	for _, e := range entries {
		if !e.IsDir() && filepath.Ext(e.Name()) == ".json" {
			files = append(files, e.Name())
		}
	}
	slices.Sort(files)
	if len(files) == 0 {
		return nil, "", 0, fmt.Errorf("no .json crash report files in %s", dir)
	}

	type cohortState struct {
		partTotal int
		seen      []string
		checked   int
	}
	var (
		wantSHA   string
		wantTotal int
		cohorts   = map[int]*cohortState{}
	)
	for i, name := range files {
		full := filepath.Join(dir, name)
		data, err := os.ReadFile(full)
		if err != nil {
			return nil, "", 0, fmt.Errorf("read %s: %w", full, err)
		}
		var doc crashPartReport
		if err := json.Unmarshal(data, &doc, json.RejectUnknownMembers(true)); err != nil {
			return nil, "", 0, fmt.Errorf("decode %s: %w", full, err)
		}
		if doc.PartTotal < 1 || doc.PartIndex < 0 || doc.PartIndex >= doc.PartTotal {
			return nil, "", 0, fmt.Errorf("%s: invalid part %d/%d", full, doc.PartIndex, doc.PartTotal)
		}
		if doc.CPU < 1 {
			return nil, "", 0, fmt.Errorf("%s: invalid cpu %d", full, doc.CPU)
		}
		if doc.RecordingSHA256 == "" {
			return nil, "", 0, fmt.Errorf("%s: missing recording_sha256", full)
		}
		if doc.TotalTasks < 1 {
			return nil, "", 0, fmt.Errorf("%s: invalid total_tasks %d", full, doc.TotalTasks)
		}
		if doc.CheckedTasks < 0 {
			return nil, "", 0, fmt.Errorf("%s: negative checked_tasks %d", full, doc.CheckedTasks)
		}
		if i == 0 {
			wantSHA = doc.RecordingSHA256
			wantTotal = doc.TotalTasks
		} else {
			if doc.RecordingSHA256 != wantSHA {
				return nil, "", 0, fmt.Errorf("%s has recording_sha256 %s, want %s", full, doc.RecordingSHA256, wantSHA)
			}
			if doc.TotalTasks != wantTotal {
				return nil, "", 0, fmt.Errorf("%s has total_tasks %d, want %d", full, doc.TotalTasks, wantTotal)
			}
		}
		c := cohorts[doc.CPU]
		if c == nil {
			c = &cohortState{partTotal: doc.PartTotal, seen: make([]string, doc.PartTotal)}
			cohorts[doc.CPU] = c
		} else if doc.PartTotal != c.partTotal {
			return nil, "", 0, fmt.Errorf("%s (cpu=%d) has part_total %d, want %d", full, doc.CPU, doc.PartTotal, c.partTotal)
		}
		if prev := c.seen[doc.PartIndex]; prev != "" {
			return nil, "", 0, fmt.Errorf("duplicate part %d/%d for cpu=%d in %s and %s", doc.PartIndex, c.partTotal, doc.CPU, prev, name)
		}
		c.seen[doc.PartIndex] = name
		c.checked += doc.CheckedTasks
	}

	var summaries []crashCohortSummary
	for _, cpu := range slices.Sorted(maps.Keys(cohorts)) {
		c := cohorts[cpu]
		var missing []int
		for idx, name := range c.seen {
			if name == "" {
				missing = append(missing, idx)
			}
		}
		if len(missing) > 0 {
			return nil, "", 0, fmt.Errorf("missing parts %v of %d for cpu=%d in %s", missing, c.partTotal, cpu, dir)
		}
		if c.checked != wantTotal {
			return nil, "", 0, fmt.Errorf("cpu=%d checked %d tasks across %d parts, want %d", cpu, c.checked, c.partTotal, wantTotal)
		}
		summaries = append(summaries, crashCohortSummary{cpu: cpu, partTotal: c.partTotal, checkedTasks: c.checked})
	}
	return summaries, wantSHA, wantTotal, nil
}
