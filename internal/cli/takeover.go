package cli

import (
	"bufio"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
	"uuid"

	"github.com/osmiadb/osmia/internal/format/ids"
	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
	"github.com/osmiadb/osmia/internal/opt"
)

const takeoverName = "osmia takeover"

// ErrTakeoverCanceled reports that the operator canceled the takeover prompt.
var ErrTakeoverCanceled = errors.New("takeover canceled")

const localChangeTimeFormat = "2006-01-02T15:04:05.000Z"

// LocalChangesError marks an error from IO.Takeover reporting client changes
// made to a restored directory without --allow-local-changes.
type LocalChangesError struct {
	err error
}

// NewLocalChangesError wraps err so runTakeover prints it with the "osmia:" prefix.
func NewLocalChangesError(err error) error { return &LocalChangesError{err: err} }

func (e *LocalChangesError) Error() string { return e.err.Error() }
func (e *LocalChangesError) Unwrap() error { return e.err }

// TakeoverSourceKind identifies whether a takeover runs on a restored or
// existing data directory.
type TakeoverSourceKind uint8

const (
	TakeoverSourceRestored TakeoverSourceKind = iota + 1
	TakeoverSourceExisting
)

func (k TakeoverSourceKind) String() string {
	switch k {
	case TakeoverSourceRestored:
		return "restored"
	case TakeoverSourceExisting:
		return "existing"
	default:
		return "unknown"
	}
}

// TakeoverNoCutReason explains why a takeover plan has no parent cut.
type TakeoverNoCutReason uint8

const (
	TakeoverNoCutClosed TakeoverNoCutReason = iota + 1
	TakeoverNoCutNoCommit
)

// TakeoverParent is the sealed parent of the new history: TakeoverParentCut or
// TakeoverNoParent.
type TakeoverParent interface {
	isTakeoverParent()
}

// TakeoverParentCut is the history and time that the new history continues
// from. Restorable is false when the cut lies inside an unrestorable range.
type TakeoverParentCut struct {
	HistoryNumber ids.HistoryNumber
	CutTime       time.Time
	Restorable    bool
}

// TakeoverNoParent reports that the new history has no parent, and why.
type TakeoverNoParent struct {
	Reason TakeoverNoCutReason
}

func (TakeoverParentCut) isTakeoverParent() {}
func (TakeoverNoParent) isTakeoverParent()  {}

// AskedOutcome reports what --dry-run observed at the switch item index of an
// asked takeover.
type AskedOutcome uint8

const (
	AskedFree AskedOutcome = iota + 1
	AskedOwn
	AskedClosed
	AskedLost
	AskedUnknown
	// AskedNotChecked means the run failed before it asked the destination.
	AskedNotChecked
)

// WonOutcome reports what checking a won takeover observed at the destination.
type WonOutcome uint8

const (
	WonOwn WonOutcome = iota + 1
	WonLost
	WonUnconfirmed
	// WonNotChecked means the run failed before it asked the destination.
	WonNotChecked
)

// TakeoverRunState is the sealed record takeover state observed during a run.
type TakeoverRunState interface {
	isTakeoverRunState()
}

// TakeoverRunNone reports that no takeover is in progress.
type TakeoverRunNone struct{}

// TakeoverRunSending reports that the record holds a sending takeover.
type TakeoverRunSending struct{}

// TakeoverRunAsked reports that the record holds an asked takeover together
// with the outcome observed at the destination.
type TakeoverRunAsked struct {
	Outcome AskedOutcome
}

// TakeoverRunWon reports that the record holds a won takeover together with
// the outcome of checking the destination.
type TakeoverRunWon struct {
	Outcome WonOutcome
}

func (TakeoverRunNone) isTakeoverRunState()    {}
func (TakeoverRunSending) isTakeoverRunState() {}
func (TakeoverRunAsked) isTakeoverRunState()   {}
func (TakeoverRunWon) isTakeoverRunState()     {}

// TakeoverSummary holds the display and JSON output fields of a takeover.
type TakeoverSummary struct {
	DatabaseID            ids.DatabaseID
	PreviousHistoryNumber ids.HistoryNumber
	HistoryNumber         ids.HistoryNumber
	HistoryID             opt.Val[ids.HistoryID]
	Parent                TakeoverParent
	SourceKind            TakeoverSourceKind
	ShardCount            uint64
	DiscardedFrom         opt.Val[time.Time]
	DiscardedTo           opt.Val[time.Time]
	UploadedBytes         uint64
	ReusedBytes           uint64
}

// TakeoverPlan carries everything displayed on both the confirmation prompt and
// --dry-run output.
type TakeoverPlan struct {
	Summary          TakeoverSummary
	LocalStateUpTo   opt.Val[time.Time]
	LocalHistoryNum  ids.HistoryNumber
	FirstLocalChange opt.Val[time.Time]
	RunState         TakeoverRunState
	DestinationURL   string
	DataDir          string
}

// TakeoverRequest carries the validated arguments of osmia takeover.
type TakeoverRequest struct {
	To                string
	DataDir           string
	ExpectedHistory   opt.Val[ids.HistoryNumber]
	AllowLocalChanges bool
	DryRun            bool
	Yes               bool
	Confirm           func(plan TakeoverPlan) (bool, error)
	OnUploadProgress  func(uploadedBytes, totalBytes uint64, shardsDone, totalShards int, historyNumber ids.HistoryNumber)
	OnSwitchStart     func()
	OnSwitchDone      func(won bool)
	OnRetry           func(tryNum int, at time.Time)
	OnCutClosed       func()
}

// TakeoverResult is the result returned by IO.Takeover.
type TakeoverResult struct {
	Plan   TakeoverPlan
	DryRun bool
}

func runTakeover(ctx context.Context, args []string, sys IO) clidefs.ExitCode {
	var (
		to                   string
		toSet                bool
		dataDir              string
		dataDirSet           bool
		expectedRaw          string
		expectedSet          bool
		allowLocalChangesRaw string
		allowLocalChangesSet bool
		dryRunRaw            string
		dryRunSet            bool
		yesRaw               string
		yesSet               bool
		formatRaw            string
		formatSet            bool
	)
	own := []commandFlag{
		{name: "--to", value: &to, set: &toSet},
		{name: "--data-dir", value: &dataDir, set: &dataDirSet},
		{name: "--expected-history", value: &expectedRaw, set: &expectedSet},
		{name: "--allow-local-changes", value: &allowLocalChangesRaw, set: &allowLocalChangesSet, boolean: true},
		{name: "--dry-run", value: &dryRunRaw, set: &dryRunSet, boolean: true},
		{name: "--yes", value: &yesRaw, set: &yesSet, boolean: true},
		{name: "--format", value: &formatRaw, set: &formatSet},
	}
	// osmia takeover takes no common options and reads no OSMIA_* env vars.
	if _, _, err := parseCommandOptions(clidefs.CommandTakeover, args, own, nil, func(string) (string, bool) { return "", false }); errors.Is(err, errHelp) {
		if werr := writeTakeoverHelp(sys.Stdout); werr != nil {
			return fail(sys, takeoverName, werr)
		}
		return clidefs.ExitCode0
	} else if err != nil {
		if _, ok := errors.AsType[*LocalChangesError](err); ok {
			return fail(sys, "osmia", err)
		}
		return fail(sys, takeoverName, err)
	}
	if !toSet || to == "" {
		return fail(sys, takeoverName, usagef("the flag --to is required and must not be empty"))
	}
	if !dataDirSet || dataDir == "" {
		return fail(sys, takeoverName, usagef("the flag --data-dir is required and must not be empty"))
	}
	allowLocalChanges := allowLocalChangesSet && allowLocalChangesRaw == "true"
	dryRun := dryRunSet && dryRunRaw == "true"
	yes := yesSet && yesRaw == "true"
	if dryRun && yes {
		return fail(sys, takeoverName, usagef("--dry-run and --yes cannot be used together"))
	}
	var expected opt.Val[ids.HistoryNumber]
	if expectedSet {
		n, perr := parsePositiveUint64(expectedRaw)
		if perr != nil {
			return fail(sys, takeoverName, usagef("the flag --expected-history: %v", perr))
		}
		expected = opt.Some(ids.HistoryNumber(n))
	}
	if yes && !expected.IsSome() {
		return fail(sys, takeoverName, usagef("--yes requires --expected-history"))
	}
	format := formatTable
	if formatSet {
		if formatRaw != formatTable && formatRaw != formatJSON {
			return fail(sys, takeoverName, usagef("the flag --format: the format %q is not %q or %q", formatRaw, formatTable, formatJSON))
		}
		format = formatRaw
	}
	if !sys.StdinTerminal && !yes && !dryRun {
		return fail(sys, takeoverName, usagef("standard input is not a terminal; pass --yes with --expected-history, or --dry-run"))
	}
	if sys.Takeover == nil {
		return fail(sys, takeoverName, errors.New("offline takeover is not available in this invocation"))
	}

	if sys.NotifyStop != nil {
		var stop func()
		ctx, stop = sys.NotifyStop(ctx)
		defer stop()
	} else if sys.NotifyInterrupt != nil {
		var stop func()
		ctx, stop = sys.NotifyInterrupt(ctx)
		defer stop()
	}

	res, err := sys.Takeover(ctx, TakeoverRequest{
		To:                to,
		DataDir:           dataDir,
		ExpectedHistory:   expected,
		AllowLocalChanges: allowLocalChanges,
		DryRun:            dryRun,
		Yes:               yes,
		Confirm: func(plan TakeoverPlan) (bool, error) {
			if err := writeTakeoverPlan(sys.Stderr, plan); err != nil {
				return false, err
			}
			if _, err := fmt.Fprintf(sys.Stderr, "Proceed with takeover from history %d to history %d? [y/N]: ",
				plan.Summary.PreviousHistoryNumber, plan.Summary.HistoryNumber); err != nil {
				return false, err
			}
			line, err := readLineCtx(ctx, sys.Stdin, sys.StdinDeadline)
			if err != nil && !errors.Is(err, io.EOF) {
				return false, err
			}
			ans := strings.TrimSpace(line)
			return ans == "y" || ans == "Y" || strings.EqualFold(ans, "yes"), nil
		},
		OnUploadProgress: func(done, total uint64, shardsDone, totalShards int, historyNum ids.HistoryNumber) {
			if shardsDone < totalShards {
				_, _ = fmt.Fprintf(sys.Stderr, "Uploading initial base for history %d: %s / %s (%d/%d shards)\n",
					historyNum, formatBytes(done), formatBytes(total), shardsDone, totalShards)
				return
			}
			_, _ = fmt.Fprintf(sys.Stderr, "Uploading initial base for history %d: %s / %s (%d/%d shards)... done\n",
				historyNum, formatBytes(done), formatBytes(total), shardsDone, totalShards)
		},
		OnSwitchStart: func() {
			_, _ = io.WriteString(sys.Stderr, "Switching active history... ")
		},
		OnSwitchDone: func(won bool) {
			if won {
				_, _ = io.WriteString(sys.Stderr, "done\n")
				return
			}
			_, _ = io.WriteString(sys.Stderr, "\n")
		},
		OnRetry: func(tryNum int, at time.Time) {
			_, _ = fmt.Fprintf(sys.Stderr, "the current server closed old backups and took the next number of the log; starting again (try %d, %s). To let the takeover finish, stop the current server\n",
				tryNum, at.UTC().Format(time.RFC3339))
		},
		OnCutClosed: func() {
			_, _ = io.WriteString(sys.Stderr, "the point of the parent history was closed in the meantime; going on without a parent history\n")
		},
	})
	if err != nil {
		if dryRun && hasNonNoneRunState(res.Plan.RunState) {
			if format == formatJSON {
				writeTakeoverStateNote(sys.Stderr, res.Plan.RunState)
			} else {
				writeTakeoverStateNote(sys.Stdout, res.Plan.RunState)
			}
		}
		if _, ok := errors.AsType[*LocalChangesError](err); ok {
			return fail(sys, "osmia", err)
		}
		return fail(sys, takeoverName, err)
	}
	if format == formatJSON {
		if dryRun && hasNonNoneRunState(res.Plan.RunState) {
			writeTakeoverStateNote(sys.Stderr, res.Plan.RunState)
		}
		if err := writeTakeoverJSON(sys.Stdout, res); err != nil {
			if _, ok := errors.AsType[*LocalChangesError](err); ok {
				return fail(sys, "osmia", err)
			}
			return fail(sys, takeoverName, err)
		}
		return clidefs.ExitCode0
	}
	if dryRun {
		if hasNonNoneRunState(res.Plan.RunState) {
			writeTakeoverStateNote(sys.Stdout, res.Plan.RunState)
		}
		if err := writeTakeoverPlan(sys.Stdout, res.Plan); err != nil {
			if _, ok := errors.AsType[*LocalChangesError](err); ok {
				return fail(sys, "osmia", err)
			}
			return fail(sys, takeoverName, err)
		}
		return clidefs.ExitCode0
	}
	if err := writeTakeoverDone(sys.Stdout, res); err != nil {
		if _, ok := errors.AsType[*LocalChangesError](err); ok {
			return fail(sys, "osmia", err)
		}
		return fail(sys, takeoverName, err)
	}
	return clidefs.ExitCode0
}

func hasNonNoneRunState(state TakeoverRunState) bool {
	switch state.(type) {
	case nil, TakeoverRunNone:
		return false
	default:
		return true
	}
}

type takeoverJSON struct {
	DatabaseID            string  `json:"database_id"`
	PreviousHistoryNumber uint64  `json:"previous_history_number"`
	HistoryNumber         uint64  `json:"history_number"`
	HistoryID             *string `json:"history_id"`
	ParentHistoryNumber   *uint64 `json:"parent_history_number"`
	SourceKind            string  `json:"source_kind"`
	CutTime               *string `json:"cut_time"`
	ShardCount            uint64  `json:"shard_count"`
	DiscardedFrom         *string `json:"discarded_from"`
	DiscardedTo           *string `json:"discarded_to"`
	UploadedBytes         uint64  `json:"uploaded_bytes"`
	ReusedBytes           uint64  `json:"reused_bytes"`
	LocalChanges          bool    `json:"local_changes"`
	FirstLocalChange      *string `json:"first_local_change"`
	DryRun                bool    `json:"dry_run"`
}

func formatHistoryUUID(id ids.HistoryID) string {
	return uuid.UUID(id.Bytes()).String()
}

func writeTakeoverJSON(w io.Writer, res TakeoverResult) error {
	s := res.Plan.Summary
	out := takeoverJSON{
		DatabaseID:            s.DatabaseID.String(),
		PreviousHistoryNumber: uint64(s.PreviousHistoryNumber),
		HistoryNumber:         uint64(s.HistoryNumber),
		SourceKind:            s.SourceKind.String(),
		ShardCount:            s.ShardCount,
		UploadedBytes:         s.UploadedBytes,
		ReusedBytes:           s.ReusedBytes,
		DryRun:                res.DryRun,
	}
	if histID, ok := s.HistoryID.Get(); ok {
		out.HistoryID = new(formatHistoryUUID(histID))
	}
	switch p := s.Parent.(type) {
	case TakeoverParentCut:
		out.ParentHistoryNumber = new(uint64(p.HistoryNumber))
		out.CutTime = new(formatTakeoverTime(p.CutTime))
	case TakeoverNoParent:
	default:
		return fmt.Errorf("unknown takeover parent %T", p)
	}
	if t, ok := s.DiscardedFrom.Get(); ok {
		out.DiscardedFrom = new(formatTakeoverTime(t))
	}
	if t, ok := s.DiscardedTo.Get(); ok {
		out.DiscardedTo = new(formatTakeoverTime(t))
	}
	if t, ok := res.Plan.FirstLocalChange.Get(); ok {
		out.LocalChanges = true
		out.FirstLocalChange = new(formatLocalChangeTime(t))
	}
	b, err := json.Marshal(out)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(w, "%s\n", b)
	return err
}

func writeTakeoverStateNote(w io.Writer, state TakeoverRunState) {
	switch st := state.(type) {
	case nil, TakeoverRunNone:
	case TakeoverRunSending:
		_, _ = io.WriteString(w, "State:                sending (another run without --dry-run will go back to none and begin again)\n")
	case TakeoverRunAsked:
		switch st.Outcome {
		case AskedFree:
			_, _ = io.WriteString(w, "State:                asked (switch item is free; another run without --dry-run will send the switch item without asking again)\n")
		case AskedClosed:
			_, _ = io.WriteString(w, "State:                asked (switch item was taken by a Close; another run without --dry-run will begin again with a new draft without asking again)\n")
		case AskedLost:
			_, _ = io.WriteString(w, "State:                asked (switch item or a later item was taken by another start; another run without --dry-run will clear the takeover state back to none and exit with 1)\n")
		case AskedOwn:
			_, _ = io.WriteString(w, "State:                asked (switch item holds the own start; another run without --dry-run will save won without asking again)\n")
		case AskedUnknown:
			_, _ = io.WriteString(w, "State:                asked (outcome could not be determined; run again with the same --to when the destination answers)\n")
		case AskedNotChecked:
			_, _ = io.WriteString(w, "State:                asked (the destination was not checked)\n")
		default:
			panic(fmt.Sprintf("unknown asked outcome %d", st.Outcome))
		}
	case TakeoverRunWon:
		switch st.Outcome {
		case WonOwn:
			_, _ = io.WriteString(w, "State:                won (check passed; start the server to complete the first start)\n")
		case WonLost:
			_, _ = io.WriteString(w, "State:                won (check failed: another start appeared after the own start; another run without --dry-run will exit with 1)\n")
		case WonUnconfirmed:
			_, _ = io.WriteString(w, "State:                won (check failed: the own start could not be confirmed at the destination)\n")
		case WonNotChecked:
			_, _ = io.WriteString(w, "State:                won (the destination was not checked)\n")
		default:
			panic(fmt.Sprintf("unknown won outcome %d", st.Outcome))
		}
	default:
		panic(fmt.Sprintf("unknown takeover run state %T", state))
	}
}

func writeTakeoverPlan(w io.Writer, info TakeoverPlan) error {
	s := info.Summary
	var b strings.Builder
	fmt.Fprintf(&b, "Database:             %s\n", s.DatabaseID.String())
	if s.SourceKind == TakeoverSourceRestored {
		if t, ok := info.FirstLocalChange.Get(); ok {
			fmt.Fprintf(&b, "Source directory:     restored directory (%s, changed by a client since %s)\n", info.DataDir, formatLocalChangeTime(t))
		} else {
			fmt.Fprintf(&b, "Source directory:     restored directory (%s, no client writes since the restore)\n", info.DataDir)
		}
	} else {
		histNum := s.PreviousHistoryNumber
		if info.LocalHistoryNum != 0 {
			histNum = info.LocalHistoryNum
		}
		fmt.Fprintf(&b, "Source directory:     existing database directory (%s, currently history %d)\n", info.DataDir, histNum)
	}
	fmt.Fprintf(&b, "Destination:          %s\n", info.DestinationURL)
	fmt.Fprintf(&b, "Current history:      %d\n", s.PreviousHistoryNumber)
	_, hasParent := s.Parent.(TakeoverParentCut)
	switch p := s.Parent.(type) {
	case TakeoverParentCut:
		unrestorableNote := ""
		if !p.Restorable {
			unrestorableNote = "; this cut is inside an unrestorable range and cannot be restored"
		}
		if s.SourceKind == TakeoverSourceRestored {
			fmt.Fprintf(&b, "Parent history:       %d (cut at %s, %d shards%s)\n", p.HistoryNumber, formatTakeoverTime(p.CutTime), s.ShardCount, unrestorableNote)
		} else {
			fmt.Fprintf(&b, "Parent history:       %d (this directory's last confirmed backup, at %s%s)\n", p.HistoryNumber, formatTakeoverTime(p.CutTime), unrestorableNote)
		}
	case TakeoverNoParent:
		var reason string
		switch p.Reason {
		case TakeoverNoCutClosed:
			reason = "this directory's last confirmed backup is no longer kept"
		case TakeoverNoCutNoCommit:
			reason = "no commit of this directory arrived at the destination"
		default:
			return fmt.Errorf("unknown takeover no-cut reason %d", p.Reason)
		}
		fmt.Fprintf(&b, "Parent history:       none (%s)\n", reason)
	default:
		return fmt.Errorf("unknown takeover parent %T", p)
	}
	if s.SourceKind == TakeoverSourceExisting {
		if lt, ok := info.LocalStateUpTo.Get(); ok {
			fmt.Fprintf(&b, "New history:          %d (includes local state in this directory up to %s)\n", s.HistoryNumber, lt.UTC().Format(time.RFC3339Nano))
		} else {
			fmt.Fprintf(&b, "New history:          %d\n", s.HistoryNumber)
		}
	} else {
		fmt.Fprintf(&b, "New history:          %d\n", s.HistoryNumber)
	}
	from, hasFrom := s.DiscardedFrom.Get()
	to, hasTo := s.DiscardedTo.Get()
	switch {
	case !hasFrom || !hasTo:
		b.WriteString("Discarded in backup:  nothing\n")
	case hasParent:
		fmt.Fprintf(&b, "Discarded in backup:  everything after %s, up to %s\n", formatTakeoverTime(from), formatTakeoverTime(to))
	default:
		fmt.Fprintf(&b, "Discarded in backup:  everything from %s, up to %s\n", formatTakeoverTime(from), formatTakeoverTime(to))
	}
	fmt.Fprintf(&b, "Base upload needed:   %s across %d shards (%s reused from the parent base)\n",
		formatBytes(s.UploadedBytes), s.ShardCount, formatBytes(s.ReusedBytes))
	if !hasParent {
		b.WriteString("WARNING:              no time before this takeover can be restored afterwards.\n")
	} else if hasFrom && hasTo && s.SourceKind == TakeoverSourceExisting {
		b.WriteString("WARNING:              discarded writes cannot be restored after the takeover, and the other writer will stop with exit code 3 when it sees the takeover.\n")
	}
	if s.SourceKind == TakeoverSourceRestored {
		b.WriteString("NOTE:                 writes that the current server has not sent, and writes that it accepts until it sees the takeover and stops, will be lost.\n")
	}
	_, err := io.WriteString(w, b.String())
	return err
}

func writeTakeoverDone(w io.Writer, res TakeoverResult) error {
	s := res.Plan.Summary
	histID, ok := s.HistoryID.Get()
	if !ok {
		return errors.New("takeover completed without a history ID")
	}
	histUUID := formatHistoryUUID(histID)
	switch p := s.Parent.(type) {
	case TakeoverParentCut:
		_, err := fmt.Fprintf(w, "took over backup destination for database %s as history %d (history id %s, parent history %d, cut at %s)\n",
			s.DatabaseID.String(), s.HistoryNumber, histUUID, p.HistoryNumber, formatTakeoverTime(p.CutTime))
		return err
	case TakeoverNoParent:
		_, err := fmt.Fprintf(w, "took over backup destination for database %s as history %d (history id %s, no parent history; no time before this takeover can be restored)\n",
			s.DatabaseID.String(), s.HistoryNumber, histUUID)
		return err
	default:
		return fmt.Errorf("unknown takeover parent %T", p)
	}
}

func formatTakeoverTime(t time.Time) string {
	return t.UTC().Format(time.RFC3339Nano)
}

func formatLocalChangeTime(t time.Time) string {
	return t.UTC().Format(localChangeTimeFormat)
}

func formatBytes(n uint64) string {
	const (
		kib = 1024
		mib = 1024 * kib
		gib = 1024 * mib
	)
	switch {
	case n >= gib:
		return fmt.Sprintf("%.2f GiB", float64(n)/gib)
	case n >= mib:
		return fmt.Sprintf("%.1f MiB", float64(n)/mib)
	case n >= kib:
		return fmt.Sprintf("%d KiB", (n+kib-1)/kib)
	default:
		return fmt.Sprintf("%d B", n)
	}
}

func parsePositiveUint64(raw string) (uint64, error) {
	if raw == "" {
		return 0, errors.New("must be an integer of at least 1")
	}
	for i := range len(raw) {
		if raw[i] < '0' || raw[i] > '9' {
			return 0, errors.New("must be an integer of at least 1")
		}
	}
	n, err := strconv.ParseUint(raw, 10, 64)
	if err != nil || n == 0 {
		return 0, errors.New("must be an integer of at least 1")
	}
	return n, nil
}

// readLineCtx reads one line from r until ctx ends. When setDeadline can set a
// deadline on r, a canceled read is interrupted and its goroutine joined. A
// terminal supports no deadline: the call then returns at once and leaves the
// blocked read behind, which ends with the process.
func readLineCtx(ctx context.Context, r io.Reader, setDeadline func(time.Time) error) (line string, retErr error) {
	if r == nil {
		return "", io.EOF
	}
	if ctx.Done() == nil {
		return bufio.NewReader(r).ReadString('\n')
	}
	if ctx.Err() != nil {
		return "", ErrTakeoverCanceled
	}
	type readRes struct {
		line string
		err  error
	}
	ch := make(chan readRes, 1)
	read := func() {
		line, err := bufio.NewReader(r).ReadString('\n')
		ch <- readRes{line: line, err: err}
	}
	// Probe before the read starts: whether the read can be joined depends on
	// whether a deadline can interrupt it.
	if setDeadline == nil || setDeadline(time.Time{}) != nil {
		go read()
		select {
		case <-ctx.Done():
			return "", ErrTakeoverCanceled
		case res := <-ch:
			if ctx.Err() != nil {
				return "", ErrTakeoverCanceled
			}
			return res.line, res.err
		}
	}
	// The probe succeeded, so this call fails only when r is closed, and a
	// closed r ends the read too.
	stop := context.AfterFunc(ctx, func() { _ = setDeadline(time.Unix(1, 0)) })
	defer func() {
		stop()
		if err := setDeadline(time.Time{}); err != nil && (retErr == nil || errors.Is(retErr, io.EOF)) {
			retErr = err
		}
	}()
	go read()
	res := <-ch
	if ctx.Err() != nil {
		return "", ErrTakeoverCanceled
	}
	return res.line, res.err
}

func writeTakeoverHelp(w io.Writer) error {
	var b strings.Builder
	fmt.Fprintf(&b, "Usage: %s --to <URL> --data-dir <dir> [--expected-history <n>] [--allow-local-changes] [--dry-run] [--yes] [--format <table|json>]\n\n%s.\n%s.\n\nFlags:\n",
		takeoverName, clidefs.CommandTakeover.Description(), clidefs.CommandTakeover.ServerState())
	b.WriteString("  --to <URL>              Backup destination URL (required)\n")
	b.WriteString("  --data-dir <dir>        Data directory to make current (required)\n")
	b.WriteString("  --expected-history <n>  Expected current history number before takeover (required with --yes)\n")
	b.WriteString("  --allow-local-changes   Take over a restored directory that a client changed after the restore\n")
	b.WriteString("  --dry-run               Inspect and print the plan without writing anything\n")
	b.WriteString("  --yes                   Skip confirmation prompt (requires --expected-history)\n")
	b.WriteString("  --format <table|json>   Output format (default: table)\n")
	b.WriteString("  --help, -h              Show this help message\n")
	_, err := io.WriteString(w, b.String())
	return err
}
