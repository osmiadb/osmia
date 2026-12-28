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
	TakeoverNoCutNone TakeoverNoCutReason = iota
	TakeoverNoCutClosed
	TakeoverNoCutNoCommit
)

// TakeoverRunState reports the record takeover state observed during a run.
type TakeoverRunState uint8

const (
	TakeoverRunNone TakeoverRunState = iota
	TakeoverRunSending
	TakeoverRunAsked
	TakeoverRunWon
)

// AskedOutcome reports what --dry-run observed at the switch item index of an
// asked takeover.
type AskedOutcome uint8

const (
	AskedFree AskedOutcome = iota
	AskedOwn
	AskedLost
)

// TakeoverSummary holds the display and JSON output fields of a takeover.
type TakeoverSummary struct {
	DatabaseID            ids.DatabaseID
	PreviousHistoryNumber ids.HistoryNumber
	HistoryNumber         ids.HistoryNumber
	HistoryID             ids.HistoryID
	ParentHistoryNumber   opt.Val[ids.HistoryNumber]
	SourceKind            TakeoverSourceKind
	CutTime               opt.Val[time.Time]
	ShardCount            uint64
	DiscardedFrom         opt.Val[time.Time]
	DiscardedTo           opt.Val[time.Time]
	UploadedBytes         uint64
	ReusedBytes           uint64
}

// TakeoverConfirmInfo carries everything displayed on the confirmation prompt
// or --dry-run output.
type TakeoverConfirmInfo struct {
	Summary         TakeoverSummary
	HasHistoryID    bool
	NoCutReason     TakeoverNoCutReason
	LocalStateUpTo  opt.Val[time.Time]
	LocalHistoryNum ids.HistoryNumber
	RunState        TakeoverRunState
	AskedOutcome    AskedOutcome
	DestinationURL  string
	DataDir         string
}

// TakeoverRequest carries the validated arguments of osmia takeover.
type TakeoverRequest struct {
	To               string
	DataDir          string
	ExpectedHistory  opt.Val[ids.HistoryNumber]
	DryRun           bool
	Yes              bool
	Confirm          func(info TakeoverConfirmInfo) (bool, error)
	OnUploadProgress func(uploadedBytes, totalBytes uint64, shardsDone, totalShards int, historyNumber ids.HistoryNumber)
	OnSwitchStart    func()
	OnSwitchDone     func()
	OnRetry          func(tryNum int, at time.Time)
	OnCutClosed      func()
}

// TakeoverResult is the result returned by IO.Takeover.
type TakeoverResult struct {
	Summary      TakeoverSummary
	HasHistoryID bool
	NoCutReason  TakeoverNoCutReason
	DryRun       bool
	RunState     TakeoverRunState
	AskedOutcome AskedOutcome
}

func runTakeover(ctx context.Context, args []string, sys IO) clidefs.ExitCode {
	var (
		to          string
		toSet       bool
		dataDir     string
		dataDirSet  bool
		expectedRaw string
		expectedSet bool
		dryRunRaw   string
		dryRunSet   bool
		yesRaw      string
		yesSet      bool
		formatRaw   string
		formatSet   bool
	)
	own := []commandFlag{
		{name: "--to", value: &to, set: &toSet},
		{name: "--data-dir", value: &dataDir, set: &dataDirSet},
		{name: "--expected-history", value: &expectedRaw, set: &expectedSet},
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
		return fail(sys, takeoverName, err)
	}
	if !toSet || to == "" {
		return fail(sys, takeoverName, usagef("the flag --to is required and must not be empty"))
	}
	if !dataDirSet || dataDir == "" {
		return fail(sys, takeoverName, usagef("the flag --data-dir is required and must not be empty"))
	}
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
		To:              to,
		DataDir:         dataDir,
		ExpectedHistory: expected,
		DryRun:          dryRun,
		Yes:             yes,
		Confirm: func(info TakeoverConfirmInfo) (bool, error) {
			if err := writeTakeoverPlan(sys.Stderr, info); err != nil {
				return false, err
			}
			if _, err := fmt.Fprintf(sys.Stderr, "Proceed with takeover from history %d to history %d? [y/N]: ",
				info.Summary.PreviousHistoryNumber, info.Summary.HistoryNumber); err != nil {
				return false, err
			}
			line, err := readLineCtx(ctx, sys.Stdin)
			if err != nil && !errors.Is(err, io.EOF) {
				return false, err
			}
			ans := strings.TrimSpace(line)
			return ans == "y" || ans == "Y" || strings.EqualFold(ans, "yes"), nil
		},
		OnUploadProgress: func(done, total uint64, shardsDone, totalShards int, historyNum ids.HistoryNumber) {
			if shardsDone == totalShards {
				_, _ = fmt.Fprintf(sys.Stderr, "Uploading initial base for history %d: %s / %s (%d/%d shards)... done\n",
					historyNum, formatBytes(done), formatBytes(total), shardsDone, totalShards)
			}
		},
		OnSwitchStart: func() {
			_, _ = io.WriteString(sys.Stderr, "Switching active history... ")
		},
		OnSwitchDone: func() {
			_, _ = io.WriteString(sys.Stderr, "done\n")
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
		if dryRun && res.RunState != TakeoverRunNone {
			if format == formatJSON {
				writeTakeoverStateNote(sys.Stderr, res)
			} else {
				writeTakeoverStateNote(sys.Stdout, res)
			}
		}
		return fail(sys, takeoverName, err)
	}
	if format == formatJSON {
		if dryRun && res.RunState != TakeoverRunNone {
			writeTakeoverStateNote(sys.Stderr, res)
		}
		if err := writeTakeoverJSON(sys.Stdout, res); err != nil {
			return fail(sys, takeoverName, err)
		}
		return clidefs.ExitCode0
	}
	if dryRun {
		if res.RunState != TakeoverRunNone {
			writeTakeoverStateNote(sys.Stdout, res)
		}
		if err := writeTakeoverPlan(sys.Stdout, TakeoverConfirmInfo{
			Summary:        res.Summary,
			HasHistoryID:   res.HasHistoryID,
			NoCutReason:    res.NoCutReason,
			RunState:       res.RunState,
			AskedOutcome:   res.AskedOutcome,
			DestinationURL: to,
			DataDir:        dataDir,
		}); err != nil {
			return fail(sys, takeoverName, err)
		}
		return clidefs.ExitCode0
	}
	if err := writeTakeoverDone(sys.Stdout, res); err != nil {
		return fail(sys, takeoverName, err)
	}
	return clidefs.ExitCode0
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
	DryRun                bool    `json:"dry_run"`
}

func formatHistoryUUID(id ids.HistoryID) string {
	return uuid.UUID(id.Bytes()).String()
}

func writeTakeoverJSON(w io.Writer, res TakeoverResult) error {
	s := res.Summary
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
	if res.HasHistoryID {
		out.HistoryID = new(formatHistoryUUID(s.HistoryID))
	}
	if p, ok := s.ParentHistoryNumber.Get(); ok {
		out.ParentHistoryNumber = new(uint64(p))
	}
	if t, ok := s.CutTime.Get(); ok {
		out.CutTime = new(formatTakeoverTime(t))
	}
	if t, ok := s.DiscardedFrom.Get(); ok {
		out.DiscardedFrom = new(formatTakeoverTime(t))
	}
	if t, ok := s.DiscardedTo.Get(); ok {
		out.DiscardedTo = new(formatTakeoverTime(t))
	}
	b, err := json.Marshal(out)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(w, "%s\n", b)
	return err
}

func writeTakeoverStateNote(w io.Writer, res TakeoverResult) {
	switch res.RunState {
	case TakeoverRunNone:
	case TakeoverRunSending:
		_, _ = io.WriteString(w, "State:                sending (another run without --dry-run will go back to none and begin again)\n")
	case TakeoverRunAsked:
		outcome := "free"
		switch res.AskedOutcome {
		case AskedFree:
		case AskedOwn:
			outcome = "own"
		case AskedLost:
			outcome = "lost"
		}
		_, _ = fmt.Fprintf(w, "State:                asked (switch item is %s; another run without --dry-run will finish without asking again)\n", outcome)
	case TakeoverRunWon:
		_, _ = io.WriteString(w, "State:                won (start the server to complete the first start)\n")
	}
}

func writeTakeoverPlan(w io.Writer, info TakeoverConfirmInfo) error {
	s := info.Summary
	var b strings.Builder
	fmt.Fprintf(&b, "Database:             %s\n", s.DatabaseID.String())
	if s.SourceKind == TakeoverSourceRestored {
		fmt.Fprintf(&b, "Source directory:     restored directory (%s)\n", info.DataDir)
	} else {
		histNum := s.PreviousHistoryNumber
		if info.LocalHistoryNum != 0 {
			histNum = info.LocalHistoryNum
		}
		fmt.Fprintf(&b, "Source directory:     existing database directory (%s, currently history %d)\n", info.DataDir, histNum)
	}
	fmt.Fprintf(&b, "Destination:          %s\n", info.DestinationURL)
	fmt.Fprintf(&b, "Current history:      %d\n", s.PreviousHistoryNumber)
	if parent, hasParent := s.ParentHistoryNumber.Get(); hasParent {
		cutStr := ""
		if ct, ok := s.CutTime.Get(); ok {
			cutStr = formatTakeoverTime(ct)
		}
		if s.SourceKind == TakeoverSourceRestored {
			fmt.Fprintf(&b, "Parent history:       %d (cut at %s, %d shards)\n", parent, cutStr, s.ShardCount)
		} else {
			fmt.Fprintf(&b, "Parent history:       %d (this directory's last confirmed backup, at %s)\n", parent, cutStr)
		}
	} else {
		reason := "this directory's last confirmed backup is no longer kept"
		if info.NoCutReason == TakeoverNoCutNoCommit {
			reason = "no commit of this directory arrived at the destination"
		}
		fmt.Fprintf(&b, "Parent history:       none (%s)\n", reason)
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
	case s.ParentHistoryNumber.IsSome():
		fmt.Fprintf(&b, "Discarded in backup:  everything after %s, up to %s\n", formatTakeoverTime(from), formatTakeoverTime(to))
	default:
		fmt.Fprintf(&b, "Discarded in backup:  everything from %s, up to %s\n", formatTakeoverTime(from), formatTakeoverTime(to))
	}
	fmt.Fprintf(&b, "Base upload needed:   %s across %d shards (%s reused from the parent base)\n",
		formatBytes(s.UploadedBytes), s.ShardCount, formatBytes(s.ReusedBytes))
	if !s.ParentHistoryNumber.IsSome() {
		b.WriteString("WARNING:              no time before this takeover can be restored afterwards.\n")
	} else if hasFrom && hasTo && s.SourceKind == TakeoverSourceExisting {
		b.WriteString("WARNING:              discarded writes cannot be restored after the takeover, and the other writer will stop with exit code 3 when it sees the takeover.\n")
	}
	if s.SourceKind == TakeoverSourceRestored {
		b.WriteString("NOTE:                 changes made in this directory after the restore are not checked, and become part of the new history.\n")
		b.WriteString("NOTE:                 writes that the current server has not sent, and writes that it accepts until it sees the takeover and stops, will be lost.\n")
	}
	_, err := io.WriteString(w, b.String())
	return err
}

func writeTakeoverDone(w io.Writer, res TakeoverResult) error {
	s := res.Summary
	histUUID := formatHistoryUUID(s.HistoryID)
	if parent, hasParent := s.ParentHistoryNumber.Get(); hasParent {
		cutStr := ""
		if ct, ok := s.CutTime.Get(); ok {
			cutStr = formatTakeoverTime(ct)
		}
		_, err := fmt.Fprintf(w, "took over backup destination for database %s as history %d (history id %s, parent history %d, cut at %s)\n",
			s.DatabaseID.String(), s.HistoryNumber, histUUID, parent, cutStr)
		return err
	}
	_, err := fmt.Fprintf(w, "took over backup destination for database %s as history %d (history id %s, no parent history; no time before this takeover can be restored)\n",
		s.DatabaseID.String(), s.HistoryNumber, histUUID)
	return err
}

func formatTakeoverTime(t time.Time) string {
	return t.UTC().Format(time.RFC3339Nano)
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

func readLineCtx(ctx context.Context, r io.Reader) (string, error) {
	if r == nil {
		return "", io.EOF
	}
	if ctx.Done() == nil {
		return bufio.NewReader(r).ReadString('\n')
	}
	type readRes struct {
		line string
		err  error
	}
	ch := make(chan readRes, 1)
	go func() {
		line, err := bufio.NewReader(r).ReadString('\n')
		ch <- readRes{line: line, err: err}
	}()
	select {
	case <-ctx.Done():
		return "", ErrTakeoverCanceled
	case res := <-ch:
		return res.line, res.err
	}
}

func writeTakeoverHelp(w io.Writer) error {
	var b strings.Builder
	fmt.Fprintf(&b, "Usage: %s --to <URL> --data-dir <dir> [--expected-history <n>] [--dry-run] [--yes] [--format <table|json>]\n\n%s.\n%s.\n\nFlags:\n",
		takeoverName, clidefs.CommandTakeover.Description(), clidefs.CommandTakeover.ServerState())
	b.WriteString("  --to <URL>              Backup destination URL (required)\n")
	b.WriteString("  --data-dir <dir>        Data directory to make current (required)\n")
	b.WriteString("  --expected-history <n>  Expected current history number before takeover (required with --yes)\n")
	b.WriteString("  --dry-run               Inspect and print the plan without writing anything\n")
	b.WriteString("  --yes                   Skip confirmation prompt (requires --expected-history)\n")
	b.WriteString("  --format <table|json>   Output format (default: table)\n")
	b.WriteString("  --help, -h              Show this help message\n")
	_, err := io.WriteString(w, b.String())
	return err
}
