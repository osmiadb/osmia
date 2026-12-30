package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/osmiadb/osmia/internal/format/ids"
	clidefs "github.com/osmiadb/osmia/internal/gen/defs/cli"
	"github.com/osmiadb/osmia/internal/opt"
)

const restoreName = "osmia restore"

// RestoreRequest carries the validated arguments of osmia restore to the
// offline restore implementation.
type RestoreRequest struct {
	From    string
	DataDir string
	ToTime  opt.Val[time.Time]
	Quiesce bool
}

// RestoreResult summarizes a completed offline restore for CLI output.
type RestoreResult struct {
	DatabaseID    ids.DatabaseID
	CutTime       time.Time
	ShardCount    int
	ClockWentBack bool
}

// NewUsageError marks err as a command-line or settings error so Run returns
// exit code 3.
func NewUsageError(err error) error {
	if err == nil {
		return nil
	}
	return &usageError{msg: err.Error()}
}

func runRestore(ctx context.Context, args []string, sys IO) clidefs.ExitCode {
	var (
		from       string
		fromSet    bool
		toTimeRaw  string
		toTimeSet  bool
		quiesceRaw string
		quiesceSet bool
	)
	own := []commandFlag{
		{name: "--from", value: &from, set: &fromSet},
		{name: "--to-time", value: &toTimeRaw, set: &toTimeSet},
		{name: "--quiesce", value: &quiesceRaw, set: &quiesceSet, boolean: true},
	}
	po, _, err := parseCommandOptions(clidefs.CommandRestore, args, own, localBuiltOptions, sys.LookupEnv)
	if errors.Is(err, errHelp) {
		if werr := writeRestoreHelp(sys.Stdout); werr != nil {
			return fail(sys, restoreName, werr)
		}
		return clidefs.ExitCode0
	}
	if err != nil {
		return fail(sys, restoreName, err)
	}
	if !fromSet || from == "" {
		return fail(sys, restoreName, usagef("the flag --from is required and must not be empty"))
	}
	var toTime opt.Val[time.Time]
	if toTimeSet {
		parsed, perr := parseRFC3339Time(toTimeRaw)
		if perr != nil {
			return fail(sys, restoreName, usagef("the flag --to-time: %v", perr))
		}
		toTime = opt.Some(parsed)
	}
	if sys.Restore == nil {
		return fail(sys, restoreName, errors.New("offline restore is not available in this invocation"))
	}
	res, err := sys.Restore(ctx, RestoreRequest{
		From:    from,
		DataDir: valueOr(po.values, clidefs.OptionDataDir),
		ToTime:  toTime,
		Quiesce: quiesceSet && quiesceRaw == "true",
	})
	if err != nil {
		return fail(sys, restoreName, err)
	}
	if res.ClockWentBack {
		if target, ok := toTime.Get(); ok {
			if _, err := fmt.Fprintf(sys.Stdout, "warning: the clock went back before %s; restored the later state\n",
				target.UTC().Format(time.RFC3339Nano)); err != nil {
				return fail(sys, restoreName, err)
			}
		}
	}
	if _, err := fmt.Fprintf(sys.Stdout, "restored database %s at %s (%d shards)\n",
		res.DatabaseID.String(), res.CutTime.UTC().Format(time.RFC3339Nano), res.ShardCount); err != nil {
		return fail(sys, restoreName, err)
	}
	return clidefs.ExitCode0
}

func parseRFC3339Time(raw string) (time.Time, error) {
	if raw == "" {
		return time.Time{}, errors.New("timestamp must not be empty")
	}
	t, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return time.Time{}, errors.New("expected RFC 3339 timestamp")
	}
	return t.UTC(), nil
}

func writeRestoreHelp(w io.Writer) error {
	var b strings.Builder
	fmt.Fprintf(&b, "Usage: %s --from <URL> [--to-time <timestamp>] [--quiesce] [flags]\n\n%s.\n%s.\n\nFlags:\n",
		restoreName, clidefs.CommandRestore.Description(), clidefs.CommandRestore.ServerState())
	b.WriteString("  --from <URL>          Backup destination URL (required)\n")
	b.WriteString("  --to-time <timestamp> Point in time to restore in RFC 3339 format\n")
	b.WriteString("  --quiesce             Restore with background_paused = TRUE\n")
	b.WriteString("  --help, -h            Show this help message\n")
	writeCommonOptions(&b, clidefs.CommandRestore)
	_, err := io.WriteString(w, b.String())
	return err
}
